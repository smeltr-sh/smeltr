//! Inlining user-defined functions, and the desugarings that ride on it.
//!
//! A `function` is a compile-time definition. Every call is expanded on the AST before compilation: arguments are bound
//! to fresh `let` locals, the body's own locals are renamed per call, its statements are hoisted ahead of the statement
//! containing the call, and the returned expression takes the call's place. Nothing survives into the `Ir`.
//!
//! An early `return` writes the call's result local and leaves the call's `Body`, and a self-call in tail position
//! becomes a `while` loop. The reserved prefix is `__inl`.
//!
//! A function is a value at compile time: a name holds one where a `function` declares it, a `let` binds an arrow to
//! it, or a parameter is given one. A function sees the functions in scope where it was written, so a call through a
//! parameter expands the arrow the caller passed, in the caller's scope. `map` and `filter` are functions of the
//! prelude, written as a pipeline's own are.

use std::collections::{HashMap, HashSet};
use std::rc::Rc;

use crate::core::column::DataType;
use crate::expr::ast::{Expr, ExprKind, Function, Parameter, Region, Site, Span, Stmt, Value};
use crate::expr::parse::{self, Depth};
use crate::expr::unpack;
use crate::ops::{BinOp, UnOp};
use crate::plan::{resolve, tree};

/// The functions every pipeline has, written as a pipeline's own are.
const PRELUDE: &str = include_str!("prelude.smeltr");

/// The prelude's function names.
pub const PRELUDE_FUNCTIONS: [&str; 2] = ["map", "filter"];

/// How deep calls may nest. Recursion is caught by name first; this bounds the expansion of a block whose helpers
/// merely nest deeply.
const MAX_INLINE_DEPTH: usize = 32;
/// How many calls one block may inline in all. Depth bounds nothing on its own: a function that calls the next
/// twice doubles at every level, and thirty-two levels of that is billions of statements. A real block inlines
/// dozens. The refusal spells the number out.
const MAX_INLINED_CALLS: usize = 10_000;

pub struct InlineError {
    /// The part of the text the error underlines.
    pub span: Span,
    pub(crate) message: String,
}

/// A function a name holds.
#[derive(Clone)]
struct Bound {
    function: Rc<Function>,
    /// Which function it is, for the recursion check: a declared function's name, or an arrow's number.
    id: String,
    /// The scopes where it was written, which its body sees. `None` for a declared function, which sees the declared
    /// functions.
    scopes: Option<Rc<Vec<Scope>>>,
}

/// The functions a block's names hold.
type Scope = HashMap<String, Bound>;

#[derive(Default)]
struct Inliner {
    /// The declared functions, the prelude's among them, then a scope for each block being expanded.
    scopes: Vec<Scope>,
    /// The calls being expanded: each function with the functions its parameters hold, and its name. Reaching one
    /// again is recursion.
    active: Vec<(String, String)>,
    next_tmp: usize,
    next_arrow: usize,
    /// The locals for a name the user wrote, a parameter or a function body's own, that an arrow in that body writes.
    arrow_written: HashSet<String>,
    /// Calls inlined so far, bounded by `MAX_INLINED_CALLS`.
    inlined: usize,
    /// How deep the inliner's own recursion is, bounded by `parse::MAX_DEPTH`. The tree it makes is no deeper.
    depth: Depth,
}

/// The prefixes this pass mints temporaries under. A bare `__` cannot be reserved: `__destination.topic` is a user-set control
/// field.
pub(crate) const RESERVED_PREFIXES: [&str; 2] = ["__inl", LOCAL_PREFIX];

/// The prefix of a user's local, renamed so that no call site captures it and no field shares its name (`lexical`).
/// The new name carries the user's name, which every message gives.
const LOCAL_PREFIX: &str = "__loc";

/// `text` with every local `lexical` renamed under the name the user wrote.
pub(crate) fn user_names(text: &str) -> std::borrow::Cow<'_, str> {
    if !text.contains(LOCAL_PREFIX) {
        return std::borrow::Cow::Borrowed(text);
    }
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(at) = rest.find(LOCAL_PREFIX) {
        out.push_str(&rest[..at]);
        let after = &rest[at + LOCAL_PREFIX.len()..];
        let digits = after.len() - after.trim_start_matches(|c: char| c.is_ascii_digit()).len();
        // Only at a name's start: the user may write the prefix inside a name of their own.
        let starts = !out.ends_with(|c: char| c.is_alphanumeric() || c == '_');
        match (starts && digits > 0, after[digits..].strip_prefix('_')) {
            (true, Some(name)) => rest = name,
            _ => {
                out.push_str(LOCAL_PREFIX);
                rest = after;
            }
        }
    }
    out.push_str(rest);
    std::borrow::Cow::Owned(out)
}

/// `null` typed as `ty`: the seed of a function's result, and a field a returned object lacks.
pub(crate) fn typed_null(ty: &DataType, span: Span) -> Expr {
    let null = Expr::new(span, ExprKind::Literal(Value::Null));
    let (ty, value) = (ty.clone(), Box::new(null));
    Expr::new(span, ExprKind::Coerce { ty, value })
}

/// The seed of a function's result: `null`, typed as the function's return where it has one.
fn seed(ty: Option<&DataType>, span: Span) -> Expr {
    match ty {
        Some(ty) => typed_null(ty, span),
        None => Expr::new(span, ExprKind::Literal(Value::Null)),
    }
}

/// `value`, checked against `ty` at `site` where a type is written.
fn check_optional(ty: Option<&DataType>, value: Expr, site: Site) -> Expr {
    match ty {
        Some(ty) => checked(ty, value, site),
        None => value,
    }
}

fn too_deep(span: Span) -> InlineError {
    let message = parse::too_deep_message();
    InlineError { span, message }
}

/// The site where `param` of `function` meets its argument.
fn argument(function: &str, param: &str) -> Site {
    Site::Argument {
        function: function.to_string(),
        param: param.to_string(),
    }
}

/// `value`, which must already have type `ty` at `site`.
fn checked(ty: &DataType, value: Expr, site: Site) -> Expr {
    let (span, ty, value) = (value.span, ty.clone(), Box::new(value));
    Expr::new(span, ExprKind::Check { ty, value, site })
}

/// `value`, which `function` returns, checked against the type it declares, where it declares one.
fn returned(function: &str, ty: Option<&DataType>, value: &Expr) -> Expr {
    check_optional(ty, value.clone(), Site::Return(format!("the return of `{function}`")))
}

/// The first `name: type;` in `stmts` whose name is one of `locals`, a function's parameters and body locals: a
/// local's type is its signature's or its value's, never a declaration's.
fn declared_local<'a>(stmts: &'a [Stmt], local: &impl Fn(&str) -> bool) -> Option<&'a str> {
    Stmt::find_map(stmts, &|s| !matches!(s, Stmt::Function { .. }), &mut |s| match s {
        Stmt::Declare { name, .. } if local(tree::head(name)) => Some(name.as_str()),
        _ => None,
    })
}

/// Hoist every `function` and inline every call: an early `return` leaves the call's `Body`. The result has no
/// `Function` or `Return` in it.
pub(crate) fn expand(stmts: &[Stmt]) -> Result<Vec<Stmt>, InlineError> {
    check_reserved_names(stmts)?;

    let prelude = parse::parse_block(PRELUDE).unwrap_or_else(|e| panic!("the prelude parses: {}", e.message));
    let stmts = &lexical(stmts);
    let mut declared = Scope::new();
    collect(&prelude, &mut declared, false)?;
    collect(stmts, &mut declared, true)?;
    let mut inliner = Inliner {
        scopes: vec![declared],
        ..Default::default()
    };
    inliner.block(stmts)
}

/// `stmts` with each local given a name of its own, so that a function reads the names where it was written though a
/// call's body sits among the caller's locals, and no local hides a field of the record.
fn lexical(stmts: &[Stmt]) -> Vec<Stmt> {
    let mut stmts = stmts.to_vec();
    let declared: HashSet<String> = (stmts.iter())
        .filter_map(|s| match s {
            Stmt::Function { name, .. } => Some(name.clone()),
            _ => None,
        })
        .chain(PRELUDE_FUNCTIONS.map(str::to_string))
        .collect();
    let (mut functions, mut next) = (HashSet::new(), 0);
    rename(&mut stmts, &HashMap::new(), &mut |name, value| {
        let function = match value.map(|v| &v.kind) {
            Some(ExprKind::Arrow(_)) => true,
            Some(ExprKind::Field(n)) => functions.contains(n) || declared.contains(n),
            _ => false,
        };
        if function {
            functions.insert(name.to_string());
            return None;
        }
        functions.remove(name);
        next += 1;
        Some(format!("{LOCAL_PREFIX}{next}_{name}"))
    });
    stmts
}

/// Whether `body` writes `name` or a path under it, or binds it afresh, an arrow in it included.
fn writes(body: &[Stmt], name: &str) -> bool {
    Stmt::any(body, &|_| true, &mut |s| {
        let written = match s {
            Stmt::Assign { target, .. } | Stmt::IndexAssign { target, .. } | Stmt::Unroll { field: target, .. } => {
                tree::head(target) == name
            }
            Stmt::Let { name: n, .. } | Stmt::For { var: n, .. } => n == name,
            _ => false,
        };
        written || arrow_in(s, name)
    })
}

/// Whether an arrow in `body` writes `name`: passed on, it can write the name inside a call that reads it.
fn arrow_writes(body: &[Stmt], name: &str) -> bool {
    Stmt::any(body, &|_| true, &mut |s| arrow_in(s, name))
}

/// Whether an arrow in `stmt`'s own expressions writes `name`.
fn arrow_in(stmt: &Stmt, name: &str) -> bool {
    stmt.exprs().into_iter().any(|e| {
        e.find_map(&mut |x| match &x.kind {
            ExprKind::Arrow(f) if writes(&f.body, name) => Some(()),
            _ => None,
        })
        .is_some()
    })
}

/// Whether `name` is one the inliner makes, which the user never wrote.
pub(crate) fn is_temporary(name: &str) -> bool {
    name.starts_with("__inl")
}

/// Rejects any name under `RESERVED_PREFIXES` or with the key `tree::UNCLAIMED`, before any rewrite runs.
fn check_reserved_names(stmts: &[Stmt]) -> Result<(), InlineError> {
    let Some((name, span)) = reserved_name(stmts) else {
        return Ok(());
    };
    let message = match is_reserved(&name) {
        true => reserved(&name),
        false => tree::reserved(tree::UNCLAIMED),
    };
    Err(InlineError { span, message })
}

/// Whether `name` is under one of `RESERVED_PREFIXES`.
pub(crate) fn is_reserved(name: &str) -> bool {
    RESERVED_PREFIXES.iter().any(|p| name.starts_with(p))
}

/// Why `name`, under one of `RESERVED_PREFIXES`, cannot be written.
pub(crate) fn reserved(name: &str) -> String {
    format!(
        "`{name}` uses a name prefix the compiler reserves for its own temporaries \
         ({}) -- rename it. A leading `__` on its own is fine and means \
         \"does not serialize\" (`__destination.topic`); only these prefixes are taken.",
        RESERVED_PREFIXES.join("`, `")
    )
}

/// Whether code may not write `name`: it is under one of `RESERVED_PREFIXES`, or one of its keys is `tree::UNCLAIMED`.
fn is_refused(name: &str) -> bool {
    is_reserved(name) || tree::segments(name).any(|key| key == tree::UNCLAIMED)
}

/// The first name in `stmts` that code may not write (`is_refused`), arrows' bodies included.
fn reserved_name(stmts: &[Stmt]) -> Option<(String, Span)> {
    Stmt::find_map(stmts, &|_| true, &mut |stmt| {
        let names: Vec<(&String, Span)> = match stmt {
            Stmt::Let { name, name_span, .. } | Stmt::Declare { name, name_span, .. } => vec![(name, *name_span)],
            Stmt::Assign {
                target, target_span, ..
            }
            | Stmt::IndexAssign {
                target, target_span, ..
            } => {
                vec![(target, *target_span)]
            }
            Stmt::For { var, var_span, .. } => vec![(var, *var_span)],
            Stmt::Function {
                name,
                name_span,
                function,
            } => std::iter::once((name, *name_span)).chain(params(function)).collect(),
            Stmt::Unroll { field, span, .. } => vec![(field, *span)],
            Stmt::Try { catches, .. } => catches
                .iter()
                .filter_map(|c| c.0.as_ref().map(|(n, s)| (n, *s)))
                .collect(),
            _ => Vec::new(),
        };
        if let Some((name, span)) = names.into_iter().find(|(n, _)| is_refused(n)) {
            return Some((name.clone(), span));
        }
        stmt.exprs().into_iter().find_map(|e| {
            e.find_map(&mut |e| match &e.kind {
                ExprKind::Field(n) | ExprKind::Call { name: n, .. } if is_refused(n) => Some((n.clone(), e.span)),
                ExprKind::Arrow(f) => match params(f).find(|(p, _)| is_refused(p)) {
                    Some((p, span)) => Some((p.clone(), span)),
                    None => reserved_name(&f.body),
                },
                _ => None,
            })
        })
    })
}

/// A function's parameters, each with where it is written.
fn params(f: &Function) -> impl Iterator<Item = (&String, Span)> {
    f.params.iter().map(|p| (&p.name, p.span))
}

/// Refuses a built-in's name for a pipeline's own function, declared or `let`-bound.
fn own_name(name: &str, span: Span) -> Result<(), InlineError> {
    if !resolve::is_builtin(name) {
        return Ok(());
    }
    Err(InlineError {
        span,
        message: format!("function `{name}` has a built-in's name; give it a name of its own"),
    })
}

/// Declarations are hoisted; a helper may be defined below its first use. A pipeline's own function takes a name no
/// built-in has.
fn collect(stmts: &[Stmt], out: &mut Scope, own: bool) -> Result<(), InlineError> {
    for stmt in stmts {
        let Stmt::Function {
            name,
            name_span,
            function,
        } = stmt
        else {
            continue;
        };
        if own {
            own_name(name, *name_span)?;
        }
        if out.contains_key(name) {
            return Err(InlineError {
                span: *name_span,
                message: format!("function `{name}` is declared more than once"),
            });
        }
        check_body(&function.body, &format!("function `{name}`"))?;
        out.insert(
            name.clone(),
            Bound {
                function: Rc::new(function.clone()),
                id: name.clone(),
                scopes: None,
            },
        );
    }
    Ok(())
}

/// Refuses what a function's body cannot hold: a `function`, since there is one flat namespace of them, and a `break`
/// or `continue` outside a loop of its own, which cannot reach a loop around its call.
fn check_body(body: &[Stmt], what: &str) -> Result<(), InlineError> {
    if let Some(span) = body.iter().find_map(|s| match s {
        Stmt::Function { name_span, .. } => Some(*name_span),
        _ => None,
    }) {
        return Err(InlineError {
            span,
            message: format!(
                "{what} declares a nested function -- declare it at the top level of the code block instead"
            ),
        });
    }
    let outside_a_loop = |s: &Stmt| !matches!(s, Stmt::For { .. } | Stmt::While { .. });
    if let Some((to, span)) = Stmt::find_map(body, &outside_a_loop, &mut |s| match s {
        Stmt::Leave { to, span } => Some((*to, *span)),
        _ => None,
    }) {
        let word = if to == Region::Trip { "continue" } else { "break" };
        return Err(InlineError {
            span,
            message: format!("`{word}` is only valid inside a loop"),
        });
    }
    Ok(())
}

/// The function and the arguments of a call named `name` when it calls `unpack` or `pack`, the value first, so
/// `unpack(b, layout)` and `b.unpack(layout)` give the same. `None` for any other call.
fn layout_call(name: &str, args: &[Expr], span: Span) -> Option<(&'static str, Vec<Expr>)> {
    let layout = |n: &str| [unpack::UNPACK, unpack::PACK].into_iter().find(|f| *f == n);
    if let Some(f) = layout(name) {
        return (!args.is_empty()).then(|| (f, args.to_vec()));
    }
    let (recv, method) = name.rsplit_once('.')?;
    let f = layout(method).filter(|_| recv != "Object")?;
    let recv = Expr::new(span, ExprKind::Field(recv.to_string()));
    Some((f, std::iter::once(recv).chain(args.iter().cloned()).collect()))
}

/// `e`, leaving a null in its place.
fn take(e: &mut Expr) -> Expr {
    let null = Expr::new(e.span, ExprKind::Literal(Value::Null));
    std::mem::replace(e, null)
}

impl Inliner {
    fn tmp(&mut self, name: &str) -> String {
        self.next_tmp += 1;
        format!("__inl{}_{}", self.next_tmp, name)
    }

    /// A local for the user's name `name`, a parameter or a local of `body`.
    fn user_local(&mut self, name: &str, body: &[Stmt]) -> String {
        let local = self.tmp(name);
        if arrow_writes(body, name) {
            self.arrow_written.insert(local.clone());
        }
        local
    }

    /// The function `name` holds, from the innermost scope out.
    fn lookup(&self, name: &str) -> Option<&Bound> {
        self.scopes.iter().rev().find_map(|s| s.get(name))
    }

    /// Whether `name` holds one of the pipeline's own functions. A built-in's name read bare is a field's.
    fn user_function(&self, name: &str) -> bool {
        !resolve::is_builtin(name) && self.lookup(name).is_some()
    }

    /// The function `e` is, where it is one: an arrow, which sees the scopes it is written in, or a name holding one.
    fn function_value(&mut self, e: &Expr) -> Result<Option<Bound>, InlineError> {
        match &e.kind {
            ExprKind::Arrow(f) => {
                check_body(&f.body, "an arrow")?;
                self.next_arrow += 1;
                Ok(Some(Bound {
                    function: Rc::new(f.clone()),
                    id: format!("arrow {}", self.next_arrow),
                    scopes: Some(Rc::new(self.scopes.clone())),
                }))
            }
            ExprKind::Field(n) if self.user_function(n) => Ok(self.lookup(n).cloned()),
            _ => Ok(None),
        }
    }

    /// The function a call names, with its arguments. A method call of one is a call of it with the receiver first,
    /// as a built-in's is, so `xs.map(f)` is `map(xs, f)`. `Object` is a namespace, not a receiver.
    fn callee(&self, name: &str, args: &[Expr], span: Span) -> Option<(String, Vec<Expr>)> {
        if self.lookup(name).is_some() {
            return Some((name.to_string(), args.to_vec()));
        }
        let (recv, method) = name.rsplit_once('.')?;
        if recv == "Object" {
            return None;
        }
        self.lookup(method)?;
        let recv = Expr::new(span, ExprKind::Field(recv.to_string()));
        Some((
            method.to_string(),
            std::iter::once(recv).chain(args.iter().cloned()).collect(),
        ))
    }

    /// `stmts`, expanded in a scope of their own.
    fn block(&mut self, stmts: &[Stmt]) -> Result<Vec<Stmt>, InlineError> {
        self.scopes.push(Scope::new());
        let mut out = Vec::with_capacity(stmts.len());
        let expanded = stmts.iter().try_for_each(|stmt| match stmt {
            Stmt::Function { .. } => Ok(()),
            Stmt::Return(e) => Err(InlineError {
                span: e.span,
                message: "`return` is only valid inside a `function` body".into(),
            }),
            _ => self.stmt(stmt, &mut out),
        });
        self.scopes.pop();
        expanded.map(|()| out)
    }

    /// Runs `f` `levels` deeper, or refuses past the parser's bound. The bodies of calls nested in one another add up.
    fn deeper<T>(
        &mut self,
        span: Span,
        levels: u32,
        f: impl FnOnce(&mut Self) -> Result<T, InlineError>,
    ) -> Result<T, InlineError> {
        let inner = self.depth.deeper(levels).ok_or_else(|| too_deep(span))?;
        let at = std::mem::replace(&mut self.depth, inner);
        let r = f(self);
        self.depth = at;
        r
    }

    fn stmt(&mut self, stmt: &Stmt, out: &mut Vec<Stmt>) -> Result<(), InlineError> {
        let span = stmt.head_span().unwrap_or_default();
        self.deeper(span, 1, |i| i.stmt_inner(stmt, out))
    }

    fn stmt_inner(&mut self, stmt: &Stmt, out: &mut Vec<Stmt>) -> Result<(), InlineError> {
        self.refuse_function_name(stmt)?;
        match stmt {
            // The "assigns nothing" check runs here, before `emit_while` adds an assignment of its own.
            Stmt::While { cond, body, .. } => {
                if !assigns_anything(body) {
                    return Err(InlineError {
                        span: cond.span,
                        message: "a `while` body that assigns nothing can never change its \
                                  own condition, so the loop either runs zero times or \
                                  forever -- assign something the condition reads"
                            .into(),
                    });
                }
                let body = self.block(body)?;
                self.emit_while(cond, body, out)
            }
            Stmt::Let { name, name_span, value } => match self.function_value(value)? {
                // `name` holds the function from here on: nothing runs, and nothing is written.
                Some(bound) => {
                    own_name(name, *name_span)?;
                    self.scopes
                        .last_mut()
                        .expect("a block's scope")
                        .insert(name.clone(), bound);
                    Ok(())
                }
                None => self.each(stmt, out),
            },
            Stmt::Expr(Expr {
                kind: ExprKind::Call { name, args },
                span,
                ..
            }) => match self.callee(name, args, *span) {
                Some((name, args)) => self.call_stmt(&name, &args, *span, out),
                None => self.each(stmt, out),
            },
            // Each arm writes the target itself, so an exception there names it.
            Stmt::Assign {
                value:
                    Expr {
                        kind: ExprKind::Ternary { cond, then, else_ },
                        ..
                    },
                ..
            } => {
                let arm = |side: &Expr| {
                    let mut write = stmt.clone();
                    *write.exprs_mut()[0] = side.clone();
                    vec![write]
                };
                let (cond, then, else_) = ((**cond).clone(), arm(then), arm(else_));
                self.each(&Stmt::If { cond, then, else_ }, out)
            }
            Stmt::Function { .. } | Stmt::Return(_) => {
                unreachable!("handled by `block` before reaching here")
            }
            _ => self.each(stmt, out),
        }
    }

    /// `stmt` with each expression and block in it expanded.
    fn each(&mut self, stmt: &Stmt, out: &mut Vec<Stmt>) -> Result<(), InlineError> {
        let mut stmt = stmt.clone();
        for e in stmt.exprs_mut() {
            self.rewrite(e, out)?;
        }
        for b in stmt.blocks_mut() {
            *b = self.block(b)?;
        }
        out.push(stmt);
        Ok(())
    }

    /// Refuses a write, a declaration, a value's `let` or a loop variable under a name that holds a function: one name
    /// is one thing.
    fn refuse_function_name(&self, stmt: &Stmt) -> Result<(), InlineError> {
        let (name, span) = match stmt {
            Stmt::Let { name, name_span, .. } | Stmt::Declare { name, name_span, .. } => (name, *name_span),
            Stmt::Assign {
                target, target_span, ..
            }
            | Stmt::IndexAssign {
                target, target_span, ..
            } => (target, *target_span),
            Stmt::For { var, var_span, .. } => (var, *var_span),
            _ => return Ok(()),
        };
        let head = user_names(tree::head(name));
        if !self.user_function(&head) {
            return Ok(());
        }
        Err(InlineError {
            span,
            message: format!("`{head}` names a function; give the value a name of its own"),
        })
    }

    /// `expr`, rewriting a copy of `e`.
    fn expr(&mut self, e: &Expr, out: &mut Vec<Stmt>) -> Result<Expr, InlineError> {
        let mut e = e.clone();
        self.rewrite(&mut e, out)?;
        Ok(e)
    }

    /// Rewrite an expression in place, hoisting statements onto `out`.
    fn rewrite(&mut self, e: &mut Expr, out: &mut Vec<Stmt>) -> Result<(), InlineError> {
        self.deeper(e.span, 1, |i| i.rewrite_inner(e, out))
    }

    fn rewrite_inner(&mut self, e: &mut Expr, out: &mut Vec<Stmt>) -> Result<(), InlineError> {
        let span = e.span;
        match &e.kind {
            ExprKind::Call { name, args } => {
                if let Some((f, args)) = layout_call(name, args, span) {
                    *e = self.layout_value(f, &args, span, out)?;
                    return Ok(());
                }
                if let Some((name, args)) = self.callee(name, args, span) {
                    *e = self.call_value(&name, &args, span, out)?;
                    return Ok(());
                }
            }
            ExprKind::Arrow(_) => {
                return Err(InlineError {
                    span,
                    message: "a function is a value only where it is called, passed to a function, or bound with \
                              `let`"
                        .into(),
                });
            }
            ExprKind::Field(n) if self.user_function(n) => {
                return Err(InlineError {
                    span,
                    message: format!("`{n}` is a function: call it, pass it to a function, or bind it with `let`"),
                });
            }
            ExprKind::Ternary { .. } => return self.ternary(e, out),
            ExprKind::Binary {
                op: BinOp::And | BinOp::Or | BinOp::Coalesce,
                ..
            } => return self.logic(e, out),
            _ => {}
        }
        // Operands run left to right. Where one runs statements, each is computed into a local at its turn.
        let mut runs = Vec::new();
        for operand in e.children_mut() {
            let mut before = Vec::new();
            self.rewrite(operand, &mut before)?;
            runs.push(before);
        }
        if runs.iter().any(|before| !before.is_empty()) {
            for (operand, mut before) in e.children_mut().into_iter().zip(runs) {
                out.append(&mut before);
                self.hold(operand, out);
            }
        }
        Ok(())
    }

    /// `cond ? then : else_`, as a local that `value = cond ? then : else_;` writes.
    fn ternary(&mut self, e: &mut Expr, out: &mut Vec<Stmt>) -> Result<(), InlineError> {
        let value = self.tmp("value");
        let read = Expr::held(&value, e);
        out.push(Stmt::local(value.clone(), seed(None, e.span)));
        let write = Stmt::write(value, std::mem::replace(e, read));
        self.stmt(&write, out)
    }

    /// `lhs && rhs`, `lhs || rhs` or `lhs ?? rhs`, where `rhs` is a `?:` that computes it only on the rows `lhs` leaves
    /// undecided.
    fn logic(&mut self, e: &mut Expr, out: &mut Vec<Stmt>) -> Result<(), InlineError> {
        let span = e.span;
        let ExprKind::Binary { op, lhs, rhs } = &mut e.kind else {
            unreachable!("called on an operator")
        };
        self.rewrite(lhs, out)?;
        self.hold(lhs, out);
        let left = (**lhs).clone();
        let right = take(rhs);
        let none = Expr::new(span, ExprKind::Literal(Value::Null));
        let (cond, then, else_) = match op {
            BinOp::And => (left, right, none),
            BinOp::Or => (left, none, right),
            _ => {
                let (name, args) = ("isNull".into(), vec![left]);
                (Expr::new(span, ExprKind::Call { name, args }), right, none)
            }
        };
        let (cond, then, else_) = (Box::new(cond), Box::new(then), Box::new(else_));
        **rhs = Expr::new(span, ExprKind::Ternary { cond, then, else_ });
        self.ternary(rhs, out)
    }

    /// Computes `e` into a local, which `e` then reads.
    fn hold(&mut self, e: &mut Expr, out: &mut Vec<Stmt>) {
        let local = self.tmp("left");
        let read = Expr::held(&local, e);
        out.push(Stmt::local(local, std::mem::replace(e, read)));
    }

    /// Whether a call of `name` is the outermost of a declared function that calls itself by name, which expands to a
    /// loop. An arrow has no name of its own to call: a name in its body is a parameter's or its scope's.
    fn recurs(&self, name: &str, bound: &Bound) -> bool {
        bound.id == name && !self.active.iter().any(|(_, n)| n == name) && calls_itself(&bound.function.body, name)
    }

    /// The value of a call of the function `name` holds.
    fn call_value(&mut self, name: &str, args: &[Expr], span: Span, out: &mut Vec<Stmt>) -> Result<Expr, InlineError> {
        let bound = self.lookup(name).cloned().expect("a callee holds a function");
        // Checked on the callee's body, so the loop is built at the outermost call site.
        if self.recurs(name, &bound) {
            return self.tail_recursive_value(name, &bound, span, args, out);
        }
        let (body, caller) = self.enter(name, &bound, args, span, out)?;
        let value = self.body_value(name, &body, bound.function.ret.as_ref(), span, out);
        self.leave(caller);
        value
    }

    /// The value of a call of `unpack` or `pack`, named `f`: the function its layout is, called on its value.
    fn layout_value(
        &mut self,
        f: &'static str,
        args: &[Expr],
        span: Span,
        out: &mut Vec<Stmt>,
    ) -> Result<Expr, InlineError> {
        let function = if f == unpack::UNPACK {
            unpack::function(args, span)
        } else {
            unpack::pack_function(args, span)
        };
        let function = function.map_err(|message| InlineError { span, message })?;
        let id = self.tmp(f);
        let bound = Bound {
            function: Rc::new(function),
            id: id.clone(),
            scopes: None,
        };
        self.scopes.push(Scope::from([(id.clone(), bound)]));
        let value = self.call_value(&id, &args[..1], span, out);
        self.scopes.pop();
        value
    }

    /// A call standing alone: its body runs, and a value it returns is dropped.
    fn call_stmt(&mut self, name: &str, args: &[Expr], span: Span, out: &mut Vec<Stmt>) -> Result<(), InlineError> {
        let bound = self.lookup(name).cloned().expect("a callee holds a function");
        if self.recurs(name, &bound) {
            let value = self.tail_recursive_value(name, &bound, span, args, out)?;
            out.push(Stmt::Expr(value));
            return Ok(());
        }
        let (body, caller) = self.enter(name, &bound, args, span, out)?;
        let body = leave_at_return(&body, &mut |e| {
            vec![Stmt::Expr(returned(name, bound.function.ret.as_ref(), e))]
        });
        let ran = self.block(&body).map(|body| out.push(Stmt::Body(body)));
        self.leave(caller);
        ran
    }

    /// Binds `args` to the parameters of `bound`, each evaluated once and in order in the caller's scope, then enters
    /// its body's scope: the scopes it was written in, and its parameters'. A function given as an argument binds its
    /// parameter; any other value is a local of the parameter's type, where one is written. Gives the body, its locals
    /// renamed so two calls never collide, and the caller's scopes, which `leave` restores.
    fn enter(
        &mut self,
        name: &str,
        bound: &Bound,
        args: &[Expr],
        span: Span,
        out: &mut Vec<Stmt>,
    ) -> Result<(Vec<Stmt>, Vec<Scope>), InlineError> {
        let f = Rc::clone(&bound.function);
        if self.active.len() >= MAX_INLINE_DEPTH {
            return Err(InlineError {
                span,
                message: format!(
                    "calls nest more than {MAX_INLINE_DEPTH} deep at `{name}`; inlining \
                     multiplies, so this would expand without bound"
                ),
            });
        }
        self.inlined += 1;
        if self.inlined > MAX_INLINED_CALLS {
            return Err(InlineError {
                span,
                message: format!("more than 10,000 calls inlined at `{name}`"),
            });
        }
        if args.len() != f.params.len() {
            return Err(InlineError {
                span,
                message: format!("`{name}` takes {} argument(s), found {}", f.params.len(), args.len()),
            });
        }

        let mut params = Scope::new();
        let mut renames: HashMap<String, String> = HashMap::new();
        let mut key = bound.id.clone();
        for (Parameter { name: param, ty, .. }, arg) in f.params.iter().zip(args) {
            if let Some(value) = self.function_argument(name, param, ty.as_ref(), arg)? {
                key = format!("{key} {}", value.id);
                params.insert(param.clone(), value);
                continue;
            }
            let arg = self.expr(arg, out)?;
            // A local the inliner made is one nothing in this call can write, unless an arrow written beside it does: a
            // parameter the body leaves alone is it.
            if let (None, ExprKind::Field(n)) = (ty, &arg.kind)
                && is_temporary(n)
                && !self.arrow_written.contains(n)
                && !writes(&f.body, param)
            {
                renames.insert(param.clone(), n.clone());
                continue;
            }
            let local = self.user_local(param, &f.body);
            out.push(Stmt::local(
                local.clone(),
                check_optional(ty.as_ref(), arg, argument(name, param)),
            ));
            renames.insert(param.clone(), local);
        }
        // The same function, given the same functions, inside itself.
        if self.active.iter().any(|(k, _)| *k == key) {
            let chain: Vec<&str> = self.active.iter().map(|(_, n)| n.as_str()).chain([name]).collect();
            return Err(InlineError {
                span,
                message: format!(
                    "`{name}` calls itself ({}) -- recursion has no bounded expansion, so it \
                     cannot be inlined",
                    chain.join(" -> ")
                ),
            });
        }

        let scopes = match &bound.scopes {
            Some(scopes) => (**scopes).clone(),
            None => vec![self.scopes[0].clone()],
        };
        let holds = |n: &str| params.contains_key(n) || scopes.iter().any(|s| s.contains_key(n));
        let mut body = f.body.clone();
        // The prelude's code is not code the author wrote, so an error in it points at the call.
        if bound.scopes.is_none() && PRELUDE_FUNCTIONS.contains(&bound.id.as_str()) {
            body.iter_mut().for_each(|stmt| unpack::at_span(stmt, span));
        }
        let locals = self.rename_body(&mut body, &renames, &holds);
        if let Some(bad) = declared_local(&f.body, &|n| renames.contains_key(n) || locals.contains(n)) {
            let what = if f.param_names().any(|p| p == tree::head(bad)) {
                "a parameter"
            } else {
                "a local"
            };
            return Err(InlineError {
                span,
                message: format!("`{bad}` is {what} of `{name}`: its type is its signature's or its value's"),
            });
        }
        let caller = std::mem::replace(&mut self.scopes, scopes);
        self.scopes.push(params);
        self.active.push((key, name.to_string()));
        Ok((body, caller))
    }

    /// The function `arg` is, for `name`'s parameter `param` of type `ty`, or `None` where it is a value. A typed
    /// parameter takes a value.
    fn function_argument(
        &mut self,
        name: &str,
        param: &str,
        ty: Option<&DataType>,
        arg: &Expr,
    ) -> Result<Option<Bound>, InlineError> {
        let value = self.function_value(arg)?;
        if value.is_some() && ty.is_some() {
            return Err(InlineError {
                span: arg.span,
                message: format!("argument `{param}` of `{name}` has a type, so it takes a value, not a function"),
            });
        }
        Ok(value)
    }

    /// `body` with each local of a function renamed, its parameters by `params`: an arrow passed in reads its own
    /// names, which a local or a loop variable of the body must not shadow. A `let` of a function, an arrow or a name
    /// `holds` or such a `let` bound, names a function, and holds no value to rename. The user's names of the locals
    /// renamed.
    fn rename_body(
        &mut self,
        body: &mut [Stmt],
        params: &HashMap<String, String>,
        holds: &impl Fn(&str) -> bool,
    ) -> HashSet<String> {
        let whole = body.to_vec();
        let (mut functions, mut locals) = (HashSet::new(), HashSet::new());
        rename(body, params, &mut |name, value| {
            let function = match value.map(|v| &v.kind) {
                Some(ExprKind::Arrow(_)) => true,
                Some(ExprKind::Field(n)) => functions.contains(n) || holds(n),
                _ => false,
            };
            if function {
                functions.insert(name.to_string());
                return None;
            }
            locals.insert(name.to_string());
            Some(self.user_local(name, &whole))
        });
        locals
    }

    /// Back in the caller's scopes, after `enter`.
    fn leave(&mut self, caller: Vec<Scope>) {
        self.active.pop();
        self.scopes = caller;
    }

    /// A self-recursive function, compiled as a loop.
    ///
    /// Every self-call must be the whole of a `return`. The call site binds the arguments to locals, then loops until a
    /// non-tail `return` sets `done`/`ret`; each tail call computes its arguments into temporaries before rebinding, so
    /// `f(b, a)` swaps rather than clobbers. A parameter every tail call passes through unchanged is bound once outside
    /// the loop, which is what lets an `Array` parameter work.
    fn tail_recursive_value(
        &mut self,
        name: &str,
        bound: &Bound,
        span: Span,
        args: &[Expr],
        out: &mut Vec<Stmt>,
    ) -> Result<Expr, InlineError> {
        let Function {
            params,
            ret: ret_ty,
            body,
        } = (*bound.function).clone();
        if args.len() != params.len() {
            return Err(InlineError {
                span,
                message: format!("`{name}` takes {} argument(s), found {}", params.len(), args.len()),
            });
        }
        if let Some(bad) = non_tail_self_call(&body, name) {
            return Err(InlineError {
                span: bad,
                message: format!(
                    "`{name}` calls itself somewhere other than in tail position. A recursive \
                     function here is compiled as a loop, which only works when the call is \
                     the whole of a `return` -- `return {name}(...)`, not `return {name}(...) \
                     + 1` and not inside a ternary (both of whose branches evaluate). Rewrite \
                     it with an accumulator parameter: pass the pending work forward instead \
                     of doing it on the way back"
                ),
            });
        }
        must_return(name, &body, span)?;

        let invariant: Vec<bool> = (0..params.len())
            .map(|i| {
                tail_calls(&body, name)
                    .iter()
                    .all(|call_args| matches!(&call_args[i].kind, ExprKind::Field(f) if *f == params[i].name))
            })
            .collect();

        let locals: Vec<String> = params.iter().map(|p| self.user_local(&p.name, &body)).collect();
        // A function is no value a trip can rebind: it is bound once, so every tail call passes it unchanged.
        let mut functions = Scope::new();
        for (idx, ((Parameter { name: param, ty, .. }, local), arg)) in params.iter().zip(&locals).zip(args).enumerate()
        {
            if let Some(value) = self.function_argument(name, param, ty.as_ref(), arg)? {
                if !invariant[idx] {
                    return Err(InlineError {
                        span: arg.span,
                        message: format!("`{param}` is a function, so `{name}` must pass it to itself unchanged"),
                    });
                }
                functions.insert(param.clone(), value);
                continue;
            }
            let arg = self.expr(arg, out)?;
            out.push(Stmt::local(
                local.clone(),
                check_optional(ty.as_ref(), arg, argument(name, param)),
            ));
        }
        let renames: HashMap<String, String> = params
            .iter()
            .zip(&locals)
            .filter(|(p, _)| !functions.contains_key(&p.name))
            .map(|(p, l)| (p.name.clone(), l.clone()))
            .collect();
        if let Some(bad) = declared_local(&body, &|n| renames.contains_key(n)) {
            return Err(InlineError {
                span,
                message: format!("`{bad}` is a parameter of `{name}`: its type is in the signature"),
            });
        }
        let scopes = match &bound.scopes {
            Some(scopes) => (**scopes).clone(),
            None => vec![self.scopes[0].clone()],
        };
        let holds = |n: &str| functions.contains_key(n) || scopes.iter().any(|s| s.contains_key(n));
        let mut body = body;
        self.rename_body(&mut body, &renames, &holds);

        let done = self.tmp("done");
        let ret = self.tmp("ret");
        out.push(Stmt::local(done.clone(), lit_bool(false, span)));
        out.push(Stmt::local(ret.clone(), seed(ret_ty.as_ref(), span)));

        // A tail call computes its arguments into temporaries before rebinding, and leaves the body for the next trip;
        // any other `return` sets the result and ends the loop too.
        let body = leave_at_return(&body, &mut |e| {
            let mut written = Vec::new();
            match &e.kind {
                ExprKind::Call { name: n, args } if n == name => {
                    let mut temps = Vec::with_capacity(args.len());
                    for (idx, arg) in args.iter().enumerate() {
                        if invariant[idx] {
                            temps.push(None);
                            continue;
                        }
                        // A tail call's argument meets its parameter as the first call's does.
                        let site = argument(name, &params[idx].name);
                        let t = self.tmp("arg");
                        written.push(Stmt::local(
                            t.clone(),
                            check_optional(params[idx].ty.as_ref(), arg.clone(), site),
                        ));
                        temps.push(Some(t));
                    }
                    for (local, t) in locals.iter().zip(temps) {
                        let Some(t) = t else { continue };
                        written.push(Stmt::write(local.clone(), Expr::new(span, ExprKind::Field(t))));
                    }
                }
                _ => {
                    written.push(Stmt::write(ret.clone(), returned(name, ret_ty.as_ref(), e)));
                    written.push(assign_true(&done, span));
                }
            }
            written
        });
        let caller = std::mem::replace(&mut self.scopes, scopes);
        self.scopes.push(functions);
        self.active.push((name.to_string(), name.to_string()));
        let r = self.block(&body);
        self.leave(caller);
        let body = r?;

        out.push(Stmt::While {
            cond: Expr::unary(span, UnOp::Not, Expr::new(span, ExprKind::Field(done))),
            body: vec![Stmt::Body(body)],
            next: Vec::new(),
        });
        Ok(Expr::new(span, ExprKind::Field(ret)))
    }

    /// The value a body returns, hoisting its statements onto `out`: a local, which each `return` writes before it leaves
    /// the `Body`.
    fn body_value(
        &mut self,
        name: &str,
        body: &[Stmt],
        ret_ty: Option<&DataType>,
        span: Span,
        out: &mut Vec<Stmt>,
    ) -> Result<Expr, InlineError> {
        must_return(name, body, span)?;
        let ret = self.tmp("ret");
        out.push(Stmt::local(ret.clone(), seed(ret_ty, span)));
        let body = leave_at_return(body, &mut |e| vec![Stmt::write(ret.clone(), returned(name, ret_ty, e))]);
        out.push(Stmt::Body(self.block(&body)?));
        Ok(Expr::new(span, ExprKind::Field(ret)))
    }

    /// Emits a `while`, its condition computed into a flag before the loop and again in `next`: `while (f(x)) { B }`
    /// becomes `<f(x)>; let c = ...; while (c) { B }` with `next` `<f(x)>; c = ...`.
    fn emit_while(&mut self, cond: &Expr, body: Vec<Stmt>, out: &mut Vec<Stmt>) -> Result<(), InlineError> {
        let span = cond.span;
        let first = self.expr(cond, out)?;
        let flag = self.tmp("cond");
        out.push(Stmt::local(flag.clone(), first));
        let (mut next, mut again) = (Vec::new(), cond.clone());
        self.rewrite(&mut again, &mut next)?;
        next.push(Stmt::write(flag.clone(), again));
        out.push(Stmt::While {
            cond: Expr::new(span, ExprKind::Field(flag)),
            body,
            next,
        });
        Ok(())
    }
}

fn assigns_anything(stmts: &[Stmt]) -> bool {
    Stmt::any(stmts, &|s| !matches!(s, Stmt::Function { .. }), &mut |s| {
        matches!(s, Stmt::Assign { .. } | Stmt::IndexAssign { .. })
    })
}

/// `stmts` with each `return e` replaced by what `write` gives for `e`, then a leave of the function's body. A nested
/// `function` is its own.
fn leave_at_return(stmts: &[Stmt], write: &mut impl FnMut(&Expr) -> Vec<Stmt>) -> Vec<Stmt> {
    let mut out = Vec::with_capacity(stmts.len());
    for stmt in stmts {
        match stmt {
            Stmt::Return(e) => {
                out.extend(write(e));
                out.push(Stmt::Leave {
                    to: Region::Body,
                    span: e.span,
                });
            }
            Stmt::Function { .. } => out.push(stmt.clone()),
            _ => {
                let mut stmt = stmt.clone();
                for b in stmt.blocks_mut() {
                    *b = leave_at_return(b, write);
                }
                out.push(stmt);
            }
        }
    }
    out
}

fn assign_true(name: &str, span: Span) -> Stmt {
    Stmt::write(name.to_string(), lit_bool(true, span))
}

fn lit_bool(v: bool, span: Span) -> Expr {
    Expr::new(span, ExprKind::Literal(Value::Bool(v)))
}

/// Whether every path through `stmts` reaches a `return`.
/// Refuses a body with a path that reaches its end without returning: a call must have a value on every row.
fn must_return(name: &str, body: &[Stmt], span: Span) -> Result<(), InlineError> {
    if always_returns(body) {
        return Ok(());
    }
    let message = if body.iter().any(contains_return) {
        format!(
            "`{name}` has a path that reaches the end without returning, so a call \
             to it would have no value on that path -- every branch must return \
             (an `if` with no `else` leaves the fall-through open)"
        )
    } else {
        format!(
            "`{name}` must end in `return <expr>;` (or an `if`/`else` where both \
             branches do) -- a call has to have a value"
        )
    };
    Err(InlineError { span, message })
}

fn always_returns(stmts: &[Stmt]) -> bool {
    stmts.iter().any(|s| match s {
        Stmt::Return(_) => true,
        Stmt::If { then, else_, .. } => !else_.is_empty() && always_returns(then) && always_returns(else_),
        Stmt::Try { body, catches, finally } => {
            always_returns(finally) || always_returns(body) && catches.iter().all(|c| always_returns(&c.2))
        }
        _ => false,
    })
}

/// The span of the first call of `name` in `e` or inside it.
fn call_of(e: &Expr, name: &str) -> Option<Span> {
    e.find_map(&mut |e| matches!(&e.kind, ExprKind::Call { name: n, .. } if n == name).then_some(e.span))
}

/// Whether `body` calls `name` anywhere.
fn calls_itself(body: &[Stmt], name: &str) -> bool {
    Stmt::any(body, &|_| true, &mut |s| {
        s.exprs().into_iter().any(|e| call_of(e, name).is_some())
    })
}

/// The span of a self-call that is not the whole of a `return`.
fn non_tail_self_call(body: &[Stmt], name: &str) -> Option<Span> {
    Stmt::find_map(body, &|_| true, &mut |s| match s {
        Stmt::Return(Expr {
            kind: ExprKind::Call { name: n, args },
            ..
        }) if n == name => args.iter().find_map(|a| call_of(a, name)),
        s => s.exprs().into_iter().find_map(|e| call_of(e, name)),
    })
}

/// Every tail call's argument list, in source order.
fn tail_calls<'a>(body: &'a [Stmt], name: &str) -> Vec<&'a [Expr]> {
    let mut out = Vec::new();
    Stmt::find_map::<()>(body, &|_| true, &mut |s| {
        if let Stmt::Return(Expr {
            kind: ExprKind::Call { name: n, args },
            ..
        }) = s
            && n == name
        {
            out.push(args.as_slice());
        }
        None
    });
    out
}

fn contains_return(stmt: &Stmt) -> bool {
    Stmt::any(
        std::slice::from_ref(stmt),
        &|s| !matches!(s, Stmt::Function { .. }),
        &mut |s| matches!(s, Stmt::Return(_)),
    )
}

/// Rename, in `stmts`, each local `map` names, and each name whose head is a local `map` names. A function's own
/// locals keep their names here: they are renamed when it is called. Each `let` and loop variable takes the name
/// `fresh` gives it, from where it is bound to the end of its block, as the compiler scopes it; one `fresh` leaves as
/// it is hides a same-named local of `map` there.
fn rename(
    stmts: &mut [Stmt],
    map: &HashMap<String, String>,
    fresh: &mut impl FnMut(&str, Option<&Expr>) -> Option<String>,
) {
    let mut map = std::borrow::Cow::Borrowed(map);
    for stmt in stmts {
        let names: Vec<&mut String> = match stmt {
            // A function reads the names where it was written. Its parameters and its own locals are its own, renamed
            // where it is called.
            Stmt::Function { function, .. } => {
                let mut inner = map.clone().into_owned();
                for name in function.param_names() {
                    inner.remove(name);
                }
                rename(&mut function.body, &inner, &mut own_locals);
                continue;
            }
            Stmt::Let { name, value, .. } => {
                rename_expr(value, &map);
                let renamed = fresh(name, Some(value));
                bind(map.to_mut(), name, renamed);
                continue;
            }
            Stmt::For {
                var, iterable, body, ..
            } => {
                rename_expr(iterable, &map);
                let mut inner = map.clone().into_owned();
                let renamed = fresh(var, None);
                bind(&mut inner, var, renamed);
                rename(body, &inner, fresh);
                continue;
            }
            Stmt::Assign { target, .. } | Stmt::IndexAssign { target, .. } | Stmt::Declare { name: target, .. } => {
                vec![target]
            }
            Stmt::Unroll { field, .. } => vec![field],
            // A `catch` variable is a local of its `catch` block, as a loop's variable is of its body.
            Stmt::Try { body, catches, finally } => {
                rename(body, &map, fresh);
                rename(finally, &map, fresh);
                for (var, _, catch) in catches {
                    let mut inner = map.clone().into_owned();
                    if let Some((var, _)) = var {
                        let renamed = fresh(var, None);
                        bind(&mut inner, var, renamed);
                    }
                    rename(catch, &inner, fresh);
                }
                continue;
            }
            _ => Vec::new(),
        };
        for name in names {
            if let Some(renamed) = map.get(name).cloned().or_else(|| rename_head(name, &map)) {
                *name = renamed;
            }
        }
        for e in stmt.exprs_mut() {
            rename_expr(e, &map);
        }
        for b in stmt.blocks_mut() {
            rename(b, &map, fresh);
        }
    }
}

/// A function's or an arrow's own local keeps its name: it is renamed where the function is called.
fn own_locals(_: &str, _: Option<&Expr>) -> Option<String> {
    None
}

/// `name` bound afresh in `map`: as `renamed` where it is one, else as itself, hiding a same-named outer local.
fn bind(map: &mut HashMap<String, String>, name: &mut String, renamed: Option<String>) {
    match renamed {
        Some(renamed) => {
            map.insert(name.clone(), renamed.clone());
            *name = renamed;
        }
        None => _ = map.remove(name.as_str()),
    }
}

/// `name` with a renamed local at its head. The lexer joins a dotted chain into one name, so `p.key` and the receiver
/// of `xs.length()` name the local `p` or `xs` only up to their first dot. The longest renamed prefix wins.
fn rename_head(name: &str, map: &HashMap<String, String>) -> Option<String> {
    let above: Vec<&str> = tree::ancestors(name).collect();
    above
        .into_iter()
        .rev()
        .find_map(|at| map.get(at).map(|local| format!("{local}{}", &name[at.len()..])))
}

fn rename_expr(e: &mut Expr, map: &HashMap<String, String>) {
    match &mut e.kind {
        ExprKind::Field(name) => {
            if let Some(renamed) = map.get(name).cloned().or_else(|| rename_head(name, map)) {
                *name = renamed;
            }
        }
        // Only a receiver: a bare name here is a function, which no local shadows.
        ExprKind::Call { name, .. } => {
            if let Some(renamed) = rename_head(name, map) {
                *name = renamed;
            }
        }
        // An arrow's parameters and its own locals shadow same-named locals of the enclosing body. Its names are its
        // own, renamed where it is called.
        ExprKind::Arrow(f) => {
            let mut inner = map.clone();
            for name in f.param_names() {
                inner.remove(name);
            }
            return rename(&mut f.body, &inner, &mut |_, _| None);
        }
        _ => {}
    }
    for c in e.children_mut() {
        rename_expr(c, map);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The prelude's code is not code the author wrote: a call of `map` expands to it at the call's place, inside the
    /// author's text, so an error in it underlines the call.
    #[test]
    fn the_prelude_expands_at_the_call() {
        let src = "y = [1].map(x => x);";
        let mut out = expand(&parse::parse_block(src).unwrap()).unwrap_or_else(|e| panic!("{}", e.message));
        let past_the_text = Stmt::find_map(&out, &|_| true, &mut |s| {
            (s.exprs().into_iter())
                .find_map(|e| e.find_map(&mut |e| (e.span.end as usize > src.len()).then_some(e.span)))
        });
        assert_eq!(past_the_text, None);
        fn names_past(stmts: &mut [Stmt], len: usize) -> Option<Span> {
            stmts.iter_mut().find_map(|s| {
                let own = s.spans_mut().into_iter().map(|s| *s).find(|s| s.end as usize > len);
                own.or_else(|| s.blocks_mut().into_iter().find_map(|b| names_past(b, len)))
            })
        }
        assert_eq!(names_past(&mut out, src.len()), None);
    }

    /// An error about a name a statement binds or writes underlines that name.
    #[test]
    fn an_error_about_a_name_underlines_the_name() {
        let cases = [
            ("__inlx = 1;", "__inlx"),
            ("let __inlx = 1;", "__inlx"),
            ("__inlx: i64;", "__inlx"),
            ("__inlx[y] = 1;", "__inlx"),
            ("delete(y, __inlx);", "__inlx"),
            ("for (let __inlx of [1]) { y = 1; }", "__inlx"),
            ("function f(__inlx): i64 { return 1; }", "__inlx"),
            ("try { y = 1; } catch (__inlx) { y = 2; }", "__inlx"),
            ("y = [1].map(__inlx => 1);", "__inlx"),
            ("function f(): i64 { return 1; }\nf = 1;", "f"),
            ("function map(): i64 { return 1; }", "map"),
        ];
        for (src, name) in cases {
            let Err(e) = expand(&parse::parse_block(src).unwrap()) else {
                panic!("`{src}` expanded");
            };
            let at = e.span.start as usize..e.span.end as usize;
            assert_eq!(&src[at], name, "`{src}`: {}", e.message);
        }
    }

    /// Calls nested in one another add up their depth, wherever in a body each stands, and are refused past the bound.
    #[test]
    fn nested_calls_add_up_their_depth() {
        let chain = |calls: usize, body: fn(usize, &str) -> String| {
            let fs: String = (1..calls).map(|k| body(k, &" + 1".repeat(100))).collect();
            format!("{fs}function f{calls}(v: i64): i64 {{ return v; }} y = f1(x);")
        };
        let bodies: [fn(usize, &str) -> String; 2] = [
            |k, sum| format!("function f{k}(v: i64): i64 {{ return f{}(v){sum}; }} ", k + 1),
            |k, sum| {
                format!(
                    "function f{k}(v: i64): i64 {{ let t = f{}(v){sum}; return t; }} ",
                    k + 1
                )
            },
        ];
        for body in bodies {
            assert!(expand(&parse::parse_block(&chain(1, body)).unwrap()).is_ok());
            let Err(e) = expand(&parse::parse_block(&chain(20, body)).unwrap()) else {
                panic!("calls past the bound expanded");
            };
            assert!(e.message.contains("nests more than"), "{}", e.message);
        }
    }

    /// A call's body stands as deep as the call does: the depth of the expression the call is in and that of its body
    /// add up.
    #[test]
    fn a_calls_body_counts_from_where_the_call_stands() {
        let ifs = format!("{}z = 1;{}", "if (a) {".repeat(100), "}".repeat(100));
        let call = |terms: usize| {
            format!(
                "function g(v: i64): i64 {{ {ifs} return v; }} y = g(x){};",
                " + 1".repeat(terms)
            )
        };
        assert!(expand(&parse::parse_block(&call(1)).unwrap()).is_ok());
        let Err(e) = expand(&parse::parse_block(&call(40)).unwrap()) else {
            panic!("a body past the bound expanded");
        };
        assert!(e.message.contains("nests more than"), "{}", e.message);
    }

    /// A function that calls itself last becomes a loop, and its body stands two levels below the loop.
    #[test]
    fn a_tail_recursive_body_counts_its_loop() {
        let rec = |k: usize| {
            let (open, close) = ("if (a) {".repeat(k), "}".repeat(k));
            format!(
                "function r(n: i64): i64 {{ if (n <= 0) return 0; {open}z = 1;{close} return r(n - 1); }} y = r(x);"
            )
        };
        assert!(expand(&parse::parse_block(&rec(124)).unwrap()).is_ok());
        let Err(e) = expand(&parse::parse_block(&rec(125)).unwrap()) else {
            panic!("a loop body past the bound expanded");
        };
        assert!(e.message.contains("nests more than"), "{}", e.message);
    }

    /// Code at the parser's bound expands: only a call adds depth.
    #[test]
    fn code_at_the_parsers_bound_expands() {
        let shapes: [fn(usize) -> String; 2] = [
            |n| format!("x = 1{};", " + 1".repeat(n)),
            |n| format!("{}x = 1;{}", "if (a) {".repeat(n), "}".repeat(n)),
        ];
        for shape in shapes {
            let deepest = (0..=parse::MAX_DEPTH as usize)
                .rev()
                .find_map(|n| parse::parse_block(&shape(n)).ok())
                .expect("a depth the parser takes");
            if let Err(e) = expand(&deepest) {
                panic!("{}: {}", shape(1), e.message);
            }
        }
    }
}

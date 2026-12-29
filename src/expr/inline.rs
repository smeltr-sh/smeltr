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
use crate::plan::parse_call::ParseCall;
use crate::plan::resolve::describe_expr;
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
    /// How deep in the tree being made the inliner is, bounded by `parse::MAX_DEPTH`.
    depth: Depth,
    /// How deep the statements pushed onto the `out` being filled stand: a statement hoisted out of an expression
    /// stands there, not where the expression does.
    out_depth: u32,
}

/// The prefixes this pass mints temporaries under. A bare `__` cannot be reserved: `__destination.topic` is a user-set control
/// field.
pub(crate) const RESERVED_PREFIXES: [&str; 2] = ["__inl", LOCAL_PREFIX];

/// The prefix of a user's local, renamed so that no call site captures it and no field shares its name (`lexical`).
/// The new name carries the user's name, which every message gives.
const LOCAL_PREFIX: &str = "__loc";

/// The prefix of a local that has what a parse gives, named for its call (`as_name`). `lexical` counts from 1.
const PARSE_PREFIX: &str = "__loc0";

/// Where `as_name` puts a character that a name cannot have: the private use area, which no text means anything by.
const MOVED: u32 = 0xE000;

/// `code` as a name, which `user_names` gives back as it was.
fn as_name(code: &str) -> String {
    let moved = |c: char| match c.is_ascii() && !c.is_ascii_alphanumeric() {
        true => char::from_u32(MOVED + u32::from(c)).expect("the private use area has every number"),
        false => c,
    };
    code.chars().map(moved).collect()
}

/// The character that `as_name` moved to `c`.
fn moved_back(c: char) -> char {
    (u32::from(c).checked_sub(MOVED))
        .and_then(|c| u8::try_from(c).ok())
        .map_or(c, char::from)
}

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
    std::borrow::Cow::Owned(out.chars().map(moved_back).collect())
}

/// `null` typed as `ty`: the seed of a function's result, and a field a returned object lacks.
pub(crate) fn typed_null(ty: &DataType, span: Span) -> Expr {
    let null = Expr::new(span, ExprKind::Literal(Value::Null));
    Expr {
        span,
        kind: ExprKind::Coerce {
            ty: ty.clone(),
            value: Box::new(null),
        },
    }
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
    Expr {
        span: value.span,
        kind: ExprKind::Check {
            ty: ty.clone(),
            value: Box::new(value),
            site,
            time: None,
        },
    }
}

/// Check every `return` of `function` in `stmts` against `ret` where it is written, so each branch meets the declared
/// type on its own.
fn check_returns(stmts: &mut [Stmt], ret: &DataType, function: &str) -> Result<(), InlineError> {
    for stmt in stmts {
        match stmt {
            Stmt::Return(e) => *e = check_return(ret, e.clone(), function)?,
            Stmt::Function { .. } => {}
            s => {
                for b in s.blocks_mut() {
                    check_returns(b, ret, function)?;
                }
            }
        }
    }
    Ok(())
}

/// Check every assignment to `target` in `stmts` against `ret` as a `return` of `function`. A recursive function's
/// returns are checked this way, after their calls are inlined, so a returned call's object literal is checked field
/// by field.
fn check_assigned(stmts: &mut [Stmt], target: &str, ret: &DataType, function: &str) -> Result<(), InlineError> {
    for stmt in stmts {
        if let Stmt::Assign { target: t, value, .. } = stmt
            && t == target
        {
            *value = check_return(ret, value.clone(), function)?;
        }
        for b in stmt.blocks_mut() {
            check_assigned(b, target, ret, function)?;
        }
    }
    Ok(())
}

/// A `return` of `function` checked against `ret`. An object literal bound to the result is its paths, so under an
/// object type each of its fields is checked on its own.
fn check_return(ret: &DataType, value: Expr, function: &str) -> Result<Expr, InlineError> {
    let site = format!("the return of `{function}`");
    match (ret, &value.kind) {
        (DataType::Struct(..), ExprKind::Object(_)) => check_fields(ret, value, &site, ""),
        _ => Ok(checked(ret, value, Site::Return(site))),
    }
}

/// An object literal returned where the object type `ty` is declared, `prefix` the path to it. Each field is checked
/// against the type's, nested where both nest. A field the type names and the literal lacks is a typed null,
/// and one it does not name is an error. A literal holding a spread is checked whole.
fn check_fields(ty: &DataType, value: Expr, site: &str, prefix: &str) -> Result<Expr, InlineError> {
    let DataType::Struct(fields, _) = ty else {
        unreachable!("called with an object type")
    };
    let span = value.span;
    let ExprKind::Object(pairs) = value.kind else {
        unreachable!("called on an object literal")
    };
    if pairs.iter().any(|(k, _)| k.is_none()) {
        let value = Expr::new(span, ExprKind::Object(pairs));
        return Ok(checked(ty, value, Site::Return(site.to_string())));
    }
    let mut checked_pairs = Vec::with_capacity(fields.len());
    for (k, v) in pairs {
        let k = k.expect("a literal with no spread");
        let path = tree::join(prefix, &k);
        let Some((_, t)) = fields.iter().find(|(n, _)| tree::spell(n) == k) else {
            return Err(InlineError {
                span: v.span,
                message: format!("{site} has a field `{path}` its type does not name"),
            });
        };
        let v = match (t, &v.kind) {
            (DataType::Struct(..), ExprKind::Object(_)) => check_fields(t, v, site, &path)?,
            _ => checked(t, v, Site::Return(format!("field `{path}` of {site}"))),
        };
        checked_pairs.push((Some(k), v));
    }
    for (k, t) in fields {
        let k = tree::spell(k).into_owned();
        if checked_pairs.iter().any(|(n, _)| n.as_ref() == Some(&k)) {
            continue;
        }
        let v = match t {
            DataType::Struct(..) => {
                let empty = Expr::new(span, ExprKind::Object(Vec::new()));
                check_fields(t, empty, site, &tree::join(prefix, &k))?
            }
            t => typed_null(t, span),
        };
        checked_pairs.push((Some(k), v));
    }
    Ok(Expr::new(span, ExprKind::Object(checked_pairs)))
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
            Stmt::Delete { names, .. } => names.iter().any(|(n, _)| tree::head(n) == name),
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

/// Whether `name` is a local that has what a parse gives.
pub(crate) fn is_parsed(name: &str) -> bool {
    name.starts_with(PARSE_PREFIX)
}

/// Rejects any name under `RESERVED_PREFIXES`, before any rewrite runs.
fn check_reserved_names(stmts: &[Stmt]) -> Result<(), InlineError> {
    let Some((name, span)) = reserved_name(stmts) else {
        return Ok(());
    };
    let message = reserved(&name);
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

/// The first name under `RESERVED_PREFIXES` in `stmts`, arrows' bodies included.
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
            Stmt::Delete { names, .. } => names.iter().map(|(n, s)| (n, *s)).collect(),
            Stmt::Unroll { field, span, .. } => vec![(field, *span)],
            Stmt::Try { catches, .. } => catches
                .iter()
                .filter_map(|c| c.0.as_ref().map(|(n, s)| (n, *s)))
                .collect(),
            _ => Vec::new(),
        };
        if let Some((name, span)) = names.into_iter().find(|(n, _)| is_reserved(n)) {
            return Some((name.clone(), span));
        }
        stmt.exprs().into_iter().find_map(|e| {
            e.find_map(&mut |e| match &e.kind {
                ExprKind::Field(n) | ExprKind::Call { name: n, .. } if is_reserved(n) => Some((n.clone(), e.span)),
                ExprKind::Arrow(f) => match params(f).find(|(p, _)| is_reserved(p)) {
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
        self.out_depth += 1;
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
        self.out_depth -= 1;
        expanded.map(|()| out)
    }

    /// Runs `f` `levels` deeper in the tree being made, or refuses past the parser's bound. Each body is within that
    /// bound alone, but a call's value stands where the call was, so the bodies of calls nested in one another add up.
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
        self.statement(span, 1, |i| i.stmt_inner(stmt, out))
    }

    /// Runs `f` `levels` below where a statement pushed onto `out` stands, wherever the expression being expanded is.
    fn statement<T>(
        &mut self,
        span: Span,
        levels: u32,
        f: impl FnOnce(&mut Self) -> Result<T, InlineError>,
    ) -> Result<T, InlineError> {
        let at = std::mem::take(&mut self.depth);
        let r = self.deeper(span, self.out_depth - 1 + levels, f);
        self.depth = at;
        r
    }

    /// Rewrites `e`, hoisting its statements onto `list`, which stands one level below `out`'s statements.
    fn branch(&mut self, e: &mut Expr, list: &mut Vec<Stmt>) -> Result<(), InlineError> {
        self.out_depth += 1;
        let r = self.rewrite(e, list);
        self.out_depth -= 1;
        r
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
            }) => match self.callee(name, args, *span) {
                Some((name, args)) => self.call_stmt(&name, &args, *span, out),
                None => self.each(stmt, out),
            },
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

    /// Runs `f`, whose value replaces the expression being rewritten, at that expression's own level.
    fn in_place<T>(&mut self, f: impl FnOnce(&mut Self) -> T) -> T {
        let at = self.depth;
        self.depth = at.shallower();
        let r = f(self);
        self.depth = at;
        r
    }

    fn rewrite_inner(&mut self, e: &mut Expr, out: &mut Vec<Stmt>) -> Result<(), InlineError> {
        let span = e.span;
        // An open object type declared for what a parse gives is its shape, as one written with `as` is. A closed one
        // would drop keys, which only `as` does.
        if let ExprKind::Check { ty, value, .. } = &mut e.kind
            && matches!(ty, DataType::Struct(_, true))
            && ParseCall::of(value).is_some()
        {
            let (ty, parse) = (ty.clone(), value.clone());
            **value = Expr::new(span, ExprKind::Coerce { ty, value: parse });
        }
        // Every parse is a local's value, read where the parse was written.
        if ParseCall::shaped(e).is_some() {
            self.next_tmp += 1;
            let mut value = e.clone();
            let call = match &mut value.kind {
                ExprKind::Coerce { value, .. } => value,
                _ => &mut value,
            };
            let local = format!("{PARSE_PREFIX}{}_{}", self.next_tmp, as_name(&describe_expr(call)));
            for arg in call.children_mut() {
                self.rewrite(arg, out)?;
            }
            out.push(Stmt::local(local.clone(), value));
            *e = Expr::new(span, ExprKind::Field(local));
            return Ok(());
        }
        match &e.kind {
            ExprKind::Call { name, args } => {
                if let Some((f, args)) = layout_call(name, args, span) {
                    *e = self.in_place(|i| i.layout_value(f, &args, span, out))?;
                    return Ok(());
                }
                if let Some((name, args)) = self.callee(name, args, span) {
                    *e = self.in_place(|i| i.call_value(&name, &args, span, out))?;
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
        for c in e.children_mut() {
            self.rewrite(c, out)?;
        }
        Ok(())
    }

    /// `cond ? then : else_`. A branch whose calls expand to statements runs them only on the rows that take it.
    fn ternary(&mut self, e: &mut Expr, out: &mut Vec<Stmt>) -> Result<(), InlineError> {
        let ExprKind::Ternary { cond, then, else_ } = &mut e.kind else {
            unreachable!("called on a ternary")
        };
        self.rewrite(cond, out)?;
        let (mut taken, mut not) = (Vec::new(), Vec::new());
        self.branch(then, &mut taken)?;
        self.branch(else_, &mut not)?;
        if !taken.is_empty() || !not.is_empty() {
            let span = e.span;
            let (cond, then, else_) = (take(cond), take(then), take(else_));
            *e = self.select(span, cond, (taken, then), (not, else_), out);
        }
        Ok(())
    }

    /// `lhs && rhs`, `lhs || rhs` or `lhs ?? rhs`. Where `rhs`'s calls expand to statements, they run only on the rows
    /// `lhs` leaves undecided: JavaScript stops at the first `false`, `true` or non-null.
    fn logic(&mut self, e: &mut Expr, out: &mut Vec<Stmt>) -> Result<(), InlineError> {
        let ExprKind::Binary { op, lhs, rhs } = &mut e.kind else {
            unreachable!("called on an operator")
        };
        let op = *op;
        self.rewrite(lhs, out)?;
        let mut taken = Vec::new();
        self.branch(rhs, &mut taken)?;
        if taken.is_empty() {
            return Ok(());
        }
        // `null ?? rhs` is `rhs` on every row: there is no `lhs` to hold, and a local holding only `null` has no type.
        if op == BinOp::Coalesce && matches!(lhs.kind, ExprKind::Literal(Value::Null)) {
            out.append(&mut taken);
            *e = take(rhs);
            return Ok(());
        }
        let span = e.span;
        let left = self.tmp("left");
        out.push(Stmt::local(left.clone(), take(lhs)));
        let read = Expr::new(span, ExprKind::Field(left));
        let not = |e| Expr::unary(span, UnOp::Not, e);
        let unless_null = || Expr::binary(span, BinOp::Coalesce, read.clone(), lit_bool(false, span));
        // The rows `lhs` leaves undecided: null reads as false.
        let undecided = match op {
            BinOp::And => unless_null(),
            BinOp::Or => not(unless_null()),
            _ => Expr::new(
                span,
                ExprKind::Call {
                    name: "isNull".into(),
                    args: vec![read.clone()],
                },
            ),
        };
        // Only the right side is guarded. The operator is the one written, over a right side that holds nothing where
        // `lhs` decides.
        let none = Expr::new(span, ExprKind::Literal(Value::Null));
        let right = self.select(span, undecided, (taken, take(rhs)), (Vec::new(), none), out);
        **lhs = read;
        **rhs = right;
        Ok(())
    }

    /// An `if` on `test` whose arms run their statements and write their value to a local, which is what it gives.
    fn select(
        &mut self,
        span: Span,
        test: Expr,
        (mut taken, then): (Vec<Stmt>, Expr),
        (mut not, else_): (Vec<Stmt>, Expr),
        out: &mut Vec<Stmt>,
    ) -> Expr {
        let value = self.tmp("value");
        let assign = |v: Expr| Stmt::write(value.clone(), v);
        taken.push(assign(then));
        not.push(assign(else_));
        out.push(Stmt::local(
            value.clone(),
            Expr::new(span, ExprKind::Literal(Value::Null)),
        ));
        out.push(Stmt::If {
            cond: test,
            then: taken,
            else_: not,
        });
        Expr::new(span, ExprKind::Field(value))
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
        let leading = body.split_last().map_or(&body[..], |(_, leading)| leading);
        let ran = if !body.iter().any(contains_return) {
            body.iter().try_for_each(|stmt| self.stmt(stmt, out))
        } else if !leading.iter().any(contains_return) && tail_shaped(&body) {
            let ret = bound.function.ret.as_ref();
            self.body_value(name, &body, ret, span, out)
                .map(|value| out.push(Stmt::Expr(value)))
        } else {
            let body = leave_at_return(&body, &mut |e| vec![Stmt::Expr(e.clone())]);
            self.block(&body).map(|body| out.push(Stmt::Body(body)))
        };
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
            let arg = self.statement(span, 1 + u32::from(ty.is_some()), |i| i.expr(arg, out))?;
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
        if let Some(ret) = &f.ret {
            check_returns(&mut body, ret, name)?;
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
            let arg = self.statement(span, 1 + u32::from(ty.is_some()), |i| i.expr(arg, out))?;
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
                    written.push(Stmt::write(ret.clone(), e.clone()));
                    written.push(assign_true(&done, span));
                }
            }
            written
        });
        let caller = std::mem::replace(&mut self.scopes, scopes);
        self.scopes.push(functions);
        self.active.push((name.to_string(), name.to_string()));
        // The body stands in a `Body` inside the `while`'s block: two levels below the loop.
        self.out_depth += 1;
        let r = self.block(&body);
        self.out_depth -= 1;
        self.leave(caller);
        let mut body = r?;
        if let Some(ret_ty) = &ret_ty {
            check_assigned(&mut body, &ret, ret_ty, name)?;
        }

        out.push(Stmt::While {
            cond: Expr::unary(span, UnOp::Not, Expr::new(span, ExprKind::Field(done))),
            body: vec![Stmt::Body(body)],
            next: Vec::new(),
        });
        Ok(Expr::new(span, ExprKind::Field(ret)))
    }

    /// The value a body returns, hoisting its statements onto `out`. A trailing `return`, or an `if`/`else` whose
    /// branches both return (folded to a ternary), needs no exit tracking.
    fn body_value(
        &mut self,
        name: &str,
        body: &[Stmt],
        ret: Option<&DataType>,
        span: Span,
        out: &mut Vec<Stmt>,
    ) -> Result<Expr, InlineError> {
        let Some((last, leading)) = body.split_last() else {
            return Err(InlineError {
                span,
                message: format!("`{name}` has an empty body, so a call to it has no value"),
            });
        };

        if leading.iter().any(contains_return) || !tail_shaped(body) {
            return self.early_return_value(name, body, ret, span, out);
        }

        for stmt in leading {
            self.stmt(stmt, out)?;
        }

        match last {
            Stmt::Return(e) => self.expr(e, out),
            Stmt::If { cond, then, else_ } if !else_.is_empty() => self.deeper(span, 1, |i| {
                let cond = i.expr(cond, out)?;
                let then = i.body_value(name, then, ret, span, out)?;
                let else_ = i.body_value(name, else_, ret, span, out)?;
                let (cond, then, else_) = (Box::new(cond), Box::new(then), Box::new(else_));
                Ok(Expr::new(span, ExprKind::Ternary { cond, then, else_ }))
            }),
            _ => Err(InlineError {
                span,
                message: format!(
                    "`{name}` must end in `return <expr>;` (or an `if`/`else` where both \
                     branches do) -- a call has to have a value"
                ),
            }),
        }
    }

    /// A body with an early `return`: a result local each `return` writes before it leaves the `Body`.
    fn early_return_value(
        &mut self,
        name: &str,
        body: &[Stmt],
        ret_ty: Option<&DataType>,
        span: Span,
        out: &mut Vec<Stmt>,
    ) -> Result<Expr, InlineError> {
        must_return(name, body, span)?;

        let ret = self.tmp("ret");
        // `let`-declared, so a local: absent from output and from the internal-fields view. An object
        // literal bound to a name is its paths, so a function returning one seeds the union of every return's
        // leaves as nulls, and each guarded return then writes into them; a null seed would be the value read back.
        // The result is seeded null, typed as the function declares, so every guarded return blends into that type.
        let returns = return_exprs(body);
        let objects = returns.iter().filter(|e| matches!(e.kind, ExprKind::Object(_))).count();
        let seed = if objects == 0 {
            seed(ret_ty, span)
        } else if objects == returns.len() {
            null_shape(&returns, ret_ty.unwrap_or(&DataType::Null), span)
        } else {
            return Err(InlineError {
                span,
                message: format!(
                    "`{name}` returns an object literal from one `return` and something else from another; with \
                     an early return every `return` must be an object literal, or none"
                ),
            });
        };
        out.push(Stmt::local(ret.clone(), seed));
        let body = leave_at_return(body, &mut |e| vec![Stmt::write(ret.clone(), e.clone())]);
        out.push(Stmt::Body(self.block(&body)?));
        Ok(Expr::new(span, ExprKind::Field(ret)))
    }

    /// Emits a `while`. A condition that hoists statements is computed into a flag, before the loop and again in
    /// `next`: `while (f(x)) { B }` becomes `<f(x)>; let c = ...; while (c) { B }` with `next` `<f(x)>; c = ...`.
    fn emit_while(&mut self, cond: &Expr, body: Vec<Stmt>, out: &mut Vec<Stmt>) -> Result<(), InlineError> {
        let span = cond.span;
        let mut head = Vec::new();
        let first = self.expr(cond, &mut head)?;
        if head.is_empty() {
            out.push(Stmt::While {
                cond: first,
                body,
                next: Vec::new(),
            });
            return Ok(());
        }
        let flag = self.tmp("cond");
        out.extend(head);
        out.push(Stmt::local(flag.clone(), first));
        let (mut next, mut again) = (Vec::new(), cond.clone());
        self.branch(&mut again, &mut next)?;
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

/// Every `return`'s expression in `body`, in source order.
fn return_exprs(body: &[Stmt]) -> Vec<&Expr> {
    let mut out = Vec::new();
    Stmt::find_map::<()>(body, &|s| !matches!(s, Stmt::Function { .. }), &mut |s| {
        if let Stmt::Return(e) = s {
            out.push(e);
        }
        None
    });
    out
}

/// An object literal holding every leaf path the literals in `shapes` hold, each leaf `null`. A key that is an object
/// in one shape and a scalar in another is an object: the leaves under it are what a return writes. A spread's keys
/// are only known where the call compiles, so it seeds nothing.
fn null_shape(shapes: &[&Expr], ty: &DataType, span: Span) -> Expr {
    // Every return was checked against `ty`, so each key is a field it names; a typed null gives the leaf its type.
    let field_ty = |k: &str| match ty {
        DataType::Struct(fields, _) => fields.iter().find(|(n, _)| tree::spell(n) == k).map(|(_, t)| t.clone()),
        _ => None,
    };
    let mut keys: Vec<String> = Vec::new();
    for shape in shapes {
        if let ExprKind::Object(pairs) = &shape.kind {
            for k in pairs.iter().filter_map(|(k, _)| k.as_ref()) {
                if !keys.contains(k) {
                    keys.push(k.clone());
                }
            }
        }
    }
    let fields = keys
        .into_iter()
        .map(|k| {
            let nested: Vec<&Expr> = shapes
                .iter()
                .filter_map(|shape| match &shape.kind {
                    ExprKind::Object(pairs) => pairs.iter().find(|(n, _)| n.as_ref() == Some(&k)).map(|(_, v)| v),
                    _ => None,
                })
                .filter(|v| matches!(v.kind, ExprKind::Object(_)))
                .collect();
            let value = match (nested.is_empty(), field_ty(&k)) {
                (true, Some(t)) => typed_null(&t, span),
                (true, None) => Expr::new(span, ExprKind::Literal(Value::Null)),
                (false, t) => null_shape(&nested, &t.unwrap_or(DataType::Null), span),
            };
            (Some(k), value)
        })
        .collect();
    Expr::new(span, ExprKind::Object(fields))
}

fn lit_bool(v: bool, span: Span) -> Expr {
    Expr::new(span, ExprKind::Literal(Value::Bool(v)))
}

fn tail_shaped(body: &[Stmt]) -> bool {
    match body.split_last() {
        Some((Stmt::Return(_), _)) => true,
        Some((Stmt::If { then, else_, .. }, _)) if !else_.is_empty() => tail_shaped(then) && tail_shaped(else_),
        _ => false,
    }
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
            Stmt::Delete { names, .. } => names.iter_mut().map(|(n, _)| n).collect(),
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

    /// Each function's body passes the parser's bound alone, but a call's value stands where the call was, so calls
    /// nested in one another's values are refused once the tree they make together nests past it.
    #[test]
    fn inlined_values_are_bounded_as_nesting_is() {
        let chain = |calls: usize| {
            let fs: String = (1..calls)
                .map(|k| {
                    format!(
                        "function f{k}(v: i64): i64 {{ return f{}(v){}; }} ",
                        k + 1,
                        " + 1".repeat(100)
                    )
                })
                .collect();
            format!("{fs}function f{calls}(v: i64): i64 {{ return v; }} y = f1(x);")
        };
        assert!(expand(&parse::parse_block(&chain(2)).unwrap()).is_ok());
        let Err(e) = expand(&parse::parse_block(&chain(3)).unwrap()) else {
            panic!("calls past the bound expanded");
        };
        assert!(e.message.contains("nests more than"), "{}", e.message);
    }

    /// An `if`/`else` a call folds into its value nests that value one level deeper for each `else if`.
    #[test]
    fn a_folded_body_counts_its_branches() {
        let arms: String = (0..120).map(|i| format!("if (v == {i}) return {i}; else ")).collect();
        let call = |under: usize| {
            format!(
                "function g(v: i64): i64 {{ {arms}return 0; }} y = {}g(x);",
                "- ".repeat(under)
            )
        };
        assert!(expand(&parse::parse_block(&call(1)).unwrap()).is_ok());
        let Err(e) = expand(&parse::parse_block(&call(100)).unwrap()) else {
            panic!("a value past the bound expanded");
        };
        assert!(e.message.contains("nests more than"), "{}", e.message);
    }

    /// The statements a call hoists stand beside the statement it stands in, however deep in an expression the call is.
    #[test]
    fn hoisted_statements_count_from_their_statement() {
        let ifs = format!("{}z = 1;{}", "if (a) {".repeat(100), "}".repeat(100));
        let src = format!(
            "function g(v: i64): i64 {{ {ifs} return v; }} y = g(x){};",
            " + 1".repeat(40)
        );
        if let Err(e) = expand(&parse::parse_block(&src).unwrap()) {
            panic!("{}", e.message);
        }
    }

    /// A typed parameter's argument stands under its type check, beside the statement the call stands in.
    #[test]
    fn a_typed_argument_counts_its_check() {
        let call = |ty: &str, n: usize| {
            let minus = "- ".repeat(n);
            format!(
                "function h(v: i64): i64 {{ return {minus}v; }} function g(v{ty}): i64 {{ return v; }} y = g(h(x));"
            )
        };
        let deepest = |ty: &str| {
            (0..=parse::MAX_DEPTH as usize)
                .rev()
                .find(|&n| parse::parse_block(&call(ty, n)).is_ok_and(|b| expand(&b).is_ok()))
        };
        assert_eq!(deepest(": i64"), deepest("").map(|n| n - 1));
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

    #[test]
    fn a_depth_past_the_bound_is_refused() {
        let mut inliner = Inliner {
            out_depth: parse::MAX_DEPTH + 2,
            ..Default::default()
        };
        assert!(inliner.statement(Span::default(), 1, |_| Ok(())).is_err());
    }

    /// Code at the parser's bound expands: only a call's value standing where the call was adds depth.
    #[test]
    fn code_at_the_parsers_bound_expands() {
        let shapes: [fn(usize) -> String; 3] = [
            |n| format!("x = 1{};", " + 1".repeat(n)),
            |n| format!("{}x = 1;{}", "if (a) {".repeat(n), "}".repeat(n)),
            |n| format!("function h(v: i64): i64 {{ return {}v; }} y = h(x);", "- ".repeat(n)),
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

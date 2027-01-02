//! The syntax tree. Purely syntactic: names are strings, patterns are source text, and nothing is typed.
//! `plan::resolve` lowers it to `Ir`.

use crate::core::column::DataType;

use crate::ops::{BinOp, UnOp};

/// Byte offsets into the source text.
#[derive(Copy, Clone, PartialEq, Eq, Debug, Default, serde::Serialize, schemars::JsonSchema, Hash)]
pub struct Span {
    pub(crate) start: u32,
    pub(crate) end: u32,
}

impl Span {
    pub(crate) fn new(start: usize, end: usize) -> Span {
        Span {
            start: start as u32,
            end: end as u32,
        }
    }

    /// This place, or `other` where this is none.
    pub(crate) fn or(self, other: Span) -> Span {
        if self == Span::default() { other } else { self }
    }

    pub(crate) fn join(self, other: Span) -> Span {
        Span {
            start: self.start.min(other.start),
            end: self.end.max(other.end),
        }
    }

    /// This place, counted from `start`.
    pub(crate) fn from(self, start: u32) -> Span {
        Span {
            start: self.start - start,
            end: self.end - start,
        }
    }

    pub(crate) fn slice<'a>(&self, src: &'a str) -> &'a str {
        &src[self.start as usize..self.end as usize]
    }
}

#[derive(Copy, Clone, PartialEq, Eq, Debug, Default)]
/// Every flag here reaches the regex engine: one that did nothing would read as if it meant something. `replaceFirst`
/// and `replaceAll` say how many matches are replaced, so no flag does.
pub(crate) struct RegexFlags {
    pub(crate) case_insensitive: bool,
    pub(crate) multi_line: bool,
    pub(crate) dot_matches_newline: bool,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct PatternSrc {
    pub(crate) source: String,
    pub(crate) flags: RegexFlags,
}

/// Where a value meets a declared type.
#[derive(Clone, Debug)]
pub(crate) enum Site {
    /// Parameter `param` of `function`.
    Argument { function: String, param: String },
    /// A return, or a field of one, named as an error names it: "the return of `f`".
    Return(String),
    /// The typed declaration of `name`, `name: type = e` or `let name: type = e`. A variant converts here.
    Declaration(String),
    /// A write to `name`, which has a type already, by an assignment to `target`: `name`, or an object it is in.
    Assignment { name: String, target: String },
    /// A write to one position of an array: `xs[0]`.
    Element(String),
}

impl Site {
    /// How an error names the key path `path` of the value at this site: the site itself where `path` is empty.
    pub(crate) fn at(&self, path: &str) -> String {
        match self {
            _ if path.is_empty() => self.to_string(),
            Site::Argument { .. } | Site::Return(_) => format!("`{path}` of {self}"),
            Site::Declaration(name) | Site::Assignment { name, .. } | Site::Element(name) => {
                format!("`{}`", crate::plan::tree::join(name, path))
            }
        }
    }
}

impl std::fmt::Display for Site {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match self {
            Site::Argument { function, param } => write!(f, "argument `{param}` of `{function}`"),
            Site::Return(place) => f.write_str(place),
            Site::Declaration(name) | Site::Assignment { name, .. } | Site::Element(name) => write!(f, "`{name}`"),
        }
    }
}

#[derive(Clone, Debug)]
pub struct Expr {
    pub(crate) span: Span,
    pub(crate) kind: ExprKind,
    /// The expression the author wrote that this one stands for, where the compiler made this one. An error names it.
    pub(crate) source: Option<std::rc::Rc<Expr>>,
}

impl Expr {
    pub(crate) fn new(span: Span, kind: ExprKind) -> Expr {
        let source = None;
        Expr { span, kind, source }
    }

    /// A read of `name`, a local the compiler made to hold `source`.
    pub(crate) fn held(name: &str, source: &Expr) -> Expr {
        Expr {
            source: Some(std::rc::Rc::new(source.clone())),
            ..Expr::new(source.span, ExprKind::Field(name.to_string()))
        }
    }

    pub(crate) fn binary(span: Span, op: BinOp, lhs: Expr, rhs: Expr) -> Expr {
        let (lhs, rhs) = (Box::new(lhs), Box::new(rhs));
        Expr::new(span, ExprKind::Binary { op, lhs, rhs })
    }

    pub(crate) fn unary(span: Span, op: UnOp, operand: Expr) -> Expr {
        let operand = Box::new(operand);
        Expr::new(span, ExprKind::Unary { op, operand })
    }

    /// The expressions directly inside this one, in source order: the order a rewrite hoists their statements in. An
    /// arrow's body is statements of its own, so it has none.
    fn children(&self) -> Vec<&Expr> {
        match &self.kind {
            ExprKind::Literal(_) | ExprKind::Field(_) | ExprKind::Regex(_) | ExprKind::Arrow(_) => Vec::new(),
            ExprKind::Binary { lhs, rhs, .. } => vec![lhs, rhs],
            ExprKind::Unary { operand: e, .. }
            | ExprKind::Coerce { value: e, .. }
            | ExprKind::Check { value: e, .. } => vec![e],
            ExprKind::Ternary { cond, then, else_ } => vec![cond, then, else_],
            ExprKind::Call { args: items, .. } | ExprKind::Array(items) => items.iter().collect(),
            ExprKind::Index { base, index } => vec![base, index],
            ExprKind::Object(fields) => fields.iter().map(|(_, v)| v).collect(),
            ExprKind::SetElement { array, index, value } => vec![array, index, value],
        }
    }

    /// `children`, to rewrite in place.
    pub(crate) fn children_mut(&mut self) -> Vec<&mut Expr> {
        match &mut self.kind {
            ExprKind::Literal(_) | ExprKind::Field(_) | ExprKind::Regex(_) | ExprKind::Arrow(_) => Vec::new(),
            ExprKind::Binary { lhs, rhs, .. } => vec![lhs, rhs],
            ExprKind::Unary { operand: e, .. }
            | ExprKind::Coerce { value: e, .. }
            | ExprKind::Check { value: e, .. } => vec![e],
            ExprKind::Ternary { cond, then, else_ } => vec![cond, then, else_],
            ExprKind::Call { args: items, .. } | ExprKind::Array(items) => items.iter_mut().collect(),
            ExprKind::Index { base, index } => vec![base, index],
            ExprKind::Object(fields) => fields.iter_mut().map(|(_, v)| v).collect(),
            ExprKind::SetElement { array, index, value } => vec![array, index, value],
        }
    }

    /// The first `Some` `f` gives on this expression or one inside it, outermost first, in source order.
    pub(crate) fn find_map<T>(&self, f: &mut impl FnMut(&Expr) -> Option<T>) -> Option<T> {
        f(self).or_else(|| self.children().into_iter().find_map(|c| c.find_map(f)))
    }
}

#[derive(Clone, Debug)]
pub(crate) enum ExprKind {
    Literal(Value),
    /// A dotted chain is one identifier (`source.ip`), collapsed by the lexer.
    Field(String),
    Binary {
        op: BinOp,
        lhs: Box<Expr>,
        rhs: Box<Expr>,
    },
    Unary {
        op: UnOp,
        operand: Box<Expr>,
    },
    /// Both branches always evaluate; the result is selected per row.
    Ternary {
        cond: Box<Expr>,
        then: Box<Expr>,
        else_: Box<Expr>,
    },
    /// `name(args)`. Method-call syntax desugars to this with the receiver prepended to `args`, except when the
    /// receiver is a bare identifier chain, which the lexer has already collapsed into `name`
    /// (`plan::resolve::resolve_call` splits it).
    Call {
        name: String,
        args: Vec<Expr>,
    },
    Index {
        base: Box<Expr>,
        index: Box<Expr>,
    },
    Array(Vec<Expr>),
    /// Entries in source order. A `None` key is a spread, `...value`.
    Object(Vec<(Option<String>, Expr)>),
    /// A regex literal: always a compile-time constant.
    Regex(PatternSrc),
    /// A function written in place: `x => x * 2`, `(a, b) => { let s = a + b; s * s }`. It is bound with `let`,
    /// passed as an argument and called; `expr::inline` expands every call, so none reaches the compiler.
    Arrow(Function),
    /// `value`, coerced to `ty` by the coercion table: what `name: type = expr` and `let x: type = expr` desugar
    /// to. Built by the parser and the inliner, never spelled.
    Coerce {
        ty: DataType,
        value: Box<Expr>,
    },
    /// `value`, which must already have type `ty`: an argument meeting its parameter, a `return` meeting its
    /// function's return type, a value meeting a declaration. `site` is the place, for an error. Built by the parser
    /// and the inliner, never spelled.
    Check {
        ty: DataType,
        value: Box<Expr>,
        site: Site,
    },
    /// `array` with position `index` set to `value`: what `a[i] = x` desugars to where `a` holds an array. Built by
    /// the compiler, never spelled.
    SetElement {
        array: Box<Expr>,
        index: Box<Expr>,
        value: Box<Expr>,
    },
}

#[derive(Clone, PartialEq, Debug)]
pub enum Value {
    Null,
    Bool(bool),
    I64(i64),
    F64(f64),
    DateTime(i64),
    Duration(i64),
    Str(String),
    Bytes(Vec<u8>),
}

impl Value {
    /// `None` for `Null`, which inhabits every type.
    pub(crate) fn data_type(&self) -> Option<DataType> {
        Some(match self {
            Value::Null => return None,
            Value::Bool(_) => DataType::Bool,
            Value::I64(_) => DataType::I64,
            Value::F64(_) => DataType::F64,
            Value::DateTime(_) => DataType::DateTime,
            Value::Duration(_) => DataType::Duration,
            Value::Str(_) => DataType::Str,
            Value::Bytes(_) => DataType::Bytes,
        })
    }
}

/// A function: a declared `function`'s or an arrow's. Every call is inlined by `expr::inline`. A parameter or return
/// with a type must have it at every call; one without takes its value's type, as a `let` does.
#[derive(Clone, Debug)]
pub(crate) struct Function {
    pub(crate) params: Vec<Parameter>,
    pub(crate) ret: Option<DataType>,
    pub(crate) body: Vec<Stmt>,
}

impl Function {
    /// The parameters' names, in order.
    pub(crate) fn param_names(&self) -> impl Iterator<Item = &String> {
        self.params.iter().map(|p| &p.name)
    }
}

/// A function's parameter: its name, where that is written, and its type where one is written.
#[derive(Clone, Debug)]
pub(crate) struct Parameter {
    pub(crate) name: String,
    pub(crate) span: Span,
    pub(crate) ty: Option<DataType>,
}

/// A block a row can leave before its end. A row leaves every region from the innermost out to the one it leaves.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Region {
    /// The whole pipeline, whose mask is `core::batch::SLOT_LIVE`: `drop()` leaves it.
    Pipeline,
    /// An `if` branch or a `catch`: no `Leave` names one, so a row leaves it only on its way out.
    Block,
    /// One trip of a loop: `continue` leaves it.
    Trip,
    /// A whole loop: `break` leaves it.
    Loop,
    /// An inlined function's body: `return` leaves it.
    Body,
    /// A `try` body or a `finally`: an exception leaves the nearest one with a `catch`, and with none, the outermost.
    Try { catches: bool },
}

/// A `catch`: its name and where it is written, the kinds it takes as positions in `ExceptionKind::KINDS` (none: it
/// takes every kind), and its body.
pub(crate) type Catch = (Option<(String, Span)>, Vec<usize>, Vec<Stmt>);

/// A statement in a `Code` block. Structural restrictions (where `return`, `break` and `target[index] = v` may appear)
/// are checked by `expr::inline` and `plan::compile`, not by the parser. A statement that names something carries
/// where that name is written, so an error about the name points at it.
#[derive(Clone, Debug)]
pub(crate) enum Stmt {
    Assign {
        target: String,
        target_span: Span,
        value: Expr,
        /// Whether it gives its name the type of `value`, and makes each name above it an object: `name := value` and
        /// `name: type = value`.
        retypes: bool,
    },
    /// A block-scoped local, never a field.
    Let {
        name: String,
        name_span: Span,
        value: Expr,
    },
    /// `name: type;`: the field is declared, and coerces to `ty` where it meets the record.
    Declare {
        name: String,
        name_span: Span,
        ty: DataType,
    },
    Expr(Expr),
    /// `else if` parses as a single nested `If` in `else_`.
    If {
        cond: Expr,
        then: Vec<Stmt>,
        else_: Vec<Stmt>,
    },
    /// `for (let var of iterable) { body }`: unrolled for a literal array, a loop over a real `Array` field otherwise.
    For {
        var: String,
        var_span: Span,
        iterable: Expr,
        body: Vec<Stmt>,
    },
    /// `while (cond) { body }`, run as `if (cond)` and then trips, each followed by `next` and a test of `cond`: a
    /// row the test fails takes no further trip. `next` is outside the trip, so a `continue` runs it too; it is where
    /// `expr::inline` computes a condition that calls a function.
    While {
        cond: Expr,
        body: Vec<Stmt>,
        next: Vec<Stmt>,
    },
    /// `break` leaves the loop, `continue` the trip, and an inlined `return` the function's body, on the rows it runs
    /// on. Carries its span so one with no region to leave is reported where written.
    Leave {
        to: Region,
        span: Span,
    },
    /// An inlined function's body, the region its `return`s leave.
    Body(Vec<Stmt>),
    /// `target[index] = value;`. With a literal string key this is sugar for `target.key = value`; otherwise it is the
    /// struct-build shape.
    IndexAssign {
        target: String,
        target_span: Span,
        index: Expr,
        value: Expr,
    },
    /// `function name(...) { ... }`: a function bound to `name`, hoisted.
    Function {
        name: String,
        name_span: Span,
        function: Function,
    },
    Return(Expr),
    /// `drop()`: the rows it runs on are dead.
    Drop(Span),
    /// `unroll(field, keep)`: one row per element of `field`, which becomes the element. The one row barrier.
    Unroll {
        field: String,
        keep: bool,
        span: Span,
    },
    /// `try { body } catch (var) { catch } ... finally { finally }`: the first exception on a row skips the rest of
    /// `body` there; each `catch` in turn runs on the rows holding a kind it takes, with `var.kind` the first such kind
    /// and `var.message` their text, and clears those; the row's other exceptions go on to the next `catch`, and past the
    /// last as if uncaught. `finally` runs on every row. A `try` with no `catch` leaves its exceptions on the row.
    Try {
        body: Vec<Stmt>,
        catches: Vec<Catch>,
        finally: Vec<Stmt>,
    },
    /// `throw e`, `e` a name a `catch` binds: the rows it runs on take back the exceptions that `catch` took.
    Throw(Expr),
}

impl Stmt {
    /// `let name = value;` as a rewrite writes it. The statement has no text of its own, so `name` takes the span of
    /// `value`, and an error about `name` points at `value`.
    pub(crate) fn local(name: String, value: Expr) -> Stmt {
        Stmt::Let {
            name,
            name_span: value.span,
            value,
        }
    }

    /// `target = value;` as a rewrite writes it. The statement has no text of its own, so `target` takes the span of
    /// `value`.
    pub(crate) fn write(target: String, value: Expr) -> Stmt {
        Stmt::Assign {
            target,
            target_span: value.span,
            value,
            retypes: false,
        }
    }

    /// `target: type = value;` as a rewrite writes it, with `value` checked against the type. The statement has no text
    /// of its own, so `target` takes the span of `value`.
    pub(crate) fn typed(target: String, value: Expr) -> Stmt {
        Stmt::Assign {
            target,
            target_span: value.span,
            value,
            retypes: true,
        }
    }

    /// `delete(name)`: `name := null`.
    pub(crate) fn delete(name: String, span: Span) -> Stmt {
        Stmt::Assign {
            target: name,
            target_span: span,
            value: Expr::new(span, ExprKind::Literal(Value::Null)),
            retypes: true,
        }
    }

    /// The expressions this statement holds itself, outside its blocks, in source order.
    pub(crate) fn exprs(&self) -> Vec<&Expr> {
        match self {
            Stmt::Assign { value: e, .. }
            | Stmt::Let { value: e, .. }
            | Stmt::Expr(e)
            | Stmt::Return(e)
            | Stmt::If { cond: e, .. }
            | Stmt::For { iterable: e, .. }
            | Stmt::While { cond: e, .. }
            | Stmt::Throw(e) => vec![e],
            Stmt::IndexAssign { index, value, .. } => vec![index, value],
            Stmt::Declare { .. }
            | Stmt::Leave { .. }
            | Stmt::Body(_)
            | Stmt::Function { .. }
            | Stmt::Drop(_)
            | Stmt::Unroll { .. }
            | Stmt::Try { .. } => Vec::new(),
        }
    }

    /// `exprs`, to rewrite in place.
    pub(crate) fn exprs_mut(&mut self) -> Vec<&mut Expr> {
        match self {
            Stmt::Assign { value: e, .. }
            | Stmt::Let { value: e, .. }
            | Stmt::Expr(e)
            | Stmt::Return(e)
            | Stmt::If { cond: e, .. }
            | Stmt::For { iterable: e, .. }
            | Stmt::While { cond: e, .. }
            | Stmt::Throw(e) => vec![e],
            Stmt::IndexAssign { index, value, .. } => vec![index, value],
            Stmt::Declare { .. }
            | Stmt::Leave { .. }
            | Stmt::Body(_)
            | Stmt::Function { .. }
            | Stmt::Drop(_)
            | Stmt::Unroll { .. }
            | Stmt::Try { .. } => Vec::new(),
        }
    }

    /// Where an error about this statement, rather than one of its expressions, is shown: the name it writes, or the
    /// condition or expression it is built around. `None` for a block, whose errors belong to its statements.
    pub(crate) fn head_span(&self) -> Option<Span> {
        match self {
            Stmt::Assign { target_span: s, .. }
            | Stmt::IndexAssign { target_span: s, .. }
            | Stmt::Let { name_span: s, .. }
            | Stmt::Declare { name_span: s, .. }
            | Stmt::For { var_span: s, .. }
            | Stmt::Function { name_span: s, .. }
            | Stmt::Leave { span: s, .. }
            | Stmt::Unroll { span: s, .. }
            | Stmt::Drop(s) => Some(*s),
            Stmt::Expr(e)
            | Stmt::Return(e)
            | Stmt::Throw(e)
            | Stmt::If { cond: e, .. }
            | Stmt::While { cond: e, .. } => Some(e.span),
            Stmt::Body(_) | Stmt::Try { .. } => None,
        }
    }

    /// The spans this statement carries itself, outside its expressions and its blocks: where its names are written,
    /// and where a `drop`, `unroll`, `break`, `continue` or inlined `return` is.
    pub(crate) fn spans_mut(&mut self) -> Vec<&mut Span> {
        match self {
            Stmt::Assign { target_span: s, .. }
            | Stmt::IndexAssign { target_span: s, .. }
            | Stmt::Let { name_span: s, .. }
            | Stmt::Declare { name_span: s, .. }
            | Stmt::For { var_span: s, .. }
            | Stmt::Leave { span: s, .. }
            | Stmt::Unroll { span: s, .. }
            | Stmt::Drop(s) => vec![s],
            Stmt::Function {
                name_span, function, ..
            } => std::iter::once(name_span)
                .chain(function.params.iter_mut().map(|p| &mut p.span))
                .collect(),
            Stmt::Try { catches, .. } => catches
                .iter_mut()
                .filter_map(|c| c.0.as_mut().map(|(_, s)| s))
                .collect(),
            Stmt::Expr(_) | Stmt::If { .. } | Stmt::While { .. } | Stmt::Body(_) | Stmt::Return(_) | Stmt::Throw(_) => {
                Vec::new()
            }
        }
    }

    /// The blocks nested in this statement: an `if`'s two branches, a loop's body and a `while`'s `next`, a
    /// function's body.
    fn blocks(&self) -> Vec<&[Stmt]> {
        match self {
            Stmt::If { then, else_, .. } => vec![then, else_],
            Stmt::Try { body, catches, finally } => (std::iter::once(body).chain(catches.iter().map(|c| &c.2)))
                .chain([finally])
                .map(Vec::as_slice)
                .collect(),
            Stmt::While { body, next, .. } => vec![body, next],
            Stmt::For { body, .. }
            | Stmt::Function {
                function: Function { body, .. },
                ..
            }
            | Stmt::Body(body) => vec![body],
            _ => Vec::new(),
        }
    }

    /// `blocks`, to rewrite in place.
    pub(crate) fn blocks_mut(&mut self) -> Vec<&mut Vec<Stmt>> {
        match self {
            Stmt::If { then, else_, .. } => vec![then, else_],
            Stmt::Try { body, catches, finally } => (std::iter::once(body).chain(catches.iter_mut().map(|c| &mut c.2)))
                .chain([finally])
                .collect(),
            Stmt::While { body, next, .. } => vec![body, next],
            Stmt::For { body, .. }
            | Stmt::Function {
                function: Function { body, .. },
                ..
            }
            | Stmt::Body(body) => vec![body],
            _ => Vec::new(),
        }
    }

    /// The first `Some` `f` gives on a statement in `stmts` or in a block nested in one, in source order, entering the
    /// blocks only of a statement `enter` accepts.
    pub(crate) fn find_map<'s, T>(
        stmts: &'s [Stmt],
        enter: &impl Fn(&Stmt) -> bool,
        f: &mut impl FnMut(&'s Stmt) -> Option<T>,
    ) -> Option<T> {
        stmts.iter().find_map(|s| {
            f(s).or_else(|| {
                if !enter(s) {
                    return None;
                }
                s.blocks().into_iter().find_map(|b| Stmt::find_map(b, enter, f))
            })
        })
    }

    /// Whether `f` holds for a statement `find_map` would visit.
    pub(crate) fn any(stmts: &[Stmt], enter: &impl Fn(&Stmt) -> bool, f: &mut impl FnMut(&Stmt) -> bool) -> bool {
        Stmt::find_map(stmts, enter, &mut |s| f(s).then_some(())).is_some()
    }
}

//! A step lowered to the code it stands for (Compiler). The compiler lowers each step as it reaches it and
//! compiles the statements under the step's guard. A parser's or a lookup's fields are declared only where the name
//! does not already hold their type, so two filtered parsers may name one field (`Held`).

use std::borrow::Cow;

use crate::core::column::DataType;
use crate::expr::ast::{Expr, ExprKind, Span, Stmt, Value};
use crate::expr::parse::{declared, move_stmts, parse_type, read_as};
use crate::plan::binding::is_under;
use crate::plan::config::{
    DeclaredField, FunctionKind, LookupOutput, LookupStep, MatchKind, Multiplicity, ParserKind, TimeSource,
};
use crate::plan::tree;

/// What the tree holds at a name when a step that declares it is reached.
pub(crate) enum Held {
    /// Bound, at this type.
    Bound(DataType),
    /// Not bound, but a key an open object may hold.
    Key,
    /// Nothing.
    Free,
}

/// A step's statements: `body` runs under the step's filter, `after` after it, under the guard around the step.
#[derive(Default)]
pub(crate) struct Lowered {
    pub(crate) body: Vec<Stmt>,
    pub(crate) after: Vec<Stmt>,
}

impl From<Vec<Stmt>> for Lowered {
    /// A step with nothing after it.
    fn from(body: Vec<Stmt>) -> Self {
        Lowered {
            body,
            after: Vec::new(),
        }
    }
}

/// `kind` with each field of the step that holds a name read into its spelling (`tree::parse_name`), so a key that
/// is not plain is the one key it spells. A blank field that must name something is an error. Any other blank field stays
/// blank, so that the step reports its own error. `Err` names the field that does not read as a name.
pub(crate) fn names(kind: &FunctionKind) -> Result<FunctionKind, String> {
    let name = |text: &str| match text.trim() {
        "" => Ok(text.to_string()),
        _ => tree::parse_name(text),
    };
    let mut kind = kind.clone();
    match &mut kind {
        FunctionKind::Rename { pairs } => {
            for (from, to) in pairs {
                (*from, *to) = (name(from)?, name(to)?);
            }
        }
        FunctionKind::Remove { fields } => {
            for field in fields {
                *field = name(field)?;
            }
        }
        FunctionKind::Parser {
            input,
            into,
            kind,
            declared,
        } => {
            // Each names a field, and a blank one names none.
            *input = tree::parse_name(input)?;
            *into = tree::parse_name(into)?;
            for d in declared.iter_mut() {
                // A csv column is a header, the key the parser reads: its name is that key's.
                d.name = match kind {
                    ParserKind::Csv(c) => tree::name_of(&d.name, c.split_dots).into_owned(),
                    _ => name(&d.name)?,
                };
            }
            if let Some(message) = declares_both(declared) {
                return Err(message);
            }
        }
        FunctionKind::Lookup(step) => {
            step.input = name(&step.input)?;
            step.into = tree::parse_name(&step.into)?;
        }
        FunctionKind::Unroll { field, .. } => *field = name(field)?,
        FunctionKind::Comment { .. }
        | FunctionKind::Code { .. }
        | FunctionKind::Drop { .. }
        | FunctionKind::Eval { .. } => {}
    }
    Ok(kind)
}

/// Why `declared` cannot stand, where it has both a name and a field under it: a name is a value or an object.
pub(crate) fn declares_both(declared: &[DeclaredField]) -> Option<String> {
    let under = |d: &&DeclaredField| declared.iter().find(|e| is_under(&e.name, &d.name));
    let (name, field) = declared.iter().find_map(|d| Some((&d.name, &under(&d)?.name)))?;
    Some(format!(
        "`{name}` and `{field}` are both declared, and a name is a value or an object, not both: \
         declare `{name}` as an object type, or only the fields under it"
    ))
}

/// `target = value;`, or `name: type = value;` where `target` is `name: type`. A colon and a space begin a type, so
/// `soap:Body` is a name. `Err` says what is wrong with `target`.
pub(crate) fn assignment(target: &str, value: Expr) -> Result<Stmt, String> {
    let typed = (target.match_indices(": "))
        .find_map(|(colon, _)| Some((tree::parse_name(target[..colon].trim_end()).ok()?, &target[colon + 1..])));
    let (target, ty) = match typed {
        Some((name, ty)) => (name, Some(parse_type(ty).map_err(|e| e.message)?)),
        None => (tree::parse_name(target)?, None),
    };
    // An empty span, which no part of the expression has: an error at it is the target's.
    Ok(Stmt::Assign {
        typed: ty.is_some(),
        value: declared(&target, ty, value),
        target,
        target_span: Span::default(),
    })
}

/// `move(from, to)` for each pair that names two places.
pub(crate) fn rename(pairs: &[(String, String)]) -> Vec<Stmt> {
    pairs
        .iter()
        .filter(|(from, to)| from != to)
        .enumerate()
        .flat_map(|(n, (from, to))| move_stmts(from, to, n + 1, Span::default()))
        .collect()
}

/// `delete(fields)`, clearing them on the rows a filter selects as a Rename does. A blank name removes nothing. A name
/// listed twice, or under an object also listed, goes with the first or the object: deleting it again would find no
/// field.
pub(crate) fn remove(fields: &[String]) -> Vec<Stmt> {
    let listed: std::collections::HashSet<&str> = fields.iter().map(String::as_str).collect();
    let mut seen = std::collections::HashSet::new();
    let names: Vec<String> = (fields.iter())
        .filter(|f| !f.trim().is_empty() && seen.insert(f.as_str()))
        .filter(|f| !crate::plan::tree::ancestors(f).any(|a| listed.contains(a)))
        .cloned()
        .collect();
    if names.is_empty() {
        return Vec::new();
    }
    vec![Stmt::Delete {
        names: names.into_iter().map(|n| (n, Span::default())).collect(),
        span: Span::default(),
    }]
}

/// `if (cond) drop()`. A blank condition drops nothing.
pub(crate) fn drop(cond: Option<Expr>) -> Vec<Stmt> {
    let span = Span::default();
    cond.map(|cond| Stmt::If {
        cond,
        then: vec![Stmt::Drop(span)],
        else_: Vec::new(),
    })
    .into_iter()
    .collect()
}

/// `Object.assign(into, json(input) as T)`, and the call each other kind makes, `T` an object of `fields`.
pub(crate) fn parser(
    input: &str,
    into: &str,
    kind: &ParserKind,
    fields: &[DeclaredField],
    held: impl Fn(&str) -> Held,
) -> Lowered {
    let text = field(input);
    let parse = match kind {
        ParserKind::Json { .. } => call("json", vec![text]),
        ParserKind::Cef { .. } => call("cef", vec![text]),
        ParserKind::Xml { .. } => call("xml", vec![text]),
        ParserKind::KeyValue(c) => {
            let quote = c
                .quote
                .map_or(Expr::new(Span::default(), ExprKind::Literal(Value::Null)), byte);
            let options = object(vec![
                ("pairSep", byte(c.pair_sep)),
                ("kvSep", byte(c.kv_sep)),
                ("quote", quote),
                ("escapes", boolean(c.escapes)),
                ("nextKey", boolean(c.next_key)),
            ]);
            let options = match c.skip.is_empty() {
                true => options,
                false => with_entry(options, "skip", strings(&c.skip)),
            };
            call("kv", vec![text, options])
        }
        ParserKind::Csv(c) => {
            let headers = c.headers.iter().map(|h| h.as_deref().map_or(null(), string)).collect();
            let options = object(vec![
                ("delimiter", byte(c.delimiter)),
                ("quote", byte(c.quote)),
                ("escape", c.escape.map_or(null(), byte)),
                ("squeeze", boolean(c.squeeze)),
                ("trim", boolean(c.trim)),
            ]);
            call("csv", vec![text, array(headers), options])
        }
        ParserKind::Grok(c) => {
            let mut args = vec![text, strings(&c.patterns)];
            if !c.custom_patterns.is_empty() {
                let named = c.custom_patterns.iter().map(|(k, p)| (k.as_str(), string(p))).collect();
                args.push(object(vec![("patterns", object(named))]));
            }
            call("grok", args)
        }
    };
    let parse = with_value(parse, "splitDots", boolean(kind.split_dots()));
    let typed = fields
        .iter()
        .map(|d| (d.name.as_str(), d.ty.clone(), d.time_source.as_ref()));
    let mut lowered = assign(into, typed, parse, held);
    lowered.body.extend(rebuild(input, kind));
    lowered
}

/// `input = csvRebuild(input, …)` or `kvRebuild`, where the parser rebuilds its input and skips something; with
/// nothing skipped the text it would write is the text it read.
fn rebuild(input: &str, kind: &ParserKind) -> Option<Stmt> {
    let text = field(input);
    let value = match kind {
        ParserKind::Csv(c) if c.rebuild && c.headers.iter().any(Option::is_none) => {
            let headers = c.headers.iter().map(|h| h.as_deref().map_or(null(), string)).collect();
            let escape = c.escape.map_or(string(""), byte);
            let args = vec![
                text,
                array(headers),
                byte(c.delimiter),
                byte(c.quote),
                escape,
                boolean(c.squeeze),
                boolean(c.trim),
            ];
            call("csvRebuild", args)
        }
        ParserKind::KeyValue(c) if c.rebuild && !c.skip.is_empty() => {
            let quote = c.quote.map_or(string(""), byte);
            let args = vec![
                text,
                strings(&c.skip),
                byte(c.pair_sep),
                byte(c.kv_sep),
                quote,
                boolean(c.escapes),
                boolean(c.next_key),
            ];
            call("kvRebuild", args)
        }
        _ => return None,
    };
    Some(Stmt::write(input.to_string(), value))
}

/// `Object.assign(into, lookup(table, input, {…}) as T)`, `T` an object of `outputs`, `step`'s, each at its type.
pub(crate) fn lookup(step: &LookupStep, outputs: &[LookupOutput], held: impl Fn(&str) -> Held) -> Lowered {
    let LookupStep {
        input,
        into,
        table,
        match_kind,
        multiplicity,
        key_column,
        ..
    } = step;
    let mut options = vec![
        (
            "match",
            string(match match_kind {
                MatchKind::Exact => "exact",
                MatchKind::Cidr => "cidr",
                MatchKind::Regex => "regex",
            }),
        ),
        ("column", string(key_column)),
    ];
    match multiplicity {
        Multiplicity::Best => {}
        Multiplicity::First => options.push(("first", boolean(true))),
        Multiplicity::All => options.push(("all", boolean(true))),
    }
    let mut fields = object(Vec::new());
    for o in outputs {
        let default = o.default.as_deref().map_or(null(), string);
        let keys: Vec<_> = tree::segments(&o.field).collect();
        put(&mut fields, &keys, array(vec![string(&o.source), default]));
    }
    options.push(("fields", fields));
    let parse = call("lookup", vec![string(table), field(input), object(options)]);
    let all = *multiplicity == Multiplicity::All;
    let typed = outputs.iter().map(|o| {
        let ty = match all {
            true => DataType::Array(Box::new(o.ty.clone())),
            false => o.ty.clone(),
        };
        (o.field.as_str(), ty, o.time_source.as_ref())
    });
    assign(into, typed, parse, held)
}

/// `Object.assign(into, parse as T)`, or `into := parse as T` where `into` is unbound: `T` is an open object of
/// `fields`, and the parse's `formats` reads each formatted `datetime`. A field the record may hold already is converted
/// after it, so it has its type on every row. One an object above it has no key for is made first, null.
fn assign<'f>(
    into: &str,
    fields: impl Iterator<Item = (&'f str, DataType, Option<&'f TimeSource>)>,
    parse: Expr,
    held: impl Fn(&str) -> Held,
) -> Lowered {
    let mut lowered = Lowered::default();
    let mut shape = DataType::Struct(Vec::new(), true);
    let mut formats = Vec::new();
    for (key, ty, time) in fields {
        let name = tree::join(into, key);
        match held(&name) {
            Held::Bound(t) if t == ty => {}
            // Refused: the name has another type.
            Held::Bound(_) => lowered.body.push(Stmt::Declare {
                name,
                name_span: Span::default(),
                ty: ty.clone(),
            }),
            Held::Free if tree::ancestors(&name).any(|above| matches!(held(above), Held::Bound(_))) => {
                let null = declared(&name, Some(ty.clone()), null());
                lowered.body.push(Stmt::typed(name, null));
            }
            Held::Free => {}
            Held::Key => {
                // Whole, as a variant, so an object converts with every field in it.
                let (to, value) = (DataType::Variant, Box::new(field(&name)));
                let value = Expr::new(Span::default(), ExprKind::Coerce { ty: to, value });
                let convert = read_as(&name, ty.clone(), time.cloned(), value);
                lowered.after.push(Stmt::typed(name, convert));
            }
        }
        if let Some(format) = time.and_then(time_expr) {
            formats.push((key, format));
        }
        nest(&mut shape, key, ty);
    }
    let parse = with_option(parse, "formats", formats);
    let value = Box::new(parse);
    let parse = Expr::new(Span::default(), ExprKind::Coerce { ty: shape, value });
    if let Held::Free = held(into) {
        lowered.body.push(Stmt::typed(into.to_string(), parse));
        return lowered;
    }
    if let Held::Key = held(into) {
        let open = declared(into, Some(DataType::Struct(Vec::new(), true)), field(into));
        lowered.body.push(Stmt::typed(into.to_string(), open));
    }
    let merged = Expr::new(
        Span::default(),
        ExprKind::Object(vec![(None, field(into)), (None, parse)]),
    );
    lowered.body.push(Stmt::write(into.to_string(), merged));
    lowered
}

/// `parse` with `entries` as its option `key`, in the options literal it ends with or a new one. No entries add nothing.
fn with_option(parse: Expr, key: &str, entries: Vec<(&str, Expr)>) -> Expr {
    match entries.is_empty() {
        true => parse,
        false => with_value(parse, key, object(entries)),
    }
}

/// `parse` with `value` as its option `key`, in the options literal it ends with or a new one.
fn with_value(mut parse: Expr, key: &str, value: Expr) -> Expr {
    let ExprKind::Call { args, .. } = &mut parse.kind else {
        return parse;
    };
    let option = (Some(key.to_string()), value);
    match args.last_mut().map(|a| &mut a.kind) {
        Some(ExprKind::Object(options)) => options.push(option),
        _ => args.push(Expr::new(Span::default(), ExprKind::Object(vec![option]))),
    }
    parse
}

/// `object` with `leaf` at `path` under it, each object on the way open.
fn nest(object: &mut DataType, path: &str, leaf: DataType) {
    let DataType::Struct(fields, _) = object else {
        return;
    };
    let (key, below) = tree::split_first(path);
    let at = match fields.iter().position(|(k, _)| *k == key) {
        Some(at) => at,
        None => {
            fields.push((key.into_owned(), DataType::Struct(Vec::new(), true)));
            fields.len() - 1
        }
    };
    match below {
        None => fields[at].1 = leaf,
        Some(below) => nest(&mut fields[at].1, below, leaf),
    }
}

pub(crate) fn call(name: &str, args: Vec<Expr>) -> Expr {
    let kind = ExprKind::Call {
        name: name.to_string(),
        args,
    };
    Expr::new(Span::default(), kind)
}

pub(crate) fn field(name: &str) -> Expr {
    Expr::new(Span::default(), ExprKind::Field(name.to_string()))
}

pub(crate) fn string(s: &str) -> Expr {
    Expr::new(Span::default(), ExprKind::Literal(Value::Str(s.to_string())))
}

/// Returns `time` as a `formats` value shaped as its field; `None` when everything in it is read automatically.
fn time_expr(time: &TimeSource) -> Option<Expr> {
    match time {
        TimeSource::Auto => None,
        TimeSource::Format(f) => Some(string(f)),
        TimeSource::Fields(fields) => {
            let formats: Vec<_> = fields
                .iter()
                .filter_map(|(k, t)| Some((k.as_str(), time_expr(t)?)))
                .collect();
            (!formats.is_empty()).then(|| object(formats))
        }
        TimeSource::Each(t) => time_expr(t).map(|e| array(vec![e])),
    }
}

fn byte(b: u8) -> Expr {
    string(&char::from(b).to_string())
}

fn boolean(b: bool) -> Expr {
    Expr::new(Span::default(), ExprKind::Literal(Value::Bool(b)))
}

fn null() -> Expr {
    Expr::new(Span::default(), ExprKind::Literal(Value::Null))
}

fn array(items: Vec<Expr>) -> Expr {
    Expr::new(Span::default(), ExprKind::Array(items))
}

fn strings(items: &[String]) -> Expr {
    array(items.iter().map(|s| string(s)).collect())
}

/// The object literal `options` with `value` at `key` after its entries.
fn with_entry(mut options: Expr, key: &str, value: Expr) -> Expr {
    if let ExprKind::Object(entries) = &mut options.kind {
        entries.push((Some(key.to_string()), value));
    }
    options
}

/// Puts `value` at `keys` in the object `into`, with an object at each key before the last, the way `lookup` reads
/// `fields`. `config_file::upgrade`'s `Fields::insert` nests the same way, in code text.
fn put(into: &mut Expr, keys: &[Cow<str>], value: Expr) {
    let (ExprKind::Object(entries), Some((key, below))) = (&mut into.kind, keys.split_first()) else {
        return;
    };
    if below.is_empty() {
        entries.push((Some(key.to_string()), value));
        return;
    }
    let at = entries
        .iter()
        .position(|(k, v)| k.as_deref() == Some(key) && matches!(v.kind, ExprKind::Object(_)))
        .unwrap_or_else(|| {
            entries.push((Some(key.to_string()), object(Vec::new())));
            entries.len() - 1
        });
    put(&mut entries[at].1, below, value);
}

fn object(entries: Vec<(&str, Expr)>) -> Expr {
    let entries = entries.into_iter().map(|(k, v)| (Some(k.to_string()), v)).collect();
    Expr::new(Span::default(), ExprKind::Object(entries))
}

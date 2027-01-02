//! A step lowered to the code it stands for (Compiler). The compiler lowers each step as it reaches it and
//! compiles the statements under the step's guard. A parser's or a lookup's fields are declared only where the name
//! does not already hold their type, so two filtered parsers may name one field (`Held`).

use std::borrow::Cow;

use crate::core::column::DataType;
use crate::expr::ast::{Expr, ExprKind, Function, Parameter, Span, Stmt, Value};
use crate::expr::parse::{declared, move_stmts, parse_type};
use crate::plan::config::{DeclaredField, FunctionKind, LookupStep, MatchKind, Multiplicity, ParserKind, TimeSource};
use crate::plan::tree;
use crate::plan::tree::is_under;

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
/// blank, so that the step reports its own error. `Err` names the field that does not read as a name. `typed` is
/// called for each name that a statement of the step is about, with the name as the user wrote it, its setting's name in
/// the file, and its position where the setting is a list.
pub(crate) fn names(
    kind: &FunctionKind,
    mut typed: impl FnMut(&str, &'static str, Option<usize>),
) -> Result<FunctionKind, String> {
    let name = |text: &str| match text.trim() {
        "" => Ok(text.to_string()),
        _ => tree::parse_name(text),
    };
    let mut kind = kind.clone();
    match &mut kind {
        FunctionKind::Rename { pairs } => {
            for (at, (from, to)) in pairs.iter_mut().enumerate() {
                typed(from, "from", Some(at));
                (*from, *to) = (name(from)?, name(to)?);
            }
        }
        FunctionKind::Remove { fields } => {
            for (at, field) in fields.iter_mut().enumerate() {
                typed(field, "fields", Some(at));
                *field = name(field)?;
            }
        }
        FunctionKind::Parser {
            input,
            into,
            kind,
            declared,
        } => {
            typed(input, "input", None);
            typed(into, "into", None);
            // Each names a field, and a blank one names none.
            *input = tree::parse_name(input)?;
            *into = tree::parse_name(into)?;
            for (at, d) in declared.iter_mut().enumerate() {
                typed(&d.name, "declared", Some(at));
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
            typed(&step.input, "input", None);
            typed(&step.into, "into", None);
            for (at, output) in step.outputs.iter().enumerate() {
                typed(output, "outputs", Some(at));
            }
            step.input = name(&step.input)?;
            step.into = tree::parse_name(&step.into)?;
        }
        FunctionKind::Unroll { field, .. } => {
            typed(field, "field", None);
            *field = name(field)?;
        }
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
pub(crate) fn assignment(target: &str, span: Span, value: Expr) -> Result<Stmt, String> {
    let typed = (target.match_indices(": "))
        .find_map(|(colon, _)| Some((tree::parse_name(target[..colon].trim_end()).ok()?, &target[colon + 1..])));
    let (target, ty) = match typed {
        Some((name, ty)) => (name, Some(parse_type(ty).map_err(|e| e.message)?)),
        None => (tree::parse_name(target)?, None),
    };
    Ok(Stmt::Assign {
        retypes: ty.is_some(),
        value: declared(&target, ty, value),
        target,
        target_span: span,
    })
}

/// `move(from, to)` for each pair that names two places.
pub(crate) fn rename(pairs: &[(String, String)], spans: &[Span]) -> Vec<Stmt> {
    (pairs.iter().zip(spans))
        .flat_map(|((from, to), &at)| move_stmts(from, to, at))
        .collect()
}

/// `delete(fields)`. A blank name removes nothing.
pub(crate) fn remove(fields: &[String], spans: &[Span]) -> Vec<Stmt> {
    (fields.iter().zip(spans))
        .filter(|(f, _)| !f.trim().is_empty())
        .map(|(f, &at)| Stmt::delete(f.clone(), at))
        .collect()
}

/// `if (cond) drop()`. A blank condition drops nothing.
pub(crate) fn drop(cond: Option<Expr>) -> Vec<Stmt> {
    cond.map(|cond| Stmt::If {
        then: vec![Stmt::Drop(cond.span)],
        cond,
        else_: Vec::new(),
    })
    .into_iter()
    .collect()
}

/// The local that gets what a Parser step's parse returns. No field has this name: a key that has a `"` is spelled in
/// brackets.
const PARSED: &str = "\"parsed\"";

/// `Object.assign(into, json(input) as T)`, and the call each other kind makes, `T` an object of `fields`. Where a
/// field has a time format, the parse goes to a local first: `T` reads that field as text, and `parseTime` converts it
/// there.
pub(crate) fn parser(
    input: &str,
    into: &str,
    kind: &ParserKind,
    fields: &[DeclaredField],
    held: impl Fn(&str) -> Held,
    spans: &[Span],
) -> Lowered {
    let text = Expr::new(spans[0], ExprKind::Field(input.to_string()));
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
    let mut read = DataType::Struct(Default::default(), true);
    let mut before = Vec::new();
    let mut keys = Vec::new();
    for (d, &at) in fields.iter().zip(&spans[2..]) {
        nest(&mut read, &d.name, read_type(&d.ty, d.time_source.as_ref()));
        keys.push((d.name.clone(), at));
        let name = tree::join(PARSED, &d.name);
        let value = d.time_source.as_ref().and_then(|time| convert(&name, time));
        before.extend(value.map(|value| Stmt::typed(name, Expr { span: at, ..value })));
    }
    let mut parse = coerce(read, parse, keys);
    if !before.is_empty() {
        before.insert(0, Stmt::local(PARSED.to_string(), parse));
        parse = field(PARSED);
    }
    let declared = (fields.iter().zip(&spans[2..])).map(|(d, &at)| (d.name.as_str(), &d.ty, at));
    let mut lowered = assign(into, spans, declared, parse, held);
    lowered.body.splice(0..0, before);
    lowered.body.extend(rebuild(input, kind));
    lowered
}

/// The type a parse reads a field of type `ty` at: `ty`, except that each `datetime` that `time` gives a format is read
/// as text.
fn read_type(ty: &DataType, time: Option<&TimeSource>) -> DataType {
    match (ty, time) {
        (_, Some(TimeSource::Format(_))) => DataType::Str,
        (DataType::Array(element), Some(TimeSource::Each(time))) => {
            DataType::Array(Box::new(read_type(element, Some(time))))
        }
        (DataType::Struct(fields, open), Some(TimeSource::Fields(times))) => {
            let time = |key: &String| times.iter().find(|(k, _)| k == key).map(|(_, time)| time);
            let fields = fields.iter().map(|(k, ty)| (k.clone(), read_type(ty, time(k))));
            DataType::Struct(fields.collect(), *open)
        }
        _ => ty.clone(),
    }
}

/// `name`, with `parseTime` converting the text of each field that `time` gives a format. `None` where `time` has no
/// format.
fn convert(name: &str, time: &TimeSource) -> Option<Expr> {
    match time {
        TimeSource::Auto => None,
        TimeSource::Format(format) => Some(call("parseTime", vec![field(name), string(format)])),
        TimeSource::Fields(times) => {
            let converted = times
                .iter()
                .filter_map(|(key, time)| Some((Some(key.clone()), convert(&tree::child(name, key), time)?)));
            let entries: Vec<_> = std::iter::once((None, field(name))).chain(converted).collect();
            (entries.len() > 1).then(|| Expr::new(Span::default(), ExprKind::Object(entries)))
        }
        TimeSource::Each(time) => {
            let element = convert("e", time)?;
            Some(call("map", vec![field(name), arrow("e", element)]))
        }
    }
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

/// `Object.assign(into, lookup(table, input, {…}) as T)`, `T` an object of `step`'s outputs, each at the type that
/// `declared`, the table's fields, gives it. `Err` says which output does not read as a name.
pub(crate) fn lookup(
    step: &LookupStep,
    declared: &[DeclaredField],
    held: impl Fn(&str) -> Held,
    spans: &[Span],
) -> Result<Lowered, String> {
    let LookupStep {
        input,
        into,
        table,
        match_kind,
        multiplicity,
        key_column,
        outputs,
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
    let mut typed = Vec::with_capacity(outputs.len());
    for path in outputs {
        let name = tree::parse_name(path)?;
        let keys: Vec<_> = tree::segments(&name).collect();
        put(&mut fields, &keys, string(path));
        let field = declared.iter().find(|f| f.name == *path);
        let ty = field.map_or(DataType::Variant, |f| f.ty.clone());
        let ty = match multiplicity {
            Multiplicity::All => DataType::Array(Box::new(ty)),
            Multiplicity::Best | Multiplicity::First => ty,
        };
        typed.push((name, ty, field.and_then(|f| f.time_source.as_ref())));
    }
    options.push(("fields", fields));
    let mut read = DataType::Struct(Default::default(), true);
    let mut formats = Vec::new();
    for (name, ty, time) in &typed {
        nest(&mut read, name, ty.clone());
        formats.extend(time.and_then(time_expr).map(|format| (name.as_str(), format)));
    }
    let parse = call(
        "lookup",
        vec![
            string(table),
            Expr::new(spans[0], ExprKind::Field(input.clone())),
            object(options),
        ],
    );
    let keys = (typed.iter().zip(&spans[2..])).map(|((name, ..), &at)| (name.clone(), at));
    let parse = coerce(read, with_option(parse, "formats", formats), keys.collect());
    let typed = (typed.iter().zip(&spans[2..])).map(|((name, ty, _), &at)| (name.as_str(), ty, at));
    Ok(assign(into, spans, typed, parse, held))
}

/// `Object.assign(into, parse)`, or `into := parse` where `into` is unbound: `parse` is an open object of `fields`. A
/// field the record may already have is converted after the merge, so it has its type on every row.
fn assign<'f>(
    into: &str,
    spans: &[Span],
    fields: impl Iterator<Item = (&'f str, &'f DataType, Span)>,
    parse: Expr,
    held: impl Fn(&str) -> Held,
) -> Lowered {
    let at = spans[1];
    // An error in the parse is about the step, and not about `into`.
    let step = spans[0].join(spans[spans.len() - 1]);
    let parse = Expr { span: step, ..parse };
    let mut lowered = Lowered::default();
    for (key, ty, own) in fields {
        let name = tree::join(into, key);
        match held(&name) {
            Held::Bound(t) if t == *ty => {}
            // Refused: the name has another type.
            Held::Bound(_) => lowered.body.push(Stmt::Declare {
                name,
                name_span: own,
                ty: ty.clone(),
            }),
            Held::Free => {}
            Held::Key => {
                let converted = coerce(ty.clone(), field(&name), Vec::new());
                lowered.after.push(Stmt::typed(name, Expr { span: own, ..converted }));
            }
        }
    }
    if let Held::Free = held(into) {
        lowered.body.push(Stmt::typed(into.to_string(), parse));
        return lowered;
    }
    if let Held::Key = held(into) {
        let open = coerce(DataType::Struct(Default::default(), true), field(into), Vec::new());
        lowered
            .body
            .push(Stmt::typed(into.to_string(), Expr { span: at, ..open }));
    }
    let merged = Expr::new(at, ExprKind::Object(vec![(None, field(into)), (None, parse)]));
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
    let at = (fields.entry(key.into_owned())).or_insert_with(|| DataType::Struct(Default::default(), true));
    match below {
        None => *at = leaf,
        Some(below) => nest(at, below, leaf),
    }
}

pub(crate) fn call(name: &str, args: Vec<Expr>) -> Expr {
    let kind = ExprKind::Call {
        name: name.to_string(),
        args,
    };
    Expr::new(Span::default(), kind)
}

/// `value as ty`, with where each key of `ty` is written.
fn coerce(ty: DataType, value: Expr, keys: Vec<(String, Span)>) -> Expr {
    let value = Box::new(value);
    Expr::new(Span::default(), ExprKind::Coerce { keys, ty, value })
}

/// `param => value`.
fn arrow(param: &str, value: Expr) -> Expr {
    let param = Parameter {
        name: param.to_string(),
        span: Span::default(),
        ty: None,
    };
    let function = Function {
        params: vec![param],
        ret: None,
        body: vec![Stmt::Return(value)],
    };
    Expr::new(Span::default(), ExprKind::Arrow(function))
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

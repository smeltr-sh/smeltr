//! The parse functions `json`, `kv`, `csv`, `grok` and `lookup` where a statement writes them:
//! `Object.assign($, f(…))`, `$ = f(…)`, `x = f(…)` and `x: T = f(…)`. Each takes its text, then what its kernel
//! needs, then an options literal for what has a default:
//!
//! ```text
//! json(text, {splitDots: true, formats: {ts: "%d/%m/%Y"}})
//! kv(text, {pairSep: " ", kvSep: "=", quote: "\"", skip: ["devid"]})
//! csv(text, ["a", "b"], {delimiter: ","})
//! grok(text, ["%{INT:status}"], {patterns: {NAME: "regex"}})
//! lookup("geo", key, {match: "cidr", column: "net", first: true, fields: {city: "city_name", country: ["country", "?"]}})
//! ```
//!
//! A lookup names its table before its key, and its options name each output with its column, or its column and its
//! default. Every parser takes `splitDots`, whether a key it reads is split at its dots into a path. Every function
//! takes `formats`, which names the text format a `datetime` field is read in; without it the
//! field is read in any format the parser knows. Everything but the text is read at compile time, so it is written as
//! literals.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use crate::core::column::DataType;
use crate::expr::ast::{Expr, ExprKind, Span, Value};
use crate::expr::inline::{is_reserved, reserved};
use crate::expr::ir::{Ir, IrKind, flatten};
use crate::format::grok_pattern::Holds;
use crate::format::grok_scan::Matcher;
use crate::plan::compile::{Call, Here, Instr, Op, Output, ParseObject, ParserStep, auto_time, read_formats};
use crate::plan::config::{
    CompileError, CsvConfig, DeclaredField, GrokConfig, GrokPatterns, KvConfig, LookupOutput, LookupSource,
    LookupTable, MatchKind, Multiplicity, ParserKind, TimeSource,
};
use crate::plan::lower;
use crate::plan::resolve::{
    Origin, ResourceBuilder, SymbolTable, describe_expr, object_ir, resolve, undeclared_use, variant_use,
};
use crate::plan::tree::{self, Node, Object, Place};

/// The parse functions, each a call `ParseCall::of` reads.
pub(crate) const PARSE_FNS: [&str; 7] = ["json", "kv", "cef", "xml", "csv", "grok", "lookup"];

/// The options each parse function's options literal may name.
pub const OPTIONS: [(&str, &[&str]); 7] = [
    ("json", &["splitDots", "formats"]),
    (
        "kv",
        &[
            "pairSep",
            "kvSep",
            "quote",
            "escapes",
            "nextKey",
            "skip",
            "splitDots",
            "formats",
        ],
    ),
    ("cef", &["splitDots", "formats"]),
    ("xml", &["splitDots", "formats"]),
    (
        "csv",
        &[
            "delimiter",
            "quote",
            "escape",
            "squeeze",
            "trim",
            "splitDots",
            "formats",
        ],
    ),
    ("grok", &["patterns", "splitDots", "formats"]),
    ("lookup", &["match", "column", "first", "all", "fields", "formats"]),
];

/// The options that a call of the function `name` can set.
fn known_options(name: &str) -> &'static [&'static str] {
    OPTIONS.iter().find(|(n, _)| *n == name).map_or(&[], |(_, known)| known)
}

/// Whether the parse function `name` splits a key at its dots when its call does not say: where dots are the format's
/// way to nest (kv), or the author writes the key (a grok capture, a CSV column).
pub(crate) fn split_dots_default(name: &str) -> bool {
    matches!(name, "kv" | "grok" | "csv")
}

/// A call of a parse function.
pub(crate) struct ParseCall<'e> {
    pub(crate) name: &'e str,
    /// The text it parses; a lookup's key.
    pub(crate) input: &'e Expr,
    /// A lookup's table.
    table: Option<&'e Expr>,
    /// What follows the text.
    args: &'e [Expr],
}

/// What a `lookup` call reads, and how.
pub(crate) struct LookupArgs {
    pub(crate) table: String,
    pub(crate) match_kind: MatchKind,
    pub(crate) multiplicity: Multiplicity,
    pub(crate) key_column: String,
    /// Each output, its column and its default.
    pub(crate) fields: Vec<(String, String, Option<String>)>,
}

impl<'e> ParseCall<'e> {
    /// `e` as a parse function's call, where it is one.
    pub(crate) fn of(e: &'e Expr) -> Option<ParseCall<'e>> {
        let ExprKind::Call { name, args } = &e.kind else {
            return None;
        };
        let name = PARSE_FNS.into_iter().find(|n| n == name)?;
        let (table, args) = match name {
            "lookup" => args.split_first().map(|(t, rest)| (Some(t), rest))?,
            _ => (None, args.as_slice()),
        };
        let (input, args) = args.split_first()?;
        Some(ParseCall {
            name,
            input,
            table,
            args,
        })
    }

    /// The table and the options of a `lookup` call. `Err` says which argument is wrong.
    pub(crate) fn lookup(&self) -> Result<LookupArgs, String> {
        const SHAPE: &str = "`lookup` is called as `lookup(table, key, {match, column, first, all, fields, formats})`";
        let (Some(table), [literal]) = (self.table, self.args) else {
            return Err(SHAPE.to_string());
        };
        let ExprKind::Literal(Value::Str(table)) = &table.kind else {
            return Err("`lookup`'s table is its id, written as a string".to_string());
        };
        let options = options(self.name, Some(literal), known_options(self.name))?;
        let get = |key: &str| options.get(key).map(|e| &e.kind);
        let flag = |key: &str| match get(key) {
            None | Some(ExprKind::Literal(Value::Bool(false))) => Ok(false),
            Some(ExprKind::Literal(Value::Bool(true))) => Ok(true),
            _ => Err(format!("`lookup`'s `{key}` is `true` or `false`")),
        };
        let multiplicity = match (flag("first")?, flag("all")?) {
            (true, true) => return Err("`lookup` takes `first` or `all`, not both".to_string()),
            (true, false) => Multiplicity::First,
            (false, true) => Multiplicity::All,
            (false, false) => Multiplicity::Best,
        };
        let match_kind = match get("match") {
            None => MatchKind::Exact,
            Some(ExprKind::Literal(Value::Str(m))) if m == "exact" => MatchKind::Exact,
            Some(ExprKind::Literal(Value::Str(m))) if m == "cidr" => MatchKind::Cidr,
            Some(ExprKind::Literal(Value::Str(m))) if m == "regex" => MatchKind::Regex,
            Some(_) => return Err("`lookup`'s `match` is \"exact\", \"cidr\" or \"regex\"".to_string()),
        };
        let key_column = match get("column") {
            None => String::new(),
            Some(ExprKind::Literal(Value::Str(c))) => c.clone(),
            Some(_) => return Err("`lookup`'s `column` is the key column's name, written as a string".to_string()),
        };
        const FIELDS: &str = "`lookup`'s `fields` maps each output to its column, `\"column\"`, or to its column \
                              and its default, `[\"column\", \"default\"]`; an output can sit in an object, \
                              `{geo: {city: \"column\"}}`, which writes `geo.city`";
        let Some(ExprKind::Object(entries)) = get("fields") else {
            return Err(FIELDS.to_string());
        };
        let text = |e: &Expr| match &e.kind {
            ExprKind::Literal(Value::Str(s)) => Some(s.clone()),
            _ => None,
        };
        // An entry that is an object holds outputs, written under that entry's name.
        let mut fields = Vec::new();
        let mut objects = vec![(String::new(), entries)];
        while let Some((under, entries)) = objects.pop() {
            for (key, e) in entries {
                let mut out = under.clone();
                crate::plan::tree::push_key(&mut out, key.as_deref().ok_or(FIELDS)?);
                let (column, default) = match &e.kind {
                    ExprKind::Object(inner) => {
                        objects.push((out, inner));
                        continue;
                    }
                    ExprKind::Literal(Value::Str(c)) => (c.clone(), None),
                    ExprKind::Array(pair) => match pair.as_slice() {
                        [c, d] => match (text(c), &d.kind) {
                            (Some(c), ExprKind::Literal(Value::Null)) => (c, None),
                            (Some(c), _) => (c, Some(text(d).ok_or(FIELDS)?)),
                            _ => return Err(FIELDS.to_string()),
                        },
                        _ => return Err(FIELDS.to_string()),
                    },
                    _ => return Err(FIELDS.to_string()),
                };
                fields.push((out, column, default));
            }
        }
        if fields.is_empty() {
            return Err(FIELDS.to_string());
        }
        Ok(LookupArgs {
            table: table.clone(),
            match_kind,
            multiplicity,
            key_column,
            fields,
        })
    }

    /// The parser this call runs, and its compiled grok matcher, which may name the bundle's `grok_patterns`. `Err`
    /// says which argument is wrong.
    pub(crate) fn kind(&self, grok_patterns: &GrokPatterns) -> Result<(ParserKind, Option<Arc<Matcher>>), String> {
        let name = self.name;
        let required = match name {
            "json" | "kv" | "cef" | "xml" => 0,
            "csv" | "grok" => 1,
            _ => unreachable!("`lookup` reads its arguments in `ParseCall::lookup`"),
        };
        if self.args.len() < required || self.args.len() > required + 1 {
            let shape = match name {
                "json" => "json(text, {splitDots, formats})",
                "cef" => "cef(text, {splitDots, formats})",
                "xml" => "xml(text, {splitDots, formats})",
                "kv" => "kv(text, {pairSep, kvSep, quote, escapes, nextKey, skip, splitDots, formats})",
                "csv" => "csv(text, [headers], {delimiter, quote, escape, squeeze, trim, splitDots, formats})",
                _ => "grok(text, [patterns], {patterns, splitDots, formats})",
            };
            return Err(format!("`{name}` is called as `{shape}`, the options optional"));
        }
        let options = options(name, self.args.get(required), known_options(name))?;
        let byte = |key: &str, default: u8| -> Result<u8, String> {
            match options.get(key) {
                None => Ok(default),
                Some(e) => match &e.kind {
                    ExprKind::Literal(Value::Str(s)) if s.len() == 1 => Ok(s.as_bytes()[0]),
                    _ => Err(format!("`{name}`'s `{key}` is one character, written as a string")),
                },
            }
        };
        let flag = |key: &str, default: bool| match options.get(key).map(|e| &e.kind) {
            None => Ok(default),
            Some(ExprKind::Literal(Value::Bool(b))) => Ok(*b),
            Some(_) => Err(format!("`{name}`'s `{key}` is `true` or `false`")),
        };
        // `null` turns the byte off.
        let maybe_byte = |key: &str, default: Option<u8>| match options.get(key).map(|e| &e.kind) {
            Some(ExprKind::Literal(Value::Null)) => Ok(None),
            Some(_) => byte(key, 0).map(Some),
            None => Ok(default),
        };
        let split_dots = flag("splitDots", split_dots_default(name))?;
        Ok(match name {
            "json" => (ParserKind::Json { split_dots }, None),
            "cef" => (ParserKind::Cef { split_dots }, None),
            "xml" => (ParserKind::Xml { split_dots }, None),
            "kv" => {
                let d = KvConfig::default();
                let config = KvConfig {
                    split_dots,
                    pair_sep: byte("pairSep", d.pair_sep)?,
                    kv_sep: byte("kvSep", d.kv_sep)?,
                    quote: maybe_byte("quote", d.quote)?,
                    escapes: flag("escapes", d.escapes)?,
                    next_key: flag("nextKey", d.next_key)?,
                    skip: match options.get("skip") {
                        None => Vec::new(),
                        Some(e) => strings(name, "skipped keys", e)?,
                    },
                    rebuild: false,
                };
                (ParserKind::KeyValue(config), None)
            }
            "csv" => {
                let ExprKind::Array(items) = &self.args[0].kind else {
                    return Err(HEADERS.to_string());
                };
                let headers = items
                    .iter()
                    .map(|i| match &i.kind {
                        ExprKind::Literal(Value::Str(s)) => Ok(Some(s.clone())),
                        ExprKind::Literal(Value::Null) => Ok(None),
                        _ => Err(HEADERS.to_string()),
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                let named: Vec<&String> = headers.iter().flatten().collect();
                if let Some(h) = named.iter().find(|h| named.iter().filter(|o| o == h).count() > 1) {
                    return Err(format!(
                        "csv: more than one column is named `{h}`, so which one the field takes its value from is \
                         whichever comes last. Give each column its own name."
                    ));
                }
                let d = CsvConfig::default();
                let quote = byte("quote", d.quote)?;
                let config = CsvConfig {
                    split_dots,
                    delimiter: byte("delimiter", d.delimiter)?,
                    headers,
                    quote,
                    // An escape that is the quote is a doubled quote.
                    escape: maybe_byte("escape", d.escape)?.filter(|&e| e != quote),
                    squeeze: flag("squeeze", d.squeeze)?,
                    trim: flag("trim", d.trim)?,
                    rebuild: false,
                };
                (ParserKind::Csv(config), None)
            }
            _ => {
                let patterns = strings(name, "patterns", &self.args[0])?;
                let custom_patterns = match options.get("patterns") {
                    None => Vec::new(),
                    Some(e) => match &e.kind {
                        ExprKind::Object(entries) => entries
                            .iter()
                            .map(|(k, v)| match (k, &v.kind) {
                                (Some(k), ExprKind::Literal(Value::Str(p))) => Ok((k.clone(), p.clone())),
                                _ => Err("grok's `patterns` option maps each name to a pattern string".to_string()),
                            })
                            .collect::<Result<_, _>>()?,
                        _ => return Err("grok's `patterns` option is an object of named patterns".to_string()),
                    },
                };
                let config = GrokConfig {
                    split_dots,
                    patterns,
                    custom_patterns,
                };
                let matcher = Matcher::compile_with(&config, grok_patterns).map_err(|e| format!("grok: {e}"))?;
                (ParserKind::Grok(config), Some(Arc::new(matcher)))
            }
        })
    }

    /// The `formats` option: each key, under what the call writes, with how its text is read: a format, or for an
    /// object or array the formats inside it, shaped as it is. Read after `kind` or `lookup`, which check the options
    /// around it.
    pub(crate) fn formats(&self) -> Result<Vec<(String, TimeSource)>, String> {
        let literal = match self.name {
            "lookup" | "json" | "kv" | "cef" | "xml" => self.args.first(),
            _ => self.args.get(1),
        };
        let entry = match literal.map(|e| &e.kind) {
            Some(ExprKind::Object(entries)) => entries.iter().find(|(k, _)| k.as_deref() == Some("formats")),
            _ => None,
        };
        let Some((_, formats)) = entry else {
            return Ok(Vec::new());
        };
        match time_source(formats)? {
            TimeSource::Fields(fields) => Ok(fields),
            _ => Err(FORMATS.to_string()),
        }
    }
}

/// What the calls of parses and lookups in an expression read of the pipeline, and the instructions they add.
#[derive(Clone)]
pub(crate) struct Calls<'p> {
    /// The bundle's lookup tables, by id.
    pub(crate) tables: &'p HashMap<String, Result<LookupTable, String>>,
    pub(crate) grok_patterns: &'p GrokPatterns,
    pub(crate) step: ParserStep<'p>,
    /// Where the expression is.
    pub(crate) here: Here,
    /// What runs before the expression.
    pub(crate) instrs: Vec<Instr>,
}

/// What a parse or a lookup does: the instruction, less its input, and the object it returns, each of whose slots is one
/// that the instruction fills.
struct Run {
    call: Call,
    outputs: Vec<Output>,
    object: Object,
}

/// The compile error `message`, which the caller gives its place.
fn fail<T>(message: impl Into<String>) -> Result<T, CompileError> {
    Err(CompileError::new(None, message))
}

impl ParseCall<'_> {
    /// Resolves the call to the object it returns, and adds the instruction that runs it. A field that the object type
    /// `ty` names has the type given there.
    pub(crate) fn resolve(
        &self,
        ty: &DataType,
        syms: &mut SymbolTable,
        res: &mut ResourceBuilder,
    ) -> Result<Ir, CompileError> {
        if res.calls.is_none() {
            return fail(format!(
                "`{}` runs only in a code block, which expands the functions it calls",
                self.name
            ));
        }
        let input = resolve(self.input, syms, res)?;
        let calls = res.calls.as_mut().expect("checked above");
        let Run { call, outputs, object } = match self.name {
            "lookup" => self.run_lookup(&input.ty, ty, calls, syms)?,
            _ => self.run_parse(&input.ty, ty, calls, syms)?,
        };
        let Here { guard, id } = calls.here;
        let mut emit = |op, ty: DataType, guard, syms: &mut SymbolTable| {
            let out = syms.temp(ty.clone(), Origin::Temp);
            calls.instrs.push(Instr::new(op, out, ty, guard, id));
            out
        };
        let input = match input.kind {
            IrKind::Field(slot) => slot,
            _ => emit(
                Op::Eval {
                    ir: flatten(input.clone()),
                },
                input.ty,
                guard,
                syms,
            ),
        };
        let run = Op::Call {
            input,
            guard,
            outputs,
            call,
        };
        emit(run, DataType::Bool, None, syms);
        Ok(object_ir(&object, Span::default(), syms))
    }

    /// What this call of a parser does with text of type `input`.
    fn run_parse(
        &self,
        input: &DataType,
        ty: &DataType,
        calls: &Calls,
        syms: &mut SymbolTable,
    ) -> Result<Run, CompileError> {
        let Calls { step, here, .. } = calls;
        let id = here.id;
        let (kind, matcher) = self.kind(calls.grok_patterns).or_else(fail)?;
        let text = describe_expr(self.input);
        match input {
            // Bytes are not text until a `decode` says how to read them.
            DataType::Str | DataType::Null => {}
            DataType::Variant => {
                let named = match &self.input.kind {
                    ExprKind::Field(name) => undeclared_use(name, &format!("`{name}: str = {name};`"), syms),
                    _ => None,
                };
                return fail(named.unwrap_or_else(|| format!("`{text}` {}", variant_use(None))));
            }
            t => {
                let mut message = format!("`{}` parses text, and `{text}` is {}", self.name, t.spell());
                if *t == DataType::Bytes {
                    message.push_str(", which `decode(value, encoding)` reads as text");
                }
                return fail(message);
            }
        }
        let keys = matcher_keys(&kind, &matcher);
        for name in &step.chosen {
            if !keys.iter().flatten().any(|(k, _)| k == name) {
                let message = format!("no pattern captures `{name}`, so this step never writes it");
                syms.warnings.push(CompileError::new(Some(id), message));
            }
        }
        let formats = self.formats().or_else(fail)?;
        let declared = parse_fields(keys, ty, step);
        if let Some(message) = lower::declares_both(&declared) {
            return fail(message);
        }

        // A dynamic parser's declared object is its leaves and its unclaimed fields: each leaf is a field the
        // parse writes, and the object takes the keys under its name that no leaf takes.
        let (mut leaves, declared_objects) = match kind.is_dynamic() {
            true => lower_objects(&declared),
            false => (declared, Vec::new()),
        };
        if let Some(d) = leaves.iter().find(|d| is_reserved(&d.name)) {
            return fail(reserved(&d.name));
        }
        let fields = leaves.iter_mut().map(|d| (d.name.as_str(), &d.ty, &mut d.time_source));
        if let Err(message) = read_formats(formats, fields) {
            return fail(message);
        }

        let mut object = Object::default();
        // The keys an open object does not name are its unclaimed fields. A closed one drops them.
        let schema = match kind {
            ParserKind::Json { .. } | ParserKind::KeyValue(_) | ParserKind::Cef { .. } | ParserKind::Xml { .. } => {
                schema_keys(step.schemas, &step.into).map(std::sync::Arc::new)
            }
            _ => None,
        };
        let objects: Vec<ParseObject> = declared_objects
            .into_iter()
            .map(|(name, closed)| {
                let out = syms.temp(DataType::Variant, Origin::Function(id));
                match closed {
                    false => object.put_place(&Place::Unclaimed(name.clone()), out),
                    true if name.is_empty() => {}
                    true => object.put(&name, Node::Object(Object::default())),
                }
                let schema = schema.clone().filter(|_| name.is_empty());
                ParseObject {
                    name,
                    out,
                    closed,
                    schema,
                }
            })
            .collect();
        // Every declared field gets a slot of its declared type, whether or not anything reads it.
        let outputs = leaves
            .into_iter()
            .map(|DeclaredField { name, ty, time_source }| {
                let slot = syms.temp(ty.clone(), Origin::Function(id));
                object.put(&name, Node::Leaf(slot));
                Output {
                    name,
                    slot,
                    ty,
                    time_source,
                    unclaimed: false,
                }
            })
            .collect();
        let call = Call::Parse { kind, matcher, objects };
        Ok(Run { call, outputs, object })
    }

    /// What this call of `lookup` does with a key of type `input`. An output has the type `ty` gives it, else its
    /// column's type in the table, else variant.
    fn run_lookup(
        &self,
        input: &DataType,
        ty: &DataType,
        calls: &Calls,
        syms: &mut SymbolTable,
    ) -> Result<Run, CompileError> {
        let args = self.lookup().or_else(fail)?;
        let tables = calls.tables;
        let table = match tables.get(&args.table) {
            Some(Ok(table)) => table,
            Some(Err(e)) => return fail(format!("lookup table `{}`: {e}", args.table)),
            None => {
                let mut names: Vec<&str> = tables.keys().map(String::as_str).collect();
                names.sort_unstable();
                let has = match names.is_empty() {
                    true => "none".to_string(),
                    false => name_hint(names.into_iter()),
                };
                return fail(format!(
                    "no lookup table is named `{}`; the bundle has {has}",
                    args.table
                ));
            }
        };
        let mut outputs: Vec<LookupOutput> = args
            .fields
            .into_iter()
            .map(|(out, column, default)| {
                let declared = table.fields.iter().find(|f| f.name == column);
                let (ty, time_source) = match (type_under(ty, &out), declared) {
                    (Some(DataType::Array(t)), _) => ((**t).clone(), None),
                    (Some(t), _) => (t.clone(), None),
                    (None, Some(d)) => (d.ty.clone(), d.time_source.clone()),
                    (None, None) => (DataType::Variant, None),
                };
                LookupOutput {
                    source: column,
                    field: out,
                    default,
                    time_source: time_source.or_else(|| auto_time(&ty)),
                    ty,
                }
            })
            .collect();
        let fields = outputs
            .iter_mut()
            .map(|o| (o.field.as_str(), &o.ty, &mut o.time_source));
        if let Err(message) = self.formats().and_then(|f| read_formats(f, fields)) {
            return fail(message);
        }
        // A key is read, so a variant one needs its declaration. A `null` one belongs to every type, and
        // misses on every row.
        let key = describe_expr(self.input);
        match input {
            DataType::Null | DataType::Bool | DataType::I64 | DataType::F64 | DataType::Str | DataType::Bytes => {}
            DataType::Variant => {
                let hint = format!("`{key}: str = {key};`");
                return fail(
                    undeclared_use(&key, &hint, syms)
                        .unwrap_or_else(|| format!("lookup input `{key}` {}", variant_use(Some(&hint)))),
                );
            }
            t => {
                return fail(format!(
                    "lookup input `{key}` has type {}, which can't be used as a lookup key",
                    t.spell()
                ));
            }
        }

        let loaded = match &table.source {
            LookupSource::Csv { file, delimiter } => file
                .map_stored()
                .and_then(|(map, stored)| {
                    let (shown, key) = (file.shown(), args.key_column.as_str());
                    crate::lookup::RowTable::from_csv(&shown, map, stored.as_deref(), *delimiter, key, args.match_kind)
                })
                .map(crate::lookup::Table::Row),
            LookupSource::Inline { headers, rows } => {
                crate::lookup::RowTable::build(headers.clone(), rows.clone(), args.key_column.as_str(), args.match_kind)
                    .map(crate::lookup::Table::Row)
            }
            LookupSource::Mmdb { file } => {
                if args.match_kind != crate::plan::config::MatchKind::Cidr {
                    return fail(
                        "an MMDB lookup source must use CIDR matching (it has no other \
                         notion of a key column) -- its own IP trie is the match"
                            .to_string(),
                    );
                }
                if args.multiplicity == crate::plan::config::Multiplicity::All {
                    return fail(
                        "an MMDB lookup finds at most one record by construction (its \
                         trie descent), so \"all matches\" has nothing to return more \
                         than \"best match\" already would"
                            .to_string(),
                    );
                }
                file.map()
                    .and_then(|map| crate::lookup::mmdb::MmdbTable::from_map(&file.shown(), map))
                    .map(crate::lookup::Table::Mmdb)
            }
        };
        let loaded = match loaded {
            Ok(loaded) => loaded,
            Err(e) => return fail(format!("lookup: {e}")),
        };

        // The loader admits only these, but a `PipelineConfig` is built by hand too, and the executor's
        // conversion has no arm for anything else.
        for o in outputs.iter() {
            let scalar = matches!(
                o.ty,
                DataType::Str | DataType::I64 | DataType::F64 | DataType::Bool | DataType::DateTime | DataType::Variant
            );
            if !scalar || (o.time_source.is_some() != (o.ty == DataType::DateTime)) {
                return fail(format!(
                    "lookup output `{}` is {}, but an output is one value: str, i64, f64, bool, datetime or variant",
                    o.field, o.ty
                ));
            }
        }

        // Every text an output can take that is known before a record is read is checked here: its default, and a row
        // table's cells. An MMDB record's shape and values are known only at run time.
        for o in outputs.iter() {
            let misfits = |text: &str| !crate::lookup::fits(text, &o.ty, o.time_source.as_ref());
            if let Some(default) = o.default.as_ref().filter(|default| misfits(default)) {
                return fail(format!(
                    "lookup output `{}` has the default {default:?}, which cannot be parsed as {}",
                    o.field, o.ty
                ));
            }
            let crate::lookup::Table::Row(t) = &loaded else {
                continue;
            };
            let Some(col) = t.column(&o.source) else {
                return fail(format!(
                    "lookup output `{}` reads column `{}`, which is not one of \
                         this table's columns",
                    o.field, o.source
                ));
            };
            if o.ty == DataType::Str || t.all_fit(col, &o.ty) {
                continue;
            }
            if let Some((n, cell)) = t.cells(col).enumerate().find(|(_, cell)| misfits(cell)) {
                return fail(format!(
                    "lookup output `{}` is {}, but column `{}` of this table holds {cell:?} at row {}",
                    o.field,
                    o.ty,
                    o.source,
                    n + 1
                ));
            }
        }

        let mut object = Object::default();
        let defaults = outputs.iter().map(|o| o.default.clone()).collect();
        let outputs = outputs
            .into_iter()
            .map(
                |LookupOutput {
                     source,
                     field,
                     ty,
                     time_source,
                     ..
                 }| {
                    let held = match args.multiplicity {
                        Multiplicity::All => DataType::Array(Box::new(ty.clone())),
                        _ => ty.clone(),
                    };
                    let slot = syms.temp(held, Origin::Function(calls.here.id));
                    object.put(&field, Node::Leaf(slot));
                    Output {
                        name: source,
                        slot,
                        ty,
                        time_source,
                        unclaimed: false,
                    }
                },
            )
            .collect();
        let call = Call::Lookup(crate::lookup::Lookup {
            table: Arc::new(loaded),
            multiplicity: args.multiplicity,
            defaults,
        });
        Ok(Run { call, outputs, object })
    }
}

/// The fields a parse writes, each with its type. A key takes the type `ty` declares for it, else the type one of
/// `step`'s schemas gives it, else the parse's own. `keys` are the keys the parse can find, where it finds only those.
/// Where the record names the keys instead, the one field is the whole object, whose name is `""`.
fn parse_fields(keys: Option<Vec<(String, Holds)>>, ty: &DataType, step: &ParserStep) -> Vec<DeclaredField> {
    let field = |name: String, ty: DataType| DeclaredField {
        time_source: auto_time(&ty),
        name,
        ty,
    };
    let whole = vec![field(String::new(), ty.clone())];
    let Some(keys) = keys else {
        return whole;
    };
    // An object type may name fields the parse does not find, which are null; a closed one takes no other key.
    let mut declared = lower_objects(&whole).0;
    let open = matches!(ty, DataType::Struct(_, true));
    let mut found = Vec::with_capacity(keys.len());
    for (name, holds) in keys {
        match declared.iter().position(|d| d.name == name) {
            Some(at) => found.push(declared.remove(at)),
            None if open => {
                let Holds { ty, time_source } = holds.under(step.schemas, &tree::join(&step.into, &name));
                found.push(DeclaredField { name, ty, time_source });
            }
            None => {}
        }
    }
    found.append(&mut declared);
    found
}

/// The types that `schemas` give the keys under `target`, for a parse to read them as. A key has one where the schemas
/// agree on a type a parse reads text as (`schema::read_as`).
fn schema_keys(
    schemas: &[std::sync::Arc<crate::schema::Schema>],
    target: &str,
) -> Option<crate::format::spread::SchemaKeys> {
    let fields = schemas.iter().flat_map(|s| &s.fields);
    let paths: BTreeSet<&str> = fields.map(|f| f.path.as_str()).collect();
    crate::format::spread::SchemaKeys::new(paths.into_iter().filter_map(|path| {
        let key = match target {
            "" | tree::ROOT => path,
            t => path.strip_prefix(t)?.strip_prefix('.')?,
        };
        Some((key.to_string(), crate::schema::read_as(schemas, path)?))
    }))
}

/// The type the object type `ty` gives the name `path` under it.
fn type_under<'t>(ty: &'t DataType, path: &str) -> Option<&'t DataType> {
    tree::segments(path).try_fold(ty, |ty, key| match ty {
        DataType::Struct(fields, _) => fields.iter().find(|(k, _)| *k == key).map(|(_, ty)| ty),
        _ => None,
    })
}

/// Replaces each object type in `declared` by its leaves, since a slot never has an object. Also gives the objects,
/// parents before children, each with whether it is closed.
fn lower_objects(declared: &[DeclaredField]) -> (Vec<DeclaredField>, Vec<(String, bool)>) {
    /// Adds the leaves of `d` to `leaves` and the objects in it to `objects`.
    fn lower(d: DeclaredField, leaves: &mut Vec<DeclaredField>, objects: &mut Vec<(String, bool)>) {
        let DataType::Struct(fields, open) = &d.ty else {
            leaves.push(d);
            return;
        };
        objects.push((d.name.clone(), !open));
        for (key, ty) in fields {
            let leaf = DeclaredField {
                name: tree::child(&d.name, key),
                ty: ty.clone(),
                time_source: auto_time(ty),
            };
            lower(leaf, leaves, objects);
        }
    }
    let (mut leaves, mut objects) = (Vec::new(), Vec::new());
    for d in declared {
        lower(d.clone(), &mut leaves, &mut objects);
    }
    (leaves, objects)
}

/// The candidate names an error offers, bounded: a wide CSV has dozens of headers and the whole list buries the one
/// word the reader came for.
fn name_hint<'a>(names: impl Iterator<Item = &'a str>) -> String {
    const SHOWN: usize = 8;
    let all: Vec<&str> = names.collect();
    match all.len().checked_sub(SHOWN) {
        Some(rest) if rest > 0 => format!("{}, and {rest} more", all[..SHOWN].join(", ")),
        _ => all.join(", "),
    }
}

const FORMATS: &str = "`formats` maps each `datetime` field to its format, a string. An object field takes an object \
                       of formats by key, and an array field takes an array of one value, the formats of its element";

/// A `formats` value: a format, an object of them by key, or a one-element array of what each element takes.
fn time_source(e: &Expr) -> Result<TimeSource, String> {
    match &e.kind {
        ExprKind::Literal(Value::Str(f)) => Ok(TimeSource::Format(f.clone())),
        ExprKind::Object(entries) => entries
            .iter()
            .map(|(k, v)| Ok((k.clone().ok_or_else(|| FORMATS.to_string())?, time_source(v)?)))
            .collect::<Result<_, String>>()
            .map(TimeSource::Fields),
        ExprKind::Array(elements) if elements.len() == 1 => Ok(TimeSource::Each(Box::new(time_source(&elements[0])?))),
        _ => Err(FORMATS.to_string()),
    }
}

/// The keys a parse finds, where its configuration fixes them, each with what it holds: a CSV's headers, text; a grok
/// pattern's captures, what their patterns hold (`Matcher::holds`). `None` where the record names them.
pub(crate) fn matcher_keys(kind: &ParserKind, matcher: &Option<Arc<Matcher>>) -> Option<Vec<(String, Holds)>> {
    match kind {
        ParserKind::Csv(c) => Some(
            c.headers
                .iter()
                .flatten()
                .map(|h| (tree::name_of(h, c.split_dots).into_owned(), Holds::text()))
                .collect(),
        ),
        ParserKind::Grok(c) => matcher.as_ref().map(|m| {
            m.capture_names()
                .into_iter()
                .map(|n| (tree::name_of(n, c.split_dots).into_owned(), m.holds(n)))
                .collect()
        }),
        ParserKind::Json { .. } | ParserKind::KeyValue(_) | ParserKind::Cef { .. } | ParserKind::Xml { .. } => None,
    }
}

/// The options literal `e`, each key one of `known`, by key.
fn options<'e>(name: &str, e: Option<&'e Expr>, known: &[&str]) -> Result<HashMap<&'e str, &'e Expr>, String> {
    let Some(e) = e else {
        return Ok(HashMap::new());
    };
    let ExprKind::Object(entries) = &e.kind else {
        return Err(format!(
            "`{name}`'s options are an object literal, `{{{}}}`",
            known.join(", ")
        ));
    };
    entries
        .iter()
        .map(|(k, v)| match k {
            Some(k) if known.contains(&k.as_str()) => Ok((k.as_str(), v)),
            _ => Err(format!(
                "`{name}` takes the options {}",
                known.iter().map(|k| format!("`{k}`")).collect::<Vec<_>>().join(", ")
            )),
        })
        .collect()
}

/// `csv()`'s headers: each a column's name, or `null` for a column that makes no field.
const HEADERS: &str = "`csv`'s headers are an array of names, `null` for a column that makes no field";

/// The array of string literals `e`.
fn strings(name: &str, what: &str, e: &Expr) -> Result<Vec<String>, String> {
    let ExprKind::Array(items) = &e.kind else {
        return Err(format!("`{name}`'s {what} are an array of strings"));
    };
    items
        .iter()
        .map(|i| match &i.kind {
            ExprKind::Literal(Value::Str(s)) => Ok(s.clone()),
            _ => Err(format!("`{name}`'s {what} are an array of strings")),
        })
        .collect()
}

//! Pipeline configuration: the compiler's input, entirely pre-resolution.
//!
//! `Step` nests, so a pipeline is a straight line with conditionals, never a graph with merge points; that is what lets
//! conditionals compile to predication.

use crate::core::column::DataType;
use crate::core::error::{Category, ExceptionKind};
use crate::core::id::{ById, DestId, FunctionId};
use crate::expr::ast::Span;
use crate::plan::parse_call::split_dots_default;

#[derive(Clone, Debug)]
pub struct PipelineConfig {
    pub id: usize,
    pub name: String,
    pub body: Vec<Step>,
    /// Each step's own string id, indexed by the `FunctionId` `config_file::load` assigned it -- stable across a
    /// `call` step's inlining, where the position a `FunctionId` counts is not. Every step left once calls are inlined
    /// takes a `FunctionId` and an entry here, an `if` included.
    pub step_ids: ById<FunctionId, String>,
    /// The bundle's lookup tables, by id, for a `lookup` in code to name. `Err` says why a table's source does not
    /// resolve; a lookup naming it reports that.
    pub lookup_tables: std::collections::HashMap<String, Result<LookupTable, String>>,
    /// The bundle's grok patterns, for any grok in the pipeline to name.
    pub grok_patterns: GrokPatterns,
    /// The schemas the pipeline produces. They give a field a parse finds its type, where nothing else types it.
    pub produces: Vec<std::sync::Arc<crate::schema::Schema>>,
}

impl PipelineConfig {
    /// The `FunctionId` of the step the file names `id`: what `step_ids` holds at it.
    pub(crate) fn function_id(&self, id: &str) -> Option<FunctionId> {
        self.step_ids.entries().find(|(_, s)| *s == id).map(|(f, _)| f)
    }
}

/// A bundle's named grok patterns, by name: what any grok in the group's pipelines can name, between its own
/// `GrokConfig::custom_patterns` and the built-ins. `config_file::load` checked that each expands on its own and
/// that none takes a built-in's name.
pub(crate) type GrokPatterns = std::collections::BTreeMap<String, String>;

/// The field a tagged or delivered row carries its exceptions in, unless the group or the route names another.
pub const DEFAULT_TAG_FIELD: &str = "smeltr.exception";

/// The answer to every exception kind -- design doc, Exception taxonomy. A row takes the strongest of its kinds'
/// answers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OnException {
    /// The answer to each kind, by `ExceptionKind::index`.
    pub answers: [Answer; ExceptionKind::KINDS.len()],
    /// The field a tagged or delivered row carries its exceptions in (`output::tag_type`), after the last step. Absent
    /// on every other row. A dotted name nests. Named by the group or the route, because the consumer is someone else's
    /// schema.
    pub tag_field: String,
}

impl OnException {
    /// One answer to every kind.
    pub fn every(answer: Answer) -> Self {
        OnException {
            answers: std::array::from_fn(|_| answer.clone()),
            tag_field: DEFAULT_TAG_FIELD.to_string(),
        }
    }

    pub fn answer(&self, kind: &ExceptionKind) -> &Answer {
        &self.answers[kind.index()]
    }
}

impl Default for OnException {
    /// An encoding exception kept its value, so its row goes on as it is. A delivery exception blocks: losing data
    /// should be something an operator chose. Every other is tagged.
    fn default() -> Self {
        OnException {
            answers: ExceptionKind::KINDS.map(|(_, category)| match category {
                Category::Encoding => Answer::Ignore,
                Category::Delivery => Answer::Block,
                _ => Answer::Tag,
            }),
            tag_field: DEFAULT_TAG_FIELD.to_string(),
        }
    }
}

/// What an exception makes of its row, weakest first: a row with several exceptions takes the strongest answer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Answer {
    /// The row goes on as it is.
    Ignore,
    /// The row goes on with its tag field set, and the delivery rules place it like any other row.
    Tag,
    /// The row is counted and let go.
    Drop,
    /// The row goes to each destination instead of where it was going, with its tag field set, in that destination's own
    /// form. The commit waits for each.
    Deliver(Vec<DestId>),
    /// The source stops until the config changes. The same rows fail the same way on every retry.
    Block,
}

impl Answer {
    /// Where this answer stands among the others: a row takes the strongest.
    fn strength(&self) -> u8 {
        match self {
            Answer::Ignore => 0,
            Answer::Tag => 1,
            Answer::Drop => 2,
            Answer::Deliver(_) => 3,
            Answer::Block => 4,
        }
    }

    /// `self` and `other` as one row's answer: the stronger of the two, and every target of both where both deliver.
    pub(crate) fn join(&mut self, other: &Answer) {
        if other.strength() > self.strength() {
            *self = other.clone();
        } else if let (Answer::Deliver(mine), Answer::Deliver(theirs)) = (self, other) {
            for t in theirs {
                if !mine.contains(t) {
                    mine.push(*t);
                }
            }
        }
    }

    /// Where this answer sends a row: none unless it delivers.
    pub(crate) fn targets(&self) -> &[DestId] {
        match self {
            Answer::Deliver(to) => to,
            _ => &[],
        }
    }

    /// The answer's name, as a config spells it.
    pub(crate) fn label(&self) -> &'static str {
        match self {
            Answer::Ignore => "ignore",
            Answer::Tag => "tag",
            Answer::Drop => "drop",
            Answer::Deliver(_) => "deliver",
            Answer::Block => "block",
        }
    }
}

/// What a destination writes of each row, as its `format` names it, finished as the destination's stream holds it:
/// transform writes it, and the destination only frames it.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Payload {
    /// One `bytes` field of the source record as it was read, byte for byte, once per source record: by default
    /// `__source.bytes`, the payload as the source read it.
    Bytes { field: std::sync::Arc<str>, wrap: Wrap },
    /// The record as far as it got: the pipeline's output, or, where no pipeline ran, the record as decoded (`_raw` for
    /// a text source); a record too big to decode within the memory budget is not decoded, so this form refuses it.
    Record,
    /// One field's text.
    Text { field: std::sync::Arc<str>, wrap: Wrap },
    /// The record as an OTLP export of `signal` carries it, encoded from its fields.
    Otlp { signal: crate::plan::fields::Signal },
    /// The record as remote_write's series, encoded from its fields.
    RemoteWrite,
    /// The record in Avro's binary encoding, with its route's record type as the schema (`io::avro::row`).
    Avro { other_keys: OtherKeys },
    /// The record as one line of CSV, a cell for each leaf of its route's record (`io::csv`).
    Csv { other_keys: OtherKeys },
    /// The record as a Splunk HEC event (`io::splunk::event`), filed by these where it names none of its own. The
    /// destination adds the index, which the row's placement names.
    Hec { defaults: std::sync::Arc<HecDefaults> },
}

/// How a destination's stream holds one text or bytes payload.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub enum Wrap {
    /// As it is.
    #[default]
    AsIs,
    /// On one line: a line break is escaped or refuses the row, as `Newlines` says (`io::lines::one_line`).
    Line(crate::io::settings::Newlines),
    /// As a JSON string, its text read as UTF-8 with any invalid sequence replaced.
    JsonString,
    /// As base64, in a JSON string.
    Base64String,
    /// As base64 on a line of its own.
    Base64Line,
    /// As a Splunk HEC event's text, filed by these.
    Hec(std::sync::Arc<HecDefaults>),
}

/// What files a HEC event that names nothing of its own.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct HecDefaults {
    pub sourcetype: Option<String>,
    pub source: Option<String>,
    pub host: Option<String>,
}

/// What a format that writes the route's record type writes of an object's other keys: the keys an open struct holds
/// that none of its fields declares.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum OtherKeys {
    /// All of them as one JSON object, in a column of this name beside the struct's fields.
    Column(std::sync::Arc<str>),
    /// None of them.
    Drop,
    /// Each in a variant column of its own, named by its key, added the first time the key arrives; a destination
    /// with no variant type writes it as a string (`io::other_keys`).
    Each,
}

impl OtherKeys {
    /// The column's name where none is set.
    pub const COLUMN: &str = "rest";
}

impl Default for OtherKeys {
    fn default() -> Self {
        OtherKeys::Column(OtherKeys::COLUMN.into())
    }
}

impl Payload {
    /// Each source record's payload as the source read it: `Bytes` of `__source.bytes`.
    pub fn source_bytes() -> Payload {
        Payload::bytes(crate::plan::fields::SOURCE_BYTES)
    }

    /// `field`'s text, as it is.
    pub fn text(field: &str) -> Payload {
        Payload::Text {
            field: field.into(),
            wrap: Wrap::AsIs,
        }
    }

    /// `field`'s bytes, as they are.
    pub fn bytes(field: &str) -> Payload {
        Payload::Bytes {
            field: field.into(),
            wrap: Wrap::AsIs,
        }
    }

    /// This payload held as `wrap` says, where it is text or bytes; any other is written whole by its format.
    pub fn wrapped(self, wrap: Wrap) -> Payload {
        match self {
            Payload::Text { field, .. } => Payload::Text { field, wrap },
            Payload::Bytes { field, .. } => Payload::Bytes { field, wrap },
            other => other,
        }
    }
}

impl Default for Payload {
    fn default() -> Self {
        Payload::source_bytes()
    }
}

#[derive(Clone, Debug)]
pub enum Step {
    Function(FunctionConfig),
    /// A guarded region; nested guards compose into one `And`. `id` is the `if`'s own step: its condition, and
    /// the guard built from it, are that step's.
    If {
        id: FunctionId,
        cond: String,
        then: Vec<Step>,
        else_: Vec<Step>,
    },
}

#[derive(Clone, Debug)]
pub struct FunctionConfig {
    pub(crate) id: FunctionId,
    /// The same mechanism as an enclosing `If`, shown by the GUI as a field on the function row.
    pub filter: Option<String>,
    pub disabled: bool,
    pub kind: FunctionKind,
}

impl FunctionConfig {
    pub fn new(id: FunctionId, kind: FunctionKind) -> FunctionConfig {
        FunctionConfig {
            id,
            filter: None,
            disabled: false,
            kind,
        }
    }

    pub fn with_filter(mut self, f: &str) -> Self {
        self.filter = Some(f.to_string());
        self
    }
}

#[derive(Clone, Debug)]
pub enum FunctionKind {
    /// Emits nothing.
    Comment {
        text: String,
    },

    /// `target = expr`, in order. Clobber-always: a reassignment binds a fresh slot.
    Eval {
        assignments: Vec<(String, String)>,
    },

    /// A statement block (design doc, Language), compiled to the same instructions `Eval` emits. `let` binds a
    /// block-scoped local, never
    /// a field; a bare assignment writes whatever the name resolves to.
    Code {
        body: String,
    },

    /// `live' = live && !(cond && guard)`. A blank `cond` never drops.
    Drop {
        cond: String,
    },

    /// Compile-time rebinding; emits no instruction.
    Rename {
        pairs: Vec<(String, String)>,
    },

    /// Each of `fields` leaves the record; under a filter it is null on the rows selected. Compile-time, as Rename.
    Remove {
        fields: Vec<String>,
    },

    /// Structured parse of a field. Its slots are exactly `declared`, each pinned to its type; a dynamic parser
    /// (`ParserKind::is_dynamic`) lays every other key into the unclaimed fields as it arrived.
    Parser {
        input: String,
        /// The object the parse writes into, its `declared` names under it; `$`, the record.
        into: String,
        kind: ParserKind,
        declared: Vec<DeclaredField>,
    },

    Lookup(LookupStep),

    /// Fan out one row per element of `field`, rebinding `field` to the element type. A null or empty array, or a
    /// dropped row, contributes no rows.
    ///
    /// `keep_parent_fields: false` (the default) releases every other user-visible field, `_raw` and the unclaimed
    /// fields included: keeping an O(N)-byte record on each of its N output rows is quadratic. `__`-prefixed control fields
    /// and the step's locals are always kept.
    Unroll {
        field: String,
        keep_parent_fields: bool,
    },
}

/// One field of a `Parser`'s `declared` list.
#[derive(Clone, Debug, PartialEq)]
pub struct DeclaredField {
    pub name: String,
    pub ty: DataType,
    /// `Some` for a declared `datetime`, or an object or array with one inside: how their text reads.
    pub time_source: Option<TimeSource>,
}

/// How the text of a declared `datetime` is read, and of each `datetime` inside a declared object or array: a
/// tree of the type's shape, so each field and element takes its own branch (`format::typed::TypedBuilder`). A
/// datetime with no branch is read automatically.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum TimeSource {
    /// `parseTime` with no format: a run of digits is an epoch, its unit by magnitude; anything else is tried
    /// against the common text shapes (`ops::timeparse`).
    Auto,
    /// `parseTime` with this format. Checked against `timeparse::FORMAT_SPECIFIERS` when the bundle loads.
    Format(String),
    /// An object's fields that hold a datetime, each with its own time source.
    Fields(Vec<(String, TimeSource)>),
    /// Each element of an array.
    Each(Box<TimeSource>),
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum ParserKind {
    Json {
        /// Whether a key is split at its dots into a path, rather than read as one key.
        split_dots: bool,
    },
    Csv(CsvConfig),
    KeyValue(KvConfig),
    /// ArcSight's Common Event Format.
    Cef {
        split_dots: bool,
    },
    Xml {
        split_dots: bool,
    },
    Grok(GrokConfig),
}

impl ParserKind {
    /// Whether this parser finds keys nobody declared, which it lays into the unclaimed fields.
    ///
    /// Only JSON, key-value, CEF and XML take a field's name from the record. Grok reads its names off the pattern and
    /// CSV off its column table, so both produce exactly `declared`. Each name a step after a dynamic parser
    /// writes claims the record's key of that name (the parse's `dropped`).
    pub(crate) fn is_dynamic(&self) -> bool {
        match self {
            ParserKind::Json { .. } | ParserKind::KeyValue(_) | ParserKind::Cef { .. } | ParserKind::Xml { .. } => true,
            ParserKind::Csv(_) | ParserKind::Grok(_) => false,
        }
    }

    /// Whether a key this parser reads is split at its dots into a path, rather than read as one key.
    pub(crate) fn split_dots(&self) -> bool {
        match self {
            ParserKind::Json { split_dots }
            | ParserKind::Cef { split_dots }
            | ParserKind::Xml { split_dots }
            | ParserKind::Csv(CsvConfig { split_dots, .. })
            | ParserKind::KeyValue(KvConfig { split_dots, .. })
            | ParserKind::Grok(GrokConfig { split_dots, .. }) => *split_dots,
        }
    }
}

/// One `_raw` is one CSV record, and a record carries no header row of its own, so `headers` is the only thing that
/// names a column: entry `i` names column `i`, and a column past the end has no name and is dropped.
///
/// A column that holds its place and makes no field is `None`: `null` in `csv()`'s headers, `config_file`'s `"skip"`.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct CsvConfig {
    pub delimiter: u8,
    pub headers: Vec<Option<String>>,
    pub split_dots: bool,
    pub quote: u8,
    /// The byte that escapes a quote or itself inside a quoted field; `None` where a quote is doubled.
    pub escape: Option<u8>,
    /// A run of delimiters is one.
    pub squeeze: bool,
    /// Spaces around each unquoted field are dropped.
    pub trim: bool,
    /// The parse also rebuilds its input as the record it read, each skipped column left empty (`csvRebuild`).
    pub rebuild: bool,
}

impl Default for CsvConfig {
    /// Spelled out rather than derived: a derived `u8` delimiter is `0`, which splits nothing, so
    /// `CsvConfig { headers, ..Default::default() }` would read a comma-separated record as one field.
    fn default() -> Self {
        CsvConfig {
            delimiter: b',',
            headers: Vec::new(),
            split_dots: split_dots_default("csv"),
            quote: b'"',
            escape: None,
            squeeze: false,
            trim: false,
            rebuild: false,
        }
    }
}

/// `key1=value1 key2=value2` by default; a `quote`d value may contain `pair_sep`.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct KvConfig {
    pub pair_sep: u8,
    pub kv_sep: u8,
    pub quote: Option<u8>,
    /// A backslash escapes any character in any value, quoted or not.
    pub escapes: bool,
    /// An unquoted value runs to the `pair_sep` before the next key, not to the first `pair_sep`.
    pub next_key: bool,
    pub split_dots: bool,
    /// Keys the parse reads past: none makes a field, declared or unclaimed.
    pub skip: Vec<String>,
    /// The parse also rebuilds its input as the record it read, each skipped pair left out (`kvRebuild`).
    pub rebuild: bool,
}

impl Default for KvConfig {
    fn default() -> Self {
        KvConfig {
            pair_sep: b' ',
            kv_sep: b'=',
            quote: Some(b'"'),
            escapes: false,
            next_key: true,
            split_dots: split_dots_default("kv"),
            skip: Vec::new(),
            rebuild: false,
        }
    }
}

/// Grok's schema is read off the pattern text, so it is not dynamic: the owning `Parser`'s `declared` must list every
/// field a pattern captures. `patterns` are tried in order, first match wins; a pattern the `regex` crate cannot
/// compile is a compile error.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct GrokConfig {
    pub patterns: Vec<String>,
    /// Extra named patterns, shadowing `format::grok_pattern::BUILTINS`. None takes a name the bundle's
    /// `GrokPatterns` has.
    pub custom_patterns: Vec<(String, String)>,
    pub split_dots: bool,
}

/// Where a lookup file a config names actually is.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum LookupAt {
    /// A file on disk -- the config's text against the directory that declared it. What a worker's checkout gives.
    Path(std::path::PathBuf),
    /// A blob in a commit: the repository holding it, the commit, and the path within that commit. What a reader
    /// with no checkout gives.
    InCommit {
        repo: std::path::PathBuf,
        commit: String,
        path: String,
    },
}

/// A file a config names, and where it actually is.
///
/// `text` is what the config wrote and what a save writes back; `at` is where those bytes are. The two are separate
/// because a lookup file travels in the repository with the config naming it, so the same text is a different
/// absolute path on the leader and on every worker -- and, where nothing is checked out, no path at all.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct LookupFile {
    pub text: String,
    pub at: LookupAt,
}

impl LookupFile {
    /// What to call the file when something about it has to be said.
    pub(crate) fn shown(&self) -> String {
        match &self.at {
            LookupAt::Path(path) => path.display().to_string(),
            LookupAt::InCommit { .. } => self.text.clone(),
        }
    }

    /// The file, mapped where it is. A lookup file is a whole document loaded once, at compile time, so this is that
    /// one load, and every plan on this host that names the same stored file shares its pages. A file on disk is its
    /// author's to change, so it is copied rather than mapped.
    pub fn map(&self) -> Result<memmap2::Mmap, crate::lookup::LookupError> {
        self.map_stored().map(|(map, _)| map)
    }

    /// `map`, and where the lookup store keeps the file, when it does.
    pub(crate) fn map_stored(&self) -> Result<(memmap2::Mmap, Option<std::path::PathBuf>), crate::lookup::LookupError> {
        let named = self.shown();
        let path = match &self.at {
            LookupAt::Path(path) => {
                return crate::lookup::store::copy(path)
                    .map(|copy| (copy, None))
                    .map_err(|e| crate::lookup::LookupError(format!("couldn't read lookup file `{named}`: {e}")));
            }
            LookupAt::InCommit { repo, commit, path } => {
                let pointer = commit_pointer(repo, commit, path, &named)?;
                let stored = crate::lookup::store::path_of(repo, &pointer.oid);
                if !stored.exists() {
                    return Err(crate::lookup::LookupError(format!(
                        "lookup file `{named}` (sha256 {}) is not in this host's lookup store",
                        pointer.oid
                    )));
                }
                stored
            }
        };
        crate::lookup::store::map(&path)
            .map(|map| (map, Some(path)))
            .map_err(|e| crate::lookup::LookupError(format!("couldn't read lookup file `{named}`: {e}")))
    }

    /// The pointer a commit holds for this file, or `None` for a file on disk, which is its own bytes.
    pub fn pointer(&self) -> Result<Option<crate::lookup::store::Pointer>, crate::lookup::LookupError> {
        match &self.at {
            LookupAt::Path(_) => Ok(None),
            LookupAt::InCommit { repo, commit, path } => commit_pointer(repo, commit, path, &self.shown()).map(Some),
        }
    }
}

fn commit_pointer(
    repo: &std::path::Path,
    commit: &str,
    path: &str,
    named: &str,
) -> Result<crate::lookup::store::Pointer, crate::lookup::LookupError> {
    crate::lookup::store::pointer_at(repo, commit, path, named)?
        .ok_or_else(|| crate::lookup::LookupError(format!("lookup file `{named}` is not in commit {commit}")))
}

/// A lookup step: join `input` against the bundle's table `table`, writing each of `outputs`, a column or an MMDB
/// path, at its own path under `into`, at the type the table gives it. A miss writes null, never an exception.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct LookupStep {
    pub input: String,
    /// The object the outputs go under; `$`, the record.
    pub into: String,
    pub table: String,
    pub match_kind: MatchKind,
    pub multiplicity: Multiplicity,
    /// The table column holding the key. Unused for `Mmdb`.
    pub key_column: String,
    pub outputs: Vec<String>,
}

/// A bundle's lookup table: where its rows come from, and the type of each column or MMDB path it names. A column or
/// path not named here is a `variant`.
#[derive(Clone, PartialEq, Debug)]
pub struct LookupTable {
    pub source: LookupSource,
    pub fields: Vec<DeclaredField>,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum LookupSource {
    /// A header-named file, loaded once at compile time.
    Csv { file: LookupFile, delimiter: u8 },
    /// A table authored in the config. `rows[i].len() == headers.len()`.
    Inline {
        headers: Vec<String>,
        rows: Vec<Vec<String>>,
    },
    /// A MaxMind DB file, keyed by its own IP trie: `MatchKind` must be `Cidr`, and `Multiplicity::All` is rejected.
    Mmdb { file: LookupFile },
}

#[derive(Copy, Clone, PartialEq, Eq, Debug)]
pub enum MatchKind {
    /// The key column equals the input's stringified value.
    Exact,
    /// The key column holds a CIDR block; a malformed one is a compile error, an input that is not an IP is a miss.
    Cidr,
    /// The key column holds a regex, compiled at load.
    Regex,
}

/// How many rows a match returns. `Best`/`First` give `Str` outputs; `All` gives `Array(Str)`. `Best` is the longest
/// prefix for `Cidr` and the longest pattern text for `Regex`; `First` is table order; the two coincide for `Exact`.
#[derive(Copy, Clone, PartialEq, Eq, Debug, Default)]
pub enum Multiplicity {
    #[default]
    Best,
    First,
    All,
}

/// One table column (or MMDB dot-path) mapped to an output field, with its own miss default. `None` writes null.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct LookupOutput {
    pub source: String,
    pub field: String,
    pub default: Option<String>,
    /// The field's type: a scalar, `Str` unless declared. A row table's cells and the default are checked against
    /// it before a worker runs; an MMDB value that does not fit is null on its row with a `CoercionRefused`.
    pub ty: DataType,
    /// `Some` only for a declared `datetime`: how the convert pass after the lookup reads the text the match wrote.
    pub time_source: Option<TimeSource>,
}

/// The texts the user typed in a pipeline's steps, end to end. A span in a compiled pipeline is a place in it.
#[derive(Clone, Debug, Default)]
pub struct Source {
    text: String,
    typed: Vec<Typed>,
}

/// One text in a [`Source`]: a setting of a step, or one entry of the list the setting has.
#[derive(Clone, Debug)]
pub(crate) struct Typed {
    pub(crate) span: Span,
    /// The setting, by its name in the file.
    pub(crate) field: &'static str,
    /// The entry's position in the setting's list.
    pub(crate) index: Option<u32>,
}

impl Source {
    /// Adds `text` and gives its place.
    pub(crate) fn add(&mut self, text: &str, field: &'static str, index: Option<usize>) -> Span {
        // No text starts at 0, so an empty one has a place of its own too, and no text's place is `Span::default()`.
        self.text.push('\n');
        let start = self.text.len();
        self.text.push_str(text);
        let span = Span::new(start, self.text.len());
        // A step has far fewer entries than a `u32` counts.
        let index = index.map(|index| index as u32);
        self.typed.push(Typed { span, field, index });
        span
    }

    /// The source up to the end of `span`, which is where a parser of the text at `span` stops.
    pub(crate) fn to_end(&self, span: Span) -> &str {
        &self.text[..span.end as usize]
    }

    /// The text that `span` is in. `None` where it covers more than one.
    pub(crate) fn typed(&self, span: Span) -> Option<&Typed> {
        let after = self.typed.partition_point(|t| t.span.start <= span.start);
        self.typed[..after].last().filter(|t| span.end <= t.span.end)
    }
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct CompileError {
    pub function: Option<FunctionId>,
    /// Which pipeline this came from. `FunctionId`s are local to one pipeline (`load::to_pipeline` restarts the
    /// count at every pipeline), so once more than one pipeline is compiled together a bare `function` is
    /// ambiguous without this.
    pub(crate) pipeline: Option<usize>,
    /// An eval step's assignment this error happened while compiling, by its position in the step's own
    /// assignment list. `None` for every other kind of error, including one raised elsewhere in an eval step (its
    /// filter, say) -- there is no assignment to place it at. The editor uses this to put the message on the one
    /// row it is about, rather than only on the step as a whole.
    ///
    /// By position, not by the assignment's own target field: `Eval` clobbers-always (a reassignment binds a
    /// fresh slot), so two assignments can share one target, and a name would then place every error naming it
    /// on all of them rather than the one that actually raised it.
    pub(crate) assignment_index: Option<u32>,
    /// The route this came from, by its position in the topology's routes.
    pub route: Option<usize>,
    /// The route's delivery rule whose `when` this came from, by its position in the route's own list. `None` on a
    /// route's error means its own condition.
    pub rule: Option<u32>,
    /// The destination this is about, for an error about no route or step.
    pub(crate) destination: Option<DestId>,
    /// The setting at fault: a step's text, by its name in the file (`filter`, `condition`, `body` or `expr`), or a
    /// destination's setting. `None` for a route's error, whose `rule` says which text, and for an error about no one
    /// setting.
    pub(crate) field: Option<&'static str>,
    /// The part of that text at fault, so an editor can underline it. `None` where the compiler cannot place it.
    pub(crate) span: Option<Span>,
    pub message: String,
}

impl CompileError {
    pub(crate) fn new(function: Option<FunctionId>, message: impl Into<String>) -> CompileError {
        CompileError {
            function,
            pipeline: None,
            assignment_index: None,
            route: None,
            rule: None,
            destination: None,
            field: None,
            span: None,
            message: crate::expr::inline::user_names(&message.into()).into_owned(),
        }
    }

    /// In step or function `id`.
    pub(crate) fn of(mut self, id: FunctionId) -> Self {
        self.function = Some(id);
        self
    }

    pub(crate) fn in_pipeline(mut self, id: usize) -> Self {
        self.pipeline = Some(id);
        self
    }

    pub(crate) fn on_destination(mut self, id: DestId, field: Option<&'static str>) -> Self {
        (self.destination, self.field) = (Some(id), field);
        self
    }

    pub(crate) fn at(mut self, span: Option<Span>) -> Self {
        self.span = span;
        self
    }

    /// Turns the error's place in `source` into the setting that place is in, and the place within that setting.
    pub(crate) fn located(mut self, source: &Source) -> Self {
        if let Some(span) = self.span.take()
            && let Some(typed) = source.typed(span)
        {
            (self.field, self.assignment_index) = (Some(typed.field), typed.index);
            self.span = Some(span.from(typed.span.start));
        }
        self
    }
}

impl std::fmt::Display for CompileError {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match self.function {
            Some(id) => write!(f, "function {id}: {}", self.message),
            None => write!(f, "{}", self.message),
        }
    }
}

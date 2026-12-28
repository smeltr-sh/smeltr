//! The compiler's one pass, which binds each name to a slot and emits the instructions over those slots, and the
//! `Plan` type.
//!
//! Conditionals are predication, not control flow. A guard is a Bool column; an `Eval` of `x` under it compiles to `x'
//! = guard ? f(y) : x`, a `drop()` to a `Leave` of the rows where `c && guard` holds, and a `Parser`'s declared fields
//! the same way an `Eval` assignment's are -- parsed unconditionally into fresh slots, then blended into each name's
//! prior value.
//! `Unroll` is a compile error inside a conditional: it changes how many rows there are, and a row the guard does not
//! take has no element.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use crate::core::batch::SLOT_LIVE;
use crate::core::column::DataType;
use crate::core::error::ExceptionKind;
use crate::core::id::{ById, FunctionId, Id, PatternId, SlotId, Slots};
use crate::expr::ast::{Catch, Expr, ExprKind, Region, Site, Span, Stmt, Value};
use crate::expr::inline::{PRELUDE_FUNCTIONS, typed_null};
use crate::expr::ir::{Ir, IrKind, Layer, flatten};
use crate::expr::parse::parse_block_shaped;
use crate::format::grok_pattern::Holds;
use crate::ops::BinOp;
use crate::plan::binding::{self, Source};
use crate::plan::config::{
    CompileError, DeclaredField, FunctionKind, GrokPatterns, LookupOutput, LookupSource, LookupTable, MatchKind,
    Multiplicity, ParserKind, PipelineConfig, Step, TimeSource,
};
use crate::plan::fields::{COLUMN_DESCRIPTIONS, ColumnList, Placement, SourceMeta};
use crate::plan::lower;
use crate::plan::parse_call::{ParseCall, matcher_keys};
use crate::plan::resolve::{
    Origin, ResourceBuilder, Scope, SlotOrigin, SymbolTable, Unnamed, bind_element, binop_result, blend, coerce_ir,
    coercible, describe_expr, fits_with, holds_null, is_builtin, is_condition, lay_key, member_ir, object_key,
    path_under, refuse_variant, resolve, source_ir, split_struct, unclaimed_ir, undeclared_use, variant_use, widen_to,
};
use crate::plan::tree::{self, Node, Object, Place};

/// The setting of a step of `kind` that holds the code the author wrote, by its name in the file.
fn text_field(kind: &FunctionKind) -> Option<&'static str> {
    match kind {
        FunctionKind::Code { .. } => Some("body"),
        FunctionKind::Eval { .. } => Some("expr"),
        FunctionKind::Drop { .. } => Some("condition"),
        _ => None,
    }
}

/// The error for a declaration of `name`, a local.
fn local_declared(name: &str) -> String {
    format!("`{name}` is a local; its type is its value's")
}

/// Parse an expression's source, the error naming the step it belongs to.
pub fn parse(src: &str, fid: Option<FunctionId>) -> Result<Expr, CompileError> {
    crate::expr::parse::parse_expr(src)
        .map_err(|e| CompileError::new(fid, format!("parse error in `{src}`: {}", e.message)).at(Some(e.span)))
}

/// The places the runtime fills, in slot order: `core::batch`'s prefix, the record's entries, then the source's
/// `__source` fields.
pub(crate) fn ingest_fields(meta: &SourceMeta) -> Vec<(Place, DataType)> {
    let leaf = |(name, ty): (&str, DataType)| (Place::Leaf(name.to_string()), ty);
    let mut fields: Vec<(Place, DataType)> = prefix_names().map(leaf).collect();
    fields.extend(meta.record().iter().map(|(entry, ty)| (entry.place(), ty.clone())));
    fields.extend(meta.source_fields().iter().map(|(n, t)| leaf((n, t.clone()))));
    fields
}

/// `core::batch`'s prefix names, in slot order. The array length is `PREFIX_SLOTS`, so the prefix and its layout
/// cannot drift.
fn prefix_names() -> impl Iterator<Item = (&'static str, DataType)> {
    const NAMES: [&str; crate::core::batch::PREFIX_SLOTS] = ["<live>"];
    NAMES.into_iter().zip(crate::core::batch::prefix_layout())
}

#[derive(Clone, Debug)]
pub struct Instr {
    pub op: Op,
    pub out: SlotId,
    pub out_ty: DataType,
    /// The rows this instruction's result is for. A row barrier's row loop skips the rest; a vectorized kernel runs
    /// on every row and has its guard compiled into a blend, and what it notes on a masked row is retracted after
    /// it (`plan::exec::retract_masked`). Set on a row barrier and on an instruction lifted ahead of the guarded
    /// expression that reads it; only that expression reads it, so where the guard takes no row it is not computed.
    pub(crate) guard: Option<SlotId>,
    /// Filled by liveness: this slot is dead, so reuse its buffers.
    pub reuse: Option<SlotId>,
    /// Filled by liveness: no instruction reads this instruction's output, so a bare literal may stay a constant
    /// column here -- nothing between this slot and the serializer asks for its rows. Every accessor refuses an
    /// unexpanded constant, so this is what keeps one out of a reader that would be refused. It rests on the same
    /// reader set `reuse` rests on; a slot liveness did not see read is already a slot it would hand away.
    pub constant_ok: bool,
    pub function: FunctionId,
}

impl Instr {
    fn new(op: Op, out: SlotId, out_ty: DataType, guard: Option<SlotId>, function: FunctionId) -> Instr {
        Instr {
            op,
            out,
            out_ty,
            guard,
            reuse: None,
            constant_ok: false,
            function,
        }
    }

    /// Every slot this instruction reads from the batch it runs on, its guard included, a slot possibly more than
    /// once. A loop's body runs on the loop's wave, so what it reads counts here, less the slots the loop fills itself.
    fn reads(&self, f: &mut impl FnMut(SlotId)) {
        self.guard.iter().copied().for_each(&mut *f);
        match &self.op {
            Op::Eval { ir } => walk_slots(ir, f),
            Op::Call { input, guard, call, .. } => {
                f(*input);
                guard.iter().copied().for_each(&mut *f);
                if let Call::Parse { objects, .. } = call {
                    objects.iter().filter_map(|o| o.under).for_each(&mut *f);
                }
            }
            Op::Loop(l) => {
                l.array.iter().for_each(|&(array, _)| f(array));
                l.accumulators.iter().filter_map(|(r, _)| *r).for_each(&mut *f);
                l.wave_reads().into_iter().for_each(f);
            }
            Op::Begin { mask, .. } => mask.iter().for_each(|m| walk_slots(m, f)),
            // The region's mask lives until its end: a row may leave it until then.
            Op::End { mask } => f(*mask),
            Op::Leave { rows, .. } => f(*rows),
            Op::ArrayFold(l) => {
                f(l.array);
                l.folds.iter().for_each(|fold| f(fold.seed));
                l.element_reads().into_iter().for_each(f);
            }
            // `clear` slots are released here, not read.
            Op::Unroll { array, .. } => f(*array),
            Op::Try(TryStep::Throw { caught, rows, .. }) => {
                f(*caught);
                rows.iter().copied().for_each(f);
            }
            Op::Try(_) => {}
        }
    }
}

impl Loop {
    /// What a trip's wave takes from the loop's batch besides the element and the accumulators.
    pub(crate) fn wave_reads(&self) -> Vec<SlotId> {
        let own = |s: SlotId| {
            self.array.is_some_and(|(_, element)| s == element) || self.accumulators.iter().any(|(r, _)| *r == Some(s))
        };
        reads_of(&self.body, own)
    }
}

/// Every slot `instrs` read, once each, less those `own` claims.
fn reads_of(instrs: &[Instr], own: impl Fn(SlotId) -> bool) -> Vec<SlotId> {
    let mut out = Vec::new();
    for instr in instrs {
        instr.reads(&mut |s| {
            if !own(s) && !out.contains(&s) {
                out.push(s)
            }
        });
    }
    out
}

/// One output of an `Op::Call`, with its slot.
#[derive(Clone, Debug)]
pub struct Output {
    /// What the call knows it by: a parse's key under its target, a lookup's column or record path.
    pub(crate) name: String,
    pub(crate) slot: SlotId,
    /// The declared type. A lookup under `Multiplicity::All` holds an array of it.
    pub(crate) ty: DataType,
    /// `Some` only for a declared `datetime`: how its text reads.
    pub(crate) time_source: Option<TimeSource>,
}

/// An object a dynamic parser lays the keys it does not declare into. Each key goes to the deepest object at its
/// name, and the rest of its name is its key there.
#[derive(Clone, Debug)]
pub struct ParseObject {
    /// The object's name, `""` for the record.
    pub(crate) name: String,
    /// Its unclaimed fields before the parse, which the keys it finds are laid over. `None` where the object has none,
    /// or the parse declares it new and so replaces it.
    pub(crate) under: Option<SlotId>,
    /// Where its unclaimed fields after the parse go.
    pub(crate) out: SlotId,
    /// Whether it is declared closed: a key under it that no field takes is dropped.
    pub(crate) closed: bool,
    /// The record's or the target's, where a schema the pipeline produces types keys under it: the keys a dynamic
    /// parse converts as it lays them.
    pub(crate) schema: Option<std::sync::Arc<crate::format::spread::SchemaKeys>>,
}

/// What an `Op::Call` runs.
#[derive(Clone, Debug)]
pub enum Call {
    Parse {
        kind: ParserKind,
        /// A Grok matcher compiled once at plan-compile time.
        matcher: Option<std::sync::Arc<crate::format::grok_scan::Matcher>>,
        /// Where a dynamic parser lays the keys it does not declare, the record first. Empty for a static parser.
        objects: Vec<ParseObject>,
    },
    Lookup(crate::lookup::Lookup),
}

#[derive(Clone, Debug)]
pub enum Op {
    Eval {
        ir: Ir,
    },
    /// A call that reads `input` and writes each of `outputs` to its own slot; the instruction's own `out` is a
    /// throwaway marker. It skips a row `guard` masks: its outputs are null there, and the blend that follows
    /// keeps the prior. Not `Instr::guard`, which marks a row barrier.
    Call {
        input: SlotId,
        guard: Option<SlotId>,
        outputs: Vec<Output>,
        call: Call,
    },
    /// `for` over a real array whose trips depend on one another (`independent`), or a `while`. A row barrier, run as
    /// a wavefront (design doc, Compiler).
    Loop(Loop),
    /// A `for` whose trips do not depend on one another, vectorized.
    ArrayFold(ArrayFold),
    /// Replace the batch's live rows with one row per element of `array`. `clear` names the slots released instead of
    /// duplicated: `array`, the parent fields the unroll does not keep, and any slot nothing reads after it.
    Unroll {
        array: SlotId,
        clear: Vec<SlotId>,
    },
    /// Opens a region on the rows `mask` selects, every row without one, and writes its mask: the guard of what the
    /// region holds, whose bits clear as rows leave it.
    Begin {
        region: Region,
        mask: Option<Ir>,
    },
    /// Closes the innermost region, `mask` its mask's slot.
    End {
        mask: SlotId,
    },
    /// The rows `rows` selects leave every region out to the nearest `to`.
    Leave {
        to: Region,
        rows: SlotId,
    },
    /// One step of a `try`, before its region ends.
    Try(TryStep),
}

/// Each `(read_slot, write_slot)` is one accumulator: a name the body binds outside the loop variable. `read_slot` is
/// its slot before the loop (`None` if never bound); `write_slot` is where the body's last assignment lands, fed back as
/// the next trip's `read_slot` and holding the row's final value.
type Accumulator = (Option<SlotId>, SlotId);

#[derive(Clone, Debug)]
pub struct Loop {
    /// The array a `for` walks and its element's slot. A `while` has none: its body leaves at its condition.
    pub(crate) array: Option<(SlotId, SlotId)>,
    pub(crate) accumulators: Vec<Accumulator>,
    pub body: Vec<Instr>,
    /// The mask of the loop's region, in the wave, where its body can leave it: a row whose bit a trip cleared is
    /// done.
    pub(crate) stay: Option<SlotId>,
    /// How long a loop with no array may run. One with an array ends with it.
    pub(crate) budget: Option<std::time::Duration>,
}

/// A `for` whose trips do not depend on one another (`independent`): `body` runs once over every element of every row,
/// in one batch of them, then each of `folds` folds its row's elements.
#[derive(Clone, Debug)]
pub struct ArrayFold {
    pub(crate) array: SlotId,
    pub(crate) element_slot: SlotId,
    pub(crate) body: Vec<Instr>,
    pub(crate) folds: Vec<Fold>,
}

impl ArrayFold {
    /// What the elements' batch takes from the loop's besides the element.
    pub(crate) fn element_reads(&self) -> Vec<SlotId> {
        reads_of(&self.body, |s| s == self.element_slot)
    }
}

/// One accumulator `Op::ArrayFold` writes: the values `value` holds on the elements `ran` selects, every element
/// without it, folded with `op` onto `seed`, its slot before the loop, into `out`.
#[derive(Clone, Debug)]
pub(crate) struct Fold {
    pub(crate) op: FoldOp,
    pub(crate) seed: SlotId,
    pub(crate) value: SlotId,
    pub(crate) ran: Option<SlotId>,
    pub(crate) out: SlotId,
}

/// The steps a `try` with a `catch` runs after its body, inside its region.
#[derive(Clone, Debug)]
pub enum TryStep {
    /// Writes each row's first exception since the `try` began of one of `kinds`, by position in `ExceptionKind::KINDS`,
    /// by its name: null on a row the `catch` does not take. Both this and `Caught` pass over the rows `rows` no longer
    /// selects: they left before the `catch` (an earlier `catch`'s `continue`), and keep their exceptions.
    Kind { kinds: Vec<usize>, rows: Option<SlotId> },
    /// Clears the exceptions since the `try` began on every marked row, keeping them for a `Throw` where `keep`, and
    /// writes the text of each row's exceptions of `kinds`. `names` names the fields a text cites; filled once the plan
    /// is complete.
    Caught {
        names: std::sync::Arc<HashMap<SlotId, String>>,
        kinds: Vec<usize>,
        keep: bool,
        rows: Option<SlotId>,
    },
    /// The rows `rows` selects take back the exceptions the `Caught` writing `caught` cleared, but those of `handled`.
    /// After its `try`'s end.
    Throw {
        caught: SlotId,
        rows: Option<SlotId>,
        handled: Vec<usize>,
    },
}

/// The operators `Op::ArrayFold` accepts: associative and commutative, so the fold order is free. `Last` is a plain
/// overwrite, and `Push` appends each element's value, in order.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum FoldOp {
    Add,
    Mul,
    And,
    Or,
    Last,
    Push,
}

#[derive(Debug)]
pub struct Plan {
    /// `PipelineConfig::id`: this pipeline's position in the bundle, and the `pipeline` label on every metric about
    /// it. Positional here and resolved to the author's own id at the wire, the same as a source or a destination --
    /// the executor works in integers, and the position does not survive a config edit that reorders or deletes an
    /// unrelated pipeline (`worker::report::resolve_subject_labels`).
    pub(crate) id: usize,
    /// `PipelineConfig::name`: what a person reading a block reason knows this pipeline by.
    pub(crate) name: String,
    /// `PipelineConfig::step_ids`, indexed by `FunctionId`: the step an exception came from, as its author named it.
    pub(crate) step_ids: ById<FunctionId, String>,
    /// `id` rendered, because it is written as a metric label on every batch and building it there would allocate
    /// per batch on every transform thread. Compiled once, like everything else here.
    pub(crate) id_label: String,
    pub slot_layout: Slots<DataType>,
    pub instrs: Vec<Instr>,
    /// Where each slot came from, indexed by slot: entry `s` describes slot `s`, one entry for every slot in
    /// `slot_layout`. Keeps every binding the compiler made, superseded ones and compiler temporaries alike.
    ///
    /// A compiler temporary is bound to no name. Config cannot reach it, and it is never a leaf of `tree`, so the
    /// serializer never writes it. The name it shows here is for reading the plan.
    pub provenance: Slots<SlotOrigin>,
    /// Each copy that shares its value's slot under another name, which `provenance` does not see: the slot, the name,
    /// how many slots there were when it was made, and the step that made it.
    pub(crate) aliases: Vec<(SlotId, String, usize, FunctionId)>,
    /// What compiles but looks like a mistake, each naming its step. The preview returns them with its records.
    pub warnings: Vec<CompileError>,
    /// Each column that a step names in a `ColumnList`.
    pub(crate) listed_columns: BTreeSet<(FunctionId, ColumnList, String)>,
    /// What the pipeline describes in `__destination.columnDescriptions`: a field's keys, dotted, to the step that
    /// describes it last and its text.
    pub(crate) column_descriptions: BTreeMap<String, (FunctionId, String)>,
    /// Instruction indices that are row barriers. Declared by the function, never discovered from the data: finding
    /// one at runtime would cost roughly a thousandfold over the vectorized path while looking identical in the config.
    pub barriers: Vec<usize>,
    /// The name tree at the end of compilation (`plan::tree`): the record the serializer writes. Ingest names and
    /// `__`-prefixed control fields are in it; the serializer hides them.
    pub tree: Object,
    /// Each `Placement`'s final slot, in `Placement::ALL` order, if the pipeline binds it.
    pub placement_slots: [Option<SlotId>; Placement::ALL.len()],
    /// `__destination.id`'s final slot, if the pipeline binds it.
    pub id_out_slot: Option<SlotId>,
    /// `__destination.tableDescription`'s final slot, if the pipeline binds it.
    pub table_description_slot: Option<SlotId>,
    /// Each `ColumnList`'s final slot, in `ColumnList::ALL` order, if the pipeline binds it.
    pub column_list_slots: [Option<SlotId>; ColumnList::ALL.len()],
    /// Whether any instruction reads the source's metadata field `i`; the runtime skips building that column otherwise.
    /// Indices line up with the `SourceMeta` this plan was compiled against.
    pub(crate) reads_meta: Vec<bool>,
    /// How many slots the runtime fills before the first instruction (`ingest_fields`): the prefix, the record and
    /// the `__source` fields.
    ingest_slots: usize,
    /// `patterns`, compiled. Indices line up with `patterns`.
    pub(crate) compiled_patterns: ById<PatternId, crate::core::ctx::CompiledPattern>,
}

impl Plan {
    /// `slot_layout` with the tag's column and the origin's appended: the layout the runtime builds its batch with.
    /// No instruction reads or writes them.
    pub fn delivery_layout(&self) -> Slots<DataType> {
        let mut layout = self.slot_layout.clone();
        layout.push(DataType::Variant);
        layout.push(DataType::I64);
        layout
    }

    /// Each row's record, by its index in the batch the run began with. Written before the first step, so an
    /// `Unroll` carries it to every row it makes.
    pub(crate) fn origin_slot(&self) -> SlotId {
        SlotId::at(self.slot_layout.len() + 1)
    }

    /// Each slot a field holds, by the name a row's exception cites. A copy shares its source's slot, so a slot may
    /// have several names: the one it was made for wins while it still holds the slot.
    pub fn slot_names(&self) -> HashMap<SlotId, String> {
        let mut names: HashMap<SlotId, String> = HashMap::new();
        for (name, slot) in self.tree.leaves() {
            let own = self.provenance.get(slot).is_some_and(|o| o.name == name);
            if own || !names.contains_key(&slot) {
                names.insert(slot, name);
            }
        }
        // A value computed whole before its pieces are bound is named for the name it was computed for.
        for o in &self.provenance {
            if !names.contains_key(&o.slot) && !o.name.starts_with('<') {
                names.insert(o.slot, o.name.clone());
            }
        }
        // A local the inliner renamed is named as the user wrote it. An inlined function's temporaries carry no name a
        // user wrote.
        for n in names.values_mut() {
            *n = crate::expr::inline::user_names(n).into_owned();
        }
        names.retain(|_, n| !crate::expr::inline::RESERVED_PREFIXES.iter().any(|p| n.starts_with(p)));
        names
    }

    /// The tag field's column: what a route's `when` reads and the serializer writes, under the route's tag field,
    /// beside the pipeline's own fields.
    pub(crate) fn tag_slot(&self) -> SlotId {
        self.slot_layout.next_id()
    }
}

/// Where a parse or a lookup writes: `target`, `""` for the record, its declared `ty` where it has one, and whether the
/// write merges into it or replaces it (`Compiler::parse_into`).
#[derive(Clone, Copy)]
struct Dest<'a> {
    target: &'a str,
    ty: Option<&'a DataType>,
    merge: bool,
}

/// Where the compiler is emitting: the rows what it emits runs on, as `Instr::guard`, and the function it belongs to,
/// as `Instr::function`. A function that opens a region of its own takes the guard around it apart, as `outer`.
#[derive(Clone, Copy)]
struct Here {
    guard: Option<SlotId>,
    id: FunctionId,
}

#[derive(Clone)]
struct Compiler<'p> {
    /// The bundle's lookup tables, by id (`PipelineConfig::lookup_tables`).
    tables: &'p HashMap<String, Result<LookupTable, String>>,
    /// The bundle's grok patterns (`PipelineConfig::grok_patterns`).
    grok_patterns: &'p GrokPatterns,
    /// The schemas the pipeline produces (`PipelineConfig::produces`).
    produces: &'p [std::sync::Arc<crate::schema::Schema>],
    syms: SymbolTable,
    res: ResourceBuilder,
    instrs: Vec<Instr>,
    errors: Vec<CompileError>,
    /// The instruction lists the loop bodies being compiled are apart from, outermost first: `outer[i]` is the list
    /// the loop at depth `i` goes into. Empty outside a loop. A body's assignment leaves the old value standing where
    /// the loop ran no trips, so what it replaces is blended to null rather than unbound.
    outer: Vec<Vec<Instr>>,
    /// The first slot each loop being compiled made, outermost first. A slot before `loop_firsts[i]` was bound before
    /// the loop at depth `i`.
    loop_firsts: Vec<SlotId>,
    /// How many locals were open when each code block being compiled began, outermost first: a local at or past the
    /// last is the block's own.
    scope_marks: Vec<usize>,
    /// Where each open `catch` variable stands among the open locals (`local_index`). A name whose own local is one is
    /// a caught exception; a local opened inside the `catch` with its name is another binding.
    catch_scopes: Vec<usize>,
    /// Each slot `open_path` split ahead of a loop, with the depth of the outermost loop it runs ahead of: the record's
    /// before that loop, not an accumulator of it or of any loop inside it.
    hoisted: HashMap<SlotId, usize>,
    pass: Pass,
    /// The names the runtime fills (`ingest_fields`): no spread writes them.
    ingest: Vec<String>,
    /// How many `try` bodies are being compiled: an `unroll` inside one would renumber the rows its exceptions are on.
    tries: usize,
    /// The regions open where the compiler is, innermost last: what a `drop()`, a `break`, a `continue` or a `return`
    /// can leave.
    regions: Vec<Region>,
    /// The step's names first written `null` or `[]`, while `settle` compiles it.
    untyped: Option<Untyped>,
    /// The vectorized loops being compiled, innermost last (`array_fold`).
    folding: Vec<Folding>,
    /// What `type_at` asks: the type of an expression where a step begins.
    probe: Option<std::rc::Rc<Probe>>,
    /// The fields the grok step being compiled has a chosen type for; its parse warns of any that no pattern captures.
    chosen: Vec<String>,
    /// Each name a write of a `ColumnList` lists, with the step that writes it.
    listed_columns: BTreeSet<(FunctionId, ColumnList, String)>,
    /// Each name in `__destination.columnDescriptions` given text so far, with the step that gave it last and the text.
    column_descriptions: BTreeMap<String, (FunctionId, String)>,
}

/// A vectorized loop being compiled: its accumulators, each one's write with the type it binds once compiled, and
/// whether a value had no fold kernel.
#[derive(Clone, Default)]
struct Folding {
    accs: Vec<String>,
    writes: Vec<(String, Fold, DataType)>,
    refused: bool,
}

/// What `settle` knows of the names a step first writes `null` or `[]`, which have no type of their own: each takes
/// the type the writes after it blend to. A write whose type cannot blend with the writes before it is refused.
#[derive(Clone, Default)]
struct Untyped {
    /// What each first write's later writes blended to in the rounds before, by its place among the round's first
    /// writes of `null` or `[]`: two blocks may each bind a name of one spelling.
    settled: HashMap<usize, DataType>,
    /// Each first write this round bound with no type, by its place, name and binding (`SymbolTable::binding`), and
    /// what the writes after it blend to so far.
    found: Vec<(usize, String, Option<usize>, DataType)>,
    /// How many first writes of `null` or `[]` this round has met.
    seen: usize,
    /// The last round: a name with no type here is an error.
    last: bool,
    /// For each `if`, loop or `try` being compiled, outermost first: whether each of `found` had a type where it
    /// began, by its place.
    entered: Vec<Vec<bool>>,
}

/// What a lookup reads, and how: a lookup step's settings, or a `lookup` call's.
struct LookupSpec<'s> {
    source: &'s LookupSource,
    match_kind: MatchKind,
    multiplicity: Multiplicity,
    key_column: &'s str,
    outputs: &'s [LookupOutput],
    /// Whether it writes into the record, where a row it finds nothing for, with no default, keeps what each output's
    /// name held (Language).
    merge: bool,
}

/// Where the compiler is with the outermost construct, an `if` or a loop, being compiled (`construct`): in its typing
/// pass, noting each name the construct first writes, in the order met, with the type its writes blend to; or
/// compiling it, with what that pass `found` and the names `declared` so far ahead of it or of a construct inside it. A
/// declaration of one of those names inside the construct is the one the typing pass found, not a redeclaration of a
/// name bound outside.
#[derive(Clone)]
enum Pass {
    Outside,
    Typing(Vec<(String, FirstWrite)>),
    Compiling {
        declared: Vec<String>,
        found: Vec<(String, FirstWrite)>,
    },
}

/// What a construct's typing pass learned of a name it first writes: the type every write to it blends to, or the
/// one its declaration states, and how many declarations state one.
#[derive(Clone)]
struct FirstWrite {
    ty: DataType,
    declared: usize,
}

/// A slot's value, resolved: a slot that holds it already, or an expression to evaluate.
enum Resolved {
    Slot(SlotId),
    /// An object's unclaimed fields: the slot, less the keys taken out of it (`tree::Object::removed`).
    Unclaimed(SlotId, Vec<String>),
    Ir(Ir),
}

/// The type `expr` has where step `step` of `p` begins: what the names in it read there, every step before it run.
/// Given a `cut` of a code step, the type of the statement it puts at `cut.at`, read where the cut body has it, its
/// `let`s bound; where the cut body does not compile that far, where the step begins. `None` where it does not
/// resolve, or `step` is not one the pipeline reaches. The pipeline need not compile: an error elsewhere, the
/// half-typed expression the question is about among them, leaves the names before `step` bound.
pub(crate) fn type_at(
    p: &PipelineConfig,
    meta: &SourceMeta,
    step: FunctionId,
    expr: &Expr,
    cut: Option<crate::plan::dot::Cut>,
) -> Option<DataType> {
    let ingest = ingest_fields(meta);
    let probe = std::rc::Rc::new(Probe {
        step,
        expr: expr.clone(),
        cut,
        found: std::cell::RefCell::new(None),
    });
    let mut c = Compiler::new(p, &ingest, Some(probe.clone()));
    c.block(&p.body, None);
    probe.found.take()
}

/// What `type_at` asks the compiler, and its answer once the compiler reaches the step. Shared, since a step can be
/// compiled on a copy of the compiler that is thrown away: a later round's answer replaces an earlier one's.
struct Probe {
    step: FunctionId,
    expr: Expr,
    /// Compiled in place of the step's body, where the step is a code step.
    cut: Option<crate::plan::dot::Cut>,
    found: std::cell::RefCell<Option<DataType>>,
}

impl<'p> Compiler<'p> {
    fn new(p: &'p PipelineConfig, ingest: &[(Place, DataType)], probe: Option<std::rc::Rc<Probe>>) -> Compiler<'p> {
        Compiler {
            tables: &p.lookup_tables,
            grok_patterns: &p.grok_patterns,
            produces: &p.produces,
            ingest: ingest.iter().map(|(n, _)| n.to_string()).collect(),
            tries: 0,
            listed_columns: BTreeSet::new(),
            column_descriptions: BTreeMap::new(),
            regions: vec![Region::Pipeline],
            untyped: None,
            folding: Vec::new(),
            syms: SymbolTable::new(ingest),
            res: ResourceBuilder::default(),
            instrs: Vec::new(),
            errors: Vec::new(),
            outer: Vec::new(),
            loop_firsts: Vec::new(),
            scope_marks: Vec::new(),
            catch_scopes: Vec::new(),
            hoisted: HashMap::new(),
            pass: Pass::Outside,
            probe,
            chosen: Vec::new(),
        }
    }

    /// Answer the probe, where `step` is the one it asks about.
    fn answer_probe(&self, step: FunctionId) {
        if let Some(probe) = self.probe.as_ref().filter(|p| p.step == step) {
            self.answer(probe, &probe.expr);
        }
    }

    /// The cut body to compile for code step `step`, where the probe asks about it.
    fn probe_cut(&self, step: FunctionId) -> Option<String> {
        let probe = self.probe.as_ref().filter(|p| p.step == step)?;
        probe.cut.as_ref().map(|c| c.body.clone())
    }

    /// Answer the probe again, where `e`, in step `step`, is the statement its cut put there.
    fn answer_cut(&self, e: &Expr, step: FunctionId) {
        let probe = self.probe.as_ref().filter(|p| p.step == step);
        // The statement reads what the dot follows, with the step's locals renamed as the step's own code is.
        if let Some(probe) = probe.filter(|p| p.cut.as_ref().is_some_and(|c| c.at == e.span.start))
            && let ExprKind::Call { args, .. } = &e.kind
            && let Some(arg) = args.first()
        {
            self.answer(probe, arg);
        }
    }

    fn answer(&self, probe: &Probe, expr: &Expr) {
        let mut syms = self.syms.clone();
        let ty = resolve(expr, &mut syms, &mut ResourceBuilder::default())
            .ok()
            .map(|ir| ir.ty);
        *probe.found.borrow_mut() = ty;
    }
}

/// Compile one pipeline against the fields `meta` declares. Every error is collected rather than the first one
/// returned, so one compile reports everything wrong with a pipeline.
pub fn compile(p: &PipelineConfig, meta: &SourceMeta) -> Result<Plan, Vec<CompileError>> {
    compile_steps(p, meta, false)
}

/// `compile`, with `stops_early` for a pipeline that has more steps than `p` has. A later step can still make a field
/// that a `ColumnList` names, so the final record is then not checked for it. The instructions are compiled in one
/// pass, then slot liveness.
#[tracing::instrument(
    level = "trace",
    target = "pipelines",
    name = "a compile",
    skip_all,
    fields(pipeline = %p.name)
)]
pub(crate) fn compile_steps(
    p: &PipelineConfig,
    meta: &SourceMeta,
    stops_early: bool,
) -> Result<Plan, Vec<CompileError>> {
    let ingest = ingest_fields(meta);
    let mut c = Compiler::new(p, &ingest, None);

    c.block(&p.body, None);

    if !c.errors.is_empty() {
        tracing::trace!(name: "compile_failed", target: "pipelines", errors = c.errors.len(), "a pipeline did not compile");
        return Err(c.errors);
    }

    let tree = c.syms.root().clone();
    let leaves: Vec<(String, SlotId)> = tree.leaves();
    let compiled_patterns = match compile_patterns(&c.res.patterns) {
        Ok(p) => p,
        Err(e) => return Err(vec![e]),
    };

    // Top-level instructions only; a nested loop has no top-level index.
    let barriers = c
        .instrs
        .iter()
        .enumerate()
        .filter(|(_, i)| matches!(i.op, Op::Loop(_)))
        .map(|(idx, _)| idx)
        .collect();

    // A copy shares the source's slot, so a field the serializer writes can be one of these under another name.
    let reads_meta = meta
        .source_fields()
        .iter()
        .enumerate()
        .map(|(i, (own, _))| {
            let slot = meta.source_slot(i);
            any_instr_reads(&c.instrs, slot) || leaves.iter().any(|(name, s)| *s == slot && name != own)
        })
        .collect();
    let mut plan = Plan {
        id: p.id,
        name: p.name.clone(),
        step_ids: p.step_ids.clone(),
        id_label: p.id.to_string(),
        placement_slots: Placement::ALL.map(|p| c.syms.lookup(p.field())),
        id_out_slot: c.syms.lookup(crate::plan::fields::DOC_ID),
        table_description_slot: c.syms.lookup(crate::plan::fields::TABLE_DESCRIPTION),
        column_list_slots: ColumnList::ALL.map(|list| c.syms.lookup(list.field())),
        slot_layout: c.syms.layout,
        instrs: c.instrs,
        provenance: c.syms.origins,
        aliases: c.syms.aliases,
        warnings: c.syms.warnings,
        listed_columns: c.listed_columns,
        column_descriptions: (c.column_descriptions.into_iter())
            // A name that a later write or `delete` took away is no longer bound, so it keeps no description.
            .filter(|(name, (_, text))| tree.leaf(name).is_some() && !text.trim().is_empty())
            .map(|(name, description)| {
                // A quoted key contains a nested field's whole path, as a `ColumnList` names it.
                let path: Vec<_> = tree::segments(name[COLUMN_DESCRIPTIONS.len()..].trim_start_matches('.')).collect();
                (path.join("."), description)
            })
            .collect(),
        barriers,
        tree,
        reads_meta,
        ingest_slots: ingest.len(),
        compiled_patterns,
    };
    let misfits: Vec<CompileError> = (plan.listed_columns.iter())
        .filter_map(|(step, list, name)| {
            let why = column_misfit(&plan, *list, name)?;
            Some(CompileError::new(Some(*step), format!("`{}` {why}", list.field())))
        })
        .collect();
    if !stops_early && !misfits.is_empty() {
        return Err(misfits);
    }
    if !stops_early {
        let record = crate::plan::dictionary::record_type(&plan, crate::plan::config::DEFAULT_TAG_FIELD);
        for (path, (step, _)) in &plan.column_descriptions {
            if !crate::plan::dictionary::has_field(&record, path) {
                let why = format!(
                    "`{COLUMN_DESCRIPTIONS}` describes `{path}`, which is not a field of the pipeline's record"
                );
                plan.warnings.push(CompileError::new(Some(*step), why));
            }
        }
    }
    let mut instrs = std::mem::take(&mut plan.instrs);
    let mut names = None;
    name_tries(&mut instrs, &mut || {
        names
            .get_or_insert_with(|| std::sync::Arc::new(plan.slot_names()))
            .clone()
    });
    plan.instrs = instrs;
    let unread = unread_writes(
        &plan,
        &c.syms.local_slots,
        &c.syms.deleted_slots,
        &c.syms.nulls,
        &c.syms.blends,
        &plan.aliases,
    );
    plan.warnings.extend(unread);
    // A function's code is compiled at each call, which repeats a warning about it.
    let mut seen = HashSet::new();
    plan.warnings.retain(|w| seen.insert(w.clone()));
    liveness(&mut plan);
    Ok(plan)
}

/// The type of `name`, a field of `plan`'s final record with a dot before each field inside an object: `None` when the
/// record has no such field, and `Some(None)` when it is an object.
pub(crate) fn column_type<'p>(plan: &'p Plan, name: &str) -> Option<Option<&'p DataType>> {
    let path = name.split('.').fold(String::new(), |at, key| tree::child(&at, key));
    plan.tree.without_internal().get(&path).map(|node| match node {
        Node::Leaf(slot) => Some(&plan.slot_layout[*slot]),
        _ => None,
    })
}

/// Why `list` cannot name `name`, a field written as `column_type` expects it. `None` when it can. The text returned
/// goes after the name of the list, which the caller puts first.
pub(crate) fn column_misfit(plan: &Plan, list: ColumnList, name: &str) -> Option<String> {
    let found = column_type(plan, name);
    use DataType::{Bool, Bytes, DateTime, Duration, F64, I64, Str};
    let why = match (list, found) {
        (_, None) => "which is not a field of the pipeline's record",
        (_, Some(Some(Str | Bytes | I64 | F64 | DateTime | Duration))) | (ColumnList::SortOrder, Some(Some(Bool))) => {
            return None;
        }
        (ColumnList::BloomFilters, _) => "which is not text, a number, a time or bytes",
        (ColumnList::SortOrder, _) => "which is not text, a number, a time, bytes or a boolean",
    };
    Some(format!("names `{name}`, {why}"))
}

/// What a `while`'s condition is called where it is not a `bool`.
const WHILE_CONDITION: &str = "a `while` condition";

/// Whether a condition holds on every row, or on none, whatever the row: a `bool` literal, or a comparison of a side
/// with itself. A side that calls a function is never the same twice, nor is one that may hold an `f64`, which NaN
/// keeps from equalling itself.
fn always(ir: &Ir) -> Option<bool> {
    match &ir.kind {
        IrKind::Literal(Value::Bool(b)) => Some(*b),
        IrKind::Binary { op, lhs, rhs } if same(lhs, rhs) && !may_hold_nan(&lhs.ty) => match op {
            // An ordering with a null side is false, so `x <= x` is not always true.
            BinOp::Eq => Some(true),
            BinOp::Ne | BinOp::Lt | BinOp::Gt => Some(false),
            _ => None,
        },
        _ => None,
    }
}

fn may_hold_nan(ty: &DataType) -> bool {
    !matches!(
        ty,
        DataType::Bool | DataType::I64 | DataType::Str | DataType::Bytes | DataType::DateTime | DataType::Duration
    )
}

/// A condition as a message quotes it: a comparison by its sides and operator.
fn condition_text(e: &Expr) -> String {
    match &e.kind {
        ExprKind::Binary { op, lhs, rhs } => {
            format!("{} {} {}", describe_expr(lhs), op.symbol(), describe_expr(rhs))
        }
        _ => describe_expr(e),
    }
}

/// Adds to `idle` each statement of `stmts` that only gives a value, at any depth and in an arrow's body too.
fn idle_statements(stmts: &[Stmt], idle: &mut Vec<Span>) {
    Stmt::find_map::<()>(stmts, &|_| true, &mut |stmt| {
        for e in stmt.exprs() {
            e.find_map::<()>(&mut |e| {
                if let ExprKind::Arrow(f) = &e.kind {
                    idle_statements(&f.body, idle);
                }
                None
            });
        }
        if let Stmt::Expr(e) = stmt
            && only_gives_a_value(e)
        {
            idle.push(e.span);
        }
        None
    });
}

/// Whether `e` runs no code that could do more than give a value. A function the author wrote could, called or passed
/// by name, and so could an arrow whose body does more than return a value.
fn only_gives_a_value(e: &Expr) -> bool {
    let does_more = |e: &Expr| match &e.kind {
        ExprKind::Call { name, args } => {
            let method = name.rsplit_once('.').map_or(name.as_str(), |(_, method)| method);
            let is_arrow = |a: &Expr| matches!(a.kind, ExprKind::Arrow(_));
            !is_builtin(method) || PRELUDE_FUNCTIONS.contains(&method) && !args.iter().any(is_arrow)
        }
        ExprKind::Arrow(f) => !matches!(&f.body[..], [Stmt::Return(value)] if only_gives_a_value(value)),
        _ => false,
    };
    e.find_map(&mut |e| does_more(e).then_some(())).is_none()
}

/// Whether `a` and `b` read the same value on every row: the same fields and literals, put together the same way.
fn same(a: &Ir, b: &Ir) -> bool {
    match (&a.kind, &b.kind) {
        (IrKind::Field(x), IrKind::Field(y)) => x == y,
        (IrKind::Literal(x), IrKind::Literal(y)) => x == y,
        (IrKind::Binary { op, lhs, rhs }, IrKind::Binary { op: o, lhs: l, rhs: r }) => {
            op == o && same(lhs, l) && same(rhs, r)
        }
        (IrKind::Unary { op, operand }, IrKind::Unary { op: o, operand: x }) => op == o && same(operand, x),
        (IrKind::Index { base, index }, IrKind::Index { base: b, index: i }) => same(base, b) && same(index, i),
        _ => false,
    }
}

/// A warning for each value a statement writes that nothing reads: no instruction reads it and the record does not
/// hold it at the end. A local is never read; a field is written again, or deleted, first. Only an expression's own
/// write counts, under a name code can spell, so a parse's outputs, its blends over a prior included (`blends`), and
/// the engine's own slots are never named. A copy shares its value's slot (`aliases`), so the name a warning gives is
/// the last one to let the value go. Null written where nothing was, as a declaration writes it, loses no value.
fn unread_writes(
    plan: &Plan,
    locals: &HashSet<SlotId>,
    deleted: &HashSet<SlotId>,
    nulls: &HashSet<SlotId>,
    blends: &HashSet<SlotId>,
    aliases: &[(SlotId, String, usize, FunctionId)],
) -> Vec<CompileError> {
    let mut read = HashSet::new();
    every_read(&plan.instrs, &mut |s| {
        read.insert(s);
    });
    let held: HashSet<SlotId> = plan
        .tree
        .leaves()
        .into_iter()
        .chain(plan.tree.unclaimed_slots())
        .map(|(_, s)| s)
        .collect();
    let spelled = |n: &str| {
        let n = crate::expr::inline::user_names(n);
        !n.is_empty() && !n.starts_with(['<', '#']) && !tree::is_internal(&n) && !n.contains('*')
    };
    let mut written = Vec::new();
    every_eval(&plan.instrs, &mut |s| written.push(s));
    let mut out: Vec<CompileError> = Vec::new();
    for slot in written {
        let o = &plan.provenance[slot];
        let Origin::Function(f) = o.origin else { continue };
        if !spelled(&o.name)
            || read.contains(&slot)
            || held.contains(&slot)
            || nulls.contains(&slot)
            || blends.contains(&slot)
        {
            continue;
        }
        // Each name the value was put at, from the slot after which a write of that name replaces it.
        let names: Vec<(&str, usize)> = std::iter::once((o.name.as_str(), slot.index() + 1))
            .chain(
                aliases
                    .iter()
                    .filter(|(s, n, ..)| *s == slot && spelled(n))
                    .map(|(_, n, at, _)| (n.as_str(), *at)),
            )
            .collect();
        let rewritten = names
            .iter()
            .filter_map(|&(name, from)| {
                let again = plan
                    .provenance
                    .as_slice()
                    .get(from..)?
                    .iter()
                    .position(|later| later.name == name)?;
                Some((from + again, name))
            })
            .max();
        let last = names.last().map_or(o.name.as_str(), |&(n, _)| n);
        // A field `$ = {…}` or `unroll` cleared is neither written again nor deleted: nothing is said of it.
        let message = if let Some((_, name)) = rewritten {
            format!("`{name}` is written again before anything reads it")
        } else if locals.contains(&slot) {
            format!("the local `{last}` is never read")
        } else if deleted.contains(&slot) {
            format!("`{last}` is deleted before anything reads it")
        } else {
            continue;
        };
        out.push(CompileError::new(Some(f), message));
    }
    out
}

/// Every slot `instrs` read, those inside a loop's body and those a loop reads back between its trips included.
fn every_read(instrs: &[Instr], f: &mut impl FnMut(SlotId)) {
    for instr in instrs {
        instr.reads(f);
        match &instr.op {
            Op::Loop(l) => {
                every_read(&l.body, f);
                l.accumulators.iter().for_each(|&(_, written)| f(written));
                l.stay.iter().copied().for_each(&mut *f);
            }
            Op::ArrayFold(l) => {
                every_read(&l.body, f);
                for fold in &l.folds {
                    f(fold.value);
                    fold.ran.iter().copied().for_each(&mut *f);
                }
            }
            _ => {}
        }
    }
}

/// The slot each expression in `instrs` writes, inside loops too.
fn every_eval(instrs: &[Instr], f: &mut impl FnMut(SlotId)) {
    for instr in instrs {
        match &instr.op {
            Op::Eval { .. } => f(instr.out),
            Op::Loop(Loop { body, .. }) | Op::ArrayFold(ArrayFold { body, .. }) => every_eval(body, f),
            _ => {}
        }
    }
}

/// The table of each lookup in `instrs`, inside loops too.
pub(crate) fn every_lookup<'i>(instrs: &'i [Instr], f: &mut impl FnMut(&'i crate::lookup::Table)) {
    for instr in instrs {
        match &instr.op {
            Op::Call {
                call: Call::Lookup(lookup),
                ..
            } => f(&lookup.table),
            Op::Loop(Loop { body, .. }) | Op::ArrayFold(ArrayFold { body, .. }) => every_lookup(body, f),
            _ => {}
        }
    }
}

/// How a field of type `ty` reads time text: a `datetime` reads any format the automatic reading knows.
fn auto_time(ty: &DataType) -> Option<TimeSource> {
    (*ty == DataType::DateTime).then_some(TimeSource::Auto)
}

/// Reads each of `fields` (name, type, time source) under `target` in the format `formats` gives it. `Err` says which
/// format names no `datetime` field, or is not shaped as its field is.
fn read_formats<'f>(
    target: &str,
    mut formats: Vec<(String, TimeSource)>,
    fields: impl Iterator<Item = (&'f str, &'f DataType, &'f mut Option<TimeSource>)>,
) -> Result<(), String> {
    let mut fields: Vec<_> = fields.collect();
    while let Some((key, time)) = formats.pop() {
        let name = tree::join(target, &key);
        match (fields.iter_mut().find(|(n, ..)| *n == name), time) {
            (Some((_, ty, source)), time) => {
                if !reads_time(ty, &time) {
                    let shape = match time {
                        TimeSource::Format(_) => "; only a `datetime` is read in a format",
                        _ => ", and the formats given for it do not have its shape",
                    };
                    return Err(format!("`{key}` is {}{shape}", ty.spell()));
                }
                **source = Some(time);
            }
            // A dynamic parse declares an object as its leaves, so the object's formats go to them, by their names.
            (None, TimeSource::Fields(inner)) if !inner.is_empty() => {
                formats.extend(inner.into_iter().map(|(k, t)| (tree::child(&key, &k), t)));
            }
            (None, _) => {
                return Err(format!(
                    "`formats` names `{key}`, which is no field this call writes; declare `{key}: datetime` before it"
                ));
            }
        }
    }
    Ok(())
}

/// Returns whether `time` fits a field of `ty`: a format fits a `datetime`, an object's formats fit its fields, and an
/// array's one value fits its element.
fn reads_time(ty: &DataType, time: &TimeSource) -> bool {
    match (ty, time) {
        (DataType::DateTime, TimeSource::Auto | TimeSource::Format(_)) => true,
        (DataType::Array(element), TimeSource::Each(time)) => reads_time(element, time),
        (DataType::Struct(fields, _), TimeSource::Fields(times)) => times
            .iter()
            .all(|(key, time)| fields.iter().any(|(k, ty)| k == key && reads_time(ty, time))),
        _ => false,
    }
}

/// Give each `try`'s end the names the text of its exceptions cites, which `names` builds the first time it is asked.
fn name_tries(instrs: &mut [Instr], names: &mut impl FnMut() -> std::sync::Arc<HashMap<SlotId, String>>) {
    for instr in instrs {
        match &mut instr.op {
            Op::Try(TryStep::Caught { names: n, .. }) => *n = names(),
            Op::Loop(Loop { body, .. }) => name_tries(body, names),
            _ => {}
        }
    }
}

/// Compile every interned regex once. `i`/`m`/`s` map onto the `regex` crate; `g` is carried on `CompiledPattern` for
/// `replace`; the other JS flags are accepted and ignored.
pub(crate) fn compile_patterns(
    patterns: &ById<PatternId, crate::expr::ast::PatternSrc>,
) -> Result<ById<PatternId, crate::core::ctx::CompiledPattern>, CompileError> {
    patterns
        .iter()
        .map(|p| {
            let regex = regex::RegexBuilder::new(&p.source)
                .case_insensitive(p.flags.case_insensitive)
                .multi_line(p.flags.multi_line)
                .dot_matches_new_line(p.flags.dot_matches_newline)
                .build()
                .map_err(|e| CompileError::new(None, format!("invalid regex `/{}/`: {e}", p.source)))?;
            Ok(crate::core::ctx::CompiledPattern { regex })
        })
        .collect()
}

/// The accumulators of a `for` body whose trips do not depend on one another, which runs once over every element
/// (`Op::ArrayFold`). Every name the body writes outside its own locals is one: written once, at the body's top level
/// or under `if`s, as `acc = acc ⊕ e` for `+`, `*`, `&&` or `||`, `acc = push(acc, e)` or `acc = e`, and read
/// nowhere else in the body. Nothing in the body may leave the loop, and a loop inside it writes only the body's
/// locals. Any other body is `None`, a wavefront.
fn independent<'a>(body: &'a [Stmt], var: &'a str, syms: &SymbolTable) -> Option<Vec<&'a str>> {
    #[derive(Default)]
    struct Walk<'a> {
        accs: Vec<&'a str>,
        reads: Vec<String>,
        locals: Vec<&'a str>,
    }
    fn read<'a>(e: &'a Expr, w: &mut Walk<'a>) {
        e.find_map(&mut |e| {
            match &e.kind {
                ExprKind::Field(n) => w.reads.push(n.clone()),
                // `a.includes(x)` reads `a`, which the call's name holds.
                ExprKind::Call { name, .. } => w.reads.extend(name.rsplit_once('.').map(|(a, _)| a.to_string())),
                _ => {}
            }
            None::<()>
        });
    }
    // `nested`: inside a loop in the body, which a `break` or `continue` leaves. `in_body`: inside an inlined
    // function's body, which its `return` leaves.
    fn walk<'a>(
        stmts: &'a [Stmt],
        scope: &mut Vec<&'a str>,
        nested: bool,
        in_body: bool,
        w: &mut Walk<'a>,
    ) -> Option<()> {
        let mark = scope.len();
        for stmt in stmts {
            let local = |n: &str, scope: &[&str]| scope.contains(&tree::head(n));
            match stmt {
                Stmt::Let { name, value, .. } => {
                    read(value, w);
                    scope.push(name);
                    w.locals.push(name);
                }
                Stmt::Assign { target, value, .. } if local(target, scope) => read(value, w),
                Stmt::Assign {
                    target,
                    value,
                    typed: false,
                    ..
                } if !nested => {
                    read(fold_shape(target, value)?.1, w);
                    w.accs.push(target);
                }
                Stmt::IndexAssign {
                    target, index, value, ..
                } if local(target, scope) => {
                    read(index, w);
                    read(value, w);
                }
                Stmt::Expr(e) => read(e, w),
                Stmt::If { cond, then, else_ } => {
                    read(cond, w);
                    walk(then, scope, nested, in_body, w)?;
                    walk(else_, scope, nested, in_body, w)?;
                }
                Stmt::Body(b) => walk(b, scope, nested, true, w)?,
                Stmt::Leave { to: Region::Body, .. } if in_body => {}
                Stmt::Leave {
                    to: Region::Loop | Region::Trip,
                    ..
                } if nested => {}
                Stmt::For {
                    var, iterable, body, ..
                } => {
                    read(iterable, w);
                    scope.push(var);
                    w.locals.push(var);
                    walk(body, scope, true, in_body, w)?;
                    scope.pop();
                }
                Stmt::While { cond, body, next } => {
                    read(cond, w);
                    walk(body, scope, true, in_body, w)?;
                    walk(next, scope, true, in_body, w)?;
                }
                _ => return None,
            }
        }
        scope.truncate(mark);
        Some(())
    }
    let mut w = Walk::default();
    walk(body, &mut vec![var], false, false, &mut w)?;
    // A read of the record, of an object above an accumulator or of a path under one reads the accumulator.
    let is_object = |name: &str| matches!(syms.node(name), Some(Node::Object(_)));
    for (i, acc) in w.accs.iter().enumerate() {
        if w.accs[..i].contains(acc)
            || is_object(acc)
            || syms.write_refused(acc).is_some()
            || w.locals.iter().any(|l| tree::overlaps(l, acc))
            || w.reads.iter().any(|r| r == tree::ROOT || tree::overlaps(r, acc))
        {
            return None;
        }
    }
    Some(w.accs)
}

/// How `target = value` folds, and the value it folds: `None` where it reads `target` other than as the
/// accumulator of `+`, `*`, `&&`, `||` or `push`, or writes an object.
fn fold_shape<'a>(target: &str, value: &'a Expr) -> Option<(FoldOp, &'a Expr)> {
    let is_acc = |e: &Expr| matches!(&e.kind, ExprKind::Field(n) if n == target);
    let (op, e) = match &value.kind {
        ExprKind::Object(_) => return None,
        ExprKind::Call { name, args } if name == "push" && args.len() == 2 && is_acc(&args[0]) => {
            (FoldOp::Push, &args[1])
        }
        ExprKind::Binary { op, lhs, rhs } if is_acc(lhs) != is_acc(rhs) => {
            let e = if is_acc(lhs) { &**rhs } else { &**lhs };
            match op {
                // Text does not commute: `s = x + s` prepends.
                BinOp::Add if is_acc(lhs) => (FoldOp::Add, e),
                BinOp::Mul => (FoldOp::Mul, e),
                // `acc && e` runs `e` only while `acc` is true, which a fold cannot know.
                BinOp::And if is_acc(rhs) => (FoldOp::And, e),
                BinOp::Or if is_acc(rhs) => (FoldOp::Or, e),
                _ => (FoldOp::Last, value),
            }
        }
        _ => (FoldOp::Last, value),
    };
    Some((op, e))
}

/// Whether `plan::exec::run_array_fold` has a kernel for this fold: `+` and `*` on numbers or, for `+`, on text or on
/// bytes, never the two mixed; `&&` and `||` on Bools; an overwrite of anything but an object; a push of a value the
/// array's elements meet. A dynamic seed (`None`) has no static type to ask, and the kernels read it at runtime, null
/// as false or as null.
fn fold_has_kernel(op: FoldOp, seed: &Option<DataType>, map: &DataType) -> bool {
    let numeric = |t: &DataType| t.is_numeric();
    let text = |t: &DataType| matches!(t, DataType::Str | DataType::Bytes);
    let boolean = |t: &DataType| matches!(t, DataType::Bool);
    match op {
        FoldOp::Last => !matches!(map, DataType::Struct(..)),
        FoldOp::Add => match seed {
            None => numeric(map) || text(map),
            Some(s) => (numeric(s) && numeric(map)) || (text(s) && s == map),
        },
        FoldOp::Mul => seed.as_ref().is_none_or(numeric) && numeric(map),
        FoldOp::And | FoldOp::Or => seed.as_ref().is_none_or(boolean) && boolean(map),
        FoldOp::Push => matches!(seed, Some(DataType::Array(e)) if e.unify(map).is_some()),
    }
}

/// Why a write of `value`, of type `from`, to `target`, which keeps `to`, is refused: `as` converts the value where
/// the coercion table has the pair, and the typed assignment changes the name's type.
fn type_kept(target: &str, value: &Expr, from: &DataType, to: &DataType) -> String {
    // `c[i] = e` names the element, not the array it rebuilds.
    if let (ExprKind::SetElement { index, value, .. }, DataType::Array(f), DataType::Array(t)) = (&value.kind, from, to)
    {
        let (shown, index) = (describe_expr(value), describe_expr(index));
        let (f, t) = (f.spell(), t.spell());
        return format!("`{shown}` is {f}, not {t}; to convert the value, write `{target}[{index}] = {shown} as {t}`");
    }
    let shown = describe_expr(value);
    // A variant has no type of its own to change the name to: `as` is its one fix.
    if *from == DataType::Variant {
        let to = to.spell();
        return format!("`{shown}` is variant, but `{target}` is {to}; to convert the value, write `{shown} as {to}`");
    }
    let converts = match &value.kind {
        ExprKind::Object(_) | ExprKind::Coerce { .. } => String::new(),
        _ if coercible(from, to) => format!("to convert the value, write `{shown} as {}`; ", to.spell()),
        _ => String::new(),
    };
    // The typed assignment converts, so a value already written `e as T` is spelled `e` there.
    let written = match &value.kind {
        ExprKind::Coerce { value, .. } => describe_expr(value),
        _ => shown.clone(),
    };
    let (from, to) = (from.spell(), to.spell());
    format!(
        "`{shown}` is {from}, not {to}; {converts}to change the type of `{target}`, write `{target}: {from} = {written}`"
    )
}

/// `ir`, written by `value` to `target`, kept at `to`, the type the name keeps (Language): `null` takes
/// the type at any depth, an `i64` widens to `f64`, and nothing else converts, a variant included. `Err` is the
/// message.
fn keep_ir(target: &str, value: &Expr, ir: Ir, to: &DataType) -> Result<Ir, String> {
    let from = ir.ty.clone();
    if from == *to {
        return Ok(ir);
    }
    if !fits_with(&from, to, Unnamed::JoinsUnclaimed) {
        return Err(type_kept(target, value, &from, to));
    }
    coerce_ir(ir, to, value.span).map_err(|_| type_kept(target, value, &from, to))
}

/// The places `laid`, an object `lay_key` built, writes under `name`, each with what fills it.
fn laid_pieces(name: &str, laid: Ir, out: &mut Vec<(Place, Ir)>) {
    match laid.kind {
        IrKind::Object { fields, unclaimed } => {
            for (key, field) in fields {
                laid_pieces(&tree::child(name, &key), field, out);
            }
            if let Some(u) = unclaimed {
                out.push((Place::Unclaimed(name.to_string()), *u));
            }
        }
        _ => out.push((Place::Leaf(name.to_string()), laid)),
    }
}

/// The type `node` holds: a leaf's, or an object of its fields' types, open where it has unclaimed fields that may
/// hold a key.
fn node_type(syms: &SymbolTable, node: &Node) -> DataType {
    shape(syms, node, false)
}

/// `node_type`, or where `laid`, the type it holds once a write lays keys in it: open wherever it has unclaimed fields.
fn shape(syms: &SymbolTable, node: &Node, laid: bool) -> DataType {
    match node {
        Node::Leaf(slot) => syms.type_of(*slot).clone(),
        Node::Object(o) => DataType::Struct(
            o.fields
                .iter()
                .map(|(k, n)| (k.clone(), shape(syms, n, laid)))
                .collect(),
            if laid { o.unclaimed.is_some() } else { !syms.no_keys(o) },
        ),
    }
}

/// Why a loop refuses an accumulator whose type the body changes. One message for the general loop and the fold.
fn accumulator_type_change(name: &str, kind: &str, before: &DataType, after: &DataType) -> String {
    let (before, after) = (before.spell(), after.spell());
    format!(
        "`{name}` is assigned inside a `{kind}` loop and must keep one type across it, but starts as {before} and \
         the body makes it {after} -- a row that runs no trips would keep the first and a row that runs would have \
         the second, and there is no column that holds both."
    )
}

/// `inner` on the rows `outer` selects: false where either is false or null.
fn guard_ir(outer: Option<SlotId>, inner: Ir) -> Ir {
    let span = inner.span;
    let ir = match outer {
        None => inner,
        Some(o) => Ir::new(
            DataType::Bool,
            span,
            IrKind::Binary {
                op: BinOp::And,
                lhs: Box::new(Ir::new(DataType::Bool, span, IrKind::Field(o))),
                rhs: Box::new(inner),
            },
        ),
    };
    flatten(is_true(ir))
}

fn negate(ir: Ir) -> Ir {
    let span = ir.span;
    Ir::new(
        DataType::Bool,
        span,
        IrKind::Unary {
            op: crate::ops::UnOp::Not,
            operand: Box::new(ir),
        },
    )
}

/// `true && ir`: true where `ir` is a true Bool, false everywhere else. `&&` reads null and any other value as false,
/// so a guard built on this is a Bool on every row whatever the condition holds.
pub(crate) fn is_true(ir: Ir) -> Ir {
    let span = ir.span;
    Ir::new(
        DataType::Bool,
        span,
        IrKind::Binary {
            op: BinOp::And,
            lhs: Box::new(Ir::new(DataType::Bool, span, IrKind::Literal(Value::Bool(true)))),
            rhs: Box::new(ir),
        },
    )
}

impl Compiler<'_> {
    fn err(&mut self, f: Option<FunctionId>, msg: impl Into<String>) {
        self.errors.push(CompileError::new(f, msg));
    }

    /// Records what compiles in function `id` but is likely a mistake (`Plan::warnings`).
    fn warn(&mut self, id: FunctionId, msg: impl Into<String>) {
        self.syms.warnings.push(CompileError::new(Some(id), msg));
    }

    /// [`warn`](Self::warn), about the part of the step's text at `span`.
    fn warn_at(&mut self, id: FunctionId, span: Span, msg: impl Into<String>) {
        self.syms.warnings.push(CompileError::new(Some(id), msg).at(Some(span)));
    }

    /// How many errors and warnings are recorded so far.
    fn recorded(&self) -> (usize, usize) {
        (self.errors.len(), self.syms.warnings.len())
    }

    /// Names every error and warning recorded since `before` -- usually one, from the assignment currently being
    /// compiled -- as belonging to the assignment at `index`. `self.expr` and friends record them several calls down,
    /// with no assignment in view by the time they do; catching it here, where the eval loop still has its own position
    /// in the list, is simpler than threading it through every path that can raise one.
    fn attribute_to_assignment(&mut self, before: (usize, usize), index: usize) {
        for e in self.since(before) {
            e.assignment_index = Some(index as u32);
        }
    }

    /// The errors and warnings recorded since `before`.
    fn since(&mut self, before: (usize, usize)) -> impl Iterator<Item = &mut CompileError> {
        (self.errors[before.0..].iter_mut()).chain(&mut self.syms.warnings[before.1..])
    }

    /// Gives `field` as the setting of every error and warning recorded since `before` that names none yet.
    fn in_field(&mut self, before: (usize, usize), field: &'static str) {
        for e in self.since(before) {
            e.field.get_or_insert(field);
        }
    }

    /// Bind the leaf `name` to a fresh slot, as `SymbolTable::bind` does, making each object on the way to it.
    fn bind(&mut self, name: &str, ty: DataType, origin: Origin, id: FunctionId) -> SlotId {
        self.open_path(name, id);
        self.syms.bind(name, ty, origin)
    }

    /// Whether a loop body is being compiled.
    fn in_loop(&self) -> bool {
        !self.outer.is_empty()
    }

    /// Make each object above `name` that the tree does not hold yet. Where the object it sits in has unclaimed fields,
    /// the new object takes the key of its name from them, where it holds an object, as its own unclaimed fields: a
    /// write under a key keeps the rest of it (Language). Elsewhere it is open, holding no key yet. That split
    /// is no write of the author's, so it runs on every row, ahead of every loop the unclaimed fields were bound before.
    /// A leaf on the way gives way: a write under one that holds a value is refused before this.
    fn open_path(&mut self, name: &str, id: FunctionId) {
        for at in tree::ancestors(name) {
            let (parent, seg) = tree::parent(at);
            if self.syms.node(at).is_some() || self.syms.is_local_itself(at) {
                continue;
            }
            // A key taken out of the unclaimed fields holds nothing to keep.
            let u = self.syms.object(parent).and_then(|o| o.unclaimed);
            let Some(u) = u.filter(|_| !self.syms.removed(parent).iter().any(|k| *k == seg)) else {
                self.open_new(at, id);
                continue;
            };
            let span = Span::default();
            let member = member(u, &tree::spell(&seg), span);
            // A split hoisted ahead of a loop is bound before it too, so a split of it goes where it went.
            let depth = self.ahead(u);
            // Inside an `if` or a loop, a row may skip the write, so the key's value stays whole beneath the fields
            // it writes.
            let ir = match self.pass {
                Pass::Compiling { .. } => member,
                _ => Ir::new(DataType::Variant, span, IrKind::Unclaimed(Box::new(member))),
            };
            let slot = self.syms.bind_unclaimed(at, Origin::Function(id));
            match depth {
                Some(depth) => self.emit_ahead(depth, slot, ir, id),
                None => self.emit(Op::Eval { ir }, slot, DataType::Variant, id),
            }
        }
    }

    /// Make `name` an object with unclaimed fields that hold nothing: an object a write makes is open. Ahead of every
    /// loop, as a split is.
    fn open_new(&mut self, name: &str, id: FunctionId) {
        let slot = self.syms.bind_unclaimed(name, Origin::Function(id));
        self.syms.note_null(slot);
        let null = Ir::new(DataType::Variant, Span::default(), IrKind::Literal(Value::Null));
        match self.in_loop() {
            true => self.emit_ahead(0, slot, null, id),
            false => self.emit(Op::Eval { ir: null }, slot, DataType::Variant, id),
        }
    }

    /// The outermost loop `u` is bound ahead of, where it is: a slot bound before the loop began, or hoisted ahead of
    /// it.
    fn ahead(&self, u: SlotId) -> Option<usize> {
        let depth = self.hoisted.get(&u).copied();
        depth.or_else(|| self.loop_firsts.iter().position(|&first| u < first))
    }

    /// Evaluate `ir` into `out` ahead of the loop at `depth`, on every row.
    fn emit_ahead(&mut self, depth: usize, out: SlotId, ir: Ir, id: FunctionId) {
        self.outer[depth].push(Instr::new(Op::Eval { ir }, out, DataType::Variant, None, id));
        self.hoisted.insert(out, depth);
    }

    /// Give each place at or under a name `body` assigns a slot of its own where another name shares it. A loop feeds
    /// an accumulator's slot trip by trip, which would change the other name with it. `var`'s own names are the
    /// loop's.
    fn unshare_assigned(&mut self, body: &[Stmt], var: Option<&str>, id: FunctionId) {
        let mut names = Vec::new();
        assigned(body, &mut names);
        for name in names {
            if var.is_some_and(|v| tree::head(&name) == v) {
                continue;
            }
            for place in self.places_at(&name) {
                self.unshare(&place, id);
            }
        }
    }

    /// Give `place` a copy of its slot where another place shares the slot, and unclaimed fields a column of their
    /// own where keys were taken out of them: an accumulator's first value is the column.
    fn unshare(&mut self, place: &Place, id: FunctionId) {
        if let Place::Unclaimed(name) = place
            && !self.syms.removed(name).is_empty()
        {
            self.settle_unclaimed(name, id);
            return;
        }
        let Some(slot) = self.syms.slot_of(place) else {
            return;
        };
        if !self.syms.root().places().iter().any(|(p, s)| *s == slot && p != place) {
            return;
        }
        let ty = self.syms.type_of(slot).clone();
        let copy = self.syms.alloc(place.to_string(), ty.clone(), Origin::Function(id));
        // A copy of a local's value is the local's, so an unread one is said to be the local's.
        if self.syms.is_local(place.name()) {
            self.syms.local_slots.insert(copy);
        }
        let ir = Ir::new(ty.clone(), Span::default(), IrKind::Field(slot));
        self.emit(Op::Eval { ir }, copy, ty, id);
        self.syms.put_place(place, copy);
    }

    /// Give the object `name`'s unclaimed fields a column of their own without the keys taken out of them, where any
    /// were: what a step that reads them as a column, and not through `unclaimed_ir`, needs first.
    fn settle_unclaimed(&mut self, name: &str, id: FunctionId) {
        let Some(u) = self.syms.object(name).and_then(|o| o.unclaimed) else {
            return;
        };
        if self.syms.removed(name).is_empty() {
            return;
        }
        let ir = unclaimed_ir(u, self.syms.removed(name), Span::default());
        let out = self.syms.bind_unclaimed(name, Origin::Function(id));
        self.emit(Op::Eval { ir }, out, DataType::Variant, id);
    }

    /// The objects a dynamic parse lays the keys it does not declare into, the record first: each object the tree
    /// holds, less those at or under a declared leaf or a new declared object, which the parse replaces; each new
    /// declared object; and each object above a declared name. A declared object, or one above a declared name, that
    /// is still a key of its parent's unclaimed fields is split from them first (`open_path`), so it keeps the keys an
    /// earlier step laid there, and the parse lays its own over them. A declared object the tree then does not hold is
    /// new, and closed where its type is; one the tree holds is closed where it has no unclaimed fields.
    fn parse_objects(
        &mut self,
        target: &str,
        leaves: &[DeclaredField],
        declared: &[(String, bool)],
        id: FunctionId,
    ) -> Vec<ParseObject> {
        let names: Vec<String> = leaves
            .iter()
            .map(|d| d.name.clone())
            .chain(declared.iter().map(|(o, _)| o.clone()))
            .collect();
        // The path to a declared object's unclaimed fields opens the object itself.
        let places = leaves
            .iter()
            .map(|d| Place::Leaf(d.name.clone()))
            .chain(declared.iter().map(|(o, _)| Place::Unclaimed(o.clone())));
        for place in places {
            self.open_path(&place.to_string(), id);
        }
        let new: Vec<&String> = declared
            .iter()
            .map(|(o, _)| o)
            .filter(|o| !matches!(self.syms.node(o), Some(Node::Object(_))))
            .collect();
        let closed = |n: &str| new.iter().any(|o| *o == n) && declared.iter().any(|(o, closed)| o == n && *closed);
        let replaced = |n: &str| {
            leaves.iter().any(|d| binding::at_or_under(n, &d.name)) || new.iter().any(|o| binding::at_or_under(n, o))
        };
        // The parse lays its keys over each object's column, so a key taken out of one is gone from it first.
        let within = |n: &str| binding::at_or_under(n, target);
        let kept: Vec<String> = std::iter::once(String::new())
            .chain(self.syms.root().objects().into_iter().map(|(name, _)| name))
            .filter(|name| within(name) && (!target.is_empty() || !self.syms.is_local(name)) && !replaced(name))
            .collect();
        for name in &kept {
            self.settle_unclaimed(name, id);
        }
        // An object the tree holds with no unclaimed fields is closed, and stays so. The record is not: a parse opens
        // it.
        let mut objects: Vec<(String, Option<SlotId>, bool)> = kept
            .into_iter()
            .map(|name| {
                let under = self.syms.object(&name).and_then(|o| o.unclaimed);
                let closed = under.is_none() && !name.is_empty();
                (name, under, closed)
            })
            .collect();
        // A variant leaf the parse makes an object of lays its keys under the parse's.
        let held = |n: &str| match self.syms.node(n) {
            Some(Node::Leaf(s)) if *self.syms.type_of(*s) == DataType::Variant => Some(*s),
            _ => None,
        };
        objects.extend(new.iter().map(|name| (name.to_string(), held(name), closed(name))));
        for at in names
            .iter()
            .flat_map(|name| tree::ancestors(name))
            .filter(|at| within(at))
        {
            // A leaf that holds nothing gives way to the object, as it does to any write under it.
            let open = match self.syms.node(at) {
                None => true,
                Some(Node::Leaf(s)) => *self.syms.type_of(*s) == DataType::Null,
                Some(Node::Object(_)) => false,
            };
            if open && !objects.iter().any(|(n, ..)| n == at) {
                objects.push((at.to_string(), None, false));
            }
        }
        objects
            .into_iter()
            .map(|(name, under, closed)| ParseObject {
                out: self.syms.alloc(
                    Place::Unclaimed(name.clone()).to_string(),
                    DataType::Variant,
                    Origin::Function(id),
                ),
                name: tree::key_under(target, &name).to_string(),
                under,
                closed,
                schema: None,
            })
            .collect()
    }

    /// What a loop body at `depth` assigned, as the loop's accumulators, each with its name: every place bound to a
    /// slot made since `first`, outside the loop variable `var` and less what `open_path` split ahead of the loop.
    fn accumulators(
        &self,
        before: &HashMap<Place, SlotId>,
        first: SlotId,
        depth: usize,
        var: Option<&str>,
    ) -> (Vec<String>, Vec<(Option<SlotId>, SlotId)>) {
        self.syms
            .rebound_since(before, first)
            .into_iter()
            .filter(|(place, _, _)| var.is_none_or(|v| tree::head(place.name()) != v))
            .filter(|(_, _, now)| !matches!(self.hoisted.get(now), Some(&d) if d <= depth))
            .map(|(place, then, now)| (place.to_string(), (then, now)))
            .unzip()
    }
}

/// The member of the unclaimed fields in `u` at `path`: a key, and a key under it at each dot.
fn member(u: SlotId, path: &str, span: Span) -> Ir {
    let unclaimed = Ir::new(DataType::Variant, span, IrKind::Field(u));
    path_under(unclaimed, "", tree::segments(path), span).expect("a variant has a member at every key")
}

/// `declared` with each object type lowered to its leaves, and the objects, parents before children, each with whether
/// it is closed.
fn lower_objects(declared: &[DeclaredField]) -> (Vec<DeclaredField>, Vec<(String, bool)>) {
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

/// The names `body`'s statements assign, nested blocks included.
fn assigned(body: &[Stmt], out: &mut Vec<String>) {
    Stmt::find_map::<()>(body, &|s| !matches!(s, Stmt::Function { .. }), &mut |s| {
        match s {
            Stmt::Assign { target: name, .. } | Stmt::IndexAssign { target: name, .. } | Stmt::Declare { name, .. } => {
                out.push(name.clone())
            }
            Stmt::Delete { names, .. } => out.extend(names.iter().map(|(n, _)| n.clone())),
            _ => {}
        }
        None
    });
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

impl Compiler<'_> {
    fn emit(&mut self, op: Op, out: SlotId, out_ty: DataType, function: FunctionId) {
        self.instrs.push(Instr::new(op, out, out_ty, None, function));
    }

    fn expr(&mut self, src: &str, f: FunctionId) -> Option<Ir> {
        let ast = match parse(src, Some(f)) {
            Ok(a) => a,
            Err(e) => {
                self.errors.push(e);
                return None;
            }
        };
        self.expr_ast(&ast, f)
    }

    /// `None` means an error was recorded.
    fn expr_ast(&mut self, ast: &Expr, f: FunctionId) -> Option<Ir> {
        match resolve(ast, &mut self.syms, &mut self.res) {
            Ok(ir) => Some(flatten(ir)),
            Err(mut e) => {
                e.function = Some(f);
                self.errors.push(e);
                None
            }
        }
    }

    /// Evaluate a `for`'s iterable into a temp slot; it must be statically `Array(_)`. `None` means an error was
    /// recorded.
    fn resolve_array_iterable(&mut self, iterable: &Expr, here: Here) -> Option<(SlotId, DataType)> {
        let Here { id, .. } = here;
        let iterable_ir = self.expr_ast(iterable, id)?;
        if let Err(mut e) = refuse_variant(&iterable_ir, iterable, &self.syms) {
            e.function = Some(id);
            self.errors.push(e);
            return None;
        }
        let DataType::Array(element_ty) = iterable_ir.ty.clone() else {
            self.errors.push(
                CompileError::new(
                    Some(id),
                    "`for...of` needs a literal array (e.g. `[1, 2, 3]`) or a field \
                     of a declared `Array` type — this is neither (a dynamically-typed \
                     field included: declare its type on the parser that produces it)",
                )
                .at(Some(iterable.span)),
            );
            return None;
        };
        let array_slot = self.syms.temp(iterable_ir.ty.clone(), Origin::Temp);
        self.computed(iterable_ir, array_slot, here);
        Some((array_slot, *element_ty))
    }

    /// `emit`, for an instruction computed ahead of the guarded expression that reads it: it runs on every row, and
    /// what it notes on a row outside `reach` is retracted after it (`plan::exec::retract_masked`).
    fn emit_under(&mut self, reach: Option<SlotId>, op: Op, out: SlotId, out_ty: DataType, f: FunctionId) {
        self.instrs.push(Instr::new(op, out, out_ty, reach, f));
    }

    /// What the record holds at `name`, which no step bound: the unclaimed fields of the deepest object on its path,
    /// and the member of them at the rest of `name`. `None` where there is none. A row a guard leaves keeps it.
    fn record_key(&self, name: &str, span: Span) -> Option<(SlotId, Ir)> {
        let (object, at, rest) = self.syms.deepest(name);
        let key = tree::segments(rest).next().unwrap_or_default();
        let u = object.unclaimed.filter(|u| !self.syms.is_null(*u))?;
        // A local's own object holds keys; the record's unclaimed fields hold none of a local's.
        let local = self.syms.is_local(name);
        let keyed = if local {
            !at.is_empty()
        } else {
            !tree::is_internal(name)
        };
        let held = keyed && self.syms.leaf_above(name).is_none() && !object.removed.iter().any(|k| *k == key);
        held.then(|| (u, member(u, rest, span)))
    }

    /// Whether `name` holds an array, bound itself or read as a declared struct's field: where `name[i] = x` writes a
    /// position.
    fn holds_array(&self, name: &str) -> bool {
        let ty = match self.syms.lookup(name) {
            Some(s) => self.syms.type_of(s).clone(),
            None => match member_ir(name, Span::default(), &self.syms) {
                Ok(Some(ir)) => ir.ty,
                _ => return false,
            },
        };
        matches!(ty, DataType::Array(_))
    }

    /// `name: type;` states a name's type once, before anything binds it. A name already bound has its value's type,
    /// and so does a path under it and a key an open object on its way may hold: `name: type = name` converts it. A
    /// declaration of the type a bound name holds restates it and does nothing, so a called pipeline may declare the
    /// fields it reads, which its caller binds. Any
    /// other name is a record key, which its parser declares. So a declaration in code is a compile error until a
    /// spread in code fills what it declares.
    fn declare(&mut self, name: &str, to: &DataType, id: FunctionId) {
        let message = if self.syms.is_local_itself(name) {
            local_declared(name)
        } else if name == tree::ROOT {
            "`$` is the record, which its parsers type".to_string()
        } else if let Some(node) = self.syms.node(name) {
            let held = node_type(&self.syms, node);
            if held == *to {
                return;
            }
            self.already(name, held, to)
        } else if let Some((above, slot)) = self.syms.leaf_above(name) {
            match self.syms.type_of(slot) {
                // `q.a: str` names `q: {a: str, ...}`.
                DataType::Variant => self.already(
                    above,
                    DataType::Variant,
                    &tree::nested(tree::object_keys(&name[above.len() + 1..]), to.clone(), true),
                ),
                t => format!("`{above}` is {} and has no fields", t.spell()),
            }
        } else {
            match self.syms.deepest(name) {
                (o, at, _) if !self.syms.no_keys(o) => {
                    let whose = if at.is_empty() {
                        "the record".to_string()
                    } else {
                        format!("`{at}`")
                    };
                    let to = to.spell();
                    format!("`{name}` may be a key of {whose}; to give it a type, write `{name}: {to} = {name}`")
                }
                (_, "", _) => {
                    // Nothing holds the name yet: it is null, of its type, until a value is assigned.
                    let null = typed_null(to, Span::default());
                    self.assign(name, &null, false, true, Here { guard: None, id });
                    return;
                }
                // `o.b: str` under `o: {a: i64}` names `o: {a: i64, b: str}`.
                (o, at, rest) => {
                    let held = node_type(&self.syms, &Node::Object(o.clone()));
                    let DataType::Struct(mut fields, open) = held.clone() else {
                        unreachable!("an object's type")
                    };
                    let key = tree::segments(rest).next().unwrap_or_default();
                    let below = tree::key_under(tree::head(rest), rest);
                    fields.push((
                        key.to_string(),
                        tree::nested(tree::object_keys(below), to.clone(), false),
                    ));
                    self.already(at, held, &DataType::Struct(fields, open))
                }
            }
        };
        self.err(Some(id), message);
    }

    /// Why `name`, bound and `held`, takes no declaration: `name: to = name as to` changes its type to `to`.
    fn already(&self, name: &str, held: DataType, to: &DataType) -> String {
        let (held_s, to_s) = (held.spell(), to.spell());
        format!(
            "`{name}` is already {held_s}; to change the type of `{name}` to {to_s}, write `{name}: {to_s} = {name} as {to_s}`"
        )
    }

    /// `target[key] = value`, with a key only the row knows, on an open object: on each row, the write `lay_key` says
    /// the key's path takes. A name nothing binds is an open object with nothing in it first.
    fn keyed_write(&mut self, target: &str, index: &Expr, value: &Expr, here: Here) {
        let Here { guard, id } = here;
        let (name, node) = self.syms.named(target);
        if let Some(e) = self.syms.write_refused(name) {
            self.err(Some(id), e.message);
            return;
        }
        if guard.is_some() || self.in_loop() {
            // The record may hold the key, which the write would hide on the rows it skips (Language).
            if name.is_empty() {
                return self.err(
                    Some(id),
                    "`$[key] = value` writes a key the record may hold, which a write inside an `if` or a loop would \
                     hide on the rows it skips; write it outside the `if` or the loop"
                        .to_string(),
                );
            }
            // A first write by key makes an open object with nothing in it: what a typing pass notes for the name.
            if node.is_none()
                && let Pass::Typing(typing) = &mut self.pass
                && !typing.iter().any(|(n, _)| n == name)
            {
                typing.push((
                    name.to_string(),
                    FirstWrite {
                        ty: DataType::Struct(Vec::new(), true),
                        declared: 0,
                    },
                ));
            }
        }
        match node {
            Some(Node::Leaf(slot)) => match self.syms.type_of(slot) {
                DataType::Variant => {
                    self.err(
                        Some(id),
                        format!(
                            "`{target}` {}",
                            variant_use(Some(&format!("`{target}: {{...}} = {target};`")))
                        ),
                    );
                    return;
                }
                t => {
                    let t = t.spell();
                    self.err(
                        Some(id),
                        format!("`{target}[key] = value` writes a key of an object or a position of an array, and `{target}` is {t}"),
                    );
                    return;
                }
            },
            None if !name.is_empty() => {
                // A first write names a type (Language), and `null` has none.
                if matches!(value.kind, ExprKind::Literal(Value::Null)) {
                    return self.err(
                        Some(id),
                        format!("`{target}` has no type: `null` is null; write `{target}: {{...}} = null` before it"),
                    );
                }
                self.open_empty(name, id)
            }
            _ => {}
        }
        let held = self.syms.object(name).expect("an object, made above where it was none");
        if held.unclaimed.is_none() {
            let (whose, way) = match name {
                "" => ("the record".to_string(), "a `json` parser opens it".to_string()),
                _ => (
                    format!("`{target}`"),
                    format!("change its type, `{target}: {{...}} = {target} as {{...}}`"),
                ),
            };
            self.err(
                Some(id),
                format!(
                    "`{target}[key] = value` writes a key only the row knows, and {whose} is closed: write a field by \
                     name, or {way}"
                ),
            );
            return;
        }
        let Some(key) = self.expr_ast(index, id) else {
            return;
        };
        if let Err(e) = object_key(&key, index, &self.syms) {
            self.err(Some(id), e.message);
            return;
        }
        let Some(value) = self.expr_ast(value, id) else {
            return;
        };
        let span = value.span;
        let (key, value) = (self.once(key, here), self.once(value, here));
        let object = match resolve(
            &Expr::new(span, ExprKind::Field(target.to_string())),
            &mut self.syms,
            &mut self.res,
        ) {
            Ok(ir) => ir,
            Err(e) => return self.err(Some(id), e.message),
        };
        // The value fits each field the key may name, as a declaration's does: coerced by the table, a row it does not
        // fit refused. A field holding nothing takes the value's type. An object takes it once, on the rows that name
        // it, into a slot named for it, and its leaves read from there.
        let mut fit = |path: &str, ty: &DataType, named: &Ir| {
            if value.ty == DataType::Null || *ty == DataType::Null {
                return Ok(value.clone());
            }
            // A pair the table lacks goes through a variant, which refuses each row the key names.
            let coerced = coerce_ir(value.clone(), ty, span)
                .or_else(|_| coerce_ir(coerce_ir(value.clone(), &DataType::Variant, span)?, ty, span))?;
            if !matches!(ty, DataType::Struct(..)) {
                return Ok(coerced);
            }
            let named = Ir::new(
                ty.clone(),
                span,
                IrKind::Ternary {
                    cond: Box::new(named.clone()),
                    then: Box::new(coerced),
                    else_: Box::new(Ir::new(DataType::Null, span, IrKind::Literal(Value::Null))),
                },
            );
            let slot = self.syms.alloc(tree::join(name, path), ty.clone(), Origin::Temp);
            Ok(self.computed(named, slot, here))
        };
        let laid = match lay_key(object, &key, &value, span, &mut fit) {
            Ok(laid) => laid,
            Err(e) => return self.err(Some(id), e.message),
        };
        let mut pieces = Vec::new();
        laid_pieces(name, laid, &mut pieces);
        for (place, ir) in pieces {
            // The record's own fields are the engine's, and no key names them.
            if name.is_empty() && tree::is_internal(tree::head(place.name())) {
                continue;
            }
            match place {
                Place::Leaf(leaf) => {
                    self.bind_writes(&leaf.clone(), vec![(Place::Leaf(leaf), Resolved::Ir(ir))], false, here)
                }
                place => self.bind_resolved(&place, Resolved::Ir(flatten(ir)), here),
            }
        }
    }

    /// Make `name` an open object with nothing in it: unclaimed fields bound to a column that holds none, so a loop
    /// has them to add to.
    fn open_empty(&mut self, name: &str, id: FunctionId) {
        self.open_path(name, id);
        self.syms.unbind(name);
        self.open_new(name, id);
    }

    /// `ir`, computed once into a slot of its own where it computes anything, for a caller that reads it more than
    /// once.
    fn once(&mut self, ir: Ir, here: Here) -> Ir {
        if matches!(ir.kind, IrKind::Field(_) | IrKind::Literal(_)) {
            return ir;
        }
        let slot = self.syms.temp(ir.ty.clone(), Origin::Temp);
        self.computed(ir, slot, here)
    }

    /// Computes `ir` under `here`'s guard into `slot`, a slot made for it, and returns a read of that slot.
    fn computed(&mut self, ir: Ir, slot: SlotId, here: Here) -> Ir {
        let (ty, span) = (ir.ty.clone(), ir.span);
        self.emit_under(here.guard, Op::Eval { ir }, slot, ty.clone(), here.id);
        Ir::new(ty, span, IrKind::Field(slot))
    }

    /// Warns of a condition, written `text`, that holds on every row or on none.
    fn note_constant(&mut self, ir: &Ir, text: &str, id: FunctionId) {
        if let Some(holds) = always(ir) {
            self.warn_at(id, ir.span, format!("`{}` is always {holds}", text.trim()));
        }
    }

    /// `ir` as a condition: `bool`, or null, which reads false. Anything else is a compile error naming `what`.
    fn condition(&mut self, ir: Ir, what: &str, id: FunctionId) -> Option<Ir> {
        if is_condition(&ir.ty) {
            return Some(ir);
        }
        self.err(
            Some(id),
            match &ir.ty {
                DataType::Variant => format!("{what} {}", variant_use(None)),
                other => format!("{what} must be bool, found {} (no truthiness)", other.spell()),
            },
        );
        None
    }

    /// Bind `target` to `value`: every `let`, assignment and `Eval` step lands here, and binds the places
    /// `plan::binding::writes` gives. Every place resolves before anything binds, so a place may read what the same
    /// assignment replaces.
    fn assign(&mut self, target: &str, value: &Expr, declares: bool, typed: bool, here: Here) {
        let Here { guard, id } = here;
        if let ExprKind::Call { name, args } = &value.kind
            && name == "Object.assign"
            && matches!(args.first().map(|a| &a.kind), Some(ExprKind::Field(p)) if p == target)
        {
            return self.object_assign(target, &args[1..], declares, typed, here);
        }
        if target == tree::ROOT {
            return self.assign_root(value, here);
        }
        // `move`'s write replaces what `to` held, whatever its type, as a Rename does.
        if let ExprKind::Field(from) = &value.kind
            && crate::expr::inline::user_names(from).starts_with(crate::expr::parse::MOVE_TEMP)
            && guard.is_none()
            && !self.in_loop()
            && self.syms.node(target).is_some()
        {
            self.delete(target, true, Here { guard: None, ..here });
        }
        // A `let` and `name: type = e` are the writes that give a name a type of their own.
        let typed = declares || typed;
        let (stated, written, time) = match &value.kind {
            ExprKind::Check { ty, value: v, time, .. } if typed => (Some(ty.clone()), &**v, time.as_ref()),
            _ => (None, value, None),
        };
        // A declaration of an object type converts a variant by spreading its keys into the object's fields.
        let parse = ParseCall::of(written).or_else(|| match (&stated, declares) {
            (Some(DataType::Struct(..)), false) => self.spread_of(written, time),
            _ => None,
        });
        // In a construct's typing pass, a first write of a name inside it, and every write to that name after, bind
        // the name afresh and note the type the writes blend to, or the one a declaration states (Language).
        // The engine's own names are not the construct's to type.
        if let Pass::Typing(typing) = &self.pass
            && !declares
            && (guard.is_some() || self.in_loop())
            && !self.syms.is_engine(target)
        {
            let tracked = typing.iter().position(|(n, _)| n == target);
            if tracked.is_some() || self.syms.node(target).is_none() {
                match &parse {
                    Some(call) => self.parse_write(target, call, stated.as_ref(), Here { guard: None, ..here }),
                    None => {
                        let Some(writes) = self.resolve_writes(target, value, id) else {
                            return;
                        };
                        self.bind_writes(target, writes, true, Here { guard: None, ..here });
                    }
                }
                return self.note_write(target, stated, self.bound_type(target));
            }
        }
        // A declaration types every row (Language): inside an `if` or a loop it declares a name of the
        // construct's own, never one bound outside.
        if typed && !declares && (guard.is_some() || self.in_loop()) && self.bound_outside(target) {
            let to = match &value.kind {
                ExprKind::Check { ty, .. } => ty.spell(),
                _ => "type".to_string(),
            };
            return self.err(
                Some(id),
                format!(
                    "`{target}: {to}` is inside an `if` or a loop, and a declaration types every row; write \
                     `{target}: {to} = {target} as {to};` before it, and `{target} = …` here"
                ),
            );
        }
        if let Some(call) = &parse {
            return self.parse_write(target, call, stated.as_ref(), here);
        }
        let Some(writes) = self.resolve_writes(target, value, id) else {
            return;
        };
        // A first write binds the name to its value's type (Language); `null` and `[]` have none. A `null`
        // over a key the record may hold takes that key out. A `let` is a first write, whatever it shadows.
        if (declares || self.syms.node(target).is_none())
            && let Some((place, ty)) = writes
                .iter()
                .filter(|(p, _)| matches!(p, Place::Leaf(_)))
                .map(|(p, r)| (p, self.resolved_ty(r)))
                .find(|(_, t)| holds_null(t))
            && !(ty == DataType::Null && self.record_key(target, Span::default()).is_some())
        {
            let whole = place.name() == target;
            if whole && let Some(untyped) = &mut self.untyped {
                let at = untyped.seen;
                untyped.seen += 1;
                match untyped.settled.get(&at).filter(|t| !holds_null(t)) {
                    // A round before found the type: the write declares it.
                    Some(ty) => {
                        let decl = Expr::new(
                            value.span,
                            ExprKind::Check {
                                ty: ty.clone(),
                                value: Box::new(value.clone()),
                                site: Site::Declaration(target.to_string()),
                                time: None,
                            },
                        );
                        return self.assign(target, &decl, declares, true, here);
                    }
                    None if !untyped.last => {
                        untyped
                            .found
                            .push((at, target.to_string(), self.syms.binding(target), ty));
                        return self.bind_writes(target, writes, declares, here);
                    }
                    None => {}
                }
            }
            let shown = describe_expr(value);
            // An expression with no short spelling is "the value".
            let (what, written) = match shown.as_str() {
                "the value" => (shown.clone(), "…".to_string()),
                _ => (format!("`{shown}`"), shown.clone()),
            };
            let message = if whole {
                format!(
                    "`{target}` has no type: {what} is {}; write `{target}: type = {written}`",
                    ty.spell()
                )
            } else {
                format!("`{place}` has no type in {what}; write `{target}: type = {written}`, naming its type")
            };
            self.err(Some(id), message);
            // Bound as null, which takes any write without a second report, so each line after reports only its own.
            if whole {
                self.syms
                    .bind_place(&Place::Leaf(target.to_string()), DataType::Null, Origin::Function(id));
            }
            return;
        }
        // A write to a name `settle` has not typed yet is taken as it is, and its type noted. A local of the same
        // name, opened inside or after, is another binding and types itself.
        if let Some(i) = self.untyped_found(target) {
            // A name that was written before this construct, but had no type when the construct began, takes at each
            // write here the blend of that write with the rows the write skips. Any other write's own type must meet
            // the type the name has. A write of a path under the name blends as any write does.
            let typed_here = self.untyped.as_ref().and_then(|u| u.entered.last()?.get(i).copied()) == Some(false);
            let own = match writes.as_slice() {
                [(Place::Leaf(n), r)] if n == target && !typed_here => Some(self.resolved_ty(r)),
                _ => None,
            };
            self.bind_writes(target, writes, declares, here);
            let now = own.unwrap_or_else(|| self.bound_type(target));
            let found = &mut self.untyped.as_mut().expect("checked above").found[i].3;
            // A write whose type cannot blend with the writes before it leaves the type as they made it, and is
            // refused when the step compiles again with that type.
            if let Some(t) = found.unify(&now) {
                *found = t;
            }
            return;
        }
        // An object written over an object replaces it, type and all, where the write reaches every row.
        let object = match writes.as_slice() {
            [(Place::Leaf(n), r)] if n == target => matches!(self.resolved_ty(r), DataType::Struct(..)),
            _ => true,
        };
        let replaces = object && guard.is_none() && !self.in_loop();
        let writes = match (typed, self.syms.node(target)) {
            (false, Some(Node::Object(_))) if replaces => writes,
            (false, Some(node)) => {
                let held = node_type(&self.syms, node);
                match self.keep_type(target, &held, writes, value, id) {
                    Some(writes) => writes,
                    None => return,
                }
            }
            _ => writes,
        };
        self.bind_writes(target, writes, declares, here);
    }

    /// `target = call` or `target: ty = call`, `call` a parse function's: the object it gives replaces `target`. A name
    /// bound outside the construct takes it only by a declaration, which binds the name afresh.
    fn parse_write(&mut self, target: &str, call: &ParseCall, ty: Option<&DataType>, here: Here) {
        let Here { id, .. } = here;
        if let Some(ty) = ty
            && !matches!(ty, DataType::Struct(..))
        {
            return self.err(
                Some(id),
                format!(
                    "`{}` gives an object, and `{target}` is declared {}",
                    call.name,
                    ty.spell()
                ),
            );
        }
        let mut input = None;
        if self.bound_outside(target) {
            if ty.is_none() {
                return self.err(
                    Some(id),
                    format!(
                        "`{target}` is bound, and `{}` writes an object its declaration types: write \
                         `{target}: {{...}} = …` to bind it afresh, or `Object.assign($, {}(…))` to write the record",
                        call.name, call.name
                    ),
                );
            }
            // The text is read before the name it may be is bound afresh: `q: {name: str} = q`.
            let Some(slot) = self.input_slot(call.input, here) else {
                return;
            };
            input = Some(slot);
            self.syms.unbind(target);
        }
        self.parse_call(
            call,
            input,
            Dest {
                target,
                ty,
                merge: target.is_empty(),
            },
            here,
        );
    }

    /// `e` as a spread of a variant, where it names one outside a loop: its keys on each row lay into an object's
    /// fields as a parse lays them, its datetimes read as `time` says.
    fn spread_of<'e>(&mut self, e: &'e Expr, time: Option<&'e TimeSource>) -> Option<ParseCall<'e>> {
        if self.in_loop() || !matches!(e.kind, ExprKind::Field(_)) {
            return None;
        }
        let ir = resolve(e, &mut self.syms, &mut self.res).ok()?;
        (ir.ty == DataType::Variant).then(|| ParseCall::variant(e, time))
    }

    /// `Object.assign(p, a, …)`, `p` a name or `$`: each source writes `p` in turn. A parse or a variant lays its keys
    /// over what `p` holds, typed by it, as a parse into the record does; any other source is `p = {...p, ...a} as T`,
    /// `T` the type `p` holds.
    fn object_assign(&mut self, target: &str, sources: &[Expr], declares: bool, typed: bool, here: Here) {
        let Here { guard, id } = here;
        let root = target == tree::ROOT;
        for source in sources {
            let call = ParseCall::of(source).or_else(|| self.spread_of(source, None));
            match (call, self.syms.node(target)) {
                (Some(call), _) if root => self.parse_call(
                    &call,
                    None,
                    Dest {
                        target: "",
                        ty: None,
                        merge: true,
                    },
                    here,
                ),
                (None, _) if root && (guard.is_some() || self.in_loop()) => self.assign_keys(source, here),
                (_, None) if !root => return self.err(Some(id), format!("`{target}` is not a field")),
                (_, Some(Node::Leaf(s))) if !root && *self.syms.type_of(*s) != DataType::Variant => {
                    let held = self.syms.type_of(*s).spell();
                    return self.err(Some(id), format!("a spread takes an object, not {held}"));
                }
                (Some(call), _) => {
                    // Typed by what `p` holds, open: it may hold keys after it.
                    let ty = self.syms.node(target).map(|n| shape(&self.syms, n, true));
                    let ty = ty.filter(|t| matches!(t, DataType::Struct(..)));
                    self.parse_call(
                        &call,
                        None,
                        Dest {
                            target,
                            ty: ty.as_ref(),
                            merge: true,
                        },
                        here,
                    );
                }
                (None, _) => {
                    let at = Expr::new(source.span, ExprKind::Field(target.to_string()));
                    let mut spread = Expr::new(source.span, ExprKind::Object(vec![(None, at), (None, source.clone())]));
                    // `p` may hold keys after it, on every row: types are the batch's.
                    if !root {
                        let ty = self.syms.node(target).map(|n| shape(&self.syms, n, true));
                        let value = Box::new(spread);
                        spread = Expr::new(
                            source.span,
                            ExprKind::Coerce {
                                ty: ty.expect("bound"),
                                value,
                            },
                        );
                    }
                    self.assign(target, &spread, declares, typed, here);
                }
            }
        }
    }

    /// `Object.assign($, source)` under a guard or in a loop: each key `source` is known to hold is a write of that
    /// field, so the rows the guard skips keep theirs. A source that may hold other keys is refused, since they would
    /// reach those rows.
    fn assign_keys(&mut self, source: &Expr, here: Here) {
        let Here { id, .. } = here;
        let field = |name: String| Expr::new(source.span, ExprKind::Field(name));
        let keys: Option<Vec<(String, Expr)>> = match &source.kind {
            ExprKind::Object(entries) => entries.iter().map(|(k, v)| Some((k.clone()?, v.clone()))).collect(),
            ExprKind::Field(name) => self.syms.object(name).filter(|o| self.syms.no_keys(o)).map(|o| {
                o.fields
                    .keys()
                    .map(|k| (tree::spell(k).into_owned(), field(tree::child(name, k))))
                    .collect()
            }),
            _ => None,
        };
        let Some(keys) = keys else {
            return self.unnamed_keys(source, id);
        };
        for (key, value) in keys {
            self.assign(&key, &value, false, false, here);
        }
    }

    /// Refuses a write of `source` into the record under a guard or in a loop: `source` may hold keys nothing names.
    fn unnamed_keys(&mut self, source: &Expr, id: FunctionId) {
        self.err(
            Some(id),
            format!(
                "`{e}` may hold keys nothing names, and they would reach the rows that skip this `if`, loop or \
                 `try`; write each key as `key = …`, or merge `{e}` outside it",
                e = describe_expr(source)
            ),
        );
    }

    /// In a construct's typing pass, notes a write of `target` to a value of type `now`, or a declaration of the type
    /// `stated`. The construct declares the name with the stated type if there is one, else the type its writes blend
    /// to.
    fn note_write(&mut self, target: &str, stated: Option<DataType>, now: DataType) {
        let Pass::Typing(typing) = &mut self.pass else {
            unreachable!("a typing pass")
        };
        let first = match typing.iter().position(|(n, _)| n == target) {
            Some(i) => &mut typing[i].1,
            None => {
                typing.push((
                    target.to_string(),
                    FirstWrite {
                        ty: DataType::Null,
                        declared: 0,
                    },
                ));
                &mut typing.last_mut().expect("just pushed").1
            }
        };
        match stated {
            Some(ty) => {
                first.ty = ty;
                first.declared += 1;
            }
            None if first.declared == 0 => first.ty = first.ty.unify(&now).unwrap_or(DataType::Variant),
            None => {}
        }
    }

    /// `$ = value`: `value` replaces the record. The engine's own `__` fields and the locals stay. Under a guard or in a
    /// loop it replaces the record on the rows it runs on, as any write does, and so it takes only a value whose keys
    /// are all known (`assign_keys`).
    fn assign_root(&mut self, value: &Expr, here: Here) {
        let Here { guard, id } = here;
        let blended = guard.is_some() || self.in_loop();
        // `$ = f(text)`: the text is read, the record goes, and the parse writes a new one.
        if let Some(call) = ParseCall::of(value) {
            if blended {
                return self.unnamed_keys(value, id);
            }
            let Some(input) = self.input_slot(call.input, Here { guard: None, ..here }) else {
                return;
            };
            self.replace(self.places_at(""), Here { guard: None, ..here });
            return self.parse_call(
                &call,
                Some(input),
                Dest {
                    target: "",
                    ty: None,
                    merge: true,
                },
                Here { guard: None, ..here },
            );
        }
        let Some(writes) = self.resolve_writes("", value, id) else {
            return;
        };
        let writes = self.split_objects(writes, here);
        // A literal has no keys nothing names, so it passes; it lays null over the record's unclaimed fields.
        let unnamed = |(p, r): &(Place, Resolved)| {
            *p == Place::Unclaimed(String::new())
                && !matches!(r, Resolved::Ir(ir) if matches!(ir.kind, IrKind::Literal(Value::Null)))
        };
        if blended && writes.iter().any(unnamed) {
            return self.unnamed_keys(value, id);
        }
        if let [(Place::Leaf(n), r)] = writes.as_slice()
            && n.is_empty()
        {
            let (e, ty) = (describe_expr(value), self.resolved_ty(r).spell());
            return self.err(
                Some(id),
                format!("`$` is the record, an object, and `{e}` is {ty}; write `r: {{...}} = {e}; $ = r;`"),
            );
        }
        // A local and a field of the record cannot share a name.
        if let Some((p, _)) = writes.iter().find(|(p, _)| self.syms.names_a_local(p.name())) {
            let local = tree::head(p.name());
            return self.err(
                Some(id),
                format!(
                    "`$ = …` writes the field `{local}`, and `{local}` is a local here; give the local another name"
                ),
            );
        }
        let writes: Vec<(Place, Resolved)> = writes
            .into_iter()
            .filter(|(p, _)| !tree::is_internal(tree::head(p.name())))
            .collect();
        // In a construct's typing pass, a field the record first takes here is noted, as any first write is, so the
        // construct declares it ahead, from the record's key, and a row that skips the write keeps the value it had.
        if matches!(self.pass, Pass::Typing(_)) && blended {
            for (place, r) in &writes {
                let Place::Leaf(name) = place else { continue };
                let tracked = matches!(&self.pass, Pass::Typing(t) if t.iter().any(|(n, _)| n == name));
                if tracked || self.syms.node(name).is_none() {
                    let ty = self.resolved_ty(r);
                    self.note_write(name, None, ty);
                }
            }
        }
        self.bind_writes("", writes, false, here);
    }

    /// Whether `name` is bound outside the construct being compiled: a bound name is, unless it is a local the block
    /// opened or a name the construct declared ahead of itself.
    fn bound_outside(&self, name: &str) -> bool {
        let mark = self.scope_marks.last().copied().unwrap_or(0);
        self.syms.node(name).is_some()
            && self.syms.local_index(name).is_none_or(|i| i < mark)
            && !matches!(&self.pass, Pass::Compiling { declared, .. } if declared.iter().any(|n| n == name))
    }

    /// `writes` to `target`, a bound name that `held` types, each coerced to the type it keeps (Language).
    /// One write of the whole is coerced as `keep_ir` says; a literal or a copied object writes pieces, each a place
    /// `held` has, coerced to its leaf's type, and no place of `held` is left out. Anything else is a compile error
    /// naming the way out. `None` means an error was recorded.
    fn keep_type(
        &mut self,
        target: &str,
        held: &DataType,
        writes: Vec<(Place, Resolved)>,
        value: &Expr,
        id: FunctionId,
    ) -> Option<Vec<(Place, Resolved)>> {
        // A name an earlier error left untyped takes the write without a second report.
        if *held == DataType::Null {
            return Some(writes);
        }
        if let [(Place::Leaf(n), _)] = writes.as_slice()
            && n == target
        {
            let (place, r) = writes.into_iter().next()?;
            // Null over an object takes its leaves out (Language); a guarded one nulls them on its rows.
            if matches!(held, DataType::Struct(..)) && self.resolved_ty(&r) == DataType::Null {
                return Some(vec![(place, r)]);
            }
            return match keep_ir(target, value, self.resolved_ir(r), held) {
                Ok(ir) => Some(vec![(place, Resolved::Ir(ir))]),
                Err(message) => {
                    self.err(Some(id), message);
                    None
                }
            };
        }
        let fits = writes.iter().all(|(place, _)| match place {
            Place::Leaf(p) => matches!(self.syms.node(p), Some(Node::Leaf(_))),
            Place::Unclaimed(p) => self.syms.object(p).is_some_and(|o| o.unclaimed.is_some()),
        }) && self
            .places_at(target)
            .iter()
            .all(|p| writes.iter().any(|(w, _)| w == p));
        if !fits {
            // The pieces are not the shape held: the value, whole, is converted to it, as any value is.
            let ir = match resolve(value, &mut self.syms, &mut self.res) {
                Ok(ir) => ir,
                Err(e) => {
                    self.errors.push(e);
                    return None;
                }
            };
            return match keep_ir(target, value, ir, held) {
                Ok(ir) => Some(vec![(Place::Leaf(target.to_string()), Resolved::Ir(ir))]),
                Err(message) => {
                    self.err(Some(id), message);
                    None
                }
            };
        }
        let mut out = Vec::with_capacity(writes.len());
        for (place, r) in writes {
            let Place::Leaf(p) = &place else {
                out.push((place, r));
                continue;
            };
            let Some(Node::Leaf(leaf)) = self.syms.node(p) else {
                unreachable!("a leaf, checked above")
            };
            let leaf_ty = self.syms.type_of(*leaf).clone();
            let Ok(ir) = keep_ir(p, value, self.resolved_ir(r), &leaf_ty) else {
                // The whole value, named, is the way out.
                let from = match resolve(value, &mut self.syms, &mut self.res) {
                    Ok(ir) => ir.ty,
                    Err(_) => DataType::Struct(vec![], false),
                };
                self.err(Some(id), type_kept(target, value, &from, held));
                return None;
            };
            out.push((place, Resolved::Ir(ir)));
        }
        Some(out)
    }

    /// `r` as an `Ir`.
    fn resolved_ir(&self, r: Resolved) -> Ir {
        match r {
            Resolved::Slot(s) => Ir::new(self.syms.type_of(s).clone(), Span::default(), IrKind::Field(s)),
            Resolved::Unclaimed(s, removed) => unclaimed_ir(s, &removed, Span::default()),
            Resolved::Ir(ir) => ir,
        }
    }

    /// What binding `target` to `value` writes, each place with what fills it, resolved against the tree as it
    /// stands. `None` means an error was recorded, and each place is bound already so a later read does not report
    /// again.
    fn resolve_writes(&mut self, target: &str, value: &Expr, id: FunctionId) -> Option<Vec<(Place, Resolved)>> {
        // A copy shares the slot it reads, so no expression reads it.
        fn copied<'e>(value: &'e Expr, out: &mut Vec<&'e str>) {
            match &value.kind {
                ExprKind::Field(name) => out.push(name),
                ExprKind::Object(entries) => entries.iter().for_each(|(_, v)| copied(v, out)),
                _ => {}
            }
        }
        let mut names = Vec::new();
        copied(value, &mut names);
        names.into_iter().for_each(|n| self.syms.note_read(n));
        let writes = match binding::writes(target, value, &self.syms) {
            Ok(writes) => writes,
            Err(message) => {
                self.err(Some(id), message);
                return None;
            }
        };
        let mut resolved: Vec<(Place, Resolved)> = Vec::with_capacity(writes.len());
        for (place, source) in &writes {
            let Some(r) = self.resolve_source(source, id) else {
                // Reported already. A failed write has a type but no value. Each place binds as the type its write
                // declares, else the type its name already has, else the type an `as` gives, else null, so a later
                // read does not report again.
                for (place, source) in &writes {
                    let kind = match source {
                        Source::Expr(e) => Some(&e.kind),
                        _ => None,
                    };
                    let held = self.syms.lookup(place.name()).map(|s| self.syms.type_of(s).clone());
                    let ty = match (place, kind, held) {
                        (Place::Unclaimed(_), ..) => DataType::Variant,
                        (_, Some(ExprKind::Check { ty, .. }), _) => ty.clone(),
                        (.., Some(held)) => held,
                        (_, Some(ExprKind::Coerce { ty, .. }), _) => ty.clone(),
                        _ => DataType::Null,
                    };
                    self.syms.bind_place(place, ty, Origin::Function(id));
                }
                return None;
            };
            resolved.push((place.clone(), r));
        }
        Some(resolved)
    }

    /// Notes the names `value` lists where `name`, which it is written to, is a `ColumnList`, and refuses any value but a
    /// list written out in the code. `None` is a value only a row knows.
    fn note_listed_columns(&mut self, name: &str, value: Option<&Resolved>, id: FunctionId) {
        let Some(list) = ColumnList::ALL.into_iter().find(|list| list.field() == name) else {
            return;
        };
        let texts = DataType::Array(Box::new(DataType::Str));
        let mut kind = match value {
            Some(Resolved::Ir(ir)) if ir.ty.unify(&texts) == Some(texts) => Some(&ir.kind),
            _ => None,
        };
        // A declaration converts its value to the type it names.
        while let Some(IrKind::Coerce { value, .. }) = kind {
            kind = Some(&value.kind);
        }
        let names: Option<Vec<_>> = match kind {
            Some(IrKind::Literal(Value::Null)) => Some(Vec::new()),
            Some(IrKind::Array(items)) => (items.iter())
                .map(|item| match &item.kind {
                    IrKind::Literal(Value::Str(name)) => Some((id, list, name.clone())),
                    _ => None,
                })
                .collect(),
            _ => None,
        };
        match names {
            Some(names) => self.listed_columns.extend(names),
            None => self.err(
                Some(id),
                format!("`{name}` takes a list of field names written in quotes, such as `[\"src_ip\", \"dst_ip\"]`"),
            ),
        }
    }

    /// Notes `value` as a column's description where `name`, the field written, is in `__destination.columnDescriptions`,
    /// and refuses any value but text written out in the code. `None` is a value only a row knows.
    fn note_column_description(&mut self, name: &str, value: Option<&Resolved>, id: FunctionId) {
        if !name.starts_with(COLUMN_DESCRIPTIONS) {
            return;
        }
        match value {
            Some(Resolved::Ir(ir)) if matches!(ir.kind, IrKind::Literal(Value::Null)) => {
                self.column_descriptions.remove(name);
            }
            Some(Resolved::Ir(Ir {
                kind: IrKind::Literal(Value::Str(text)),
                ..
            })) if name != COLUMN_DESCRIPTIONS => {
                self.column_descriptions.insert(name.to_string(), (id, text.clone()));
            }
            _ => self.err(
                Some(id),
                format!("`{COLUMN_DESCRIPTIONS}` takes text written in quotes for each field, such as `{{ user: \"Who signed in\" }}`"),
            ),
        }
    }

    /// What `source` fills a slot with: a copy is the slot it copies, and anything else what `resolve::source_ir`
    /// computes. `None` means an error was recorded.
    fn resolve_source(&mut self, source: &Source, id: FunctionId) -> Option<Resolved> {
        Some(match source {
            Source::Slot(s) => Resolved::Slot(*s),
            Source::Unclaimed(s, removed) if removed.is_empty() => Resolved::Slot(*s),
            Source::Unclaimed(s, removed) => Resolved::Unclaimed(*s, removed.clone()),
            _ => match source_ir(source, &mut self.syms, &mut self.res) {
                Ok(ir) => Resolved::Ir(flatten(ir)),
                Err(mut e) => {
                    e.function = Some(id);
                    self.errors.push(e);
                    return None;
                }
            },
        })
    }

    fn resolved_ty(&self, r: &Resolved) -> DataType {
        match r {
            Resolved::Slot(s) => self.syms.type_of(*s).clone(),
            Resolved::Unclaimed(..) => DataType::Variant,
            Resolved::Ir(ir) => ir.ty.clone(),
        }
    }

    /// Bind `target` to `writes`, each a place at or under it with what fills it. Everything else at or under `target`
    /// is replaced. A `let` (`declares`) puts the name's own binding from before it out of reach instead, for its
    /// scope to put back when the block ends.
    fn bind_writes(&mut self, target: &str, writes: Vec<(Place, Resolved)>, declares: bool, here: Here) {
        let Here { guard, id } = here;
        if let Some(unwritten) = &mut self.syms.unwritten {
            let written: Vec<String> = writes.iter().map(|(p, _)| p.to_string()).collect();
            unwritten.retain(|u| !tree::overlaps(u, target) && !written.iter().any(|w| tree::overlaps(u, w)));
        }
        let blended = guard.is_some() || self.in_loop();
        let mut writes = self.split_objects(writes, here);
        // `null` over an object nulls its leaves and unclaimed fields, and the name stays the object it was, each leaf
        // at its type, so a later read of the whole object still has one.
        let nulled = !declares
            && matches!(writes.as_slice(), [(Place::Leaf(n), r)] if n == target && self.resolved_ty(r) == DataType::Null);
        if let (true, Some(Node::Object(o))) = (nulled, self.syms.node(target)) {
            let null = |ty: &DataType| Resolved::Ir(Ir::new(ty.clone(), Span::default(), IrKind::Literal(Value::Null)));
            writes = (o.places().into_iter())
                .map(|(p, slot)| (p.under(target), null(self.syms.type_of(slot))))
                .collect();
        }
        for (place, value) in &writes {
            self.note_listed_columns(place.name(), Some(value), id);
            self.note_column_description(place.name(), Some(value), id);
        }
        let writes = self.staged(writes, here);
        if declares {
            self.syms.unbind(target);
        } else if !self.check_shape(target, &writes, blended, id) {
            return;
        }
        self.open_path(target, id);
        let replaced: Vec<Place> = self
            .places_at(target)
            .into_iter()
            .filter(|p| writes.iter().all(|(w, _)| w != p))
            .collect();
        self.replace(replaced, here);
        let empty = writes.is_empty();
        // Each prior is read before anything binds: the places are distinct, and `replace` leaves the written ones.
        for (place, r) in writes {
            self.bind_resolved(&place, r, here);
        }
        // `{}` is an object with nothing in it, open where a write builds it on every row.
        match empty {
            true if guard.is_none() && !self.in_loop() => self.open_new(target, id),
            true => self.syms.make_object(target),
            false => {}
        }
    }

    /// `writes` with every leaf that would hold an object split into that object's leaves and unclaimed fields: no
    /// leaf holds an object (Language). A value its pieces would each compute is computed once, into a slot of
    /// its own.
    fn split_objects(&mut self, writes: Vec<(Place, Resolved)>, here: Here) -> Vec<(Place, Resolved)> {
        let mut out = Vec::with_capacity(writes.len());
        for (place, r) in writes {
            let ty = self.resolved_ty(&r);
            let (Place::Leaf(name), DataType::Struct(..)) = (&place, &ty) else {
                out.push((place, r));
                continue;
            };
            let pieces = match r {
                // An object built of its pieces binds each piece where it goes: a piece that reads a slot shares that
                // slot, as a copy does, and no row builds the whole object.
                Resolved::Ir(ir) if matches!(ir.kind, IrKind::Object { .. }) => {
                    let mut laid = Vec::new();
                    laid_pieces(name, ir, &mut laid);
                    let laid = (laid.into_iter())
                        .map(|(place, ir)| match ir.kind {
                            IrKind::Field(s) => (place, Resolved::Slot(s)),
                            _ => (place, Resolved::Ir(ir)),
                        })
                        .collect();
                    out.extend(self.split_objects(laid, here));
                    continue;
                }
                Resolved::Slot(s) => split_struct(name, &Ir::new(ty, Span::default(), IrKind::Field(s))),
                Resolved::Ir(ir) if matches!(ir.kind, IrKind::Field(_)) => split_struct(name, &ir),
                Resolved::Unclaimed(..) => unreachable!("unclaimed fields are a variant, matched above"),
                Resolved::Ir(ir) => {
                    // The pieces the value itself makes: what it is built from says whether it carries unclaimed
                    // fields.
                    let shape: HashSet<Place> = split_struct(name, &ir).into_iter().map(|(p, _)| p).collect();
                    let slot = self.syms.alloc(name.clone(), ty, Origin::Temp);
                    split_struct(name, &self.computed(ir, slot, here))
                        .into_iter()
                        .filter(|(p, _)| shape.contains(p))
                        .collect()
                }
            };
            out.extend(pieces.into_iter().map(|(p, ir)| (p, Resolved::Ir(ir))));
        }
        out
    }

    /// Returns `writes` with each value that may fail computed into a slot first, where a `try` is open, so a row whose
    /// value fails leaves the `try`'s body before anything is written there.
    fn staged(&mut self, writes: Vec<(Place, Resolved)>, here: Here) -> Vec<(Place, Resolved)> {
        if self.tries == 0 {
            return writes;
        }
        (writes.into_iter())
            .map(|(place, r)| match r {
                Resolved::Ir(ir) if !matches!(ir.kind, IrKind::Field(_) | IrKind::Literal(_)) => {
                    let slot = self.syms.alloc(place.name().to_string(), ir.ty.clone(), Origin::Temp);
                    (place, Resolved::Ir(self.computed(ir, slot, here)))
                }
                r => (place, r),
            })
            .collect()
    }

    /// Every place at or under `name` the tree holds.
    fn places_at(&self, name: &str) -> Vec<Place> {
        match self.syms.named(name) {
            (name, Some(Node::Leaf(_))) => vec![Place::Leaf(name.to_string())],
            (name, Some(Node::Object(o))) => o.places().into_iter().map(|(p, _)| p.under(name)).collect(),
            (_, None) => Vec::new(),
        }
    }

    /// Whether the tree lets `target` take `writes`. A leaf above it that holds a value refuses it. So does a write
    /// that makes a leaf an object, or an object a leaf, where the old one stands on the rows a guard or a loop trip
    /// leaves (`blended`): a name is a value or an object on every row.
    fn check_shape(&mut self, target: &str, writes: &[(Place, Resolved)], blended: bool, id: FunctionId) -> bool {
        if let Some(e) = self.syms.write_refused(target) {
            self.err(Some(id), e.message);
            return false;
        }
        if !blended {
            return true;
        }
        // A place that is an object now, or one under a value, at any depth under the target.
        let holds_value = |s: SlotId| *self.syms.type_of(s) != DataType::Null;
        let changed = writes.iter().find_map(|(place, _)| {
            if let (Place::Leaf(n), Some(Node::Object(_))) = (place, self.syms.node(place.name())) {
                return Some((n.clone(), "an object"));
            }
            if let (Place::Unclaimed(n), Some(Node::Leaf(s))) = (place, self.syms.node(place.name())) {
                return holds_value(*s).then(|| (n.clone(), "a value"));
            }
            let (above, s) = self.syms.leaf_above(place.name())?;
            (binding::at_or_under(above, target) && holds_value(s)).then(|| (above.to_string(), "a value"))
        });
        let Some((name, now)) = changed else {
            return true;
        };
        self.err(
            Some(id),
            format!(
                "`{name}` is {now} here, and this write under a guard or in a loop would change that only on the \
                 rows it runs on: a name is a value or an object on every row. Assign `{name}` outside the guard or \
                 loop, or write the fields under it."
            ),
        );
        false
    }

    /// Bind `place` to what `r` fills it with. An unguarded copy outside a loop shares the slot.
    fn bind_resolved(&mut self, place: &Place, r: Resolved, here: Here) {
        let Here { guard, id } = here;
        let ir = match r {
            Resolved::Slot(s) if guard.is_none() && !self.in_loop() => {
                self.syms.put_place(place, s);
                let made = self.syms.origins.len();
                self.syms.aliases.push((s, place.name().to_string(), made, id));
                return;
            }
            Resolved::Unclaimed(s, removed)
                if guard.is_none() && !self.in_loop() && matches!(place, Place::Unclaimed(_)) =>
            {
                self.syms.put_unclaimed(place.name(), s, &removed);
                return;
            }
            r => self.resolved_ir(r),
        };
        // A write of null, or of a copy of what is null on every row, leaves its target null on every row, under any
        // guard, if nothing or only null was there before.
        let null = match ir.kind {
            IrKind::Literal(Value::Null) => true,
            IrKind::Field(s) => self.syms.is_null(s),
            _ => false,
        } && self.syms.slot_of(place).is_none_or(|s| self.syms.is_null(s));
        // Under a guard the write is `guard ? value : prior`, an unbound prior being null.
        let ir = match guard {
            None => ir,
            Some(g) => {
                let prior = match (place, self.syms.slot_of(place)) {
                    (Place::Unclaimed(name), Some(s)) => unclaimed_ir(s, self.syms.removed(name), ir.span),
                    (_, Some(s)) => Ir::new(self.syms.type_of(s).clone(), ir.span, IrKind::Field(s)),
                    (_, None) => Ir::new(DataType::Null, ir.span, IrKind::Literal(Value::Null)),
                };
                let cond = Ir::new(DataType::Bool, ir.span, IrKind::Field(g));
                let Some(ir) = self.blended(blend(Some(cond), ir, prior)) else {
                    return;
                };
                ir
            }
        };
        let ty = match place {
            Place::Unclaimed(_) => DataType::Variant,
            Place::Leaf(_) => ir.ty.clone(),
        };
        let out = self.syms.bind_place(place, ty.clone(), Origin::Function(id));
        if null {
            self.syms.note_null(out);
        }
        self.emit(Op::Eval { ir }, out, ty, id);
    }

    /// Replace each of `places`, bound before a write that does not bind it again: unbound, or null where a guard or a
    /// loop trip leaves the old value standing elsewhere.
    fn replace(&mut self, places: Vec<Place>, here: Here) {
        let Here { guard, .. } = here;
        for place in places {
            if guard.is_none() && !self.in_loop() {
                self.syms.unbind_place(&place);
                continue;
            }
            // A cleared leaf keeps its type and holds null on these rows, so a loop's accumulator keeps one type across
            // its trips.
            let ty = match place {
                Place::Unclaimed(_) => DataType::Variant,
                Place::Leaf(_) => (self.syms.slot_of(&place)).map_or(DataType::Null, |s| self.syms.type_of(s).clone()),
            };
            let null = Ir::new(ty, Span::default(), IrKind::Literal(Value::Null));
            self.bind_resolved(&place, Resolved::Ir(null), here);
        }
    }

    /// Parse `in_slot` as `call` says into `dest`, once the call is checked against its input and the target: each
    /// field the parser declares, a name under the target, is a write of its name under `here`'s guard, and a dynamic
    /// parse lays every other key into the unclaimed fields of the deepest object at its name. A parse that merges,
    /// into the record or by `Object.assign` into a name, leaves a key the row lacks alone: what was bound there, or
    /// else the record's key, converted to the declared type. Any other parse into a name replaces it, and the name is
    /// unbound before.
    fn parse_into(&mut self, call: &ParseCall, in_slot: SlotId, dest: Dest, here: Here) {
        let Dest { target, ty, merge } = dest;
        let Here { guard, id } = here;
        let chosen = std::mem::take(&mut self.chosen);
        let (kind, matcher) = match call.kind(self.grok_patterns) {
            Ok(k) => k,
            Err(message) => return self.err(Some(id), message),
        };
        match self.syms.type_of(in_slot) {
            DataType::Variant if kind == ParserKind::Variant => {}
            // Bytes are not text until a `decode` says how to read them.
            DataType::Str | DataType::Null => {}
            DataType::Variant => {
                let named = match &call.input.kind {
                    ExprKind::Field(name) => undeclared_use(name, &format!("`{name}: str = {name};`"), &self.syms),
                    _ => None,
                };
                let message = named.unwrap_or_else(|| format!("`{}` {}", describe_expr(call.input), variant_use(None)));
                return self.err(Some(id), message);
            }
            t => {
                let mut message = format!(
                    "`{}` parses text, and `{}` is {}",
                    call.name,
                    describe_expr(call.input),
                    t.spell()
                );
                if *t == DataType::Bytes {
                    message.push_str(", which `decode(value, encoding)` reads as text");
                }
                return self.err(Some(id), message);
            }
        }
        let keys = matcher_keys(&kind, &matcher);
        for name in chosen {
            if !keys.iter().flatten().any(|(k, _)| *k == name) {
                self.warn(
                    id,
                    format!("no pattern captures `{name}`, so this step never writes it"),
                );
            }
        }
        if self.writes_a_local(target, keys.iter().flatten().map(|(k, _)| k), id) {
            return;
        }
        let formats = match call.formats() {
            Ok(f) => f,
            Err(message) => return self.err(Some(id), message),
        };
        let declared = self.parse_fields(target, &kind, keys, ty);
        // A name is a value or an object, so a parser declares one or the other.
        for d in &declared {
            if let Some(e) = declared.iter().find(|e| binding::is_under(&e.name, &d.name)) {
                self.err(
                    Some(id),
                    format!(
                        "`{}` and `{}` are both declared, and a name is a value or an object, not both: \
                         declare `{}` as an object type, or only the fields under it",
                        d.name, e.name, d.name
                    ),
                );
                return;
            }
        }

        // A dynamic parser's declared object is its leaves and its unclaimed fields: each leaf is a field the
        // parse writes, and the object takes the keys under its name that no leaf takes.
        let (mut leaves, declared_objects) = match kind.is_dynamic() {
            true => lower_objects(&declared),
            false => (declared, Vec::new()),
        };
        let fields = leaves.iter_mut().map(|d| (d.name.as_str(), &d.ty, &mut d.time_source));
        if let Err(message) = read_formats(target, formats, fields) {
            return self.err(Some(id), message);
        }

        // Every declared field gets a slot of its declared type, whether or not anything reads it.
        //
        // A key the parse does not find leaves the name's value alone (Language): what an earlier step
        // bound there, or else the record's key, coerced to the declared type. So a field with a prior stages
        // into its own slot, and its name takes `parsed ?? prior`. A parser skips a row its guard masks
        // (`Op::Call::guard`), so there the blend keeps the prior.
        if merge {
            self.note_first_writes(leaves.iter().map(|d| (d.name.clone(), d.ty.clone())), guard);
        }
        let mut fields: Vec<Output> = Vec::new();
        let mut priors: Vec<Option<Ir>> = Vec::new();
        for d in &leaves {
            let prior = match merge {
                true => self.prior(&d.name, &d.ty),
                false => None,
            };
            // Named for the field, so an exception it records cites the field.
            let slot = self.syms.alloc(d.name.clone(), d.ty.clone(), Origin::Function(id));
            fields.push(Output {
                name: tree::key_under(target, &d.name).to_string(),
                slot,
                ty: d.ty.clone(),
                time_source: d.time_source.clone(),
            });
            priors.push(prior);
        }

        let objects = match (kind.is_dynamic(), merge) {
            (false, _) => Vec::new(),
            (true, true) => self.parse_objects(target, &leaves, &declared_objects, id),
            // The target and each object under it are new.
            (true, false) => declared_objects
                .iter()
                .map(|(o, closed)| ParseObject {
                    name: tree::key_under(target, o).to_string(),
                    under: None,
                    out: self.syms.alloc(
                        Place::Unclaimed(o.clone()).to_string(),
                        DataType::Variant,
                        Origin::Function(id),
                    ),
                    closed: *closed,
                    schema: None,
                })
                .collect(),
        };
        let mut objects = objects;
        if matches!(
            kind,
            ParserKind::Json { .. } | ParserKind::KeyValue(_) | ParserKind::Cef { .. } | ParserKind::Xml { .. }
        ) && let Some(o) = objects.iter_mut().find(|o| o.name.is_empty())
        {
            o.schema = self.schema_keys(target).map(std::sync::Arc::new);
        }
        // A declared object the tree does not hold is new, and replaces what held its name, as each object a parse
        // into a name writes does.
        let new: Vec<&String> = declared_objects
            .iter()
            .map(|(o, _)| o)
            .filter(|o| !merge || !matches!(self.syms.node(o), Some(Node::Object(_))))
            .collect();
        let parsed: Vec<(String, SlotId)> = leaves
            .iter()
            .zip(&fields)
            .map(|(d, f)| (d.name.clone(), f.slot))
            .collect();
        let out = self.syms.temp(DataType::Bool, Origin::Temp);
        self.emit(
            Op::Call {
                input: in_slot,
                guard,
                outputs: fields,
                call: Call::Parse {
                    kind,
                    matcher,
                    objects: objects.clone(),
                },
            },
            out,
            DataType::Bool,
            id,
        );

        // Each object the parse laid keys into holds them now, on the rows the parse succeeds on. Binding an object
        // for the first time writes it: its unclaimed fields and those of each object under it.
        let named: Vec<(String, &ParseObject)> = objects.iter().map(|o| (tree::join(target, &o.name), o)).collect();
        for (name, o) in named.iter().filter(|(n, _)| !new.contains(&n)) {
            // The parse runs before a row it fails on leaves the `try`'s guard, so that row has laid its keys in the
            // object by then: they go back to what the object held before, as a write whose value fails does not
            // happen. Outside a `try` the guard is the step's own, and the parser keeps the object as it was on the rows
            // the guard leaves out.
            match self.tries > 0 {
                true => self.bind_resolved(&Place::Unclaimed(name.clone()), Resolved::Slot(o.out), here),
                false => self.syms.set_unclaimed(name, Some(o.out)),
            }
        }
        for name in new.iter().filter(|o| !new.iter().any(|p| binding::is_under(o, p))) {
            let write = named
                .iter()
                .filter(|(n, _)| binding::at_or_under(n, name))
                .map(|(n, o)| (Place::Unclaimed(n.clone()), Resolved::Slot(o.out)))
                .collect();
            self.bind_writes(name, write, false, here);
        }
        // Each field is a write of its name, under the guard.
        for ((name, slot), prior) in parsed.into_iter().zip(priors) {
            if !self.write_over(&name, slot, prior, here) {
                return;
            }
        }
        // A closed declared object has no unclaimed fields: the parse dropped each key it had there.
        for (name, _) in named.iter().filter(|(_, o)| o.closed) {
            self.syms.set_unclaimed(name, None);
        }
    }

    /// In a construct's typing pass, note each of `names` a parse or a lookup into the record writes first inside the
    /// construct, at its type, so the construct declares it ahead of itself from the record's key (Language).
    fn note_first_writes(&mut self, names: impl Iterator<Item = (String, DataType)>, guard: Option<SlotId>) {
        if (guard.is_none() && !self.in_loop()) || !matches!(self.pass, Pass::Typing(_)) {
            return;
        }
        let unbound: Vec<(String, DataType)> = names.filter(|(n, _)| self.syms.node(n).is_none()).collect();
        for (name, ty) in unbound {
            self.note_write(&name, None, ty);
        }
    }

    /// What the record's `name` holds before a parse or a lookup writes it, for a row the write finds no key on: what
    /// was bound there, or else the record's key, converted to `ty`.
    fn prior(&self, name: &str, ty: &DataType) -> Option<Ir> {
        let span = Span::default();
        match self.syms.lookup(name) {
            Some(s) if self.syms.is_null(s) => None,
            Some(s) => Some(Ir::new(self.syms.type_of(s).clone(), span, IrKind::Field(s))),
            None if self.syms.node(name).is_none() => self
                .record_key(name, span)
                .map(|(_, key)| crate::plan::resolve::coerce_ir(key, ty, span).expect("a variant coerces")),
            None => None,
        }
    }

    /// `try { body } catch (var: kinds) { catch } ... finally { finally }` under `here`'s guard. The body is a region a
    /// exception leaves (Language); each `catch` runs on the rows holding one of its `kinds`, every kind a `try`
    /// catches where none is named, after their exceptions are cleared, with `var.kind` the first such kind and
    /// `var.message` their text. A row's other exceptions go back on it after the `catch`, in a `try` of their own that
    /// the next `catch` takes, and past the last as if no `catch` had taken them. The `finally` runs on every row that
    /// entered the `try`, whatever left it.
    fn try_catch(&mut self, body: &[Stmt], catches: &[Catch], finally: &[Stmt], here: Here) {
        let Here { guard, id } = here;
        let span = Span::default();
        let entered = guard.filter(|_| !finally.is_empty()).map(|g| self.copy_guard(g, id));
        let mut mask = self.tried(!catches.is_empty(), guard, body, id);
        if catches.is_empty() {
            self.end(mask, id);
        }
        // A typed `catch` gives back what it did not clear: inside the next `catch`'s `try`, or after the last.
        let mut rest = None;
        for (var, kinds, catch) in catches {
            if let Some(op) = rest.take() {
                mask = self.tried(true, guard, &[], id);
                let out = self.syms.temp(DataType::Bool, Origin::Temp);
                self.emit(op, out, DataType::Bool, id);
            }
            let typed = !kinds.is_empty();
            let kinds: Vec<usize> = match typed {
                true => kinds.to_vec(),
                false => (0..ExceptionKind::KINDS.len())
                    .filter(|&i| ExceptionKind::KINDS[i].1.caught())
                    .collect(),
            };
            let kind = self.syms.temp(DataType::Str, Origin::Temp);
            self.emit(
                Op::Try(TryStep::Kind {
                    kinds: kinds.clone(),
                    rows: guard,
                }),
                kind,
                DataType::Str,
                id,
            );
            let text = self.syms.temp(DataType::Str, Origin::Temp);
            let keep = typed || Stmt::any(catch, &|_| true, &mut |s| matches!(s, Stmt::Throw(_)));
            let (names, caught) = (Default::default(), kinds.clone());
            self.emit(
                Op::Try(TryStep::Caught {
                    names,
                    kinds: caught,
                    keep,
                    rows: guard,
                }),
                text,
                DataType::Str,
                id,
            );
            self.end(mask, id);
            let kind_ir = Ir::new(DataType::Str, span, IrKind::Field(kind));
            let func = crate::ops::stdfuncs::StdFunc::IsNull;
            let taken = negate(Ir::new(
                DataType::Bool,
                span,
                IrKind::Call {
                    func,
                    args: vec![kind_ir],
                },
            ));
            // The rows the `Throw` gives back to, though the `catch` may clear `guard` with a `continue`, a `return` or
            // an exception.
            let took = guard.filter(|_| typed).map(|g| self.copy_guard(g, id));
            let mask = self.begin(Region::Block, guard, Some(taken), id);
            let scope = var.as_ref().map(|(v, _)| {
                self.catch_scopes.push(self.syms.local_count());
                let scope = self.syms.open_scope(v);
                self.syms.put_place(&Place::Leaf(format!("{v}.kind")), kind);
                self.syms.put_place(&Place::Leaf(format!("{v}.message")), text);
                scope
            });
            self.code_block(
                catch,
                Here {
                    guard: Some(mask),
                    ..here
                },
            );
            if let Some(scope) = scope {
                self.syms.close_scope(&scope);
                self.catch_scopes.pop();
            }
            self.end(mask, id);
            rest = typed.then_some(Op::Try(TryStep::Throw {
                caught: text,
                rows: took,
                handled: kinds,
            }));
        }
        if let Some(op) = rest {
            let out = self.syms.temp(DataType::Bool, Origin::Temp);
            self.emit(op, out, DataType::Bool, id);
        }
        // An exception stops a `finally` where it happens, as it stops a body.
        if !finally.is_empty() {
            let mask = self.tried(false, entered, finally, id);
            self.end(mask, id);
        }
    }

    /// A copy of `guard`, whose own bits clear as rows leave.
    fn copy_guard(&mut self, guard: SlotId, id: FunctionId) -> SlotId {
        let copy = self.syms.temp(DataType::Bool, Origin::Guard);
        let ir = Ir::new(DataType::Bool, Span::default(), IrKind::Field(guard));
        self.emit(Op::Eval { ir }, copy, DataType::Bool, id);
        copy
    }

    /// `throw e` on the rows `here`'s guard selects. The exceptions go back on the rows they were cleared from, so a
    /// loop opened inside the `catch`, whose trips number their rows afresh, cannot hold one.
    fn throw(&mut self, e: &Expr, here: Here) {
        let Here { guard, id } = here;
        let ExprKind::Field(name) = &e.kind else {
            unreachable!("the parser reads a name after `throw`")
        };
        let Some(caught) = self.syms.lookup(&format!("{name}.message")) else {
            let why = format!("`throw {name}`: `{name}` no longer holds what its `catch` took");
            return self.err(Some(id), why);
        };
        if self.loop_firsts.last().is_some_and(|&first| caught < first) {
            let why = format!(
                "`throw {name}` cannot appear inside a loop in its `catch`: set a flag in the loop and \
                 `if (flag) throw {name}` after it"
            );
            return self.err(Some(id), why);
        }
        let out = self.syms.temp(DataType::Bool, Origin::Temp);
        let op = Op::Try(TryStep::Throw {
            caught,
            rows: guard,
            handled: Vec::new(),
        });
        self.emit(op, out, DataType::Bool, id);
    }

    /// `stmts` in a `try` region on the rows `outer` selects, which an exception leaves. Returns its mask; the caller ends
    /// it.
    fn tried(&mut self, catches: bool, outer: Option<SlotId>, stmts: &[Stmt], id: FunctionId) -> SlotId {
        let mask = self.begin(Region::Try { catches }, outer, None, id);
        self.tries += 1;
        self.code_block(stmts, Here { guard: Some(mask), id });
        self.tries -= 1;
        mask
    }

    /// Open `region` on the rows `outer` selects where `cond` holds: its mask, the guard of what it holds.
    fn begin(&mut self, region: Region, outer: Option<SlotId>, cond: Option<Ir>, id: FunctionId) -> SlotId {
        let field = |s| Ir::new(DataType::Bool, Span::default(), IrKind::Field(s));
        let mask = match cond {
            Some(cond) => Some(guard_ir(outer, cond)),
            None => outer.map(field),
        };
        let slot = self.syms.temp(DataType::Bool, Origin::Guard);
        self.emit(Op::Begin { region, mask }, slot, DataType::Bool, id);
        self.regions.push(region);
        slot
    }

    /// Close the region `begin` opened with `mask`.
    fn end(&mut self, mask: SlotId, id: FunctionId) {
        self.regions.pop();
        let out = self.syms.temp(DataType::Bool, Origin::Temp);
        self.emit(Op::End { mask }, out, DataType::Bool, id);
    }

    /// `stmts` in a region of their own (`begin`).
    fn region(&mut self, region: Region, outer: Option<SlotId>, cond: Option<Ir>, stmts: &[Stmt], id: FunctionId) {
        let mask = self.begin(region, outer, cond, id);
        self.code_block(stmts, Here { guard: Some(mask), id });
        self.end(mask, id);
    }

    /// `drop()`, `break`, `continue` or an inlined `return`: the rows `here`'s guard selects leave every region out to
    /// the nearest `to`.
    fn leave(&mut self, to: Region, here: Here) {
        let Here { guard, id } = here;
        match guard {
            Some(rows) if self.regions.contains(&to) => {
                let out = self.syms.temp(DataType::Bool, Origin::Temp);
                self.emit(Op::Leave { to, rows }, out, DataType::Bool, id);
            }
            _ => {
                let word = if to == Region::Trip { "continue" } else { "break" };
                self.err(Some(id), format!("`{word}` is only valid inside a loop"));
            }
        }
    }

    /// A loop's body: where a row can leave it, at a `while`'s test, inside a `try` or by a `Leave`, it runs in a
    /// region for the loop and one for the trip inside it. A `while`'s `next` and test follow the trip, in the loop's
    /// region. Returns the loop region's mask: a row whose bit is clear is done.
    fn trip(&mut self, test: Option<(&Expr, &[Stmt])>, body: &[Stmt], id: FunctionId) -> Option<SlotId> {
        let enter = |s: &Stmt| !matches!(s, Stmt::Function { .. });
        if test.is_none() && self.tries == 0 && !Stmt::any(body, &enter, &mut |s| matches!(s, Stmt::Leave { .. })) {
            self.code_block(body, Here { guard: None, id });
            return None;
        }
        let stay = self.begin(Region::Loop, None, None, id);
        self.region(Region::Trip, Some(stay), None, body, id);
        if let Some((cond, next)) = test {
            self.code_block(next, Here { guard: Some(stay), id });
            let leave = [Stmt::Leave {
                to: Region::Loop,
                span: cond.span,
            }];
            self.if_stmt(cond, [&[], &leave], WHILE_CONDITION, Here { guard: Some(stay), id });
        }
        self.end(stay, id);
        Some(stay)
    }

    /// `delete(name)`: the reverse of a declaration (Language). At the top level the name leaves the tree,
    /// and its key leaves the unclaimed fields of the object it is in. Inside an `if` or a loop a bound name is a
    /// compile error, as its declaration would be there, unless `clears`: a step's delete, `move`'s or a Remove's,
    /// clears it on the rows selected; a key an open object may hold is taken out on the rows selected.
    fn delete(&mut self, name: &str, clears: bool, here: Here) {
        let Here { guard, id } = here;
        if name == tree::ROOT {
            return self.err(
                Some(id),
                "`$` is the record and cannot be deleted; write `$ = {}`".to_string(),
            );
        }
        if let Some(e) = self.syms.write_refused(name) {
            return self.err(Some(id), e.message);
        }
        let bound = self.syms.node(name).is_some();
        let held = bound || self.record_key(name, Span::default()).is_some();
        if !held {
            return self.err(Some(id), format!("`{name}` is not a field"));
        }
        if guard.is_some() || self.in_loop() {
            if bound && self.bound_outside(name) && !clears {
                return self.err(
                    Some(id),
                    format!(
                        "`{name}` is bound outside this `if`, loop or `try`, and `delete` takes a name out on every row; \
                         write `{name} = null` to clear it on these rows"
                    ),
                );
            }
            let null = Expr::new(Span::default(), ExprKind::Literal(Value::Null));
            return self.assign(name, &null, false, false, here);
        }
        // A local is no key of the record.
        if self.syms.is_local_itself(name) {
            self.syms.unbind(name);
            return;
        }
        self.open_path(name, id);
        let gone: Vec<SlotId> = self
            .places_at(name)
            .iter()
            .filter_map(|p| self.syms.slot_of(p))
            .collect();
        self.syms.deleted_slots.extend(gone);
        self.syms.unbind(name);
        let (parent, key) = tree::parent(name);
        self.syms.remove_key(parent, &key);
    }

    /// Write what the parse function `call` gives to `dest`, as `parse_into` does. Without a declared type, an object
    /// one, a field the target holds keeps its type, and a new one is open.
    fn parse_call(&mut self, call: &ParseCall, input: Option<SlotId>, dest: Dest, here: Here) {
        let Some(in_slot) = input.or_else(|| self.input_slot(call.input, here)) else {
            return;
        };
        if call.name == "lookup" {
            return self.lookup_call(call, in_slot, dest, here);
        }
        self.parse_into(call, in_slot, dest, here);
    }

    /// The slot holding `e`'s value: a field's own, or one `e` is computed into under `here`'s guard.
    fn input_slot(&mut self, e: &Expr, here: Here) -> Option<SlotId> {
        let input = self.expr_ast(e, here.id)?;
        if let IrKind::Field(slot) = input.kind {
            return Some(slot);
        }
        let slot = self.syms.temp(input.ty.clone(), Origin::Temp);
        self.computed(input, slot, here);
        Some(slot)
    }

    /// `lookup(table, key, {…})` into `dest`, as `parse_call` writes a parse: each output a field of the target, at its
    /// declared type or the type the field holds, else the type its table gives the column, else `variant`.
    fn lookup_call(&mut self, call: &ParseCall, in_slot: SlotId, dest: Dest, here: Here) {
        let Here { id, .. } = here;
        let Dest { target, ty, merge } = dest;
        let args = match call.lookup() {
            Ok(args) => args,
            Err(message) => return self.err(Some(id), message),
        };
        let tables = self.tables;
        let table = match tables.get(&args.table) {
            Some(Ok(table)) => table,
            Some(Err(e)) => return self.err(Some(id), format!("lookup table `{}`: {e}", args.table)),
            None => {
                let mut names: Vec<&str> = tables.keys().map(String::as_str).collect();
                names.sort_unstable();
                let has = match names.is_empty() {
                    true => "none".to_string(),
                    false => name_hint(names.into_iter()),
                };
                return self.err(
                    Some(id),
                    format!("no lookup table is named `{}`; the bundle has {has}", args.table),
                );
            }
        };
        if self.writes_a_local(target, args.fields.iter().map(|(out, ..)| out), id) {
            return;
        }
        let mut outputs: Vec<LookupOutput> = args
            .fields
            .into_iter()
            .map(|(out, column, default)| {
                let field = tree::join(target, &out);
                let declared = table.fields.iter().find(|f| f.name == column);
                let (ty, time_source) = match (self.held_type(target, &field, ty), declared) {
                    (Some(DataType::Array(t)), _) => (*t, None),
                    (Some(DataType::Null) | None, Some(d)) => (d.ty.clone(), d.time_source.clone()),
                    (Some(DataType::Null) | None, None) => (DataType::Variant, None),
                    (Some(t), _) => (t, None),
                };
                LookupOutput {
                    source: column,
                    field,
                    default,
                    time_source: time_source.or_else(|| auto_time(&ty)),
                    ty,
                }
            })
            .collect();
        let fields = outputs
            .iter_mut()
            .map(|o| (o.field.as_str(), &o.ty, &mut o.time_source));
        if let Err(message) = call.formats().and_then(|f| read_formats(target, f, fields)) {
            return self.err(Some(id), message);
        }
        let spec = LookupSpec {
            source: &table.source,
            match_kind: args.match_kind,
            multiplicity: args.multiplicity,
            key_column: &args.key_column,
            outputs: &outputs,
            merge,
        };
        self.lookup_into(&describe_expr(call.input), in_slot, &spec, here);
    }

    /// Whether a parse into `target`, the record, writes a key a local names: a second declaration of the local, so a
    /// compile error.
    fn writes_a_local<'k>(&mut self, target: &str, keys: impl IntoIterator<Item = &'k String>, id: FunctionId) -> bool {
        if !target.is_empty() {
            return false;
        }
        let local = keys.into_iter().find(|k| self.syms.names_a_local(k));
        if let Some(name) = &local {
            self.err(Some(id), local_declared(name));
        }
        local.is_some()
    }

    /// The type of `name`, a field of `target`: what `ty`, the target's declared type, gives it, else what the tree
    /// holds.
    fn held_type(&self, target: &str, name: &str, ty: Option<&DataType>) -> Option<DataType> {
        match ty {
            Some(ty) => tree::segments(tree::key_under(target, name))
                .try_fold(ty, |t, key| match t {
                    DataType::Struct(fields, _) => fields.iter().find(|(k, _)| *k == key).map(|(_, t)| t),
                    _ => None,
                })
                .cloned(),
            None => self.syms.lookup(name).map(|s| self.syms.type_of(s).clone()),
        }
    }

    /// The keys under `target` the schemas the pipeline produces type, each where they agree on a type a parse reads
    /// text as (`schema::read_as`).
    fn schema_keys(&self, target: &str) -> Option<crate::format::spread::SchemaKeys> {
        let paths: std::collections::BTreeSet<&str> = self
            .produces
            .iter()
            .flat_map(|s| s.fields.iter().map(|f| f.path.as_str()))
            .collect();
        crate::format::spread::SchemaKeys::new(paths.into_iter().filter_map(|path| {
            let key = match target {
                "" | tree::ROOT => path,
                t => path.strip_prefix(t)?.strip_prefix('.')?,
            };
            Some((key.to_string(), crate::schema::read_as(self.produces, path)?))
        }))
    }

    /// What a parse into `target` declares: every field the target holds, at its type, where the parse may find any
    /// key; the keys it can find, where it finds only those (`keys`), each at the type the target or `ty` gives it,
    /// else the type a schema the pipeline produces gives it, else the type the parse gives it (`Holds::under`). A new
    /// target with no `ty` is an open object.
    fn parse_fields(
        &self,
        target: &str,
        kind: &ParserKind,
        keys: Option<Vec<(String, Holds)>>,
        ty: Option<&DataType>,
    ) -> Vec<DeclaredField> {
        let field = |name: String, ty: DataType| DeclaredField {
            time_source: auto_time(&ty),
            name,
            ty,
        };
        // A declared object type names fields the parse may not find, which are null; a closed one takes no other key.
        if let Some(keys) = keys {
            let (mut declared, open) = match ty {
                Some(t @ DataType::Struct(_, open)) => {
                    (lower_objects(&[field(target.to_string(), t.clone())]).0, *open)
                }
                _ => (Vec::new(), true),
            };
            for (k, holds) in keys {
                let name = tree::join(target, &k);
                if open && declared.iter().all(|d| d.name != name) {
                    declared.push(match self.held_type(target, &name, ty) {
                        Some(ty) => field(name, ty),
                        None => {
                            let Holds { ty, time_source } = holds.under(self.produces, &name);
                            DeclaredField { name, ty, time_source }
                        }
                    });
                }
            }
            return declared;
        }
        debug_assert!(kind.is_dynamic());
        if let Some(ty) = ty {
            return vec![field(target.to_string(), ty.clone())];
        }
        // A name the parse writes is the object it held, which a guard's typing pass declared: its type, unclaimed
        // fields and all.
        if !target.is_empty() {
            let ty = match self.syms.node(target) {
                Some(n @ Node::Object(_)) => node_type(&self.syms, n),
                _ => DataType::Struct(Vec::new(), true),
            };
            return vec![field(target.to_string(), ty)];
        }
        self.syms
            .root()
            .leaves()
            .into_iter()
            .filter(|(name, _)| {
                let head = tree::head(name);
                !tree::is_internal(head) && !self.ingest.iter().any(|n| n == head)
            })
            .map(|(name, slot)| (name, self.syms.type_of(slot).clone()))
            .filter(|(_, ty)| *ty != DataType::Null)
            .map(|(name, ty)| field(name, ty))
            .collect()
    }

    /// Look `in_slot`, the key `input` names, up in a table as `spec` says, each output a write of its name under
    /// `here`'s guard.
    fn lookup_into(&mut self, input: &str, in_slot: SlotId, spec: &LookupSpec, here: Here) {
        let Here { guard, id } = here;
        // A key is read, so a variant one needs its declaration. A `null` one belongs to every type, and
        // misses on every row.
        let in_ty = match self.syms.type_of(in_slot).clone() {
            DataType::Variant => {
                let hint = format!("`{input}: str = {input};`");
                let message = undeclared_use(input, &hint, &self.syms)
                    .unwrap_or_else(|| format!("lookup input `{input}` {}", variant_use(Some(&hint))));
                self.err(Some(id), message);
                return;
            }
            t => t,
        };
        if !matches!(
            in_ty,
            DataType::Null | DataType::Bool | DataType::I64 | DataType::F64 | DataType::Str | DataType::Bytes
        ) {
            self.err(
                Some(id),
                format!(
                    "lookup input `{input}` has type {}, which can't be used as a lookup key",
                    in_ty.spell()
                ),
            );
            return;
        }
        if spec.outputs.is_empty() {
            self.err(Some(id), "lookup has no output columns".to_string());
            return;
        }

        let loaded = match spec.source {
            LookupSource::Csv { file, delimiter } => file
                .map_stored()
                .and_then(|(map, stored)| {
                    let (shown, key) = (file.shown(), spec.key_column);
                    crate::lookup::RowTable::from_csv(&shown, map, stored.as_deref(), *delimiter, key, spec.match_kind)
                })
                .map(crate::lookup::Table::Row),
            LookupSource::Inline { headers, rows } => {
                crate::lookup::RowTable::build(headers.clone(), rows.clone(), spec.key_column, spec.match_kind)
                    .map(crate::lookup::Table::Row)
            }
            LookupSource::Mmdb { file } => {
                if spec.match_kind != crate::plan::config::MatchKind::Cidr {
                    self.err(
                        Some(id),
                        "an MMDB lookup source must use CIDR matching (it has no other \
                         notion of a key column) -- its own IP trie is the match"
                            .to_string(),
                    );
                    return;
                }
                if spec.multiplicity == crate::plan::config::Multiplicity::All {
                    self.err(
                        Some(id),
                        "an MMDB lookup finds at most one record by construction (its \
                         trie descent), so \"all matches\" has nothing to return more \
                         than \"best match\" already would"
                            .to_string(),
                    );
                    return;
                }
                file.map()
                    .and_then(|map| crate::lookup::mmdb::MmdbTable::from_map(&file.shown(), map))
                    .map(crate::lookup::Table::Mmdb)
            }
        };
        let table = match loaded {
            Ok(table) => table,
            Err(e) => return self.err(Some(id), format!("lookup: {e}")),
        };

        // The loader admits only these, but a `PipelineConfig` is built by hand too, and the executor's
        // conversion has no arm for anything else.
        for o in spec.outputs.iter() {
            let scalar = matches!(
                o.ty,
                DataType::Str | DataType::I64 | DataType::F64 | DataType::Bool | DataType::DateTime | DataType::Variant
            );
            if !scalar || (o.time_source.is_some() != (o.ty == DataType::DateTime)) {
                self.err(
                    Some(id),
                    format!(
                        "lookup output `{}` is {}, but an output is one value: str, i64, f64, bool, datetime or variant",
                        o.field, o.ty
                    ),
                );
                return;
            }
        }

        // Every text an output can take that is known before a record is read is checked here: its default, and a row
        // table's cells. An MMDB record's shape and values are known only at run time.
        for o in spec.outputs.iter() {
            let misfits = |text: &str| !crate::lookup::fits(text, &o.ty, o.time_source.as_ref());
            if let Some(default) = o.default.as_ref().filter(|default| misfits(default)) {
                return self.err(
                    Some(id),
                    format!(
                        "lookup output `{}` has the default {default:?}, which cannot be parsed as {}",
                        o.field, o.ty
                    ),
                );
            }
            let crate::lookup::Table::Row(t) = &table else {
                continue;
            };
            let Some(col) = t.column(&o.source) else {
                return self.err(
                    Some(id),
                    format!(
                        "lookup output `{}` reads column `{}`, which is not one of \
                         this table's columns",
                        o.field, o.source
                    ),
                );
            };
            if o.ty == DataType::Str || t.all_fit(col, &o.ty) {
                continue;
            }
            if let Some((n, cell)) = t.cells(col).enumerate().find(|(_, cell)| misfits(cell)) {
                return self.err(
                    Some(id),
                    format!(
                        "lookup output `{}` is {}, but column `{}` of this table holds {cell:?} at row {}",
                        o.field,
                        o.ty,
                        o.source,
                        n + 1
                    ),
                );
            }
        }

        // Each output writes into a slot of its own, and its name takes it, over the name's prior where the lookup
        // merges, blended under the guard. The lookup skips a row the guard does not take.
        let all = spec.multiplicity == crate::plan::config::Multiplicity::All;
        let outputs: Vec<Output> = spec
            .outputs
            .iter()
            .map(|o| {
                let out_ty = if all {
                    DataType::Array(Box::new(o.ty.clone()))
                } else {
                    o.ty.clone()
                };
                Output {
                    name: o.source.clone(),
                    // Named for the field, so an exception it records cites the field.
                    slot: self.syms.alloc(o.field.clone(), out_ty, Origin::Function(id)),
                    ty: o.ty.clone(),
                    time_source: o.time_source.clone(),
                }
            })
            .collect();
        let looked_up: Vec<(String, SlotId)> = spec
            .outputs
            .iter()
            .zip(&outputs)
            .map(|(o, out)| (o.field.clone(), out.slot))
            .collect();

        if spec.merge {
            self.note_first_writes(spec.outputs.iter().map(|o| (o.field.clone(), o.ty.clone())), guard);
        }
        let marker = self.syms.temp(DataType::Bool, Origin::Temp);
        self.emit(
            Op::Call {
                input: in_slot,
                guard,
                outputs,
                call: Call::Lookup(crate::lookup::Lookup {
                    table: std::sync::Arc::new(table),
                    multiplicity: spec.multiplicity,
                    defaults: spec.outputs.iter().map(|o| o.default.clone()).collect(),
                }),
            },
            marker,
            DataType::Bool,
            id,
        );
        for (name, slot) in looked_up {
            let prior = match spec.merge {
                true => self.prior(&name, self.syms.type_of(slot)),
                false => None,
            };
            if !self.write_over(&name, slot, prior, here) {
                return;
            }
        }
    }

    /// `slot`, a call's output, written for `name` under `here`'s guard, over `prior` on the rows it holds null:
    /// `slot ?? prior`. A row the call fails on inside a `try` may still hold a value from the call, and the guard no
    /// longer takes that row, so the write stays under the guard whether or not there is a prior. `false` means an
    /// error was recorded.
    fn write_over(&mut self, name: &str, slot: SlotId, prior: Option<Ir>, here: Here) -> bool {
        let blends = prior.is_some();
        let value = match prior {
            None => Resolved::Slot(slot),
            Some(prior) => {
                let raw = Ir::new(self.syms.type_of(slot).clone(), prior.span, IrKind::Field(slot));
                let Some(ir) = self.blended(blend(None, raw, prior)) else {
                    return false;
                };
                Resolved::Ir(ir)
            }
        };
        self.bind_writes(name, vec![(Place::Leaf(name.to_string()), value)], false, here);
        if blends {
            self.syms.blends.extend(self.syms.lookup(name));
        }
        true
    }

    /// `ir` flattened, or `None` with its error recorded.
    fn blended(&mut self, ir: Result<Ir, CompileError>) -> Option<Ir> {
        ir.map(flatten).map_err(|e| self.errors.push(e)).ok()
    }

    /// `unroll(field, keep_parent_fields)`: one row per element of `field`, which is rebound to the element.
    fn unroll(&mut self, field: &str, keep_parent_fields: bool, here: Here) {
        let Here { guard, id } = here;
        if self.tries > 0 {
            return self.err(
                Some(id),
                "`unroll` cannot appear inside a `try`: it changes how many rows there are, and the exceptions the \
                 `try` catches are counted by row. Unroll before the `try`",
            );
        }
        if guard.is_some() || self.in_loop() {
            return self.err(
                Some(id),
                "Unroll cannot appear inside a conditional or a loop: it changes how many rows there are, and a \
                 row the condition does not take would have no value for the field it unrolls. Unroll first, \
                 then filter or drop the rows",
            );
        }
        let Some(array_slot) = self.syms.lookup(field) else {
            return self.err(Some(id), format!("unroll field `{field}` is not bound"));
        };
        let array_ty = self.syms.layout[array_slot].clone();
        let DataType::Array(element_ty) = array_ty else {
            return self.err(
                Some(id),
                format!("unroll field `{field}` has type {array_ty:?}, expected Array(_)"),
            );
        };
        let element_ty = *element_ty;

        let out_slot = self
            .syms
            .alloc(field.to_string(), element_ty.clone(), Origin::Function(id));

        // A `__`-prefixed name is control state, or a local of the step: neither is a parent field.
        let places = self.syms.root().places();
        let (kept, leaving): (Vec<_>, Vec<_>) = places
            .iter()
            .cloned()
            .partition(|(p, _)| keep_parent_fields || tree::is_internal(p.name()));
        let mut clear: Vec<SlotId> = leaving.iter().map(|(_, s)| *s).chain([array_slot]).collect();
        clear.sort();
        clear.dedup();
        // A name the unroll keeps takes a slot of its own where it shares one the unroll empties: the array
        // it consumes, or a parent field it clears.
        for (place, slot) in &kept {
            if clear.contains(slot) && *place != Place::Leaf(field.to_string()) {
                self.unshare(place, id);
            }
        }
        // A slot past the prefix that no name holds is dead, so no row copies it: a staging slot a parse wrote, a
        // temporary.
        let held: HashSet<SlotId> = places.iter().map(|(_, s)| *s).collect();
        let past_prefix = crate::core::batch::PREFIX_SLOTS..out_slot.index();
        clear.extend(past_prefix.map(SlotId::at).filter(|s| !held.contains(s)));
        self.emit(
            Op::Unroll {
                array: array_slot,
                clear,
            },
            out_slot,
            element_ty,
            id,
        );
        // Every other field leaves the record, the object over `field` too, and `field` is bound afresh. The record's
        // own unclaimed fields, at `""`, stay open, emptied: a key a row does not hold reads null.
        for head in leaving
            .iter()
            .map(|(p, _)| tree::head(p.name()))
            .filter(|h| !h.is_empty())
        {
            self.syms.unbind(head);
        }
        let write = vec![(Place::Leaf(field.to_string()), Resolved::Slot(out_slot))];
        self.bind_writes(field, write, false, Here { guard: None, ..here });
    }

    /// Compile one statement list under `here`'s guard. A name this list `let`s is a local from its `let` to the end of
    /// the list: bound inside a scope that hides every `name.*` from outside and takes every `name.*` bound inside with
    /// it when the block ends. A write to the name before its `let` is a write to the name outside.
    fn code_block(&mut self, stmts: &[Stmt], here: Here) {
        let Here { id, .. } = here;
        // By the name the user wrote: two `let`s of one name are two locals once the inliner renames them.
        let mut names: Vec<std::borrow::Cow<str>> = Vec::new();
        for stmt in stmts {
            if let Stmt::Let { name, name_span, .. } = stmt {
                let name = crate::expr::inline::user_names(name);
                if names.contains(&name) {
                    let message = format!("`{name}` is already declared in this code block");
                    self.errors
                        .push(CompileError::new(Some(id), message).at(Some(*name_span)));
                    return;
                }
                names.push(name);
            }
        }
        self.scope_marks.push(self.syms.local_count());
        let mut scopes: Vec<Scope> = Vec::new();
        for stmt in stmts {
            if let Stmt::Let { name, name_span, .. } = stmt {
                let field = crate::expr::inline::user_names(name);
                if self.syms.node(&field).is_some() {
                    self.warn_at(id, *name_span, format!("the local `{field}` hides the field `{field}`"));
                }
                scopes.push(self.syms.open_scope(name));
            }
            self.statement(stmt, here);
        }
        for scope in scopes.iter().rev() {
            self.syms.close_scope(scope);
        }
        self.scope_marks.pop();
    }

    /// Compile one statement under `here`'s guard. An error with no place of its own takes the statement's.
    fn statement(&mut self, stmt: &Stmt, here: Here) {
        let before = self.errors.len();
        self.statement_parts(stmt, here);
        if let Some(head) = stmt.head_span() {
            for e in self.errors[before..].iter_mut().filter(|e| e.span.is_none()) {
                e.span = Some(head);
            }
        }
    }

    fn statement_parts(&mut self, stmt: &Stmt, here: Here) {
        let Here { guard, id } = here;
        // A caught exception is read, never written: `throw` gives back what its `catch` took.
        let written: Vec<&String> = match stmt {
            Stmt::Assign { target, .. } | Stmt::IndexAssign { target, .. } | Stmt::Unroll { field: target, .. } => {
                vec![target]
            }
            Stmt::Delete { names, .. } => names.iter().map(|(n, _)| n).collect(),
            _ => Vec::new(),
        };
        let caught = |n: &&String| (self.syms.local_index(n)).is_some_and(|i| self.catch_scopes.contains(&i));
        if let Some(n) = written.into_iter().find(caught) {
            return self.err(
                Some(id),
                format!("`{n}` is a caught exception, which is read and never written"),
            );
        }
        {
            match stmt {
                // `expr::inline::expand` removes these before compilation.
                Stmt::Function { name, .. } => {
                    self.err(
                        Some(id),
                        format!("internal: `function {name}` reached the compiler un-inlined"),
                    );
                }
                Stmt::Return(_) => {
                    self.err(
                        Some(id),
                        "internal: `return` reached the compiler un-inlined".to_string(),
                    );
                }
                Stmt::Leave { to, .. } => self.leave(*to, here),
                // An `if` or a loop that writes a name nothing binds is a construct: typed in a pass of its own, then
                // compiled (`construct`). One that writes only bound names has nothing for that pass to find.
                Stmt::If { .. } | Stmt::For { .. } | Stmt::While { .. } | Stmt::Try { .. } | Stmt::Body(_) => {
                    let mut names = Vec::new();
                    assigned(std::slice::from_ref(stmt), &mut names);
                    // A write of the record, `$`, is one, and so is `Object.assign` into a name: each writes names only
                    // its value knows.
                    let spreads = Stmt::any(std::slice::from_ref(stmt), &|_| true, &mut |s| {
                        matches!(s, Stmt::Assign { value, .. }
                            if matches!(&value.kind, ExprKind::Call { name, .. } if name == "Object.assign"))
                    });
                    let first_writes = spreads
                        || names
                            .iter()
                            .any(|n| self.syms.node(n).is_none() && !self.syms.is_engine(n));
                    // Each `if`, loop and `try` notes which names `settle` typed before it; they keep that type inside it.
                    if let Some(u) = &mut self.untyped {
                        u.entered.push(u.found.iter().map(|f| !holds_null(&f.3)).collect());
                    }
                    if first_writes {
                        let loops = matches!(stmt, Stmt::For { .. } | Stmt::While { .. });
                        self.construct(&names, loops, here, |c| c.construct_stmt(stmt, here));
                    } else {
                        self.construct_stmt(stmt, here);
                    }
                    if let Some(u) = &mut self.untyped {
                        u.entered.pop();
                    }
                }
                // A `let` puts the name's own binding from before it out of reach, whatever its value binds. The scope
                // puts it back when the block ends.
                Stmt::Let { name, value, .. } => self.assign(name, value, true, true, here),
                Stmt::Assign { target, value, .. } if self.folding.last().is_some_and(|f| f.accs.contains(target)) => {
                    self.fold_write(target, value, here)
                }
                Stmt::Assign {
                    target, value, typed, ..
                } => self.assign(target, value, false, *typed, here),
                Stmt::Declare { name, ty, .. } => self.declare(name, ty, id),
                // Checked, then discarded: there are no side effects.
                Stmt::Expr(e) => {
                    self.answer_cut(e, id);
                    self.expr_ast(e, id);
                }
                // A computed key writes a position of an array, or a key of an open object. A literal key is a name the
                // parser folds into the target.
                Stmt::IndexAssign {
                    target, index, value, ..
                } => {
                    if self.holds_array(target) {
                        let write = ExprKind::SetElement {
                            array: Box::new(Expr::new(index.span, ExprKind::Field(target.clone()))),
                            index: Box::new(index.clone()),
                            value: Box::new(value.clone()),
                        };
                        self.assign(target, &Expr::new(value.span, write), false, false, here);
                    } else {
                        self.keyed_write(target, index, value, here);
                    }
                }
                Stmt::Delete { names, clears, .. } => {
                    for (name, _) in names {
                        self.delete(name, *clears, here);
                    }
                }
                Stmt::Drop(_) => {
                    if self.in_loop() {
                        return self.err(
                            Some(id),
                            "`drop()` cannot appear inside a loop: it drops the row, which no trip owns; set a flag \
                             in the loop and `if (flag) drop()` after it",
                        );
                    }
                    // Unguarded, every row still in the pipeline leaves it.
                    let rows = guard.unwrap_or(SLOT_LIVE);
                    self.leave(Region::Pipeline, Here { guard: Some(rows), id });
                }
                Stmt::Unroll { field, keep, .. } => self.unroll(field, *keep, here),
                Stmt::Throw(e) => self.throw(e, here),
            }
        }
    }

    /// Compile a construct, an `if` or a loop, whose body `f` compiles. A typing pass finds each name the construct
    /// first writes and the type every write to it in the construct blends to, or the one a declaration there
    /// states, and the construct is compiled again with each such name declared before it (Language): from
    /// the record's key where the record may hold one, else null on every row. A construct inside another compiles
    /// once, for the pass that is on: the outermost's typing pass sees every write in it. What it first writes is
    /// declared ahead of the outermost, or, under a local the outermost opens, ahead of the construct that writes it.
    fn construct(&mut self, written: &[String], loops: bool, here: Here, f: impl Fn(&mut Self)) {
        let outermost = matches!(self.pass, Pass::Outside);
        if outermost {
            let saved = self.snapshot();
            self.pass = Pass::Typing(Vec::new());
            f(self);
            let Pass::Typing(found) = std::mem::replace(&mut self.pass, Pass::Outside) else {
                unreachable!("the typing pass just ran")
            };
            self.restore(saved);
            self.pass = Pass::Compiling {
                declared: Vec::new(),
                found,
            };
            self.syms.unwritten = Some(Vec::new());
        }
        self.declare_ahead(outermost, written, loops, here);
        f(self);
        if outermost {
            self.syms.unwritten = None;
            self.pass = Pass::Outside;
        }
    }

    /// Declare, ahead of the construct about to be compiled, the names the typing pass found that nothing binds yet.
    /// A path under a local waits for the construct that writes it, which `written`, the names assigned in this
    /// construct, shows. Any other name is declared ahead of the outermost. `loops` says whether the construct is a
    /// loop.
    fn declare_ahead(&mut self, outermost: bool, written: &[String], loops: bool, here: Here) {
        let Pass::Compiling { found, .. } = &self.pass else {
            return;
        };
        let ahead: Vec<_> = (found.iter())
            .filter(|(n, _)| self.syms.node(n).is_none())
            .filter(|(n, _)| match self.syms.is_local(n) {
                true => written.iter().any(|w| tree::overlaps(w, n)),
                false => outermost && !tree::is_internal(n),
            })
            .cloned()
            .collect();
        // The fields declared null ahead of the construct, which a read reaches until a write there removes it from
        // this list.
        let mut null_ahead = Vec::new();
        for (name, first) in ahead {
            // A value with no type binds nothing (Language): the write itself says so. Where the record may
            // hold a key of the name, the rows no write runs on keep it, so the name binds, as a variant. Outside a
            // loop, a new key of a local is not declared ahead, so a copy of the local made before the write does not have
            // the key.
            let keyed = self.record_key(&name, Span::default()).is_some();
            if !keyed && (holds_null(&first.ty) || !loops && self.syms.is_local(&name)) {
                continue;
            }
            // A refused name is declared all the same, so the construct compiles against the type it was going to
            // have and reports nothing more.
            if first.declared > 1 {
                self.err(
                    Some(here.id),
                    format!("`{name}` is declared twice in one `if` or loop; a type is stated once"),
                );
            }
            let span = Span::default();
            let ty = match first.declared > 1 || holds_null(&first.ty) {
                true => DataType::Variant,
                false => first.ty,
            };
            // Where the record may hold a key of the name, a row no write runs on keeps it: the name is declared from
            // the key, `name: T = name`, which converts it.
            let prior = match self.record_key(&name, span) {
                Some(_) => ExprKind::Field(name.clone()),
                None => ExprKind::Literal(Value::Null),
            };
            let decl = Expr::new(
                span,
                ExprKind::Check {
                    ty,
                    value: Box::new(Expr::new(span, prior)),
                    site: Site::Declaration(name.clone()),
                    time: None,
                },
            );
            self.assign(&name, &decl, false, true, here);
            if !keyed && !self.syms.is_local(&name) {
                null_ahead.push(name.clone());
            }
            if let Pass::Compiling { declared, .. } = &mut self.pass {
                declared.push(name);
            }
        }
        self.syms.unwritten.get_or_insert_default().extend(null_ahead);
    }

    /// A `while`'s loop, on the rows its condition held on before it.
    fn while_loop(&mut self, cond: &Expr, body: &[Stmt], next: &[Stmt], here: Here) {
        let Here { id, .. } = here;
        self.unshare_assigned(body, None, id);
        self.unshare_assigned(next, None, id);
        let before = self.syms.bindings();
        let first = self.syms.next_slot();
        let mut stay = None;
        let body_instrs = self.loop_body(|c| stay = c.trip(Some((cond, next)), body, id));
        let (acc_names, accumulators) = self.accumulators(&before, first, self.outer.len(), None);
        let mut computed = Vec::new();
        assigned(next, &mut computed);
        if acc_names.iter().all(|n| computed.contains(n)) {
            self.err(
                Some(id),
                "a `while` body that assigns nothing can never change its own \
                         condition, so the loop either runs zero times or forever -- \
                         assign something the condition reads",
            );
            return;
        }

        let compiled = Loop {
            array: None,
            accumulators,
            body: body_instrs,
            stay,
            budget: Some(crate::startup_config::loop_budget()),
        };
        self.emit_loop(compiled, &acc_names, "while", here);
    }

    /// Emits `compiled`, a loop of `kind` whose accumulators are `names`. If an accumulator changes type, reports an error
    /// and emits nothing.
    fn emit_loop(&mut self, compiled: Loop, names: &[String], kind: &str, here: Here) {
        let Here { guard, id } = here;
        if !self.check_accumulator_types(names, &compiled.accumulators, kind, id) {
            return;
        }
        let (out, out_ty) = match compiled.accumulators.first() {
            Some(&(_, w)) => (w, self.syms.type_of(w).clone()),
            None => (self.syms.temp(DataType::Bool, Origin::Temp), DataType::Bool),
        };
        self.emit_under(guard, Op::Loop(compiled), out, out_ty, id);
    }

    /// Compile an `if` or a loop statement under `here`'s guard.
    fn construct_stmt(&mut self, stmt: &Stmt, here: Here) {
        let Here { guard, id } = here;
        match stmt {
            // A row the condition fails before the loop takes no trip; after that `trip` tests it at each trip's end.
            Stmt::While { cond, body, next } => {
                let Some(cond_ir) = self.expr_ast(cond, id) else {
                    return;
                };
                let Some(cond_ir) = self.condition(cond_ir, WHILE_CONDITION, id) else {
                    return;
                };
                self.branches(guard, cond_ir, [true, false], id, |c, _, mask| {
                    c.while_loop(
                        cond,
                        body,
                        next,
                        Here {
                            guard: Some(mask),
                            ..here
                        },
                    )
                });
            }
            Stmt::If { cond, then, else_ } => self.if_stmt(cond, [then, else_], "an `if` condition", here),
            Stmt::Body(body) => self.region(Region::Body, guard, None, body, id),
            Stmt::For {
                var, iterable, body, ..
            } => {
                let Some((array_slot, element_ty)) = self.resolve_array_iterable(iterable, here) else {
                    return;
                };

                let scope = self.syms.open_scope(var);
                let element_slot = self.syms.alloc(var.clone(), element_ty, Origin::Function(id));
                let mut leaves = Vec::new();
                bind_element(&mut self.syms, var, element_slot, &Origin::Function(id), &mut leaves);

                // A fold cannot stop part-way, which an exception inside a `try` must. Nor does it note the type it
                // writes, which a name `settle` has not typed yet needs.
                if self.tries == 0
                    && let Some(accs) = independent(body, var, &self.syms)
                    && accs
                        .iter()
                        .all(|a| self.syms.lookup(a).is_some() && self.untyped_found(a).is_none())
                    && self.array_fold(&accs, (array_slot, element_slot), &leaves, body, here)
                {
                    self.syms.close_scope(&scope);
                    return;
                }

                // Every place the body binds outside the loop variable is an accumulator. Each trip reads the
                // element's leaves from it first.
                self.unshare_assigned(body, Some(var), id);
                let before = self.syms.bindings();
                let first = self.syms.next_slot();
                let mut stay = None;
                let body_instrs = self.loop_body(|c| {
                    for (slot, ir) in &leaves {
                        c.emit(Op::Eval { ir: ir.clone() }, *slot, ir.ty.clone(), id);
                    }
                    stay = c.trip(None, body, id);
                });
                let (acc_names, accumulators) = self.accumulators(&before, first, self.outer.len(), Some(var));

                self.syms.close_scope(&scope);

                let compiled = Loop {
                    array: Some((array_slot, element_slot)),
                    accumulators,
                    body: body_instrs,
                    stay,
                    budget: None,
                };
                self.emit_loop(compiled, &acc_names, "for", here);
            }
            Stmt::Try { body, catches, finally } => self.try_catch(body, catches, finally, here),
            _ => unreachable!("only an `if`, a `try` or a loop is a construct"),
        }
    }

    /// Compile `body`, whose trips do not depend on one another (`independent`), to one `Op::ArrayFold` over every
    /// element of `array`: each of `accs` folds the values its write gave on the elements where it ran. False, with
    /// nothing compiled, where a value has no fold kernel: the caller compiles the general loop.
    fn array_fold(
        &mut self,
        accs: &[&str],
        (array, element_slot): (SlotId, SlotId),
        leaves: &[(SlotId, Ir)],
        body: &[Stmt],
        here: Here,
    ) -> bool {
        let Here { guard, id } = here;
        let errors = self.errors.len();
        self.folding.push(Folding {
            accs: accs.iter().map(|a| a.to_string()).collect(),
            ..Folding::default()
        });
        let body = self.compile_isolated(|c| {
            for (slot, ir) in leaves {
                c.emit(Op::Eval { ir: ir.clone() }, *slot, ir.ty.clone(), id);
            }
            c.code_block(body, Here { guard: None, ..here });
        });
        let folding = self.folding.pop().expect("pushed above");
        if folding.refused {
            self.errors.truncate(errors);
            return false;
        }
        let mut folds = Vec::new();
        let mut first = None;
        for (name, mut fold, ty) in folding.writes {
            self.note_listed_columns(&name, None, id);
            self.note_column_description(&name, None, id);
            fold.out = self.bind(&name, ty.clone(), Origin::Function(id), id);
            first.get_or_insert((fold.out, ty));
            folds.push(fold);
        }
        let (out, out_ty) = first.unwrap_or_else(|| (self.syms.temp(DataType::Bool, Origin::Temp), DataType::Bool));
        self.instrs.push(Instr::new(
            Op::ArrayFold(ArrayFold {
                array,
                element_slot,
                body,
                folds,
            }),
            out,
            out_ty,
            guard,
            id,
        ));
        true
    }

    /// The write `target = value` of an accumulator of the vectorized loop being compiled: its value into a slot of its
    /// own, with the elements `here`'s guard selects, where it ran. The value takes the accumulator's type as the
    /// general loop's write does; one with no fold kernel refuses the fold.
    fn fold_write(&mut self, target: &str, value: &Expr, here: Here) {
        let Here { guard, id } = here;
        let (op, e) = fold_shape(target, value).expect("`independent` shaped every accumulator's write");
        let Some(ir) = self.expr_ast(e, id) else {
            return;
        };
        let seed = self
            .syms
            .lookup(target)
            .expect("`independent` takes only a bound accumulator");
        let seed_ty =
            Some(self.syms.type_of(seed).clone()).filter(|t| !matches!(t, DataType::Variant | DataType::Null));
        // An overwrite keeps the seed's type (rule 5): the value is coerced to it, as the general loop's write is.
        let ir = match (&seed_ty, op) {
            (Some(st), FoldOp::Last) => match keep_ir(target, e, ir, st) {
                Ok(ir) => ir,
                Err(message) => return self.err(Some(id), message),
            },
            _ => ir,
        };
        // A fold has kernels for numbers and text, and for Bool under `&&` and `||`. Anything else the checker
        // accepts, a date and a span for one, is the general loop's, which dispatches through the arithmetic kernels.
        // An operator given a variant is a compile error, which the general loop reports.
        let variant = *self.syms.type_of(seed) == DataType::Variant;
        if (variant && op != FoldOp::Last) || !fold_has_kernel(op, &seed_ty, &ir.ty) {
            self.folding.last_mut().expect("folding").refused = true;
            return;
        }
        // The accumulator's type is the assignment's, as the checker types it: the seed combined with the value for
        // `+` and `*`, Bool for `&&` and `||`, the value itself for an overwrite. `total = 0.0` over integers is F64,
        // as it is in the loop.
        let result_ty = match (op, &seed_ty) {
            (FoldOp::Add, Some(st)) => binop_result(BinOp::Add, st, &ir.ty),
            (FoldOp::Mul, Some(st)) => binop_result(BinOp::Mul, st, &ir.ty),
            (FoldOp::And | FoldOp::Or, _) => Ok(DataType::Bool),
            (FoldOp::Push, Some(DataType::Array(el))) => {
                Ok(DataType::Array(Box::new(el.unify(&ir.ty).expect("fold_has_kernel"))))
            }
            _ => Ok(ir.ty.clone()),
        };
        let result_ty = match result_ty {
            Ok(t) => t,
            Err(e) => return self.err(Some(id), e),
        };
        // A value widens to the seed or the element at any depth, as the general loop's write does.
        let widened = match (op, &result_ty) {
            (FoldOp::Push, DataType::Array(el)) => Some(&**el),
            (FoldOp::Add | FoldOp::Mul, _) => seed_ty.as_ref(),
            _ => None,
        };
        let ir = match widened {
            Some(t) => match widen_to(ir, t, e.span) {
                Ok(ir) => ir,
                Err(e) => return self.errors.push(e),
            },
            None => ir,
        };
        // The general loop refuses an accumulator that changes type across the body; a fold is that loop run at once,
        // so it refuses the same way, with the same words. A `null` meets any seed, and a variant is compatible with
        // one, as the loop's dynamic write slot is. A row that runs no trip keeps a variant seed, so the result is one.
        let ty = match (&seed_ty, &result_ty) {
            _ if variant => DataType::Variant,
            (Some(before), after) if before != after => match before.unify(after) {
                Some(t) if t == *before || matches!(after, DataType::Variant) => t,
                _ => return self.err(Some(id), accumulator_type_change(target, "for", before, &result_ty)),
            },
            _ => result_ty,
        };
        // Named for the accumulator, as the general loop's write is, so what its value notes names it.
        let value = self.syms.alloc(target.to_string(), ir.ty.clone(), Origin::Function(id));
        self.computed(ir, value, here);
        // A copy: a row that leaves the region later clears its mask.
        let ran = guard.map(|g| {
            let ran = self.syms.temp(DataType::Bool, Origin::Temp);
            let ir = Ir::new(DataType::Bool, e.span, IrKind::Field(g));
            self.emit(Op::Eval { ir }, ran, DataType::Bool, id);
            ran
        });
        let fold = Fold {
            op,
            seed,
            value,
            ran,
            out: seed,
        };
        self.folding
            .last_mut()
            .expect("folding")
            .writes
            .push((target.to_string(), fold, ty));
    }

    /// The compiler as it stands, for `restore` to return to. The instructions and the slots are only ever appended,
    /// and a slot changes type only if it was made after the snapshot, so the snapshot keeps how many there are of
    /// each, not copies.
    fn snapshot(&mut self) -> (Self, Vec<usize>, SlotId) {
        let (instrs, outer) = (std::mem::take(&mut self.instrs), std::mem::take(&mut self.outer));
        let (layout, origins) = (
            std::mem::take(&mut self.syms.layout),
            std::mem::take(&mut self.syms.origins),
        );
        let compiler = self.clone();
        let lens = outer.iter().chain([&instrs]).map(Vec::len).collect();
        let slots = layout.next_id();
        (self.instrs, self.outer, self.syms.layout, self.syms.origins) = (instrs, outer, layout, origins);
        (compiler, lens, slots)
    }

    fn restore(&mut self, (compiler, lens, slots): (Self, Vec<usize>, SlotId)) {
        let mut current = std::mem::replace(self, compiler);
        debug_assert_eq!(
            lens.len(),
            current.outer.len() + 1,
            "a level was entered or left between the two"
        );
        for (list, len) in current.outer.iter_mut().chain([&mut current.instrs]).zip(lens) {
            list.truncate(len);
        }
        current.syms.layout.truncate(slots);
        current.syms.origins.truncate(slots);
        (self.instrs, self.outer, self.syms.layout, self.syms.origins) =
            (current.instrs, current.outer, current.syms.layout, current.syms.origins);
    }

    /// Run `f` with emission redirected into a fresh instruction list: a loop body is a template the executor re-runs.
    fn compile_isolated(&mut self, f: impl FnOnce(&mut Self)) -> Vec<Instr> {
        self.outer.push(std::mem::take(&mut self.instrs));
        self.loop_firsts.push(self.syms.next_slot());
        // A loop's body reads what its last trip wrote, so a read ahead of a write there is no mistake; a write there
        // holds a value after it, on the rows a trip took.
        let reads = self.syms.read_unwritten.len();
        f(self);
        self.syms.read_unwritten.truncate(reads);
        self.loop_firsts.pop();
        let saved = self.outer.pop().expect("pushed above");
        std::mem::replace(&mut self.instrs, saved)
    }

    /// Compile a loop's body, `f`. A trip reads what earlier trips wrote, so during a trip an object may have keys that
    /// it did not have before the loop, and a name that was null may hold a value. If the body writes such a key or
    /// value, it is compiled again, this time assuming that the object may have keys besides its fields, or that the
    /// name may hold a value.
    fn loop_body(&mut self, mut f: impl FnMut(&mut Self)) -> Vec<Instr> {
        loop {
            let saved = self.snapshot();
            let mut written = self.syms.bindings();
            let body = self.compile_isolated(&mut f);
            let after = self.syms.bindings();
            written.retain(|place, slot| {
                saved.0.syms.is_null(*slot) && after.get(place).is_some_and(|now| !self.syms.is_null(*now))
            });
            if written.is_empty() {
                return body;
            }
            self.restore(saved);
            for slot in written.values() {
                self.syms.nulls.remove(slot);
            }
        }
    }

    /// A loop accumulator must keep one type across the loop: a row that ran zero trips holds the old type and there is
    /// no mixed-type column. A variant or `null` slot is not checked for consistency.
    fn check_accumulator_types(
        &mut self,
        names: &[String],
        accumulators: &[(Option<SlotId>, SlotId)],
        kind: &str,
        id: FunctionId,
    ) -> bool {
        for (name, (read_slot, write_slot)) in names.iter().zip(accumulators) {
            let after = self.syms.type_of(*write_slot).clone();
            let Some(r) = read_slot else { continue };
            // A variant is compatible with any type, and a `null` meets any. A row that runs no trip keeps a variant
            // it held before, so the result is a variant.
            if *self.syms.type_of(*r) == DataType::Variant {
                // Safe to retype: the loop made `write_slot` after any open snapshot, and a restore drops every slot
                // made after its snapshot.
                self.syms.layout[*write_slot] = DataType::Variant;
                continue;
            }
            if *self.syms.type_of(*write_slot) == DataType::Variant {
                continue;
            }
            let before = self.syms.type_of(*r).clone();
            if before != after {
                self.err(Some(id), accumulator_type_change(name, kind, &before, &after));
                return false;
            }
        }
        true
    }

    /// A fresh guard slot: true where `inner` is a true Bool and `outer`, if there is one, is true; false everywhere
    /// else. So a guarded assignment keeps the prior value on a row where `inner` is null or not a Bool.
    fn and_guard(&mut self, outer: Option<SlotId>, inner: Ir, f: FunctionId) -> SlotId {
        let slot = self.syms.temp(DataType::Bool, Origin::Guard);
        self.emit(
            Op::Eval {
                ir: guard_ir(outer, inner),
            },
            slot,
            DataType::Bool,
            f,
        );
        slot
    }

    /// An `if`'s branches under `outer`, each in a region of its own that `block` compiles: arm 0 is `then`, arm 1
    /// `else`. An arm `arms` leaves out has no region. The condition is false where it is null or not a Bool, so the
    /// `else` takes that row.
    fn branches(
        &mut self,
        outer: Option<SlotId>,
        cond: Ir,
        arms: [bool; 2],
        f: FunctionId,
        mut block: impl FnMut(&mut Self, usize, SlotId),
    ) {
        let mut cond = flatten(is_true(cond));
        if arms == [true, true] {
            // Run once a row into one slot both branches read, so a row it fails on counts once. Under `outer`, so what
            // it notes on a row outside it is not the row's.
            let slot = self.syms.temp(DataType::Bool, Origin::Temp);
            cond = self.computed(cond, slot, Here { guard: outer, id: f });
        }
        // Each arm starts from what the `if` declared ahead and is not written yet, as the rows it takes do. After the
        // `if`, a name some arm wrote holds a value on some rows.
        let start = self.syms.unwritten.clone();
        let mut left = start.clone();
        for (arm, cond) in [(0, cond.clone()), (1, negate(cond))] {
            if arms[arm] {
                self.syms.unwritten = start.clone();
                let mask = self.begin(Region::Block, outer, Some(cond), f);
                block(self, arm, mask);
                self.end(mask, f);
                let after = self.syms.unwritten.take().unwrap_or_default();
                if let Some(left) = &mut left {
                    left.retain(|n| after.contains(n));
                }
            }
        }
        self.syms.unwritten = left;
    }

    /// Warns of each name the steps of `id` read before their branch of an `if` wrote it.
    fn note_unwritten_reads(&mut self, id: FunctionId) {
        for name in std::mem::take(&mut self.syms.read_unwritten) {
            self.warn(id, format!("`{name}` is read here before it is written, so it is null"));
        }
    }

    /// `if (cond) { then } else { else_ }` under `here`'s guard, `what` naming the condition where it is not a Bool. A
    /// condition with no branch still runs, for what it notes.
    fn if_stmt(&mut self, cond: &Expr, arms: [&[Stmt]; 2], what: &str, here: Here) {
        let Here { guard, id } = here;
        let Some(cond_ir) = self.expr_ast(cond, id) else {
            return;
        };
        let Some(cond_ir) = self.condition(cond_ir, what, id) else {
            return;
        };
        // `while (true)` is a loop that ends at a `break`.
        if what != WHILE_CONDITION || !matches!(cond_ir.kind, IrKind::Literal(Value::Bool(true))) {
            self.note_constant(&cond_ir, &condition_text(cond), id);
        }
        let present = [!arms[0].is_empty() || arms[1].is_empty(), !arms[1].is_empty()];
        self.branches(guard, cond_ir, present, id, |c, arm, mask| {
            c.code_block(
                arms[arm],
                Here {
                    guard: Some(mask),
                    ..here
                },
            )
        });
    }

    fn block(&mut self, body: &[Step], guard: Option<SlotId>) {
        for step in body {
            self.answer_probe(match step {
                Step::If { id, .. } => *id,
                Step::Function(f) => f.id,
            });
            match step {
                Step::If { id, cond, then, else_ } => {
                    let before = self.recorded();
                    let cond_ir = (self.expr(cond, *id)).and_then(|ir| self.condition(ir, "an `if` condition", *id));
                    if let Some(ir) = &cond_ir {
                        self.note_constant(ir, cond, *id);
                    }
                    self.in_field(before, "condition");
                    self.note_unwritten_reads(*id);
                    let Some(cond_ir) = cond_ir else {
                        continue;
                    };
                    let arms = [then, else_];
                    self.construct(&[], false, Here { guard, id: *id }, |c| {
                        c.branches(
                            guard,
                            cond_ir.clone(),
                            [true, !else_.is_empty()],
                            *id,
                            |c, arm, mask| c.block(arms[arm], Some(mask)),
                        );
                    });
                }
                Step::Function(f) => {
                    if f.disabled {
                        continue;
                    }
                    let mut every_row = f.filter.is_none();
                    let before = self.recorded();
                    let filter = (f.filter.as_ref()).map(|src| {
                        (
                            src,
                            self.expr(src, f.id).and_then(|ir| self.condition(ir, "a filter", f.id)),
                        )
                    });
                    let effective = match filter {
                        None => guard,
                        Some((src, filter)) => match filter {
                            // A filter of `true` is the field's own placeholder: every row, as no filter is.
                            Some(ir) if matches!(ir.kind, IrKind::Literal(Value::Bool(true))) => {
                                every_row = true;
                                guard
                            }
                            Some(ir) => {
                                self.note_constant(&ir, src, f.id);
                                Some(self.and_guard(guard, ir, f.id))
                            }
                            None => guard,
                        },
                    };
                    self.in_field(before, "filter");
                    // A filter is an `if` around the step, so a name the step first writes is declared ahead of it
                    // from the record's key, and the rows the filter skips keep the key.
                    let before = self.recorded();
                    if every_row {
                        self.function(
                            &f.kind,
                            Here {
                                guard: effective,
                                id: f.id,
                            },
                            guard,
                        );
                    } else {
                        self.construct(&[], false, Here { guard, id: f.id }, |c| {
                            c.function(
                                &f.kind,
                                Here {
                                    guard: effective,
                                    id: f.id,
                                },
                                guard,
                            )
                        });
                    }
                    if let Some(field) = text_field(&f.kind) {
                        self.in_field(before, field);
                    }
                    self.note_unwritten_reads(f.id);
                }
            }
        }
    }

    /// Compile the step `kind` as the code it lowers to: its own statements under `here`'s guard, its filter and the
    /// guard around it, and what comes after it under `outer`, the guard around it alone.
    fn function(&mut self, kind: &FunctionKind, here: Here, outer: Option<SlotId>) {
        let Here { id, .. } = here;
        let kind = match lower::names(kind) {
            Ok(kind) => kind,
            Err(message) => return self.err(Some(id), message),
        };
        let lowered = match &kind {
            FunctionKind::Comment { .. } => return,
            // Each assignment is a one-line code block, and compiles as one.
            FunctionKind::Eval { assignments } => {
                for (index, (target, src)) in assignments.iter().enumerate() {
                    let before = self.recorded();
                    match parse(src, Some(id)) {
                        Ok(value) => {
                            // The target is a setting of its own, so an error at its empty span is the target's.
                            let at_target = Some(Span::default());
                            match lower::assignment(target, value) {
                                Ok(assign) => self.code(&[assign], here),
                                Err(message) => self.errors.push(CompileError::new(Some(id), message).at(at_target)),
                            }
                            for e in self.since(before).filter(|e| e.span == at_target) {
                                (e.field, e.span) = (Some("target"), None);
                            }
                        }
                        Err(e) => self.errors.push(e),
                    }
                    self.attribute_to_assignment(before, index);
                }
                return;
            }
            FunctionKind::Code { body } => {
                let cut = self.probe_cut(id);
                let body = cut.as_deref().unwrap_or(body);
                match parse_block_shaped(body) {
                    Ok((stmts, shape)) => {
                        for ender in shape.unreachable {
                            self.warn(id, format!("nothing after `{ender}` in this block runs"));
                        }
                        let mut idle = Vec::new();
                        idle_statements(&stmts, &mut idle);
                        for span in idle {
                            let text = span.slice(body);
                            self.warn_at(id, span, format!("the result of `{text}` is not used"));
                        }
                        self.code(&stmts, here)
                    }
                    Err(e) => (self.errors).push(
                        CompileError::new(Some(id), format!("parse error in code block: {}", e.message))
                            .at(Some(e.span)),
                    ),
                }
                return;
            }
            FunctionKind::Drop { cond } => {
                let cond = match cond.trim() {
                    "" => None,
                    // Parsed as written, so its spans are places in the author's text.
                    _ => match parse(cond, Some(id)) {
                        Ok(e) => Some(e),
                        Err(e) => return self.errors.push(e),
                    },
                };
                lower::Lowered::from(lower::drop(cond))
            }
            FunctionKind::Rename { pairs } => lower::Lowered::from(lower::rename(pairs)),
            FunctionKind::Remove { fields } => lower::Lowered::from(lower::remove(fields)),
            FunctionKind::Parser {
                input,
                into,
                kind,
                declared,
            } => {
                if let ParserKind::Grok(_) = kind {
                    self.chosen = declared.iter().map(|d| d.name.clone()).collect();
                }
                lower::parser(input, into, kind, declared, |n| self.held(n))
            }
            FunctionKind::Lookup(step) => {
                // A Lookup step declares its outputs, and the object they go in, before the lookup runs, as a parser
                // does, so this arm types them. `lookup_call` then takes each output's type from the declaration this
                // arm made, as the type its name holds, so the two agree.
                let fields = match self.tables.get(&step.table) {
                    Some(Ok(t)) => t.fields.as_slice(),
                    _ => &[],
                };
                let mut typed = Vec::with_capacity(step.outputs.len());
                for path in &step.outputs {
                    let field = match tree::parse_name(path) {
                        Ok(field) => field,
                        Err(message) => return self.err(Some(id), message),
                    };
                    let declared = fields.iter().find(|f| f.name == *path);
                    typed.push(LookupOutput {
                        source: path.clone(),
                        field,
                        default: None,
                        ty: declared.map_or(DataType::Variant, |d| d.ty.clone()),
                        time_source: declared.and_then(|d| d.time_source.clone()),
                    });
                }
                lower::lookup(step, &typed, |n| self.held(n))
            }
            FunctionKind::Unroll {
                field,
                keep_parent_fields,
            } => lower::Lowered::from(vec![Stmt::Unroll {
                field: field.clone(),
                keep: *keep_parent_fields,
                span: Span::default(),
            }]),
        };
        // A step is the code it lowers to, compiled as code is.
        let expanded = (crate::expr::inline::expand(&lowered.body))
            .and_then(|body| Ok((body, crate::expr::inline::expand(&lowered.after)?)));
        let (body, after) = match expanded {
            Ok(both) => both,
            Err(e) => return self.err(Some(id), e.message),
        };
        self.settle(|c| {
            c.code_block(&body, here);
            c.code_block(&after, Here { guard: outer, ..here });
        });
        self.chosen.clear();
    }

    /// Compile the code `stmts` under `here`'s guard, each function it calls expanded.
    fn code(&mut self, stmts: &[Stmt], here: Here) {
        let Here { id, .. } = here;
        match crate::expr::inline::expand(stmts) {
            Ok(stmts) => self.settle(|c| c.code_block(&stmts, here)),
            Err(e) => self
                .errors
                .push(CompileError::new(Some(id), e.message).at(Some(e.span))),
        }
    }

    /// Compile a step, `f`, so each name it first writes `null` or `[]` has the type the writes after it blend to.
    /// A round that meets such a name binds it with no type and notes what its writes blend to; the step is compiled
    /// again with each first write declaring what was found. Each round can type what the one before left typeless,
    /// as a `map` over a `map`'s result. The rounds end when one finds nothing new, and a last one reports each name
    /// still typeless, or blended to a variant.
    fn settle(&mut self, f: impl Fn(&mut Self)) {
        let outer = self.untyped.take();
        let mut untyped = Untyped::default();
        for round in 1.. {
            let saved = self.snapshot();
            self.untyped = Some(untyped.clone());
            f(self);
            let found = std::mem::take(&mut self.untyped.as_mut().expect("set above").found);
            if found.is_empty() || untyped.last {
                break;
            }
            self.restore(saved);
            let changed = found.iter().any(|(at, _, _, t)| untyped.settled.get(at) != Some(t));
            untyped.settled.extend(found.into_iter().map(|(at, _, _, t)| (at, t)));
            // A round types at least one more first write, or changes nothing.
            untyped.last = !changed || round > untyped.settled.len();
        }
        self.untyped = outer;
    }

    /// Where `name`'s binding here is among the first writes `settle` has not typed yet.
    fn untyped_found(&self, name: &str) -> Option<usize> {
        let binding = self.syms.binding(name);
        let untyped = self.untyped.as_ref()?;
        untyped
            .found
            .iter()
            .rposition(|(_, n, b, _)| n == name && *b == binding)
    }

    /// The type the tree holds at `name`; null where it holds nothing.
    fn bound_type(&self, name: &str) -> DataType {
        self.syms
            .node(name)
            .map_or(DataType::Null, |n| node_type(&self.syms, n))
    }

    /// What the tree holds at `name`, for a step's declarations.
    fn held(&self, name: &str) -> lower::Held {
        match self.syms.node(name) {
            Some(node) => lower::Held::Bound(node_type(&self.syms, node)),
            // `$` is the record, which the tree names `""`.
            None if name == tree::ROOT => lower::Held::Bound(node_type(&self.syms, &Node::Object(self.syms.record()))),
            None if self.record_key(name, Span::default()).is_some() => lower::Held::Key,
            None => lower::Held::Free,
        }
    }
}

/// A slot is dead after its last read. One forward scan records each slot's last reading instruction; `Instr.reuse`
/// then offers a dead slot of the same storage shape (I64/F64/DateTime/Duration share one; `Str` never backs an I64).
///
/// Ingest slots and every slot of `tree` are read after the last instruction, by the serializer, and are never
/// offered.
fn liveness(plan: &mut Plan) {
    let n = plan.instrs.len();
    let mut last_read: Slots<usize> = plan.slot_layout.iter().map(|_| usize::MAX).collect();

    // A loop body's own slots live on the wave's batch, not this one. What the body reads from the outer batch is
    // gathered into the wave, so it is read here and is marked here.
    for (i, instr) in plan.instrs.iter().enumerate() {
        instr.reads(&mut |s| last_read[s] = i);
    }

    // A literal may stay one value only where the serializer is the last reader, because the serializer is the one
    // reader that takes the value instead of the rows: no instruction reads the slot, a loop body included.
    // `usize::MAX` still means that here, before the forced entries below. `reuse` never offers an unread slot, so it
    // survives a reader it did not see. This does not: an unread slot is the permission. Every reader of the outer
    // batch must mark here. The text slots the runtime reads, each `Placement` and `__destination.id`, take a
    // constant as the value in every row.
    for instr in &mut plan.instrs {
        instr.constant_ok = last_read[instr.out] == usize::MAX;
    }

    // `__source.bytes` is the record as read, as large as the record. A destination reads it from the record a row
    // came from, so it is held only while a step reads it: an unroll copies none of it into the rows it makes, and a
    // preview or a capture shows none on them.
    let payload = plan.tree.leaf(crate::plan::fields::SOURCE_BYTES);
    let runtime_filled = plan.ingest_slots;
    for slot in plan
        .tree
        .slots()
        .into_iter()
        .chain(plan.slot_layout.ids().take(runtime_filled))
    {
        if Some(slot) != payload {
            last_read[slot] = n;
        }
    }

    // An unroll copies each slot it keeps to every row it makes, so it releases one nothing reads after it: a local the
    // rest of the step leaves alone is not copied.
    for (i, instr) in plan.instrs.iter_mut().enumerate().take(n) {
        let out = instr.out;
        if let Op::Unroll { clear, .. } = &mut instr.op {
            for (s, &lr) in last_read.entries().take_while(|(s, _)| *s < out) {
                if (lr <= i || lr == usize::MAX) && !clear.contains(&s) {
                    clear.push(s);
                }
            }
        }
    }

    let mut last_reads: Vec<Vec<SlotId>> = vec![Vec::new(); n];
    for (s, &lr) in last_read.entries().skip(runtime_filled) {
        if let Some(at) = last_reads.get_mut(lr) {
            at.push(s);
        }
    }
    let mut available: Vec<SlotId> = Vec::new();
    for (i, last) in last_reads.into_iter().enumerate() {
        let out_ty = &plan.instrs[i].out_ty;
        if let Some(pos) = available
            .iter()
            .position(|&d| plan.slot_layout[d].same_storage_shape(out_ty))
        {
            plan.instrs[i].reuse = Some(available.remove(pos));
        }
        available.extend(last);
    }
}

/// Does any instruction read `slot`? A loop's body reads outer slots through its wave.
fn any_instr_reads(instrs: &[Instr], slot: SlotId) -> bool {
    instrs.iter().any(|i| {
        let mut found = false;
        i.reads(&mut |s| found |= s == slot);
        found
    })
}

pub(crate) fn walk_slots(ir: &Ir, f: &mut impl FnMut(SlotId)) {
    match &ir.kind {
        IrKind::Field(s) => f(*s),
        IrKind::Literal(_) | IrKind::Regex(_) => {}
        IrKind::Binary { lhs, rhs, .. } => {
            walk_slots(lhs, f);
            walk_slots(rhs, f);
        }
        IrKind::Unary { operand, .. } => walk_slots(operand, f),
        IrKind::Ternary { cond, then, else_ } => {
            walk_slots(cond, f);
            walk_slots(then, f);
            walk_slots(else_, f);
        }
        IrKind::Call { args, .. } | IrKind::ObjectOp { args, .. } => args.iter().for_each(|a| walk_slots(a, f)),
        IrKind::Index { base, index } => {
            walk_slots(base, f);
            walk_slots(index, f);
        }
        IrKind::Coerce { value, .. } | IrKind::Unclaimed(value) => walk_slots(value, f),
        IrKind::SetElement { array, index, value } => {
            walk_slots(array, f);
            walk_slots(index, f);
            walk_slots(value, f);
        }
        IrKind::Array(v) | IrKind::ConcatN(v) | IrKind::AndN(v) | IrKind::OrN(v) | IrKind::CoalesceN(v) => {
            v.iter().for_each(|x| walk_slots(x, f))
        }
        IrKind::Object { fields, unclaimed } => {
            fields.iter().for_each(|(_, x)| walk_slots(x, f));
            unclaimed.iter().for_each(|x| walk_slots(x, f));
        }
        IrKind::Merge(layers) => layers.iter().flat_map(Layer::children).for_each(|x| walk_slots(x, f)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::batch::Batch;
    use crate::core::buffer::BufferPool;
    use crate::core::ctx::Ctx;
    use crate::core::error::ErrorSink;
    use crate::plan::config::{FunctionConfig, PipelineConfig};
    use crate::plan::fields::SourceMeta;

    fn eval_pipeline(assignments: &[(&str, &str)]) -> PipelineConfig {
        PipelineConfig {
            id: 0,
            name: "p".into(),
            body: vec![Step::Function(FunctionConfig::new(
                FunctionId::new(0),
                FunctionKind::Eval {
                    assignments: assignments
                        .iter()
                        .map(|(t, e)| (t.to_string(), e.to_string()))
                        .collect(),
                },
            ))],
            step_ids: vec!["eval-1".into()].into(),
            lookup_tables: Default::default(),
            grok_patterns: Default::default(),
            produces: Vec::new(),
        }
    }

    /// `plan` over `rows` records: each output row as JSON, and the batch after, to read a slot's column from.
    fn run_rows(plan: &Plan, rows: usize, pool: &mut BufferPool) -> (Vec<serde_json::Value>, Batch) {
        let mut errors = ErrorSink::new();
        let mut batch = Batch::new(&plan.slot_layout, rows, 0);
        let mut ctx = Ctx::new(pool, &mut errors);
        let out = crate::plan::output::run_to_json(plan, &mut batch, &mut ctx);
        (out.iter().map(|r| serde_json::from_slice(r).unwrap()).collect(), batch)
    }

    /// A literal only the serializer reads stays one value for the batch. Read by anything else -- the very next
    /// assignment will do -- and it is rows, because every accessor refuses an unexpanded constant.
    #[test]
    fn only_an_unread_literal_slot_keeps_its_constant() {
        let p = eval_pipeline(&[("kept", r#""x""#), ("read", r#""y""#), ("uses_read", r#"read + "z""#)]);
        let plan = compile(&p, &SourceMeta::KAFKA).unwrap();
        let mut pool = BufferPool::new();
        let (rows, batch) = run_rows(&plan, 2, &mut pool);
        let column = |name: &str| batch.peek(plan.tree.leaf(name).unwrap());
        assert!(
            column("kept").constant_value().is_some(),
            "only the serializer reads it"
        );
        assert!(
            column("read").constant_value().is_none(),
            "`uses_read` reads it, so it has to be rows"
        );
        assert!(
            rows.iter().all(|r| r["kept"] == "x"),
            "the value is written on every row: {rows:?}"
        );
        batch.reclaim(&mut pool);
    }

    fn code_pipeline(body: &str) -> PipelineConfig {
        let mut p = eval_pipeline(&[]);
        p.body = vec![Step::Function(FunctionConfig::new(
            FunctionId::new(0),
            FunctionKind::Code { body: body.into() },
        ))];
        p
    }

    /// `__destination.bloomFilters` takes only lists of names written out in the code, whichever step or statement
    /// writes it, and its errors name the step.
    #[test]
    fn bloom_filters_are_lists_written_out_in_the_code() {
        let check = |body: &str| match compile(&code_pipeline(body), &SourceMeta::KAFKA) {
            Ok(_) => None,
            Err(errors) => {
                assert_eq!(errors[0].function, Some(FunctionId::new(0)), "{body}");
                Some(errors.into_iter().map(|e| e.message).collect::<Vec<_>>().join("; "))
            }
        };
        let record = r#"a = "x"; b = "y"; "#;
        for taken in [
            r#"__destination.bloomFilters = ["a", "b"];"#,
            r#"__destination.bloomFilters: array<str> = ["a"];"#,
            r#"__destination.bloomFilters: array<str> = [];"#,
            r#"__destination.bloomFilters = ["a"] as array<variant> as array<str>;"#,
            r#"__destination = { table: "t", bloomFilters: ["a"] };"#,
            r#"if (a == "x") { __destination.bloomFilters = ["a"]; } else { __destination.bloomFilters = ["b"]; }"#,
            r#"if (a == "x") { __destination.bloomFilters = ["a"]; } else if (b == "y") { b = "z"; }"#,
            r#"__destination.bloomFilters = ["a"]; if (a == "x") { __destination.bloomFilters = ["b"]; }"#,
            r#"for (let x of a.split(",")) { if (x == "y") { __destination.bloomFilters = ["b"]; } }"#,
            r#"__destination.bloomFilters = ["a"]; __destination.bloomFilters = null;"#,
            r#"function on(t) { __destination.table = t; __destination.bloomFilters = ["a"]; } on("t");"#,
        ] {
            assert_eq!(check(&format!("{record}{taken}")), None, "{taken}");
        }
        for refused in [
            r#"let names = ["a"]; __destination.bloomFilters = names;"#,
            r#"names = ["a"]; __destination.bloomFilters = names;"#,
            r#"__destination.bloomFilters = [a];"#,
            r#"__destination.bloomFilters = ["a" + b];"#,
            r#"__destination.bloomFilters = ["a", null];"#,
            r#"__destination.bloomFilters = "a";"#,
            r#"__destination.bloomFilters: array<variant> = ["a"];"#,
            r#"__destination.bloomFilters = ["a"] as array<variant>;"#,
            r#"__destination: { bloomFilters: array<variant> } = { bloomFilters: ["a"] };"#,
            r#"__destination.bloomFilters: array<variant> = null; if (a == "x") { __destination.bloomFilters = ["a"]; }"#,
            r#"__destination.bloomFilters = a.split(",");"#,
            r#"__destination.bloomFilters = ["a"].concat(a.split(","));"#,
            r#"__destination.bloomFilters = ["a"]; __destination.bloomFilters = __destination.bloomFilters.push(b);"#,
            r#"__destination.bloomFilters = ["a"]; __destination.bloomFilters[0] = b;"#,
            r#"__destination.bloomFilters = ["a"]; for (let x of a.split(",")) { __destination.bloomFilters = __destination.bloomFilters.push(x); }"#,
            r#"if (a == "x") { __destination.bloomFilters = a.split(","); }"#,
            r#"for (let x of a.split(",")) { __destination.bloomFilters = [x]; }"#,
            r#"__destination.bloomFilters = ["a"]; names = a.split(","); Object.assign(__destination, { bloomFilters: names });"#,
            r#"__destination: { bloomFilters: array<str> } = json(a);"#,
        ] {
            let why = check(&format!("{record}{refused}")).unwrap_or_else(|| panic!("{refused} is taken"));
            assert!(
                why.contains("takes a list of field names written in quotes"),
                "{refused}: {why}"
            );
        }
    }

    /// `__destination.sortOrder` is held to the same rules, and names a field that is true or false too.
    #[test]
    fn a_sort_order_is_a_list_of_fields_of_the_final_record_written_out_in_the_code() {
        let check = |value: &str| {
            let body = format!(
                r#"s = "x"; ok = true; l = ["x"]; source = {{ ip: "10.0.0.1" }}; __destination.sortOrder = {value};"#
            );
            let errors = compile(&code_pipeline(&body), &SourceMeta::KAFKA).err()?;
            Some(errors.into_iter().map(|e| e.message).collect::<Vec<_>>().join("; "))
        };
        assert_eq!(check(r#"["source.ip", "ok", "s"]"#), None);
        assert_eq!(check("[] as array<str>"), None, "no sort order");
        for (value, why) in [
            (
                "[s]",
                "`__destination.sortOrder` takes a list of field names written in quotes",
            ),
            (
                r#"["host"]"#,
                "`__destination.sortOrder` names `host`, which is not a field of the pipeline's record",
            ),
            (
                r#"["s", "l"]"#,
                "`__destination.sortOrder` names `l`, which is not text",
            ),
        ] {
            let said = check(value).unwrap_or_else(|| panic!("{value} is taken"));
            assert!(said.contains(why), "{value}: {said}");
        }
    }

    /// `__destination.columnDescriptions` takes text written out in the code for each field, by its key or its whole path
    /// in quotes, and the last text for a field is its description.
    #[test]
    fn column_descriptions_are_text_written_out_in_the_code() {
        let record = r#"a = "x"; source = { ip: "10.0.0.1" }; users = [{ name: "n" }]; "#;
        let described = |body: &str| {
            let plan = compile(&code_pipeline(&format!("{record}{body}")), &SourceMeta::KAFKA)
                .unwrap_or_else(|e| panic!("{body}: {e:?}"));
            assert!(plan.warnings.is_empty(), "{body}: {:?}", plan.warnings);
            (plan.column_descriptions.into_iter())
                .map(|(path, (_, text))| format!("{path}={text}"))
                .collect::<Vec<_>>()
                .join(",")
        };
        for (body, expected) in [
            (r#"__destination.columnDescriptions.a = "one";"#, "a=one"),
            (
                r#"__destination.columnDescriptions.source.ip = "one";"#,
                "source.ip=one",
            ),
            (
                r#"__destination.columnDescriptions["source.ip"] = "one"; __destination.columnDescriptions.source = "two";"#,
                "source=two,source.ip=one",
            ),
            (
                r#"__destination.columnDescriptions.users.name = "one";"#,
                "users.name=one",
            ),
            (
                r#"__destination.columnDescriptions = { a: "one", source: { ip: "two" } };"#,
                "a=one,source.ip=two",
            ),
            (
                r#"__destination.columnDescriptions = { a: "one", "source.ip": "two" };"#,
                "a=one,source.ip=two",
            ),
            (
                r#"if (a == "x") { __destination.columnDescriptions.a = "one"; }"#,
                "a=one",
            ),
            (
                r#"__destination.columnDescriptions.a = "one"; __destination.columnDescriptions.a = null;"#,
                "",
            ),
            (
                r#"__destination.columnDescriptions.a = "one"; __destination.columnDescriptions.a = " ";"#,
                "",
            ),
            (
                r#"__destination.columnDescriptions.a = "one"; __destination.columnDescriptions = null;"#,
                "",
            ),
            (
                r#"__destination.columnDescriptions = { a: "one", source: { ip: "two" } }; __destination.columnDescriptions.source = null;"#,
                "a=one",
            ),
            (
                r#"__destination.columnDescriptions = { a: "one", source: { ip: "two" } }; __destination.columnDescriptions = { a: "three" };"#,
                "a=three",
            ),
            (
                r#"__destination.columnDescriptions = { a: "one", source: { ip: "two" } }; delete(__destination.columnDescriptions.a);"#,
                "source.ip=two",
            ),
        ] {
            assert_eq!(described(body), expected, "{body}");
        }
        for refused in [
            "__destination.columnDescriptions.a = a;",
            r#"__destination.columnDescriptions.a = "of " + a;"#,
            "__destination.columnDescriptions.a = 1;",
            r#"__destination.columnDescriptions = "one";"#,
            "__destination.columnDescriptions = json(a);",
            r#"for (let x of a.split(",")) { __destination.columnDescriptions.a = x; }"#,
        ] {
            let errors = compile(&code_pipeline(&format!("{record}{refused}")), &SourceMeta::KAFKA)
                .err()
                .unwrap_or_else(|| panic!("{refused} is taken"));
            assert_eq!(errors[0].function, Some(FunctionId::new(0)));
            assert!(
                errors[0].message.contains("takes text written in quotes"),
                "{refused}: {errors:?}"
            );
        }
    }

    /// A description of a field the final record lacks is a warning, since a table is written without it.
    #[test]
    fn describing_a_field_the_record_lacks_is_a_warning() {
        let of = |path: &str| {
            warnings(&format!(
                r#"a = "x"; __hidden = "x"; __destination.columnDescriptions{path} = "one";"#
            ))
        };
        assert!(of(".a").is_empty());
        for (path, name) in [(".b", "b"), (".a.b", "a.b"), (".__hidden", "__hidden")] {
            let expected = format!(
                "`__destination.columnDescriptions` describes `{name}`, which is not a field of the pipeline's record"
            );
            assert_eq!(of(path), [expected]);
        }
    }

    /// A list names fields of the final record that a bloom filter takes: one a later step deletes or renames is not
    /// one, and one a later step writes is.
    #[test]
    fn bloom_filters_name_fields_of_the_final_record() {
        let check = |name: &str, after: &str| {
            let body = format!(
                r#"s = "x"; n = 1; f = 1.5; at = now(); b = encode(s, "utf-8"); ok = true; l = ["x"]; v: variant = s;
                   source = {{ ip: "10.0.0.1", up: true }}; __hidden = "x"; $["a.b"] = "x"; $["a-b"] = "x";
                   __destination.bloomFilters = ["{name}"]; {after}"#
            );
            let errors = compile(&code_pipeline(&body), &SourceMeta::KAFKA).err()?;
            Some(errors.into_iter().map(|e| e.message).collect::<Vec<_>>().join("; "))
        };
        for name in ["s", "n", "f", "at", "b", "source.ip", "a-b"] {
            assert_eq!(check(name, ""), None, "{name}");
        }
        assert_eq!(check("late", r#"late = "x";"#), None);
        for (name, after, why) in [
            ("src_pi", "", "`src_pi`, which is not a field of the pipeline's record"),
            ("source.pi", "", "is not a field"),
            ("s.ip", "", "is not a field"),
            ("", "", "is not a field"),
            ("a.b", "", "is not a field"),
            ("v.x", "", "is not a field"),
            ("__hidden", "", "is not a field"),
            ("s", "$ = { n: n };", "is not a field"),
            ("s", "$ = { moved: s };", "is not a field"),
            ("source", "", "which is not text"),
            ("ok", "", "which is not text"),
            ("source.up", "", "which is not text"),
            ("l", "", "which is not text"),
            ("v", "", "which is not text"),
        ] {
            let said = check(name, after).unwrap_or_else(|| panic!("{name} is taken"));
            assert!(said.contains(why), "{name}: {said}");
        }
    }

    /// A name read from the fields an open record's source does not declare is said to be one; a name a parse leaves
    /// unclaimed is a variant, as anywhere.
    #[test]
    fn a_name_the_source_does_not_declare_is_said_so() {
        let meta = SourceMeta::KAFKA
            .decoding_avro(vec![("f".into(), DataType::Str)])
            .unwrap();
        let error = |body: &str| compile(&code_pipeline(body), &meta).expect_err(body)[0].message.clone();
        assert_eq!(
            error("Object.assign($, json(_raw))"),
            "`_raw` is not a field this source declares. Read a field it declares, or give `_raw` a type to read it \
             from the record's other fields -- `_raw: str = _raw;`"
        );
        assert!(error("Object.assign($, json(f)); x = z.trim()").starts_with("`z` is a variant"));
    }

    /// The tag field is typed where the record writer puts it: a quoted key is one key, dots and all.
    #[test]
    fn the_tag_field_is_typed_at_the_keys_its_name_spells() {
        let plan = compile(&code_pipeline("x = 1"), &SourceMeta::NONE).unwrap();
        let tag = crate::plan::output::tag_type();
        let at = |name: &str| {
            let DataType::Struct(fields, _) = crate::plan::dictionary::record_type(&plan, name) else {
                unreachable!("a record is a struct")
            };
            fields.into_iter().find(|(k, _)| k == "a").map(|(_, ty)| ty)
        };
        let st = |key: &str, ty| DataType::Struct(vec![(key.to_string(), ty)], false);
        assert_eq!(at(r#"a["b.c"]"#), Some(st("b.c", tag.clone())));
        assert_eq!(at("a.b.c"), Some(st("b", st("c", tag))));
    }

    /// A filter of `true` runs the step on every row, as no filter does: what it deletes leaves the record, and it
    /// computes no guard.
    #[test]
    fn a_filter_of_true_is_no_filter() {
        let compiled = |filter: Option<&str>| {
            let mut p = code_pipeline("Object.assign($, json(_raw)); x = when; delete(when)");
            let Step::Function(f) = &mut p.body[0] else {
                unreachable!("one step")
            };
            f.filter = filter.map(Into::into);
            let plan = compile(&p, &SourceMeta::NONE).unwrap();
            let record = crate::plan::dictionary::record_type(&plan, "t");
            (crate::plan::dictionary::fields(&record), plan.slot_layout.len())
        };
        let (fields, slots) = compiled(None);
        assert!(!fields.iter().any(|(n, _)| n == "when"), "{fields:?}");
        assert_eq!(compiled(Some("true")), (fields, slots));
        // Any other filter leaves the rows it skips as they were.
        let (filtered, _) = compiled(Some("_raw != \"\""));
        assert!(filtered.iter().any(|(n, _)| n == "when"), "{filtered:?}");
    }

    /// A Remove step takes its fields out of the record, as `delete` does; under a filter it clears them on the rows
    /// selected and the record keeps them.
    #[test]
    fn a_remove_step_takes_its_fields_out_of_the_record() {
        let compiled = |fields: &[&str], filter: Option<&str>| {
            let mut p = code_pipeline("Object.assign($, json(_raw)); x = when; y = 1; o = {a: 1, b: 2}");
            let mut remove = FunctionConfig::new(
                FunctionId::new(1),
                FunctionKind::Remove {
                    fields: fields.iter().map(|f| f.to_string()).collect(),
                },
            );
            remove.filter = filter.map(Into::into);
            p.body.push(Step::Function(remove));
            p.step_ids.push("remove-1".into());
            compile(&p, &SourceMeta::NONE).map(|plan| {
                let record = crate::plan::dictionary::record_type(&plan, "t");
                crate::plan::dictionary::fields(&record)
                    .into_iter()
                    .map(|(n, _)| n)
                    .collect::<Vec<_>>()
            })
        };
        let names = compiled(&["when", "y"], None).unwrap();
        assert!(names.contains(&"x".to_string()), "{names:?}");
        assert!(!names.iter().any(|n| n == "when" || n == "y"), "{names:?}");
        let filtered = compiled(&["when", "y"], Some("_raw != \"\"")).unwrap();
        assert!(
            filtered.iter().any(|n| n == "when") && filtered.iter().any(|n| n == "y"),
            "{filtered:?}"
        );
        assert_eq!(compiled(&["", " "], None).unwrap(), compiled(&[], None).unwrap());
        // A name twice, or under an object also named, goes with the first or the object.
        assert_eq!(compiled(&["y", "y"], None).unwrap(), compiled(&["y"], None).unwrap());
        assert_eq!(compiled(&["o", "o.a"], None).unwrap(), compiled(&["o"], None).unwrap());
    }

    fn warnings(body: &str) -> Vec<String> {
        let plan = compile(&code_pipeline(body), &SourceMeta::KAFKA).unwrap_or_else(|e| panic!("{body}: {e:?}"));
        plan.warnings.into_iter().map(|w| w.message).collect()
    }

    /// What compiles but is likely a mistake is a warning; what is read, or what the record holds at the end, is not.
    #[test]
    fn an_unread_write_is_a_warning() {
        assert_eq!(warnings("let n = 1; x = 2"), ["the local `n` is never read"]);
        assert_eq!(
            warnings("x = 1; x = 2"),
            ["`x` is written again before anything reads it"]
        );
        // Beside a parse into the record, which writes `x` again with what it finds there.
        assert_eq!(
            warnings("x = 1; x = 2; Object.assign($, json(_raw))"),
            ["`x` is written again before anything reads it"]
        );
        assert_eq!(
            warnings("x = 1; delete(x)"),
            ["`x` is deleted before anything reads it"]
        );
        // The copy of `g` the unroll makes is the local's.
        assert_eq!(
            warnings("a = [1, 2]; let g = a; unroll(a, false); g = [3];"),
            [
                "`g` is written again before anything reads it",
                "the local `g` is never read"
            ]
        );
        // A local written again is read after, but not its first value.
        assert_eq!(
            warnings("let n = 0; n = parseInt(_raw); x = n"),
            ["`n` is written again before anything reads it"]
        );
        // A copy shares its value: the name that lets it go is the one said.
        assert_eq!(
            warnings("let n = parseInt(_raw); x = n; x = 2"),
            ["`x` is written again before anything reads it"]
        );
        assert_eq!(
            warnings("a = 1; b = a; a = 2; b = 3"),
            ["`b` is written again before anything reads it"]
        );
        assert_eq!(
            warnings("a = 1; b = 5; b = a; a = 2; b = 3"),
            ["`b` is written again before anything reads it"]
        );
        assert_eq!(
            warnings("a = 1; move(a, b); b = 2"),
            ["`b` is written again before anything reads it"]
        );
        for body in [
            "let n = 1; x = n",
            "x = 1; x = x + 1",
            "x = 1; if (_raw == \"a\") { x = 2 }",
            "let n = 0; for (let v of [1, 2]) { n = n + v } x = n",
            "x = [1, 2].map(v => v * 2)",
            "_raw = \"a\"",
            "x: str; x = \"a\"",
            "x = null; x = 2",
            // Replaced with the record, not deleted.
            "x = 1; $ = {y: 2}",
            // A parse into the record writes each field it holds, its own input too, with what it finds there.
            "body = _raw; Object.assign($, json(body)); body = null",
        ] {
            assert_eq!(warnings(body), Vec::<String>::new(), "{body}");
        }
    }

    /// A parser's declared field holds null until the parse writes it, which loses no value.
    #[test]
    fn a_parsed_field_is_no_unread_write() {
        let mut p = eval_pipeline(&[]);
        let field = |name: &str| DeclaredField {
            name: name.into(),
            ty: DataType::Str,
            time_source: None,
        };
        p.body = vec![
            Step::Function(FunctionConfig::new(
                FunctionId::new(0),
                FunctionKind::Parser {
                    input: "_raw".into(),
                    into: tree::ROOT.to_string(),
                    kind: ParserKind::Json { split_dots: false },
                    declared: vec![field("srcip"), field("service")],
                },
            )),
            Step::Function(FunctionConfig::new(
                FunctionId::new(1),
                FunctionKind::Drop {
                    cond: r#"service == "NTP""#.into(),
                },
            )),
        ];
        p.step_ids = vec!["parse-1".into(), "drop-1".into()].into();
        let plan = compile(&p, &SourceMeta::KAFKA).unwrap();
        assert_eq!(plan.warnings, Vec::new());
    }

    /// What follows `drop()`, `return`, `break` or `continue` in its block never runs.
    #[test]
    fn code_that_never_runs_is_a_warning() {
        assert_eq!(warnings("drop(); x = 1"), ["nothing after `drop()` in this block runs"]);
        assert_eq!(
            warnings("for (let v of [1]) { continue; x = v }"),
            ["nothing after `continue` in this block runs"]
        );
        assert_eq!(warnings("if (_raw == \"a\") { drop() } x = 1"), Vec::<String>::new());
    }

    /// A statement that only gives a value is a warning, wherever it stands; one that could do more is not.
    #[test]
    fn a_result_nothing_uses_is_a_warning() {
        let given = "a = [1]; x = 1; function set(v) { y = v; return v; }";
        for statement in [
            "a.push(2)",
            "push(a, 2)",
            "_raw.trim().toLowerCase()",
            "x == 2",
            "x + 1 > 2 && x < 3",
            "(x == 2)",
            "!(x == 2)",
            "x == 2 ? 1 : 3",
            "-x",
            "a[0]",
            "x as str",
            "keys({k: x})",
            "(x + 1) * 2",
            "(_raw + _raw).trim()",
            "a.map(v => v * 2)",
            "a.filter(v => { return v > 1; })",
        ] {
            let want = format!("the result of `{statement}` is not used");
            for body in [
                format!("{given} {statement};"),
                format!("{given} if (_raw == \"a\") {{ {statement} }}"),
                format!("{given} for (let i of [1, 2]) {{ {statement}; }}"),
                format!("{given} function f() {{ {statement}; z = 1; }} f();"),
                format!("{given} let f = v => {{ {statement}; z = v; }}; f(1);"),
                format!("{given} z = a.map(v => {{ {statement}; return v; }});"),
            ] {
                assert_eq!(warnings(&body), [want.as_str()], "{body}");
            }
        }
        for statement in [
            "set(2)",
            "a.push(set(2))",
            "a.map(set)",
            "a.map(v => set(v))",
            "a.map(v => { y = v; return v; })",
            "a = a.push(2)",
            "drop()",
        ] {
            assert_eq!(
                warnings(&format!("{given} {statement};")),
                Vec::<String>::new(),
                "{statement}"
            );
        }
    }

    /// A condition that holds on every row, or on none, is a warning; one a row decides is not.
    #[test]
    fn a_condition_always_the_same_is_a_warning() {
        let n = "let n = parseInt(_raw);";
        assert_eq!(
            warnings(&format!("{n} if (n == n) {{ x = 1 }}")),
            ["`n == n` is always true"]
        );
        assert_eq!(
            warnings(&format!("{n} if (n < n) {{ x = 1 }}")),
            ["`n < n` is always false"]
        );
        assert_eq!(warnings("if (true) { x = 1 }"), ["`true` is always true"]);
        let fine =
            format!("{n} if (n <= n) {{ x = 1 }} let i = 0; while (true) {{ i += 1; if (i > 2) {{ break }} }} y = i");
        assert_eq!(warnings(&fine), Vec::<String>::new());
        let continued = "for (let v of [1]) { switch (v) { case 1: y = 1; continue; default: y = 2 } }";
        assert_eq!(warnings(continued), Vec::<String>::new());
        for body in [
            "let f = 0.5; if (f == f) { x = 1 }",
            "if (_raw == \"a\") { x = 1 }",
            "if (now() == now()) { x = 1 }",
        ] {
            assert_eq!(warnings(body), Vec::<String>::new(), "{body}");
        }
    }

    /// A restore drops the slots made since its snapshot and keeps the ones made before.
    #[test]
    fn a_restore_drops_the_slots_made_since_its_snapshot() {
        let p = code_pipeline("");
        let mut c = Compiler::new(&p, &ingest_fields(&SourceMeta::KAFKA), None);
        let kept = c.syms.temp(DataType::Bool, Origin::Temp);
        let next = c.syms.next_slot();
        let saved = c.snapshot();
        c.syms.temp(DataType::Str, Origin::Temp);
        c.restore(saved);
        assert_eq!(c.syms.next_slot(), next);
        assert_eq!(c.syms.origins.next_id(), next);
        assert_eq!(*c.syms.type_of(kept), DataType::Bool);
        assert_eq!(c.syms.origins[kept].slot, kept);
    }

    /// A slot is offered for reuse only after its last reader has run, and every slot that dies is offered then.
    #[test]
    fn a_dead_slot_is_offered_after_its_last_read() {
        let body: String = (0..50)
            .map(|i| format!("let t{i} = parseInt(_raw) + {i}; x{i} = t{i} * 2; "))
            .collect();
        let plan = compile(&code_pipeline(&body), &SourceMeta::KAFKA).unwrap();
        let mut offered = 0;
        for (i, instr) in plan.instrs.iter().enumerate() {
            let Some(dead) = instr.reuse else { continue };
            offered += 1;
            for later in &plan.instrs[i..] {
                later.reads(&mut |s| assert_ne!(s, dead, "instruction {i} reuses a slot read later"));
            }
        }
        assert!(offered > 0, "no slot was offered");
    }

    /// A warning about one part of a step's text says which part, and which setting holds it.
    #[test]
    fn a_warning_says_where_it_is() {
        let places = |p: &PipelineConfig, texts: &[&str]| -> Vec<(Option<&'static str>, Option<u32>, String)> {
            let plan = compile(p, &SourceMeta::KAFKA).unwrap();
            let placed = plan.warnings.iter().zip(texts);
            let placed = placed.map(|(w, text)| (w.field, w.assignment_index, w.span.unwrap().slice(text).to_string()));
            assert_eq!(plan.warnings.len(), texts.len(), "{:?}", plan.warnings);
            placed.collect()
        };
        let at = |field, text: &str| (Some(field), None, text.to_string());

        let body = "f = [1]; f = f.push(2); f.push(2); if (true) { f.push(2); } let f = 3; y = f;";
        let mut p = code_pipeline(body);
        let plan = compile(&p, &SourceMeta::KAFKA).unwrap();
        let mut spans: Vec<_> = (plan.warnings.iter())
            .map(|w| (w.span.unwrap().start, w.span.unwrap().slice(body), w.field))
            .collect();
        spans.sort();
        let starts = [24, 39, 47, 64];
        let texts = ["f.push(2)", "true", "f.push(2)", "f"];
        let want: Vec<_> = (starts.into_iter().zip(texts))
            .map(|(start, text)| (start, text, Some("body")))
            .collect();
        assert_eq!(spans, want);

        let one = |kind, filter: Option<&str>| {
            let mut f = FunctionConfig::new(FunctionId::new(0), kind);
            f.filter = filter.map(Into::into);
            vec![Step::Function(f)]
        };
        let drop = |cond: &str| FunctionKind::Drop { cond: cond.into() };
        p.body = one(drop("_raw == \"a\""), Some(" (_raw != _raw)"));
        assert_eq!(places(&p, &[" (_raw != _raw)"]), [at("filter", "(_raw != _raw)")]);
        p.body = one(drop(" false"), None);
        assert_eq!(places(&p, &[" false"]), [at("condition", "false")]);

        // Two assignments with the same mistake at the same place are two warnings, each on its own row.
        let src = "[1].map(v => { if (true) { return v; } return 2; })";
        let assignments = vec![("a".into(), src.into()), ("b".into(), src.into())];
        p.body = one(FunctionKind::Eval { assignments }, None);
        let row = |i| (Some("expr"), Some(i), "true".to_string());
        assert_eq!(places(&p, &[src, src]), [row(0), row(1)]);

        p.body = vec![Step::If {
            id: FunctionId::new(0),
            cond: " true".into(),
            then: Vec::new(),
            else_: Vec::new(),
        }];
        assert_eq!(places(&p, &[" true"]), [at("condition", "true")]);
    }

    /// A function's code is compiled at each call, and a mistake in it is one warning.
    #[test]
    fn a_function_called_twice_warns_once() {
        assert_eq!(
            warnings("function f(v) { if (true) { return v; } return 2; } x = f(1); y = f(2);"),
            ["`true` is always true"]
        );
    }

    /// A local named as a field hides it from the code after it.
    #[test]
    fn a_local_hiding_a_field_is_a_warning() {
        assert_eq!(
            warnings("x = 1; let x = 2; y = x + 1"),
            ["the local `x` hides the field `x`"]
        );
        assert_eq!(warnings("let x = 2; y = x + 1"), Vec::<String>::new());
    }

    /// The warnings of `body` over a record that holds only the fields its source declares.
    fn closed_warnings(body: &str) -> Vec<String> {
        let plan = compile(&code_pipeline(body), &SourceMeta::NONE).unwrap_or_else(|e| panic!("{body}: {e:?}"));
        plan.warnings.into_iter().map(|w| w.message).collect()
    }

    /// An `if` declares what it writes ahead of itself, so a branch that reads a name before it writes it reads null.
    #[test]
    fn a_read_before_its_branch_writes_the_name_is_a_warning() {
        let early = ["`x` is read here before it is written, so it is null"];
        assert_eq!(closed_warnings(r#"if (_raw == "a") { y = x; x = 1 }"#), early);
        // The other branch's write is not on this branch's rows.
        assert_eq!(closed_warnings(r#"if (_raw == "a") { x = 1 } else { y = x }"#), early);
        assert_eq!(
            closed_warnings(r#"if (_raw == "a") { if (_raw == "b") { y = x } x = 1 }"#),
            early
        );
        assert_eq!(
            closed_warnings(r#"if (_raw == "a") { x = 1; y = x }"#),
            Vec::<String>::new()
        );
        // After an inner `if` that wrote it, it holds a value on the rows that `if` took.
        assert_eq!(
            closed_warnings(r#"if (_raw == "a") { if (_raw == "b") { x = 1 } y = x }"#),
            Vec::<String>::new()
        );
        // A write before the `if`, in the construct that holds it, is on every row the `if` takes.
        assert_eq!(
            closed_warnings(r#"try { x = 1; if (_raw == "a") { y = x } } catch (e) {}"#),
            Vec::<String>::new()
        );
        // An object literal copies what it names.
        assert_eq!(closed_warnings(r#"if (_raw == "a") { y = {a: x}; x = 1 }"#), early);
        // A loop reads what its last trip wrote.
        assert_eq!(
            closed_warnings(r#"if (_raw == "a") { let i = 0; while (i < 2) { y = x; x = 1; i = i + 1 } }"#),
            Vec::<String>::new()
        );
        assert_eq!(
            closed_warnings(r#"if (_raw == "a") { let i = 0; while (i < 2) { x = 1; i = i + 1 } y = x }"#),
            Vec::<String>::new()
        );
        assert_eq!(
            closed_warnings(r#"if (_raw == "a") { x = 0; let i = 0; while (i < 2) { x = x + 1; i = i + 1 } }"#),
            Vec::<String>::new()
        );
    }

    /// A read of a whole local is no early read of a key that a later `if` adds to it, inside a function or outside
    /// one.
    #[test]
    fn a_read_of_a_local_before_an_if_adds_a_key_is_no_warning() {
        let adds = r#"let o = {}; if (_raw == "b") { o.a = 1; } y = o; if (_raw == "c") { o.c = 2; } w = o.c;"#;
        for body in [
            format!(r#"if (_raw == "a") {{ {adds} }}"#),
            format!(
                r#"function f(s: str) {{ {} return 1; }} if (_raw == "a") {{ z = f(_raw); }}"#,
                adds.replace("y = o;", "let y = o;")
            ),
        ] {
            assert_eq!(closed_warnings(&body), Vec::<String>::new(), "{body}");
        }
    }

    /// The slot `plan`'s unroll writes, the array it consumes, and the slots it releases.
    fn unroll_of(plan: &Plan) -> (SlotId, SlotId, &[SlotId]) {
        plan.instrs
            .iter()
            .find_map(|i| match &i.op {
                Op::Unroll { array, clear } => Some((i.out, *array, clear.as_slice())),
                _ => None,
            })
            .unwrap()
    }

    /// An unroll releases the array it consumes. It does so even when the source fills the array and the unroll keeps the
    /// parent fields. Nothing else would release it, and each new row would have a copy of the whole array.
    #[test]
    fn an_unroll_releases_the_array_it_consumes() {
        let metrics = SourceMeta::otlp(crate::plan::fields::Signal::Metrics);
        for keep in [false, true] {
            let plan = compile(&code_pipeline(&format!("unroll(bucketCounts, {keep})")), &metrics).unwrap();
            let (_, array, clear) = unroll_of(&plan);
            assert!(clear.contains(&array), "keeping parent fields {keep}: {clear:?}");
        }
    }

    /// An unroll copies what it keeps to every row it makes, so a local nothing reads after it is released, not
    /// copied; one read after it stays.
    #[test]
    fn an_unroll_releases_a_local_nothing_reads_after_it() {
        let body = r#"a = [1, 2]; let big = duration(5, "s"); let g = sha512("x"); unroll(a, false); w = g;"#;
        let plan = compile(&code_pipeline(body), &SourceMeta::KAFKA).unwrap();
        let (out, _, clear) = unroll_of(&plan);
        let below = |ty: &DataType| {
            (plan.slot_layout.ids())
                .filter(|&s| s < out && plan.slot_layout[s] == *ty)
                .collect::<Vec<_>>()
        };
        assert!(!below(&DataType::Duration).is_empty());
        assert!(
            below(&DataType::Duration).iter().all(|s| clear.contains(s)),
            "{clear:?}"
        );
        let payload = plan.tree.leaf(crate::plan::fields::SOURCE_BYTES).unwrap();
        assert!(clear.contains(&payload), "{clear:?}");
    }

    /// `__source.bytes` is held for a step that reads it after an unroll, as any field is.
    #[test]
    fn an_unroll_keeps_the_payload_a_step_reads_after_it() {
        let body = r#"a = [1, 2]; unroll(a, false); n = length(__source.bytes);"#;
        let plan = compile(&code_pipeline(body), &SourceMeta::KAFKA).unwrap();
        let (_, _, clear) = unroll_of(&plan);
        let payload = plan.tree.leaf(crate::plan::fields::SOURCE_BYTES).unwrap();
        assert!(!clear.contains(&payload), "{clear:?}");
    }

    /// `_raw` is the record's text, which a step may drop or replace: the runtime does not read it back.
    #[test]
    fn raw_is_not_reserved() {
        for body in ["delete(_raw)", "_raw: i64 = 1", "delete(_raw); _raw = 1"] {
            assert!(compile(&code_pipeline(body), &SourceMeta::KAFKA).is_ok(), "{body}");
        }
    }

    /// The pipeline's mask is the runtime's own: a pipeline's `__live` is an ordinary field, so it drops no row,
    /// keeps a literal as its value, and is not there to read until a step writes it.
    #[test]
    fn a_pipelines_own_live_is_an_ordinary_field() {
        for body in [
            "__live = false",
            "__live: i64 = 1",
            "__live = false; delete(__live)",
            "x = false; move(x, __live)",
            "__live = false; move(__live, x)",
            "let __live = false; x = __live",
            r#"Object.assign($, grok(_raw, ["%{WORD:__live}"]))"#,
        ] {
            let plan = compile(&code_pipeline(body), &SourceMeta::KAFKA).unwrap_or_else(|e| panic!("{body}: {e:?}"));
            assert!(!plan.warnings.iter().any(|w| w.message.contains("__live")), "{body}");
            let mut pool = BufferPool::new();
            let (_, batch) = run_rows(&plan, 2, &mut pool);
            let live = batch.peek(SLOT_LIVE).bool().expect("the mask is a bitmap");
            assert_eq!(crate::core::bits::popcount(live.values), 2, "{body}: every row stays");
            batch.reclaim(&mut pool);
        }
        let unbound = compile(&code_pipeline("if (!__live) { drop(); }"), &SourceMeta::KAFKA).unwrap_err();
        assert!(
            unbound.iter().any(|e| e.message == "`__live` is not a field"),
            "{unbound:?}"
        );
        let plan = compile(&code_pipeline("__live = true"), &SourceMeta::KAFKA).unwrap();
        let mut pool = BufferPool::new();
        let (_, batch) = run_rows(&plan, 2, &mut pool);
        let own = plan.tree.leaf("__live").unwrap();
        assert!(
            batch.peek(own).constant_value().is_some(),
            "an ordinary field keeps its literal"
        );
        batch.reclaim(&mut pool);
    }

    /// A source that declares its record's fields puts them in scope, typed, right after the prefix, and the
    /// `__source` fields after them. It has no `_raw`.
    #[test]
    fn a_declared_record_is_in_scope_and_raw_is_not() {
        let meta = SourceMeta::KAFKA
            .declaring(vec![("id".into(), DataType::I64), ("name".into(), DataType::Str)])
            .unwrap();
        let plan = compile(&code_pipeline("next = id + 1;"), &meta).unwrap();
        let first = crate::core::batch::PREFIX_SLOTS;
        assert_eq!(
            plan.slot_layout.as_slice()[first..first + 2],
            [DataType::I64, DataType::Str]
        );
        assert_eq!(plan.provenance.as_slice()[first].name, "id");
        assert_eq!(plan.provenance[meta.source_slot(0)].name, "__source.name");

        let errs = compile(&code_pipeline("t = _raw;"), &meta).unwrap_err();
        assert!(errs.iter().any(|e| e.message.contains("_raw")), "{errs:?}");
    }

    /// A type error partway through an eval step's assignments names the one assignment it happened in, not the
    /// whole step -- the editor puts the message on that row rather than making the reader guess which of several
    /// is wrong.
    #[test]
    fn a_type_error_is_attributed_to_its_own_assignment() {
        let p = eval_pipeline(&[("good", "1 + 1"), ("bad", "\"x\" == 1"), ("also_good", "2 + 2")]);
        let errs = compile(&p, &SourceMeta::NONE).unwrap_err();
        assert_eq!(errs.len(), 1, "{errs:?}");
        assert_eq!(errs[0].assignment_index, Some(1));
    }

    /// A parse error names the setting its text is in and the part of that text at fault, so the editor can
    /// underline it.
    #[test]
    fn a_parse_error_names_its_setting_and_the_text_at_fault() {
        let only = |p: &PipelineConfig| {
            let errs = compile(p, &SourceMeta::NONE).unwrap_err();
            assert_eq!(errs.len(), 1, "{errs:?}");
            let e = errs[0].clone();
            (e.field, e.span.map(|s| (s.start, s.end)))
        };
        let body = "x = 1;\ny = (2;";
        let (field, span) = only(&code_pipeline(body));
        assert_eq!(field, Some("body"));
        let (start, end) = span.expect("a parse error has a span");
        assert!(start >= 7 && end as usize <= body.len(), "{start}..{end} in {body:?}");

        let drop = |cond: &str| {
            let mut p = eval_pipeline(&[]);
            p.body = vec![Step::Function(FunctionConfig::new(
                FunctionId::new(0),
                FunctionKind::Drop { cond: cond.into() },
            ))];
            only(&p)
        };
        assert_eq!(drop("  x >)"), (Some("condition"), Some((5, 6))));

        let (field, span) = only(&eval_pipeline(&[("good", "1"), ("bad", "1 +")]));
        assert_eq!(field, Some("expr"));
        assert!(span.is_some_and(|(_, end)| end <= 3), "{span:?}");

        let mut filtered = code_pipeline("x = 1;");
        let Step::Function(f) = &mut filtered.body[0] else {
            unreachable!("code_pipeline holds one function")
        };
        f.filter = Some("x ==".into());
        assert_eq!(only(&filtered).0, Some("filter"));
    }

    /// A type error underlines the innermost expression that raised it, not the whole text.
    #[test]
    fn a_type_error_underlines_the_expression_at_fault() {
        let at_fault = |p: &PipelineConfig, text: &str| {
            let errs = compile(p, &SourceMeta::NONE).unwrap_err();
            assert_eq!(errs.len(), 1, "{errs:?}");
            let span = errs[0].span.unwrap_or_else(|| panic!("no span: {}", errs[0].message));
            text[span.start as usize..span.end as usize].to_string()
        };
        for (body, fault) in [
            ("x = 1;\ny = \"a\" - 2;", "\"a\" - 2"),
            ("y = (\"a\" - 2);", "(\"a\" - 2)"),
            ("y = 1 + nope(2);", "nope(2)"),
            ("y = [1, 2][\"k\"];", "[1, 2][\"k\"]"),
            ("for (let v of [1]) { y = v - \"x\"; }", "v - \"x\""),
            ("function f(a) { return a - \"x\"; }\ny = f(1);", "a - \"x\""),
        ] {
            assert_eq!(at_fault(&code_pipeline(body), body), fault, "{body}");
        }
        assert_eq!(
            at_fault(&eval_pipeline(&[("y", "1 + nope(2)")]), "1 + nope(2)"),
            "nope(2)"
        );
    }

    /// An error about a statement, rather than one of its expressions, underlines the name it writes or the
    /// condition it tests.
    #[test]
    fn a_statement_error_underlines_its_name_or_condition() {
        let at_fault = |body: &str| {
            let errs = compile(&code_pipeline(body), &SourceMeta::NONE).unwrap_err();
            assert_eq!(errs.len(), 1, "{errs:?}");
            let span = errs[0].span.unwrap_or_else(|| panic!("no span: {}", errs[0].message));
            body[span.start as usize..span.end as usize].to_string()
        };
        for (body, fault) in [
            ("x = null;", "x"),
            ("y = 1;\ny = \"s\";", "y"),
            ("let a = 1;\nlet a = 2;", "a"),
            ("if (1) { y = 1; }", "1"),
            ("for (let v of 3) { y = v; }", "3"),
            ("unroll(nope, false);", "unroll(nope, false)"),
        ] {
            assert_eq!(at_fault(body), fault, "{body}");
        }
    }

    /// An error about an assignment's target is the target setting's, not the expression's.
    #[test]
    fn an_error_about_an_eval_target_is_the_targets() {
        let errs = compile(&eval_pipeline(&[("__inlx", "1 + 2")]), &SourceMeta::NONE).unwrap_err();
        assert_eq!(errs.len(), 1, "{errs:?}");
        assert_eq!(
            (errs[0].field, errs[0].span),
            (Some("target"), None),
            "{}",
            errs[0].message
        );
    }

    /// A target with a type is the typed assignment a Code step takes: it changes the type a name keeps.
    #[test]
    fn an_eval_target_takes_a_type() {
        let types = |target, value| {
            let p = eval_pipeline(&[("customer", r#"{number: "5"}"#), (target, value)]);
            compile(&p, &SourceMeta::NONE).map_err(|e| (e[0].field, e[0].assignment_index, e[0].message.clone()))
        };
        let (_, _, advice) = types("customer", "customer.number").unwrap_err();
        assert!(advice.ends_with("write `customer: str = customer.number`"), "{advice}");
        for target in [
            "customer: str",
            "customer : str",
            r#"["customer"]: str"#,
            "$.customer: str",
        ] {
            let plan = types(target, "customer.number").unwrap_or_else(|e| panic!("{target}: {e:?}"));
            assert!(column_type(&plan, "customer") == Some(Some(&DataType::Str)), "{target}");
        }
        // What follows the colon and a space is a type, so a type that does not exist is an error on the target.
        let (field, row, message) = types("customer: string", "customer.number").unwrap_err();
        assert_eq!((field, row), (Some("target"), Some(1)), "{message}");
    }

    /// A key that holds a colon is still a name.
    #[test]
    fn an_eval_target_with_a_colon_in_its_key_is_a_name() {
        for target in [
            "soap:Body",
            "net:bytes",
            r#"["soap: Body"]"#,
            r#"["soap:str"]"#,
            "@timestamp",
        ] {
            let name = tree::parse_name(target).unwrap();
            let plan = compile(&eval_pipeline(&[(target, "1")]), &SourceMeta::NONE).unwrap();
            assert!(column_type(&plan, &name) == Some(Some(&DataType::I64)), "{target}");
        }
        let plan = compile(&eval_pipeline(&[(r#"["soap:Body"]: str"#, "\"a\"")]), &SourceMeta::NONE).unwrap();
        assert!(column_type(&plan, "soap:Body") == Some(Some(&DataType::Str)));
    }

    /// Two assignments can share a target -- `Eval` clobbers-always, so a reassignment is ordinary -- and only one
    /// of them fails. By index, not by name, or every row naming the shared target would show the one error.
    #[test]
    fn a_repeated_target_does_not_blur_which_assignment_failed() {
        let p = eval_pipeline(&[("x", "1"), ("x", "\"x\" == 1"), ("x", "2")]);
        let errs = compile(&p, &SourceMeta::NONE).unwrap_err();
        assert_eq!(errs.len(), 1, "{errs:?}");
        assert_eq!(errs[0].assignment_index, Some(1));
    }

    /// An error raised elsewhere in an eval step -- not while compiling any one assignment's expression -- names
    /// no assignment, since there is not one to name.
    #[test]
    fn a_step_level_error_names_no_assignment() {
        let mut p = eval_pipeline(&[("good", "1 + 1")]);
        let Step::Function(f) = &mut p.body[0] else {
            unreachable!()
        };
        f.filter = Some("\"x\" == 1".into());
        let errs = compile(&p, &SourceMeta::NONE).unwrap_err();
        assert_eq!(errs.len(), 1, "{errs:?}");
        assert_eq!(errs[0].assignment_index, None);
    }
}

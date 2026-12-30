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
use crate::expr::inline::{PRELUDE_FUNCTIONS, is_parsed, is_reserved, reserved, typed_null};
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
use crate::plan::optimize;
use crate::plan::parse_call::{ParseCall, matcher_keys};
use crate::plan::resolve::{
    Origin, ResourceBuilder, Scope, SlotOrigin, SymbolTable, assign_ir, bind_element, binop_result, blend, coerce_ir,
    coercible, describe_expr, field_ir, holds_null, is_builtin, is_condition, lay_key, member_ir, object_key,
    path_under, refuse_variant, resolve, source_ir, split_struct, undeclared_use, variant_use,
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

/// The compile error for giving `name`, a local, a declared type.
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
    /// An instruction as the compiler emits it, before `liveness` says what its slots allow.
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
            Op::Call { input, guard, .. } => {
                f(*input);
                guard.iter().copied().for_each(&mut *f);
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
    /// Whether it is a key of the parse's unclaimed fields that code reads (`optimize::parse_into_columns`), whose
    /// value is the one the unclaimed fields would have, converted.
    pub(crate) unclaimed: bool,
}

/// An object a dynamic parser lays the keys it does not declare into. Each key goes to the deepest object at its
/// name, and the rest of its name is its key there.
#[derive(Clone, Debug)]
pub struct ParseObject {
    /// The object's name, `""` for the record.
    pub(crate) name: String,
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

/// A loop's accumulators: the name of each, and, in the same order, its slot before the loop (where it had one) and its
/// slot after a trip.
type Accumulators = (Vec<String>, Vec<Accumulator>);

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
    /// The layout the runtime builds its batch with: `slot_layout`, then the tag's column and the origin's, which no
    /// instruction reads or writes.
    pub fn delivery_layout(&self) -> Slots<DataType> {
        let mut layout = self.slot_layout.clone();
        layout.push(DataType::Variant);
        layout.push(DataType::I64);
        layout
    }

    /// The slot that says which record each row came from, by its index in the batch the run began with. It is written
    /// before the first step, so an `Unroll` carries it to every row it makes.
    pub(crate) fn origin_slot(&self) -> SlotId {
        SlotId::at(self.slot_layout.len() + 1)
    }

    /// The name an exception cites for each slot, as the author wrote it. A copy shares its source's slot, so a slot
    /// may have several names: the one it was made for wins while the slot is still at that name.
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
            if !names.contains_key(&o.slot) && !o.name.is_empty() && !o.name.starts_with('<') {
                names.insert(o.slot, o.name.clone());
            }
        }
        // A local the inliner renamed is named as the user wrote it. An inlined function's temporaries carry no name a
        // user wrote.
        for n in names.values_mut() {
            *n = crate::expr::inline::user_names(n).into_owned();
        }
        names.retain(|_, n| !is_reserved(n));
        names
    }

    /// The tag field's column: what a route's `when` reads and the serializer writes, under the route's tag field,
    /// beside the pipeline's own fields.
    pub(crate) fn tag_slot(&self) -> SlotId {
        self.slot_layout.next_id()
    }
}

/// What becomes of the exception a write under a name raises, where the name's value cannot be an object.
#[derive(Clone, Copy, PartialEq)]
enum Refusal {
    /// The record carries it.
    Raised,
    /// It is thrown away: `:=` and a declaration ask for the new type whatever the value was.
    Dropped,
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
    /// The instruction lists the loop bodies being compiled are apart from, outermost first: `outer[i]` is the list
    /// the loop at depth `i` goes into. Empty outside a loop.
    outer: Vec<Vec<Instr>>,
    /// The first slot each loop being compiled made, outermost first. A slot before `loop_firsts[i]` was bound before
    /// the loop at depth `i`.
    loop_firsts: Vec<SlotId>,
    /// Where each open `catch` variable stands among the open locals (`local_index`). A name whose own local is one is
    /// a caught exception; a local opened inside the `catch` with its name is another binding.
    catch_scopes: Vec<usize>,
    /// Whether a row gets as far as the statement being compiled: none does past a `return`, a `break` or a `continue`.
    reached: bool,
    /// The ways out of the regions being compiled, in the order a row meets them.
    exits: Vec<Exit>,
    /// What each `try`, `catch` and `finally` being compiled has written so far, outermost first.
    stops: Vec<Stop>,
    /// What a loop being compiled must have before it for each trip to start as the last one ended: each place, its
    /// type, and whether that is free (`SymbolTable::free`).
    late: Vec<(Place, DataType, bool)>,
    /// How many `try` bodies are being compiled: an `unroll` inside one would renumber the rows its exceptions are on.
    tries: usize,
    /// The regions open where the compiler is, innermost last: what a `drop()`, a `break`, a `continue` or a `return`
    /// can leave.
    regions: Vec<Region>,
    /// The vectorized loops being compiled, innermost last (`array_fold`).
    folding: Vec<Folding>,
    /// What `type_at` asks: the type of an expression where a step begins.
    probe: Option<std::rc::Rc<Probe>>,
    /// The versions a block wrote that have the value from before the block on every row the block does not run on. Each
    /// maps to the block's mask and the version from before the block, `None` where that was null.
    kept: HashMap<SlotId, (SlotId, Option<SlotId>)>,
    /// What the Parser step being compiled gives its parse. Empty where code calls one.
    parser: ParserStep<'p>,
    /// Each name a write of a `ColumnList` lists, with the step that writes it.
    listed_columns: BTreeSet<(FunctionId, ColumnList, String)>,
    /// Each name in `__destination.columnDescriptions` given text so far, with the step that gave it last and the text.
    column_descriptions: BTreeMap<String, (FunctionId, String)>,
}

/// What a Parser step gives its parse beside the call. `into` is where the step writes, by which the schemas name a key.
#[derive(Clone, Default)]
struct ParserStep<'p> {
    /// The schemas the pipeline produces, which type the keys the step does not.
    schemas: &'p [std::sync::Arc<crate::schema::Schema>],
    into: String,
    /// The fields a grok step has a chosen type for; its parse warns of any that no pattern captures.
    chosen: Vec<String>,
}

/// A way out of the region `to`, by its place in `regions`: the name tree there, and the rows that take it, which take
/// no later one.
#[derive(Clone)]
struct Exit {
    to: usize,
    tree: Object,
    rows: SlotId,
}

/// The newest version of each name on each row, wherever an exception stops the row. `depth` is the loop it is kept in.
#[derive(Clone)]
struct Stop {
    tree: Object,
    depth: usize,
}

/// A vectorized loop being compiled: its accumulators, each one's write with the type it binds once compiled, and
/// whether a value had no fold kernel.
#[derive(Clone, Default)]
struct Folding {
    accs: Vec<String>,
    writes: Vec<(String, Fold, DataType)>,
    refused: bool,
}

/// What a lookup reads, and how: a lookup step's settings, or a `lookup` call's.
struct LookupSpec<'s> {
    source: &'s LookupSource,
    match_kind: MatchKind,
    multiplicity: Multiplicity,
    key_column: &'s str,
    outputs: &'s [LookupOutput],
}

/// A slot's value, resolved: a slot that holds it already, or an expression to evaluate.
#[derive(Clone)]
enum Resolved {
    Slot(SlotId),
    Ir(Ir),
}

/// Answers the editor: the type `expr` has where step `step` of `p` begins, every step before it run. Given a `cut` of
/// a code step, it is the type of the statement the cut puts at `cut.at`, with the `let`s before it bound, or the type
/// where the step begins if the cut body does not compile that far. `None` where `expr` does not resolve or the
/// pipeline does not reach `step`. The pipeline need only compile up to there, because the author may have half typed
/// the rest.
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
    // An error after the question leaves its answer.
    let _ = c.block(&p.body, None);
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
    /// A compiler for `p` that has compiled nothing yet and has only the fields of `ingest` bound. It answers `probe`
    /// on the way (`type_at`).
    fn new(p: &'p PipelineConfig, ingest: &[(Place, DataType)], probe: Option<std::rc::Rc<Probe>>) -> Compiler<'p> {
        Compiler {
            tables: &p.lookup_tables,
            grok_patterns: &p.grok_patterns,
            produces: &p.produces,
            tries: 0,
            listed_columns: BTreeSet::new(),
            column_descriptions: BTreeMap::new(),
            regions: vec![Region::Pipeline],
            folding: Vec::new(),
            syms: SymbolTable::new(ingest),
            res: ResourceBuilder::default(),
            instrs: Vec::new(),
            outer: Vec::new(),
            loop_firsts: Vec::new(),
            catch_scopes: Vec::new(),
            reached: true,
            late: Vec::new(),
            exits: Vec::new(),
            stops: Vec::new(),
            probe,
            kept: HashMap::new(),
            parser: ParserStep::default(),
        }
    }

    /// Answers the probe where `step`, which is about to be compiled, is the step it asks about.
    fn answer_probe(&self, step: FunctionId) {
        if let Some(probe) = self.probe.as_ref().filter(|p| p.step == step) {
            self.answer(probe, &probe.expr);
        }
    }

    /// The body to compile in place of code step `step`'s own, where the probe asks about that step and gives a cut of
    /// it.
    fn probe_cut(&self, step: FunctionId) -> Option<String> {
        let probe = self.probe.as_ref().filter(|p| p.step == step)?;
        probe.cut.as_ref().map(|c| c.body.clone())
    }

    /// Answers the probe from inside the step, where the statement `e` is the one its cut put there. This replaces the
    /// answer `answer_probe` gave where the step begins.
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

    /// Sets `probe`'s answer to the type `expr` has here, or to `None` where it does not resolve. The compiler itself
    /// is unchanged.
    fn answer(&self, probe: &Probe, expr: &Expr) {
        let mut syms = self.syms.clone();
        let ty = resolve(expr, &mut syms, &mut ResourceBuilder::default())
            .ok()
            .map(|ir| ir.ty);
        *probe.found.borrow_mut() = ty;
    }
}

/// Compile one pipeline against the fields `meta` declares, or give the first error in it.
pub fn compile(p: &PipelineConfig, meta: &SourceMeta) -> Result<Plan, CompileError> {
    compile_steps(p, meta, false)
}

/// Compiles `p` into the plan a worker runs, or gives the first error in it. `stops_early` says that the pipeline has
/// more steps than `p`: a later step may still make a field that a `ColumnList` names, so the final record is not
/// checked for it.
#[tracing::instrument(
    level = "trace",
    target = "pipelines",
    name = "a compile",
    skip_all,
    fields(pipeline = %p.name)
)]
pub(crate) fn compile_steps(p: &PipelineConfig, meta: &SourceMeta, stops_early: bool) -> Result<Plan, CompileError> {
    let ingest = ingest_fields(meta);
    let mut c = Compiler::new(p, &ingest, None);

    if let Err(error) = c.block(&p.body, None) {
        tracing::trace!(name: "compile_failed", target: "pipelines", %error, "a pipeline did not compile");
        return Err(error);
    }

    let tree = c.syms.root().clone();
    let leaves: Vec<(String, SlotId)> = tree.leaves();
    let compiled_patterns = compile_patterns(&c.res.patterns)?;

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
        barriers: Vec::new(),
        tree,
        reads_meta,
        ingest_slots: ingest.len(),
        compiled_patterns,
    };
    if !stops_early {
        for (step, list, name) in &plan.listed_columns {
            if let Some(why) = column_misfit(&plan, *list, name) {
                return fail(Some(*step), format!("`{}` {why}", list.field()));
            }
        }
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
    let unread = unread_writes(&plan, &c.syms.local_slots, &c.syms.nulls, &plan.aliases);
    plan.warnings.extend(unread);
    // A function's code is compiled at each call, which repeats a warning about it.
    let mut seen = HashSet::new();
    plan.warnings.retain(|w| seen.insert(w.clone()));
    optimize::optimize(&mut plan);
    // Top-level instructions only; a nested loop has no top-level index.
    plan.barriers = (plan.instrs.iter().enumerate())
        .filter(|(_, i)| matches!(i.op, Op::Loop(_)))
        .map(|(idx, _)| idx)
        .collect();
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

/// Whether a value of type `ty` may be a NaN or contain one, so that it may not equal itself.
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

/// Finds the statements that do nothing: adds to `idle` each statement of `stmts` that only gives a value, at any depth
/// and in an arrow's body too.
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

/// A warning for each value the author's code writes that nothing reads: no instruction reads it, and it is not in the
/// record at the end. Only an expression's own write counts, under a name code can spell, so a parse's outputs and the
/// engine's own slots are never named. A copy shares its value's slot (`aliases`), so the warning gives the last name
/// to let the value go. Null written where nothing was, as a declaration writes it, loses no value.
fn unread_writes(
    plan: &Plan,
    locals: &HashSet<SlotId>,
    nulls: &HashSet<SlotId>,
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
        if !spelled(&o.name) || read.contains(&slot) || held.contains(&slot) || nulls.contains(&slot) {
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
        } else {
            continue;
        };
        out.push(CompileError::new(Some(f), message));
    }
    out
}

/// Every slot `instrs` read, those inside a loop's body and those a loop reads back between its trips included.
pub(super) fn every_read(instrs: &[Instr], f: &mut impl FnMut(SlotId)) {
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

/// How a field of type `ty` reads time text where its author gives no format: a `datetime` takes any format the
/// automatic reading knows. `None` for any other type.
pub(super) fn auto_time(ty: &DataType) -> Option<TimeSource> {
    (*ty == DataType::DateTime).then_some(TimeSource::Auto)
}

/// Gives each of `fields` (name, type, time source) the format that `formats`, the call's `formats` argument, has for
/// it. `Err` says which format names no `datetime` field, or is not shaped as its field is.
fn read_formats<'f>(
    mut formats: Vec<(String, TimeSource)>,
    fields: impl Iterator<Item = (&'f str, &'f DataType, &'f mut Option<TimeSource>)>,
) -> Result<(), String> {
    let mut fields: Vec<_> = fields.collect();
    while let Some((key, time)) = formats.pop() {
        match (fields.iter_mut().find(|(n, ..)| *n == key), time) {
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

/// Compiles every regex of the pipeline once, for all batches to share. `i`, `m` and `s` map onto the `regex` crate,
/// `replace` reads `g` itself, and the other JS flags are accepted and ignored.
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
            Ok(crate::core::ctx::CompiledPattern::new(regex))
        })
        .collect()
}

/// Decides whether a `for` can run once over every element (`Op::ArrayFold`) in place of trip by trip. Gives the names
/// its body accumulates, or `None` where one trip may depend on another. Each such name is written once, at the body's
/// top level or under `if`s, as `acc = acc ⊕ e` for `+`, `*`, `&&` or `||`, `acc = push(acc, e)` or `acc = e`, and is
/// read nowhere else in the body. Nothing in the body may leave the loop, and a loop inside it writes only the body's
/// locals.
fn independent<'a>(body: &'a [Stmt], var: &'a str, syms: &SymbolTable) -> Option<Vec<&'a str>> {
    #[derive(Default)]
    struct Walk<'a> {
        accs: Vec<&'a str>,
        reads: Vec<String>,
        locals: Vec<&'a str>,
    }
    /// Notes each name that `e` reads.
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
    /// Notes what `stmts` read, accumulate and bind, or gives `None` at a statement that makes the trips depend on one
    /// another. `nested` says that a loop in the body is around them, which a `break` or `continue` leaves. `in_body`
    /// says that an inlined function's body is, which its `return` leaves.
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
                    retypes: false,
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
            || syms.leaf_above(acc).is_some()
            || w.locals.iter().any(|l| tree::overlaps(l, acc))
            || w.reads.iter().any(|r| r == tree::ROOT || tree::overlaps(r, acc))
        {
            return None;
        }
    }
    Some(w.accs)
}

/// How `target = value` folds over a loop's elements, and the value it folds. `None` where it reads `target` other than
/// as the accumulator of `+`, `*`, `&&`, `||` or `push`, or writes an object.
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

/// Whether the runtime can fold this (`plan::exec::run_array_fold`): `+` and `*` on numbers or, for `+`, on text or on
/// bytes, never the two mixed; `&&` and `||` on Bools; an overwrite of anything but an object; a push of a value the
/// array's elements meet. A dynamic seed is `None`, and the kernels read it at runtime.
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

/// The compile error for `target = value` where `value`, of type `from`, does not fit `to`, the type `target` keeps. It
/// says how to convert the value and how to change the type.
fn type_kept(target: &str, value: &Expr, from: &DataType, to: &DataType) -> String {
    // `c[i] = e` names the element, not the array it rebuilds.
    if let (ExprKind::SetElement { index, value, .. }, DataType::Array(f), DataType::Array(t)) = (&value.kind, from, to)
    {
        let (shown, index) = (describe_expr(value), describe_expr(index));
        let (f, t) = (f.spell(), t.spell());
        return format!("`{shown}` is {f}, not {t}; to convert the value, write `{target}[{index}] = {shown} as {t}`");
    }
    let shown = describe_expr(value);
    let converts = match &value.kind {
        ExprKind::Object(_) | ExprKind::Coerce { .. } => String::new(),
        _ if coercible(from, to) => format!("to convert the value, write `{shown} as {}`; ", to.spell()),
        _ => String::new(),
    };
    let (from, to) = (from.spell(), to.spell());
    format!("`{shown}` is {from}, not {to}; {converts}to change the type of `{target}`, write `{target} := {shown}`")
}

/// The compile error for `target = value` where it would change the type of `field`, a field of `target`, from `held`
/// to `made`.
fn field_type_kept(target: &str, value: &Expr, field: &str, made: String, held: &DataType) -> String {
    let (held, shown) = (held.spell(), describe_expr(value));
    format!("`{field}` is {held}, and this makes it {made}; to change its type, write `{target} := {shown}`")
}

/// Splits `laid`, an object to write at `name`, into the leaves and unclaimed fields it is, each by its place.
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

/// The type a read of `node` has: a leaf's own, or an object of its fields' types, open where its unclaimed fields may
/// have a key.
fn node_type(syms: &SymbolTable, node: &Node) -> DataType {
    match node {
        Node::Leaf(slot) => syms.type_of(*slot).clone(),
        Node::Object(o) => DataType::Struct(
            o.fields.iter().map(|(k, n)| (k.clone(), node_type(syms, n))).collect(),
            !syms.no_keys(o),
        ),
    }
}

/// The mask of the rows that `outer` selects and on which `inner` is true. It is false where either is false or null.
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

/// `!ir`, for a condition's other branch.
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

/// The compile error `msg`, in function `f`.
fn fail<T>(f: Option<FunctionId>, msg: impl Into<String>) -> Result<T, CompileError> {
    Err(CompileError::new(f, msg))
}

impl Compiler<'_> {
    /// Records what compiles in function `id` but is likely a mistake (`Plan::warnings`).
    fn warn(&mut self, id: FunctionId, msg: impl Into<String>) {
        self.syms.warnings.push(CompileError::new(Some(id), msg));
    }

    /// [`warn`](Self::warn), about the part of the step's text at `span`.
    fn warn_at(&mut self, id: FunctionId, span: Span, msg: impl Into<String>) {
        self.syms.warnings.push(CompileError::new(Some(id), msg).at(Some(span)));
    }

    /// Runs `f`, and gives the error it returns, or each warning it records, to `name`, which says where in the step it is.
    fn placed<T>(
        &mut self,
        name: impl Fn(&mut CompileError),
        f: impl FnOnce(&mut Self) -> Result<T, CompileError>,
    ) -> Result<T, CompileError> {
        let before = self.syms.warnings.len();
        let mut result = f(self);
        let warnings = self.syms.warnings[before..].iter_mut();
        warnings.chain(result.as_mut().err()).for_each(name);
        result
    }

    /// Bind the leaf `name` to a fresh slot, as `SymbolTable::bind` does, making each object on the way to it.
    fn bind(&mut self, name: &str, ty: DataType, origin: Origin, here: Here) -> SlotId {
        self.open_path(name, Refusal::Raised, here);
        self.syms.bind(name, ty, origin)
    }

    /// Whether a loop body is being compiled.
    fn in_loop(&self) -> bool {
        !self.outer.is_empty()
    }

    /// Makes each name above `name` an object, so that `name` can be written. What a name has already is kept, as the
    /// object's keys. A name whose value is no object raises an exception, unless `refusal` drops it.
    fn open_path(&mut self, name: &str, refusal: Refusal, here: Here) {
        for at in tree::ancestors(name) {
            if self.syms.object(at).is_some() || self.syms.is_local_itself(at) && self.syms.node(at).is_none() {
                continue;
            }
            let (value, _) = self.version(&Place::Leaf(at.to_string()));
            if value.ty == DataType::Null {
                self.open_new(at, here.id);
                continue;
            }
            let object = match refusal {
                Refusal::Raised => {
                    let open = DataType::Struct(Vec::new(), true);
                    let object =
                        coerce_ir(value, &open, None, Span::default()).expect("a variant converts to an object");
                    // The exception names what is converted.
                    let slot = self.syms.alloc(at.to_string(), open, Origin::Temp);
                    self.computed(object, slot, here)
                }
                Refusal::Dropped => {
                    coerce_ir(value, &DataType::Variant, None, Span::default()).expect("any type converts to a variant")
                }
            };
            let ir = Ir::new(DataType::Variant, Span::default(), IrKind::Unclaimed(Box::new(object)));
            let slot = self.syms.bind_unclaimed(at, Origin::Function(here.id));
            self.emit_under(here.guard, Op::Eval { ir }, slot, DataType::Variant, here.id);
        }
    }

    /// Makes `name` an empty object, which a write can add keys to.
    fn open_new(&mut self, name: &str, id: FunctionId) {
        let slot = self.syms.bind_unclaimed(name, Origin::Function(id));
        self.syms.note_null(slot);
        let ir = Ir::new(DataType::Variant, Span::default(), IrKind::Literal(Value::Null));
        self.emit(Op::Eval { ir }, slot, DataType::Variant, id);
    }

    /// Gives each place that `body` assigns a slot of its own, before a loop runs `body`. A loop feeds an accumulator's
    /// slot trip by trip, which would change any other name that shares it. `var` is the loop's own variable, which is
    /// left as it is.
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

    /// Give `place` a copy of its slot where another place shares the slot.
    fn unshare(&mut self, place: &Place, id: FunctionId) {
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

    /// Merges `paths`, the ways rows reach this point: each name then has, on each row, the version from the path that
    /// row took. Each path is its name tree and the rows that took it. A row takes the last path whose rows contain it,
    /// and the first path where none does.
    fn join(&mut self, paths: Vec<(Object, Option<SlotId>)>, id: FunctionId) -> Result<(), CompileError> {
        let mut paths = paths.into_iter();
        self.reached = false;
        if let Some((tree, _)) = paths.next() {
            self.syms.root = tree;
            self.reached = true;
            let names: Vec<String> = self.syms.root.fields.keys().cloned().collect();
            for name in names {
                if self.is_closed_local(&name) {
                    self.syms.unbind(&name);
                }
            }
        }
        for (tree, rows) in paths {
            self.meet(
                tree,
                rows.expect("only the first path takes the rest of the rows"),
                "",
                id,
            )?;
        }
        Ok(())
    }

    /// Merges one path into the name tree: `rows` take the versions `tree` has at and under `name`, and the other rows
    /// keep theirs.
    fn meet(&mut self, mut tree: Object, rows: SlotId, name: &str, id: FunctionId) -> Result<(), CompileError> {
        self.align(&mut tree, "", name, id)?;
        for place in self.places_of(&tree, name) {
            let Some(((theirs, ty, free), ours)) = self.versions_at(&place, &mut tree) else {
                continue;
            };
            let before = match ours.kind {
                IrKind::Field(slot) => Some(Some(slot)),
                IrKind::Literal(Value::Null) => Some(None),
                _ => None,
            };
            if let (IrKind::Field(theirs), Some(before), false) = (&theirs.kind, before, free)
                && self.keeps(*theirs, before, rows)
            {
                self.syms.put_place(&place, *theirs);
                continue;
            }
            let null = [&theirs, &ours].iter().all(|ir| self.is_null_ir(ir));
            let rows = Ir::new(DataType::Bool, Span::default(), IrKind::Field(rows));
            let ir = flatten(blend(Some(rows), theirs, ours));
            self.bind_version(&place, ir, &ty, free, id);
            if let Some(slot) = self.syms.slot_of(&place).filter(|_| null) {
                self.syms.note_null(slot);
            }
        }
        Ok(())
    }

    /// Whether `version`, which a block wrote, already has the value of `before` on every row the block does not run
    /// on, so that merging the paths needs no instruction. `rows` is the block's mask, which was made before anything
    /// the block wrote.
    fn keeps(&self, version: SlotId, before: Option<SlotId>, rows: SlotId) -> bool {
        let made = std::iter::successors(Some(version), |s| self.kept.get(s).and_then(|&(_, before)| before));
        (made.take_while(|&s| s > rows)).any(|s| self.kept.get(&s).is_some_and(|&(_, replaced)| replaced == before))
    }

    /// The two versions to merge at `place`, `tree`'s and the name tree's, with the type they merge to and whether that
    /// type is free (`SymbolTable::free`). `None` where they do not differ.
    fn versions_at(&mut self, place: &Place, tree: &mut Object) -> Option<((Ir, DataType, bool), Ir)> {
        let bound = |o: &Object| (o.slot(place), o.object(place.name()).is_some());
        if bound(&self.syms.root) == bound(tree) {
            return None;
        }
        let (ours, our_free) = self.version(place);
        std::mem::swap(&mut self.syms.root, tree);
        let (theirs, free) = self.version(place);
        std::mem::swap(&mut self.syms.root, tree);
        let met = ours
            .ty
            .unify(&theirs.ty)
            .filter(|ty| ours.ty == theirs.ty || *ty != DataType::Variant);
        // Unclaimed fields are always a variant, which nothing converts.
        let free = matches!(place, Place::Leaf(_)) && (free || our_free || met.is_none());
        Some(((theirs, met.unwrap_or(DataType::Variant), free), ours))
    }

    /// What `place` has now, and whether its type is free. Where nothing is bound, that is the record's key of that
    /// name, the member of the variant above it, or null.
    fn version(&self, place: &Place) -> (Ir, bool) {
        let span = Span::default();
        let null = Ir::new(DataType::Null, span, IrKind::Literal(Value::Null));
        match (self.syms.slot_of(place), place) {
            (Some(slot), Place::Leaf(_)) => (field_ir(slot, span, &self.syms), self.syms.free.contains(&slot)),
            (Some(slot), Place::Unclaimed(_)) => (field_ir(slot, span, &self.syms), false),
            (None, Place::Leaf(name)) => {
                let key = self.record_key(name, span).map(|(_, key)| key);
                let member = || member_ir(name, span, &self.syms).ok().flatten();
                key.or_else(member).map_or((null, false), |value| (value, true))
            }
            (None, Place::Unclaimed(_)) => (null, false),
        }
    }

    /// Binds `place` to `ir`, converted to `ty`, on every row. `free` says that the next write may give it another
    /// type.
    fn bind_version(&mut self, place: &Place, ir: Ir, ty: &DataType, free: bool, id: FunctionId) {
        let ir = flatten(coerce_ir(ir, ty, None, Span::default()).expect("a type takes what meets it"));
        let slot = self.syms.bind_place(place, ty.clone(), Origin::Temp);
        self.emit(Op::Eval { ir }, slot, ty.clone(), id);
        if free {
            self.syms.free.insert(slot);
        }
    }

    /// The places at or under `name` that merging `tree` into the name tree may change. The locals whose block has
    /// ended are left out.
    fn places_of(&self, tree: &Object, name: &str) -> BTreeSet<Place> {
        let mut places = BTreeSet::from([Place::Unclaimed(String::new())]);
        for key in self.syms.root.unlike(tree) {
            let top = tree::child("", &key);
            for node in [self.syms.root.fields.get(&key), tree.fields.get(&key)] {
                match node {
                    Some(Node::Object(o)) => places.extend(o.places().into_iter().map(|(p, _)| p.under(&top))),
                    Some(Node::Leaf(_)) => _ = places.insert(Place::Leaf(top.clone())),
                    None => {}
                }
            }
        }
        places.retain(|p| binding::at_or_under(p.name(), name) && !self.is_closed_local(p.name()));
        places
    }

    /// Whether `name` is a local's whose block has ended.
    fn is_closed_local(&self, name: &str) -> bool {
        is_reserved(name) && !self.syms.is_local(name)
    }

    /// Gives `tree` and the name tree the same shape at and under `name`, so that they can be merged place by place. A
    /// name that is an object in one and has a value in the other becomes one value in both. A name that is an object
    /// in one and nothing in the other becomes an object in both. It starts from `at`, which is an object in both.
    fn align(&mut self, tree: &mut Object, at: &str, name: &str, id: FunctionId) -> Result<(), CompileError> {
        let (Some(ours), Some(theirs)) = (self.syms.object(at), tree.object(at)) else {
            return Ok(());
        };
        for key in ours.unlike(theirs) {
            let child = tree::child(at, &key);
            if !name.is_empty() && !tree::overlaps(&child, name) || self.is_closed_local(&child) {
                continue;
            }
            let ours = self.has_value(&child);
            std::mem::swap(&mut self.syms.root, tree);
            let theirs = self.has_value(&child);
            std::mem::swap(&mut self.syms.root, tree);
            for (this, other) in [(ours, theirs), (theirs, ours)] {
                if matches!(self.syms.node(&child), Some(Node::Object(_))) {
                    if other {
                        self.flatten_object(&child, id)?;
                    }
                } else if matches!(tree.get(&child), Some(Node::Object(_))) && !this {
                    self.open_new(&child, id);
                }
                std::mem::swap(&mut self.syms.root, tree);
            }
            if tree.object(&child).is_some() && self.syms.object(&child).is_some() {
                self.align(tree, &child, name, id)?;
            }
        }
        Ok(())
    }

    /// Whether `name` has a value that is not an object: one a step bound, or the record's key.
    fn has_value(&self, name: &str) -> bool {
        match self.syms.node(name) {
            Some(Node::Leaf(slot)) => *self.syms.type_of(*slot) != DataType::Null,
            Some(Node::Object(_)) => false,
            None => self.record_key(name, Span::default()).is_some(),
        }
    }

    /// Makes the object `name` one value, a variant, so that it can be merged with a value that is no object.
    fn flatten_object(&mut self, name: &str, id: FunctionId) -> Result<(), CompileError> {
        let whole = resolve(
            &Expr::new(Span::default(), ExprKind::Field(name.to_string())),
            &mut self.syms,
            &mut self.res,
        );
        self.bind_version(
            &Place::Leaf(name.to_string()),
            flatten(whole?),
            &DataType::Variant,
            true,
            id,
        );
        Ok(())
    }
}

/// The member of the unclaimed fields in `u` at `path`: a key, and a key under it at each dot.
fn member(u: SlotId, path: &str, span: Span) -> Ir {
    let unclaimed = Ir::new(DataType::Variant, span, IrKind::Field(u));
    path_under(unclaimed, "", tree::segments(path), span).expect("a variant has a member at every key")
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

/// The names `body`'s statements assign, nested blocks included.
fn assigned(body: &[Stmt], out: &mut Vec<String>) {
    Stmt::find_map::<()>(body, &|s| !matches!(s, Stmt::Function { .. }), &mut |s| {
        match s {
            Stmt::Assign { target: name, .. } | Stmt::IndexAssign { target: name, .. } | Stmt::Declare { name, .. } => {
                out.push(name.clone())
            }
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
    /// Adds an instruction that runs on every row.
    fn emit(&mut self, op: Op, out: SlotId, out_ty: DataType, function: FunctionId) {
        self.instrs.push(Instr::new(op, out, out_ty, None, function));
    }

    /// Parses and resolves the expression `src` of step `f`.
    fn expr(&mut self, src: &str, f: FunctionId) -> Result<Ir, CompileError> {
        self.expr_ast(&parse(src, Some(f))?, f)
    }

    /// Resolves `ast`, an expression of step `f`, against the names as they stand.
    fn expr_ast(&mut self, ast: &Expr, f: FunctionId) -> Result<Ir, CompileError> {
        let ir = resolve(ast, &mut self.syms, &mut self.res);
        ir.map(flatten).map_err(|e| e.of(f))
    }

    /// Computes the array a `for` walks into a slot. Gives the slot and the elements' type. An iterable whose type is
    /// no array is a compile error.
    fn resolve_array_iterable(&mut self, iterable: &Expr, here: Here) -> Result<(SlotId, DataType), CompileError> {
        let Here { id, .. } = here;
        let iterable_ir = self.expr_ast(iterable, id)?;
        refuse_variant(&iterable_ir, iterable, &self.syms).map_err(|e| e.of(id))?;
        let DataType::Array(element_ty) = iterable_ir.ty.clone() else {
            return Err(CompileError::new(
                Some(id),
                "`for...of` needs a literal array (e.g. `[1, 2, 3]`) or a field \
                     of a declared `Array` type — this is neither (a dynamically-typed \
                     field included: declare its type on the parser that produces it)",
            )
            .at(Some(iterable.span)));
        };
        let array_slot = self.syms.temp(iterable_ir.ty.clone(), Origin::Temp);
        self.computed(iterable_ir, array_slot, here);
        Ok((array_slot, *element_ty))
    }

    /// Adds an instruction for only the rows of `reach`, computed ahead of the guarded expression that reads it. It may
    /// still run on every row, and an exception it raises outside `reach` is taken back (`plan::exec::retract_masked`).
    fn emit_under(&mut self, reach: Option<SlotId>, op: Op, out: SlotId, out_ty: DataType, f: FunctionId) {
        self.instrs.push(Instr::new(op, out, out_ty, reach, f));
    }

    /// The value the record may have at `name`, which no step bound: the slot of the unclaimed fields it is in, and the
    /// read of it. `None` where no unclaimed fields can have it.
    fn record_key(&self, name: &str, span: Span) -> Option<(SlotId, Ir)> {
        let (object, at, rest) = self.syms.deepest(name);
        let u = object.unclaimed.filter(|u| !self.syms.is_null(*u))?;
        // A local's own object holds keys; the record's unclaimed fields hold none of a local's.
        let local = self.syms.is_local(name);
        let keyed = if local {
            !at.is_empty()
        } else {
            !tree::is_internal(name)
        };
        let held = keyed && self.syms.leaf_above(name).is_none();
        held.then(|| (u, member(u, rest, span)))
    }

    /// Whether `name` is an array, so that `name[i] = x` writes a position and not a key.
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

    /// Carries out `name: type;`: gives `name`, which nothing binds yet, a type. Its value is null until one is
    /// assigned. Declaring the type a name already has does nothing, so a called pipeline may declare the fields its
    /// caller binds. Any other declaration is a compile error, because `name: type = value` is what changes a type.
    fn declare(&mut self, name: &str, to: &DataType, id: FunctionId) -> Result<(), CompileError> {
        let message = if self.syms.is_local_itself(name) {
            local_declared(name)
        } else if name == tree::ROOT {
            "`$` is the record, which its parsers type".to_string()
        } else if let Some(node) = self.syms.node(name) {
            let held = node_type(&self.syms, node);
            if held == *to {
                return Ok(());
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
                    self.assign(name, &null, false, true, Here { guard: None, id })?;
                    return Ok(());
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
        fail(Some(id), message)
    }

    /// The compile error for declaring `name` as `to` where it is already `held`. It says how to convert the value.
    fn already(&self, name: &str, held: DataType, to: &DataType) -> String {
        let (held_s, to_s) = (held.spell(), to.spell());
        format!(
            "`{name}` is already {held_s}; to change the type of `{name}` to {to_s}, write `{name}: {to_s} = {name} as {to_s}`"
        )
    }

    /// Carries out `target[key] = value` where only the row knows the key: on each row, the field that `key` names
    /// takes the value, and the unclaimed fields take it where no field has that name.
    fn keyed_write(&mut self, target: &str, index: &Expr, value: &Expr, here: Here) -> Result<(), CompileError> {
        let id = here.id;
        let (name, node) = self.syms.named(target);
        if let Some(e) = self.syms.write_refused(name) {
            return fail(Some(id), e.message);
        }
        if let Some(Node::Leaf(slot)) = node
            && *self.syms.type_of(slot) != DataType::Variant
        {
            let t = self.syms.type_of(slot).spell();
            let message = format!(
                "`{target}[key] = value` writes a key of an object or a position of an array, and `{target}` is {t}"
            );
            return fail(Some(id), message);
        }
        self.open_path(&Place::Unclaimed(name.to_string()).to_string(), Refusal::Raised, here);
        // A key only the row knows opens a closed object.
        if self.syms.object(name).is_none_or(|o| o.unclaimed.is_none()) {
            self.open_new(name, id);
        }
        let key = self.expr_ast(index, id)?;
        if let Err(e) = object_key(&key, index, &self.syms) {
            return fail(Some(id), e.message);
        }
        let value = self.expr_ast(value, id)?;
        let span = value.span;
        let (key, value) = (self.once(key, here), self.once(value, here));
        let object = match resolve(
            &Expr::new(span, ExprKind::Field(target.to_string())),
            &mut self.syms,
            &mut self.res,
        ) {
            Ok(ir) => ir,
            Err(e) => return fail(Some(id), e.message),
        };
        // The value fits each field the key may name, as a declaration's does: coerced by the table, and a row it does
        // not fit is refused. A field holding nothing takes the value's type. A value is converted once, on the rows
        // that name the field, into a slot named for it.
        let mut fit = |path: &str, ty: &DataType, named: &Ir| {
            if value.ty == DataType::Null || *ty == DataType::Null {
                return Ok(value.clone());
            }
            // A pair the table lacks goes through a variant, which refuses each row the key names.
            let coerced = coerce_ir(value.clone(), ty, None, span).or_else(|_| {
                coerce_ir(
                    coerce_ir(value.clone(), &DataType::Variant, None, span)?,
                    ty,
                    None,
                    span,
                )
            })?;
            if coerced.ty == value.ty {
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
            Err(e) => return fail(Some(id), e.message),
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
                    self.bind_writes(&leaf.clone(), vec![(Place::Leaf(leaf), Resolved::Ir(ir))], false, here)?
                }
                place => self.bind_resolved(&place, Resolved::Ir(flatten(ir)), here)?,
            }
        }
        self.note_written(name, here)
    }

    /// Makes `ir` safe to read more than once: computes it into a slot, unless it is a slot or a literal already. Gives
    /// the read.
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
    fn condition(&mut self, ir: Ir, what: &str, id: FunctionId) -> Result<Ir, CompileError> {
        if is_condition(&ir.ty) {
            return Ok(ir);
        }
        fail(
            Some(id),
            match &ir.ty {
                DataType::Variant => format!("{what} {}", variant_use(None)),
                other => format!("{what} must be bool, found {} (no truthiness)", other.spell()),
            },
        )
    }

    /// Carries out one assignment: computes `value`, settles the type of `target`, and writes the value at that type. A
    /// name with a type keeps it, and the value must fit. A `let` (`declares`) and a `:=` (`retypes`) take the value's
    /// type. The value is computed before anything changes, so it may read what the assignment replaces.
    fn assign(
        &mut self,
        target: &str,
        value: &Expr,
        declares: bool,
        retypes: bool,
        here: Here,
    ) -> Result<(), CompileError> {
        // Every parse is the whole value of a local (`inline::PARSE_PREFIX`).
        if let Some((call, shape)) = ParseCall::shaped(value) {
            let open = DataType::Struct(Vec::new(), true);
            self.parse_call(&call, target, shape.unwrap_or(&open), here)?;
            // One with nothing to bind gives an object too.
            if self.syms.node(target).is_none() {
                self.open_new(target, here.id);
            }
            return Ok(());
        }
        if target == tree::ROOT {
            return self.assign_root(value, retypes, here);
        }
        let writes = self.resolve_writes(target, value, here)?;
        let writes = match declares || retypes {
            true => writes,
            false => self.keep_types(target, writes, value, here)?,
        };
        if retypes {
            self.open_path(target, Refusal::Dropped, here);
        }
        self.bind_writes(target, writes, declares, here)
    }

    /// Carries out `$ = value`: the object `value` replaces the record. The engine's own `__` fields and the locals
    /// stay.
    fn assign_root(&mut self, value: &Expr, retypes: bool, here: Here) -> Result<(), CompileError> {
        let mut writes = self.resolve_writes("", value, here)?;
        writes = self.split_objects(writes, here);
        if let [(Place::Leaf(n), r)] = writes.as_slice()
            && n.is_empty()
        {
            let (e, ty) = (describe_expr(value), self.resolved_ty(r).spell());
            return fail(
                Some(here.id),
                format!("`$` is the record, an object, and `{e}` is {ty}; write `r: {{...}} = {e}; $ = r;`"),
            );
        }
        if !retypes {
            writes = self.keep_types(tree::ROOT, writes, value, here)?;
        }
        self.assign_object("", writes, here)
    }

    /// Writes `writes`, the places of one object, over the object `target`, `""` for the record.
    fn assign_object(&mut self, target: &str, writes: Vec<(Place, Resolved)>, here: Here) -> Result<(), CompileError> {
        let Here { id, .. } = here;
        // The record takes no new field with a local's name. One it has already may be hidden by the local.
        let taken = |name: &str| self.syms.names_a_local(name) && self.syms.node(tree::head(name)).is_none();
        let local = (writes.iter()).find(|(p, _)| target.is_empty() && taken(p.name()));
        if let Some((p, _)) = local {
            let local = tree::head(p.name());
            return fail(
                Some(id),
                format!(
                    "`$ = …` writes the field `{local}`, and `{local}` is a local here; give the local another name"
                ),
            );
        }
        self.bind_writes(target, writes, false, here)
    }

    /// Gives each value of `writes`, what `target = value` writes, the type its name has. A value that does not fit is
    /// a compile error.
    fn keep_types(
        &mut self,
        target: &str,
        mut writes: Vec<(Place, Resolved)>,
        value: &Expr,
        here: Here,
    ) -> Result<Vec<(Place, Resolved)>, CompileError> {
        match self.syms.node(target) {
            Some(Node::Leaf(slot)) if !self.is_untyped(target, self.syms.type_of(*slot)) => {
                // An object written over a value is one value.
                if !matches!(writes.as_slice(), [(Place::Leaf(n), _)] if n == target) {
                    let whole = self.expr_ast(value, here.id)?;
                    writes = vec![(Place::Leaf(target.to_string()), Resolved::Ir(whole))];
                }
            }
            _ => writes = self.split_objects(writes, here),
        }
        // `null` over an object nulls its leaves and unclaimed fields, and the name stays the object it was, each leaf
        // at its type, so a later read of the whole object still has one.
        let nulled =
            matches!(writes.as_slice(), [(Place::Leaf(n), r)] if n == target && self.resolved_ty(r) == DataType::Null);
        if let (true, Some(Node::Object(o))) = (nulled, self.syms.node(target)) {
            let null = |ty: &DataType| Resolved::Ir(Ir::new(ty.clone(), Span::default(), IrKind::Literal(Value::Null)));
            return Ok((o.places().into_iter())
                .map(|(p, slot)| (p.under(target), null(self.syms.type_of(slot))))
                .collect());
        }
        if let Some((name, held)) = self.may_retype(&writes) {
            let shown = describe_expr(value);
            let message = format!(
                "`{name}` is {}, and `{shown}` may have a key of that name; to replace `{target}`, write `{target} := {shown}`",
                held.spell()
            );
            return fail(Some(here.id), message);
        }
        let site = Site::Assignment(target.to_string());
        let mut kept = Vec::with_capacity(writes.len());
        for (place, r) in writes {
            let name = place.name();
            let from = self.resolved_ty(&r);
            let value_there = (self.leaf_over(&place))
                .filter(|(at, _)| target == tree::ROOT || binding::at_or_under(at, target))
                .map(|(at, slot)| (at, self.syms.type_of(slot)));
            let refused = match (value_there, self.syms.node(name)) {
                (Some((at, held)), _) => {
                    let object = matches!(held, DataType::Variant | DataType::Struct(..)) || self.is_untyped(at, held);
                    (!object).then(|| field_type_kept(target, value, at, "an object".to_string(), held))
                }
                (None, Some(node)) if matches!(place, Place::Leaf(_)) => {
                    let held = node_type(&self.syms, node);
                    // `[]` is an array of any type until a write says which.
                    let typeless = holds_null(&held) && held.unify(&from).is_some_and(|ty| ty != DataType::Variant);
                    // Null over an object takes its leaves out (Language); a guarded one nulls them on its rows.
                    let nulled = matches!(held, DataType::Struct(..)) && from == DataType::Null;
                    if from == held || typeless || nulled || self.is_untyped(name, &held) {
                        None
                    } else {
                        match assign_ir(self.resolved_ir(r.clone()), &held, &site, None, value.span) {
                            Ok(ir) => {
                                kept.push((place, Resolved::Ir(ir)));
                                continue;
                            }
                            Err(e) if name == target => Some(e.message),
                            Err(_) => Some(field_type_kept(target, value, name, from.spell(), &held)),
                        }
                    }
                }
                _ => None,
            };
            if let Some(message) = refused {
                return fail(Some(here.id), message);
            }
            kept.push((place, r));
        }
        Ok(kept)
    }

    /// Finds a field that `writes` may change without naming it: its type is set, and the write lays keys that only the
    /// row knows into its object. Gives the field and its type.
    fn may_retype(&self, writes: &[(Place, Resolved)]) -> Option<(String, DataType)> {
        writes.iter().find_map(|(place, r)| {
            let Place::Unclaimed(at) = place else { return None };
            if self.is_null_ir(&self.resolved_ir(r.clone())) {
                return None;
            }
            self.syms.object(at)?.fields.iter().find_map(|(key, node)| {
                let (name, held) = (tree::child(at, key), node_type(&self.syms, node));
                let written = || writes.iter().any(|(p, _)| binding::at_or_under(p.name(), &name));
                let outside = tree::is_internal(key) || self.syms.is_local(&name);
                (held != DataType::Variant && !self.is_untyped(&name, &held) && !outside && !written())
                    .then_some((name, held))
            })
        })
    }

    /// Whether the next write may give `name`, of type `held`, any type.
    fn is_untyped(&self, name: &str, held: &DataType) -> bool {
        *held == DataType::Null || self.syms.is_free(name)
    }

    /// The leaf that stands where `place` needs an object, with its slot.
    fn leaf_over<'n>(&self, place: &'n Place) -> Option<(&'n str, SlotId)> {
        match (place, self.syms.node(place.name())) {
            (Place::Unclaimed(name), Some(Node::Leaf(slot))) => Some((name, *slot)),
            _ => self.syms.leaf_above(place.name()),
        }
    }

    /// `r` as an `Ir`: the value itself, or a read of the slot it is in.
    fn resolved_ir(&self, r: Resolved) -> Ir {
        match r {
            Resolved::Slot(s) => field_ir(s, Span::default(), &self.syms),
            Resolved::Ir(ir) => ir,
        }
    }

    /// What `target = value` writes, each place with its value, resolved against the names as they stand. Nothing is
    /// bound yet.
    fn resolve_writes(
        &mut self,
        target: &str,
        value: &Expr,
        here: Here,
    ) -> Result<Vec<(Place, Resolved)>, CompileError> {
        let id = here.id;
        let writes = match binding::writes(target, value, &mut self.syms, &mut self.res) {
            Ok(writes) => writes,
            Err(message) => {
                return fail(Some(id), message);
            }
        };
        let mut resolved: Vec<(Place, Resolved)> = Vec::with_capacity(writes.len());
        for (place, source) in &writes {
            let r = self.resolve_source(source, id)?;
            // The author does not name a key that a spread value may have, so one that nothing reads is no mistake to warn
            // of: only a value the author wrote is an instruction that writes a field.
            let r = match source.is_merged() {
                true => self.staged(place, r, here),
                false => r,
            };
            resolved.push((place.clone(), r));
        }
        Ok(resolved)
    }

    /// Notes the names `value` lists where `name`, which it is written to, is a `ColumnList`, and refuses any value but a
    /// list written out in the code.
    fn note_listed_columns(&mut self, name: &str, value: &Resolved, id: FunctionId) -> Result<(), CompileError> {
        let Some(list) = ColumnList::ALL.into_iter().find(|list| list.field() == name) else {
            return Ok(());
        };
        let texts = DataType::Array(Box::new(DataType::Str));
        let mut kind = match value {
            Resolved::Ir(ir) if ir.ty.unify(&texts) == Some(texts) => Some(&ir.kind),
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
            None => {
                return fail(
                    Some(id),
                    format!(
                        "`{name}` takes a list of field names written in quotes, such as `[\"src_ip\", \"dst_ip\"]`"
                    ),
                );
            }
        }
        Ok(())
    }

    /// Notes `value` as a column's description where `name`, the field written, is in `__destination.columnDescriptions`,
    /// and refuses any value but text written out in the code.
    fn note_column_description(&mut self, name: &str, value: &Resolved, id: FunctionId) -> Result<(), CompileError> {
        if !name.starts_with(COLUMN_DESCRIPTIONS) {
            return Ok(());
        }
        match value {
            Resolved::Ir(ir) if matches!(ir.kind, IrKind::Literal(Value::Null)) => {
                self.column_descriptions.remove(name);
            }
            Resolved::Ir(Ir {
                kind: IrKind::Literal(Value::Str(text)),
                ..
            }) if name != COLUMN_DESCRIPTIONS => {
                self.column_descriptions.insert(name.to_string(), (id, text.clone()));
            }
            _ => {
                return fail(
                    Some(id),
                    format!(
                        "`{COLUMN_DESCRIPTIONS}` takes text written in quotes for each field, such as `{{ user: \"Who signed in\" }}`"
                    ),
                );
            }
        }
        Ok(())
    }

    /// The value `source` gives a place: a copy is the slot it copies, and anything else is what `resolve::source_ir`
    /// computes.
    fn resolve_source(&mut self, source: &Source, id: FunctionId) -> Result<Resolved, CompileError> {
        Ok(match source {
            Source::Slot(s) | Source::Unclaimed(s) => Resolved::Slot(*s),
            _ => {
                let ir = source_ir(source, &mut self.syms, &mut self.res);
                Resolved::Ir(flatten(ir.map_err(|e| e.of(id))?))
            }
        })
    }

    /// The type of `r`.
    fn resolved_ty(&self, r: &Resolved) -> DataType {
        match r {
            Resolved::Slot(s) => self.syms.type_of(*s).clone(),
            Resolved::Ir(ir) => ir.ty.clone(),
        }
    }

    /// Puts `writes` at `target` in place of everything that was at or under it.
    fn bind_writes(
        &mut self,
        target: &str,
        writes: Vec<(Place, Resolved)>,
        declares: bool,
        here: Here,
    ) -> Result<(), CompileError> {
        let Here { id, .. } = here;
        let mut writes = self.split_objects(writes, here);
        for (place, value) in &writes {
            // A merge writes each field it leaves alone with the slot that field already has, so there is nothing of the
            // author's to check.
            if matches!(value, Resolved::Slot(slot) if self.syms.slot_of(place) == Some(*slot)) {
                continue;
            }
            self.note_listed_columns(place.name(), value, id)?;
            self.note_column_description(place.name(), value, id)?;
            self.name_parsed(place, value);
        }
        if self.tries > 0 {
            writes = (writes.into_iter())
                .map(|(place, r)| {
                    let r = self.staged(&place, r, here);
                    (place, r)
                })
                .collect();
        }
        if declares {
            self.syms.unbind(target);
        } else if let Some(e) = self.syms.write_refused(target) {
            return fail(Some(id), e.message);
        }
        self.open_path(target, Refusal::Raised, here);
        for place in self.places_at(target) {
            if writes.iter().any(|(written, _)| *written == place) {
                continue;
            }
            // An object with nothing written in it goes whole, so it hides no key of its name in what is written.
            let kept = |at: &str| {
                writes
                    .iter()
                    .any(|(written, _)| binding::at_or_under(written.name(), at))
            };
            let mut objects = tree::ancestors(place.name()).chain([place.name()]);
            match objects.find(|at| binding::at_or_under(at, target) && !kept(at)) {
                Some(gone) => {
                    self.syms.unbind(gone);
                }
                None => self.syms.unbind_place(&place),
            }
        }
        let empty = writes.is_empty();
        for (place, r) in writes {
            self.bind_resolved(&place, r, here)?;
        }
        // `{}` is an open object with nothing in it.
        if empty && self.syms.node(target).is_none() {
            self.open_new(target, id);
        }
        self.note_written(target, here)
    }

    /// Records a write at or under `name` for each `try`, `catch` and `finally` around it, so that a row an exception
    /// stops later keeps what it wrote before that.
    fn note_written(&mut self, name: &str, here: Here) -> Result<(), CompileError> {
        let depth = self.outer.len();
        for i in 0..self.stops.len() {
            if self.stops[i].depth == depth {
                let written = self.syms.root.clone();
                self.syms.root = self.stops[i].tree.clone();
                match here.guard {
                    Some(rows) => self.meet(written.clone(), rows, name, here.id)?,
                    None => self.syms.root = written.clone(),
                }
                self.stops[i].tree = std::mem::replace(&mut self.syms.root, written);
            }
        }
        Ok(())
    }

    /// Splits every object in `writes` into its leaves and unclaimed fields, because a slot never has an object. A
    /// value is computed once, however many pieces it has.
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

    /// Gives each slot of a parse that `value` reads the name `place`, so that an exception the parse raises there
    /// cites the author's name.
    fn name_parsed(&mut self, place: &Place, value: &Resolved) {
        let origins = &mut self.syms.origins;
        let mut name = |s: SlotId| {
            if is_parsed(&origins[s].name) {
                origins[s].name = place.to_string();
            }
        };
        match value {
            Resolved::Slot(s) => name(*s),
            Resolved::Ir(ir) => walk_slots(ir, &mut name),
        }
    }

    /// Computes `r`, the value for `place`, into a slot before anything is written. Inside a `try`, a row whose value
    /// fails then leaves before the write.
    fn staged(&mut self, place: &Place, r: Resolved, here: Here) -> Resolved {
        match r {
            Resolved::Ir(ir) if !matches!(ir.kind, IrKind::Field(_) | IrKind::Literal(_)) => {
                let slot = self.syms.alloc(place.name().to_string(), ir.ty.clone(), Origin::Temp);
                self.computed(ir, slot, here);
                Resolved::Slot(slot)
            }
            r => r,
        }
    }

    /// The places at or under `name` that are bound.
    fn places_at(&self, name: &str) -> Vec<Place> {
        match self.syms.named(name) {
            (name, Some(Node::Leaf(_))) => vec![Place::Leaf(name.to_string())],
            (name, Some(Node::Object(o))) => o.places().into_iter().map(|(p, _)| p.under(name)).collect(),
            (_, None) => Vec::new(),
        }
    }

    /// Binds `place` to `r` on the rows that `here`'s guard selects. The other rows keep the value they have.
    fn bind_resolved(&mut self, place: &Place, r: Resolved, here: Here) -> Result<(), CompileError> {
        let Here { guard, id } = here;
        let held = self.syms.slot_of(place);
        let shares = |s: SlotId| !self.in_loop() && !self.syms.free.contains(&s);
        let ir = match r {
            // A spread lays a name's own value back: nothing to write.
            Resolved::Slot(s) if held == Some(s) => return Ok(()),
            Resolved::Slot(s) if shares(s) => {
                self.syms.put_place(place, s);
                let made = self.syms.origins.len();
                self.syms.aliases.push((s, place.to_string(), made, id));
                return Ok(());
            }
            r => self.resolved_ir(r),
        };
        let null = self.is_null_ir(&ir);
        // The version this write replaces, whose value every row the block does not run on keeps.
        let version = matches!(place, Place::Leaf(_)).then(|| self.version(place).0);
        let before = version.and_then(|version| match version.kind {
            IrKind::Literal(Value::Null) => Some(None),
            IrKind::Field(s) if version.ty == ir.ty => Some(Some(s)),
            _ => None,
        });
        // What runs, runs only on the rows of its path, so no other row takes an exception from it.
        let ir = match guard {
            Some(rows) if before.is_some() || !matches!(ir.kind, IrKind::Literal(_) | IrKind::Field(_)) => {
                let rows = Ir::new(DataType::Bool, ir.span, IrKind::Field(rows));
                let other = match before.flatten() {
                    Some(s) => Ir::new(ir.ty.clone(), ir.span, IrKind::Field(s)),
                    None => Ir::new(DataType::Null, ir.span, IrKind::Literal(Value::Null)),
                };
                flatten(blend(Some(rows), ir, other))
            }
            _ => ir,
        };
        let ty = match place {
            Place::Unclaimed(_) => DataType::Variant,
            Place::Leaf(_) => ir.ty.clone(),
        };
        let out = self.syms.bind_place(place, ty.clone(), Origin::Function(id));
        if null {
            self.syms.note_null(out);
        }
        if let (Some(rows), Some(before)) = (guard, before) {
            self.kept.insert(out, (rows, before));
        }
        self.emit(Op::Eval { ir }, out, ty, id);
        Ok(())
    }

    /// Whether `ir` is null on every row: the literal, or a copy of a slot that is.
    fn is_null_ir(&self, ir: &Ir) -> bool {
        match ir.kind {
            IrKind::Literal(Value::Null) => true,
            IrKind::Field(s) => self.syms.is_null(s),
            _ => false,
        }
    }

    /// Emits the parse that `call` describes, reading text from `in_slot`, and writes the object it gives to `local`.
    fn parse_into(
        &mut self,
        call: &ParseCall,
        in_slot: SlotId,
        local: &str,
        ty: &DataType,
        here: Here,
    ) -> Result<(), CompileError> {
        let Here { guard, id } = here;
        let step = std::mem::take(&mut self.parser);
        let (kind, matcher) = match call.kind(self.grok_patterns) {
            Ok(k) => k,
            Err(message) => return fail(Some(id), message),
        };
        match self.syms.type_of(in_slot) {
            // Bytes are not text until a `decode` says how to read them.
            DataType::Str | DataType::Null => {}
            DataType::Variant => {
                let named = match &call.input.kind {
                    ExprKind::Field(name) => undeclared_use(name, &format!("`{name}: str = {name};`"), &self.syms),
                    _ => None,
                };
                let message = named.unwrap_or_else(|| format!("`{}` {}", describe_expr(call.input), variant_use(None)));
                return fail(Some(id), message);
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
                return fail(Some(id), message);
            }
        }
        let keys = matcher_keys(&kind, &matcher);
        for name in &step.chosen {
            if !keys.iter().flatten().any(|(k, _)| k == name) {
                self.warn(
                    id,
                    format!("no pattern captures `{name}`, so this step never writes it"),
                );
            }
        }
        let formats = match call.formats() {
            Ok(f) => f,
            Err(message) => return fail(Some(id), message),
        };
        let declared = parse_fields(keys, ty, &step);
        if let Some(message) = lower::declares_both(&declared) {
            return fail(Some(id), message);
        }

        // A dynamic parser's declared object is its leaves and its unclaimed fields: each leaf is a field the
        // parse writes, and the object takes the keys under its name that no leaf takes.
        let (mut leaves, declared_objects) = match kind.is_dynamic() {
            true => lower_objects(&declared),
            false => (declared, Vec::new()),
        };
        if let Some(d) = leaves.iter().find(|d| is_reserved(&d.name)) {
            return fail(Some(id), reserved(&d.name));
        }
        let fields = leaves.iter_mut().map(|d| (d.name.as_str(), &d.ty, &mut d.time_source));
        if let Err(message) = read_formats(formats, fields) {
            return fail(Some(id), message);
        }

        // Every declared field gets a slot of its declared type, whether or not anything reads it.
        let fields: Vec<Output> = leaves
            .iter()
            .map(|d| Output {
                name: d.name.clone(),
                slot: self
                    .syms
                    .alloc(tree::join(local, &d.name), d.ty.clone(), Origin::Function(id)),
                ty: d.ty.clone(),
                time_source: d.time_source.clone(),
                unclaimed: false,
            })
            .collect();
        let schema = match kind {
            ParserKind::Json { .. } | ParserKind::KeyValue(_) | ParserKind::Cef { .. } | ParserKind::Xml { .. } => {
                schema_keys(step.schemas, &step.into).map(std::sync::Arc::new)
            }
            _ => None,
        };
        let objects: Vec<ParseObject> = declared_objects
            .iter()
            .map(|(name, closed)| ParseObject {
                name: name.clone(),
                out: self.syms.alloc(
                    Place::Unclaimed(tree::join(local, name)).to_string(),
                    DataType::Variant,
                    Origin::Function(id),
                ),
                closed: *closed,
                schema: schema.clone().filter(|_| name.is_empty()),
            })
            .collect();
        // The object the parse gives, whole: a write under the guard, as any is. A closed object has no unclaimed
        // fields: the parse dropped each key it had there.
        let writes: Vec<(Place, Resolved)> = (declared_objects.iter().zip(&objects))
            .filter(|((_, closed), _)| !closed)
            .map(|((name, _), o)| (Place::Unclaimed(tree::join(local, name)), o.out))
            .chain((leaves.iter().zip(&fields)).map(|(d, f)| (Place::Leaf(tree::join(local, &d.name)), f.slot)))
            .map(|(place, slot)| (place, Resolved::Slot(slot)))
            .collect();
        let out = self.syms.temp(DataType::Bool, Origin::Temp);
        self.emit(
            Op::Call {
                input: in_slot,
                guard,
                outputs: fields,
                call: Call::Parse { kind, matcher, objects },
            },
            out,
            DataType::Bool,
            id,
        );

        self.bind_writes(local, writes, false, here)
    }

    /// Carries out `try { body } catch (var: kinds) { catch } ... finally { finally }`. A row leaves the body at its
    /// first exception. The first `catch` that takes one of its kinds runs on that row, with those exceptions cleared,
    /// `var.kind` the first such kind and `var.message` their text. A `catch` that names no kind takes every kind a
    /// `try` can catch. A row's other exceptions go on to the next `catch`, and past the last as if no `catch` had
    /// taken them. The `finally` runs on every row that entered the `try`, whatever left it.
    fn try_catch(
        &mut self,
        body: &[Stmt],
        catches: &[Catch],
        finally: &[Stmt],
        here: Here,
    ) -> Result<(), CompileError> {
        let Here { guard, id } = here;
        let span = Span::default();
        let entered = guard.filter(|_| !finally.is_empty()).map(|g| self.copy_guard(g, id));
        let (reached, left) = (self.reached, self.exits.len());
        self.open_stop();
        let mut mask = self.tried(!catches.is_empty(), guard, body, id)?;
        let mut stopped = self.close_stop();
        let mut paths = Vec::new();
        if self.reached {
            let rows = self.copy_guard(mask, id);
            paths.push((self.syms.root.clone(), Some(rows)));
        }
        let throws = |catch: &[Stmt]| Stmt::any(catch, &|_| true, &mut |s| matches!(s, Stmt::Throw(_)));
        let leaves = |b: &[Stmt]| Stmt::any(b, &|_| true, &mut |s| matches!(s, Stmt::Leave { .. }));
        // A row with an exception that no `catch` takes, or that one throws again, runs only part of what it was in. One
        // that left the `try` early runs the `finally` too.
        if catches.iter().all(|(_, kinds, _)| !kinds.is_empty())
            || catches.iter().any(|(_, _, catch)| throws(catch))
            || !finally.is_empty() && (leaves(body) || catches.iter().any(|(_, _, catch)| leaves(catch)))
        {
            paths.insert(0, (Object::default(), None));
        }
        if catches.is_empty() {
            self.end(mask, id)?;
        }
        // A typed `catch` gives back what it did not clear: inside the next `catch`'s `try`, or after the last.
        let mut rest = None;
        for (var, kinds, catch) in catches {
            if let Some(op) = rest.take() {
                mask = self.tried(true, guard, &[], id)?;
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
            let keep = typed || throws(catch);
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
            self.end(mask, id)?;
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
            self.syms.root = stopped;
            self.reached = reached;
            self.open_stop();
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
            )?;
            if let Some(scope) = scope {
                self.syms.close_scope(&scope);
                self.catch_scopes.pop();
            }
            self.end(mask, id)?;
            stopped = self.close_stop();
            if self.reached {
                paths.push((self.syms.root.clone(), Some(mask)));
            }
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
        if let Some((partly, None)) = paths.first_mut() {
            *partly = stopped;
        }
        self.join(paths, id)?;
        if !finally.is_empty() {
            self.open_stop();
            let mask = self.tried(false, entered, finally, id)?;
            self.end(mask, id)?;
            // An exception stops a `finally` where it happens, as it stops a body.
            self.syms.root = self.close_stop();
            for exit in &mut self.exits[left..] {
                exit.tree = self.syms.root.clone();
            }
        }
        Ok(())
    }

    /// Starts recording what each row writes, for a `try`, a `catch` or a `finally` that an exception may stop.
    fn open_stop(&mut self) {
        let (tree, depth) = (self.syms.root.clone(), self.outer.len());
        self.stops.push(Stop { tree, depth });
    }

    /// Ends what `open_stop` started. Gives the names as each row left them, wherever it stopped.
    fn close_stop(&mut self) -> Object {
        self.stops.pop().expect("`open_stop` pushed it").tree
    }

    /// A copy of the mask `guard` as it is now. The original loses a row when the row leaves the region.
    fn copy_guard(&mut self, guard: SlotId, id: FunctionId) -> SlotId {
        let copy = self.syms.temp(DataType::Bool, Origin::Guard);
        let ir = Ir::new(DataType::Bool, Span::default(), IrKind::Field(guard));
        self.emit(Op::Eval { ir }, copy, DataType::Bool, id);
        copy
    }

    /// Carries out `throw e`: the exceptions that the `catch` cleared go back on their rows. It is refused in a loop
    /// inside the `catch`, whose trips number their rows afresh.
    fn throw(&mut self, e: &Expr, here: Here) -> Result<(), CompileError> {
        let Here { guard, id } = here;
        let ExprKind::Field(name) = &e.kind else {
            unreachable!("the parser reads a name after `throw`")
        };
        let Some(caught) = self.syms.lookup(&format!("{name}.message")) else {
            let why = format!("`throw {name}`: `{name}` no longer holds what its `catch` took");
            return fail(Some(id), why);
        };
        if self.loop_firsts.last().is_some_and(|&first| caught < first) {
            let why = format!(
                "`throw {name}` cannot appear inside a loop in its `catch`: set a flag in the loop and \
                 `if (flag) throw {name}` after it"
            );
            return fail(Some(id), why);
        }
        let out = self.syms.temp(DataType::Bool, Origin::Temp);
        let op = Op::Try(TryStep::Throw {
            caught,
            rows: guard,
            handled: Vec::new(),
        });
        self.emit(op, out, DataType::Bool, id);
        Ok(())
    }

    /// Compiles `stmts` as the body of a `try`, on the rows `outer` selects: an exception takes a row out of it. Gives
    /// the region's mask, for the caller to end.
    fn tried(
        &mut self,
        catches: bool,
        outer: Option<SlotId>,
        stmts: &[Stmt],
        id: FunctionId,
    ) -> Result<SlotId, CompileError> {
        let mask = self.begin(Region::Try { catches }, outer, None, id);
        self.tries += 1;
        self.code_block(stmts, Here { guard: Some(mask), id })?;
        self.tries -= 1;
        Ok(mask)
    }

    /// Opens `region`, which rows can leave early, on the rows of `outer` where `cond` is true. Gives its mask, the
    /// guard for what is compiled inside it.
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

    /// Closes the region that `begin` opened with `mask`. The rows that left it early go on from here with those that
    /// did not.
    fn end(&mut self, mask: SlotId, id: FunctionId) -> Result<(), CompileError> {
        self.regions.pop();
        let region = self.regions.len();
        let left: Vec<_> = self.exits.extract_if(.., |exit| exit.to == region).collect();
        if !left.is_empty() {
            let ended = self.reached.then(|| (self.syms.root.clone(), Some(mask)));
            let left = left.into_iter().map(|exit| (exit.tree, Some(exit.rows)));
            self.join(left.chain(ended).collect(), id)?;
        }
        let out = self.syms.temp(DataType::Bool, Origin::Temp);
        self.emit(Op::End { mask }, out, DataType::Bool, id);
        Ok(())
    }

    /// Compiles `stmts` in a region of their own, opened and closed here.
    fn region(
        &mut self,
        region: Region,
        outer: Option<SlotId>,
        cond: Option<Ir>,
        stmts: &[Stmt],
        id: FunctionId,
    ) -> Result<(), CompileError> {
        let mask = self.begin(region, outer, cond, id);
        self.code_block(stmts, Here { guard: Some(mask), id })?;
        self.end(mask, id)
    }

    /// Carries out `drop()`, `break`, `continue` or an inlined `return`: the rows of `here`'s guard leave every region
    /// out to the nearest `to`.
    fn leave(&mut self, to: Region, here: Here) -> Result<(), CompileError> {
        let Here { guard, id } = here;
        match (guard, self.regions.iter().rposition(|region| *region == to)) {
            (Some(rows), Some(region)) => {
                // A row that a `drop()` takes comes back nowhere.
                if self.reached && to != Region::Pipeline {
                    let (tree, rows) = (self.syms.root.clone(), self.copy_guard(rows, id));
                    self.exits.push(Exit { to: region, tree, rows });
                    self.reached = false;
                }
                let out = self.syms.temp(DataType::Bool, Origin::Temp);
                self.emit(Op::Leave { to, rows }, out, DataType::Bool, id);
            }
            _ => {
                let word = if to == Region::Trip { "continue" } else { "break" };
                return fail(Some(id), format!("`{word}` is only valid inside a loop"));
            }
        }
        Ok(())
    }

    /// Compiles one trip of a loop, so that a row can end the trip or the loop early. A `while`'s `test` is its
    /// condition and what runs before each test after the first. Gives the mask of the rows still in the loop, where a
    /// row can leave it, and the regions around the loop that a row can leave from inside it.
    fn trip(
        &mut self,
        test: Option<(&Expr, &[Stmt])>,
        body: &[Stmt],
        id: FunctionId,
    ) -> Result<(Option<SlotId>, Vec<usize>), CompileError> {
        let enter = |s: &Stmt| !matches!(s, Stmt::Function { .. });
        if test.is_none() && self.tries == 0 && !Stmt::any(body, &enter, &mut |s| matches!(s, Stmt::Leave { .. })) {
            self.code_block(body, Here { guard: None, id })?;
            return Ok((None, Vec::new()));
        }
        let left = self.exits.len();
        if self.tries > 0 {
            self.open_stop();
        }
        let stay = self.begin(Region::Loop, None, None, id);
        self.region(Region::Trip, Some(stay), None, body, id)?;
        if let Some((cond, next)) = test {
            self.code_block(next, Here { guard: Some(stay), id })?;
            let leave = [Stmt::Leave {
                to: Region::Loop,
                span: cond.span,
            }];
            self.if_stmt(cond, [&[], &leave], WHILE_CONDITION, Here { guard: Some(stay), id })?;
        }
        let region = self.regions.len() - 1;
        let mut around = Vec::new();
        for exit in &mut self.exits[left..] {
            let to = std::mem::replace(&mut exit.to, region);
            if to != region && !around.contains(&to) {
                around.push(to);
            }
        }
        if self.tries > 0 {
            let tree = self.close_stop();
            self.exits.insert(
                left,
                Exit {
                    to: region,
                    tree,
                    rows: stay,
                },
            );
        }
        self.end(stay, id)?;
        Ok((Some(stay), around))
    }

    /// Emits the parse or lookup `call` and writes the object it gives, of type `ty`, to `local`.
    fn parse_call(&mut self, call: &ParseCall, local: &str, ty: &DataType, here: Here) -> Result<(), CompileError> {
        let in_slot = self.input_slot(call.input, here)?;
        if call.name == "lookup" {
            return self.lookup_call(call, in_slot, local, ty, here);
        }
        self.parse_into(call, in_slot, local, ty, here)
    }

    /// The slot holding `e`'s value: a field's own, or one `e` is computed into under `here`'s guard.
    fn input_slot(&mut self, e: &Expr, here: Here) -> Result<SlotId, CompileError> {
        let input = self.expr_ast(e, here.id)?;
        if let IrKind::Field(slot) = input.kind {
            return Ok(slot);
        }
        let slot = self.syms.temp(input.ty.clone(), Origin::Temp);
        self.computed(input, slot, here);
        Ok(slot)
    }

    /// Emits the lookup that `call` describes and writes the object it gives to `local`. An output has the type `ty`
    /// declares for it, else its column's type in the table, else variant.
    fn lookup_call(
        &mut self,
        call: &ParseCall,
        in_slot: SlotId,
        local: &str,
        ty: &DataType,
        here: Here,
    ) -> Result<(), CompileError> {
        let Here { id, .. } = here;
        let args = match call.lookup() {
            Ok(args) => args,
            Err(message) => return fail(Some(id), message),
        };
        let tables = self.tables;
        let table = match tables.get(&args.table) {
            Some(Ok(table)) => table,
            Some(Err(e)) => return fail(Some(id), format!("lookup table `{}`: {e}", args.table)),
            None => {
                let mut names: Vec<&str> = tables.keys().map(String::as_str).collect();
                names.sort_unstable();
                let has = match names.is_empty() {
                    true => "none".to_string(),
                    false => name_hint(names.into_iter()),
                };
                return fail(
                    Some(id),
                    format!("no lookup table is named `{}`; the bundle has {has}", args.table),
                );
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
        if let Err(message) = call.formats().and_then(|f| read_formats(f, fields)) {
            return fail(Some(id), message);
        }
        let spec = LookupSpec {
            source: &table.source,
            match_kind: args.match_kind,
            multiplicity: args.multiplicity,
            key_column: &args.key_column,
            outputs: &outputs,
        };
        self.lookup_into(&describe_expr(call.input), in_slot, &spec, local, here)
    }

    /// Emits a lookup of the key in `in_slot` as `spec` says, and writes each output under `local`. `input` is the key
    /// as an error names it.
    fn lookup_into(
        &mut self,
        input: &str,
        in_slot: SlotId,
        spec: &LookupSpec,
        local: &str,
        here: Here,
    ) -> Result<(), CompileError> {
        let Here { guard, id } = here;
        // A key is read, so a variant one needs its declaration. A `null` one belongs to every type, and
        // misses on every row.
        let in_ty = match self.syms.type_of(in_slot).clone() {
            DataType::Variant => {
                let hint = format!("`{input}: str = {input};`");
                let message = undeclared_use(input, &hint, &self.syms)
                    .unwrap_or_else(|| format!("lookup input `{input}` {}", variant_use(Some(&hint))));
                return fail(Some(id), message);
            }
            t => t,
        };
        if !matches!(
            in_ty,
            DataType::Null | DataType::Bool | DataType::I64 | DataType::F64 | DataType::Str | DataType::Bytes
        ) {
            return fail(
                Some(id),
                format!(
                    "lookup input `{input}` has type {}, which can't be used as a lookup key",
                    in_ty.spell()
                ),
            );
        }
        if spec.outputs.is_empty() {
            return fail(Some(id), "lookup has no output columns".to_string());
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
                    return fail(
                        Some(id),
                        "an MMDB lookup source must use CIDR matching (it has no other \
                         notion of a key column) -- its own IP trie is the match"
                            .to_string(),
                    );
                }
                if spec.multiplicity == crate::plan::config::Multiplicity::All {
                    return fail(
                        Some(id),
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
        let table = match loaded {
            Ok(table) => table,
            Err(e) => return fail(Some(id), format!("lookup: {e}")),
        };

        // The loader admits only these, but a `PipelineConfig` is built by hand too, and the executor's
        // conversion has no arm for anything else.
        for o in spec.outputs.iter() {
            let scalar = matches!(
                o.ty,
                DataType::Str | DataType::I64 | DataType::F64 | DataType::Bool | DataType::DateTime | DataType::Variant
            );
            if !scalar || (o.time_source.is_some() != (o.ty == DataType::DateTime)) {
                return fail(
                    Some(id),
                    format!(
                        "lookup output `{}` is {}, but an output is one value: str, i64, f64, bool, datetime or variant",
                        o.field, o.ty
                    ),
                );
            }
        }

        // Every text an output can take that is known before a record is read is checked here: its default, and a row
        // table's cells. An MMDB record's shape and values are known only at run time.
        for o in spec.outputs.iter() {
            let misfits = |text: &str| !crate::lookup::fits(text, &o.ty, o.time_source.as_ref());
            if let Some(default) = o.default.as_ref().filter(|default| misfits(default)) {
                return fail(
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
                return fail(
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
                return fail(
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
                    slot: self
                        .syms
                        .alloc(tree::join(local, &o.field), out_ty, Origin::Function(id)),
                    ty: o.ty.clone(),
                    time_source: o.time_source.clone(),
                    unclaimed: false,
                }
            })
            .collect();
        let writes = (spec.outputs.iter().zip(&outputs))
            .map(|(o, out)| (Place::Leaf(tree::join(local, &o.field)), Resolved::Slot(out.slot)))
            .collect();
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
        self.bind_writes(local, writes, false, here)
    }

    /// Carries out `unroll(field, keep_parent_fields)`: each element of the array `field` gets a row of its own, on
    /// which `field` is the element.
    fn unroll(&mut self, field: &str, keep_parent_fields: bool, here: Here) -> Result<(), CompileError> {
        let Here { guard, id } = here;
        if self.tries > 0 {
            return fail(
                Some(id),
                "`unroll` cannot appear inside a `try`: it changes how many rows there are, and the exceptions the \
                 `try` catches are counted by row. Unroll before the `try`",
            );
        }
        if guard.is_some() || self.in_loop() {
            return fail(
                Some(id),
                "Unroll cannot appear inside a conditional or a loop: it changes how many rows there are, and a \
                 row the condition does not take would have no value for the field it unrolls. Unroll first, \
                 then filter or drop the rows",
            );
        }
        let Some(array_slot) = self.syms.lookup(field) else {
            return fail(Some(id), format!("unroll field `{field}` is not bound"));
        };
        let array_ty = self.syms.layout[array_slot].clone();
        let DataType::Array(element_ty) = array_ty else {
            return fail(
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
        self.bind_writes(field, write, false, Here { guard: None, ..here })
    }

    /// Compiles a block's statements in order. A name the block `let`s is a local from its `let` to the end of the
    /// block. A write to that name before the `let` is a write to the name outside.
    fn code_block(&mut self, stmts: &[Stmt], here: Here) -> Result<(), CompileError> {
        let Here { id, .. } = here;
        // By the name the user wrote: two `let`s of one name are two locals once the inliner renames them.
        let mut names: Vec<std::borrow::Cow<str>> = Vec::new();
        for stmt in stmts {
            if let Stmt::Let { name, name_span, .. } = stmt
                && !is_parsed(name)
            {
                let name = crate::expr::inline::user_names(name);
                if names.contains(&name) {
                    let message = format!("`{name}` is already declared in this code block");
                    return Err(CompileError::new(Some(id), message).at(Some(*name_span)));
                }
                names.push(name);
            }
        }
        let mut scopes: Vec<Scope> = Vec::new();
        for stmt in stmts {
            if let Stmt::Let { name, name_span, .. } = stmt {
                let field = crate::expr::inline::user_names(name);
                if !is_parsed(name) && self.syms.node(&field).is_some() {
                    self.warn_at(id, *name_span, format!("the local `{field}` hides the field `{field}`"));
                }
                scopes.push(self.syms.open_scope(name));
            }
            self.statement(stmt, here)?;
        }
        for scope in scopes.iter().rev() {
            self.syms.close_scope(scope);
        }
        Ok(())
    }

    /// Compile one statement under `here`'s guard. An error with no place of its own takes the statement's.
    fn statement(&mut self, stmt: &Stmt, here: Here) -> Result<(), CompileError> {
        let place = |e: CompileError| CompileError {
            span: e.span.or_else(|| stmt.head_span()),
            ..e
        };
        self.statement_parts(stmt, here).map_err(place)
    }

    /// Compiles one statement. An error may lack its place, which `statement` adds.
    fn statement_parts(&mut self, stmt: &Stmt, here: Here) -> Result<(), CompileError> {
        let Here { guard, id } = here;
        // A caught exception is read, never written: `throw` gives back what its `catch` took.
        let written: Vec<&String> = match stmt {
            Stmt::Assign { target, .. } | Stmt::IndexAssign { target, .. } | Stmt::Unroll { field: target, .. } => {
                vec![target]
            }
            _ => Vec::new(),
        };
        let caught = |n: &&String| (self.syms.local_index(n)).is_some_and(|i| self.catch_scopes.contains(&i));
        if let Some(n) = written.into_iter().find(caught) {
            return fail(
                Some(id),
                format!("`{n}` is a caught exception, which is read and never written"),
            );
        }
        {
            match stmt {
                // `expr::inline::expand` removes these before compilation.
                Stmt::Function { name, .. } => fail(
                    Some(id),
                    format!("internal: `function {name}` reached the compiler un-inlined"),
                ),
                Stmt::Return(_) => fail(Some(id), "internal: `return` reached the compiler un-inlined"),
                Stmt::Leave { to, .. } => self.leave(*to, here),
                Stmt::If { .. } | Stmt::For { .. } | Stmt::While { .. } | Stmt::Try { .. } | Stmt::Body(_) => {
                    self.construct_stmt(stmt, here)
                }
                // A `let` puts the name's own binding from before it out of reach, whatever its value binds. The scope
                // puts it back when the block ends.
                Stmt::Let { name, value, .. } => self.assign(name, value, true, false, here),
                Stmt::Assign { target, value, .. } if self.folding.last().is_some_and(|f| f.accs.contains(target)) => {
                    self.fold_write(target, value, here)
                }
                Stmt::Assign {
                    target, value, retypes, ..
                } => self.assign(target, value, false, *retypes, here),
                Stmt::Declare { name, ty, .. } => self.declare(name, ty, id),
                // Checked, then discarded: there are no side effects.
                Stmt::Expr(e) => {
                    self.answer_cut(e, id);
                    self.expr_ast(e, id).map(|_| ())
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
                        self.assign(target, &Expr::new(value.span, write), false, false, here)
                    } else {
                        self.keyed_write(target, index, value, here)
                    }
                }
                Stmt::Drop(_) => {
                    if self.in_loop() {
                        return fail(
                            Some(id),
                            "`drop()` cannot appear inside a loop: it drops the row, which no trip owns; set a flag \
                             in the loop and `if (flag) drop()` after it",
                        );
                    }
                    // Unguarded, every row still in the pipeline leaves it.
                    let rows = guard.unwrap_or(SLOT_LIVE);
                    self.leave(Region::Pipeline, Here { guard: Some(rows), id })
                }
                Stmt::Unroll { field, keep, .. } => self.unroll(field, *keep, here),
                Stmt::Throw(e) => self.throw(e, here),
            }
        }
    }

    /// Compiles a loop with `f` so that every trip starts with the same types. A name's type at the start is what the
    /// loop begins with and what a trip ends with meet at, so the loop is compiled again until no name's type changes.
    /// A name's type changes once at most, and one that would change again is a variant, so this always ends.
    fn settle_loop(
        &mut self,
        id: FunctionId,
        f: impl Fn(&mut Self) -> Result<(), CompileError>,
    ) -> Result<(), CompileError> {
        let mut changed = HashSet::new();
        loop {
            let saved = self.snapshot();
            f(self)?;
            let mut late = std::mem::take(&mut self.late);
            if late.is_empty() {
                return Ok(());
            }
            self.restore(saved);
            // An object comes before its fields.
            late.sort_by_key(|(place, ..)| (matches!(place, Place::Leaf(_)), place.name().len()));
            for (place, ty, free) in late {
                let (ty, free) = match changed.insert(place.clone()) {
                    true => (ty, free),
                    false => (DataType::Variant, true),
                };
                self.start_as(&place, &ty, free, id)?;
            }
        }
    }

    /// Gives `place`, before a loop, the type that what it has and `ty`, what a trip leaves there, meet at.
    fn start_as(&mut self, place: &Place, ty: &DataType, free: bool, id: FunctionId) -> Result<(), CompileError> {
        match (place, self.syms.node(place.name())) {
            // A trip reads what the trip before it wrote, so what was null before the loop may hold a value in it.
            (Place::Unclaimed(_), _) => {
                let (ir, _) = self.version(place);
                self.bind_version(place, ir, &DataType::Variant, false, id);
            }
            (Place::Leaf(name), Some(Node::Object(_))) => self.flatten_object(name, id)?,
            (Place::Leaf(name), _) => {
                let (ir, held_free) = self.version(place);
                self.open_path(name, Refusal::Dropped, Here { guard: None, id });
                let met = ir.ty.unify(ty).unwrap_or(DataType::Variant);
                self.bind_version(place, ir, &met, free || held_free, id);
            }
        }
        Ok(())
    }

    /// Compiles a `while`, on the rows whose condition was true before it. A body that assigns nothing is a compile
    /// error, because its condition could never change.
    fn while_loop(&mut self, cond: &Expr, body: &[Stmt], next: &[Stmt], here: Here) -> Result<(), CompileError> {
        let Here { id, .. } = here;
        self.unshare_assigned(body, None, id);
        self.unshare_assigned(next, None, id);
        let mut ends = Default::default();
        let (body_instrs, (acc_names, accumulators)) = self.loop_body(None, id, |c| {
            ends = c.trip(Some((cond, next)), body, id)?;
            Ok(())
        })?;
        let (stay, around) = ends;
        let mut computed = Vec::new();
        assigned(next, &mut computed);
        if acc_names.iter().all(|n| computed.contains(n)) {
            return fail(
                Some(id),
                "a `while` body that assigns nothing can never change its own \
                         condition, so the loop either runs zero times or forever -- \
                         assign something the condition reads",
            );
        }

        let compiled = Loop {
            array: None,
            accumulators,
            body: body_instrs,
            stay,
            budget: Some(crate::startup_config::loop_budget()),
        };
        self.emit_loop(compiled, around, here)
    }

    /// Emits the loop `compiled`. A row that left one of the regions `around` it leaves that region here, with what its
    /// last trip wrote.
    fn emit_loop(&mut self, compiled: Loop, around: Vec<usize>, here: Here) -> Result<(), CompileError> {
        let Here { guard, id } = here;
        let (out, out_ty) = match compiled.accumulators.first() {
            Some(&(_, w)) => (w, self.syms.type_of(w).clone()),
            None => (self.syms.temp(DataType::Bool, Origin::Temp), DataType::Bool),
        };
        let entered = guard.filter(|_| !around.is_empty() || !self.stops.is_empty());
        let entered = entered.map(|g| self.copy_guard(g, id));
        self.emit_under(guard, Op::Loop(compiled), out, out_ty, id);
        self.note_written("", Here { guard: entered, id })?;
        for to in around {
            let (tree, rows) = (self.syms.root.clone(), entered.expect("a region to leave has a guard"));
            self.exits.push(Exit { to, tree, rows });
        }
        Ok(())
    }

    /// Compiles a `for` over `array`, its slot and the type of its elements, with `var` as the element.
    fn for_loop(
        &mut self,
        var: &str,
        array: (SlotId, &DataType),
        body: &[Stmt],
        here: Here,
    ) -> Result<(), CompileError> {
        let (id, (array_slot, element_ty)) = (here.id, array);
        let scope = self.syms.open_scope(var);
        let element_slot = self
            .syms
            .alloc(var.to_string(), element_ty.clone(), Origin::Function(id));
        let mut leaves = Vec::new();
        bind_element(&mut self.syms, var, element_slot, &Origin::Function(id), &mut leaves);

        // A fold cannot stop part-way, which an exception inside a `try` must. It keeps its accumulator's type,
        // and does not note what it writes, which a destination's field needs.
        if self.tries == 0
            && let Some(accs) = independent(body, var, &self.syms)
            && accs.iter().all(|a| {
                (self.syms.lookup(a)).is_some_and(|slot| !holds_null(self.syms.type_of(slot)))
                    && !self.syms.is_free(a)
                    && tree::head(a) != tree::DESTINATION
            })
            && self.array_fold(&accs, (array_slot, element_slot), &leaves, body, here)?
        {
            self.syms.close_scope(&scope);
            return Ok(());
        }

        // Every place the body binds outside the loop variable is an accumulator. Each trip reads the
        // element's leaves from it first.
        self.unshare_assigned(body, Some(var), id);
        let mut ends = Default::default();
        let (body_instrs, (_, accumulators)) = self.loop_body(Some(var), id, |c| {
            for (slot, ir) in &leaves {
                c.emit(Op::Eval { ir: ir.clone() }, *slot, ir.ty.clone(), id);
            }
            ends = c.trip(None, body, id)?;
            Ok(())
        })?;
        let (stay, around) = ends;
        self.syms.close_scope(&scope);

        let compiled = Loop {
            array: Some((array_slot, element_slot)),
            accumulators,
            body: body_instrs,
            stay,
            budget: None,
        };
        self.emit_loop(compiled, around, here)
    }

    /// Compiles a statement that has a block of its own: an `if`, a `try`, a loop or an inlined function's body.
    fn construct_stmt(&mut self, stmt: &Stmt, here: Here) -> Result<(), CompileError> {
        let Here { guard, id } = here;
        match stmt {
            // A row the condition fails before the loop takes no trip; after that `trip` tests it at each trip's end.
            Stmt::While { cond, body, next } => {
                let cond_ir = self.expr_ast(cond, id)?;
                let cond_ir = self.condition(cond_ir, WHILE_CONDITION, id)?;
                self.branches(guard, cond_ir, [true, false], id, |c, _, mask| {
                    let taken = Here {
                        guard: Some(mask),
                        ..here
                    };
                    c.settle_loop(id, |c| c.while_loop(cond, body, next, taken))
                })
            }
            Stmt::If { cond, then, else_ } => self.if_stmt(cond, [then, else_], "an `if` condition", here),
            Stmt::Body(body) => self.region(Region::Body, guard, None, body, id),
            Stmt::For {
                var, iterable, body, ..
            } => {
                let (array_slot, element_ty) = self.resolve_array_iterable(iterable, here)?;

                self.settle_loop(id, |c| c.for_loop(var, (array_slot, &element_ty), body, here))
            }
            Stmt::Try { body, catches, finally } => self.try_catch(body, catches, finally, here),
            _ => unreachable!("only an `if`, a `try`, a loop or a body opens a region"),
        }
    }

    /// Compiles a `for` whose trips do not depend on one another to one pass over every element (`Op::ArrayFold`).
    /// Gives false, with nothing compiled, where the runtime cannot fold a value: the caller then compiles the loop
    /// trip by trip.
    fn array_fold(
        &mut self,
        accs: &[&str],
        (array, element_slot): (SlotId, SlotId),
        leaves: &[(SlotId, Ir)],
        body: &[Stmt],
        here: Here,
    ) -> Result<bool, CompileError> {
        let Here { guard, id } = here;
        let saved = self.snapshot();
        self.folding.push(Folding {
            accs: accs.iter().map(|a| a.to_string()).collect(),
            ..Folding::default()
        });
        let body = self.compile_isolated(|c| {
            for (slot, ir) in leaves {
                c.emit(Op::Eval { ir: ir.clone() }, *slot, ir.ty.clone(), id);
            }
            c.code_block(body, Here { guard: None, ..here })
        });
        let folding = self.folding.pop().expect("pushed above");
        if folding.refused {
            self.restore(saved);
            return Ok(false);
        }
        let body = body?;
        let mut folds = Vec::new();
        let mut first = None;
        for (name, mut fold, ty) in folding.writes {
            fold.out = self.bind(&name, ty.clone(), Origin::Function(id), here);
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
        Ok(true)
    }

    /// Compiles the write `target = value` of a name the one-pass loop accumulates (`array_fold`): the value on each
    /// element, and the elements on which it ran.
    fn fold_write(&mut self, target: &str, value: &Expr, here: Here) -> Result<(), CompileError> {
        let Here { guard, id } = here;
        let (op, e) = fold_shape(target, value).expect("`independent` shaped every accumulator's write");
        let ir = self.expr_ast(e, id)?;
        let seed = self
            .syms
            .lookup(target)
            .expect("`independent` takes only a bound accumulator");
        let seed_ty =
            Some(self.syms.type_of(seed).clone()).filter(|t| !matches!(t, DataType::Variant | DataType::Null));
        // An overwrite keeps the seed's type (rule 5): the value is coerced to it, as the general loop's write is.
        let ir = match (&seed_ty, op) {
            (Some(st), FoldOp::Last) => match assign_ir(ir, st, &Site::Assignment(target.to_string()), None, e.span) {
                Ok(ir) => ir,
                Err(error) => return fail(Some(id), error.message),
            },
            _ => ir,
        };
        // A fold has kernels for numbers and text, and for Bool under `&&` and `||`. Anything else the checker
        // accepts, a date and a span for one, is the general loop's, which dispatches through the arithmetic kernels.
        // An operator given a variant is a compile error, which the general loop reports.
        let variant = *self.syms.type_of(seed) == DataType::Variant;
        if (variant && op != FoldOp::Last) || !fold_has_kernel(op, &seed_ty, &ir.ty) {
            self.folding.last_mut().expect("folding").refused = true;
            return Ok(());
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
            Err(e) => return fail(Some(id), e),
        };
        // A value widens to the seed or the element at any depth, as the general loop's write does.
        let widened = match (op, &result_ty) {
            (FoldOp::Push, DataType::Array(el)) => Some(&**el),
            (FoldOp::Add | FoldOp::Mul, _) => seed_ty.as_ref(),
            _ => None,
        };
        let ir = match widened {
            Some(t) => coerce_ir(ir, t, None, e.span)?,
            None => ir,
        };
        // A write keeps the accumulator's type, as it does in the general loop. A row that runs no trip keeps a variant
        // seed, so the result is one.
        let ty = match (&seed_ty, &result_ty) {
            _ if variant => DataType::Variant,
            (Some(before), after) if before != after => match before.unify(after) {
                Some(t) if t == *before || matches!(after, DataType::Variant) => t,
                _ => return fail(Some(id), type_kept(target, value, &result_ty, before)),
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
        Ok(())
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

    /// Takes the compiler back to a `snapshot`: everything compiled since is gone.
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

    /// Runs `f` and gives the instructions it emits as a list of their own, because a loop's body is run again and
    /// again.
    fn compile_isolated(
        &mut self,
        f: impl FnOnce(&mut Self) -> Result<(), CompileError>,
    ) -> Result<Vec<Instr>, CompileError> {
        self.outer.push(std::mem::take(&mut self.instrs));
        self.loop_firsts.push(self.syms.next_slot());
        let compiled = f(self);
        self.loop_firsts.pop();
        let saved = self.outer.pop().expect("pushed above");
        let instrs = std::mem::replace(&mut self.instrs, saved);
        compiled.map(|()| instrs)
    }

    /// Compiles a loop's body with `f`. Gives its accumulators, which are the places one trip passes to the next, but
    /// not those of `var`, the loop's own variable. A place whose type a trip changes goes into `late`, for
    /// `settle_loop`.
    fn loop_body(
        &mut self,
        var: Option<&str>,
        id: FunctionId,
        f: impl FnOnce(&mut Self) -> Result<(), CompileError>,
    ) -> Result<(Vec<Instr>, Accumulators), CompileError> {
        let start = self.syms.root.clone();
        let mut accumulators = Accumulators::default();
        let body = self.compile_isolated(|c| {
            f(c)?;
            let first = *c.loop_firsts.last().expect("a loop is open");
            let mut then = start.clone();
            c.align(&mut then, "", "", id)?;
            for place in c.places_of(&then, "") {
                if var.is_some_and(|v| tree::head(place.name()) == v) {
                    continue;
                }
                let Some(((_, ty, free), now)) = c.versions_at(&place, &mut then) else {
                    continue;
                };
                let held = start.slot(&place).filter(|s| {
                    *c.syms.type_of(*s) == ty
                        && c.syms.free.contains(s) == free
                        && (!c.syms.is_null(*s) || c.is_null_ir(&now))
                });
                let Some(held) = held else {
                    c.late.push((place, ty, free));
                    continue;
                };
                // Each accumulator fills a slot of its own.
                let taken = |s: &SlotId| *s < first || accumulators.1.iter().any(|(_, now)| now == s);
                if !matches!(now.kind, IrKind::Field(s) if now.ty == ty && !taken(&s)) {
                    c.bind_version(&place, now, &ty, free, id);
                }
                let now = c.syms.slot_of(&place).expect("bound above");
                if free {
                    c.syms.free.insert(now);
                }
                accumulators.0.push(place.to_string());
                accumulators.1.push((Some(held), now));
            }
            Ok(())
        })?;
        Ok((body, accumulators))
    }

    /// The mask, in a slot, of the rows that `outer` selects and on which `inner` is true. A row on which `inner` is
    /// null or no Bool is not in it.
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

    /// Compiles an `if` under `outer`: `block` compiles each arm of `arms`, 0 for `then` and 1 for `else`, for the rows
    /// that take it, and the paths are merged after. A row whose condition is null or no Bool takes the `else`.
    fn branches(
        &mut self,
        outer: Option<SlotId>,
        cond: Ir,
        arms: [bool; 2],
        f: FunctionId,
        mut block: impl FnMut(&mut Self, usize, SlotId) -> Result<(), CompileError>,
    ) -> Result<(), CompileError> {
        let mut cond = flatten(is_true(cond));
        if arms == [true, true] {
            // Run once a row into one slot both branches read, so a row it fails on counts once. Under `outer`, so what
            // it notes on a row outside it is not the row's.
            let slot = self.syms.temp(DataType::Bool, Origin::Temp);
            cond = self.computed(cond, slot, Here { guard: outer, id: f });
        }
        let (start, reached) = (self.syms.root.clone(), self.reached);
        let mut paths = Vec::new();
        if arms != [true, true] {
            paths.push((start.clone(), None));
        }
        self.reached = true;
        for (arm, cond) in [(0, cond.clone()), (1, negate(cond))] {
            if arms[arm] {
                let mask = self.begin(Region::Block, outer, Some(cond), f);
                block(self, arm, mask)?;
                self.end(mask, f)?;
                if self.reached {
                    paths.push((self.syms.root.clone(), Some(mask)));
                }
                self.syms.root = start.clone();
                self.reached = true;
            }
        }
        self.join(paths, f)?;
        self.reached &= reached;
        Ok(())
    }

    /// Compiles `if (cond) { then } else { else_ }`. `what` names the condition in the error where it is not a Bool. A
    /// condition with no branch still runs, because it may raise an exception.
    fn if_stmt(&mut self, cond: &Expr, arms: [&[Stmt]; 2], what: &str, here: Here) -> Result<(), CompileError> {
        let Here { guard, id } = here;
        let cond_ir = self.expr_ast(cond, id)?;
        let cond_ir = self.condition(cond_ir, what, id)?;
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
        })
    }

    /// Compiles the steps of a pipeline or of an `If` step in order, on the rows `guard` selects.
    fn block(&mut self, body: &[Step], guard: Option<SlotId>) -> Result<(), CompileError> {
        for step in body {
            self.answer_probe(match step {
                Step::If { id, .. } => *id,
                Step::Function(f) => f.id,
            });
            match step {
                Step::If { id, cond, then, else_ } => {
                    let at_condition = |e: &mut CompileError| _ = e.field.get_or_insert("condition");
                    let cond_ir = self.placed(at_condition, |c| {
                        let ir = c.expr(cond, *id)?;
                        let ir = c.condition(ir, "an `if` condition", *id)?;
                        c.note_constant(&ir, cond, *id);
                        Ok(ir)
                    })?;
                    let arms = [then, else_];
                    self.branches(guard, cond_ir, [true, !else_.is_empty()], *id, |c, arm, mask| {
                        c.block(arms[arm], Some(mask))
                    })?;
                }
                Step::Function(f) => {
                    if f.disabled {
                        continue;
                    }
                    let at_filter = |e: &mut CompileError| _ = e.field.get_or_insert("filter");
                    let filter = match &f.filter {
                        None => None,
                        Some(src) => self.placed(at_filter, |c| {
                            let ir = c.expr(src, f.id)?;
                            let ir = c.condition(ir, "a filter", f.id)?;
                            // A filter of `true` is the field's own placeholder: every row, as no filter is.
                            if matches!(ir.kind, IrKind::Literal(Value::Bool(true))) {
                                return Ok(None);
                            }
                            c.note_constant(&ir, src, f.id);
                            Ok(Some(c.and_guard(guard, ir, f.id)))
                        })?,
                    };
                    // A filter is an `if` around the step, so a name the step first writes is declared ahead of it
                    // from the record's key, and the rows the filter skips keep the key.
                    let skipped = filter.map(|_| (self.syms.root.clone(), None));
                    let here = Here {
                        guard: filter.or(guard),
                        id: f.id,
                    };
                    let at_text = |e: &mut CompileError| {
                        if let Some(field) = text_field(&f.kind) {
                            e.field.get_or_insert(field);
                        }
                    };
                    self.placed(at_text, |c| {
                        c.function(&f.kind, here, guard)?;
                        // The rows the filter leaves out take none of the step's writes.
                        match skipped {
                            Some(skipped) => c.join(vec![skipped, (c.syms.root.clone(), here.guard)], f.id),
                            None => Ok(()),
                        }
                    })?;
                }
            }
        }
        Ok(())
    }

    /// Compiles one step as the code it means. `here`'s guard is the step's filter and the guard around it. `outer` is
    /// the guard around it alone, for what runs after the step.
    fn function(&mut self, kind: &FunctionKind, here: Here, outer: Option<SlotId>) -> Result<(), CompileError> {
        let Here { id, .. } = here;
        let kind = match lower::names(kind) {
            Ok(kind) => kind,
            Err(message) => return fail(Some(id), message),
        };
        let lowered = match &kind {
            FunctionKind::Comment { .. } => return Ok(()),
            // Each assignment is a one-line code block, and compiles as one.
            FunctionKind::Eval { assignments } => {
                for (index, (target, src)) in assignments.iter().enumerate() {
                    let assignment_index = Some(index as u32);
                    let value = parse(src, Some(id)).map_err(|e| CompileError { assignment_index, ..e })?;
                    let at_assignment = |e: &mut CompileError| {
                        e.assignment_index = assignment_index;
                        // The target is a setting of its own, so an error at its empty span is the target's.
                        if e.span == Some(Span::default()) {
                            (e.field, e.span) = (Some("target"), None);
                        }
                    };
                    self.placed(at_assignment, |c| {
                        let assign = lower::assignment(target, value)
                            .map_err(|message| CompileError::new(Some(id), message).at(Some(Span::default())))?;
                        c.code(&[assign], here)
                    })?;
                }
                return Ok(());
            }
            FunctionKind::Code { body } => {
                let cut = self.probe_cut(id);
                let body = cut.as_deref().unwrap_or(body);
                let (stmts, shape) = parse_block_shaped(body).map_err(|e| {
                    CompileError::new(Some(id), format!("parse error in code block: {}", e.message)).at(Some(e.span))
                })?;
                for ender in shape.unreachable {
                    self.warn(id, format!("nothing after `{ender}` in this block runs"));
                }
                let mut idle = Vec::new();
                idle_statements(&stmts, &mut idle);
                for span in idle {
                    let text = span.slice(body);
                    self.warn_at(id, span, format!("the result of `{text}` is not used"));
                }
                return self.code(&stmts, here);
            }
            FunctionKind::Drop { cond } => {
                let cond = match cond.trim() {
                    "" => None,
                    // Parsed as written, so its spans are places in the author's text.
                    _ => Some(parse(cond, Some(id))?),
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
                self.parser = ParserStep {
                    schemas: self.produces,
                    into: into.clone(),
                    chosen: match kind {
                        ParserKind::Grok(_) => declared.iter().map(|d| d.name.clone()).collect(),
                        _ => Vec::new(),
                    },
                };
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
                        Err(message) => return fail(Some(id), message),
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
            Err(e) => return fail(Some(id), e.message),
        };
        self.code_block(&body, here)?;
        self.code_block(&after, Here { guard: outer, ..here })?;
        self.parser = ParserStep::default();
        Ok(())
    }

    /// Compiles the code `stmts`, with each function it calls written out in place.
    fn code(&mut self, stmts: &[Stmt], here: Here) -> Result<(), CompileError> {
        let Here { id, .. } = here;
        let stmts =
            crate::expr::inline::expand(stmts).map_err(|e| CompileError::new(Some(id), e.message).at(Some(e.span)))?;
        self.code_block(&stmts, here)
    }

    /// What `name` already is, for `lower` to decide which declarations a step needs.
    fn held(&self, name: &str) -> lower::Held {
        match self.syms.node(name) {
            Some(Node::Leaf(slot)) if self.syms.free.contains(slot) => lower::Held::Key,
            Some(node) => lower::Held::Bound(node_type(&self.syms, node)),
            // `$` is the record, which the tree names `""`.
            None if name == tree::ROOT => lower::Held::Bound(node_type(&self.syms, &Node::Object(self.syms.record()))),
            None if self.record_key(name, Span::default()).is_some() => lower::Held::Key,
            None => lower::Held::Free,
        }
    }
}

/// Tells each instruction what the last read of each slot allows: which dead slot it may reuse, whether its literal may
/// stay one value, and what an `Unroll` need not copy. A slot is dead after its last read. An ingest slot and a slot of
/// `tree` are read by the serializer after the last instruction, so they are never dead. `__source.bytes` is the
/// exception: an `Unroll` need not copy it once no step reads it.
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

/// Calls `f` with each slot that `ir` reads, once for each read.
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
    use crate::core::batch::{Batch, SLOT_RAW};
    use crate::core::buffer::BufferPool;
    use crate::core::column::{StrBuilder, VarType};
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

    /// A value that does not fit the schema's type is null, and a null is no entry: the value an earlier parse gave
    /// stays, and a later parse into the object finds no such key.
    #[test]
    fn a_value_that_does_not_fit_the_schema_is_no_entry() {
        use crate::config_file::{SchemaDto, SchemaFieldDto};
        let typed = |field: &str| SchemaFieldDto {
            field: field.into(),
            ty: "i64".into(),
            ..Default::default()
        };
        let schema = crate::schema::read(&SchemaDto {
            id: "s".into(),
            fields: vec![typed("port"), typed("o.p")],
            ..Default::default()
        });
        let schema = std::sync::Arc::new(schema.unwrap());
        let run = |doc: &str, parses: &[(&str, &str)]| {
            let text = |name: &str| DeclaredField {
                name: name.into(),
                ty: DataType::Str,
                time_source: None,
            };
            let parse = |id: usize, input: &str, into: &str, declared| {
                Step::Function(FunctionConfig::new(
                    FunctionId::new(id as u32),
                    FunctionKind::Parser {
                        input: input.into(),
                        into: into.into(),
                        kind: ParserKind::Json { split_dots: false },
                        declared,
                    },
                ))
            };
            let mut p = eval_pipeline(&[]);
            p.body = vec![parse(0, "_raw", tree::ROOT, vec![text("m"), text("m2")])];
            p.body
                .extend((parses.iter().enumerate()).map(|(at, (input, into))| parse(at + 1, input, into, Vec::new())));
            p.step_ids = (0..p.body.len()).map(|at| format!("json-{at}")).collect();
            p.produces = vec![schema.clone()];
            let plan = compile(&p, &SourceMeta::KAFKA).unwrap();
            let (mut pool, mut errors) = (BufferPool::new(), ErrorSink::new());
            let mut batch = Batch::new(&plan.slot_layout, 1, 0);
            let mut raw = StrBuilder::new(&mut pool, VarType::Str, 1);
            raw.push_grow(&mut pool, doc.as_bytes());
            batch.put(SLOT_RAW, raw.finish(), &mut pool);
            let out = crate::plan::output::run_to_json(&plan, &mut batch, &mut Ctx::new(&mut pool, &mut errors));
            batch.reclaim(&mut pool);
            serde_json::from_slice::<serde_json::Value>(&out[0]).unwrap()
        };
        let root = tree::ROOT;
        let got = run(r#"{"port":443,"m":"{\"port\":\"\",\"b\":1}"}"#, &[("m", root)]);
        assert_eq!((&got["port"], &got["b"]), (&443.into(), &1.into()), "{got}");
        for (tail, want) in [
            ("", serde_json::json!({"r": 2})),
            (r#","q":7"#, serde_json::json!({"q": 7, "r": 2})),
        ] {
            let doc = format!(r#"{{"o":{{"p":""{tail}}},"m":"{{\"k\":1}}","m2":"{{\"r\":2}}"}}"#);
            for parses in [&[("m2", "o")][..], &[("m", root), ("m2", "o")]] {
                let got = run(&doc, parses);
                assert_eq!(got["o"], want, "{parses:?} {got}");
            }
        }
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
            Err(error) => {
                assert_eq!(error.function, Some(FunctionId::new(0)), "{body}");
                Some(error.message)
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
            r#"Object.assign($, { __destination: { bloomFilters: ["a"] } });"#,
            r#"if (a == "x") { Object.assign($, { __destination: { bloomFilters: ["a"] } }); }"#,
            r#"__destination.table = "t"; Object.assign($, { __destination: { bloomFilters: ["a"] } });"#,
            r#"__destination.bloomFilters = ["a"]; Object.assign($, json(b));"#,
            r#"__destination.bloomFilters = ["a"]; if (a == "x") { Object.assign($, json(b)); }"#,
            r#"__destination.bloomFilters = ["a"]; try { Object.assign(__destination, { table: "t" }); } catch { }"#,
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
            r#"__destination: { bloomFilters: array<str> } = json(a) as { bloomFilters: array<str> };"#,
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
            let error = compile(&code_pipeline(&body), &SourceMeta::KAFKA).err()?;
            Some(error.message)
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
                r#"__destination.columnDescriptions.a = "one"; Object.assign($, json(_raw));"#,
                "a=one",
            ),
            (
                r#"__destination.columnDescriptions.a = "one"; Object.assign($, { __destination: { columnDescriptions: { source: { ip: "two" } } } });"#,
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
            let error = compile(&code_pipeline(&format!("{record}{refused}")), &SourceMeta::KAFKA)
                .err()
                .unwrap_or_else(|| panic!("{refused} is taken"));
            assert_eq!(error.function, Some(FunctionId::new(0)));
            assert!(
                error.message.contains("takes text written in quotes"),
                "{refused}: {error:?}"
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
            let error = compile(&code_pipeline(&body), &SourceMeta::KAFKA).err()?;
            Some(error.message)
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
        let error = |body: &str| compile(&code_pipeline(body), &meta).expect_err(body).message;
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
        assert!(compiled(Some("_raw != \"\"")).1 > slots);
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
        // A skipped record keeps `when` among the keys no step has bound.
        assert!(
            filtered.iter().any(|n| n == "*") && filtered.iter().any(|n| n == "y"),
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

    /// A read takes the version that reaches it. In a record that cannot hold the name, a read that no write reaches is
    /// refused, wherever it is.
    #[test]
    fn a_read_that_no_write_reaches_is_refused() {
        let error = |body: &str| {
            compile(&code_pipeline(body), &SourceMeta::NONE)
                .expect_err(body)
                .message
        };
        for body in [
            "y = x; x = 1;",
            r#"if (_raw == "a") { y = x; x = 1 }"#,
            r#"if (_raw == "a") { x = 1 } else { y = x }"#,
            r#"if (_raw == "a") { if (_raw == "b") { y = x } x = 1 }"#,
            r#"if (_raw == "a") { y = {a: x}; x = 1 }"#,
            "try { y = x; x = 1 } catch (e) {}",
            "while (x < 3) { x = 1 }",
            "let i = 0; while (i < 2) { y = x; x = 1; i = i + 1 }",
            "for (let i of [1, 2]) { for (let j of [1, 2]) { y = x } x = 1 }",
        ] {
            assert_eq!(error(body), "`x` is not a field", "{body}");
        }
        for body in [
            r#"if (_raw == "a") { x = 1; y = x }"#,
            r#"if (_raw == "a") { if (_raw == "b") { x = 1 } y = x }"#,
            r#"try { x = 1; if (_raw == "a") { y = x } } catch (e) {}"#,
            // A trip reads what the trip before it wrote, and the first reads what the declaration gives.
            "x: i64; let i = 0; while (i < 2) { y = x; x = 1; i = i + 1 }",
            "x: i64; for (let i of [1, 2]) { for (let j of [1, 2]) { y = x } x = 1 }",
            "let i = 0; while (i < 2) { x = 1; i = i + 1 } y = x",
        ] {
            assert_eq!(closed_warnings(body), Vec::<String>::new(), "{body}");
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
        assert_eq!(unbound.message, "`__live` is not a field");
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

        let error = compile(&code_pipeline("t = _raw;"), &meta).unwrap_err();
        assert!(error.message.contains("_raw"), "{error:?}");
    }

    /// A type error partway through an eval step's assignments names the one assignment it happened in, not the
    /// whole step -- the editor puts the message on that row rather than making the reader guess which of several
    /// is wrong.
    #[test]
    fn a_type_error_is_attributed_to_its_own_assignment() {
        let p = eval_pipeline(&[("good", "1 + 1"), ("bad", "\"x\" == 1"), ("also_good", "2 + 2")]);
        let error = compile(&p, &SourceMeta::NONE).unwrap_err();
        assert_eq!(error.assignment_index, Some(1));
    }

    /// Compiling stops at the first error, so a later one that follows from it is not reported.
    #[test]
    fn compiling_stops_at_the_first_error() {
        let steps = eval_pipeline(&[("a", "nosuch(1)"), ("b", "a + 1"), ("c", "other(1)")]);
        for p in [steps, code_pipeline("a = nosuch(1); b = a + 1; c = other(1);")] {
            let error = compile(&p, &SourceMeta::NONE).unwrap_err();
            assert!(error.message.contains("nosuch"), "{error:?}");
        }
    }

    /// A parse error names the setting its text is in and the part of that text at fault, so the editor can
    /// underline it.
    #[test]
    fn a_parse_error_names_its_setting_and_the_text_at_fault() {
        let only = |p: &PipelineConfig| {
            let e = compile(p, &SourceMeta::NONE).unwrap_err();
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
            let error = compile(p, &SourceMeta::NONE).unwrap_err();
            let span = error.span.unwrap_or_else(|| panic!("no span: {}", error.message));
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
            let error = compile(&code_pipeline(body), &SourceMeta::NONE).unwrap_err();
            let span = error.span.unwrap_or_else(|| panic!("no span: {}", error.message));
            body[span.start as usize..span.end as usize].to_string()
        };
        for (body, fault) in [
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
        let error = compile(&eval_pipeline(&[("__inlx", "1 + 2")]), &SourceMeta::NONE).unwrap_err();
        assert_eq!((error.field, error.span), (Some("target"), None), "{}", error.message);
    }

    /// A target with a type is the typed assignment a Code step takes: it changes the type a name keeps.
    #[test]
    fn an_eval_target_takes_a_type() {
        let types = |target, value| {
            let p = eval_pipeline(&[("customer", r#"{number: "5"}"#), (target, value)]);
            compile(&p, &SourceMeta::NONE).map_err(|e| (e.field, e.assignment_index, e.message))
        };
        let (_, _, advice) = types("customer", "customer.number").unwrap_err();
        assert!(advice.ends_with("write `customer := customer.number`"), "{advice}");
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
        let error = compile(&p, &SourceMeta::NONE).unwrap_err();
        assert_eq!(error.assignment_index, Some(1));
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
        let error = compile(&p, &SourceMeta::NONE).unwrap_err();
        assert_eq!(error.assignment_index, None);
    }

    /// A loop that changes a type from trip to trip compiles, however long the types would go on changing.
    #[test]
    fn a_loops_types_settle() {
        for (body, want) in [
            // `i64` and `f64` meet as `f64`, whichever trip writes which.
            (
                "x = 0; for (let i of [1, 2, 3]) { if (i % 2 == 0) { x := 1.5; } else { x := 1; } }",
                Some("f64"),
            ),
            (
                "x = []; for (let i of [1, 2, 3]) { x = push(x, i); }",
                Some("array<i64>"),
            ),
            // Each trip nests the last one's value, so no type but a variant takes them all.
            ("x = []; for (let i of [1, 2, 3]) { x := [x]; }", Some("variant")),
            ("x = 1; for (let i of [1, 2, 3]) { x := [x]; }", Some("variant")),
            ("x = 1; for (let i of [1, 2, 3]) { x := {k: x}; }", Some("variant")),
            ("x = {a: 1}; for (let i of [1, 2, 3]) { x := {k: x}; }", None),
        ] {
            let (done, settled) = std::sync::mpsc::channel();
            std::thread::spawn(move || {
                let plan = compile(&code_pipeline(body), &SourceMeta::KAFKA).unwrap();
                _ = done.send(plan.tree.leaf("x").map(|s| plan.slot_layout[s].spell()));
            });
            let got = settled.recv_timeout(std::time::Duration::from_secs(20));
            println!("{body}: {got:?}");
            assert_eq!(got.expect("the loop compiles").as_deref(), want, "{body}");
        }
    }
}

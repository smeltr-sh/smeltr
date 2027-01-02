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
use crate::expr::inline::{PRELUDE_FUNCTIONS, is_reserved, typed_null};
use crate::expr::ir::{Ir, IrKind, Layer, flatten};
use crate::expr::parse::{declared, parse_block_shaped};
use crate::ops::BinOp;
use crate::plan::config::{
    CompileError, FunctionKind, GrokPatterns, LookupTable, ParserKind, PipelineConfig, PipelineText, Step, TimeSource,
};
use crate::plan::fields::{COLUMN_DESCRIPTIONS, ColumnList, Placement, SourceMeta};
use crate::plan::lower;
use crate::plan::optimize;
use crate::plan::parse_call::Calls;
use crate::plan::resolve::{
    Origin, ResourceBuilder, Scope, SlotOrigin, SymbolTable, assign_ir, coerce_ir, describe_expr, field_ir, is_builtin,
    is_condition, lay_key, null_ir, null_test, object_key, object_parts, reads_slot, refuse_variant, resolve, select,
    value_ir, variant_use, without_key,
};
use crate::plan::tree::{self, Node, Object, Place};
use crate::plan::verify::verify;

/// Parse an expression's source, the error naming the step it belongs to.
pub fn parse(src: &str, fid: Option<FunctionId>) -> Result<Expr, CompileError> {
    parse_from(src, 0, fid)
}

/// [`parse`] of what `src` has from `start` to its end.
fn parse_from(src: &str, start: usize, fid: Option<FunctionId>) -> Result<Expr, CompileError> {
    crate::expr::parse::parse_expr_from(src, start).map_err(|e| {
        CompileError::new(fid, format!("parse error in `{}`: {}", &src[start..], e.message)).at(Some(e.span))
    })
}

/// The places the runtime fills, in slot order: `core::batch`'s prefix, the record's entries, then the source's
/// `__source` fields.
pub(crate) fn ingest_fields(meta: &SourceMeta) -> Vec<(Place, DataType)> {
    let leaf = |(name, ty): (&str, DataType)| (name.into(), ty);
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

/// How an instruction uses a slot it holds.
#[derive(Clone, Copy, PartialEq, Debug)]
pub(crate) enum Use {
    /// Reads it from the batch the instruction runs on.
    Read,
    /// Writes it to the batch the instruction runs on.
    Write,
    /// A loop writes it to a trip's batch, outside the body.
    Fill,
    /// A loop reads it from a trip's batch after the body ran.
    Take,
}

/// Where an instruction holds a slot, and how it uses each. Reading the uses and changing them come from this one
/// list, so neither misses a place the other knows. The instructions of a loop's body hold their own. What `liveness`
/// and `name_tries` fill in is worked out from the finished plan, and is no use of a slot.
macro_rules! slot_uses {
    ($name:ident, $ir:ident $(, $mut:tt)?) => {
        pub(crate) fn $name(&$($mut)? self, f: &mut impl FnMut(Use, &$($mut)? SlotId)) {
            f(Use::Write, &$($mut)? self.out);
            f(Use::Read, &$($mut)? self.guard);
            for (before, after) in &$($mut)? self.exits {
                f(Use::Read, before);
                f(Use::Write, after);
            }
            match &$($mut)? self.op {
                Op::Eval { ir } => $ir(ir, f),
                Op::Call { input, outputs, call } => {
                    f(Use::Read, input);
                    for output in outputs {
                        f(Use::Write, &$($mut)? output.slot);
                    }
                    if let Call::Parse { objects, .. } = call {
                        for object in objects {
                            f(Use::Write, &$($mut)? object.out);
                        }
                    }
                }
                Op::Loop(l) => {
                    if let Some((array, element)) = &$($mut)? l.array {
                        f(Use::Read, array);
                        f(Use::Fill, element);
                    }
                    for held in &$($mut)? l.accumulators {
                        f(Use::Read, &$($mut)? held.seed);
                        f(Use::Fill, &$($mut)? held.start);
                        f(Use::Take, &$($mut)? held.end);
                        f(Use::Write, &$($mut)? held.out);
                    }
                    f(Use::Take, &$($mut)? l.stay);
                    for (_, left) in &$($mut)? l.left {
                        f(Use::Write, left);
                    }
                }
                Op::ArrayFold(l) => {
                    f(Use::Read, &$($mut)? l.array);
                    f(Use::Fill, &$($mut)? l.element_slot);
                    f(Use::Take, &$($mut)? l.stay);
                    for fold in &$($mut)? l.folds {
                        f(Use::Read, &$($mut)? fold.held.seed);
                        f(Use::Fill, &$($mut)? fold.held.start);
                        f(Use::Take, &$($mut)? fold.held.end);
                        f(Use::Write, &$($mut)? fold.held.out);
                        for (wrote, ir) in &$($mut)? fold.merges {
                            f(Use::Fill, wrote);
                            $ir(ir, &mut |_, slot| f(Use::Take, slot));
                        }
                    }
                    for (_, left) in &$($mut)? l.left {
                        f(Use::Write, left);
                    }
                }
                Op::Begin { mask: slot, .. } | Op::End { mask: slot } | Op::Unroll { array: slot, .. } => {
                    f(Use::Read, slot)
                }
                Op::Try(TryStep::Throw { caught, .. }) => f(Use::Read, caught),
                Op::Check { covers } => {
                    for slot in covers {
                        f(Use::Read, slot);
                    }
                }
                Op::Leave { .. } | Op::Try(_) => {}
            }
        }
    };
}

/// A loop's body, and a walk over instructions that goes into each loop's body after the loop. The walk that reads and
/// the walk that changes come from this one definition.
macro_rules! instr_walk {
    ($every:ident, $body:ident, [$($life:tt)*], $($to:tt)+) => {
        impl Instr {
            /// The instructions this runs on its wave, where it is a loop.
            pub(crate) fn $body<$($life)*>(self: $($to)+ Self) -> Option<$($to)+ Vec<Instr>> {
                match self {
                    Instr { op: Op::Loop(Loop { body, .. }) | Op::ArrayFold(ArrayFold { body, .. }), .. } => Some(body),
                    _ => None,
                }
            }
        }

        /// `f` on each of `instrs`, and after a loop on each instruction of its body.
        pub(crate) fn $every<$($life)*>(instrs: $($to)+ [Instr], f: &mut impl FnMut($($to)+ Instr)) {
            for instr in instrs {
                f(instr);
                if let Some(body) = instr.$body() {
                    $every(body, f);
                }
            }
        }
    };
}
instr_walk!(every_instr, body, ['i], &'i);
instr_walk!(every_instr_mut, body_mut, [], &mut);

/// Each slot `ir` reads.
fn ir_slots(ir: &Ir, f: &mut impl FnMut(Use, &SlotId)) {
    walk_slots(ir, &mut |slot| f(Use::Read, &slot));
}

/// Each slot `ir` reads, to change it.
fn ir_slots_mut(ir: &mut Ir, f: &mut impl FnMut(Use, &mut SlotId)) {
    let whole = std::mem::replace(ir, crate::plan::resolve::null_ir(DataType::Null, ir.span));
    *ir = crate::expr::ir::rewrite(whole, &mut |mut part| {
        if let IrKind::Field(slot) = &mut part.kind {
            f(Use::Read, slot);
        }
        part
    });
}

#[derive(Clone, Debug)]
pub struct Instr {
    pub op: Op,
    pub out: SlotId,
    pub out_ty: DataType,
    /// The mask of the rows this instruction is for. Nothing may use what it gives on the other rows, and what it notes
    /// on them is retracted after it (`plan::exec::run_instr`).
    pub(crate) guard: SlotId,
    /// The rows that leave by this instruction, a `Leave` or a `Check`, leave these regions: each one's mask before
    /// and after, the innermost first, where the one after is the one before without the rows. A region further out
    /// loses them in its own mask.
    pub(crate) exits: Vec<(SlotId, SlotId)>,
    /// Filled by liveness: this slot is dead, so reuse its buffers.
    pub reuse: Option<SlotId>,
    /// Filled by liveness: no instruction reads this instruction's output, so a bare literal may stay a constant
    /// column here -- nothing between this slot and the serializer asks for its rows. Every accessor refuses an
    /// unexpanded constant, so this is what keeps one out of a reader that would be refused. It rests on the same
    /// reader set `reuse` rests on; a slot liveness did not see read is already a slot it would hand away.
    pub constant_ok: bool,
    pub function: FunctionId,
    /// Where the user wrote what it carries out.
    pub(crate) span: Span,
}

impl Instr {
    /// An instruction as the compiler emits it, before `liveness` says what its slots allow.
    pub(crate) fn new(op: Op, out: SlotId, out_ty: DataType, guard: SlotId, function: FunctionId, span: Span) -> Instr {
        Instr {
            op,
            out,
            out_ty,
            guard,
            exits: Vec::new(),
            reuse: None,
            constant_ok: false,
            function,
            span,
        }
    }

    slot_uses!(uses, ir_slots);
    slot_uses!(uses_mut, ir_slots_mut, mut);

    /// Every slot this instruction reads from the batch it runs on, its guard included, a slot possibly more than
    /// once. A loop's body runs on the loop's wave, so what it reads counts here, less the slots the loop fills itself.
    pub(super) fn reads(&self, f: &mut impl FnMut(SlotId)) {
        self.uses(&mut |used, &slot| {
            if used == Use::Read {
                f(slot);
            }
        });
        match &self.op {
            Op::Loop(l) => l.wave_reads().into_iter().for_each(f),
            Op::ArrayFold(l) => l.element_reads().into_iter().for_each(f),
            _ => {}
        }
    }

    /// Every slot this instruction writes in the batch it runs on, its own output first and once. What else a loop's
    /// body writes stays in the loop.
    pub(super) fn writes(&self, f: &mut impl FnMut(SlotId)) {
        let mut own = true;
        self.uses(&mut |used, &slot| {
            if used == Use::Write && (own || slot != self.out) {
                f(slot);
            }
            own = false;
        });
    }
}

impl Loop {
    /// What a trip's wave takes from the loop's batch besides the element and the accumulators.
    pub(crate) fn wave_reads(&self) -> Vec<SlotId> {
        let own = |s: SlotId| {
            self.array.is_some_and(|(_, element)| s == element) || self.accumulators.iter().any(|held| s == held.start)
        };
        reads_of(&self.body, own)
    }
}

/// Every slot that `instrs`, a loop's body, read from outside it, once each: not the slots they write, nor those `own`
/// claims.
fn reads_of(instrs: &[Instr], own: impl Fn(SlotId) -> bool) -> Vec<SlotId> {
    let (mut out, mut made) = (Vec::new(), HashSet::new());
    for instr in instrs {
        instr.reads(&mut |s| {
            if !own(s) && !made.contains(&s) && !out.contains(&s) {
                out.push(s)
            }
        });
        instr.writes(&mut |s| _ = made.insert(s));
    }
    out
}

/// One output of an `Op::Call`, with its slot.
#[derive(Clone, Debug)]
pub struct Output {
    /// The text that an exception of this output is about: its key where the step has one, else the input. An output that
    /// does a conversion for code (`optimize::parse_into_types`) has the place of the conversion.
    pub(crate) span: Span,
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
    /// throwaway marker. Its outputs are null on a row its guard masks.
    Call {
        input: SlotId,
        outputs: Vec<Output>,
        call: Call,
    },
    /// `for` over a real array, or a `while`. A row barrier, run as
    /// a wavefront (design doc, Compiler).
    Loop(Loop),
    /// A `for` whose trips do not depend on one another, vectorized (`optimize::fold_loops`).
    ArrayFold(ArrayFold),
    /// Replace the batch's live rows with one row per element of `array`. `clear` names the slots released instead of
    /// duplicated: `array`, the parent fields the unroll does not keep, and any slot nothing reads after it.
    Unroll {
        array: SlotId,
        clear: Vec<SlotId>,
    },
    /// Opens a region on the rows `mask` selects, and writes its mask: the guard of the instructions in the region,
    /// whose bits clear as rows leave it.
    Begin {
        region: Region,
        mask: SlotId,
    },
    /// Closes the innermost region, `mask` its mask's slot.
    End {
        mask: SlotId,
    },
    /// The rows leave every region out to the nearest `to` (`Instr::exits`).
    Leave {
        to: Region,
    },
    /// The rows that raised an exception since the `Check` before this one leave out to the `try` that takes it
    /// (`Instr::exits`).
    /// `covers` is what the instructions since the `Check` before this one wrote: any of them may have raised it, so
    /// each comes before this.
    Check {
        covers: Vec<SlotId>,
    },
    /// One step of a `try`, before its region ends.
    Try(TryStep),
}

/// A name that the body of a loop passes from trip to trip, by the slot of each value it has there.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Accumulator {
    /// Before the loop, in the loop's batch.
    pub(crate) seed: SlotId,
    /// As a trip begins, in the trip's batch: the seed, then what the trip before ended with.
    pub(crate) start: SlotId,
    /// As a trip ends, in the trip's batch.
    pub(crate) end: SlotId,
    /// After the loop, in the loop's batch: what the row's last trip ended with, the seed where it took none.
    pub(crate) out: SlotId,
}

/// A loop's accumulators and, in the same order, the name of each.
type Accumulators = (Vec<Place>, Vec<Accumulator>);

#[derive(Clone, Debug)]
pub struct Loop {
    /// The array a `for` walks and its element's slot. A `while` has none: its body leaves at its condition.
    pub(crate) array: Option<(SlotId, SlotId)>,
    pub(crate) accumulators: Vec<Accumulator>,
    pub body: Vec<Instr>,
    /// The mask of the loop's region, in the wave: a row whose bit a trip cleared is done.
    pub(crate) stay: SlotId,
    /// How long a loop with no array may run. One with an array ends with it.
    pub(crate) budget: Option<std::time::Duration>,
    /// Each kind of region around the loop that a row leaves to from inside it, and the slot that says which rows
    /// did. A `Leave` after the loop takes them there.
    pub(crate) left: Vec<(Region, SlotId)>,
}

/// A `for` whose trips do not depend on one another: `body` runs once over every element of every row,
/// in one batch of them, then each of `folds` folds its row's elements.
#[derive(Clone, Debug)]
pub struct ArrayFold {
    pub(crate) array: SlotId,
    pub(crate) element_slot: SlotId,
    pub(crate) body: Vec<Instr>,
    /// The mask of the loop's region over the elements: a row takes no element after the first it is clear on.
    pub(crate) stay: SlotId,
    pub(crate) folds: Vec<Fold>,
    /// As `Loop::left`.
    pub(crate) left: Vec<(Region, SlotId)>,
}

impl ArrayFold {
    /// What the elements' batch takes from the loop's besides the element and the accumulators.
    pub(crate) fn element_reads(&self) -> Vec<SlotId> {
        let own = |s: SlotId| s == self.element_slot || self.folds.iter().any(|fold| s == fold.held.start);
        reads_of(&self.body, own)
    }
}

/// One accumulator that `Op::ArrayFold` writes. Every element starts from a value that adds nothing under `op`, so it
/// ends with only what its own trip adds. `op` folds those values onto the seed, in element order.
#[derive(Clone, Debug)]
pub(crate) struct Fold {
    pub(crate) op: FoldOp,
    pub(crate) held: Accumulator,
    /// For `Last`, how to find the elements that wrote a value. Each entry repeats one of the trip's merges of the
    /// accumulator, taking for each side whether it was written in place of its value, and names the slot for the
    /// result. The last entry is the answer. With no entry, every element wrote one.
    pub(crate) merges: Vec<(SlotId, Ir)>,
}

/// The steps a `try` with a `catch` runs after its body, inside its region.
#[derive(Clone, Debug)]
pub enum TryStep {
    /// Writes each row's first exception since the `try` began of one of `kinds`, by position in `ExceptionKind::KINDS`,
    /// by its name: null on a row the `catch` does not take. Both this and `Caught` pass over the rows their guard no
    /// longer selects: they left before the `catch` (an earlier `catch`'s `continue`), and keep their exceptions.
    Kind { kinds: Vec<usize> },
    /// Clears the exceptions since the `try` began on every marked row, keeping them for a `Throw` where `keep`, and
    /// writes the text of each row's exceptions of `kinds`. `names` names the fields a text cites; filled once the plan
    /// is complete.
    Caught {
        names: std::sync::Arc<HashMap<SlotId, String>>,
        kinds: Vec<usize>,
        keep: bool,
    },
    /// The rows take back the exceptions the `Caught` writing `caught` cleared, but those of `handled`. After its
    /// `try`'s end.
    Throw { caught: SlotId, handled: Vec<usize> },
}

/// The operators `Op::ArrayFold` accepts. `Add` also joins text. `Push` appends what each element pushed, in order.
/// `Last` overwrites: the row takes the value of the last element that wrote one.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum FoldOp {
    Add,
    Mul,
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
    /// Each step that ran, in order, with the path that reached it and the name tree it left.
    pub(crate) steps: Vec<(FunctionId, Path, Object)>,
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
    /// What compiles but looks like a mistake, each naming its step. The preview returns them with its records.
    pub warnings: Vec<CompileError>,
    /// What the user typed in the steps, which every span in the plan is a place in.
    pub(crate) text: PipelineText,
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
    pub(super) ingest_slots: usize,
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

    /// Gives `f` each slot the plan holds, an instruction's by how it uses it and a name's as a read, and holds what
    /// `f` gives back in its place.
    pub(crate) fn rename(&mut self, f: &mut impl FnMut(Use, SlotId) -> SlotId) {
        every_instr_mut(&mut self.instrs, &mut |instr| {
            instr.uses_mut(&mut |used, slot| *slot = f(used, *slot))
        });
        let mut trees = vec![&mut self.tree];
        for (_, before, after) in &mut self.steps {
            if let Some(rows) = &mut before.rows {
                *rows = f(Use::Read, *rows);
            }
            trees.extend([&mut before.tree, after]);
        }
        for tree in trees {
            for (place, slot) in tree.leaves() {
                tree.put(place, f(Use::Read, slot));
            }
        }
        let named = (self.placement_slots.iter_mut())
            .chain(&mut self.column_list_slots)
            .chain([&mut self.id_out_slot, &mut self.table_description_slot]);
        named.flatten().for_each(|slot| *slot = f(Use::Read, *slot));
    }

    /// Every slot that is used outside the instructions: what the record has at the end, and what each step leaves under
    /// a name, which a preview shows as that step's change.
    pub(crate) fn held(&self) -> HashSet<SlotId> {
        let steps = (self.steps.iter())
            .flat_map(|(_, before, after)| before.tree.slots().into_iter().chain(after.slots()).chain(before.rows));
        self.tree.slots().into_iter().chain(steps).collect()
    }

    /// The slot that says which record each row came from, by its index in the batch the run began with. It is written
    /// before the first step, so an `Unroll` carries it to every row it makes.
    pub(crate) fn origin_slot(&self) -> SlotId {
        SlotId::at(self.slot_layout.len() + 1)
    }

    /// The name an exception cites for each slot, as the author wrote it: the place it was bound at, or for a value
    /// computed whole before its pieces are bound, the name it was computed for. An object's unclaimed fields are named
    /// for the object.
    pub fn slot_names(&self) -> HashMap<SlotId, String> {
        (self.provenance.iter())
            .filter_map(|o| {
                // A local the inliner renamed is named as the user wrote it. An inlined function's temporaries carry no
                // name a user wrote.
                let name = crate::expr::inline::user_names(o.place.as_ref()?.name()).into_owned();
                (!is_reserved(&name)).then_some((o.slot, name))
            })
            .collect()
    }

    /// The tag field's column: what a route's `when` reads and the serializer writes, under the route's tag field,
    /// beside the pipeline's own fields.
    pub(crate) fn tag_slot(&self) -> SlotId {
        self.slot_layout.next_id()
    }
}

/// Some of a batch's rows, as the compiler names them.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Rows {
    /// The rows in a region, whose mask this was when it began: fewer once a row leaves it.
    In(SlotId),
    /// The rows of one mask.
    Of(SlotId),
}

/// The rows still in the pipeline.
const LIVE: Rows = Rows::In(SLOT_LIVE);

/// Where the compiler is emitting: the rows what it emits runs on, as `Instr::guard`, and the function it belongs to,
/// as `Instr::function`. A function that opens a region of its own takes the guard around it apart, as `outer`.
#[derive(Clone, Copy)]
pub(crate) struct Here {
    pub(crate) guard: Rows,
    pub(crate) id: FunctionId,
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
    res: ResourceBuilder<'p>,
    instrs: Vec<Instr>,
    /// `Plan::steps`, so far.
    steps: Vec<(FunctionId, Path, Object)>,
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
    /// The paths to the end of each region being compiled, in the order a row takes them, with the region's place in
    /// `regions`.
    exits: Vec<(usize, Path)>,
    /// What a loop being compiled must have before it for each trip to start as the last one ended: each place, its
    /// type, and whether that is free (`SymbolTable::free`).
    late: Vec<(Place, DataType, bool)>,
    /// The regions open where the compiler is, innermost last: what a `drop()`, a `break`, a `continue` or a `return`
    /// can leave.
    regions: Vec<Region>,
    /// The mask of each of `regions` as it is now.
    masks: Vec<SlotId>,
    /// Each mask a `Leave` took rows from, to the mask it wrote.
    remasked: HashMap<SlotId, SlotId>,
    /// What the instructions of the list being compiled wrote in a `try` since its last `check`.
    unchecked: Vec<SlotId>,
    /// The kinds of region outside the loop being compiled that a `Leave` in its body is to.
    outward: Vec<Region>,
    /// What `type_at` asks: the type of an expression where a step begins.
    probe: Option<std::rc::Rc<Probe>>,
    /// What the Parser step being compiled gives its parse. Empty where code calls one.
    parser: ParserStep<'p>,
    /// What the user typed in the steps compiled so far.
    text: PipelineText,
    /// The place of the statement being compiled, or of its step.
    at: Span,
    /// Each name a write of a `ColumnList` lists, with the step that writes it.
    listed_columns: BTreeSet<(FunctionId, ColumnList, String)>,
    /// Each name in `__destination.columnDescriptions` given text so far, with the step that gave it last and the text.
    column_descriptions: BTreeMap<String, (FunctionId, String)>,
}

/// What a Parser step gives its parse beside the call. `into` is where the step writes, by which the schemas name a key.
#[derive(Clone, Default)]
pub(crate) struct ParserStep<'p> {
    /// The schemas the pipeline produces, which type the keys the step does not.
    pub(crate) schemas: &'p [std::sync::Arc<crate::schema::Schema>],
    pub(crate) into: String,
    /// The fields a grok step has a chosen type for; its parse warns of any that no pattern captures.
    pub(crate) chosen: Vec<String>,
}

/// A way that rows reach a place where paths meet. `tree` is the name tree they bring, and `rows` the rows, all of them
/// where it is `None`. Only what is at or under `name` differs from the path before it.
#[derive(Clone, Debug)]
pub(crate) struct Path {
    pub(crate) tree: Object,
    pub(crate) rows: Option<SlotId>,
    name: String,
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
    let _ = c.block(&p.body, LIVE);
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
            listed_columns: BTreeSet::new(),
            column_descriptions: BTreeMap::new(),
            regions: vec![Region::Pipeline],
            masks: vec![SLOT_LIVE],
            remasked: HashMap::new(),
            unchecked: Vec::new(),
            outward: Vec::new(),
            syms: SymbolTable::new(ingest),
            res: ResourceBuilder::default(),
            instrs: Vec::new(),
            steps: Vec::new(),
            outer: Vec::new(),
            loop_firsts: Vec::new(),
            catch_scopes: Vec::new(),
            reached: true,
            late: Vec::new(),
            exits: Vec::new(),
            probe,
            parser: ParserStep::default(),
            text: PipelineText::default(),
            at: Span::default(),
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
        let written = self.text.setting(e.span).map(|(_, within)| within.start);
        // The statement reads what the dot follows, with the step's locals renamed as the step's own code is.
        if let Some(probe) = probe.filter(|p| p.cut.as_ref().is_some_and(|c| Some(c.at) == written))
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
        let here = Here {
            guard: LIVE,
            id: probe.step,
        };
        let mut res = ResourceBuilder {
            calls: Some(self.calls(here)),
            ..ResourceBuilder::default()
        };
        let ty = resolve(expr, &mut syms, &mut res).ok().map(|ir| ir.ty);
        *probe.found.borrow_mut() = ty;
    }
}

/// Compile one pipeline against the fields `meta` declares, or give the first error in it.
pub fn compile(p: &PipelineConfig, meta: &SourceMeta) -> Result<Plan, CompileError> {
    compile_steps(p, meta, false, optimize::optimize)
}

/// [`compile`] without the optimizer: a slower plan that gives the same records, except for the exceptions of values
/// that the code does not use. A test compares the two.
pub fn compile_simple(p: &PipelineConfig, meta: &SourceMeta) -> Result<Plan, CompileError> {
    compile_steps(p, meta, false, |_| {})
}

/// Compiles `p` into the plan a worker runs, or gives the first error in it. `stops_early` says that the pipeline has
/// more steps than `p`: a later step may still make a field that a `ColumnList` names, so the final record is not
/// checked for it. `passes` then makes the plan cost less.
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
    passes: fn(&mut Plan),
) -> Result<Plan, CompileError> {
    let ingest = ingest_fields(meta);
    let mut c = Compiler::new(p, &ingest, None);

    if let Err(error) = c.block(&p.body, LIVE) {
        let error = error.located(&c.text);
        tracing::trace!(name: "compile_failed", target: "pipelines", %error, "a pipeline did not compile");
        return Err(error);
    }

    let tree = c.syms.root().clone();
    let leaves = tree.leaves();
    let compiled_patterns = compile_patterns(&c.res.patterns)?;

    let mut read = HashSet::new();
    every_read(&c.instrs, &mut |slot| _ = read.insert(slot));
    // A copy shares the source's slot, so a field the serializer writes can be one of these under another name.
    let reads_meta = meta
        .source_fields()
        .iter()
        .enumerate()
        .map(|(i, (own, _))| {
            let slot = meta.source_slot(i);
            read.contains(&slot) || leaves.iter().any(|(place, s)| *s == slot && *place != own.into())
        })
        .collect();
    let mut plan = Plan {
        id: p.id,
        name: p.name.clone(),
        step_ids: p.step_ids.clone(),
        steps: c.steps,
        id_label: p.id.to_string(),
        placement_slots: Placement::ALL.map(|p| c.syms.lookup(p.field())),
        id_out_slot: c.syms.lookup(crate::plan::fields::DOC_ID),
        table_description_slot: c.syms.lookup(crate::plan::fields::TABLE_DESCRIPTION),
        column_list_slots: ColumnList::ALL.map(|list| c.syms.lookup(list.field())),
        slot_layout: c.syms.layout,
        instrs: c.instrs,
        provenance: c.syms.origins,
        warnings: c.syms.warnings,
        text: c.text,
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
        check_final_record(&mut plan)?;
    }
    let unread = unread_writes(&plan, &read, &c.syms.local_slots, &c.syms.nulls, &c.syms.deleted);
    plan.warnings.extend(unread);
    plan.warnings = (plan.warnings.into_iter().map(|w| w.located(&plan.text))).collect();
    // A function's code is compiled at each call, which repeats a warning about it.
    let mut seen = HashSet::new();
    plan.warnings.retain(|w| seen.insert(w.clone()));
    verify(&plan, "compiling");
    // The passes change what a plan costs, never the record's fields or their types.
    let before = crate::plan::dictionary::record_type(&plan, crate::plan::config::DEFAULT_TAG_FIELD);
    passes(&mut plan);
    if crate::plan::dictionary::record_type(&plan, crate::plan::config::DEFAULT_TAG_FIELD) != before {
        let why = "This is a bug in Smeltr, not a mistake in your pipeline. Please report it: an internal optimization \
                   changed the pipeline's record fields or types.";
        return fail(None, why);
    }
    let mut instrs = std::mem::take(&mut plan.instrs);
    let mut names = None;
    name_tries(&mut instrs, &mut || {
        names
            .get_or_insert_with(|| std::sync::Arc::new(plan.slot_names()))
            .clone()
    });
    plan.instrs = instrs;
    // Top-level instructions only; a nested loop has no top-level index.
    plan.barriers = (plan.instrs.iter().enumerate())
        .filter(|(_, i)| matches!(i.op, Op::Loop(_)))
        .map(|(idx, _)| idx)
        .collect();
    liveness(&mut plan);
    verify(&plan, "liveness");
    Ok(plan)
}

/// Checks what the pipeline's code says of its final record: a `ColumnList` that names what cannot be such a column is a
/// compile error, and a description of a field the record lacks is a warning.
fn check_final_record(plan: &mut Plan) -> Result<(), CompileError> {
    for (step, list, name) in &plan.listed_columns {
        if let Some(why) = column_misfit(plan, *list, name) {
            return fail(Some(*step), format!("`{}` {why}", list.field()));
        }
    }
    let record = crate::plan::dictionary::record_type(plan, crate::plan::config::DEFAULT_TAG_FIELD);
    for (path, (step, _)) in &plan.column_descriptions {
        if !crate::plan::dictionary::has_field(&record, path) {
            let why =
                format!("`{COLUMN_DESCRIPTIONS}` describes `{path}`, which is not a field of the pipeline's record");
            plan.warnings.push(CompileError::new(Some(*step), why));
        }
    }
    Ok(())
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
/// engine's own slots are never named. Null written where nothing was, as a declaration writes it, loses no value.
fn unread_writes(
    plan: &Plan,
    read: &HashSet<SlotId>,
    locals: &HashSet<SlotId>,
    nulls: &HashSet<SlotId>,
    deleted: &[(String, usize)],
) -> Vec<CompileError> {
    let held: HashSet<SlotId> = plan.tree.slots().into_iter().collect();
    let spelled = |place: &Place| {
        let name = crate::expr::inline::user_names(place.name());
        matches!(place, Place::Leaf(_)) && !name.starts_with('#') && !tree::is_internal(&name)
    };
    let mut written = Vec::new();
    every_eval(&plan.instrs, &mut |ir, slot| {
        // The compiler gives what the author did not write, such as a key that a spread may bring, no place in the code.
        if ir.span != Span::default() {
            written.push(slot);
        }
    });
    let mut out: Vec<CompileError> = Vec::new();
    for slot in written {
        let o = &plan.provenance[slot];
        let Origin::Function(f) = o.origin else { continue };
        let Some(place) = o.place.as_ref().filter(|place| spelled(place)) else {
            continue;
        };
        if read.contains(&slot) || held.contains(&slot) || nulls.contains(&slot) {
            continue;
        }
        let later = |other: &SlotOrigin| other.slot > slot && other.place.as_ref() == Some(place);
        // A field `$ = {…}` or `unroll` cleared is neither written again nor deleted: nothing is said of it.
        let message = if plan.provenance.iter().any(later) {
            format!("`{place}` is written again before anything reads it")
        } else if deleted
            .iter()
            .any(|(name, at)| *at > slot.index() && tree::at_or_under(place.name(), name))
        {
            format!("`{place}` is deleted before anything reads it")
        } else if locals.contains(&slot) {
            format!("the local `{place}` is never read")
        } else {
            continue;
        };
        out.push(CompileError::new(Some(f), message));
    }
    out
}

/// Every slot `instrs` read, those inside a loop's body and those a loop reads back between its trips included.
pub(super) fn every_read(instrs: &[Instr], f: &mut impl FnMut(SlotId)) {
    every_instr(instrs, &mut |instr| {
        instr.reads(f);
        instr.uses(&mut |used, &slot| {
            if used == Use::Take {
                f(slot);
            }
        });
    });
}

/// Each expression in `instrs`, with the slot it writes, inside loops too.
pub(super) fn every_eval(instrs: &[Instr], f: &mut impl FnMut(&Ir, SlotId)) {
    every_instr(instrs, &mut |instr| {
        if let Op::Eval { ir } = &instr.op {
            f(ir, instr.out);
        }
    });
}

/// The table of each lookup in `instrs`, inside loops too.
pub(crate) fn every_lookup<'i>(instrs: &'i [Instr], f: &mut impl FnMut(&'i crate::lookup::Table)) {
    every_instr(instrs, &mut |instr| {
        if let Op::Call {
            call: Call::Lookup(lookup),
            ..
        } = &instr.op
        {
            f(&lookup.table);
        }
    });
}

/// How a field of type `ty` reads time text where its author gives no format: a `datetime` takes any format the
/// automatic reading knows. `None` for any other type.
pub(crate) fn auto_time(ty: &DataType) -> Option<TimeSource> {
    (*ty == DataType::DateTime).then_some(TimeSource::Auto)
}

/// Gives each of `fields` (name, type, time source) the format that `formats`, the call's `formats` argument, has for
/// it. `Err` says which format names no `datetime` field, or is not shaped as its field is.
pub(crate) fn read_formats<'f>(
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
    every_instr_mut(instrs, &mut |instr| {
        if let Op::Try(TryStep::Caught { names: n, .. }) = &mut instr.op {
            *n = names();
        }
    });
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

/// The site where `target = value` writes `name`.
fn assignment(name: &str, target: &str) -> Site {
    let spelled = |name: &str| if name.is_empty() { tree::ROOT } else { name }.to_string();
    Site::Assignment {
        name: spelled(name),
        target: spelled(target),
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
pub(crate) fn guard_ir(outer: SlotId, inner: Ir) -> Ir {
    let span = inner.span;
    let ir = Ir::new(
        DataType::Bool,
        span,
        IrKind::Binary {
            op: BinOp::And,
            lhs: Box::new(Ir::new(DataType::Bool, span, IrKind::Field(outer))),
            rhs: Box::new(inner),
        },
    );
    flatten(is_true(ir))
}

/// `!ir`, for a condition's other branch.
pub(crate) fn negate(ir: Ir) -> Ir {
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

    /// Whether a loop body is being compiled.
    fn in_loop(&self) -> bool {
        !self.outer.is_empty()
    }

    /// Makes each object that `place` is in, so that `place` can be written. What a name has already is kept, as the
    /// object's keys. A name whose value is no object raises an exception.
    fn open_path(&mut self, place: &Place, here: Here) {
        for at in place.objects() {
            if self.syms.object(at).is_some() || self.syms.is_local_itself(at) && self.syms.node(at).is_none() {
                continue;
            }
            let (value, _) = self.version(&at.into());
            if value.ty == DataType::Null {
                self.open_new(at);
                continue;
            }
            let open = DataType::Struct(Default::default(), true);
            let object = coerce_ir(value, &open, Span::default()).expect("a variant converts to an object");
            // The exception names what is converted.
            let slot = self.syms.alloc(at, open, Origin::Temp);
            let object = self.computed(object, slot, here);
            let ir = Ir::new(DataType::Variant, Span::default(), IrKind::Unclaimed(Box::new(object)));
            let place = Place::Unclaimed(at.into());
            let slot = (self.syms).bind_place(&place, DataType::Variant, Origin::Function(here.id));
            self.emit_under(here.guard, Op::Eval { ir }, slot, DataType::Variant, here.id);
        }
    }

    /// Makes `name` an object with nothing bound under it, which a write can add keys to.
    fn open_new(&mut self, name: &str) {
        self.syms.root.make_object(name);
    }

    /// Readies what `body` assigns before a loop runs `body`: an object that a trip writes by a key only the row knows
    /// is open from the first trip. `var` is the loop's own variable, which is left as it is.
    fn ready_loop(&mut self, body: &[Stmt], var: Option<&str>, id: FunctionId) -> Result<(), CompileError> {
        let mut names = Vec::new();
        assigned(body, &mut names);
        for (name, keyed) in names {
            if var.is_some_and(|v| tree::head(&name) == v) {
                continue;
            }
            let unclaimed = self.syms.object(&name).map(|o| o.unclaimed);
            if keyed && unclaimed.is_some_and(|slot| slot.is_none()) {
                self.start_as(&Place::Unclaimed(name), &DataType::Variant, false, id)?;
            }
        }
        Ok(())
    }

    /// Merges `paths`, the ways rows reach this point: each name then has, on each row, the version from the path that
    /// row took. A row takes the last path whose rows contain it, and the first path where none does. The rows that
    /// `here`'s guard selects are all that go on from here. Each name is merged once, however many paths there are.
    fn join(&mut self, paths: impl IntoIterator<Item = Path>, here: Here) -> Result<(), CompileError> {
        let mut paths = paths.into_iter();
        let first = paths.next();
        self.reached = first.is_some();
        first.into_iter().for_each(|path| self.go_on_with(path.tree));
        let mut paths: Vec<Path> = paths.collect();
        // The first round gives the name tree the shape that every path meets at, and the second gives it to each path.
        for _ in 0..2 {
            for path in &mut paths {
                self.align(&mut path.tree, "", &path.name, here.id)?;
            }
        }
        let places: BTreeSet<Place> = paths.iter().flat_map(|path| self.places_of(path)).collect();
        let mut named: HashMap<String, Vec<usize>> = HashMap::new();
        for (at, path) in paths.iter().enumerate() {
            named.entry(path.name.clone()).or_default().push(at);
        }
        for place in &places {
            let names = std::iter::successors(Some(place.name()), |&name| {
                (!name.is_empty()).then(|| tree::parent(name).0)
            });
            let mut by: Vec<usize> = names.filter_map(|name| named.get(name)).flatten().copied().collect();
            // A row takes the last path that contains it.
            by.sort_unstable_by(|a, b| b.cmp(a));
            let Some((versions, ty, free)) = self.versions_at(place, &mut paths, &by) else {
                continue;
            };
            let null = versions.iter().all(|ir| self.syms.is_always_null(ir));
            let mut versions = versions.into_iter();
            let ours = versions.next().expect("the name tree's own");
            let rows = by.iter().map(|&at| {
                let rows = paths[at]
                    .rows
                    .expect("only the first path takes the rows that no other does");
                Ir::new(DataType::Bool, Span::default(), IrKind::Field(rows))
            });
            let ir = flatten(select(rows.zip(versions).collect(), ours));
            let slot = self.bind_version(place, ir, &ty, free, here);
            if null {
                self.syms.note_null(slot);
            }
        }
        Ok(())
    }

    /// Makes `tree`, which a path left, the name tree, without the locals whose block has ended.
    fn go_on_with(&mut self, tree: Object) {
        self.syms.root = tree;
        let names: Vec<String> = self.syms.root.fields.keys().cloned().collect();
        for name in names {
            if self.is_closed_local(&name) {
                self.syms.unbind(&name);
            }
        }
    }

    /// The versions to merge at `place`, the name tree's and then that of each of `paths` that `by` lists, with the type
    /// they merge to and whether that type is free (`SymbolTable::free`). `None` where they do not differ.
    fn versions_at(&mut self, place: &Place, paths: &mut [Path], by: &[usize]) -> Option<(Vec<Ir>, DataType, bool)> {
        let is_object = |o: &Object| matches!(place, Place::Leaf(name) if o.object(name).is_some());
        let bound = |o: &Object| (o.leaf(place), is_object(o));
        if by.iter().all(|&at| bound(&paths[at].tree) == bound(&self.syms.root)) {
            return None;
        }
        let (ours, mut free) = self.version(place);
        let mut versions = vec![ours];
        for &at in by {
            std::mem::swap(&mut self.syms.root, &mut paths[at].tree);
            let (theirs, theirs_free) = self.version(place);
            std::mem::swap(&mut self.syms.root, &mut paths[at].tree);
            versions.push(theirs);
            free |= theirs_free;
        }
        let ty = (versions.iter()).fold(DataType::Null, |ty, version| ty.unify(&version.ty));
        let mixed = ty == DataType::Variant && versions.iter().any(|version| version.ty != ty);
        // Unclaimed fields are always a variant, which nothing converts.
        let free = matches!(place, Place::Leaf(_)) && (free || mixed);
        Some((versions, ty, free))
    }

    /// What `place` has now, and whether its type is free. A name nothing binds may be a key of what is above it, whose
    /// type is free. A place that nothing has is null.
    fn version(&self, place: &Place) -> (Ir, bool) {
        let span = Span::default();
        let slot = self.syms.slot_of(place);
        let value = match place {
            Place::Leaf(name) if self.syms.object(name).is_none() => value_ir(name, span, &self.syms).ok().flatten(),
            _ => slot.map(|slot| field_ir(slot, span, &self.syms)),
        };
        let free = value.is_some() && slot.is_none_or(|slot| self.syms.free.contains(&slot));
        (value.unwrap_or_else(|| null_ir(DataType::Null, span)), free)
    }

    /// Binds `place` to `ir`, converted to `ty`, on the rows that `here`'s guard selects. `free` says that the next write
    /// may give it another type. Gives its slot.
    fn bind_version(&mut self, place: &Place, ir: Ir, ty: &DataType, free: bool, here: Here) -> SlotId {
        let ir = flatten(coerce_ir(ir, ty, Span::default()).expect("a type takes what meets it"));
        let slot = self.bind(place, ir, Origin::Temp, here);
        if free {
            self.syms.free.insert(slot);
        }
        slot
    }

    /// The places that merging `path` into the name tree may change. The locals whose block has
    /// ended are left out.
    fn places_of(&self, path: &Path) -> BTreeSet<Place> {
        let Path { tree, name, .. } = path;
        let mut places = BTreeSet::from([Place::Unclaimed(String::new())]);
        for key in self.syms.root.unlike(tree, name) {
            let top = tree::child("", &key);
            for node in [self.syms.root.fields.get(&key), tree.fields.get(&key)] {
                match node {
                    Some(Node::Object(o)) => places.extend(o.leaves().into_iter().map(|(p, _)| p.under(&top))),
                    Some(Node::Leaf(_)) => _ = places.insert(top.as_str().into()),
                    None => {}
                }
            }
        }
        places.retain(|p| tree::at_or_under(p.name(), name) && !self.is_closed_local(p.name()));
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
        let toward = if tree::at_or_under(at, name) {
            ""
        } else {
            tree::key_under(at, name)
        };
        for key in ours.unlike(theirs, toward) {
            let child = tree::child(at, &key);
            if self.is_closed_local(&child) {
                continue;
            }
            let ours = self.value_type(&child) != DataType::Null;
            std::mem::swap(&mut self.syms.root, tree);
            let theirs = self.value_type(&child) != DataType::Null;
            std::mem::swap(&mut self.syms.root, tree);
            for (this, other) in [(ours, theirs), (theirs, ours)] {
                if matches!(self.syms.node(&child), Some(Node::Object(_))) {
                    if other {
                        self.flatten_object(&child, id)?;
                    }
                } else if matches!(tree.get(&child), Some(Node::Object(_))) && !this {
                    self.open_new(&child);
                }
                std::mem::swap(&mut self.syms.root, tree);
            }
            if tree.object(&child).is_some() && self.syms.object(&child).is_some() {
                self.align(tree, &child, name, id)?;
            }
        }
        Ok(())
    }

    /// The type of the value `name` has that is not an object: one a step bound, or a key of what is above it. Null where
    /// it has none.
    fn value_type(&self, name: &str) -> DataType {
        self.version(&name.into()).0.ty
    }

    /// Makes the object `name` one value, a variant, so that it can be merged with a value that is no object.
    fn flatten_object(&mut self, name: &str, id: FunctionId) -> Result<(), CompileError> {
        let whole = resolve(
            &Expr::new(Span::default(), ExprKind::Field(name.to_string())),
            &mut self.syms,
            &mut self.res,
        );
        self.bind_version(
            &name.into(),
            flatten(whole?),
            &DataType::Variant,
            true,
            Here { guard: LIVE, id },
        );
        Ok(())
    }
}

/// The names `body`'s statements assign, nested blocks included, each with whether the write names a computed key.
fn assigned(body: &[Stmt], out: &mut Vec<(String, bool)>) {
    Stmt::find_map::<()>(body, &|s| !matches!(s, Stmt::Function { .. }), &mut |s| {
        match s {
            Stmt::Assign { target: name, .. } | Stmt::Declare { name, .. } => out.push((name.clone(), false)),
            Stmt::IndexAssign { target: name, .. } => out.push((name.clone(), true)),
            _ => {}
        }
        None
    });
}

impl<'p> Compiler<'p> {
    /// What the calls in an expression compiled at `here` read of the pipeline.
    fn calls(&self, here: Here) -> Calls<'p> {
        Calls {
            tables: self.tables,
            grok_patterns: self.grok_patterns,
            step: self.parser.clone(),
            here,
            rows: self.now(here.guard),
            instrs: Vec::new(),
        }
    }

    /// Resolves a value with `f`, which `resolve` or a part of it is, and adds the instructions of the parses and
    /// lookups that it calls.
    fn resolved(
        &mut self,
        here: Here,
        f: impl FnOnce(&mut SymbolTable, &mut ResourceBuilder<'p>) -> Result<Ir, CompileError>,
    ) -> Result<Ir, CompileError> {
        self.res.calls = Some(self.calls(here));
        let ir = f(&mut self.syms, &mut self.res);
        for instr in self.res.calls.take().into_iter().flat_map(|calls| calls.instrs) {
            self.push(instr);
        }
        ir.map(flatten).map_err(|e| e.of(here.id))
    }

    /// Adds an instruction for every row still in the pipeline.
    fn emit(&mut self, op: Op, out: SlotId, out_ty: DataType, function: FunctionId) {
        self.emit_under(LIVE, op, out, out_ty, function);
    }

    /// Adds the expression `src`, which step `f` has in its setting `field`, to the pipeline's text, and parses it there.
    fn parse(
        &mut self,
        src: &str,
        field: &'static str,
        index: Option<usize>,
        f: FunctionId,
    ) -> Result<Expr, CompileError> {
        self.at = self.text.add(src, field, index);
        parse_from(&self.text.all, self.at.start as usize, Some(f))
    }

    /// Resolves `ast`, an expression of the code at `here`, against the names as they stand.
    fn expr_ast(&mut self, ast: &Expr, here: Here) -> Result<Ir, CompileError> {
        self.resolved(here, |syms, res| resolve(ast, syms, res))
    }

    /// Computes the array a `for` walks into a slot. Gives the slot and the elements' type. An iterable whose type is
    /// no array is a compile error.
    fn resolve_array_iterable(&mut self, iterable: &Expr, here: Here) -> Result<(SlotId, DataType), CompileError> {
        let Here { id, .. } = here;
        let iterable_ir = self.expr_ast(iterable, here)?;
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
    /// still run on every row, and an exception it raises outside `reach` is taken back (`plan::exec::run_instr`).
    fn emit_under(&mut self, reach: Rows, op: Op, out: SlotId, out_ty: DataType, f: FunctionId) {
        self.push(Instr::new(op, out, out_ty, self.now(reach), f, self.at));
    }

    /// The mask of `rows` now: for the rows in a region, what the last instruction to take rows from it wrote.
    fn now(&self, rows: Rows) -> SlotId {
        match rows {
            Rows::In(mut mask) => {
                while let Some(&after) = self.remasked.get(&mask) {
                    mask = after;
                }
                mask
            }
            Rows::Of(mask) => mask,
        }
    }

    /// Carries out `name: type;`, which is `name: type = name;`: the value `name` has meets the type as any assigned value
    /// does, and where it has none it is null, of that type.
    fn declare(&mut self, name: &str, to: &DataType, span: Span, here: Here) -> Result<(), CompileError> {
        if name == tree::ROOT {
            return fail(Some(here.id), "`$` is the record, which its parsers type");
        }
        let held = match self.value_type(name) {
            DataType::Null if self.syms.object(name).is_none() => typed_null(to, span),
            _ => Expr::new(span, ExprKind::Field(name.to_string())),
        };
        self.assign(name, &declared(name, Some(to.clone()), held), false, true, here)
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
        self.open_path(&Place::Unclaimed(name.into()), here);
        self.open_new(name);
        let key = self.expr_ast(index, here)?;
        if let Err(e) = object_key(&key, index, &self.syms) {
            return fail(Some(id), e.message);
        }
        let written = value;
        let value = self.expr_ast(value, here)?;
        let span = value.span;
        let (key, value) = (self.once(key, None, here), self.once(value, None, here));
        let object = match resolve(
            &Expr::new(span, ExprKind::Field(target.to_string())),
            &mut self.syms,
            &mut self.res,
        ) {
            Ok(ir) => ir,
            Err(e) => return fail(Some(id), e.message),
        };
        // Only the row knows whether the key names a field, so the value is a variant there: it is assigned as any
        // variant is, converted on the rows that name the field, into a slot named for it. A field holding nothing takes
        // the value's type.
        let mut fit = |path: &str, ty: &DataType, named: &Ir| {
            if value.ty == DataType::Null || *ty == DataType::Null || value.ty == *ty {
                return Ok(value.clone());
            }
            let any = coerce_ir(value.clone(), &DataType::Variant, span)?;
            let field = tree::join(name, path);
            let coerced = assign_ir(any, ty, &assignment(&field, target), written)?;
            let named = select(vec![(named.clone(), coerced)], null_ir(ty.clone(), span));
            let slot = self.syms.alloc(tree::join(name, path), named.ty.clone(), Origin::Temp);
            Ok(self.computed(named, slot, here))
        };
        let laid = match lay_key(object, &key, &value, span, &mut fit) {
            Ok(laid) => laid,
            Err(e) => return fail(Some(id), e.message),
        };
        self.bind_writes(name, laid, here)
    }

    /// Makes `ir` safe to read more than once: computes it into a slot, named `name` where it has a name, unless it is
    /// a slot or a literal already. Gives the read.
    fn once(&mut self, ir: Ir, name: Option<String>, here: Here) -> Ir {
        if matches!(ir.kind, IrKind::Field(_) | IrKind::Literal(_)) {
            return ir;
        }
        let slot = match name {
            Some(name) => self.syms.alloc(name, ir.ty.clone(), Origin::Temp),
            None => self.syms.temp(ir.ty.clone(), Origin::Temp),
        };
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
        let message = match &ir.ty {
            DataType::Variant => format!("{what} {}", variant_use(None)),
            other => format!("{what} must be bool, found {} (no truthiness)", other.spell()),
        };
        Err(CompileError::new(Some(id), message).at(Some(ir.span)))
    }

    /// Carries out one assignment: computes `value`, settles the type of `target`, and writes the value at that type. A
    /// name with a type keeps it, and the value must fit. A `let` (`declares`) and a `:=` (`retypes`) take the value's
    /// type. The value is computed before anything changes, so it may read what the assignment replaces. In `$ = value`
    /// the object replaces the record, and the engine's own `__` fields and the locals stay.
    fn assign(
        &mut self,
        target: &str,
        value: &Expr,
        declares: bool,
        retypes: bool,
        here: Here,
    ) -> Result<(), CompileError> {
        let ir = self.expr_ast(value, here)?;
        let (name, _) = self.syms.named(target);
        if target == tree::ROOT {
            self.check_record(&ir, value, here)?;
        } else if ir.ty == DataType::Null && (retypes || self.syms.is_free(name) && !self.syms.is_local_itself(name)) {
            return self.delete(name, here);
        }
        let ir = match declares || retypes {
            true => {
                self.syms.unbind(name);
                ir
            }
            false => self.at_type(name, ir, (name, value)).map_err(|e| e.of(here.id))?,
        };
        self.bind_writes(name, ir, here)
    }

    /// Deletes `name`, which has no type and no value from here on, and takes its key out of the unclaimed fields it may be
    /// in. What is above `name` becomes an object, as for any write.
    fn delete(&mut self, name: &str, here: Here) -> Result<(), CompileError> {
        if let Some(e) = self.syms.write_refused(name) {
            return fail(Some(here.id), e.message);
        }
        self.open_path(&name.into(), here);
        self.syms.unbind(name);
        self.syms.deleted.push((name.to_string(), self.syms.origins.len()));
        let (above, key) = tree::parent(name);
        if self.value_type(name) != DataType::Null {
            let place = Place::Unclaimed(above.into());
            let held = self.version(&place).0;
            self.bind_resolved(&place, flatten(without_key(held, &key)), here);
        }
        self.note_written(above, here);
        Ok(())
    }

    /// Refuses `value`, computed by `ir`, as the record where it is no object, where it names a field that is not the
    /// record's data (`tree::is_internal`), or where it has a new field with a local's name. A field that the record has
    /// already may be hidden by the local.
    fn check_record(&self, ir: &Ir, value: &Expr, here: Here) -> Result<(), CompileError> {
        let DataType::Struct(fields, _) = &ir.ty else {
            let (e, ty) = (describe_expr(value), ir.ty.spell());
            return fail(
                Some(here.id),
                format!("`$` is the record, an object, and `{e}` is {ty}; write `r: {{...}} = {e}; $ = r;`"),
            );
        };
        if let Some((own, _)) = fields.iter().find(|(key, _)| tree::is_internal(key)) {
            return fail(Some(here.id), tree::reserved(own));
        }
        let taken = |name: &str| self.syms.names_a_local(name) && self.syms.node(name).is_none();
        match fields.keys().map(|key| tree::spell(key)).find(|name| taken(name)) {
            Some(local) => fail(
                Some(here.id),
                format!(
                    "`$ = …` writes the field `{local}`, and `{local}` is a local here; give the local another name"
                ),
            ),
            None => Ok(()),
        }
    }

    /// The value `ir` at the type `name` has, an object's fields each at theirs, for
    /// the assignment `target = value`. A name without a type takes any value,
    /// and null leaves every type as it is. A value that does not fit is a compile error.
    fn at_type(&self, name: &str, ir: Ir, (target, value): (&str, &Expr)) -> Result<Ir, CompileError> {
        let Some(node) = self.syms.named(name).1.filter(|_| !self.syms.is_free(name)) else {
            return Ok(ir);
        };
        let held = node_type(&self.syms, &node);
        assign_ir(ir, &held, &assignment(name, target), value)
    }

    /// Notes the names `value` lists where `name`, which it is written to, is a `ColumnList`, and refuses any value but a
    /// list written out in the code.
    fn note_listed_columns(&mut self, name: &Place, value: &Ir, id: FunctionId) -> Result<(), CompileError> {
        let Some(list) = ColumnList::ALL.into_iter().find(|list| *name == list.field().into()) else {
            return Ok(());
        };
        let texts = DataType::Array(Box::new(DataType::Str));
        let mut kind = (value.ty.clone().unify(&texts) == texts).then_some(&value.kind);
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
    fn note_column_description(&mut self, name: &str, value: &Ir, id: FunctionId) -> Result<(), CompileError> {
        if !name.starts_with(COLUMN_DESCRIPTIONS) {
            return Ok(());
        }
        match &value.kind {
            IrKind::Literal(Value::Null) => {
                self.column_descriptions.remove(name);
            }
            IrKind::Literal(Value::Str(text)) if name != COLUMN_DESCRIPTIONS => {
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

    /// Puts the value `ir` at `target` in place of everything that was at or under it. What is above `target` is made
    /// an object first, so that it keeps what it has.
    fn bind_writes(&mut self, target: &str, ir: Ir, here: Here) -> Result<(), CompileError> {
        if let Some(e) = self.syms.write_refused(target) {
            return fail(Some(here.id), e.message);
        }
        self.open_path(&target.into(), here);
        let writes = self.split(target, ir, here);
        for (place, value) in &writes {
            // A merge writes each field it leaves alone with the slot that field already has, so there is nothing of the
            // author's to check.
            if matches!(value.kind, IrKind::Field(slot) if self.syms.slot_of(place) == Some(slot)) {
                continue;
            }
            self.note_listed_columns(place, value, here.id)?;
            self.note_column_description(place.name(), value, here.id)?;
        }
        self.name_outputs(&writes);
        for (place, ir) in writes {
            self.bind_resolved(&place, ir, here);
        }
        self.note_written(target, here);
        Ok(())
    }

    /// Notes a write at or under `name` in a `try`: a row that an exception stops after it has the names as they are now.
    fn note_written(&mut self, name: &str, here: Here) {
        if self.in_try() {
            self.check(here.id);
            let stops = |region: &Region| matches!(region, Region::Try { .. } | Region::Loop);
            let to = self.regions.iter().rposition(stops).expect("a `try` is open");
            self.exit(to, name, here);
        }
    }

    /// Gives the rows of `here`'s guard a path from here to the end of the region `to`. Only what is at or under `name`
    /// differs from the path before it.
    fn exit(&mut self, to: usize, name: &str, here: Here) {
        let path = Path {
            name: name.to_string(),
            ..self.path(Some(here.guard))
        };
        self.exits.push((to, path));
    }

    /// The path of `rows` from here.
    fn path(&self, rows: Option<Rows>) -> Path {
        Path {
            tree: self.syms.root.clone(),
            rows: rows.map(|mask| self.now(mask)),
            name: String::new(),
        }
    }

    /// Names each output of a parse or a lookup that `writes` reads for the name it is written to, unless an earlier write
    /// named it, so that an exception raised there cites the author's name.
    fn name_outputs(&mut self, writes: &[(Place, Ir)]) {
        let origins = &mut self.syms.origins;
        // A parse's unclaimed fields hold the values of names at every depth, and take the name of the object they all
        // are in.
        let mut outer_first: Vec<_> = writes.iter().collect();
        outer_first.sort_by_key(|(place, _)| place.to_string().len());
        for (place, value) in outer_first {
            walk_slots(value, &mut |slot| {
                if let SlotOrigin {
                    place: unnamed @ None,
                    origin: Origin::Function(_),
                    ..
                } = &mut origins[slot]
                {
                    *unnamed = Some(place.clone());
                }
            });
        }
    }

    /// Makes the object `ir`, the value for `name`, safe to read part by part, so that it is computed once.
    fn whole(&mut self, name: &str, ir: Ir, here: Here) -> Ir {
        match matches!(ir.kind, IrKind::Object { .. } | IrKind::Literal(_)) || reads_slot(&ir) {
            true => ir,
            false => self.once(ir, Some(name.to_string()), here),
        }
    }

    /// Splits `ir`, the value for `name`, into its leaves and unclaimed fields, each with its place, because a slot
    /// never has an object. A value is computed once, however many pieces it has, and a piece that is a slot already
    /// stays that slot.
    fn split(&mut self, name: &str, ir: Ir, here: Here) -> Vec<(Place, Ir)> {
        if !matches!(ir.ty, DataType::Struct(..)) {
            return vec![(name.into(), ir)];
        }
        self.open_new(name);
        let ir = self.whole(name, ir, here);
        let (fields, unclaimed) = object_parts(ir);
        let mut out: Vec<(Place, Ir)> = (fields.into_iter())
            .flat_map(|(key, field)| self.split(&tree::child(name, &key), field, here))
            .collect();
        out.extend(unclaimed.map(|unclaimed| (Place::Unclaimed(name.into()), unclaimed)));
        out
    }

    /// Binds `place` to a new version, `ir` on the rows that `here`'s guard selects. Where paths meet, `join` gives the
    /// other rows theirs.
    fn bind_resolved(&mut self, place: &Place, ir: Ir, here: Here) {
        // A spread lays a name's own value back: nothing to write.
        if matches!(ir.kind, IrKind::Field(s) if self.syms.slot_of(place) == Some(s)) {
            return;
        }
        let null = self.syms.is_always_null(&ir);
        let slot = self.bind(place, ir, Origin::Function(here.id), here);
        if null {
            self.syms.note_null(slot);
        }
    }

    /// Writes `ir`, computed on the rows that `here`'s guard selects, to a new version of `place`. Gives its slot.
    fn bind(&mut self, place: &Place, ir: Ir, origin: Origin, here: Here) -> SlotId {
        let ty = match place {
            Place::Unclaimed(_) => DataType::Variant,
            Place::Leaf(_) => ir.ty.clone(),
        };
        let slot = self.syms.bind_place(place, ty.clone(), origin);
        self.emit_under(here.guard, Op::Eval { ir }, slot, ty, here.id);
        slot
    }

    /// Whether what is being compiled is in a `try`, whose first exception on a row stops the row.
    fn in_try(&self) -> bool {
        self.regions.iter().any(|region| matches!(region, Region::Try { .. }))
    }

    /// Carries out `try { body } catch ... finally { finally }`. The `finally` runs on every row that entered the `try`,
    /// whatever left it, and then a row that left goes on to where it was going.
    fn try_finally(
        &mut self,
        body: &[Stmt],
        catches: &[Catch],
        finally: &[Stmt],
        here: Here,
    ) -> Result<(), CompileError> {
        let Here { guard, id } = here;
        let entered = self.as_now(guard);
        let left = self.exits.len();
        let mask = self.begin(Region::Block, guard, None, id);
        self.try_catch(body, catches, Here { guard: mask, id })?;
        let (around, goes_on) = (self.gather(left), self.reached);
        self.end(mask, id)?;
        self.region(Region::Try { catches: false }, entered, None, finally, id)?;
        self.reached = goes_on;
        for to in around {
            self.exit(to, "", Here { guard: entered, id });
        }
        Ok(())
    }

    /// Carries out `try { body } catch (var: kinds) { catch } ...`. A row leaves the body at its first exception. The
    /// first `catch` that takes one of its kinds runs on that row, with those exceptions cleared, `var.kind` the first
    /// such kind and `var.message` their text. A `catch` that names no kind takes every kind a `try` can catch. A row's
    /// other exceptions go on to the next `catch`, and past the last as if no `catch` had taken them.
    fn try_catch(&mut self, body: &[Stmt], catches: &[Catch], here: Here) -> Result<(), CompileError> {
        let Here { guard, id } = here;
        let span = Span::default();
        let reached = self.reached;
        let try_ = Region::Try {
            catches: !catches.is_empty(),
        };
        let mut mask = self.begin(try_, guard, None, id);
        self.code_block(body, Here { guard: mask, id })?;
        let ended = self.reached.then(|| self.path(Some(mask)));
        self.reached = false;
        let throws = |catch: &[Stmt]| Stmt::any(catch, &|_| true, &mut |s| matches!(s, Stmt::Throw(_)));
        if catches.is_empty() {
            self.end(mask, id)?;
            self.note_written("", here);
        }
        // A typed `catch` gives back what it did not clear: inside the next `catch`'s `try`, or after the last.
        let mut rest = None;
        for (var, kinds, catch) in catches {
            if let Some((took, op)) = rest.take() {
                mask = self.begin(try_, guard, None, id);
                let out = self.syms.temp(DataType::Bool, Origin::Temp);
                self.emit_under(took, op, out, DataType::Bool, id);
            }
            let typed = !kinds.is_empty();
            let kinds: Vec<usize> = match typed {
                true => kinds.to_vec(),
                false => (0..ExceptionKind::KINDS.len())
                    .filter(|&i| ExceptionKind::KINDS[i].1.caught())
                    .collect(),
            };
            let kind = self.syms.temp(DataType::Str, Origin::Temp);
            let step = TryStep::Kind { kinds: kinds.clone() };
            self.emit_under(guard, Op::Try(step), kind, DataType::Str, id);
            let text = self.syms.temp(DataType::Str, Origin::Temp);
            let keep = typed || throws(catch);
            let (names, caught) = (Default::default(), kinds.clone());
            let step = TryStep::Caught {
                names,
                kinds: caught,
                keep,
            };
            self.emit_under(guard, Op::Try(step), text, DataType::Str, id);
            self.end(mask, id)?;
            self.note_written("", here);
            let taken = negate(null_test(field_ir(kind, span, &self.syms), span));
            // The rows the `Throw` gives back to, though the `catch` may clear `guard` with a `continue`, a `return` or
            // an exception.
            let took = self.as_now(guard);
            // Only a `catch` that is alone and takes every kind runs on every row that stopped.
            let stopped = (typed || catches.len() > 1).then(|| self.path(None));
            let mask = self.begin(Region::Block, guard, Some(taken), id);
            let scope = var.as_ref().map(|(v, _)| {
                self.catch_scopes.push(self.syms.local_count());
                let scope = self.syms.open_scope(v);
                self.syms.put_place(format!("{v}.kind"), kind);
                self.syms.put_place(format!("{v}.message"), text);
                scope
            });
            self.code_block(catch, Here { guard: mask, ..here })?;
            if let Some(scope) = scope {
                self.syms.close_scope(&scope);
                self.catch_scopes.pop();
            }
            self.end(mask, id)?;
            let caught = self.reached.then(|| self.path(Some(mask)));
            self.join(stopped.into_iter().chain(caught), Here { guard: LIVE, id })?;
            let (caught, handled) = (text, kinds);
            rest = typed.then_some((took, Op::Try(TryStep::Throw { caught, handled })));
        }
        if let Some((took, op)) = rest {
            let out = self.syms.temp(DataType::Bool, Origin::Temp);
            self.emit_under(took, op, out, DataType::Bool, id);
        }
        let stopped = self.reached.then(|| self.path(None));
        self.join(stopped.into_iter().chain(ended), Here { guard: LIVE, id })?;
        self.reached &= reached;
        Ok(())
    }

    /// The rows that `rows` are now, whatever leaves their region later.
    fn as_now(&self, rows: Rows) -> Rows {
        Rows::Of(self.now(rows))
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
        let handled = Vec::new();
        self.emit_under(
            guard,
            Op::Try(TryStep::Throw { caught, handled }),
            out,
            DataType::Bool,
            id,
        );
        Ok(())
    }

    /// Opens `region`, which rows can leave early, on the rows of `outer` where `cond` is true. Gives its mask, the
    /// guard for what is compiled inside it.
    fn begin(&mut self, region: Region, outer: Rows, cond: Option<Ir>, id: FunctionId) -> Rows {
        let outer = self.now(outer);
        let tests = cond.is_some();
        let mask = match cond {
            Some(cond) => {
                let slot = self.syms.temp(DataType::Bool, Origin::Temp);
                self.computed(guard_ir(outer, cond), slot, Here { guard: LIVE, id });
                slot
            }
            None => outer,
        };
        let slot = self.syms.temp(DataType::Bool, Origin::Guard);
        self.emit(Op::Begin { region, mask }, slot, DataType::Bool, id);
        self.regions.push(region);
        self.masks.push(slot);
        if tests {
            // A row whose condition raised is in no branch.
            self.check(id);
        }
        if matches!(region, Region::Try { .. } | Region::Loop) {
            self.note_written(
                "",
                Here {
                    guard: Rows::In(slot),
                    id,
                },
            );
        }
        Rows::In(slot)
    }

    /// Closes the region that `begin` opened with `mask`. The rows that left it early go on from here with those that
    /// did not.
    fn end(&mut self, mask: Rows, id: FunctionId) -> Result<(), CompileError> {
        self.check(id);
        let region = self.regions.len() - 1;
        let left: Vec<_> = self.exits.extract_if(.., |(to, _)| *to == region).collect();
        self.regions.pop();
        self.masks.pop();
        let (ended, out) = (self.now(mask), self.syms.temp(DataType::Bool, Origin::Temp));
        self.emit(Op::End { mask: ended }, out, DataType::Bool, id);
        // The rows that left early meet the rest after the region, where the paths meet.
        if !left.is_empty() {
            let ended = self.reached.then(|| self.path(Some(mask)));
            self.join(
                left.into_iter().map(|(_, path)| path).chain(ended),
                Here { guard: LIVE, id },
            )?;
        }
        Ok(())
    }

    /// Compiles `stmts` in a region of their own, opened and closed here.
    fn region(
        &mut self,
        region: Region,
        outer: Rows,
        cond: Option<Ir>,
        stmts: &[Stmt],
        id: FunctionId,
    ) -> Result<(), CompileError> {
        let mask = self.begin(region, outer, cond, id);
        self.code_block(stmts, Here { guard: mask, id })?;
        self.end(mask, id)
    }

    /// Gives each region from the one at `region` in a new mask, for the rows an instruction takes out of them.
    fn exits(&mut self, region: usize) -> Vec<(SlotId, SlotId)> {
        // A region outside the loop whose body this is loses the rows after the loop (`Loop::left`).
        let wave = self.regions.iter().rposition(|r| *r == Region::Loop).unwrap_or(0);
        let masks: Vec<_> = (region.max(wave)..self.regions.len()).rev().collect();
        let masks = masks.into_iter().map(|at| {
            let (before, after) = (self.masks[at], self.syms.temp(DataType::Bool, Origin::Guard));
            self.remasked.insert(before, after);
            self.masks[at] = after;
            (before, after)
        });
        masks.collect()
    }

    /// Adds `instr`. In a `try`, one that computes may raise an exception, which the next `check` finds.
    fn push(&mut self, instr: Instr) {
        let computes = matches!(instr.op, Op::Eval { .. } | Op::Call { .. } | Op::Loop(_) | Op::Try(_));
        if computes && self.in_try() {
            self.unchecked.push(instr.out);
        }
        self.instrs.push(instr);
    }

    /// In a `try`, the rows that an instruction since the last `check` raised an exception on leave, out to the `try`
    /// that takes it. Every row runs between two checks, so one comes before anything a row that left must not do.
    fn check(&mut self, id: FunctionId) {
        let catches = |region: &Region| *region == Region::Try { catches: true };
        let tries = |region: &Region| matches!(region, Region::Try { .. });
        let to = (self.regions.iter().rposition(catches)).or_else(|| self.regions.iter().position(tries));
        if let (Some(to), false) = (to, self.unchecked.is_empty()) {
            let covers = std::mem::take(&mut self.unchecked);
            let out = self.syms.temp(DataType::Bool, Origin::Temp);
            let mut check = Instr::new(Op::Check { covers }, out, DataType::Bool, self.now(LIVE), id, self.at);
            check.exits = self.exits(to);
            self.instrs.push(check);
        }
    }

    /// Emits the `Leave` of `rows` out to the region at `region`, of the kind `to`.
    fn emit_leave(&mut self, to: Region, region: usize, rows: Rows, id: FunctionId) {
        let wave = self.regions.iter().rposition(|r| *r == Region::Loop);
        if wave.is_some_and(|wave| region < wave) && !self.outward.contains(&to) {
            self.outward.push(to);
        }
        let out = self.syms.temp(DataType::Bool, Origin::Temp);
        let mut leave = Instr::new(Op::Leave { to }, out, DataType::Bool, self.now(rows), id, self.at);
        leave.exits = self.exits(region);
        self.push(leave);
    }

    /// Carries out `drop()`, `break`, `continue` or an inlined `return`: the rows of `here`'s guard leave every region
    /// out to the nearest `to`.
    fn leave(&mut self, to: Region, here: Here) -> Result<(), CompileError> {
        let Here { guard, id } = here;
        match self.regions.iter().rposition(|region| *region == to) {
            Some(region) => {
                debug_assert!(
                    self.unchecked.is_empty(),
                    "a leave computes nothing, and the statement before it ended with a `check`"
                );
                // A row that a `drop()` takes comes back nowhere.
                if self.reached && to != Region::Pipeline {
                    self.exit(region, "", here);
                    self.reached = false;
                }
                self.emit_leave(to, region, guard, id);
            }
            None => {
                let word = if to == Region::Trip { "continue" } else { "break" };
                return fail(Some(id), format!("`{word}` is only valid inside a loop"));
            }
        }
        Ok(())
    }

    /// Compiles one trip of a loop, so that a row can end the trip or the loop early. A `while`'s `test` is its
    /// condition and what runs before each test after the first. Gives the mask of the rows still in the loop, and the
    /// regions around the loop that a row can leave from inside it.
    fn trip(
        &mut self,
        test: Option<(&Expr, &[Stmt])>,
        body: &[Stmt],
        id: FunctionId,
    ) -> Result<(SlotId, Vec<usize>), CompileError> {
        let left = self.exits.len();
        let stay = self.begin(Region::Loop, LIVE, None, id);
        self.region(Region::Trip, stay, None, body, id)?;
        if let Some((cond, next)) = test {
            self.code_block(next, Here { guard: stay, id })?;
            let leave = [Stmt::Leave {
                to: Region::Loop,
                span: cond.span,
            }];
            self.if_stmt(cond, [&[], &leave], WHILE_CONDITION, Here { guard: stay, id })?;
        }
        let around = self.gather(left);
        self.end(stay, id)?;
        Ok((self.now(stay), around))
    }

    /// Ends in the innermost region the exits that began since the first `left`. Gives the other regions they were to.
    fn gather(&mut self, left: usize) -> Vec<usize> {
        let region = self.regions.len() - 1;
        let mut around = Vec::new();
        for (to, _) in &mut self.exits[left..] {
            let to = std::mem::replace(to, region);
            if to != region && !around.contains(&to) {
                around.push(to);
            }
        }
        around
    }

    /// Carries out `unroll(field, keep_parent_fields)`: each element of the array `field` gets a row of its own, on
    /// which `field` is the element.
    fn unroll(&mut self, field: &str, keep_parent_fields: bool, here: Here) -> Result<(), CompileError> {
        let Here { id, .. } = here;
        // It would renumber the rows that the `try`'s exceptions are on.
        if self.in_try() {
            return fail(
                Some(id),
                "`unroll` cannot appear inside a `try`: it changes how many rows there are, and the exceptions the \
                 `try` catches are counted by row. Unroll before the `try`",
            );
        }
        if self.regions.len() > 1 {
            return fail(
                Some(id),
                "Unroll cannot appear inside a conditional or a loop: it changes how many rows there are, and a \
                 row the condition does not take would have no value for the field it unrolls. Unroll first, \
                 then filter or drop the rows",
            );
        }
        let Some(array) = self.syms.lookup(field) else {
            return fail(Some(id), format!("unroll field `{field}` is not bound"));
        };
        let array_ty = self.syms.type_of(array).clone();
        let DataType::Array(element_ty) = array_ty else {
            return fail(
                Some(id),
                format!("unroll field `{field}` has type {array_ty:?}, expected Array(_)"),
            );
        };
        let element_ty = *element_ty;
        let place = field.to_string();
        let element = self.syms.alloc(place, element_ty.clone(), Origin::Function(id));
        // `liveness` says which slots to clear.
        let clear = Vec::new();
        self.emit(Op::Unroll { array, clear }, element, element_ty, id);
        if !keep_parent_fields {
            self.syms.unbind("");
        }
        let element = field_ir(element, Span::default(), &self.syms);
        self.syms.unbind(field);
        self.bind_writes(field, element, here)
    }

    /// Compiles a block's statements in order. A name the block `let`s is a local from its `let` to the end of the
    /// block. A write to that name before the `let` is a write to the name outside.
    fn code_block(&mut self, stmts: &[Stmt], here: Here) -> Result<(), CompileError> {
        let Here { id, .. } = here;
        // By the name the user wrote: two `let`s of one name are two locals once the inliner renames them.
        let mut names: Vec<std::borrow::Cow<str>> = Vec::new();
        for stmt in stmts {
            if let Stmt::Let { name, name_span, .. } = stmt {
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
                if self.syms.node(&field).is_some() {
                    self.warn_at(id, *name_span, format!("the local `{field}` hides the field `{field}`"));
                }
                scopes.push(self.syms.open_scope(name));
            }
            self.statement(stmt, here)?;
            self.check(id);
        }
        for scope in scopes.iter().rev() {
            self.syms.close_scope(scope);
        }
        Ok(())
    }

    /// Compile one statement under `here`'s guard. An error with no place of its own takes the statement's.
    fn statement(&mut self, stmt: &Stmt, here: Here) -> Result<(), CompileError> {
        // A statement the inliner adds has no text of its own.
        let at = stmt.head_span().unwrap_or_default().or(self.at);
        let outer = std::mem::replace(&mut self.at, at);
        let compiled = self.statement_parts(stmt, here);
        self.at = outer;
        compiled.map_err(|e| CompileError {
            span: Some(e.span.unwrap_or_default().or(at)),
            ..e
        })
    }

    /// Compiles one statement. An error may lack its place, which `statement` adds.
    fn statement_parts(&mut self, stmt: &Stmt, here: Here) -> Result<(), CompileError> {
        let Here { guard, id } = here;
        // A caught exception is read, never written: `throw` gives back what its `catch` took.
        if let Stmt::Assign { target, .. } | Stmt::IndexAssign { target, .. } | Stmt::Unroll { field: target, .. } =
            stmt
            && (self.syms.local_index(target)).is_some_and(|i| self.catch_scopes.contains(&i))
        {
            return fail(
                Some(id),
                format!("`{target}` is a caught exception, which is read and never written"),
            );
        }
        match stmt {
            // `expr::inline::expand` removes these before compilation.
            Stmt::Function { name, .. } => fail(
                Some(id),
                format!("internal: `function {name}` reached the compiler un-inlined"),
            ),
            Stmt::Return(_) => fail(Some(id), "internal: `return` reached the compiler un-inlined"),
            Stmt::Leave { to, .. } => self.leave(*to, here),
            // A row the condition fails before the loop takes no trip; after that `trip` tests it at each trip's end.
            Stmt::While { cond, body, next } => {
                let cond_ir = self.expr_ast(cond, here)?;
                let cond_ir = self.condition(cond_ir, WHILE_CONDITION, id)?;
                self.branches(guard, cond_ir, [true, false], id, |c, _, mask| {
                    let taken = Here { guard: mask, ..here };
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
            Stmt::Try { body, catches, finally } => match &finally[..] {
                [] => self.try_catch(body, catches, here),
                _ => self.try_finally(body, catches, finally, here),
            },
            // A `let` puts the name's own binding from before it out of reach, whatever its value binds. The scope
            // puts it back when the block ends.
            Stmt::Let { name, value, .. } => self.assign(name, value, true, false, here),
            Stmt::Assign {
                target, value, retypes, ..
            } => self.assign(target, value, false, *retypes, here),
            Stmt::Declare { name, ty, name_span } => self.declare(name, ty, *name_span, here),
            // Computed even though nothing reads the value: in a `try`, an exception in it is used.
            Stmt::Expr(e) => {
                self.answer_cut(e, id);
                self.expr_ast(e, here).map(|value| _ = self.once(value, None, here))
            }
            // A computed key writes a position of an array, or a key of an object. A literal key is a name the
            // parser folds into the target.
            Stmt::IndexAssign {
                target, index, value, ..
            } => {
                if matches!(self.value_type(target), DataType::Array(_)) {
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
                        "`drop()` cannot appear inside a loop; set a flag in the loop and `if (flag) drop()` after it",
                    );
                }
                self.leave(Region::Pipeline, here)
            }
            Stmt::Unroll { field, keep, .. } => self.unroll(field, *keep, here),
            Stmt::Throw(e) => self.throw(e, here),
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
            let earlier = changed.clone();
            for (place, ty, free) in late {
                // An object an earlier pass made would get an object more on every pass.
                let grows = place.objects().find(|object| earlier.contains(&Place::from(object)));
                let made = place.objects().filter(|object| self.syms.node(object).is_none());
                changed.extend(made.map(Place::from));
                let (place, ty, free) = match grows {
                    Some(object) => (object.into(), DataType::Variant, true),
                    None if changed.insert(place.clone()) => (place, ty, free),
                    None => (place, DataType::Variant, true),
                };
                self.start_as(&place, &ty, free, id)?;
            }
        }
    }

    /// Gives `place`, before a loop, the type that what it has and `ty`, what a trip leaves there, meet at.
    fn start_as(&mut self, place: &Place, ty: &DataType, free: bool, id: FunctionId) -> Result<(), CompileError> {
        let here = Here { guard: LIVE, id };
        match place {
            // A trip reads what the trip before it wrote, so what was null before the loop may hold a value in it.
            Place::Unclaimed(_) => {
                let (ir, _) = self.version(place);
                self.bind_version(place, ir, &DataType::Variant, false, here);
            }
            Place::Leaf(name) if self.syms.object(name).is_some() => self.flatten_object(name, id)?,
            Place::Leaf(_) => {
                let (ir, held_free) = self.version(place);
                self.open_path(place, here);
                let met = ir.ty.clone().unify(ty);
                self.bind_version(place, ir, &met, free || held_free, here);
            }
        }
        Ok(())
    }

    /// Compiles a `while`, on the rows whose condition was true before it. A body that assigns nothing is a compile
    /// error, because its condition could never change.
    fn while_loop(&mut self, cond: &Expr, body: &[Stmt], next: &[Stmt], here: Here) -> Result<(), CompileError> {
        let Here { id, .. } = here;
        let outward = std::mem::take(&mut self.outward);
        self.ready_loop(body, None, id)?;
        self.ready_loop(next, None, id)?;
        let mut ends = None;
        let (body_instrs, (acc_names, accumulators)) = self.loop_body(None, id, |c| {
            ends = Some(c.trip(Some((cond, next)), body, id)?);
            Ok(())
        })?;
        let left = self.left(outward);
        let (stay, around) = ends.expect("the body has a trip");
        let mut computed = Vec::new();
        assigned(next, &mut computed);
        if acc_names
            .iter()
            .all(|n| computed.iter().any(|(name, _)| *n == name.into()))
        {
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
            left,
        };
        self.emit_loop(compiled, around, here)
    }

    /// The loop whose body was just compiled is done: gives a slot for each kind of region its rows left to, and takes
    /// up `outward`, the kinds the loop around it had so far.
    fn left(&mut self, outward: Vec<Region>) -> Vec<(Region, SlotId)> {
        let left = std::mem::replace(&mut self.outward, outward);
        let slot = |to| (to, self.syms.temp(DataType::Bool, Origin::Guard));
        left.into_iter().map(slot).collect()
    }

    /// Emits the loop `compiled`. A row that left one of the regions `around` it leaves that region here, with what its
    /// last trip wrote.
    fn emit_loop(&mut self, compiled: Loop, around: Vec<usize>, here: Here) -> Result<(), CompileError> {
        let Here { guard, id } = here;
        let (out, out_ty) = match compiled.accumulators.first() {
            Some(held) => (held.out, self.syms.type_of(held.out).clone()),
            None => (self.syms.temp(DataType::Bool, Origin::Temp), DataType::Bool),
        };
        let entered = self.as_now(guard);
        let left = compiled.left.clone();
        self.emit_under(guard, Op::Loop(compiled), out, out_ty, id);
        self.note_written("", Here { guard: entered, id });
        for (to, rows) in left {
            let region = self.regions.iter().rposition(|region| *region == to);
            self.emit_leave(to, region.expect("the body left to it"), Rows::Of(rows), id);
        }
        for to in around {
            self.exit(to, "", Here { guard: entered, id });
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
        let element = field_ir(element_slot, Span::default(), &self.syms);
        for (place, ir) in self.split(var, element, here) {
            if let IrKind::Field(slot) = ir.kind {
                self.syms.put_place(&place, slot);
                continue;
            }
            let slot = self.syms.bind_place(&place, ir.ty.clone(), Origin::Function(id));
            if self.syms.is_always_null(&ir) {
                self.syms.note_null(slot);
            }
            leaves.push((slot, ir));
        }

        // Every place the body binds outside the loop variable is an accumulator. Each trip reads the
        // element's leaves from it first.
        let outward = std::mem::take(&mut self.outward);
        self.ready_loop(body, Some(var), id)?;
        let mut ends = None;
        let (body_instrs, (_, accumulators)) = self.loop_body(Some(var), id, |c| {
            for (slot, ir) in &leaves {
                c.emit(Op::Eval { ir: ir.clone() }, *slot, ir.ty.clone(), id);
            }
            ends = Some(c.trip(None, body, id)?);
            Ok(())
        })?;
        let (stay, around) = ends.expect("the body has a trip");
        let left = self.left(outward);
        self.syms.close_scope(&scope);

        let compiled = Loop {
            array: Some((array_slot, element_slot)),
            accumulators,
            body: body_instrs,
            stay,
            budget: None,
            left,
        };
        self.emit_loop(compiled, around, here)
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
        let unchecked = std::mem::take(&mut self.unchecked);
        self.loop_firsts.push(self.syms.next_slot());
        let compiled = f(self);
        self.unchecked = unchecked;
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
        self.check(id);
        let start = self.path(None);
        let mut accumulators = Accumulators::default();
        let mut body = self.compile_isolated(|c| {
            f(c)?;
            let first = *c.loop_firsts.last().expect("a loop is open");
            let mut then = start.clone();
            c.align(&mut then.tree, "", "", id)?;
            for place in c.places_of(&then) {
                if var.is_some_and(|v| tree::head(place.name()) == v) {
                    continue;
                }
                let Some((mut versions, ty, free)) = c.versions_at(&place, std::slice::from_mut(&mut then), &[0])
                else {
                    continue;
                };
                let now = versions.swap_remove(0);
                let held = start.tree.leaf(&place).filter(|s| {
                    *c.syms.type_of(*s) == ty
                        && c.syms.free.contains(s) == free
                        && (!c.syms.is_null(*s) || c.syms.is_always_null(&now))
                });
                let Some(held) = held else {
                    c.late.push((place, ty, free));
                    continue;
                };
                // Each accumulator fills a slot of its own.
                let taken = |s: &SlotId| *s < first || accumulators.1.iter().any(|held| held.out == *s);
                if !matches!(now.kind, IrKind::Field(s) if now.ty == ty && !taken(&s)) {
                    c.bind_version(&place, now, &ty, free, Here { guard: LIVE, id });
                }
                let now = c.syms.slot_of(&place).expect("bound above");
                if free {
                    c.syms.free.insert(now);
                }
                // The body read the seed and wrote the name's slot. Both are the loop's batch's.
                let mut own = |of: SlotId| {
                    let origin = c.syms.origins[of].origin.clone();
                    c.syms.alloc(&place, c.syms.type_of(of).clone(), origin)
                };
                let (seed, start, end, out) = (held, own(held), own(now), now);
                accumulators.0.push(place.clone());
                accumulators.1.push(Accumulator { seed, start, end, out });
            }
            Ok(())
        })?;
        let trips: HashMap<SlotId, SlotId> = (accumulators.1.iter())
            .flat_map(|held| [(held.seed, held.start), (held.out, held.end)])
            .collect();
        every_instr_mut(&mut body, &mut |instr| {
            instr.uses_mut(&mut |_, slot| *slot = *trips.get(slot).unwrap_or(slot));
        });
        Ok((body, accumulators))
    }

    /// Compiles an `if` under `outer`: `block` compiles each arm of `arms`, 0 for `then` and 1 for `else`, for the rows
    /// that take it, and the paths are merged after. A row whose condition is null or no Bool takes the `else`.
    fn branches(
        &mut self,
        outer: Rows,
        cond: Ir,
        arms: [bool; 2],
        f: FunctionId,
        mut block: impl FnMut(&mut Self, usize, Rows) -> Result<(), CompileError>,
    ) -> Result<(), CompileError> {
        let mut cond = flatten(is_true(cond));
        if arms == [true, true] {
            // Run once a row into one slot both branches read, so a row it fails on counts once. Under `outer`, so what
            // it notes on a row outside it is not the row's.
            let slot = self.syms.temp(DataType::Bool, Origin::Temp);
            cond = self.computed(cond, slot, Here { guard: outer, id: f });
        }
        let (start, reached) = (self.path(None), self.reached);
        let mut paths = Vec::new();
        if arms != [true, true] {
            paths.push(start.clone());
        }
        self.reached = true;
        for (arm, cond) in [(0, cond.clone()), (1, negate(cond))] {
            if arms[arm] {
                let mask = self.begin(Region::Block, outer, Some(cond), f);
                block(self, arm, mask)?;
                self.end(mask, f)?;
                if self.reached {
                    paths.push(self.path(Some(mask)));
                }
                self.syms.root = start.tree.clone();
                self.reached = true;
            }
        }
        self.join(paths, Here { guard: outer, id: f })?;
        self.reached &= reached;
        Ok(())
    }

    /// Compiles `if (cond) { then } else { else_ }`. `what` names the condition in the error where it is not a Bool. A
    /// condition with no branch is compiled too: in a `try`, an exception in it is used.
    fn if_stmt(&mut self, cond: &Expr, arms: [&[Stmt]; 2], what: &str, here: Here) -> Result<(), CompileError> {
        let Here { guard, id } = here;
        let cond_ir = self.expr_ast(cond, here)?;
        refuse_variant(&cond_ir, cond, &self.syms).map_err(|e| e.of(id))?;
        let cond_ir = self.condition(cond_ir, what, id)?;
        // `while (true)` is a loop that ends at a `break`.
        if what != WHILE_CONDITION || !matches!(cond_ir.kind, IrKind::Literal(Value::Bool(true))) {
            self.note_constant(&cond_ir, &describe_expr(cond), id);
        }
        let present = [!arms[0].is_empty() || arms[1].is_empty(), !arms[1].is_empty()];
        self.branches(guard, cond_ir, present, id, |c, arm, mask| {
            c.code_block(arms[arm], Here { guard: mask, ..here })
        })
    }

    /// Compiles the steps of a pipeline or of an `If` step in order, on the rows `guard` selects.
    fn block(&mut self, body: &[Step], guard: Rows) -> Result<(), CompileError> {
        let at = self.at;
        for step in body {
            match step {
                Step::If { id, cond, then, else_ } => {
                    self.answer_probe(*id);
                    let cond = self.step_condition(cond, "an `if` condition", "condition", *id)?;
                    let arms = [then, else_];
                    self.branches(guard, cond, [true, !else_.is_empty()], *id, |c, arm, mask| {
                        c.block(arms[arm], mask)
                    })?;
                }
                Step::Function(f) => {
                    self.answer_probe(f.id);
                    if f.disabled {
                        continue;
                    }
                    // A filter of `true` is the field's own placeholder: every row, as no filter is.
                    let filter = (f.filter.as_deref().filter(|src| src.trim() != "true"))
                        .map(|src| self.step_condition(src, "a filter", "filter", f.id))
                        .transpose()?;
                    let before = self.path(Some(guard));
                    let mut after = Vec::new();
                    let mut run = |c: &mut Self, guard| {
                        after = c.function(&f.kind, Here { guard, id: f.id })?;
                        Ok(())
                    };
                    // A filter is an `if` around the step.
                    match filter {
                        None => run(self, guard)?,
                        Some(cond) => {
                            self.branches(guard, cond, [true, false], f.id, |c, _, mask| run(c, mask))?;
                        }
                    }
                    self.code(&after, Here { guard, id: f.id })?;
                    self.steps.push((f.id, before, self.syms.root().clone()));
                }
            }
        }
        // What is compiled after an arm has the condition's place.
        self.at = at;
        Ok(())
    }

    /// The condition `src` that a step has in its setting `field`. `what` names it in the error where it is not a Bool.
    fn step_condition(
        &mut self,
        src: &str,
        what: &str,
        field: &'static str,
        id: FunctionId,
    ) -> Result<Ir, CompileError> {
        // A condition calls no parse or lookup.
        let ast = self.parse(src, field, None, id)?;
        let ir = resolve(&ast, &mut self.syms, &mut self.res).map_err(|e| e.of(id))?;
        let ir = self.condition(flatten(ir), what, id)?;
        self.note_constant(&ir, src, id);
        Ok(ir)
    }

    /// Compiles one step as the code it means, on the rows of `here`'s guard. Gives the statements to run after it, on the
    /// rows its filter leaves out too.
    fn function(&mut self, kind: &FunctionKind, here: Here) -> Result<Vec<Stmt>, CompileError> {
        let Here { id, .. } = here;
        let mut spans = Vec::new();
        let named = lower::names(kind, |text, field, index| spans.push(self.text.add(text, field, index)));
        self.at = spans.iter().copied().reduce(Span::join).unwrap_or(self.at);
        let kind = named.map_err(|message| CompileError::new(Some(id), message))?;
        let lowered = match &kind {
            FunctionKind::Comment { .. } => return Ok(Vec::new()),
            // Each assignment is a one-line code block, and compiles as one.
            FunctionKind::Eval { assignments } => {
                for (index, (target, src)) in assignments.iter().enumerate() {
                    let at = self.text.add(target, "target", Some(index));
                    let value = self.parse(src, "expr", Some(index), id)?;
                    let assign = lower::assignment(target, at, value)
                        .map_err(|message| CompileError::new(Some(id), message).at(Some(at)))?;
                    self.code(&[assign], here)?;
                }
                return Ok(Vec::new());
            }
            FunctionKind::Code { body } => {
                let cut = self.probe_cut(id);
                let body = cut.as_deref().unwrap_or(body);
                self.at = self.text.add(body, "body", None);
                let (stmts, shape) = parse_block_shaped(&self.text.all, self.at.start as usize).map_err(|e| {
                    CompileError::new(Some(id), format!("parse error in code block: {}", e.message)).at(Some(e.span))
                })?;
                for ender in shape.unreachable {
                    self.warn(id, format!("nothing after `{ender}` in this block runs"));
                }
                let mut idle = Vec::new();
                idle_statements(&stmts, &mut idle);
                for span in idle {
                    let text = span.slice(&self.text.all);
                    self.warn_at(id, span, format!("the result of `{text}` is not used"));
                }
                self.code(&stmts, here)?;
                return Ok(Vec::new());
            }
            FunctionKind::Drop { cond } => {
                let cond = match cond.trim() {
                    "" => None,
                    _ => Some(self.parse(cond, "condition", None, id)?),
                };
                lower::Lowered::from(lower::drop(cond))
            }
            FunctionKind::Rename { pairs } => lower::Lowered::from(lower::rename(pairs, &spans)),
            FunctionKind::Remove { fields } => lower::Lowered::from(lower::remove(fields, &spans)),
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
                lower::parser(input, into, kind, declared, |n| self.held(n), &spans)
            }
            FunctionKind::Lookup(step) => {
                let table = self.tables.get(&step.table).and_then(|t| t.as_ref().ok());
                let fields = table.map_or(&[][..], |t| &t.fields);
                lower::lookup(step, fields, |n| self.held(n), &spans)
                    .map_err(|message| CompileError::new(Some(id), message))?
            }
            FunctionKind::Unroll {
                field,
                keep_parent_fields,
            } => lower::Lowered::from(vec![Stmt::Unroll {
                field: field.clone(),
                keep: *keep_parent_fields,
                span: self.at,
            }]),
        };
        // A step is the code it lowers to, compiled as code is.
        self.code(&lowered.body, here)?;
        self.parser = ParserStep::default();
        Ok(lowered.after)
    }

    /// Compiles the code `stmts`, with each function it calls written out in place.
    fn code(&mut self, stmts: &[Stmt], here: Here) -> Result<(), CompileError> {
        let Here { id, .. } = here;
        let stmts = crate::expr::inline::expand(stmts)
            .map_err(|e| CompileError::new(Some(id), e.message).at(Some(e.span.or(self.at))))?;
        self.code_block(&stmts, here)
    }

    /// What `name` already is, for `lower` to decide which declarations a step needs.
    fn held(&self, name: &str) -> lower::Held {
        match self.syms.node(name) {
            Some(Node::Leaf(slot)) if self.syms.free.contains(slot) => lower::Held::Key,
            Some(node) => lower::Held::Bound(node_type(&self.syms, node)),
            // `$` is the record, which the tree names `""`.
            None if name == tree::ROOT => lower::Held::Bound(node_type(&self.syms, &Node::Object(self.syms.record()))),
            None if self.value_type(name) != DataType::Null => lower::Held::Key,
            None => lower::Held::Free,
        }
    }
}

/// Tells each instruction what the last read of each slot allows: which dead slot it may reuse, whether its literal may
/// stay one value, and what an `Unroll` need not copy. A slot is dead after its last read. The runtime's own slots and
/// the slots of `tree` are read after the last instruction, so they are never dead. `__source.bytes` is the exception: an
/// `Unroll` need not copy it once no step reads it. No instruction reuses a slot that ingest fills.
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
    // The pipeline's mask as the last `Leave` out of it wrote it, which every instruction is under to the end.
    let left = plan.instrs.iter().flat_map(|instr| &instr.exits);
    let live = left.fold(
        SLOT_LIVE,
        |live, &(before, after)| if before == live { after } else { live },
    );
    let held = (plan.tree.slots().into_iter()).chain(plan.slot_layout.ids().take(crate::core::batch::PREFIX_SLOTS));
    for slot in held.chain([live]) {
        if Some(slot) != payload {
            last_read[slot] = n;
        }
    }

    // An unroll copies each slot it keeps to every row it makes, so it clears each one that nothing reads after it: the
    // array it takes apart, a parent field that left the record, a local the rest of the step leaves alone.
    for (i, instr) in plan.instrs.iter_mut().enumerate().take(n) {
        let out = instr.out;
        if let Op::Unroll { clear, .. } = &mut instr.op {
            for (s, &lr) in last_read.entries().take_while(|(s, _)| *s < out) {
                if lr <= i || lr == usize::MAX {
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

/// Calls `f` with each slot that `ir` reads, once for each read.
pub(crate) fn walk_slots(ir: &Ir, f: &mut impl FnMut(SlotId)) {
    walk(ir, &mut |ir| {
        if let IrKind::Field(slot) = ir.kind {
            f(slot);
        }
    });
}

/// Calls `f` with `ir` and with every expression in it.
pub(crate) fn walk(ir: &Ir, f: &mut impl FnMut(&Ir)) {
    f(ir);
    match &ir.kind {
        IrKind::Field(_) | IrKind::Literal(_) | IrKind::Regex(_) => {}
        IrKind::Binary { lhs, rhs, .. } => {
            walk(lhs, f);
            walk(rhs, f);
        }
        IrKind::Unary { operand, .. } => walk(operand, f),
        IrKind::Select { arms, else_ } => {
            for (cond, value) in arms {
                walk(cond, f);
                walk(value, f);
            }
            walk(else_, f);
        }
        IrKind::Call { args, .. } | IrKind::ObjectOp { args, .. } => args.iter().for_each(|a| walk(a, f)),
        IrKind::Index { base, index } => {
            walk(base, f);
            walk(index, f);
        }
        IrKind::Coerce { value, .. } | IrKind::Unclaimed(value) => walk(value, f),
        IrKind::SetElement { array, index, value } => {
            walk(array, f);
            walk(index, f);
            walk(value, f);
        }
        IrKind::Array(v) | IrKind::ConcatN(v) | IrKind::AndN(v) | IrKind::OrN(v) | IrKind::CoalesceN(v) => {
            v.iter().for_each(|x| walk(x, f))
        }
        IrKind::Object { fields, unclaimed } => {
            fields.iter().for_each(|(_, x)| walk(x, f));
            unclaimed.iter().for_each(|x| walk(x, f));
        }
        IrKind::Merge(layers) => layers.iter().flat_map(Layer::children).for_each(|x| walk(x, f)),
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
    use crate::plan::config::{
        DeclaredField, FunctionConfig, LookupSource, LookupStep, MatchKind, Multiplicity, PipelineConfig,
    };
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
            let text = |name: &str| crate::plan::config::DeclaredField {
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
            r#"Object.assign(__destination, { bloomFilters: ["a"] });"#,
            r#"if (a == "x") { Object.assign(__destination, { bloomFilters: ["a"] }); }"#,
            r#"__destination.table = "t"; Object.assign(__destination, { bloomFilters: ["a"] });"#,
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
                r#"__destination.columnDescriptions.a = "one"; Object.assign(__destination, { columnDescriptions: { source: { ip: "two" } } });"#,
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
            ("s", "$ := { n: n };", "is not a field"),
            ("s", "$ := { moved: s };", "is not a field"),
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

    /// A pass that changes the type of a field of the record is a compile error.
    #[test]
    fn a_pass_that_changes_the_record_is_refused() {
        let compiled = |passes| compile_steps(&code_pipeline("a = 1; b = 2;"), &SourceMeta::KAFKA, false, passes);
        assert!(compiled(|_| {}).is_ok());
        let refused = compiled(|plan| {
            let slot = plan.tree.leaf("b").expect("the record has `b`");
            plan.slot_layout[slot] = DataType::Str;
        });
        let why = "This is a bug in Smeltr, not a mistake in your pipeline. Please report it: an internal optimization \
                   changed the pipeline's record fields or types.";
        assert_eq!(refused.err().map(|e| e.message), Some(why.into()));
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
        let st = |key: &str, ty| DataType::Struct([(key.to_string(), ty)].into(), false);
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
        // A name twice, or an object after one of its fields, goes as if it were named once.
        assert_eq!(compiled(&["y", "y"], None).unwrap(), compiled(&["y"], None).unwrap());
        assert_eq!(compiled(&["o.a", "o"], None).unwrap(), compiled(&["o"], None).unwrap());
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
        // A merge writes a key that the code names, converted to its field's type.
        assert_eq!(
            warnings("n: i64 = 1; let v = json(_raw); Object.assign($, {n: v.n}); n = 2"),
            ["`n` is written again before anything reads it"]
        );
        // A record assigned over a field writes it, null where the record has no such key.
        assert_eq!(
            warnings("x = 1; $ = {y: 2}"),
            ["`x` is written again before anything reads it"]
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
        let field = |name: &str| crate::plan::config::DeclaredField {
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
        assert_eq!(plan.provenance.as_slice()[first].name(), "id");
        assert_eq!(plan.provenance[meta.source_slot(0)].name(), "__source.name");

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

        // The error in a text that ends in a `\` stops where the text ends.
        let regex = r"match(_raw, /a\";
        assert_eq!(only(&code_pipeline(regex)), (Some("body"), Some((12, 15))));
        assert_eq!(only(&code_pipeline(r#"x = `${"a\"#)), (Some("body"), Some((4, 10))));
        let error = compile(&eval_pipeline(&[("good", "1"), ("bad", regex)]), &SourceMeta::NONE).unwrap_err();
        assert_eq!((error.field, error.assignment_index), (Some("expr"), Some(1)));

        // A condition of the wrong type, and one that the inliner refuses.
        let Step::Function(f) = &mut filtered.body[0] else {
            unreachable!("code_pipeline holds one function")
        };
        f.filter = Some(" 1 + 1".into());
        assert_eq!(only(&filtered), (Some("filter"), Some((1, 6))));
        assert_eq!(drop("__inlx == 1"), (Some("condition"), Some((0, 6))));

        // A parse into a field that is no object, and a parse of one that is no text.
        let parser = |input: &str, into: &str| {
            let mut p = code_pipeline("out = 1;");
            let parser = FunctionKind::Parser {
                input: input.into(),
                into: into.into(),
                kind: ParserKind::Json { split_dots: false },
                declared: Vec::new(),
            };
            p.body
                .push(Step::Function(FunctionConfig::new(FunctionId::new(1), parser)));
            let error = compile(&p, &SourceMeta::KAFKA).unwrap_err();
            (error.field, error.span)
        };
        assert_eq!(parser("_raw", "out"), (Some("into"), Some(Span::new(0, 3))));
        assert_eq!(parser("out", "$"), (None, None));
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
        assert_eq!(
            (error.field, error.span),
            (Some("target"), Some(Span::new(0, 6))),
            "{}",
            error.message
        );
    }

    /// Each instruction of a GUI step has the place of the setting it carries out, or of all the step's settings where it
    /// carries out more than one. It never has a place in another step.
    #[test]
    fn a_steps_instructions_are_at_the_text_of_its_settings() {
        let declared = |name: &str, format: Option<&str>| DeclaredField {
            name: name.into(),
            ty: format.map_or(DataType::I64, |_| DataType::DateTime),
            time_source: format.map(|format| TimeSource::Format(format.into())),
        };
        let users = LookupTable {
            source: LookupSource::Inline {
                headers: ["id", "name", "team"].map(String::from).to_vec(),
                rows: Vec::new(),
            },
            fields: vec![declared("team", None)],
        };
        let lookup = LookupStep {
            input: "_raw".into(),
            into: "$".into(),
            table: "users".into(),
            match_kind: MatchKind::Exact,
            multiplicity: Multiplicity::Best,
            key_column: "id".into(),
            outputs: vec!["name".into(), "team".into()],
        };
        let eval = vec![("a".into(), "n + 1".into()), ("b".into(), "n + 2".into())];
        let pairs = vec![("n".into(), "a".into()), ("xs".into(), "b.c".into())];
        let fields = vec!["n".into(), "o.k".into()];
        let cases = [
            (
                None,
                FunctionKind::Eval { assignments: eval },
                vec!["target 0: a", "target 1: b"],
            ),
            (
                None,
                FunctionKind::Drop { cond: "n == 1".into() },
                vec!["condition: n == 1"],
            ),
            (
                Some("n > 3"),
                FunctionKind::Rename { pairs },
                vec!["filter: n > 3", "step: n xs"],
            ),
            (None, FunctionKind::Remove { fields }, vec!["fields 1: o.k"]),
            (
                None,
                FunctionKind::Unroll {
                    field: "xs".into(),
                    keep_parent_fields: true,
                },
                vec!["field: xs"],
            ),
            (
                None,
                FunctionKind::Parser {
                    input: "_raw".into(),
                    into: "$".into(),
                    kind: ParserKind::Json { split_dots: false },
                    declared: vec![declared("m", None), declared("t", Some("%Y"))],
                },
                vec!["input: _raw", "declared 1: t", "into: $"],
            ),
            (None, FunctionKind::Lookup(lookup), vec!["input: _raw"]),
        ];
        for (filter, kind, want) in cases {
            let mut step = FunctionConfig::new(FunctionId::new(1), kind.clone());
            step.filter = filter.map(Into::into);
            let mut p = code_pipeline("n = 1; xs = [1, 2]; o = json(_raw);");
            p.body.push(Step::Function(step));
            p.lookup_tables.insert("users".into(), Ok(users.clone()));
            let plan = compile(&p, &SourceMeta::KAFKA).unwrap_or_else(|e| panic!("{kind:?}: {e:?}"));
            let places = plan.instrs.iter().filter(|instr| instr.function == FunctionId::new(1));
            let mut places: Vec<String> = places
                .map(|instr| {
                    let text = instr.span.slice(&plan.text.all).replace('\n', " ");
                    match plan
                        .text
                        .setting(instr.span)
                        .map(|(setting, _)| (setting.field, setting.index))
                    {
                        Some((field, None)) => format!("{field}: {text}"),
                        Some((field, Some(index))) => format!("{field} {index}: {text}"),
                        None => format!("step: {text}"),
                    }
                })
                .collect();
            places.dedup();
            assert_eq!(places, want, "{kind:?}");
        }
    }

    /// Each key that a parse or a lookup reads at a declared type has the place of the key where the type is written: its
    /// entry in a GUI step, and its name in the type in code.
    #[test]
    fn a_declared_key_has_its_own_place() {
        let declared = |name: &str, ty| DeclaredField {
            name: name.into(),
            ty,
            time_source: None,
        };
        let users = LookupTable {
            source: LookupSource::Inline {
                headers: ["id", "age"].map(String::from).to_vec(),
                rows: Vec::new(),
            },
            fields: vec![declared("age", DataType::I64)],
        };
        let object = DataType::Struct([("c".to_string(), DataType::I64)].into(), false);
        let code = |body: &str| FunctionKind::Code { body: body.into() };
        let cases = [
            (
                FunctionKind::Parser {
                    input: "_raw".into(),
                    into: "$".into(),
                    kind: ParserKind::Json { split_dots: false },
                    declared: vec![declared("a.b", DataType::I64), declared("o", object)],
                },
                vec!["a.b at a.b", "o.c at o"],
            ),
            (
                FunctionKind::Lookup(LookupStep {
                    input: "_raw".into(),
                    into: "$".into(),
                    table: "users".into(),
                    match_kind: MatchKind::Exact,
                    multiplicity: Multiplicity::Best,
                    key_column: "id".into(),
                    outputs: vec!["age".into()],
                }),
                vec!["age at age"],
            ),
            (
                code(
                    r#"o = json(_raw) as {a: i64, b: {c: i64, "d.e": str, xs: array<{f: i64}>}, g.h: {i: i64}, ...};"#,
                ),
                vec!["a at a", "b.c at c", r#"b["d.e"] at "d.e""#, "b.xs at xs", "g.h.i at i"],
            ),
            // A field declared before the parse is converted by the merge, so it has the merge's place.
            (
                code("let t: {z: i64} = {z: 1}; n: i64; Object.assign($, json(_raw));"),
                vec!["n at Object.assign($, json(_raw))"],
            ),
            // No type names these keys. Code reads the first, and converts the second.
            (
                code("x = json(_raw, {splitDots: false}).a; y = json(_raw, {splitDots: false}).b as i64;"),
                vec!["a at _raw", "b at json(_raw, {splitDots: false}).b as i64"],
            ),
        ];
        for (kind, want) in cases {
            let mut p = code_pipeline("");
            p.body = vec![Step::Function(FunctionConfig::new(FunctionId::new(0), kind.clone()))];
            p.lookup_tables.insert("users".into(), Ok(users.clone()));
            let plan = compile(&p, &SourceMeta::KAFKA).unwrap_or_else(|e| panic!("{kind:?}: {e:?}"));
            let outputs = plan.instrs.iter().filter_map(|instr| match &instr.op {
                Op::Call { outputs, .. } => Some(outputs),
                _ => None,
            });
            // A record's own `_raw` may be one of the keys a parse into it finds.
            let places: Vec<String> = (outputs.flatten().filter(|o| o.name != "_raw"))
                .map(|o| format!("{} at {}", o.name, o.span.slice(&plan.text.all)))
                .collect();
            assert_eq!(places, want, "{kind:?}");
        }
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

//! Passes over a compiled plan. Each makes it cost less. None changes the plan's results, except that a pass may drop
//! the exception of a value that the code does not use.

use std::collections::{HashMap, HashSet};

use crate::core::column::DataType;
use crate::core::id::{SlotId, Slots};
use crate::expr::ast::{Span, Value};
use crate::expr::ir::{Ir, IrKind, Layer, key_read, rewrite};
use crate::ops::BinOp;
use crate::ops::stdfuncs::StdFunc;
use crate::plan::compile::{
    Accumulator, ArrayFold, Call, Fold, FoldOp, Instr, Loop, Op, Output, Plan, Use, auto_time, every_eval, every_instr,
    every_instr_mut, every_read,
};
use crate::plan::resolve::{Origin, SlotOrigin, new_slot, null_ir, select};
use crate::plan::tree::{self, Place, at_or_under};
use crate::plan::verify::verify;

/// Rewrites `plan` to run faster with the same results, except for the exceptions of values that the code does not use.
/// The verifier checks the plan after each pass.
pub(crate) fn optimize(plan: &mut Plan) {
    drop_unread(plan);
    verify(plan, "drop_unread");
    fold_loops(plan);
    verify(plan, "fold_loops");
    parse_into_columns(plan);
    verify(plan, "parse_into_columns");
    parse_into_types(plan);
    verify(plan, "parse_into_types");
    forward_copies(plan);
    verify(plan, "forward_copies");
}

/// Makes each read of a copy a read of what it copies, and each name bound to a copy a name of what it copies, then
/// drops the copies nothing reads. A slot is written once, so a copy and what it copies are the same value on every row
/// the copy is read on.
fn forward_copies(plan: &mut Plan) {
    let mut copies: HashMap<SlotId, SlotId> = HashMap::new();
    every_eval(&plan.instrs, &mut |ir, out| match ir.kind {
        IrKind::Field(slot) if plan.slot_layout[slot] == plan.slot_layout[out] => _ = copies.insert(out, slot),
        _ => {}
    });
    // A copy raises no exception, so no `Check` need come after it.
    every_instr_mut(&mut plan.instrs, &mut |instr| {
        if let Op::Check { covers } = &mut instr.op {
            covers.retain(|slot| !copies.contains_key(slot));
        }
    });
    let copied = |mut slot: SlotId| {
        while let Some(&from) = copies.get(&slot) {
            slot = from;
        }
        slot
    };
    plan.rename(&mut |used, slot| match used {
        Use::Read => copied(slot),
        _ => slot,
    });
    drop_unread(plan);
}

/// Drops each expression whose value nothing uses, and the value's exception with it. An exception in a `try` is used,
/// so there this drops only copies and merges, which raise none.
fn drop_unread(plan: &mut Plan) {
    let mut live = plan.held();
    let checked = checked(&plan.instrs);
    sweep(&mut plan.instrs, &checked, &mut live);
    every_instr_mut(&mut plan.instrs, &mut |instr| {
        if let Op::Check { covers } = &mut instr.op {
            covers.retain(|slot| live.contains(slot));
        }
    });
}

/// Drops what `drop_unread` drops from `instrs`. `live` is the set of slots used after them, and this adds the slots that
/// they use. It goes backwards, because an instruction reads only what an earlier one wrote.
fn sweep(instrs: &mut Vec<Instr>, checked: &HashSet<SlotId>, live: &mut HashSet<SlotId>) {
    for at in (0..instrs.len()).rev() {
        let instr = &mut instrs[at];
        if let Op::Eval { ir } = &instr.op
            && !live.contains(&instr.out)
            && (joins(ir) || !checked.contains(&instr.out))
        {
            instrs.remove(at);
            continue;
        }
        live.insert(instr.out);
        let covers = match &instr.op {
            Op::Check { covers } => &covers[..],
            _ => &[],
        };
        instr.uses(&mut |used, slot| {
            if matches!(used, Use::Read | Use::Take) && !covers.contains(slot) {
                live.insert(*slot);
            }
        });
        if let Some(body) = instr.body_mut() {
            sweep(body, checked, live);
        }
    }
}

/// Whether `ir` is a copy, or the merge of the values that paths left where they meet. Neither raises an exception.
fn joins(ir: &Ir) -> bool {
    let slot = |ir: &Ir| matches!(ir.kind, IrKind::Field(_));
    match &ir.kind {
        IrKind::Select { arms, else_ } => arms.iter().all(|(mask, side)| slot(mask) && slot(side)) && slot(else_),
        _ => slot(ir),
    }
}

/// `f` on `instrs` and on the body of each loop in them.
fn every_body(instrs: &mut Vec<Instr>, f: &mut impl FnMut(&mut Vec<Instr>)) {
    f(instrs);
    every_instr_mut(instrs, &mut |instr| instr.body_mut().into_iter().for_each(&mut *f));
}

/// What a `Check` covers: each slot an instruction writes in a `try`, where an exception it raises takes the row out.
fn checked(instrs: &[Instr]) -> HashSet<SlotId> {
    let mut checked = HashSet::new();
    every_instr(instrs, &mut |instr| {
        if let Op::Check { covers } = &instr.op {
            checked.extend(covers);
        }
    });
    checked
}

/// Runs each `for` whose trips do not depend on one another as one pass over every element (`Op::ArrayFold`).
fn fold_loops(plan: &mut Plan) {
    let checked = checked(&plan.instrs);
    let (layout, provenance) = (&mut plan.slot_layout, &mut plan.provenance);
    every_instr_mut(&mut plan.instrs, &mut |instr| {
        if let Op::Loop(l) = &mut instr.op
            && let Some((array, element_slot)) = l.array
            && let Some(folds) = (l.accumulators.iter())
                .map(|&held| fold_op(l, held, &checked, layout, provenance))
                .collect()
        {
            instr.op = Op::ArrayFold(ArrayFold {
                array,
                element_slot,
                folds,
                stay: l.stay,
                body: std::mem::take(&mut l.body),
                left: std::mem::take(&mut l.left),
            });
        }
    });
}

/// How the trips of `l` fold into `held`. `checked` is every slot a `Check` covers. `None` where the loop must run trip
/// by trip:
/// - a trip uses what the earlier trips left, other than to keep it, write over it or add to it in one way;
/// - a trip adds to a number twice;
/// - another accumulator ends with a value taken from this one;
/// - adding may raise an exception in a `try`, which ends the later trips.
fn fold_op(
    l: &Loop,
    held: Accumulator,
    checked: &HashSet<SlotId>,
    layout: &mut Slots<DataType>,
    provenance: &mut Slots<SlotOrigin>,
) -> Option<Fold> {
    // Each slot that has what the earlier trips left: whether this trip has changed it in that slot, and the expression
    // that says whether it did so by writing over it.
    let mut versions = HashMap::from([(held.start, (false, known(false)))]);
    let (mut op, mut merges) = (None, Vec::new());
    for instr in &l.body {
        let mut reads = Vec::new();
        instr.reads(&mut |slot| reads.extend(versions.contains_key(&slot).then_some(slot)));
        if reads.is_empty() || matches!(instr.op, Op::Check { .. }) {
            continue;
        }
        let Op::Eval { ir } = &instr.op else { return None };
        let is_version = |ir: &Ir| matches!(ir.kind, IrKind::Field(slot) if versions.contains_key(&slot));
        let changed = reads.iter().any(|slot| versions[slot].0);
        let (does, now) = match &ir.kind {
            IrKind::Field(slot) => (None, versions[slot].clone()),
            // Where paths meet, each condition is the mask of a region. The trip writes it, and it is still there after
            // the body. Any other condition may read a slot that is gone by then, or raise its exception again on the
            // wrong row.
            IrKind::Select { arms, else_ }
                if let sides = arms.iter().map(|(_, side)| side).chain([&**else_])
                    && let kept = sides.filter(|side| is_version(side)).count()
                    && kept == reads.len()
                    && arms.iter().all(|(mask, _)| matches!(mask.kind, IrKind::Field(_))) =>
            {
                let slot = new_slot(layout, provenance, None, DataType::Bool, Origin::Temp);
                merges.push((slot, written_by(arms, else_, &versions)));
                let written = Ir::new(DataType::Bool, Span::default(), IrKind::Field(slot));
                let writes = kept <= arms.len();
                (writes.then_some(FoldOp::Last), (changed || writes, written))
            }
            _ if reads.len() == 1 => (Some(added_to(&is_version, ir)?), (true, known(false))),
            _ => return None,
        };
        // A trip adds to a number once. A second sum would be computed without what the earlier trips left, so its
        // exception could differ from the loop's.
        let sums = ir.ty.is_numeric() && matches!(ir.kind, IrKind::Binary { .. });
        if sums && (changed || checked.contains(&instr.out)) || op.zip(does).is_some_and(|(was, does)| was != does) {
            return None;
        }
        op = does.or(op);
        versions.insert(instr.out, now);
    }
    let (op, merges) = match versions.get(&held.end) {
        None => (FoldOp::Last, Vec::new()),
        // The fold takes its last merge to be the one that the trip ends with. In a `try`, a merge that nothing uses may
        // come after that one.
        Some((_, written)) if op? == FoldOp::Last => {
            let end = merges
                .iter()
                .position(|(slot, _)| matches!(written.kind, IrKind::Field(at) if at == *slot))?;
            merges.truncate(end + 1);
            (FoldOp::Last, merges)
        }
        Some(_) => (op?, Vec::new()),
    };
    let escapes = (l.accumulators.iter()).any(|other| other.end != held.end && versions.contains_key(&other.end));
    // The fold can miss the exception of a sum that only some elements use. That is accepted, because the elements where
    // it is missed do not use the sum.
    (!escapes).then_some(Fold { op, held, merges })
}

/// Whether the side that a merge takes was written in the trip. The answer is the same merge, given for each side
/// whether it was written in place of its value. A side that is not a version of the accumulator is a value that the
/// trip wrote.
fn written_by(arms: &[(Ir, Ir)], else_: &Ir, versions: &HashMap<SlotId, (bool, Ir)>) -> Ir {
    let written = |side: &Ir| match side.kind {
        IrKind::Field(slot) if let Some((_, written)) = versions.get(&slot) => written.clone(),
        _ => known(true),
    };
    let arms = arms.iter().map(|(mask, side)| (mask.clone(), written(side)));
    select(arms.collect(), written(else_))
}

/// The same answer on every row.
fn known(answer: bool) -> Ir {
    Ir::new(DataType::Bool, Span::default(), IrKind::Literal(Value::Bool(answer)))
}

/// How `ir` adds to the accumulator version it reads. It reads only one, which `is_version` selects. `None` where no
/// kernel folds `ir`.
fn added_to(is_version: &impl Fn(&Ir) -> bool, ir: &Ir) -> Option<FoldOp> {
    let text = matches!(ir.ty, DataType::Str | DataType::Bytes);
    let number = ir.ty.is_numeric();
    match &ir.kind {
        // Text does not commute: `s = x + s` prepends.
        IrKind::Binary {
            op: BinOp::Add, lhs, ..
        } if is_version(lhs) && (number || text) => Some(FoldOp::Add),
        IrKind::ConcatN(parts) if text && is_version(&parts[0]) => Some(FoldOp::Add),
        IrKind::Binary {
            op: BinOp::Mul,
            lhs,
            rhs,
        } if number && (is_version(lhs) || is_version(rhs)) => Some(FoldOp::Mul),
        IrKind::Call {
            func: StdFunc::Push,
            args,
        } if is_version(&args[0]) => Some(FoldOp::Push),
        _ => None,
    }
}

/// How many times each slot is read, the record's own reads included.
fn read_counts(plan: &Plan) -> HashMap<SlotId, usize> {
    let mut reads: HashMap<SlotId, usize> = HashMap::new();
    let mut read = |s: SlotId| *reads.entry(s).or_default() += 1;
    every_read(&plan.instrs, &mut read);
    plan.tree.slots().into_iter().for_each(read);
    reads
}

/// `f` applied to every expression in `instrs`, inside loops too.
fn every_ir(instrs: &mut [Instr], f: &mut impl FnMut(Ir) -> Ir) {
    every_instr_mut(instrs, &mut |instr| {
        if let Op::Eval { ir } = &mut instr.op {
            let null = null_ir(DataType::Null, ir.span);
            *ir = rewrite(std::mem::replace(ir, null), f);
        }
    });
}

/// What reads the unclaimed fields in a slot, other than by one key.
#[derive(Default)]
struct WholeReads {
    /// The slots of unclaimed fields that take every key of it, on some rows or on all.
    into: Vec<SlotId>,
    /// The record's objects that have it.
    objects: Vec<String>,
}

/// Every slot of unclaimed fields that `ir` gives whole.
fn gives_whole(ir: &Ir, f: &mut impl FnMut(SlotId)) {
    match &ir.kind {
        IrKind::Field(slot) => f(*slot),
        IrKind::Select { arms, else_ } => {
            let values = arms.iter().map(|(_, value)| value).chain([&**else_]);
            values.for_each(|ir| gives_whole(ir, f));
        }
        IrKind::Merge(layers) => (layers.iter()).for_each(|layer| match layer {
            Layer::Spread(ir) => gives_whole(ir, f),
            Layer::Key(..) => {}
        }),
        _ => {}
    }
}

/// Gives a parse an output for each key that code reads by its name from the parse's unclaimed fields, where each object
/// that takes those fields whole has a field of its own at the key. The parse then leaves the key out of them, and drops
/// them where nothing takes them.
fn parse_into_columns(plan: &mut Plan) {
    let mut keys: HashMap<SlotId, Vec<String>> = HashMap::new();
    every_ir(&mut plan.instrs, &mut |ir| {
        if let Some((slot, key)) = key_read(&ir) {
            keys.entry(slot).or_default().push(key.to_string());
        }
        ir
    });
    let mut whole: HashMap<SlotId, WholeReads> = HashMap::new();
    every_eval(&plan.instrs, &mut |ir, out| {
        gives_whole(ir, &mut |slot| whole.entry(slot).or_default().into.push(out))
    });
    for (place, slot) in plan.tree.leaves() {
        if let Place::Unclaimed(object) = place {
            whole.entry(slot).or_default().objects.push(object);
        }
    }
    let reads = read_counts(plan);
    // Whether no reader of `slot` finds `key` there, but those that read it by its name.
    let unseen = |slot: SlotId, key: &str| {
        let mut slots = vec![slot];
        let mut at = 0;
        while let Some(&slot) = slots.get(at) {
            let named = keys.get(&slot).map_or(&[][..], Vec::as_slice);
            let (into, objects) = whole.get(&slot).map_or((&[][..], &[][..]), |w| (&w.into, &w.objects));
            let known = reads.get(&slot).copied().unwrap_or_default() == named.len() + into.len() + objects.len();
            let hidden = |object: &String| plan.tree.object(object).is_some_and(|o| o.fields.contains_key(key));
            if !known || !objects.iter().all(hidden) || at > 0 && named.iter().any(|n| n == key) {
                return false;
            }
            for &taker in into {
                if !slots.contains(&taker) {
                    slots.push(taker);
                }
            }
            at += 1;
        }
        true
    };
    let mut own: HashMap<SlotId, Vec<String>> = (keys.iter())
        .map(|(&slot, keys)| (slot, keys.iter().filter(|key| unseen(slot, key)).cloned().collect()))
        .collect();
    let taken_whole = |slot| whole.contains_key(&slot);

    let mut columns: HashMap<(SlotId, String), SlotId> = HashMap::new();
    every_parse(&mut plan.instrs, &mut |instrs, at| {
        let Instr { function, span, .. } = instrs[at];
        let Op::Call {
            outputs,
            call: Call::Parse { objects, .. },
            ..
        } = &mut instrs[at].op
        else {
            return;
        };
        let names: Vec<String> = (outputs.iter().map(|o| &o.name))
            .chain(objects.iter().map(|o| &o.name))
            .cloned()
            .collect();
        for object in objects.iter_mut().filter(|o| !o.closed && o.schema.is_none()) {
            let mut read = own.remove(&object.out).unwrap_or_default();
            read.sort();
            read.dedup();
            let named: Vec<String> = read.iter().map(|key| tree::child(&object.name, key)).collect();
            if read.is_empty() || names.iter().any(|n| named.iter().any(|key| at_or_under(n, key))) {
                continue;
            }
            object.closed = !taken_whole(object.out);
            for (key, name) in read.into_iter().zip(named) {
                let ty = DataType::Variant;
                let above = plan.provenance[object.out].place.as_ref().map_or("", Place::name);
                let place = Some(tree::child(above, &key).into());
                let origin = Origin::Function(function);
                let slot = new_slot(&mut plan.slot_layout, &mut plan.provenance, place, ty.clone(), origin);
                outputs.push(Output {
                    span,
                    name,
                    slot,
                    ty,
                    time_source: None,
                    unclaimed: true,
                });
                columns.insert((object.out, key), slot);
            }
        }
    });
    every_ir(&mut plan.instrs, &mut |ir| {
        let column = key_read(&ir).and_then(|(slot, key)| columns.get(&(slot, key.to_string())));
        match column {
            Some(&column) => Ir::new(DataType::Variant, ir.span, IrKind::Field(column)),
            None => ir,
        }
    });
}

/// Gives each output of `parse_into_columns` the type code converts it to, where one conversion is all that reads it
/// and runs on every row the parse read. The parse then raises the exception the conversion would have.
fn parse_into_types(plan: &mut Plan) {
    let (reads, checked) = (read_counts(plan), checked(&plan.instrs));
    let Plan {
        instrs,
        slot_layout,
        provenance,
        ..
    } = plan;
    every_parse(instrs, &mut |instrs, at| {
        // An exception the parse raises there stops the row before its keys are converted.
        if checked.contains(&instrs[at].out) {
            return;
        }
        let (parse, after) = instrs[at..].split_first_mut().expect("it is at `at`");
        let guard = parse.guard;
        let Op::Call { outputs, .. } = &mut parse.op else {
            return;
        };
        for instr in after {
            let Op::Eval { ir } = &mut instr.op else {
                match instr.op {
                    Op::Call { .. } => continue,
                    _ => break,
                }
            };
            if instr.function != parse.function || instr.guard != guard {
                break;
            }
            for output in outputs
                .iter_mut()
                .filter(|o| o.unclaimed && reads.get(&o.slot) == Some(&1))
            {
                let Some(conversion) = conversion_on_every_row(ir, output.slot) else {
                    continue;
                };
                let IrKind::Coerce { to, .. } = &conversion.kind else {
                    continue;
                };
                output.time_source = auto_time(to);
                output.ty = to.clone();
                output.span = conversion.span.or(instr.span);
                slot_layout[output.slot] = to.clone();
                // The exception names what the instruction writes, as the conversion's did.
                provenance[output.slot].place = provenance[instr.out].place.clone();
                provenance[output.slot].ty = to.clone();
                conversion.kind = IrKind::Field(output.slot);
            }
        }
    });
}

/// Calls `f` for each parse in `instrs`, inside loops too, with the instructions it is among and its position there.
fn every_parse(instrs: &mut Vec<Instr>, f: &mut impl FnMut(&mut [Instr], usize)) {
    every_body(instrs, &mut |instrs| {
        for at in 0..instrs.len() {
            // Where keys split at their dots, two keys may give one output's name, and the unclaimed fields join them.
            if matches!(&instrs[at].op, Op::Call { call: Call::Parse { kind, .. }, .. } if !kind.split_dots()) {
                f(instrs, at);
            }
        }
    });
}

/// The part of `ir` that converts `column` to a type a parse reads, where `ir` runs it on every row it runs on.
fn conversion_on_every_row(ir: &mut Ir, column: SlotId) -> Option<&mut Ir> {
    if let IrKind::Coerce { to, value, .. } = &ir.kind
        && matches!(value.kind, IrKind::Field(s) if s == column)
    {
        let scalar = matches!(
            to,
            DataType::Str | DataType::I64 | DataType::F64 | DataType::Bool | DataType::DateTime
        );
        return scalar.then_some(ir);
    }
    let find = |ir| conversion_on_every_row(ir, column);
    match &mut ir.kind {
        IrKind::Binary {
            op: BinOp::And | BinOp::Or | BinOp::Coalesce,
            ..
        } => None,
        IrKind::Binary { lhs, rhs, .. } => find(lhs).or_else(|| find(rhs)),
        IrKind::Unary { operand, .. } => find(operand),
        IrKind::Coerce { value, .. } => find(value),
        IrKind::Call { args, .. } => args.iter_mut().find_map(find),
        IrKind::ConcatN(parts) => parts.iter_mut().find_map(find),
        // The rest of a coalesce runs only on the rows where its first is null.
        IrKind::CoalesceN(parts) => parts.first_mut().and_then(find),
        _ => None,
    }
}

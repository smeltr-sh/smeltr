//! Passes over a compiled plan. Each makes it cost less, and none changes what it gives.

use std::collections::HashMap;

use crate::core::column::DataType;
use crate::core::id::{SlotId, Slots};
use crate::expr::ast::{Region, Value};
use crate::expr::ir::{Ir, IrKind, Layer, map_children};
use crate::ops::BinOp;
use crate::ops::stdfuncs::StdFunc;
use crate::plan::compile::{
    ArrayFold, Call, Fold, FoldOp, Instr, Loop, Op, Output, Plan, auto_time, every_read, guard_ir, is_true, negate,
    walk_slots,
};
use crate::plan::resolve::{Origin, SlotOrigin, blend, coerce_ir};
use crate::plan::tree::{self, Place, at_or_under};
use crate::plan::verify::verify;

/// Rewrites `plan` to run faster with the same results. The verifier checks the plan after each pass.
pub(super) fn optimize(plan: &mut Plan) {
    fold_loops(&mut plan.instrs, &mut plan.slot_layout, &mut plan.provenance);
    verify(plan, "fold_loops");
    parse_into_columns(plan);
    verify(plan, "parse_into_columns");
    parse_into_types(plan);
    verify(plan, "parse_into_types");
}

/// Runs each `for` whose trips do not depend on one another as one pass over every element (`Op::ArrayFold`).
fn fold_loops(instrs: &mut [Instr], layout: &mut Slots<DataType>, provenance: &mut Slots<SlotOrigin>) {
    for instr in instrs {
        if let Op::Loop(l) = &mut instr.op {
            fold_loops(&mut l.body, layout, provenance);
            if let Some(fold) = fold_loop(l, layout, provenance) {
                instr.op = Op::ArrayFold(fold);
            }
        }
    }
}

/// What a trip has made of an accumulator so far: `value`, on the elements where `ran` is true, every element without
/// it, is what `op` adds to `seed`, what the trips before left.
#[derive(Clone, Copy)]
struct Added {
    seed: SlotId,
    op: FoldOp,
    value: SlotId,
    ran: Option<SlotId>,
}

/// `l` as one pass. `None` where a row can leave it early, or where a trip uses what the trips before it left other than
/// to add its own value to it.
fn fold_loop(l: &Loop, layout: &mut Slots<DataType>, provenance: &mut Slots<SlotOrigin>) -> Option<ArrayFold> {
    let (array, element_slot) = l.array?;
    if l.stay.is_some() {
        return None;
    }
    // Each slot that holds an accumulator: as the trip began, or with what the trip added.
    let mut held: HashMap<SlotId, Option<Added>> = l.accumulators.iter().map(|&(before, _)| (before, None)).collect();
    let mut body = Vec::new();
    for instr in &l.body {
        let mut read = None;
        instr.reads(&mut |s| read = read.or(held.contains_key(&s).then_some(s)));
        let seed = match read {
            Some(read) => held[&read].map_or(read, |added| added.seed),
            None => match l.accumulators.iter().find(|&&(_, after)| after == instr.out) {
                Some(&(before, _)) => before,
                None => {
                    body.push(instr.clone());
                    continue;
                }
            },
        };
        let Op::Eval { ir } = &instr.op else { return None };
        let as_began = |ir: &Ir| matches!(ir.kind, IrKind::Field(s) if s == seed);
        let (cond, ir) = match &ir.kind {
            IrKind::Ternary { cond, then, else_ } if as_began(else_) => (Some((**cond).clone()), &**then),
            IrKind::Ternary { cond, then, else_ } if as_began(then) => {
                (Some(negate(is_true((**cond).clone()))), &**else_)
            }
            _ => (None, ir),
        };
        // Named for the accumulator, so what the value notes names it.
        let place = provenance[instr.out].place.clone();
        let mut eval = |ir: Ir, place| {
            let ty = ir.ty.clone();
            let slot = new_slot(layout, provenance, place, ty.clone(), Origin::Function(instr.function));
            body.push(Instr::new(Op::Eval { ir }, slot, ty, instr.guard, instr.function));
            slot
        };
        let added = match ir.kind {
            IrKind::Field(s) if let Some(Some(added)) = held.get(&s) => {
                let ran = cond.map(|cond| eval(guard_ir(added.ran, cond), None));
                (added.seed == seed).then_some(Added {
                    ran: ran.or(added.ran),
                    ..*added
                })?
            }
            _ => {
                let (op, value) = added_to(seed, ir)?;
                let mut crosses = false;
                for ir in cond.iter().chain([&value]) {
                    walk_slots(ir, &mut |s| crosses |= held.contains_key(&s));
                }
                if crosses {
                    return None;
                }
                let ran = cond.map(|cond| eval(guard_ir(None, cond), None));
                let value = match ran {
                    Some(ran) => {
                        let ran = Ir::new(DataType::Bool, value.span, IrKind::Field(ran));
                        let none = Ir::new(value.ty.clone(), value.span, IrKind::Literal(Value::Null));
                        blend(Some(ran), value, none)
                    }
                    None => value,
                };
                let value = eval(value, place);
                Added { seed, op, value, ran }
            }
        };
        held.insert(instr.out, Some(added));
    }
    let folds = l.accumulators.iter().map(|&(seed, out)| {
        let Added { op, value, ran, .. } = held.get(&out).copied().flatten().filter(|added| added.seed == seed)?;
        Some(Fold {
            op,
            seed,
            value,
            ran,
            out,
        })
    });
    Some(ArrayFold {
        array,
        element_slot,
        folds: folds.collect::<Option<_>>()?,
        body,
    })
}

/// What `ir` adds to the accumulator in slot `held`, and how. `None` where no kernel folds it. A value that reads `held`
/// again is given as it is, for the caller to refuse.
fn added_to(held: SlotId, ir: &Ir) -> Option<(FoldOp, Ir)> {
    let is_held = |ir: &Ir| matches!(ir.kind, IrKind::Field(s) if s == held);
    let joined = |parts: &[Ir], join: fn(Vec<Ir>) -> IrKind| match parts {
        [part] => part.clone(),
        parts => Ir::new(ir.ty.clone(), ir.span, join(parts.to_vec())),
    };
    let text = matches!(ir.ty, DataType::Str | DataType::Bytes);
    let number = ir.ty.is_numeric();
    let (op, value) = match &ir.kind {
        // Text does not commute: `s = x + s` prepends.
        IrKind::Binary {
            op: BinOp::Add,
            lhs,
            rhs,
        } if is_held(lhs) && (number || text) => (FoldOp::Add, (**rhs).clone()),
        IrKind::ConcatN(parts) if text && is_held(&parts[0]) => (FoldOp::Add, joined(&parts[1..], IrKind::ConcatN)),
        IrKind::Binary {
            op: BinOp::Mul,
            lhs,
            rhs,
        } if number && is_held(lhs) => (FoldOp::Mul, (**rhs).clone()),
        IrKind::Binary {
            op: BinOp::Mul,
            lhs,
            rhs,
        } if number && is_held(rhs) => (FoldOp::Mul, (**lhs).clone()),
        // `held && e` runs `e` only while `held` is true, which a fold cannot know.
        IrKind::AndN(parts)
            if let [rest @ .., last] = &parts[..]
                && is_held(last) =>
        {
            (FoldOp::And, joined(rest, IrKind::AndN))
        }
        IrKind::OrN(parts)
            if let [rest @ .., last] = &parts[..]
                && is_held(last) =>
        {
            (FoldOp::Or, joined(rest, IrKind::OrN))
        }
        IrKind::Call {
            func: StdFunc::Push,
            args,
        } if is_held(&args[0]) => {
            let DataType::Array(element) = &ir.ty else { return None };
            (FoldOp::Push, coerce_ir(args[1].clone(), element, None, ir.span).ok()?)
        }
        _ if matches!(ir.ty, DataType::Struct(..)) => return None,
        _ => (FoldOp::Last, ir.clone()),
    };
    Some((op, value))
}

/// A fresh slot of type `ty` for a value of `place`, or of none.
fn new_slot(
    layout: &mut Slots<DataType>,
    provenance: &mut Slots<SlotOrigin>,
    place: Option<Place>,
    ty: DataType,
    origin: Origin,
) -> SlotId {
    let slot = layout.push(ty.clone());
    provenance.push(SlotOrigin {
        slot,
        place,
        ty,
        origin,
    });
    slot
}

/// How many times each slot is read, the record's own reads included.
fn read_counts(plan: &Plan) -> HashMap<SlotId, usize> {
    let mut reads: HashMap<SlotId, usize> = HashMap::new();
    let mut read = |s: SlotId| *reads.entry(s).or_default() += 1;
    every_read(&plan.instrs, &mut read);
    plan.tree.slots().into_iter().for_each(read);
    reads
}

/// The slot and the key of a read of one key, by its name, from the variant or the unclaimed fields in a slot.
fn key_read(ir: &Ir) -> Option<(SlotId, &str)> {
    let IrKind::Index { base, index } = &ir.kind else {
        return None;
    };
    match (&base.kind, &index.kind) {
        (IrKind::Field(slot), IrKind::Literal(Value::Str(key))) if base.ty == DataType::Variant => Some((*slot, key)),
        _ => None,
    }
}

/// `ir` with `f` applied to it and then to each part of what `f` gives.
fn rewrite(ir: Ir, f: &mut impl FnMut(Ir) -> Ir) -> Ir {
    let ir = f(ir);
    Ir {
        kind: map_children(ir.kind, &mut |part| rewrite(part, f)),
        ..ir
    }
}

/// `f` applied to every expression in `instrs`, inside loops too.
fn every_ir(instrs: &mut [Instr], f: &mut impl FnMut(Ir) -> Ir) {
    for instr in instrs {
        match &mut instr.op {
            Op::Eval { ir } | Op::Begin { mask: Some(ir), .. } => {
                let null = Ir::new(DataType::Null, ir.span, IrKind::Literal(Value::Null));
                *ir = rewrite(std::mem::replace(ir, null), f);
            }
            Op::Loop(Loop { body, .. }) | Op::ArrayFold(ArrayFold { body, .. }) => every_ir(body, f),
            _ => {}
        }
    }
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
        IrKind::Ternary { then, else_, .. } => [then, else_].into_iter().for_each(|ir| gives_whole(ir, f)),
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
    for (object, slot) in plan.tree.unclaimed_slots() {
        whole.entry(slot).or_default().objects.push(object);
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
    every_parse(&mut plan.instrs, &mut Vec::new(), &mut |instrs, at, _| {
        let function = instrs[at].function;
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
                let place = Some(Place::Leaf(tree::child(above, &key)));
                let origin = Origin::Function(function);
                let slot = new_slot(&mut plan.slot_layout, &mut plan.provenance, place, ty.clone(), origin);
                outputs.push(Output {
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

/// Calls `f` for each expression that `instrs` compute, inside loops too, with the slot it fills.
fn every_eval(instrs: &[Instr], f: &mut impl FnMut(&Ir, SlotId)) {
    for instr in instrs {
        match &instr.op {
            Op::Eval { ir } => f(ir, instr.out),
            Op::Loop(Loop { body, .. }) | Op::ArrayFold(ArrayFold { body, .. }) => every_eval(body, f),
            _ => {}
        }
    }
}

/// Gives each output of `parse_into_columns` the type code converts it to, where one conversion is all that reads it
/// and runs on every row the parse read. The parse then raises the exception the conversion would have.
fn parse_into_types(plan: &mut Plan) {
    let reads = read_counts(plan);
    let Plan {
        instrs,
        slot_layout,
        provenance,
        ..
    } = plan;
    every_parse(instrs, &mut Vec::new(), &mut |instrs, at, in_try| {
        // An exception the parse raises there stops the row before its keys are converted.
        if in_try {
            return;
        }
        let (parse, after) = instrs[at..].split_first_mut().expect("it is at `at`");
        let Op::Call { guard, outputs, .. } = &mut parse.op else {
            return;
        };
        for instr in after {
            let Op::Eval { ir } = &mut instr.op else {
                match instr.op {
                    Op::Call { .. } => continue,
                    _ => break,
                }
            };
            if instr.function != parse.function || instr.guard != *guard {
                break;
            }
            for output in outputs
                .iter_mut()
                .filter(|o| o.unclaimed && reads.get(&o.slot) == Some(&1))
            {
                let Some(conversion) = conversion_on_every_row(ir, *guard, output.slot) else {
                    continue;
                };
                let IrKind::Coerce { to, time, .. } = &conversion.kind else {
                    continue;
                };
                output.time_source = time.clone().or_else(|| auto_time(to));
                output.ty = to.clone();
                slot_layout[output.slot] = to.clone();
                // The exception names what the instruction writes, as the conversion's did.
                provenance[output.slot].place = provenance[instr.out].place.clone();
                provenance[output.slot].ty = to.clone();
                conversion.kind = IrKind::Field(output.slot);
            }
        }
    });
}

/// Calls `f` for each parse in `instrs`, inside loops too, with the instructions it is among, its position there, and
/// whether it is in a `try`. `tries` are the masks of the `try`s around `instrs`.
fn every_parse(instrs: &mut [Instr], tries: &mut Vec<SlotId>, f: &mut impl FnMut(&mut [Instr], usize, bool)) {
    for at in 0..instrs.len() {
        let out = instrs[at].out;
        match &mut instrs[at].op {
            Op::Begin {
                region: Region::Try { .. },
                ..
            } => tries.push(out),
            Op::End { mask } => tries.retain(|open| open != mask),
            Op::Loop(Loop { body, .. }) | Op::ArrayFold(ArrayFold { body, .. }) => every_parse(body, tries, f),
            // Where keys split at their dots, two keys may give one output's name, and the unclaimed fields join them.
            Op::Call {
                call: Call::Parse { kind, .. },
                ..
            } if !kind.split_dots() => f(instrs, at, !tries.is_empty()),
            _ => {}
        }
    }
}

/// The part of `ir` that converts `column` to a type a parse reads, where `ir` runs it on every row in `guard`.
fn conversion_on_every_row(ir: &mut Ir, guard: Option<SlotId>, column: SlotId) -> Option<&mut Ir> {
    if let IrKind::Coerce { to, value, .. } = &ir.kind
        && matches!(value.kind, IrKind::Field(s) if s == column)
    {
        let scalar = matches!(
            to,
            DataType::Str | DataType::I64 | DataType::F64 | DataType::Bool | DataType::DateTime
        );
        return scalar.then_some(ir);
    }
    let find = |ir| conversion_on_every_row(ir, guard, column);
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
        IrKind::Ternary { cond, then, .. } if matches!(cond.kind, IrKind::Field(c) if Some(c) == guard) => find(then),
        _ => None,
    }
}

//! Passes over a compiled plan. Each makes it cost less, and none changes what it gives.

use std::collections::HashMap;

use crate::core::column::DataType;
use crate::core::id::{SlotId, Slots};
use crate::expr::ast::Region;
use crate::expr::ir::{Ir, IrKind, Layer, key_read, map_children};
use crate::ops::BinOp;
use crate::ops::stdfuncs::StdFunc;
use crate::plan::compile::{
    ArrayFold, Call, Fold, FoldOp, Instr, Loop, Op, Output, Plan, auto_time, every_eval, every_read,
};
use crate::plan::resolve::{Origin, SlotOrigin, coerce_ir, new_slot, null_ir};
use crate::plan::tree::{self, Node, at_or_under};
use crate::plan::verify::verify;

/// Rewrites `plan` to run faster with the same results. The verifier checks the plan after each pass.
pub(crate) fn optimize(plan: &mut Plan) {
    fold_loops(&mut plan.instrs, false, &mut plan.slot_layout, &mut plan.provenance);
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
    // A slot is one value wherever it is read, but for these. A slot a loop carries is the trip's value inside the loop
    // and the row's outside it. An unroll releases a slot by its name.
    let mut placed: Vec<SlotId> = Vec::new();
    every_body(&mut plan.instrs, &mut |instrs| {
        for instr in instrs {
            match &instr.op {
                Op::Loop(l) => placed.extend(l.accumulators.iter().flat_map(|&(before, after)| [before, after])),
                Op::Unroll { clear, .. } => placed.extend(clear),
                _ => {}
            }
        }
    });
    copies.retain(|copy, from| !placed.contains(copy) && !placed.contains(from));
    let copied = |mut slot: SlotId| {
        while let Some(&from) = copies.get(&slot) {
            slot = from;
        }
        slot
    };
    every_ir(&mut plan.instrs, &mut |ir| match ir.kind {
        IrKind::Field(slot) => Ir {
            kind: IrKind::Field(copied(slot)),
            ..ir
        },
        _ => ir,
    });
    let Plan {
        tree,
        steps,
        placement_slots,
        id_out_slot,
        table_description_slot,
        column_list_slots,
        ..
    } = plan;
    let trees = steps
        .iter_mut()
        .flat_map(|(_, before, after)| [&mut before.tree, after]);
    for tree in trees.chain([tree]) {
        for (name, slot) in tree.leaves() {
            tree.put(&name, Node::Leaf(copied(slot)));
        }
    }
    let named = placement_slots
        .iter_mut()
        .chain(column_list_slots)
        .chain([id_out_slot, table_description_slot]);
    named.flatten().for_each(|slot| *slot = copied(*slot));
    // A copy raises no exception, so no `Check` need come after it.
    every_body(&mut plan.instrs, &mut |instrs| {
        for instr in instrs {
            if let Op::Check { covers } = &mut instr.op {
                covers.retain(|slot| !copies.contains_key(slot));
            }
        }
    });
    let reads = read_counts(plan);
    every_body(&mut plan.instrs, &mut |instrs| {
        instrs.retain(|i| !copies.contains_key(&i.out) || reads.contains_key(&i.out))
    });
}

/// `f` on `instrs` and on the body of each loop in them.
fn every_body(instrs: &mut Vec<Instr>, f: &mut impl FnMut(&mut Vec<Instr>)) {
    f(instrs);
    for instr in instrs {
        if let Op::Loop(Loop { body, .. }) | Op::ArrayFold(ArrayFold { body, .. }) = &mut instr.op {
            every_body(body, f);
        }
    }
}

/// Runs each `for` whose trips do not depend on one another as one pass over every element (`Op::ArrayFold`). `in_try`
/// says that `instrs` run in a `try`.
fn fold_loops(instrs: &mut [Instr], in_try: bool, layout: &mut Slots<DataType>, provenance: &mut Slots<SlotOrigin>) {
    // For each region open, whether it is a `try`. The first is what is around `instrs`.
    let mut open = vec![in_try];
    for instr in instrs {
        match &mut instr.op {
            Op::Begin { region, .. } => open.push(matches!(region, Region::Try { .. })),
            Op::End { .. } => _ = open.pop(),
            Op::Loop(l) => {
                let in_try = open.contains(&true);
                fold_loops(&mut l.body, in_try, layout, provenance);
                if let Some(fold) = fold_loop(l, in_try, layout, provenance) {
                    instr.op = Op::ArrayFold(fold);
                }
            }
            _ => {}
        }
    }
}

/// `l` as one pass: each write to an accumulator, with its mask, in order. `None` where a trip uses what the trips before
/// it left other than to add to it, or where adding may raise an exception in a `try`, which ends the trips after it.
/// `in_try` says that `l` is in one.
fn fold_loop(
    l: &Loop,
    in_try: bool,
    layout: &mut Slots<DataType>,
    provenance: &mut Slots<SlotOrigin>,
) -> Option<ArrayFold> {
    let (array, element_slot) = l.array?;
    // The accumulator that each place is, and the one that each slot holds a version of. A local that copies a version
    // holds it until the next write, and its entry says how many writes were before it.
    let (mut named, mut held) = (HashMap::new(), HashMap::new());
    for (at, &(seed, out)) in l.accumulators.iter().enumerate() {
        named.insert(provenance[out].place.clone()?, at);
        held.insert(seed, (at, None));
    }
    let mut writes = vec![Vec::new(); l.accumulators.len()];
    let mut body = Vec::new();
    let mut open = vec![in_try];
    for instr in &l.body {
        match &instr.op {
            Op::Begin { region, .. } => open.push(matches!(region, Region::Try { .. })),
            Op::End { .. } => _ = open.pop(),
            _ => {}
        }
        let SlotOrigin { place, origin, .. } = provenance[instr.out].clone();
        let at = place.as_ref().and_then(|place| named.get(place).copied());
        let version = |ir: &Ir| match ir.kind {
            IrKind::Field(slot) => held.get(&slot).copied(),
            _ => None,
        };
        let current = |ir: &Ir| version(ir).filter(|&(at, before)| before.is_none_or(|n| n == writes[at].len()));
        let is_held = |ir: &Ir| at.is_some() && current(ir).map(|(at, _)| at) == at;
        match (&instr.op, at) {
            (Op::Eval { ir }, None) if let Some((of, _)) = current(ir) => {
                held.insert(instr.out, (of, Some(writes[of].len())));
            }
            // Paths meet, and the masks already tell which writes each element took.
            (Op::Eval { ir }, Some(at)) if picks(ir, &is_held) => _ = held.insert(instr.out, (at, None)),
            (Op::Eval { ir }, Some(at)) if matches!(origin, Origin::Function(_)) => {
                let (op, value) = added_to(&is_held, ir)?;
                let may_raise = value.ty.is_numeric() && matches!(op, FoldOp::Add | FoldOp::Mul);
                if may_raise && open.contains(&true) {
                    return None;
                }
                let (mask, ty) = (instr.guard?, value.ty.clone());
                let slot = new_slot(layout, provenance, place, ty.clone(), origin.clone());
                body.push(Instr::new(Op::Eval { ir: value }, slot, ty, instr.guard, instr.function));
                writes[at].push((op, slot, mask));
                held.insert(instr.out, (at, None));
            }
            _ => body.push(instr.clone()),
        }
    }
    let mut crosses = false;
    every_read(&body, &mut |s| crosses |= held.contains_key(&s));
    if crosses {
        return None;
    }
    let folds = l.accumulators.iter().zip(writes).map(|(&(seed, out), writes)| {
        let &(op, ..) = writes.first()?;
        let writes = writes
            .into_iter()
            .map(|(other, value, mask)| (other == op).then_some((value, mask)));
        let writes = writes.collect::<Option<_>>()?;
        Some(Fold { op, seed, writes, out })
    });
    Some(ArrayFold {
        array,
        element_slot,
        folds: folds.collect::<Option<_>>()?,
        stay: l.stay,
        body,
        left: l.left.clone(),
    })
}

/// Whether every value that `ir` may give is one that `is_held` takes, whatever it picks by.
fn picks(ir: &Ir, is_held: &impl Fn(&Ir) -> bool) -> bool {
    match &ir.kind {
        IrKind::Select { arms, else_ } => is_held(else_) && arms.iter().all(|(_, value)| is_held(value)),
        _ => is_held(ir),
    }
}

/// What `ir` adds to the accumulator whose versions `is_held` takes, and how. `None` where no kernel folds it. A value
/// that reads the accumulator again is given as it is, for the caller to refuse.
fn added_to(is_held: &impl Fn(&Ir) -> bool, ir: &Ir) -> Option<(FoldOp, Ir)> {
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
            (FoldOp::Push, coerce_ir(args[1].clone(), element, ir.span).ok()?)
        }
        _ if matches!(ir.ty, DataType::Struct(..)) => return None,
        _ => (FoldOp::Last, ir.clone()),
    };
    Some((op, value))
}

/// How many times each slot is read, the record's own reads included.
fn read_counts(plan: &Plan) -> HashMap<SlotId, usize> {
    let mut reads: HashMap<SlotId, usize> = HashMap::new();
    let mut read = |s: SlotId| *reads.entry(s).or_default() += 1;
    every_read(&plan.instrs, &mut read);
    plan.tree.slots().into_iter().for_each(read);
    reads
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
                let null = null_ir(DataType::Null, ir.span);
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
        if tree::is_unclaimed(&place) {
            whole
                .entry(slot)
                .or_default()
                .objects
                .push(tree::held_at(&place).to_string());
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
                let above = plan.provenance[object.out].place.as_deref().map_or("", tree::held_at);
                let place = Some(tree::child(above, &key));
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

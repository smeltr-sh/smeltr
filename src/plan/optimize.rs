//! Passes over a compiled plan. Each makes it cost less, and none changes what it gives.

use std::collections::HashMap;

use crate::core::column::DataType;
use crate::core::id::SlotId;
use crate::expr::ast::Value;
use crate::expr::ir::{Ir, IrKind, map_children};
use crate::ops::BinOp;
use crate::ops::objectops::ObjectOp;
use crate::plan::binding::at_or_under;
use crate::plan::compile::{ArrayFold, Call, Instr, Loop, Op, Output, Plan, auto_time, every_read};
use crate::plan::resolve::{Origin, SlotOrigin};
use crate::plan::tree::{self, Node};

pub(super) fn optimize(plan: &mut Plan) {
    parse_into_columns(plan);
    parse_into_types(plan);
}

/// How many times each slot is read, the record's own reads included.
fn read_counts(plan: &Plan) -> HashMap<SlotId, usize> {
    let mut reads: HashMap<SlotId, usize> = HashMap::new();
    let mut read = |s: SlotId| *reads.entry(s).or_default() += 1;
    every_read(&plan.instrs, &mut read);
    plan.tree.slots().into_iter().for_each(read);
    reads
}

/// The slot and the key of a read of one key, by its name, from the unclaimed fields in a slot.
fn key_read(ir: &Ir) -> Option<(SlotId, &str)> {
    let (object, key) = match &ir.kind {
        IrKind::ObjectOp {
            op: ObjectOp::Get,
            args,
        } => (&args[0], &args[1]),
        IrKind::Index { base, index } if base.ty == DataType::Variant => (&**base, &**index),
        _ => return None,
    };
    match (&object.kind, &key.kind) {
        (IrKind::Field(slot), IrKind::Literal(Value::Str(key))) => Some((*slot, key)),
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

/// Gives a parse an output for each key that code reads by its name from the parse's unclaimed fields, where nothing
/// reads those fields whole. The parse then drops the unclaimed fields, unless the record has them.
fn parse_into_columns(plan: &mut Plan) {
    let mut keys: HashMap<SlotId, Vec<String>> = HashMap::new();
    every_ir(&mut plan.instrs, &mut |ir| {
        if let Some((slot, key)) = key_read(&ir) {
            keys.entry(slot).or_default().push(key.to_string());
        }
        ir
    });
    // The record may read the unclaimed fields too, as long as it has a field of its own at each of those keys.
    let unclaimed = plan.tree.unclaimed_slots();
    let hides = |object: &str, key: &String| {
        let object = plan.tree.object(object).expect("the tree names it");
        matches!(object.fields.get(key), Some(Node::Leaf(_)))
    };
    let reads = read_counts(plan);
    keys.retain(|slot, keys| {
        let mut kept = unclaimed.iter().filter(|(_, s)| s == slot);
        reads[slot] == keys.len() + kept.clone().count()
            && kept.all(|(object, _)| keys.iter().all(|key| hides(object, key)))
    });
    let in_record = |slot| unclaimed.iter().any(|&(_, s)| s == slot);

    let mut columns: HashMap<(SlotId, String), SlotId> = HashMap::new();
    every_parse(&mut plan.instrs, &mut |instrs, at| {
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
            let mut read = keys.remove(&object.out).unwrap_or_default();
            read.sort();
            read.dedup();
            let named: Vec<String> = read.iter().map(|key| tree::child(&object.name, key)).collect();
            if read.is_empty() || names.iter().any(|n| named.iter().any(|key| at_or_under(n, key))) {
                continue;
            }
            object.closed = !in_record(object.out);
            for (key, name) in read.into_iter().zip(named) {
                let ty = DataType::Variant;
                let slot = plan.slot_layout.push(ty.clone());
                let origin = Origin::Function(function);
                plan.provenance.push(SlotOrigin {
                    slot,
                    name: name.clone(),
                    ty: ty.clone(),
                    origin,
                });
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
    every_parse(instrs, &mut |instrs, at| {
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
            if instr.function != parse.function || instr.guard.is_some() {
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
                provenance[output.slot].name = provenance[instr.out].name.clone();
                provenance[output.slot].ty = to.clone();
                conversion.kind = IrKind::Field(output.slot);
            }
        }
    });
}

/// Calls `f` for each parse in `instrs`, inside loops too, with the instructions it is among and its position there.
fn every_parse(instrs: &mut Vec<Instr>, f: &mut impl FnMut(&mut [Instr], usize)) {
    for at in 0..instrs.len() {
        match &mut instrs[at].op {
            Op::Loop(Loop { body, .. }) | Op::ArrayFold(ArrayFold { body, .. }) => every_parse(body, f),
            // Where keys split at their dots, two keys may give one output's name, and the unclaimed fields join them.
            Op::Call {
                call: Call::Parse { kind, .. },
                ..
            } if !kind.split_dots() => f(instrs, at),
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
        IrKind::Binary { op, .. } if matches!(op, BinOp::And | BinOp::Or | BinOp::Coalesce) => None,
        IrKind::Binary { lhs, rhs, .. } => find(lhs).or_else(|| find(rhs)),
        IrKind::Unary { operand, .. } => find(operand),
        IrKind::Coerce { value, .. } => find(value),
        IrKind::Call { args, .. } => args.iter_mut().find_map(find),
        IrKind::ConcatN(parts) => parts.iter_mut().find_map(find),
        IrKind::Ternary { cond, then, .. } if matches!(cond.kind, IrKind::Field(c) if Some(c) == guard) => find(then),
        _ => None,
    }
}

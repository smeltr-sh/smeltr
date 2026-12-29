//! Passes over a compiled plan. Each makes it cost less, and none changes what it gives.

use std::collections::{BTreeMap, HashMap};

use crate::core::column::DataType;
use crate::core::id::{FunctionId, SlotId, Slots};
use crate::expr::ast::{Region, Value};
use crate::expr::ir::{Ir, IrKind, map_children};
use crate::ops::BinOp;
use crate::ops::objectops::ObjectOp;
use crate::plan::compile::{ArrayFold, Call, Instr, Loop, Op, Output, Plan, auto_time, every_read};
use crate::plan::config::TimeSource;
use crate::plan::resolve::{Origin, SlotOrigin};
use crate::plan::tree::{self, Node, Object};

pub(super) fn optimize(plan: &mut Plan) {
    parse_into_columns(plan);
    write_where_paths_meet(plan);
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

/// Makes each key that code reads by its name from what a parse found a column that the parse fills, in the type the
/// code converts it to. A parse whose object nothing reads whole lays no other key.
fn parse_into_columns(plan: &mut Plan) {
    let mut keys: HashMap<SlotId, BTreeMap<String, usize>> = HashMap::new();
    every_ir(&mut plan.instrs, &mut |ir| {
        if let Some((slot, key)) = key_read(&ir) {
            *keys.entry(slot).or_default().entry(key.to_string()).or_default() += 1;
        }
        ir
    });
    let mut objects: HashMap<SlotId, Vec<&Object>> = HashMap::new();
    for (name, slot) in plan.tree.unclaimed_slots() {
        objects
            .entry(slot)
            .or_default()
            .push(plan.tree.object(&name).expect("the tree names it"));
    }
    let mut columns = Columns {
        reads: read_counts(plan),
        keys,
        objects,
        filled: HashMap::new(),
        layout: &mut plan.slot_layout,
        provenance: &mut plan.provenance,
    };
    columns.fill(&mut plan.instrs);
    let filled = columns.filled;
    every_ir(&mut plan.instrs, &mut |ir| match key_read(&ir) {
        Some((slot, key)) => match filled.get(&slot).and_then(|keys| keys.get(key)) {
            Some(&column) => Ir::new(DataType::Variant, ir.span, IrKind::Field(column)),
            None => ir,
        },
        None => ir,
    });
}

struct Columns<'p> {
    reads: HashMap<SlotId, usize>,
    /// The keys code reads by name from each slot, and how many times.
    keys: HashMap<SlotId, BTreeMap<String, usize>>,
    /// The record's objects whose unclaimed fields each slot is.
    objects: HashMap<SlotId, Vec<&'p Object>>,
    /// The column of each key that is still read as a variant.
    filled: HashMap<SlotId, HashMap<String, SlotId>>,
    layout: &'p mut Slots<DataType>,
    provenance: &'p mut Slots<SlotOrigin>,
}

impl Columns<'_> {
    fn fill(&mut self, instrs: &mut Vec<Instr>) {
        let mut at = 0;
        while at < instrs.len() {
            if let Op::Loop(Loop { body, .. }) | Op::ArrayFold(ArrayFold { body, .. }) = &mut instrs[at].op {
                self.fill(body);
            }
            for (object, key) in self.claimed(&mut instrs[at]) {
                let output = self.column(instrs, at, object, &key);
                if let Op::Call { outputs, .. } = &mut instrs[at].op {
                    outputs.push(output);
                }
            }
            at += 1;
        }
    }

    /// The keys the parse in `instr` can fill a column with, each with the slot code reads it from: the parse then
    /// leaves the key out of that slot. So nothing else may read the slot but the record, where a field hides the key.
    fn claimed(&self, instr: &mut Instr) -> Vec<(SlotId, String)> {
        let Op::Call {
            outputs,
            call: Call::Parse { kind, objects, .. },
            ..
        } = &mut instr.op
        else {
            return Vec::new();
        };
        let mut claimed = Vec::new();
        // A key split at its dots may reach a column's name from two keys, whose values the unclaimed fields join.
        if kind.split_dots() {
            return claimed;
        }
        let names: Vec<String> = outputs
            .iter()
            .map(|o| o.name.clone())
            .chain(objects.iter().map(|o| o.name.clone()))
            .collect();
        for object in objects.iter_mut().filter(|o| !o.closed && o.schema.is_none()) {
            let Some(keys) = self.keys.get(&object.out) else {
                continue;
            };
            let fields = self.objects.get(&object.out).map_or(&[][..], Vec::as_slice);
            if self.reads[&object.out] != keys.values().sum::<usize>() + fields.len() {
                continue;
            }
            let free = |key: &String| {
                let name = tree::child(&object.name, key);
                !names
                    .iter()
                    .any(|n| *n == name || tree::ancestors(n).any(|above| above == name))
                    && (fields.iter()).all(|o| matches!(o.fields.get(key), Some(Node::Leaf(_))))
            };
            let taken: Vec<_> = keys
                .keys()
                .filter(|k| free(k))
                .map(|k| (object.out, k.clone()))
                .collect();
            object.closed = fields.is_empty() && taken.len() == keys.len();
            claimed.extend(taken);
        }
        claimed
    }

    /// The column for `key`, which code reads from `object`, a slot the parse at `at` writes. Its type is the one the
    /// code converts the key to, where it does that once and on every row the parse took: the exception the parse
    /// raises is then the one the conversion would raise.
    fn column(&mut self, instrs: &mut Vec<Instr>, at: usize, object: SlotId, key: &str) -> Output {
        let Op::Call {
            guard,
            call: Call::Parse { objects, .. },
            ..
        } = &instrs[at].op
        else {
            unreachable!("`claimed` takes a parse")
        };
        let under = objects.iter().find(|o| o.out == object).expect("the parse writes it");
        let (name, guard, function) = (tree::child(&under.name, key), *guard, instrs[at].function);
        let only = self.keys[&object][key] == 1;
        // How many blocks opened after the parse are open: a row may skip what is in one.
        let mut blocks = 0;
        for i in (at + 1..instrs.len()).filter(|_| only) {
            let instr = &mut instrs[i];
            match &instr.op {
                Op::Eval { .. } | Op::Call { .. } => {}
                Op::Begin { region, .. } if !matches!(region, Region::Try { .. }) => blocks += 1,
                Op::End { .. } if blocks > 0 => blocks -= 1,
                _ => break,
            }
            if blocks > 0 || instr.function != function || instr.guard.is_some() {
                continue;
            }
            let Op::Eval { ir } = &mut instr.op else { continue };
            let whole = read_of(ir, object, key).is_some();
            let Some(read) = read_on_every_row(ir, guard, object, key) else {
                continue;
            };
            let time_source = read_of(read, object, key).expect("it is the read");
            // Named for what the instruction writes, as an exception of the conversion names it.
            let written = self.provenance[instr.out].name.clone();
            let slot = match whole {
                true => instr.out,
                false => self.slot(&written, read.ty.clone(), function),
            };
            let ty = read.ty.clone();
            read.kind = IrKind::Field(slot);
            if whole {
                instrs.remove(i);
            }
            return Output {
                name,
                slot,
                ty,
                time_source,
                unclaimed: true,
            };
        }
        let slot = self.slot(&name, DataType::Variant, function);
        self.filled.entry(object).or_default().insert(key.to_string(), slot);
        Output {
            name,
            slot,
            ty: DataType::Variant,
            time_source: None,
            unclaimed: true,
        }
    }

    fn slot(&mut self, name: &str, ty: DataType, function: FunctionId) -> SlotId {
        let slot = self.layout.push(ty.clone());
        self.provenance.push(SlotOrigin {
            slot,
            name: name.to_string(),
            ty,
            origin: Origin::Function(function),
        });
        slot
    }
}

/// Where `ir` reads `key` from `object`, converted to a type a parse reads or as the variant it is: how its time text
/// reads.
fn read_of(ir: &Ir, object: SlotId, key: &str) -> Option<Option<TimeSource>> {
    let of = |ir: &Ir| key_read(ir) == Some((object, key));
    match &ir.kind {
        IrKind::Coerce { to, value, time } if of(value) => {
            let scalar = matches!(
                to,
                DataType::Str | DataType::I64 | DataType::F64 | DataType::Bool | DataType::DateTime
            );
            scalar.then(|| time.clone().or_else(|| auto_time(to)))
        }
        _ => of(ir).then_some(None),
    }
}

/// The part of `ir` that `read_of` reads, where `ir` runs it on every row `guard` takes.
fn read_on_every_row<'i>(ir: &'i mut Ir, guard: Option<SlotId>, object: SlotId, key: &str) -> Option<&'i mut Ir> {
    if read_of(ir, object, key).is_some() {
        return Some(ir);
    }
    let find = |ir: &'i mut Ir| read_on_every_row(ir, guard, object, key);
    match &mut ir.kind {
        IrKind::Binary { op, .. } if matches!(op, BinOp::And | BinOp::Or | BinOp::Coalesce) => None,
        IrKind::Binary { lhs, rhs, .. } => find(lhs).or_else(|| find(rhs)),
        IrKind::Unary { operand, .. } => find(operand),
        IrKind::Coerce { value, .. } => find(value),
        IrKind::Call { args, .. } => args.iter_mut().find_map(find),
        IrKind::ConcatN(parts) => parts.iter_mut().find_map(find),
        IrKind::Ternary { cond, then, .. }
            if guard.is_some_and(|g| matches!(cond.kind, IrKind::Field(c) if c == g)) =>
        {
            find(then)
        }
        _ => None,
    }
}

/// Makes a value a path computes, `x1 = path ? e : null`, and the version it meets, `x2 = path ? x1 : x0`, one write,
/// `x2 = path ? e : x0`, where nothing else reads `x1` and no row leaves the path between the two.
fn write_where_paths_meet(plan: &mut Plan) {
    let reads = read_counts(plan);
    write_once(&mut plan.instrs, &reads, &mut plan.provenance, false);
}

/// `write_where_paths_meet` for `instrs` and the loops in them: `reads` is how many times each slot is read, `in_try`
/// whether a `try` is open around them.
fn write_once(
    instrs: &mut Vec<Instr>,
    reads: &HashMap<SlotId, usize>,
    provenance: &mut Slots<SlotOrigin>,
    in_try: bool,
) {
    // Where each slot is written, and the first instruction since which no row has left a region.
    let (mut written, mut settled) = (HashMap::<SlotId, usize>::new(), 0);
    // Whether each region open here is a `try`, after which an exception may take a row out of any of them.
    let mut tries = vec![in_try];
    let mut merged = Vec::new();
    for at in 0..instrs.len() {
        let in_try = tries.contains(&true);
        match &mut instrs[at].op {
            Op::Begin { region, .. } => tries.push(matches!(region, Region::Try { .. })),
            Op::End { .. } => drop(tries.pop()),
            Op::Eval { .. } => {}
            Op::Call { outputs, .. } => written.extend(outputs.iter().map(|o| (o.slot, at))),
            op => {
                settled = at + 1;
                if let Op::Loop(Loop { body, .. }) | Op::ArrayFold(ArrayFold { body, .. }) = op {
                    write_once(body, reads, provenance, in_try);
                }
            }
        }
        if tries.contains(&true) {
            settled = at + 1;
        }
        let instr = &instrs[at];
        if let Some((path, value, before)) = met(instr)
            && reads.get(&value) == Some(&1)
            && let Some(&from) = written.get(&value)
            && from >= settled
            && is_written_before(before, from, &written)
            && instrs[from].guard.is_none()
            && let Op::Eval { ir } = &instrs[from].op
            && ir.ty == instr.out_ty
            && let IrKind::Ternary { cond, else_, .. } = &ir.kind
            && matches!(cond.kind, IrKind::Field(rows) if rows == path)
            && matches!(else_.kind, IrKind::Literal(Value::Null))
        {
            let (out, before) = (instr.out, before.clone());
            let write = &mut instrs[from];
            write.out = out;
            if let Op::Eval { ir } = &mut write.op
                && let IrKind::Ternary { else_, .. } = &mut ir.kind
            {
                **else_ = before;
            }
            provenance[out] = provenance[value].clone();
            written.insert(out, from);
            merged.push(at);
            continue;
        }
        written.insert(instr.out, at);
    }
    let mut at = 0..;
    let mut merged = merged.into_iter().peekable();
    instrs.retain(|_| merged.next_if_eq(&at.next().expect("unbounded")).is_none());
}

/// Whether the instruction at `from` can read `ir`, a literal or a slot. A slot in no `written` was there before.
fn is_written_before(ir: &Ir, from: usize, written: &HashMap<SlotId, usize>) -> bool {
    match ir.kind {
        IrKind::Literal(_) => true,
        IrKind::Field(slot) => written.get(&slot).is_none_or(|&at| at < from),
        _ => false,
    }
}

/// The path, the version it brings and the other one, where `instr` is where the two meet: `path ? value : before`.
fn met(instr: &Instr) -> Option<(SlotId, SlotId, &Ir)> {
    let Op::Eval { ir } = &instr.op else { return None };
    let IrKind::Ternary { cond, then, else_ } = &ir.kind else {
        return None;
    };
    match (&cond.kind, &then.kind) {
        (IrKind::Field(path), IrKind::Field(value)) if instr.guard.is_none() => Some((*path, *value, else_)),
        _ => None,
    }
}

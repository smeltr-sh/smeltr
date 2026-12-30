//! What must hold of a finished plan, whatever the pipeline: the runtime takes each of these for granted and checks
//! none. A dev build checks every plan it compiles, so a mistake in the compiler fails there, at the instruction that
//! has it, rather than as a wrong record.

use std::collections::HashSet;

use crate::core::column::DataType;
use crate::core::id::SlotId;
use crate::expr::ir::{Ir, IrKind};
use crate::plan::compile::{Call, Instr, Op, Plan, walk};

/// The first rule `plan` breaks, `None` for a plan that keeps them all:
///
/// - One instruction at most writes a slot, at the slot's type.
/// - A slot is written before anything reads it, and every read takes it at its type.
/// - The record's every slot is written.
pub(crate) fn broken(plan: &Plan) -> Option<String> {
    let mut check = Check {
        plan,
        made: (0..plan.ingest_slots).map(SlotId::at).collect(),
    };
    let mut written = check.made.clone();
    let record = || plan.tree.slots();
    (check.instrs(&plan.instrs, &mut written))
        .and_then(|()| match record().into_iter().find(|s| !written.contains(s)) {
            Some(slot) => Err(format!("the record has {}, which nothing writes", check.slot(slot))),
            None => Ok(()),
        })
        .err()
}

struct Check<'p> {
    plan: &'p Plan,
    /// Every slot an instruction has written so far, inside loops too.
    made: HashSet<SlotId>,
}

impl Check<'_> {
    /// Checks `instrs` in order. `written` is the slots an instruction here may read, and takes those they write.
    fn instrs(&mut self, instrs: &[Instr], written: &mut HashSet<SlotId>) -> Result<(), String> {
        for instr in instrs {
            let mut early = None;
            instr.reads(&mut |s| {
                if !written.contains(&s) {
                    early.get_or_insert(s);
                }
            });
            if let Some(slot) = early {
                return Err(format!("{} is read before it is written, in {instr:?}", self.slot(slot)));
            }
            match &instr.op {
                Op::Eval { ir } => {
                    self.typed(ir)?;
                    if ir.ty != instr.out_ty {
                        let (made, out) = (ir.ty.spell(), self.slot(instr.out));
                        return Err(format!("{made} is written to {out}, in {instr:?}"));
                    }
                }
                Op::Begin { mask: Some(mask), .. } => self.typed(mask)?,
                Op::Call { outputs, call, .. } => {
                    for o in outputs {
                        self.write(o.slot, None, written)?;
                    }
                    if let Call::Parse { objects, .. } = call {
                        for o in objects {
                            self.write(o.out, Some(&DataType::Variant), written)?;
                        }
                    }
                }
                Op::Loop(l) => {
                    let mut trip = written.clone();
                    if let Some((_, element)) = l.array {
                        self.write(element, None, &mut trip)?;
                    }
                    self.instrs(&l.body, &mut trip)?;
                    for &(before, after) in &l.accumulators {
                        if !trip.contains(&after) {
                            return Err(format!("no trip writes {}, in {instr:?}", self.slot(after)));
                        }
                        let layout = &self.plan.slot_layout;
                        if let Some(before) = before.filter(|b| layout[*b] != layout[after]) {
                            let (before, after) = (self.slot(before), self.slot(after));
                            return Err(format!("a trip starts with {before} and ends with {after}"));
                        }
                        written.insert(after);
                    }
                }
                Op::ArrayFold(l) => {
                    let mut trip = written.clone();
                    self.write(l.element_slot, None, &mut trip)?;
                    self.instrs(&l.body, &mut trip)?;
                    for fold in &l.folds {
                        if fold.out != instr.out {
                            self.write(fold.out, None, written)?;
                        }
                    }
                }
                Op::Unroll { clear, .. } => clear.iter().for_each(|s| _ = written.remove(s)),
                _ => {}
            }
            if !written.contains(&instr.out) || !matches!(instr.op, Op::Loop(_)) {
                self.write(instr.out, Some(&instr.out_ty), written)?;
            }
        }
        Ok(())
    }

    /// Takes note that an instruction writes `slot`, at the type `ty` where it says one.
    fn write(&mut self, slot: SlotId, ty: Option<&DataType>, written: &mut HashSet<SlotId>) -> Result<(), String> {
        if !self.made.insert(slot) {
            return Err(format!("{} is written twice", self.slot(slot)));
        }
        if let Some(ty) = ty.filter(|ty| **ty != self.plan.slot_layout[slot]) {
            return Err(format!("{} is written as {}", self.slot(slot), ty.spell()));
        }
        written.insert(slot);
        Ok(())
    }

    /// Checks that every read in `ir` takes its slot at the slot's type.
    fn typed(&self, ir: &Ir) -> Result<(), String> {
        let mut wrong = None;
        walk(ir, &mut |ir| {
            if let IrKind::Field(slot) = ir.kind
                && ir.ty != self.plan.slot_layout[slot]
            {
                wrong.get_or_insert_with(|| format!("{} is read as {}", self.slot(slot), ir.ty.spell()));
            }
        });
        wrong.map_or(Ok(()), Err)
    }

    /// `slot` as an error names it.
    fn slot(&self, slot: SlotId) -> String {
        let name = self.plan.provenance.get(slot).map_or("", |o| o.name.as_str());
        format!("slot {slot} (`{name}`, {})", self.plan.slot_layout[slot].spell())
    }
}

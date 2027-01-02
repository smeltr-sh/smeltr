//! What must hold of a compiled plan, whatever the pipeline. The runtime takes each rule for granted and checks none, so
//! a dev build checks every plan after the compiler makes it and after each pass over it. A mistake in the compiler then
//! fails there, naming the pass and the instruction, rather than as a wrong record.

use std::collections::{HashMap, HashSet};

use crate::core::column::DataType;
use crate::core::id::{FunctionId, SlotId};
use crate::expr::ast::Span;
use crate::expr::ir::{Ir, IrKind};
use crate::ops::BinOp;
use crate::ops::stdfuncs::Arg;
use crate::plan::compile::{Instr, Op, Plan, Use, walk};
use crate::plan::fields::SOURCE_BYTES;
use crate::plan::resolve::{binop_result, coercible, is_condition, unop_result};

/// Panics in a dev build where `plan` breaks a rule. `pass` names what ran on it last.
///
/// - One instruction at most writes a slot, at the slot's type.
/// - A slot is written before anything reads it, and nothing reads it once an instruction reuses or clears it.
/// - Every expression has the type that its parts make.
/// - Every region that begins ends, the innermost first.
/// - Every slot of the record is written, and so is every slot that a step leaves under a name.
/// - Every instruction has a span, and so has every output of a parse or a lookup. Each is in the text of its own step.
pub(crate) fn verify(plan: &Plan, pass: &str) {
    if cfg!(debug_assertions)
        && let Err(message) = check(plan)
    {
        panic!("the plan of `{}` is broken after {pass}: {message}", plan.name);
    }
}

/// The first rule `plan` breaks.
fn check(plan: &Plan) -> Result<(), String> {
    let mut written: HashSet<SlotId> = plan.slot_layout.ids().take(plan.ingest_slots).collect();
    let mut check = Check {
        plan,
        made: written.clone(),
        texts: HashMap::new(),
    };
    check.instrs(&plan.instrs, &mut written)?;
    let mut texts: Vec<Span> = check.texts.values().copied().collect();
    texts.sort_by_key(|text| text.start);
    if let Some(steps) = texts.windows(2).find(|steps| steps[0].end > steps[1].start) {
        return Err(format!(
            "two steps have instructions at `{}`",
            steps[1].slice(&plan.text.all)
        ));
    }
    // An unroll clears `__source.bytes` where no step reads it: a destination takes it from the source's record.
    let payload = plan.tree.leaf(SOURCE_BYTES);
    if let Some(slot) = (plan.tree.slots().into_iter()).find(|slot| !written.contains(slot) && Some(*slot) != payload) {
        return Err(format!("the record has {}, which nothing writes", check.slot(slot)));
    }
    match plan.held().into_iter().find(|slot| !check.made.contains(slot)) {
        Some(slot) => Err(format!("a step leaves {}, which nothing writes", check.slot(slot))),
        None => Ok(()),
    }
}

struct Check<'p> {
    plan: &'p Plan,
    /// Every slot an instruction has written so far, inside loops too.
    made: HashSet<SlotId>,
    /// For each step, the stretch of the pipeline's text that covers the places of its instructions so far.
    texts: HashMap<FunctionId, Span>,
}

impl Check<'_> {
    /// Checks `instrs`, a plan's or a loop's body, in order. `written` is the slots an instruction here may read, and takes
    /// those they write.
    fn instrs(&mut self, instrs: &[Instr], written: &mut HashSet<SlotId>) -> Result<(), String> {
        let mut open = Vec::new();
        for instr in instrs {
            let mut early = None;
            instr.reads(&mut |s| {
                if !written.contains(&s) {
                    early.get_or_insert(s);
                }
            });
            if let Some(slot) = early {
                return Err(format!(
                    "{} is read where it has no value, in {instr:?}",
                    self.slot(slot)
                ));
            }
            let outputs = match &instr.op {
                Op::Call { outputs, .. } => &outputs[..],
                _ => &[],
            };
            for span in outputs.iter().map(|output| output.span).chain([instr.span]) {
                if span == Span::default() {
                    return Err(format!("no text of the pipeline is given for {instr:?}"));
                }
                let text = self.texts.entry(instr.function).or_insert(span);
                *text = text.join(span);
            }
            match &instr.op {
                Op::Eval { ir } => {
                    self.typed(ir)?;
                    if ir.ty != instr.out_ty {
                        let (made, out) = (ir.ty.spell(), self.slot(instr.out));
                        return Err(format!("{made} is written to {out}, in {instr:?}"));
                    }
                }
                Op::Begin { .. } => open.push(instr.out),
                Op::End { mask } => {
                    if open.pop() != Some(*mask) {
                        return Err(format!("the region of {} is not the innermost", self.slot(*mask)));
                    }
                }
                Op::Loop(_) | Op::ArrayFold(_) => {
                    let (mut trip, mut fills, mut takes) = (written.clone(), Vec::new(), Vec::new());
                    instr.uses(&mut |used, &slot| match used {
                        Use::Fill => fills.push(slot),
                        Use::Take => takes.push(slot),
                        Use::Read | Use::Write => {}
                    });
                    fills.into_iter().try_for_each(|slot| self.write(slot, &mut trip))?;
                    self.instrs(instr.body().expect("a loop has a body"), &mut trip)?;
                    if let Some(slot) = takes.into_iter().find(|slot| !trip.contains(slot)) {
                        return Err(format!("a trip ends with {}, which it does not write", self.slot(slot)));
                    }
                    let layout = &self.plan.slot_layout;
                    let carried = match &instr.op {
                        Op::Loop(l) => &l.accumulators[..],
                        _ => &[],
                    };
                    if let Some(held) = carried.iter().find(|held| {
                        [held.start, held.end, held.out]
                            .iter()
                            .any(|&slot| layout[slot] != layout[held.seed])
                    }) {
                        let (seed, out) = (self.slot(held.seed), self.slot(held.out));
                        return Err(format!("a loop starts with {seed} and ends with {out}"));
                    }
                }
                Op::Unroll { clear, .. } => clear.iter().for_each(|s| _ = written.remove(s)),
                _ => {}
            }
            if instr.out_ty != self.plan.slot_layout[instr.out] {
                return Err(format!(
                    "{} is written as {}",
                    self.slot(instr.out),
                    instr.out_ty.spell()
                ));
            }
            for (before, after) in &instr.exits {
                open.iter_mut()
                    .filter(|mask| *mask == before)
                    .for_each(|mask| *mask = *after);
            }
            let mut outs = Vec::new();
            instr.writes(&mut |slot| outs.push(slot));
            for slot in outs {
                // What a loop's last trip wrote to an accumulator is what the loop gives.
                match instr.op {
                    Op::Loop(_) if self.made.contains(&slot) => _ = written.insert(slot),
                    _ => self.write(slot, written)?,
                }
            }
            if let Some(slot) = instr.reuse {
                written.remove(&slot);
            }
        }
        match open.last() {
            Some(mask) => Err(format!("the region of {} never ends", self.slot(*mask))),
            None => Ok(()),
        }
    }

    /// Takes note that an instruction writes `slot`.
    fn write(&mut self, slot: SlotId, written: &mut HashSet<SlotId>) -> Result<(), String> {
        if !self.made.insert(slot) {
            return Err(format!("{} is written twice", self.slot(slot)));
        }
        written.insert(slot);
        Ok(())
    }

    /// Checks that each expression in `ir` has the type that its parts make.
    fn typed(&self, ir: &Ir) -> Result<(), String> {
        let mut wrong = None;
        walk(ir, &mut |ir| {
            if !self.fits(ir) {
                wrong.get_or_insert_with(|| format!("{ir:?} is not {}", ir.ty.spell()));
            }
        });
        wrong.map_or(Ok(()), Err)
    }

    /// Whether `ir` has the type that its parts, taken at their own types, make.
    fn fits(&self, ir: &Ir) -> bool {
        let ty = &ir.ty;
        let alike = |parts: &[&Ir]| parts.iter().all(|part| part.ty == *ty);
        match &ir.kind {
            IrKind::Field(slot) => *ty == self.plan.slot_layout[*slot],
            IrKind::Literal(value) => value.data_type().is_none_or(|of| of == *ty),
            IrKind::Binary { op, lhs, rhs } => match op {
                BinOp::Coalesce => alike(&[lhs, rhs]),
                _ => binop_result(*op, &lhs.ty, &rhs.ty).as_ref() == Ok(ty),
            },
            IrKind::Unary { op, operand } => unop_result(*op, &operand.ty).as_ref() == Ok(ty),
            IrKind::Select { arms, else_ } => {
                else_.ty == *ty
                    && arms
                        .iter()
                        .all(|(cond, value)| is_condition(&cond.ty) && value.ty == *ty)
            }
            IrKind::ConcatN(parts) | IrKind::CoalesceN(parts) => parts.iter().all(|part| part.ty == *ty),
            IrKind::AndN(parts) | IrKind::OrN(parts) => {
                *ty == DataType::Bool && parts.iter().all(|part| is_condition(&part.ty))
            }
            IrKind::Array(items) => match ty {
                DataType::Array(element) => items.iter().all(|item| item.ty == **element),
                _ => false,
            },
            IrKind::Object { fields, unclaimed } => {
                let DataType::Struct(types, open) = ty else {
                    return false;
                };
                fields.iter().map(|(key, ir)| (key, &ir.ty)).eq(types)
                    && (unclaimed.is_some() || !open)
                    && unclaimed.iter().all(|u| u.ty == DataType::Variant)
            }
            IrKind::Coerce { to, value, .. } => to == ty && coercible(&value.ty, to),
            IrKind::SetElement { array, value, .. } => {
                alike(&[array]) && *ty == DataType::Array(Box::new(value.ty.clone()))
            }
            IrKind::Index { base, .. } => match &base.ty {
                DataType::Struct(fields, _) => fields.values().any(|field| field == ty),
                DataType::Variant => *ty == DataType::Variant,
                _ => false,
            },
            IrKind::Unclaimed(_) | IrKind::Merge(_) => *ty == DataType::Variant,
            IrKind::Call { func, args } => {
                let args: Vec<Arg> = (args.iter())
                    .map(|arg| match arg.kind {
                        IrKind::Regex(_) => Arg::Pattern,
                        _ => Arg::Ty(arg.ty.clone()),
                    })
                    .collect();
                func.result_type(&args).as_ref() == Some(ty)
            }
            IrKind::ObjectOp { op, args } => {
                let args: Vec<&DataType> = args.iter().map(|arg| &arg.ty).collect();
                op.result_type(&args).as_ref() == Some(ty)
            }
            // A pattern is an argument of a call, not a value.
            IrKind::Regex(_) => true,
        }
    }

    /// `slot` as an error names it.
    fn slot(&self, slot: SlotId) -> String {
        let name = self.plan.provenance.get(slot).map_or(String::new(), |o| o.name());
        format!("slot {slot} (`{name}`, {})", self.plan.slot_layout[slot].spell())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::expr::ast::Value as Literal;
    use crate::plan::compile::compile;
    use crate::plan::config::{FunctionConfig, FunctionKind, PipelineConfig, Step};
    use crate::plan::fields::SourceMeta;

    /// The plan of a pipeline with one code step, `body`.
    fn plan(body: &str) -> Plan {
        compile(&pipeline(body), &SourceMeta::KAFKA).unwrap()
    }

    /// A pipeline with one code step, `body`.
    fn pipeline(body: &str) -> PipelineConfig {
        let step = FunctionConfig::new(FunctionId::new(0), FunctionKind::Code { body: body.into() });
        PipelineConfig {
            id: 0,
            name: "p".into(),
            body: vec![Step::Function(step)],
            step_ids: vec!["code-1".into()].into(),
            lookup_tables: Default::default(),
            grok_patterns: Default::default(),
            produces: Vec::new(),
        }
    }

    /// Each rule catches a plan that breaks it, and takes the plan before it was broken.
    #[test]
    fn a_broken_plan_is_caught() {
        type Break = fn(&mut Plan);
        let cases: [(&str, Break, &str); 12] = [
            (
                "a = 1;",
                |p| p.instrs[0].span = Span::default(),
                "no text of the pipeline",
            ),
            (
                "a = 1; b = 2; c = 3;",
                |p| p.instrs[1].function = FunctionId::new(1),
                "two steps have instructions at `b`",
            ),
            (
                "a = 1; o = json(_raw) as {n: i64};",
                |p| {
                    p.instrs[0].function = FunctionId::new(1);
                    let of_another = p.instrs[0].span;
                    let outputs = p.instrs.iter_mut().find_map(|i| match &mut i.op {
                        Op::Call { outputs, .. } => Some(outputs),
                        _ => None,
                    });
                    outputs.expect("the plan has a parse")[0].span = of_another;
                },
                "two steps have instructions at",
            ),
            (
                "a = 1; b = a + 1;",
                |p| p.instrs.swap(0, 1),
                "is read where it has no value",
            ),
            (
                "a = 1; b = 2;",
                |p| p.instrs[1].out = p.instrs[0].out,
                "is written twice",
            ),
            ("a = 1; b = 2;", |p| _ = p.instrs.pop(), "which nothing writes"),
            (
                "a = 1;",
                |p| {
                    let slot = p.slot_layout.next_id();
                    p.slot_layout.push(DataType::I64);
                    p.steps[0].2.put("a", slot);
                },
                "a step leaves",
            ),
            ("a = 1;", |p| p.instrs[0].out_ty = DataType::Str, "is written to"),
            (
                "if (length(_raw) > 1) { a = 1; }",
                |p| p.instrs.retain(|i| !matches!(i.op, Op::End { .. })),
                "never ends",
            ),
            (
                "a = length(_raw); b = a + 1; c = b + a;",
                |p| p.instrs[1].reuse = Some(p.instrs[0].out),
                "is read where it has no value",
            ),
            // An instruction that may raise comes before the `Check` that takes its rows out of the `try`.
            (
                "try { a = length(_raw) + 1; } catch { a = 0; }",
                |p| {
                    let check = p.instrs.iter().position(|i| matches!(i.op, Op::Check { .. }));
                    let check = check.expect("the `try` has a check");
                    p.instrs.swap(check - 1, check);
                },
                "is read where it has no value",
            ),
            // The value an element write writes has the element type.
            (
                "a = [1]; a[0] = length(_raw);",
                |p| {
                    let value = (p.instrs.iter_mut())
                        .find_map(|i| match &mut i.op {
                            Op::Eval { ir } => match &mut ir.kind {
                                IrKind::SetElement { value, .. } => Some(value),
                                _ => None,
                            },
                            _ => None,
                        })
                        .expect("the plan writes an element");
                    **value = Ir::new(DataType::Str, value.span, IrKind::Literal(Literal::Str("x".into())));
                },
                "is not array<i64>",
            ),
        ];
        for (body, broken, message) in cases {
            let mut plan = plan(body);
            assert_eq!(check(&plan), Ok(()), "{body}");
            broken(&mut plan);
            let found = check(&plan).expect_err(body);
            assert!(found.contains(message), "{body}: {found}");
        }
    }

    /// Renaming every slot leaves none of the old ones in any instruction: `Instr::uses_mut` reaches each place an
    /// instruction holds a slot.
    #[test]
    fn renaming_reaches_every_slot_an_instruction_holds() {
        use crate::core::id::Id;
        use crate::plan::compile::TryStep;
        let step = |id, body: &str| {
            Step::Function(FunctionConfig::new(
                FunctionId::new(id),
                FunctionKind::Code { body: body.into() },
            ))
        };
        let body = "Object.assign($, json(_raw) as {xs: array<i64>, tags: array<str>}); n = 0; m = 0; \
                    for (let x of xs) { n = n + x; } \
                    for (let x of xs) { if (x > 10) { break; } m = m * 2 + x; } \
                    try { if (n > 5) { drop(); } k = parseInt(toString(n)); } catch (e: NaN) { k = 0; throw e; }";
        let pipeline = PipelineConfig {
            id: 0,
            name: "p".into(),
            body: vec![step(0, body), step(1, "unroll(tags)")],
            step_ids: vec!["code-1".into(), "code-2".into()].into(),
            lookup_tables: Default::default(),
            grok_patterns: Default::default(),
            produces: Vec::new(),
        };
        let mut plan = compile(&pipeline, &SourceMeta::KAFKA).unwrap();
        let slots = plan.slot_layout.len();
        plan.rename(&mut |_, slot| SlotId::at(slot.index() + slots));
        // What is worked out from the finished plan is no use of a slot.
        crate::plan::compile::every_instr_mut(&mut plan.instrs, &mut |instr| {
            instr.reuse = None;
            match &mut instr.op {
                Op::Try(TryStep::Caught { names, .. }) => *names = Default::default(),
                Op::Unroll { clear, .. } => clear.clear(),
                _ => {}
            }
        });
        let text = format!("{:?}", plan.instrs);
        for op in [
            "Eval",
            "Call",
            "Loop",
            "ArrayFold",
            "Unroll",
            "Begin",
            "End",
            "Leave",
            "Check",
            "Try",
        ] {
            assert!(text.contains(&format!("op: {op}")), "the plan has no {op}");
        }
        assert!(text.contains("SlotId("), "{text}");
        let old = text.split("SlotId(").skip(1).find_map(|rest| {
            let slot: usize = rest.split(')').next()?.parse().ok()?;
            (slot < slots).then_some(slot)
        });
        assert_eq!(old, None, "{text}");
    }

    /// A `Check` covers exactly what the instructions in a `try` write, in a loop's body too, so a pass that asks
    /// whether an exception takes the row out asks the checks. A loop's body ends, after its last check, with the
    /// merges of the ways a row ended the trip, which no check covers.
    #[test]
    fn a_check_covers_what_is_written_in_a_try() {
        fn tried(instrs: &[Instr], around: Option<bool>, found: &mut Vec<(SlotId, bool)>) {
            let mut open = vec![around == Some(true)];
            let merges = instrs.iter().rposition(|instr| matches!(instr.op, Op::End { .. }));
            let checked = merges.filter(|_| around.is_some()).map_or(instrs.len(), |end| end + 1);
            for (at, instr) in instrs.iter().enumerate() {
                match &instr.op {
                    Op::Begin { region, .. } => open.push(matches!(region, crate::expr::ast::Region::Try { .. })),
                    Op::End { .. } => _ = open.pop(),
                    _ => {}
                }
                if matches!(instr.op, Op::Eval { .. } | Op::Call { .. } | Op::Loop(_)) {
                    found.push((instr.out, at < checked && open.contains(&true)));
                }
                if let Some(body) = instr.body() {
                    tried(body, Some(open.contains(&true)), found);
                }
            }
        }
        let code = "a = _raw + 'x'; if (a == 'q') { a = 'r'; }
            try { n = 0; for (let x of [1, 2]) { n = n + x; if (x == 1) { m = parseInt(a); } } o = json(a); }
            catch (e) { p = parseInt(a); }
            try { q = parseInt(a); } finally { r = 1; }
            s = a + 'y';";
        let plan = crate::plan::compile::compile_simple(&pipeline(code), &SourceMeta::KAFKA).unwrap();
        let mut covered = HashSet::new();
        crate::plan::compile::every_instr(&plan.instrs, &mut |instr| {
            if let Op::Check { covers } = &instr.op {
                covered.extend(covers.iter().copied());
            }
        });
        let mut found = Vec::new();
        tried(&plan.instrs, None, &mut found);
        assert!(found.iter().any(|&(_, tried)| tried) && found.iter().any(|&(_, tried)| !tried));
        for (slot, tried) in found {
            assert_eq!(covered.contains(&slot), tried, "{slot:?}");
        }
    }

    /// A value a loop carries has a slot for each role, and the body reads the one a trip starts with: no slot is the
    /// row's value in the loop's batch and the trip's in the body.
    #[test]
    fn a_loops_body_reads_the_slot_a_trip_starts_with() {
        let plan = plan("n = 1; for (let x of [1, 2, 3]) { if (x == 2) { break; } n = n * 2 + x; }");
        let mut loops = 0;
        crate::plan::compile::every_instr(&plan.instrs, &mut |instr| {
            let Op::Loop(l) = &instr.op else { return };
            loops += 1;
            assert!(!l.accumulators.is_empty());
            for held in &l.accumulators {
                let roles = HashSet::from([held.seed, held.start, held.end, held.out]);
                assert_eq!(roles.len(), 4, "{held:?}");
                let mut reads = Vec::new();
                crate::plan::compile::every_read(&l.body, &mut |slot| reads.push(slot));
                assert!(
                    reads.contains(&held.start) && !reads.contains(&held.seed),
                    "{held:?} {reads:?}"
                );
            }
        });
        assert_eq!(loops, 1);
    }

    /// A mask is written once, so what keeps the rows a region had keeps the mask: no plan copies one.
    #[test]
    fn no_plan_copies_a_mask() {
        let body = "n = 0; for (let x of [1, 2, 3]) { try { if (x == 2) { break; } n = n + x; } finally { n = n + 10; } } \
                    try { m = length(_raw) + n; } catch (e: NaN) { m = 0; }";
        let plan = plan(body);
        let mut copies = Vec::new();
        crate::plan::compile::every_eval(&plan.instrs, &mut |_, out| {
            if plan.provenance[out].origin == crate::plan::resolve::Origin::Guard {
                copies.push(out);
            }
        });
        assert_eq!(copies, Vec::new(), "{body}");
    }

    /// An expression whose type is not what its parts make is caught, wherever it is in the instruction.
    #[test]
    fn an_expression_of_the_wrong_type_is_caught() {
        let mut plan = plan("a = length(_raw) > 1 ? 1 : 2;");
        let arms = plan.instrs.iter_mut().find_map(|instr| match &mut instr.op {
            Op::Eval { ir } => match &mut ir.kind {
                IrKind::Select { arms, .. } => Some(arms),
                _ => None,
            },
            _ => None,
        });
        arms.expect("the two sides meet")[0].1.ty = DataType::F64;
        let found = check(&plan).expect_err("a branch of another type");
        assert!(found.contains("is not"), "{found}");
    }
}

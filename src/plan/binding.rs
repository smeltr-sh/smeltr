//! What an object literal lays down, and what an assignment binds, over the name tree (`plan::tree`) as it stands
//! before them. An object literal is one object wherever it is written: bound to a name, it is that name's slots; as a
//! value, `plan::resolve` builds it on each row from the same parts.

use std::borrow::Cow;
use std::collections::BTreeMap;

use crate::core::column::DataType;
use crate::core::id::SlotId;
use crate::expr::ast::{Expr, ExprKind, Span, Value};
use crate::plan::resolve::{ResourceBuilder, SymbolTable, fits, source_ir};
use crate::plan::tree::{self, Node, Object, Place};

/// What a slot of an assignment's value takes.
#[derive(Clone, Debug)]
pub(crate) enum Source<'e> {
    /// The value an expression computes.
    Expr(Cow<'e, Expr>),
    /// The value a slot already holds: a copy.
    Slot(SlotId),
    /// An object's unclaimed fields: the slot, less the keys taken out of it (`tree::Object::removed`).
    Unclaimed(SlotId, Vec<String>),
    /// The first where it holds a value, the second elsewhere: a spread's key laid over the leaf already there.
    Over(Box<Source<'e>>, Box<Source<'e>>),
    /// The key of its name in what the source holds on each row, where that is an object: a member of a variant or of
    /// unclaimed fields.
    Member(Box<Source<'e>>, String),
    /// Unclaimed fields laid key by key, first to last, a later key winning. Each layer is a slot of unclaimed
    /// fields, or a variant whose value on a row, where it is an object, lays its keys.
    Layers(Vec<Source<'e>>),
    /// An object built whole on each row, as a variant.
    Whole(Draft<'e>),
}

/// An object as a literal or an assignment lays it down: each field and what it takes, and the layers of its unclaimed
/// fields.
#[derive(Clone, Debug, Default)]
pub(crate) struct Draft<'e> {
    pub(crate) fields: BTreeMap<String, Part<'e>>,
    pub(crate) unclaimed: Vec<Source<'e>>,
    /// Whether a literal builds it: bound, it is open, its unclaimed fields holding no key where nothing lays any.
    built: bool,
    /// Whether it is laid down as the record, whose `__destination` takes no key of the data.
    record: bool,
}

#[derive(Clone, Debug)]
pub(crate) enum Part<'e> {
    Leaf(Source<'e>),
    Object(Draft<'e>),
}

/// What binding `target` to `value` writes: each slot by its place under `target`, and what it takes. An object
/// literal is a new object, its entries applied in order: a key replaces what is under it, whole, and a spread lays its
/// source over what is there. A name copies: a leaf's slot, or an object's leaves and unclaimed fields. Anything else
/// is one leaf. `Err` says why the value cannot bind.
pub(crate) fn writes<'e>(
    target: &str,
    value: &'e Expr,
    syms: &mut SymbolTable,
    res: &mut ResourceBuilder,
) -> Result<Vec<(Place, Source<'e>)>, String> {
    let mut out = Vec::new();
    let part = part(value, target.is_empty(), syms, res)?;
    // A literal's object takes the shape of a closed one it is written over.
    let closed = |name: &str| syms.object(name).is_some_and(|o| o.unclaimed.is_none());
    flatten(target, part, &closed, &mut out);
    Ok(out)
}

/// The places `part` lays down at `name`, each with what fills it. An object a literal builds holds no key where
/// nothing lays any, unless it is written over one `closed` names.
pub(crate) fn flatten<'e>(
    name: &str,
    part: Part<'e>,
    closed: &impl Fn(&str) -> bool,
    out: &mut Vec<(Place, Source<'e>)>,
) {
    match part {
        Part::Leaf(source) => out.push((Place::Leaf(name.to_string()), source)),
        Part::Object(draft) => {
            // An object with no field lays no place: `{}` under a key leaves nothing.
            let built = draft.built && !draft.fields.is_empty() && !closed(name);
            for (key, part) in draft.fields {
                flatten(&tree::child(name, &key), part, closed, out);
            }
            match layered(draft.unclaimed) {
                Some(source) => out.push((Place::Unclaimed(name.to_string()), source)),
                None if built => {
                    let none = Expr::new(Span::default(), ExprKind::Literal(Value::Null));
                    out.push((Place::Unclaimed(name.to_string()), Source::Expr(Cow::Owned(none))));
                }
                None => {}
            }
        }
    }
}

/// What unclaimed fields laid in `layers` take: nothing where none were laid, and the lone layer itself where it is a
/// slot's.
pub(crate) fn layered(mut layers: Vec<Source<'_>>) -> Option<Source<'_>> {
    match layers.as_slice() {
        [] => None,
        [Source::Unclaimed(..)] => layers.pop(),
        _ => Some(Source::Layers(layers)),
    }
}

/// What `value` lays down: an object literal's object, a named object's copy, or one leaf. `Err` says why it cannot.
pub(crate) fn part<'e>(
    value: &'e Expr,
    record: bool,
    syms: &mut SymbolTable,
    res: &mut ResourceBuilder,
) -> Result<Part<'e>, String> {
    match &value.kind {
        ExprKind::Object(entries) => {
            let mut draft = Draft {
                built: true,
                record,
                ..Draft::default()
            };
            lay_entries(&mut draft, entries, syms, res)?;
            Ok(Part::Object(draft))
        }
        ExprKind::Field(name) => Ok(match syms.named(name).1 {
            Some(Node::Object(o)) => Part::Object(copied(&o)),
            Some(Node::Leaf(slot)) => Part::Leaf(Source::Slot(slot)),
            // A member of a variant, or a name nothing binds, which resolving it reports.
            None => Part::Leaf(Source::Expr(Cow::Borrowed(value))),
        }),
        _ => Ok(Part::Leaf(Source::Expr(Cow::Borrowed(value)))),
    }
}

/// An object literal's entries, laid in order.
fn lay_entries<'e>(
    draft: &mut Draft<'e>,
    entries: &'e [(Option<String>, Expr)],
    syms: &mut SymbolTable,
    res: &mut ResourceBuilder,
) -> Result<(), String> {
    let mut seen: Vec<&str> = Vec::new();
    for (key, value) in entries {
        let Some(key) = key else {
            spread(draft, value, syms, res)?;
            continue;
        };
        if seen.contains(&key.as_str()) {
            return Err(format!("object literal has a duplicate key `{key}`"));
        }
        seen.push(key);
        draft.put(key, part(value, false, syms, res)?)?;
    }
    Ok(())
}

/// `...value` laid over `draft`: an object as `Draft::lay` says, and a variant with the keys its value has on each
/// row. A name that is no field and no key of the record is an error, and so is any other value.
fn spread<'e>(
    draft: &mut Draft<'e>,
    value: &'e Expr,
    syms: &mut SymbolTable,
    res: &mut ResourceBuilder,
) -> Result<(), String> {
    match &value.kind {
        ExprKind::Field(_) | ExprKind::Object(_) => {}
        _ => {
            return Err(
                "a spread takes a name or an object literal; name the value first, `let v = …; {...v}`".to_string(),
            );
        }
    }
    match part(value, draft.record, syms, res)? {
        Part::Object(mut over) => {
            // `$` leaves `__destination` out, and a merge into the record reaches it.
            if draft.record
                && matches!(&value.kind, ExprKind::Field(name) if name == tree::ROOT)
                && let Some(Node::Object(o)) = syms.node(tree::DESTINATION)
            {
                over.fields
                    .insert(tree::DESTINATION.to_string(), Part::Object(copied(o)));
            }
            draft.lay(over, syms, res)
        }
        Part::Leaf(over) => match over.ty(syms, res)? {
            DataType::Variant => {
                draft.lay_keys(over, &[], syms);
                Ok(())
            }
            // Nothing to lay.
            DataType::Null => Ok(()),
            t => Err(format!("a spread takes an object, not {}", t.spell())),
        },
    }
}

/// The object `o`, copied: its leaves' slots, and its unclaimed fields' slot, at every depth.
pub(crate) fn copied<'e>(o: &Object) -> Draft<'e> {
    Draft {
        fields: o
            .fields
            .iter()
            .map(|(key, node)| {
                let part = match node {
                    Node::Leaf(slot) => Part::Leaf(Source::Slot(*slot)),
                    Node::Object(o) => Part::Object(copied(o)),
                };
                (key.clone(), part)
            })
            .collect(),
        unclaimed: o
            .unclaimed
            .map(|u| Source::Unclaimed(u, o.removed.clone()))
            .into_iter()
            .collect(),
        built: false,
        record: false,
    }
}

impl<'e> Draft<'e> {
    /// Put `part` at `key`, a path under this object, in place of what was there. An object made on the way keeps the
    /// rest of what the unclaimed fields hold at its key, as a write under a key does (rule 3). A value on the way is
    /// no place to write under, as it is not for a write; one that holds nothing, `null`, gives way.
    fn put(&mut self, key: &str, part: Part<'e>) -> Result<(), String> {
        let segs: Vec<Cow<str>> = tree::segments(key).collect();
        let (last, path) = segs.split_last().expect("a key has a segment");
        let mut at = self;
        let mut above = String::new();
        for seg in path {
            let child = at.child(seg);
            tree::push_key(&mut above, seg);
            let entry = at.fields.entry(seg.to_string()).or_insert(Part::Object(child));
            match entry {
                Part::Leaf(Source::Expr(e)) if matches!(e.kind, ExprKind::Literal(Value::Null)) => {
                    *entry = Part::Object(Draft::default());
                }
                Part::Leaf(_) => {
                    return Err(format!(
                        "`{key}` is a path under `{above}`, which the literal lays as a value, and nothing can be \
                         written under it"
                    ));
                }
                Part::Object(_) => {}
            }
            let Part::Object(d) = entry else {
                unreachable!("made an object above")
            };
            at = d;
        }
        at.fields.insert(last.to_string(), part);
        Ok(())
    }

    /// Lay the object `over` over this one: each key that is not null is written here as `key = value` would write it,
    /// and where both hold an object, the same goes for that object's keys.
    fn lay(&mut self, over: Draft<'e>, syms: &mut SymbolTable, res: &mut ResourceBuilder) -> Result<(), String> {
        let named: Vec<String> = over.fields.keys().cloned().collect();
        for (key, part) in over.fields {
            let laid = match (self.fields.remove(&key), part) {
                (Some(Part::Object(mut beneath)), Part::Object(over)) => {
                    beneath.lay(over, syms, res)?;
                    Part::Object(beneath)
                }
                (Some(Part::Object(mut beneath)), Part::Leaf(top)) => {
                    match top.ty(syms, res)? {
                        DataType::Null => {}
                        DataType::Variant | DataType::Struct(..) => beneath.lay_keys(top, &[], syms),
                        t => return Err(unmet(&key, &t.spell(), "an object")),
                    }
                    Part::Object(beneath)
                }
                (Some(Part::Leaf(beneath)), Part::Leaf(top)) => {
                    let (from, to) = (top.ty(syms, res)?, beneath.ty(syms, res)?);
                    if from != DataType::Null && to != DataType::Null && !fits(&from, &to) {
                        return Err(unmet(&key, &from.spell(), &to.spell()));
                    }
                    Part::Leaf(Source::Over(Box::new(top), Box::new(beneath)))
                }
                (None, Part::Leaf(top)) => {
                    let beneath = self.child(&key).unclaimed.into_iter().rev();
                    Part::Leaf(beneath.fold(top, |top, beneath| Source::Over(Box::new(top), Box::new(beneath))))
                }
                (Some(Part::Leaf(beneath)), Part::Object(over)) => match beneath.ty(syms, res)? {
                    DataType::Null => Part::Object(over),
                    // A name that holds a variant keeps that type, whatever is written to it.
                    DataType::Variant | DataType::Struct(..) => {
                        Part::Leaf(Source::Over(Box::new(Source::Whole(over)), Box::new(beneath)))
                    }
                    held => return Err(unmet(&key, "an object", &held.spell())),
                },
                (None, Part::Object(over)) => {
                    let mut child = self.child(&key);
                    child.lay(over, syms, res)?;
                    Part::Object(child)
                }
            };
            self.fields.insert(key, laid);
        }
        // The unclaimed fields laid over may hold a key that this object has as a field. On the rows that have it,
        // that key replaces the field.
        for keys in over.unclaimed {
            self.lay_keys(keys, &named, syms);
        }
        Ok(())
    }

    /// A new object at `key`: what the unclaimed fields laid so far hold there, as its own unclaimed fields.
    fn child(&self, key: &str) -> Draft<'e> {
        Draft {
            fields: BTreeMap::new(),
            unclaimed: self
                .unclaimed
                .iter()
                .filter(|_| takes(self.record, key))
                .map(|u| Source::Member(Box::new(u.clone()), key.to_string()))
                .collect(),
            built: self.built,
            record: false,
        }
    }

    /// Lay `value`, a variant, over this object: each field takes the value's key of its name on the rows the value
    /// holds one, and the value's keys are laid over the unclaimed fields. A key in `named` is not taken from the
    /// value. The unclaimed fields always take the whole value, so one that is no object raises one exception, there.
    fn lay_keys(&mut self, value: Source<'e>, named: &[String], syms: &SymbolTable) {
        // Unclaimed fields with no key say only that the object is open.
        let has_none = |layer: &Source| matches!(layer, Source::Unclaimed(u, _) if syms.is_null(*u));
        if has_none(&value) && !self.unclaimed.is_empty() {
            return;
        }
        self.unclaimed.retain(|layer| !has_none(layer));
        for (key, part) in &mut self.fields {
            if !named.contains(key) && takes(self.record, key) {
                part.lay(Source::Member(Box::new(value.clone()), key.clone()), syms);
            }
        }
        self.unclaimed.push(value);
    }
}

impl<'e> Part<'e> {
    /// Lay `value`, a variant, over this part: a leaf takes it where it holds a value, and an object its keys.
    fn lay(&mut self, value: Source<'e>, syms: &SymbolTable) {
        match self {
            Part::Leaf(beneath) => {
                let under = std::mem::replace(beneath, Source::Slot(crate::core::batch::SLOT_LIVE));
                *beneath = Source::Over(Box::new(value), Box::new(under));
            }
            Part::Object(draft) => draft.lay_keys(value, &[], syms),
        }
    }
}

/// Whether an object, the record or another, takes `key` from data. The record's `__destination` is only the code's.
fn takes(record: bool, key: &str) -> bool {
    !(record && tree::is_destination(key))
}

impl Source<'_> {
    /// Whether it is a key that a spread value may have, or the keys left over, which the code does not name.
    pub(crate) fn is_merged(&self) -> bool {
        match self {
            Source::Over(top, _) => matches!(**top, Source::Member(..)),
            Source::Layers(_) => true,
            _ => false,
        }
    }

    /// The type of its value.
    fn ty(&self, syms: &mut SymbolTable, res: &mut ResourceBuilder) -> Result<DataType, String> {
        source_ir(self, syms, res).map(|ir| ir.ty).map_err(|e| e.message)
    }
}

/// Why a merge cannot lay `key` as `is` over `was`.
fn unmet(key: &str, is: &str, was: &str) -> String {
    format!(
        "`{key}` is {was}, and this merges {is} into it; to change its type, write `name: type = …` with its whole name"
    )
}

/// Whether `name` is a path under `prefix`: `prefix`, a dot, and more.
pub(crate) fn is_under(name: &str, prefix: &str) -> bool {
    name.strip_prefix(prefix)
        .is_some_and(|rest| rest.starts_with('.') || rest.starts_with('['))
}

/// Whether `name` is `prefix` or a path under it. Every name is under the record, `""`.
pub(crate) fn at_or_under(name: &str, prefix: &str) -> bool {
    prefix.is_empty()
        || name
            .strip_prefix(prefix)
            .is_some_and(|rest| rest.is_empty() || rest.starts_with('.') || rest.starts_with('['))
}

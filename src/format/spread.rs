//! The spread kernel: one walk of the name tree for every source of an object's keys. A source, the JSON scanner or a
//! text parser, hands it one key at a time (`enter`, then the value, then `leave`), and the kernel keeps a cursor on
//! the tree the parse declares. A declared leaf takes the value whole into its builder (`typed::TypedBuilder`). A key
//! no node names goes to the unclaimed fields of the object it belongs to, the deepest object at or above the cursor,
//! as the value's encoded bytes (`core::variant`); a JSON object nothing under it names is encoded straight from the
//! scanner, and no key under it is walked. Each object's unclaimed fields are one variant object per row.
//!
//! A key is one key; under `splitDots` the kernel splits it at its dots into a path, once, as it enters it.
//!
//! Keys contradict where a row lays a value at a name twice, or a value at a name and a path under it: the kernel keeps
//! one and marks the row (`KeyContradiction`). A row's unclaimed fields are staged as a small nest of byte runs, so
//! keys of one object that arrive apart (a split key beside a nested object, a repeated key) are one object.

use std::borrow::Cow;
use std::ops::Range;

use crate::core::batch::Batch;
use crate::core::bits;
use crate::core::buffer::{BufferPool, check};
use crate::core::column::{Column, DataType, StrBuilder, VarType};
use crate::core::ctx::Ctx;
use crate::core::error::{ExceptionKind, Read};
use crate::core::id::SlotId;
use crate::core::keys::Keys;
use crate::core::tally::FieldSeen;
use crate::core::variant::{self, Encoded, Value};
use crate::format::json::MAX_NESTING;
use crate::format::json_scan;
use crate::format::tag::{self, Suggestion, Tag};
use crate::format::typed::{self, Cell, Slot, TypedBuilder};
use crate::plan::compile::{Output, ParseObject};
use crate::plan::tree;

/// What the value at a key a source enters is, as far as the walk tells kinds apart.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Arrives {
    Object,
    Text,
    /// Any other value: a number, a bool, an array.
    Other,
}

/// What a source does with the value of the key it entered.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Step {
    /// The value is an object the walk goes into: each of its keys is entered in turn.
    Into,
    /// A declared leaf takes the value whole: `whole` or `text`.
    Whole,
    /// The value goes to unclaimed fields as its encoding: written into `copy`'s buffer, then `copied`.
    Copy,
    /// Nothing keeps the value.
    Skip,
    /// A value that is no object arrived at a declared object's name. Nothing keeps it; `refused` names it.
    Refused,
}

/// A node of the name tree the parse declares, by decoded keys.
/// The keys the schemas a pipeline produces type, under a dynamic parse's target, as a tree of names: a key the parse
/// lays into the unclaimed fields at one of them is converted to its type as it is laid.
#[derive(Debug, Default)]
pub(crate) struct SchemaKeys {
    /// Each name's keys, and its type where a schema types it. The first is the target's.
    nodes: Vec<(std::collections::HashMap<String, usize>, Option<DataType>)>,
}

impl SchemaKeys {
    /// The tree of `typed`, each a name under the target and its type. `None` where `typed` is empty.
    pub(crate) fn new(typed: impl IntoIterator<Item = (String, DataType)>) -> Option<SchemaKeys> {
        let mut keys = SchemaKeys {
            nodes: vec![Default::default()],
        };
        for (name, ty) in typed {
            let mut n = 0;
            for key in tree::segments(&name) {
                n = match keys.nodes[n].0.get(key.as_ref()) {
                    Some(&c) => c,
                    None => {
                        keys.nodes.push(Default::default());
                        let c = keys.nodes.len() - 1;
                        keys.nodes[n].0.insert(key.into_owned(), c);
                        c
                    }
                };
            }
            keys.nodes[n].1 = Some(ty);
        }
        (keys.nodes.len() > 1).then_some(keys)
    }
}

#[derive(Default)]
struct Node {
    children: Keys<String, usize>,
    /// Indexed by the last key entered (0 for none, `i + 1` for the child at `i`): the position among `children` of
    /// the key that came next that last time. It is checked first: when records hold their keys in one order, it finds
    /// each with one comparison.
    follows: Vec<usize>,
    /// The declared field at this name.
    leaf: Option<usize>,
    /// The object at this name that takes the keys under it no node names.
    object: Option<usize>,
    /// The row, plus one, a value last landed at this name, and under it.
    set_row: usize,
    under_row: usize,
}

/// One key of the walk: the node it reached, if the tree holds it, and the object a key under it nothing names goes
/// to, with how many keys of the walk lead to that object.
#[derive(Clone, Copy)]
struct Frame {
    node: Option<usize>,
    home: Option<usize>,
    home_depth: usize,
    /// The value is copied only for a preview's tally: its object is closed and drops it.
    tally_only: bool,
    /// The declared leaf at or above the key, on a row whose leaves are staged.
    staged: Option<usize>,
    /// The name in `Spread::schema` the walk is at, where it names one.
    schema: Option<usize>,
    /// The position among its node's children of the last key entered under it, plus one; 0 before any.
    last: usize,
}

/// An object the parse lays keys into.
struct Unclaimed<'d> {
    out: SlotId,
    closed: bool,
    /// This row's keys.
    stage: Stage<'d>,
    builder: StrBuilder,
}

/// The keys a parse laid into the unclaimed fields, as the record spelled them, in the order the rows introduced them.
#[derive(Default)]
struct Discovered {
    seen: Keys<String, Suggestion>,
}

impl Discovered {
    fn saw(&mut self, name: String, tag: &Tag<'_>) {
        let i = match self.seen.find(&name) {
            Some(i) => i,
            None => {
                check();
                self.seen.push(name, Suggestion::default())
            }
        };
        self.seen.at_mut(i).expect("a found key is held").1.saw(tag);
    }

    /// Each leaf of the encoded value `v`, at `name` and the names under it. When `sniff` is set, its text is a guess at
    /// what it holds, as a key-value pair's is.
    fn saw_all(&mut self, name: String, v: Encoded, sniff: bool) {
        match variant::read(v) {
            Value::Object(entries) => {
                for (k, v) in entries {
                    self.saw_all(tree::child(&name, k), v, sniff);
                }
            }
            _ => match tag::decode(v) {
                Some(tag) if sniff => self.saw(name, &sniffed(&tag)),
                Some(tag) => self.saw(name, &tag),
                None => {}
            },
        }
    }

    /// A name seen as text in some records and as an object holding `#text` in others. XML writes an element with
    /// attributes as an object and one without as text. Its text counts as that `#text`, so the suggestion is the
    /// object, which holds both.
    fn fold_text(&mut self) {
        for i in (0..self.seen.len()).rev() {
            let Some((name, s)) = self.seen.at(i) else { continue };
            let text = tree::child(name, typed::TEXT);
            let counts = s.counts();
            if counts.objects + counts.arrays > 0 || self.seen.find(&text).is_none() {
                continue;
            }
            let (_, s) = self.seen.take(i).expect("a held entry");
            let at = self.seen.find(&text).expect("found above");
            self.seen.at_mut(at).expect("a found key is held").1.absorb(&s);
        }
    }
}

/// `tag` with each text in it read as `sniff_scalar` reads it.
fn sniffed<'t>(tag: &'t Tag<'_>) -> Tag<'t> {
    match tag {
        Tag::Str(s) => sniff_scalar(s),
        Tag::Array(elements) => Tag::Array(elements.iter().map(|e| e.as_ref().map(sniffed)).collect()),
        tag => tag.clone(),
    }
}

/// One batch's walk. `'d` is the batch's lifetime: a staged key or value may borrow straight from a row's
/// bytes, so `collapse` must run before that borrow ends.
pub(crate) struct Spread<'d> {
    nodes: Vec<Node>,
    fields: Vec<(SlotId, DataType, String, TypedBuilder)>,
    objects: Vec<Unclaimed<'d>>,
    split_dots: bool,
    rows: usize,
    /// The rows a guard selected, which are the rows the parse read: what a tally counts its fields against.
    read: usize,
    /// The row being walked.
    row: usize,
    keys: Vec<Cow<'d, str>>,
    /// One per key in `keys`, after the root's.
    frames: Vec<Frame>,
    /// How many keys each `enter` pushed: more than one where it split a key.
    groups: Vec<usize>,
    /// This row's copied values; a staged value is a range of it.
    arena: Vec<u8>,
    copy_start: usize,
    /// Scratch for encoding one row's unclaimed fields.
    out: Vec<u8>,
    /// Rows where a value that is no object arrived at an object's name, with that object's node, the key and the
    /// value. Marked at `collapse`.
    not_objects: Vec<(usize, usize, String, Option<String>)>,
    /// Rows whose keys contradict, with the later key of each pair. Marked at `collapse`.
    contradictions: Vec<(usize, String)>,
    /// Whether each of `fields` is `Output::unclaimed`.
    unclaimed: Vec<bool>,
    /// The row's values at declared leaves, by their names, on a row that stages them: one where two objects arrive at
    /// a leaf, which join as they do in the unclaimed fields, or a preview's, whose tally the walk keeps.
    leaves: Stage<'d>,
    /// Whether two objects arrived at a leaf that is not staged, so the row is walked again.
    joins: bool,
    /// Whether this is that second walk.
    joining: bool,
    /// How many of `contradictions`, `not_objects` and `misfits` the rows before this one left.
    before: [usize; 3],
    /// Kept only for a preview.
    discovered: Option<Discovered>,
    /// Whether the parse's values are text. A preview reads them as `sniff_scalar` does, to suggest a type.
    sniffs: bool,
    /// What the row just scanned lost, which `parse_batch` marks.
    pub(crate) lost: Lost,
    /// The keys a produced schema types: a value laid at one of them is converted to its type.
    schema: Option<std::sync::Arc<SchemaKeys>>,
    /// Rows where a value laid at a key `schema` types did not fit its type, with the key, the value and the type.
    /// Marked at `collapse`.
    misfits: Vec<(usize, String, String, DataType)>,
    /// A `datetime` key's reading, as `TypedBuilder` keeps it.
    hint: usize,
    now: i64,
}

/// What a row's read lost. Each is a warning on the row.
#[derive(Copy, Clone, Default, Debug, PartialEq)]
pub(crate) struct Lost {
    /// Text that names no character became U+FFFD.
    pub(crate) replaced: bool,
    /// A number an f64 cannot hold became no value.
    pub(crate) non_finite: bool,
}

impl<'d> Spread<'d> {
    /// `objects` take the keys `fields` does not name. Where `ctx` tallies
    /// fields, for a preview, it also keeps what each unclaimed key held.
    fn new(rows: usize, fields: &[Output], objects: &[ParseObject], split_dots: bool, ctx: &mut Ctx) -> Self {
        let mut s = Spread {
            nodes: vec![Node::default()],
            fields: Vec::with_capacity(fields.len()),
            objects: Vec::with_capacity(objects.len()),
            split_dots,
            rows,
            read: rows,
            row: 0,
            keys: Vec::new(),
            frames: Vec::new(),
            groups: Vec::new(),
            arena: Vec::new(),
            copy_start: 0,
            out: Vec::new(),
            not_objects: Vec::new(),
            contradictions: Vec::new(),
            unclaimed: Vec::with_capacity(fields.len()),
            leaves: Stage::default(),
            joins: false,
            joining: false,
            before: [0; 3],
            discovered: ctx.fields.is_some().then(Discovered::default),
            sniffs: false,
            lost: Lost::default(),
            schema: objects
                .iter()
                .find(|o| o.name.is_empty())
                .and_then(|o| o.schema.clone()),
            misfits: Vec::new(),
            hint: 0,
            now: ctx.now.as_micros(),
        };
        for (i, f) in fields.iter().enumerate() {
            let n = s.node_at(&f.name);
            s.nodes[n].leaf = Some(i);
            let builder = TypedBuilder::new(&f.ty, f.time_source.as_ref(), ctx.now.as_micros(), rows, ctx.pool);
            s.fields.push((f.slot, f.ty.clone(), f.name.clone(), builder));
            s.unclaimed.push(f.unclaimed);
        }
        for (i, o) in objects.iter().enumerate() {
            let n = s.node_at(&o.name);
            s.nodes[n].object = Some(i);
            s.objects.push(Unclaimed {
                out: o.out,
                closed: o.closed,
                stage: Stage::default(),
                builder: StrBuilder::new(ctx.pool, VarType::Variant, rows),
            });
        }
        s.reset();
        s
    }

    /// The node at `name`, made where the tree does not hold it yet.
    fn node_at(&mut self, name: &str) -> usize {
        let mut n = 0;
        if name.is_empty() {
            return n;
        }
        for key in tree::segments(name) {
            n = match self.nodes[n].children.get(&key).copied() {
                Some(c) => c,
                None => {
                    let c = self.nodes.len();
                    self.nodes.push(Node::default());
                    self.nodes[n].children.push(key.into_owned(), c);
                    c
                }
            };
        }
        n
    }

    /// The child of `n` at `key`, and its position. The key that followed the child `last` names (`Frame::last`) the
    /// last time is tried first.
    fn child_after(&mut self, n: usize, last: usize, key: &str) -> Option<(usize, usize)> {
        let node = &mut self.nodes[n];
        let predicted = node.follows.get(last).copied().unwrap_or(usize::MAX);
        let at = match node.children.at(predicted) {
            Some((k, _)) if k == key => predicted,
            _ => {
                let at = node.children.find(key)?;
                if node.follows.len() <= last {
                    node.follows.resize(last + 1, usize::MAX);
                }
                node.follows[last] = at;
                at
            }
        };
        node.children.at(at).map(|&(_, c)| (c, at))
    }

    /// The walk at the root, with no key entered.
    fn reset(&mut self) {
        self.keys.clear();
        self.groups.clear();
        self.frames.clear();
        let home = self.nodes[0].object;
        self.frames.push(Frame {
            node: Some(0),
            home,
            home_depth: 0,
            tally_only: false,
            staged: None,
            schema: self.schema.as_ref().map(|_| 0),
            last: 0,
        });
    }

    /// Start walking row `row`, a row after the last one walked. A source calls it before the row's first key.
    pub(crate) fn row(&mut self, row: usize, pool: &mut BufferPool) {
        while self.row < row {
            self.flush(pool);
            self.row += 1;
            check();
        }
        self.before = [self.contradictions.len(), self.not_objects.len(), self.misfits.len()];
        self.reset();
    }

    /// Whether the row just walked is to be walked again, to join the objects at a leaf. What it laid is taken back; a
    /// leaf's builder takes back a row by itself.
    fn again(&mut self) -> bool {
        if !std::mem::take(&mut self.joins) {
            return false;
        }
        let [contradictions, not_objects, misfits] = self.before;
        self.contradictions.truncate(contradictions);
        self.not_objects.truncate(not_objects);
        self.misfits.truncate(misfits);
        self.objects.iter_mut().for_each(|o| o.stage.clear());
        self.leaves.clear();
        self.arena.clear();
        for node in &mut self.nodes {
            (node.set_row, node.under_row) = (0, 0);
        }
        self.reset();
        self.joining = true;
        true
    }

    /// Enter `key` of the object the walk is at, whose value `arrives`: an object the walk can go into, text, or
    /// another value. Each `enter` is followed by the value the step asks for and then `leave`. Text at a declared
    /// object is entered at its `#text`, as the table converts it (`typed::TEXT`).
    pub(crate) fn enter(&mut self, key: Cow<'d, str>, arrives: Arrives) -> Step {
        let mut n = 1;
        if self.splits() && key.contains('.') {
            n = 0;
            match key {
                Cow::Borrowed(k) => k.split('.').for_each(|p| {
                    self.push(Cow::Borrowed(p));
                    n += 1;
                }),
                Cow::Owned(k) => k.split('.').for_each(|p| {
                    self.push(Cow::Owned(p.to_string()));
                    n += 1;
                }),
            }
        } else {
            self.push(key);
        }
        while arrives == Arrives::Text && self.takes_text() {
            self.push(Cow::Borrowed(typed::TEXT));
            n += 1;
        }
        self.groups.push(n);
        self.decide(arrives == Arrives::Object)
    }

    /// Whether a key of the object the walk is at splits at its dots: not in a declared leaf, which is whole.
    fn splits(&self) -> bool {
        self.split_dots && self.frames.last().is_none_or(|f| f.staged.is_none())
    }

    /// Whether the walk's key is a declared object that takes text as its `#text` (`typed::takes_text`).
    fn takes_text(&self) -> bool {
        let Some(n) = self.frames.last().and_then(|f| f.node) else {
            return false;
        };
        let node = &self.nodes[n];
        let open = node.object.is_some_and(|o| !self.objects[o].closed);
        typed::takes_text(open, node.children.iter().map(|(k, _)| k.as_str()))
    }

    /// Leave the key `enter` entered last.
    pub(crate) fn leave(&mut self) {
        let n = self.groups.pop().expect("a key was entered");
        self.keys.truncate(self.keys.len() - n);
        self.frames.truncate(self.frames.len() - n);
    }

    fn push(&mut self, key: Cow<'d, str>) {
        let parent = *self.frames.last().expect("the root's frame");
        let depth = self.keys.len();
        // Past the nesting bound the rest of a name is one key, which no node names.
        let found = match depth + 1 < MAX_NESTING {
            true => parent.node.and_then(|n| self.child_after(n, parent.last, &key)),
            false => None,
        };
        if let Some((_, at)) = found {
            self.frames.last_mut().expect("the root's frame").last = at + 1;
        }
        let node = found.map(|(c, _)| c);
        let (home, home_depth) = match node.and_then(|n| self.nodes[n].object) {
            Some(o) => (Some(o), depth + 1),
            None => (parent.home, parent.home_depth),
        };
        let schema = match (&self.schema, parent.schema) {
            (Some(keys), Some(n)) => keys.nodes[n].0.get(key.as_ref()).copied(),
            _ => None,
        };
        let leaf = node.and_then(|n| self.nodes[n].leaf);
        let staged = leaf.filter(|&i| self.joining || self.unclaimed[i] && self.discovered.is_some());
        self.frames.push(Frame {
            staged: parent.staged.or(staged),
            node,
            home,
            home_depth,
            tally_only: parent.tally_only,
            schema,
            last: 0,
        });
        self.keys.push(key);
        check();
    }

    fn decide(&mut self, object: bool) -> Step {
        let f = *self.frames.last().expect("a key was entered");
        if f.staged.is_some() {
            return match object && self.leaves.holds(&stage_path(&self.keys, 0), &self.arena) {
                true => Step::Into,
                false => Step::Copy,
            };
        }
        if let Some(n) = f.node {
            let node = &self.nodes[n];
            if node.leaf.is_some() {
                self.joins |= object && node.set_row == self.row + 1;
                return Step::Whole;
            }
            if object {
                return Step::Into;
            }
            if node.object.is_some() {
                if self.stamp() {
                    self.contradicted();
                }
                self.not_objects.push((self.row, n, spelled(&self.keys), None));
                return Step::Refused;
            }
        }
        let Some(home) = f.home else {
            return Step::Skip;
        };
        if self.objects[home].closed && !f.tally_only {
            if self.discovered.is_none() {
                return Step::Skip;
            }
            self.frames.last_mut().expect("a key was entered").tally_only = true;
        }
        // An object a schema types keys under is walked, so each of them is converted as it is laid.
        let typed_under = f
            .schema
            .is_some_and(|n| self.schema.as_ref().is_some_and(|k| !k.nodes[n].0.is_empty()));
        if object && !f.tally_only && !self.objects[home].closed && (typed_under || self.holds(home, f.home_depth)) {
            return Step::Into;
        }
        Step::Copy
    }

    /// Where a declared leaf's value is written, whole.
    pub(crate) fn whole<'s>(&'s mut self, pool: &'s mut BufferPool) -> Slot<'s> {
        let i = self.stamped();
        Slot::new(&mut self.fields[i].3, self.row, pool)
    }

    /// The declared leaf at the walk's key took a value with nothing in it: null, as if the key had not arrived.
    pub(crate) fn nothing(&mut self, pool: &mut BufferPool) {
        let i = self.leaf();
        self.fields[i].3.set_null(self.row, pool);
        let n = self.frames.last().and_then(|f| f.node).expect("a leaf was entered");
        self.nodes[n].set_row = 0;
    }

    /// Write a declared leaf's scalar value.
    pub(crate) fn whole_scalar(&mut self, tag: &Tag<'_>, pool: &mut BufferPool) {
        let i = self.stamped();
        self.fields[i].3.set(self.row, Cell::Tag(tag), pool);
    }

    /// The declared leaf at the walk's key, stamped as written on this row.
    fn stamped(&mut self) -> usize {
        let i = self.leaf();
        if self.stamp() {
            self.contradicted();
        }
        i
    }

    /// A key repeats at `path` inside the value at the walk's key: a contradiction, where the parse keeps that key.
    pub(crate) fn repeated(&mut self, path: &[Cow<'_, str>]) {
        let f = *self.frames.last().expect("a key was entered");
        let leaf = f.node.and_then(|n| self.nodes[n].leaf);
        if f.tally_only || leaf.is_some_and(|i| !keeps(&self.fields[i].1, path)) {
            return;
        }
        let mut name = spelled(&self.keys);
        path.iter().for_each(|k| tree::push_key(&mut name, k));
        self.contradictions.push((self.row, name));
        check();
    }

    /// A declared leaf's value, as text: straight into its builder.
    pub(crate) fn text(&mut self, text: &str, quoted: bool, pool: &mut BufferPool) {
        let i = self.leaf();
        if self.stamp() {
            self.contradicted();
        }
        self.fields[i].3.set(self.row, Cell::Text { text, quoted }, pool);
    }

    fn leaf(&self) -> usize {
        let n = self.frames.last().and_then(|f| f.node).expect("a leaf was entered");
        self.nodes[n].leaf.expect("a leaf was entered")
    }

    /// Stage text for field `index` of the `fields` `new` was given, on the row being walked: for a parser whose
    /// names its configuration fixes, which resolves each once.
    pub(crate) fn set_text_at(&mut self, index: usize, text: &str, quoted: bool, pool: &mut BufferPool) {
        self.fields[index].3.set(self.row, Cell::Text { text, quoted }, pool);
    }

    /// The buffer a `Copy` value's encoding is written into, how many keys deep it sits (an object the value holds
    /// has its keys at that depth), and whether a key under it splits at its dots.
    pub(crate) fn copy(&mut self) -> (&mut Vec<u8>, usize, bool) {
        self.copy_start = self.arena.len();
        let splits = self.splits();
        (&mut self.arena, self.keys.len(), splits)
    }

    /// The value written since `copy` is not kept: it was null, or the source walks it instead.
    pub(crate) fn uncopy(&mut self) {
        self.arena.truncate(self.copy_start);
    }

    /// Lay the value written since `copy`.
    pub(crate) fn copied(&mut self) {
        self.lay(None);
    }

    /// A `Copy` value that is text.
    pub(crate) fn copy_text(&mut self, text: &str, quoted: bool) {
        let guess = self.discovered.is_some().then(|| text_tag(text, quoted));
        variant::put_str(self.copy().0, text);
        self.lay(guess);
    }

    /// Lay the value written since `copy` into its object's unclaimed fields. A preview tallies `guess`, else what the
    /// value holds.
    fn lay(&mut self, guess: Option<Tag<'_>>) {
        let range = self.copy_start..self.arena.len();
        let f = *self.frames.last().expect("a key was entered");
        let declared = f.staged.is_some_and(|i| !self.unclaimed[i]);
        if let Some(discovered) = (self.discovered.as_mut()).filter(|_| !declared && !self.joining) {
            let name = spelled(&self.keys);
            match &guess {
                Some(g) => discovered.saw(name, g),
                None => discovered.saw_all(name, Encoded::check(&self.arena[range.clone()]), self.sniffs),
            }
        }
        if f.tally_only {
            self.arena.truncate(range.start);
            return;
        }
        if f.staged.is_some() {
            let hit = self.stamp() | self.leaves.insert(&stage_path(&self.keys, 0), range, &self.arena);
            if hit {
                self.contradicted();
            }
            return;
        }
        let range = match f.schema.and_then(|n| self.schema.as_ref()?.nodes[n].1.clone()) {
            Some(to) => self.convert(range, &to),
            None => range,
        };
        let home = f.home.expect("a copied value has an object");
        let mut hit = self.stamp();
        let path = stage_path(&self.keys, f.home_depth);
        hit |= self.objects[home].stage.insert(&path, range, &self.arena);
        if hit {
            self.contradicted();
        }
    }

    /// Converts the value at `range` of the arena in place to `to`, the schema's type for the walk's key. A value that
    /// does not fit becomes null and is a misfit on the row. A value already of type `to` is left as it is.
    fn convert(&mut self, range: Range<usize>, to: &DataType) -> Range<usize> {
        let Some(tag) = tag::decode(Encoded::check(&self.arena[range.clone()])) else {
            return range;
        };
        let already = matches!(
            (&tag, to),
            (Tag::Str(_), DataType::Str)
                | (Tag::I64(_), DataType::I64)
                | (Tag::F64(_), DataType::F64)
                | (Tag::Bool(_), DataType::Bool)
                | (Tag::DateTime(_), DataType::DateTime)
        );
        if already {
            return range;
        }
        let mut out = Vec::new();
        if !typed::encode_as(&tag, to, &mut self.hint, self.now, &mut out) {
            let value = tag::json_text(Encoded::check(&self.arena[range.clone()]));
            self.misfits.push((self.row, spelled(&self.keys), value, to.clone()));
        }
        self.arena.truncate(range.start);
        self.arena.extend_from_slice(&out);
        range.start..self.arena.len()
    }

    /// The type the tree declares at node `n`.
    fn type_at(&self, n: usize) -> DataType {
        let node = &self.nodes[n];
        if let Some(l) = node.leaf {
            return self.fields[l].1.clone();
        }
        let fields = node
            .children
            .iter()
            .map(|(k, c)| (k.clone(), self.type_at(*c)))
            .collect();
        DataType::Struct(fields, node.object.is_some_and(|o| !self.objects[o].closed))
    }

    /// Walk `entries`, a variant object's, as the row's keys, each made a key of the walk by `key`. Under split dots
    /// an object is walked rather than copied, so each key in it splits.
    pub(crate) fn walk<'v>(
        &mut self,
        entries: variant::Entries<'v>,
        key: impl Fn(&'v str) -> Cow<'d, str> + Copy,
        pool: &mut BufferPool,
    ) {
        for (k, v) in entries {
            self.walk_key(key(k), v, key, pool);
        }
    }

    /// Walk `v` at `k` of the object the walk is at, each key under it made a key of the walk by `key`.
    fn walk_key<'v>(
        &mut self,
        k: Cow<'d, str>,
        v: Encoded<'v>,
        key: impl Fn(&'v str) -> Cow<'d, str> + Copy,
        pool: &mut BufferPool,
    ) {
        let value = variant::read(v);
        let arrives = match value {
            Value::Object(_) => Arrives::Object,
            Value::Str(_) => Arrives::Text,
            _ => Arrives::Other,
        };
        match self.enter(k, arrives) {
            Step::Into => {
                if let Value::Object(inner) = value {
                    self.walk(inner, key, pool);
                }
            }
            Step::Whole => tag::emit(v, &mut self.whole(pool)),
            Step::Copy if arrives == Arrives::Object && self.splits() => {
                if let Value::Object(inner) = value {
                    self.walk(inner, key, pool);
                }
            }
            Step::Copy => {
                self.copy().0.extend_from_slice(v.bytes());
                self.copied();
            }
            Step::Refused => self.refused(v),
            Step::Skip => {}
        }
        self.leave();
    }

    /// Note a value landing at the walk's key: under every name above it, and at the key's own node. Whether that
    /// contradicts what the row laid there before.
    fn stamp(&mut self) -> bool {
        let r = self.row + 1;
        let mut hit = false;
        // A staged leaf and what is under it are `leaves`' to judge.
        let top = self
            .frames
            .iter()
            .position(|f| f.staged.is_some())
            .unwrap_or(self.frames.len() - 1);
        for f in &self.frames[1..top] {
            if let Some(n) = f.node {
                let node = &mut self.nodes[n];
                hit |= node.set_row == r;
                node.under_row = r;
            }
        }
        if let (Some(n), None) = (self.frames[top].node, self.frames[top].staged) {
            let node = &mut self.nodes[n];
            hit |= node.set_row == r || node.under_row == r;
            node.set_row = r;
        }
        hit
    }

    /// The value that arrived at the key `enter` just refused, where the schema declares an object: kept so the row's
    /// mark can show it.
    pub(crate) fn refused(&mut self, value: Encoded) {
        self.not_objects.last_mut().expect("a refused key").3 = Some(tag::json_text(value));
    }

    fn contradicted(&mut self) {
        self.contradictions.push((self.row, spelled(&self.keys)));
        check();
    }

    /// Whether the unclaimed fields of `home` hold a value at the walk's key.
    fn holds(&self, home: usize, home_depth: usize) -> bool {
        let path = stage_path(&self.keys, home_depth);
        self.objects[home].stage.holds(&path, &self.arena)
    }

    /// Write the row's unclaimed fields, one object per row, and clear them for the next.
    fn flush(&mut self, pool: &mut BufferPool) {
        if self.leaves.keys.iter().next().is_some() {
            for (_, _, name, builder) in &mut self.fields {
                let path: Vec<_> = tree::segments(name).collect();
                self.out.clear();
                if self.leaves.write_at(&path, &self.arena, &mut self.out) {
                    // SAFETY: every string and key a stage has was written from a `&str`, or from an `Encoded`.
                    let written = unsafe { Encoded::unchecked(&self.out) };
                    tag::emit(written, &mut Slot::new(builder, self.row, pool));
                }
            }
            self.leaves.clear();
        }
        for o in &mut self.objects {
            self.out.clear();
            if o.stage.write(&self.arena, &mut self.out) > 0 {
                // SAFETY: every string and key a stage has was written from a `&str`, or from an `Encoded`.
                let written = unsafe { Encoded::unchecked(&self.out) };
                o.builder.push_encoded(pool, written);
            } else {
                o.builder.push_null();
            }
            o.stage.clear();
        }
        self.arena.clear();
    }

    /// Every staged field as its final `Column`, with its slot, marking each declared-type exception as a
    /// `UnparsableField` on that row, and each row whose keys contradict as a `KeyContradiction`. Each object's
    /// unclaimed fields are last: one object per row of the keys laid there, null where a row has none.
    /// Each exception names what it read under `input`.
    fn collapse(mut self, ctx: &mut Ctx, input: SlotId) -> Vec<(SlotId, Column)> {
        while self.row < self.rows {
            self.flush(ctx.pool);
            self.row += 1;
        }
        for (row, key) in std::mem::take(&mut self.contradictions) {
            let read = vec![Read::new(Some((input, key.clone())), None)];
            ctx.errors
                .raise(row, Some(ctx.function), None, ExceptionKind::KeyContradiction { key })
                .read = read;
        }
        for (row, n, key, value) in std::mem::take(&mut self.not_objects) {
            let field = self.objects[self.nodes[n].object.expect("an object's node")].out;
            let kind = ExceptionKind::UnparsableField { to: self.type_at(n) };
            ctx.raise_at(row, field, kind).read = vec![Read::new(Some((input, key)), value)];
        }
        if let Some(root) = self.nodes[0].object {
            let field = self.objects[root].out;
            for (row, key, value, to) in std::mem::take(&mut self.misfits) {
                let kind = ExceptionKind::UnparsableField { to };
                ctx.raise_at(row, field, kind).read = vec![Read::new(Some((input, key)), Some(value))];
            }
        }
        if let Some(tally) = ctx.fields.as_deref_mut() {
            tally.parsed(ctx.function, self.read as u32);
        }
        let (rows, read) = (self.rows, self.read as u32);
        let mut out: Vec<(SlotId, Column)> = Vec::with_capacity(self.fields.len() + self.objects.len());
        for ((slot, pinned, name, stage), unclaimed) in self.fields.into_iter().zip(self.unclaimed) {
            let counts = stage.counts();
            let (col, failed) = stage.finish(rows, ctx.pool);
            let n = failed.len() as u32;
            for (row, value) in failed {
                let to = pinned.clone();
                let kind = match unclaimed {
                    true => ExceptionKind::CoercionRefused { to },
                    false => ExceptionKind::UnparsableField { to },
                };
                ctx.raise_at(row, slot, kind).read = vec![Read::new(Some((input, name.clone())), value)];
            }
            if let (Some(tally), false) = (ctx.fields.as_deref_mut(), unclaimed) {
                tally.saw(FieldSeen {
                    name,
                    declared: true,
                    suggested: pinned,
                    rows: read,
                    counts,
                    failed: n,
                });
            }
            out.push((slot, col));
        }
        if let (Some(mut discovered), Some(tally)) = (self.discovered, ctx.fields.as_deref_mut()) {
            // Only XML writes one element as text or as an object holding `#text`.
            if self.sniffs {
                discovered.fold_text();
            }
            for (name, s) in discovered.seen {
                tally.saw(FieldSeen {
                    name,
                    declared: false,
                    suggested: s.suggest(),
                    rows: read,
                    counts: s.counts(),
                    failed: 0,
                });
            }
        }
        for o in self.objects {
            out.push((o.out, o.builder.finish()));
        }
        out
    }
}

/// Whether each row is selected by `guard` and kept by `live` (`Instr::live`); a missing one selects every row. A
/// parser visits only these: a row it skips lays nothing, so its unclaimed fields stay as they were and its fields are
/// null. The guard's blend discards that null, and the serializer never reads a dropped row.
pub(crate) fn selected(batch: &Batch, guard: Option<SlotId>, live: Option<SlotId>) -> Vec<bool> {
    let mut rows = vec![true; batch.rows()];
    for mask in [guard, live].into_iter().flatten() {
        let mask = batch.peek(mask).bool().expect("a guard is Bool");
        for (r, keep) in rows.iter_mut().enumerate() {
            *keep &= mask.validity.is_valid(r) && bits::get_row(mask.values, r);
        }
    }
    rows
}

/// One format's reading of a row into a `Spread`. A scanner is made once per batch, which is where its format's
/// per-batch setup goes.
pub(crate) trait Scanner {
    /// The parser's name, as the pipeline calls it.
    const NAME: &'static str;
    /// What a row's scan reuses from the last row's, borrowing the row's bytes.
    type Scratch<'d>: Default;
    /// Whether the scanner's values are text, each a guess at what it holds, as a key-value pair's is.
    const SNIFFS: bool = false;

    /// Whether a key splits at its dots into a path.
    fn split_dots(&self) -> bool {
        false
    }

    /// Lay row `row` of `input` into `spread`, starting the row with `Spread::row` before its first key. `None` where
    /// the row holds nothing to parse, and otherwise whether it parsed.
    fn scan<'d>(
        &self,
        input: &'d Column,
        row: usize,
        scratch: &mut Self::Scratch<'d>,
        spread: &mut Spread<'d>,
        pool: &mut BufferPool,
    ) -> Option<bool>;
}

/// Scan every row `taken` selects into `outputs` and the unclaimed fields of `objects`. A row that does not parse is
/// marked on `input_slot` with a parse exception.
pub(crate) fn parse_batch<S: Scanner>(
    scanner: S,
    input_slot: SlotId,
    outputs: &[Output],
    objects: &[ParseObject],
    taken: &[bool],
    batch: &mut Batch,
    ctx: &mut Ctx,
) {
    let rows = batch.rows();
    // A scanner reads rows, and a `__source` field every record shares is one value.
    batch.expand(input_slot, ctx.pool);
    let collapsed = {
        let mut spread = Spread::new(rows, outputs, objects, scanner.split_dots(), ctx);
        spread.sniffs = S::SNIFFS;
        spread.read = taken.iter().filter(|&&l| l).count();
        let input = batch.peek(input_slot);
        let mut scratch = S::Scratch::default();
        let start = ctx.errors.len();
        for row in (0..rows).filter(|&r| taken[r]) {
            let mut parsed = scanner.scan(input, row, &mut scratch, &mut spread, ctx.pool);
            if spread.again() {
                parsed = scanner.scan(input, row, &mut scratch, &mut spread, ctx.pool);
                spread.joining = false;
            }
            if parsed == Some(false) {
                let kind = ExceptionKind::Unparsable;
                // The record is spelled only where it did not parse: a repair names its source alone.
                let a = ctx.raise_at(row, input_slot, kind);
                (a.call, a.read) = (S::NAME, vec![Read::of(Some(input_slot), input, row)]);
            }
            let lost = std::mem::take(&mut spread.lost);
            if lost.replaced {
                ctx.raise_at(row, input_slot, ExceptionKind::InvalidUtf8);
            }
            if lost.non_finite {
                ctx.raise_at(row, input_slot, ExceptionKind::NaN);
            }
        }
        ctx.errors.fill_from(start, S::NAME, |_| {
            vec![Read::new(Some((input_slot, String::new())), None)]
        });
        spread.collapse(ctx, input_slot)
    };
    for (slot, col) in collapsed {
        batch.put(slot, col, ctx.pool);
    }
}

/// `keys` as one name.
fn spelled(keys: &[Cow<'_, str>]) -> String {
    let mut name = String::new();
    for k in keys {
        tree::push_key(&mut name, k);
    }
    name
}

/// The path to the walk's key from the object `home_depth` keys down: a key at each level, the rest of the name one key
/// past the nesting bound.
fn stage_path<'k, 'd>(keys: &'k [Cow<'d, str>], home_depth: usize) -> Cow<'k, [Cow<'d, str>]> {
    let cut = MAX_NESTING - 1;
    if keys.len() <= cut {
        return Cow::Borrowed(&keys[home_depth..]);
    }
    let rest = tree::rest_key(&spelled(&keys[cut..])).into_owned();
    let mut path = keys[home_depth..cut].to_vec();
    path.push(Cow::Owned(rest));
    Cow::Owned(path)
}

enum Held<'d> {
    /// A value, encoded there in the row's arena.
    Value(Range<usize>),
    Object(Stage<'d>),
}

impl Held<'_> {
    /// Append it. Returns whether it has anything in it.
    fn write(&self, arena: &[u8], out: &mut Vec<u8>) -> bool {
        match self {
            Held::Value(range) => {
                out.extend_from_slice(&arena[range.clone()]);
                arena[range.start] != variant::NULL
            }
            Held::Object(inner) => inner.write(arena, out) > 0,
        }
    }
}

/// One row's keys of an object, laid at their names, in time linear in their number. A key written again leaves a hole
/// where it was and lands at the end.
#[derive(Default)]
struct Stage<'d> {
    keys: Keys<Cow<'d, str>, Held<'d>>,
}

impl<'d> Stage<'d> {
    /// The object at `range` of the arena, as a level to lay more into; nothing where it holds no object.
    fn of(range: &Range<usize>, arena: &[u8]) -> Stage<'d> {
        let mut stage = Stage::default();
        if let Value::Object(entries) = variant::read(Encoded::check(&arena[range.clone()])) {
            for (k, v) in entries {
                let at = v.bytes().as_ptr() as usize - arena.as_ptr() as usize;
                stage.push(Cow::Owned(k.to_string()), Held::Value(at..at + v.bytes().len()));
            }
        }
        stage
    }

    fn clear(&mut self) {
        self.keys.clear();
    }

    /// Lay `value` at `path`: inside the object at its first key, made where nothing is there, replacing what is at the
    /// rest. Whether that contradicts what this row laid there: a value at a name this row set, or under a value.
    fn insert(&mut self, path: &[Cow<'d, str>], value: Range<usize>, arena: &[u8]) -> bool {
        let (key, rest) = path.split_first().expect("a key");
        let at = self.keys.find(key);
        if rest.is_empty() {
            if let Some(i) = at {
                self.keys.take(i);
            }
            self.push(key.clone(), Held::Value(value));
            return at.is_some();
        }
        let (i, hit) = match at {
            None => (self.push(key.clone(), Held::Object(Stage::default())), false),
            Some(i) => {
                let (_, held) = self.keys.at_mut(i).expect("a found key is held");
                let mut hit = false;
                if let Held::Value(range) = held {
                    hit = !variant::is_object(Encoded::check(&arena[range.clone()]));
                    *held = Held::Object(Stage::of(range, arena));
                }
                (i, hit)
            }
        };
        let Some((_, Held::Object(inner))) = self.keys.at_mut(i) else {
            unreachable!("made an object above")
        };
        inner.insert(rest, value, arena) | hit
    }

    /// Whether a value sits at `path`.
    fn holds(&self, path: &[Cow<'d, str>], arena: &[u8]) -> bool {
        let (key, rest) = path.split_first().expect("a key");
        let Some((_, held)) = self.keys.find(key).and_then(|i| self.keys.at(i)) else {
            return false;
        };
        match held {
            _ if rest.is_empty() => true,
            Held::Object(inner) => inner.holds(rest, arena),
            Held::Value(range) => {
                let mut b = Encoded::check(&arena[range.clone()]);
                for k in rest {
                    match variant::member(b, k) {
                        Some(m) => b = m,
                        None => return false,
                    }
                }
                true
            }
        }
    }

    /// Append what is at `path`. Whether anything is.
    fn write_at(&self, path: &[Cow<'_, str>], arena: &[u8], out: &mut Vec<u8>) -> bool {
        let (key, rest) = path.split_first().expect("a key");
        match self.keys.find(key).and_then(|i| self.keys.at(i)) {
            Some((_, Held::Object(inner))) if !rest.is_empty() => inner.write_at(rest, arena, out),
            Some((_, held)) => held.write(arena, out),
            None => false,
        }
    }

    /// Append this level as an object, leaving out an object under it that holds nothing. How many keys it holds.
    fn write(&self, arena: &[u8], out: &mut Vec<u8>) -> usize {
        let open = variant::begin_object(out);
        let mut count = 0;
        for (key, held) in self.keys.iter() {
            let mark = out.len();
            variant::put_key(out, key);
            match held.write(arena, out) {
                true => count += 1,
                false => out.truncate(mark),
            }
        }
        variant::end(out, open, count);
        count
    }

    fn push(&mut self, key: Cow<'d, str>, held: Held<'d>) -> usize {
        check();
        self.keys.push(key, held)
    }
}

/// The `Tag` a preview guesses for one text field: verbatim `Str` if explicitly quoted (quoting is the author's signal
/// "this is text"), else sniffed.
fn text_tag(text: &str, quoted: bool) -> Tag<'_> {
    match quoted {
        true => Tag::Str(Cow::Borrowed(text)),
        false => sniff_scalar(text),
    }
}

/// Whether a value of type `ty` keeps the key at `path`: a closed object keeps only the keys its fields are at.
fn keeps(mut ty: &DataType, path: &[Cow<'_, str>]) -> bool {
    for key in path {
        while let DataType::Array(t) = ty {
            ty = t;
        }
        match ty {
            DataType::Struct(fields, open) => match fields.iter().find(|(name, _)| name == key) {
                Some((_, t)) => ty = t,
                None => return *open,
            },
            _ => return true,
        }
    }
    true
}

/// This row's text, or `None` when the row is null.
pub(crate) fn row_text(col: &Column, row: usize) -> Option<&str> {
    let text = col.str().ok()?;
    text.validity.is_valid(row).then(|| text.get(row))
}

// -- sniffing ------------------------------------------------------------------
//
// CSV, KeyValue and Grok have no syntax that types a value; every value is text. A declared field parses as exactly its
// type, by the one table (`ops::convert`); an undeclared one stays text, and a preview sniffs it to suggest a type,
// more strictly (`sniff_scalar`).

/// Type inference for an undeclared textual value. A number is recognized only in JSON's own number grammar (no leading
/// zero, no `+`, no whitespace), so a ZIP code (`00501`) or a version (`1.2.3`) stays text; inference is a guess, and a
/// declaration is not.
pub fn sniff_scalar(text: &str) -> Tag<'_> {
    match text {
        "true" => Tag::Bool(true),
        "false" => Tag::Bool(false),
        _ => json_scan::number(text).unwrap_or(Tag::Str(Cow::Borrowed(text))),
    }
}

#[cfg(test)]
mod scalar_tests {
    use super::*;

    #[test]
    fn sniff_scalar_recognizes_bool_and_number() {
        assert!(matches!(sniff_scalar("true"), Tag::Bool(true)));
        assert!(matches!(sniff_scalar("42"), Tag::I64(42)));
        assert!(matches!(sniff_scalar("3.14"), Tag::F64(_)));
        assert!(matches!(sniff_scalar("-3"), Tag::I64(-3)));
    }

    #[test]
    fn sniff_scalar_keeps_zip_codes_and_versions_as_text() {
        assert!(matches!(sniff_scalar("00501"), Tag::Str(s) if s == "00501"));
        assert!(matches!(sniff_scalar("1.2.3"), Tag::Str(s) if s == "1.2.3"));
        assert!(matches!(sniff_scalar("hello world"), Tag::Str(s) if s == "hello world"));
    }

    #[test]
    fn sniff_scalar_reads_a_number_only_as_json_writes_it() {
        for text in [" 1", "1 ", "+1", "1.", ".5", "1e", "-", "", "1e999"] {
            assert!(matches!(sniff_scalar(text), Tag::Str(s) if s == text), "{text:?}");
        }
        assert!(matches!(sniff_scalar("-0"), Tag::I64(0)));
        assert!(matches!(sniff_scalar("1E+2"), Tag::F64(f) if f == 100.0));
        assert!(matches!(sniff_scalar("99999999999999999999"), Tag::F64(f) if f == 1e20));
    }
}

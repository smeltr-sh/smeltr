//! An XML reader: one document's elements into a tree, then the tree into one variant in the compact shape, which
//! the spread kernel (`format::spread`) lays as it lays any variant's keys. No type shapes the reading: the declared
//! types convert what it lays (`format::typed`).
//!
//! The tree comes first because an element's shape depends on its siblings: same-named siblings are one array, and
//! only the whole document says how many there are. Tokens are `quick-xml`'s. Names are local names: a prefix is the
//! sender's alias for a namespace, and an `xmlns` declaration makes no field. An attribute is `@name` and an element's
//! text is `#text`; no XML name begins with `@` or `#`, so neither meets an element's name.
//!
//! `_raw` is untrusted input. Nothing here panics on it, and nesting is bounded by `MAX_NESTING`. Only the five
//! predefined entities and character references are expanded. An entity a DTD declares stays as written.

use std::borrow::Cow;

use quick_xml::events::Event;
use quick_xml::events::attributes::Attribute;
use quick_xml::name::QName;
use quick_xml::reader::Reader;

use crate::core::buffer::{BufferPool, check};
use crate::core::column::Column;
use crate::core::keys::Keys;
use crate::core::variant::{self, Encoded, Value};
use crate::format::json::MAX_NESTING;
use crate::format::spread::{self, Scanner, Spread};
use crate::format::typed::TEXT;

/// One element of the tree.
struct Element<'d> {
    name: Cow<'d, str>,
    /// Its attributes' range of `Scratch::attrs`.
    attrs: (usize, usize),
    /// Its text, trimmed: every text and CDATA run inside it, joined.
    text: Cow<'d, str>,
    /// Its child elements, as indices of `Scratch::elements`, in document order.
    children: Vec<usize>,
    /// The index past its last descendant: the elements are in document order, so its descendants are the ones
    /// between.
    end: usize,
}

/// One document's tree, kept between rows so each reuses the last one's buffers.
#[derive(Default)]
pub struct Scratch<'d> {
    elements: Vec<Element<'d>>,
    /// Each attribute's `@`-prefixed name and its value.
    attrs: Vec<(String, Cow<'d, str>)>,
    /// The document's top-level elements.
    roots: Vec<usize>,
    /// The document in the compact shape, as a variant object.
    compact: Vec<u8>,
}

/// Read `bytes` as XML, each top-level element a key of one object in the compact shape. Returns whether the whole of
/// it read as XML with at least one element, and the object, which holds the elements read before any break.
pub fn parse_document<'d, 's>(bytes: &'d [u8], scratch: &'s mut Scratch<'d>) -> (bool, Encoded<'s>) {
    scratch.compact.clear();
    scratch.elements.clear();
    scratch.attrs.clear();
    scratch.roots.clear();
    let whole = match simdutf8::basic::from_utf8(bytes) {
        Ok(text) => read(text, scratch).is_some() && !scratch.roots.is_empty(),
        Err(_) => false,
    };
    let mut out = std::mem::take(&mut scratch.compact);
    scratch.object(&[], &scratch.roots, &mut out);
    scratch.compact = out;
    (whole, Encoded::check(&scratch.compact))
}

/// A parse of `ParserKind::Xml`: a row parses where it reads whole as XML. Each name splits at its dots into a path
/// where the flag says so.
pub(crate) struct Xml(pub(crate) bool);

impl Scanner for Xml {
    const NAME: &'static str = "xml";
    const SNIFFS: bool = true;
    type Scratch<'d> = Scratch<'d>;

    fn split_dots(&self) -> bool {
        self.0
    }

    fn scan<'d>(
        &self,
        input: &'d Column,
        row: usize,
        scratch: &mut Scratch<'d>,
        spread: &mut Spread<'d>,
        pool: &mut BufferPool,
    ) -> Option<bool> {
        let bytes = spread::row_bytes(input, row)?;
        spread.row(row, pool);
        let (whole, document) = parse_document(bytes, scratch);
        if let Value::Object(entries) = variant::read(document) {
            spread.walk(entries, |k| Cow::Owned(k.to_owned()), pool);
        }
        Some(whole)
    }
}

/// Build `scratch`'s tree from `text`, each element's text trimmed. `None` where the text breaks off or is not
/// well-formed; the tree then holds what was read before the break.
fn read<'d>(text: &'d str, scratch: &mut Scratch<'d>) -> Option<()> {
    let read = tokens(text, scratch);
    for element in &mut scratch.elements {
        element.text = trim(std::mem::take(&mut element.text));
    }
    read
}

fn tokens<'d>(text: &'d str, scratch: &mut Scratch<'d>) -> Option<()> {
    let mut reader = Reader::from_str(text);
    // Log systems write a bare `&` as text.
    reader.config_mut().allow_dangling_amp = true;
    let mut open: Vec<usize> = Vec::new();
    loop {
        check();
        match reader.read_event().ok()? {
            Event::Start(e) => {
                open.push(scratch.start(text, e.name(), e.attributes(), &open)?);
                if open.len() >= MAX_NESTING {
                    return None;
                }
            }
            Event::Empty(e) => {
                scratch.start(text, e.name(), e.attributes(), &open)?;
            }
            Event::End(_) => {
                let at = open.pop()?;
                scratch.elements[at].end = scratch.elements.len();
            }
            Event::Text(t) => scratch.text(&open, t.xml10_content().ok()?)?,
            Event::CData(t) => scratch.text(&open, t.xml10_content().ok()?)?,
            Event::GeneralRef(r) => {
                let name = r.decode().ok()?;
                scratch.text(&open, unescape(&format!("&{name};")).into_owned().into())?;
            }
            Event::Eof => return open.is_empty().then_some(()),
            Event::Comment(_) | Event::Decl(_) | Event::PI(_) | Event::DocType(_) => {}
        }
    }
}

impl<'d> Scratch<'d> {
    /// Add the element a start tag opens, under the innermost open element or at the top, and return its index.
    fn start(
        &mut self,
        text: &'d str,
        name: QName<'_>,
        attributes: quick_xml::events::attributes::Attributes<'_>,
        open: &[usize],
    ) -> Option<usize> {
        let from = self.attrs.len();
        for a in attributes {
            let Attribute { key, value } = a.ok()?;
            if key.as_namespace_binding().is_some() {
                continue;
            }
            let key = format!("@{}", std::str::from_utf8(key.local_name().as_ref()).ok()?);
            let value = unescape(within(text, &value)?);
            // Two prefixes may name one local name: the last stands.
            match self.attrs[from..].iter_mut().find(|(k, _)| *k == key) {
                Some(held) => held.1 = value,
                None => self.attrs.push((key, value)),
            }
        }
        let at = self.elements.len();
        self.elements.push(Element {
            name: Cow::Borrowed(within(text, name.local_name().as_ref())?),
            attrs: (from, self.attrs.len()),
            text: Cow::Borrowed(""),
            children: Vec::new(),
            end: at + 1,
        });
        match open.last() {
            Some(&parent) => self.elements[parent].children.push(at),
            None => self.roots.push(at),
        }
        Some(at)
    }

    /// Add a run of text to the innermost open element. Text outside every element is whitespace, or not XML.
    fn text(&mut self, open: &[usize], run: Cow<'d, str>) -> Option<()> {
        let Some(&at) = open.last() else {
            return run.trim_matches(is_space).is_empty().then_some(());
        };
        let held = &mut self.elements[at].text;
        match held.is_empty() {
            true => *held = run,
            false => held.to_mut().push_str(&run),
        }
        Some(())
    }
}

/// An XML answer a service sends, read for the text of elements it names. A document that breaks off holds what was
/// read before the break.
pub(crate) struct Document<'d>(Scratch<'d>);

impl<'d> Document<'d> {
    pub(crate) fn of(text: &'d str) -> Document<'d> {
        let mut tree = Scratch::default();
        let _ = read(text, &mut tree);
        Document(tree)
    }

    /// Each element named `name`, in document order.
    pub(crate) fn all(&self, name: &str) -> Vec<usize> {
        (0..self.0.elements.len())
            .filter(|&e| self.0.elements[e].name == name)
            .collect()
    }

    /// The text of the first element named `name`, inside element `under`, or anywhere where `None`.
    pub(crate) fn text(&self, under: Option<usize>, name: &str) -> Option<&str> {
        let range = under.map_or(0..self.0.elements.len(), |u| u + 1..self.0.elements[u].end);
        let e = range.into_iter().find(|&e| self.0.elements[e].name == name)?;
        Some(&self.0.elements[e].text)
    }
}

/// `part`, a slice of `text`, as a borrow of `text`, so a name or a value outlives the reader's event.
fn within<'d>(text: &'d str, part: &[u8]) -> Option<&'d str> {
    let start = (part.as_ptr() as usize).checked_sub(text.as_ptr() as usize)?;
    text.get(start..start + part.len())
}

/// XML's whitespace.
fn is_space(c: char) -> bool {
    matches!(c, ' ' | '\t' | '\r' | '\n')
}

fn trim(text: Cow<'_, str>) -> Cow<'_, str> {
    match text {
        Cow::Borrowed(t) => Cow::Borrowed(t.trim_matches(is_space)),
        Cow::Owned(t) if t.trim_matches(is_space).len() == t.len() => Cow::Owned(t),
        Cow::Owned(t) => Cow::Owned(t.trim_matches(is_space).to_string()),
    }
}

/// `text` with XML's five predefined entities and its character references read. Any other entity stays as written.
pub(crate) fn unescape(text: &str) -> Cow<'_, str> {
    if !text.contains('&') {
        return Cow::Borrowed(text);
    }
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(at) = rest.find('&') {
        out.push_str(&rest[..at]);
        let entity = &rest[at..];
        let Some(end) = entity.find(';') else {
            out.push_str(entity);
            return Cow::Owned(out);
        };
        let name = &entity[1..end];
        let ch = match name {
            "lt" => Some('<'),
            "gt" => Some('>'),
            "amp" => Some('&'),
            "quot" => Some('"'),
            "apos" => Some('\''),
            _ => name
                .strip_prefix("#x")
                .map(|h| u32::from_str_radix(h, 16))
                .or_else(|| name.strip_prefix('#').map(str::parse))
                .and_then(Result::ok)
                .and_then(char::from_u32),
        };
        match ch {
            Some(c) => out.push(c),
            None => out.push_str(&entity[..=end]),
        }
        rest = &entity[end + 1..];
    }
    out.push_str(rest);
    Cow::Owned(out)
}

/// `children`, grouped by name in the order each name first appears: same-named siblings are one value.
fn groups<'d>(children: &[usize], elements: &[Element<'d>]) -> Vec<(Cow<'d, str>, Vec<usize>)> {
    let mut groups: Keys<Cow<'d, str>, Vec<usize>> = Keys::default();
    for &c in children {
        let name = &elements[c].name;
        match groups.find(name) {
            Some(g) => groups.at_mut(g).expect("a found name is held").1.push(c),
            None => {
                groups.push(name.clone(), vec![c]);
            }
        }
    }
    groups.into_iter().collect()
}

impl Scratch<'_> {
    /// Write an object of `leaves` and of the elements `children`, same-named ones as one array, in the order each
    /// name first appears.
    fn object(&self, leaves: &[(&str, &str)], children: &[usize], out: &mut Vec<u8>) {
        let open = variant::begin_object(out);
        for (key, value) in leaves {
            variant::put_key(out, key);
            variant::put_str(out, value);
        }
        let groups = groups(children, &self.elements);
        for (name, group) in &groups {
            variant::put_key(out, name);
            match group[..] {
                [e] => self.element(e, out),
                _ => {
                    let array = variant::begin_array(out);
                    group.iter().for_each(|&e| self.element(e, out));
                    variant::end(out, array, group.len());
                }
            }
        }
        variant::end(out, open, leaves.len() + groups.len());
        check();
    }

    /// Write element `e`: its text where it holds only text, else an object of its attributes, its text and its
    /// children.
    fn element(&self, e: usize, out: &mut Vec<u8>) {
        let element = &self.elements[e];
        let (from, to) = element.attrs;
        if from == to && element.children.is_empty() {
            return variant::put_str(out, &element.text);
        }
        let text = (!element.text.is_empty()).then_some((TEXT, element.text.as_ref()));
        let leaves: Vec<(&str, &str)> = self.attrs[from..to]
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_ref()))
            .chain(text)
            .collect();
        self.object(&leaves, &element.children, out);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::column::DataType;

    #[test]
    fn unescape_reads_the_predefined_entities_and_character_references_alone() {
        assert_eq!(unescape("a &lt;b&gt; &amp; &#233;&#x4e2d;"), "a <b> & é中");
        assert_eq!(unescape("a &bogus; &amp"), "a &bogus; &amp");
        assert!(matches!(unescape("plain"), Cow::Borrowed("plain")));
    }

    #[test]
    fn a_document_finds_an_element_inside_another() {
        let doc = Document::of("<r><m><id>1</id></m><m><x><id>2</id></x></m><id>3</id></r>");
        let ms = doc.all("m");
        assert_eq!(ms.len(), 2);
        assert_eq!(doc.text(Some(ms[0]), "id"), Some("1"));
        assert_eq!(doc.text(Some(ms[1]), "id"), Some("2"));
        assert_eq!(doc.text(None, "x"), Some(""));
        assert_eq!(doc.text(Some(ms[0]), "x"), None);
    }

    /// Bytes that are no UTF-8 read as no document, whatever the scratch read before.
    #[test]
    fn bytes_that_are_no_text_keep_nothing_of_the_last_document() {
        let mut scratch = Scratch::default();
        assert!(parse_document(b"<a>1</a>", &mut scratch).0);
        let (whole, compact) = parse_document(b"\xff", &mut scratch);
        assert!(!whole);
        let Value::Object(entries) = variant::read(compact) else {
            panic!("an object")
        };
        assert_eq!(entries.count(), 0);
    }

    /// A byte order mark before the document is not text outside its element.
    #[test]
    fn a_byte_order_mark_reads_as_nothing() {
        let doc = Document::of("\u{feff}<a><b>1</b></a>");
        assert_eq!(doc.text(None, "b"), Some("1"));
        assert!(read("\u{feff}<a>1</a>", &mut Scratch::default()).is_some());
    }

    /// An answer that breaks off still names what came before the break.
    #[test]
    fn a_broken_document_holds_what_came_before() {
        let doc = Document::of("<Error><Code>QueueNotFound</Code><Message>gone");
        assert_eq!(doc.text(None, "Code"), Some("QueueNotFound"));
    }

    /// Run an XML Parser step of `_raw` into the record over `rows`, and hand `check` the batch, the step's open
    /// object and what a preview tallied.
    fn parse_rows(
        split_dots: bool,
        produces: Vec<std::sync::Arc<crate::schema::Schema>>,
        rows: &[&[u8]],
        check: impl FnOnce(&crate::core::batch::Batch, &crate::plan::compile::ParseObject, &crate::core::tally::FieldTally),
    ) {
        use crate::core::batch::{Batch, SLOT_RAW};
        use crate::core::buffer::BufferPool;
        use crate::core::column::{StrBuilder, VarType};
        use crate::core::ctx::Ctx;
        use crate::core::error::ErrorSink;
        use crate::core::id::FunctionId;
        use crate::core::tally::FieldTally;
        use crate::format::spread;
        use crate::plan::compile::{Call, Op, compile};
        use crate::plan::config::{FunctionConfig, FunctionKind, ParserKind, PipelineConfig, Step};

        let p = PipelineConfig {
            id: 0,
            name: "test".into(),
            body: vec![Step::Function(FunctionConfig::new(
                FunctionId::new(0),
                FunctionKind::Parser {
                    input: "_raw".into(),
                    into: crate::plan::tree::ROOT.to_string(),
                    kind: ParserKind::Xml { split_dots },
                    declared: Vec::new(),
                },
            ))],
            step_ids: vec!["p".into()].into(),
            lookup_tables: Default::default(),
            grok_patterns: Default::default(),
            produces,
        };
        let plan = compile(&p, &crate::plan::fields::SourceMeta::KAFKA).expect("compiles");
        let (fields, objects) = plan
            .instrs
            .iter()
            .find_map(|i| match &i.op {
                Op::Call {
                    outputs,
                    call: Call::Parse { objects, .. },
                    ..
                } => Some((outputs.clone(), objects.clone())),
                _ => None,
            })
            .expect("a parse");
        let mut pool = BufferPool::new();
        let mut errors = ErrorSink::new();
        let mut batch = Batch::new(&plan.slot_layout, rows.len(), 0);
        let mut b = StrBuilder::new(&mut pool, VarType::Str, rows.len());
        b.reserve(&mut pool, rows.iter().map(|r| r.len()).sum());
        for r in rows {
            b.push(r);
        }
        batch.put(SLOT_RAW, b.finish(), &mut pool);

        let mut tally = FieldTally::new();
        let mut ctx = Ctx::new(&mut pool, &mut errors).tallying(&mut tally);
        let every = vec![true; rows.len()];
        spread::parse_batch(
            Xml(split_dots),
            SLOT_RAW,
            &fields,
            &objects,
            &every,
            &mut batch,
            &mut ctx,
        );
        check(&batch, &objects[0], &tally);
        batch.reclaim(&mut pool);
    }

    /// What a preview suggests is the most general shape the records showed: an element that some records write with
    /// an attribute is the object, and its text is a guess at what it holds.
    #[test]
    fn a_preview_suggests_the_object_where_some_records_add_an_attribute() {
        let rows = [
            b"<Event><System><EventID>4624</EventID></System></Event>".as_slice(),
            b"<Event><System><EventID Qualifiers=\"0\">4625</EventID></System></Event>".as_slice(),
        ];
        parse_rows(false, Vec::new(), &rows, |_, _, tally| {
            let [parse] = tally.parses() else {
                panic!("one parser step ran")
            };
            let suggested = |name: &str| {
                parse
                    .fields
                    .iter()
                    .find(|s| s.name == name)
                    .map(|s| s.suggested.clone())
            };
            assert_eq!(
                suggested("Event.System.EventID.#text"),
                Some(DataType::I64),
                "both records' text"
            );
            assert_eq!(suggested("Event.System.EventID.@Qualifiers"), Some(DataType::I64));
            assert_eq!(
                suggested("Event.System.EventID"),
                None,
                "the text alone is folded into the object"
            );
        });
    }

    /// A type a produced schema gives a name converts its element under split dots as it does without.
    #[test]
    fn a_schema_type_holds_under_split_dots() {
        use crate::config_file::{SchemaDto, SchemaFieldDto};
        use crate::format::tag::{self, Tag};
        let schema = crate::schema::read(&SchemaDto {
            id: "s".into(),
            fields: vec![SchemaFieldDto {
                field: "n".into(),
                ty: "i64".into(),
                ..Default::default()
            }],
            ..Default::default()
        })
        .unwrap();
        let schema = std::sync::Arc::new(schema);
        for split_dots in [false, true] {
            let produces = vec![schema.clone()];
            parse_rows(split_dots, produces, &[b"<n>42</n>"], |batch, object, _| {
                let row = tag::decode(batch.peek(object.out).variant().unwrap().get(0));
                assert_eq!(
                    row,
                    Some(Tag::Object(vec![("n".into(), Tag::I64(42))])),
                    "split dots {split_dots}"
                );
            });
        }
    }
}

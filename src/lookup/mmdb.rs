//! MaxMind DB (MMDB) lookup support — `plan::config::LookupSource::Mmdb`. GeoIP-style binary databases: keyed by their
//! own IP/CIDR trie (so `MatchKind` must be `Cidr`, and `Multiplicity` is moot — the trie already returns at most one
//! record by construction, the same "most specific wins" a plain CSV CIDR table's `Multiplicity::Best` computes, just
//! inherent here rather than something this engine has to do), with a record structure that's arbitrarily nested and
//! varies by vendor/edition (GeoLite2-City, GeoLite2-ASN, a commercial ISP database, ...).
//!
//! An output's `source` is a dot-separated path into the record (`"country.iso_code"`, `"city.names.en"`), the same
//! shape MaxMind's own `mmdbinspect` tooling prints a record as. `MmdbTable::survey` lists every path some record in
//! the file holds a readable value at, which is what the GUI offers an author to pick from.

use std::borrow::Cow;
use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::net::IpAddr;
use std::rc::Rc;

use maxminddb::LookupResult;
use serde::de::{Deserialize, DeserializeSeed, Deserializer, IgnoredAny, MapAccess, SeqAccess, Visitor};

use super::{Guess, Guessed, LookupError};
use crate::format::tag::Tag;

/// The record an address fell in.
type Record<'a> = LookupResult<'a, memmap2::Mmap>;

#[derive(Debug)]
pub struct MmdbTable {
    reader: maxminddb::Reader<memmap2::Mmap>,
}

impl MmdbTable {
    /// Maps the file once, at compile time -- the same "no filesystem access once compiled" guarantee every other
    /// lookup source gets. A corrupt or unreadable file is a `CompileError` here, never a row-time surprise.
    #[cfg(test)]
    pub(crate) fn open(path: &std::path::Path) -> Result<MmdbTable, LookupError> {
        let shown = path.display().to_string();
        let map =
            super::store::map(path).map_err(|e| LookupError(format!("couldn't open MMDB file `{shown}`: {e}")))?;
        MmdbTable::from_map(&shown, map)
    }

    /// `open` over a file already mapped, naming the file only for its errors.
    pub fn from_map(shown: &str, map: memmap2::Mmap) -> Result<MmdbTable, LookupError> {
        let reader = maxminddb::Reader::from_source(map)
            .map_err(|e| LookupError(format!("couldn't open MMDB file `{shown}`: {e}")))?;
        Ok(MmdbTable { reader })
    }

    /// The record `ip` falls in, undecoded, or `None` on a miss (no network in the database contains `ip`). `Paths`
    /// reads its leaves in one walk, never the whole record: a City record carries names in a dozen languages and a
    /// pipeline reads a handful of leaves. Its `offset` names it, so rows in one network share one read.
    pub fn find(&self, ip: IpAddr) -> Option<Record<'_>> {
        let result = self.reader.lookup(ip).ok()?;
        result.has_data().then_some(result)
    }

    pub fn metadata(&self) -> &maxminddb::Metadata {
        self.reader.metadata()
    }

    /// How many networks carry a record, and every path a read can give a value at in some record. An IPv4 network
    /// reachable under several IPv6 aliases counts once. This walks the whole trie and decodes each distinct record
    /// once.
    pub fn survey(&self) -> Result<Survey, LookupError> {
        let failed = |e: maxminddb::MaxMindDbError| LookupError(format!("couldn't walk the MMDB file: {e}"));
        let mut networks = 0;
        let mut decoded = HashSet::new();
        SURVEYED.with(|s| *s.borrow_mut() = Surveyed::default());
        for network in self.reader.networks(Default::default()).map_err(failed)? {
            let network = network.map_err(failed)?;
            networks += 1;
            if !network.offset().is_some_and(|at| decoded.insert(at)) {
                continue;
            }
            // A record the decoder rejects is a miss for every output of every read, so the paths found in it before
            // the value it rejects are dropped.
            let before = SURVEYED.with(|s| s.borrow().paths.len());
            if network.decode::<SurveyedRecord>().is_err() {
                SURVEYED.with(|s| s.borrow_mut().forget_after(before));
            }
        }
        let Surveyed { paths, guesses, .. } = SURVEYED.with(|s| std::mem::take(&mut *s.borrow_mut()));
        let mut paths: Vec<Guessed> = (paths.into_iter().zip(guesses))
            .map(|(name, guess)| Guessed { name, ty: guess.ty() })
            .collect();
        paths.sort_unstable_by(|a, b| a.name.cmp(&b.name));
        Ok(Survey { networks, paths })
    }
}

/// What `MmdbTable::survey` finds in a whole file.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Survey {
    pub networks: u64,
    /// Every path `Paths::read` gives a value at in at least one record, sorted, with the type its values are
    /// guessed to have.
    pub paths: Vec<Guessed>,
}

/// Every path found in the records a survey has decoded, each once, in the order found, the guess at each one's type,
/// and the path to the value being walked. A record the decoder rejects drops the paths first found in it, but the
/// values it gave to paths found before stay in those paths' guesses, since the file holds them.
#[derive(Default)]
struct Surveyed {
    at: String,
    paths: Vec<String>,
    guesses: Vec<Guess>,
    /// Each path's place in `paths`.
    found: HashMap<String, usize>,
}

impl Surveyed {
    /// Forgets the paths found after the first `kept`.
    fn forget_after(&mut self, kept: usize) {
        for path in self.paths.drain(kept..) {
            self.found.remove(&path);
        }
        self.guesses.truncate(kept);
    }
}

thread_local! {
    /// A survey's paths, which a `SurveyedRecord` decode adds to: `LookupResult::decode` takes a type and no value, so
    /// they reach the walk through this thread-local, as the tree does for a read through `WANTED`.
    static SURVEYED: RefCell<Surveyed> = RefCell::new(Surveyed::default());
}

/// A record walked for the path to every value in it that `Paths::read` gives text for, each added to `SURVEYED`.
struct SurveyedRecord;

impl<'de> Deserialize<'de> for SurveyedRecord {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<SurveyedRecord, D::Error> {
        SURVEYED.with(|s| {
            let found = &mut *s.borrow_mut();
            // A record the decoder rejected may have left `at` part-way along a path.
            found.at.clear();
            deserializer.deserialize_any(Walker {
                at: Everywhere(0),
                found,
            })
        })?;
        Ok(SurveyedRecord)
    }
}

/// A survey's place in a record: the length `Surveyed::at` had above it. A survey enters every key except one with a
/// `.` in it, which no path can name.
#[derive(Clone, Copy)]
struct Everywhere(usize);

impl At for Everywhere {
    type Found = Surveyed;

    fn child(self, found: &mut Surveyed, key: &str) -> Option<Everywhere> {
        if key.contains('.') {
            return None;
        }
        let above = found.at.len();
        if above > 0 {
            found.at.push('.');
        }
        found.at.push_str(key);
        Some(Everywhere(above))
    }

    fn left(self, found: &mut Surveyed) {
        found.at.truncate(self.0);
    }

    fn leaf(self, found: &mut Surveyed, value: Scalar<'_>) {
        let Some(tag) = value.tag().filter(|_| !found.at.is_empty()) else {
            return;
        };
        let at = match found.found.get(&found.at) {
            Some(&at) => at,
            None => {
                found.found.insert(found.at.clone(), found.paths.len());
                found.paths.push(found.at.clone());
                found.guesses.push(Guess::default());
                found.paths.len() - 1
            }
        };
        found.guesses[at].saw(&tag);
    }
}

/// The leaves a lookup reads from a record, its dot-separated paths (`"country.iso_code"`) as one tree. A read walks
/// the record once: a key on the tree is entered, every other value is stepped over, and a leaf's text lands at
/// the index its path was given at. Built once per batch. Cheap to clone, since a read hands a clone to the decoder.
#[derive(Clone)]
pub(crate) struct Paths(Rc<Tree>);

struct Tree {
    root: Node,
    count: usize,
}

struct Node {
    key: String,
    children: Vec<Node>,
    /// The outputs whose path ends here. More than one when two outputs read the same path.
    leaves: Vec<usize>,
}

impl Paths {
    pub(crate) fn new<'a>(paths: impl IntoIterator<Item = &'a str>) -> Paths {
        let mut root = Node {
            key: String::new(),
            children: Vec::new(),
            leaves: Vec::new(),
        };
        let mut count = 0;
        for (i, path) in paths.into_iter().enumerate() {
            let mut node = &mut root;
            for segment in path.split('.') {
                let at = match node.children.iter().position(|c| c.key == segment) {
                    Some(at) => at,
                    None => {
                        node.children.push(Node {
                            key: segment.to_string(),
                            children: Vec::new(),
                            leaves: Vec::new(),
                        });
                        node.children.len() - 1
                    }
                };
                node = &mut node.children[at];
            }
            node.leaves.push(i);
            count = i + 1;
        }
        Paths(Rc::new(Tree { root, count }))
    }

    /// Every leaf of `record`, in the order the paths were given: the text `path_value` gives, or `None` where the
    /// path misses at any segment or lands on a map or an array. That is an ordinary miss for the one output, never
    /// an error. The walk steps over every value it does not want, so a record with one key or value the decoder
    /// cannot read, wanted or not, is a miss for every output.
    pub(crate) fn read(&self, record: &Record<'_>) -> Vec<Option<String>> {
        WANTED.with(|w| *w.borrow_mut() = Some(self.clone()));
        let leaves = record.decode::<Leaves>();
        WANTED.with(|w| *w.borrow_mut() = None);
        match leaves {
            Ok(Some(Leaves(values))) => values,
            _ => vec![None; self.0.count],
        }
    }
}

thread_local! {
    /// The tree a `Leaves` decode reads. `LookupResult::decode` takes a type and no value, so the tree reaches the
    /// walk through this thread-local: set for the one call, cleared after it.
    static WANTED: RefCell<Option<Paths>> = const { RefCell::new(None) };
}

/// One record's leaves, decoded against the tree in `WANTED`.
struct Leaves(Vec<Option<String>>);

impl<'de> Deserialize<'de> for Leaves {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Leaves, D::Error> {
        let paths = WANTED
            .with(|w| w.borrow().clone())
            .expect("a read sets the tree before it decodes");
        let mut found = vec![None; paths.0.count];
        deserializer.deserialize_any(Walker {
            at: &paths.0.root,
            found: found.as_mut_slice(),
        })?;
        Ok(Leaves(found))
    }
}

/// A read's place in a record: a tree node, whose children are the keys entered and whose leaves take the value's text.
impl<'a> At for &'a Node {
    type Found = [Option<String>];

    fn child(self, _found: &mut [Option<String>], key: &str) -> Option<&'a Node> {
        self.children.iter().find(|c| c.key == key)
    }

    fn leaf(self, found: &mut [Option<String>], value: Scalar<'_>) {
        let Some((last, rest)) = self.leaves.split_last() else {
            return;
        };
        let Some(text) = value.text() else {
            return;
        };
        for &i in rest {
            found[i] = Some(text.clone());
        }
        found[*last] = Some(text);
    }
}

/// Where a walk is in a record, and what it does there: which keys of a map it enters, and what a value it lands on
/// adds to `Found`.
trait At: Copy {
    type Found: ?Sized;

    /// The place under `key`, or none to step over its value.
    fn child(self, found: &mut Self::Found, key: &str) -> Option<Self>;

    /// The walk is done with the value at `self`, which `child` gave.
    fn left(self, _found: &mut Self::Found) {}

    fn leaf(self, found: &mut Self::Found, value: Scalar<'_>);
}

/// A value a walk lands on that is not a map or a list.
enum Scalar<'v> {
    Bool(bool),
    I64(i64),
    U64(u64),
    U128(u128),
    F64(f64),
    Str(&'v str),
    Bytes,
}

impl Scalar<'_> {
    /// Whether a read gives the value text, as `path_value` does off a `serde_json` value: not for bytes, a number
    /// past `u64`, or a float that is NaN or infinite.
    fn readable(&self) -> bool {
        match *self {
            Scalar::U128(v) => u64::try_from(v).is_ok(),
            Scalar::F64(v) => v.is_finite(),
            Scalar::Bytes => false,
            Scalar::Bool(_) | Scalar::I64(_) | Scalar::U64(_) | Scalar::Str(_) => true,
        }
    }

    /// The value as a guess counts it, when it is `readable`: a whole number past `i64` counts as a float.
    fn tag(&self) -> Option<Tag<'_>> {
        if !self.readable() {
            return None;
        }
        let unsigned = |v: u128| match i64::try_from(v) {
            Ok(v) => Tag::I64(v),
            // A guess counts only the kind of number, so the float nearest it is as good as the number itself.
            Err(_) => Tag::F64(v as f64),
        };
        Some(match *self {
            Scalar::Bool(v) => Tag::Bool(v),
            Scalar::I64(v) => Tag::I64(v),
            Scalar::U64(v) => unsigned(u128::from(v)),
            Scalar::U128(v) => unsigned(v),
            Scalar::F64(v) => Tag::F64(v),
            Scalar::Str(v) => Tag::Str(Cow::Borrowed(v)),
            Scalar::Bytes => return None,
        })
    }

    /// The text a read gives the value, when it is `readable`. A float is written by `zmij`, as `serde_json` does.
    fn text(&self) -> Option<String> {
        if !self.readable() {
            return None;
        }
        match *self {
            Scalar::Bool(v) => Some(v.to_string()),
            Scalar::I64(v) => Some(v.to_string()),
            Scalar::U64(v) => Some(v.to_string()),
            Scalar::U128(v) => Some(v.to_string()),
            Scalar::F64(v) => Some(zmij::Buffer::new().format_finite(v).to_string()),
            Scalar::Str(v) => Some(v.to_string()),
            Scalar::Bytes => None,
        }
    }
}

/// A walk of the value at `at`. A map is walked for the keys `at` enters; a list is stepped over, since a path cannot
/// index one; any other value is a leaf. The narrower scalars (16- and 32-bit integers, single floats) reach the
/// wider methods here through serde's own defaults, the way a `serde_json` value does.
struct Walker<'f, A: At> {
    at: A,
    found: &'f mut A::Found,
}

impl<A: At> Walker<'_, A> {
    fn leaf<E>(self, value: Scalar<'_>) -> Result<(), E> {
        self.at.leaf(self.found, value);
        Ok(())
    }
}

impl<'de, A: At> Visitor<'de> for Walker<'_, A> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("an MMDB value")
    }

    fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<(), M::Error> {
        while let Some(child) = map.next_key_seed(KeySeed {
            at: self.at,
            found: &mut *self.found,
        })? {
            match child {
                Some(at) => {
                    map.next_value_seed(Walker {
                        at,
                        found: &mut *self.found,
                    })?;
                    at.left(self.found);
                }
                None => {
                    map.next_value::<IgnoredAny>()?;
                }
            }
        }
        Ok(())
    }

    fn visit_seq<S: SeqAccess<'de>>(self, mut seq: S) -> Result<(), S::Error> {
        while seq.next_element::<IgnoredAny>()?.is_some() {}
        Ok(())
    }

    fn visit_bool<E>(self, v: bool) -> Result<(), E> {
        self.leaf(Scalar::Bool(v))
    }

    fn visit_i64<E>(self, v: i64) -> Result<(), E> {
        self.leaf(Scalar::I64(v))
    }

    fn visit_u64<E>(self, v: u64) -> Result<(), E> {
        self.leaf(Scalar::U64(v))
    }

    fn visit_u128<E>(self, v: u128) -> Result<(), E> {
        self.leaf(Scalar::U128(v))
    }

    fn visit_f64<E>(self, v: f64) -> Result<(), E> {
        self.leaf(Scalar::F64(v))
    }

    fn visit_str<E>(self, v: &str) -> Result<(), E> {
        self.leaf(Scalar::Str(v))
    }

    fn visit_bytes<E>(self, _v: &[u8]) -> Result<(), E> {
        self.leaf(Scalar::Bytes)
    }
}

impl<'de, A: At> DeserializeSeed<'de> for Walker<'_, A> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_any(self)
    }
}

/// A map key, answered as the place under it, without copying the key out of the record.
struct KeySeed<'f, A: At> {
    at: A,
    found: &'f mut A::Found,
}

impl<'de, A: At> DeserializeSeed<'de> for KeySeed<'_, A> {
    type Value = Option<A>;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Option<A>, D::Error> {
        deserializer.deserialize_str(self)
    }
}

impl<'de, A: At> Visitor<'de> for KeySeed<'_, A> {
    type Value = Option<A>;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a map key")
    }

    fn visit_str<E>(self, key: &str) -> Result<Option<A>, E> {
        Ok(self.at.child(self.found, key))
    }
}

/// Walks a dot-separated path (`"country.iso_code"`) into a whole decoded record, returning the leaf's stringified
/// value: the oracle `Paths::read` is checked against, not a path the pipeline takes. Missing at any segment, or a
/// non-scalar leaf (a path that only reaches partway into a nested object/array), is `None`.
#[cfg(test)]
fn path_value(record: &serde_json::Value, path: &str) -> Option<String> {
    let mut v = record;
    for segment in path.split('.') {
        v = v.get(segment)?;
    }
    match v {
        serde_json::Value::String(s) => Some(s.clone()),
        serde_json::Value::Bool(_) | serde_json::Value::Number(_) => Some(v.to_string()),
        serde_json::Value::Null | serde_json::Value::Array(_) | serde_json::Value::Object(_) => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    impl MmdbTable {
        /// The whole record as a JSON value, or `None` on a miss: the oracle `Paths::read` is checked against.
        fn lookup(&self, ip: IpAddr) -> Option<serde_json::Value> {
            self.find(ip)?.decode::<serde_json::Value>().ok().flatten()
        }
    }

    /// One read gives every leaf `path_value` reads off the whole record: a path that misses, one that lands on a
    /// map, and two outputs on one path included.
    #[test]
    fn a_read_agrees_with_the_whole_record() {
        let table = MmdbTable::open(std::path::Path::new(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/src/lookup/test-data/test-city.mmdb"
        )))
        .unwrap();
        let ip: IpAddr = "10.1.5.5".parse().unwrap();
        let whole = table.lookup(ip).unwrap();
        let record = table.find(ip).unwrap();
        let paths = [
            "country.iso_code",
            "country.names.en",
            "country",
            "nosuch.x",
            "location.latitude",
            "country.iso_code",
            "city.names",
            "",
        ];
        let read = Paths::new(paths.iter().copied()).read(&record);
        let expected: Vec<Option<String>> = paths.iter().map(|p| path_value(&whole, p)).collect();
        assert_eq!(read, expected);
        assert_eq!(read[0].as_deref(), Some("US"), "the fixture has a country");
        assert_eq!(
            read[5].as_deref(),
            Some("US"),
            "the second output on the path reads it too"
        );
        assert!(table.find("8.8.8.8".parse().unwrap()).is_none());
    }

    /// Every value type the format has, in one record, read to the text it gives or a miss. The database is the
    /// fixture's own search tree with every record pointed at one hand-built data record, since `lookup` cannot be
    /// the oracle here: a JSON value holds neither bytes nor an integer past 64 bits.
    #[test]
    fn a_read_gives_every_type_its_text_or_a_miss() {
        let table = MmdbTable::open(std::path::Path::new(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/src/lookup/test-data/every-type.mmdb"
        )))
        .unwrap();
        let record = table.find("10.1.5.5".parse().unwrap()).unwrap();
        let cases: [(&str, Option<&str>); 26] = [
            ("s", Some("str")),
            ("e", Some("")),
            ("bt", Some("true")),
            ("bf", Some("false")),
            ("i", Some("-5")),
            ("ip", Some("7")),
            ("u16", Some("65535")),
            ("u32", Some("4294967295")),
            ("u64", Some("18446744073709551615")),
            ("u128s", Some("42")),
            ("u128b", None),
            ("f32", Some("1.5")),
            ("f64", Some("-97.822")),
            ("nan", None),
            ("inf", None),
            ("whole", Some("3.0")),
            ("by", None),
            ("arr", None),
            ("arr.0", None),
            ("m", None),
            ("m.k", Some("v")),
            ("m.n.d", Some("1")),
            ("m.k.x", None),
            ("nosuch", None),
            ("", None),
            ("s.x", None),
        ];
        let read = Paths::new(cases.iter().map(|(p, _)| *p)).read(&record);
        let want: Vec<Option<String>> = cases.iter().map(|(_, v)| v.map(str::to_string)).collect();
        assert_eq!(read, want);
    }

    /// A value the decoder rejects anywhere in the record is a miss for every output, the wanted ones before it
    /// included. The record here is a country map and then a double declaring seven bytes.
    #[test]
    fn a_value_the_decoder_rejects_is_a_miss_for_every_output() {
        let table = MmdbTable::open(std::path::Path::new(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/src/lookup/test-data/bad-double.mmdb"
        )))
        .unwrap();
        let ip: IpAddr = "10.1.5.5".parse().unwrap();
        let record = table.find(ip).unwrap();
        assert_eq!(Paths::new(["country.iso_code", "bad"]).read(&record), vec![None, None]);
        assert!(table.lookup(ip).is_none(), "the whole-record read rejects it too");
    }

    /// The same, over a real GeoLite2-City database when `SMELTR_GEOLITE_CITY` names one: its records carry the
    /// floats, integers and pointers the fixture lacks.
    #[test]
    fn a_read_of_a_city_record_agrees_with_the_whole_record() {
        let Ok(file) = std::env::var("SMELTR_GEOLITE_CITY") else {
            return;
        };
        let table = MmdbTable::open(std::path::Path::new(&file)).unwrap();
        let paths = [
            "country.iso_code",
            "country.names.en",
            "city.names.en",
            "continent.code",
            "location.latitude",
            "location.longitude",
            "location.accuracy_radius",
            "location.metro_code",
            "postal.code",
            "location.time_zone",
            "country.is_in_european_union",
            "subdivisions.0.names.en",
            "location",
        ];
        let reader = Paths::new(paths.iter().copied());
        let mut with_latitude = 0;
        for ip in [
            "8.8.8.8",
            "1.1.1.1",
            "81.2.69.142",
            "2001:4860:4860::8888",
            "89.160.20.128",
            "216.160.83.56",
        ] {
            let ip: IpAddr = ip.parse().unwrap();
            let Some(record) = table.find(ip) else {
                continue;
            };
            let whole = table.lookup(ip).unwrap();
            let expected: Vec<Option<String>> = paths.iter().map(|p| path_value(&whole, p)).collect();
            assert_eq!(reader.read(&record), expected, "{ip}");
            with_latitude += usize::from(expected[4].is_some());
        }
        assert!(with_latitude > 0, "no address had a latitude, so no float was compared");
    }

    fn fixture(name: &str) -> MmdbTable {
        MmdbTable::open(
            &std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("src/lookup/test-data")
                .join(name),
        )
        .unwrap()
    }

    /// The paths a survey finds are exactly those a read gives a value at for some network's record.
    #[test]
    fn a_survey_finds_every_path_some_record_gives_a_value_at() {
        let table = fixture("test-city.mmdb");
        let survey = table.survey().unwrap();
        let mut records = Vec::new();
        for network in table.reader.networks(Default::default()).unwrap() {
            records.push(network.unwrap());
        }
        assert_eq!(survey.networks, u64::try_from(records.len()).unwrap());
        let names: Vec<String> = survey.paths.iter().map(|p| p.name.clone()).collect();
        let read = Paths::new(names.iter().map(String::as_str));
        let mut found = vec![false; survey.paths.len()];
        let mut wanted = BTreeSet::new();
        for record in &records {
            for (i, value) in read.read(record).into_iter().enumerate() {
                found[i] |= value.is_some();
            }
            let whole = record.decode::<serde_json::Value>().unwrap().unwrap();
            scalar_paths(&whole, String::new(), &mut wanted);
        }
        assert!(found.iter().all(|f| *f), "a surveyed path no record gives a value at");
        assert_eq!(names, wanted.into_iter().collect::<Vec<_>>());
        assert!(names.contains(&"country.iso_code".to_string()));
    }

    /// Every path to a value `path_value` gives text for, in a whole record.
    fn scalar_paths(value: &serde_json::Value, at: String, out: &mut BTreeSet<String>) {
        match value {
            serde_json::Value::Object(map) => {
                for (key, below) in map {
                    let path = if at.is_empty() {
                        key.clone()
                    } else {
                        format!("{at}.{key}")
                    };
                    scalar_paths(below, path, out);
                }
            }
            serde_json::Value::String(_) | serde_json::Value::Bool(_) | serde_json::Value::Number(_) => {
                out.insert(at);
            }
            serde_json::Value::Null | serde_json::Value::Array(_) => {}
        }
    }

    /// Of every value type the format has, a survey lists the paths a read gives text at, and no list, bytes, number
    /// past 64 bits or number that is not finite.
    #[test]
    fn a_survey_lists_only_the_values_a_read_gives_text_for() {
        let survey = fixture("every-type.mmdb").survey().unwrap();
        let want = [
            "bf", "bt", "e", "f32", "f64", "i", "ip", "m.k", "m.n.d", "s", "u128s", "u16", "u32", "u64", "whole",
        ];
        let names: Vec<&str> = survey.paths.iter().map(|p| p.name.as_str()).collect();
        assert_eq!(names, want);
    }

    /// A path is guessed the type its values have in the file: a whole number past `i64` is guessed a float, since an
    /// `i64` output could not hold it.
    #[test]
    fn a_survey_guesses_each_path_the_type_of_its_values() {
        let survey = fixture("every-type.mmdb").survey().unwrap();
        let types: Vec<String> = survey.paths.iter().map(|p| format!("{} {}", p.name, p.ty)).collect();
        let want = [
            "bf bool",
            "bt bool",
            "e str",
            "f32 f64",
            "f64 f64",
            "i i64",
            "ip i64",
            "m.k str",
            "m.n.d i64",
            "s str",
            "u128s i64",
            "u16 i64",
            "u32 i64",
            "u64 f64",
            "whole f64",
        ];
        assert_eq!(types, want);
    }

    /// A record the decoder rejects holds no path, and the walk goes on past it.
    #[test]
    fn a_survey_skips_a_record_the_decoder_rejects() {
        let survey = fixture("bad-double.mmdb").survey().unwrap();
        assert!(survey.networks > 0);
        assert_eq!(survey.paths, Vec::<Guessed>::new());
    }

    #[test]
    fn open_a_missing_file_is_an_error() {
        assert!(MmdbTable::open(std::path::Path::new("/does/not/exist/smeltr-lookup.mmdb")).is_err());
    }
}

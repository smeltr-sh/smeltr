//! The Hilbert curve that a table with several sort columns keeps its rows on, so that a query that filters on any one
//! of the columns can skip files. A plain sort helps such a query on its first column alone.
//!
//! Each column's values are divided into `RANGES` ranges that each have about as many rows. A row's ranges, one for each
//! column, are a cell of a grid. The curve passes through every cell once, and always steps to a neighbour, so rows that
//! are close together on it are close in every column. Rows of one cell are sorted by the columns in turn.
//!
//! The ranges come from how the table's values are spread. Each file's footer has the spread of its own rows and the
//! ranges that put them on the curve ([`Footer`]). A worker's compaction adds up the spread of the new files it reads
//! ([`Day`]). Once a day it adds that to today's spread, unless the two are already alike. A table property keeps the
//! spreads of the last five days with the table's ranges ([`Property`]). When the ranges no longer fit those spreads, the
//! table gets new ones.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Float64Type;
use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_schema::DataType as Arrow;
use datasketches::codec::{SketchBytes, SketchSlice};
use datasketches::common::SearchCriteria;
use datasketches::error::{Error, ErrorKind};
use datasketches::kll::{KllSketch, KllValue};
use parquet::file::metadata::{KeyValue, ParquetMetaData};
use serde::{Deserialize, Serialize};

use super::SortOrder;
use crate::core::time::DateTime;
use crate::format::bytes_text::BytesForm;
use crate::io::objects::is_hex;
use crate::ops::civil::MICROS_PER_DAY;

/// The table property that has a table's ranges ([`Property`]).
pub(crate) const PROPERTY: &str = "smeltr.sortRanges";

/// The key of a Parquet file's footer that has the spread of its rows ([`Footer`]).
const FOOTER_KEY: &str = "smeltr.sortColumns";

/// How many bits number a column's ranges.
const BITS: usize = 5;

/// The characters of the id of a table's ranges, which only has to differ from those of the table's other ranges.
pub(crate) const RANGES_ID_CHARS: usize = 8;

/// How many ranges a column's values are divided into.
const RANGES: usize = 1 << BITS;

/// How many days' spreads a table keeps: those of the last days on which files were added ([`Property`]).
const KEPT: usize = 5;

/// How many values stand for a column's rows when its sketch makes ranges or is added at another weight. Each value
/// stands for one part in this many of the rows.
const POINTS: usize = 4096;

/// An estimate of the most memory that the sketch of one column uses: 700 values, the most that a sketch of the
/// library's default size keeps.
const SKETCH_BYTES: usize = 700 * (size_of::<Point>() + LONGEST_POINT);

/// The bytes that a sketch keeps of a longer text.
const LONGEST_POINT: usize = 64;

/// The fewest of a column's values that a sample has ([`Spreading::add`]). A column with at least twice as many is
/// sampled.
const SAMPLE: usize = 8192;

/// The fewest rows that a table's first ranges are made from.
const FEWEST_ROWS: u64 = 1000;

/// A table gets new ranges once one of its ranges has more than this many of a column's points, besides its commonest
/// value: a ninth of the rows. New ranges have far fewer, so they are not replaced at once.
const MOST_IN_RANGE: usize = POINTS / 9;

/// A value of a sort column, as ranges and sketches have it. One column's points compare as its values do,
/// except texts that differ only at the cut.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(untagged)]
enum Point<'a> {
    /// Any number or time, by its place among all floats. A column widened from one type of number to another keeps its
    /// points.
    Number(i64),
    /// Text, or bytes as their hexadecimal digits, cut to `LONGEST_POINT` bytes.
    Text(Cow<'a, str>),
}

impl Point<'_> {
    fn into_owned(self) -> Point<'static> {
        match self {
            Point::Number(number) => Point::Number(number),
            Point::Text(text) => Point::Text(text.into_owned().into()),
        }
    }

    /// A number to compare before the whole point, because that is faster. For a number it is the number itself, moved to
    /// `u64` in the same order. For a text it is the first eight bytes. Of two points of one column, the lesser never has
    /// the larger prefix, and two points may share one.
    fn prefix(&self) -> u64 {
        match self {
            Point::Number(number) => number.cast_unsigned() ^ (1 << 63),
            Point::Text(text) => {
                let mut first = [0; 8];
                let kept = text.len().min(first.len());
                first[..kept].copy_from_slice(&text.as_bytes()[..kept]);
                u64::from_be_bytes(first)
            }
        }
    }
}

/// Each of `values` as a point; None for a null.
fn points(values: &ArrayRef) -> Result<Vec<Option<Point<'_>>>, String> {
    let cast = |values: &ArrayRef, ty| arrow_cast::cast(values, &ty).map_err(|e| e.to_string());
    Ok(match values.data_type() {
        Arrow::Utf8 => (values.as_string::<i32>().iter())
            .map(|text| text.map(|text| Point::Text(text[..text.floor_char_boundary(LONGEST_POINT)].into())))
            .collect(),
        Arrow::Binary | Arrow::FixedSizeBinary(_) => (cast(values, Arrow::Binary)?.as_binary::<i32>().iter())
            .map(|bytes| {
                let bytes = bytes?;
                let kept = bytes.len().min(LONGEST_POINT / 2);
                Some(Point::Text(BytesForm::Hex.text(&bytes[..kept]).into()))
            })
            .collect(),
        ty => {
            // A date or a time has no cast to a float, but one to its count.
            let numbers = match ty.is_numeric() {
                true => values.clone(),
                false => cast(values, Arrow::Int64)?,
            };
            (cast(&numbers, Arrow::Float64)?.as_primitive::<Float64Type>().iter())
                .map(|number| Some(Point::Number(in_total_order(number?))))
                .collect()
        }
    })
}

/// A number that compares with others as [`f64::total_cmp`] compares the values they are made from.
fn in_total_order(value: f64) -> i64 {
    let bits = value.to_bits().cast_signed();
    if bits < 0 { bits ^ i64::MAX } else { bits }
}

/// The byte before a number in a sketch.
const NUMBER: u8 = 0;

/// The byte before a text in a sketch.
const TEXT: u8 = 1;

/// A sketch stores a point as a byte that says which kind it is, then as the library stores an integer or a text.
impl KllValue for Point<'static> {
    const MIN_SERIALIZED_SIZE: usize = 1 + String::MIN_SERIALIZED_SIZE;

    fn serialized_size(point: &Point) -> usize {
        1 + match point {
            Point::Number(number) => i64::serialized_size(number),
            Point::Text(text) => String::MIN_SERIALIZED_SIZE + text.len(),
        }
    }

    fn serialize(point: &Point, bytes: &mut SketchBytes) {
        match point {
            Point::Number(number) => {
                bytes.write_u8(NUMBER);
                <i64 as KllValue>::serialize(number, bytes);
            }
            Point::Text(text) => {
                bytes.write_u8(TEXT);
                <String as KllValue>::serialize(&text.to_string(), bytes);
            }
        }
    }

    fn deserialize(input: &mut SketchSlice<'_>) -> Result<Point<'static>, Error> {
        let invalid = |why: String| Error::new(ErrorKind::InvalidData, why);
        match input.read_u8().map_err(|e| invalid(e.to_string()))? {
            NUMBER => <i64 as KllValue>::deserialize(input).map(Point::Number),
            TEXT => <String as KllValue>::deserialize(input).map(|text| Point::Text(text.into())),
            kind => Err(invalid(format!("no point is of kind {kind}"))),
        }
    }
}

fn json(value: &impl Serialize) -> String {
    serde_json::to_string(value).expect("numbers and text")
}

/// The ranges of a table's sort columns.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Ranges {
    /// What the name of each file on the curve calls them.
    pub(crate) id: String,
    /// The sort order they were made for, as the table's format names it.
    order: String,
    /// Where each range but the first starts, in every column.
    starts: Vec<Vec<Point<'static>>>,
}

impl Ranges {
    /// New ranges for `order`, made so that the ranges of a column have shares of its `points` that are as equal as
    /// possible. The points are in order.
    fn new(order: &str, points: &[Vec<Point<'static>>]) -> Ranges {
        Ranges {
            id: BytesForm::Hex.text(&crate::crypto::random_bytes(RANGES_ID_CHARS / 2)),
            order: order.to_string(),
            starts: points.iter().map(|points| starts(points)).collect(),
        }
    }

    /// Whether they put rows on a curve in `order`.
    pub(crate) fn sorts(&self, order: &SortOrder) -> bool {
        *self.order == *order.name
            && is_hex(&self.id, RANGES_ID_CHARS)
            && self.starts.len() == order.keys.len()
            && self.starts.iter().all(|starts| starts.len() < RANGES)
    }

    /// The type of what [`Ranges::places`] gives.
    pub(super) fn place_type(&self) -> Arrow {
        Arrow::FixedSizeBinary((self.starts.len() * BITS) as i32)
    }

    /// The place on the curve of each row whose sort columns are `columns`. Places compare as their bytes do.
    pub(super) fn places(&self, columns: &[ArrayRef]) -> Result<ArrayRef, String> {
        let ranges = (self.starts.iter().zip(columns))
            .map(|(starts, values)| {
                let prefixes: Vec<u64> = starts.iter().map(Point::prefix).collect();
                let range = |point: Point| {
                    let prefix = point.prefix();
                    let from = prefixes.partition_point(|start| *start < prefix);
                    let same = prefixes[from..].iter().take_while(|start| **start == prefix).count();
                    from + range_of(&starts[from..from + same], &point)
                };
                let points = points(values)?.into_iter();
                Ok(points.map(|point| point.map_or(0, range)).collect())
            })
            .collect::<Result<Vec<Vec<usize>>, String>>()?;
        let rows = columns.first().map_or(0, |column| column.len());
        let mut bytes = Vec::with_capacity(rows * columns.len() * BITS);
        let place_bytes = columns.len() * BITS;
        let mut cell = vec![0; columns.len()];
        for row in 0..rows {
            if row > 0 && ranges.iter().all(|ranges| ranges[row] == ranges[row - 1]) {
                bytes.extend_from_within(bytes.len() - place_bytes..);
                continue;
            }
            (cell.iter_mut().zip(&ranges)).for_each(|(at, ranges)| *at = ranges[row]);
            place::<BITS>(&mut cell, &mut bytes);
        }
        let places = arrow_array::FixedSizeBinaryArray::try_new((cell.len() * BITS) as i32, bytes.into(), None);
        Ok(Arc::new(places.map_err(|e| e.to_string())?))
    }
}

/// The range that `point` is in, the first being 0, of those that start at `starts`.
fn range_of(starts: &[Point], point: &Point) -> usize {
    starts.partition_point(|start| start <= point)
}

/// Where the ranges of a column start, all but the first, when they divide `points`, which are in order, as evenly as
/// they can. Splits the fullest range that has several values until there are `RANGES`, so a value that many rows share
/// takes one range and leaves the others to the rest.
fn starts(points: &[Point<'static>]) -> Vec<Point<'static>> {
    let mut ranges = vec![points];
    while ranges.len() < RANGES {
        let middles = ranges.iter().map(|range| middle(range)).enumerate();
        let divisible = middles.filter_map(|(at, middle)| Some((at, middle?)));
        let Some((fullest, middle)) = divisible.max_by_key(|(at, _)| ranges[*at].len()) else {
            break;
        };
        let (low, high) = ranges[fullest].split_at(middle);
        ranges.splice(fullest..=fullest, [low, high]);
    }
    ranges[1..].iter().map(|range| range[0].clone()).collect()
}

/// The place nearest the middle of `points`, which are in order, where one value ends and the next starts. None when they
/// are all one value.
fn middle(points: &[Point]) -> Option<usize> {
    (1..points.len())
        .filter(|at| points[at - 1] != points[*at])
        .min_by_key(|at| at.abs_diff(points.len() / 2))
}

/// How many of `points`, which are in order, the fullest of the ranges that start at `starts` has, each without its
/// commonest value, because no new ranges could divide that.
fn fullest(starts: &[Point], points: &[Point]) -> usize {
    let ranges = points.chunk_by(|a, b| range_of(starts, a) == range_of(starts, b));
    let without_commonest = ranges.map(|range| {
        let commonest = range.chunk_by(|a, b| a == b).map(<[Point]>::len).max();
        range.len() - commonest.unwrap_or(0)
    });
    without_commonest.max().unwrap_or(0)
}

/// Appends to `bytes` the place of `cell`, a number of `BITS` bits for each column, on the Hilbert curve: a byte for each of
/// the place's bits, the highest first. John Skilling's method, "Programming the Hilbert curve"
/// (https://doi.org/10.1063/1.1751381). `cell` is left changed.
fn place<const BITS: usize>(cell: &mut [usize], bytes: &mut Vec<u8>) {
    // From the largest square of the grid to the smallest, turn the cell to how the curve crosses its square.
    for bit in (1..BITS).rev().map(|bit| 1 << bit) {
        for at in 0..cell.len() {
            if cell[at] & bit != 0 {
                cell[0] ^= bit - 1;
            } else {
                let swapped = (cell[0] ^ cell[at]) & (bit - 1);
                cell[0] ^= swapped;
                cell[at] ^= swapped;
            }
        }
    }
    // Number the squares in the order the curve crosses them, which is the order of a Gray code.
    for at in 1..cell.len() {
        cell[at] ^= cell[at - 1];
    }
    let last = cell[cell.len() - 1];
    let flipped = ((1..BITS).map(|bit| 1 << bit))
        .filter(|bit| last & bit != 0)
        .fold(0, |flipped, bit| flipped ^ (bit - 1));
    for bit in (0..BITS).rev() {
        bytes.extend(cell.iter().map(|at| ((at ^ flipped) >> bit & 1) as u8));
    }
}

/// How one column's rows are spread. A null is no value. Its text is the library's own form of a sketch, in base64.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(into = "String", try_from = "String")]
struct Sketch(KllSketch<Point<'static>>);

impl From<Sketch> for String {
    fn from(sketch: Sketch) -> String {
        BytesForm::Base64.text(&sketch.0.serialize())
    }
}

impl TryFrom<String> for Sketch {
    type Error = String;

    fn try_from(text: String) -> Result<Sketch, String> {
        let mut bytes = Vec::new();
        if !BytesForm::Base64.read(text.as_bytes(), &mut bytes) {
            return Err("not base64".to_string());
        }
        KllSketch::deserialize(&bytes).map(Sketch).map_err(|e| e.to_string())
    }
}

impl Sketch {
    /// `POINTS` of its values, in order, that divide its rows evenly. None of a column of nulls alone.
    fn points(&self) -> Vec<Point<'static>> {
        let ranks: Vec<f64> = (0..POINTS).map(|at| (at as f64 + 0.5) / POINTS as f64).collect();
        let points = self.0.sorted_view().quantiles(&ranks, SearchCriteria::Inclusive);
        points.expect("ranks between 0 and 1").unwrap_or_default()
    }
}

/// How rows are spread over the columns of a sort order.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Spread {
    /// The sort order, as the table's format names it.
    order: String,
    sketches: Vec<Sketch>,
}

impl Spread {
    /// Of no rows yet. None when `order` takes no curve.
    pub(crate) fn new(order: &SortOrder) -> Option<Spread> {
        order.takes_curve().then(|| Spread {
            order: order.name.to_string(),
            sketches: order.keys.iter().map(|_| Sketch::default()).collect(),
        })
    }

    /// That of the rows that `spreads` describe together. None when one of them is not known, or `order` takes no curve.
    pub(crate) fn sum(order: &SortOrder, spreads: impl IntoIterator<Item = Option<Spread>>) -> Option<Spread> {
        let mut all = Spread::new(order)?;
        for spread in spreads {
            all.merge(&spread?);
        }
        Some(all)
    }

    fn is_of(&self, order: &SortOrder) -> bool {
        *self.order == *order.name && self.sketches.len() == order.keys.len()
    }

    /// Whether no column has more than a ninth of its rows elsewhere than `other` has them, so that `other` can stand for
    /// these rows too.
    fn is_like(&self, other: &Spread) -> bool {
        (self.points().iter().zip(&other.points())).all(|(own, other)| {
            (own.iter().chain(other))
                .all(|point| range_of(own, point).abs_diff(range_of(other, point)) <= MOST_IN_RANGE)
        })
    }

    /// How many rows these are.
    fn rows(&self) -> u64 {
        let rows = self.sketches.iter().map(|sketch| sketch.0.total_weight());
        rows.max().unwrap_or(0)
    }

    /// The [`Sketch::points`] of each column.
    fn points(&self) -> Vec<Vec<Point<'static>>> {
        self.sketches.iter().map(Sketch::points).collect()
    }

    /// New ranges that fit the rows. None when there are no rows.
    pub(crate) fn ranges(&self) -> Option<Ranges> {
        (self.rows() > 0).then(|| Ranges::new(&self.order, &self.points()))
    }

    /// Adds the rows that `other` describes.
    pub(crate) fn merge(&mut self, other: &Spread) {
        for (sketch, other) in self.sketches.iter_mut().zip(&other.sketches) {
            sketch.0.merge(&other.0);
        }
    }

    /// Adds the rows that `other` describes, as if they were `weight` rows. A sketch cannot change the weight of what it
    /// has, so this adds values that stand for its rows.
    fn merge_as(&mut self, other: &Spread, weight: u64) {
        let rows = u128::from(other.rows().max(1));
        for (sketch, other) in self.sketches.iter_mut().zip(&other.sketches) {
            // A null is no value, so a column may have fewer values than there are rows.
            let weight = u128::from(other.0.total_weight()) * u128::from(weight) / rows;
            // The weight of the points before one, so that all of them together have exactly `weight`.
            let before = |at: usize| (weight * at as u128 / POINTS as u128) as u64;
            for (at, point) in other.points().into_iter().enumerate() {
                sketch.0.update_with_weight(point, before(at + 1) - before(at));
            }
        }
    }
}

/// Finds how rows are spread over the columns of `order` as they come.
pub(crate) struct Spreading {
    order: SortOrder,
    spread: Spread,
    /// How the rows of the whole merge that these are part of are spread, when that is known. Then these are not looked
    /// at, and count as a share of those.
    merge: Option<Spread>,
}

impl Spreading {
    /// Of no rows yet. `merge` is how the rows of the whole merge are spread, when these are part of one. None when
    /// `order` takes no curve.
    pub(crate) fn new(order: &SortOrder, merge: Option<Spread>) -> Option<Spreading> {
        Some(Spreading {
            order: order.clone(),
            spread: Spread::new(order)?,
            merge,
        })
    }

    /// Adds the rows of `batches`. When they have many values of a column, only a sample of those goes into its sketch:
    /// the values are divided into groups of equal size, and one picked at random from each stands for its group. A pick
    /// at a fixed place could follow a pattern that repeats in the rows.
    pub(crate) fn add(&mut self, batches: &[RecordBatch]) -> Result<(), String> {
        if self.merge.is_some() {
            return Ok(());
        }
        let batches = (batches.iter())
            .map(|batch| self.order.columns(batch))
            .collect::<Result<Vec<_>, _>>()?;
        for (column, sketch) in self.spread.sketches.iter_mut().enumerate() {
            let batches = batches.iter().map(|columns| &columns[column]);
            let count: usize = (batches.clone()).map(|values| values.len() - values.null_count()).sum();
            // A power of two, because merging a sketch with itself doubles its weight.
            let group = 1 << (count / SAMPLE).max(1).ilog2();
            let random = crate::crypto::random_bytes(count.div_ceil(group) * size_of::<u32>());
            let mut picks = (random.as_chunks().0.iter().enumerate())
                .map(|(at, random)| at * group + u32::from_ne_bytes(*random) as usize % group)
                .peekable();
            let mut sample = Sketch::default();
            let mut places = 0..;
            for values in batches {
                for (point, place) in points(values)?.into_iter().flatten().zip(places.by_ref()) {
                    if picks.next_if_eq(&place).is_some() {
                        sample.0.update(point.into_owned());
                    }
                }
            }
            for _ in 0..group.ilog2() {
                sample.0.merge(&sample.0.clone());
            }
            sketch.0.merge(&sample.0);
        }
        Ok(())
    }

    /// What the footer of a file of these `rows` rows says of its sort columns.
    pub(crate) fn footer(mut self, rows: u64, counted: bool) -> KeyValue {
        if let Some(merge) = &self.merge {
            self.spread.merge_as(merge, rows);
        }
        let footer = Footer {
            spread: self.spread,
            ranges: self.order.ranges,
            counted,
        };
        KeyValue::new(FOOTER_KEY.to_string(), json(&footer))
    }

    /// An estimate of the most memory that its own sketches use. A merge has up to two more for each column, which are not
    /// counted.
    pub(crate) fn bytes(&self) -> usize {
        self.spread.sketches.len() * SKETCH_BYTES
    }
}

/// What a file's footer says of its sort columns.
#[derive(Serialize, Deserialize)]
pub(crate) struct Footer {
    /// How its rows are spread. A file of a merge has its share of the whole merge's, so the files of a cluster add up to
    /// the spread of the cluster's rows.
    pub(crate) spread: Spread,
    /// The ranges that put its rows on a curve; None when its columns sort them in turn, or do not sort them.
    pub(crate) ranges: Option<Arc<Ranges>>,
    /// Whether compaction wrote it, so that a [`Day`] has counted its rows.
    counted: bool,
}

impl Footer {
    /// What the footer `metadata` says of the columns of `order`. None when it says nothing of them.
    pub(crate) fn read(metadata: &ParquetMetaData, order: &SortOrder) -> Option<Footer> {
        let entries = metadata.file_metadata().key_value_metadata()?;
        let entry = entries.iter().find(|entry| entry.key == FOOTER_KEY)?;
        let footer: Footer = serde_json::from_str(entry.value.as_ref()?).ok()?;
        (footer.spread.is_of(order) && footer.ranges.iter().all(|ranges| ranges.sorts(order))).then_some(footer)
    }
}

/// The files that compaction has read for the first time since the table's property was last written.
#[derive(Default)]
pub(crate) struct Day {
    /// The spread of their rows; None until it reads one.
    spreading: Option<Spreading>,
}

impl Day {
    /// Counts a file whose rows are ordered by `order` and whose footer says `footer`. Returns whether each batch of
    /// its rows is still to be counted ([`Day::add`]), because its footer does not have their spread.
    /// A file whose rewrite fails after this is counted again when it is tried again.
    pub(crate) fn count(&mut self, order: &SortOrder, footer: Option<Footer>) -> bool {
        if footer.as_ref().is_some_and(|footer| footer.counted) {
            return false;
        }
        if (self.spreading.as_ref()).is_none_or(|spreading| spreading.order.name != order.name) {
            self.spreading = Spreading::new(order, None);
        }
        if let (Some(spreading), Some(Footer { spread, .. })) = (&mut self.spreading, &footer) {
            spreading.spread.merge(spread);
        }
        footer.is_none()
    }

    /// Adds the rows of `batch`, of a file that [`Day::count`] did not find the spread of.
    pub(crate) fn add(&mut self, batch: &RecordBatch) -> Result<(), String> {
        self.spreading
            .as_mut()
            .map_or(Ok(()), |spreading| spreading.add(std::slice::from_ref(batch)))
    }

    /// The new value of the property, which is now `stored`, for a table sorted by `order`. None leaves it as it is, as
    /// every run before the `daily` one does unless the table has no ranges yet. All the files that workers add on the
    /// day of `now` go into one spread. When this worker's files are already like that spread, the value is `stored`.
    pub(crate) fn property(
        &self,
        stored: Option<&str>,
        order: &SortOrder,
        daily: bool,
        now: DateTime,
    ) -> Option<String> {
        let day = &self.spreading.as_ref()?.spread;
        if !day.is_of(order) {
            return None;
        }
        let (present, mut newest) = match stored.and_then(|stored| Property::read(stored, order)) {
            Some(kept) if daily => (Some(kept.ranges), kept.newest),
            None if day.rows() >= FEWEST_ROWS => (None, BTreeMap::new()),
            _ => return None,
        };
        let today = now.as_micros().div_euclid(MICROS_PER_DAY);
        if newest.get(&today).is_some_and(|spread| day.is_like(spread)) {
            return stored.map(str::to_string);
        }
        newest.entry(today).or_insert(Spread::new(order)?).merge(day);
        while newest.len() > KEPT {
            newest.pop_first();
        }
        let points = Spread::sum(order, newest.values().cloned().map(Some))?.points();
        let fits = |ranges: &Ranges| {
            let mut columns = ranges.starts.iter().zip(&points);
            columns.all(|(starts, points)| fullest(starts, points) <= MOST_IN_RANGE)
        };
        let ranges = present
            .filter(fits)
            .unwrap_or_else(|| Ranges::new(&order.name, &points));
        Some(json(&Property { ranges, newest }))
    }
}

/// What the table's property has.
#[derive(Serialize, Deserialize)]
pub(super) struct Property {
    pub(super) ranges: Ranges,
    /// How the rows that workers added on each of the table's newest days are spread, keyed by the day, counted from
    /// the Unix epoch.
    newest: BTreeMap<i64, Spread>,
}

impl Property {
    /// What the property `stored` has, when its ranges put rows on a curve in `order`.
    pub(super) fn read(stored: &str, order: &SortOrder) -> Option<Property> {
        let property: Property = serde_json::from_str(stored).ok()?;
        (property.ranges.sorts(order) && property.newest.values().all(|spread| spread.is_of(order))).then_some(property)
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::collections::BTreeSet;

    use arrow_array::types::Int64Type;
    use arrow_array::{
        BinaryArray, BooleanArray, Date32Array, Decimal128Array, FixedSizeBinaryArray, Float32Array, Float64Array,
        Int32Array, Int64Array, StringArray, Time64MicrosecondArray, TimestampMicrosecondArray,
        TimestampNanosecondArray,
    };

    use super::*;
    use crate::fuzz::Rng;
    use crate::io::parquet::FileWriter;
    use crate::io::sort::Sorter;
    use crate::io::sort::tests::in_turn;
    use crate::io::table::ROW_GROUPS;

    /// The property of a table sorted by `order`, with ranges made from `rows`, however few they are.
    pub(crate) fn property_for(order: &SortOrder, rows: &RecordBatch) -> String {
        let spread = spread_of(order, rows);
        json(&Property {
            ranges: Ranges::new(&order.name, &spread.points()),
            newest: BTreeMap::from([(0, spread)]),
        })
    }

    /// `order`, whose format calls it `name`, on the curve of ranges made from `rows`.
    pub(crate) fn curved(order: &SortOrder, name: &str, rows: &RecordBatch) -> SortOrder {
        let named = order.clone().on_curve(None, name);
        let property = property_for(&named, rows);
        named.on_curve(Some(&property), name)
    }

    /// The share of the rows that `spread` describes whose value in `column` is below `value`.
    pub(crate) fn share_below(spread: &Spread, column: usize, value: i64) -> f64 {
        let value = Point::Number(in_total_order(value as f64));
        let points = &spread.points()[column];
        points.iter().filter(|point| **point < value).count() as f64 / POINTS as f64
    }

    fn spread_of(order: &SortOrder, rows: &RecordBatch) -> Spread {
        let mut spreading = Spreading::new(order, None).unwrap();
        spreading.add(std::slice::from_ref(rows)).unwrap();
        spreading.spread
    }

    /// The rows come in batches that end in the middle of a group. The hosts take turns, and there are as many
    /// hosts as a group has rows, so a pick at a fixed place in each group would find a single host.
    #[test]
    fn a_sample_stands_for_every_row() {
        const ROWS: i64 = 200_000;
        const RARE: i64 = 1000;
        let hosts = 1 << (ROWS as usize / SAMPLE).ilog2();
        let rows = |rows: std::ops::Range<i64>| {
            let host = Int64Array::from_iter_values(rows.clone().map(|row| row % hosts));
            let rare = Int64Array::from_iter(rows.map(|row| (row % RARE == 0).then_some(row)));
            RecordBatch::try_from_iter([("host", Arc::new(host) as ArrayRef), ("rare", Arc::new(rare))]).unwrap()
        };
        let batches: Vec<RecordBatch> = (0..ROWS)
            .step_by(777)
            .map(|at| rows(at..(at + 777).min(ROWS)))
            .collect();
        let mut spreading = Spreading::new(&in_turn(&["host", "rare"]), None).unwrap();
        spreading.add(&batches).unwrap();
        let spread = spreading.spread;

        assert_eq!(spread.rows(), ROWS as u64);
        for host in 1..hosts {
            let (share, below) = (share_below(&spread, 0, host), host as f64 / hosts as f64);
            assert!(
                (share - below).abs() < 0.05,
                "{share} of the rows are below host {host}, not {below}"
            );
        }
        let rare = &spread.sketches[1].0;
        assert_eq!(
            rare.total_weight(),
            (ROWS / RARE) as u64,
            "a column with few values keeps them all"
        );
        assert_eq!(rare.num_retained(), (ROWS / RARE) as usize);
    }

    /// Asserts that the curve passes through each cell of a grid of `columns` columns once, and moves to a
    /// neighbour each time.
    fn steps_to_neighbours<const BITS: usize>(columns: usize) {
        let mut cells: Vec<(Vec<u8>, Vec<usize>)> = (0..1usize << (BITS * columns))
            .map(|cell| {
                let cell: Vec<usize> = (0..columns).map(|at| cell >> (BITS * at) & ((1 << BITS) - 1)).collect();
                let mut bytes = Vec::new();
                place::<BITS>(&mut cell.clone(), &mut bytes);
                (bytes, cell)
            })
            .collect();
        cells.sort();
        for pair in cells.windows(2) {
            assert_ne!(pair[0].0, pair[1].0, "two cells are at one place");
            let steps: usize = (pair[0].1.iter().zip(&pair[1].1)).map(|(a, b)| a.abs_diff(*b)).sum();
            assert_eq!(steps, 1, "{pair:?}");
        }
    }

    #[test]
    fn a_row_is_placed_by_its_whole_values_when_their_first_bytes_are_the_same() {
        let texts = [
            "",
            "10.0.0.1",
            "10.0.0.1\0",
            "10.0.0.10",
            "10.0.0.11",
            "10.0.0.2",
            "9",
            "9\0",
            "é",
            "ééééé",
        ];
        let numbers = [i64::MIN, -5, -1, 0, 1, 2, 3, 1 << 40, (1 << 40) + 1, i64::MAX];
        let columns: Vec<ArrayRef> = vec![Arc::new(StringArray::from_iter_values(texts)), longs(numbers)];
        let starts: Vec<Vec<Point>> = (columns.iter())
            .map(|column| {
                points(column)
                    .unwrap()
                    .into_iter()
                    .flatten()
                    .skip(1)
                    .step_by(2)
                    .map(Point::into_owned)
                    .collect()
            })
            .collect();
        let ranges = Ranges {
            id: String::new(),
            order: String::new(),
            starts,
        };
        let places = ranges.places(&columns).unwrap();
        let points: Vec<_> = columns.iter().map(|column| points(column).unwrap()).collect();
        for row in 0..texts.len() {
            let mut cell: Vec<usize> = (points.iter().zip(&ranges.starts))
                .map(|(points, starts)| range_of(starts, points[row].as_ref().unwrap()))
                .collect();
            let mut place = Vec::new();
            super::place::<BITS>(&mut cell, &mut place);
            assert_eq!(places.as_fixed_size_binary().value(row), place, "row {row}");
        }
    }

    #[test]
    fn the_curve_passes_through_every_cell_once_and_steps_to_a_neighbour() {
        steps_to_neighbours::<BITS>(2);
        steps_to_neighbours::<BITS>(3);
        steps_to_neighbours::<3>(4);
        steps_to_neighbours::<2>(5);
        steps_to_neighbours::<2>(6);
        steps_to_neighbours::<2>(8);
        steps_to_neighbours::<2>(10);
    }

    fn batch(columns: Vec<ArrayRef>) -> RecordBatch {
        let named = columns.into_iter().enumerate().map(|(at, c)| (["a", "b"][at], c, true));
        RecordBatch::try_from_iter_with_nullable(named).unwrap()
    }

    fn longs(values: impl IntoIterator<Item = i64>) -> ArrayRef {
        Arc::new(values.into_iter().collect::<Int64Array>())
    }

    /// The share of 32 files, of rows `sorter` sorts, that a filter on one value of each column reads, in percent.
    fn read(sorter: &Sorter, rows: &RecordBatch) -> Vec<usize> {
        let mut sorted = Vec::new();
        sorter
            .sort(std::slice::from_ref(rows), |batch| sorted.push(batch))
            .unwrap();
        let sorted = arrow_select::concat::concat_batches(&rows.schema(), &sorted).unwrap();
        let of_file = sorted.num_rows() / 32;
        (sorted.columns().iter())
            .map(|column| {
                let values = column.as_primitive::<Int64Type>().values();
                let files: Vec<_> = (values.chunks(of_file))
                    .map(|f| (f.iter().min(), f.iter().max()))
                    .collect();
                let wanted: Vec<i64> = values.iter().step_by(97).copied().collect();
                let read = |v: &i64| {
                    files
                        .iter()
                        .filter(|(least, most)| *least <= Some(v) && Some(v) <= *most)
                        .count()
                };
                wanted.iter().map(read).sum::<usize>() * 100 / (wanted.len() * files.len())
            })
            .collect()
    }

    fn random(rng: &mut Rng, rows: usize, most: usize) -> ArrayRef {
        longs((0..rows).map(|_| rng.below(most) as i64))
    }

    #[test]
    fn a_rows_place_is_the_same_whichever_rows_come_before_it() {
        let rng = &mut Rng::seeded(8);
        let text = |column: ArrayRef| arrow_cast::cast(&column, &Arrow::Utf8).unwrap();
        let columns = vec![random(rng, 2000, 50), text(random(rng, 2000, 300))];
        let rows = batch(columns.clone());
        let order = curved(&in_turn(&["a", "b"]), "o", &rows);
        let ranges = order.ranges.as_ref().unwrap();
        let places = ranges.places(&columns).unwrap();
        for row in 0..rows.num_rows() {
            let alone = columns.iter().map(|c| c.slice(row, 1)).collect::<Vec<_>>();
            assert_eq!(*ranges.places(&alone).unwrap(), *places.slice(row, 1), "row {row}");
        }
    }

    #[test]
    fn a_filter_on_any_column_of_a_curve_skips_files_and_on_a_plain_sort_only_the_first_does() {
        let rng = &mut Rng::seeded(1);
        let rows = batch(vec![random(rng, 32_000, 1 << 40), random(rng, 32_000, 1 << 40)]);
        let plain = in_turn(&["a", "b"]);
        let on_plain = read(&Sorter::new(&plain, &rows.schema()).unwrap(), &rows);
        let on_curve = read(
            &Sorter::new(&curved(&plain, "o", &rows), &rows.schema()).unwrap(),
            &rows,
        );
        assert!(on_plain[0] < 5 && on_plain[1] > 95, "{on_plain:?}");
        assert!(on_curve.iter().all(|&read| read < 30), "{on_curve:?}");
    }

    /// A column of a thousand values of each type that a table can sort by (`Sorter::new`), each in the order of its values.
    /// Add each new sortable type here, because `points` must take it.
    fn of_every_type() -> Vec<ArrayRef> {
        let n = || 0..1000i64;
        let ids: Vec<[u8; 16]> = n().map(|v| (v as u128 * 7919).to_be_bytes()).collect();
        vec![
            Arc::new(n().map(|v| Some(v >= 500)).collect::<BooleanArray>()),
            Arc::new(n().map(|v| v as i32 - 500).collect::<Int32Array>()),
            longs(n().map(|v| (v - 500) << 50)),
            Arc::new(n().map(|v| (v - 500) as f32 / 7.0).collect::<Float32Array>()),
            Arc::new(n().map(|v| (v as f64 - 500.0) * 1e300).collect::<Float64Array>()),
            Arc::new(
                (n().map(|v| i128::from(v - 500) * 10i128.pow(34) + 7)
                    .collect::<Decimal128Array>())
                .with_precision_and_scale(38, 9)
                .unwrap(),
            ),
            Arc::new(n().map(|v| Some(format!("\"é\\{v:04}\n"))).collect::<StringArray>()),
            Arc::new(n().map(|v| Some(v.to_be_bytes())).collect::<BinaryArray>()),
            Arc::new(FixedSizeBinaryArray::try_from_iter(ids.iter()).unwrap()),
            Arc::new(Date32Array::from_iter_values(n().map(|v| v as i32 * 40 - 9000))),
            Arc::new(Time64MicrosecondArray::from_iter_values(n().map(|v| v * 86_000_000))),
            Arc::new(TimestampMicrosecondArray::from_iter_values(n().map(|v| v * 1_000_001)).with_timezone("UTC")),
            Arc::new(TimestampNanosecondArray::from_iter_values(
                n().map(|v| v * 1_000_000_007),
            )),
        ]
    }

    /// The values of a column with no nulls, as points.
    fn points_of(values: &ArrayRef) -> Vec<Point<'_>> {
        points(values).unwrap().into_iter().map(Option::unwrap).collect()
    }

    #[test]
    fn a_files_footer_gives_back_the_spread_and_the_ranges_of_columns_of_every_type() {
        for column in of_every_type() {
            let ty = column.data_type().clone();
            let rows = batch(vec![column.clone(), longs(0..1000)]);
            let order = curved(&in_turn(&["a", "b"]), "o", &rows);
            let sorter = Arc::new(Sorter::new(&order, &rows.schema()).unwrap());
            let codec = crate::io::settings::Compression::None.into();
            let mut writer = FileWriter::of_table(rows.schema(), &codec, &[], None, ROW_GROUPS)
                .spread_over(&order, None)
                .sorted_by(sorter);
            writer.write_batch(rows.clone());
            let (_, written) = writer.finish();
            let footer = Footer::read(&written.metadata, &order).unwrap_or_else(|| panic!("no footer for {ty}"));
            assert!(footer.counted);
            assert_eq!(json(&footer.ranges), json(&order.ranges), "{ty}");
            assert_eq!(footer.spread.rows(), 1000, "{ty}");
            let points = points_of(&column);
            assert!(fullest(&starts(&footer.spread.points()[0]), &points) <= 100, "{ty}");
            let another = in_turn(&["a", "b"]).on_curve(None, "p");
            assert!(Footer::read(&written.metadata, &another).is_none(), "another order");
        }
    }

    #[test]
    fn the_points_of_a_column_of_any_type_compare_as_its_values_do() {
        for column in of_every_type() {
            let points = points_of(&column);
            assert!(points.is_sorted() && points[0] < points[999], "{}", column.data_type());
        }
        let floats = [
            -f64::NAN,
            f64::NEG_INFINITY,
            -1.0,
            -0.0,
            0.0,
            1e-300,
            1.0,
            f64::INFINITY,
            f64::NAN,
        ];
        let floats: ArrayRef = Arc::new(Float64Array::from(floats.to_vec()));
        assert!(points_of(&floats).is_sorted_by(|a, b| a < b));
        let narrow: ArrayRef = Arc::new(Int32Array::from(vec![-7, 9]));
        assert_eq!(
            points_of(&narrow),
            points_of(&longs([-7, 9])),
            "a widened column keeps its points"
        );
        let null: ArrayRef = Arc::new(Int64Array::from(vec![None, Some(1)]));
        assert_eq!(points(&null).unwrap()[0], None);
        let long: ArrayRef = Arc::new(StringArray::from(vec!["é".repeat(500)]));
        assert_eq!(points_of(&long), [Point::Text("é".repeat(LONGEST_POINT / 2).into())]);
        let long: ArrayRef = Arc::new(BinaryArray::from(vec![&[9u8; 500][..]]));
        assert_eq!(points_of(&long), [Point::Text("09".repeat(LONGEST_POINT / 2).into())]);
    }

    #[test]
    fn a_sketch_gives_back_numbers_and_texts_as_it_took_them() {
        let numbers = [i64::MIN, -1, 0, 1, i64::MAX].map(Point::Number);
        let texts = ["", "a", "\"\\", "é"].map(|text| Point::Text(text.into()));
        for points in [&numbers[..], &texts, &numbers[..1], &texts[..1], &[]] {
            let mut sketch = Sketch::default();
            points.iter().for_each(|point| sketch.0.update(point.clone()));
            let read = Sketch::try_from(String::from(sketch.clone())).unwrap();
            assert_eq!(read.points(), sketch.points());
            assert_eq!(read.0.total_weight(), points.len() as u64);
        }
    }

    /// A file from a build between releases can have its points as JSON. Its sketch is refused, so its rows are counted
    /// again.
    #[test]
    fn a_sketch_of_points_stored_as_json_is_not_read() {
        for points in [
            &["0"; 3][..],
            &["1"],
            &["4611686018427387904", "-3"],
            &["\"\"", "\"host\""],
        ] {
            let mut sketch = KllSketch::<String>::default();
            points.iter().for_each(|point| sketch.update(point.to_string()));
            let stored = BytesForm::Base64.text(&sketch.serialize());
            assert!(Sketch::try_from(stored).is_err(), "{points:?}");
        }
    }

    #[test]
    fn a_property_that_is_not_of_the_tables_order_leaves_a_plain_sort() {
        let rows = batch(vec![longs(0..100), longs(0..100)]);
        let plain = in_turn(&["a", "b"]).on_curve(None, "o");
        let text = property_for(&plain, &rows);
        let order = plain.clone().on_curve(Some(&text), "o");
        assert!(order.ranges_id().is_some() && order.declared_id().is_none());
        let slash = text.replace(order.ranges_id().unwrap(), "../../up");
        let mut crowded: Property = serde_json::from_str(&text).unwrap();
        crowded.ranges.starts[1].push(Point::Number(1));
        let crowded = json(&crowded);
        let mut torn: serde_json::Value = serde_json::from_str(&text).unwrap();
        torn["newest"]["0"]["sketches"][0] = "AAAA".into();
        let torn = torn.to_string();
        for (stored, name) in [
            (None, "o"),
            (Some("{"), "o"),
            (Some(&*text), "p"),
            (Some(&*slash), "o"),
            (Some(&*crowded), "o"),
            (Some(&*torn), "o"),
        ] {
            assert_eq!(
                plain.clone().on_curve(stored, name).ranges_id(),
                None,
                "{stored:?} {name}"
            );
        }
        for columns in [&["a"][..], &["a", "b", "a"]] {
            assert_eq!(
                in_turn(columns).on_curve(Some(&text), "o").ranges_id(),
                None,
                "{columns:?}"
            );
        }
    }

    /// A day that read one file of `rows`, whose footer does not have their spread.
    fn day(order: &SortOrder, rows: &RecordBatch) -> Day {
        let mut day = Day::default();
        assert!(day.count(order, None));
        day.add(rows).unwrap();
        day
    }

    /// A day that read 5000 rows of a table sorted by `order`, two columns of numbers. The second has those after `from`.
    pub(crate) fn day_of_numbers(order: &SortOrder, from: i64) -> Day {
        day(order, &rows_with(&mut Rng::seeded(1), |v| from + v))
    }

    impl Day {
        pub(crate) fn is_empty(&self) -> bool {
            self.spreading.is_none()
        }
    }

    /// How many rows the property `stored` describes.
    pub(crate) fn rows_described(stored: &str) -> u64 {
        let property: Property = serde_json::from_str(stored).unwrap();
        property.newest.values().map(Spread::rows).sum()
    }

    /// Noon of the day `day`.
    fn noon(day: i64) -> DateTime {
        DateTime::from_micros(day * MICROS_PER_DAY + MICROS_PER_DAY / 2)
    }

    /// The property of a table sorted by `order` after a daily run that read one file of `rows`, when it was `stored`:
    /// a day after its last.
    fn after(stored: Option<&Property>, order: &SortOrder, rows: &RecordBatch) -> Property {
        let next = stored.map_or(0, |stored| stored.newest.last_key_value().unwrap().0 + 1);
        after_on(next, stored, order, rows)
    }

    /// [`after`], on the day `on`.
    fn after_on(on: i64, stored: Option<&Property>, order: &SortOrder, rows: &RecordBatch) -> Property {
        let stored = stored.map(json);
        let property = day(order, rows).property(stored.as_deref(), order, true, noon(on));
        serde_json::from_str(&property.unwrap()).unwrap()
    }

    /// Rows whose first column is random and whose second has the `values` of 0 to 5000.
    fn rows_with(rng: &mut Rng, values: impl Fn(i64) -> i64) -> RecordBatch {
        batch(vec![random(rng, 5000, 1 << 40), longs((0..5000).map(values))])
    }

    #[test]
    fn a_day_counts_each_file_once_from_its_footer_or_from_its_rows() {
        let order = in_turn(&["a", "b"]).on_curve(None, "o");
        let rows = batch(vec![longs(0..100), longs(0..100)]);
        let footer = |counted| {
            Some(Footer {
                spread: spread_of(&order, &rows),
                ranges: None,
                counted,
            })
        };
        let counts = |day: &Day| day.spreading.as_ref().map(|spreading| spreading.spread.rows());
        let mut day = Day::default();
        assert!(!day.count(&order, footer(true)), "compaction wrote it");
        assert_eq!(counts(&day), None);
        assert!(!day.count(&order, footer(false)));
        assert_eq!(counts(&day), Some(100));
        assert!(day.count(&order, None));
        day.add(&rows).unwrap();
        assert_eq!(counts(&day), Some(200));
        assert!(day.count(&in_turn(&["b", "a"]).on_curve(None, "p"), None));
        assert_eq!(counts(&day), Some(0), "the table's sort order changed");
    }

    #[test]
    fn a_table_gets_its_first_ranges_on_any_run_and_then_changes_only_on_the_daily_one() {
        let order = in_turn(&["a", "b"]).on_curve(None, "o");
        let rows = rows_with(&mut Rng::seeded(2), |v| v);
        let few = rows.slice(0, FEWEST_ROWS as usize - 1);
        assert!(
            day(&order, &few).property(None, &order, true, noon(0)).is_none(),
            "too few rows"
        );
        assert!(
            Day::default().property(None, &order, true, noon(0)).is_none(),
            "no new file"
        );
        let read = day(&order, &rows);
        let first = read.property(None, &order, false, noon(0)).unwrap();
        assert!(read.property(Some(&first), &order, false, noon(0)).is_none());
        let next = day(&order, &few).property(Some(&first), &order, true, noon(1));
        assert!(next.is_some_and(|next| next != first));
    }

    #[test]
    fn ranges_change_once_one_holds_more_than_a_ninth_of_the_rows_besides_its_commonest_value() {
        let order = in_turn(&["a", "b"]).on_curve(None, "o");
        let rng = &mut Rng::seeded(3);
        // A day of five times as many rows.
        let day = |rng: &mut Rng, much: u64, values: &dyn Fn(i64) -> i64| {
            let rows = rows_with(rng, values);
            let picked: arrow_array::UInt64Array = (0..5 * much).map(|at| at * 1000 / much).collect();
            arrow_select::take::take_record_batch(&rows, &picked).unwrap()
        };
        let first = after(None, &order, &day(rng, 900, &|v| v));
        // Whether each of several days in turn, of so much data and the `values` of the second column, changes the
        // ranges.
        let mut changes = |days: &[(u64, &dyn Fn(i64) -> i64)]| {
            let mut property: Property = serde_json::from_str(&json(&first)).unwrap();
            let mut change = |(much, values): &(u64, &dyn Fn(i64) -> i64)| {
                let next = after(Some(&property), &order, &day(rng, *much, values));
                let changed = next.ranges.id != property.ranges.id;
                property = next;
                changed
            };
            days.iter().map(&mut change).collect::<Vec<_>>()
        };
        assert_eq!(
            changes(&[(100, &|v| v), (500, &|v| v + 1), (1000, &|v| 4999 - v)]),
            [false; 3],
            "the same spread"
        );
        let past_the_end = |v| v + 1_000_000;
        assert_eq!(
            changes(&[(50, &past_the_end), (300, &past_the_end), (1000, &past_the_end)]),
            [false, true, false],
            "a twentieth of the data, a quarter of it, and then most of it, on the quarter of the ranges it has by then"
        );
        assert_eq!(
            changes(&[(300, &|_| 7), (1000, &|_| 7)]),
            [false; 2],
            "a common value, which new ranges cannot divide"
        );
        // Two thirds of the rows have one value, and then the values of the rest change.
        let mostly_53 = |v| if v % 3 < 2 { 53 } else { v };
        let mostly_53_moved = |v| if v % 3 < 2 { 53 } else { v + 1_000_000 };
        assert_eq!(
            changes(&[
                (1000, &mostly_53),
                (1000, &mostly_53),
                (1000, &mostly_53_moved),
                (1000, &mostly_53_moved)
            ]),
            [false, false, false, true],
            "one value becomes common, stays common, and then the rest move"
        );
    }

    #[test]
    fn a_column_of_one_value_gets_ranges_for_the_others_once_they_come() {
        let order = in_turn(&["a", "b"]).on_curve(None, "o");
        let rng = &mut Rng::seeded(8);
        let mut property = after(None, &order, &rows_with(rng, |_| 7));
        let mut change = |values: &dyn Fn(i64) -> i64| {
            let next = after(Some(&property), &order, &rows_with(rng, values));
            let changed = next.ranges.id != property.ranges.id;
            property = next;
            (changed, property.ranges.starts[1].len() + 1)
        };
        assert_eq!(change(&|_| 7), (false, 1));
        assert_eq!(
            change(&|v| 7 + v % 2),
            (true, 2),
            "a second value takes half of the rows"
        );
        assert_eq!(change(&|v| 7 + v % 2), (false, 2), "new ranges could not divide either");
        assert_eq!(change(&|v| v), (true, RANGES));
    }

    #[test]
    fn a_time_column_keeps_its_newest_values_however_little_a_day_adds() {
        let order = in_turn(&["a", "b"]).on_curve(None, "o");
        let rng = &mut Rng::seeded(6);
        let mut property = after(None, &order, &rows_with(rng, |v| v));
        let first = property.ranges.id.clone();
        let days = 30;
        for day in 1..=days {
            let rows = rows_with(rng, |v| day * 5000 + v).slice(0, 500);
            property = after(Some(&property), &order, &rows);
        }
        let newest = property.newest.last_key_value().unwrap().1.points()[1].last().cloned();
        let least = Point::Number(in_total_order((days * 5000) as f64 - 25_000.0));
        assert!(newest > Some(least), "the newest value is of one of the last few days");
        assert_ne!(
            property.ranges.id, first,
            "most of the last days' rows were in one range"
        );
    }

    #[test]
    fn rows_that_stay_spread_as_they_were_keep_their_ranges() {
        let order = in_turn(&["a", "b"]).on_curve(None, "o");
        let rng = &mut Rng::seeded(7);
        // The share of the rows that one value has, in percent. The rest have one of 1000.
        for common in [23, 66, 95] {
            // The common value is near the least of them, and then in the middle.
            for value in [3, 500] {
                let mut rows = || {
                    let mut one = |_| match rng.below(100) < common {
                        true => value,
                        false => rng.below(1000) as i64,
                    };
                    batch(vec![longs(0..5000), longs((0..5000).map(&mut one).collect::<Vec<_>>())])
                };
                let mut property = after(None, &order, &rows());
                for _ in 0..3 {
                    let next = after(Some(&property), &order, &rows());
                    assert_eq!(next.ranges.id, property.ranges.id, "{value} in {common}%");
                    property = next;
                }
            }
        }
    }

    #[test]
    fn a_common_value_takes_one_range_and_the_others_divide_the_rest() {
        let numbers = |values: &[i64]| values.iter().map(|v| Point::Number(*v)).collect::<Vec<_>>();
        let even = numbers(&(0..2 * RANGES as i64).collect::<Vec<_>>());
        let every_other = numbers(&(1..RANGES as i64).map(|at| at * 2).collect::<Vec<_>>());
        assert_eq!(starts(&even), every_other);
        // 12 rows below 53, 42 rows of 53, and 10 above.
        let skewed: Vec<i64> = (0..12).chain([53; 42]).chain(100..110).collect();
        let distinct: Vec<i64> = (1..12).chain([53]).chain(100..110).collect();
        assert_eq!(starts(&numbers(&skewed)), numbers(&distinct));
        assert_eq!(starts(&numbers(&[53; 64])), []);
        assert_eq!(starts(&[]), []);
    }

    #[test]
    fn the_property_keeps_one_spread_a_day_for_its_last_five_days() {
        let order = in_turn(&["a", "b"]).on_curve(None, "o");
        let rows = rows_with(&mut Rng::seeded(4), |v| v);
        let kept = |property: &Property| {
            let of = |(day, spread): (&i64, &Spread)| (*day, spread.rows());
            property.newest.iter().map(of).collect::<Vec<_>>()
        };
        let mut property = after_on(10, None, &order, &rows);
        assert_eq!(kept(&property), [(10, 5000)]);
        // Several workers have files on one day, and those of the first are like only some of the others'.
        for (from, all) in [(0, 5000), (0, 5000), (1_000_000, 10_000), (0, 15_000)] {
            let rows = rows_with(&mut Rng::seeded(4), |v| from + v);
            property = after_on(10, Some(&property), &order, &rows);
            assert_eq!(kept(&property), [(10, all)], "{from}");
        }
        assert_eq!(kept(&property), [(10, 15_000)]);
        for day in [11, 12, 15, 16] {
            property = after_on(day, Some(&property), &order, &rows);
        }
        let five = [(10, 15_000), (11, 5000), (12, 5000), (15, 5000), (16, 5000)];
        assert_eq!(kept(&property), five);
        property = after_on(17, Some(&property), &order, &rows);
        assert_eq!(kept(&property), [&five[1..], &[(17, 5000)]].concat(), "the oldest goes");
        // The clocks of two workers are slow, one by a day and one by many.
        property = after_on(16, Some(&property), &order, &rows);
        property = after_on(1, Some(&property), &order, &rows);
        let five = [(11, 5000), (12, 5000), (15, 5000), (16, 5000), (17, 5000)];
        assert_eq!(kept(&property), five, "the other workers' days stay");
    }

    #[test]
    fn rows_are_like_others_until_more_than_a_ninth_of_any_column_is_elsewhere() {
        let order = in_turn(&["a", "b"]).on_curve(None, "o");
        // Rows whose first column is all alike, and whose second has `moved` of 5000 values past the others.
        let moved = |moved: i64| {
            let values = (0..5000).map(|v| if v < moved { v + 1_000_000 } else { v });
            spread_of(&order, &batch(vec![longs(0..5000), longs(values.collect::<Vec<_>>())]))
        };
        for (elsewhere, like) in [(0, true), (400, true), (700, false), (5000, false)] {
            assert_eq!(moved(elsewhere).is_like(&moved(0)), like, "{elsewhere}");
            assert_eq!(moved(0).is_like(&moved(elsewhere)), like, "{elsewhere}");
        }
        let all = |value| spread_of(&order, &batch(vec![longs(0..5000), longs(vec![value; 5000])]));
        assert!(all(7).is_like(&all(7)), "one value has every row");
        for (own, other) in [(all(7), all(8)), (all(7), moved(0)), (all(4999), moved(0))] {
            assert!(!own.is_like(&other) && !other.is_like(&own));
        }
    }

    #[test]
    fn workers_with_values_of_their_own_change_no_ranges_once_each_has_added_a_day() {
        let order = in_turn(&["a", "b"]).on_curve(None, "o");
        let rng = &mut Rng::seeded(5);
        let mut property = None;
        let mut ranges = Vec::new();
        for day in 0..8 {
            for worker in 0..16 {
                let rows = rows_with(rng, |v| worker * 5000 + v);
                let next = after_on(day, property.as_ref(), &order, &rows);
                ranges.push(next.ranges.id.clone());
                property = Some(next);
            }
        }
        let after_the_first_day = ranges[15..].iter().collect::<BTreeSet<_>>();
        assert_eq!(after_the_first_day.len(), 1);
    }

    #[test]
    fn the_property_stays_small_however_many_rows_it_describes() {
        let order = in_turn(&["a", "b"]).on_curve(None, "o");
        let rng = &mut Rng::seeded(9);
        let mut rows = || {
            let hosts = (0..20_000).map(|_| format!("host-{:06}.example.internal", rng.below(100_000)));
            batch(vec![
                Arc::new(StringArray::from_iter_values(hosts.collect::<Vec<_>>())),
                random(rng, 20_000, 1 << 40),
            ])
        };
        let mut property = after(None, &order, &rows());
        let one = json(&property).len();
        for _ in 0..KEPT {
            property = after(Some(&property), &order, &rows());
        }
        let column = |at: usize| -> usize {
            let sketches = property.newest.values().map(|spread| json(&spread.sketches[at]).len());
            sketches.sum()
        };
        let all = json(&property).len();
        assert!(
            all < 190 * 1024 && all < KEPT * one,
            "{all} bytes, and {one} with one spread"
        );
        assert!(
            column(0) < 150 * 1024 && column(1) < 40 * 1024,
            "{} and {}",
            column(0),
            column(1)
        );
    }

    #[test]
    fn the_files_of_a_merge_have_shares_of_its_spread_that_add_up_to_it() {
        let order = in_turn(&["a", "b"]).on_curve(None, "o");
        let half_null = (0..5000).map(|v| (v % 2 == 0).then_some(v)).collect::<Int64Array>();
        let rows = batch(vec![longs(0..5000), Arc::new(half_null)]);
        let whole = Spread::sum(&order, [Some(spread_of(&order, &rows))]).unwrap();
        let files = [1, 3, 996, 4000].map(|count| {
            let mut spreading = Spreading::new(&order, Some(whole.clone())).unwrap();
            spreading.add(&[rows.slice(0, count)]).unwrap();
            let entry = spreading.footer(count as u64, true);
            let footer: Footer = serde_json::from_str(&entry.value.unwrap()).unwrap();
            assert_eq!(footer.spread.rows(), count as u64);
            Some(footer.spread)
        });
        let sum = Spread::sum(&order, files.clone()).unwrap();
        for column in [0, 1] {
            assert!((share_below(&sum, column, 2500) - 0.5).abs() < 0.05);
        }
        let values = sum.sketches[1].0.total_weight();
        assert!((2498..=2500).contains(&values), "a null is no value: {values}");
        let one_unknown = files.into_iter().chain([None]);
        assert!(Spread::sum(&order, one_unknown).is_none());
    }

    #[test]
    fn ranges_made_for_files_together_divide_all_their_rows() {
        let order = in_turn(&["a", "b"]).on_curve(None, "o");
        let rng = &mut Rng::seeded(5);
        let files = [rows_with(rng, |v| v), rows_with(rng, |v| v + 1_000_000)];
        let mut spread = Spread::new(&order).unwrap();
        assert!(spread.ranges().is_none());
        files.iter().for_each(|rows| spread.merge(&spread_of(&order, rows)));
        let ranges = spread.ranges().unwrap();
        for rows in &files {
            let points = points_of(rows.column(1));
            let held: BTreeSet<usize> = points.iter().map(|point| range_of(&ranges.starts[1], point)).collect();
            assert!(
                (15..=17).contains(&held.len()),
                "each file fills half the ranges: {held:?}"
            );
        }
    }
}

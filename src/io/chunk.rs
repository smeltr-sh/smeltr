//! A poll's records as one `RecordChunk` of columns: the record's fields, when a source reads them typed, and the
//! `__source` fields it read beside each record, the payload among them (`plan::fields::SOURCE_BYTES`). A record is a
//! row of a `RecordChunk`, so every fact a source read about it is a column that a pipeline reads as it reads any other
//! (`docs/architecture/columnar-data-model.md`).
//!
//! ```text
//! RecordChunk
//! ├─ columns        the record's fields, in declaration order (a typed source's)
//! └─ source         each __source field it read, by name: __source.bytes, topic, offset, headers, ...
//!                   a field whose value does not change across the chunk is a constant, held once
//! ```

use std::fmt;
use std::sync::Arc;

use crate::core::FoldHashMap;
use crate::core::buffer::BufferPool;
use crate::core::column::{Column, DataType, Scalar, StrBuilder, VarType};
use crate::plan::fields::SOURCE_BYTES;

use super::avro;

/// One record read from a source: a row of the chunk its poll's records share.
#[derive(Clone, Debug)]
pub struct SourceRecord {
    pub chunk: Arc<RecordChunk>,
    pub row: u32,
}

impl SourceRecord {
    /// A record of `raw`, read from `topic`'s `partition` at `offset`, as a Kafka source reads one.
    pub fn of_topic(raw: impl AsRef<[u8]>, topic: &str, partition: i32, offset: i64) -> SourceRecord {
        let at = [
            ("__source.topic", Meta::Str(topic.as_bytes())),
            ("__source.partition", Meta::I64(i64::from(partition))),
            ("__source.offset", Meta::I64(offset)),
        ];
        SourceRecord::with_fields(raw.as_ref(), &at)
    }

    /// This record, read with `headers` as a Kafka source keeps them.
    pub fn with_headers(&self, headers: &[(&str, &[u8])]) -> SourceRecord {
        let mut held = Vec::new();
        let repaired = text_object(&mut held, headers.iter().copied());
        let chunk = self.chunk.take_rows(&[self.row]);
        chunk
            .with_constant("__source.headers", Meta::Variant(&held, repaired))
            .into_records()
            .remove(0)
    }

    /// A record of `raw` with each `__source` field of `fields` read as its value.
    pub(crate) fn with_fields(raw: &[u8], fields: &[(&'static str, Meta<'_>)]) -> SourceRecord {
        let types: Vec<(&'static str, DataType)> =
            fields.iter().map(|(name, value)| (*name, value.data_type())).collect();
        let mut b = RecordChunkBuilder::new(&types, raw.len());
        b.push(&[raw], &fields.iter().map(|(_, v)| *v).collect::<Vec<_>>());
        b.finish().remove(0)
    }

    /// The bytes this record read, if its source reads bytes.
    pub fn bytes(&self) -> Option<&[u8]> {
        self.chunk.read().map(|v| v.get(self.row as usize))
    }

    /// The bytes this record's values hold, its `__source` fields' among them. Batch and queue limits count these.
    pub fn size(&self) -> usize {
        self.chunk.row_size(self.row as usize)
    }

    /// The bytes it read: its payload when its source reads bytes, otherwise its record's values.
    pub(crate) fn read_size(&self) -> usize {
        self.bytes().map_or_else(|| self.size(), <[u8]>::len)
    }

    /// Whether its source read a value of its `__source` field `name`.
    pub(crate) fn has(&self, name: &str) -> bool {
        self.chunk
            .source_column(name)
            .is_some_and(|f| f.column.is_valid(self.row as usize))
    }

    /// Its `__source` field `name` as text, when its source read one.
    pub fn text(&self, name: &str) -> Option<std::borrow::Cow<'_, str>> {
        (self.chunk.source_column(name)?.column.bytes_at(self.row as usize)).map(String::from_utf8_lossy)
    }

    /// Its `__source` field `name` as a variant, when its source read one.
    pub fn variant(&self, name: &str) -> Option<crate::core::variant::Encoded<'_>> {
        let column = &self.chunk.source_column(name)?.column;
        match column.constant_value() {
            Some(Scalar::Variant(v)) => Some(v.get()),
            Some(_) => None,
            None if column.is_valid(self.row as usize) => Some(column.variant().ok()?.get(self.row as usize)),
            None => None,
        }
    }

    /// Its `__source` field `name` as an integer, when its source read one.
    pub fn int(&self, name: &str) -> Option<i64> {
        self.chunk.source_column(name)?.column.int_at(self.row as usize)
    }
}

/// Copy `records` into a chunk of their own when they are less than half of the chunk they share: a record kept past its
/// batch would otherwise keep its whole poll in memory. Records that shared a chunk share the new one.
pub(crate) fn own_rows<'a>(records: impl Iterator<Item = &'a mut SourceRecord>) {
    let mut chunks: FoldHashMap<*const RecordChunk, Vec<&mut SourceRecord>> = FoldHashMap::default();
    for record in records {
        chunks.entry(Arc::as_ptr(&record.chunk)).or_default().push(record);
    }
    for records in chunks.into_values() {
        let chunk = records[0].chunk.clone();
        let mut rows: Vec<u32> = records.iter().map(|r| r.row).collect();
        rows.sort_unstable();
        rows.dedup();
        let held: usize = rows.iter().map(|&row| chunk.row_size(row as usize)).sum();
        if held >= chunk.held() / 2 {
            continue;
        }
        let own = Arc::new(chunk.take_rows(&rows));
        for record in records {
            record.row = rows.partition_point(|&row| row < record.row) as u32;
            record.chunk = own.clone();
        }
    }
}

/// `__source` field `name` of each of `records`, in order, as one column of `data_type`. A record whose chunk has no
/// such field is null in it.
pub(crate) fn gather_source<'a>(
    pool: &mut BufferPool,
    records: impl Iterator<Item = &'a SourceRecord>,
    name: &'static str,
    data_type: &DataType,
) -> SourceColumn {
    let records: Vec<&SourceRecord> = records.collect();
    // Records of one batch, as one poll hands them over, take the batch's column in one gather rather than row by row.
    if let [first, ..] = records[..]
        && records.iter().all(|r| Arc::ptr_eq(&r.chunk, &first.chunk))
        && let Some(from) = first
            .chunk
            .source_column(name)
            .filter(|f| f.column.data_type() == *data_type)
    {
        let rows: Vec<u32> = records.iter().map(|r| r.row).collect();
        return from.gather(pool, &rows);
    }
    let mut field = FieldBuilder::new(name, data_type.clone(), 0);
    for (at, r) in records.into_iter().enumerate() {
        let Some(from) = r.chunk.source_column(name) else {
            field.push(pool, Meta::Null);
            continue;
        };
        let value = from.meta_at(r.row as usize);
        field.push(pool, value);
        // Lossy text reads back as valid UTF-8, so its row is noted here, where the source noted it.
        if matches!(value, Meta::Str(_)) && from.repaired.binary_search(&r.row).is_ok() {
            field.repaired.push(at as u32);
        }
    }
    field.finish(pool)
}

/// One value of a `__source` field, as a source reads it beside a record.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Meta<'a> {
    Null,
    /// Text as the source read it. Bytes that are not UTF-8 are kept as their lossy text, and its row is noted.
    Str(&'a [u8]),
    /// Bytes as the source read them.
    Bytes(&'a [u8]),
    I64(i64),
    /// Microseconds since the epoch.
    Time(i64),
    /// One variant value, in its encoded form, and whether text in it was not UTF-8 and is held as its lossy text.
    Variant(&'a [u8], bool),
}

impl Meta<'_> {
    /// `value` as a source reads it; `lossy` says its text is held as its lossy text.
    fn of(value: Option<&Scalar>, lossy: bool) -> Meta<'_> {
        match value {
            None => Meta::Null,
            Some(Scalar::Str(s)) => Meta::Str(s.as_bytes()),
            Some(Scalar::Bytes(b)) => Meta::Bytes(b),
            Some(Scalar::I64(n)) => Meta::I64(*n),
            Some(Scalar::DateTime(n)) => Meta::Time(*n),
            Some(Scalar::Variant(v)) => Meta::Variant(v.get().bytes(), lossy),
            Some(other) => unreachable!("{other:?} is no value of a `__source` field"),
        }
    }

    /// The type of a field that holds this value.
    fn data_type(self) -> DataType {
        match self {
            Meta::I64(_) => DataType::I64,
            Meta::Time(_) => DataType::DateTime,
            Meta::Variant(..) => DataType::Variant,
            Meta::Bytes(_) => DataType::Bytes,
            Meta::Str(_) | Meta::Null => DataType::Str,
        }
    }

    /// The value as a constant column holds it, and whether its text is held as its lossy text.
    fn scalar(self) -> (Option<Scalar>, bool) {
        match self {
            Meta::Null => (None, false),
            Meta::Str(s) => {
                let text = String::from_utf8_lossy(s);
                let repaired = matches!(text, std::borrow::Cow::Owned(_));
                (Some(Scalar::Str(text.into_owned())), repaired)
            }
            Meta::Bytes(b) => (Some(Scalar::Bytes(b.to_vec())), false),
            Meta::I64(n) => (Some(Scalar::I64(n)), false),
            Meta::Time(n) => (Some(Scalar::DateTime(n)), false),
            Meta::Variant(b, repaired) => (
                Some(Scalar::Variant(crate::core::variant::EncodedBuf::check(b.to_vec()))),
                repaired,
            ),
        }
    }
}

/// `pairs` as one variant object of text, onto `out`: each key to its value as text, a key that repeats holding its
/// last value. Returns whether a value was not UTF-8 and is written as its lossy text.
pub(crate) fn text_object<'a>(out: &mut Vec<u8>, pairs: impl Iterator<Item = (&'a str, &'a [u8])>) -> bool {
    use crate::core::variant;
    let open = variant::begin_object(out);
    let (mut count, mut repaired) = (0, false);
    for (key, value) in pairs {
        let text = String::from_utf8_lossy(value);
        repaired |= matches!(text, std::borrow::Cow::Owned(_));
        variant::put_key(out, key);
        variant::put_str(out, &text);
        count += 1;
    }
    let count = match count {
        0 | 1 => count,
        _ => variant::dedupe(out, open),
    };
    variant::end(out, open, count);
    repaired
}

/// A `__source` field of a chunk: its column, and the rows whose text was not UTF-8 and is held as its lossy text.
pub(crate) struct SourceColumn {
    pub(crate) name: &'static str,
    pub(crate) column: Column,
    pub(crate) repaired: Vec<u32>,
}

impl SourceColumn {
    /// Field `name` of `data_type`, a row for each of `values`, in order. Rows that share one value hold it once.
    pub(crate) fn of<'a>(
        name: &'static str,
        data_type: DataType,
        values: impl Iterator<Item = Meta<'a>>,
    ) -> SourceColumn {
        let home = HOME.with(Arc::clone);
        let mut home = home.lock();
        let mut field = FieldBuilder::new(name, data_type, 0);
        values.for_each(|value| field.push(&mut home, value));
        field.finish(&mut home)
    }

    /// Returns the rows `rows` of this column, in that order, noting each row held as lossy text at its new row.
    fn gather(&self, pool: &mut BufferPool, rows: &[u32]) -> SourceColumn {
        SourceColumn {
            name: self.name,
            column: self.column.gather(pool, rows),
            repaired: (rows.iter().enumerate())
                .filter(|(_, row)| self.repaired.binary_search(row).is_ok())
                .map(|(to, _)| to as u32)
                .collect(),
        }
    }

    /// Row `row` as a source reads it.
    fn meta_at(&self, row: usize) -> Meta<'_> {
        let repaired = self.repaired.binary_search(&(row as u32)).is_ok();
        match (self.column.constant_value(), self.column.data_type()) {
            (Some(value), _) => Meta::of(Some(value), repaired),
            (None, DataType::I64) => self.column.int_at(row).map_or(Meta::Null, Meta::I64),
            (None, DataType::DateTime) => self.column.int_at(row).map_or(Meta::Null, Meta::Time),
            (None, DataType::Variant) => (self.column.bytes_at(row)).map_or(Meta::Null, |b| Meta::Variant(b, repaired)),
            (None, DataType::Bytes) => self.column.bytes_at(row).map_or(Meta::Null, Meta::Bytes),
            (None, _) => self.column.bytes_at(row).map_or(Meta::Null, Meta::Str),
        }
    }
}

/// One `__source` field of the chunk a builder builds. While every row holds one value the field holds that value
/// alone, so a field that does not change across a poll costs one value, not one a row.
struct FieldBuilder {
    name: &'static str,
    data_type: DataType,
    rows: usize,
    /// The number of rows the field reserves room for once its rows hold more than one value.
    room: usize,
    /// The value of every row so far, while they share one, and whether its text is held as its lossy text.
    same: Option<(Option<Scalar>, bool)>,
    each: Option<Each>,
    repaired: Vec<u32>,
}

/// A field's rows, once they hold more than one value.
enum Each {
    Var(StrBuilder),
    Fixed(Vec<Option<i64>>),
}

impl FieldBuilder {
    fn new(name: &'static str, data_type: DataType, room: usize) -> FieldBuilder {
        FieldBuilder {
            name,
            data_type,
            rows: 0,
            room,
            same: None,
            each: None,
            repaired: Vec::new(),
        }
    }

    fn push(&mut self, pool: &mut BufferPool, value: Meta<'_>) {
        let row = self.rows;
        self.rows += 1;
        if self.each.is_none() {
            match &self.same {
                None => return self.same = Some(value.scalar()),
                Some((same, repaired)) if Meta::of(same.as_ref(), *repaired) == value => return,
                Some(_) => self.spill(pool, row),
            }
        }
        self.put(pool, row, value);
    }

    /// Gives row `row` the value `value`, once the rows hold more than one value.
    fn put(&mut self, pool: &mut BufferPool, row: usize, value: Meta<'_>) {
        match (self.each.as_mut().expect("spilled"), value) {
            (Each::Var(b), Meta::Null) => b.push_null_grow(pool),
            (Each::Var(b), Meta::Str(s)) => match std::str::from_utf8(s) {
                Ok(text) => b.push_text_grow(pool, text),
                Err(_) => {
                    b.push_text_grow(pool, &String::from_utf8_lossy(s));
                    self.repaired.push(row as u32);
                }
            },
            (Each::Var(b), Meta::Bytes(v)) => b.push_grow(pool, v),
            (Each::Var(b), Meta::Variant(v, repaired)) => {
                b.push_grow(pool, v);
                if repaired {
                    self.repaired.push(row as u32);
                }
            }
            (Each::Fixed(values), Meta::I64(n) | Meta::Time(n)) => values.push(Some(n)),
            (Each::Fixed(values), Meta::Null) => values.push(None),
            (_, value) => unreachable!("{value:?} is no value of `{}`, a {:?}", self.name, self.data_type),
        }
    }

    /// The rows before `row` each hold the value they shared, now that row `row` holds another.
    fn spill(&mut self, pool: &mut BufferPool, row: usize) {
        let (same, repaired) = self.same.take().expect("a value to spill");
        self.each = Some(match self.data_type.var_type() {
            Some(var) => Each::Var(StrBuilder::growing_with(pool, var, row.max(self.room), 0)),
            None => Each::Fixed(Vec::with_capacity(row.max(self.room))),
        });
        for at in 0..row {
            self.put(pool, at, Meta::of(same.as_ref(), false));
        }
        if repaired {
            self.repaired.extend(0..row as u32);
        }
    }

    /// What its allocations hold.
    fn charged(&self) -> usize {
        match &self.each {
            None => std::mem::size_of::<Scalar>(),
            Some(Each::Var(b)) => b.charged(),
            Some(Each::Fixed(values)) => values.capacity() * std::mem::size_of::<Option<i64>>(),
        }
    }

    fn finish(mut self, pool: &mut BufferPool) -> SourceColumn {
        let rows = self.rows;
        let column = match (self.each, self.same) {
            (None, Some((Some(value), repaired))) => {
                if repaired {
                    self.repaired.extend(0..rows as u32);
                }
                Column::constant(value, rows)
            }
            (None, _) => Column::empty(self.data_type, rows),
            (Some(Each::Var(b)), _) => b.finish_growing(),
            (Some(Each::Fixed(values)), _) => {
                let mut column = Column::alloc(pool, &self.data_type, rows);
                let out = match self.data_type {
                    DataType::DateTime => column.datetime_mut(),
                    _ => column.i64_mut(),
                };
                let out = out.expect("an 8-byte column");
                for (row, value) in values.into_iter().enumerate() {
                    out.values[row] = value.unwrap_or(0);
                    out.validity.set_valid(row, value.is_some());
                }
                column
            }
        };
        SourceColumn {
            name: self.name,
            column,
            repaired: self.repaired,
        }
    }
}

/// A thread's buffers for the chunks it builds. Each chunk gives its buffers back when its last record lets go, on
/// whatever thread that is, so a later chunk built there reuses them rather than mapping fresh pages.
type Home = crate::sync::Mutex<BufferPool>;

thread_local! {
    static HOME: Arc<Home> = Arc::new(crate::sync::Mutex::new(BufferPool::new()));
    /// The rows and payload bytes of the last batch this thread built. The next batch reserves room for them, so it
    /// does not grow by copying.
    static LAST: std::cell::Cell<(usize, usize)> = const { std::cell::Cell::new((0, 0)) };
}

/// Builds one chunk of a byte source's records: each record's payload, copied once from wherever the source read
/// it, and the `__source` fields the source reads beside it, the same fields in the same order for every record.
pub struct RecordChunkBuilder {
    home: Arc<Home>,
    raw: StrBuilder,
    fields: Vec<FieldBuilder>,
}

impl RecordChunkBuilder {
    /// A builder whose records carry `fields` beside their payload, with room for `bytes` of payload, the payload
    /// bytes the caller expects to push.
    pub fn new(fields: &[(&'static str, DataType)], bytes: usize) -> RecordChunkBuilder {
        let home = HOME.with(Arc::clone);
        let (rows, last) = LAST.get();
        let raw = StrBuilder::growing_with(&mut home.lock(), VarType::Bytes, rows, bytes.max(last));
        RecordChunkBuilder {
            home,
            raw,
            fields: fields
                .iter()
                .map(|(name, ty)| FieldBuilder::new(name, ty.clone(), rows))
                .collect(),
        }
    }

    /// Pushes a record whose payload is `parts` written one after another, so a caller that frames a record need not
    /// join them in a copy of its own, with a value for each of the builder's fields, in their order.
    pub fn push(&mut self, parts: &[&[u8]], meta: &[Meta<'_>]) {
        debug_assert_eq!(meta.len(), self.fields.len(), "a value for each field");
        let mut home = self.home.lock();
        let len: usize = parts.iter().map(|p| p.len()).sum();
        if self.raw.fits(len) {
            self.raw.push_parts(parts);
        } else {
            self.raw.push_parts_grow(&mut home, parts);
        }
        for (field, value) in self.fields.iter_mut().zip(meta) {
            field.push(&mut home, *value);
        }
    }

    pub fn len(&self) -> usize {
        self.raw.rows()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// What its allocations hold, as a memory account charges them.
    pub(crate) fn held(&self) -> usize {
        self.raw.charged() + self.fields.iter().map(FieldBuilder::charged).sum::<usize>()
    }

    /// The bytes of the payloads pushed.
    pub(crate) fn payload_bytes(&self) -> usize {
        self.raw.bytes()
    }

    /// Takes back the payload last pushed, which leaves the builder as if it had never been pushed. Only for a builder
    /// of no fields, whose payload is all a record holds.
    pub(crate) fn pop(&mut self) -> Option<Vec<u8>> {
        debug_assert!(self.fields.is_empty(), "a record of fields is not taken back");
        if self.is_empty() {
            return None;
        }
        let raw = self.raw.last().to_vec();
        self.raw.pop_last();
        Some(raw)
    }

    /// The records pushed, in order, sharing one chunk.
    pub fn finish(self) -> Vec<SourceRecord> {
        self.into_chunk().into_records()
    }

    /// The records pushed, in order, as one chunk.
    pub(crate) fn into_chunk(self) -> RecordChunk {
        LAST.set((self.len(), self.payload_bytes()));
        let mut home = self.home.lock();
        // A thread keeps at most as many idle bytes as this chunk holds, so the buffers its chunks give back beyond
        // that are freed.
        home.cap_idle(self.held());
        let raw = SourceColumn {
            name: SOURCE_BYTES,
            column: self.raw.finish_growing(),
            repaired: Vec::new(),
        };
        let fields: Vec<SourceColumn> = self.fields.into_iter().map(|f| f.finish(&mut home)).collect();
        // Frees what the chunks before outgrew.
        home.trim();
        drop(home);
        let empty = RecordChunk::new(Vec::new(), Vec::new());
        let mut chunk = std::iter::once(raw).chain(fields).fold(empty, RecordChunk::with_source);
        chunk.home = Some(self.home);
        chunk
    }
}

/// A chunk's rows, which its source's reader hands out a record at a time, in the order they arrived.
pub(crate) struct ChunkRows {
    chunk: Arc<RecordChunk>,
    at: usize,
}

impl ChunkRows {
    pub(crate) fn new(chunk: Arc<RecordChunk>) -> ChunkRows {
        ChunkRows { chunk, at: 0 }
    }

    /// The chunk, including the rows already taken.
    pub(crate) fn chunk(&self) -> &Arc<RecordChunk> {
        &self.chunk
    }

    pub(crate) fn is_done(&self) -> bool {
        self.left() == 0
    }

    /// How many rows are not yet taken.
    pub(crate) fn left(&self) -> usize {
        self.chunk.len() - self.at
    }

    /// Whether `record` is a row of the same chunk.
    pub(crate) fn are_of(&self, record: &SourceRecord) -> bool {
        Arc::ptr_eq(&self.chunk, &record.chunk)
    }

    /// What the next row holds.
    pub(crate) fn next_size(&self) -> usize {
        self.chunk.row_size(self.at)
    }

    /// What the rows not yet taken hold.
    pub(crate) fn untaken(&self) -> usize {
        (self.at..self.chunk.len()).map(|row| self.chunk.row_size(row)).sum()
    }

    /// The rows not yet taken, which stay.
    pub(crate) fn rest(&self) -> impl Iterator<Item = SourceRecord> + '_ {
        (self.at..self.chunk.len()).map(|row| SourceRecord {
            chunk: self.chunk.clone(),
            row: row as u32,
        })
    }

    /// Takes the next row.
    pub(crate) fn take(&mut self) -> SourceRecord {
        let row = self.at as u32;
        self.at += 1;
        SourceRecord {
            chunk: self.chunk.clone(),
            row,
        }
    }
}

/// One poll's rows. Lives as long as any record that points into it.
pub struct RecordChunk {
    /// A typed source's record fields, in declaration order.
    columns: Vec<Column>,
    /// The `__source` fields its source read, each by name.
    source: Vec<SourceColumn>,
    /// Each value that is not its field's type, null in its column: its row, its field's index, and the value as the
    /// source spelled it, in ascending row order.
    failed: Vec<(u32, usize, String)>,
    /// Where its buffers go back to: the thread's that built it, if one did.
    home: Option<Arc<Home>>,
    /// What each row's values hold, counted once when the chunk is made, which every limit asks for, of each record.
    sizes: Vec<u32>,
    /// The writer's schema each row's value is framed with, when the chunk carries its own: an Avro container file's,
    /// which no registry holds. It lives as long as a batch holds a row of the chunk.
    avro: Option<(avro::SchemaId, Arc<avro::Parsed>)>,
}

impl RecordChunk {
    /// A chunk of a typed source's `columns`, each as long as the others, in the order the source declares its fields.
    pub(crate) fn new(columns: Vec<Column>, mut failed: Vec<(u32, usize, String)>) -> RecordChunk {
        let rows = columns.first().map_or(0, Column::len);
        assert!(
            columns.iter().all(|c| c.len() == rows),
            "every column of a chunk has the chunk's rows"
        );
        failed.sort_by_key(|(row, field, _)| (*row, *field));
        let mut sizes = vec![0; rows];
        for column in &columns {
            column.add_row_sizes(&mut sizes);
        }
        RecordChunk {
            sizes,
            columns,
            source: Vec::new(),
            failed,
            home: None,
            avro: None,
        }
    }

    /// This chunk with `field` among its `__source` fields. The first field of a chunk of no record fields sets how
    /// many rows it has.
    pub(crate) fn with_source(mut self, field: SourceColumn) -> RecordChunk {
        if self.columns.is_empty() && self.source.is_empty() {
            self.sizes = vec![0; field.column.len()];
        }
        assert_eq!(
            field.column.len(),
            self.len(),
            "every column of a chunk has the chunk's rows"
        );
        field.column.add_row_sizes(&mut self.sizes);
        self.source.retain(|f| f.name != field.name);
        self.source.push(field);
        self
    }

    /// This chunk with every row's `__source` field `name` the one `value`.
    pub(crate) fn with_constant(self, name: &'static str, value: Meta<'_>) -> RecordChunk {
        let values = std::iter::repeat_n(value, self.len());
        self.with_source(SourceColumn::of(name, value.data_type(), values))
    }

    /// Its rows, in order, as records sharing it.
    pub(crate) fn into_records(self) -> Vec<SourceRecord> {
        let chunk = Arc::new(self);
        (0..chunk.len() as u32)
            .map(|row| SourceRecord {
                chunk: chunk.clone(),
                row,
            })
            .collect()
    }

    /// This chunk, each row's value framed with `id`, the id of `schema`.
    pub(crate) fn written_with(mut self, id: avro::SchemaId, schema: Arc<avro::Parsed>) -> RecordChunk {
        self.avro = Some((id, schema));
        self
    }

    /// The writer's schema this chunk carries for its rows, and the id they are framed with.
    pub(crate) fn avro_schema(&self) -> Option<&(avro::SchemaId, Arc<avro::Parsed>)> {
        self.avro.as_ref()
    }

    /// The rows the chunk holds.
    pub(crate) fn len(&self) -> usize {
        self.sizes.len()
    }

    /// A one-row chunk of `raw`, as a byte source's poll of one record makes.
    pub fn of_bytes(raw: impl AsRef<[u8]>) -> Arc<RecordChunk> {
        let mut b = RecordChunkBuilder::new(&[], raw.as_ref().len());
        b.push(&[raw.as_ref()], &[]);
        Arc::new(b.into_chunk())
    }

    /// Every row's payload, when its source reads bytes.
    pub(crate) fn read(&self) -> Option<crate::core::column::VarLen<'_>> {
        self.source_column(SOURCE_BYTES)?.column.varlen().ok()
    }

    /// Its `__source` field `name`, when its source read it.
    pub(crate) fn source_column(&self, name: &str) -> Option<&SourceColumn> {
        self.source.iter().find(|f| f.name == name)
    }

    /// What its allocations hold, as a memory account charges them.
    pub(crate) fn held(&self) -> usize {
        let columns = self.columns.iter().chain(self.source.iter().map(|f| &f.column));
        columns.map(Column::charged).sum::<usize>() + self.sizes.capacity() * 4
    }

    /// A chunk of only `rows` of this one, in that order, each failed value and lossy text moved with its row.
    fn take_rows(&self, rows: &[u32]) -> RecordChunk {
        let mut pool = BufferPool::new();
        let columns = self.columns.iter().map(|c| c.gather(&mut pool, rows)).collect();
        let failed = rows
            .iter()
            .enumerate()
            .flat_map(|(to, &row)| {
                let from = self.failed.partition_point(|(r, _, _)| *r < row);
                self.failed[from..]
                    .iter()
                    .take_while(move |(r, _, _)| *r == row)
                    .map(move |(_, field, value)| (to as u32, *field, value.clone()))
            })
            .collect();
        let mut chunk = RecordChunk::new(columns, failed);
        for f in &self.source {
            chunk = chunk.with_source(f.gather(&mut pool, rows));
        }
        chunk.avro = self.avro.clone();
        chunk
    }

    /// Its record's field `field`. For a byte source, which declares its record as one `bytes` field, this is the
    /// payload.
    pub fn column(&self, field: usize) -> &Column {
        match self.columns.get(field) {
            Some(column) => column,
            None if field == 0 && self.columns.is_empty() => {
                &self.source_column(SOURCE_BYTES).expect("a payload").column
            }
            None => panic!("a chunk of {} record fields has no field {field}", self.columns.len()),
        }
    }

    /// Each value that is not its field's type: its row, its field's index, and the value as the source spelled it.
    pub fn failed(&self) -> &[(u32, usize, String)] {
        &self.failed
    }

    /// What one row's values hold, as `Column::add_row_sizes` counts them. A chunk of no columns holds nothing.
    pub(crate) fn row_size(&self, row: usize) -> usize {
        self.sizes.get(row).map_or(0, |&size| size as usize)
    }
}

impl fmt::Debug for RecordChunk {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.debug_struct("RecordChunk")
            .field("columns", &self.columns.len())
            .field("source", &self.source.iter().map(|f| f.name).collect::<Vec<_>>())
            .field("failed", &self.failed)
            .finish()
    }
}

impl Drop for RecordChunk {
    /// The last record to let go of a chunk may be on any thread: its columns go back to the thread that built it, or
    /// to a pool of their own.
    fn drop(&mut self) {
        let columns = self.columns.drain(..).chain(self.source.drain(..).map(|f| f.column));
        match &self.home {
            Some(home) => {
                let mut home = home.lock();
                columns.for_each(|column| column.reclaim(&mut home));
                // A thread that goes quiet builds no next chunk, so it would otherwise keep these until it builds
                // again.
                home.shed();
            }
            None => {
                let mut pool = BufferPool::new();
                columns.for_each(|column| column.reclaim(&mut pool));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TOPIC: &str = "__source.topic";
    const OFFSET: &str = "__source.offset";
    const FIELDS: &[(&str, DataType)] = &[(TOPIC, DataType::Str), (OFFSET, DataType::I64)];

    /// One chunk of `rows`, each a payload, a topic and an offset.
    fn poll(rows: &[(&[u8], &[u8], i64)]) -> Vec<SourceRecord> {
        let mut b = RecordChunkBuilder::new(FIELDS, 0);
        for (raw, topic, offset) in rows {
            b.push(&[raw], &[Meta::Str(topic), Meta::I64(*offset)]);
        }
        b.finish()
    }

    /// A poll's records share one chunk, each reading back exactly the bytes it was given, invalid UTF-8 included.
    #[test]
    fn a_polls_records_share_one_chunk_and_keep_their_bytes() {
        let records = poll(&[(b"a", b"t", 0), (b"\xff\xfe", b"t", 1), (b"", b"t", 2)]);
        assert!(records.iter().all(|r| Arc::ptr_eq(&r.chunk, &records[0].chunk)));
        let read: Vec<&[u8]> = records.iter().map(|r| r.bytes().unwrap()).collect();
        assert_eq!(read, [&b"a"[..], b"\xff\xfe", b""]);
        assert_eq!(
            records.iter().map(SourceRecord::read_size).collect::<Vec<_>>(),
            [1, 2, 0]
        );
        assert_eq!(
            records.iter().map(|r| r.int(OFFSET)).collect::<Vec<_>>(),
            [Some(0), Some(1), Some(2)]
        );
    }

    /// A field every row of a poll shares is one value however many rows there are; one that changes holds a value
    /// a row, and every row reads back what was pushed for it.
    #[test]
    fn a_field_every_row_shares_is_held_once() {
        let rows: Vec<(&[u8], &[u8], i64)> = (0..1000).map(|i| (&b"x"[..], &b"orders"[..], i)).collect();
        let records = poll(&rows);
        let chunk = &records[0].chunk;
        let topic = chunk.source_column(TOPIC).unwrap();
        assert_eq!(topic.column.constant_value(), Some(&Scalar::Str("orders".into())));
        assert!(
            topic.column.charged() < 100,
            "one value, not 1,000: {}",
            topic.column.charged()
        );
        assert!(chunk.source_column(OFFSET).unwrap().column.constant_value().is_none());
        assert_eq!(records[999].text(TOPIC).as_deref(), Some("orders"));
        assert_eq!(records[999].int(OFFSET), Some(999));

        let records = poll(&[(b"a", b"t", 7), (b"b", b"t", 7), (b"c", b"u", 7)]);
        let topics: Vec<_> = records.iter().map(|r| r.text(TOPIC).unwrap().into_owned()).collect();
        assert_eq!(
            topics,
            ["t", "t", "u"],
            "the rows before the first change keep the value they shared"
        );
        assert_eq!(records[2].int(OFFSET), Some(7));
    }

    /// Text that is not UTF-8 is held as its lossy text and its row noted, whether every row shares it or not.
    #[test]
    fn text_not_utf8_is_held_lossy_and_its_rows_noted() {
        let shared = poll(&[(b"a", b"\xff", 0), (b"b", b"\xff", 1)]);
        let topic = shared[0].chunk.source_column(TOPIC).unwrap();
        assert_eq!(topic.repaired, [0, 1]);
        assert_eq!(shared[1].text(TOPIC).as_deref(), Some("\u{fffd}"));

        let spilled = poll(&[(b"a", b"\xff", 0), (b"b", b"ok", 1), (b"c", b"\xfe", 2)]);
        assert_eq!(spilled[0].chunk.source_column(TOPIC).unwrap().repaired, [0, 2]);
        assert_eq!(spilled[1].text(TOPIC).as_deref(), Some("ok"));
    }

    /// A field no row has a value of is a column of nulls, and a record reads none of it.
    #[test]
    fn a_field_no_row_has_is_null() {
        let mut b = RecordChunkBuilder::new(FIELDS, 0);
        b.push(&[b"a"], &[Meta::Null, Meta::Null]);
        let records = b.finish();
        assert_eq!((records[0].text(TOPIC), records[0].int(OFFSET)), (None, None));
        assert!(!records[0].has(TOPIC));
        assert!(
            !records[0].has("__source.headers"),
            "nor of a field its source does not read"
        );
    }

    /// Gathering a field across chunks keeps each record's value, nulls a chunk without the field, moves each repaired
    /// row to its place among the records, and keeps one value where every chunk holds that one.
    #[test]
    fn a_field_gathers_across_chunks_by_name() {
        let first = poll(&[(b"a", b"t", 0), (b"b", b"\xff", 1)]);
        let second = poll(&[(b"c", b"u", 2)]);
        let bare = RecordChunkBuilder::new(&[], 0);
        let mut bare = bare;
        bare.push(&[b"d"], &[]);
        let bare = bare.finish();
        let records = [second[0].clone(), first[1].clone(), bare[0].clone(), first[0].clone()];
        let mut pool = BufferPool::new();

        let SourceColumn { column, repaired, .. } = gather_source(&mut pool, records.iter(), TOPIC, &DataType::Str);
        let text = column.varlen().unwrap();
        assert_eq!(
            (text.get(0), text.get(1), text.get(3)),
            (&b"u"[..], "\u{fffd}".as_bytes(), &b"t"[..])
        );
        assert!(!column.is_valid(2), "a chunk without the field is null in it");
        assert_eq!(repaired, [1]);
        column.reclaim(&mut pool);

        let offsets = gather_source(&mut pool, records.iter(), OFFSET, &DataType::I64).column;
        assert_eq!(
            (0..4).map(|row| offsets.int_at(row)).collect::<Vec<_>>(),
            [Some(2), Some(1), None, Some(0)]
        );
        offsets.reclaim(&mut pool);

        let same = [poll(&[(b"a", b"t", 0)]), poll(&[(b"b", b"t", 0)])].concat();
        let column = gather_source(&mut pool, same.iter(), TOPIC, &DataType::Str).column;
        assert_eq!(
            column.constant_value(),
            Some(&Scalar::Str("t".into())),
            "one value across chunks"
        );
        assert_eq!(column.len(), 2);
        column.reclaim(&mut pool);
    }

    /// Records of one batch take the batch's column in one gather: each keeps its value and its repaired mark, in
    /// order, and a value every row shares stays stored once.
    #[test]
    fn records_of_one_chunk_gather_its_column_at_once() {
        let polled = poll(&[(b"a", b"t", 0), (b"b", b"\xff", 1), (b"c", b"u", 2)]);
        let records = [polled[1].clone(), polled[2].clone(), polled[0].clone()];
        let mut pool = BufferPool::new();
        let SourceColumn { column, repaired, .. } = gather_source(&mut pool, records.iter(), TOPIC, &DataType::Str);
        let text = column.varlen().unwrap();
        assert_eq!(
            (text.get(0), text.get(1), text.get(2)),
            ("\u{fffd}".as_bytes(), &b"u"[..], &b"t"[..])
        );
        assert_eq!(repaired, [0]);
        column.reclaim(&mut pool);

        let rows: Vec<(&[u8], &[u8], i64)> = (0..1000).map(|i| (&b"x"[..], &b"orders"[..], i)).collect();
        let polled = poll(&rows);
        let topic = gather_source(&mut pool, polled.iter(), TOPIC, &DataType::Str).column;
        assert_eq!(topic.constant_value(), Some(&Scalar::Str("orders".into())));
        let offsets = gather_source(&mut pool, polled.iter(), OFFSET, &DataType::I64).column;
        assert_eq!((offsets.int_at(0), offsets.int_at(999)), (Some(0), Some(999)));
        topic.reclaim(&mut pool);
        offsets.reclaim(&mut pool);
    }

    /// A thread's next builder reserves the room its last batch took, so the builder does not grow by copying.
    #[test]
    fn a_builder_reserves_what_the_last_chunk_took() {
        let rows: Vec<(&[u8], &[u8], i64)> = (0..100).map(|i| (&[b'x'; 100][..], &b"t"[..], i)).collect();
        drop(poll(&rows));
        let mut next = RecordChunkBuilder::new(FIELDS, 0);
        assert!(next.held() >= 100 * 100, "{}", next.held());
        next.push(&[b"x"], &[Meta::Str(b"t"), Meta::I64(0)]);
        next.push(&[b"x"], &[Meta::Str(b"t"), Meta::I64(1)]);
        let offsets = next.fields[1].charged();
        assert!(
            offsets >= 100 * size_of::<Option<i64>>(),
            "the builder does not reserve room for its offsets: {offsets}"
        );
    }

    /// A chunk's `held` is what its columns' allocations hold, its source fields' among them, and a builder's what
    /// it holds so far.
    #[test]
    fn a_chunk_holds_what_its_columns_allocate() {
        let mut b = RecordChunkBuilder::new(FIELDS, 0);
        for i in 0..100 {
            b.push(&[&[b'x'; 100]], &[Meta::Str(b"t"), Meta::I64(i)]);
        }
        assert!(
            b.held() >= 100 * 100 + 100 * 8,
            "the payloads and an offset a row: {}",
            b.held()
        );
        assert_eq!(b.payload_bytes(), 100 * 100);
        let chunk = b.into_chunk();
        let columns: usize = chunk.source.iter().map(|f| f.column.charged()).sum();
        assert_eq!(chunk.held(), columns + chunk.sizes.capacity() * 4);
        assert!(chunk.held() >= 100 * 100 + 100 * 8);
    }

    /// A reader whose chunks all let go keeps idle no more than its last poll held, which is what its next one
    /// reserves.
    #[test]
    fn a_drained_reader_keeps_only_what_its_next_poll_takes() {
        std::thread::spawn(|| {
            let mut held = 0;
            let chunks: Vec<RecordChunk> = (0..20)
                .map(|_| {
                    let mut b = RecordChunkBuilder::new(&[], 0);
                    for _ in 0..9 {
                        b.push(&[&[b'x'; 1000]], &[]);
                    }
                    held = b.held();
                    b.into_chunk()
                })
                .collect();
            drop(chunks);
            let idle = HOME.with(|home| home.lock().idle());
            assert!(idle <= held, "{idle} idle, past the {held} a poll holds");
            assert!(idle > 0, "the next poll's buffers are kept");
        })
        .join()
        .unwrap();
    }

    /// A record taken back leaves the chunk as if it had never been pushed, and comes back whole.
    #[test]
    fn a_record_taken_back_comes_back_whole() {
        let mut b = RecordChunkBuilder::new(&[], 0);
        b.push(&[b"one"], &[]);
        b.push(&[b"tw", b"o"], &[]);
        assert_eq!(b.payload_bytes(), 6);
        assert_eq!(b.pop().as_deref(), Some(&b"two"[..]));
        assert_eq!(b.payload_bytes(), 3);
        let records = b.finish();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].bytes(), Some(&b"one"[..]));
    }

    /// Records kept past their batch hold only their own rows, with their own source fields; records that are their
    /// whole chunk keep it.
    #[test]
    fn records_kept_hold_only_their_own_rows() {
        let records = poll(&[(b"a", b"t", 0), (b"b", b"\xff", 1), (b"c", b"t", 2), (b"d", b"u", 3)]);
        let mut some = [records[3].clone(), records[1].clone()];
        own_rows(some.iter_mut());
        assert_eq!(some[0].chunk.len(), 2);
        assert!(
            Arc::ptr_eq(&some[0].chunk, &some[1].chunk),
            "records that shared a chunk share the new one"
        );
        let read: Vec<&[u8]> = some.iter().map(|r| r.bytes().unwrap()).collect();
        assert_eq!(read, [&b"d"[..], b"b"]);
        assert_eq!((some[0].int(OFFSET), some[1].int(OFFSET)), (Some(3), Some(1)));
        assert_eq!(
            some[0].chunk.source_column(TOPIC).unwrap().repaired,
            [some[1].row],
            "the repaired row moves with it"
        );
    }

    /// A small poll's chunk has room for its thread's last poll, however large that was. What is kept of the small one
    /// gives that room back.
    #[test]
    fn a_small_poll_kept_after_a_large_one_gives_back_its_room() {
        poll(&[(&[b'x'; 1 << 20], b"t", 0)]);
        let mut small = poll(&[(b"a", b"t", 0)]);
        let before = small[0].chunk.held();
        assert!(before > 1 << 20, "{before}");
        own_rows(small.iter_mut());
        assert!(small[0].chunk.held() < 1024, "{}", small[0].chunk.held());
        assert_eq!(small[0].bytes().unwrap(), b"a");
    }

    /// Rows that are most of what a chunk holds keep it, since a copy of them would take as much again. A row named
    /// more than once is copied once.
    #[test]
    fn records_kept_are_copied_only_out_of_a_larger_chunk() {
        let large = [b'x'; 48 * 1024];
        let records = poll(&[(&large, b"t", 0), (b"b", b"t", 1), (b"c", b"t", 2)]);

        let mut most = records[..2].to_vec();
        own_rows(most.iter_mut());
        assert!(
            Arc::ptr_eq(&most[0].chunk, &records[0].chunk),
            "the large row's chunk is kept"
        );

        let mut twice = [records[2].clone(), records[1].clone(), records[2].clone()];
        own_rows(twice.iter_mut());
        assert_eq!(twice[0].chunk.len(), 2, "each row once");
        let read: Vec<&[u8]> = twice.iter().map(|r| r.bytes().unwrap()).collect();
        assert_eq!(read, [&b"c"[..], b"b", b"c"]);
    }
}

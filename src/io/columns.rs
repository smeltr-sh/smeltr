//! How a source's records become a batch's columns: each field of its record, and each of its `__source` fields.

use crate::core::batch::{Batch, SLOT_LIVE};
use crate::core::column::{Column, DataType, Scalar};
use crate::core::error::ExceptionKind;
use crate::core::id::Id;
use crate::plan::compile::ingest_fields;
use crate::plan::fields::{Entry, Format, SOURCE_BYTES, SourceMeta, TOPIC_FIELDS};
use crate::plan::tree::spell_quoted;

mod stored;

/// The part of an object's key that names its stream: its directories, with each one that has a digit in it written
/// `*`, since a date, an account or a sequence number is where one stream's keys differ. `*` directories at the end are
/// left out, so `logs/okta/2026/10/14/a.json.gz` is in the stream `logs/okta/`, and
/// `AWSLogs/123456789012/CloudTrail/us-east-1/2026/10/14/a.json.gz` in `AWSLogs/*/CloudTrail/`. The object's own name
/// is never part of it.
fn object_prefix(key: &str) -> String {
    let directories: Vec<&str> = key
        .split_inclusive('/')
        .filter(|part| part.ends_with('/'))
        .map(|directory| match directory.contains(|c: char| c.is_ascii_digit()) {
            true => "*/",
            false => directory,
        })
        .collect();
    let named = directories.iter().rposition(|&directory| directory != "*/");
    directories[..named.map_or(0, |last| last + 1)].concat()
}

/// A condition that takes the object keys under `prefix` ([`object_prefix`]).
fn under_prefix(prefix: &str) -> String {
    if !prefix.split('/').any(|directory| directory == "*") {
        return format!("startsWith(__source.key, {})", spell_quoted(prefix));
    }
    let directories = prefix.split('/').map(|directory| match directory {
        "*" => r"[^/]*[0-9][^/]*".to_string(),
        name => regex::escape(name),
    });
    format!(
        r"test(__source.key, /^{}/)",
        directories.collect::<Vec<_>>().join(r"\/")
    )
}

impl SourceMeta {
    /// The name of `record`'s stream, by which the leader tells apart the streams that reach a source
    /// (`heartbeat::UnmatchedStreams`): an object's bucket and directories (`object_prefix`), and otherwise the
    /// record's [`Self::stream_field`]. `None` where a sender named nothing.
    pub(crate) fn stream_key<'r>(&self, record: &'r crate::io::SourceRecord) -> Option<std::borrow::Cow<'r, str>> {
        match self.stream_field()? {
            "__source.key" => {
                let bucket = record.text("__source.bucket").unwrap_or_default();
                let prefix = object_prefix(&record.text("__source.key").unwrap_or_default());
                Some(std::borrow::Cow::Owned(format!("{bucket}/{prefix}")))
            }
            field => record.text(field),
        }
    }

    /// The `__source` field that names a record's stream, under which [`Self::stream_key`] files it and
    /// `runtime::streams::SenderTally` counts its sender: a HEC or S2S sender's sourcetype, an Elasticsearch sender's
    /// index, a table's name, an object's key, and otherwise the record's topic, which a receiver fills with the
    /// sender's address and Kafka with the topic read. `None` where the kind declares none.
    pub(crate) fn stream_field(&self) -> Option<&'static str> {
        let declares = |field: &str| self.source.iter().any(|(f, _)| *f == field);
        match self.kind {
            "hecReceiver" | "s2sReceiver" => Some("__source.sourcetype"),
            "elasticReceiver" => Some("__source.index"),
            "delta" | "iceberg" => Some("__source.bucket"),
            _ if declares("__source.key") => Some("__source.key"),
            _ => TOPIC_FIELDS.into_iter().find(|f| declares(f)),
        }
    }

    /// A route condition that takes the records this kind files under `key` ([`Self::stream_key`]). An object's
    /// condition takes its bucket and every key under its prefix, so it also takes a stream filed under a longer
    /// prefix, which is the most a condition can say without the prefix rule itself. `None` where this kind files
    /// no field a condition could read.
    pub(crate) fn stream_condition(&self, key: &str) -> Option<String> {
        Some(match (self.stream_field()?, key) {
            ("__source.key", key) => {
                let (bucket, prefix) = key.split_once('/').unwrap_or((key, ""));
                let bucket = format!("__source.bucket == {}", spell_quoted(bucket));
                match prefix {
                    "" => bucket,
                    prefix => format!("{bucket} && {}", under_prefix(prefix)),
                }
            }
            // A sender that names nothing is keyed as the empty key, and its field reads null.
            (field, "") => format!("({field} ?? \"\") == \"\""),
            (field, key) => format!("{field} == {}", spell_quoted(key)),
        })
    }
}

impl SourceMeta {
    /// The meta of a sample captured under `columns`: each column a field of its record, read from the record object by
    /// its path and typed as spelled, `__source` and `__destination` columns as much as any other. A sample that names
    /// no field, a paste, is `_raw` text; the instant it was taken at is the preview's, not a field of its records.
    pub fn of_columns(columns: &[crate::heartbeat::CaptureColumn]) -> Result<SourceMeta, String> {
        let taken_at = |c: &crate::heartbeat::CaptureColumn| c.name == crate::heartbeat::CaptureBatch::TAKEN_AT;
        if columns
            .iter()
            .all(|c| c.name == crate::plan::tree::UNCLAIMED || taken_at(c))
        {
            return Ok(SourceMeta::NONE);
        }
        let mut open = false;
        let mut record = Vec::with_capacity(columns.len());
        for c in columns {
            match crate::plan::tree::unclaimed_object(&c.name) {
                Some("") => open = true,
                // A column of an object's unclaimed fields declares that object open.
                Some(object) => record.push((object.to_string(), DataType::Struct(Vec::new(), true))),
                None => {
                    let ty = crate::expr::parse::parse_type(&c.ty)
                        .map_err(|e| format!("column `{}` has type {:?}, which does not read: {e}", c.name, c.ty))?;
                    record.push((c.name.clone(), ty));
                }
            }
        }
        let meta = SourceMeta::NONE.declare(record, true)?;
        Ok(if open { meta.opened() } else { meta })
    }

    /// Field `field` as a column over `records`, in record order, for records `source` read: its name in the
    /// deployment, `None` where there is no deployment to name it. Every field but the source's name and kind is a
    /// column of the records' chunks (`io::SourceRecord::chunk`), gathered by its name.
    ///
    /// Each row whose value had bytes that did not decode, replaced with U+FFFD, is pushed to `repaired`.
    pub(super) fn column(
        &self,
        field: usize,
        records: &[crate::io::SourceRecord],
        source: Option<&str>,
        pool: &mut crate::core::buffer::BufferPool,
        repaired: &mut Vec<u32>,
    ) -> Column {
        let (name, data_type) = &self.source[field];
        let named = match *name {
            "__source.name" => source,
            "__source.type" => Some(self.kind),
            name => {
                let gathered = crate::io::gather_source(pool, records.iter(), name, data_type);
                repaired.extend(gathered.repaired);
                return gathered.column;
            }
        };
        match named {
            Some(named) => Column::constant(Scalar::Str(named.to_string()), records.len()),
            None => Column::empty(DataType::Str, records.len()),
        }
    }
}

impl SourceMeta {
    /// Put this meta's columns over `records` into `batch`: every field of the record, and every `__source` field: a
    /// route condition may test any of them before a pipeline is chosen. `raw` is `_raw`'s column, for a source whose
    /// record is `_raw`; `writers` holds the schemas an Avro source's payloads name; `source` is what `__source.name`
    /// reads.
    ///
    /// Returns each value ingest could not take as it came, as its row, its slot, how, and the value as read: a
    /// `__source` value repaired to valid UTF-8, a payload that does not decode, or a record value that is not its
    /// field's type and is null. With them, the writer's schema an Avro source's last payload was read with.
    pub fn ingest(
        &self,
        batch: &mut Batch,
        records: &[crate::io::SourceRecord],
        raw: Option<Column>,
        writers: Option<&crate::io::avro::Writers>,
        source: Option<&str>,
        pool: &mut crate::core::buffer::BufferPool,
    ) -> (Vec<Noted>, Option<std::sync::Arc<crate::io::avro::Parsed>>) {
        let mut noted = Vec::new();
        let mut writer = None;
        debug_assert_eq!(
            raw.is_some(),
            self.raw_record(),
            "`_raw` is given exactly for a source whose record is it"
        );
        if let Some(raw) = raw {
            batch.put(crate::core::batch::SLOT_RAW, raw, pool);
        } else if self.format == Format::Avro && records.first().is_some_and(|r| r.bytes().is_some()) {
            // Payloads, not a sample's stored fields. With no schemas to read them by, each one is noted unread.
            let none = crate::io::avro::Writers::default();
            let writers = writers.unwrap_or(&none);
            let payloads: Vec<&[u8]> = self.read_bytes_each(records).map(Option::unwrap_or_default).collect();
            // A container file's schema comes with its chunks: each once.
            let mut carried = std::collections::HashMap::new();
            for (id, schema) in records.iter().filter_map(|r| r.chunk.avro_schema()) {
                carried.entry(*id).or_insert_with(|| schema.clone());
            }
            let read = crate::io::avro::decode(
                &self.record,
                writers,
                carried.into_iter(),
                payloads.iter().copied(),
                pool,
            );
            for (i, column) in read.columns.into_iter().enumerate() {
                batch.put(record_slot(i), column, pool);
            }
            let (mut unread, mut failed) = (read.unread.iter().peekable(), read.failed.iter().peekable());
            for row in 0..records.len() as u32 {
                let why = unread.next_if(|(r, _)| *r == row).map(|(_, why)| why.as_str());
                let fields = std::iter::from_fn(|| failed.next_if(|(r, _, _)| *r == row).map(|(_, f, v)| (*f, v)));
                self.note_read(&mut noted, row, why, fields);
            }
            writer = read.newest;
        } else if self.stored_as_fields() {
            let (chunk, rows) = chunk_rows(records);
            for (i, (_, ty)) in self.record.iter().enumerate() {
                let column = match &chunk {
                    Some(chunk) => chunk.column(i).gather(pool, &rows),
                    None => Column::empty(ty.clone(), 0),
                };
                batch.put(record_slot(i), column, pool);
            }
            if let Some(chunk) = &chunk {
                for (at, &row) in rows.iter().enumerate() {
                    let from = chunk.failed().partition_point(|(r, _, _)| *r < row);
                    let failed = chunk.failed()[from..].iter().take_while(|(r, _, _)| *r == row);
                    self.note_read(&mut noted, at as u32, None, failed.map(|(_, f, v)| (*f, v)));
                }
            }
        }
        let mut repaired = Vec::new();
        for i in 0..self.source.len() {
            let slot = self.source_slot(i);
            batch.put(slot, self.column(i, records, source, pool, &mut repaired), pool);
            noted.extend(
                repaired
                    .drain(..)
                    .map(|row| (row, slot, ExceptionKind::InvalidUtf8, None)),
            );
        }
        (noted, writer)
    }

    /// Notes row `row`'s payload that did not read, and why, or each value of its that is not its field's type, by
    /// the field's index, as the payload spelled it.
    pub(super) fn note_read<'v>(
        &self,
        noted: &mut Vec<Noted>,
        row: u32,
        unread: Option<&str>,
        failed: impl Iterator<Item = (usize, &'v String)>,
    ) {
        // A payload that did not read has no field of its own to blame, so its record's first holds it.
        if let Some(why) = unread {
            noted.push((row, record_slot(0), ExceptionKind::Unparsable, Some(why.to_string())));
            return;
        }
        for (field, value) in failed {
            let kind = ExceptionKind::UnparsableField {
                to: self.record[field].1.clone(),
            };
            noted.push((row, record_slot(field), kind, Some(value.clone())));
        }
    }
}

/// The slot of the record's field `field`.
pub(super) fn record_slot(field: usize) -> crate::core::id::SlotId {
    crate::core::id::SlotId::at(crate::core::batch::PREFIX_SLOTS + field)
}

/// What decoding could not take as it came: the row, the slot, the kind of exception, and the value as read.
pub type Noted = (u32, crate::core::id::SlotId, ExceptionKind, Option<String>);

/// A batch's records as columns, decoded once. Routing reads them, each route's batch takes its own, and whatever
/// shows a record as it arrived reads it here.
pub struct DecodedBatch {
    /// The pipeline's mask, primed all-true, a column for each field of the record, and every `__source` field
    /// the source declares.
    pub batch: Batch,
    /// What `SourceMeta::decode` noted while building them.
    pub noted: Vec<Noted>,
    /// What decoding a payload's text repaired or guessed, by row.
    pub repairs: Vec<(u32, ExceptionKind)>,
    /// The writers' schemas an Avro source's payloads were decoded with.
    pub(crate) writers: Option<std::sync::Arc<crate::io::avro::Writers>>,
    /// Of them, the one its last payload that read was read with.
    pub(crate) writer: Option<std::sync::Arc<crate::io::avro::Parsed>>,
    /// Each record's payload, as its place in the records decoded, ascending. One payload may decode into several
    /// records; most decode into one.
    pub(crate) payload: Vec<u32>,
}

impl SourceMeta {
    /// `records` as columns. Each payload is decoded by the source's format: as text in its text encoding into
    /// `_raw`, unless `text` already holds that, as a sample's does; or as Avro with the schemas in `writers`.
    /// `source` is what `__source.name` reads.
    pub fn decode<T: AsRef<str>>(
        &self,
        records: &[crate::io::SourceRecord],
        text: Option<&[T]>,
        writers: Option<&std::sync::Arc<crate::io::avro::Writers>>,
        source: Option<&str>,
        pool: &mut crate::core::buffer::BufferPool,
    ) -> DecodedBatch {
        let (writers, of) = (writers.cloned(), writers.map(|w| &**w));
        let (held, payload, mut noted) = match self.decode_requests(records, pool) {
            Some((held, payload, noted)) => (Some(held), payload, noted),
            None => (None, (0..records.len() as u32).collect(), Vec::new()),
        };
        let records = held.as_deref().unwrap_or(records);
        let rows = records.len();
        let layout: Vec<DataType> = ingest_fields(self).into_iter().map(|(_, t)| t).collect();
        let mut batch = Batch::new(&layout, rows, 0);
        let mut live = Column::alloc(pool, &DataType::Bool, rows);
        crate::core::bits::fill_valid(live.bool_mut().expect("a Bool column").values, rows);
        batch.put(SLOT_LIVE, live, pool);

        let mut repairs = Vec::new();
        let raw = self.raw_record().then(|| match text {
            Some(text) => str_column(pool, text.iter().map(|t| Some(t.as_ref().as_bytes()))),
            None => crate::ops::convert::decode_each(
                pool,
                self.read_bytes_each(records).map(|b| Some(b.unwrap_or_default())),
                |_| Some(self.encoding),
                |row, kind| repairs.push((row as u32, kind)),
            ),
        });
        let (ingested, writer) = self.ingest(&mut batch, records, raw, of, source, pool);
        noted.extend(ingested);
        DecodedBatch {
            batch,
            noted,
            repairs,
            writers,
            writer,
            payload,
        }
    }
}

impl SourceMeta {
    /// The records `payloads` hold, for a source whose payloads are requests; `None` for any other. Returns the
    /// records, their rows in one chunk, each filed under its resource and scope where its protocol has them; each
    /// record's payload, by its place in `payloads`; and what was noted. A payload that does not decode is one record
    /// of nulls, noted `Unparsable` with why.
    pub fn decode_requests(
        &self,
        payloads: &[crate::io::SourceRecord],
        pool: &mut crate::core::buffer::BufferPool,
    ) -> Option<(Vec<crate::io::SourceRecord>, Vec<u32>, Vec<Noted>)> {
        payloads.first()?.bytes()?;
        let types: Vec<Option<std::borrow::Cow<'_, str>>> =
            payloads.iter().map(|p| p.text(crate::io::hec::CONTENT_TYPE)).collect();
        let requests = (payloads.iter().zip(&types)).map(|(p, t)| (p.bytes().unwrap_or_default(), t.as_deref()));
        let decoded = match self.format {
            Format::Otlp(signal) => crate::io::otlp::decode(signal, &self.record, requests, pool),
            Format::RemoteWrite => crate::io::prometheus::decode(&self.record, requests, pool),
            _ => return None,
        };
        let mut noted = Vec::new();
        for (row, why) in &decoded.unread {
            self.note_read(&mut noted, *row, Some(why), std::iter::empty());
        }
        // Each record takes its request's `__source` fields, but those its protocol files it under itself.
        let mut chunk = decoded.chunk;
        for (name, data_type) in self.source {
            if matches!(*name, "__source.name" | "__source.type" | SOURCE_BYTES) || chunk.source_column(name).is_some()
            {
                continue;
            }
            let from = decoded.payload.iter().map(|&at| &payloads[at as usize]);
            chunk = chunk.with_source(crate::io::gather_source(pool, from, name, data_type));
        }
        Some((chunk.into_records(), decoded.payload, noted))
    }
}

impl DecodedBatch {
    /// How many records decoding made.
    pub fn rows(&self) -> usize {
        self.payload.len()
    }

    /// The payload of `record`, and `record`'s place among the records of that payload.
    pub(crate) fn place(&self, record: usize) -> (usize, usize) {
        let payload = self.payload[record];
        (
            payload as usize,
            record - self.payload.partition_point(|&p| p < payload),
        )
    }

    /// The payloads of `records`, ascending, each once.
    pub fn payloads_of(&self, records: impl Iterator<Item = usize>) -> impl Iterator<Item = usize> {
        let mut last = None;
        records
            .map(|record| self.payload[record] as usize)
            .filter(move |&payload| last.replace(payload) != Some(payload))
    }

    /// Puts the record's fields and each `__source` field `wanted` names into `batch`, a route's. They are copied, or
    /// moved when `last` says nothing reads them here again, but for each record field `kept` names: a destination
    /// reads its bytes here. Returns what was noted against the slots it put.
    pub(crate) fn give(
        &mut self,
        batch: &mut Batch,
        meta: &SourceMeta,
        wanted: impl Fn(usize) -> bool,
        last: bool,
        kept: &[bool],
        pool: &mut crate::core::buffer::BufferPool,
    ) -> Vec<Noted> {
        let record = (0..meta.record_len()).map(record_slot);
        let source = (0..meta.source.len())
            .filter(|field| wanted(*field))
            .map(|field| meta.source_slot(field));
        let slots: Vec<crate::core::id::SlotId> = record.chain(source).collect();
        for (at, &slot) in slots.iter().enumerate() {
            let column = if last && !kept.get(at).copied().unwrap_or(false) {
                self.batch.take_dead(slot)
            } else {
                self.batch.peek(slot).deep_copy(pool)
            };
            batch.put(slot, column, pool);
        }
        let put = |note: &&Noted| slots.contains(&note.1);
        self.noted.iter().filter(put).cloned().collect()
    }

    /// The record's fields, as columns under the names `meta` declares for them.
    pub(crate) fn record<'a>(&'a self, meta: &'a SourceMeta) -> crate::format::record::RecordView<'a> {
        crate::format::record::RecordView::from_places(meta.record.iter().enumerate().map(|(field, (entry, _))| {
            let slot = record_slot(field);
            (entry.place(), self.batch.peek(slot))
        }))
    }

    /// Rows `rows` of the record, which no pipeline ran on, cut to `schema`: its source's record type
    /// (`plan::dictionary::source_record_type`).
    pub(crate) fn cut(
        &self,
        meta: &SourceMeta,
        schema: &crate::io::parquet::Schema,
        rows: &[u32],
        pool: &mut crate::core::buffer::BufferPool,
    ) -> crate::io::parquet::Chunk {
        crate::io::parquet::Chunk::cut(schema, &[(&self.record(meta), rows)], 0, pool)
    }

    /// Row `row` as the document a pipeline with no steps would write for it.
    pub fn record_json(&self, meta: &SourceMeta, row: usize) -> Vec<u8> {
        self.record(meta).row(row)
    }

    /// Row `row` as its record object. A null field is left out, as a document leaves it out.
    pub fn record_object(&self, meta: &SourceMeta, row: usize) -> crate::io::RecordObject {
        serde_json::from_slice(&self.record_json(meta, row)).expect("a serialized row is a JSON object")
    }

    /// The bytes of row `row`'s field `field`, a `bytes` field of its record, as a destination writing that field's
    /// bytes takes them. `None` for a null, or for a field the record does not have (loading refuses a destination
    /// that names one, `check_bytes_fields`).
    pub(crate) fn record_bytes(&self, meta: &SourceMeta, row: usize, field: &str) -> Option<Vec<u8>> {
        let bytes = |(entry, t): &(Entry, DataType)| entry.field() == Some(field) && *t == DataType::Bytes;
        let slot = record_slot(meta.record.iter().position(bytes)?);
        let column = self.batch.peek(slot);
        (column.is_valid(row)).then(|| column.varlen().expect("a bytes column").get(row).to_vec())
    }

    /// Each record's `_raw`, or no text for a record that has none.
    pub(crate) fn raw(&self, meta: &SourceMeta) -> Vec<&str> {
        let rows = self.batch.rows();
        if !meta.raw_record() {
            return vec![""; rows];
        }
        let text = self
            .batch
            .peek(crate::core::batch::SLOT_RAW)
            .str()
            .expect("`_raw` is a Str column");
        (0..rows).map(|row| text.get(row)).collect()
    }
}

impl SourceMeta {
    /// `record`'s payload as the source read it, before any decoding: its `__source.bytes`. `None` for a source
    /// that declares none.
    pub(crate) fn read_bytes<'r>(&self, record: &'r crate::io::SourceRecord) -> Option<&'r [u8]> {
        if self.reads_bytes() { record.bytes() } else { None }
    }

    /// `read_bytes` of each of `records`, looking up each chunk's bytes once rather than once a record.
    pub(crate) fn read_bytes_each<'r>(
        &self,
        records: &'r [crate::io::SourceRecord],
    ) -> impl ExactSizeIterator<Item = Option<&'r [u8]>> + 'r {
        let reads = self.reads_bytes();
        let mut at: Option<(&'r crate::io::RecordChunk, Option<crate::core::column::VarLen<'r>>)> = None;
        records.iter().map(move |record| {
            if !reads {
                return None;
            }
            let chunk: &'r crate::io::RecordChunk = &record.chunk;
            if !at.as_ref().is_some_and(|(c, _)| std::ptr::eq(*c, chunk)) {
                at = Some((chunk, chunk.read()));
            }
            at.as_ref()
                .and_then(|(_, v)| v.as_ref())
                .map(|v| v.get(record.row as usize))
        })
    }
}

/// The chunk every one of `records` points into, and each record's row of it. A source hands one poll's rows in one
/// chunk (`io::SourceRecord::chunk`), and parking keeps a batch's rows in one, so a batch has one.
fn chunk_rows(records: &[crate::io::SourceRecord]) -> (Option<std::sync::Arc<crate::io::RecordChunk>>, Vec<u32>) {
    let mut chunk: Option<&std::sync::Arc<crate::io::RecordChunk>> = None;
    let rows = records
        .iter()
        .map(|r| {
            let first = chunk.get_or_insert(&r.chunk);
            assert!(
                std::sync::Arc::ptr_eq(first, &r.chunk),
                "the records of one batch point into one chunk"
            );
            r.row
        })
        .collect();
    (chunk.cloned(), rows)
}

pub(crate) fn str_column<'a>(
    pool: &mut crate::core::buffer::BufferPool,
    values: impl ExactSizeIterator<Item = Option<&'a [u8]>> + Clone,
) -> Column {
    var_column(pool, crate::core::column::VarType::Str, values)
}

fn var_column<'a>(
    pool: &mut crate::core::buffer::BufferPool,
    ty: crate::core::column::VarType,
    values: impl ExactSizeIterator<Item = Option<&'a [u8]>> + Clone,
) -> Column {
    let mut b = crate::core::column::StrBuilder::new(pool, ty, values.len());
    b.reserve(pool, values.clone().flatten().map(<[u8]>::len).sum());
    for v in values {
        match v {
            Some(v) => b.push(v),
            None => b.push_null(),
        }
    }
    b.finish()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::error::ExceptionKind;
    use crate::io::{SourceRecord, hec, otlp};
    use crate::plan::fields::{SOURCE_BYTES, Signal, SourceMeta};

    use crate::core::buffer::BufferPool;

    use crate::format::encoding::Encoding;
    use crate::heartbeat::pasted_from;

    #[test]
    fn an_objects_stream_is_its_directories_with_those_that_vary_starred() {
        for (key, stream) in [
            ("logs/okta/2026/10/14/a.json.gz", "logs/okta/"),
            ("logs/okta/2026/10/15/b.json.gz", "logs/okta/"),
            ("logs/v2/app/2026/10/14/a.json.gz", "logs/*/app/"),
            ("logs/v2/db/2026/10/14/a.json.gz", "logs/*/db/"),
            (
                "AWSLogs/123456789012/CloudTrail/us-east-1/2026/10/14/a.json.gz",
                "AWSLogs/*/CloudTrail/",
            ),
            (
                "AWSLogs/aws-account-id=123456789012/aws-service=vpcflowlogs/aws-region=us-east-1/year=2026/a.log.gz",
                "AWSLogs/*/aws-service=vpcflowlogs/",
            ),
            ("2026/10/14/app/a.json", "*/*/*/app/"),
            // The object's name is not the stream's, with a digit or without.
            ("okta-logs/a1.json", "okta-logs/"),
            ("a.json", ""),
            ("dt=2026-10-14/part-0.parquet", ""),
            ("logs//a.json", "logs//"),
            ("журнал/2026/a.json", "журнал/"),
        ] {
            assert_eq!(object_prefix(key), stream, "{key}");
        }
    }

    #[test]
    fn a_stream_key_is_what_the_kind_files_a_record_under() {
        use crate::io::Meta;
        let remote = ("__source.remote", Meta::Str(b"10.0.0.9"));
        let st = SourceRecord::with_fields(b"{}", &[remote, ("__source.sourcetype", Meta::Str(b"okta:system"))]);
        assert_eq!(SourceMeta::HEC_RECEIVER.stream_key(&st).as_deref(), Some("okta:system"));
        assert_eq!(
            SourceMeta::HEC_RECEIVER.stream_key(&SourceRecord::with_fields(b"{}", &[remote])),
            None,
            "a sender that named no sourcetype"
        );
        let index = SourceRecord::with_fields(b"{}", &[remote, ("__source.index", Meta::Str(b"logs-okta"))]);
        assert_eq!(
            SourceMeta::ELASTIC_RECEIVER.stream_key(&index).as_deref(),
            Some("logs-okta")
        );
        let key = ("__source.key", Meta::Str(b"logs/okta/2026/10/14/a.json.gz"));
        let object = SourceRecord::with_fields(b"{}", &[("__source.bucket", Meta::Str(b"landing")), key]);
        assert_eq!(
            SourceMeta::S3_SQS.stream_key(&object).as_deref(),
            Some("landing/logs/okta/")
        );
        let topic = SourceRecord::of_topic(b"{}", "orders", 0, 0);
        assert_eq!(SourceMeta::KAFKA.stream_key(&topic).as_deref(), Some("orders"));
        assert_eq!(
            SourceMeta::HTTP_RECEIVER
                .stream_key(&SourceRecord::with_fields(b"{}", &[remote]))
                .as_deref(),
            Some("10.0.0.9")
        );
    }

    fn field(meta: &SourceMeta, name: &str) -> usize {
        meta.source_fields()
            .iter()
            .position(|(n, _)| *n == name)
            .expect("declared")
    }

    /// The payload a source read is its `__source.bytes`, byte for byte, invalid UTF-8 included. A typed source
    /// declares none: a lone `bytes` field is a field of its record, written by naming it, and never decoded into `_raw`.
    #[test]
    fn only_a_source_that_reads_payloads_has_source_bytes() {
        let read = b"\xffline\x00".to_vec();
        let record = crate::io::SourceRecord::of_topic(&read, "t", 0, 0);
        let mut pool = crate::core::buffer::BufferPool::new();
        let one = std::slice::from_ref(&record);
        let decoded = SourceMeta::KAFKA.decode(one, None::<&[&str]>, None, None, &mut pool);
        assert_eq!(SourceMeta::KAFKA.read_bytes(&record), Some(&read[..]));
        assert_eq!(decoded.record_bytes(&SourceMeta::KAFKA, 0, "_raw"), None);
        decoded.batch.reclaim(&mut pool);

        let typed = SourceMeta::KAFKA
            .declaring(vec![("payload".into(), DataType::Bytes)])
            .unwrap();
        assert_eq!(typed.read_bytes(&record), None);
        assert_eq!(typed.field_type(SOURCE_BYTES), None);
        let decoded = typed.decode(one, None::<&[&str]>, None, None, &mut pool);
        assert_eq!(decoded.record_bytes(&typed, 0, "payload"), Some(read));
        decoded.batch.reclaim(&mut pool);
    }

    /// A pipeline reads `__source.bytes` as a `bytes` column of each payload as read, invalid UTF-8 included, beside
    /// `_raw`, the same payload decoded.
    #[test]
    fn a_pipeline_reads_the_payload_as_read() {
        let read = b"caf\xe9".to_vec();
        let records = [crate::io::SourceRecord::of_topic(&read, "t", 0, 0)];
        let meta = SourceMeta::KAFKA;
        let layout: Vec<DataType> = crate::plan::compile::ingest_fields(&meta)
            .into_iter()
            .map(|(_, t)| t)
            .collect();
        let mut batch = Batch::new(&layout, 1, 0);
        let mut pool = crate::core::buffer::BufferPool::new();
        let at = meta
            .source_fields()
            .iter()
            .position(|(n, _)| *n == SOURCE_BYTES)
            .unwrap();
        let (noted, _) = meta.ingest(
            &mut batch,
            &records,
            Some(str_column(&mut pool, [Some("caf\u{fffd}".as_bytes())].into_iter())),
            None,
            None,
            &mut pool,
        );

        assert!(noted.is_empty(), "{noted:?}");
        let column = batch.get(meta.source_slot(at));
        assert_eq!(column.data_type(), DataType::Bytes);
        assert_eq!(column.bytes_at(0).unwrap(), &read[..]);
        assert_eq!(
            batch.get(crate::core::batch::SLOT_RAW).varlen().unwrap().get(0),
            "caf\u{fffd}".as_bytes()
        );
        batch.reclaim(&mut pool);
    }

    /// A source that declares `encoding: none` has no `_raw`: ingest writes none, a record with no pipeline is `{}`,
    /// and its payload is `__source.bytes` alone.
    #[test]
    fn a_source_that_decodes_none_has_no_raw() {
        let read = b"caf\xe9".to_vec();
        let records = [crate::io::SourceRecord::of_topic(&read, "t", 0, 0)];
        let meta = SourceMeta::KAFKA.with_encoding(Encoding::None);
        assert!(meta.record.is_empty());
        assert!(meta.reads_bytes() && !meta.raw_record());
        assert_eq!(meta.field_type("_raw"), None);
        assert_eq!(meta.field_type(SOURCE_BYTES), Some(DataType::Bytes));
        assert_eq!(SourceMeta::KAFKA.with_encoding(Encoding::Auto), SourceMeta::KAFKA);
        // A source that reads no bytes keeps no encoding, so the meta it declares and the meta it runs with are one.
        assert_eq!(
            SourceMeta::MYSQL.with_encoding(Encoding::Fixed(encoding_rs::UTF_8)),
            SourceMeta::MYSQL
        );

        let layout: Vec<DataType> = crate::plan::compile::ingest_fields(&meta)
            .into_iter()
            .map(|(_, t)| t)
            .collect();
        let mut batch = Batch::new(&layout, 1, 0);
        let mut pool = crate::core::buffer::BufferPool::new();
        let at = meta
            .source_fields()
            .iter()
            .position(|(n, _)| *n == SOURCE_BYTES)
            .unwrap();
        let (noted, _) = meta.ingest(&mut batch, &records, None, None, None, &mut pool);
        assert!(noted.is_empty(), "{noted:?}");
        assert_eq!(batch.get(meta.source_slot(at)).bytes_at(0).unwrap(), &read[..]);
        batch.reclaim(&mut pool);

        assert_eq!(meta.record_json(&records[0]), b"{}");
        let decoded = meta.decode(&records, None::<&[&str]>, None, None, &mut pool);
        assert_eq!(decoded.record(&meta).text("_raw", 0), None);
        assert_eq!(meta.read_bytes(&records[0]), Some(&read[..]));
        decoded.batch.reclaim(&mut pool);
    }

    /// The GUI reads a table as records by the same rule (`gui-frontend/src/capture.ts`): both read these cases.
    #[test]
    fn a_table_reads_as_the_records_the_gui_shows() {
        #[derive(serde::Deserialize)]
        struct Case {
            name: String,
            #[serde(flatten)]
            table: crate::heartbeat::CaptureBatch,
            records: Vec<crate::io::RecordObject>,
        }
        let cases: Vec<Case> = serde_json::from_str(include_str!("../../tests/fixtures/table-records.json")).unwrap();
        for case in cases {
            let meta = SourceMeta::of_columns(&case.table.columns).unwrap();
            let read = crate::leader::preview::read_sample(&meta, &case.table).unwrap();
            let mut pool = crate::core::buffer::BufferPool::new();
            let decoded = meta.decode(&read.records, Some(&read.texts), None, None, &mut pool);
            let records: Vec<_> = (0..read.records.len())
                .map(|row| decoded.record_object(&meta, row))
                .collect();
            decoded.batch.reclaim(&mut pool);
            assert_eq!(records, case.records, "{}", case.name);
        }
    }

    /// A stored `__source` object keeps the payload as base64 `bytes`, so a record reads back byte for byte, whether
    /// its source decodes it or not.
    #[test]
    fn a_stored_payload_reads_back_as_it_was_read() {
        let read = b"caf\xe9".to_vec();
        let records = [crate::io::SourceRecord::of_topic(&read, "t", 0, 0)];
        for meta in [SourceMeta::KAFKA, SourceMeta::KAFKA.with_encoding(Encoding::None)] {
            let fields = meta.objects(&records, None);
            assert_eq!(fields[0]["bytes"], serde_json::json!("Y2Fm6Q=="));
            let record = meta.record_object(&records[0]);
            let back = meta.read_table(&pasted_from(&[(&record, &fields[0])])).unwrap();
            assert_eq!(meta.read_bytes(&back[0]), Some(&read[..]));
        }
        let none = SourceMeta::KAFKA.with_encoding(Encoding::None);
        let err = none
            .read_table(&pasted_from(&[(
                &crate::io::RecordObject::new(),
                &crate::io::SourceFields::new(),
            )]))
            .unwrap_err();
        assert!(err.contains("`__source.bytes`"), "{err}");
    }

    #[test]
    fn the_payloads_of_records_are_each_named_once() {
        let mut pool = BufferPool::new();
        let mut decoded = SourceMeta::KAFKA.decode(&[], None::<&[&str]>, None, None, &mut pool);
        decoded.payload = vec![0, 0, 1, 2, 2, 2];
        assert_eq!(
            decoded.payloads_of([0, 1, 3, 4].into_iter()).collect::<Vec<_>>(),
            [0, 2]
        );
        decoded.batch.reclaim(&mut pool);
    }

    /// An Avro source's stored record is read as the fields it was shown with: the writer's schema its payload names
    /// is only the worker's.
    #[test]
    fn an_avro_sources_stored_record_reads_as_its_fields() {
        let meta = SourceMeta::KAFKA
            .decoding_avro(vec![("id".into(), DataType::I64)])
            .unwrap();
        let shown = serde_json::json!({"id": 1}).as_object().unwrap().clone();
        let records = meta
            .read_table(&pasted_from(&[(&shown, &crate::io::SourceFields::new())]))
            .unwrap();
        assert_eq!(meta.record_object(&records[0]), shown);
    }

    /// An Avro payload decoded with no writers' schemas is noted unread, never read as stored fields.
    #[test]
    fn an_avro_payload_with_no_schemas_does_not_read() {
        let meta = SourceMeta::KAFKA
            .decoding_avro(vec![("id".into(), DataType::I64)])
            .unwrap();
        let payload = crate::io::avro::frame(crate::io::avro::SchemaId::new(7), b"\x02");
        let records = [crate::io::SourceRecord::of_topic(&payload, "t", 0, 0)];
        let mut pool = crate::core::buffer::BufferPool::new();
        let decoded = meta.decode(&records, None::<&[&str]>, None, None, &mut pool);
        let [(0, _, ExceptionKind::Unparsable, Some(why))] = &decoded.noted[..] else {
            panic!("{:?}", decoded.noted)
        };
        assert!(why.contains("schema 7"), "{why}");
        decoded.batch.reclaim(&mut pool);
    }

    /// A stored record is read as its source reads: a payload source's must be one `_raw` text, and a typed source's may
    /// hold only the fields it declares, each value that is not its type null and counted failed.
    #[test]
    fn a_stored_record_reads_as_its_source_reads() {
        let object = |v: serde_json::Value| v.as_object().unwrap().clone();
        let fields = crate::io::SourceFields::new();

        let raw = object(serde_json::json!({"_raw": "line"}));
        let records = SourceMeta::KAFKA.read_table(&pasted_from(&[(&raw, &fields)])).unwrap();
        assert_eq!(records[0].bytes(), Some(&b"line"[..]));
        let typed = object(serde_json::json!({"id": 1}));
        let err = SourceMeta::KAFKA
            .read_table(&pasted_from(&[(&typed, &fields)]))
            .unwrap_err();
        assert!(err.contains("record 1"), "{err}");

        let meta = SourceMeta::KAFKA
            .declaring(vec![("id".into(), DataType::I64), ("at".into(), DataType::DateTime)])
            .unwrap();
        let good = object(serde_json::json!({"id": 1, "at": "2026-10-10T00:00:00Z"}));
        let bad = object(serde_json::json!({"id": true}));
        let records = meta
            .read_table(&pasted_from(&[(&good, &fields), (&bad, &fields)]))
            .unwrap();
        let chunk = &records[1].chunk;
        assert_eq!(chunk.failed(), &[(1, 0, "true".to_string())]);
        assert_eq!(
            meta.record_object(&records[0]),
            object(serde_json::json!({"id": 1, "at": "2026-10-10T00:00:00.000000Z"}))
        );
        let records = meta.read_table(&pasted_from(&[(&raw, &fields)])).unwrap();
        assert!(
            meta.record_object(&records[0]).is_empty(),
            "a key its record does not declare is left out"
        );

        // A cell its row lists as failed fails again, as it was spelled, though its type would take it; a bytes
        // field's spelling is not read as base64.
        let listed = SourceMeta::KAFKA
            .declaring(vec![("name".into(), DataType::Str), ("blob".into(), DataType::Bytes)])
            .unwrap();
        let column = |name: &str, ty: &str| crate::heartbeat::CaptureColumn {
            name: name.to_string(),
            ty: ty.to_string(),
        };
        let marked = crate::heartbeat::CaptureBatch {
            columns: vec![column("name", "str"), column("blob", "bytes")],
            rows: vec![crate::heartbeat::CapturedRow {
                values: vec![r#"{"a":1}"#.into(), "true".into()],
                failed: vec![0, 1],
                ..Default::default()
            }],
        };
        let records = listed.read_table(&marked).unwrap();
        assert_eq!(
            records[0].chunk.failed(),
            &[(0, 0, r#"{"a":1}"#.to_string()), (0, 1, "true".to_string())]
        );

        let nested = SourceMeta::KAFKA
            .declaring(vec![
                ("user.name".into(), DataType::Str),
                (r#"labels["a.b"]"#.into(), DataType::I64),
            ])
            .unwrap();
        let stored = object(serde_json::json!({"user": {"name": "ann"}, "labels": {"a.b": 2}}));
        let records = nested.read_table(&pasted_from(&[(&stored, &fields)])).unwrap();
        assert_eq!(
            nested.record_object(&records[0]),
            stored,
            "a path's value is where its path names"
        );
        let extra = object(serde_json::json!({"user": {"name": "ann", "age": 3}}));
        let records = nested.read_table(&pasted_from(&[(&extra, &fields)])).unwrap();
        assert_eq!(
            nested.record_object(&records[0]),
            object(serde_json::json!({"user": {"name": "ann"}})),
            "a key its record does not declare is left out"
        );
        let flat = object(serde_json::json!({"user": "ann", "labels": {"a.b": 2}}));
        let records = nested.read_table(&pasted_from(&[(&flat, &fields)])).unwrap();
        assert_eq!(
            records[0].chunk.failed(),
            &[(0, 0, r#""ann""#.to_string())],
            "a field under a value that is no object fails with that value"
        );
    }

    /// A stored array or object reads as declared all the way down: an array of its elements' type, an object a
    /// field per member. A value that cannot be its type is failed with its JSON under its own field, and an
    /// undeclared field's type is refused.
    #[test]
    fn a_stored_array_or_object_reads_as_declared() {
        let object = |v: serde_json::Value| v.as_object().unwrap().clone();
        let fields = crate::io::SourceFields::new();
        let meta = SourceMeta::KAFKA
            .declaring(vec![
                ("tags".into(), DataType::Array(Box::new(DataType::I64))),
                (
                    "who".into(),
                    DataType::Struct(
                        vec![
                            ("name".into(), DataType::Str),
                            ("at".into(), DataType::DateTime),
                            ("took".into(), DataType::Duration),
                        ],
                        false,
                    ),
                ),
            ])
            .unwrap();
        let good = object(
            serde_json::json!({"tags": [1, 2], "who": {"name": "ann", "at": "2026-10-10T00:00:00Z", "took": 1500}}),
        );
        let bad = object(serde_json::json!({"tags": [1, "x"], "who": {"name": "bo", "at": "never"}}));
        let records = meta
            .read_table(&pasted_from(&[(&good, &fields), (&bad, &fields)]))
            .unwrap();
        assert_eq!(
            meta.record_object(&records[0]),
            object(
                serde_json::json!({"tags": [1, 2], "who": {"name": "ann", "at": "2026-10-10T00:00:00.000000Z", "took": 1500}})
            )
        );
        assert_eq!(
            records[1].chunk.failed(),
            &[(1, 0, r#"[1,"x"]"#.to_string()), (1, 2, r#""never""#.to_string())]
        );
        assert_eq!(
            meta.record_object(&records[1]),
            object(serde_json::json!({"who": {"name": "bo"}})),
            "a refused element nulls its array, and a refused member only itself"
        );

        let bytes = SourceMeta::KAFKA
            .declaring(vec![("blobs".into(), DataType::Array(Box::new(DataType::Bytes)))])
            .unwrap();
        let blobs = object(serde_json::json!({"blobs": ["3q0="]}));
        let read = bytes.read_table(&pasted_from(&[(&blobs, &fields)])).unwrap();
        assert_eq!(
            bytes.record_object(&read[0]),
            blobs,
            "stored bytes are base64, and read back as bytes"
        );
    }

    /// A record's `__source` object, stored and read back, is the record it was made from.
    #[test]
    fn a_records_source_object_reads_back_as_the_record() {
        use crate::io::Meta;
        let mut headers = Vec::new();
        crate::io::chunk::text_object(&mut headers, [("trace", &b"t1"[..])].into_iter());
        let record = SourceRecord::with_fields(
            b"",
            &[
                ("__source.topic", Meta::Str(b"t")),
                ("__source.partition", Meta::I64(3)),
                ("__source.offset", Meta::I64(7)),
                ("__source.headers", Meta::Variant(&headers, false)),
            ],
        );
        let meta = SourceMeta::KAFKA;
        let objects = meta.objects(std::slice::from_ref(&record), Some("orders"));
        assert_eq!(objects[0]["name"], "orders");
        let back = meta.read_table(&pasted_from(&[(&crate::io::RecordObject::new(), &objects[0])]));
        let back = back.unwrap().remove(0);
        assert_eq!(
            (
                back.int("__source.offset"),
                back.int("__source.partition"),
                back.text("__source.topic").as_deref()
            ),
            (Some(7), Some(3), Some("t"))
        );
        assert_eq!(meta.objects(std::slice::from_ref(&back), Some("orders")), objects);
    }

    #[test]
    fn a_source_column_names_its_source_and_kind_and_notes_a_repaired_header() {
        use crate::io::Meta;
        let mut pool = BufferPool::new();
        let header = |value: &[u8]| {
            let mut out = Vec::new();
            let repaired = crate::io::chunk::text_object(&mut out, [("k", value)].into_iter());
            (out, repaired)
        };
        let (plain, (bad, repaired_header)) = (header(b"v"), header(&[0xff]));
        assert!(!plain.1 && repaired_header, "only text that is not UTF-8 is repaired");
        let records = [
            SourceRecord::with_fields(b"", &[("__source.headers", Meta::Variant(&plain.0, plain.1))]),
            SourceRecord::with_fields(b"", &[("__source.headers", Meta::Variant(&bad, repaired_header))]),
        ];
        let meta = SourceMeta::KAFKA;
        let mut repaired = Vec::new();

        let name = meta.column(
            field(&meta, "__source.name"),
            &records,
            Some("orders"),
            &mut pool,
            &mut repaired,
        );
        assert_eq!(name.constant_value(), Some(&Scalar::Str("orders".into())));
        let unnamed = meta.column(field(&meta, "__source.name"), &records, None, &mut pool, &mut repaired);
        assert!(!unnamed.is_valid(0), "no deployment names it");
        let kind = meta.column(field(&meta, "__source.type"), &records, None, &mut pool, &mut repaired);
        assert_eq!(kind.constant_value(), Some(&Scalar::Str("kafka".into())));
        assert!(repaired.is_empty());

        let headers = meta.column(
            field(&meta, "__source.headers"),
            &records,
            None,
            &mut pool,
            &mut repaired,
        );
        assert_eq!(repaired, vec![1], "only the row whose value did not decode");
        let read = headers.variant().unwrap().get(1);
        let value = crate::core::variant::member(read, "k").map(crate::core::variant::read);
        assert!(
            matches!(value, Some(crate::core::variant::Value::Str("\u{fffd}"))),
            "{value:?}"
        );
        let offsets = meta.column(
            field(&meta, "__source.offset"),
            &records,
            None,
            &mut pool,
            &mut repaired,
        );
        assert!(!offsets.is_valid(0), "a field its records' chunks lack is null");
        for c in [name, unnamed, kind, headers, offsets] {
            c.reclaim(&mut pool);
        }
    }

    /// A Kafka record's time is the one its source stamped it with, and null where it stamped none. It stays with its
    /// row when a record is kept apart from its poll, and through a sample.
    #[test]
    fn a_kafka_records_time_is_its_stamp_and_survives_a_sample() {
        let mut pool = BufferPool::new();
        use crate::io::Meta;
        let mut b = crate::io::RecordChunkBuilder::new(crate::io::kafka::FIELDS, 0);
        let at = |offset, time| [Meta::Str(b"t"), Meta::I64(0), Meta::I64(offset), time, Meta::Null];
        b.push(&[b"a"], &at(0, Meta::Null));
        b.push(&[b"b"], &at(1, Meta::Time(1_700_000_000_250_000)));
        let mut records = b.finish();
        let meta = SourceMeta::KAFKA;
        let at = field(&meta, "__source.time");
        let mut repaired = Vec::new();
        let time = meta.column(at, &records, None, &mut pool, &mut repaired);
        let read = time.datetime().unwrap();
        assert!(!read.validity.is_valid(0), "no stamp reads null");
        assert_eq!(read.values[1], 1_700_000_000_250_000);
        time.reclaim(&mut pool);

        crate::io::own_rows(records[1..].iter_mut());
        assert_eq!(records[1].int("__source.time"), Some(1_700_000_000_250_000));

        let objects = meta.objects(&records[1..], None);
        let back = meta
            .read_table(&pasted_from(&[(&crate::io::RecordObject::new(), &objects[0])]))
            .unwrap();
        assert_eq!(back[0].int("__source.time"), Some(1_700_000_000_250_000));
        let unstamped = meta.objects(&records[..1], None);
        let back = meta
            .read_table(&pasted_from(&[(&crate::io::RecordObject::new(), &unstamped[0])]))
            .unwrap();
        assert_eq!(back[0].int("__source.time"), None);

        let typed = serde_json::json!({"time": "2023-11-14T22:13:20.25Z", "bytes": "b25l"});
        let back = meta
            .read_table(&pasted_from(&[(
                &crate::io::RecordObject::new(),
                typed.as_object().unwrap(),
            )]))
            .unwrap();
        assert_eq!(back[0].int("__source.time"), Some(1_700_000_000_250_000));
        assert!(!back[0].has("__source.headers"), "a pasted time is no header");
    }

    /// Records whose chunk files them all under one value read it as one constant per field, which no row copies.
    #[test]
    fn what_a_chunk_files_its_every_record_under_is_one_constant() {
        use crate::core::variant;
        let mut pool = BufferPool::new();
        let mut resource = Vec::new();
        let open = variant::begin_object(&mut resource);
        variant::put_key(&mut resource, "service.name");
        variant::put_str(&mut resource, "api");
        variant::end(&mut resource, open, 1);
        let filed = std::sync::Arc::new(vec![("resource", resource.clone()), ("scope.name", b"lib".to_vec())]);
        let mut b = crate::io::RecordChunkBuilder::new(&[], 0);
        b.push(&[b"a"], &[]);
        b.push(&[b"b"], &[]);
        let chunk = hec::with_filed(b.into_chunk(), &[filed.clone(), filed]);
        let records = chunk.into_records();
        let meta = SourceMeta::OTLP_LOGS;
        let mut repaired = Vec::new();
        let mut column = |name| meta.column(field(&meta, name), &records, None, &mut pool, &mut repaired);

        assert_eq!(
            records[0].size(),
            1 + resource.len() + "lib".len(),
            "a row counts the shared values it holds once gathered beside other chunks' rows"
        );
        let shared = column("__source.resource");
        assert_eq!(shared.len(), 2);
        assert_eq!(
            shared.constant_value(),
            Some(&Scalar::Variant(crate::core::variant::EncodedBuf::check(resource)))
        );
        let name = column("__source.scope.name");
        assert_eq!(name.constant_value(), Some(&Scalar::Str("lib".into())));
        let version = column("__source.scope.version");
        assert_eq!(version.data_type(), DataType::Str);
        assert!(
            version.is_unbound(),
            "a value it is not filed under is null on every row"
        );
        assert!(repaired.is_empty());
        for c in [shared, name, version] {
            c.reclaim(&mut pool);
        }
    }

    /// A payload of `body`, sent as `content_type`.
    fn payload(body: &str, content_type: &str) -> SourceRecord {
        let filed = vec![(hec::CONTENT_TYPE, content_type.as_bytes().to_vec())];
        let mut b = crate::io::RecordChunkBuilder::new(&[], body.len());
        b.push(&[body.as_bytes()], &[]);
        hec::with_filed(b.into_chunk(), &[std::sync::Arc::new(filed)])
            .into_records()
            .remove(0)
    }

    /// Each request decodes into its records, each filed under its own resource, and each record's payload is its
    /// request's place in the batch; one that does not decode is one record that says why.
    #[test]
    fn each_request_decodes_into_its_records_filed_under_their_resources() {
        let resource = |r| {
            format!(
                r#"{{"resource": {{"attributes": [{{"key": "r", "value": {{"stringValue": "{r}"}}}}]}},
                    "scopeLogs": [{{"scope": {{"name": "s"}}, "logRecords": [{{}}, {{}}]}}]}}"#
            )
        };
        let body = format!(r#"{{"resourceLogs": [{}, {}]}}"#, resource("r1"), resource("r2"));
        let json = otlp::Encoding::Json.content_type();
        let payloads = [payload(&body, json), payload("not an export", json)];
        let meta = SourceMeta::OTLP_LOGS;
        let mut pool = crate::core::buffer::BufferPool::new();
        let decoded = meta.decode(&payloads, None::<&[&str]>, None, None, &mut pool);
        assert_eq!(decoded.payload, [0, 0, 0, 0, 1]);
        let at = |name| meta.source_fields().iter().position(|(n, _)| *n == name).unwrap();
        let resource = decoded.batch.peek(meta.source_slot(at("__source.resource")));
        let resources = resource.varlen().unwrap();
        assert_eq!(resources.get(0), resources.get(1));
        assert_ne!(resources.get(1), resources.get(2));
        assert!(!resource.is_valid(4), "an export that does not decode has no resource");
        let [(row, _, ExceptionKind::Unparsable, Some(_))] = &decoded.noted[..] else {
            panic!("{:?}", decoded.noted)
        };
        assert_eq!(*row, 4);
        decoded.batch.reclaim(&mut pool);
    }

    /// An export sent as no type OTLP takes, or with none, is one record that says which.
    #[test]
    fn an_export_of_no_type_otlp_takes_says_what_it_was_sent_as() {
        let meta = SourceMeta::OTLP_LOGS;
        let mut pool = crate::core::buffer::BufferPool::new();
        let sent = [
            payload("{}", "text/plain"),
            SourceRecord::of_topic("{}", "10.0.0.1", 0, 0),
        ];
        let decoded = meta.decode(&sent, None::<&[&str]>, None, None, &mut pool);
        let why: Vec<_> = decoded
            .noted
            .iter()
            .map(|(row, _, _, why)| (*row, why.clone()))
            .collect();
        assert_eq!(
            why,
            [
                (
                    0,
                    Some("an export is sent as text/plain, which is none OTLP takes".to_string())
                ),
                (1, Some("an export is sent with no content type".to_string())),
            ]
        );
        decoded.batch.reclaim(&mut pool);
    }

    #[test]
    fn a_remote_write_request_that_does_not_decode_is_one_record_that_says_why() {
        let sent = payload("\u{ff}", "application/x-protobuf");
        let meta = SourceMeta::prometheus_receiver();
        let mut pool = crate::core::buffer::BufferPool::new();
        let decoded = meta.decode(&[sent], None::<&[&str]>, None, None, &mut pool);
        assert_eq!(decoded.payload, [0]);
        assert!(matches!(
            decoded.noted[..],
            [(0, _, ExceptionKind::Unparsable, Some(_))]
        ));
        decoded.batch.reclaim(&mut pool);
    }

    /// A data point's arrays and structs are columns of their declared types, holding what the decoder wrote.
    #[test]
    fn a_metric_points_arrays_and_structs_are_typed_columns() {
        use crate::core::column::DataType;
        let body = r#"{"resourceMetrics": [{"scopeMetrics": [{"metrics": [
            {"name": "h", "histogram": {"dataPoints": [{"bucketCounts": ["1", "2"], "explicitBounds": [1.5]}]}},
            {"name": "e", "exponentialHistogram": {"dataPoints": [{"positive": {"offset": 1, "bucketCounts": ["3"]}}]}},
            {"name": "s", "summary": {"dataPoints": [{"quantileValues": [{"quantile": 0.5, "value": 2}]}]}}
        ]}]}]}"#;
        let meta = SourceMeta::otlp(Signal::Metrics);
        let mut export = otlp::Export::json(Signal::Metrics, body.as_bytes()).unwrap();
        let rows: Vec<otlp::Row> = std::iter::from_fn(|| export.next_record())
            .map(|(row, _)| row)
            .collect();
        let mut pool = crate::core::buffer::BufferPool::new();
        let sent = payload(body, otlp::Encoding::Json.content_type());
        let decoded = meta.decode(&[sent], None::<&[&str]>, None, None, &mut pool);
        assert_eq!(decoded.rows(), 3);
        let mut typed = 0;
        for (at, (name, ty)) in meta.record().iter().enumerate() {
            let column = decoded.batch.peek(record_slot(at));
            assert_eq!(&column.data_type(), ty, "{name}");
            if !matches!(ty, DataType::Array(_) | DataType::Struct(..)) {
                continue;
            }
            let as_variant = crate::format::tag::to_variant(column, &mut pool);
            let shown = as_variant.variant().unwrap();
            for (row, cells) in rows.iter().enumerate() {
                match &cells.0[at] {
                    Some(otlp::Cell::Variant(wrote)) => {
                        typed += 1;
                        assert_eq!(shown.get(row).bytes(), wrote.as_slice(), "{name} at row {row}");
                    }
                    None => assert!(!shown.validity.is_valid(row), "{name} at row {row}"),
                    Some(other) => panic!("{name} is {other:?}"),
                }
            }
            as_variant.reclaim(&mut pool);
        }
        assert_eq!(typed, 4, "bucket counts, bounds, positive and quantiles");
        decoded.batch.reclaim(&mut pool);
    }
}

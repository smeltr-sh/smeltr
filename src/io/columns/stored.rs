//! A source's records as a sample and a capture hold them, and back. Read once per request, or at most a capture's
//! bound of rows, so `serde_json` holds them.

use super::DecodedBatch;
use crate::core::column::Column;
use crate::plan::fields::{Entry, SOURCE_BYTES, SourceMeta};

impl SourceMeta {
    /// `record` as its record object, decoded on its own: for a sample, which reads a record or two. A null field is
    /// left out, as a document leaves it out.
    pub fn record_object(&self, record: &crate::io::SourceRecord) -> crate::io::RecordObject {
        serde_json::from_slice(&self.record_json(record)).expect("a serialized row is a JSON object")
    }

    /// `record` as the document a pipeline with no steps would write for it, decoded on its own.
    pub fn record_json(&self, record: &crate::io::SourceRecord) -> Vec<u8> {
        let mut pool = crate::core::buffer::BufferPool::new();
        let decoded = self.decode(std::slice::from_ref(record), None::<&[&str]>, None, None, &mut pool);
        let json = decoded.record_json(self, 0);
        decoded.batch.reclaim(&mut pool);
        json
    }

    /// The rows of `table`, a capture's, as this meta's source would have read them: each field of its record from
    /// the row's cells (`RecordChunk::from_cells`), and what the source set from the row's `__source` fields. Err where
    /// a row cannot be read as this meta's record.
    ///
    /// A source that `reads_bytes` reads each payload from the row's `__source.bytes`, the base64 `objects` writes. A
    /// row without one, pasted or written by hand, is its `_raw` text's UTF-8 instead.
    pub fn read_table(&self, table: &crate::heartbeat::CaptureBatch) -> Result<Vec<crate::io::SourceRecord>, String> {
        let rows = (table.rows.iter()).map(|row| crate::io::Cells {
            columns: &table.columns,
            row,
        });
        let sources: Vec<crate::io::SourceFields> = rows.clone().map(|cells| cells.under("__source")).collect();
        if self.stored_as_fields() {
            let chunk = crate::io::RecordChunk::from_cells(&self.record, &table.columns, &table.rows)?;
            let chunk = std::sync::Arc::new(chunk);
            return Ok((sources.iter().enumerate())
                .map(|(row, fields)| crate::io::SourceRecord::read(chunk.clone(), row as u32, fields))
                .collect());
        }
        let mut chunk = crate::io::RecordChunkBuilder::new();
        let mut payload = Vec::new();
        for (i, (cells, fields)) in rows.zip(&sources).enumerate() {
            let bytes = SOURCE_BYTES
                .strip_prefix("__source.")
                .expect("a source field is under `__source`");
            let raw = cells.of(&Entry::Field("_raw".into()), &[]);
            payload.clear();
            match (fields.get(bytes), raw.as_ref().map(|raw| raw.as_deref())) {
                (Some(serde_json::Value::String(b64)), _) => {
                    if !crate::format::bytes_text::BytesForm::Base64.read(b64.as_bytes(), &mut payload) {
                        return Err(format!("record {}'s `__source.bytes` is not base64", i + 1));
                    }
                }
                (None, Ok(Some(serde_json::Value::String(raw)))) if self.raw_record() => {
                    payload.extend_from_slice(raw.as_bytes())
                }
                _ if self.raw_record() => {
                    return Err(format!(
                        "record {} has neither a `_raw` text nor base64 `__source.bytes`, and its source reads bytes",
                        i + 1
                    ));
                }
                _ => {
                    return Err(format!(
                        "record {} has no base64 `__source.bytes`, and its source reads nothing else",
                        i + 1
                    ));
                }
            }
            let time = (fields.get(crate::io::hec::TIME))
                .and_then(serde_json::Value::as_str)
                .and_then(crate::ops::timeparse::parse_auto);
            chunk.push_stamped(&payload, 0, 0, std::sync::Arc::from(""), None, time);
        }
        Ok((chunk.finish().into_iter().zip(&sources))
            .map(|(record, fields)| {
                let mut record = crate::io::SourceRecord::read(record.chunk, record.row, fields);
                // A Kafka record's headers come from the record. A pasted record has none, and takes none from a
                // receiver.
                if self.field_type("__source.headers").is_some() && !fields.contains_key("headers") {
                    record.headers = Some(Vec::new());
                }
                record
            })
            .collect())
    }

    /// Each record's `__source` object, as JSON: every field this kind declares, whether anything reads it or not,
    /// for records `source` read. `__source.bytes` is its base64, as JSON holds bytes, which `read_table` reads back.
    pub fn objects(&self, records: &[crate::io::SourceRecord], source: Option<&str>) -> Vec<crate::io::SourceFields> {
        let mut pool = crate::core::buffer::BufferPool::new();
        let mut repaired = Vec::new();
        let columns: Vec<Column> = (0..self.source.len())
            .map(|field| self.column(field, records, source, &mut pool, &mut repaired))
            .collect();
        let objects = self.source_objects(columns.iter(), records.len());
        for column in columns {
            column.reclaim(&mut pool);
        }
        objects
    }

    /// Builds the `__source` objects of `rows` rows from `columns`, one for each `__source` field in the order this
    /// kind declares them.
    fn source_objects<'a>(
        &self,
        columns: impl Iterator<Item = &'a Column>,
        rows: usize,
    ) -> Vec<crate::io::SourceFields> {
        let named = self.source.iter().zip(columns).map(|((name, _), column)| {
            let name = name
                .strip_prefix("__source.")
                .expect("a source field is under `__source`");
            (name, column)
        });
        let serializer = crate::format::record::RecordView::from_named(named);
        (0..rows)
            .map(|row| serde_json::from_slice(&serializer.row(row)).expect("a serialized row is a JSON object"))
            .collect()
    }
}

impl DecodedBatch {
    /// Each row's `__source` object, as `SourceMeta::objects` gives it.
    pub fn source_objects(&self, meta: &SourceMeta) -> Vec<crate::io::SourceFields> {
        let columns = (0..meta.source.len()).map(|field| self.batch.peek(meta.source_slot(field)));
        meta.source_objects(columns, self.batch.rows())
    }
}

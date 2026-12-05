//! A row as each destination sends it, written by transform straight from the row's typed values: the one place a
//! record becomes a payload. A destination takes the payload as it is and only frames it.

use crate::format::json::Writer;
use crate::format::record::RecordView;
use crate::plan::config::{OtherKeys, Payload, Wrap};

use super::{RowSchemas, no_form};

/// Writes the rows of one record view, one batch's, in their destinations' forms. One per view, so the JSON writer
/// compiles each pattern of present fields once for the batch.
pub(crate) struct Forms<'v> {
    view: &'v RecordView<'v>,
    rows: usize,
    /// Made at the first row written as JSON.
    json: Option<Writer<'v>>,
    /// Every JSON document is written here first, then copied out at its own length: the buffer keeps its capacity
    /// across the batch, so the growth series is paid once, and each copy holds only its row.
    doc: Vec<u8>,
    /// The record type as Avro and CSV write it (`Columnar`).
    schemas: Option<&'v RowSchemas>,
    /// What a time in text with no year takes its year from, in microseconds since the epoch.
    now: i64,
}

impl<'v> Forms<'v> {
    /// The forms of `view`'s first `rows` rows. `schemas` is the route's `RowSchemas`, which Avro and CSV write with.
    pub(crate) fn new(view: &'v RecordView<'v>, rows: usize, schemas: Option<&'v RowSchemas>, now: i64) -> Self {
        Forms {
            view,
            rows,
            json: None,
            doc: Vec::new(),
            schemas,
            now,
        }
    }

    /// Row `row` as `payload`, or why it has none: a field the row does not have, or a record its format cannot hold.
    /// `None` for `Payload::Bytes`, which is the source record's own (`runtime::encode::Arrived::bytes`).
    pub(crate) fn write(&mut self, payload: &Payload, row: usize) -> Option<Result<Vec<u8>, String>> {
        let record = self.view.row_value(row);
        Some(match payload {
            Payload::Bytes { .. } => return None,
            Payload::Record => {
                let (view, rows) = (self.view, self.rows);
                (self.json.get_or_insert_with(|| Writer::new(view, rows))).write_row(row, &mut self.doc);
                Ok(self.doc.as_slice().to_vec())
            }
            Payload::Text { field, wrap: held } => match self.view.text(field, row) {
                Some(text) => wrap(held, text.into_bytes()),
                None => Err(no_form(payload)),
            },
            Payload::Hec { defaults } => Ok(super::splunk::event(defaults, record)),
            Payload::Otlp { signal } => super::otlp::export::payload(*signal, record),
            Payload::RemoteWrite => super::remote_write::payload(record),
            // Its keys are written where it is delivered, each a column of the destination's (`other_keys::RowParts`).
            Payload::Avro {
                other_keys: OtherKeys::Each,
            }
            | Payload::Csv {
                other_keys: OtherKeys::Each,
            } => {
                let mut out = Vec::new();
                record.write_variant(&mut out);
                Ok(out)
            }
            Payload::Avro { other_keys } => match self.schemas.and_then(|s| s.avro.get(other_keys)) {
                Some(Ok(schema)) => schema.write(record, self.now),
                Some(Err(why)) => Err(why.clone()),
                None => Err("this row's record type cannot be written as Avro".to_string()),
            },
            Payload::Csv { other_keys } => match self.schemas.and_then(|s| s.csv.get(other_keys)) {
                Some(Ok(schema)) => schema.write(record, self.now),
                Some(Err(why)) => Err(why.clone()),
                None => Err("this row's record type cannot be written as CSV".to_string()),
            },
        })
    }
}

/// `form`, a row's text or bytes, held as `wrap` says, or why it cannot be.
pub fn wrap(wrap: &Wrap, form: Vec<u8>) -> Result<Vec<u8>, String> {
    match wrap {
        Wrap::AsIs => Ok(form),
        Wrap::Line(newlines) => super::lines::one_line(&form, *newlines),
        Wrap::JsonString => {
            let mut out = Vec::with_capacity(form.len() + 2);
            super::http::push_json_string(&mut out, &String::from_utf8_lossy(&form));
            Ok(out)
        }
        Wrap::Base64String => {
            let mut out = Vec::with_capacity(form.len() * 4 / 3 + 6);
            out.push(b'"');
            crate::format::bytes_text::BytesForm::Base64.write(&form, &mut out);
            out.push(b'"');
            Ok(out)
        }
        Wrap::Base64Line => Ok(crate::format::bytes_text::BytesForm::Base64.text(&form).into_bytes()),
        Wrap::Hec(defaults) => Ok(super::splunk::text_event(defaults, &form)),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::core::buffer::BufferPool;
    use crate::core::column::DataType;
    use crate::heartbeat::pasted_from;
    use crate::io::settings::Newlines;
    use crate::plan::config::HecDefaults;
    use crate::plan::fields::SourceMeta;

    /// A record is written on one line whatever its keys and values hold, so each is one line of a newline-delimited
    /// body, such as an Elasticsearch bulk request's.
    #[test]
    fn a_record_is_one_line_whatever_it_holds() {
        let declared = SourceMeta::KAFKA
            .declaring(vec![
                ("a\nb".into(), DataType::Str),
                ("nested".into(), DataType::Variant),
                ("n".into(), DataType::I64),
            ])
            .unwrap();
        let cases = [
            (
                &declared,
                serde_json::json!({"a\nb": "x\ny\r", "nested": {"k\r": ["\n", "\u{2028}"]}, "n": 1}),
            ),
            (
                &SourceMeta::KAFKA,
                serde_json::json!({"_raw": "{\n  \"pretty\": true\n}\r\n"}),
            ),
        ];
        for (meta, object) in cases {
            let object = object.as_object().unwrap().clone();
            let fields = crate::io::SourceFields::new();
            let records = meta.read_table(&pasted_from(&[(&object, &fields)])).unwrap();
            let mut pool = BufferPool::new();
            let decoded = meta.decode(&records, None::<&[&str]>, None, None, &mut pool);
            let view = decoded.record(meta);
            let line = Forms::new(&view, 1, None, 0)
                .write(&Payload::Record, 0)
                .unwrap()
                .unwrap();
            assert!(
                !line.contains(&b'\n') && !line.contains(&b'\r'),
                "{}",
                String::from_utf8_lossy(&line)
            );
            let read: serde_json::Value = serde_json::from_slice(&line).unwrap();
            assert_eq!(read, serde_json::Value::Object(object));
            decoded.batch.reclaim(&mut pool);
        }
    }

    /// A wrap, a form, and what the wrap makes of it.
    type Case<'a> = (Wrap, &'a [u8], Result<&'a [u8], &'a str>);

    #[test]
    fn each_wrap_holds_its_form() {
        let defaults = Arc::new(HecDefaults {
            sourcetype: Some("st".into()),
            ..HecDefaults::default()
        });
        let cases: [Case; 8] = [
            (Wrap::AsIs, b"a\nb", Ok(b"a\nb")),
            (Wrap::Line(Newlines::Escape), b"a\nb\\", Ok(b"a\\nb\\\\")),
            (Wrap::Line(Newlines::Refuse), b"ab", Ok(b"ab")),
            (
                Wrap::Line(Newlines::Refuse),
                b"a\rb",
                Err("it holds a line break, which this destination refuses"),
            ),
            (Wrap::JsonString, b"a\"\n", Ok(b"\"a\\\"\\n\"")),
            (Wrap::Base64String, b"\xff\x00", Ok(b"\"/wA=\"")),
            (Wrap::Base64Line, b"\xff\x00", Ok(b"/wA=")),
            (Wrap::Hec(defaults), b"x\n", Ok(br#"{"sourcetype":"st","event":"x\n"}"#)),
        ];
        for (held, form, expected) in cases {
            let got = wrap(&held, form.to_vec());
            assert_eq!(
                got.as_deref().map_err(String::as_str),
                expected,
                "{held:?} {:?}",
                String::from_utf8_lossy(form)
            );
        }
    }
}

use crate::core::batch::Batch;
use crate::core::column::DataType;
use crate::core::id::Id;
use crate::heartbeat::{CaptureColumn, CapturedRow};
use crate::io::{DecodedBatch, Noted};
use crate::plan::fields::{Entry, SourceMeta};

/// The column a record a block holds says why it blocked in: an exception's failure, or why the batch was held. Not a
/// field of the record, so a sample's preview leaves it out.
pub const EXCEPTION_MESSAGE: &str = "__exception.message";

/// The columns of a record of `fields`, at a source and at a destination alike: each field under its path, and each
/// object's unclaimed fields under theirs.
fn record_columns(fields: &[(Entry, DataType)]) -> impl Iterator<Item = CaptureColumn> {
    fields.iter().map(|(entry, ty)| CaptureColumn {
        name: entry.column(),
        ty: match entry {
            Entry::Field(_) => ty.spell(),
            Entry::Unclaimed(_) => "{...}".to_string(),
        },
    })
}

/// `object`, a record of `fields`, as its values under `record_columns(fields)`.
fn record_values(fields: &[(Entry, DataType)], object: &crate::io::RecordObject) -> Vec<serde_json::Value> {
    (fields.iter())
        .map(|(entry, _)| match entry {
            Entry::Unclaimed(at) => crate::io::unclaimed_of(object, at, fields).unwrap_or_default(),
            Entry::Field(name) => crate::io::value_at(object, name).cloned().unwrap_or_default(),
        })
        .collect()
}

/// A source batch's columns: the record's fields, then the `__source` fields, each as the source declares it.
pub(crate) fn source_columns(meta: &SourceMeta) -> Vec<CaptureColumn> {
    let source = meta.source_fields().iter().map(|(name, ty)| CaptureColumn {
        name: name.to_string(),
        ty: ty.spell(),
    });
    record_columns(meta.record()).chain(source).collect()
}

/// What `decoded` noted, by row.
pub(crate) fn noted_by_row(decoded: &DecodedBatch) -> Vec<Vec<&Noted>> {
    let mut by_row = vec![Vec::new(); decoded.batch.rows()];
    for note in &decoded.noted {
        by_row[note.0 as usize].push(note);
    }
    by_row
}

/// Row `row` of `decoded` as a row of `source_columns(meta)`: its fields from its record object, a value that is not
/// of its field's type as it was read, then its `__source` fields from `source`, the row's `__source` object. `noted`
/// is what decoding noted against the row.
pub(crate) fn source_row(
    meta: &SourceMeta,
    decoded: &DecodedBatch,
    row: usize,
    source: &crate::io::SourceFields,
    noted: &[&Noted],
) -> CapturedRow {
    let mut values = record_values(meta.record(), &decoded.record_object(meta, row));
    let mut failed = Vec::new();
    // What decoding noted against a field of the record, with the value as read: a value that is not its field's
    // type, or why the payload could not be read, held in the record's first field.
    for (_, slot, _, original) in noted {
        let field = slot.index().checked_sub(crate::core::batch::PREFIX_SLOTS);
        if let (Some(field), Some(original)) = (field.filter(|field| *field < values.len()), original) {
            // Text that is not JSON stays text: the reason a payload could not be read, or a value nested deeper than
            // `serde_json` reads.
            values[field] = serde_json::from_str(original).unwrap_or_else(|_| original.as_str().into());
            failed.push(field);
        }
    }
    values.extend(meta.source_fields().iter().map(|(name, _)| {
        let name = name
            .strip_prefix("__source.")
            .expect("a source field is under `__source`");
        crate::io::value_at(source, name).cloned().unwrap_or_default()
    }));
    CapturedRow {
        values,
        failed,
        worker: None,
    }
}

/// One read as a row a capture as sent keeps: what was read as text, who sent it and how, and the bytes themselves,
/// which the text cannot always hold. A connection closed unread holds why, under [`EXCEPTION_MESSAGE`], in place of
/// any text or bytes.
pub(crate) fn raw_row(read: crate::io::raw::RawRead<'_>, source: &str) -> (Vec<CaptureColumn>, CapturedRow) {
    use serde_json::Value;
    let mut fields = vec![
        ("_raw", DataType::Str),
        ("__source.name", DataType::Str),
        ("__source.remote", DataType::Str),
        ("__source.transport", DataType::Str),
        ("__source.tls", DataType::Bool),
        (crate::plan::fields::SOURCE_BYTES, DataType::Bytes),
    ];
    let (text, bytes) = match read.closed {
        Some(_) => (Value::Null, Value::Null),
        None => {
            let mut base64 = Vec::new();
            crate::format::bytes_text::BytesForm::Base64.write(read.bytes, &mut base64);
            (
                Value::String(String::from_utf8_lossy(read.bytes).into_owned()),
                Value::String(String::from_utf8(base64).expect("base64 is ASCII")),
            )
        }
    };
    let transport = match read.transport {
        crate::io::settings::Transport::Tcp => "tcp",
        crate::io::settings::Transport::Udp => "udp",
    };
    let mut values = vec![
        text,
        Value::from(source),
        Value::from(read.remote),
        Value::from(transport),
        Value::Bool(read.tls),
        bytes,
    ];
    if let Some(why) = read.closed {
        fields.push((EXCEPTION_MESSAGE, DataType::Str));
        values.push(Value::from(why));
    }
    let columns = fields
        .into_iter()
        .map(|(name, ty)| CaptureColumn {
            name: name.to_string(),
            ty: ty.spell(),
        })
        .collect();
    let row = CapturedRow {
        values,
        failed: Vec::new(),
        worker: None,
    };
    (columns, row)
}

/// A capture at a destination, as a transform thread serves it: its session, the destination by the author's name,
/// its filter, and how many more rows and bytes it takes.
#[derive(Debug, Clone)]
pub struct AtDestination {
    pub(crate) session: String,
    /// Which admission of `session` this is. See [`Admitted`].
    pub(crate) admission: u64,
    pub(crate) destination: String,
    /// A condition over the row as its pipeline finished it, as a `deliver` rule's `when` reads it.
    pub(crate) filter: Option<String>,
    pub(crate) wanted: usize,
    /// How many bytes of rows it still takes. A transform thread copies no more than this, since the session would
    /// drop the rest.
    pub room: usize,
}

/// The fields a pipeline writes (`plan::dictionary::record_type`), as a source's record declares its own: each leaf,
/// and each open object's unclaimed fields. None for a record that is not a struct: its rows are shown by their own
/// keys.
fn written_fields(record: &DataType) -> Vec<(Entry, DataType)> {
    // An object a pipeline wrote with nothing in it declares no field: here it is an object that holds whatever
    // keys it has.
    fn holding(ty: &DataType) -> DataType {
        match ty {
            DataType::Struct(members, open) => DataType::Struct(
                members.iter().map(|(k, t)| (k.clone(), holding(t))).collect(),
                *open || members.is_empty(),
            ),
            other => other.clone(),
        }
    }
    let mut written = Vec::new();
    if let DataType::Struct(members, open) = holding(record) {
        for (key, ty) in &members {
            // A root key is a field's name as a path spells it, so a key holding a `.` stays one key.
            crate::plan::fields::leaves(&crate::plan::tree::spell(key), ty, &mut written)
                .expect("every object holds a field or is open");
        }
        if open && !members.is_empty() {
            written.push((Entry::Unclaimed("".into()), DataType::Variant));
        }
    }
    written
}

/// Every `__` field a pipeline's plan holds at its end, as a column with the slot that holds it: its `__source` fields,
/// and any it wrote itself, a `__destination` field included. Not a name in `DESTINATION_COLUMNS`, which a destination
/// capture fills with what the row was actually given.
fn internal_columns(plan: &crate::plan::compile::Plan) -> Vec<(CaptureColumn, crate::core::id::SlotId)> {
    plan.tree
        .leaves()
        .into_iter()
        .map(|(place, slot)| (place.to_string(), slot))
        .filter(|(name, _)| name.starts_with("__") && !crate::heartbeat::DESTINATION_COLUMNS.contains(&name.as_str()))
        .map(|(name, slot)| {
            let ty = plan.slot_layout[slot].spell();
            (CaptureColumn { name, ty }, slot)
        })
        .collect()
}

/// A tapped row's document as its record object, empty where it does not read as one.
pub(crate) fn tapped_object(doc: &[u8]) -> crate::io::RecordObject {
    serde_json::from_slice(doc).unwrap_or_default()
}

/// A tapped row's value of an internal field, as `format::json::write_value` wrote it: null where it wrote none.
fn tapped_value(doc: Option<&[u8]>) -> serde_json::Value {
    doc.and_then(|doc| serde_json::from_slice(doc).ok()).unwrap_or_default()
}

/// The rows a pipeline finished, read as a capture at a destination shows them, and as a sample of its output holds
/// them: each under the fields the pipeline writes, then every `__` field its plan holds for the row, which the
/// document as sent to a destination leaves out.
pub(crate) struct Finished<'a> {
    plan: &'a crate::plan::compile::Plan,
    written: Vec<(Entry, DataType)>,
    internal: Vec<(CaptureColumn, crate::core::id::SlotId)>,
}

impl<'a> Finished<'a> {
    /// The rows `plan` finishes, its exceptions tagged under `tag_field`.
    pub(crate) fn of(plan: &'a crate::plan::compile::Plan, tag_field: &str) -> Finished<'a> {
        let record = crate::plan::dictionary::record_type(plan, tag_field);
        Finished {
            plan,
            written: written_fields(&record),
            internal: internal_columns(plan),
        }
    }

    /// Row `row` of `batch`, which the plan ran over, whose document as sent to a destination reads as `object`.
    /// Returns the columns and the row under them.
    pub(crate) fn row(
        &self,
        batch: &Batch,
        row: usize,
        object: crate::io::RecordObject,
    ) -> (Vec<CaptureColumn>, CapturedRow) {
        let mut doc = Vec::new();
        let fields = (self.internal.iter())
            .map(|(_, slot)| {
                doc.clear();
                let ty = &self.plan.slot_layout[*slot];
                let written = crate::format::json::write_value(batch.peek(*slot), ty, row, &mut doc);
                tapped_value(written.then_some(&doc[..]))
            })
            .collect();
        finished_row(object, &self.written, &self.internal, fields)
    }
}

/// `sent`, a row as a capture at a destination shows it, with its `__destination` values in `DESTINATION_COLUMNS`
/// order after the rest.
pub(crate) fn place(
    sent: &mut (Vec<CaptureColumn>, CapturedRow),
    destination: [Option<String>; crate::heartbeat::DESTINATION_COLUMNS.len()],
) {
    for (name, value) in crate::heartbeat::DESTINATION_COLUMNS.iter().zip(destination) {
        sent.0.push(CaptureColumn {
            name: name.to_string(),
            ty: "str".to_string(),
        });
        sent.1
            .values
            .push(value.map_or(serde_json::Value::Null, serde_json::Value::String));
    }
}

/// One row a pipeline finished. `object` is the row's document, read under `written` (`written_fields`), and `fields`
/// holds the row's values of `internal` (`internal_columns`). Returns the columns and the row under them.
///
/// A document `written` does not describe is shown by its own keys, each a variant.
fn finished_row(
    object: crate::io::RecordObject,
    written: &[(Entry, DataType)],
    internal: &[(CaptureColumn, crate::core::id::SlotId)],
    fields: Vec<serde_json::Value>,
) -> (Vec<CaptureColumn>, CapturedRow) {
    let described = |key: &String| {
        written
            .iter()
            .any(|(entry, _)| entry.keys().first().is_none_or(|k| k == key))
    };
    let (mut columns, mut values): (Vec<_>, Vec<_>) = match !written.is_empty() && object.keys().all(described) {
        true => (record_columns(written).collect(), record_values(written, &object)),
        // A root key is a column's name as a path spells it, so a key holding a `.` stays one key.
        false => (object.into_iter())
            .map(|(key, value)| {
                let name = crate::plan::tree::spell(&key).into_owned();
                let ty = "variant".to_string();
                (CaptureColumn { name, ty }, value)
            })
            .unzip(),
    };
    columns.extend(internal.iter().map(|(c, _)| c.clone()));
    values.extend(fields);
    (
        columns,
        CapturedRow {
            values,
            failed: Vec::new(),
            worker: None,
        },
    )
}

/// A row a destination refused and keeps, as a capture at it shows it: [`EXCEPTION_MESSAGE`], then the row's document by
/// its own keys, then its `__destination` values. The route is not known past the transform thread, so it is left
/// null. A document that does not read as an object is shown as its text, under `_raw`.
pub(crate) fn held_row(record: &crate::io::OwnedRecord, why: &str) -> (Vec<CaptureColumn>, CapturedRow) {
    let object = serde_json::from_slice(&record.value)
        .unwrap_or_else(|_| crate::io::raw_object(String::from_utf8_lossy(&record.value)));
    let destination = [record.placement.clone(), record.doc_id.clone(), None, None];
    let mut sent = finished_row(object, &[], &[], Vec::new());
    place(&mut sent, destination);
    let (mut columns, mut row) = sent;
    columns.insert(
        0,
        CaptureColumn {
            name: EXCEPTION_MESSAGE.to_string(),
            ty: DataType::Str.spell(),
        },
    );
    row.values.insert(0, why.into());
    (columns, row)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::core::buffer::BufferPool;
    use crate::worker::capture::session::Admitted;
    use crate::worker::capture::session::tests::held;
    use crate::worker::capture::tests::with_room;

    use std::collections::HashSet;
    use std::sync::Arc;

    use crate::core::column::DataType;
    use crate::heartbeat::pasted_from;
    use crate::heartbeat::{CaptureReport, CapturedRow};
    use crate::plan::fields::SourceMeta;
    use crate::plan::tree::UNCLAIMED;
    use crate::worker::capture::session::Captures;
    use crate::worker::capture::tests::{
        at_destination, columns, first_row, invitation, object, record, records, refused, tap,
    };

    /// A session reports the fields of the newest Avro writer's schema its records were read with.
    #[test]
    fn a_session_reports_the_fields_of_the_avro_schema_it_read_with() {
        let writer = |text: &str| Arc::new(crate::io::avro::Parsed::new(text, &[]).unwrap());
        // A batch of one record, decoded as an Avro source's last payload was read with `writer`.
        let offer = |captures: &Captures, s: &Admitted, base: i64, writer: &Arc<crate::io::avro::Parsed>| {
            let records = records(base, &["one"]);
            let mut pool = BufferPool::new();
            let mut decoded = SourceMeta::KAFKA.decode(&records, Some(&["one"]), None, Some("orders"), &mut pool);
            decoded.writer = Some(writer.clone());
            captures.offer(s, &records, &SourceMeta::KAFKA, &decoded);
            decoded.batch.reclaim(&mut pool);
        };
        let a = writer(r#"{"type":"record","name":"A","fields":[{"name":"id","type":"long"}]}"#);
        let b = writer(r#"{"type":"record","name":"B","fields":[{"name":"n","type":"string"}]}"#);
        let names = |r: &CaptureReport| r.avro.iter().map(|f| f.name.clone()).collect::<Vec<_>>();
        let captures = Arc::new(with_room());
        let s1 = captures.admit(&[invitation("s1", 3, 1_000_000, 60)]).remove(0);

        offer(&captures, &s1, 0, &a);
        assert_eq!(names(&captures.reports("w1")[0]), ["id"]);
        assert!(captures.reports("w1").is_empty(), "nothing new");
        offer(&captures, &s1, 1, &a);
        assert_eq!(
            names(&captures.reports("w1")[0]),
            ["id"],
            "a report carries the fields it holds"
        );

        offer(&captures, &s1, 2, &b);
        assert!(!captures.open(&s1), "hit its match count");
        assert_eq!(names(&captures.reports("w1")[0]), ["n"], "the newest schema's");
    }

    /// A payload that did not read is captured with why, in its record's first field.
    #[test]
    fn a_payload_that_did_not_read_is_captured_with_why() {
        let meta = SourceMeta::KAFKA
            .decoding_avro(vec![("id".into(), DataType::I64)])
            .unwrap();
        let unread = records(0, &["\0\0\0\0\x09"]);

        let row = first_row(&meta, &unread);
        assert!(
            row.values[0].as_str().unwrap().contains("schema 9"),
            "{:?}",
            row.values[0]
        );
        assert_eq!(row.failed, [0]);
    }

    /// A captured record keeps everything its source set, whether a pipeline reads it or not.
    #[test]
    fn a_captured_record_keeps_its_source_fields() {
        let captures = Arc::new(with_room());
        captures.admit(&[invitation("s1", 10, 1_000_000, 60)]);
        let headers: &[(&str, &[u8])] = &[("trace", b"t1")];
        use crate::io::Meta;
        let at = [
            ("__source.topic", Meta::Str(b"orders")),
            ("__source.partition", Meta::I64(0)),
            ("__source.offset", Meta::I64(7)),
            ("__source.time", Meta::Time(1_700_000_000_250_000)),
        ];
        let recs = [crate::io::SourceRecord::with_fields(b"one", &at).with_headers(headers)];

        tap(&captures, &recs, &["one"]);

        let [batch] = &held(&captures, "s1")[..] else {
            panic!("one record, one batch");
        };
        let row: serde_json::Map<_, _> = batch
            .columns
            .iter()
            .map(|c| c.name.clone())
            .zip(batch.rows[0].values.clone())
            .collect();
        assert_eq!(
            serde_json::Value::Object(row),
            serde_json::json!({"_raw": "one", "__source.name": "orders", "__source.type": "kafka",
                "__source.topic": "orders", "__source.partition": 0, "__source.offset": 7,
                "__source.time": "2023-11-14T22:13:20.250000Z", "__source.headers": {"trace": "t1"},
                "__source.bytes": "b25l"})
        );
    }

    /// The admissions a held row was shown to keep only those still open: rows can be held for as long as a
    /// destination refuses them, and captures come and go.
    #[test]
    fn a_held_row_forgets_the_captures_that_ended() {
        let captures = Arc::new(with_room());
        captures.admit(&[at_destination("s1", "es", 10)]);
        let at = captures.at_destinations().remove(0);
        let mut shown = HashSet::from([at.admission + 100]);
        captures.offer_held_at("es", &mut shown, &[refused(1)], &["refused".to_string()]);
        assert_eq!(
            shown,
            HashSet::from([at.admission]),
            "the ended one is gone, the open one shown"
        );
    }

    /// A value a typed source could not read as its type is captured as it was read, and marked failed.
    #[test]
    fn a_value_that_failed_its_type_is_captured_as_read() {
        let meta = SourceMeta::KAFKA
            .declaring(vec![("id".into(), DataType::I64), ("name".into(), DataType::Str)])
            .unwrap();
        let object = |v: serde_json::Value| v.as_object().unwrap().clone();
        let none = crate::io::SourceFields::new();
        let stored = [object(serde_json::json!({"id": true, "name": "ann"}))];
        let records = meta.read_table(&pasted_from(&[(&stored[0], &none)])).unwrap();

        let row = first_row(&meta, &records);
        assert_eq!(&row.values[..2], [serde_json::json!(true), serde_json::json!("ann")]);
        assert_eq!(row.failed, [0]);
        assert_eq!(source_columns(&meta)[0].ty, "i64");
    }

    /// A value that failed its type is captured as itself, and the capture reads back as its source read it: the same
    /// record, and the same values failed.
    #[test]
    fn a_value_that_failed_its_type_reads_back_as_its_source_read_it() {
        use crate::io::values::{Value, chunk, json};
        let ints = || DataType::Array(Box::new(DataType::I64));
        let object = || json(br#"{"a":[2],"b":1}"#).unwrap();
        // An object that holds a time as an Avro record does, which no JSON text gives.
        let at_and_n = || {
            use crate::core::variant;
            let mut held = Vec::new();
            let open = variant::begin_object(&mut held);
            variant::put_key(&mut held, "at");
            variant::put_datetime(&mut held, 0);
            variant::put_key(&mut held, "n");
            variant::put_str(&mut held, "x");
            variant::end(&mut held, open, 2);
            Value::Json(variant::Encoded::check(&held).into())
        };
        let cases = [
            (
                ints(),
                Value::Array(vec![Value::Int(1), Value::Str("x".into())]),
                serde_json::json!([1, "x"]),
            ),
            (
                ints(),
                Value::Array(vec![json(b"{}").unwrap(), Value::Null, Value::Int(1)]),
                serde_json::json!([{}, null, 1]),
            ),
            (
                DataType::Array(Box::new(DataType::Struct(
                    [("at".to_string(), DataType::Str), ("n".to_string(), DataType::I64)].into(),
                    false,
                ))),
                Value::Array(vec![at_and_n()]),
                serde_json::json!([{"at": "1970-01-01T00:00:00.000000Z", "n": "x"}]),
            ),
            (ints(), Value::Str("x".into()), serde_json::json!("x")),
            (DataType::I64, Value::Str("x".into()), serde_json::json!("x")),
            (DataType::I64, Value::Bool(true), serde_json::json!(true)),
            (DataType::Bool, Value::Int(7), serde_json::json!(7)),
            (
                DataType::I64,
                Value::Float(f64::NAN),
                serde_json::json!({"float": "NaN"}),
            ),
            (DataType::I64, object(), serde_json::json!({"a": [2], "b": 1})),
            (
                DataType::Bool,
                Value::Time(0),
                serde_json::json!("1970-01-01T00:00:00.000000Z"),
            ),
        ];
        for (ty, sent, cell) in cases {
            let fields = vec![("v".to_string(), ty)];
            let meta = SourceMeta::KAFKA.declaring(fields.clone()).unwrap();
            let live = chunk(&fields, vec![vec![sent.clone()]]).into_records();
            let row = first_row(&meta, &live);
            assert_eq!((&row.values[0], &row.failed[..]), (&cell, &[0][..]), "{sent:?}");

            let captured = crate::heartbeat::CaptureBatch {
                columns: source_columns(&meta),
                rows: vec![row],
            };
            let read = meta.read_table(&captured).unwrap();
            assert_eq!(meta.record_object(&read[0]), meta.record_object(&live[0]), "{sent:?}");
            assert_eq!(read[0].chunk.failed(), live[0].chunk.failed(), "{sent:?}");
        }
    }

    /// A value nested deeper than `serde_json` reads is captured as its text, and is still failed when read back.
    #[test]
    fn a_failed_value_nested_too_deep_for_json_is_captured_as_text() {
        use crate::io::values::{Value, chunk};
        let deep = (0..200).fold(Value::Int(1), |held, _| Value::Array(vec![held]));
        let fields = vec![("v".to_string(), DataType::I64)];
        let meta = SourceMeta::KAFKA.declaring(fields.clone()).unwrap();
        let live = chunk(&fields, vec![vec![deep]]).into_records();
        let row = first_row(&meta, &live);
        let text = format!("{}1{}", "[".repeat(200), "]".repeat(200));
        assert_eq!((&row.values[0], &row.failed[..]), (&text.into(), &[0][..]));
        let captured = crate::heartbeat::CaptureBatch {
            columns: source_columns(&meta),
            rows: vec![row],
        };
        let read = meta.read_table(&captured).unwrap();
        assert_eq!(read[0].chunk.failed().len(), 1);
        assert!(meta.record_object(&read[0]).is_empty());
    }

    /// A sample saved by an earlier release holds each failed value as text, and still loads: the value is failed, and
    /// null, though its text would convert.
    #[test]
    fn a_sample_that_holds_a_failed_value_as_text_still_loads() {
        for (ty, text, read_as) in [
            ("i64", "7", serde_json::json!({})),
            ("i64", r#"{"bool":true}"#, serde_json::json!({})),
            ("str", r#"{"a":1}"#, serde_json::json!({})),
            ("array<i64>", r#"[1,"x"]"#, serde_json::json!({"v": [null]})),
            ("bytes", "true", serde_json::json!({})),
        ] {
            let sample = crate::heartbeat::CaptureBatch {
                columns: columns(&[("v", ty)]),
                rows: vec![CapturedRow {
                    values: vec![text.into()],
                    failed: vec![0],
                    worker: None,
                }],
            };
            let meta = SourceMeta::of_columns(&sample.columns).unwrap();
            let read = meta.read_table(&sample).unwrap();
            assert_eq!(meta.record_object(&read[0]), object(read_as), "{text} as {ty}");
            assert_eq!(read[0].chunk.failed().len(), 1, "{text} as {ty}");
        }
    }

    /// A source that declares an object is captured by its leaves, an open object's other keys as one column, and the
    /// capture saved as a sample reads back as the record it was.
    #[test]
    fn a_declared_object_is_captured_by_its_leaves_and_reads_back() {
        let home = DataType::Struct([("city".into(), DataType::Str)].into(), true);
        let meta = SourceMeta::KAFKA
            .declaring(vec![("id".into(), DataType::I64), ("home".into(), home)])
            .unwrap();
        let object = |v: serde_json::Value| v.as_object().unwrap().clone();
        let none = crate::io::SourceFields::new();
        let stored = object(serde_json::json!({"id": 1, "home": {"city": "Oslo", "zip": "0150"}}));
        let records = meta.read_table(&pasted_from(&[(&stored, &none)])).unwrap();

        let captured: Vec<_> = (source_columns(&meta).into_iter())
            .filter(|c| !c.name.starts_with("__"))
            .collect();
        assert_eq!(
            captured,
            columns(&[("id", "i64"), ("home.city", "str"), ("home....", "{...}")])
        );
        let row = first_row(&meta, &records);
        assert_eq!(
            row.values[..3],
            [
                serde_json::json!(1),
                serde_json::json!("Oslo"),
                serde_json::json!({"zip": "0150"})
            ]
        );

        let sample = SourceMeta::of_columns(&captured).unwrap();
        assert_eq!(sample.record(), meta.record());
        let read = sample.read_table(&pasted_from(&[(&stored, &none)])).unwrap();
        assert_eq!(sample.record_object(&read[0]), stored);
    }

    /// Two routes into one destination: one declares `id`, the other passes it through undeclared. A sample of both
    /// holds a column for each, and a row reads its `id` from whichever its route filled.
    #[test]
    fn a_row_reads_a_field_from_its_unclaimed_fields_where_its_batch_had_no_column() {
        let batch = |spelled: &[(&str, &str)], value: serde_json::Value| crate::heartbeat::CaptureBatch {
            columns: columns(spelled),
            rows: vec![CapturedRow {
                values: vec![value],
                failed: Vec::new(),
                worker: None,
            }],
        };
        let declared = batch(&[("id", "i64")], serde_json::json!(7));
        let passed = batch(&[(UNCLAIMED, "{...}")], serde_json::json!({"id": 1, "x": 2}));
        let table = crate::config_file::sample_table(&[declared, passed]);
        let sample = SourceMeta::of_columns(&table.columns).unwrap();
        let read = sample.read_table(&table).unwrap();
        assert_eq!(sample.record_object(&read[0]), object(serde_json::json!({"id": 7})));
        assert_eq!(
            sample.record_object(&read[1]),
            object(serde_json::json!({"id": 1, "x": 2}))
        );
    }

    /// A finished row is shown under the fields its pipeline writes, typed as declared, then where the destination
    /// files it and the route that made it.
    #[test]
    fn a_sent_row_is_its_pipeline_s_fields_then_its_destination_s() {
        let (columns, row) = sent(serde_json::json!({"a": 1}), &[("a", "i64")], "audit");
        let mut expected = vec!["a"];
        expected.extend(crate::heartbeat::DESTINATION_COLUMNS);
        assert_eq!(columns.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(), expected);
        assert_eq!(columns[0].ty, "i64", "typed as its route writes it");
        assert_eq!(
            row.values,
            [
                serde_json::json!(1),
                serde_json::json!("orders-2026"),
                serde_json::json!("d1"),
                serde_json::json!("audit"),
                serde_json::json!("audit name"),
            ]
        );
    }

    /// An open record's keys its pipeline does not declare go in one column, as one object.
    #[test]
    fn an_open_record_s_unclaimed_keys_are_one_column() {
        let written = written_fields(&DataType::Struct([("b".to_string(), DataType::Str)].into(), true));
        let row = |v: serde_json::Value| finished_row(object(v), &written, &[], Vec::new()).1;
        assert_eq!(
            row(serde_json::json!({"b": "x", "c": true})).values,
            [serde_json::json!("x"), serde_json::json!({"c": true})]
        );
        let none = row(serde_json::json!({"b": "x"}));
        assert_eq!(none.values[1], serde_json::Value::Null, "nothing unclaimed is null");
    }

    /// A document that is not what its route declares is shown by its own keys, not cut to the route's.
    #[test]
    fn a_document_its_route_does_not_describe_shows_its_own_keys() {
        let (columns, _) = sent(serde_json::json!({"a": 1, "z": 2}), &[("a", "i64")], "logs");
        assert_eq!(
            columns[..2].iter().map(|c| c.name.as_str()).collect::<Vec<_>>(),
            ["a", "z"]
        );
        assert_eq!(columns[1].ty, "variant");
        let (columns, _) = sent(serde_json::json!({"a.b": 1}), &[], "logs");
        assert_eq!(columns[0].name, r#"["a.b"]"#, "a key with a `.` is one key");
    }

    /// A pipeline's record is written as a source's is declared: each leaf a column, an open object's unclaimed
    /// fields one more, and an object written with nothing in it holds whatever keys it has.
    #[test]
    fn a_written_record_is_its_leaves_and_each_open_object_s_unclaimed_fields() {
        let user = DataType::Struct([("name".into(), DataType::Str)].into(), true);
        let fields = std::collections::BTreeMap::from([
            ("a".into(), DataType::I64),
            ("user".into(), user),
            ("made".into(), DataType::Struct(Default::default(), false)),
            ("x.y".into(), DataType::Str),
        ]);
        let written = DataType::Struct(fields.clone(), false);
        let names =
            |record: &DataType| -> Vec<String> { record_columns(&written_fields(record)).map(|c| c.name).collect() };
        assert_eq!(
            names(&written),
            ["a", "made....", "user.name", "user....", r#"["x.y"]"#]
        );
        let open = DataType::Struct(fields.clone(), true);
        assert_eq!(names(&open).last().map(String::as_str), Some(UNCLAIMED));
        assert!(written_fields(&DataType::Variant).is_empty());

        let doc = serde_json::json!({"a": 1, "user": {"name": "ann", "age": 3}, "made": {"k": true}, "x.y": "z"});
        let (columns, row) = finished_row(object(doc), &written_fields(&written), &[], Vec::new());
        assert_eq!(columns.len(), 5);
        assert_eq!(
            row.values,
            [
                serde_json::json!(1),
                serde_json::json!({"k": true}),
                "ann".into(),
                serde_json::json!({"age": 3}),
                "z".into()
            ]
        );
    }

    /// `object` as a capture at a destination shows it, under `written`, placed and identified, made by `route`.
    pub(crate) fn sent(
        v: serde_json::Value,
        written: &[(&str, &str)],
        route: &str,
    ) -> (Vec<CaptureColumn>, CapturedRow) {
        let destination = [
            Some("orders-2026".to_string()),
            Some("d1".to_string()),
            Some(route.to_string()),
            Some(format!("{route} name")),
        ];
        let mut sent = finished_row(object(v), &written_fields(&record(written)), &[], Vec::new());
        place(&mut sent, destination);
        sent
    }
}

use std::sync::Arc;

use apache_avro::Schema;
use apache_avro::types::Value as Avro;
use apache_avro::writer::datum::GenericDatumWriter;
use arrow_schema::{DataType as Arrow, Field};

use std::collections::HashMap;

use super::*;
use crate::io::object_source::Stop;
use crate::io::settings::{SchemaRegistry, SecretRef};
use crate::io::{RecordChunk, SourceRecord};
use crate::plan::config::OtherKeys;
use crate::plan::fields::SourceMeta;

/// The integration tests' fake registry.
#[allow(dead_code)]
#[path = "../../../tests/harness/registry.rs"]
mod fake;
use fake::Registry as Fake;

fn registry(url: &str) -> SchemaRegistry {
    SchemaRegistry {
        url: url.to_string(),
        basic: None,
    }
}

/// Avro written with `url`'s registry, the other keys in one column named `rest`.
fn written_to(url: &str) -> AvroWrite {
    AvroWrite {
        registry: registry(url),
        other_keys: OtherKeys::default(),
    }
}

/// A reader of `fields`, from `url`.
fn reader(url: &str, fields: &[(&str, DataType)]) -> (AvroReader, SourceMeta) {
    let meta = SourceMeta::KAFKA
        .declaring(fields.iter().map(|(n, t)| (n.to_string(), t.clone())).collect())
        .unwrap();
    let config = AvroRead {
        registry: Some(registry(url)),
        meta: meta.clone(),
        writers: Default::default(),
    };
    (AvroReader::new(&config, None, &HeldSecrets::default()).unwrap(), meta)
}

/// `payloads` decoded into `meta`'s record with the schemas `reader` asked for, as transform decodes them.
fn read(reader: &AvroReader, meta: &SourceMeta, payloads: &[Vec<u8>]) -> Read {
    let mut pool = crate::core::buffer::BufferPool::new();
    decode(
        meta.record(),
        &reader.writers,
        std::iter::empty(),
        payloads.iter().map(Vec::as_slice),
        &mut pool,
    )
}

/// `value` written with `schema`, framed as `id`.
fn written(id: SchemaId, schema: &Schema, value: Avro) -> Vec<u8> {
    let bytes = GenericDatumWriter::builder(schema)
        .build()
        .unwrap()
        .write_value_to_vec(value)
        .unwrap();
    frame(id, &bytes)
}

/// Each record `read` decoded, as the document a pipeline with no steps writes for it.
fn rows(meta: &SourceMeta, read: Read) -> Vec<serde_json::Value> {
    let chunk = Arc::new(RecordChunk::new(read.columns, read.failed));
    (0..chunk.len() as u32)
        .map(|row| SourceRecord {
            chunk: chunk.clone(),
            row,
            offset: 0,
            partition: 0,
            topic: Arc::from("t"),
            headers: None,
        })
        .map(|r| serde_json::from_slice(&meta.record_json(&r)).unwrap())
        .collect()
}

#[test]
fn a_framed_payload_is_its_id_and_its_value() {
    assert_eq!(
        unframe(&frame(SchemaId::new(258), b"abc")),
        Ok((SchemaId::new(258), &b"abc"[..]))
    );
    assert!(unframe(b"").unwrap_err().contains("empty"));
    assert!(unframe(b"\x01\0\0\0\x01x").unwrap_err().contains("0x01"));
    assert!(unframe(b"\0\0\0").unwrap_err().contains("3 bytes"));
}

/// The text of the decimal whose unscaled value is `unscaled` (two's complement, big-endian) over ten to the `scale`,
/// with up to `precision` digits.
fn text(unscaled: &[u8], precision: usize, scale: usize) -> Result<String, String> {
    decimal(num_bigint::BigInt::from_signed_bytes_be(unscaled), precision, scale)
}

#[test]
fn a_decimal_reads_exactly() {
    assert_eq!(text(&[0x01, 0x00], 3, 2).unwrap(), "2.56");
    assert_eq!(text(&[0xff], 1, 0).unwrap(), "-1");
    assert_eq!(text(&[0xff], 3, 3).unwrap(), "-0.001");
    assert_eq!(text(&[], 1, 0).unwrap(), "0");
    assert_eq!(text(&[0x00], 2, 2).unwrap(), "0.00");
    assert_eq!(text(&[0x05], 1, 3).unwrap(), "0.005");
    assert_eq!(text(&[0x30, 0x39], 5, 5).unwrap(), "0.12345");
    // 2^64, past any machine integer.
    let two_to_the_64 = [0x01, 0, 0, 0, 0, 0, 0, 0, 0];
    assert_eq!(text(&two_to_the_64, 20, 1).unwrap(), "1844674407370955161.6");
}

/// A decimal of more digits than its precision is refused as its digits, and one too long to spell is refused as its
/// size without spelling it.
#[test]
fn a_decimal_past_its_precision_is_refused() {
    assert_eq!(text(&[0x30, 0x39], 4, 2).unwrap_err(), "123.45");
    assert_eq!(text(&[0x30, 0x39], 5, 2).unwrap(), "123.45");
    assert_eq!(text(&[0xcf, 0xc7], 4, 0).unwrap_err(), "-12345");
    let long = vec![0x7f; 1 << 20];
    assert_eq!(text(&long, MAX_PRECISION, 0).unwrap_err(), "a decimal of 8388607 bits");
}

#[test]
fn a_decimal_schema_past_the_most_digits_is_refused() {
    let of =
        |precision: usize| format!(r#"{{"type":"bytes","logicalType":"decimal","precision":{precision},"scale":2}}"#);
    assert!(Parsed::new(&of(MAX_PRECISION), &[]).is_ok());
    let past = of(MAX_PRECISION + 1);
    assert!(Parsed::new(&past, &[]).err().unwrap().contains("precision 1001"));
    let record = format!(
        r#"{{"type":"record","name":"R","fields":[{{"name":"p","type":["null",{{"type":"array","items":{{"type":"map","values":{past}}}}}]}}]}}"#
    );
    assert!(
        Parsed::new(&record, &[]).err().unwrap().contains("precision 1001"),
        "found at any depth"
    );
    let referenced = format!(r#"{{"type":"record","name":"x.A","fields":[{{"name":"p","type":{past}}}]}}"#);
    let using = r#"{"type":"record","name":"R","fields":[{"name":"a","type":"x.A"}]}"#;
    assert!(
        Parsed::new(using, &[referenced])
            .err()
            .unwrap()
            .contains("precision 1001"),
        "and in what it references"
    );
}

/// A decoded decimal past its precision is its field's failed value, and the row's other fields read.
#[test]
fn a_decimal_past_its_precision_fails_its_field() {
    let fake = Fake::default();
    let schema = r#"{"type":"record","name":"R","fields":[
        {"name":"price","type":{"type":"bytes","logicalType":"decimal","precision":4,"scale":2}},
        {"name":"id","type":"long"}]}"#;
    let id = fake.hold("r-value", schema, serde_json::json!([]));
    let (mut reader, meta) = reader(&fake.serve(), &[("price", DataType::Str), ("id", DataType::I64)]);
    reader.ask(id).unwrap();
    // By hand: a writer may hold a decimal to its precision. Two bytes of unscaled value, then 7.
    let price = |unscaled: [u8; 2]| frame(id, &[&[0x04][..], &unscaled, &[0x0e]].concat());
    let read = read(&reader, &meta, &[price([0x04, 0xd2]), price([0x30, 0x39])]);
    assert!(read.unread.is_empty());
    assert_eq!(read.failed, [(1, 0, "123.45".to_string())]);
    assert_eq!(
        rows(&meta, read),
        [
            serde_json::json!({"price": "12.34", "id": 7}),
            serde_json::json!({"id": 7})
        ]
    );
}

#[test]
fn a_name_avro_refuses_is_refused() {
    assert_eq!(refuse_name("_a1"), None);
    assert!(refuse_name("1a").is_some());
    assert!(refuse_name("a-b").is_some());
    assert!(refuse_name("").is_some());
}

#[test]
fn a_payload_reads_into_the_declared_fields_by_name() {
    let fake = Fake::default();
    let address = r#"{"type":"record","name":"Address","namespace":"x","fields":[{"name":"city","type":"string"}]}"#;
    fake.hold("address", address, serde_json::json!([]));
    let row = r#"{"type":"record","name":"Row","namespace":"x","fields":[
        {"name":"id","type":"long"},
        {"name":"home","type":["null","x.Address"]},
        {"name":"at","type":{"type":"long","logicalType":"timestamp-millis"}},
        {"name":"day","type":{"type":"int","logicalType":"date"}},
        {"name":"price","type":{"type":"bytes","logicalType":"decimal","precision":9,"scale":2}},
        {"name":"kind","type":{"type":"enum","name":"Kind","symbols":["A","B"]}},
        {"name":"labels","type":{"type":"map","values":"long"}},
        {"name":"tags","type":{"type":"array","items":"string"}},
        {"name":"extra","type":"string"}
    ]}"#;
    let id = fake.hold(
        "row-value",
        row,
        serde_json::json!([{ "name": "x.Address", "subject": "address", "version": 1 }]),
    );
    let url = fake.serve();
    let (mut reader, meta) = reader(
        &url,
        &[
            ("id", DataType::I64),
            ("home.city", DataType::Str),
            ("at", DataType::DateTime),
            ("day", DataType::DateTime),
            ("price", DataType::Str),
            ("kind", DataType::Str),
            ("labels", DataType::Variant),
            ("tags", DataType::Array(Box::new(DataType::Str))),
            ("absent", DataType::Str),
        ],
    );
    let parsed = Parsed::new(row, &[address.to_string()]).unwrap();
    let value = Avro::Record(vec![
        ("id".into(), Avro::Long(5)),
        (
            "home".into(),
            Avro::Union(
                1,
                Box::new(Avro::Record(vec![("city".into(), Avro::String("Oslo".into()))])),
            ),
        ),
        ("at".into(), Avro::TimestampMillis(1_000)),
        ("day".into(), Avro::Date(1)),
        (
            "price".into(),
            Avro::Decimal(apache_avro::Decimal::from(vec![0x04, 0xd2])),
        ),
        ("kind".into(), Avro::Enum(1, "B".into())),
        (
            "labels".into(),
            Avro::Map([("b".to_string(), Avro::Long(2)), ("a".to_string(), Avro::Long(1))].into()),
        ),
        ("tags".into(), Avro::Array(vec![Avro::String("p".into())])),
        ("extra".into(), Avro::String("kept nowhere".into())),
    ]);
    let resolved = parsed.resolved().unwrap();
    let bytes = GenericDatumWriter::builder(&parsed.schema)
        .resolved_schemata(resolved)
        .build()
        .unwrap()
        .write_value_to_vec(value)
        .unwrap();
    let payload = frame(id, &bytes);
    assert_eq!(Known::default().unasked(&reader.writers, &payload), Some(id));
    reader.ask(id).unwrap();
    assert_eq!(Known::default().unasked(&reader.writers, &payload), None);
    assert_eq!(
        rows(&meta, read(&reader, &meta, &[payload])),
        vec![serde_json::json!({
            "id": 5,
            "home": { "city": "Oslo" },
            "at": "1970-01-01T00:00:01.000000Z",
            "day": "1970-01-02T00:00:00.000000Z",
            "price": "12.34",
            "kind": "B",
            "labels": { "a": 1, "b": 2 },
            "tags": ["p"],
        })]
    );
}

#[test]
fn a_payload_that_does_not_read_is_a_row_of_nulls_with_the_reason() {
    let fake = Fake::default();
    let schema = r#"{"type":"record","name":"R","fields":[{"name":"id","type":"string"}]}"#;
    let id = fake.hold("r-value", schema, serde_json::json!([]));
    let not_a_record = fake.hold("s-value", r#""long""#, serde_json::json!([]));
    let url = fake.serve();
    let (mut reader, meta) = reader(&url, &[("id", DataType::I64)]);
    reader.ask(id).unwrap();
    reader.ask(not_a_record).unwrap();
    reader.ask(SchemaId::new(99)).unwrap();
    let parsed = Schema::parse_str(schema).unwrap();
    let payloads = [
        written(
            id,
            &parsed,
            Avro::Record(vec![("id".into(), Avro::String("seven".into()))]),
        ),
        b"{\"id\":1}".to_vec(),
        frame(SchemaId::new(99), b"\x02"),
        written(not_a_record, &Schema::Long, Avro::Long(1)),
        frame(id, b"\x02a\x00"),
        frame(id, b"\x7f"),
    ];
    let read = read(&reader, &meta, &payloads);
    let unread = |row: u32| read.unread.iter().find(|(r, _)| *r == row).map(|(_, why)| why.as_str());
    assert_eq!(unread(0), None);
    assert_eq!(read.failed, [(0, 0, "seven".to_string())], "not its field's type");
    assert!(unread(1).unwrap().contains("0x7b"));
    assert!(unread(2).unwrap().contains("Schema not found"), "{:?}", unread(2));
    assert!(unread(3).unwrap().contains("no record"));
    assert!(unread(4).unwrap().contains("1 bytes after it"));
    assert!(unread(5).unwrap().contains("does not read"));
    assert_eq!(rows(&meta, read)[1], serde_json::json!({}));
}

/// Refusals are kept up to `MAX_REFUSED`, then forgotten and asked again; schemas are kept, and known for good.
#[test]
fn refusals_past_the_most_kept_are_forgotten_and_schemas_kept() {
    let writers = Writers::default();
    let schema = SchemaId::new(1);
    writers.insert(schema, Ok(Arc::new(Parsed::new(r#""long""#, &[]).unwrap())));
    let refused = |n: u32| SchemaId::new(1_000 + n);
    let most = u32::try_from(MAX_REFUSED).unwrap();
    for n in 0..most {
        writers.insert(refused(n), Err("no such schema".into()));
    }
    let mut known = Known::default();
    let named = |id: SchemaId| frame(id, b"\x02");
    assert_eq!(known.unasked(&writers, &named(refused(0))), None, "refused, and kept");
    assert_eq!(known.unasked(&writers, &named(schema)), None);
    writers.insert(refused(most), Err("no such schema".into()));
    assert_eq!(
        known.unasked(&writers, &named(refused(0))),
        Some(refused(0)),
        "forgotten, so asked again"
    );
    assert_eq!(
        known.unasked(&writers, &named(refused(most))),
        None,
        "the newest is kept"
    );
    assert_eq!(known.unasked(&writers, &named(schema)), None, "a schema is kept");
    assert_eq!(writers.held.read().by_id.len(), 2);
}

#[test]
fn a_registry_that_does_not_answer_leaves_the_schema_unasked() {
    let fake = Fake::default();
    let id = fake.hold("r-value", r#""long""#, serde_json::json!([]));
    fake.fail(1);
    let (mut reader, _) = reader(&fake.serve(), &[("id", DataType::I64)]);
    let payload = frame(id, b"\x02");
    assert!(reader.ask(id).unwrap_err().message.contains("busy"));
    assert_eq!(Known::default().unasked(&reader.writers, &payload), Some(id));
    reader.ask(id).unwrap();
    assert_eq!(Known::default().unasked(&reader.writers, &payload), None);
}

#[test]
fn a_registry_password_signs_in_and_one_not_held_is_an_error() {
    let fake = Fake::default();
    let id = fake.hold("r-value", r#""long""#, serde_json::json!([]));
    let mut config = registry(&format!("{}/", fake.serve()));
    config.basic = Some((
        "u".into(),
        SecretRef::LeaderStored {
            name: "registry".into(),
            version: 1,
        },
    ));
    let mut secrets = HeldSecrets::default();
    assert!(Registry::new(&config, None, &secrets).is_err(), "a password not held");
    secrets.set_stored([("registry".to_string(), 1, "p".to_string())]);
    Registry::new(&config, None, &secrets).unwrap().schema(id).unwrap();
    let seen = fake.seen();
    assert_eq!(
        seen,
        vec![(format!("GET /schemas/ids/{id} HTTP/1.1"), Some("Basic dTpw".into()))]
    );
}

/// One route's record, `{id: i64, ok: bool, who: {name: str}}`.
fn records() -> Records {
    let who = DataType::Struct(vec![("name".into(), DataType::Str)], false);
    let record = DataType::Struct(
        vec![
            ("id".into(), DataType::I64),
            ("ok".into(), DataType::Bool),
            ("who".into(), who),
        ],
        false,
    );
    HashMap::from([(RecordOf::Route(0), record)])
}

/// `json`, a row of `records`' route, in Avro's binary encoding, as transform writes it.
fn value(json: &str) -> Vec<u8> {
    let schema = row::RowSchema::of(&records()[&RecordOf::Route(0)], &OtherKeys::default()).unwrap();
    let variant = crate::format::row_value::variant_of(json);
    schema
        .write(crate::format::row_value::RowValue::Variant(variant.get()), 0)
        .unwrap()
}

/// `value`, a row of the record type `of`, framed for `topic` as the Kafka destination frames it.
fn framed(writer: &mut AvroWriter, topic: &str, of: RecordOf, value: &[u8]) -> Result<Vec<u8>, String> {
    let (at, row) = writer.encoded(Some(of), value)?;
    let row = row.into_owned();
    writer.register(topic, at).map_err(|e| e.to_string())?;
    writer.framed(topic, at, &row)
}

#[test]
fn a_row_written_reads_back_as_it_was() {
    let fake = Fake::default();
    let url = fake.serve();
    let mut writer = AvroWriter::new(&written_to(&url), None, &HeldSecrets::default(), Some(&records())).unwrap();
    let payloads: Vec<Vec<u8>> = [r#"{"id":1,"ok":true,"who":{"name":"ann"}}"#, "{}"]
        .iter()
        .map(|json| framed(&mut writer, "t", RecordOf::Route(0), &value(json)).unwrap())
        .collect();
    {
        let schemas = fake.schemas();
        assert_eq!(fake.seen().len(), 1, "registered once");
        assert_eq!(schemas[0].0, "t-value");
        assert!(
            schemas[0].1.contains("\"default\":null"),
            "as written, not in canonical form"
        );
    }
    let (mut reader, meta) = reader(
        &url,
        &[
            ("id", DataType::I64),
            ("ok", DataType::Bool),
            ("who.name", DataType::Str),
        ],
    );
    reader.ask(SchemaId::new(1)).unwrap();
    assert_eq!(
        rows(&meta, read(&reader, &meta, &payloads)),
        vec![
            serde_json::json!({ "id": 1, "ok": true, "who": { "name": "ann" } }),
            serde_json::json!({}),
        ]
    );
}

/// Under `each`, a row that brings a key not seen before registers the record widened by it, and a key Avro cannot
/// name refuses its row and widens nothing.
#[test]
fn a_new_key_registers_a_wider_schema_and_one_avro_cannot_name_refuses_its_row() {
    let fake = Fake::default();
    let url = fake.serve();
    let config = AvroWrite {
        other_keys: OtherKeys::Each,
        ..written_to(&url)
    };
    let open = DataType::Struct(vec![("id".into(), DataType::I64)], true);
    let records: Records = HashMap::from([(RecordOf::Route(0), open)]);
    let mut writer = AvroWriter::new(&config, None, &HeldSecrets::default(), Some(&records)).unwrap();
    let row = |json: &str| crate::format::row_value::variant_of(json).get().bytes().to_vec();
    let payloads: Vec<Vec<u8>> = [r#"{"id":1}"#, r#"{"id":2,"k":5}"#, r#"{"id":3}"#]
        .iter()
        .map(|json| framed(&mut writer, "t", RecordOf::Route(0), &row(json)).unwrap())
        .collect();
    assert_eq!(fake.schemas().len(), 2, "the record, then the record widened by k");
    let why = framed(&mut writer, "t", RecordOf::Route(0), &row(r#"{"id":4,"a b":1}"#)).unwrap_err();
    assert!(why.contains("a b"), "{why}");
    assert!(framed(&mut writer, "t", RecordOf::Route(0), &row(r#"{"id":5}"#)).is_ok());
    assert_eq!(fake.schemas().len(), 2, "a refused key widens nothing");

    let (mut reader, meta) = reader(&url, &[("id", DataType::I64), ("k", DataType::Str)]);
    reader.ask(SchemaId::new(1)).unwrap();
    reader.ask(SchemaId::new(2)).unwrap();
    assert_eq!(
        rows(&meta, read(&reader, &meta, &payloads)),
        vec![
            serde_json::json!({ "id": 1 }),
            serde_json::json!({ "id": 2, "k": "5" }),
            serde_json::json!({ "id": 3 }),
        ]
    );
}

#[test]
fn a_schema_the_subject_refuses_refuses_its_rows_there() {
    let fake = Fake::default();
    fake.refuse("no-value");
    let url = fake.serve();
    let mut writer = AvroWriter::new(&written_to(&url), None, &HeldSecrets::default(), Some(&records())).unwrap();
    let row = value(r#"{"id":1}"#);
    assert!(
        framed(&mut writer, "no", RecordOf::Route(0), &row)
            .unwrap_err()
            .contains("incompatible")
    );
    assert!(framed(&mut writer, "yes", RecordOf::Route(0), &row).is_ok());
}

#[test]
fn a_registry_that_does_not_answer_a_registration_is_asked_again() {
    let fake = Fake::default();
    fake.fail(1);
    let url = fake.serve();
    let mut writer = AvroWriter::new(&written_to(&url), None, &HeldSecrets::default(), Some(&records())).unwrap();
    let (at, row) = writer
        .encoded(Some(RecordOf::Route(0)), &value("{}"))
        .map(|(at, row)| (at, row.into_owned()))
        .unwrap();
    assert!(writer.register("t", at).is_err());
    writer.register("t", at).unwrap();
    assert!(writer.framed("t", at, &row).is_ok());
}

/// Two routes of one record register it once; a route whose record Avro cannot write refuses its rows with why.
#[test]
fn routes_of_one_record_share_its_schema_and_one_avro_cannot_write_refuses_its_rows() {
    let fake = Fake::default();
    let url = fake.serve();
    let mut records = records();
    records.insert(RecordOf::Route(1), records[&RecordOf::Route(0)].clone());
    let source = RecordOf::Source(crate::core::id::SourceId::new(0));
    records.insert(source, DataType::Struct(vec![("a b".into(), DataType::I64)], false));
    let mut writer = AvroWriter::new(&written_to(&url), None, &HeldSecrets::default(), Some(&records)).unwrap();
    for route in [RecordOf::Route(0), RecordOf::Route(1)] {
        assert!(framed(&mut writer, "t", route, &value("{}")).is_ok());
    }
    assert_eq!(fake.seen().len(), 1, "one schema, registered once");
    assert!(framed(&mut writer, "t", source, &[]).unwrap_err().contains("`a b`"));
    assert!(
        framed(&mut writer, "t", RecordOf::Route(7), &[])
            .unwrap_err()
            .contains("cannot be written as Avro")
    );
}

#[test]
fn a_field_avro_cannot_name_is_refused() {
    let arrow = ArrowSchema::new(vec![Field::new("a b", Arrow::Int64, true)]);
    assert!(schema_of(&arrow).unwrap_err().contains("`a b`"));
    let inner = Fields::from(vec![Field::new("x", Arrow::Int64, true)]);
    let outer = Fields::from(vec![Field::new("b", Arrow::Struct(inner.clone()), true)]);
    let arrow = ArrowSchema::new(vec![
        Field::new("a", Arrow::Struct(outer), true),
        Field::new("a_b", Arrow::Struct(inner), true),
    ]);
    // Two nested records whose names would be one are told apart.
    Schema::parse_str(&schema_of(&arrow).unwrap()).unwrap();
}

#[test]
fn an_open_record_keeps_the_top_level_fields_no_field_claims() {
    let fake = Fake::default();
    let schema = r#"{"type":"record","name":"R","fields":[
        {"name":"id","type":"long"},
        {"name":"home","type":{"type":"record","name":"Home","fields":[
            {"name":"city","type":"string"},{"name":"zip","type":"string"}]}},
        {"name":"extra","type":"string"},
        {"name":"gone","type":["null","long"]}
    ]}"#;
    let id = fake.hold("r-value", schema, serde_json::json!([]));
    let url = fake.serve();
    let meta = SourceMeta::KAFKA
        .declaring(vec![("id".into(), DataType::I64), ("home.city".into(), DataType::Str)])
        .unwrap()
        .opened();
    let config = AvroRead {
        registry: Some(registry(&url)),
        meta: meta.clone(),
        writers: Default::default(),
    };
    let mut reader = AvroReader::new(&config, None, &HeldSecrets::default()).unwrap();
    let value = Avro::Record(vec![
        ("id".into(), Avro::Long(1)),
        (
            "home".into(),
            Avro::Record(vec![
                ("city".into(), Avro::String("Oslo".into())),
                ("zip".into(), Avro::String("0150".into())),
            ]),
        ),
        ("extra".into(), Avro::String("kept".into())),
        ("gone".into(), Avro::Union(0, Box::new(Avro::Null))),
    ]);
    let payload = written(id, &Schema::parse_str(schema).unwrap(), value);
    reader.ask(id).unwrap();
    // `home` is declared, so closed below: its `zip` is no one's. A null field is no field.
    assert_eq!(
        rows(&meta, read(&reader, &meta, &[payload])),
        vec![serde_json::json!({ "id": 1, "home": { "city": "Oslo" }, "extra": "kept" })]
    );
}

/// A declared object reads as its leaves, from a record or from a map: an open one keeps the keys it declares no field
/// for, and a closed one leaves them.
#[test]
fn a_declared_object_reads_its_leaves_and_an_open_one_keeps_its_other_keys() {
    let fake = Fake::default();
    let schema = r#"{"type":"record","name":"R","fields":[
        {"name":"id","type":"long"},
        {"name":"home","type":{"type":"record","name":"Home","fields":[
            {"name":"city","type":"string"},{"name":"zip","type":"string"}]}},
        {"name":"labels","type":{"type":"map","values":"string"}},
        {"name":"limits","type":{"type":"map","values":"long"}}
    ]}"#;
    let id = fake.hold("r-value", schema, serde_json::json!([]));
    let object = |fields: &[(&str, DataType)], open| {
        DataType::Struct(fields.iter().map(|(n, t)| (n.to_string(), t.clone())).collect(), open)
    };
    let (mut reader, meta) = reader(
        &fake.serve(),
        &[
            ("id", DataType::I64),
            ("home", object(&[("city", DataType::Str)], true)),
            ("labels", object(&[("env", DataType::Str)], true)),
            ("limits", object(&[("cpu", DataType::I64)], false)),
        ],
    );
    let names: Vec<_> = meta.record().iter().map(|(entry, _)| entry.to_string()).collect();
    assert_eq!(
        names,
        ["id", "home.city", "home.*", "labels.env", "labels.*", "limits.cpu"]
    );
    let map = |entries: &[(&str, Avro)]| Avro::Map(entries.iter().map(|(k, v)| (k.to_string(), v.clone())).collect());
    let value = Avro::Record(vec![
        ("id".into(), Avro::Long(1)),
        (
            "home".into(),
            Avro::Record(vec![
                ("city".into(), Avro::String("Oslo".into())),
                ("zip".into(), Avro::String("0150".into())),
            ]),
        ),
        (
            "labels".into(),
            map(&[("env", Avro::String("prod".into())), ("team", Avro::String("a".into()))]),
        ),
        (
            "limits".into(),
            map(&[("cpu", Avro::Long(4)), ("memory", Avro::Long(8))]),
        ),
    ]);
    let payload = written(id, &Schema::parse_str(schema).unwrap(), value);
    reader.ask(id).unwrap();
    let read = read(&reader, &meta, &[payload]);
    assert_eq!(read.failed, []);
    assert_eq!(
        rows(&meta, read),
        vec![serde_json::json!({
            "id": 1,
            "home": { "city": "Oslo", "zip": "0150" },
            "labels": { "env": "prod", "team": "a" },
            "limits": { "cpu": 4 },
        })]
    );
}

/// `values` written to a container file by Avro's own writer, compressed with `codec`.
fn container_file(codec: apache_avro::Codec, values: &[i64]) -> Vec<u8> {
    let schema = Schema::parse_str(r#"{"type":"record","name":"R","fields":[{"name":"n","type":"long"}]}"#).unwrap();
    let mut writer = apache_avro::Writer::builder()
        .schema(&schema)
        .writer(Vec::new())
        .codec(codec)
        .build()
        .unwrap();
    for n in values {
        writer
            .append_value(Avro::Record(vec![("n".into(), Avro::Long(*n))]))
            .unwrap();
    }
    writer.into_inner().unwrap()
}

/// Every value of `file`, each as the long it holds, block by block.
fn container_values(file: &[u8]) -> Result<Vec<Vec<i64>>, String> {
    let mut input = file;
    let container = container::Container::open(&mut input)?;
    let reader = GenericDatumReader::builder(container.schema.schema()).build().unwrap();
    let mut blocks = Vec::new();
    while let Some(block) = container
        .block(&mut input, 1 << 20, &|_| Ok(()))
        .map_err(|e| e.to_string())?
    {
        let mut values = Vec::new();
        container
            .values(&block, |mut v| {
                match reader.read_value(&mut v).unwrap() {
                    Avro::Record(f) => match f[0].1 {
                        Avro::Long(n) => values.push(n),
                        _ => unreachable!(),
                    },
                    _ => unreachable!(),
                }
                Ok(())
            })
            .map_err(|e| e.to_string())?;
        blocks.push(values);
    }
    Ok(blocks)
}

#[test]
fn a_container_file_avro_writes_reads_value_by_value() {
    for codec in [
        apache_avro::Codec::Null,
        apache_avro::Codec::Deflate(Default::default()),
    ] {
        let file = container_file(codec, &[1, -2, 300]);
        assert_eq!(container_values(&file), Ok(vec![vec![1, -2, 300]]), "{codec:?}");
    }
    let empty = container_file(apache_avro::Codec::Null, &[]);
    assert_eq!(container_values(&empty), Ok(vec![]));
}

#[test]
fn a_container_block_takes_of_hold_what_it_holds_before_it_holds_it() {
    let values: Vec<i64> = (0..10_000).collect();
    for codec in [
        apache_avro::Codec::Null,
        apache_avro::Codec::Deflate(Default::default()),
        apache_avro::Codec::Snappy,
        apache_avro::Codec::Zstandard(Default::default()),
    ] {
        let file = container_file(codec, &values);
        let mut input = &file[..];
        let container = container::Container::open(&mut input).unwrap();
        let took = std::cell::Cell::new(0);
        let block = (container.block(&mut input, 1 << 20, &|bytes| {
            took.set(took.get() + bytes);
            Ok(())
        }))
        .unwrap()
        .unwrap();
        assert_eq!(took.get(), block.held + block.gone, "{codec:?}");
        assert!(block.held >= block.bytes() as u64, "{codec:?}");
        let mut input = &file[..];
        let container = container::Container::open(&mut input).unwrap();
        let refused = container.block(&mut input, 1 << 20, &|_| Err("full".into()));
        assert_eq!(refused.err(), Some("full".into()), "{codec:?}");
    }
}

#[test]
fn a_zstandard_block_holds_the_window_of_each_frame_before_it_decodes_it() {
    use std::io::Write;
    /// An Avro long, positive: zig-zag, then base-128 varint.
    fn long(out: &mut Vec<u8>, n: u64) {
        let mut z = n << 1;
        while z >= 0x80 {
            out.push(z as u8 | 0x80);
            z >>= 7;
        }
        out.push(z as u8);
    }
    // Each value a long of 0, one byte. The first frame states a small window, the second a larger one.
    let values = vec![0; 1 << 16];
    let mut data = zstd::bulk::compress(&values[..16], 3).unwrap();
    let mut later = zstd::stream::write::Encoder::new(Vec::new(), 1).unwrap();
    later.window_log(20).unwrap();
    later.write_all(&values[16..]).unwrap();
    data.extend(later.finish().unwrap());
    let sync = [3; 16];
    let mut file = container::header(r#""long""#, "zstandard", &[], &sync);
    long(&mut file, values.len() as u64);
    long(&mut file, data.len() as u64);
    file.extend_from_slice(&data);
    file.extend_from_slice(&sync);
    let mut input = &file[..];
    let container = container::Container::open(&mut input).unwrap();
    let took = std::cell::RefCell::new(Vec::new());
    let block = container
        .block(&mut input, 1 << 20, &|bytes| {
            took.borrow_mut().push(bytes);
            Ok(())
        })
        .unwrap()
        .unwrap();
    assert_eq!(block.count(), values.len());
    assert!(took.borrow().iter().sum::<u64>() >= 1 << 20, "{:?}", took.borrow());
    // A refused window is the hold's own stop, carried through the decoder, not a block that does not decompress.
    let mut input = &file[..];
    let container = container::Container::open(&mut input).unwrap();
    let refused = container.block(&mut input, 1 << 20, &|bytes| match bytes > 1 << 19 {
        true => Err(Stop::ReaderGone),
        false => Ok(()),
    });
    assert_eq!(refused.err(), Some(Stop::ReaderGone));
}

#[test]
fn a_deflate_decoder_holds_about_what_its_state_takes() {
    use std::io::{Read, Write};
    let data: Vec<u8> = (0..8u32 << 20).map(|i| (i % 251) as u8 ^ (i >> 13) as u8).collect();
    let mut deflate = flate2::write::DeflateEncoder::new(Vec::new(), flate2::Compression::new(6));
    deflate.write_all(&data).unwrap();
    let deflate = deflate.finish().unwrap();
    // Read as `Container::block` reads a block, into a buffer already allocated, so only the decoder's bytes are counted.
    let mut out = vec![0; 64 * 1024];
    let before = crate::core::buffer::allocated_bytes();
    let mut decoder = crate::io::gzip::Inflating::new(deflate.as_slice(), crate::io::gzip::Wrap::Raw);
    let mut most = 0;
    while decoder.read(&mut out).unwrap() > 0 {
        most = most.max(crate::core::buffer::allocated_bytes().saturating_sub(before));
    }
    let said = crate::io::gzip::INFLATE_STATE_BYTES;
    assert!(
        (said / 2..=said).contains(&most),
        "a deflate decoder held {most} bytes, INFLATE_STATE_BYTES says {said}"
    );
}

#[test]
fn a_compressed_block_longer_than_the_most_once_decompressed_is_refused() {
    for codec in [
        apache_avro::Codec::Deflate(Default::default()),
        apache_avro::Codec::Zstandard(Default::default()),
    ] {
        let file = container_file(codec, &[0; 10_000]);
        let read = |max: u64| {
            let mut input = &file[..];
            let container = container::Container::open(&mut input).unwrap();
            container
                .block(&mut input, max, &|_| Ok(()))
                .map(|block| block.unwrap().bytes())
        };
        // Each value a long of 0, one byte, so the block decompresses to 10,000 bytes.
        assert_eq!(read(10_000), Ok(10_000), "{codec:?}");
        assert!(
            read(9_999).err().unwrap().to_string().contains("more than 9999 bytes"),
            "{codec:?}"
        );
    }
}

#[test]
fn a_container_file_that_does_not_hold_is_refused() {
    let file = container_file(apache_avro::Codec::Null, &[1, 2]);
    assert!(container_values(b"Obj").unwrap_err().contains("too short"));
    assert!(container_values(b"PAR1....").unwrap_err().contains("no Avro file"));
    // The last 16 bytes are the block's sync marker.
    let mut moved = file.clone();
    let last = moved.len() - 1;
    moved[last] ^= 1;
    assert!(container_values(&moved).unwrap_err().contains("sync marker"));
    let cut = &file[..file.len() - 3];
    assert!(container_values(cut).unwrap_err().contains("ends early"));
    let mut input = &file[..];
    let header = container::Container::open(&mut input).unwrap();
    assert!(
        header
            .block(&mut input, 1, &|_| Ok(()))
            .err()
            .unwrap()
            .to_string()
            .contains("more than 1 bytes")
    );
}

#[test]
fn a_reference_that_references_reads() {
    let fake = Fake::default();
    let city = r#"{"type":"record","name":"City","namespace":"x","fields":[{"name":"name","type":"string"}]}"#;
    fake.hold("city", city, serde_json::json!([]));
    let address = r#"{"type":"record","name":"Address","namespace":"x","fields":[{"name":"city","type":"x.City"}]}"#;
    fake.hold(
        "address",
        address,
        serde_json::json!([{ "name": "x.City", "subject": "city", "version": 1 }]),
    );
    let row = r#"{"type":"record","name":"Row","namespace":"x","fields":[{"name":"home","type":"x.Address"}]}"#;
    let id = fake.hold(
        "row-value",
        row,
        serde_json::json!([{ "name": "x.Address", "subject": "address", "version": 1 }]),
    );
    let url = fake.serve();
    let (mut reader, meta) = reader(&url, &[("home.city.name", DataType::Str)]);
    let parsed = Parsed::new(row, &[city.to_string(), address.to_string()]).unwrap();
    let value = Avro::Record(vec![(
        "home".into(),
        Avro::Record(vec![(
            "city".into(),
            Avro::Record(vec![("name".into(), Avro::String("Oslo".into()))]),
        )]),
    )]);
    let bytes = GenericDatumWriter::builder(&parsed.schema)
        .resolved_schemata(parsed.resolved().unwrap())
        .build()
        .unwrap()
        .write_value_to_vec(value)
        .unwrap();
    let payload = frame(id, &bytes);
    reader.ask(id).unwrap();
    assert_eq!(
        rows(&meta, read(&reader, &meta, &[payload])),
        vec![serde_json::json!({ "home": { "city": { "name": "Oslo" } } })]
    );
}

#[test]
fn a_writer_schema_declares_its_leaves_as_they_read() {
    let address = r#"{"type":"record","name":"Address","namespace":"x","fields":[{"name":"city","type":"string"}]}"#;
    let row = r#"{"type":"record","name":"Row","namespace":"x","fields":[
        {"name":"id","type":"long"},
        {"name":"ok","type":["null","boolean"]},
        {"name":"home","type":["null","x.Address"]},
        {"name":"at","type":{"type":"long","logicalType":"timestamp-millis"}},
        {"name":"price","type":{"type":"bytes","logicalType":"decimal","precision":9,"scale":2}},
        {"name":"took","type":{"type":"int","logicalType":"time-millis"}},
        {"name":"raw","type":"bytes"},
        {"name":"labels","type":{"type":"map","values":"long"}},
        {"name":"tags","type":{"type":"array","items":"double"}},
        {"name":"grid","type":{"type":"array","items":{"type":"array","items":"long"}}},
        {"name":"either","type":["null","long","string"]}
    ]}"#;
    let parsed = Parsed::new(row, &[address.to_string()]).unwrap();
    let fields: Vec<(String, String, String)> = fields_of(&parsed)
        .into_iter()
        .map(|f| (f.name, f.avro_type, f.suggested))
        .collect();
    let want = [
        ("id", "long", "i64"),
        ("ok", "union[null, boolean]", "bool"),
        ("home.city", "string", "str"),
        ("at", "long (timestamp-millis)", "datetime"),
        ("price", "bytes (decimal)", "str"),
        ("took", "int (time-millis)", "duration"),
        ("raw", "bytes", "bytes"),
        ("labels", "map<long>", "variant"),
        ("tags", "array<double>", "array<f64>"),
        ("grid", "array<array<long>>", "array<array<i64>>"),
        ("either", "union[null, long, string]", "variant"),
    ];
    let want: Vec<(String, String, String)> = (want.iter())
        .map(|(n, a, s)| (n.to_string(), a.to_string(), s.to_string()))
        .collect();
    assert_eq!(fields, want);
    let declared = (fields.iter())
        .map(|(name, _, ty)| (name.clone(), crate::expr::parse::parse_type(ty).unwrap()))
        .collect();
    SourceMeta::KAFKA
        .declaring(declared)
        .expect("a source declares what the schema suggests");
}

#[test]
fn a_record_nested_in_itself_is_declared_whole() {
    let node = r#"{"type":"record","name":"Node","fields":[
        {"name":"v","type":"long"},
        {"name":"next","type":["null","Node"]}
    ]}"#;
    let fields: Vec<(String, String)> = (fields_of(&Parsed::new(node, &[]).unwrap()).into_iter())
        .map(|f| (f.name, f.suggested))
        .collect();
    assert_eq!(fields, [("v".into(), "i64".into()), ("next".into(), "variant".into())]);
}

#[test]
fn a_nest_is_followed_down_to_a_depth() {
    // Each record holds the next, all named apart, deeper than `fields_of` follows. Each is its own reference, as a
    // registry holds it: nested in one text, they would be deeper than JSON reads.
    let deepest = NESTED_RECORDS + 3;
    let record = |depth: usize, ty: &str| {
        format!(r#"{{"type":"record","name":"R{depth}","fields":[{{"name":"a","type":{ty}}}]}}"#)
    };
    let mut referenced = vec![record(deepest, r#""long""#)];
    for depth in (1..deepest).rev() {
        referenced.push(record(depth, &format!(r#""R{}""#, depth + 1)));
    }
    let fields = fields_of(&Parsed::new(&record(0, r#""R1""#), &referenced).unwrap());
    assert_eq!(fields.len(), 1);
    assert_eq!(fields[0].name.matches('a').count(), NESTED_RECORDS + 1);
    assert_eq!(fields[0].suggested, "variant");
}

#[test]
fn a_read_names_the_schema_its_last_payload_that_read_was_read_with() {
    let fake = Fake::default();
    let a = r#"{"type":"record","name":"A","fields":[{"name":"id","type":"long"}]}"#;
    let b = r#"{"type":"record","name":"B","fields":[{"name":"id","type":"long"},{"name":"n","type":"string"}]}"#;
    let ida = fake.hold("a", a, serde_json::json!([]));
    let idb = fake.hold("b", b, serde_json::json!([]));
    let url = fake.serve();
    let (mut reader, meta) = reader(&url, &[("id", DataType::I64)]);
    reader.ask(ida).unwrap();
    reader.ask(idb).unwrap();
    let (sa, sb) = (Schema::parse_str(a).unwrap(), Schema::parse_str(b).unwrap());
    let pa = written(ida, &sa, Avro::Record(vec![("id".into(), Avro::Long(1))]));
    let pb = written(
        idb,
        &sb,
        Avro::Record(vec![
            ("id".into(), Avro::Long(2)),
            ("n".into(), Avro::String("x".into())),
        ]),
    );
    let names = |payloads: &[Vec<u8>]| {
        let read = read(&reader, &meta, payloads);
        let mut pool = crate::core::buffer::BufferPool::new();
        read.columns.into_iter().for_each(|c| c.reclaim(&mut pool));
        let newest = read.newest.unwrap();
        fields_of(&newest)
            .into_iter()
            .map(|f| f.name)
            .collect::<Vec<_>>()
            .join(",")
    };
    assert_eq!(names(&[pa.clone(), pb.clone()]), "id,n");
    assert_eq!(
        names(&[pb, pa, b"not avro".to_vec()]),
        "id",
        "a row that does not read names no schema"
    );
}

/// An Avro block is compressed on its encoder's thread when it is taken, so its codec counts once for each encoder and
/// never for a file, however many are open.
#[test]
fn an_avro_codec_counts_once_for_each_encoder() {
    use crate::io::files::FileFormat;
    let record = DataType::Struct(vec![("a".into(), DataType::Str)], false);
    let format = super::container::AvroFormat::new(
        &[&record],
        &OtherKeys::default(),
        crate::io::settings::Compression::Zstd(3),
    )
    .unwrap();
    let codecs = format.codec_bytes();
    assert_eq!(codecs.file, 0);
    assert_eq!(
        codecs.encoder,
        crate::io::files::stream_codec_bytes(crate::io::settings::Compression::Zstd(3))
    );
    let partition = crate::io::files::Partition {
        part: 0,
        path: Vec::new(),
        values: Vec::new(),
    };
    assert_eq!(format.open(&partition).codec_bytes(), 0);
}

/// A payload's values are held to the budget as they are read: a long array of small items holds far more decoded
/// than its bytes, and a batch of them past the budget unwinds rather than overruns.
#[test]
fn decoding_is_held_to_the_budget() {
    let text = r#"{"type":"record","name":"R","fields":[{"name":"ns","type":{"type":"array","items":"long"}}]}"#;
    let id = SchemaId::new(1);
    let parsed = Arc::new(Parsed::new(text, &[]).unwrap());
    let longs = Avro::Array(vec![Avro::Long(0); 100_000]);
    let payload = written(
        id,
        &Schema::parse_str(text).unwrap(),
        Avro::Record(vec![("ns".into(), longs)]),
    );
    assert!(payload.len() < 200_000, "{} bytes", payload.len());
    let meta = SourceMeta::KAFKA
        .declaring(vec![("ns".to_string(), DataType::Variant)])
        .unwrap();
    let payloads = vec![payload; 4];
    let decoded = |budget| {
        let mut pool = crate::core::buffer::BufferPool::with_budget(budget);
        crate::core::buffer::catch_over_budget(|| {
            let read = decode(
                meta.record(),
                &Writers::default(),
                std::iter::once((id, parsed.clone())),
                payloads.iter().map(Vec::as_slice),
                &mut pool,
            );
            read.columns.into_iter().for_each(|c| c.reclaim(&mut pool));
        })
    };
    // The records' column fits in 8 MiB; the values read for it, held until it is built, do not.
    assert!(
        decoded(crate::core::buffer::MemoryBudget::new(8 << 20)).is_err(),
        "past the budget"
    );
    assert!(
        decoded(crate::core::buffer::MemoryBudget::new(1 << 30)).is_ok(),
        "within it"
    );
}

/// A decimal's text from its parts: `digits`, the unscaled magnitude's, over ten to the `scale`.
fn spelled_decimal(negative: bool, digits: &str, scale: usize) -> String {
    let padded = format!("{digits:0>width$}", width = scale + 1);
    let (whole, fraction) = padded.split_at(padded.len() - scale);
    let sign = if negative { "-" } else { "" };
    match scale {
        0 => format!("{sign}{whole}"),
        _ => format!("{sign}{whole}.{fraction}"),
    }
}

/// Decimals of each precision up to one past `MAX_PRECISION`, as bytes or as fixed, a field's own or nested in an
/// object, with values within, just past and far past their precision. A field's own decimal reads as its text within
/// its precision and fails past it. A nested one reads while it has at most `MAX_PRECISION` digits. One whose size
/// shows it far past fails its field with its size. A schema past `MAX_PRECISION` is refused.
#[test]
fn decimal_fuzz() {
    let mut cov = crate::fuzz::Coverage::new([
        "bytes",
        "fixed",
        "own",
        "nested",
        "within",
        "past",
        "farPast",
        "negative",
        "zero",
        "scale0",
        "scalePast",
        "schemaPast",
        "union",
    ]);
    crate::fuzz::run(1..401, |seed| {
        let mut rng = crate::fuzz::Rng::seeded(seed);
        let precision = match rng.below(4) {
            0 => {
                cov.reach("schemaPast");
                MAX_PRECISION + 1 + rng.below(100)
            }
            1 => MAX_PRECISION - rng.below(3),
            _ => 1 + rng.below(40),
        };
        let scale = rng.below(precision.min(50) + 1);
        if scale == 0 {
            cov.reach("scale0");
        }
        // How many digits the value has: within, just past or far past its precision.
        let (count, case) = match rng.below(5) {
            0 => (precision + 1 + rng.below(3), "past"),
            1 => (4 * precision + 10, "farPast"),
            _ => (rng.below(precision + 1), "within"),
        };
        cov.reach(case);
        let digits: String = match count {
            0 => {
                cov.reach("zero");
                "0".into()
            }
            // No leading zero: the first digit is 1 to 9.
            n => (0..n)
                .map(|i| if i == 0 { 1 + rng.below(9) } else { rng.below(10) })
                .map(|d| char::from(b'0' + d as u8))
                .collect(),
        };
        if digits.len() <= scale && digits != "0" {
            cov.reach("scalePast");
        }
        let negative = digits != "0" && rng.chance(2);
        if negative {
            cov.reach("negative");
        }
        let unscaled: num_bigint::BigInt = format!("{}{digits}", if negative { "-" } else { "" }).parse().unwrap();
        let mut bytes = unscaled.to_signed_bytes_be();
        let fixed = rng.chance(2);
        let inner = if fixed {
            cov.reach("fixed");
            let size = bytes.len() + rng.below(3);
            let fill = if negative { 0xff } else { 0 };
            bytes.splice(0..0, std::iter::repeat_n(fill, size - bytes.len()));
            format!(
                r#"{{"type":"fixed","name":"F","size":{size},"logicalType":"decimal","precision":{precision},"scale":{scale}}}"#
            )
        } else {
            cov.reach("bytes");
            format!(r#"{{"type":"bytes","logicalType":"decimal","precision":{precision},"scale":{scale}}}"#)
        };
        // An optional decimal, the usual shape, is the union's second branch.
        let optional = rng.chance(2);
        if optional {
            cov.reach("union");
        }
        let inner = if optional {
            format!(r#"["null",{inner}]"#)
        } else {
            inner
        };
        let nested = rng.chance(2);
        cov.reach(if nested { "nested" } else { "own" });
        let price = match nested {
            true => format!(r#"{{"type":"record","name":"O","fields":[{{"name":"price","type":{inner}}}]}}"#),
            false => inner,
        };
        let text = format!(
            r#"{{"type":"record","name":"R","fields":[{{"name":"id","type":"long"}},{{"name":"p","type":{price}}}]}}"#
        );
        let parsed = match Parsed::new(&text, &[]) {
            Err(why) if precision > MAX_PRECISION && why.contains("precision") => return Ok(()),
            Err(why) => return Err(format!("{text} refused: {why}")),
            Ok(_) if precision > MAX_PRECISION => return Err(format!("{text} read past the most digits")),
            Ok(parsed) => parsed,
        };
        // The record's id, 7, then for an optional decimal the union's branch 1 (0x02), then the decimal: bytes after
        // their length, fixed as they are.
        let mut payload = vec![0x0e];
        if optional {
            payload.push(0x02);
        }
        if !fixed {
            super::container::put_long(&mut payload, i64::try_from(bytes.len()).unwrap());
        }
        payload.extend_from_slice(&bytes);
        let id = SchemaId::new(1);
        let ty = if nested { DataType::Variant } else { DataType::Str };
        let meta = SourceMeta::KAFKA
            .declaring(vec![("id".into(), DataType::I64), ("p".into(), ty)])
            .unwrap();
        let mut pool = crate::core::buffer::BufferPool::new();
        let framed = frame(id, &payload);
        let read = decode(
            meta.record(),
            &Writers::default(),
            std::iter::once((id, Arc::new(parsed))),
            std::iter::once(framed.as_slice()),
            &mut pool,
        );
        if !read.unread.is_empty() {
            return Err(format!("{text}: did not read: {:?}", read.unread));
        }
        let spelled = spelled_decimal(negative, &digits, scale);
        let bits = unscaled.bits();
        // A field's own decimal is held to its precision, a nested one to `MAX_PRECISION`.
        let held_to = if nested { MAX_PRECISION } else { precision };
        let failed: Vec<String> = read.failed.iter().map(|(_, _, v)| v.clone()).collect();
        let row = rows(&meta, read).remove(0);
        if bits > 4 * held_to as u64 {
            if failed != [format!("a decimal of {bits} bits")] {
                return Err(format!("{text} {spelled}: failed {failed:?}, not by its size"));
            }
        } else if digits.len() > held_to {
            if failed != [spelled.clone()] {
                return Err(format!("{text} {spelled}: failed {failed:?}, not as its text"));
            }
        } else {
            let want = match nested {
                true => serde_json::json!({"id": 7, "p": {"price": spelled}}),
                false => serde_json::json!({"id": 7, "p": spelled}),
            };
            if !failed.is_empty() || row != want {
                return Err(format!("{text}: read {row} failing {failed:?}, not {want}"));
            }
        }
        Ok(())
    });
    cov.assert_complete();
}

/// A payload nested deeper than decoding allows is unread, with an error, on a thread with the least stack any smeltr
/// thread starts with; a shallow one reads there.
#[test]
fn a_value_nested_too_deep_is_unread() {
    let text = r#"{"type":"record","name":"Node","fields":[{"name":"next","type":["null","Node"]}]}"#;
    let id = SchemaId::new(1);
    let parsed = Arc::new(Parsed::new(text, &[]).unwrap());
    let meta = SourceMeta::KAFKA
        .declaring(vec![("next".to_string(), DataType::Variant)])
        .unwrap();
    let read = |depth: usize| {
        // Each level is the union's branch 1 (0x02); the last is branch 0, null.
        let mut body = vec![0x02; depth];
        body.push(0);
        let payload = frame(id, &body);
        let (meta, parsed) = (meta.clone(), parsed.clone());
        let decoded = move || {
            let mut pool = crate::core::buffer::BufferPool::new();
            let once = std::iter::once((id, parsed));
            let read = decode(
                meta.record(),
                &Writers::default(),
                once,
                std::iter::once(payload.as_slice()),
                &mut pool,
            );
            read.columns.into_iter().for_each(|c| c.reclaim(&mut pool));
            read.unread
        };
        std::thread::Builder::new()
            .stack_size(2 << 20)
            .spawn(decoded)
            .unwrap()
            .join()
            .unwrap()
    };
    let shallow = read(3);
    assert!(shallow.is_empty(), "{shallow:?}");
    let unread = read(100_000);
    assert!(unread[0].1.contains("an Avro value nested too deep"), "{unread:?}");
}

/// A value in a container file nested deeper than decoding allows is not read: the file fails with an error.
#[test]
fn a_container_value_nested_too_deep_does_not_read() {
    let text = r#"{"type":"record","name":"Node","fields":[{"name":"next","type":["null","Node"]}]}"#;
    let sync = [7; 16];
    let mut file = container::header(text, "null", &[], &sync);
    let mut value = vec![0x02; 100_000];
    value.push(0);
    container::put_long(&mut file, 1);
    container::put_long(&mut file, i64::try_from(value.len()).unwrap());
    file.extend_from_slice(&value);
    file.extend_from_slice(&sync);
    let values = move || container_values(&file);
    let read = std::thread::Builder::new()
        .stack_size(2 << 20)
        .spawn(values)
        .unwrap()
        .join()
        .unwrap();
    assert!(read.unwrap_err().contains("an Avro value nested too deep"));
}

/// A schema with a record that holds itself, directly or through other records, with no union, array or map between is
/// refused, since no value of it ends. A union, array or map between, and a record held twice, are kept.
#[test]
fn a_record_that_holds_itself_is_refused() {
    let refused = [
        r#"{"type":"record","name":"R","fields":[{"name":"r","type":"R"}]}"#,
        r#"{"type":"record","name":"A","fields":[{"name":"b","type":
            {"type":"record","name":"B","fields":[{"name":"a","type":"A"}]}}]}"#,
        r#"{"type":"record","name":"T","fields":[{"name":"r","type":
            {"type":"record","name":"R","fields":[{"name":"r","type":"R"}]}}]}"#,
    ];
    for text in refused {
        assert!(Parsed::new(text, &[]).err().unwrap().contains("holds itself"), "{text}");
    }
    let kept = [
        r#"{"type":"record","name":"R","fields":[{"name":"r","type":["null","R"]}]}"#,
        r#"{"type":"record","name":"R","fields":[{"name":"r","type":{"type":"array","items":"R"}}]}"#,
        r#"{"type":"record","name":"R","fields":[{"name":"r","type":{"type":"map","values":"R"}}]}"#,
        r#"{"type":"record","name":"A","fields":[{"name":"b","type":
            {"type":"record","name":"B","fields":[{"name":"e","type":{"type":"enum","name":"E","symbols":["x"]}}]}},
            {"name":"c","type":"B"}]}"#,
    ];
    for text in kept {
        assert!(Parsed::new(text, &[]).is_ok(), "{text}");
    }
}

/// Decoding a payload checks the memory budget as it reads, so a payload that decodes to far more than the budget is
/// refused by an allocation of under four times the budget, not after all of it is read.
#[test]
fn one_payload_is_held_to_the_budget_as_it_reads() {
    let text = r#"{"type":"record","name":"R","fields":[{"name":"bs","type":{"type":"array","items":"boolean"}}]}"#;
    let id = SchemaId::new(1);
    let parsed = Arc::new(Parsed::new(text, &[]).unwrap());
    // 4,000 blocks of 1,000 booleans: 4 MB of payload, which decodes to 4 million `Value`s, many times the budget.
    let mut body = Vec::new();
    for _ in 0..4000 {
        container::put_long(&mut body, 1000);
        body.extend_from_slice(&[1; 1000]);
    }
    body.push(0);
    let payload = frame(id, &body);
    let meta = SourceMeta::KAFKA
        .declaring(vec![("bs".to_string(), DataType::Variant)])
        .unwrap();
    let budget = 16 << 20;
    let mut pool = crate::core::buffer::BufferPool::with_budget(crate::core::buffer::MemoryBudget::new(budget));
    let over = crate::core::buffer::catch_over_budget(|| {
        let once = std::iter::once((id, parsed));
        decode(
            meta.record(),
            &Writers::default(),
            once,
            std::iter::once(payload.as_slice()),
            &mut pool,
        );
    })
    .unwrap_err()
    .to_string();
    let asked: usize = over
        .split(' ')
        .skip_while(|w| *w != "for")
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    assert!(asked < 4 * budget, "{over}");
}

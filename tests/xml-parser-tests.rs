//! End-to-end tests for `xml()`: `_raw` XML documents in, serialized JSON out through `plan::output::run_to_json`.

use serde_json::{Value, json};
use smeltr::core::batch::Batch;
use smeltr::core::error::ExceptionKind;

use crate::harness;
use harness::*;

/// Two Windows events: the second's `EventID` carries an attribute and its `EventData` two `Data`.
const EVENTS: [&str; 2] = [
    r#"<Event xmlns="http://schemas.microsoft.com/win/2004/08/events/event"><System><EventID>4624</EventID></System><EventData><Data Name="User">bob</Data></EventData></Event>"#,
    r#"<Event xmlns="http://schemas.microsoft.com/win/2004/08/events/event"><System><EventID Qualifiers="0">4625</EventID></System><EventData><Data Name="User">amy</Data><Data Name="Ip">10.0.0.5</Data></EventData></Event>"#,
];

/// Each of `lines` parsed by `code`, as the records come out, without `_raw`.
fn run(code_text: &str, lines: &[&str]) -> (Vec<Value>, Vec<ExceptionKind>) {
    let plan = compile_ok(vec![code(0, code_text)]);
    let mut env = Env::new();
    let mut b = Batch::new(&plan.slot_layout, lines.len(), 0);
    seed_raw(&mut env, &mut b, lines);
    let rows = env.run(&plan, &mut b);
    let docs = rows
        .iter()
        .map(|r| {
            let mut doc = parsed(r);
            doc.as_object_mut().expect("a record").remove("_raw");
            doc
        })
        .collect();
    let kinds = env.errors.entries().iter().map(|a| a.kind.clone()).collect();
    b.reclaim(&mut env.pool);
    (docs, kinds)
}

#[test]
fn undeclared_elements_take_the_compact_shape() {
    let (docs, errors) = run("Object.assign($, xml(_raw));", &EVENTS);
    assert_eq!(
        docs[0],
        json!({"Event": {"System": {"EventID": "4624"}, "EventData": {"Data": {"@Name": "User", "#text": "bob"}}}})
    );
    assert_eq!(
        docs[1],
        json!({"Event": {
            "System": {"EventID": {"@Qualifiers": "0", "#text": "4625"}},
            "EventData": {"Data": [{"@Name": "User", "#text": "amy"}, {"@Name": "Ip", "#text": "10.0.0.5"}]}
        }})
    );
    assert!(errors.is_empty(), "{errors:?}");
}

/// A scalar type takes an element's text, and an element with attributes does not fit it. An array type takes a single
/// element as an array of one.
#[test]
fn a_declared_type_gives_every_record_one_shape() {
    let (docs, errors) = run(
        "Event: {System: {EventID: i64, ...}, EventData: {Data: array<{\"@Name\": str, \"#text\": str}>, ...}, ...}; \
         Object.assign($, xml(_raw));",
        &EVENTS,
    );
    assert_eq!(docs[0]["Event"]["System"]["EventID"], json!(4624));
    assert_eq!(docs[1]["Event"]["System"]["EventID"], Value::Null);
    assert_eq!(
        docs[0]["Event"]["EventData"]["Data"],
        json!([{"@Name": "User", "#text": "bob"}])
    );
    assert_eq!(docs[1]["Event"]["EventData"]["Data"].as_array().map(Vec::len), Some(2));
    assert_eq!(errors.len(), 1, "{errors:?}");
}

/// An object type keeps the attribute, and a bare element under it is an object of its text.
#[test]
fn an_object_type_holds_the_text_and_the_attributes() {
    let (docs, errors) = run(
        "Event.System.EventID: {\"#text\": i64, \"@Qualifiers\": str}; Object.assign($, xml(_raw));",
        &EVENTS,
    );
    assert_eq!(docs[0]["Event"]["System"]["EventID"], json!({"#text": 4624}));
    assert_eq!(
        docs[1]["Event"]["System"]["EventID"],
        json!({"#text": 4625, "@Qualifiers": "0"})
    );
    assert!(errors.is_empty(), "{errors:?}");
}

/// An open object type that names `#text`, as the `xml` reference suggests, converts the text and keeps the
/// attributes, and the reference's read of the number works.
#[test]
fn an_open_object_type_converts_the_text_and_keeps_the_attributes() {
    let (docs, errors) = run(
        "Event.System.EventID: {\"#text\": i64, ...}; Object.assign($, xml(_raw)); \
         id = $.Event.System.EventID[\"#text\"];",
        &EVENTS,
    );
    assert_eq!((&docs[0]["id"], &docs[1]["id"]), (&json!(4624), &json!(4625)));
    assert_eq!(docs[0]["Event"]["System"]["EventID"], json!({"#text": 4624}));
    assert_eq!(
        docs[1]["Event"]["System"]["EventID"],
        json!({"#text": 4625, "@Qualifiers": "0"})
    );
    assert!(errors.is_empty(), "{errors:?}");
}

/// The recipe the website gives for a list of name-keyed elements.
#[test]
fn a_name_keyed_list_becomes_fields_through_from_entries() {
    let (docs, errors) = run(
        "Event.EventData.Data: array<{\"@Name\": str, \"#text\": str}>; Object.assign($, xml(_raw)); \
         Event.EventData = fromEntries(Event.EventData.Data.map(d => ({key: d[\"@Name\"], value: d[\"#text\"]})));",
        &EVENTS,
    );
    assert_eq!(docs[1]["Event"]["EventData"], json!({"User": "amy", "Ip": "10.0.0.5"}));
    assert!(errors.is_empty(), "{errors:?}");
}

#[test]
fn prefixes_and_namespace_declarations_make_no_name() {
    let (docs, _) = run(
        "Object.assign($, xml(_raw));",
        &[
            r#"<s:Envelope xmlns:s="urn:soap"><s:Body a:id="1" xmlns:a="urn:a">x</s:Body></s:Envelope>"#,
            r#"<soap:Envelope xmlns:soap="urn:soap"><soap:Body>y</soap:Body></soap:Envelope>"#,
        ],
    );
    assert_eq!(docs[0], json!({"Envelope": {"Body": {"@id": "1", "#text": "x"}}}));
    assert_eq!(docs[1], json!({"Envelope": {"Body": "y"}}));
}

/// An element keeps every attribute, however many it has, and two prefixes of one local name keep the last value.
#[test]
fn many_attributes_keep_each_and_the_last_of_a_local_name() {
    let attrs: String = (0..40).map(|i| format!(" a{i}=\"{i}\"")).collect();
    let doc = format!(r#"<e{attrs} x:k="1" y:k="2" xmlns:x="urn:x" xmlns:y="urn:y"/>"#);
    let (docs, errors) = run("Object.assign($, xml(_raw));", &[doc.as_str()]);
    let e = docs[0]["e"].as_object().expect("an object");
    assert_eq!(e.len(), 41);
    assert_eq!(e["@a39"], json!("39"));
    assert_eq!(e["@k"], json!("2"));
    assert!(errors.is_empty(), "{errors:?}");
}

#[test]
fn text_is_trimmed_joined_and_unescaped() {
    let (docs, errors) = run(
        "Object.assign($, xml(_raw));",
        &["<?xml version=\"1.0\"?>\n<!-- c --><a>\n  <b> one &amp; <![CDATA[<two>]]> &#x4e2d;&nbsp;</b>\n  <c/>\n</a>"],
    );
    assert_eq!(docs[0], json!({"a": {"b": "one & <two> 中&nbsp;", "c": ""}}));
    assert!(errors.is_empty(), "{errors:?}");
}

/// No entity a DTD declares is expanded.
#[test]
fn a_dtd_entity_stays_as_written() {
    let (docs, _) = run(
        "Object.assign($, xml(_raw));",
        &[r#"<!DOCTYPE a [<!ENTITY x "boom">]><a>&x;</a>"#],
    );
    assert_eq!(docs[0], json!({"a": "&x;"}));
}

#[test]
fn several_roots_are_an_array() {
    let (docs, errors) = run("Object.assign($, xml(_raw));", &["<e>1</e><e>2</e>"]);
    assert_eq!(docs[0], json!({"e": ["1", "2"]}));
    assert!(errors.is_empty(), "{errors:?}");
}

/// A document that breaks off is unparsable, and keeps what was read before the break.
#[test]
fn a_broken_document_is_unparsable_and_keeps_what_it_read() {
    let (docs, errors) = run(
        "Object.assign($, xml(_raw));",
        &["<a><b>1</b><c>2</a>", "not xml", "<a>"],
    );
    assert_eq!(docs[0], json!({"a": {"b": "1", "c": "2"}}));
    assert_eq!(
        errors.iter().filter(|k| matches!(k, ExceptionKind::Unparsable)).count(),
        3,
        "{errors:?}"
    );
}

/// Split at their dots, an element's name and an attribute's are paths; an element without a dot comes out as it would
/// unsplit.
#[test]
fn split_dots_makes_paths_of_dotted_names() {
    let (docs, errors) = run(
        "Object.assign($, xml(_raw, {splitDots: true}));",
        &["<r><a.b x.y=\"1\">t</a.b><c><d>2</d><d>3</d></c><e>4</e></r>"],
    );
    assert_eq!(
        docs[0],
        json!({"r": {"a": {"b": {"@x": {"y": "1"}, "#text": "t"}}, "c": {"d": ["2", "3"]}, "e": "4"}})
    );
    assert!(errors.is_empty(), "{errors:?}");
}

/// Same-named siblings are an array, which a scalar type does not take: the field is null and the record is marked.
/// So is a repeat inside an array of objects.
#[test]
fn siblings_under_a_scalar_type_do_not_fit() {
    for (declared, raw) in [
        ("a.b: i64;", "<a><b>1</b><b>2</b></a>"),
        ("r: array<{n: i64}>;", "<r><n>1</n><n>2</n></r>"),
    ] {
        let (docs, errors) = run(&format!("{declared} Object.assign($, xml(_raw));"), &[raw]);
        assert_eq!(errors.len(), 1, "{raw}: {errors:?}");
        assert!(!docs[0].to_string().contains('2'), "{raw}: {}", docs[0]);
    }
}

/// A second parse of the same text lays the same shape: no type a first parse left shapes it.
#[test]
fn a_second_parse_lays_what_the_first_did() {
    let (docs, errors) = run(
        "Object.assign($, xml(_raw)); Object.assign($, xml(_raw));",
        &["<a>1</a>"],
    );
    assert_eq!(docs[0], json!({"a": "1"}));
    assert!(errors.is_empty(), "{errors:?}");
}

#[test]
fn nesting_past_the_bound_is_unparsable() {
    let deep = format!("{}{}", "<a>".repeat(100), "</a>".repeat(100));
    let (_, errors) = run("Object.assign($, xml(_raw));", &[&deep]);
    assert!(
        errors.iter().any(|k| matches!(k, ExceptionKind::Unparsable)),
        "{errors:?}"
    );
}

/// A Parser step declaring an array of objects with a `datetime` in it takes a lone element, as code does.
#[test]
fn a_step_declaring_an_array_of_objects_takes_a_lone_element() {
    use smeltr::core::column::DataType;
    use smeltr::core::id::FunctionId;
    use smeltr::plan::config::{DeclaredField, FunctionConfig, FunctionKind, ParserKind, Step, TimeSource};
    let at = DataType::Struct(vec![("at".into(), DataType::DateTime)], true);
    let step = Step::Function(FunctionConfig::new(
        FunctionId::new(0),
        FunctionKind::Parser {
            input: "f17".into(),
            into: "$".into(),
            kind: ParserKind::Xml { split_dots: false },
            declared: vec![
                DeclaredField {
                    name: "f".into(),
                    ty: DataType::I64,
                    time_source: None,
                },
                DeclaredField {
                    name: "t".into(),
                    ty: DataType::Array(Box::new(at)),
                    time_source: Some(TimeSource::Each(Box::new(TimeSource::Fields(vec![(
                        "at".into(),
                        TimeSource::Format("%d/%m/%Y %H:%M".into()),
                    )])))),
                },
            ],
        },
    ));
    let plan = compile_ok(vec![
        code(
            1,
            "Object.assign($, json(_raw)); f17 = \"<f>255</f><t><at>15/03/2024 07:30</at><n>1</n></t>\";",
        ),
        step,
    ]);
    let mut env = Env::new();
    let mut b = Batch::new(&plan.slot_layout, 1, 0);
    seed_raw(&mut env, &mut b, &["{\"a\": 1}"]);
    let rows = env.run(&plan, &mut b);
    assert_eq!(
        parsed(&rows[0])["t"],
        json!([{"at": "2024-03-15T07:30:00.000000Z", "n": "1"}])
    );
    b.reclaim(&mut env.pool);
}

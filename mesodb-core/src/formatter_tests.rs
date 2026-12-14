// mesodb-core/src/formatter_tests.rs

use super::*;
use crate::types::encode_decimal_bytes;
use arrow::datatypes::{Field, Schema, TimeUnit};
use std::sync::Arc;

#[test]
fn test_formatter_timestamp_json_and_edn() {
    let ts_us: i64 = 1_784_329_200_000_000; // 2026-07-17T23:00:00Z
    let schema = Arc::new(Schema::new(vec![Field::new(
        "ts",
        DataType::Timestamp(TimeUnit::Microsecond, None),
        false,
    )]));
    let batch = RecordBatch::try_new(
        schema,
        vec![Arc::new(TimestampMicrosecondArray::from(vec![ts_us]))],
    )
    .unwrap();

    let json = to_json_string(std::slice::from_ref(&batch), &[]);
    assert_eq!(json, format!("[{{\"ts\":{}}}]", ts_us));
    let parsed: serde_json::Value = serde_json::from_str(&json).unwrap();
    assert_eq!(parsed[0]["ts"].as_i64(), Some(ts_us));

    let edn = to_edn_string(std::slice::from_ref(&batch), &[]);
    assert_eq!(edn, "[{:ts #inst \"2026-07-17T23:00:00Z\"}]");
}

#[test]
fn test_formatter_string_escaping_json_and_edn() {
    let raw = "He said \"hi\"\npath\\to\tfile";
    let schema = Arc::new(Schema::new(vec![Field::new("msg", DataType::Utf8, false)]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(vec![raw]))]).unwrap();

    let json = to_json_string(std::slice::from_ref(&batch), &[]);
    let parsed: serde_json::Value = serde_json::from_str(&json).unwrap();
    assert_eq!(parsed[0]["msg"].as_str(), Some(raw));

    let edn = to_edn_string(std::slice::from_ref(&batch), &[]);
    assert_eq!(edn, "[{:msg \"He said \\\"hi\\\"\\npath\\\\to\\tfile\"}]");
}

#[test]
fn test_formatter_decimal_and_bytes() {
    let dec_bytes = encode_decimal_bytes(12345, 2);
    let mut dec_builder = FixedSizeBinaryBuilder::with_capacity(1, 17);
    dec_builder.append_value(dec_bytes).unwrap();

    let schema = Arc::new(Schema::new(vec![
        Field::new("price", DataType::FixedSizeBinary(17), false),
        Field::new("blob", DataType::Binary, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(dec_builder.finish()),
            Arc::new(BinaryArray::from_vec(vec![&[0xde, 0xad, 0xbe, 0xef][..]])),
        ],
    )
    .unwrap();

    let json = to_json_string(std::slice::from_ref(&batch), &[]);
    assert_eq!(json, "[{\"price\":\"123.45\",\"blob\":\"deadbeef\"}]");

    let edn = to_edn_string(std::slice::from_ref(&batch), &[]);
    assert_eq!(edn, "[{:price \"123.45\" :blob #bytes \"deadbeef\"}]");

    let native = to_native(std::slice::from_ref(&batch)).unwrap();
    assert_eq!(native[0].get("price"), Some(&Value::decimal(12345, 2)));
    assert_eq!(
        native[0].get("blob"),
        Some(&Value::Bytes(vec![0xde, 0xad, 0xbe, 0xef]))
    );
}

#[test]
fn test_formatter_find_shapes_json_and_edn() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("name", DataType::Utf8, false),
        Field::new("age", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(vec!["Alice", "Bob"])),
            Arc::new(Int64Array::from(vec![30, 25])),
        ],
    )
    .unwrap();

    // Scalar (hit & empty)
    let q_scalar = crate::parser::parse_query("[:find ?name . :where [?e :u/n ?name]]").unwrap();
    assert_eq!(
        to_json_string_for_query(std::slice::from_ref(&batch), &q_scalar),
        "\"Alice\""
    );
    assert_eq!(
        to_edn_string_for_query(std::slice::from_ref(&batch), &q_scalar),
        "\"Alice\""
    );
    assert_eq!(to_json_string_for_query(&[], &q_scalar), "null");
    assert_eq!(to_edn_string_for_query(&[], &q_scalar), "nil");

    // Collection (hit & empty)
    let q_coll = crate::parser::parse_query("[:find [?name ...] :where [?e :u/n ?name]]").unwrap();
    assert_eq!(
        to_json_string_for_query(std::slice::from_ref(&batch), &q_coll),
        "[\"Alice\",\"Bob\"]"
    );
    assert_eq!(
        to_edn_string_for_query(std::slice::from_ref(&batch), &q_coll),
        "[\"Alice\" \"Bob\"]"
    );
    assert_eq!(to_json_string_for_query(&[], &q_coll), "[]");
    assert_eq!(to_edn_string_for_query(&[], &q_coll), "[]");

    // Tuple (hit & empty)
    let q_tuple =
        crate::parser::parse_query("[:find [?name ?age] :where [?e :u/n ?name] [?e :u/a ?age]]")
            .unwrap();
    assert_eq!(
        to_json_string_for_query(std::slice::from_ref(&batch), &q_tuple),
        "[\"Alice\",30]"
    );
    assert_eq!(
        to_edn_string_for_query(std::slice::from_ref(&batch), &q_tuple),
        "[\"Alice\" 30]"
    );
    assert_eq!(to_json_string_for_query(&[], &q_tuple), "null");
    assert_eq!(to_edn_string_for_query(&[], &q_tuple), "nil");
}

#[test]
fn test_formatter_return_keys_strs_syms_and_list_struct() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("n", DataType::Utf8, false),
        Field::new("a", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(vec!["Alice"])),
            Arc::new(Int64Array::from(vec![30])),
        ],
    )
    .unwrap();

    let q_keys =
        crate::parser::parse_query("[:find ?x ?y :keys n a :where [?e :u/n ?x] [?e :u/a ?y]]")
            .unwrap();
    assert_eq!(
        to_json_string_for_query(std::slice::from_ref(&batch), &q_keys),
        "[{\"n\":\"Alice\",\"a\":30}]"
    );
    assert_eq!(
        to_edn_string_for_query(std::slice::from_ref(&batch), &q_keys),
        "[{:n \"Alice\" :a 30}]"
    );

    let q_strs =
        crate::parser::parse_query("[:find ?x ?y :strs n a :where [?e :u/n ?x] [?e :u/a ?y]]")
            .unwrap();
    assert_eq!(
        to_edn_string_for_query(std::slice::from_ref(&batch), &q_strs),
        "[{\"n\" \"Alice\" \"a\" 30}]"
    );

    let q_syms =
        crate::parser::parse_query("[:find ?x ?y :syms n a :where [?e :u/n ?x] [?e :u/a ?y]]")
            .unwrap();
    assert_eq!(
        to_edn_string_for_query(std::slice::from_ref(&batch), &q_syms),
        "[{n \"Alice\" a 30}]"
    );

    // Arrow ListArray & StructArray rendering
    let mut lb = ListBuilder::new(Int64Builder::new());
    lb.values().append_value(1);
    lb.values().append_value(2);
    lb.append(true);
    let list_arr: ArrayRef = Arc::new(lb.finish());

    let struct_arr: ArrayRef = Arc::new(StructArray::from(vec![
        (
            Arc::new(Field::new("_0", DataType::Utf8, false)),
            Arc::new(StringArray::from(vec!["Alice"])) as ArrayRef,
        ),
        (
            Arc::new(Field::new("_1", DataType::Int64, false)),
            Arc::new(Int64Array::from(vec![30])) as ArrayRef,
        ),
    ]));

    let composite_schema = Arc::new(Schema::new(vec![
        Field::new("nums", list_arr.data_type().clone(), false),
        Field::new("pair", struct_arr.data_type().clone(), false),
    ]));
    let composite_batch =
        RecordBatch::try_new(composite_schema, vec![list_arr, struct_arr]).unwrap();

    assert_eq!(
        to_json_string(std::slice::from_ref(&composite_batch), &[]),
        "[{\"nums\":[1,2],\"pair\":[\"Alice\",30]}]"
    );
    assert_eq!(
        to_edn_string(std::slice::from_ref(&composite_batch), &[]),
        "[{:nums [1 2] :pair [\"Alice\" 30]}]"
    );
}

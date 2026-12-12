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

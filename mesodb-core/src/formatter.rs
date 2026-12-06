// mesodb-core/src/formatter.rs

use arrow::{array::*, datatypes::DataType, record_batch::RecordBatch};
use chrono::{DateTime, SecondsFormat};
use std::collections::HashMap;
use std::fmt::Write as _;

use crate::{
    ast::FindSpec,
    types::{Result, Value, decode_decimal_bytes, format_decimal},
};

/// Formats a series of RecordBatches directly into a JSON string with zero intermediate structs.
pub fn to_json_string(batches: &[RecordBatch], finds: &[FindSpec]) -> String {
    let pull_cols: Vec<bool> = finds
        .iter()
        .map(|f| matches!(f, FindSpec::Pull(_, _)))
        .collect();

    let est_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    let mut out = String::with_capacity(est_rows * 128 + 2);

    out.push('[');
    let mut first_row = true;

    for batch in batches {
        let schema = batch.schema();
        for row in 0..batch.num_rows() {
            if !first_row {
                out.push(',');
            }
            first_row = false;

            out.push('{');
            let mut first_col = true;

            for (col, column) in batch.columns().iter().enumerate() {
                if column.is_null(row) {
                    continue;
                }

                if !first_col {
                    out.push(',');
                }
                first_col = false;

                let is_pull = pull_cols.get(col).copied().unwrap_or(false);

                // Write the JSON key
                out.push('"');
                out.push_str(schema.field(col).name());
                out.push_str("\":");

                if is_pull {
                    if let Some(str_array) = column.as_any().downcast_ref::<StringArray>() {
                        out.push_str(str_array.value(row));
                    } else {
                        out.push_str("null");
                    }
                } else {
                    match column.data_type() {
                        DataType::Boolean => {
                            if let Some(arr) = column.as_any().downcast_ref::<BooleanArray>() {
                                out.push_str(if arr.value(row) { "true" } else { "false" });
                            } else {
                                out.push_str("null");
                            }
                        }
                        DataType::Int64 => {
                            if let Some(arr) = column.as_any().downcast_ref::<Int64Array>() {
                                let _ = write!(&mut out, "{}", arr.value(row));
                            } else {
                                out.push_str("null");
                            }
                        }
                        DataType::UInt64 => {
                            if let Some(arr) = column.as_any().downcast_ref::<UInt64Array>() {
                                let _ = write!(&mut out, "{}", arr.value(row));
                            } else {
                                out.push_str("null");
                            }
                        }
                        DataType::Timestamp(_, _) => {
                            if let Some(arr) =
                                column.as_any().downcast_ref::<TimestampMicrosecondArray>()
                            {
                                let _ = write!(&mut out, "{}", arr.value(row));
                            } else if let Some(arr) = column.as_any().downcast_ref::<Int64Array>() {
                                let _ = write!(&mut out, "{}", arr.value(row));
                            } else {
                                out.push_str("null");
                            }
                        }
                        DataType::Float64 => {
                            if let Some(arr) = column.as_any().downcast_ref::<Float64Array>() {
                                let v = arr.value(row);
                                if v.is_finite() {
                                    let _ = write!(&mut out, "{}", v);
                                } else {
                                    out.push_str("null");
                                }
                            } else {
                                out.push_str("null");
                            }
                        }
                        DataType::Utf8 => {
                            if let Some(arr) = column.as_any().downcast_ref::<StringArray>() {
                                push_escaped_quoted(&mut out, arr.value(row), true);
                            } else {
                                out.push_str("null");
                            }
                        }
                        DataType::Utf8View => {
                            if let Some(arr) = column.as_any().downcast_ref::<StringViewArray>() {
                                push_escaped_quoted(&mut out, arr.value(row), true);
                            } else {
                                out.push_str("null");
                            }
                        }
                        DataType::LargeUtf8 => {
                            if let Some(arr) = column.as_any().downcast_ref::<LargeStringArray>() {
                                push_escaped_quoted(&mut out, arr.value(row), true);
                            } else {
                                out.push_str("null");
                            }
                        }
                        DataType::FixedSizeBinary(16) => {
                            if let Some(arr) =
                                column.as_any().downcast_ref::<FixedSizeBinaryArray>()
                            {
                                let bytes = arr.value(row);
                                if bytes.len() == 16 {
                                    out.push('"');
                                    push_uuid_hex(&mut out, bytes);
                                    out.push('"');
                                } else {
                                    out.push_str("null");
                                }
                            } else {
                                out.push_str("null");
                            }
                        }
                        DataType::FixedSizeBinary(17) => {
                            if let Some(arr) =
                                column.as_any().downcast_ref::<FixedSizeBinaryArray>()
                            {
                                if let Ok((mantissa, scale)) = decode_decimal_bytes(arr.value(row))
                                {
                                    out.push('"');
                                    out.push_str(&format_decimal(mantissa, scale));
                                    out.push('"');
                                } else {
                                    out.push_str("null");
                                }
                            } else {
                                out.push_str("null");
                            }
                        }
                        DataType::Binary => {
                            if let Some(arr) = column.as_any().downcast_ref::<BinaryArray>() {
                                out.push('"');
                                push_bytes_hex(&mut out, arr.value(row));
                                out.push('"');
                            } else {
                                out.push_str("null");
                            }
                        }
                        DataType::LargeBinary => {
                            if let Some(arr) = column.as_any().downcast_ref::<LargeBinaryArray>() {
                                out.push('"');
                                push_bytes_hex(&mut out, arr.value(row));
                                out.push('"');
                            } else {
                                out.push_str("null");
                            }
                        }
                        _ => out.push_str("null"),
                    }
                }
            }
            out.push('}');
        }
    }
    out.push(']');
    out
}

fn push_bytes_hex(out: &mut String, bytes: &[u8]) {
    for b in bytes {
        let _ = write!(out, "{:02x}", b);
    }
}

fn push_uuid_hex(out: &mut String, b: &[u8]) {
    let _ = write!(
        out,
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        b[0],
        b[1],
        b[2],
        b[3],
        b[4],
        b[5],
        b[6],
        b[7],
        b[8],
        b[9],
        b[10],
        b[11],
        b[12],
        b[13],
        b[14],
        b[15]
    );
}

fn push_escaped_quoted(out: &mut String, s: &str, json_mode: bool) {
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if json_mode && (c as u32) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            other => out.push(other),
        }
    }
    out.push('"');
}

/// Formats a series of RecordBatches directly into an EDN string.
pub fn to_edn_string(batches: &[RecordBatch], finds: &[FindSpec]) -> String {
    let pull_cols: Vec<bool> = finds
        .iter()
        .map(|f| matches!(f, FindSpec::Pull(_, _)))
        .collect();

    let est_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    let mut out = String::with_capacity(est_rows * 128 + 2);

    out.push('[');
    let mut first_row = true;

    for batch in batches {
        let schema = batch.schema();
        for row in 0..batch.num_rows() {
            if !first_row {
                out.push(' ');
            }
            first_row = false;

            out.push('{');
            let mut first_col = true;

            for (col, column) in batch.columns().iter().enumerate() {
                if column.is_null(row) {
                    continue;
                }

                if !first_col {
                    out.push(' ');
                }
                first_col = false;

                let is_pull = pull_cols.get(col).copied().unwrap_or(false);

                // Write EDN key (Everything gets a colon prefix in EDN)
                let field_name = schema.field(col).name();
                out.push(':');
                out.push_str(field_name);
                out.push(' ');

                if is_pull {
                    if let Some(str_array) = column.as_any().downcast_ref::<StringArray>() {
                        out.push_str(str_array.value(row));
                    } else {
                        out.push_str("nil");
                    }
                } else {
                    match column.data_type() {
                        DataType::Boolean => {
                            if let Some(arr) = column.as_any().downcast_ref::<BooleanArray>() {
                                out.push_str(if arr.value(row) { "true" } else { "false" });
                            } else {
                                out.push_str("nil");
                            }
                        }
                        DataType::Int64 => {
                            if let Some(arr) = column.as_any().downcast_ref::<Int64Array>() {
                                let _ = write!(&mut out, "{}", arr.value(row));
                            } else {
                                out.push_str("nil");
                            }
                        }
                        DataType::UInt64 => {
                            if let Some(arr) = column.as_any().downcast_ref::<UInt64Array>() {
                                let _ = write!(&mut out, "{}", arr.value(row));
                            } else {
                                out.push_str("nil");
                            }
                        }
                        DataType::Timestamp(_, _) => {
                            if let Some(arr) =
                                column.as_any().downcast_ref::<TimestampMicrosecondArray>()
                            {
                                let us = arr.value(row);
                                if let Some(dt) = DateTime::from_timestamp_micros(us) {
                                    out.push_str("#inst \"");
                                    out.push_str(&dt.to_rfc3339_opts(SecondsFormat::AutoSi, true));
                                    out.push('"');
                                } else {
                                    let _ = write!(&mut out, "{}", us);
                                }
                            } else if let Some(arr) = column.as_any().downcast_ref::<Int64Array>() {
                                let _ = write!(&mut out, "{}", arr.value(row));
                            } else {
                                out.push_str("nil");
                            }
                        }
                        DataType::Float64 => {
                            if let Some(arr) = column.as_any().downcast_ref::<Float64Array>() {
                                let _ = write!(&mut out, "{}", arr.value(row));
                            } else {
                                out.push_str("nil");
                            }
                        }
                        DataType::Utf8 => {
                            if let Some(arr) = column.as_any().downcast_ref::<StringArray>() {
                                push_escaped_quoted(&mut out, arr.value(row), false);
                            } else {
                                out.push_str("nil");
                            }
                        }
                        DataType::Utf8View => {
                            if let Some(arr) = column.as_any().downcast_ref::<StringViewArray>() {
                                push_escaped_quoted(&mut out, arr.value(row), false);
                            } else {
                                out.push_str("nil");
                            }
                        }
                        DataType::LargeUtf8 => {
                            if let Some(arr) = column.as_any().downcast_ref::<LargeStringArray>() {
                                push_escaped_quoted(&mut out, arr.value(row), false);
                            } else {
                                out.push_str("nil");
                            }
                        }
                        DataType::FixedSizeBinary(16) => {
                            if let Some(arr) =
                                column.as_any().downcast_ref::<FixedSizeBinaryArray>()
                            {
                                let bytes = arr.value(row);
                                if bytes.len() == 16 {
                                    out.push_str("#uuid \"");
                                    push_uuid_hex(&mut out, bytes);
                                    out.push('"');
                                } else {
                                    out.push_str("nil");
                                }
                            } else {
                                out.push_str("nil");
                            }
                        }
                        DataType::FixedSizeBinary(17) => {
                            if let Some(arr) =
                                column.as_any().downcast_ref::<FixedSizeBinaryArray>()
                            {
                                if let Ok((mantissa, scale)) = decode_decimal_bytes(arr.value(row))
                                {
                                    out.push('"');
                                    out.push_str(&format_decimal(mantissa, scale));
                                    out.push('"');
                                } else {
                                    out.push_str("nil");
                                }
                            } else {
                                out.push_str("nil");
                            }
                        }
                        DataType::Binary => {
                            if let Some(arr) = column.as_any().downcast_ref::<BinaryArray>() {
                                out.push_str("#bytes \"");
                                push_bytes_hex(&mut out, arr.value(row));
                                out.push('"');
                            } else {
                                out.push_str("nil");
                            }
                        }
                        DataType::LargeBinary => {
                            if let Some(arr) = column.as_any().downcast_ref::<LargeBinaryArray>() {
                                out.push_str("#bytes \"");
                                push_bytes_hex(&mut out, arr.value(row));
                                out.push('"');
                            } else {
                                out.push_str("nil");
                            }
                        }
                        _ => out.push_str("nil"),
                    }
                }
            }
            out.push('}');
        }
    }
    out.push(']');
    out
}

/// Formats directly into standard Rust types for embedded applications.
pub fn to_native(batches: &[RecordBatch]) -> Result<Vec<HashMap<String, Value>>> {
    let mut results = Vec::new();

    for batch in batches {
        let schema = batch.schema();
        for row in 0..batch.num_rows() {
            let mut map = HashMap::new();

            for (col, column) in batch.columns().iter().enumerate() {
                if column.is_null(row) {
                    continue;
                }

                let key = schema.field(col).name().clone();
                let val = match column.data_type() {
                    DataType::Boolean => {
                        let Some(arr) = column.as_any().downcast_ref::<BooleanArray>() else {
                            continue;
                        };
                        Value::Boolean(arr.value(row))
                    }
                    DataType::Int64 => {
                        let Some(arr) = column.as_any().downcast_ref::<Int64Array>() else {
                            continue;
                        };
                        Value::Int64(arr.value(row))
                    }
                    DataType::UInt64 => {
                        let Some(arr) = column.as_any().downcast_ref::<UInt64Array>() else {
                            continue;
                        };
                        Value::Ref(arr.value(row))
                    }
                    DataType::Float64 => {
                        let Some(arr) = column.as_any().downcast_ref::<Float64Array>() else {
                            continue;
                        };
                        Value::Float64(arr.value(row))
                    }
                    DataType::Utf8 => {
                        let Some(arr) = column.as_any().downcast_ref::<StringArray>() else {
                            continue;
                        };
                        Value::String(arr.value(row).to_string())
                    }
                    DataType::Utf8View => {
                        let Some(arr) = column.as_any().downcast_ref::<StringViewArray>() else {
                            continue;
                        };
                        Value::String(arr.value(row).to_string())
                    }
                    DataType::LargeUtf8 => {
                        let Some(arr) = column.as_any().downcast_ref::<LargeStringArray>() else {
                            continue;
                        };
                        Value::String(arr.value(row).to_string())
                    }
                    DataType::Timestamp(_, _) => {
                        let Some(arr) = column.as_any().downcast_ref::<TimestampMicrosecondArray>()
                        else {
                            continue;
                        };
                        Value::Timestamp(arr.value(row))
                    }
                    DataType::FixedSizeBinary(16) => {
                        let Some(arr) = column.as_any().downcast_ref::<FixedSizeBinaryArray>()
                        else {
                            continue;
                        };
                        let Ok(bytes): std::result::Result<[u8; 16], _> = arr.value(row).try_into()
                        else {
                            continue;
                        };
                        Value::Uuid(bytes)
                    }
                    DataType::FixedSizeBinary(17) => {
                        let Some(arr) = column.as_any().downcast_ref::<FixedSizeBinaryArray>()
                        else {
                            continue;
                        };
                        let Ok((mantissa, scale)) = decode_decimal_bytes(arr.value(row)) else {
                            continue;
                        };
                        Value::Decimal { mantissa, scale }
                    }
                    DataType::Binary => {
                        let Some(arr) = column.as_any().downcast_ref::<BinaryArray>() else {
                            continue;
                        };
                        Value::Bytes(arr.value(row).to_vec())
                    }
                    DataType::LargeBinary => {
                        let Some(arr) = column.as_any().downcast_ref::<LargeBinaryArray>() else {
                            continue;
                        };
                        Value::Bytes(arr.value(row).to_vec())
                    }
                    _ => continue,
                };
                map.insert(key, val);
            }
            results.push(map);
        }
    }
    Ok(results)
}

#[cfg(test)]
mod tests {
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
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(vec![raw]))]).unwrap();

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
}

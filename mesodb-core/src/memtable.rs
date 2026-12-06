// mesodb-core/src/memtable.rs

use arrow::{array::*, datatypes::*, record_batch::RecordBatch};
use std::sync::Arc;

use crate::{
    datom::Datom,
    error::MesoError,
    types::{Result, Value, canonicalize_f64, encode_decimal_bytes},
};

pub const COL_E: usize = 0; // UInt64, non-null
pub const COL_A: usize = 1; // UInt32, non-null
pub const COL_V_BOOL: usize = 2; // Boolean, nullable
pub const COL_V_INT: usize = 3; // Int64, nullable
pub const COL_V_FLOAT: usize = 4; // Float64, nullable
pub const COL_V_STR: usize = 5; // Utf8, nullable
pub const COL_V_REF: usize = 6; // UInt64, nullable
pub const COL_V_TIME: usize = 7; // Timestamp(Microsecond, None), nullable
pub const COL_V_UUID: usize = 8; // FixedSizeBinary(16), nullable
pub const COL_V_KW: usize = 9; // Utf8, nullable
pub const COL_V_DEC: usize = 10; // FixedSizeBinary(17), nullable
pub const COL_V_BYTES: usize = 11; // Binary, nullable
pub const COL_T: usize = 12; // UInt64, non-null
pub const COL_TX_TIME: usize = 13; // Timestamp(Microsecond, None), non-null
pub const COL_OP: usize = 14; // Boolean, non-null
pub const COL_VALID_FROM: usize = 15; // Timestamp(Microsecond, None), non-null
pub const COL_VALID_TO: usize = 16; // Timestamp(Microsecond, None), non-null

#[derive(Debug)]
pub struct MemTable {
    schema: SchemaRef,
    e: UInt64Builder,
    a: UInt32Builder,
    v_bool: BooleanBuilder,
    v_int: Int64Builder,
    v_float: Float64Builder,
    v_str: StringBuilder,
    v_ref: UInt64Builder,
    v_time: TimestampMicrosecondBuilder,
    v_uuid: FixedSizeBinaryBuilder,
    v_kw: StringBuilder,
    v_dec: FixedSizeBinaryBuilder,
    v_bytes: BinaryBuilder,
    t: UInt64Builder,
    tx_time: TimestampMicrosecondBuilder,
    op: BooleanBuilder,
    valid_from: TimestampMicrosecondBuilder,
    valid_to: TimestampMicrosecondBuilder,
    row_count: usize,
}

impl MemTable {
    pub fn new(capacity: usize) -> Self {
        let schema = Arc::new(Schema::new(vec![
            Field::new("e", DataType::UInt64, false),
            Field::new("a", DataType::UInt32, false),
            Field::new("v_bool", DataType::Boolean, true),
            Field::new("v_int", DataType::Int64, true),
            Field::new("v_float", DataType::Float64, true),
            Field::new("v_str", DataType::Utf8, true),
            Field::new("v_ref", DataType::UInt64, true),
            Field::new(
                "v_time",
                DataType::Timestamp(TimeUnit::Microsecond, None),
                true,
            ),
            Field::new("v_uuid", DataType::FixedSizeBinary(16), true),
            Field::new("v_kw", DataType::Utf8, true),
            Field::new("v_dec", DataType::FixedSizeBinary(17), true),
            Field::new("v_bytes", DataType::Binary, true),
            Field::new("t", DataType::UInt64, false),
            Field::new(
                "tx_time",
                DataType::Timestamp(TimeUnit::Microsecond, None),
                false,
            ),
            Field::new("op", DataType::Boolean, false),
            Field::new(
                "valid_from",
                DataType::Timestamp(TimeUnit::Microsecond, None),
                false,
            ),
            Field::new(
                "valid_to",
                DataType::Timestamp(TimeUnit::Microsecond, None),
                false,
            ),
        ]));

        Self {
            schema,
            e: UInt64Builder::with_capacity(capacity),
            a: UInt32Builder::with_capacity(capacity),
            v_bool: BooleanBuilder::with_capacity(capacity),
            v_int: Int64Builder::with_capacity(capacity),
            v_float: Float64Builder::with_capacity(capacity),
            v_str: StringBuilder::with_capacity(capacity, capacity * 16),
            v_ref: UInt64Builder::with_capacity(capacity),
            v_time: TimestampMicrosecondBuilder::with_capacity(capacity),
            v_uuid: FixedSizeBinaryBuilder::with_capacity(capacity, 16),
            v_kw: StringBuilder::with_capacity(capacity, capacity * 16),
            v_dec: FixedSizeBinaryBuilder::with_capacity(capacity, 17),
            v_bytes: BinaryBuilder::with_capacity(capacity, capacity * 16),
            t: UInt64Builder::with_capacity(capacity),
            tx_time: TimestampMicrosecondBuilder::with_capacity(capacity),
            op: BooleanBuilder::with_capacity(capacity),
            valid_from: TimestampMicrosecondBuilder::with_capacity(capacity),
            valid_to: TimestampMicrosecondBuilder::with_capacity(capacity),
            row_count: 0,
        }
    }

    pub fn row_count(&self) -> usize {
        self.row_count
    }

    pub fn append(&mut self, datom: Datom) {
        self.e.append_value(datom.e);
        self.a.append_value(datom.a);
        self.t.append_value(datom.t);
        self.tx_time.append_value(datom.tx_time);
        self.op.append_value(datom.op);
        self.valid_from.append_value(datom.valid_from);
        self.valid_to.append_value(datom.valid_to);

        match datom.v {
            Value::Boolean(b) => {
                self.v_bool.append_value(b);
                self.null_all_except(0);
            }
            Value::Int64(i) => {
                self.v_int.append_value(i);
                self.null_all_except(1);
            }
            Value::Float64(f) => {
                self.v_float.append_value(canonicalize_f64(f));
                self.null_all_except(2);
            }
            Value::String(s) => {
                self.v_str.append_value(s);
                self.null_all_except(3);
            }
            Value::Ref(r) => {
                self.v_ref.append_value(r);
                self.null_all_except(4);
            }
            Value::Timestamp(t) => {
                self.v_time.append_value(t);
                self.null_all_except(5);
            }
            Value::Uuid(u) => {
                // Static 16-byte array always matches FixedSizeBinary(16).
                let _ = self.v_uuid.append_value(u);
                self.null_all_except(6);
            }
            Value::Keyword(k) => {
                self.v_kw.append_value(k);
                self.null_all_except(7);
            }
            Value::Decimal { mantissa, scale } => {
                // Static 17-byte canonical encoding always matches FixedSizeBinary(17).
                let encoded = encode_decimal_bytes(mantissa, scale);
                let _ = self.v_dec.append_value(encoded);
                self.null_all_except(8);
            }
            Value::Bytes(b) => {
                self.v_bytes.append_value(b);
                self.null_all_except(9);
            }
        }

        self.row_count += 1;
    }

    fn null_all_except(&mut self, idx: usize) {
        if idx != 0 {
            self.v_bool.append_null();
        }
        if idx != 1 {
            self.v_int.append_null();
        }
        if idx != 2 {
            self.v_float.append_null();
        }
        if idx != 3 {
            self.v_str.append_null();
        }
        if idx != 4 {
            self.v_ref.append_null();
        }
        if idx != 5 {
            self.v_time.append_null();
        }
        if idx != 6 {
            self.v_uuid.append_null();
        }
        if idx != 7 {
            self.v_kw.append_null();
        }
        if idx != 8 {
            self.v_dec.append_null();
        }
        if idx != 9 {
            self.v_bytes.append_null();
        }
    }

    pub fn finish(&mut self) -> Result<RecordBatch> {
        let batch = RecordBatch::try_new(
            self.schema.clone(),
            vec![
                Arc::new(self.e.finish()),
                Arc::new(self.a.finish()),
                Arc::new(self.v_bool.finish()),
                Arc::new(self.v_int.finish()),
                Arc::new(self.v_float.finish()),
                Arc::new(self.v_str.finish()),
                Arc::new(self.v_ref.finish()),
                Arc::new(self.v_time.finish()),
                Arc::new(self.v_uuid.finish()),
                Arc::new(self.v_kw.finish()),
                Arc::new(self.v_dec.finish()),
                Arc::new(self.v_bytes.finish()),
                Arc::new(self.t.finish()),
                Arc::new(self.tx_time.finish()),
                Arc::new(self.op.finish()),
                Arc::new(self.valid_from.finish()),
                Arc::new(self.valid_to.finish()),
            ],
        )
        .map_err(MesoError::Arrow)?;
        Ok(batch)
    }

    pub fn schema(&self) -> arrow::datatypes::SchemaRef {
        self.schema.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_memtable_append_and_finish() {
        let mut memtable = MemTable::new(100);
        memtable.append(Datom::assert(
            1001,
            50,
            Value::String("Alice".to_string()),
            1,
            1000,
            1000,
        ));
        memtable.append(Datom::assert(1001, 51, Value::Int64(35), 2, 2000, 2000));
        memtable.append(Datom::assert(
            1001,
            52,
            Value::Keyword(":role/admin".into()),
            3,
            3000,
            3000,
        ));
        memtable.append(Datom::assert(
            1001,
            53,
            Value::decimal(150, 2),
            4,
            4000,
            4000,
        ));
        memtable.append(Datom::assert(
            1001,
            54,
            Value::Bytes(vec![0xde, 0xad, 0xbe, 0xef]),
            5,
            5000,
            5000,
        ));

        let batch = memtable.finish().expect("Failed to build RecordBatch");
        assert_eq!(batch.num_rows(), 5);
        assert_eq!(batch.num_columns(), 17);
    }
}

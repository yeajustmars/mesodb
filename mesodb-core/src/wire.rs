// mesodb-core/src/wire.rs

use arrow::{
    array::*,
    datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit},
    record_batch::RecordBatch,
};
use std::sync::Arc;

use crate::{
    error::MesoError,
    transactor::Fact,
    types::{Result, Value, canonicalize_f64, decode_decimal_bytes, encode_decimal_bytes},
};

pub const WIRE_COL_E: usize = 0;
pub const WIRE_COL_IDENT: usize = 1;
pub const WIRE_COL_OP: usize = 2;
pub const WIRE_COL_VALID_TIME: usize = 3;

pub const WIRE_COL_V_BOOL: usize = 4;
pub const WIRE_COL_V_INT: usize = 5;
pub const WIRE_COL_V_FLOAT: usize = 6;
pub const WIRE_COL_V_STR: usize = 7;
pub const WIRE_COL_V_REF: usize = 8;
pub const WIRE_COL_V_TIME: usize = 9;
pub const WIRE_COL_V_UUID: usize = 10;
pub const WIRE_COL_V_KW: usize = 11;
pub const WIRE_COL_V_DEC: usize = 12;
pub const WIRE_COL_V_BYTES: usize = 13;

pub const WIRE_COL_CAS_BOOL: usize = 14;
pub const WIRE_COL_CAS_INT: usize = 15;
pub const WIRE_COL_CAS_FLOAT: usize = 16;
pub const WIRE_COL_CAS_STR: usize = 17;
pub const WIRE_COL_CAS_REF: usize = 18;
pub const WIRE_COL_CAS_TIME: usize = 19;
pub const WIRE_COL_CAS_UUID: usize = 20;
pub const WIRE_COL_CAS_KW: usize = 21;
pub const WIRE_COL_CAS_DEC: usize = 22;
pub const WIRE_COL_CAS_BYTES: usize = 23;

pub const WIRE_COL_COUNT: usize = 24;

/// The WireBatchBuilder acts as the columnar packer for outbound network payloads.
pub struct WireBatchBuilder {
    schema: SchemaRef,
    e: UInt64Builder,
    ident: StringBuilder,
    op: BooleanBuilder,
    valid_time: TimestampMicrosecondBuilder,

    // Primary Value Columns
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

    // Compare-And-Swap (CAS) Columns
    cas_bool: BooleanBuilder,
    cas_int: Int64Builder,
    cas_float: Float64Builder,
    cas_str: StringBuilder,
    cas_ref: UInt64Builder,
    cas_time: TimestampMicrosecondBuilder,
    cas_uuid: FixedSizeBinaryBuilder,
    cas_kw: StringBuilder,
    cas_dec: FixedSizeBinaryBuilder,
    cas_bytes: BinaryBuilder,

    row_count: usize,
}

impl WireBatchBuilder {
    pub fn new(capacity: usize) -> Self {
        let schema = Arc::new(Schema::new(vec![
            Field::new("e", DataType::UInt64, false),
            Field::new("ident", DataType::Utf8, false),
            Field::new("op", DataType::Boolean, false),
            Field::new(
                "valid_time",
                DataType::Timestamp(TimeUnit::Microsecond, None),
                true,
            ),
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
            Field::new("cas_bool", DataType::Boolean, true),
            Field::new("cas_int", DataType::Int64, true),
            Field::new("cas_float", DataType::Float64, true),
            Field::new("cas_str", DataType::Utf8, true),
            Field::new("cas_ref", DataType::UInt64, true),
            Field::new(
                "cas_time",
                DataType::Timestamp(TimeUnit::Microsecond, None),
                true,
            ),
            Field::new("cas_uuid", DataType::FixedSizeBinary(16), true),
            Field::new("cas_kw", DataType::Utf8, true),
            Field::new("cas_dec", DataType::FixedSizeBinary(17), true),
            Field::new("cas_bytes", DataType::Binary, true),
        ]));

        Self {
            schema,
            e: UInt64Builder::with_capacity(capacity),
            ident: StringBuilder::with_capacity(capacity, capacity * 16),
            op: BooleanBuilder::with_capacity(capacity),
            valid_time: TimestampMicrosecondBuilder::with_capacity(capacity),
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
            cas_bool: BooleanBuilder::with_capacity(capacity),
            cas_int: Int64Builder::with_capacity(capacity),
            cas_float: Float64Builder::with_capacity(capacity),
            cas_str: StringBuilder::with_capacity(capacity, capacity * 16),
            cas_ref: UInt64Builder::with_capacity(capacity),
            cas_time: TimestampMicrosecondBuilder::with_capacity(capacity),
            cas_uuid: FixedSizeBinaryBuilder::with_capacity(capacity, 16),
            cas_kw: StringBuilder::with_capacity(capacity, capacity * 16),
            cas_dec: FixedSizeBinaryBuilder::with_capacity(capacity, 17),
            cas_bytes: BinaryBuilder::with_capacity(capacity, capacity * 16),
            row_count: 0,
        }
    }

    pub fn append(&mut self, fact: &Fact) -> Result<()> {
        self.e.append_value(fact.e);
        self.ident.append_value(&fact.ident);
        self.op.append_value(fact.op);

        if let Some(vt) = fact.valid_time {
            self.valid_time.append_value(vt);
        } else {
            self.valid_time.append_null();
        }

        Self::append_value_variant(
            &fact.v,
            &mut self.v_bool,
            &mut self.v_int,
            &mut self.v_float,
            &mut self.v_str,
            &mut self.v_ref,
            &mut self.v_time,
            &mut self.v_uuid,
            &mut self.v_kw,
            &mut self.v_dec,
            &mut self.v_bytes,
        )?;

        if let Some(cas_v) = &fact.cas_old_v {
            Self::append_value_variant(
                cas_v,
                &mut self.cas_bool,
                &mut self.cas_int,
                &mut self.cas_float,
                &mut self.cas_str,
                &mut self.cas_ref,
                &mut self.cas_time,
                &mut self.cas_uuid,
                &mut self.cas_kw,
                &mut self.cas_dec,
                &mut self.cas_bytes,
            )?;
        } else {
            self.cas_bool.append_null();
            self.cas_int.append_null();
            self.cas_float.append_null();
            self.cas_str.append_null();
            self.cas_ref.append_null();
            self.cas_time.append_null();
            self.cas_uuid.append_null();
            self.cas_kw.append_null();
            self.cas_dec.append_null();
            self.cas_bytes.append_null();
        }

        self.row_count += 1;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn append_value_variant(
        v: &Value,
        b_bool: &mut BooleanBuilder,
        b_int: &mut Int64Builder,
        b_float: &mut Float64Builder,
        b_str: &mut StringBuilder,
        b_ref: &mut UInt64Builder,
        b_time: &mut TimestampMicrosecondBuilder,
        b_uuid: &mut FixedSizeBinaryBuilder,
        b_kw: &mut StringBuilder,
        b_dec: &mut FixedSizeBinaryBuilder,
        b_bytes: &mut BinaryBuilder,
    ) -> Result<()> {
        let active_idx = match v {
            Value::Boolean(val) => {
                b_bool.append_value(*val);
                0
            }
            Value::Int64(val) => {
                b_int.append_value(*val);
                1
            }
            Value::Float64(val) => {
                b_float.append_value(canonicalize_f64(*val));
                2
            }
            Value::String(val) => {
                b_str.append_value(val);
                3
            }
            Value::Ref(val) => {
                b_ref.append_value(*val);
                4
            }
            Value::Timestamp(val) => {
                b_time.append_value(*val);
                5
            }
            Value::Uuid(val) => {
                b_uuid.append_value(val).map_err(MesoError::Arrow)?;
                6
            }
            Value::Keyword(val) => {
                b_kw.append_value(val);
                7
            }
            Value::Decimal { mantissa, scale } => {
                let encoded = encode_decimal_bytes(*mantissa, *scale);
                b_dec.append_value(encoded).map_err(MesoError::Arrow)?;
                8
            }
            Value::Bytes(val) => {
                b_bytes.append_value(val);
                9
            }
        };

        if active_idx != 0 {
            b_bool.append_null();
        }
        if active_idx != 1 {
            b_int.append_null();
        }
        if active_idx != 2 {
            b_float.append_null();
        }
        if active_idx != 3 {
            b_str.append_null();
        }
        if active_idx != 4 {
            b_ref.append_null();
        }
        if active_idx != 5 {
            b_time.append_null();
        }
        if active_idx != 6 {
            b_uuid.append_null();
        }
        if active_idx != 7 {
            b_kw.append_null();
        }
        if active_idx != 8 {
            b_dec.append_null();
        }
        if active_idx != 9 {
            b_bytes.append_null();
        }

        Ok(())
    }

    pub fn finish(&mut self) -> Result<RecordBatch> {
        RecordBatch::try_new(
            self.schema.clone(),
            vec![
                Arc::new(self.e.finish()),
                Arc::new(self.ident.finish()),
                Arc::new(self.op.finish()),
                Arc::new(self.valid_time.finish()),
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
                Arc::new(self.cas_bool.finish()),
                Arc::new(self.cas_int.finish()),
                Arc::new(self.cas_float.finish()),
                Arc::new(self.cas_str.finish()),
                Arc::new(self.cas_ref.finish()),
                Arc::new(self.cas_time.finish()),
                Arc::new(self.cas_uuid.finish()),
                Arc::new(self.cas_kw.finish()),
                Arc::new(self.cas_dec.finish()),
                Arc::new(self.cas_bytes.finish()),
            ],
        )
        .map_err(MesoError::Arrow)
    }
}

fn downcast_col<'a, T: 'static>(batch: &'a RecordBatch, idx: usize, name: &str) -> Result<&'a T> {
    let col = batch.columns().get(idx).ok_or_else(|| {
        MesoError::InvalidWirePayload(format!("Missing column {} ('{}')", idx, name))
    })?;
    col.as_any().downcast_ref::<T>().ok_or_else(|| {
        MesoError::InvalidWirePayload(format!(
            "Column {} ('{}') has unexpected Arrow DataType {:?}",
            idx,
            name,
            col.data_type()
        ))
    })
}

/// Decodes an inbound Arrow RecordBatch from the wire back into discrete Fact structs for the Transactor.
pub fn parse_wire_batch(batch: &RecordBatch) -> Result<Vec<Fact>> {
    if batch.num_columns() != WIRE_COL_COUNT {
        return Err(MesoError::InvalidWirePayload(format!(
            "Expected {} columns in wire batch, got {}",
            WIRE_COL_COUNT,
            batch.num_columns()
        )));
    }

    let num_rows = batch.num_rows();
    let mut facts = Vec::with_capacity(num_rows);

    let e_col: &UInt64Array = downcast_col(batch, WIRE_COL_E, "e")?;
    let ident_col: &StringArray = downcast_col(batch, WIRE_COL_IDENT, "ident")?;
    let op_col: &BooleanArray = downcast_col(batch, WIRE_COL_OP, "op")?;
    let valid_time_col: &TimestampMicrosecondArray =
        downcast_col(batch, WIRE_COL_VALID_TIME, "valid_time")?;

    // Primary Value Columns
    let v_bool: &BooleanArray = downcast_col(batch, WIRE_COL_V_BOOL, "v_bool")?;
    let v_int: &Int64Array = downcast_col(batch, WIRE_COL_V_INT, "v_int")?;
    let v_float: &Float64Array = downcast_col(batch, WIRE_COL_V_FLOAT, "v_float")?;
    let v_str: &StringArray = downcast_col(batch, WIRE_COL_V_STR, "v_str")?;
    let v_ref: &UInt64Array = downcast_col(batch, WIRE_COL_V_REF, "v_ref")?;
    let v_time: &TimestampMicrosecondArray = downcast_col(batch, WIRE_COL_V_TIME, "v_time")?;
    let v_uuid: &FixedSizeBinaryArray = downcast_col(batch, WIRE_COL_V_UUID, "v_uuid")?;
    let v_kw: &StringArray = downcast_col(batch, WIRE_COL_V_KW, "v_kw")?;
    let v_dec: &FixedSizeBinaryArray = downcast_col(batch, WIRE_COL_V_DEC, "v_dec")?;
    let v_bytes: &BinaryArray = downcast_col(batch, WIRE_COL_V_BYTES, "v_bytes")?;

    // CAS Columns
    let c_bool: &BooleanArray = downcast_col(batch, WIRE_COL_CAS_BOOL, "cas_bool")?;
    let c_int: &Int64Array = downcast_col(batch, WIRE_COL_CAS_INT, "cas_int")?;
    let c_float: &Float64Array = downcast_col(batch, WIRE_COL_CAS_FLOAT, "cas_float")?;
    let c_str: &StringArray = downcast_col(batch, WIRE_COL_CAS_STR, "cas_str")?;
    let c_ref: &UInt64Array = downcast_col(batch, WIRE_COL_CAS_REF, "cas_ref")?;
    let c_time: &TimestampMicrosecondArray = downcast_col(batch, WIRE_COL_CAS_TIME, "cas_time")?;
    let c_uuid: &FixedSizeBinaryArray = downcast_col(batch, WIRE_COL_CAS_UUID, "cas_uuid")?;
    let c_kw: &StringArray = downcast_col(batch, WIRE_COL_CAS_KW, "cas_kw")?;
    let c_dec: &FixedSizeBinaryArray = downcast_col(batch, WIRE_COL_CAS_DEC, "cas_dec")?;
    let c_bytes: &BinaryArray = downcast_col(batch, WIRE_COL_CAS_BYTES, "cas_bytes")?;

    for row in 0..num_rows {
        if e_col.is_null(row) {
            return Err(MesoError::InvalidWirePayload(format!(
                "Row {}: non-nullable column 'e' is null",
                row
            )));
        }
        if ident_col.is_null(row) {
            return Err(MesoError::InvalidWirePayload(format!(
                "Row {}: non-nullable column 'ident' is null",
                row
            )));
        }
        if op_col.is_null(row) {
            return Err(MesoError::InvalidWirePayload(format!(
                "Row {}: non-nullable column 'op' is null",
                row
            )));
        }

        let v = extract_value(
            row, v_bool, v_int, v_float, v_str, v_ref, v_time, v_uuid, v_kw, v_dec, v_bytes,
        )?
        .ok_or_else(|| {
            MesoError::InvalidWirePayload(format!("Row {}: wire batch missing primary value", row))
        })?;

        let cas_old_v = extract_value(
            row, c_bool, c_int, c_float, c_str, c_ref, c_time, c_uuid, c_kw, c_dec, c_bytes,
        )?;

        let valid_time = if valid_time_col.is_null(row) {
            None
        } else {
            Some(valid_time_col.value(row))
        };

        facts.push(Fact {
            e: e_col.value(row),
            ident: ident_col.value(row).to_string(),
            v,
            op: op_col.value(row),
            cas_old_v,
            valid_time,
        });
    }

    Ok(facts)
}

#[allow(clippy::too_many_arguments)]
fn extract_value(
    row: usize,
    b_bool: &BooleanArray,
    b_int: &Int64Array,
    b_float: &Float64Array,
    b_str: &StringArray,
    b_ref: &UInt64Array,
    b_time: &TimestampMicrosecondArray,
    b_uuid: &FixedSizeBinaryArray,
    b_kw: &StringArray,
    b_dec: &FixedSizeBinaryArray,
    b_bytes: &BinaryArray,
) -> Result<Option<Value>> {
    let mut found: Option<Value> = None;
    let mut count = 0usize;

    if !b_bool.is_null(row) {
        found = Some(Value::Boolean(b_bool.value(row)));
        count += 1;
    }
    if !b_int.is_null(row) {
        found = Some(Value::Int64(b_int.value(row)));
        count += 1;
    }
    if !b_float.is_null(row) {
        found = Some(Value::Float64(canonicalize_f64(b_float.value(row))));
        count += 1;
    }
    if !b_str.is_null(row) {
        found = Some(Value::String(b_str.value(row).to_string()));
        count += 1;
    }
    if !b_ref.is_null(row) {
        found = Some(Value::Ref(b_ref.value(row)));
        count += 1;
    }
    if !b_time.is_null(row) {
        found = Some(Value::Timestamp(b_time.value(row)));
        count += 1;
    }
    if !b_uuid.is_null(row) {
        let slice = b_uuid.value(row);
        let uuid: [u8; 16] = slice.try_into().map_err(|_| {
            MesoError::InvalidWirePayload(format!(
                "Row {}: UUID byte length expected 16, got {}",
                row,
                slice.len()
            ))
        })?;
        found = Some(Value::Uuid(uuid));
        count += 1;
    }
    if !b_kw.is_null(row) {
        found = Some(Value::Keyword(b_kw.value(row).to_string()));
        count += 1;
    }
    if !b_dec.is_null(row) {
        let slice = b_dec.value(row);
        let (mantissa, scale) = decode_decimal_bytes(slice)
            .map_err(|e| MesoError::InvalidWirePayload(format!("Row {}: {}", row, e)))?;
        found = Some(Value::Decimal { mantissa, scale });
        count += 1;
    }
    if !b_bytes.is_null(row) {
        found = Some(Value::Bytes(b_bytes.value(row).to_vec()));
        count += 1;
    }

    if count > 1 {
        return Err(MesoError::InvalidWirePayload(format!(
            "Row {}: expected at most one non-null value column, found {}",
            row, count
        )));
    }

    Ok(found)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_wire_batch_round_trip() {
        let mut builder = WireBatchBuilder::new(10);

        let fact_1 = Fact {
            e: 42,
            ident: ":user/name".into(),
            v: Value::String("Alice".into()),
            op: true,
            cas_old_v: Some(Value::String("Alicia".into())),
            valid_time: None,
        };

        let fact_2 = Fact {
            e: 99,
            ident: ":user/age".into(),
            v: Value::Int64(30),
            op: false,
            cas_old_v: None,
            valid_time: Some(1500000000),
        };

        builder.append(&fact_1).unwrap();
        builder.append(&fact_2).unwrap();

        let batch = builder.finish().unwrap();
        assert_eq!(batch.num_rows(), 2);
        assert_eq!(batch.num_columns(), WIRE_COL_COUNT);

        let decoded_facts = parse_wire_batch(&batch).unwrap();
        assert_eq!(decoded_facts.len(), 2);

        assert_eq!(decoded_facts[0].e, 42);
        assert_eq!(decoded_facts[0].ident, ":user/name");
        assert_eq!(decoded_facts[0].v, Value::String("Alice".into()));
        assert!(decoded_facts[0].op);
        assert_eq!(
            decoded_facts[0].cas_old_v,
            Some(Value::String("Alicia".into()))
        );
        assert_eq!(decoded_facts[0].valid_time, None);

        assert_eq!(decoded_facts[1].e, 99);
        assert_eq!(decoded_facts[1].ident, ":user/age");
        assert_eq!(decoded_facts[1].v, Value::Int64(30));
        assert!(!decoded_facts[1].op);
        assert_eq!(decoded_facts[1].cas_old_v, None);
        assert_eq!(decoded_facts[1].valid_time, Some(1500000000));
    }

    #[test]
    fn test_wire_batch_all_value_variants() {
        let mut builder = WireBatchBuilder::new(12);
        let uuid_bytes = [8u8; 16];

        let facts = vec![
            Fact {
                e: 1,
                ident: ":type/bool".into(),
                v: Value::Boolean(true),
                op: true,
                cas_old_v: None,
                valid_time: None,
            },
            Fact {
                e: 2,
                ident: ":type/int".into(),
                v: Value::Int64(-42),
                op: true,
                cas_old_v: None,
                valid_time: None,
            },
            Fact {
                e: 3,
                ident: ":type/float".into(),
                v: Value::Float64(-0.0),
                op: true,
                cas_old_v: None,
                valid_time: None,
            },
            Fact {
                e: 4,
                ident: ":type/str".into(),
                v: Value::String("Data".into()),
                op: true,
                cas_old_v: None,
                valid_time: None,
            },
            Fact {
                e: 5,
                ident: ":type/ref".into(),
                v: Value::Ref(999),
                op: true,
                cas_old_v: None,
                valid_time: None,
            },
            Fact {
                e: 6,
                ident: ":type/inst".into(),
                v: Value::Timestamp(1700000000),
                op: true,
                cas_old_v: None,
                valid_time: None,
            },
            Fact {
                e: 7,
                ident: ":type/uuid".into(),
                v: Value::Uuid(uuid_bytes),
                op: true,
                cas_old_v: None,
                valid_time: None,
            },
            Fact {
                e: 8,
                ident: ":type/kw".into(),
                v: Value::Keyword(":status/active".into()),
                op: true,
                cas_old_v: Some(Value::Keyword(":status/pending".into())),
                valid_time: None,
            },
            Fact {
                e: 9,
                ident: ":type/dec".into(),
                v: Value::decimal(12350, 2),
                op: true,
                cas_old_v: Some(Value::decimal(10000, 2)),
                valid_time: None,
            },
            Fact {
                e: 10,
                ident: ":type/bytes".into(),
                v: Value::Bytes(vec![0xde, 0xad, 0xbe, 0xef]),
                op: true,
                cas_old_v: Some(Value::Bytes(vec![0x01, 0x02])),
                valid_time: None,
            },
        ];

        for fact in &facts {
            builder.append(fact).unwrap();
        }

        let batch = builder.finish().unwrap();
        assert_eq!(batch.num_rows(), 10);

        let decoded = parse_wire_batch(&batch).unwrap();
        assert_eq!(decoded.len(), 10);

        for (i, original) in facts.iter().enumerate() {
            assert_eq!(decoded[i].e, original.e);
            assert_eq!(decoded[i].ident, original.ident);
            assert_eq!(
                decoded[i].v, original.v,
                "Mismatch on value variant index {}",
                i
            );
            assert_eq!(decoded[i].cas_old_v, original.cas_old_v);
        }

        // Verify -0.0 was canonicalized to +0.0
        if let Value::Float64(f) = decoded[2].v {
            assert_eq!(f.to_bits(), 0.0_f64.to_bits());
        } else {
            panic!("Expected Float64");
        }
    }

    #[test]
    fn test_wire_batch_empty_payload() {
        let mut builder = WireBatchBuilder::new(10);

        let batch = builder.finish().unwrap();
        assert_eq!(batch.num_rows(), 0);

        let decoded = parse_wire_batch(&batch).unwrap();
        assert!(decoded.is_empty());
    }

    #[test]
    fn test_wire_batch_mixed_cas_alignment() {
        let mut builder = WireBatchBuilder::new(10);

        let facts = vec![
            Fact {
                e: 1,
                ident: ":test/a".into(),
                v: Value::Int64(1),
                op: true,
                cas_old_v: Some(Value::Int64(0)),
                valid_time: None,
            },
            Fact {
                e: 2,
                ident: ":test/b".into(),
                v: Value::String("B".into()),
                op: true,
                cas_old_v: None,
                valid_time: None,
            },
            Fact {
                e: 3,
                ident: ":test/c".into(),
                v: Value::Ref(100),
                op: true,
                cas_old_v: Some(Value::Ref(99)),
                valid_time: None,
            },
        ];

        for fact in &facts {
            builder.append(fact).unwrap();
        }

        let batch = builder.finish().unwrap();
        let decoded = parse_wire_batch(&batch).unwrap();

        assert_eq!(decoded.len(), 3);
        assert_eq!(decoded[0].cas_old_v, Some(Value::Int64(0)));
        assert_eq!(decoded[1].cas_old_v, None);
        assert_eq!(decoded[2].cas_old_v, Some(Value::Ref(99)));
    }

    #[test]
    fn test_wire_batch_auto_expansion() {
        let initial_capacity = 2;
        let target_rows = 100;
        let mut builder = WireBatchBuilder::new(initial_capacity);

        for i in 0..target_rows {
            let fact = Fact {
                e: i as u64,
                ident: ":sys/scale".into(),
                v: Value::Int64(i as i64),
                op: true,
                cas_old_v: None,
                valid_time: None,
            };
            builder.append(&fact).unwrap();
        }

        let batch = builder.finish().unwrap();
        assert_eq!(batch.num_rows(), target_rows as usize);

        let decoded = parse_wire_batch(&batch).unwrap();
        assert_eq!(decoded.len(), target_rows as usize);
        assert_eq!(decoded[0].e, 0);
        assert_eq!(decoded[99].e, 99);
        assert_eq!(decoded[99].v, Value::Int64(99));
    }

    #[test]
    fn test_wire_batch_malformed_column_count_no_panic() {
        let schema = Arc::new(Schema::new(vec![Field::new("e", DataType::UInt64, false)]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(UInt64Array::from(vec![1u64]))]).unwrap();

        let res = parse_wire_batch(&batch);
        assert!(matches!(res, Err(MesoError::InvalidWirePayload(_))));
    }

    #[test]
    fn test_wire_batch_malformed_column_type_no_panic() {
        // 24 columns, but column 0 ('e') has Int64 instead of UInt64
        let mut fields = Vec::with_capacity(WIRE_COL_COUNT);
        let mut cols: Vec<ArrayRef> = Vec::with_capacity(WIRE_COL_COUNT);
        for i in 0..WIRE_COL_COUNT {
            fields.push(Field::new(format!("c{}", i), DataType::Int64, true));
            cols.push(Arc::new(Int64Array::from(vec![Some(1i64)])));
        }
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).unwrap();

        let res = parse_wire_batch(&batch);
        assert!(matches!(res, Err(MesoError::InvalidWirePayload(_))));
    }
}

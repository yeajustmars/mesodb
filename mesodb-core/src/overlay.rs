// mesodb-core/src/overlay.rs

use ahash::AHashMap;
use arrow::{
    array::{
        Array, BinaryArray, BooleanArray, FixedSizeBinaryArray, Float64Array, Int64Array,
        StringArray, TimestampMicrosecondArray, UInt32Array, UInt64Array,
    },
    record_batch::RecordBatch,
};
use std::collections::BTreeMap;

use crate::{
    bitmap::hash_value,
    error::MesoError,
    memtable::{
        COL_A, COL_E, COL_OP, COL_V_BOOL, COL_V_BYTES, COL_V_DEC, COL_V_FLOAT, COL_V_INT, COL_V_KW,
        COL_V_REF, COL_V_STR, COL_V_TIME, COL_V_UUID, COL_VALID_FROM,
    },
    page::encode_value_sort_key,
    schema::{Cardinality, SchemaMap},
    types::{AttributeId, EntityId, Result, Value, decode_decimal_bytes},
};

/// Tracks the highest non-future `valid_from` (`valid_from <= tx_time`) applied to "Now" state
/// so out-of-order retroactive writes (`t_earlier < t_later`) never overwrite newer "Now" values.
#[derive(Debug, Clone, Default)]
pub struct NowVtTracker {
    pub one: AHashMap<(EntityId, AttributeId), i64>,
    pub many: AHashMap<(EntityId, AttributeId, u128), i64>,
}

#[derive(Debug, Clone, Default)]
pub struct RamOverlay {
    /// Cardinality::One uses hash = 0; Cardinality::Many uses hash = hash_value(v).
    /// `Some(v)` = live assertion in RAM; `None` = live retraction shadowing disk.
    pub eavt: BTreeMap<(EntityId, AttributeId, u128), Option<Value>>,
    pub aevt: BTreeMap<(AttributeId, EntityId, u128), Option<Value>>,
    /// (a, v_sort, v_tie, e) -> Some(v) or None (retraction)
    pub avet: BTreeMap<(AttributeId, u64, u64, EntityId), Option<Value>>,
    /// (target_e, a, source_e) -> true (added) / false (retracted)
    pub vaet: BTreeMap<(EntityId, AttributeId, EntityId), bool>,
    latest_vt: NowVtTracker,
}

impl RamOverlay {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_base_vt(base: &NowVtTracker) -> Self {
        Self {
            latest_vt: base.clone(),
            ..Self::default()
        }
    }

    pub fn is_empty(&self) -> bool {
        self.eavt.is_empty() && self.aevt.is_empty() && self.avet.is_empty() && self.vaet.is_empty()
    }

    /// Applies an Arrow `RecordBatch` of datoms into the overlay, gating on
    /// `valid_from <= now_watermark` and skipping out-of-order retroactive writes
    /// where a newer valid-time entry (`t_later > valid_from`) already exists.
    pub fn apply_batch(
        &mut self,
        batch: &RecordBatch,
        schema: &SchemaMap,
        now_watermark: i64,
    ) -> Result<()> {
        if batch.num_rows() == 0 {
            return Ok(());
        }

        let e_col = batch
            .column(COL_E)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .ok_or_else(|| MesoError::Serialization("Missing e column".into()))?;
        let a_col = batch
            .column(COL_A)
            .as_any()
            .downcast_ref::<UInt32Array>()
            .ok_or_else(|| MesoError::Serialization("Missing a column".into()))?;
        let v_bool = batch
            .column(COL_V_BOOL)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| MesoError::Serialization("Missing v_bool".into()))?;
        let v_int = batch
            .column(COL_V_INT)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| MesoError::Serialization("Missing v_int".into()))?;
        let v_float = batch
            .column(COL_V_FLOAT)
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| MesoError::Serialization("Missing v_float".into()))?;
        let v_str = batch
            .column(COL_V_STR)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| MesoError::Serialization("Missing v_str".into()))?;
        let v_ref = batch
            .column(COL_V_REF)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .ok_or_else(|| MesoError::Serialization("Missing v_ref".into()))?;
        let v_time = batch
            .column(COL_V_TIME)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .ok_or_else(|| MesoError::Serialization("Missing v_time".into()))?;
        let v_uuid = batch
            .column(COL_V_UUID)
            .as_any()
            .downcast_ref::<FixedSizeBinaryArray>()
            .ok_or_else(|| MesoError::Serialization("Missing v_uuid".into()))?;
        let v_kw = batch
            .column(COL_V_KW)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| MesoError::Serialization("Missing v_kw".into()))?;
        let v_dec = batch
            .column(COL_V_DEC)
            .as_any()
            .downcast_ref::<FixedSizeBinaryArray>()
            .ok_or_else(|| MesoError::Serialization("Missing v_dec".into()))?;
        let v_bytes = batch
            .column(COL_V_BYTES)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .ok_or_else(|| MesoError::Serialization("Missing v_bytes".into()))?;
        let op_col = batch
            .column(COL_OP)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| MesoError::Serialization("Missing op column".into()))?;
        let valid_from_col = batch
            .column(COL_VALID_FROM)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .ok_or_else(|| MesoError::Serialization("Missing valid_from column".into()))?;

        for i in 0..batch.num_rows() {
            let valid_from = valid_from_col.value(i);
            if valid_from > now_watermark {
                continue;
            }

            let e = e_col.value(i);
            let a = a_col.value(i);
            let op = op_col.value(i);

            let val = if v_bool.is_valid(i) {
                Value::Boolean(v_bool.value(i))
            } else if v_int.is_valid(i) {
                Value::Int64(v_int.value(i))
            } else if v_float.is_valid(i) {
                Value::Float64(v_float.value(i))
            } else if v_str.is_valid(i) {
                Value::String(v_str.value(i).to_string())
            } else if v_ref.is_valid(i) {
                Value::Ref(v_ref.value(i))
            } else if v_time.is_valid(i) {
                Value::Timestamp(v_time.value(i))
            } else if v_uuid.is_valid(i) {
                let bytes: [u8; 16] = v_uuid
                    .value(i)
                    .try_into()
                    .map_err(|_| MesoError::Serialization("Invalid 16-byte UUID".into()))?;
                Value::Uuid(bytes)
            } else if v_kw.is_valid(i) {
                Value::Keyword(v_kw.value(i).to_string())
            } else if v_dec.is_valid(i) {
                let (mantissa, scale) = decode_decimal_bytes(v_dec.value(i))?;
                Value::Decimal { mantissa, scale }
            } else if v_bytes.is_valid(i) {
                Value::Bytes(v_bytes.value(i).to_vec())
            } else {
                continue;
            };

            let is_many = schema
                .get_by_id(a)
                .is_some_and(|attr| attr.cardinality == Cardinality::Many);

            let v_sort = encode_value_sort_key(&val);
            let v_hash = hash_value(&val);
            let v_tie = v_hash as u64;

            if is_many {
                if self
                    .latest_vt
                    .many
                    .get(&(e, a, v_hash))
                    .is_some_and(|&t_later| t_later > valid_from)
                {
                    continue;
                }
                self.latest_vt.many.insert((e, a, v_hash), valid_from);

                if op {
                    self.eavt.insert((e, a, v_hash), Some(val.clone()));
                    self.aevt.insert((a, e, v_hash), Some(val.clone()));
                    self.avet.insert((a, v_sort, v_tie, e), Some(val.clone()));
                    if let Value::Ref(target_e) = val {
                        self.vaet.insert((target_e, a, e), true);
                    }
                } else {
                    self.eavt.insert((e, a, v_hash), None);
                    self.aevt.insert((a, e, v_hash), None);
                    self.avet.insert((a, v_sort, v_tie, e), None);
                    if let Value::Ref(target_e) = val {
                        self.vaet.insert((target_e, a, e), false);
                    }
                }
            } else {
                if self
                    .latest_vt
                    .one
                    .get(&(e, a))
                    .is_some_and(|&t_later| t_later > valid_from)
                {
                    continue;
                }
                self.latest_vt.one.insert((e, a), valid_from);

                if op {
                    // If overwriting an existing Cardinality::One value in RAM, tombstone its old AVET/VAET entries.
                    if let Some(Some(prev_v)) = self.eavt.get(&(e, a, 0))
                        && prev_v != &val
                    {
                        let prev_sort = encode_value_sort_key(prev_v);
                        let prev_tie = hash_value(prev_v) as u64;
                        self.avet.insert((a, prev_sort, prev_tie, e), None);
                        if let Value::Ref(prev_target) = prev_v {
                            self.vaet.insert((*prev_target, a, e), false);
                        }
                    }

                    self.eavt.insert((e, a, 0), Some(val.clone()));
                    self.aevt.insert((a, e, 0), Some(val.clone()));
                    self.avet.insert((a, v_sort, v_tie, e), Some(val.clone()));
                    if let Value::Ref(target_e) = val {
                        self.vaet.insert((target_e, a, e), true);
                    }
                } else {
                    if let Some(Some(prev_v)) = self.eavt.get(&(e, a, 0))
                        && prev_v != &val
                    {
                        continue;
                    }
                    self.eavt.insert((e, a, 0), None);
                    self.aevt.insert((a, e, 0), None);
                    self.avet.insert((a, v_sort, v_tie, e), None);
                    if let Value::Ref(target_e) = val {
                        self.vaet.insert((target_e, a, e), false);
                    }
                }
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{datom::Datom, memtable::MemTable, schema::ValueType};

    #[test]
    fn test_overlay_cardinality_one_overwrite_tombstones_and_retract() {
        let mut schema = SchemaMap::new();
        let a_name = schema
            .add_attribute(":user/name", ValueType::String, false)
            .id;
        let a_org = schema.add_attribute(":user/org", ValueType::Ref, false).id;

        let mut mt = MemTable::new(4);
        mt.append(Datom::assert(
            1,
            a_name,
            Value::String("Alice".into()),
            1,
            100,
            100,
        ));
        mt.append(Datom::assert(1, a_org, Value::Ref(10), 1, 100, 100));
        // Overwrite without explicit retraction datom to verify RAM overwrite tombstoning
        mt.append(Datom::assert(
            1,
            a_name,
            Value::String("Alicia".into()),
            2,
            200,
            200,
        ));
        mt.append(Datom::assert(1, a_org, Value::Ref(20), 2, 200, 200));
        let batch = mt.finish().unwrap();

        let mut overlay = RamOverlay::new();
        overlay.apply_batch(&batch, &schema, 200).unwrap();

        assert_eq!(
            overlay.eavt.get(&(1, a_name, 0)),
            Some(&Some(Value::String("Alicia".into())))
        );
        let old_name = Value::String("Alice".into());
        assert_eq!(
            overlay.avet.get(&(
                a_name,
                encode_value_sort_key(&old_name),
                hash_value(&old_name) as u64,
                1
            )),
            Some(&None)
        );
        assert_eq!(overlay.vaet.get(&(10, a_org, 1)), Some(&false));
        assert_eq!(overlay.vaet.get(&(20, a_org, 1)), Some(&true));

        // Now retract :user/name
        let mut mt2 = MemTable::new(1);
        mt2.append(Datom::retract(
            1,
            a_name,
            Value::String("Alicia".into()),
            3,
            300,
            300,
        ));
        overlay
            .apply_batch(&mt2.finish().unwrap(), &schema, 300)
            .unwrap();
        assert_eq!(overlay.eavt.get(&(1, a_name, 0)), Some(&None));
    }

    #[test]
    fn test_overlay_valid_time_gating_ignores_future_facts() {
        let mut schema = SchemaMap::new();
        let a_name = schema
            .add_attribute(":user/name", ValueType::String, false)
            .id;

        let mut mt = MemTable::new(2);
        mt.append(Datom::assert(
            1,
            a_name,
            Value::String("Now".into()),
            1,
            1_000,
            1_000,
        ));
        mt.append(Datom::assert(
            2,
            a_name,
            Value::String("Future".into()),
            1,
            1_000,
            10_000_000_000,
        ));
        let batch = mt.finish().unwrap();

        let mut overlay = RamOverlay::new();
        overlay.apply_batch(&batch, &schema, 1_000).unwrap();

        assert_eq!(
            overlay.eavt.get(&(1, a_name, 0)),
            Some(&Some(Value::String("Now".into())))
        );
        assert_eq!(overlay.eavt.get(&(2, a_name, 0)), None);
    }

    #[test]
    fn test_overlay_cardinality_many_assert_and_retract() {
        let mut schema = SchemaMap::new();
        let a_tag = schema
            .add_attribute_with_cardinality(
                ":post/tag",
                ValueType::String,
                false,
                Cardinality::Many,
            )
            .id;

        let v1 = Value::String("rust".into());
        let v2 = Value::String("db".into());

        let mut mt = MemTable::new(3);
        mt.append(Datom::assert(5, a_tag, v1.clone(), 1, 100, 100));
        mt.append(Datom::assert(5, a_tag, v2.clone(), 1, 100, 100));
        mt.append(Datom::retract(5, a_tag, v1.clone(), 2, 200, 200));

        let mut overlay = RamOverlay::new();
        overlay
            .apply_batch(&mt.finish().unwrap(), &schema, 200)
            .unwrap();

        assert_eq!(overlay.eavt.get(&(5, a_tag, hash_value(&v1))), Some(&None));
        assert_eq!(
            overlay.eavt.get(&(5, a_tag, hash_value(&v2))),
            Some(&Some(v2))
        );
    }
}

// mesodb-core/src/overlay.rs

//! In-memory `BTreeMap` "Now" index overlay (`RamOverlay`) and valid-time watermark tracker (`NowVtTracker`).
//!
//! # Bitemporal Gating Invariants
//! - **Future-Fact Exclusion:** `RamOverlay::apply_batch` skips any row with `valid_from > now_watermark`
//!   so "Now" lookups never expose future-scheduled assertions.
//! - **Retroactive Write Protection:** `NowVtTracker` records the highest applied `valid_from` per
//!   `(e, a)` (`Cardinality::One`) or `(e, a, v_hash)` (`Cardinality::Many`); out-of-order backdated
//!   writes (`valid_from < t_later`) are ignored so historical corrections never overwrite newer "Now" state.
//! - **Disk Shadowing:** `None` in `eavt`/`aevt`/`avet` and `false` in `vaet` represent live retractions
//!   that shadow older persisted `B+Tree` entries. Overwriting a `Cardinality::One` value in RAM
//!   automatically tombstones its superseded `avet` and `vaet` entries.

use std::{collections::BTreeMap, sync::Arc};

use ahash::AHashMap;
use arrow::{
    array::{
        Array, BinaryArray, BooleanArray, FixedSizeBinaryArray, Float64Array, Int64Array,
        StringArray, TimestampMicrosecondArray, UInt32Array, UInt64Array,
    },
    record_batch::RecordBatch,
};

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

#[cfg(test)]
#[path = "tests/overlay_tests.rs"]
mod tests;

/// Tracks the highest non-future `valid_from` (`valid_from <= now_watermark`) applied to "Now" state.
///
/// Prevents out-of-order retroactive writes (`t_earlier < t_later`) from overwriting newer "Now" values.
/// *(replaces existing doc comment)*
#[derive(Debug, Clone, Default)]
pub struct NowVtTracker {
    /// Highest applied `valid_from` per `(EntityId, AttributeId)` for `Cardinality::One` attributes.
    pub one: AHashMap<(EntityId, AttributeId), i64>,
    /// Highest applied `valid_from` per `(EntityId, AttributeId, hash_value(v))` for `Cardinality::Many` attributes.
    pub many: AHashMap<(EntityId, AttributeId, u128), i64>,
}

/// Ordered in-memory overlay mirroring the four on-disk covering indexes (`EAVT`, `AEVT`, `AVET`, `VAET`).
///
/// Used both for uncompacted committed tail batches and zero-IO speculative transactions.
#[derive(Debug, Clone, Default)]
pub struct RamOverlay {
    /// `Cardinality::One` uses hash = 0; `Cardinality::Many` uses hash = `hash_value(v)`.
    /// `Some(v)` = live assertion in RAM; `None` = live retraction shadowing disk.
    pub eavt: BTreeMap<(EntityId, AttributeId, u128), Option<Value>>,
    pub aevt: BTreeMap<(AttributeId, EntityId, u128), Option<Value>>,
    /// (a, `v_sort`, `v_tie`, e) -> Some(v) or None (retraction)
    pub avet: BTreeMap<(AttributeId, u64, u64, EntityId), Option<Value>>,
    /// (`target_e`, a, `source_e`) -> true (added) / false (retracted)
    pub vaet: BTreeMap<(EntityId, AttributeId, EntityId), bool>,
    base_vt: Option<Arc<NowVtTracker>>,
    latest_vt: NowVtTracker,
}

impl RamOverlay {
    /// Creates an empty [`RamOverlay`] with an empty [`NowVtTracker`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates an empty [`RamOverlay`] seeded with a baseline [`NowVtTracker`] from the committed database state.
    pub fn with_base_vt(base: &NowVtTracker) -> Self {
        Self::with_shared_base_vt(Arc::new(base.clone()))
    }

    /// Creates an empty [`RamOverlay`] sharing an immutable baseline [`NowVtTracker`] without cloning its maps.
    pub(crate) fn with_shared_base_vt(base: Arc<NowVtTracker>) -> Self {
        let base_vt = if base.one.is_empty() && base.many.is_empty() {
            None
        } else {
            Some(base)
        };
        Self {
            base_vt,
            ..Self::default()
        }
    }

    /// Attaches a shared baseline [`NowVtTracker`] if no non-empty baseline is already present.
    pub(crate) fn set_shared_base_vt_if_absent(&mut self, base: Arc<NowVtTracker>) {
        if self
            .base_vt
            .as_ref()
            .is_none_or(|b| b.one.is_empty() && b.many.is_empty())
            && (!base.one.is_empty() || !base.many.is_empty())
        {
            self.base_vt = Some(base);
        }
    }

    #[inline]
    fn latest_one_vt(&self, e: EntityId, a: AttributeId) -> Option<i64> {
        self.latest_vt.one.get(&(e, a)).copied().or_else(|| {
            self.base_vt
                .as_ref()
                .and_then(|b| b.one.get(&(e, a)).copied())
        })
    }

    #[inline]
    fn latest_many_vt(&self, e: EntityId, a: AttributeId, v_hash: u128) -> Option<i64> {
        self.latest_vt
            .many
            .get(&(e, a, v_hash))
            .copied()
            .or_else(|| {
                self.base_vt
                    .as_ref()
                    .and_then(|b| b.many.get(&(e, a, v_hash)).copied())
            })
    }

    /// Returns `true` if all four in-memory overlay maps (`eavt`, `aevt`, `avet`, `vaet`) are empty.
    pub fn is_empty(&self) -> bool {
        self.eavt.is_empty() && self.aevt.is_empty() && self.avet.is_empty() && self.vaet.is_empty()
    }

    /// Applies an Arrow `RecordBatch` of datoms into the overlay, gating on `valid_from <= now_watermark`.
    ///
    /// Skips future-dated rows and out-of-order retroactive writes where a newer `valid_from` has
    /// already been applied in `latest_vt`, and tombstones overwritten `Cardinality::One` `AVET`/`VAET` entries.
    ///
    /// # Errors
    /// Returns [`MesoError::Serialization`] if required Arrow columns are missing or have unexpected types/lengths.
    /// *(replaces existing doc comment)*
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
            #[allow(
                clippy::cast_possible_truncation,
                reason = "intentional low 64-bit tie-breaker from 128-bit value hash"
            )]
            let v_tie = v_hash as u64;

            if is_many {
                if self
                    .latest_many_vt(e, a, v_hash)
                    .is_some_and(|t_later| t_later > valid_from)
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
                    .latest_one_vt(e, a)
                    .is_some_and(|t_later| t_later > valid_from)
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
                        #[allow(
                            clippy::cast_possible_truncation,
                            reason = "intentional low 64-bit tie-breaker from 128-bit value hash"
                        )]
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

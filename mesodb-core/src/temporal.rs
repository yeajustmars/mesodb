// mesodb-core/src/temporal.rs

//! Bitemporal Parquet + RAM scan, streaming history, and 1D `as_of` aggregation engine.
//!
//! Coordinates three storage tiers (`compacted_meta`, `volatile_meta`, and `ram_batches`)
//! with file-level and row-group `ZoneMap` pruning, Split Block Bloom Filter (`SBBF`)
//! pruning on `COL_E` and `COL_A`, and `ProjectionMask` late materialization. Provides:
//! - General snapshot and 5-tuple audit scans (`scan_temporal_cached`).
//! - Zero-`DatomRow` direct columnar history streaming and distinct `u64` counting
//!   (`stream_history_columns`, `count_history_distinct_u64`).
//! - Vectorized 1D point-in-time `as_of` Parquet aggregation (`aggregate_as_of_1d`)
//!   using `:with`-compliant unboxed primitive accumulators (`UnboxedUngroupedAgg`).

use std::{fs::File, path::PathBuf, sync::Arc, time::Instant};

use ahash::{AHashMap, AHashSet};
use arrow::{
    array::{
        Array, ArrayRef, BinaryArray, BinaryBuilder, BooleanArray, BooleanBuilder,
        FixedSizeBinaryArray, FixedSizeBinaryBuilder, Float64Array, Float64Builder, Int64Array,
        Int64Builder, StringArray, StringBuilder, TimestampMicrosecondArray,
        TimestampMicrosecondBuilder, UInt32Array, UInt64Array, UInt64Builder,
    },
    record_batch::RecordBatch,
};
use parquet::{
    arrow::{
        ProjectionMask,
        arrow_reader::{
            ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReader,
            ParquetRecordBatchReaderBuilder,
        },
    },
    file::{
        metadata::{PageIndexPolicy, ParquetMetaData},
        statistics::Statistics,
    },
};
use roaring::RoaringTreemap;

use crate::{
    error::MesoError,
    executor::check_deadline,
    memtable::{
        COL_A, COL_E, COL_OP, COL_T, COL_TX_TIME, COL_V_BOOL, COL_V_BYTES, COL_V_DEC, COL_V_FLOAT,
        COL_V_INT, COL_V_KW, COL_V_REF, COL_V_STR, COL_V_TIME, COL_V_UUID, COL_VALID_FROM,
        COL_VALID_TO,
    },
    schema::ValueType,
    storage::{
        BatchDecoder, DatomRow, has_retraction_sidecar_format, retraction_sidecar_path,
        sort_timeline_events,
    },
    types::{
        AttributeId, EntityId, Result, TimestampMicros, TxId, Value, canonicalize_f64,
        decode_decimal_bytes, encode_decimal_bytes,
    },
};

#[cfg(test)]
#[path = "tests/temporal_tests.rs"]
mod tests;

/// Default Arrow batch size (`65_536` rows) for Parquet record-batch readers.
pub(crate) const SCAN_BATCH_SIZE: usize = 65_536;

// =============================================================================
// Cached Parquet Metadata & File-Level ZoneMaps (Phase 6B §1)
// =============================================================================

/// Cached Parquet Thrift footer metadata, file-wide min/max `ZoneMap` bounds, and optional `retract-*.parquet` sidecar.
#[derive(Debug, Clone)]
pub struct CachedParquetFile {
    pub path: PathBuf,
    pub reader_meta: ArrowReaderMetadata,
    pub total_rows: u64,
    pub min_e: Option<EntityId>,
    pub max_e: Option<EntityId>,
    pub min_a: Option<AttributeId>,
    pub max_a: Option<AttributeId>,
    pub min_t: Option<TxId>,
    pub max_t: Option<TxId>,
    pub min_tx_time: Option<TimestampMicros>,
    pub min_valid_from: Option<TimestampMicros>,
    pub has_sidecar: bool,
    pub sidecar: Option<Arc<CachedParquetFile>>,
}

struct FileZoneStats {
    total_rows: u64,
    min_e: Option<EntityId>,
    max_e: Option<EntityId>,
    min_a: Option<AttributeId>,
    max_a: Option<AttributeId>,
    min_t: Option<TxId>,
    max_t: Option<TxId>,
    min_tx_time: Option<TimestampMicros>,
    min_valid_from: Option<TimestampMicros>,
}

fn compute_file_zone_stats(meta: &ParquetMetaData) -> FileZoneStats {
    let mut total_rows = 0u64;

    let mut e_ok = true;
    let mut min_e = u64::MAX;
    let mut max_e = 0u64;

    let mut a_ok = true;
    let mut min_a = u32::MAX;
    let mut max_a = 0u32;

    let mut t_ok = true;
    let mut min_t = u64::MAX;
    let mut max_t = 0u64;

    let mut tt_ok = true;
    let mut min_tt = i64::MAX;

    let mut vf_ok = true;
    let mut min_vf = i64::MAX;

    for rg in meta.row_groups() {
        let rows = rg.num_rows();
        if rows <= 0 {
            continue;
        }
        total_rows = total_rows.saturating_add(rows.cast_unsigned());

        if e_ok {
            if let Some(col) = rg.columns().get(COL_E)
                && let Some(Statistics::Int64(stats)) = col.statistics()
                && let (Some(&lo_i), Some(&hi_i)) = (stats.min_opt(), stats.max_opt())
            {
                let lo = lo_i.cast_unsigned();
                let hi = hi_i.cast_unsigned();
                if lo <= hi {
                    min_e = min_e.min(lo);
                    max_e = max_e.max(hi);
                } else {
                    e_ok = false;
                }
            } else {
                e_ok = false;
            }
        }

        if a_ok {
            if let Some(col) = rg.columns().get(COL_A)
                && let Some(Statistics::Int32(stats)) = col.statistics()
                && let (Some(&lo_i), Some(&hi_i)) = (stats.min_opt(), stats.max_opt())
            {
                let lo = lo_i.cast_unsigned();
                let hi = hi_i.cast_unsigned();
                if lo <= hi {
                    min_a = min_a.min(lo);
                    max_a = max_a.max(hi);
                } else {
                    a_ok = false;
                }
            } else {
                a_ok = false;
            }
        }

        if t_ok {
            if let Some(col) = rg.columns().get(COL_T)
                && let Some(Statistics::Int64(stats)) = col.statistics()
                && let (Some(&lo_i), Some(&hi_i)) = (stats.min_opt(), stats.max_opt())
            {
                let lo = lo_i.cast_unsigned();
                let hi = hi_i.cast_unsigned();
                if lo <= hi {
                    min_t = min_t.min(lo);
                    max_t = max_t.max(hi);
                } else {
                    t_ok = false;
                }
            } else {
                t_ok = false;
            }
        }

        if tt_ok {
            if let Some(col) = rg.columns().get(COL_TX_TIME)
                && let Some(Statistics::Int64(stats)) = col.statistics()
                && let Some(&lo) = stats.min_opt()
            {
                min_tt = min_tt.min(lo);
            } else {
                tt_ok = false;
            }
        }

        if vf_ok {
            if let Some(col) = rg.columns().get(COL_VALID_FROM)
                && let Some(Statistics::Int64(stats)) = col.statistics()
                && let Some(&lo) = stats.min_opt()
            {
                min_vf = min_vf.min(lo);
            } else {
                vf_ok = false;
            }
        }
    }

    if total_rows == 0 {
        return FileZoneStats {
            total_rows: 0,
            min_e: None,
            max_e: None,
            min_a: None,
            max_a: None,
            min_t: None,
            max_t: None,
            min_tx_time: None,
            min_valid_from: None,
        };
    }

    FileZoneStats {
        total_rows,
        min_e: e_ok.then_some(min_e),
        max_e: e_ok.then_some(max_e),
        min_a: a_ok.then_some(min_a),
        max_a: a_ok.then_some(max_a),
        min_t: t_ok.then_some(min_t),
        max_t: t_ok.then_some(max_t),
        min_tx_time: tt_ok.then_some(min_tt),
        min_valid_from: vf_ok.then_some(min_vf),
    }
}

impl CachedParquetFile {
    fn load_single(path: PathBuf) -> Result<Self> {
        let file = File::open(&path)?;
        let reader_meta = ArrowReaderMetadata::load(
            &file,
            ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Skip),
        )?;
        let stats = compute_file_zone_stats(reader_meta.metadata());
        let has_sidecar = has_retraction_sidecar_format(reader_meta.metadata());

        Ok(Self {
            path,
            reader_meta,
            total_rows: stats.total_rows,
            min_e: stats.min_e,
            max_e: stats.max_e,
            min_a: stats.min_a,
            max_a: stats.max_a,
            min_t: stats.min_t,
            max_t: stats.max_t,
            min_tx_time: stats.min_tx_time,
            min_valid_from: stats.min_valid_from,
            has_sidecar,
            sidecar: None,
        })
    }

    /// Loads Thrift footer metadata and file-wide `ZoneMaps` once, including any companion
    /// `retract-*.parquet` sidecar file for compacted Parquet files.
    pub fn open(path: PathBuf) -> Result<Self> {
        let mut cached = Self::load_single(path)?;
        if cached.has_sidecar
            && let Some(sc_path) = retraction_sidecar_path(&cached.path)
            && sc_path.exists()
        {
            cached.sidecar = Some(Arc::new(Self::load_single(sc_path)?));
        }
        Ok(cached)
    }

    /// Fast pre-open file-level `ZoneMap` check (nanoseconds, zero syscalls).
    #[inline]
    pub fn may_match(&self, filter: &ScanFilter) -> bool {
        if self.total_rows == 0 {
            return false;
        }
        if let Some((lo, hi)) = filter.entity_range
            && lo > hi
        {
            return false;
        }
        if let (Some(min_e), Some(max_e)) = (self.min_e, self.max_e) {
            if let Some(target_e) = filter.entity_id
                && (target_e < min_e || target_e > max_e)
            {
                return false;
            }
            if let Some((lo, hi)) = filter.entity_range
                && (max_e < lo || min_e > hi)
            {
                return false;
            }
        }
        if let (Some(min_a), Some(max_a)) = (self.min_a, self.max_a)
            && let Some(target_a) = filter.attr_id
            && (target_a < min_a || target_a > max_a)
        {
            return false;
        }
        if let Some(min_t) = self.min_t
            && let Some(max_t) = filter.as_of_tx
            && min_t > max_t
        {
            return false;
        }
        if let Some(min_tt) = self.min_tx_time
            && let Some(max_tx_time) = filter.as_of_tx_time
            && min_tt > max_tx_time
        {
            return false;
        }
        if !filter.history
            && let Some(min_vf) = self.min_valid_from
            && let Some(vt) = filter.valid_at
            && min_vf > vt
        {
            return false;
        }
        true
    }
}

/// Summary of entity-ID and transaction-time upper bounds derived strictly from cached Parquet
/// row-group Thrift footers (zero data-page reads).
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct ParquetFooterSummary {
    pub max_entity_id: Option<EntityId>,
    pub max_tx_time: Option<TimestampMicros>,
    pub entity_stats_complete: bool,
}

/// Summarizes `COL_E`, `COL_V_REF`, and `COL_TX_TIME` row-group `ZoneMap` bounds across all
/// compacted files (including their retraction sidecars) and volatile Parquet files.
pub(crate) fn summarize_parquet_footers(
    compacted: &[CachedParquetFile],
    volatile: &[CachedParquetFile],
) -> ParquetFooterSummary {
    let mut summary = ParquetFooterSummary {
        max_entity_id: None,
        max_tx_time: None,
        entity_stats_complete: true,
    };

    let mut inspect_file = |file: &CachedParquetFile| {
        for rg in file.reader_meta.metadata().row_groups() {
            let rows = rg.num_rows();
            if rows <= 0 {
                continue;
            }
            let num_rows = rows.cast_unsigned();

            // 1. COL_E unsigned max bound
            if let Some(col_e) = rg.columns().get(COL_E)
                && let Some(Statistics::Int64(stats)) = col_e.statistics()
                && let (Some(&lo_i), Some(&hi_i)) = (stats.min_opt(), stats.max_opt())
            {
                let lo = lo_i.cast_unsigned();
                let hi = hi_i.cast_unsigned();
                if lo <= hi {
                    summary.max_entity_id =
                        Some(summary.max_entity_id.map_or(hi, |cur| cur.max(hi)));
                } else {
                    summary.entity_stats_complete = false;
                }
            } else {
                summary.entity_stats_complete = false;
            }

            // 2. COL_V_REF unsigned max bound (null-only row groups contain zero Ref targets)
            if let Some(col_ref) = rg.columns().get(COL_V_REF)
                && let Some(stat) = col_ref.statistics()
            {
                if stat.null_count_opt() != Some(num_rows) {
                    if let Statistics::Int64(stats) = stat
                        && let (Some(&lo_i), Some(&hi_i)) = (stats.min_opt(), stats.max_opt())
                    {
                        let lo = lo_i.cast_unsigned();
                        let hi = hi_i.cast_unsigned();
                        if lo <= hi {
                            summary.max_entity_id =
                                Some(summary.max_entity_id.map_or(hi, |cur| cur.max(hi)));
                        } else {
                            summary.entity_stats_complete = false;
                        }
                    } else {
                        summary.entity_stats_complete = false;
                    }
                }
            } else {
                summary.entity_stats_complete = false;
            }

            // 3. COL_TX_TIME signed max bound
            if let Some(col_tt) = rg.columns().get(COL_TX_TIME)
                && let Some(Statistics::Int64(stats)) = col_tt.statistics()
                && let Some(&hi) = stats.max_opt()
            {
                summary.max_tx_time = Some(summary.max_tx_time.map_or(hi, |cur| cur.max(hi)));
            }
        }
    };

    for cached in compacted {
        inspect_file(cached);
        if let Some(ref sidecar) = cached.sidecar {
            inspect_file(sidecar);
        }
    }
    for cached in volatile {
        inspect_file(cached);
    }

    summary
}

// =============================================================================
// ProjectionMask Helpers (Phase 6B §2)
// =============================================================================

#[inline]
pub(crate) fn value_type_to_col(vt: &ValueType) -> usize {
    match vt {
        ValueType::Boolean => COL_V_BOOL,
        ValueType::Int64 => COL_V_INT,
        ValueType::Float64 => COL_V_FLOAT,
        ValueType::String => COL_V_STR,
        ValueType::Ref => COL_V_REF,
        ValueType::Timestamp => COL_V_TIME,
        ValueType::Uuid => COL_V_UUID,
        ValueType::Keyword => COL_V_KW,
        ValueType::Decimal => COL_V_DEC,
        ValueType::Bytes => COL_V_BYTES,
    }
}

/// Resolves a 17-column root index (`COL_*`) to its local position `0..needed_cols.len()`
/// inside a projected `RecordBatch`. `needed_cols` MUST be strictly ascending and deduplicated.
#[inline]
pub(crate) fn resolve_local_col(needed_cols: &[usize], root_col: usize) -> Result<usize> {
    debug_assert!(
        needed_cols.windows(2).all(|w| w[0] < w[1]),
        "needed_cols must be strictly ascending and deduplicated"
    );
    needed_cols.binary_search(&root_col).map_err(|_| {
        MesoError::CorruptedData(format!(
            "Root column {root_col} missing from ProjectionMask columns {needed_cols:?}"
        ))
    })
}

#[inline]
pub(crate) fn downcast_local_col<'a, T: 'static>(
    batch: &'a RecordBatch,
    local_idx: usize,
    name: &str,
) -> Result<&'a T> {
    let col = batch.columns().get(local_idx).ok_or_else(|| {
        MesoError::CorruptedData(format!(
            "Projected RecordBatch missing local column {} ('{}'): batch has {} columns",
            local_idx,
            name,
            batch.num_columns()
        ))
    })?;
    col.as_any().downcast_ref::<T>().ok_or_else(|| {
        MesoError::CorruptedData(format!(
            "Projected column {} ('{}') type mismatch: actual Arrow type {:?}",
            local_idx,
            name,
            col.data_type()
        ))
    })
}

/// Opens a cached Parquet file after file-level `ZoneMap` pruning, applies `RowGroup` `ZoneMap` +
/// SBBF `BloomFilter` (`COL_E`, `COL_A`) pruning, and attaches an optional `ProjectionMask`
/// without `RowFilter`.
pub(crate) fn open_cached_reader(
    cached: &CachedParquetFile,
    rg_filter: &ScanFilter,
    needed_cols: Option<&[usize]>,
) -> Result<Option<ParquetRecordBatchReader>> {
    open_cached_reader_with_batch_size(cached, rg_filter, needed_cols, SCAN_BATCH_SIZE)
}

pub(crate) fn open_cached_reader_with_batch_size(
    cached: &CachedParquetFile,
    rg_filter: &ScanFilter,
    needed_cols: Option<&[usize]>,
    batch_size: usize,
) -> Result<Option<ParquetRecordBatchReader>> {
    if !cached.may_match(rg_filter) {
        return Ok(None);
    }

    let file = File::open(&cached.path)?;
    let mut builder =
        ParquetRecordBatchReaderBuilder::new_with_metadata(file, cached.reader_meta.clone());

    let row_groups = select_row_groups(&mut builder, rg_filter)?;
    if row_groups.is_empty() {
        return Ok(None);
    }

    if let Some(cols) = needed_cols {
        debug_assert!(
            cols.windows(2).all(|w| w[0] < w[1]),
            "ProjectionMask root columns must be strictly ascending and deduplicated"
        );
        let mask = ProjectionMask::roots(cached.reader_meta.parquet_schema(), cols.iter().copied());
        builder = builder.with_projection(mask);
    }

    let reader = builder
        .with_row_groups(row_groups)
        .with_batch_size(batch_size.max(1))
        .build()?;
    Ok(Some(reader))
}

#[derive(Clone, Copy)]
#[allow(
    clippy::struct_field_names,
    reason = "local_ prefix distinguishes projected batch indices from root schema indices"
)]
struct ProjectedSysIndices {
    local_e: usize,
    local_a: usize,
    local_v: usize,
    local_t: usize,
    local_tx_time: usize,
    local_op: usize,
    local_vf: usize,
    local_vto: usize,
}

impl ProjectedSysIndices {
    fn from_projected_cols(needed_cols: &[usize], val_root_col: usize) -> Result<Self> {
        Ok(Self {
            local_e: resolve_local_col(needed_cols, COL_E)?,
            local_a: resolve_local_col(needed_cols, COL_A)?,
            local_v: resolve_local_col(needed_cols, val_root_col)?,
            local_t: resolve_local_col(needed_cols, COL_T)?,
            local_tx_time: resolve_local_col(needed_cols, COL_TX_TIME)?,
            local_op: resolve_local_col(needed_cols, COL_OP)?,
            local_vf: resolve_local_col(needed_cols, COL_VALID_FROM)?,
            local_vto: resolve_local_col(needed_cols, COL_VALID_TO)?,
        })
    }

    fn from_full_batch(val_root_col: usize) -> Self {
        Self {
            local_e: COL_E,
            local_a: COL_A,
            local_v: val_root_col,
            local_t: COL_T,
            local_tx_time: COL_TX_TIME,
            local_op: COL_OP,
            local_vf: COL_VALID_FROM,
            local_vto: COL_VALID_TO,
        }
    }
}

pub(crate) enum ProjectedValueCol<'a> {
    Bool(&'a BooleanArray),
    Int64(&'a Int64Array),
    Float64(&'a Float64Array),
    String(&'a StringArray),
    Ref(&'a UInt64Array),
    Timestamp(&'a TimestampMicrosecondArray),
    Uuid(&'a FixedSizeBinaryArray),
    Keyword(&'a StringArray),
    Decimal(&'a FixedSizeBinaryArray),
    Bytes(&'a BinaryArray),
}

impl<'a> ProjectedValueCol<'a> {
    pub(crate) fn from_batch(
        batch: &'a RecordBatch,
        local_v: usize,
        vt: &ValueType,
    ) -> Result<Self> {
        let col = batch.columns().get(local_v).ok_or_else(|| {
            MesoError::CorruptedData(format!(
                "Projected RecordBatch missing local value column {} (batch has {} columns)",
                local_v,
                batch.num_columns()
            ))
        })?;
        match vt {
            ValueType::Boolean => col.as_any().downcast_ref::<BooleanArray>().map(Self::Bool),
            ValueType::Int64 => col.as_any().downcast_ref::<Int64Array>().map(Self::Int64),
            ValueType::Float64 => col
                .as_any()
                .downcast_ref::<Float64Array>()
                .map(Self::Float64),
            ValueType::String => col.as_any().downcast_ref::<StringArray>().map(Self::String),
            ValueType::Ref => col.as_any().downcast_ref::<UInt64Array>().map(Self::Ref),
            ValueType::Timestamp => col
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .map(Self::Timestamp),
            ValueType::Uuid => col
                .as_any()
                .downcast_ref::<FixedSizeBinaryArray>()
                .map(Self::Uuid),
            ValueType::Keyword => col
                .as_any()
                .downcast_ref::<StringArray>()
                .map(Self::Keyword),
            ValueType::Decimal => col
                .as_any()
                .downcast_ref::<FixedSizeBinaryArray>()
                .map(Self::Decimal),
            ValueType::Bytes => col.as_any().downcast_ref::<BinaryArray>().map(Self::Bytes),
        }
        .ok_or_else(|| {
            MesoError::CorruptedData(format!(
                "Projected value column {} type mismatch for {:?}: actual Arrow type {:?}",
                local_v,
                vt,
                col.data_type()
            ))
        })
    }

    #[inline]
    pub(crate) fn decode(&self, idx: usize) -> Result<Value> {
        match self {
            Self::Bool(arr) => {
                if arr.is_null(idx) {
                    return Err(MesoError::CorruptedData(format!(
                        "Null v_bool value at row {idx}"
                    )));
                }
                Ok(Value::Boolean(arr.value(idx)))
            }
            Self::Int64(arr) => {
                if arr.is_null(idx) {
                    return Err(MesoError::CorruptedData(format!(
                        "Null v_int value at row {idx}"
                    )));
                }
                Ok(Value::Int64(arr.value(idx)))
            }
            Self::Float64(arr) => {
                if arr.is_null(idx) {
                    return Err(MesoError::CorruptedData(format!(
                        "Null v_float value at row {idx}"
                    )));
                }
                Ok(Value::Float64(canonicalize_f64(arr.value(idx))))
            }
            Self::String(arr) => {
                if arr.is_null(idx) {
                    return Err(MesoError::CorruptedData(format!(
                        "Null v_str value at row {idx}"
                    )));
                }
                Ok(Value::String(arr.value(idx).to_string()))
            }
            Self::Ref(arr) => {
                if arr.is_null(idx) {
                    return Err(MesoError::CorruptedData(format!(
                        "Null v_ref value at row {idx}"
                    )));
                }
                Ok(Value::Ref(arr.value(idx)))
            }
            Self::Timestamp(arr) => {
                if arr.is_null(idx) {
                    return Err(MesoError::CorruptedData(format!(
                        "Null v_time value at row {idx}"
                    )));
                }
                Ok(Value::Timestamp(arr.value(idx)))
            }
            Self::Uuid(arr) => {
                if arr.is_null(idx) {
                    return Err(MesoError::CorruptedData(format!(
                        "Null v_uuid value at row {idx}"
                    )));
                }
                let raw = arr.value(idx);
                let uuid: [u8; 16] = raw.try_into().map_err(|_| {
                    MesoError::CorruptedData(format!(
                        "Invalid UUID byte length at row {}: expected 16, got {}",
                        idx,
                        raw.len()
                    ))
                })?;
                Ok(Value::Uuid(uuid))
            }
            Self::Keyword(arr) => {
                if arr.is_null(idx) {
                    return Err(MesoError::CorruptedData(format!(
                        "Null v_kw value at row {idx}"
                    )));
                }
                Ok(Value::Keyword(arr.value(idx).to_string()))
            }
            Self::Decimal(arr) => {
                if arr.is_null(idx) {
                    return Err(MesoError::CorruptedData(format!(
                        "Null v_dec value at row {idx}"
                    )));
                }
                let (mantissa, scale) = decode_decimal_bytes(arr.value(idx))?;
                Ok(Value::decimal(mantissa, scale))
            }
            Self::Bytes(arr) => {
                if arr.is_null(idx) {
                    return Err(MesoError::CorruptedData(format!(
                        "Null v_bytes value at row {idx}"
                    )));
                }
                Ok(Value::Bytes(arr.value(idx).to_vec()))
            }
        }
    }

    #[inline]
    pub(crate) fn matches_value(&self, idx: usize, expected: &Value) -> Result<bool> {
        match (self, expected) {
            (Self::Bool(arr), Value::Boolean(b)) => {
                if arr.is_null(idx) {
                    return Err(MesoError::CorruptedData(format!(
                        "Null v_bool value at row {idx}"
                    )));
                }
                Ok(arr.value(idx) == *b)
            }
            (Self::Int64(arr), Value::Int64(i)) => {
                if arr.is_null(idx) {
                    return Err(MesoError::CorruptedData(format!(
                        "Null v_int value at row {idx}"
                    )));
                }
                Ok(arr.value(idx) == *i)
            }
            (Self::Float64(arr), Value::Float64(f)) => {
                if arr.is_null(idx) {
                    return Err(MesoError::CorruptedData(format!(
                        "Null v_float value at row {idx}"
                    )));
                }
                Ok(canonicalize_f64(arr.value(idx)).to_bits() == canonicalize_f64(*f).to_bits())
            }
            (Self::String(arr), Value::String(s)) => {
                if arr.is_null(idx) {
                    return Err(MesoError::CorruptedData(format!(
                        "Null v_str value at row {idx}"
                    )));
                }
                Ok(arr.value(idx) == s.as_str())
            }
            (Self::Ref(arr), Value::Ref(r)) => {
                if arr.is_null(idx) {
                    return Err(MesoError::CorruptedData(format!(
                        "Null v_ref value at row {idx}"
                    )));
                }
                Ok(arr.value(idx) == *r)
            }
            (Self::Timestamp(arr), Value::Timestamp(t)) => {
                if arr.is_null(idx) {
                    return Err(MesoError::CorruptedData(format!(
                        "Null v_time value at row {idx}"
                    )));
                }
                Ok(arr.value(idx) == *t)
            }
            (Self::Uuid(arr), Value::Uuid(u)) => {
                if arr.is_null(idx) {
                    return Err(MesoError::CorruptedData(format!(
                        "Null v_uuid value at row {idx}"
                    )));
                }
                Ok(arr.value(idx) == u.as_slice())
            }
            (Self::Keyword(arr), Value::Keyword(k)) => {
                if arr.is_null(idx) {
                    return Err(MesoError::CorruptedData(format!(
                        "Null v_kw value at row {idx}"
                    )));
                }
                Ok(arr.value(idx) == k.as_str())
            }
            (Self::Decimal(arr), Value::Decimal { .. }) => {
                if arr.is_null(idx) {
                    return Err(MesoError::CorruptedData(format!(
                        "Null v_dec value at row {idx}"
                    )));
                }
                let (m, s) = decode_decimal_bytes(arr.value(idx))?;
                Ok(Value::decimal(m, s) == *expected)
            }
            (Self::Bytes(arr), Value::Bytes(b)) => {
                if arr.is_null(idx) {
                    return Err(MesoError::CorruptedData(format!(
                        "Null v_bytes value at row {idx}"
                    )));
                }
                Ok(arr.value(idx) == b.as_slice())
            }
            _ => Ok(false),
        }
    }
}

struct TypedScanProjection<'a> {
    needed_cols: Vec<usize>,
    parquet_indices: ProjectedSysIndices,
    ram_indices: ProjectedSysIndices,
    value_type: &'a ValueType,
}

impl<'a> TypedScanProjection<'a> {
    /// Projects only the 7 system columns plus the single typed value column (`val_root`)
    /// whenever `filter.attr_id` and its `ValueType` are known, omitting the other 9 value columns.
    /// Value decoding is always retained in `scan_temporal_cached` so `sort_timeline_events`
    /// preserves exact same-tx assertion/retraction ordering.
    fn try_new(
        filter: &ScanFilter,
        attr_value_type: Option<&'a ValueType>,
    ) -> Result<Option<Self>> {
        let Some(vt) = attr_value_type else {
            return Ok(None);
        };
        if filter.attr_id.is_none() {
            return Ok(None);
        }

        let val_root = value_type_to_col(vt);
        let mut needed_cols = vec![
            COL_E,
            COL_A,
            val_root,
            COL_T,
            COL_TX_TIME,
            COL_OP,
            COL_VALID_FROM,
            COL_VALID_TO,
        ];
        needed_cols.sort_unstable();
        needed_cols.dedup();

        let parquet_indices = ProjectedSysIndices::from_projected_cols(&needed_cols, val_root)?;
        let ram_indices = ProjectedSysIndices::from_full_batch(val_root);

        Ok(Some(Self {
            needed_cols,
            parquet_indices,
            ram_indices,
            value_type: vt,
        }))
    }
}

/// Predicate pushdown and bitemporal cutoff specification for temporal and history scans.
#[derive(Debug, Clone, Default)]
pub struct ScanFilter {
    pub entity_id: Option<EntityId>,
    pub entity_range: Option<(EntityId, EntityId)>, // inclusive
    pub attr_id: Option<AttributeId>,
    pub valid_at: Option<TimestampMicros>, // None = current valid time (i64::MAX), ignored if history == true
    pub as_of_tx: Option<TxId>,            // Optional 2D transaction-ID cutoff
    pub as_of_tx_time: Option<TimestampMicros>, // Optional 2D transaction-time cutoff
    pub history: bool, // true = uncollapsed audit stream (assertions + retractions)
}

/// Stateless entry-point namespace for path-based (`scan`) and metadata-cached (`scan_cached`) temporal scans.
pub struct TemporalScanner;

impl TemporalScanner {
    pub fn scan(
        compacted_files: &[PathBuf],
        volatile_files: &[PathBuf],
        ram_batches: &[(u64, RecordBatch)],
        many_attr_ids: &AHashSet<AttributeId>,
        filter: &ScanFilter,
    ) -> Result<Vec<DatomRow>> {
        scan_temporal(
            compacted_files,
            volatile_files,
            ram_batches,
            many_attr_ids,
            filter,
        )
    }

    pub fn scan_cached(
        compacted_meta: &[CachedParquetFile],
        volatile_meta: &[CachedParquetFile],
        ram_batches: &[(u64, RecordBatch)],
        many_attr_ids: &AHashSet<AttributeId>,
        filter: &ScanFilter,
        attr_value_type: Option<&ValueType>,
    ) -> Result<Vec<DatomRow>> {
        scan_temporal_cached(
            compacted_meta,
            volatile_meta,
            ram_batches,
            many_attr_ids,
            filter,
            attr_value_type,
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Source {
    Compacted,
    Volatile,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum TimelineKey {
    One(EntityId, AttributeId),
    Many(EntityId, AttributeId, Value),
}

impl TimelineKey {
    #[inline]
    fn from_row(row: &DatomRow, many_attr_ids: &AHashSet<AttributeId>) -> Self {
        if many_attr_ids.contains(&row.a) {
            TimelineKey::Many(row.e, row.a, row.v.clone())
        } else {
            TimelineKey::One(row.e, row.a)
        }
    }
}

/// Prunes Parquet row groups using `ZoneMap` min/max statistics (`COL_E`, `COL_A`, `COL_T`, `COL_TX_TIME`, `COL_VALID_FROM`) and `SBBF` bloom filters (`COL_E`, `COL_A`).
pub(crate) fn select_row_groups(
    builder: &mut ParquetRecordBatchReaderBuilder<File>,
    filter: &ScanFilter,
) -> Result<Vec<usize>> {
    if let Some((lo, hi)) = filter.entity_range
        && lo > hi
    {
        return Ok(Vec::new());
    }

    let metadata = Arc::clone(builder.metadata());
    let row_groups = metadata.row_groups();
    let mut kept = Vec::with_capacity(row_groups.len());

    for (rg_idx, rg) in row_groups.iter().enumerate() {
        if rg.num_rows() <= 0 {
            continue;
        }

        // 1. Entity ID / Entity Range ZoneMap + BloomFilter pruning on COL_E
        let mut e_definitely_present = false;
        if let Some(col_e) = rg.columns().get(COL_E)
            && let Some(Statistics::Int64(stats)) = col_e.statistics()
            && let (Some(&min_i), Some(&max_i)) = (stats.min_opt(), stats.max_opt())
        {
            let min_e = min_i.cast_unsigned();
            let max_e = max_i.cast_unsigned();
            if min_e <= max_e {
                if let Some(target_e) = filter.entity_id {
                    if target_e < min_e || target_e > max_e {
                        continue;
                    }
                    if target_e == min_e || target_e == max_e {
                        e_definitely_present = true;
                    }
                }
                if let Some((lo, hi)) = filter.entity_range
                    && (max_e < lo || min_e > hi)
                {
                    continue;
                }
            }
        }

        if let Some(target_e) = filter.entity_id
            && !e_definitely_present
            && let Some(sbbf) = builder.get_row_group_column_bloom_filter(rg_idx, COL_E)?
            && !sbbf.check(&target_e.cast_signed())
        {
            continue;
        }

        // 2. Attribute ID ZoneMap + BloomFilter pruning on COL_A
        if let Some(target_a) = filter.attr_id {
            let mut a_definitely_present = false;
            if let Some(col_a) = rg.columns().get(COL_A)
                && let Some(Statistics::Int32(stats)) = col_a.statistics()
                && let (Some(&min_i), Some(&max_i)) = (stats.min_opt(), stats.max_opt())
            {
                let min_a = min_i.cast_unsigned();
                let max_a = max_i.cast_unsigned();
                if min_a <= max_a {
                    if target_a < min_a || target_a > max_a {
                        continue;
                    }
                    if target_a == min_a || target_a == max_a {
                        a_definitely_present = true;
                    }
                }
            }

            if !a_definitely_present
                && let Some(sbbf) = builder.get_row_group_column_bloom_filter(rg_idx, COL_A)?
                && !sbbf.check(&target_a.cast_signed())
            {
                continue;
            }
        }

        // 3. Transaction ID cutoff ZoneMap pruning on COL_T
        if let Some(max_t) = filter.as_of_tx
            && let Some(col_t) = rg.columns().get(COL_T)
            && let Some(Statistics::Int64(stats)) = col_t.statistics()
            && let (Some(&min_i), Some(&max_i)) = (stats.min_opt(), stats.max_opt())
        {
            let min_t = min_i.cast_unsigned();
            let max_t_rg = max_i.cast_unsigned();
            if min_t <= max_t_rg && min_t > max_t {
                continue;
            }
        }

        // 4. Transaction wall-clock cutoff ZoneMap pruning on COL_TX_TIME
        if let Some(max_tx_time) = filter.as_of_tx_time
            && let Some(col_tt) = rg.columns().get(COL_TX_TIME)
            && let Some(Statistics::Int64(stats)) = col_tt.statistics()
            && let Some(&min_tt) = stats.min_opt()
            && min_tt > max_tx_time
        {
            continue;
        }

        // 5. Point-in-time valid_from cutoff ZoneMap pruning on COL_VALID_FROM (snapshot mode)
        if !filter.history
            && let Some(vt) = filter.valid_at
            && let Some(col_vf) = rg.columns().get(COL_VALID_FROM)
            && let Some(Statistics::Int64(stats)) = col_vf.statistics()
            && let Some(&min_vf) = stats.min_opt()
            && min_vf > vt
        {
            continue;
        }

        kept.push(rg_idx);
    }

    Ok(kept)
}

#[inline]
fn row_passes_pushdown(
    decoder: &BatchDecoder<'_>,
    idx: usize,
    retain_for_legacy_lookahead: bool,
    filter: &ScanFilter,
) -> bool {
    let e = decoder.e(idx);
    if let Some(target_e) = filter.entity_id
        && e != target_e
    {
        return false;
    }
    if let Some((lo, hi)) = filter.entity_range
        && (e < lo || e > hi)
    {
        return false;
    }

    let a = decoder.a(idx);
    if let Some(target_a) = filter.attr_id
        && a != target_a
    {
        return false;
    }

    if !retain_for_legacy_lookahead {
        if let Some(max_t) = filter.as_of_tx
            && decoder.t(idx) > max_t
        {
            return false;
        }
        if let Some(max_tx_time) = filter.as_of_tx_time
            && decoder.tx_time(idx) > max_tx_time
        {
            return false;
        }
    }

    if !filter.history
        && let Some(vt) = filter.valid_at
        && decoder.valid_from(idx) > vt
    {
        return false;
    }

    true
}

fn collect_from_batch(
    batch: &RecordBatch,
    retain_for_legacy_lookahead: bool,
    filter: &ScanFilter,
    out: &mut Vec<DatomRow>,
) -> Result<()> {
    if batch.num_rows() == 0 {
        return Ok(());
    }
    let decoder = BatchDecoder::new(batch)?;
    for idx in 0..decoder.len() {
        if row_passes_pushdown(&decoder, idx, retain_for_legacy_lookahead, filter) {
            out.push(decoder.row(idx)?);
        }
    }
    Ok(())
}

fn collect_from_projected_batch(
    batch: &RecordBatch,
    indices: &ProjectedSysIndices,
    value_type: &ValueType,
    retain_for_legacy_lookahead: bool,
    filter: &ScanFilter,
    out: &mut Vec<DatomRow>,
) -> Result<()> {
    let n = batch.num_rows();
    if n == 0 {
        return Ok(());
    }

    let e_arr: &UInt64Array = downcast_local_col(batch, indices.local_e, "e")?;
    let a_arr: &UInt32Array = downcast_local_col(batch, indices.local_a, "a")?;
    let t_arr: &UInt64Array = downcast_local_col(batch, indices.local_t, "t")?;
    let tx_time_arr: &TimestampMicrosecondArray =
        downcast_local_col(batch, indices.local_tx_time, "tx_time")?;
    let op_arr: &BooleanArray = downcast_local_col(batch, indices.local_op, "op")?;
    let vf_arr: &TimestampMicrosecondArray =
        downcast_local_col(batch, indices.local_vf, "valid_from")?;
    let vto_arr: &TimestampMicrosecondArray =
        downcast_local_col(batch, indices.local_vto, "valid_to")?;

    if e_arr.null_count() != 0
        || a_arr.null_count() != 0
        || t_arr.null_count() != 0
        || tx_time_arr.null_count() != 0
        || op_arr.null_count() != 0
        || vf_arr.null_count() != 0
        || vto_arr.null_count() != 0
    {
        return Err(MesoError::CorruptedData(
            "Unexpected null in non-nullable system column".into(),
        ));
    }

    let val_col = ProjectedValueCol::from_batch(batch, indices.local_v, value_type)?;

    let e_s = e_arr.values();
    let a_s = a_arr.values();
    let t_s = t_arr.values();
    let tx_time_s = tx_time_arr.values();
    let vf_s = vf_arr.values();
    let vto_s = vto_arr.values();

    let target_e = filter.entity_id;
    let entity_range = filter.entity_range;
    let target_a = filter.attr_id;
    let max_t = if retain_for_legacy_lookahead {
        None
    } else {
        filter.as_of_tx
    };
    let max_tx_time = if retain_for_legacy_lookahead {
        None
    } else {
        filter.as_of_tx_time
    };
    let max_vf = if filter.history {
        None
    } else {
        filter.valid_at
    };

    for i in 0..n {
        let e = e_s[i];
        if let Some(te) = target_e
            && e != te
        {
            continue;
        }
        if let Some((lo, hi)) = entity_range
            && (e < lo || e > hi)
        {
            continue;
        }

        let a = a_s[i];
        if let Some(ta) = target_a
            && a != ta
        {
            continue;
        }

        let t = t_s[i];
        if let Some(mt) = max_t
            && t > mt
        {
            continue;
        }

        let tx_time = tx_time_s[i];
        if let Some(mtt) = max_tx_time
            && tx_time > mtt
        {
            continue;
        }

        let vf = vf_s[i];
        if let Some(mvf) = max_vf
            && vf > mvf
        {
            continue;
        }

        out.push(DatomRow {
            e,
            a,
            v: val_col.decode(i)?,
            t,
            tx_time,
            op: op_arr.value(i),
            valid_from: vf,
            valid_to: vto_s[i],
        });
    }

    Ok(())
}

fn scan_single_cached_file(
    cached: &CachedParquetFile,
    retain_for_legacy_lookahead: bool,
    filter: &ScanFilter,
    proj: Option<&TypedScanProjection<'_>>,
    out: &mut Vec<DatomRow>,
) -> Result<()> {
    let rg_filter = if retain_for_legacy_lookahead {
        ScanFilter {
            entity_id: filter.entity_id,
            entity_range: filter.entity_range,
            attr_id: filter.attr_id,
            valid_at: if filter.history {
                None
            } else {
                filter.valid_at
            },
            as_of_tx: None,
            as_of_tx_time: None,
            history: filter.history,
        }
    } else {
        filter.clone()
    };

    let needed_cols = proj.map(|p| p.needed_cols.as_slice());
    let Some(reader) = open_cached_reader(cached, &rg_filter, needed_cols)? else {
        return Ok(());
    };

    for batch_res in reader {
        let batch = batch_res?;
        if let Some(p) = proj {
            collect_from_projected_batch(
                &batch,
                &p.parquet_indices,
                p.value_type,
                retain_for_legacy_lookahead,
                filter,
                out,
            )?;
        } else {
            collect_from_batch(&batch, retain_for_legacy_lookahead, filter, out)?;
        }
    }

    Ok(())
}

fn collect_from_cached_parquet_file(
    cached: &CachedParquetFile,
    source: Source,
    filter: &ScanFilter,
    proj: Option<&TypedScanProjection<'_>>,
    exact_out: &mut Vec<DatomRow>,
    legacy_compacted_out: &mut Vec<DatomRow>,
) -> Result<()> {
    if source == Source::Volatile {
        return scan_single_cached_file(cached, false, filter, proj, exact_out);
    }

    let is_legacy_compacted = !cached.has_sidecar;
    let retain_for_legacy_lookahead = is_legacy_compacted
        && (filter.history || filter.as_of_tx.is_some() || filter.as_of_tx_time.is_some());

    if is_legacy_compacted {
        scan_single_cached_file(
            cached,
            retain_for_legacy_lookahead,
            filter,
            proj,
            legacy_compacted_out,
        )?;
    } else {
        scan_single_cached_file(cached, false, filter, proj, exact_out)?;
        // Companion retraction sidecar benefits from full file-level + RowGroup ZoneMap + BloomFilter pruning.
        if let Some(ref sidecar) = cached.sidecar {
            scan_single_cached_file(sidecar, false, filter, proj, exact_out)?;
        }
    }

    Ok(())
}

/// Path-based temporal scan wrapper retained for backwards compatibility; loads
/// `CachedParquetFile` metadata on demand and delegates to `scan_temporal_cached`.
pub fn scan_temporal(
    compacted_files: &[PathBuf],
    volatile_files: &[PathBuf],
    ram_batches: &[(u64, RecordBatch)],
    many_attr_ids: &AHashSet<AttributeId>,
    filter: &ScanFilter,
) -> Result<Vec<DatomRow>> {
    let compacted_meta = compacted_files
        .iter()
        .map(|p| CachedParquetFile::open(p.clone()))
        .collect::<Result<Vec<_>>>()?;
    let volatile_meta = volatile_files
        .iter()
        .map(|p| CachedParquetFile::open(p.clone()))
        .collect::<Result<Vec<_>>>()?;
    scan_temporal_cached(
        &compacted_meta,
        &volatile_meta,
        ram_batches,
        many_attr_ids,
        filter,
        None,
    )
}

/// Executes a bitemporal scan across cached compacted/volatile Parquet files and RAM batches.
///
/// In `history` mode, synthesizes legacy closed-interval retractions and deduplicates; in
/// snapshot mode, resolves the latest op per `TimelineKey` at `valid_from <= vt` within tx cutoffs.
pub fn scan_temporal_cached(
    compacted_meta: &[CachedParquetFile],
    volatile_meta: &[CachedParquetFile],
    ram_batches: &[(u64, RecordBatch)],
    many_attr_ids: &AHashSet<AttributeId>,
    filter: &ScanFilter,
    attr_value_type: Option<&ValueType>,
) -> Result<Vec<DatomRow>> {
    if let Some((lo, hi)) = filter.entity_range
        && lo > hi
    {
        return Ok(Vec::new());
    }

    let proj = TypedScanProjection::try_new(filter, attr_value_type)?;

    // 1. Collect Filtered Candidate Rows (with file-level ZoneMaps + ProjectionMask late materialization)
    let mut exact_rows = Vec::new();
    let mut legacy_compacted_rows = Vec::new();

    for cached in compacted_meta {
        collect_from_cached_parquet_file(
            cached,
            Source::Compacted,
            filter,
            proj.as_ref(),
            &mut exact_rows,
            &mut legacy_compacted_rows,
        )?;
    }

    for cached in volatile_meta {
        collect_from_cached_parquet_file(
            cached,
            Source::Volatile,
            filter,
            proj.as_ref(),
            &mut exact_rows,
            &mut legacy_compacted_rows,
        )?;
    }

    for (_batch_id, batch) in ram_batches {
        if let Some(ref p) = proj {
            collect_from_projected_batch(
                batch,
                &p.ram_indices,
                p.value_type,
                false,
                filter,
                &mut exact_rows,
            )?;
        } else {
            collect_from_batch(batch, false, filter, &mut exact_rows)?;
        }
    }

    // 2. Mode A — `filter.history == true` (5-Tuple Audit Mode)
    if filter.history {
        let mut out = Vec::with_capacity(exact_rows.len() + legacy_compacted_rows.len());

        if !legacy_compacted_rows.is_empty() {
            let mut compacted_groups: AHashMap<TimelineKey, Vec<DatomRow>> = AHashMap::new();
            for row in legacy_compacted_rows {
                let key = TimelineKey::from_row(&row, many_attr_ids);
                compacted_groups.entry(key).or_default().push(row);
            }

            for (_key, mut group) in compacted_groups {
                sort_timeline_events(&mut group);

                for (i, row) in group.iter().enumerate() {
                    if !row.op {
                        continue;
                    }
                    if within_tx_cutoffs(row.t, row.tx_time, filter) {
                        out.push(row.clone());
                    }

                    if row.valid_to < i64::MAX {
                        let closed_by_next =
                            group.get(i + 1).filter(|n| n.valid_from == row.valid_to);
                        let retroactive_abutment = closed_by_next.is_some_and(|n| n.t < row.t);

                        if !retroactive_abutment {
                            let t_retract = closed_by_next.map_or(row.t, |n| n.t);
                            let tx_time_retract = closed_by_next.map_or(row.tx_time, |n| n.tx_time);

                            if within_tx_cutoffs(t_retract, tx_time_retract, filter) {
                                out.push(DatomRow {
                                    e: row.e,
                                    a: row.a,
                                    v: row.v.clone(),
                                    t: t_retract,
                                    tx_time: tx_time_retract,
                                    op: false,
                                    valid_from: row.valid_to,
                                    valid_to: row.valid_to,
                                });
                            }
                        }
                    }
                }
            }
        }

        out.extend(exact_rows);

        out.sort_unstable_by(|lhs, rhs| {
            (lhs.e, lhs.a, lhs.t, lhs.op, lhs.valid_from, &lhs.v).cmp(&(
                rhs.e,
                rhs.a,
                rhs.t,
                rhs.op,
                rhs.valid_from,
                &rhs.v,
            ))
        });
        out.dedup_by(|dup, kept| {
            kept.e == dup.e
                && kept.a == dup.a
                && kept.v == dup.v
                && kept.t == dup.t
                && kept.op == dup.op
                && kept.valid_from == dup.valid_from
        });

        return Ok(out);
    }

    // 3. Mode B — `!filter.history` (Current or Point-in-Time Snapshot Mode)
    let vt = filter.valid_at.unwrap_or(i64::MAX);
    let mut merged_groups: AHashMap<TimelineKey, Vec<DatomRow>> = AHashMap::new();

    if !legacy_compacted_rows.is_empty() {
        let mut compacted_groups: AHashMap<TimelineKey, Vec<DatomRow>> = AHashMap::new();
        for row in legacy_compacted_rows {
            let key = TimelineKey::from_row(&row, many_attr_ids);
            compacted_groups.entry(key).or_default().push(row);
        }

        for (key, mut group) in compacted_groups {
            sort_timeline_events(&mut group);

            let entry = merged_groups.entry(key).or_default();
            for (i, row) in group.iter().enumerate() {
                if !row.op {
                    continue;
                }
                if row.valid_from <= vt && within_tx_cutoffs(row.t, row.tx_time, filter) {
                    entry.push(row.clone());
                }

                if row.valid_to < i64::MAX && row.valid_to <= vt {
                    let closed_by_next = group.get(i + 1).filter(|n| n.valid_from == row.valid_to);
                    let retroactive_abutment = closed_by_next.is_some_and(|n| n.t < row.t);
                    if !retroactive_abutment {
                        let t_retract = closed_by_next.map_or(row.t, |n| n.t);
                        let tx_time_retract = closed_by_next.map_or(row.tx_time, |n| n.tx_time);
                        if within_tx_cutoffs(t_retract, tx_time_retract, filter) {
                            entry.push(DatomRow {
                                e: row.e,
                                a: row.a,
                                v: row.v.clone(),
                                t: t_retract,
                                tx_time: tx_time_retract,
                                op: false,
                                valid_from: row.valid_to,
                                valid_to: row.valid_to,
                            });
                        }
                    }
                }
            }
        }
    }

    for row in exact_rows {
        if row.valid_from <= vt && within_tx_cutoffs(row.t, row.tx_time, filter) {
            let key = TimelineKey::from_row(&row, many_attr_ids);
            merged_groups.entry(key).or_default().push(row);
        }
    }

    let mut out = Vec::new();
    for (_key, mut group) in merged_groups {
        sort_timeline_events(&mut group);
        group.dedup_by(|dup, kept| {
            kept.e == dup.e
                && kept.a == dup.a
                && kept.v == dup.v
                && kept.t == dup.t
                && kept.op == dup.op
                && kept.valid_from == dup.valid_from
        });

        if let Some(last) = group.last()
            && last.op
        {
            let mut resolved = last.clone();
            if filter.valid_at.is_none()
                || filter.as_of_tx.is_some()
                || filter.as_of_tx_time.is_some()
                || resolved.valid_to <= vt
            {
                resolved.valid_to = i64::MAX;
            }
            out.push(resolved);
        }
    }

    out.sort_unstable_by(|lhs, rhs| {
        (lhs.e, lhs.a, lhs.valid_from, lhs.t, lhs.op, &lhs.v).cmp(&(
            rhs.e,
            rhs.a,
            rhs.valid_from,
            rhs.t,
            rhs.op,
            &rhs.v,
        ))
    });

    Ok(out)
}

#[inline]
pub(crate) fn within_tx_cutoffs(t: TxId, tx_time: TimestampMicros, filter: &ScanFilter) -> bool {
    if let Some(max_t) = filter.as_of_tx
        && t > max_t
    {
        return false;
    }
    if let Some(max_tx_time) = filter.as_of_tx_time
        && tx_time > max_tx_time
    {
        return false;
    }
    true
}

// =============================================================================
// Direct Columnar History Audit Streamer (Phase 6B §3)
// =============================================================================

const DENSE_BITSET_LIMIT: u64 = 4_194_304; // 4M bits = 512 KiB max (125 KiB at 1M rows)

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HistoryColSpec {
    Entity,
    Value,
    Tx,
    Op,
}

/// Parameters for single-attribute direct columnar history streaming and distinct `u64` counting.
pub(crate) struct HistoryStreamRequest<'a> {
    pub entity_id: Option<EntityId>,
    pub attr_id: AttributeId,
    pub value_type: &'a ValueType,
    pub is_many: bool,
    pub v_lit: Option<&'a Value>,
    pub tx_const: Option<TxId>,
    pub op_const: Option<bool>,
    pub as_of_tx: Option<TxId>,
    pub as_of_tx_time: Option<TimestampMicros>,
    pub offset: usize,
    pub limit: usize,
    pub deadline: Option<Instant>,
    pub batch_size: usize,
}

fn rg_e_monotonic(cached: &CachedParquetFile) -> bool {
    let mut prev_max_e: Option<EntityId> = None;
    for rg in cached.reader_meta.metadata().row_groups() {
        if rg.num_rows() <= 0 {
            continue;
        }
        let Some(col_e) = rg.columns().get(COL_E) else {
            return false;
        };
        let Some(Statistics::Int64(stats)) = col_e.statistics() else {
            return false;
        };
        let (Some(&min_i), Some(&max_i)) = (stats.min_opt(), stats.max_opt()) else {
            return false;
        };
        let min_e = min_i.cast_unsigned();
        let max_e = max_i.cast_unsigned();
        if min_e > max_e {
            return false;
        }
        if let Some(prev_max) = prev_max_e
            && min_e < prev_max
        {
            return false;
        }
        prev_max_e = Some(max_e);
    }
    true
}

/// Verifies that transaction-ID ranges across all non-empty sources (compacted file+sidecar
/// pairs, volatile files, and RAM batches) are pairwise disjoint and that Parquet row groups
/// are entity-monotonic (`max_e[k] <= min_e[k+1]`).
pub(crate) fn history_sources_tx_disjoint(
    compacted_meta: &[CachedParquetFile],
    volatile_meta: &[CachedParquetFile],
    ram_batches: &[(u64, RecordBatch)],
) -> bool {
    let mut ranges: Vec<(TxId, TxId)> =
        Vec::with_capacity(compacted_meta.len() + volatile_meta.len() + ram_batches.len());

    for cached in compacted_meta {
        if !rg_e_monotonic(cached) {
            return false;
        }
        if let Some(ref sc) = cached.sidecar
            && !rg_e_monotonic(sc)
        {
            return false;
        }

        let main_non_empty = cached.total_rows > 0;
        let sc_non_empty = cached.sidecar.as_ref().is_some_and(|sc| sc.total_rows > 0);
        if !main_non_empty && !sc_non_empty {
            continue;
        }

        let mut lo = u64::MAX;
        let mut hi = 0u64;
        if main_non_empty {
            let (Some(mn), Some(mx)) = (cached.min_t, cached.max_t) else {
                return false;
            };
            lo = lo.min(mn);
            hi = hi.max(mx);
        }
        if let Some(ref sc) = cached.sidecar
            && sc.total_rows > 0
        {
            let (Some(mn), Some(mx)) = (sc.min_t, sc.max_t) else {
                return false;
            };
            lo = lo.min(mn);
            hi = hi.max(mx);
        }
        ranges.push((lo, hi));
    }

    for cached in volatile_meta {
        if cached.total_rows == 0 {
            continue;
        }
        if !rg_e_monotonic(cached) {
            return false;
        }
        let (Some(mn), Some(mx)) = (cached.min_t, cached.max_t) else {
            return false;
        };
        ranges.push((mn, mx));
    }

    for (_batch_id, batch) in ram_batches {
        if batch.num_rows() == 0 {
            continue;
        }
        let Some(t_arr) = batch
            .columns()
            .get(COL_T)
            .and_then(|c| c.as_any().downcast_ref::<UInt64Array>())
        else {
            return false;
        };
        if t_arr.null_count() != 0 {
            return false;
        }
        let t_s = t_arr.values();
        let mut lo = u64::MAX;
        let mut hi = 0u64;
        for &t in t_s {
            lo = lo.min(t);
            hi = hi.max(t);
        }
        ranges.push((lo, hi));
    }

    if ranges.len() <= 1 {
        return true;
    }
    ranges.sort_unstable_by_key(|&(lo, _)| lo);
    ranges.windows(2).all(|w| w[0].1 < w[1].0)
}

/// Zero-allocation per-entity deduplicator for `(e ASC)` sorted Parquet streams.
/// Never allocates or decodes `Value` when an entity has a single event; handles multi-event
/// entities (e.g., `RetractRange` or same-tx multi-interval writes) with exact set semantics.
struct SortedEntityDedup {
    need_v: bool,
    last_e: Option<EntityId>,
    last_t: TxId,
    last_op: bool,
    last_v_batch_idx: Option<usize>,
    last_v_owned: Option<Value>,
    extra_seen: Vec<(TxId, bool, Option<Value>)>,
}

impl SortedEntityDedup {
    fn new(need_v: bool) -> Self {
        Self {
            need_v,
            last_e: None,
            last_t: 0,
            last_op: false,
            last_v_batch_idx: None,
            last_v_owned: None,
            extra_seen: Vec::new(),
        }
    }

    fn set_boundary_row(
        &mut self,
        e: EntityId,
        t: TxId,
        op: bool,
        val_col: Option<&ProjectedValueCol<'_>>,
        idx: usize,
    ) -> Result<()> {
        self.last_e = Some(e);
        self.last_t = t;
        self.last_op = op;
        self.last_v_batch_idx = None;
        self.last_v_owned = if self.need_v {
            match val_col {
                Some(vc) => Some(vc.decode(idx)?),
                None => None,
            }
        } else {
            None
        };
        self.extra_seen.clear();
        Ok(())
    }

    fn finish_batch(&mut self, val_col: Option<&ProjectedValueCol<'_>>) -> Result<()> {
        if self.need_v
            && self.last_v_owned.is_none()
            && let (Some(prev_idx), Some(vc)) = (self.last_v_batch_idx.take(), val_col)
        {
            self.last_v_owned = Some(vc.decode(prev_idx)?);
        }
        self.last_v_batch_idx = None;
        Ok(())
    }

    #[inline]
    fn check_or_insert_col(
        &mut self,
        e: EntityId,
        t: TxId,
        op: bool,
        val_col: Option<&ProjectedValueCol<'_>>,
        idx: usize,
    ) -> Result<bool> {
        if self.last_e != Some(e) {
            self.last_e = Some(e);
            self.last_t = t;
            self.last_op = op;
            self.last_v_batch_idx = self.need_v.then_some(idx);
            self.last_v_owned = None;
            self.extra_seen.clear();
            return Ok(true);
        }

        if t == self.last_t && op == self.last_op {
            if !self.need_v {
                return Ok(false);
            }
            if self.last_v_owned.is_none()
                && let (Some(prev_idx), Some(vc)) = (self.last_v_batch_idx.take(), val_col)
            {
                self.last_v_owned = Some(vc.decode(prev_idx)?);
            }
            if let (Some(prev_v), Some(vc)) = (self.last_v_owned.as_ref(), val_col)
                && vc.matches_value(idx, prev_v)?
            {
                return Ok(false);
            }
        }

        for (et, eop, ev_opt) in &self.extra_seen {
            if *et == t && *eop == op {
                if !self.need_v {
                    return Ok(false);
                }
                if let (Some(ev), Some(vc)) = (ev_opt.as_ref(), val_col)
                    && vc.matches_value(idx, ev)?
                {
                    return Ok(false);
                }
            }
        }

        let owned_v = if self.need_v {
            match val_col {
                Some(vc) => Some(vc.decode(idx)?),
                None => None,
            }
        } else {
            None
        };
        self.extra_seen.push((t, op, owned_v));
        Ok(true)
    }

    fn check_or_insert_pending(
        &mut self,
        e: EntityId,
        t: TxId,
        op: bool,
        val: Option<&Value>,
        val_col: Option<&ProjectedValueCol<'_>>,
    ) -> Result<bool> {
        if self.last_e != Some(e) {
            self.last_e = Some(e);
            self.last_t = t;
            self.last_op = op;
            self.last_v_batch_idx = None;
            self.last_v_owned = if self.need_v { val.cloned() } else { None };
            self.extra_seen.clear();
            return Ok(true);
        }

        if t == self.last_t && op == self.last_op {
            if !self.need_v {
                return Ok(false);
            }
            if self.last_v_owned.is_none()
                && let (Some(prev_idx), Some(vc)) = (self.last_v_batch_idx.take(), val_col)
            {
                self.last_v_owned = Some(vc.decode(prev_idx)?);
            }
            if self.last_v_owned.as_ref() == val {
                return Ok(false);
            }
        }

        for (et, eop, ev_opt) in &self.extra_seen {
            if *et == t && *eop == op {
                if !self.need_v {
                    return Ok(false);
                }
                if ev_opt.as_ref() == val {
                    return Ok(false);
                }
            }
        }

        self.extra_seen
            .push((t, op, if self.need_v { val.cloned() } else { None }));
        Ok(true)
    }
}

enum BatchDedup<'a> {
    None,
    Sorted(&'a mut SortedEntityDedup),
    RamBatch { need_v: bool },
}

enum HistoryOutBuilder {
    Entity(UInt64Builder),
    Tx(UInt64Builder),
    Op(BooleanBuilder),
    ValBool(BooleanBuilder),
    ValInt64(Int64Builder),
    ValFloat64(Float64Builder),
    ValUtf8(StringBuilder),
    ValRef(UInt64Builder),
    ValTimestamp(TimestampMicrosecondBuilder),
    ValUuid(FixedSizeBinaryBuilder),
    ValDecimal(FixedSizeBinaryBuilder),
    ValBytes(BinaryBuilder),
}

impl HistoryOutBuilder {
    fn new(spec: HistoryColSpec, vt: &ValueType, cap: usize) -> Self {
        match spec {
            HistoryColSpec::Entity => Self::Entity(UInt64Builder::with_capacity(cap)),
            HistoryColSpec::Tx => Self::Tx(UInt64Builder::with_capacity(cap)),
            HistoryColSpec::Op => Self::Op(BooleanBuilder::with_capacity(cap)),
            HistoryColSpec::Value => match vt {
                ValueType::Boolean => Self::ValBool(BooleanBuilder::with_capacity(cap)),
                ValueType::Int64 => Self::ValInt64(Int64Builder::with_capacity(cap)),
                ValueType::Float64 => Self::ValFloat64(Float64Builder::with_capacity(cap)),
                ValueType::String | ValueType::Keyword => {
                    Self::ValUtf8(StringBuilder::with_capacity(cap, cap * 16))
                }
                ValueType::Ref => Self::ValRef(UInt64Builder::with_capacity(cap)),
                ValueType::Timestamp => {
                    Self::ValTimestamp(TimestampMicrosecondBuilder::with_capacity(cap))
                }
                ValueType::Uuid => Self::ValUuid(FixedSizeBinaryBuilder::with_capacity(cap, 16)),
                ValueType::Decimal => {
                    Self::ValDecimal(FixedSizeBinaryBuilder::with_capacity(cap, 17))
                }
                ValueType::Bytes => Self::ValBytes(BinaryBuilder::with_capacity(cap, cap * 16)),
            },
        }
    }

    #[inline]
    fn append_from_col(
        &mut self,
        e: EntityId,
        val_col: Option<&ProjectedValueCol<'_>>,
        idx: usize,
        t: TxId,
        op: bool,
    ) -> Result<()> {
        match self {
            Self::Entity(b) => b.append_value(e),
            Self::Tx(b) => b.append_value(t),
            Self::Op(b) => b.append_value(op),
            Self::ValBool(b) => {
                let Some(ProjectedValueCol::Bool(arr)) = val_col else {
                    return Err(MesoError::CorruptedData(
                        "Missing projected v_bool column".into(),
                    ));
                };
                if arr.is_null(idx) {
                    return Err(MesoError::CorruptedData(format!(
                        "Null v_bool value at row {idx}"
                    )));
                }
                b.append_value(arr.value(idx));
            }
            Self::ValInt64(b) => {
                let Some(ProjectedValueCol::Int64(arr)) = val_col else {
                    return Err(MesoError::CorruptedData(
                        "Missing projected v_int column".into(),
                    ));
                };
                if arr.is_null(idx) {
                    return Err(MesoError::CorruptedData(format!(
                        "Null v_int value at row {idx}"
                    )));
                }
                b.append_value(arr.value(idx));
            }
            Self::ValFloat64(b) => {
                let Some(ProjectedValueCol::Float64(arr)) = val_col else {
                    return Err(MesoError::CorruptedData(
                        "Missing projected v_float column".into(),
                    ));
                };
                if arr.is_null(idx) {
                    return Err(MesoError::CorruptedData(format!(
                        "Null v_float value at row {idx}"
                    )));
                }
                b.append_value(canonicalize_f64(arr.value(idx)));
            }
            Self::ValUtf8(b) => {
                let Some(ProjectedValueCol::String(arr) | ProjectedValueCol::Keyword(arr)) =
                    val_col
                else {
                    return Err(MesoError::CorruptedData(
                        "Missing projected v_str/v_kw column".into(),
                    ));
                };
                if arr.is_null(idx) {
                    return Err(MesoError::CorruptedData(format!(
                        "Null v_str/v_kw value at row {idx}"
                    )));
                }
                b.append_value(arr.value(idx));
            }
            Self::ValRef(b) => {
                let Some(ProjectedValueCol::Ref(arr)) = val_col else {
                    return Err(MesoError::CorruptedData(
                        "Missing projected v_ref column".into(),
                    ));
                };
                if arr.is_null(idx) {
                    return Err(MesoError::CorruptedData(format!(
                        "Null v_ref value at row {idx}"
                    )));
                }
                b.append_value(arr.value(idx));
            }
            Self::ValTimestamp(b) => {
                let Some(ProjectedValueCol::Timestamp(arr)) = val_col else {
                    return Err(MesoError::CorruptedData(
                        "Missing projected v_time column".into(),
                    ));
                };
                if arr.is_null(idx) {
                    return Err(MesoError::CorruptedData(format!(
                        "Null v_time value at row {idx}"
                    )));
                }
                b.append_value(arr.value(idx));
            }
            Self::ValUuid(b) => {
                let Some(ProjectedValueCol::Uuid(arr)) = val_col else {
                    return Err(MesoError::CorruptedData(
                        "Missing projected v_uuid column".into(),
                    ));
                };
                if arr.is_null(idx) {
                    return Err(MesoError::CorruptedData(format!(
                        "Null v_uuid value at row {idx}"
                    )));
                }
                b.append_value(arr.value(idx)).map_err(MesoError::Arrow)?;
            }
            Self::ValDecimal(b) => {
                let Some(ProjectedValueCol::Decimal(arr)) = val_col else {
                    return Err(MesoError::CorruptedData(
                        "Missing projected v_dec column".into(),
                    ));
                };
                if arr.is_null(idx) {
                    return Err(MesoError::CorruptedData(format!(
                        "Null v_dec value at row {idx}"
                    )));
                }
                let _ = decode_decimal_bytes(arr.value(idx))?;
                b.append_value(arr.value(idx)).map_err(MesoError::Arrow)?;
            }
            Self::ValBytes(b) => {
                let Some(ProjectedValueCol::Bytes(arr)) = val_col else {
                    return Err(MesoError::CorruptedData(
                        "Missing projected v_bytes column".into(),
                    ));
                };
                if arr.is_null(idx) {
                    return Err(MesoError::CorruptedData(format!(
                        "Null v_bytes value at row {idx}"
                    )));
                }
                b.append_value(arr.value(idx));
            }
        }
        Ok(())
    }

    fn append_from_value(
        &mut self,
        e: EntityId,
        val: Option<&Value>,
        t: TxId,
        op: bool,
    ) -> Result<()> {
        match self {
            Self::Entity(b) => b.append_value(e),
            Self::Tx(b) => b.append_value(t),
            Self::Op(b) => b.append_value(op),
            Self::ValBool(b) => {
                let Some(Value::Boolean(v)) = val else {
                    return Err(MesoError::CorruptedData(
                        "Expected Boolean pending value".into(),
                    ));
                };
                b.append_value(*v);
            }
            Self::ValInt64(b) => {
                let Some(Value::Int64(v)) = val else {
                    return Err(MesoError::CorruptedData(
                        "Expected Int64 pending value".into(),
                    ));
                };
                b.append_value(*v);
            }
            Self::ValFloat64(b) => {
                let Some(Value::Float64(v)) = val else {
                    return Err(MesoError::CorruptedData(
                        "Expected Float64 pending value".into(),
                    ));
                };
                b.append_value(canonicalize_f64(*v));
            }
            Self::ValUtf8(b) => {
                let Some(Value::String(s) | Value::Keyword(s)) = val else {
                    return Err(MesoError::CorruptedData(
                        "Expected String/Keyword pending value".into(),
                    ));
                };
                b.append_value(s.as_str());
            }
            Self::ValRef(b) => {
                let Some(Value::Ref(r)) = val else {
                    return Err(MesoError::CorruptedData(
                        "Expected Ref pending value".into(),
                    ));
                };
                b.append_value(*r);
            }
            Self::ValTimestamp(b) => {
                let Some(Value::Timestamp(ts)) = val else {
                    return Err(MesoError::CorruptedData(
                        "Expected Timestamp pending value".into(),
                    ));
                };
                b.append_value(*ts);
            }
            Self::ValUuid(b) => {
                let Some(Value::Uuid(u)) = val else {
                    return Err(MesoError::CorruptedData(
                        "Expected Uuid pending value".into(),
                    ));
                };
                b.append_value(u).map_err(MesoError::Arrow)?;
            }
            Self::ValDecimal(b) => {
                let Some(Value::Decimal { mantissa, scale }) = val else {
                    return Err(MesoError::CorruptedData(
                        "Expected Decimal pending value".into(),
                    ));
                };
                let encoded = encode_decimal_bytes(*mantissa, *scale);
                b.append_value(encoded).map_err(MesoError::Arrow)?;
            }
            Self::ValBytes(b) => {
                let Some(Value::Bytes(bytes)) = val else {
                    return Err(MesoError::CorruptedData(
                        "Expected Bytes pending value".into(),
                    ));
                };
                b.append_value(bytes.as_slice());
            }
        }
        Ok(())
    }

    fn finish(self) -> ArrayRef {
        match self {
            Self::Entity(mut b) | Self::Tx(mut b) | Self::ValRef(mut b) => Arc::new(b.finish()),
            Self::Op(mut b) | Self::ValBool(mut b) => Arc::new(b.finish()),
            Self::ValInt64(mut b) => Arc::new(b.finish()),
            Self::ValFloat64(mut b) => Arc::new(b.finish()),
            Self::ValUtf8(mut b) => Arc::new(b.finish()),
            Self::ValTimestamp(mut b) => Arc::new(b.finish()),
            Self::ValUuid(mut b) | Self::ValDecimal(mut b) => Arc::new(b.finish()),
            Self::ValBytes(mut b) => Arc::new(b.finish()),
        }
    }
}

trait HistoryRowSink {
    fn emit_from_col(
        &mut self,
        e: EntityId,
        val_col: Option<&ProjectedValueCol<'_>>,
        idx: usize,
        t: TxId,
        op: bool,
    ) -> Result<bool>;

    fn emit_pending(&mut self, e: EntityId, val: Option<&Value>, t: TxId, op: bool)
    -> Result<bool>;
}

struct ColumnarHistorySink {
    builders: Vec<HistoryOutBuilder>,
    offset: usize,
    limit: usize,
    matched_seen: usize,
    emitted: usize,
}

impl ColumnarHistorySink {
    fn new(proj_cols: &[HistoryColSpec], vt: &ValueType, offset: usize, limit: usize) -> Self {
        let cap = limit.min(65_536);
        let builders = proj_cols
            .iter()
            .map(|&spec| HistoryOutBuilder::new(spec, vt, cap))
            .collect();
        Self {
            builders,
            offset,
            limit,
            matched_seen: 0,
            emitted: 0,
        }
    }

    fn finish(self) -> Vec<ArrayRef> {
        self.builders
            .into_iter()
            .map(HistoryOutBuilder::finish)
            .collect()
    }
}

impl HistoryRowSink for ColumnarHistorySink {
    #[inline]
    fn emit_from_col(
        &mut self,
        e: EntityId,
        val_col: Option<&ProjectedValueCol<'_>>,
        idx: usize,
        t: TxId,
        op: bool,
    ) -> Result<bool> {
        if self.emitted >= self.limit {
            return Ok(false);
        }
        if self.matched_seen < self.offset {
            self.matched_seen += 1;
            return Ok(true);
        }
        for builder in &mut self.builders {
            builder.append_from_col(e, val_col, idx, t, op)?;
        }
        self.matched_seen += 1;
        self.emitted += 1;
        Ok(self.emitted < self.limit)
    }

    fn emit_pending(
        &mut self,
        e: EntityId,
        val: Option<&Value>,
        t: TxId,
        op: bool,
    ) -> Result<bool> {
        if self.emitted >= self.limit {
            return Ok(false);
        }
        if self.matched_seen < self.offset {
            self.matched_seen += 1;
            return Ok(true);
        }
        for builder in &mut self.builders {
            builder.append_from_value(e, val, t, op)?;
        }
        self.matched_seen += 1;
        self.emitted += 1;
        Ok(self.emitted < self.limit)
    }
}

/// Hybrid dense bitset (`< 4_194_304` IDs, `<= 512 KiB`) + `RoaringTreemap` fallback sink for distinct entity/tx counts.
struct DistinctU64HistorySink {
    count_tx: bool,
    dense_words: Vec<u64>,
    sparse_seen: Option<RoaringTreemap>,
}

impl DistinctU64HistorySink {
    fn new(count_tx: bool) -> Self {
        Self {
            count_tx,
            dense_words: Vec::new(),
            sparse_seen: None,
        }
    }

    #[inline]
    fn record(&mut self, val: u64) {
        if val < DENSE_BITSET_LIMIT {
            let word_idx = (val >> 6) as usize;
            if word_idx >= self.dense_words.len() {
                self.dense_words.resize(word_idx + 1, 0);
            }
            self.dense_words[word_idx] |= 1u64 << (val & 63);
        } else {
            self.sparse_seen
                .get_or_insert_with(RoaringTreemap::new)
                .insert(val);
        }
    }

    fn len(&self) -> u64 {
        let dense_count: u64 = self
            .dense_words
            .iter()
            .map(|w| u64::from(w.count_ones()))
            .sum();
        dense_count.saturating_add(self.sparse_seen.as_ref().map_or(0, RoaringTreemap::len))
    }
}

impl HistoryRowSink for DistinctU64HistorySink {
    #[inline]
    fn emit_from_col(
        &mut self,
        e: EntityId,
        _val_col: Option<&ProjectedValueCol<'_>>,
        _idx: usize,
        t: TxId,
        _op: bool,
    ) -> Result<bool> {
        self.record(if self.count_tx { t } else { e });
        Ok(true)
    }

    #[inline]
    fn emit_pending(
        &mut self,
        e: EntityId,
        _val: Option<&Value>,
        t: TxId,
        _op: bool,
    ) -> Result<bool> {
        self.record(if self.count_tx { t } else { e });
        Ok(true)
    }
}

#[derive(Clone, Copy)]
#[allow(
    clippy::struct_field_names,
    reason = "local_ prefix distinguishes projected batch indices from root schema indices"
)]
struct HistoryBatchIndices {
    local_e: usize,
    local_a: usize,
    local_v: Option<usize>,
    local_t: Option<usize>,
    local_tx_time: Option<usize>,
    local_op: Option<usize>,
    local_vf: Option<usize>,
    local_vto: Option<usize>,
}

impl HistoryBatchIndices {
    #[allow(
        clippy::fn_params_excessive_bools,
        reason = "internal column-projection flags for temporal history streaming"
    )]
    fn build_projected(
        val_root: Option<usize>,
        need_t: bool,
        need_tx_time: bool,
        need_op: bool,
        need_valid_bounds: bool,
    ) -> Result<(Vec<usize>, Self)> {
        let mut cols = vec![COL_E, COL_A];
        if let Some(vc) = val_root {
            cols.push(vc);
        }
        if need_t {
            cols.push(COL_T);
        }
        if need_tx_time {
            cols.push(COL_TX_TIME);
        }
        if need_op {
            cols.push(COL_OP);
        }
        if need_valid_bounds {
            cols.push(COL_VALID_FROM);
            cols.push(COL_VALID_TO);
        }
        cols.sort_unstable();
        cols.dedup();

        let indices = Self {
            local_e: resolve_local_col(&cols, COL_E)?,
            local_a: resolve_local_col(&cols, COL_A)?,
            local_v: match val_root {
                Some(vc) => Some(resolve_local_col(&cols, vc)?),
                None => None,
            },
            local_t: if need_t {
                Some(resolve_local_col(&cols, COL_T)?)
            } else {
                None
            },
            local_tx_time: if need_tx_time {
                Some(resolve_local_col(&cols, COL_TX_TIME)?)
            } else {
                None
            },
            local_op: if need_op {
                Some(resolve_local_col(&cols, COL_OP)?)
            } else {
                None
            },
            local_vf: if need_valid_bounds {
                Some(resolve_local_col(&cols, COL_VALID_FROM)?)
            } else {
                None
            },
            local_vto: if need_valid_bounds {
                Some(resolve_local_col(&cols, COL_VALID_TO)?)
            } else {
                None
            },
        };
        Ok((cols, indices))
    }

    #[allow(
        clippy::fn_params_excessive_bools,
        reason = "internal column-projection flags for temporal history streaming"
    )]
    fn from_full_batch(
        val_root: Option<usize>,
        need_t: bool,
        need_tx_time: bool,
        need_op: bool,
        need_valid_bounds: bool,
    ) -> Self {
        Self {
            local_e: COL_E,
            local_a: COL_A,
            local_v: val_root,
            local_t: need_t.then_some(COL_T),
            local_tx_time: need_tx_time.then_some(COL_TX_TIME),
            local_op: need_op.then_some(COL_OP),
            local_vf: need_valid_bounds.then_some(COL_VALID_FROM),
            local_vto: need_valid_bounds.then_some(COL_VALID_TO),
        }
    }
}

struct PendingRetraction {
    e: EntityId,
    a: AttributeId,
    v: Option<Value>,
    t: TxId,
    tx_time: TimestampMicros,
    valid_to: TimestampMicros,
}

#[inline]
fn passes_tx_filters(t: TxId, tx_time: TimestampMicros, req: &HistoryStreamRequest<'_>) -> bool {
    if let Some(tc) = req.tx_const
        && t != tc
    {
        return false;
    }
    if let Some(max_t) = req.as_of_tx
        && t > max_t
    {
        return false;
    }
    if let Some(max_tt) = req.as_of_tx_time
        && tx_time > max_tt
    {
        return false;
    }
    true
}

fn stream_direct_history_batch<S: HistoryRowSink>(
    batch: &RecordBatch,
    indices: &HistoryBatchIndices,
    req: &HistoryStreamRequest<'_>,
    mut dedup_mode: BatchDedup<'_>,
    sink: &mut S,
) -> Result<bool> {
    let n = batch.num_rows();
    if n == 0 {
        return Ok(true);
    }

    let e_arr: &UInt64Array = downcast_local_col(batch, indices.local_e, "e")?;
    let a_arr: &UInt32Array = downcast_local_col(batch, indices.local_a, "a")?;
    let op_arr: Option<&BooleanArray> = match indices.local_op {
        Some(idx) => Some(downcast_local_col(batch, idx, "op")?),
        None => None,
    };
    let t_arr: Option<&UInt64Array> = match indices.local_t {
        Some(idx) => Some(downcast_local_col(batch, idx, "t")?),
        None => None,
    };
    let tx_time_arr: Option<&TimestampMicrosecondArray> = match indices.local_tx_time {
        Some(idx) => Some(downcast_local_col(batch, idx, "tx_time")?),
        None => None,
    };

    if e_arr.null_count() != 0
        || a_arr.null_count() != 0
        || op_arr.is_some_and(|arr| arr.null_count() != 0)
        || t_arr.is_some_and(|arr| arr.null_count() != 0)
        || tx_time_arr.is_some_and(|arr| arr.null_count() != 0)
    {
        return Err(MesoError::CorruptedData(
            "Unexpected null in non-nullable system column".into(),
        ));
    }

    let val_col = match indices.local_v {
        Some(idx) => Some(ProjectedValueCol::from_batch(batch, idx, req.value_type)?),
        None => None,
    };

    let e_s = e_arr.values();
    let a_s = a_arr.values();
    let t_s = t_arr.map(UInt64Array::values);
    let tx_time_s = tx_time_arr.map(TimestampMicrosecondArray::values);

    let target_e = req.entity_id;
    let target_a = req.attr_id;
    let op_const = req.op_const;
    let tx_const = req.tx_const;
    let as_of_tx = req.as_of_tx;
    let as_of_tx_time = req.as_of_tx_time;
    let v_lit = req.v_lit;
    let deadline = req.deadline;

    // Fast branch: zero per-row dedup when globally deduplicating in sink OR when all `e` in
    // this batch are strictly ascending (and strictly above any prior batch's last entity).
    let (bypass_per_row_dedup, update_sorted_boundary) = match &dedup_mode {
        BatchDedup::None => (true, false),
        BatchDedup::Sorted(d) => {
            let strictly_new =
                e_s.windows(2).all(|w| w[0] < w[1]) && d.last_e.is_none_or(|le| e_s[0] > le);
            (strictly_new, strictly_new)
        }
        BatchDedup::RamBatch { .. } => (e_s.windows(2).all(|w| w[0] < w[1]), false),
    };

    if bypass_per_row_dedup {
        let mut last_matched: Option<(EntityId, TxId, bool, usize)> = None;
        for i in 0..n {
            if (i & 0x3FF) == 0 {
                check_deadline(deadline)?;
            }
            if a_s[i] != target_a {
                continue;
            }
            let e = e_s[i];
            if let Some(te) = target_e
                && e != te
            {
                continue;
            }
            let op = op_arr.is_none_or(|arr| arr.value(i));
            if let Some(oc) = op_const
                && op != oc
            {
                continue;
            }
            let t = t_s.map_or(0, |s| s[i]);
            if let Some(tc) = tx_const
                && t != tc
            {
                continue;
            }
            if let Some(mt) = as_of_tx
                && t > mt
            {
                continue;
            }
            if let Some(mtt) = as_of_tx_time
                && let Some(tts) = tx_time_s
                && tts[i] > mtt
            {
                continue;
            }
            if let Some(lit) = v_lit
                && let Some(ref vc) = val_col
                && !vc.matches_value(i, lit)?
            {
                continue;
            }
            if update_sorted_boundary {
                last_matched = Some((e, t, op, i));
            }
            if !sink.emit_from_col(e, val_col.as_ref(), i, t, op)? {
                return Ok(false);
            }
        }
        if update_sorted_boundary
            && let BatchDedup::Sorted(d) = dedup_mode
            && let Some((e, t, op, idx)) = last_matched
        {
            d.set_boundary_row(e, t, op, val_col.as_ref(), idx)?;
        }
        return Ok(true);
    }

    match &mut dedup_mode {
        BatchDedup::Sorted(dedup) => {
            for i in 0..n {
                if (i & 0x3FF) == 0 {
                    check_deadline(deadline)?;
                }
                if a_s[i] != target_a {
                    continue;
                }
                let e = e_s[i];
                if let Some(te) = target_e
                    && e != te
                {
                    continue;
                }
                let op = op_arr.is_none_or(|arr| arr.value(i));
                if let Some(oc) = op_const
                    && op != oc
                {
                    continue;
                }
                let t = t_s.map_or(0, |s| s[i]);
                if let Some(tc) = tx_const
                    && t != tc
                {
                    continue;
                }
                if let Some(mt) = as_of_tx
                    && t > mt
                {
                    continue;
                }
                if let Some(mtt) = as_of_tx_time
                    && let Some(tts) = tx_time_s
                    && tts[i] > mtt
                {
                    continue;
                }
                if let Some(lit) = v_lit
                    && let Some(ref vc) = val_col
                    && !vc.matches_value(i, lit)?
                {
                    continue;
                }
                if !dedup.check_or_insert_col(e, t, op, val_col.as_ref(), i)? {
                    continue;
                }
                if !sink.emit_from_col(e, val_col.as_ref(), i, t, op)? {
                    return Ok(false);
                }
            }
            dedup.finish_batch(val_col.as_ref())?;
        }
        BatchDedup::RamBatch { need_v } => {
            let need_v = *need_v;
            let mut seen: AHashSet<(EntityId, TxId, bool, Option<Value>)> = AHashSet::new();
            for i in 0..n {
                if (i & 0x3FF) == 0 {
                    check_deadline(deadline)?;
                }
                if a_s[i] != target_a {
                    continue;
                }
                let e = e_s[i];
                if let Some(te) = target_e
                    && e != te
                {
                    continue;
                }
                let op = op_arr.is_none_or(|arr| arr.value(i));
                if let Some(oc) = op_const
                    && op != oc
                {
                    continue;
                }
                let t = t_s.map_or(0, |s| s[i]);
                if let Some(tc) = tx_const
                    && t != tc
                {
                    continue;
                }
                if let Some(mt) = as_of_tx
                    && t > mt
                {
                    continue;
                }
                if let Some(mtt) = as_of_tx_time
                    && let Some(tts) = tx_time_s
                    && tts[i] > mtt
                {
                    continue;
                }
                if let Some(lit) = v_lit
                    && let Some(ref vc) = val_col
                    && !vc.matches_value(i, lit)?
                {
                    continue;
                }
                let v_key = if need_v {
                    match &val_col {
                        Some(vc) => Some(vc.decode(i)?),
                        None => None,
                    }
                } else {
                    None
                };
                if !seen.insert((e, t, op, v_key)) {
                    continue;
                }
                if !sink.emit_from_col(e, val_col.as_ref(), i, t, op)? {
                    return Ok(false);
                }
            }
        }
        BatchDedup::None => unreachable!(),
    }

    Ok(true)
}

fn flush_pending_retraction<S: HistoryRowSink>(
    pending: &PendingRetraction,
    closed_by_next: Option<(TxId, TimestampMicros)>,
    req: &HistoryStreamRequest<'_>,
    dedup: Option<&mut SortedEntityDedup>,
    val_col: Option<&ProjectedValueCol<'_>>,
    sink: &mut S,
) -> Result<bool> {
    if req.op_const == Some(true) {
        return Ok(true);
    }
    let (t_retract, tx_time_retract) = match closed_by_next {
        Some((next_t, next_tx_time)) => {
            if next_t < pending.t {
                // Retroactive abutment: the later valid-time row was written in an earlier tx.
                return Ok(true);
            }
            (next_t, next_tx_time)
        }
        None => (pending.t, pending.tx_time),
    };

    if !passes_tx_filters(t_retract, tx_time_retract, req) {
        return Ok(true);
    }
    if let Some(lit) = req.v_lit
        && pending.v.as_ref() != Some(lit)
    {
        return Ok(true);
    }
    if let Some(d) = dedup
        && !d.check_or_insert_pending(pending.e, t_retract, false, pending.v.as_ref(), val_col)?
    {
        return Ok(true);
    }
    sink.emit_pending(pending.e, pending.v.as_ref(), t_retract, false)
}

#[allow(
    clippy::too_many_arguments,
    reason = "legacy compacted history streaming requires file metadata, request, projection/dedup flags, and sink"
)]
fn stream_legacy_compacted_file<S: HistoryRowSink>(
    cached: &CachedParquetFile,
    req: &HistoryStreamRequest<'_>,
    need_v_out: bool,
    dedup_enabled: bool,
    need_v_for_dedup: bool,
    sink: &mut S,
) -> Result<bool> {
    let need_v = need_v_out || need_v_for_dedup || req.v_lit.is_some() || req.is_many;
    let need_tx_time = req.as_of_tx_time.is_some();
    let val_root = need_v.then(|| value_type_to_col(req.value_type));

    let (needed_cols, indices) =
        HistoryBatchIndices::build_projected(val_root, true, need_tx_time, true, true)?;

    // Do NOT prune on as_of_tx / as_of_tx_time for legacy compacted files because a later-tx
    // row may be needed to resolve `closed_by_next` for an earlier row's `valid_to`.
    let rg_filter = ScanFilter {
        entity_id: req.entity_id,
        entity_range: None,
        attr_id: Some(req.attr_id),
        valid_at: None,
        as_of_tx: None,
        as_of_tx_time: None,
        history: true,
    };

    let Some(reader) =
        open_cached_reader_with_batch_size(cached, &rg_filter, Some(&needed_cols), req.batch_size)?
    else {
        return Ok(true);
    };

    let mut pending: Option<PendingRetraction> = None;
    let mut dedup = dedup_enabled.then(|| SortedEntityDedup::new(need_v_for_dedup));
    let target_e = req.entity_id;
    let target_a = req.attr_id;

    for batch_res in reader {
        let batch = batch_res?;
        let num_rows = batch.num_rows();
        if num_rows == 0 {
            continue;
        }

        let e_arr: &UInt64Array = downcast_local_col(&batch, indices.local_e, "e")?;
        let a_arr: &UInt32Array = downcast_local_col(&batch, indices.local_a, "a")?;
        let t_arr: &UInt64Array = downcast_local_col(&batch, indices.local_t.unwrap(), "t")?;
        let tx_time_arr: Option<&TimestampMicrosecondArray> = match indices.local_tx_time {
            Some(idx) => Some(downcast_local_col(&batch, idx, "tx_time")?),
            None => None,
        };
        let op_arr: &BooleanArray = downcast_local_col(&batch, indices.local_op.unwrap(), "op")?;
        let vf_arr: &TimestampMicrosecondArray =
            downcast_local_col(&batch, indices.local_vf.unwrap(), "valid_from")?;
        let vto_arr: &TimestampMicrosecondArray =
            downcast_local_col(&batch, indices.local_vto.unwrap(), "valid_to")?;

        if e_arr.null_count() != 0
            || a_arr.null_count() != 0
            || t_arr.null_count() != 0
            || op_arr.null_count() != 0
            || vf_arr.null_count() != 0
            || vto_arr.null_count() != 0
            || tx_time_arr.is_some_and(|arr| arr.null_count() != 0)
        {
            return Err(MesoError::CorruptedData(
                "Unexpected null in non-nullable system column".into(),
            ));
        }

        let val_col = match indices.local_v {
            Some(idx) => Some(ProjectedValueCol::from_batch(&batch, idx, req.value_type)?),
            None => None,
        };

        let e_s = e_arr.values();
        let a_s = a_arr.values();
        let t_s = t_arr.values();
        let tx_time_s = tx_time_arr.map(TimestampMicrosecondArray::values);
        let vf_s = vf_arr.values();
        let vto_s = vto_arr.values();

        for i in 0..num_rows {
            if (i & 0x3FF) == 0 {
                check_deadline(req.deadline)?;
            }

            let e = e_s[i];
            let a = a_s[i];
            if a != target_a || target_e.is_some_and(|te| e != te) {
                if let Some(p) = pending.take()
                    && !flush_pending_retraction(
                        &p,
                        None,
                        req,
                        dedup.as_mut(),
                        val_col.as_ref(),
                        sink,
                    )?
                {
                    return Ok(false);
                }
                continue;
            }

            let t = t_s[i];
            let tx_time = tx_time_s.map_or(0, |s| s[i]);
            let vf = vf_s[i];
            let vto = vto_s[i];

            // Resolve pending lookahead BEFORE skipping `!op_arr.value(i)` to match
            // `scan_temporal_cached`'s `group.get(i + 1)` timeline semantics.
            if let Some(p) = pending.take() {
                let same_key = if e == p.e && a == p.a {
                    if req.is_many {
                        match (&p.v, &val_col) {
                            (Some(pv), Some(vc)) => vc.matches_value(i, pv)?,
                            _ => false,
                        }
                    } else {
                        true
                    }
                } else {
                    false
                };
                let closed = (same_key && vf == p.valid_to).then_some((t, tx_time));
                if !flush_pending_retraction(
                    &p,
                    closed,
                    req,
                    dedup.as_mut(),
                    val_col.as_ref(),
                    sink,
                )? {
                    return Ok(false);
                }
            }

            if !op_arr.value(i) {
                continue;
            }

            let row_matches_v = match (req.v_lit, &val_col) {
                (Some(lit), Some(vc)) => vc.matches_value(i, lit)?,
                _ => true,
            };

            if req.op_const != Some(false) && row_matches_v && passes_tx_filters(t, tx_time, req) {
                let should_emit = match dedup.as_mut() {
                    Some(d) => d.check_or_insert_col(e, t, true, val_col.as_ref(), i)?,
                    None => true,
                };
                if should_emit && !sink.emit_from_col(e, val_col.as_ref(), i, t, true)? {
                    return Ok(false);
                }
            }

            if vto < i64::MAX && req.op_const != Some(true) && row_matches_v {
                let carried_v = if need_v {
                    match &val_col {
                        Some(vc) => Some(vc.decode(i)?),
                        None => None,
                    }
                } else {
                    None
                };
                pending = Some(PendingRetraction {
                    e,
                    a,
                    v: carried_v,
                    t,
                    tx_time,
                    valid_to: vto,
                });
            }
        }

        if let Some(ref mut d) = dedup {
            d.finish_batch(val_col.as_ref())?;
        }
    }

    if let Some(p) = pending.take()
        && !flush_pending_retraction(&p, None, req, dedup.as_mut(), None, sink)?
    {
        return Ok(false);
    }

    Ok(true)
}

#[allow(
    clippy::too_many_arguments,
    clippy::fn_params_excessive_bools,
    reason = "internal column-projection flags for temporal history streaming"
)]
fn stream_history_into_sink<S: HistoryRowSink>(
    compacted_meta: &[CachedParquetFile],
    volatile_meta: &[CachedParquetFile],
    ram_batches: &[(u64, RecordBatch)],
    req: &HistoryStreamRequest<'_>,
    need_v_out: bool,
    need_t_out: bool,
    need_op_out: bool,
    dedup_enabled: bool,
    need_v_for_dedup: bool,
    sink: &mut S,
) -> Result<()> {
    if let (Some(tc), Some(max_t)) = (req.tx_const, req.as_of_tx)
        && tc > max_t
    {
        return Ok(());
    }

    let need_v = need_v_out || req.v_lit.is_some() || (dedup_enabled && need_v_for_dedup);
    let need_t = need_t_out || dedup_enabled || req.tx_const.is_some() || req.as_of_tx.is_some();
    let need_op = need_op_out || dedup_enabled || req.op_const.is_some();
    let need_tx_time = req.as_of_tx_time.is_some();
    let val_root = need_v.then(|| value_type_to_col(req.value_type));

    let (direct_cols, direct_pq_indices) =
        HistoryBatchIndices::build_projected(val_root, need_t, need_tx_time, need_op, false)?;
    let ram_indices =
        HistoryBatchIndices::from_full_batch(val_root, need_t, need_tx_time, need_op, false);

    let effective_as_of_tx = match (req.as_of_tx, req.tx_const) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    };

    let direct_rg_filter = ScanFilter {
        entity_id: req.entity_id,
        entity_range: None,
        attr_id: Some(req.attr_id),
        valid_at: None,
        as_of_tx: effective_as_of_tx,
        as_of_tx_time: req.as_of_tx_time,
        history: true,
    };

    // 1. Compacted Parquet files (modern sidecar, or legacy with `op_const == Some(true)` direct,
    //    or legacy with inline cross-batch retraction synthesis)
    for cached in compacted_meta {
        if cached.has_sidecar || req.op_const == Some(true) {
            if req.op_const != Some(false)
                && let Some(reader) = open_cached_reader_with_batch_size(
                    cached,
                    &direct_rg_filter,
                    Some(&direct_cols),
                    req.batch_size,
                )?
            {
                let mut dedup = dedup_enabled.then(|| SortedEntityDedup::new(need_v_for_dedup));
                for batch_res in reader {
                    let batch = batch_res?;
                    let mode = match dedup.as_mut() {
                        Some(d) => BatchDedup::Sorted(d),
                        None => BatchDedup::None,
                    };
                    if !stream_direct_history_batch(&batch, &direct_pq_indices, req, mode, sink)? {
                        return Ok(());
                    }
                }
            }
            if cached.has_sidecar
                && req.op_const != Some(true)
                && let Some(ref sidecar) = cached.sidecar
                && let Some(reader) = open_cached_reader_with_batch_size(
                    sidecar,
                    &direct_rg_filter,
                    Some(&direct_cols),
                    req.batch_size,
                )?
            {
                let mut dedup = dedup_enabled.then(|| SortedEntityDedup::new(need_v_for_dedup));
                for batch_res in reader {
                    let batch = batch_res?;
                    let mode = match dedup.as_mut() {
                        Some(d) => BatchDedup::Sorted(d),
                        None => BatchDedup::None,
                    };
                    if !stream_direct_history_batch(&batch, &direct_pq_indices, req, mode, sink)? {
                        return Ok(());
                    }
                }
            }
        } else if !stream_legacy_compacted_file(
            cached,
            req,
            need_v_out,
            dedup_enabled,
            need_v_for_dedup,
            sink,
        )? {
            return Ok(());
        }
    }

    // 2. Volatile Parquet files
    for cached in volatile_meta {
        if let Some(reader) = open_cached_reader_with_batch_size(
            cached,
            &direct_rg_filter,
            Some(&direct_cols),
            req.batch_size,
        )? {
            let mut dedup = dedup_enabled.then(|| SortedEntityDedup::new(need_v_for_dedup));
            for batch_res in reader {
                let batch = batch_res?;
                let mode = match dedup.as_mut() {
                    Some(d) => BatchDedup::Sorted(d),
                    None => BatchDedup::None,
                };
                if !stream_direct_history_batch(&batch, &direct_pq_indices, req, mode, sink)? {
                    return Ok(());
                }
            }
        }
    }

    // 3. Live RAM batches
    for (_batch_id, batch) in ram_batches {
        let mode = if dedup_enabled {
            BatchDedup::RamBatch {
                need_v: need_v_for_dedup,
            }
        } else {
            BatchDedup::None
        };
        if !stream_direct_history_batch(batch, &ram_indices, req, mode, sink)? {
            return Ok(());
        }
    }

    Ok(())
}

/// Streams a single-pattern `history: true` audit query directly from projected Parquet
/// batches + RAM batches into typed Arrow column builders with zero `Vec<DatomRow>`,
/// zero `Relation`, and zero `AHashSet<Vec<Value>>` allocations on the hot path.
pub(crate) fn stream_history_columns(
    compacted_meta: &[CachedParquetFile],
    volatile_meta: &[CachedParquetFile],
    ram_batches: &[(u64, RecordBatch)],
    req: &HistoryStreamRequest<'_>,
    proj_cols: &[HistoryColSpec],
    need_v_for_dedup: bool,
) -> Result<Vec<ArrayRef>> {
    let mut sink = ColumnarHistorySink::new(proj_cols, req.value_type, req.offset, req.limit);
    if req.limit == 0 {
        return Ok(sink.finish());
    }

    let need_v_out = proj_cols.contains(&HistoryColSpec::Value);
    let need_t_out = proj_cols.contains(&HistoryColSpec::Tx);
    let need_op_out = proj_cols.contains(&HistoryColSpec::Op);

    stream_history_into_sink(
        compacted_meta,
        volatile_meta,
        ram_batches,
        req,
        need_v_out,
        need_t_out,
        need_op_out,
        true,
        need_v_for_dedup,
        &mut sink,
    )?;

    Ok(sink.finish())
}

/// Counts distinct Entity IDs (`count_tx == false`) or Transaction IDs (`count_tx == true`)
/// across a single-pattern `history: true` audit scan using a dense L2-resident `Vec<u64>`
/// bitset (`< 4M` IDs) + `RoaringTreemap` fallback with zero `Vec<DatomRow>` and zero boxing.
pub(crate) fn count_history_distinct_u64(
    compacted_meta: &[CachedParquetFile],
    volatile_meta: &[CachedParquetFile],
    ram_batches: &[(u64, RecordBatch)],
    req: &HistoryStreamRequest<'_>,
    count_tx: bool,
) -> Result<u64> {
    let mut sink = DistinctU64HistorySink::new(count_tx);
    stream_history_into_sink(
        compacted_meta,
        volatile_meta,
        ram_batches,
        req,
        false,
        count_tx,
        false,
        false,
        false,
        &mut sink,
    )?;
    Ok(sink.len())
}

// =============================================================================
// `:with`-Compliant Unboxed Aggregations & 1D `as_of` Parquet Engine (Phase 6B §4.1, §4.2)
// =============================================================================

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FastAggKind {
    Count,
    CountDistinct,
    Sum,
    Min,
    Max,
    Avg,
}

impl FastAggKind {
    #[inline]
    pub(crate) fn from_agg_kind(kind: crate::executor::AggKind) -> Option<Self> {
        match kind {
            crate::executor::AggKind::Count => Some(Self::Count),
            crate::executor::AggKind::CountDistinct => Some(Self::CountDistinct),
            crate::executor::AggKind::Sum => Some(Self::Sum),
            crate::executor::AggKind::Min => Some(Self::Min),
            crate::executor::AggKind::Max => Some(Self::Max),
            crate::executor::AggKind::Avg => Some(Self::Avg),
            _ => None,
        }
    }

    #[inline]
    pub(crate) fn is_dup_insensitive(self) -> bool {
        matches!(self, Self::Min | Self::Max | Self::CountDistinct)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AggTarget {
    Entity,
    Value,
}

#[inline]
pub(crate) fn fast_agg_supported_for_type(
    kind: FastAggKind,
    target: AggTarget,
    vt: &ValueType,
) -> bool {
    match (target, kind) {
        (_, FastAggKind::Count) | (AggTarget::Entity, _) => true,
        (AggTarget::Value, FastAggKind::Sum | FastAggKind::Avg) => {
            matches!(vt, ValueType::Int64 | ValueType::Float64 | ValueType::Ref)
        }
        (AggTarget::Value, FastAggKind::CountDistinct | FastAggKind::Min | FastAggKind::Max) => {
            matches!(
                vt,
                ValueType::Boolean
                    | ValueType::Int64
                    | ValueType::Float64
                    | ValueType::Ref
                    | ValueType::Timestamp
            )
        }
    }
}

#[inline]
pub(crate) fn fast_dedup_supported_for_type(vt: &ValueType) -> bool {
    matches!(
        vt,
        ValueType::Boolean
            | ValueType::Int64
            | ValueType::Float64
            | ValueType::Ref
            | ValueType::Timestamp
    )
}

/// Zero-boxing primitive aggregate accumulator slot (`Count`, `CountDistinct`, `Sum`, `Min`, `Max`, `Avg`).
#[derive(Debug, Clone)]
pub(crate) enum UnboxedAggSlot {
    Count(i64),
    CountDistinctI64(AHashSet<i64>),
    CountDistinctU64(AHashSet<u64>),
    CountDistinctF64(AHashSet<u64>),
    CountDistinctBool(u8),
    SumInt {
        has_any: bool,
        int_acc: i64,
        float_acc: Option<f64>,
    },
    SumFloat {
        has_any: bool,
        acc: f64,
    },
    MinI64(Option<i64>),
    MinU64(Option<u64>),
    MinF64(Option<f64>),
    MinTs(Option<i64>),
    MinBool(Option<bool>),
    MaxI64(Option<i64>),
    MaxU64(Option<u64>),
    MaxF64(Option<f64>),
    MaxTs(Option<i64>),
    MaxBool(Option<bool>),
    Avg {
        sum: f64,
        count: u64,
    },
}

impl UnboxedAggSlot {
    pub(crate) fn new(kind: FastAggKind, target: AggTarget, vt: &ValueType) -> Result<Self> {
        let effective_vt = match target {
            AggTarget::Entity => &ValueType::Ref,
            AggTarget::Value => vt,
        };
        match (kind, effective_vt) {
            (FastAggKind::Count, _) => Ok(Self::Count(0)),
            (FastAggKind::CountDistinct, ValueType::Int64 | ValueType::Timestamp) => {
                Ok(Self::CountDistinctI64(AHashSet::new()))
            }
            (FastAggKind::CountDistinct, ValueType::Ref) => {
                Ok(Self::CountDistinctU64(AHashSet::new()))
            }
            (FastAggKind::CountDistinct, ValueType::Float64) => {
                Ok(Self::CountDistinctF64(AHashSet::new()))
            }
            (FastAggKind::CountDistinct, ValueType::Boolean) => Ok(Self::CountDistinctBool(0)),
            (FastAggKind::Sum, ValueType::Int64 | ValueType::Ref) => Ok(Self::SumInt {
                has_any: false,
                int_acc: 0,
                float_acc: None,
            }),
            (FastAggKind::Sum, ValueType::Float64) => Ok(Self::SumFloat {
                has_any: false,
                acc: 0.0,
            }),
            (FastAggKind::Min, ValueType::Int64) => Ok(Self::MinI64(None)),
            (FastAggKind::Min, ValueType::Ref) => Ok(Self::MinU64(None)),
            (FastAggKind::Min, ValueType::Float64) => Ok(Self::MinF64(None)),
            (FastAggKind::Min, ValueType::Timestamp) => Ok(Self::MinTs(None)),
            (FastAggKind::Min, ValueType::Boolean) => Ok(Self::MinBool(None)),
            (FastAggKind::Max, ValueType::Int64) => Ok(Self::MaxI64(None)),
            (FastAggKind::Max, ValueType::Ref) => Ok(Self::MaxU64(None)),
            (FastAggKind::Max, ValueType::Float64) => Ok(Self::MaxF64(None)),
            (FastAggKind::Max, ValueType::Timestamp) => Ok(Self::MaxTs(None)),
            (FastAggKind::Max, ValueType::Boolean) => Ok(Self::MaxBool(None)),
            (FastAggKind::Avg, ValueType::Int64 | ValueType::Float64 | ValueType::Ref) => {
                Ok(Self::Avg { sum: 0.0, count: 0 })
            }
            _ => Err(MesoError::PlanError(format!(
                "Unsupported unboxed aggregate {kind:?} for {effective_vt:?}"
            ))),
        }
    }

    #[inline]
    pub(crate) fn push_count_only(&mut self) {
        if let Self::Count(n) = self {
            *n += 1;
        }
    }

    #[inline]
    #[allow(
        clippy::cast_precision_loss,
        reason = "floating-point temporal pre-aggregation"
    )]
    pub(crate) fn push_i64(&mut self, v: i64) {
        match self {
            Self::Count(n) => *n += 1,
            Self::CountDistinctI64(set) => {
                set.insert(v);
            }
            Self::SumInt {
                has_any,
                int_acc,
                float_acc,
            } => {
                *has_any = true;
                if let Some(f) = float_acc {
                    *f += v as f64;
                } else if let Some(s) = int_acc.checked_add(v) {
                    *int_acc = s;
                } else {
                    *float_acc = Some((*int_acc as f64) + (v as f64));
                }
            }
            Self::SumFloat { has_any, acc } => {
                *has_any = true;
                *acc += v as f64;
            }
            Self::MinI64(cur) | Self::MinTs(cur) => {
                *cur = Some(cur.map_or(v, |c| c.min(v)));
            }
            Self::MaxI64(cur) | Self::MaxTs(cur) => {
                *cur = Some(cur.map_or(v, |c| c.max(v)));
            }
            Self::Avg { sum, count } => {
                *sum += v as f64;
                *count += 1;
            }
            _ => {}
        }
    }

    #[inline]
    #[allow(
        clippy::cast_precision_loss,
        reason = "floating-point temporal pre-aggregation"
    )]
    pub(crate) fn push_u64(&mut self, v: u64) {
        match self {
            Self::Count(n) => *n += 1,
            Self::CountDistinctU64(set) => {
                set.insert(v);
            }
            Self::SumInt {
                has_any,
                int_acc,
                float_acc,
            } => {
                *has_any = true;
                if let Some(f) = float_acc {
                    *f += v as f64;
                } else if let Ok(vi) = i64::try_from(v)
                    && let Some(s) = int_acc.checked_add(vi)
                {
                    *int_acc = s;
                } else {
                    *float_acc = Some((*int_acc as f64) + (v as f64));
                }
            }
            Self::SumFloat { has_any, acc } => {
                *has_any = true;
                *acc += v as f64;
            }
            Self::MinU64(cur) => {
                *cur = Some(cur.map_or(v, |c| c.min(v)));
            }
            Self::MaxU64(cur) => {
                *cur = Some(cur.map_or(v, |c| c.max(v)));
            }
            Self::Avg { sum, count } => {
                *sum += v as f64;
                *count += 1;
            }
            _ => {}
        }
    }

    #[inline]
    pub(crate) fn push_f64(&mut self, v: f64) {
        match self {
            Self::Count(n) => *n += 1,
            Self::CountDistinctF64(set) => {
                set.insert(canonicalize_f64(v).to_bits());
            }
            Self::SumFloat { has_any, acc } => {
                *has_any = true;
                *acc += v;
            }
            Self::MinF64(cur) if !v.is_nan() => {
                *cur = Some(cur.map_or(v, |c| if v < c { v } else { c }));
            }
            Self::MaxF64(cur) if !v.is_nan() => {
                *cur = Some(cur.map_or(v, |c| if v > c { v } else { c }));
            }
            Self::Avg { sum, count } if v.is_finite() => {
                *sum += v;
                *count += 1;
            }
            _ => {}
        }
    }

    #[inline]
    pub(crate) fn push_bool(&mut self, v: bool) {
        match self {
            Self::Count(n) => *n += 1,
            Self::CountDistinctBool(mask) => {
                *mask |= 1u8 << u8::from(v);
            }
            Self::MinBool(cur) => {
                *cur = Some(cur.map_or(v, |c| c.min(v)));
            }
            Self::MaxBool(cur) => {
                *cur = Some(cur.map_or(v, |c| c.max(v)));
            }
            _ => {}
        }
    }

    #[allow(
        clippy::cast_precision_loss,
        reason = "floating-point temporal pre-aggregation"
    )]
    pub(crate) fn finalize(&self) -> Option<Value> {
        match self {
            Self::Count(n) => Some(Value::Int64(*n)),
            Self::CountDistinctI64(set) => {
                Some(Value::Int64(i64::try_from(set.len()).unwrap_or(i64::MAX)))
            }
            Self::CountDistinctU64(set) | Self::CountDistinctF64(set) => {
                Some(Value::Int64(i64::try_from(set.len()).unwrap_or(i64::MAX)))
            }
            Self::CountDistinctBool(mask) => Some(Value::Int64(i64::from(mask.count_ones()))),
            Self::SumInt {
                has_any,
                int_acc,
                float_acc,
            } => {
                if !*has_any {
                    None
                } else if let Some(f) = float_acc {
                    Some(Value::Float64(canonicalize_f64(*f)))
                } else {
                    Some(Value::Int64(*int_acc))
                }
            }
            Self::SumFloat { has_any, acc } => {
                (*has_any).then(|| Value::Float64(canonicalize_f64(*acc)))
            }
            Self::MinI64(opt) | Self::MaxI64(opt) => opt.map(Value::Int64),
            Self::MinU64(opt) | Self::MaxU64(opt) => opt.map(Value::Ref),
            Self::MinF64(opt) | Self::MaxF64(opt) => {
                opt.map(|f| Value::Float64(canonicalize_f64(f)))
            }
            Self::MinTs(opt) | Self::MaxTs(opt) => opt.map(Value::Timestamp),
            Self::MinBool(opt) | Self::MaxBool(opt) => opt.map(Value::Boolean),
            Self::Avg { sum, count } => {
                (*count > 0).then(|| Value::Float64(canonicalize_f64(*sum / (*count as f64))))
            }
        }
    }
}

enum PreAggDedup {
    None,
    EntityU64(AHashSet<u64>),
    ValI64(AHashSet<i64>),
    ValU64(AHashSet<u64>),
    ValF64(AHashSet<u64>),
    ValBool(u8),
}

/// Single-pattern ungrouped unboxed aggregator enforcing Datomic's set-before-aggregation invariant across cardinality, uniqueness, and `:with`.
pub(crate) struct UnboxedUngroupedAgg {
    specs: Vec<(AggTarget, FastAggKind)>,
    slots: Vec<UnboxedAggSlot>,
    dedup: PreAggDedup,
    needs_val: bool,
    row_count: usize,
}

impl UnboxedUngroupedAgg {
    #[allow(
        clippy::fn_params_excessive_bools,
        reason = "internal cardinality, uniqueness, and :with key flags for unboxed pre-aggregation"
    )]
    pub(crate) fn new(
        specs: Vec<(AggTarget, FastAggKind)>,
        vt: &ValueType,
        is_single_cardinality: bool,
        is_unique: bool,
        with_has_e: bool,
        with_has_v: bool,
    ) -> Result<Self> {
        let mut slots = Vec::with_capacity(specs.len());
        for &(target, kind) in &specs {
            slots.push(UnboxedAggSlot::new(kind, target, vt)?);
        }

        let entity_in_key = with_has_e || specs.iter().any(|&(t, _)| t == AggTarget::Entity);
        let value_in_key = with_has_v || specs.iter().any(|&(t, _)| t == AggTarget::Value);
        let all_dup_insensitive = specs.iter().all(|&(_, k)| k.is_dup_insensitive());

        // Phase 6B §4.1: Datomic Set-Before-Aggregation Invariant
        let entity_preserved = is_single_cardinality && entity_in_key;
        let dedup = if all_dup_insensitive || entity_preserved || (entity_in_key && value_in_key) {
            PreAggDedup::None
        } else if entity_in_key {
            // Cardinality::Many with only `?e` in pre-agg key (e.g. `[:find (count ?e) :where [?e :many/tag ?v]]`)
            PreAggDedup::EntityU64(AHashSet::new())
        } else if is_unique {
            PreAggDedup::None
        } else {
            match vt {
                ValueType::Int64 | ValueType::Timestamp => PreAggDedup::ValI64(AHashSet::new()),
                ValueType::Ref => PreAggDedup::ValU64(AHashSet::new()),
                ValueType::Float64 => PreAggDedup::ValF64(AHashSet::new()),
                ValueType::Boolean => PreAggDedup::ValBool(0),
                _ => {
                    return Err(MesoError::PlanError(format!(
                        "Unsupported unboxed dedup type {vt:?}"
                    )));
                }
            }
        };

        let dedup_needs_val = matches!(
            dedup,
            PreAggDedup::ValI64(_)
                | PreAggDedup::ValU64(_)
                | PreAggDedup::ValF64(_)
                | PreAggDedup::ValBool(_)
        );
        let needs_val = dedup_needs_val
            || specs
                .iter()
                .any(|&(target, kind)| target == AggTarget::Value && kind != FastAggKind::Count);

        Ok(Self {
            specs,
            slots,
            dedup,
            needs_val,
            row_count: 0,
        })
    }

    #[inline]
    pub(crate) fn needs_value(&self) -> bool {
        self.needs_val
    }

    #[inline]
    pub(crate) fn push_entity_only(&mut self, e: EntityId) {
        if let PreAggDedup::EntityU64(ref mut set) = self.dedup
            && !set.insert(e)
        {
            return;
        }
        self.row_count += 1;
        for (slot, &(target, _)) in self.slots.iter_mut().zip(self.specs.iter()) {
            match target {
                AggTarget::Entity => slot.push_u64(e),
                AggTarget::Value => slot.push_count_only(),
            }
        }
    }

    #[inline]
    pub(crate) fn push_i64(&mut self, e: EntityId, v: i64) {
        match &mut self.dedup {
            PreAggDedup::EntityU64(set) => {
                if !set.insert(e) {
                    return;
                }
            }
            PreAggDedup::ValI64(set) => {
                if !set.insert(v) {
                    return;
                }
            }
            _ => {}
        }
        self.row_count += 1;
        for (slot, &(target, _)) in self.slots.iter_mut().zip(self.specs.iter()) {
            match target {
                AggTarget::Entity => slot.push_u64(e),
                AggTarget::Value => slot.push_i64(v),
            }
        }
    }

    #[inline]
    pub(crate) fn push_u64(&mut self, e: EntityId, v: u64) {
        match &mut self.dedup {
            PreAggDedup::EntityU64(set) => {
                if !set.insert(e) {
                    return;
                }
            }
            PreAggDedup::ValU64(set) => {
                if !set.insert(v) {
                    return;
                }
            }
            _ => {}
        }
        self.row_count += 1;
        for (slot, &(target, _)) in self.slots.iter_mut().zip(self.specs.iter()) {
            match target {
                AggTarget::Entity => slot.push_u64(e),
                AggTarget::Value => slot.push_u64(v),
            }
        }
    }

    #[inline]
    pub(crate) fn push_f64(&mut self, e: EntityId, v: f64) {
        match &mut self.dedup {
            PreAggDedup::EntityU64(set) => {
                if !set.insert(e) {
                    return;
                }
            }
            PreAggDedup::ValF64(set) => {
                if !set.insert(canonicalize_f64(v).to_bits()) {
                    return;
                }
            }
            _ => {}
        }
        self.row_count += 1;
        for (slot, &(target, _)) in self.slots.iter_mut().zip(self.specs.iter()) {
            match target {
                AggTarget::Entity => slot.push_u64(e),
                AggTarget::Value => slot.push_f64(v),
            }
        }
    }

    #[inline]
    pub(crate) fn push_bool(&mut self, e: EntityId, v: bool) {
        match &mut self.dedup {
            PreAggDedup::EntityU64(set) => {
                if !set.insert(e) {
                    return;
                }
            }
            PreAggDedup::ValBool(mask) => {
                let bit = 1u8 << u8::from(v);
                if (*mask & bit) != 0 {
                    return;
                }
                *mask |= bit;
            }
            _ => {}
        }
        self.row_count += 1;
        for (slot, &(target, _)) in self.slots.iter_mut().zip(self.specs.iter()) {
            match target {
                AggTarget::Entity => slot.push_u64(e),
                AggTarget::Value => slot.push_bool(v),
            }
        }
    }

    #[inline]
    pub(crate) fn push_value(&mut self, e: EntityId, val: &Value) -> Result<()> {
        if !self.needs_val {
            self.push_entity_only(e);
            return Ok(());
        }
        match val {
            Value::Boolean(b) => self.push_bool(e, *b),
            Value::Int64(i) | Value::Timestamp(i) => self.push_i64(e, *i),
            Value::Ref(u) => self.push_u64(e, *u),
            Value::Float64(f) => self.push_f64(e, *f),
            other => {
                return Err(MesoError::CorruptedData(format!(
                    "Unexpected Value {other:?} for unboxed primitive aggregator"
                )));
            }
        }
        Ok(())
    }

    pub(crate) fn finalize_values(&self) -> Option<Vec<Value>> {
        if self.row_count == 0 {
            let all_counts = self
                .specs
                .iter()
                .all(|&(_, k)| matches!(k, FastAggKind::Count | FastAggKind::CountDistinct));
            if !all_counts {
                return None;
            }
        }
        let mut out = Vec::with_capacity(self.slots.len());
        for slot in &self.slots {
            out.push(slot.finalize()?);
        }
        Some(out)
    }
}

fn collect_volatile_entities_for_attr(
    volatile_meta: &[CachedParquetFile],
    ram_batches: &[(u64, RecordBatch)],
    target_a: AttributeId,
    vt: TimestampMicros,
    deadline: Option<Instant>,
) -> Result<RoaringTreemap> {
    let mut entities = RoaringTreemap::new();

    if !volatile_meta.is_empty() {
        let mut cols = vec![COL_E, COL_A, COL_VALID_FROM];
        cols.sort_unstable();
        cols.dedup();
        let local_e = resolve_local_col(&cols, COL_E)?;
        let local_a = resolve_local_col(&cols, COL_A)?;
        let local_vf = resolve_local_col(&cols, COL_VALID_FROM)?;

        let rg_filter = ScanFilter {
            attr_id: Some(target_a),
            valid_at: Some(vt),
            ..Default::default()
        };

        for cached in volatile_meta {
            let Some(reader) = open_cached_reader(cached, &rg_filter, Some(&cols))? else {
                continue;
            };
            for batch_res in reader {
                let batch = batch_res?;
                let n = batch.num_rows();
                if n == 0 {
                    continue;
                }
                let e_arr: &UInt64Array = downcast_local_col(&batch, local_e, "e")?;
                let a_arr: &UInt32Array = downcast_local_col(&batch, local_a, "a")?;
                let vf_arr: &TimestampMicrosecondArray =
                    downcast_local_col(&batch, local_vf, "valid_from")?;
                let e_s = e_arr.values();
                let a_s = a_arr.values();
                let vf_s = vf_arr.values();

                for i in 0..n {
                    if (i & 0x3FF) == 0 {
                        check_deadline(deadline)?;
                    }
                    if a_s[i] == target_a && vf_s[i] <= vt {
                        entities.insert(e_s[i]);
                    }
                }
            }
        }
    }

    for (_batch_id, batch) in ram_batches {
        let n = batch.num_rows();
        if n == 0 {
            continue;
        }
        let e_arr: &UInt64Array = downcast_local_col(batch, COL_E, "e")?;
        let a_arr: &UInt32Array = downcast_local_col(batch, COL_A, "a")?;
        let vf_arr: &TimestampMicrosecondArray =
            downcast_local_col(batch, COL_VALID_FROM, "valid_from")?;
        let e_s = e_arr.values();
        let a_s = a_arr.values();
        let vf_s = vf_arr.values();

        for i in 0..n {
            if (i & 0x3FF) == 0 {
                check_deadline(deadline)?;
            }
            if a_s[i] == target_a && vf_s[i] <= vt {
                entities.insert(e_s[i]);
            }
        }
    }

    Ok(entities)
}

/// Vectorized 1D Point-in-Time Parquet Aggregation (Phase 6B §4.2).
///
/// MUST ONLY be called when `as_of.is_some() && as_of_tx.is_none() && as_of_tx_time.is_none()
/// && !history && compacted_meta.len() <= 1 && vt < i64::MAX`.
#[allow(
    clippy::too_many_arguments,
    reason = "1D as_of Parquet aggregation requires source metadata, attribute info, valid_time, accumulator, and deadline"
)]
pub(crate) fn aggregate_as_of_1d(
    compacted_meta: &[CachedParquetFile],
    volatile_meta: &[CachedParquetFile],
    ram_batches: &[(u64, RecordBatch)],
    target_a: AttributeId,
    value_type: &ValueType,
    is_many: bool,
    vt: TimestampMicros,
    agg: &mut UnboxedUngroupedAgg,
    deadline: Option<Instant>,
) -> Result<()> {
    debug_assert!(compacted_meta.len() <= 1);
    debug_assert!(vt < i64::MAX);

    // 1. Build RoaringTreemap of entities touched in volatile_meta + ram_batches for target_a at vf <= vt.
    let volatile_entities =
        collect_volatile_entities_for_attr(volatile_meta, ram_batches, target_a, vt, deadline)?;
    let has_volatile = !volatile_entities.is_empty();

    // 2. Stream compacted_meta with ProjectionMask (never using 17-col COL_* constants on projected batches).
    if let Some(cached) = compacted_meta.first() {
        let need_value = agg.needs_value();
        let val_root = need_value.then(|| value_type_to_col(value_type));

        let mut needed_cols = vec![COL_E, COL_A, COL_OP, COL_VALID_FROM, COL_VALID_TO];
        if let Some(vc) = val_root {
            needed_cols.push(vc);
        }
        needed_cols.sort_unstable();
        needed_cols.dedup();

        let local_e = resolve_local_col(&needed_cols, COL_E)?;
        let local_a = resolve_local_col(&needed_cols, COL_A)?;
        let local_op = resolve_local_col(&needed_cols, COL_OP)?;
        let local_vf = resolve_local_col(&needed_cols, COL_VALID_FROM)?;
        let local_vto = resolve_local_col(&needed_cols, COL_VALID_TO)?;
        let local_v = match val_root {
            Some(vc) => Some(resolve_local_col(&needed_cols, vc)?),
            None => None,
        };

        let rg_filter = ScanFilter {
            attr_id: Some(target_a),
            valid_at: Some(vt),
            ..Default::default()
        };

        if let Some(reader) = open_cached_reader(cached, &rg_filter, Some(&needed_cols))? {
            for batch_res in reader {
                let batch = batch_res?;
                let n = batch.num_rows();
                if n == 0 {
                    continue;
                }

                let e_arr: &UInt64Array = downcast_local_col(&batch, local_e, "e")?;
                let a_arr: &UInt32Array = downcast_local_col(&batch, local_a, "a")?;
                let op_arr: &BooleanArray = downcast_local_col(&batch, local_op, "op")?;
                let vf_arr: &TimestampMicrosecondArray =
                    downcast_local_col(&batch, local_vf, "valid_from")?;
                let vto_arr: &TimestampMicrosecondArray =
                    downcast_local_col(&batch, local_vto, "valid_to")?;

                if e_arr.null_count() != 0
                    || a_arr.null_count() != 0
                    || op_arr.null_count() != 0
                    || vf_arr.null_count() != 0
                    || vto_arr.null_count() != 0
                {
                    return Err(MesoError::CorruptedData(
                        "Unexpected null in non-nullable system column".into(),
                    ));
                }

                let e_s = e_arr.values();
                let a_s = a_arr.values();
                let vf_s = vf_arr.values();
                let vto_s = vto_arr.values();

                match local_v {
                    None => {
                        for i in 0..n {
                            if (i & 0x3FF) == 0 {
                                check_deadline(deadline)?;
                            }
                            if a_s[i] == target_a
                                && op_arr.value(i)
                                && vf_s[i] <= vt
                                && vt < vto_s[i]
                                && (!has_volatile || !volatile_entities.contains(e_s[i]))
                            {
                                agg.push_entity_only(e_s[i]);
                            }
                        }
                    }
                    Some(lv) => match value_type {
                        ValueType::Int64 => {
                            let v_arr: &Int64Array = downcast_local_col(&batch, lv, "v_int")?;
                            let v_s = v_arr.values();
                            for i in 0..n {
                                if (i & 0x3FF) == 0 {
                                    check_deadline(deadline)?;
                                }
                                if a_s[i] == target_a
                                    && op_arr.value(i)
                                    && vf_s[i] <= vt
                                    && vt < vto_s[i]
                                    && (!has_volatile || !volatile_entities.contains(e_s[i]))
                                {
                                    if v_arr.is_null(i) {
                                        return Err(MesoError::CorruptedData(format!(
                                            "Null v_int value at row {i}"
                                        )));
                                    }
                                    agg.push_i64(e_s[i], v_s[i]);
                                }
                            }
                        }
                        ValueType::Float64 => {
                            let v_arr: &Float64Array = downcast_local_col(&batch, lv, "v_float")?;
                            let v_s = v_arr.values();
                            for i in 0..n {
                                if (i & 0x3FF) == 0 {
                                    check_deadline(deadline)?;
                                }
                                if a_s[i] == target_a
                                    && op_arr.value(i)
                                    && vf_s[i] <= vt
                                    && vt < vto_s[i]
                                    && (!has_volatile || !volatile_entities.contains(e_s[i]))
                                {
                                    if v_arr.is_null(i) {
                                        return Err(MesoError::CorruptedData(format!(
                                            "Null v_float value at row {i}"
                                        )));
                                    }
                                    agg.push_f64(e_s[i], canonicalize_f64(v_s[i]));
                                }
                            }
                        }
                        ValueType::Ref => {
                            let v_arr: &UInt64Array = downcast_local_col(&batch, lv, "v_ref")?;
                            let v_s = v_arr.values();
                            for i in 0..n {
                                if (i & 0x3FF) == 0 {
                                    check_deadline(deadline)?;
                                }
                                if a_s[i] == target_a
                                    && op_arr.value(i)
                                    && vf_s[i] <= vt
                                    && vt < vto_s[i]
                                    && (!has_volatile || !volatile_entities.contains(e_s[i]))
                                {
                                    if v_arr.is_null(i) {
                                        return Err(MesoError::CorruptedData(format!(
                                            "Null v_ref value at row {i}"
                                        )));
                                    }
                                    agg.push_u64(e_s[i], v_s[i]);
                                }
                            }
                        }
                        ValueType::Timestamp => {
                            let v_arr: &TimestampMicrosecondArray =
                                downcast_local_col(&batch, lv, "v_time")?;
                            let v_s = v_arr.values();
                            for i in 0..n {
                                if (i & 0x3FF) == 0 {
                                    check_deadline(deadline)?;
                                }
                                if a_s[i] == target_a
                                    && op_arr.value(i)
                                    && vf_s[i] <= vt
                                    && vt < vto_s[i]
                                    && (!has_volatile || !volatile_entities.contains(e_s[i]))
                                {
                                    if v_arr.is_null(i) {
                                        return Err(MesoError::CorruptedData(format!(
                                            "Null v_time value at row {i}"
                                        )));
                                    }
                                    agg.push_i64(e_s[i], v_s[i]);
                                }
                            }
                        }
                        ValueType::Boolean => {
                            let v_arr: &BooleanArray = downcast_local_col(&batch, lv, "v_bool")?;
                            for i in 0..n {
                                if (i & 0x3FF) == 0 {
                                    check_deadline(deadline)?;
                                }
                                if a_s[i] == target_a
                                    && op_arr.value(i)
                                    && vf_s[i] <= vt
                                    && vt < vto_s[i]
                                    && (!has_volatile || !volatile_entities.contains(e_s[i]))
                                {
                                    if v_arr.is_null(i) {
                                        return Err(MesoError::CorruptedData(format!(
                                            "Null v_bool value at row {i}"
                                        )));
                                    }
                                    agg.push_bool(e_s[i], v_arr.value(i));
                                }
                            }
                        }
                        other => {
                            return Err(MesoError::PlanError(format!(
                                "Unsupported projected value type {other:?} in aggregate_as_of_1d"
                            )));
                        }
                    },
                }
            }
        }
    }

    // 3. Fold exact resolved active timelines for entities shadowed by volatile_meta / ram_batches.
    if has_volatile {
        let mut many_attrs = AHashSet::new();
        if is_many {
            many_attrs.insert(target_a);
        }

        if volatile_entities.len() <= 64 {
            for eid in &volatile_entities {
                check_deadline(deadline)?;
                let filter = ScanFilter {
                    entity_id: Some(eid),
                    attr_id: Some(target_a),
                    valid_at: Some(vt),
                    ..Default::default()
                };
                let rows = scan_temporal_cached(
                    compacted_meta,
                    volatile_meta,
                    ram_batches,
                    &many_attrs,
                    &filter,
                    Some(value_type),
                )?;
                for row in rows {
                    if row.op {
                        agg.push_value(row.e, &row.v)?;
                    }
                }
            }
        } else {
            let min_e = volatile_entities.min().unwrap();
            let max_e = volatile_entities.max().unwrap();
            let filter = ScanFilter {
                entity_range: Some((min_e, max_e)),
                attr_id: Some(target_a),
                valid_at: Some(vt),
                ..Default::default()
            };
            let rows = scan_temporal_cached(
                compacted_meta,
                volatile_meta,
                ram_batches,
                &many_attrs,
                &filter,
                Some(value_type),
            )?;
            for (idx, row) in rows.into_iter().enumerate() {
                if (idx & 0x3FF) == 0 {
                    check_deadline(deadline)?;
                }
                if row.op && volatile_entities.contains(row.e) {
                    agg.push_value(row.e, &row.v)?;
                }
            }
        }
    }

    Ok(())
}

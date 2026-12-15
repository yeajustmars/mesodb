// mesodb-core/src/temporal.rs

use ahash::{AHashMap, AHashSet};
use arrow::{
    array::{
        Array, BinaryArray, BooleanArray, FixedSizeBinaryArray, Float64Array, Int64Array,
        StringArray, TimestampMicrosecondArray, UInt32Array, UInt64Array,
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
use std::{fs::File, path::PathBuf, sync::Arc};

use crate::{
    error::MesoError,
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
        decode_decimal_bytes,
    },
};

#[cfg(test)]
#[path = "temporal_tests.rs"]
mod tests;

pub(crate) const SCAN_BATCH_SIZE: usize = 65_536;

// =============================================================================
// Cached Parquet Metadata & File-Level ZoneMaps (Phase 6B §1)
// =============================================================================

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
        total_rows = total_rows.saturating_add(rows as u64);

        if e_ok {
            if let Some(col) = rg.columns().get(COL_E)
                && let Some(Statistics::Int64(stats)) = col.statistics()
                && let (Some(&lo_i), Some(&hi_i)) = (stats.min_opt(), stats.max_opt())
            {
                let lo = lo_i as u64;
                let hi = hi_i as u64;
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
                let lo = lo_i as u32;
                let hi = hi_i as u32;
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
                let lo = lo_i as u64;
                let hi = hi_i as u64;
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

    /// Loads Thrift footer metadata and file-wide ZoneMaps once, including any companion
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

    /// Fast pre-open file-level ZoneMap check (nanoseconds, zero syscalls).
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
            "Root column {} missing from ProjectionMask columns {:?}",
            root_col, needed_cols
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

/// Opens a cached Parquet file after file-level ZoneMap pruning, applies RowGroup ZoneMap +
/// SBBF BloomFilter (`COL_E`, `COL_A`) pruning, and attaches an optional `ProjectionMask`
/// without `RowFilter`.
pub(crate) fn open_cached_reader(
    cached: &CachedParquetFile,
    rg_filter: &ScanFilter,
    needed_cols: Option<&[usize]>,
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
        .with_batch_size(SCAN_BATCH_SIZE)
        .build()?;
    Ok(Some(reader))
}

#[derive(Clone, Copy)]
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
                        "Null v_bool value at row {}",
                        idx
                    )));
                }
                Ok(Value::Boolean(arr.value(idx)))
            }
            Self::Int64(arr) => {
                if arr.is_null(idx) {
                    return Err(MesoError::CorruptedData(format!(
                        "Null v_int value at row {}",
                        idx
                    )));
                }
                Ok(Value::Int64(arr.value(idx)))
            }
            Self::Float64(arr) => {
                if arr.is_null(idx) {
                    return Err(MesoError::CorruptedData(format!(
                        "Null v_float value at row {}",
                        idx
                    )));
                }
                Ok(Value::Float64(canonicalize_f64(arr.value(idx))))
            }
            Self::String(arr) => {
                if arr.is_null(idx) {
                    return Err(MesoError::CorruptedData(format!(
                        "Null v_str value at row {}",
                        idx
                    )));
                }
                Ok(Value::String(arr.value(idx).to_string()))
            }
            Self::Ref(arr) => {
                if arr.is_null(idx) {
                    return Err(MesoError::CorruptedData(format!(
                        "Null v_ref value at row {}",
                        idx
                    )));
                }
                Ok(Value::Ref(arr.value(idx)))
            }
            Self::Timestamp(arr) => {
                if arr.is_null(idx) {
                    return Err(MesoError::CorruptedData(format!(
                        "Null v_time value at row {}",
                        idx
                    )));
                }
                Ok(Value::Timestamp(arr.value(idx)))
            }
            Self::Uuid(arr) => {
                if arr.is_null(idx) {
                    return Err(MesoError::CorruptedData(format!(
                        "Null v_uuid value at row {}",
                        idx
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
                        "Null v_kw value at row {}",
                        idx
                    )));
                }
                Ok(Value::Keyword(arr.value(idx).to_string()))
            }
            Self::Decimal(arr) => {
                if arr.is_null(idx) {
                    return Err(MesoError::CorruptedData(format!(
                        "Null v_dec value at row {}",
                        idx
                    )));
                }
                let (mantissa, scale) = decode_decimal_bytes(arr.value(idx))?;
                Ok(Value::Decimal { mantissa, scale })
            }
            Self::Bytes(arr) => {
                if arr.is_null(idx) {
                    return Err(MesoError::CorruptedData(format!(
                        "Null v_bytes value at row {}",
                        idx
                    )));
                }
                Ok(Value::Bytes(arr.value(idx).to_vec()))
            }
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
            let min_e = min_i as u64;
            let max_e = max_i as u64;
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
            && !sbbf.check(&(target_e as i64))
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
                let min_a = min_i as u32;
                let max_a = max_i as u32;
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
                && !sbbf.check(&(target_a as i32))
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
            let min_t = min_i as u64;
            let max_t_rg = max_i as u64;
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
                            let t_retract = closed_by_next.map(|n| n.t).unwrap_or(row.t);
                            let tx_time_retract =
                                closed_by_next.map(|n| n.tx_time).unwrap_or(row.tx_time);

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
                        let t_retract = closed_by_next.map(|n| n.t).unwrap_or(row.t);
                        let tx_time_retract =
                            closed_by_next.map(|n| n.tx_time).unwrap_or(row.tx_time);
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

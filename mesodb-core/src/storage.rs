// mesodb-core/src/storage.rs

//! Cold-tier Apache Parquet persistence, k-way streaming bitemporal compaction, and GDPR physical eviction.
//!
//! # Storage & Compaction Invariants
//! - Parquet files use Snappy compression, chunk-level `ZoneMaps` (`EnabledStatistics::Chunk`),
//!   Bloom filters on columns `e` and `a`, and row groups capped at `MAX_ROW_GROUP_SIZE` (`65,536` rows).
//! - `BackgroundCompactor::compact_retaining_sources_sync` performs an O(N log K) streaming k-way
//!   merge ordered by `(e, a, valid_from, t, op, v)`, resolves bitemporal `valid_to` intervals across
//!   adjacent events, and strips retractions (`op == false`) into a `retract-<id>.parquet` sidecar
//!   tagged via `mesodb.retract_format = sidecar` file metadata.
//! - **Crash-Safe Sidecar Ordering:** Whenever a `retract-*.parquet` sidecar is produced, it is
//!   always fsynced and atomically renamed *before* the primary `compacted-*.parquet` or replacement file.
//! - `evict_entity_from_parquet` prunes unaffected files in O(row_groups) using `ZoneMaps` on `e`
//!   and `v_ref`, and publishes `_g<N>` generation files so in-flight snapshot readers remain safe.

use std::{
    cmp::Ordering,
    collections::{BinaryHeap, VecDeque},
    fs::{self, File},
    path::{Path, PathBuf},
};

use ahash::AHashSet;
use arrow::{array::*, record_batch::RecordBatch};
use parquet::{
    arrow::{
        arrow_reader::{ParquetRecordBatchReader, ParquetRecordBatchReaderBuilder},
        arrow_writer::ArrowWriter,
    },
    basic::Compression,
    file::{
        metadata::{KeyValue, ParquetMetaData, RowGroupMetaData},
        properties::{EnabledStatistics, WriterProperties},
        statistics::Statistics,
    },
};

use crate::{
    datom::Datom,
    error::MesoError,
    memtable::{
        COL_A, COL_E, COL_OP, COL_T, COL_TX_TIME, COL_V_BOOL, COL_V_BYTES, COL_V_DEC, COL_V_FLOAT,
        COL_V_INT, COL_V_KW, COL_V_REF, COL_V_STR, COL_V_TIME, COL_V_UUID, COL_VALID_FROM,
        COL_VALID_TO, MemTable,
    },
    types::{
        AttributeId, EntityId, Result, TimestampMicros, TxId, Value, canonicalize_f64,
        decode_decimal_bytes,
    },
};

#[cfg(test)]
#[path = "tests/storage_tests.rs"]
mod tests;

/// Maximum number of datom rows per Parquet row group (`65,536`).
pub const MAX_ROW_GROUP_SIZE: usize = 65_536;

const STREAM_BATCH_SIZE: usize = 8_192;

/// Decoded, owned row representation of a bitemporal [`Datom`] used during Parquet merge and eviction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DatomRow {
    pub e: EntityId,
    pub a: AttributeId,
    pub v: Value,
    pub t: TxId,
    pub tx_time: TimestampMicros,
    pub op: bool,
    pub valid_from: TimestampMicros,
    pub valid_to: TimestampMicros,
}

impl DatomRow {
    #[inline]
    pub fn from_datom(d: Datom) -> Self {
        Self {
            e: d.e,
            a: d.a,
            v: d.v,
            t: d.t,
            tx_time: d.tx_time,
            op: d.op,
            valid_from: d.valid_from,
            valid_to: d.valid_to,
        }
    }

    #[inline]
    pub fn into_datom(self) -> Datom {
        Datom {
            e: self.e,
            a: self.a,
            v: self.v,
            t: self.t,
            tx_time: self.tx_time,
            op: self.op,
            valid_from: self.valid_from,
            valid_to: self.valid_to,
        }
    }
}

/// Zero-copy typed column accessor over an Arrow `RecordBatch` matching the `MemTable` 17-column schema.
pub(crate) struct BatchDecoder<'a> {
    len: usize,
    e: &'a UInt64Array,
    a: &'a UInt32Array,
    v_bool: &'a BooleanArray,
    v_int: &'a Int64Array,
    v_float: &'a Float64Array,
    v_str: &'a StringArray,
    v_ref: &'a UInt64Array,
    v_time: &'a TimestampMicrosecondArray,
    v_uuid: &'a FixedSizeBinaryArray,
    v_kw: &'a StringArray,
    v_dec: &'a FixedSizeBinaryArray,
    v_bytes: &'a BinaryArray,
    t: &'a UInt64Array,
    tx_time: &'a TimestampMicrosecondArray,
    op: &'a BooleanArray,
    valid_from: &'a TimestampMicrosecondArray,
    valid_to: &'a TimestampMicrosecondArray,
}

fn downcast_col<'a, T: 'static>(batch: &'a RecordBatch, idx: usize, name: &str) -> Result<&'a T> {
    let col = batch.columns().get(idx).ok_or_else(|| {
        MesoError::CorruptedData(format!(
            "RecordBatch missing column {} ('{}'): batch has {} columns",
            idx,
            name,
            batch.num_columns()
        ))
    })?;
    col.as_any().downcast_ref::<T>().ok_or_else(|| {
        MesoError::CorruptedData(format!(
            "Column {} ('{}') type mismatch: actual Arrow type {:?}",
            idx,
            name,
            col.data_type()
        ))
    })
}

impl<'a> BatchDecoder<'a> {
    pub(crate) fn new(batch: &'a RecordBatch) -> Result<Self> {
        Ok(Self {
            len: batch.num_rows(),
            e: downcast_col(batch, COL_E, "e")?,
            a: downcast_col(batch, COL_A, "a")?,
            v_bool: downcast_col(batch, COL_V_BOOL, "v_bool")?,
            v_int: downcast_col(batch, COL_V_INT, "v_int")?,
            v_float: downcast_col(batch, COL_V_FLOAT, "v_float")?,
            v_str: downcast_col(batch, COL_V_STR, "v_str")?,
            v_ref: downcast_col(batch, COL_V_REF, "v_ref")?,
            v_time: downcast_col(batch, COL_V_TIME, "v_time")?,
            v_uuid: downcast_col(batch, COL_V_UUID, "v_uuid")?,
            v_kw: downcast_col(batch, COL_V_KW, "v_kw")?,
            v_dec: downcast_col(batch, COL_V_DEC, "v_dec")?,
            v_bytes: downcast_col(batch, COL_V_BYTES, "v_bytes")?,
            t: downcast_col(batch, COL_T, "t")?,
            tx_time: downcast_col(batch, COL_TX_TIME, "tx_time")?,
            op: downcast_col(batch, COL_OP, "op")?,
            valid_from: downcast_col(batch, COL_VALID_FROM, "valid_from")?,
            valid_to: downcast_col(batch, COL_VALID_TO, "valid_to")?,
        })
    }

    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.len
    }

    #[inline]
    pub(crate) fn e(&self, idx: usize) -> EntityId {
        self.e.value(idx)
    }

    #[inline]
    pub(crate) fn a(&self, idx: usize) -> AttributeId {
        self.a.value(idx)
    }

    #[inline]
    pub(crate) fn t(&self, idx: usize) -> TxId {
        self.t.value(idx)
    }

    #[inline]
    pub(crate) fn tx_time(&self, idx: usize) -> TimestampMicros {
        self.tx_time.value(idx)
    }

    #[inline]
    pub(crate) fn valid_from(&self, idx: usize) -> TimestampMicros {
        self.valid_from.value(idx)
    }

    pub(crate) fn decode_value(&self, idx: usize) -> Result<Value> {
        if !self.v_bool.is_null(idx) {
            Ok(Value::Boolean(self.v_bool.value(idx)))
        } else if !self.v_int.is_null(idx) {
            Ok(Value::Int64(self.v_int.value(idx)))
        } else if !self.v_float.is_null(idx) {
            Ok(Value::Float64(canonicalize_f64(self.v_float.value(idx))))
        } else if !self.v_str.is_null(idx) {
            Ok(Value::String(self.v_str.value(idx).to_string()))
        } else if !self.v_ref.is_null(idx) {
            Ok(Value::Ref(self.v_ref.value(idx)))
        } else if !self.v_time.is_null(idx) {
            Ok(Value::Timestamp(self.v_time.value(idx)))
        } else if !self.v_uuid.is_null(idx) {
            let raw = self.v_uuid.value(idx);
            if raw.len() != 16 {
                return Err(MesoError::CorruptedData(format!(
                    "Invalid UUID byte length at row {}: expected 16, got {}",
                    idx,
                    raw.len()
                )));
            }
            let mut uuid = [0u8; 16];
            uuid.copy_from_slice(raw);
            Ok(Value::Uuid(uuid))
        } else if !self.v_kw.is_null(idx) {
            Ok(Value::Keyword(self.v_kw.value(idx).to_string()))
        } else if !self.v_dec.is_null(idx) {
            let (mantissa, scale) = decode_decimal_bytes(self.v_dec.value(idx))?;
            Ok(Value::Decimal { mantissa, scale })
        } else if !self.v_bytes.is_null(idx) {
            Ok(Value::Bytes(self.v_bytes.value(idx).to_vec()))
        } else {
            Err(MesoError::CorruptedData(format!(
                "All value columns are null at row {idx}"
            )))
        }
    }

    pub(crate) fn row(&self, idx: usize) -> Result<DatomRow> {
        if idx >= self.len {
            return Err(MesoError::CorruptedData(format!(
                "Row index {} out of bounds for batch length {}",
                idx, self.len
            )));
        }
        if self.e.is_null(idx)
            || self.a.is_null(idx)
            || self.t.is_null(idx)
            || self.tx_time.is_null(idx)
            || self.op.is_null(idx)
            || self.valid_from.is_null(idx)
            || self.valid_to.is_null(idx)
        {
            return Err(MesoError::CorruptedData(format!(
                "Unexpected null in non-nullable system column at row {idx}"
            )));
        }

        Ok(DatomRow {
            e: self.e.value(idx),
            a: self.a.value(idx),
            v: self.decode_value(idx)?,
            t: self.t.value(idx),
            tx_time: self.tx_time.value(idx),
            op: self.op.value(idx),
            valid_from: self.valid_from.value(idx),
            valid_to: self.valid_to.value(idx),
        })
    }
}

pub(crate) fn decode_batch_rows(batch: &RecordBatch) -> Result<Vec<DatomRow>> {
    let decoder = BatchDecoder::new(batch)?;
    let mut rows = Vec::with_capacity(decoder.len());
    for idx in 0..decoder.len() {
        rows.push(decoder.row(idx)?);
    }
    Ok(rows)
}

#[inline]
fn flush_cmp(lhs: &DatomRow, rhs: &DatomRow) -> Ordering {
    (lhs.e, lhs.a, lhs.valid_from, lhs.t, lhs.op, &lhs.v).cmp(&(
        rhs.e,
        rhs.a,
        rhs.valid_from,
        rhs.t,
        rhs.op,
        &rhs.v,
    ))
}

fn parquet_writer_properties() -> WriterProperties {
    WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        // Enable chunk-level statistics (Zone Maps: Min/Max) for partition pruning
        .set_statistics_enabled(EnabledStatistics::Chunk)
        // Enable Bloom Filters globally, and explicitly force them for 'e' and 'a'
        .set_bloom_filter_enabled(true)
        .set_column_bloom_filter_enabled("e".into(), true)
        .set_column_bloom_filter_enabled("a".into(), true)
        .set_max_row_group_row_count(Some(MAX_ROW_GROUP_SIZE))
        .build()
}

const RETRACT_FORMAT_KEY: &str = "mesodb.retract_format";
const RETRACT_FORMAT_SIDECAR: &str = "sidecar";

pub(crate) fn retraction_sidecar_path(compacted_path: &Path) -> Option<PathBuf> {
    let name = compacted_path.file_name()?.to_str()?;
    let stem = name.strip_prefix("compacted-")?.strip_suffix(".parquet")?;
    Some(compacted_path.with_file_name(format!("retract-{stem}.parquet")))
}

pub(crate) fn has_retraction_sidecar_format(metadata: &ParquetMetaData) -> bool {
    metadata
        .file_metadata()
        .key_value_metadata()
        .is_some_and(|kvs| {
            kvs.iter().any(|kv| {
                kv.key == RETRACT_FORMAT_KEY && kv.value.as_deref() == Some(RETRACT_FORMAT_SIDECAR)
            })
        })
}

pub(crate) fn read_parquet_with_sidecar(
    path: &Path,
) -> Result<(Vec<DatomRow>, Option<Vec<DatomRow>>)> {
    let file = File::open(path)?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
    let has_sidecar = has_retraction_sidecar_format(builder.metadata());
    let reader = builder.build()?;
    let mut rows = Vec::new();
    for batch_res in reader {
        let batch = batch_res?;
        if batch.num_rows() > 0 {
            rows.extend(decode_batch_rows(&batch)?);
        }
    }

    if !has_sidecar {
        return Ok((rows, None));
    }

    let mut retractions = Vec::new();
    if let Some(sidecar_path) = retraction_sidecar_path(path)
        && sidecar_path.exists()
    {
        let sidecar_file = File::open(&sidecar_path)?;
        let sidecar_reader = ParquetRecordBatchReaderBuilder::try_new(sidecar_file)?.build()?;
        for batch_res in sidecar_reader {
            let batch = batch_res?;
            if batch.num_rows() > 0 {
                retractions.extend(decode_batch_rows(&batch)?);
            }
        }
    }

    Ok((rows, Some(retractions)))
}

/// Parses a Parquet filename stem of the form `"000000000005"` or `"000000000005_g2"`
/// into `(tx_id, generation)`.
pub(crate) fn parse_parquet_stem_tx_and_gen(stem: &str) -> Option<(u64, u64)> {
    if let Some((tx_str, gen_str)) = stem.split_once("_g") {
        let tx_id = tx_str.parse::<u64>().ok()?;
        let generation = gen_str.parse::<u64>().ok()?;
        Some((tx_id, generation))
    } else {
        let tx_id = stem.parse::<u64>().ok()?;
        Some((tx_id, 0))
    }
}

fn next_parquet_generation_path(path: &Path) -> Result<PathBuf> {
    let name = path
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| MesoError::Serialization("Invalid Parquet file path".into()))?;
    let base = name
        .strip_suffix(".parquet")
        .ok_or_else(|| MesoError::Serialization(format!("Expected .parquet file: {name}")))?;

    let next_name = if let Some((prefix, gen_str)) = base.rsplit_once("_g")
        && let Ok(generation) = gen_str.parse::<u64>()
    {
        let next_gen = generation.checked_add(1).ok_or_else(|| {
            MesoError::Serialization("Parquet generation counter overflow".into())
        })?;
        format!("{prefix}_g{next_gen}.parquet")
    } else {
        format!("{base}_g1.parquet")
    };

    Ok(path.with_file_name(next_name))
}

/// Outcome of [`evict_entity_from_parquet`] for a single Parquet file (and its optional retraction sidecar).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParquetEvictOutcome {
    /// No rows in the file (or sidecar) matched `entity_id`; no new file was written.
    Unchanged,
    /// Matching rows were scrubbed and remaining rows were atomically published at `new_path`.
    Replaced {
        /// Path of the newly published `_g<N>` generation Parquet file.
        new_path: PathBuf,
        /// Total live rows remaining across the new primary file and its sidecar (if any).
        remaining_rows: usize,
    },
    /// Every row in the file (and sidecar) belonged to `entity_id`; caller should drop the file from the manifest.
    Emptied,
}

fn u64_stats_may_contain(
    stats: &parquet::file::statistics::ValueStatistics<i64>,
    target: u64,
) -> bool {
    match (stats.min_opt(), stats.max_opt()) {
        (Some(&min_i), Some(&max_i)) => {
            let min_u = min_i.cast_unsigned();
            let max_u = max_i.cast_unsigned();
            if min_u <= max_u {
                target >= min_u && target <= max_u
            } else {
                true
            }
        }
        _ => true,
    }
}

fn row_group_may_contain_entity(rg: &RowGroupMetaData, entity_id: EntityId) -> bool {
    let num_rows = u64::try_from(rg.num_rows()).unwrap_or(u64::MAX);
    if num_rows == 0 {
        return false;
    }

    let e_may_match = match rg.column(COL_E).statistics() {
        Some(Statistics::Int64(stats)) => u64_stats_may_contain(stats, entity_id),
        _ => true,
    };
    if e_may_match {
        return true;
    }

    match rg.column(COL_V_REF).statistics() {
        Some(stat) => {
            if stat.null_count_opt() == Some(num_rows) {
                return false;
            }
            match stat {
                Statistics::Int64(stats) => u64_stats_may_contain(stats, entity_id),
                _ => true,
            }
        }
        None => true,
    }
}

fn inspect_parquet_file(path: &Path, entity_id: EntityId) -> Result<(bool, bool)> {
    let file = File::open(path)?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
    let metadata = builder.metadata();
    let has_sidecar = has_retraction_sidecar_format(metadata);
    let may_contain = metadata
        .row_groups()
        .iter()
        .any(|rg| row_group_may_contain_entity(rg, entity_id));
    Ok((has_sidecar, may_contain))
}

fn read_and_filter_parquet(path: &Path, entity_id: EntityId) -> Result<(Vec<DatomRow>, bool)> {
    let file = File::open(path)?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(file)?.build()?;
    let mut kept_rows = Vec::new();
    let mut dropped_any = false;

    for batch_res in reader {
        let batch = batch_res?;
        if batch.num_rows() == 0 {
            continue;
        }
        for row in decode_batch_rows(&batch)? {
            if row.e == entity_id || row.v == Value::Ref(entity_id) {
                dropped_any = true;
            } else {
                kept_rows.push(row);
            }
        }
    }

    Ok((kept_rows, dropped_any))
}

fn write_parquet_rows(path: &Path, rows: Vec<DatomRow>, mark_sidecar_format: bool) -> Result<()> {
    let tmp_path = path.with_extension("parquet.tmp");
    let mut sink = ChunkedParquetSink::create(&tmp_path)?;
    for row in rows {
        sink.push(row)?;
    }
    sink.finish(&tmp_path, path, mark_sidecar_format)
}

/// Snapshot-isolated physical GDPR scrub for a Parquet file (and its `retract-*.parquet` sidecar, if present).
///
/// Uses row-group `ZoneMaps` on `e` and `v_ref` to skip unaffected files without decoding payloads.
/// Returns [`ParquetEvictOutcome::Unchanged`], [`ParquetEvictOutcome::Emptied`], or
/// [`ParquetEvictOutcome::Replaced`] after atomically publishing a new `_g<N>` generation file.
///
/// # Errors
/// Returns [`MesoError::Io`], [`MesoError::Parquet`], [`MesoError::Arrow`], [`MesoError::CorruptedData`],
/// or [`MesoError::Serialization`] if reading, decoding, or writing replacement Parquet files fails.
/// *(replaces existing doc comment)*
pub fn evict_entity_from_parquet(path: &Path, entity_id: EntityId) -> Result<ParquetEvictOutcome> {
    let (has_sidecar, main_may_contain) = inspect_parquet_file(path, entity_id)?;
    let sidecar_path = if has_sidecar {
        retraction_sidecar_path(path).filter(|p| p.exists())
    } else {
        None
    };

    let sidecar_may_contain = match &sidecar_path {
        Some(sp) => inspect_parquet_file(sp, entity_id)?.1,
        None => false,
    };

    if !main_may_contain && !sidecar_may_contain {
        return Ok(ParquetEvictOutcome::Unchanged);
    }

    let (main_kept_opt, main_dropped) = if main_may_contain {
        let (rows, dropped) = read_and_filter_parquet(path, entity_id)?;
        (Some(rows), dropped)
    } else {
        (None, false)
    };

    let (sidecar_kept_opt, sidecar_dropped) = match &sidecar_path {
        Some(sp) if sidecar_may_contain => {
            let (rows, dropped) = read_and_filter_parquet(sp, entity_id)?;
            (Some(rows), dropped)
        }
        _ => (None, false),
    };

    if !main_dropped && !sidecar_dropped {
        return Ok(ParquetEvictOutcome::Unchanged);
    }

    let main_kept = match main_kept_opt {
        Some(rows) => rows,
        None => read_and_filter_parquet(path, entity_id)?.0,
    };
    let sidecar_kept = match (&sidecar_path, sidecar_kept_opt) {
        (_, Some(rows)) => rows,
        (Some(sp), None) => read_and_filter_parquet(sp, entity_id)?.0,
        (None, None) => Vec::new(),
    };

    let remaining_rows = main_kept.len().saturating_add(sidecar_kept.len());
    if remaining_rows == 0 {
        return Ok(ParquetEvictOutcome::Emptied);
    }

    let new_path = next_parquet_generation_path(path)?;

    // Crash-safe ordering: finalize new sidecar BEFORE publishing the new main file.
    if has_sidecar && !sidecar_kept.is_empty() {
        let new_sidecar_path = retraction_sidecar_path(&new_path).ok_or_else(|| {
            MesoError::Serialization("Failed to derive sidecar path for new generation".into())
        })?;
        write_parquet_rows(&new_sidecar_path, sidecar_kept, false)?;
    }

    write_parquet_rows(&new_path, main_kept, has_sidecar)?;

    Ok(ParquetEvictOutcome::Replaced {
        new_path,
        remaining_rows,
    })
}

/// Orders timeline events by `(valid_from, t, phase, &v)` where:
/// - `phase 0`: retraction of a prior value (`op == false`, no same-`(valid_from, t)` assert of `v`)
/// - `phase 1`: assertion (`op == true`)
/// - `phase 2`: same-transaction retraction of a value also asserted at the same `(valid_from, t)`
pub(crate) fn sort_timeline_events(rows: &mut [DatomRow]) {
    if rows.len() <= 1 {
        return;
    }

    let has_retract = rows.iter().any(|r| !r.op);
    if !has_retract {
        rows.sort_unstable_by(|lhs, rhs| {
            (lhs.valid_from, lhs.t, &lhs.v).cmp(&(rhs.valid_from, rhs.t, &rhs.v))
        });
        return;
    }

    let asserted_keys: AHashSet<(TimestampMicros, TxId)> = rows
        .iter()
        .filter(|r| r.op)
        .map(|r| (r.valid_from, r.t))
        .collect();
    let mut same_tx_cancels: AHashSet<(TimestampMicros, TxId, Value)> = AHashSet::new();
    for r in rows.iter() {
        if !r.op
            && asserted_keys.contains(&(r.valid_from, r.t))
            && rows
                .iter()
                .any(|a| a.op && a.valid_from == r.valid_from && a.t == r.t && a.v == r.v)
        {
            same_tx_cancels.insert((r.valid_from, r.t, r.v.clone()));
        }
    }

    if same_tx_cancels.is_empty() {
        rows.sort_unstable_by(|lhs, rhs| {
            (lhs.valid_from, lhs.t, lhs.op, &lhs.v).cmp(&(rhs.valid_from, rhs.t, rhs.op, &rhs.v))
        });
        return;
    }

    rows.sort_unstable_by(|lhs, rhs| {
        let l_phase: u8 = if lhs.op {
            1
        } else if same_tx_cancels.contains(&(lhs.valid_from, lhs.t, lhs.v.clone())) {
            2
        } else {
            0
        };
        let r_phase: u8 = if rhs.op {
            1
        } else if same_tx_cancels.contains(&(rhs.valid_from, rhs.t, rhs.v.clone())) {
            2
        } else {
            0
        };
        (lhs.valid_from, lhs.t, l_phase, &lhs.v).cmp(&(rhs.valid_from, rhs.t, r_phase, &rhs.v))
    });
}

/// Streaming Parquet reader that yields [`DatomRow`]s in `(e, a)`-sorted batches and resets `valid_to = i64::MAX`
/// on sidecar-format inputs so compaction recomputes exact intervals from scratch.
struct ParquetRowStream {
    reader: ParquetRecordBatchReader,
    buffer: VecDeque<DatomRow>,
    reset_valid_to: bool,
}

impl ParquetRowStream {
    fn open(path: &Path) -> Result<(Self, bool)> {
        let file = File::open(path)?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
        let has_sidecar = has_retraction_sidecar_format(builder.metadata());
        let reader = builder.with_batch_size(STREAM_BATCH_SIZE).build()?;
        Ok((
            Self {
                reader,
                buffer: VecDeque::new(),
                reset_valid_to: has_sidecar,
            },
            has_sidecar,
        ))
    }

    fn next_row(&mut self) -> Result<Option<DatomRow>> {
        while self.buffer.is_empty() {
            match self.reader.next() {
                Some(batch_res) => {
                    let batch = batch_res?;
                    if batch.num_rows() == 0 {
                        continue;
                    }
                    let mut rows = decode_batch_rows(&batch)?;
                    if self.reset_valid_to {
                        for row in &mut rows {
                            if row.op {
                                row.valid_to = i64::MAX;
                            }
                        }
                    }
                    let ea_sorted = rows
                        .windows(2)
                        .all(|w| (w[0].e, w[0].a) <= (w[1].e, w[1].a));
                    if !ea_sorted {
                        rows.sort_unstable_by(flush_cmp);
                    }
                    self.buffer.extend(rows);
                }
                None => return Ok(None),
            }
        }
        Ok(self.buffer.pop_front())
    }
}

/// Min-heap wrapper over [`DatomRow`] (reversed `Ord` for `BinaryHeap`) used by k-way compaction merge.
#[derive(Debug)]
struct HeapEntry {
    stream_idx: usize,
    row: DatomRow,
}

impl PartialEq for HeapEntry {
    fn eq(&self, other: &Self) -> bool {
        flush_cmp(&self.row, &other.row) == Ordering::Equal && self.stream_idx == other.stream_idx
    }
}

impl Eq for HeapEntry {}

impl Ord for HeapEntry {
    fn cmp(&self, other: &Self) -> Ordering {
        // Reversed ordering so std::collections::BinaryHeap acts as a min-heap
        flush_cmp(&other.row, &self.row).then_with(|| other.stream_idx.cmp(&self.stream_idx))
    }
}

impl PartialOrd for HeapEntry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// Deduplicates identical `(e, a, v, t, op, valid_from)` rows in a sorted group, keeping the minimum `valid_to`.
fn dedup_sorted_group(rows: &mut Vec<DatomRow>) {
    rows.dedup_by(|dup, kept| {
        if kept.e == dup.e
            && kept.a == dup.a
            && kept.v == dup.v
            && kept.t == dup.t
            && kept.op == dup.op
            && kept.valid_from == dup.valid_from
        {
            kept.valid_to = kept.valid_to.min(dup.valid_to);
            true
        } else {
            false
        }
    });
}

/// Resolves each assertion's `valid_to` to `min(ev.valid_to, next.valid_from).max(ev.valid_from)`
/// and diverts retractions (`op == false`) into `stripped_retractions`.
fn resolve_timeline<F>(
    events: &[DatomRow],
    stripped_retractions: &mut Vec<DatomRow>,
    emit: &mut F,
) -> Result<()>
where
    F: FnMut(DatomRow) -> Result<()>,
{
    for (i, ev) in events.iter().enumerate() {
        if !ev.op {
            stripped_retractions.push(ev.clone());
            continue;
        }
        let next_from = events.get(i + 1).map(|next| next.valid_from);
        let resolved_valid_to = match next_from {
            Some(nf) => ev.valid_to.min(nf),
            None => ev.valid_to,
        }
        .max(ev.valid_from);

        let mut out = ev.clone();
        out.valid_to = resolved_valid_to;
        emit(out)?;
    }
    Ok(())
}

/// Bounded-memory Parquet writer that flushes [`MAX_ROW_GROUP_SIZE`] chunks to `.tmp`, syncs, and atomically renames.
struct ChunkedParquetSink {
    writer: ArrowWriter<File>,
    sync_handle: File,
    memtable: MemTable,
    chunk_cap: usize,
}

impl ChunkedParquetSink {
    fn create(tmp_path: &Path) -> Result<Self> {
        let chunk_cap = STREAM_BATCH_SIZE;
        let memtable = MemTable::new(chunk_cap);
        let schema = memtable.schema();

        let file = File::create(tmp_path)?;
        let sync_handle = file.try_clone()?;
        let writer = ArrowWriter::try_new(file, schema, Some(parquet_writer_properties()))?;

        Ok(Self {
            writer,
            sync_handle,
            memtable,
            chunk_cap,
        })
    }

    fn push(&mut self, row: DatomRow) -> Result<()> {
        self.memtable.append(row.into_datom());
        if self.memtable.row_count() >= MAX_ROW_GROUP_SIZE {
            self.flush_chunk()?;
        }
        Ok(())
    }

    fn flush_chunk(&mut self) -> Result<()> {
        if self.memtable.row_count() > 0 {
            let batch = self.memtable.finish()?;
            self.writer.write(&batch)?;
            self.memtable = MemTable::new(self.chunk_cap);
        }
        Ok(())
    }

    fn finish(
        mut self,
        tmp_path: &Path,
        final_path: &Path,
        mark_sidecar_format: bool,
    ) -> Result<()> {
        self.flush_chunk()?;
        if mark_sidecar_format {
            self.writer.append_key_value_metadata(KeyValue {
                key: RETRACT_FORMAT_KEY.to_string(),
                value: Some(RETRACT_FORMAT_SIDECAR.to_string()),
            });
        }
        self.writer.close()?;
        self.sync_handle.sync_all()?;
        fs::rename(tmp_path, final_path)?;
        Ok(())
    }
}

/// Cold-tier Parquet flusher and streaming bitemporal compactor rooted at `data_dir/parquet`.
#[derive(Clone)]
pub struct BackgroundCompactor {
    data_dir: PathBuf,
}

impl BackgroundCompactor {
    /// Creates a [`BackgroundCompactor`] targeting `data_dir` and ensures `data_dir/parquet` exists.
    pub fn new(data_dir: PathBuf) -> Self {
        let _ = fs::create_dir_all(&data_dir);
        let _ = fs::create_dir_all(data_dir.join("parquet"));

        Self { data_dir }
    }

    /// Sorts `batch` in `(e, a, valid_from, t, op, v)` order and atomically writes `part-<tx_id>.parquet`.
    ///
    /// # Errors
    /// Returns [`MesoError::Io`], [`MesoError::Parquet`], [`MesoError::Arrow`], or [`MesoError::CorruptedData`]
    /// if decoding the batch or writing/renaming the Parquet file fails.
    #[allow(
        clippy::needless_pass_by_value,
        reason = "owned RecordBatch signature preserved for public BackgroundCompactor::flush_to_parquet API"
    )]
    pub fn flush_to_parquet(&self, batch: RecordBatch, tx_id: u64) -> Result<PathBuf> {
        let pq_dir = self.data_dir.join("parquet");
        fs::create_dir_all(&pq_dir)?;

        let file_path = pq_dir.join(format!("part-{tx_id:012}.parquet"));
        let tmp_path = pq_dir.join(format!("part-{tx_id:012}.parquet.tmp"));

        let mut rows = decode_batch_rows(&batch)?;
        rows.sort_unstable_by(flush_cmp);

        let mut sink = ChunkedParquetSink::create(&tmp_path)?;
        for row in rows {
            sink.push(row)?;
        }
        sink.finish(&tmp_path, &file_path, false)?;

        Ok(file_path)
    }

    /// Synchronously k-way merges `file_paths` (and their retraction sidecars) into `compacted-<output_id>.parquet`.
    ///
    /// Resolves bitemporal `valid_to` boundaries for both `Cardinality::One` and `Cardinality::Many`
    /// (`many_attr_ids`) attributes and writes stripped retractions to `retract-<output_id>.parquet`
    /// before atomically publishing the compacted file. Source files are retained for snapshot isolation.
    ///
    /// # Errors
    /// Returns [`MesoError::Io`], [`MesoError::Parquet`], [`MesoError::Arrow`], or [`MesoError::CorruptedData`]
    /// on stream read, decode, or atomic write failure.
    pub fn compact_retaining_sources_sync(
        &self,
        file_paths: &[PathBuf],
        output_id: u64,
        many_attr_ids: &[AttributeId],
    ) -> Result<PathBuf> {
        let pq_dir = self.data_dir.join("parquet");
        fs::create_dir_all(&pq_dir)?;

        let output_path = pq_dir.join(format!("compacted-{output_id:012}.parquet"));
        let tmp_path = pq_dir.join(format!("compacted-{output_id:012}.parquet.tmp"));
        let retract_output_path = pq_dir.join(format!("retract-{output_id:012}.parquet"));
        let retract_tmp_path = pq_dir.join(format!("retract-{output_id:012}.parquet.tmp"));

        let many_set: AHashSet<AttributeId> = many_attr_ids.iter().copied().collect();

        let mut streams: Vec<ParquetRowStream> = Vec::with_capacity(file_paths.len() * 2);
        let mut heap = BinaryHeap::with_capacity(file_paths.len() * 2);

        for path in file_paths {
            let (mut stream, has_sidecar) = ParquetRowStream::open(path)?;
            let stream_idx = streams.len();
            if let Some(first_row) = stream.next_row()? {
                heap.push(HeapEntry {
                    stream_idx,
                    row: first_row,
                });
            }
            streams.push(stream);

            if has_sidecar
                && let Some(sidecar_path) = retraction_sidecar_path(path)
                && sidecar_path.exists()
            {
                let (mut retract_stream, _) = ParquetRowStream::open(&sidecar_path)?;
                let r_idx = streams.len();
                if let Some(first_row) = retract_stream.next_row()? {
                    heap.push(HeapEntry {
                        stream_idx: r_idx,
                        row: first_row,
                    });
                }
                streams.push(retract_stream);
            }
        }

        let mut sink = ChunkedParquetSink::create(&tmp_path)?;
        let mut retract_sink: Option<ChunkedParquetSink> = None;
        let mut group_rows: Vec<DatomRow> = Vec::new();
        let mut group_retractions: Vec<DatomRow> = Vec::new();

        while let Some(head) = heap.pop() {
            let cur_e = head.row.e;
            let cur_a = head.row.a;

            group_rows.clear();
            group_retractions.clear();
            if let Some(next_row) = streams[head.stream_idx].next_row()? {
                heap.push(HeapEntry {
                    stream_idx: head.stream_idx,
                    row: next_row,
                });
            }
            group_rows.push(head.row);

            while let Some(peeked) = heap.peek() {
                if peeked.row.e != cur_e || peeked.row.a != cur_a {
                    break;
                }
                if let Some(entry) = heap.pop() {
                    if let Some(next_row) = streams[entry.stream_idx].next_row()? {
                        heap.push(HeapEntry {
                            stream_idx: entry.stream_idx,
                            row: next_row,
                        });
                    }
                    group_rows.push(entry.row);
                }
            }

            if many_set.contains(&cur_a) {
                group_rows.sort_unstable_by(|lhs, rhs| {
                    (&lhs.v, lhs.valid_from, lhs.t, lhs.op).cmp(&(
                        &rhs.v,
                        rhs.valid_from,
                        rhs.t,
                        rhs.op,
                    ))
                });
                dedup_sorted_group(&mut group_rows);

                let mut start = 0;
                while start < group_rows.len() {
                    let mut end = start + 1;
                    while end < group_rows.len() && group_rows[end].v == group_rows[start].v {
                        end += 1;
                    }
                    sort_timeline_events(&mut group_rows[start..end]);
                    resolve_timeline(
                        &group_rows[start..end],
                        &mut group_retractions,
                        &mut |row| sink.push(row),
                    )?;
                    start = end;
                }
            } else {
                sort_timeline_events(&mut group_rows);
                dedup_sorted_group(&mut group_rows);
                resolve_timeline(&group_rows, &mut group_retractions, &mut |row| {
                    sink.push(row)
                })?;
            }

            if !group_retractions.is_empty() {
                group_retractions.sort_unstable_by(flush_cmp);
                let rsink = if let Some(s) = retract_sink.as_mut() {
                    s
                } else {
                    retract_sink = Some(ChunkedParquetSink::create(&retract_tmp_path)?);
                    retract_sink.as_mut().unwrap()
                };
                for r in group_retractions.drain(..) {
                    rsink.push(r)?;
                }
            }
        }

        // Release all open input Parquet handles before atomic rename.
        drop(heap);
        drop(streams);

        // Crash-safe ordering: finalize retraction sidecar BEFORE publishing compacted file.
        if let Some(rsink) = retract_sink {
            rsink.finish(&retract_tmp_path, &retract_output_path, false)?;
        }
        sink.finish(&tmp_path, &output_path, true)?;
        Ok(output_path)
    }

    /// Async wrapper around [`BackgroundCompactor::compact_retaining_sources_sync`].
    ///
    /// # Errors
    /// Propagates any error returned by [`BackgroundCompactor::compact_retaining_sources_sync`].
    #[allow(
        clippy::unused_async,
        clippy::unused_async_trait_impl,
        reason = "async signature preserved for public BackgroundCompactor::compact_retaining_sources API"
    )]
    pub async fn compact_retaining_sources(
        &self,
        file_paths: &[PathBuf],
        output_id: u64,
        many_attr_ids: &[AttributeId],
    ) -> Result<PathBuf> {
        self.compact_retaining_sources_sync(file_paths, output_id, many_attr_ids)
    }

    /// Compacts `file_paths` into `compacted-<output_id>.parquet` and removes the superseded source files and sidecars.
    ///
    /// # Errors
    /// Propagates any compaction error from [`BackgroundCompactor::compact_retaining_sources`].
    pub async fn compact(&self, file_paths: &[PathBuf], output_id: u64) -> Result<PathBuf> {
        let output_path = self
            .compact_retaining_sources(file_paths, output_id, &[])
            .await?;

        for path in file_paths {
            let _ = fs::remove_file(path);
            if let Some(sidecar) = retraction_sidecar_path(path) {
                let _ = fs::remove_file(sidecar);
            }
        }

        Ok(output_path)
    }
}

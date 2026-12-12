// mesodb-core/src/temporal.rs

use ahash::{AHashMap, AHashSet};
use arrow::record_batch::RecordBatch;
use parquet::{arrow::arrow_reader::ParquetRecordBatchReaderBuilder, file::statistics::Statistics};
use std::{
    fs::File,
    path::{Path, PathBuf},
    sync::Arc,
};

use crate::{
    memtable::{COL_A, COL_E, COL_T, COL_TX_TIME, COL_VALID_FROM},
    storage::{
        BatchDecoder, DatomRow, has_retraction_sidecar_format, retraction_sidecar_path,
        sort_timeline_events,
    },
    types::{AttributeId, EntityId, Result, TimestampMicros, TxId, Value},
};

#[cfg(test)]
#[path = "temporal_tests.rs"]
mod tests;

const SCAN_BATCH_SIZE: usize = 8_192;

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

fn select_row_groups(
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
        if let Some(col_e) = rg.columns().get(COL_E)
            && let Some(Statistics::Int64(stats)) = col_e.statistics()
            && let (Some(&min_i), Some(&max_i)) = (stats.min_opt(), stats.max_opt())
        {
            let min_e = min_i as u64;
            let max_e = max_i as u64;
            if min_e <= max_e {
                if let Some(target_e) = filter.entity_id
                    && (target_e < min_e || target_e > max_e)
                {
                    continue;
                }
                if let Some((lo, hi)) = filter.entity_range
                    && (max_e < lo || min_e > hi)
                {
                    continue;
                }
            }
        }

        if let Some(target_e) = filter.entity_id
            && let Some(sbbf) = builder.get_row_group_column_bloom_filter(rg_idx, COL_E)?
            && !sbbf.check(&(target_e as i64))
        {
            continue;
        }

        // 2. Attribute ID ZoneMap + BloomFilter pruning on COL_A
        if let Some(target_a) = filter.attr_id {
            if let Some(col_a) = rg.columns().get(COL_A)
                && let Some(Statistics::Int32(stats)) = col_a.statistics()
                && let (Some(&min_i), Some(&max_i)) = (stats.min_opt(), stats.max_opt())
            {
                let min_a = min_i as u32;
                let max_a = max_i as u32;
                if min_a <= max_a && (target_a < min_a || target_a > max_a) {
                    continue;
                }
            }

            if let Some(sbbf) = builder.get_row_group_column_bloom_filter(rg_idx, COL_A)?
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

fn scan_single_parquet_file(
    path: &Path,
    retain_for_legacy_lookahead: bool,
    filter: &ScanFilter,
    out: &mut Vec<DatomRow>,
) -> Result<()> {
    let file = File::open(path)?;
    let mut builder = ParquetRecordBatchReaderBuilder::try_new(file)?;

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

    let row_groups = select_row_groups(&mut builder, &rg_filter)?;
    if row_groups.is_empty() {
        return Ok(());
    }

    let reader = builder
        .with_row_groups(row_groups)
        .with_batch_size(SCAN_BATCH_SIZE)
        .build()?;

    for batch_res in reader {
        let batch = batch_res?;
        collect_from_batch(&batch, retain_for_legacy_lookahead, filter, out)?;
    }

    Ok(())
}

fn collect_from_parquet_file(
    path: &Path,
    source: Source,
    filter: &ScanFilter,
    exact_out: &mut Vec<DatomRow>,
    legacy_compacted_out: &mut Vec<DatomRow>,
) -> Result<()> {
    if source == Source::Volatile {
        return scan_single_parquet_file(path, false, filter, exact_out);
    }

    let file = File::open(path)?;
    let mut builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
    let has_sidecar = has_retraction_sidecar_format(builder.metadata());
    let is_legacy_compacted = !has_sidecar;
    let retain_for_legacy_lookahead = is_legacy_compacted
        && (filter.history || filter.as_of_tx.is_some() || filter.as_of_tx_time.is_some());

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

    let row_groups = select_row_groups(&mut builder, &rg_filter)?;
    if !row_groups.is_empty() {
        let reader = builder
            .with_row_groups(row_groups)
            .with_batch_size(SCAN_BATCH_SIZE)
            .build()?;

        for batch_res in reader {
            let batch = batch_res?;
            if is_legacy_compacted {
                collect_from_batch(
                    &batch,
                    retain_for_legacy_lookahead,
                    filter,
                    legacy_compacted_out,
                )?;
            } else {
                collect_from_batch(&batch, false, filter, exact_out)?;
            }
        }
    }

    // Companion retraction sidecar benefits from full ZoneMap + BloomFilter pruning.
    if has_sidecar
        && let Some(sidecar_path) = retraction_sidecar_path(path)
        && sidecar_path.exists()
    {
        scan_single_parquet_file(&sidecar_path, false, filter, exact_out)?;
    }

    Ok(())
}

pub fn scan_temporal(
    compacted_files: &[PathBuf],
    volatile_files: &[PathBuf],
    ram_batches: &[(u64, RecordBatch)],
    many_attr_ids: &AHashSet<AttributeId>,
    filter: &ScanFilter,
) -> Result<Vec<DatomRow>> {
    if let Some((lo, hi)) = filter.entity_range
        && lo > hi
    {
        return Ok(Vec::new());
    }

    // 1. Collect Filtered Candidate Rows
    let mut exact_rows = Vec::new();
    let mut legacy_compacted_rows = Vec::new();

    for path in compacted_files {
        collect_from_parquet_file(
            path,
            Source::Compacted,
            filter,
            &mut exact_rows,
            &mut legacy_compacted_rows,
        )?;
    }

    for path in volatile_files {
        collect_from_parquet_file(
            path,
            Source::Volatile,
            filter,
            &mut exact_rows,
            &mut legacy_compacted_rows,
        )?;
    }
    for (_batch_id, batch) in ram_batches {
        collect_from_batch(batch, false, filter, &mut exact_rows)?;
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
fn within_tx_cutoffs(t: TxId, tx_time: TimestampMicros, filter: &ScanFilter) -> bool {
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

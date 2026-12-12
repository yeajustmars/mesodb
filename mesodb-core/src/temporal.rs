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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{datom::Datom, memtable::MemTable, storage::BackgroundCompactor, types::Value};
    use tempfile::tempdir;

    #[tokio::test]
    async fn test_zero_length_and_retroactive_intervals() {
        let dir = tempdir().unwrap();
        let compactor = BackgroundCompactor::new(dir.path().to_path_buf());
        let many_attrs = AHashSet::new();

        // 1. Zero-length interval: Assert@1000 + Retract@1000
        let mut mt_zero = MemTable::new(4);
        mt_zero.append(Datom::assert(
            1,
            10,
            Value::String("Ghost".into()),
            1,
            1000,
            1000,
        ));
        mt_zero.append(Datom::retract(
            1,
            10,
            Value::String("Ghost".into()),
            2,
            1000,
            1000,
        ));
        let p_zero = compactor
            .flush_to_parquet(mt_zero.finish().unwrap(), 1)
            .unwrap();
        let c_zero = compactor.compact(&[p_zero], 2).await.unwrap();

        // Verify compacted file physically stores 1 row [1000, 1000)
        let raw_file = File::open(&c_zero).unwrap();
        let raw_reader = ParquetRecordBatchReaderBuilder::try_new(raw_file)
            .unwrap()
            .build()
            .unwrap();
        let raw_batches: Vec<RecordBatch> = raw_reader.map(|b| b.unwrap()).collect();
        assert_eq!(raw_batches.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
        let raw_row = crate::storage::decode_batch_rows(&raw_batches[0]).unwrap();
        assert_eq!(raw_row[0].valid_from, 1000);
        assert_eq!(raw_row[0].valid_to, 1000);

        // Verify scan_temporal at valid_at = Some(1000) returns 0 rows
        let visible_at_1000 = scan_temporal(
            std::slice::from_ref(&c_zero),
            &[],
            &[],
            &many_attrs,
            &ScanFilter {
                valid_at: Some(1000),
                ..Default::default()
            },
        )
        .unwrap();
        assert!(visible_at_1000.is_empty());

        // Also verify current snapshot returns 0 rows
        let visible_now =
            scan_temporal(&[c_zero], &[], &[], &many_attrs, &ScanFilter::default()).unwrap();
        assert!(visible_now.is_empty());

        // 2. Retroactive out-of-order Assert@5000 ("Active") + Assert@1000 ("Pending")
        let mut mt_retro = MemTable::new(4);
        mt_retro.append(Datom::assert(
            2,
            10,
            Value::String("Active".into()),
            1,
            5000,
            5000,
        ));
        mt_retro.append(Datom::assert(
            2,
            10,
            Value::String("Pending".into()),
            2,
            6000,
            1000,
        ));
        let p_retro = compactor
            .flush_to_parquet(mt_retro.finish().unwrap(), 3)
            .unwrap();
        let c_retro = compactor.compact(&[p_retro], 4).await.unwrap();

        let retro_batches: Vec<RecordBatch> =
            ParquetRecordBatchReaderBuilder::try_new(File::open(&c_retro).unwrap())
                .unwrap()
                .build()
                .unwrap()
                .map(|b| b.unwrap())
                .collect();
        let retro_rows = crate::storage::decode_batch_rows(&retro_batches[0]).unwrap();
        assert_eq!(retro_rows.len(), 2);
        assert_eq!(retro_rows[0].v, Value::String("Pending".into()));
        assert_eq!(retro_rows[0].valid_from, 1000);
        assert_eq!(retro_rows[0].valid_to, 5000);
        assert_eq!(retro_rows[1].v, Value::String("Active".into()));
        assert_eq!(retro_rows[1].valid_from, 5000);
        assert_eq!(retro_rows[1].valid_to, i64::MAX);

        let at_2500 = scan_temporal(
            std::slice::from_ref(&c_retro),
            &[],
            &[],
            &many_attrs,
            &ScanFilter {
                valid_at: Some(2500),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(at_2500.len(), 1);
        assert_eq!(at_2500[0].v, Value::String("Pending".into()));

        let at_5000 = scan_temporal(
            &[c_retro],
            &[],
            &[],
            &many_attrs,
            &ScanFilter {
                valid_at: Some(5000),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(at_5000.len(), 1);
        assert_eq!(at_5000[0].v, Value::String("Active".into()));
    }

    #[tokio::test]
    async fn test_cardinality_many_compaction_and_temporal_scan() {
        let dir = tempdir().unwrap();
        let compactor = BackgroundCompactor::new(dir.path().to_path_buf());
        let tag_attr: AttributeId = 100;
        let mut many_attrs = AHashSet::new();
        many_attrs.insert(tag_attr);

        // T=100: Entity 1 has :user/tag "rust" and "datalog"
        let mut mt1 = MemTable::new(4);
        mt1.append(Datom::assert(
            1,
            tag_attr,
            Value::String("rust".into()),
            1,
            100,
            100,
        ));
        mt1.append(Datom::assert(
            1,
            tag_attr,
            Value::String("datalog".into()),
            1,
            100,
            100,
        ));
        let p1 = compactor
            .flush_to_parquet(mt1.finish().unwrap(), 1)
            .unwrap();

        // T=200: Retracts "rust", adds "systems"
        let mut mt2 = MemTable::new(4);
        mt2.append(Datom::retract(
            1,
            tag_attr,
            Value::String("rust".into()),
            2,
            200,
            200,
        ));
        mt2.append(Datom::assert(
            1,
            tag_attr,
            Value::String("systems".into()),
            2,
            200,
            200,
        ));
        let p2 = compactor
            .flush_to_parquet(mt2.finish().unwrap(), 2)
            .unwrap();

        let extract_tags = |rows: Vec<DatomRow>| -> AHashSet<String> {
            rows.into_iter()
                .map(|r| match r.v {
                    Value::String(s) => s,
                    other => panic!("Unexpected value: {other:?}"),
                })
                .collect()
        };

        let expected_150: AHashSet<String> = ["rust".to_string(), "datalog".to_string()]
            .into_iter()
            .collect();
        let expected_250: AHashSet<String> = ["datalog".to_string(), "systems".to_string()]
            .into_iter()
            .collect();

        // 1. Verify BEFORE compaction (volatile files)
        let volatile = vec![p1.clone(), p2.clone()];
        let pre_150 = scan_temporal(
            &[],
            &volatile,
            &[],
            &many_attrs,
            &ScanFilter {
                valid_at: Some(150),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(extract_tags(pre_150), expected_150);

        let pre_250 = scan_temporal(
            &[],
            &volatile,
            &[],
            &many_attrs,
            &ScanFilter {
                valid_at: Some(250),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(extract_tags(pre_250), expected_250);

        let pre_now =
            scan_temporal(&[], &volatile, &[], &many_attrs, &ScanFilter::default()).unwrap();
        assert_eq!(extract_tags(pre_now), expected_250);

        // 2. Verify AFTER compaction
        let compacted = compactor
            .compact_retaining_sources(&[p1, p2], 3, &[tag_attr])
            .await
            .unwrap();

        let post_150 = scan_temporal(
            std::slice::from_ref(&compacted),
            &[],
            &[],
            &many_attrs,
            &ScanFilter {
                valid_at: Some(150),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(extract_tags(post_150), expected_150);

        let post_250 = scan_temporal(
            std::slice::from_ref(&compacted),
            &[],
            &[],
            &many_attrs,
            &ScanFilter {
                valid_at: Some(250),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(extract_tags(post_250), expected_250);

        let post_now =
            scan_temporal(&[compacted], &[], &[], &many_attrs, &ScanFilter::default()).unwrap();
        assert_eq!(extract_tags(post_now), expected_250);
    }

    #[tokio::test]
    async fn test_history_synthesis_accuracy() {
        let dir = tempdir().unwrap();
        let compactor = BackgroundCompactor::new(dir.path().to_path_buf());
        let many_attrs = AHashSet::new();

        // Tx 1 (T=100) asserts "active"
        let mut mt1 = MemTable::new(4);
        mt1.append(Datom::assert(
            1,
            10,
            Value::String("active".into()),
            1,
            100,
            100,
        ));
        let p1 = compactor
            .flush_to_parquet(mt1.finish().unwrap(), 1)
            .unwrap();

        // Tx 2 (T=200) overwrites "inactive"
        let mut mt2 = MemTable::new(4);
        mt2.append(Datom::retract(
            1,
            10,
            Value::String("active".into()),
            2,
            200,
            200,
        ));
        mt2.append(Datom::assert(
            1,
            10,
            Value::String("inactive".into()),
            2,
            200,
            200,
        ));
        let p2 = compactor
            .flush_to_parquet(mt2.finish().unwrap(), 2)
            .unwrap();

        let compacted = compactor.compact(&[p1, p2], 3).await.unwrap();

        let history_rows = scan_temporal(
            std::slice::from_ref(&compacted),
            &[],
            &[],
            &many_attrs,
            &ScanFilter {
                history: true,
                ..Default::default()
            },
        )
        .unwrap();

        assert_eq!(history_rows.len(), 3);

        // Row 0: Tx 1 assert "active"
        assert_eq!(history_rows[0].t, 1);
        assert!(history_rows[0].op);
        assert_eq!(history_rows[0].v, Value::String("active".into()));

        // Row 1: Synthesized retraction at Tx 2 (recovered from Interval 2)
        assert_eq!(history_rows[1].t, 2);
        assert_eq!(history_rows[1].tx_time, 200);
        assert!(!history_rows[1].op);
        assert_eq!(history_rows[1].v, Value::String("active".into()));
        assert_eq!(history_rows[1].valid_from, 200);
        assert_eq!(history_rows[1].valid_to, 200);

        // Row 2: Tx 2 assert "inactive"
        assert_eq!(history_rows[2].t, 2);
        assert!(history_rows[2].op);
        assert_eq!(history_rows[2].v, Value::String("inactive".into()));

        // Verify `as_of_tx: Some(1)` excludes the Tx 2 retraction and Tx 2 assertion
        let history_as_of_1 = scan_temporal(
            &[compacted],
            &[],
            &[],
            &many_attrs,
            &ScanFilter {
                history: true,
                as_of_tx: Some(1),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(history_as_of_1.len(), 1);
        assert_eq!(history_as_of_1[0].t, 1);
        assert!(history_as_of_1[0].op);
    }

    #[tokio::test]
    async fn test_zonemap_and_bloom_filter_pruning() {
        let dir = tempdir().unwrap();
        let compactor = BackgroundCompactor::new(dir.path().to_path_buf());
        let many_attrs = AHashSet::new();

        let flush_range = |start: u64, end: u64, tx: u64| -> PathBuf {
            let mut mt = MemTable::new((end - start) as usize);
            for e in start..end {
                mt.append(Datom::assert(
                    e,
                    10,
                    Value::Int64(e as i64 * 10),
                    tx,
                    1000,
                    1000,
                ));
            }
            compactor
                .flush_to_parquet(mt.finish().unwrap(), tx)
                .unwrap()
        };

        let f1 = flush_range(1, 100, 1);
        let f2 = flush_range(1000, 1100, 2);
        let f3 = flush_range(5000, 5100, 3);

        let filter = ScanFilter {
            entity_id: Some(1050),
            ..Default::default()
        };

        // Explicitly verify f1 and f3 have 0 surviving row groups after ZoneMap/Bloom pruning,
        // while f2 retains its row group.
        let mut b1 = ParquetRecordBatchReaderBuilder::try_new(File::open(&f1).unwrap()).unwrap();
        let mut b2 = ParquetRecordBatchReaderBuilder::try_new(File::open(&f2).unwrap()).unwrap();
        let mut b3 = ParquetRecordBatchReaderBuilder::try_new(File::open(&f3).unwrap()).unwrap();
        assert!(select_row_groups(&mut b1, &filter).unwrap().is_empty());
        assert_eq!(select_row_groups(&mut b2, &filter).unwrap(), vec![0]);
        assert!(select_row_groups(&mut b3, &filter).unwrap().is_empty());

        // Verify BloomFilter also prunes a missing attribute on f2
        let mut b2_bloom =
            ParquetRecordBatchReaderBuilder::try_new(File::open(&f2).unwrap()).unwrap();
        let missing_in_range_filter = ScanFilter {
            entity_id: Some(1050),
            attr_id: Some(999), // pruned by COL_A ZoneMap/BloomFilter
            ..Default::default()
        };
        assert!(
            select_row_groups(&mut b2_bloom, &missing_in_range_filter)
                .unwrap()
                .is_empty()
        );

        // Verify end-to-end scan_temporal returns only entity 1050
        let rows = scan_temporal(&[], &[f1, f2, f3], &[], &many_attrs, &filter).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].e, 1050);
        assert_eq!(rows[0].v, Value::Int64(10_500));
    }
}

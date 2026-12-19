// mesodb-core/src/temporal_tests.rs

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
    assert_eq!(
        raw_batches
            .iter()
            .map(arrow::array::RecordBatch::num_rows)
            .sum::<usize>(),
        1
    );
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

    let pre_now = scan_temporal(&[], &volatile, &[], &many_attrs, &ScanFilter::default()).unwrap();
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
        let mut mt = MemTable::new(usize::try_from(end - start).unwrap());
        for e in start..end {
            mt.append(Datom::assert(
                e,
                10,
                Value::Int64(e.cast_signed() * 10),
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
    let mut b2_bloom = ParquetRecordBatchReaderBuilder::try_new(File::open(&f2).unwrap()).unwrap();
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

// mesodb-core/src/storage_tests.rs

use super::*;
use crate::datom::Datom;
use crate::memtable::MemTable;
use crate::types::Value;
use tempfile::tempdir;

fn read_all_rows(path: &Path) -> Vec<DatomRow> {
    let file = File::open(path).unwrap();
    let reader = ParquetRecordBatchReaderBuilder::try_new(file)
        .unwrap()
        .build()
        .unwrap();
    let mut out = Vec::new();
    for batch in reader {
        let batch = batch.unwrap();
        out.extend(decode_batch_rows(&batch).unwrap());
    }
    out
}

#[tokio::test]
async fn test_flush_and_compact() {
    let dir = tempdir().unwrap();
    let compactor = BackgroundCompactor::new(dir.path().to_path_buf());

    // 1. Create two separate memory batches
    let mut mt1 = MemTable::new(10);
    mt1.append(Datom::assert(1, 10, Value::Int64(100), 1, 1000, 1000));
    let batch1 = mt1.finish().unwrap();

    let mut mt2 = MemTable::new(10);
    mt2.append(Datom::assert(2, 10, Value::Int64(200), 2, 2000, 2000));
    let batch2 = mt2.finish().unwrap();

    // 2. Flush them to disk independently
    let path1 = compactor.flush_to_parquet(batch1, 1).unwrap();
    let path2 = compactor.flush_to_parquet(batch2, 2).unwrap();

    assert!(path1.exists());
    assert!(path2.exists());

    // 3. Compact them into a single file
    let compacted_path = compactor
        .compact(&[path1.clone(), path2.clone()], 3)
        .await
        .unwrap();

    assert!(compacted_path.exists());
    assert!(!path1.exists(), "Original file 1 should be deleted");
    assert!(!path2.exists(), "Original file 2 should be deleted");

    // 4. Verify the Compaction Results via ParquetRecordBatchReader
    let rows = read_all_rows(&compacted_path);
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].e, 1);
    assert_eq!(rows[0].v, Value::Int64(100));
    assert_eq!(rows[1].e, 2);
    assert_eq!(rows[1].v, Value::Int64(200));
}

#[tokio::test]
async fn test_option_a_bitemporal_compaction() {
    let dir = tempdir().unwrap();
    let compactor = BackgroundCompactor::new(dir.path().to_path_buf());

    // 1. T=100: Assert Alice
    let mut mt1 = MemTable::new(10);
    mt1.append(Datom::assert(
        1,
        10,
        Value::String("Alice".into()),
        1,
        100,
        100,
    ));
    let batch1 = mt1.finish().unwrap();

    // 2. T=200: Overwrite with Alice-Revised (Emits a Retract + Assert)
    let mut mt2 = MemTable::new(10);
    mt2.append(Datom::retract(
        1,
        10,
        Value::String("Alice".into()),
        2,
        200,
        200,
    ));
    mt2.append(Datom::assert(
        1,
        10,
        Value::String("Alice-Revised".into()),
        2,
        200,
        200,
    ));
    let batch2 = mt2.finish().unwrap();

    let path1 = compactor.flush_to_parquet(batch1, 1).unwrap();
    let path2 = compactor.flush_to_parquet(batch2, 2).unwrap();

    // 3. Execute the Option A Compaction
    let compacted_path = compactor.compact(&[path1, path2], 3).await.unwrap();

    // 4. Verify the Compaction Results
    let rows = read_all_rows(&compacted_path);

    // Under Option A, the Retraction row MUST be stripped, leaving exactly 2 perfect intervals
    assert_eq!(rows.len(), 2);

    // Interval 1: Alice (Active from 100 -> 200)
    assert_eq!(rows[0].v, Value::String("Alice".into()));
    assert_eq!(rows[0].valid_from, 100);
    assert_eq!(rows[0].valid_to, 200);

    // Interval 2: Alice-Revised (Active from 200 -> End of Time)
    assert_eq!(rows[1].v, Value::String("Alice-Revised".into()));
    assert_eq!(rows[1].valid_from, 200);
    assert_eq!(rows[1].valid_to, i64::MAX);
}

#[tokio::test]
async fn test_zero_length_and_retroactive_compaction() {
    let dir = tempdir().unwrap();
    let compactor = BackgroundCompactor::new(dir.path().to_path_buf());

    // Entity 1: Assert@1000 + Retract@1000 -> 1 zero-length row [1000, 1000)
    // Entity 2: Out-of-order Assert@5000 ("Active") + Assert@1000 ("Pending")
    let mut mt = MemTable::new(10);
    mt.append(Datom::assert(
        1,
        10,
        Value::String("Ephemeral".into()),
        1,
        1000,
        1000,
    ));
    mt.append(Datom::retract(
        1,
        10,
        Value::String("Ephemeral".into()),
        2,
        1000,
        1000,
    ));
    mt.append(Datom::assert(
        2,
        10,
        Value::String("Active".into()),
        1,
        5000,
        5000,
    ));
    mt.append(Datom::assert(
        2,
        10,
        Value::String("Pending".into()),
        2,
        6000,
        1000,
    ));

    let path = compactor.flush_to_parquet(mt.finish().unwrap(), 1).unwrap();
    let compacted = compactor.compact(&[path], 2).await.unwrap();
    let rows = read_all_rows(&compacted);

    assert_eq!(rows.len(), 3);

    assert_eq!(rows[0].e, 1);
    assert_eq!(rows[0].valid_from, 1000);
    assert_eq!(rows[0].valid_to, 1000);

    assert_eq!(rows[1].e, 2);
    assert_eq!(rows[1].v, Value::String("Pending".into()));
    assert_eq!(rows[1].valid_from, 1000);
    assert_eq!(rows[1].valid_to, 5000);

    assert_eq!(rows[2].e, 2);
    assert_eq!(rows[2].v, Value::String("Active".into()));
    assert_eq!(rows[2].valid_from, 5000);
    assert_eq!(rows[2].valid_to, i64::MAX);
}

#[tokio::test]
async fn test_cardinality_many_compaction() {
    let dir = tempdir().unwrap();
    let compactor = BackgroundCompactor::new(dir.path().to_path_buf());

    let tag_attr: AttributeId = 100;

    let mut mt1 = MemTable::new(10);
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

    let mut mt2 = MemTable::new(10);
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

    let compacted = compactor
        .compact_retaining_sources(&[p1, p2], 3, &[tag_attr])
        .await
        .unwrap();

    let rows = read_all_rows(&compacted);
    assert_eq!(rows.len(), 3);

    // Canonical order for Cardinality::Many: e ASC, a ASC, v ASC, valid_from ASC
    assert_eq!(rows[0].v, Value::String("datalog".into()));
    assert_eq!(rows[0].valid_from, 100);
    assert_eq!(rows[0].valid_to, i64::MAX);

    assert_eq!(rows[1].v, Value::String("rust".into()));
    assert_eq!(rows[1].valid_from, 100);
    assert_eq!(rows[1].valid_to, 200);

    assert_eq!(rows[2].v, Value::String("systems".into()));
    assert_eq!(rows[2].valid_from, 200);
    assert_eq!(rows[2].valid_to, i64::MAX);
}

#[test]
fn test_parse_parquet_stem_tx_and_gen_valid_and_invalid() {
    assert_eq!(parse_parquet_stem_tx_and_gen("000000000005"), Some((5, 0)));
    assert_eq!(
        parse_parquet_stem_tx_and_gen("000000000005_g1"),
        Some((5, 1))
    );
    assert_eq!(parse_parquet_stem_tx_and_gen("42_g99"), Some((42, 99)));
    assert_eq!(parse_parquet_stem_tx_and_gen("invalid"), None);
    assert_eq!(parse_parquet_stem_tx_and_gen("5_g"), None);
    assert_eq!(parse_parquet_stem_tx_and_gen("5_gabc"), None);
}

#[test]
fn test_next_parquet_generation_path_increments_and_guards_overflow() {
    let p0 = PathBuf::from("/tmp/part-000000000001.parquet");
    let p1 = next_parquet_generation_path(&p0).unwrap();
    assert_eq!(p1, PathBuf::from("/tmp/part-000000000001_g1.parquet"));

    let p2 = next_parquet_generation_path(&p1).unwrap();
    assert_eq!(p2, PathBuf::from("/tmp/part-000000000001_g2.parquet"));

    // Non-.parquet path fails cleanly
    assert!(next_parquet_generation_path(Path::new("/tmp/foo.txt")).is_err());

    // u64::MAX generation fails cleanly without overflow
    let max_p = PathBuf::from(format!("/tmp/part-000000000001_g{}.parquet", u64::MAX));
    assert!(next_parquet_generation_path(&max_p).is_err());
}

#[test]
fn test_evict_parquet_zonemap_prunes_out_of_range_and_handles_high_bit_u64() {
    let dir = tempdir().unwrap();
    let compactor = BackgroundCompactor::new(dir.path().to_path_buf());

    let high_e: EntityId = u64::MAX - 5;
    let mut mt = MemTable::new(4);
    mt.append(Datom::assert(
        10,
        1,
        Value::String("low".into()),
        1,
        100,
        100,
    ));
    mt.append(Datom::assert(
        high_e,
        1,
        Value::String("high".into()),
        1,
        100,
        100,
    ));
    let path = compactor.flush_to_parquet(mt.finish().unwrap(), 1).unwrap();

    // Entity 999 lies between 10 and u64::MAX - 5 -> scanned, no matches -> Unchanged
    assert_eq!(
        evict_entity_from_parquet(&path, 999).unwrap(),
        ParquetEvictOutcome::Unchanged
    );

    // High-bit u64 entity (negative when cast to i64) MUST NOT be falsely pruned by ZoneMaps
    let outcome = evict_entity_from_parquet(&path, high_e).unwrap();
    let new_path = match outcome {
        ParquetEvictOutcome::Replaced {
            new_path,
            remaining_rows,
        } => {
            assert_eq!(remaining_rows, 1);
            new_path
        }
        other => panic!("Expected Replaced, got {:?}", other),
    };

    let rows = read_all_rows(&new_path);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].e, 10);

    // On the new file (e=10..10, all v_ref null), entity 500 is pruned immediately -> Unchanged
    assert_eq!(
        evict_entity_from_parquet(&new_path, 500).unwrap(),
        ParquetEvictOutcome::Unchanged
    );
}

#[test]
fn test_evict_parquet_zonemap_catches_v_ref_even_when_e_out_of_range() {
    let dir = tempdir().unwrap();
    let compactor = BackgroundCompactor::new(dir.path().to_path_buf());

    let mut mt = MemTable::new(4);
    mt.append(Datom::assert(
        1,
        10,
        Value::String("keep".into()),
        1,
        100,
        100,
    ));
    mt.append(Datom::assert(2, 11, Value::Ref(500), 1, 100, 100));
    let path = compactor.flush_to_parquet(mt.finish().unwrap(), 1).unwrap();

    // e range is [1, 2], which does not contain 500, but v_ref contains 500
    match evict_entity_from_parquet(&path, 500).unwrap() {
        ParquetEvictOutcome::Replaced {
            new_path,
            remaining_rows,
        } => {
            assert_eq!(remaining_rows, 1);
            let rows = read_all_rows(&new_path);
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].e, 1);
        }
        other => panic!("Expected Replaced, got {:?}", other),
    }
}

#[test]
fn test_evict_parquet_multi_generation_replacement_and_emptied_skips_write() {
    let dir = tempdir().unwrap();
    let compactor = BackgroundCompactor::new(dir.path().to_path_buf());

    let mut mt = MemTable::new(4);
    mt.append(Datom::assert(1, 10, Value::Int64(1), 1, 100, 100));
    mt.append(Datom::assert(2, 10, Value::Int64(2), 1, 100, 100));
    let p0 = compactor.flush_to_parquet(mt.finish().unwrap(), 1).unwrap();

    // Evict 1 -> writes _g1 and leaves p0 untouched for snapshot isolation
    let p1 = match evict_entity_from_parquet(&p0, 1).unwrap() {
        ParquetEvictOutcome::Replaced {
            new_path,
            remaining_rows,
        } => {
            assert_eq!(remaining_rows, 1);
            assert!(new_path.to_string_lossy().ends_with("_g1.parquet"));
            new_path
        }
        other => panic!("Expected Replaced, got {:?}", other),
    };
    assert!(
        p0.exists(),
        "Original file must remain untouched until retired"
    );
    assert_eq!(read_all_rows(&p0).len(), 2);
    assert_eq!(read_all_rows(&p1).len(), 1);

    // Evict 2 from _g1 -> Emptied without writing any _g2 file
    assert_eq!(
        evict_entity_from_parquet(&p1, 2).unwrap(),
        ParquetEvictOutcome::Emptied
    );
    assert!(!next_parquet_generation_path(&p1).unwrap().exists());
}

#[tokio::test]
async fn test_evict_parquet_compacted_scrubs_and_drops_retraction_sidecar() {
    let dir = tempdir().unwrap();
    let compactor = BackgroundCompactor::new(dir.path().to_path_buf());

    // Entity 1 & 2 asserted and retracted (in both main and sidecar); Entity 3 retracted only (sidecar only)
    let mut mt1 = MemTable::new(10);
    mt1.append(Datom::assert(
        1,
        10,
        Value::String("a1".into()),
        1,
        100,
        100,
    ));
    mt1.append(Datom::assert(
        2,
        10,
        Value::String("a2".into()),
        1,
        100,
        100,
    ));
    let p1 = compactor
        .flush_to_parquet(mt1.finish().unwrap(), 1)
        .unwrap();

    let mut mt2 = MemTable::new(10);
    mt2.append(Datom::retract(
        1,
        10,
        Value::String("a1".into()),
        2,
        200,
        200,
    ));
    mt2.append(Datom::retract(
        3,
        10,
        Value::String("only_retract".into()),
        2,
        200,
        200,
    ));
    let p2 = compactor
        .flush_to_parquet(mt2.finish().unwrap(), 2)
        .unwrap();

    let compacted = compactor.compact(&[p1, p2], 3).await.unwrap();
    let orig_sidecar = retraction_sidecar_path(&compacted).unwrap();
    assert!(orig_sidecar.exists());

    // Step 1: Evict entity 1 -> produces _g1 compacted + _g1 sidecar (containing only entity 3)
    let g1 = match evict_entity_from_parquet(&compacted, 1).unwrap() {
        ParquetEvictOutcome::Replaced { new_path, .. } => new_path,
        other => panic!("Expected Replaced, got {:?}", other),
    };
    let g1_sidecar = retraction_sidecar_path(&g1).unwrap();
    assert!(g1_sidecar.exists());
    let (g1_main, g1_retracts) = read_parquet_with_sidecar(&g1).unwrap();
    assert_eq!(g1_main.len(), 1);
    assert_eq!(g1_main[0].e, 2);
    assert_eq!(g1_retracts.as_ref().unwrap().len(), 1);
    assert_eq!(g1_retracts.unwrap()[0].e, 3);

    // Step 2: Evict entity 3 (only present in sidecar!) -> produces _g2 main with NO _g2 sidecar
    let g2 = match evict_entity_from_parquet(&g1, 3).unwrap() {
        ParquetEvictOutcome::Replaced {
            new_path,
            remaining_rows,
        } => {
            assert_eq!(remaining_rows, 1);
            new_path
        }
        other => panic!("Expected Replaced, got {:?}", other),
    };
    let g2_sidecar = retraction_sidecar_path(&g2).unwrap();
    assert!(
        !g2_sidecar.exists(),
        "Emptied sidecar must not be written for new generation"
    );
    let (g2_main, g2_retracts) = read_parquet_with_sidecar(&g2).unwrap();
    assert_eq!(g2_main.len(), 1);
    assert_eq!(g2_main[0].e, 2);
    assert!(g2_retracts.unwrap().is_empty());
}

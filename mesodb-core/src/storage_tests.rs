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

// mesodb-core/src/wal_tests.rs

use super::*;
use crate::types::Value;
use tempfile::NamedTempFile;

#[tokio::test]
async fn test_wal_append_and_recover() {
    let temp_file = NamedTempFile::new().unwrap();
    let mut wal = Wal::open(temp_file.path()).unwrap();

    let batch1 = vec![Datom::assert(1, 10, Value::Int64(100), 1, 1000, 1000)];
    let batch2 = vec![Datom::assert(2, 10, Value::Int64(200), 2, 2000, 2000)];

    wal.append_entry(&WalEntry::DataBatch(batch1), &WalSyncMode::Strict)
        .unwrap();
    if let Some(rx) = wal.take_last_sync_rx() {
        rx.await.unwrap();
    }

    wal.append_entry(&WalEntry::DataBatch(batch2), &WalSyncMode::Strict)
        .unwrap();
    if let Some(rx) = wal.take_last_sync_rx() {
        rx.await.unwrap();
    }

    let mut recovering_wal = Wal::open(temp_file.path()).unwrap();
    let recovered = recovering_wal.recover().unwrap();

    assert_eq!(recovered.len(), 2);

    if let WalEntry::DataBatch(datoms) = &recovered[0] {
        assert_eq!(datoms[0].e, 1);
    } else {
        panic!("Expected Envelope 1 to be a DataBatch");
    }

    if let WalEntry::DataBatch(datoms) = &recovered[1] {
        assert_eq!(datoms[0].e, 2);
    } else {
        panic!("Expected Envelope 2 to be a DataBatch");
    }
}

#[tokio::test]
async fn test_wal_header_written_and_preserved_across_checkpoint() {
    let temp_file = NamedTempFile::new().unwrap();
    let mut wal = Wal::open(temp_file.path()).unwrap();

    let initial_bytes = std::fs::read(temp_file.path()).unwrap();
    assert!(initial_bytes.len() >= 16);
    assert_eq!(&initial_bytes[0..8], WAL_MAGIC);
    assert_eq!(
        u32::from_le_bytes(initial_bytes[8..12].try_into().unwrap()),
        WAL_VERSION
    );

    let batch1 = vec![Datom::assert(1, 10, Value::Int64(100), 1, 1000, 1000)];
    let batch2 = vec![Datom::assert(2, 10, Value::Int64(200), 2, 2000, 2000)];
    wal.append_entry(&WalEntry::DataBatch(batch1), &WalSyncMode::Strict)
        .unwrap();
    wal.append_entry(&WalEntry::DataBatch(batch2), &WalSyncMode::Strict)
        .unwrap();
    wal.take_last_sync_rx().unwrap().await.unwrap();

    wal.checkpoint(1).unwrap();

    let after_bytes = std::fs::read(temp_file.path()).unwrap();
    assert!(after_bytes.len() >= 16);
    assert_eq!(&after_bytes[0..8], WAL_MAGIC);
    assert_eq!(
        u32::from_le_bytes(after_bytes[8..12].try_into().unwrap()),
        WAL_VERSION
    );
}

#[tokio::test]
async fn test_wal_bit_flip_caught_by_crc32() {
    let temp_file = NamedTempFile::new().unwrap();
    let mut wal = Wal::open(temp_file.path()).unwrap();

    let valid_batch = vec![Datom::assert(
        1,
        10,
        Value::Int64(0x1122_3344_5566_7788),
        1,
        1000,
        1000,
    )];
    wal.append_entry(&WalEntry::DataBatch(valid_batch), &WalSyncMode::Strict)
        .unwrap();
    wal.take_last_sync_rx().unwrap().await.unwrap();

    let second_batch = vec![Datom::assert(
        2,
        10,
        Value::Int64(0x1234_5678_9abc_def0),
        2,
        2000,
        2000,
    )];
    wal.append_entry(&WalEntry::DataBatch(second_batch), &WalSyncMode::Strict)
        .unwrap();
    wal.take_last_sync_rx().unwrap().await.unwrap();

    // Flip a single bit inside the second frame's Int64 payload
    let mut raw = std::fs::read(temp_file.path()).unwrap();
    let needle = 0x1234_5678_9abc_def0_i64.to_le_bytes();
    let pos = raw
        .windows(needle.len())
        .position(|w| w == needle)
        .expect("Int64 payload bytes not found in WAL");
    raw[pos] ^= 0x01;
    std::fs::write(temp_file.path(), &raw).unwrap();

    let mut recovering_wal = Wal::open(temp_file.path()).unwrap();
    let recovered = recovering_wal.recover().unwrap();

    // Only the first uncorrupted frame survives
    assert_eq!(recovered.len(), 1);
    if let WalEntry::DataBatch(datoms) = &recovered[0] {
        assert_eq!(datoms[0].e, 1);
    } else {
        panic!("Expected DataBatch");
    }
}

#[tokio::test]
async fn test_wal_corrupted_max_length_no_oom() {
    let temp_file = NamedTempFile::new().unwrap();
    let mut wal = Wal::open(temp_file.path()).unwrap();

    let valid_batch = vec![Datom::assert(1, 10, Value::Int64(100), 1, 1000, 1000)];
    wal.append_entry(&WalEntry::DataBatch(valid_batch), &WalSyncMode::Strict)
        .unwrap();
    wal.take_last_sync_rx().unwrap().await.unwrap();

    // Append a bogus frame header with len = u32::MAX
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(temp_file.path())
        .unwrap();
    file.write_all(&u32::MAX.to_le_bytes()).unwrap();
    file.write_all(&0u32.to_le_bytes()).unwrap();
    file.write_all(b"GARBAGE").unwrap();

    let mut recovering_wal = Wal::open(temp_file.path()).unwrap();
    let recovered = recovering_wal.recover().unwrap();
    assert_eq!(recovered.len(), 1);
}

#[tokio::test]
async fn test_wal_torn_tail_truncated_on_recovery() {
    let temp_file = NamedTempFile::new().unwrap();
    let mut wal = Wal::open(temp_file.path()).unwrap();

    let batch1 = vec![Datom::assert(1, 10, Value::Int64(100), 1, 1000, 1000)];
    wal.append_entry(&WalEntry::DataBatch(batch1), &WalSyncMode::Strict)
        .unwrap();
    wal.take_last_sync_rx().unwrap().await.unwrap();

    let valid_len = std::fs::metadata(temp_file.path()).unwrap().len();

    // Simulate a torn write at the tail
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(temp_file.path())
        .unwrap();
    file.write_all(&100u32.to_le_bytes()).unwrap();
    file.write_all(&0xdead_beef_u32.to_le_bytes()).unwrap();
    file.write_all(b"PARTIAL").unwrap();
    drop(file);

    let mut recovering_wal = Wal::open(temp_file.path()).unwrap();
    let recovered = recovering_wal.recover().unwrap();
    assert_eq!(recovered.len(), 1);
    assert_eq!(
        std::fs::metadata(temp_file.path()).unwrap().len(),
        valid_len,
        "Torn tail must be truncated back to last valid offset"
    );

    // Subsequent appends must succeed cleanly and recover intact
    let batch2 = vec![Datom::assert(2, 10, Value::Int64(200), 2, 2000, 2000)];
    recovering_wal
        .append_entry(&WalEntry::DataBatch(batch2), &WalSyncMode::Strict)
        .unwrap();
    recovering_wal.take_last_sync_rx().unwrap().await.unwrap();

    let mut final_wal = Wal::open(temp_file.path()).unwrap();
    let final_recovered = final_wal.recover().unwrap();
    assert_eq!(final_recovered.len(), 2);
}

#[tokio::test]
async fn test_wal_checkpoint_pruning() {
    let temp_file = NamedTempFile::new().unwrap();
    let mut wal = Wal::open(temp_file.path()).unwrap();

    wal.append_entry(
        &WalEntry::DataBatch(vec![Datom::assert(1, 10, Value::Int64(100), 1, 1000, 1000)]),
        &WalSyncMode::Strict,
    )
    .unwrap();

    let schema_mutation = crate::schema::SchemaMutation::AddAttribute {
        tx_id: 2,
        timestamp: 1500,
        attribute: crate::schema::Attribute {
            id: 11,
            ident: ":test/new".into(),
            value_type: crate::schema::ValueType::String,
            is_unique: false,
            unique: crate::schema::UniqueMode::None,
            cardinality: crate::schema::Cardinality::One,
            is_component: false,
            no_history: false,
        },
    };
    wal.append_entry(
        &WalEntry::SchemaMutation(schema_mutation),
        &WalSyncMode::Strict,
    )
    .unwrap();

    wal.append_entry(
        &WalEntry::DataBatch(vec![Datom::assert(
            2,
            11,
            Value::String("keep".into()),
            3,
            2000,
            2000,
        )]),
        &WalSyncMode::Strict,
    )
    .unwrap();

    if let Some(rx) = wal.take_last_sync_rx() {
        rx.await.unwrap();
    }

    wal.checkpoint(2).unwrap();

    let mut recovering_wal = Wal::open(temp_file.path()).unwrap();
    let recovered = recovering_wal.recover().unwrap();

    assert_eq!(
        recovered.len(),
        2,
        "WAL should have pruned exactly 1 DataBatch"
    );

    match &recovered[0] {
        WalEntry::SchemaMutation(m) => match m {
            crate::schema::SchemaMutation::AddAttribute { tx_id, .. } => assert_eq!(*tx_id, 2),
        },
        _ => panic!("Expected first retained entry to be a SchemaMutation"),
    }

    match &recovered[1] {
        WalEntry::DataBatch(datoms) => assert_eq!(datoms[0].t, 3),
        _ => panic!("Expected second retained entry to be the newer DataBatch"),
    }
}

#[tokio::test]
async fn test_wal_group_commit_batching() {
    let temp_file = NamedTempFile::new().unwrap();
    let mut wal = Wal::open(temp_file.path()).unwrap();
    let mut receivers = Vec::new();

    for i in 1..=5 {
        let batch = vec![Datom::assert(
            i,
            10,
            Value::Int64(i as i64),
            i,
            1000 + i as i64,
            1000 + i as i64,
        )];
        wal.append_entry(&WalEntry::DataBatch(batch), &WalSyncMode::Strict)
            .unwrap();

        receivers.push(wal.take_last_sync_rx().unwrap());
    }

    for rx in receivers {
        assert!(
            rx.await.is_ok(),
            "The background flusher should successfully notify the waiting transaction"
        );
    }

    let mut recovering_wal = Wal::open(temp_file.path()).unwrap();
    let recovered = recovering_wal.recover().unwrap();
    assert_eq!(
        recovered.len(),
        5,
        "All 5 concurrent transactions must be safely persisted"
    );
}

#[tokio::test]
async fn test_wal_flusher_file_rotation() {
    let temp_file = NamedTempFile::new().unwrap();
    let mut wal = Wal::open(temp_file.path()).unwrap();

    let batch1 = vec![Datom::assert(1, 10, Value::Int64(100), 1, 1000, 1000)];
    wal.append_entry(&WalEntry::DataBatch(batch1), &WalSyncMode::Strict)
        .unwrap();
    wal.take_last_sync_rx().unwrap().await.unwrap();

    wal.checkpoint(1).unwrap();

    let batch2 = vec![Datom::assert(2, 10, Value::Int64(200), 2, 2000, 2000)];
    wal.append_entry(&WalEntry::DataBatch(batch2), &WalSyncMode::Strict)
        .unwrap();

    let sync_result = wal.take_last_sync_rx().unwrap().await;
    assert!(
        sync_result.is_ok(),
        "The background flusher must successfully sync against the rotated file descriptor"
    );

    let mut recovering_wal = Wal::open(temp_file.path()).unwrap();
    let recovered = recovering_wal.recover().unwrap();

    assert_eq!(recovered.len(), 1);
    if let WalEntry::DataBatch(datoms) = &recovered[0] {
        assert_eq!(datoms[0].e, 2);
    } else {
        panic!("Expected DataBatch");
    }
}

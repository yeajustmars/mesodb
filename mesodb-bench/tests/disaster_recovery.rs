use mesodb_core::config::Config;
use mesodb_core::db::MesoDb;
use mesodb_core::schema::{SchemaMap, ValueType};
use mesodb_core::transactor::Fact;
use mesodb_core::types::Value;
use std::fs::OpenOptions;
use std::io::{Read, Seek, SeekFrom, Write};
use tempfile::tempdir;

// =====================================================================
// VECTOR 5: DISASTER RECOVERY CRUCIBLE
// =====================================================================

fn setup_base_schema() -> SchemaMap {
    let mut schema = SchemaMap::new();
    schema.add_attribute(":sys/health", ValueType::String, false);
    schema
}

fn setup_config() -> Config {
    let mut config = Config::default();
    config.storage.memtable_max_rows = 1;
    config
}

#[tokio::test]
async fn test_torn_page_recovery() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("torn_page.db");

    // 1. Boot up and transact a valid genesis block
    {
        let db = MesoDb::open(&db_path, setup_base_schema(), setup_config()).unwrap();
        db.transact(vec![Fact {
            e: 1,
            ident: ":sys/health".into(),
            v: Value::String("Genesis OK".into()),
            op: true,
            cas_old_v: None,
            valid_time: None,
        }])
        .await
        .unwrap();
        db.flush().await.unwrap();
        db.shutdown().await.unwrap();
    }

    // 2. The Disaster: Simulate a hard crash exactly mid-write.
    {
        let mut file = OpenOptions::new().append(true).open(&db_path).unwrap();
        let fake_payload = b"this_is_a_half_written_payload";
        let lied_length: u64 = 1000;
        file.write_all(&lied_length.to_ne_bytes()).unwrap();
        file.write_all(fake_payload).unwrap();
        file.sync_all().unwrap();
    }

    // 3. The Recovery
    let recovered_db = MesoDb::open(&db_path, setup_base_schema(), setup_config()).unwrap();

    // 4. Verification
    let query = r#"[:find ?health :where [1 :sys/health ?health]]"#;
    let results = recovered_db.query_native(query).await.unwrap();

    assert_eq!(
        results.len(),
        1,
        "Failed to recover the valid Genesis block."
    );
    assert_eq!(
        results[0].get("health"),
        Some(&Value::String("Genesis OK".into())),
        "Recovered data is corrupted."
    );
}

#[tokio::test]
async fn test_malicious_length_corruption() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("length_corruption.db");

    {
        let db = MesoDb::open(&db_path, setup_base_schema(), setup_config()).unwrap();
        db.transact(vec![Fact {
            e: 2,
            ident: ":sys/health".into(),
            v: Value::String("Block 1 OK".into()),
            op: true,
            cas_old_v: None,
            valid_time: None,
        }])
        .await
        .unwrap();
        db.flush().await.unwrap();
        db.shutdown().await.unwrap();
    }

    // 2. The Disaster: The SSD flips bits in the length header
    {
        let mut file = OpenOptions::new().append(true).open(&db_path).unwrap();
        file.write_all(&u64::MAX.to_ne_bytes()).unwrap();
        file.sync_all().unwrap();
    }

    // 3. The Recovery
    let recovered_db = MesoDb::open(&db_path, setup_base_schema(), setup_config()).unwrap();
    let query = r#"[:find ?health :where [2 :sys/health ?health]]"#;
    let results = recovered_db.query_native(query).await.unwrap();

    assert_eq!(
        results.len(),
        1,
        "Engine panicked or failed to recover valid data due to corrupted length header."
    );
}

#[tokio::test]
async fn test_random_garbage_bytes() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("garbage.db");

    {
        let db = MesoDb::open(&db_path, setup_base_schema(), setup_config()).unwrap();
        db.transact(vec![Fact {
            e: 3,
            ident: ":sys/health".into(),
            v: Value::String("Stable".into()),
            op: true,
            cas_old_v: None,
            valid_time: None,
        }])
        .await
        .unwrap();
        db.flush().await.unwrap();
        db.shutdown().await.unwrap();
    }

    // 2. The Disaster: Pure garbage bytes
    {
        let mut file = OpenOptions::new().append(true).open(&db_path).unwrap();
        file.write_all(b"!!GARBAGE_BYTES_THAT_DO_NOT_MATCH_ANY_STRUCTURE!!")
            .unwrap();
        file.sync_all().unwrap();
    }

    // 3. The Recovery
    let recovered_db = MesoDb::open(&db_path, setup_base_schema(), setup_config()).unwrap();
    let query = r#"[:find ?health :where [3 :sys/health ?health]]"#;
    let results = recovered_db.query_native(query).await.unwrap();

    assert_eq!(
        results.len(),
        1,
        "Engine failed to parse around random garbage bytes."
    );
}

#[tokio::test]
async fn test_wal_single_bit_flip_crc_rejection() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("bit_flip.db");

    let mut high_memtable_config = Config::default();
    high_memtable_config.storage.memtable_max_rows = 10_000;

    // 1. Transact Entity 4 ("Healthy"), flush & shutdown cleanly
    {
        let db = MesoDb::open(&db_path, setup_base_schema(), high_memtable_config.clone()).unwrap();
        db.transact(vec![Fact {
            e: 4,
            ident: ":sys/health".into(),
            v: Value::String("Healthy".into()),
            op: true,
            cas_old_v: None,
            valid_time: None,
        }])
        .await
        .unwrap();
        db.flush().await.unwrap();
        db.shutdown().await.unwrap();
    }

    // 2. Transact Entity 5 ("CorruptMe") WITHOUT flushing (stays in WAL)
    {
        let db = MesoDb::open(&db_path, setup_base_schema(), high_memtable_config.clone()).unwrap();
        db.transact(vec![Fact {
            e: 5,
            ident: ":sys/health".into(),
            v: Value::String("CorruptMe".into()),
            op: true,
            cas_old_v: None,
            valid_time: None,
        }])
        .await
        .unwrap();
        // Intentionally drop without flushing so Entity 5 only lives in the WAL
    }

    // 3. Flip 1 bit in the last payload byte of the WAL file
    {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&db_path)
            .unwrap();
        let len = file.metadata().unwrap().len();
        assert!(len > 0, "WAL file must be non-empty");
        file.seek(SeekFrom::Start(len - 1)).unwrap();
        let mut last_byte = [0u8; 1];
        file.read_exact(&mut last_byte).unwrap();
        last_byte[0] ^= 0x01;
        file.seek(SeekFrom::Start(len - 1)).unwrap();
        file.write_all(&last_byte).unwrap();
        file.sync_all().unwrap();
    }

    // 4. Reopen and verify Entity 4 is intact while corrupted Entity 5 is cleanly rejected
    let recovered_db = MesoDb::open(&db_path, setup_base_schema(), high_memtable_config).unwrap();

    let res_4 = recovered_db
        .query_native(r#"[:find ?health :where [4 :sys/health ?health]]"#)
        .await
        .unwrap();
    assert_eq!(
        res_4.len(),
        1,
        "Healthy Entity 4 must survive WAL bit-flip."
    );
    assert_eq!(
        res_4[0].get("health"),
        Some(&Value::String("Healthy".into()))
    );

    let res_5 = recovered_db
        .query_native(r#"[:find ?health :where [5 :sys/health ?health]]"#)
        .await
        .unwrap();
    assert!(
        res_5.is_empty(),
        "Corrupted Entity 5 must be rejected by WAL CRC check without panicking."
    );
}

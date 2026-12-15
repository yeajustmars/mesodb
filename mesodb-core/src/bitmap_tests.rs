// mesodb-core/src/bitmap_tests.rs

use super::*;
use std::io::Read;
use tempfile::tempdir;

#[test]
fn test_log_structured_bitmap_store() {
    let dir = tempdir().unwrap();
    let mut store = BitmapStore::open(dir.path().join("bitmaps.idx")).unwrap();

    // Entity 1 & 2 share "active" status
    store
        .put(100, &Value::String("active".into()), 1, true)
        .unwrap();
    store
        .put(100, &Value::String("active".into()), 2, true)
        .unwrap();

    // Entity 3 has "inactive" status
    store
        .put(100, &Value::String("inactive".into()), 3, true)
        .unwrap();

    store.flush().unwrap();

    let snap = store.snapshot();

    let active_map = snap
        .get(100, &Value::String("active".into()))
        .unwrap()
        .unwrap();
    assert_eq!(active_map.len(), 2);
    assert!(active_map.contains(1));
    assert!(active_map.contains(2));

    let inactive_map = snap
        .get(100, &Value::String("inactive".into()))
        .unwrap()
        .unwrap();
    assert_eq!(inactive_map.len(), 1);
    assert!(inactive_map.contains(3));
}

#[test]
fn test_deterministic_128bit_hash_type_separation() {
    let h_int = hash_value(&Value::Int64(1));
    let h_ref = hash_value(&Value::Ref(1));
    let h_ts = hash_value(&Value::Timestamp(1));
    let h_bool = hash_value(&Value::Boolean(true));
    let h_float = hash_value(&Value::Float64(1.0));
    let h_str = hash_value(&Value::String("1".into()));

    let all = [h_int, h_ref, h_ts, h_bool, h_float, h_str];
    for i in 0..all.len() {
        for j in (i + 1)..all.len() {
            assert_ne!(all[i], all[j], "Distinct Value variants must not collide");
        }
    }

    // Canonical float zero normalization
    assert_eq!(
        hash_value(&Value::Float64(0.0)),
        hash_value(&Value::Float64(-0.0))
    );
}

#[test]
fn test_bitmap_store_reopen_and_truncated_tail_recovery() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("bitmaps_recover.idx");

    {
        let mut store = BitmapStore::open(&path).unwrap();
        store.put(10, &Value::Int64(42), 100, true).unwrap();
        store.put(10, &Value::Ref(42), 200, true).unwrap();
        store.flush().unwrap();
    }

    // Append a torn/partial header to simulate a crash mid-write
    {
        let mut f = OpenOptions::new().append(true).open(&path).unwrap();
        f.write_all(&[0xAA; 10]).unwrap();
        f.sync_all().unwrap();
    }

    let reopened = BitmapStore::open(&path).unwrap();
    let snap = reopened.snapshot();

    let int_map = snap.get(10, &Value::Int64(42)).unwrap().unwrap();
    assert_eq!(int_map.len(), 1);
    assert!(int_map.contains(100));

    let ref_map = snap.get(10, &Value::Ref(42)).unwrap().unwrap();
    assert_eq!(ref_map.len(), 1);
    assert!(ref_map.contains(200));
}

#[test]
fn test_hash_value_canonical_nan_decimal_and_keyword_separation() {
    let nan_a = Value::Float64(f64::from_bits(0x7ff8_0000_0000_0001));
    let nan_b = Value::Float64(f64::from_bits(0xfff8_0000_0000_0042));
    assert_eq!(hash_value(&nan_a), hash_value(&nan_b));

    assert_eq!(
        hash_value(&Value::decimal(150, 2)),
        hash_value(&Value::decimal(15, 1))
    );
    assert_ne!(
        hash_value(&Value::Keyword(":a".into())),
        hash_value(&Value::String(":a".into()))
    );
    assert_ne!(
        hash_value(&Value::Bytes(b":a".to_vec())),
        hash_value(&Value::String(":a".into()))
    );
}

#[test]
fn test_o1_cardinality_before_and_after_flush_reopen() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("bitmaps_card.idx");

    let val_active = Value::String("active".into());
    let val_missing = Value::String("missing".into());

    let mut store = BitmapStore::open(&path).unwrap();
    // Before flush, snapshot should report 0
    let snap_before = store.snapshot();
    assert_eq!(snap_before.cardinality(100, &val_active), 0);
    assert!(snap_before.get(100, &val_active).unwrap().is_none());

    for e in 1..=50 {
        store.put(100, &val_active, e, true).unwrap();
    }
    store.flush().unwrap();

    let snap_after = store.snapshot();
    let tm = snap_after.get(100, &val_active).unwrap().unwrap();
    assert_eq!(snap_after.cardinality(100, &val_active), tm.len());
    assert_eq!(snap_after.cardinality(100, &val_active), 50);
    assert_eq!(snap_after.cardinality(100, &val_missing), 0);

    // Remove 10 entities, flush, reopen, and verify cardinality matches
    for e in 1..=10 {
        store.put(100, &val_active, e, false).unwrap();
    }
    store.flush().unwrap();
    drop(store);

    let reopened = BitmapStore::open(&path).unwrap();
    let snap_reopened = reopened.snapshot();
    let tm_reopened = snap_reopened.get(100, &val_active).unwrap().unwrap();
    assert_eq!(
        snap_reopened.cardinality(100, &val_active),
        tm_reopened.len()
    );
    assert_eq!(snap_reopened.cardinality(100, &val_active), 40);
}

#[test]
fn test_corrupted_header_and_single_bit_flip_payload() {
    let dir = tempdir().unwrap();

    // 1. Bad file header magic must be rejected with CorruptedData
    let bad_hdr_path = dir.path().join("bad_header.idx");
    fs::write(&bad_hdr_path, b"NOTMESO\0\x01\x00\x00\x00\x00\x00\x00\x00").unwrap();
    assert!(matches!(
        BitmapStore::open(&bad_hdr_path),
        Err(MesoError::CorruptedData(_))
    ));

    // 2. Single-bit flip in serialized bitmap payload must return Err(CorruptedData)
    let path = dir.path().join("corrupt_payload.idx");
    let val = Value::String("prod".into());
    let mut store = BitmapStore::open(&path).unwrap();
    for e in 1..=20 {
        store.put(10, &val, e, true).unwrap();
    }
    store.flush().unwrap();

    let snap = store.snapshot();
    let payload_offset = snap.pointers.get(&(10, hash_value(&val))).unwrap().offset;

    // Flip 1 bit inside the serialized payload on disk
    {
        let mut f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        f.seek(SeekFrom::Start(payload_offset)).unwrap();
        let mut b = [0u8; 1];
        f.read_exact(&mut b).unwrap();
        b[0] ^= 0x01;
        f.seek(SeekFrom::Start(payload_offset)).unwrap();
        f.write_all(&b).unwrap();
        f.sync_all().unwrap();
    }

    assert!(
        matches!(snap.get(10, &val), Err(MesoError::CorruptedData(_))),
        "Single-bit flip in bitmap payload must return Err(MesoError::CorruptedData)"
    );
}

#[test]
fn test_bitmap_store_compact_shrinks_file_and_preserves_membership() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("bitmaps_compact.idx");
    let val_live = Value::String("live".into());
    let val_ephemeral = Value::String("ephemeral".into());

    let mut store = BitmapStore::open(&path).unwrap();

    // Repeatedly overwrite bitmaps across 30 flush cycles to accumulate dead log records
    for round in 0..30u64 {
        store.put(1, &val_live, round + 1, true).unwrap();
        store.put(2, &val_ephemeral, round + 1000, true).unwrap();
        if round > 0 {
            store.put(2, &val_ephemeral, round + 999, false).unwrap();
        }
        store.flush().unwrap();
    }
    // Remove the last ephemeral entity so it becomes empty and gets dropped during compaction
    store.put(2, &val_ephemeral, 1029, false).unwrap();
    store.flush().unwrap();

    let size_before = fs::metadata(&path).unwrap().len();
    store.compact().unwrap();
    let size_after = fs::metadata(&path).unwrap().len();

    assert!(
        size_after < size_before,
        "Compaction must shrink file size (before={}, after={})",
        size_before,
        size_after
    );

    let snap = store.snapshot();
    assert_eq!(snap.cardinality(1, &val_live), 30);
    assert_eq!(snap.cardinality(2, &val_ephemeral), 0);
    assert!(snap.get(2, &val_ephemeral).unwrap().is_none());

    let live_tm = snap.get(1, &val_live).unwrap().unwrap();
    assert_eq!(live_tm.len(), 30);
    for e in 1..=30 {
        assert!(live_tm.contains(e));
    }

    // Verify compacted file reopens cleanly
    drop(store);
    let reopened = BitmapStore::open(&path).unwrap();
    let snap2 = reopened.snapshot();
    assert_eq!(snap2.cardinality(1, &val_live), 30);
    assert_eq!(snap2.get(1, &val_live).unwrap().unwrap().len(), 30);
}

#[test]
fn test_bitmap_evict_entity_scrubs_persisted_dirty_and_ref_keys_physically() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bitmaps_evict.idx");
    let mut store = BitmapStore::open(&path).unwrap();

    let shared_tag = Value::String("shared".into());
    let only_99 = Value::String("only_99".into());
    let dirty_val = Value::String("dirty_shared".into());

    // Persisted entries
    store.put(1, &shared_tag, 99, true).unwrap();
    store.put(1, &shared_tag, 10, true).unwrap();
    store.put(1, &only_99, 99, true).unwrap();
    store.put(2, &Value::Ref(99), 10, true).unwrap();
    store.flush().unwrap();

    // Unflushed dirty entry
    store.put(3, &dirty_val, 99, true).unwrap();
    store.put(3, &dirty_val, 10, true).unwrap();

    store.evict_entity(99).unwrap();

    let snap = store.snapshot();
    let shared_bm = snap.get(1, &shared_tag).unwrap().unwrap();
    assert!(!shared_bm.contains(99));
    assert!(shared_bm.contains(10));
    assert_eq!(snap.cardinality(1, &shared_tag), 1);

    assert!(snap.get(1, &only_99).unwrap().is_none());
    assert!(snap.get(2, &Value::Ref(99)).unwrap().is_none());

    let dirty_bm = snap.get(3, &dirty_val).unwrap().unwrap();
    assert!(!dirty_bm.contains(99));
    assert!(dirty_bm.contains(10));

    // Reopen from disk to confirm compacted file has zero traces of 99
    drop(snap);
    drop(store);
    let reopened = BitmapStore::open(&path).unwrap();
    let rsnap = reopened.snapshot();
    assert!(!rsnap.get(1, &shared_tag).unwrap().unwrap().contains(99));
    assert!(rsnap.get(1, &only_99).unwrap().is_none());
    assert!(rsnap.get(2, &Value::Ref(99)).unwrap().is_none());
}

#[test]
fn test_bitmap_evict_entity_absent_and_emptying_store_stays_writable() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bitmaps_evict_empty.idx");
    let mut store = BitmapStore::open(&path).unwrap();

    let v = Value::Int64(42);
    store.put(1, &v, 7, true).unwrap();
    store.flush().unwrap();

    // Absent entity eviction preserves existing data
    store.evict_entity(999).unwrap();
    assert_eq!(store.snapshot().cardinality(1, &v), 1);

    // Evicting the sole entity leaves a valid empty store that remains writable
    store.evict_entity(7).unwrap();
    assert!(store.snapshot().get(1, &v).unwrap().is_none());

    drop(store);
    let mut reopened = BitmapStore::open(&path).unwrap();
    reopened.put(1, &v, 8, true).unwrap();
    reopened.flush().unwrap();
    assert!(reopened.snapshot().get(1, &v).unwrap().unwrap().contains(8));
}

// Append to bottom of mesodb-core/src/bitmap_tests.rs:

#[test]
fn test_bitmap_verified_bitset_caches_first_read_and_detects_unverified_corruption() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("bitmaps_verified_bitset.idx");

    let v_ok = Value::String("ok_key".into());
    let v_bad = Value::String("bad_key".into());

    {
        let mut store = BitmapStore::open(&path).unwrap();
        // Write > 64 distinct keys to exercise multi-word verified_bitmaps indexing
        for i in 0..70i64 {
            store
                .put(1, &Value::Int64(i), (i + 1) as u64, true)
                .unwrap();
        }
        store.put(2, &v_ok, 100, true).unwrap();
        store.put(2, &v_bad, 200, true).unwrap();
        store.flush().unwrap();
    }

    let reopened = BitmapStore::open(&path).unwrap();
    let snap = reopened.snapshot();
    let snap_clone = snap.clone();

    assert!(snap.verified_bitmaps.len() >= 2);
    assert!(!snap.is_bitmap_verified(2, &v_ok));
    assert!(!snap.is_bitmap_verified(2, &v_bad));

    // Flip 1 bit in `v_bad`'s payload on disk before its first read
    let bad_offset = snap.pointers.get(&(2, hash_value(&v_bad))).unwrap().offset;
    {
        let mut f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        f.seek(SeekFrom::Start(bad_offset)).unwrap();
        let mut b = [0u8; 1];
        f.read_exact(&mut b).unwrap();
        b[0] ^= 0x02;
        f.seek(SeekFrom::Start(bad_offset)).unwrap();
        f.write_all(&b).unwrap();
        f.sync_all().unwrap();
    }

    // Corrupted unverified bitmap must return Err(CorruptedData) and stay unverified
    assert!(matches!(
        snap.get(2, &v_bad),
        Err(MesoError::CorruptedData(_))
    ));
    assert!(!snap.is_bitmap_verified(2, &v_bad));

    // Intact bitmap verifies on first read and shares the cached bit across cloned snapshots
    let ok_tm = snap.get(2, &v_ok).unwrap().unwrap();
    assert!(ok_tm.contains(100));
    assert!(snap.is_bitmap_verified(2, &v_ok));
    assert!(snap_clone.is_bitmap_verified(2, &v_ok));

    // Verify all 70 multi-word entries read cleanly
    for i in 0..70i64 {
        let tm = snap.get(1, &Value::Int64(i)).unwrap().unwrap();
        assert!(tm.contains((i + 1) as u64));
        assert!(snap.is_bitmap_verified(1, &Value::Int64(i)));
    }
}

#[test]
fn test_bitmap_open_truncates_corrupted_tail_payload_and_recovers_earlier_records() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("bitmaps_torn_tail_crc.idx");

    let v1 = Value::String("first_intact".into());
    let v2 = Value::String("tail_corrupted".into());

    let (offset_after_v1, v2_payload_offset) = {
        let mut store = BitmapStore::open(&path).unwrap();
        store.put(10, &v1, 1, true).unwrap();
        store.put(10, &v1, 2, true).unwrap();
        store.flush().unwrap();
        let off1 = store.current_offset;

        store.put(10, &v2, 3, true).unwrap();
        store.flush().unwrap();
        let v2_off = store
            .snapshot()
            .pointers
            .get(&(10, hash_value(&v2)))
            .unwrap()
            .offset;
        (off1, v2_off)
    };

    // Flip 1 bit inside the final record's payload to simulate a torn tail write
    {
        let mut f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        f.seek(SeekFrom::Start(v2_payload_offset)).unwrap();
        let mut b = [0u8; 1];
        f.read_exact(&mut b).unwrap();
        b[0] ^= 0x80;
        f.seek(SeekFrom::Start(v2_payload_offset)).unwrap();
        f.write_all(&b).unwrap();
        f.sync_all().unwrap();
    }

    // Reopen must truncate the corrupted tail back to `offset_after_v1` and preserve `v1`
    let mut reopened = BitmapStore::open(&path).unwrap();
    assert_eq!(reopened.current_offset, offset_after_v1);
    assert_eq!(fs::metadata(&path).unwrap().len(), offset_after_v1);

    let snap = reopened.snapshot();
    let tm1 = snap.get(10, &v1).unwrap().unwrap();
    assert_eq!(tm1.len(), 2);
    assert!(tm1.contains(1) && tm1.contains(2));
    assert!(snap.get(10, &v2).unwrap().is_none());

    // Store remains cleanly writable after truncation and clean flush is a no-op
    reopened.flush().unwrap();
    assert_eq!(fs::metadata(&path).unwrap().len(), offset_after_v1);
    reopened.put(10, &v2, 99, true).unwrap();
    reopened.flush().unwrap();
    assert!(
        reopened
            .snapshot()
            .get(10, &v2)
            .unwrap()
            .unwrap()
            .contains(99)
    );
}

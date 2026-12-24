// mesodb-core/src/btree_tests.rs

use super::*;
use crate::page::{encode_bytes_prefix, encode_decimal_sort_key, encode_i64};
use std::{
    collections::BTreeSet,
    fmt::Write as _,
    fs::OpenOptions,
    io::{Read, Seek, SeekFrom, Write},
    mem::size_of,
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
    time::{SystemTime, UNIX_EPOCH},
};

use tempfile::tempdir;

// Compile-time 4096-byte guarantees across all Phase 2A page types
const _: () = assert!(size_of::<MetaPage>() == 4096);
const _: () = assert!(size_of::<NodePage<EavtKey>>() == 4096);
const _: () = assert!(size_of::<NodePage<AevtKey>>() == 4096);
const _: () = assert!(size_of::<NodePage<AvetKey>>() == 4096);
const _: () = assert!(size_of::<NodePage<VaetKey>>() == 4096);
const _: () = assert!(size_of::<OverflowPage>() == 4096);
const _: () = assert!(size_of::<FreeListPage>() == 4096);

// --------------------------------------------------------------------------
// 1. Runtime + Compile-Time 4KB Page Layout Assertions
// --------------------------------------------------------------------------
#[test]
fn test_1_page_sizes_and_key_layouts() {
    assert_eq!(size_of::<MetaPage>(), PAGE_SIZE);
    assert_eq!(size_of::<NodePage<EavtKey>>(), PAGE_SIZE);
    assert_eq!(size_of::<NodePage<AevtKey>>(), PAGE_SIZE);
    assert_eq!(size_of::<NodePage<AvetKey>>(), PAGE_SIZE);
    assert_eq!(size_of::<NodePage<VaetKey>>(), PAGE_SIZE);
    assert_eq!(size_of::<OverflowPage>(), PAGE_SIZE);
    assert_eq!(size_of::<FreeListPage>(), PAGE_SIZE);

    assert_eq!(size_of::<EavtKey>(), 32);
    assert_eq!(size_of::<AevtKey>(), 32);
    assert_eq!(size_of::<AvetKey>(), 32);
    assert_eq!(size_of::<VaetKey>(), 32);
    assert_eq!(size_of::<CellValue>(), 24);
}

// --------------------------------------------------------------------------
// 2. Inline SSO & Overflow Boundary Tests (0, 22, 23, 4080, 10_000, Uuid, Decimal)
// --------------------------------------------------------------------------
#[test]
fn test_2_sso_inline_and_overflow_boundaries() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("sso_bounds.idx");
    let mut idx = EavtIndex::open(&path).unwrap();

    // Fresh bootstrap reserves Pages 0 & 1 (MetaPages) and Page 2 (root leaf) -> next_page_id == 3
    assert_eq!(idx.core.write_pager.next_page_id, 3);

    let s_0 = String::new();
    let s_22 = "A".repeat(22);
    let kw_22 = format!(":{}", "k".repeat(21)); // 22 bytes total
    let bytes_22 = vec![0x5Au8; 22];
    let uuid_val = [0xABu8; 16];
    let dec_val = Value::decimal(-123_456_789_012_345_678_901_234_567, 12);

    // Insert all inline-eligible types into the genesis root (dirty in-place on first COW)
    idx.put_one(1, 1, &Value::String(s_0.clone())).unwrap();
    let pages_after_first_root_cow = idx.core.write_pager.next_page_id;
    assert_eq!(
        idx.core.dirty_overflows.len(),
        0,
        "0-byte string must not allocate overflow pages"
    );

    idx.put_one(1, 2, &Value::String(s_22.clone())).unwrap();
    idx.put_one(1, 3, &Value::Keyword(kw_22.clone())).unwrap();
    idx.put_one(1, 4, &Value::Bytes(bytes_22.clone())).unwrap();
    idx.put_one(1, 5, &Value::Uuid(uuid_val)).unwrap();
    idx.put_one(1, 6, &dec_val).unwrap();
    idx.put_one(1, 7, &Value::Boolean(true)).unwrap();
    idx.put_one(1, 8, &Value::Int64(-999_999)).unwrap();
    idx.put_one(1, 9, &Value::Float64(3.125)).unwrap();
    idx.put_one(1, 10, &Value::Ref(777)).unwrap();
    idx.put_one(1, 11, &Value::Timestamp(1_700_000_000))
        .unwrap();

    // ZERO overflow pages may be allocated for any of the above (including Uuid & Decimal!)
    assert_eq!(idx.core.dirty_overflows.len(), 0);
    assert_eq!(
        idx.core.write_pager.next_page_id, pages_after_first_root_cow,
        "Uuid, Decimal, and <=22B strings/keywords/bytes must allocate zero overflow pages"
    );

    // 23-byte string -> crosses SSO boundary -> exactly 1 overflow page
    let s_23 = "B".repeat(23);
    let before_23 = idx.core.write_pager.next_page_id;
    idx.put_one(2, 1, &Value::String(s_23.clone())).unwrap();
    assert_eq!(idx.core.write_pager.next_page_id, before_23 + 1);

    // 4080-byte string (exact OVERFLOW_DATA_CAP) -> fits in 1 overflow page
    let s_4080 = "C".repeat(OVERFLOW_DATA_CAP);
    let before_4080 = idx.core.write_pager.next_page_id;
    idx.put_one(2, 2, &Value::String(s_4080.clone())).unwrap();
    assert_eq!(idx.core.write_pager.next_page_id, before_4080 + 1);

    // 10,000-byte string -> chains across ceil(10_000 / 4080) == 3 overflow pages
    let s_10000 = "D".repeat(10_000);
    let before_10000 = idx.core.write_pager.next_page_id;
    idx.put_one(2, 3, &Value::String(s_10000.clone())).unwrap();
    assert_eq!(idx.core.write_pager.next_page_id, before_10000 + 3);

    idx.flush().unwrap();
    drop(idx);

    // Reopen and verify every inline and overflow value round-trips bit-for-bit
    let reopened = EavtIndex::open(&path).unwrap();
    let snap = reopened.snapshot();
    assert_eq!(snap.get_one(1, 1).unwrap(), Some(Value::String(s_0)));
    assert_eq!(snap.get_one(1, 2).unwrap(), Some(Value::String(s_22)));
    assert_eq!(snap.get_one(1, 3).unwrap(), Some(Value::Keyword(kw_22)));
    assert_eq!(snap.get_one(1, 4).unwrap(), Some(Value::Bytes(bytes_22)));
    assert_eq!(snap.get_one(1, 5).unwrap(), Some(Value::Uuid(uuid_val)));
    assert_eq!(snap.get_one(1, 6).unwrap(), Some(dec_val));
    assert_eq!(snap.get_one(2, 1).unwrap(), Some(Value::String(s_23)));
    assert_eq!(snap.get_one(2, 2).unwrap(), Some(Value::String(s_4080)));
    assert_eq!(snap.get_one(2, 3).unwrap(), Some(Value::String(s_10000)));
}

// --------------------------------------------------------------------------
// 3. Dual Metapage Ping-Pong Crash-Recovery Test
// --------------------------------------------------------------------------
#[test]
fn test_3_dual_metapage_ping_pong_crash_recovery() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("ping_pong_meta.idx");

    {
        let mut idx = EavtIndex::open(&path).unwrap();
        assert_eq!(idx.core.tx_gen, 1); // Bootstrap: Page 0 = gen 1, Page 1 = gen 0

        // Commit 1 -> tx_gen becomes 2 -> written to Page 0 (2 % 2 == 0)
        idx.put_one(100, 1, &Value::String("committed_v1".into()))
            .unwrap();
        idx.flush().unwrap();
        assert_eq!(idx.core.tx_gen, 2);

        // Commit 2 -> tx_gen becomes 3 -> written to Page 1 (3 % 2 == 1)
        idx.put_one(100, 1, &Value::String("committed_v2".into()))
            .unwrap();
        idx.put_one(200, 1, &Value::Int64(999)).unwrap();
        idx.flush().unwrap();
        assert_eq!(idx.core.tx_gen, 3);
    }

    // Simulate a torn write / crash mid-commit on Page 1 by overwriting Page 1 with garbage
    {
        let mut f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        f.seek(SeekFrom::Start(PAGE_SIZE as u64)).unwrap();
        f.write_all(&[0xDEu8; PAGE_SIZE]).unwrap();
        f.sync_all().unwrap();
    }

    // Reopen: Page 1 fails CRC/magic validation, so Page 0 (tx_gen == 2) wins cleanly!
    let recovered = EavtIndex::open(&path).unwrap();
    assert_eq!(recovered.core.tx_gen, 2);
    let snap = recovered.snapshot();
    assert_eq!(
        snap.get_one(100, 1).unwrap(),
        Some(Value::String("committed_v1".into()))
    );
    assert_eq!(snap.get_one(200, 1).unwrap(), None);
    drop(snap);
    drop(recovered);

    // Now corrupt Page 0 as well -> opening MUST fail with MesoError::CorruptedData
    {
        let mut f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        f.seek(SeekFrom::Start(0)).unwrap();
        f.write_all(&[0xADu8; PAGE_SIZE]).unwrap();
        f.sync_all().unwrap();
    }
    assert!(matches!(
        EavtIndex::open(&path),
        Err(MesoError::CorruptedData(_))
    ));
}

// --------------------------------------------------------------------------
// 4. Page Corruption Detection (Single-Bit Flip in NodePage & OverflowPage)
// --------------------------------------------------------------------------
#[test]
fn test_4_single_bit_corruption_detected_in_node_and_overflow_pages() {
    let dir = tempdir().unwrap();

    // Part A: Flip 1 bit in a leaf NodePage
    let node_path = dir.path().join("corrupt_node.idx");
    let root_page_id = {
        let mut idx = EavtIndex::open(&node_path).unwrap();
        idx.put_one(1, 10, &Value::Int64(12345)).unwrap();
        idx.flush().unwrap();
        idx.core.root_page_id
    };

    {
        let mut f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&node_path)
            .unwrap();
        let byte_pos = u64::from(root_page_id) * (PAGE_SIZE as u64) + 64;
        f.seek(SeekFrom::Start(byte_pos)).unwrap();
        let mut b = [0u8; 1];
        f.read_exact(&mut b).unwrap();
        b[0] ^= 0x01;
        f.seek(SeekFrom::Start(byte_pos)).unwrap();
        f.write_all(&b).unwrap();
        f.sync_all().unwrap();
    }

    assert!(
        matches!(
            EavtIndex::open(&node_path),
            Err(MesoError::CorruptedData(_))
        ),
        "Corrupted root NodePage must return Err(MesoError::CorruptedData)"
    );

    // Part B: Flip 1 bit in an OverflowPage while leaving MetaPage & root NodePage valid
    let ov_path = dir.path().join("corrupt_overflow.idx");
    let overflow_page_id = {
        let mut idx = EavtIndex::open(&ov_path).unwrap();
        let big = "Z".repeat(200);
        idx.put_one(7, 70, &Value::String(big)).unwrap();
        idx.flush().unwrap();

        let cell = idx.core.get_kv(EavtKey::one(7, 70)).unwrap().unwrap();
        assert_eq!(cell.inline_len, INLINE_LEN_OVERFLOW);
        let (ov_pid, _) = cell.overflow_meta();
        ov_pid
    };

    {
        let mut f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&ov_path)
            .unwrap();
        let byte_pos = u64::from(overflow_page_id) * (PAGE_SIZE as u64) + 32;
        f.seek(SeekFrom::Start(byte_pos)).unwrap();
        let mut b = [0u8; 1];
        f.read_exact(&mut b).unwrap();
        b[0] ^= 0x04;
        f.seek(SeekFrom::Start(byte_pos)).unwrap();
        f.write_all(&b).unwrap();
        f.sync_all().unwrap();
    }

    let reopened = EavtIndex::open(&ov_path).unwrap();
    let snap = reopened.snapshot();
    assert!(
        matches!(snap.get_one(7, 70), Err(MesoError::CorruptedData(_))),
        "Single-bit flip in OverflowPage must return Err(MesoError::CorruptedData)"
    );
}

// --------------------------------------------------------------------------
// 5. Cardinality::Many in EavtIndex & AevtIndex
// --------------------------------------------------------------------------
#[test]
fn test_5_cardinality_many_eavt_and_aevt() {
    let dir = tempdir().unwrap();
    let eavt_path = dir.path().join("eavt_many.idx");
    let aevt_path = dir.path().join("aevt_many.idx");

    let e: EntityId = 500;
    let a: AttributeId = 12;
    let vals = [
        Value::String("rust".into()),
        Value::String("datomic".into()),
        Value::String("arrow".into()),
        Value::String("btree_cow_engine_long_tag_overflow".into()),
        Value::String("mmap".into()),
    ];

    {
        let mut eavt = EavtIndex::open(&eavt_path).unwrap();
        let mut aevt = AevtIndex::open(&aevt_path).unwrap();

        for v in &vals {
            eavt.put_many(e, a, v).unwrap();
            aevt.put_many(a, e, v).unwrap();
        }
        // Also add a second attribute on `e` to verify `scan_entity` and `get_many` isolation
        eavt.put_one(e, 99, &Value::Int64(42)).unwrap();
        aevt.put_one(99, e, &Value::Int64(42)).unwrap();

        // Retract 2 of the 5 values
        eavt.delete_many(e, a, &vals[1]).unwrap();
        eavt.delete_many(e, a, &vals[3]).unwrap();
        aevt.delete_many(a, e, &vals[1]).unwrap();
        aevt.delete_many(a, e, &vals[3]).unwrap();

        eavt.flush().unwrap();
        aevt.flush().unwrap();
    }

    let eavt_reopened = EavtIndex::open(&eavt_path).unwrap();
    let aevt_reopened = AevtIndex::open(&aevt_path).unwrap();
    let eavt_snap = eavt_reopened.snapshot();
    let aevt_snap = aevt_reopened.snapshot();

    let expected: BTreeSet<Value> = [vals[0].clone(), vals[2].clone(), vals[4].clone()]
        .into_iter()
        .collect();

    let got_eavt: BTreeSet<Value> = eavt_snap.get_many(e, a).unwrap().into_iter().collect();
    let got_aevt: BTreeSet<Value> = aevt_snap.get_many(a, e).unwrap().into_iter().collect();
    assert_eq!(got_eavt, expected);
    assert_eq!(got_aevt, expected);

    let entity_attrs = eavt_snap.scan_entity(e).unwrap();
    assert_eq!(entity_attrs.len(), 4); // 3 surviving tags + 1 Int64(42)

    let attr_entries: BTreeSet<Value> = aevt_snap
        .scan_attr(a)
        .unwrap()
        .into_iter()
        .map(|(ent, v)| {
            assert_eq!(ent, e);
            v
        })
        .collect();
    assert_eq!(attr_entries, expected);
}

// --------------------------------------------------------------------------
// 6. Covering AvetIndex & VaetIndex Across All Types
// --------------------------------------------------------------------------
#[test]
fn test_6_covering_avet_and_vaet_indexes() {
    let dir = tempdir().unwrap();
    let avet_path = dir.path().join("avet_covering.idx");
    let vaet_path = dir.path().join("vaet_reverse.idx");

    let mut avet = AvetIndex::open(&avet_path).unwrap();
    let mut vaet = VaetIndex::open(&vaet_path).unwrap();

    // 1) Int64
    let a_int = 1;
    for (e, n) in [(1, -100i64), (2, -10), (3, 0), (4, 25), (5, 500)] {
        avet.put(a_int, &Value::Int64(n), e, true).unwrap();
    }

    // 2) Float64 (-0.0 / +0.0 & distinct NaN bit patterns canonicalized)
    let a_flt = 2;
    let nan_1 = Value::Float64(f64::from_bits(0x7ff8_0000_0000_0001));
    let nan_2 = Value::Float64(f64::from_bits(0xfff8_0000_0000_0099));
    avet.put(a_flt, &Value::Float64(-25.5), 10, true).unwrap();
    avet.put(a_flt, &Value::Float64(-0.0), 11, true).unwrap();
    avet.put(a_flt, &Value::Float64(0.0), 12, true).unwrap();
    avet.put(a_flt, &Value::Float64(42.25), 13, true).unwrap();
    avet.put(a_flt, &nan_1, 14, true).unwrap();

    // 3) String with shared >8-byte prefix (including >22-byte overflow strings)
    let a_str = 3;
    let shared_a = Value::String("customer_profile_alpha_0001".into());
    let shared_b = Value::String("customer_profile_alpha_0002".into());
    let other_str = Value::String("zzz_other".into());
    avet.put(a_str, &shared_a, 21, true).unwrap();
    avet.put(a_str, &shared_b, 22, true).unwrap();
    avet.put(a_str, &other_str, 23, true).unwrap();

    // 4) Decimal (normalized equivalence + signed range order)
    let a_dec = 4;
    avet.put(a_dec, &Value::decimal(-250, 2), 31, true).unwrap(); // -2.5
    avet.put(a_dec, &Value::decimal(150, 2), 32, true).unwrap(); // 1.5
    avet.put(a_dec, &Value::decimal(9995, 2), 33, true).unwrap(); // 99.95

    // 5) Keyword & Uuid
    let a_kw = 5;
    let kw_active = Value::Keyword(":status/active".into());
    let kw_archived = Value::Keyword(":status/archived".into());
    avet.put(a_kw, &kw_active, 41, true).unwrap();
    avet.put(a_kw, &kw_archived, 42, true).unwrap();

    let a_uuid = 6;
    let u1 = [0x11u8; 16];
    let u2 = [0x22u8; 16];
    let u3 = [0x33u8; 16];
    avet.put(a_uuid, &Value::Uuid(u1), 51, true).unwrap();
    avet.put(a_uuid, &Value::Uuid(u2), 52, true).unwrap();
    avet.put(a_uuid, &Value::Uuid(u3), 53, true).unwrap();

    // 6) VAET reverse references + retraction
    let target_org = 9000;
    vaet.put(target_org, 77, 101, true).unwrap();
    vaet.put(target_org, 77, 102, true).unwrap();
    vaet.put(target_org, 77, 103, true).unwrap();
    vaet.put(target_org, 88, 201, true).unwrap();
    vaet.put(target_org, 77, 102, false).unwrap(); // retract source 102

    avet.flush().unwrap();
    vaet.flush().unwrap();

    let avet_snap = avet.snapshot();
    let vaet_snap = vaet.snapshot();

    // Verify Int64 exact & covering range scan
    assert_eq!(
        avet_snap.get_exact(a_int, &Value::Int64(-10)).unwrap(),
        vec![2]
    );
    let int_range = avet_snap
        .range_scan_values(a_int, encode_i64(-15), encode_i64(30))
        .unwrap();
    assert_eq!(
        int_range,
        vec![
            (2, Value::Int64(-10)),
            (3, Value::Int64(0)),
            (4, Value::Int64(25)),
        ]
    );

    // Verify Float64 (-0.0 == +0.0 and NaN == NaN)
    assert_eq!(
        avet_snap.get_exact(a_flt, &Value::Float64(0.0)).unwrap(),
        vec![11, 12]
    );
    assert_eq!(
        avet_snap.get_exact(a_flt, &Value::Float64(-0.0)).unwrap(),
        vec![11, 12]
    );
    assert_eq!(avet_snap.get_exact(a_flt, &nan_2).unwrap(), vec![14]);

    // Verify String with identical 8-byte prefix ("customer") resolves without false positives
    assert_eq!(avet_snap.get_exact(a_str, &shared_a).unwrap(), vec![21]);
    assert_eq!(avet_snap.get_exact(a_str, &shared_b).unwrap(), vec![22]);
    let str_prefix = encode_bytes_prefix(b"customer");
    let str_covering = avet_snap
        .range_scan_values(a_str, str_prefix, str_prefix)
        .unwrap();
    assert_eq!(str_covering.len(), 2);

    // Verify Decimal exact lookup (1.5 == 1.50) & range scan
    assert_eq!(
        avet_snap.get_exact(a_dec, &Value::decimal(15, 1)).unwrap(),
        vec![32]
    );
    let dec_range = avet_snap
        .range_scan_values(
            a_dec,
            encode_decimal_sort_key(-30, 1),
            encode_decimal_sort_key(20, 1),
        )
        .unwrap();
    assert_eq!(
        dec_range,
        vec![(31, Value::decimal(-25, 1)), (32, Value::decimal(15, 1)),]
    );

    // Verify Keyword & Uuid
    assert_eq!(avet_snap.get_exact(a_kw, &kw_active).unwrap(), vec![41]);
    assert_eq!(
        avet_snap.get_exact(a_uuid, &Value::Uuid(u2)).unwrap(),
        vec![52]
    );
    let uuid_range = avet_snap
        .range_scan_values(
            a_uuid,
            encode_bytes_prefix(&[0x15; 16]),
            encode_bytes_prefix(&[0x33; 16]),
        )
        .unwrap();
    assert_eq!(
        uuid_range,
        vec![(52, Value::Uuid(u2)), (53, Value::Uuid(u3))]
    );

    // Verify VAET reverse references after retraction
    assert_eq!(
        vaet_snap.get_reverse_refs(target_org, 77).unwrap(),
        vec![101, 103]
    );
    assert_eq!(
        vaet_snap.get_all_reverse_refs(target_org).unwrap(),
        vec![(77, 101), (77, 103), (88, 201)]
    );
}

// --------------------------------------------------------------------------
// 7. Zero-Leak COW Reclamation + Snapshot Isolation Across 25 Cycles
// --------------------------------------------------------------------------
#[test]
fn test_7_zero_leak_cow_reclamation_and_snapshot_isolation() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("cow_reclaim.idx");
    let mut idx = EavtIndex::open(&path).unwrap();

    let base_large = "X".repeat(9_000); // 3 overflow pages per entity

    // Seed both inline keys (1..=80, triggers leaf + internal splits across NODE_CELLS = 72)
    // and multi-page overflow keys (1001..=1015).
    for e in 1..=80 {
        idx.put_one(e, 1, &Value::Int64(e.cast_signed())).unwrap();
    }
    for e in 1001..=1015 {
        idx.put_one(e, 2, &Value::String(format!("init_{e}_{base_large}")))
            .unwrap();
    }
    idx.flush().unwrap();

    // Pin a snapshot at initial state to verify snapshot isolation
    let pinned_snap = idx.snapshot();

    // Overwrite while `pinned_snap` is alive -> pages from the initial generation MUST NOT be reused yet
    for e in 1..=80 {
        idx.put_one(e, 1, &Value::Int64(e.cast_signed() + 10_000))
            .unwrap();
    }
    for e in 1001..=1015 {
        idx.put_one(
            e,
            2,
            &Value::String(format!("pinned_round_{e}_{base_large}")),
        )
        .unwrap();
    }
    idx.flush().unwrap();

    assert_eq!(pinned_snap.get_one(40, 1).unwrap(), Some(Value::Int64(40)));
    assert_eq!(
        pinned_snap.get_one(1005, 2).unwrap(),
        Some(Value::String(format!("init_1005_{base_large}")))
    );

    // Drop the pinned snapshot so retired generations become eligible for reclamation
    drop(pinned_snap);

    // Warm-up round 0 establishes the two-generation shadow working set
    for e in 1..=80 {
        idx.put_one(e, 1, &Value::Int64(e.cast_signed())).unwrap();
    }
    for e in 1001..=1015 {
        idx.put_one(e, 2, &Value::String(format!("r0_{e}_{base_large}")))
            .unwrap();
    }
    idx.flush().unwrap();
    let steady_state_next_page_id = idx.core.write_pager.next_page_id;

    // Run 25 full overwrite + flush cycles across both inline and overflow records
    for round in 1..=25 {
        for e in 1..=80 {
            idx.put_one(e, 1, &Value::Int64((round * 1_000 + e).cast_signed()))
                .unwrap();
        }
        for e in 1001..=1015 {
            idx.put_one(
                e,
                2,
                &Value::String(format!("r{round:02}_{e}_{base_large}")),
            )
            .unwrap();
        }
        idx.flush().unwrap();
    }

    assert_eq!(
        idx.core.write_pager.next_page_id, steady_state_next_page_id,
        "25 COW overwrite/flush cycles must reach exact flat next_page_id steady state"
    );

    // Reopen from disk and confirm latest values + persisted freelist
    drop(idx);
    let reopened = EavtIndex::open(&path).unwrap();
    assert!(!reopened.core.free_pages.is_empty());
    let final_snap = reopened.snapshot();
    assert_eq!(
        final_snap.get_one(40, 1).unwrap(),
        Some(Value::Int64(25_040))
    );
    assert_eq!(
        final_snap.get_one(1010, 2).unwrap(),
        Some(Value::String(format!("r25_1010_{base_large}")))
    );

    // Confirm no reserved metapages (0 or 1) ever entered free_pages
    assert!(
        reopened
            .core
            .free_pages
            .iter()
            .all(|&pid| pid >= FIRST_DATA_PAGE_ID)
    );
}

#[test]
fn test_max_entity_id_multi_leaf_skips_tombstoned_rightmost_leaves() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("max_key_multi.idx");
    let mut idx = EavtIndex::open(&path).unwrap();

    // Empty tree returns None
    assert_eq!(idx.snapshot().max_entity_id().unwrap(), None);

    // Insert 180 entities to force multiple leaf splits (NODE_CELLS = 72)
    for e in 1..=180u64 {
        idx.put_one(e, 1, &Value::Int64(e.cast_signed())).unwrap();
    }
    idx.flush().unwrap();
    assert_eq!(idx.snapshot().max_entity_id().unwrap(), Some(180));

    // Tombstone the entire rightmost region (entities 101..=180)
    for e in 101..=180u64 {
        idx.delete_one(e, 1).unwrap();
    }
    idx.flush().unwrap();

    // max_entity_id must skip all tombstoned right leaves and descend into the live left subtree
    assert_eq!(idx.snapshot().max_entity_id().unwrap(), Some(100));
}

#[test]
fn test_max_entity_id_all_keys_tombstoned_returns_none() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("max_key_all_dead.idx");
    let mut idx = EavtIndex::open(&path).unwrap();

    for e in 1..=10u64 {
        idx.put_one(e, 1, &Value::Int64(e.cast_signed())).unwrap();
    }
    idx.flush().unwrap();

    for e in 1..=10u64 {
        idx.delete_one(e, 1).unwrap();
    }
    idx.flush().unwrap();

    assert_eq!(idx.snapshot().max_entity_id().unwrap(), None);
    assert_eq!(idx.snapshot().core.max_key().unwrap(), None);
}

#[test]
fn test_compact_file_filtered_physically_erases_inline_and_overflow_bytes() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("compact_filtered.idx");
    let mut idx = EavtIndex::open(&path).unwrap();

    let inline_secret = "GDPR_INLINE_99";
    let overflow_secret = format!("GDPR_OVERFLOW_99_{}", "Z".repeat(5_000));

    idx.put_one(50, 1, &Value::String(inline_secret.into()))
        .unwrap();
    idx.put_one(50, 2, &Value::String(overflow_secret.clone()))
        .unwrap();
    idx.put_one(51, 1, &Value::String("keep_entity_51".into()))
        .unwrap();
    idx.put_one(52, 1, &Value::String("tombstoned_52".into()))
        .unwrap();
    idx.delete_one(52, 1).unwrap();
    idx.flush().unwrap();

    let min_k = EavtKey {
        e: 0,
        a: 0,
        _pad: 0,
        v_hi: 0,
        v_lo: 0,
    };
    let max_k = EavtKey {
        e: u64::MAX,
        a: u32::MAX,
        _pad: 0,
        v_hi: u64::MAX,
        v_lo: u64::MAX,
    };
    idx.core
        .compact_file_filtered(&path, min_k, max_k, |k, _| k.e != 50)
        .unwrap();

    assert!(!path.with_extension("idx.tmp").exists());

    // Raw file bytes must have ZERO remnants of inline secret, overflow secret, or tombstoned 52
    let raw = std::fs::read(&path).unwrap();
    assert!(
        !raw.windows(inline_secret.len())
            .any(|w| w == inline_secret.as_bytes())
    );
    assert!(!raw.windows(16).any(|w| w == b"GDPR_OVERFLOW_99"));
    assert!(!raw.windows(13).any(|w| w == b"tombstoned_52"));

    drop(idx);
    let reopened = EavtIndex::open(&path).unwrap();
    let snap = reopened.snapshot();
    assert_eq!(snap.get_one(50, 1).unwrap(), None);
    assert_eq!(snap.get_one(50, 2).unwrap(), None);
    assert_eq!(
        snap.get_one(51, 1).unwrap(),
        Some(Value::String("keep_entity_51".into()))
    );
}

#[test]
fn test_compact_file_filtered_emptying_tree_remains_valid_and_writable() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("compact_empty.idx");
    let mut idx = EavtIndex::open(&path).unwrap();

    idx.put_one(1, 1, &Value::String("ephemeral".into()))
        .unwrap();
    idx.flush().unwrap();

    idx.evict_entity(&path, 1).unwrap();
    assert_eq!(idx.snapshot().max_entity_id().unwrap(), None);

    // Reopen empty compacted file and write fresh data
    drop(idx);
    let mut reopened = EavtIndex::open(&path).unwrap();
    reopened.put_one(2, 1, &Value::Int64(777)).unwrap();
    reopened.flush().unwrap();
    assert_eq!(
        reopened.snapshot().get_one(2, 1).unwrap(),
        Some(Value::Int64(777))
    );
}

#[test]
fn test_quartet_evict_entity_scrubs_subject_and_incoming_refs_all_four_indexes() {
    let dir = tempdir().unwrap();
    let eavt_p = dir.path().join("eavt.idx");
    let aevt_p = dir.path().join("aevt.idx");
    let avet_p = dir.path().join("avet.idx");
    let vaet_p = dir.path().join("vaet.idx");

    let mut eavt = EavtIndex::open(&eavt_p).unwrap();
    let mut aevt = AevtIndex::open(&aevt_p).unwrap();
    let mut avet = AvetIndex::open(&avet_p).unwrap();
    let mut vaet = VaetIndex::open(&vaet_p).unwrap();

    let secret = Value::String("secret_user_99_pii_overflow_payload".into());
    let keep_name = Value::String("survivor_10".into());

    // Entity 99 forward attributes (10=name, 11=outgoing ref -> 30)
    eavt.put_one(99, 10, &secret).unwrap();
    aevt.put_one(10, 99, &secret).unwrap();
    avet.put(10, &secret, 99, true).unwrap();

    eavt.put_one(99, 11, &Value::Ref(30)).unwrap();
    aevt.put_one(11, 99, &Value::Ref(30)).unwrap();
    avet.put(11, &Value::Ref(30), 99, true).unwrap();
    vaet.put(30, 11, 99, true).unwrap();

    // Entity 10 has survivor attr + incoming ref pointing TO 99
    eavt.put_one(10, 10, &keep_name).unwrap();
    aevt.put_one(10, 10, &keep_name).unwrap();
    avet.put(10, &keep_name, 10, true).unwrap();

    eavt.put_one(10, 11, &Value::Ref(99)).unwrap();
    aevt.put_one(11, 10, &Value::Ref(99)).unwrap();
    avet.put(11, &Value::Ref(99), 10, true).unwrap();
    vaet.put(99, 11, 10, true).unwrap();

    // Entity 20 -> 30 (unrelated edge that must survive)
    eavt.put_one(20, 11, &Value::Ref(30)).unwrap();
    aevt.put_one(11, 20, &Value::Ref(30)).unwrap();
    avet.put(11, &Value::Ref(30), 20, true).unwrap();
    vaet.put(30, 11, 20, true).unwrap();

    eavt.evict_entity(&eavt_p, 99).unwrap();
    aevt.evict_entity(&aevt_p, 99).unwrap();
    avet.evict_entity(&avet_p, 99).unwrap();
    vaet.evict_entity(&vaet_p, 99).unwrap();

    // Verify all 4 indexes have zero traces of 99 or Ref(99)
    assert!(eavt.snapshot().scan_entity(99).unwrap().is_empty());
    assert_eq!(eavt.snapshot().get_one(10, 11).unwrap(), None);
    assert_eq!(
        eavt.snapshot().get_one(10, 10).unwrap(),
        Some(keep_name.clone())
    );

    assert_eq!(
        aevt.snapshot().scan_attr(10).unwrap(),
        vec![(10, keep_name)]
    );
    assert_eq!(
        aevt.snapshot().scan_attr(11).unwrap(),
        vec![(20, Value::Ref(30))]
    );

    assert!(avet.snapshot().get_exact(10, &secret).unwrap().is_empty());
    assert!(
        avet.snapshot()
            .get_exact(11, &Value::Ref(99))
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        avet.snapshot().get_exact(11, &Value::Ref(30)).unwrap(),
        vec![20]
    );

    assert!(vaet.snapshot().get_all_reverse_refs(99).unwrap().is_empty());
    assert_eq!(
        vaet.snapshot().get_all_reverse_refs(30).unwrap(),
        vec![(11, 20)]
    );
}

#[test]
fn test_quartet_evict_entity_self_ref_and_absent_id() {
    let dir = tempdir().unwrap();
    let vaet_p = dir.path().join("vaet_self.idx");
    let mut vaet = VaetIndex::open(&vaet_p).unwrap();

    vaet.put(77, 1, 77, true).unwrap();
    vaet.put(88, 1, 10, true).unwrap();
    vaet.flush().unwrap();

    // Absent entity eviction is a safe no-op
    vaet.evict_entity(&vaet_p, 999).unwrap();
    assert_eq!(vaet.snapshot().get_reverse_refs(77, 1).unwrap(), vec![77]);
    assert_eq!(vaet.snapshot().get_reverse_refs(88, 1).unwrap(), vec![10]);

    // Self-referential entity 77 is completely removed while 88<-10 survives
    vaet.evict_entity(&vaet_p, 77).unwrap();
    assert!(vaet.snapshot().get_all_reverse_refs(77).unwrap().is_empty());
    assert_eq!(vaet.snapshot().get_reverse_refs(88, 1).unwrap(), vec![10]);
}

struct TempTestDir(PathBuf);

impl TempTestDir {
    fn new(prefix: &str) -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        let dir = std::env::temp_dir().join(format!(
            "mesodb_cow_scan_{}_{}_{}_{}",
            prefix,
            std::process::id(),
            nanos,
            seq
        ));
        std::fs::create_dir_all(&dir).expect("create temp test directory");
        Self(dir)
    }

    fn index_path(&self, filename: &str) -> PathBuf {
        self.0.join(filename)
    }
}

impl Drop for TempTestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn collect_leaves(tree: &CowBTree<EavtKey>, page_id: u32, out: &mut Vec<(u32, EavtKey, EavtKey)>) {
    let node = tree.get_node(page_id).unwrap();
    let num_cells = usize::from(node.header.num_cells);
    if node.header.is_leaf == 1 {
        assert!(num_cells > 0);
        out.push((page_id, node.keys[0], node.keys[num_cells - 1]));
    } else {
        for cell in &node.values[..num_cells] {
            let child_id = cell.child_page_id().unwrap();
            collect_leaves(tree, child_id, out);
        }
    }
}

#[test]
fn test_cow_range_scan_stale_right_neighbor_update() {
    let dir = TempTestDir::new("stale_right_neighbor");
    let path = dir.index_path("eavt.idx");
    let mut tree = CowBTree::<EavtKey>::open(&path).unwrap();

    // Batch 1: flush enough spaced keys to produce >= 3 leaves.
    let batch1_count = (NODE_CELLS * 3) as u64;
    for i in 1..=batch1_count {
        let e = i * 10;
        tree.put_value(EavtKey::one(e, 1), &Value::Int64(e.cast_signed()))
            .unwrap();
    }
    tree.flush().unwrap();

    let mut leaves_before = Vec::new();
    collect_leaves(&tree, tree.root_page_id, &mut leaves_before);
    assert!(
        leaves_before.len() >= 3,
        "expected at least 3 leaves, got {}",
        leaves_before.len()
    );

    let (leaf1_id_before, leaf1_min, _) = leaves_before[0];
    let (leaf2_id_before, leaf2_min, leaf2_max) = leaves_before[1];
    let (_, _, leaf3_max) = leaves_before[2];
    assert!(leaf2_min.e + 5 < leaf2_max.e);

    // Batch 2: insert a new key strictly inside leaf 2 (leaving leaf 1 untouched) and flush.
    let inserted_e = leaf2_min.e + 5;
    let inserted_key = EavtKey::one(inserted_e, 1);
    tree.put_value(inserted_key, &Value::Int64(999_999))
        .unwrap();
    tree.flush().unwrap();

    let mut leaves_after = Vec::new();
    collect_leaves(&tree, tree.root_page_id, &mut leaves_after);
    assert_eq!(leaves_after[0].0, leaf1_id_before);
    assert_ne!(leaves_after[1].0, leaf2_id_before);

    // Range scan spanning leaf 1..leaf 3 must observe the new Batch 2 key.
    let snap = tree.snapshot();
    let scanned = snap.range_scan(leaf1_min, leaf3_max).unwrap();
    assert!(scanned.windows(2).all(|w| w[0].0 < w[1].0));

    let found = scanned
        .iter()
        .find(|(k, _)| *k == inserted_key)
        .expect("range_scan spanning leaf 1..leaf 3 must return the new Batch 2 key");
    assert_eq!(snap.decode_value(&found.1).unwrap(), Value::Int64(999_999));
}

#[test]
fn test_cow_range_scan_across_multiple_flushes_and_reclamation() {
    let dir = TempTestDir::new("multi_flush_reclaim");
    let path = dir.index_path("eavt.idx");
    let mut tree = CowBTree::<EavtKey>::open(&path).unwrap();

    // Insert 30,000 interleaved keys across 3 flushed batches to trigger splits + page reclamation.
    for batch in 0..3u64 {
        for i in 0..10_000u64 {
            let e = i * 3 + batch + 1;
            tree.put_value(EavtKey::one(e, 1), &Value::Int64(e.cast_signed()))
                .unwrap();
        }
        tree.flush().unwrap();
    }

    let snap = tree.snapshot();

    let full = snap
        .range_scan(EavtKey::one(0, 0), EavtKey::one(u64::MAX, u32::MAX))
        .unwrap();
    assert_eq!(full.len(), 30_000);
    assert!(full.windows(2).all(|w| w[0].0 < w[1].0));
    for (idx, (k, cell)) in full.iter().enumerate() {
        let expected_e = (idx as u64) + 1;
        assert_eq!(*k, EavtKey::one(expected_e, 1));
        assert_eq!(
            snap.decode_value(cell).unwrap(),
            Value::Int64(expected_e.cast_signed())
        );
    }

    let mid = snap
        .range_scan(EavtKey::one(5_000, 1), EavtKey::one(15_000, 1))
        .unwrap();
    assert_eq!(mid.len(), 10_001);
    assert!(mid.windows(2).all(|w| w[0].0 < w[1].0));
    assert_eq!(mid.first().unwrap().0, EavtKey::one(5_000, 1));
    assert_eq!(mid.last().unwrap().0, EavtKey::one(15_000, 1));

    let head = snap
        .range_scan(EavtKey::one(1, 1), EavtKey::one(250, 1))
        .unwrap();
    assert_eq!(head.len(), 250);
    assert!(head.windows(2).all(|w| w[0].0 < w[1].0));

    let tail = snap
        .range_scan(EavtKey::one(29_500, 1), EavtKey::one(35_000, 1))
        .unwrap();
    assert_eq!(tail.len(), 501);
    assert!(tail.windows(2).all(|w| w[0].0 < w[1].0));
    assert_eq!(tail.first().unwrap().0, EavtKey::one(29_500, 1));
    assert_eq!(tail.last().unwrap().0, EavtKey::one(30_000, 1));
}

#[test]
fn test_cow_range_scan_between_leaf_boundaries() {
    let dir = TempTestDir::new("between_leaf_bounds");
    let path = dir.index_path("eavt.idx");
    let mut tree = CowBTree::<EavtKey>::open(&path).unwrap();

    // Explicit 2-leaf topology: Leaf 0 has [10, 20], Leaf 1 has [50, 60].
    let leaf0_id = tree.root_page_id;
    let leaf1_id = tree.allocate_page();
    let root_id = tree.allocate_page();

    let mut leaf0 = NodePage::<EavtKey>::zeroed();
    leaf0.header.page_type = PAGE_TYPE_NODE;
    leaf0.header.is_leaf = 1;
    leaf0.header.num_cells = 2;
    leaf0.keys[0] = EavtKey::one(10, 1);
    leaf0.values[0] = tree.encode_value(&Value::Int64(10)).unwrap();
    leaf0.keys[1] = EavtKey::one(20, 1);
    leaf0.values[1] = tree.encode_value(&Value::Int64(20)).unwrap();

    let mut leaf1 = NodePage::<EavtKey>::zeroed();
    leaf1.header.page_type = PAGE_TYPE_NODE;
    leaf1.header.is_leaf = 1;
    leaf1.header.num_cells = 2;
    leaf1.keys[0] = EavtKey::one(50, 1);
    leaf1.values[0] = tree.encode_value(&Value::Int64(50)).unwrap();
    leaf1.keys[1] = EavtKey::one(60, 1);
    leaf1.values[1] = tree.encode_value(&Value::Int64(60)).unwrap();

    let mut root = NodePage::<EavtKey>::zeroed();
    root.header.page_type = PAGE_TYPE_NODE;
    root.header.is_leaf = 0;
    root.header.num_cells = 2;
    root.keys[0] = EavtKey::one(10, 1);
    root.values[0] = CellValue::child_ptr(leaf0_id);
    root.keys[1] = EavtKey::one(50, 1);
    root.values[1] = CellValue::child_ptr(leaf1_id);

    tree.dirty_nodes.insert(leaf0_id, leaf0);
    tree.dirty_nodes.insert(leaf1_id, leaf1);
    tree.dirty_nodes.insert(root_id, root);
    tree.root_page_id = root_id;
    tree.flush().unwrap();

    let snap = tree.snapshot();

    // start_key (30) falls in the gap after Leaf 0's max key (20); advances to Leaf 1 -> [50].
    let res = snap
        .range_scan(EavtKey::one(30, 1), EavtKey::one(55, 1))
        .unwrap();
    let keys: Vec<u64> = res.iter().map(|(k, _)| k.e).collect();
    assert_eq!(keys, vec![50]);
    assert_eq!(snap.decode_value(&res[0].1).unwrap(), Value::Int64(50));

    // Range wholly inside the inter-leaf gap triggers parent separator early-exit.
    let empty_gap = snap
        .range_scan(EavtKey::one(25, 1), EavtKey::one(45, 1))
        .unwrap();
    assert!(empty_gap.is_empty());
}

struct CowAdvTestDir(std::path::PathBuf);

impl CowAdvTestDir {
    fn new(prefix: &str) -> Self {
        use std::sync::atomic::{AtomicU64, Ordering};
        use std::time::{SystemTime, UNIX_EPOCH};

        static SEQ: AtomicU64 = AtomicU64::new(0);
        let id = SEQ.fetch_add(1, Ordering::Relaxed);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        let dir = std::env::temp_dir().join(format!(
            "mesodb_cow_adv_{}_{}_{}_{}",
            prefix,
            std::process::id(),
            nanos,
            id
        ));
        std::fs::create_dir_all(&dir).expect("create temp test dir");
        Self(dir)
    }

    fn path(&self, name: &str) -> std::path::PathBuf {
        self.0.join(name)
    }
}

impl Drop for CowAdvTestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn adv_assert_all_right_siblings_zero<K: BTreeKey>(tree: &CowBTree<K>, page_id: u32) {
    let node = tree.get_node(page_id).unwrap();
    assert_eq!(
        node.header.right_sibling, 0,
        "page {} had non-zero right_sibling {}",
        page_id, node.header.right_sibling
    );
    if node.header.is_leaf == 0 {
        let num_cells = usize::from(node.header.num_cells);
        for cell in &node.values[..num_cells] {
            let child_id = cell.child_page_id().unwrap();
            adv_assert_all_right_siblings_zero(tree, child_id);
        }
    }
}

fn adv_collect_leaf_bounds(
    tree: &CowBTree<EavtKey>,
    page_id: u32,
    out: &mut Vec<(EavtKey, EavtKey)>,
) {
    let node = tree.get_node(page_id).unwrap();
    let num_cells = usize::from(node.header.num_cells);
    if node.header.is_leaf == 1 {
        if num_cells > 0 {
            out.push((node.keys[0], node.keys[num_cells - 1]));
        }
    } else {
        for cell in &node.values[..num_cells] {
            let child_id = cell.child_page_id().unwrap();
            adv_collect_leaf_bounds(tree, child_id, out);
        }
    }
}

#[test]
fn test_cow_range_scan_empty_tree_and_degenerate_bounds() {
    let dir = CowAdvTestDir::new("empty_and_degenerate");
    let mut tree = CowBTree::<EavtKey>::open(dir.path("eavt.idx")).unwrap();

    // 1. Completely empty genesis root leaf
    let empty_snap = tree.snapshot();
    assert!(
        empty_snap
            .range_scan(EavtKey::one(0, 0), EavtKey::one(u64::MAX, u32::MAX))
            .unwrap()
            .is_empty()
    );
    assert_eq!(empty_snap.max_key().unwrap(), None);

    // 2. Populate across multiple leaves
    let count = (NODE_CELLS * 2 + 15) as u64;
    for i in 1..=count {
        let e = i * 10;
        tree.put_value(EavtKey::one(e, 1), &Value::Int64(e.cast_signed()))
            .unwrap();
    }
    tree.flush().unwrap();
    let snap = tree.snapshot();

    // Inverted bounds (start_key > end_key) -> immediate empty vec
    assert!(
        snap.range_scan(EavtKey::one(500, 1), EavtKey::one(100, 1))
            .unwrap()
            .is_empty()
    );

    // Exact point scan on live key
    let hit = snap
        .range_scan(EavtKey::one(250, 1), EavtKey::one(250, 1))
        .unwrap();
    assert_eq!(hit.len(), 1);
    assert_eq!(hit[0].0, EavtKey::one(250, 1));

    // Exact point scan in inter-key gap, below global min, and above global max
    assert!(
        snap.range_scan(EavtKey::one(255, 1), EavtKey::one(255, 1))
            .unwrap()
            .is_empty()
    );
    assert!(
        snap.range_scan(EavtKey::one(1, 1), EavtKey::one(9, 1))
            .unwrap()
            .is_empty()
    );
    assert!(
        snap.range_scan(
            EavtKey::one(count * 10 + 1, 1),
            EavtKey::one(u64::MAX, u32::MAX)
        )
        .unwrap()
        .is_empty()
    );
}

#[test]
fn test_cow_range_scan_extreme_u64_min_and_max_domain_bounds() {
    let dir = CowAdvTestDir::new("u64_extremes");
    let mut tree = CowBTree::<EavtKey>::open(dir.path("eavt.idx")).unwrap();

    let min_key = EavtKey {
        e: 0,
        a: 0,
        _pad: 0,
        v_hi: 0,
        v_lo: 0,
    };
    let max_key = EavtKey {
        e: u64::MAX,
        a: u32::MAX,
        _pad: 0,
        v_hi: u64::MAX,
        v_lo: u64::MAX,
    };

    tree.put_value(min_key, &Value::Int64(i64::MIN)).unwrap();
    tree.put_value(max_key, &Value::Int64(i64::MAX)).unwrap();

    let mid_count = (NODE_CELLS * 2 + 5) as u64;
    for i in 1..=mid_count {
        tree.put_value(EavtKey::one(i, 1), &Value::Int64(i.cast_signed()))
            .unwrap();
    }
    tree.flush().unwrap();

    let snap = tree.snapshot();
    let all = snap.range_scan(min_key, max_key).unwrap();
    assert_eq!(all.len(), usize::try_from(mid_count).unwrap() + 2);
    assert_eq!(all.first().unwrap().0, min_key);
    assert_eq!(all.last().unwrap().0, max_key);
    assert_eq!(
        snap.decode_value(&all.first().unwrap().1).unwrap(),
        Value::Int64(i64::MIN)
    );
    assert_eq!(
        snap.decode_value(&all.last().unwrap().1).unwrap(),
        Value::Int64(i64::MAX)
    );

    let only_min = snap.range_scan(min_key, min_key).unwrap();
    assert_eq!(only_min.len(), 1);
    assert_eq!(only_min[0].0, min_key);

    let only_max = snap.range_scan(max_key, max_key).unwrap();
    assert_eq!(only_max.len(), 1);
    assert_eq!(only_max[0].0, max_key);
    assert_eq!(snap.max_key().unwrap(), Some(max_key));
}

#[test]
fn test_cow_range_scan_reverse_descending_inserts_and_sub_min_start() {
    let dir = CowAdvTestDir::new("reverse_descending");
    let mut tree = CowBTree::<EavtKey>::open(dir.path("eavt.idx")).unwrap();

    let total = (NODE_CELLS * 4 + 19) as u64;
    let batch_size = total / 4 + 1;

    // Insert strictly in descending order across 4 flushes so every insert updates min keys at index 0.
    let mut current = total;
    while current > 0 {
        let stop = current.saturating_sub(batch_size);
        while current > stop {
            let e = current * 10;
            tree.put_value(EavtKey::one(e, 1), &Value::Int64(e.cast_signed()))
                .unwrap();
            current -= 1;
        }
        tree.flush().unwrap();
    }

    adv_assert_all_right_siblings_zero(&tree, tree.root_page_id);
    let snap = tree.snapshot();

    // Start scan at (0, 0), strictly below the minimum key (10, 1), exercising child_idx == 0 saturation.
    let all = snap
        .range_scan(EavtKey::one(0, 0), EavtKey::one(u64::MAX, u32::MAX))
        .unwrap();
    assert_eq!(all.len(), usize::try_from(total).unwrap());
    for (idx, (k, cell)) in all.iter().enumerate() {
        let expected_e = ((idx as u64) + 1) * 10;
        assert_eq!(*k, EavtKey::one(expected_e, 1));
        assert_eq!(
            snap.decode_value(cell).unwrap(),
            Value::Int64(expected_e.cast_signed())
        );
    }
}

#[test]
fn test_cow_range_scan_deep_6_level_parent_stack_backtracking() {
    let dir = CowAdvTestDir::new("deep_6_level_tree");
    let mut tree = CowBTree::<EavtKey>::open(dir.path("eavt.idx")).unwrap();

    // Build an explicit 6-level binary B+Tree: Root -> L1 -> L2 -> L3 -> L4 -> 32 Leaves (64 keys: 10..=640).
    // Advancing from Leaf 15 ([310, 320]) to Leaf 16 ([330, 340]) pops 5 internal frames and pushes 4.
    let mut current_level: Vec<(u32, EavtKey)> = Vec::with_capacity(32);
    for leaf_idx in 0..32u64 {
        let leaf_id = tree.allocate_page();
        let k0 = EavtKey::one(leaf_idx * 20 + 10, 1);
        let k1 = EavtKey::one(leaf_idx * 20 + 20, 1);

        let mut leaf = NodePage::<EavtKey>::zeroed();
        leaf.header.page_type = PAGE_TYPE_NODE;
        leaf.header.is_leaf = 1;
        leaf.header.num_cells = 2;
        leaf.keys[0] = k0;
        leaf.values[0] = tree
            .encode_value(&Value::Int64((leaf_idx * 20 + 10).cast_signed()))
            .unwrap();
        leaf.keys[1] = k1;
        leaf.values[1] = tree
            .encode_value(&Value::Int64((leaf_idx * 20 + 20).cast_signed()))
            .unwrap();

        tree.dirty_nodes.insert(leaf_id, leaf);
        current_level.push((leaf_id, k0));
    }

    while current_level.len() > 1 {
        let mut next_level = Vec::with_capacity(current_level.len() / 2);
        for pair in current_level.as_chunks::<2>().0 {
            let (left_id, left_min) = pair[0];
            let (right_id, right_min) = pair[1];
            let parent_id = tree.allocate_page();

            let mut parent = NodePage::<EavtKey>::zeroed();
            parent.header.page_type = PAGE_TYPE_NODE;
            parent.header.is_leaf = 0;
            parent.header.num_cells = 2;
            parent.keys[0] = left_min;
            parent.values[0] = CellValue::child_ptr(left_id);
            parent.keys[1] = right_min;
            parent.values[1] = CellValue::child_ptr(right_id);

            tree.dirty_nodes.insert(parent_id, parent);
            next_level.push((parent_id, left_min));
        }
        current_level = next_level;
    }

    tree.root_page_id = current_level[0].0;
    tree.flush().unwrap();

    let snap = tree.snapshot();

    // Full 6-level traversal
    let full = snap
        .range_scan(EavtKey::one(0, 1), EavtKey::one(1_000, 1))
        .unwrap();
    let full_e: Vec<u64> = full.iter().map(|(k, _)| k.e).collect();
    let expected_full: Vec<u64> = (1..=64).map(|i| i * 10).collect();
    assert_eq!(full_e, expected_full);

    // Cross-spine scan spanning Leaf 15..Leaf 16 (popping all the way to Root and descending 4 levels)
    let spine = snap
        .range_scan(EavtKey::one(315, 1), EavtKey::one(335, 1))
        .unwrap();
    let spine_e: Vec<u64> = spine.iter().map(|(k, _)| k.e).collect();
    assert_eq!(spine_e, vec![320, 330]);
}

#[test]
fn test_cow_range_scan_early_exit_skips_unreadable_right_subtree() {
    let dir = CowAdvTestDir::new("early_exit_proof");
    let mut tree = CowBTree::<EavtKey>::open(dir.path("eavt.idx")).unwrap();

    let leaf0_id = tree.allocate_page();
    let root_id = tree.allocate_page();

    let mut leaf0 = NodePage::<EavtKey>::zeroed();
    leaf0.header.page_type = PAGE_TYPE_NODE;
    leaf0.header.is_leaf = 1;
    leaf0.header.num_cells = 2;
    leaf0.keys[0] = EavtKey::one(10, 1);
    leaf0.values[0] = tree.encode_value(&Value::Int64(10)).unwrap();
    leaf0.keys[1] = EavtKey::one(20, 1);
    leaf0.values[1] = tree.encode_value(&Value::Int64(20)).unwrap();

    // Root's second child has separator 100 and intentionally points to non-existent page 999_999.
    let mut root = NodePage::<EavtKey>::zeroed();
    root.header.page_type = PAGE_TYPE_NODE;
    root.header.is_leaf = 0;
    root.header.num_cells = 2;
    root.keys[0] = EavtKey::one(10, 1);
    root.values[0] = CellValue::child_ptr(leaf0_id);
    root.keys[1] = EavtKey::one(100, 1);
    root.values[1] = CellValue::child_ptr(999_999);

    tree.dirty_nodes.insert(leaf0_id, leaf0);
    tree.dirty_nodes.insert(root_id, root);
    tree.root_page_id = root_id;
    tree.flush().unwrap();

    let snap = tree.snapshot();

    // end_key = 99 (< parent.keys[1] = 100): MUST short-circuit without touching page 999_999!
    let ok_res = snap
        .range_scan(EavtKey::one(10, 1), EavtKey::one(99, 1))
        .unwrap();
    let ok_e: Vec<u64> = ok_res.iter().map(|(k, _)| k.e).collect();
    assert_eq!(ok_e, vec![10, 20]);

    // end_key = 100 (== parent.keys[1]): MUST attempt to descend into child 1 and surface CorruptedData.
    let err_res = snap.range_scan(EavtKey::one(10, 1), EavtKey::one(100, 1));
    assert!(matches!(err_res, Err(MesoError::CorruptedData(_))));
}

#[test]
fn test_cow_range_scan_across_all_tombstone_ghost_leaves_and_max_key() {
    let dir = CowAdvTestDir::new("ghost_tombstone_leaves");
    let mut tree = CowBTree::<EavtKey>::open(dir.path("eavt.idx")).unwrap();

    let total = (NODE_CELLS * 5) as u64;
    for e in 1..=total {
        tree.put_value(EavtKey::one(e, 1), &Value::Int64(e.cast_signed()))
            .unwrap();
    }
    tree.flush().unwrap();

    let mut leaves = Vec::new();
    adv_collect_leaf_bounds(&tree, tree.root_page_id, &mut leaves);
    assert!(leaves.len() >= 5);

    // Keep only a subset of Leaf 0 and one single key in Leaf 3; tombstone ALL keys in Leaves 1, 2, and the tail leaves!
    let survivor_mid = leaves[3].0.e + 2;
    let leaf0_max_e = leaves[0].1.e;
    let mut expected_live = Vec::new();

    for e in 1..=total {
        if e <= leaf0_max_e / 2 || e == survivor_mid {
            expected_live.push(e);
        } else {
            tree.delete_key(EavtKey::one(e, 1)).unwrap();
        }
    }
    tree.flush().unwrap();

    let snap = tree.snapshot();
    let scanned = snap
        .range_scan(EavtKey::one(0, 0), EavtKey::one(u64::MAX, u32::MAX))
        .unwrap();
    let scanned_e: Vec<u64> = scanned.iter().map(|(k, _)| k.e).collect();
    assert_eq!(scanned_e, expected_live);

    // max_key() must backtrack out of the 100%-tombstoned rightmost leaf(s) to find survivor_mid.
    assert_eq!(snap.max_key().unwrap(), Some(EavtKey::one(survivor_mid, 1)));

    // Scan starting and ending directly on tombstoned leaf-separator keys
    let dead_sep_start = leaves[1].0;
    let dead_sep_end = leaves[4].0;
    let sub = snap.range_scan(dead_sep_start, dead_sep_end).unwrap();
    let sub_e: Vec<u64> = sub.iter().map(|(k, _)| k.e).collect();
    assert_eq!(sub_e, vec![survivor_mid]);

    // Tombstone the remaining live keys -> empty scan and max_key() == None
    for e in expected_live {
        tree.delete_key(EavtKey::one(e, 1)).unwrap();
    }
    tree.flush().unwrap();

    let all_dead_snap = tree.snapshot();
    assert!(
        all_dead_snap
            .range_scan(EavtKey::one(0, 0), EavtKey::one(u64::MAX, u32::MAX))
            .unwrap()
            .is_empty()
    );
    assert_eq!(all_dead_snap.max_key().unwrap(), None);
}

#[test]
fn test_cow_mvcc_snapshot_isolation_and_deferred_page_reclamation() {
    let dir = CowAdvTestDir::new("mvcc_reclamation");
    let mut tree = CowBTree::<EavtKey>::open(dir.path("eavt.idx")).unwrap();

    // Generation 1: 1..=1000 -> v = e
    for e in 1..=1_000u64 {
        tree.put_value(EavtKey::one(e, 1), &Value::Int64(e.cast_signed()))
            .unwrap();
    }
    tree.flush().unwrap();
    let snap1 = tree.snapshot();

    // Generation 2: overwrite evens (v = e * 10), delete multiples of 5, insert 1001..=2000
    for e in 1..=1_000u64 {
        if e % 5 == 0 {
            tree.delete_key(EavtKey::one(e, 1)).unwrap();
        } else if e % 2 == 0 {
            tree.put_value(EavtKey::one(e, 1), &Value::Int64((e * 10).cast_signed()))
                .unwrap();
        }
    }
    for e in 1_001..=2_000u64 {
        tree.put_value(EavtKey::one(e, 1), &Value::Int64(e.cast_signed()))
            .unwrap();
    }
    tree.flush().unwrap();
    let snap2 = tree.snapshot();

    // Generation 3: delete 1..=500, insert 2001..=3000
    for e in 1..=500u64 {
        tree.delete_key(EavtKey::one(e, 1)).unwrap();
    }
    for e in 2_001..=3_000u64 {
        tree.put_value(EavtKey::one(e, 1), &Value::Int64(e.cast_signed()))
            .unwrap();
    }
    tree.flush().unwrap();
    let snap3 = tree.snapshot();

    // Verify snap1 still observes exact Generation 1 state
    let s1 = snap1
        .range_scan(EavtKey::one(0, 0), EavtKey::one(u64::MAX, u32::MAX))
        .unwrap();
    assert_eq!(s1.len(), 1_000);
    assert_eq!(
        snap1.decode_value(&s1[1].1).unwrap(),
        Value::Int64(2) // e = 2 was NOT multiplied by 10 in snap1
    );
    assert_eq!(snap1.decode_value(&s1[4].1).unwrap(), Value::Int64(5));

    // Verify snap2 still observes exact Generation 2 state (800 from 1..=1000 + 1000 from 1001..=2000)
    let s2 = snap2
        .range_scan(EavtKey::one(0, 0), EavtKey::one(u64::MAX, u32::MAX))
        .unwrap();
    assert_eq!(s2.len(), 1_800);
    assert_eq!(snap2.decode_value(&s2[1].1).unwrap(), Value::Int64(20));

    // Drop snap1 and snap2 so their pinned mmap generations drop to strong_count == 1 and reclaim!
    drop(snap1);
    drop(snap2);

    // Generation 4: trigger page reuse from reclaimed generations while snap3 remains pinned
    for e in 3_001..=4_500u64 {
        tree.put_value(EavtKey::one(e, 1), &Value::Int64(e.cast_signed()))
            .unwrap();
    }
    tree.flush().unwrap();
    let snap4 = tree.snapshot();

    // snap3 (400 from 501..=1000 + 2000 from 1001..=3000 = 2400) must remain 100% uncorrupted
    let s3 = snap3
        .range_scan(EavtKey::one(0, 0), EavtKey::one(u64::MAX, u32::MAX))
        .unwrap();
    assert_eq!(s3.len(), 2_400);
    assert_eq!(s3.first().unwrap().0, EavtKey::one(501, 1));
    assert_eq!(s3.last().unwrap().0, EavtKey::one(3_000, 1));

    let s4 = snap4
        .range_scan(EavtKey::one(0, 0), EavtKey::one(u64::MAX, u32::MAX))
        .unwrap();
    assert_eq!(s4.len(), 3_900);
    assert!(s4.windows(2).all(|w| w[0].0 < w[1].0));
}

#[test]
fn test_cow_range_scan_corruption_cycles_and_malformed_internal_nodes() {
    // Case A: Self-referential internal root cycle (initial descent MAX_TREE_DEPTH guard)
    {
        let dir = CowAdvTestDir::new("corrupt_root_cycle");
        let mut tree = CowBTree::<EavtKey>::open(dir.path("eavt.idx")).unwrap();
        let root_id = tree.root_page_id;

        let mut cyclic_root = NodePage::<EavtKey>::zeroed();
        cyclic_root.header.page_type = PAGE_TYPE_NODE;
        cyclic_root.header.is_leaf = 0;
        cyclic_root.header.num_cells = 1;
        cyclic_root.keys[0] = EavtKey::one(1, 1);
        cyclic_root.values[0] = CellValue::child_ptr(root_id);

        tree.dirty_nodes.insert(root_id, cyclic_root);
        tree.flush().unwrap();
        let snap = tree.snapshot();

        assert!(matches!(
            snap.range_scan(EavtKey::one(0, 1), EavtKey::one(100, 1)),
            Err(MesoError::CorruptedData(_))
        ));
        assert!(matches!(
            snap.get_kv(EavtKey::one(1, 1)),
            Err(MesoError::CorruptedData(_))
        ));
    }

    // Case B: Secondary descent cycle triggered during parent-stack advance
    {
        let dir = CowAdvTestDir::new("corrupt_secondary_cycle");
        let mut tree = CowBTree::<EavtKey>::open(dir.path("eavt.idx")).unwrap();

        let leaf0_id = tree.allocate_page();
        let cycle_id = tree.allocate_page();
        let root_id = tree.allocate_page();

        let mut leaf0 = NodePage::<EavtKey>::zeroed();
        leaf0.header.page_type = PAGE_TYPE_NODE;
        leaf0.header.is_leaf = 1;
        leaf0.header.num_cells = 1;
        leaf0.keys[0] = EavtKey::one(10, 1);
        leaf0.values[0] = tree.encode_value(&Value::Int64(10)).unwrap();

        let mut cycle_node = NodePage::<EavtKey>::zeroed();
        cycle_node.header.page_type = PAGE_TYPE_NODE;
        cycle_node.header.is_leaf = 0;
        cycle_node.header.num_cells = 1;
        cycle_node.keys[0] = EavtKey::one(50, 1);
        cycle_node.values[0] = CellValue::child_ptr(cycle_id);

        let mut root = NodePage::<EavtKey>::zeroed();
        root.header.page_type = PAGE_TYPE_NODE;
        root.header.is_leaf = 0;
        root.header.num_cells = 2;
        root.keys[0] = EavtKey::one(10, 1);
        root.values[0] = CellValue::child_ptr(leaf0_id);
        root.keys[1] = EavtKey::one(50, 1);
        root.values[1] = CellValue::child_ptr(cycle_id);

        tree.dirty_nodes.insert(leaf0_id, leaf0);
        tree.dirty_nodes.insert(cycle_id, cycle_node);
        tree.dirty_nodes.insert(root_id, root);
        tree.root_page_id = root_id;
        tree.flush().unwrap();

        let snap = tree.snapshot();
        assert!(matches!(
            snap.range_scan(EavtKey::one(10, 1), EavtKey::one(100, 1)),
            Err(MesoError::CorruptedData(_))
        ));
    }

    // Case C: Empty internal node (num_cells == 0) encountered on secondary subtree descent
    // and malformed non-child-ptr cell in internal node
    {
        let dir = CowAdvTestDir::new("corrupt_empty_internal");
        let mut tree = CowBTree::<EavtKey>::open(dir.path("eavt.idx")).unwrap();

        let leaf0_id = tree.allocate_page();
        let empty_internal_id = tree.allocate_page();
        let root_id = tree.allocate_page();

        let mut leaf0 = NodePage::<EavtKey>::zeroed();
        leaf0.header.page_type = PAGE_TYPE_NODE;
        leaf0.header.is_leaf = 1;
        leaf0.header.num_cells = 1;
        leaf0.keys[0] = EavtKey::one(10, 1);
        leaf0.values[0] = tree.encode_value(&Value::Int64(10)).unwrap();

        let mut empty_internal = NodePage::<EavtKey>::zeroed();
        empty_internal.header.page_type = PAGE_TYPE_NODE;
        empty_internal.header.is_leaf = 0;
        empty_internal.header.num_cells = 0;

        let mut root = NodePage::<EavtKey>::zeroed();
        root.header.page_type = PAGE_TYPE_NODE;
        root.header.is_leaf = 0;
        root.header.num_cells = 2;
        root.keys[0] = EavtKey::one(10, 1);
        root.values[0] = CellValue::child_ptr(leaf0_id);
        root.keys[1] = EavtKey::one(50, 1);
        root.values[1] = CellValue::child_ptr(empty_internal_id);

        tree.dirty_nodes.insert(leaf0_id, leaf0);
        tree.dirty_nodes.insert(empty_internal_id, empty_internal);
        tree.dirty_nodes.insert(root_id, root);
        tree.root_page_id = root_id;
        tree.flush().unwrap();

        let snap = tree.snapshot();
        assert!(matches!(
            snap.range_scan(EavtKey::one(10, 1), EavtKey::one(100, 1)),
            Err(MesoError::CorruptedData(_))
        ));

        // Corrupt root.values[0] with a non-child-pointer CellValue::unit()
        let mut bad_cell_root = root;
        bad_cell_root.values[0] = CellValue::unit();
        let bad_root_id = tree.allocate_page();
        tree.dirty_nodes.insert(bad_root_id, bad_cell_root);
        tree.root_page_id = bad_root_id;
        tree.flush().unwrap();

        let bad_snap = tree.snapshot();
        assert!(matches!(
            bad_snap.range_scan(EavtKey::one(10, 1), EavtKey::one(20, 1)),
            Err(MesoError::CorruptedData(_))
        ));
    }
}

#[test]
fn test_cow_zero_right_sibling_invariant_under_pseudo_random_churn() {
    let dir = CowAdvTestDir::new("lcg_fuzz_churn");
    let mut tree = CowBTree::<EavtKey>::open(dir.path("eavt.idx")).unwrap();
    let mut reference = std::collections::BTreeMap::<u64, i64>::new();

    let mut state = 0x9E37_79B9_7F4A_7C15u64;
    let mut next_rand = || -> u64 {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        state
    };

    for batch in 0..6 {
        for step in 0..800 {
            let e = (next_rand() % 2_500) + 1;
            let op = (next_rand() + batch + step) % 5;
            if op == 0 {
                tree.delete_key(EavtKey::one(e, 1)).unwrap();
                reference.remove(&e);
            } else {
                let val = (next_rand() % 1_000_000).cast_signed();
                tree.put_value(EavtKey::one(e, 1), &Value::Int64(val))
                    .unwrap();
                reference.insert(e, val);
            }
        }
        tree.flush().unwrap();
        adv_assert_all_right_siblings_zero(&tree, tree.root_page_id);
    }

    let snap = tree.snapshot();

    // Full scan parity
    let full = snap
        .range_scan(EavtKey::one(0, 0), EavtKey::one(u64::MAX, u32::MAX))
        .unwrap();
    assert_eq!(full.len(), reference.len());
    for ((k, cell), (&ref_e, &ref_v)) in full.iter().zip(reference.iter()) {
        assert_eq!(*k, EavtKey::one(ref_e, 1));
        assert_eq!(snap.decode_value(cell).unwrap(), Value::Int64(ref_v));
    }

    // 25 pseudo-random sub-range queries
    for _ in 0..25 {
        let a = (next_rand() % 2_700) + 1;
        let b = (next_rand() % 2_700) + 1;
        let (lo, hi) = if a <= b { (a, b) } else { (b, a) };

        let got = snap
            .range_scan(EavtKey::one(lo, 1), EavtKey::one(hi, 1))
            .unwrap();
        let expected: Vec<(u64, i64)> = reference.range(lo..=hi).map(|(&k, &v)| (k, v)).collect();

        assert_eq!(got.len(), expected.len());
        for ((k, cell), (exp_e, exp_v)) in got.iter().zip(expected.iter()) {
            assert_eq!(*k, EavtKey::one(*exp_e, 1));
            assert_eq!(snap.decode_value(cell).unwrap(), Value::Int64(*exp_v));
        }
    }
}

#[test]
fn test_cow_range_scan_multi_page_overflow_values_reopen_and_compaction() {
    let dir = CowAdvTestDir::new("overflow_reopen_compact");
    let idx_path = dir.path("eavt.idx");

    let make_blob = |seed: u64, len: usize| -> String {
        let ch = char::from(b'a' + ((seed % 26) as u8));
        let mut s = String::with_capacity(len);
        let _ = write!(s, "[hdr:{seed:06}]");
        while s.len() < len {
            s.push(ch);
        }
        s.truncate(len);
        s
    };

    let count = (NODE_CELLS * 3 + 11) as u64;
    {
        let mut tree = CowBTree::<EavtKey>::open(&idx_path).unwrap();
        for e in 1..=count {
            let payload = if e % 3 == 0 {
                // 10_000 bytes spans 3 OverflowPages (> 2 * OVERFLOW_DATA_CAP)
                make_blob(e, 10_000)
            } else {
                make_blob(e, 12)
            };
            tree.put_value(EavtKey::one(e, 1), &Value::String(payload))
                .unwrap();
        }
        tree.flush().unwrap();

        // Overwrite every 6th key with a new multi-page overflow string & delete multiples of 5
        for e in 1..=count {
            if e % 5 == 0 {
                tree.delete_key(EavtKey::one(e, 1)).unwrap();
            } else if e % 6 == 0 {
                tree.put_value(
                    EavtKey::one(e, 1),
                    &Value::String(make_blob(e + 10_000, 11_500)),
                )
                .unwrap();
            }
        }
        tree.flush().unwrap();
    }

    // Reopen cold from disk and verify multi-leaf range scan + overflow chain decoding
    let mut reopened = CowBTree::<EavtKey>::open(&idx_path).unwrap();
    adv_assert_all_right_siblings_zero(&reopened, reopened.root_page_id);
    {
        let snap = reopened.snapshot();
        let rows = snap
            .range_scan(EavtKey::one(1, 1), EavtKey::one(count, 1))
            .unwrap();

        let mut expected_count = 0usize;
        for e in 1..=count {
            if e % 5 != 0 {
                expected_count += 1;
            }
        }
        assert_eq!(rows.len(), expected_count);

        for (k, cell) in &rows {
            let e = k.e;
            assert_ne!(e % 5, 0);
            let expected_str = if e % 6 == 0 {
                make_blob(e + 10_000, 11_500)
            } else if e % 3 == 0 {
                make_blob(e, 10_000)
            } else {
                make_blob(e, 12)
            };
            assert_eq!(
                snap.decode_value(cell).unwrap(),
                Value::String(expected_str)
            );
        }
    }

    // Compact keeping only even keys (exercises compact_file_filtered -> BTreeSnapshot::range_scan)
    let min_k = EavtKey {
        e: 0,
        a: 0,
        _pad: 0,
        v_hi: 0,
        v_lo: 0,
    };
    let max_k = EavtKey {
        e: u64::MAX,
        a: u32::MAX,
        _pad: 0,
        v_hi: u64::MAX,
        v_lo: u64::MAX,
    };
    reopened
        .compact_file_filtered(&idx_path, min_k, max_k, |k, _| k.e % 2 == 0)
        .unwrap();
    adv_assert_all_right_siblings_zero(&reopened, reopened.root_page_id);

    let post_snap = reopened.snapshot();
    let post_rows = post_snap.range_scan(min_k, max_k).unwrap();
    for (k, _) in &post_rows {
        assert_eq!(k.e % 2, 0);
        assert_ne!(k.e % 5, 0);
    }
}

#[test]
fn test_cow_range_scan_exact_separator_off_by_one_matrix() {
    let dir = CowAdvTestDir::new("separator_matrix");
    let mut tree = CowBTree::<EavtKey>::open(dir.path("eavt.idx")).unwrap();

    let count = (NODE_CELLS * 4 + 10) as u64;
    for i in 1..=count {
        let e = i * 10;
        tree.put_value(EavtKey::one(e, 1), &Value::Int64(e.cast_signed()))
            .unwrap();
    }
    tree.flush().unwrap();

    let mut leaves = Vec::new();
    adv_collect_leaf_bounds(&tree, tree.root_page_id, &mut leaves);
    assert!(leaves.len() >= 4);

    let snap = tree.snapshot();

    for pair in leaves.windows(2) {
        let left_max = pair[0].1.e;
        let right_min = pair[1].0.e;
        assert_eq!(left_max + 10, right_min);

        // 1. [left_max, left_max] -> [left_max]
        let r1 = snap
            .range_scan(EavtKey::one(left_max, 1), EavtKey::one(left_max, 1))
            .unwrap();
        assert_eq!(r1.len(), 1);
        assert_eq!(r1[0].0.e, left_max);

        // 2. [right_min, right_min] -> [right_min]
        let r2 = snap
            .range_scan(EavtKey::one(right_min, 1), EavtKey::one(right_min, 1))
            .unwrap();
        assert_eq!(r2.len(), 1);
        assert_eq!(r2[0].0.e, right_min);

        // 3. [left_max, right_min] -> [left_max, right_min]
        let r3 = snap
            .range_scan(EavtKey::one(left_max, 1), EavtKey::one(right_min, 1))
            .unwrap();
        let r3_e: Vec<u64> = r3.iter().map(|(k, _)| k.e).collect();
        assert_eq!(r3_e, vec![left_max, right_min]);

        // 4. [left_max + 1, right_min - 1] -> []
        let r4 = snap
            .range_scan(
                EavtKey::one(left_max + 1, 1),
                EavtKey::one(right_min - 1, 1),
            )
            .unwrap();
        assert!(r4.is_empty());

        // 5. [left_max + 1, right_min] -> [right_min]
        let r5 = snap
            .range_scan(EavtKey::one(left_max + 1, 1), EavtKey::one(right_min, 1))
            .unwrap();
        assert_eq!(r5.len(), 1);
        assert_eq!(r5[0].0.e, right_min);

        // 6. [left_max, right_min - 1] -> [left_max]
        let r6 = snap
            .range_scan(EavtKey::one(left_max, 1), EavtKey::one(right_min - 1, 1))
            .unwrap();
        assert_eq!(r6.len(), 1);
        assert_eq!(r6[0].0.e, left_max);
    }
}

#[test]
fn test_cow_eavt_cardinality_many_spanning_multiple_leaves() {
    let dir = CowAdvTestDir::new("eavt_many_multi_leaf");
    let mut idx = EavtIndex::open(dir.path("eavt.idx")).unwrap();

    // Flank entity 42 with entities 41 and 43
    idx.put_many(41, 7, &Value::Int64(-1)).unwrap();
    idx.put_many(43, 7, &Value::Int64(999_999)).unwrap();

    let total_tags = i64::try_from(NODE_CELLS * 3 + 9).unwrap();
    for v in 0..total_tags {
        idx.put_many(42, 7, &Value::Int64(v)).unwrap();
        if v % 70 == 0 {
            idx.flush().unwrap();
        }
    }
    idx.flush().unwrap();

    // Retract every 4th value from entity 42 across leaves and flush
    let mut expected_count = 0usize;
    for v in 0..total_tags {
        if v % 4 == 0 {
            idx.delete_many(42, 7, &Value::Int64(v)).unwrap();
        } else {
            expected_count += 1;
        }
    }
    idx.flush().unwrap();

    let snap = idx.snapshot();
    let mut vals = snap.get_many(42, 7).unwrap();
    assert_eq!(vals.len(), expected_count);

    let mut ints: Vec<i64> = vals
        .drain(..)
        .map(|v| match v {
            Value::Int64(n) => n,
            other => panic!("unexpected value {other:?}"),
        })
        .collect();
    ints.sort_unstable();
    let expected_ints: Vec<i64> = (0..total_tags).filter(|v| v % 4 != 0).collect();
    assert_eq!(ints, expected_ints);

    // Adjacent entities must not leak into entity 42's scan
    assert_eq!(snap.get_many(41, 7).unwrap(), vec![Value::Int64(-1)]);
    assert_eq!(snap.get_many(43, 7).unwrap(), vec![Value::Int64(999_999)]);
    assert_eq!(snap.max_entity_id().unwrap(), Some(43));
}

#[test]
fn test_cow_avet_negative_to_positive_sort_and_hash_collisions_across_splits() {
    let dir = CowAdvTestDir::new("avet_splits");
    let mut idx = AvetIndex::open(dir.path("avet.idx")).unwrap();

    // 1. Signed range values (-150..=150) across flushes
    for n in -150..=150i64 {
        let e = (n + 1_000).cast_unsigned();
        idx.put(3, &Value::Int64(n), e, true).unwrap();
    }
    idx.flush().unwrap();

    // 2. Duplicate value shared by (NODE_CELLS * 2 + 20) entities, spanning multiple leaves
    let shared_val = Value::String("duplicate-indexed-value".to_string());
    let dup_count = (NODE_CELLS * 2 + 20) as u64;
    for offset in 1..=dup_count {
        idx.put(9, &shared_val, 10_000 + offset, true).unwrap();
    }
    idx.flush().unwrap();

    // Retract 10 duplicate entities in a subsequent COW generation
    for offset in 1..=10u64 {
        idx.put(9, &shared_val, 10_000 + offset, false).unwrap();
    }
    idx.flush().unwrap();

    let snap = idx.snapshot();

    // Signed sub-range [-25..=25] -> 51 entities in strict value order
    let min_sort = encode_value_sort_key(&Value::Int64(-25));
    let max_sort = encode_value_sort_key(&Value::Int64(25));
    let ranged = snap.range_scan_values(3, min_sort, max_sort).unwrap();
    let ranged_vals: Vec<i64> = ranged
        .into_iter()
        .map(|(_, v)| match v {
            Value::Int64(n) => n,
            other => panic!("unexpected value {other:?}"),
        })
        .collect();
    let expected_ranged: Vec<i64> = (-25..=25).collect();
    assert_eq!(ranged_vals, expected_ranged);

    // Exact lookup across multi-leaf duplicate bucket
    let exact_entities = snap.get_exact(9, &shared_val).unwrap();
    let expected_entities: Vec<u64> = (11..=dup_count).map(|o| 10_000 + o).collect();
    assert_eq!(exact_entities, expected_entities);
}

#[test]
fn test_cow_vaet_unit_cells_reverse_refs_and_entity_eviction() {
    let dir = CowAdvTestDir::new("vaet_splits_evict");
    let vaet_path = dir.path("vaet.idx");
    let mut idx = VaetIndex::open(&vaet_path).unwrap();

    let ref_count = (NODE_CELLS * 3 + 7) as u64;
    for src in 1..=ref_count {
        let attr = if src % 2 == 0 { 10 } else { 20 };
        idx.put(500, attr, src, true).unwrap();
    }
    // Also add an edge where entity 500 is the source pointing to target 600
    idx.put(600, 10, 500, true).unwrap();
    idx.put(600, 10, 777, true).unwrap();
    idx.flush().unwrap();

    // Retract multiples of 3 pointing to 500
    for src in (3..=ref_count).step_by(3) {
        let attr = if src % 2 == 0 { 10 } else { 20 };
        idx.put(500, attr, src, false).unwrap();
    }
    idx.flush().unwrap();

    let snap = idx.snapshot();
    let attr10_sources = snap.get_reverse_refs(500, 10).unwrap();
    let expected_attr10: Vec<u64> = (1..=ref_count)
        .filter(|s| s % 2 == 0 && s % 3 != 0)
        .collect();
    assert_eq!(attr10_sources, expected_attr10);

    let all_500 = snap.get_all_reverse_refs(500).unwrap();
    let expected_total = (1..=ref_count).filter(|s| s % 3 != 0).count();
    assert_eq!(all_500.len(), expected_total);

    // Evict entity 500 (removes both target_e == 500 and source_e == 500 via range_scan compaction)
    idx.evict_entity(&vaet_path, 500).unwrap();
    adv_assert_all_right_siblings_zero(&idx.core, idx.core.root_page_id);

    let post_snap = idx.snapshot();
    assert!(post_snap.get_all_reverse_refs(500).unwrap().is_empty());
    assert_eq!(post_snap.get_reverse_refs(600, 10).unwrap(), vec![777]);
}

#[test]
fn test_last_live_key_single_leaf_multi_level_and_tombstoned_rightmost() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("last_live_key_cases.idx");
    let mut idx = EavtIndex::open(&path).unwrap();

    // 1. Empty tree
    assert_eq!(idx.snapshot().core.last_live_key().unwrap(), None);
    assert_eq!(idx.snapshot().max_entity_id().unwrap(), None);

    // 2. Single leaf with live keys & trailing tombstones
    for e in 1..=10u64 {
        idx.put_one(e, 1, &Value::Int64(e.cast_signed())).unwrap();
    }
    idx.flush().unwrap();
    assert_eq!(
        idx.snapshot().core.last_live_key().unwrap(),
        Some(EavtKey::one(10, 1))
    );
    assert_eq!(idx.snapshot().max_entity_id().unwrap(), Some(10));

    for e in 8..=10u64 {
        idx.delete_one(e, 1).unwrap();
    }
    idx.flush().unwrap();
    assert_eq!(
        idx.snapshot().core.last_live_key().unwrap(),
        Some(EavtKey::one(7, 1))
    );
    assert_eq!(idx.snapshot().max_entity_id().unwrap(), Some(7));

    // 3. Multi-level tree (forces >= 3 levels / multiple internal splits)
    let total = (NODE_CELLS * NODE_CELLS + 25) as u64;
    for e in 1..=total {
        idx.put_one(e, 1, &Value::Int64(e.cast_signed())).unwrap();
    }
    idx.flush().unwrap();
    assert_eq!(
        idx.snapshot().core.last_live_key().unwrap(),
        Some(EavtKey::one(total, 1))
    );
    assert_eq!(idx.snapshot().max_entity_id().unwrap(), Some(total));

    // Partially tombstone the rightmost leaf (keep total - 5 live)
    for e in (total - 4)..=total {
        idx.delete_one(e, 1).unwrap();
    }
    idx.flush().unwrap();
    assert_eq!(
        idx.snapshot().core.last_live_key().unwrap(),
        Some(EavtKey::one(total - 5, 1))
    );
    assert_eq!(idx.snapshot().max_entity_id().unwrap(), Some(total - 5));

    // Fully tombstone the rightmost several leaves so backtracking crosses internal-node boundaries
    let cutoff = total - (NODE_CELLS as u64) * 3;
    for e in (cutoff + 1)..=total {
        idx.delete_one(e, 1).unwrap();
    }
    idx.flush().unwrap();
    assert_eq!(
        idx.snapshot().core.last_live_key().unwrap(),
        Some(EavtKey::one(cutoff, 1))
    );
    assert_eq!(idx.snapshot().max_entity_id().unwrap(), Some(cutoff));
}

#[test]
fn test_clean_cow_btree_flush_does_not_increment_tx_gen() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("clean_flush_tx_gen.idx");
    let mut tree = CowBTree::<EavtKey>::open(&path).unwrap();

    // Genesis bootstrap sets tx_gen = 1; flushing with no dirty state must be a no-op
    assert_eq!(tree.tx_gen, 1);
    let initial_next_page = tree.write_pager.next_page_id;
    tree.flush().unwrap();
    assert_eq!(tree.tx_gen, 1);
    assert_eq!(tree.write_pager.next_page_id, initial_next_page);

    // Dirty write + flush increments tx_gen once
    tree.put_value(EavtKey::one(1, 1), &Value::Int64(42))
        .unwrap();
    tree.flush().unwrap();
    assert_eq!(tree.tx_gen, 2);
    let post_write_next_page = tree.write_pager.next_page_id;

    // Subsequent clean flushes must NOT increment tx_gen or allocate pages
    tree.flush().unwrap();
    tree.flush().unwrap();
    assert_eq!(tree.tx_gen, 2);
    assert_eq!(tree.write_pager.next_page_id, post_write_next_page);

    // Reopen and flush cleanly -> tx_gen stays 2
    drop(tree);
    let mut reopened = CowBTree::<EavtKey>::open(&path).unwrap();
    assert_eq!(reopened.tx_gen, 2);
    reopened.flush().unwrap();
    assert_eq!(reopened.tx_gen, 2);
}

#[test]
fn test_for_each_range_early_stop_and_typed_visitors() {
    let dir = tempdir().unwrap();
    let eavt_path = dir.path().join("visitor_eavt.idx");
    let aevt_path = dir.path().join("visitor_aevt.idx");

    let mut eavt = EavtIndex::open(&eavt_path).unwrap();
    let mut aevt = AevtIndex::open(&aevt_path).unwrap();

    // Populate across multiple leaves with two attributes per entity
    let count = (NODE_CELLS * 3) as u64;
    for e in 1..=count {
        let v1 = Value::Int64(e.cast_signed());
        let v2 = Value::String(format!("name_{e}"));
        eavt.put_one(e, 1, &v1).unwrap();
        eavt.put_one(e, 2, &v2).unwrap();
        aevt.put_one(1, e, &v1).unwrap();
        aevt.put_one(2, e, &v2).unwrap();
    }
    eavt.flush().unwrap();
    aevt.flush().unwrap();

    let eavt_snap = eavt.snapshot();
    let aevt_snap = aevt.snapshot();

    // 1. EavtSnapshot::get_one_cell
    let cell = eavt_snap.get_one_cell(42, 1).unwrap().unwrap();
    assert_eq!(
        eavt_snap.core.decode_value(&cell).unwrap(),
        Value::Int64(42)
    );
    assert!(eavt_snap.get_one_cell(999_999, 1).unwrap().is_none());

    // 2. BTreeSnapshot::for_each_range early-stop on Ok(false)
    let mut seen_early = Vec::new();
    eavt_snap
        .core
        .for_each_range(EavtKey::one(10, 1), EavtKey::one(count, 2), |k, _| {
            seen_early.push((k.e, k.a));
            Ok(seen_early.len() < 5)
        })
        .unwrap();
    assert_eq!(
        seen_early,
        vec![(10, 1), (10, 2), (11, 1), (11, 2), (12, 1)]
    );

    // 3. EavtSnapshot::for_each_entity_range filters out non-matching attributes cleanly
    let mut range_attr2 = Vec::new();
    eavt_snap
        .for_each_entity_range(20, 25, 2, |e, cell| {
            range_attr2.push((e, eavt_snap.core.decode_value(cell)?));
            Ok(true)
        })
        .unwrap();
    assert_eq!(
        range_attr2,
        (20..=25)
            .map(|e| (e, Value::String(format!("name_{e}"))))
            .collect::<Vec<_>>()
    );

    // 4. AevtSnapshot::for_each_attr streams all entities for attr 1 and respects early-stop
    let mut aevt_entities = Vec::new();
    aevt_snap
        .for_each_attr(1, |e, _| {
            aevt_entities.push(e);
            Ok(aevt_entities.len() < 10)
        })
        .unwrap();
    assert_eq!(aevt_entities, (1..=10).collect::<Vec<_>>());
}

#[test]
fn test_metapage_and_freelist_page_decode_across_all_unaligned_offsets() {
    let mut meta = MetaPage::zeroed();
    meta.magic = BTREE_MAGIC;
    meta.version = BTREE_VERSION;
    meta.tx_gen = 42;
    meta.root_page_id = 2;
    meta.next_page_id = 5000;
    meta.inline_free_count = 3;
    meta.freelist_chain_head = 4999;
    meta.inline_free[0] = 10;
    meta.inline_free[1] = 20;
    meta.inline_free[2] = 30;
    let meta_bytes = bytemuck::bytes_of_mut(&mut meta);
    let meta_crc = crate::page::compute_page_crc(meta_bytes);
    meta_bytes[0..4].copy_from_slice(&meta_crc.to_le_bytes());

    let mut fl = FreeListPage::zeroed();
    fl.page_type = PAGE_TYPE_FREELIST;
    fl.next_page_id = 4998;
    fl.count = 4;
    fl.pages[0] = 100;
    fl.pages[1] = 200;
    fl.pages[2] = 300;
    fl.pages[3] = 400;
    let fl_bytes = bytemuck::bytes_of_mut(&mut fl);
    let fl_crc = crate::page::compute_page_crc(fl_bytes);
    fl_bytes[0..4].copy_from_slice(&fl_crc.to_le_bytes());

    let mut backing = vec![0u8; PAGE_SIZE + 64];

    // Exercise every byte alignment residue 0..64 (covering odd, % 8 != 0, and % 64 != 0 pointers)
    for offset in 0..64 {
        let slice = &mut backing[offset..offset + PAGE_SIZE];

        slice.copy_from_slice(bytemuck::bytes_of(&meta));
        let decoded_meta = parse_valid_metapage(slice).unwrap();
        assert_eq!(decoded_meta.tx_gen, 42);
        assert_eq!(decoded_meta.root_page_id, 2);
        assert_eq!(decoded_meta.next_page_id, 5000);
        assert_eq!(decoded_meta.freelist_chain_head, 4999);
        assert_eq!(&decoded_meta.inline_free[..3], &[10, 20, 30]);

        slice.copy_from_slice(bytemuck::bytes_of(&fl));
        let decoded_fl = parse_valid_freelist_page(4999, slice).unwrap();
        assert_eq!(decoded_fl.page_type, PAGE_TYPE_FREELIST);
        assert_eq!(decoded_fl.next_page_id, 4998);
        assert_eq!(decoded_fl.count, 4);
        assert_eq!(&decoded_fl.pages[..4], &[100, 200, 300, 400]);
    }
}

#[test]
fn test_freelist_page_chain_spill_reopen_reuse_and_exact_1015_boundary() {
    let dir = tempdir().unwrap();

    // Part A: Exact METAPAGE_INLINE_FREE_CAP + 1 (1015) free-page boundary conservation
    {
        let boundary_path = dir.path().join("freelist_1015_boundary.idx");
        let mut tree = CowBTree::<EavtKey>::open(&boundary_path).unwrap();
        let exact_boundary_count = METAPAGE_INLINE_FREE_CAP + 1;

        let mut allocated = Vec::with_capacity(exact_boundary_count);
        for _ in 0..exact_boundary_count {
            allocated.push(tree.allocate_page());
        }
        tree.pending_free.extend(allocated);
        tree.flush().unwrap();

        assert_eq!(tree.last_freelist_chain.len(), 1);
        assert_eq!(
            tree.free_pages.len() + tree.last_freelist_chain.len(),
            exact_boundary_count
        );
        let expected_next = tree.write_pager.next_page_id;
        drop(tree);

        let reopened = CowBTree::<EavtKey>::open(&boundary_path).unwrap();
        assert_eq!(reopened.last_freelist_chain.len(), 1);
        assert_eq!(
            reopened.free_pages.len() + reopened.last_freelist_chain.len(),
            exact_boundary_count
        );
        assert_eq!(reopened.write_pager.next_page_id, expected_next);
    }

    // Part B: Multi-page FreeListPage chain (> 2,034 free pages), cold reopen, and flat steady state
    let path = dir.path().join("freelist_multi_chain.idx");
    let entity_count = 200u64;
    // 45,000 bytes -> ceil(45_000 / 4_080) = 12 OverflowPages per entity (~2,400 overflow pages/gen)
    let blob_tail = "M".repeat(45_000);

    {
        let mut idx = EavtIndex::open(&path).unwrap();
        for e in 1..=entity_count {
            idx.put_one(e, 1, &Value::String(format!("g0_{e:04}_{blob_tail}")))
                .unwrap();
        }
        idx.flush().unwrap();

        // Overwrite every entity so > 2,400 pages spill across >= 2 chained FreeListPages
        for e in 1..=entity_count {
            idx.put_one(e, 1, &Value::String(format!("g1_{e:04}_{blob_tail}")))
                .unwrap();
        }
        idx.flush().unwrap();

        assert!(
            idx.core.last_freelist_chain.len() >= 2,
            "Expected >= 2 chained FreeListPages, got {}",
            idx.core.last_freelist_chain.len()
        );
        assert!(
            idx.core.free_pages.len() + idx.core.last_freelist_chain.len()
                > METAPAGE_INLINE_FREE_CAP + FREELIST_PAGE_CAP
        );
    }

    // Cold reopen #1 (exercising multi-page FreeListPage chain decoding)
    let mut reopened = EavtIndex::open(&path).unwrap();
    assert!(reopened.core.last_freelist_chain.len() >= 2);
    let pre_churn_total_free =
        reopened.core.free_pages.len() + reopened.core.last_freelist_chain.len();
    assert!(pre_churn_total_free > METAPAGE_INLINE_FREE_CAP + FREELIST_PAGE_CAP);

    {
        let snap = reopened.snapshot();
        for e in [1u64, 73, 144, 200] {
            assert_eq!(
                snap.get_one(e, 1).unwrap(),
                Some(Value::String(format!("g1_{e:04}_{blob_tail}")))
            );
        }
    }

    // Warm-up round establishes full two-generation working set including rotated chain containers
    for e in 1..=entity_count {
        reopened
            .put_one(e, 1, &Value::String(format!("g2_{e:04}_{blob_tail}")))
            .unwrap();
    }
    reopened.flush().unwrap();
    let steady_next_page_id = reopened.core.write_pager.next_page_id;

    // 4 consecutive full overwrite + flush cycles must not leak FreeListPage container pages
    for round in 3..=6u64 {
        for e in 1..=entity_count {
            reopened
                .put_one(e, 1, &Value::String(format!("g{round}_{e:04}_{blob_tail}")))
                .unwrap();
        }
        reopened.flush().unwrap();
    }
    assert_eq!(
        reopened.core.write_pager.next_page_id, steady_next_page_id,
        "Multi-flush FreeListPage rotation must maintain flat steady-state next_page_id"
    );
    drop(reopened);

    // Cold reopen #2 after exercising loaded FreeListPages
    let final_idx = EavtIndex::open(&path).unwrap();
    let final_snap = final_idx.snapshot();
    for e in 1..=entity_count {
        assert_eq!(
            final_snap.get_one(e, 1).unwrap(),
            Some(Value::String(format!("g6_{e:04}_{blob_tail}")))
        );
    }
}

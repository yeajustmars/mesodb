// mesodb-core/src/btree_tests.rs

use super::*;
use crate::page::{encode_bytes_prefix, encode_decimal_sort_key, encode_i64};
use std::{
    collections::BTreeSet,
    fs::OpenOptions,
    io::{Read, Seek, SeekFrom, Write},
    mem::size_of,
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
        idx.put_one(e, 1, &Value::Int64(e as i64)).unwrap();
    }
    for e in 1001..=1015 {
        idx.put_one(e, 2, &Value::String(format!("init_{}_{}", e, base_large)))
            .unwrap();
    }
    idx.flush().unwrap();

    // Pin a snapshot at initial state to verify snapshot isolation
    let pinned_snap = idx.snapshot();

    // Overwrite while `pinned_snap` is alive -> pages from the initial generation MUST NOT be reused yet
    for e in 1..=80 {
        idx.put_one(e, 1, &Value::Int64((e as i64) + 10_000))
            .unwrap();
    }
    for e in 1001..=1015 {
        idx.put_one(
            e,
            2,
            &Value::String(format!("pinned_round_{}_{}", e, base_large)),
        )
        .unwrap();
    }
    idx.flush().unwrap();

    assert_eq!(pinned_snap.get_one(40, 1).unwrap(), Some(Value::Int64(40)));
    assert_eq!(
        pinned_snap.get_one(1005, 2).unwrap(),
        Some(Value::String(format!("init_1005_{}", base_large)))
    );

    // Drop the pinned snapshot so retired generations become eligible for reclamation
    drop(pinned_snap);

    // Warm-up round 0 establishes the two-generation shadow working set
    for e in 1..=80 {
        idx.put_one(e, 1, &Value::Int64(e as i64)).unwrap();
    }
    for e in 1001..=1015 {
        idx.put_one(e, 2, &Value::String(format!("r0_{}_{}", e, base_large)))
            .unwrap();
    }
    idx.flush().unwrap();
    let steady_state_next_page_id = idx.core.write_pager.next_page_id;

    // Run 25 full overwrite + flush cycles across both inline and overflow records
    for round in 1..=25 {
        for e in 1..=80 {
            idx.put_one(e, 1, &Value::Int64((round * 1_000 + e) as i64))
                .unwrap();
        }
        for e in 1001..=1015 {
            idx.put_one(
                e,
                2,
                &Value::String(format!("r{:02}_{}_{}", round, e, base_large)),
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
        Some(Value::String(format!("r25_1010_{}", base_large)))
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
        idx.put_one(e, 1, &Value::Int64(e as i64)).unwrap();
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
        idx.put_one(e, 1, &Value::Int64(e as i64)).unwrap();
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

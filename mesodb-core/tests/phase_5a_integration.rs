// mesodb-core/tests/phase_5a_integration.rs

use mesodb_core::{
    config::Config,
    db::{AttributeDefinition, AttributeSpec, MesoDb, QueryOptions},
    edn::{parse_transaction, parse_transaction_ops},
    error::MesoError,
    schema::{Cardinality, SchemaMap, UniqueMode, ValueType},
    transactor::{EntityRef, Fact, MIN_AUTO_ENTITY_ID, TxOp, TxValue},
    types::Value,
    wal::{Wal, WalEntry},
};
use std::collections::BTreeSet;
use tempfile::tempdir;

async fn init_schema(db: &MesoDb) {
    db.transact_schema_full(vec![
        AttributeSpec::new(":user/name", ValueType::String),
        AttributeSpec::new(":user/email", ValueType::String).unique(UniqueMode::Identity),
        AttributeSpec::new(":user/ssn", ValueType::String).unique(UniqueMode::Value),
        AttributeSpec::new(":user/status", ValueType::String),
        AttributeSpec::new(":user/address", ValueType::Ref).is_component(true),
        AttributeSpec::new(":address/city", ValueType::String),
        AttributeSpec::new(":address/detail", ValueType::Ref).is_component(true),
        AttributeSpec::new(":detail/note", ValueType::String),
        AttributeSpec::new(":user/friend", ValueType::Ref),
        AttributeSpec::new(":user/tag", ValueType::String).cardinality(Cardinality::Many),
        AttributeSpec::new(":user/item", ValueType::Ref)
            .cardinality(Cardinality::Many)
            .is_component(true),
        AttributeSpec::new(":item/sku", ValueType::String),
        AttributeSpec::new(":price/amount", ValueType::Int64),
    ])
    .await
    .unwrap();
}

// =========================================================================
// 1. TempIDs, Anonymous Maps, Nested Maps & Sets of Nested Maps
// =========================================================================

#[tokio::test]
async fn test_blackbox_tempids_and_nested_maps() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("wal");

    let (alice_id, bob_id) = {
        let db = MesoDb::open(&wal_path, SchemaMap::new(), Config::default()).unwrap();
        init_schema(&db).await;

        let report = db
            .transact_edn(
                r#"[
                    {:db/id "alice"
                     :user/name "Alice"
                     :user/email "alice@phx.dev"
                     :user/address {:address/city "Phoenix"}
                     :user/item #{{:item/sku "ITEM-A"} {:item/sku "ITEM-B"}}}
                    {:db/id -1
                     :user/name "Bob"
                     :user/friend "alice"}
                    {:user/name "AnonUser"}
                ]"#,
            )
            .await
            .unwrap();

        let alice_id = *report.tempids.get("alice").expect("alice tempid mapped");
        let bob_id = *report.tempids.get("-1").expect("-1 tempid mapped");
        assert_ne!(alice_id, bob_id);
        assert!(alice_id >= MIN_AUTO_ENTITY_ID);
        assert!(bob_id >= MIN_AUTO_ENTITY_ID);

        // Multi-hop query: Bob -> Alice -> Address -> "Phoenix"
        let city_rows = db
            .query_native(
                r#"[:find ?city
                    :where [?b :user/name "Bob"]
                           [?b :user/friend ?a]
                           [?a :user/address ?addr]
                           [?addr :address/city ?city]]"#,
            )
            .await
            .unwrap();
        assert_eq!(city_rows.len(), 1);
        assert_eq!(
            city_rows[0].get("city"),
            Some(&Value::String("Phoenix".into()))
        );

        // Set of nested maps under :user/item
        let sku_rows = db
            .query_native(
                r#"[:find ?sku
                    :where [?a :user/name "Alice"]
                           [?a :user/item ?item]
                           [?item :item/sku ?sku]]"#,
            )
            .await
            .unwrap();
        let skus: BTreeSet<String> = sku_rows
            .into_iter()
            .filter_map(|r| match r.get("sku") {
                Some(Value::String(s)) => Some(s.clone()),
                _ => None,
            })
            .collect();
        assert_eq!(
            skus,
            BTreeSet::from(["ITEM-A".to_string(), "ITEM-B".to_string()])
        );

        // Anonymous entity map without :db/id was materialized
        let anon_rows = db
            .query_native(r#"[:find ?e :where [?e :user/name "AnonUser"]]"#)
            .await
            .unwrap();
        assert_eq!(anon_rows.len(), 1);

        db.flush().await.unwrap();
        db.shutdown().await.unwrap();
        (alice_id, bob_id)
    };

    // Reopen with empty SchemaMap to verify schema + allocator + linked graph durability
    let reopened = MesoDb::open(&wal_path, SchemaMap::new(), Config::default()).unwrap();
    assert!(reopened.world_view().next_entity_id > alice_id.max(bob_id));

    let next_rep = reopened
        .transact_edn(r#"[{:db/id "carol" :user/name "Carol"}]"#)
        .await
        .unwrap();
    let carol_id = next_rep.tempids["carol"];
    assert!(carol_id > alice_id && carol_id > bob_id);

    let persisted = reopened
        .query_native(
            r#"[:find ?city
                :where [?a :user/email "alice@phx.dev"]
                       [?a :user/address ?addr]
                       [?addr :address/city ?city]]"#,
        )
        .await
        .unwrap();
    assert_eq!(persisted.len(), 1);
    assert_eq!(
        persisted[0].get("city"),
        Some(&Value::String("Phoenix".into()))
    );

    reopened.shutdown().await.unwrap();
}

// =========================================================================
// 2. Lookup Refs & :db.unique/identity Upserts vs UniqueMode::Value
// =========================================================================

#[tokio::test]
async fn test_blackbox_lookup_refs_and_identity_upserts() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("wal");

    let alice_id = {
        let db = MesoDb::open(&wal_path, SchemaMap::new(), Config::default()).unwrap();
        init_schema(&db).await;

        let r1 = db
            .transact_edn(
                r#"[
                    {:db/id "a" :user/email "a@b.com" :user/ssn "111-11-1111" :user/name "Alice"}
                    {:db/id "b" :user/email "b@b.com" :user/name "Bob"}
                ]"#,
            )
            .await
            .unwrap();
        let alice_id = r1.tempids["a"];

        // Flush to disk so subsequent upserts & lookup refs exercise persisted AVET
        db.flush().await.unwrap();

        // Upsert via TempID on :db.unique/identity (:user/email) updates Alice in place
        let r2 = db
            .transact_edn(
                r#"[
                    {:db/id "upsert_a" :user/email "a@b.com" :user/name "Alice-Updated"}
                    [:db/add [:user/email "b@b.com"] :user/friend [:user/email "a@b.com"]]
                ]"#,
            )
            .await
            .unwrap();
        assert_eq!(r2.tempids["upsert_a"], alice_id);

        let users = db
            .query_native(r#"[:find ?e ?n :where [?e :user/email "a@b.com"] [?e :user/name ?n]]"#)
            .await
            .unwrap();
        assert_eq!(users.len(), 1);
        assert_eq!(users[0].get("e"), Some(&Value::Ref(alice_id)));
        assert_eq!(
            users[0].get("n"),
            Some(&Value::String("Alice-Updated".into()))
        );

        // Verify lookup ref in Value position linked Bob -> Alice
        let friend_rows = db
            .query_native(
                r#"[:find ?fn
                    :where [?b :user/email "b@b.com"]
                           [?b :user/friend ?f]
                           [?f :user/name ?fn]]"#,
            )
            .await
            .unwrap();
        assert_eq!(friend_rows.len(), 1);
        assert_eq!(
            friend_rows[0].get("fn"),
            Some(&Value::String("Alice-Updated".into()))
        );

        // UniqueMode::Value (:user/ssn) MUST error on conflict instead of upserting
        let ssn_conflict = db
            .transact_edn(r#"[{:db/id "clone" :user/ssn "111-11-1111" :user/name "Impostor"}]"#)
            .await;
        assert!(matches!(
            ssn_conflict,
            Err(MesoError::UniqueConstraintViolation { owner, .. }) if owner == alice_id
        ));

        // Lookup ref against non-unique attribute or missing value fails cleanly
        assert!(matches!(
            db.transact_edn(r#"[[:db/add [:user/name "Bob"] :user/status "x"]]"#)
                .await,
            Err(MesoError::InvalidQuery(_))
        ));
        assert!(matches!(
            db.transact_edn(r#"[[:db/add [:user/email "missing@b.com"] :user/status "x"]]"#)
                .await,
            Err(MesoError::InvalidQuery(_))
        ));

        db.shutdown().await.unwrap();
        alice_id
    };

    // Reopen after checkpoint and verify upsert still resolves existing entity from disk
    let reopened = MesoDb::open(&wal_path, SchemaMap::new(), Config::default()).unwrap();
    let r3 = reopened
        .transact_edn(r#"[{:db/id "reopen_upsert" :user/email "a@b.com" :user/status "active"}]"#)
        .await
        .unwrap();
    assert_eq!(r3.tempids["reopen_upsert"], alice_id);

    let status = reopened
        .query_native(r#"[:find ?s :where [?e :user/email "a@b.com"] [?e :user/status ?s]]"#)
        .await
        .unwrap();
    assert_eq!(status.len(), 1);
    assert_eq!(status[0].get("s"), Some(&Value::String("active".into())));

    reopened.shutdown().await.unwrap();
}

// =========================================================================
// 3. EDN [:db/cas] & Cascading [:db/retractEntity] + VAET Cleanup
// =========================================================================

#[tokio::test]
async fn test_blackbox_cas_and_cascading_retract_entity() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("wal");
    let db = MesoDb::open(&wal_path, SchemaMap::new(), Config::default()).unwrap();
    init_schema(&db).await;

    let r1 = db
        .transact_edn(
            r#"[
                {:db/id "alice"
                 :user/email "alice@cas.io"
                 :user/name "Alice"
                 :user/address {:db/id "addr"
                                :address/city "Tempe"
                                :address/detail {:db/id "det" :detail/note "Apt 4B"}}
                 :user/friend "buddy"}
                {:db/id "buddy"
                 :user/name "Buddy"}
                {:db/id "follower"
                 :user/name "Follower"
                 :user/friend "alice"}
            ]"#,
        )
        .await
        .unwrap();
    let alice_id = r1.tempids["alice"];
    let addr_id = r1.tempids["addr"];
    let det_id = r1.tempids["det"];
    let buddy_id = r1.tempids["buddy"];
    let follower_id = r1.tempids["follower"];

    // CAS from nil -> "init" -> "next"
    db.transact_edn(r#"[[:db/cas [:user/email "alice@cas.io"] :user/status nil "init"]]"#)
        .await
        .unwrap();
    db.transact_edn(r#"[[:db/cas [:user/email "alice@cas.io"] :user/status "init" "next"]]"#)
        .await
        .unwrap();

    // Failed multi-op CAS transaction must abort atomically
    let aborted = db
        .transact_edn(
            r#"[
                [:db/add [:user/email "alice@cas.io"] :user/name "ShouldRollback"]
                [:db/cas [:user/email "alice@cas.io"] :user/status "stale" "final"]
            ]"#,
        )
        .await;
    assert!(aborted.is_err());

    let after_abort = db
        .query_native(
            r#"[:find ?n ?s
                :where [?e :user/email "alice@cas.io"]
                       [?e :user/name ?n]
                       [?e :user/status ?s]]"#,
        )
        .await
        .unwrap();
    assert_eq!(after_abort.len(), 1);
    assert_eq!(
        after_abort[0].get("n"),
        Some(&Value::String("Alice".into()))
    );
    assert_eq!(after_abort[0].get("s"), Some(&Value::String("next".into())));

    // Flush before retractEntity so persisted EAVT + VAET paths are exercised
    db.flush().await.unwrap();

    db.transact_edn(r#"[[:db/retractEntity [:user/email "alice@cas.io"]]]"#)
        .await
        .unwrap();

    // Alice, Addr, and Detail (2-level component cascade) are all retracted
    let view = db.world_view();
    assert_eq!(view.now_scan_entity(alice_id).unwrap(), [] as [(u32, mesodb_core::Value); 0]);
    assert_eq!(view.now_scan_entity(addr_id).unwrap(), [] as [(u32, mesodb_core::Value); 0]);
    assert_eq!(view.now_scan_entity(det_id).unwrap(), [] as [(u32, mesodb_core::Value); 0]);

    // Incoming VAET ref (Follower -> Alice) is retracted while Follower & non-component Buddy survive
    assert_eq!(
        db.query_native("[:find ?e :where [?e :user/friend _]]")
            .await
            .unwrap(), [] as [std::collections::HashMap<std::string::String, mesodb_core::Value>; 0]
    );
    let survivors = db
        .query_native("[:find ?e ?n :where [?e :user/name ?n]]")
        .await
        .unwrap();
    let survivor_ids: BTreeSet<u64> = survivors
        .into_iter()
        .filter_map(|r| match r.get("e") {
            Some(Value::Ref(id)) => Some(*id),
            _ => None,
        })
        .collect();
    assert_eq!(survivor_ids, BTreeSet::from([buddy_id, follower_id]));

    // Unlike GDPR evict, logical retractEntity preserves bitemporal history
    let hist = db
        .history_native(&format!("[:find ?n :where [{alice_id} :user/name ?n]]"))
        .await
        .unwrap();
    assert_ne!(hist, [] as [std::collections::HashMap<std::string::String, mesodb_core::Value>; 0]);

    db.shutdown().await.unwrap();
}

// =========================================================================
// 4. Zero-IO Speculative db.with(), Branching & Chaining
// =========================================================================

#[tokio::test]
async fn test_blackbox_zero_io_speculative_with() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("wal");
    let pq_dir = dir.path().join("parquet");
    let db = MesoDb::open(&wal_path, SchemaMap::new(), Config::default()).unwrap();
    init_schema(&db).await;

    db.transact_edn(
        r#"[
            {:db/id 1 :user/name "LiveAlice" :user/email "live@ex.com" :user/tag "core"}
            {:db/id 10 :user/name "LiveTen" :user/tag "core"}
        ]"#,
    )
    .await
    .unwrap();
    db.flush().await.unwrap();

    let wal_size_before = std::fs::metadata(&wal_path).unwrap().len();
    let pq_count_before = std::fs::read_dir(&pq_dir).unwrap().count();

    // Speculative fork 1: mutate Entity 1, add Entity 2 via TxOp
    let spec1 = db
        .with(vec![
            TxOp::Add {
                e: EntityRef::Id(1),
                ident: ":user/name".into(),
                v: TxValue::Literal(Value::String("SpecAlice".into())),
                valid_time: None,
            },
            TxOp::Add {
                e: EntityRef::Id(2),
                ident: ":user/name".into(),
                v: TxValue::Literal(Value::String("SpecBob".into())),
                valid_time: None,
            },
        ])
        .unwrap();

    let s1_names = spec1
        .query_native("[:find ?e ?n :where [?e :user/name ?n]]")
        .await
        .unwrap();
    assert_eq!(s1_names.len(), 3);

    // Chain spec2 via EDN: CAS Entity 1's status + retractEntity 10 (tests bitmap dirty masking)
    let spec2 = spec1
        .with_edn(
            r#"[
                [:db/cas [:user/email "live@ex.com"] :user/status nil "simulated"]
                [:db/retractEntity 10]
            ]"#,
        )
        .unwrap();

    // Branch a sibling fork spec1_alt directly off spec1 (must not see spec2's changes)
    let spec1_alt = spec1
        .with_edn(r#"[[:db/add 2 :user/name "AltBob"]]"#)
        .unwrap();

    // Query spec2 across native, json, edn, and Arrow batch endpoints
    let s2_json = spec2
        .query_json("[:find ?s :where [1 :user/status ?s]]")
        .await
        .unwrap();
    assert!(s2_json.contains("simulated"));

    let s2_edn = spec2
        .query_edn("[:find ?n :where [1 :user/name ?n]]")
        .await
        .unwrap();
    assert!(s2_edn.contains("SpecAlice"));

    let s2_core_tags = spec2
        .query_native(r#"[:find ?e :where [?e :user/tag "core"]]"#)
        .await
        .unwrap();
    assert_eq!(s2_core_tags.len(), 1);
    assert_eq!(s2_core_tags[0].get("e"), Some(&Value::Ref(1)));

    // Sibling branch spec1_alt still has Entity 10 and "AltBob"
    let alt_bob = spec1_alt
        .query_native("[:find ?n :where [2 :user/name ?n]]")
        .await
        .unwrap();
    assert_eq!(alt_bob[0].get("n"), Some(&Value::String("AltBob".into())));
    let alt_tags = spec1_alt
        .query_native(r#"[:find ?e :where [?e :user/tag "core"]]"#)
        .await
        .unwrap();
    assert_eq!(alt_tags.len(), 2);

    // Live DB is 100% untouched: zero WAL growth, zero Parquet file growth, live state intact
    assert_eq!(std::fs::metadata(&wal_path).unwrap().len(), wal_size_before);
    assert_eq!(std::fs::read_dir(&pq_dir).unwrap().count(), pq_count_before);

    let live_rows = db
        .query_native("[:find ?e ?n :where [?e :user/name ?n]]")
        .await
        .unwrap();
    assert_eq!(live_rows.len(), 2);
    assert!(live_rows.iter().any(|r| {
        r.get("e") == Some(&Value::Ref(1)) && r.get("n") == Some(&Value::String("LiveAlice".into()))
    }));

    db.shutdown().await.unwrap();
}

// =========================================================================
// 5. Physical GDPR db.evict(e) Across All Tiers & Reopen
// =========================================================================

#[tokio::test]
async fn test_blackbox_gdpr_evict_cross_tier() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("wal");

    {
        let db = MesoDb::open(&wal_path, SchemaMap::new(), Config::default()).unwrap();
        init_schema(&db).await;

        // 1. Seed Entity 99 + survivors, flush to volatile Parquet
        db.transact_edn(
            r#"[
                {:db/id 99 :user/name "EraseMeV1" :user/email "erase99@gdpr.io" :user/tag "common"}
                {:db/id 100 :user/name "Survivor100" :user/friend 99 :user/tag "common"}
                {:db/id 101 :user/name "Survivor101" :user/email "keep101@gdpr.io"}
            ]"#,
        )
        .await
        .unwrap();
        db.flush().await.unwrap();

        // 2. Overwrite Entity 99 + compact (creates compacted Parquet + retraction sidecar)
        db.transact_edn(
            r#"[
                [:db/add 99 :user/name "EraseMeV2"]
                {:db/id 102 :user/name "Survivor102"}
            ]"#,
        )
        .await
        .unwrap();
        db.compact().await.unwrap();

        // 3. Add an unflushed RAM update to Entity 99 right before eviction
        db.transact_edn(r#"[[:db/add 99 :user/name "EraseMeRAM"]]"#)
            .await
            .unwrap();

        // 4. Execute physical GDPR eviction
        db.evict(99).await.unwrap();

        // Live queries & full history show ZERO traces of Entity 99
        assert_eq!(
            db.query_native("[:find ?v :where [99 :user/name ?v]]")
                .await
                .unwrap(), [] as [std::collections::HashMap<std::string::String, mesodb_core::Value>; 0]
        );
        assert_eq!(
            db.history_native("[:find ?v :where [99 :user/name ?v]]")
                .await
                .unwrap(), [] as [std::collections::HashMap<std::string::String, mesodb_core::Value>; 0]
        );
        assert_eq!(
            db.query_native("[:find ?e :where [?e :user/friend 99]]")
                .await
                .unwrap(), [] as [std::collections::HashMap<std::string::String, mesodb_core::Value>; 0]
        );

        // Tier-1 B+Tree & Bitmap snapshots show ZERO traces of Entity 99
        let view = db.world_view();
        let a_email = view.schema.get_id(":user/email").unwrap();
        let a_tag = view.schema.get_id(":user/tag").unwrap();
        let a_friend = view.schema.get_id(":user/friend").unwrap();

        assert_eq!(view.eavt_index.scan_entity(99).unwrap(), [] as [(u32, mesodb_core::Value); 0]);
        assert_eq!(
            view.avet_index
                .get_exact(a_email, &Value::String("erase99@gdpr.io".into()))
                .unwrap(), [] as [u64; 0]
        );
        assert_eq!(view.vaet_index.get_all_reverse_refs(99).unwrap(), [] as [(u32, u64); 0]);
        let bm = view
            .bitmap_index
            .get(a_tag, &Value::String("common".into()))
            .unwrap()
            .expect("Entity 100 must remain in bitmap");
        assert!(!bm.contains(99));
        assert!(bm.contains(100));
        assert!(
            view.bitmap_index
                .get(a_friend, &Value::Ref(99))
                .unwrap()
                .is_none()
        );

        // Physical file bytes in WAL, Quartet B+Trees, and BitmapStore contain ZERO PII bytes
        for fname in [
            "wal",
            "eavt.idx",
            "aevt.idx",
            "avet.idx",
            "vaet.idx",
            "bitmaps.idx",
        ] {
            let raw = std::fs::read(dir.path().join(fname)).unwrap();
            assert!(
                !raw.windows(7).any(|w| w == b"EraseMe"),
                "Found erased payload bytes in {fname}"
            );
            assert!(
                !raw.windows(15).any(|w| w == b"erase99@gdpr.io"),
                "Found erased email bytes in {fname}"
            );
        }

        db.shutdown().await.unwrap();
    }

    // Direct WAL recovery check
    {
        let mut wal = Wal::open(&wal_path).unwrap();
        for entry in wal.recover().unwrap() {
            if let WalEntry::DataBatch(datoms) = entry {
                for d in datoms {
                    assert_ne!(d.e, 99);
                    assert_ne!(d.v, Value::Ref(99));
                }
            }
        }
    }

    // Reopen DB from disk: zero traces in query/history, survivors intact, unique email reusable
    let reopened = MesoDb::open(&wal_path, SchemaMap::new(), Config::default()).unwrap();
    assert_eq!(
        reopened
            .query_native("[:find ?v :where [99 :user/name ?v]]")
            .await
            .unwrap(), [] as [std::collections::HashMap<std::string::String, mesodb_core::Value>; 0]
    );
    assert_eq!(
        reopened
            .history_native("[:find ?v :where [99 :user/name ?v]]")
            .await
            .unwrap(), [] as [std::collections::HashMap<std::string::String, mesodb_core::Value>; 0]
    );

    let survivors = reopened
        .query_native("[:find ?e :where [?e :user/name _]]")
        .await
        .unwrap();
    assert_eq!(survivors.len(), 3);

    reopened
        .transact_edn(r#"[{:db/id 200 :user/email "erase99@gdpr.io" :user/name "FreshOwner"}]"#)
        .await
        .unwrap();

    reopened.shutdown().await.unwrap();
}

// =========================================================================
// 6. Speculative Snapshot Isolation Across Live db.evict()
// =========================================================================

#[tokio::test]
async fn test_blackbox_speculative_fork_isolated_from_live_evict() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("wal");
    let db = MesoDb::open(&wal_path, SchemaMap::new(), Config::default()).unwrap();
    init_schema(&db).await;

    db.transact_edn(
        r#"[
            {:db/id 1 :user/name "Pinned"}
            {:db/id 2 :user/name "Kept"}
        ]"#,
    )
    .await
    .unwrap();
    db.flush().await.unwrap();

    let orig_pq = db.world_view().volatile_files[0].clone();
    let pinned_spec = db.with(vec![]).unwrap();

    db.evict(1).await.unwrap();

    // Live DB erased Entity 1, while pinned SpeculativeDb still sees Entity 1 cleanly
    assert_eq!(
        db.query_native("[:find ?n :where [1 :user/name ?n]]")
            .await
            .unwrap(), [] as [std::collections::HashMap<std::string::String, mesodb_core::Value>; 0]
    );
    let spec_rows = pinned_spec
        .query_native("[:find ?n :where [1 :user/name ?n]]")
        .await
        .unwrap();
    assert_eq!(spec_rows.len(), 1);
    assert_eq!(spec_rows[0].get("n"), Some(&Value::String("Pinned".into())));

    // Dropping the pinned fork allows the retired Parquet file to be reaped cleanly
    drop(pinned_spec);
    db.flush().await.unwrap();
    assert!(!orig_pq.exists());

    db.shutdown().await.unwrap();
}

// =========================================================================
// 7. XTDB RetractRange & Legacy Fact / Schema Backwards Compatibility
// =========================================================================

#[tokio::test]
async fn test_blackbox_retract_range_and_legacy_fact_compat() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("wal");
    let db = MesoDb::open(&wal_path, SchemaMap::new(), Config::default()).unwrap();

    // Legacy AttributeDefinition + parse_transaction + MesoDb::transact(Vec<Fact>)
    db.transact_schema(vec![
        AttributeDefinition {
            ident: ":price/amount".into(),
            value_type: ValueType::Int64,
            is_unique: false,
            cardinality: Cardinality::One,
        },
        AttributeDefinition {
            ident: ":legacy/note".into(),
            value_type: ValueType::String,
            is_unique: false,
            cardinality: Cardinality::One,
        },
    ])
    .await
    .unwrap();

    let legacy_facts = parse_transaction(r#"[[:db/add 1 :legacy/note "compat-ok"]]"#).unwrap();
    let legacy_report = db.transact(legacy_facts).await.unwrap();
    assert!(legacy_report.tempids.is_empty());

    // Anchor valid-time coordinates strictly after transact_schema's wall-clock timestamp
    let base = legacy_report.timestamp + 10_000;

    // Seed bitemporal price timeline using Fact -> TxOp From conversion + parse_transaction_ops
    let ops: Vec<TxOp> = vec![
        Fact {
            e: 1,
            ident: ":price/amount".into(),
            v: Value::Int64(100),
            op: true,
            cas_old_v: None,
            valid_time: Some(base + 1_000),
        }
        .into(),
        Fact {
            e: 1,
            ident: ":price/amount".into(),
            v: Value::Int64(200),
            op: true,
            cas_old_v: None,
            valid_time: Some(base + 2_000),
        }
        .into(),
    ];
    db.transact_ops_at(ops, base + 3_000).await.unwrap();

    // Delete valid-time interval [base + 1500, base + 2500) via EDN :db/retractRange
    let range_edn = format!(
        "[[:db/retractRange 1 :price/amount {} {}]]",
        base + 1_500,
        base + 2_500
    );
    let range_ops = parse_transaction_ops(&range_edn).unwrap();
    db.transact_ops_at(range_ops, base + 4_000).await.unwrap();

    let at_1200 = db
        .query_native_with_options(
            "[:find ?p :where [1 :price/amount ?p]]",
            QueryOptions {
                as_of: Some(base + 1_200),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(at_1200[0].get("p"), Some(&Value::Int64(100)));

    let at_2100 = db
        .query_native_with_options(
            "[:find ?p :where [1 :price/amount ?p]]",
            QueryOptions {
                as_of: Some(base + 2_100),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(at_2100, [] as [std::collections::HashMap<std::string::String, mesodb_core::Value>; 0]);

    let at_2600 = db
        .query_native_with_options(
            "[:find ?p :where [1 :price/amount ?p]]",
            QueryOptions {
                as_of: Some(base + 2_600),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(at_2600[0].get("p"), Some(&Value::Int64(200)));

    db.shutdown().await.unwrap();
}

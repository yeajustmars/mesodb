// mesodb-core/tests/schema_idempotency_integration.rs

use std::collections::BTreeMap;

use mesodb_core::{
    AttributeId, AttributeSpec, Cardinality, Config, MesoDb, MesoError, SchemaMap, UniqueMode,
    Value, ValueType, WalSyncMode,
    datom::Datom,
    schema::{Attribute, SchemaMutation},
    transactor::Transactor,
    wal::{Wal, WalEntry},
};
use tempfile::tempdir;

fn lena_23_uir_specs() -> Vec<AttributeSpec> {
    vec![
        AttributeSpec::new(":symbol/fqsn", ValueType::String).unique(UniqueMode::Identity),
        AttributeSpec::new(":symbol/name", ValueType::String),
        AttributeSpec::new(":symbol/kind", ValueType::Keyword),
        AttributeSpec::new(":symbol/visibility", ValueType::Keyword),
        AttributeSpec::new(":symbol/doc", ValueType::String),
        AttributeSpec::new(":symbol/defined-in", ValueType::Ref),
        AttributeSpec::new(":symbol/parent", ValueType::Ref),
        AttributeSpec::new(":symbol/calls", ValueType::Ref).cardinality(Cardinality::Many),
        AttributeSpec::new(":symbol/references", ValueType::Ref).cardinality(Cardinality::Many),
        AttributeSpec::new(":symbol/implements", ValueType::Ref).cardinality(Cardinality::Many),
        AttributeSpec::new(":symbol/line-start", ValueType::Int64),
        AttributeSpec::new(":symbol/line-end", ValueType::Int64),
        AttributeSpec::new(":symbol/col-start", ValueType::Int64),
        AttributeSpec::new(":symbol/col-end", ValueType::Int64),
        AttributeSpec::new(":symbol/is-async", ValueType::Boolean),
        AttributeSpec::new(":symbol/is-unsafe", ValueType::Boolean),
        AttributeSpec::new(":symbol/tag", ValueType::Keyword).cardinality(Cardinality::Many),
        AttributeSpec::new(":file/path", ValueType::String).unique(UniqueMode::Identity),
        AttributeSpec::new(":file/hash", ValueType::String).unique(UniqueMode::Value),
        AttributeSpec::new(":file/language", ValueType::Keyword),
        AttributeSpec::new(":file/contains", ValueType::Ref)
            .cardinality(Cardinality::Many)
            .is_component(true),
        AttributeSpec::new(":module/fqmn", ValueType::String).unique(UniqueMode::Identity),
        AttributeSpec::new(":index/scratch", ValueType::String).no_history(true),
    ]
}

#[tokio::test]
async fn test_lena_23_attr_idempotent_re_registration_preserves_flushed_and_ram_data() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("wal");
    let specs = lena_23_uir_specs();
    assert_eq!(specs.len(), 23);

    let db = MesoDb::open(&wal_path, SchemaMap::new(), Config::default()).unwrap();

    // 1. Initial registration of all 23 UIR attributes
    let added_initial = db.transact_schema_full(specs.clone()).await.unwrap();
    assert_eq!(added_initial.len(), 23);
    assert_eq!(db.world_view().schema.len(), 23);

    let initial_ids: BTreeMap<String, AttributeId> = specs
        .iter()
        .map(|s| {
            (
                s.ident.clone(),
                db.world_view().schema.get_id(&s.ident).unwrap(),
            )
        })
        .collect();
    assert_eq!(*initial_ids.values().min().unwrap(), 100);
    assert_eq!(*initial_ids.values().max().unwrap(), 122);

    // 2. Transact UIR graph entities (identities, keywords, refs, component children) and FLUSH
    let r_flushed = db
        .transact_edn(
            r#"[
                {:db/id "f_lib"
                 :file/path "src/lib.rs"
                 :file/hash "sha256:aaa111"
                 :file/language :lang/rust}
                {:db/id "s_callee"
                 :symbol/fqsn "lena::core::parse"
                 :symbol/name "parse"
                 :symbol/kind :kind/fn
                 :symbol/visibility :vis/pub
                 :symbol/defined-in "f_lib"
                 :symbol/line-start 10
                 :symbol/is-async false}
                {:db/id "s_caller_disk"
                 :symbol/fqsn "lena::core::run"
                 :symbol/name "run"
                 :symbol/kind :kind/fn
                 :symbol/defined-in "f_lib"
                 :symbol/calls "s_callee"
                 :symbol/is-async true}
                [:db/add "f_lib" :file/contains "s_callee"]
                [:db/add "f_lib" :file/contains "s_caller_disk"]
            ]"#,
        )
        .await
        .unwrap();
    let callee_id = r_flushed.tempids["s_callee"];
    let caller_disk_id = r_flushed.tempids["s_caller_disk"];

    // Flush to Tier-1 B+Trees (EAVT, AEVT, AVET, VAET), BitmapStore, and Parquet
    db.flush().await.unwrap();

    // 3. Transact additional uncommitted UIR entities left in `ram_batches` / `ram_overlay`
    let r_ram = db
        .transact_edn(
            r#"[
                {:db/id "s_caller_ram"
                 :symbol/fqsn "lena::cli::main"
                 :symbol/name "main"
                 :symbol/kind :kind/fn
                 :symbol/defined-in [:file/path "src/lib.rs"]
                 :symbol/calls [:symbol/fqsn "lena::core::parse"]
                 :symbol/tag :tag/entrypoint}
            ]"#,
        )
        .await
        .unwrap();
    let caller_ram_id = r_ram.tempids["s_caller_ram"];

    let tx_id_before_re_register = db.world_view().next_tx_id;

    // 4. Re-register the exact same 23 attributes three consecutive times (simulating 3 clients)
    for _ in 0..3 {
        let added_again = db.transact_schema_full(specs.clone()).await.unwrap();
        assert!(
            added_again.is_empty(),
            "Idempotent schema re-registration must report 0 net-new attributes"
        );
        let view = db.world_view();
        assert_eq!(view.schema.len(), 23);
        assert_eq!(
            view.next_tx_id, tx_id_before_re_register,
            "No-op schema batch must not advance next_tx_id"
        );
        for (ident, &orig_id) in &initial_ids {
            assert_eq!(view.schema.get_id(ident), Some(orig_id));
        }
    }

    // 5. Verify 100% survival across Datalog, AVET exact, VAET reverse refs, and Identity upserts
    let rows = db
        .query_native("[:find ?fqsn ?kind :where [?s :symbol/fqsn ?fqsn] [?s :symbol/kind ?kind]]")
        .await
        .unwrap();
    assert_eq!(rows.len(), 3);

    let view = db.world_view();
    let a_fqsn = initial_ids[":symbol/fqsn"];
    let a_calls = initial_ids[":symbol/calls"];

    assert_eq!(
        view.now_get_avet_exact(a_fqsn, &Value::String("lena::core::parse".into()))
            .unwrap(),
        vec![callee_id]
    );
    assert_eq!(
        view.now_get_avet_exact(a_fqsn, &Value::String("lena::cli::main".into()))
            .unwrap(),
        vec![caller_ram_id]
    );

    let mut expected_callers = vec![caller_disk_id, caller_ram_id];
    expected_callers.sort_unstable();
    assert_eq!(
        view.now_get_reverse_refs(callee_id, a_calls).unwrap(),
        expected_callers
    );

    // `:db.unique/identity` upsert after re-registration must resolve to existing `callee_id`
    let r_upsert = db
        .transact_edn(
            r#"[{:db/id "upsert_parse"
                 :symbol/fqsn "lena::core::parse"
                 :symbol/doc "Parses source into UIR"}]"#,
        )
        .await
        .unwrap();
    assert_eq!(r_upsert.tempids["upsert_parse"], callee_id);

    let doc_rows = db
        .query_native(
            r#"[:find ?doc :where [?s :symbol/fqsn "lena::core::parse"] [?s :symbol/doc ?doc]]"#,
        )
        .await
        .unwrap();
    assert_eq!(doc_rows.len(), 1);
    assert_eq!(
        doc_rows[0].get("doc"),
        Some(&Value::String("Parses source into UIR".into()))
    );

    db.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_mixed_existing_and_net_new_schema_batch_and_intra_batch_dedup() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("wal");
    let db = MesoDb::open(&wal_path, SchemaMap::new(), Config::default()).unwrap();

    // 1. Seed 3 initial attributes
    let init = db
        .transact_schema_full(vec![
            AttributeSpec::new(":a/one", ValueType::String).unique(UniqueMode::Identity),
            AttributeSpec::new(":a/two", ValueType::Int64),
            AttributeSpec::new(":a/three", ValueType::Keyword).cardinality(Cardinality::Many),
        ])
        .await
        .unwrap();
    assert_eq!(init.len(), 3);
    assert_eq!(init[0].id, 100);
    assert_eq!(init[1].id, 101);
    assert_eq!(init[2].id, 102);

    db.transact_edn(r#"[{:db/id 1 :a/one "k1" :a/two 42 :a/three :tag/alpha}]"#)
        .await
        .unwrap();

    // 2. Intra-batch duplicate deduplication: `[new_a, new_a]` -> allocates once (`id == 103`)
    let dup_added = db
        .transact_schema_full(vec![
            AttributeSpec::new(":a/four", ValueType::Boolean),
            AttributeSpec::new(":a/four", ValueType::Boolean),
        ])
        .await
        .unwrap();
    assert_eq!(dup_added.len(), 1);
    assert_eq!(dup_added[0].id, 103);
    assert_eq!(db.world_view().schema.len(), 4);

    // 3. Mixed batch `[existing_1, existing_2, brand_new_1, existing_3, brand_new_2, brand_new_1]`
    let tx_before_mixed = db.world_view().next_tx_id;
    let mixed_added = db
        .transact_schema_full(vec![
            AttributeSpec::new(":a/one", ValueType::String).unique(UniqueMode::Identity),
            AttributeSpec::new(":a/two", ValueType::Int64),
            AttributeSpec::new(":a/five", ValueType::String),
            AttributeSpec::new(":a/three", ValueType::Keyword).cardinality(Cardinality::Many),
            AttributeSpec::new(":a/six", ValueType::Int64),
            AttributeSpec::new(":a/five", ValueType::String),
        ])
        .await
        .unwrap();

    assert_eq!(mixed_added.len(), 2);
    assert_eq!(mixed_added[0].ident, ":a/five");
    assert_eq!(mixed_added[0].id, 104);
    assert_eq!(mixed_added[1].ident, ":a/six");
    assert_eq!(mixed_added[1].id, 105);

    let view = db.world_view();
    assert_eq!(view.schema.len(), 6);
    assert_eq!(view.next_tx_id, tx_before_mixed + 2);
    assert_eq!(view.schema.get_id(":a/one"), Some(100));
    assert_eq!(view.schema.get_id(":a/two"), Some(101));
    assert_eq!(view.schema.get_id(":a/three"), Some(102));
    assert_eq!(view.schema.get_id(":a/four"), Some(103));

    db.transact_edn(r#"[[:db/add [:a/one "k1"] :a/five "v5"] [:db/add 1 :a/six 99]]"#)
        .await
        .unwrap();

    let rows = db
        .query_native(
            "[:find ?two ?five ?six :where [1 :a/two ?two] [1 :a/five ?five] [1 :a/six ?six]]",
        )
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get("two"), Some(&Value::Int64(42)));
    assert_eq!(rows[0].get("five"), Some(&Value::String("v5".into())));
    assert_eq!(rows[0].get("six"), Some(&Value::Int64(99)));

    db.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_conflict_rejection_all_five_fields_and_batch_atomicity() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("db1").join("wal");

    {
        let db = MesoDb::open(&wal_path, SchemaMap::new(), Config::default()).unwrap();
        db.transact_schema_full(vec![
            AttributeSpec::new(":base/edge", ValueType::Ref).unique(UniqueMode::Value),
        ])
        .await
        .unwrap();

        // 1. Conflict on each of the 5 properties individually
        let single_conflicts = vec![
            AttributeSpec::new(":base/edge", ValueType::Int64).unique(UniqueMode::Value),
            AttributeSpec::new(":base/edge", ValueType::Ref).unique(UniqueMode::Identity),
            AttributeSpec::new(":base/edge", ValueType::Ref).unique(UniqueMode::None),
            AttributeSpec::new(":base/edge", ValueType::Ref)
                .unique(UniqueMode::Value)
                .cardinality(Cardinality::Many),
            AttributeSpec::new(":base/edge", ValueType::Ref)
                .unique(UniqueMode::Value)
                .is_component(true),
            AttributeSpec::new(":base/edge", ValueType::Ref)
                .unique(UniqueMode::Value)
                .no_history(true),
        ];

        for bad_spec in single_conflicts {
            let err = db.transact_schema_full(vec![bad_spec]).await.unwrap_err();
            assert!(
                matches!(err, MesoError::SchemaConflict { ref ident, .. } if ident == ":base/edge"),
                "Expected SchemaConflict on :base/edge, got {err:?}"
            );
        }

        // 2. Mixed batch `[valid_new_attr, conflicting_existing_attr]` -> atomic rollback
        let view_before = db.world_view();
        let tx_before = view_before.next_tx_id;
        let next_attr_before = view_before.schema.next_attribute_id();
        let wal_bytes_before = std::fs::metadata(&wal_path).unwrap().len();

        let mixed_err = db
            .transact_schema_full(vec![
                AttributeSpec::new(":never/committed", ValueType::String),
                AttributeSpec::new(":base/edge", ValueType::String).unique(UniqueMode::Value),
            ])
            .await
            .unwrap_err();
        assert!(matches!(mixed_err, MesoError::SchemaConflict { .. }));

        let view_after = db.world_view();
        assert!(!view_after.schema.contains_ident(":never/committed"));
        assert_eq!(view_after.schema.len(), 1);
        assert_eq!(view_after.schema.next_attribute_id(), next_attr_before);
        assert_eq!(view_after.next_tx_id, tx_before);
        assert_eq!(
            std::fs::metadata(&wal_path).unwrap().len(),
            wal_bytes_before,
            "Aborted schema batch must write zero bytes to WAL"
        );

        db.shutdown().await.unwrap();
    }

    // Reopen DB1 from disk to confirm zero partial WAL writes
    {
        let reopened = MesoDb::open(&wal_path, SchemaMap::new(), Config::default()).unwrap();
        assert_eq!(reopened.world_view().schema.len(), 1);
        assert!(
            !reopened
                .world_view()
                .schema
                .contains_ident(":never/committed")
        );
        reopened.shutdown().await.unwrap();
    }

    // 3. Intra-batch conflict `[attr_x_as_string, attr_x_as_int]` on a fresh DB
    let fresh_wal = dir.path().join("db2").join("wal");
    let fresh_db = MesoDb::open(&fresh_wal, SchemaMap::new(), Config::default()).unwrap();
    let intra_err = fresh_db
        .transact_schema_full(vec![
            AttributeSpec::new(":intra/valid_prefix", ValueType::Boolean),
            AttributeSpec::new(":intra/conflict", ValueType::String),
            AttributeSpec::new(":intra/conflict", ValueType::Int64),
        ])
        .await
        .unwrap_err();
    assert!(
        matches!(intra_err, MesoError::SchemaConflict { ref ident, .. } if ident == ":intra/conflict")
    );
    assert!(fresh_db.world_view().schema.is_empty());
    assert_eq!(fresh_db.world_view().schema.next_attribute_id(), 100);
    assert_eq!(fresh_db.world_view().next_tx_id, 1);
    fresh_db.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_jit_schema_interaction_with_explicit_schema_registration() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("wal");
    let db = MesoDb::open(&wal_path, SchemaMap::new(), Config::default()).unwrap();

    // JIT-infers `:jit/label` as `(ValueType::String, UniqueMode::None, Cardinality::One, false, false)`
    db.transact_edn(r#"[[:db/add 1 :jit/label "hello"]]"#)
        .await
        .unwrap();
    let jit_id = db.world_view().schema.get_id(":jit/label").unwrap();
    assert_eq!(jit_id, 100);

    // Matching explicit registration is an idempotent no-op
    let matching = db
        .transact_schema_full(vec![AttributeSpec::new(":jit/label", ValueType::String)])
        .await
        .unwrap();
    assert!(matching.is_empty());
    assert_eq!(db.world_view().schema.get_id(":jit/label"), Some(100));

    // Upgrading a JIT-inferred attribute to `UniqueMode::Identity` or `Cardinality::Many` is rejected
    let upgrade_unique = db
        .transact_schema_full(vec![
            AttributeSpec::new(":jit/label", ValueType::String).unique(UniqueMode::Identity),
        ])
        .await
        .unwrap_err();
    assert!(matches!(upgrade_unique, MesoError::SchemaConflict { .. }));

    let upgrade_card = db
        .transact_schema_full(vec![
            AttributeSpec::new(":jit/label", ValueType::String).cardinality(Cardinality::Many),
        ])
        .await
        .unwrap_err();
    assert!(matches!(upgrade_card, MesoError::SchemaConflict { .. }));

    // Existing JIT datom remains 100% queryable
    let rows = db
        .query_native("[:find ?v :where [1 :jit/label ?v]]")
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get("v"), Some(&Value::String("hello".into())));

    db.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_wal_restart_recovery_persistence_across_schema_lifecycle() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("wal");

    {
        let db = MesoDb::open(&wal_path, SchemaMap::new(), Config::default()).unwrap();

        // Register initial 2 attributes
        let a = db
            .transact_schema_full(vec![
                AttributeSpec::new(":pkg/name", ValueType::String).unique(UniqueMode::Identity),
                AttributeSpec::new(":pkg/version", ValueType::String),
            ])
            .await
            .unwrap();
        assert_eq!(a.len(), 2);

        db.transact_edn(r#"[{:db/id "p1" :pkg/name "mesodb" :pkg/version "0.3.4"}]"#)
            .await
            .unwrap();

        // Idempotent re-registration
        assert!(
            db.transact_schema_full(vec![
                AttributeSpec::new(":pkg/name", ValueType::String).unique(UniqueMode::Identity),
                AttributeSpec::new(":pkg/version", ValueType::String),
            ])
            .await
            .unwrap()
            .is_empty()
        );

        // Mixed partial-new schema
        let mixed = db
            .transact_schema_full(vec![
                AttributeSpec::new(":pkg/name", ValueType::String).unique(UniqueMode::Identity),
                AttributeSpec::new(":pkg/stars", ValueType::Int64),
            ])
            .await
            .unwrap();
        assert_eq!(mixed.len(), 1);
        assert_eq!(mixed[0].id, 102);

        db.transact_edn(r#"[[:db/add [:pkg/name "mesodb"] :pkg/stars 100]]"#)
            .await
            .unwrap();

        // Attempt conflicting schema (rejected)
        let bad = db
            .transact_schema_full(vec![
                AttributeSpec::new(":pkg/uncommitted", ValueType::Boolean),
                AttributeSpec::new(":pkg/stars", ValueType::String),
            ])
            .await;
        assert!(matches!(bad, Err(MesoError::SchemaConflict { .. })));

        db.shutdown().await.unwrap();
    }

    // Verify raw WAL contains exactly 3 distinct SchemaMutation entries (zero duplicates!)
    {
        let mut wal = Wal::open(&wal_path).unwrap();
        let entries = wal.recover().unwrap();
        let schema_idents: Vec<String> = entries
            .into_iter()
            .filter_map(|e| match e {
                WalEntry::SchemaMutation(SchemaMutation::AddAttribute { attribute, .. }) => {
                    Some(attribute.ident)
                }
                WalEntry::DataBatch(_) => None,
            })
            .collect();
        assert_eq!(
            schema_idents,
            vec![":pkg/name", ":pkg/version", ":pkg/stars"]
        );
        wal.shutdown().await;
    }

    // Reopen MesoDb from disk and verify exact schema & data state
    let reopened = MesoDb::open(&wal_path, SchemaMap::new(), Config::default()).unwrap();
    let view = reopened.world_view();
    assert_eq!(view.schema.len(), 3);
    assert_eq!(view.schema.get_id(":pkg/name"), Some(100));
    assert_eq!(view.schema.get_id(":pkg/version"), Some(101));
    assert_eq!(view.schema.get_id(":pkg/stars"), Some(102));

    let rows = reopened
        .query_native(
            r#"[:find ?ver ?stars :where [?p :pkg/name "mesodb"] [?p :pkg/version ?ver] [?p :pkg/stars ?stars]]"#,
        )
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get("ver"), Some(&Value::String("0.3.4".into())));
    assert_eq!(rows[0].get("stars"), Some(&Value::Int64(100)));

    reopened.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_backward_compatible_0_3_3_duplicate_schema_wal_replay() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("wal");

    // 1. Write a synthetic 0.3.3 WAL that recorded duplicate AddAttribute mutations for `:symbol/fqsn`
    {
        let mut wal = Wal::open(&wal_path).unwrap();

        wal.append_entry(
            &WalEntry::SchemaMutation(SchemaMutation::AddAttribute {
                tx_id: 1,
                timestamp: 1_000,
                attribute: Attribute {
                    id: 100,
                    ident: ":symbol/fqsn".into(),
                    value_type: ValueType::String,
                    is_unique: true,
                    unique: UniqueMode::Identity,
                    cardinality: Cardinality::One,
                    is_component: false,
                    no_history: false,
                },
            }),
            &WalSyncMode::Strict,
        )
        .unwrap();

        wal.append_entry(
            &WalEntry::SchemaMutation(SchemaMutation::AddAttribute {
                tx_id: 2,
                timestamp: 1_100,
                attribute: Attribute {
                    id: 101,
                    ident: ":symbol/name".into(),
                    value_type: ValueType::String,
                    is_unique: false,
                    unique: UniqueMode::None,
                    cardinality: Cardinality::One,
                    is_component: false,
                    no_history: false,
                },
            }),
            &WalSyncMode::Strict,
        )
        .unwrap();

        wal.append_entry(
            &WalEntry::DataBatch(vec![
                Datom::assert(1, 100, Value::String("app::old".into()), 3, 1_200, 1_200),
                Datom::assert(1, 101, Value::String("old".into()), 3, 1_200, 1_200),
            ]),
            &WalSyncMode::Strict,
        )
        .unwrap();

        // Duplicate 0.3.3 AddAttribute re-minting `:symbol/fqsn` as AttributeId 123
        wal.append_entry(
            &WalEntry::SchemaMutation(SchemaMutation::AddAttribute {
                tx_id: 4,
                timestamp: 1_300,
                attribute: Attribute {
                    id: 123,
                    ident: ":symbol/fqsn".into(),
                    value_type: ValueType::String,
                    is_unique: true,
                    unique: UniqueMode::Identity,
                    cardinality: Cardinality::One,
                    is_component: false,
                    no_history: false,
                },
            }),
            &WalSyncMode::Strict,
        )
        .unwrap();

        wal.append_entry(
            &WalEntry::DataBatch(vec![
                Datom::assert(2, 123, Value::String("app::live".into()), 5, 1_400, 1_400),
                Datom::assert(2, 101, Value::String("live".into()), 5, 1_400, 1_400),
            ]),
            &WalSyncMode::Strict,
        )
        .unwrap();

        if let Some(rx) = wal.take_last_sync_rx() {
            rx.await.unwrap();
        }
        wal.shutdown().await;
    }

    // 2. Verify Transactor::new + MesoDb::open recover cleanly with healed SchemaMap bijection
    {
        let (mut tx, _) = Transactor::new(&wal_path, SchemaMap::new(), Config::default()).unwrap();
        assert_eq!(tx.schema.len(), 2);
        assert_eq!(tx.schema.get_id(":symbol/fqsn"), Some(123));
        assert_eq!(tx.schema.get_id(":symbol/name"), Some(101));
        assert!(tx.schema.get_by_id(100).is_none());
        assert_eq!(tx.schema.next_attribute_id(), 124);
        assert_eq!(
            tx.timeline.get_schema_at(1).get_id(":symbol/fqsn"),
            Some(100)
        );
        assert_eq!(
            tx.timeline.get_schema_at(4).get_id(":symbol/fqsn"),
            Some(123)
        );

        // Direct Transactor single-attribute idempotency & conflict checks
        let same = tx
            .transact_schema_full(
                ":symbol/fqsn",
                ValueType::String,
                UniqueMode::Identity,
                Cardinality::One,
                false,
                false,
            )
            .unwrap();
        assert_eq!(same.id, 123);

        let conflict = tx.transact_schema(":symbol/fqsn", ValueType::Int64, false);
        assert!(matches!(conflict, Err(MesoError::SchemaConflict { .. })));

        tx.wal.shutdown().await;
    }

    let db = MesoDb::open(&wal_path, SchemaMap::new(), Config::default()).unwrap();
    assert_eq!(db.world_view().schema.len(), 2);

    let rows = db
        .query_native("[:find ?fqsn ?name :where [?e :symbol/fqsn ?fqsn] [?e :symbol/name ?name]]")
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].get("fqsn"),
        Some(&Value::String("app::live".into()))
    );
    assert_eq!(rows[0].get("name"), Some(&Value::String("live".into())));

    // Re-registering in 0.3.4 is now a strict no-op
    let added = db
        .transact_schema_full(vec![
            AttributeSpec::new(":symbol/fqsn", ValueType::String).unique(UniqueMode::Identity),
            AttributeSpec::new(":symbol/name", ValueType::String),
        ])
        .await
        .unwrap();
    assert!(added.is_empty());
    assert_eq!(db.world_view().schema.len(), 2);

    db.shutdown().await.unwrap();
}

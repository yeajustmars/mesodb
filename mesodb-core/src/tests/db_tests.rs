// mesodb-core/src/db_tests.rs

use super::*;
use crate::page::encode_i64;
use tempfile::tempdir;

fn test_schema() -> SchemaMap {
    let mut schema = SchemaMap::new();
    schema.add_attribute(":user/name", ValueType::String, false);
    schema.add_attribute(":user/email", ValueType::String, true);
    schema.add_attribute(":user/age", ValueType::Int64, false);
    schema.add_attribute(":user/org", ValueType::Ref, false);
    schema.add_attribute_with_cardinality(":user/tag", ValueType::String, false, Cardinality::Many);
    schema
}

#[tokio::test]
async fn test_ram_overlay_shadows_disk_eavt_and_avet() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("wal");
    let schema = test_schema();
    let a_name = schema.get_id(":user/name").unwrap();
    let a_age = schema.get_id(":user/age").unwrap();
    let a_tag = schema.get_id(":user/tag").unwrap();

    let db = MesoDb::open(&wal_path, schema, Config::default()).unwrap();

    // 1. Seed initial state and flush to disk B+Trees
    db.transact(vec![
        Fact {
            e: 1,
            ident: ":user/name".into(),
            v: Value::String("Alice".into()),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
        Fact {
            e: 1,
            ident: ":user/age".into(),
            v: Value::Int64(30),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
        Fact {
            e: 1,
            ident: ":user/tag".into(),
            v: Value::String("rust".into()),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
        Fact {
            e: 2,
            ident: ":user/name".into(),
            v: Value::String("Bob".into()),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
        Fact {
            e: 2,
            ident: ":user/age".into(),
            v: Value::Int64(40),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
    ])
    .await
    .unwrap();
    db.flush().await.unwrap();

    // 2. Unflushed RAM mutations: assert Entity 3, overwrite Entity 1, retract Entity 2 & tag
    db.transact(vec![
        Fact {
            e: 3,
            ident: ":user/name".into(),
            v: Value::String("Carol".into()),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
        Fact {
            e: 3,
            ident: ":user/age".into(),
            v: Value::Int64(35),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
        Fact {
            e: 1,
            ident: ":user/name".into(),
            v: Value::String("Alicia".into()),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
        Fact {
            e: 1,
            ident: ":user/tag".into(),
            v: Value::String("rust".into()),
            op: false,
            cas_old_v: None,
            valid_time: None,
        },
        Fact {
            e: 1,
            ident: ":user/tag".into(),
            v: Value::String("arrow".into()),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
        Fact {
            e: 2,
            ident: ":user/name".into(),
            v: Value::String("Bob".into()),
            op: false,
            cas_old_v: None,
            valid_time: None,
        },
    ])
    .await
    .unwrap();

    let view = db.world_view();

    // EAVT merged reads: RAM assertion, overwrite, and retraction shadow disk
    assert_eq!(
        view.now_get_one(1, a_name).unwrap(),
        Some(Value::String("Alicia".into()))
    );
    assert_eq!(view.now_get_one(2, a_name).unwrap(), None);
    assert_eq!(
        view.now_get_one(3, a_name).unwrap(),
        Some(Value::String("Carol".into()))
    );
    assert_eq!(
        view.now_get_many(1, a_tag).unwrap(),
        vec![Value::String("arrow".into())]
    );

    // AVET merged reads: old value gone, overwritten/new values visible
    assert!(
        view.now_get_avet_exact(a_name, &Value::String("Alice".into()))
            .unwrap()
            .is_empty()
    );
    assert!(
        view.now_get_avet_exact(a_name, &Value::String("Bob".into()))
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        view.now_get_avet_exact(a_name, &Value::String("Alicia".into()))
            .unwrap(),
        vec![1]
    );
    assert_eq!(
        view.now_get_avet_exact(a_name, &Value::String("Carol".into()))
            .unwrap(),
        vec![3]
    );

    // AVET range scan merges disk (30, 40) + RAM (35)
    let age_range = view
        .now_range_scan_avet(a_age, encode_i64(25), encode_i64(45))
        .unwrap();
    assert_eq!(
        age_range,
        vec![
            (1, Value::Int64(30)),
            (3, Value::Int64(35)),
            (2, Value::Int64(40)),
        ]
    );

    db.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_future_dated_fact_does_not_pollute_now_indexes() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("wal");
    let schema = test_schema();
    let a_name = schema.get_id(":user/name").unwrap();

    let db = MesoDb::open(&wal_path, schema, Config::default()).unwrap();
    let now = i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_micros(),
    )
    .unwrap();
    let future_vt = now + 10_000_000_000;

    db.transact_at(
        vec![Fact {
            e: 42,
            ident: ":user/name".into(),
            v: Value::String("FutureAlice".into()),
            op: true,
            cas_old_v: None,
            valid_time: Some(future_vt),
        }],
        now,
    )
    .await
    .unwrap();

    // Before flush: RamOverlay must gate out the future fact
    let view_before = db.world_view();
    assert_eq!(view_before.now_get_one(42, a_name).unwrap(), None);

    // After flush: EavtIndex on disk must also exclude the future fact
    db.flush().await.unwrap();
    let view_after = db.world_view();
    assert_eq!(view_after.eavt_index.get_one(42, a_name).unwrap(), None);
    assert_eq!(view_after.now_get_one(42, a_name).unwrap(), None);

    db.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_vaet_reverse_refs_before_after_flush_and_retraction() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("wal");
    let schema = test_schema();
    let a_org = schema.get_id(":user/org").unwrap();

    let db = MesoDb::open(&wal_path, schema, Config::default()).unwrap();

    // Unflushed assertions in RAM
    db.transact(vec![
        Fact {
            e: 101,
            ident: ":user/org".into(),
            v: Value::Ref(900),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
        Fact {
            e: 102,
            ident: ":user/org".into(),
            v: Value::Ref(900),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
    ])
    .await
    .unwrap();

    assert_eq!(
        db.world_view().now_get_reverse_refs(900, a_org).unwrap(),
        vec![101, 102]
    );

    // Flush to disk VAET B+Tree
    db.flush().await.unwrap();
    assert_eq!(
        db.world_view().now_get_reverse_refs(900, a_org).unwrap(),
        vec![101, 102]
    );
    assert_eq!(
        db.world_view()
            .vaet_index
            .get_reverse_refs(900, a_org)
            .unwrap(),
        vec![101, 102]
    );

    // Retract 101 -> verify immediately in RAM overlay, then after flush on disk
    db.transact(vec![Fact {
        e: 101,
        ident: ":user/org".into(),
        v: Value::Ref(900),
        op: false,
        cas_old_v: None,
        valid_time: None,
    }])
    .await
    .unwrap();

    assert_eq!(
        db.world_view().now_get_reverse_refs(900, a_org).unwrap(),
        vec![102]
    );

    db.flush().await.unwrap();
    assert_eq!(
        db.world_view().now_get_reverse_refs(900, a_org).unwrap(),
        vec![102]
    );
    assert_eq!(
        db.world_view()
            .vaet_index
            .get_reverse_refs(900, a_org)
            .unwrap(),
        vec![102]
    );

    db.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_post_checkpoint_restart_amnesia_regression() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("wal");

    // 1. Open DB with unique :user/email, transact Entity 1, flush (checkpoints/prunes WAL), shutdown, and drop
    {
        let db = MesoDb::open(&wal_path, test_schema(), Config::default()).unwrap();
        db.transact(vec![
            Fact {
                e: 1,
                ident: ":user/email".into(),
                v: Value::String("alice@x.com".into()),
                op: true,
                cas_old_v: None,
                valid_time: None,
            },
            Fact {
                e: 1,
                ident: ":user/name".into(),
                v: Value::String("Alice".into()),
                op: true,
                cas_old_v: None,
                valid_time: None,
            },
        ])
        .await
        .unwrap();

        db.flush().await.unwrap();
        db.shutdown().await.unwrap();
    }

    // 2. Reopen DB from disk after WAL has been checkpointed/pruned
    let db = MesoDb::open(&wal_path, test_schema(), Config::default()).unwrap();

    // (a) Entity 2 attempting "alice@x.com" MUST FAIL with UniqueConstraintViolation
    let dup_err = db
        .transact(vec![Fact {
            e: 2,
            ident: ":user/email".into(),
            v: Value::String("alice@x.com".into()),
            op: true,
            cas_old_v: None,
            valid_time: None,
        }])
        .await;
    assert!(
        matches!(
            dup_err,
            Err(MesoError::UniqueConstraintViolation { owner: 1, .. })
        ),
        "Expected UniqueConstraintViolation owned by Entity 1, got {dup_err:?}"
    );

    // (b) CAS update on Entity 1 with wrong old value FAILS, and with right old value SUCCEEDS
    let bad_cas = db
        .transact(vec![Fact {
            e: 1,
            ident: ":user/email".into(),
            v: Value::String("alice2@x.com".into()),
            op: true,
            cas_old_v: Some(Value::String("wrong@x.com".into())),
            valid_time: None,
        }])
        .await;
    assert!(bad_cas.is_err(), "CAS with wrong old value must fail");

    let good_cas = db
        .transact(vec![Fact {
            e: 1,
            ident: ":user/email".into(),
            v: Value::String("alice2@x.com".into()),
            op: true,
            cas_old_v: Some(Value::String("alice@x.com".into())),
            valid_time: None,
        }])
        .await;
    assert!(good_cas.is_ok(), "CAS with right old value must succeed");

    // (c) Overwriting Entity 1's :user/name emits BOTH retraction of old value and assertion of new value
    let overwrite_report = db
        .transact(vec![Fact {
            e: 1,
            ident: ":user/name".into(),
            v: Value::String("Alice-Updated".into()),
            op: true,
            cas_old_v: None,
            valid_time: None,
        }])
        .await
        .unwrap();
    assert_eq!(overwrite_report.datoms_written, 2);
    assert_eq!(overwrite_report.batch.num_rows(), 2);

    let op_col = overwrite_report
        .batch
        .column(COL_OP)
        .as_any()
        .downcast_ref::<arrow::array::BooleanArray>()
        .unwrap();
    let val_col = overwrite_report
        .batch
        .column(COL_V_STR)
        .as_any()
        .downcast_ref::<arrow::array::StringArray>()
        .unwrap();
    assert!(!op_col.value(0));
    assert_eq!(val_col.value(0), "Alice");
    assert!(op_col.value(1));
    assert_eq!(val_col.value(1), "Alice-Updated");

    db.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_compaction_no_zombie_resurrection_across_generations() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("wal");
    let db = MesoDb::open(&wal_path, test_schema(), Config::default()).unwrap();

    // Generation 1: Assert Alice -> flush -> Assert Bob -> compact
    db.transact_at(
        vec![Fact {
            e: 1,
            ident: ":user/name".into(),
            v: Value::String("Alice".into()),
            op: true,
            cas_old_v: None,
            valid_time: None,
        }],
        1_000,
    )
    .await
    .unwrap();
    db.flush().await.unwrap();

    db.transact_at(
        vec![Fact {
            e: 2,
            ident: ":user/name".into(),
            v: Value::String("Bob".into()),
            op: true,
            cas_old_v: None,
            valid_time: None,
        }],
        2_000,
    )
    .await
    .unwrap();
    db.compact().await.unwrap();
    assert_eq!(db.world_view().compacted_files.len(), 1);
    assert!(db.world_view().volatile_files.is_empty());

    // Generation 2: Retract Alice -> flush -> Assert Carol -> compact
    db.transact_at(
        vec![Fact {
            e: 1,
            ident: ":user/name".into(),
            v: Value::String("Alice".into()),
            op: false,
            cas_old_v: None,
            valid_time: None,
        }],
        3_000,
    )
    .await
    .unwrap();
    db.flush().await.unwrap();

    db.transact_at(
        vec![Fact {
            e: 3,
            ident: ":user/name".into(),
            v: Value::String("Carol".into()),
            op: true,
            cas_old_v: None,
            valid_time: None,
        }],
        4_000,
    )
    .await
    .unwrap();
    db.compact().await.unwrap();
    assert_eq!(db.world_view().compacted_files.len(), 1);
    assert!(db.world_view().volatile_files.is_empty());

    // Alice must NOT resurrect in Now indexes OR in the compacted Parquet file
    let alice_now = db
        .query_native("[:find ?n :where [1 :user/name ?n]]")
        .await
        .unwrap();
    assert!(
        alice_now.is_empty(),
        "Alice resurrected in Now query: {alice_now:?}"
    );

    let alice_parquet = db
        .query_native_with_options(
            "[:find ?n :where [1 :user/name ?n]]",
            QueryOptions {
                as_of: Some(4_500),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(
        alice_parquet.is_empty(),
        "Alice resurrected from Generation 1 compacted Parquet: {alice_parquet:?}"
    );

    // Generation 3: Overwrite Bob -> Bob-v2 -> compact
    db.transact_at(
        vec![Fact {
            e: 2,
            ident: ":user/name".into(),
            v: Value::String("Bob-v2".into()),
            op: true,
            cas_old_v: None,
            valid_time: None,
        }],
        5_000,
    )
    .await
    .unwrap();
    db.compact().await.unwrap();
    assert_eq!(db.world_view().compacted_files.len(), 1);
    assert!(db.world_view().volatile_files.is_empty());

    let bob_now = db
        .query_native("[:find ?n :where [2 :user/name ?n]]")
        .await
        .unwrap();
    assert_eq!(bob_now.len(), 1);
    assert_eq!(bob_now[0].get("n"), Some(&Value::String("Bob-v2".into())));

    let bob_parquet = db
        .query_native_with_options(
            "[:find ?n :where [2 :user/name ?n]]",
            QueryOptions {
                as_of: Some(5_500),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(bob_parquet.len(), 1);
    assert_eq!(
        bob_parquet[0].get("n"),
        Some(&Value::String("Bob-v2".into()))
    );

    db.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_2d_bitemporal_valid_and_tx_coordinates() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("wal");

    let mut schema = SchemaMap::new();
    schema.add_attribute(":employee/salary", ValueType::Int64, false);

    let db = MesoDb::open(&wal_path, schema, Config::default()).unwrap();

    // Tx 1 (tx_time = 1000): Assert (1, :employee/salary, 90_000) at valid_time = 100
    let r1 = db
        .transact_at(
            vec![Fact {
                e: 1,
                ident: ":employee/salary".into(),
                v: Value::Int64(90_000),
                op: true,
                cas_old_v: None,
                valid_time: Some(100),
            }],
            1_000,
        )
        .await
        .unwrap();
    assert_eq!(r1.tx_id, 1);

    // Tx 2 (tx_time = 2000): Retroactively assert (1, :employee/salary, 125_000) at valid_time = 500
    let r2 = db
        .transact_at(
            vec![Fact {
                e: 1,
                ident: ":employee/salary".into(),
                v: Value::Int64(125_000),
                op: true,
                cas_old_v: None,
                valid_time: Some(500),
            }],
            2_000,
        )
        .await
        .unwrap();
    assert_eq!(r2.tx_id, 2);

    // What did the system believe at Tx 1 for valid_time = 600? -> 90_000
    let at_tx1 = db
        .query_native_with_options(
            "[:find ?s :where [1 :employee/salary ?s]]",
            QueryOptions {
                as_of: Some(600),
                as_of_tx: Some(1),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(at_tx1.len(), 1);
    assert_eq!(at_tx1[0].get("s"), Some(&Value::Int64(90_000)));

    // What did the system believe at Tx 2 for valid_time = 600? -> 125_000
    let at_tx2 = db
        .query_native_with_options(
            "[:find ?s :where [1 :employee/salary ?s]]",
            QueryOptions {
                as_of: Some(600),
                as_of_tx: Some(2),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(at_tx2.len(), 1);
    assert_eq!(at_tx2[0].get("s"), Some(&Value::Int64(125_000)));

    db.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_cyclic_recursive_rules_end_to_end() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("wal");

    let mut schema = SchemaMap::new();
    schema.add_attribute_with_cardinality(":node/edge", ValueType::Ref, false, Cardinality::Many);

    let db = MesoDb::open(&wal_path, schema, Config::default()).unwrap();

    db.transact(vec![
        Fact {
            e: 1,
            ident: ":node/edge".into(),
            v: Value::Ref(2),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
        Fact {
            e: 2,
            ident: ":node/edge".into(),
            v: Value::Ref(3),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
        Fact {
            e: 3,
            ident: ":node/edge".into(),
            v: Value::Ref(1),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
    ])
    .await
    .unwrap();

    let rules = r"
        [[(path ?x ?y)
          [?x :node/edge ?y]]
         [(path ?x ?y)
          [?x :node/edge ?z]
          (path ?z ?y)]]
        ";

    let rows = db
        .query_native_with_options(
            "[:find ?x ?y :where (path ?x ?y)]",
            QueryOptions {
                rules: Some(rules.to_string()),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    // Transitive closure of 3-cycle 1 -> 2 -> 3 -> 1 has exactly 3 * 3 = 9 distinct pairs
    assert_eq!(rows.len(), 9);
    let mut pairs = BTreeSet::new();
    for row in rows {
        let (Some(Value::Ref(x)), Some(Value::Ref(y))) = (row.get("x"), row.get("y")) else {
            panic!("Expected Ref pairs, got {row:?}");
        };
        assert!(pairs.insert((*x, *y)));
    }
    for x in 1..=3 {
        for y in 1..=3 {
            assert!(pairs.contains(&(x, y)));
        }
    }

    db.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_retroactive_write_after_compact_does_not_shadow_now() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("wal");
    let db = MesoDb::open(&wal_path, test_schema(), Config::default()).unwrap();
    let a_name = db.world_view().schema.get_id(":user/name").unwrap();

    // 1. Assert "b" at tx_time = 1100 (valid_from = 1100)
    db.transact_at(
        vec![Fact {
            e: 6,
            ident: ":user/name".into(),
            v: Value::String("b".into()),
            op: true,
            cas_old_v: None,
            valid_time: None,
        }],
        1_100,
    )
    .await
    .unwrap();

    // 2. Compact (flushes to Tier-1 B+Trees and evicts RAM batch)
    db.compact().await.unwrap();

    // 3. Retroactive assert "a" at valid_from = 100 (tx_time = 1900)
    db.transact_at(
        vec![Fact {
            e: 6,
            ident: ":user/name".into(),
            v: Value::String("a".into()),
            op: true,
            cas_old_v: None,
            valid_time: Some(100),
        }],
        1_900,
    )
    .await
    .unwrap();

    // Now fast-path and Datalog query must still see "b"
    assert_eq!(
        db.world_view().now_get_one(6, a_name).unwrap(),
        Some(Value::String("b".into()))
    );
    let now_rows = db
        .query_native("[:find ?v :where [6 :user/name ?v]]")
        .await
        .unwrap();
    assert_eq!(now_rows.len(), 1);
    assert_eq!(now_rows[0].get("v"), Some(&Value::String("b".into())));

    // Point-in-time at 100 sees "a"; at 1100 sees "b"
    let at_100 = db
        .query_native_with_options(
            "[:find ?v :where [6 :user/name ?v]]",
            QueryOptions {
                as_of: Some(100),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(at_100.len(), 1);
    assert_eq!(at_100[0].get("v"), Some(&Value::String("a".into())));

    let at_1100 = db
        .query_native_with_options(
            "[:find ?v :where [6 :user/name ?v]]",
            QueryOptions {
                as_of: Some(1_100),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(at_1100.len(), 1);
    assert_eq!(at_1100[0].get("v"), Some(&Value::String("b".into())));

    // Flushing the retroactive write must also preserve "b" on disk
    db.flush().await.unwrap();
    assert_eq!(
        db.world_view().now_get_one(6, a_name).unwrap(),
        Some(Value::String("b".into()))
    );

    db.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_now_vt_persists_across_reopen_one_and_many() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("wal");

    {
        let db = MesoDb::open(&wal_path, test_schema(), Config::default()).unwrap();
        db.transact_at(
            vec![
                Fact {
                    e: 1,
                    ident: ":user/name".into(),
                    v: Value::String("current".into()),
                    op: true,
                    cas_old_v: None,
                    valid_time: None,
                },
                Fact {
                    e: 1,
                    ident: ":user/tag".into(),
                    v: Value::String("keep".into()),
                    op: true,
                    cas_old_v: None,
                    valid_time: None,
                },
                Fact {
                    e: 1,
                    ident: ":user/tag".into(),
                    v: Value::String("removed".into()),
                    op: true,
                    cas_old_v: None,
                    valid_time: None,
                },
            ],
            1_100,
        )
        .await
        .unwrap();
        db.transact_at(
            vec![Fact {
                e: 1,
                ident: ":user/tag".into(),
                v: Value::String("removed".into()),
                op: false,
                cas_old_v: None,
                valid_time: None,
            }],
            1_200,
        )
        .await
        .unwrap();
        db.flush().await.unwrap();
        db.shutdown().await.unwrap();
    }

    assert!(dir.path().join("now_vt.idx").exists());

    let db = MesoDb::open(&wal_path, test_schema(), Config::default()).unwrap();
    let a_name = db.world_view().schema.get_id(":user/name").unwrap();
    let a_tag = db.world_view().schema.get_id(":user/tag").unwrap();

    // Retroactive writes at valid_from = 100 after reopen must not shadow Now
    db.transact_at(
        vec![
            Fact {
                e: 1,
                ident: ":user/name".into(),
                v: Value::String("stale".into()),
                op: true,
                cas_old_v: None,
                valid_time: Some(100),
            },
            Fact {
                e: 1,
                ident: ":user/tag".into(),
                v: Value::String("keep".into()),
                op: false,
                cas_old_v: None,
                valid_time: Some(100),
            },
            Fact {
                e: 1,
                ident: ":user/tag".into(),
                v: Value::String("removed".into()),
                op: true,
                cas_old_v: None,
                valid_time: Some(100),
            },
        ],
        1_900,
    )
    .await
    .unwrap();

    assert_eq!(
        db.world_view().now_get_one(1, a_name).unwrap(),
        Some(Value::String("current".into()))
    );
    assert_eq!(
        db.world_view().now_get_many(1, a_tag).unwrap(),
        vec![Value::String("keep".into())]
    );

    // Flush after reopen must also keep Tier-1 B+Trees intact
    db.flush().await.unwrap();
    assert_eq!(
        db.world_view().now_get_one(1, a_name).unwrap(),
        Some(Value::String("current".into()))
    );
    assert_eq!(
        db.world_view().now_get_many(1, a_tag).unwrap(),
        vec![Value::String("keep".into())]
    );

    db.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_now_vt_rehydrates_when_index_file_missing_or_corrupt() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("wal");

    {
        let db = MesoDb::open(&wal_path, test_schema(), Config::default()).unwrap();
        db.transact_at(
            vec![
                Fact {
                    e: 2,
                    ident: ":user/name".into(),
                    v: Value::String("v1".into()),
                    op: true,
                    cas_old_v: None,
                    valid_time: None,
                },
                Fact {
                    e: 2,
                    ident: ":user/tag".into(),
                    v: Value::String("t1".into()),
                    op: true,
                    cas_old_v: None,
                    valid_time: None,
                },
            ],
            1_000,
        )
        .await
        .unwrap();
        db.flush().await.unwrap();

        db.transact_at(
            vec![
                Fact {
                    e: 2,
                    ident: ":user/name".into(),
                    v: Value::String("v2".into()),
                    op: true,
                    cas_old_v: None,
                    valid_time: None,
                },
                Fact {
                    e: 2,
                    ident: ":user/tag".into(),
                    v: Value::String("t1".into()),
                    op: false,
                    cas_old_v: None,
                    valid_time: None,
                },
            ],
            1_200,
        )
        .await
        .unwrap();
        db.compact().await.unwrap();

        db.transact_at(
            vec![Fact {
                e: 2,
                ident: ":user/age".into(),
                v: Value::Int64(99),
                op: true,
                cas_old_v: None,
                valid_time: None,
            }],
            1_400,
        )
        .await
        .unwrap();
        db.flush().await.unwrap();
        db.shutdown().await.unwrap();
    }

    // Case 1: missing now_vt.idx -> hydrate from compacted + volatile Parquet files
    std::fs::remove_file(dir.path().join("now_vt.idx")).unwrap();
    {
        let db = MesoDb::open(&wal_path, test_schema(), Config::default()).unwrap();
        let view = db.world_view();
        let a_name = view.schema.get_id(":user/name").unwrap();
        let a_tag = view.schema.get_id(":user/tag").unwrap();
        let a_age = view.schema.get_id(":user/age").unwrap();

        assert_eq!(view.persisted_now_vt.one.get(&(2, a_name)), Some(&1_200));
        assert_eq!(view.persisted_now_vt.one.get(&(2, a_age)), Some(&1_400));
        assert_eq!(
            view.persisted_now_vt
                .many
                .get(&(2, a_tag, hash_value(&Value::String("t1".into())))),
            Some(&1_200)
        );
        db.shutdown().await.unwrap();
    }

    // Case 2: corrupted now_vt.idx -> falls back to Parquet hydration cleanly
    std::fs::write(dir.path().join("now_vt.idx"), b"CORRUPT_HEADER").unwrap();
    {
        let db = MesoDb::open(&wal_path, test_schema(), Config::default()).unwrap();
        let a_name = db.world_view().schema.get_id(":user/name").unwrap();
        let a_tag = db.world_view().schema.get_id(":user/tag").unwrap();

        db.transact_at(
            vec![
                Fact {
                    e: 2,
                    ident: ":user/name".into(),
                    v: Value::String("old".into()),
                    op: true,
                    cas_old_v: None,
                    valid_time: Some(100),
                },
                Fact {
                    e: 2,
                    ident: ":user/tag".into(),
                    v: Value::String("t1".into()),
                    op: true,
                    cas_old_v: None,
                    valid_time: Some(100),
                },
            ],
            2_000,
        )
        .await
        .unwrap();

        assert_eq!(
            db.world_view().now_get_one(2, a_name).unwrap(),
            Some(Value::String("v2".into()))
        );
        assert!(db.world_view().now_get_many(2, a_tag).unwrap().is_empty());

        db.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn test_transactor_cas_and_unique_respect_persisted_now_vt_after_reopen() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("wal");

    {
        let db = MesoDb::open(&wal_path, test_schema(), Config::default()).unwrap();
        db.transact_at(
            vec![
                Fact {
                    e: 1,
                    ident: ":user/age".into(),
                    v: Value::Int64(10),
                    op: true,
                    cas_old_v: None,
                    valid_time: None,
                },
                Fact {
                    e: 1,
                    ident: ":user/email".into(),
                    v: Value::String("alice@example.com".into()),
                    op: true,
                    cas_old_v: None,
                    valid_time: None,
                },
            ],
            1_100,
        )
        .await
        .unwrap();
        db.flush().await.unwrap();
        db.shutdown().await.unwrap();
    }

    let db = MesoDb::open(&wal_path, test_schema(), Config::default()).unwrap();

    // Retroactive writes at valid_from = 100 touch in-memory indices with mem_vt < disk_vt
    db.transact_at(
        vec![
            Fact {
                e: 1,
                ident: ":user/age".into(),
                v: Value::Int64(5),
                op: true,
                cas_old_v: None,
                valid_time: Some(100),
            },
            Fact {
                e: 1,
                ident: ":user/email".into(),
                v: Value::String("old@example.com".into()),
                op: true,
                cas_old_v: None,
                valid_time: Some(100),
            },
        ],
        1_900,
    )
    .await
    .unwrap();

    // CAS expecting the stale retroactive value (5) at Now (2000) MUST fail
    let bad_cas = db
        .transact_at(
            vec![Fact {
                e: 1,
                ident: ":user/age".into(),
                v: Value::Int64(20),
                op: true,
                cas_old_v: Some(Value::Int64(5)),
                valid_time: None,
            }],
            2_000,
        )
        .await;
    assert!(bad_cas.is_err());

    // CAS expecting the persisted Now value (10) at Now (2100) MUST succeed
    db.transact_at(
        vec![Fact {
            e: 1,
            ident: ":user/age".into(),
            v: Value::Int64(20),
            op: true,
            cas_old_v: Some(Value::Int64(10)),
            valid_time: None,
        }],
        2_100,
    )
    .await
    .unwrap();

    let a_age = db.world_view().schema.get_id(":user/age").unwrap();
    assert_eq!(
        db.world_view().now_get_one(1, a_age).unwrap(),
        Some(Value::Int64(20))
    );

    // Entity 2 claiming Entity 1's persisted unique email at Now (2200) MUST fail
    let dup_email = db
        .transact_at(
            vec![Fact {
                e: 2,
                ident: ":user/email".into(),
                v: Value::String("alice@example.com".into()),
                op: true,
                cas_old_v: None,
                valid_time: None,
            }],
            2_200,
        )
        .await;
    assert!(matches!(
        dup_email,
        Err(MesoError::UniqueConstraintViolation { owner: 1, .. })
    ));

    db.shutdown().await.unwrap();
}

#[test]
fn test_decode_now_vt_bytes_roundtrip_and_corruption() {
    let dir = tempdir().unwrap();
    let mut tracker = NowVtTracker::default();
    tracker.one.insert((1, 10), 1_100);
    tracker.one.insert((6, 2), -50);
    tracker
        .many
        .insert((1, 4, 0xdead_beef_cafe_babe_u128), 2_500);

    MesoDb::persist_now_vt(dir.path(), &tracker).unwrap();
    let bytes = std::fs::read(dir.path().join("now_vt.idx")).unwrap();

    let decoded = MesoDb::decode_now_vt_bytes(&bytes).expect("valid payload must decode");
    assert_eq!(decoded.one, tracker.one);
    assert_eq!(decoded.many, tracker.many);

    // Reject bad magic
    let mut bad_magic = bytes.clone();
    bad_magic[0] = b'X';
    assert!(MesoDb::decode_now_vt_bytes(&bad_magic).is_none());

    // Reject truncated payload
    assert!(MesoDb::decode_now_vt_bytes(&bytes[..bytes.len() - 1]).is_none());

    // Reject trailing garbage
    let mut trailing = bytes;
    trailing.push(0);
    assert!(MesoDb::decode_now_vt_bytes(&trailing).is_none());
}

fn phase5a_db_schema() -> SchemaMap {
    let mut schema = SchemaMap::new();
    schema.add_attribute(":user/name", ValueType::String, false);
    schema.add_attribute_full(
        ":user/email",
        ValueType::String,
        UniqueMode::Identity,
        Cardinality::One,
        false,
        false,
    );
    schema.add_attribute_full(
        ":user/ssn",
        ValueType::String,
        UniqueMode::Value,
        Cardinality::One,
        false,
        false,
    );
    schema.add_attribute_full(
        ":user/address",
        ValueType::Ref,
        UniqueMode::None,
        Cardinality::One,
        true,
        false,
    );
    schema.add_attribute(":address/city", ValueType::String, false);
    schema.add_attribute(":user/friend", ValueType::Ref, false);
    schema.add_attribute(":user/status", ValueType::String, false);
    schema.add_attribute_full(
        ":user/tag",
        ValueType::String,
        UniqueMode::None,
        Cardinality::Many,
        false,
        false,
    );
    schema.add_attribute_full(
        ":user/item",
        ValueType::Ref,
        UniqueMode::None,
        Cardinality::Many,
        true,
        false,
    );
    schema.add_attribute(":item/sku", ValueType::String, false);
    schema
}

#[tokio::test]
async fn test_phase5a_transact_schema_full_and_attribute_spec_builder() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("wal");

    {
        let db = MesoDb::open(&wal_path, SchemaMap::new(), Config::default()).unwrap();
        let added = db
            .transact_schema_full(vec![
                AttributeSpec::new(":acct/handle", ValueType::String).unique(UniqueMode::Identity),
                AttributeSpec::new(":acct/profile", ValueType::Ref)
                    .cardinality(Cardinality::One)
                    .is_component(true)
                    .no_history(true),
            ])
            .await
            .unwrap();
        assert_eq!(added.len(), 2);
        assert_eq!(added[0].unique, UniqueMode::Identity);
        assert!(added[1].is_component);
        assert!(added[1].no_history);

        let view = db.world_view();
        assert_eq!(
            view.schema.get_by_ident(":acct/handle").unwrap().unique,
            UniqueMode::Identity
        );
        assert!(view.next_tx_id >= 3);
        db.shutdown().await.unwrap();
    }

    let reopened = MesoDb::open(&wal_path, SchemaMap::new(), Config::default()).unwrap();
    let profile = reopened
        .world_view()
        .schema
        .get_by_ident(":acct/profile")
        .unwrap();
    assert!(profile.is_component);
    assert!(profile.no_history);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_phase5a_legacy_transact_schema_maps_to_unique_value() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("wal");
    let db = MesoDb::open(&wal_path, SchemaMap::new(), Config::default()).unwrap();

    let added = db
        .transact_schema(vec![
            AttributeDefinition {
                ident: ":legacy/id".into(),
                value_type: ValueType::String,
                is_unique: true,
                cardinality: Cardinality::One,
            },
            AttributeDefinition {
                ident: ":legacy/tag".into(),
                value_type: ValueType::String,
                is_unique: false,
                cardinality: Cardinality::Many,
            },
        ])
        .await
        .unwrap();

    assert_eq!(added[0].unique, UniqueMode::Value);
    assert!(!added[0].is_component);
    assert_eq!(added[1].unique, UniqueMode::None);
    assert_eq!(added[1].cardinality, Cardinality::Many);
    db.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_phase5a_tempids_and_nested_maps_end_to_end() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("wal");
    let db = MesoDb::open(&wal_path, phase5a_db_schema(), Config::default()).unwrap();

    let report = db
        .transact_edn(
            r#"[
                {:db/id "alice"
                 :user/name "Alice"
                 :user/address {:address/city "Phoenix"}
                 :user/item #{{:item/sku "SKU-1"} {:item/sku "SKU-2"}}}
                {:db/id -1
                 :user/name "Bob"
                 :user/friend "alice"}
            ]"#,
        )
        .await
        .unwrap();

    let alice_id = *report.tempids.get("alice").expect("alice tempid mapped");
    let bob_id = *report.tempids.get("-1").expect("-1 tempid mapped");
    assert_ne!(alice_id, bob_id);
    assert!(alice_id >= crate::transactor::MIN_AUTO_ENTITY_ID);
    assert!(bob_id >= crate::transactor::MIN_AUTO_ENTITY_ID);

    // Traverse Bob -> Alice -> Address -> City
    let rows = db
        .query_native(
            "[:find ?city :where [?b :user/name \"Bob\"] [?b :user/friend ?a] [?a :user/address ?addr] [?addr :address/city ?city]]",
        )
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get("city"), Some(&Value::String("Phoenix".into())));

    // Verify set of nested component item maps linked to Alice
    let skus = db
        .query_native(
            "[:find ?sku :where [?a :user/name \"Alice\"] [?a :user/item ?i] [?i :item/sku ?sku]]",
        )
        .await
        .unwrap();
    let mut got_skus: Vec<String> = skus
        .into_iter()
        .filter_map(|r| match r.get("sku") {
            Some(Value::String(s)) => Some(s.clone()),
            _ => None,
        })
        .collect();
    got_skus.sort();
    assert_eq!(got_skus, vec!["SKU-1", "SKU-2"]);

    db.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_phase5a_lookup_refs_and_unique_identity_upserts() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("wal");
    let db = MesoDb::open(&wal_path, phase5a_db_schema(), Config::default()).unwrap();

    let r1 = db
        .transact_edn(
            r#"[{:db/id "a1" :user/email "a@b.com" :user/ssn "000-00-0001" :user/name "Alice"}]"#,
        )
        .await
        .unwrap();
    let alice_id = r1.tempids["a1"];

    // Upsert via TempID + :user/email (:db.unique/identity) updates existing entity without duplicate
    let r2 = db
        .transact_edn(
            r#"[
                {:db/id "a2" :user/email "a@b.com" :user/name "Alice-Upserted"}
                [:db/add [:user/email "a@b.com"] :user/status "verified"]
            ]"#,
        )
        .await
        .unwrap();
    assert_eq!(r2.tempids["a2"], alice_id);

    let names = db
        .query_native("[:find ?e ?n ?s :where [?e :user/email \"a@b.com\"] [?e :user/name ?n] [?e :user/status ?s]]")
        .await
        .unwrap();
    assert_eq!(names.len(), 1);
    assert_eq!(names[0].get("e"), Some(&Value::Ref(alice_id)));
    assert_eq!(
        names[0].get("n"),
        Some(&Value::String("Alice-Upserted".into()))
    );
    assert_eq!(names[0].get("s"), Some(&Value::String("verified".into())));

    // UniqueMode::Value (:user/ssn) MUST still error on conflict
    let ssn_err = db
        .transact_edn(r#"[{:db/id "dup" :user/ssn "000-00-0001" :user/name "Clone"}]"#)
        .await;
    assert!(matches!(
        ssn_err,
        Err(MesoError::UniqueConstraintViolation { owner, .. }) if owner == alice_id
    ));

    db.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_phase5a_edn_cas_and_cascading_retract_entity_with_vaet_cleanup() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("wal");
    let db = MesoDb::open(&wal_path, phase5a_db_schema(), Config::default()).unwrap();

    let r1 = db
        .transact_edn(
            r#"[
                {:db/id "alice"
                 :user/email "alice@phx.io"
                 :user/name "Alice"
                 :user/address {:db/id "addr" :address/city "Phoenix"}}
                {:db/id "bob"
                 :user/name "Bob"
                 :user/friend "alice"}
            ]"#,
        )
        .await
        .unwrap();
    let alice_id = r1.tempids["alice"];
    let addr_id = r1.tempids["addr"];
    let bob_id = r1.tempids["bob"];

    // [:db/cas e a nil "init"] -> [:db/cas e a "init" "next"] -> wrong old-v fails
    db.transact_edn(r#"[[:db/cas [:user/email "alice@phx.io"] :user/status nil "init"]]"#)
        .await
        .unwrap();
    db.transact_edn(r#"[[:db/cas [:user/email "alice@phx.io"] :user/status "init" "next"]]"#)
        .await
        .unwrap();
    assert!(
        db.transact_edn(r#"[[:db/cas [:user/email "alice@phx.io"] :user/status "wrong" "fail"]]"#)
            .await
            .is_err()
    );

    let status_rows = db
        .query_native("[:find ?s :where [?e :user/email \"alice@phx.io\"] [?e :user/status ?s]]")
        .await
        .unwrap();
    assert_eq!(status_rows.len(), 1);
    assert_eq!(status_rows[0].get("s"), Some(&Value::String("next".into())));

    // Flush to disk so cascading RetractEntity exercises persisted EAVT + persisted VAET
    db.flush().await.unwrap();

    db.transact_edn(r#"[[:db/retractEntity [:user/email "alice@phx.io"]]]"#)
        .await
        .unwrap();

    let view = db.world_view();
    assert!(view.now_scan_entity(alice_id).unwrap().is_empty());
    assert!(view.now_scan_entity(addr_id).unwrap().is_empty());
    assert!(view.now_get_all_reverse_refs(alice_id).unwrap().is_empty());

    // Bob's incoming :user/friend ref to Alice is gone, while Bob's :user/name survives
    let a_friend = view.schema.get_id(":user/friend").unwrap();
    let a_name = view.schema.get_id(":user/name").unwrap();
    assert_eq!(view.now_get_one(bob_id, a_friend).unwrap(), None);
    assert_eq!(
        view.now_get_one(bob_id, a_name).unwrap(),
        Some(Value::String("Bob".into()))
    );

    db.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_phase5a_transact_edn_at_retract_range_and_zero_datom_allocator_sync() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("wal");
    let db = MesoDb::open(&wal_path, phase5a_db_schema(), Config::default()).unwrap();

    db.transact_edn_at(r#"[[:db/add 1 :user/status "active"]]"#, 1_000)
        .await
        .unwrap();
    db.transact_edn_at(r"[[:db/retractRange 1 :user/status 1500 2500]]", 3_000)
        .await
        .unwrap();

    let at_2000 = db
        .query_native_with_options(
            "[:find ?s :where [1 :user/status ?s]]",
            QueryOptions {
                as_of: Some(2_000),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(at_2000.is_empty());

    let at_2600 = db
        .query_native_with_options(
            "[:find ?s :where [1 :user/status ?s]]",
            QueryOptions {
                as_of: Some(2_600),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(at_2600.len(), 1);
    assert_eq!(at_2600[0].get("s"), Some(&Value::String("active".into())));

    // Zero-datom TempID op (retracting unset attr on fresh tempid) still syncs WorldView.next_entity_id
    let before_next = db.world_view().next_entity_id;
    let rep = db
        .transact_ops(vec![TxOp::Retract {
            e: crate::transactor::EntityRef::TempId("ephemeral".into()),
            ident: ":user/status".into(),
            v: crate::transactor::TxValue::Literal(Value::String("never-set".into())),
            valid_time: None,
        }])
        .await
        .unwrap();
    assert_eq!(rep.datoms_written, 0);
    assert_eq!(db.world_view().next_entity_id, before_next + 1);

    db.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_phase5a_now_get_all_reverse_refs_merges_disk_and_ram() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("wal");
    let db = MesoDb::open(&wal_path, phase5a_db_schema(), Config::default()).unwrap();
    let a_friend = db.world_view().schema.get_id(":user/friend").unwrap();
    let a_addr = db.world_view().schema.get_id(":user/address").unwrap();

    // Seed two incoming refs on disk (10 -friend-> 50, 11 -address-> 50)
    db.transact_edn(
        r"[
            [:db/add 10 :user/friend 50]
            [:db/add 11 :user/address 50]
        ]",
    )
    .await
    .unwrap();
    db.flush().await.unwrap();

    // In RAM: retract 10 -friend-> 50, add 12 -friend-> 50
    db.transact_edn(
        r"[
            [:db/retract 10 :user/friend 50]
            [:db/add 12 :user/friend 50]
        ]",
    )
    .await
    .unwrap();

    let all_refs = db.world_view().now_get_all_reverse_refs(50).unwrap();
    assert_eq!(all_refs, vec![(11, a_addr), (12, a_friend)]);

    db.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_phase5a_persisted_vaet_wired_after_reopen_for_retract_entity() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("wal");

    {
        let db = MesoDb::open(&wal_path, phase5a_db_schema(), Config::default()).unwrap();
        db.transact_edn(
            r#"[
                [:db/add 1 :user/name "Target"]
                [:db/add 2 :user/friend 1]
            ]"#,
        )
        .await
        .unwrap();
        db.flush().await.unwrap();
        db.shutdown().await.unwrap();
    }

    // Reopen cleanly (WAL checkpointed -> incoming ref exists on persisted VAET)
    let db = MesoDb::open(&wal_path, phase5a_db_schema(), Config::default()).unwrap();
    db.transact_edn(r"[[:db/retractEntity 1]]").await.unwrap();

    let a_friend = db.world_view().schema.get_id(":user/friend").unwrap();
    assert_eq!(db.world_view().now_get_one(2, a_friend).unwrap(), None);
    assert!(
        db.world_view()
            .now_get_all_reverse_refs(1)
            .unwrap()
            .is_empty()
    );

    db.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_phase5a_zero_io_speculative_with_chaining_and_live_isolation() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("wal");
    let db = MesoDb::open(&wal_path, phase5a_db_schema(), Config::default()).unwrap();

    db.transact_edn(
        r#"[
            [:db/add 1 :user/name "Alice-Live"]
            [:db/add 1 :user/ssn "123"]
        ]"#,
    )
    .await
    .unwrap();
    let wal_len_before = std::fs::metadata(&wal_path).unwrap().len();

    // First speculative fork: mutate Entity 1, add Entity 2, free Entity 1's unique SSN
    let spec1 = db
        .with(vec![
            TxOp::Add {
                e: crate::transactor::EntityRef::Id(1),
                ident: ":user/name".into(),
                v: crate::transactor::TxValue::Literal(Value::String("Alice-Spec1".into())),
                valid_time: None,
            },
            TxOp::Add {
                e: crate::transactor::EntityRef::Id(2),
                ident: ":user/name".into(),
                v: crate::transactor::TxValue::Literal(Value::String("Bob-Spec1".into())),
                valid_time: None,
            },
            TxOp::Retract {
                e: crate::transactor::EntityRef::Id(1),
                ident: ":user/ssn".into(),
                v: crate::transactor::TxValue::Literal(Value::String("123".into())),
                valid_time: None,
            },
        ])
        .unwrap();

    let spec1_rows = spec1
        .query_native("[:find ?e ?n :where [?e :user/name ?n]]")
        .await
        .unwrap();
    assert_eq!(spec1_rows.len(), 2);

    // Chain spec2 on top of spec1 (claims retracted unique SSN "123" on Entity 2 immediately)
    let spec2 = spec1
        .with(vec![
            TxOp::Add {
                e: crate::transactor::EntityRef::Id(2),
                ident: ":user/ssn".into(),
                v: crate::transactor::TxValue::Literal(Value::String("123".into())),
                valid_time: None,
            },
            TxOp::Add {
                e: crate::transactor::EntityRef::Id(1),
                ident: ":user/name".into(),
                v: crate::transactor::TxValue::Literal(Value::String("Alice-Spec2".into())),
                valid_time: None,
            },
        ])
        .unwrap();

    // Verify all SpeculativeDb query & history formats
    let s2_batches = spec2
        .query("[:find ?n :where [1 :user/name ?n]]")
        .await
        .unwrap();
    assert!(!s2_batches.is_empty());

    let s2_json = spec2
        .query_json("[:find ?n :where [1 :user/name ?n]]")
        .await
        .unwrap();
    assert!(s2_json.contains("Alice-Spec2"));

    let s2_edn = spec2
        .query_edn("[:find ?s :where [2 :user/ssn ?s]]")
        .await
        .unwrap();
    assert!(s2_edn.contains("123"));

    let s2_hist = spec2
        .history_native("[:find ?n :where [1 :user/name ?n]]")
        .await
        .unwrap();
    assert!(s2_hist.len() >= 3);

    // spec1 remains completely isolated from spec2
    let spec1_check = spec1
        .query_native("[:find ?n :where [1 :user/name ?n]]")
        .await
        .unwrap();
    assert_eq!(
        spec1_check[0].get("n"),
        Some(&Value::String("Alice-Spec1".into()))
    );

    // Live DB is 100% untouched: zero WAL growth, original query state unchanged
    assert_eq!(std::fs::metadata(&wal_path).unwrap().len(), wal_len_before);
    let live_rows = db
        .query_native("[:find ?e ?n :where [?e :user/name ?n]]")
        .await
        .unwrap();
    assert_eq!(live_rows.len(), 1);
    assert_eq!(
        live_rows[0].get("n"),
        Some(&Value::String("Alice-Live".into()))
    );

    db.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_phase5a_speculative_with_edn_retract_jit_bitmap_mask_and_future_watermark() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("wal");
    let db = MesoDb::open(&wal_path, phase5a_db_schema(), Config::default()).unwrap();

    // Commit at a synthetic future timestamp higher than wall-clock time, then flush to BitmapStore
    let future_base_ts = current_unix_micros() + 1_000_000_000;
    db.transact_edn_at(
        r#"[
            {:db/id 1 :user/name "Alice" :user/tag "vip"}
            {:db/id 2 :user/name "Bob" :user/tag "vip"}
        ]"#,
        future_base_ts,
    )
    .await
    .unwrap();
    db.flush().await.unwrap();

    // Speculative EDN fork: retract Entity 1 AND add JIT attribute :user/nick on Entity 2
    let spec = db
        .with_edn(
            r#"[
                [:db/retractEntity 1]
                [:db/add 2 :user/nick "Bobby"]
            ]"#,
        )
        .unwrap();

    assert!(
        spec.tx_report.timestamp > future_base_ts,
        "Speculative timestamp must advance strictly past last_tx_time"
    );

    // Bitmap-backed query on :user/tag "vip" must mask out speculatively retracted Entity 1
    let vips = spec
        .query_native("[:find ?e :where [?e :user/tag \"vip\"]]")
        .await
        .unwrap();
    assert_eq!(vips.len(), 1);
    assert_eq!(vips[0].get("e"), Some(&Value::Ref(2)));

    // Speculative JIT attribute is queryable on spec, absent on live DB
    let nicks = spec
        .query_native("[:find ?k :where [2 :user/nick ?k]]")
        .await
        .unwrap();
    assert_eq!(nicks.len(), 1);
    assert_eq!(nicks[0].get("k"), Some(&Value::String("Bobby".into())));
    assert!(!db.world_view().schema.contains_ident(":user/nick"));

    // Live DB still sees both VIPs
    let live_vips = db
        .query_native("[:find ?e :where [?e :user/tag \"vip\"]]")
        .await
        .unwrap();
    assert_eq!(live_vips.len(), 2);

    db.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_phase5a_gdpr_evict_full_cross_tier_erasure_and_reopen() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("wal");

    {
        let db = MesoDb::open(&wal_path, phase5a_db_schema(), Config::default()).unwrap();

        // Batch 1 -> flush (volatile part 1)
        db.transact_edn(
            r#"[
                {:db/id 99 :user/name "Secret99-V1" :user/email "secret99@gdpr.test" :user/tag "shared-tag"}
                {:db/id 100 :user/name "Friend100" :user/friend 99}
                {:db/id 101 :user/name "Keep101" :user/email "keep101@gdpr.test" :user/tag "shared-tag"}
            ]"#,
        )
        .await
        .unwrap();
        db.flush().await.unwrap();

        // Batch 2 -> flush + compact (creates compacted-*.parquet + retract-*.parquet sidecar)
        db.transact_edn(
            r#"[
                [:db/add 99 :user/name "Secret99-V2"]
                {:db/id 102 :user/name "Keep102"}
            ]"#,
        )
        .await
        .unwrap();
        db.compact().await.unwrap();

        // Batch 3 -> leave in RAM unflushed before eviction!
        db.transact_edn(r#"[[:db/add 99 :user/name "Secret99-RAM"]]"#)
            .await
            .unwrap();

        // Execute full physical GDPR eviction of Entity 99
        db.evict(99).await.unwrap();

        let view = db.world_view();
        let a_name = view.schema.get_id(":user/name").unwrap();
        let a_email = view.schema.get_id(":user/email").unwrap();
        let a_friend = view.schema.get_id(":user/friend").unwrap();
        let a_tag = view.schema.get_id(":user/tag").unwrap();

        // 1. Live query & history show ZERO traces of Entity 99
        assert!(
            db.query_native("[:find ?v :where [99 :user/name ?v]]")
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            db.query_native("[:find ?e :where [?e :user/friend 99]]")
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            db.history_native("[:find ?v :where [99 :user/name ?v]]")
                .await
                .unwrap()
                .is_empty()
        );

        // 2. Quartet B+Trees & BitmapStore show ZERO traces of Entity 99 or Ref(99)
        assert!(view.eavt_index.scan_entity(99).unwrap().is_empty());
        assert!(
            view.aevt_index
                .scan_attr(a_name)
                .unwrap()
                .iter()
                .all(|(e, _)| *e != 99)
        );
        assert!(
            view.avet_index
                .get_exact(a_email, &Value::String("secret99@gdpr.test".into()))
                .unwrap()
                .is_empty()
        );
        assert!(view.vaet_index.get_all_reverse_refs(99).unwrap().is_empty());

        let tag_bm = view
            .bitmap_index
            .get(a_tag, &Value::String("shared-tag".into()))
            .unwrap()
            .expect("survivor 101 must remain in shared-tag bitmap");
        assert!(!tag_bm.contains(99));
        assert!(tag_bm.contains(101));
        assert!(
            view.bitmap_index
                .get(a_friend, &Value::Ref(99))
                .unwrap()
                .is_none()
        );
        assert!(view.persisted_now_vt.one.keys().all(|&(e, _)| e != 99));

        // 3. Survivors 100, 101, 102 remain intact
        assert_eq!(
            view.now_get_one(100, a_name).unwrap(),
            Some(Value::String("Friend100".into()))
        );
        assert_eq!(view.now_get_one(100, a_friend).unwrap(), None);
        assert_eq!(
            view.now_get_one(101, a_name).unwrap(),
            Some(Value::String("Keep101".into()))
        );
        assert_eq!(
            view.now_get_one(102, a_name).unwrap(),
            Some(Value::String("Keep102".into()))
        );

        // 4. Physical disk bytes across WAL, B+Trees, and Bitmaps have ZERO traces of PII strings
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
                !raw.windows(8).any(|w| w == b"Secret99"),
                "Found Secret99 bytes in {fname}"
            );
            assert!(
                !raw.windows(18).any(|w| w == b"secret99@gdpr.test"),
                "Found secret99@gdpr.test bytes in {fname}"
            );
        }

        // 5. All Parquet files on disk contain ZERO rows touching Entity 99
        for entry in std::fs::read_dir(dir.path().join("parquet")).unwrap() {
            let p = entry.unwrap().path();
            if p.extension().and_then(|s| s.to_str()) == Some("parquet") {
                let (rows, retracts) = crate::storage::read_parquet_with_sidecar(&p).unwrap();
                for r in rows.into_iter().chain(retracts.unwrap_or_default()) {
                    assert_ne!(r.e, 99, "Entity 99 survived in {p:?}");
                    assert_ne!(r.v, Value::Ref(99), "Ref(99) survived in {p:?}");
                }
            }
        }

        db.shutdown().await.unwrap();
    }

    // 6. Direct WAL recovery check
    {
        let mut wal = crate::wal::Wal::open(&wal_path).unwrap();
        for entry in wal.recover().unwrap() {
            if let crate::wal::WalEntry::DataBatch(datoms) = entry {
                for d in datoms {
                    assert_ne!(d.e, 99);
                    assert_ne!(d.v, Value::Ref(99));
                }
            }
        }
    }

    // 7. Reopened DB shows zero traces of 99, allows reusing its email, and preserves survivors
    let reopened = MesoDb::open(&wal_path, phase5a_db_schema(), Config::default()).unwrap();
    assert!(
        reopened
            .query_native("[:find ?v :where [99 :user/name ?v]]")
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        reopened
            .history_native("[:find ?v :where [99 :user/name ?v]]")
            .await
            .unwrap()
            .is_empty()
    );

    let survivors = reopened
        .query_native("[:find ?e :where [?e :user/name _]]")
        .await
        .unwrap();
    assert_eq!(survivors.len(), 3);

    // Email freed by GDPR eviction can be assigned to a brand-new entity cleanly
    reopened
        .transact_edn(r#"[{:db/id 200 :user/email "secret99@gdpr.test" :user/name "Reused"}]"#)
        .await
        .unwrap();

    reopened.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_phase5a_speculative_snapshot_survives_live_evict_and_reaps_on_drop() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("wal");
    let db = MesoDb::open(&wal_path, phase5a_db_schema(), Config::default()).unwrap();

    db.transact_edn(
        r#"[
            {:db/id 1 :user/name "PinnedEntity"}
            {:db/id 2 :user/name "Survivor"}
        ]"#,
    )
    .await
    .unwrap();
    db.flush().await.unwrap();

    let orig_volatile = db.world_view().volatile_files[0].clone();
    assert!(orig_volatile.exists());

    // Pin a SpeculativeDb fork holding the old manifest Arc
    let pinned_spec = db.with(vec![]).unwrap();

    // Evict Entity 1 on the live DB -> publishes _g1 file and retires orig_volatile safely
    db.evict(1).await.unwrap();

    // Live DB no longer sees Entity 1, while pinned_spec STILL reads orig_volatile cleanly!
    assert!(
        db.query_native("[:find ?n :where [1 :user/name ?n]]")
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        orig_volatile.exists(),
        "Retired Parquet file must stay alive while SpeculativeDb pins old manifest"
    );
    let pinned_rows = pinned_spec
        .query_native("[:find ?n :where [1 :user/name ?n]]")
        .await
        .unwrap();
    assert_eq!(pinned_rows.len(), 1);
    assert_eq!(
        pinned_rows[0].get("n"),
        Some(&Value::String("PinnedEntity".into()))
    );

    // Drop the pinned snapshot and wake worker -> retired Parquet file is reaped
    drop(pinned_spec);
    db.flush().await.unwrap();
    assert!(
        !orig_volatile.exists(),
        "Retired Parquet file must be deleted once strong_count drops to 1"
    );

    db.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_phase5a_scan_manifest_gcs_older_generations_and_open_cleans_tmp_files() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("wal");
    let pq_dir = dir.path().join("parquet");
    std::fs::create_dir_all(&pq_dir).unwrap();

    // Simulate crash leftovers: superseded _g0 + newer _g2, orphan retract, and stale .tmp files
    let g0 = pq_dir.join("compacted-000000000005.parquet");
    let g0_ret = pq_dir.join("retract-000000000005.parquet");
    let g2 = pq_dir.join("compacted-000000000005_g2.parquet");
    let p0 = pq_dir.join("part-000000000006.parquet");
    let p1 = pq_dir.join("part-000000000006_g1.parquet");
    let pq_tmp = pq_dir.join("part-000000000007.parquet.tmp");
    for f in [&g0, &g0_ret, &g2, &p0, &p1, &pq_tmp] {
        std::fs::write(f, b"stub").unwrap();
    }

    let (compacted, volatile, max_tx) = MesoDb::scan_parquet_manifest(&pq_dir);
    assert_eq!(compacted, vec![g2.clone()]);
    assert_eq!(volatile, vec![p1.clone()]);
    assert_eq!(max_tx, 6);
    assert!(!g0.exists());
    assert!(!g0_ret.exists());
    assert!(!p0.exists());
    assert!(!pq_tmp.exists());

    // Remove stub parquet files before opening a real DB, then plant stale .idx.tmp + wal.tmp
    std::fs::remove_file(&g2).unwrap();
    std::fs::remove_file(&p1).unwrap();
    let stale_files = [
        dir.path().join("eavt.idx.tmp"),
        dir.path().join("aevt.idx.tmp"),
        dir.path().join("avet.idx.tmp"),
        dir.path().join("vaet.idx.tmp"),
        dir.path().join("bitmaps.idx.tmp"),
        dir.path().join("now_vt.idx.tmp"),
        wal_path.with_extension("tmp"),
    ];
    for f in &stale_files {
        std::fs::write(f, b"stale").unwrap();
    }

    let db = MesoDb::open(&wal_path, phase5a_db_schema(), Config::default()).unwrap();
    for f in &stale_files {
        assert!(!f.exists(), "Stale tmp file {f:?} must be cleaned on open");
    }
    db.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_phase5a_evict_ram_only_absent_and_post_eviction_reinsert() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("wal");
    let db = MesoDb::open(&wal_path, phase5a_db_schema(), Config::default()).unwrap();

    // Evicting an entity that never existed is a safe no-op
    db.evict(404).await.unwrap();

    // Transact Entity 55 (unflushed RAM only) -> evict immediately
    db.transact_edn(r#"[{:db/id 55 :user/name "Ephemeral55"}]"#)
        .await
        .unwrap();
    db.evict(55).await.unwrap();
    assert!(
        db.query_native("[:find ?n :where [55 :user/name ?n]]")
            .await
            .unwrap()
            .is_empty()
    );

    // Re-inserting Entity 55 AFTER eviction (tx_id >= cutoff_tx_id) must persist cleanly across flush
    db.transact_edn(r#"[{:db/id 55 :user/name "Reborn55"}]"#)
        .await
        .unwrap();
    db.flush().await.unwrap();

    let rows = db
        .query_native("[:find ?n :where [55 :user/name ?n]]")
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get("n"), Some(&Value::String("Reborn55".into())));

    db.shutdown().await.unwrap();
}

fn bug21_reopen_schema() -> SchemaMap {
    let mut schema = SchemaMap::new();
    schema.add_attribute_full(
        ":doc/path",
        ValueType::String,
        UniqueMode::Identity,
        Cardinality::One,
        false,
        false,
    );
    schema.add_attribute(":doc/body", ValueType::String, false);
    schema.add_attribute(":doc/kind", ValueType::Keyword, false);
    schema.add_attribute(":doc/parent", ValueType::Ref, false);
    schema.add_attribute_full(
        ":doc/dep",
        ValueType::Ref,
        UniqueMode::None,
        Cardinality::Many,
        false,
        false,
    );
    schema.add_attribute(":doc/active", ValueType::Boolean, false);
    schema.add_attribute(":doc/lines", ValueType::Int64, false);
    schema
}

#[tokio::test]
async fn test_bug21_freelist_page_reopen_multi_cycle_regression() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("db");

    // 13,000-byte payload -> 4 OverflowPages (4 * 4080) per entity in EAVT, AEVT, and AVET.
    // Updating 320 entities retires > 1,280 pages (> METAPAGE_INLINE_FREE_CAP = 1014),
    // deterministically spilling into on-disk FreeListPage chains.
    let body_padding = "R".repeat(12_960);
    let make_body = |wave: u32, e: u64| format!("wave={wave:02};entity={e:04};{body_padding}");
    let kind_for = |e: u64| match e % 3 {
        0 => ":kind/rust",
        1 => ":kind/spec",
        _ => ":kind/test",
    };

    // -------------------------------------------------------------------------
    // Cycle 1: Fresh open -> multi-batch ingest + CoW updates -> shutdown()
    // -------------------------------------------------------------------------
    {
        let db = MesoDb::open(&wal_path, bug21_reopen_schema(), Config::embedded()).unwrap();

        for chunk_idx in 0..4u64 {
            let start_e = chunk_idx * 80 + 1;
            let end_e = start_e + 79;
            let mut facts = Vec::with_capacity(80 * 8);
            for e in start_e..=end_e {
                let dep_a = ((e * 7) % 320) + 1;
                let dep_b = ((e * 7 + 3) % 320) + 1;
                facts.push(Fact {
                    e,
                    ident: ":doc/path".into(),
                    v: Value::String(format!("/src/mod_{e:04}.rs")),
                    op: true,
                    cas_old_v: None,
                    valid_time: None,
                });
                facts.push(Fact {
                    e,
                    ident: ":doc/body".into(),
                    v: Value::String(make_body(1, e)),
                    op: true,
                    cas_old_v: None,
                    valid_time: None,
                });
                facts.push(Fact {
                    e,
                    ident: ":doc/kind".into(),
                    v: Value::Keyword(kind_for(e).into()),
                    op: true,
                    cas_old_v: None,
                    valid_time: None,
                });
                facts.push(Fact {
                    e,
                    ident: ":doc/parent".into(),
                    v: Value::Ref((e % 16) + 1),
                    op: true,
                    cas_old_v: None,
                    valid_time: None,
                });
                facts.push(Fact {
                    e,
                    ident: ":doc/dep".into(),
                    v: Value::Ref(dep_a),
                    op: true,
                    cas_old_v: None,
                    valid_time: None,
                });
                facts.push(Fact {
                    e,
                    ident: ":doc/dep".into(),
                    v: Value::Ref(dep_b),
                    op: true,
                    cas_old_v: None,
                    valid_time: None,
                });
                facts.push(Fact {
                    e,
                    ident: ":doc/active".into(),
                    v: Value::Boolean(e % 2 == 0),
                    op: true,
                    cas_old_v: None,
                    valid_time: None,
                });
                facts.push(Fact {
                    e,
                    ident: ":doc/lines".into(),
                    v: Value::Int64(e.cast_signed() * 10),
                    op: true,
                    cas_old_v: None,
                    valid_time: None,
                });
            }
            db.transact(facts).await.unwrap();
            db.flush().await.unwrap();
        }

        // Overwrite all 320 entities in a single flushed generation so > 1,280 old overflow pages
        // retire simultaneously (> METAPAGE_INLINE_FREE_CAP = 1014) without mid-wave reclamation,
        // deterministically spilling into FreeListPage chains.
        let mut updates = Vec::with_capacity(320 * 3);
        for e in 1..=320u64 {
            updates.push(Fact {
                e,
                ident: ":doc/body".into(),
                v: Value::String(make_body(2, e)),
                op: true,
                cas_old_v: None,
                valid_time: None,
            });
            updates.push(Fact {
                e,
                ident: ":doc/active".into(),
                v: Value::Boolean(e % 2 == 1),
                op: true,
                cas_old_v: None,
                valid_time: None,
            });
            updates.push(Fact {
                e,
                ident: ":doc/lines".into(),
                v: Value::Int64(e.cast_signed() * 100),
                op: true,
                cas_old_v: None,
                valid_time: None,
            });
        }
        db.transact(updates).await.unwrap();
        db.flush().await.unwrap();

        // Add 1 standalone single-attribute entity so (now_vt.one.len() + now_vt.many.len()) is odd,
        // ensuring now_vt.idx terminates on a 4-byte (% 8 == 4) boundary on disk.
        db.transact(vec![Fact {
            e: 9_999,
            ident: ":doc/path".into(),
            v: Value::String("/src/root.rs".into()),
            op: true,
            cas_old_v: None,
            valid_time: None,
        }])
        .await
        .unwrap();

        db.shutdown().await.unwrap();
    }

    // Confirm on-disk preconditions: B+Trees are page-aligned with an active FreeListPage chain,
    // and now_vt.idx terminates on a 4-byte (% 8 == 4) boundary.
    for idx_name in ["eavt.idx", "aevt.idx", "avet.idx", "vaet.idx"] {
        let len = std::fs::metadata(dir.path().join(idx_name)).unwrap().len();
        assert_eq!(
            len % (crate::page::PAGE_SIZE as u64),
            0,
            "{idx_name} must be 4096-byte page aligned"
        );
    }
    let now_vt_len = std::fs::metadata(dir.path().join("now_vt.idx"))
        .unwrap()
        .len();
    assert_eq!(now_vt_len % 8, 4);
    assert!(
        std::fs::metadata(dir.path().join("bitmaps.idx"))
            .unwrap()
            .len()
            > 16
    );

    for idx_name in ["eavt.idx", "aevt.idx", "avet.idx"] {
        let raw = std::fs::read(dir.path().join(idx_name)).unwrap();
        let tx0 = u64::from_le_bytes(raw[16..24].try_into().unwrap());
        let tx1 = u64::from_le_bytes(
            raw[crate::page::PAGE_SIZE + 16..crate::page::PAGE_SIZE + 24]
                .try_into()
                .unwrap(),
        );
        let winning_offset = if tx1 > tx0 { crate::page::PAGE_SIZE } else { 0 };
        let chain_head = u32::from_le_bytes(
            raw[winning_offset + 36..winning_offset + 40]
                .try_into()
                .unwrap(),
        );
        assert!(
            chain_head >= crate::page::FIRST_DATA_PAGE_ID,
            "Expected {idx_name} winning MetaPage to persist a non-zero FreeListPage chain_head, got {chain_head}"
        );
    }

    // -------------------------------------------------------------------------
    // Cycle 2: Reopen #1 -> verify persisted state -> Wave 2 updates/retractions -> shutdown()
    // -------------------------------------------------------------------------
    {
        let db = MesoDb::open(&wal_path, bug21_reopen_schema(), Config::embedded()).unwrap();

        let all_paths = db
            .query_native("[:find ?e :where [?e :doc/path _]]")
            .await
            .unwrap();
        assert_eq!(all_paths.len(), 321);

        let rust_docs = db
            .query_native("[:find ?e :where [?e :doc/kind :kind/rust]]")
            .await
            .unwrap();
        assert_eq!(rust_docs.len(), 106);

        let active_docs = db
            .query_native("[:find ?e :where [?e :doc/active true]]")
            .await
            .unwrap();
        assert_eq!(active_docs.len(), 160);

        for sample_e in [1u64, 160, 320] {
            let rows = db
                .query_native(&format!(
                    "[:find ?b ?l :where [{sample_e} :doc/body ?b] [{sample_e} :doc/lines ?l]]"
                ))
                .await
                .unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(
                rows[0].get("b"),
                Some(&Value::String(make_body(2, sample_e)))
            );
            assert_eq!(
                rows[0].get("l"),
                Some(&Value::Int64(sample_e.cast_signed() * 100))
            );
        }

        // Wave 2A: Update entities 1..=100 (reusing pages loaded from FreeListPage)
        let mut wave2_updates = Vec::with_capacity(100 * 3);
        for e in 1..=100u64 {
            wave2_updates.push(Fact {
                e,
                ident: ":doc/body".into(),
                v: Value::String(make_body(3, e)),
                op: true,
                cas_old_v: None,
                valid_time: None,
            });
            wave2_updates.push(Fact {
                e,
                ident: ":doc/lines".into(),
                v: Value::Int64(e.cast_signed() * 1_000),
                op: true,
                cas_old_v: None,
                valid_time: None,
            });
            wave2_updates.push(Fact {
                e,
                ident: ":doc/kind".into(),
                v: Value::Keyword(":kind/updated".into()),
                op: true,
                cas_old_v: None,
                valid_time: None,
            });
        }
        db.transact(wave2_updates).await.unwrap();

        // Wave 2B: Retract entities 281..=320 (40 entities) including incoming refs
        let retracts: Vec<TxOp> = (281..=320u64)
            .map(|e| TxOp::RetractEntity {
                e: crate::transactor::EntityRef::Id(e),
                valid_time: None,
            })
            .collect();
        db.transact_ops(retracts).await.unwrap();

        // Wave 2C: Insert 25 brand-new entities (1001..=1025)
        let mut additions = Vec::with_capacity(25 * 5);
        for e in 1_001..=1_025u64 {
            additions.push(Fact {
                e,
                ident: ":doc/path".into(),
                v: Value::String(format!("/src/new_{e:04}.rs")),
                op: true,
                cas_old_v: None,
                valid_time: None,
            });
            additions.push(Fact {
                e,
                ident: ":doc/body".into(),
                v: Value::String(make_body(3, e)),
                op: true,
                cas_old_v: None,
                valid_time: None,
            });
            additions.push(Fact {
                e,
                ident: ":doc/kind".into(),
                v: Value::Keyword(":kind/added".into()),
                op: true,
                cas_old_v: None,
                valid_time: None,
            });
            additions.push(Fact {
                e,
                ident: ":doc/active".into(),
                v: Value::Boolean(true),
                op: true,
                cas_old_v: None,
                valid_time: None,
            });
            additions.push(Fact {
                e,
                ident: ":doc/lines".into(),
                v: Value::Int64(42),
                op: true,
                cas_old_v: None,
                valid_time: None,
            });
        }
        db.transact(additions).await.unwrap();

        db.shutdown().await.unwrap();
    }

    // -------------------------------------------------------------------------
    // Cycle 3: Reopen #2 (third open) -> verify full post-mutation integrity
    // -------------------------------------------------------------------------
    {
        let db = MesoDb::open(&wal_path, bug21_reopen_schema(), Config::embedded()).unwrap();

        // 321 - 40 retracted + 25 added = 306 active entities
        let surviving = db
            .query_native("[:find ?e :where [?e :doc/path _]]")
            .await
            .unwrap();
        assert_eq!(surviving.len(), 306);

        let updated_docs = db
            .query_native("[:find ?e :where [?e :doc/kind :kind/updated]]")
            .await
            .unwrap();
        assert_eq!(updated_docs.len(), 100);

        let added_docs = db
            .query_native("[:find ?e :where [?e :doc/kind :kind/added]]")
            .await
            .unwrap();
        assert_eq!(added_docs.len(), 25);

        // Retracted entity 285 has zero live attributes or incoming reverse references
        assert!(db.world_view().now_scan_entity(285).unwrap().is_empty());
        assert!(
            db.world_view()
                .now_get_all_reverse_refs(285)
                .unwrap()
                .is_empty()
        );
        assert!(
            db.query_native("[:find ?p :where [285 :doc/path ?p]]")
                .await
                .unwrap()
                .is_empty()
        );

        // Spot-check updated entity 50, untouched entity 150, and newly added entity 1010
        let e50 = db
            .query_native("[:find ?b ?l :where [50 :doc/body ?b] [50 :doc/lines ?l]]")
            .await
            .unwrap();
        assert_eq!(e50.len(), 1);
        assert_eq!(e50[0].get("b"), Some(&Value::String(make_body(3, 50))));
        assert_eq!(e50[0].get("l"), Some(&Value::Int64(50_000)));

        let e150 = db
            .query_native("[:find ?b ?l :where [150 :doc/body ?b] [150 :doc/lines ?l]]")
            .await
            .unwrap();
        assert_eq!(e150.len(), 1);
        assert_eq!(e150[0].get("b"), Some(&Value::String(make_body(2, 150))));
        assert_eq!(e150[0].get("l"), Some(&Value::Int64(15_000)));

        let e1010 = db
            .query_native("[:find ?b ?l :where [1010 :doc/body ?b] [1010 :doc/lines ?l]]")
            .await
            .unwrap();
        assert_eq!(e1010.len(), 1);
        assert_eq!(e1010[0].get("b"), Some(&Value::String(make_body(3, 1010))));
        assert_eq!(e1010[0].get("l"), Some(&Value::Int64(42)));

        // Bitemporal history for entity 50 retains all three waves (500, 5_000, 50_000)
        let hist_50 = db
            .history_native("[:find ?l :where [50 :doc/lines ?l]]")
            .await
            .unwrap();
        let observed_lines: BTreeSet<i64> = hist_50
            .into_iter()
            .filter_map(|r| match r.get("l") {
                Some(Value::Int64(n)) => Some(*n),
                _ => None,
            })
            .collect();
        assert_eq!(observed_lines, BTreeSet::from([500, 5_000, 50_000]));

        db.shutdown().await.unwrap();
    }
}

async fn seed_multi_tier_lazy_test_db(wal_path: &Path) -> (u64, u64, i64) {
    let db = MesoDb::open(wal_path, phase5a_db_schema(), Config::embedded()).unwrap();

    // Batch 1 -> flush (volatile part #1)
    db.transact_at(
        vec![
            Fact {
                e: 1,
                ident: ":user/name".into(),
                v: Value::String("Alice-V1".into()),
                op: true,
                cas_old_v: None,
                valid_time: Some(1_000),
            },
            Fact {
                e: 1,
                ident: ":user/email".into(),
                v: Value::String("alice@lazy.io".into()),
                op: true,
                cas_old_v: None,
                valid_time: Some(1_000),
            },
            Fact {
                e: 1,
                ident: ":user/ssn".into(),
                v: Value::String("111-11".into()),
                op: true,
                cas_old_v: None,
                valid_time: Some(1_000),
            },
            Fact {
                e: 1,
                ident: ":user/status".into(),
                v: Value::String("s1".into()),
                op: true,
                cas_old_v: None,
                valid_time: Some(1_000),
            },
            Fact {
                e: 1,
                ident: ":user/tag".into(),
                v: Value::String("rust".into()),
                op: true,
                cas_old_v: None,
                valid_time: Some(1_000),
            },
            Fact {
                e: 1,
                ident: ":user/tag".into(),
                v: Value::String("db".into()),
                op: true,
                cas_old_v: None,
                valid_time: Some(1_000),
            },
            // Ref-only target entity > MIN_AUTO_ENTITY_ID with zero forward attributes
            Fact {
                e: 1,
                ident: ":user/friend".into(),
                v: Value::Ref(2_000_050),
                op: true,
                cas_old_v: None,
                valid_time: Some(1_000),
            },
            Fact {
                e: 2,
                ident: ":user/name".into(),
                v: Value::String("Bob".into()),
                op: true,
                cas_old_v: None,
                valid_time: Some(1_000),
            },
        ],
        1_000,
    )
    .await
    .unwrap();
    db.flush().await.unwrap();

    // Batch 2 -> compact (creates compacted-*.parquet + retract-*.parquet sidecar)
    db.transact_at(
        vec![
            Fact {
                e: 1,
                ident: ":user/name".into(),
                v: Value::String("Alice-V2".into()),
                op: true,
                cas_old_v: None,
                valid_time: Some(2_000),
            },
            Fact {
                e: 1,
                ident: ":user/status".into(),
                v: Value::String("s2".into()),
                op: true,
                cas_old_v: None,
                valid_time: Some(2_000),
            },
            Fact {
                e: 1,
                ident: ":user/tag".into(),
                v: Value::String("db".into()),
                op: false,
                cas_old_v: None,
                valid_time: Some(2_000),
            },
        ],
        2_000,
    )
    .await
    .unwrap();
    db.compact().await.unwrap();

    // Batch 3 -> flush (leaves a volatile part-*.parquet alongside compacted-*.parquet,
    // including a future-dated unique SSN that exists ONLY in Parquet and not in Now indexes)
    db.transact_at(
        vec![
            Fact {
                e: 2,
                ident: ":user/ssn".into(),
                v: Value::String("FUTURE-SSN".into()),
                op: true,
                cas_old_v: None,
                valid_time: Some(10_000),
            },
            Fact {
                e: 3,
                ident: ":user/name".into(),
                v: Value::String("ToEvict".into()),
                op: true,
                cas_old_v: None,
                valid_time: Some(3_000),
            },
            Fact {
                e: 3,
                ident: ":user/friend".into(),
                v: Value::Ref(1),
                op: true,
                cas_old_v: None,
                valid_time: Some(3_000),
            },
        ],
        3_000,
    )
    .await
    .unwrap();
    db.flush().await.unwrap();

    let view = db.world_view();
    assert_eq!(view.compacted_files.len(), 1);
    assert_eq!(view.volatile_files.len(), 1);
    let summary = (view.next_tx_id, view.next_entity_id, view.last_tx_time);
    drop(view);

    db.shutdown().await.unwrap();
    summary
}

#[tokio::test]
async fn test_cold_open_lazy_hydration_skips_parquet_data_and_now_vt_until_write() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("lazy_cold.db");
    let (expected_next_tx, expected_next_entity, expected_last_tx_time) =
        seed_multi_tier_lazy_test_db(&wal_path).await;
    assert!(expected_next_entity >= 2_000_051);
    assert_eq!(expected_last_tx_time, 3_000);

    let db = MesoDb::open(&wal_path, phase5a_db_schema(), Config::embedded()).unwrap();

    // 1. Clean open must skip both `now_vt.idx` body deserialization and Parquet replay
    assert!(
        !db.lazy_now_vt.is_loaded(),
        "Read-only open must defer now_vt.idx body decoding"
    );
    assert!(
        !db.transactor.lock().await.is_hydrated(),
        "Read-only open must defer Transactor Parquet hydration"
    );

    let view = db.world_view();
    assert_eq!(view.next_tx_id, expected_next_tx);
    assert_eq!(view.next_entity_id, expected_next_entity);
    assert_eq!(view.last_tx_time, expected_last_tx_time);
    drop(view);

    // 2. Read-only point, unique, reverse-ref, and cardinality-many queries succeed cleanly
    let alice = db
        .query_native(r#"[:find ?e ?n :where [?e :user/email "alice@lazy.io"] [?e :user/name ?n]]"#)
        .await
        .unwrap();
    assert_eq!(alice.len(), 1);
    assert_eq!(alice[0].get("e"), Some(&Value::Ref(1)));
    assert_eq!(alice[0].get("n"), Some(&Value::String("Alice-V2".into())));

    let rev = db
        .query_native("[:find ?e :where [?e :user/friend 2000050]]")
        .await
        .unwrap();
    assert_eq!(rev.len(), 1);
    assert_eq!(rev[0].get("e"), Some(&Value::Ref(1)));

    let tags = db
        .query_native("[:find ?t :where [1 :user/tag ?t]]")
        .await
        .unwrap();
    assert_eq!(tags.len(), 1);
    assert_eq!(tags[0].get("t"), Some(&Value::String("rust".into())));

    // 3. Even after queries and an empty flush, lazy state stays completely unhydrated
    db.flush().await.unwrap();
    assert!(!db.lazy_now_vt.is_loaded());
    assert!(!db.transactor.lock().await.is_hydrated());

    db.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_lazy_open_transition_to_with_writes_cas_unique_retract_range_compact_and_evict() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("lazy_parity.db");
    let (_, expected_next_entity, _) = seed_multi_tier_lazy_test_db(&wal_path).await;

    // -------------------------------------------------------------------------
    // A. Cold open -> direct `WorldView::with_ops` & `MesoDb::with` before any live write
    // -------------------------------------------------------------------------
    {
        let db = MesoDb::open(&wal_path, phase5a_db_schema(), Config::embedded()).unwrap();
        assert!(!db.lazy_now_vt.is_loaded());
        assert!(!db.transactor.lock().await.is_hydrated());

        // Direct WorldView::with_ops must load persisted_now_vt on demand and guard retroactive writes
        let direct_spec = db
            .world_view()
            .with_ops(
                vec![TxOp::Add {
                    e: crate::transactor::EntityRef::Id(1),
                    ident: ":user/name".into(),
                    v: crate::transactor::TxValue::Literal(Value::String("DirectRetro".into())),
                    valid_time: Some(500),
                }],
                3_500,
            )
            .unwrap();
        let direct_now = direct_spec
            .query_native("[:find ?n :where [1 :user/name ?n]]")
            .await
            .unwrap();
        assert_eq!(
            direct_now[0].get("n"),
            Some(&Value::String("Alice-V2".into()))
        );

        // MesoDb::with_at also guards retroactive writes and enforces persisted unique constraints,
        // loading `lazy_now_vt` while keeping live `Transactor` unhydrated.
        let spec = db
            .with_at(
                vec![TxOp::Add {
                    e: crate::transactor::EntityRef::Id(1),
                    ident: ":user/name".into(),
                    v: crate::transactor::TxValue::Literal(Value::String("SpecRetro".into())),
                    valid_time: Some(500),
                }],
                3_600,
            )
            .unwrap();
        let spec_now = spec
            .query_native("[:find ?n :where [1 :user/name ?n]]")
            .await
            .unwrap();
        assert_eq!(
            spec_now[0].get("n"),
            Some(&Value::String("Alice-V2".into()))
        );
        assert!(db.lazy_now_vt.is_loaded());
        assert!(!db.transactor.lock().await.is_hydrated());

        let spec_dup = db.with(vec![TxOp::Add {
            e: crate::transactor::EntityRef::Id(99),
            ident: ":user/ssn".into(),
            v: crate::transactor::TxValue::Literal(Value::String("111-11".into())),
            valid_time: None,
        }]);
        assert!(matches!(
            spec_dup,
            Err(MesoError::UniqueConstraintViolation { owner: 1, .. })
        ));

        db.shutdown().await.unwrap();
    }

    // -------------------------------------------------------------------------
    // B. Cold open -> live writes: unique, future WITHOUT OVERLAPS, upsert, CAS, retro, RetractRange
    // -------------------------------------------------------------------------
    {
        let db = MesoDb::open(&wal_path, phase5a_db_schema(), Config::embedded()).unwrap();
        assert!(!db.lazy_now_vt.is_loaded());
        assert!(!db.transactor.lock().await.is_hydrated());

        // 1. Unique value conflict against compacted Parquet triggers lazy hydration
        let dup_now = db
            .transact_ops_at(
                vec![TxOp::Add {
                    e: crate::transactor::EntityRef::Id(99),
                    ident: ":user/ssn".into(),
                    v: crate::transactor::TxValue::Literal(Value::String("111-11".into())),
                    valid_time: None,
                }],
                4_000,
            )
            .await;
        assert!(matches!(
            dup_now,
            Err(MesoError::UniqueConstraintViolation { owner: 1, .. })
        ));
        assert!(db.lazy_now_vt.is_loaded());
        assert!(db.transactor.lock().await.is_hydrated());

        // 2. Future-dated `WITHOUT OVERLAPS` unique conflict against volatile Parquet (`vt = 10_000`)
        let dup_future = db
            .transact_ops_at(
                vec![TxOp::Add {
                    e: crate::transactor::EntityRef::Id(99),
                    ident: ":user/ssn".into(),
                    v: crate::transactor::TxValue::Literal(Value::String("FUTURE-SSN".into())),
                    valid_time: Some(5_000),
                }],
                4_010,
            )
            .await;
        assert!(matches!(
            dup_future,
            Err(MesoError::UniqueConstraintViolation { owner: 2, .. })
        ));

        // 3. `:db.unique/identity` TempID upsert + monotonic TempID allocation >= expected_next_entity
        let upsert_rep = db
            .transact_ops_at(
                vec![
                    TxOp::Add {
                        e: crate::transactor::EntityRef::TempId("alice-upsert".into()),
                        ident: ":user/email".into(),
                        v: crate::transactor::TxValue::Literal(Value::String(
                            "alice@lazy.io".into(),
                        )),
                        valid_time: None,
                    },
                    TxOp::Add {
                        e: crate::transactor::EntityRef::TempId("fresh".into()),
                        ident: ":user/name".into(),
                        v: crate::transactor::TxValue::Literal(Value::String("Fresh".into())),
                        valid_time: None,
                    },
                ],
                4_020,
            )
            .await
            .unwrap();
        assert_eq!(upsert_rep.tempids["alice-upsert"], 1);
        assert!(upsert_rep.tempids["fresh"] >= expected_next_entity);

        // 4. CAS fails against stale "Alice-V1", succeeds against persisted "Alice-V2" -> "Alice-V3"
        assert!(
            db.transact_ops_at(
                vec![TxOp::Cas {
                    e: crate::transactor::EntityRef::Id(1),
                    ident: ":user/name".into(),
                    old_v: Some(Value::String("Alice-V1".into())),
                    new_v: Value::String("Bad".into()),
                    valid_time: None,
                }],
                4_030,
            )
            .await
            .is_err()
        );
        db.transact_ops_at(
            vec![TxOp::Cas {
                e: crate::transactor::EntityRef::Id(1),
                ident: ":user/name".into(),
                old_v: Some(Value::String("Alice-V2".into())),
                new_v: Value::String("Alice-V3".into()),
                valid_time: None,
            }],
            4_040,
        )
        .await
        .unwrap();

        // 5. Retroactive write at vt=500 must not overwrite "Alice-V3" in RAM or after flush
        db.transact_at(
            vec![Fact {
                e: 1,
                ident: ":user/name".into(),
                v: Value::String("Retro".into()),
                op: true,
                cas_old_v: None,
                valid_time: Some(500),
            }],
            4_050,
        )
        .await
        .unwrap();
        let after_retro = db
            .query_native("[:find ?n :where [1 :user/name ?n]]")
            .await
            .unwrap();
        assert_eq!(
            after_retro[0].get("n"),
            Some(&Value::String("Alice-V3".into()))
        );

        // 6. RetractRange across persisted mid-interval assertion (`vt = 2_000 -> "s2"`)
        db.transact_ops_at(
            vec![TxOp::RetractRange {
                e: crate::transactor::EntityRef::Id(1),
                ident: ":user/status".into(),
                valid_from: 1_500,
                valid_to: 2_500,
            }],
            4_100,
        )
        .await
        .unwrap();

        assert!(
            db.query_native_with_options(
                "[:find ?s :where [1 :user/status ?s]]",
                QueryOptions {
                    as_of: Some(2_000),
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .is_empty()
        );
        let resumed = db
            .query_native_with_options(
                "[:find ?s :where [1 :user/status ?s]]",
                QueryOptions {
                    as_of: Some(2_600),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(resumed.len(), 1);
        assert_eq!(resumed[0].get("s"), Some(&Value::String("s2".into())));

        db.shutdown().await.unwrap();
    }

    // -------------------------------------------------------------------------
    // C. Cold open -> `compact()` before any write -> future-unique write remains enforced
    // -------------------------------------------------------------------------
    let compact_dir = tempdir().unwrap();
    let compact_wal = compact_dir.path().join("lazy_compact_evict.db");
    seed_multi_tier_lazy_test_db(&compact_wal).await;

    {
        let db = MesoDb::open(&compact_wal, phase5a_db_schema(), Config::embedded()).unwrap();
        assert!(!db.transactor.lock().await.is_hydrated());
        let old_volatile_path = db.world_view().volatile_files[0].clone();
        assert!(old_volatile_path.exists());

        db.compact().await.unwrap();
        assert_eq!(db.world_view().compacted_files.len(), 1);
        assert!(db.world_view().volatile_files.is_empty());
        assert!(
            !old_volatile_path.exists(),
            "Unhydrated Transactor must release old volatile manifest pin so compact reaps it"
        );
        assert!(!db.transactor.lock().await.is_hydrated());

        let dup_after_compact = db
            .transact_ops_at(
                vec![TxOp::Add {
                    e: crate::transactor::EntityRef::Id(99),
                    ident: ":user/ssn".into(),
                    v: crate::transactor::TxValue::Literal(Value::String("FUTURE-SSN".into())),
                    valid_time: Some(5_000),
                }],
                5_000,
            )
            .await;
        assert!(matches!(
            dup_after_compact,
            Err(MesoError::UniqueConstraintViolation { owner: 2, .. })
        ));

        db.shutdown().await.unwrap();
    }

    // -------------------------------------------------------------------------
    // D. Cold open -> `evict(3)` directly on unhydrated DB reaps old Parquet & stays writable
    // -------------------------------------------------------------------------
    {
        let db = MesoDb::open(&compact_wal, phase5a_db_schema(), Config::embedded()).unwrap();
        assert!(!db.lazy_now_vt.is_loaded());
        assert!(!db.transactor.lock().await.is_hydrated());

        let old_compacted_path = db.world_view().compacted_files[0].clone();
        assert!(old_compacted_path.exists());

        db.evict(3).await.unwrap();

        assert!(
            !old_compacted_path.exists(),
            "Unhydrated Transactor must release old Parquet manifest pin so evict reaps retired files"
        );
        assert!(
            db.query_native("[:find ?n :where [3 :user/name ?n]]")
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            db.history_native("[:find ?n :where [3 :user/name ?n]]")
                .await
                .unwrap()
                .is_empty()
        );

        // Subsequent write after cold eviction succeeds cleanly
        db.transact_at(
            vec![Fact {
                e: 3,
                ident: ":user/name".into(),
                v: Value::String("Reborn3".into()),
                op: true,
                cas_old_v: None,
                valid_time: None,
            }],
            6_000,
        )
        .await
        .unwrap();
        let reborn = db
            .query_native("[:find ?n :where [3 :user/name ?n]]")
            .await
            .unwrap();
        assert_eq!(reborn.len(), 1);
        assert_eq!(reborn[0].get("n"), Some(&Value::String("Reborn3".into())));

        db.shutdown().await.unwrap();
    }
}

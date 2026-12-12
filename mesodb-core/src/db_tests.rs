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
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_micros() as i64;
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
        "Expected UniqueConstraintViolation owned by Entity 1, got {:?}",
        dup_err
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
        "Alice resurrected in Now query: {:?}",
        alice_now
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
        "Alice resurrected from Generation 1 compacted Parquet: {:?}",
        alice_parquet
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

    let rules = r#"
        [[(path ?x ?y)
          [?x :node/edge ?y]]
         [(path ?x ?y)
          [?x :node/edge ?z]
          (path ?z ?y)]]
        "#;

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
            panic!("Expected Ref pairs, got {:?}", row);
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

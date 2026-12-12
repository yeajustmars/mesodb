// mesodb-core/src/transactor_tests.rs

use super::*;

async fn setup_transactor() -> (Transactor, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let wal_path = dir.path().join("wal");

    let mut schema = SchemaMap::new();
    schema.add_attribute(":user/name", ValueType::String, false);
    schema.add_attribute(":user/email", ValueType::String, true);

    let config = Config::default();
    let (transactor, _) = Transactor::new(wal_path, schema, config).unwrap();

    (transactor, dir)
}

#[tokio::test]
async fn test_tx_bitemporal_interval_closing() {
    let (mut t, _f) = setup_transactor().await;
    // 1. Assert Alice
    let _ = t
        .transact_at(
            vec![Fact {
                e: 1,
                ident: ":user/name".into(),
                v: Value::String("Alice".into()),
                op: true,
                cas_old_v: None,
                valid_time: None,
            }],
            100,
        )
        .unwrap();

    // 2. Overwrite with Alice-Revised
    let report = t
        .transact_at(
            vec![Fact {
                e: 1,
                ident: ":user/name".into(),
                v: Value::String("Alice-Revised".into()),
                op: true,
                cas_old_v: None,
                valid_time: None,
            }],
            200,
        )
        .unwrap();

    // The second transaction should contain TWO datoms: a retraction for Alice, an assertion for Alice-Revised
    assert_eq!(report.datoms_written, 2);
    assert_eq!(report.batch.num_rows(), 2);
}

#[tokio::test]
async fn test_tx_unique_constraint_enforcement() {
    let (mut t, _f) = setup_transactor().await;
    t.transact(vec![Fact {
        e: 1,
        ident: ":user/email".into(),
        v: Value::String("a@b.com".into()),
        op: true,
        cas_old_v: None,
        valid_time: None,
    }])
    .unwrap();

    let err = t.transact(vec![Fact {
        e: 2,
        ident: ":user/email".into(),
        v: Value::String("a@b.com".into()),
        op: true,
        cas_old_v: None,
        valid_time: None,
    }]);

    assert!(err.is_err());
}

#[tokio::test]
async fn test_engine_raw_bitemporal_arrow_output() {
    use arrow::array::{BooleanArray, StringArray, TimestampMicrosecondArray};
    let (mut t, _f) = setup_transactor().await;

    // 1. Assert Alice at T=100
    t.transact_at(
        vec![Fact {
            e: 1,
            ident: ":user/name".into(),
            v: Value::String("Alice".into()),
            op: true,
            cas_old_v: None,
            valid_time: None,
        }],
        100,
    )
    .unwrap();

    // 2. Overwrite with Bob at T=200
    let report = t
        .transact_at(
            vec![Fact {
                e: 1,
                ident: ":user/name".into(),
                v: Value::String("Bob".into()),
                op: true,
                cas_old_v: None,
                valid_time: None,
            }],
            200,
        )
        .unwrap();

    let batch = report.batch;

    // Downcast the raw Arrow columns
    let op_col = batch
        .column(crate::memtable::COL_OP)
        .as_any()
        .downcast_ref::<BooleanArray>()
        .unwrap();
    let from_col = batch
        .column(crate::memtable::COL_VALID_FROM)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .unwrap();
    let to_col = batch
        .column(crate::memtable::COL_VALID_TO)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .unwrap();
    let val_col = batch
        .column(crate::memtable::COL_V_STR)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap(); // v_str

    // We expect EXACTLY 2 rows in this batch:
    // Row 0: The retraction of Alice
    // Row 1: The assertion of Bob
    assert_eq!(batch.num_rows(), 2);

    // Verify Row 0 (Retraction of Alice)
    assert_eq!(val_col.value(0), "Alice");
    assert!(!op_col.value(0)); // op = false
    assert_eq!(from_col.value(0), 200);
    assert_eq!(to_col.value(0), 200); // Retractions close their own bounds immediately

    // Verify Row 1 (Assertion of Bob)
    assert_eq!(val_col.value(1), "Bob");
    assert!(op_col.value(1)); // op = true
    assert_eq!(from_col.value(1), 200);
    assert_eq!(to_col.value(1), i64::MAX); // New assertion is valid until the end of time
}

#[tokio::test]
async fn test_jit_schema_durability_and_recovery() {
    let dir = tempfile::tempdir().unwrap();
    let wal_path = dir.path().join("wal");
    let config = Config::default();

    // 1. Boot fresh transactor and transact a totally unknown attribute
    {
        let (mut t, _) = Transactor::new(&wal_path, SchemaMap::new(), config.clone()).unwrap();

        t.transact(vec![Fact {
            e: 1,
            ident: ":new/jit_attr".into(), // Does not exist in the initial SchemaMap!
            v: Value::String("Test".into()),
            op: true,
            cas_old_v: None,
            valid_time: None,
        }])
        .unwrap();

        // Verify the engine inferred it in RAM
        assert!(t.schema.contains_ident(":new/jit_attr"));

        // NEW: Await the background group commit sync before dropping!
        if let Some(rx) = t.take_sync_rx() {
            let _ = rx.await;
        }
    } // `t` is dropped here. Server "crashes".

    // 2. Re-open from the exact same WAL file
    {
        let (t_recovered, _) = Transactor::new(&wal_path, SchemaMap::new(), config).unwrap();

        // If the SchemaMutation wasn't durable, this would fail!
        assert!(t_recovered.schema.contains_ident(":new/jit_attr"));

        let attr = t_recovered.schema.get_by_ident(":new/jit_attr").unwrap();
        assert_eq!(attr.value_type, ValueType::String);
    }
}

#[tokio::test]
async fn test_atomic_compare_and_swap() {
    let (mut t, _f) = setup_transactor().await;

    // 1. Initial State: Alice is 29
    t.transact(vec![Fact {
        e: 1,
        ident: ":user/age".into(), // Will JIT create this attribute
        v: Value::Int64(29),
        op: true,
        cas_old_v: None,
        valid_time: None,
    }])
    .unwrap();

    // 2. Failed CAS: Someone tries to update her to 31, but thinks she is 30.
    let bad_cas = t.transact(vec![Fact {
        e: 1,
        ident: ":user/age".into(),
        v: Value::Int64(31),
        op: true,
        cas_old_v: Some(Value::Int64(30)), // Incorrect expectation!
        valid_time: None,
    }]);

    // Transaction must abort!
    assert!(bad_cas.is_err());
    assert!(bad_cas.unwrap_err().to_string().contains("CAS conflict"));

    // 3. Successful CAS: We expect 29, and update to 30.
    let good_cas = t.transact(vec![Fact {
        e: 1,
        ident: ":user/age".into(),
        v: Value::Int64(30),
        op: true,
        cas_old_v: Some(Value::Int64(29)), // Correct expectation!
        valid_time: None,
    }]);

    assert!(good_cas.is_ok());
}

#[tokio::test]
async fn test_cas_transaction_atomicity() {
    let (mut t, _f) = setup_transactor().await;

    // 1. Setup Initial Bank Balances
    t.transact(vec![
        Fact {
            e: 10,
            ident: ":bank/balance".into(),
            v: Value::Int64(100),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
        Fact {
            e: 20,
            ident: ":bank/balance".into(),
            v: Value::Int64(50),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
    ])
    .unwrap();

    // 2. Attempt a transfer of 50 from Account 10 to Account 20.
    // We simulate a race condition where Account 20's balance is 50, but our client thought it was 40.
    let transfer_attempt = t.transact(vec![
        // Valid CAS (100 -> 50)
        Fact {
            e: 10,
            ident: ":bank/balance".into(),
            v: Value::Int64(50),
            op: true,
            cas_old_v: Some(Value::Int64(100)),
            valid_time: None,
        },
        // INVALID CAS (Expected 40, but is actually 50)
        Fact {
            e: 20,
            ident: ":bank/balance".into(),
            v: Value::Int64(90),
            op: true,
            cas_old_v: Some(Value::Int64(40)),
            valid_time: None,
        },
    ]);

    assert!(transfer_attempt.is_err());

    // 3. PROVE ATOMICITY: Account 10 MUST STILL BE 100.
    // The first valid fact should have been entirely rolled back.
    let attr_id = t.schema.get_id(":bank/balance").unwrap();
    let bal_10 = t.indices.get_current_value(10, attr_id).unwrap();
    assert_eq!(
        bal_10,
        &Value::Int64(100),
        "Atomicity failed! Account 10 was partially updated."
    );
}

#[tokio::test]
async fn test_cas_retractions_and_missing_values() {
    let (mut t, _f) = setup_transactor().await;

    t.transact(vec![Fact {
        e: 1,
        ident: ":user/status".into(),
        v: Value::String("active".into()),
        op: true,
        cas_old_v: None,
        valid_time: None,
    }])
    .unwrap();

    // 1. Failed CAS on Missing Attribute (Entity 2 doesn't exist)
    let missing_err = t.transact(vec![Fact {
        e: 2,
        ident: ":user/status".into(),
        v: Value::String("active".into()),
        op: true,
        cas_old_v: Some(Value::String("inactive".into())),
        valid_time: None,
    }]);
    assert!(
        missing_err.is_err(),
        "CAS should fail if the expected old value does not exist in the DB"
    );

    // 2. Successful CAS on Retraction
    // "Remove the status, but ONLY if it is currently 'active'"
    let good_retract = t.transact(vec![Fact {
        e: 1,
        ident: ":user/status".into(),
        v: Value::String("active".into()), // The value being retracted
        op: false,                         // Retract!
        cas_old_v: Some(Value::String("active".into())),
        valid_time: None,
    }]);
    assert!(good_retract.is_ok());

    // Verify it's actually gone
    let attr_id = t.schema.get_id(":user/status").unwrap();
    assert!(t.indices.get_current_value(1, attr_id).is_none());
}

#[tokio::test]
async fn test_explicit_valid_time_ingestion() {
    use arrow::array::TimestampMicrosecondArray;
    let (mut t, _f) = setup_transactor().await;

    let historical_time = 5000; // Deep in the past

    // Assert a fact with a specific valid_time
    let report = t
        .transact(vec![Fact {
            e: 1,
            ident: ":user/name".into(),
            v: Value::String("TimeTraveler".into()),
            op: true,
            cas_old_v: None,
            valid_time: Some(historical_time),
        }])
        .unwrap();

    let batch = report.batch;
    let from_col = batch
        .column(crate::memtable::COL_VALID_FROM)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .unwrap();

    // Verify the engine respected the user's valid_time instead of using the transaction's `now`
    assert_eq!(from_col.value(0), historical_time);
}

#[tokio::test]
async fn test_bitemporal_past_valid_time() {
    use arrow::array::TimestampMicrosecondArray;
    let (mut t, _f) = setup_transactor().await;

    let past_time = 1500000000000; // Explicit past timestamp

    let report = t
        .transact(vec![Fact {
            e: 1,
            ident: ":user/name".into(),
            v: Value::String("Past User".into()),
            op: true,
            cas_old_v: None,
            valid_time: Some(past_time),
        }])
        .unwrap();

    let from_col = report
        .batch
        .column(crate::memtable::COL_VALID_FROM)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .unwrap();

    assert_eq!(
        from_col.value(0),
        past_time,
        "Transactor must respect explicit past time"
    );
}

#[tokio::test]
async fn test_bitemporal_future_valid_time() {
    use arrow::array::TimestampMicrosecondArray;
    let (mut t, _f) = setup_transactor().await;

    let future_time = 2500000000000; // Explicit future timestamp

    let report = t
        .transact(vec![Fact {
            e: 2,
            ident: ":user/name".into(),
            v: Value::String("Future User".into()),
            op: true,
            cas_old_v: None,
            valid_time: Some(future_time),
        }])
        .unwrap();

    let from_col = report
        .batch
        .column(crate::memtable::COL_VALID_FROM)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .unwrap();

    assert_eq!(
        from_col.value(0),
        future_time,
        "Transactor must respect explicit future time"
    );
}

#[tokio::test]
async fn test_bitemporal_mixed_valid_times_batch() {
    use arrow::array::TimestampMicrosecondArray;
    let (mut t, _f) = setup_transactor().await;

    let past_1 = 1000;
    let future_1 = 8_000_000_000_000_000; // Far future (Year ~2223)
    let past_2 = 2000;
    let future_2 = 9_000_000_000_000_000; // Farther future (Year ~2255)

    // Mix past, future, and implicit 'now' (None) in a single transaction batch
    let report = t
        .transact(vec![
            Fact {
                e: 10,
                ident: ":user/name".into(),
                v: Value::String("A".into()),
                op: true,
                cas_old_v: None,
                valid_time: Some(past_1),
            },
            Fact {
                e: 11,
                ident: ":user/name".into(),
                v: Value::String("B".into()),
                op: true,
                cas_old_v: None,
                valid_time: Some(future_1),
            },
            Fact {
                e: 12,
                ident: ":user/name".into(),
                v: Value::String("C".into()),
                op: true,
                cas_old_v: None,
                valid_time: None,
            }, // Falls back to internal SystemTime::now()
            Fact {
                e: 13,
                ident: ":user/name".into(),
                v: Value::String("D".into()),
                op: true,
                cas_old_v: None,
                valid_time: Some(past_2),
            },
            Fact {
                e: 14,
                ident: ":user/name".into(),
                v: Value::String("E".into()),
                op: true,
                cas_old_v: None,
                valid_time: Some(future_2),
            },
        ])
        .unwrap();

    let from_col = report
        .batch
        .column(crate::memtable::COL_VALID_FROM)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .unwrap();

    assert_eq!(report.batch.num_rows(), 5);

    // Assert explicit times were bound correctly
    assert_eq!(from_col.value(0), past_1);
    assert_eq!(from_col.value(1), future_1);
    assert_eq!(from_col.value(3), past_2);
    assert_eq!(from_col.value(4), future_2);

    // Assert the implicit 'None' fallback correctly generated a real transaction timestamp
    let implicit_now = from_col.value(2);
    assert!(
        implicit_now > past_2 && implicit_now < future_2,
        "Implicit fallback ({}) should reflect current system time and sit between {} and {}",
        implicit_now,
        past_2,
        future_2
    );
}

#[tokio::test]
async fn test_bitemporal_contextual_uniqueness() {
    let (mut t, _f) = setup_transactor().await;

    // 1. Alice claims an email starting at T=100
    t.transact(vec![Fact {
        e: 1,
        ident: ":user/email".into(),
        v: Value::String("context@test.com".into()),
        op: true,
        cas_old_v: None,
        valid_time: Some(100),
    }])
    .unwrap();

    // 2. Alice retracts the email at T=200
    t.transact(vec![Fact {
        e: 1,
        ident: ":user/email".into(),
        v: Value::String("context@test.com".into()),
        op: false,
        cas_old_v: None,
        valid_time: Some(200),
    }])
    .unwrap();

    // 3. Bob attempts to claim the email retroactively at T=150 (OVERLAP! Alice owns it 100-200)
    let bad_overlap = t.transact(vec![Fact {
        e: 2,
        ident: ":user/email".into(),
        v: Value::String("context@test.com".into()),
        op: true,
        cas_old_v: None,
        valid_time: Some(150),
    }]);
    assert!(
        bad_overlap.is_err(),
        "Must prevent overlapping claims inside an active interval"
    );

    // 4. Bob claims the email at T=250 (NO OVERLAP! Alice freed it at 250)
    let valid_claim = t.transact(vec![Fact {
        e: 2,
        ident: ":user/email".into(),
        v: Value::String("context@test.com".into()),
        op: true,
        cas_old_v: None,
        valid_time: Some(250),
    }]);
    assert!(
        valid_claim.is_ok(),
        "Must allow claiming a unique value after it was freed in the timeline"
    );
}

fn phase5a_tx_schema() -> SchemaMap {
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
    schema.add_attribute_full(
        ":address/city",
        ValueType::String,
        UniqueMode::None,
        Cardinality::One,
        false,
        false,
    );
    schema.add_attribute_full(
        ":address/detail",
        ValueType::Ref,
        UniqueMode::None,
        Cardinality::One,
        true,
        false,
    );
    schema.add_attribute(":detail/note", ValueType::String, false);
    schema.add_attribute(":user/friend", ValueType::Ref, false);
    schema.add_attribute_full(
        ":user/tag",
        ValueType::String,
        UniqueMode::None,
        Cardinality::Many,
        false,
        false,
    );
    schema.add_attribute_full(
        ":user/code",
        ValueType::String,
        UniqueMode::Identity,
        Cardinality::Many,
        false,
        false,
    );
    schema.add_attribute(":price/amount", ValueType::Int64, false);
    schema
}

async fn setup_phase5a_transactor() -> (Transactor, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let wal_path = dir.path().join("wal");
    let (tx, _) = Transactor::new(wal_path, phase5a_tx_schema(), Config::default()).unwrap();
    (tx, dir)
}

#[test]
fn test_from_conversions_for_fact_entity_ref_and_tx_value() {
    let eref: EntityRef = 42u64.into();
    assert_eq!(eref, EntityRef::Id(42));

    let lit: TxValue = Value::Int64(7).into();
    assert_eq!(lit, TxValue::Literal(Value::Int64(7)));

    let rval: TxValue = EntityRef::TempId("t1".into()).into();
    assert_eq!(rval, TxValue::Ref(EntityRef::TempId("t1".into())));

    let add_op: TxOp = Fact {
        e: 1,
        ident: ":a".into(),
        v: Value::Boolean(true),
        op: true,
        cas_old_v: None,
        valid_time: Some(50),
    }
    .into();
    assert_eq!(
        add_op,
        TxOp::Add {
            e: EntityRef::Id(1),
            ident: ":a".into(),
            v: TxValue::Literal(Value::Boolean(true)),
            valid_time: Some(50),
        }
    );

    let retract_op: TxOp = Fact {
        e: 2,
        ident: ":a".into(),
        v: Value::Boolean(true),
        op: false,
        cas_old_v: None,
        valid_time: None,
    }
    .into();
    assert!(matches!(
        retract_op,
        TxOp::Retract {
            e: EntityRef::Id(2),
            ..
        }
    ));

    let cas_op: TxOp = Fact {
        e: 3,
        ident: ":a".into(),
        v: Value::Int64(2),
        op: true,
        cas_old_v: Some(Value::Int64(1)),
        valid_time: Some(99),
    }
    .into();
    assert_eq!(
        cas_op,
        TxOp::Cas {
            e: EntityRef::Id(3),
            ident: ":a".into(),
            old_v: Some(Value::Int64(1)),
            new_v: Value::Int64(2),
            valid_time: Some(99),
        }
    );
}

#[tokio::test]
async fn test_tx_ops_reified_tx_entity_id_zero_in_subject_and_ref_value() {
    let (mut t, _dir) = setup_phase5a_transactor().await;
    let report = t
        .transact_ops_at(
            vec![
                TxOp::Add {
                    e: EntityRef::Id(0),
                    ident: ":user/name".into(),
                    v: TxValue::Literal(Value::String("tx-meta".into())),
                    valid_time: None,
                },
                TxOp::Add {
                    e: EntityRef::Id(10),
                    ident: ":user/friend".into(),
                    v: TxValue::Ref(EntityRef::Id(0)),
                    valid_time: None,
                },
            ],
            1_000,
        )
        .unwrap();

    let tx_id = report.tx_id;
    let a_name = t.schema.get_id(":user/name").unwrap();
    let a_friend = t.schema.get_id(":user/friend").unwrap();
    assert_eq!(
        t.resolve_current_value(tx_id, a_name, 1_000).unwrap(),
        Some(Value::String("tx-meta".into()))
    );
    assert_eq!(
        t.resolve_current_value(10, a_friend, 1_000).unwrap(),
        Some(Value::Ref(tx_id))
    );
}

#[tokio::test]
async fn test_monotonic_entity_id_allocator_avoids_low_and_high_manual_ids() {
    let (mut t, _dir) = setup_phase5a_transactor().await;
    assert_eq!(t.next_entity_id, MIN_AUTO_ENTITY_ID);

    // Manual low ID (42) must not pull allocator below MIN_AUTO_ENTITY_ID
    let r1 = t
        .transact_ops(vec![
            TxOp::Add {
                e: EntityRef::Id(42),
                ident: ":user/name".into(),
                v: Value::String("Low".into()).into(),
                valid_time: None,
            },
            TxOp::Add {
                e: EntityRef::TempId("first".into()),
                ident: ":user/name".into(),
                v: Value::String("Auto1".into()).into(),
                valid_time: None,
            },
        ])
        .unwrap();
    assert_eq!(r1.tempids.get("first"), Some(&MIN_AUTO_ENTITY_ID));
    assert_eq!(t.next_entity_id, MIN_AUTO_ENTITY_ID + 1);

    // Manual high ID (2_500_000) advances allocator strictly past it
    t.transact_ops(vec![TxOp::Add {
        e: EntityRef::Id(2_500_000),
        ident: ":user/name".into(),
        v: Value::String("High".into()).into(),
        valid_time: None,
    }])
    .unwrap();
    assert_eq!(t.next_entity_id, 2_500_001);

    let r3 = t
        .transact_ops(vec![TxOp::Add {
            e: EntityRef::TempId("second".into()),
            ident: ":user/name".into(),
            v: Value::String("Auto2".into()).into(),
            valid_time: None,
        }])
        .unwrap();
    assert_eq!(r3.tempids.get("second"), Some(&2_500_001));
}

#[tokio::test]
async fn test_allocator_hydrates_from_wal_and_persisted_eavt_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let wal_path = dir.path().join("wal");
    let eavt_path = dir.path().join("eavt.idx");

    let mut eavt = crate::btree::EavtIndex::open(&eavt_path).unwrap();
    eavt.put_one(3_000_000, 100, &Value::String("DiskMax".into()))
        .unwrap();
    eavt.flush().unwrap();
    let eavt_snap = Arc::new(eavt.snapshot());

    // WAL has a lower entity, while persisted EAVT has 3_000_000
    {
        let (mut t, _) =
            Transactor::new(&wal_path, phase5a_tx_schema(), Config::default()).unwrap();
        t.transact_ops(vec![TxOp::Add {
            e: EntityRef::Id(1_500_000),
            ident: ":user/name".into(),
            v: Value::String("WalEnt".into()).into(),
            valid_time: None,
        }])
        .unwrap();
        if let Some(rx) = t.take_sync_rx() {
            let _ = rx.await;
        }
    }

    let (reopened, _) = Transactor::new_with_persisted_tx(
        &wal_path,
        phase5a_tx_schema(),
        Config::default(),
        0,
        Some(eavt_snap),
        None,
    )
    .unwrap();
    assert_eq!(reopened.next_entity_id, 3_000_001);
}

#[tokio::test]
async fn test_lookup_ref_resolution_in_subject_and_value_positions() {
    let (mut t, _dir) = setup_phase5a_transactor().await;
    let r1 = t
        .transact_ops_at(
            vec![
                TxOp::Add {
                    e: EntityRef::TempId("alice".into()),
                    ident: ":user/email".into(),
                    v: Value::String("alice@ex.com".into()).into(),
                    valid_time: None,
                },
                TxOp::Add {
                    e: EntityRef::TempId("bob".into()),
                    ident: ":user/email".into(),
                    v: Value::String("bob@ex.com".into()).into(),
                    valid_time: None,
                },
            ],
            100,
        )
        .unwrap();
    let alice_id = r1.tempids["alice"];
    let bob_id = r1.tempids["bob"];

    // Link Alice -> Bob using lookup refs in BOTH subject and TxValue::Ref positions
    t.transact_ops_at(
        vec![TxOp::Add {
            e: EntityRef::LookupRef(
                ":user/email".into(),
                Box::new(Value::String("alice@ex.com".into())),
            ),
            ident: ":user/friend".into(),
            v: TxValue::Ref(EntityRef::LookupRef(
                ":user/email".into(),
                Box::new(Value::String("bob@ex.com".into())),
            )),
            valid_time: None,
        }],
        200,
    )
    .unwrap();

    let a_friend = t.schema.get_id(":user/friend").unwrap();
    assert_eq!(
        t.resolve_current_value(alice_id, a_friend, 200).unwrap(),
        Some(Value::Ref(bob_id))
    );
}

#[tokio::test]
async fn test_lookup_ref_rejects_non_unique_undefined_and_missing_value() {
    let (mut t, _dir) = setup_phase5a_transactor().await;

    // Non-unique attribute
    let err_non_unique = t.transact_ops(vec![TxOp::Add {
        e: EntityRef::LookupRef(":user/name".into(), Box::new(Value::String("Alice".into()))),
        ident: ":user/name".into(),
        v: Value::String("Alice2".into()).into(),
        valid_time: None,
    }]);
    assert!(matches!(err_non_unique, Err(MesoError::InvalidQuery(_))));

    // Undefined attribute
    let err_undef = t.transact_ops(vec![TxOp::Add {
        e: EntityRef::LookupRef(":no/such".into(), Box::new(Value::String("x".into()))),
        ident: ":user/name".into(),
        v: Value::String("Alice".into()).into(),
        valid_time: None,
    }]);
    assert!(matches!(err_undef, Err(MesoError::InvalidQuery(_))));

    // Unique attribute, value not found
    let err_missing = t.transact_ops(vec![TxOp::Add {
        e: EntityRef::LookupRef(
            ":user/email".into(),
            Box::new(Value::String("ghost@ex.com".into())),
        ),
        ident: ":user/name".into(),
        v: Value::String("Ghost".into()).into(),
        valid_time: None,
    }]);
    assert!(matches!(err_missing, Err(MesoError::InvalidQuery(_))));
}

#[tokio::test]
async fn test_unique_identity_upsert_vs_unique_value_conflict() {
    let (mut t, _dir) = setup_phase5a_transactor().await;

    let r1 = t
        .transact_ops_at(
            vec![
                TxOp::Add {
                    e: EntityRef::TempId("u1".into()),
                    ident: ":user/email".into(),
                    v: Value::String("a@b.com".into()).into(),
                    valid_time: None,
                },
                TxOp::Add {
                    e: EntityRef::TempId("u1".into()),
                    ident: ":user/ssn".into(),
                    v: Value::String("111-11-1111".into()).into(),
                    valid_time: None,
                },
                TxOp::Add {
                    e: EntityRef::TempId("u1".into()),
                    ident: ":user/name".into(),
                    v: Value::String("Alice v1".into()).into(),
                    valid_time: None,
                },
            ],
            100,
        )
        .unwrap();
    let alice_id = r1.tempids["u1"];

    // Upsert via :user/email (UniqueMode::Identity) binds new TempId to existing alice_id
    let r2 = t
        .transact_ops_at(
            vec![
                TxOp::Add {
                    e: EntityRef::TempId("upsert-alice".into()),
                    ident: ":user/email".into(),
                    v: Value::String("a@b.com".into()).into(),
                    valid_time: None,
                },
                TxOp::Add {
                    e: EntityRef::TempId("upsert-alice".into()),
                    ident: ":user/name".into(),
                    v: Value::String("Alice v2".into()).into(),
                    valid_time: None,
                },
            ],
            200,
        )
        .unwrap();
    assert_eq!(r2.tempids["upsert-alice"], alice_id);

    let a_name = t.schema.get_id(":user/name").unwrap();
    assert_eq!(
        t.resolve_current_value(alice_id, a_name, 200).unwrap(),
        Some(Value::String("Alice v2".into()))
    );

    // TempId colliding on :user/ssn (UniqueMode::Value) MUST error, NOT upsert
    let err_val = t.transact_ops_at(
        vec![TxOp::Add {
            e: EntityRef::TempId("new-user".into()),
            ident: ":user/ssn".into(),
            v: Value::String("111-11-1111".into()).into(),
            valid_time: None,
        }],
        300,
    );
    assert!(matches!(
        err_val,
        Err(MesoError::UniqueConstraintViolation { owner, .. }) if owner == alice_id
    ));
}

#[tokio::test]
async fn test_conflicting_identity_upserts_on_same_tempid_abort_atomically() {
    let (mut t, _dir) = setup_phase5a_transactor().await;

    let r1 = t
        .transact_ops_at(
            vec![
                TxOp::Add {
                    e: EntityRef::TempId("e1".into()),
                    ident: ":user/email".into(),
                    v: Value::String("e1@ex.com".into()).into(),
                    valid_time: None,
                },
                TxOp::Add {
                    e: EntityRef::TempId("e1".into()),
                    ident: ":user/name".into(),
                    v: Value::String("One".into()).into(),
                    valid_time: None,
                },
                TxOp::Add {
                    e: EntityRef::TempId("e2".into()),
                    ident: ":user/code".into(),
                    v: Value::String("CODE-2".into()).into(),
                    valid_time: None,
                },
            ],
            100,
        )
        .unwrap();
    let id1 = r1.tempids["e1"];

    // Same TempId "conflict" matches id1 on :user/email AND id2 on :user/code -> atomic abort
    let conflict = t.transact_ops_at(
        vec![
            TxOp::Add {
                e: EntityRef::TempId("conflict".into()),
                ident: ":user/email".into(),
                v: Value::String("e1@ex.com".into()).into(),
                valid_time: None,
            },
            TxOp::Add {
                e: EntityRef::TempId("conflict".into()),
                ident: ":user/code".into(),
                v: Value::String("CODE-2".into()).into(),
                valid_time: None,
            },
            TxOp::Add {
                e: EntityRef::TempId("conflict".into()),
                ident: ":user/name".into(),
                v: Value::String("Corrupted".into()).into(),
                valid_time: None,
            },
        ],
        200,
    );
    assert!(matches!(
        conflict,
        Err(MesoError::UniqueConstraintViolation { .. })
    ));

    let a_name = t.schema.get_id(":user/name").unwrap();
    assert_eq!(
        t.resolve_current_value(id1, a_name, 200).unwrap(),
        Some(Value::String("One".into()))
    );
}

#[tokio::test]
async fn test_tx_op_cas_nil_expects_absent_and_supports_jit_schema() {
    let (mut t, _dir) = setup_phase5a_transactor().await;

    // CAS with old_v: None on an unknown attribute creates JIT attribute and sets value
    t.transact_ops_at(
        vec![TxOp::Cas {
            e: EntityRef::Id(1),
            ident: ":user/stage".into(),
            old_v: None,
            new_v: Value::String("init".into()),
            valid_time: None,
        }],
        100,
    )
    .unwrap();

    let a_stage = t.schema.get_id(":user/stage").unwrap();
    assert_eq!(
        t.resolve_current_value(1, a_stage, 100).unwrap(),
        Some(Value::String("init".into()))
    );

    // Second CAS expecting None MUST fail now that "init" is present
    let err_non_nil = t.transact_ops_at(
        vec![TxOp::Cas {
            e: EntityRef::Id(1),
            ident: ":user/stage".into(),
            old_v: None,
            new_v: Value::String("second".into()),
            valid_time: None,
        }],
        200,
    );
    assert!(err_non_nil.is_err());

    // CAS with old_v: Some(...) on an undefined attribute fails without JIT creation
    let err_undef = t.transact_ops_at(
        vec![TxOp::Cas {
            e: EntityRef::Id(1),
            ident: ":never/created".into(),
            old_v: Some(Value::String("x".into())),
            new_v: Value::String("y".into()),
            valid_time: None,
        }],
        300,
    );
    assert!(err_undef.is_err());
    assert!(!t.schema.contains_ident(":never/created"));
}

#[tokio::test]
async fn test_tx_op_cas_cardinality_many_swaps_value_and_checks_absent() {
    let (mut t, _dir) = setup_phase5a_transactor().await;
    let a_tag = t.schema.get_id(":user/tag").unwrap();

    // old_v: None succeeds when many-attribute has no values
    t.transact_ops_at(
        vec![TxOp::Cas {
            e: EntityRef::Id(1),
            ident: ":user/tag".into(),
            old_v: None,
            new_v: Value::String("v1".into()),
            valid_time: None,
        }],
        100,
    )
    .unwrap();
    assert!(
        t.resolve_has_many(1, a_tag, &Value::String("v1".into()), 100)
            .unwrap()
    );

    // old_v: None fails once a value exists
    assert!(
        t.transact_ops_at(
            vec![TxOp::Cas {
                e: EntityRef::Id(1),
                ident: ":user/tag".into(),
                old_v: None,
                new_v: Value::String("v2".into()),
                valid_time: None,
            }],
            150,
        )
        .is_err()
    );

    // old_v: Some("v1") -> "v2" retracts "v1" and asserts "v2"
    t.transact_ops_at(
        vec![TxOp::Cas {
            e: EntityRef::Id(1),
            ident: ":user/tag".into(),
            old_v: Some(Value::String("v1".into())),
            new_v: Value::String("v2".into()),
            valid_time: None,
        }],
        200,
    )
    .unwrap();
    assert!(
        !t.resolve_has_many(1, a_tag, &Value::String("v1".into()), 200)
            .unwrap()
    );
    assert!(
        t.resolve_has_many(1, a_tag, &Value::String("v2".into()), 200)
            .unwrap()
    );
}

#[tokio::test]
async fn test_retract_entity_cascades_components_and_cleans_incoming_refs() {
    let (mut t, _dir) = setup_phase5a_transactor().await;

    // Graph:
    //   External(10) --:user/friend--> Parent(1)
    //   Parent(1) --:user/address (component)--> Addr(2) --:address/detail (component)--> Detail(3)
    //   Parent(1) --:user/friend (NON-component)--> Buddy(4)
    t.transact_ops_at(
        vec![
            TxOp::Add {
                e: 1.into(),
                ident: ":user/name".into(),
                v: Value::String("Parent".into()).into(),
                valid_time: None,
            },
            TxOp::Add {
                e: 1.into(),
                ident: ":user/address".into(),
                v: Value::Ref(2).into(),
                valid_time: None,
            },
            TxOp::Add {
                e: 1.into(),
                ident: ":user/friend".into(),
                v: Value::Ref(4).into(),
                valid_time: None,
            },
            TxOp::Add {
                e: 2.into(),
                ident: ":address/city".into(),
                v: Value::String("Phoenix".into()).into(),
                valid_time: None,
            },
            TxOp::Add {
                e: 2.into(),
                ident: ":address/detail".into(),
                v: Value::Ref(3).into(),
                valid_time: None,
            },
            TxOp::Add {
                e: 3.into(),
                ident: ":detail/note".into(),
                v: Value::String("Suite 5".into()).into(),
                valid_time: None,
            },
            TxOp::Add {
                e: 4.into(),
                ident: ":user/name".into(),
                v: Value::String("Buddy".into()).into(),
                valid_time: None,
            },
            TxOp::Add {
                e: 10.into(),
                ident: ":user/name".into(),
                v: Value::String("External".into()).into(),
                valid_time: None,
            },
            TxOp::Add {
                e: 10.into(),
                ident: ":user/friend".into(),
                v: Value::Ref(1).into(),
                valid_time: None,
            },
        ],
        100,
    )
    .unwrap();

    t.transact_ops_at(
        vec![TxOp::RetractEntity {
            e: EntityRef::Id(1),
            valid_time: None,
        }],
        200,
    )
    .unwrap();

    let a_name = t.schema.get_id(":user/name").unwrap();
    let a_city = t.schema.get_id(":address/city").unwrap();
    let a_note = t.schema.get_id(":detail/note").unwrap();
    let a_friend = t.schema.get_id(":user/friend").unwrap();

    // Parent(1), component Addr(2), and component Detail(3) are all retracted
    assert_eq!(t.resolve_current_value(1, a_name, 200).unwrap(), None);
    assert_eq!(t.resolve_current_value(2, a_city, 200).unwrap(), None);
    assert_eq!(t.resolve_current_value(3, a_note, 200).unwrap(), None);
    // Incoming ref from External(10) -> Parent(1) is cleaned up, while External(10)'s name survives
    assert_eq!(t.resolve_current_value(10, a_friend, 200).unwrap(), None);
    assert_eq!(
        t.resolve_current_value(10, a_name, 200).unwrap(),
        Some(Value::String("External".into()))
    );
    // Non-component Buddy(4) is NOT cascaded
    assert_eq!(
        t.resolve_current_value(4, a_name, 200).unwrap(),
        Some(Value::String("Buddy".into()))
    );
}

#[tokio::test]
async fn test_retract_entity_cyclic_component_graph_terminates_cleanly() {
    let (mut t, _dir) = setup_phase5a_transactor().await;

    // Deliberate component cycle: 1 -> 2 -> 1
    t.transact_ops_at(
        vec![
            TxOp::Add {
                e: 1.into(),
                ident: ":user/name".into(),
                v: Value::String("A".into()).into(),
                valid_time: None,
            },
            TxOp::Add {
                e: 1.into(),
                ident: ":user/address".into(),
                v: Value::Ref(2).into(),
                valid_time: None,
            },
            TxOp::Add {
                e: 2.into(),
                ident: ":address/city".into(),
                v: Value::String("B".into()).into(),
                valid_time: None,
            },
            TxOp::Add {
                e: 2.into(),
                ident: ":address/detail".into(),
                v: Value::Ref(1).into(),
                valid_time: None,
            },
        ],
        100,
    )
    .unwrap();

    t.transact_ops_at(
        vec![TxOp::RetractEntity {
            e: EntityRef::Id(1),
            valid_time: None,
        }],
        200,
    )
    .unwrap();

    let a_name = t.schema.get_id(":user/name").unwrap();
    let a_city = t.schema.get_id(":address/city").unwrap();
    let a_addr = t.schema.get_id(":user/address").unwrap();
    let a_detail = t.schema.get_id(":address/detail").unwrap();
    assert_eq!(t.resolve_current_value(1, a_name, 200).unwrap(), None);
    assert_eq!(t.resolve_current_value(1, a_addr, 200).unwrap(), None);
    assert_eq!(t.resolve_current_value(2, a_city, 200).unwrap(), None);
    assert_eq!(t.resolve_current_value(2, a_detail, 200).unwrap(), None);
}

#[tokio::test]
async fn test_retract_range_cancels_mid_interval_assertions_and_resumes_at_end() {
    let (mut t, _dir) = setup_phase5a_transactor().await;
    let a_price = t.schema.get_id(":price/amount").unwrap();

    // Timeline: t=100 -> 10, t=200 -> 20, t=300 -> 30
    t.transact_ops_at(
        vec![
            TxOp::Add {
                e: 1.into(),
                ident: ":price/amount".into(),
                v: Value::Int64(10).into(),
                valid_time: Some(100),
            },
            TxOp::Add {
                e: 1.into(),
                ident: ":price/amount".into(),
                v: Value::Int64(20).into(),
                valid_time: Some(200),
            },
            TxOp::Add {
                e: 1.into(),
                ident: ":price/amount".into(),
                v: Value::Int64(30).into(),
                valid_time: Some(300),
            },
        ],
        400,
    )
    .unwrap();

    // Delete valid-time range [150, 350): must cancel 10 at 150, cancel 20 at 200, cancel 30 at 300,
    // and resume 30 at valid_to = 350!
    t.transact_ops_at(
        vec![TxOp::RetractRange {
            e: EntityRef::Id(1),
            ident: ":price/amount".into(),
            valid_from: 150,
            valid_to: 350,
        }],
        500,
    )
    .unwrap();

    assert_eq!(
        t.resolve_current_value(1, a_price, 120).unwrap(),
        Some(Value::Int64(10))
    );
    assert_eq!(t.resolve_current_value(1, a_price, 150).unwrap(), None);
    assert_eq!(t.resolve_current_value(1, a_price, 200).unwrap(), None);
    assert_eq!(t.resolve_current_value(1, a_price, 300).unwrap(), None);
    assert_eq!(t.resolve_current_value(1, a_price, 349).unwrap(), None);
    assert_eq!(
        t.resolve_current_value(1, a_price, 350).unwrap(),
        Some(Value::Int64(30))
    );
}

#[tokio::test]
async fn test_retract_range_cardinality_many_and_boundary_validation() {
    let (mut t, _dir) = setup_phase5a_transactor().await;
    let a_tag = t.schema.get_id(":user/tag").unwrap();

    t.transact_ops_at(
        vec![
            TxOp::Add {
                e: 1.into(),
                ident: ":user/tag".into(),
                v: Value::String("t1".into()).into(),
                valid_time: Some(100),
            },
            TxOp::Add {
                e: 1.into(),
                ident: ":user/tag".into(),
                v: Value::String("t2".into()).into(),
                valid_time: Some(200),
            },
        ],
        300,
    )
    .unwrap();

    // Inverted range errors
    assert!(matches!(
        t.transact_ops(vec![TxOp::RetractRange {
            e: 1.into(),
            ident: ":user/tag".into(),
            valid_from: 300,
            valid_to: 100,
        }]),
        Err(MesoError::InvalidQuery(_))
    ));

    // Empty range [200, 200) is a no-op
    let noop = t
        .transact_ops_at(
            vec![TxOp::RetractRange {
                e: 1.into(),
                ident: ":user/tag".into(),
                valid_from: 200,
                valid_to: 200,
            }],
            350,
        )
        .unwrap();
    assert_eq!(noop.datoms_written, 0);

    // Delete [150, 250) on Cardinality::Many -> t1 & t2 absent inside [150, 250), resumed at 250
    t.transact_ops_at(
        vec![TxOp::RetractRange {
            e: 1.into(),
            ident: ":user/tag".into(),
            valid_from: 150,
            valid_to: 250,
        }],
        400,
    )
    .unwrap();

    assert!(
        t.resolve_has_many(1, a_tag, &Value::String("t1".into()), 120)
            .unwrap()
    );
    assert!(
        !t.resolve_has_many(1, a_tag, &Value::String("t1".into()), 200)
            .unwrap()
    );
    assert!(
        !t.resolve_has_many(1, a_tag, &Value::String("t2".into()), 200)
            .unwrap()
    );
    assert!(
        t.resolve_has_many(1, a_tag, &Value::String("t1".into()), 250)
            .unwrap()
    );
    assert!(
        t.resolve_has_many(1, a_tag, &Value::String("t2".into()), 250)
            .unwrap()
    );
}

#[tokio::test]
async fn test_batch_overlay_retroactive_write_does_not_shadow_newer_committed_base() {
    let (mut t, _dir) = setup_phase5a_transactor().await;
    let a_name = t.schema.get_id(":user/name").unwrap();

    // Commit base value "newer" at t=300
    t.transact_ops_at(
        vec![TxOp::Add {
            e: 1.into(),
            ident: ":user/name".into(),
            v: Value::String("newer".into()).into(),
            valid_time: Some(300),
        }],
        300,
    )
    .unwrap();

    // Single transaction: retroactive write "older" at t=150 FOLLOWED BY CAS at t=350 expecting "newer"
    t.transact_ops_at(
        vec![
            TxOp::Add {
                e: 1.into(),
                ident: ":user/name".into(),
                v: Value::String("older".into()).into(),
                valid_time: Some(150),
            },
            TxOp::Cas {
                e: 1.into(),
                ident: ":user/name".into(),
                old_v: Some(Value::String("newer".into())),
                new_v: Value::String("newest".into()),
                valid_time: Some(350),
            },
        ],
        400,
    )
    .unwrap();

    assert_eq!(
        t.resolve_current_value(1, a_name, 200).unwrap(),
        Some(Value::String("older".into()))
    );
    assert_eq!(
        t.resolve_current_value(1, a_name, 300).unwrap(),
        Some(Value::String("newer".into()))
    );
    assert_eq!(
        t.resolve_current_value(1, a_name, 350).unwrap(),
        Some(Value::String("newest".into()))
    );
}

#[tokio::test]
async fn test_batch_overlay_chained_cas_and_same_tx_unique_transfer() {
    let (mut t, _dir) = setup_phase5a_transactor().await;
    let a_name = t.schema.get_id(":user/name").unwrap();
    let a_ssn = t.schema.get_id(":user/ssn").unwrap();

    t.transact_ops_at(
        vec![TxOp::Add {
            e: 1.into(),
            ident: ":user/ssn".into(),
            v: Value::String("999".into()).into(),
            valid_time: None,
        }],
        100,
    )
    .unwrap();

    // Single tx: chained CAS (nil -> "a" -> "b") AND unique SSN transfer (1 -> 2)
    t.transact_ops_at(
        vec![
            TxOp::Cas {
                e: 1.into(),
                ident: ":user/name".into(),
                old_v: None,
                new_v: Value::String("a".into()),
                valid_time: None,
            },
            TxOp::Cas {
                e: 1.into(),
                ident: ":user/name".into(),
                old_v: Some(Value::String("a".into())),
                new_v: Value::String("b".into()),
                valid_time: None,
            },
            TxOp::Retract {
                e: 1.into(),
                ident: ":user/ssn".into(),
                v: Value::String("999".into()).into(),
                valid_time: None,
            },
            TxOp::Add {
                e: 2.into(),
                ident: ":user/ssn".into(),
                v: Value::String("999".into()).into(),
                valid_time: None,
            },
        ],
        200,
    )
    .unwrap();

    assert_eq!(
        t.resolve_current_value(1, a_name, 200).unwrap(),
        Some(Value::String("b".into()))
    );
    assert_eq!(t.resolve_current_value(1, a_ssn, 200).unwrap(), None);
    assert_eq!(
        t.resolve_current_value(2, a_ssn, 200).unwrap(),
        Some(Value::String("999".into()))
    );
}

#[tokio::test]
async fn test_transact_schema_full_persists_unique_identity_and_component_to_wal() {
    let dir = tempfile::tempdir().unwrap();
    let wal_path = dir.path().join("wal");

    {
        let (mut t, _) = Transactor::new(&wal_path, SchemaMap::new(), Config::default()).unwrap();
        let attr = t
            .transact_schema_full(
                ":order/item",
                ValueType::Ref,
                UniqueMode::Identity,
                Cardinality::Many,
                true,
                true,
            )
            .unwrap();
        assert_eq!(attr.unique, UniqueMode::Identity);
        assert!(attr.is_component);
        assert!(attr.no_history);
        if let Some(rx) = t.take_sync_rx() {
            let _ = rx.await;
        }
    }

    let (reopened, _) = Transactor::new(&wal_path, SchemaMap::new(), Config::default()).unwrap();
    let recovered = reopened.schema.get_by_ident(":order/item").unwrap();
    assert_eq!(recovered.value_type, ValueType::Ref);
    assert_eq!(recovered.unique, UniqueMode::Identity);
    assert_eq!(recovered.cardinality, Cardinality::Many);
    assert!(recovered.is_component);
    assert!(recovered.no_history);
}

#[tokio::test]
async fn test_transactor_evict_entity_clears_indices_and_frees_unique_key() {
    let (mut t, _dir) = setup_phase5a_transactor().await;
    let a_ssn = t.schema.get_id(":user/ssn").unwrap();
    let a_friend = t.schema.get_id(":user/friend").unwrap();

    t.transact_ops_at(
        vec![
            TxOp::Add {
                e: 99.into(),
                ident: ":user/ssn".into(),
                v: Value::String("555".into()).into(),
                valid_time: None,
            },
            TxOp::Add {
                e: 10.into(),
                ident: ":user/friend".into(),
                v: Value::Ref(99).into(),
                valid_time: None,
            },
        ],
        100,
    )
    .unwrap();

    t.evict_entity(99);

    assert_eq!(t.resolve_current_value(99, a_ssn, 100).unwrap(), None);
    assert_eq!(t.resolve_current_value(10, a_friend, 100).unwrap(), None);
    assert_eq!(
        t.resolve_unique_owner(a_ssn, &Value::String("555".into()), 100)
            .unwrap(),
        None
    );

    // Another entity can now claim the previously held unique SSN without conflict
    t.transact_ops_at(
        vec![TxOp::Add {
            e: 20.into(),
            ident: ":user/ssn".into(),
            v: Value::String("555".into()).into(),
            valid_time: None,
        }],
        200,
    )
    .unwrap();
    assert_eq!(
        t.resolve_unique_owner(a_ssn, &Value::String("555".into()), 200)
            .unwrap(),
        Some(20)
    );
}

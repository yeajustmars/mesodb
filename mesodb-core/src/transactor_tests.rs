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

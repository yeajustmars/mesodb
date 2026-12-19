// mesodb-core/src/wire_tests.rs

use super::*;

#[test]
fn test_wire_batch_round_trip() {
    let mut builder = WireBatchBuilder::new(10);

    let fact_1 = Fact {
        e: 42,
        ident: ":user/name".into(),
        v: Value::String("Alice".into()),
        op: true,
        cas_old_v: Some(Value::String("Alicia".into())),
        valid_time: None,
    };

    let fact_2 = Fact {
        e: 99,
        ident: ":user/age".into(),
        v: Value::Int64(30),
        op: false,
        cas_old_v: None,
        valid_time: Some(1_500_000_000),
    };

    builder.append(&fact_1).unwrap();
    builder.append(&fact_2).unwrap();

    let batch = builder.finish().unwrap();
    assert_eq!(batch.num_rows(), 2);
    assert_eq!(batch.num_columns(), WIRE_COL_COUNT);

    let decoded_facts = parse_wire_batch(&batch).unwrap();
    assert_eq!(decoded_facts.len(), 2);

    assert_eq!(decoded_facts[0].e, 42);
    assert_eq!(decoded_facts[0].ident, ":user/name");
    assert_eq!(decoded_facts[0].v, Value::String("Alice".into()));
    assert!(decoded_facts[0].op);
    assert_eq!(
        decoded_facts[0].cas_old_v,
        Some(Value::String("Alicia".into()))
    );
    assert_eq!(decoded_facts[0].valid_time, None);

    assert_eq!(decoded_facts[1].e, 99);
    assert_eq!(decoded_facts[1].ident, ":user/age");
    assert_eq!(decoded_facts[1].v, Value::Int64(30));
    assert!(!decoded_facts[1].op);
    assert_eq!(decoded_facts[1].cas_old_v, None);
    assert_eq!(decoded_facts[1].valid_time, Some(1_500_000_000));
}

#[test]
fn test_wire_batch_all_value_variants() {
    let mut builder = WireBatchBuilder::new(12);
    let uuid_bytes = [8u8; 16];

    let facts = vec![
        Fact {
            e: 1,
            ident: ":type/bool".into(),
            v: Value::Boolean(true),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
        Fact {
            e: 2,
            ident: ":type/int".into(),
            v: Value::Int64(-42),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
        Fact {
            e: 3,
            ident: ":type/float".into(),
            v: Value::Float64(-0.0),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
        Fact {
            e: 4,
            ident: ":type/str".into(),
            v: Value::String("Data".into()),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
        Fact {
            e: 5,
            ident: ":type/ref".into(),
            v: Value::Ref(999),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
        Fact {
            e: 6,
            ident: ":type/inst".into(),
            v: Value::Timestamp(1_700_000_000),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
        Fact {
            e: 7,
            ident: ":type/uuid".into(),
            v: Value::Uuid(uuid_bytes),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
        Fact {
            e: 8,
            ident: ":type/kw".into(),
            v: Value::Keyword(":status/active".into()),
            op: true,
            cas_old_v: Some(Value::Keyword(":status/pending".into())),
            valid_time: None,
        },
        Fact {
            e: 9,
            ident: ":type/dec".into(),
            v: Value::decimal(12350, 2),
            op: true,
            cas_old_v: Some(Value::decimal(10000, 2)),
            valid_time: None,
        },
        Fact {
            e: 10,
            ident: ":type/bytes".into(),
            v: Value::Bytes(vec![0xde, 0xad, 0xbe, 0xef]),
            op: true,
            cas_old_v: Some(Value::Bytes(vec![0x01, 0x02])),
            valid_time: None,
        },
    ];

    for fact in &facts {
        builder.append(fact).unwrap();
    }

    let batch = builder.finish().unwrap();
    assert_eq!(batch.num_rows(), 10);

    let decoded = parse_wire_batch(&batch).unwrap();
    assert_eq!(decoded.len(), 10);

    for (i, original) in facts.iter().enumerate() {
        assert_eq!(decoded[i].e, original.e);
        assert_eq!(decoded[i].ident, original.ident);
        assert_eq!(
            decoded[i].v, original.v,
            "Mismatch on value variant index {i}"
        );
        assert_eq!(decoded[i].cas_old_v, original.cas_old_v);
    }

    // Verify -0.0 was canonicalized to +0.0
    if let Value::Float64(f) = decoded[2].v {
        assert_eq!(f.to_bits(), 0.0_f64.to_bits());
    } else {
        panic!("Expected Float64");
    }
}

#[test]
fn test_wire_batch_empty_payload() {
    let mut builder = WireBatchBuilder::new(10);

    let batch = builder.finish().unwrap();
    assert_eq!(batch.num_rows(), 0);

    let decoded = parse_wire_batch(&batch).unwrap();
    assert!(decoded.is_empty());
}

#[test]
fn test_wire_batch_mixed_cas_alignment() {
    let mut builder = WireBatchBuilder::new(10);

    let facts = vec![
        Fact {
            e: 1,
            ident: ":test/a".into(),
            v: Value::Int64(1),
            op: true,
            cas_old_v: Some(Value::Int64(0)),
            valid_time: None,
        },
        Fact {
            e: 2,
            ident: ":test/b".into(),
            v: Value::String("B".into()),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
        Fact {
            e: 3,
            ident: ":test/c".into(),
            v: Value::Ref(100),
            op: true,
            cas_old_v: Some(Value::Ref(99)),
            valid_time: None,
        },
    ];

    for fact in &facts {
        builder.append(fact).unwrap();
    }

    let batch = builder.finish().unwrap();
    let decoded = parse_wire_batch(&batch).unwrap();

    assert_eq!(decoded.len(), 3);
    assert_eq!(decoded[0].cas_old_v, Some(Value::Int64(0)));
    assert_eq!(decoded[1].cas_old_v, None);
    assert_eq!(decoded[2].cas_old_v, Some(Value::Ref(99)));
}

#[test]
fn test_wire_batch_auto_expansion() {
    let initial_capacity = 2;
    let target_rows: u16 = 100;
    let mut builder = WireBatchBuilder::new(initial_capacity);

    for i in 0..target_rows {
        let fact = Fact {
            e: u64::from(i),
            ident: ":sys/scale".into(),
            v: Value::Int64(i64::from(i)),
            op: true,
            cas_old_v: None,
            valid_time: None,
        };
        builder.append(&fact).unwrap();
    }

    let batch = builder.finish().unwrap();
    assert_eq!(batch.num_rows(), usize::from(target_rows));

    let decoded = parse_wire_batch(&batch).unwrap();
    assert_eq!(decoded.len(), usize::from(target_rows));
    assert_eq!(decoded[0].e, 0);
    assert_eq!(decoded[99].e, 99);
    assert_eq!(decoded[99].v, Value::Int64(99));
}

#[test]
fn test_wire_batch_malformed_column_count_no_panic() {
    let schema = Arc::new(Schema::new(vec![Field::new("e", DataType::UInt64, false)]));
    let batch =
        RecordBatch::try_new(schema, vec![Arc::new(UInt64Array::from(vec![1u64]))]).unwrap();

    let res = parse_wire_batch(&batch);
    assert!(matches!(res, Err(MesoError::InvalidWirePayload(_))));
}

#[test]
fn test_wire_batch_malformed_column_type_no_panic() {
    // 24 columns, but column 0 ('e') has Int64 instead of UInt64
    let mut fields = Vec::with_capacity(WIRE_COL_COUNT);
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(WIRE_COL_COUNT);
    for i in 0..WIRE_COL_COUNT {
        fields.push(Field::new(format!("c{i}"), DataType::Int64, true));
        cols.push(Arc::new(Int64Array::from(vec![Some(1i64)])));
    }
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).unwrap();

    let res = parse_wire_batch(&batch);
    assert!(matches!(res, Err(MesoError::InvalidWirePayload(_))));
}

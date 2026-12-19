// mesodb-server/src/dto_tests.rs

use super::*;
use axum::http::StatusCode;

#[test]
fn test_schema_all_10_value_types_and_invalid_rejection() {
    let cases = [
        ("Boolean", ValueType::Boolean),
        (":db.type/boolean", ValueType::Boolean),
        ("Int64", ValueType::Int64),
        (":db.type/long", ValueType::Int64),
        ("Float64", ValueType::Float64),
        (":db.type/double", ValueType::Float64),
        ("String", ValueType::String),
        (":db.type/string", ValueType::String),
        ("Ref", ValueType::Ref),
        (":db.type/ref", ValueType::Ref),
        ("Timestamp", ValueType::Timestamp),
        (":db.type/instant", ValueType::Timestamp),
        ("Uuid", ValueType::Uuid),
        (":db.type/uuid", ValueType::Uuid),
        ("Keyword", ValueType::Keyword),
        (":db.type/keyword", ValueType::Keyword),
        ("Decimal", ValueType::Decimal),
        (":db.type/bigdec", ValueType::Decimal),
        ("Bytes", ValueType::Bytes),
        (":db.type/bytes", ValueType::Bytes),
    ];

    for (raw_vt, expected_vt) in cases {
        let dto = SchemaAttributeDto {
            ident: ":test/attr".to_string(),
            value_type: raw_vt.to_string(),
            cardinality: Some("many".to_string()),
            unique: Some("identity".to_string()),
            is_unique: false,
            is_component: true,
            no_history: true,
        };
        let spec = dto.into_attribute_spec().unwrap();
        assert_eq!(spec.value_type, expected_vt);
        assert_eq!(spec.cardinality, Cardinality::Many);
        assert_eq!(spec.unique, UniqueMode::Identity);
        assert!(spec.is_component);
        assert!(spec.no_history);
    }

    // Legacy is_unique fallback
    let legacy = SchemaAttributeDto {
        ident: ":user/email".to_string(),
        value_type: "String".to_string(),
        cardinality: None,
        unique: None,
        is_unique: true,
        is_component: false,
        no_history: false,
    }
    .into_attribute_spec()
    .unwrap();
    assert_eq!(legacy.cardinality, Cardinality::One);
    assert_eq!(legacy.unique, UniqueMode::Value);

    // Reject typo value_type with 400 BadRequest (never silently fall back to String!)
    let bad_vt = SchemaAttributeDto {
        ident: ":user/age".to_string(),
        value_type: "Int65".to_string(),
        cardinality: None,
        unique: None,
        is_unique: false,
        is_component: false,
        no_history: false,
    }
    .into_attribute_spec()
    .unwrap_err();
    assert_eq!(bad_vt.status_code(), StatusCode::BAD_REQUEST);

    // EDN schema vector parsing
    let edn_specs = parse_edn_schema(
        r"[{:db/ident :user/email
                 :db/valueType :db.type/string
                 :db/unique :db.unique/identity
                 :db/cardinality :db.cardinality/one
                 :db/isComponent false
                 :db/noHistory true}]",
    )
    .unwrap();
    assert_eq!(edn_specs.len(), 1);
    assert_eq!(edn_specs[0].ident, ":user/email");
    assert_eq!(edn_specs[0].value_type, ValueType::String);
    assert_eq!(edn_specs[0].unique, UniqueMode::Identity);
    assert!(edn_specs[0].no_history);
}

#[test]
fn test_json_value_parsing_all_10_types() {
    assert_eq!(
        parse_json_value(&serde_json::json!(true), None).unwrap(),
        Value::Boolean(true)
    );
    assert_eq!(
        parse_json_value(&serde_json::json!(42), None).unwrap(),
        Value::Int64(42)
    );
    assert_eq!(
        parse_json_value(&serde_json::json!(3.25), None).unwrap(),
        Value::Float64(3.25)
    );
    assert_eq!(
        parse_json_value(&serde_json::json!("hello"), None).unwrap(),
        Value::String("hello".to_string())
    );
    assert_eq!(
        parse_json_value(&serde_json::json!({"$ref": 99}), None).unwrap(),
        Value::Ref(99)
    );
    assert_eq!(
        parse_json_value(&serde_json::json!({"$keyword": ":role/admin"}), None).unwrap(),
        Value::Keyword(":role/admin".to_string())
    );
    assert_eq!(
        parse_json_value(
            &serde_json::json!({"$timestamp": "2025-01-01T00:00:00Z"}),
            None
        )
        .unwrap(),
        Value::Timestamp(1_735_689_600_000_000)
    );
    assert_eq!(
        parse_json_value(
            &serde_json::json!({"$uuid": "550e8400-e29b-41d4-a716-446655440000"}),
            None
        )
        .unwrap(),
        Value::Uuid([
            0x55, 0x0e, 0x84, 0x00, 0xe2, 0x9b, 0x41, 0xd4, 0xa7, 0x16, 0x44, 0x66, 0x55, 0x44,
            0x00, 0x00
        ])
    );
    assert_eq!(
        parse_json_value(&serde_json::json!({"$decimal": "123.450"}), None).unwrap(),
        Value::decimal(12345, 2)
    );
    assert_eq!(
        parse_json_value(&serde_json::json!({"$bytes": "deadbeef"}), None).unwrap(),
        Value::Bytes(vec![0xde, 0xad, 0xbe, 0xef])
    );
    assert_eq!(
        parse_json_value(&serde_json::json!({"$bytes": [222, 173, 190, 239]}), None).unwrap(),
        Value::Bytes(vec![0xde, 0xad, 0xbe, 0xef])
    );
}

#[test]
fn test_wire_tx_ops_parsing_all_variants() {
    let mut schema = SchemaMap::new();
    schema.add_attribute_full(
        ":user/email",
        ValueType::String,
        UniqueMode::Identity,
        Cardinality::One,
        false,
        false,
    );
    schema.add_attribute(":user/manager", ValueType::Ref, false);
    schema.add_attribute(":user/age", ValueType::Int64, false);

    let payload = br#"{
            "tx_time": 5000,
            "ops": [
                { "op": "add", "e": "alice", "ident": ":user/email", "v": "alice@example.com" },
                { "op": "add", "e": [":user/email", "alice@example.com"], "ident": ":user/manager", "v": {"$ref": 42} },
                { "op": "retract", "e": 42, "ident": ":user/age", "v": 29, "valid_time": 1000 },
                { "op": "cas", "e": "alice", "ident": ":user/age", "old_v": null, "new_v": 30 },
                { "op": "retract_entity", "e": 99 },
                { "op": "retract_range", "e": 42, "ident": ":user/age", "valid_from": 100, "valid_to": 200 }
            ]
        }"#;

    let resolved = parse_json_transaction(payload, &schema).unwrap();
    let ResolvedJsonTx::Ops { ops, tx_time } = resolved else {
        panic!("Expected Ops variant");
    };
    assert_eq!(tx_time, Some(5000));
    assert_eq!(ops.len(), 6);

    assert_eq!(
        ops[0],
        TxOp::Add {
            e: EntityRef::TempId("alice".to_string()),
            ident: ":user/email".to_string(),
            v: TxValue::Literal(Value::String("alice@example.com".to_string())),
            valid_time: None,
        }
    );
    assert_eq!(
        ops[1],
        TxOp::Add {
            e: EntityRef::LookupRef(
                ":user/email".to_string(),
                Box::new(Value::String("alice@example.com".to_string()))
            ),
            ident: ":user/manager".to_string(),
            v: TxValue::Ref(EntityRef::Id(42)),
            valid_time: None,
        }
    );
    assert_eq!(
        ops[2],
        TxOp::Retract {
            e: EntityRef::Id(42),
            ident: ":user/age".to_string(),
            v: TxValue::Literal(Value::Int64(29)),
            valid_time: Some(1000),
        }
    );
    assert_eq!(
        ops[3],
        TxOp::Cas {
            e: EntityRef::TempId("alice".to_string()),
            ident: ":user/age".to_string(),
            old_v: None,
            new_v: Value::Int64(30),
            valid_time: None,
        }
    );
    assert_eq!(
        ops[4],
        TxOp::RetractEntity {
            e: EntityRef::Id(99),
            valid_time: None,
        }
    );
    assert_eq!(
        ops[5],
        TxOp::RetractRange {
            e: EntityRef::Id(42),
            ident: ":user/age".to_string(),
            valid_from: 100,
            valid_to: 200,
        }
    );
}

#[test]
fn test_edn_query_map_and_raw_vector_parsing() {
    let raw_q = parse_edn_query("[:find ?e :where [?e :user/name ?n]]").unwrap();
    assert_eq!(raw_q.request.query, "[:find ?e :where [?e :user/name ?n]]");
    assert_eq!(raw_q.core_inputs, [] as [mesodb_core::QueryInput; 0]);

    let map_q = parse_edn_query(
        r#"{:query "[:find ?e :in $ ?name :where [?e :user/name ?name]]"
                :as-of 100
                :as-of-tx 2
                :as-of-tx-time #inst "2025-01-01T00:00:00Z"
                :history true
                :inputs ["Alice"]
                :format :tabular
                :timeout-ms 2500}"#,
    )
    .unwrap();
    assert_eq!(
        map_q.request.query,
        "[:find ?e :in $ ?name :where [?e :user/name ?name]]"
    );
    assert_eq!(map_q.request.as_of, Some(100));
    assert_eq!(map_q.request.as_of_tx, Some(2));
    assert_eq!(map_q.request.as_of_tx_time, Some(1_735_689_600_000_000));
    assert!(map_q.request.history);
    assert_eq!(map_q.request.format.as_deref(), Some("tabular"));
    assert_eq!(map_q.request.timeout_ms, Some(2500));
    assert_eq!(
        map_q.core_inputs,
        vec![QueryInput::Scalar(Value::String("Alice".to_string()))]
    );
}

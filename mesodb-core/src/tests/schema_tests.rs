// mesodb-core/src/tests/schema_tests.rs

use super::*;

fn assert_schema_bijection(schema: &SchemaMap) {
    assert_eq!(
        schema.by_ident.len(),
        schema.by_id.len(),
        "SchemaMap by_ident and by_id lengths diverged"
    );
    for (ident, attr) in &schema.by_ident {
        assert_eq!(&attr.ident, ident);
        assert!(
            attr.id < schema.next_id,
            "AttributeId {} must be strictly less than next_id {}",
            attr.id,
            schema.next_id
        );
        let by_id_attr = schema
            .by_id
            .get(&attr.id)
            .expect("Every by_ident entry must exist in by_id");
        assert!(
            Arc::ptr_eq(attr, by_id_attr),
            "by_ident and by_id must point to the exact same Arc<Attribute>"
        );
    }
    for (&id, attr) in &schema.by_id {
        assert_eq!(attr.id, id);
        let by_ident_attr = schema
            .by_ident
            .get(&attr.ident)
            .expect("Every by_id entry must exist in by_ident");
        assert!(
            Arc::ptr_eq(attr, by_ident_attr),
            "by_id and by_ident must point to the exact same Arc<Attribute>"
        );
    }
}

#[test]
fn test_schema_map_creation_and_lookup() {
    let mut schema = SchemaMap::new();

    let email_attr = schema.add_attribute(":user/email", ValueType::String, true);
    assert_eq!(email_attr.id, 100);
    assert_eq!(email_attr.ident, ":user/email");
    assert!(email_attr.is_unique);
    assert_eq!(email_attr.unique, UniqueMode::Value);
    assert_eq!(email_attr.cardinality, Cardinality::One);
    assert!(!email_attr.is_component);
    assert!(!email_attr.no_history);

    let age_attr = schema.add_attribute(":user/age", ValueType::Int64, false);
    assert_eq!(age_attr.id, 101);
    assert_eq!(age_attr.unique, UniqueMode::None);

    let lookup_by_ident = schema.get_by_ident(":user/email").unwrap();
    assert_eq!(lookup_by_ident.id, 100);

    let lookup_by_id = schema.get_by_id(101).unwrap();
    assert_eq!(lookup_by_id.ident, ":user/age");
    assert_eq!(lookup_by_id.value_type, ValueType::Int64);
}

#[test]
fn test_schema_validation_success_and_failure() {
    let mut schema = SchemaMap::new();
    schema.add_attribute(":user/age", ValueType::Int64, false);
    schema.add_attribute(":user/role", ValueType::Keyword, false);
    schema.add_attribute(":user/balance", ValueType::Decimal, false);
    schema.add_attribute(":user/avatar", ValueType::Bytes, false);

    assert!(
        schema
            .validate_value(":user/age", &Value::Int64(30))
            .is_ok()
    );
    assert!(
        schema
            .validate_value(":user/role", &Value::Keyword(":role/admin".into()))
            .is_ok()
    );
    assert!(
        schema
            .validate_value(":user/role", &Value::String(":role/admin".into()))
            .is_err()
    );
    assert!(
        schema
            .validate_value(":user/balance", &Value::decimal(1250, 2))
            .is_ok()
    );
    assert!(
        schema
            .validate_value(":user/avatar", &Value::Bytes(vec![0xde, 0xad]))
            .is_ok()
    );
    assert!(
        schema
            .validate_value(":user/age", &Value::String("30".into()))
            .is_err()
    );
    assert!(
        schema
            .validate_value(":user/ghost", &Value::Int64(30))
            .is_err()
    );
}

#[test]
fn test_schema_auto_increment() {
    let mut schema = SchemaMap::new();
    let a1 = schema.add_attribute(":sys/a", ValueType::Boolean, false);
    let a2 = schema.add_attribute(":sys/b", ValueType::Boolean, false);

    assert_eq!(a1.id, 100);
    assert_eq!(a2.id, 101);
}

#[test]
fn test_schema_timeline_time_travel() {
    let mut timeline = SchemaTimeline::new();

    let mut schema1 = SchemaMap::new();
    schema1.add_attribute(":v1/attr", ValueType::String, false);
    timeline.append_version(1, 1000, schema1);

    let mut schema2 = SchemaMap::new();
    schema2.add_attribute(":v2/attr", ValueType::Int64, false);
    timeline.append_version(2, 2000, schema2);

    assert_eq!(timeline.tx_for_timestamp(1000), 1);
    assert_eq!(timeline.tx_for_timestamp(2000), 2);
    assert_eq!(timeline.tx_for_timestamp(1500), 1);
    assert_eq!(timeline.tx_for_timestamp(2999), 2);
    assert_eq!(timeline.tx_for_timestamp(500), 0);
}

#[test]
fn test_schema_map_idempotent_re_registration_preserves_bijection_and_arc() {
    let mut schema = SchemaMap::default();
    assert_eq!(schema.next_attribute_id(), 100);
    assert_schema_bijection(&schema);

    let a1 = schema.add_attribute(":user/email", ValueType::String, true);
    let a2 = schema.add_attribute_with_cardinality(
        ":user/tag",
        ValueType::Keyword,
        false,
        Cardinality::Many,
    );
    let a3 = schema.add_attribute_full(
        ":symbol/child",
        ValueType::Ref,
        UniqueMode::Identity,
        Cardinality::Many,
        true,
        true,
    );

    assert_eq!(a1.id, 100);
    assert_eq!(a2.id, 101);
    assert_eq!(a3.id, 102);
    assert_eq!(schema.len(), 3);
    assert_eq!(schema.next_attribute_id(), 103);
    assert_schema_bijection(&schema);

    for _ in 0..5 {
        let r1 = schema.add_attribute(":user/email", ValueType::String, true);
        let r1_try = schema
            .try_add_attribute(":user/email", ValueType::String, true)
            .unwrap();
        let r2 = schema.add_attribute_with_cardinality(
            ":user/tag",
            ValueType::Keyword,
            false,
            Cardinality::Many,
        );
        let r2_try = schema
            .try_add_attribute_with_cardinality(
                ":user/tag",
                ValueType::Keyword,
                false,
                Cardinality::Many,
            )
            .unwrap();
        let r3 = schema.add_attribute_full(
            ":symbol/child",
            ValueType::Ref,
            UniqueMode::Identity,
            Cardinality::Many,
            true,
            true,
        );
        let r3_try = schema
            .try_add_attribute_full(
                ":symbol/child",
                ValueType::Ref,
                UniqueMode::Identity,
                Cardinality::Many,
                true,
                true,
            )
            .unwrap();

        assert!(Arc::ptr_eq(&a1, &r1));
        assert!(Arc::ptr_eq(&a1, &r1_try));
        assert!(Arc::ptr_eq(&a2, &r2));
        assert!(Arc::ptr_eq(&a2, &r2_try));
        assert!(Arc::ptr_eq(&a3, &r3));
        assert!(Arc::ptr_eq(&a3, &r3_try));
        assert_eq!(schema.len(), 3);
        assert_eq!(schema.next_attribute_id(), 103);
        assert_schema_bijection(&schema);
    }
}

#[test]
fn test_schema_map_try_add_rejects_every_conflicting_property() {
    let mut schema = SchemaMap::new();
    let base = schema
        .try_add_attribute_full(
            ":sym/edge",
            ValueType::Ref,
            UniqueMode::Value,
            Cardinality::One,
            false,
            false,
        )
        .unwrap();
    assert_eq!(base.id, 100);

    let cases = [
        (
            "value_type",
            ValueType::String,
            UniqueMode::Value,
            Cardinality::One,
            false,
            false,
        ),
        (
            "unique",
            ValueType::Ref,
            UniqueMode::Identity,
            Cardinality::One,
            false,
            false,
        ),
        (
            "unique",
            ValueType::Ref,
            UniqueMode::None,
            Cardinality::One,
            false,
            false,
        ),
        (
            "cardinality",
            ValueType::Ref,
            UniqueMode::Value,
            Cardinality::Many,
            false,
            false,
        ),
        (
            "is_component",
            ValueType::Ref,
            UniqueMode::Value,
            Cardinality::One,
            true,
            false,
        ),
        (
            "no_history",
            ValueType::Ref,
            UniqueMode::Value,
            Cardinality::One,
            false,
            true,
        ),
    ];

    for (expected_field, vt, uniq, card, comp, no_hist) in cases {
        let err = schema
            .try_add_attribute_full(":sym/edge", vt, uniq, card, comp, no_hist)
            .unwrap_err();
        match err {
            MesoError::SchemaConflict { ident, reason } => {
                assert_eq!(ident, ":sym/edge");
                assert!(
                    reason.contains(expected_field),
                    "Expected conflict reason '{reason}' to mention '{expected_field}'"
                );
            }
            other => panic!("Expected MesoError::SchemaConflict, got {other:?}"),
        }
        assert_eq!(schema.len(), 1);
        assert_eq!(schema.next_attribute_id(), 101);
        assert!(Arc::ptr_eq(
            &base,
            &schema.get_by_ident(":sym/edge").unwrap()
        ));
        assert_schema_bijection(&schema);
    }
}

#[test]
#[should_panic(expected = "Schema conflict for attribute ':user/email'")]
fn test_schema_map_add_attribute_full_panics_on_conflicting_redefinition() {
    let mut schema = SchemaMap::new();
    schema.add_attribute_full(
        ":user/email",
        ValueType::String,
        UniqueMode::Identity,
        Cardinality::One,
        false,
        false,
    );
    schema.add_attribute_full(
        ":user/email",
        ValueType::Int64,
        UniqueMode::Identity,
        Cardinality::One,
        false,
        false,
    );
}

#[test]
fn test_legacy_is_unique_flag_normalization_and_duplicate_ingest_healing() {
    let mut schema = SchemaMap::new();

    // Legacy 0.3.x struct literal where `is_unique: true` was set with `unique: UniqueMode::None`
    schema.ingest_attribute(Attribute {
        id: 100,
        ident: ":legacy/email".into(),
        value_type: ValueType::String,
        is_unique: true,
        unique: UniqueMode::None,
        cardinality: Cardinality::One,
        is_component: false,
        no_history: false,
    });
    assert_eq!(schema.len(), 1);
    assert_eq!(schema.next_attribute_id(), 101);
    assert_schema_bijection(&schema);

    let matched = schema
        .validate_attribute_full(
            ":legacy/email",
            &ValueType::String,
            UniqueMode::Value,
            Cardinality::One,
            false,
            false,
        )
        .unwrap();
    assert!(matched.is_some());

    // Simulate replaying a legacy 0.3.3 WAL containing a duplicate AddAttribute at a higher ID
    schema.ingest_attribute(Attribute {
        id: 123,
        ident: ":legacy/email".into(),
        value_type: ValueType::String,
        is_unique: true,
        unique: UniqueMode::Value,
        cardinality: Cardinality::One,
        is_component: false,
        no_history: false,
    });
    assert_eq!(schema.len(), 1);
    assert_eq!(schema.get_id(":legacy/email"), Some(123));
    assert!(schema.get_by_id(100).is_none());
    assert_eq!(schema.next_attribute_id(), 124);
    assert_schema_bijection(&schema);
}

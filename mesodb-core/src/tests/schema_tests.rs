// mesodb-core/src/schema_tests.rs

use super::*;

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

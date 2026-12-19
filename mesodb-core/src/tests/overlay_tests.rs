// mesodb-core/src/overlay_tests.rs

use super::*;
use crate::{datom::Datom, memtable::MemTable, schema::ValueType};

#[test]
fn test_overlay_cardinality_one_overwrite_tombstones_and_retract() {
    let mut schema = SchemaMap::new();
    let a_name = schema
        .add_attribute(":user/name", ValueType::String, false)
        .id;
    let a_org = schema.add_attribute(":user/org", ValueType::Ref, false).id;

    let mut mt = MemTable::new(4);
    mt.append(Datom::assert(
        1,
        a_name,
        Value::String("Alice".into()),
        1,
        100,
        100,
    ));
    mt.append(Datom::assert(1, a_org, Value::Ref(10), 1, 100, 100));
    // Overwrite without explicit retraction datom to verify RAM overwrite tombstoning
    mt.append(Datom::assert(
        1,
        a_name,
        Value::String("Alicia".into()),
        2,
        200,
        200,
    ));
    mt.append(Datom::assert(1, a_org, Value::Ref(20), 2, 200, 200));
    let batch = mt.finish().unwrap();

    let mut overlay = RamOverlay::new();
    overlay.apply_batch(&batch, &schema, 200).unwrap();

    assert_eq!(
        overlay.eavt.get(&(1, a_name, 0)),
        Some(&Some(Value::String("Alicia".into())))
    );
    let old_name = Value::String("Alice".into());
    #[allow(
        clippy::cast_possible_truncation,
        reason = "intentional low 64-bit tie-breaker from 128-bit value hash"
    )]
    let old_tie = hash_value(&old_name) as u64;
    assert_eq!(
        overlay
            .avet
            .get(&(a_name, encode_value_sort_key(&old_name), old_tie, 1)),
        Some(&None)
    );
    assert_eq!(overlay.vaet.get(&(10, a_org, 1)), Some(&false));
    assert_eq!(overlay.vaet.get(&(20, a_org, 1)), Some(&true));

    // Now retract :user/name
    let mut mt2 = MemTable::new(1);
    mt2.append(Datom::retract(
        1,
        a_name,
        Value::String("Alicia".into()),
        3,
        300,
        300,
    ));
    overlay
        .apply_batch(&mt2.finish().unwrap(), &schema, 300)
        .unwrap();
    assert_eq!(overlay.eavt.get(&(1, a_name, 0)), Some(&None));
}

#[test]
fn test_overlay_valid_time_gating_ignores_future_facts() {
    let mut schema = SchemaMap::new();
    let a_name = schema
        .add_attribute(":user/name", ValueType::String, false)
        .id;

    let mut mt = MemTable::new(2);
    mt.append(Datom::assert(
        1,
        a_name,
        Value::String("Now".into()),
        1,
        1_000,
        1_000,
    ));
    mt.append(Datom::assert(
        2,
        a_name,
        Value::String("Future".into()),
        1,
        1_000,
        10_000_000_000,
    ));
    let batch = mt.finish().unwrap();

    let mut overlay = RamOverlay::new();
    overlay.apply_batch(&batch, &schema, 1_000).unwrap();

    assert_eq!(
        overlay.eavt.get(&(1, a_name, 0)),
        Some(&Some(Value::String("Now".into())))
    );
    assert_eq!(overlay.eavt.get(&(2, a_name, 0)), None);
}

#[test]
fn test_overlay_cardinality_many_assert_and_retract() {
    let mut schema = SchemaMap::new();
    let a_tag = schema
        .add_attribute_with_cardinality(":post/tag", ValueType::String, false, Cardinality::Many)
        .id;

    let v1 = Value::String("rust".into());
    let v2 = Value::String("db".into());

    let mut mt = MemTable::new(3);
    mt.append(Datom::assert(5, a_tag, v1.clone(), 1, 100, 100));
    mt.append(Datom::assert(5, a_tag, v2.clone(), 1, 100, 100));
    mt.append(Datom::retract(5, a_tag, v1.clone(), 2, 200, 200));

    let mut overlay = RamOverlay::new();
    overlay
        .apply_batch(&mt.finish().unwrap(), &schema, 200)
        .unwrap();

    assert_eq!(overlay.eavt.get(&(5, a_tag, hash_value(&v1))), Some(&None));
    assert_eq!(
        overlay.eavt.get(&(5, a_tag, hash_value(&v2))),
        Some(&Some(v2))
    );
}

// mesodb-core/src/index_tests.rs

use super::*;

#[test]
fn test_index_insert_and_get_current() {
    let mut idx = IndexManager::new();
    idx.insert(1, 10, Value::String("Alice".into()), false, 100);
    idx.insert(1, 11, Value::Int64(30), false, 100);

    assert_eq!(
        idx.get_current_value(1, 10),
        Some(&Value::String("Alice".into()))
    );
    assert_eq!(idx.get_current_value(1, 11), Some(&Value::Int64(30)));
    assert_eq!(idx.get_current_value(1, 99), None); // Non-existent attribute
}

#[test]
fn test_index_uniqueness_tracking() {
    let mut idx = IndexManager::new();
    let email_attr = 50;
    let email_val = Value::String("alice@example.com".into());

    // Insert unique value
    idx.insert(1, email_attr, email_val.clone(), true, 100);

    // Check owner
    assert_eq!(idx.get_owner_of_unique(email_attr, &email_val), Some(1));

    // Check a non-existent unique value
    assert_eq!(
        idx.get_owner_of_unique(email_attr, &Value::String("bob@example.com".into())),
        None
    );
}

#[test]
fn test_index_removal_and_bitemporal_tombstones() {
    let mut idx = IndexManager::new();
    // Insert at T=100
    idx.insert(2, 20, Value::Int64(100), true, 100);

    // Ensure it's there presently
    assert_eq!(idx.get_current_value(2, 20), Some(&Value::Int64(100)));
    assert_eq!(idx.get_owner_of_unique(20, &Value::Int64(100)), Some(2));

    // Retract at T=200
    idx.remove(2, 20, &Value::Int64(100), true, 200);

    // Ensure it's gone from the PRESENT
    assert_eq!(idx.get_current_value(2, 20), None);
    assert_eq!(idx.get_owner_of_unique(20, &Value::Int64(100)), None);

    // Prove bitemporality: The entity map MUST still exist to preserve history
    assert!(
        idx.eavt.contains_key(&(2, 20)),
        "Timeline map must survive to preserve history"
    );

    // Prove time travel: The value was still active at T=150!
    assert_eq!(idx.get_value_at(2, 20, 150), Some(&Value::Int64(100)));
}

#[test]
fn test_many_unique_ownership_and_retraction_timeline() {
    let mut idx = IndexManager::new();
    let a = 10;
    let tag = Value::String("sku-1".into());

    idx.insert_many_with_unique(1, a, tag.clone(), true, 100);
    assert_eq!(idx.get_owner_of_unique_at(a, &tag, 99), None);
    assert_eq!(idx.get_owner_of_unique_at(a, &tag, 100), Some(1));

    idx.remove_many_with_unique(1, a, tag.clone(), true, 200);
    assert_eq!(idx.get_owner_of_unique_at(a, &tag, 150), Some(1));
    assert_eq!(idx.get_owner_of_unique_at(a, &tag, 200), None);

    // Entity 2 claims the unique tag after entity 1 retracted it
    idx.insert_many_with_unique(2, a, tag.clone(), true, 300);
    assert_eq!(idx.get_owner_of_unique_at(a, &tag, 250), None);
    assert_eq!(idx.get_owner_of_unique_at(a, &tag, 300), Some(2));
}

#[test]
fn test_many_unique_false_skips_unique_index() {
    let mut idx = IndexManager::new();
    let a = 11;
    let tag = Value::String("common".into());

    idx.insert_many_with_unique(1, a, tag.clone(), false, 100);
    assert!(idx.has_many_value_at(1, a, &tag, 100));
    assert_eq!(idx.get_owner_of_unique_at(a, &tag, 100), None);
    assert!(!idx.unique_index.contains_key(&a));

    idx.remove_many_with_unique(1, a, tag.clone(), false, 200);
    assert!(!idx.has_many_value_at(1, a, &tag, 200));
    assert!(idx.has_many_value_at(1, a, &tag, 150));
}

#[test]
fn test_future_unique_conflict_cardinality_many_bounded_by_end_vt() {
    let mut idx = IndexManager::new();
    let a = 12;
    let val = Value::String("badge-7".into());

    // Requester (entity 1) retracts at t=200 (so its window starting at t=100 ends at 200)
    idx.remove_many_with_unique(1, a, val.clone(), true, 200);

    // Entity 2 claims at t=250 (strictly after requester's end_vt = 200 -> NO conflict)
    idx.insert_many_with_unique(2, a, val.clone(), true, 250);
    assert_eq!(idx.get_future_unique_conflict(a, &val, 1, 100), None);

    // Entity 3 claims at t=150 (inside [100, 200) -> MUST conflict)
    idx.insert_many_with_unique(3, a, val.clone(), true, 150);
    assert_eq!(idx.get_future_unique_conflict(a, &val, 1, 100), Some(3));
}

#[test]
fn test_future_unique_conflict_ignores_self_and_cancelled_claim() {
    let mut idx = IndexManager::new();
    let a = 13;
    let val = Value::String("key-x".into());

    // Self future claim must never report conflict against requester itself
    idx.insert(1, a, val.clone(), true, 300);
    assert_eq!(idx.get_future_unique_conflict(a, &val, 1, 100), None);

    // Entity 2 asserts and immediately retracts at the exact same timestamp t=200
    idx.insert(2, a, val.clone(), true, 200);
    idx.remove(2, a, &val, true, 200);
    assert_eq!(idx.get_future_unique_conflict(a, &val, 1, 100), None);
}

#[test]
fn test_entity_attr_candidates_mixed_one_and_many_isolated() {
    let mut idx = IndexManager::new();
    idx.insert(1, 10, Value::String("Alice".into()), false, 100);
    idx.insert_many(1, 20, Value::String("rust".into()), 100);
    idx.insert_many(1, 20, Value::String("db".into()), 100);
    idx.insert(2, 10, Value::String("Bob".into()), false, 100);

    let mut got = idx.entity_attr_candidates(1);
    got.sort_by(|l, r| (l.0, &l.1).cmp(&(r.0, &r.1)));

    assert_eq!(
        got,
        vec![
            (10, None),
            (20, Some(Value::String("db".into()))),
            (20, Some(Value::String("rust".into()))),
        ]
    );
}

#[test]
fn test_entity_attr_candidates_empty_for_unknown_entity() {
    let mut idx = IndexManager::new();
    idx.insert(1, 10, Value::Int64(1), false, 100);
    assert!(idx.entity_attr_candidates(999).is_empty());
}

#[test]
fn test_incoming_ref_candidates_across_one_and_many_ignoring_ints() {
    let mut idx = IndexManager::new();
    idx.insert(10, 1, Value::Ref(50), false, 100);
    idx.insert_many(20, 2, Value::Ref(50), 100);
    // Int64(50) is NOT a Ref(50) and must not be returned
    idx.insert(30, 3, Value::Int64(50), false, 100);
    idx.insert_many(40, 4, Value::Int64(50), 100);

    let mut got = idx.incoming_ref_candidates(50);
    got.sort_unstable();
    assert_eq!(got, vec![(10, 1), (20, 2)]);
}

#[test]
fn test_incoming_ref_candidates_self_ref_and_unreferenced_target() {
    let mut idx = IndexManager::new();
    idx.insert(77, 5, Value::Ref(77), false, 100);

    assert_eq!(idx.incoming_ref_candidates(77), vec![(77, 5)]);
    assert!(idx.incoming_ref_candidates(88).is_empty());
}

#[test]
fn test_assertions_in_open_range_strict_bounds_and_skips_retractions() {
    let mut idx = IndexManager::new();
    idx.insert(1, 10, Value::String("at_start".into()), false, 100);
    idx.insert(1, 10, Value::String("mid_1".into()), false, 150);
    idx.remove(1, 10, &Value::String("mid_1".into()), false, 200);
    idx.insert(1, 10, Value::String("mid_2".into()), false, 250);
    idx.insert(1, 10, Value::String("at_end".into()), false, 300);

    let events = idx.assertions_in_open_range(1, 10, 100, 300);
    assert_eq!(
        events,
        vec![
            (150, Value::String("mid_1".into())),
            (250, Value::String("mid_2".into())),
        ]
    );
}

#[test]
fn test_assertions_in_open_range_many_and_inverted_bounds() {
    let mut idx = IndexManager::new();
    idx.insert_many(1, 20, Value::String("b".into()), 220);
    idx.insert_many(1, 20, Value::String("a".into()), 180);
    idx.remove_many(1, 20, Value::String("a".into()), 210);
    idx.insert_many(1, 20, Value::String("boundary".into()), 300);

    assert_eq!(
        idx.assertions_in_open_range(1, 20, 100, 300),
        vec![
            (180, Value::String("a".into())),
            (220, Value::String("b".into())),
        ]
    );
    assert!(idx.assertions_in_open_range(1, 20, 300, 100).is_empty());
    assert!(idx.assertions_in_open_range(1, 20, 200, 200).is_empty());
}

#[test]
fn test_index_evict_entity_scrubs_subject_many_refs_and_uniques() {
    let mut idx = IndexManager::new();
    let email = Value::String("evict@x.com".into());

    idx.insert(99, 1, email.clone(), true, 100);
    idx.insert_many_with_unique(99, 2, Value::String("tag99".into()), true, 100);
    idx.insert(10, 3, Value::Ref(99), true, 100);
    idx.insert_many(10, 4, Value::Ref(99), 100);
    idx.insert(10, 5, Value::String("survivor".into()), false, 100);

    idx.evict_entity(99);

    assert!(!idx.eavt.contains_key(&(99, 1)));
    assert!(
        !idx.eavt_many
            .contains_key(&(99, 2, Value::String("tag99".into())))
    );
    assert!(!idx.eavt.contains_key(&(10, 3)));
    assert!(!idx.eavt_many.contains_key(&(10, 4, Value::Ref(99))));
    assert_eq!(idx.get_owner_of_unique(1, &email), None);
    assert_eq!(idx.get_owner_of_unique(3, &Value::Ref(99)), None);
    assert_eq!(
        idx.get_current_value(10, 5),
        Some(&Value::String("survivor".into()))
    );
}

#[test]
fn test_index_evict_entity_preserves_other_events_on_referencing_entity() {
    let mut idx = IndexManager::new();
    // Entity 10 pointed to 99 at t=100, then switched to 50 at t=200
    idx.insert(10, 3, Value::Ref(99), false, 100);
    idx.insert(10, 3, Value::Ref(50), false, 200);

    idx.evict_entity(99);

    assert_eq!(idx.get_value_at(10, 3, 150), None);
    assert_eq!(idx.get_value_at(10, 3, 200), Some(&Value::Ref(50)));
}

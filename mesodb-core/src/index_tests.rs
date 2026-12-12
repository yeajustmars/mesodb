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

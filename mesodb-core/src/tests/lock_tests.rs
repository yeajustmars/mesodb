// mesodb-core/src/lock_tests.rs

use super::*;
use tempfile::TempDir;

#[test]
fn test_dir_lock_exclusive_and_release_on_drop() {
    let dir = TempDir::new().unwrap();

    let lock1 = DirLock::acquire(dir.path()).expect("First lock acquisition must succeed");

    let lock2 = DirLock::acquire(dir.path());
    assert!(
        matches!(lock2, Err(MesoError::DatabaseLocked(_))),
        "Second lock acquisition on same directory must fail with DatabaseLocked"
    );

    drop(lock1);

    let lock3 = DirLock::acquire(dir.path());
    assert!(
        lock3.is_ok(),
        "Lock acquisition must succeed after previous DirLock is dropped"
    );
}

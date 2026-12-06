// mesodb-core/src/lock.rs

use fs2::FileExt;
use std::{
    fs::{File, OpenOptions},
    io::ErrorKind,
    path::Path,
};

use crate::{error::MesoError, types::Result};

pub const LOCK_FILE_NAME: &str = ".mesodb.lock";

pub struct DirLock {
    _file: File,
}

impl DirLock {
    pub fn acquire(data_dir: &Path) -> Result<Self> {
        std::fs::create_dir_all(data_dir)?;
        let lock_path = data_dir.join(LOCK_FILE_NAME);
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&lock_path)?;

        match file.try_lock_exclusive() {
            Ok(()) => Ok(Self { _file: file }),
            Err(e)
                if e.kind() == ErrorKind::WouldBlock
                    || e.raw_os_error() == fs2::lock_contended_error().raw_os_error() =>
            {
                Err(MesoError::DatabaseLocked(lock_path.display().to_string()))
            }
            Err(e) => Err(MesoError::Io(e)),
        }
    }
}

#[cfg(test)]
mod tests {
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
}

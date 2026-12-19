// mesodb-core/src/lock.rs

use std::{
    fs::{File, OpenOptions},
    io::ErrorKind,
    path::Path,
};

use fs2::FileExt;

use crate::{error::MesoError, types::Result};

#[cfg(test)]
#[path = "tests/lock_tests.rs"]
mod tests;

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

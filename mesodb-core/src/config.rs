// mesodb-core/src/config.rs

//! Configuration presets and TOML loaders for `MesoDB` storage and background compaction.

use std::{fs, path::Path};

use serde::{Deserialize, Serialize};

use crate::error::MesoError;

#[cfg(test)]
#[path = "tests/config_tests.rs"]
mod tests;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
/// Operational resource profile selecting default memory, WAL sync, and compaction limits.
pub enum Profile {
    /// Strict low-memory profile (under 50 MB heap target) for embedded, `IoT`, or resource-constrained sidecars.
    Embedded,
    /// Balanced default profile suitable for standard cloud services (64 MB `MemTable` buffer).
    #[default]
    Balanced,
    /// High-throughput profile for dedicated database servers with abundant RAM (512 MB `MemTable`, multi-threaded workers).
    Server,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
/// Top-level database configuration combining storage and background compaction settings.
///
/// # Examples
///
/// ```
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// use mesodb_core::Config;
///
/// let cfg = Config::from_toml(r#"
/// [storage]
/// memtable_max_rows = 25000
/// wal_sync_mode = "background"
///
/// [compactor]
/// worker_threads = 4
/// "#)?;
/// assert_eq!(cfg.storage.memtable_max_rows, 25_000);
/// assert_eq!(cfg.compactor.worker_threads, 4);
/// # Ok(())
/// # }
/// ```
pub struct Config {
    /// Storage, `MemTable` sealing, WAL durability, and JIT schema settings.
    pub storage: StorageConfig,
    /// Background Parquet compaction and write backpressure settings.
    pub compactor: CompactorConfig,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
/// Write-ahead log durability mode controlling when writes are synced to physical disk.
pub enum WalSyncMode {
    /// Forces an OS-level `fsync` after every single transaction.
    ///
    /// Maximizes ACID durability (zero data loss on power failure) at the cost of lower write throughput.
    #[default]
    Strict,
    /// Appends to the WAL and lets the OS flush dirty pages asynchronously.
    ///
    /// Substantially increases write throughput while risking loss of recent milliseconds of writes on a hard kernel panic.
    Background,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
/// Storage engine parameters governing `MemTable` flush thresholds, WAL sync, and JIT schema.
pub struct StorageConfig {
    /// Maximum number of datoms held in pending RAM batches before sealing and flushing to disk.
    pub memtable_max_rows: usize,

    /// Maximum size in bytes of pending RAM batches before sealing and flushing to disk.
    ///
    /// Prevents out-of-memory conditions on wide schemas or large string/binary payloads.
    pub memtable_max_bytes: usize,

    /// Durability mode controlling how aggressively the Write-Ahead Log syncs to disk.
    pub wal_sync_mode: WalSyncMode,

    /// Enables automatic just-in-time (JIT) attribute creation when a transaction references an undefined attribute.
    pub allow_jit_schema: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
/// Background Parquet compactor concurrency and backpressure configuration.
pub struct CompactorConfig {
    /// Number of background worker threads dedicated to Parquet merging and interval closing.
    pub worker_threads: usize,

    /// Maximum number of uncompacted volatile files or queued flush batches before applying write backpressure.
    pub backpressure_threshold: usize,
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self::for_profile(Profile::Balanced)
    }
}

impl Default for CompactorConfig {
    fn default() -> Self {
        Self::for_profile(Profile::Balanced)
    }
}

impl StorageConfig {
    /// Builds a [`StorageConfig`] preset tailored to `profile`.
    pub fn for_profile(profile: Profile) -> Self {
        match profile {
            Profile::Embedded => Self {
                memtable_max_rows: 10_000,
                memtable_max_bytes: 16 * 1024 * 1024, // 16 MB (Leaves ample margin for <50MB total heap budget)
                wal_sync_mode: WalSyncMode::Strict,
                allow_jit_schema: true,
            },
            Profile::Balanced => Self {
                memtable_max_rows: 50_000,
                memtable_max_bytes: 64 * 1024 * 1024, // 64 MB
                wal_sync_mode: WalSyncMode::Strict,
                allow_jit_schema: true,
            },
            Profile::Server => Self {
                memtable_max_rows: 500_000,
                memtable_max_bytes: 512 * 1024 * 1024, // 512 MB
                wal_sync_mode: WalSyncMode::Background,
                allow_jit_schema: true,
            },
        }
    }
}

impl CompactorConfig {
    /// Builds a [`CompactorConfig`] preset tailored to `profile`.
    pub fn for_profile(profile: Profile) -> Self {
        match profile {
            Profile::Embedded => Self {
                worker_threads: 1,
                backpressure_threshold: 2, // Low tolerance for un-compacted tables in RAM
            },
            Profile::Balanced => Self {
                worker_threads: 2,
                backpressure_threshold: 10,
            },
            Profile::Server => Self {
                worker_threads: 8,
                backpressure_threshold: 32, // Can buffer bursty writes in RAM during peak traffic
            },
        }
    }
}

impl Config {
    /// Generates a [`Config`] preset for the given operational [`Profile`].
    pub fn for_profile(profile: Profile) -> Self {
        Self {
            storage: StorageConfig::for_profile(profile),
            compactor: CompactorConfig::for_profile(profile),
        }
    }

    /// Returns the low-memory [`Profile::Embedded`] preset (under 50 MB heap target).
    pub fn embedded() -> Self {
        Self::for_profile(Profile::Embedded)
    }

    /// Returns the default [`Profile::Balanced`] preset for general-purpose cloud workloads.
    pub fn balanced() -> Self {
        Self::for_profile(Profile::Balanced)
    }

    /// Returns the high-throughput [`Profile::Server`] preset for dedicated database hosts.
    pub fn server() -> Self {
        Self::for_profile(Profile::Server)
    }

    /// Loads a [`Config`] from a TOML file at `path`, falling back to [`Config::default`] if the file does not exist.
    ///
    /// # Errors
    ///
    /// Returns [`MesoError::Io`] if the file exists but cannot be read, or [`MesoError::Serialization`]
    /// if its contents are not valid TOML.
    pub fn load_or_default<P: AsRef<Path>>(path: P) -> Result<Self, MesoError> {
        let p = path.as_ref();
        if !p.exists() {
            return Ok(Self::default());
        }

        let contents = fs::read_to_string(p).map_err(MesoError::Io)?;
        Self::from_toml(&contents)
    }

    /// Parses a [`Config`] directly from a TOML string.
    ///
    /// # Errors
    ///
    /// Returns [`MesoError::Serialization`] if `s` cannot be deserialized into a [`Config`].
    pub fn from_toml(s: &str) -> Result<Self, MesoError> {
        toml::from_str(s).map_err(|e| MesoError::Serialization(format!("TOML Parse Error: {e}")))
    }
}

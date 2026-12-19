// mesodb-core/src/lib.rs

//! Core storage, transaction, and bitemporal Datalog query engine for `MesoDB`.
//!
//! `mesodb-core` implements an embedded, lock-free MVCC bitemporal database backed by
//! a write-ahead log (`Wal`), an in-memory Arrow `MemTable` / `RamOverlay`, Tier-1
//! covering quartet `B+Tree` indexes (`EAVT`, `AEVT`, `AVET`, `VAET`), compressed
//! `RoaringTreemap` bitmaps, and bitemporal Apache Parquet persistence.
//!
//! # Examples
//!
//! ```
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! # let rt = tokio::runtime::Runtime::new()?;
//! # rt.block_on(async {
//! use mesodb_core::{Config, MesoDb, SchemaMap};
//!
//! let dir = tempfile::tempdir()?;
//! let db = MesoDb::open(dir.path().join("demo.db"), SchemaMap::new(), Config::embedded())?;
//! db.transact_edn(r#"[[:db/add 1 :user/name "Alice"]]"#).await?;
//!
//! let edn = db.query_edn("[:find ?n :where [1 :user/name ?n]]").await?;
//! assert!(edn.contains("Alice"));
//! db.shutdown().await?;
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! # })
//! # }
//! ```

/// Datalog query abstract syntax tree types.
pub mod ast;
/// Persistent `RoaringTreemap` bitmap index for fast equality filtering.
pub mod bitmap;
/// Tier-1 covering quartet `B+Tree` indexes (`EAVT`, `AEVT`, `AVET`, `VAET`).
pub mod btree;
/// Operational profiles, storage tuning, and compactor configuration.
pub mod config;
/// Core bitemporal datom representation.
pub mod datom;
/// Primary [`MesoDb`] handle, lock-free [`WorldView`] snapshots, and [`SpeculativeDb`] forks.
pub mod db;
/// EDN transaction lexer and parser.
pub mod edn;
/// Unified [`MesoError`] error hierarchy.
pub mod error;
/// Vectorized query execution operators.
pub mod executor;
/// Zero-copy Arrow `RecordBatch` formatters for JSON, EDN, and native Rust values.
pub mod formatter;
/// In-memory transaction validation indexes.
pub mod index;
/// Advisory directory lock preventing concurrent multi-process writes.
pub mod lock;
/// Columnar Arrow `MemTable` accumulator for uncommitted datoms.
pub mod memtable;
/// In-memory bitemporal overlay and valid-time watermark trackers.
pub mod overlay;
/// Fixed-size 4 KB page encoding and value sort-key serialization.
pub mod page;
/// Page-aligned disk I/O manager for `B+Tree` and bitmap storage.
pub mod pager;
/// Datalog query and ruleset parser.
pub mod parser;
/// Logical and physical Datalog query planner.
pub mod planner;
/// Datomic-style Pull API executor.
pub mod pull;
/// Schema attribute definitions, [`SchemaMap`] registry, and versioned [`schema::SchemaTimeline`].
pub mod schema;
/// Background Parquet flushing, bitemporal compaction, and entity eviction.
pub mod storage;
/// Temporal Parquet scanning and metadata caching.
pub mod temporal;
/// Single-writer [`transactor::Transactor`], transaction operation types, and atomic two-pass transaction planner.
pub mod transactor;
/// Primitive IDs, [`Value`] variants, and decimal/float canonicalization helpers.
pub mod types;
/// Write-ahead log persistence, recovery, checkpointing, and entity scrubbing.
pub mod wal;
/// Worst-case optimal join (WCOJ) and compressed sparse row (CSR) graph cache.
pub mod wcoj;
/// Columnar Arrow IPC wire format for encoding and decoding [`Fact`] batches.
pub mod wire;

pub use crate::{
    config::{Config, WalSyncMode},
    db::{
        AttributeDefinition, AttributeSpec, MesoDb, OutputFormat, QueryInput, QueryOptions,
        SpeculativeDb, WorldView,
    },
    edn::{parse_transaction, parse_transaction_ops},
    error::MesoError,
    schema::{Attribute, Cardinality, SchemaMap, UniqueMode, ValueType},
    transactor::{EntityRef, Fact, TxOp, TxReport, TxValue},
    types::{AttributeId, EntityId, Result, TimestampMicros, TxId, Value},
};

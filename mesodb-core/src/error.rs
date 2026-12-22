// mesodb-core/src/error.rs

//! Error types returned by `mesodb-core` storage, transaction, and query operations.

use std::io;

use thiserror::Error;

use crate::{schema::ValueType, types::Value};

/// Unified error enum for all `mesodb-core` operations.
#[derive(Error, Debug)]
pub enum MesoError {
    /// Underlying Apache Arrow computation or schema error.
    #[error("Arrow Error: {0}")]
    Arrow(#[from] arrow::error::ArrowError),

    /// On-disk or binary data failed integrity or format validation.
    #[error("Corrupted data: {0}")]
    CorruptedData(String),

    /// Exclusive advisory lock on the database directory is already held by another process.
    #[error("Database is already locked by another process: {0}")]
    DatabaseLocked(String),

    /// Underlying filesystem or operating system I/O failure.
    #[error("I/O Error: {0}")]
    Io(#[from] io::Error),

    /// Semantic error in a Datalog query, lookup ref, or temporal range specification.
    #[error("Invalid Query: {0}")]
    InvalidQuery(String),

    /// Inbound Arrow IPC wire batch did not conform to the expected 24-column wire schema.
    #[error("Invalid wire payload: {0}")]
    InvalidWirePayload(String),

    /// Syntax error encountered while parsing a Datalog query or ruleset.
    #[error("Parse Error: {0}")]
    ParseError(String),

    /// Underlying Apache Parquet read or write error.
    #[error("Parquet Error: {0}")]
    Parquet(#[from] parquet::errors::ParquetError),

    /// Logical or physical query planning failure.
    #[error("Query Planning Error: {0}")]
    PlanError(String),

    /// Schema registration attempted to redefine an attribute with incompatible properties.
    #[error("Schema conflict for attribute '{ident}': {reason}")]
    SchemaConflict {
        /// Keyword identifier of the conflicting attribute.
        ident: String,
        /// Detailed description of the conflicting schema properties.
        reason: String,
    },

    /// Serialization, deserialization, TOML/EDN parsing, CAS conflict, or internal channel error.
    #[error("Serialization error: {0}")]
    Serialization(String),

    /// Transaction value type did not match the attribute's declared [`ValueType`].
    #[error("Schema mismatch: Expected {expected:?}, got {found:?}")]
    TypeMismatch {
        /// The [`ValueType`] declared in the schema.
        expected: ValueType,
        /// The incompatible [`Value`] supplied by the caller.
        found: Value,
    },

    /// Operation referenced an attribute identifier that does not exist in the schema.
    #[error("Schema validation failed: Attribute '{0}' is undefined.")]
    UndefinedAttribute(String),

    /// Transaction attempted to assert a unique attribute value already owned by another entity.
    #[error(
        "Unique constraint violation: Value '{value}' for attribute '{attr}' is already held by Entity {owner}"
    )]
    UniqueConstraintViolation {
        /// Keyword identifier of the unique attribute.
        attr: String,
        /// Stringified conflicting value.
        value: String,
        /// Entity ID currently owning the unique value.
        owner: u64,
    },
}

impl MesoError {
    /// Returns the underlying [`std::io::ErrorKind`] if this error is [`MesoError::Io`], or `None` otherwise.
    pub fn io_kind(&self) -> Option<std::io::ErrorKind> {
        match self {
            MesoError::Io(e) => Some(e.kind()),
            _ => None,
        }
    }
}

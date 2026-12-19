// mesodb-server/src/lib.rs

//! HTTP and Apache Arrow Flight gRPC server for `MesoDB`.
//!
//! `mesodb-server` exposes [`mesodb_core::MesoDb`] over two transports backed by a shared
//! [`state::AppState`]:
//! - An Axum HTTP API ([`routes::build_router`]) with EDN-first content negotiation,
//!   Bearer authentication, bitemporal queries, speculative `with` forks, and maintenance endpoints.
//! - A Tonic Apache Arrow Flight service ([`flight::MesoFlightServer`]) for high-throughput
//!   columnar ingestion (`do_put`), backpressured result streaming (`do_get`), and administrative
//!   actions (`do_action`).
//!
//! # Examples
//!
//! ```
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! # let rt = tokio::runtime::Runtime::new()?;
//! # rt.block_on(async {
//! use std::sync::Arc;
//! use mesodb_core::{Config, MesoDb, SchemaMap};
//! use mesodb_server::{
//!     config::ServerConfig,
//!     flight::MesoFlightServer,
//!     routes::build_router,
//!     state::AppState,
//! };
//!
//! let dir = tempfile::tempdir()?;
//! let db = Arc::new(MesoDb::open(
//!     dir.path().join("server.db"),
//!     SchemaMap::new(),
//!     Config::embedded(),
//! )?);
//! let state = AppState::new(Arc::clone(&db), ServerConfig::default());
//! let _router = build_router(Arc::clone(&state));
//! let _flight = MesoFlightServer::from_state(state);
//! db.shutdown().await?;
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! # })
//! # }
//! ```

/// Constant-time Bearer token verification and Axum/Tonic authentication guards.
pub mod auth;
/// Layered CLI, environment variable, and TOML server configuration.
pub mod config;
/// JSON and EDN request/response DTOs and value parsers for all 10 `ValueType`s.
pub mod dto;
/// Unified [`error::ApiError`] classification mapped to HTTP responses and Tonic gRPC statuses.
pub mod error;
/// Apache Arrow Flight gRPC server implementation ([`flight::MesoFlightServer`]).
pub mod flight;
/// Axum HTTP route handlers for probes, transactions, queries, and administrative operations.
pub mod handlers;
/// EDN-first HTTP content negotiation, body sniffing, and string escaping helpers.
pub mod negotiate;
/// Axum HTTP router assembly ([`routes::build_router`]).
pub mod routes;
/// Shared, Raft-ready [`state::AppState`] and write-proposal coordinator.
pub mod state;

// mesodb-server/src/state.rs

//! Shared application state and Raft-ready write proposal coordinator for HTTP and Arrow Flight.

use std::sync::Arc;

use mesodb_core::{
    db::{AttributeDefinition, AttributeSpec, MesoDb},
    schema::Attribute,
    transactor::{Fact, TxOp, TxReport},
    types::EntityId,
};

use crate::{config::ServerConfig, error::ApiError};

#[cfg(test)]
#[path = "tests/state_tests.rs"]
mod tests;

/// Cluster consensus role of this server node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum NodeRole {
    /// Single-node deployment accepting both reads and writes locally.
    #[default]
    Standalone,
    /// Active cluster leader accepting writes and serving reads.
    Leader,
    /// Read-only cluster follower rejecting write proposals with [`ApiError::NotLeader`].
    Follower,
}

/// Shared, Raft-ready application state for HTTP and Arrow Flight handlers.
///
/// # Examples
///
/// ```
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// # let rt = tokio::runtime::Runtime::new()?;
/// # rt.block_on(async {
/// use std::sync::Arc;
/// use mesodb_core::{Config, MesoDb, SchemaMap};
/// use mesodb_server::state::AppState;
///
/// let dir = tempfile::tempdir()?;
/// let db = Arc::new(MesoDb::open(
///     dir.path().join("state.db"),
///     SchemaMap::new(),
///     Config::embedded(),
/// )?);
/// let state = AppState::with_default_config(Arc::clone(&db));
/// state
///     .propose_edn(r#"[[:db/add 1 :user/name "Alice"]]"#, None)
///     .await
///     .map_err(|e| e.message().to_string())?;
/// assert!(state.health_snapshot().0 >= 1);
/// db.shutdown().await?;
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// # })
/// # }
/// ```
pub struct AppState {
    /// Underlying embedded [`MesoDb`] engine handle.
    pub db: Arc<MesoDb>,
    /// Resolved [`ServerConfig`] governing timeouts, body limits, and authentication.
    pub config: ServerConfig,
    /// Current consensus [`NodeRole`] controlling write admission.
    pub role: NodeRole,
}

impl AppState {
    /// Creates a standalone [`AppState`] wrapped in an [`Arc`].
    pub fn new(db: Arc<MesoDb>, config: ServerConfig) -> Arc<Self> {
        Arc::new(Self {
            db,
            config,
            role: NodeRole::Standalone,
        })
    }

    /// Creates a standalone [`AppState`] using [`ServerConfig::default`].
    pub fn with_default_config(db: Arc<MesoDb>) -> Arc<Self> {
        Self::new(db, ServerConfig::default())
    }

    #[inline]
    fn ensure_writable(&self) -> Result<(), ApiError> {
        match self.role {
            NodeRole::Standalone | NodeRole::Leader => Ok(()),
            NodeRole::Follower => Err(ApiError::NotLeader { leader_hint: None }),
        }
    }

    /// Proposes a batch of concrete [`Fact`]s for atomic execution at an optional `tx_time`.
    ///
    /// # Errors
    ///
    /// Returns [`ApiError::NotLeader`] if this node is a [`NodeRole::Follower`], or maps any
    /// [`mesodb_core::MesoError`] from [`MesoDb::transact`] / [`MesoDb::transact_at`] into [`ApiError`].
    #[inline]
    pub async fn propose_facts(
        &self,
        facts: Vec<Fact>,
        tx_time: Option<i64>,
    ) -> Result<TxReport, ApiError> {
        self.ensure_writable()?;
        let res = match tx_time {
            Some(ts) => self.db.transact_at(facts, ts).await,
            None => self.db.transact(facts).await,
        };
        res.map_err(ApiError::from)
    }

    /// Proposes a batch of expressive [`TxOp`]s for atomic execution at an optional `tx_time`.
    ///
    /// # Errors
    ///
    /// Returns [`ApiError::NotLeader`] if this node is a [`NodeRole::Follower`], or maps any
    /// [`mesodb_core::MesoError`] from [`MesoDb::transact_ops`] / [`MesoDb::transact_ops_at`] into [`ApiError`].
    #[inline]
    pub async fn propose_ops(
        &self,
        ops: Vec<TxOp>,
        tx_time: Option<i64>,
    ) -> Result<TxReport, ApiError> {
        self.ensure_writable()?;
        let res = match tx_time {
            Some(ts) => self.db.transact_ops_at(ops, ts).await,
            None => self.db.transact_ops(ops).await,
        };
        res.map_err(ApiError::from)
    }

    /// Proposes an EDN transaction string for atomic execution at an optional `tx_time`.
    ///
    /// # Errors
    ///
    /// Returns [`ApiError::NotLeader`] if this node is a [`NodeRole::Follower`], or maps any
    /// [`mesodb_core::MesoError`] from [`MesoDb::transact_edn`] / [`MesoDb::transact_edn_at`] into [`ApiError`].
    #[inline]
    pub async fn propose_edn(&self, edn: &str, tx_time: Option<i64>) -> Result<TxReport, ApiError> {
        self.ensure_writable()?;
        let res = match tx_time {
            Some(ts) => self.db.transact_edn_at(edn, ts).await,
            None => self.db.transact_edn(edn).await,
        };
        res.map_err(ApiError::from)
    }

    /// Proposes simplified [`AttributeDefinition`] schema additions.
    ///
    /// # Errors
    ///
    /// Returns [`ApiError::NotLeader`] if this node is a [`NodeRole::Follower`], or maps any
    /// [`mesodb_core::MesoError`] from [`MesoDb::transact_schema`] into [`ApiError`].
    #[inline]
    pub async fn propose_schema(
        &self,
        defs: Vec<AttributeDefinition>,
    ) -> Result<Vec<Arc<Attribute>>, ApiError> {
        self.ensure_writable()?;
        self.db.transact_schema(defs).await.map_err(ApiError::from)
    }

    /// Proposes full [`AttributeSpec`] schema additions.
    ///
    /// # Errors
    ///
    /// Returns [`ApiError::NotLeader`] if this node is a [`NodeRole::Follower`], or maps any
    /// [`mesodb_core::MesoError`] from [`MesoDb::transact_schema_full`] into [`ApiError`].
    #[inline]
    pub async fn propose_schema_full(
        &self,
        specs: Vec<AttributeSpec>,
    ) -> Result<Vec<Arc<Attribute>>, ApiError> {
        self.ensure_writable()?;
        self.db
            .transact_schema_full(specs)
            .await
            .map_err(ApiError::from)
    }

    /// Proposes physical erasure of `entity_id` across all storage tiers.
    ///
    /// # Errors
    ///
    /// Returns [`ApiError::NotLeader`] if this node is a [`NodeRole::Follower`], or maps any
    /// [`mesodb_core::MesoError`] from [`MesoDb::evict`] into [`ApiError`].
    #[inline]
    pub async fn propose_evict(&self, entity_id: EntityId) -> Result<(), ApiError> {
        self.ensure_writable()?;
        self.db.evict(entity_id).await.map_err(ApiError::from)
    }

    /// Flushes pending RAM batches on this node to Parquet and Tier-1 indexes.
    ///
    /// # Errors
    ///
    /// Maps any [`mesodb_core::MesoError`] from [`MesoDb::flush`] into [`ApiError`].
    #[inline]
    pub async fn flush_local(&self) -> Result<(), ApiError> {
        self.db.flush().await.map_err(ApiError::from)
    }

    /// Flushes pending RAM batches and compacts bitemporal Parquet files on this node.
    ///
    /// # Errors
    ///
    /// Maps any [`mesodb_core::MesoError`] from [`MesoDb::compact`] into [`ApiError`].
    #[inline]
    pub async fn compact_local(&self) -> Result<(), ApiError> {
        self.db.compact().await.map_err(ApiError::from)
    }

    /// Returns a lock-free `(last_tx_id, attribute_count)` snapshot for `/health` and `/ready` probes.
    #[inline]
    pub fn health_snapshot(&self) -> (u64, usize) {
        let view = self.db.world_view();
        let last_tx_id = view.next_tx_id.saturating_sub(1);
        let attribute_count = view.schema.len();
        (last_tx_id, attribute_count)
    }
}

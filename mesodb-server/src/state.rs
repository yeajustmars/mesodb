// mesodb-server/src/state.rs

use std::sync::Arc;

use mesodb_core::{
    db::{AttributeDefinition, AttributeSpec, MesoDb},
    schema::Attribute,
    transactor::{Fact, TxOp, TxReport},
    types::EntityId,
};

use crate::{config::ServerConfig, error::ApiError};

/// Cluster consensus role of this server node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum NodeRole {
    #[default]
    Standalone,
    Leader,
    Follower,
}

/// Shared, Raft-ready application state for HTTP and Arrow Flight handlers.
pub struct AppState {
    pub db: Arc<MesoDb>,
    pub config: ServerConfig,
    pub role: NodeRole,
}

impl AppState {
    /// Creates a standalone `AppState` wrapped in an `Arc`.
    pub fn new(db: Arc<MesoDb>, config: ServerConfig) -> Arc<Self> {
        Arc::new(Self {
            db,
            config,
            role: NodeRole::Standalone,
        })
    }

    /// Creates a standalone `AppState` using default `ServerConfig`.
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

    #[inline]
    pub async fn propose_edn(&self, edn: &str, tx_time: Option<i64>) -> Result<TxReport, ApiError> {
        self.ensure_writable()?;
        let res = match tx_time {
            Some(ts) => self.db.transact_edn_at(edn, ts).await,
            None => self.db.transact_edn(edn).await,
        };
        res.map_err(ApiError::from)
    }

    #[inline]
    pub async fn propose_schema(
        &self,
        defs: Vec<AttributeDefinition>,
    ) -> Result<Vec<Arc<Attribute>>, ApiError> {
        self.ensure_writable()?;
        self.db.transact_schema(defs).await.map_err(ApiError::from)
    }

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

    #[inline]
    pub async fn propose_evict(&self, entity_id: EntityId) -> Result<(), ApiError> {
        self.ensure_writable()?;
        self.db.evict(entity_id).await.map_err(ApiError::from)
    }

    #[inline]
    pub async fn flush_local(&self) -> Result<(), ApiError> {
        self.db.flush().await.map_err(ApiError::from)
    }

    #[inline]
    pub async fn compact_local(&self) -> Result<(), ApiError> {
        self.db.compact().await.map_err(ApiError::from)
    }

    /// Lock-free snapshot of `(last_tx_id, attribute_count)` for `/health` and `/ready` probes.
    #[inline]
    pub fn health_snapshot(&self) -> (u64, usize) {
        let view = self.db.world_view();
        let last_tx_id = view.next_tx_id.saturating_sub(1);
        let attribute_count = view.schema.len();
        (last_tx_id, attribute_count)
    }
}

#[cfg(test)]
mod tests {
    use axum::http::StatusCode;
    use mesodb_core::{
        config::Config as CoreConfig,
        schema::{Cardinality, SchemaMap, ValueType},
        types::Value,
    };

    use super::*;

    #[tokio::test]
    async fn test_health_snapshot_and_follower_guard() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("mesodb.db");
        let db =
            Arc::new(MesoDb::open(&db_path, SchemaMap::new(), CoreConfig::embedded()).unwrap());

        let state = AppState::with_default_config(Arc::clone(&db));
        assert_eq!(state.health_snapshot(), (0, 0));

        state
            .propose_schema(vec![AttributeDefinition {
                ident: ":user/name".to_string(),
                value_type: ValueType::String,
                is_unique: false,
                cardinality: Cardinality::One,
            }])
            .await
            .unwrap();

        state
            .propose_facts(
                vec![Fact {
                    e: 1,
                    ident: ":user/name".to_string(),
                    v: Value::String("Alice".to_string()),
                    op: true,
                    cas_old_v: None,
                    valid_time: None,
                }],
                None,
            )
            .await
            .unwrap();

        assert_eq!(state.health_snapshot(), (2, 1));

        let follower_state = AppState {
            db: Arc::clone(&db),
            config: ServerConfig::default(),
            role: NodeRole::Follower,
        };

        let err = follower_state
            .propose_facts(
                vec![Fact {
                    e: 2,
                    ident: ":user/name".to_string(),
                    v: Value::String("Bob".to_string()),
                    op: true,
                    cas_old_v: None,
                    valid_time: None,
                }],
                None,
            )
            .await
            .unwrap_err();
        assert!(matches!(err, ApiError::NotLeader { .. }));
        assert_eq!(err.status_code(), StatusCode::SERVICE_UNAVAILABLE);

        let schema_err = follower_state.propose_schema(vec![]).await.unwrap_err();
        assert!(matches!(schema_err, ApiError::NotLeader { .. }));
        assert_eq!(schema_err.status_code(), StatusCode::SERVICE_UNAVAILABLE);

        db.shutdown().await.unwrap();
    }
}

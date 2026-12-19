// mesodb-server/src/state.rs

use super::*;
use axum::http::StatusCode;
use mesodb_core::{
    config::Config as CoreConfig,
    schema::{Cardinality, SchemaMap, ValueType},
    types::Value,
};

#[tokio::test]
async fn test_health_snapshot_and_follower_guard() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("mesodb.db");
    let db = Arc::new(MesoDb::open(&db_path, SchemaMap::new(), CoreConfig::embedded()).unwrap());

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

// mesodb-server/src/routes.rs

//! Axum HTTP router assembly for `mesodb-server`.

use std::sync::Arc;

use axum::{
    Router,
    extract::DefaultBodyLimit,
    middleware,
    routing::{delete, get, post},
};

use crate::{auth::require_http_auth, handlers, state::AppState};

#[cfg(test)]
#[path = "tests/routes_tests.rs"]
mod tests;

/// Builds the complete HTTP [`Router`] for `mesodb-server`.
///
/// Mounts:
/// - Unauthenticated liveness and readiness probes (`/health`, `/ready`)
/// - Bearer-authenticated `/api/v1/*` endpoints and backwards-compatible legacy routes (`/schema`, `/transact`, `/query`)
/// - Request body size guardrail enforced via [`DefaultBodyLimit`] using `state.config.max_body_bytes`
///
/// # Examples
///
/// ```
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// # let rt = tokio::runtime::Runtime::new()?;
/// # rt.block_on(async {
/// use std::sync::Arc;
/// use mesodb_core::{Config, MesoDb, SchemaMap};
/// use mesodb_server::{routes::build_router, state::AppState};
///
/// let dir = tempfile::tempdir()?;
/// let db = Arc::new(MesoDb::open(
///     dir.path().join("routes.db"),
///     SchemaMap::new(),
///     Config::embedded(),
/// )?);
/// let state = AppState::with_default_config(Arc::clone(&db));
/// let _router = build_router(state);
/// db.shutdown().await?;
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// # })
/// # }
/// ```
pub fn build_router(state: Arc<AppState>) -> Router {
    let max_body_bytes = state.config.max_body_bytes;

    let public_routes = Router::new()
        .route("/health", get(handlers::handle_health))
        .route("/ready", get(handlers::handle_ready));

    let protected_routes = Router::new()
        // Phase 6D v1 endpoints
        .route("/api/v1/schema", post(handlers::handle_schema))
        .route("/api/v1/transact", post(handlers::handle_transact))
        .route("/api/v1/query", post(handlers::handle_query))
        .route("/api/v1/explain", post(handlers::handle_explain))
        .route("/api/v1/with", post(handlers::handle_with))
        .route("/api/v1/flush", post(handlers::handle_flush))
        .route("/api/v1/compact", post(handlers::handle_compact))
        .route(
            "/api/v1/entities/{id}",
            delete(handlers::handle_evict_entity),
        )
        // Legacy mesodb-cli / Phase 3 aliases
        .route("/schema", post(handlers::handle_schema))
        .route("/transact", post(handlers::handle_transact))
        .route("/query", post(handlers::handle_query))
        .route_layer(middleware::from_fn_with_state(
            Arc::clone(&state),
            require_http_auth,
        ));

    public_routes
        .merge(protected_routes)
        .layer(DefaultBodyLimit::max(max_body_bytes))
        .with_state(state)
}

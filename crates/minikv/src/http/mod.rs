//! HTTP API wiring for the minikv coordinator.
//!
//! This crate provides the Axum router and request entry points that
//! expose the minikv HTTP interface.
//!
//! All object paths are routed through a single catch-all handler
//! (`/*key`). The handler internally dispatches based on HTTP method
//! and query parameters, including support for non-standard methods
//! such as `UNLINK` and `REBALANCE`.
//!
//! `build_router` constructs the `Router` and attaches shared
//! `AppState`, which contains configuration, metadata store access,
//! locking, and volume topology.

pub mod handlers;
pub mod query;
pub mod s3;

use std::sync::Arc;

use axum::Router;
use axum::routing::any;

use minikv_core::state::AppState;

/// Build the axum `Router` wired to `AppState`.
///
/// All paths (including the root `/`) are routed to the single dispatch
/// handler, which inspects the HTTP method and query string internally.
pub fn build_router(state: Arc<AppState>) -> Router {
    Router::new()
        // Catch-all: every path, every method.
        // Non-standard methods (UNLINK, REBALANCE) require `any`.
        .route("/{*key}", any(handlers::handle))
        .with_state(state)
}

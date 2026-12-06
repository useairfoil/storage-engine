mod catalog;
mod table;
mod tasks;
mod wal;

use std::sync::Arc;

use axum::{
    Extension, Router,
    routing::{get, patch, post},
};
use axum_tracing_opentelemetry::middleware::OtelAxumLayer;
use se_common::clock::SystemClock;
use se_metadata::{Metadata, TaskPolling};
use tower_http::trace::TraceLayer;

/// Builds the metadata HTTP API using the supplied metadata service.
pub fn router(metadata: Metadata, clock: Arc<dyn SystemClock>) -> Router {
    let polling = TaskPolling::new(&metadata, clock);

    Router::new()
        .route("/catalogs", post(catalog::create))
        .route(
            "/catalogs/{id}",
            get(catalog::get)
                .patch(catalog::update)
                .delete(catalog::delete),
        )
        .route(
            "/catalogs/{id}/tables/{namespace}/{table}",
            get(table::resolve),
        )
        .route(
            "/catalogs/{id}/by-uuid/{table_uuid}/wal",
            get(wal::read_after).post(wal::append),
        )
        .route(
            "/catalogs/{id}/by-uuid/{table_uuid}",
            patch(table::update).delete(table::delete),
        )
        .route(
            "/catalogs/{id}/by-uuid/{table_uuid}/resume",
            post(table::resume),
        )
        .route(
            "/catalogs/{id}/by-uuid/{table_uuid}/debug",
            get(table::debug),
        )
        .route(
            "/catalogs/{id}/by-uuid/{table_uuid}/status",
            get(table::status),
        )
        .route("/tasks/claim", post(tasks::claim))
        .route("/tasks/heartbeat", post(tasks::heartbeat))
        .route("/tasks/complete", post(tasks::complete))
        .route("/tasks/fail", post(tasks::fail))
        .with_state(metadata)
        .layer(Extension(polling))
        .layer(TraceLayer::new_for_http())
        .layer(OtelAxumLayer::default())
}

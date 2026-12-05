use axum::{
    Extension, Json,
    extract::{Path, Query, State},
    http::StatusCode,
};
use se_metadata::{
    BatchDescriptor, CatalogId, Metadata,
    http::{WalAppendRequest, WalReadQuery},
};
use uuid::Uuid;

use crate::{TaskPolling, catalog::Error};

/// Appends an uploaded WAL batch for a resolved table and wakes waiting task pollers.
pub(crate) async fn append(
    State(metadata): State<Metadata>,
    Extension(polling): Extension<TaskPolling>,
    Path((id, table_uuid)): Path<(String, Uuid)>,
    Json(body): Json<WalAppendRequest>,
) -> Result<StatusCode, Error> {
    let id = CatalogId::new(id)?;

    metadata
        .wal_append(
            &id,
            table_uuid,
            &body.table_ident,
            body.batch.schema_id,
            &body.batch.location,
            body.batch.timestamp,
            body.batch.wal_size_bytes,
        )
        .await?;

    polling.notify.notify_waiters();
    Ok(StatusCode::NO_CONTENT)
}

/// Reads retained WAL descriptors after `sequence` without acquiring ownership.
pub(crate) async fn read_after(
    State(metadata): State<Metadata>,
    Path((id, table_uuid)): Path<(String, Uuid)>,
    Query(query): Query<WalReadQuery>,
) -> Result<Json<Vec<BatchDescriptor>>, Error> {
    let id = CatalogId::new(id)?;
    let batches = metadata
        .wal_read_after(&id, table_uuid, query.sequence, query.max)
        .await?;

    Ok(Json(batches))
}

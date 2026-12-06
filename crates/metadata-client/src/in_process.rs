use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use iceberg::TableIdent;
use reqwest::StatusCode;
use se_common::clock::SystemClock;
use se_metadata::{Metadata, TaskPolling, http::ErrorBody};
use se_wal::{BatchDescriptor, BatchMetadata};
use uuid::Uuid;

use crate::{
    CatalogConfig, CatalogId, ClaimTaskResponse, Error, Heartbeat, MetadataClient, Result,
    TablePatch, TaskCompletion, TaskFailureCode, TaskToken, map_error, map_resolve_error,
    map_wal_error, throttled_heartbeat,
};

#[derive(Clone)]
pub struct InProcessMetadataClient {
    metadata: Metadata,
    polling: TaskPolling,
}

impl InProcessMetadataClient {
    /// Creates an in-process metadata client backed directly by `Metadata` and `TaskPolling`.
    pub fn new(metadata: Metadata, clock: Arc<dyn SystemClock>) -> Self {
        let polling = TaskPolling::new(&metadata, clock);
        Self { metadata, polling }
    }
}

#[async_trait]
impl MetadataClient for InProcessMetadataClient {
    async fn get_catalog(&self, id: &CatalogId) -> Result<Option<CatalogConfig>> {
        self.metadata.get_catalog(id).await.map_err(translate_error)
    }

    async fn resolve_table(
        &self,
        catalog_id: &CatalogId,
        table: &TableIdent,
    ) -> Result<iceberg::spec::TableMetadata> {
        self.metadata
            .resolve_table(catalog_id, table)
            .await
            .map_err(|err| {
                let (status, body) = classify(&err);
                map_resolve_error(table, status, body)
            })
    }

    async fn update_table(
        &self,
        catalog_id: &CatalogId,
        table_uuid: Uuid,
        patch: TablePatch,
    ) -> Result<()> {
        self.metadata
            .update_table(catalog_id, table_uuid, patch)
            .await
            .map_err(translate_error)
    }

    async fn claim_task(&self, worker_id: Uuid) -> Result<Option<ClaimTaskResponse>> {
        self.polling
            .claim(&self.metadata, worker_id)
            .await
            .map_err(translate_error)
    }

    fn heartbeat_task(
        &self,
        token: TaskToken,
        timeout: Duration,
        clock: Arc<dyn SystemClock>,
    ) -> Heartbeat {
        let metadata = self.metadata.clone();
        throttled_heartbeat(token, timeout, clock, move |token| {
            let metadata = metadata.clone();
            async move {
                metadata
                    .heartbeat_task(&token)
                    .await
                    .map(|_| ())
                    .map_err(translate_error)
            }
        })
    }

    async fn complete_task(&self, token: TaskToken, completion: TaskCompletion) -> Result<()> {
        self.metadata
            .complete_task(&token, completion)
            .await
            .map_err(translate_error)
    }

    async fn fail_task(&self, token: TaskToken, failure: TaskFailureCode) -> Result<()> {
        self.metadata
            .fail_task(&token, failure)
            .await
            .map_err(translate_error)
    }

    async fn wal_append(
        &self,
        catalog_id: &CatalogId,
        table_uuid: Uuid,
        table_ident: &TableIdent,
        batch: BatchMetadata,
    ) -> se_wal::Result<()> {
        self.metadata
            .wal_append(
                catalog_id,
                table_uuid,
                table_ident,
                batch.schema_id,
                &batch.location,
                batch.timestamp,
                batch.wal_size_bytes,
            )
            .await
            .map_err(|err| {
                let (_, body) = classify(&err);
                map_wal_error(body)
            })
    }

    async fn wal_read_after(
        &self,
        catalog_id: &CatalogId,
        table_uuid: Uuid,
        sequence: Option<u64>,
        max: usize,
    ) -> se_wal::Result<Vec<BatchDescriptor>> {
        self.metadata
            .wal_read_after(catalog_id, table_uuid, sequence, max)
            .await
            .map_err(|err| {
                let (_, body) = classify(&err);
                map_wal_error(body)
            })
    }
}

fn classify(error: &se_metadata::Error) -> (StatusCode, ErrorBody) {
    let (code, body) = ErrorBody::from_metadata_error(error);
    // PANIC: ErrorBody::from_metadata_error only returns valid HTTP status codes.
    let status = StatusCode::from_u16(code).expect("valid HTTP status code");
    (status, body)
}

fn translate_error(error: se_metadata::Error) -> Error {
    let (status, body) = classify(&error);
    map_error(status, body)
}

mod catalog;
mod heartbeat;
mod in_process;
#[cfg(feature = "test-util")]
pub mod testing;
mod wal;

use std::{future::Future, sync::Arc, time::Duration};

use async_trait::async_trait;
pub use catalog::{CatalogCache, CatalogCacheError, DEFAULT_CATALOG_CACHE_TTL};
pub use heartbeat::Heartbeat;
use iceberg::TableIdent;
pub use in_process::InProcessMetadataClient;
use reqwest::{Client, Response, StatusCode, Url};
use reqwest_middleware::{ClientBuilder, ClientWithMiddleware};
use reqwest_tracing::TracingMiddleware;
use se_common::clock::SystemClock;
use se_metadata::http::{
    CatalogPayload, ClaimTaskRequest, CompleteTaskRequest, FailTaskRequest, WalAppendRequest,
    WalReadQuery,
};
pub use se_metadata::{
    AcceptedIndexDelta, CatalogConfig, CatalogId, ClaimedTask, DataFileMetadata,
    DeletionVectorMetadata, DeletionVectorReplacement, ExternalDataFile, IndexDelta,
    IndexRebaseDelta, MaterializationResult, PendingRebase, PreparedCommit,
    RECONCILIATION_ID_PROPERTY, REVISION_PROPERTY, RebaseRequest, RebaseResult,
    ReconciliationInput, ReconciliationOutcome, ReconciliationPlan, RestCatalogConfig, TablePatch,
    Task, TaskAssignment, TaskClaim, TaskCompletion, TaskFailureCode, TaskToken, VersionedDataFile,
    VersionedDeletionVector, WalDeletion, WalRange,
    http::{ClaimTaskResponse, ErrorBody, ErrorCode},
};
use se_wal::{BatchDescriptor, BatchMetadata};
use serde::Serialize;
use tracing::{Instrument, info_span, instrument};
use uuid::Uuid;
pub use wal::WalClient;

#[derive(Clone)]
pub struct HttpMetadataClient {
    client: ClientWithMiddleware,
    base_url: Url,
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("metadata HTTP request failed: {0}")]
    Http(#[from] reqwest::Error),

    #[error("metadata HTTP middleware failed: {0}")]
    Middleware(#[source] reqwest_middleware::Error),

    #[error("metadata URL cannot be used as a base URL")]
    InvalidBaseUrl,

    #[error("metadata server error ({status}, {code:?}): {message}")]
    Server {
        status: StatusCode,
        code: ErrorCode,
        message: String,
    },

    #[error("task attempt is no longer active")]
    TaskFenced,

    #[error("reconciliation conflicts with Iceberg table state")]
    ReconciliationConflict,

    #[error("reconciliation does not support data file removals")]
    UnsupportedReconciliation,

    #[error("catalog not found")]
    CatalogNotFound,

    #[error("table UUID does not match tracked table")]
    TableUuidMismatch,

    #[error("resource not found")]
    NotFound,

    #[error("table not found: {0}")]
    TableNotFound(TableIdent),

    #[error("table is unavailable: {0}")]
    TableUnavailable(TableIdent),

    #[error("metadata operation cancelled")]
    Cancelled,
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[async_trait]
pub trait MetadataClient: Send + Sync {
    /// Fetches a catalog configuration, returning `None` if it does not exist.
    async fn get_catalog(&self, id: &CatalogId) -> Result<Option<CatalogConfig>>;

    /// Resolves table metadata and durably records its UUID/name binding.
    async fn resolve_table(
        &self,
        catalog_id: &CatalogId,
        table: &TableIdent,
    ) -> Result<iceberg::spec::TableMetadata>;

    /// Updates a tracked table's Airfoil metadata binding after verifying it against the catalog.
    async fn update_table(
        &self,
        catalog_id: &CatalogId,
        table_uuid: Uuid,
        patch: TablePatch,
    ) -> Result<()>;

    /// Claims work with its input or returns this worker session's existing live claim.
    async fn claim_task(&self, worker_id: Uuid) -> Result<Option<ClaimTaskResponse>>;

    /// Creates a progress handle that renews the lease after half its timeout has elapsed.
    fn heartbeat_task(
        &self,
        token: TaskToken,
        timeout: Duration,
        clock: Arc<dyn SystemClock>,
    ) -> Heartbeat;

    /// Completes an active task attempt with its variant-specific outcome.
    async fn complete_task(&self, token: TaskToken, completion: TaskCompletion) -> Result<()>;

    /// Releases an assignment for delayed retry with its classified failure code.
    async fn fail_task(&self, token: TaskToken, failure: TaskFailureCode) -> Result<()>;

    /// Appends an uploaded WAL batch and schedules materialization.
    async fn wal_append(
        &self,
        catalog_id: &CatalogId,
        table_uuid: Uuid,
        table_ident: &TableIdent,
        batch: BatchMetadata,
    ) -> se_wal::Result<()>;

    /// Reads retained WAL descriptors without acquiring ownership or acknowledging them.
    async fn wal_read_after(
        &self,
        catalog_id: &CatalogId,
        table_uuid: Uuid,
        sequence: Option<u64>,
        max: usize,
    ) -> se_wal::Result<Vec<BatchDescriptor>>;
}

impl From<reqwest_middleware::Error> for Error {
    fn from(error: reqwest_middleware::Error) -> Self {
        match error {
            reqwest_middleware::Error::Reqwest(error) => Self::Http(error),
            error => Self::Middleware(error),
        }
    }
}

impl HttpMetadataClient {
    /// Creates an HTTP client for the metadata server at the supplied base URL.
    pub fn new(base_url: Url) -> Self {
        Self {
            client: ClientBuilder::new(Client::new())
                .with(TracingMiddleware::default())
                .build(),
            base_url,
        }
    }

    async fn post_task<B: Serialize>(&self, action: &str, body: &B) -> Result<Response> {
        let mut url = self.base_url.clone();
        url.path_segments_mut()
            .map_err(|_| Error::InvalidBaseUrl)?
            .pop_if_empty()
            .push("tasks")
            .push(action);
        let response = self.client.post(url).json(body).send().await?;
        map_metadata_response(response).await
    }

    fn table_url(&self, catalog_id: &CatalogId, table_uuid: Uuid, leaf: &str) -> Result<Url> {
        let mut url = self.base_url.clone();
        url.path_segments_mut()
            .map_err(|_| Error::InvalidBaseUrl)?
            .pop_if_empty()
            .push("catalogs")
            .push(&catalog_id.to_string())
            .push("by-uuid")
            .push(&table_uuid.to_string())
            .push(leaf);
        Ok(url)
    }
}

#[async_trait]
impl MetadataClient for HttpMetadataClient {
    /// Fetches a catalog configuration, returning `None` when the catalog does not exist.
    #[instrument(name = "metadata_client.get_catalog", skip_all, fields(catalog.id = %id), err)]
    async fn get_catalog(&self, id: &CatalogId) -> Result<Option<CatalogConfig>> {
        let mut url = self.base_url.clone();
        url.path_segments_mut()
            .map_err(|_| Error::InvalidBaseUrl)?
            .pop_if_empty()
            .push("catalogs")
            .push(&id.to_string());

        let response = self.client.get(url).send().await?;
        if response.status().is_success() {
            let catalog: CatalogPayload = response.json().await?;
            return Ok(Some(catalog.config));
        }

        let (status, body) = read_error(response).await?;
        if body.code == ErrorCode::CatalogNotFound {
            return Ok(None);
        }

        Err(map_error(status, body))
    }

    /// Resolves a table through the metadata service, which records its UUID/name binding.
    #[instrument(name = "metadata_client.resolve_table", skip_all, fields(catalog.id = %catalog_id, table.ident = %table), err)]
    async fn resolve_table(
        &self,
        catalog_id: &CatalogId,
        table: &TableIdent,
    ) -> Result<iceberg::spec::TableMetadata> {
        let mut url = self.base_url.clone();
        url.path_segments_mut()
            .map_err(|_| Error::InvalidBaseUrl)?
            .pop_if_empty()
            .push("catalogs")
            .push(&catalog_id.to_string())
            .push("tables")
            .push(&table.namespace().to_url_string())
            .push(table.name());

        let response = self.client.get(url).send().await?;
        if response.status().is_success() {
            return Ok(response.json().await?);
        }

        let (status, body) = read_error(response).await?;
        Err(map_resolve_error(table, status, body))
    }

    #[instrument(name = "metadata_client.update_table", skip_all, fields(catalog.id = %catalog_id, table.uuid = %table_uuid, table.ident = %patch.table_ident), err)]
    async fn update_table(
        &self,
        catalog_id: &CatalogId,
        table_uuid: Uuid,
        patch: TablePatch,
    ) -> Result<()> {
        let mut url = self.base_url.clone();
        url.path_segments_mut()
            .map_err(|_| Error::InvalidBaseUrl)?
            .pop_if_empty()
            .push("catalogs")
            .push(&catalog_id.to_string())
            .push("by-uuid")
            .push(&table_uuid.to_string());

        let response = self.client.patch(url).json(&patch).send().await?;
        map_metadata_response(response).await?;
        Ok(())
    }

    #[instrument(name = "metadata_client.claim_task", skip_all, fields(worker.id = %worker_id), err)]
    async fn claim_task(&self, worker_id: Uuid) -> Result<Option<ClaimTaskResponse>> {
        Ok(self
            .post_task("claim", &ClaimTaskRequest { worker_id })
            .await?
            .json()
            .await?)
    }

    fn heartbeat_task(
        &self,
        token: TaskToken,
        timeout: Duration,
        clock: Arc<dyn SystemClock>,
    ) -> Heartbeat {
        let client = self.clone();
        throttled_heartbeat(token, timeout, clock, move |token| {
            let client = client.clone();
            async move { client.post_task("heartbeat", &token).await.map(|_| ()) }
        })
    }

    #[instrument(
        name = "metadata_client.complete_task",
        skip_all,
        fields(
            catalog.id = %token.catalog_id,
            table.uuid = %token.table_uuid,
            table.ident = %token.table_ident,
            worker.id = %token.worker_id,
            attempt.id = %token.attempt_id,
        ),
        err
    )]
    async fn complete_task(&self, token: TaskToken, completion: TaskCompletion) -> Result<()> {
        self.post_task("complete", &CompleteTaskRequest { token, completion })
            .await?;
        Ok(())
    }

    #[instrument(
        name = "metadata_client.fail_task",
        skip_all,
        fields(
            catalog.id = %token.catalog_id,
            table.uuid = %token.table_uuid,
            table.ident = %token.table_ident,
            worker.id = %token.worker_id,
            attempt.id = %token.attempt_id,
        ),
        err
    )]
    async fn fail_task(&self, token: TaskToken, failure: TaskFailureCode) -> Result<()> {
        self.post_task("fail", &FailTaskRequest { token, failure })
            .await?;
        Ok(())
    }

    #[instrument(
        name = "metadata_client.wal_append",
        skip_all,
        fields(
            catalog.id = %catalog_id,
            table.uuid = %table_uuid,
            table.ident = %table_ident,
            args.schema_id = batch.schema_id,
            args.wal_size_bytes = batch.wal_size_bytes,
        ),
        err
    )]
    async fn wal_append(
        &self,
        catalog_id: &CatalogId,
        table_uuid: Uuid,
        table_ident: &TableIdent,
        batch: BatchMetadata,
    ) -> se_wal::Result<()> {
        let url = self
            .table_url(catalog_id, table_uuid, "wal")
            .map_err(|error| se_wal::Error::Commit(error.to_string()))?;
        let response = self
            .client
            .post(url)
            .json(&WalAppendRequest {
                table_ident: table_ident.clone(),
                batch,
            })
            .send()
            .await
            .map_err(|error| se_wal::Error::Commit(error.to_string()))?;

        map_wal_response(response).await?;
        Ok(())
    }

    #[instrument(
        name = "metadata_client.wal_read_after",
        skip_all,
        fields(
            catalog.id = %catalog_id,
            table.uuid = %table_uuid,
            args.sequence = ?sequence,
            args.max = max,
        ),
        err
    )]
    async fn wal_read_after(
        &self,
        catalog_id: &CatalogId,
        table_uuid: Uuid,
        sequence: Option<u64>,
        max: usize,
    ) -> se_wal::Result<Vec<BatchDescriptor>> {
        let query = WalReadQuery { sequence, max };
        let mut url = self
            .table_url(catalog_id, table_uuid, "wal")
            .map_err(|error| se_wal::Error::Commit(error.to_string()))?;
        url.query_pairs_mut().extend_pairs(query.to_pairs());
        let response = self
            .client
            .get(url)
            .send()
            .await
            .map_err(|error| se_wal::Error::Commit(error.to_string()))?;

        map_wal_response(response)
            .await?
            .json()
            .await
            .map_err(|error| se_wal::Error::Commit(error.to_string()))
    }
}

pub(crate) fn throttled_heartbeat<F, Fut>(
    token: TaskToken,
    timeout: Duration,
    clock: Arc<dyn SystemClock>,
    send: F,
) -> Heartbeat
where
    F: Fn(TaskToken) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<()>> + Send + 'static,
{
    let send = Arc::new(send);
    let last_beat = Arc::new(tokio::sync::Mutex::new(clock.now()));
    let beat_clock = clock.clone();
    Heartbeat::with_schedule(
        move || {
            let send = send.clone();
            let token = token.clone();
            let clock = beat_clock.clone();
            let last_beat = last_beat.clone();

            async move {
                let mut last_beat = last_beat.lock().await;
                let now = clock.now();
                if (now - *last_beat).to_std().unwrap_or_default() <= timeout / 2 {
                    return Ok(());
                }
                let span = info_span!(
                    "metadata_client.heartbeat_task",
                    catalog.id = %token.catalog_id,
                    table.uuid = %token.table_uuid,
                    table.ident = %token.table_ident,
                    worker.id = %token.worker_id,
                    attempt.id = %token.attempt_id,
                );
                async move {
                    send(token)
                        .await
                        .inspect_err(|error| tracing::error!(%error))
                }
                .instrument(span)
                .await?;
                *last_beat = now;
                Ok(())
            }
        },
        timeout / 2,
        clock,
    )
}

async fn read_error(response: Response) -> Result<(StatusCode, ErrorBody)> {
    let status = response.status();
    let body = response.json().await?;
    Ok((status, body))
}

pub(crate) fn map_resolve_error(table: &TableIdent, status: StatusCode, body: ErrorBody) -> Error {
    match body.code {
        ErrorCode::CatalogNotFound => Error::CatalogNotFound,
        ErrorCode::TableNotFound | ErrorCode::TableNotResolved => {
            Error::TableNotFound(table.clone())
        }
        ErrorCode::TableDeleting
        | ErrorCode::TableHalted
        | ErrorCode::TableUuidMismatch
        | ErrorCode::TableIdentMismatch => Error::TableUnavailable(table.clone()),
        _ => map_error(status, body),
    }
}

pub(crate) fn map_error(status: StatusCode, body: ErrorBody) -> Error {
    match body.code {
        ErrorCode::TaskFenced => Error::TaskFenced,
        ErrorCode::ReconciliationConflict => Error::ReconciliationConflict,
        ErrorCode::UnsupportedReconciliation => Error::UnsupportedReconciliation,
        ErrorCode::CatalogNotFound => Error::CatalogNotFound,
        ErrorCode::TableUuidMismatch => Error::TableUuidMismatch,
        ErrorCode::TableNotFound | ErrorCode::TableNotResolved => Error::NotFound,
        code => Error::Server {
            status,
            code,
            message: body.error,
        },
    }
}

async fn map_metadata_response(response: Response) -> Result<Response> {
    if response.status().is_success() {
        return Ok(response);
    }

    let (status, body) = read_error(response).await?;
    Err(map_error(status, body))
}

pub(crate) fn map_wal_error(body: ErrorBody) -> se_wal::Error {
    match body.code {
        ErrorCode::TableDeleting
        | ErrorCode::TableHalted
        | ErrorCode::TableIdentMismatch
        | ErrorCode::TableUuidMismatch
        | ErrorCode::TableNotResolved
        | ErrorCode::TableNotFound
        | ErrorCode::CatalogNotFound
        | ErrorCode::TaskFenced => se_wal::Error::Fenced,
        _ => se_wal::Error::Commit(body.error),
    }
}

async fn map_wal_response(response: Response) -> se_wal::Result<Response> {
    if response.status().is_success() {
        return Ok(response);
    }

    let body: ErrorBody = response
        .json()
        .await
        .map_err(|error| se_wal::Error::Commit(error.to_string()))?;

    Err(map_wal_error(body))
}

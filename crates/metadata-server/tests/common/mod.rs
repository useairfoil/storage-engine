#![allow(dead_code)]

use std::collections::HashMap;

use chrono::DateTime;
use iceberg::{TableIdent, spec::FormatVersion};
use reqwest::{StatusCode, Url};
use se_iceberg::testing::test_table;
use se_metadata::{
    BatchMetadata, CHECKPOINT_INTERVAL_PROPERTY, CatalogConfig, CatalogId, RestCatalogConfig,
    http::{ClaimTaskRequest, ClaimTaskResponse, ErrorBody, ErrorCode, WalAppendRequest},
};
use se_metadata_client::{HttpMetadataClient, testing::TestMetadataStack};
use serde::Serialize;
use tokio::net::TcpListener;
use uuid::Uuid;

pub struct MetadataServerHarness {
    pub stack: TestMetadataStack,
    pub base_url: Url,
    pub raw: reqwest::Client,
    pub client: HttpMetadataClient,
    shutdown: Option<tokio::sync::oneshot::Sender<()>>,
    server_task: tokio::task::JoinHandle<()>,
}

impl MetadataServerHarness {
    /// Starts an HTTP metadata server backed by `TestMetadataStack` at `initial_ms`.
    pub async fn start_at(initial_ms: i64) -> Result<Self, Box<dyn std::error::Error>> {
        let stack = TestMetadataStack::with_seed_and_time(42, initial_ms, HashMap::new()).await?;
        let router = se_metadata_server::router(stack.metadata.clone(), stack.system_clock());
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let server_task = tokio::spawn(async move {
            let _ = axum::serve(listener, router)
                .with_graceful_shutdown(async move {
                    let _ = rx.await;
                })
                .await;
        });

        let base_url = Url::parse(&format!("http://{addr}"))?;
        Ok(Self {
            client: HttpMetadataClient::new(base_url.clone()),
            base_url,
            raw: reqwest::Client::new(),
            stack,
            shutdown: Some(tx),
            server_task,
        })
    }

    /// Starts an HTTP metadata server with its mock clock initialized to `1000` ms.
    pub async fn start() -> Result<Self, Box<dyn std::error::Error>> {
        Self::start_at(1_000).await
    }

    /// Formats a path relative to the HTTP server's base URL.
    pub fn url(&self, path: &str) -> String {
        format!("{}{path}", self.base_url.as_str().trim_end_matches('/'))
    }

    /// Registers a test table in `catalog_id` (creating the catalog if missing) and resolves it.
    pub async fn register_table(
        &self,
        catalog_id: &CatalogId,
        table_uuid: Uuid,
        checkpoint_interval_sec: u64,
    ) -> Result<TableIdent, Box<dyn std::error::Error>> {
        let ident = TableIdent::from_strs(["test", &table_uuid.to_string()])?;
        let table = test_table(
            ident.clone(),
            table_uuid,
            FormatVersion::V3,
            HashMap::from([(
                CHECKPOINT_INTERVAL_PROPERTY.into(),
                checkpoint_interval_sec.to_string(),
            )]),
        )?;
        self.stack.server.put_table(table);

        if self.stack.metadata.get_catalog(catalog_id).await?.is_none() {
            self.stack
                .metadata
                .create_catalog(
                    catalog_id.clone(),
                    CatalogConfig::Rest(RestCatalogConfig {
                        uri: self.stack.server.uri(),
                        warehouse: None,
                        properties: HashMap::new(),
                    }),
                )
                .await?;
        }
        self.stack
            .metadata
            .resolve_table(catalog_id, &ident)
            .await?;
        Ok(ident)
    }

    /// Appends a WAL batch over HTTP and asserts `204 No Content`.
    pub async fn append_wal(
        &self,
        catalog_id: &CatalogId,
        table_uuid: Uuid,
        table_ident: &TableIdent,
        location: &str,
        wal_size_bytes: u64,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let response = self
            .raw
            .post(self.url(&format!("/catalogs/{catalog_id}/by-uuid/{table_uuid}/wal")))
            .json(&WalAppendRequest {
                table_ident: table_ident.clone(),
                batch: BatchMetadata {
                    schema_id: 0,
                    location: location.into(),
                    timestamp: DateTime::UNIX_EPOCH,
                    wal_size_bytes,
                },
            })
            .send()
            .await?;
        assert_eq!(response.status(), StatusCode::NO_CONTENT);
        Ok(())
    }

    /// Spawns a background long-polling `/tasks/claim` request for `worker_id`.
    pub fn spawn_claim(
        &self,
        worker_id: Uuid,
    ) -> tokio::task::JoinHandle<Result<Option<ClaimTaskResponse>, reqwest::Error>> {
        let client = self.raw.clone();
        let url = self.url("/tasks/claim");
        tokio::spawn(async move {
            client
                .post(url)
                .json(&ClaimTaskRequest { worker_id })
                .send()
                .await?
                .error_for_status()?
                .json::<Option<ClaimTaskResponse>>()
                .await
        })
    }

    /// Sends a synchronous `/tasks/claim` request for `worker_id`.
    pub async fn claim_now(
        &self,
        worker_id: Uuid,
    ) -> Result<Option<ClaimTaskResponse>, Box<dyn std::error::Error>> {
        Ok(self
            .raw
            .post(self.url("/tasks/claim"))
            .json(&ClaimTaskRequest { worker_id })
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?)
    }

    /// Sends a `GET` request expecting an error response and returns `(status, code)`.
    pub async fn get_error(
        &self,
        path: &str,
    ) -> Result<(u16, ErrorCode), Box<dyn std::error::Error>> {
        let response = self.raw.get(self.url(path)).send().await?;
        let status = response.status().as_u16();
        let body: ErrorBody = response.json().await?;
        Ok((status, body.code))
    }

    /// Sends a `POST` request expecting an error response and returns `(status, code)`.
    pub async fn post_error<B: Serialize>(
        &self,
        path: &str,
        body: &B,
    ) -> Result<(u16, ErrorCode), Box<dyn std::error::Error>> {
        let response = self.raw.post(self.url(path)).json(body).send().await?;
        let status = response.status().as_u16();
        let parsed: ErrorBody = response.json().await?;
        Ok((status, parsed.code))
    }

    /// Sends a `PATCH` request expecting an error response and returns `(status, code)`.
    pub async fn patch_error<B: Serialize>(
        &self,
        path: &str,
        body: &B,
    ) -> Result<(u16, ErrorCode), Box<dyn std::error::Error>> {
        let response = self.raw.patch(self.url(path)).json(body).send().await?;
        let status = response.status().as_u16();
        let parsed: ErrorBody = response.json().await?;
        Ok((status, parsed.code))
    }

    /// Shuts down the HTTP server and closes the underlying metadata database.
    pub async fn shutdown(&mut self) -> Result<(), Box<dyn std::error::Error>> {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        let _ = (&mut self.server_task).await;
        self.stack.close().await?;
        Ok(())
    }
}

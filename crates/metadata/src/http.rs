//! Wire request, query, and response types shared by the metadata HTTP server and client.

use std::time::Duration;

use iceberg::TableIdent;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    BatchMetadata, CatalogConfig, TaskClaim, TaskCompletion, TaskFailureCode, TaskToken,
    tasks::LEASE_DURATION,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogPayload {
    pub id: String,
    #[serde(flatten)]
    pub config: CatalogConfig,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCode {
    InvalidCatalogId,
    CatalogAlreadyExists,
    CatalogNotFound,
    ReservedCatalogProperty,
    CatalogProbeFailed,
    TableNotFound,
    TableNotResolved,
    TableDeleting,
    TableHalted,
    TableUuidMismatch,
    TableIdentMismatch,
    InvalidCheckpointInterval,
    InvalidRequest,
    InvalidTaskResult,
    InvalidPreparedCommit,
    UnsupportedReconciliation,
    ReconciliationConflict,
    TaskFenced,
    InternalError,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ErrorBody {
    pub code: ErrorCode,
    pub error: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WalAppendRequest {
    pub table_ident: TableIdent,
    pub batch: BatchMetadata,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct WalReadQuery {
    pub sequence: Option<u64>,
    pub max: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClaimTaskRequest {
    pub worker_id: Uuid,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ClaimTaskResponse {
    #[serde(flatten)]
    pub claim: TaskClaim,
    pub timeout: Duration,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CompleteTaskRequest {
    pub token: TaskToken,
    pub completion: TaskCompletion,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FailTaskRequest {
    pub token: TaskToken,
    pub failure: TaskFailureCode,
}

impl From<TaskClaim> for ClaimTaskResponse {
    fn from(claim: TaskClaim) -> Self {
        Self {
            claim,
            // PANIC: The constant lease duration is positive and fits in Duration.
            timeout: LEASE_DURATION.to_std().expect("positive lease duration"),
        }
    }
}

impl WalReadQuery {
    /// Encodes query parameters for appending to a request URL.
    pub fn to_pairs(&self) -> Vec<(&'static str, String)> {
        let mut pairs = Vec::with_capacity(2);
        if let Some(sequence) = self.sequence {
            pairs.push(("sequence", sequence.to_string()));
        }
        pairs.push(("max", self.max.to_string()));
        pairs
    }
}

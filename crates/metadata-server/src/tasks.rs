use axum::{Extension, Json, extract::State, http::StatusCode};
use se_metadata::{
    Metadata, TaskPolling, TaskToken,
    http::{ClaimTaskRequest, ClaimTaskResponse, CompleteTaskRequest, FailTaskRequest},
};

use crate::catalog::Error;

/// Claims eligible work for `worker_id`, long-polling briefly when no work is ready.
pub(crate) async fn claim(
    State(metadata): State<Metadata>,
    Extension(polling): Extension<TaskPolling>,
    Json(body): Json<ClaimTaskRequest>,
) -> Result<Json<Option<ClaimTaskResponse>>, Error> {
    Ok(Json(polling.claim(&metadata, body.worker_id).await?))
}

/// Renews the active lease for `token`.
pub(crate) async fn heartbeat(
    State(metadata): State<Metadata>,
    Json(token): Json<TaskToken>,
) -> Result<StatusCode, Error> {
    metadata.heartbeat_task(&token).await?;
    Ok(StatusCode::NO_CONTENT)
}

/// Completes an active task attempt and schedules any follow-up work.
pub(crate) async fn complete(
    State(metadata): State<Metadata>,
    Json(body): Json<CompleteTaskRequest>,
) -> Result<StatusCode, Error> {
    metadata.complete_task(&body.token, body.completion).await?;
    Ok(StatusCode::NO_CONTENT)
}

/// Releases a failed task attempt with its classified failure code and schedules retry or halt.
pub(crate) async fn fail(
    State(metadata): State<Metadata>,
    Json(body): Json<FailTaskRequest>,
) -> Result<StatusCode, Error> {
    metadata.fail_task(&body.token, body.failure).await?;
    Ok(StatusCode::NO_CONTENT)
}

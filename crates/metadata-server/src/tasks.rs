use std::time::Duration;

use axum::{Extension, Json, extract::State, http::StatusCode};
use se_metadata::{
    Metadata, TaskFailureCode, TaskToken,
    http::{ClaimTaskRequest, ClaimTaskResponse, CompleteTaskRequest, FailTaskRequest},
};

use crate::{TaskPolling, catalog::Error};

/// Claims eligible work for `worker_id`, long-polling briefly when no work is ready.
pub(crate) async fn claim(
    State(metadata): State<Metadata>,
    Extension(polling): Extension<TaskPolling>,
    Json(body): Json<ClaimTaskRequest>,
) -> Result<Json<Option<ClaimTaskResponse>>, Error> {
    let deadline = polling.clock.sleep(Duration::from_secs(5));
    tokio::pin!(deadline);

    loop {
        // Register before checking for work so a concurrent enqueue cannot be missed.
        let notified = polling.notify.notified();
        if let Some(claim) = metadata.claim_task(body.worker_id).await? {
            return Ok(Json(Some(ClaimTaskResponse::from(claim))));
        }

        tokio::select! {
            _ = notified => {}
            _ = &mut deadline => {
                return Ok(Json(None));
            }
        }
    }
}

/// Renews the active lease for `token`.
pub(crate) async fn heartbeat(
    State(metadata): State<Metadata>,
    Json(token): Json<TaskToken>,
) -> Result<StatusCode, Error> {
    metadata.heartbeat_task(&token).await?;
    Ok(StatusCode::NO_CONTENT)
}

/// Completes an active task attempt and notifies waiting workers of any newly scheduled work.
pub(crate) async fn complete(
    State(metadata): State<Metadata>,
    Extension(polling): Extension<TaskPolling>,
    Json(body): Json<CompleteTaskRequest>,
) -> Result<StatusCode, Error> {
    metadata.complete_task(&body.token, body.completion).await?;
    polling.notify.notify_waiters();
    Ok(StatusCode::NO_CONTENT)
}

/// Releases a failed task attempt with its classified failure code and notifies waiting workers.
pub(crate) async fn fail(
    State(metadata): State<Metadata>,
    Extension(polling): Extension<TaskPolling>,
    Json(body): Json<FailTaskRequest>,
) -> Result<StatusCode, Error> {
    metadata
        .fail_task(
            &body.token,
            body.failure.unwrap_or(TaskFailureCode::InternalError),
        )
        .await?;
    polling.notify.notify_waiters();
    Ok(StatusCode::NO_CONTENT)
}

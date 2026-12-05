use std::time::Duration;

use axum::{Extension, Json, extract::State, http::StatusCode};
use se_metadata::{
    Metadata, PollClaimOutcome, TaskFailureCode, TaskToken,
    http::{ClaimTaskRequest, ClaimTaskResponse, CompleteTaskRequest, FailTaskRequest},
};

use crate::{STICKY_HANDOFF_GRACE, TaskPolling, catalog::Error};

/// Claims eligible work for `worker_id`, long-polling briefly when no work is ready.
pub(crate) async fn claim(
    State(metadata): State<Metadata>,
    Extension(polling): Extension<TaskPolling>,
    Json(body): Json<ClaimTaskRequest>,
) -> Result<Json<Option<ClaimTaskResponse>>, Error> {
    polling.ensure_timer(&metadata);
    let deadline = polling.clock().sleep(Duration::from_secs(5));
    tokio::pin!(deadline);

    loop {
        // Register waiter before checking for work so a concurrent wakeup cannot be missed.
        let mut waiter = polling.register_waiter(body.worker_id);

        match metadata
            .try_claim_task_with_grace(body.worker_id, STICKY_HANDOFF_GRACE)
            .await?
        {
            PollClaimOutcome::Claimed(attempt) => {
                waiter.mark_claimed();
                if attempt.has_more_ready {
                    if let Ok(schedule) = metadata.peek_ready_work().await {
                        polling.dispatch_schedule(schedule);
                    } else {
                        polling.wake_one(None);
                    }
                }
                return Ok(Json(Some(ClaimTaskResponse::from(attempt.claim))));
            }
            PollClaimOutcome::Idle { next_grace_at } => {
                if let Some(grace_at) = next_grace_at {
                    polling.schedule_wakeup(grace_at);
                }
            }
        }

        tokio::select! {
            _ = waiter.wait() => {}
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
    metadata
        .fail_task(
            &body.token,
            body.failure.unwrap_or(TaskFailureCode::InternalError),
        )
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

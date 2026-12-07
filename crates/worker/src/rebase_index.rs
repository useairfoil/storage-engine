use se_metadata_client::{
    AcceptedIndexDelta, Heartbeat, IndexRebaseDelta, PendingRebase, TaskCompletion, TaskToken,
};
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, info_span, instrument};

use crate::{Error, Result, Worker};

impl Worker {
    #[allow(clippy::too_many_arguments)]
    #[instrument(name = "worker.rebase_index", skip_all)]
    pub(super) async fn rebase_index(
        &self,
        token: TaskToken,
        epoch: u64,
        applied_through: u64,
        last_index_delta: Option<AcceptedIndexDelta>,
        rebase: PendingRebase,
        heartbeat: Heartbeat,
        ct: CancellationToken,
    ) -> Result<()> {
        let table = self.load_table(&token, &ct).await?;
        heartbeat.beat(&ct).await.map_err(Error::from_heartbeat)?;
        let index = self.open_index(&token, epoch, &ct).await?;

        let outcome = async {
            heartbeat.beat(&ct).await.map_err(Error::from_heartbeat)?;

            if let Some(delta) = &last_index_delta {
                ct.run_until_cancelled(
                    index
                        .recover(delta)
                        .instrument(info_span!("rebase.index_recover")),
                )
                .await
                .ok_or(Error::Cancelled)??;
                heartbeat.beat(&ct).await.map_err(Error::from_heartbeat)?;
            }

            let expected_seq = ct
                .run_until_cancelled(index.rebase_seq())
                .await
                .ok_or(Error::Cancelled)??
                .checked_add(1)
                .ok_or(se_materialization::Error::InvalidIndexState)?;

            let result = se_materialization::rebase::run(
                &table,
                &token,
                &rebase,
                applied_through,
                &index,
                &heartbeat,
                self.rng.clone(),
                ct.clone(),
            )
            .instrument(info_span!("rebase.materialization"))
            .await?;

            Ok::<_, Error>((
                result,
                IndexRebaseDelta {
                    id: token.attempt_id,
                    seq: expected_seq,
                    applied_through,
                },
            ))
        }
        .await;

        let (result, delta) = match outcome {
            Ok(outcome) => outcome,
            Err(error) => {
                let _ = index.close().await;
                return Err(error);
            }
        };

        let Some(completion) = ct
            .run_until_cancelled(
                self.metadata
                    .complete_task(token.clone(), TaskCompletion::RebaseIndex(result)),
            )
            .await
        else {
            let _ = index.close().await;
            return Err(Error::Cancelled);
        };
        let applied = if completion.is_ok() {
            index.apply_rebase(&delta).await
        } else {
            Ok(())
        };
        self.release_index(&token, index, completion.is_ok(), applied)
            .await;

        completion.map_err(Into::into)
    }
}

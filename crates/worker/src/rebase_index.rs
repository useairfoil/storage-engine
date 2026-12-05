use se_metadata_client::{
    AcceptedIndexDelta, Heartbeat, IndexRebaseDelta, PendingRebase, TaskCompletion, TaskToken,
};
use tracing::{Instrument, info_span, instrument};

use crate::{Error, Result, Worker};

impl Worker {
    #[instrument(name = "worker.rebase_index", skip_all)]
    pub(super) async fn rebase_index(
        &self,
        token: TaskToken,
        epoch: u64,
        applied_through: u64,
        last_index_delta: Option<AcceptedIndexDelta>,
        rebase: PendingRebase,
        heartbeat: Heartbeat,
    ) -> Result<()> {
        let table = self.load_table(&token).await?;
        let index = self.open_index(&token, epoch).await?;

        let outcome = async {
            if let Some(delta) = &last_index_delta {
                index
                    .recover(delta)
                    .instrument(info_span!("rebase.index_recover"))
                    .await?;
                heartbeat.beat().await.map_err(Error::Heartbeat)?;
            }

            let expected_seq = index
                .rebase_seq()
                .await?
                .checked_add(1)
                .ok_or(se_materialization::Error::InvalidIndexState)?;

            let result = se_materialization::rebase::run(
                &table,
                &token,
                &rebase,
                applied_through,
                &index,
                &heartbeat,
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

        let completion = self
            .metadata
            .complete_task(token.clone(), TaskCompletion::RebaseIndex(result))
            .await;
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

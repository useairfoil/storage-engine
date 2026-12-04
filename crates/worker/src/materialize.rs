use std::sync::Arc;

use object_store::path::Path;
use se_iceberg::schema::{SchemaExt, TableMode};
use se_materialization::TableIndex;
use se_metadata_client::{
    Heartbeat, IndexDelta, IndexRebaseDelta, TaskToken, WalClient, WalRange,
};
use tracing::{Instrument, info_span, instrument};
use uuid::Uuid;

use crate::{Error, Result, Worker};

impl Worker {
    #[instrument(name = "worker.materialize", skip_all)]
    pub(super) async fn materialize(
        &self,
        token: TaskToken,
        range: WalRange,
        schema_id: i32,
        epoch: u64,
        heartbeat: Heartbeat,
    ) -> Result<()> {
        let table = self.load_table(&token).await?;
        let wal: Arc<_> = WalClient::new(
            self.metadata.clone(),
            token.catalog_id.clone(),
            token.table_uuid,
            token.table_ident.clone(),
        )
        .into();

        let schema = table
            .metadata()
            .schema_by_id(schema_id)
            .ok_or(se_materialization::Error::SchemaMissing(schema_id))?;

        let (result, index) = if schema.table_mode() == TableMode::Upsert {
            let index = self.open_index(&token, epoch).await?;
            let result = async {
                let applied = index.applied_through().await?;
                let rebase_seq = index.rebase_seq().await?;
                let input = self
                    .metadata
                    .materialization_input(token.clone(), applied, rebase_seq)
                    .await?;

                index
                    .catch_up(&input.deltas, &input.rebase_deltas, &heartbeat)
                    .instrument(info_span!("materialize.index_catch_up"))
                    .await?;

                Ok::<_, Error>(
                    se_materialization::upsert::run(
                        &table,
                        wal,
                        self.object_store.clone(),
                        &token,
                        range,
                        schema_id,
                        &index,
                        &heartbeat,
                    )
                    .instrument(info_span!(
                        "materialize.materialization",
                        table.mode = "upsert",
                    ))
                    .await?,
                )
            }
            .await;

            match result {
                Ok(result) => (result, Some(index)),
                Err(error) => {
                    let _ = index.close().await;
                    return Err(error);
                }
            }
        } else {
            let result = se_materialization::append::run(
                &table,
                wal,
                self.object_store.clone(),
                range,
                schema_id,
                heartbeat,
            )
            .instrument(info_span!(
                "materialize.materialization",
                table.mode = "append",
            ))
            .await?;

            (result, None)
        };

        let delta = result.index_delta.map(|id| IndexDelta {
            id,
            range: result.range,
        });
        let completion = self.metadata.complete_materialization(token, result).await;

        if let Some(index) = index {
            let applied = match (&completion, delta) {
                (Ok(()), Some(delta)) => index.apply(&delta).await,
                _ => Ok(()),
            };
            close_index(index, applied).await;
        }

        completion.map_err(Into::into)
    }

    #[instrument(name = "worker.rebase_index", skip_all)]
    pub(super) async fn rebase_index(
        &self,
        token: TaskToken,
        epoch: u64,
        rebase_id: Uuid,
        heartbeat: Heartbeat,
    ) -> Result<()> {
        let table = self.load_table(&token).await?;
        let index = self.open_index(&token, epoch).await?;

        let outcome = async {
            let applied = index.applied_through().await?;
            let rebase_seq = index.rebase_seq().await?;
            let input = self
                .metadata
                .rebase_input(token.clone(), applied, rebase_seq)
                .await?;

            if input.rebase.id != rebase_id {
                return Err(Error::InvalidReconciliation(
                    "assigned rebase does not match input".into(),
                ));
            }

            index
                .catch_up(&input.deltas, &input.rebase_deltas, &heartbeat)
                .instrument(info_span!("rebase.index_catch_up"))
                .await?;

            let expected_seq = index.rebase_seq().await?.checked_add(1).ok_or_else(|| {
                Error::InvalidReconciliation("index rebase sequence exhausted".into())
            })?;

            let result = se_materialization::rebase::run(
                &table,
                &token,
                &input.rebase,
                input.applied_through,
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
                    applied_through: input.applied_through,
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

        let completion = self.metadata.complete_rebase(token, result).await;
        let applied = if completion.is_ok() {
            index.apply_rebase(&delta).await
        } else {
            Ok(())
        };
        close_index(index, applied).await;

        completion.map_err(Into::into)
    }

    async fn open_index(&self, token: &TaskToken, epoch: u64) -> Result<TableIndex> {
        let path = Path::from("catalogs")
            .join(token.catalog_id.to_string())
            .join("tables")
            .join(token.table_uuid.to_string())
            .join("pk-index");

        Ok(TableIndex::open(path, self.object_store.clone(), epoch, self.clock.clone()).await?)
    }
}

async fn close_index(index: TableIndex, applied: se_materialization::Result<()>) {
    let closed = index.close().await;
    if let Err(error) = applied.and(closed) {
        // Local maintenance must not turn an accepted completion into a failed task.
        tracing::warn!(
            error = %error,
            message = "index maintenance failed; recovering on next assignment"
        );
    }
}

use std::sync::Arc;

use se_iceberg::schema::{SchemaExt, TableMode};
use se_metadata_client::{
    AcceptedIndexDelta, Heartbeat, IndexDelta, TaskCompletion, TaskToken, WalClient, WalRange,
};
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, info_span, instrument};

use crate::{Error, Result, Worker};

impl Worker {
    #[allow(clippy::too_many_arguments)]
    #[instrument(name = "worker.materialize", skip_all)]
    pub(super) async fn materialize(
        &self,
        token: TaskToken,
        range: WalRange,
        schema_id: i32,
        epoch: u64,
        last_index_delta: Option<AcceptedIndexDelta>,
        heartbeat: Heartbeat,
        ct: CancellationToken,
    ) -> Result<()> {
        let table = self.load_table(&token, &ct).await?;
        heartbeat.beat(&ct).await.map_err(Error::from_heartbeat)?;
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
            let index = self.open_index(&token, epoch, &ct).await?;
            let result = async {
                heartbeat.beat(&ct).await.map_err(Error::from_heartbeat)?;

                if let Some(delta) = &last_index_delta {
                    ct.run_until_cancelled(
                        index
                            .recover(delta)
                            .instrument(info_span!("materialize.index_recover")),
                    )
                    .await
                    .ok_or(Error::Cancelled)??;
                    heartbeat.beat(&ct).await.map_err(Error::from_heartbeat)?;
                }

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
                        self.rng.clone(),
                        ct.clone(),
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
                self.rng.clone(),
                ct.clone(),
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
        let Some(completion) = ct
            .run_until_cancelled(
                self.metadata
                    .complete_task(token.clone(), TaskCompletion::Materialize(result)),
            )
            .await
        else {
            if let Some(index) = index {
                let _ = index.close().await;
            }
            return Err(Error::Cancelled);
        };

        if let Some(index) = index {
            let applied = match (&completion, delta) {
                (Ok(()), Some(delta)) => index.apply(&delta).await,
                _ => Ok(()),
            };
            self.release_index(&token, index, completion.is_ok(), applied)
                .await;
        }

        completion.map_err(Into::into)
    }
}

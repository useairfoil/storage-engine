use std::sync::Arc;

use se_iceberg::schema::{SchemaExt, TableMode};
use se_metadata_client::{
    AcceptedIndexDelta, Heartbeat, IndexDelta, TaskCompletion, TaskToken, WalClient, WalRange,
};
use tracing::{Instrument, info_span, instrument};

use crate::{Error, Result, Worker};

impl Worker {
    #[instrument(name = "worker.materialize", skip_all)]
    pub(super) async fn materialize(
        &self,
        token: TaskToken,
        range: WalRange,
        schema_id: i32,
        epoch: u64,
        last_index_delta: Option<AcceptedIndexDelta>,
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
                if let Some(delta) = &last_index_delta {
                    index
                        .recover(delta)
                        .instrument(info_span!("materialize.index_recover"))
                        .await?;
                    heartbeat.beat().await.map_err(Error::Heartbeat)?;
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
        let completion = self
            .metadata
            .complete_task(token.clone(), TaskCompletion::Materialize(result))
            .await;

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

use futures::TryStreamExt;
use object_store::{ObjectStoreExt, path::Path};
use se_materialization::TableIndex;
use se_metadata_client::{Heartbeat, TaskCompletion, TaskToken};
use tokio_util::sync::CancellationToken;
use tracing::instrument;

use crate::{Error, Result, Worker};

impl Worker {
    #[instrument(name = "worker.delete_table", skip_all)]
    pub(super) async fn delete_table(
        &self,
        token: TaskToken,
        heartbeat: Heartbeat,
        ct: CancellationToken,
    ) -> Result<()> {
        ct.run_until_cancelled(heartbeat.beat())
            .await
            .ok_or(Error::Cancelled)?
            .map_err(Error::Heartbeat)?;

        if !self.evict_index(&token).await {
            ct.run_until_cancelled(TableIndex::fence_for_delete(
                Self::index_path(&token),
                self.object_store.clone(),
                self.rng.clone(),
                self.clock.clone(),
            ))
            .await
            .ok_or(Error::Cancelled)?;
            ct.run_until_cancelled(heartbeat.beat())
                .await
                .ok_or(Error::Cancelled)?
                .map_err(Error::Heartbeat)?;
        }

        let prefix = Path::from("catalogs")
            .join(token.catalog_id.to_string())
            .join("tables")
            .join(token.table_uuid.to_string());

        let mut objects = self.object_store.list(Some(&prefix));
        while let Some(object) = ct
            .run_until_cancelled(objects.try_next())
            .await
            .ok_or(Error::Cancelled)??
        {
            match ct
                .run_until_cancelled(self.object_store.delete(&object.location))
                .await
                .ok_or(Error::Cancelled)?
            {
                Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
                Err(error) => return Err(error.into()),
            }

            ct.run_until_cancelled(heartbeat.beat())
                .await
                .ok_or(Error::Cancelled)?
                .map_err(Error::Heartbeat)?;
        }

        ct.run_until_cancelled(heartbeat.beat())
            .await
            .ok_or(Error::Cancelled)?
            .map_err(Error::Heartbeat)?;

        ct.run_until_cancelled(
            self.metadata
                .complete_task(token, TaskCompletion::DeleteTable),
        )
        .await
        .ok_or(Error::Cancelled)?
        .map_err(Into::into)
    }
}

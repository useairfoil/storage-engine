#![allow(dead_code)]

use std::{
    collections::{BTreeMap, HashMap},
    future::Future,
    ops::Deref,
    sync::Arc,
    time::{Duration, Instant},
};

use arrow_array::RecordBatch;
use futures::TryStreamExt;
use iceberg::{
    Catalog, TableCommit, TableIdent, TableRequirement, TableUpdate,
    spec::{DataContentType, DataFile, DataFileBuilder, DataFileFormat, Datum, Schema, Struct},
    table::Table,
};
use iceberg_catalog_rest::RestCatalog;
use object_store::{ObjectStore, path::Path};
use parquet::arrow::{ArrowWriter, arrow_reader::ParquetRecordBatchReaderBuilder};
use roaring::RoaringTreemap;
use se_common::{clock::SystemClock, id::IdGenerator};
use se_iceberg::testing::{commit_external_replace, live_manifest_files, read_and_verify_dv};
use se_metadata::{ClaimedTask, STICKY_HANDOFF_GRACE, TaskClaim, TaskCompletion, WorkNotification};
use se_metadata_client::{MetadataClient, testing::TestMetadataStack};
use se_reconciliation::testing::reconcile_once;
use se_wal::{Producer, ProducerOptions};
use se_worker::{Worker, WorkerOptions};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

pub struct WorkerHarness {
    pub stack: TestMetadataStack,
    state_notify: Arc<Notify>,
    _listener: Arc<dyn Fn(WorkNotification) + Send + Sync>,
    ct: CancellationToken,
    workers: Vec<(Uuid, tokio::task::JoinHandle<se_worker::Result<()>>)>,
}

/// Writes an Arrow batch to a Parquet file in the table's FileIO and returns its `DataFile` metadata.
pub async fn write_parquet(
    table: &Table,
    path: &str,
    batch: &RecordBatch,
) -> Result<DataFile, Box<dyn std::error::Error>> {
    let mut buf = Vec::new();
    {
        let mut writer = ArrowWriter::try_new(&mut buf, batch.schema(), None)?;
        writer.write(batch)?;
        writer.close()?;
    }
    let size = buf.len() as u64;
    table.file_io().new_output(path)?.write(buf.into()).await?;

    Ok(DataFileBuilder::default()
        .content(DataContentType::Data)
        .file_path(path.into())
        .file_format(DataFileFormat::Parquet)
        .partition(Struct::empty())
        .partition_spec_id(0)
        .record_count(batch.num_rows() as u64)
        .file_size_in_bytes(size)
        .build()?)
}

/// Reads a Parquet data file, verifying its size and returning field-ID column indices and batches.
pub async fn read_parquet_batches(
    table: &Table,
    file: &DataFile,
) -> Result<(HashMap<i32, usize>, Vec<RecordBatch>), Box<dyn std::error::Error>> {
    let bytes = table.file_io().new_input(file.file_path())?.read().await?;
    assert_eq!(
        bytes.len() as u64,
        file.file_size_in_bytes(),
        "Parquet file size mismatch for {}",
        file.file_path()
    );

    let builder = ParquetRecordBatchReaderBuilder::try_new(bytes)?;
    let parquet_schema = builder.parquet_schema();
    let mut id_to_col = HashMap::new();
    for idx in 0..parquet_schema.num_columns() {
        let field_id = parquet_schema.column(idx).self_type().get_basic_info().id();
        id_to_col.insert(field_id, idx);
    }

    let batches = builder.build()?.collect::<Result<Vec<_>, _>>()?;
    Ok((id_to_col, batches))
}

/// Loads a table's live files and verifies Iceberg v3 manifest and Puffin deletion vector invariants.
pub async fn verify_snapshot_files(
    catalog: &RestCatalog,
    ident: &TableIdent,
) -> Result<
    (
        Table,
        BTreeMap<String, DataFile>,
        BTreeMap<String, RoaringTreemap>,
    ),
    Box<dyn std::error::Error>,
> {
    let table = catalog.load_table(ident).await?;
    let (live_data, live_dvs) = live_manifest_files(&table).await?;

    let mut data_by_path = BTreeMap::new();
    for file in live_data {
        let path = file.file_path().to_owned();
        assert!(
            data_by_path.insert(path.clone(), file).is_none(),
            "duplicate live data file in manifests: {path}"
        );
    }

    let mut dvs_by_target = BTreeMap::new();
    for dv in live_dvs {
        let target = dv
            .referenced_data_file()
            .ok_or("live deletion vector missing referenced_data_file")?;
        let target_file = data_by_path.get(&target).ok_or_else(|| {
            format!("orphan deletion vector references non-live data file: {target}")
        })?;
        let bitmap = read_and_verify_dv(&table, &dv).await?;
        for pos in bitmap.iter() {
            assert!(
                pos < target_file.record_count(),
                "DV position {pos} out of bounds for {target} (rows={})",
                target_file.record_count()
            );
        }
        assert!(
            dvs_by_target.insert(target.clone(), bitmap).is_none(),
            "multiple live deletion vectors for the same data file: {target}"
        );
    }

    Ok((table, data_by_path, dvs_by_target))
}

/// Verifies Iceberg `lower_bounds` and `upper_bounds` for an `i64` column when populated.
pub fn assert_long_bounds(file: &DataFile, field_id: i32, values: impl IntoIterator<Item = i64>) {
    let mut iter = values.into_iter();
    let Some(first) = iter.next() else {
        return;
    };
    let (min, max) = iter.fold((first, first), |(lo, hi), v| (lo.min(v), hi.max(v)));

    if let Some(lower) = file.lower_bounds().get(&field_id) {
        assert_eq!(
            lower,
            &Datum::long(min),
            "lower_bound mismatch for field {field_id} in {}",
            file.file_path()
        );
    }
    if let Some(upper) = file.upper_bounds().get(&field_id) {
        assert_eq!(
            upper,
            &Datum::long(max),
            "upper_bound mismatch for field {field_id} in {}",
            file.file_path()
        );
    }
}

/// Verifies Iceberg `lower_bounds` and `upper_bounds` for a `String` column when populated.
pub fn assert_string_bounds<'a>(
    file: &DataFile,
    field_id: i32,
    values: impl IntoIterator<Item = &'a str>,
) {
    let mut iter = values.into_iter();
    let Some(first) = iter.next() else {
        return;
    };
    let (min, max) = iter.fold((first, first), |(lo, hi), v| (lo.min(v), hi.max(v)));

    if let Some(lower) = file.lower_bounds().get(&field_id) {
        assert!(
            lower <= &Datum::string(min),
            "lower_bound {lower:?} > actual min {min:?} for field {field_id} in {}",
            file.file_path()
        );
    }
    if let Some(upper) = file.upper_bounds().get(&field_id) {
        assert!(
            upper >= &Datum::string(max),
            "upper_bound {upper:?} < actual max {max:?} for field {field_id} in {}",
            file.file_path()
        );
    }
}

/// Asserts two maps are equal, printing a concise 5-entry sample diff on mismatch.
pub fn assert_map_eq<K, V>(actual: &BTreeMap<K, V>, expected: &BTreeMap<K, V>, context: &str)
where
    K: Ord + std::fmt::Debug,
    V: Eq + std::fmt::Debug,
{
    if actual == expected {
        return;
    }

    let missing_or_wrong: Vec<_> = expected
        .iter()
        .filter(|(k, v)| actual.get(*k) != Some(*v))
        .take(5)
        .map(|(k, v)| (k, v, actual.get(k)))
        .collect();
    let extra: Vec<_> = actual
        .iter()
        .filter(|(k, _)| !expected.contains_key(*k))
        .take(5)
        .collect();

    panic!(
        "{context}: actual_len={}, expected_len={}, missing_or_wrong(sample)={missing_or_wrong:?}, extra(sample)={extra:?}",
        actual.len(),
        expected.len()
    );
}

impl Deref for WorkerHarness {
    type Target = TestMetadataStack;

    fn deref(&self) -> &Self::Target {
        &self.stack
    }
}

impl WorkerHarness {
    /// Starts a deterministic in-process metadata stack, mock REST catalog, and shared storage.
    pub async fn start() -> Result<Self, Box<dyn std::error::Error>> {
        let stack = TestMetadataStack::start().await?;
        let state_notify = Arc::new(Notify::new());
        let notify_clone = state_notify.clone();
        let listener: Arc<dyn Fn(WorkNotification) + Send + Sync> = Arc::new(move |_| {
            notify_clone.notify_waiters();
        });
        stack
            .metadata
            .subscribe_work_notifications(Arc::downgrade(&listener));

        Ok(Self {
            stack,
            state_notify,
            _listener: listener,
            ct: CancellationToken::new(),
            workers: Vec::new(),
        })
    }

    /// Writes a single Arrow batch with schema ID 0 to the table WAL and flushes it durably.
    pub async fn ingest_batch(
        &self,
        table_uuid: Uuid,
        ident: &TableIdent,
        batch: RecordBatch,
    ) -> Result<(), Box<dyn std::error::Error>> {
        self.ingest_batch_with_schema(table_uuid, ident, 0, batch)
            .await
    }

    /// Writes a single Arrow batch with an explicit Iceberg schema ID to the table WAL.
    pub async fn ingest_batch_with_schema(
        &self,
        table_uuid: Uuid,
        ident: &TableIdent,
        schema_id: i32,
        batch: RecordBatch,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let options = ProducerOptions {
            data_path_prefix: self.table_prefix(table_uuid).join("wal").to_string(),
            ..Default::default()
        };
        let producer = Producer::new(
            options,
            self.catalog_id.clone(),
            table_uuid,
            self.store.clone(),
            self.wal_client(table_uuid, ident),
            batch.schema(),
            schema_id,
            self.rng.clone(),
            self.system_clock(),
        )?;
        producer.produce(batch).await?;
        producer.flush().await?;
        producer.close().await?;
        Ok(())
    }

    /// Lists all object paths currently stored under `prefix`.
    pub async fn list_objects(
        &self,
        prefix: &Path,
    ) -> Result<Vec<Path>, Box<dyn std::error::Error>> {
        let metas: Vec<_> = self.store.list(Some(prefix)).try_collect().await?;
        Ok(metas.into_iter().map(|m| m.location).collect())
    }

    /// Spawns `count` concurrent background workers against this harness.
    pub fn start_workers(&mut self, count: usize) {
        for _ in 0..count {
            let worker_ct = self.ct.child_token();
            let worker_id = self.rng.rng().gen_uuid();
            let worker = Worker::new(
                worker_id,
                self.client.clone(),
                self.store.clone(),
                self.storage_factory.clone(),
                WorkerOptions::default(),
                self.rng.clone(),
                self.system_clock(),
            );
            self.workers.push((
                worker_id,
                tokio::spawn(async move { worker.run(worker_ct).await }),
            ));
        }
    }

    /// Aborts all running workers immediately to simulate worker crash or restart.
    pub async fn stop_workers(&mut self) {
        for (_, handle) in self.workers.drain(..) {
            handle.abort();
            let _ = handle.await;
        }
    }

    /// Drives deterministic simulation until `desired_revision` reaches at least `revision`.
    pub async fn wait_for_desired(
        &self,
        table_uuid: Uuid,
        revision: u64,
    ) -> Result<(), Box<dyn std::error::Error>> {
        self.wait_until(
            || async {
                let state = self
                    .metadata
                    .debug_table(&self.catalog_id, table_uuid)
                    .await?;
                Ok((state.state.desired_revision >= revision).then_some(()))
            },
            || async {
                let state = self
                    .metadata
                    .debug_table(&self.catalog_id, table_uuid)
                    .await?;
                Ok(format!(
                    "timed out waiting for desired_revision >= {revision}, got {}",
                    state.state.desired_revision
                ))
            },
        )
        .await
    }

    /// Drives deterministic simulation until reconciliation reaches `revision` and catches up.
    pub async fn wait_for_reconciled(
        &self,
        table_uuid: Uuid,
        revision: u64,
    ) -> Result<u64, Box<dyn std::error::Error>> {
        self.wait_until(
            || async {
                let state = self
                    .metadata
                    .debug_table(&self.catalog_id, table_uuid)
                    .await?;
                if state.state.is_halted() {
                    let status = self
                        .metadata
                        .table_status(&self.catalog_id, table_uuid)
                        .await?;
                    return Err(format!("table halted unexpectedly: {status:?}").into());
                }
                Ok((state.state.reconciled_revision >= revision
                    && state.state.reconciled_revision == state.state.desired_revision
                    && state.pending_rebase.is_none())
                .then_some(state.state.reconciled_revision))
            },
            || async {
                let state = self
                    .metadata
                    .debug_table(&self.catalog_id, table_uuid)
                    .await?;
                let status = self
                    .metadata
                    .table_status(&self.catalog_id, table_uuid)
                    .await?;
                Ok(format!(
                    "timed out waiting for reconciled >= {revision} (reconciled={}, desired={}, pending_rebase={:?}, status={status:?})",
                    state.state.reconciled_revision,
                    state.state.desired_revision,
                    state.pending_rebase.as_ref().map(|r| r.id),
                ))
            },
        )
        .await
    }

    /// Drives deterministic simulation until all queued WAL deletions have been garbage collected.
    pub async fn wait_for_wal_gc(
        &self,
        table_uuid: Uuid,
    ) -> Result<(), Box<dyn std::error::Error>> {
        self.wait_until(
            || async {
                let status = self
                    .metadata
                    .table_status(&self.catalog_id, table_uuid)
                    .await?;
                let state = self
                    .metadata
                    .debug_table(&self.catalog_id, table_uuid)
                    .await?;
                Ok((status.maintenance.wal_gc.pending_batches == 0
                    && state.state.wal_cleanup().is_none())
                .then_some(()))
            },
            || async {
                let status = self
                    .metadata
                    .table_status(&self.catalog_id, table_uuid)
                    .await?;
                Ok(format!(
                    "timed out waiting for WAL GC (pending={})",
                    status.maintenance.wal_gc.pending_batches
                ))
            },
        )
        .await
    }

    /// Drives deterministic simulation until a table marked for deletion is removed from metadata.
    pub async fn wait_for_deleted(
        &self,
        table_uuid: Uuid,
    ) -> Result<(), Box<dyn std::error::Error>> {
        self.wait_until(
            || async {
                match self
                    .metadata
                    .debug_table(&self.catalog_id, table_uuid)
                    .await
                {
                    Err(se_metadata::Error::TableNotResolved(_)) => Ok(Some(())),
                    Ok(_) => Ok(None),
                    Err(err) => Err(err.into()),
                }
            },
            || async { Ok("timed out waiting for table deletion".to_owned()) },
        )
        .await
    }

    /// Drives deterministic simulation until a materialization failure is recorded in table status.
    pub async fn wait_for_materialization_failure(
        &self,
        table_uuid: Uuid,
    ) -> Result<se_metadata::TableStatus, Box<dyn std::error::Error>> {
        self.wait_until(
            || async {
                let status = self
                    .metadata
                    .table_status(&self.catalog_id, table_uuid)
                    .await?;
                Ok(status
                    .ingestion
                    .materialization
                    .failure
                    .is_some()
                    .then_some(status))
            },
            || async { Ok("timed out waiting for materialization failure".to_owned()) },
        )
        .await
    }

    /// Drives deterministic simulation until the table is marked halted in metadata.
    pub async fn wait_for_halted(
        &self,
        table_uuid: Uuid,
    ) -> Result<(), Box<dyn std::error::Error>> {
        self.wait_until(
            || async {
                let state = self
                    .metadata
                    .debug_table(&self.catalog_id, table_uuid)
                    .await?;
                Ok(state.state.is_halted().then_some(()))
            },
            || async { Ok("timed out waiting for table to halt".to_owned()) },
        )
        .await
    }

    /// Claims the next non-WAL-GC task claim, advancing the mock clock when work is scheduled in the future.
    pub async fn claim_foreground(
        &self,
        worker_id: Uuid,
    ) -> Result<TaskClaim, Box<dyn std::error::Error>> {
        for _ in 0..64 {
            if let Some(claim) = self.metadata.claim_task(worker_id).await? {
                if matches!(claim.task, ClaimedTask::GarbageCollectWal { .. }) {
                    self.client
                        .complete_task(claim.token, TaskCompletion::GarbageCollectWal)
                        .await?;
                    continue;
                }
                return Ok(claim);
            }

            let Some(wakeup_at) = self
                .metadata
                .next_idle_wakeup(&[], STICKY_HANDOFF_GRACE)
                .await?
            else {
                break;
            };
            let now = self.clock.now();
            if wakeup_at > now {
                let delta = (wakeup_at - now)
                    .to_std()
                    .unwrap_or(Duration::from_millis(1))
                    .max(Duration::from_millis(1));
                self.advance(delta).await;
            }
        }

        Err("no foreground task available to claim".into())
    }

    /// Drives one foreground reconciliation task, committing or requesting a rebase on external rewrites.
    pub async fn drive_reconcile_once(&self) -> Result<(), Box<dyn std::error::Error>> {
        let worker_id = self.rng.rng().gen_uuid();
        let claim = self.claim_foreground(worker_id).await?;
        let ClaimedTask::Reconcile(input) = claim.task else {
            return Err(format!("expected Reconcile task, got {:?}", claim.task).into());
        };
        let table = self.catalog.load_table(&claim.token.table_ident).await?;
        let outcome = reconcile_once(
            &table,
            &input,
            self.rng.clone(),
            self.system_clock(),
            CancellationToken::new(),
        )
        .await?;
        self.client
            .complete_task(claim.token, TaskCompletion::Reconcile(outcome))
            .await?;
        Ok(())
    }

    /// Commits a schema evolution (`AddSchema` + `SetCurrentSchema`) against the catalog.
    pub async fn evolve_schema(
        &self,
        ident: &TableIdent,
        schema: Schema,
    ) -> Result<Table, Box<dyn std::error::Error>> {
        let table = self.catalog.load_table(ident).await?;
        let schema_id = schema.schema_id();
        self.catalog
            .update_table(
                TableCommit::builder()
                    .ident(ident.clone())
                    .requirements(vec![TableRequirement::UuidMatch {
                        uuid: table.metadata().uuid(),
                    }])
                    .updates(vec![
                        TableUpdate::AddSchema { schema },
                        TableUpdate::SetCurrentSchema { schema_id },
                    ])
                    .build(),
            )
            .await?;
        Ok(self.catalog.load_table(ident).await?)
    }

    /// Commits an external `Operation::Replace` snapshot and returns the updated table.
    pub async fn commit_external_replace(
        &self,
        table: &Table,
        live_data: Vec<DataFile>,
        live_deletes: Vec<DataFile>,
    ) -> Result<Table, Box<dyn std::error::Error>> {
        commit_external_replace(
            &self.catalog,
            table,
            live_data,
            live_deletes,
            self.rng.clone(),
        )
        .await?;
        Ok(self.catalog.load_table(table.identifier()).await?)
    }

    /// Shuts down workers and closes the metadata database cleanly.
    pub async fn shutdown(mut self) -> Result<(), Box<dyn std::error::Error>> {
        self.ct.cancel();
        for (_, handle) in self.workers.drain(..) {
            handle.await??;
        }
        self.stack.close().await?;
        Ok(())
    }

    async fn wait_until<T, Check, CheckFut, Msg, MsgFut>(
        &self,
        mut check: Check,
        timeout_message: Msg,
    ) -> Result<T, Box<dyn std::error::Error>>
    where
        Check: FnMut() -> CheckFut,
        CheckFut: Future<Output = Result<Option<T>, Box<dyn std::error::Error>>>,
        Msg: FnOnce() -> MsgFut,
        MsgFut: Future<Output = Result<String, Box<dyn std::error::Error>>>,
    {
        let deadline = Instant::now() + Duration::from_secs(15);

        loop {
            let notified = self.state_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            if let Some(value) = check().await? {
                return Ok(value);
            }

            tokio::select! {
                _ = &mut notified => continue,
                _ = tokio::time::sleep(Duration::from_millis(2)) => {}
            }

            if let Some(value) = check().await? {
                return Ok(value);
            }

            let live_workers: Vec<Uuid> = self
                .workers
                .iter()
                .filter(|(_, handle)| !handle.is_finished())
                .map(|(id, _)| *id)
                .collect();

            if let Some(wakeup_at) = self
                .metadata
                .next_idle_wakeup(&live_workers, STICKY_HANDOFF_GRACE)
                .await?
            {
                let now = self.clock.now();
                let delta = if wakeup_at > now {
                    (wakeup_at - now)
                        .to_std()
                        .unwrap_or(Duration::from_millis(1))
                        .max(Duration::from_millis(1))
                } else {
                    Duration::from_millis(1)
                };
                self.advance(delta).await;
            }

            if Instant::now() > deadline {
                return Err(timeout_message().await?.into());
            }
        }
    }
}

use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch, StringArray};
use iceberg::{
    TableCreation,
    spec::{NestedField, PrimitiveType, Schema, Type},
};
use se_integration_tests::{TestEnvironment, query_rows, snapshot_shape};
use se_metadata_client::TablePatch;
use serde_json::json;

#[tokio::test]
async fn halts_on_table_rename_fences_ingestion_and_resumes_on_resolve()
-> Result<(), Box<dyn std::error::Error>> {
    let env = TestEnvironment::from_env("rename_table").await?;
    let result: Result<(), Box<dyn std::error::Error>> = async {
        let ident = env.table_ident("events");
        let schema = Schema::builder()
            .with_fields([
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::required(2, "value", Type::Primitive(PrimitiveType::String)).into(),
            ])
            .build()?;

        let table = env
            .catalog
            .create_table(
                &ident.namespace,
                TableCreation::builder()
                    .name(ident.name.clone())
                    .schema(schema)
                    .properties([
                        ("format-version".to_owned(), "3".to_owned()),
                        ("airfoil.checkpoint.interval-sec".to_owned(), "0".to_owned()),
                    ])
                    .build(),
            )
            .await?;

        let ingestor = env
            .ingestor
            .for_table(
                env.catalog_id.clone(),
                ident.namespace.clone(),
                ident.name.clone(),
            )
            .await?;

        let batch = RecordBatch::try_new(
            ingestor.table_schema(),
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec!["one", "two"])),
            ],
        )?;
        ingestor.write(batch).await?;
        env.wait_for_publication(&table).await?;

        // Rename the table in the catalog; the next worker attempt sees TableNotFound and halts it.
        let renamed = env.table_ident("events_renamed");
        env.catalog.rename_table(&ident, &renamed).await?;

        let batch = RecordBatch::try_new(
            ingestor.table_schema(),
            vec![
                Arc::new(Int64Array::from(vec![3])),
                Arc::new(StringArray::from(vec!["three"])),
            ],
        )?;
        ingestor.write(batch).await?;

        let halted = env.wait_for_halted(&table).await?;
        insta::assert_yaml_snapshot!(
            json!({
                "lifecycle": halted.lifecycle,
                "health": halted.health,
                "materialization": {
                    "state": halted.ingestion.materialization.state,
                    "failure": halted.ingestion.materialization.failure.as_ref().map(|failure| {
                        json!({
                            "code": failure.code,
                            "message": failure.message,
                            "consecutive_failures": failure.consecutive_failures,
                        })
                    }),
                },
                "reconciliation": {
                    "state": halted.ingestion.reconciliation.state,
                    "failure": halted
                        .ingestion
                        .reconciliation
                        .failure
                        .as_ref()
                        .map(|failure| failure.code),
                },
            }),
            @"
        health: failing
        lifecycle: halted
        materialization:
          failure:
            code: table_not_found
            consecutive_failures: 1
            message: Table was not found in the Iceberg catalog.
          state: halted
        reconciliation:
          failure: ~
          state: idle
        "
        );

        // Once halted, the cached producer is fenced and evicted on the next write.
        let fenced_batch = RecordBatch::try_new(
            ingestor.table_schema(),
            vec![
                Arc::new(Int64Array::from(vec![4])),
                Arc::new(StringArray::from(vec!["four"])),
            ],
        )?;
        insta::assert_compact_debug_snapshot!(
            ingestor.write(fenced_batch.clone()).await.unwrap_err(),
            @"Fenced"
        );
        insta::assert_compact_debug_snapshot!(
            ingestor.write(fenced_batch).await.unwrap_err(),
            @"Fenced"
        );

        let err = env
            .ingestor
            .for_table(
                env.catalog_id.clone(),
                ident.namespace.clone(),
                ident.name.clone(),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, se_ingestion::Error::TableNotFound(missing) if missing == ident));

        // Resolving the renamed table unhalts the UUID and publishes the pending WAL batch.
        let resolved = env
            .metadata_client
            .resolve_table(&env.catalog_id, &renamed)
            .await?;
        assert_eq!(resolved.uuid(), table.metadata().uuid());
        env.wait_for_publication(&table).await?;

        // Ingestion against the renamed table continues publishing new batches.
        let renamed_ingestor = env
            .ingestor
            .for_table(
                env.catalog_id.clone(),
                renamed.namespace.clone(),
                renamed.name.clone(),
            )
            .await?;
        let batch = RecordBatch::try_new(
            renamed_ingestor.table_schema(),
            vec![
                Arc::new(Int64Array::from(vec![5])),
                Arc::new(StringArray::from(vec!["five"])),
            ],
        )?;
        renamed_ingestor.write(batch).await?;
        env.wait_for_publication(&table).await?;

        let published = env.catalog.load_table(&renamed).await?;

        insta::assert_yaml_snapshot!(snapshot_shape(&published).await?, @"
        snapshot:
          manifest_list:
            manifests:
              - content: Data
                entries:
                  - data_file:
                      content: Data
                      format: parquet
                      path: data-1.parquet
                      rows: 2
                    sequence_number: 1
                    status: Added
                files:
                  added: 1
                  deleted: 0
                  existing: 0
                sequence_number: 1
              - content: Data
                entries:
                  - data_file:
                      content: Data
                      format: parquet
                      path: data-2.parquet
                      rows: 1
                    sequence_number: 2
                    status: Added
                files:
                  added: 1
                  deleted: 0
                  existing: 0
                sequence_number: 2
              - content: Data
                entries:
                  - data_file:
                      content: Data
                      format: parquet
                      path: data-3.parquet
                      rows: 1
                    sequence_number: 3
                    status: Added
                files:
                  added: 1
                  deleted: 0
                  existing: 0
                sequence_number: 3
          operation: append
          sequence_number: 3
        ");

        insta::assert_snapshot!(query_rows(published, "SELECT id, value FROM events_renamed ORDER BY id").await?, @"
        +----+-------+
        | id | value |
        +----+-------+
        | 1  | one   |
        | 2  | two   |
        | 3  | three |
        | 5  | five  |
        +----+-------+
        ");

        Ok(())
    }
    .await;

    let closed = env.close().await;

    result?;
    closed?;

    Ok(())
}

#[tokio::test]
async fn rebinds_renamed_table_with_patch_and_fences_stale_ingestor()
-> Result<(), Box<dyn std::error::Error>> {
    let env = TestEnvironment::from_env("rename_table_patch").await?;
    let result: Result<(), Box<dyn std::error::Error>> = async {
        let ident = env.table_ident("events");
        let schema = Schema::builder()
            .with_fields([
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::required(2, "value", Type::Primitive(PrimitiveType::String)).into(),
            ])
            .build()?;

        let table = env
            .catalog
            .create_table(
                &ident.namespace,
                TableCreation::builder()
                    .name(ident.name.clone())
                    .schema(schema)
                    .properties([
                        ("format-version".to_owned(), "3".to_owned()),
                        ("airfoil.checkpoint.interval-sec".to_owned(), "0".to_owned()),
                    ])
                    .build(),
            )
            .await?;

        let ingestor = env
            .ingestor
            .for_table(
                env.catalog_id.clone(),
                ident.namespace.clone(),
                ident.name.clone(),
            )
            .await?;

        let batch = RecordBatch::try_new(
            ingestor.table_schema(),
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec!["one", "two"])),
            ],
        )?;
        ingestor.write(batch).await?;
        env.wait_for_publication(&table).await?;

        // Rename in Iceberg and proactively update the Airfoil table binding via PATCH.
        let renamed = env.table_ident("events_renamed");
        env.catalog.rename_table(&ident, &renamed).await?;
        env.metadata_client
            .update_table(
                &env.catalog_id,
                table.metadata().uuid(),
                TablePatch {
                    table_ident: renamed.clone(),
                },
            )
            .await?;

        // Even without halting, the cached ingestor for the old name is fenced on wal_append and evicted.
        let stale_batch = RecordBatch::try_new(
            ingestor.table_schema(),
            vec![
                Arc::new(Int64Array::from(vec![3])),
                Arc::new(StringArray::from(vec!["stale"])),
            ],
        )?;
        insta::assert_compact_debug_snapshot!(
            ingestor.write(stale_batch).await.unwrap_err(),
            @"Fenced"
        );

        let err = env
            .ingestor
            .for_table(
                env.catalog_id.clone(),
                ident.namespace.clone(),
                ident.name.clone(),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, se_ingestion::Error::TableNotFound(missing) if missing == ident));

        // Ingestion under the renamed ident succeeds without halting the table.
        let renamed_ingestor = env
            .ingestor
            .for_table(
                env.catalog_id.clone(),
                renamed.namespace.clone(),
                renamed.name.clone(),
            )
            .await?;
        let batch = RecordBatch::try_new(
            renamed_ingestor.table_schema(),
            vec![
                Arc::new(Int64Array::from(vec![4])),
                Arc::new(StringArray::from(vec!["four"])),
            ],
        )?;
        renamed_ingestor.write(batch).await?;
        env.wait_for_publication(&table).await?;

        let published = env.catalog.load_table(&renamed).await?;
        insta::assert_snapshot!(query_rows(published, "SELECT id, value FROM events_renamed ORDER BY id").await?, @"
        +----+-------+
        | id | value |
        +----+-------+
        | 1  | one   |
        | 2  | two   |
        | 4  | four  |
        +----+-------+
        ");

        Ok(())
    }
    .await;

    let closed = env.close().await;

    result?;
    closed?;

    Ok(())
}

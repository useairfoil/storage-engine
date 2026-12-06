use std::{collections::HashMap, process::Stdio, sync::Arc, time::Duration};

use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_flight::flight_service_server::FlightServiceServer;
use clap::Parser;
use iceberg::{
    Catalog, TableCommit, TableIdent, TableRequirement,
    arrow::schema_to_arrow_schema,
    spec::{
        DataContentType, DataFileBuilder, DataFileFormat, FormatVersion, MAIN_BRANCH, NestedField,
        PrimitiveType, Schema, SortOrder, Struct, Type,
    },
    table::Table,
    transaction::Transaction,
};
use parquet::{arrow::AsyncArrowWriter, file::properties::WriterProperties};
use se::cmd::{MetadataArgs, SqlArgs};
use se_common::{clock::MockSystemClock, id::IdGenerator, rand::SeRand};
use se_flight_server::{FlightService, IngestionOptions};
use se_iceberg::testing::test_table_with_schema;
use se_metadata_client::testing::TestMetadataStack;
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    net::TcpListener,
    process::Command,
};
use tokio_util::sync::CancellationToken;
use tonic::service::Routes;
use uuid::Uuid;

#[derive(Parser)]
struct SqlCliWrapper {
    #[command(flatten)]
    args: SqlArgs,
}

#[derive(Parser)]
struct MetadataCliWrapper {
    #[command(flatten)]
    args: MetadataArgs,
}

struct CmdResult {
    code: Option<i32>,
    stdout: String,
    stderr: String,
}

#[tokio::test]
async fn cli_binary_help_version_and_argument_validation() -> Result<(), Box<dyn std::error::Error>>
{
    let version = run_se(&["--version"], &[]).await?;
    let root_help = run_se(&["--help"], &[]).await?;
    let sql_help = run_se(&["sql", "--help"], &[]).await?;
    let dbg_help = run_se(&["dbg-wal", "to-parquet", "--help"], &[]).await?;

    let missing_kv_url =
        run_se(&["metadata", "--secret-store.type", "azure-key-vault"], &[]).await?;
    let zero_workers = run_se(&["worker", "--workers", "0"], &[]).await?;
    let inverted_range = run_se(
        &[
            "dbg-wal",
            "to-parquet",
            "--catalog-id",
            "0195f0c0-0000-7000-8000-000000000001",
            "--table",
            "ns.tbl",
            "--output",
            "out.parquet",
            "--sequence-range",
            "5..2",
        ],
        &[],
    )
    .await?;
    let malformed_range = run_se(
        &[
            "dbg-wal",
            "to-parquet",
            "--catalog-id",
            "0195f0c0-0000-7000-8000-000000000001",
            "--table",
            "ns.tbl",
            "--output",
            "out.parquet",
            "--sequence-range",
            "bad",
        ],
        &[],
    )
    .await?;
    let invalid_table = run_se(
        &[
            "dbg-wal",
            "tail",
            "--catalog-id",
            "0195f0c0-0000-7000-8000-000000000001",
            "--table",
            "ns..tbl",
        ],
        &[],
    )
    .await?;
    let bad_sql_catalog = run_se(&["sql", "--catalog-id", "not-a-uuid", "SELECT 1"], &[]).await?;

    let has_all_subcommands = ["metadata", "flight", "dev", "worker", "dbg-wal", "sql"]
        .into_iter()
        .all(|sub| root_help.stdout.contains(sub));

    insta::assert_yaml_snapshot!(
        vec![
            (
                "version",
                version.code == Some(0),
                version.stdout.starts_with("se "),
            ),
            ("root_help", root_help.code == Some(0), has_all_subcommands),
            (
                "sql_help",
                sql_help.code == Some(0),
                sql_help.stdout.contains("--catalog-id"),
            ),
            (
                "dbg_help",
                dbg_help.code == Some(0),
                dbg_help.stdout.contains("--sequence-range"),
            ),
            (
                "missing_kv_url",
                missing_kv_url.code != Some(0),
                missing_kv_url
                    .stderr
                    .contains("--secret-store.azure-key-vault-url"),
            ),
            (
                "zero_workers",
                zero_workers.code != Some(0),
                zero_workers.stderr.contains("--workers"),
            ),
            (
                "inverted_range",
                inverted_range.code != Some(0),
                inverted_range
                    .stderr
                    .contains("sequence range start must not exceed end"),
            ),
            (
                "malformed_range",
                malformed_range.code != Some(0),
                malformed_range
                    .stderr
                    .contains("sequence range must be START..END"),
            ),
            (
                "invalid_table",
                invalid_table.code != Some(0),
                invalid_table
                    .stderr
                    .contains("table must be a dot-separated namespace and table name"),
            ),
            (
                "bad_sql_catalog",
                bad_sql_catalog.code != Some(0),
                bad_sql_catalog.stderr.contains("InvalidCatalogId"),
            ),
        ],
        @"
    - - version
      - true
      - true
    - - root_help
      - true
      - true
    - - sql_help
      - true
      - true
    - - dbg_help
      - true
      - true
    - - missing_kv_url
      - true
      - true
    - - zero_workers
      - true
      - true
    - - inverted_range
      - true
      - true
    - - malformed_range
      - true
      - true
    - - invalid_table
      - true
      - true
    - - bad_sql_catalog
      - true
      - true
    "
    );

    Ok(())
}

#[tokio::test]
async fn sql_subcommand_executes_queries_against_flight_server_and_handles_cancellation()
-> Result<(), Box<dyn std::error::Error>> {
    let stack = TestMetadataStack::start().await?;
    let schema = Schema::builder()
        .with_fields(vec![
            Arc::new(NestedField::required(
                1,
                "id",
                Type::Primitive(PrimitiveType::Long),
            )),
            Arc::new(NestedField::required(
                2,
                "name",
                Type::Primitive(PrimitiveType::String),
            )),
        ])
        .build()?;
    let ident = TableIdent::from_strs(["analytics", "events"])?;
    let table = test_table_with_schema(
        ident,
        Uuid::from_u128(101),
        schema,
        SortOrder::unsorted_order(),
        FormatVersion::V3,
        HashMap::new(),
        stack.storage_factory.file_io(),
    )?;
    stack.server.put_table(table.clone());

    let arrow_schema = Arc::new(schema_to_arrow_schema(table.metadata().current_schema())?);
    write_parquet_snapshot(
        &stack.catalog,
        &table,
        RecordBatch::try_new(
            arrow_schema,
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec!["first", "second"])),
            ],
        )?,
    )
    .await?;

    let ct = CancellationToken::new();
    let flight_svc = FlightServiceServer::new(FlightService::new(
        stack.metadata_client(),
        stack.storage_factory.clone(),
        stack.store.clone(),
        IngestionOptions::default(),
        stack.rng.clone(),
        stack.system_clock(),
        ct.clone(),
    ));
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let server_url = format!("http://{addr}");
    let router = Routes::new(flight_svc).into_axum_router();
    let server_ct = ct.clone();
    let server_task = tokio::spawn(async move {
        let _ = axum::serve(listener, router)
            .with_graceful_shutdown(server_ct.cancelled_owned())
            .await;
    });

    // 1. Run the compiled `se sql` binary end-to-end against our Flight server.
    let output = run_se(
        &[
            "sql",
            "--catalog-id",
            &stack.catalog_id.to_string(),
            "--server-address",
            &server_url,
            "SELECT id, name FROM analytics.events ORDER BY id",
        ],
        &[],
    )
    .await?;
    assert_eq!(output.code, Some(0), "stderr: {}", output.stderr);
    insta::assert_snapshot!(
        output.stdout.trim(),
        @"
    +----+--------+
    | id | name   |
    +----+--------+
    | 1  | first  |
    | 2  | second |
    +----+--------+
    "
    );

    // 2. Verify `SqlArgs::run` surfaces SQL errors and exits cleanly on a pre-cancelled token.
    let bad_query = SqlCliWrapper::try_parse_from([
        "se-sql",
        "--catalog-id",
        &stack.catalog_id.to_string(),
        "--server-address",
        &server_url,
        "SELECT * FROM analytics.missing_table",
    ])?;
    assert!(bad_query.args.run(CancellationToken::new()).await.is_err());

    let cancelled_ct = CancellationToken::new();
    cancelled_ct.cancel();
    let cancelled_query = SqlCliWrapper::try_parse_from([
        "se-sql",
        "--catalog-id",
        &stack.catalog_id.to_string(),
        "--server-address",
        "http://127.0.0.1:1",
        "SELECT 1",
    ])?;
    cancelled_query.args.run(cancelled_ct).await?;

    ct.cancel();
    let _ = server_task.await;
    stack.close().await?;
    Ok(())
}

#[tokio::test]
async fn flight_worker_dbg_wal_and_metadata_subcommands_run_and_shut_down_hermetically()
-> Result<(), Box<dyn std::error::Error>> {
    let stack = TestMetadataStack::start().await?;
    let ident = TableIdent::from_strs(["analytics", "events"])?;
    let schema = Schema::builder()
        .with_fields(vec![Arc::new(NestedField::required(
            1,
            "id",
            Type::Primitive(PrimitiveType::Long),
        ))])
        .build()?;
    stack
        .create_table(
            ident,
            Uuid::from_u128(303),
            schema,
            SortOrder::unsorted_order(),
            HashMap::new(),
        )
        .await?;

    let meta_router = se_metadata_server::router(stack.metadata.clone(), stack.system_clock());
    let meta_listener = TcpListener::bind("127.0.0.1:0").await?;
    let meta_addr = meta_listener.local_addr()?;
    let meta_url = format!("http://{meta_addr}");
    let meta_ct = CancellationToken::new();
    let meta_ct_srv = meta_ct.clone();
    let meta_task = tokio::spawn(async move {
        let _ = axum::serve(meta_listener, meta_router)
            .with_graceful_shutdown(meta_ct_srv.cancelled_owned())
            .await;
    });

    let offline_s3_env = [
        ("SE_S3_BUCKET", "test-bucket"),
        ("SE_S3_REGION", "us-east-1"),
        ("SE_S3_ACCESS_KEY_ID", "test-key"),
        ("SE_S3_SECRET_ACCESS_KEY", "test-secret"),
        ("SE_S3_ENDPOINT", "http://127.0.0.1:1"),
        ("SE_S3_ALLOW_HTTP", "true"),
    ];

    // 1. Start `se flight` and `se worker` subprocesses, wait for their ready log line, then SIGTERM.
    let flight_exit = run_daemon_until_log_then_sigterm(
        &[
            "flight",
            "--server.address",
            "127.0.0.1:0",
            "--metadata.url",
            &meta_url,
        ],
        &offline_s3_env,
        "Flight server listening",
    )
    .await?;

    let worker_exit = run_daemon_until_log_then_sigterm(
        &[
            "worker",
            "--workers",
            "1",
            "--worker.index-cache-size",
            "0",
            "--metadata.url",
            &meta_url,
        ],
        &offline_s3_env,
        "starting worker",
    )
    .await?;

    // 2. Run `se dbg-wal to-parquet` against the empty resolved table; verifies HTTP resolve + `NoMatchingBatches`.
    let tmp_id = stack.rng.rng().gen_uuid();
    let out_path = std::env::temp_dir().join(format!("se-cli-test-{tmp_id}.parquet"));
    let dbg_out = run_se(
        &[
            "dbg-wal",
            "to-parquet",
            "--metadata.url",
            &meta_url,
            "--catalog-id",
            &stack.catalog_id.to_string(),
            "--table",
            "analytics.events",
            "--output",
            out_path.to_str().ok_or("utf8 temp path")?,
        ],
        &offline_s3_env,
    )
    .await?;
    let _ = std::fs::remove_file(&out_path);

    // 3. Verify `MetadataArgs::run` respects pre-cancellation cleanly after binding an ephemeral listener.
    let pre_cancelled = CancellationToken::new();
    pre_cancelled.cancel();
    let meta_args =
        MetadataCliWrapper::try_parse_from(["se-metadata", "--server.address", "127.0.0.1:0"])?;
    meta_args
        .args
        .run(
            Arc::new(SeRand::new(1)),
            Arc::new(MockSystemClock::with_time(1_000)),
            pre_cancelled,
        )
        .await?;

    insta::assert_yaml_snapshot!(
        (
            flight_exit,
            worker_exit,
            dbg_out.code != Some(0),
            dbg_out.stderr.contains("NoMatchingBatches"),
        ),
        @"
    - 0
    - 0
    - true
    - true
    "
    );

    meta_ct.cancel();
    let _ = meta_task.await;
    stack.close().await?;
    Ok(())
}

async fn run_se(
    args: &[&str],
    envs: &[(&str, &str)],
) -> Result<CmdResult, Box<dyn std::error::Error>> {
    for _ in 0..3 {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_se"));
        cmd.args(args)
            .env("OTEL_SDK_DISABLED", "true")
            .envs(envs.iter().copied());
        let output = tokio::time::timeout(Duration::from_secs(10), cmd.output()).await??;
        let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
        if output.status.code().is_none() && stderr.contains("fastant") {
            continue;
        }
        return Ok(CmdResult {
            code: output.status.code(),
            stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
            stderr,
        });
    }
    Err("subprocess repeatedly aborted during fastant ctor".into())
}

async fn run_daemon_until_log_then_sigterm(
    args: &[&str],
    envs: &[(&str, &str)],
    expected_log: &str,
) -> Result<i32, Box<dyn std::error::Error>> {
    let mut child = Command::new(env!("CARGO_BIN_EXE_se"))
        .args(args)
        .env("OTEL_SDK_DISABLED", "true")
        .env("RUST_LOG", "info")
        .envs(envs.iter().copied())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;

    let pid = child.id().ok_or("missing child PID")?;
    let stdout = child.stdout.take().ok_or("missing piped stdout")?;
    let mut lines = BufReader::new(stdout).lines();

    tokio::time::timeout(Duration::from_secs(10), async {
        while let Some(line) = lines.next_line().await? {
            if line.contains(expected_log) {
                return Ok::<(), std::io::Error>(());
            }
        }
        Err(std::io::Error::other(format!(
            "process exited before emitting {expected_log:?}"
        )))
    })
    .await??;

    let kill_status = Command::new("kill")
        .args(["-TERM", &pid.to_string()])
        .status()
        .await?;
    assert!(kill_status.success(), "kill -TERM failed");

    let status = tokio::time::timeout(Duration::from_secs(10), child.wait()).await??;
    Ok(status.code().unwrap_or(-1))
}

async fn write_parquet_snapshot(
    catalog: &dyn Catalog,
    table: &Table,
    batch: RecordBatch,
) -> Result<Table, Box<dyn std::error::Error>> {
    let path = format!("{}/data/part-0.parquet", table.metadata().location());
    let mut buffer = Vec::new();
    {
        let mut writer =
            AsyncArrowWriter::try_new(&mut buffer, batch.schema(), Some(WriterProperties::new()))?;
        writer.write(&batch).await?;
        writer.close().await?;
    }
    let file_size = buffer.len() as u64;
    table
        .file_io()
        .new_output(&path)?
        .write(buffer.into())
        .await?;

    let data_file = DataFileBuilder::default()
        .content(DataContentType::Data)
        .file_path(path)
        .file_format(DataFileFormat::Parquet)
        .file_size_in_bytes(file_size)
        .record_count(batch.num_rows() as u64)
        .partition_spec_id(table.metadata().default_partition_spec_id())
        .partition(Struct::empty())
        .build()?;

    let mut action = Transaction::new(table)
        .fast_append()
        .set_commit_uuid(Uuid::from_u128(500))
        .add_data_files(vec![data_file])
        .prepare(table)
        .await?;

    Ok(catalog
        .update_table(
            TableCommit::builder()
                .ident(table.identifier().clone())
                .requirements(vec![
                    TableRequirement::UuidMatch {
                        uuid: table.metadata().uuid(),
                    },
                    TableRequirement::RefSnapshotIdMatch {
                        r#ref: MAIN_BRANCH.into(),
                        snapshot_id: table.metadata().current_snapshot_id(),
                    },
                ])
                .updates(action.take_updates())
                .build(),
        )
        .await?)
}

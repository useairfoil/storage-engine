mod common;

use std::collections::HashMap;

use common::MetadataServerHarness;
use iceberg::{TableIdent, spec::FormatVersion};
use se_iceberg::testing::test_table;
use se_metadata::{
    BatchDescriptor, CHECKPOINT_INTERVAL_PROPERTY, CatalogConfig, CatalogConfigUpdate, CatalogId,
    ClaimedTask, MaterializationResult, RestCatalogConfig, RestCatalogUpdate, TablePatch,
    TaskCompletion, TaskFailureCode,
    http::{CatalogPayload, CompleteTaskRequest, ErrorCode, FailTaskRequest},
};
use serde::Serialize;
use serde_json::Value;
use uuid::Uuid;

#[derive(Serialize)]
struct RouteRoundtripSummary {
    create_status: u16,
    warehouse: Option<String>,
    header_before: Option<String>,
    prefix_before: Option<String>,
    patch_status: u16,
    header_after: Option<String>,
    prefix_after: Option<String>,
    resolve_status: u16,
    resolved_uuid_matches: bool,
    wal_first_page: Vec<(u64, String)>,
    wal_after_zero: Vec<(u64, String)>,
    table_patch_status: u16,
    hb_status: u16,
    fail_status: u16,
    debug_is_object: bool,
    status_lifecycle: Option<String>,
    status_health: Option<String>,
    status_ident_name: Option<String>,
    resume_status: u16,
    complete_status: u16,
    delete_table_status: u16,
    delete_catalog_status: u16,
    after_delete_catalog: (u16, ErrorCode),
}

#[tokio::test]
async fn catalog_crud_and_table_wal_task_routes_roundtrip_over_http()
-> Result<(), Box<dyn std::error::Error>> {
    let mut harness = MetadataServerHarness::start_at(10_000).await?;
    let catalog_id = CatalogId::new("0195f0c0-0000-7000-8000-000000000050")?;

    // 1. POST /catalogs -> 201 Created, GET /catalogs/{id} -> 200 OK, PATCH -> 204, DELETE -> 204.
    let create_res = harness
        .raw
        .post(harness.url("/catalogs"))
        .json(&CatalogPayload {
            id: catalog_id.to_string(),
            config: CatalogConfig::Rest(RestCatalogConfig {
                uri: harness.stack.server.uri(),
                warehouse: Some("s3://warehouse".into()),
                properties: HashMap::from([
                    ("header.x-custom".into(), "v1".into()),
                    ("prefix".into(), "init".into()),
                ]),
            }),
        })
        .send()
        .await?;
    let create_status = create_res.status().as_u16();

    let fetched_before: CatalogPayload = harness
        .raw
        .get(harness.url(&format!("/catalogs/{catalog_id}")))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;

    let patch_res = harness
        .raw
        .patch(harness.url(&format!("/catalogs/{catalog_id}")))
        .json(&CatalogConfigUpdate::Rest(RestCatalogUpdate {
            properties: HashMap::from([
                ("header.x-custom".into(), Some("v2".into())),
                ("prefix".into(), None),
            ]),
        }))
        .send()
        .await?;
    let patch_status = patch_res.status().as_u16();

    let fetched_after: CatalogPayload = harness
        .raw
        .get(harness.url(&format!("/catalogs/{catalog_id}")))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;

    // 2. Multi-level `\u{001f}` namespace resolution + WAL append/read + debug/status/patch/task routes.
    let table_uuid = Uuid::from_u128(0x701);
    let nested_ident = TableIdent::from_strs(["analytics", "raw", "events"])?;
    let renamed_ident = TableIdent::from_strs(["analytics", "curated", "events"])?;
    harness.stack.server.put_table(test_table(
        nested_ident.clone(),
        table_uuid,
        FormatVersion::V3,
        HashMap::from([(CHECKPOINT_INTERVAL_PROPERTY.into(), "0".into())]),
    )?);

    let resolve_res = harness
        .raw
        .get(harness.url(&format!(
            "/catalogs/{catalog_id}/tables/analytics%1Fraw/events"
        )))
        .send()
        .await?;
    let resolve_status = resolve_res.status().as_u16();
    let resolved_meta: iceberg::spec::TableMetadata = resolve_res.json().await?;

    harness
        .append_wal(&catalog_id, table_uuid, &nested_ident, "wal/0", 100)
        .await?;
    harness
        .append_wal(&catalog_id, table_uuid, &nested_ident, "wal/1", 200)
        .await?;

    let wal_first_page: Vec<BatchDescriptor> = harness
        .raw
        .get(harness.url(&format!(
            "/catalogs/{catalog_id}/by-uuid/{table_uuid}/wal?max=1"
        )))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let wal_after_zero: Vec<BatchDescriptor> = harness
        .raw
        .get(harness.url(&format!(
            "/catalogs/{catalog_id}/by-uuid/{table_uuid}/wal?sequence=0&max=10"
        )))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;

    // Rename table in mock catalog and PATCH tracked ident over HTTP.
    harness.stack.server.put_table(test_table(
        renamed_ident.clone(),
        table_uuid,
        FormatVersion::V3,
        HashMap::from([(CHECKPOINT_INTERVAL_PROPERTY.into(), "0".into())]),
    )?);
    let table_patch_status = harness
        .raw
        .patch(harness.url(&format!("/catalogs/{catalog_id}/by-uuid/{table_uuid}")))
        .json(&TablePatch {
            table_ident: renamed_ident,
        })
        .send()
        .await?
        .status()
        .as_u16();

    // Claim -> heartbeat -> fail (halt) -> debug/status -> resume -> claim -> complete -> delete table -> delete catalog.
    let claim1 = harness
        .claim_now(Uuid::from_u128(1))
        .await?
        .ok_or("missing claim1")?;
    let hb_status = harness
        .raw
        .post(harness.url("/tasks/heartbeat"))
        .json(&claim1.claim.token)
        .send()
        .await?
        .status()
        .as_u16();
    let fail_status = harness
        .raw
        .post(harness.url("/tasks/fail"))
        .json(&FailTaskRequest {
            token: claim1.claim.token,
            failure: TaskFailureCode::SchemaNotFound,
        })
        .send()
        .await?
        .status()
        .as_u16();

    let debug_halted: Value = harness
        .raw
        .get(harness.url(&format!(
            "/catalogs/{catalog_id}/by-uuid/{table_uuid}/debug"
        )))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let status_halted: Value = harness
        .raw
        .get(harness.url(&format!(
            "/catalogs/{catalog_id}/by-uuid/{table_uuid}/status"
        )))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;

    let resume_status = harness
        .raw
        .post(harness.url(&format!(
            "/catalogs/{catalog_id}/by-uuid/{table_uuid}/resume"
        )))
        .send()
        .await?
        .status()
        .as_u16();

    let claim2 = harness
        .claim_now(Uuid::from_u128(1))
        .await?
        .ok_or("missing claim2")?;
    let ClaimedTask::Materialize {
        range, schema_id, ..
    } = claim2.claim.task
    else {
        return Err("expected materialize".into());
    };
    let complete_status = harness
        .raw
        .post(harness.url("/tasks/complete"))
        .json(&CompleteTaskRequest {
            token: claim2.claim.token,
            completion: TaskCompletion::Materialize(MaterializationResult {
                range,
                schema_id,
                index_delta: None,
                data_files: Vec::new(),
                deletion_vectors: Vec::new(),
            }),
        })
        .send()
        .await?
        .status()
        .as_u16();

    let delete_table_status = harness
        .raw
        .delete(harness.url(&format!("/catalogs/{catalog_id}/by-uuid/{table_uuid}")))
        .send()
        .await?
        .status()
        .as_u16();

    let delete_catalog_status = harness
        .raw
        .delete(harness.url(&format!("/catalogs/{catalog_id}")))
        .send()
        .await?
        .status()
        .as_u16();
    let after_delete_catalog = harness
        .get_error(&format!("/catalogs/{catalog_id}"))
        .await?;

    let CatalogConfig::Rest(cfg_before) = fetched_before.config;
    let CatalogConfig::Rest(cfg_after) = fetched_after.config;

    insta::assert_yaml_snapshot!(
        RouteRoundtripSummary {
            create_status,
            warehouse: cfg_before.warehouse,
            header_before: cfg_before.properties.get("header.x-custom").cloned(),
            prefix_before: cfg_before.properties.get("prefix").cloned(),
            patch_status,
            header_after: cfg_after.properties.get("header.x-custom").cloned(),
            prefix_after: cfg_after.properties.get("prefix").cloned(),
            resolve_status,
            resolved_uuid_matches: resolved_meta.uuid() == table_uuid,
            wal_first_page: wal_first_page
                .into_iter()
                .map(|b| (b.sequence, b.metadata.location))
                .collect(),
            wal_after_zero: wal_after_zero
                .into_iter()
                .map(|b| (b.sequence, b.metadata.location))
                .collect(),
            table_patch_status,
            hb_status,
            fail_status,
            debug_is_object: debug_halted.is_object(),
            status_lifecycle: status_halted["lifecycle"].as_str().map(str::to_owned),
            status_health: status_halted["health"].as_str().map(str::to_owned),
            status_ident_name: status_halted["table_ident"]["name"]
                .as_str()
                .map(str::to_owned),
            resume_status,
            complete_status,
            delete_table_status,
            delete_catalog_status,
            after_delete_catalog,
        },
        @r#"
    create_status: 201
    warehouse: "s3://warehouse"
    header_before: v1
    prefix_before: init
    patch_status: 204
    header_after: v2
    prefix_after: ~
    resolve_status: 200
    resolved_uuid_matches: true
    wal_first_page:
      - - 0
        - wal/0
    wal_after_zero:
      - - 1
        - wal/1
    table_patch_status: 204
    hb_status: 204
    fail_status: 204
    debug_is_object: true
    status_lifecycle: halted
    status_health: failing
    status_ident_name: events
    resume_status: 204
    complete_status: 204
    delete_table_status: 202
    delete_catalog_status: 204
    after_delete_catalog:
      - 404
      - catalog_not_found
    "#
    );

    harness.shutdown().await?;
    Ok(())
}

use se_common::golden::load_and_verify_golden_fixture;
use se_metadata::testing::{build_golden_fixture, decode_golden_fixture};

#[test]
fn v0_4_golden_fixture_decodes_cleanly() -> Result<(), Box<dyn std::error::Error>> {
    let decoded = load_and_verify_golden_fixture(
        env!("CARGO_MANIFEST_DIR"),
        "v0.4.json",
        build_golden_fixture,
        decode_golden_fixture,
    )?;
    insta::assert_yaml_snapshot!(decoded, @r#"
    batch_metadata:
      location: wal/0000000042.batch
      schema_id: -7
      timestamp: "2023-11-14T22:13:20.123456789Z"
      wal_size_bytes: 4096
    catalog_secret_id: 014D2PF2DBSQQZXQ5TK1V58CGG
    data_file_revision:
      path: data/part-0001.parquet
    deletion_vector_revision:
      added_revision: 3
      target_file: data/part-0001.parquet
    format_version:
      version: 2
    materialization_receipt:
      completed_at: "2023-11-14T22:13:20.123456789Z"
      result:
        data_files:
          - column_sizes:
              "1": 8192
              "2": 4096
            format: parquet
            lower_bounds:
              "1":
                - 0
                - 1
            nan_value_counts:
              "1": 0
              "2": 1
            null_value_counts:
              "1": 0
              "2": 5
            num_rows: 1000
            partition:
              "-1": ~
              "1":
                - 1
                - 2
              "2": []
            partition_spec_id: 0
            path: data/part-0001.parquet
            size: 16384
            sort_order_id: -2
            upper_bounds:
              "1":
                - 254
                - 255
            value_counts:
              "1": 1000
              "2": 1000
        deletion_vectors:
          - current:
              cardinality: 3
              file_size: 256
              length: 64
              offset: 16
              puffin_path: dv/0001.puffin
              target_file: data/part-0001.parquet
            previous:
              cardinality: 1
              file_size: 256
              length: 64
              offset: 16
              puffin_path: dv/0000.puffin
              target_file: data/part-0001.parquet
        index_delta: 00000000-0000-0000-0000-000000000006
        range:
          end: 25
          start: 10
        schema_id: -7
      token:
        attempt_id: 00000000-0000-0000-0000-000000000004
        catalog_id: 00000000-0000-0000-0000-000000000001
        table_ident:
          name: events
          namespace:
            - analytics
            - prod
        table_uuid: 00000000-0000-0000-0000-000000000002
        worker_id: 00000000-0000-0000-0000-000000000003
    pending_rebase:
      added_data_files:
        - metadata:
            column_sizes:
              "1": 8192
              "2": 4096
            format: parquet
            lower_bounds:
              "1":
                - 0
                - 1
            nan_value_counts:
              "1": 0
              "2": 1
            null_value_counts:
              "1": 0
              "2": 5
            num_rows: 1000
            partition:
              "-1": ~
              "1":
                - 1
                - 2
              "2": []
            partition_spec_id: 0
            path: data/part-0001.parquet
            size: 16384
            sort_order_id: -2
            upper_bounds:
              "1":
                - 254
                - 255
            value_counts:
              "1": 1000
              "2": 1000
          schema_id: -7
      added_delete_files:
        - cardinality: 3
          file_size: 256
          length: 64
          offset: 16
          puffin_path: dv/0001.puffin
          target_file: data/part-0001.parquet
      base_revision: 3
      base_snapshot_id: 987654321
      id: 00000000-0000-0000-0000-000000000007
      removed_data_files:
        - data/part-0000.parquet
      removed_delete_files:
        - cardinality: 1
          file_size: 256
          length: 64
          offset: 16
          puffin_path: dv/0000.puffin
          target_file: data/part-0001.parquet
      target_schema_id: -7
      target_snapshot_id: 987654322
    prepared_commit:
      requirements:
        - type: assert-table-uuid
          uuid: 00000000-0000-0000-0000-000000000002
        - ref: main
          snapshot-id: 987654321
          type: assert-ref-snapshot-id
      updates:
        - action: set-properties
          updates:
            airfoil.revision: "7"
    receipt_prune_cursor_hex: "00000000000000000000000000000004"
    table_state:
      checkpoint_interval_sec: 15
      desired_revision: 8
      index_rebase_seq: 1
      last_index_delta:
        materialize:
          id: 00000000-0000-0000-0000-000000000006
          range:
            end: 25
            start: 10
      lifecycle:
        ingestion:
          materialization:
            assignment:
              eligible_at: "2023-11-14T22:13:20.123456789Z"
              expires_at: "2023-11-14T22:13:20.123456789Z"
              task:
                epoch: 9
                range:
                  end: 25
                  start: 10
                schema_id: -7
                type: materialize
              token:
                attempt_id: 00000000-0000-0000-0000-000000000004
                catalog_id: 00000000-0000-0000-0000-000000000001
                table_ident:
                  name: events
                  namespace:
                    - analytics
                    - prod
                table_uuid: 00000000-0000-0000-0000-000000000002
                worker_id: 00000000-0000-0000-0000-000000000003
            state: running
          mode: normal
          reconciliation:
            plan:
              base_revision: 3
              base_snapshot_id: 987654321
              id: 00000000-0000-0000-0000-000000000005
              target_revision: 7
            state: prepared
            task:
              eligible_at: "2023-11-14T22:13:20.123456789Z"
              state: waiting
        state: active
        wal_cleanup: ~
      materialized_next: 25
      reconciled_revision: 7
      reconciled_snapshot_id: 987654321
      table_ident:
        name: events
        namespace:
          - analytics
          - prod
    table_state_deleting:
      checkpoint_interval_sec: 15
      desired_revision: 8
      index_rebase_seq: 1
      last_index_delta: ~
      lifecycle:
        state: deleting
        task:
          eligible_at: "2023-11-14T22:13:20.123456789Z"
          state: waiting
      materialized_next: 25
      reconciled_revision: 7
      reconciled_snapshot_id: 987654321
      table_ident:
        name: events
        namespace:
          - analytics
          - prod
    table_state_halted:
      checkpoint_interval_sec: 15
      desired_revision: 8
      index_rebase_seq: 1
      last_index_delta: ~
      lifecycle:
        state: halted
        suspended:
          kind: reconciliation
          plan:
            base_revision: 3
            base_snapshot_id: 987654321
            id: 00000000-0000-0000-0000-000000000005
            target_revision: 7
          prepared: true
        wal_cleanup: ~
      materialized_next: 25
      reconciled_revision: 7
      reconciled_snapshot_id: 987654321
      table_ident:
        name: events
        namespace:
          - analytics
          - prod
    table_state_halted_rebase:
      checkpoint_interval_sec: 15
      desired_revision: 8
      index_rebase_seq: 1
      last_index_delta: ~
      lifecycle:
        state: halted
        suspended:
          kind: rebase
          rebase_id: 00000000-0000-0000-0000-000000000007
        wal_cleanup: ~
      materialized_next: 25
      reconciled_revision: 7
      reconciled_snapshot_id: 987654321
      table_ident:
        name: events
        namespace:
          - analytics
          - prod
    table_state_rebasing:
      checkpoint_interval_sec: 15
      desired_revision: 8
      index_rebase_seq: 1
      last_index_delta:
        rebase:
          applied_through: 25
          id: 00000000-0000-0000-0000-000000000006
          seq: 1
      lifecycle:
        ingestion:
          mode: rebasing
          rebase_id: 00000000-0000-0000-0000-000000000006
          task:
            eligible_at: "2023-11-14T22:13:20.123456789Z"
            state: waiting
        state: active
        wal_cleanup:
          eligible_at: "2023-11-14T22:13:20.123456789Z"
          state: waiting
      materialized_next: 25
      reconciled_revision: 7
      reconciled_snapshot_id: 987654321
      table_ident:
        name: events
        namespace:
          - analytics
          - prod
    targets:
      - catalog_id: 00000000-0000-0000-0000-000000000001
        kind: Materialize
        table_uuid: 00000000-0000-0000-0000-000000000002
      - catalog_id: 00000000-0000-0000-0000-000000000001
        kind: Reconcile
        table_uuid: 00000000-0000-0000-0000-000000000002
      - catalog_id: 00000000-0000-0000-0000-000000000001
        kind: DeleteTable
        table_uuid: 00000000-0000-0000-0000-000000000002
      - catalog_id: 00000000-0000-0000-0000-000000000001
        kind: GarbageCollectWal
        table_uuid: 00000000-0000-0000-0000-000000000002
    task_assignments:
      - eligible_at: "2023-11-14T22:13:20.123456789Z"
        expires_at: "2023-11-14T22:13:20.123456789Z"
        task:
          epoch: 9
          range:
            end: 25
            start: 10
          schema_id: -7
          type: materialize
        token:
          attempt_id: 00000000-0000-0000-0000-000000000004
          catalog_id: 00000000-0000-0000-0000-000000000001
          table_ident:
            name: events
            namespace:
              - analytics
              - prod
          table_uuid: 00000000-0000-0000-0000-000000000002
          worker_id: 00000000-0000-0000-0000-000000000003
      - eligible_at: "2023-11-14T22:13:20.123456789Z"
        expires_at: "2023-11-14T22:13:20.123456789Z"
        task:
          epoch: 9
          rebase_id: 00000000-0000-0000-0000-000000000007
          type: rebase_index
        token:
          attempt_id: 00000000-0000-0000-0000-000000000004
          catalog_id: 00000000-0000-0000-0000-000000000001
          table_ident:
            name: events
            namespace:
              - analytics
              - prod
          table_uuid: 00000000-0000-0000-0000-000000000002
          worker_id: 00000000-0000-0000-0000-000000000003
      - eligible_at: ~
        expires_at: "2023-11-14T22:13:20.123456789Z"
        task:
          has_deletion_vectors: true
          plan:
            base_revision: 3
            base_snapshot_id: 987654321
            id: 00000000-0000-0000-0000-000000000005
            target_revision: 7
          type: reconcile
        token:
          attempt_id: 00000000-0000-0000-0000-000000000004
          catalog_id: 00000000-0000-0000-0000-000000000001
          table_ident:
            name: events
            namespace:
              - analytics
              - prod
          table_uuid: 00000000-0000-0000-0000-000000000002
          worker_id: 00000000-0000-0000-0000-000000000003
      - eligible_at: "2023-11-14T22:13:20.123456789Z"
        expires_at: "2023-11-14T22:13:20.123456789Z"
        task:
          type: delete_table
        token:
          attempt_id: 00000000-0000-0000-0000-000000000004
          catalog_id: 00000000-0000-0000-0000-000000000001
          table_ident:
            name: events
            namespace:
              - analytics
              - prod
          table_uuid: 00000000-0000-0000-0000-000000000002
          worker_id: 00000000-0000-0000-0000-000000000003
      - eligible_at: "2023-11-14T22:13:20.123456789Z"
        expires_at: "2023-11-14T22:13:20.123456789Z"
        task:
          batches:
            - metadata:
                location: wal/0000000042.batch
                schema_id: -7
                timestamp: "2023-11-14T22:13:20.123456789Z"
                wal_size_bytes: 4096
              queued_at: "2023-11-14T22:13:20.123456789Z"
              sequence: 42
          type: garbage_collect_wal
        token:
          attempt_id: 00000000-0000-0000-0000-000000000004
          catalog_id: 00000000-0000-0000-0000-000000000001
          table_ident:
            name: events
            namespace:
              - analytics
              - prod
          table_uuid: 00000000-0000-0000-0000-000000000002
          worker_id: 00000000-0000-0000-0000-000000000003
    task_failures:
      - code: reconciliation_conflict
        consecutive_failures: 3
        failed_at: "2023-11-14T22:13:20.123456789Z"
      - code: table_not_found
        consecutive_failures: 3
        failed_at: "2023-11-14T22:13:20.123456789Z"
      - code: catalog_not_found
        consecutive_failures: 3
        failed_at: "2023-11-14T22:13:20.123456789Z"
      - code: table_uuid_mismatch
        consecutive_failures: 3
        failed_at: "2023-11-14T22:13:20.123456789Z"
      - code: schema_not_found
        consecutive_failures: 3
        failed_at: "2023-11-14T22:13:20.123456789Z"
      - code: unsupported_reconciliation
        consecutive_failures: 3
        failed_at: "2023-11-14T22:13:20.123456789Z"
      - code: catalog_error
        consecutive_failures: 3
        failed_at: "2023-11-14T22:13:20.123456789Z"
      - code: storage_error
        consecutive_failures: 3
        failed_at: "2023-11-14T22:13:20.123456789Z"
      - code: materialization_error
        consecutive_failures: 3
        failed_at: "2023-11-14T22:13:20.123456789Z"
      - code: lease_expired
        consecutive_failures: 3
        failed_at: "2023-11-14T22:13:20.123456789Z"
      - code: internal_error
        consecutive_failures: 3
        failed_at: "2023-11-14T22:13:20.123456789Z"
    versioned_data_files:
      - added_revision: 1
        metadata:
          column_sizes: {}
          format: avro
          lower_bounds: {}
          nan_value_counts: {}
          null_value_counts: {}
          num_rows: 10
          partition: {}
          partition_spec_id: 0
          path: data/part-0001.avro
          size: 1024
          sort_order_id: ~
          upper_bounds: {}
          value_counts: {}
        removed_revision: ~
        schema_id: 1
      - added_revision: 2
        metadata:
          column_sizes: {}
          format: orc
          lower_bounds: {}
          nan_value_counts: {}
          null_value_counts: {}
          num_rows: 20
          partition: {}
          partition_spec_id: 0
          path: data/part-0001.orc
          size: 2048
          sort_order_id: ~
          upper_bounds: {}
          value_counts: {}
        removed_revision: ~
        schema_id: 1
      - added_revision: 7
        metadata:
          column_sizes:
            "1": 8192
            "2": 4096
          format: parquet
          lower_bounds:
            "1":
              - 0
              - 1
          nan_value_counts:
            "1": 0
            "2": 1
          null_value_counts:
            "1": 0
            "2": 5
          num_rows: 1000
          partition:
            "-1": ~
            "1":
              - 1
              - 2
            "2": []
          partition_spec_id: 0
          path: data/part-0001.parquet
          size: 16384
          sort_order_id: -2
          upper_bounds:
            "1":
              - 254
              - 255
          value_counts:
            "1": 1000
            "2": 1000
        removed_revision: 9
        schema_id: -7
      - added_revision: 3
        metadata:
          column_sizes: {}
          format: puffin
          lower_bounds: {}
          nan_value_counts: {}
          null_value_counts: {}
          num_rows: 5
          partition: {}
          partition_spec_id: 0
          path: data/part-0001.puffin
          size: 512
          sort_order_id: ~
          upper_bounds: {}
          value_counts: {}
        removed_revision: ~
        schema_id: 1
    versioned_deletion_vector:
      added_revision: 7
      metadata:
        cardinality: 3
        file_size: 256
        length: 64
        offset: 16
        puffin_path: dv/0001.puffin
        target_file: data/part-0001.parquet
      removed_revision: ~
    wal_cleanup_receipt:
      completed_at: "2023-11-14T22:13:20.123456789Z"
      token:
        attempt_id: 00000000-0000-0000-0000-000000000004
        catalog_id: 00000000-0000-0000-0000-000000000001
        table_ident:
          name: events
          namespace:
            - analytics
            - prod
        table_uuid: 00000000-0000-0000-0000-000000000002
        worker_id: 00000000-0000-0000-0000-000000000003
    wal_deletion:
      metadata:
        location: wal/0000000042.batch
        schema_id: -7
        timestamp: "2023-11-14T22:13:20.123456789Z"
        wal_size_bytes: 4096
      queued_at: "2023-11-14T22:13:20.123456789Z"
      sequence: 42
    wal_state:
      last_worker_id: 00000000-0000-0000-0000-000000000003
      materializer_epoch: 9
      next_sequence: 43
      pending_batches: 18
      pending_bytes: 73728
      pending_deletion_batches: 1
      pending_deletion_bytes: 4096
    "#);
    Ok(())
}

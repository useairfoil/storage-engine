mod common;

#[test]
fn v0_4_golden_fixture_decodes_cleanly() -> Result<(), Box<dyn std::error::Error>> {
    let decoded = common::load_and_verify_golden_fixture("v0.4.json")?;
    insta::assert_yaml_snapshot!(decoded, @r#"
    epoch:
      epoch: 9
    format_version:
      version: 1
    prepared_delta:
      identifiers:
        - - 1
          - long
        - - 2
          - string
      result:
        data_files:
          - column_sizes: {}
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
          - column_sizes: {}
            format: orc
            lower_bounds: {}
            nan_value_counts: {}
            null_value_counts: {}
            num_rows: 10
            partition: {}
            partition_spec_id: 0
            path: data/part-0001.orc
            size: 1024
            sort_order_id: ~
            upper_bounds: {}
            value_counts: {}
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
          - column_sizes: {}
            format: puffin
            lower_bounds: {}
            nan_value_counts: {}
            null_value_counts: {}
            num_rows: 10
            partition: {}
            partition_spec_id: 0
            path: data/part-0001.puffin
            size: 1024
            sort_order_id: ~
            upper_bounds: {}
            value_counts: {}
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
      rows:
        - - - 1
            - 0
            - 0
            - 0
            - 0
            - 0
            - 0
            - 0
            - 42
          - file: data/part-0001.parquet
            row: 42
      vectors:
        - bitmap:
            - 58
            - 48
            - 0
            - 0
            - 1
            - 0
            - 0
            - 0
          metadata:
            cardinality: 3
            file_size: 256
            length: 64
            offset: 16
            puffin_path: dv/0001.puffin
            target_file: data/part-0001.parquet
    prepared_rebase_delta:
      applied_through: 25
      expected_rebase_seq: 1
      removed_vectors:
        - data/part-0000.parquet
      result:
        deletion_vectors:
          - current:
              cardinality: 3
              file_size: 256
              length: 64
              offset: 16
              puffin_path: dv/0001.puffin
              target_file: data/part-0001.parquet
            previous: ~
        index_delta: 00000000-0000-0000-0000-000000000007
        rebase_id: 00000000-0000-0000-0000-000000000005
      rows:
        - - - 1
            - 0
            - 0
            - 0
            - 0
            - 0
            - 0
            - 0
            - 42
          - file: data/part-0001.parquet
            row: 42
      vectors:
        - bitmap:
            - 58
            - 48
            - 0
            - 0
            - 1
            - 0
            - 0
            - 0
          metadata:
            cardinality: 3
            file_size: 256
            length: 64
            offset: 16
            puffin_path: dv/0001.puffin
            target_file: data/part-0001.parquet
    row_location:
      file: data/part-0001.parquet
      row: 42
    state:
      applied_through: 25
      identifiers:
        - - 1
          - long
        - - 2
          - string
      rebase_seq: 2
    vector_state:
      bitmap:
        - 58
        - 48
        - 0
        - 0
        - 1
        - 0
        - 0
        - 0
      metadata:
        cardinality: 3
        file_size: 256
        length: 64
        offset: 16
        puffin_path: dv/0001.puffin
        target_file: data/part-0001.parquet
    "#);
    Ok(())
}

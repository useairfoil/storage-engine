# Airfoil Storage Engine

> Streaming storage engine for Apache Iceberg.

The Airfoil Storage Engine is a streaming storage engine for Apache Iceberg.
Ingest high-volume data concurrently while keeping Iceberg's tables up-to-date with latency measured in seconds.

The Airfoil Storage Engine supports two write modes, configurable by table:

 - append: every write adds data to the table.
 - upsert: row values are merged so that only the latest value is stored, with no duplicates.

A table is in upsert mode if it has one or more identifier field IDs. Changing a table type is not supported.

This engine exists for one specific use case: turning Iceberg tables into the single source of truth for both analytics and operations.
To achieve this, we need an engine that:

1. handles a large number of tables and data sources,
2. publishes data to Iceberg with the lowest latency possible, and
3. supports deduplicating rows by primary key to keep queries and aggregations as simple as possible.

## Features

**Streaming ingestion**

Data is streamed into the engine using the Arrow Flight protocol for maximum efficiency.
Table data is buffered into batches and periodically committed to object storage (e.g. every 1 second), only after this writes are acknowledged back to the client.

**Async ingestion, materialization and publishing**

Ingestion, materialization and publishing to Apache Iceberg run async and concurrently. The engine never leaves the catalog in an inconsistent state.

**Data validation**

All writes are validated against the current table's schema.

**Multi tenant**

Manage multiple Iceberg catalogs with a single storage engine cluster. Data from different catalogs is never mixed together.

**Operationally simple**

There is no stateful dependency other than object storage and a secret store. All components are stateless and can serve any tenant.

**Apache Iceberg v3**

Support positional deletes with deletion vectors, semi structured data, and row lineage. This engine is ready for Iceberg v4.

**Rust + Arrow + DataFusion (RAD) stack**

The Airfoil Storage Engine builds on a solid foundation.

**Open Source: Apache 2.0 license**

You can run it locally or in your cloud without any vendor lock-in.

## Roadmap

**CDC ingestion**

Stream changes from databases such as PostgreSQL with a Debezium-like protocol on top of Arrow Flight.

**Table compaction & snapshot expiration**

Merge and delete files when needed, not on a schedule. Streaming ingestion creates many manifest and snapshot files, the engine's job is to expire them.

## Architecture

The Airfoil Storage Engine has three components: metadata, ingestion, and workers.

**Metadata**

Tracks catalogs, tables and their state.
This service is responsible for accepting new committed WAL files, scheduling table operations such as materialization and publishing, and handling cleanup.

The metadata state is stored in a SlateDB database on object storage. Catalogs configuration is stored in an external secret store.

Because there can be only one writer per SlateDB instance, scaling this service up or down requires splitting or merging the SlateDB key-space.

**Ingestion**

This service accepts incoming Arrow Flight requests to ingest data.
Batches are validated against the current table's schema (from the Iceberg metadata), written to object storage, and finally committed to the metadata service.
The write is acknowledged to the client only after all these steps succeeded.

This service is completely stateless, there can be multiple instances accepting concurrent writes for the same table.

**Worker**

If the metadata service is the brain, workers are the muscles (sorry for the AI-ism).
They continuously poll the metadata server for task assignments and execute them:

 - materialize data from WAL to Parquet files and deletion vectors (DV) inside Puffin files.
 - publish changes to the Iceberg table by reconciling the engine's metadata with the catalog.
 - compact tables to merge small files into fewer, larger files.
 - delete old snapshots to avoid metadata bloat.

Materialization deduplicates rows in tables by updating the table's DVs.
To achieve this, the engine stores a map of primary keys to location into a table-scoped SlateDB database.
Workers can be pinned to specific tables and catalogs to achieve more predictable throughput in multi-tenant deployments.

## Limitations

 - Changing identity and partition columns is not supported. This requires a full table rewrite.
 - Not all types of schema changes are supported.
 - Iceberg publishing frequency is often determined by the catalog, not the engine. Many hosted Iceberg REST catalogs performance is not good enough for committing data more frequently than every 5 seconds.
 - For now, only Iceberg REST catalogs are supported. We are working on testing with as many catalogs as possible.
 - For append tables, ordering is not guaranteed.

## License

Copyright 2026 GNC Labs Limited

Licensed under the Apache License, Version 2.0 (the "License"); you may not use
this file except in compliance with the License. You may obtain a copy of the
License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software distributed
under the License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR
CONDITIONS OF ANY KIND, either express or implied. See the License for the
specific language governing permissions and limitations under the License.

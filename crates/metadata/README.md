# Metadata

## Storage

### Key encoding

Every key starts with a scope byte. Global records use scope `0x00`:

```text
| scope: u8 = 0x00 | GlobalRecordType: u8 | fields |
```

Table records use scope `0x01`, with the table identity before the record type:

```text
| scope: u8 = 0x01 | catalog_id: UUID | table_uuid: UUID | TableRecordType: u8 | suffix |
```

Fields are concatenated without padding. Numeric key fields use big-endian encoding so lexicographic ordering matches numeric ordering.

File paths use OpenData's `TerminatedBytes` encoding over their UTF-8 bytes:

| Raw byte | Encoded bytes |
| -------- | ------------- |
| `0x00`   | `0x01 0x01`   |
| `0x01`   | `0x01 0x02`   |
| rest     | unchanged     |

An unescaped `0x00` terminates the field. This preserves byte ordering and keeps neighboring paths distinct.
Fixed-length bytes, such as UUIDs, occupy their raw bytes.

The table prefix ends at `table_uuid`, so all record families for a table are contiguous.
A single prefix scan reads all of a table's records; appending a `TableRecordType` restricts the scan to one family.
This prepares the layout for future table-level splitting, but does not create separate databases or SlateDB segments.

The following tables list fields **after** each layout's record type.
Here `+` means concatenation, and `Table` is shorthand for:

```text
Table = catalog_id: UUID + table_uuid: UUID
```

`GlobalRecordType` (append-only; never renumber or reuse IDs):

| ID     | Record            | Key fields                                              | Value                |
| ------ | ----------------- | ------------------------------------------------------- | -------------------- |
| `0x00` | Format version    | none                                                    | `FormatVersionValue` |
| `0x01` | Catalog           | `catalog_id: UUID`                                      | `CatalogValue`       |
| `0x02` | Ready work        | `sortable_seconds: u64 + nanos: u32 + Table + kind: u8` | `Target`             |
| `0x03` | Worker assignment | `worker_id: UUID`                                       | `TaskAssignment`     |

`TableRecordType` (append-only; never renumber or reuse IDs):

| ID     | Record                  | Key suffix                                           | Value                     |
| ------ | ----------------------- | ---------------------------------------------------- | ------------------------- |
| `0x01` | WAL state               | none                                                 | `WalStateValue`           |
| `0x02` | WAL batch               | `sequence: u64`                                      | `BatchMetadata`           |
| `0x03` | Table state             | none                                                 | `TableState`              |
| `0x04` | Data file               | `path: TerminatedBytes`                              | `VersionedDataFile`       |
| `0x05` | Deletion-vector history | `target_file: TerminatedBytes + added_revision: u64` | `VersionedDeletionVector` |
| `0x06` | Current deletion vector | `target_file: TerminatedBytes`                       | `VersionedDeletionVector` |
| `0x07` | Prepared commit         | none                                                 | `PreparedCommit`          |
| `0x08` | _Removed_               | —                                                    | _(was `IndexDelta`)_      |
| `0x09` | Materialization receipt | `attempt_id: UUID`                                   | `MaterializationReceipt`  |
| `0x0a` | WAL deletion            | `sequence: u64`                                      | `WalDeletion`             |
| `0x0b` | WAL cleanup receipt     | `attempt_id: UUID`                                   | `WalCleanupReceipt`       |
| `0x0c` | Receipt prune cursor    | `TableRecordType: u8`                                | `ReceiptPruneCursorValue` |
| `0x0d` | Task failure            | `TaskKind: u8`                                       | `PersistedTaskFailure`    |
| `0x0e` | Pending rebase          | none                                                 | `PendingRebase`           |
| `0x0f` | _Removed_               | —                                                    | _(was `IndexRebaseDelta`)_ |
| `0x10` | Data-file revision       | `revision: u64 + path: TerminatedBytes`                              | `DataFileRevisionValue`       |
| `0x11` | Deletion-vector revision | `revision: u64 + target_file: TerminatedBytes + added_revision: u64` | `DeletionVectorRevisionValue` |

Ready-work timestamps use signed Unix seconds with the sign bit flipped, then encoded as big-endian u64, followed by big-endian nanoseconds.
This orders times before and after the Unix epoch correctly.
Task-kind key tags are `0 = Materialize`, `1 = Reconcile`, `2 = DeleteTable`, and `3 = GarbageCollectWal` (append-only).

### Format versioning

On open (`Metadata::new` / `Metadata::from_db`), the store checks the global `FormatVersion` key (`0x00 0x00`) to ensure the database version and the engine version are compatible.

### Value encoding

Values are encoded as protobufs using dedicated persistence schemas:

- **Schema evolution:** Fields are identified by numeric tags. Additive changes (adding optional/defaulted fields or deprecating old ones) are backward-compatible without bumping `FORMAT_VERSION`. Never reuse removed tag numbers or change the wire type of an existing tag.
- **Explicit presence:** Scalar fields whose default is non-zero or distinct from `0` (such as `TableState::checkpoint_interval_sec`) use `optional` fields.
- **Identifiers & timestamps:** `Uuid`, `Ulid`, and `CatalogId` are stored as raw 16-byte `bytes` fields. Timestamps use a `Timestamp` message (`seconds: sint64`, `nanos: uint32`).
- **Enums & tagged variants:** Persisted enums reserve `0` as `Unspecified` so unset or unknown values are rejected on decode. Tagged enums (`Task`, `LifecycleState`, `IngestionState`, `ReconciliationState`, `SuspendedWork`, `ScheduledTask`, `AcceptedIndexDelta`) use protobuf `oneof`s where each variant has its own message wrapper.
- **Maps:** `BTreeMap` fields use `prost`'s `btree_map` encoding for deterministic output.

### Backward-compatibility fixtures

Golden fixtures live under `tests/fixtures/` (one file per release, starting with `v0.4.json`) and are verified by `tests/golden_v*.rs`.
When cutting a new release, generate a new file with:

```bash
GOLDEN_VERSION=v0.5 cargo test -p se-metadata --test golden generate_golden_fixture -- --ignored
```

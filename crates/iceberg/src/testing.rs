//! Controllable in-process Iceberg REST catalog for tests.

use std::{
    collections::{BTreeSet, HashMap, VecDeque},
    net::SocketAddr,
    sync::{Arc, Mutex, MutexGuard},
};

use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use iceberg::{
    Catalog, ErrorKind, NamespaceIdent, TableCommit, TableIdent, TableRequirement, TableUpdate,
    io::{FileIO, FileIOBuilder, MemoryStorageFactory, Storage, StorageConfig, StorageFactory},
    puffin::{DELETION_VECTOR_V1, PuffinReader},
    spec::{
        DataContentType, DataFile, FormatVersion, MAIN_BRANCH, ManifestListWriter,
        ManifestWriterBuilder, NestedField, Operation, PrimitiveType, Schema, Snapshot,
        SnapshotReference, SnapshotRetention, SortOrder, Summary, TableMetadataBuilder, Type,
        UnboundPartitionSpec,
    },
    table::Table,
};
use roaring::RoaringTreemap;
use se_common::{id::IdGenerator, rand::SeRand};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

const NAMESPACE_SEPARATOR: char = '\x1f';
const DV_MAGIC: [u8; 4] = [0xd1, 0xd3, 0x39, 0x64];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitFault {
    FailBeforeApply,
    ApplyThenFail,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecordedRequest {
    Config {
        prefix: Option<String>,
    },
    OAuthToken {
        prefix: Option<String>,
    },
    ListNamespaces {
        prefix: Option<String>,
        parent: Option<NamespaceIdent>,
    },
    ListTables {
        prefix: Option<String>,
        namespace: NamespaceIdent,
    },
    LoadTable {
        prefix: Option<String>,
        ident: TableIdent,
    },
    CommitTable {
        prefix: Option<String>,
        ident: TableIdent,
        applied: bool,
    },
}

pub struct MockRestCatalog {
    addr: SocketAddr,
    state: Arc<MockCatalogState>,
    handle: tokio::task::JoinHandle<()>,
}

#[derive(Debug, Clone)]
pub struct SharedMemoryStorageFactory {
    storage: Arc<dyn Storage>,
}

#[derive(Default)]
struct MockCatalogState {
    inner: Mutex<InnerState>,
}

#[derive(Default)]
struct InnerState {
    namespaces: BTreeSet<Vec<String>>,
    tables: HashMap<TableIdent, Table>,
    required_header: Option<(String, String)>,
    config_defaults: HashMap<String, String>,
    config_overrides: HashMap<String, String>,
    commit_faults: VecDeque<CommitFault>,
    requests: Vec<RecordedRequest>,
    commits: usize,
}

#[derive(Deserialize)]
struct ListNamespacesQuery {
    parent: Option<String>,
}

#[derive(Deserialize)]
struct CommitRequest {
    requirements: Vec<TableRequirement>,
    updates: Vec<TableUpdate>,
}

/// Builds a minimal in-memory Iceberg table for catalog tests.
pub fn test_table(
    ident: TableIdent,
    uuid: Uuid,
    format_version: FormatVersion,
    properties: HashMap<String, String>,
) -> iceberg::Result<Table> {
    let schema = Schema::builder()
        .with_fields(vec![Arc::new(NestedField::required(
            1,
            "value",
            Type::Primitive(PrimitiveType::String),
        ))])
        .build()?;

    test_table_with_schema(
        ident,
        uuid,
        schema,
        SortOrder::unsorted_order(),
        format_version,
        properties,
        FileIO::new_with_memory(),
    )
}

/// Builds an in-memory Iceberg table with custom schema, sort order, and FileIO.
pub fn test_table_with_schema(
    ident: TableIdent,
    uuid: Uuid,
    schema: Schema,
    sort_order: SortOrder,
    format_version: FormatVersion,
    properties: HashMap<String, String>,
    file_io: FileIO,
) -> iceberg::Result<Table> {
    let location = format!("memory://{}", ident.name);
    let metadata_location = format!("{location}/metadata/00000-{uuid}.metadata.json");
    let metadata = with_last_updated_ms(
        &TableMetadataBuilder::new(
            schema,
            UnboundPartitionSpec::default(),
            sort_order,
            location,
            format_version,
            properties,
        )?
        .assign_uuid(uuid)
        .build()?
        .metadata,
        0,
    )?;

    Table::builder()
        .runtime(iceberg::Runtime::try_current()?)
        .identifier(ident)
        .metadata(metadata)
        .metadata_location(metadata_location)
        .file_io(file_io)
        .build()
}

/// Rewrites `last-updated-ms` on an Iceberg `TableMetadata` instance for deterministic tests.
pub fn with_last_updated_ms(
    metadata: &iceberg::spec::TableMetadata,
    last_updated_ms: i64,
) -> iceberg::Result<iceberg::spec::TableMetadata> {
    let mut value = serde_json::to_value(metadata).map_err(|err| {
        iceberg::Error::new(ErrorKind::DataInvalid, "failed to serialize table metadata")
            .with_source(err)
    })?;
    if let Some(obj) = value.as_object_mut() {
        obj.insert("last-updated-ms".to_owned(), json!(last_updated_ms));
    }
    serde_json::from_value(value).map_err(|err| {
        iceberg::Error::new(
            ErrorKind::DataInvalid,
            "failed to deserialize table metadata",
        )
        .with_source(err)
    })
}

/// Loads all live data files and delete files from a table's current snapshot.
pub async fn live_manifest_files(table: &Table) -> iceberg::Result<(Vec<DataFile>, Vec<DataFile>)> {
    let snapshot = table.metadata().current_snapshot().ok_or_else(|| {
        iceberg::Error::new(ErrorKind::DataInvalid, "table has no current snapshot")
    })?;
    let list = table.manifest_list_reader(snapshot).load().await?;
    let mut data = Vec::new();
    let mut deletes = Vec::new();

    for manifest in list.entries() {
        let entries = manifest.load_manifest(table.file_io()).await?;
        for entry in entries.entries().iter().filter(|e| e.is_alive()) {
            let file = entry.data_file().clone();
            if file.content_type() == DataContentType::Data {
                data.push(file);
            } else {
                deletes.push(file);
            }
        }
    }

    Ok((data, deletes))
}

/// Reads and validates a Puffin v3 deletion vector including size, magic, CRC32, and cardinality.
pub async fn read_and_verify_dv(table: &Table, dv: &DataFile) -> iceberg::Result<RoaringTreemap> {
    let expected_target = dv.referenced_data_file().ok_or_else(|| {
        iceberg::Error::new(
            ErrorKind::DataInvalid,
            "deletion vector missing referenced_data_file",
        )
    })?;
    let input = table.file_io().new_input(dv.file_path())?;
    let actual_size = input.metadata().await?.size;
    if actual_size != dv.file_size_in_bytes() {
        return Err(iceberg::Error::new(
            ErrorKind::DataInvalid,
            format!(
                "Puffin file size mismatch for {}: actual={actual_size}, manifest={}",
                dv.file_path(),
                dv.file_size_in_bytes()
            ),
        ));
    }

    let reader = PuffinReader::new(input);
    let meta = reader.file_metadata().await?;
    let blob_meta = meta
        .blobs()
        .iter()
        .find(|b| {
            b.blob_type() == DELETION_VECTOR_V1
                && i64::try_from(b.offset()).ok() == dv.content_offset()
        })
        .ok_or_else(|| {
            iceberg::Error::new(
                ErrorKind::DataInvalid,
                "matching deletion-vector-v1 blob not found in Puffin file",
            )
        })?;

    if i64::try_from(blob_meta.length()).ok() != dv.content_size_in_bytes()
        || blob_meta
            .properties()
            .get("referenced-data-file")
            .map(String::as_str)
            != Some(expected_target.as_str())
        || blob_meta
            .properties()
            .get("cardinality")
            .map(String::as_str)
            != Some(dv.record_count().to_string().as_str())
    {
        return Err(iceberg::Error::new(
            ErrorKind::DataInvalid,
            "Puffin deletion vector blob metadata mismatch",
        ));
    }

    let blob = reader.blob(blob_meta).await?;
    let data = blob.data();
    if data.len() < 12 {
        return Err(iceberg::Error::new(
            ErrorKind::DataInvalid,
            "deletion vector blob too short",
        ));
    }

    // PANIC: `data.len() >= 12` guarantees a 4-byte length prefix and 4-byte CRC32 trailer.
    let declared_len = u32::from_be_bytes(data[0..4].try_into().unwrap()) as usize;
    if declared_len != data.len() - 8 || data[4..8] != DV_MAGIC {
        return Err(iceberg::Error::new(
            ErrorKind::DataInvalid,
            "invalid deletion vector length prefix or magic bytes",
        ));
    }

    let payload = &data[4..data.len() - 4];
    // PANIC: `data.len() >= 12` guarantees a 4-byte trailing CRC32 slice.
    let stored_crc = u32::from_be_bytes(data[data.len() - 4..].try_into().unwrap());
    if stored_crc != crc32fast::hash(payload) {
        return Err(iceberg::Error::new(
            ErrorKind::DataInvalid,
            "deletion vector CRC32 checksum mismatch",
        ));
    }

    let bitmap = RoaringTreemap::deserialize_from(&data[8..data.len() - 4])
        .map_err(|err| iceberg::Error::new(ErrorKind::DataInvalid, err.to_string()))?;
    if bitmap.len() != dv.record_count() {
        return Err(iceberg::Error::new(
            ErrorKind::DataInvalid,
            format!(
                "deletion vector cardinality mismatch: bitmap={}, manifest={}",
                bitmap.len(),
                dv.record_count()
            ),
        ));
    }

    Ok(bitmap)
}

/// Commits an external Iceberg v3 `Operation::Replace` snapshot containing the supplied live files.
pub async fn commit_external_replace(
    catalog: &impl Catalog,
    table: &Table,
    live_data: Vec<DataFile>,
    live_deletes: Vec<DataFile>,
    rng: Arc<SeRand>,
) -> iceberg::Result<()> {
    let metadata = table.metadata();
    let token = rng.rng().gen_uuid();
    // PANIC: UUID bytes always have length 16, so the first 8 bytes fit `[u8; 8]`.
    let snapshot_id = i64::from_be_bytes(token.as_bytes()[..8].try_into().unwrap()) & i64::MAX;
    let sequence = metadata.next_sequence_number();
    let root = format!(
        "{}/metadata/{token}",
        metadata.location().trim_end_matches('/')
    );
    let mut manifests = Vec::new();

    for (files, is_deletes) in [(live_data, false), (live_deletes, true)] {
        if files.is_empty() {
            continue;
        }
        let builder = ManifestWriterBuilder::new(
            table
                .file_io()
                .new_output(format!("{root}-{}.avro", manifests.len()))?,
            Some(snapshot_id),
            metadata.current_schema().clone(),
            metadata.default_partition_spec().as_ref().clone(),
        );
        let mut writer = if is_deletes {
            builder.build_v3_deletes()
        } else {
            builder.build_v3_data()
        };
        for file in files {
            writer.add_file(file, sequence)?;
        }
        manifests.push(writer.write_manifest_file().await?);
    }

    let manifest_list = format!("{root}-list.avro");
    let mut list_writer = ManifestListWriter::v3(
        table.file_io().new_output(&manifest_list)?.writer().await?,
        snapshot_id,
        metadata.current_snapshot_id(),
        sequence,
        Some(metadata.next_row_id()),
    );
    list_writer.add_manifests(manifests.into_iter())?;
    let assigned_rows = list_writer
        .next_row_id()
        .ok_or_else(|| iceberg::Error::new(ErrorKind::DataInvalid, "missing row ids"))?
        - metadata.next_row_id();
    list_writer.close().await?;

    let snapshot = Snapshot::builder()
        .with_snapshot_id(snapshot_id)
        .with_parent_snapshot_id(metadata.current_snapshot_id())
        .with_sequence_number(sequence)
        .with_schema_id(metadata.current_schema_id())
        .with_manifest_list(manifest_list)
        .with_timestamp_ms(metadata.last_updated_ms() + 1)
        .with_row_range(metadata.next_row_id(), assigned_rows)
        .with_summary(Summary {
            operation: Operation::Replace,
            additional_properties: HashMap::new(),
        })
        .build();

    catalog
        .update_table(
            TableCommit::builder()
                .ident(table.identifier().clone())
                .requirements(vec![
                    TableRequirement::UuidMatch {
                        uuid: metadata.uuid(),
                    },
                    TableRequirement::RefSnapshotIdMatch {
                        r#ref: MAIN_BRANCH.into(),
                        snapshot_id: metadata.current_snapshot_id(),
                    },
                ])
                .updates(vec![
                    TableUpdate::AddSnapshot { snapshot },
                    TableUpdate::SetSnapshotRef {
                        ref_name: MAIN_BRANCH.into(),
                        reference: SnapshotReference::new(
                            snapshot_id,
                            SnapshotRetention::branch(None, None, None),
                        ),
                    },
                ])
                .build(),
        )
        .await?;

    Ok(())
}

impl MockRestCatalog {
    /// Starts a mock Iceberg REST catalog bound to an ephemeral loopback port.
    pub async fn start() -> std::io::Result<Self> {
        let state = Arc::new(MockCatalogState::default());
        let router = Router::new()
            .route("/v1/oauth/tokens", post(oauth_token))
            .route("/{prefix}/v1/oauth/tokens", post(prefixed_oauth_token))
            .route("/v1/config", get(config))
            .route("/{prefix}/v1/config", get(prefixed_config))
            .route("/v1/namespaces", get(list_namespaces))
            .route("/{prefix}/v1/namespaces", get(prefixed_list_namespaces))
            .route("/v1/namespaces/{namespace}/tables", get(list_tables))
            .route(
                "/{prefix}/v1/namespaces/{namespace}/tables",
                get(prefixed_list_tables),
            )
            .route(
                "/v1/namespaces/{namespace}/tables/{table}",
                get(load_table).post(commit_table),
            )
            .route(
                "/{prefix}/v1/namespaces/{namespace}/tables/{table}",
                get(prefixed_load_table).post(prefixed_commit_table),
            )
            .with_state(state.clone());

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });

        Ok(Self {
            addr,
            state,
            handle,
        })
    }

    /// Returns the base HTTP URI of the mock catalog.
    pub fn uri(&self) -> String {
        format!("http://{}", self.addr)
    }

    /// Returns the HTTP URI of the mock catalog scoped to a prefix.
    pub fn uri_with_prefix(&self, prefix: &str) -> String {
        format!("http://{}/{prefix}", self.addr)
    }

    /// Registers a namespace and all of its ancestor namespaces.
    pub fn add_namespace(&self, namespace: &NamespaceIdent) {
        self.state.lock().register_namespace(namespace);
    }

    /// Inserts or replaces a table and registers its namespace hierarchy.
    pub fn put_table(&self, table: Table) {
        let mut inner = self.state.lock();
        inner.register_namespace(table.identifier().namespace());
        inner.tables.insert(table.identifier().clone(), table);
    }

    /// Removes and returns a table by identifier if present.
    pub fn remove_table(&self, ident: &TableIdent) -> Option<Table> {
        self.state.lock().tables.remove(ident)
    }

    /// Returns a clone of the current table state if present.
    pub fn table(&self, ident: &TableIdent) -> Option<Table> {
        self.state.lock().tables.get(ident).cloned()
    }

    /// Requires a specific HTTP header and value on catalog requests.
    pub fn require_header(&self, name: impl Into<String>, value: impl Into<String>) {
        self.state.lock().required_header = Some((name.into(), value.into()));
    }

    /// Clears any required HTTP header check.
    pub fn clear_required_header(&self) {
        self.state.lock().required_header = None;
    }

    /// Sets the default properties returned by `/v1/config`.
    pub fn set_config_defaults(&self, defaults: HashMap<String, String>) {
        self.state.lock().config_defaults = defaults;
    }

    /// Sets the override properties returned by `/v1/config`.
    pub fn set_config_overrides(&self, overrides: HashMap<String, String>) {
        self.state.lock().config_overrides = overrides;
    }

    /// Enqueues a fault to trigger on the next table commit request.
    pub fn fail_next_commit(&self, fault: CommitFault) {
        self.state.lock().commit_faults.push_back(fault);
    }

    /// Clears any queued commit faults.
    pub fn clear_commit_faults(&self) {
        self.state.lock().commit_faults.clear();
    }

    /// Returns all requests recorded by the mock catalog in arrival order.
    pub fn requests(&self) -> Vec<RecordedRequest> {
        self.state.lock().requests.clone()
    }

    /// Clears the recorded request log.
    pub fn clear_requests(&self) {
        self.state.lock().requests.clear();
    }

    /// Returns the number of `/v1/config` requests received.
    pub fn config_probes(&self) -> usize {
        self.state
            .lock()
            .requests
            .iter()
            .filter(|request| matches!(request, RecordedRequest::Config { .. }))
            .count()
    }

    /// Returns the number of table commits successfully applied on the server.
    pub fn commit_count(&self) -> usize {
        self.state.lock().commits
    }
}

impl Drop for MockRestCatalog {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

impl SharedMemoryStorageFactory {
    /// Creates a new storage factory backed by a single shared in-memory storage instance.
    pub fn new() -> iceberg::Result<Arc<Self>> {
        let storage = MemoryStorageFactory.build(&StorageConfig::default())?;
        Ok(Arc::new(Self { storage }))
    }

    /// Builds a `FileIO` backed by this shared in-memory storage.
    pub fn file_io(self: &Arc<Self>) -> FileIO {
        FileIOBuilder::new(self.clone()).build()
    }
}

impl Serialize for SharedMemoryStorageFactory {
    fn serialize<S: serde::Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
        Err(serde::ser::Error::custom(
            "SharedMemoryStorageFactory is not serializable",
        ))
    }
}

impl<'de> Deserialize<'de> for SharedMemoryStorageFactory {
    fn deserialize<D: serde::Deserializer<'de>>(_: D) -> Result<Self, D::Error> {
        Err(serde::de::Error::custom(
            "SharedMemoryStorageFactory is not deserializable",
        ))
    }
}

#[typetag::serde(name = "se.iceberg.testing.shared_memory_storage_factory")]
impl StorageFactory for SharedMemoryStorageFactory {
    fn build(&self, _: &StorageConfig) -> iceberg::Result<Arc<dyn Storage>> {
        Ok(self.storage.clone())
    }
}

impl MockCatalogState {
    fn lock(&self) -> MutexGuard<'_, InnerState> {
        // PANIC: MockCatalogState mutex is only poisoned if a test handler panics.
        self.inner.lock().unwrap()
    }
}

impl InnerState {
    fn register_namespace(&mut self, namespace: &NamespaceIdent) {
        let levels = namespace.as_ref();

        for len in 1..=levels.len() {
            self.namespaces.insert(levels[..len].to_vec());
        }
    }

    fn check_headers(&self, headers: &HeaderMap) -> Option<Response> {
        let (name, expected) = self.required_header.as_ref()?;
        let actual = headers
            .get(name.as_str())
            .and_then(|value| value.to_str().ok());

        if actual != Some(expected.as_str()) {
            return Some(error_response(
                StatusCode::UNAUTHORIZED,
                "NotAuthorizedException",
                "invalid credentials",
            ));
        }

        None
    }
}

async fn oauth_token(State(state): State<Arc<MockCatalogState>>) -> Json<Value> {
    handle_oauth_token(&state, None)
}

async fn prefixed_oauth_token(
    State(state): State<Arc<MockCatalogState>>,
    Path(prefix): Path<String>,
) -> Json<Value> {
    handle_oauth_token(&state, Some(prefix))
}

fn handle_oauth_token(state: &MockCatalogState, prefix: Option<String>) -> Json<Value> {
    state
        .lock()
        .requests
        .push(RecordedRequest::OAuthToken { prefix });

    Json(json!({
        "access_token": "mock-token",
        "token_type": "bearer",
    }))
}

async fn config(State(state): State<Arc<MockCatalogState>>, headers: HeaderMap) -> Response {
    handle_config(&state, None, &headers)
}

async fn prefixed_config(
    State(state): State<Arc<MockCatalogState>>,
    Path(prefix): Path<String>,
    headers: HeaderMap,
) -> Response {
    handle_config(&state, Some(prefix), &headers)
}

fn handle_config(
    state: &MockCatalogState,
    prefix: Option<String>,
    headers: &HeaderMap,
) -> Response {
    let mut inner = state.lock();
    inner.requests.push(RecordedRequest::Config { prefix });

    if let Some(response) = inner.check_headers(headers) {
        return response;
    }

    Json(json!({
        "defaults": inner.config_defaults,
        "overrides": inner.config_overrides,
    }))
    .into_response()
}

async fn list_namespaces(
    State(state): State<Arc<MockCatalogState>>,
    Query(query): Query<ListNamespacesQuery>,
    headers: HeaderMap,
) -> Response {
    handle_list_namespaces(&state, None, query.parent, &headers)
}

async fn prefixed_list_namespaces(
    State(state): State<Arc<MockCatalogState>>,
    Path(prefix): Path<String>,
    Query(query): Query<ListNamespacesQuery>,
    headers: HeaderMap,
) -> Response {
    handle_list_namespaces(&state, Some(prefix), query.parent, &headers)
}

fn handle_list_namespaces(
    state: &MockCatalogState,
    prefix: Option<String>,
    parent: Option<String>,
    headers: &HeaderMap,
) -> Response {
    let parent = match parent.filter(|value| !value.is_empty()) {
        Some(raw) => match parse_namespace(&raw) {
            Ok(ident) => Some(ident),
            Err(error) => return bad_request(error),
        },
        None => None,
    };

    let mut inner = state.lock();
    inner.requests.push(RecordedRequest::ListNamespaces {
        prefix,
        parent: parent.clone(),
    });

    if let Some(response) = inner.check_headers(headers) {
        return response;
    }

    let namespaces: Vec<&Vec<String>> = match &parent {
        None => inner
            .namespaces
            .iter()
            .filter(|levels| levels.len() == 1)
            .collect(),
        Some(parent) => {
            let parent_levels = parent.as_ref();

            if !inner.namespaces.contains(parent_levels) {
                return error_response(
                    StatusCode::NOT_FOUND,
                    "NoSuchNamespaceException",
                    format!("namespace not found: {parent}"),
                );
            }

            inner
                .namespaces
                .iter()
                .filter(|levels| {
                    levels.len() == parent_levels.len() + 1 && levels.starts_with(parent_levels)
                })
                .collect()
        }
    };

    Json(json!({ "namespaces": namespaces })).into_response()
}

async fn list_tables(
    State(state): State<Arc<MockCatalogState>>,
    Path(namespace): Path<String>,
    headers: HeaderMap,
) -> Response {
    handle_list_tables(&state, None, &namespace, &headers)
}

async fn prefixed_list_tables(
    State(state): State<Arc<MockCatalogState>>,
    Path((prefix, namespace)): Path<(String, String)>,
    headers: HeaderMap,
) -> Response {
    handle_list_tables(&state, Some(prefix), &namespace, &headers)
}

fn handle_list_tables(
    state: &MockCatalogState,
    prefix: Option<String>,
    namespace: &str,
    headers: &HeaderMap,
) -> Response {
    let namespace = match parse_namespace(namespace) {
        Ok(ident) => ident,
        Err(error) => return bad_request(error),
    };

    let mut inner = state.lock();
    inner.requests.push(RecordedRequest::ListTables {
        prefix,
        namespace: namespace.clone(),
    });

    if let Some(response) = inner.check_headers(headers) {
        return response;
    }

    if !inner.namespaces.contains(namespace.as_ref()) {
        return error_response(
            StatusCode::NOT_FOUND,
            "NoSuchNamespaceException",
            format!("namespace not found: {namespace}"),
        );
    }

    let mut identifiers: Vec<TableIdent> = inner
        .tables
        .keys()
        .filter(|ident| ident.namespace() == &namespace)
        .cloned()
        .collect();
    identifiers.sort_by(|left, right| left.name.cmp(&right.name));

    Json(json!({ "identifiers": identifiers })).into_response()
}

async fn load_table(
    State(state): State<Arc<MockCatalogState>>,
    Path((namespace, table)): Path<(String, String)>,
    headers: HeaderMap,
) -> Response {
    handle_load_table(&state, None, &namespace, table, &headers)
}

async fn prefixed_load_table(
    State(state): State<Arc<MockCatalogState>>,
    Path((prefix, namespace, table)): Path<(String, String, String)>,
    headers: HeaderMap,
) -> Response {
    handle_load_table(&state, Some(prefix), &namespace, table, &headers)
}

fn handle_load_table(
    state: &MockCatalogState,
    prefix: Option<String>,
    namespace: &str,
    table: String,
    headers: &HeaderMap,
) -> Response {
    let namespace = match parse_namespace(namespace) {
        Ok(ident) => ident,
        Err(error) => return bad_request(error),
    };
    let ident = TableIdent::new(namespace, table);

    let mut inner = state.lock();
    inner.requests.push(RecordedRequest::LoadTable {
        prefix,
        ident: ident.clone(),
    });

    if let Some(response) = inner.check_headers(headers) {
        return response;
    }

    let Some(table) = inner.tables.get(&ident) else {
        return error_response(
            StatusCode::NOT_FOUND,
            "NoSuchTableException",
            format!("table not found: {ident}"),
        );
    };

    table_response(table)
}

async fn commit_table(
    State(state): State<Arc<MockCatalogState>>,
    Path((namespace, table)): Path<(String, String)>,
    headers: HeaderMap,
    Json(request): Json<CommitRequest>,
) -> Response {
    handle_commit_table(&state, None, &namespace, table, &headers, request)
}

async fn prefixed_commit_table(
    State(state): State<Arc<MockCatalogState>>,
    Path((prefix, namespace, table)): Path<(String, String, String)>,
    headers: HeaderMap,
    Json(request): Json<CommitRequest>,
) -> Response {
    handle_commit_table(&state, Some(prefix), &namespace, table, &headers, request)
}

fn handle_commit_table(
    state: &MockCatalogState,
    prefix: Option<String>,
    namespace: &str,
    table: String,
    headers: &HeaderMap,
    request: CommitRequest,
) -> Response {
    let namespace = match parse_namespace(namespace) {
        Ok(ident) => ident,
        Err(error) => return bad_request(error),
    };
    let ident = TableIdent::new(namespace, table);

    let mut inner = state.lock();

    if let Some(response) = inner.check_headers(headers) {
        inner.requests.push(RecordedRequest::CommitTable {
            prefix,
            ident,
            applied: false,
        });
        return response;
    }

    let fault = inner.commit_faults.pop_front();

    if fault == Some(CommitFault::FailBeforeApply) {
        inner.requests.push(RecordedRequest::CommitTable {
            prefix,
            ident,
            applied: false,
        });
        return error_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            "InternalServerError",
            "injected commit failure before apply",
        );
    }

    let Some(current) = inner.tables.get(&ident).cloned() else {
        inner.requests.push(RecordedRequest::CommitTable {
            prefix,
            ident: ident.clone(),
            applied: false,
        });
        return error_response(
            StatusCode::NOT_FOUND,
            "NoSuchTableException",
            format!("table not found: {ident}"),
        );
    };

    let previous_last_updated = current.metadata().last_updated_ms();
    let has_snapshot = request
        .updates
        .iter()
        .any(|update| matches!(update, TableUpdate::AddSnapshot { .. }));
    let commit = TableCommit::builder()
        .ident(current.identifier().clone())
        .updates(request.updates)
        .requirements(request.requirements)
        .build();

    match commit.apply(current) {
        Ok(mut updated) => {
            if !has_snapshot
                && let Ok(rewritten) =
                    reload_table_with_last_updated_ms(&updated, previous_last_updated + 1)
            {
                updated = rewritten;
            }
            inner.commits += 1;
            inner.requests.push(RecordedRequest::CommitTable {
                prefix,
                ident: ident.clone(),
                applied: true,
            });
            let response = if fault == Some(CommitFault::ApplyThenFail) {
                error_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "InternalServerError",
                    "injected uncertain commit",
                )
            } else {
                table_response(&updated)
            };
            inner.tables.insert(ident, updated);
            response
        }
        Err(error) => {
            inner.requests.push(RecordedRequest::CommitTable {
                prefix,
                ident,
                applied: false,
            });
            error_response(
                StatusCode::CONFLICT,
                "CommitFailedException",
                error.to_string(),
            )
        }
    }
}

fn parse_namespace(raw: &str) -> iceberg::Result<NamespaceIdent> {
    let levels: Vec<String> = raw.split(NAMESPACE_SEPARATOR).map(str::to_owned).collect();

    NamespaceIdent::from_vec(levels)
}

fn bad_request(error: iceberg::Error) -> Response {
    error_response(
        StatusCode::BAD_REQUEST,
        "BadRequestException",
        error.to_string(),
    )
}

fn table_response(table: &Table) -> Response {
    Json(json!({
        "metadata": table.metadata(),
        "metadata-location": table.metadata_location(),
        "config": {},
    }))
    .into_response()
}

fn reload_table_with_last_updated_ms(
    table: &Table,
    last_updated_ms: i64,
) -> iceberg::Result<Table> {
    let metadata = with_last_updated_ms(table.metadata(), last_updated_ms)?;
    let mut builder = Table::builder()
        .runtime(iceberg::Runtime::try_current()?)
        .identifier(table.identifier().clone())
        .metadata(metadata)
        .file_io(table.file_io().clone());
    if let Some(location) = table.metadata_location() {
        builder = builder.metadata_location(location);
    }
    builder.build()
}

fn error_response(status: StatusCode, error_type: &str, message: impl Into<String>) -> Response {
    (
        status,
        Json(json!({
            "error": {
                "message": message.into(),
                "type": error_type,
                "code": status.as_u16(),
            }
        })),
    )
        .into_response()
}

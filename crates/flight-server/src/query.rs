use std::{
    any::Any,
    collections::{HashMap, HashSet},
    fmt,
    sync::{Arc, Mutex, RwLock},
};

use arrow_flight::{
    FlightDescriptor, FlightEndpoint, FlightInfo, Ticket,
    encode::FlightDataEncoderBuilder,
    error::FlightError,
    flight_service_server::FlightService as ArrowFlightService,
    sql::{CommandStatementQuery, ProstMessageExt, TicketStatementQuery},
};
use async_trait::async_trait;
use datafusion::{
    catalog::{CatalogProvider, SchemaProvider},
    datasource::{TableProvider, TableType},
    error::DataFusionError,
    execution::context::SQLOptions,
    prelude::{DataFrame, SessionConfig, SessionContext},
};
use futures::future::try_join_all;
use iceberg::{Catalog, ErrorKind, NamespaceIdent, TableIdent};
use iceberg_datafusion::{IcebergStaticTableProvider, to_datafusion_error};
use prost::Message;
use se_metadata_client::{CatalogCache, CatalogCacheError, CatalogId};
use serde::{Deserialize, Serialize};
use tokio::sync::OnceCell;
use tokio_stream::StreamExt;
use tokio_util::sync::CancellationToken;
use tonic::{Response, Status};
use tracing::instrument;

use crate::{FlightService, SQL_CATALOG, get_all_namespaces, stream::TracedStream};

const DEFAULT_SCHEMA: &str = "public";
const INFORMATION_SCHEMA: &str = "information_schema";

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct StatementTicket {
    catalog: CatalogId,
    sql: String,
}

struct LazyCatalogProvider {
    catalog: Arc<dyn Catalog>,
    schemas: Mutex<HashMap<String, Arc<LazySchemaProvider>>>,
}

struct LazySchemaProvider {
    catalog: Arc<dyn Catalog>,
    namespace: NamespaceIdent,
    known_tables: RwLock<HashSet<String>>,
    tables: Mutex<HashMap<String, Arc<TableCell>>>,
}

type TableCell = OnceCell<Option<Arc<dyn TableProvider>>>;

pub(super) async fn flight_info(
    id: CatalogId,
    catalog: Arc<dyn Catalog>,
    from_cache: bool,
    catalogs: &CatalogCache,
    command: CommandStatementQuery,
    descriptor: FlightDescriptor,
    ct: &CancellationToken,
) -> Result<Response<FlightInfo>, Status> {
    if command.transaction_id.is_some() {
        return Err(Status::unimplemented("transactions are not supported"));
    }

    let plan = ct
        .run_until_cancelled(async {
            let dataframe =
                plan_with_retry(&id, catalog, from_cache, catalogs, &command.query).await?;
            dataframe.create_physical_plan().await.map_err(sql_status)
        })
        .await
        .ok_or_else(|| Status::cancelled("server is shutting down"))??;

    let handle = serde_json::to_vec(&StatementTicket {
        catalog: id,
        sql: command.query,
    })
    .map_err(|_| Status::internal("failed to encode statement ticket"))?;

    let ticket = TicketStatementQuery {
        statement_handle: handle.into(),
    };

    let info = FlightInfo::new()
        .try_with_schema(plan.schema().as_ref())
        .map_err(|_| Status::internal("failed to encode query schema"))?
        .with_descriptor(descriptor)
        .with_endpoint(
            FlightEndpoint::new().with_ticket(Ticket::new(ticket.as_any().encode_to_vec())),
        );

    Ok(Response::new(info))
}

pub(super) async fn do_get(
    id: CatalogId,
    catalog: Arc<dyn Catalog>,
    from_cache: bool,
    catalogs: &CatalogCache,
    ticket: TicketStatementQuery,
    ct: &CancellationToken,
) -> Result<Response<<FlightService as ArrowFlightService>::DoGetStream>, Status> {
    let ticket: StatementTicket = serde_json::from_slice(&ticket.statement_handle)
        .map_err(|_| Status::invalid_argument("invalid statement ticket"))?;

    if ticket.catalog != id {
        return Err(Status::invalid_argument(
            "statement ticket belongs to a different catalog",
        ));
    }

    let stream = ct
        .run_until_cancelled(async {
            let dataframe =
                plan_with_retry(&id, catalog, from_cache, catalogs, &ticket.sql).await?;
            dataframe.execute_stream().await.map_err(sql_status)
        })
        .await
        .ok_or_else(|| Status::cancelled("server is shutting down"))??;
    let schema = stream.schema();
    let stream = stream
        .map(|batch| batch.map_err(|error| FlightError::from_external_error(Box::new(error))));

    let ct = ct.clone();

    let output = FlightDataEncoderBuilder::new()
        .with_schema(schema)
        .build(stream)
        .map(move |result| {
            if ct.is_cancelled() {
                Err(Status::cancelled("server is shutting down"))
            } else {
                result.map_err(|_| {
                    tracing::error!("failed to stream query results");
                    Status::internal("failed to stream query results")
                })
            }
        });

    Ok(Response::new(Box::pin(TracedStream::new(output))))
}

async fn plan_with_retry(
    id: &CatalogId,
    catalog: Arc<dyn Catalog>,
    from_cache: bool,
    catalogs: &CatalogCache,
    sql: &str,
) -> Result<DataFrame, Status> {
    match plan(id, catalog.clone(), sql).await {
        Ok(dataframe) => Ok(dataframe),
        Err(error) if from_cache && matches!(error.find_root(), DataFusionError::External(_)) => {
            let (refreshed, config_changed) = catalogs
                .refresh_after_error(id, &catalog)
                .await
                .map_err(|refresh_error| match refresh_error {
                    CatalogCacheError::Metadata(_) => Status::internal("failed to load catalog"),
                    CatalogCacheError::Iceberg(_) => {
                        Status::internal("failed to connect to catalog")
                    }
                })?
                .ok_or_else(|| Status::not_found("catalog not found"))?;

            if config_changed {
                plan(id, refreshed, sql).await.map_err(sql_status)
            } else {
                Err(sql_status(error))
            }
        }
        Err(error) => Err(sql_status(error)),
    }
}

#[instrument(skip_all, fields(catalog.id = %id, query_bytes = sql.len()), err(Debug))]
async fn plan(
    id: &CatalogId,
    catalog: Arc<dyn Catalog>,
    sql: &str,
) -> Result<DataFrame, DataFusionError> {
    let context = SessionContext::new_with_config(
        SessionConfig::new()
            .with_default_catalog_and_schema(SQL_CATALOG, DEFAULT_SCHEMA)
            .with_information_schema(true),
    );

    let initial_state = context.state();
    let dialect = initial_state.config().options().sql_parser.dialect;
    let statement = initial_state.sql_to_statement(sql, &dialect)?;
    let references = initial_state.resolve_table_references(&statement)?;

    let provider = Arc::new(LazyCatalogProvider::new(catalog.clone()));
    let mut needs_namespaces = false;
    let mut needs_table_lists = false;
    let mut referenced_tables: HashSet<(String, String)> = HashSet::new();

    for reference in references {
        let resolved = reference.resolve(SQL_CATALOG, DEFAULT_SCHEMA);
        if resolved.catalog.as_ref() != SQL_CATALOG {
            continue;
        }

        if resolved.schema.as_ref() == INFORMATION_SCHEMA {
            match resolved.table.as_ref() {
                "schemata" => needs_namespaces = true,
                "tables" | "columns" | "views" => {
                    needs_namespaces = true;
                    needs_table_lists = true;
                }
                _ => {}
            }
        } else {
            referenced_tables.insert((resolved.schema.to_string(), resolved.table.to_string()));
        }
    }

    if needs_namespaces {
        let namespaces = get_all_namespaces(catalog.as_ref())
            .await
            .map_err(to_datafusion_error)?;

        if needs_table_lists {
            let listed = try_join_all(
                namespaces
                    .iter()
                    .map(|namespace| catalog.list_tables(namespace)),
            )
            .await
            .map_err(to_datafusion_error)?;

            for (namespace, tables) in namespaces.into_iter().zip(listed) {
                let schema = provider.insert_namespace(namespace);
                schema.record_known_tables(tables.into_iter().map(|ident| ident.name));
            }
        } else {
            for namespace in namespaces {
                provider.insert_namespace(namespace);
            }
        }
    }

    if !referenced_tables.is_empty() {
        try_join_all(
            referenced_tables
                .into_iter()
                .filter_map(|(schema_name, table_name)| {
                    let schema = provider.schema_for_name(&schema_name)?;
                    Some(async move {
                        schema.resolve_table(&table_name).await?;
                        Ok::<(), DataFusionError>(())
                    })
                }),
        )
        .await?;
    }

    context.register_catalog(SQL_CATALOG, provider);

    let logical_plan = context.state().statement_to_plan(statement).await?;
    SQLOptions::new()
        .with_allow_ddl(false)
        .with_allow_dml(false)
        .with_allow_statements(false)
        .verify_plan(&logical_plan)?;

    context.execute_logical_plan(logical_plan).await
}

impl LazyCatalogProvider {
    fn new(catalog: Arc<dyn Catalog>) -> Self {
        Self {
            catalog,
            schemas: Mutex::new(HashMap::new()),
        }
    }

    fn insert_namespace(&self, namespace: NamespaceIdent) -> Arc<LazySchemaProvider> {
        let key = namespace.join(".");
        // PANIC: schemas mutex only guards in-memory HashMap operations.
        let mut schemas = self.schemas.lock().expect("query schemas lock");
        schemas
            .entry(key)
            .or_insert_with(|| Arc::new(LazySchemaProvider::new(self.catalog.clone(), namespace)))
            .clone()
    }

    fn schema_for_name(&self, name: &str) -> Option<Arc<LazySchemaProvider>> {
        if name.is_empty() || name.split('.').any(str::is_empty) {
            return None;
        }
        let namespace = NamespaceIdent::from_strs(name.split('.')).ok()?;
        // PANIC: schemas mutex only guards in-memory HashMap operations.
        let mut schemas = self.schemas.lock().expect("query schemas lock");
        Some(
            schemas
                .entry(name.to_owned())
                .or_insert_with(|| {
                    Arc::new(LazySchemaProvider::new(self.catalog.clone(), namespace))
                })
                .clone(),
        )
    }
}

impl fmt::Debug for LazyCatalogProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LazyCatalogProvider")
            .finish_non_exhaustive()
    }
}

impl CatalogProvider for LazyCatalogProvider {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn schema_names(&self) -> Vec<String> {
        // PANIC: schemas mutex only guards in-memory HashMap keys.
        self.schemas
            .lock()
            .expect("query schemas lock")
            .keys()
            .cloned()
            .collect()
    }

    fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        self.schema_for_name(name)
            .map(|schema| schema as Arc<dyn SchemaProvider>)
    }
}

impl LazySchemaProvider {
    fn new(catalog: Arc<dyn Catalog>, namespace: NamespaceIdent) -> Self {
        Self {
            catalog,
            namespace,
            known_tables: RwLock::new(HashSet::new()),
            tables: Mutex::new(HashMap::new()),
        }
    }

    fn record_known_tables(&self, names: impl IntoIterator<Item = String>) {
        // PANIC: known_tables RwLock only guards in-memory HashSet insertions.
        let mut known = self.known_tables.write().expect("known tables lock");
        known.extend(names);
    }

    fn cell_for(&self, name: &str) -> Arc<TableCell> {
        // PANIC: tables mutex only guards in-memory HashMap operations.
        let mut tables = self.tables.lock().expect("query tables lock");
        tables
            .entry(name.to_owned())
            .or_insert_with(|| Arc::new(OnceCell::new()))
            .clone()
    }

    async fn resolve_table(
        &self,
        name: &str,
    ) -> Result<Option<Arc<dyn TableProvider>>, DataFusionError> {
        let cell = self.cell_for(name);
        let loaded = cell
            .get_or_try_init(|| async {
                let ident = TableIdent::new(self.namespace.clone(), name.to_owned());
                match self.catalog.load_table(&ident).await {
                    Ok(table) => {
                        let provider = IcebergStaticTableProvider::try_new_from_table(table)
                            .await
                            .map_err(to_datafusion_error)?;
                        Ok::<Option<Arc<dyn TableProvider>>, DataFusionError>(Some(Arc::new(
                            provider,
                        )))
                    }
                    Err(error)
                        if matches!(
                            error.kind(),
                            ErrorKind::TableNotFound | ErrorKind::NamespaceNotFound
                        ) =>
                    {
                        Ok(None)
                    }
                    Err(error) => Err(to_datafusion_error(error)),
                }
            })
            .await?;

        if loaded.is_some() {
            // PANIC: known_tables RwLock only guards in-memory HashSet insertions.
            self.known_tables
                .write()
                .expect("known tables lock")
                .insert(name.to_owned());
        }

        Ok(loaded.clone())
    }
}

impl fmt::Debug for LazySchemaProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LazySchemaProvider")
            .field("namespace", &self.namespace)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl SchemaProvider for LazySchemaProvider {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn table_names(&self) -> Vec<String> {
        // PANIC: known_tables RwLock only guards in-memory HashSet reads.
        self.known_tables
            .read()
            .expect("known tables lock")
            .iter()
            .cloned()
            .collect()
    }

    async fn table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>, DataFusionError> {
        self.resolve_table(name).await
    }

    async fn table_type(&self, name: &str) -> Result<Option<TableType>, DataFusionError> {
        // PANIC: known_tables RwLock only guards in-memory HashSet reads.
        if self
            .known_tables
            .read()
            .expect("known tables lock")
            .contains(name)
        {
            return Ok(Some(TableType::Base));
        }

        Ok(self
            .resolve_table(name)
            .await?
            .map(|table| table.table_type()))
    }

    fn table_exist(&self, name: &str) -> bool {
        // PANIC: known_tables RwLock only guards in-memory HashSet reads.
        self.known_tables
            .read()
            .expect("known tables lock")
            .contains(name)
    }
}

fn sql_status(error: DataFusionError) -> Status {
    match error.find_root() {
        DataFusionError::NotImplemented(_) => {
            Status::unimplemented("SQL operation is not supported")
        }
        DataFusionError::Plan(_) | DataFusionError::SQL(_, _) => {
            Status::invalid_argument(error.to_string())
        }
        _ => Status::internal("failed to execute SQL query"),
    }
}

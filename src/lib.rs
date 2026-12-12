use std::collections::{BTreeMap, BTreeSet};

use async_trait::async_trait;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use bytes::Bytes;
use connectrpc::ErrorCode;
use futures::StreamExt;
use prokrust_connector_sdk::lakehouse::{
    CatalogClient, CatalogDialect, CatalogPolicies, CatalogSource, LogicalOutput, ScopedStore,
    SourceStorage, catalog_identifier, row_schema, safe_path,
};
use prokrust_connector_sdk::protocol::sha256_hex;
use prokrust_connector_sdk::wire::*;
use prokrust_connector_sdk::{
    AttemptContext, Failure, OutputWriter, PartitionWriter, PartitionedSource, PlanDefinition,
    Result, SelectorSchemas, SourceDiscovery, make_selector, now,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

mod native;
mod storage;

pub const CAPABILITIES: &[&str] = &[
    "probe",
    "browse",
    "inspect",
    "logical-rows",
    "atomic-source-snapshot",
    "source-byte-budget",
    "staged-byte-budget",
    "source-request-budget",
    "source-row-budget",
    "projection",
];
pub const CONNECTION_SCHEMA: &str = include_str!("../descriptor/connection-v1.json");
const SELECTOR_SCHEMA: &str = include_str!("../descriptor/selector-v1.json");

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Config {
    storage: SourceStorage,
    warehouse_path: Option<String>,
    catalog: Option<CatalogSource>,
    credentials_secret_ref: SecretReference,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct SecretReference {
    name: String,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Choice {
    database: String,
    table: Option<String>,
    snapshot_id: Option<String>,
    tag: Option<String>,
}

impl Choice {
    fn parse(selector: &Selector, catalog: bool) -> Result<Self> {
        let selected: Self =
            serde_json::from_slice(&selector.canonical_json).map_err(|_| invalid_selector())?;
        let valid = if catalog { catalog_identifier } else { name };
        if !valid(&selected.database)
            || selected.table.as_deref().is_some_and(|table| !valid(table))
        {
            return Err(invalid_selector());
        }
        Ok(selected)
    }

    fn snapshot(&self) -> Result<native::Selector> {
        match (self.snapshot_id.as_ref(), self.tag.as_ref()) {
            (Some(id), None)
                if id
                    .parse::<i64>()
                    .is_ok_and(|value| value > 0 && value.to_string() == *id) =>
            {
                Ok(native::Selector::SnapshotId(
                    id.parse().map_err(|_| invalid_selector())?,
                ))
            }
            (None, Some(tag)) if name(tag) => Ok(native::Selector::Tag(tag.clone())),
            (None, None) => Ok(native::Selector::Current),
            _ => Err(invalid_selector()),
        }
    }
}

fn name(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"_-".contains(&byte))
}

fn invalid_selector() -> Failure {
    Failure::invalid(
        "SELECTOR_INVALID",
        "select a Paimon database and table with current, an exact snapshot ID, or a tag",
    )
}

#[derive(Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct View {
    reader: String,
    location: String,
    snapshot: Option<String>,
    frozen_sha256: String,
    catalog_table_id: Option<String>,
}

impl View {
    fn source_identity(&self) -> String {
        self.catalog_table_id.as_ref().map_or_else(
            || format!("paimon:{}", self.location),
            |id| format!("paimon-catalog:{id}"),
        )
    }
}

struct Resolved {
    frozen: native::FrozenPaimon,
    catalog_table_id: Option<String>,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct FrozenSplit {
    table: native::FrozenPaimon,
    split: String,
    pins: Vec<storage::ObjectIdentity>,
}

pub struct Paimon {
    config: Config,
    catalog: Option<CatalogClient>,
}

impl Paimon {
    pub fn new(config: Config, policies: CatalogPolicies) -> Result<Self> {
        config.storage.validate()?;
        if config.credentials_secret_ref.name.is_empty() {
            return Err(Failure::invalid(
                "SOURCE_CONFIG_INVALID",
                "Paimon requires source credentials",
            ));
        }
        let catalog = match (&config.warehouse_path, &config.catalog) {
            (Some(path), None) if path.is_empty() || safe_path(path) => None,
            (None, Some(source)) => Some(CatalogClient::new(
                source,
                &policies,
                CatalogDialect::Paimon,
            )?),
            _ => {
                return Err(Failure::invalid(
                    "SOURCE_CONFIG_INVALID",
                    "choose a scoped Paimon warehouse or REST catalog",
                ));
            }
        };
        Ok(Self { config, catalog })
    }

    pub fn schemas() -> Result<SelectorSchemas> {
        SelectorSchemas::new([("v1", SELECTOR_SCHEMA)])
    }

    fn warehouse(&self) -> String {
        format!(
            "{}{}",
            self.config.storage.origin(),
            self.config.warehouse_path.as_deref().unwrap_or_default()
        )
        .trim_end_matches('/')
        .into()
    }

    fn location(&self, database: &str, table: &str) -> String {
        format!("{}/{database}.db/{table}", self.warehouse())
    }

    async fn resolve(
        &self,
        selected: &Choice,
        store: &ScopedStore,
        io: &storage::ScopedStorage,
        context: &AttemptContext,
        limits: native::Limits,
    ) -> Result<Resolved> {
        let table = selected.table.as_deref().ok_or_else(invalid_selector)?;
        let selection = selected.snapshot()?;
        let Some(catalog) = &self.catalog else {
            let location = self.location(&selected.database, table);
            let opened = native::load_table(
                io.file_io.clone(),
                &selected.database,
                table,
                &location,
                limits,
            )
            .await
            .map_err(|error| native_error(store, error))?;
            let frozen = native::resolve(&opened, &selection, limits)
                .await
                .map_err(|error| native_error(store, error))?;
            return Ok(Resolved {
                frozen,
                catalog_table_id: None,
            });
        };
        let namespace = std::slice::from_ref(&selected.database);
        let response = catalog
            .table(namespace, table, context, limits.metadata_bytes)
            .await?;
        let (opened, catalog_table_id) =
            catalog_table(&response, &selected.database, table, store, io)?;
        let frozen = if matches!(selection, native::Selector::Current) {
            let (missing, response_snapshot) = catalog
                .paimon_snapshot(&selected.database, table, context, limits.metadata_bytes)
                .await?;
            let snapshot = catalog_snapshot(missing, response_snapshot)?;
            let verified = catalog
                .table(namespace, table, context, limits.metadata_bytes)
                .await?;
            if catalog_identity(&response) != catalog_identity(&verified) {
                return Err(Failure::new(
                    ErrorCode::FailedPrecondition,
                    "SOURCE_CHANGED",
                    "Paimon catalog table changed while resolving the snapshot",
                ));
            }
            native::resolve_snapshot(&opened, snapshot, limits).await
        } else {
            native::resolve(&opened, &selection, limits).await
        }
        .map_err(|error| native_error(store, error))?;
        Ok(Resolved {
            frozen,
            catalog_table_id,
        })
    }
}

fn catalog_table(
    response: &Value,
    database: &str,
    table: &str,
    store: &ScopedStore,
    io: &storage::ScopedStorage,
) -> Result<(paimon::table::Table, Option<String>)> {
    use paimon::catalog::Identifier;
    use paimon::spec::{Schema, TableSchema};

    let id = match &response["id"] {
        Value::Null => None,
        Value::String(id)
            if !id.is_empty() && id.len() <= 3000 && !id.chars().any(char::is_control) =>
        {
            Some(id.clone())
        }
        _ => return Err(Failure::corrupted("invalid Paimon catalog table identity")),
    };
    let location = response["path"]
        .as_str()
        .ok_or_else(|| Failure::corrupted("missing Paimon catalog table location"))?;
    store.path(location.trim_end_matches('/'))?;
    for (field, expected) in [("database", database), ("name", table)] {
        if !response[field].is_null() && response[field].as_str() != Some(expected) {
            return Err(Failure::corrupted(
                "Paimon catalog returned a different table",
            ));
        }
    }
    let schema: Schema = serde_json::from_value(response["schema"].clone())
        .map_err(|_| Failure::corrupted("invalid Paimon catalog table schema"))?;
    let schema_id = response["schemaId"]
        .as_i64()
        .filter(|id| *id >= 0)
        .ok_or_else(|| Failure::corrupted("invalid Paimon catalog schema ID"))?;
    let opened = paimon::table::Table::from_resolved_schema(
        io.file_io.clone(),
        Identifier::new(database, table),
        location.trim_end_matches('/').into(),
        TableSchema::new(schema_id, &schema),
        "main",
    )
    .map_err(|_| Failure::corrupted("invalid Paimon catalog table"))?;
    Ok((opened, id))
}

fn catalog_snapshot(missing: bool, response: Value) -> Result<Option<paimon::spec::Snapshot>> {
    use paimon::api::{ErrorResponse, GetTableSnapshotResponse, RestError};
    if missing {
        let error: ErrorResponse = serde_json::from_value(response)
            .map_err(|_| Failure::corrupted("invalid Paimon catalog snapshot error"))?;
        if matches!(RestError::from_error_response(error), RestError::NoSuchResource {
            resource_type: Some(kind), ..
        } if kind == "SNAPSHOT")
        {
            return Ok(None);
        }
        return Err(Failure::new(
            ErrorCode::NotFound,
            "CATALOG_TABLE_MISSING",
            "Paimon catalog table is unavailable",
        ));
    }
    let response: GetTableSnapshotResponse = serde_json::from_value(response)
        .map_err(|_| Failure::corrupted("invalid Paimon catalog snapshot response"))?;
    Ok(response.snapshot.map(|snapshot| snapshot.snapshot))
}

fn catalog_identity(response: &Value) -> Value {
    json!({
        "id":response["id"], "path":response["path"], "schemaId":response["schemaId"],
        "schema":response["schema"], "database":response["database"], "name":response["name"],
    })
}

fn storage_binding(source: &ScopedStore) -> storage::StorageBinding {
    storage::StorageBinding {
        uri_prefix: source.uri_prefix(),
        object_prefix: source.object_prefix().into(),
        store: source.store(),
    }
}

fn planning_io(source: &ScopedStore) -> Result<storage::ScopedStorage> {
    storage::scoped_storage(
        vec![storage_binding(source)],
        storage::StorageLimits::default(),
        &[],
    )
    .map_err(|error| native_error(source, error))
}

fn native_error(store: &ScopedStore, error: String) -> Failure {
    if let Some(failure) = store.source_failure() {
        return failure;
    }
    if error.contains("unsupported") || error.contains("requires") || error.contains("exceeded") {
        Failure::invalid(
            "SOURCE_FEATURE_UNSUPPORTED",
            "Paimon snapshot exceeds supported native table features or decoder limits",
        )
    } else {
        Failure::new(
            ErrorCode::FailedPrecondition,
            "SOURCE_CHANGED",
            "Paimon snapshot or its pinned files are unavailable, invalid or changed",
        )
    }
}

fn freeze_split(
    table: &paimon::table::Table,
    frozen: &native::FrozenPaimon,
    bytes: Vec<u8>,
    by_path: &BTreeMap<String, storage::ObjectIdentity>,
    files: &mut BTreeSet<String>,
) -> Result<FrozenSplit> {
    let split = paimon::table::DataSplit::deserialize(&bytes)
        .map_err(|_| Failure::corrupted("Paimon split descriptor cannot be decoded"))?;
    let mut closure = BTreeSet::new();
    for file in split.data_files() {
        let path = split.data_file_path(file);
        if !files.insert(path.clone()) {
            return Err(Failure::corrupted(
                "Paimon planned splits overlap source files",
            ));
        }
        closure.insert(path);
        if file.schema_id != frozen.schema.id() {
            closure.insert(table.schema_manager().schema_path(file.schema_id));
        }
    }
    if let Some(deletes) = split.data_deletion_files() {
        closure.extend(
            deletes
                .iter()
                .flatten()
                .map(|delete| delete.path().to_owned()),
        );
    }
    let pins = closure
        .into_iter()
        .map(|path| {
            by_path
                .get(&path)
                .cloned()
                .ok_or_else(|| Failure::corrupted("Paimon split object is not pinned"))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(FrozenSplit {
        table: frozen.clone(),
        split: STANDARD.encode(bytes),
        pins,
    })
}

fn frozen_bytes(frozen: &native::FrozenPaimon) -> Result<Vec<u8>> {
    // Schema options contain a map, so hash a deterministic JSON tree.
    let value = serde_json::to_value(frozen)
        .map_err(|_| Failure::corrupted("Paimon snapshot metadata cannot be encoded"))?;
    serde_json::to_vec(&value)
        .map_err(|_| Failure::corrupted("Paimon snapshot metadata cannot be encoded"))
}

fn browse_entry(database: &str, table: Option<&str>) -> Result<SourceEntry> {
    let config = table.map_or_else(
        || json!({"database":database}),
        |table| json!({"database":database, "table":table}),
    );
    Ok(SourceEntry {
        display_name: table.unwrap_or(database).into(),
        category: if table.is_some() { "table" } else { "database" }.into(),
        selector: make_selector("v1", &config)?.into(),
        selectable: table.is_some(),
        ..Default::default()
    })
}

#[async_trait]
impl SourceDiscovery for Paimon {
    async fn probe(&self, context: &AttemptContext) -> Result<ProbeConnectionResponse> {
        let store = self.config.storage.connect(context).await?;
        if let Some(catalog) = &self.catalog {
            catalog.probe(context).await?;
        } else {
            let io = planning_io(&store)?;
            io.file_io
                .list_status(&self.warehouse())
                .await
                .map_err(|_| native_error(&store, String::new()))?;
        }
        Ok(ProbeConnectionResponse {
            usable: true,
            ..Default::default()
        })
    }

    async fn browse(
        &self,
        parent: Option<&Selector>,
        size: u32,
        cursor: Bytes,
        context: &AttemptContext,
    ) -> Result<BrowseSourcesResponse> {
        let parent = parent
            .map(|selector| Choice::parse(selector, self.catalog.is_some()))
            .transpose()?;
        if parent.as_ref().is_some_and(|parent| {
            parent.table.is_some() || parent.tag.is_some() || parent.snapshot_id.is_some()
        }) {
            return Ok(BrowseSourcesResponse::default());
        }
        let cursor = std::str::from_utf8(&cursor).map_err(|_| invalid_selector())?;
        if let Some(catalog) = &self.catalog {
            let mut entries = Vec::new();
            let next = if let Some(parent) = &parent {
                let (tables, next) = catalog
                    .browse(
                        std::slice::from_ref(&parent.database),
                        size,
                        cursor,
                        context,
                    )
                    .await?;
                for table in tables {
                    entries.push(browse_entry(&parent.database, Some(&table))?);
                }
                next
            } else {
                let (databases, next) = catalog.namespace_page(size, cursor)?;
                for database in databases {
                    entries.push(browse_entry(&database[0], None)?);
                }
                next
            };
            return Ok(BrowseSourcesResponse {
                entries,
                next_page_token: next.into_bytes(),
                ..Default::default()
            });
        }
        let root = self.warehouse();
        let path = parent.as_ref().map_or_else(
            || root.clone(),
            |parent| format!("{root}/{}.db", parent.database),
        );
        let store = self.config.storage.connect(context).await?;
        let io = planning_io(&store)?;
        let list = io
            .file_io
            .list_status(&path)
            .await
            .map_err(|_| native_error(&store, String::new()))?;
        let names = list
            .iter()
            .filter(|entry| entry.is_dir)
            .filter_map(|entry| {
                let tail = entry.path.trim_end_matches('/').rsplit('/').next()?;
                if parent.is_some() {
                    Some(tail)
                } else {
                    tail.strip_suffix(".db")
                }
            })
            .filter(|value| name(value) && *value > cursor)
            .collect::<BTreeSet<_>>();
        let more = names.len() > size as usize;
        let mut entries = Vec::new();
        for value in names.into_iter().take(size as usize) {
            let entry = match &parent {
                Some(parent) => browse_entry(&parent.database, Some(value))?,
                None => browse_entry(value, None)?,
            };
            entries.push(entry);
        }
        let next_page_token = if more {
            entries
                .last()
                .map_or_else(Vec::new, |entry| entry.display_name.as_bytes().to_vec())
        } else {
            Vec::new()
        };
        Ok(BrowseSourcesResponse {
            entries,
            next_page_token,
            ..Default::default()
        })
    }

    async fn inspect(
        &self,
        selector: &Selector,
        context: &AttemptContext,
    ) -> Result<InspectSourceResponse> {
        let selected = Choice::parse(selector, self.catalog.is_some())?;
        let store = self.config.storage.connect(context).await?;
        let io = planning_io(&store)?;
        let frozen = self
            .resolve(&selected, &store, &io, context, native::Limits::default())
            .await?
            .frozen;
        let schema = native::schema(&frozen).map_err(|error| native_error(&store, error))?;
        Ok(InspectSourceResponse {
            schema: row_schema(&schema)?.into(),
            detected_formats: vec!["parquet".into()],
            metadata: SourceMetadata {
                estimated_rows: frozen.snapshot.is_none().then_some(0),
                estimated_objects: frozen.snapshot.is_none().then_some(0),
                basis: "paimon-native-snapshot-metadata".into(),
                ..Default::default()
            }
            .into(),
            ..Default::default()
        })
    }
}

#[async_trait]
impl PartitionedSource for Paimon {
    async fn plan(
        &self,
        input: &ExecutionInput,
        partitions: &mut PartitionWriter,
        context: &AttemptContext,
    ) -> Result<PlanDefinition> {
        let selected = Choice::parse(&input.selector, self.catalog.is_some())?;
        let consistency = Consistency::AtomicSourceSnapshot.into();
        if !input
            .planning_options
            .accepted_consistency
            .contains(&consistency)
        {
            return Err(Failure::invalid(
                "SOURCE_VIEW_UNSUPPORTED",
                "Paimon requires atomic snapshot consistency",
            ));
        }
        let store = self.config.storage.connect(context).await?;
        let io = planning_io(&store)?;
        let limits = native::Limits::default();
        let Resolved {
            frozen,
            catalog_table_id,
        } = self
            .resolve(&selected, &store, &io, context, limits)
            .await?;
        let view = View {
            reader: native::READER_VERSION.into(),
            location: frozen.location.clone(),
            snapshot: frozen
                .snapshot
                .as_ref()
                .map(|snapshot| snapshot.id().to_string()),
            frozen_sha256: sha256_hex(&frozen_bytes(&frozen)?),
            catalog_table_id,
        };
        let source_identity = view.source_identity();
        let descriptor = serde_json::to_vec(&view)
            .map_err(|_| Failure::corrupted("Paimon snapshot identity cannot be encoded"))?;
        let source_view = match input.planning_options.required_source_view.as_option() {
            Some(required)
                if required.source_identity == source_identity
                    && required.snapshot_descriptor == descriptor
                    && required.consistency == consistency =>
            {
                required.clone()
            }
            Some(_) => {
                return Err(Failure::new(
                    ErrorCode::FailedPrecondition,
                    "SOURCE_CHANGED",
                    "requested Paimon view is no longer available",
                ));
            }
            None => SourceView {
                source_identity,
                consistency,
                snapshot_descriptor: descriptor,
                resolved_at: now().into(),
                ..Default::default()
            },
        };
        let table = native::restore(io.file_io.clone(), &frozen, limits)
            .map_err(|error| native_error(&store, error))?;
        let schema = projected_schema(&frozen, &input.planning_options.projected_source_fields)
            .map_err(|error| native_error(&store, error))?;
        let schema = row_schema(&schema)?;
        let mut fields = schema
            .fields
            .iter()
            .map(|field| field.name.clone())
            .collect::<Vec<_>>();
        fields.sort_unstable();
        let splits = native::plan(&table, &frozen, limits)
            .await
            .map_err(|error| native_error(&store, error))?;
        let by_path: BTreeMap<_, _> = io
            .inventory()
            .map_err(|error| native_error(&store, error))?
            .into_iter()
            .map(|pin| (pin.uri.clone(), pin))
            .collect();
        let mut files = BTreeSet::new();
        for bytes in splits {
            context.check()?;
            let partition = freeze_split(&table, &frozen, bytes, &by_path, &mut files)?;
            let estimate = partition
                .pins
                .iter()
                .try_fold(0u64, |sum, pin| sum.checked_add(pin.size));
            let encoded = serde_json::to_vec(&partition)
                .map_err(|_| Failure::corrupted("Paimon split cannot be encoded"))?;
            partitions.append(encoded, estimate, None).await?;
        }
        Ok(PlanDefinition {
            source_view,
            output_kind: OutputKind::LogicalRows,
            schema: Some(schema),
            max_parallelism: 128,
            release_descriptor: Bytes::new(),
            projected_source_fields: fields,
        })
    }

    async fn stage(
        &self,
        plan: &ScanPlan,
        partition: &Partition,
        output: &mut OutputWriter,
        context: &AttemptContext,
    ) -> Result<()> {
        let view: View = serde_json::from_slice(&plan.source_view.snapshot_descriptor)
            .map_err(|_| Failure::corrupted("invalid Paimon source view"))?;
        let descriptor: FrozenSplit = serde_json::from_slice(&partition.read_descriptor)
            .map_err(|_| Failure::corrupted("invalid pinned Paimon split descriptor"))?;
        let frozen = &descriptor.table;
        let snapshot = frozen
            .snapshot
            .as_ref()
            .ok_or_else(|| Failure::corrupted("empty Paimon snapshot has no partitions"))?;
        let version = snapshot.id().to_string();
        let matches_config = if self.catalog.is_some() {
            catalog_identifier(&frozen.database) && catalog_identifier(&frozen.table)
        } else {
            name(&frozen.database)
                && name(&frozen.table)
                && view.location == self.location(&frozen.database, &frozen.table)
                && view.catalog_table_id.is_none()
        };
        if view.reader != native::READER_VERSION
            || !matches_config
            || view.location != frozen.location
            || view.snapshot.as_deref() != Some(&version)
            || view.frozen_sha256 != sha256_hex(&frozen_bytes(frozen)?)
            || plan.source_view.source_identity != view.source_identity()
        {
            return Err(Failure::corrupted(
                "Paimon partition belongs to a different snapshot configuration",
            ));
        }
        let bytes = STANDARD
            .decode(&descriptor.split)
            .map_err(|_| Failure::corrupted("invalid pinned Paimon split bytes"))?;
        let store = self.config.storage.connect(context).await?;
        store.path(view.location.trim_end_matches('/'))?;
        let io = storage::scoped_stage_storage(
            vec![storage_binding(&store)],
            storage::StorageLimits::default(),
            &descriptor.pins,
        )
        .map_err(|error| native_error(&store, error))?;
        let limits = native::Limits::default();
        let table = native::restore(io.file_io, frozen, limits)
            .map_err(|error| native_error(&store, error))?;
        let pin_json = serde_json::to_vec(&descriptor.pins)
            .map_err(|_| Failure::corrupted("invalid Paimon split pins"))?;
        let split_identity = sha256_hex(&[bytes.as_slice(), b"\0", &pin_json].concat());
        let source_id = sha256_hex(
            &[
                view.location.as_bytes(),
                b"\0",
                version.as_bytes(),
                b"\0",
                split_identity.as_bytes(),
            ]
            .concat(),
        );
        let source = SourceObject {
            source_id,
            original_locator: format!(
                "{}#snapshot={version}&split={split_identity}",
                view.location
            ),
            version,
            ..Default::default()
        };
        let schema = plan
            .schema
            .as_option()
            .ok_or_else(|| Failure::corrupted("Paimon plan schema missing"))?;
        let projection = schema
            .fields
            .iter()
            .map(|field| field.name.as_str())
            .collect::<Vec<_>>();
        let stream = native::read(&table, frozen, &bytes, &projection, limits)
            .map_err(|error| native_error(&store, error))?;
        LogicalOutput::write_stream(
            output,
            context,
            schema,
            source,
            stream.map(|batch| batch.map_err(|error| native_error(&store, error))),
        )
        .await
    }

    async fn release(&self, _: &ExecutionInput, _: Option<&ScanPlan>) -> Result<()> {
        Ok(())
    }
}

fn projected_schema(
    frozen: &native::FrozenPaimon,
    columns: &[String],
) -> std::result::Result<arrow::datatypes::SchemaRef, String> {
    let schema = native::schema(frozen)?;
    if columns.is_empty() {
        return Ok(schema);
    }
    let indices = columns
        .iter()
        .map(|field| {
            schema
                .index_of(field)
                .map_err(|_| "Paimon projection field missing".to_owned())
        })
        .collect::<std::result::Result<Vec<_>, _>>()?;
    schema
        .project(&indices)
        .map(std::sync::Arc::new)
        .map_err(|_| "invalid Paimon projection".into())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    #[test]
    fn rest_validates_table_identity_and_only_typed_snapshot_absence_is_empty() {
        let store = ScopedStore::with_store(
            SourceStorage {
                backend: "gcs".into(),
                bucket: "paimon-fixture".into(),
                prefix: "warehouse/".into(),
                expected_principal: "reader@example.iam.gserviceaccount.com".into(),
                region: None,
            },
            Arc::new(object_store::memory::InMemory::new()),
        )
        .unwrap();
        let io = planning_io(&store).unwrap();
        let schema = paimon::spec::Schema::builder()
            .column(
                "id",
                paimon::spec::DataType::Int(paimon::spec::IntType::new()),
            )
            .build()
            .unwrap();
        let response = json!({
            "id":"catalog-id", "path":"gs://paimon-fixture/warehouse/db.db/orders",
            "database":"db", "name":"orders", "schemaId":0, "schema":schema
        });
        let (table, id) = catalog_table(&response, "db", "orders", &store, &io).unwrap();
        assert_eq!(
            table.location(),
            "gs://paimon-fixture/warehouse/db.db/orders"
        );
        assert_eq!(id.as_deref(), Some("catalog-id"));
        let mut changed = response.clone();
        changed["name"] = "other".into();
        assert!(catalog_table(&changed, "db", "orders", &store, &io).is_err());
        changed = response.clone();
        changed["path"] = "gs://paimon-fixture/unscoped/orders".into();
        assert!(catalog_table(&changed, "db", "orders", &store, &io).is_err());
        changed = response.clone();
        changed["schemaId"] = 1.into();
        assert_ne!(catalog_identity(&response), catalog_identity(&changed));

        let missing = json!({"resourceType":"SNAPSHOT","resourceName":"orders","code":404});
        assert!(catalog_snapshot(true, missing).unwrap().is_none());
        let missing = json!({"resourceType":"TABLE","resourceName":"orders","code":404});
        assert!(catalog_snapshot(true, missing).is_err());
    }
}

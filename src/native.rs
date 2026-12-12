//! Native Apache Paimon 0.4 reader. Storage/catalog authorization belongs to the caller.
//!
//! Native splits are indivisible: splitting physical files can lose updates/deletes.
//! ResourceContext limits decoder estimates, not total RSS. Metadata bytes, entry
//! counts and whole-split encoded bytes are capped separately before native reads.
use prokrust_connector_sdk::lakehouse::avro_budget;
use std::collections::HashMap;

use arrow::record_batch::RecordBatch;
use futures::{StreamExt, stream::BoxStream};
use paimon::{
    catalog::Identifier,
    io::{FileIO, FileRead},
    resource::ResourceContext,
    spec::{DataType, ManifestFileMeta, Snapshot, TableSchema},
    table::{DataSplit, Table},
};
use serde::{Deserialize, Serialize};

pub const READER_VERSION: &str = "paimon-0.4.0/prokrust-1";

#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub metadata_bytes: u64,
    pub manifest_entries: usize,
    pub splits: usize,
    pub split_files: usize,
    pub split_bytes: u64,
    pub decoder_bytes: usize,
    pub delete_bytes: u64,
    pub batch_rows: usize,
    pub batch_bytes: usize,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            metadata_bytes: 16 << 20,
            manifest_entries: 100_000,
            splits: 10_000,
            split_files: 128,
            split_bytes: 256 << 20,
            decoder_bytes: 256 << 20,
            delete_bytes: 256 << 20,
            batch_rows: 8192,
            batch_bytes: 32 << 20,
        }
    }
}
impl Limits {
    fn validate(self) -> Result<(), String> {
        if self.metadata_bytes == 0
            || self.manifest_entries == 0
            || self.splits == 0
            || self.split_files == 0
            || self.split_bytes == 0
            || self.decoder_bytes == 0
            || self.delete_bytes == 0
            || self.batch_rows == 0
            || self.batch_bytes == 0
        {
            return Err("Paimon limits must be positive".into());
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub enum Selector {
    Current,
    SnapshotId(i64),
    Tag(String),
}

/// Persist only within the immutable, integrity-protected source-resolution receipt.
/// No catalog/storage credentials are accepted in schema options.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct FrozenPaimon {
    pub reader_version: String,
    pub database: String,
    pub table: String,
    pub location: String,
    pub branch: String,
    pub schema: TableSchema,
    pub snapshot: Option<Snapshot>,
}

fn native<T>(result: paimon::Result<T>, stage: &str) -> Result<T, String> {
    // Native diagnostics can contain paths and credentials supplied by remote catalogs.
    result.map_err(|_| {
        format!(
            "Paimon {stage} failed; verify access, metadata integrity and retained snapshot files"
        )
    })
}

fn contains_blob(typ: &DataType) -> bool {
    match typ {
        DataType::Blob(_) => true,
        DataType::Array(typ) => contains_blob(typ.element_type()),
        DataType::Vector(typ) => contains_blob(typ.element_type()),
        DataType::Map(typ) => contains_blob(typ.key_type()) || contains_blob(typ.value_type()),
        DataType::Multiset(typ) => contains_blob(typ.element_type()),
        DataType::Row(typ) => typ
            .fields()
            .iter()
            .any(|field| contains_blob(field.data_type())),
        _ => false,
    }
}

fn validate_schema(schema: &TableSchema) -> Result<(), String> {
    if !(1..=3).contains(&schema.version()) || schema.id() < 0 {
        return Err("Unsupported Paimon schema version or identity".into());
    }
    let opts = schema.options();
    // Native BLOB resolution dispatches HTTP(S) through its own reqwest client,
    // bypassing the scoped FileIO provider. Reject that entire feature family.
    if schema
        .fields()
        .iter()
        .any(|field| contains_blob(field.data_type()))
        || opts.keys().any(|key| {
            let key = key.to_ascii_lowercase();
            key.contains("blob") || key.contains("video-frame")
        })
    {
        return Err(
            "Paimon BLOB and video-frame fields/options are unsupported by scoped readers".into(),
        );
    }
    for key in opts.keys() {
        let key = key.to_ascii_lowercase();
        if [
            "s3.", "s3a.", "gs.", "gcs.", "rest.", "fs.", "oss.", "azure.",
        ]
        .iter()
        .any(|prefix| key.starts_with(prefix))
            || ["secret", "password", "credential", "token", "access-key"]
                .iter()
                .any(|part| key.contains(part))
        {
            return Err(
                "Paimon table options must not contain storage or catalog credentials".into(),
            );
        }
    }
    if opts
        .get("file.format")
        .is_some_and(|value| value != "parquet")
    {
        return Err("Paimon requires Parquet data files".into());
    }
    if opts.get("type").is_some_and(|value| value != "paimon") {
        return Err("Paimon format/object tables are unsupported".into());
    }
    if !schema.primary_keys().is_empty()
        && opts
            .get("merge-engine")
            .is_some_and(|value| value != "deduplicate")
    {
        return Err("Paimon primary-key tables require the deduplicate merge engine".into());
    }
    for option in [
        "data-evolution.enabled",
        "row-tracking.enabled",
        "query-auth.enabled",
    ] {
        if opts.get(option).is_some_and(|value| value != "false") {
            return Err(format!("Paimon {option} is unsupported"));
        }
    }
    if schema.core_options().bucket() <= 0
        || opts
            .get("bucket")
            .is_some_and(|value| value.parse::<i32>().is_err())
    {
        return Err("Paimon requires a fixed positive bucket count".into());
    }
    if opts
        .get("bucket.rescale")
        .is_some_and(|value| value != "false")
    {
        return Err("Paimon bucket rescaling is unsupported".into());
    }
    Ok(())
}

/// Load a filesystem-warehouse table through caller-supplied scoped FileIO.
/// Pass a previously resolved schema ID to avoid resolving a mutable head twice.
pub async fn load_table(
    file_io: FileIO,
    database: &str,
    table: &str,
    location: &str,
    limits: Limits,
) -> Result<Table, String> {
    limits.validate()?;
    // The scoped provider caps listing entries before FileIO collects this vector.
    let statuses = native(
        file_io
            .list_status(&format!("{}/schema", location.trim_end_matches('/')))
            .await,
        "schema discovery",
    )?;
    if statuses.len() > limits.manifest_entries {
        return Err("Paimon schema listing limit exceeded".into());
    }
    let schema_id = statuses
        .iter()
        .filter(|status| !status.is_dir)
        .filter_map(|status| {
            status
                .path
                .rsplit('/')
                .next()?
                .strip_prefix("schema-")?
                .parse::<i64>()
                .ok()
        })
        .max()
        .ok_or("Paimon table has no schema")?;
    filesystem_table(file_io, database, table, location, schema_id, limits).await
}

pub async fn filesystem_table(
    file_io: FileIO,
    database: &str,
    table: &str,
    location: &str,
    schema_id: i64,
    limits: Limits,
) -> Result<Table, String> {
    limits.validate()?;
    let manager = paimon::table::SchemaManager::new(file_io.clone(), location.to_owned());
    let bytes = bounded_metadata(
        &file_io,
        &manager.schema_path(schema_id),
        limits.metadata_bytes,
    )
    .await?;
    let schema: TableSchema =
        serde_json::from_slice(&bytes).map_err(|_| "Invalid Paimon schema JSON")?;
    if schema.id() != schema_id {
        return Err("Paimon schema identity mismatch".into());
    }
    validate_schema(&schema)?;
    native(
        Table::from_resolved_schema(
            file_io,
            Identifier::new(database, table),
            location.to_owned(),
            schema,
            "main",
        ),
        "table construction",
    )
}

pub async fn resolve(
    table: &Table,
    selector: &Selector,
    limits: Limits,
) -> Result<FrozenPaimon, String> {
    limits.validate()?;
    if table.schema().core_options().is_format_table() {
        return Err("Paimon format tables are unsupported".into());
    }
    validate_schema(table.schema())?;
    let snapshot = match selector {
        Selector::Current => match current_snapshot_id(table, limits).await? {
            Some(id) => Some(read_snapshot(table, id, limits).await?),
            None => None,
        },
        Selector::SnapshotId(id) => Some(read_snapshot(table, *id, limits).await?),
        Selector::Tag(tag) => {
            if tag.is_empty()
                || tag.contains('/')
                || tag.contains('\\')
                || tag == "."
                || tag == ".."
            {
                return Err("Invalid Paimon tag".into());
            }
            let path = table.tag_manager().tag_path(tag);
            let bytes = bounded_metadata(table.file_io(), &path, limits.metadata_bytes).await?;
            Some(serde_json::from_slice(&bytes).map_err(|_| "Invalid Paimon tag snapshot")?)
        }
    };
    resolve_snapshot(table, snapshot, limits).await
}

/// Freeze an authoritative catalog snapshot without consulting a filesystem head.
/// A REST empty snapshot stays empty even if unrelated warehouse snapshots exist.
pub async fn resolve_snapshot(
    table: &Table,
    snapshot: Option<Snapshot>,
    limits: Limits,
) -> Result<FrozenPaimon, String> {
    limits.validate()?;
    validate_schema(table.schema())?;
    let schema = if let Some(snapshot) = &snapshot {
        validate_snapshot(snapshot)?;
        if snapshot.schema_id() == table.schema().id() {
            table.schema().clone()
        } else {
            let bytes = bounded_metadata(
                table.file_io(),
                &table.schema_manager().schema_path(snapshot.schema_id()),
                limits.metadata_bytes,
            )
            .await?;
            let schema: TableSchema =
                serde_json::from_slice(&bytes).map_err(|_| "Invalid Paimon snapshot schema")?;
            if schema.id() != snapshot.schema_id() {
                return Err("Paimon snapshot schema identity mismatch".into());
            }
            schema
        }
    } else {
        table.schema().clone()
    };
    validate_schema(&schema)?;
    Ok(FrozenPaimon {
        reader_version: READER_VERSION.into(),
        database: table.identifier().database().into(),
        table: table.identifier().object().into(),
        location: table.location().into(),
        branch: table.branch().into(),
        schema,
        snapshot,
    })
}

/// Native read_hint collects the complete LATEST object; never call it here.
/// The scoped provider bounds listing size before FileIO collects its vector.
async fn current_snapshot_id(table: &Table, limits: Limits) -> Result<Option<i64>, String> {
    let directory = table.snapshot_manager().snapshot_dir();
    let hint_path = format!("{directory}/LATEST");
    let hint = native(table.file_io().new_input(&hint_path), "snapshot hint input")?;
    if native(hint.exists().await, "snapshot hint stat")? {
        // Decimal i64 plus whitespace fits comfortably in 64 bytes. Enforce the
        // bound on HEAD before reading, including for invalid hint contents.
        let bytes =
            bounded_metadata(table.file_io(), &hint_path, limits.metadata_bytes.min(64)).await?;
        let _hint_id = std::str::from_utf8(&bytes)
            .ok()
            .and_then(|value| value.trim().parse::<i64>().ok());
    }
    // A hint can be stale across expiration/commit gaps. Resolve from actual
    // committed snapshot objects rather than assuming the next ID is present.
    let statuses = native(
        table.file_io().list_status(&directory).await,
        "snapshot discovery",
    )?;
    if statuses.len() > limits.manifest_entries {
        return Err("Paimon snapshot listing limit exceeded".into());
    }
    Ok(statuses
        .iter()
        .filter(|status| !status.is_dir)
        .filter_map(|status| {
            let name = status.path.rsplit('/').next()?.strip_prefix("snapshot-")?;
            let id = name.parse::<i64>().ok()?;
            (id > 0 && id.to_string() == name).then_some(id)
        })
        .max())
}

fn validate_snapshot(snapshot: &Snapshot) -> Result<(), String> {
    if !(1..=3).contains(&snapshot.version()) || snapshot.id() <= 0 || snapshot.schema_id() < 0 {
        return Err("Unsupported Paimon snapshot version or identity".into());
    }
    Ok(())
}

async fn read_snapshot(table: &Table, id: i64, limits: Limits) -> Result<Snapshot, String> {
    if id <= 0 {
        return Err("Paimon snapshot ID must be positive".into());
    }
    let bytes = bounded_metadata(
        table.file_io(),
        &table.snapshot_manager().snapshot_path(id),
        limits.metadata_bytes,
    )
    .await?;
    let snapshot: Snapshot =
        serde_json::from_slice(&bytes).map_err(|_| "Invalid Paimon snapshot JSON")?;
    validate_snapshot(&snapshot)?;
    if snapshot.id() != id {
        return Err("Paimon snapshot identity mismatch".into());
    }
    Ok(snapshot)
}

pub fn restore(file_io: FileIO, frozen: &FrozenPaimon, limits: Limits) -> Result<Table, String> {
    limits.validate()?;
    if frozen.reader_version != READER_VERSION {
        return Err("Unsupported Paimon reader version".into());
    }
    validate_schema(&frozen.schema)?;
    if let Some(snapshot) = &frozen.snapshot {
        validate_snapshot(snapshot)?;
    }
    if frozen
        .snapshot
        .as_ref()
        .is_some_and(|snapshot| snapshot.schema_id() != frozen.schema.id())
    {
        return Err("Paimon frozen schema/snapshot mismatch".into());
    }
    let mut source_options = frozen.schema.options().clone();
    for name in [
        "scan.snapshot-id",
        "scan.tag-name",
        "scan.timestamp",
        "scan.timestamp-millis",
        "scan.watermark",
        "scan.version",
    ] {
        source_options.remove(name);
    }
    let schema = frozen.schema.copy_with_replaced_options(source_options);
    let table = native(
        Table::from_resolved_schema(
            file_io,
            Identifier::new(&frozen.database, &frozen.table),
            frozen.location.clone(),
            schema,
            &frozen.branch,
        ),
        "restore",
    )?;
    // DV defaults otherwise expose only compacted rows and silently omit level zero.
    let options = HashMap::from([
        ("deletion-vectors.merge-on-read".into(), "true".into()),
        ("read.batch-size".into(), limits.batch_rows.to_string()),
        ("read.parquet.row-group.parallelism".into(), "1".into()),
        ("file-index.read.enabled".into(), "false".into()),
    ]);
    let table = table.copy_with_options(options);
    Ok(match &frozen.snapshot {
        Some(snapshot) => table.copy_with_pinned_snapshot(snapshot),
        None => table,
    })
}

async fn bounded_metadata(file_io: &FileIO, path: &str, maximum: u64) -> Result<Vec<u8>, String> {
    let input = native(file_io.new_input(path), "metadata input")?;
    let status = native(input.metadata().await, "metadata stat")?;
    if status.is_dir || status.size > maximum {
        return Err("Paimon metadata byte limit exceeded".into());
    }
    let reader = native(input.reader().await, "metadata reader")?;
    let bytes = native(reader.read(0..status.size).await, "metadata read")?;
    if bytes.len() as u64 != status.size {
        return Err("Paimon metadata size changed".into());
    }
    Ok(bytes.to_vec())
}

/// Preflight manifest sizes and declared entry counts before native planning.
/// Transport must independently enforce immutable/conditional reads and byte caps.
async fn preflight(table: &Table, snapshot: &Snapshot, limits: Limits) -> Result<(), String> {
    let mut bytes_left = limits.metadata_bytes;
    let mut entries_left = limits.manifest_entries;
    let mut decoded_left = limits.metadata_bytes;
    let mut decoded_entries_left = limits.manifest_entries;
    for name in [
        snapshot.base_manifest_list(),
        snapshot.delta_manifest_list(),
    ] {
        if name.is_empty() {
            continue;
        }
        if name.contains('/') || name.contains('\\') || name == "." || name == ".." {
            return Err("Invalid Paimon manifest name".into());
        }
        let path = format!("{}/manifest/{name}", table.location().trim_end_matches('/'));
        let bytes = bounded_metadata(table.file_io(), &path, bytes_left).await?;
        bytes_left = bytes_left
            .checked_sub(bytes.len() as u64)
            .ok_or("Paimon metadata byte limit exceeded")?;
        avro_budget(&bytes, &mut decoded_left, &mut decoded_entries_left)?;
        let manifests = apache_avro::Reader::new(bytes.as_slice())
            .map_err(|_| "Invalid Paimon manifest list")?;
        let mut manifest_count = 0_usize;
        for value in manifests {
            manifest_count += 1;
            if manifest_count > limits.manifest_entries {
                return Err("Paimon manifest count limit exceeded".into());
            }
            let value = value.map_err(|_| "Invalid Paimon manifest record")?;
            let manifest: ManifestFileMeta =
                apache_avro::from_value(&value).map_err(|_| "Invalid Paimon manifest metadata")?;
            let entries = manifest
                .num_added_files()
                .checked_add(manifest.num_deleted_files())
                .and_then(|count| usize::try_from(count).ok())
                .ok_or("Invalid Paimon manifest entry count")?;
            entries_left = entries_left
                .checked_sub(entries)
                .ok_or("Paimon manifest entry limit exceeded")?;
            let size =
                u64::try_from(manifest.file_size()).map_err(|_| "Invalid Paimon manifest size")?;
            bytes_left = bytes_left
                .checked_sub(size)
                .ok_or("Paimon metadata byte limit exceeded")?;
            let name = manifest.file_name();
            if name.contains('/') || name.contains('\\') || name == "." || name == ".." {
                return Err("Invalid Paimon manifest file name".into());
            }
            let path = format!("{}/manifest/{name}", table.location().trim_end_matches('/'));
            let manifest_bytes = bounded_metadata(table.file_io(), &path, size).await?;
            if manifest_bytes.len() as u64 != size {
                return Err("Paimon manifest size identity mismatch".into());
            }
            avro_budget(
                &manifest_bytes,
                &mut decoded_left,
                &mut decoded_entries_left,
            )?;
        }
    }
    if let Some(name) = snapshot.index_manifest() {
        if name.contains('/') || name.contains('\\') || name == "." || name == ".." {
            return Err("Invalid Paimon index manifest name".into());
        }
        let path = format!("{}/manifest/{name}", table.location().trim_end_matches('/'));
        let bytes = bounded_metadata(table.file_io(), &path, bytes_left).await?;
        avro_budget(&bytes, &mut decoded_left, &mut decoded_entries_left)?;
    }
    Ok(())
}

pub async fn plan(
    table: &Table,
    frozen: &FrozenPaimon,
    limits: Limits,
) -> Result<Vec<Vec<u8>>, String> {
    limits.validate()?;
    let Some(snapshot) = &frozen.snapshot else {
        return Ok(Vec::new());
    };
    if table.travel_snapshot() != Some(snapshot) {
        return Err("Paimon planning requires restored frozen snapshot".into());
    }
    preflight(table, snapshot, limits).await?;
    let plan = native(
        table.new_read_builder().new_scan().plan().await,
        "logical scan planning",
    )?;
    if plan.snapshot_id() != Some(snapshot.id()) {
        return Err("Paimon planned snapshot mismatch".into());
    }
    if plan.splits().len() > limits.splits {
        return Err("Paimon split count limit exceeded".into());
    }
    let mut serialized = Vec::new();
    for split in plan.splits() {
        validate_split(split, snapshot.id(), limits)?;
        pin_split_objects(table, split, limits).await?;
        serialized.push(native(split.serialize(), "split serialization")?);
    }
    Ok(serialized)
}

/// Head every file before persisting the plan; scoped storage records immutable
/// object identities for worker retry. Never postpone first observation to read.
async fn pin_split_objects(table: &Table, split: &DataSplit, limits: Limits) -> Result<(), String> {
    for file in split.data_files() {
        let path = split.data_file_path(file);
        let input = native(table.file_io().new_input(&path), "data file input")?;
        let status = native(input.metadata().await, "data file identity")?;
        if status.is_dir
            || status.size
                != u64::try_from(file.file_size).map_err(|_| "Unknown Paimon data file size")?
        {
            return Err("Paimon data file size identity mismatch".into());
        }
        if file.schema_id != table.schema().id() {
            let path = table.schema_manager().schema_path(file.schema_id);
            let bytes = bounded_metadata(table.file_io(), &path, limits.metadata_bytes).await?;
            let schema: TableSchema = serde_json::from_slice(&bytes)
                .map_err(|_| "Invalid Paimon historical file schema")?;
            if schema.id() != file.schema_id {
                return Err("Paimon file schema identity mismatch".into());
            }
            validate_schema(&schema)?;
        }
    }
    if let Some(deletions) = split.data_deletion_files() {
        for deletion in deletions.iter().flatten() {
            let input = native(
                table.file_io().new_input(deletion.path()),
                "deletion-vector input",
            )?;
            let status = native(input.metadata().await, "deletion-vector identity")?;
            if status.is_dir || status.size > limits.delete_bytes {
                return Err("Paimon deletion-vector byte limit exceeded".into());
            }
            let offset = u64::try_from(deletion.offset())
                .map_err(|_| "Invalid Paimon deletion-vector offset")?;
            let length = u64::try_from(deletion.length())
                .map_err(|_| "Invalid Paimon deletion-vector length")?;
            if offset
                .checked_add(length)
                .is_none_or(|end| end > status.size)
            {
                return Err("Paimon deletion-vector range mismatch".into());
            }
        }
    }
    Ok(())
}

fn validate_split(split: &DataSplit, snapshot_id: i64, limits: Limits) -> Result<(), String> {
    if split.snapshot_id() != snapshot_id || split.is_streaming() {
        return Err("Paimon split identity mismatch".into());
    }
    if split.data_files().len() > limits.split_files {
        return Err("Paimon split file limit exceeded".into());
    }
    let mut bytes = 0_u64;
    for file in split.data_files() {
        if !file.file_name.ends_with(".parquet") {
            return Err("Paimon requires Parquet data files".into());
        }
        bytes = bytes
            .checked_add(
                u64::try_from(file.file_size).map_err(|_| "Unknown Paimon data file size")?,
            )
            .ok_or("Paimon split size overflow")?;
    }
    if let Some(deletions) = split.data_deletion_files() {
        let mut encoded_delete_bytes = 0_u64;
        let mut decoded_delete_bytes = 0_u64;
        for deletion in deletions.iter().flatten() {
            let length = u64::try_from(deletion.length())
                .map_err(|_| "Invalid Paimon deletion-vector size")?;
            let cardinality = deletion
                .cardinality()
                .and_then(|value| u64::try_from(value).ok())
                .ok_or("Paimon deletion-vector cardinality must be known and nonnegative")?;
            // The upstream ResourceContext does not charge native Roaring state.
            // Cover raw buffers, sparse-container overhead, temporary run arrays
            // and per-vector bookkeeping before the native bitmap is decoded.
            // A retained run need not expand, but the cardinality upper estimate
            // deliberately rejects dense vectors that cannot be proven affordable.
            let framed = length
                .checked_add(8)
                .ok_or("Paimon deletion-vector size overflow")?;
            let decoded = cardinality
                .checked_mul(4)
                .ok_or("Paimon deletion-vector state estimate overflow")?
                .max(
                    framed
                        .checked_mul(8)
                        .ok_or("Paimon deletion-vector state estimate overflow")?,
                )
                .checked_add(512)
                .ok_or("Paimon deletion-vector state estimate overflow")?;
            encoded_delete_bytes = encoded_delete_bytes
                .checked_add(framed)
                .ok_or("Paimon deletion-vector size overflow")?;
            decoded_delete_bytes = decoded_delete_bytes
                .checked_add(decoded)
                .ok_or("Paimon deletion-vector state estimate overflow")?;
        }
        if decoded_delete_bytes > limits.delete_bytes {
            return Err(
                "Paimon deletion-vector decoded-state byte limit exceeded before read".into(),
            );
        }
        bytes = bytes
            .checked_add(encoded_delete_bytes)
            .ok_or("Paimon split size overflow")?;
    }
    if bytes > limits.split_bytes {
        return Err("Paimon whole-split byte limit exceeded before read".into());
    }
    Ok(())
}

pub fn read(
    table: &Table,
    frozen: &FrozenPaimon,
    split_bytes: &[u8],
    projection: &[&str],
    limits: Limits,
) -> Result<BoxStream<'static, Result<RecordBatch, String>>, String> {
    limits.validate()?;
    validate_schema(table.schema())?;
    let snapshot = frozen
        .snapshot
        .as_ref()
        .ok_or("Empty Paimon snapshot has no splits")?;
    if table.travel_snapshot() != Some(snapshot) {
        return Err("Paimon read requires restored frozen snapshot".into());
    }
    if split_bytes.len() as u64 > limits.metadata_bytes {
        return Err("Paimon split metadata limit exceeded".into());
    }
    let split = native(DataSplit::deserialize(split_bytes), "split decode")?;
    validate_split(&split, snapshot.id(), limits)?;
    let resources = native(
        ResourceContext::builder()
            .memory_limit(limits.decoder_bytes)
            .build(),
        "resource configuration",
    )?;
    let mut builder = table.new_read_builder();
    builder.with_resources(resources);
    native(builder.with_projection(projection), "projection")?;
    let reader = native(builder.new_read(), "logical reader")?;
    let stream = native(reader.to_arrow(&[split]), "logical read")?;
    Ok(stream
        .map(move |result| {
            let batch = native(result, "logical batch")?;
            if batch.num_rows() > limits.batch_rows
                || batch.get_array_memory_size() > limits.batch_bytes
            {
                return Err("Paimon logical batch limit exceeded".into());
            }
            Ok(batch)
        })
        .boxed())
}

/// Logical schema uses historical field IDs/names from the frozen snapshot.
pub fn schema(frozen: &FrozenPaimon) -> Result<arrow::datatypes::SchemaRef, String> {
    validate_schema(&frozen.schema)?;
    native(
        paimon::arrow::build_target_arrow_schema(frozen.schema.fields()),
        "Arrow schema mapping",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::{
        array::Int32Array,
        datatypes::{DataType as ArrowType, Field, Schema as ArrowSchema},
    };
    use futures::TryStreamExt;
    use paimon::{
        CatalogFactory, Options,
        spec::{DataType, IntType, Schema},
    };
    use std::sync::Arc;

    fn batch(rows: &[(i32, i32, i32, i32)]) -> RecordBatch {
        let mut fields = ["id", "value", "seq"]
            .map(|name| Field::new(name, ArrowType::Int32, false))
            .to_vec();
        fields.push(Field::new("kind", ArrowType::Utf8, false));
        let mut columns: Vec<arrow::array::ArrayRef> = (0..3)
            .map(|index| {
                Arc::new(Int32Array::from(
                    rows.iter()
                        .map(|row| match index {
                            0 => row.0,
                            1 => row.1,
                            _ => row.2,
                        })
                        .collect::<Vec<_>>(),
                )) as _
            })
            .collect();
        columns.push(Arc::new(arrow::array::StringArray::from(
            rows.iter()
                .map(|row| if row.3 == 2 { "-D" } else { "+I" })
                .collect::<Vec<_>>(),
        )));
        RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), columns).unwrap()
    }
    async fn fixture(primary_key: bool, dv: bool) -> (tempfile::TempDir, Table) {
        let dir = tempfile::tempdir().unwrap();
        let mut options = Options::new();
        options.set("warehouse", dir.path().to_str().unwrap());
        let catalog = CatalogFactory::create(options).await.unwrap();
        catalog
            .create_database("db", false, HashMap::new())
            .await
            .unwrap();
        let mut schema = Schema::builder()
            .option("file.format", "parquet")
            .option("bucket", "1");
        for name in ["id", "value", "seq"] {
            schema = schema.column(name, DataType::Int(IntType::new()));
        }
        schema = schema.column(
            "kind",
            DataType::VarChar(paimon::spec::VarCharType::string_type()),
        );
        if !primary_key {
            schema = schema.option("bucket-key", "id");
        }
        if primary_key {
            schema = schema
                .primary_key(["id"])
                .option("sequence.field", "seq")
                .option("rowkind.field", "kind");
        }
        if dv {
            schema = schema.option("deletion-vectors.enabled", "true");
        }
        let identifier = Identifier::new("db", "t");
        catalog
            .create_table(&identifier, schema.build().unwrap(), false)
            .await
            .unwrap();
        (dir, catalog.get_table(&identifier).await.unwrap())
    }
    async fn commit(table: &Table, rows: &[(i32, i32, i32, i32)]) {
        let builder = table.new_write_builder();
        let mut writer = builder.new_write().unwrap();
        writer.write_arrow_batch(&batch(rows)).await.unwrap();
        let messages = writer.prepare_commit().await.unwrap();
        builder.new_commit().commit(messages).await.unwrap();
        writer.close().await;
    }
    async fn rows(table: &Table, frozen: &FrozenPaimon) -> Vec<(i32, i32)> {
        let limits = Limits::default();
        let table = restore(table.file_io().clone(), frozen, limits).unwrap();
        let mut result = Vec::new();
        for split in plan(&table, frozen, limits).await.unwrap() {
            for batch in read(&table, frozen, &split, &["id", "value"], limits)
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap()
            {
                let ids = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                let values = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                result.extend((0..batch.num_rows()).map(|i| (ids.value(i), values.value(i))));
            }
        }
        result.sort_unstable();
        result
    }
    #[tokio::test]
    async fn append_empty_frozen_current_and_explicit_snapshot() {
        let (_dir, table) = fixture(false, false).await;
        let limits = Limits::default();
        let empty = resolve(&table, &Selector::Current, limits).await.unwrap();
        assert!(empty.snapshot.is_none());
        commit(&table, &[(1, 10, 0, 0)]).await;
        assert_eq!(rows(&table, &empty).await, Vec::new());
        let catalog_empty = resolve_snapshot(&table, None, limits).await.unwrap();
        assert_eq!(rows(&table, &catalog_empty).await, Vec::new());
        let catalog_snapshot = table.snapshot_manager().get_snapshot(1).await.unwrap();
        let catalog_frozen = resolve_snapshot(&table, Some(catalog_snapshot), limits)
            .await
            .unwrap();
        assert_eq!(rows(&table, &catalog_frozen).await, vec![(1, 10)]);
        let frozen = resolve(&table, &Selector::SnapshotId(1), limits)
            .await
            .unwrap();
        commit(&table, &[(2, 20, 0, 0)]).await;
        let catalog_snapshot = table.snapshot_manager().get_snapshot(1).await.unwrap();
        let catalog_frozen = resolve_snapshot(&table, Some(catalog_snapshot), limits)
            .await
            .unwrap();
        assert_eq!(rows(&table, &catalog_frozen).await, vec![(1, 10)]);
        assert_eq!(
            rows(
                &table,
                &resolve_snapshot(&table, None, limits).await.unwrap()
            )
            .await,
            Vec::new()
        );
        assert_eq!(rows(&table, &frozen).await, vec![(1, 10)]);
        let latest = resolve(&table, &Selector::Current, limits).await.unwrap();
        assert_eq!(rows(&table, &latest).await, vec![(1, 10), (2, 20)]);
        assert!(
            resolve(&table, &Selector::SnapshotId(999), limits)
                .await
                .is_err()
        );
    }
    #[tokio::test]
    async fn deduplicate_level_zero_sequence_delete_and_tag_pin() {
        for dv in [false, true] {
            let (_dir, table) = fixture(true, dv).await;
            let limits = Limits::default();
            commit(&table, &[(1, 10, 10, 0), (2, 20, 10, 0)]).await;
            commit(&table, &[(1, 11, 11, 0), (2, 0, 11, 2), (3, 30, 11, 0)]).await;
            // An older business sequence committed later must not overwrite value 11.
            commit(&table, &[(1, 9, 9, 0)]).await;
            let frozen = resolve(&table, &Selector::Current, limits).await.unwrap();
            table
                .tag_manager()
                .create("pinned", frozen.snapshot.as_ref().unwrap())
                .await
                .unwrap();
            let tagged = resolve(&table, &Selector::Tag("pinned".into()), limits)
                .await
                .unwrap();
            assert_eq!(rows(&table, &tagged).await, vec![(1, 11), (3, 30)]);
            commit(&table, &[(1, 12, 12, 0)]).await;
            assert_eq!(rows(&table, &tagged).await, vec![(1, 11), (3, 30)]);
            assert_eq!(
                rows(
                    &table,
                    &resolve(&table, &Selector::Current, limits).await.unwrap()
                )
                .await,
                vec![(1, 12), (3, 30)]
            );
            let restored = restore(table.file_io().clone(), &tagged, limits).unwrap();
            let mut tiny = limits;
            tiny.split_bytes = 1;
            assert!(
                plan(&restored, &tagged, tiny)
                    .await
                    .unwrap_err()
                    .contains("byte limit")
            );
        }
    }
    #[tokio::test]
    async fn frozen_merge_replays_with_only_its_pinned_objects() {
        use crate::{FrozenSplit, freeze_split, planning_io, storage_binding};
        use base64::Engine as _;
        use object_store::{ObjectStoreExt, memory::InMemory, path::Path};
        use prokrust_connector_sdk::lakehouse::{ScopedStore, SourceStorage};
        use std::collections::{BTreeMap, BTreeSet};

        let (dir, table) = fixture(true, false).await;
        commit(&table, &[(1, 10, 10, 0), (2, 20, 10, 0)]).await;
        commit(&table, &[(1, 11, 11, 0), (2, 0, 11, 2), (3, 30, 11, 0)]).await;
        commit(&table, &[(1, 9, 9, 0)]).await;
        let store = Arc::new(InMemory::new());
        let mut paths = vec![dir.path().to_owned()];
        while let Some(path) = paths.pop() {
            if path.is_dir() {
                paths.extend(
                    std::fs::read_dir(&path)
                        .unwrap()
                        .map(|entry| entry.unwrap().path()),
                );
            } else {
                let relative = path.strip_prefix(dir.path()).unwrap().to_str().unwrap();
                store
                    .put(
                        &Path::parse(format!("warehouse/{relative}")).unwrap(),
                        std::fs::read(path).unwrap().into(),
                    )
                    .await
                    .unwrap();
            }
        }
        let source = ScopedStore::with_store(
            SourceStorage {
                backend: "gcs".into(),
                bucket: "paimon-fixture".into(),
                prefix: "warehouse/".into(),
                expected_principal: "test@example.iam.gserviceaccount.com".into(),
                region: None,
            },
            store.clone(),
        )
        .unwrap();
        let limits = Limits::default();
        let io = planning_io(&source).unwrap();
        let table = load_table(
            io.file_io.clone(),
            "db",
            "t",
            "gs://paimon-fixture/warehouse/db.db/t",
            limits,
        )
        .await
        .unwrap();
        let frozen = resolve(&table, &Selector::Current, limits).await.unwrap();
        let table = restore(io.file_io.clone(), &frozen, limits).unwrap();
        let splits = plan(&table, &frozen, limits).await.unwrap();
        let by_path: BTreeMap<_, _> = io
            .inventory()
            .unwrap()
            .into_iter()
            .map(|pin| (pin.uri.clone(), pin))
            .collect();
        let mut seen = BTreeSet::new();
        let mut output = Vec::new();
        for bytes in splits {
            let planned = freeze_split(&table, &frozen, bytes, &by_path, &mut seen).unwrap();
            let encoded = serde_json::to_vec(&planned).unwrap();
            let partition: FrozenSplit = serde_json::from_slice(&encoded).unwrap();
            let io = crate::storage::scoped_stage_storage(
                vec![storage_binding(&source)],
                Default::default(),
                &partition.pins,
            )
            .unwrap();
            let replica = restore(io.file_io, &partition.table, limits).unwrap();
            let bytes = base64::engine::general_purpose::STANDARD
                .decode(partition.split)
                .unwrap();
            let batches = read(&replica, &partition.table, &bytes, &["id", "value"], limits)
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            for batch in batches {
                let ids = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                let values = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                output.extend(
                    (0..batch.num_rows()).map(|index| (ids.value(index), values.value(index))),
                );
            }
        }
        output.sort_unstable();
        assert_eq!(output, [(1, 11), (3, 30)]);
    }

    #[tokio::test]
    async fn snapshot_schema_evolution_maps_stable_field_ids_across_files() {
        use arrow::array::{Array, StringArray};
        use paimon::spec::{ColumnMove, SchemaChange};
        let (dir, original) = fixture(true, false).await;
        let limits = Limits::default();
        commit(&original, &[(1, 10, 10, 0), (2, 20, 10, 0)]).await;
        let original_frozen = resolve(&original, &Selector::Current, limits)
            .await
            .unwrap();
        let original_value_id = original
            .schema()
            .fields()
            .iter()
            .find(|field| field.name() == "value")
            .unwrap()
            .id();
        let mut options = Options::new();
        options.set("warehouse", dir.path().to_str().unwrap());
        let catalog = CatalogFactory::create(options).await.unwrap();
        let identifier = Identifier::new("db", "t");
        catalog
            .alter_table(
                &identifier,
                vec![
                    SchemaChange::rename_column("value".into(), "amount".into()),
                    SchemaChange::update_column_position(ColumnMove::move_first("amount".into())),
                    SchemaChange::add_column("extra".into(), DataType::Int(IntType::new())),
                ],
                false,
            )
            .await
            .unwrap();
        let evolved = catalog.get_table(&identifier).await.unwrap();
        assert_eq!(evolved.schema().fields()[0].name(), "amount");
        assert_eq!(evolved.schema().fields()[0].id(), original_value_id);
        assert!(evolved.schema().id() > original.schema().id());
        let evolved_batch = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![
                Field::new("amount", ArrowType::Int32, false),
                Field::new("id", ArrowType::Int32, false),
                Field::new("seq", ArrowType::Int32, false),
                Field::new("kind", ArrowType::Utf8, false),
                Field::new("extra", ArrowType::Int32, true),
            ])),
            vec![
                Arc::new(Int32Array::from(vec![11, 30])),
                Arc::new(Int32Array::from(vec![1, 3])),
                Arc::new(Int32Array::from(vec![11, 11])),
                Arc::new(StringArray::from(vec!["+I", "+I"])),
                Arc::new(Int32Array::from(vec![Some(100), Some(300)])),
            ],
        )
        .unwrap();
        let builder = evolved.new_write_builder();
        let mut writer = builder.new_write().unwrap();
        writer.write_arrow_batch(&evolved_batch).await.unwrap();
        builder
            .new_commit()
            .commit(writer.prepare_commit().await.unwrap())
            .await
            .unwrap();
        writer.close().await;
        let frozen = resolve(&evolved, &Selector::Current, limits).await.unwrap();
        assert_eq!(frozen.schema.id(), evolved.schema().id());
        let restored = restore(evolved.file_io().clone(), &frozen, limits).unwrap();
        let splits = plan(&restored, &frozen, limits).await.unwrap();
        let schema_ids = splits
            .iter()
            .flat_map(|bytes| {
                DataSplit::deserialize(bytes)
                    .unwrap()
                    .data_files()
                    .iter()
                    .map(|file| file.schema_id)
                    .collect::<Vec<_>>()
            })
            .collect::<std::collections::BTreeSet<_>>();
        assert!(schema_ids.contains(&original.schema().id()));
        assert!(schema_ids.contains(&evolved.schema().id()));
        let mut result = Vec::new();
        for split in splits {
            for batch in read(
                &restored,
                &frozen,
                &split,
                &["id", "amount", "extra"],
                limits,
            )
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            {
                let ids = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                let amounts = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                let extras = batch
                    .column(2)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                result.extend((0..batch.num_rows()).map(|index| {
                    (
                        ids.value(index),
                        amounts.value(index),
                        (!extras.is_null(index)).then(|| extras.value(index)),
                    )
                }));
            }
        }
        result.sort_unstable();
        assert_eq!(
            result,
            vec![(1, 11, Some(100)), (2, 20, None), (3, 30, Some(300))]
        );
        let historical = resolve(
            &evolved,
            &Selector::SnapshotId(original_frozen.snapshot.as_ref().unwrap().id()),
            limits,
        )
        .await
        .unwrap();
        assert_eq!(historical.schema.id(), original.schema().id());
        assert!(
            historical
                .schema
                .fields()
                .iter()
                .any(|field| field.name() == "value" && field.id() == original_value_id)
        );
        assert!(
            !historical
                .schema
                .fields()
                .iter()
                .any(|field| field.name() == "amount" || field.name() == "extra")
        );
        assert_eq!(rows(&evolved, &historical).await, vec![(1, 10), (2, 20)]);
        assert_eq!(
            rows(&evolved, &original_frozen).await,
            vec![(1, 10), (2, 20)]
        );
    }
    #[tokio::test]
    async fn projection_preserves_hidden_merge_keys_sequences_and_deletes() {
        for dv in [false, true] {
            let (_dir, table) = fixture(true, dv).await;
            let limits = Limits::default();
            commit(&table, &[(1, 10, 10, 0), (2, 20, 10, 0)]).await;
            commit(&table, &[(1, 11, 11, 0), (2, 0, 11, 2), (3, 30, 11, 0)]).await;
            // Business sequence, rather than latest physical commit, determines value.
            commit(&table, &[(1, 9, 9, 0)]).await;
            let frozen = resolve(&table, &Selector::Current, limits).await.unwrap();
            let restored = restore(table.file_io().clone(), &frozen, limits).unwrap();
            let splits = plan(&restored, &frozen, limits).await.unwrap();
            assert!(splits.iter().any(|bytes| {
                DataSplit::deserialize(bytes)
                    .unwrap()
                    .data_files()
                    .iter()
                    .any(|file| file.level == 0)
            }));
            let mut values = Vec::new();
            for split in splits {
                let batches = read(&restored, &frozen, &split, &["value"], limits)
                    .unwrap()
                    .try_collect::<Vec<_>>()
                    .await
                    .unwrap();
                for batch in batches {
                    assert_eq!(batch.num_columns(), 1);
                    assert_eq!(batch.schema().field(0).name(), "value");
                    let array = batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .unwrap();
                    values.extend((0..batch.num_rows()).map(|index| array.value(index)));
                }
            }
            values.sort_unstable();
            assert_eq!(
                values,
                vec![11, 30],
                "projection must preserve logical merge/delete semantics, dv={dv}"
            );
        }
    }
    #[tokio::test]
    async fn deletion_vector_filters_physical_rows_before_merge() {
        let (_dir, table) = fixture(true, true).await;
        commit(&table, &[(1, 10, 10, 0), (2, 20, 10, 0)]).await;
        let limits = Limits::default();
        let frozen = resolve(&table, &Selector::Current, limits).await.unwrap();
        let restored = restore(table.file_io().clone(), &frozen, limits).unwrap();
        let planned = plan(&restored, &frozen, limits).await.unwrap();
        assert_eq!(planned.len(), 1);
        let original = DataSplit::deserialize(&planned[0]).unwrap();
        assert_eq!(original.data_files().len(), 1);
        // Java BitmapDeletionVector v1, portable Roaring32 containing position 1.
        let payload = vec![
            0, 0, 0, 22, 94, 67, 242, 208, 58, 48, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 16, 0, 0, 0, 1, 0,
            250, 43, 81, 146,
        ];
        let path = format!("{}/index/prokrust-fixture-dv", table.location());
        table
            .file_io()
            .mkdirs(&format!("{}/index", table.location()))
            .await
            .unwrap();
        table
            .file_io()
            .new_output(&path)
            .unwrap()
            .write(payload.into())
            .await
            .unwrap();
        let split = paimon::table::DataSplitBuilder::new()
            .with_snapshot(original.snapshot_id())
            .with_partition(original.partition().clone())
            .with_bucket(original.bucket())
            .with_bucket_path(original.bucket_path().into())
            .with_total_buckets(original.total_buckets())
            .with_data_files(original.data_files().to_vec())
            .with_data_deletion_files(vec![Some(paimon::table::DeletionFile::new(
                path,
                0,
                22,
                Some(1),
            ))])
            .build()
            .unwrap();
        let mut tiny_delete = limits;
        tiny_delete.delete_bytes = 1;
        assert!(
            read(
                &restored,
                &frozen,
                &split.serialize().unwrap(),
                &["id", "value"],
                tiny_delete
            )
            .is_err()
        );
        let batches = read(
            &restored,
            &frozen,
            &split.serialize().unwrap(),
            &["id", "value"],
            limits,
        )
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        let ids = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(ids.value(0), 1);
    }
    #[tokio::test]
    async fn deletion_vector_state_cap_rejects_unknown_or_large_cardinality_before_read() {
        let (_dir, table) = fixture(true, true).await;
        commit(&table, &[(1, 10, 10, 0), (2, 20, 10, 0)]).await;
        let limits = Limits::default();
        let frozen = resolve(&table, &Selector::Current, limits).await.unwrap();
        let restored = restore(table.file_io().clone(), &frozen, limits).unwrap();
        let planned = plan(&restored, &frozen, limits).await.unwrap();
        let original = DataSplit::deserialize(&planned[0]).unwrap();
        for (cardinality, expected_error) in [
            (None, "cardinality"),
            (Some(-1), "cardinality"),
            (Some(100_000_000), "decoded-state"),
        ] {
            // Tiny encoded DV, deliberately nonexistent: validation must reject
            // before the native reader can access or allocate this bitmap.
            let split = paimon::table::DataSplitBuilder::new()
                .with_snapshot(original.snapshot_id())
                .with_partition(original.partition().clone())
                .with_bucket(original.bucket())
                .with_bucket_path(original.bucket_path().into())
                .with_total_buckets(original.total_buckets())
                .with_data_files(original.data_files().to_vec())
                .with_data_deletion_files(vec![Some(paimon::table::DeletionFile::new(
                    format!("{}/index/not-read", table.location()),
                    0,
                    22,
                    cardinality,
                ))])
                .build()
                .unwrap();
            let mut bounded = limits;
            bounded.delete_bytes = 1024;
            let error = match read(
                &restored,
                &frozen,
                &split.serialize().unwrap(),
                &["id", "value"],
                bounded,
            ) {
                Err(error) => error,
                Ok(_) => {
                    panic!("unproven DV memory must be rejected before native reader creation")
                }
            };
            assert!(error.contains(expected_error), "unexpected error: {error}");
        }
    }
    #[tokio::test]
    async fn latest_hint_is_bounded_and_stale_invalid_hints_use_committed_objects() {
        let (_dir, table) = fixture(false, false).await;
        commit(&table, &[(1, 10, 0, 0)]).await;
        commit(&table, &[(2, 20, 0, 0)]).await;
        let path = format!("{}/LATEST", table.snapshot_manager().snapshot_dir());
        for hint in ["1", "invalid", "9223372036854775807"] {
            table
                .file_io()
                .new_output(&path)
                .unwrap()
                .write(bytes::Bytes::copy_from_slice(hint.as_bytes()))
                .await
                .unwrap();
            let frozen = resolve(&table, &Selector::Current, Limits::default())
                .await
                .unwrap();
            assert_eq!(frozen.snapshot.as_ref().unwrap().id(), 2);
        }
        table
            .file_io()
            .new_output(&path)
            .unwrap()
            .write(bytes::Bytes::from(vec![b'9'; 65]))
            .await
            .unwrap();
        // bounded_metadata rejects the HEAD size before constructing its reader.
        let error = resolve(&table, &Selector::Current, Limits::default())
            .await
            .unwrap_err();
        assert!(error.contains("metadata byte limit"));
    }

    #[tokio::test]
    async fn blob_fields_nested_types_and_resolution_options_fail_before_source_io() {
        use paimon::spec::{ArrayType, BlobType, DataField, MapType, MultisetType, RowType};
        let (_dir, table) = fixture(true, false).await;
        let blob = DataType::Blob(BlobType::new());
        for typ in [
            blob.clone(),
            DataType::Array(ArrayType::new(blob.clone())),
            DataType::Map(MapType::new(DataType::Int(IntType::new()), blob.clone())),
            DataType::Multiset(MultisetType::new(blob.clone())),
            DataType::Row(RowType::new(vec![DataField::new(
                10,
                "nested".into(),
                blob,
            )])),
        ] {
            let mut encoded = serde_json::to_value(table.schema()).unwrap();
            encoded["fields"][1]["type"] = serde_json::to_value(typ).unwrap();
            let schema: TableSchema = serde_json::from_value(encoded).unwrap();
            assert!(validate_schema(&schema).unwrap_err().contains("BLOB"));
        }
        for option in [
            "blob-field",
            "blob-descriptor-field",
            "blob-as-descriptor",
            "blob-view.resolve.enabled",
            "video-frame-field",
        ] {
            let schema = table
                .schema()
                .copy_with_options(HashMap::from([(option.into(), "value".into())]));
            assert!(validate_schema(&schema).unwrap_err().contains("BLOB"));
        }
    }
    #[tokio::test]
    async fn rejects_unsupported_merge_and_scope_leaking_options() {
        let (_dir, table) = fixture(true, false).await;
        for (key, value) in [
            ("merge-engine", "partial-update"),
            ("bucket", "-1"),
            ("file.format", "orc"),
            ("s3.secret-key", "do-not-print-me"),
        ] {
            let changed = table.copy_with_options(HashMap::from([(key.into(), value.into())]));
            let error = resolve(&changed, &Selector::Current, Limits::default())
                .await
                .unwrap_err();
            assert!(!error.contains("do-not-print-me"));
        }
    }
}

#[cfg(test)]
mod metadata_tests {
    use super::*;
    #[test]
    fn rejects_compressed_metadata_expansion_before_native_decode() {
        let schema = apache_avro::Schema::parse_str(
            r#"{"type":"record","name":"t","fields":[{"name":"v","type":"string"}]}"#,
        )
        .unwrap();
        let mut writer = apache_avro::Writer::with_codec(
            &schema,
            Vec::new(),
            apache_avro::Codec::Deflate(Default::default()),
        );
        writer
            .append(apache_avro::types::Value::Record(vec![(
                "v".into(),
                apache_avro::types::Value::String("x".repeat(100_000)),
            )]))
            .unwrap();
        let bytes = writer.into_inner().unwrap();
        assert!(bytes.len() < 1024);
        let error = avro_budget(&bytes, &mut 1024, &mut 10).unwrap_err();
        assert!(error.contains("decompressed metadata"));
        avro_budget(&bytes, &mut 200_000, &mut 10).unwrap();
        assert!(avro_budget(&bytes, &mut 200_000, &mut 0).is_err());
    }
}

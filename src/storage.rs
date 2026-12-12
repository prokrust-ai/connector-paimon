//! Read-only OpenDAL bridge retaining Prokrust's existing object_store credentials.
use bytes::Bytes;
use futures::{StreamExt, stream::BoxStream};
use object_store::{GetOptions, GetRange, ObjectMeta, ObjectStore, ObjectStoreExt, path::Path};
use opendal::{
    Buffer, BytesRange, Capability, EntryMode, Error, ErrorKind, Metadata, OperationContext,
    Operator, Result, raw::*,
};
use paimon::io::{FileIO, FileIOBuilder, FileIOProvider};
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, HashSet},
    fmt,
    sync::{Arc, Mutex},
};

#[derive(Clone)]
pub struct StorageBinding {
    /// Complete URI prefix including scheme/bucket and trailing slash.
    pub uri_prefix: String,
    /// Prefix in the existing object store; usually URI prefix's object-key part.
    pub object_prefix: String,
    pub store: Arc<dyn ObjectStore>,
}
impl fmt::Debug for StorageBinding {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("StorageBinding(<scoped>)")
    }
}
#[derive(Debug, Clone, Copy)]
pub struct StorageLimits {
    pub max_objects: usize,
    pub max_open_requests: usize,
    pub max_read_bytes: u64,
}
impl Default for StorageLimits {
    fn default() -> Self {
        Self {
            max_objects: 100_000,
            max_open_requests: 16,
            max_read_bytes: 256 << 20,
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ObjectIdentity {
    pub uri: String,
    pub size: u64,
    pub e_tag: Option<String>,
    pub version: Option<String>,
}

pub struct ScopedStorage {
    pub file_io: FileIO,
    states: Vec<Arc<State>>,
}
impl ScopedStorage {
    pub fn inventory(&self) -> std::result::Result<Vec<ObjectIdentity>, String> {
        let mut inventory = Vec::new();
        for state in &self.states {
            inventory.extend(
                state
                    .observed
                    .lock()
                    .map_err(|_| "Paimon storage lock failed")?
                    .values()
                    .cloned(),
            );
        }
        inventory.sort_by(|left, right| left.uri.cmp(&right.uri));
        inventory.dedup();
        Ok(inventory)
    }
}

#[derive(Debug)]
struct Provider {
    routes: Vec<(String, Operator)>,
}
#[async_trait::async_trait]
impl FileIOProvider for Provider {
    async fn create(&self, uri: &str) -> paimon::Result<(Operator, String)> {
        for (prefix, operator) in &self.routes {
            if let Some(relative) = uri.strip_prefix(prefix) {
                if valid_relative(relative) {
                    return Ok((operator.clone(), relative.into()));
                }
            } else if uri == prefix.trim_end_matches('/') {
                return Ok((operator.clone(), String::new()));
            }
        }
        Err(paimon::Error::ConfigInvalid {
            message: "Paimon storage location denied by connection scope".into(),
        })
    }
}
fn valid_relative(path: &str) -> bool {
    prokrust_connector_sdk::lakehouse::safe_path(path.strip_suffix('/').unwrap_or(path))
}

#[cfg(test)]
pub fn scoped_file_io(
    bindings: Vec<StorageBinding>,
    limits: StorageLimits,
) -> std::result::Result<FileIO, String> {
    Ok(scoped_storage(bindings, limits, &[])?.file_io)
}

/// Seed persisted identities before retrying so no previously observed object
/// can silently change across resolver/worker processes.
pub fn scoped_storage(
    bindings: Vec<StorageBinding>,
    limits: StorageLimits,
    expected: &[ObjectIdentity],
) -> std::result::Result<ScopedStorage, String> {
    scoped(bindings, limits, expected, false)
}

pub fn scoped_stage_storage(
    bindings: Vec<StorageBinding>,
    limits: StorageLimits,
    expected: &[ObjectIdentity],
) -> std::result::Result<ScopedStorage, String> {
    scoped(bindings, limits, expected, true)
}

fn scoped(
    bindings: Vec<StorageBinding>,
    limits: StorageLimits,
    expected: &[ObjectIdentity],
    strict: bool,
) -> std::result::Result<ScopedStorage, String> {
    if bindings.is_empty()
        || limits.max_objects == 0
        || limits.max_read_bytes == 0
        || limits.max_open_requests == 0
        || limits.max_open_requests > 256
    {
        return Err("Paimon storage bindings and positive limits required".into());
    }
    let permits = Arc::new(tokio::sync::Semaphore::new(limits.max_open_requests));
    let mut routes = Vec::new();
    let mut states = Vec::new();
    let mut seeded = HashSet::new();
    for binding in bindings {
        if !(binding.uri_prefix.starts_with("s3://")
            || binding.uri_prefix.starts_with("gs://")
            || binding.uri_prefix.starts_with("gcs://"))
            || !binding.uri_prefix.ends_with('/')
        {
            return Err("Paimon binding requires an S3/GCS URI prefix ending with slash".into());
        }
        let prefix = binding.object_prefix.trim_matches('/').to_owned();
        if !prefix.is_empty() && !valid_relative(&prefix) {
            return Err("Invalid Paimon object prefix".into());
        }
        let mut observed = HashMap::new();
        for identity in expected {
            if let Some(relative) = identity.uri.strip_prefix(&binding.uri_prefix) {
                if !valid_relative(relative)
                    || (identity.e_tag.is_none() && identity.version.is_none())
                {
                    return Err("Invalid Paimon persisted source identity".into());
                }
                let key = if prefix.is_empty() {
                    relative.to_owned()
                } else {
                    format!("{prefix}/{relative}")
                };
                let path = Path::parse(&key).map_err(|_| "Invalid Paimon persisted object key")?;
                if observed.insert(path, identity.clone()).is_some() {
                    return Err("Duplicate Paimon persisted identity".into());
                }
                seeded.insert(identity.uri.clone());
            }
        }
        if observed.len() > limits.max_objects {
            return Err("Paimon object inventory limit exceeded".into());
        }
        let state = Arc::new(State {
            permits: permits.clone(),
            uri_prefix: binding.uri_prefix.clone(),
            store: binding.store,
            prefix,
            limits,
            strict,
            observed: Mutex::new(observed),
        });
        let operator = Operator::from_parts(
            OperationContext::default(),
            Arc::new(ReadOnlyStore(state.clone())),
        );
        states.push(state);
        routes.push((binding.uri_prefix, operator));
    }
    // Longest match makes overlapping permissions deterministic.
    routes.sort_by_key(|(prefix, _)| std::cmp::Reverse(prefix.len()));
    if seeded.len() != expected.len() {
        return Err("Paimon persisted inventory escapes current storage bindings".into());
    }
    let file_io = FileIOBuilder::new("prokrust-scoped")
        .with_provider(Arc::new(Provider { routes }))
        .build()
        .map_err(|_| "Cannot create scoped Paimon storage")?;
    Ok(ScopedStorage { file_io, states })
}

struct State {
    permits: Arc<tokio::sync::Semaphore>,
    uri_prefix: String,
    store: Arc<dyn ObjectStore>,
    prefix: String,
    limits: StorageLimits,
    strict: bool,
    observed: Mutex<HashMap<Path, ObjectIdentity>>,
}
impl fmt::Debug for State {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ScopedObjectStore")
    }
}
impl State {
    fn path(&self, relative: &str) -> Result<Path> {
        if relative != "/" && !relative.is_empty() && !valid_relative(relative) {
            return Err(denied());
        }
        let relative = relative.trim_matches('/');
        let key = if self.prefix.is_empty() {
            relative.to_owned()
        } else if relative.is_empty() {
            self.prefix.clone()
        } else {
            format!("{}/{relative}", self.prefix)
        };
        let path = Path::parse(&key).map_err(|_| denied())?;
        if path.as_ref() != key {
            return Err(denied());
        }
        Ok(path)
    }
    fn remember(&self, meta: ObjectMeta) -> Result<ObjectMeta> {
        if meta.e_tag.is_none() && meta.version.is_none() {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "Paimon source must provide ETag or object version",
            ));
        }
        let relative = if self.prefix.is_empty() {
            meta.location.as_ref()
        } else {
            meta.location
                .as_ref()
                .strip_prefix(&format!("{}/", self.prefix))
                .ok_or_else(denied)?
        };
        let identity = ObjectIdentity {
            uri: format!("{}{relative}", self.uri_prefix),
            size: meta.size,
            e_tag: meta.e_tag.clone(),
            version: meta.version.clone(),
        };
        let mut observed = self.observed.lock().map_err(|_| denied())?;
        if let Some(previous) = observed.get(&meta.location) {
            if previous.e_tag != meta.e_tag
                || previous.version != meta.version
                || previous.size != meta.size
            {
                return Err(Error::new(
                    ErrorKind::ConditionNotMatch,
                    "Paimon source object changed",
                ));
            }
        } else {
            if self.strict {
                return Err(denied());
            }
            if observed.len() >= self.limits.max_objects {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    "Paimon object count limit exceeded",
                ));
            }
            observed.insert(meta.location.clone(), identity);
        }
        Ok(meta)
    }
    async fn head(&self, path: &Path) -> Result<ObjectMeta> {
        if self.strict {
            let observed = self.observed.lock().map_err(|_| denied())?;
            let pin = observed.get(path).ok_or_else(denied)?;
            return Ok(ObjectMeta {
                location: path.clone(),
                size: pin.size,
                last_modified: Default::default(),
                e_tag: pin.e_tag.clone(),
                version: pin.version.clone(),
            });
        }
        let _permit = self
            .permits
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| denied())?;
        let meta = self.store.head(path).await.map_err(map_error)?;
        self.remember(meta)
    }
}
fn denied() -> Error {
    Error::new(ErrorKind::PermissionDenied, "Paimon storage scope denied")
}
fn unsupported() -> Error {
    Error::new(ErrorKind::Unsupported, "Paimon source storage is read-only")
}
fn map_error(error: object_store::Error) -> Error {
    let kind = match error {
        object_store::Error::NotFound { .. } => ErrorKind::NotFound,
        object_store::Error::PermissionDenied { .. }
        | object_store::Error::Unauthenticated { .. } => ErrorKind::PermissionDenied,
        object_store::Error::Precondition { .. } | object_store::Error::NotModified { .. } => {
            ErrorKind::ConditionNotMatch
        }
        _ => ErrorKind::Unexpected,
    };
    // Deliberately exclude backend message/source; they may include signed URLs.
    Error::new(kind, "Paimon storage operation failed")
}
fn metadata(meta: &ObjectMeta) -> Metadata {
    let mut result = Metadata::new(EntryMode::FILE).with_content_length(meta.size);
    if let Some(etag) = &meta.e_tag {
        result = result.with_etag(etag.clone());
    }
    result
}
#[derive(Debug)]
struct ReadOnlyStore(Arc<State>);
impl Service for ReadOnlyStore {
    type Reader = StoreReader;
    type Writer = ();
    type Lister = StoreLister;
    type Deleter = ();
    type Copier = ();
    fn info(&self) -> ServiceInfo {
        ServiceInfo::with_scheme("prokrust-scoped")
    }
    fn capability(&self) -> Capability {
        Capability {
            stat: true,
            read: true,
            list: true,
            list_with_recursive: true,
            ..Default::default()
        }
    }
    async fn create_dir(
        &self,
        _: &OperationContext,
        _: &str,
        _: OpCreateDir,
    ) -> Result<RpCreateDir> {
        Err(unsupported())
    }
    async fn stat(&self, _: &OperationContext, path: &str, _: OpStat) -> Result<RpStat> {
        if path == "/" || path.ends_with('/') {
            self.0.path(path)?;
            return Ok(RpStat::new(Metadata::new(EntryMode::DIR)));
        }
        let path = self.0.path(path)?;
        Ok(RpStat::new(metadata(&self.0.head(&path).await?)))
    }
    fn read(&self, _: &OperationContext, path: &str, args: OpRead) -> Result<Self::Reader> {
        let path = self.0.path(path)?;
        Ok(StoreReader {
            state: self.0.clone(),
            path,
            args,
        })
    }
    fn write(&self, _: &OperationContext, _: &str, _: OpWrite) -> Result<Self::Writer> {
        Err(unsupported())
    }
    fn delete(&self, _: &OperationContext) -> Result<Self::Deleter> {
        Err(unsupported())
    }
    fn list(&self, _: &OperationContext, path: &str, args: OpList) -> Result<Self::Lister> {
        if self.0.strict {
            return Err(denied());
        }
        let prefix = self.0.path(path)?;
        let state = self.0.clone();
        let raw_prefix = if prefix.as_ref().is_empty() {
            String::new()
        } else {
            format!("{prefix}/")
        };
        let stream = self.0.store.list(Some(&prefix));
        Ok(StoreLister {
            state,
            stream: tokio::sync::Mutex::new(stream),
            raw_prefix,
            recursive: args.recursive(),
            emitted: HashSet::new(),
            seen: 0,
        })
    }
    fn copy(
        &self,
        _: &OperationContext,
        _: &str,
        _: &str,
        _: OpCopy,
        _: OpCopier,
    ) -> Result<Self::Copier> {
        Err(unsupported())
    }
    async fn rename(
        &self,
        _: &OperationContext,
        _: &str,
        _: &str,
        _: OpRename,
    ) -> Result<RpRename> {
        Err(unsupported())
    }
    async fn presign(&self, _: &OperationContext, _: &str, _: OpPresign) -> Result<RpPresign> {
        Err(unsupported())
    }
}
#[derive(Debug)]
struct StoreReader {
    state: Arc<State>,
    path: Path,
    args: OpRead,
}
impl StoreReader {
    async fn get(
        &self,
        range: BytesRange,
    ) -> Result<(object_store::GetResult, tokio::sync::OwnedSemaphorePermit)> {
        let meta = self.state.head(&self.path).await?;
        if self
            .args
            .if_match()
            .is_some_and(|value| Some(value) != meta.e_tag.as_deref())
            || self
                .args
                .version()
                .is_some_and(|value| Some(value) != meta.version.as_deref())
        {
            return Err(Error::new(
                ErrorKind::ConditionNotMatch,
                "Paimon source identity mismatch",
            ));
        }
        let (offset, length) = if range.is_suffix() {
            let length = range.size().unwrap_or(0).min(meta.size);
            (meta.size - length, length)
        } else {
            (
                range.offset(),
                range
                    .size()
                    .unwrap_or(meta.size.saturating_sub(range.offset())),
            )
        };
        if length > self.state.limits.max_read_bytes
            || offset.checked_add(length).is_none_or(|end| end > meta.size)
        {
            return Err(Error::new(
                ErrorKind::RangeNotSatisfied,
                "Paimon read byte limit or range exceeded",
            ));
        }
        let permit = self
            .state
            .permits
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| denied())?;
        let result = self
            .state
            .store
            .get_opts(
                &self.path,
                GetOptions {
                    range: Some(GetRange::Bounded(offset..offset + length)),
                    if_match: meta.e_tag.clone(),
                    version: meta.version.clone(),
                    ..Default::default()
                },
            )
            .await
            .map_err(map_error)?;
        self.state.remember(result.meta.clone())?;
        if result.range != (offset..offset + length) {
            return Err(Error::new(
                ErrorKind::RangeNotSatisfied,
                "Paimon backend returned incorrect range",
            ));
        }
        Ok((result, permit))
    }
}
impl oio::Read for StoreReader {
    async fn open(&self, range: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        let (result, permit) = self.get(range).await?;
        let reply = RpRead::new(metadata(&result.meta));
        let remaining = result.range.end - result.range.start;
        Ok((
            reply,
            Box::new(StoreStream {
                stream: tokio::sync::Mutex::new(result.into_stream()),
                remaining,
                _permit: permit,
            }),
        ))
    }
    async fn read(&self, range: BytesRange) -> Result<(RpRead, Buffer)> {
        let (result, _permit) = self.get(range).await?;
        let reply = RpRead::new(metadata(&result.meta));
        let expected = result.range.end - result.range.start;
        let mut stream = result.into_stream();
        let mut bytes = Vec::new();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(map_error)?;
            if (bytes.len() as u64).saturating_add(chunk.len() as u64) > expected {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    "Paimon oversized storage read",
                ));
            }
            bytes.extend_from_slice(&chunk);
        }
        if bytes.len() as u64 != expected {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "Paimon short storage read",
            ));
        }
        Ok((reply, Bytes::from(bytes).into()))
    }
}
struct StoreStream {
    _permit: tokio::sync::OwnedSemaphorePermit,
    stream: tokio::sync::Mutex<BoxStream<'static, object_store::Result<Bytes>>>,
    remaining: u64,
}
impl oio::ReadStream for StoreStream {
    async fn read(&mut self) -> Result<Buffer> {
        match self.stream.get_mut().next().await {
            Some(result) => {
                let bytes = result.map_err(map_error)?;
                self.remaining =
                    self.remaining
                        .checked_sub(bytes.len() as u64)
                        .ok_or_else(|| {
                            Error::new(ErrorKind::Unexpected, "Paimon oversized storage read")
                        })?;
                Ok(bytes.into())
            }
            None if self.remaining == 0 => Ok(Buffer::new()),
            None => Err(Error::new(
                ErrorKind::Unexpected,
                "Paimon short storage stream",
            )),
        }
    }
}
struct StoreLister {
    state: Arc<State>,
    stream: tokio::sync::Mutex<BoxStream<'static, object_store::Result<ObjectMeta>>>,
    raw_prefix: String,
    recursive: bool,
    emitted: HashSet<String>,
    seen: usize,
}
impl oio::List for StoreLister {
    async fn next(&mut self) -> Result<Option<oio::Entry>> {
        loop {
            let permit = self
                .state
                .permits
                .clone()
                .acquire_owned()
                .await
                .map_err(|_| denied())?;
            let result = self.stream.get_mut().next().await;
            drop(permit);
            let Some(result) = result else {
                break;
            };
            self.seen += 1;
            if self.seen > self.state.limits.max_objects {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    "Paimon listing limit exceeded",
                ));
            }
            let meta = self.state.remember(result.map_err(map_error)?)?;
            let key = meta.location.as_ref();
            let Some(relative) = key.strip_prefix(&self.raw_prefix) else {
                continue;
            };
            let (key, mode) = if !self.recursive && relative.contains('/') {
                (
                    format!(
                        "{}{}/",
                        self.raw_prefix,
                        relative.split('/').next().unwrap_or_default()
                    ),
                    EntryMode::DIR,
                )
            } else {
                (key.to_owned(), EntryMode::FILE)
            };
            let path = if self.state.prefix.is_empty() {
                key
            } else {
                key.strip_prefix(&format!("{}/", self.state.prefix))
                    .ok_or_else(denied)?
                    .to_owned()
            };
            if !self.emitted.insert(path.clone()) {
                continue;
            }
            let metadata = if mode == EntryMode::DIR {
                Metadata::new(mode)
            } else {
                metadata(&meta)
            };
            return Ok(Some(oio::Entry::new(&path, metadata)));
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::{ObjectStoreExt, memory::InMemory};
    use paimon::io::FileRead;

    #[tokio::test]
    async fn scoped_ranges_listing_mutation_and_read_only() {
        let store = Arc::new(InMemory::new());
        store
            .put(
                &Path::from("warehouse/table/schema/schema-0"),
                Bytes::from_static(b"abcdef").into(),
            )
            .await
            .unwrap();
        store
            .put(
                &Path::from("warehouse/table/schema/schema-1"),
                Bytes::from_static(b"ghijkl").into(),
            )
            .await
            .unwrap();
        store
            .put(
                &Path::from("warehouse/table/data/file.parquet"),
                Bytes::from_static(b"data").into(),
            )
            .await
            .unwrap();
        let io = scoped_file_io(
            vec![StorageBinding {
                uri_prefix: "gs://bucket/warehouse/table/".into(),
                object_prefix: "warehouse/table".into(),
                store: store.clone(),
            }],
            StorageLimits::default(),
        )
        .unwrap();
        let path = "gs://bucket/warehouse/table/schema/schema-0";
        let input = io.new_input(path).unwrap();
        assert_eq!(input.metadata().await.unwrap().size, 6);
        assert_eq!(
            input.reader().await.unwrap().read(1..4).await.unwrap(),
            "bcd"
        );
        assert_eq!(input.read().await.unwrap(), "abcdef");
        let listed = io
            .list_status("gs://bucket/warehouse/table/schema")
            .await
            .unwrap();
        assert_eq!(listed.len(), 2);
        assert!(
            listed
                .iter()
                .all(|file| file.path.starts_with("gs://bucket/warehouse/table/schema/"))
        );
        for uri in [
            "gs://other/warehouse/table/schema/schema-0",
            "gs://bucket/warehouse/table2/key",
            "gs://bucket/warehouse/table/../escape",
            "gs://bucket/warehouse/table//escape",
        ] {
            let result = match io.new_input(uri) {
                Ok(input) => input.read().await.map(|_| ()),
                Err(error) => Err(error),
            };
            assert!(result.is_err(), "scope must reject {uri}");
        }
        assert!(
            io.new_output(path)
                .unwrap()
                .write(Bytes::from_static(b"write"))
                .await
                .is_err()
        );
        assert!(io.delete_file(path).await.is_err());
        store
            .put(
                &Path::from("warehouse/table/schema/schema-0"),
                Bytes::from_static(b"change").into(),
            )
            .await
            .unwrap();
        assert!(input.read().await.is_err());
    }
    #[tokio::test]
    async fn durable_inventory_rejects_mutation_in_fresh_worker() {
        let store = Arc::new(InMemory::new());
        store
            .put(&Path::from("scope/a"), Bytes::from_static(b"old").into())
            .await
            .unwrap();
        let bindings = vec![StorageBinding {
            uri_prefix: "s3://bucket/scope/".into(),
            object_prefix: "scope".into(),
            store: store.clone(),
        }];
        let initial = scoped_storage(bindings.clone(), StorageLimits::default(), &[]).unwrap();
        initial
            .file_io
            .new_input("s3://bucket/scope/a")
            .unwrap()
            .read()
            .await
            .unwrap();
        let inventory = initial.inventory().unwrap();
        assert_eq!(inventory.len(), 1);
        store
            .put(
                &Path::from("scope/b"),
                Bytes::from_static(b"not planned").into(),
            )
            .await
            .unwrap();
        let retry =
            scoped_stage_storage(bindings.clone(), StorageLimits::default(), &inventory).unwrap();
        assert!(
            retry
                .file_io
                .list_status("s3://bucket/scope/")
                .await
                .is_err()
        );
        assert!(
            retry
                .file_io
                .new_input("s3://bucket/scope/b")
                .unwrap()
                .read()
                .await
                .is_err()
        );
        assert_eq!(
            retry
                .file_io
                .new_input("s3://bucket/scope/a")
                .unwrap()
                .read()
                .await
                .unwrap(),
            "old"
        );
        store
            .put(&Path::from("scope/a"), Bytes::from_static(b"new").into())
            .await
            .unwrap();
        let retry = scoped_stage_storage(bindings, StorageLimits::default(), &inventory).unwrap();
        assert!(
            retry
                .file_io
                .new_input("s3://bucket/scope/a")
                .unwrap()
                .read()
                .await
                .is_err()
        );
    }
    #[tokio::test]
    async fn request_permit_lives_until_range_stream_drops() {
        let store = Arc::new(InMemory::new());
        let path = Path::from("scope/a");
        store
            .put(&path, Bytes::from_static(b"data").into())
            .await
            .unwrap();
        let storage = scoped_storage(
            vec![StorageBinding {
                uri_prefix: "s3://bucket/scope/".into(),
                object_prefix: "scope".into(),
                store,
            }],
            StorageLimits {
                max_open_requests: 1,
                ..Default::default()
            },
            &[],
        )
        .unwrap();
        let state = storage.states[0].clone();
        let reader = StoreReader {
            state: state.clone(),
            path: path.clone(),
            args: OpRead::new(),
        };
        let (_, stream) = oio::Read::open(&reader, BytesRange::from(0..4))
            .await
            .unwrap();
        assert_eq!(state.permits.available_permits(), 0);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(10), state.head(&path))
                .await
                .is_err()
        );
        drop(stream);
        assert_eq!(state.permits.available_permits(), 1);
        state.head(&path).await.unwrap();
    }
    #[tokio::test]
    async fn caps_before_read_and_during_list() {
        let store = Arc::new(InMemory::new());
        for name in ["a", "b"] {
            store
                .put(
                    &Path::from(format!("scope/{name}")),
                    Bytes::from_static(b"long").into(),
                )
                .await
                .unwrap();
        }
        let io = scoped_file_io(
            vec![StorageBinding {
                uri_prefix: "s3://bucket/scope/".into(),
                object_prefix: "scope".into(),
                store,
            }],
            StorageLimits {
                max_objects: 1,
                max_open_requests: 1,
                max_read_bytes: 2,
            },
        )
        .unwrap();
        assert!(
            io.new_input("s3://bucket/scope/a")
                .unwrap()
                .read()
                .await
                .is_err()
        );
        assert!(io.list_status("s3://bucket/scope").await.is_err());
    }
}

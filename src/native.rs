//! Read-only Iceberg v1/v2 adapter. Storage credentials remain in the caller.
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, stream::BoxStream};
use iceberg::{
    Error, ErrorKind, TableIdent,
    io::{
        FileIOBuilder, FileMetadata, FileRead, FileWrite, InputFile, OutputFile, Storage,
        StorageConfig, StorageFactory,
    },
    scan::FileScanTask,
    spec::{
        DataFileFormat, FormatVersion, Literal, ManifestContentType, NameMapping, PartitionSpec,
        TableMetadata, Transform, UnboundPartitionSpec,
    },
    table::Table,
};
use object_store::{GetOptions, GetRange, ObjectMeta, ObjectStore, ObjectStoreExt, path::Path};
use prokrust_connector_sdk::lakehouse::avro_budget;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::{
    collections::BTreeMap,
    fmt::Debug,
    ops::Range,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};

pub const ADAPTER_VERSION: &str = "apache-iceberg-rust/0.10.1+prokrust-field-id-1;prokrust/1";
pub type Result<T> = std::result::Result<T, Error>;
fn invalid(message: impl Into<String>) -> Error {
    Error::new(ErrorKind::DataInvalid, message.into())
}

/// Called for every URI, including manifests, deletes and range reads. Implementations
/// must enforce the connector's bucket and prefix before returning a store/path.
pub trait StorageAccess: Debug + Send + Sync {
    fn resolve(&self, uri: &str) -> Result<(Arc<dyn ObjectStore>, Path)>;
}
#[derive(Clone, Debug)]
pub enum Selection {
    Current,
    SnapshotId(String),
    Tag(String),
}
#[derive(Clone, Debug)]
pub struct Limits {
    pub metadata_bytes: u64,
    pub decoded_metadata_bytes: u64,
    pub metadata_entries: usize,
    pub read_bytes: u64,
    pub range_bytes: u64,
    pub files: usize,
    pub delete_files: usize,
    pub delete_bytes: u64,
    pub delete_rows: u64,
    pub batch_rows: usize,
    pub batch_bytes: usize,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            metadata_bytes: 16 * 1024 * 1024,
            decoded_metadata_bytes: 64 * 1024 * 1024,
            metadata_entries: 50_000,
            read_bytes: 1024 * 1024 * 1024,
            range_bytes: 64 * 1024 * 1024,
            files: 10_000,
            delete_files: 1000,
            delete_bytes: 64 * 1024 * 1024,
            delete_rows: 1_000_000,
            batch_rows: 8192,
            batch_bytes: 32 * 1024 * 1024,
        }
    }
}

impl Limits {
    fn avro_budget(&self) -> Arc<Mutex<(u64, usize)>> {
        Arc::new(Mutex::new((
            self.decoded_metadata_bytes,
            self.metadata_entries,
        )))
    }
}

/// Native tasks preserve partition values and name mappings explicitly on the wire.
#[derive(Debug)]
pub struct Resolved {
    pub schema: SchemaRef,
    pub snapshot_id: Option<String>,
    pub schema_id: String,
    pub table_identity: String,
    pub metadata_location: String,
    pub plan_inventory: serde_json::Value,
    pub adapter_version: &'static str,
    #[cfg(test)]
    table: Table,
    tasks: Vec<FileScanTask>,
    partitions: BTreeMap<String, FrozenPartition>,
    #[cfg(test)]
    limits: Limits,
}

#[derive(Debug, Clone)]
struct Bridge {
    access: Arc<dyn StorageAccess>,
    limits: Limits,
    consumed: Arc<AtomicU64>,
    avro_budget: Arc<Mutex<(u64, usize)>>,
    objects: Arc<Mutex<BTreeMap<String, ObjectMeta>>>,
    strict: bool,
}
// A live credential-bearing bridge must never enter a plan or execution payload.
impl Serialize for Bridge {
    fn serialize<S: Serializer>(&self, _: S) -> std::result::Result<S::Ok, S::Error> {
        Err(serde::ser::Error::custom(
            "live Iceberg storage is not serializable",
        ))
    }
}
impl<'de> Deserialize<'de> for Bridge {
    fn deserialize<D: Deserializer<'de>>(_: D) -> std::result::Result<Self, D::Error> {
        Err(serde::de::Error::custom(
            "live Iceberg storage cannot be deserialized",
        ))
    }
}
impl Bridge {
    async fn pinned(&self, uri: &str) -> Result<ObjectMeta> {
        self.access.resolve(uri)?;
        if let Some(meta) = self
            .objects
            .lock()
            .map_err(|_| invalid("Iceberg object registry unavailable"))?
            .get(uri)
            .cloned()
        {
            return Ok(meta);
        }
        if self.strict {
            return Err(invalid("Iceberg task attempted an unpinned object read"));
        }
        let (store, path) = self.access.resolve(uri)?;
        let meta = store
            .head(&path)
            .await
            .map_err(|_| invalid("Iceberg source object metadata read failed"))?;
        if meta.e_tag.is_none() && meta.version.is_none() {
            return Err(invalid(
                "Iceberg source requires conditional-read or version identity",
            ));
        }
        let mut objects = self
            .objects
            .lock()
            .map_err(|_| invalid("Iceberg object registry unavailable"))?;
        if objects.len()
            >= self
                .limits
                .files
                .saturating_add(self.limits.delete_files)
                .saturating_add(1000)
        {
            return Err(invalid("Iceberg object inventory exceeds limit"));
        }
        Ok(objects.entry(uri.to_owned()).or_insert(meta).clone())
    }
    async fn range(&self, uri: &str, range: Range<u64>) -> Result<Bytes> {
        let meta = self.pinned(uri).await?;
        if range.end > meta.size {
            return Err(invalid("Iceberg range exceeds frozen object size"));
        }
        let (store, path) = self.access.resolve(uri)?;
        let expected_range = range.clone();
        let result = store
            .get_opts(
                &path,
                GetOptions {
                    range: Some(GetRange::Bounded(range)),
                    if_match: meta.e_tag.clone(),
                    version: meta.version.clone(),
                    ..Default::default()
                },
            )
            .await
            .map_err(|_| invalid("Iceberg frozen source object read failed"))?;
        if result.range != expected_range
            || result.meta.size != meta.size
            || (meta.e_tag.is_some() && result.meta.e_tag != meta.e_tag)
            || (meta.version.is_some() && result.meta.version != meta.version)
        {
            return Err(invalid(
                "Iceberg backend response differs from pinned range or identity",
            ));
        }
        result
            .bytes()
            .await
            .map_err(|_| invalid("Iceberg frozen source body read failed"))
    }
    fn charge(&self, bytes: u64, limit: u64) -> Result<()> {
        if bytes > limit {
            return Err(invalid("Iceberg read exceeds per-request byte budget"));
        }
        self.consumed
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                n.checked_add(bytes)
                    .filter(|v| *v <= self.limits.read_bytes)
            })
            .map_err(|_| invalid("Iceberg scan exceeds read byte budget"))?;
        Ok(())
    }
}
#[typetag::serde(name = "prokrust-iceberg-readonly-factory")]
impl StorageFactory for Bridge {
    fn build(&self, _: &StorageConfig) -> Result<Arc<dyn Storage>> {
        Ok(Arc::new(self.clone()))
    }
}
#[async_trait::async_trait]
#[typetag::serde(name = "prokrust-iceberg-readonly-store")]
impl Storage for Bridge {
    async fn exists(&self, uri: &str) -> Result<bool> {
        let (store, path) = self.access.resolve(uri)?;
        match store.head(&path).await {
            Ok(_) => Ok(true),
            Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(_) => Err(invalid("Iceberg source object metadata read failed")),
        }
    }
    async fn metadata(&self, uri: &str) -> Result<FileMetadata> {
        Ok(FileMetadata {
            size: self.pinned(uri).await?.size,
        })
    }
    async fn read(&self, uri: &str) -> Result<Bytes> {
        let size = self.metadata(uri).await?.size;
        self.charge(size, self.limits.metadata_bytes)?;
        let bytes = self.range(uri, 0..size).await?;
        // Native whole-object reads are manifest lists and manifests. Validate
        // their decoded blocks before Apache Avro can allocate and collect them.
        let mut budget = self
            .avro_budget
            .lock()
            .map_err(|_| invalid("Iceberg manifest budget unavailable"))?;
        let (bytes_left, entries_left) = &mut *budget;
        avro_budget(&bytes, bytes_left, entries_left).map_err(invalid)?;
        Ok(bytes)
    }
    async fn reader(&self, uri: &str) -> Result<Box<dyn FileRead>> {
        self.access.resolve(uri)?;
        Ok(Box::new(RangeReader {
            bridge: self.clone(),
            uri: uri.to_owned(),
        }))
    }
    async fn write(&self, _: &str, _: Bytes) -> Result<()> {
        Err(invalid("Iceberg source is read-only"))
    }
    async fn writer(&self, _: &str) -> Result<Box<dyn FileWrite>> {
        Err(invalid("Iceberg source is read-only"))
    }
    async fn delete(&self, _: &str) -> Result<()> {
        Err(invalid("Iceberg source is read-only"))
    }
    async fn delete_prefix(&self, _: &str) -> Result<()> {
        Err(invalid("Iceberg source is read-only"))
    }
    async fn delete_stream(&self, _: BoxStream<'static, String>) -> Result<()> {
        Err(invalid("Iceberg source is read-only"))
    }
    fn new_input(&self, uri: &str) -> Result<InputFile> {
        self.access.resolve(uri)?;
        Ok(InputFile::new(Arc::new(self.clone()), uri.to_owned()))
    }
    fn new_output(&self, _: &str) -> Result<OutputFile> {
        Err(invalid("Iceberg source is read-only"))
    }
}
struct RangeReader {
    bridge: Bridge,
    uri: String,
}
#[async_trait::async_trait]
impl FileRead for RangeReader {
    async fn read(&self, range: Range<u64>) -> Result<Bytes> {
        let size = range
            .end
            .checked_sub(range.start)
            .ok_or_else(|| invalid("invalid Iceberg range"))?;
        self.bridge.charge(size, self.bridge.limits.range_bytes)?;
        self.bridge.range(&self.uri, range).await
    }
}

pub async fn resolve(
    metadata_uri: &str,
    metadata_bytes: &[u8],
    access: Arc<dyn StorageAccess>,
    selection: Selection,
    columns: &[String],
    limits: Limits,
) -> Result<Resolved> {
    access.resolve(metadata_uri)?;
    let (metadata, snapshot_id, arrow_schema, schema_id) =
        inspect_metadata(metadata_bytes, selection, columns, &limits)?;
    let identity = metadata.uuid().to_string();
    let bridge = Bridge {
        access,
        limits: limits.clone(),
        consumed: Arc::new(AtomicU64::new(metadata_bytes.len() as u64)),
        avro_budget: limits.avro_budget(),
        objects: Arc::new(Mutex::new(BTreeMap::new())),
        strict: false,
    };
    let file_io = FileIOBuilder::new(Arc::new(bridge.clone())).build();
    let table = Table::builder()
        .metadata(metadata)
        .metadata_location(metadata_uri)
        .identifier(TableIdent::from_strs(["prokrust", "source"])?)
        .file_io(file_io)
        .readonly(true)
        .runtime(iceberg::Runtime::try_current()?)
        .disable_cache()
        .build()?;
    let mut builder = table
        .scan()
        .with_batch_size(Some(limits.batch_rows))
        .with_concurrency_limit(1)
        .with_manifest_entry_concurrency_limit(1);
    if let Some(id) = snapshot_id {
        builder = builder.snapshot_id(id);
    }
    if !columns.is_empty() {
        builder = builder.select(columns);
    }
    let scan = builder.build()?;
    let mut stream = scan.plan_files().await?;
    let mut tasks = Vec::new();
    let mut deletes = BTreeMap::new();
    while let Some(task) = stream.try_next().await? {
        if tasks.len() >= limits.files {
            return Err(invalid("Iceberg scan exceeds data file limit"));
        }
        if task.data_file_format != DataFileFormat::Parquet {
            return Err(invalid("only Iceberg Parquet data is supported"));
        }
        if bridge.pinned(&task.data_file_path).await?.size != task.file_size_in_bytes {
            return Err(invalid("Iceberg data file size differs from manifest"));
        }
        for delete in &task.deletes {
            deletes.insert(delete.file_path.clone(), delete.file_size_in_bytes);
            if deletes.len() > limits.delete_files {
                return Err(invalid("Iceberg scan exceeds delete file limit"));
            }
        }
        tasks.push(task);
    }
    tasks.sort_by(|left, right| left.data_file_path.cmp(&right.data_file_path));
    let partitions = read_partitions(&table, scan.snapshot(), &tasks).await?;
    preflight_deletes(&table, &deletes, &limits).await?;
    let inventory = tasks.iter().map(|t| serde_json::json!({"path":t.data_file_path,"start":t.start,"length":t.length,"size":t.file_size_in_bytes,"deletes":t.deletes})).collect::<Vec<_>>();
    let objects = bridge.objects.lock().map_err(|_| invalid("Iceberg object registry unavailable"))?.iter().map(|(uri, meta)| serde_json::json!({"uri":uri,"size":meta.size,"etag":meta.e_tag,"version":meta.version})).collect::<Vec<_>>();
    Ok(Resolved {
        schema: arrow_schema,
        snapshot_id: snapshot_id.map(|n| n.to_string()),
        schema_id,
        table_identity: identity,
        metadata_location: metadata_uri.to_owned(),
        plan_inventory: serde_json::json!({"tasks":inventory,"objects":objects}),
        adapter_version: ADAPTER_VERSION,
        #[cfg(test)]
        table,
        tasks,
        partitions,
        #[cfg(test)]
        limits,
    })
}

async fn read_partitions(
    table: &Table,
    snapshot: Option<&iceberg::spec::SnapshotRef>,
    tasks: &[FileScanTask],
) -> Result<BTreeMap<String, FrozenPartition>> {
    let mut partitions = BTreeMap::new();
    let Some(snapshot) = snapshot.filter(|_| !tasks.is_empty()) else {
        return Ok(partitions);
    };
    // The native scan task carries the tuple but omits the manifest's spec.
    // Read the same pinned manifests to recover each historical field type.
    let mut pending: std::collections::BTreeSet<_> = tasks
        .iter()
        .map(|task| task.data_file_path.as_str())
        .collect();
    if pending.len() != tasks.len() {
        return Err(invalid("Iceberg snapshot repeats a data file"));
    }
    let manifests = table.manifest_list_reader(snapshot).load().await?;
    for file in manifests
        .entries()
        .iter()
        .filter(|file| file.content == ManifestContentType::Data)
    {
        let manifest = file.load_manifest(table.file_io()).await?;
        let metadata = manifest.metadata();
        let spec = metadata.partition_spec();
        let partition_type = spec.partition_type(metadata.schema())?;
        if spec.spec_id() != file.partition_spec_id {
            return Err(invalid(
                "Iceberg manifest partition specification differs from its list",
            ));
        }
        for entry in manifest.entries() {
            if !entry.is_alive() || !pending.remove(entry.file_path()) {
                continue;
            }
            let partition = entry.data_file().partition();
            if partition_type.fields().len() != partition.fields().len() {
                return Err(invalid("Iceberg partition type and values differ"));
            }
            let values = partition
                .iter()
                .zip(partition_type.fields())
                .map(|(value, field)| match value {
                    Some(value) => value.clone().try_into_json(&field.field_type),
                    None => Ok(serde_json::Value::Null),
                })
                .collect::<Result<Vec<_>>>()?;
            partitions.insert(
                entry.file_path().to_owned(),
                FrozenPartition {
                    spec: spec.clone(),
                    values,
                },
            );
        }
    }
    if !pending.is_empty() {
        return Err(invalid("Iceberg task is absent from pinned data manifests"));
    }
    Ok(partitions)
}

pub fn inspect_metadata(
    metadata_bytes: &[u8],
    selection: Selection,
    columns: &[String],
    limits: &Limits,
) -> Result<(TableMetadata, Option<i64>, SchemaRef, String)> {
    if metadata_bytes.len() as u64 > limits.metadata_bytes
        || limits.batch_rows == 0
        || limits.batch_bytes == 0
    {
        return Err(invalid("Iceberg metadata or batch limit invalid"));
    }
    let raw: serde_json::Value = serde_json::from_slice(metadata_bytes)
        .map_err(|_| invalid("invalid Iceberg metadata JSON"))?;
    if raw
        .get("properties")
        .and_then(serde_json::Value::as_object)
        .is_some_and(|properties| {
            properties.keys().any(|name| {
                let normalized: String = name
                    .chars()
                    .filter(|ch| ch.is_ascii_alphanumeric())
                    .flat_map(char::to_lowercase)
                    .collect();
                ["token", "secret", "password", "credential", "accesskey"]
                    .iter()
                    .any(|needle| normalized.contains(needle))
            })
        })
    {
        return Err(invalid(
            "Iceberg table properties must not contain storage or catalog credentials",
        ));
    }
    let metadata: TableMetadata = serde_json::from_value(raw.clone())
        .map_err(|_| invalid("invalid Iceberg table metadata"))?;
    if !matches!(
        metadata.format_version(),
        FormatVersion::V1 | FormatVersion::V2
    ) || metadata.encryption_keys_iter().next().is_some()
    {
        return Err(invalid(
            "only unencrypted Iceberg v1/v2 tables are supported",
        ));
    }
    let snapshot_id = match selection {
        Selection::Current => metadata.current_snapshot_id(),
        Selection::SnapshotId(id) => {
            let id = id
                .parse::<i64>()
                .map_err(|_| invalid("invalid Iceberg snapshot ID"))?;
            metadata
                .snapshot_by_id(id)
                .ok_or_else(|| invalid("Iceberg snapshot missing or expired"))?;
            Some(id)
        }
        Selection::Tag(tag) => {
            if raw
                .get("refs")
                .and_then(|v| v.get(&tag))
                .and_then(|v| v.get("type"))
                .and_then(|v| v.as_str())
                != Some("tag")
            {
                return Err(invalid("Iceberg tag does not exist or is a branch"));
            }
            Some(
                metadata
                    .snapshot_for_ref(&tag)
                    .ok_or_else(|| invalid("Iceberg tag snapshot missing"))?
                    .snapshot_id(),
            )
        }
    };
    let schema = match snapshot_id {
        Some(id) => metadata
            .snapshot_by_id(id)
            .ok_or_else(|| invalid("Iceberg snapshot missing"))?
            .schema(&metadata)?,
        None => metadata.current_schema().clone(),
    };
    let full_schema = iceberg::arrow::schema_to_arrow_schema(&schema)?;
    let arrow_schema = if columns.is_empty() {
        Arc::new(full_schema)
    } else {
        let indices = columns
            .iter()
            .map(|name| {
                full_schema
                    .index_of(name)
                    .map_err(|_| invalid("selected Iceberg column missing"))
            })
            .collect::<Result<Vec<_>>>()?;
        Arc::new(
            full_schema
                .project(&indices)
                .map_err(|_| invalid("invalid Iceberg projection"))?,
        )
    };
    Ok((
        metadata,
        snapshot_id,
        arrow_schema,
        schema.schema_id().to_string(),
    ))
}

async fn preflight_deletes(
    table: &Table,
    deletes: &BTreeMap<String, u64>,
    limits: &Limits,
) -> Result<()> {
    if deletes
        .values()
        .try_fold(0_u64, |n, v| n.checked_add(*v))
        .is_none_or(|n| n > limits.delete_bytes)
    {
        return Err(invalid("Iceberg scan exceeds delete byte limit"));
    }
    // Preflight footer counts before native delete loaders build their in-memory
    // predicates/bitmaps. Compressed object size alone does not bound delete state.
    let mut decoded_delete_bytes = 0_u64;
    let mut delete_rows = 0_u64;
    for (uri, size) in deletes {
        let input = table.file_io().new_input(uri)?;
        let reader = iceberg::arrow::ArrowFileReader::new(
            FileMetadata { size: *size },
            input.reader().await?,
        );
        let builder = parquet::arrow::ParquetRecordBatchStreamBuilder::new(reader)
            .await
            .map_err(|_| invalid("invalid Iceberg Parquet delete file"))?;
        let metadata = builder.metadata();
        delete_rows = delete_rows
            .checked_add(
                u64::try_from(metadata.file_metadata().num_rows())
                    .map_err(|_| invalid("negative Iceberg delete count"))?,
            )
            .ok_or_else(|| invalid("Iceberg delete count overflow"))?;
        for group in metadata.row_groups() {
            decoded_delete_bytes = decoded_delete_bytes
                .checked_add(
                    u64::try_from(group.total_byte_size())
                        .map_err(|_| invalid("negative Iceberg delete size"))?,
                )
                .ok_or_else(|| invalid("Iceberg delete size overflow"))?;
        }
        if delete_rows > limits.delete_rows || decoded_delete_bytes > limits.delete_bytes {
            return Err(invalid("Iceberg decoded delete state exceeds budget"));
        }
    }
    Ok(())
}

/// Backpressure follows the returned stream; native delete processing uses bounded inputs.
#[cfg(test)]
pub fn read(resolved: Resolved) -> Result<BoxStream<'static, Result<RecordBatch>>> {
    let limit = resolved.limits.batch_bytes;
    let reader = resolved
        .table
        .reader_builder()
        .with_batch_size(resolved.limits.batch_rows)
        .with_data_file_concurrency_limit(1)
        .with_range_fetch_concurrency(1)
        .build();
    let tasks = futures::stream::iter(resolved.tasks.into_iter().map(Ok)).boxed();
    Ok(reader
        .read(tasks)?
        .stream()
        .map(move |batch| {
            let batch = batch?;
            if batch.get_array_memory_size() > limit {
                return Err(invalid("Iceberg logical batch exceeds memory budget"));
            }
            Ok(batch)
        })
        .boxed())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::{
        array::{ArrayRef, Int64Array, StringArray},
        datatypes::{DataType, Field, Schema},
    };
    use iceberg::{scan::FileScanTaskDeleteFile, spec::DataContentType};
    use std::collections::HashMap;
    #[derive(Debug)]
    struct MemoryAccess(Arc<object_store::memory::InMemory>);
    impl StorageAccess for MemoryAccess {
        fn resolve(&self, uri: &str) -> Result<(Arc<dyn ObjectStore>, Path)> {
            let path = uri
                .strip_prefix("s3://allowed/table/")
                .ok_or_else(|| invalid("URI outside connector scope"))?;
            if path.contains("..") || path.contains('?') || path.contains('#') {
                return Err(invalid("invalid object path"));
            }
            Ok((self.0.clone(), Path::from(path)))
        }
    }
    fn metadata() -> Vec<u8> {
        serde_json::to_vec(&serde_json::json!({
            "format-version":2,"table-uuid":"9c12d441-03fe-4693-9a96-a0705ddf69c1", "location":"s3://allowed/table/", "last-sequence-number":0,"last-updated-ms":1602638573590_i64,"last-column-id":1,"current-schema-id":0,
            "schemas":[{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":false,"type":"long"}]}],
            "default-spec-id":0,"partition-specs":[{"spec-id":0,"fields":[]}],"last-partition-id":999,"default-sort-order-id":0,"sort-orders":[{"order-id":0,"fields":[]}],"snapshots":[],"snapshot-log":[],"metadata-log":[]
        })).unwrap()
    }
    fn field(name: &str, ty: DataType, id: i32) -> Field {
        Field::new(name, ty, true).with_metadata(HashMap::from([(
            "PARQUET:field_id".to_owned(),
            id.to_string(),
        )]))
    }
    async fn put_parquet(
        store: &object_store::memory::InMemory,
        path: &str,
        schema: SchemaRef,
        cols: Vec<ArrayRef>,
    ) -> u64 {
        let batch = RecordBatch::try_new(schema.clone(), cols).unwrap();
        let mut buf = Vec::new();
        let mut writer = parquet::arrow::ArrowWriter::try_new(&mut buf, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let size = buf.len() as u64;
        store
            .put(&Path::from(path), Bytes::from(buf).into())
            .await
            .unwrap();
        size
    }
    #[tokio::test]
    async fn empty_resolution_and_explicit_missing_snapshot() {
        let access = Arc::new(MemoryAccess(
            Arc::new(object_store::memory::InMemory::new()),
        ));
        let resolved = resolve(
            "s3://allowed/table/v1.json",
            &metadata(),
            access.clone(),
            Selection::Current,
            &[],
            Limits::default(),
        )
        .await
        .unwrap();
        assert_eq!(resolved.snapshot_id, None);
        assert_eq!(resolved.schema.field(0).name(), "id");
        assert!(
            read(resolved)
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            resolve(
                "s3://allowed/table/v1.json",
                &metadata(),
                access.clone(),
                Selection::SnapshotId("123".into()),
                &[],
                Limits::default()
            )
            .await
            .is_err()
        );
        assert!(
            resolve(
                "s3://other/table/v1.json",
                &metadata(),
                access,
                Selection::Current,
                &[],
                Limits::default()
            )
            .await
            .is_err()
        );
    }
    #[tokio::test]
    async fn native_mixed_deletes_remove_null_and_position_rows() {
        let store = Arc::new(object_store::memory::InMemory::new());
        let access = Arc::new(MemoryAccess(store.clone()));
        let mut resolved = resolve(
            "s3://allowed/table/v1.json",
            &metadata(),
            access,
            Selection::Current,
            &[],
            Limits::default(),
        )
        .await
        .unwrap();
        let schema = Arc::new(Schema::new(vec![field("id", DataType::Int64, 1)]));
        let size = put_parquet(
            &store,
            "data.parquet",
            schema.clone(),
            vec![Arc::new(Int64Array::from(vec![
                Some(1),
                Some(2),
                None,
                Some(4),
            ]))],
        )
        .await;
        let eq_size = put_parquet(
            &store,
            "eq.parquet",
            schema,
            vec![Arc::new(Int64Array::from(vec![Some(2), None]))],
        )
        .await;
        let pos_schema = Arc::new(Schema::new(vec![
            field("file_path", DataType::Utf8, 2147483546),
            field("pos", DataType::Int64, 2147483545),
        ]));
        let pos_size = put_parquet(
            &store,
            "pos.parquet",
            pos_schema,
            vec![
                Arc::new(StringArray::from(vec!["s3://allowed/table/data.parquet"])),
                Arc::new(Int64Array::from(vec![3])),
            ],
        )
        .await;
        let schema = resolved.table.metadata().current_schema().clone();
        resolved.tasks.push(
            FileScanTask::builder()
                .with_file_size_in_bytes(size)
                .with_start(0)
                .with_length(size)
                .with_record_count(Some(4))
                .with_data_file_path("s3://allowed/table/data.parquet".into())
                .with_data_file_format(DataFileFormat::Parquet)
                .with_schema(schema)
                .with_project_field_ids(vec![1])
                .with_case_sensitive(true)
                .with_deletes(vec![
                    FileScanTaskDeleteFile::builder()
                        .with_file_path("s3://allowed/table/eq.parquet".into())
                        .with_file_size_in_bytes(eq_size)
                        .with_file_type(DataContentType::EqualityDeletes)
                        .with_partition_spec_id(0)
                        .with_equality_ids(Some(vec![1]))
                        .build(),
                    FileScanTaskDeleteFile::builder()
                        .with_file_path("s3://allowed/table/pos.parquet".into())
                        .with_file_size_in_bytes(pos_size)
                        .with_file_type(DataContentType::PositionDeletes)
                        .with_partition_spec_id(0)
                        .build(),
                ])
                .build(),
        );
        let batches = read(resolved)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let vals = batches
            .iter()
            .flat_map(|b| {
                b.column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .iter()
            })
            .collect::<Vec<_>>();
        assert_eq!(vals, vec![Some(1)]);
    }
    #[tokio::test]
    async fn bridge_is_read_only_and_budgets_ranges() {
        let access = Arc::new(MemoryAccess(
            Arc::new(object_store::memory::InMemory::new()),
        ));
        let bridge = Bridge {
            access,
            limits: Limits::default(),
            strict: false,
            consumed: Arc::new(AtomicU64::new(0)),
            avro_budget: Limits::default().avro_budget(),
            objects: Arc::new(Mutex::new(BTreeMap::new())),
        };
        assert!(
            Storage::write(&bridge, "s3://allowed/table/a", Bytes::new())
                .await
                .is_err()
        );
        assert!(serde_json::to_vec(&bridge).is_err());
        assert!(
            bridge
                .charge(bridge.limits.range_bytes + 1, bridge.limits.range_bytes)
                .is_err()
        );
        assert!(bridge.reader("s3://outside/a").await.is_err());
    }
    #[tokio::test]
    async fn conditional_ranges_reject_mutated_source_objects() {
        let store = Arc::new(object_store::memory::InMemory::new());
        store
            .put(&Path::from("manifest"), Bytes::from_static(b"old").into())
            .await
            .unwrap();
        let bridge = Bridge {
            access: Arc::new(MemoryAccess(store.clone())),
            limits: Limits::default(),
            strict: false,
            consumed: Arc::new(AtomicU64::new(0)),
            avro_budget: Limits::default().avro_budget(),
            objects: Arc::new(Mutex::new(BTreeMap::new())),
        };
        bridge.pinned("s3://allowed/table/manifest").await.unwrap();
        store
            .put(&Path::from("manifest"), Bytes::from_static(b"new").into())
            .await
            .unwrap();
        assert!(
            bridge
                .range("s3://allowed/table/manifest", 0..3)
                .await
                .is_err()
        );
    }
    fn compressed_expansion() -> Vec<u8> {
        let schema = apache_avro::Schema::parse_str(r#""string""#).unwrap();
        let mut writer = apache_avro::Writer::with_codec(
            &schema,
            Vec::new(),
            apache_avro::Codec::Deflate(Default::default()),
        );
        writer
            .append(apache_avro::types::Value::String("x".repeat(100_000)))
            .unwrap();
        let compressed = writer.into_inner().unwrap();
        assert!(compressed.len() < 1024);
        compressed
    }

    #[tokio::test]
    async fn scan_rejects_manifest_list_expansion_before_native_decode() {
        let store = Arc::new(object_store::memory::InMemory::new());
        let compressed = compressed_expansion();
        store
            .put(&Path::from("list.avro"), compressed.into())
            .await
            .unwrap();

        let mut raw: serde_json::Value = serde_json::from_slice(&metadata()).unwrap();
        raw["current-snapshot-id"] = serde_json::json!(11);
        raw["last-sequence-number"] = serde_json::json!(1);
        raw["snapshots"] = serde_json::json!([
            {"snapshot-id":11,"sequence-number":1,"timestamp-ms":1602638573590_i64,
             "manifest-list":"s3://allowed/table/list.avro","summary":{"operation":"append"},"schema-id":0}
        ]);
        let bytes = serde_json::to_vec(&raw).unwrap();
        let access = Arc::new(MemoryAccess(store));
        for (limits, reason) in [
            (
                Limits {
                    decoded_metadata_bytes: 1024,
                    ..Limits::default()
                },
                "decompressed metadata byte limit",
            ),
            (
                Limits {
                    metadata_entries: 0,
                    ..Limits::default()
                },
                "decoded manifest entry limit",
            ),
        ] {
            let error = resolve(
                "s3://allowed/table/metadata.json",
                &bytes,
                access.clone(),
                Selection::Current,
                &[],
                limits,
            )
            .await
            .unwrap_err();
            assert!(error.to_string().contains(reason), "{error}");
        }
    }

    #[tokio::test]
    async fn manifests_pin_snapshots_and_apply_equality_sequence_rules() {
        use iceberg::spec::{DataFileBuilder, ManifestListWriter, ManifestWriterBuilder};
        let store = Arc::new(object_store::memory::InMemory::new());
        let access = Arc::new(MemoryAccess(store.clone()));
        let schema = Arc::new(Schema::new(vec![field("id", DataType::Int64, 1)]));
        let old_size = put_parquet(
            &store,
            "old.parquet",
            schema.clone(),
            vec![Arc::new(Int64Array::from(vec![1, 2]))],
        )
        .await;
        let new_size = put_parquet(
            &store,
            "new.parquet",
            schema.clone(),
            vec![Arc::new(Int64Array::from(vec![2, 3]))],
        )
        .await;
        let delete_size = put_parquet(
            &store,
            "eq.parquet",
            schema,
            vec![Arc::new(Int64Array::from(vec![2]))],
        )
        .await;
        let native_io = iceberg::io::FileIO::new_with_memory();
        let base: TableMetadata = serde_json::from_slice(&metadata()).unwrap();
        let data_file = |path: &str, size: u64, rows: u64, content: DataContentType| {
            DataFileBuilder::default()
                .content(content)
                .file_path(format!("s3://allowed/table/{path}"))
                .file_format(DataFileFormat::Parquet)
                .file_size_in_bytes(size)
                .record_count(rows)
                .equality_ids(if content == DataContentType::EqualityDeletes {
                    Some(vec![1])
                } else {
                    None
                })
                .build()
                .unwrap()
        };
        let mut manifests = Vec::new();
        for (name, snapshot, include_new) in [("data11.avro", 11, false), ("data22.avro", 22, true)]
        {
            let mut writer = ManifestWriterBuilder::new(
                native_io
                    .new_output(format!("s3://allowed/table/{name}"))
                    .unwrap(),
                Some(snapshot),
                base.current_schema().clone(),
                base.default_partition_spec().as_ref().clone(),
            )
            .build_v2_data();
            writer
                .add_file(
                    data_file("old.parquet", old_size, 2, DataContentType::Data),
                    1,
                )
                .unwrap();
            if include_new {
                writer
                    .add_file(
                        data_file("new.parquet", new_size, 2, DataContentType::Data),
                        2,
                    )
                    .unwrap();
            }
            manifests.push(writer.write_manifest_file().await.unwrap());
        }
        let mut writer = ManifestWriterBuilder::new(
            native_io
                .new_output("s3://allowed/table/deletes22.avro")
                .unwrap(),
            Some(22),
            base.current_schema().clone(),
            base.default_partition_spec().as_ref().clone(),
        )
        .build_v2_deletes();
        writer
            .add_file(
                data_file(
                    "eq.parquet",
                    delete_size,
                    1,
                    DataContentType::EqualityDeletes,
                ),
                2,
            )
            .unwrap();
        let deletes = writer.write_manifest_file().await.unwrap();
        for (snapshot, sequence, manifest) in [
            (11, 1, vec![manifests[0].clone()]),
            (22, 2, vec![manifests[1].clone(), deletes]),
        ] {
            let output = native_io
                .new_output(format!("s3://allowed/table/list{snapshot}.avro"))
                .unwrap();
            let mut writer = ManifestListWriter::v2(
                output.writer().await.unwrap(),
                snapshot,
                (snapshot == 22).then_some(11),
                sequence,
            );
            writer.add_manifests(manifest.into_iter()).unwrap();
            writer.close().await.unwrap();
        }
        for name in [
            "data11.avro",
            "data22.avro",
            "deletes22.avro",
            "list11.avro",
            "list22.avro",
        ] {
            let bytes = native_io
                .new_input(format!("s3://allowed/table/{name}"))
                .unwrap()
                .read()
                .await
                .unwrap();
            store.put(&Path::from(name), bytes.into()).await.unwrap();
        }
        let mut raw: serde_json::Value = serde_json::from_slice(&metadata()).unwrap();
        raw["last-sequence-number"] = serde_json::json!(2);
        raw["current-snapshot-id"] = serde_json::json!(22);
        raw["snapshots"] = serde_json::json!([
            {"snapshot-id":11,"sequence-number":1,"timestamp-ms":1602638573590_i64,"manifest-list":"s3://allowed/table/list11.avro","summary":{"operation":"append"},"schema-id":0},
            {"snapshot-id":22,"parent-snapshot-id":11,"sequence-number":2,"timestamp-ms":1602638573591_i64,"manifest-list":"s3://allowed/table/list22.avro","summary":{"operation":"overwrite"},"schema-id":0}
        ]);
        raw["refs"] = serde_json::json!({"release":{"snapshot-id":11,"type":"tag"}});
        let bytes = serde_json::to_vec(&raw).unwrap();
        for (selection, expected_snapshot, expected) in [
            (Selection::Current, "22", vec![Some(1), Some(2), Some(3)]),
            (
                Selection::SnapshotId("11".into()),
                "11",
                vec![Some(1), Some(2)],
            ),
            (
                Selection::Tag("release".into()),
                "11",
                vec![Some(1), Some(2)],
            ),
        ] {
            let resolved = resolve(
                "s3://allowed/table/v1.json",
                &bytes,
                access.clone(),
                selection,
                &[],
                Limits::default(),
            )
            .await
            .unwrap();
            assert_eq!(resolved.snapshot_id.as_deref(), Some(expected_snapshot));
            assert!(
                resolved.plan_inventory["objects"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|v| v["uri"] == "s3://allowed/table/old.parquet" && v["etag"].is_string())
            );
            let batches = read(resolved)
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            let mut values = batches
                .iter()
                .flat_map(|b| {
                    b.column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .iter()
                })
                .collect::<Vec<_>>();
            values.sort();
            assert_eq!(values, expected);
        }

        store
            .put(&Path::from("data22.avro"), compressed_expansion().into())
            .await
            .unwrap();
        let error = resolve(
            "s3://allowed/table/v1.json",
            &bytes,
            access,
            Selection::Current,
            &[],
            Limits {
                decoded_metadata_bytes: 16 * 1024,
                ..Limits::default()
            },
        )
        .await
        .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("decompressed metadata byte limit"),
            "{error}"
        );
    }
    #[tokio::test]
    async fn credential_properties_rejected_before_any_source_object_read() {
        let access = Arc::new(MemoryAccess(
            Arc::new(object_store::memory::InMemory::new()),
        ));
        for key in [
            "s3.access-key-id",
            "S3_SECRET_ACCESS_KEY",
            "rest.Token",
            "db.pass_word",
            "client.credentials",
        ] {
            let mut raw: serde_json::Value = serde_json::from_slice(&metadata()).unwrap();
            raw["properties"] = serde_json::json!({key:"sensitive-value-never-reported"});
            let error = resolve(
                "s3://allowed/table/v1.json",
                &serde_json::to_vec(&raw).unwrap(),
                access.clone(),
                Selection::Current,
                &[],
                Limits::default(),
            )
            .await
            .unwrap_err();
            assert!(!error.to_string().contains("sensitive-value-never-reported"));
            assert!(error.to_string().contains("must not contain"));
        }
        let mut raw: serde_json::Value = serde_json::from_slice(&metadata()).unwrap();
        raw["properties"] =
            serde_json::json!({"write.format.default":"parquet","owner":"analytics"});
        resolve(
            "s3://allowed/table/v1.json",
            &serde_json::to_vec(&raw).unwrap(),
            access,
            Selection::Current,
            &[],
            Limits::default(),
        )
        .await
        .unwrap();
    }
    #[tokio::test]
    async fn field_id_schema_and_partition_evolution_preserve_logical_rows() {
        use iceberg::spec::{
            DataFileBuilder, Literal, ManifestListWriter, ManifestWriterBuilder, Struct,
        };
        let store = Arc::new(object_store::memory::InMemory::new());
        let access = Arc::new(MemoryAccess(store.clone()));
        // Physical order deliberately differs from both table schemas. Field ID2
        // changes name; ID3 is absent from old files and must become null.
        let old_schema = Arc::new(Schema::new(vec![
            field("legacy_value", DataType::Int64, 2),
            field("id", DataType::Int64, 1),
        ]));
        let old_size = put_parquet(
            &store,
            "evolution-old.parquet",
            old_schema,
            vec![
                Arc::new(Int64Array::from(vec![101, 102])),
                Arc::new(Int64Array::from(vec![1, 2])),
            ],
        )
        .await;
        let new_schema = Arc::new(Schema::new(vec![
            field("renamed", DataType::Int64, 2),
            field("added", DataType::Utf8, 3),
        ]));
        let new_size = put_parquet(
            &store,
            "evolution-new.parquet",
            new_schema,
            vec![
                Arc::new(Int64Array::from(vec![103])),
                Arc::new(StringArray::from(vec!["new"])),
            ],
        )
        .await;
        let mut raw: serde_json::Value = serde_json::from_slice(&metadata()).unwrap();
        raw["last-column-id"] = serde_json::json!(3);
        raw["current-schema-id"] = serde_json::json!(1);
        raw["schemas"] = serde_json::json!([
            {"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":false,"type":"long"},{"id":2,"name":"legacy_value","required":false,"type":"long"}]},
            {"type":"struct","schema-id":1,"fields":[{"id":3,"name":"added","required":false,"type":"string"},{"id":1,"name":"id","required":false,"type":"long"},{"id":2,"name":"renamed","required":false,"type":"long"}]}
        ]);
        raw["partition-specs"] = serde_json::json!([
            {"spec-id":0,"fields":[]},
            {"spec-id":1,"fields":[{"name":"id_part","transform":"identity","source-id":1,"field-id":1000}]}
        ]);
        raw["default-spec-id"] = serde_json::json!(1);
        raw["last-partition-id"] = serde_json::json!(1000);
        let base: TableMetadata = serde_json::from_value(raw.clone()).unwrap();
        let native_io = iceberg::io::FileIO::new_with_memory();
        let mut manifests = Vec::new();
        for (name, schema_id, spec_id, file, size, count, partition) in [
            (
                "evolution-old.avro",
                0,
                0,
                "evolution-old.parquet",
                old_size,
                2,
                Struct::empty(),
            ),
            (
                "evolution-new.avro",
                1,
                1,
                "evolution-new.parquet",
                new_size,
                1,
                Struct::from_iter([Some(Literal::long(3))]),
            ),
        ] {
            let mut writer = ManifestWriterBuilder::new(
                native_io
                    .new_output(format!("s3://allowed/table/{name}"))
                    .unwrap(),
                Some(if spec_id == 0 { 11 } else { 22 }),
                base.schema_by_id(schema_id).unwrap().clone(),
                base.partition_spec_by_id(spec_id).unwrap().as_ref().clone(),
            )
            .build_v2_data();
            writer
                .add_file(
                    DataFileBuilder::default()
                        .content(DataContentType::Data)
                        .file_path(format!("s3://allowed/table/{file}"))
                        .file_format(DataFileFormat::Parquet)
                        .file_size_in_bytes(size)
                        .record_count(count)
                        .partition_spec_id(spec_id)
                        .partition(partition)
                        .build()
                        .unwrap(),
                    if spec_id == 0 { 1 } else { 2 },
                )
                .unwrap();
            let mut manifest = writer.write_manifest_file().await.unwrap();
            // This old manifest is retained by snapshot22 after commit11.
            manifest.sequence_number = if spec_id == 0 { 1 } else { 2 };
            manifests.push(manifest);
        }
        for (snapshot, files) in [(11, vec![manifests[0].clone()]), (22, manifests)] {
            let output = native_io
                .new_output(format!("s3://allowed/table/evolution-list{snapshot}.avro"))
                .unwrap();
            let mut writer = ManifestListWriter::v2(
                output.writer().await.unwrap(),
                snapshot,
                (snapshot == 22).then_some(11),
                if snapshot == 11 { 1 } else { 2 },
            );
            writer.add_manifests(files.into_iter()).unwrap();
            writer.close().await.unwrap();
        }
        for name in [
            "evolution-old.avro",
            "evolution-new.avro",
            "evolution-list11.avro",
            "evolution-list22.avro",
        ] {
            let bytes = native_io
                .new_input(format!("s3://allowed/table/{name}"))
                .unwrap()
                .read()
                .await
                .unwrap();
            store.put(&Path::from(name), bytes.into()).await.unwrap();
        }
        raw["last-sequence-number"] = serde_json::json!(2);
        raw["current-snapshot-id"] = serde_json::json!(22);
        raw["snapshots"] = serde_json::json!([
            {"snapshot-id":11,"sequence-number":1,"timestamp-ms":1602638573590_i64,"manifest-list":"s3://allowed/table/evolution-list11.avro","summary":{"operation":"append"},"schema-id":0},
            {"snapshot-id":22,"parent-snapshot-id":11,"sequence-number":2,"timestamp-ms":1602638573591_i64,"manifest-list":"s3://allowed/table/evolution-list22.avro","summary":{"operation":"append"},"schema-id":1}
        ]);
        let bytes = serde_json::to_vec(&raw).unwrap();
        let projection = vec!["renamed".into(), "id".into(), "added".into()];
        let resolved = resolve(
            "s3://allowed/table/evolution.json",
            &bytes,
            access.clone(),
            Selection::SnapshotId("22".into()),
            &projection,
            Limits::default(),
        )
        .await
        .unwrap();
        assert_eq!(resolved.schema_id, "1");
        assert_eq!(resolved.tasks.len(), 2);
        assert_eq!(
            resolved
                .schema
                .fields()
                .iter()
                .map(|f| f.name().as_str())
                .collect::<Vec<_>>(),
            vec!["renamed", "id", "added"]
        );
        let mut batches = Vec::new();
        let encoded = serde_json::to_vec(&resolved.freeze_tasks().unwrap()).unwrap();
        let tasks: Vec<FrozenTask> = serde_json::from_slice(&encoded).unwrap();
        let mut changed = None;
        for task in tasks {
            if task.file().ends_with("evolution-new.parquet") {
                assert_eq!(
                    task.partition_labels().get("id_part").map(String::as_str),
                    Some("3")
                );
                changed = Some(serde_json::to_vec(&task).unwrap());
            }
            let replica = Arc::new(MemoryAccess(store.clone()));
            batches.extend(
                task.read(replica, Limits::default())
                    .unwrap()
                    .try_collect::<Vec<_>>()
                    .await
                    .unwrap(),
            );
        }
        let mut rows = Vec::new();
        for batch in &batches {
            assert_eq!(
                batch
                    .schema()
                    .fields()
                    .iter()
                    .map(|f| f.name().as_str())
                    .collect::<Vec<_>>(),
                vec!["renamed", "id", "added"]
            );
            let values = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let ids = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let added = batch
                .column(2)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            for i in 0..batch.num_rows() {
                rows.push((
                    ids.value(i),
                    values.value(i),
                    added.iter().nth(i).unwrap().map(str::to_owned),
                ));
            }
        }
        rows.sort();
        assert_eq!(
            rows,
            vec![(1, 101, None), (2, 102, None), (3, 103, Some("new".into()))]
        );
        store
            .put(
                &Path::from("evolution-new.parquet"),
                Bytes::from_static(b"replaced").into(),
            )
            .await
            .unwrap();
        let replica = Arc::new(MemoryAccess(store.clone()));
        let changed: FrozenTask = serde_json::from_slice(&changed.unwrap()).unwrap();
        let replay = changed
            .read(replica, Limits::default())
            .unwrap()
            .try_collect::<Vec<_>>()
            .await;
        assert!(
            replay.is_err(),
            "a fresh worker must reject a replaced data object"
        );
        let old_projection = vec!["legacy_value".into(), "id".into()];
        let old = resolve(
            "s3://allowed/table/evolution.json",
            &bytes,
            access,
            Selection::SnapshotId("11".into()),
            &old_projection,
            Limits::default(),
        )
        .await
        .unwrap();
        assert_eq!(old.schema_id, "0");
        assert_eq!(old.tasks.len(), 1);
        let old_batches = read(old).unwrap().try_collect::<Vec<_>>().await.unwrap();
        assert_eq!(
            old_batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
            2
        );
        assert!(
            old_batches
                .iter()
                .all(|batch| batch.schema().field(0).name() == "legacy_value")
        );
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ObjectPin {
    uri: String,
    size: u64,
    etag: Option<String>,
    version: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct FrozenTask {
    task: FileScanTask,
    partition: FrozenPartition,
    name_mapping: Option<Arc<NameMapping>>,
    objects: Vec<ObjectPin>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct FrozenPartition {
    spec: PartitionSpec,
    values: Vec<serde_json::Value>,
}

impl Resolved {
    pub fn freeze_tasks(&self) -> Result<Vec<FrozenTask>> {
        let objects: Vec<ObjectPin> =
            serde_json::from_value(self.plan_inventory["objects"].clone())
                .map_err(|_| invalid("invalid Iceberg object inventory"))?;
        let by_path: BTreeMap<_, _> = objects.iter().map(|pin| (pin.uri.as_str(), pin)).collect();
        self.tasks
            .iter()
            .map(|task| {
                let mut task = task.clone();
                task.partition = None;
                task.partition_spec = None;
                let name_mapping = task.name_mapping.take();
                let partition = self
                    .partitions
                    .get(&task.data_file_path)
                    .cloned()
                    .ok_or_else(|| invalid("Iceberg task lacks historical partition identity"))?;
                let mut paths = std::collections::BTreeSet::from([task.data_file_path.as_str()]);
                paths.extend(task.deletes.iter().map(|delete| delete.file_path.as_str()));
                let objects = paths
                    .into_iter()
                    .map(|path| {
                        by_path.get(path).map(|pin| (*pin).clone()).ok_or_else(|| {
                            invalid("Iceberg task lacks an immutable source file pin")
                        })
                    })
                    .collect::<Result<Vec<_>>>()?;
                Ok(FrozenTask {
                    task,
                    partition,
                    name_mapping,
                    objects,
                })
            })
            .collect()
    }
}

impl FrozenTask {
    pub fn estimated_bytes(&self) -> Option<u64> {
        self.objects
            .iter()
            .try_fold(0u64, |sum, object| sum.checked_add(object.size))
    }

    pub fn file(&self) -> &str {
        &self.task.data_file_path
    }

    pub fn partition_labels(&self) -> std::collections::HashMap<String, String> {
        self.partition
            .spec
            .fields()
            .iter()
            .zip(&self.partition.values)
            .filter(|(_, value)| !value.is_null())
            .map(|(field, value)| {
                (
                    field.name.clone(),
                    value
                        .as_str()
                        .map_or_else(|| value.to_string(), str::to_owned),
                )
            })
            .collect()
    }

    pub fn object_identity(&self) -> Result<Vec<u8>> {
        let object = self
            .objects
            .iter()
            .find(|object| object.uri == self.task.data_file_path)
            .ok_or_else(|| invalid("Iceberg data file pin missing"))?;
        serde_json::to_vec(object).map_err(|_| invalid("Iceberg data file pin cannot be encoded"))
    }

    pub fn read(
        self,
        access: Arc<dyn StorageAccess>,
        limits: Limits,
    ) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        let mut task = self.task;
        if self.partition.spec.fields().len() != self.partition.values.len() {
            return Err(invalid("Iceberg task partition values are incomplete"));
        }
        // Native projection only uses identity transforms as constants.
        // Skip historical columns absent from the selected snapshot schema
        // and decode remaining constants using the current snapshot type.
        let mut identity_fields = Vec::new();
        let mut identity_values = Vec::new();
        for (field, value) in self
            .partition
            .spec
            .fields()
            .iter()
            .zip(self.partition.values)
        {
            if field.transform == Transform::Identity
                && let Some(source) = task.schema().field_by_id(field.source_id)
            {
                identity_fields.push(field.clone().into_unbound());
                identity_values.push(Literal::try_from_json(value, &source.field_type)?);
            }
        }
        if !identity_fields.is_empty() {
            let spec = UnboundPartitionSpec::builder()
                .with_spec_id(self.partition.spec.spec_id())
                .add_partition_fields(identity_fields)?
                .build()
                .bind(task.schema_ref())?;
            task.partition_spec = Some(Arc::new(spec));
            task.partition = Some(identity_values.into_iter().collect());
        }
        task.name_mapping = self.name_mapping;
        let mut objects = BTreeMap::new();
        for pin in self.objects {
            let (_, location) = access.resolve(&pin.uri)?;
            if pin.etag.is_none() && pin.version.is_none() {
                return Err(invalid("Iceberg task object is not pinned"));
            }
            let metadata = ObjectMeta {
                location,
                size: pin.size,
                last_modified: Default::default(),
                e_tag: pin.etag,
                version: pin.version,
            };
            if objects.insert(pin.uri, metadata).is_some() {
                return Err(invalid("Iceberg task repeats source object identity"));
            }
        }
        let bridge = Bridge {
            access,
            limits: limits.clone(),
            consumed: Arc::new(AtomicU64::new(0)),
            avro_budget: limits.avro_budget(),
            objects: Arc::new(Mutex::new(objects)),
            strict: true,
        };
        let schema = iceberg::arrow::schema_to_arrow_schema(task.schema())?;
        let io = FileIOBuilder::new(Arc::new(bridge)).build();
        let runtime = iceberg::Runtime::try_current()?;
        let reader = iceberg::arrow::ArrowReaderBuilder::new(io, runtime)
            .with_batch_size(limits.batch_rows)
            .with_data_file_concurrency_limit(1)
            .with_range_fetch_concurrency(1)
            .build();
        let stream = reader
            .read(futures::stream::once(async { Ok(task) }).boxed())?
            .stream();
        Ok(stream
            .map(move |batch| {
                let batch = batch?;
                if batch.get_array_memory_size() > limits.batch_bytes {
                    return Err(invalid("Iceberg logical batch exceeds memory budget"));
                }
                decode_partition_constants(batch, &schema)
            })
            .boxed())
    }
}

fn decode_partition_constants(
    batch: RecordBatch,
    schema: &arrow::datatypes::Schema,
) -> Result<RecordBatch> {
    use arrow::datatypes::{DataType, Schema};
    if !batch
        .schema()
        .fields()
        .iter()
        .any(|field| matches!(field.data_type(), DataType::RunEndEncoded(..)))
    {
        return Ok(batch);
    }
    // The native reader emits identity partition constants as run arrays.
    // Decode using the snapshot's original Arrow type, including timestamps.
    let actual = batch.schema();
    let mut fields = Vec::with_capacity(batch.num_columns());
    let mut columns = Vec::with_capacity(batch.num_columns());
    for (field, array) in actual.fields().iter().zip(batch.columns()) {
        if matches!(field.data_type(), DataType::RunEndEncoded(..)) {
            let expected = schema
                .field_with_name(field.name())
                .map_err(|_| invalid("unknown Iceberg partition column"))?;
            let decoded = arrow::compute::cast_with_options(
                array,
                expected.data_type(),
                &arrow::compute::CastOptions {
                    safe: false,
                    ..Default::default()
                },
            )
            .map_err(|_| invalid("could not decode typed Iceberg partition constant"))?;
            columns.push(decoded);
            fields.push(Arc::new(expected.clone()));
        } else {
            columns.push(array.clone());
            fields.push(field.clone());
        }
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
        .map_err(|_| invalid("decoded Iceberg partition column does not match schema"))
}

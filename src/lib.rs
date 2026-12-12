use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use connectrpc::ErrorCode;
use futures::StreamExt;
use iceberg::ErrorKind;
use object_store::{ObjectStore, path::Path};
use prokrust_connector_sdk::lakehouse::{
    CatalogClient, CatalogDialect, CatalogPolicies, CatalogSource, LogicalOutput, ScopedStore,
    SourceStorage, row_schema, safe_path,
};
use prokrust_connector_sdk::protocol::sha256_hex;
use prokrust_connector_sdk::wire::*;
use prokrust_connector_sdk::{
    AttemptContext, Failure, OutputWriter, PartitionWriter, PartitionedSource, PlanDefinition,
    Result, SelectorSchemas, SourceDiscovery, make_selector, now,
};
use serde::{Deserialize, Serialize};
use serde_json::json;

mod native;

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
    metadata_path: Option<String>,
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
    namespace: Option<Vec<String>>,
    table: Option<String>,
    snapshot_id: Option<String>,
    tag: Option<String>,
}

impl Choice {
    fn from_wire(selector: &Selector) -> Result<Self> {
        serde_json::from_slice(&selector.canonical_json).map_err(|_| invalid_selector())
    }

    fn selection(&self) -> Result<native::Selection> {
        match (self.snapshot_id.clone(), self.tag.clone()) {
            (Some(id), None)
                if id
                    .parse::<i64>()
                    .is_ok_and(|value| value > 0 && value.to_string() == id) =>
            {
                Ok(native::Selection::SnapshotId(id))
            }
            (None, Some(tag)) if !tag.is_empty() && tag.len() <= 256 => {
                Ok(native::Selection::Tag(tag))
            }
            (None, None) => Ok(native::Selection::Current),
            _ => Err(invalid_selector()),
        }
    }
}

fn invalid_selector() -> Failure {
    Failure::invalid(
        "SELECTOR_INVALID",
        "select a positive Iceberg snapshot ID, a tag or current",
    )
}

#[derive(Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct View {
    adapter: String,
    table: String,
    snapshot: Option<String>,
    schema: String,
    metadata: String,
    metadata_sha256: String,
}

pub struct Iceberg {
    config: Config,
    catalog: Option<CatalogClient>,
}

impl Iceberg {
    pub fn new(config: Config, policies: CatalogPolicies) -> Result<Self> {
        config.storage.validate()?;
        if config.credentials_secret_ref.name.is_empty() {
            return Err(Failure::invalid(
                "SOURCE_CONFIG_INVALID",
                "Iceberg requires source credentials",
            ));
        }
        let catalog = match (&config.metadata_path, &config.catalog) {
            (Some(path), None) if safe_path(path) && path.ends_with(".metadata.json") => None,
            (None, Some(source)) => Some(CatalogClient::new(
                source,
                &policies,
                CatalogDialect::Iceberg,
            )?),
            _ => {
                return Err(Failure::invalid(
                    "SOURCE_CONFIG_INVALID",
                    "choose a scoped Iceberg metadata path or REST catalog",
                ));
            }
        };
        Ok(Self { config, catalog })
    }

    pub fn schemas() -> Result<SelectorSchemas> {
        SelectorSchemas::new([("v1", SELECTOR_SCHEMA)])
    }

    fn direct_uri(&self) -> Option<String> {
        self.config
            .metadata_path
            .as_ref()
            .map(|path| format!("{}{path}", self.config.storage.origin()))
    }

    async fn metadata_uri(
        &self,
        store: &ScopedStore,
        choice: &Choice,
        context: &AttemptContext,
        limit: u64,
    ) -> Result<String> {
        match (
            &self.catalog,
            choice.namespace.as_deref(),
            choice.table.as_deref(),
        ) {
            (None, None, None) => self.direct_uri().ok_or_else(invalid_selector),
            (Some(catalog), Some(namespace), Some(table)) => {
                let response = catalog.table(namespace, table, context, limit).await?;
                catalog_metadata_uri(&response, store)
            }
            _ => Err(invalid_selector()),
        }
    }
}

impl native::StorageAccess for ScopedStore {
    fn resolve(&self, uri: &str) -> native::Result<(Arc<dyn ObjectStore>, Path)> {
        self.path(uri)
            .map(|path| (self.store(), path))
            .map_err(|_| {
                iceberg::Error::new(
                    ErrorKind::DataInvalid,
                    "Iceberg source URI escaped its configured storage scope",
                )
            })
    }
}

fn native_error(store: &ScopedStore, error: iceberg::Error) -> Failure {
    if let Some(failure) = store.source_failure() {
        return failure;
    }
    match error.kind() {
        ErrorKind::FeatureUnsupported => Failure::invalid(
            "SOURCE_FEATURE_UNSUPPORTED",
            "Iceberg snapshot uses unsupported table features",
        ),
        _ => Failure::new(
            ErrorCode::FailedPrecondition,
            "SOURCE_CHANGED",
            "Iceberg snapshot metadata or pinned files are unavailable, invalid or changed",
        ),
    }
}

fn catalog_metadata_uri(response: &serde_json::Value, store: &ScopedStore) -> Result<String> {
    let uri = response["metadata-location"].as_str().ok_or_else(|| {
        Failure::corrupted("Iceberg catalog response lacks a concrete metadata location")
    })?;
    store.path(uri)?;
    Ok(uri.to_owned())
}

fn catalog_entry(namespace: &[String], table: Option<&str>) -> Result<SourceEntry> {
    let config = table.map_or_else(
        || json!({"namespace":namespace}),
        |name| json!({"namespace":namespace,"table":name}),
    );
    Ok(SourceEntry {
        display_name: table.map_or_else(|| namespace.join("."), str::to_owned),
        category: if table.is_some() {
            "table"
        } else {
            "namespace"
        }
        .into(),
        selectable: table.is_some(),
        selector: make_selector("v1", &config)?.into(),
        ..Default::default()
    })
}

#[async_trait]
impl SourceDiscovery for Iceberg {
    async fn probe(&self, context: &AttemptContext) -> Result<ProbeConnectionResponse> {
        if let Some(catalog) = &self.catalog {
            catalog.probe(context).await?;
        } else {
            let store = self.config.storage.connect(context).await?;
            let limits = native::Limits::default();
            let uri = self.direct_uri().ok_or_else(invalid_selector)?;
            let bytes = store.read_bounded(&uri, limits.metadata_bytes).await?;
            native::inspect_metadata(&bytes, native::Selection::Current, &[], &limits)
                .map_err(|error| native_error(&store, error))?;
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
        if let Some(catalog) = &self.catalog {
            let cursor = std::str::from_utf8(&cursor).map_err(|_| invalid_selector())?;
            let mut entries = Vec::new();
            let next = if let Some(parent) = parent {
                let parent = Choice::from_wire(parent)?;
                if parent.table.is_some() || parent.snapshot_id.is_some() || parent.tag.is_some() {
                    return Ok(BrowseSourcesResponse::default());
                }
                let namespace = parent.namespace.ok_or_else(invalid_selector)?;
                let (tables, next) = catalog.browse(&namespace, size, cursor, context).await?;
                for table in tables {
                    entries.push(catalog_entry(&namespace, Some(&table))?);
                }
                next
            } else {
                let (namespaces, next) = catalog.namespace_page(size, cursor)?;
                for namespace in namespaces {
                    entries.push(catalog_entry(namespace, None)?);
                }
                next
            };
            return Ok(BrowseSourcesResponse {
                entries,
                next_page_token: next.into_bytes(),
                ..Default::default()
            });
        }
        if !cursor.is_empty() {
            return Err(invalid_selector());
        }
        let entries = if parent.is_none() {
            vec![SourceEntry {
                display_name: "Configured Iceberg table".into(),
                category: "table".into(),
                selectable: true,
                selector: make_selector("v1", &json!({}))?.into(),
                ..Default::default()
            }]
        } else {
            vec![]
        };
        Ok(BrowseSourcesResponse {
            entries,
            ..Default::default()
        })
    }

    async fn inspect(
        &self,
        selector: &Selector,
        context: &AttemptContext,
    ) -> Result<InspectSourceResponse> {
        let selected = Choice::from_wire(selector)?;
        let store = self.config.storage.connect(context).await?;
        let limits = native::Limits::default();
        let uri = self
            .metadata_uri(&store, &selected, context, limits.metadata_bytes)
            .await?;
        let bytes = store.read_bounded(&uri, limits.metadata_bytes).await?;
        let (_, snapshot, schema, _) =
            native::inspect_metadata(&bytes, selected.selection()?, &[], &limits)
                .map_err(|error| native_error(&store, error))?;
        Ok(InspectSourceResponse {
            schema: row_schema(&schema)?.into(),
            detected_formats: vec!["parquet".into()],
            metadata: SourceMetadata {
                estimated_rows: snapshot.is_none().then_some(0),
                estimated_objects: snapshot.is_none().then_some(0),
                basis: "iceberg-native-table-metadata".into(),
                ..Default::default()
            }
            .into(),
            ..Default::default()
        })
    }
}

#[async_trait]
impl PartitionedSource for Iceberg {
    async fn plan(
        &self,
        input: &ExecutionInput,
        partitions: &mut PartitionWriter,
        context: &AttemptContext,
    ) -> Result<PlanDefinition> {
        let selected = Choice::from_wire(&input.selector)?;
        let consistency = Consistency::AtomicSourceSnapshot.into();
        if !input
            .planning_options
            .accepted_consistency
            .contains(&consistency)
        {
            return Err(Failure::invalid(
                "SOURCE_VIEW_UNSUPPORTED",
                "Iceberg requires atomic snapshot consistency",
            ));
        }
        let store = self.config.storage.connect(context).await?;
        let limits = native::Limits::default();
        let uri = self
            .metadata_uri(&store, &selected, context, limits.metadata_bytes)
            .await?;
        let bytes = store.read_bounded(&uri, limits.metadata_bytes).await?;
        let columns = &input.planning_options.projected_source_fields;
        let resolved = native::resolve(
            &uri,
            &bytes,
            Arc::new(store.clone()),
            selected.selection()?,
            columns,
            limits,
        )
        .await
        .map_err(|error| native_error(&store, error))?;
        let view = View {
            adapter: resolved.adapter_version.into(),
            table: resolved.table_identity.clone(),
            snapshot: resolved.snapshot_id.clone(),
            schema: resolved.schema_id.clone(),
            metadata: resolved.metadata_location.clone(),
            metadata_sha256: sha256_hex(&bytes),
        };
        let source_identity = format!("iceberg://{}", view.table);
        let descriptor = serde_json::to_vec(&view)
            .map_err(|_| Failure::corrupted("Iceberg snapshot identity cannot be encoded"))?;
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
                    "requested Iceberg view is no longer available",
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
        let schema = row_schema(&resolved.schema)?;
        let mut fields = schema
            .fields
            .iter()
            .map(|field| field.name.clone())
            .collect::<Vec<_>>();
        fields.sort_unstable();
        let tasks = resolved
            .freeze_tasks()
            .map_err(|error| native_error(&store, error))?;
        let mut files = std::collections::BTreeSet::new();
        for task in tasks {
            context.check()?;
            if !files.insert(task.file().to_owned()) {
                return Err(Failure::corrupted("Iceberg snapshot repeats a data file"));
            }
            let encoded = serde_json::to_vec(&task)
                .map_err(|_| Failure::corrupted("Iceberg task cannot be encoded"))?;
            partitions
                .append(encoded, task.estimated_bytes(), None)
                .await?;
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
            .map_err(|_| Failure::corrupted("invalid Iceberg source view"))?;
        if view.adapter != native::ADAPTER_VERSION
            || self.direct_uri().is_some_and(|uri| view.metadata != uri)
            || plan.source_view.source_identity != format!("iceberg://{}", view.table)
        {
            return Err(Failure::corrupted(
                "Iceberg partition belongs to a different snapshot configuration",
            ));
        }
        let version = view
            .snapshot
            .ok_or_else(|| Failure::corrupted("empty Iceberg snapshot has no partitions"))?;
        let task: native::FrozenTask = serde_json::from_slice(&partition.read_descriptor)
            .map_err(|_| Failure::corrupted("invalid pinned Iceberg task descriptor"))?;
        let store = self.config.storage.connect(context).await?;
        store.path(&view.metadata)?;
        let pin = task
            .object_identity()
            .map_err(|error| native_error(&store, error))?;
        let source_id = sha256_hex(
            &[
                view.table.as_bytes(),
                b"\0",
                version.as_bytes(),
                b"\0",
                &pin,
            ]
            .concat(),
        );
        let source = SourceObject {
            source_id,
            original_locator: task.file().into(),
            version,
            partition_values: task.partition_labels().into_iter().collect(),
            ..Default::default()
        };
        let schema = plan
            .schema
            .as_option()
            .ok_or_else(|| Failure::corrupted("Iceberg plan schema missing"))?;
        let stream = task
            .read(Arc::new(store.clone()), native::Limits::default())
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rest_resolves_only_the_scoped_metadata_location() {
        let store = ScopedStore::with_store(
            SourceStorage {
                backend: "gcs".into(),
                bucket: "iceberg-fixture".into(),
                prefix: "warehouse/".into(),
                expected_principal: "reader@example.iam.gserviceaccount.com".into(),
                region: None,
            },
            Arc::new(object_store::memory::InMemory::new()),
        )
        .unwrap();
        let uri = "gs://iceberg-fixture/warehouse/orders/metadata/v1.metadata.json";
        let response = json!({"metadata-location":uri, "config":{"s3.access-key-id":"ignored"}});
        assert_eq!(catalog_metadata_uri(&response, &store).unwrap(), uri);
        for response in [
            json!({"metadata":{"location":uri}}),
            json!({"metadata-location":"gs://other-bucket/warehouse/metadata.json"}),
            json!({"metadata-location":"gs://iceberg-fixture/warehouse/../unscoped/metadata.json"}),
            json!({"metadata-location":"https://catalog.example/metadata.json"}),
        ] {
            assert!(catalog_metadata_uri(&response, &store).is_err());
        }
    }
}

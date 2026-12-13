# Apache Iceberg connector

Reads one Iceberg table through a metadata JSON object in a scoped Amazon S3 or Google Cloud Storage location. Select the metadata file's current snapshot, an exact snapshot ID or a tag in that metadata file.

Planning freezes the table UUID, historical schema and chosen snapshot. It verifies manifest membership, pins data and delete objects by storage version or ETag, and writes one portable task per data file. Each replica applies position and equality deletes, partition evolution and field-ID schema evolution before writing logical Parquet with aligned row lineage. The source ID binds the original data object identity to the snapshot. Row ordinals count surviving rows within that pinned data file. Unsupported file formats, encryption, deletion vectors and logical types fail explicitly.

```yaml
apiVersion: apache.sources.prokrust.ai/v1beta1
kind: IcebergConnection
metadata:
  name: orders
spec:
  storage:
    backend: s3
    bucket: example-data
    prefix: warehouse/orders/
    expectedPrincipal: arn:aws:iam::123456789012:role/iceberg-reader
    region: us-east-1
  metadataPath: metadata/00017-example.metadata.json
  credentialsSecretRef:
    name: iceberg-source
```

The prefix is empty or ends with a slash. The metadata path is relative to that prefix. Every table location, manifest, delete object and data object must stay within the configured storage scope. Keep selected snapshots and their objects retained until scans finish. Selector v1 accepts `{}`, `{"snapshotId":"123"}` or `{"tag":"published"}`.

For AWS, mount the workspace Secret keys `access-key-id`, `secret-access-key` and optional `session-token`. The runtime verifies the exact admitted AWS role using STS. Restrict source IAM to the configured bucket and prefix, and use `s3:ResourceAccount` to pin the bucket owner. Retained versions require versioned read permission. For GCS, set `backend: gcs`, omit `region`, set `expectedPrincipal` to the service account email and mount a Secret key named `service-account.json`. Grant read access only to the admitted source scope. Source and platform artifact credentials are separate.

For REST catalog mode, replace `metadataPath` with an immutable catalog binding:

```yaml
catalog:
  endpoint: https://catalog.example.net/warehouse
  policyRef: production
  allowedNamespaces: [[sales]]
  auth: bearer
```

`auth` is `anonymous` or `bearer`. Bearer mode reads the `catalog-token` key from the source Secret. The token is sent only to the selected catalog. The installation administrator supplies the matching controller chart policy:

```yaml
catalogEndpointPolicies:
  production:
    origin: https://catalog.example.net/warehouse
    allowedResolvedCidrs: [203.0.113.0/24]
    denyCidrs: []
```

The runtime verifies the HTTPS origin, path and every DNS answer before sending a request. Add runtime egress to the permitted catalog. Iceberg resolves the selected namespace and table to a metadata object within the configured scope. It uses the selected metadata snapshot and ignores catalog-vended credentials. REST selectors include `namespace` (an array of namespace segments) and `table`, optionally with a snapshot ID or tag. Staging replays the immutable adopted plan without contacting the catalog.

Install the `IcebergConnection` CRD once through the matching `prokrust-crds` chart. Install the controller chart in the Prokrust installation namespace with immutable image and descriptor digests, the configured runtime ServiceAccount and workspace RoleBindings. Set runtime egress for the source and artifact stores, and set `controllerApiServerEndpoints` for Kubernetes API access where required. Register the packaged descriptor in the installation and drain connections before removing their controller. The controller and runtime share an image. Use the same exact release for `PROKRUST_BUILD_VERSION`, the chart app version and `scripts/package-descriptor.py --release`.

The provider bounds metadata, native decode, delete state, batch size and descriptor size. Source accounting counts physical read and listing response payloads delivered through the storage transport, and the typed STS identity response. Row accounting counts native logical rows after deletes. Test with `cargo test --locked` and verify the audited Iceberg field-ID compatibility patch with `python3 vendor/verify_iceberg.py`.

## Build and check

Use Rustup with the toolchain in `rust-toolchain.toml`, Git, CMake, a C/C++
toolchain, Python 3.12 or later, Go 1.23 or later, and Helm 3.19. The tests use local fixtures.
Cargo fetches the [connector SDK](https://github.com/prokrust-ai/connector-sdk)
and protocol at the exact public revision in `Cargo.lock`.

```sh
sh scripts/check.sh
docker build --target runtime --build-arg PROKRUST_BUILD_VERSION=1.0.0-dev -t connector-iceberg:dev .
```

The check runs formatting, Clippy, locked tests and chart renders. The Docker
image runs the connector runtime by default. Pass `controller` for controller
mode. Running either mode requires the corresponding installation resources.

Use `sh scripts/check.sh admission` to exercise the rendered policies against
the Go tests from the locked SDK. Reference checks compare the rendered CRD,
descriptor and committed SDK catalog without recompiling the controller.
CI leaves Dockerfile and binary finalizer validation to the release build.

## Contribute

Edit `descriptor/` and keep the copies in
`charts/connector-iceberg/files/registry/` in sync. The chart under
`charts/prokrust-iceberg-crds/` contains the provider's CRD source.
Coordinate schema changes with the core CRD release before installation.
For SDK updates, change every SDK revision in `Cargo.toml` and update
`Cargo.lock`. From the matching SDK checkout, run
`python3 scripts/export-status-reference.py --provider /path/to/connector-iceberg`.
Review the generated condition catalog and rerun this repository's checks.

## Releases

To cut a release candidate, merge `main` into `pre-release` through a pull
request using a merge commit. For a stable release, merge `main` into
`release` the same way. [Promotion](.github/workflows/promote.yml) tags
the tested `main` commit. [Publication](.github/workflows/publish.yml) uses
one version for the GitHub release, runtime image, descriptor and both signed
Helm charts.

- Install the [controller](charts/connector-iceberg/README.md) from `oci://ar.prokrust.io/charts/connector-iceberg`.
- The shared `prokrust-crds` chart uses `oci://ar.prokrust.io/charts/prokrust-iceberg-crds`
  as an optional dependency. Set `features.connectors.iceberg=true` there.
  Keep a single owner for the CRD in each cluster.

Use a verified release for installation. Local builds are for development.

## License

[Apache License 2.0](LICENSE). See [NOTICE](NOTICE) for attribution.

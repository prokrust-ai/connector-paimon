# Apache Paimon connector

Reads the Paimon filesystem warehouse catalog in a scoped Amazon S3 or Google Cloud Storage location. Browse databases and tables under `database.db/table`. Select the current committed snapshot, a snapshot ID or a tag.

Planning freezes the snapshot and historical schema, runs native split planning and pins every data object, historical schema and deletion vector needed to replay each split. A replica reconstructs the native split and applies supported deduplication, sequence ordering, deletes, deletion vectors and schema evolution before writing logical Parquet with aligned row lineage. The source ID binds the warehouse table, snapshot, native split and object pins. Row ordinals count logical rows within that pinned split after merges. Unsupported merge engines, schema types, file formats and escaping locations fail explicitly.

```yaml
apiVersion: apache.sources.prokrust.ai/v1beta1
kind: PaimonConnection
metadata:
  name: events
spec:
  storage:
    backend: gcs
    bucket: example-data
    prefix: lake/
    expectedPrincipal: paimon-reader@example.iam.gserviceaccount.com
  warehousePath: analytics
  credentialsSecretRef:
    name: paimon-source
```

The storage prefix is empty or ends with a slash. The warehouse path is relative to that prefix and may be empty. Keep selected snapshots and their objects retained until scans finish. Selector v1 accepts `{"database":"sales","table":"events"}` and optionally either `"snapshotId":"123"` or `"tag":"published"`.

For GCS, mount a workspace Secret key named `service-account.json` and set `expectedPrincipal` to the service account email. For AWS, set `backend: s3`, supply `region`, set `expectedPrincipal` to the AWS role ARN and mount `access-key-id`, `secret-access-key` and optional `session-token`. The runtime verifies the exact AWS role using STS. Restrict source IAM to the configured bucket and prefix, and use `s3:ResourceAccount` to pin the bucket owner. Retained versions require versioned read permission. Grant the source identity listing and read access within the admitted scope. Source and platform artifact credentials are separate.

For REST catalog mode, replace `warehousePath` with an immutable catalog binding:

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

The runtime verifies the HTTPS origin, path and every DNS answer before sending a request. Add runtime egress to the permitted catalog. Paimon validates the catalog table path and schema before native access. For current selection it fetches the REST snapshot and verifies the table identity again. Snapshot IDs and tags use native metadata under the resolved table path. The selector uses the same `database` and `table` fields as filesystem mode. Staging replays the immutable adopted plan without contacting the catalog.

Install the `PaimonConnection` CRD once through the matching `prokrust-crds` chart. Install the controller chart in the Prokrust installation namespace with immutable image and descriptor digests, the configured runtime ServiceAccount and workspace RoleBindings. Set runtime egress for the source and artifact stores, and set `controllerApiServerEndpoints` for Kubernetes API access where required. Register the packaged descriptor in the installation and drain connections before removing their controller. The controller and runtime share an image. Use the same exact release for `PROKRUST_BUILD_VERSION`, the chart app version and `scripts/package-descriptor.py --release`.

The provider bounds metadata, native decode, delete state, batch size and descriptor size. Source accounting counts physical read and listing response payloads delivered through the storage transport, and the typed STS identity response. Row accounting counts native logical rows after merges and deletes. Run the native replay and schema evolution fixtures with `cargo test --locked`.

Linux musl builds enable vendored native TLS because Paimon 0.4.0 enables reqwest's native TLS dependency independently of its storage features. OpenSSL source and checksum are fixed in `Cargo.lock`; the builder supplies Perl, and the existing static ELF check rejects external runtime libraries. The runtime image includes OpenSSL's license at `/usr/share/licenses/openssl/LICENSE.txt`.

## Build and check

Use Rustup with the toolchain in `rust-toolchain.toml`, Git, CMake, a C/C++
toolchain, Perl, Python 3.12 or later, Go 1.23 or later, and Helm 3.19. The tests use local fixtures.
Cargo fetches the [connector SDK](https://github.com/prokrust-ai/connector-sdk)
and protocol at the exact public revision in `Cargo.lock`.

```sh
sh scripts/check.sh
docker build --target runtime --build-arg PROKRUST_BUILD_VERSION=1.0.0-dev -t connector-paimon:dev .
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
`charts/connector-paimon/files/registry/` in sync. The chart under
`charts/prokrust-paimon-crds/` contains the provider's CRD source.
Coordinate schema changes with the core CRD release before installation.
For SDK updates, change every SDK revision in `Cargo.toml` and update
`Cargo.lock`. From the matching SDK checkout, run
`python3 scripts/export-status-reference.py --provider /path/to/connector-paimon`.
Review the generated condition catalog and rerun this repository's checks.

## Releases

To cut a release candidate, merge `main` into `pre-release` through a pull
request using a merge commit. For a stable release, merge `main` into
`release` the same way. [Promotion](.github/workflows/promote.yml) tags
the tested `main` commit. [Publication](.github/workflows/publish.yml) uses
one version for the GitHub release, runtime image, descriptor and both signed
Helm charts.

Starting with 1.7.1, stable Paimon releases use the public image repository
`ar.prokrust.io/connectors/connector-paimon`. The controller chart pins the
image digest from the release's `release.json` for both controller and runtime.
For older releases, use the repository and digest recorded in that release.

- Install the [controller](charts/connector-paimon/README.md) from `oci://ar.prokrust.io/charts/connector-paimon`.
- The shared `prokrust-crds` chart uses `oci://ar.prokrust.io/charts/prokrust-paimon-crds`
  as an optional dependency. Set `features.connectors.paimon=true` there.
  Keep a single owner for the CRD in each cluster.

Use a verified release for installation. Local builds are for development.

## License

[Apache License 2.0](LICENSE). See [NOTICE](NOTICE) for attribution.

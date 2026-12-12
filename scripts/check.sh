#!/bin/sh
set -eu
cd "$(dirname "$0")/.."

cargo fmt -- --check
cargo clippy --all-targets --all-features --locked -- -D warnings
cargo test --all-targets --all-features --locked

output=$(mktemp -d)
trap 'rm -rf "$output"' 0
release=1.0.0-rc.1
image_digest=sha256:1111111111111111111111111111111111111111111111111111111111111111
image="ar.prokrust.io/prokrust/connector-paimon@$image_digest"
descriptor_digest=$(python3 scripts/package-descriptor.py --check-reference --release "$release" \
    --runtime-digest "$image_digest" --controller-digest "$image_digest" --output "$output")
helm lint charts/prokrust-paimon-crds --strict
helm template connector-paimon-crds charts/prokrust-paimon-crds --namespace connector-check > "$output/crds.yaml"
set -- --set-string controllerImage="$image" --set-string runtimeImage="$image" \
    --set-string descriptorDigest="$descriptor_digest"
helm package charts/connector-paimon --destination "$output" --version "$release" --app-version "$release"
helm lint "$output/connector-paimon-$release.tgz" --strict "$@"
helm template connector-paimon "$output/connector-paimon-$release.tgz" \
    --namespace connector-check "$@" > "$output/controller.yaml"
# Exercise both the opted-in manager policy and its packaged values schema.
helm template connector-paimon "$output/connector-paimon-$release.tgz" \
    --namespace connector-check "$@" --set-json 'runtimeServiceAccountManagers={"workspace":["installer"]}' \
    > "$output/account-manager.yaml"
grep -Fq 'request.userInfo.username in variables.runtimeServiceAccountManagers[request.namespace]' "$output/account-manager.yaml"
if grep -Fq 'variables.runtimeServiceAccountManagers' "$output/controller.yaml"; then
    echo 'manager policy unexpectedly enabled by default' >&2
    exit 1
fi
if helm template connector-paimon "$output/connector-paimon-$release.tgz" \
    --namespace connector-check "$@" --set-string runtimeServiceAccountManagers.workspace=installer \
    > "$output/account-manager-invalid.yaml" 2> "$output/account-manager-invalid.log"; then
    echo 'expected a list of exact manager usernames per workspace' >&2
    exit 1
fi
cmp descriptor/connection-v1.json charts/connector-paimon/files/registry/connection-v1.json
cmp descriptor/selector-v1.json charts/connector-paimon/files/registry/selector-v1.json

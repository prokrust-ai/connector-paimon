#!/usr/bin/env python3
"""Assemble the immutable provider descriptor after both image digests exist."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import runpy
import shutil
import subprocess
import sys
import tempfile
import tomllib

root = Path(__file__).resolve().parents[1]
manifest = tomllib.loads((root / "Cargo.toml").read_text())
package = manifest["package"]
provider = package["name"].removeprefix("prokrust-connector-")
kind = 'PaimonConnection'
capabilities = [
    "probe", "browse", "inspect", "logical-rows", "atomic-source-snapshot",
    "source-byte-budget", "staged-byte-budget", "source-request-budget",
    "source-row-budget", "projection",
]

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--release", default=package["version"])
parser.add_argument("--runtime-digest", required=True)
parser.add_argument("--controller-digest", required=True)
parser.add_argument("--output", required=True, type=Path)
parser.add_argument("--check-reference", action="store_true",
                    help="Check the chart reference against this descriptor and the locked controller SDK")
parser.add_argument("--check-admission", action="store_true", help="Exercise this provider's rendered policies with the locked SDK")
args = parser.parse_args()
release = args.release
if not re.fullmatch(r"(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(?:-[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?", release):
    parser.error("release must be a SemVer version without build metadata")
for digest in (args.runtime_digest, args.controller_digest):
    if not re.fullmatch("sha256:[a-f0-9]{64}", digest):
        parser.error("image digest must be sha256: followed by 64 lowercase hex digits")

def sha256(path):
    return "sha256:" + hashlib.sha256(path.read_bytes()).hexdigest()

args.output.mkdir(parents=True, exist_ok=True)
schemas = {}
for filename in ("connection-v1.json", "selector-v1.json"):
    destination = args.output / filename
    shutil.copyfile(root / "descriptor" / filename, destination)
    schemas[filename] = {"file": filename, "sha256": sha256(destination)}

descriptor = {
    "formatVersion": 1,
    "providerId": f"prokrust.ai/{provider}",
    "release": release,
    "providerMajor": int(release.split(".")[0]),
    "connectorProtocolMajor": 1,
    "connectionKinds": [{
        "apiVersion": "apache.sources.prokrust.ai/v1beta1",
        "kind": kind,
        "plural": f"{provider}connections",
        "scope": "Namespaced",
        "schema": schemas["connection-v1.json"],
    }],
    "selectorSchemas": [{"schemaVersion": "v1", "defaultForNew": True, **schemas["selector-v1.json"]}],
    "capabilities": sorted(capabilities),
    "runtimeImages": [
        {"digest": args.runtime_digest, "role": "runtime"},
        {"digest": args.controller_digest, "role": "controller"},
    ],
    "ui": {"displayName": 'Apache Paimon'},
}
if args.check_reference or args.check_admission:
    # Reuse the SDK already resolved by Cargo. Its exporter checks both Git pins
    # and extracts the committed catalog and harness without building Rust.
    repository = "https://github.com/prokrust-ai/connector-sdk"
    dependency = "prokrust-connector-sdk"
    revision = manifest["dependencies"][dependency]["rev"]
    source = f"git+{repository}?rev={revision}#{revision}"
    metadata = subprocess.check_output(["cargo", "metadata", "--locked", "--format-version", "1"], cwd=root)
    checkout, = (p for p in json.loads(metadata)["packages"] if p["name"] == dependency and p["source"] == source)
    exporter = runpy.run_path(str(Path(checkout["manifest_path"]).parent / "scripts/export-status-reference.py"))
    packages = tomllib.loads((root / "Cargo.lock").read_text())["package"]
    revision, version = exporter["locked_pin"](manifest, packages, dependency, repository)
    if manifest["dependencies"][dependency].get("version") != f"={version}":
        parser.error("pin the exact locked SDK version")
    with tempfile.TemporaryDirectory() as tmp:
        scratch = Path(tmp)
        sdk = scratch / "sdk"
        checksum = exporter["checkout_fixture"](sdk, revision, version, packages)
        if args.check_reference:
            # Have Helm decode the rendered CRD with its own YAML parser.
            chart = shutil.copytree(root / "charts" / f"prokrust-{provider}-crds", scratch / "crds")
            (chart / "templates/identity.yaml").write_text(
                '{{ include (print .Template.BasePath "/connection.yaml") . | fromYaml | toJson }}'
            )
            rendered = subprocess.check_output(["helm", "template", "reference", chart, "--show-only", "templates/identity.yaml"])
            resource = json.loads(rendered.splitlines()[-1])
            spec = resource["spec"]
            served, = (v["name"] for v in spec["versions"] if v["served"] is True)
            identity = {"apiVersion": f"{spec['group']}/{served}", "kind": spec["names"]["kind"]}
            connection, = descriptor["connectionKinds"]
            if resource["kind"] != "CustomResourceDefinition" or any(connection[k] != v for k, v in identity.items()):
                parser.error("rendered CRD and provider descriptor identify different connection types")
            expected = json.loads((sdk / exporter["CATALOG"]).read_bytes()) | identity
            expected["sdk"] = {"version": version, "repository": repository, "revision": revision, "catalogSha256": checksum}
            directory = root / "charts" / f"connector-{provider}" / "files/reference"
            path = directory / f"{kind.lower()}-{served}.json"
            payload = (json.dumps(expected, ensure_ascii=False, indent=2, sort_keys=True) + "\n").encode()
            if list(directory.glob("*.json")) != [path] or path.read_bytes() != payload:
                parser.error("refresh the status reference for the locked connector SDK")
        if args.check_admission:
            (scratch / f"connector-{provider}").symlink_to(root, target_is_directory=True)
            env = os.environ | {"PROKRUST_CONNECTOR_PROVIDER": provider, "PROKRUST_CONNECTOR_CHARTS_ROOT": str(scratch)}
            subprocess.run(["go", "test", "-mod=readonly", "-count=1", "-run", "^Test(Rendered|OwnNode)", "./..."],
                           cwd=sdk / "conformance/admission", env=env, check=True, stdout=sys.stderr)

path = args.output / "descriptor.json"
path.write_text(json.dumps(descriptor, ensure_ascii=False, sort_keys=True, separators=(",", ":")) + "\n", encoding="utf-8")
print(sha256(path))

#!/usr/bin/env python3
"""Assemble the immutable provider descriptor after both image digests exist."""

import argparse
import hashlib
import json
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tomllib

root = Path(__file__).resolve().parents[1]
package = tomllib.loads((root / "Cargo.toml").read_text())["package"]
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
if args.check_reference:
    identity, = descriptor["connectionKinds"]
    version = identity["apiVersion"].split("/")[1]
    filename = f"{identity['kind'].lower()}-{version}.json"
    chart = root / "charts" / f"connector-{provider}"
    reference = json.loads((chart / "files" / "reference" / filename).read_bytes())
    if (reference.pop("apiVersion"), reference.pop("kind")) != (identity["apiVersion"], identity["kind"]):
        parser.error("status reference and provider descriptor identify different connection types")
    sdk = reference.pop("sdk")
    lock = tomllib.loads((root / "Cargo.lock").read_text())
    locked, = (p for p in lock["package"] if p["name"] == "prokrust-connector-sdk")
    catalog = (json.dumps(reference, indent=2, ensure_ascii=False, sort_keys=True) + "\n").encode()
    checksum = hashlib.sha256(catalog).hexdigest()
    dependency = tomllib.loads((root / "Cargo.toml").read_text())["dependencies"]["prokrust-connector-sdk"]
    repository = "https://github.com/prokrust-ai/connector-sdk"
    revision = dependency["rev"]
    source = f"git+{repository}?rev={revision}#{revision}"
    if dependency["git"] != repository or not re.fullmatch("[0-9a-f]{40}", revision) or locked["source"] != source:
        parser.error("the SDK must use its exact public Git revision")
    if sdk != {"version": locked["version"], "repository": repository,
               "revision": revision, "catalogSha256": checksum}:
        parser.error("refresh the status reference for the locked connector SDK")
    # Run the exporter from Cargo's locked checkout. Keep stdout for the descriptor digest.
    metadata = subprocess.check_output(["cargo", "metadata", "--locked", "--format-version", "1"], cwd=root)
    checkout, = (p for p in json.loads(metadata)["packages"]
                 if p["name"] == "prokrust-connector-sdk" and p["source"] == source)
    exporter = Path(checkout["manifest_path"]).parent / "scripts" / "export-status-reference.py"
    subprocess.run([sys.executable, exporter, "--provider", root, "--check"],
                   check=True, stdout=sys.stderr)

path = args.output / "descriptor.json"
path.write_text(json.dumps(descriptor, ensure_ascii=False, sort_keys=True, separators=(",", ":")) + "\n", encoding="utf-8")
print(sha256(path))

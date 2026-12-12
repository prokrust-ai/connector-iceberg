#!/usr/bin/env python3
"""Verify the vendored released source and narrowly approved local patch."""
import hashlib
import json
from pathlib import Path
root = Path(__file__).resolve().parent
manifest = json.loads((root / "iceberg-0.10.1.provenance.json").read_text())
base = root / "iceberg-0.10.1"
def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()
assert sha(root / manifest["patch"]) == manifest["patchSha256"], "Patch drift"
expected = {**manifest["upstreamFiles"], **manifest["patchedFiles"]}
actual = {str(p.relative_to(base)): sha(p) for p in base.rglob("*") if p.is_file() and p.name != "PROKRUST_PATCH.md"}
assert actual == expected, "Vendored source differs from approved release and patch"
print(f"Verified {len(expected)} upstream files; field-ID patch only")

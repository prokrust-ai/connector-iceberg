# Prokrust Iceberg field-ID compatibility patch

This directory contains the exact crates.io `iceberg` 0.10.1 source archive,
with one local source change in `src/arrow/record_batch_transformer.rs`.
`LICENSE` and `NOTICE` remain unchanged. The adjacent provenance JSON records
the archive SHA-256, upstream commit, every original file hash, patch hash and
patched file hash. The adjacent patch is the complete production source diff.

Upstream `compare_schemas` compares types, nullability and names, but omits
Iceberg field IDs. Reordered fields with the same type can take its schema-only
shortcut, relabeling arrays without moving their values. This patch requires
matching field IDs before taking either shortcut. Renames retaining their field
IDs still use the original shortcut; mismatched IDs take the existing native
field-ID-based transformation path. No reader or delete algorithm is replaced.

Keep this patch until an upstream release preserves field IDs through
schema evolution and passes the provider's snapshot and delete fixtures.
Verify the archive and local patch with `python3 vendor/verify_iceberg.py`.

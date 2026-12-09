# Surrogate keys

A surrogate key is an identifier created by the warehouse, independent of the
source system.

## Why

- Sources can reuse or change natural keys.
- Several sources may describe the same entity with different ids.
- Type 2 dimensions need one key per version.

## How

- **Hash** of the natural key columns (`dbt_utils.generate_surrogate_key`):
  deterministic, no lookup needed, stable across rebuilds.
- **Sequence / identity**: compact, but depends on load order and is
  different after a full rebuild.

Prefer hashes in rebuildable pipelines. Keep the natural key as a column next
to the surrogate key for debugging.

## Unknown members

Add a default row (e.g. key `-1` or hash of `'unknown'`) so facts with a
missing dimension still join.

# Delta (Polars + delta-rs) vs Iceberg (DuckDB + Lakekeeper): capability comparison

Every claim below was **empirically probed on this stack** (2026-07-12), not taken from docs:

| Component | Version |
| --- | --- |
| DuckDB + `iceberg` extension | 1.5.4 |
| deltalake (delta-rs Python) | 1.6.2 |
| Polars | 1.42.1 |
| PyIceberg | 0.11.1 |
| Catalog | Lakekeeper (Iceberg REST) + MinIO |

Legend: ✅ supported, ⚠️ partial or with caveats, ❌ not available in this stack.
"Escape hatch" = the operation is possible on the same table from Python, just not through the primary engine.

## Architectural difference first

The two stacks differ before any single operation does:

- **Iceberg + DuckDB is catalog-managed.** Tables live under namespaces in Lakekeeper, commits are atomic REST transactions, storage credentials are vended by the catalog, and any engine attached to the catalog (DuckDB, PySpark, Trino, PyIceberg) sees the same table. Data lives in MinIO/S3; you never manage paths.
- **Delta + Polars is path-based.** A table is a directory with a `_delta_log`. There is no namespace, discovery, or access control unless you add a catalog (e.g. Unity Catalog OSS, notebook-only in this repo). You manage paths yourself, and "rename table" means moving a directory.

## Reads

| Operation | Iceberg + DuckDB | Delta + Polars |
| --- | --- | --- |
| Full scan / projection pushdown | ✅ SQL | ✅ `pl.scan_delta` (lazy) |
| Predicate pushdown + partition pruning | ✅ `WHERE` on partition col | ✅ `.filter()` on partition col |
| Time travel by version | ✅ `AT (VERSION => snapshot_id)` | ✅ `pl.scan_delta(path, version=N)` |
| Time travel by timestamp | ✅ `AT (TIMESTAMP => ts)` | ✅ `version=datetime(...)` (tz-aware) |
| Table metadata inspection | ✅ `iceberg_snapshots/metadata/column_stats/partition_stats()` | ✅ `DeltaTable.history()`, `get_add_actions()`, `protocol()` |
| Reading tables with deletion vectors | ✅ (merge-on-read positional deletes) | ✅ (DV reader feature supported) |
| Joins across lakehouse tables | ✅ native SQL, any table in the catalog | ⚠️ join LazyFrames in Polars; each table scanned separately |

## Writes

| Operation | Iceberg + DuckDB | Delta + Polars |
| --- | --- | --- |
| Create partitioned table (identity) | ✅ `PARTITIONED BY (col)` | ✅ `delta_write_options={"partition_by": [...]}` |
| Partition transforms (`year/month/day/hour`, `bucket`, `truncate`) | ✅ (hidden partitioning) | ❌ identity partitioning only (materialize a derived column to emulate) |
| Append / overwrite | ✅ `INSERT` / `DELETE`+`INSERT` (no atomic replace) | ✅ `mode="append"` / `"overwrite"` |
| CTAS | ✅ | ✅ (any write creates the table) |
| `CREATE OR REPLACE TABLE` | ❌ explicit "not supported", drop + create instead | ✅ `mode="overwrite"` with `schema_mode="overwrite"` |
| Streaming/chunked write (bounded memory) | ✅ `INSERT ... SELECT` from a registered `RecordBatchReader` | ✅ `write_deltalake(data=RecordBatchReader)` |
| Partial-column insert / insert by name | ✅ both (missing columns become NULL) | ⚠️ source must match schema unless `schema_mode="merge"` |
| Format versions | ✅ Iceberg v2 default, v3 via `WITH ('format-version'='3')` | ✅ protocol features opt-in via `alter.add_feature` / table properties |

## DML and upserts

| Operation | Iceberg + DuckDB | Delta + Polars |
| --- | --- | --- |
| `UPDATE` with predicate | ✅ (merge-on-read) | ✅ `DeltaTable.update()` (copy-on-write) |
| `DELETE` with predicate | ✅ (merge-on-read) | ✅ `DeltaTable.delete()` (copy-on-write) |
| Upsert (`MERGE`) | ✅ `MERGE INTO ... WHEN MATCHED UPDATE / NOT MATCHED INSERT` | ✅ `DeltaTable.merge().when_matched_update_all().when_not_matched_insert_all()` |
| Merge: matched delete | ✅ `WHEN MATCHED THEN DELETE` | ✅ `.when_matched_delete()` |
| Merge: delete rows absent from source | ✅ (`WHEN NOT MATCHED BY SOURCE`) | ✅ `.when_not_matched_by_source_delete()` (qualify predicates with the target alias) |
| `TRUNCATE` | ✅ | ⚠️ `delete()` without predicate |
| Write strategy | Merge-on-read: DML writes delete files, reads reconcile; fast writes, read debt accumulates until compaction | Copy-on-write: DML rewrites affected files; slower writes, always-clean reads. DV write not implemented: enabling the feature still rewrites files |

## DDL and schema evolution

| Operation | Iceberg + DuckDB | Delta + Polars |
| --- | --- | --- |
| Add column | ✅ `ALTER TABLE ADD COLUMN` | ✅ `alter.add_columns()` or `schema_mode="merge"` on write |
| Rename column | ✅ `ALTER TABLE RENAME COLUMN` | ❌ not exposed by delta-rs (needs column mapping via Spark) |
| Drop column | ✅ `ALTER TABLE DROP COLUMN` | ❌ not exposed; rewrite via `schema_mode="overwrite"` instead |
| Widen column type (e.g. INT → BIGINT) | ✅ | ⚠️ only via full overwrite |
| Narrow column type | ❌ rejected (Iceberg spec forbids) | ⚠️ only via full overwrite |
| Column default values | ⚠️ v3 tables only (`SET DEFAULT` errors on v2) | ❌ |
| Rename table | ✅ `ALTER TABLE ... RENAME TO` (also `catalog.rename_table` via PyIceberg) | ⚠️ path-based: move the directory; `alter.set_table_name()` only edits metadata |
| Partition evolution | ✅ `ALTER TABLE ... SET PARTITIONED BY (...)` (applies to new data) | ❌ Delta has no partition evolution; rewrite the table |
| Comments | ❌ `COMMENT ON` not implemented (use PyIceberg `update_schema`) | ✅ `alter.set_column_metadata()`, `set_table_description()` |
| Views in catalog | ❌ not implemented (Lakekeeper supports them; other engines can create them) | ❌ no view concept |

## Constraints

| Constraint | Iceberg + DuckDB | Delta + Polars |
| --- | --- | --- |
| `NOT NULL` | ✅ **enforced** on insert | ✅ enforced (schema nullability) |
| `CHECK` | ⚠️ **accepted at CREATE but silently NOT enforced** | ✅ `alter.add_constraint()` / `drop_constraint()`, **enforced on write** |
| `PRIMARY KEY` / uniqueness | ⚠️ **accepted at CREATE but silently NOT enforced** | ❌ not a Delta concept (dedupe via merge) |

The Iceberg row is the sharpest gotcha found: DuckDB accepts `PRIMARY KEY` and `CHECK` in `CREATE TABLE` without error and then ignores them.

## Time travel, versioning, maintenance

| Operation | Iceberg + DuckDB | Delta + Polars |
| --- | --- | --- |
| Snapshot/version history | ✅ `iceberg_snapshots()` | ✅ `history()` |
| Rollback / restore to version | ⚠️ escape hatch: PyIceberg `manage_snapshots().rollback_to_snapshot/timestamp()` | ✅ `restore(version)` |
| Branches and tags | ⚠️ escape hatch: PyIceberg `create_branch/create_tag` (Iceberg refs) | ❌ |
| Compaction (bin-packing) | ❌ nothing in DuckDB or PyIceberg; needs Spark/Trino/Amoro | ✅ `optimize.compact()` |
| Z-order clustering | ❌ | ✅ `optimize.z_order([cols])` |
| Expire old snapshots | ⚠️ escape hatch: PyIceberg `maintenance.expire_snapshots()` | ✅ `vacuum()` + `cleanup_metadata()` |
| Checkpointing | n/a (Iceberg has no log to checkpoint) | ✅ `create_checkpoint()` |
| Repair (remove references to missing files) | ❌ | ✅ `repair()` |

Maintenance is the largest capability gap in each direction: Delta+Polars is self-sufficient (compact, z-order, vacuum, restore, all from Python), while the Iceberg stack can expire snapshots and roll back via PyIceberg but **cannot compact small files without bringing in Spark or Trino**. Under frequent merge-on-read DML, an Iceberg table accumulates delete files that slow reads until compacted.

## Concurrency

- **Iceberg**: commits go through Lakekeeper with optimistic concurrency; concurrent writers from any engine are arbitrated by the catalog and retried or rejected atomically. This is the safest multi-writer setup of the two.
- **Delta**: optimistic concurrency on the `_delta_log`. Safe on a local filesystem; on S3-compatible object stores multi-writer safety depends on conditional-put support (MinIO and AWS S3 both provide it now; older setups needed a DynamoDB lock client). Single-writer workflows are unaffected.

## Performance (from `notebooks/benchmark/benchmark_delta_vs_iceberg.ipynb`)

Runs up to 100M rows on this machine showed both stacks comparable on reads (full and partition-pruned) and merges, with **Iceberg's partitioned write consistently the slowest operation**. That is expected: the Iceberg path pays the S3 API (MinIO) plus a REST catalog commit per write, while Delta writes straight to the local filesystem. It is transport and commit overhead more than a table-format cost.

## Rules of thumb

- **Multi-engine, catalog-governed, SQL-first**: Iceberg + DuckDB. Full SQL DDL/DML surface (including rename/drop column and partition evolution, which delta-rs lacks), hidden partitioning, branches/tags. Plan for an external compaction story if you do heavy DML.
- **Single-process Python, self-contained ops**: Delta + Polars. Weaker DDL, no partition transforms, but complete table maintenance from Python and enforced CHECK constraints.
- Don't rely on `PRIMARY KEY`/`CHECK` on the Iceberg side: they parse but do nothing. Enforce uniqueness with `MERGE` and validate data before writing.

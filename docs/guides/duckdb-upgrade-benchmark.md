# Reproducing DuckDB benchmark comparisons

The benchmark CSV records the DuckDB runtime and loaded DuckDB extension versions, plus `deltalake` and Polars versions on each result row. DuckLake rows include a JSON map of every extension loaded by its connection, including `ducklake` and DuckDB's `postgres_scanner` extension. Keep each comparison run's CSV with its environment and config.

## Isolate each version run

Use the same benchmark source revision and a separate virtual environment for DuckDB 1.5.5 and 2.0.0. These commands install only the dependencies needed by the benchmark, so DuckDB 2.0.0 does not upgrade the project's Ibis or Iceberg stack. They keep `deltalake`, Polars, NumPy, PyArrow, and the benchmark utilities at the same versions in both environments:

```bash
uv venv --python 3.14 .venv-bench-duckdb-1.5.5
uv pip install --python .venv-bench-duckdb-1.5.5/bin/python \
  duckdb==1.5.5 deltalake==1.6.3 polars==1.44.1 numpy==2.5.1 pyarrow==24.0.0 \
  psutil==7.2.2 loguru==0.7.3 PyYAML==6.0.3 botocore==1.43.0

uv venv --python 3.14 .venv-bench-duckdb-2.0.0
uv pip install --python .venv-bench-duckdb-2.0.0/bin/python \
  duckdb==2.0.0 deltalake==1.6.3 polars==1.44.1 numpy==2.5.1 pyarrow==24.0.0 \
  psutil==7.2.2 loguru==0.7.3 PyYAML==6.0.3 botocore==1.43.0

UV_PROJECT_ENVIRONMENT=.venv-bench-duckdb-1.5.5 uv run --no-sync python -m notebooks.benchmark.run_benchmark \
  --sizes tiny \
  --config notebooks/benchmark/config-duckdb-1.5.5.yaml \
  --output-dir notebooks/benchmark/results/duckdb-1.5.5

UV_PROJECT_ENVIRONMENT=.venv-bench-duckdb-2.0.0 uv run --no-sync python -m notebooks.benchmark.run_benchmark \
  --sizes tiny \
  --config notebooks/benchmark/config-duckdb-2.0.0.yaml \
  --output-dir notebooks/benchmark/results/duckdb-2.0.0
```

Keep the benchmark config otherwise identical, including row counts, repeats, seed, and batch size. The examples use a full DuckLake/Delta run; DuckLake needs a reachable PostgreSQL service and its `psql` client. A Delta-only local run does not need PostgreSQL.

This benchmark-only environment does not include Ibis or PyIceberg. It measures DuckDB's benchmark engine and does not establish DuckDB 2 compatibility for the full application. The project currently caps DuckDB below 2 because released Ibis 12 still calls removed result APIs for SQL schema inference, table listing, and Arrow batch reads. The DuckDB 2 fixes are present in [Ibis upstream](https://github.com/ibis-project/ibis/commit/67a069caa61cce0a6cc5d71f010e0fa996150e46), but are not in the released package; its unreleased batch-reading path also still calls the removed API. A local compatibility adapter would depend on Ibis internals and DuckDB result behavior, so the cap stays until a released Ibis version supports DuckDB 2. See the [dependency constraint](../../pyproject.toml) and the [real Ibis API check](../../tests/unit/test_duckdb_compatibility.py).

## Separate storage and catalog state

Copy `notebooks/benchmark/config.yaml` for each run, then edit both copies. Give each copy a distinct `local.base_path`; for S3, distinct `ducklake_prefix` and `delta_prefix` values. Also set a distinct `postgres.database` for each run: the runner appends `_local` or `_s3` to this name when it creates the DuckLake catalog database. This keeps the DuckDB versions from sharing data files or catalog metadata.

Use `--storage-modes local` for a filesystem-only comparison. Use `--storage-modes s3` only when the configured S3-compatible service is available; both storage modes must use separate prefixes and catalog database names per run. The benchmark runner creates or reuses its configured databases and paths, so do not point two version runs at the same values.

Keep the configs and result CSVs together with the source revision used for the runs. The CSV provenance columns show the versions actually used, including the extensions loaded by DuckLake setup.

## Upgrade checks and current limits

The main unit suite includes a real Ibis SQL schema/Arrow check. CI also runs the native benchmark read tests on DuckDB 1.5.5 and 2.0.0 in environments without Ibis. The [native Delta example](../../notebooks/duckdb_delta_example.py) checks partitioned creation, appends, and version time travel on 2.0.

The Iceberg integration fixture uses temporary MinIO/PostgreSQL data directories and waits for warehouse initialization. On October 21, 2026, its real run stopped at image pull: `minio/minio` was unavailable, and the tested official Quay image tag was unavailable too. Automatic Iceberg CI remains deferred until the Compose stack has a usable, trusted image source. Replacing the object store is a separate infrastructure change.

Run `uv run --no-sync pytest tests/integration/test_duckdb_iceberg.py` once that prerequisite is restored. The host must resolve `minio` to `127.0.0.1` for Lakekeeper's vended storage endpoint. Passing native tests does not establish Iceberg catalog or S3 performance compatibility.

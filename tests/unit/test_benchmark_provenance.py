from __future__ import annotations

import json

import duckdb
import pytest

from notebooks.benchmark.helpers import runner
from notebooks.benchmark.helpers.engines.ducklake_engine import DuckLakeEngine

pytestmark = pytest.mark.unit


def test_runtime_versions_records_loaded_extensions(monkeypatch: pytest.MonkeyPatch) -> None:
    """Record extensions loaded on the benchmark connection, not merely installed ones."""
    monkeypatch.setattr(runner, "version", lambda name: f"{name}-version")
    con = duckdb.connect()
    try:
        con.execute("LOAD parquet")
        engine = DuckLakeEngine()
        engine._con = con
        versions = runner._runtime_versions(engine)

        extensions = json.loads(versions["duckdb_extension_versions"])
        assert (
            extensions["parquet"]
            == con.execute(
                "SELECT extension_version FROM duckdb_extensions() WHERE extension_name = 'parquet'"
            ).fetchone()[0]
        )
        assert "ducklake" not in extensions
        assert versions["duckdb_version"] == duckdb.__version__
        assert versions["deltalake_version"] == "deltalake-version"
        assert versions["polars_version"] == "polars-version"
    finally:
        con.close()

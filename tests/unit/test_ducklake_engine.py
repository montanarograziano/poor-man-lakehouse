from datetime import date
from types import SimpleNamespace

import duckdb
import pytest

from notebooks.benchmark.helpers.engines.ducklake_engine import DuckLakeEngine

pytestmark = pytest.mark.unit


def test_duckdb_relation_reads_stream_and_materialize_arrow_results() -> None:
    """Exercise the engine read paths against an in-memory DuckDB table."""
    con = duckdb.connect()
    try:
        con.execute("""
            CREATE TABLE events AS
            SELECT * FROM (VALUES
                ('a', 10, 1.0, DATE '2024-06-01'),
                ('a', 20, 2.0, DATE '2024-07-01'),
                ('b', 30, 3.0, DATE '2025-01-01')
            ) AS t(varchar_col, int64_col, float64_col, event_date)
        """)
        engine = DuckLakeEngine()
        engine._con = con
        engine._catalog_name = con.execute("SELECT current_database()").fetchall()[0][0]
        engine._filter = SimpleNamespace(date_range=("2024-06-01", "2024-12-31"), varchar_values=("a",))

        assert engine.read_full_scan("events") == 3
        assert engine.read_filtered_scan("events") == 2
        assert sorted(engine.read_aggregation("events").to_pylist(), key=lambda row: row["varchar_col"]) == [
            {
                "varchar_col": "a",
                "cnt": 2,
                "sum_val": 30,
                "avg_val": 1.5,
                "min_date": date(2024, 6, 1),
                "max_date": date(2024, 7, 1),
            },
            {
                "varchar_col": "b",
                "cnt": 1,
                "sum_val": 30,
                "avg_val": 3.0,
                "min_date": date(2025, 1, 1),
                "max_date": date(2025, 1, 1),
            },
        ]
    finally:
        con.close()

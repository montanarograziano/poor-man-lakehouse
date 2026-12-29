"""Exercise the real Ibis APIs used by the lakehouse connector."""

import ibis
import pytest

pytestmark = pytest.mark.unit


def test_ibis_duckdb_sql_schema_and_arrow_output() -> None:
    """Catch backend API incompatibilities that mocked connector tests cannot see."""
    backend = ibis.duckdb.connect()
    try:
        table = backend.sql("SELECT 1::BIGINT AS id, 'event' AS name")
        assert table.schema() == ibis.schema({"id": "int64", "name": "string"})
        assert table.to_pyarrow().to_pylist() == [{"id": 1, "name": "event"}]
    finally:
        backend.disconnect()

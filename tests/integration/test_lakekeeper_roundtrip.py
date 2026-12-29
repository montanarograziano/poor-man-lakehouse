"""Integration test: catalog operations via Lakekeeper.

Requires: docker compose --profile lakekeeper up -d
Run with: uv run pytest tests/integration/ -m integration -v
"""

import pytest


@pytest.mark.integration
def test_get_catalog_list_namespaces(integration_settings):
    """Test that get_catalog can list namespaces from a running Lakekeeper."""
    from poor_man_lakehouse.catalog import get_catalog

    catalog = get_catalog(catalog_type="lakekeeper")
    namespaces = catalog.list_namespaces()
    assert isinstance(namespaces, list)


@pytest.mark.integration
def test_lakehouse_connection_list_namespaces(integration_settings):
    """Test that LakehouseConnection can list namespaces from a running Lakekeeper."""
    from poor_man_lakehouse.lakehouse import LakehouseConnection

    with LakehouseConnection(catalog_type="lakekeeper") as conn:
        namespaces = conn.list_namespaces()
        assert isinstance(namespaces, list)


@pytest.mark.integration
def test_polars_reads_table_written_by_duckdb(integration_settings):
    """Test that Polars reads from the local store with the credentials Lakekeeper vends."""
    from poor_man_lakehouse.lakehouse import LakehouseConnection

    with LakehouseConnection(catalog_type="lakekeeper") as conn:
        conn.create_namespace("polars_scan")
        conn.create_table("polars_scan", "users", "id BIGINT")
        conn.write_table("polars_scan", "users", query="SELECT 1::BIGINT AS id")
        assert conn.scan_polars("polars_scan", "users").collect().to_dicts() == [{"id": 1}]

"""Unit tests for the benchmark storage measurements."""

from unittest.mock import MagicMock, patch

import pytest

from notebooks.benchmark.helpers import metrics

pytestmark = pytest.mark.unit


def test_s3_disk_usage_sums_every_page() -> None:
    """Sizes and counts add up across pages, including one without objects."""
    client = MagicMock()
    client.get_paginator.return_value.paginate.return_value = [
        {"Contents": [{"Key": "t/a", "Size": 100}, {"Key": "t/b", "Size": 20}]},
        {"Contents": [{"Key": "t/c", "Size": 3}]},
        {},
    ]
    with patch.object(metrics, "_get_s3_client", return_value=client):
        usage = metrics.get_s3_disk_usage(bucket="b", prefix="t/", endpoint="http://s3", access_key="k", secret_key="s")  # noqa: S106
    assert usage == (123, 3)

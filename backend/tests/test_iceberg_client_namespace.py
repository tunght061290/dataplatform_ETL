from unittest.mock import MagicMock, patch

import pytest
from pyiceberg.exceptions import NamespaceAlreadyExistsError

from app.integrations.iceberg_client import ensure_namespace


def test_ensure_namespace_is_idempotent_when_namespace_exists():
    catalog = MagicMock()
    catalog.create_namespace.side_effect = NamespaceAlreadyExistsError("raw")

    with patch(
        "app.integrations.iceberg_client.get_iceberg_catalog",
        return_value=catalog,
    ):
        ensure_namespace("raw")

    catalog.create_namespace.assert_called_once_with("raw")


def test_ensure_namespace_propagates_catalog_failure():
    catalog = MagicMock()
    catalog.create_namespace.side_effect = RuntimeError("catalog unavailable")

    with (
        patch(
            "app.integrations.iceberg_client.get_iceberg_catalog",
            return_value=catalog,
        ),
        pytest.raises(RuntimeError, match="catalog unavailable"),
    ):
        ensure_namespace("raw")

# ruff: noqa: E402

from unittest.mock import patch

import pytest

psycopg2 = pytest.importorskip("psycopg2")
pytest.importorskip("hgvs")

from mavedb.data_providers import uta
from mavedb.lib.exceptions import UTAServiceError

GENES = [("BRCA1",), ("TP53",)]


@pytest.fixture
def uta_connect():
    """Stands in for the connection to the remote UTA database."""
    with patch.object(psycopg2, "connect") as mock_connect:
        cursor = mock_connect.return_value.cursor.return_value.__enter__.return_value
        cursor.fetchall.return_value = GENES
        yield mock_connect


def test_gene_names_bounds_the_connection_and_the_query(uta_connect):
    assert uta.gene_names() == ["BRCA1", "TP53"]

    kwargs = uta_connect.call_args.kwargs
    assert kwargs["connect_timeout"] == uta.UTA_CONNECT_TIMEOUT
    assert kwargs["options"] == f"-c statement_timeout={uta.UTA_STATEMENT_TIMEOUT * 1000}"
    uta_connect.return_value.close.assert_called_once()


def test_gene_names_uta_down_raises_service_error(uta_connect):
    uta_connect.side_effect = psycopg2.OperationalError("connection timed out")

    with pytest.raises(UTAServiceError):
        uta.gene_names()


def test_gene_names_query_times_out_raises_service_error_and_closes(uta_connect):
    cursor = uta_connect.return_value.cursor.return_value.__enter__.return_value
    cursor.execute.side_effect = psycopg2.errors.QueryCanceled("statement timeout")

    with pytest.raises(UTAServiceError):
        uta.gene_names()

    uta_connect.return_value.close.assert_called_once()

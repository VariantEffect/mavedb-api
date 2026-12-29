# ruff: noqa: E402

from unittest.mock import patch

import pytest

pytest.importorskip("pyathena")

from mavedb.db import athena


@pytest.mark.unit
def test_athena_engine_connections_bounded_by_botocore_timeouts():
    with patch("pyathena.connect") as mock_connect:
        athena.engine.connect()

    config = mock_connect.call_args.kwargs["config"]
    assert (config.connect_timeout, config.read_timeout) == (athena.ATHENA_CONNECT_TIMEOUT, athena.ATHENA_READ_TIMEOUT)

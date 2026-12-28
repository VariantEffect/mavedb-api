"""The gene names in UTA, a remote PostgreSQL database of transcripts."""

import logging
from contextlib import closing

import psycopg2  # type: ignore
from hgvs.dataproviders import uta
from psycopg2 import sql  # type: ignore

from mavedb.lib.exceptions import UTAServiceError
from mavedb.lib.logging.context import logging_context, record_exception

logger = logging.getLogger(__name__)

UTA_CONNECT_TIMEOUT = 5
"""Seconds to wait for each address UTA's host name resolves to."""
UTA_STATEMENT_TIMEOUT = 10
"""Seconds UTA may spend on the gene name query, which usually takes under one."""


def gene_names() -> list[str]:
    """Return the HGNC name of every gene with a transcript in UTA.

    Raises:
        UTAServiceError: UTA could not be reached or did not answer in time.
    """
    try:
        return _fetch_gene_names()
    except psycopg2.Error as exc:
        record_exception(exc)
        logger.error(msg="Failed to fetch gene names from UTA.", exc_info=exc, extra=logging_context())
        raise UTAServiceError("UTA could not provide its gene names") from exc


def _fetch_gene_names() -> list[str]:
    # hgvs's own connect() takes no timeout, so this opens the connection itself, to the database hgvs would use.
    url = uta._parse_url(uta._get_uta_db_url())  # type: ignore[attr-defined]
    connection = psycopg2.connect(
        host=url.hostname,
        port=url.port,
        dbname=url.database,
        user=url.username,
        password=url.password,
        connect_timeout=UTA_CONNECT_TIMEOUT,
        options=f"-c statement_timeout={UTA_STATEMENT_TIMEOUT * 1000}",
        # UTA can't report its own timeout over a dead network, so the client also has to notice.
        keepalives_idle=5,
        keepalives_interval=5,
        keepalives_count=2,
    )
    with closing(connection), connection.cursor() as cursor:
        cursor.execute(
            sql.SQL("SELECT DISTINCT hgnc FROM {}.transcript WHERE hgnc IS NOT NULL").format(sql.Identifier(url.schema))
        )
        return [name for (name,) in cursor.fetchall()]

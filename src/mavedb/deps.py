from typing import Any, AsyncGenerator, Generator

from arq import ArqRedis, create_pool
from biocommons.seqrepo import SeqRepo
from cdot.hgvs.dataproviders import RESTDataProvider
from fastapi import Depends, Request
from sqlalchemy.exc import DBAPIError
from sqlalchemy.orm import Session

from mavedb.data_providers.services import cdot_rest, seqrepo
from mavedb.db.session import SessionLocal
from mavedb.lib.logging.context import save_to_logging_context
from mavedb.worker.settings import RedisWorkerSettings


def get_db() -> Generator[Session, Any, None]:
    """Provide the request's database session, which :func:`release_db` closes when the route returns.

    A route that reads the database while its response is being sent takes :func:`get_streaming_db` instead.

    Never pass ``Depends`` a ``scope`` for this. FastAPI caches a dependency per scope, so two scopes in one request
    open two sessions, and only the one authentication used carries the caller.
    """
    db = SessionLocal()
    db.current_user_id = None  # type: ignore
    try:
        yield db
    finally:
        _safe_close_db(db)


def get_streaming_db(request: Request, db: Session = Depends(get_db)) -> Session:
    """Provide the request's session, kept open until the response has been sent."""
    request.state.keep_db_for_stream = True
    return db


def release_db(request: Request, db: Session = Depends(get_db)) -> Generator[None, Any, None]:
    """Close the request's session when the route returns, so a slow client doesn't hold its connection.

    Installed app-wide with ``"function"`` scope, whose teardown runs after the response model is serialized and before
    the body is sent. ``get_db`` closes the session again after the send, which does nothing unless it was reused.
    """
    try:
        yield
    finally:
        if not getattr(request.state, "keep_db_for_stream", False):
            _safe_close_db(db)


def _safe_close_db(db: Session) -> None:
    """Close ``db``, without raising when the server already ended its session.

    A route on :func:`get_streaming_db` holds its transaction open while it sends, so a slow client can
    keep it idle past ``idle_in_transaction_session_timeout``. Postgres then ends the session and rolls the
    transaction back itself, and the rollback in ``close()`` fails on the dead connection after the client
    already has its response. Recorded in the request's canonical log as ``db_session_ended_by_server``.
    """
    # TODO(#964): Drop this once no streaming route holds a transaction across a send.
    try:
        db.close()
    except DBAPIError as exc:
        if not exc.connection_invalidated:
            raise
        save_to_logging_context({"db_session_ended_by_server": True})


async def get_worker() -> AsyncGenerator[ArqRedis, Any]:
    redis = await create_pool(RedisWorkerSettings)
    try:
        yield redis
    finally:
        await redis.close()


def hgvs_data_provider() -> RESTDataProvider:
    return cdot_rest()


def get_seqrepo() -> SeqRepo:
    return seqrepo()

# ruff: noqa: E402

import time
from typing import Any, Optional
from unittest.mock import patch

import pytest

pytest.importorskip("psycopg2")
pytest.importorskip("fastapi")

from fastapi import Depends
from fastapi.responses import StreamingResponse
from fastapi.testclient import TestClient
from pydantic import BaseModel, ConfigDict, field_validator
from sqlalchemy import select, text
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session, sessionmaker

from mavedb import deps
from mavedb.deps import get_db, get_streaming_db
from mavedb.lib.authentication import get_current_user
from mavedb.lib.logging.context import logging_context_scope
from mavedb.lib.types.authentication import UserData
from mavedb.models.user import User
from mavedb.server_main import app
from tests.helpers.constants import TEST_USER
from tests.helpers.util.access_key import create_api_key_for_user

PROBE_PATH = "/__test_get_db_!__"


def _leave_idle_past_timeout(db: Session) -> None:
    """Open a transaction and leave it idle past ``idle_in_transaction_session_timeout``, so the server ends it."""
    db.execute(text("SET idle_in_transaction_session_timeout = '50ms'"))
    db.execute(text("SELECT 1"))
    time.sleep(0.5)


@pytest.fixture
def test_session_local(session):
    """Point ``get_db`` at the test database instead of the configured one."""
    with patch.object(deps, "SessionLocal", sessionmaker(autocommit=False, autoflush=False, bind=session.get_bind())):
        yield


@pytest.fixture
def slack_error():
    with patch("mavedb.lib.middleware.errors.send_slack_error") as mocked:
        yield mocked


@pytest.fixture
def probe_route(test_session_local):
    """Return a function that registers an endpoint at ``PROBE_PATH`` on the real app, with the real ``get_db``."""
    registered = []

    def register(endpoint):
        app.get(PROBE_PATH)(endpoint)
        registered.append(app.router.routes[-1])

    # TODO(#183): The old suite's `app_` fixture leaves its overrides on the shared app, so set them aside.
    # Drop this once the test builds its own app with `create_app`.
    leftover_overrides = dict(app.dependency_overrides)
    app.dependency_overrides.clear()
    try:
        yield register
    finally:
        for route in registered:
            app.router.routes.remove(route)
        app.dependency_overrides.update(leftover_overrides)


@pytest.mark.integration
class TestGetDb:
    def test_get_db_session_ended_by_server_closes_without_raising(self, test_session_local):
        dependency = get_db()
        db = next(dependency)
        _leave_idle_past_timeout(db)

        with logging_context_scope() as context:
            with pytest.raises(StopIteration):
                next(dependency)

        assert context["db_session_ended_by_server"] is True
        assert not db.in_transaction()

    def test_get_db_live_session_closes_without_recording_a_drop(self, test_session_local):
        dependency = get_db()
        db = next(dependency)
        db.execute(text("SELECT 1"))

        with logging_context_scope() as context:
            with pytest.raises(StopIteration):
                next(dependency)

        assert "db_session_ended_by_server" not in context
        assert not db.in_transaction()

    def test_get_streaming_db_slow_streamed_response_completes_without_alerting(self, probe_route, slack_error):
        def probe(db: Session = Depends(get_streaming_db)):
            db.execute(text("SET idle_in_transaction_session_timeout = '50ms'"))
            db.execute(text("SELECT 1"))

            def chunks():
                yield b"first chunk,"
                time.sleep(0.5)
                yield b"last chunk"

            return StreamingResponse(chunks())

        probe_route(probe)
        with TestClient(app) as tc:
            response = tc.get(PROBE_PATH)

        assert response.status_code == 200
        assert response.content == b"first chunk,last chunk"
        slack_error.assert_not_called()


@pytest.mark.integration
class TestSessionLifetime:
    """When a request's session closes, on the real app with the real ``get_db`` and authentication."""

    @pytest.mark.parametrize(
        ("dependency", "open_while_sending"),
        [(get_db, False), (get_streaming_db, True)],
        ids=["get_db", "get_streaming_db"],
    )
    def test_session_is_open_while_sending_only_on_a_streaming_route(self, probe_route, dependency, open_while_sending):
        in_transaction_while_sending = []

        def probe(db: Session = Depends(dependency)):
            db.execute(text("SELECT 1"))

            def chunks():
                for chunk in (b"first,", b"last"):
                    in_transaction_while_sending.append(db.in_transaction())
                    yield chunk

            return StreamingResponse(chunks())

        probe_route(probe)
        with TestClient(app) as tc:
            response = tc.get(PROBE_PATH)

        assert response.content == b"first,last"
        assert in_transaction_while_sending == [open_while_sending, open_while_sending]

    def test_get_streaming_db_closes_its_session_after_sending(self, probe_route):
        sessions = []

        def probe(db: Session = Depends(get_streaming_db)):
            sessions.append(db)
            db.execute(text("SELECT 1"))
            return StreamingResponse(iter([b"body"]))

        probe_route(probe)
        with TestClient(app) as tc:
            tc.get(PROBE_PATH)

        assert not sessions[0].in_transaction()

    @pytest.mark.parametrize("dependency", [get_db, get_streaming_db], ids=["get_db", "get_streaming_db"])
    def test_route_session_carries_the_authenticated_caller(self, probe_route, session, setup_lib_db, dependency):
        user = session.scalars(select(User).where(User.username == TEST_USER["username"])).one()
        api_key = create_api_key_for_user(session, TEST_USER["username"])

        def probe(_user: Optional[UserData] = Depends(get_current_user), db: Session = Depends(dependency)):
            def chunks():
                # On get_db this reopens the closed session, which must still act as the caller.
                yield db.scalar(text("SELECT current_setting('app.user_id', true)")) or ""

            return StreamingResponse(chunks())

        probe_route(probe)
        with TestClient(app) as tc:
            response = tc.get(PROBE_PATH, headers={"X-API-key": api_key})

        assert response.text == str(user.id)

    def test_response_model_lazy_load_reads_through_the_open_session(self, probe_route, session, setup_lib_db):
        class Owner(BaseModel):
            model_config = ConfigDict(from_attributes=True)
            access_keys: list[dict]

            @field_validator("access_keys", mode="before")
            @classmethod
            def _names(cls, keys):
                return [{"id": key.id} for key in keys]

        create_api_key_for_user(session, TEST_USER["username"])

        def probe(db: Session = Depends(get_db)) -> Any:
            return db.scalars(select(User).where(User.username == TEST_USER["username"])).one()

        probe.__annotations__["return"] = Owner
        probe_route(probe)
        with TestClient(app) as tc:
            response = tc.get(PROBE_PATH)

        assert response.status_code == 200
        assert len(response.json()["access_keys"]) == 1


@pytest.mark.unit
class TestClose:
    def test_close_error_on_a_live_connection_raises(self):
        class FailingSession:
            def close(self):
                raise OperationalError("ROLLBACK", {}, Exception("could not roll back"), connection_invalidated=False)

        with pytest.raises(OperationalError):
            deps._safe_close_db(FailingSession())  # type: ignore[arg-type]

# ruff: noqa: E402

"""The login the suite's requests run as has no more power than the api's login in production (#834).

Every permission test is only as strong as this: a request that ran as a superuser, or as a role that
bypasses row-level security or inherits another role's grants, would pass a test production would fail.
"""

import pytest
from sqlalchemy import text

fastapi = pytest.importorskip("fastapi")

from mavedb import deps
from mavedb.db.rls import API_ROLE


@pytest.mark.integration
def test_request_session_logs_in_as_api_role_with_no_elevated_attributes_or_memberships(app_):
    # The session factory the real get_db opens each request's session from.
    with deps.SessionLocal() as request_session:
        login, superuser, bypasses_rls, memberships = request_session.execute(
            text(
                "SELECT current_user, rolsuper, rolbypassrls, "
                "(SELECT count(*) FROM pg_auth_members WHERE member = pg_roles.oid) "
                "FROM pg_roles WHERE rolname = current_user"
            )
        ).one()

    assert login == API_ROLE
    assert not superuser
    assert not bypasses_rls
    assert memberships == 0

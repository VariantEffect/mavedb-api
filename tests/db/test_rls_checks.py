"""The checks that row-level security can't be bypassed and is enforcing (#824).

Each check gets the mistake it exists to catch, planted in the test's own database, and must report it. The
catalog checks give any login the same answer, so their mistakes are planted and read on the superuser's
uncommitted transaction. The enforcement check depends on the login, so its tests commit and log in as each role.
"""

# ruff: noqa: E402

import asyncio
import uuid
from unittest.mock import patch

import pytest

pytest.importorskip("psycopg2")

from fastapi.testclient import TestClient
from sqlalchemy import text

from mavedb import server_main
from mavedb.db import bootstrap, rls_checks, rls_startup
from mavedb.db.rls import API_ROLE, CARVE_OUT, FUNCTIONS, GUARDED, NOT_YET_ENABLED, OWNER_ROLE, RELATIONS, WORKER_ROLE
from mavedb.db.rls import Function as FunctionEntry
from mavedb.db.rls_checks import (
    enforcement_problems,
    function_problems,
    materialized_view_problems,
    rls_problems,
    role_setup_problems,
    table_problems,
    view_problems,
    worker_policy_problems,
)
from mavedb.db.rls_startup import report_at_startup
from mavedb.worker.settings import lifecycle

pytestmark = pytest.mark.integration

DEFINER = (
    "CREATE FUNCTION mavedb_peek() RETURNS bigint LANGUAGE sql SECURITY DEFINER "
    "SET search_path = pg_catalog, public AS 'SELECT count(*) FROM scoresets'"
)


def _naming(problems: list[str], name: str) -> list[str]:
    return [problem for problem in problems if name in problem]


def _enable(session, table: str) -> None:
    session.execute(text(f"ALTER TABLE {table} ENABLE ROW LEVEL SECURITY"))


def _disable(session, table: str) -> None:
    session.execute(text(f"ALTER TABLE {table} DISABLE ROW LEVEL SECURITY"))


@pytest.fixture
def enabled(session, monkeypatch):
    """Return a function that enables RLS on a table and takes it off the not-yet-enabled list, as #825 will."""

    def _enabled(table: str) -> None:
        _enable(session, table)
        monkeypatch.setattr(rls_checks, "NOT_YET_ENABLED", rls_checks.NOT_YET_ENABLED - {table})

    return _enabled


@pytest.fixture
def as_owner(session):
    """Return a function that runs a statement as the owner, as a migration does."""

    def _as_owner(statement: str) -> None:
        session.execute(text(f"SET LOCAL ROLE {OWNER_ROLE}"))
        session.execute(text(statement))
        session.execute(text("RESET ROLE"))

    return _as_owner


@pytest.fixture
def slack_messages():
    """Capture the text of each Slack message at the webhook boundary."""
    with patch("mavedb.lib.slack._send_slack_blocks") as mocked:
        yield lambda: [call.kwargs["fallback_text"] for call in mocked.call_args_list]


class TestSoundDatabase:
    @pytest.mark.parametrize("role", [API_ROLE, WORKER_ROLE])
    def test_rls_problems_on_the_test_schema_finds_none(self, login_as, role):
        with login_as(role).connect() as conn:
            assert rls_problems(conn) == []

    def test_rls_problems_with_every_guarded_table_enabled_finds_none(self, session, login_as, monkeypatch):
        # The state the rollout (#878) ends in.
        for table in sorted(NOT_YET_ENABLED):
            _enable(session, table)
        session.commit()
        monkeypatch.setattr(rls_checks, "NOT_YET_ENABLED", frozenset())

        for role in (API_ROLE, WORKER_ROLE):
            with login_as(role).connect() as conn:
                assert rls_problems(conn) == []


class TestTableProblems:
    def test_table_problems_table_with_no_entry_is_reported(self, session):
        session.execute(text("CREATE TABLE widgets (id int)"))

        assert _naming(table_problems(session.connection()), "widgets")

    def test_table_problems_guarded_table_neither_enabled_nor_listed_is_reported(self, session, monkeypatch):
        # The template may have it enabled (MAVEDB_TEST_ENABLE_RLS), so set both halves of the state.
        _disable(session, "scoresets")
        monkeypatch.setattr(rls_checks, "NOT_YET_ENABLED", rls_checks.NOT_YET_ENABLED - {"scoresets"})

        assert _naming(table_problems(session.connection()), "scoresets")

    def test_table_problems_enabled_table_is_reported_until_it_leaves_the_list(self, session, monkeypatch):
        _enable(session, "scoresets")
        monkeypatch.setattr(rls_checks, "NOT_YET_ENABLED", rls_checks.NOT_YET_ENABLED | {"scoresets"})

        assert _naming(table_problems(session.connection()), "scoresets")

        monkeypatch.setattr(rls_checks, "NOT_YET_ENABLED", rls_checks.NOT_YET_ENABLED - {"scoresets"})

        assert table_problems(session.connection()) == []

    def test_table_problems_enabled_table_that_is_not_guarded_is_reported(self, session):
        _enable(session, "licenses")

        assert _naming(table_problems(session.connection()), "licenses")

    def test_table_problems_listed_table_that_is_not_guarded_is_reported(self, session, monkeypatch):
        monkeypatch.setattr(rls_checks, "NOT_YET_ENABLED", NOT_YET_ENABLED | {"licenses"})

        assert _naming(table_problems(session.connection()), "licenses")


class TestFunctionProblems:
    def test_function_problems_definer_is_reported_until_listed_as_one(self, session, as_owner, monkeypatch):
        as_owner(DEFINER)

        assert _naming(function_problems(session.connection()), "mavedb_peek")

        monkeypatch.setitem(FUNCTIONS, "mavedb_peek", FunctionEntry(frozenset({WORKER_ROLE})))

        assert _naming(function_problems(session.connection()), "mavedb_peek")

        monkeypatch.setitem(FUNCTIONS, "mavedb_peek", FunctionEntry(frozenset({WORKER_ROLE}), security_definer=True))

        assert function_problems(session.connection()) == []

    @pytest.mark.parametrize("grantee", ["PUBLIC", API_ROLE], ids=["public", "api"])
    def test_function_problems_listed_definer_the_api_can_execute_is_reported(
        self, session, as_owner, monkeypatch, grantee
    ):
        monkeypatch.setitem(FUNCTIONS, "mavedb_peek", FunctionEntry(frozenset({WORKER_ROLE}), security_definer=True))
        as_owner(DEFINER)
        as_owner(f"GRANT EXECUTE ON FUNCTION mavedb_peek() TO {grantee}")

        assert _naming(function_problems(session.connection()), grantee)

    def test_function_problems_listed_definer_without_a_pinned_search_path_is_reported(
        self, session, as_owner, monkeypatch
    ):
        monkeypatch.setitem(FUNCTIONS, "mavedb_peek", FunctionEntry(frozenset({WORKER_ROLE}), security_definer=True))
        as_owner(DEFINER)
        as_owner("ALTER FUNCTION mavedb_peek() RESET search_path")

        assert _naming(function_problems(session.connection()), "search_path")

    def test_function_problems_definer_owned_by_another_role_is_reported(self, admin_session):
        # Created by the superuser, so the owner's default privileges don't close it to PUBLIC.
        admin_session.execute(text(DEFINER))

        assert len(_naming(function_problems(admin_session.connection()), "mavedb_peek")) == 2


class TestViewProblems:
    def test_view_problems_view_is_reported_until_it_reads_as_the_caller(self, session):
        session.execute(text("CREATE VIEW v_peek AS SELECT id FROM scoresets"))

        assert _naming(view_problems(session.connection()), "v_peek")

        session.execute(text("ALTER VIEW v_peek SET (security_invoker = true)"))

        assert view_problems(session.connection()) == []


class TestMaterializedViewProblems:
    def test_materialized_view_problems_view_is_reported_until_listed(self, session, monkeypatch):
        session.execute(text("CREATE MATERIALIZED VIEW m_peek AS SELECT id FROM scoresets"))

        assert _naming(materialized_view_problems(session.connection()), "m_peek")

        monkeypatch.setitem(RELATIONS, "m_peek", CARVE_OUT)

        assert materialized_view_problems(session.connection()) == []

    def test_materialized_view_problems_view_listed_as_guarded_is_reported(self, session, monkeypatch):
        session.execute(text("CREATE MATERIALIZED VIEW m_peek AS SELECT id FROM scoresets"))
        monkeypatch.setitem(RELATIONS, "m_peek", GUARDED)

        assert _naming(materialized_view_problems(session.connection()), "m_peek")


class TestWorkerPolicyProblems:
    def test_worker_policy_problems_enabled_table_with_its_worker_policy_finds_none(self, session):
        _enable(session, "scoresets")

        assert worker_policy_problems(session.connection()) == []

    @pytest.mark.parametrize(
        "replacement",
        [
            None,
            f"CREATE POLICY scoresets_worker ON scoresets TO {WORKER_ROLE} USING (false)",
            f"CREATE POLICY scoresets_worker ON scoresets FOR SELECT TO {WORKER_ROLE} USING (true)",
            f"CREATE POLICY scoresets_worker ON scoresets TO {WORKER_ROLE}, {API_ROLE} USING (true)",
            f"CREATE POLICY scoresets_worker ON scoresets TO {WORKER_ROLE} USING (true) WITH CHECK (false)",
        ],
        ids=["missing", "hides-rows", "select-only", "shared-with-the-api", "blocks-writes"],
    )
    def test_worker_policy_problems_enabled_table_without_a_full_worker_policy_is_reported(self, session, replacement):
        _enable(session, "scoresets")
        session.execute(text("DROP POLICY scoresets_worker ON scoresets"))
        if replacement:
            session.execute(text(replacement))

        assert _naming(worker_policy_problems(session.connection()), "scoresets")


class TestRoleSetupProblems:
    @pytest.mark.parametrize("role", [API_ROLE, WORKER_ROLE])
    def test_role_setup_problems_role_owning_a_table_is_reported(self, admin_session, role):
        admin_session.execute(text("CREATE TABLE widgets (id int)"))
        admin_session.execute(text(f"ALTER TABLE widgets OWNER TO {role}"))

        assert _naming(role_setup_problems(admin_session.connection()), f"{role} owns")

    def test_role_setup_problems_api_able_to_create_objects_is_reported(self, admin_session):
        admin_session.execute(text(f"GRANT CREATE ON SCHEMA public TO {API_ROLE}"))

        assert _naming(role_setup_problems(admin_session.connection()), API_ROLE)

    def test_role_setup_problems_api_role_in_another_role_is_reported(self, admin_session, monkeypatch):
        # Roles belong to the whole cluster, which other tests share, so the membership goes to a stand-in for
        # the api's role that this transaction creates and never commits.
        role = f"mavedb_test_api_{uuid.uuid4().hex[:8]}"
        admin_session.execute(text(f"CREATE ROLE {role} LOGIN IN ROLE pg_read_all_data"))
        monkeypatch.setattr(bootstrap, "API_ROLE", role)
        monkeypatch.setattr(rls_checks, "API_ROLE", role)

        assert _naming(role_setup_problems(admin_session.connection()), "pg_read_all_data")


@pytest.fixture
def private_record(session, enabled):
    """A private experiment set and its creator's id, committed, with RLS enabled on the table."""
    user_id = session.execute(
        text(
            "INSERT INTO users (username, is_superuser, is_staff, is_active, is_first_login) "
            "VALUES ('0000-0000-0000-0001', false, false, true, false) RETURNING id"
        )
    ).scalar_one()
    session.execute(
        text(
            "INSERT INTO experiment_sets (urn, private, approved, num_experiments, extra_metadata, created_by_id, "
            "creation_date, modification_date) VALUES ('urn:mavedb:es-private', true, false, 0, '{}', :user, "
            "'2026-01-01', '2026-01-01')"
        ),
        {"user": user_id},
    )
    enabled("experiment_sets")
    session.commit()
    return user_id


class TestEnforcementProblems:
    @pytest.mark.parametrize("role", [API_ROLE, WORKER_ROLE])
    def test_enforcement_problems_enforcing_policies_find_none(self, private_record, login_as, role):
        with login_as(role).connect() as conn:
            assert enforcement_problems(conn) == []

    def test_enforcement_problems_as_the_api_ignores_a_principal_already_sent(self, private_record, login_as):
        with login_as(API_ROLE).connect() as conn:
            conn.execute(text("SELECT set_config('app.user_id', :user, true)"), {"user": str(private_record)})
            visible_to_creator = conn.execute(text("SELECT count(*) FROM experiment_sets")).scalar_one()

            assert visible_to_creator == 1
            assert enforcement_problems(conn) == []

    def test_enforcement_problems_policy_showing_the_api_private_rows_is_reported(
        self, session, private_record, login_as
    ):
        session.execute(text(f"CREATE POLICY leak ON experiment_sets FOR SELECT TO {API_ROLE} USING (true)"))
        session.commit()

        with login_as(API_ROLE).connect() as conn:
            assert _naming(enforcement_problems(conn), "experiment_sets")

    def test_enforcement_problems_login_that_skips_rls_is_reported(self, session, private_record):
        assert _naming(enforcement_problems(session.connection()), "experiment_sets")


class TestReportAtStartup:
    def test_report_at_startup_sound_database_sends_no_alert(self, login_as, slack_messages):
        report_at_startup("api", login_as(API_ROLE), API_ROLE)

        assert slack_messages() == []

    def test_report_at_startup_problem_sends_one_alert_naming_the_object(self, session, login_as, slack_messages):
        session.execute(text("CREATE TABLE widgets (id int)"))
        session.execute(text("CREATE VIEW v_peek AS SELECT id FROM widgets"))
        session.commit()

        report_at_startup("worker", login_as(WORKER_ROLE), WORKER_ROLE)

        (message,) = slack_messages()
        assert "worker" in message and "widgets" in message and "v_peek" in message

    @pytest.mark.parametrize(
        ("process", "login", "role"),
        [("api", WORKER_ROLE, API_ROLE), ("worker", API_ROLE, WORKER_ROLE)],
        ids=["api-as-the-worker", "worker-as-the-api"],
    )
    def test_report_at_startup_login_as_another_role_sends_an_alert_naming_both(
        self, login_as, slack_messages, process, login, role
    ):
        report_at_startup(process, login_as(login), role)

        (message,) = slack_messages()
        assert process in message and login in message and role in message

    def test_report_at_startup_checks_that_cannot_run_alert_without_raising(self, login_as, slack_messages):
        report_at_startup("api", login_as(API_ROLE, database="no_such_database"), API_ROLE)

        (message,) = slack_messages()
        assert "OperationalError" in message
        assert "no_such_database" not in message


@pytest.fixture
def unlisted_table(session):
    session.execute(text("CREATE TABLE widgets (id int)"))
    session.commit()


@pytest.fixture
def startup_checks(monkeypatch):
    """Undo the suite-wide stub, so the startup hooks run the real checks."""
    monkeypatch.setattr(rls_startup, "report_at_startup", report_at_startup)


@pytest.mark.usefixtures("startup_checks", "unlisted_table")
class TestStartupHooks:
    def test_api_startup_with_a_problem_alerts_and_still_serves(self, login_as, slack_messages, monkeypatch):
        monkeypatch.setattr(server_main, "engine", login_as(API_ROLE))

        with TestClient(server_main.app) as client:
            response = client.get("/api/v1/api/version")

        assert response.status_code == 200
        (message,) = slack_messages()
        assert "api" in message and "widgets" in message

    def test_worker_startup_with_a_problem_alerts_and_still_starts(self, login_as, slack_messages, monkeypatch):
        monkeypatch.setattr(lifecycle, "engine", login_as(WORKER_ROLE))
        ctx: dict = {}

        asyncio.run(lifecycle.startup(ctx))
        ctx["pool"].shutdown()

        (message,) = slack_messages()
        assert "worker" in message and "widgets" in message

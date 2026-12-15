"""Checks that row-level security can't be bypassed and is enforcing (#808, #824).

Most ways RLS breaks are silent: the api keeps serving, with rows it shouldn't. Each check here returns the
problems it finds, as sentences naming the object, and an empty list when the database is sound. They read the
registries in ``mavedb.db.rls`` and repair nothing. They run in three places:

- a test against the migrated schema, so a broken setup can't merge;
- ``python -m mavedb.scripts.check_rls``, a deploy step run as the api's login right after the migration, which
  exits non-zero on any problem;
- api and worker startup, through ``report_at_startup``, which alerts and lets the process start. It also
  checks that the process logged in as its own role.

All but ``enforcement_problems`` read only the catalogs and give the same answer to any login.

They catch the known bypasses. They don't catch a policy that's too loose; the differential test (#834) and the
canary (#810) do.
"""

import logging

from sqlalchemy import Connection, Engine, text

from mavedb.db.bootstrap import role_problems, schema_privilege_problems
from mavedb.db.principal import ACTIVE_ROLES_SETTING, USER_ID_SETTING
from mavedb.db.rls import API_ROLE, FUNCTIONS, NOT_YET_ENABLED, RELATIONS, WORKER_ROLE, ApiAccess

logger = logging.getLogger(__name__)

# Slack cuts a message's text off at 3,000 characters.
_ALERT_MAX = 2500

_IN_PUBLIC = "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'public'"

_SECURITY_INVOKER = (
    "coalesce((SELECT o.option_value::boolean FROM pg_options_to_table(c.reloptions) o "
    "WHERE o.option_name = 'security_invoker'), false)"
)


def table_problems(conn: Connection) -> list[str]:
    """Check 1: every table has RLS enabled or is listed as not needing it, and the listing matches the database.

    A table needs no RLS when its entry isn't ``GUARDED``. A ``GUARDED`` table may be without it only while it's
    in ``NOT_YET_ENABLED``, and an enabled table still listed there is reported too, so the list can't hide a
    table that is later disabled by hand.
    """
    guarded = {name for name, relation in RELATIONS.items() if relation.api is ApiAccess.GUARDED}
    problems = [
        f"{name} is in NOT_YET_ENABLED but isn't GUARDED in RELATIONS" for name in sorted(NOT_YET_ENABLED - guarded)
    ]

    tables = conn.execute(
        text(f"SELECT c.relname, c.relrowsecurity {_IN_PUBLIC} AND c.relkind IN ('r', 'p', 'f') ORDER BY 1")
    )
    for name, enabled in tables:
        if name not in RELATIONS:
            problems.append(f"table {name} has no entry in RELATIONS")
        elif name not in guarded:
            if enabled:
                problems.append(f"{name} has row-level security enabled but isn't GUARDED in RELATIONS")
        elif enabled and name in NOT_YET_ENABLED:
            problems.append(f"{name} has row-level security enabled but is still in NOT_YET_ENABLED")
        elif not enabled and name not in NOT_YET_ENABLED:
            problems.append(f"{name} is GUARDED but row-level security isn't enabled on it")

    return problems


def function_problems(conn: Connection) -> list[str]:
    """Check 2: every ``SECURITY DEFINER`` function is listed as one, pins its ``search_path``, and is closed to the api.

    Such a function runs as its owner, who skips every policy, so whoever can execute one reads through it. One
    owned by a role other than the owner counts too.
    """
    definers = conn.execute(
        text(
            "SELECT p.proname, p.oid::regprocedure::text, p.proconfig, "
            "has_function_privilege('public', p.oid, 'EXECUTE'), has_function_privilege(:api, p.oid, 'EXECUTE') "
            "FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace "
            "WHERE n.nspname = 'public' AND p.prosecdef ORDER BY 2"
        ),
        {"api": API_ROLE},
    )

    problems = []
    for name, signature, config, public_executes, api_executes in definers:
        entry = FUNCTIONS.get(name)
        if entry is None or not entry.security_definer:
            problems.append(f"{signature} is SECURITY DEFINER but isn't listed as one in FUNCTIONS")
        if not any(setting.startswith("search_path=") for setting in config or []):
            problems.append(f"{signature} is SECURITY DEFINER without a pinned search_path")
        if public_executes:
            problems.append(f"PUBLIC can execute {signature}, which is SECURITY DEFINER")
        elif api_executes:
            problems.append(f"{API_ROLE} can execute {signature}, which is SECURITY DEFINER")

    return problems


def view_problems(conn: Connection) -> list[str]:
    """Check 3: every view is ``security_invoker``. One that isn't reads its tables as its owner, skipping their policies."""
    views = conn.execute(
        text(f"SELECT c.relname {_IN_PUBLIC} AND c.relkind = 'v' AND NOT {_SECURITY_INVOKER} ORDER BY 1")
    )
    return [f"view {name} isn't security_invoker" for name in views.scalars()]


def materialized_view_problems(conn: Connection) -> list[str]:
    """Check 4: every materialized view is listed, and not as ``GUARDED``. Its rows were read as the owner at refresh."""
    problems = []
    for name in conn.execute(text(f"SELECT c.relname {_IN_PUBLIC} AND c.relkind = 'm' ORDER BY 1")).scalars():
        entry = RELATIONS.get(name)
        if entry is None:
            problems.append(f"materialized view {name} has no entry in RELATIONS")
        elif entry.api is ApiAccess.GUARDED:
            problems.append(f"materialized view {name} is GUARDED in RELATIONS, but its rows skip row-level security")

    return problems


def worker_policy_problems(conn: Connection) -> list[str]:
    """Check 5, for the worker: every table with RLS enabled has a policy letting the worker, and only it, see every row.

    Without one the worker's jobs would read and write nothing on the table, and fail quietly.
    """
    tables = conn.execute(
        text(
            f"SELECT c.relname {_IN_PUBLIC} AND c.relrowsecurity AND NOT EXISTS ("
            "SELECT FROM pg_policy p WHERE p.polrelid = c.oid AND p.polpermissive AND p.polcmd = '*' "
            "AND p.polroles = ARRAY[(SELECT oid FROM pg_roles WHERE rolname = :worker)] "
            "AND pg_get_expr(p.polqual, p.polrelid) = 'true' "
            "AND coalesce(pg_get_expr(p.polwithcheck, p.polrelid), 'true') = 'true') ORDER BY 1"
        ),
        {"worker": WORKER_ROLE},
    )
    return [
        f"{name} has row-level security enabled but no policy TO {WORKER_ROLE} USING (true)"
        for name in tables.scalars()
    ]


def role_setup_problems(conn: Connection) -> list[str]:
    """Check 6: the roles are as the bootstrap set them up (#827), and the api and the worker own nothing here.

    An object's owner skips its policies and grants.
    """
    owners = conn.execute(
        text(
            "SELECT r.rolname FROM pg_roles r WHERE r.rolname = ANY(:roles) AND EXISTS ("
            "SELECT FROM pg_shdepend d JOIN pg_database db ON db.oid = d.dbid "
            "WHERE db.datname = current_database() AND d.deptype = 'o' AND d.refobjid = r.oid) ORDER BY 1"
        ),
        {"roles": [API_ROLE, WORKER_ROLE]},
    )
    return (
        role_problems(conn)
        + schema_privilege_problems(conn)
        + [f"{role} owns objects in this database" for role in owners.scalars()]
    )


def enforcement_problems(conn: Connection) -> list[str]:
    """Check 5, for this login: RLS applies to it on every enabled table, and as the api it hides every private row.

    The answer depends on who is asking. An owner or a role with ``BYPASSRLS`` skips every policy, so RLS
    applying to the current login is checked on every connection. The worker's policy shows it every row, so
    only the api's login is asked for private rows, with no principal, as an anonymous request is. Clears any
    principal already sent on ``conn``'s transaction.
    """
    login = conn.execute(text("SELECT current_user")).scalar_one()
    tables = conn.execute(
        text(
            "SELECT c.oid::regclass::text, row_security_active(c.oid), "
            "has_table_privilege(c.oid, 'SELECT') AND EXISTS (SELECT FROM pg_attribute a WHERE a.attrelid = c.oid "
            "AND a.attname = 'private' AND a.atttypid = 'boolean'::regtype AND NOT a.attisdropped) "
            f"{_IN_PUBLIC} AND c.relrowsecurity ORDER BY 1"
        )
    ).all()

    problems = [f"row-level security on {table} doesn't apply to {login}" for table, active, _ in tables if not active]
    if login != API_ROLE:
        return problems

    conn.execute(
        text(f"SELECT set_config('{USER_ID_SETTING}', '', true), set_config('{ACTIVE_ROLES_SETTING}', '', true)")
    )
    for table, active, readable_with_private_column in tables:
        if active and readable_with_private_column:
            if conn.execute(text(f"SELECT EXISTS (SELECT FROM {table} WHERE private)")).scalar_one():
                problems.append(f"{table} shows private rows to {API_ROLE} with no principal")

    return problems


def rls_problems(conn: Connection) -> list[str]:
    """Return every problem the six checks find on ``conn``'s database and login, or an empty list."""
    return (
        table_problems(conn)
        + function_problems(conn)
        + view_problems(conn)
        + materialized_view_problems(conn)
        + worker_policy_problems(conn)
        + enforcement_problems(conn)
        + role_setup_problems(conn)
    )


def login_problems(conn: Connection, role: str) -> list[str]:
    """Return a problem unless ``conn`` is logged in as ``role``.

    The other checks can't see this one. The api on the worker's login has RLS applied to it and owns nothing,
    and the worker's policies show it every row.
    """
    login = conn.execute(text("SELECT current_user")).scalar_one()
    return [] if login == role else [f"logged in as {login}, not {role}"]


def report_at_startup(process: str, engine: Engine, role: str) -> None:
    """Run the checks as ``process`` starts, and log and alert Slack on any problem. Never raises.

    The process starts either way, so a misfiring check can't take the api or the worker down; the deploy step
    is what stops a release. Checks that couldn't run alert too, since otherwise silence wouldn't mean sound.

    Args:
        process: What is starting, for the alert: ``api`` or ``worker``.
        engine: Connects as the process's own database login.
        role: The role that login should be.
    """
    # slack_sdk is a server extra, and the checks themselves must import without it.
    from mavedb.lib.slack import send_slack_error, send_slack_message

    try:
        with engine.connect() as conn:
            problems = login_problems(conn, role) + rls_problems(conn)
        if not problems:
            return

        for problem in problems:
            logger.error(f"Row-level security check failed at {process} startup: {problem}")
        # Names of tables, functions and roles only. The checks read no row values.
        alert = f"Row-level security checks failed at {process} startup ({len(problems)}): {'; '.join(problems)}"
        if len(alert) > _ALERT_MAX:
            alert = f"{alert[:_ALERT_MAX]}… The log has the rest."
        send_slack_message(alert)
    except Exception as err:
        logger.exception(f"The row-level security checks couldn't run at {process} startup.")
        send_slack_error(err)

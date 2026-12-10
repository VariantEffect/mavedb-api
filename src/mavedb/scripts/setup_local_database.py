"""Set up a local development database for the production roles (#834). Dry run unless ``--commit``.

Local development only: it refuses any host but the Compose ``db`` service or this machine. The dev Compose
file's ``db-setup`` service runs it, then ``alembic upgrade head`` as ``mavedb_migrate``, on every ``up``.
Each step is safe to re-run:

1. The bootstrap's ``setup``: the roles, and this database's grants for them.
2. Hands everything in ``public`` that the master user owns to ``mavedb_owner``. A database created before the
   roles were, where migrations ran as the master user, needs this once. ``REASSIGN OWNED`` can't do it: the
   master user also owns the system catalogs and the database itself.
3. Sets each login role's password to ``DB_PASSWORD``, the one dev password the Compose file gives every
   local login.

It connects as the master user from ``POSTGRES_USER`` and ``POSTGRES_PASSWORD``, the ``db`` service's own
settings, to ``DB_HOST`` and ``DB_DATABASE_NAME``.
"""

import logging
import os

import asyncclick as click
from sqlalchemy import URL, Connection, create_engine, text
from sqlalchemy.pool import NullPool

from mavedb.db.bootstrap import setup
from mavedb.db.rls import API_ROLE, MIGRATE_ROLE, OWNER_ROLE, WORKER_ROLE
from mavedb.scripts.environment import script_environment

logger = logging.getLogger(__name__)

LOCAL_HOSTS = frozenset({"db", "localhost", "127.0.0.1"})

# What the master user can own in ``public`` that migrations change later: tables (with their indexes and
# owned sequences), views, materialized views, free-standing sequences, functions and types. A table's own
# row type and a type's array type follow their parent.
_MASTER_OWNED = text(
    """
    SELECT format('ALTER %s %s OWNER TO %I', kind, name, :owner)
    FROM (
        SELECT CASE c.relkind
                   WHEN 'v' THEN 'VIEW'
                   WHEN 'm' THEN 'MATERIALIZED VIEW'
                   WHEN 'S' THEN 'SEQUENCE'
                   WHEN 'f' THEN 'FOREIGN TABLE'
                   ELSE 'TABLE'
               END AS kind,
               c.oid::regclass::text AS name
        FROM pg_class c
        WHERE c.relnamespace = 'public'::regnamespace
          AND c.relowner = (SELECT oid FROM pg_roles WHERE rolname = current_user)
          AND c.relkind IN ('r', 'p', 'v', 'm', 'f', 'S')
          -- A sequence a column owns moves with its table.
          AND NOT (c.relkind = 'S' AND EXISTS (
              SELECT FROM pg_depend d WHERE d.objid = c.oid AND d.deptype IN ('a', 'i')))
        UNION ALL
        SELECT CASE p.prokind WHEN 'p' THEN 'PROCEDURE' WHEN 'a' THEN 'AGGREGATE' ELSE 'FUNCTION' END,
               p.oid::regprocedure::text
        FROM pg_proc p
        WHERE p.pronamespace = 'public'::regnamespace
          AND p.proowner = (SELECT oid FROM pg_roles WHERE rolname = current_user)
          AND NOT EXISTS (SELECT FROM pg_depend d WHERE d.objid = p.oid AND d.deptype = 'e')
        UNION ALL
        SELECT CASE t.typtype WHEN 'd' THEN 'DOMAIN' ELSE 'TYPE' END, t.oid::regtype::text
        FROM pg_type t
        WHERE t.typnamespace = 'public'::regnamespace
          AND t.typowner = (SELECT oid FROM pg_roles WHERE rolname = current_user)
          AND t.typtype IN ('e', 'd', 'c', 'r', 'm')
          AND (t.typtype <> 'c' OR (SELECT relkind FROM pg_class WHERE oid = t.typrelid) = 'c')
          AND NOT EXISTS (SELECT FROM pg_depend d WHERE d.objid = t.oid AND d.deptype = 'e')
    ) owned
    ORDER BY kind, name
    """
)


def adopt_master_owned_objects(conn: Connection) -> list[str]:
    """Give ``mavedb_owner`` everything in ``public`` the connected master user owns, and return the statements."""
    statements = list(conn.execute(_MASTER_OWNED, {"owner": OWNER_ROLE}).scalars())
    for statement in statements:
        conn.execute(text(statement))
    return statements


def set_login_passwords(conn: Connection, password: str) -> None:
    for role in (MIGRATE_ROLE, WORKER_ROLE, API_ROLE):
        # psycopg2 binds parameters client-side, so a utility statement takes one as a quoted literal.
        conn.execute(text(f"ALTER ROLE {role} PASSWORD :password"), {"password": password})


@script_environment.command()
@click.option("--commit", is_flag=True, help="Commit the changes. Without it, everything is rolled back.")
def setup_local_database(commit: bool) -> None:
    host = os.environ.get("DB_HOST") or "localhost"
    if host not in LOCAL_HOSTS:
        raise click.ClickException(f"DB_HOST is {host!r}; this sets up only a local database ({sorted(LOCAL_HOSTS)}).")

    engine = create_engine(
        URL.create(
            "postgresql+psycopg2",
            username=os.environ["POSTGRES_USER"],
            password=os.environ["POSTGRES_PASSWORD"],
            host=host,
            port=int(os.environ.get("DB_PORT") or 5432),
            database=os.environ["DB_DATABASE_NAME"],
        ),
        poolclass=NullPool,
    )
    try:
        with engine.connect() as conn:
            setup(conn)
            for statement in adopt_master_owned_objects(conn):
                logger.info(statement)
            set_login_passwords(conn, os.environ["DB_PASSWORD"])
            if commit:
                conn.commit()
                logger.info("Committed.")
            else:
                conn.rollback()
                logger.info("Dry run; rolled back. Pass --commit to keep the changes.")
    finally:
        engine.dispose()


if __name__ == "__main__":
    setup_local_database()

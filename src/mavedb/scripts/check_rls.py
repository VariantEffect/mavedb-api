"""Check that row-level security can't be bypassed and is enforcing (#824). Only reads.

A deploy step: run it right after ``alembic upgrade head``, and stop the deploy if it exits non-zero. It
connects with the ``DB_*`` environment variables, and must log in as the api's role, because whether the
policies hide private rows can only be asked as the login they apply to::

    DB_USERNAME=mavedb_api ... python -m mavedb.scripts.check_rls

Prints each problem, naming the object. The api and the worker run the same checks when they start
(``mavedb.db.rls_checks``), but only alert.
"""

import logging

import asyncclick as click
from sqlalchemy import text
from sqlalchemy.orm import Session

from mavedb.db.rls import API_ROLE
from mavedb.db.rls_checks import rls_problems
from mavedb.scripts.environment import script_environment, with_database_session

logger = logging.getLogger(__name__)


@script_environment.command()
@with_database_session
def check_rls(db: Session) -> None:
    conn = db.connection()
    # The migrate login runs as the owner, so the role the checks would run as isn't always the one that logged in.
    login, role = conn.execute(text("SELECT session_user, current_user")).one()
    if role != API_ROLE:
        raise click.ClickException(f"Connected as {login}. Run this as {API_ROLE}.")

    problems = rls_problems(conn)
    for problem in problems:
        logger.error(problem)
    if problems:
        raise click.ClickException(f"{len(problems)} row-level security checks failed.")

    logger.info("Row-level security checks passed.")


if __name__ == "__main__":
    check_rls()

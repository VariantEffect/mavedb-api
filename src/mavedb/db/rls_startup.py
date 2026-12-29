"""Run the row-level security checks as the api or the worker starts, and alert on any problem (#824).

The checks are in ``mavedb.db.rls_checks``. This module is separate because alerting needs Slack, a server
extra, and the checks must import without it.
"""

import logging

from sqlalchemy import Engine

from mavedb.db.rls_checks import login_problems, rls_problems
from mavedb.lib.slack import send_slack_error, send_slack_message

logger = logging.getLogger(__name__)

# Slack cuts a message's text off at 3,000 characters.
_ALERT_MAX = 2500


def report_at_startup(process: str, engine: Engine, role: str) -> None:
    """Run the checks as ``process`` starts, and log and alert Slack on any problem. Never raises.

    The process starts either way, so a misfiring check can't take the api or the worker down; the deploy step
    is what stops a release. Checks that couldn't run alert too, since otherwise silence wouldn't mean sound.

    Args:
        process: What is starting, for the alert: ``api`` or ``worker``.
        engine: Connects as the process's own database login.
        role: The role that login should be.
    """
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

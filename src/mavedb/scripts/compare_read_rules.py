"""Compare the Python read rule with the row-level security policies, row by row (#835). Only reads.

Run it against a local restore of a production dump, with the policies migrated in and row-level security
enabled on the rule-carrying tables, before the Python read filters are deleted (#811)::

    DB_USERNAME=postgres DB_DATABASE=<restored copy> ... python -m mavedb.scripts.compare_read_rules

For every principal and every row of the rule-carrying tables, it asks whether the policy shows the row to the
api's role and whether ``has_permission`` admits it. A row the policy shows and Python drops is a policy gap:
it would leak once the filters are gone. A row Python admits and the policy hides is one the caller loses when
row-level security is enabled (#878). The principals are anonymous, and every user with no role active and then
with each role they hold, which covers every owner, contributor and collection member.

One difference is intended (#564): a user who owns or contributes to a score set may read its experiment and
experiment set, and one on an experiment may read its experiment set. It grants viewing only, upward only, and no
contributorship on the parent. Those rows count as expected, not as gaps; any other row the policy shows and
Python drops is still a gap.

Prints counts, and exits non-zero on any unexplained policy gap. ``--details`` writes the rows behind the counts, which name
private records and users: keep that file under ``local/``.
"""

import csv
import logging
from collections import Counter
from typing import Any, Iterator, Optional, Sequence

import asyncclick as click
from sqlalchemy import Connection, Engine, Select, select, text
from sqlalchemy.orm import Session, selectinload

from mavedb.db.principal import bind_principal
from mavedb.db.rls import API_ROLE
from mavedb.lib.permissions import Action, has_permission
from mavedb.lib.types.authentication import UserData
from mavedb.models.collection import Collection
from mavedb.models.experiment import Experiment
from mavedb.models.experiment_set import ExperimentSet
from mavedb.models.score_calibration import ScoreCalibration
from mavedb.models.score_set import ScoreSet
from mavedb.models.user import User
from mavedb.scripts.environment import script_environment, with_database_session

logger = logging.getLogger(__name__)

# Every Python read filter calls has_permission on one of these, and every other guarded table's policy
# delegates to one of theirs. Each is loaded with what its READ rule reads.
RULE_CARRYING: dict[str, Select[Any]] = {
    "scoresets": select(ScoreSet).options(selectinload(ScoreSet.contributors)),
    "experiments": select(Experiment).options(
        selectinload(Experiment.contributors),
        selectinload(Experiment.score_sets).selectinload(ScoreSet.contributors),
    ),
    "experiment_sets": select(ExperimentSet).options(
        selectinload(ExperimentSet.contributors),
        selectinload(ExperimentSet.experiments).selectinload(Experiment.contributors),
        selectinload(ExperimentSet.experiments).selectinload(Experiment.score_sets).selectinload(ScoreSet.contributors),
    ),
    "score_calibrations": select(ScoreCalibration).options(
        selectinload(ScoreCalibration.score_set).selectinload(ScoreSet.contributors)
    ),
    "collections": select(Collection).options(selectinload(Collection.user_associations)),
}

POLICY_GAP = "policy gap"
HIDDEN = "hidden by policy"
UPWARD = "expected (#564 upward visibility)"


def on_record(user: User, entity: ScoreSet | Experiment) -> bool:
    return entity.created_by_id == user.id or user.username in [c.orcid_id for c in entity.contributors]


def on_a_child(user: User, entity: Any) -> bool:
    """Whether the user owns or contributes to a score set under this experiment, or to an experiment or score
    set under this experiment set."""
    if isinstance(entity, Experiment):
        return any(on_record(user, score_set) for score_set in entity.score_sets)
    if isinstance(entity, ExperimentSet):
        return any(
            on_record(user, experiment) or any(on_record(user, score_set) for score_set in experiment.score_sets)
            for experiment in entity.experiments
        )
    return False


def principals(users: Sequence[User]) -> Iterator[tuple[str, Optional[UserData]]]:
    yield "anonymous", None
    for user in users:
        yield "user", UserData(user, [])
        for role in user.roles:
            yield f"user as {role.value}", UserData(user, [role])


def policy_ids(engine: Engine | Connection, user_data: Optional[UserData]) -> dict[str, set[int]]:
    """The ids of each rule-carrying table that the policies show the api's role, for this principal."""
    with Session(engine) as session:
        bind_principal(session, user_data)
        session.execute(text(f"SET LOCAL ROLE {API_ROLE}"))
        return {table: set(session.scalars(text(f"SELECT id FROM {table}"))) for table in RULE_CARRYING}


@script_environment.command()
@with_database_session
@click.option("--details", type=click.Path(dir_okay=False, writable=True), help="Write each difference to this TSV.")
def compare_read_rules(db: Session, details: Optional[str]) -> None:
    conn = db.connection()
    # RDS gives no role superuser, so this also keeps the script off staging and production.
    if not conn.execute(text("SELECT rolsuper FROM pg_roles WHERE rolname = current_user")).scalar_one():
        raise click.ClickException("Connect as a superuser of a local database.")

    unenforced = (
        conn.execute(
            text("SELECT relname FROM pg_class WHERE relname = ANY(:tables) AND NOT relrowsecurity"),
            {"tables": list(RULE_CARRYING)},
        )
        .scalars()
        .all()
    )
    # Without row-level security the api's role sees every row, so every private row would count as a gap.
    if unenforced:
        raise click.ClickException(f"Row-level security isn't enabled on {', '.join(sorted(unenforced))}.")

    rows = {table: db.scalars(query).unique().all() for table, query in RULE_CARRYING.items()}
    users = db.scalars(select(User).options(selectinload(User.role_objs)).order_by(User.id)).all()
    engine = db.get_bind()

    counts: Counter[tuple[str, str, str]] = Counter()
    differences: list[tuple[str, str, int, str, Optional[int]]] = []
    for kind, user_data in principals(users):
        shown = policy_ids(engine, user_data)
        for table, entities in rows.items():
            for entity in entities:
                admitted = has_permission(user_data, entity, Action.READ).permitted
                if admitted == (entity.id in shown[table]):
                    continue
                if admitted:
                    direction = HIDDEN
                elif user_data and on_a_child(user_data.user, entity):
                    direction = UPWARD
                else:
                    direction = POLICY_GAP
                counts[(table, kind, direction)] += 1
                differences.append((direction, table, entity.id, kind, user_data.user.id if user_data else None))

    checked = sum(len(entities) for entities in rows.values())
    logger.info(f"Compared {checked} rows for {len(users)} users, their roles and anonymous.")
    for (table, kind, direction), count in sorted(counts.items()):
        logger.info(f"{direction}: {table}, {kind}: {count}")

    if details:
        with open(details, "w", newline="") as file:
            writer = csv.writer(file, delimiter="\t")
            writer.writerow(["direction", "table", "row_id", "principal", "user_id"])
            writer.writerows(differences)

    gaps = sum(count for (_, _, direction), count in counts.items() if direction == POLICY_GAP)
    if gaps:
        raise click.ClickException(f"{gaps} unexplained policy gaps: rows a policy shows that Python drops.")
    logger.info("No unexplained policy gaps.")


if __name__ == "__main__":
    compare_read_rules()

"""The publication rules the database enforces on score sets, experiments and experiment sets (#893).

Row-level security hides private rows from the api, so Python can't check them. Each rejection here is asserted
on the database's own error and the constraint it names.
"""

from datetime import date
from typing import Optional

import pytest

pytest.importorskip("psycopg2")

from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from mavedb.models.experiment import Experiment
from mavedb.models.experiment_set import ExperimentSet
from mavedb.models.score_set import ScoreSet
from mavedb.models.user import User
from tests.helpers.constants import TEST_EXPERIMENT, TEST_EXPERIMENT_SET, TEST_LICENSE, TEST_SEQ_SCORESET, TEST_USER

pytestmark = pytest.mark.integration

PUBLISHED = date(2026, 1, 1)
PARENT_KEYS = {
    "scoresets": "fk_scoresets_public_experiment",
    "experiments": "fk_experiments_public_experiment_set",
}


def _visibility(public: bool) -> dict:
    return {"private": not public, "published_date": PUBLISHED if public else None}


def _rejected_by(session, constraint: str, statement: Optional[str] = None) -> None:
    """Run ``statement`` if given, commit, and assert the database refuses it for ``constraint``.

    A check constraint is refused when the statement runs, and a deferred foreign key at the commit.
    """
    with pytest.raises(IntegrityError) as refusal:
        if statement is not None:
            session.execute(text(statement))
        session.commit()
    session.rollback()
    assert refusal.value.orig.diag.constraint_name == constraint


@pytest.fixture
def add_tree(session, setup_lib_db):
    """Add an experiment set, an experiment and a score set to the session, each public or private as asked."""
    user = session.query(User).filter(User.username == TEST_USER["username"]).one()
    score_set_fields = {key: value for key, value in TEST_SEQ_SCORESET.items() if key != "target_genes"}

    def add(*, experiment_set: bool, experiment: bool, score_set: bool) -> ScoreSet:
        owned = {"created_by": user, "modified_by": user}
        set_row = ExperimentSet(**TEST_EXPERIMENT_SET, **_visibility(experiment_set), **owned)
        experiment_row = Experiment(**TEST_EXPERIMENT, **_visibility(experiment), **owned, experiment_set=set_row)
        score_set_row = ScoreSet(
            **score_set_fields,
            **_visibility(score_set),
            **owned,
            experiment=experiment_row,
            licence_id=TEST_LICENSE["id"],
        )
        session.add(score_set_row)
        return score_set_row

    return add


@pytest.mark.parametrize("table", ["scoresets", "experiments", "experiment_sets"])
@pytest.mark.parametrize(
    "change",
    ["published_date = '2026-01-01'", "private = false"],
    ids=["private_with_a_published_date", "public_without_a_published_date"],
)
def test_update_record_private_flag_disagrees_with_published_date_is_rejected(session, add_tree, table, change):
    add_tree(experiment_set=False, experiment=False, score_set=False)
    session.commit()

    _rejected_by(session, f"ck_{table}_private_until_published", f"UPDATE {table} SET {change}")


@pytest.mark.parametrize(
    "tree, child_table",
    [
        ({"experiment_set": True, "experiment": False, "score_set": True}, "scoresets"),
        ({"experiment_set": False, "experiment": True, "score_set": False}, "experiments"),
    ],
    ids=["score_set_under_private_experiment", "experiment_under_private_experiment_set"],
)
def test_insert_public_record_under_private_parent_is_rejected(session, add_tree, tree, child_table):
    add_tree(**tree)

    _rejected_by(session, PARENT_KEYS[child_table])
    assert session.scalar(text(f"SELECT count(*) FROM {child_table}")) == 0


@pytest.mark.parametrize(
    "parent_table, child_table",
    [("experiments", "scoresets"), ("experiment_sets", "experiments")],
    ids=["experiment_with_public_score_set", "experiment_set_with_public_experiment"],
)
def test_update_parent_made_private_with_public_child_is_rejected(session, add_tree, parent_table, child_table):
    add_tree(experiment_set=True, experiment=True, score_set=True)
    session.commit()

    _rejected_by(session, PARENT_KEYS[child_table], f"UPDATE {parent_table} SET private = true, published_date = NULL")
    assert session.scalar(text(f"SELECT count(*) FROM {parent_table} WHERE private")) == 0

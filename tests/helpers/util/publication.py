from datetime import date
from typing import Optional, Union

from sqlalchemy.orm import Session

from mavedb.models.experiment import Experiment
from mavedb.models.experiment_set import ExperimentSet
from mavedb.models.score_set import ScoreSet

Record = Union[ScoreSet, Experiment, ExperimentSet]


def _parent(record: Record) -> Optional[Record]:
    return getattr(record, "experiment", None) or getattr(record, "experiment_set", None)


def mark_published(db: Session, record: Record, published_date: Optional[date] = None) -> None:
    """Make a score set, experiment or experiment set public in place, with its parents, as publication does.

    For tests that need a public record without the publish route's new URNs and pipeline. The database refuses
    a public record with no published date, or one under a private parent (#893). Parents that already have a
    date keep it. Staged on the session; the caller commits.
    """
    published_date = published_date or record.published_date or date(2024, 1, 1)
    record.private = False
    record.published_date = published_date
    db.add(record)

    parent = _parent(record)
    while parent is not None:
        parent.private = False
        parent.published_date = parent.published_date or published_date
        parent = _parent(parent)

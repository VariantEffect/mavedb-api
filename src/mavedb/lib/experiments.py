import logging
from typing import Optional

from sqlalchemy import ColumnElement, and_, func, not_, or_
from sqlalchemy.orm import Session, load_only, selectinload
from sqlalchemy.orm.interfaces import ORMOption

from mavedb.lib.collections import readable_official_collections
from mavedb.lib.logging.context import logging_context, save_to_logging_context
from mavedb.lib.permissions.score_set import ScoreSetViewer
from mavedb.lib.publications import publication_author_name_contains
from mavedb.lib.score_sets import listable_score_sets
from mavedb.lib.types.authentication import UserData
from mavedb.models.contributor import Contributor
from mavedb.models.controlled_keyword import ControlledKeyword
from mavedb.models.experiment import Experiment
from mavedb.models.experiment_controlled_keyword import (
    ExperimentControlledKeywordAssociation,
)
from mavedb.models.experiment_publication_identifier import ExperimentPublicationIdentifierAssociation
from mavedb.models.publication_identifier import PublicationIdentifier
from mavedb.models.score_set import ScoreSet
from mavedb.models.user import User
from mavedb.view_models import experiment
from mavedb.view_models.search import ExperimentsSearch

logger = logging.getLogger(__name__)


def _score_set_visible_to(user: Optional[User]) -> ColumnElement[bool]:
    # Unlike score set READ, ignores admin and mapper roles; search has never widened results for them.
    if user is None:
        return ScoreSet.private.is_(False)

    return or_(
        ScoreSet.private.is_(False),
        ScoreSet.created_by_id == user.id,
        ScoreSet.contributors.any(Contributor.orcid_id == user.username),
    )


def _short_experiment_loader_options() -> list[ORMOption]:
    """Load everything ``short_experiment`` reads in batches, instead of several queries per experiment."""
    return [
        selectinload(Experiment.experiment_set),
        selectinload(Experiment.created_by),
        selectinload(Experiment.modified_by),
        selectinload(Experiment.contributors),
        selectinload(Experiment.doi_identifiers),
        selectinload(Experiment.raw_read_identifiers),
        selectinload(Experiment.keyword_objs).selectinload(ExperimentControlledKeywordAssociation.controlled_keyword),
        selectinload(Experiment.publication_identifier_associations).selectinload(
            ExperimentPublicationIdentifierAssociation.publication
        ),
        # Only what is_listable reads: the caller's access to each score set, and whether its replacement is published.
        selectinload(Experiment.score_sets).options(
            load_only(ScoreSet.urn, ScoreSet.private, ScoreSet.created_by_id, ScoreSet.experiment_id),
            selectinload(ScoreSet.contributors),
            selectinload(ScoreSet.superseding_score_set).load_only(ScoreSet.private, ScoreSet.published_date),
        ),
    ]


def search_experiments(
    db: Session, owner_or_contributor: Optional[User], search: ExperimentsSearch
) -> list[Experiment]:
    save_to_logging_context({"experiment_search_criteria": search.model_dump()})

    query = db.query(Experiment)
    # .filter(ScoreSet.private.is_(False))

    if owner_or_contributor is not None:
        query = query.filter(
            or_(
                Experiment.created_by_id == owner_or_contributor.id,
                Experiment.contributors.any(Contributor.orcid_id == owner_or_contributor.username),
            )
        )

    if search.published is not None:
        if search.published:
            query = query.filter(Experiment.published_date.isnot(None))
        else:
            query = query.filter(Experiment.published_date.is_(None))

    if search.text:
        lower_search_text = search.text.lower()
        query = query.filter(
            or_(
                Experiment.urn.icontains(lower_search_text),
                Experiment.title.icontains(lower_search_text),
                Experiment.short_description.icontains(lower_search_text),
                Experiment.abstract_text.icontains(lower_search_text),
                Experiment.publication_identifiers.any(
                    func.lower(PublicationIdentifier.identifier).icontains(lower_search_text)
                ),
                Experiment.publication_identifiers.any(
                    func.lower(PublicationIdentifier.abstract).icontains(lower_search_text)
                ),
                Experiment.publication_identifiers.any(
                    func.lower(PublicationIdentifier.title).icontains(lower_search_text)
                ),
                Experiment.publication_identifiers.any(
                    func.lower(PublicationIdentifier.publication_journal).icontains(lower_search_text)
                ),
                Experiment.publication_identifiers.any(publication_author_name_contains(lower_search_text)),
            )
        )

    if search.publication_identifiers:
        query = query.filter(
            Experiment.score_sets.any(
                and_(
                    _score_set_visible_to(owner_or_contributor),
                    ScoreSet.publication_identifiers.any(
                        PublicationIdentifier.identifier.in_(search.publication_identifiers)
                    ),
                )
            )
        )

    if search.authors:
        query = query.filter(
            Experiment.publication_identifiers.any(
                func.jsonb_path_query_array(PublicationIdentifier.authors, "$.name").op("?|")(search.authors)
            )
        )

    if search.databases:
        query = query.filter(
            Experiment.publication_identifiers.any(PublicationIdentifier.db_name.in_(search.databases))
        )

    if search.journals:
        query = query.filter(
            Experiment.publication_identifiers.any(PublicationIdentifier.publication_journal.in_(search.journals))
        )

    if search.keywords:
        query = query.filter(
            Experiment.keyword_objs.any(
                ExperimentControlledKeywordAssociation.controlled_keyword.has(
                    ControlledKeyword.label.in_(search.keywords)
                )
            )
        )

    if search.meta_analysis is not None:
        if not search.meta_analysis:
            query = query.filter(
                or_(
                    # Keep experiments without any score sets
                    not_(Experiment.score_sets.any()),
                    # Keep experiments where score sets exist but have no meta_analyzes_score_sets
                    Experiment.score_sets.any(not_(ScoreSet.meta_analyzes_score_sets.any())),
                )
            )
        else:
            query = query.filter(Experiment.score_sets.any(ScoreSet.meta_analyzes_score_sets.any()))

    items: list[Experiment] = (
        query.options(*_short_experiment_loader_options()).order_by(Experiment.urn, Experiment.title).all()
    )
    if not items:
        items = []

    save_to_logging_context({"matching_resources": len(items)})
    logger.debug(
        msg="Experiment search yielded {len(items)} matching resources.",
        extra=logging_context(),
    )

    return items


def _listed_score_set_urns(item: Experiment, user_data: Optional[UserData]) -> list[str]:
    listed_score_sets = listable_score_sets(item.score_sets, ScoreSetViewer(user_data))
    return sorted(score_set.urn for score_set in listed_score_sets if score_set.urn is not None)


def short_experiment(item: Experiment, user_data: Optional[UserData]) -> experiment.ShortExperiment:
    """
    Build an experiment search result, listing only the score sets the caller may read.

    Every route that returns a ``ShortExperiment`` must build it here; serializing the ORM experiment directly
    lists private score set URNs.
    """
    return experiment.ShortExperiment.model_validate(item).model_copy(
        update={"score_set_urns": _listed_score_set_urns(item, user_data)}
    )


def enrich_experiment_with_num_score_sets(
    item_update: Experiment, user_data: Optional[UserData]
) -> experiment.Experiment:
    """
    Validate and update the number of score set in experiment. Only the experiment's own score sets
    without a published replacement are counted: a replacement in another experiment is listed there instead.
    Data structure: experiment{score_set_urns, num_score_sets}

    Also narrows the experiment's official collections to what the caller may read. Every route that returns
    an ``Experiment`` view model must build it here; serializing the ORM experiment directly lists every
    score set URN and every collection, private ones included.
    """
    score_set_urns = _listed_score_set_urns(item_update, user_data)

    updated_experiment = experiment.Experiment.model_validate(item_update).copy(
        update={
            "num_score_sets": len(score_set_urns),
            "score_set_urns": score_set_urns,
            "official_collections": readable_official_collections(user_data, item_update.official_collections),
        }
    )
    return updated_experiment

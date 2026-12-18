"""Allele-graph queries over the deduplicated allele model.

These traverse the ``MappingRecordAllele`` link graph rather than any external identifier, because an
allele's cross-layer equivalence (its genomic / coding / protein representations) is established by the
mapping + reverse-translation process and materialized as co-membership in a ``MappingRecord``'s allele
set. No single identifier spans the layers: ClinGen's canonical allele id (CAID) covers only the
nucleotide layers, the protein allele carries a distinct PA, so the link graph is the only thing that
ties all three together.
"""

from collections.abc import Callable, Collection, Iterator, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Optional, TypeVar

from sqlalchemy import and_, exists, select, update
from sqlalchemy.orm import Session, joinedload

from mavedb.lib.permissions import Action, has_permission
from mavedb.lib.types.authentication import UserData
from mavedb.lib.utils import batched
from mavedb.models.allele import Allele
from mavedb.models.mapping_record import MappingRecord
from mavedb.models.mapping_record_allele import MappingRecordAllele
from mavedb.models.score_set import ScoreSet
from mavedb.models.variant import Variant

# How many variants a whole-set builder loads per round of batched queries. Bounds both the size of each
# query's IN list (a variant's record links can fan out to dozens of reverse-translation members) and the
# number of ORM rows held at once.
VARIANT_CHUNK_SIZE = 500

FIRST_PUBLISHED_AT_GRACE = timedelta(days=1)
"""How long after a score set is published its alleles may wait for the publish pipeline to mark them."""

VariantT = TypeVar("VariantT")
InputsT = TypeVar("InputsT")


@dataclass(frozen=True)
class LiveRecordLinks:
    """A variant's live (or as-of) ``MappingRecord``, that record's live ``MappingRecordAllele`` links (each with
    its ``allele`` and projection ``group`` eagerly loaded)."""

    record: MappingRecord
    links: list[MappingRecordAllele]


def readable_score_set_ids_by_allele(
    db: Session, user_data: Optional[UserData], allele_ids: Collection[int]
) -> dict[int, set[int]]:
    """Map each of ``allele_ids`` to the ids of the score sets linking it that the caller may read.

    Every allele exists because some score set's mapping produced it, so these are the score sets through
    which the caller may see it. An allele with no readable score set is omitted. Links are considered
    regardless of valid time: a retired link still records why the allele was created.
    """
    if not allele_ids:
        return {}

    links = db.execute(
        select(MappingRecordAllele.allele_id, MappingRecordAllele.score_set_id)
        .where(MappingRecordAllele.allele_id.in_(allele_ids))
        .distinct()
    ).all()
    score_sets = db.scalars(select(ScoreSet).where(ScoreSet.id.in_({score_set_id for _, score_set_id in links}))).all()
    readable = {score_set.id for score_set in score_sets if has_permission(user_data, score_set, Action.READ).permitted}

    by_allele: dict[int, set[int]] = {}
    for allele_id, score_set_id in links:
        if score_set_id in readable:
            by_allele.setdefault(allele_id, set()).add(score_set_id)

    return by_allele


def with_chunk_inputs(
    variants: Sequence[VariantT], load: Callable[[Sequence[VariantT]], InputsT]
) -> Iterator[tuple[VariantT, InputsT]]:
    """Pair each variant with the inputs ``load`` builds for its chunk, one :data:`VARIANT_CHUNK_SIZE` chunk at
    a time, so a whole-set builder runs a fixed number of queries per chunk rather than per variant."""
    for chunk in batched(variants, VARIANT_CHUNK_SIZE):
        inputs = load(chunk)
        for variant in chunk:
            yield variant, inputs


def get_live_record_allele_links(
    db: Session, variant_ids: Collection[int], *, as_of: Optional[datetime] = None
) -> dict[int, LiveRecordLinks]:
    """Return each variant's live ``MappingRecord`` and its live allele links, keyed by variant id.

    Two queries whatever the number of variants, so whole-set builders load a chunk of variants at a time
    rather than one variant per round trip. A variant with no live record is absent from the result.

    This is **record-scoped**, deliberately unlike :func:`get_allele_translations`: it stays within each
    variant's own mapping record rather than taking the cross-record union an anchor allele can belong to.
    That scope is what the per-variant Cat-VRS transit needs — the variant's measured (authoritative)
    allele as the defining representation and exactly its co-linked members, not the equivalence class
    assembled from every record that happens to share a deduplicated allele.

    Temporal: defaults to the currently-live records and links (``valid_to IS NULL``). ``as_of`` applies
    the same half-open predicate to both, so each set is evaluated at one instant.
    """
    if not variant_ids:
        return {}

    records = db.scalars(
        select(MappingRecord).where(MappingRecord.variant_id.in_(variant_ids)).where(MappingRecord.live_at(as_of))
    ).all()
    if not records:
        return {}

    links_by_record: dict[int, list[MappingRecordAllele]] = {record.id: [] for record in records}
    for link in db.scalars(
        select(MappingRecordAllele)
        .where(MappingRecordAllele.mapping_record_id.in_(links_by_record))
        .where(MappingRecordAllele.live_at(as_of))
        .options(joinedload(MappingRecordAllele.allele), joinedload(MappingRecordAllele.group))
    ):
        links_by_record[link.mapping_record_id].append(link)

    return {record.variant_id: LiveRecordLinks(record, links_by_record[record.id]) for record in records}


def find_variants_by_vrs_identifier(
    db: Session, identifier: str, *, as_of: Optional[datetime] = None
) -> list[tuple[Variant, Optional[Allele]]]:
    """Resolve a GA4GH VRS identifier to the variants it identifies, before or after mapping.

    Matches ``identifier`` against both sides of a mapping:

    * a deduplicated allele's ``vrs_digest`` (the reference-level, post-mapped variation), walking
      ``Allele → MappingRecordAllele → MappingRecord → Variant``. Alleles are shared across variants and
      score sets, so one identifier can resolve to several variants; each is paired with the matched allele.
    * a mapping record's ``vrs_digest`` (the pre-mapped variation on the submitted target sequence). Each
      such variant is paired with its measured (authoritative) allele, or ``None`` when it did not map.

    The live link + record set (``valid_to IS NULL`` / ``as_of``) is used to filter results. Returns distinct
    ``(variant, allele)`` pairs ordered by score set, then variant number, then allele. Include an ``as_of``
    timestamp to reconstruct the set as it stood at a past instant.
    """
    post_mapped = (
        select(Variant, Allele)
        .select_from(Allele)
        .join(MappingRecordAllele, MappingRecordAllele.allele_id == Allele.id)
        .join(MappingRecord, MappingRecord.id == MappingRecordAllele.mapping_record_id)
        .join(Variant, Variant.id == MappingRecord.variant_id)
        .where(Allele.vrs_digest == identifier)
        .where(MappingRecordAllele.live_at(as_of))
        .where(MappingRecord.live_at(as_of))
        # Callers check read permission on each match's score set; load them here rather than one per match.
        .options(joinedload(Variant.score_set))
    )
    pre_mapped = (
        select(Variant, Allele)
        .select_from(MappingRecord)
        .join(Variant, Variant.id == MappingRecord.variant_id)
        .outerjoin(
            MappingRecordAllele,
            and_(
                MappingRecordAllele.mapping_record_id == MappingRecord.id,
                MappingRecordAllele.is_authoritative,
                MappingRecordAllele.live_at(as_of),
            ),
        )
        .outerjoin(Allele, Allele.id == MappingRecordAllele.allele_id)
        .where(MappingRecord.vrs_digest == identifier)
        .where(MappingRecord.live_at(as_of))
        .options(joinedload(Variant.score_set))
    )

    # An accession-based target's pre- and post-mapped variations can be the same, so both queries may
    # return a pair.
    matches: dict[tuple[int, Optional[int]], tuple[Variant, Optional[Allele]]] = {}
    for stmt in (post_mapped, pre_mapped):
        for variant, allele in db.execute(stmt).unique().tuples():
            matches.setdefault((variant.id, allele.id if allele is not None else None), (variant, allele))
    return sorted(
        matches.values(),
        key=lambda match: (
            match[0].score_set_id,
            match[0].variant_number or 0,
            match[0].id,
            match[1].id if match[1] is not None else 0,
        ),
    )


def get_allele_translations(
    db: Session,
    allele_id: int,
    *,
    as_of: Optional[datetime] = None,
    score_set_ids: Optional[Collection[int]] = None,
) -> list[Allele]:
    """Return the cross-layer equivalence set of ``allele_id``: every allele co-linked to a
    ``MappingRecord`` that links it (the anchor allele itself included), spanning the genomic, coding,
    and protein layers.

    The relation is co-membership in a record's allele set, not a shared identifier — see the module
    docstring. Because alleles are deduplicated by ``vrs_digest`` and shared across variants/score sets,
    the anchor may belong to several ``MappingRecord``s; the result is the union of their allele sets
    (normally the same biological equivalence class). Scope by record or score set upstream if a single
    context is required.

    Temporal: by default returns the currently-live set (``valid_to IS NULL``). Pass ``as_of`` to
    reconstruct the set as it stood at a past instant — both the anchor hop and the fan-out hop apply
    the same half-open ``[valid_from, valid_to)`` predicate, so the whole set is evaluated at one
    instant. The retire-cascade invariant (a live link implies a live record) holds under ``as_of`` too,
    so filtering the links alone is sufficient.

    ``score_set_ids``, when given, restricts the union to records of those score sets (e.g. the ones the
    caller may read). Only the anchor hop needs the filter: every link of a record shares its score set.
    """
    record_query = (
        select(MappingRecordAllele.mapping_record_id)
        .where(MappingRecordAllele.allele_id == allele_id)
        .where(MappingRecordAllele.live_at(as_of))
    )
    if score_set_ids is not None:
        record_query = record_query.where(MappingRecordAllele.score_set_id.in_(score_set_ids))

    record_ids = db.scalars(record_query).all()
    if not record_ids:
        return []

    return list(
        db.scalars(
            select(Allele)
            .join(MappingRecordAllele, MappingRecordAllele.allele_id == Allele.id)
            .where(MappingRecordAllele.mapping_record_id.in_(record_ids))
            .where(MappingRecordAllele.live_at(as_of))
            .distinct()
        ).all()
    )


def mark_score_set_alleles_published(db: Session, score_set_id: int) -> int:
    """Set ``first_published_at`` on the alleles a public score set links that don't have it, and return how many.

    Does nothing for a private score set: a set date shows the allele to everyone. The publish pipeline calls this
    after the request, because rewriting the rows takes minutes for the largest score sets (#1071).
    """
    result = db.execute(
        update(Allele)
        .where(
            Allele.id == MappingRecordAllele.allele_id,
            MappingRecordAllele.score_set_id == ScoreSet.id,
            ScoreSet.id == score_set_id,
            ScoreSet.private.is_(False),
            Allele.first_published_at.is_(None),
        )
        # Setting updated_at to itself stops onupdate bumping it: first_published_at is derived visibility, not
        # allele content.
        .values(first_published_at=ScoreSet.published_date, updated_at=Allele.updated_at)
        .execution_options(synchronize_session=False)
    )
    return result.rowcount  # type: ignore[attr-defined]


def first_published_at_drift(db: Session) -> list[int]:
    """Return the ids of alleles whose ``first_published_at`` disagrees with their links (#809).

    The column should be set exactly when a public score set links the allele, retired links included. The RLS
    policy shows a set allele to everyone, so one set too early would disclose an allele only private score sets
    produced. A trigger and the publish pipeline maintain it; this recomputes it from the links to check them.

    An allele only a just-published score set links may still be waiting for the pipeline, so it isn't reported
    until ``FIRST_PUBLISHED_AT_GRACE`` has passed.
    """
    linked_from_public = (
        select(1)
        .select_from(MappingRecordAllele)
        .join(ScoreSet, ScoreSet.id == MappingRecordAllele.score_set_id)
        .where(MappingRecordAllele.allele_id == Allele.id, ScoreSet.private.is_(False))
    )
    overdue = linked_from_public.where(ScoreSet.published_date < date.today() - FIRST_PUBLISHED_AT_GRACE)
    return list(
        db.scalars(
            select(Allele.id)
            .where(
                (Allele.first_published_at.is_not(None) & ~exists(linked_from_public))
                | (Allele.first_published_at.is_(None) & exists(overdue))
            )
            .order_by(Allele.id)
        )
    )

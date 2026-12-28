"""
Backfill the minted pre-mapped VRS of variants uploaded before minting existed.

Usage:
```
python3 -m mavedb.scripts.backfill_pre_mapped_vrs migrate [SCOPE] [--commit] [--force] [--batch-size N]
python3 -m mavedb.scripts.backfill_pre_mapped_vrs verify [SCOPE]
python3 -m mavedb.scripts.backfill_pre_mapped_vrs rollback [SCOPE] [--commit]
```

SCOPE is any of `--score-set URN` (repeatable), `--collection URN` and `--translated-since YYYY-MM-DD`,
which intersect; the options are the ones in `mavedb.scripts.audit_scope`. Unscoped, each command covers
the whole database.

The variant creation job mints a pre-mapped VRS for every new upload (#870). `migrate` does the same for
variants that predate it, driving the same `mint_variant` and recording the same `pre_mapped_vrs`
annotation status, so an old variant ends up indistinguishable from a freshly uploaded one apart from
the `{"source": "backfill"}` tag on its status. No minting logic lives here: this is batching, memoization
and status writes around the #868/#869/#870 library.

`verify` is the full-corpus correctness check those three issues are measured by. It reports how often the
minted digest reproduces the mapper's `MappingRecord.vrs_digest`, split by the things that explain a
legitimate mismatch — the record's own QC flags, whether the record's stored digest even matches its own
content, single allele versus multi-variant, and whether the mapper assayed the variant at the level it
was submitted at. A mismatch left over once all four are accounted for is a minting bug, so those URNs are
listed. Mismatches are otherwise expected: dcd-mapping pins `ga4gh.vrs==2.0.0-a6` against this codebase's
`2.4.0a6`, it writes multi-variants as `Haplotype` where minting writes `CisPhasedBlock`, some stored
mapper digests disagree with their own content (what `audit_allele_identifiers audit-pre-mapped` measures),
and a sequence target whose genome alignment failed is mapped at the protein layer while minting uses
`hgvs_nt`.

This is a script rather than an Alembic revision because it runs for a long time against production and
needs cdot and SeqRepo.

`migrate` and `rollback` are dry runs unless `--commit` is given. `verify` is read-only.
"""

import logging
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Optional, Sequence

import asyncclick as click
from sqlalchemy import and_, delete, func, or_, select, update
from sqlalchemy.orm import Session

from mavedb.data_providers.services import cdot_rest, seqrepo_data_proxy
from mavedb.lib.annotation_status_manager import AnnotationStatusManager
from mavedb.lib.pre_mapped_vrs import (
    SUBMITTED_LEVEL_BY_TYPE,
    MintFailure,
    MintResult,
    classify_mint_outcome,
    mint_variant,
    minted_columns,
    submitted_level,
)
from mavedb.models.annotation_status import AnnotationStatus
from mavedb.models.enums.annotation_type import AnnotationType
from mavedb.models.enums.disposition import Disposition
from mavedb.models.enums.event_reason import EventReason
from mavedb.models.enums.sequence_level import SequenceLevel
from mavedb.models.enums.submitted_level import SubmittedLevel
from mavedb.models.mapping_record import MappingRecord
from mavedb.models.target_gene import TargetGene
from mavedb.models.variant import Variant
from mavedb.scripts.audit_allele_identifiers import recomputed_identifier
from mavedb.scripts.audit_scope import resolve_scope, scope_options
from mavedb.scripts.environment import DatabaseSessionAction, script_environment, with_database_session

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

# Tags this run's statuses so `rollback` can tell them from the ones the upload path writes.
BACKFILL_SOURCE = "backfill"

DEFAULT_BATCH_SIZE = 1000

# verify streams its comparisons; buffering a production-sized result set exhausts memory.
STREAM_BATCH_SIZE = 5000

# An HGVS string carrying a coordinate-type letter submitted_level() maps, either bare ("c.1A>G") or
# behind an accession or target label ("NM_000546.6:c.215C>G"). Built from that function's own table so
# the two can't drift.
LEVELLED_HGVS_PATTERN = f"(^|:)[{''.join(sorted(SUBMITTED_LEVEL_BY_TYPE))}]\\."

# Split buckets, named so the report and the suspect filter can't drift apart.
CLEAN = "clean"
AGREE = "agree"
DISAGREE = "disagree"
UNKNOWN = "unknown"
SINGLE_ALLELE = "Allele"


# ---------------------------------------------------------------------------
# Targets
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class TargetAccessionSnapshot:
    accession: Optional[str]


@dataclass(frozen=True)
class TargetSequenceSnapshot:
    sequence: Optional[str]
    sequence_type: Optional[str]


@dataclass(frozen=True)
class TargetSnapshot:
    """What ``mint_variant`` reads off a target gene, detached from the session.

    A snapshot rather than the ORM instance because the run commits after every batch, which expires
    every loaded instance: caching the rows themselves would re-SELECT a score set's targets on the
    first variant of each batch rather than once for the run.
    """

    name: Optional[str]
    target_accession: Optional[TargetAccessionSnapshot]
    target_sequence: Optional[TargetSequenceSnapshot]


def load_targets(db: Session, score_set_id: int) -> list[TargetSnapshot]:
    """Snapshot one score set's target genes."""
    genes = db.scalars(select(TargetGene).where(TargetGene.score_set_id == score_set_id)).all()
    return [
        TargetSnapshot(
            name=gene.name,
            target_accession=(
                TargetAccessionSnapshot(gene.target_accession.accession) if gene.target_accession else None
            ),
            target_sequence=(
                TargetSequenceSnapshot(gene.target_sequence.sequence, gene.target_sequence.sequence_type)
                if gene.target_sequence
                else None
            ),
        )
        for gene in genes
    ]


# ---------------------------------------------------------------------------
# migrate
# ---------------------------------------------------------------------------


@dataclass
class MintedVariant:
    """One variant's backfill outcome: the columns to write and the status that records them."""

    values: dict[str, Any]
    disposition: Disposition
    reason: EventReason
    source_version: Optional[str]
    metadata: dict[str, Any]

    @property
    def label(self) -> str:
        return f"{self.disposition.value} / {self.reason.value}"

    @property
    def minted(self) -> bool:
        return "pre_mapped_vrs_digest" in self.values


def mint_row(
    hgvs_nt: Optional[str],
    hgvs_pro: Optional[str],
    targets: Sequence[Any],
    *,
    hdp: Any,
    data_proxy: Any,
    seqrepo: Any,
    urn: Optional[str] = None,
) -> MintedVariant:
    """Mint one stored variant and describe what to write for it.

    ``submitted_level`` is written whether or not minting succeeds — it records what was submitted, not
    what minting produced. Never raises: ``mint_variant`` already returns its failures, and anything
    raised around it (an unreadable target, a column that won't serialize) becomes the same ``failed`` /
    ``mint_error`` status, so one bad variant can't take its batch down with it.
    """
    metadata: dict[str, Any] = {"source": BACKFILL_SOURCE}
    try:
        values: dict[str, Any] = {"submitted_level": submitted_level(hgvs_nt, hgvs_pro)}
        outcome = mint_variant(hgvs_nt, hgvs_pro, targets, hdp=hdp, data_proxy=data_proxy, seqrepo=seqrepo)
        if isinstance(outcome, MintResult):
            values.update(minted_columns(outcome))

        disposition, reason = classify_mint_outcome(hgvs_nt, hgvs_pro, outcome)
        if isinstance(outcome, MintFailure):
            metadata["error_message"] = str(outcome.error)

        return MintedVariant(
            values=values,
            disposition=disposition,
            reason=reason,
            source_version=outcome.vrs_version if isinstance(outcome, MintResult) else None,
            metadata=metadata,
        )
    except Exception as e:
        logger.warning("Could not mint variant %s: %s", urn, e, exc_info=True)
        metadata["error_message"] = str(e)
        return MintedVariant(
            values={},
            disposition=Disposition.FAILED,
            reason=EventReason.MINT_ERROR,
            source_version=None,
            metadata=metadata,
        )


def pending_variants(score_set_ids: Optional[Sequence[int]], force: bool):
    """The variants a ``migrate`` run covers, as ``(id, urn, score_set_id, hgvs_nt, hgvs_pro)`` rows.

    Columns rather than whole entities: a production run streams millions of rows, and writing through
    Core keeps ``Variant.modification_date``'s ``onupdate`` from restamping every variant the run touches.

    Without ``--force`` this is variants with no live ``pre_mapped_vrs`` status, plus any whose
    ``submitted_level`` is still null despite having an HGVS to read one from, which is how a variant
    written before that column existed looks.

    ``annotation_status`` supersedes rather than appends (#973), so "a run already reached this variant"
    is "a live row exists", not "any row exists": a retired row means the variant was reached and its
    outcome has since changed, and it is the live row that says where it stands now. Either kind counts,
    so the check is for a live row of either ``StatusKind`` — a variant whose last check failed has a live
    failure row and no live outcome, and must not be re-minted silently on every run.

    "An HGVS to read one from" is narrower than "an HGVS": a legacy ``_wt`` placeholder, or an ``o.``
    circular-genomic prefix no ``SubmittedLevel`` names, leaves the column null no matter how often it is
    minted. Matching those on ``submitted_level IS NULL`` alone would re-examine them, and write another
    status, on every run.
    """
    query = select(Variant.id, Variant.urn, Variant.score_set_id, Variant.hgvs_nt, Variant.hgvs_pro)
    if score_set_ids is not None:
        query = query.where(Variant.score_set_id.in_(score_set_ids))

    if not force:
        already_attempted = (
            select(AnnotationStatus.id)
            .where(
                AnnotationStatus.variant_id == Variant.id,
                AnnotationStatus.annotation_type == AnnotationType.PRE_MAPPED_VRS.value,
                AnnotationStatus.current,
            )
            .exists()
        )
        # submitted_level() reads hgvs_nt when it is set and hgvs_pro otherwise, so coalesce picks the
        # same column, and the pattern the same prefixes.
        missing_level = and_(
            Variant.submitted_level.is_(None),
            func.coalesce(Variant.hgvs_nt, Variant.hgvs_pro).op("~")(LEVELLED_HGVS_PATTERN),
        )
        query = query.where(or_(~already_attempted, missing_level))

    return query


def backfill(
    db: Session,
    score_set_ids: Optional[Sequence[int]],
    *,
    hdp: Any,
    data_proxy: Any,
    seqrepo: Any,
    batch_size: int = DEFAULT_BATCH_SIZE,
    force: bool = False,
    commit_each: bool = False,
) -> Counter[str]:
    """Mint and record every pending variant, in batches by id. Returns counts by outcome label.

    Batches are keyset-paginated on ``Variant.id`` so committing a batch — which removes its variants
    from the pending predicate — cannot make the next page skip rows. ``commit_each`` commits after each
    batch, so an interrupted run keeps the batches it finished; without it nothing is committed and the
    caller's rollback discards the lot.
    """
    targets_by_score_set: dict[int, list[TargetSnapshot]] = {}
    counts: Counter[str] = Counter()
    statuses = AnnotationStatusManager(db, job_run_id=None)
    last_id = 0

    while True:
        batch = db.execute(
            pending_variants(score_set_ids, force).where(Variant.id > last_id).order_by(Variant.id).limit(batch_size)
        ).all()
        if not batch:
            break
        last_id = batch[-1].id

        for row in batch:
            if row.score_set_id not in targets_by_score_set:
                targets_by_score_set[row.score_set_id] = load_targets(db, row.score_set_id)

            minted = mint_row(
                row.hgvs_nt,
                row.hgvs_pro,
                targets_by_score_set[row.score_set_id],
                hdp=hdp,
                data_proxy=data_proxy,
                seqrepo=seqrepo,
                urn=row.urn,
            )

            if minted.values:
                # Setting modification_date to itself keeps its onupdate from stamping every variant the
                # backfill touches as modified today.
                db.execute(
                    update(Variant)
                    .where(Variant.id == row.id)
                    .values(**minted.values, modification_date=Variant.modification_date)
                )

            statuses.report(
                AnnotationType.PRE_MAPPED_VRS,
                variant_id=row.id,
                disposition=minted.disposition,
                reason=minted.reason.value,
                source_version=minted.source_version,
                metadata=minted.metadata,
            )
            counts[minted.label] += 1
            counts["examined"] += 1
            if minted.minted:
                counts["minted"] += 1

        statuses.flush()
        if commit_each:
            db.commit()
        else:
            db.flush()

        logger.info("Processed %d variant(s) through id %d.", counts["examined"], last_id)

    return counts


@script_environment.command()
@scope_options
@click.option("--batch-size", type=int, default=DEFAULT_BATCH_SIZE, show_default=True, help="Variants per batch.")
@click.option("--force", is_flag=True, help="Re-mint variants that already have a live pre_mapped_vrs status.")
@with_database_session(pass_action=True)
def migrate(
    db: Session,
    action: DatabaseSessionAction,
    urns: tuple[str, ...],
    collection: Optional[str],
    translated_since: Optional[datetime],
    batch_size: int,
    force: bool,
) -> None:
    """Mint the pre-mapped VRS of variants that predate minting, one status per variant attempted."""
    score_set_ids = resolve_scope(db, urns, collection, translated_since)
    counts = backfill(
        db,
        score_set_ids,
        hdp=cdot_rest(),
        data_proxy=(data_proxy := seqrepo_data_proxy()),
        seqrepo=getattr(data_proxy, "sr", None),
        batch_size=batch_size,
        force=force,
        commit_each=action is DatabaseSessionAction.COMMIT,
    )

    logger.info("%8d  examined", counts.pop("examined", 0))
    logger.info("%8d  minted", counts.pop("minted", 0))
    for label, count in counts.most_common():
        logger.info("%8d  %s", count, label)


# ---------------------------------------------------------------------------
# verify
# ---------------------------------------------------------------------------


@dataclass
class Tally:
    """Minted digests that reproduce the mapper's, out of those compared."""

    matched: int = 0
    total: int = 0

    @property
    def pct(self) -> float:
        return 100.0 * self.matched / self.total if self.total else 0.0


@dataclass(frozen=True)
class Comparison:
    """How one variant's minted digest compares with its live mapping record's, and why."""

    matched: bool
    flags: str
    self_consistent: bool
    variation_type: str
    levels: str

    @property
    def is_suspect(self) -> bool:
        """A mismatch with no known benign explanation left — a minting bug to investigate.

        Every benign cause has to be ruled out: the mapper's alignment is unflagged, its stored digest
        agrees with its own content, both sides are a single allele (so this is not Haplotype versus
        CisPhasedBlock), and it was assayed at the level it was submitted at.
        """
        return (
            not self.matched
            and self.flags == CLEAN
            and self.self_consistent
            and self.variation_type == SINGLE_ALLELE
            and self.levels == AGREE
        )


def flag_bucket(near_gap: Optional[bool], at_mismatched_locus: Optional[bool]) -> str:
    """The mapping record's QC flags as one bucket name. Null reads as unset, which is how an older
    record with no QC recorded looks."""
    flags = [
        name
        for name, value in (("near_gap", near_gap), ("at_mismatched_locus", at_mismatched_locus))
        if value  # noqa: SIM110 -- truthiness is deliberate: null is "not flagged"
    ]
    return "+".join(flags) if flags else CLEAN


def level_bucket(submitted: Optional[SubmittedLevel], assay: Optional[SequenceLevel]) -> str:
    """Whether the level a variant was submitted at is the one the mapper assayed it at.

    The mapper's protein layer agrees with ``protein``; its nucleotide layers (genomic, cdna) agree with
    every nucleotide submitted level, since neither side distinguishes coding from noncoding the same way.
    """
    if submitted is None or assay is None:
        return UNKNOWN

    submitted_is_protein = submitted is SubmittedLevel.protein
    assay_is_protein = assay in SequenceLevel.protein_levels()
    return AGREE if submitted_is_protein == assay_is_protein else DISAGREE


def compare(
    submitted: Optional[SubmittedLevel],
    minted_digest: str,
    minted_vrs: Optional[dict[str, Any]],
    record_digest: Optional[str],
    record_pre_mapped: Optional[dict[str, Any]],
    assay: Optional[SequenceLevel],
    near_gap: Optional[bool],
    at_mismatched_locus: Optional[bool],
) -> Comparison:
    """Compare one minted digest with its live mapping record's, bucketed by every benign cause.

    A record with no ``pre_mapped`` body cannot be shown to agree with its own digest, so it reads as not
    self-consistent — which keeps it out of the suspect list rather than into it.
    """
    return Comparison(
        matched=minted_digest == record_digest,
        flags=flag_bucket(near_gap, at_mismatched_locus),
        self_consistent=(
            record_pre_mapped is not None
            and record_digest is not None
            and recomputed_identifier(record_pre_mapped) == record_digest
        ),
        variation_type=(minted_vrs or {}).get("type", UNKNOWN),
        levels=level_bucket(submitted, assay),
    )


@dataclass
class VerifyReport:
    """What a ``verify`` run found, as data so callers (and tests) don't parse the log."""

    in_scope: int = 0
    minted: int = 0
    statuses: Counter[str] = field(default_factory=Counter)
    compared: int = 0
    matched: int = 0
    splits: dict[str, dict[str, Tally]] = field(default_factory=dict)
    level_disagreements: int = 0
    suspect_urns: list[str] = field(default_factory=list)
    unreproduced_mapper_digests: int = 0

    def record(self, comparison: Comparison, urn: Optional[str]) -> None:
        self.compared += 1
        if comparison.matched:
            self.matched += 1
        if comparison.is_suspect and urn is not None:
            self.suspect_urns.append(urn)

        for dimension, bucket in (
            ("mapping QC flags", comparison.flags),
            ("record self-consistent", str(comparison.self_consistent).lower()),
            ("variation type", comparison.variation_type),
            ("submitted level vs assay level", comparison.levels),
        ):
            tally = self.splits.setdefault(dimension, {}).setdefault(bucket, Tally())
            tally.total += 1
            tally.matched += comparison.matched


def _scoped(query, score_set_ids: Optional[Sequence[int]], column):
    return query if score_set_ids is None else query.where(column.in_(score_set_ids))


def collect_verification(db: Session, score_set_ids: Optional[Sequence[int]]) -> VerifyReport:
    """Measure the backfill against the mapper's pre-mapped digests."""
    report = VerifyReport()

    report.in_scope = (
        db.scalar(_scoped(select(func.count()).select_from(Variant), score_set_ids, Variant.score_set_id)) or 0
    )
    report.minted = (
        db.scalar(
            _scoped(select(func.count()).select_from(Variant), score_set_ids, Variant.score_set_id).where(
                Variant.pre_mapped_vrs_digest.isnot(None)
            )
        )
        or 0
    )

    # Live rows, not the paired view: a key can hold a live outcome and a live failure at once (#973), and
    # both belong in the tally. disposition already separates them, since failed is exactly the failure slot.
    status_rows = db.execute(
        _scoped(
            select(
                AnnotationStatus.disposition,
                AnnotationStatus.reason,
                func.count(),
            )
            .join(Variant, Variant.id == AnnotationStatus.variant_id)
            .where(
                AnnotationStatus.annotation_type == AnnotationType.PRE_MAPPED_VRS.value,
                AnnotationStatus.current,
            ),
            score_set_ids,
            Variant.score_set_id,
        ).group_by(AnnotationStatus.disposition, AnnotationStatus.reason)
    ).all()
    for disposition, reason, count in status_rows:
        report.statuses[f"{disposition} / {reason}"] += count

    comparisons = _scoped(
        select(
            Variant.urn,
            Variant.submitted_level,
            Variant.pre_mapped_vrs_digest,
            Variant.pre_mapped_vrs,
            MappingRecord.vrs_digest,
            MappingRecord.pre_mapped,
            MappingRecord.assay_level,
            MappingRecord.near_gap,
            MappingRecord.at_mismatched_locus,
        )
        .join(MappingRecord, MappingRecord.variant_id == Variant.id)
        .where(MappingRecord.current.is_(True), Variant.pre_mapped_vrs_digest.isnot(None)),
        score_set_ids,
        Variant.score_set_id,
    ).order_by(Variant.id)

    for row in db.execute(comparisons.execution_options(yield_per=STREAM_BATCH_SIZE)):
        report.record(
            compare(
                submitted=row.submitted_level,
                minted_digest=row.pre_mapped_vrs_digest,
                minted_vrs=row.pre_mapped_vrs,
                record_digest=row.vrs_digest,
                record_pre_mapped=row.pre_mapped,
                assay=row.assay_level,
                near_gap=row.near_gap,
                at_mismatched_locus=row.at_mismatched_locus,
            ),
            row.urn,
        )

    # Counted over every variant with a live record, not just the minted ones: whether the level a
    # variant was submitted at is the one the mapper assayed it at is what decides whether #872 changes
    # its targetHgvs, and that holds whether or not minting happened to succeed.
    for submitted, assay in db.execute(
        _scoped(
            select(Variant.submitted_level, MappingRecord.assay_level)
            .join(MappingRecord, MappingRecord.variant_id == Variant.id)
            .where(MappingRecord.current.is_(True)),
            score_set_ids,
            Variant.score_set_id,
        ).execution_options(yield_per=STREAM_BATCH_SIZE)
    ):
        if level_bucket(submitted, assay) == DISAGREE:
            report.level_disagreements += 1

    minted_digests = set(
        db.scalars(
            _scoped(
                select(Variant.pre_mapped_vrs_digest).where(Variant.pre_mapped_vrs_digest.isnot(None)),
                score_set_ids,
                Variant.score_set_id,
            )
        )
    )
    mapper_digests = set(
        db.scalars(
            _scoped(
                select(MappingRecord.vrs_digest).where(
                    MappingRecord.current.is_(True), MappingRecord.vrs_digest.isnot(None)
                ),
                score_set_ids,
                MappingRecord.score_set_id,
            )
        )
    )
    report.unreproduced_mapper_digests = len(mapper_digests - minted_digests)

    return report


def log_verification(report: VerifyReport) -> None:
    """Write a ``VerifyReport`` to the log, for pasting into the issue."""
    logger.info("%8d  variants in scope", report.in_scope)
    logger.info("%8d  with a minted pre-mapped VRS", report.minted)
    for label, count in report.statuses.most_common():
        logger.info("%8d  %s", count, label)

    logger.info("")
    pct = 100.0 * report.matched / report.compared if report.compared else 0.0
    logger.info(
        "%8d / %d (%.1f%%) minted digests reproduce the mapper's, among variants with a live record",
        report.matched,
        report.compared,
        pct,
    )
    for dimension, buckets in report.splits.items():
        logger.info("  by %s:", dimension)
        for bucket, tally in sorted(buckets.items()):
            logger.info("    %-24s %6d / %-6d (%.1f%%)", bucket, tally.matched, tally.total, tally.pct)

    logger.info("")
    logger.info(
        "%8d  variant(s) submitted at a level their live record did not assay — targetHgvs changes for these",
        report.level_disagreements,
    )
    logger.info(
        "%8d  mapper pre-mapped digest(s) no minted digest reproduces — these stop resolving at "
        "/variants/vrs/{identifier}",
        report.unreproduced_mapper_digests,
    )

    if report.suspect_urns:
        logger.warning(
            "%d mismatch(es) with a clean, self-consistent record and a single allele at the same level. "
            "These are minting bugs:",
            len(report.suspect_urns),
        )
        for urn in report.suspect_urns[:50]:
            logger.warning("  %s", urn)
        if len(report.suspect_urns) > 50:
            logger.warning("  ... and %d more", len(report.suspect_urns) - 50)


@script_environment.command()
@scope_options
@with_database_session
def verify(
    db: Session,
    urns: tuple[str, ...],
    collection: Optional[str],
    translated_since: Optional[datetime],
) -> None:
    """Report how the minted pre-mapped VRS compares with the mapper's. Read-only."""
    log_verification(collect_verification(db, resolve_scope(db, urns, collection, translated_since)))


# ---------------------------------------------------------------------------
# rollback
# ---------------------------------------------------------------------------


_BACKFILL_TAGGED = AnnotationStatus.status_metadata["source"].astext == BACKFILL_SOURCE
"""This backfill's own statuses. ``annotation_status`` has no ``score_set_id`` — an allele-subject status is
a shared fact, not a score set's property (#973) — so a scoped query joins through ``Variant`` instead."""


def backfilled_variant_ids(score_set_ids: Optional[Sequence[int]]):
    """Ids of in-scope variants this backfill wrote, keyed off its own status tag.

    Scoped to the tag rather than to "has a value" so a rollback never clears columns the upload path
    (#870) wrote for a variant created after the backfill ran. Retired rows count too: a tagged row the
    upload path has since superseded still means this backfill wrote that variant's columns.
    """
    query = (
        select(AnnotationStatus.variant_id)
        .where(
            AnnotationStatus.annotation_type == AnnotationType.PRE_MAPPED_VRS.value,
            AnnotationStatus.variant_id.isnot(None),
            _BACKFILL_TAGGED,
        )
        .distinct()
    )
    if score_set_ids is not None:
        query = query.where(
            AnnotationStatus.variant_id.in_(select(Variant.id).where(Variant.score_set_id.in_(score_set_ids)))
        )
    return query


def undo_backfill(db: Session, score_set_ids: Optional[Sequence[int]]) -> tuple[int, int]:
    """Clear the four columns and delete this backfill's statuses. Returns ``(variants, statuses)``.

    Deletes rather than retires. ``annotation_status`` supersedes in normal operation (#973), but this
    command's contract is "as if the run never happened", and a retired tombstone would still read as a
    check that was made. Both the live and any retired tagged rows go.

    One limitation, for a ``--force`` run only: where the backfill superseded an existing status, deleting
    its rows leaves the predecessor retired rather than reviving it, so the key reads as never checked
    until the next ``migrate`` run re-mints it. A normal run cannot hit this, since it only visits
    variants with no live status.
    """
    variant_ids = list(db.scalars(backfilled_variant_ids(score_set_ids)))
    if not variant_ids:
        return 0, 0

    deleted = (
        db.scalar(
            select(func.count())
            .select_from(AnnotationStatus)
            .where(
                AnnotationStatus.annotation_type == AnnotationType.PRE_MAPPED_VRS.value,
                AnnotationStatus.variant_id.in_(variant_ids),
                _BACKFILL_TAGGED,
            )
        )
        or 0
    )

    db.execute(
        update(Variant)
        .where(Variant.id.in_(variant_ids))
        .values(
            pre_mapped_vrs=None,
            pre_mapped_vrs_digest=None,
            pre_mapped_vrs_version=None,
            submitted_level=None,
            # Setting modification_date to itself keeps its onupdate from restamping every variant.
            modification_date=Variant.modification_date,
        )
    )
    db.execute(
        delete(AnnotationStatus).where(
            AnnotationStatus.annotation_type == AnnotationType.PRE_MAPPED_VRS.value,
            AnnotationStatus.variant_id.in_(variant_ids),
            _BACKFILL_TAGGED,
        )
    )
    db.flush()

    return len(variant_ids), deleted


@script_environment.command()
@scope_options
@with_database_session
def rollback(
    db: Session,
    urns: tuple[str, ...],
    collection: Optional[str],
    translated_since: Optional[datetime],
) -> None:
    """Undo a ``migrate`` run: clear the minted columns and delete the statuses it tagged."""
    score_set_ids = resolve_scope(db, urns, collection, translated_since)
    pending = len(list(db.scalars(backfilled_variant_ids(score_set_ids))))

    click.confirm(
        f"Clear pre_mapped_vrs, pre_mapped_vrs_digest, pre_mapped_vrs_version and submitted_level on "
        f"{pending} variant(s), and delete their backfill statuses?",
        abort=True,
    )

    cleared, deleted = undo_backfill(db, score_set_ids)
    logger.info("Cleared %d variant(s) and deleted %d backfill status(es).", cleared, deleted)


if __name__ == "__main__":
    script_environment()

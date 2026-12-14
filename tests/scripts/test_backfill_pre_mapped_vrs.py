# ruff: noqa: E402

import pytest

cdot = pytest.importorskip("cdot")
pytest.importorskip("fastapi")
pytest.importorskip("biocommons")
pytest.importorskip("bioutils")
pytest.importorskip("ga4gh.vrs")
pytest.importorskip("hgvs")

from sqlalchemy import select

from mavedb.lib.pre_mapped_vrs import mint_sequence_target_variation, minted_columns
from mavedb.models.annotation_status import AnnotationStatus
from mavedb.models.enums.annotation_type import AnnotationType
from mavedb.models.enums.disposition import Disposition
from mavedb.models.enums.event_reason import EventReason
from mavedb.models.enums.sequence_level import SequenceLevel
from mavedb.models.enums.status_kind import StatusKind
from mavedb.models.enums.submitted_level import SubmittedLevel
from mavedb.models.variant import Variant
from mavedb.scripts import backfill_pre_mapped_vrs as script
from mavedb.scripts.backfill_pre_mapped_vrs import (
    AGREE,
    BACKFILL_SOURCE,
    CLEAN,
    DISAGREE,
    UNKNOWN,
    Comparison,
    backfill,
    collect_verification,
    flag_bucket,
    level_bucket,
    load_targets,
    mint_row,
    undo_backfill,
)
from tests.helpers.util.annotation import AlleleSpec, seed_mapping_record

# The sequence `make_score_set` gives its targets. Translates to "MH" (Met1, His2).
TARGET_SEQUENCE = "ATGCAT"


def _minted(hgvs: str) -> dict:
    """What minting `hgvs` against the shared target sequence produces, as stored columns."""
    from mavehgvs.variant import Variant as MaveVariant

    return minted_columns(mint_sequence_target_variation(MaveVariant(hgvs, targetseq=TARGET_SEQUENCE), TARGET_SEQUENCE))


def _score_set_with_variants(session, make_score_set, urn, hgvs_nts):
    score_set = make_score_set()
    score_set.urn = urn
    session.commit()

    variants = [
        Variant(urn=f"{urn}#{i}", score_set_id=score_set.id, hgvs_nt=hgvs_nt, data={})
        for i, hgvs_nt in enumerate(hgvs_nts, start=1)
    ]
    session.add_all(variants)
    session.commit()
    return score_set, variants


def _run(session, score_set_ids, **kwargs):
    """Drive the backfill with no data providers: a sequence target needs neither cdot nor SeqRepo."""
    return backfill(session, score_set_ids, hdp=None, data_proxy=None, seqrepo=None, **kwargs)


def _statuses(session, variant_ids):
    """Every pre_mapped_vrs status row for these variants, live or retired: rollback deletes both."""
    return session.scalars(
        select(AnnotationStatus).where(
            AnnotationStatus.annotation_type == AnnotationType.PRE_MAPPED_VRS.value,
            AnnotationStatus.variant_id.in_(variant_ids),
        )
    ).all()


@pytest.mark.unit
class TestMintRow:
    def test_mints_and_sets_submitted_level(self):
        targets = [
            script.TargetSnapshot(
                name="Sample Gene",
                target_accession=None,
                target_sequence=script.TargetSequenceSnapshot(TARGET_SEQUENCE, "dna"),
            )
        ]

        minted = mint_row("c.1A>T", None, targets, hdp=None, data_proxy=None, seqrepo=None)

        assert minted.minted
        assert minted.values["submitted_level"] == SubmittedLevel.coding
        assert minted.values["pre_mapped_vrs_digest"].startswith("ga4gh:VA.")
        assert minted.disposition == Disposition.PRESENT
        assert minted.reason == EventReason.CREATED
        assert minted.metadata == {"source": BACKFILL_SOURCE}

    def test_records_submitted_level_even_when_minting_fails(self):
        # A frame shift is valid HGVS with no VRS representation.
        targets = [
            script.TargetSnapshot(
                name="Sample Gene",
                target_accession=None,
                target_sequence=script.TargetSequenceSnapshot(TARGET_SEQUENCE, "dna"),
            )
        ]

        minted = mint_row(None, "p.Met1fs", targets, hdp=None, data_proxy=None, seqrepo=None)

        assert not minted.minted
        assert minted.values["submitted_level"] == SubmittedLevel.protein
        assert minted.disposition == Disposition.NOT_APPLICABLE
        assert minted.reason == EventReason.NOT_ON_SEQUENCE
        assert "error_message" in minted.metadata

    def test_a_legacy_placeholder_is_not_applicable_with_no_submitted_level(self):
        minted = mint_row("_wt", None, [], hdp=None, data_proxy=None, seqrepo=None)

        assert minted.values["submitted_level"] is None
        assert minted.disposition == Disposition.NOT_APPLICABLE
        assert minted.reason == EventReason.NO_HGVS

    def test_an_unexpected_exception_becomes_a_mint_error_rather_than_raising(self, monkeypatch):
        def _boom(*args, **kwargs):
            raise RuntimeError("boom")

        monkeypatch.setattr(script, "submitted_level", _boom)

        minted = mint_row("c.1A>T", None, [], hdp=None, data_proxy=None, seqrepo=None)

        assert minted.values == {}
        assert minted.disposition == Disposition.FAILED
        assert minted.reason == EventReason.MINT_ERROR
        assert minted.metadata["source"] == BACKFILL_SOURCE


@pytest.mark.unit
class TestComparisonBuckets:
    @pytest.mark.parametrize(
        "near_gap, at_mismatched_locus, expected",
        [
            (None, None, CLEAN),
            (False, False, CLEAN),
            (True, False, "near_gap"),
            (False, True, "at_mismatched_locus"),
            (True, True, "near_gap+at_mismatched_locus"),
        ],
    )
    def test_flag_bucket(self, near_gap, at_mismatched_locus, expected):
        assert flag_bucket(near_gap, at_mismatched_locus) == expected

    @pytest.mark.parametrize(
        "submitted, assay, expected",
        [
            (SubmittedLevel.protein, SequenceLevel.protein, AGREE),
            (SubmittedLevel.coding, SequenceLevel.cdna, AGREE),
            (SubmittedLevel.genomic, SequenceLevel.genomic, AGREE),
            (SubmittedLevel.noncoding, SequenceLevel.genomic, AGREE),
            (SubmittedLevel.protein, SequenceLevel.cdna, DISAGREE),
            (SubmittedLevel.coding, SequenceLevel.protein, DISAGREE),
            (None, SequenceLevel.cdna, UNKNOWN),
            (SubmittedLevel.coding, None, UNKNOWN),
        ],
    )
    def test_level_bucket(self, submitted, assay, expected):
        assert level_bucket(submitted, assay) == expected

    def test_only_an_otherwise_unexplained_mismatch_is_suspect(self):
        suspect = Comparison(matched=False, flags=CLEAN, self_consistent=True, variation_type="Allele", levels=AGREE)
        assert suspect.is_suspect

    @pytest.mark.parametrize(
        "excuse",
        [
            {"matched": True},
            {"flags": "near_gap"},
            {"self_consistent": False},
            {"variation_type": "CisPhasedBlock"},
            {"levels": DISAGREE},
        ],
        ids=["matched", "flagged", "not-self-consistent", "multi-variant", "level-mismatch"],
    )
    def test_a_mismatch_with_a_known_benign_cause_is_not_suspect(self, excuse):
        base = {
            "matched": False,
            "flags": CLEAN,
            "self_consistent": True,
            "variation_type": "Allele",
            "levels": AGREE,
        }

        assert not Comparison(**{**base, **excuse}).is_suspect


@pytest.mark.integration
class TestMigrate:
    def test_fills_every_mintable_variant_and_records_one_status_each(self, session, make_score_set):
        score_set, variants = _score_set_with_variants(
            session, make_score_set, "urn:mavedb:00000001-a-1", ["c.1A>T", "c.2T>A", "_wt"]
        )

        counts = _run(session, [score_set.id], commit_each=True)

        assert counts["examined"] == 3
        assert counts["minted"] == 2

        for variant in variants:
            session.refresh(variant)
        mintable, unmintable = variants[:2], variants[2]

        for variant in mintable:
            assert variant.pre_mapped_vrs_digest is not None
            assert variant.pre_mapped_vrs is not None
            assert variant.pre_mapped_vrs_version is not None
            assert variant.submitted_level == SubmittedLevel.coding

        assert unmintable.pre_mapped_vrs_digest is None
        assert unmintable.submitted_level is None

        statuses = _statuses(session, [v.id for v in variants])
        assert len(statuses) == 3
        assert all(status.status_metadata["source"] == BACKFILL_SOURCE for status in statuses)
        assert all(status.job_run_id is None for status in statuses)
        assert {s.variant_id for s in statuses} == {v.id for v in variants}

    def test_sets_submitted_level_for_every_variant_with_an_hgvs(self, session, make_score_set):
        score_set, variants = _score_set_with_variants(
            session, make_score_set, "urn:mavedb:00000002-a-1", ["c.1A>T", "c.99A>T"]
        )

        _run(session, [score_set.id], commit_each=True)

        for variant in variants:
            session.refresh(variant)
            assert variant.submitted_level == SubmittedLevel.coding

        # The out-of-range variant is still created and recorded, just not minted.
        assert variants[1].pre_mapped_vrs_digest is None

    def test_a_dry_run_writes_nothing(self, session, make_score_set):
        score_set, variants = _score_set_with_variants(session, make_score_set, "urn:mavedb:00000003-a-1", ["c.1A>T"])

        _run(session, [score_set.id], commit_each=False)
        # What `with_database_session` does at the end of a --dry-run invocation.
        session.rollback()

        session.refresh(variants[0])
        assert variants[0].pre_mapped_vrs_digest is None
        assert variants[0].submitted_level is None
        assert _statuses(session, [variants[0].id]) == []

    def test_a_second_run_does_nothing_unless_forced(self, session, make_score_set):
        score_set, variants = _score_set_with_variants(
            session, make_score_set, "urn:mavedb:00000004-a-1", ["c.1A>T", "c.2T>A"]
        )

        first = _run(session, [score_set.id], commit_each=True)
        second = _run(session, [score_set.id], commit_each=True)

        assert first["examined"] == 2
        assert second["examined"] == 0
        assert len(_statuses(session, [v.id for v in variants])) == 2

        forced = _run(session, [score_set.id], commit_each=True, force=True)

        # --force re-examines both, but annotation_status stores a report only where it changes the key's
        # status (#973), and re-minting the same HGVS yields the same outcome. So the row count holds at
        # one per variant: "re-examined" is `examined`, not a new row.
        assert forced["examined"] == 2
        assert len(_statuses(session, [v.id for v in variants])) == 2

    @pytest.mark.parametrize("hgvs_nt", ["_wt", "o.1A>T"], ids=["legacy-placeholder", "unmapped-prefix"])
    def test_a_second_run_leaves_a_variant_with_no_readable_level_alone(self, session, make_score_set, hgvs_nt):
        """These keep a null submitted_level however often they are minted, so re-selecting them on that
        alone would re-examine them every run."""
        score_set, (variant,) = _score_set_with_variants(
            session, make_score_set, f"urn:mavedb:0000004{len(hgvs_nt)}-a-1", [hgvs_nt]
        )

        first = _run(session, [score_set.id], commit_each=True)
        second = _run(session, [score_set.id], commit_each=True)

        session.refresh(variant)
        assert variant.submitted_level is None
        assert first["examined"] == 1
        assert second["examined"] == 0
        assert len(_statuses(session, [variant.id])) == 1

    def test_a_variant_whose_level_was_never_written_is_picked_up_again(self, session, make_score_set):
        """The other half of the predicate: an event from a run that predates the column, on a variant
        whose HGVS does name a level."""
        score_set, (variant,) = _score_set_with_variants(session, make_score_set, "urn:mavedb:00000049-a-1", ["c.1A>T"])
        _run(session, [score_set.id], commit_each=True)
        session.refresh(variant)
        variant.submitted_level = None
        session.commit()

        counts = _run(session, [score_set.id], commit_each=True)

        session.refresh(variant)
        assert counts["examined"] == 1
        assert variant.submitted_level == SubmittedLevel.coding

    def test_a_variant_that_raises_does_not_take_its_batch_down(self, session, make_score_set, monkeypatch):
        score_set, variants = _score_set_with_variants(
            session, make_score_set, "urn:mavedb:00000005-a-1", ["c.1A>T", "c.2T>A", "c.3G>C"]
        )
        poisoned = variants[1]
        real_mint_variant = script.mint_variant

        def _sometimes_raises(hgvs_nt, hgvs_pro, targets, **kwargs):
            if hgvs_nt == poisoned.hgvs_nt:
                raise RuntimeError("boom")
            return real_mint_variant(hgvs_nt, hgvs_pro, targets, **kwargs)

        monkeypatch.setattr(script, "mint_variant", _sometimes_raises)

        counts = _run(session, [score_set.id], commit_each=True)

        assert counts["examined"] == 3
        assert counts["minted"] == 2

        for variant in variants:
            session.refresh(variant)
        assert variants[0].pre_mapped_vrs_digest is not None
        assert variants[2].pre_mapped_vrs_digest is not None
        assert poisoned.pre_mapped_vrs_digest is None

        by_variant = {event.variant_id: event for event in _statuses(session, [v.id for v in variants])}
        assert len(by_variant) == 3
        assert by_variant[poisoned.id].disposition == Disposition.FAILED
        assert by_variant[poisoned.id].reason == EventReason.MINT_ERROR.value

    def test_batches_cover_every_variant(self, session, make_score_set):
        score_set, variants = _score_set_with_variants(
            session, make_score_set, "urn:mavedb:00000006-a-1", ["c.1A>T", "c.2T>A", "c.3G>C", "c.4C>G"]
        )

        counts = _run(session, [score_set.id], commit_each=True, batch_size=2)

        assert counts["examined"] == 4
        assert len(_statuses(session, [v.id for v in variants])) == 4

    def test_scope_limits_the_run_to_its_score_sets(self, session, make_score_set):
        in_scope, in_scope_variants = _score_set_with_variants(
            session, make_score_set, "urn:mavedb:00000007-a-1", ["c.1A>T"]
        )
        _, out_of_scope_variants = _score_set_with_variants(
            session, make_score_set, "urn:mavedb:00000008-a-1", ["c.1A>T"]
        )

        _run(session, [in_scope.id], commit_each=True)

        assert _statuses(session, [in_scope_variants[0].id])
        assert _statuses(session, [out_of_scope_variants[0].id]) == []


@pytest.mark.integration
class TestLoadTargets:
    def test_snapshots_a_sequence_target(self, session, make_score_set):
        score_set = make_score_set()

        targets = load_targets(session, score_set.id)

        assert len(targets) == 1
        assert targets[0].target_accession is None
        assert targets[0].target_sequence.sequence == TARGET_SEQUENCE

    def test_snapshots_an_accession_target(self, session, make_score_set):
        score_set = make_score_set(gene_names=(), accession_gene_names=("Accession Gene",))

        targets = load_targets(session, score_set.id)

        assert len(targets) == 1
        assert targets[0].target_sequence is None
        assert targets[0].target_accession.accession.startswith("NM_")


@pytest.mark.integration
class TestVerify:
    def test_counts_scope_mints_and_events(self, session, make_score_set):
        score_set, _ = _score_set_with_variants(session, make_score_set, "urn:mavedb:00000010-a-1", ["c.1A>T", "_wt"])
        _run(session, [score_set.id], commit_each=True)

        report = collect_verification(session, [score_set.id])

        assert report.in_scope == 2
        assert report.minted == 1
        assert report.statuses["present / created"] == 1
        assert report.statuses["not_applicable / no_hgvs"] == 1

    def test_a_record_that_agrees_with_the_minted_digest_counts_as_matched(self, session, make_score_set):
        score_set, (variant,) = _score_set_with_variants(session, make_score_set, "urn:mavedb:00000011-a-1", ["c.1A>T"])
        _run(session, [score_set.id], commit_each=True)
        session.refresh(variant)

        record = seed_mapping_record(
            session, variant, assay_level="cdna", alleles=[], pre_mapped=variant.pre_mapped_vrs
        )
        record.vrs_digest = variant.pre_mapped_vrs_digest
        session.commit()

        report = collect_verification(session, [score_set.id])

        assert report.compared == 1
        assert report.matched == 1
        assert report.splits["mapping QC flags"][CLEAN].matched == 1
        assert report.splits["record self-consistent"]["true"].total == 1
        assert report.splits["variation type"]["Allele"].total == 1
        assert report.splits["submitted level vs assay level"][AGREE].total == 1
        assert report.suspect_urns == []
        assert report.unreproduced_mapper_digests == 0

    def test_an_unexplained_mismatch_is_reported_as_a_suspect(self, session, make_score_set):
        score_set, (variant,) = _score_set_with_variants(session, make_score_set, "urn:mavedb:00000012-a-1", ["c.1A>T"])
        _run(session, [score_set.id], commit_each=True)
        session.refresh(variant)

        # A different variant's minted VRS: a real, self-consistent document that is not this one's.
        other = _minted("c.2T>A")
        record = seed_mapping_record(
            session, variant, assay_level="cdna", alleles=[], pre_mapped=other["pre_mapped_vrs"]
        )
        record.vrs_digest = other["pre_mapped_vrs_digest"]
        session.commit()

        report = collect_verification(session, [score_set.id])

        assert report.compared == 1
        assert report.matched == 0
        assert report.suspect_urns == [variant.urn]
        assert report.unreproduced_mapper_digests == 1

    def test_a_flagged_record_explains_its_mismatch(self, session, make_score_set):
        score_set, (variant,) = _score_set_with_variants(session, make_score_set, "urn:mavedb:00000013-a-1", ["c.1A>T"])
        _run(session, [score_set.id], commit_each=True)
        session.refresh(variant)

        other = _minted("c.2T>A")
        record = seed_mapping_record(
            session, variant, assay_level="cdna", alleles=[], pre_mapped=other["pre_mapped_vrs"]
        )
        record.vrs_digest = other["pre_mapped_vrs_digest"]
        record.near_gap = True
        session.commit()

        report = collect_verification(session, [score_set.id])

        assert report.matched == 0
        assert report.suspect_urns == []
        assert report.splits["mapping QC flags"]["near_gap"].total == 1

    def test_a_record_whose_digest_disagrees_with_its_own_content_explains_its_mismatch(self, session, make_score_set):
        score_set, (variant,) = _score_set_with_variants(session, make_score_set, "urn:mavedb:00000014-a-1", ["c.1A>T"])
        _run(session, [score_set.id], commit_each=True)
        session.refresh(variant)

        record = seed_mapping_record(
            session, variant, assay_level="cdna", alleles=[], pre_mapped=variant.pre_mapped_vrs
        )
        record.vrs_digest = "ga4gh:VA.not-the-identifier-of-its-own-content"
        session.commit()

        report = collect_verification(session, [score_set.id])

        assert report.matched == 0
        assert report.suspect_urns == []
        assert report.splits["record self-consistent"]["false"].total == 1

    def test_a_level_disagreement_is_counted_and_explains_its_mismatch(self, session, make_score_set):
        score_set, (variant,) = _score_set_with_variants(session, make_score_set, "urn:mavedb:00000015-a-1", ["c.1A>T"])
        _run(session, [score_set.id], commit_each=True)
        session.refresh(variant)

        other = _minted("c.2T>A")
        # Submitted at a coding level, assayed at the protein layer.
        record = seed_mapping_record(
            session, variant, assay_level="protein", alleles=[], pre_mapped=other["pre_mapped_vrs"]
        )
        record.vrs_digest = other["pre_mapped_vrs_digest"]
        session.commit()

        report = collect_verification(session, [score_set.id])

        assert report.level_disagreements == 1
        assert report.suspect_urns == []
        assert report.splits["submitted level vs assay level"][DISAGREE].total == 1

    def test_counts_a_level_disagreement_even_when_minting_failed(self, session, make_score_set):
        """targetHgvs changes under #872 on the submitted-vs-assayed level alone, so a variant minting
        never produced a digest for still counts."""
        score_set, (variant,) = _score_set_with_variants(
            session, make_score_set, "urn:mavedb:00000017-a-1", ["c.99A>T"]
        )
        _run(session, [score_set.id], commit_each=True)
        session.refresh(variant)
        assert variant.pre_mapped_vrs_digest is None
        assert variant.submitted_level == SubmittedLevel.coding

        seed_mapping_record(session, variant, assay_level="protein", alleles=[])

        report = collect_verification(session, [score_set.id])

        assert report.compared == 0
        assert report.level_disagreements == 1

    def test_counts_mapper_digests_no_minted_digest_reproduces(self, session, make_score_set):
        score_set, variants = _score_set_with_variants(
            session, make_score_set, "urn:mavedb:00000016-a-1", ["c.1A>T", "c.2T>A"]
        )
        _run(session, [score_set.id], commit_each=True)
        for variant in variants:
            session.refresh(variant)

        # One record reproduces a minted digest; the other names something nothing minted.
        matching = seed_mapping_record(
            session, variants[0], assay_level="cdna", alleles=[], pre_mapped=variants[0].pre_mapped_vrs
        )
        matching.vrs_digest = variants[0].pre_mapped_vrs_digest
        stranded = seed_mapping_record(
            session,
            variants[1],
            assay_level="cdna",
            alleles=[AlleleSpec(digest="stranded-allele")],
            pre_mapped={"type": "Allele"},
        )
        stranded.vrs_digest = "ga4gh:VA.nothing-mints-to-this"
        session.commit()

        report = collect_verification(session, [score_set.id])

        assert report.unreproduced_mapper_digests == 1


@pytest.mark.integration
class TestRollback:
    def test_reverses_a_migrate_run(self, session, make_score_set):
        score_set, variants = _score_set_with_variants(
            session, make_score_set, "urn:mavedb:00000020-a-1", ["c.1A>T", "_wt"]
        )
        _run(session, [score_set.id], commit_each=True)

        cleared, deleted = undo_backfill(session, [score_set.id])
        session.commit()

        assert cleared == 2
        assert deleted == 2
        for variant in variants:
            session.refresh(variant)
            assert variant.pre_mapped_vrs is None
            assert variant.pre_mapped_vrs_digest is None
            assert variant.pre_mapped_vrs_version is None
            assert variant.submitted_level is None
        assert _statuses(session, [v.id for v in variants]) == []

    def test_leaves_values_the_upload_path_wrote_alone(self, session, make_score_set):
        """An untagged status is the creation job's, and its columns are not this backfill's to clear."""
        score_set, (variant,) = _score_set_with_variants(session, make_score_set, "urn:mavedb:00000021-a-1", ["c.1A>T"])
        for column, value in _minted("c.1A>T").items():
            setattr(variant, column, value)
        session.add(
            AnnotationStatus(
                annotation_type=AnnotationType.PRE_MAPPED_VRS,
                kind=StatusKind.OUTCOME.value,
                variant_id=variant.id,
                disposition=Disposition.PRESENT,
                reason=EventReason.CREATED.value,
            )
        )
        session.commit()

        cleared, deleted = undo_backfill(session, [score_set.id])
        session.commit()

        assert (cleared, deleted) == (0, 0)
        session.refresh(variant)
        assert variant.pre_mapped_vrs_digest is not None
        assert len(_statuses(session, [variant.id])) == 1

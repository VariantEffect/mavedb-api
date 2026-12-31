# ruff: noqa: E402
"""Integration tests for the lean whole-set view assembly (``lib/score_set_variants.py``).

These pin the one-row-per-variant assembly: the submitted HGVS come off the variant, the mapped
assay-level HGVS off the live mapping record, the digest/ClinGen id/VEP consequence off the
authoritative allele; each HGVS string always rides even when it is not a placeable simple
substitution; unmapped variants are retained with null mapped fields; ``as_of`` reconstructs the
annotation layer while the immutable submitted HGVS and score stay put; and the set is ordered by
variant number. They also pin the query's plan shape: per-variant lookups stay keyed index probes.
"""

from datetime import datetime, timedelta, timezone

import pytest

pytest.importorskip("psycopg2")

from mavedb.lib.score_set_variants import HgvsField, MappedTriple, get_lean_score_set_variants
from mavedb.lib.variants import score_from_variant_data
from mavedb.models.allele import Allele
from mavedb.models.mapping_record import MappingRecord
from mavedb.models.mapping_record_allele import MappingRecordAllele
from mavedb.models.projection_group import ProjectionGroup
from mavedb.models.variant import Variant
from mavedb.models.vep_allele_consequence import VepAlleleConsequence
from tests.helpers.constants import TEST_MINIMAL_VARIANT
from tests.helpers.util.query_plan import captured_statements, unkeyed_scans

# Deterministic windows far from the transaction clock (mirrors tests/lib/test_alleles.py).
T0 = datetime(2020, 1, 1, tzinfo=timezone.utc)
T1 = datetime(2021, 1, 1, tzinfo=timezone.utc)
T2 = datetime(2022, 1, 1, tzinfo=timezone.utc)


def _lean(session, score_set, **kwargs):
    """Every record of the lean view, read through all of its batches."""
    return [record for batch in get_lean_score_set_variants(session, score_set, **kwargs) for record in batch]


def _variant(session, score_set, suffix, *, score=None, hgvs_nt=None, hgvs_pro=None, hgvs_splice=None):
    data = {"score_data": {"score": score}} if score is not None else TEST_MINIMAL_VARIANT["data"]
    variant = Variant(
        urn=f"{score_set.urn}#{suffix}",
        score_set_id=score_set.id,
        data=data,
        hgvs_nt=hgvs_nt,
        hgvs_pro=hgvs_pro,
        hgvs_splice=hgvs_splice,
        creation_date=TEST_MINIMAL_VARIANT["creation_date"],
        modification_date=TEST_MINIMAL_VARIANT["modification_date"],
    )
    session.add(variant)
    session.commit()
    return variant


def _allele(session, digest, *, level="cdna", clingen_allele_id=None, hgvs_c=None, hgvs_g=None, hgvs_p=None):
    allele = Allele(
        vrs_digest=digest,
        level=level,
        post_mapped={"type": "Allele"},
        clingen_allele_id=clingen_allele_id,
        hgvs_c=hgvs_c,
        hgvs_g=hgvs_g,
        hgvs_p=hgvs_p,
    )
    session.add(allele)
    session.commit()
    return allele


def _record(session, variant, *, assay_level="cdna", hgvs_assay_level=None, valid_from=None):
    record = MappingRecord(
        variant_id=variant.id,
        score_set_id=variant.score_set_id,
        assay_level=assay_level,
        hgvs_assay_level=hgvs_assay_level,
        mapping_api_version="test.0.0",
        valid_from=valid_from,
    )
    session.add(record)
    session.commit()
    return record


def _group(session, record, *, hgvs_c=None, hgvs_g=None, hgvs_p=None, valid_from=None):
    group = ProjectionGroup(
        mapping_record_id=record.id,
        score_set_id=record.score_set_id,
        hgvs_c=hgvs_c,
        hgvs_g=hgvs_g,
        hgvs_p=hgvs_p,
        valid_from=valid_from,
    )
    session.add(group)
    session.commit()
    return group


def _link(session, record, allele, *, is_authoritative=True, group=None, valid_from=None):
    link = MappingRecordAllele(
        mapping_record_id=record.id,
        score_set_id=record.score_set_id,
        allele_id=allele.id,
        is_authoritative=is_authoritative,
        projection_group=group.id if group is not None else None,
        valid_from=valid_from,
    )
    session.add(link)
    session.commit()
    return link


def _consequence(session, allele, value):
    row = VepAlleleConsequence(
        allele_id=allele.id, functional_consequence=value, source_version="116", access_date="2026-01-01"
    )
    session.add(row)
    session.commit()
    return row


@pytest.mark.integration
def test_nucleotide_assay_measured_at_cdna(session, setup_lib_db_with_score_set):
    """Coding assay: submitted nt+pro from the variant; the mapped triple carries the measured cdna slot
    (from the record) and the measured group's genomic and protein strings; digest/ClinGen id/consequence off
    the authoritative allele. Each parseable string gets its block."""
    score_set = setup_lib_db_with_score_set
    variant = _variant(session, score_set, 1, score=-2.3, hgvs_nt="c.1A>T", hgvs_pro="p.Thr1Ser")
    record = _record(session, variant, assay_level="cdna", hgvs_assay_level="NM_000546.6:c.1216G>A")
    measured = _allele(session, "cdna-digest", level="cdna", clingen_allele_id="CA123")
    genomic = _allele(session, "gen-digest", level="genomic", hgvs_g="NC_000017.11:g.7676154C>T")
    protein = _allele(session, "prot-digest", level="protein", hgvs_p="NP_000537.3:p.Ala406Thr")
    measured_group = _group(
        session,
        record,
        hgvs_c="NM_000546.6:c.1216G>A",
        hgvs_g="NC_000017.11:g.7676154C>T",
        hgvs_p="NP_000537.3:p.Ala406Thr",
    )
    _link(session, record, measured, is_authoritative=True, group=measured_group)
    _link(session, record, genomic, is_authoritative=False, group=measured_group)
    _link(session, record, protein, is_authoritative=False, group=measured_group)
    _consequence(session, measured, "missense_variant")

    [record_out] = _lean(session, score_set)

    assert record_out.variant_urn == variant.urn
    assert record_out.score == -2.3
    assert record_out.consequence == "missense_variant"
    assert record_out.clingen_allele_id == "CA123"
    assert record_out.assay_level_digest == "cdna-digest"  # the measured (authoritative) allele
    assert record_out.hgvs_nt == HgvsField(hgvs="c.1A>T", position=1, ref="A", alt="T")
    assert record_out.hgvs_pro == HgvsField(hgvs="p.Thr1Ser", position=1, ref="Thr", alt="Ser")
    assert record_out.hgvs_splice is None
    # assayLevel names the measured slot; the triple fills all three levels.
    assert record_out.assay_level == "cdna"
    assert record_out.mapped == MappedTriple(
        cdna=HgvsField(hgvs="NM_000546.6:c.1216G>A", position=1216, ref="G", alt="A"),
        genomic=HgvsField(hgvs="NC_000017.11:g.7676154C>T", position=7676154, ref="C", alt="T"),
        protein=HgvsField(hgvs="NP_000537.3:p.Ala406Thr", position=406, ref="Ala", alt="Thr"),
    )


@pytest.mark.integration
def test_nucleotide_assay_measured_at_genomic(session, setup_lib_db_with_score_set):
    """Genomic assay: the measured slot is genomic (from the record); the cdna slot — the level-invariant
    search key — comes off the measured group even though the assay was measured at genomic."""
    score_set = setup_lib_db_with_score_set
    variant = _variant(session, score_set, 1, score=0.1, hgvs_nt="g.7676154C>T")
    record = _record(session, variant, assay_level="genomic", hgvs_assay_level="NC_000017.11:g.7676154C>T")
    measured = _allele(session, "gen-digest", level="genomic", clingen_allele_id="CA9")
    cdna = _allele(session, "cdna-digest", level="cdna", hgvs_c="NM_000546.6:c.1216G>A")
    protein = _allele(session, "prot-digest", level="protein", hgvs_p="NP_000537.3:p.Ala406Thr")
    measured_group = _group(
        session,
        record,
        hgvs_c="NM_000546.6:c.1216G>A",
        hgvs_g="NC_000017.11:g.7676154C>T",
        hgvs_p="NP_000537.3:p.Ala406Thr",
    )
    _link(session, record, measured, is_authoritative=True, group=measured_group)
    _link(session, record, cdna, is_authoritative=False, group=measured_group)
    _link(session, record, protein, is_authoritative=False, group=measured_group)

    [record_out] = _lean(session, score_set)

    assert record_out.assay_level == "genomic"
    assert record_out.assay_level_digest == "gen-digest"
    # Measured slot is genomic (from the record); cdna (search key) comes off the measured group.
    assert record_out.mapped == MappedTriple(
        genomic=HgvsField(hgvs="NC_000017.11:g.7676154C>T", position=7676154, ref="C", alt="T"),
        cdna=HgvsField(hgvs="NM_000546.6:c.1216G>A", position=1216, ref="G", alt="A"),
        protein=HgvsField(hgvs="NP_000537.3:p.Ala406Thr", position=406, ref="Ala", alt="Thr"),
    )


@pytest.mark.integration
def test_protein_assay_serves_only_the_protein_slot(session, setup_lib_db_with_score_set):
    """Protein assay: the measured slot *is* protein, so only the protein slot is populated; the cdna and
    genomic slots stay null (the c/g fan-out is ambiguous — no canonical pick is fabricated)."""
    score_set = setup_lib_db_with_score_set
    variant = _variant(session, score_set, 1, score=1.0, hgvs_pro="p.Ala406Thr")
    record = _record(session, variant, assay_level="protein", hgvs_assay_level="NP_000537.3:p.Ala406Thr")
    measured = _allele(
        session, "prot-digest", level="protein", clingen_allele_id="PA9", hgvs_p="NP_000537.3:p.Ala406Thr"
    )
    _link(
        session,
        record,
        measured,
        is_authoritative=True,
        group=_group(session, record, hgvs_p="NP_000537.3:p.Ala406Thr"),
    )
    # A candidate fan-out member (cdna) in its own candidate group must NOT be pulled into the canonical triple.
    candidate = _allele(session, "cand-digest", level="cdna", hgvs_c="NM_000546.6:c.1216G>A")
    candidate_group = _group(session, record, hgvs_c="NM_000546.6:c.1216G>A")
    _link(session, record, candidate, is_authoritative=False, group=candidate_group)

    [record_out] = _lean(session, score_set)

    assert record_out.assay_level == "protein"
    assert record_out.assay_level_digest == "prot-digest"
    assert record_out.clingen_allele_id == "PA9"
    # Only the protein slot; cdna/genomic stay null despite the candidate fan-out being linked.
    assert record_out.mapped == MappedTriple(
        protein=HgvsField(hgvs="NP_000537.3:p.Ala406Thr", position=406, ref="Ala", alt="Thr")
    )


@pytest.mark.integration
def test_unwritten_measured_group_serves_an_empty_triple(session, setup_lib_db_with_score_set):
    """Between mapping and the projection step the authoritative link has no group: the triple is empty,
    even with a protein allele linked to the record. Still one row per variant."""
    score_set = setup_lib_db_with_score_set
    variant = _variant(session, score_set, 1, score=-2.3, hgvs_nt="c.1A>T")
    record = _record(session, variant, assay_level="cdna", hgvs_assay_level="NM_000546.6:c.1216G>A")
    measured = _allele(session, "cdna-digest", level="cdna", clingen_allele_id="CA123")
    protein = _allele(session, "prot-digest", level="protein", hgvs_p="NP_000537.3:p.Ala406Thr")
    _link(session, record, measured, is_authoritative=True)  # projection_group defaults to None
    _link(session, record, protein, is_authoritative=False)

    [record_out] = _lean(session, score_set)

    assert record_out.assay_level == "cdna"
    assert record_out.mapped == MappedTriple()


@pytest.mark.integration
def test_genomic_assay_serves_a_coding_projection_with_no_allele(session, setup_lib_db_with_score_set):
    """An intronic genomic change has a coding coordinate but no cdna VRS allele: the cdna slot comes off the
    measured group's string alone, and the protein slot stays null (no consequence)."""
    score_set = setup_lib_db_with_score_set
    variant = _variant(session, score_set, 1, hgvs_nt="g.7676154C>T")
    record = _record(session, variant, assay_level="genomic", hgvs_assay_level="NC_000017.11:g.7676154C>T")
    measured = _allele(session, "gen-digest", level="genomic", hgvs_g="NC_000017.11:g.7676154C>T")
    measured_group = _group(session, record, hgvs_c="NM_000465.4:c.123+5A>G", hgvs_g="NC_000017.11:g.7676154C>T")
    _link(session, record, measured, is_authoritative=True, group=measured_group)

    [record_out] = _lean(session, score_set)

    assert record_out.mapped == MappedTriple(
        genomic=HgvsField(hgvs="NC_000017.11:g.7676154C>T", position=7676154, ref="C", alt="T"),
        cdna=HgvsField(hgvs="NM_000465.4:c.123+5A>G"),
    )


@pytest.mark.integration
def test_hgvs_string_rides_even_when_unparseable(session, setup_lib_db_with_score_set):
    """The canonical string is always present; a splice/multivariant expression simply carries no block."""
    score_set = setup_lib_db_with_score_set
    variant = _variant(session, score_set, 1, hgvs_nt="NM_000546.6:c.[197A>G;472T>C]", hgvs_splice="c.122-6T>A")
    record = _record(session, variant, assay_level="cdna", hgvs_assay_level="c.76_78del")
    measured = _allele(session, "cdna-digest", level="cdna")
    _link(session, record, measured, is_authoritative=True, group=_group(session, record, hgvs_c="c.76_78del"))

    [record_out] = _lean(session, score_set)

    # Multivariant, intronic, and indel expressions are all string-only (no position/ref/alt block).
    assert record_out.hgvs_nt == HgvsField(hgvs="NM_000546.6:c.[197A>G;472T>C]")
    assert record_out.hgvs_nt.position is None
    assert record_out.hgvs_splice == HgvsField(hgvs="c.122-6T>A")
    # The measured cdna slot carries the (unparseable) indel string alone.
    assert record_out.mapped.cdna == HgvsField(hgvs="c.76_78del")


@pytest.mark.integration
def test_unmapped_variant_has_null_mapped_fields(session, setup_lib_db_with_score_set):
    """A variant with no live mapping record keeps its submitted HGVS + score but null mapped fields."""
    score_set = setup_lib_db_with_score_set
    variant = _variant(session, score_set, 1, score=0.5, hgvs_nt="c.1A>T", hgvs_pro="p.Thr1Ser")

    [record_out] = _lean(session, score_set)

    assert record_out.variant_urn == variant.urn
    assert record_out.score == 0.5
    assert record_out.hgvs_nt == HgvsField(hgvs="c.1A>T", position=1, ref="A", alt="T")
    assert record_out.consequence is None
    assert record_out.clingen_allele_id is None
    assert record_out.assay_level_digest is None
    assert record_out.assay_level is None
    assert record_out.mapped == MappedTriple()  # empty triple — no slots populated


@pytest.mark.integration
def test_scores_match_score_from_variant_data_for_any_stored_shape(session, setup_lib_db_with_score_set):
    """The view reads only the score's text in SQL, which must agree with reading the whole ``data`` column."""
    score_set = setup_lib_db_with_score_set
    cases = [
        ({"score_data": {"score": -2.3}}, -2.3),
        ({"score_data": {"score": 0}}, 0.0),
        ({"score_data": {"score": 0.1 + 0.2}}, 0.1 + 0.2),
        ({"score_data": {"score": 1e-300}}, 1e-300),
        ({"score_data": {"score": "1.5"}}, 1.5),
        ({"score_data": {"score": "NA"}}, None),
        ({"score_data": {"score": ""}}, None),
        ({"score_data": {"score": True}}, None),
        ({"score_data": {"score": False}}, None),
        ({"score_data": {"score": None}}, None),
        ({"score_data": {"score": [1]}}, None),
        ({"score_data": {}}, None),
        ({"score_data": "1.5"}, None),
        ({"count_data": {"score": 1}}, None),
        ([], None),
    ]
    for n, (data, _) in enumerate(cases, start=1):
        _variant(session, score_set, n).data = data
    session.commit()

    scores = [record.score for record in _lean(session, score_set)]

    assert scores == [expected for _, expected in cases]
    assert scores == [score_from_variant_data(data) for data, _ in cases]


@pytest.mark.integration
def test_no_vep_consequence_is_none(session, setup_lib_db_with_score_set):
    """A mapped variant with no live VEP consequence has consequence None but keeps its digest + mapped HGVS."""
    score_set = setup_lib_db_with_score_set
    variant = _variant(session, score_set, 1, hgvs_nt="c.1A>T")
    record = _record(session, variant, assay_level="cdna", hgvs_assay_level="NM_000546.6:c.1216G>A")
    measured = _allele(session, "cdna-digest", level="cdna")
    _link(
        session, record, measured, is_authoritative=True, group=_group(session, record, hgvs_c="NM_000546.6:c.1216G>A")
    )

    [record_out] = _lean(session, score_set)

    assert record_out.consequence is None
    assert record_out.assay_level_digest == "cdna-digest"
    assert record_out.mapped.cdna == HgvsField(hgvs="NM_000546.6:c.1216G>A", position=1216, ref="G", alt="A")


@pytest.mark.integration
def test_ordered_by_variant_number(session, setup_lib_db_with_score_set):
    """Records come back ordered by the integer after '#', not insertion or lexical order."""
    score_set = setup_lib_db_with_score_set
    for suffix in (10, 2, 1):
        _variant(session, score_set, suffix, score=float(suffix))

    records = _lean(session, score_set)

    assert [r.variant_urn for r in records] == [f"{score_set.urn}#{n}" for n in (1, 2, 10)]


@pytest.mark.integration
def test_get_lean_score_set_variants_batches_in_variant_number_order(session, setup_lib_db_with_score_set):
    """The records arrive in batches of at most ``batch_size``, and the batches keep variant-number order."""
    score_set = setup_lib_db_with_score_set
    for suffix in (5, 3, 1, 4, 2):
        _variant(session, score_set, suffix, score=float(suffix))

    batches = list(get_lean_score_set_variants(session, score_set, batch_size=2))

    assert [[r.variant_urn for r in batch] for batch in batches] == [
        [f"{score_set.urn}#1", f"{score_set.urn}#2"],
        [f"{score_set.urn}#3", f"{score_set.urn}#4"],
        [f"{score_set.urn}#5"],
    ]


@pytest.mark.integration
def test_as_of_reconstructs_the_historical_assay_level(session, setup_lib_db_with_score_set):
    """A re-map retires the old record and inserts a new one; as_of reconstructs the mapped layer live at
    a past instant, while the immutable submitted HGVS and score are unaffected."""
    score_set = setup_lib_db_with_score_set
    variant = _variant(session, score_set, 1, score=-2.3, hgvs_nt="c.1A>T")

    old_record = _record(session, variant, assay_level="cdna", hgvs_assay_level="NM_000546.6:c.1216G>A", valid_from=T0)
    old_allele = _allele(session, "old-digest", level="cdna")
    _link(
        session,
        old_record,
        old_allele,
        is_authoritative=True,
        group=_group(session, old_record, hgvs_c="NM_000546.6:c.1216G>A", valid_from=T0),
        valid_from=T0,
    )
    old_record.retire(session, at=T1)  # cascades to the link via __retire_cascade__

    new_record = _record(session, variant, assay_level="cdna", hgvs_assay_level="NM_000546.6:c.500A>T", valid_from=T1)
    new_allele = _allele(session, "new-digest", level="cdna")
    _link(
        session,
        new_record,
        new_allele,
        is_authoritative=True,
        group=_group(session, new_record, hgvs_c="NM_000546.6:c.500A>T", valid_from=T1),
        valid_from=T1,
    )
    session.commit()

    [current] = _lean(session, score_set)
    assert current.assay_level_digest == "new-digest"
    assert current.mapped.cdna == HgvsField(hgvs="NM_000546.6:c.500A>T", position=500, ref="A", alt="T")

    [historical] = _lean(session, score_set, as_of=T1 - timedelta(days=1))
    assert historical.assay_level_digest == "old-digest"
    assert historical.mapped.cdna == HgvsField(hgvs="NM_000546.6:c.1216G>A", position=1216, ref="G", alt="A")
    # Submitted HGVS and score are immutable — unaffected by as_of.
    assert historical.hgvs_nt == HgvsField(hgvs="c.1A>T", position=1, ref="A", alt="T")
    assert historical.score == -2.3

    # Before anything was mapped, the variant still appears with null mapped fields.
    [pre_mapping] = _lean(session, score_set, as_of=T0 - timedelta(days=1))
    assert pre_mapping.assay_level_digest is None
    assert pre_mapping.assay_level is None
    assert pre_mapping.mapped == MappedTriple()


@pytest.mark.integration
@pytest.mark.parametrize("as_of", [None, T2], ids=["current", "as_of"])
def test_per_variant_lookups_cannot_become_whole_table_reads(session, setup_lib_db_with_score_set, as_of):
    """With nested loops and sequential scans disabled, every read of the per-variant tables must still be
    keyed on the outer row: the query must not be able to turn into a hash join over the whole table."""
    score_set = setup_lib_db_with_score_set
    variant = _variant(session, score_set, 1, score=-2.3, hgvs_nt="c.1A>T")
    record = _record(session, variant, assay_level="cdna", hgvs_assay_level="NM_000546.6:c.1216G>A", valid_from=T0)
    measured = _allele(session, "cdna-digest", level="cdna")
    genomic = _allele(session, "gen-digest", level="genomic", hgvs_g="NC_000017.11:g.7676154C>T")
    protein = _allele(session, "prot-digest", level="protein", hgvs_p="NP_000537.3:p.Ala406Thr")
    measured_group = _group(
        session,
        record,
        hgvs_c="NM_000546.6:c.1216G>A",
        hgvs_g="NC_000017.11:g.7676154C>T",
        hgvs_p="NP_000537.3:p.Ala406Thr",
        valid_from=T0,
    )
    _link(session, record, measured, is_authoritative=True, group=measured_group, valid_from=T0)
    _link(session, record, genomic, is_authoritative=False, group=measured_group, valid_from=T0)
    _link(session, record, protein, is_authoritative=False, group=measured_group, valid_from=T0)

    with captured_statements(session) as captured:
        _lean(session, score_set, as_of=as_of)
    [(statement, parameters)] = [(s, p) for s, p in captured if "FROM variants" in s]

    assert (
        unkeyed_scans(
            session,
            statement,
            parameters,
            {"mapping_records": "variant_id", "mapping_record_alleles": "mapping_record_id"},
        )
        == []
    )

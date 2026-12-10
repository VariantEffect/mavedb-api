# ruff: noqa: E402
"""Integration tests for the ClinGen-allele measurements list (``lib/allele_measurements.py``).

These pin the model: measurements aggregate the **cross-layer equivalence class** (co-membership in the
mapping/RT link graph), not one exact allele, and *which* allele anchors it determines the direct/related
split (a CA anchors on the nt alleles → nt measurements are direct, the protein consequence and the sibling
nt encodings are related; a PA anchors on the protein → protein measurements are direct, the nt encodings
related). Also: the protein apex reaches a consequence whose assay isn't reverse-translated (with its
cardinality/provenance instrumentation), the two authorization gates (score-set READ hides the measurement;
calibration READ withholds only the inline classification) exercised through the real ``has_permission``,
superseded opt-in, and the default ordering (direct-first, strongest evidence, pathogenic-biased).
"""

import logging

import pytest

pytest.importorskip("psycopg2")

from datetime import date

from mavedb.lib.allele_measurements import (
    AlleleMeasurement,
    _ordering_key,
    _resolve_protein_apex,
    get_allele_measurements,
)
from mavedb.lib.logging.context import logging_context_scope
from mavedb.lib.mondo import get_generic_disease_term
from mavedb.lib.types.authentication import UserData
from mavedb.models.allele import Allele
from mavedb.models.enums.measurement_relationship import MeasurementRelationship
from mavedb.models.mapping_record import MappingRecord
from mavedb.models.mapping_record_allele import MappingRecordAllele
from mavedb.models.score_calibration import ScoreCalibration
from mavedb.models.score_calibration_functional_classification import ScoreCalibrationFunctionalClassification
from mavedb.models.score_set import ScoreSet
from mavedb.models.user import User
from mavedb.models.variant import Variant
from tests.helpers.constants import EXTRA_USER, TEST_MINIMAL_VARIANT, TEST_SEQ_SCORESET, TEST_USER
from tests.helpers.util.publication import mark_published
from tests.helpers.util.query_plan import captured_statements


def _user(session, username):
    return session.query(User).filter(User.username == username).one()


def _user_data(session, username=TEST_USER["username"]):
    """A ``UserData`` for a seeded user — the currency ``has_permission`` reads. ``None`` is anonymous."""
    return UserData(user=_user(session, username), active_roles=[])


def _variant(session, score_set, suffix, *, data=None, hgvs_nt=None, hgvs_pro=None):
    variant = Variant(
        urn=f"{score_set.urn}#{suffix}",
        score_set_id=score_set.id,
        data=data if data is not None else TEST_MINIMAL_VARIANT["data"],
        hgvs_nt=hgvs_nt,
        hgvs_pro=hgvs_pro,
        creation_date=TEST_MINIMAL_VARIANT["creation_date"],
        modification_date=TEST_MINIMAL_VARIANT["modification_date"],
    )
    session.add(variant)
    session.commit()
    return variant


def _allele(session, digest, *, level="cdna", clingen_allele_id=None):
    allele = Allele(vrs_digest=digest, level=level, clingen_allele_id=clingen_allele_id)
    session.add(allele)
    session.commit()
    return allele


def _record(session, variant, *, assay_level="cdna", hgvs_assay_level=None):
    record = MappingRecord(
        variant_id=variant.id,
        score_set_id=variant.score_set_id,
        assay_level=assay_level,
        hgvs_assay_level=hgvs_assay_level,
        mapping_api_version="test.0.0",
    )
    session.add(record)
    session.commit()
    return record


def _link(session, record, allele, *, is_authoritative=False):
    session.add(
        MappingRecordAllele(
            mapping_record_id=record.id,
            score_set_id=record.score_set_id,
            allele_id=allele.id,
            is_authoritative=is_authoritative,
        )
    )
    session.commit()


def _calibration(
    session,
    score_set,
    *,
    variants,
    functional="abnormal",
    oddspaths_ratio=None,
    primary=True,
    private=False,
    investigator_provided=False,
    research_use_only=False,
    supersedes=None,
):
    user = _user(session, TEST_USER["username"])
    calibration = ScoreCalibration(
        score_set_id=score_set.id,
        title="cal",
        primary=primary,
        private=private,
        investigator_provided=investigator_provided,
        research_use_only=research_use_only,
        superseded_calibration=supersedes,
        disease_term=get_generic_disease_term(session),
        created_by_id=user.id,
        modified_by_id=user.id,
    )
    session.add(calibration)
    session.commit()
    fc = ScoreCalibrationFunctionalClassification(
        calibration_id=calibration.id,
        label=functional,
        functional_classification=functional,
        oddspaths_ratio=oddspaths_ratio,
    )
    fc.variants = variants
    session.add(fc)
    session.commit()
    return calibration


def _second_score_set(
    session, base, urn, *, owner_username=TEST_USER["username"], private=True, superseded_score_set_id=None
):
    """A sibling score set in the same experiment — for cross-score-set, private, and supersession tests.
    ``superseded_score_set_id`` set on this (newer) row makes it the superseding version of that older
    set (``older.superseding_score_set`` resolves back here)."""
    owner = _user(session, owner_username)
    scaffold = TEST_SEQ_SCORESET.copy()
    scaffold.pop("target_genes", None)
    score_set = ScoreSet(
        **scaffold,
        urn=urn,
        experiment_id=base.experiment_id,
        licence_id=base.licence_id,
        superseded_score_set_id=superseded_score_set_id,
    )
    score_set.created_by = owner
    score_set.modified_by = owner
    session.add(score_set)
    if not private:
        session.flush()
        mark_published(session, score_set)
    session.commit()
    session.refresh(score_set)
    return score_set


def _seed_two_level_pair(session, score_set):
    """One nt change (CA123) and its protein consequence (PA9), each measured in its own assay, with the
    other level riding as a member — the minimal shape that exercises the direct/related asymmetry."""
    nt = _allele(session, "nt-N", level="cdna", clingen_allele_id="CA123")
    prot = _allele(session, "prot-P", level="protein", clingen_allele_id="PA9")

    nt_measured = _variant(session, score_set, 1, data={"score_data": {"score": -2.0}}, hgvs_nt="c.1A>T")
    nt_record = _record(session, nt_measured, assay_level="cdna", hgvs_assay_level="NM_0:c.1A>T")
    _link(session, nt_record, nt, is_authoritative=True)
    _link(session, nt_record, prot)

    protein_measured = _variant(session, score_set, 2, data={"score_data": {"score": 1.0}}, hgvs_pro="p.Met1Leu")
    protein_record = _record(session, protein_measured, assay_level="protein", hgvs_assay_level="NP_0:p.Met1Leu")
    _link(session, protein_record, prot, is_authoritative=True)
    _link(session, protein_record, nt)

    return nt_measured, protein_measured


@pytest.mark.integration
def test_ca_entry_aggregates_direct_and_related(session, setup_lib_db_with_score_set):
    """A CA page: the nt measurement is direct (assayed at this change); the protein measurement of its
    consequence is related, labeled ``protein_consequence``, each carrying its own measured level."""
    score_set = setup_lib_db_with_score_set
    nt_measured, protein_measured = _seed_two_level_pair(session, score_set)

    result = get_allele_measurements(session, "CA123", user_data=_user_data(session))

    by_urn = {m.variant_urn: m for m in result}
    assert set(by_urn) == {nt_measured.urn, protein_measured.urn}
    assert (by_urn[nt_measured.urn].relationship, by_urn[nt_measured.urn].assay_level) == ("direct", "cdna")
    assert (by_urn[protein_measured.urn].relationship, by_urn[protein_measured.urn].assay_level) == (
        "protein_consequence",
        "protein",
    )
    # Assay HGVS pair rides through (mapped reference + submitted target).
    assert by_urn[nt_measured.urn].assay_level_hgvs == "NM_0:c.1A>T"
    assert by_urn[nt_measured.urn].submitted_hgvs == "c.1A>T"
    assert by_urn[protein_measured.urn].submitted_hgvs == "p.Met1Leu"


@pytest.mark.integration
def test_pa_entry_swaps_direct_and_related(session, setup_lib_db_with_score_set):
    """The same data anchored on the PA: the protein measurement is now direct and the nt measurement is
    the related ``nucleotide_encoding`` — the asymmetry is purely which allele anchors the co-membership."""
    score_set = setup_lib_db_with_score_set
    nt_measured, protein_measured = _seed_two_level_pair(session, score_set)

    result = get_allele_measurements(session, "PA9", user_data=_user_data(session))

    by_urn = {m.variant_urn: m for m in result}
    assert set(by_urn) == {nt_measured.urn, protein_measured.urn}
    assert by_urn[protein_measured.urn].relationship == "direct"
    assert by_urn[nt_measured.urn].relationship == "nucleotide_encoding"


@pytest.mark.integration
def test_sibling_nt_shown_on_ca_page(session, setup_lib_db_with_score_set):
    """Reverse translation links every record to its full synonymous nt set, so a sibling nt change's record
    links the anchor allele directly and the sibling shows on the CA page as ``nucleotide_encoding`` (after
    the direct measurement). Both nt changes also show on the shared protein's PA page as encodings."""
    score_set = setup_lib_db_with_score_set
    nt1 = _allele(session, "nt-1", level="cdna", clingen_allele_id="CA111")
    nt2 = _allele(session, "nt-2", level="cdna", clingen_allele_id="CA222")
    prot = _allele(session, "prot-P", level="protein", clingen_allele_id="PA9")

    # Real RT linking: each record links its authoritative nt allele, the sibling nt allele (an RT
    # candidate), and the shared protein consequence.
    a = _variant(session, score_set, 1, data={"score_data": {"score": 1.0}})
    ra = _record(session, a, assay_level="cdna")
    _link(session, ra, nt1, is_authoritative=True)
    _link(session, ra, nt2)
    _link(session, ra, prot)

    c = _variant(session, score_set, 2, data={"score_data": {"score": 1.0}})
    rc = _record(session, c, assay_level="cdna")
    _link(session, rc, nt2, is_authoritative=True)
    _link(session, rc, nt1)
    _link(session, rc, prot)

    ca_page = get_allele_measurements(session, "CA111", user_data=_user_data(session))
    assert {m.variant_urn: m.relationship for m in ca_page} == {a.urn: "direct", c.urn: "nucleotide_encoding"}
    # Direct precedes the sibling encoding.
    assert [m.variant_urn for m in ca_page] == [a.urn, c.urn]

    pa_page = get_allele_measurements(session, "PA9", user_data=_user_data(session))
    assert {m.variant_urn for m in pa_page} == {a.urn, c.urn}
    assert all(m.relationship == "nucleotide_encoding" for m in pa_page)


@pytest.mark.integration
def test_resolve_protein_apex_single(session, setup_lib_db_with_score_set):
    """The resolver returns the one protein consequence co-membered with the anchor nt allele, its PAID,
    and no unregistered rows."""
    score_set = setup_lib_db_with_score_set
    nt = _allele(session, "nt-N", level="cdna", clingen_allele_id="CA123")
    prot = _allele(session, "prot-P", level="protein", clingen_allele_id="PA9")
    v = _variant(session, score_set, 1, data={"score_data": {"score": 1.0}})
    r = _record(session, v, assay_level="cdna")
    _link(session, r, nt, is_authoritative=True)
    _link(session, r, prot)

    apex = _resolve_protein_apex(session, [nt.id], as_of=None, score_set_ids={score_set.id})
    assert apex.allele_ids == [prot.id]
    assert apex.caids == ["PA9"]
    assert apex.unregistered == 0


@pytest.mark.integration
def test_resolve_protein_apex_unregistered(session, setup_lib_db_with_score_set):
    """An apex protein allele with no CAID yet counts toward ``unregistered`` and contributes no PAID."""
    score_set = setup_lib_db_with_score_set
    nt = _allele(session, "nt-N", level="cdna", clingen_allele_id="CA123")
    prot = _allele(session, "prot-P", level="protein", clingen_allele_id=None)
    v = _variant(session, score_set, 1, data={"score_data": {"score": 1.0}})
    r = _record(session, v, assay_level="cdna")
    _link(session, r, nt, is_authoritative=True)
    _link(session, r, prot)

    apex = _resolve_protein_apex(session, [nt.id], as_of=None, score_set_ids={score_set.id})
    assert apex.allele_ids == [prot.id]
    assert apex.caids == []
    assert apex.unregistered == 1


@pytest.mark.integration
def test_widening_ambiguous_apex_is_loud(session, setup_lib_db_with_score_set, caplog):
    """An anchor whose nt change is co-membered with two *different* protein apexes (a divergent walk) is
    surfaced loudly: a warning naming the conflicting PAIDs, and ``apex_paid_count == 2`` in the request
    log."""
    score_set = setup_lib_db_with_score_set
    nt = _allele(session, "nt-N", level="cdna", clingen_allele_id="CA123")
    prot1 = _allele(session, "prot-1", level="protein", clingen_allele_id="PA1")
    prot2 = _allele(session, "prot-2", level="protein", clingen_allele_id="PA2")

    # nt is the measured allele of r1 (→ PA1) and a derived member of r2 (→ PA2): the same nt change
    # resolving to two protein consequences.
    v1 = _variant(session, score_set, 1, data={"score_data": {"score": 1.0}})
    r1 = _record(session, v1, assay_level="cdna")
    _link(session, r1, nt, is_authoritative=True)
    _link(session, r1, prot1)

    v2 = _variant(session, score_set, 2, data={"score_data": {"score": 1.0}}, hgvs_pro="p.Met1Leu")
    r2 = _record(session, v2, assay_level="protein")
    _link(session, r2, prot2, is_authoritative=True)
    _link(session, r2, nt)

    with logging_context_scope() as context:
        with caplog.at_level(logging.WARNING, logger="mavedb.lib.allele_measurements"):
            get_allele_measurements(session, "CA123", user_data=_user_data(session))
        assert context["apex_paid_count"] == 2

    assert any("PA1" in rec.message and "PA2" in rec.message for rec in caplog.records)


@pytest.mark.integration
def test_widening_provenance_apex_only_unresolved(session, setup_lib_db_with_score_set):
    """A protein measurement reached only through the apex, whose own record carries no derived link, is
    counted apex-only-unresolved; giving that record a derived link of its own drops the count."""
    score_set = setup_lib_db_with_score_set
    nt = _allele(session, "nt-N", level="cdna", clingen_allele_id="CA123")
    prot = _allele(session, "prot-P", level="protein", clingen_allele_id="PA9")

    # nt measurement: RT ran — its record links nt (authoritative) and the protein consequence.
    nt_measured = _variant(session, score_set, 1, data={"score_data": {"score": 1.0}}, hgvs_nt="c.1A>T")
    nt_record = _record(session, nt_measured, assay_level="cdna")
    _link(session, nt_record, nt, is_authoritative=True)
    _link(session, nt_record, prot)

    # protein measurement: RT has NOT run — its record links only its authoritative protein allele.
    protein_measured = _variant(session, score_set, 2, data={"score_data": {"score": 1.0}}, hgvs_pro="p.Met1Leu")
    protein_record = _record(session, protein_measured, assay_level="protein")
    _link(session, protein_record, prot, is_authoritative=True)

    with logging_context_scope() as context:
        result = get_allele_measurements(session, "CA123", user_data=_user_data(session))
        # Both surface via the apex; the protein measurement is the apex-only-unresolved one.
        assert {m.variant_urn for m in result} == {nt_measured.urn, protein_measured.urn}
        assert context["measurements_protein_consequence"] == 1
        assert context["measurements_apex_only_unresolved"] == 1

    # Once the protein record gains a derived (non-authoritative) link of its own, it is resolved.
    _link(session, protein_record, nt)
    with logging_context_scope() as context:
        get_allele_measurements(session, "CA123", user_data=_user_data(session))
        assert context["measurements_apex_only_unresolved"] == 0


@pytest.mark.integration
def test_ca_page_reaches_apex_only_protein_consequence(session, setup_lib_db_with_score_set):
    """The variant page (no siblings) reaches a protein measurement of the anchor's consequence even when
    that measurement's record has no nt link of its own (RT never ran on its score set) — through the
    shared apex — and publishes the apex provenance to the request log."""
    score_set = setup_lib_db_with_score_set
    nt = _allele(session, "nt-N", level="cdna", clingen_allele_id="CA123")
    prot = _allele(session, "prot-P", level="protein", clingen_allele_id="PA9")

    # nt measurement: RT ran — its record links nt (authoritative) and the protein consequence.
    nt_measured = _variant(session, score_set, 1, data={"score_data": {"score": -2.0}}, hgvs_nt="c.1A>T")
    nt_record = _record(session, nt_measured, assay_level="cdna")
    _link(session, nt_record, nt, is_authoritative=True)
    _link(session, nt_record, prot)

    # protein measurement: RT has NOT run — its record links only its authoritative protein allele.
    protein_measured = _variant(session, score_set, 2, data={"score_data": {"score": 1.0}}, hgvs_pro="p.Met1Leu")
    protein_record = _record(session, protein_measured, assay_level="protein")
    _link(session, protein_record, prot, is_authoritative=True)

    with logging_context_scope() as context:
        result = get_allele_measurements(session, "CA123", user_data=_user_data(session))
        by_urn = {m.variant_urn: m for m in result}
        # Reached through the apex despite no nt link on the protein measurement's record.
        assert set(by_urn) == {nt_measured.urn, protein_measured.urn}
        assert by_urn[protein_measured.urn].relationship == "protein_consequence"
        # The page path now widens, so it emits the apex instrumentation.
        assert context["apex_paid_count"] == 1
        assert context["measurements_apex_only_unresolved"] == 1


@pytest.mark.integration
def test_private_score_set_measurement_excluded(session, setup_lib_db_with_score_set):
    """Score-set READ gates inclusion: a measurement in a score set the caller cannot read never leaks,
    even though it links the same (public, content-addressed) allele."""
    score_set = setup_lib_db_with_score_set  # private, owned by TEST_USER
    other = _second_score_set(session, score_set, "urn:mavedb:00000002-a-1", owner_username=EXTRA_USER["username"])
    nt = _allele(session, "nt-N", level="cdna", clingen_allele_id="CA123")

    visible = _variant(session, score_set, 1, data={"score_data": {"score": 1.0}})
    _link(session, _record(session, visible, assay_level="cdna"), nt, is_authoritative=True)
    hidden = _variant(session, other, 1, data={"score_data": {"score": 1.0}})
    _link(session, _record(session, hidden, assay_level="cdna"), nt, is_authoritative=True)

    result = get_allele_measurements(session, "CA123", user_data=_user_data(session))  # TEST_USER
    assert {m.variant_urn for m in result} == {visible.urn}


@pytest.mark.integration
@pytest.mark.parametrize("ca_also_measured_publicly", [False, True])
def test_protein_consequence_reached_only_through_unreadable_score_set_is_withheld(
    session, setup_lib_db_with_score_set, ca_also_measured_publicly
):
    """A protein consequence that only an unreadable score set's mapping links to the CA must not pull in
    public measurements of that protein change: they would disclose the private record."""
    private = setup_lib_db_with_score_set  # private, owned by TEST_USER
    public = _second_score_set(session, private, "urn:mavedb:00000002-a-1", private=False)
    nt = _allele(session, "nt-N", level="cdna", clingen_allele_id="CA123")
    prot = _allele(session, "prot-P", level="protein", clingen_allele_id="PA9")

    # The private score set's reverse translation is the only record linking CA123 to PA9.
    private_measured = _variant(session, private, 1, data={"score_data": {"score": -2.0}}, hgvs_nt="c.1A>T")
    private_record = _record(session, private_measured, assay_level="cdna")
    _link(session, private_record, nt, is_authoritative=True)
    _link(session, private_record, prot)

    # A public protein assay of PA9, with no reverse translation of its own.
    public_protein = _variant(session, public, 1, data={"score_data": {"score": 1.0}}, hgvs_pro="p.Met1Leu")
    _link(session, _record(session, public_protein, assay_level="protein"), prot, is_authoritative=True)

    expected: set[str] = set()
    if ca_also_measured_publicly:
        # CA123 is itself readable through the public set, but that record doesn't reach PA9.
        public_nt = _variant(session, public, 2, data={"score_data": {"score": 0.5}}, hgvs_nt="c.1A>T")
        _link(session, _record(session, public_nt, assay_level="cdna"), nt, is_authoritative=True)
        expected = {public_nt.urn}

    with logging_context_scope():
        result = get_allele_measurements(session, "CA123", user_data=None)

    assert {m.variant_urn for m in result} == expected


@pytest.mark.integration
def test_calibration_gate_withholds_classification(session, setup_lib_db_with_score_set):
    """Calibration READ gates only the inline classification: on a public score set with a private
    calibration, an anonymous caller still sees the measurement but its classification is withheld, while
    the owner sees both."""
    score_set = setup_lib_db_with_score_set
    public = _second_score_set(session, score_set, "urn:mavedb:00000002-a-1", private=False)
    nt = _allele(session, "nt-N", level="cdna", clingen_allele_id="CA123")
    variant = _variant(session, public, 1, data={"score_data": {"score": 1.0}})
    _link(session, _record(session, variant, assay_level="cdna"), nt, is_authoritative=True)
    # A private calibration is never primary (#893).
    _calibration(session, public, variants=[variant], functional="abnormal", private=True, primary=False)

    anonymous = get_allele_measurements(session, "CA123", user_data=None)
    assert len(anonymous) == 1
    assert anonymous[0].classification is None

    owner = get_allele_measurements(session, "CA123", user_data=_user_data(session))
    assert owner[0].classification is not None
    assert owner[0].classification.functional_classification.value == "abnormal"


@pytest.mark.integration
def test_preferred_classification_cascade_beats_strength(session, setup_lib_db_with_score_set):
    """With no primary calibration, the preference cascade dominates evidence strength: an
    investigator-provided calibration wins over a stronger non-RUO one and a stronger-still RUO one."""
    score_set = setup_lib_db_with_score_set
    nt = _allele(session, "nt-N", level="cdna", clingen_allele_id="CA123")
    variant = _variant(session, score_set, 1, data={"score_data": {"score": 1.0}})
    _link(session, _record(session, variant, assay_level="cdna"), nt, is_authoritative=True)

    _calibration(session, score_set, variants=[variant], primary=False, oddspaths_ratio=1000.0, research_use_only=True)
    _calibration(session, score_set, variants=[variant], primary=False, oddspaths_ratio=100.0)  # plain, non-RUO
    _calibration(session, score_set, variants=[variant], primary=False, oddspaths_ratio=2.0, investigator_provided=True)

    result = get_allele_measurements(session, "CA123", user_data=_user_data(session))

    # Investigator-provided (weakest) is chosen over the stronger non-RUO and RUO calibrations.
    assert result[0].classification.oddspaths_ratio == 2.0


@pytest.mark.integration
def test_preferred_classification_strongest_within_tier(session, setup_lib_db_with_score_set):
    """Within one cascade tier (here two plain non-RUO calibrations), the strongest evidence wins."""
    score_set = setup_lib_db_with_score_set
    nt = _allele(session, "nt-N", level="cdna", clingen_allele_id="CA123")
    variant = _variant(session, score_set, 1, data={"score_data": {"score": 1.0}})
    _link(session, _record(session, variant, assay_level="cdna"), nt, is_authoritative=True)

    _calibration(session, score_set, variants=[variant], primary=False, oddspaths_ratio=2.0)
    _calibration(session, score_set, variants=[variant], primary=False, oddspaths_ratio=100.0)

    result = get_allele_measurements(session, "CA123", user_data=_user_data(session))

    assert result[0].classification.oddspaths_ratio == 100.0


@pytest.mark.integration
def test_research_use_only_calibrations_are_excluded(session, setup_lib_db_with_score_set):
    """A research-use-only calibration is excluded from the cascade (even if it is the strongest
    evidence)."""
    score_set = setup_lib_db_with_score_set
    nt = _allele(session, "nt-N", level="cdna", clingen_allele_id="CA123")
    variant = _variant(session, score_set, 1, data={"score_data": {"score": 1.0}})
    _link(session, _record(session, variant, assay_level="cdna"), nt, is_authoritative=True)

    _calibration(session, score_set, variants=[variant], primary=False, oddspaths_ratio=100.0, research_use_only=True)
    _calibration(session, score_set, variants=[variant], primary=False, oddspaths_ratio=1000.0, research_use_only=True)

    result = get_allele_measurements(session, "CA123", user_data=_user_data(session))
    assert result[0].classification is None

    # Opted in, the RUO pick stands in, by the same cascade (strongest evidence within the tier).
    opted = get_allele_measurements(session, "CA123", user_data=_user_data(session), include_research_use_only=True)
    assert opted[0].classification.oddspaths_ratio == 1000.0
    assert opted[0].classification_is_research_use_only


@pytest.mark.integration
def test_research_use_only_classification_absent_when_a_preferred_call_exists(session, setup_lib_db_with_score_set):
    """The RUO fallback never displaces a non-RUO call, even when the RUO call
    is stronger."""
    score_set = setup_lib_db_with_score_set
    nt = _allele(session, "nt-N", level="cdna", clingen_allele_id="CA123")
    variant = _variant(session, score_set, 1, data={"score_data": {"score": 1.0}})
    _link(session, _record(session, variant, assay_level="cdna"), nt, is_authoritative=True)

    _calibration(session, score_set, variants=[variant], primary=False, oddspaths_ratio=1000.0, research_use_only=True)
    _calibration(session, score_set, variants=[variant], primary=False, oddspaths_ratio=2.0)

    result = get_allele_measurements(session, "CA123", user_data=_user_data(session), include_research_use_only=True)

    assert result[0].classification.oddspaths_ratio == 2.0
    assert not result[0].classification_is_research_use_only


@pytest.mark.integration
def test_research_use_only_classification_absent_when_a_clinical_calibration_leaves_the_variant_unclassified(
    session, setup_lib_db_with_score_set
):
    """A non-RUO calibration that doesn't classify the variant still blocks the RUO fallback: the clinical
    calibration's silence is its answer."""
    score_set = setup_lib_db_with_score_set
    nt = _allele(session, "nt-N", level="cdna", clingen_allele_id="CA123")
    variant = _variant(session, score_set, 1, data={"score_data": {"score": 1.0}})
    other = _variant(session, score_set, 2, data={"score_data": {"score": 1.0}})
    _link(session, _record(session, variant, assay_level="cdna"), nt, is_authoritative=True)

    _calibration(session, score_set, variants=[variant], primary=False, oddspaths_ratio=1000.0, research_use_only=True)
    _calibration(session, score_set, variants=[other], primary=True, oddspaths_ratio=2.0)

    result = get_allele_measurements(session, "CA123", user_data=_user_data(session), include_research_use_only=True)

    assert result[0].classification is None


@pytest.mark.integration
def test_research_use_only_classification_falls_back_past_a_clinical_calibration_without_classifications(
    session, setup_lib_db_with_score_set
):
    """A non-RUO calibration with no functional classifications can't classify anything, so it doesn't block the
    RUO fallback."""
    score_set = setup_lib_db_with_score_set
    nt = _allele(session, "nt-N", level="cdna", clingen_allele_id="CA123")
    variant = _variant(session, score_set, 1, data={"score_data": {"score": 1.0}})
    _link(session, _record(session, variant, assay_level="cdna"), nt, is_authoritative=True)

    _calibration(session, score_set, variants=[variant], primary=False, oddspaths_ratio=1000.0, research_use_only=True)
    empty = _calibration(session, score_set, variants=[], primary=True)
    for classification in empty.functional_classifications:
        session.delete(classification)
    session.commit()
    session.refresh(score_set)

    result = get_allele_measurements(session, "CA123", user_data=_user_data(session), include_research_use_only=True)

    assert result[0].classification.oddspaths_ratio == 1000.0
    assert result[0].classification_is_research_use_only


@pytest.mark.integration
def test_research_use_only_classification_falls_back_past_an_unreadable_clinical_calibration(
    session, setup_lib_db_with_score_set
):
    """A non-RUO calibration the caller can't read doesn't count, so the RUO fallback still shows."""
    public = _second_score_set(session, setup_lib_db_with_score_set, "urn:mavedb:00000002-a-1", private=False)
    nt = _allele(session, "nt-N", level="cdna", clingen_allele_id="CA123")
    variant = _variant(session, public, 1, data={"score_data": {"score": 1.0}})
    _link(session, _record(session, variant, assay_level="cdna"), nt, is_authoritative=True)

    _calibration(session, public, variants=[variant], primary=False, oddspaths_ratio=1000.0, research_use_only=True)
    _calibration(session, public, variants=[variant], primary=False, oddspaths_ratio=2.0, private=True)

    result = get_allele_measurements(session, "CA123", user_data=None, include_research_use_only=True)

    assert result[0].classification.oddspaths_ratio == 1000.0
    assert result[0].classification_is_research_use_only


@pytest.mark.integration
def test_research_use_only_classification_does_not_rank(session, setup_lib_db_with_score_set):
    """A measurement carrying only an RUO call ranks as unclassified: below one with a non-RUO call, however
    strong the RUO evidence."""
    score_set = setup_lib_db_with_score_set
    ruo_score_set = _second_score_set(session, score_set, "urn:mavedb:00000001-a-2", private=False)
    nt = _allele(session, "nt-N", level="cdna", clingen_allele_id="CA123")
    ruo_only = _variant(session, ruo_score_set, 1, data={"score_data": {"score": 1.0}})
    classified = _variant(session, score_set, 2, data={"score_data": {"score": 1.0}})
    _link(session, _record(session, ruo_only, assay_level="cdna"), nt, is_authoritative=True)
    _link(session, _record(session, classified, assay_level="cdna"), nt, is_authoritative=True)

    _calibration(
        session, ruo_score_set, variants=[ruo_only], primary=False, oddspaths_ratio=1000.0, research_use_only=True
    )
    _calibration(session, score_set, variants=[classified], primary=False, oddspaths_ratio=2.0)

    result = get_allele_measurements(session, "CA123", user_data=_user_data(session), include_research_use_only=True)

    assert [m.variant_urn for m in result] == [classified.urn, ruo_only.urn]
    assert result[1].classification_is_research_use_only


@pytest.mark.integration
@pytest.mark.parametrize(
    "replacement_private, expected_ratio",
    [(False, 2.0), (True, 100.0)],
    ids=["published_replacement", "draft_replacement"],
)
def test_get_allele_measurements_calibration_with_published_replacement_makes_no_call(
    session, setup_lib_db_with_score_set, replacement_private, expected_ratio
):
    """A calibration with a published replacement drops out of the cascade, even as primary; a draft replacement
    doesn't take its place yet."""
    score_set = setup_lib_db_with_score_set
    nt = _allele(session, "nt-N", level="cdna", clingen_allele_id="CA123")
    variant = _variant(session, score_set, 1, data={"score_data": {"score": 1.0}})
    _link(session, _record(session, variant, assay_level="cdna"), nt, is_authoritative=True)

    predecessor = _calibration(session, score_set, variants=[variant], primary=True, oddspaths_ratio=100.0)
    _calibration(
        session,
        score_set,
        variants=[variant],
        primary=False,
        oddspaths_ratio=2.0,
        private=replacement_private,
        supersedes=predecessor,
    )

    result = get_allele_measurements(session, "CA123", user_data=_user_data(session))

    assert result[0].classification.oddspaths_ratio == expected_ratio


@pytest.mark.integration
def test_get_allele_measurements_clinical_calibration_replaced_by_research_use_only_falls_back_to_replacement(
    session, setup_lib_db_with_score_set
):
    """A clinical calibration with a published replacement no longer blocks the RUO fallback, so a research use
    only replacement's call shows."""
    score_set = setup_lib_db_with_score_set
    nt = _allele(session, "nt-N", level="cdna", clingen_allele_id="CA123")
    variant = _variant(session, score_set, 1, data={"score_data": {"score": 1.0}})
    _link(session, _record(session, variant, assay_level="cdna"), nt, is_authoritative=True)

    predecessor = _calibration(session, score_set, variants=[variant], primary=False, oddspaths_ratio=2.0)
    _calibration(
        session,
        score_set,
        variants=[variant],
        primary=False,
        oddspaths_ratio=1000.0,
        research_use_only=True,
        supersedes=predecessor,
    )
    session.refresh(score_set)

    result = get_allele_measurements(session, "CA123", user_data=_user_data(session), include_research_use_only=True)

    assert result[0].classification.oddspaths_ratio == 1000.0
    assert result[0].classification_is_research_use_only


@pytest.mark.integration
def test_get_allele_measurements_query_count_does_not_grow_with_calibrations(session, setup_lib_db_with_score_set):
    """Each calibration's replacement decides whether it makes a call, so it's loaded with the calibrations rather
    than once per calibration."""
    score_set = setup_lib_db_with_score_set
    nt = _allele(session, "nt-N", level="cdna", clingen_allele_id="CA123")
    variant = _variant(session, score_set, 1, data={"score_data": {"score": 1.0}})
    _link(session, _record(session, variant, assay_level="cdna"), nt, is_authoritative=True)
    user_data = _user_data(session)

    def query_count():
        session.expire_all()
        with captured_statements(session) as statements:
            get_allele_measurements(session, "CA123", user_data=user_data)
        return len(statements)

    predecessor = _calibration(session, score_set, variants=[variant], primary=False)
    _calibration(session, score_set, variants=[variant], primary=False, supersedes=predecessor)
    with_one_version_chain = query_count()

    for _ in range(3):
        predecessor = _calibration(session, score_set, variants=[variant], primary=False)
        _calibration(session, score_set, variants=[variant], primary=False, supersedes=predecessor)

    assert query_count() == with_one_version_chain


@pytest.mark.integration
def test_superseded_excluded_by_default_included_opt_in(session, setup_lib_db_with_score_set):
    """Superseded measurements are current-tail-only by default; ``include_superseded`` opts in and they
    self-describe (``is_current`` false + the superseding score set's URN)."""
    score_set = setup_lib_db_with_score_set
    _second_score_set(session, score_set, "urn:mavedb:00000001-a-2", superseded_score_set_id=score_set.id)
    nt = _allele(session, "nt-N", level="cdna", clingen_allele_id="CA123")
    variant = _variant(session, score_set, 1, data={"score_data": {"score": 1.0}})
    _link(session, _record(session, variant, assay_level="cdna"), nt, is_authoritative=True)

    assert get_allele_measurements(session, "CA123", user_data=_user_data(session)) == []

    opted = get_allele_measurements(session, "CA123", user_data=_user_data(session), include_superseded=True)
    assert len(opted) == 1
    assert opted[0].is_current is False
    assert opted[0].superseded_by_score_set == "urn:mavedb:00000001-a-2"


@pytest.mark.integration
def test_unreadable_superseding_reads_as_current(session, setup_lib_db_with_score_set):
    """A superseding version the caller cannot read is not leaked — the measurement reads as current and
    is included by default."""
    score_set = setup_lib_db_with_score_set  # owned by TEST_USER
    _second_score_set(
        session,
        score_set,
        "urn:mavedb:00000001-a-2",
        owner_username=EXTRA_USER["username"],
        superseded_score_set_id=score_set.id,
    )
    nt = _allele(session, "nt-N", level="cdna", clingen_allele_id="CA123")
    variant = _variant(session, score_set, 1, data={"score_data": {"score": 1.0}})
    _link(session, _record(session, variant, assay_level="cdna"), nt, is_authoritative=True)

    result = get_allele_measurements(session, "CA123", user_data=_user_data(session))  # TEST_USER
    assert len(result) == 1
    assert result[0].is_current is True
    assert result[0].superseded_by_score_set is None


@pytest.mark.integration
def test_ordering_direct_first_then_strongest_pathogenic(session, setup_lib_db_with_score_set):
    """Default order: direct before related; within a group strongest evidence first, pathogenic before
    benign at equal magnitude; the unclassified related measurement sorts last."""
    score_set = setup_lib_db_with_score_set
    nt = _allele(session, "nt-N", level="cdna", clingen_allele_id="CA123")
    prot = _allele(session, "prot-P", level="protein", clingen_allele_id="PA9")

    strong_path = _variant(session, score_set, 1, data={"score_data": {"score": 1.0}})
    _link(session, _record(session, strong_path, assay_level="cdna"), nt, is_authoritative=True)
    _calibration(session, score_set, variants=[strong_path], functional="abnormal", oddspaths_ratio=100.0)

    strong_benign = _variant(session, score_set, 2, data={"score_data": {"score": 1.0}})
    _link(session, _record(session, strong_benign, assay_level="cdna"), nt, is_authoritative=True)
    _calibration(session, score_set, variants=[strong_benign], functional="normal", oddspaths_ratio=0.01)

    weak_path = _variant(session, score_set, 3, data={"score_data": {"score": 1.0}})
    _link(session, _record(session, weak_path, assay_level="cdna"), nt, is_authoritative=True)
    _calibration(session, score_set, variants=[weak_path], functional="abnormal", oddspaths_ratio=2.0)

    related = _variant(session, score_set, 4, data={"score_data": {"score": 1.0}})
    related_record = _record(session, related, assay_level="protein")
    _link(session, related_record, prot, is_authoritative=True)
    _link(session, related_record, nt)

    result = get_allele_measurements(session, "CA123", user_data=_user_data(session))

    assert [m.variant_urn for m in result] == [strong_path.urn, strong_benign.urn, weak_path.urn, related.urn]


@pytest.mark.integration
def test_unknown_clingen_id_returns_empty(session, setup_lib_db_with_score_set):
    assert get_allele_measurements(session, "CA000", user_data=_user_data(session)) == []


def _oddspaths_classification(ratio):
    """A transient functional classification carrying only an oddspaths ratio — enough for
    ``classification_evidence_strength`` (which reads ``acmg_classification`` [None here] then the ratio)
    to rank it, with no DB round-trip."""
    return ScoreCalibrationFunctionalClassification(oddspaths_ratio=ratio)


def _measurement(urn, *, relationship=MeasurementRelationship.direct, classification=None, is_current=True):
    """A transit ``AlleleMeasurement`` with just the fields ``_ordering_key`` reads; the rest are filler."""
    return AlleleMeasurement(
        variant_urn=urn,
        score=None,
        assay_level=None,
        relationship=relationship,
        assay_level_hgvs=None,
        submitted_hgvs=None,
        score_set_urn="",
        score_set_title="",
        classification=classification,
        classification_is_research_use_only=False,
        is_current=is_current,
        superseded_by_score_set=None,
    )


def test_ordering_key_ranks_every_dimension():
    """Pin the full precedence chain of ``_ordering_key`` as a pure unit (no DB, no calibration fixtures):
    current → direct → classified → strongest magnitude → pathogenic direction → most assay facts → newest
    published → urn.
    Each adjacent pair below differs by exactly the next-lower key, so sorting a shuffled copy must
    reproduce this exact order."""
    strong_path = _oddspaths_classification(100.0)  # magnitude |ln 100|, pathogenic
    strong_benign = _oddspaths_classification(0.01)  # equal magnitude, benign
    weak_path = _oddspaths_classification(2.0)  # smaller magnitude, pathogenic

    # (measurement, published_date, assay_fact_count), already in the expected ranked order.
    ranked = [
        (_measurement("u#1", classification=strong_path), date(2024, 1, 1), 0),  # strongest evidence, pathogenic
        (_measurement("u#2", classification=strong_benign), date(2024, 1, 1), 0),  # equal magnitude, benign loses
        (_measurement("u#3", classification=weak_path), date(2024, 1, 1), 0),  # weaker magnitude
        (_measurement("u#4", classification=None), date(2024, 1, 1), 3),  # unclassified; most assay facts leads
        (_measurement("u#5a", classification=None), date(2024, 6, 1), 0),  # fewer facts; newer published leads
        (_measurement("u#5b", classification=None), date(2024, 1, 1), 0),  # unclassified, older published
        (_measurement("u#5c", classification=None), date(2024, 1, 1), 0),  # same date → urn tiebreak
        (_measurement("u#6", relationship=MeasurementRelationship.protein_consequence), date(2024, 6, 1), 3),  # related
        (_measurement("u#7", is_current=False), date(2024, 6, 1), 3),  # superseded sorts last
    ]

    shuffled = [ranked[i] for i in (5, 0, 8, 7, 2, 4, 1, 6, 3)]
    ordered = sorted(shuffled, key=lambda entry: _ordering_key(*entry))

    assert [m.variant_urn for m, _, _ in ordered] == [m.variant_urn for m, _, _ in ranked]


def test_ordering_key_missing_published_date_sorts_after_dated():
    """A null published date is treated as oldest (``0`` ordinal), so a dated measurement leads an
    otherwise-identical undated one."""
    dated = (_measurement("u#dated"), date(2024, 1, 1), 0)
    undated = (_measurement("u#undated"), None, 0)

    ordered = sorted([undated, dated], key=lambda entry: _ordering_key(*entry))

    assert [m.variant_urn for m, _, _ in ordered] == ["u#dated", "u#undated"]

# ruff: noqa: E402
"""Integration tests for the variant-detail envelope assembly (``lib/variant_detail.py``).

These pin the composition: the flat assay fields (level, target/reference HGVS, digest, ClinGen id)
off the live record + authoritative allele; the spec-pure Cat-VRS + MaveDB mode/member-relations off
the on-the-fly builder; the digest-keyed annotation map; the per-calibration classifications
(primary first, filterable by visibility); scores/counts passthrough; and the ``is_current`` /
``superseded_by_score_set`` version standing. Cat-VRS/annotation internals are covered in their own suites — here
we assert they are wired in and keyed correctly.
"""

from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

pytest.importorskip("psycopg2")

from mavedb.lib.allele_detail import get_allele_detail
from mavedb.lib.allele_identity import AlleleDerivation
from mavedb.lib.annotation.context import load_annotation_context_inputs, variant_annotation_context
from mavedb.lib.mondo import get_generic_disease_term
from mavedb.lib.score_set_variants import HgvsField, MappedTriple
from mavedb.lib.variant_detail import get_variant_detail, load_variant_detail_inputs
from mavedb.models.allele import Allele
from mavedb.models.clinical_control import ClinvarControl
from mavedb.models.clinvar_allele_link import ClinvarAlleleLink
from mavedb.models.enums.submitted_level import SubmittedLevel
from mavedb.models.gnomad_allele_link import GnomadAlleleLink
from mavedb.models.gnomad_variant import GnomADVariant
from mavedb.models.mapping_record import MappingRecord
from mavedb.models.mapping_record_allele import MappingRecordAllele
from mavedb.models.projection_group import ProjectionGroup
from mavedb.models.score_calibration import ScoreCalibration
from mavedb.models.score_calibration_functional_classification import ScoreCalibrationFunctionalClassification
from mavedb.models.user import User
from mavedb.models.variant import Variant
from mavedb.models.vep_allele_consequence import VepAlleleConsequence
from tests.helpers.constants import TEST_MINIMAL_VARIANT, TEST_USER
from tests.helpers.util.query_plan import captured_statements

# A spec-valid post_mapped VRS Allele — the Cat-VRS builder hydrates this, so it must parse.
_VALID_DIGEST = "0123456789abcdefghijABCDEFGHIJ_-"


def _post_mapped() -> dict:
    return {
        "id": f"ga4gh:VA.{_VALID_DIGEST}",
        "type": "Allele",
        "state": {"type": "LiteralSequenceExpression", "sequence": "F"},
        "digest": _VALID_DIGEST,
        "location": {
            "id": f"ga4gh:SL.{_VALID_DIGEST}",
            "end": 6,
            "type": "SequenceLocation",
            "start": 5,
            "digest": _VALID_DIGEST,
            "sequenceReference": {
                "type": "SequenceReference",
                "label": "NP_000000.0",
                "refgetAccession": "SQ.0123456789abcdefghijABCDEFGHIJ_-",
            },
        },
    }


def _variant(
    session,
    score_set,
    suffix,
    *,
    data=None,
    hgvs_nt=None,
    hgvs_pro=None,
    submitted_level=None,
    pre_mapped_vrs=None,
    pre_mapped_vrs_digest=None,
):
    variant = Variant(
        urn=f"{score_set.urn}#{suffix}",
        score_set_id=score_set.id,
        data=data if data is not None else TEST_MINIMAL_VARIANT["data"],
        hgvs_nt=hgvs_nt,
        hgvs_pro=hgvs_pro,
        submitted_level=submitted_level,
        pre_mapped_vrs=pre_mapped_vrs,
        pre_mapped_vrs_digest=pre_mapped_vrs_digest,
        creation_date=TEST_MINIMAL_VARIANT["creation_date"],
        modification_date=TEST_MINIMAL_VARIANT["modification_date"],
    )
    session.add(variant)
    session.commit()
    return variant


def _allele(session, digest, *, level="cdna", clingen_allele_id=None, hgvs_g=None, hgvs_c=None, hgvs_p=None):
    allele = Allele(
        vrs_digest=digest,
        level=level,
        post_mapped=_post_mapped(),
        clingen_allele_id=clingen_allele_id,
        hgvs_g=hgvs_g,
        hgvs_c=hgvs_c,
        hgvs_p=hgvs_p,
    )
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


def _group(session, record, *, hgvs_c=None, hgvs_g=None, hgvs_p=None):
    group = ProjectionGroup(
        mapping_record_id=record.id, score_set_id=record.score_set_id, hgvs_c=hgvs_c, hgvs_g=hgvs_g, hgvs_p=hgvs_p
    )
    session.add(group)
    session.commit()
    return group


def _link(session, record, allele, *, is_authoritative=False, group=None):
    link = MappingRecordAllele(
        mapping_record_id=record.id,
        score_set_id=record.score_set_id,
        allele_id=allele.id,
        is_authoritative=is_authoritative,
        projection_group=group.id if group is not None else None,
    )
    session.add(link)
    session.commit()
    return link


def _vep(session, allele, value):
    session.add(
        VepAlleleConsequence(
            allele_id=allele.id, functional_consequence=value, source_version="116", access_date="2026-01-01"
        )
    )
    session.commit()


def _calibration(session, score_set, *, primary, classifications):
    """A calibration with functional classifications; each ``classifications`` entry is
    ``(functional, [variants...])`` and its m2m membership is set to those variants."""
    user = session.query(User).filter(User.username == TEST_USER["username"]).one()
    calibration = ScoreCalibration(
        score_set_id=score_set.id,
        title=f"cal-{'primary' if primary else 'secondary'}",
        primary=primary,
        private=False,
        disease_term=get_generic_disease_term(session),
        created_by_id=user.id,
        modified_by_id=user.id,
    )
    session.add(calibration)
    session.commit()
    for functional, variants in classifications:
        fc = ScoreCalibrationFunctionalClassification(
            calibration_id=calibration.id, label=functional, functional_classification=functional
        )
        fc.variants = variants
        session.add(fc)
    session.commit()
    return calibration


@pytest.mark.integration
def test_full_envelope_for_a_coding_assay(session, setup_lib_db_with_score_set):
    """Mode 1 (coding measured): flat assay fields off the record + authoritative allele, spec-pure
    Cat-VRS in projection mode, and a digest-keyed annotation map covering the linked alleles."""
    score_set = setup_lib_db_with_score_set
    variant = _variant(
        session, score_set, 1, data={"score_data": {"score": -2.3}}, hgvs_nt="c.1216G>A", hgvs_pro="p.Ala406Thr"
    )
    record = _record(session, variant, assay_level="cdna", hgvs_assay_level="NM_000546.6:c.1216G>A")
    measured = _allele(session, "cdna-digest", level="cdna", clingen_allele_id="CA123", hgvs_c="NM_000546.6:c.1216G>A")
    genomic = _allele(session, "gen-digest", level="genomic", hgvs_g="NC_000017.11:g.7676154C>T")
    protein = _allele(session, "prot-digest", level="protein", hgvs_p="NP_000537.3:p.Ala406Thr")
    # A synonymous cousin: an nt encoder of the same protein consequence in a *different* projection group
    # — a distinct, unmeasured variant carried by the reverse-translation fan.
    cousin = _allele(session, "cousin-digest", level="cdna", hgvs_c="NM_000546.6:c.1218C>T")
    # The measured group holds the measured cdna, its genomic projection, and the protein consequence; the
    # cousin is in its own candidate group.
    measured_group = _group(
        session,
        record,
        hgvs_c="NM_000546.6:c.1216G>A",
        hgvs_g="NC_000017.11:g.7676154C>T",
        hgvs_p="NP_000537.3:p.Ala406Thr",
    )
    _link(session, record, measured, is_authoritative=True, group=measured_group)
    _link(session, record, genomic, group=measured_group)
    _link(session, record, protein, group=measured_group)
    _link(session, record, cousin, group=_group(session, record, hgvs_c="NM_000546.6:c.1218C>T"))
    _vep(session, measured, "missense_variant")

    detail = get_variant_detail(session, variant)

    assert detail.mapped == MappedTriple(
        cdna=HgvsField(hgvs="NM_000546.6:c.1216G>A", position=1216, ref="G", alt="A"),
        genomic=HgvsField(hgvs="NC_000017.11:g.7676154C>T", position=7676154, ref="C", alt="T"),
        protein=HgvsField(hgvs="NP_000537.3:p.Ala406Thr", position=406, ref="Ala", alt="Thr"),
    )

    assert detail.urn == variant.urn
    assert detail.scores == {"score": -2.3}
    assert detail.assay_level == "cdna"
    assert detail.target_hgvs == "c.1216G>A"  # submitted, target frame
    assert detail.reference_hgvs == "NM_000546.6:c.1216G>A"  # mapped, reference frame
    assert detail.assay_level_digest == "cdna-digest"
    assert detail.clingen_allele_id == "CA123"
    assert detail.mode == "projection"
    assert detail.molecular_representation is not None
    assert detail.molecular_representation["type"] == "CategoricalVariant"
    # State A: the full-closure Cat-VRS member set agrees with the sidecar — every linked allele is a
    # member, and vice versa (the cousin included).
    assert len(detail.molecular_representation["members"]) == len(detail.alleles)
    # The alleles sidecar carries one identity per linked allele, keyed by digest: level +
    # reference-frame HGVS (coalesced from hgvs_g/c/p) + ClinGen id + member->defining relation +
    # derivation + projection_of.
    assert set(detail.alleles) == {"cdna-digest", "gen-digest", "prot-digest", "cousin-digest"}
    measured_identity = detail.alleles["cdna-digest"]
    assert measured_identity.level == "cdna"
    assert measured_identity.hgvs == "NM_000546.6:c.1216G>A"  # coalesced from hgvs_c
    assert measured_identity.clingen_allele_id == "CA123"
    assert measured_identity.relation is None  # the defining allele has no relation to itself
    # The measured allele is the focus; derivation describes the *other* members relative to it, so the
    # focus carries none. It pairs with its genomic projection sibling.
    assert measured_identity.is_focus is True
    assert measured_identity.derivation is None
    assert measured_identity.projection_of == "gen-digest"
    genomic_identity = detail.alleles["gen-digest"]
    assert genomic_identity.is_focus is False
    # Nucleotide assay: the genomic sibling is a precise projection, paired back to the measured cdna.
    assert genomic_identity.level == "genomic"
    assert genomic_identity.derivation == "projection"
    assert genomic_identity.projection_of == "cdna-digest"
    protein_identity = detail.alleles["prot-digest"]
    assert protein_identity.level == "protein"
    assert protein_identity.hgvs == "NP_000537.3:p.Ala406Thr"  # coalesced from hgvs_p
    # The protein member is a translation of the measured coding allele (member -> defining)...
    assert protein_identity.relation == "translation_of"
    # ...and, on a nucleotide assay, is itself a deterministic projection (axes are independent). It is not
    # a c<->g counterpart, so it pairs with nothing.
    assert protein_identity.derivation == "projection"
    assert protein_identity.projection_of is None
    # The synonymous cousin (different projection group) is a member wearing co_encodes (structural), and
    # labelled `convergent` (provenance) — a distinct, precise change that converges on the measured
    # consequence, not an ambiguous candidate and not a projection of the measured change. It pairs with
    # nothing (its group has a single member).
    cousin_identity = detail.alleles["cousin-digest"]
    assert cousin_identity.level == "cdna"
    assert cousin_identity.relation == "co_encodes"
    assert cousin_identity.derivation == "convergent"
    assert cousin_identity.projection_of is None
    # Annotations keyed by digest, covering all linked alleles; VEP rode in on the measured allele.
    assert set(detail.annotations) == {"cdna-digest", "gen-digest", "prot-digest", "cousin-digest"}
    assert detail.annotations["cdna-digest"].vep is not None
    assert detail.annotations["cdna-digest"].vep.consequence == "missense_variant"
    assert detail.is_current is True
    assert detail.superseded_by_score_set is None


@pytest.mark.integration
def test_protein_assay_targets_the_protein_frame(session, setup_lib_db_with_score_set):
    """Mode 2 (protein measured): assay level is protein, target HGVS is the submitted p. string, the nt
    members `encode` the defining protein allele, and the fanned-out c/g candidates are labelled
    `candidate` (ambiguous) while still pairing to each other via projection_of. The protein apex is in
    no pair (group None). The `relation` (structural) and `derivation` (provenance) axes are independent:
    the coding candidate is `encodes` + `candidate` here, versus `translation_of` + `projection` for the
    protein member of a nucleotide assay."""
    score_set = setup_lib_db_with_score_set
    variant = _variant(
        session,
        score_set,
        1,
        hgvs_nt="c.1216G>A",
        hgvs_pro="p.Ala406Thr",
        submitted_level=SubmittedLevel.protein,
    )
    record = _record(session, variant, assay_level="protein", hgvs_assay_level="NP_000537.3:p.Ala406Thr")
    measured = _allele(session, "prot-digest", level="protein", clingen_allele_id="PA9")
    coding = _allele(session, "cdna-digest", level="cdna", hgvs_c="NM_000546.6:c.1216G>A")
    genomic = _allele(session, "gen-digest", level="genomic", hgvs_g="NC_000017.11:g.7676154C>T")
    _link(session, record, measured, is_authoritative=True)  # protein apex — group None
    # One reverse-translation projection pair: a coding candidate paired with its genomic projection.
    candidate_group = _group(session, record, hgvs_c="NM_000546.6:c.1216G>A", hgvs_g="NC_000017.11:g.7676154C>T")
    _link(session, record, coding, group=candidate_group)
    _link(session, record, genomic, group=candidate_group)

    detail = get_variant_detail(session, variant)

    assert detail.assay_level == "protein"
    assert detail.target_hgvs == "p.Ala406Thr"  # submitted at protein level -> submitted protein string
    assert detail.reference_hgvs == "NP_000537.3:p.Ala406Thr"
    assert detail.assay_level_digest == "prot-digest"
    assert detail.mode == "reverse_translation"
    # Defining protein allele is the focus (no relation/derivation to itself), and is in no c/g pair.
    prot = detail.alleles["prot-digest"]
    assert prot.level == "protein"
    assert prot.relation is None
    assert prot.is_focus is True
    assert prot.derivation is None
    assert prot.projection_of is None
    # The coding member `encodes` the protein (structural relation) but is an ambiguous `candidate`
    # (provenance) — the two axes disagree by design — and pairs to its genomic projection.
    coding_identity = detail.alleles["cdna-digest"]
    assert coding_identity.relation == "encodes"
    assert coding_identity.derivation == "candidate"
    assert coding_identity.projection_of == "gen-digest"
    genomic_identity = detail.alleles["gen-digest"]
    assert genomic_identity.relation == "encodes"
    assert genomic_identity.derivation == "candidate"
    assert genomic_identity.projection_of == "cdna-digest"


@pytest.mark.integration
def test_pre_reverse_translation_data_degrades_projection_of_to_null(session, setup_lib_db_with_score_set):
    """Links written before reverse translation ran carry a NULL projection_group: focus/derivation are
    still computed (is_focus from is_authoritative; projection from the assay level), but projection_of
    degrades to null — nothing pairs until the data is re-processed."""
    score_set = setup_lib_db_with_score_set
    variant = _variant(session, score_set, 1, hgvs_nt="c.1216G>A")
    record = _record(session, variant, assay_level="cdna", hgvs_assay_level="NM_000546.6:c.1216G>A")
    measured = _allele(session, "cdna-digest", level="cdna", hgvs_c="NM_000546.6:c.1216G>A")
    protein = _allele(session, "prot-digest", level="protein", hgvs_p="NP_000537.3:p.Ala406Thr")
    _link(session, record, measured, is_authoritative=True)  # no projection_group (pre-RT)
    _link(session, record, protein)

    detail = get_variant_detail(session, variant)

    assert detail.alleles["cdna-digest"].is_focus is True
    assert detail.alleles["cdna-digest"].derivation is None
    assert detail.alleles["cdna-digest"].projection_of is None  # no group -> no sibling
    assert detail.alleles["prot-digest"].derivation == "projection"
    assert detail.alleles["prot-digest"].projection_of is None


@pytest.mark.integration
def test_mapped_triple_carries_a_coding_projection_with_no_allele(session, setup_lib_db_with_score_set):
    """An intronic genomic change has a coding coordinate but no cdna VRS allele: ``mapped`` serves the
    measured group's hgvs_c anyway, and no protein consequence."""
    score_set = setup_lib_db_with_score_set
    variant = _variant(session, score_set, 1, hgvs_nt="g.7676154C>T")
    record = _record(session, variant, assay_level="genomic", hgvs_assay_level="NC_000017.11:g.7676154C>T")
    measured = _allele(session, "gen-digest", level="genomic", hgvs_g="NC_000017.11:g.7676154C>T")
    measured_group = _group(
        session, record, hgvs_c="NM_000465.4:c.123+5A>G", hgvs_g="NC_000017.11:g.7676154C>T", hgvs_p=None
    )
    _link(session, record, measured, is_authoritative=True, group=measured_group)

    detail = get_variant_detail(session, variant)

    assert detail.mapped == MappedTriple(
        genomic=HgvsField(hgvs="NC_000017.11:g.7676154C>T", position=7676154, ref="C", alt="T"),
        cdna=HgvsField(hgvs="NM_000465.4:c.123+5A>G"),
    )
    assert set(detail.alleles) == {"gen-digest"}
    assert detail.alleles["gen-digest"].projection_of is None


@pytest.mark.integration
def test_protein_link_in_the_measured_group_pairs_with_nothing(session, setup_lib_db_with_score_set):
    """The protein consequence shares the measured group but is what the pair encodes, not another spelling of
    it, so it pairs with nothing; the nucleotide pair still points at each other."""
    score_set = setup_lib_db_with_score_set
    variant = _variant(session, score_set, 1, hgvs_nt="c.1216G>A")
    record = _record(session, variant, assay_level="cdna", hgvs_assay_level="NM_000546.6:c.1216G>A")
    measured = _allele(session, "cdna-digest", level="cdna", hgvs_c="NM_000546.6:c.1216G>A")
    genomic = _allele(session, "gen-digest", level="genomic", hgvs_g="NC_000017.11:g.7676154C>T")
    protein = _allele(session, "prot-digest", level="protein", hgvs_p="NP_000537.3:p.Ala406Thr")
    measured_group = _group(
        session,
        record,
        hgvs_c="NM_000546.6:c.1216G>A",
        hgvs_g="NC_000017.11:g.7676154C>T",
        hgvs_p="NP_000537.3:p.Ala406Thr",
    )
    # Protein linked first, so a pairing that ignored level would pick it as the cdna allele's partner.
    _link(session, record, protein, group=measured_group)
    _link(session, record, measured, is_authoritative=True, group=measured_group)
    _link(session, record, genomic, group=measured_group)

    variant_alleles = get_variant_detail(session, variant).alleles
    assert variant_alleles["prot-digest"].projection_of is None
    assert variant_alleles["cdna-digest"].projection_of == "gen-digest"
    assert variant_alleles["gen-digest"].projection_of == "cdna-digest"

    nucleotide_focus = get_allele_detail(session, measured, focus_digests={"cdna-digest"}).alleles
    assert nucleotide_focus["cdna-digest"].projection_of == "gen-digest"
    assert nucleotide_focus["gen-digest"].projection_of == "cdna-digest"

    protein_focus = get_allele_detail(session, protein, focus_digests={"prot-digest"}).alleles
    assert protein_focus["prot-digest"].projection_of is None
    assert protein_focus["cdna-digest"].projection_of is None


T0 = datetime(2020, 1, 1, tzinfo=timezone.utc)
T1 = datetime(2021, 1, 1, tzinfo=timezone.utc)


def _gnomad_link(session, allele, gnomad_id, *, valid_from=None):
    gnomad_variant = GnomADVariant(
        db_name="gnomAD",
        db_identifier=gnomad_id,
        db_version="v4.1",
        allele_count=1,
        allele_number=100,
        allele_frequency=0.01,
    )
    session.add(gnomad_variant)
    session.flush()
    link = GnomadAlleleLink(allele_id=allele.id, gnomad_variant_id=gnomad_variant.id)
    if valid_from is not None:
        link.valid_from = valid_from
    session.add(link)
    session.flush()
    return link


@pytest.mark.integration
def test_categorical_variant_cross_references_linked_gnomad_and_clinvar_records(session, setup_lib_db_with_score_set):
    """The live gnomAD and ClinVar links reach the Cat-VRS as identifier-only ``mappings``: the measured
    change's records are an exactMatch, a convergent encoding's a relatedMatch."""
    score_set = setup_lib_db_with_score_set
    variant = _variant(session, score_set, 1, data={"score_data": {"score": -2.3}}, hgvs_nt="c.1216G>A")
    record = _record(session, variant, assay_level="cdna")
    measured = _allele(session, "cdna-digest", level="cdna", clingen_allele_id="CA123")
    genomic = _allele(session, "gen-digest", level="genomic", clingen_allele_id="CA123")
    cousin = _allele(session, "cousin-digest", level="cdna")
    measured_group = _group(session, record)
    _link(session, record, measured, is_authoritative=True, group=measured_group)
    _link(session, record, genomic, group=measured_group)
    _link(session, record, cousin, group=_group(session, record))

    _gnomad_link(session, genomic, "17-7676154-C-T")
    _gnomad_link(session, cousin, "17-7676152-G-A")
    control = ClinvarControl(
        db_identifier="12345",
        gene_symbol="TP53",
        clinical_significance="Pathogenic",
        clinical_review_status="reviewed by expert panel",
        db_name="ClinVar",
        db_version="11_2024",
        clinvar_variation_id="376654",
    )
    session.add(control)
    session.flush()
    session.add(ClinvarAlleleLink(allele_id=measured.id, clinvar_control_id=control.id))
    session.commit()

    detail = get_variant_detail(session, variant)

    assert detail.molecular_representation is not None
    mappings = {
        (m["coding"]["system"], m["coding"]["code"]): m["relation"] for m in detail.molecular_representation["mappings"]
    }
    assert mappings == {
        ("https://reg.clinicalgenome.org/", "CA123"): "exactMatch",
        ("https://www.ncbi.nlm.nih.gov/clinvar/variation/", "376654"): "exactMatch",
        ("https://gnomad.broadinstitute.org", "17-7676154-C-T"): "exactMatch",
        ("https://gnomad.broadinstitute.org", "17-7676152-G-A"): "relatedMatch",
    }


@pytest.mark.integration
def test_categorical_variant_mappings_follow_as_of(session, setup_lib_db_with_score_set):
    """``as_of`` reaches the cross-references: a gnomAD match replaced at T1 maps to the old ID at T0."""
    variant = _variant(session, setup_lib_db_with_score_set, 1, data={"score_data": {"score": -2.3}})
    record = _record(session, variant, assay_level="cdna")
    measured = _allele(session, "cdna-digest", level="cdna")
    genomic = _allele(session, "gen-digest", level="genomic")
    measured_group = _group(session, record)
    for row in (
        _link(session, record, measured, is_authoritative=True, group=measured_group),
        _link(session, record, genomic, group=measured_group),
        measured_group,
    ):
        row.valid_from = T0
    record.valid_from = T0
    _gnomad_link(session, genomic, "17-1-A-G", valid_from=T0).retire(at=T1)
    _gnomad_link(session, genomic, "17-1-A-T", valid_from=T1)
    session.commit()

    def gnomad_ids(as_of):
        detail = get_variant_detail(session, variant, as_of=as_of)
        assert detail.molecular_representation is not None
        return [
            m["coding"]["code"]
            for m in detail.molecular_representation["mappings"]
            if m["coding"]["system"] == "https://gnomad.broadinstitute.org"
        ]

    assert gnomad_ids(datetime(2020, 6, 1, tzinfo=timezone.utc)) == ["17-1-A-G"]
    assert gnomad_ids(None) == ["17-1-A-T"]


@pytest.mark.integration
def test_unmapped_variant_has_null_molecular_layer(session, setup_lib_db_with_score_set):
    """No live record: flat mapped fields and Cat-VRS are null, the annotation map is empty, and the
    variant reads as current."""
    score_set = setup_lib_db_with_score_set
    variant = _variant(session, score_set, 1, data={"score_data": {"score": 0.5}}, hgvs_nt="c.1A>T")

    detail = get_variant_detail(session, variant)

    assert detail.scores == {"score": 0.5}
    assert detail.assay_level is None
    assert detail.target_hgvs == "c.1A>T"  # submitted still surfaces (no assay level -> nucleotide)
    assert detail.reference_hgvs is None
    assert detail.assay_level_digest is None
    assert detail.clingen_allele_id is None
    assert detail.molecular_representation is None
    assert detail.mode is None
    assert detail.alleles == {}
    assert detail.annotations == {}
    assert detail.is_current is True


@pytest.mark.integration
def test_unmapped_variant_still_carries_its_minted_pre_mapped_vrs(session, setup_lib_db_with_score_set):
    """pre_mapped is minted onto the variant (#872), so it survives having no mapping record at all —
    where reading it off the record left every unmapped variant with a null preMapped."""
    score_set = setup_lib_db_with_score_set
    minted = {"type": "Allele", "id": "ga4gh:VA.minted"}
    variant = _variant(
        session,
        score_set,
        1,
        hgvs_nt="c.1A>T",
        submitted_level=SubmittedLevel.coding,
        pre_mapped_vrs=minted,
        pre_mapped_vrs_digest="ga4gh:VA.minted",
    )

    detail = get_variant_detail(session, variant)

    assert detail.assay_level is None
    assert detail.pre_mapped == minted
    assert detail.post_mapped is None


@pytest.mark.integration
def test_a_protein_fallback_mapping_still_targets_the_submitted_nucleotide_column(session, setup_lib_db_with_score_set):
    """A DNA target whose genome alignment failed is mapped at the protein layer, but it was submitted
    at the nucleotide level — so targetHgvs follows the submission and assayLevel stays a mapping fact
    (#872). The target/reference toggle pairs a nucleotide target with a protein reference."""
    score_set = setup_lib_db_with_score_set
    variant = _variant(
        session,
        score_set,
        1,
        hgvs_nt="c.1216G>A",
        hgvs_pro="p.Ala406Thr",
        submitted_level=SubmittedLevel.coding,
    )
    _record(session, variant, assay_level="protein", hgvs_assay_level="NP_000537.3:p.Ala406Thr")

    detail = get_variant_detail(session, variant)

    assert detail.assay_level == "protein"
    assert detail.target_hgvs == "c.1216G>A"
    assert detail.reference_hgvs == "NP_000537.3:p.Ala406Thr"


@pytest.mark.integration
def test_a_protein_only_submission_targets_hgvs_pro(session, setup_lib_db_with_score_set):
    """Keyed off the submission, an unmapped protein-only variant gets a targetHgvs; keyed off the
    (absent) assay level it read the null hgvs_nt."""
    score_set = setup_lib_db_with_score_set
    variant = _variant(session, score_set, 1, hgvs_pro="p.Ala406Thr", submitted_level=SubmittedLevel.protein)

    detail = get_variant_detail(session, variant)

    assert detail.assay_level is None
    assert detail.target_hgvs == "p.Ala406Thr"


@pytest.mark.integration
def test_classifications_are_per_calibration_primary_first(session, setup_lib_db_with_score_set):
    """A variant carries one classification per calibration that classifies it; the primary sorts first."""
    score_set = setup_lib_db_with_score_set
    variant = _variant(session, score_set, 1, data={"score_data": {"score": 0.8}})
    _calibration(session, score_set, primary=False, classifications=[("normal", [variant])])
    _calibration(session, score_set, primary=True, classifications=[("abnormal", [variant])])

    detail = get_variant_detail(session, variant)

    assert [(c.primary, c.classification.functional_classification.value) for c in detail.classifications] == [
        (True, "abnormal"),
        (False, "normal"),
    ]


@pytest.mark.integration
def test_visible_calibration_ids_filters_classifications(session, setup_lib_db_with_score_set):
    """Only classifications from calibrations the caller resolved as visible are returned."""
    score_set = setup_lib_db_with_score_set
    variant = _variant(session, score_set, 1, data={"score_data": {"score": 0.8}})
    visible = _calibration(session, score_set, primary=True, classifications=[("abnormal", [variant])])
    _calibration(session, score_set, primary=False, classifications=[("normal", [variant])])

    detail = get_variant_detail(session, variant, visible_calibration_ids={visible.id})

    assert [c.calibration_id for c in detail.classifications] == [visible.id]


@pytest.mark.integration
@pytest.mark.parametrize("replacement_primary", [True, False], ids=["primary_replacement", "non_primary_replacement"])
def test_get_variant_detail_superseded_calibration_keeps_its_classification(
    session, setup_lib_db_with_score_set, replacement_primary
):
    """A calibration with a published replacement still answers for its variants, since callers can still select
    it; only the default-choosing callers pass it over. It sorts after its replacement whatever their tiers, so
    the first entry stays the UI's default."""
    score_set = setup_lib_db_with_score_set
    variant = _variant(session, score_set, 1, data={"score_data": {"score": 0.8}})
    predecessor = _calibration(session, score_set, primary=False, classifications=[("normal", [variant])])
    replacement = _calibration(
        session, score_set, primary=replacement_primary, classifications=[("abnormal", [variant])]
    )
    replacement.superseded_calibration_id = predecessor.id
    session.commit()

    detail = get_variant_detail(session, variant)

    assert [c.calibration_id for c in detail.classifications] == [replacement.id, predecessor.id]


@pytest.mark.integration
def test_superseded_variant_self_describes(session, setup_lib_db_with_score_set):
    """When a superseding version is passed in, the variant reports it rather than reading as current."""
    score_set = setup_lib_db_with_score_set
    variant = _variant(session, score_set, 1)
    newer = SimpleNamespace(urn="urn:mavedb:00000001-a-2")  # only .urn is read

    detail = get_variant_detail(session, variant, superseding_score_set=newer)

    assert detail.is_current is False
    assert detail.superseded_by_score_set == "urn:mavedb:00000001-a-2"


def _seed_mapped_variants(session, score_set, count):
    """``count`` coding-measured variants, each with a genomic projection, a protein apex shared by all of
    them, VEP on the measured allele, and membership in one primary calibration's classification."""
    protein = _allele(session, "shared-prot", level="protein", hgvs_p="NP_000537.3:p.Ala406Thr")
    variants = []
    for index in range(count):
        variant = _variant(session, score_set, index + 1, data={"score_data": {"score": float(index)}})
        record = _record(session, variant, hgvs_assay_level=f"NM_000546.6:c.{1216 + index}G>A")
        measured = _allele(session, f"cdna-{index}", level="cdna", hgvs_c=f"NM_000546.6:c.{1216 + index}G>A")
        genomic = _allele(session, f"gen-{index}", level="genomic", hgvs_g=f"NC_000017.11:g.{7676154 + index}C>T")
        measured_group = _group(
            session,
            record,
            hgvs_c=measured.hgvs_c,
            hgvs_g=genomic.hgvs_g,
            hgvs_p=protein.hgvs_p,
        )
        _link(session, record, measured, is_authoritative=True, group=measured_group)
        _link(session, record, genomic, group=measured_group)
        _link(session, record, protein, group=measured_group)
        _vep(session, measured, "missense_variant")
        variants.append(variant)
    _calibration(session, score_set, primary=True, classifications=[("abnormal", variants)])
    return variants


@pytest.mark.integration
def test_batched_details_equal_single_variant_details(session, setup_lib_db_with_score_set):
    """A chunk's envelopes are identical to building each variant on its own, unmapped variants included."""
    score_set = setup_lib_db_with_score_set
    variants = [*_seed_mapped_variants(session, score_set, 3), _variant(session, score_set, 99)]

    inputs = load_variant_detail_inputs(session, variants)

    for variant in variants:
        assert inputs.detail_for(variant) == get_variant_detail(session, variant)


@pytest.mark.integration
def test_batched_contexts_equal_single_variant_contexts(session, setup_lib_db_with_score_set):
    """A chunk's annotation contexts are identical to building each variant on its own."""
    score_set = setup_lib_db_with_score_set
    variants = [*_seed_mapped_variants(session, score_set, 3), _variant(session, score_set, 99)]

    inputs = load_annotation_context_inputs(session, variants)

    for variant in variants:
        assert inputs.context_for(variant) == variant_annotation_context(session, variant)


@pytest.mark.integration
@pytest.mark.parametrize(
    "load", [load_variant_detail_inputs, load_annotation_context_inputs], ids=["detail", "annotation_context"]
)
def test_batched_loads_run_a_fixed_number_of_queries(session, setup_lib_db_with_score_set, load):
    """Loading a chunk costs the same number of queries however many variants it holds."""
    score_set = setup_lib_db_with_score_set
    variants = _seed_mapped_variants(session, score_set, 6)
    # Seeding commits, which expires the variants; reload them so only the loader's own queries are counted.
    for variant in variants:
        session.refresh(variant)

    with captured_statements(session) as one:
        load(session, variants[:1])
    with captured_statements(session) as six:
        load(session, variants)

    assert len(six) == len(one)


@pytest.mark.integration
@pytest.mark.parametrize("folded", [True, False], ids=["folded", "fold_in_missed"])
def test_variant_and_allele_detail_label_members_alike(session, setup_lib_db_with_score_set, folded):
    """Both views label each member relative to the measured allele through one function, so they agree,
    including when the measured allele has no projection group and an ungrouped member sits beside it."""
    score_set = setup_lib_db_with_score_set
    variant = _variant(session, score_set, 1)
    record = _record(session, variant)
    measured = _allele(session, "measured", level="cdna", hgvs_c="NM_000546.6:c.1216G>A")
    twin = _allele(session, "twin", level="genomic", hgvs_g="NC_000017.11:g.7676154C>T")
    ungrouped = _allele(session, "ungrouped", level="genomic", hgvs_g="NC_000017.11:g.7676160C>T")
    convergent = _allele(session, "convergent", level="cdna", hgvs_c="NM_000546.6:c.1218C>T")
    protein = _allele(session, "protein", level="protein", hgvs_p="NP_000537.3:p.Ala406Thr")
    twin_group = _group(session, record, hgvs_c=measured.hgvs_c, hgvs_g=twin.hgvs_g)
    _link(session, record, measured, is_authoritative=True, group=twin_group if folded else None)
    _link(session, record, twin, group=twin_group)
    _link(session, record, ungrouped)
    _link(session, record, convergent, group=_group(session, record, hgvs_c=convergent.hgvs_c))
    _link(session, record, protein)

    variant_alleles = get_variant_detail(session, variant).alleles
    allele_alleles = get_allele_detail(session, measured, focus_digests={"measured"}).alleles

    labels = {digest: (identity.relation, identity.derivation) for digest, identity in variant_alleles.items()}
    assert labels == {digest: (identity.relation, identity.derivation) for digest, identity in allele_alleles.items()}
    assert labels["ungrouped"] == ("co_encodes", AlleleDerivation.CONVERGENT)
    assert labels["twin"][0] == ("coordinate_representation_of" if folded else "co_encodes")

# ruff: noqa: E402

from types import SimpleNamespace

import pytest

pytest.importorskip("ga4gh.vrs")
# mavedb.lib.pre_mapped_vrs imports ga4gh.vrs.extras.translator.AlleleTranslator, which needs hgvs (an
# optional "server" extra) even though ga4gh.vrs itself does not.
pytest.importorskip("hgvs")

import hgvs.exceptions
import requests
from bioutils.digests import seq_seqhash
from ga4gh.vrs.models import (
    Allele,
    CisPhasedBlock,
    Expression,
    LiteralSequenceExpression,
    Syntax,
)
from mavehgvs.variant import Variant

from mavedb.lib import pre_mapped_vrs
from mavedb.lib.pre_mapped_vrs import (
    LiteralSequenceDataProxy,
    MintError,
    MintFailure,
    MintResult,
    NotMintableError,
    ReferenceUnavailableError,
    SequenceUnresolvedError,
    classify_mint_outcome,
    mint_accession_target_variation,
    mint_sequence_target_variation,
    mint_variant,
    submitted_level,
)
from mavedb.lib.seqrepo import AmbiguousSequenceError, SequenceNotFoundError
from mavedb.models.enums.disposition import Disposition
from mavedb.models.enums.event_reason import EventReason
from mavedb.models.enums.submitted_level import SubmittedLevel

SEQ = "ATGCCCGGGTTTAAACCCGGGTTTAAA"


@pytest.fixture(autouse=True)
def _clear_memoization_caches():
    pre_mapped_vrs._parser.cache_clear()
    pre_mapped_vrs._variant_mapper.cache_clear()
    pre_mapped_vrs._cached_refget.cache_clear()
    yield


# Every edit form the SPDI table covers, plus the target-identical ("equal") case.
EDIT_CASES = [
    pytest.param("c.1A>G", id="sub"),
    pytest.param("c.2_4del", id="del"),
    pytest.param("c.4dup", id="dup"),
    pytest.param("c.4_5insGGG", id="ins"),
    pytest.param("c.2_4delinsGG", id="delins"),
    pytest.param("c.1=", id="equal"),
]


@pytest.mark.unit
@pytest.mark.parametrize("hgvs", EDIT_CASES)
def test_mint_returns_an_allele_with_a_digest(hgvs):
    variant = Variant(hgvs, targetseq=SEQ)

    result = mint_sequence_target_variation(variant, SEQ)

    assert isinstance(result.variation, Allele)
    assert isinstance(result.variation.state, LiteralSequenceExpression)
    assert result.digest == result.variation.id
    assert result.digest.startswith("ga4gh:VA.")


@pytest.mark.unit
def test_mint_sets_expressions_to_the_input_hgvs_with_matching_syntax():
    variant = Variant("c.1A>G", targetseq=SEQ)

    result = mint_sequence_target_variation(variant, SEQ)

    assert isinstance(result.variation, Allele)
    assert result.variation.expressions == [Expression(syntax=Syntax.HGVS_C, value="c.1A>G")]


@pytest.mark.unit
def test_mint_reports_the_installed_vrs_version():
    variant = Variant("c.1A>G", targetseq=SEQ)

    result = mint_sequence_target_variation(variant, SEQ)

    assert result.vrs_version == "2.4.0a6"


@pytest.mark.unit
@pytest.mark.parametrize("hgvs", EDIT_CASES)
def test_mint_is_reproducible(hgvs):
    first = mint_sequence_target_variation(Variant(hgvs, targetseq=SEQ), SEQ)
    second = mint_sequence_target_variation(Variant(hgvs, targetseq=SEQ), SEQ)

    assert first.digest == second.digest


@pytest.mark.unit
def test_mint_multi_variant_returns_a_cis_phased_block_of_minted_members():
    variant = Variant("c.[1A>G;5C>T]", targetseq=SEQ)

    result = mint_sequence_target_variation(variant, SEQ)

    assert isinstance(result.variation, CisPhasedBlock)
    assert result.digest == result.variation.id
    assert result.digest.startswith("ga4gh:CPB.")
    assert [m.expressions[0].value for m in result.variation.members] == ["c.1A>G", "c.5C>T"]
    assert all(isinstance(m, Allele) for m in result.variation.members)


@pytest.mark.unit
def test_mint_protein_target_ending_in_stop_has_the_expected_refget():
    protein_seq = "MPGFTVRS*"

    proxy = LiteralSequenceDataProxy(protein_seq)

    assert proxy.sequence_id == "SQ." + seq_seqhash(protein_seq)


@pytest.mark.unit
def test_mint_protein_substitution_converts_three_letter_codes():
    protein_seq = "MPGFTVRS*"
    variant = Variant("p.Met1Val", targetseq=protein_seq)

    result = mint_sequence_target_variation(variant, protein_seq)

    assert isinstance(result.variation, Allele)
    assert isinstance(result.variation.state, LiteralSequenceExpression)
    assert result.variation.state.sequence.root == "V"


@pytest.mark.unit
@pytest.mark.parametrize("legacy", ["_wt", "_sy", "_WT", " _sy "])
def test_mint_rejects_legacy_placeholder_strings(legacy):
    with pytest.raises(NotMintableError):
        mint_sequence_target_variation(legacy, SEQ)


@pytest.mark.unit
def test_mint_rejects_an_unparsed_string_that_is_not_a_legacy_placeholder():
    with pytest.raises(TypeError):
        mint_sequence_target_variation("c.1A>G", SEQ)


@pytest.mark.unit
def test_mint_rejects_frame_shift_as_not_mintable():
    protein_seq = "MPGFTVRS*"
    variant = Variant("p.Gly3fs", targetseq=protein_seq)

    with pytest.raises(NotMintableError):
        mint_sequence_target_variation(variant, protein_seq)


@pytest.mark.unit
def test_mint_wraps_an_internal_failure_in_mint_error(monkeypatch):
    def _boom(allele, data_proxy):
        raise RuntimeError("boom")

    monkeypatch.setattr(pre_mapped_vrs, "normalize_and_identify", _boom)
    variant = Variant("c.1A>G", targetseq=SEQ)

    with pytest.raises(MintError):
        mint_sequence_target_variation(variant, SEQ)


# -- mint_accession_target_variation --------------------------------------------------------------
#
# hdp/cdot-rest and seqrepo are external services, so every test here mocks them at that boundary
# (resolve_refget, and the VariantMapper's c_to_n) rather than running a real hgvs data provider.
# LiteralSequenceDataProxy (#868) stands in for a SeqRepo-backed data_proxy: it implements the same
# _DataProxy interface in memory, so normalize_and_identify works unchanged against it.


def _accession_proxy(sequence: str, monkeypatch) -> LiteralSequenceDataProxy:
    """A fake data_proxy/seqrepo pair whose resolve_refget agrees with the proxy's own refget."""
    proxy = LiteralSequenceDataProxy(sequence)
    monkeypatch.setattr(pre_mapped_vrs, "resolve_refget", lambda seqrepo, accession: proxy.sequence_id)
    return proxy


@pytest.mark.unit
def test_accession_target_mints_an_unprojected_position_without_a_mapper_call(monkeypatch):
    proxy = _accession_proxy(SEQ, monkeypatch)

    def _fail_if_called(hdp):
        raise AssertionError("n. already indexes the accession's sequence; no projection is needed")

    monkeypatch.setattr(pre_mapped_vrs, "_variant_mapper", _fail_if_called)

    result = mint_accession_target_variation("NM_X.1:n.1A>G", hdp=object(), data_proxy=proxy, seqrepo=object())

    assert isinstance(result.variation, Allele)
    assert isinstance(result.variation.state, LiteralSequenceExpression)
    assert result.variation.state.sequence.root == "G"
    assert result.variation.expressions == [Expression(syntax=Syntax.HGVS_N, value="NM_X.1:n.1A>G")]


@pytest.mark.unit
def test_accession_target_projects_c_to_n_before_minting(monkeypatch):
    proxy = _accession_proxy(SEQ, monkeypatch)
    projected = pre_mapped_vrs._parser().parse("NM_X.1:n.1A>G")
    monkeypatch.setattr(pre_mapped_vrs, "_variant_mapper", lambda hdp: SimpleNamespace(c_to_n=lambda parsed: projected))

    result = mint_accession_target_variation("NM_X.1:c.215C>G", hdp=object(), data_proxy=proxy, seqrepo=object())

    assert isinstance(result.variation, Allele)
    assert result.variation.state.sequence.root == "G"
    # expressions carries the original, unprojected hgvs string.
    assert result.variation.expressions == [Expression(syntax=Syntax.HGVS_C, value="NM_X.1:c.215C>G")]


@pytest.mark.unit
def test_accession_target_protein_variant_never_calls_the_variant_mapper(monkeypatch):
    protein_seq = "MPGFTVRS*"
    proxy = _accession_proxy(protein_seq, monkeypatch)

    def _fail_if_called(hdp):
        raise AssertionError("a protein accession needs no c.-to-n. projection")

    monkeypatch.setattr(pre_mapped_vrs, "_variant_mapper", _fail_if_called)

    result = mint_accession_target_variation("NP_X.1:p.Met1Val", hdp=object(), data_proxy=proxy, seqrepo=object())

    assert isinstance(result.variation, Allele)
    assert result.variation.state.sequence.root == "V"


@pytest.mark.unit
def test_accession_target_multi_variant_returns_a_cis_phased_block(monkeypatch):
    proxy = _accession_proxy(SEQ, monkeypatch)
    projected_by_component = {
        "NM_X.1:c.1A>G": pre_mapped_vrs._parser().parse("NM_X.1:n.1A>G"),
        "NM_X.1:c.5C>T": pre_mapped_vrs._parser().parse("NM_X.1:n.5C>T"),
    }
    monkeypatch.setattr(
        pre_mapped_vrs,
        "_variant_mapper",
        lambda hdp: SimpleNamespace(c_to_n=lambda parsed: projected_by_component[str(parsed)]),
    )

    result = mint_accession_target_variation("NM_X.1:c.[1A>G;5C>T]", hdp=object(), data_proxy=proxy, seqrepo=object())

    assert isinstance(result.variation, CisPhasedBlock)
    assert result.digest.startswith("ga4gh:CPB.")
    assert [m.expressions[0].value for m in result.variation.members] == ["NM_X.1:c.1A>G", "NM_X.1:c.5C>T"]
    assert all(isinstance(m, Allele) for m in result.variation.members)


@pytest.mark.unit
def test_accession_target_memoizes_the_variant_mapper_per_hdp(monkeypatch):
    proxy = _accession_proxy(SEQ, monkeypatch)
    projected = pre_mapped_vrs._parser().parse("NM_X.1:n.1A>G")
    construction_count = 0

    class _FakeMapper:
        def __init__(self, hdp):
            nonlocal construction_count
            construction_count += 1

        def c_to_n(self, parsed):
            return projected

    monkeypatch.setattr(pre_mapped_vrs.hgvs.variantmapper, "VariantMapper", _FakeMapper)

    hdp = object()
    mint_accession_target_variation("NM_X.1:c.1A>G", hdp=hdp, data_proxy=proxy, seqrepo=object())
    mint_accession_target_variation("NM_X.1:c.5C>T", hdp=hdp, data_proxy=proxy, seqrepo=object())

    assert construction_count == 1


@pytest.mark.unit
def test_accession_target_resolves_each_accessions_refget_at_most_once(monkeypatch):
    proxy = LiteralSequenceDataProxy(SEQ)
    refget_calls = []

    def _resolve_refget(seqrepo, accession):
        refget_calls.append(accession)
        return proxy.sequence_id

    monkeypatch.setattr(pre_mapped_vrs, "resolve_refget", _resolve_refget)

    seqrepo = object()
    mint_accession_target_variation("NM_X.1:n.1A>G", hdp=object(), data_proxy=proxy, seqrepo=seqrepo)
    mint_accession_target_variation("NM_X.1:n.5C>T", hdp=object(), data_proxy=proxy, seqrepo=seqrepo)

    assert refget_calls == ["NM_X.1"]


@pytest.mark.unit
def test_accession_target_cdot_network_failure_raises_reference_unavailable(monkeypatch):
    proxy = _accession_proxy(SEQ, monkeypatch)

    def _raise_connection_error(parsed):
        raise requests.exceptions.ConnectionError("cdot-rest is down")

    monkeypatch.setattr(pre_mapped_vrs, "_variant_mapper", lambda hdp: SimpleNamespace(c_to_n=_raise_connection_error))

    with pytest.raises(ReferenceUnavailableError):
        mint_accession_target_variation("NM_X.1:c.1A>G", hdp=object(), data_proxy=proxy, seqrepo=object())


@pytest.mark.unit
def test_accession_target_missing_transcript_raises_sequence_unresolved(monkeypatch):
    proxy = _accession_proxy(SEQ, monkeypatch)

    def _raise_not_available(parsed):
        raise hgvs.exceptions.HGVSDataNotAvailableError("no transcript info")

    monkeypatch.setattr(pre_mapped_vrs, "_variant_mapper", lambda hdp: SimpleNamespace(c_to_n=_raise_not_available))

    with pytest.raises(SequenceUnresolvedError):
        mint_accession_target_variation("NM_X.1:c.1A>G", hdp=object(), data_proxy=proxy, seqrepo=object())


@pytest.mark.unit
@pytest.mark.parametrize("error", [SequenceNotFoundError, AmbiguousSequenceError])
def test_accession_target_unresolvable_refget_raises_sequence_unresolved(monkeypatch, error):
    def _raise(seqrepo, accession):
        raise error(f"problem resolving {accession}")

    monkeypatch.setattr(pre_mapped_vrs, "resolve_refget", _raise)

    with pytest.raises(SequenceUnresolvedError):
        mint_accession_target_variation(
            "NM_X.1:n.1A>G", hdp=object(), data_proxy=LiteralSequenceDataProxy(SEQ), seqrepo=object()
        )


@pytest.mark.unit
def test_accession_target_out_of_bounds_position_raises_not_mintable(monkeypatch):
    proxy = _accession_proxy(SEQ, monkeypatch)

    def _raise_invalid_interval(parsed):
        raise hgvs.exceptions.HGVSInvalidIntervalError("c.99999 coordinate is out of bounds")

    monkeypatch.setattr(pre_mapped_vrs, "_variant_mapper", lambda hdp: SimpleNamespace(c_to_n=_raise_invalid_interval))

    with pytest.raises(NotMintableError):
        mint_accession_target_variation("NM_X.1:c.99999A>G", hdp=object(), data_proxy=proxy, seqrepo=object())


@pytest.mark.unit
def test_accession_target_intronic_position_raises_not_mintable(monkeypatch):
    proxy = _accession_proxy(SEQ, monkeypatch)

    with pytest.raises(NotMintableError):
        mint_accession_target_variation("NM_X.1:n.100+5A>G", hdp=object(), data_proxy=proxy, seqrepo=object())


# -- submitted_level -------------------------------------------------------------------------------


@pytest.mark.unit
@pytest.mark.parametrize(
    "hgvs_nt, hgvs_pro, expected",
    [
        ("c.1A>G", None, SubmittedLevel.coding),
        ("g.1A>G", None, SubmittedLevel.genomic),
        ("n.1A>G", None, SubmittedLevel.noncoding),
        ("m.1A>G", None, SubmittedLevel.mitochondrial),
        ("NM_X.1:c.1A>G", None, SubmittedLevel.coding),
        (None, "p.Met1Val", SubmittedLevel.protein),
        ("c.1A>G", "p.Met1Val", SubmittedLevel.coding),  # hgvs_nt wins when both are set
        (None, None, None),
        ("_wt", None, None),
        ("_sy", None, None),
    ],
)
def test_submitted_level(hgvs_nt, hgvs_pro, expected):
    assert submitted_level(hgvs_nt, hgvs_pro) == expected


# -- mint_variant ----------------------------------------------------------------------------------


def _sequence_target(name: str, sequence: str, sequence_type: str = "dna") -> SimpleNamespace:
    return SimpleNamespace(
        name=name,
        target_accession=None,
        target_sequence=SimpleNamespace(sequence=sequence, sequence_type=sequence_type),
    )


def _accession_target(name: str, accession: str) -> SimpleNamespace:
    return SimpleNamespace(name=name, target_accession=SimpleNamespace(accession=accession), target_sequence=None)


@pytest.mark.unit
def test_mint_variant_single_sequence_target_with_a_bare_edit():
    target = _sequence_target("Target", SEQ)

    outcome = mint_variant("c.1A>G", None, [target], hdp=object(), data_proxy=object(), seqrepo=object())

    assert isinstance(outcome, MintResult)
    assert outcome.variation.expressions[0].value == "c.1A>G"


@pytest.mark.unit
def test_mint_variant_translates_a_protein_column_on_a_dna_target():
    protein_seq = "MPGFTVRS*"
    dna_seq = "ATGCCCGGGTTTACCGTGCGCTCCTAA"
    target = _sequence_target("Target", dna_seq)

    outcome = mint_variant(None, "p.Met1Val", [target], hdp=object(), data_proxy=object(), seqrepo=object())

    assert isinstance(outcome, MintResult)
    assert outcome.variation.state.sequence.root == "V"
    assert (
        LiteralSequenceDataProxy(protein_seq).sequence_id
        == outcome.variation.location.sequenceReference.refgetAccession
    )


@pytest.mark.unit
def test_mint_variant_resolves_the_target_a_multi_target_prefix_names():
    first = _sequence_target("First", SEQ)
    second = _sequence_target("Second", "TTTTTTTTTT")

    outcome = mint_variant("Second:c.1T>A", None, [first, second], hdp=object(), data_proxy=object(), seqrepo=object())

    assert isinstance(outcome, MintResult)


@pytest.mark.unit
def test_mint_variant_dispatches_an_accession_target_to_mint_accession_target_variation(monkeypatch):
    sentinel = MintResult(variation=object(), digest="ga4gh:VA.sentinel", vrs_version="2.4.0a6")
    captured = {}

    def _fake_mint_accession(hgvs, *, hdp, data_proxy, seqrepo):
        captured["hgvs"] = hgvs
        return sentinel

    monkeypatch.setattr(pre_mapped_vrs, "mint_accession_target_variation", _fake_mint_accession)
    target = _accession_target("Target", "NM_X.1")

    outcome = mint_variant("NM_X.1:c.215C>G", None, [target], hdp=object(), data_proxy=object(), seqrepo=object())

    assert outcome is sentinel
    assert captured["hgvs"] == "NM_X.1:c.215C>G"


@pytest.mark.unit
@pytest.mark.parametrize("hgvs_nt, hgvs_pro", [(None, None), ("_wt", None), ("_sy", None)])
def test_mint_variant_with_no_hgvs_is_a_mint_failure_wrapping_not_mintable(hgvs_nt, hgvs_pro):
    outcome = mint_variant(
        hgvs_nt, hgvs_pro, [_sequence_target("Target", SEQ)], hdp=object(), data_proxy=object(), seqrepo=object()
    )

    assert isinstance(outcome, MintFailure)
    assert isinstance(outcome.error, NotMintableError)


@pytest.mark.unit
def test_mint_variant_with_an_unresolvable_target_prefix_is_a_mint_failure():
    outcome = mint_variant(
        "DoesNotExist:c.1A>G",
        None,
        [_sequence_target("Target", SEQ)],
        hdp=object(),
        data_proxy=object(),
        seqrepo=object(),
    )

    assert isinstance(outcome, MintFailure)
    assert isinstance(outcome.error, MintError)


@pytest.mark.unit
def test_mint_variant_with_an_unprefixed_edit_and_multiple_targets_is_a_mint_failure():
    targets = [_sequence_target("First", SEQ), _sequence_target("Second", SEQ)]

    outcome = mint_variant("c.1A>G", None, targets, hdp=object(), data_proxy=object(), seqrepo=object())

    assert isinstance(outcome, MintFailure)
    assert isinstance(outcome.error, MintError)


@pytest.mark.unit
def test_mint_variant_resolves_a_target_whose_name_contains_a_space():
    """A target name may contain a space, so a fully qualified string does too. What marks a second
    target is a second colon, not whitespace -- no stored target name contains a colon.
    """
    outcome = mint_variant(
        "Sample Gene:c.1A>G",
        None,
        [_sequence_target("Sample Gene", SEQ)],
        hdp=object(),
        data_proxy=object(),
        seqrepo=object(),
    )

    assert isinstance(outcome, MintResult)


@pytest.mark.unit
@pytest.mark.parametrize(
    "hgvs_nt, hgvs_pro",
    [("First:c.1A>G Second:c.2T>C", None), (None, "First:p.Met1Leu Second:p.Trp2Cys")],
    ids=["nucleotide", "protein"],
)
def test_mint_variant_with_several_space_separated_targets_is_a_mint_failure(hgvs_nt, hgvs_pro):
    """Upload validation splits a variant column on " ", so one row may legally name several targets.
    Minting takes one target per variant, and says so: without this the string reaches mavehgvs, whose
    parse error reads like malformed data when the row is in fact valid.
    """
    targets = [_sequence_target("First", SEQ), _sequence_target("Second", SEQ)]

    outcome = mint_variant(hgvs_nt, hgvs_pro, targets, hdp=object(), data_proxy=object(), seqrepo=object())

    assert isinstance(outcome, MintFailure)
    assert isinstance(outcome.error, MintError)
    # The stored error_message has to name the row an operator would go looking for.
    assert (hgvs_nt or hgvs_pro) in str(outcome.error)
    assert classify_mint_outcome(hgvs_nt, hgvs_pro, outcome) == (Disposition.FAILED, EventReason.MINT_ERROR)


# -- classify_mint_outcome --------------------------------------------------------------------------


@pytest.mark.unit
def test_classify_mint_outcome_success_is_present_created():
    result = MintResult(variation=object(), digest="ga4gh:VA.x", vrs_version="2.4.0a6")

    assert classify_mint_outcome("c.1A>G", None, result) == (Disposition.PRESENT, EventReason.CREATED)


@pytest.mark.unit
@pytest.mark.parametrize("hgvs_nt, hgvs_pro", [(None, None), ("_wt", None), ("_sy", None)])
def test_classify_mint_outcome_no_hgvs_is_not_applicable_no_hgvs(hgvs_nt, hgvs_pro):
    failure = MintFailure(error=NotMintableError("no HGVS to mint"))

    assert classify_mint_outcome(hgvs_nt, hgvs_pro, failure) == (Disposition.NOT_APPLICABLE, EventReason.NO_HGVS)


@pytest.mark.unit
@pytest.mark.parametrize(
    "error, expected",
    [
        (NotMintableError("intronic"), (Disposition.NOT_APPLICABLE, EventReason.NOT_ON_SEQUENCE)),
        (ReferenceUnavailableError("cdot down"), (Disposition.FAILED, EventReason.API_ERROR)),
        (SequenceUnresolvedError("no sequence"), (Disposition.FAILED, EventReason.SEQUENCE_UNRESOLVED)),
        (MintError("boom"), (Disposition.FAILED, EventReason.MINT_ERROR)),
        (RuntimeError("unexpected"), (Disposition.FAILED, EventReason.MINT_ERROR)),
    ],
)
def test_classify_mint_outcome_failure_reasons(error, expected):
    failure = MintFailure(error=error)

    assert classify_mint_outcome("c.1A>G", None, failure) == expected

"""Mint the pre-mapped VRS representation of a variant.

For a target described by its own submitted sequence (``mint_sequence_target_variation``), a variant's
positions count from the first base or residue of that sequence, so its pre-mapped VRS can be built
directly from the sequence, with no SeqRepo and no network. For a target named by a RefSeq/Ensembl
accession (``mint_accession_target_variation``), a ``c.`` position doesn't index the accession's own
sequence -- the transcript's 5' UTR sits in front of it -- so the position is first projected onto that
sequence, then minted the same way. Calling either at upload is #870, and running them over existing
variants is #871. Terms are defined in the #795 glossary
(https://github.com/VariantEffect/mavedb-api/issues/795#glossary).

Pure computation only: no SQLAlchemy models, no database session, no other coupling to the database
layer. A handful of plain (non-SQLAlchemy) enums from ``mavedb.models.enums`` are fine to import --
they're shared vocabulary, not ORM models -- and ``mint_variant``/``classify_mint_outcome`` below do.

``mint_variant`` additionally orchestrates #870: given a variant's submitted HGVS and its score set's
targets, it picks the sequence- or accession-target path above and never raises, returning a
``MintFailure`` instead so a minting failure can never fail the upload that calls it.
"""

from dataclasses import dataclass
from functools import lru_cache
from importlib.metadata import version as _package_version
from typing import Any, Optional, Sequence, Union

import hgvs.exceptions
import hgvs.parser
import hgvs.variantmapper
import requests
from bioutils.digests import seq_seqhash
from bioutils.sequences import normalize_sequence
from fqfa.util.translate import translate_dna
from ga4gh.vrs.dataproxy import _DataProxy
from ga4gh.vrs.extras.translator import AlleleTranslator
from ga4gh.vrs.models import (
    Allele,
    CisPhasedBlock,
    Expression,
    ReferenceLengthExpression,
    SequenceLocation,
    SequenceReference,
)
from mavehgvs.variant import AA_3_TO_1, Variant

from mavedb.lib.hgvs import split_cis_phased_hgvs
from mavedb.lib.seqrepo import AmbiguousSequenceError, SequenceNotFoundError, resolve_refget
from mavedb.lib.vrs_utils import _hgvs_syntax, identify_variation, normalize_and_identify
from mavedb.models.enums.disposition import Disposition
from mavedb.models.enums.event_reason import EventReason
from mavedb.models.enums.submitted_level import SubmittedLevel

# Deprecated literal placeholders predating MAVE-HGVS. Upload validation already rejects them
# (mavedb.lib.mave.hgvs.validate_hgvs_string), but existing rows written before that rule may still
# carry one, and #871's backfill runs over every existing variant.
_LEGACY_SENTINELS = frozenset({"_wt", "_sy"})

# Edit types this module knows how to convert to a VRS edit, in both mavehgvs.Variant.variant_type and
# the biocommons hgvs library's PosEdit.edit.type vocabulary -- the two happen to agree on these five
# names. "fs" (frame shift) has no defined ref/alt relationship to express as a SPDI edit.
_MINTABLE_EDIT_TYPES = frozenset({"sub", "del", "dup", "ins", "delins"})


class NotMintableError(ValueError):
    """Raised for an HGVS form with no VRS representation: a legacy placeholder, a frame shift, an
    intronic position, or a position past either end of an accession's transcript."""


class MintError(ValueError):
    """Raised when building or normalizing a minted VRS object fails."""


class ReferenceUnavailableError(ValueError):
    """Raised when cdot-rest itself failed: a network error, a timeout, or a 5xx."""


class SequenceUnresolvedError(ValueError):
    """Raised when an accession's sequence can't be resolved: SeqRepo holds none or several, or
    cdot has no such transcript."""


@dataclass(frozen=True)
class MintResult:
    variation: Allele | CisPhasedBlock
    digest: str
    vrs_version: str


@dataclass(frozen=True)
class MintFailure:
    """``mint_variant``'s non-raising outcome for a variant that couldn't be minted: the exception
    that caused it, for ``classify_mint_outcome`` to turn into an annotation event."""

    error: Exception


class LiteralSequenceDataProxy(_DataProxy):
    """A ``_DataProxy`` backed by one in-memory sequence: no SeqRepo, no network.

    The sequence is normalized the way SeqRepo normalizes it (uppercased, ``*`` and whitespace
    removed) and its id is the same refget digest dcd-mapping's ``store_sequence`` computes, so a
    minted refget names the sequence the mapper would register in SeqRepo.
    """

    def __init__(self, sequence: str) -> None:
        self.sequence = normalize_sequence(sequence)
        self.sequence_id = f"SQ.{seq_seqhash(self.sequence)}"

    def get_sequence(self, identifier: str, start: int | None = None, end: int | None = None) -> str:
        return self.sequence[start:end]

    def get_metadata(self, identifier: str) -> dict:
        return {
            "length": len(self.sequence),
            "alphabet": "".join(sorted(set(self.sequence))),
            "aliases": [f"ga4gh:{self.sequence_id}"],
        }

    def derive_refget_accession(self, ac: str) -> str:
        return self.sequence_id


def mint_sequence_target_variation(variant: Variant, sequence: str) -> MintResult:
    """Mint the pre-mapped VRS object and digest for a sequence-target variant.

    :param variant: a ``mavehgvs.variant.Variant`` already built with ``targetseq=sequence``, or one
        of the legacy literal placeholders ``_wt``/``_sy``. This function never parses HGVS itself.
    :param sequence: the target's submitted sequence *variant* was built against.
    :raise NotMintableError: *variant* has no VRS representation (a legacy placeholder or a frame shift).
    :raise MintError: building or normalizing the VRS object failed.
    """
    if isinstance(variant, str):
        if variant.strip().lower() in _LEGACY_SENTINELS:
            raise NotMintableError(f"{variant!r} is a legacy placeholder with no VRS representation")
        raise TypeError(f"Expected a parsed mavehgvs.Variant, got the raw string {variant!r}")

    try:
        if variant.is_multi_variant():
            variation: Allele | CisPhasedBlock = _mint_sequence_multi_variant(variant, sequence)
        else:
            variation = _mint_sequence_single_variant(variant, sequence)
    except NotMintableError:
        raise
    except Exception as e:
        raise MintError(f"Failed to mint {variant!r}: {e}") from e

    return _result(variation, variant)


def mint_accession_target_variation(hgvs: str, *, hdp: Any, data_proxy: Any, seqrepo: Any) -> MintResult:
    """Mint the pre-mapped VRS object and digest for an accession-target variant.

    :param hgvs: a fully qualified HGVS string, such as ``NM_000546.6:c.215C>G``, or a cis-phased
        multivariant (``NM_000546.6:c.[215C>G;300A>T]``).
    :param hdp: an hgvs data provider over cdot-rest (``cdot_rest()`` / ``ctx["hdp"]``), used only to
        project a ``c.`` position onto the accession's own sequence.
    :param data_proxy: a VRS sequence proxy backed by SeqRepo (``seqrepo_data_proxy()`` /
        ``ctx["seqrepo"]``'s data proxy), used to fetch the accession's sequence.
    :param seqrepo: the ``SeqRepo`` instance behind *data_proxy*, used to resolve the accession's refget.
    :raise NotMintableError: the variant isn't on the accession's sequence (intronic, or past either end).
    :raise ReferenceUnavailableError: cdot-rest failed (network error, timeout, or 5xx).
    :raise SequenceUnresolvedError: the accession's sequence can't be resolved.
    :raise MintError: building or normalizing the VRS object failed.
    """
    try:
        components = split_cis_phased_hgvs(hgvs)
        members = [
            _mint_accession_component(component, hdp=hdp, data_proxy=data_proxy, seqrepo=seqrepo)
            for component in components
        ]
    except (NotMintableError, ReferenceUnavailableError, SequenceUnresolvedError):
        raise
    except Exception as e:
        raise MintError(f"Failed to mint {hgvs!r}: {e}") from e

    if len(members) == 1:
        variation: Allele | CisPhasedBlock = members[0]
    else:
        variation = CisPhasedBlock(members=members)  # type: ignore[call-arg]
        variation.id = identify_variation(variation)

    return _result(variation, hgvs)


def _result(variation: Allele | CisPhasedBlock, source: object) -> MintResult:
    if variation.id is None:
        raise MintError(f"Failed to compute a GA4GH identifier for {source!r}")
    return MintResult(variation=variation, digest=variation.id, vrs_version=_installed_vrs_version())


# -- sequence-target path (mavehgvs.Variant) --------------------------------------------------------


def _mint_sequence_multi_variant(variant: Variant, sequence: str) -> CisPhasedBlock:
    """Mint each component of a cis-phased multi-variant and wrap them in a CisPhasedBlock."""
    members = []
    for component in variant.components():
        component_variant = Variant(component, targetseq=sequence)
        members.append(_mint_sequence_single_variant(component_variant, sequence))

    block = CisPhasedBlock(members=members)  # type: ignore[call-arg]
    block.id = identify_variation(block)
    return block


def _mint_sequence_single_variant(variant: Variant, sequence: str) -> Allele:
    """Mint a single (non-multi) variant: a target-identical span, or a sub/del/dup/ins/delins edit."""
    data_proxy = LiteralSequenceDataProxy(sequence)

    if variant.variant_type == "equal":
        start, end = _mavehgvs_equal_span(variant, len(data_proxy.sequence))
        allele = _identical_span_allele(start, end, data_proxy, data_proxy.sequence_id)
    else:
        vtype, p, q, inserted = _mavehgvs_edit(variant, sequence)
        spdi = _spdi_for_edit(vtype, p, q, inserted, sequence, data_proxy.sequence_id)
        allele = _allele_from_spdi(spdi, data_proxy)

    hgvs_str = str(variant)
    allele.expressions = [Expression(syntax=_hgvs_syntax(hgvs_str), value=hgvs_str)]
    return allele


def _mavehgvs_equal_span(variant: Variant, sequence_length: int) -> tuple[int, int]:
    """Resolve a mavehgvs "equal" variant's 0-based ``(start, end)`` span.

    ``None`` is the whole-sequence form (``c.=``); a single position or a range is scoped to it
    (``c.1_3=``, ``p.Pro2=``).
    """
    positions = variant._positions
    assert not isinstance(positions, list)  # a multi-variant's positions; never reached for a component
    if positions is None:
        return 0, sequence_length
    if isinstance(positions, tuple):
        return positions[0].position - 1, positions[1].position
    return positions.position - 1, positions.position


def _mavehgvs_edit(variant: Variant, sequence: str) -> tuple[str, int, int, str]:
    """Extract ``(variant_type, p, q, inserted)`` from a sub/del/dup/ins/delins mavehgvs.Variant.

    ``inserted`` is already converted to the target sequence's own single-letter alphabet, and for
    ``dup`` is read back from *sequence* rather than from the variant (mavehgvs carries no sequence
    for a duplication).
    """
    vtype = variant.variant_type
    if vtype not in _MINTABLE_EDIT_TYPES:
        raise NotMintableError(f"{vtype!r} variants have no VRS representation")

    positions = variant._positions
    # None only occurs for "equal"; a list only for a multi-variant's own positions, never a component's.
    assert positions is not None and not isinstance(positions, list)
    if isinstance(positions, tuple):
        p, q = positions[0].position, positions[1].position
    else:
        p = q = positions.position

    seq = variant._sequences
    if vtype == "sub":
        assert isinstance(seq, tuple)
        inserted = _aa3_to_1(variant, seq[1])
    elif vtype == "dup":
        inserted = sequence[p - 1 : q]
    elif vtype == "del":
        inserted = ""
    else:  # ins, delins
        assert isinstance(seq, str)
        inserted = _aa3_to_1(variant, seq)

    return vtype, p, q, inserted


def _aa3_to_1(variant: Variant, seq: str) -> str:
    """Convert a protein variant's three-letter amino acid codes to the sequence's own single-letter
    alphabet; a non-protein variant's sequence is already in that alphabet."""
    if variant.prefix != "p":
        return seq
    return "".join(AA_3_TO_1[seq[i : i + 3]] for i in range(0, len(seq), 3))


# -- accession-target path (biocommons hgvs) --------------------------------------------------------


def _mint_accession_component(hgvs_component: str, *, hdp: Any, data_proxy: Any, seqrepo: Any) -> Allele:
    """Mint one (non-cis-phased) accession-target HGVS component into a VRS allele."""
    parsed = _parser().parse(hgvs_component)
    accession = parsed.ac

    projected = parsed
    if parsed.type == "c":
        projected = _project_c_to_n(parsed, hdp, hgvs_component)

    pos = projected.posedit.pos
    # AAPosition (protein) has no offset at all -- there's no intron concept at that coordinate level.
    if getattr(pos.start, "offset", 0) != 0 or getattr(pos.end, "offset", 0) != 0:
        raise NotMintableError(f"{hgvs_component!r} is intronic and has no VRS representation")

    try:
        sequence_id = _cached_refget(seqrepo, accession)
    except (SequenceNotFoundError, AmbiguousSequenceError) as e:
        raise SequenceUnresolvedError(f"Cannot resolve {accession!r} in SeqRepo: {e}") from e

    sequence = data_proxy.get_sequence(f"ga4gh:{sequence_id}")

    edit = projected.posedit.edit
    vtype = edit.type
    p, q = pos.start.base, pos.end.base

    if vtype == "identity":
        allele = _identical_span_allele(p - 1, q, data_proxy, sequence_id)
    elif vtype in _MINTABLE_EDIT_TYPES:
        inserted = sequence[p - 1 : q] if vtype == "dup" else (edit.alt or "")
        spdi = _spdi_for_edit(vtype, p, q, inserted, sequence, sequence_id)
        allele = _allele_from_spdi(spdi, data_proxy)
    else:
        raise NotMintableError(f"{vtype!r} variants have no VRS representation")

    allele.expressions = [Expression(syntax=_hgvs_syntax(hgvs_component), value=hgvs_component)]
    return allele


def _project_c_to_n(parsed: Any, hdp: Any, hgvs_component: str) -> Any:
    """Project a ``c.`` position onto the accession's own (``n.``) sequence.

    ``n.``, ``g.`` and ``p.`` positions already index that sequence and never reach this function.
    """
    try:
        return _variant_mapper(hdp).c_to_n(parsed)
    except requests.exceptions.RequestException as e:
        raise ReferenceUnavailableError(f"cdot-rest is unavailable: {e}") from e
    except hgvs.exceptions.HGVSDataNotAvailableError as e:
        raise SequenceUnresolvedError(f"cdot has no transcript {parsed.ac!r}: {e}") from e
    except hgvs.exceptions.HGVSInvalidIntervalError as e:
        raise NotMintableError(f"{hgvs_component!r} is outside the transcript: {e}") from e


@lru_cache(maxsize=None)
def _parser() -> Any:
    # Typed Any: hgvs ships no py.typed marker, and SequenceVariant's attrs-generated attributes
    # (.ac, .type, .posedit) aren't visible to mypy even with ignore_missing_imports.
    return hgvs.parser.Parser()


@lru_cache(maxsize=None)
def _variant_mapper(hdp: Any) -> hgvs.variantmapper.VariantMapper:
    """One ``VariantMapper`` per ``hdp``, memoized for the lifetime of the caller's run."""
    return hgvs.variantmapper.VariantMapper(hdp)


@lru_cache(maxsize=None)
def _cached_refget(seqrepo: Any, accession: str) -> str:
    """``resolve_refget``, memoized per ``(seqrepo, accession)`` for the lifetime of the caller's run."""
    return resolve_refget(seqrepo, accession)


# -- shared SPDI/identity construction, independent of the source representation ----------------------


def _spdi_for_edit(vtype: str, p: int, q: int, inserted: str, sequence: str, sequence_id: str) -> str:
    """Convert a sub/del/dup/ins/delins edit to a ``<sequence_id>:<start>:<deletion length>:<inserted>``
    SPDI expression.

    Start is 0-based. For a single-position form, ``q = p``. For ``ins`` and ``dup``, the start is the
    boundary right after 1-based position ``p`` or ``q``: both are pure insertions at that boundary,
    with nothing deleted -- ``dup`` differs only in that *inserted* is read back from the reference
    itself rather than given explicitly.
    """
    if vtype == "sub":
        start, deletion_length = p - 1, 1
    elif vtype == "del":
        start, deletion_length, inserted = p - 1, q - p + 1, ""
    elif vtype == "dup":
        start, deletion_length = q, 0
        inserted = sequence[p - 1 : q]
    elif vtype == "ins":
        start, deletion_length = p, 0
    else:  # delins
        start, deletion_length = p - 1, q - p + 1

    return f"{sequence_id}:{start}:{deletion_length}:{inserted}"


def _allele_from_spdi(spdi: str, data_proxy: Any) -> Allele:
    """Translate a SPDI expression to a VRS allele.

    Uses ``AlleleTranslator._from_spdi`` rather than its HGVS-string path: ``ga4gh.vrs``'s
    ``HgvsTools`` opens a UTA connection whenever it's constructed.
    """
    translator = AlleleTranslator(data_proxy=data_proxy)
    allele = translator._from_spdi(spdi, do_normalize=False)
    if allele is None:
        raise MintError(f"Could not build an SPDI allele from {spdi!r}")
    return normalize_and_identify(allele, data_proxy)


def _identical_span_allele(start: int, end: int, data_proxy: Any, sequence_id: str) -> Allele:
    """Build the allele for a target-identical span directly, as dcd-mapping's
    ``build_ref_identical_allele`` does, minus its metadata lookup: a SequenceLocation over the span
    with a no-change ReferenceLengthExpression, whose repeat subunit is the whole span so it tiles
    back to itself.
    """
    location = SequenceLocation(
        sequenceReference=SequenceReference(refgetAccession=sequence_id),
        start=start,
        end=end,
    )
    allele = Allele(
        location=location,
        state=ReferenceLengthExpression(length=end - start, repeatSubunitLength=end - start),
    )
    return normalize_and_identify(allele, data_proxy)


def _installed_vrs_version() -> str:
    return _package_version("ga4gh.vrs")


# -- #870: submitted_level, mint_variant, classify_mint_outcome -------------------------------------

# Public because it is also the answer to "would this HGVS yield a level at all?" — #871's backfill
# builds its SQL predicate from these keys so it doesn't re-examine, on every run, variants whose
# level is null because nothing here maps their prefix (a legacy placeholder, an `o.` circular genome).
SUBMITTED_LEVEL_BY_TYPE = {
    "g": SubmittedLevel.genomic,
    "c": SubmittedLevel.coding,
    "n": SubmittedLevel.noncoding,
    "m": SubmittedLevel.mitochondrial,
    "r": SubmittedLevel.rna,
    "p": SubmittedLevel.protein,
}


def submitted_level(hgvs_nt: Optional[str], hgvs_pro: Optional[str]) -> Optional[SubmittedLevel]:
    """The coordinate type of whichever of *hgvs_nt*/*hgvs_pro* a variant was submitted with.

    Picks ``hgvs_nt`` when it's set, otherwise ``hgvs_pro``; never reads ``hgvs_splice``, which is a
    secondary description of the same edit, not an independent coordinate system. Returns ``None``
    when neither column is set, or for a legacy ``_wt``/``_sy`` placeholder (neither names a real
    coordinate type). The only place this column rule lives: minting below and #872's ``targetHgvs``
    both call it.
    """
    value = hgvs_nt if hgvs_nt else hgvs_pro
    if not value:
        return None

    _, sep, rest = value.partition(":")
    type_letter = (rest if sep else value)[:1]
    return SUBMITTED_LEVEL_BY_TYPE.get(type_letter)


def mint_variant(
    hgvs_nt: Optional[str],
    hgvs_pro: Optional[str],
    targets: Sequence[Any],
    *,
    hdp: Any,
    data_proxy: Any,
    seqrepo: Any,
) -> Union[MintResult, MintFailure]:
    """Mint the pre-mapped VRS for one variant's submitted HGVS (whichever of *hgvs_nt*/*hgvs_pro*
    :func:`submitted_level` would pick), against its target in *targets*.

    The target is found from the accession or label prefix of a fully qualified HGVS string; a bare
    string (no prefix) uses *targets*' only entry. For a sequence target, parses the bare edit with
    ``mavehgvs.Variant`` against the sequence upload validation checked it against (the target
    sequence for a nucleotide column, or its translation for a protein column on a DNA target) and
    mints via :func:`mint_sequence_target_variation`. For an accession target, mints the fully
    qualified string via :func:`mint_accession_target_variation`.

    Never raises: every failure, including an unresolvable target, comes back as a ``MintFailure``
    wrapping the exception, so a caller can record it without a try/except of its own.
    """
    value = hgvs_nt if hgvs_nt else hgvs_pro
    try:
        if not value or value.strip().lower() in _LEGACY_SENTINELS:
            raise NotMintableError(f"{value!r} has no HGVS to mint")

        # Upload validation splits a variant column on " " and checks each piece separately
        # (lib/validation/dataframe/column.py), so one row may legally describe edits on several
        # targets. Minting has no such split: everything after the first colon goes to one parser.
        # Caught here rather than left to mavehgvs, whose "failed regular expression validation"
        # reads like malformed data when the string is in fact valid.
        #
        # Counting colons rather than splitting on whitespace: a target name may legally contain a
        # space ("Sample Gene:c.1A>T", and 37% of stored targets are named that way), but none
        # contains a colon, so a second colon is what marks a second qualified segment.
        if value.count(":") > 1:
            raise MintError(f"{value!r} describes several targets; minting handles one target per variant")

        if ":" in value:
            prefix_id, _, bare = value.partition(":")
        else:
            prefix_id, bare = None, value

        target = _resolve_target(prefix_id, targets)

        if target.target_accession is not None:
            return mint_accession_target_variation(value, hdp=hdp, data_proxy=data_proxy, seqrepo=seqrepo)

        sequence = _column_sequence(hgvs_nt, hgvs_pro, target.target_sequence)
        variant = Variant(bare, targetseq=sequence)
        return mint_sequence_target_variation(variant, sequence)
    except (NotMintableError, ReferenceUnavailableError, SequenceUnresolvedError, MintError) as e:
        return MintFailure(error=e)
    except Exception as e:
        return MintFailure(error=MintError(f"Failed to mint {value!r}: {e}"))


def minted_columns(outcome: MintResult) -> dict[str, Any]:
    """The three ``pre_mapped_vrs*`` column values a successful mint writes on a variant.

    One definition for both writers — the variant-creation job (#870), which puts them in the dict it
    hands ``Variant(**kwargs)``, and the backfill (#871), which sets them on an existing row — so the
    serialization they store can't drift apart.
    """
    return {
        "pre_mapped_vrs": outcome.variation.model_dump(mode="json", exclude_none=True),
        "pre_mapped_vrs_digest": outcome.digest,
        "pre_mapped_vrs_version": outcome.vrs_version,
    }


def _resolve_target(prefix_id: Optional[str], targets: Sequence[Any]) -> Any:
    """The target a fully qualified string's prefix names, or *targets*' only entry if there's none."""
    if prefix_id is None:
        if len(targets) != 1:
            raise MintError(f"No target prefix given, but the score set has {len(targets)} targets")
        return targets[0]

    for target in targets:
        if target.target_accession is not None and target.target_accession.accession == prefix_id:
            return target
        if target.target_sequence is not None and target.name == prefix_id:
            return target

    raise MintError(f"No target matches prefix {prefix_id!r}")


def _column_sequence(hgvs_nt: Optional[str], hgvs_pro: Optional[str], target_sequence: Any) -> str:
    """The sequence upload validation checked the column *value* came from against
    (``construct_target_sequence_mappings`` in ``lib/validation/dataframe/column.py``): the target
    sequence itself for ``hgvs_nt``, or its translation for ``hgvs_pro`` on a DNA target.
    """
    if hgvs_nt is None and hgvs_pro is not None and target_sequence.sequence_type == "dna":
        return translate_dna(target_sequence.sequence)[0]
    return target_sequence.sequence


def classify_mint_outcome(
    hgvs_nt: Optional[str], hgvs_pro: Optional[str], outcome: Union[MintResult, MintFailure]
) -> tuple[Disposition, EventReason]:
    """Map a :func:`mint_variant` outcome to the ``(disposition, reason)`` pair for its
    ``pre_mapped_vrs`` annotation event."""
    if isinstance(outcome, MintResult):
        return Disposition.PRESENT, EventReason.CREATED

    value = hgvs_nt if hgvs_nt else hgvs_pro
    if not value or value.strip().lower() in _LEGACY_SENTINELS:
        return Disposition.NOT_APPLICABLE, EventReason.NO_HGVS

    if isinstance(outcome.error, ReferenceUnavailableError):
        return Disposition.FAILED, EventReason.API_ERROR
    if isinstance(outcome.error, SequenceUnresolvedError):
        return Disposition.FAILED, EventReason.SEQUENCE_UNRESOLVED
    if isinstance(outcome.error, NotMintableError):
        return Disposition.NOT_APPLICABLE, EventReason.NOT_ON_SEQUENCE
    return Disposition.FAILED, EventReason.MINT_ERROR

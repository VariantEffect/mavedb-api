from enum import Enum


class EventReason(str, Enum):
    """Pipeline-wide vocabulary for a variant event's ``reason`` — the single field that says
    *what happened*, spanning present / absent / not_applicable / failed.

    Reasons are shared across jobs wherever they mean the same thing (the ``annotation_type``
    already says *which* job), and job-specific only where a case is genuinely unique. One job
    contributes its own pre-existing domain enum instead of duplicating here: ``mapping`` uses
    ``MappingOutcome`` (mapped / intronic / no_protein_consequence / failed), which mirrors the
    external dcd-mapping vocabulary. The full ``reason`` vocabulary is this enum plus that one.

    ``MIGRATED`` is the one exception to "reason means what happened": it deliberately does not
    distinguish created/preexisting/reconfirmed etc., because a one-off data migration reconstructing
    state from a legacy source cannot know which of those actually happened historically — only
    ``disposition`` (present/absent/failed) is knowable there. Using it elsewhere would misrepresent a
    live job's real observation as a backfill guess.
    """

    # spans present / absent / failed — a reconstructed observation, not a live run
    MIGRATED = "migrated"  # state reconstructed from a world lacking now required context; no per-run history

    # present — we hold the result / the step succeeded
    CREATED = "created"  # linked/registered this run (gnomAD, ClinVar, CAR)
    PREEXISTING = "preexisting"  # already held before this run (gnomAD, ClinVar, CAR)
    RECONFIRMED = "reconfirmed"  # re-verified unchanged (gnomAD, CAR force)
    CORRECTED = "corrected"  # replaced a stored value the source now assigns differently (CAR force)
    SKIPPED = "skipped"  # version-skip: already current at this source version (gnomAD, VEP)
    SUPERSEDED = "superseded"  # re-resolved within a release, newest wins (ClinVar)
    SUBMITTED = "submitted"  # LDH
    TRANSLATED = "translated"  # reverse translation
    RECONFIRMATION_SKIPPED = "reconfirmation_skipped"  # HGVS no longer buildable, existing CAID kept (CAR)

    # absent — the source or biology has nothing (informative negative)
    NO_RECORD = "no_record"  # source queried, returned nothing (gnomAD, ClinVar, VEP)
    NO_CODING_TRANSCRIPT = "no_coding_transcript"  # non-coding target has no protein consequence (RT)

    # not_applicable — we could not ask (structural gap)
    NO_CAID = "no_caid"  # no ClinGen allele id to key on (gnomAD, ClinVar)
    NO_HGVS = "no_hgvs"  # no HGVS to submit/resolve (CAR, VEP)
    MULTI_VARIANT_CAID = "multi_variant_caid"  # cis-block CAID cannot be used (ClinVar)
    PROTEIN_LEVEL_ALLELE = (
        "protein_level_allele"  # protein allele excluded from nucleotide-level annotation (ClinVar, gnomAD)
    )
    NO_ASSAY_LEVEL_HGVS = "no_assay_level_hgvs"  # no assay-level HGVS to translate (RT)
    NOT_TRANSLATABLE = "not_translatable"  # protein consequence's edit type has no DNA equivalence class (RT)
    CIS_PHASED_UNSUPPORTED = (
        "cis_phased_unsupported"  # cis-phased multivariant assay HGVS; forward parser cannot read the allele list (RT)
    )
    NOT_ON_SEQUENCE = "not_on_sequence"  # variant isn't on the target's sequence: intronic, past either end (minting)

    # failed — errored
    API_ERROR = "api_error"  # network/timeout/upstream error (ClinVar, VEP, LDH, CAR no-response, RT UTA outage)
    SERVICE_REJECTED = "service_rejected"  # external service refused the input (CAR)
    MALFORMED_RESPONSE = "malformed_response"  # unparseable/contractless response (CAR)
    TRANSLATION_FAILED = "translation_failed"  # all candidate HGVS failed translation (RT)
    TRANSLATION_ERROR = "translation_error"  # the translation engine errored (RT)
    TRANSCRIPT_UNRESOLVED = "transcript_unresolved"  # protein-coding target with no resolvable transcript (RT)
    SEQUENCE_UNRESOLVED = "sequence_unresolved"  # SeqRepo holds none or several sequences for the accession (minting)
    MINT_ERROR = "mint_error"  # any other failure building or normalizing the minted VRS object (minting)

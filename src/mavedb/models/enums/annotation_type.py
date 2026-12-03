from enum import Enum


class AnnotationType(str, Enum):
    VRS_MAPPING = "vrs_mapping"
    CROSS_LEVEL_TRANSLATION = "cross_level_translation"
    CLINGEN_ALLELE_ID = "clingen_allele_id"
    MAPPED_HGVS = "mapped_hgvs"
    VARIANT_TRANSLATION = "variant_translation"
    GNOMAD_ALLELE_FREQUENCY = "gnomad_allele_frequency"
    CLINVAR_CONTROL = "clinvar_control"
    VEP_FUNCTIONAL_CONSEQUENCE = "vep_functional_consequence"
    LDH_SUBMISSION = "ldh_submission"
    PRE_MAPPED_VRS = "pre_mapped_vrs"

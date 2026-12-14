from enum import Enum


class SubmittedLevel(str, Enum):
    """The coordinate type of the HGVS a variant was submitted with.

    Comes from ``hgvs_nt`` when it's set, otherwise from ``hgvs_pro``: a submitted fact, independent of
    the alignment layer dcd-mapping resolves a variant to. Kept separate from :class:`SequenceLevel`,
    whose genomic/cDNA/protein split names reference frames the mapper aligns to, not what the
    investigator wrote.
    """

    genomic = "genomic"
    coding = "coding"
    noncoding = "noncoding"
    mitochondrial = "mitochondrial"
    rna = "rna"
    protein = "protein"

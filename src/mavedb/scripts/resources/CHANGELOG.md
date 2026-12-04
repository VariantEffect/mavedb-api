# MaveDB Public Data Dump — Changelog

This file records what changed between versions of the MaveDB bulk data archive
published on [Zenodo](https://doi.org/10.5281/zenodo.11201736). It ships inside
every archive so the version you downloaded always carries its own history.

Versions are the Zenodo archive versions (v1, v2, …), not MaveDB API or website
release numbers. The `asOf` timestamp in `main.json` records the exact moment a
given archive was generated.

---

## [Unreleased]

### Added

- **VRS objects** — `vrs/{urn}.vrs.ndjson` for every score set that has completed
  the mapping pipeline. One record per variant placed on a reference, carrying the `pre_mapped` /
  `post_mapped` GA4GH VRS pair and the Cat-VRS `categorical_variant`. Nested objects
  cannot live in a CSV cell, so they get their own artifact; join to
  `csv/{urn}.annotations.csv` on `mavedb.post_mapped_vrs_id`. No part of this file is
  withheld on score-calibration visibility grounds, because none of it is derived
  from a calibration.
- **`mavedb.pre_mapped_vrs_id`** in `csv/{urn}.annotations.csv` — the GA4GH VRS
  identifier of the pre-mapped allele, joining to `pre_mapped.id` in
  `vrs/{urn}.vrs.ndjson`. It is the only column in the `mavedb.` group that does not
  come from the mapping pipeline, so it is populated for variants whose
  `mavedb.post_mapped_*` columns are all `NA`.

### Deprecated

- **`mapped/{urn}.mapped-variants.json`** — superseded by `vrs/{urn}.vrs.ndjson`. It
  is sourced from the pre-allele-graph mapping store, which no longer receives
  writes, so it now appears only for score sets mapped before that migration. It is
  kept for one deprecation window so existing consumers are not broken by a single
  release, but will be removed in the next major release. The old single-mapping
  shape encodes one representation per variant, a cardinality the allele graph does
  not have (one variant maps to many alleles across coordinate levels), so
  `vrs/{urn}.vrs.ndjson` is a re-shape, not a drop-in rename: migrate to it rather
  than expecting the old file to keep the old shape.

### Changed

- **`pre_mapped` in `vrs/{urn}.vrs.ndjson` is now minted by MaveDB** from the
  depositor's own HGVS on the target's own reference sequence, rather than being
  whatever the mapping pipeline recorded. Same coordinate frame, different
  provenance: it is now present for every variant with a mintable submitted HGVS,
  including variants the pipeline never placed, and is `null` only where there is no
  allele to mint (a wild-type or synonymous sentinel, a frameshift, or an
  unresolvable reference sequence). Previously it was `null` wherever the pipeline had
  recorded no assay-frame VRS. For a variant mapped before this change the minted
  object can differ from the pipeline's, which the legacy
  `mapped/{urn}.mapped-variants.json` still carries under `preMapped`; prefer the
  minted one. Which variants appear in the file is unchanged.
- **`va/{urn}.va.ndjson` follows VA-Spec 1.1.0 and Cat-VRS 1.1.1.** Field renames
  consumers must follow: a study result's `focusVariant` is `focus`; a proposition's
  `subjectVariant` is `subject`, and `objectCondition` / `objectSequenceFeature` are
  `object`. The functional classification system is
  `ga4gh-gkm-term:experimental-var-func-impact-classification`.
- The VA-Spec proposition subject is a Cat-VRS `CategoricalVariant` over the measured
  change's other representations (its genomic or transcript twin and its protein
  consequence) where it has any, with `mappings` to their ClinGen, gnomAD and ClinVar
  records.
- `mavedb.post_mapped_hgvs_g` / `_c` / `_p` describe the measured variant and its
  projections to the other levels, with the genomic string normalized. Score sets
  assayed at the protein level fill only `mavedb.post_mapped_hgvs_p`, and their
  `gnomad.*` and `clinvar.*` columns are `NA`: both are nucleotide-level resources.
  A coding change across an exon junction has `NA` for `mavedb.post_mapped_hgvs_g`.
- gnomAD frequencies are now reported from whichever release each allele's current
  record came from, rather than only from the single release the deployment serves.
  An allele not covered by a newer release previously reported `NA` for every gnomAD
  column; it now reports the frequency MaveDB actually holds, with
  `gnomad.gnomad_version` naming its release. Expect a mixture of releases within one
  file and read that column per row.

### Fixed

- The three mapping-derived artifacts are no longer omitted for score sets mapped
  after the allele-graph migration.
- `main.json` no longer names an unpublished superseding score set's URN and title.

---

## [5] — 2026-06-25

Version 5 is the first version tracked in this changelog. Versions 1–4 contained
metadata (`main.json`) plus per-score-set score and count CSVs; they predate this
file and are not itemized here. Version 5 adds variant-mapping and annotation
outputs derived from the MaveDB variant mapping pipeline.

### Added

- **Annotation CSVs** — `csv/{urn}.annotations.csv` for every score set that has
  completed the mapping pipeline. Joins external-database annotations (Ensembl VEP
  functional consequence, gnomAD v4.1 allele frequency, ClinGen Allele Registry ID)
  with post-mapped HGVS (`g.`/`c.`/`p.` and assay-level) and the GA4GH VRS digest.
- **Mapped-variant JSON** — `mapped/{urn}.mapped-variants.json` for every mapped
  score set. Each record carries the pre-mapped and post-mapped VRS alleles, the
  VRS schema version, the mapping API version, and the ClinGen allele ID, mirroring
  `GET /api/v1/score-sets/{urn}/mapped-variants`.
- **VA-Spec annotation NDJSON** — `va/{urn}.va.ndjson` for every mapped score set.
  One line per variant currently placed on a reference, carrying its highest materialized GA4GH
  VA-Spec layer (study result → functional-impact statement → pathogenicity
  statement), mirroring the `annotated-variants` streaming endpoints.
- **ClinVar release columns** in the annotation CSVs, covering the `2015_02`
  through `2026_01` annual snapshots.

### Changed

- **CSV columns are now namespaced.** Every column carries a source prefix
  separated by a dot: score columns are `scores.*` (e.g. `scores.score`), counts
  are `counts.*`, mapping-pipeline columns are `mavedb.*`, and external annotations
  are `vep.*` / `gnomad.*` / `clingen.*`. Core identifier columns (`accession`,
  `hgvs_nt`, `hgvs_pro`, `hgvs_splice`) remain unprefixed. **Consumers that parsed
  earlier archives by bare column name (e.g. `score`) must update to the namespaced
  names.**
- **Cis-phased (haplotype) variants** are now combined into a single HGVS
  expression in the CSV outputs where a combined expression can be derived.
- Mapped-variant and VA-Spec outputs include only the **current** mapping for each
  variant; superseded mappings are excluded.

### Fixed

- VA-Spec annotation output is now valid and round-trippable (it deserializes back
  into GA4GH VA-Spec objects without loss).

### Notes

- Annotation, mapped-variant, and VA-Spec files are present **only** for score sets
  that have completed the mapping pipeline. Unmapped score sets ship scores/counts
  CSVs only, as before.
- See `README.md` in this archive for the full file layout, column definitions, and
  caveats.

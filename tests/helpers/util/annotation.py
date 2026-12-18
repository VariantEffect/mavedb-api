"""Seeding helpers for the new-model annotation substrate.

The serving layer (the lean whole-set view, the ``/variants/{urn}`` detail envelope, allele
annotations, and the score-set clinical-controls routes) reads a variant's mapped alleles and
their annotations through the ``MappingRecord`` / ``Allele`` / ``MappingRecordAllele`` graph and
the per-source link tables (``ClinvarAlleleLink`` / ``GnomadAlleleLink`` / ``VepAlleleConsequence``)
— not the legacy ``MappedVariant`` association tables. These helpers build that graph in tests so a
score set's variants carry alleles and annotations the way the mapping/annotation pipeline would.

``seed_mapping_record`` is the single reusable builder; higher-level helpers (e.g.
``link_clinical_controls_to_alleles``) compose it.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Optional, Sequence, Union

from sqlalchemy import select
from sqlalchemy.orm import Session

from mavedb.models.allele import Allele
from mavedb.models.clinical_control import ClinvarControl
from mavedb.models.clinvar_allele_link import ClinvarAlleleLink
from mavedb.models.gnomad_allele_link import GnomadAlleleLink
from mavedb.models.mapping_record import MappingRecord
from mavedb.models.mapping_record_allele import MappingRecordAllele
from mavedb.models.projection_group import ProjectionGroup
from mavedb.models.variant import Variant
from mavedb.models.vep_allele_consequence import VepAlleleConsequence

_BASE64URL = re.compile(r"[A-Za-z0-9_-]{1,32}")
"""A tag ``vrs_id`` can pad into a digest: one to 32 base64url characters."""


def vrs_id(tag: str) -> str:
    """A valid GA4GH allele id: ``ga4gh:VA.`` plus ``tag`` padded to 32 base64url characters."""
    if not _BASE64URL.fullmatch(tag):
        raise ValueError(f"tag must be 1-32 base64url characters, got {tag!r}")
    return f"ga4gh:VA.{tag.ljust(32, '0')}"


@dataclass(eq=False)
class GroupSpec:
    """A ProjectionGroup row on a mapping record: one variant described at the c./g./p. levels.

    Specs that share a GroupSpec instance join that one group; its HGVS strings are written as given.
    """

    hgvs_c: Optional[str] = None
    hgvs_g: Optional[str] = None
    hgvs_p: Optional[str] = None


@dataclass
class AlleleSpec:
    """One allele on a mapping record, plus the annotations that hang off it.

    Digests are the allele's identity in the serving layer: a digest already seeded reuses that allele, so give
    a shared allele's annotations on one spec only.
    ``group`` places the allele in a ProjectionGroup (see ``GroupSpec``).
    ``clinvar_control_ids`` / ``gnomad_variant_ids`` reference rows seeded elsewhere (the router
    fixtures seed ClinVar controls with ids 1 and 2); each id becomes a live link on this allele.
    """

    digest: str
    level: str = "cdna"
    is_authoritative: bool = False
    clingen_allele_id: Optional[str] = None
    hgvs_c: Optional[str] = None
    hgvs_p: Optional[str] = None
    hgvs_g: Optional[str] = None
    post_mapped: Optional[dict] = None
    vep_consequence: Optional[str] = None
    group: Optional[GroupSpec] = None
    clinvar_control_ids: Sequence[int] = field(default_factory=tuple)
    gnomad_variant_ids: Sequence[int] = field(default_factory=tuple)


def seed_mapping_record(
    session: Session,
    variant: Union[Variant, str],
    *,
    alleles: Sequence[AlleleSpec],
    assay_level: str = "cdna",
    hgvs_assay_level: Optional[str] = None,
    mapping_api_version: str = "test.0.0",
    pre_mapped: Optional[dict] = None,
    valid_from: Optional[datetime] = None,
) -> MappingRecord:
    """Give ``variant`` a live mapping record carrying ``alleles`` and their annotations.

    ``variant`` may be a ``Variant`` instance or its URN. ``pre_mapped`` sets the record's assayed-level
    VRS (the flat ``preMapped`` field on the variant detail). When ``valid_from`` is set it stamps the
    record, its allele links, and every annotation link, so ``as_of`` reconstruction tests can place
    the whole graph at a chosen instant (absent it, ``valid_from`` defaults to ``now()`` and the row
    is live). Each distinct ``GroupSpec`` instance among the specs becomes one ProjectionGroup row with
    its HGVS strings copied verbatim. Returns the created ``MappingRecord``.
    """
    if isinstance(variant, str):
        resolved = session.scalar(select(Variant).where(Variant.urn == variant))
        assert resolved is not None, f"variant with URN '{variant}' not found"
        variant = resolved

    record = MappingRecord(
        variant_id=variant.id,
        score_set_id=variant.score_set_id,
        assay_level=assay_level,
        hgvs_assay_level=hgvs_assay_level,
        mapping_api_version=mapping_api_version,
        pre_mapped=pre_mapped,
    )
    if valid_from is not None:
        record.valid_from = valid_from
    session.add(record)
    session.commit()

    # Keyed by instance identity so equal-looking GroupSpecs stay distinct groups.
    groups: dict[int, ProjectionGroup] = {}
    for spec in alleles:
        if spec.group is None or id(spec.group) in groups:
            continue
        group = ProjectionGroup(
            mapping_record_id=record.id,
            score_set_id=record.score_set_id,
            hgvs_c=spec.group.hgvs_c,
            hgvs_g=spec.group.hgvs_g,
            hgvs_p=spec.group.hgvs_p,
        )
        if valid_from is not None:
            group.valid_from = valid_from
        groups[id(spec.group)] = group

    session.add_all(groups.values())
    session.flush()

    # Alleles are deduplicated by digest, so one seeded under the same digest before is reused (an allele
    # several records share, like a protein consequence).
    for spec in alleles:
        allele = session.scalar(select(Allele).where(Allele.vrs_digest == spec.digest))
        if allele is None:
            allele = Allele(
                vrs_digest=spec.digest,
                level=spec.level,
                clingen_allele_id=spec.clingen_allele_id,
                hgvs_c=spec.hgvs_c,
                hgvs_p=spec.hgvs_p,
                hgvs_g=spec.hgvs_g,
                post_mapped=spec.post_mapped if spec.post_mapped is not None else {"type": "Allele"},
            )
            session.add(allele)
            session.commit()

        links: list[Any] = [
            MappingRecordAllele(
                mapping_record_id=record.id,
                score_set_id=record.score_set_id,
                allele_id=allele.id,
                is_authoritative=spec.is_authoritative,
                projection_group=groups[id(spec.group)].id if spec.group is not None else None,
            )
        ]
        if spec.vep_consequence is not None:
            links.append(
                VepAlleleConsequence(
                    allele_id=allele.id,
                    functional_consequence=spec.vep_consequence,
                    source_version="116",
                    access_date="2026-01-01",
                )
            )
        links.extend(ClinvarAlleleLink(allele_id=allele.id, clinvar_control_id=cid) for cid in spec.clinvar_control_ids)
        links.extend(GnomadAlleleLink(allele_id=allele.id, gnomad_variant_id=gid) for gid in spec.gnomad_variant_ids)

        if valid_from is not None:
            for link in links:
                link.valid_from = valid_from
        session.add_all(links)

    session.commit()
    return record


def add_clinvar_control(db, mapped_variant, significance, review_status, db_version):
    """Link a control to the variant's authoritative allele, which is where the CSV layer reads it."""
    control = ClinvarControl(
        db_identifier="183058",
        gene_symbol="PTEN",
        clinical_significance=significance,
        clinical_review_status=review_status,
        db_name="ClinVar",
        db_version=db_version,
    )
    db.add(control)
    db.commit()

    allele = db.scalars(
        select(Allele)
        .join(MappingRecordAllele, MappingRecordAllele.allele_id == Allele.id)
        .join(MappingRecord, MappingRecord.id == MappingRecordAllele.mapping_record_id)
        .where(MappingRecord.variant_id == mapped_variant.variant_id)
        .where(MappingRecordAllele.is_authoritative.is_(True))
    ).first()
    assert allele is not None, "no authoritative allele to link a ClinVar control to"

    db.add(ClinvarAlleleLink(allele_id=allele.id, clinvar_control_id=control.id))
    db.commit()

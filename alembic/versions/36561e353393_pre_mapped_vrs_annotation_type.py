"""pre_mapped_vrs annotation type

Adds the ``pre_mapped_vrs`` value to ``ck_annotation_event_subject``'s variant-subject list, so minting
(#868-#870) can record one annotation event per variant. ``annotation_event`` runs to tens of millions
of rows on staging, so the constraint is replaced with a ``NOT VALID`` one (an instant catalog change)
and validated in a separate statement (``VALIDATE CONSTRAINT`` scans the table without blocking writes).

Revision ID: 36561e353393
Revises: 29935f9d7f0e
Create Date: 2026-11-24

"""

from alembic import op

# revision identifiers, used by Alembic.
revision = "36561e353393"
down_revision = "29935f9d7f0e"
branch_labels = None
depends_on = None

_OLD_VARIANT_TYPES = "'vrs_mapping', 'cross_level_translation', 'variant_translation', 'ldh_submission'"
_NEW_VARIANT_TYPES = f"{_OLD_VARIANT_TYPES}, 'pre_mapped_vrs'"
_ALLELE_TYPES = (
    "'clingen_allele_id', 'gnomad_allele_frequency', 'vep_functional_consequence', 'clinvar_control', 'mapped_hgvs'"
)


def _constraint_check(variant_types: str) -> str:
    return (
        f"(annotation_type IN ({variant_types}) AND variant_id IS NOT NULL AND allele_id IS NULL) "
        f"OR (annotation_type IN ({_ALLELE_TYPES}) AND allele_id IS NOT NULL AND variant_id IS NULL)"
    )


def upgrade():
    op.execute("ALTER TABLE annotation_event DROP CONSTRAINT ck_annotation_event_subject")
    op.execute(
        "ALTER TABLE annotation_event ADD CONSTRAINT ck_annotation_event_subject "
        f"CHECK ({_constraint_check(_NEW_VARIANT_TYPES)}) NOT VALID"
    )
    op.execute("ALTER TABLE annotation_event VALIDATE CONSTRAINT ck_annotation_event_subject")


def downgrade():
    op.execute("DELETE FROM annotation_event WHERE annotation_type = 'pre_mapped_vrs'")
    op.execute("ALTER TABLE annotation_event DROP CONSTRAINT ck_annotation_event_subject")
    op.execute(
        "ALTER TABLE annotation_event ADD CONSTRAINT ck_annotation_event_subject "
        f"CHECK ({_constraint_check(_OLD_VARIANT_TYPES)}) NOT VALID"
    )
    op.execute("ALTER TABLE annotation_event VALIDATE CONSTRAINT ck_annotation_event_subject")

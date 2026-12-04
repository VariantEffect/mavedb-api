"""pre_mapped_vrs annotation type

Adds the ``pre_mapped_vrs`` value to ``ck_annotation_status_subject``'s variant-subject list, so minting
(#868-#870) can record one status per variant. ``annotation_status`` runs to millions of rows, so the
constraint is replaced with a ``NOT VALID`` one (an instant catalog change) and validated in a separate
statement (``VALIDATE CONSTRAINT`` scans the table without blocking writes).

Minting produces no allele, so the type also belongs to ``CAID_INDEPENDENT_TYPES`` in
``models/annotation_status.py``; that classification is code-only and needs no schema change.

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

# Kept verbatim from 9a73f37ec1bc rather than imported: a revision must replay from an empty database
# without importing mavedb.*, and must not shift when the application enums later change.
_OLD_VARIANT_TYPES = "'vrs_mapping', 'cross_level_translation', 'ldh_submission'"
_NEW_VARIANT_TYPES = f"{_OLD_VARIANT_TYPES}, 'pre_mapped_vrs'"
_ALLELE_TYPES = (
    "'clingen_allele_id', 'gnomad_allele_frequency', 'vep_functional_consequence', 'clinvar_allele_id', "
    "'clinvar_control'"
)


def _constraint_check(variant_types: str) -> str:
    return (
        f"(annotation_type IN ({variant_types}) AND variant_id IS NOT NULL AND allele_id IS NULL) "
        f"OR (annotation_type IN ({_ALLELE_TYPES}) AND allele_id IS NOT NULL AND variant_id IS NULL)"
    )


def upgrade():
    op.execute("ALTER TABLE annotation_status DROP CONSTRAINT ck_annotation_status_subject")
    op.execute(
        "ALTER TABLE annotation_status ADD CONSTRAINT ck_annotation_status_subject "
        f"CHECK ({_constraint_check(_NEW_VARIANT_TYPES)}) NOT VALID"
    )
    op.execute("ALTER TABLE annotation_status VALIDATE CONSTRAINT ck_annotation_status_subject")


def downgrade():
    op.execute("DELETE FROM annotation_status WHERE annotation_type = 'pre_mapped_vrs'")
    op.execute("ALTER TABLE annotation_status DROP CONSTRAINT ck_annotation_status_subject")
    op.execute(
        "ALTER TABLE annotation_status ADD CONSTRAINT ck_annotation_status_subject "
        f"CHECK ({_constraint_check(_OLD_VARIANT_TYPES)}) NOT VALID"
    )
    op.execute("ALTER TABLE annotation_status VALIDATE CONSTRAINT ck_annotation_status_subject")

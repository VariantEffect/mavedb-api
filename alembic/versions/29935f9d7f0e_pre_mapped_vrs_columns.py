"""pre_mapped_vrs_columns

Adds the columns minting (#868-#870) will write: the pre-mapped VRS object, its digest and version,
and ``submitted_level``, the coordinate type of the HGVS a variant was minted from. All four are facts
about what the investigator submitted, so they live on the variant, not on the mapping record. Schema
change only: nothing writes to these columns yet.

Building the digest index takes a lock that blocks writes to ``variants``, so in a populated database
build it by hand first, which makes this migration's index creation a no-op:

    CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_variants_pre_mapped_vrs_digest ON variants (pre_mapped_vrs_digest);

Revision ID: 29935f9d7f0e
Revises: 4cb129146996
Create Date: 2026-09-18 11:33:50.530384

"""

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

# revision identifiers, used by Alembic.
revision = "29935f9d7f0e"
down_revision = "4cb129146996"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("variants", sa.Column("pre_mapped_vrs", postgresql.JSONB(astext_type=sa.Text()), nullable=True))
    op.add_column("variants", sa.Column("pre_mapped_vrs_digest", sa.String(), nullable=True))
    op.add_column("variants", sa.Column("pre_mapped_vrs_version", sa.String(), nullable=True))
    op.add_column("variants", sa.Column("submitted_level", sa.String(length=16), nullable=True))
    op.create_check_constraint(
        "submitted_level",
        "variants",
        "submitted_level IN ('genomic', 'coding', 'noncoding', 'mitochondrial', 'rna', 'protein')",
    )
    op.execute("CREATE INDEX IF NOT EXISTS ix_variants_pre_mapped_vrs_digest ON variants (pre_mapped_vrs_digest)")


def downgrade():
    op.execute("DROP INDEX IF EXISTS ix_variants_pre_mapped_vrs_digest")
    op.drop_constraint("submitted_level", "variants", type_="check")
    op.drop_column("variants", "submitted_level")
    op.drop_column("variants", "pre_mapped_vrs_version")
    op.drop_column("variants", "pre_mapped_vrs_digest")
    op.drop_column("variants", "pre_mapped_vrs")

"""add is_meta_analysis to experiments, unique per experiment set

An experiment set holds at most one meta-analysis experiment, but the create path found an existing one by
querying, which under row-level security misses another user's private meta-analysis and creates a second
(#879). The partial unique index holds the rule over every row. Backfilled from the score sets that
meta-analyze others; production has no experiment set with two, so the index builds.

Revision ID: b7e4c2a91d35
Revises: 7cb486bb2989
Create Date: 2026-12-10

"""

import sqlalchemy as sa

from alembic import op

# revision identifiers, used by Alembic.
revision = "b7e4c2a91d35"
down_revision = "7cb486bb2989"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("experiments", sa.Column("is_meta_analysis", sa.Boolean(), nullable=False, server_default="false"))
    # In one transaction with 7cb486bb2989, which rewrites experiments, this UPDATE queues the deferred key's check
    # on every public row it touches, and CREATE INDEX refuses a table with checks pending.
    op.execute("SET CONSTRAINTS fk_experiments_public_experiment_set IMMEDIATE")
    op.execute(
        """
        UPDATE experiments e SET is_meta_analysis = true
        WHERE EXISTS (
            SELECT 1 FROM scoresets s
            JOIN scoreset_meta_analysis_sources m ON m.meta_analysis_scoreset_id = s.id
            WHERE s.experiment_id = e.id
        )
        """
    )
    op.execute("SET CONSTRAINTS fk_experiments_public_experiment_set DEFERRED")
    op.create_index(
        "ix_experiments_meta_analysis_experiment_set_id",
        "experiments",
        ["experiment_set_id"],
        unique=True,
        postgresql_where=sa.text("is_meta_analysis"),
    )


def downgrade():
    op.drop_index("ix_experiments_meta_analysis_experiment_set_id", table_name="experiments")
    op.drop_column("experiments", "is_meta_analysis")

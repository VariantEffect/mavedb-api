"""move the unmodelled tables left over in production to the scratch schema

Six tables were made by hand in production and came into the schema through the baseline's dump. No model
describes them and nothing reads them. In ``public`` each needs a registry entry and would need a decision
about row-level security, so they move to ``scratch``, where tables made by hand live. A database built from
the baseline has them empty and moves them too; the next baseline leaves ``scratch`` out.

Revision ID: a3d9f1c6e248
Revises: b7e4c2a91d35
Create Date: 2026-12-16

"""

from alembic import op

# revision identifiers, used by Alembic.
revision = "a3d9f1c6e248"
down_revision = "b7e4c2a91d35"
branch_labels = None
depends_on = None

TABLES = (
    "mavedb_ldh_records",
    "mavedb_ldh_records_audit",
    "mavedb_staging_mapped_clinvar_allele_ids_1",
    "mavedb_staging_mapped_variants_clinical_controls",
    "variants_to_sync",
    "vep_functional_consequence_archive",
)


def upgrade():
    # Creating a schema needs the master user, so the role bootstrap makes it. A database set up before it did
    # has none.
    op.execute(
        "DO $$ BEGIN IF to_regnamespace('scratch') IS NULL THEN RAISE EXCEPTION "
        "'Schema scratch does not exist. Run python -m mavedb.scripts.bootstrap_roles setup --commit "
        "against this database as the master user, then upgrade again.'; END IF; END $$"
    )
    for table in TABLES:
        op.execute(f"ALTER TABLE IF EXISTS public.{table} SET SCHEMA scratch")


def downgrade():
    for table in TABLES:
        op.execute(f"ALTER TABLE IF EXISTS scratch.{table} SET SCHEMA public")

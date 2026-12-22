"""drop the trigger that marked a score set's alleles as published inside the publish request

Publishing set ``alleles.first_published_at`` on every allele the score set links, in one UPDATE fired by a
trigger on ``scoresets``. That UPDATE rewrites wide rows: about 33 seconds for 21,000 alleles on production's
instance class, so publishing a large score set ran past the api's statement timeout and failed. The worker's
publish pipeline marks them now, after the request (#1071).

The ``alleles`` policy shows an allele that isn't marked yet through its visible links, so an allele waiting for
the worker is still shown, only more slowly. The trigger on ``mapping_record_alleles`` stays: the worker fires
it, and the worker has no statement timeout.

Revision ID: c4f2a8e61b07
Revises: a3d9f1c6e248
Create Date: 2026-12-17

"""

from alembic import op

# revision identifiers, used by Alembic.
revision = "c4f2a8e61b07"
down_revision = "a3d9f1c6e248"
branch_labels = None
depends_on = None


def upgrade():
    op.execute("DROP TRIGGER scoresets_mark_alleles_published ON scoresets")
    op.execute("DROP FUNCTION mavedb_mark_alleles_published_by_score_set()")


def downgrade():
    op.execute("""CREATE FUNCTION mavedb_mark_alleles_published_by_score_set() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE alleles a
       SET first_published_at = coalesce(NEW.published_date, current_date)
      FROM mapping_record_alleles m
     WHERE m.score_set_id = NEW.id
       AND a.id = m.allele_id
       AND a.first_published_at IS NULL;
    RETURN NULL;
END
$$""")
    op.execute(
        "CREATE TRIGGER scoresets_mark_alleles_published AFTER UPDATE OF private ON scoresets "
        "FOR EACH ROW WHEN (OLD.private AND NOT NEW.private) "
        "EXECUTE FUNCTION mavedb_mark_alleles_published_by_score_set()"
    )

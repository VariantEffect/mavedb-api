"""enforce publication invariants with constraints

Once row-level security hides private rows from the api, Python can't check what it can't see, so three things the
code assumes about published records become constraints (#893):

- A score set, experiment or experiment set is private exactly while it has no published date.
- A primary calibration is public.
- A public score set's experiment is public, and a public experiment's experiment set is public. The policies show
  a parent to anyone who can see one of its children (#564), which is safe only if this holds.

The last one spans two tables, so it's a foreign key. The child gets a generated column that's false when the
child is public and null when it's private, and a key from (parent id, that column) to the parent's (id, private).
A key with a null column isn't checked, so a private child is unconstrained. The key is deferred so publishing can
update a record and its parents in any order within one transaction.

Production held two experiment sets that were private under a public experiment, each already carrying a published
URN. The upgrade makes those public, dated from their earliest public experiment. Any other violating row fails the
upgrade, for a person to look at; the downgrade doesn't make the repaired rows private again.

The four tables are a few megabytes each. Every statement takes an ACCESS EXCLUSIVE lock (SHARE ROW EXCLUSIVE for
the foreign keys) that's held until the upgrade commits, so NOT VALID followed by VALIDATE would shorten nothing.

Revision ID: 7cb486bb2989
Revises: f9bc27dae3b8
Create Date: 2026-12-04

"""

from alembic import op

# revision identifiers, used by Alembic.
revision = "7cb486bb2989"
down_revision = "f9bc27dae3b8"
branch_labels = None
depends_on = None

RECORD_TABLES = ("scoresets", "experiments", "experiment_sets")

# child table, its parent key column, the generated column, parent table, foreign key name
PARENT_KEYS = (
    ("scoresets", "experiment_id", "experiment_must_be_public", "experiments", "fk_scoresets_public_experiment"),
    (
        "experiments",
        "experiment_set_id",
        "experiment_set_must_be_public",
        "experiment_sets",
        "fk_experiments_public_experiment_set",
    ),
)


def upgrade():
    op.execute(
        """
        UPDATE experiment_sets
           SET private = false, published_date = child.first_published
          FROM (
                SELECT experiment_set_id, min(published_date) AS first_published
                  FROM experiments
                 WHERE NOT private
                 GROUP BY experiment_set_id
               ) child
         WHERE child.experiment_set_id = experiment_sets.id
           AND experiment_sets.private
           AND experiment_sets.urn NOT LIKE 'tmp:%'
        """
    )

    for table in RECORD_TABLES:
        op.execute(
            f"ALTER TABLE {table} ADD CONSTRAINT ck_{table}_private_until_published "
            "CHECK (private = (published_date IS NULL))"
        )
    op.execute(
        "ALTER TABLE score_calibrations ADD CONSTRAINT ck_score_calibrations_primary_is_public "
        'CHECK (NOT ("primary" AND private))'
    )

    for child, parent_id, must_be_public, parent, name in PARENT_KEYS:
        op.execute(f"ALTER TABLE {parent} ADD CONSTRAINT uq_{parent}_id_private UNIQUE (id, private)")
        op.execute(
            f"ALTER TABLE {child} ADD COLUMN {must_be_public} boolean "
            "GENERATED ALWAYS AS (CASE WHEN private THEN NULL ELSE false END) STORED"
        )
        op.execute(
            f"ALTER TABLE {child} ADD CONSTRAINT {name} FOREIGN KEY ({parent_id}, {must_be_public}) "
            f"REFERENCES {parent} (id, private) DEFERRABLE INITIALLY DEFERRED"
        )


def downgrade():
    for child, _, must_be_public, parent, name in reversed(PARENT_KEYS):
        op.execute(f"ALTER TABLE {child} DROP CONSTRAINT {name}")
        op.execute(f"ALTER TABLE {child} DROP COLUMN {must_be_public}")
        op.execute(f"ALTER TABLE {parent} DROP CONSTRAINT uq_{parent}_id_private")

    op.execute("ALTER TABLE score_calibrations DROP CONSTRAINT ck_score_calibrations_primary_is_public")
    for table in reversed(RECORD_TABLES):
        op.execute(f"ALTER TABLE {table} DROP CONSTRAINT ck_{table}_private_until_published")

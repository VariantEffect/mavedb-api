# ruff: noqa: E402

import pytest

pytest.importorskip("psycopg2")

from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from mavedb.models.enums.submitted_level import SubmittedLevel
from mavedb.models.variant import Variant


@pytest.mark.unit
@pytest.mark.parametrize(
    "urn, expected",
    [("urn:mavedb:00000053-a-1#648022", 648022), ("tmp:0c8d1a2e-5f3b-4c6d-9e7f-1a2b3c4d5e6f#1", 1), (None, None)],
)
def test_variant_number_is_the_integer_after_the_hash(urn, expected):
    assert Variant(urn=urn).variant_number == expected


@pytest.mark.integration
def test_pre_mapped_vrs_fields_round_trip(session, setup_lib_db_with_variant):
    variant = setup_lib_db_with_variant
    pre_mapped_vrs = {
        "type": "Allele",
        "location": {
            "type": "SequenceLocation",
            "sequenceReference": {"type": "SequenceReference", "refgetAccession": "SQ.test"},
            "start": 10,
            "end": 11,
        },
        "state": {"type": "LiteralSequenceExpression", "sequence": "A"},
    }

    variant.pre_mapped_vrs = pre_mapped_vrs
    variant.pre_mapped_vrs_digest = "ga4gh:VA.test-digest"
    variant.pre_mapped_vrs_version = "2.0"
    variant.submitted_level = SubmittedLevel.genomic
    session.commit()
    session.refresh(variant)

    assert variant.pre_mapped_vrs == pre_mapped_vrs
    assert variant.pre_mapped_vrs_digest == "ga4gh:VA.test-digest"
    assert variant.pre_mapped_vrs_version == "2.0"
    assert variant.submitted_level == SubmittedLevel.genomic


@pytest.mark.integration
def test_pre_mapped_vrs_none_stores_sql_null_not_json_null(session, setup_lib_db_with_variant):
    variant = setup_lib_db_with_variant
    variant.pre_mapped_vrs = {"type": "Allele"}
    session.commit()

    variant.pre_mapped_vrs = None
    session.commit()

    is_sql_null = session.execute(
        text("SELECT pre_mapped_vrs IS NULL FROM variants WHERE id = :id"), {"id": variant.id}
    ).scalar()
    assert is_sql_null is True


@pytest.mark.integration
def test_submitted_level_outside_enum_fails_the_check(session, setup_lib_db_with_variant):
    variant = setup_lib_db_with_variant

    # Bypass the ORM's own Enum validation to prove the database CHECK itself rejects an invalid value,
    # independent of application code going through SubmittedLevel. Postgres checks a CHECK constraint
    # on the statement itself, not deferred to commit.
    with pytest.raises(IntegrityError):
        session.execute(text("UPDATE variants SET submitted_level = 'invalid' WHERE id = :id"), {"id": variant.id})
    session.rollback()

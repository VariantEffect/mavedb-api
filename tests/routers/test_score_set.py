# ruff: noqa: E402

import asyncio
import csv
import io
import json
import re
import threading
from copy import deepcopy
from datetime import date, datetime, timezone
from io import StringIO
from types import SimpleNamespace
from unittest.mock import ANY, patch

import jsonschema
import pandas as pd
import pytest
from humps import camelize
from sqlalchemy import event, insert, select, text

arq = pytest.importorskip("arq")
cdot = pytest.importorskip("cdot")
fastapi = pytest.importorskip("fastapi")

from mavedb.db.errors import ConnectionDropped
from mavedb.db.timeouts import PUBLISH_STATEMENT_TIMEOUT_SECONDS
from mavedb.lib.annotation.annotate import variant_study_result
from mavedb.lib.annotation.exceptions import MappingDataDoesntExistException
from mavedb.lib.csv import build_limiter
from mavedb.lib.csv.fetch import CSV_BATCH_SIZE
from mavedb.lib.csv.score_set import get_score_set_variants_as_csv
from mavedb.lib.exceptions import NonexistentOrcidUserError
from mavedb.lib.logging.context import logging_context_scope
from mavedb.lib.score_distribution import summarize_scores
from mavedb.lib.score_set_variants import LEAN_VARIANT_BATCH_SIZE, get_lean_score_set_variants
from mavedb.lib.validation.urn_re import MAVEDB_EXPERIMENT_URN_RE, MAVEDB_SCORE_SET_URN_RE, MAVEDB_TMP_URN_RE
from mavedb.models.annotation_status import AnnotationStatus
from mavedb.models.clinvar_allele_link import ClinvarAlleleLink
from mavedb.models.collection import Collection as CollectionDbModel
from mavedb.models.enums.annotation_type import AnnotationType
from mavedb.models.enums.disposition import Disposition
from mavedb.models.enums.processing_state import ProcessingState
from mavedb.models.enums.target_category import TargetCategory
from mavedb.models.experiment import Experiment as ExperimentDbModel
from mavedb.models.gnomad_variant import GnomADVariant as GnomADVariantDbModel
from mavedb.models.job_run import JobRun
from mavedb.models.mapping_record import MappingRecord
from mavedb.models.pipeline import Pipeline
from mavedb.models.publication_identifier import PublicationIdentifier
from mavedb.models.score_calibration import ScoreCalibration as ScoreCalibrationDbModel
from mavedb.models.score_set import ScoreSet as ScoreSetDbModel
from mavedb.models.variant import Variant as VariantDbModel
from mavedb.routers.score_sets import (
    _LEAN_VARIANTS,
    _annotation_stream_record,
    _csv_file_response,
    _existing_variant_dataframe,
    _stream_lean_variants,
)
from mavedb.view_models.lean_variant import LeanVariant
from mavedb.view_models.orcid import OrcidUser
from mavedb.view_models.score_set import ScoreSet, ScoreSetCreate
from tests.helpers.constants import (
    EXTRA_LICENSE,
    EXTRA_USER,
    SAVED_DOI_IDENTIFIER,
    SAVED_EXTRA_CONTRIBUTOR,
    SAVED_MINIMAL_DATASET_COLUMNS,
    SAVED_PUBMED_PUBLICATION,
    SAVED_SHORT_EXTRA_LICENSE,
    TEST_BIORXIV_IDENTIFIER,
    TEST_BRNICH_SCORE_CALIBRATION_CLASS_BASED,
    TEST_BRNICH_SCORE_CALIBRATION_RANGE_BASED,
    TEST_CLINVAR_CONTROL,
    TEST_CROSSREF_IDENTIFIER,
    TEST_GNOMAD_DATA_VERSION,
    TEST_INACTIVE_LICENSE,
    TEST_KEYWORDS,
    TEST_MAPPED_VARIANT_WITH_HGVS_G_EXPRESSION,
    TEST_MAPPED_VARIANT_WITH_HGVS_P_EXPRESSION,
    TEST_MINIMAL_ACC_SCORESET,
    TEST_MINIMAL_ACC_SCORESET_RESPONSE,
    TEST_MINIMAL_SEQ_SCORESET,
    TEST_MINIMAL_SEQ_SCORESET_RESPONSE,
    TEST_ORCID_ID,
    TEST_PATHOGENICITY_SCORE_CALIBRATION,
    TEST_PUBMED_IDENTIFIER,
    TEST_SAVED_BRNICH_SCORE_CALIBRATION_RANGE_BASED,
    TEST_SAVED_CLINVAR_CONTROL,
    TEST_SAVED_GENERIC_CLINICAL_CONTROL,
    TEST_SAVED_GNOMAD_VARIANT,
    TEST_SAVED_TAXONOMY,
    TEST_USER,
    TEST_VALID_POST_MAPPED_VRS_ALLELE_VRS2_X,
    TEST_VALID_PRE_MAPPED_VRS_ALLELE_VRS2_X,
    VALID_CLINGEN_CA_ID,
    VALID_VARIANT_URN,
)
from tests.helpers.util.annotation import AlleleSpec, GroupSpec, seed_mapping_record
from tests.helpers.util.collection import create_collection
from tests.helpers.util.common import (
    create_failing_side_effect,
    deepcamelize,
    parse_ndjson_response,
    update_expected_response_for_created_resources,
)
from tests.helpers.util.contributor import add_contributor
from tests.helpers.util.experiment import create_experiment
from tests.helpers.util.license import change_to_inactive_license
from tests.helpers.util.score_calibration import (
    create_publish_and_promote_score_calibration,
    create_test_score_calibration_in_score_set_via_client,
)
from tests.helpers.util.score_set import (
    create_seq_score_set,
    create_seq_score_set_with_mapped_variants,
    create_seq_score_set_with_variants,
    link_clinical_controls_to_alleles,
    publish_score_set,
    seed_annotation_substrate,
    seed_csv_substrate,
    shift_hgvs_position,
)
from tests.helpers.util.user import change_ownership
from tests.helpers.util.variant import (
    mock_worker_variant_insertion,
)

########################################################################################################################
# Score set schemas
########################################################################################################################


def test_TEST_MINIMAL_SEQ_SCORESET_is_valid():
    jsonschema.validate(instance=TEST_MINIMAL_SEQ_SCORESET, schema=ScoreSetCreate.model_json_schema())


def test_TEST_MINIMAL_ACC_SCORESET_is_valid():
    jsonschema.validate(instance=TEST_MINIMAL_ACC_SCORESET, schema=ScoreSetCreate.model_json_schema())


########################################################################################################################
# Score set creation
########################################################################################################################


@pytest.mark.parametrize(
    "mock_publication_fetch",
    [
        (
            [
                {"dbName": "PubMed", "identifier": f"{TEST_PUBMED_IDENTIFIER}"},
                {"dbName": "bioRxiv", "identifier": f"{TEST_BIORXIV_IDENTIFIER}"},
            ]
        )
    ],
    indirect=["mock_publication_fetch"],
)
def test_create_minimal_score_set(client, mock_publication_fetch, setup_router_db):
    experiment = create_experiment(client)
    score_set_post_payload = deepcopy(TEST_MINIMAL_SEQ_SCORESET)
    score_set_post_payload["experimentUrn"] = experiment["urn"]

    response = client.post("/api/v1/score-sets/", json=score_set_post_payload)
    assert response.status_code == 200
    response_data = response.json()

    jsonschema.validate(instance=response_data, schema=ScoreSet.model_json_schema())
    assert isinstance(MAVEDB_TMP_URN_RE.fullmatch(response_data["urn"]), re.Match)

    expected_response = update_expected_response_for_created_resources(
        deepcopy(TEST_MINIMAL_SEQ_SCORESET_RESPONSE), experiment, response_data
    )
    expected_response["experiment"].update({"numScoreSets": 1})

    assert sorted(expected_response.keys()) == sorted(response_data.keys())
    for key in expected_response:
        assert (key, expected_response[key]) == (key, response_data[key])

    response = client.get(f"/api/v1/score-sets/{response_data['urn']}")
    assert response.status_code == 200


@pytest.mark.parametrize(
    "mock_publication_fetch",
    [
        (
            [
                {"dbName": "PubMed", "identifier": f"{TEST_PUBMED_IDENTIFIER}"},
                {"dbName": "bioRxiv", "identifier": f"{TEST_BIORXIV_IDENTIFIER}"},
            ]
        )
    ],
    indirect=["mock_publication_fetch"],
)
def test_create_score_set_with_contributor(client, mock_publication_fetch, setup_router_db):
    experiment = create_experiment(client)
    score_set = deepcopy(TEST_MINIMAL_SEQ_SCORESET)
    score_set["experimentUrn"] = experiment["urn"]
    score_set.update({"contributors": [{"orcid_id": TEST_ORCID_ID}]})

    with patch(
        "mavedb.lib.orcid.fetch_orcid_user",
        lambda orcid_id: OrcidUser(orcid_id=orcid_id, given_name="ORCID", family_name="User"),
    ):
        response = client.post("/api/v1/score-sets/", json=score_set)

    assert response.status_code == 200
    response_data = response.json()

    jsonschema.validate(instance=response_data, schema=ScoreSet.model_json_schema())
    assert isinstance(MAVEDB_TMP_URN_RE.fullmatch(response_data["urn"]), re.Match)

    expected_response = update_expected_response_for_created_resources(
        deepcopy(TEST_MINIMAL_SEQ_SCORESET_RESPONSE), experiment, response_data
    )
    expected_response["contributors"] = [
        {
            "recordType": "Contributor",
            "orcidId": TEST_ORCID_ID,
            "givenName": "ORCID",
            "familyName": "User",
        }
    ]
    expected_response["experiment"].update({"numScoreSets": 1})

    assert sorted(expected_response.keys()) == sorted(response_data.keys())
    for key in expected_response:
        assert (key, expected_response[key]) == (key, response_data[key])

    response = client.get(f"/api/v1/score-sets/{response_data['urn']}")
    assert response.status_code == 200


@pytest.mark.parametrize(
    "mock_publication_fetch",
    [
        [
            {"dbName": "PubMed", "identifier": f"{TEST_PUBMED_IDENTIFIER}"},
            {"dbName": "bioRxiv", "identifier": f"{TEST_BIORXIV_IDENTIFIER}"},
        ]
    ],
    indirect=["mock_publication_fetch"],
)
def test_cannot_create_score_set_with_score_calibration_with_unknown_disease(
    client, mock_publication_fetch, setup_router_db, monkeypatch
):
    def fake_fetch(code):
        return None

    monkeypatch.setattr("mavedb.lib.mondo_ols.fetch_mondo_term", fake_fetch)

    experiment = create_experiment(client)
    score_set = deepcopy(TEST_MINIMAL_SEQ_SCORESET)
    score_set["experimentUrn"] = experiment["urn"]
    score_set["scoreCalibrations"] = [
        {**deepcamelize(TEST_BRNICH_SCORE_CALIBRATION_RANGE_BASED), "disease": "MONDO:9999999"}
    ]

    response = client.post("/api/v1/score-sets/", json=score_set)

    assert response.status_code == 422
    assert response.json()["detail"][0]["loc"] == ["body", "scoreCalibrations", 0, "disease"]


@pytest.mark.parametrize(
    "mock_publication_fetch",
    [
        [
            {"dbName": "PubMed", "identifier": f"{TEST_PUBMED_IDENTIFIER}"},
            {"dbName": "bioRxiv", "identifier": f"{TEST_BIORXIV_IDENTIFIER}"},
        ]
    ],
    indirect=["mock_publication_fetch"],
)
def test_create_score_set_with_score_calibration(client, mock_publication_fetch, setup_router_db):
    experiment = create_experiment(client)
    score_set = deepcopy(TEST_MINIMAL_SEQ_SCORESET)
    score_set["experimentUrn"] = experiment["urn"]
    score_set.update(
        {
            "scoreCalibrations": [deepcamelize(TEST_BRNICH_SCORE_CALIBRATION_RANGE_BASED)],
        }
    )

    response = client.post("/api/v1/score-sets/", json=score_set)
    assert response.status_code == 200
    response_data = response.json()

    jsonschema.validate(instance=response_data, schema=ScoreSet.model_json_schema())
    assert isinstance(MAVEDB_TMP_URN_RE.fullmatch(response_data["urn"]), re.Match)

    expected_response = update_expected_response_for_created_resources(
        deepcopy(TEST_MINIMAL_SEQ_SCORESET_RESPONSE), experiment, response_data
    )
    expected_response["experiment"].update({"numScoreSets": 1})
    expected_calibration = deepcopy(TEST_SAVED_BRNICH_SCORE_CALIBRATION_RANGE_BASED)
    expected_calibration["urn"] = response_data["scoreCalibrations"][0]["urn"]
    expected_calibration["private"] = True
    expected_calibration["primary"] = False
    expected_calibration["investigatorProvided"] = True
    # Match functional classifications by a stable identifier (label).
    response_fcs_by_label = {
        fc["label"]: fc for fc in response_data["scoreCalibrations"][0]["functionalClassifications"]
    }
    for expected_fc in expected_calibration["functionalClassifications"]:
        label = expected_fc["label"]
        if label in response_fcs_by_label:
            expected_fc["id"] = response_fcs_by_label[label]["id"]

    expected_response["scoreCalibrations"] = [expected_calibration]

    assert sorted(expected_response.keys()) == sorted(response_data.keys())
    for key in expected_response:
        assert (key, expected_response[key]) == (key, response_data[key])

    response = client.get(f"/api/v1/score-sets/{response_data['urn']}")
    assert response.status_code == 200


@pytest.mark.parametrize(
    "mock_publication_fetch",
    [
        (
            [
                {"dbName": "PubMed", "identifier": f"{TEST_PUBMED_IDENTIFIER}"},
                {"dbName": "bioRxiv", "identifier": f"{TEST_BIORXIV_IDENTIFIER}"},
            ]
        )
    ],
    indirect=["mock_publication_fetch"],
)
def test_cannot_create_score_set_with_class_based_calibration(client, mock_publication_fetch, setup_router_db):
    experiment = create_experiment(client)
    score_set = deepcopy(TEST_MINIMAL_SEQ_SCORESET)
    score_set["experimentUrn"] = experiment["urn"]
    score_set.update(
        {
            "scoreCalibrations": [deepcamelize(TEST_BRNICH_SCORE_CALIBRATION_CLASS_BASED)],
        }
    )

    response = client.post("/api/v1/score-sets/", json=score_set)
    assert response.status_code == 409
    response_data = response.json()
    assert "Class-based calibrations are not supported on score set creation" in response_data["detail"]


@pytest.mark.parametrize(
    "mock_publication_fetch",
    [
        (
            [
                {"dbName": "PubMed", "identifier": f"{TEST_PUBMED_IDENTIFIER}"},
                {"dbName": "bioRxiv", "identifier": f"{TEST_BIORXIV_IDENTIFIER}"},
            ]
        )
    ],
    indirect=["mock_publication_fetch"],
)
def test_cannot_create_score_set_with_calibration_controls(client, mock_publication_fetch, setup_router_db):
    experiment = create_experiment(client)
    score_set = deepcopy(TEST_MINIMAL_SEQ_SCORESET)
    score_set["experimentUrn"] = experiment["urn"]
    calibration = deepcamelize(TEST_BRNICH_SCORE_CALIBRATION_RANGE_BASED)
    # Controls reference variants that don't exist until the scores file is processed after creation.
    calibration["controls"] = [{"variantUrn": VALID_VARIANT_URN, "clinicalStatus": "pathogenic"}]
    score_set.update({"scoreCalibrations": [calibration]})

    response = client.post("/api/v1/score-sets/", json=score_set)
    assert response.status_code == 409
    response_data = response.json()
    assert "Calibration controls are not supported on score set creation" in response_data["detail"]


@pytest.mark.parametrize(
    "mock_publication_fetch",
    [
        (
            [
                {"dbName": "PubMed", "identifier": f"{TEST_PUBMED_IDENTIFIER}"},
                {"dbName": "bioRxiv", "identifier": f"{TEST_BIORXIV_IDENTIFIER}"},
            ]
        )
    ],
    indirect=["mock_publication_fetch"],
)
def test_cannot_create_score_set_with_nonexistent_contributor(client, mock_publication_fetch, setup_router_db):
    experiment = create_experiment(client)
    score_set = deepcopy(TEST_MINIMAL_SEQ_SCORESET)
    score_set["experimentUrn"] = experiment["urn"]
    score_set.update({"contributors": [{"orcid_id": TEST_ORCID_ID}]})

    with patch(
        "mavedb.lib.orcid.fetch_orcid_user",
        side_effect=NonexistentOrcidUserError(f"No ORCID user was found for ORCID ID {TEST_ORCID_ID}."),
    ):
        response = client.post("/api/v1/score-sets/", json=score_set)

    assert response.status_code == 404
    response_data = response.json()
    assert "No ORCID user was found for ORCID ID 1111-1111-1111-1111." in response_data["detail"]


@pytest.mark.parametrize(
    "mock_publication_fetch",
    [
        (
            [
                {"dbName": "PubMed", "identifier": f"{TEST_PUBMED_IDENTIFIER}"},
                {"dbName": "bioRxiv", "identifier": f"{TEST_BIORXIV_IDENTIFIER}"},
            ]
        )
    ],
    indirect=["mock_publication_fetch"],
)
def test_cannot_create_score_set_without_email(client, mock_publication_fetch, setup_router_db):
    experiment = create_experiment(client)
    score_set_post_payload = deepcopy(TEST_MINIMAL_SEQ_SCORESET)
    score_set_post_payload["experimentUrn"] = experiment["urn"]
    client.put("api/v1/users/me", json={"email": None})
    response = client.post("/api/v1/score-sets/", json=score_set_post_payload)
    assert response.status_code == 403
    response_data = response.json()
    assert response_data["detail"] in "There must be an email address associated with your account to use this feature."


@pytest.mark.parametrize(
    "mock_publication_fetch",
    [
        (
            [
                {"dbName": "PubMed", "identifier": f"{TEST_PUBMED_IDENTIFIER}"},
                {"dbName": "bioRxiv", "identifier": f"{TEST_BIORXIV_IDENTIFIER}"},
            ]
        )
    ],
    indirect=["mock_publication_fetch"],
)
def test_cannot_create_score_set_with_invalid_target_gene_category(client, mock_publication_fetch, setup_router_db):
    experiment = create_experiment(client)
    score_set_post_payload = deepcopy(TEST_MINIMAL_SEQ_SCORESET)
    score_set_post_payload["experimentUrn"] = experiment["urn"]
    score_set_post_payload["targetGenes"][0]["category"] = "some_invalid_target_category"
    response = client.post("/api/v1/score-sets/", json=score_set_post_payload)
    assert response.status_code == 422
    response_data = response.json()
    assert "Input should be" in response_data["detail"][0]["msg"]
    assert all(field in response_data["detail"][0]["msg"] for field in TargetCategory._member_names_)


########################################################################################################################
# Score set supersession
########################################################################################################################


def _publish_score_set_owned_by_extra_user(session, data_provider, client, data_files):
    """Create and publish a score set, then reassign it to the extra user."""
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None):
        published = publish_score_set(client, score_set["urn"])

    change_ownership(session, published["urn"], ScoreSetDbModel)
    return published


def test_owner_can_supersede_own_published_score_set(session, data_provider, client, setup_router_db, data_files):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None):
        published = publish_score_set(client, score_set["urn"])

    score_set_post_payload = deepcopy(TEST_MINIMAL_SEQ_SCORESET)
    score_set_post_payload["experimentUrn"] = published["experiment"]["urn"]
    score_set_post_payload["supersededScoreSetUrn"] = published["urn"]

    response = client.post("/api/v1/score-sets/", json=score_set_post_payload)
    assert response.status_code == 200
    assert response.json()["supersededScoreSet"]["urn"] == published["urn"]


def test_cannot_supersede_other_users_published_score_set(session, data_provider, client, setup_router_db, data_files):
    """A published score set may only be superseded by its owner or a contributor.

    Regression test: fetch_score_set_by_urn's owner_or_contributor filter previously admitted any
    non-private score set, which only_published already guaranteed, so this call was unauthorized.
    """
    published = _publish_score_set_owned_by_extra_user(session, data_provider, client, data_files)

    score_set_post_payload = deepcopy(TEST_MINIMAL_SEQ_SCORESET)
    score_set_post_payload["experimentUrn"] = published["experiment"]["urn"]
    score_set_post_payload["supersededScoreSetUrn"] = published["urn"]

    response = client.post("/api/v1/score-sets/", json=score_set_post_payload)
    assert response.status_code == 404
    assert published["urn"] in response.json()["detail"]


def test_cannot_lock_owner_out_of_superseding_their_own_score_set(
    session, data_provider, client, setup_router_db, data_files
):
    """Supersession is one-shot, so an unauthorized claim would permanently block the real owner."""
    published = _publish_score_set_owned_by_extra_user(session, data_provider, client, data_files)

    score_set_post_payload = deepcopy(TEST_MINIMAL_SEQ_SCORESET)
    score_set_post_payload["experimentUrn"] = published["experiment"]["urn"]
    score_set_post_payload["supersededScoreSetUrn"] = published["urn"]
    assert client.post("/api/v1/score-sets/", json=score_set_post_payload).status_code == 404

    # The owner's own supersession must still be available afterwards.
    response = client.get(f"/api/v1/score-sets/{published['urn']}")
    assert response.status_code == 200
    assert response.json().get("supersedingScoreSet") is None


def test_contributor_can_supersede_score_set(client_for, session, data_provider, client, setup_router_db, data_files):
    """A contributor to a published score set may record its successor, as well as its owner."""
    experiment = create_experiment(client, {"contributors": [{"orcidId": EXTRA_USER["username"]}]})
    score_set = create_seq_score_set(
        client, experiment["urn"], update={"contributors": [{"orcidId": EXTRA_USER["username"]}]}
    )
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None):
        published = publish_score_set(client, score_set["urn"])

    score_set_post_payload = deepcopy(TEST_MINIMAL_SEQ_SCORESET)
    score_set_post_payload["experimentUrn"] = published["experiment"]["urn"]
    score_set_post_payload["supersededScoreSetUrn"] = published["urn"]

    # The extra user contributes to the score set but does not own it.
    extra_user_client = client_for(EXTRA_USER)
    response = extra_user_client.post("/api/v1/score-sets/", json=score_set_post_payload)

    assert response.status_code == 200
    assert response.json()["supersededScoreSet"]["urn"] == published["urn"]


########################################################################################################################
# Score set updating
########################################################################################################################


@pytest.mark.parametrize(
    "attribute,updated_data,expected_response_data",
    [
        ("title", "Updated Title", "Updated Title"),
        ("method_text", "Updated Method Text", "Updated Method Text"),
        ("abstract_text", "Updated Abstract Text", "Updated Abstract Text"),
        ("short_description", "Updated Abstract Text", "Updated Abstract Text"),
        ("extra_metadata", {"updated": "metadata"}, {"updated": "metadata"}),
        ("data_usage_policy", "data_usage_policy", "data_usage_policy"),
        ("contributors", [{"orcid_id": EXTRA_USER["username"]}], [SAVED_EXTRA_CONTRIBUTOR]),
        ("primary_publication_identifiers", [{"identifier": TEST_PUBMED_IDENTIFIER}], [SAVED_PUBMED_PUBLICATION]),
        ("secondary_publication_identifiers", [{"identifier": TEST_PUBMED_IDENTIFIER}], [SAVED_PUBMED_PUBLICATION]),
        ("doi_identifiers", [{"identifier": TEST_CROSSREF_IDENTIFIER}], [SAVED_DOI_IDENTIFIER]),
        ("license_id", EXTRA_LICENSE["id"], SAVED_SHORT_EXTRA_LICENSE),
        ("target_genes", TEST_MINIMAL_ACC_SCORESET["targetGenes"], TEST_MINIMAL_ACC_SCORESET_RESPONSE["targetGenes"]),
    ],
)
@pytest.mark.parametrize(
    "mock_publication_fetch",
    [({"dbName": "PubMed", "identifier": f"{TEST_PUBMED_IDENTIFIER}"})],
    indirect=["mock_publication_fetch"],
)
def test_can_update_score_set_data_before_publication(
    client, setup_router_db, attribute, updated_data, expected_response_data, mock_publication_fetch
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    expected_response = update_expected_response_for_created_resources(
        deepcopy(TEST_MINIMAL_SEQ_SCORESET_RESPONSE), experiment, score_set
    )
    expected_response["experiment"].update({"numScoreSets": 1})

    response = client.get(f"/api/v1/score-sets/{score_set['urn']}")
    assert response.status_code == 200
    response_data = response.json()

    assert sorted(expected_response.keys()) == sorted(response_data.keys())
    for key in expected_response:
        assert (key, expected_response[key]) == (key, response_data[key])

    score_set_update_payload = deepcopy(TEST_MINIMAL_SEQ_SCORESET)
    score_set_update_payload.update({camelize(attribute): updated_data})

    response = client.put(f"/api/v1/score-sets/{score_set['urn']}", json=score_set_update_payload)
    assert response.status_code == 200

    response = client.get(f"/api/v1/score-sets/{score_set['urn']}")
    assert response.status_code == 200
    response_data = response.json()

    # Although the client provides the license id, the response includes the full license.
    if attribute == "license_id":
        attribute = "license"

    assert expected_response_data == response_data[camelize(attribute)]


@pytest.mark.parametrize(
    "attribute,updated_data,expected_response_data",
    [
        ("title", "Updated Title", "Updated Title"),
        ("method_text", "Updated Method Text", "Updated Method Text"),
        ("abstract_text", "Updated Abstract Text", "Updated Abstract Text"),
        ("short_description", "Updated Abstract Text", "Updated Abstract Text"),
        ("extra_metadata", {"updated": "metadata"}, {"updated": "metadata"}),
        ("data_usage_policy", "data_usage_policy", "data_usage_policy"),
        ("contributors", [{"orcid_id": EXTRA_USER["username"]}], [SAVED_EXTRA_CONTRIBUTOR]),
        ("primary_publication_identifiers", [{"identifier": TEST_PUBMED_IDENTIFIER}], [SAVED_PUBMED_PUBLICATION]),
        ("secondary_publication_identifiers", [{"identifier": TEST_PUBMED_IDENTIFIER}], [SAVED_PUBMED_PUBLICATION]),
        ("doi_identifiers", [{"identifier": TEST_CROSSREF_IDENTIFIER}], [SAVED_DOI_IDENTIFIER]),
        ("license_id", EXTRA_LICENSE["id"], SAVED_SHORT_EXTRA_LICENSE),
        ("target_genes", TEST_MINIMAL_ACC_SCORESET["targetGenes"], TEST_MINIMAL_ACC_SCORESET_RESPONSE["targetGenes"]),
    ],
)
@pytest.mark.parametrize(
    "mock_publication_fetch",
    [({"dbName": "PubMed", "identifier": f"{TEST_PUBMED_IDENTIFIER}"})],
    indirect=["mock_publication_fetch"],
)
def test_can_patch_score_set_data_before_publication(
    client, setup_router_db, attribute, updated_data, expected_response_data, mock_publication_fetch
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    expected_response = update_expected_response_for_created_resources(
        deepcopy(TEST_MINIMAL_SEQ_SCORESET_RESPONSE), experiment, score_set
    )
    expected_response["experiment"].update({"numScoreSets": 1})

    response = client.get(f"/api/v1/score-sets/{score_set['urn']}")
    assert response.status_code == 200
    response_data = response.json()

    assert sorted(expected_response.keys()) == sorted(response_data.keys())
    for key in expected_response:
        assert (key, expected_response[key]) == (key, response_data[key])

    data = {}
    if isinstance(updated_data, (dict, list)):
        form_value = json.dumps(updated_data)
    else:
        form_value = str(updated_data)
    data[attribute] = form_value

    response = client.patch(f"/api/v1/score-sets-with-variants/{score_set['urn']}", data=data)
    assert response.status_code == 200

    response = client.get(f"/api/v1/score-sets/{score_set['urn']}")
    assert response.status_code == 200
    response_data = response.json()

    # Although the client provides the license id, the response includes the full license.
    if attribute == "license_id":
        attribute = "license"

    assert expected_response_data == response_data[camelize(attribute)]


def cited_identifiers(score_set, kind):
    return [publication["identifier"] for publication in score_set[f"{kind}PublicationIdentifiers"]]


@pytest.mark.parametrize(
    "mock_publication_fetch",
    [
        [
            {"dbName": "PubMed", "identifier": f"{TEST_PUBMED_IDENTIFIER}"},
            {"dbName": "bioRxiv", "identifier": f"{TEST_BIORXIV_IDENTIFIER}"},
        ]
    ],
    indirect=["mock_publication_fetch"],
)
@pytest.mark.parametrize(
    "patched, kept",
    [("secondary", "primary"), ("primary", "secondary")],
    ids=["patch-secondary", "patch-primary"],
)
def test_patch_score_set_one_publication_list_keeps_the_other(
    client, setup_router_db, mock_publication_fetch, patched, kept
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(
        client,
        experiment["urn"],
        update={
            "primaryPublicationIdentifiers": [{"identifier": TEST_PUBMED_IDENTIFIER, "dbName": "PubMed"}],
            "secondaryPublicationIdentifiers": [{"identifier": TEST_BIORXIV_IDENTIFIER, "dbName": "bioRxiv"}],
        },
    )
    kept_identifiers = cited_identifiers(score_set, kept)

    response = client.patch(
        f"/api/v1/score-sets-with-variants/{score_set['urn']}",
        data={f"{patched}_publication_identifiers": json.dumps([])},
    )
    assert response.status_code == 200

    response = client.get(f"/api/v1/score-sets/{score_set['urn']}")
    assert cited_identifiers(response.json(), kept) == kept_identifiers
    assert cited_identifiers(response.json(), patched) == []


@pytest.mark.parametrize(
    "mock_publication_fetch",
    [({"dbName": "PubMed", "identifier": f"{TEST_PUBMED_IDENTIFIER}"})],
    indirect=["mock_publication_fetch"],
)
def test_create_score_set_publication_in_both_lists_is_cited_once_as_primary(
    client, setup_router_db, mock_publication_fetch
):
    experiment = create_experiment(client)
    publication = {"identifier": TEST_PUBMED_IDENTIFIER, "dbName": "PubMed"}

    score_set = create_seq_score_set(
        client,
        experiment["urn"],
        update={"primaryPublicationIdentifiers": [publication], "secondaryPublicationIdentifiers": [publication]},
    )

    assert cited_identifiers(score_set, "primary") == [TEST_PUBMED_IDENTIFIER]
    assert cited_identifiers(score_set, "secondary") == []


@pytest.mark.parametrize(
    "form_field,filename,mime_type",
    [
        ("scores_file", "scores.csv", "text/csv"),
        ("counts_file", "counts.csv", "text/csv"),
        ("score_columns_metadata_file", "score_columns_metadata.json", "application/json"),
        ("count_columns_metadata_file", "count_columns_metadata.json", "application/json"),
    ],
)
@pytest.mark.parametrize(
    "mock_publication_fetch",
    [({"dbName": "PubMed", "identifier": f"{TEST_PUBMED_IDENTIFIER}"})],
    indirect=["mock_publication_fetch"],
)
def test_can_patch_score_set_data_with_files_before_publication(
    client, setup_router_db, form_field, filename, mime_type, data_files, mock_publication_fetch, mock_s3_client
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    expected_response = update_expected_response_for_created_resources(
        deepcopy(TEST_MINIMAL_SEQ_SCORESET_RESPONSE), experiment, score_set
    )
    expected_response["experiment"].update({"numScoreSets": 1})

    if form_field == "counts_file" or form_field == "scores_file":
        data_file_path = data_files / filename
        files = {form_field: (filename, open(data_file_path, "rb"), mime_type)}
        with (
            patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue,
            patch.object(mock_s3_client, "upload_fileobj", return_value=None),
        ):
            response = client.patch(f"/api/v1/score-sets-with-variants/{score_set['urn']}", files=files)
            worker_queue.assert_called_once()
            assert response.status_code == 200
    elif form_field == "score_columns_metadata_file" or form_field == "count_columns_metadata_file":
        data_file_path = data_files / filename
        with open(data_file_path, "rb") as f:
            data = json.load(f)
            response = client.patch(f"/api/v1/score-sets-with-variants/{score_set['urn']}", data=data)
            assert response.status_code == 200


@pytest.mark.parametrize(
    "attribute,updated_data,expected_response_data",
    [
        ("title", "Updated Title", "Updated Title"),
        ("method_text", "Updated Method Text", "Updated Method Text"),
        ("abstract_text", "Updated Abstract Text", "Updated Abstract Text"),
        ("short_description", "Updated Abstract Text", "Updated Abstract Text"),
        ("extra_metadata", {"updated": "metadata"}, {"updated": "metadata"}),
        ("data_usage_policy", "data_usage_policy", "data_usage_policy"),
        ("contributors", [{"orcid_id": EXTRA_USER["username"]}], [SAVED_EXTRA_CONTRIBUTOR]),
        ("primary_publication_identifiers", [{"identifier": TEST_PUBMED_IDENTIFIER}], [SAVED_PUBMED_PUBLICATION]),
        ("secondary_publication_identifiers", [{"identifier": TEST_PUBMED_IDENTIFIER}], [SAVED_PUBMED_PUBLICATION]),
        ("doi_identifiers", [{"identifier": TEST_CROSSREF_IDENTIFIER}], [SAVED_DOI_IDENTIFIER]),
        ("license_id", EXTRA_LICENSE["id"], SAVED_SHORT_EXTRA_LICENSE),
        ("dataset_columns", None, SAVED_MINIMAL_DATASET_COLUMNS),
    ],
)
@pytest.mark.parametrize(
    "mock_publication_fetch",
    [({"dbName": "PubMed", "identifier": f"{TEST_PUBMED_IDENTIFIER}"})],
    indirect=["mock_publication_fetch"],
)
def test_can_update_score_set_supporting_data_after_publication(
    session,
    data_provider,
    client,
    setup_router_db,
    attribute,
    updated_data,
    expected_response_data,
    mock_publication_fetch,
    data_files,
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set = publish_score_set(client, score_set["urn"])
        worker_queue.assert_called_once()

    published_urn = published_score_set["urn"]
    response = client.get(f"/api/v1/score-sets/{published_urn}")
    assert response.status_code == 200
    response_data = response.json()

    expected_response = update_expected_response_for_created_resources(
        deepcopy(TEST_MINIMAL_SEQ_SCORESET_RESPONSE), response_data["experiment"], response_data
    )
    expected_response["experiment"].update({"publishedDate": date.today().isoformat()})
    expected_response.update(
        {
            "urn": published_urn,
            "publishedDate": date.today().isoformat(),
            "numVariants": 3,
            "private": False,
            "datasetColumns": SAVED_MINIMAL_DATASET_COLUMNS,
            "processingState": ProcessingState.success.name,
        }
    )
    expected_response["experiment"].update({"numScoreSets": 1})

    assert sorted(expected_response.keys()) == sorted(response_data.keys())
    for key in expected_response:
        assert (key, expected_response[key]) == (key, response_data[key])

    score_set_update_payload = deepcopy(TEST_MINIMAL_SEQ_SCORESET)
    score_set_update_payload.update({camelize(attribute): updated_data})
    response = client.put(f"/api/v1/score-sets/{published_urn}", json=score_set_update_payload)
    assert response.status_code == 200

    response = client.get(f"/api/v1/score-sets/{published_urn}")
    assert response.status_code == 200
    response_data = response.json()

    # Although the client provides the license id, the response includes the full license.
    if attribute == "license_id":
        attribute = "license"

    assert expected_response_data == response_data[camelize(attribute)]


@pytest.mark.parametrize(
    "attribute,updated_data,expected_response_data",
    [
        ("target_genes", TEST_MINIMAL_ACC_SCORESET["targetGenes"], TEST_MINIMAL_SEQ_SCORESET_RESPONSE["targetGenes"]),
        ("dataset_columns", {"countColumns": [], "scoreColumns": ["score"]}, SAVED_MINIMAL_DATASET_COLUMNS),
    ],
)
@pytest.mark.parametrize(
    "mock_publication_fetch",
    [({"dbName": "PubMed", "identifier": f"{TEST_PUBMED_IDENTIFIER}"})],
    indirect=["mock_publication_fetch"],
)
def test_cannot_update_score_set_target_data_after_publication(
    client,
    setup_router_db,
    attribute,
    expected_response_data,
    updated_data,
    session,
    data_provider,
    data_files,
    mock_publication_fetch,
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set = publish_score_set(client, score_set["urn"])
        worker_queue.assert_called_once()

    published_urn = published_score_set["urn"]
    response = client.get(f"/api/v1/score-sets/{published_urn}")
    assert response.status_code == 200
    response_data = response.json()

    expected_response = update_expected_response_for_created_resources(
        deepcopy(TEST_MINIMAL_SEQ_SCORESET_RESPONSE), response_data["experiment"], response_data
    )
    expected_response["experiment"].update({"publishedDate": date.today().isoformat()})
    expected_response.update(
        {
            "urn": published_urn,
            "publishedDate": date.today().isoformat(),
            "numVariants": 3,
            "private": False,
            "datasetColumns": SAVED_MINIMAL_DATASET_COLUMNS,
            "processingState": ProcessingState.success.name,
        }
    )
    expected_response["experiment"].update({"numScoreSets": 1})

    assert sorted(expected_response.keys()) == sorted(response_data.keys())
    for key in expected_response:
        assert (key, expected_response[key]) == (key, response_data[key])

    score_set_update_payload = deepcopy(TEST_MINIMAL_SEQ_SCORESET)
    score_set_update_payload.update(
        {
            camelize(attribute): updated_data,
        }
    )
    response = client.put(f"/api/v1/score-sets/{published_urn}", json=score_set_update_payload)
    assert response.status_code == 200

    response = client.get(f"/api/v1/score-sets/{published_urn}")
    assert response.status_code == 200
    response_data = response.json()

    if expected_response_data:
        assert expected_response_data == response_data[camelize(attribute)]
    else:
        assert camelize(attribute) not in response_data.keys()


def test_cannot_update_score_set_with_nonexistent_contributor(
    client,
    setup_router_db,
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])

    score_set_update_payload = deepcopy(TEST_MINIMAL_SEQ_SCORESET)
    score_set_update_payload.update({"contributors": [{"orcid_id": TEST_ORCID_ID}]})

    with patch(
        "mavedb.lib.orcid.fetch_orcid_user",
        side_effect=NonexistentOrcidUserError(f"No ORCID user was found for ORCID ID {TEST_ORCID_ID}."),
    ):
        response = client.put(f"/api/v1/score-sets/{score_set['urn']}", json=score_set_update_payload)

    assert response.status_code == 404
    response_data = response.json()
    assert "No ORCID user was found for ORCID ID 1111-1111-1111-1111." in response_data["detail"]


########################################################################################################################
# Score set fetching
########################################################################################################################


def test_get_own_private_score_set(client, setup_router_db):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    expected_response = update_expected_response_for_created_resources(
        deepcopy(TEST_MINIMAL_SEQ_SCORESET_RESPONSE), experiment, score_set
    )
    expected_response["experiment"].update({"numScoreSets": 1})

    response = client.get(f"/api/v1/score-sets/{score_set['urn']}")
    assert response.status_code == 200
    response_data = response.json()

    assert sorted(expected_response.keys()) == sorted(response_data.keys())
    for key in expected_response:
        assert (key, expected_response[key]) == (key, response_data[key])


def test_get_score_set_serves_stored_score_distribution(session, client, setup_router_db):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    assert "scoreDistribution" not in client.get(f"/api/v1/score-sets/{score_set['urn']}").json()

    item = session.scalars(select(ScoreSetDbModel).where(ScoreSetDbModel.urn == score_set["urn"])).one()
    item.score_distribution = summarize_scores([-1.0, 0.5, 2.0, None])
    session.commit()

    response = client.get(f"/api/v1/score-sets/{score_set['urn']}")
    assert response.status_code == 200
    distribution = response.json()["scoreDistribution"]
    assert (distribution["min"], distribution["max"], distribution["nullCount"]) == (-1.0, 2.0, 1)
    assert sum(distribution["counts"]) == 3


def test_cannot_get_other_user_private_score_set(session, client, setup_router_db):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    change_ownership(session, score_set["urn"], ScoreSetDbModel)
    response = client.get(f"/api/v1/score-sets/{score_set['urn']}")
    assert response.status_code == 404
    response_data = response.json()
    assert f"score set with URN '{score_set['urn']}' not found" in response_data["detail"]


def test_anonymous_user_cannot_get_user_private_score_set(anonymous_client, session, client, setup_router_db):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    change_ownership(session, score_set["urn"], ScoreSetDbModel)
    response = anonymous_client.get(f"/api/v1/score-sets/{score_set['urn']}")

    assert response.status_code == 404
    response_data = response.json()
    assert f"score set with URN '{score_set['urn']}' not found" in response_data["detail"]


def _remove_all_contributors(contributor_client, score_set, experiment_urn, via):
    if via == "put":
        payload = deepcopy(TEST_MINIMAL_SEQ_SCORESET)
        payload.update({"experimentUrn": experiment_urn, "contributors": []})
        return contributor_client.put(f"/api/v1/score-sets/{score_set['urn']}", json=payload)
    return contributor_client.patch(
        f"/api/v1/score-sets-with-variants/{score_set['urn']}", data={"contributors": json.dumps([])}
    )


@pytest.mark.parametrize("via", ["put", "patch"], ids=["put", "patch"])
def test_update_score_set_contributor_removes_themselves_answers_then_hides_it(owner_client, make_contributor, via):
    experiment = create_experiment(owner_client)
    score_set = create_seq_score_set(owner_client, experiment["urn"])
    contributor_client = make_contributor(score_set["urn"], ScoreSetDbModel)

    response = _remove_all_contributors(contributor_client, score_set, experiment["urn"], via)

    assert response.status_code == 200
    assert response.json()["urn"] == score_set["urn"]
    assert response.json()["contributors"] == []
    assert contributor_client.get(f"/api/v1/score-sets/{score_set['urn']}").status_code == 404
    assert owner_client.get(f"/api/v1/score-sets/{score_set['urn']}").json()["contributors"] == []


def test_contributor_can_get_other_users_private_score_set(session, client, setup_router_db):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    change_ownership(session, score_set["urn"], ScoreSetDbModel)
    add_contributor(
        session,
        score_set["urn"],
        ScoreSetDbModel,
        TEST_USER["username"],
        TEST_USER["first_name"],
        TEST_USER["last_name"],
    )

    expected_response = update_expected_response_for_created_resources(
        deepcopy(TEST_MINIMAL_SEQ_SCORESET_RESPONSE), experiment, score_set
    )
    expected_response["contributors"] = [
        {
            "recordType": "Contributor",
            "orcidId": TEST_USER["username"],
            "givenName": TEST_USER["first_name"],
            "familyName": TEST_USER["last_name"],
        }
    ]
    expected_response["createdBy"] = {
        "recordType": "User",
        "orcidId": EXTRA_USER["username"],
        "firstName": EXTRA_USER["first_name"],
        "lastName": EXTRA_USER["last_name"],
    }
    expected_response["modifiedBy"] = {
        "recordType": "User",
        "orcidId": EXTRA_USER["username"],
        "firstName": EXTRA_USER["first_name"],
        "lastName": EXTRA_USER["last_name"],
    }
    expected_response["experiment"].update({"numScoreSets": 1})

    response = client.get(f"/api/v1/score-sets/{score_set['urn']}")
    assert response.status_code == 200
    response_data = response.json()

    assert sorted(expected_response.keys()) == sorted(response_data.keys())
    for key in expected_response:
        assert (key, expected_response[key]) == (key, response_data[key])


def test_admin_can_get_other_user_private_score_set(owner_client, admin_client, session):
    experiment = create_experiment(owner_client)
    score_set = create_seq_score_set(owner_client, experiment["urn"])
    expected_response = update_expected_response_for_created_resources(
        deepcopy(TEST_MINIMAL_SEQ_SCORESET_RESPONSE), experiment, score_set
    )
    expected_response["experiment"].update({"numScoreSets": 1})
    response = admin_client.get(f"/api/v1/score-sets/{score_set['urn']}")

    assert response.status_code == 200
    response_data = response.json()
    assert sorted(expected_response.keys()) == sorted(response_data.keys())
    for key in expected_response:
        assert (key, expected_response[key]) == (key, response_data[key])


########################################################################################################################
# Multiple score set fetching
########################################################################################################################


def test_get_score_sets_by_comma_separated_urns(client, setup_router_db):
    experiment = create_experiment(client)
    first_score_set = create_seq_score_set(client, experiment["urn"])
    second_score_set = create_seq_score_set(client, experiment["urn"])

    response = client.get(
        "/api/v1/score-sets/",
        params={"urns": f"{first_score_set['urn']}, {second_score_set['urn']}"},
    )
    assert response.status_code == 200

    response_data = response.json()
    assert [item["urn"] for item in response_data] == [first_score_set["urn"], second_score_set["urn"]]

    for item in response_data:
        jsonschema.validate(instance=item, schema=ScoreSet.model_json_schema())


def test_get_score_sets_requires_at_least_one_urn(client, setup_router_db):
    response = client.get("/api/v1/score-sets/", params={"urns": " , "})
    assert response.status_code == 422
    assert response.json()["detail"] == "At least one URN is required"


def test_get_score_sets_with_mixed_valid_and_invalid_urns_returns_404(client, setup_router_db):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    missing_urn = "urn:mavedb:99999999-z-9"

    response = client.get(
        "/api/v1/score-sets/",
        params={"urns": f"{score_set['urn']},{missing_urn}"},
    )
    assert response.status_code == 404
    assert response.json()["detail"] == f"score set with URN '{missing_urn}' not found"


def test_get_score_sets_with_whitespace_around_urns_in_mixed_list_returns_404(client, setup_router_db):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    missing_urn = "urn:mavedb:99999999-z-9"

    response = client.get(
        "/api/v1/score-sets/",
        params={"urns": f"  {score_set['urn']}  ,   {missing_urn}   "},
    )
    assert response.status_code == 404
    assert response.json()["detail"] == f"score set with URN '{missing_urn}' not found"


def test_show_score_sets_anonymous_can_fetch_public_score_sets(
    owner_client, anonymous_client, session, data_provider, data_files
):
    experiment = create_experiment(owner_client)
    score_set = create_seq_score_set(owner_client, experiment["urn"])
    score_set = mock_worker_variant_insertion(
        owner_client, session, data_provider, score_set, data_files / "scores.csv"
    )
    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None):
        published_score_set = publish_score_set(owner_client, score_set["urn"])

    response = anonymous_client.get(
        "/api/v1/score-sets/",
        params={"urns": published_score_set["urn"]},
    )

    assert response.status_code == 200
    response_data = response.json()
    assert len(response_data) == 1
    assert response_data[0]["urn"] == published_score_set["urn"]


def test_show_score_sets_anonymous_cannot_fetch_private_score_sets(anonymous_client, session, client, setup_router_db):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    # Score set is private (not published); change ownership so it belongs to another user
    change_ownership(session, score_set["urn"], ScoreSetDbModel)

    response = anonymous_client.get(
        "/api/v1/score-sets/",
        params={"urns": score_set["urn"]},
    )

    assert response.status_code == 404
    assert f"score set with URN '{score_set['urn']}' not found" in response.json()["detail"]


def test_show_score_sets_authenticated_user_can_fetch_own_private_score_sets(client, setup_router_db):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])

    response = client.get(
        "/api/v1/score-sets/",
        params={"urns": score_set["urn"]},
    )

    assert response.status_code == 200
    response_data = response.json()
    assert len(response_data) == 1
    assert response_data[0]["urn"] == score_set["urn"]


def test_show_score_sets_authenticated_user_cannot_fetch_other_users_private_score_sets(
    session, client, setup_router_db
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    change_ownership(session, score_set["urn"], ScoreSetDbModel)

    response = client.get(
        "/api/v1/score-sets/",
        params={"urns": score_set["urn"]},
    )

    assert response.status_code == 404
    assert f"score set with URN '{score_set['urn']}' not found" in response.json()["detail"]


def test_show_score_sets_mixed_public_and_private_returns_404(
    anonymous_client, session, client, setup_router_db, data_provider, data_files
):
    experiment = create_experiment(client)
    public_score_set = create_seq_score_set(client, experiment["urn"])
    public_score_set = mock_worker_variant_insertion(
        client, session, data_provider, public_score_set, data_files / "scores.csv"
    )
    private_score_set = create_seq_score_set(client, experiment["urn"])
    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None):
        published_score_set = publish_score_set(client, public_score_set["urn"])
    # Make private_score_set belong to a different user to make it inaccessible anonymously
    change_ownership(session, private_score_set["urn"], ScoreSetDbModel)

    response = anonymous_client.get(
        "/api/v1/score-sets/",
        params={"urns": f"{published_score_set['urn']},{private_score_set['urn']}"},
    )

    assert response.status_code == 404
    assert f"score set with URN '{private_score_set['urn']}' not found" in response.json()["detail"]


def test_can_add_contributor_in_both_experiment_and_score_set(session, client, setup_router_db):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    change_ownership(session, score_set["urn"], ScoreSetDbModel)
    change_ownership(session, experiment["urn"], ExperimentDbModel)
    add_contributor(
        session,
        score_set["urn"],
        ScoreSetDbModel,
        TEST_USER["username"],
        TEST_USER["first_name"],
        TEST_USER["last_name"],
    )
    add_contributor(
        session,
        experiment["urn"],
        ExperimentDbModel,
        TEST_USER["username"],
        TEST_USER["first_name"],
        TEST_USER["last_name"],
    )
    score_set_response = client.get(f"/api/v1/score-sets/{score_set['urn']}")
    assert score_set_response.status_code == 200
    ss_response_data = score_set_response.json()
    assert len(ss_response_data["contributors"]) == 1
    assert any(c["orcidId"] == TEST_USER["username"] for c in ss_response_data["contributors"])
    experiment_response = client.get(f"/api/v1/experiments/{experiment['urn']}")
    assert experiment_response.status_code == 200
    exp_response_data = experiment_response.json()
    assert len(exp_response_data["contributors"]) == 1
    assert any(c["orcidId"] == TEST_USER["username"] for c in exp_response_data["contributors"])


@pytest.mark.parametrize(
    "mock_publication_fetch",
    [
        (
            [
                {"dbName": "PubMed", "identifier": f"{TEST_PUBMED_IDENTIFIER}"},
                {"dbName": "bioRxiv", "identifier": f"{TEST_BIORXIV_IDENTIFIER}"},
            ]
        )
    ],
    indirect=["mock_publication_fetch"],
)
def test_extra_user_can_only_view_published_score_calibrations_in_score_set(
    owner_client, outsider_client, mock_publication_fetch, session, data_provider, data_files
):
    experiment = create_experiment(owner_client)
    score_set = create_seq_score_set(owner_client, experiment["urn"])
    score_set = mock_worker_variant_insertion(
        owner_client, session, data_provider, score_set, data_files / "scores.csv"
    )

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set = publish_score_set(owner_client, score_set["urn"])
        worker_queue.assert_called_once()

    create_test_score_calibration_in_score_set_via_client(
        owner_client, published_score_set["urn"], deepcamelize(TEST_BRNICH_SCORE_CALIBRATION_RANGE_BASED)
    )
    public_calibration = create_publish_and_promote_score_calibration(
        owner_client,
        published_score_set["urn"],
        deepcamelize(TEST_BRNICH_SCORE_CALIBRATION_RANGE_BASED),
    )

    response = outsider_client.get(f"/api/v1/score-sets/{published_score_set['urn']}")

    assert response.status_code == 200
    response_data = response.json()
    assert len(response_data["scoreCalibrations"]) == 1
    assert response_data["scoreCalibrations"][0]["urn"] == public_calibration["urn"]


@pytest.mark.parametrize(
    "mock_publication_fetch",
    [
        (
            [
                {"dbName": "PubMed", "identifier": f"{TEST_PUBMED_IDENTIFIER}"},
                {"dbName": "bioRxiv", "identifier": f"{TEST_BIORXIV_IDENTIFIER}"},
            ]
        )
    ],
    indirect=["mock_publication_fetch"],
)
def test_creating_user_can_view_all_score_calibrations_in_score_set(
    client, setup_router_db, mock_publication_fetch, session, data_provider, data_files
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")
    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None):
        score_set = publish_score_set(client, score_set["urn"])

    private_calibration = create_test_score_calibration_in_score_set_via_client(
        client, score_set["urn"], deepcamelize(TEST_BRNICH_SCORE_CALIBRATION_RANGE_BASED)
    )
    public_calibration = create_publish_and_promote_score_calibration(
        client,
        score_set["urn"],
        deepcamelize(TEST_BRNICH_SCORE_CALIBRATION_RANGE_BASED),
    )

    response = client.get(f"/api/v1/score-sets/{score_set['urn']}")

    assert response.status_code == 200
    response_data = response.json()
    assert len(response_data["scoreCalibrations"]) == 2
    urns = [calibration["urn"] for calibration in response_data["scoreCalibrations"]]
    assert private_calibration["urn"] in urns
    assert public_calibration["urn"] in urns


########################################################################################################################
# Adding scores to score set
########################################################################################################################


def test_add_score_set_variants_scores_only_endpoint(client, setup_router_db, data_files, mock_s3_client):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    scores_csv_path = data_files / "scores.csv"
    with (
        open(scores_csv_path, "rb") as scores_file,
        patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as queue,
        patch.object(mock_s3_client, "upload_fileobj", return_value=None),
    ):
        response = client.post(
            f"/api/v1/score-sets/{score_set['urn']}/variants/data",
            files={"scores_file": (scores_csv_path.name, scores_file, "text/csv")},
        )
        queue.assert_called_once()

    assert response.status_code == 200
    response_data = response.json()
    jsonschema.validate(instance=response_data, schema=ScoreSet.model_json_schema())

    # We test the worker process that actually adds the variant data separately. Here, we take it as
    # fact that it would have succeeded.
    score_set.update({"processingState": "processing"})
    assert score_set == response_data


def test_add_score_set_variants_is_refused_on_a_published_score_set(
    session, data_provider, client, setup_router_db, data_files, mock_s3_client
):
    """Publishing freezes a score set's scores; the upload endpoint must refuse them afterwards.

    The UI only offers score editing while a score set is private, but that is not a guarantee: the
    endpoint is reachable directly, and a re-upload would replace variants other records already
    point at.
    """
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None):
        published = publish_score_set(client, score_set["urn"])

    scores_csv_path = data_files / "scores.csv"
    with (
        open(scores_csv_path, "rb") as scores_file,
        patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as queue,
        patch.object(mock_s3_client, "upload_fileobj", return_value=None),
    ):
        response = client.post(
            f"/api/v1/score-sets/{published['urn']}/variants/data",
            files={"scores_file": (scores_csv_path.name, scores_file, "text/csv")},
        )
        # The refusal must land before any work is queued or uploaded.
        queue.assert_not_called()

    assert response.status_code == 403


def test_patch_published_score_set_with_scores_file_is_refused_without_applying_the_update(
    session, data_provider, client, setup_router_db, data_files, mock_s3_client
):
    """A refused score upload must not leave the request's metadata half committed.

    The combined endpoint commits metadata before it reaches the enqueue step, so the SET_SCORES
    check has to run before the update is applied rather than only before the job is queued.
    """
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None):
        published = publish_score_set(client, score_set["urn"])

    scores_csv_path = data_files / "scores.csv"
    with (
        open(scores_csv_path, "rb") as scores_file,
        patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as queue,
        patch.object(mock_s3_client, "upload_fileobj", return_value=None),
    ):
        response = client.patch(
            f"/api/v1/score-sets-with-variants/{published['urn']}",
            data={"title": "Retitled after publication"},
            files={"scores_file": (scores_csv_path.name, scores_file, "text/csv")},
        )
        queue.assert_not_called()

    assert response.status_code == 403

    # The title edit rode along with the refused upload, so it must not have been applied either.
    refreshed = client.get(f"/api/v1/score-sets/{published['urn']}").json()
    assert refreshed["title"] == published["title"]


def test_add_score_set_variants_scores_and_counts_endpoint(
    session, client, setup_router_db, data_files, mock_s3_client
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    scores_csv_path = data_files / "scores.csv"
    counts_csv_path = data_files / "counts.csv"
    with (
        open(scores_csv_path, "rb") as scores_file,
        open(counts_csv_path, "rb") as counts_file,
        patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as queue,
        patch.object(mock_s3_client, "upload_fileobj", return_value=None),
    ):
        response = client.post(
            f"/api/v1/score-sets/{score_set['urn']}/variants/data",
            files={
                "scores_file": (scores_csv_path.name, scores_file, "text/csv"),
                "counts_file": (counts_csv_path.name, counts_file, "text/csv"),
            },
        )
        queue.assert_called_once()

    assert response.status_code == 200
    response_data = response.json()
    jsonschema.validate(instance=response_data, schema=ScoreSet.model_json_schema())

    # We test the worker process that actually adds the variant data separately. Here, we take it as
    # fact that it would have succeeded.
    score_set.update({"processingState": "processing"})
    assert score_set == response_data


def test_add_score_set_variants_scores_counts_and_column_metadata_endpoint(
    session, client, setup_router_db, data_files, mock_s3_client
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    scores_csv_path = data_files / "scores.csv"
    counts_csv_path = data_files / "counts.csv"
    score_columns_metadata_path = data_files / "score_columns_metadata.json"
    count_columns_metadata_path = data_files / "count_columns_metadata.json"
    with (
        open(scores_csv_path, "rb") as scores_file,
        open(counts_csv_path, "rb") as counts_file,
        open(score_columns_metadata_path, "rb") as score_columns_metadata_file,
        open(count_columns_metadata_path, "rb") as count_columns_metadata_file,
        patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as queue,
        patch.object(mock_s3_client, "upload_fileobj", return_value=None),
    ):
        score_columns_metadata = json.load(score_columns_metadata_file)
        count_columns_metadata = json.load(count_columns_metadata_file)
        response = client.post(
            f"/api/v1/score-sets/{score_set['urn']}/variants/data",
            files={
                "scores_file": (scores_csv_path.name, scores_file, "text/csv"),
                "counts_file": (counts_csv_path.name, counts_file, "text/csv"),
            },
            data={
                "score_columns_metadata": json.dumps(score_columns_metadata),
                "count_columns_metadata": json.dumps(count_columns_metadata),
            },
        )
        queue.assert_called_once()

    assert response.status_code == 200
    response_data = response.json()
    jsonschema.validate(instance=response_data, schema=ScoreSet.model_json_schema())

    # We test the worker process that actually adds the variant data separately. Here, we take it as
    # fact that it would have succeeded.
    score_set.update({"processingState": "processing"})
    assert score_set == response_data


def test_add_score_set_variants_scores_only_endpoint_utf8_encoded(client, setup_router_db, data_files, mock_s3_client):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    scores_csv_path = data_files / "scores_utf8_encoded.csv"
    with (
        open(scores_csv_path, "rb") as scores_file,
        patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as queue,
        patch.object(mock_s3_client, "upload_fileobj", return_value=None),
    ):
        response = client.post(
            f"/api/v1/score-sets/{score_set['urn']}/variants/data",
            files={"scores_file": (scores_csv_path.name, scores_file, "text/csv")},
        )
        queue.assert_called_once()

    assert response.status_code == 200
    response_data = response.json()
    jsonschema.validate(instance=response_data, schema=ScoreSet.model_json_schema())

    # We test the worker process that actually adds the variant data separately. Here, we take it as
    # fact that it would have succeeded.
    score_set.update({"processingState": "processing"})
    assert score_set == response_data


def test_add_score_set_variants_scores_and_counts_endpoint_utf8_encoded(
    session, client, setup_router_db, data_files, mock_s3_client
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    scores_csv_path = data_files / "scores_utf8_encoded.csv"
    counts_csv_path = data_files / "counts_utf8_encoded.csv"
    with (
        open(scores_csv_path, "rb") as scores_file,
        open(counts_csv_path, "rb") as counts_file,
        patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as queue,
        patch.object(mock_s3_client, "upload_fileobj", return_value=None),
    ):
        response = client.post(
            f"/api/v1/score-sets/{score_set['urn']}/variants/data",
            files={
                "scores_file": (scores_csv_path.name, scores_file, "text/csv"),
                "counts_file": (counts_csv_path.name, counts_file, "text/csv"),
            },
        )
        queue.assert_called_once()

    assert response.status_code == 200
    response_data = response.json()
    jsonschema.validate(instance=response_data, schema=ScoreSet.model_json_schema())

    # We test the worker process that actually adds the variant data separately. Here, we take it as
    # fact that it would have succeeded.
    score_set.update({"processingState": "processing"})
    assert score_set == response_data


def test_cannot_add_scores_to_score_set_without_email(session, client, setup_router_db, data_files):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    client.put("api/v1/users/me", json={"email": None})
    scores_csv_path = data_files / "scores.csv"
    with open(scores_csv_path, "rb") as scores_file:
        response = client.post(
            f"/api/v1/score-sets/{score_set['urn']}/variants/data",
            files={"scores_file": (scores_csv_path.name, scores_file, "text/csv")},
        )
    assert response.status_code == 403
    response_data = response.json()
    assert response_data["detail"] in "There must be an email address associated with your account to use this feature."


# A user should not be able to add scores to another users' score set. Therefore, they should also not be able
# to add scores and counts. So long as this test passes (a user cannot add scores to another users' score set),
# they necessarily will not be able to add scores and counts-- so omit the test for adding scores + counts.
def test_cannot_add_scores_to_other_user_score_set(session, client, setup_router_db, data_files):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    change_ownership(session, score_set["urn"], ScoreSetDbModel)
    scores_csv_path = data_files / "scores.csv"
    with open(scores_csv_path, "rb") as scores_file:
        response = client.post(
            f"/api/v1/score-sets/{score_set['urn']}/variants/data",
            files={"scores_file": (scores_csv_path.name, scores_file, "text/csv")},
        )
    assert response.status_code == 404
    response_data = response.json()
    assert f"score set with URN '{score_set['urn']}' not found" in response_data["detail"]


def test_upload_scores_unknown_score_set_returns_not_found(client, setup_lib_db):
    urn = "tmp:00000000-0000-0000-0000-000000000000"
    response = client.post(
        f"/api/v1/score-sets/{urn}/variants/data",
        files={"scores_file": ("scores.csv", b"hgvs_nt,hgvs_pro,score\nc.1A>G,,1.0\n", "text/csv")},
    )

    assert response.status_code == 404
    assert response.json()["detail"] == f"score set with URN '{urn}' not found"


# A user should not be able to add scores to another users' score set. Therefore, they should also not be able
# to add scores and counts. So long as this test passes (a user cannot add scores to another users' score set),
# they necessarily will not be able to add scores and counts-- so omit the test for adding scores + counts.
def test_anonymous_cannot_add_scores_to_other_user_score_set(
    anonymous_client, session, client, setup_router_db, data_files
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    change_ownership(session, score_set["urn"], ScoreSetDbModel)
    scores_csv_path = data_files / "scores.csv"

    with open(scores_csv_path, "rb") as scores_file:
        response = anonymous_client.post(
            f"/api/v1/score-sets/{score_set['urn']}/variants/data",
            files={"scores_file": (scores_csv_path.name, scores_file, "text/csv")},
        )

    assert response.status_code == 401
    response_data = response.json()
    assert "Could not validate credentials" in response_data["detail"]


def test_contributor_can_add_scores_to_other_user_score_set(
    session, client, setup_router_db, data_files, mock_s3_client
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    change_ownership(session, score_set["urn"], ScoreSetDbModel)
    add_contributor(
        session,
        score_set["urn"],
        ScoreSetDbModel,
        TEST_USER["username"],
        TEST_USER["first_name"],
        TEST_USER["last_name"],
    )
    scores_csv_path = data_files / "scores.csv"

    with (
        open(scores_csv_path, "rb") as scores_file,
        patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as queue,
        patch.object(mock_s3_client, "upload_fileobj", return_value=None),
    ):
        response = client.post(
            f"/api/v1/score-sets/{score_set['urn']}/variants/data",
            files={"scores_file": (scores_csv_path.name, scores_file, "text/csv")},
        )
        queue.assert_called_once()

    assert response.status_code == 200
    response_data = response.json()
    jsonschema.validate(instance=response_data, schema=ScoreSet.model_json_schema())

    # We test the worker process that actually adds the variant data separately. Here, we take it as
    # fact that it would have succeeded.
    score_set.update({"processingState": "processing"})
    score_set["contributors"] = [
        {
            "recordType": "Contributor",
            "orcidId": TEST_USER["username"],
            "givenName": TEST_USER["first_name"],
            "familyName": TEST_USER["last_name"],
        }
    ]
    score_set["createdBy"] = {
        "recordType": "User",
        "orcidId": EXTRA_USER["username"],
        "firstName": EXTRA_USER["first_name"],
        "lastName": EXTRA_USER["last_name"],
    }
    score_set["modifiedBy"] = {
        "recordType": "User",
        "orcidId": EXTRA_USER["username"],
        "firstName": EXTRA_USER["first_name"],
        "lastName": EXTRA_USER["last_name"],
    }
    assert score_set == response_data


def test_contributor_can_add_scores_and_counts_to_other_user_score_set(
    session, client, setup_router_db, data_files, mock_s3_client
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    change_ownership(session, score_set["urn"], ScoreSetDbModel)
    add_contributor(
        session,
        score_set["urn"],
        ScoreSetDbModel,
        TEST_USER["username"],
        TEST_USER["first_name"],
        TEST_USER["last_name"],
    )
    scores_csv_path = data_files / "scores.csv"
    counts_csv_path = data_files / "counts.csv"

    with (
        open(scores_csv_path, "rb") as scores_file,
        open(counts_csv_path, "rb") as counts_file,
        patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as queue,
        patch.object(mock_s3_client, "upload_fileobj", return_value=None),
    ):
        response = client.post(
            f"/api/v1/score-sets/{score_set['urn']}/variants/data",
            files={
                "scores_file": (scores_csv_path.name, scores_file, "text/csv"),
                "counts_file": (counts_csv_path.name, counts_file, "text/csv"),
            },
        )
        queue.assert_called_once()

    assert response.status_code == 200
    response_data = response.json()
    jsonschema.validate(instance=response_data, schema=ScoreSet.model_json_schema())

    # We test the worker process that actually adds the variant data separately. Here, we take it as
    # fact that it would have succeeded.
    score_set.update({"processingState": "processing"})
    score_set["contributors"] = [
        {
            "recordType": "Contributor",
            "orcidId": TEST_USER["username"],
            "givenName": TEST_USER["first_name"],
            "familyName": TEST_USER["last_name"],
        }
    ]
    score_set["createdBy"] = {
        "recordType": "User",
        "orcidId": EXTRA_USER["username"],
        "firstName": EXTRA_USER["first_name"],
        "lastName": EXTRA_USER["last_name"],
    }
    score_set["modifiedBy"] = {
        "recordType": "User",
        "orcidId": EXTRA_USER["username"],
        "firstName": EXTRA_USER["first_name"],
        "lastName": EXTRA_USER["last_name"],
    }
    assert score_set == response_data


def test_admin_can_add_scores_to_other_user_score_set(owner_client, admin_client, session, data_files, mock_s3_client):
    experiment = create_experiment(owner_client)
    score_set = create_seq_score_set(owner_client, experiment["urn"])
    scores_csv_path = data_files / "scores.csv"

    with (
        open(scores_csv_path, "rb") as scores_file,
        patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as queue,
        patch.object(mock_s3_client, "upload_fileobj", return_value=None),
    ):
        response = admin_client.post(
            f"/api/v1/score-sets/{score_set['urn']}/variants/data",
            files={"scores_file": (scores_csv_path.name, scores_file, "text/csv")},
        )
        queue.assert_called_once()

    assert response.status_code == 200
    response_data = response.json()
    jsonschema.validate(instance=response_data, schema=ScoreSet.model_json_schema())

    # We test the worker process that actually adds the variant data separately. Here, we take it as
    # fact that it would have succeeded.
    score_set.update({"processingState": "processing"})
    assert score_set == response_data


def test_admin_can_add_scores_and_counts_to_other_user_score_set(
    session, client, setup_router_db, data_files, mock_s3_client
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    scores_csv_path = data_files / "scores.csv"
    counts_csv_path = data_files / "counts.csv"
    with (
        open(scores_csv_path, "rb") as scores_file,
        open(counts_csv_path, "rb") as counts_file,
        patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as queue,
        patch.object(mock_s3_client, "upload_fileobj", return_value=None),
    ):
        response = client.post(
            f"/api/v1/score-sets/{score_set['urn']}/variants/data",
            files={
                "scores_file": (scores_csv_path.name, scores_file, "text/csv"),
                "counts_file": (counts_csv_path.name, counts_file, "text/csv"),
            },
        )
        queue.assert_called_once()

    assert response.status_code == 200
    response_data = response.json()
    jsonschema.validate(instance=response_data, schema=ScoreSet.model_json_schema())

    # We test the worker process that actually adds the variant data separately. Here, we take it as
    # fact that it would have succeeded.
    score_set.update({"processingState": "processing"})
    assert score_set == response_data


########################################################################################################################
# Score set variant upload error handling
########################################################################################################################


def test_upload_score_set_variant_data_returns_500_and_resets_processing_state_when_enqueue_job_fails(
    session, client, setup_router_db, data_files, mock_s3_client
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    scores_csv_path = data_files / "scores.csv"

    with (
        open(scores_csv_path, "rb") as scores_file,
        patch.object(arq.ArqRedis, "enqueue_job", side_effect=Exception("queue failure")),
        patch.object(mock_s3_client, "upload_fileobj", return_value=None),
    ):
        response = client.post(
            f"/api/v1/score-sets/{score_set['urn']}/variants/data",
            files={"scores_file": (scores_csv_path.name, scores_file, "text/csv")},
        )

    assert response.status_code == 500

    db_score_set = session.scalars(select(ScoreSetDbModel).where(ScoreSetDbModel.urn == score_set["urn"])).one()
    session.refresh(db_score_set)
    assert db_score_set.processing_state == ProcessingState.failed

    pipelines = session.scalars(select(Pipeline).where(Pipeline.name == "validate_map_annotate_score_set")).all()
    assert pipelines == []


def test_upload_score_set_variant_data_deletes_s3_files_and_pipeline_when_enqueue_job_fails(
    session, client, setup_router_db, data_files, mock_s3_client
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    scores_csv_path = data_files / "scores.csv"
    counts_csv_path = data_files / "counts.csv"

    with (
        open(scores_csv_path, "rb") as scores_file,
        open(counts_csv_path, "rb") as counts_file,
        patch.object(arq.ArqRedis, "enqueue_job", side_effect=Exception("queue failure")),
        patch.object(mock_s3_client, "upload_fileobj", return_value=None),
    ):
        response = client.post(
            f"/api/v1/score-sets/{score_set['urn']}/variants/data",
            files={
                "scores_file": (scores_csv_path.name, scores_file, "text/csv"),
                "counts_file": (counts_csv_path.name, counts_file, "text/csv"),
            },
        )

    assert response.status_code == 500
    # Both uploaded S3 keys should be passed to delete_objects for cleanup.
    mock_s3_client.delete_objects.assert_called_once()
    delete_call_kwargs = mock_s3_client.delete_objects.call_args.kwargs
    deleted_keys = {obj["Key"] for obj in delete_call_kwargs["Delete"]["Objects"]}
    assert len(deleted_keys) == 2
    assert all("scores.csv" in k or "counts.csv" in k for k in deleted_keys)

    pipelines = session.scalars(select(Pipeline).where(Pipeline.name == "validate_map_annotate_score_set")).all()
    assert pipelines == []


def test_upload_score_set_variant_data_deletes_s3_files_when_pipeline_creation_fails(
    client, setup_router_db, data_files, mock_s3_client
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    scores_csv_path = data_files / "scores.csv"

    with (
        open(scores_csv_path, "rb") as scores_file,
        patch("mavedb.lib.workflow.kickoff.PipelineFactory.create_pipeline", side_effect=Exception("pipeline failure")),
        patch.object(mock_s3_client, "upload_fileobj", return_value=None),
    ):
        response = client.post(
            f"/api/v1/score-sets/{score_set['urn']}/variants/data",
            files={"scores_file": (scores_csv_path.name, scores_file, "text/csv")},
        )

    assert response.status_code == 500
    mock_s3_client.delete_objects.assert_called_once()
    delete_call_kwargs = mock_s3_client.delete_objects.call_args.kwargs
    deleted_keys = {obj["Key"] for obj in delete_call_kwargs["Delete"]["Objects"]}
    assert len(deleted_keys) == 1
    assert any("scores.csv" in k for k in deleted_keys)


def test_patch_score_set_with_variants_returns_500_and_resets_processing_state_when_enqueue_job_fails(
    session, client, setup_router_db, data_files, mock_s3_client
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    scores_csv_path = data_files / "scores.csv"

    with (
        open(scores_csv_path, "rb") as scores_file,
        patch.object(arq.ArqRedis, "enqueue_job", side_effect=Exception("queue failure")),
        patch.object(mock_s3_client, "upload_fileobj", return_value=None),
    ):
        response = client.patch(
            f"/api/v1/score-sets-with-variants/{score_set['urn']}",
            files={"scores_file": (scores_csv_path.name, scores_file, "text/csv")},
        )

    assert response.status_code == 500

    db_score_set = session.scalars(select(ScoreSetDbModel).where(ScoreSetDbModel.urn == score_set["urn"])).one()
    session.refresh(db_score_set)
    assert db_score_set.processing_state == ProcessingState.failed


########################################################################################################################
# Score set publication
########################################################################################################################


def test_publish_score_set(session, data_provider, client, setup_router_db, data_files):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set = publish_score_set(client, score_set["urn"])
        worker_queue.assert_called_once()

    enqueue_args, enqueue_kwargs = worker_queue.call_args
    assert enqueue_args[0] == "start_pipeline"
    assert isinstance(enqueue_args[1], int)
    assert "_job_id" in enqueue_kwargs

    entrypoint_job = session.get(JobRun, enqueue_args[1])
    assert entrypoint_job is not None
    assert entrypoint_job.job_function == "start_pipeline"
    publish_pipeline = session.get(Pipeline, entrypoint_job.pipeline_id)
    assert publish_pipeline is not None
    assert publish_pipeline.name == "publish_score_set"

    refresh_job = session.scalars(
        select(JobRun).where(
            JobRun.pipeline_id == publish_pipeline.id,
            JobRun.job_function == "refresh_published_variants_view",
        )
    ).one()
    publish_job_functions = session.scalars(
        select(JobRun.job_function).where(JobRun.pipeline_id == publish_pipeline.id)
    ).all()
    assert sorted(publish_job_functions) == ["refresh_published_variants_view", "start_pipeline"]

    db_score_set = session.scalars(
        select(ScoreSetDbModel).where(ScoreSetDbModel.urn == published_score_set["urn"])
    ).one()
    assert refresh_job.job_params["correlation_id"] is not None
    assert refresh_job.job_params["score_set_id"] == db_score_set.id

    assert isinstance(MAVEDB_SCORE_SET_URN_RE.fullmatch(published_score_set["urn"]), re.Match)
    assert isinstance(MAVEDB_EXPERIMENT_URN_RE.fullmatch(published_score_set["experiment"]["urn"]), re.Match)

    expected_response = update_expected_response_for_created_resources(
        deepcopy(TEST_MINIMAL_SEQ_SCORESET_RESPONSE), published_score_set["experiment"], published_score_set
    )
    expected_response["experiment"].update({"publishedDate": date.today().isoformat(), "numScoreSets": 1})
    expected_response.update(
        {
            "urn": published_score_set["urn"],
            "publishedDate": date.today().isoformat(),
            "numVariants": 3,
            "private": False,
            "datasetColumns": SAVED_MINIMAL_DATASET_COLUMNS,
            "processingState": ProcessingState.success.name,
        }
    )
    assert sorted(expected_response.keys()) == sorted(published_score_set.keys())

    # refresh score set to post worker state
    score_set = (client.get(f"/api/v1/score-sets/{published_score_set['urn']}")).json()
    for key in expected_response:
        assert (key, expected_response[key]) == (key, score_set[key])

    score_set_variants = session.execute(
        select(VariantDbModel).join(ScoreSetDbModel).where(ScoreSetDbModel.urn == score_set["urn"])
    ).scalars()
    assert all([variant.urn.startswith("urn:mavedb:") for variant in score_set_variants])


def test_publish_score_set_with_private_parents_makes_all_three_public(
    session, data_provider, client, setup_router_db, data_files
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")
    unpublished = session.scalars(select(ScoreSetDbModel).where(ScoreSetDbModel.urn == score_set["urn"])).one()
    assert unpublished.experiment.private and unpublished.experiment.experiment_set.private

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None):
        published_score_set = publish_score_set(client, score_set["urn"])

    session.expire_all()
    published = session.scalars(select(ScoreSetDbModel).where(ScoreSetDbModel.urn == published_score_set["urn"])).one()
    # The parent keys are checked at the commit, so the three rows became public in one transaction (#893).
    for record in (published, published.experiment, published.experiment.experiment_set):
        assert record.private is False
        assert record.published_date == date.today()


def test_cannot_publish_an_already_published_score_set(session, data_provider, client, setup_router_db, data_files):
    """Publishing assigns a fresh URN unconditionally, so a second publish would rename a public record."""
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None):
        published_score_set = publish_score_set(client, score_set["urn"])

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        response = client.post(f"/api/v1/score-sets/{published_score_set['urn']}/publish")
        worker_queue.assert_not_called()

    assert response.status_code == 409
    assert "already been published" in response.json()["detail"]

    # The URN the caller already shared still resolves to this record.
    unchanged = client.get(f"/api/v1/score-sets/{published_score_set['urn']}")
    assert unchanged.status_code == 200
    assert unchanged.json()["urn"] == published_score_set["urn"]


def test_publish_score_set_returns_conflict_when_assigned_urn_is_taken(
    session, data_provider, client, setup_router_db, data_files
):
    experiment = create_experiment(client)
    score_set_1 = create_seq_score_set(client, experiment["urn"])
    score_set_1 = mock_worker_variant_insertion(client, session, data_provider, score_set_1, data_files / "scores.csv")
    score_set_2 = create_seq_score_set(client, experiment["urn"])
    score_set_2 = mock_worker_variant_insertion(client, session, data_provider, score_set_2, data_files / "scores.csv")

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None):
        published_score_set_1 = publish_score_set(client, score_set_1["urn"])

    # Simulates a concurrent publication that minted the same URN between this request's read and its write.
    with (
        patch(
            "mavedb.routers.score_sets.generate_score_set_urn",
            return_value=published_score_set_1["urn"],
        ),
        patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue,
    ):
        response = client.post(f"/api/v1/score-sets/{score_set_2['urn']}/publish")
        worker_queue.assert_not_called()

    assert response.status_code == 409
    assert "already in use" in response.json()["detail"]

    unpublished = client.get(f"/api/v1/score-sets/{score_set_2['urn']}")
    assert unpublished.status_code == 200
    assert unpublished.json()["private"] is True


def test_publish_score_set_discards_pipeline_when_entrypoint_enqueue_fails(
    session, data_provider, client, setup_router_db, data_files
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")

    with (
        patch.object(arq.ArqRedis, "enqueue_job", side_effect=Exception("queue failure")) as worker_queue,
        patch("mavedb.routers.score_sets.send_slack_error") as mock_slack,
    ):
        published_score_set = publish_score_set(client, score_set["urn"])
        worker_queue.assert_called_once()
        mock_slack.assert_called_once()

    assert isinstance(MAVEDB_SCORE_SET_URN_RE.fullmatch(published_score_set["urn"]), re.Match)

    pipelines = session.scalars(select(Pipeline).where(Pipeline.name == "publish_score_set")).all()
    assert pipelines == []


def test_publish_multiple_score_sets(session, data_provider, client, setup_router_db, data_files):
    experiment = create_experiment(client)
    score_set_1 = create_seq_score_set(client, experiment["urn"])
    score_set_1 = mock_worker_variant_insertion(client, session, data_provider, score_set_1, data_files / "scores.csv")
    score_set_2 = create_seq_score_set(client, experiment["urn"])
    score_set_2 = mock_worker_variant_insertion(client, session, data_provider, score_set_2, data_files / "scores.csv")
    score_set_3 = create_seq_score_set(client, experiment["urn"])
    score_set_3 = mock_worker_variant_insertion(client, session, data_provider, score_set_3, data_files / "scores.csv")

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        pub_score_set_1_data = publish_score_set(client, score_set_1["urn"])
        pub_score_set_2_data = publish_score_set(client, score_set_2["urn"])
        pub_score_set_3_data = publish_score_set(client, score_set_3["urn"])
        worker_queue.assert_called()

    assert pub_score_set_1_data["urn"] == "urn:mavedb:00000001-a-1"
    assert pub_score_set_1_data["title"] == score_set_1["title"]
    assert pub_score_set_1_data["experiment"]["urn"] == "urn:mavedb:00000001-a"
    assert pub_score_set_2_data["urn"] == "urn:mavedb:00000001-a-2"
    assert pub_score_set_2_data["title"] == score_set_2["title"]
    assert pub_score_set_2_data["experiment"]["urn"] == "urn:mavedb:00000001-a"
    assert pub_score_set_3_data["urn"] == "urn:mavedb:00000001-a-3"
    assert pub_score_set_3_data["title"] == score_set_3["title"]
    assert pub_score_set_3_data["experiment"]["urn"] == "urn:mavedb:00000001-a"

    score_set_1_variants = session.execute(
        select(VariantDbModel).join(ScoreSetDbModel).where(ScoreSetDbModel.urn == score_set_1["urn"])
    ).scalars()
    assert all([variant.urn.startswith("urn:mavedb:") for variant in score_set_1_variants])
    score_set_2_variants = session.execute(
        select(VariantDbModel).join(ScoreSetDbModel).where(ScoreSetDbModel.urn == score_set_2["urn"])
    ).scalars()
    assert all([variant.urn.startswith("urn:mavedb:") for variant in score_set_2_variants])
    score_set_3_variants = session.execute(
        select(VariantDbModel).join(ScoreSetDbModel).where(ScoreSetDbModel.urn == score_set_3["urn"])
    ).scalars()
    assert all([variant.urn.startswith("urn:mavedb:") for variant in score_set_3_variants])


@pytest.mark.parametrize(
    "mock_publication_fetch",
    [
        [
            {"dbName": "PubMed", "identifier": f"{TEST_PUBMED_IDENTIFIER}"},
            {"dbName": "bioRxiv", "identifier": f"{TEST_BIORXIV_IDENTIFIER}"},
        ]
    ],
    indirect=["mock_publication_fetch"],
)
def test_score_calibrations_remain_private_when_score_set_is_published(
    session, data_provider, client, setup_router_db, data_files, mock_publication_fetch
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(
        client,
        experiment["urn"],
    )
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")
    create_test_score_calibration_in_score_set_via_client(
        client, score_set["urn"], deepcamelize(TEST_BRNICH_SCORE_CALIBRATION_RANGE_BASED)
    )

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set = publish_score_set(client, score_set["urn"])
        worker_queue.assert_called_once()

    # refresh score set to post worker state
    score_set = (client.get(f"/api/v1/score-sets/{published_score_set['urn']}")).json()

    for score_calibration in score_set["scoreCalibrations"]:
        assert score_calibration["private"] is True


def test_cannot_publish_score_set_without_variants(client, setup_router_db):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        response = client.post(f"/api/v1/score-sets/{score_set['urn']}/publish")
        assert response.status_code == 409
        worker_queue.assert_not_called()
        response_data = response.json()

    assert "cannot publish score set without variant scores" in response_data["detail"]


########################################################################################################################
# Recently published score sets
########################################################################################################################


def test_recently_published_returns_empty_list_when_no_score_sets_published(client, setup_router_db):
    response = client.get("/api/v1/score-sets/recently-published")
    assert response.status_code == 200
    assert response.json() == []


def test_recently_published_returns_published_score_sets(session, data_provider, client, setup_router_db, data_files):
    experiment = create_experiment(client)
    score_set_1 = create_seq_score_set(client, experiment["urn"])
    score_set_1 = mock_worker_variant_insertion(client, session, data_provider, score_set_1, data_files / "scores.csv")
    score_set_2 = create_seq_score_set(client, experiment["urn"])
    score_set_2 = mock_worker_variant_insertion(client, session, data_provider, score_set_2, data_files / "scores.csv")

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None):
        published_1 = publish_score_set(client, score_set_1["urn"])
        published_2 = publish_score_set(client, score_set_2["urn"])

    response = client.get("/api/v1/score-sets/recently-published")
    assert response.status_code == 200
    response_data = response.json()

    returned_urns = [ss["urn"] for ss in response_data]
    assert published_1["urn"] in returned_urns
    assert published_2["urn"] in returned_urns


@pytest.mark.parametrize(
    "mock_publication_fetch",
    [
        [
            {"dbName": "PubMed", "identifier": f"{TEST_PUBMED_IDENTIFIER}"},
            {"dbName": "bioRxiv", "identifier": f"{TEST_BIORXIV_IDENTIFIER}"},
        ]
    ],
    indirect=["mock_publication_fetch"],
)
def test_recently_published_withholds_private_calibrations_from_anonymous_users(
    owner_client, anonymous_client, session, data_provider, data_files, mock_publication_fetch
):
    """A published score set can carry an unpublished calibration.

    This endpoint checks READ on the score set and on its superseding score set, but a calibration's READ
    rule is stricter than its score set's, so it needs its own filter. Without it the listing served every
    private calibration's thresholds to anyone.
    """
    experiment = create_experiment(owner_client)
    score_set = create_seq_score_set_with_mapped_variants(
        owner_client, session, data_provider, experiment["urn"], data_files / "scores.csv"
    )
    create_test_score_calibration_in_score_set_via_client(
        owner_client, score_set["urn"], deepcamelize(TEST_BRNICH_SCORE_CALIBRATION_RANGE_BASED)
    )

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None):
        published = publish_score_set(owner_client, score_set["urn"])

    # The owner sees their own private calibration.
    owner_response = owner_client.get("/api/v1/score-sets/recently-published")
    assert owner_response.status_code == 200
    owner_entry = next(ss for ss in owner_response.json() if ss["urn"] == published["urn"])
    assert len(owner_entry.get("scoreCalibrations") or []) == 1

    anonymous_response = anonymous_client.get("/api/v1/score-sets/recently-published")

    assert anonymous_response.status_code == 200
    anonymous_entry = next(ss for ss in anonymous_response.json() if ss["urn"] == published["urn"])
    assert (anonymous_entry.get("scoreCalibrations") or []) == []


def test_recently_published_does_not_return_unpublished_score_sets(client, setup_router_db):
    experiment = create_experiment(client)
    create_seq_score_set(client, experiment["urn"])

    response = client.get("/api/v1/score-sets/recently-published")
    assert response.status_code == 200
    assert response.json() == []


def test_recently_published_respects_limit_parameter(session, data_provider, client, setup_router_db, data_files):
    experiment = create_experiment(client)
    # Create and upload variants for all score sets before publishing any, because publishing
    # changes the experiment URN from a tmp URN to a permanent URN.
    score_sets = []
    for _ in range(3):
        score_set = create_seq_score_set(client, experiment["urn"])
        score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")
        score_sets.append(score_set)

    published_urns = []
    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None):
        for score_set in score_sets:
            published = publish_score_set(client, score_set["urn"])
            published_urns.append(published["urn"])

    response = client.get("/api/v1/score-sets/recently-published?limit=2")
    assert response.status_code == 200
    response_data = response.json()
    assert len(response_data) == 2


def test_recently_published_rejects_limit_exceeding_maximum(client, setup_router_db):
    response = client.get("/api/v1/score-sets/recently-published?limit=21")
    assert response.status_code == 422


def test_recently_published_rejects_limit_of_zero(client, setup_router_db):
    response = client.get("/api/v1/score-sets/recently-published?limit=0")
    assert response.status_code == 422


def test_recently_published_accessible_to_anonymous_user(
    owner_client, anonymous_client, session, data_provider, data_files
):
    experiment = create_experiment(owner_client)
    score_set = create_seq_score_set(owner_client, experiment["urn"])
    score_set = mock_worker_variant_insertion(
        owner_client, session, data_provider, score_set, data_files / "scores.csv"
    )

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None):
        published = publish_score_set(owner_client, score_set["urn"])

    response = anonymous_client.get("/api/v1/score-sets/recently-published")

    assert response.status_code == 200
    returned_urns = [ss["urn"] for ss in response.json()]
    assert published["urn"] in returned_urns


def test_cannot_publish_other_user_private_score_set(session, data_provider, client, setup_router_db, data_files):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")

    change_ownership(session, score_set["urn"], ScoreSetDbModel)

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        response = client.post(f"/api/v1/score-sets/{score_set['urn']}/publish")
        assert response.status_code == 404
        worker_queue.assert_not_called()
        response_data = response.json()

    assert f"score set with URN '{score_set['urn']}' not found" in response_data["detail"]


def test_anonymous_cannot_publish_user_private_score_set(
    owner_client, anonymous_client, session, data_provider, data_files
):
    experiment = create_experiment(owner_client)
    score_set = create_seq_score_set(owner_client, experiment["urn"])
    score_set = mock_worker_variant_insertion(
        owner_client, session, data_provider, score_set, data_files / "scores.csv"
    )

    with (
        patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as queue,
    ):
        response = anonymous_client.post(f"/api/v1/score-sets/{score_set['urn']}/publish")
        assert response.status_code == 401
        queue.assert_not_called()
        response_data = response.json()

    assert "Could not validate credentials" in response_data["detail"]


def test_contributor_cannot_publish_other_users_score_set(session, data_provider, client, setup_router_db, data_files):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")
    change_ownership(session, score_set["urn"], ScoreSetDbModel)
    add_contributor(
        session,
        score_set["urn"],
        ScoreSetDbModel,
        TEST_USER["username"],
        TEST_USER["first_name"],
        TEST_USER["last_name"],
    )

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        response = client.post(f"/api/v1/score-sets/{score_set['urn']}/publish")
        assert response.status_code == 403
        worker_queue.assert_not_called()
        response_data = response.json()

    assert f"insufficient permissions on score set with URN '{score_set['urn']}'" in response_data["detail"]


def test_admin_can_publish_other_user_private_score_set(owner_client, admin_client, session, data_provider, data_files):
    experiment = create_experiment(owner_client)
    score_set = create_seq_score_set(owner_client, experiment["urn"])
    score_set = mock_worker_variant_insertion(
        owner_client, session, data_provider, score_set, data_files / "scores.csv"
    )

    with (
        patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as queue,
    ):
        response = admin_client.post(f"/api/v1/score-sets/{score_set['urn']}/publish")
        assert response.status_code == 200
        queue.assert_called_once()


########################################################################################################################
# Score set meta-analysis
########################################################################################################################


def test_create_single_score_set_meta_analysis(session, data_provider, client, setup_router_db, data_files):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set = publish_score_set(client, score_set["urn"])
        worker_queue.assert_called_once()

    meta_score_set = create_seq_score_set(
        client,
        None,
        update={"title": "Test Meta Analysis", "metaAnalyzesScoreSetUrns": [published_score_set["urn"]]},
    )
    meta_score_set = mock_worker_variant_insertion(
        client, session, data_provider, meta_score_set, data_files / "scores.csv"
    )

    published_score_set_refresh = (client.get(f"/api/v1/score-sets/{published_score_set['urn']}")).json()
    assert meta_score_set["metaAnalyzesScoreSetUrns"] == [published_score_set_refresh["urn"]]
    assert published_score_set_refresh["metaAnalyzedByScoreSetUrns"] == [meta_score_set["urn"]]
    assert isinstance(MAVEDB_TMP_URN_RE.fullmatch(meta_score_set["urn"]), re.Match)


def test_publish_single_score_set_meta_analysis(session, data_provider, client, setup_router_db, data_files):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        score_set = publish_score_set(client, score_set["urn"])
        worker_queue.assert_called_once()

    meta_score_set = create_seq_score_set(
        client,
        None,
        update={"title": "Test Meta Analysis", "metaAnalyzesScoreSetUrns": [score_set["urn"]]},
    )
    meta_score_set = mock_worker_variant_insertion(
        client, session, data_provider, meta_score_set, data_files / "scores.csv"
    )

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        meta_score_set = publish_score_set(client, meta_score_set["urn"])
        worker_queue.assert_called_once()

    assert isinstance(MAVEDB_SCORE_SET_URN_RE.fullmatch(meta_score_set["urn"]), re.Match)
    assert meta_score_set["urn"] == "urn:mavedb:00000001-0-1"


def test_multiple_score_set_meta_analysis_single_experiment(
    session, data_provider, client, setup_router_db, data_files
):
    experiment = create_experiment(client)
    score_set_1 = create_seq_score_set(client, experiment["urn"], update={"title": "Score Set 1"})
    score_set_1 = mock_worker_variant_insertion(client, session, data_provider, score_set_1, data_files / "scores.csv")
    score_set_2 = create_seq_score_set(client, experiment["urn"], update={"title": "Score Set 2"})
    score_set_2 = mock_worker_variant_insertion(client, session, data_provider, score_set_2, data_files / "scores.csv")

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set_1 = publish_score_set(client, score_set_1["urn"])
        published_score_set_2 = publish_score_set(client, score_set_2["urn"])
        worker_queue.assert_called()

    meta_score_set = create_seq_score_set(
        client,
        None,
        update={
            "title": "Test Meta Analysis",
            "metaAnalyzesScoreSetUrns": [published_score_set_1["urn"], published_score_set_2["urn"]],
        },
    )
    meta_score_set = mock_worker_variant_insertion(
        client, session, data_provider, meta_score_set, data_files / "scores.csv"
    )

    published_score_set_1_refresh = (client.get(f"/api/v1/score-sets/{published_score_set_1['urn']}")).json()
    assert meta_score_set["metaAnalyzesScoreSetUrns"] == sorted(
        [
            published_score_set_1["urn"],
            published_score_set_2["urn"],
        ]
    )
    assert published_score_set_1_refresh["metaAnalyzedByScoreSetUrns"] == [meta_score_set["urn"]]

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_meta_score_set = publish_score_set(client, meta_score_set["urn"])
        worker_queue.assert_called_once()

    assert isinstance(MAVEDB_SCORE_SET_URN_RE.fullmatch(published_meta_score_set["urn"]), re.Match)
    assert published_meta_score_set["urn"] == "urn:mavedb:00000001-0-1"


def test_multiple_score_set_meta_analysis_multiple_experiment_sets(
    session, data_provider, client, setup_router_db, data_files
):
    experiment_1 = create_experiment(client, {"title": "Experiment 1"})
    experiment_2 = create_experiment(client, {"title": "Experiment 2"})
    score_set_1 = create_seq_score_set(client, experiment_1["urn"], update={"title": "Score Set 1"})
    score_set_1 = mock_worker_variant_insertion(client, session, data_provider, score_set_1, data_files / "scores.csv")
    score_set_2 = create_seq_score_set(client, experiment_2["urn"], update={"title": "Score Set 2"})
    score_set_2 = mock_worker_variant_insertion(client, session, data_provider, score_set_2, data_files / "scores.csv")

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set_1 = publish_score_set(client, score_set_1["urn"])
        published_score_set_2 = publish_score_set(client, score_set_2["urn"])
        worker_queue.assert_called()

    meta_score_set = create_seq_score_set(
        client,
        None,
        update={
            "title": "Test Meta Analysis",
            "metaAnalyzesScoreSetUrns": [published_score_set_1["urn"], published_score_set_2["urn"]],
        },
    )
    meta_score_set = mock_worker_variant_insertion(
        client, session, data_provider, meta_score_set, data_files / "scores.csv"
    )
    published_score_set_1_refresh = (client.get(f"/api/v1/score-sets/{published_score_set_1['urn']}")).json()
    assert meta_score_set["metaAnalyzesScoreSetUrns"] == sorted(
        [
            published_score_set_1["urn"],
            published_score_set_2["urn"],
        ]
    )
    assert published_score_set_1_refresh["metaAnalyzedByScoreSetUrns"] == [meta_score_set["urn"]]

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_meta_score_set = publish_score_set(client, meta_score_set["urn"])
        worker_queue.assert_called_once()

    assert isinstance(MAVEDB_SCORE_SET_URN_RE.fullmatch(published_meta_score_set["urn"]), re.Match)
    assert published_meta_score_set["urn"] == "urn:mavedb:00000003-0-1"


def test_multiple_score_set_meta_analysis_multiple_experiments(
    session, data_provider, client, setup_router_db, data_files
):
    experiment_1 = create_experiment(client, {"title": "Experiment 1"})
    experiment_2 = create_experiment(
        client, {"title": "Experiment 2", "experimentSetUrn": experiment_1["experimentSetUrn"]}
    )
    score_set_1 = create_seq_score_set(client, experiment_1["urn"], update={"title": "Score Set 1"})
    score_set_1 = mock_worker_variant_insertion(client, session, data_provider, score_set_1, data_files / "scores.csv")
    score_set_2 = create_seq_score_set(client, experiment_2["urn"], update={"title": "Score Set 2"})
    score_set_2 = mock_worker_variant_insertion(client, session, data_provider, score_set_2, data_files / "scores.csv")

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set_1 = publish_score_set(client, score_set_1["urn"])
        published_score_set_2 = publish_score_set(client, score_set_2["urn"])
        worker_queue.assert_called()

    meta_score_set = create_seq_score_set(
        client,
        None,
        update={
            "title": "Test Meta Analysis",
            "metaAnalyzesScoreSetUrns": [published_score_set_1["urn"], published_score_set_2["urn"]],
        },
    )
    meta_score_set = mock_worker_variant_insertion(
        client, session, data_provider, meta_score_set, data_files / "scores.csv"
    )
    published_score_set_1_refresh = (client.get(f"/api/v1/score-sets/{published_score_set_1['urn']}")).json()
    assert meta_score_set["metaAnalyzesScoreSetUrns"] == sorted(
        [
            published_score_set_1["urn"],
            published_score_set_2["urn"],
        ]
    )
    assert published_score_set_1_refresh["metaAnalyzedByScoreSetUrns"] == [meta_score_set["urn"]]

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_meta_score_set = publish_score_set(client, meta_score_set["urn"])
        worker_queue.assert_called_once()

    assert isinstance(MAVEDB_SCORE_SET_URN_RE.fullmatch(published_meta_score_set["urn"]), re.Match)
    assert published_meta_score_set["urn"] == "urn:mavedb:00000001-0-1"


def test_multiple_score_set_meta_analysis_multiple_experiment_sets_different_score_sets(
    session, data_provider, client, setup_router_db, data_files
):
    experiment_1 = create_experiment(client, {"title": "Experiment 1"})
    experiment_2 = create_experiment(client, {"title": "Experiment 2"})

    score_set_1_1 = create_seq_score_set(client, experiment_1["urn"], update={"title": "Score Set 1 exp 1"})
    score_set_1_1 = mock_worker_variant_insertion(
        client, session, data_provider, score_set_1_1, data_files / "scores.csv"
    )
    score_set_2_1 = create_seq_score_set(client, experiment_1["urn"], update={"title": "Score Set 2 exp 1"})
    score_set_2_1 = mock_worker_variant_insertion(
        client, session, data_provider, score_set_2_1, data_files / "scores.csv"
    )
    score_set_1_2 = create_seq_score_set(client, experiment_2["urn"], update={"title": "Score Set 1 exp 2 "})
    score_set_1_2 = mock_worker_variant_insertion(
        client, session, data_provider, score_set_1_2, data_files / "scores.csv"
    )
    score_set_2_2 = create_seq_score_set(client, experiment_2["urn"], update={"title": "Score Set 2 exp 2"})
    score_set_2_2 = mock_worker_variant_insertion(
        client, session, data_provider, score_set_2_2, data_files / "scores.csv"
    )

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set_1_1 = publish_score_set(client, score_set_1_1["urn"])
        published_score_set_1_2 = publish_score_set(client, score_set_1_2["urn"])
        published_score_set_2_1 = publish_score_set(client, score_set_2_1["urn"])
        published_score_set_2_2 = publish_score_set(client, score_set_2_2["urn"])
        worker_queue.assert_called()

    meta_score_set_1 = create_seq_score_set(
        client,
        None,
        update={
            "title": "Test Meta Analysis",
            "metaAnalyzesScoreSetUrns": [published_score_set_1_1["urn"], published_score_set_1_2["urn"]],
        },
    )
    meta_score_set_1 = mock_worker_variant_insertion(
        client, session, data_provider, meta_score_set_1, data_files / "scores.csv"
    )

    published_score_set_1_1_refresh = (client.get(f"/api/v1/score-sets/{published_score_set_1_1['urn']}")).json()
    assert meta_score_set_1["metaAnalyzesScoreSetUrns"] == sorted(
        [
            published_score_set_1_1["urn"],
            published_score_set_1_2["urn"],
        ]
    )
    assert published_score_set_1_1_refresh["metaAnalyzedByScoreSetUrns"] == [meta_score_set_1["urn"]]

    meta_score_set_2 = create_seq_score_set(
        client,
        None,
        update={
            "title": "Test Meta Analysis",
            "metaAnalyzesScoreSetUrns": [published_score_set_2_1["urn"], published_score_set_2_2["urn"]],
        },
    )
    meta_score_set_2 = mock_worker_variant_insertion(
        client, session, data_provider, meta_score_set_2, data_files / "scores.csv"
    )
    published_score_set_2_1_refresh = (client.get(f"/api/v1/score-sets/{published_score_set_2_1['urn']}")).json()
    assert meta_score_set_2["metaAnalyzesScoreSetUrns"] == sorted(
        [
            published_score_set_2_1["urn"],
            published_score_set_2_2["urn"],
        ]
    )
    assert published_score_set_2_1_refresh["metaAnalyzedByScoreSetUrns"] == [meta_score_set_2["urn"]]

    meta_score_set_3 = create_seq_score_set(
        client,
        None,
        update={
            "title": "Test Meta Analysis",
            "metaAnalyzesScoreSetUrns": [published_score_set_1_1["urn"], published_score_set_2_2["urn"]],
        },
    )
    meta_score_set_3 = mock_worker_variant_insertion(
        client, session, data_provider, meta_score_set_3, data_files / "scores.csv"
    )

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_meta_score_set_1 = publish_score_set(client, meta_score_set_1["urn"])
        published_meta_score_set_2 = publish_score_set(client, meta_score_set_2["urn"])
        published_meta_score_set_3 = publish_score_set(client, meta_score_set_3["urn"])
        worker_queue.assert_called()

    assert isinstance(MAVEDB_SCORE_SET_URN_RE.fullmatch(published_meta_score_set_1["urn"]), re.Match)
    assert isinstance(MAVEDB_SCORE_SET_URN_RE.fullmatch(published_meta_score_set_2["urn"]), re.Match)
    assert isinstance(MAVEDB_SCORE_SET_URN_RE.fullmatch(published_meta_score_set_3["urn"]), re.Match)
    assert published_meta_score_set_1["urn"] == "urn:mavedb:00000003-0-1"
    assert published_meta_score_set_2["urn"] == "urn:mavedb:00000003-0-2"
    assert published_meta_score_set_3["urn"] == "urn:mavedb:00000003-0-3"


def test_cannot_add_score_set_to_meta_analysis_experiment(session, data_provider, client, setup_router_db, data_files):
    experiment = create_experiment(client)
    score_set_1 = create_seq_score_set(client, experiment["urn"], update={"title": "Score Set 1"})
    score_set_1 = mock_worker_variant_insertion(client, session, data_provider, score_set_1, data_files / "scores.csv")

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set_1 = publish_score_set(client, score_set_1["urn"])
        worker_queue.assert_called()

    meta_score_set_1 = create_seq_score_set(
        client,
        None,
        update={"title": "Test Meta Analysis", "metaAnalyzesScoreSetUrns": [published_score_set_1["urn"]]},
    )
    meta_score_set_1 = mock_worker_variant_insertion(
        client, session, data_provider, meta_score_set_1, data_files / "scores.csv"
    )

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        meta_score_set_1 = publish_score_set(client, meta_score_set_1["urn"])
        worker_queue.assert_called()

    assert isinstance(MAVEDB_SCORE_SET_URN_RE.fullmatch(meta_score_set_1["urn"]), re.Match)
    assert meta_score_set_1["urn"] == "urn:mavedb:00000001-0-1"

    score_set_2 = deepcopy(TEST_MINIMAL_SEQ_SCORESET)
    score_set_2["experimentUrn"] = meta_score_set_1["experiment"]["urn"]
    jsonschema.validate(instance=score_set_2, schema=ScoreSetCreate.model_json_schema())

    response = client.post("/api/v1/score-sets/", json=score_set_2)
    response_data = response.json()
    assert response.status_code == 409
    assert "Score sets may not be added to a meta-analysis experiment." in response_data["detail"]


def test_create_score_set_in_others_private_meta_analysis_experiment_reported_as_missing(
    owner_client, outsider_client, session, data_provider, data_files
):
    experiment = create_experiment(owner_client)
    score_set = create_seq_score_set(owner_client, experiment["urn"])
    score_set = mock_worker_variant_insertion(
        owner_client, session, data_provider, score_set, data_files / "scores.csv"
    )
    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None):
        published_score_set = publish_score_set(owner_client, score_set["urn"])

    private_meta_score_set = create_seq_score_set(
        owner_client, None, update={"metaAnalyzesScoreSetUrns": [published_score_set["urn"]]}
    )
    payload = {**deepcopy(TEST_MINIMAL_SEQ_SCORESET), "experimentUrn": private_meta_score_set["experiment"]["urn"]}
    missing_payload = {**payload, "experimentUrn": "urn:mavedb:00099999-a"}

    response = outsider_client.post("/api/v1/score-sets/", json=payload)
    missing_response = outsider_client.post("/api/v1/score-sets/", json=missing_payload)

    for sent, received in ((payload, response), (missing_payload, missing_response)):
        assert received.status_code == 404
        assert received.json()["detail"] == f"experiment with URN '{sent['experimentUrn']}' not found"


def test_create_single_score_set_meta_analysis_to_others_score_set(
    session, data_provider, client, setup_router_db, data_files
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set = publish_score_set(client, score_set["urn"])
        worker_queue.assert_called()

    change_ownership(session, published_score_set["urn"], ScoreSetDbModel)

    meta_score_set = create_seq_score_set(
        client,
        None,
        update={"title": "Test Meta Analysis", "metaAnalyzesScoreSetUrns": [published_score_set["urn"]]},
    )
    meta_score_set = mock_worker_variant_insertion(
        client, session, data_provider, meta_score_set, data_files / "scores.csv"
    )

    published_score_set_refresh = (client.get(f"/api/v1/score-sets/{published_score_set['urn']}")).json()
    assert meta_score_set["metaAnalyzesScoreSetUrns"] == [published_score_set["urn"]]
    assert published_score_set_refresh["metaAnalyzedByScoreSetUrns"] == [meta_score_set["urn"]]
    assert isinstance(MAVEDB_TMP_URN_RE.fullmatch(meta_score_set["urn"]), re.Match)


def test_multiple_score_set_meta_analysis_single_experiment_with_different_creator(
    session, data_provider, client, setup_router_db, data_files
):
    experiment = create_experiment(client)
    score_set_1 = create_seq_score_set(client, experiment["urn"], update={"title": "Score Set 1"})
    score_set_1 = mock_worker_variant_insertion(client, session, data_provider, score_set_1, data_files / "scores.csv")
    score_set_2 = create_seq_score_set(client, experiment["urn"], update={"title": "Score Set 2"})
    score_set_2 = mock_worker_variant_insertion(client, session, data_provider, score_set_2, data_files / "scores.csv")

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set_1 = publish_score_set(client, score_set_1["urn"])
        published_score_set_2 = publish_score_set(client, score_set_2["urn"])
        worker_queue.assert_called()

    change_ownership(session, published_score_set_2["urn"], ScoreSetDbModel)
    meta_score_set = create_seq_score_set(
        client,
        None,
        update={
            "title": "Test Meta Analysis",
            "metaAnalyzesScoreSetUrns": [published_score_set_1["urn"], published_score_set_2["urn"]],
        },
    )
    meta_score_set = mock_worker_variant_insertion(
        client, session, data_provider, meta_score_set, data_files / "scores.csv"
    )

    published_score_set_1_refresh = (client.get(f"/api/v1/score-sets/{published_score_set_1['urn']}")).json()
    assert meta_score_set["metaAnalyzesScoreSetUrns"] == sorted(
        [
            published_score_set_1["urn"],
            published_score_set_2["urn"],
        ]
    )
    assert published_score_set_1_refresh["metaAnalyzedByScoreSetUrns"] == [meta_score_set["urn"]]

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        meta_score_set = publish_score_set(client, meta_score_set["urn"])
        worker_queue.assert_called()

    assert meta_score_set["urn"] == "urn:mavedb:00000001-0-1"
    assert isinstance(MAVEDB_SCORE_SET_URN_RE.fullmatch(meta_score_set["urn"]), re.Match)


def test_multiple_score_set_meta_analysis_multiple_experiment_sets_with_different_creator(
    session, data_provider, client, setup_router_db, data_files
):
    experiment_1 = create_experiment(client, {"title": "Experiment 1"})
    experiment_2 = create_experiment(client, {"title": "Experiment 2"})
    score_set_1 = create_seq_score_set(client, experiment_1["urn"], update={"title": "Score Set 1"})
    score_set_1 = mock_worker_variant_insertion(client, session, data_provider, score_set_1, data_files / "scores.csv")
    score_set_2 = create_seq_score_set(client, experiment_2["urn"], update={"title": "Score Set 2"})
    score_set_2 = mock_worker_variant_insertion(client, session, data_provider, score_set_2, data_files / "scores.csv")

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set_1 = publish_score_set(client, score_set_1["urn"])
        published_score_set_2 = publish_score_set(client, score_set_2["urn"])
        worker_queue.assert_called()

    change_ownership(session, published_score_set_2["urn"], ScoreSetDbModel)
    meta_score_set = create_seq_score_set(
        client,
        None,
        update={
            "title": "Test Meta Analysis",
            "metaAnalyzesScoreSetUrns": [published_score_set_1["urn"], published_score_set_2["urn"]],
        },
    )
    meta_score_set = mock_worker_variant_insertion(
        client, session, data_provider, meta_score_set, data_files / "scores.csv"
    )

    published_score_set_1_refresh = (client.get(f"/api/v1/score-sets/{published_score_set_1['urn']}")).json()
    assert meta_score_set["metaAnalyzesScoreSetUrns"] == sorted(
        [
            published_score_set_1["urn"],
            published_score_set_2["urn"],
        ]
    )
    assert published_score_set_1_refresh["metaAnalyzedByScoreSetUrns"] == [meta_score_set["urn"]]

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_meta_score_set = publish_score_set(client, meta_score_set["urn"])
        worker_queue.assert_called()

    assert published_meta_score_set["urn"] == "urn:mavedb:00000003-0-1"
    assert isinstance(MAVEDB_SCORE_SET_URN_RE.fullmatch(published_meta_score_set["urn"]), re.Match)


def test_meta_analysis_single_experiment_set_conflicts_with_other_users_private_meta_analysis(
    owner_client, outsider_client, session, data_provider, data_files
):
    experiment = create_experiment(owner_client)
    score_set = create_seq_score_set(owner_client, experiment["urn"])
    score_set = mock_worker_variant_insertion(
        owner_client, session, data_provider, score_set, data_files / "scores.csv"
    )

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set = publish_score_set(owner_client, score_set["urn"])
        worker_queue.assert_called_once()

    private_meta_score_set = create_seq_score_set(
        owner_client,
        None,
        update={
            "title": "Private Meta Analysis Title",
            "abstractText": "Private meta-analysis abstract",
            "methodText": "Private meta-analysis methods",
            "metaAnalyzesScoreSetUrns": [published_score_set["urn"]],
        },
    )
    private_experiment_urn = private_meta_score_set["experiment"]["urn"]

    score_set_post_payload = deepcopy(TEST_MINIMAL_SEQ_SCORESET)
    score_set_post_payload.update(
        {"title": "Test Meta Analysis", "metaAnalyzesScoreSetUrns": [published_score_set["urn"]]}
    )
    response = outsider_client.post("/api/v1/score-sets/", json=score_set_post_payload)

    assert response.status_code == 409
    assert response.json()["detail"] == "A meta-analysis of these score sets is in progress by another user."
    for private_value in (
        private_experiment_urn,
        private_meta_score_set["urn"],
        "Private Meta Analysis Title",
        "Private meta-analysis abstract",
        "Private meta-analysis methods",
    ):
        assert private_value not in response.text

    private_experiment_score_sets = session.scalars(
        select(ScoreSetDbModel).join(ScoreSetDbModel.experiment).where(ExperimentDbModel.urn == private_experiment_urn)
    ).all()
    assert [ss.urn for ss in private_experiment_score_sets] == [private_meta_score_set["urn"]]


def test_meta_analysis_multiple_experiment_sets_does_not_reuse_other_users_private_meta_analysis(
    owner_client, outsider_client, session, data_provider, data_files
):
    experiment_1 = create_experiment(owner_client, {"title": "Experiment 1"})
    experiment_2 = create_experiment(owner_client, {"title": "Experiment 2"})
    score_set_1 = create_seq_score_set(owner_client, experiment_1["urn"], update={"title": "Score Set 1"})
    score_set_1 = mock_worker_variant_insertion(
        owner_client, session, data_provider, score_set_1, data_files / "scores.csv"
    )
    score_set_2 = create_seq_score_set(owner_client, experiment_2["urn"], update={"title": "Score Set 2"})
    score_set_2 = mock_worker_variant_insertion(
        owner_client, session, data_provider, score_set_2, data_files / "scores.csv"
    )

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set_1 = publish_score_set(owner_client, score_set_1["urn"])
        published_score_set_2 = publish_score_set(owner_client, score_set_2["urn"])
        worker_queue.assert_called()

    meta_analyzes_score_set_urns = [published_score_set_1["urn"], published_score_set_2["urn"]]
    private_meta_score_set = create_seq_score_set(
        owner_client,
        None,
        update={
            "title": "Private Meta Analysis Title",
            "abstractText": "Private meta-analysis abstract",
            "methodText": "Private meta-analysis methods",
            "metaAnalyzesScoreSetUrns": meta_analyzes_score_set_urns,
        },
    )
    private_experiment = private_meta_score_set["experiment"]

    meta_score_set = create_seq_score_set(
        outsider_client,
        None,
        update={"title": "Test Meta Analysis", "metaAnalyzesScoreSetUrns": meta_analyzes_score_set_urns},
    )
    meta_score_set = mock_worker_variant_insertion(
        outsider_client, session, data_provider, meta_score_set, data_files / "scores.csv"
    )

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_meta_score_set = publish_score_set(outsider_client, meta_score_set["urn"])
        worker_queue.assert_called_once()

    assert meta_score_set["experiment"]["urn"] != private_experiment["urn"]
    assert meta_score_set["experiment"]["experimentSetUrn"] != private_experiment["experimentSetUrn"]
    for private_value in (
        private_experiment["urn"],
        private_experiment["experimentSetUrn"],
        private_meta_score_set["urn"],
        "Private Meta Analysis Title",
        "Private meta-analysis abstract",
        "Private meta-analysis methods",
    ):
        assert private_value not in json.dumps(meta_score_set)

    assert published_meta_score_set["urn"] == "urn:mavedb:00000003-0-1"

    private_experiment_record = session.scalars(
        select(ExperimentDbModel).where(ExperimentDbModel.urn == private_experiment["urn"])
    ).one()
    assert private_experiment_record.private
    assert private_experiment_record.experiment_set.private
    assert private_experiment_record.experiment_set.urn == private_experiment["experimentSetUrn"]


def _published_score_set(client, session, data_provider, data_files):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")
    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None):
        return publish_score_set(client, score_set["urn"])


def _experiment_exists(session, urn: str) -> bool:
    return session.scalar(select(ExperimentDbModel).where(ExperimentDbModel.urn == urn)) is not None


def test_delete_score_set_last_meta_analysis_deletes_its_experiment_and_frees_the_set(
    owner_client, session, data_provider, data_files
):
    published = _published_score_set(owner_client, session, data_provider, data_files)
    update = {"title": "Meta Analysis", "metaAnalyzesScoreSetUrns": [published["urn"]]}
    meta = create_seq_score_set(owner_client, None, update=update)

    assert owner_client.delete(f"/api/v1/score-sets/{meta['urn']}").status_code == 200

    assert not _experiment_exists(session, meta["experiment"]["urn"])
    assert _experiment_exists(session, published["experiment"]["urn"])
    create_seq_score_set(owner_client, None, update=update)


def test_delete_score_set_meta_analysis_keeps_the_experiment_another_score_set_uses(
    owner_client, make_contributor, session, data_provider, data_files
):
    published = _published_score_set(owner_client, session, data_provider, data_files)
    update = {"title": "Meta Analysis", "metaAnalyzesScoreSetUrns": [published["urn"]]}
    meta = create_seq_score_set(owner_client, None, update=update)
    contributor_client = make_contributor(meta["experiment"]["urn"], ExperimentDbModel)
    make_contributor(meta["urn"], ScoreSetDbModel)
    other_meta = create_seq_score_set(contributor_client, None, update=update)
    assert other_meta["experiment"]["urn"] == meta["experiment"]["urn"]

    assert owner_client.delete(f"/api/v1/score-sets/{meta['urn']}").status_code == 200

    assert _experiment_exists(session, meta["experiment"]["urn"])
    assert contributor_client.get(f"/api/v1/score-sets/{other_meta['urn']}").status_code == 200


def test_meta_analysis_joins_other_users_published_meta_analysis_experiment(
    owner_client, outsider_client, session, data_provider, data_files
):
    experiment = create_experiment(owner_client)
    score_set = create_seq_score_set(owner_client, experiment["urn"])
    score_set = mock_worker_variant_insertion(
        owner_client, session, data_provider, score_set, data_files / "scores.csv"
    )

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set = publish_score_set(owner_client, score_set["urn"])
        worker_queue.assert_called_once()

    other_meta_score_set = create_seq_score_set(
        owner_client,
        None,
        update={"title": "Other Meta Analysis", "metaAnalyzesScoreSetUrns": [published_score_set["urn"]]},
    )
    other_meta_score_set = mock_worker_variant_insertion(
        owner_client, session, data_provider, other_meta_score_set, data_files / "scores.csv"
    )

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_other_meta_score_set = publish_score_set(owner_client, other_meta_score_set["urn"])
        worker_queue.assert_called_once()

    assert published_other_meta_score_set["experiment"]["urn"] == "urn:mavedb:00000001-0"

    meta_score_set = create_seq_score_set(
        outsider_client,
        None,
        update={"title": "Test Meta Analysis", "metaAnalyzesScoreSetUrns": [published_score_set["urn"]]},
    )
    meta_score_set = mock_worker_variant_insertion(
        outsider_client, session, data_provider, meta_score_set, data_files / "scores.csv"
    )

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_meta_score_set = publish_score_set(outsider_client, meta_score_set["urn"])
        worker_queue.assert_called_once()

    assert meta_score_set["experiment"]["urn"] == published_other_meta_score_set["experiment"]["urn"]
    assert published_meta_score_set["urn"] == "urn:mavedb:00000001-0-2"


########################################################################################################################
# Score set search
########################################################################################################################


def test_search_private_score_sets_no_match(session, data_provider, client, setup_router_db, data_files):
    experiment = create_experiment(client, {"title": "Experiment 1"})
    score_set = create_seq_score_set(client, experiment["urn"], update={"title": "Score Set 1"})
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")

    search_payload = {"text": "fnord"}
    response = client.post("/api/v1/me/score-sets/search", json=search_payload)
    assert response.status_code == 200
    assert response.json()["numScoreSets"] == 0
    assert len(response.json()["scoreSets"]) == 0


def test_search_private_score_sets_match(session, data_provider, client, setup_router_db, data_files):
    experiment = create_experiment(client, {"title": "Experiment 1"})
    score_set = create_seq_score_set(client, experiment["urn"], update={"title": "Test Fnord Score Set"})
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")

    search_payload = {"text": "fnord"}
    response = client.post("/api/v1/me/score-sets/search", json=search_payload)
    assert response.status_code == 200
    assert response.json()["numScoreSets"] == 1
    assert len(response.json()["scoreSets"]) == 1
    assert response.json()["scoreSets"][0]["title"] == score_set["title"]


def test_search_private_score_sets_urn_match(session, data_provider, client, setup_router_db, data_files):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"], update={"title": "Score Set 1"})
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")
    decoy = create_seq_score_set(client, experiment["urn"], update={"title": "Score Set 2"})
    decoy = mock_worker_variant_insertion(client, session, data_provider, decoy, data_files / "scores.csv")

    search_payload = {"text": score_set["urn"]}
    response = client.post("/api/v1/me/score-sets/search", json=search_payload)
    assert response.status_code == 200
    assert response.json()["numScoreSets"] == 1
    assert len(response.json()["scoreSets"]) == 1
    assert response.json()["scoreSets"][0]["urn"] == score_set["urn"]


def test_search_private_score_sets_urn_with_space_match(session, data_provider, client, setup_router_db, data_files):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"], update={"title": "Score Set 1"})
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")
    decoy = create_seq_score_set(client, experiment["urn"], update={"title": "Score Set 2"})
    decoy = mock_worker_variant_insertion(client, session, data_provider, decoy, data_files / "scores.csv")

    urn_with_space = score_set["urn"] + "   "
    search_payload = {"text": urn_with_space}
    response = client.post("/api/v1/me/score-sets/search", json=search_payload)
    assert response.status_code == 200
    assert response.json()["numScoreSets"] == 1
    assert len(response.json()["scoreSets"]) == 1
    assert response.json()["scoreSets"][0]["urn"] == score_set["urn"]


def test_search_others_private_score_sets_no_match(session, data_provider, client, setup_router_db, data_files):
    experiment = create_experiment(client, {"title": "Experiment 1"})
    score_set = create_seq_score_set(client, experiment["urn"], update={"title": "Score Set 1"})
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")
    change_ownership(session, score_set["urn"], ScoreSetDbModel)

    search_payload = {"text": "fnord"}
    response = client.post("/api/v1/me/score-sets/search", json=search_payload)
    assert response.status_code == 200
    assert response.json()["numScoreSets"] == 0
    assert len(response.json()["scoreSets"]) == 0


def test_search_others_private_score_sets_match(session, data_provider, client, setup_router_db, data_files):
    experiment = create_experiment(client, {"title": "Experiment 1"})
    score_set = create_seq_score_set(client, experiment["urn"], update={"title": "Score Set 1"})
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")

    change_ownership(session, score_set["urn"], ScoreSetDbModel)
    search_payload = {"text": "fnord"}
    response = client.post("/api/v1/me/score-sets/search", json=search_payload)
    assert response.status_code == 200
    assert response.json()["numScoreSets"] == 0
    assert len(response.json()["scoreSets"]) == 0


def test_search_others_private_score_sets_urn_match(session, data_provider, client, setup_router_db, data_files):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"], update={"title": "Score Set 1"})
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")
    decoy = create_seq_score_set(client, experiment["urn"], update={"title": "Score Set 2"})
    decoy = mock_worker_variant_insertion(client, session, data_provider, decoy, data_files / "scores.csv")
    change_ownership(session, score_set["urn"], ScoreSetDbModel)

    search_payload = {"text": score_set["urn"]}
    response = client.post("/api/v1/me/score-sets/search", json=search_payload)
    assert response.status_code == 200
    assert response.json()["numScoreSets"] == 0
    assert len(response.json()["scoreSets"]) == 0


def test_search_others_private_score_sets_urn_with_space_match(
    session, data_provider, client, setup_router_db, data_files
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"], update={"title": "Score Set 1"})
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")
    decoy = create_seq_score_set(client, experiment["urn"], update={"title": "Score Set 2"})
    decoy = mock_worker_variant_insertion(client, session, data_provider, decoy, data_files / "scores.csv")
    change_ownership(session, score_set["urn"], ScoreSetDbModel)

    urn_with_space = score_set["urn"] + "   "
    search_payload = {"text": urn_with_space}
    response = client.post("/api/v1/me/score-sets/search", json=search_payload)
    assert response.status_code == 200
    assert response.json()["numScoreSets"] == 0
    assert len(response.json()["scoreSets"]) == 0


def test_search_public_score_sets_no_match(session, data_provider, client, setup_router_db, data_files):
    experiment = create_experiment(client, {"title": "Experiment 1"})
    score_set = create_seq_score_set(client, experiment["urn"], update={"title": "Score Set 1"})
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        publish_score_set(client, score_set["urn"])
        worker_queue.assert_called_once()

    search_payload = {"text": "fnord"}
    response = client.post("/api/v1/score-sets/search", json=search_payload)
    assert response.status_code == 200
    assert response.json()["numScoreSets"] == 0
    assert len(response.json()["scoreSets"]) == 0


def test_search_public_score_sets_does_not_disclose_private_sibling_urns(
    owner_client, anonymous_client, session, data_provider, data_files
):
    """A search result's experiment lists only the score set URNs the caller may read.

    Regression test: the enrichment that filters those URNs used to be skipped when the request set
    includeExperimentScoreSetUrnsAndCount to false, and SavedExperiment's validator then listed every score
    set on the experiment. The field is gone, and an unknown field is ignored rather than rejected, so the
    old request shape must now be filtered too.
    """
    experiment = create_experiment(owner_client, {"title": "Experiment 1"})
    published = create_seq_score_set(owner_client, experiment["urn"], update={"title": "Test Fnord Score Set"})
    published = mock_worker_variant_insertion(
        owner_client, session, data_provider, published, data_files / "scores.csv"
    )

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None):
        published = publish_score_set(owner_client, published["urn"])

    # Unpublished, and inside the now-public experiment. This is the URN that leaked.
    private = create_seq_score_set(
        owner_client, published["experiment"]["urn"], update={"title": "Unpublished Fnord Score Set"}
    )

    # The owner may read both, so the enrichment is permission-scoped rather than a blanket strip.
    response = owner_client.post("/api/v1/score-sets/search", json={"text": "fnord"})
    assert response.status_code == 200
    assert set(response.json()["scoreSets"][0]["experiment"]["scoreSetUrns"]) == {published["urn"], private["urn"]}

    for search_payload in (
        {"text": "fnord"},
        {"text": "fnord", "includeExperimentScoreSetUrnsAndCount": False},
    ):
        response = anonymous_client.post("/api/v1/score-sets/search", json=search_payload)

        assert response.status_code == 200
        assert len(response.json()["scoreSets"]) == 1

        score_set_urns = response.json()["scoreSets"][0]["experiment"]["scoreSetUrns"]
        assert published["urn"] in score_set_urns
        assert private["urn"] not in score_set_urns


def test_search_public_score_sets_match(session, data_provider, client, setup_router_db, data_files):
    experiment = create_experiment(client, {"title": "Experiment 1"})
    score_set = create_seq_score_set(client, experiment["urn"], update={"title": "Test Fnord Score Set"})
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        publish_score_set(client, score_set["urn"])
        worker_queue.assert_called_once()

    search_payload = {"text": "fnord"}
    response = client.post("/api/v1/score-sets/search", json=search_payload)
    assert response.status_code == 200
    assert response.json()["numScoreSets"] == 1
    assert len(response.json()["scoreSets"]) == 1
    assert response.json()["scoreSets"][0]["title"] == score_set["title"]


def _publish_score_set_citing_author(session, data_provider, client, data_files, author_name):
    """Publish a score set whose only link to `author_name` is the publication it cites."""
    experiment = create_experiment(client)
    score_set = create_seq_score_set(
        client,
        experiment["urn"],
        update={"primaryPublicationIdentifiers": [{"identifier": TEST_PUBMED_IDENTIFIER, "dbName": "PubMed"}]},
    )
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")

    publication = session.scalars(
        select(PublicationIdentifier).where(PublicationIdentifier.identifier == TEST_PUBMED_IDENTIFIER)
    ).one()
    publication.authors = [{"name": author_name, "primary": True}]
    session.commit()

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None):
        return publish_score_set(client, score_set["urn"])


# An invalid regex only errors once it is evaluated against an author's name, so each case needs a cited author.
@pytest.mark.parametrize("search_text", ['"C1q"', "(+)-ABA", "a\\", "[abc", "*"])
@pytest.mark.parametrize(
    "mock_publication_fetch", [{"dbName": "PubMed", "identifier": TEST_PUBMED_IDENTIFIER}], indirect=True
)
def test_search_public_score_sets_accepts_quote_and_regex_characters(
    session, data_provider, client, setup_router_db, data_files, mock_publication_fetch, search_text
):
    _publish_score_set_citing_author(session, data_provider, client, data_files, "Jane Smith")

    response = client.post("/api/v1/score-sets/search", json={"text": search_text})

    assert response.status_code == 200
    assert response.json()["scoreSets"] == []


@pytest.mark.parametrize(
    "mock_publication_fetch", [{"dbName": "PubMed", "identifier": TEST_PUBMED_IDENTIFIER}], indirect=True
)
def test_search_public_score_sets_matches_publication_author(
    session, data_provider, client, setup_router_db, data_files, mock_publication_fetch
):
    score_set = _publish_score_set_citing_author(session, data_provider, client, data_files, "Jane Smith")

    response = client.post("/api/v1/score-sets/search", json={"text": "smith"})

    assert response.status_code == 200
    assert [item["urn"] for item in response.json()["scoreSets"]] == [score_set["urn"]]


@pytest.mark.parametrize(
    "mock_publication_fetch", [{"dbName": "PubMed", "identifier": TEST_PUBMED_IDENTIFIER}], indirect=True
)
def test_search_public_score_sets_matches_publication_author_literally(
    session, data_provider, client, setup_router_db, data_files, mock_publication_fetch
):
    _publish_score_set_citing_author(session, data_provider, client, data_files, "Jane Smith")

    response = client.post("/api/v1/score-sets/search", json={"text": "s...h"})

    assert response.status_code == 200
    assert response.json()["scoreSets"] == []


def test_cannot_search_public_score_sets_with_published_false(
    session, data_provider, client, setup_router_db, data_files
):
    experiment = create_experiment(client, {"title": "Experiment 1"})
    score_set = create_seq_score_set(client, experiment["urn"], update={"title": "Test Fnord Score Set"})
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        publish_score_set(client, score_set["urn"])
        worker_queue.assert_called_once()

    search_payload = {"text": "fnord", "published": "false"}
    response = client.post("/api/v1/score-sets/search", json=search_payload)
    response_data = response.json()
    assert response.status_code == 422
    assert (
        "Cannot search for private score sets except in the context of the current user's data."
        in response_data["detail"]
    )


def test_search_public_score_sets_invalid_limit(session, data_provider, client, setup_router_db, data_files):
    experiment = create_experiment(client, {"title": "Experiment 1"})
    score_set = create_seq_score_set(client, experiment["urn"], update={"title": "Test Fnord Score Set"})
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        publish_score_set(client, score_set["urn"])
        worker_queue.assert_called_once()

    search_payload = {"text": "fnord", "limit": 101}
    response = client.post("/api/v1/score-sets/search", json=search_payload)
    response_data = response.json()
    assert response.status_code == 422
    assert (
        "Cannot search for more than 100 score sets at a time. Please use the offset and limit parameters to run a paginated search."
        in response_data["detail"]
    )


def test_search_public_score_sets_valid_limit(session, data_provider, client, setup_router_db, data_files):
    experiment = create_experiment(client, {"title": "Experiment 1"})
    score_set = create_seq_score_set(client, experiment["urn"], update={"title": "Test Fnord Score Set"})
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        publish_score_set(client, score_set["urn"])
        worker_queue.assert_called_once()

    search_payload = {"text": "fnord", "limit": 100}
    response = client.post("/api/v1/score-sets/search", json=search_payload)
    assert response.status_code == 200
    assert response.json()["numScoreSets"] == 1
    assert len(response.json()["scoreSets"]) == 1
    assert response.json()["scoreSets"][0]["title"] == score_set["title"]


def test_search_public_score_sets_too_many_publication_identifiers(
    session, data_provider, client, setup_router_db, data_files
):
    experiment = create_experiment(client, {"title": "Experiment 1"})
    score_set = create_seq_score_set(client, experiment["urn"], update={"title": "Test Fnord Score Set"})
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        publish_score_set(client, score_set["urn"])
        worker_queue.assert_called_once()

    publication_identifier_search = [str(20711194 + i) for i in range(41)]
    search_payload = {"text": "fnord", "publication_identifiers": publication_identifier_search}
    response = client.post("/api/v1/score-sets/search", json=search_payload)
    response_data = response.json()
    assert response.status_code == 422
    assert (
        "Cannot search for score sets belonging to more than 40 publication identifiers at once."
        in response_data["detail"]
    )


def test_search_public_score_sets_urn_with_space_match(session, data_provider, client, setup_router_db, data_files):
    experiment = create_experiment(client, {"title": "Experiment 1"})
    score_set = create_seq_score_set(client, experiment["urn"], update={"title": "Score Set 1"})
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")
    decoy = create_seq_score_set(client, experiment["urn"], update={"title": "Score Set 2"})
    decoy = mock_worker_variant_insertion(client, session, data_provider, decoy, data_files / "scores.csv")

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set = publish_score_set(client, score_set["urn"])
        publish_score_set(client, decoy["urn"])
        assert worker_queue.call_count == 2

    urn_with_space = published_score_set["urn"] + "   "
    search_payload = {"text": urn_with_space}
    response = client.post("/api/v1/score-sets/search", json=search_payload)
    assert response.status_code == 200
    assert response.json()["numScoreSets"] == 1
    assert len(response.json()["scoreSets"]) == 1
    assert response.json()["scoreSets"][0]["urn"] == published_score_set["urn"]


def test_search_others_public_score_sets_no_match(session, data_provider, client, setup_router_db, data_files):
    experiment = create_experiment(client, {"title": "Experiment 1"})
    score_set = create_seq_score_set(client, experiment["urn"], update={"title": "Score Set 1"})
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set = publish_score_set(client, score_set["urn"])
        worker_queue.assert_called_once()

    change_ownership(session, published_score_set["urn"], ScoreSetDbModel)

    search_payload = {"text": "fnord"}
    response = client.post("/api/v1/score-sets/search", json=search_payload)
    assert response.status_code == 200
    assert response.json()["numScoreSets"] == 0
    assert len(response.json()["scoreSets"]) == 0


def test_search_others_public_score_sets_match(session, data_provider, client, setup_router_db, data_files):
    experiment = create_experiment(client, {"title": "Experiment 1"})
    score_set = create_seq_score_set(client, experiment["urn"], update={"title": "Test Fnord Score Set"})
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set = publish_score_set(client, score_set["urn"])
        worker_queue.assert_called_once()

    change_ownership(session, published_score_set["urn"], ScoreSetDbModel)
    assert session.query(ScoreSetDbModel).filter_by(urn=published_score_set["urn"]).one()

    search_payload = {"text": "fnord"}
    response = client.post("/api/v1/score-sets/search", json=search_payload)
    assert response.status_code == 200
    assert response.json()["numScoreSets"] == 1
    assert len(response.json()["scoreSets"]) == 1
    assert response.json()["scoreSets"][0]["title"] == published_score_set["title"]


def test_search_others_public_score_sets_urn_match(session, data_provider, client, setup_router_db, data_files):
    experiment = create_experiment(client, {"title": "Experiment 1"})
    score_set = create_seq_score_set(client, experiment["urn"], update={"title": "Score Set 1"})
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")
    decoy = create_seq_score_set(client, experiment["urn"], update={"title": "Score Set 2"})
    decoy = mock_worker_variant_insertion(client, session, data_provider, decoy, data_files / "scores.csv")

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set = publish_score_set(client, score_set["urn"])
        publish_score_set(client, decoy["urn"])
        assert worker_queue.call_count == 2

    change_ownership(session, published_score_set["urn"], ScoreSetDbModel)
    search_payload = {"text": published_score_set["urn"]}
    response = client.post("/api/v1/score-sets/search", json=search_payload)
    assert response.status_code == 200
    assert response.json()["numScoreSets"] == 1
    assert len(response.json()["scoreSets"]) == 1
    assert response.json()["scoreSets"][0]["urn"] == published_score_set["urn"]


def test_search_others_public_score_sets_urn_with_space_match(
    session, data_provider, client, setup_router_db, data_files
):
    experiment = create_experiment(client, {"title": "Experiment 1"})
    score_set = create_seq_score_set(client, experiment["urn"], update={"title": "Score Set 1"})
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")
    decoy = create_seq_score_set(client, experiment["urn"], update={"title": "Score Set 2"})
    decoy = mock_worker_variant_insertion(client, session, data_provider, decoy, data_files / "scores.csv")

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set = publish_score_set(client, score_set["urn"])
        publish_score_set(client, decoy["urn"])
        assert worker_queue.call_count == 2

    change_ownership(session, published_score_set["urn"], ScoreSetDbModel)
    urn_with_space = published_score_set["urn"] + "   "
    search_payload = {"text": urn_with_space}
    response = client.post("/api/v1/score-sets/search", json=search_payload)
    assert response.status_code == 200
    assert response.json()["numScoreSets"] == 1
    assert len(response.json()["scoreSets"]) == 1
    assert response.json()["scoreSets"][0]["urn"] == published_score_set["urn"]


def test_cannot_search_private_score_sets(session, data_provider, client, setup_router_db, data_files):
    experiment = create_experiment(client, {"title": "Experiment 1"})
    score_set_1 = create_seq_score_set(client, experiment["urn"], update={"title": "Score Set 1"})
    score_set_1 = mock_worker_variant_insertion(client, session, data_provider, score_set_1, data_files / "scores.csv")
    score_set_2 = create_seq_score_set(client, experiment["urn"], update={"title": "Score Set 2"})
    score_set_2 = mock_worker_variant_insertion(client, session, data_provider, score_set_2, data_files / "scores.csv")

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        publish_score_set(client, score_set_1["urn"])
        worker_queue.assert_called_once()

    search_payload = {"published": False}
    response = client.post("/api/v1/score-sets/search", json=search_payload)
    assert response.status_code == 422

    response_data = response.json()
    assert (
        "Cannot search for private score sets except in the context of the current user's data."
        in response_data["detail"]
    )


def test_search_public_score_sets_not_showing_private_score_set(
    session, data_provider, client, setup_router_db, data_files
):
    experiment = create_experiment(client, {"title": "Experiment 1"})
    score_set_1 = create_seq_score_set(client, experiment["urn"], update={"title": "Score Set 1"})
    score_set_1 = mock_worker_variant_insertion(client, session, data_provider, score_set_1, data_files / "scores.csv")
    score_set_2 = create_seq_score_set(client, experiment["urn"], update={"title": "Score Set 2"})
    score_set_2 = mock_worker_variant_insertion(client, session, data_provider, score_set_2, data_files / "scores.csv")

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set_1 = publish_score_set(client, score_set_1["urn"])
        worker_queue.assert_called_once()

    search_payload = {"published": True}
    response = client.post("/api/v1/score-sets/search", json=search_payload)
    assert response.status_code == 200
    assert response.json()["numScoreSets"] == 1
    assert len(response.json()["scoreSets"]) == 1
    assert response.json()["scoreSets"][0]["urn"] == published_score_set_1["urn"]


def test_search_published_score_set_not_hidden_by_unpublished_superseding_version(
    session, data_provider, client, setup_router_db, data_files
):
    """A published score set should still appear in search results when its superseding version is unpublished."""
    experiment = create_experiment(client, {"title": "Experiment 1"})
    score_set = create_seq_score_set(client, experiment["urn"], update={"title": "Test Fnord Score Set"})
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set = publish_score_set(client, score_set["urn"])
        worker_queue.assert_called_once()

    # Create an unpublished superseding score set — this should NOT hide the published precursor.
    create_seq_score_set(
        client,
        published_score_set["experiment"]["urn"],
        update={"supersededScoreSetUrn": published_score_set["urn"]},
    )

    search_payload = {"text": "fnord"}
    response = client.post("/api/v1/score-sets/search", json=search_payload)
    assert response.status_code == 200
    assert response.json()["numScoreSets"] == 1
    assert response.json()["scoreSets"][0]["urn"] == published_score_set["urn"]


def test_search_published_score_set_hidden_by_published_superseding_version(
    session, data_provider, client, setup_router_db, data_files
):
    """A published score set should be hidden from search results when its superseding version is also published."""
    experiment = create_experiment(client, {"title": "Experiment 1"})
    score_set = create_seq_score_set(client, experiment["urn"], update={"title": "Test Fnord Score Set"})
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set = publish_score_set(client, score_set["urn"])
        worker_queue.assert_called_once()

    # Create and publish a superseding score set — this SHOULD hide the precursor.
    superseding = create_seq_score_set(
        client,
        published_score_set["experiment"]["urn"],
        update={"title": "Test Fnord Score Set v2", "supersededScoreSetUrn": published_score_set["urn"]},
    )
    superseding = mock_worker_variant_insertion(client, session, data_provider, superseding, data_files / "scores.csv")
    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_superseding = publish_score_set(client, superseding["urn"])
        worker_queue.assert_called_once()

    search_payload = {"text": "fnord"}
    response = client.post("/api/v1/score-sets/search", json=search_payload)
    assert response.status_code == 200
    # Only the superseding version should appear; the precursor should be hidden.
    assert response.json()["numScoreSets"] == 1
    assert response.json()["scoreSets"][0]["urn"] == published_superseding["urn"]


def test_search_filter_options_not_hidden_by_unpublished_superseding_version(
    session, data_provider, client, setup_router_db, data_files
):
    """Filter options should include targets from published score sets even when superseded by unpublished versions."""
    experiment = create_experiment(client, {"title": "Experiment 1"})
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set = publish_score_set(client, score_set["urn"])
        worker_queue.assert_called_once()

    target_name = published_score_set["targetGenes"][0]["name"]

    # Create an unpublished superseding version.
    create_seq_score_set(
        client,
        published_score_set["experiment"]["urn"],
        update={"supersededScoreSetUrn": published_score_set["urn"]},
    )

    response = client.post("/api/v1/score-sets/search/filter-options", json={})
    assert response.status_code == 200
    target_names = [opt["value"] for opt in response.json()["targetGeneNames"]]
    assert target_name in target_names


def test_search_filter_options_hidden_by_published_superseding_version(
    session, data_provider, client, setup_router_db, data_files
):
    """Filter options should NOT include targets from published score sets when superseded by published versions."""
    experiment = create_experiment(client, {"title": "Experiment 1"})
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set = publish_score_set(client, score_set["urn"])
        worker_queue.assert_called_once()

    target_name = published_score_set["targetGenes"][0]["name"]

    # Create and publish a superseding version.
    superseding = create_seq_score_set(
        client,
        published_score_set["experiment"]["urn"],
        update={
            "supersededScoreSetUrn": published_score_set["urn"],
            "targetGenes": [
                {
                    "name": "TEST2",
                    "category": "protein_coding",
                    "externalIdentifiers": [],
                    "targetSequence": {
                        "sequenceType": "dna",
                        "sequence": "ACGTTT",
                        "taxonomy": {
                            "code": TEST_SAVED_TAXONOMY["code"],
                            "organismName": TEST_SAVED_TAXONOMY["organism_name"],
                            "commonName": TEST_SAVED_TAXONOMY["common_name"],
                            "rank": TEST_SAVED_TAXONOMY["rank"],
                            "hasDescribedSpeciesName": TEST_SAVED_TAXONOMY["has_described_species_name"],
                            "articleReference": TEST_SAVED_TAXONOMY["article_reference"],
                            "id": TEST_SAVED_TAXONOMY["id"],
                            "url": TEST_SAVED_TAXONOMY["url"],
                        },
                    },
                }
            ],
        },
    )
    superseding = mock_worker_variant_insertion(client, session, data_provider, superseding, data_files / "scores.csv")
    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        publish_score_set(client, superseding["urn"])
        worker_queue.assert_called_once()

    response = client.post("/api/v1/score-sets/search/filter-options", json={})
    assert response.status_code == 200
    target_names = [opt["value"] for opt in response.json()["targetGeneNames"]]
    assert target_name not in target_names


def test_search_score_sets_reports_correct_total_count_with_limit(
    session, data_provider, client, setup_router_db, data_files
):
    """When more published score sets exist than the search limit, num_score_sets should reflect the true total."""
    num_score_sets = 3
    for i in range(num_score_sets):
        experiment = create_experiment(client, {"title": f"Experiment {i}"})
        score_set = create_seq_score_set(client, experiment["urn"], update={"title": f"Score Set {i}"})
        score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")

        with patch.object(arq.ArqRedis, "enqueue_job", return_value=None):
            publish_score_set(client, score_set["urn"])

    search_payload = {"limit": 2}
    response = client.post("/api/v1/score-sets/search", json=search_payload)
    assert response.status_code == 200
    assert len(response.json()["scoreSets"]) == 2
    assert response.json()["numScoreSets"] == num_score_sets


def test_search_score_sets_not_affected_by_experiment_metadata(
    session, data_provider, client, setup_router_db, data_files
):
    """Experiments with multiple keywords should not reduce the number of score sets returned by search."""
    num_score_sets = 3
    for i in range(num_score_sets):
        experiment = create_experiment(client, {"keywords": TEST_KEYWORDS, "title": f"Experiment {i}"})
        score_set = create_seq_score_set(client, experiment["urn"], update={"title": f"Score Set {i}"})
        score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")

        with patch.object(arq.ArqRedis, "enqueue_job", return_value=None):
            publish_score_set(client, score_set["urn"])

    search_payload = {"limit": 2}
    response = client.post("/api/v1/score-sets/search", json=search_payload)
    assert response.status_code == 200
    assert len(response.json()["scoreSets"]) == 2
    assert response.json()["numScoreSets"] == num_score_sets


def test_cannot_create_multiple_superseding_versions(session, data_provider, client, setup_router_db, data_files):
    """Attempting to create multiple superseding versions should fail."""
    experiment = create_experiment(client, {"title": "Original Experiment"})
    score_set = create_seq_score_set(client, experiment["urn"], update={"title": "Original Score Set"})
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None):
        published = publish_score_set(client, score_set["urn"])

    # Create the first private superseding score set successfully
    first_superseding = create_seq_score_set(
        client,
        create_experiment(client, {"title": "First Superseding Experiment"})["urn"],
        update={"title": "First Superseding", "supersededScoreSetUrn": published["urn"]},
    )
    assert first_superseding is not None

    # Attempt to create the second private superseding score set for the same published score set
    # This should fail due to the unique constraint on replaces_id
    experiment2 = create_experiment(client)
    score_set_post_payload = deepcopy(TEST_MINIMAL_SEQ_SCORESET)
    score_set_post_payload["experimentUrn"] = experiment2["urn"]
    score_set_post_payload["supersededScoreSetUrn"] = published["urn"]

    response = client.post("/api/v1/score-sets/", json=score_set_post_payload)
    assert response.status_code == 409
    assert (f"This score set has been superseded by score set: {first_superseding['urn']}.") in response.json()[
        "detail"
    ]


def test_create_superseding_score_set_conflict_withholds_unreadable_superseding_urn(
    client_for, session, data_provider, client, setup_router_db, data_files
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")
    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None):
        published = publish_score_set(client, score_set["urn"])
    add_contributor(
        session,
        published["urn"],
        ScoreSetDbModel,
        EXTRA_USER["username"],
        EXTRA_USER["first_name"],
        EXTRA_USER["last_name"],
    )

    private_superseding = create_seq_score_set(
        client, create_experiment(client)["urn"], update={"supersededScoreSetUrn": published["urn"]}
    )

    extra_user_client = client_for(EXTRA_USER)
    experiment2 = create_experiment(extra_user_client)
    payload = {
        **deepcopy(TEST_MINIMAL_SEQ_SCORESET),
        "experimentUrn": experiment2["urn"],
        "supersededScoreSetUrn": published["urn"],
    }
    response = extra_user_client.post("/api/v1/score-sets/", json=payload)

    assert response.status_code == 409
    assert response.json()["detail"] == "This score set has already been superseded."
    assert private_superseding["urn"] not in response.text


def test_search_score_sets_not_affected_by_an_unpublishing_superseding_versions(
    session, data_provider, client, setup_router_db, data_files
):
    """One unpublished superseding versions of the same score set should not reduce search page size.

    Regression test for a bug where the superseding score set filter used a LEFT OUTER JOIN
    (scoresets LEFT JOIN scoresets AS s ON scoresets.id = s.replaces_id). replaces_id has
    uniqueness constraint now.
    """
    num_published = 3
    published_urns = []
    for i in range(num_published):
        experiment = create_experiment(client, {"title": f"Experiment {i}"})
        score_set = create_seq_score_set(client, experiment["urn"], update={"title": f"Score Set {i}"})
        score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")

        with patch.object(arq.ArqRedis, "enqueue_job", return_value=None):
            published = publish_score_set(client, score_set["urn"])
        published_urns.append(published["urn"])

    # Create an unpublished superseding versions for the first score set.
    create_seq_score_set(
        client,
        create_experiment(client, {"title": f"Superseding Experiment {1}"})["urn"],
        update={"title": f"Superseding {1}", "supersededScoreSetUrn": published_urns[0]},
    )

    search_payload = {"limit": 2}
    response = client.post("/api/v1/score-sets/search", json=search_payload)
    assert response.status_code == 200
    assert len(response.json()["scoreSets"]) == 2
    assert response.json()["numScoreSets"] == num_published


########################################################################################################################
# Score set deletion
########################################################################################################################


def test_anonymous_cannot_delete_other_users_private_scoreset(
    owner_client, anonymous_client, session, data_provider, data_files
):
    experiment = create_experiment(owner_client)
    score_set = create_seq_score_set(owner_client, experiment["urn"])
    score_set = mock_worker_variant_insertion(
        owner_client, session, data_provider, score_set, data_files / "scores.csv"
    )

    response = anonymous_client.delete(f"/api/v1/score-sets/{score_set['urn']}")

    assert response.status_code == 401
    assert "Could not validate credentials" in response.json()["detail"]


def test_anonymous_cannot_delete_other_users_published_scoreset(
    owner_client, anonymous_client, session, data_provider, data_files
):
    experiment = create_experiment(owner_client)
    score_set = create_seq_score_set(owner_client, experiment["urn"])
    score_set = mock_worker_variant_insertion(
        owner_client, session, data_provider, score_set, data_files / "scores.csv"
    )

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set = publish_score_set(owner_client, score_set["urn"])
        worker_queue.assert_called_once()

    del_response = anonymous_client.delete(f"/api/v1/score-sets/{published_score_set['urn']}")

    assert del_response.status_code == 401
    del_response_data = del_response.json()
    assert "Could not validate credentials" in del_response_data["detail"]


def test_can_delete_own_private_scoreset(session, data_provider, client, setup_router_db, data_files):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")

    response = client.delete(f"/api/v1/score-sets/{score_set['urn']}")

    assert response.status_code == 200


def test_can_delete_own_private_scoreset_with_mapped_variants(
    session, data_provider, client, setup_router_db, data_files
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")
    variant = session.scalars(
        select(VariantDbModel).join(ScoreSetDbModel).where(ScoreSetDbModel.urn == score_set["urn"])
    ).first()
    variant_ids = [variant.id]
    session.add(
        MappingRecord(
            variant_id=variant.id, score_set_id=variant.score_set_id, assay_level="cdna", mapping_api_version="test.0.0"
        )
    )
    session.add(
        AnnotationStatus(
            annotation_type=AnnotationType.VRS_MAPPING,
            kind="outcome",
            variant_id=variant.id,
            disposition=Disposition.PRESENT,
            reason="mapped",
        )
    )
    session.commit()

    response = client.delete(f"/api/v1/score-sets/{score_set['urn']}")

    assert response.status_code == 200
    assert not session.scalars(select(MappingRecord).where(MappingRecord.variant_id.in_(variant_ids))).first()
    assert not session.scalars(select(AnnotationStatus).where(AnnotationStatus.variant_id.in_(variant_ids))).first()


def test_cannot_delete_own_published_scoreset(session, data_provider, client, setup_router_db, data_files):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set = publish_score_set(client, score_set["urn"])
        worker_queue.assert_called_once()

    del_response = client.delete(f"/api/v1/score-sets/{published_score_set['urn']}")

    assert del_response.status_code == 403
    del_response_data = del_response.json()
    assert (
        f"insufficient permissions on score set with URN '{published_score_set['urn']}'" in del_response_data["detail"]
    )


def test_contributor_can_delete_other_users_private_scoreset(
    session, data_provider, client, setup_router_db, data_files
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")
    change_ownership(session, score_set["urn"], ScoreSetDbModel)
    add_contributor(
        session,
        score_set["urn"],
        ScoreSetDbModel,
        TEST_USER["username"],
        TEST_USER["first_name"],
        TEST_USER["last_name"],
    )

    response = client.delete(f"/api/v1/score-sets/{score_set['urn']}")

    assert response.status_code == 403
    response_data = response.json()
    assert f"insufficient permissions on score set with URN '{score_set['urn']}'" in response_data["detail"]


def test_admin_can_delete_other_users_private_scoreset(owner_client, admin_client, session, data_provider, data_files):
    experiment = create_experiment(owner_client)
    score_set = create_seq_score_set(owner_client, experiment["urn"])
    score_set = mock_worker_variant_insertion(
        owner_client, session, data_provider, score_set, data_files / "scores.csv"
    )

    response = admin_client.delete(f"/api/v1/score-sets/{score_set['urn']}")

    assert response.status_code == 200


def test_admin_can_delete_other_users_published_scoreset(
    owner_client, admin_client, session, data_provider, data_files
):
    experiment = create_experiment(owner_client)
    score_set = create_seq_score_set(owner_client, experiment["urn"])
    score_set = mock_worker_variant_insertion(
        owner_client, session, data_provider, score_set, data_files / "scores.csv"
    )

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set = publish_score_set(owner_client, score_set["urn"])
        worker_queue.assert_called_once()

    del_response = admin_client.delete(f"/api/v1/score-sets/{published_score_set['urn']}")
    assert del_response.status_code == 200


########################################################################################################################
# Adding score sets to experiments
########################################################################################################################


def test_can_add_score_set_to_own_private_experiment(session, client, setup_router_db):
    experiment = create_experiment(client)
    score_set_post_payload = deepcopy(TEST_MINIMAL_SEQ_SCORESET)
    score_set_post_payload["experimentUrn"] = experiment["urn"]
    response = client.post("/api/v1/score-sets/", json=score_set_post_payload)
    assert response.status_code == 200


def test_cannot_add_score_set_to_others_private_experiment(session, client, setup_router_db):
    experiment = create_experiment(client)
    experiment_urn = experiment["urn"]
    change_ownership(session, experiment_urn, ExperimentDbModel)
    score_set_post_payload = deepcopy(TEST_MINIMAL_SEQ_SCORESET)
    score_set_post_payload["experimentUrn"] = experiment_urn
    response = client.post("/api/v1/score-sets/", json=score_set_post_payload)
    assert response.status_code == 404
    response_data = response.json()
    assert f"experiment with URN '{experiment_urn}' not found" in response_data["detail"]


def test_can_add_score_set_to_own_public_experiment(session, data_provider, client, setup_router_db, data_files):
    experiment = create_experiment(client)
    score_set_1 = create_seq_score_set(client, experiment["urn"])
    score_set_1 = mock_worker_variant_insertion(client, session, data_provider, score_set_1, data_files / "scores.csv")

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set_1 = publish_score_set(client, score_set_1["urn"])
        worker_queue.assert_called_once()

    score_set_2 = deepcopy(TEST_MINIMAL_SEQ_SCORESET)
    score_set_2["experimentUrn"] = published_score_set_1["experiment"]["urn"]
    response = client.post("/api/v1/score-sets/", json=score_set_2)
    assert response.status_code == 200


def test_can_add_score_set_to_others_public_experiment(session, data_provider, client, setup_router_db, data_files):
    experiment = create_experiment(client)
    score_set_1 = create_seq_score_set(client, experiment["urn"])
    score_set_1 = mock_worker_variant_insertion(client, session, data_provider, score_set_1, data_files / "scores.csv")

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set = publish_score_set(client, score_set_1["urn"])
        worker_queue.assert_called_once()

    published_experiment_urn = published_score_set["experiment"]["urn"]
    change_ownership(session, published_experiment_urn, ExperimentDbModel)
    score_set_2 = deepcopy(TEST_MINIMAL_SEQ_SCORESET)
    score_set_2["experimentUrn"] = published_experiment_urn
    response = client.post("/api/v1/score-sets/", json=score_set_2)
    assert response.status_code == 200


def test_contributor_can_add_score_set_to_others_private_experiment(session, client, setup_router_db):
    experiment = create_experiment(client)
    change_ownership(session, experiment["urn"], ExperimentDbModel)
    add_contributor(
        session,
        experiment["urn"],
        ExperimentDbModel,
        TEST_USER["username"],
        TEST_USER["first_name"],
        TEST_USER["last_name"],
    )
    score_set_post_payload = deepcopy(TEST_MINIMAL_SEQ_SCORESET)
    score_set_post_payload["experimentUrn"] = experiment["urn"]
    response = client.post("/api/v1/score-sets/", json=score_set_post_payload)
    assert response.status_code == 200


def test_contributor_can_add_score_set_to_others_public_experiment(
    session, data_provider, client, setup_router_db, data_files
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set = publish_score_set(client, score_set["urn"])
        worker_queue.assert_called_once()

    published_experiment_urn = published_score_set["experiment"]["urn"]
    change_ownership(session, published_experiment_urn, ExperimentDbModel)
    add_contributor(
        session,
        published_experiment_urn,
        ExperimentDbModel,
        TEST_USER["username"],
        TEST_USER["first_name"],
        TEST_USER["last_name"],
    )
    score_set_post_payload = deepcopy(TEST_MINIMAL_SEQ_SCORESET)
    score_set_post_payload["experimentUrn"] = published_experiment_urn
    response = client.post("/api/v1/score-sets/", json=score_set_post_payload)
    assert response.status_code == 200


def test_cannot_create_score_set_with_inactive_license(session, client, setup_router_db):
    experiment = create_experiment(client)
    score_set_post_payload = deepcopy(TEST_MINIMAL_SEQ_SCORESET)
    score_set_post_payload["experimentUrn"] = experiment["urn"]
    score_set_post_payload["licenseId"] = TEST_INACTIVE_LICENSE["id"]
    response = client.post("/api/v1/score-sets/", json=score_set_post_payload)
    assert response.status_code == 409


def test_create_score_set_taxonomy_unknown_to_ncbi_returns_404(client, setup_router_db, ncbi_taxonomy_not_found):
    experiment = create_experiment(client)
    score_set_post_payload = deepcopy(TEST_MINIMAL_SEQ_SCORESET)
    score_set_post_payload["experimentUrn"] = experiment["urn"]
    score_set_post_payload["targetGenes"][0]["targetSequence"]["taxonomy"]["code"] = 999999999
    response = client.post("/api/v1/score-sets/", json=score_set_post_payload)
    assert response.status_code == 404
    assert response.json()["detail"] == "Taxonomy with search 999999999 not found in NCBI"


def test_update_score_set_taxonomy_unknown_to_ncbi_returns_404(client, setup_router_db, ncbi_taxonomy_not_found):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set_update_payload = deepcopy(TEST_MINIMAL_SEQ_SCORESET)
    score_set_update_payload["targetGenes"][0]["targetSequence"]["taxonomy"]["code"] = 999999999
    response = client.put(f"/api/v1/score-sets/{score_set['urn']}", json=score_set_update_payload)
    assert response.status_code == 404
    assert response.json()["detail"] == "Taxonomy with search 999999999 not found in NCBI"


def test_cannot_modify_score_set_to_inactive_license(session, client, setup_router_db):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set_post_payload = score_set.copy()
    score_set_post_payload.update({"licenseId": TEST_INACTIVE_LICENSE["id"], "urn": score_set["urn"]})
    response = client.put(f"/api/v1/score-sets/{score_set['urn']}", json=score_set_post_payload)
    assert response.status_code == 409


def test_can_modify_metadata_for_score_set_with_inactive_license(session, client, setup_router_db):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    change_to_inactive_license(session, score_set["urn"])
    score_set_post_payload = score_set.copy()
    score_set_post_payload.update({"title": "Update title", "urn": score_set["urn"]})
    response = client.put(f"/api/v1/score-sets/{score_set['urn']}", json=score_set_post_payload)
    assert response.status_code == 200
    response_data = response.json()
    assert ("title", response_data["title"]) == ("title", "Update title")


########################################################################################################################
# Supersede score set
########################################################################################################################


def test_create_superseding_score_set(session, data_provider, client, setup_router_db, data_files):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set = publish_score_set(client, score_set["urn"])
        worker_queue.assert_called_once()

    score_set_post_payload = deepcopy(TEST_MINIMAL_SEQ_SCORESET)
    score_set_post_payload["experimentUrn"] = published_score_set["experiment"]["urn"]
    score_set_post_payload["supersededScoreSetUrn"] = published_score_set["urn"]
    superseding_score_set_response = client.post("/api/v1/score-sets/", json=score_set_post_payload)
    assert superseding_score_set_response.status_code == 200


def test_can_view_unpublished_superseding_score_set(session, data_provider, client, setup_router_db, data_files):
    experiment = create_experiment(client)
    unpublished_score_set = create_seq_score_set(client, experiment["urn"])
    unpublished_score_set = mock_worker_variant_insertion(
        client, session, data_provider, unpublished_score_set, data_files / "scores.csv"
    )

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set = publish_score_set(client, unpublished_score_set["urn"])
        worker_queue.assert_called_once()

    score_set_post_payload = deepcopy(TEST_MINIMAL_SEQ_SCORESET)
    score_set_post_payload["experimentUrn"] = published_score_set["experiment"]["urn"]
    score_set_post_payload["supersededScoreSetUrn"] = published_score_set["urn"]
    superseding_score_set_response = client.post("/api/v1/score-sets/", json=score_set_post_payload)
    assert superseding_score_set_response.status_code == 200
    superseding_score_set = superseding_score_set_response.json()
    score_set_response = client.get(f"/api/v1/score-sets/{published_score_set['urn']}")
    score_set = score_set_response.json()
    assert score_set_response.status_code == 200
    assert score_set["urn"] == superseding_score_set["supersededScoreSet"]["urn"]
    assert score_set["supersedingScoreSet"]["urn"] == superseding_score_set["urn"]


def test_cannot_view_others_unpublished_superseding_score_set(
    session, data_provider, client, setup_router_db, data_files
):
    experiment = create_experiment(client)
    unpublished_score_set = create_seq_score_set(client, experiment["urn"])
    unpublished_score_set = mock_worker_variant_insertion(
        client, session, data_provider, unpublished_score_set, data_files / "scores.csv"
    )
    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set = publish_score_set(client, unpublished_score_set["urn"])
        worker_queue.assert_called_once()

    score_set_post_payload = deepcopy(TEST_MINIMAL_SEQ_SCORESET)
    score_set_post_payload["experimentUrn"] = published_score_set["experiment"]["urn"]
    score_set_post_payload["supersededScoreSetUrn"] = published_score_set["urn"]
    superseding_score_set_response = client.post("/api/v1/score-sets/", json=score_set_post_payload)
    assert superseding_score_set_response.status_code == 200
    superseding_score_set = superseding_score_set_response.json()
    change_ownership(session, superseding_score_set["urn"], ScoreSetDbModel)
    score_set_response = client.get(f"/api/v1/score-sets/{published_score_set['urn']}")
    score_set = score_set_response.json()
    assert score_set_response.status_code == 200
    assert score_set["urn"] == superseding_score_set["supersededScoreSet"]["urn"]
    # Other users can't view the unpublished superseding score set.
    assert "supersedingScoreSet" not in score_set


def test_can_view_others_published_superseding_score_set(session, data_provider, client, setup_router_db, data_files):
    experiment = create_experiment(client)
    unpublished_score_set = create_seq_score_set(client, experiment["urn"])
    unpublished_score_set = mock_worker_variant_insertion(
        client, session, data_provider, unpublished_score_set, data_files / "scores.csv"
    )

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set = publish_score_set(client, unpublished_score_set["urn"])
        worker_queue.assert_called_once()

    superseding_score_set = create_seq_score_set(
        client, published_score_set["experiment"]["urn"], update={"supersededScoreSetUrn": published_score_set["urn"]}
    )
    superseding_score_set = mock_worker_variant_insertion(
        client, session, data_provider, superseding_score_set, data_files / "scores.csv"
    )
    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_superseding_score_set = publish_score_set(client, superseding_score_set["urn"])
        worker_queue.assert_called_once()

    change_ownership(session, published_superseding_score_set["urn"], ScoreSetDbModel)

    score_set_response = client.get(f"/api/v1/score-sets/{published_score_set['urn']}")
    assert score_set_response.status_code == 200
    score_set = score_set_response.json()
    assert score_set["urn"] == published_superseding_score_set["supersededScoreSet"]["urn"]
    # Other users can view published superseding score set.
    assert score_set["supersedingScoreSet"]["urn"] == published_superseding_score_set["urn"]


# The superseding score set is unpublished so the newest version to its owner is the unpublished one.
def test_show_correct_score_set_version_with_superseded_score_set_to_its_owner(
    session, data_provider, client, setup_router_db, data_files
):
    experiment = create_experiment(client)
    unpublished_score_set = create_seq_score_set(client, experiment["urn"])
    unpublished_score_set = mock_worker_variant_insertion(
        client, session, data_provider, unpublished_score_set, data_files / "scores.csv"
    )
    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set = publish_score_set(client, unpublished_score_set["urn"])
        worker_queue.assert_called_once()

    score_set_post_payload = deepcopy(TEST_MINIMAL_SEQ_SCORESET)
    score_set_post_payload["experimentUrn"] = published_score_set["experiment"]["urn"]
    score_set_post_payload["supersededScoreSetUrn"] = published_score_set["urn"]
    superseding_score_set_response = client.post("/api/v1/score-sets/", json=score_set_post_payload)
    assert superseding_score_set_response.status_code == 200
    superseding_score_set = superseding_score_set_response.json()
    score_set_response = client.get(f"/api/v1/score-sets/{superseding_score_set['urn']}")
    score_set = score_set_response.json()
    assert score_set_response.status_code == 200
    assert score_set["urn"] == superseding_score_set["urn"]


########################################################################################################################
# Score set upload files
########################################################################################################################


# Not sure why scores_non_utf8_encoded.csv file has a wrong encoding problem, but it's good for this test.
def test_upload_a_non_utf8_file(session, client, setup_router_db, data_files):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    scores_csv_path = data_files / "scores_non_utf8_encoded.csv"
    with open(scores_csv_path, "rb") as scores_file:
        response = client.post(
            f"/api/v1/score-sets/{score_set['urn']}/variants/data",
            files={"scores_file": (scores_csv_path.name, scores_file, "text/csv")},
        )
    assert response.status_code == 422
    response_data = response.json()
    assert (
        "Error decoding file: 'utf-8' codec can't decode byte 0xdd in position 10: invalid continuation byte. "
        "Ensure the file has correct values." in response_data["detail"]
    )


def test_upload_a_malformed_scores_csv_file(session, client, setup_router_db, data_files):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    scores_csv_path = data_files / "scores.csv"
    with (
        open(scores_csv_path, "rb") as scores_file,
        patch(
            "mavedb.routers.score_sets.csv_data_to_df",
            side_effect=pd.errors.ParserError("Error tokenizing data. C error: Expected 1 fields in line 17, saw 4"),
        ),
    ):
        response = client.post(
            f"/api/v1/score-sets/{score_set['urn']}/variants/data",
            files={"scores_file": (scores_csv_path.name, scores_file, "text/csv")},
        )
    assert response.status_code == 422
    response_data = response.json()
    assert "Error parsing scores file:" in response_data["detail"]
    assert "Ensure the file is a valid CSV." in response_data["detail"]


def test_upload_a_malformed_counts_csv_file(session, client, setup_router_db, data_files):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    scores_csv_path = data_files / "scores.csv"
    counts_csv_path = data_files / "scores.csv"
    with (
        open(scores_csv_path, "rb") as scores_file,
        open(counts_csv_path, "rb") as counts_file,
        patch(
            "mavedb.routers.score_sets.csv_data_to_df",
            side_effect=[
                pd.read_csv(scores_csv_path),
                pd.errors.ParserError("Error tokenizing data. C error: Expected 1 fields in line 17, saw 4"),
            ],
        ),
    ):
        response = client.post(
            f"/api/v1/score-sets/{score_set['urn']}/variants/data",
            files={
                "scores_file": (scores_csv_path.name, scores_file, "text/csv"),
                "counts_file": (counts_csv_path.name, counts_file, "text/csv"),
            },
        )
    assert response.status_code == 422
    response_data = response.json()
    assert "Error parsing counts file:" in response_data["detail"]
    assert "Ensure the file is a valid CSV." in response_data["detail"]


########################################################################################################################
# Score set download files
########################################################################################################################


@pytest.mark.parametrize(
    "mapped_variant,has_hgvs_g,has_hgvs_p",
    [
        (None, False, False),
        (TEST_MAPPED_VARIANT_WITH_HGVS_G_EXPRESSION, True, False),
        (TEST_MAPPED_VARIANT_WITH_HGVS_P_EXPRESSION, False, True),
    ],
    ids=["without_post_mapped_vrs", "with_post_mapped_hgvs_g", "with_post_mapped_hgvs_p"],
)
def test_download_variants_data_file(
    session, data_provider, client, setup_router_db, data_files, mapped_variant, has_hgvs_g, has_hgvs_p
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")
    if mapped_variant is not None:
        if has_hgvs_g:
            seed_csv_substrate(
                session,
                score_set,
                assay_level="genomic",
                hgvs_g=mapped_variant["hgvs_g"],
                hgvs_c=mapped_variant["hgvs_c"],
                hgvs_p=mapped_variant["hgvs_p"],
            )
        elif has_hgvs_p:
            seed_csv_substrate(session, score_set, assay_level="protein", hgvs_p=mapped_variant["hgvs_p"])

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set = publish_score_set(client, score_set["urn"])
        worker_queue.assert_called_once()

    download_scores_csv_response = client.get(
        f"/api/v1/score-sets/{published_score_set['urn']}/variants/data?drop_unused_hgvs_columns=true&namespaces=scores&namespaces=mavedb"
    )
    assert download_scores_csv_response.status_code == 200
    download_scores_csv = download_scores_csv_response.text

    reader = csv.DictReader(StringIO(download_scores_csv))
    assert sorted(reader.fieldnames) == sorted(
        [
            "accession",
            "hgvs_nt",
            "hgvs_pro",
            "mavedb.post_mapped_hgvs_g",
            "mavedb.post_mapped_hgvs_p",
            "mavedb.post_mapped_hgvs_c",
            "mavedb.post_mapped_hgvs_at_assay_level",
            "mavedb.post_mapped_vrs_id",
            "scores.score",
        ]
    )
    rows = list(reader)
    # seed_csv_substrate gives each variant its own allele, so each row's HGVS is the seeded one shifted by
    # the row's position (the first row is unshifted).
    for index, row in enumerate(rows):
        if has_hgvs_g:
            assert row["mavedb.post_mapped_hgvs_g"] == shift_hgvs_position(mapped_variant["hgvs_g"], index)
            assert row["mavedb.post_mapped_hgvs_c"] == shift_hgvs_position(mapped_variant["hgvs_c"], index)
            assert row["mavedb.post_mapped_hgvs_p"] == shift_hgvs_position(mapped_variant["hgvs_p"], index)
            assert row["mavedb.post_mapped_hgvs_at_assay_level"] == shift_hgvs_position(
                mapped_variant["hgvs_assay_level"], index
            )
        elif has_hgvs_p:
            assert row["mavedb.post_mapped_hgvs_g"] == "NA"
            assert row["mavedb.post_mapped_hgvs_c"] == "NA"
            assert row["mavedb.post_mapped_hgvs_p"] == shift_hgvs_position(mapped_variant["hgvs_p"], index)
            assert row["mavedb.post_mapped_hgvs_at_assay_level"] == shift_hgvs_position(
                mapped_variant["hgvs_assay_level"], index
            )
        else:
            assert row["mavedb.post_mapped_hgvs_g"] == "NA"
            assert row["mavedb.post_mapped_hgvs_c"] == "NA"
            assert row["mavedb.post_mapped_hgvs_p"] == "NA"
            assert row["mavedb.post_mapped_hgvs_at_assay_level"] == "NA"


@pytest.mark.parametrize(
    "namespaces", ["namespaces=scores", "namespaces=scores&namespaces=mavedb"], ids=["scores", "with_mappings"]
)
@pytest.mark.parametrize(
    "start,limit",
    [(1, 1), (1, None), (None, 2), (2, 5), (0, 2)],
    ids=["middle_page", "start_only", "limit_only", "limit_past_end", "zero_start"],
)
def test_download_variants_data_file_paged_matches_the_full_download(
    session, data_provider, client, setup_router_db, data_files, namespaces, start, limit
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")
    seed_csv_substrate(
        session,
        score_set,
        assay_level="genomic",
        hgvs_g=TEST_MAPPED_VARIANT_WITH_HGVS_G_EXPRESSION["hgvs_g"],
        hgvs_c=TEST_MAPPED_VARIANT_WITH_HGVS_G_EXPRESSION["hgvs_c"],
        hgvs_p=TEST_MAPPED_VARIANT_WITH_HGVS_G_EXPRESSION["hgvs_p"],
    )

    url = f"/api/v1/score-sets/{score_set['urn']}/variants/data?{namespaces}"
    full_response = client.get(url)
    page_params = "".join(
        f"&{name}={value}" for name, value in (("start", start), ("limit", limit)) if value is not None
    )
    paged_response = client.get(url + page_params)

    assert full_response.status_code == 200
    assert paged_response.status_code == 200
    header, *full_rows = full_response.text.splitlines()
    paged_header, *paged_rows = paged_response.text.splitlines()
    first = start or 0
    assert paged_header == header
    assert paged_rows == full_rows[first : first + limit if limit is not None else None]


# Test file doesn't have hgvs_splice so its values are all NA.
def test_download_scores_file(session, data_provider, client, setup_router_db, data_files):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set = publish_score_set(client, score_set["urn"])
        worker_queue.assert_called_once()

    download_scores_csv_response = client.get(
        f"/api/v1/score-sets/{published_score_set['urn']}/scores?drop_unused_hgvs_columns=true"
    )
    assert download_scores_csv_response.status_code == 200
    download_scores_csv = download_scores_csv_response.text
    csv_header = download_scores_csv.split("\n")[0]
    columns = csv_header.split(",")
    assert "hgvs_nt" in columns
    assert "hgvs_pro" in columns
    assert "hgvs_splice" not in columns


def test_download_counts_file(session, data_provider, client, setup_router_db, data_files):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set = mock_worker_variant_insertion(
        client, session, data_provider, score_set, data_files / "scores.csv", data_files / "counts.csv"
    )
    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set = publish_score_set(client, score_set["urn"])
        worker_queue.assert_called_once()

    download_counts_csv_response = client.get(
        f"/api/v1/score-sets/{published_score_set['urn']}/counts?drop_unused_hgvs_columns=true"
    )
    assert download_counts_csv_response.status_code == 200
    download_counts_csv = download_counts_csv_response.text
    csv_header = download_counts_csv.split("\n")[0]
    columns = csv_header.split(",")
    assert "hgvs_nt" in columns
    assert "hgvs_pro" in columns
    assert "hgvs_splice" not in columns


@pytest.mark.parametrize("path", ["scores", "counts", "variants/data"])
def test_csv_routes_raise_the_statement_timeout(session, data_provider, client, setup_router_db, data_files, path):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set = mock_worker_variant_insertion(
        client, session, data_provider, score_set, data_files / "scores.csv", data_files / "counts.csv"
    )
    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None):
        published_score_set = publish_score_set(client, score_set["urn"])

    with patch("mavedb.routers.score_sets.allow_long_statements") as allow_long_statements:
        response = client.get(f"/api/v1/score-sets/{published_score_set['urn']}/{path}")

    assert response.status_code == 200
    allow_long_statements.assert_called_once()


def test_publish_score_set_raises_the_statement_timeout(session, data_provider, client, setup_router_db, data_files):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")

    with (
        patch.object(arq.ArqRedis, "enqueue_job", return_value=None),
        patch("mavedb.routers.score_sets.allow_long_statements") as allow_long_statements,
    ):
        publish_score_set(client, score_set["urn"])

    allow_long_statements.assert_called_once_with(ANY, PUBLISH_STATEMENT_TIMEOUT_SECONDS)


@pytest.mark.parametrize("path", ["scores", "counts", "variants/data"])
def test_csv_routes_refuse_large_builds_when_every_slot_is_held(
    session, data_provider, client, setup_router_db, data_files, monkeypatch, path
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set = mock_worker_variant_insertion(
        client, session, data_provider, score_set, data_files / "scores.csv", data_files / "counts.csv"
    )
    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None):
        published_score_set = publish_score_set(client, score_set["urn"])

    held = threading.BoundedSemaphore(1)
    held.acquire()
    monkeypatch.setattr(build_limiter, "_slots", held)
    monkeypatch.setattr(build_limiter, "CSV_BUILD_MIN_ROWS", 1)
    monkeypatch.setattr(build_limiter, "CSV_BUILD_WAIT_SECONDS", 0.01)

    refused = client.get(f"/api/v1/score-sets/{published_score_set['urn']}/{path}")

    assert refused.status_code == 503
    assert refused.headers["retry-after"] == str(build_limiter.RETRY_AFTER_SECONDS)
    # A limit under the threshold is never refused, which keeps the score set page's previews working.
    monkeypatch.setattr(build_limiter, "CSV_BUILD_MIN_ROWS", 2)
    preview = client.get(f"/api/v1/score-sets/{published_score_set['urn']}/{path}?limit=1")
    assert preview.status_code == 200


# Deprecated query-parameter aliases. Galaxy and other external tooling call these endpoints, so the old
# names keep working for a release rather than being silently ignored.
def test_deprecated_drop_na_columns_still_drops_unused_hgvs_columns(
    session, data_provider, client, setup_router_db, data_files
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")
    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None):
        published_score_set = publish_score_set(client, score_set["urn"])

    for path in ("variants/data?namespaces=scores&", "scores?", "counts?"):
        response = client.get(f"/api/v1/score-sets/{published_score_set['urn']}/{path}drop_na_columns=true")

        assert response.status_code == 200, path
        columns = response.text.split("\n")[0].split(",")
        assert "hgvs_splice" not in columns, path


def test_deprecated_include_post_mapped_hgvs_adds_the_mavedb_namespace(
    session, data_provider, client, setup_router_db, data_files
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")
    seed_csv_substrate(
        session,
        score_set,
        assay_level="genomic",
        hgvs_g=TEST_MAPPED_VARIANT_WITH_HGVS_G_EXPRESSION["hgvs_g"],
    )
    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None):
        published_score_set = publish_score_set(client, score_set["urn"])

    response = client.get(
        f"/api/v1/score-sets/{published_score_set['urn']}/variants/data?namespaces=scores&include_post_mapped_hgvs=true"
    )

    assert response.status_code == 200
    columns = response.text.split("\n")[0].split(",")
    # Additive, as the flag always was: the requested namespace survives alongside it.
    assert "scores.score" in columns
    assert "mavedb.post_mapped_hgvs_g" in columns


def test_deprecated_include_custom_columns_adds_the_scores_custom_namespace(
    session, data_provider, client, setup_router_db, data_files
):
    """The flag now appends a namespace, and its columns keep the `scores.` prefix they always had."""
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")
    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None):
        published_score_set = publish_score_set(client, score_set["urn"])

    with_flag = client.get(
        f"/api/v1/score-sets/{published_score_set['urn']}/variants/data?namespaces=scores&include_custom_columns=true"
    )
    with_namespace = client.get(
        f"/api/v1/score-sets/{published_score_set['urn']}/variants/data?namespaces=scores&namespaces=scores_custom"
    )

    assert with_flag.status_code == 200
    assert with_namespace.status_code == 200
    assert with_flag.text.split("\n")[0] == with_namespace.text.split("\n")[0]
    assert with_flag.headers["Deprecation"] == "true"
    assert "include_custom_columns is deprecated" in with_flag.headers["Warning"]
    # No column is emitted under a `scores_custom.` prefix; the namespace is a request token only.
    assert "scores_custom." not in with_flag.text


def test_current_parameter_name_wins_over_its_deprecated_spelling(
    session, data_provider, client, setup_router_db, data_files
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")
    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None):
        published_score_set = publish_score_set(client, score_set["urn"])

    response = client.get(
        f"/api/v1/score-sets/{published_score_set['urn']}/scores?drop_unused_hgvs_columns=false&drop_na_columns=true"
    )

    assert response.status_code == 200
    assert "hgvs_splice" in response.text.split("\n")[0].split(",")


def test_deprecated_request_answers_with_deprecation_headers(
    session, data_provider, client, setup_router_db, data_files
):
    """The consumers here are scripts, not people reading our logs, so the response has to say so."""
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")
    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None):
        published_score_set = publish_score_set(client, score_set["urn"])

    response = client.get(
        f"/api/v1/score-sets/{published_score_set['urn']}/variants/data"
        "?namespaces=scores&drop_na_columns=true&include_post_mapped_hgvs=true"
    )

    assert response.status_code == 200
    assert response.headers["deprecation"] == "true"
    warning = response.headers["warning"]
    assert "drop_na_columns is deprecated, use drop_unused_hgvs_columns" in warning
    assert "include_post_mapped_hgvs is deprecated, use namespaces=mavedb" in warning


def test_current_request_carries_no_deprecation_headers(session, data_provider, client, setup_router_db, data_files):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")
    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None):
        published_score_set = publish_score_set(client, score_set["urn"])

    response = client.get(
        f"/api/v1/score-sets/{published_score_set['urn']}/variants/data?namespaces=scores&drop_unused_hgvs_columns=true"
    )

    assert response.status_code == 200
    assert "deprecation" not in response.headers
    assert "warning" not in response.headers


def test_deprecated_parameters_are_marked_deprecated_in_the_openapi_schema(client):
    """Anyone reading the docs or generating a client should see the deprecation without sending a request."""
    schema = client.app.openapi()

    def parameter(path: str, name: str):
        return next(p for p in schema["paths"][path]["get"]["parameters"] if p["name"] == name)

    for path, name in (
        ("/api/v1/score-sets/{urn}/variants/data", "drop_na_columns"),
        ("/api/v1/score-sets/{urn}/variants/data", "include_post_mapped_hgvs"),
        ("/api/v1/score-sets/{urn}/scores", "drop_na_columns"),
        ("/api/v1/score-sets/{urn}/counts", "drop_na_columns"),
    ):
        assert parameter(path, name)["deprecated"] is True, f"{name} on {path}"
        assert "deprecated" in parameter(path, name)["description"].lower(), f"{name} on {path}"


# Namespace variant CSV export tests.
def test_download_scores_file_in_variant_data_path(session, data_provider, client, setup_router_db, data_files):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set = mock_worker_variant_insertion(
        client, session, data_provider, score_set, data_files / "scores.csv", data_files / "counts.csv"
    )
    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set = publish_score_set(client, score_set["urn"])
        worker_queue.assert_called_once()

    download_scores_csv_response = client.get(
        f"/api/v1/score-sets/{published_score_set['urn']}/variants/data?namespaces=scores&drop_unused_hgvs_columns=true"
    )
    assert download_scores_csv_response.status_code == 200
    download_scores_csv = download_scores_csv_response.text
    reader = csv.reader(StringIO(download_scores_csv))
    columns = next(reader)
    assert "hgvs_nt" in columns
    assert "hgvs_pro" in columns
    assert "hgvs_splice" not in columns
    assert "scores.score" in columns


def test_download_counts_file_in_variant_data_path(session, data_provider, client, setup_router_db, data_files):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set = mock_worker_variant_insertion(
        client, session, data_provider, score_set, data_files / "scores.csv", data_files / "counts.csv"
    )
    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set = publish_score_set(client, score_set["urn"])
        worker_queue.assert_called_once()

    download_counts_csv_response = client.get(
        f"/api/v1/score-sets/{published_score_set['urn']}/variants/data?namespaces=counts&include_custom_columns=true&drop_unused_hgvs_columns=true"
    )
    assert download_counts_csv_response.status_code == 200
    download_counts_csv = download_counts_csv_response.text
    reader = csv.reader(StringIO(download_counts_csv))
    columns = next(reader)
    assert "hgvs_nt" in columns
    assert "hgvs_pro" in columns
    assert "hgvs_splice" not in columns
    assert "counts.c_0" in columns
    assert "counts.c_1" in columns


def test_download_scores_and_counts_file(session, data_provider, client, setup_router_db, data_files):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set = mock_worker_variant_insertion(
        client, session, data_provider, score_set, data_files / "scores.csv", data_files / "counts.csv"
    )
    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set = publish_score_set(client, score_set["urn"])
        worker_queue.assert_called_once()

    download_scores_and_counts_csv_response = client.get(
        f"/api/v1/score-sets/{published_score_set['urn']}/variants/data?namespaces=counts&namespaces=scores&include_custom_columns=true&drop_unused_hgvs_columns=true"
    )
    assert download_scores_and_counts_csv_response.status_code == 200
    download_scores_and_counts_csv = download_scores_and_counts_csv_response.text
    reader = csv.DictReader(StringIO(download_scores_and_counts_csv))
    assert sorted(reader.fieldnames) == sorted(
        [
            "accession",
            "hgvs_nt",
            "hgvs_pro",
            "scores.score",
            "scores.s_0",
            "scores.s_1",
            "counts.c_0",
            "counts.c_1",
        ]
    )


@pytest.mark.parametrize(
    "mapped_variant,has_hgvs_g,has_hgvs_p",
    [
        (None, False, False),
        (TEST_MAPPED_VARIANT_WITH_HGVS_G_EXPRESSION, True, False),
        (TEST_MAPPED_VARIANT_WITH_HGVS_P_EXPRESSION, False, True),
    ],
    ids=["without_post_mapped_vrs", "with_post_mapped_hgvs_g", "with_post_mapped_hgvs_p"],
)
def test_download_scores_counts_and_post_mapped_variants_file(
    session, data_provider, client, setup_router_db, data_files, mapped_variant, has_hgvs_g, has_hgvs_p
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set = mock_worker_variant_insertion(
        client, session, data_provider, score_set, data_files / "scores.csv", data_files / "counts.csv"
    )
    if mapped_variant is not None:
        if has_hgvs_g:
            seed_csv_substrate(
                session,
                score_set,
                assay_level="genomic",
                hgvs_g=mapped_variant["hgvs_g"],
                hgvs_c=mapped_variant["hgvs_c"],
                hgvs_p=mapped_variant["hgvs_p"],
            )
        elif has_hgvs_p:
            seed_csv_substrate(session, score_set, assay_level="protein", hgvs_p=mapped_variant["hgvs_p"])

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set = publish_score_set(client, score_set["urn"])
        worker_queue.assert_called_once()

    download_multiple_data_csv_response = client.get(
        f"/api/v1/score-sets/{published_score_set['urn']}/variants/data?namespaces=scores&namespaces=counts&namespaces=mavedb&include_custom_columns=true&drop_unused_hgvs_columns=true"
    )
    assert download_multiple_data_csv_response.status_code == 200
    download_multiple_data_csv = download_multiple_data_csv_response.text
    reader = csv.DictReader(StringIO(download_multiple_data_csv))
    assert sorted(reader.fieldnames) == sorted(
        [
            "accession",
            "hgvs_nt",
            "hgvs_pro",
            "mavedb.post_mapped_hgvs_c",
            "mavedb.post_mapped_hgvs_g",
            "mavedb.post_mapped_hgvs_p",
            "mavedb.post_mapped_hgvs_at_assay_level",
            "mavedb.post_mapped_vrs_id",
            "scores.score",
            "scores.s_0",
            "scores.s_1",
            "counts.c_0",
            "counts.c_1",
        ]
    )


# Additional namespace export tests: VEP, ClinGen, gnomAD
def test_download_vep_file_in_variant_data_path(session, data_provider, client, setup_router_db, data_files):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set = mock_worker_variant_insertion(
        client, session, data_provider, score_set, data_files / "scores.csv", data_files / "counts.csv"
    )
    # Seed mapped alleles with a VEP consequence on the authoritative allele.
    seed_csv_substrate(
        session,
        score_set,
        assay_level="genomic",
        hgvs_g=TEST_MAPPED_VARIANT_WITH_HGVS_G_EXPRESSION["hgvs_g"],
        vep_consequence="missense_variant",
    )

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set = publish_score_set(client, score_set["urn"])
        worker_queue.assert_called_once()

    response = client.get(
        f"/api/v1/score-sets/{published_score_set['urn']}/variants/data?namespaces=vep&drop_unused_hgvs_columns=true"
    )
    assert response.status_code == 200
    reader = csv.DictReader(StringIO(response.text))
    assert "vep.vep_functional_consequence" in reader.fieldnames
    # At least one row should contain the test consequence value
    rows = list(reader)
    assert any(row.get("vep.vep_functional_consequence") == "missense_variant" for row in rows)


def test_download_clingen_file_in_variant_data_path(session, data_provider, client, setup_router_db, data_files):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set = mock_worker_variant_insertion(
        client, session, data_provider, score_set, data_files / "scores.csv", data_files / "counts.csv"
    )
    # Seed mapped alleles, with a ClinGen id on only the first variant's authoritative allele.
    seed_csv_substrate(
        session,
        score_set,
        assay_level="genomic",
        hgvs_g=TEST_MAPPED_VARIANT_WITH_HGVS_G_EXPRESSION["hgvs_g"],
        clingen_allele_id=VALID_CLINGEN_CA_ID,
        annotate="first",
    )

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set = publish_score_set(client, score_set["urn"])
        worker_queue.assert_called_once()

    response = client.get(
        f"/api/v1/score-sets/{published_score_set['urn']}/variants/data?namespaces=clingen&drop_unused_hgvs_columns=true"
    )
    assert response.status_code == 200
    reader = csv.DictReader(StringIO(response.text))
    assert "clingen.clingen_allele_id" in reader.fieldnames
    rows = list(reader)
    assert rows[0].get("clingen.clingen_allele_id") == VALID_CLINGEN_CA_ID


def test_download_gnomad_file_in_variant_data_path(session, data_provider, client, setup_router_db, data_files):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")

    # The CSV gnomAD column reflects the served release (v4.1); seed one and link it to the first variant's
    # authoritative allele.
    gnomad_variant = GnomADVariantDbModel(
        db_name="gnomAD",
        db_identifier="10-1-A-G",
        db_version="v4.1",
        allele_count=3,
        allele_number=1613510,
        allele_frequency=3 / 1613510,
        faf95_max=6.8e-07,
        faf95_max_ancestry="nfe",
    )
    session.add(gnomad_variant)
    session.commit()
    seed_csv_substrate(
        session,
        score_set,
        assay_level="genomic",
        hgvs_g=TEST_MAPPED_VARIANT_WITH_HGVS_G_EXPRESSION["hgvs_g"],
        gnomad_variant_ids=[gnomad_variant.id],
        annotate="first",
    )

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set = publish_score_set(client, score_set["urn"])
        worker_queue.assert_called_once()

    response = client.get(
        f"/api/v1/score-sets/{published_score_set['urn']}/variants/data?namespaces=gnomad&drop_unused_hgvs_columns=true"
    )
    assert response.status_code == 200
    reader = csv.DictReader(StringIO(response.text))
    assert "gnomad.gnomad_af" in reader.fieldnames
    rows = list(reader)
    assert rows[0]["gnomad.gnomad_af"] == str(3 / 1613510)
    assert all(row["gnomad.gnomad_af"] == "NA" for row in rows[1:])


def test_download_gnomad_file_serves_variants_linked_to_another_release(
    session, data_provider, client, setup_router_db, data_files
):
    """A variant whose live gnomAD link is to an older release is served, labeled with that release.

    Two properties at once. The row must survive regardless of gnomAD linkage — the join's ON clause is
    what preserves it, and the same predicate in a WHERE silently drops the variant. And the frequency
    itself is read off the live link rather than filtered to the release the deployment currently serves:
    ingestion only visits alleles a release covers, so alleles sitting at an older release are the steady
    state, and filtering them out made their frequencies permanently NA.
    """
    experiment = create_experiment(client)
    score_set = create_seq_score_set_with_variants(
        client, session, data_provider, experiment["urn"], data_files / "scores.csv"
    )
    # Deliberately not the release the deployment serves (v4.1): this is an allele a newer release did
    # not cover, so its earlier link is still the live one.
    gnomad_variant = GnomADVariantDbModel(
        db_name="gnomAD",
        db_identifier="10-1-A-G",
        db_version="v2.1.1",
        allele_count=3,
        allele_number=1613510,
        allele_frequency=3 / 1613510,
        faf95_max=6.8e-07,
        faf95_max_ancestry="nfe",
    )
    session.add(gnomad_variant)
    session.commit()
    seed_csv_substrate(
        session,
        score_set,
        assay_level="genomic",
        hgvs_g=TEST_MAPPED_VARIANT_WITH_HGVS_G_EXPRESSION["hgvs_g"],
        gnomad_variant_ids=[gnomad_variant.id],
    )

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set = publish_score_set(client, score_set["urn"])
        worker_queue.assert_called_once()

    response = client.get(f"/api/v1/score-sets/{published_score_set['urn']}/variants/data?namespaces=gnomad")
    assert response.status_code == 200

    rows = list(csv.DictReader(StringIO(response.text)))
    assert len(rows) == 3, "every variant must be present regardless of linked gnomAD versions"
    assert all(row["gnomad.gnomad_af"] == str(3 / 1613510) for row in rows)
    assert all(row["gnomad.gnomad_version"] == "v2.1.1" for row in rows)


def test_download_clingen_and_vep_file_in_variant_data_path(
    session, data_provider, client, setup_router_db, data_files
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set = mock_worker_variant_insertion(
        client, session, data_provider, score_set, data_files / "scores.csv", data_files / "counts.csv"
    )
    # Seed mapped alleles with a VEP consequence (all variants) and a ClinGen id (first variant only).
    seed_csv_substrate(
        session,
        score_set,
        assay_level="genomic",
        hgvs_g=TEST_MAPPED_VARIANT_WITH_HGVS_G_EXPRESSION["hgvs_g"],
        vep_consequence="missense_variant",
        clingen_allele_id=VALID_CLINGEN_CA_ID,
        annotate="first",
    )

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set = publish_score_set(client, score_set["urn"])
        worker_queue.assert_called_once()

    response = client.get(
        f"/api/v1/score-sets/{published_score_set['urn']}/variants/data?namespaces=clingen&namespaces=vep&drop_unused_hgvs_columns=true"
    )
    assert response.status_code == 200
    reader = csv.DictReader(StringIO(response.text))
    assert "vep.vep_functional_consequence" in reader.fieldnames
    assert "clingen.clingen_allele_id" in reader.fieldnames
    rows = list(reader)
    assert any(row.get("vep.vep_functional_consequence") == "missense_variant" for row in rows)
    assert rows[0].get("clingen.clingen_allele_id") == VALID_CLINGEN_CA_ID


def test_download_clingen_and_scores_file_in_variant_data_path(
    session, data_provider, client, setup_router_db, data_files
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set = mock_worker_variant_insertion(
        client, session, data_provider, score_set, data_files / "scores.csv", data_files / "counts.csv"
    )
    # Seed mapped alleles with a ClinGen id on only the first variant's authoritative allele.
    seed_csv_substrate(
        session,
        score_set,
        assay_level="genomic",
        hgvs_g=TEST_MAPPED_VARIANT_WITH_HGVS_G_EXPRESSION["hgvs_g"],
        clingen_allele_id=VALID_CLINGEN_CA_ID,
        annotate="first",
    )

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set = publish_score_set(client, score_set["urn"])
        worker_queue.assert_called_once()

    response = client.get(
        f"/api/v1/score-sets/{published_score_set['urn']}/variants/data?namespaces=scores&namespaces=clingen&drop_unused_hgvs_columns=true"
    )
    assert response.status_code == 200
    reader = csv.DictReader(StringIO(response.text))
    assert "clingen.clingen_allele_id" in reader.fieldnames
    rows = list(reader)
    assert rows[0].get("clingen.clingen_allele_id") == VALID_CLINGEN_CA_ID
    download_multiple_data_csv = response.text
    reader = csv.DictReader(StringIO(download_multiple_data_csv))
    assert sorted(reader.fieldnames) == sorted(
        [
            "accession",
            "clingen.clingen_allele_id",
            "hgvs_nt",
            "hgvs_pro",
            "scores.score",
        ]
    )


def test_download_clinvar_namespace_in_variant_data_path(session, data_provider, client, setup_router_db, data_files):
    """ClinVar namespace returns clinical_significance and clinical_review_status columns with correct values."""
    # The ClinVar control seeded in setup_router_db has db_version="11_2024", mapping to namespace clinvar.2024_11.
    clinvar_namespace = "clinvar.2024_11"
    experiment = create_experiment(client)
    score_set = create_seq_score_set_with_variants(
        client, session, data_provider, experiment["urn"], data_files / "scores.csv"
    )
    # ClinVar control id=1 (db_version 11_2024) links to only the first variant's authoritative allele.
    seed_csv_substrate(
        session,
        score_set,
        assay_level="genomic",
        hgvs_g="NC_000018.10:g.1A>G",
        clinvar_control_ids=[1],
        annotate="first",
    )

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set = publish_score_set(client, score_set["urn"])
        worker_queue.assert_called_once()

    response = client.get(
        f"/api/v1/score-sets/{published_score_set['urn']}/variants/data"
        f"?namespaces={clinvar_namespace}&drop_unused_hgvs_columns=false"
    )
    assert response.status_code == 200
    reader = csv.DictReader(StringIO(response.text))
    assert f"{clinvar_namespace}.clinical_significance" in reader.fieldnames
    assert f"{clinvar_namespace}.clinical_review_status" in reader.fieldnames

    rows = list(reader)
    # The first variant is linked to the ClinVar control; check its values.
    assert rows[0][f"{clinvar_namespace}.clinical_significance"] == TEST_CLINVAR_CONTROL["clinical_significance"]
    assert rows[0][f"{clinvar_namespace}.clinical_review_status"] == TEST_CLINVAR_CONTROL["clinical_review_status"]
    # Other variants have no linked control for this version; they should be NA.
    assert all(row[f"{clinvar_namespace}.clinical_significance"] == "NA" for row in rows[1:])
    assert all(row[f"{clinvar_namespace}.clinical_review_status"] == "NA" for row in rows[1:])


def test_download_clinvar_namespace_with_no_matching_version(
    session, data_provider, client, setup_router_db, data_files
):
    """When no controls match the requested ClinVar version, all rows return NA."""
    # clinvar.2023_01 does not match the seeded control (11_2024), so all rows should be NA.
    clinvar_namespace = "clinvar.2023_01"
    experiment = create_experiment(client)
    score_set = create_seq_score_set_with_variants(
        client, session, data_provider, experiment["urn"], data_files / "scores.csv"
    )
    seed_csv_substrate(
        session,
        score_set,
        assay_level="genomic",
        hgvs_g="NC_000018.10:g.1A>G",
        clinvar_control_ids=[1],
        annotate="first",
    )

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set = publish_score_set(client, score_set["urn"])
        worker_queue.assert_called_once()

    response = client.get(
        f"/api/v1/score-sets/{published_score_set['urn']}/variants/data"
        f"?namespaces={clinvar_namespace}&drop_unused_hgvs_columns=false"
    )
    assert response.status_code == 200
    reader = csv.DictReader(StringIO(response.text))
    assert f"{clinvar_namespace}.clinical_significance" in reader.fieldnames
    assert f"{clinvar_namespace}.clinical_review_status" in reader.fieldnames

    rows = list(reader)
    assert all(row[f"{clinvar_namespace}.clinical_significance"] == "NA" for row in rows)
    assert all(row[f"{clinvar_namespace}.clinical_review_status"] == "NA" for row in rows)


def test_download_multiple_clinvar_namespaces_in_variant_data_path(
    session, data_provider, client, setup_router_db, data_files
):
    """Multiple ClinVar namespaces produce distinct column sets; only the matching version has real data."""
    matching_ns = "clinvar.2024_11"  # matches db_version="11_2024" seeded in setup_router_db
    non_matching_ns = "clinvar.2023_01"  # no controls with this version
    experiment = create_experiment(client)
    score_set = create_seq_score_set_with_variants(
        client, session, data_provider, experiment["urn"], data_files / "scores.csv"
    )
    seed_csv_substrate(
        session,
        score_set,
        assay_level="genomic",
        hgvs_g="NC_000018.10:g.1A>G",
        clinvar_control_ids=[1],
        annotate="first",
    )

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set = publish_score_set(client, score_set["urn"])
        worker_queue.assert_called_once()

    response = client.get(
        f"/api/v1/score-sets/{published_score_set['urn']}/variants/data"
        f"?namespaces={matching_ns}&namespaces={non_matching_ns}&drop_unused_hgvs_columns=false"
    )
    assert response.status_code == 200
    reader = csv.DictReader(StringIO(response.text))
    fieldnames = reader.fieldnames
    # Both namespaces produce columns.
    assert f"{matching_ns}.clinical_significance" in fieldnames
    assert f"{matching_ns}.clinical_review_status" in fieldnames
    assert f"{non_matching_ns}.clinical_significance" in fieldnames
    assert f"{non_matching_ns}.clinical_review_status" in fieldnames

    rows = list(reader)
    # Matching version: first variant has data.
    assert rows[0][f"{matching_ns}.clinical_significance"] == TEST_CLINVAR_CONTROL["clinical_significance"]
    assert rows[0][f"{matching_ns}.clinical_review_status"] == TEST_CLINVAR_CONTROL["clinical_review_status"]
    # Non-matching version: all rows are NA.
    assert all(row[f"{non_matching_ns}.clinical_significance"] == "NA" for row in rows)
    assert all(row[f"{non_matching_ns}.clinical_review_status"] == "NA" for row in rows)


def test_csv_namespaces_as_of_matches_what_the_as_of_download_can_fill(
    session, data_provider, client, setup_router_db, data_files
):
    """Discovery and download must answer for the same instant.

    Pinned to "now", the picker offers mapping namespaces an `as_of` download returns entirely NA, and
    omits ones it could have filled. The ClinVar case is sharpest: the live release set decides which
    `clinvar.YYYY_MM` headers exist at all.
    """
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")

    seeded_at = datetime(2020, 1, 1, tzinfo=timezone.utc)
    seed_csv_substrate(
        session,
        score_set,
        assay_level="genomic",
        hgvs_g=TEST_MAPPED_VARIANT_WITH_HGVS_G_EXPRESSION["hgvs_g"],
        vep_consequence="missense_variant",
        valid_from=seeded_at,
    )

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None):
        published = publish_score_set(client, score_set["urn"])

    url = f"/api/v1/score-sets/{published['urn']}/csv-namespaces"

    current = client.get(url)
    assert current.status_code == 200
    assert current.headers["X-As-Of"] == "current"
    assert "vep" in {entry["namespace"] for entry in current.json()}

    # Before the mapping was live: the mapping-derived namespaces are not offered, because the
    # `as_of` download at that instant could not fill them.
    past = datetime(2000, 1, 1, tzinfo=timezone.utc)
    before = client.get(url, params={"as_of": past.isoformat()})
    assert before.status_code == 200
    assert before.headers["X-As-Of"] == past.isoformat()
    assert "vep" not in {entry["namespace"] for entry in before.json()}


def test_download_variant_data_as_of_reconstructs_annotation_layer(
    session, data_provider, client, setup_router_db, data_files
):
    """`as_of` time-travels the CSV annotation layer: an instant before the annotation was live yields NA,
    while the current view yields the value. The resolved instant is echoed in X-As-Of."""
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")

    # Seed the whole substrate live as of 2020 — live "now" but not at an as_of in 2000.
    seeded_at = datetime(2020, 1, 1, tzinfo=timezone.utc)
    seed_csv_substrate(
        session,
        score_set,
        assay_level="genomic",
        hgvs_g=TEST_MAPPED_VARIANT_WITH_HGVS_G_EXPRESSION["hgvs_g"],
        vep_consequence="missense_variant",
        valid_from=seeded_at,
    )

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as worker_queue:
        published_score_set = publish_score_set(client, score_set["urn"])
        worker_queue.assert_called_once()

    base_url = f"/api/v1/score-sets/{published_score_set['urn']}/variants/data"

    # Current: the annotation is live, and X-As-Of echoes "current".
    current = client.get(base_url, params={"namespaces": "vep", "drop_na_columns": "false"})
    assert current.status_code == 200
    assert current.headers["X-As-Of"] == "current"
    current_rows = list(csv.DictReader(StringIO(current.text)))
    assert any(row["vep.vep_functional_consequence"] == "missense_variant" for row in current_rows)

    # An instant before the annotation existed: nothing live -> every VEP value is NA, and X-As-Of echoes it.
    past = datetime(2000, 1, 1, tzinfo=timezone.utc)
    before = client.get(base_url, params={"namespaces": "vep", "drop_na_columns": "false", "as_of": past.isoformat()})
    assert before.status_code == 200
    assert datetime.fromisoformat(before.headers["X-As-Of"]) == past
    before_rows = list(csv.DictReader(StringIO(before.text)))
    assert before_rows  # variants (and their immutable scores) are still present
    assert all(row["vep.vep_functional_consequence"] == "NA" for row in before_rows)


def test_invalid_clinvar_namespace_returns_422(client, setup_router_db, data_files):
    """A clinvar namespace with an out-of-range month (13) is rejected with 422."""
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])

    response = client.get(f"/api/v1/score-sets/{score_set['urn']}/variants/data?namespaces=clinvar.2024_13")
    assert response.status_code == 422


def test_unrecognized_namespace_returns_422(client, setup_router_db, data_files):
    """An entirely unrecognized namespace string is rejected with 422."""
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])

    response = client.get(f"/api/v1/score-sets/{score_set['urn']}/variants/data?namespaces=unknown_namespace")
    assert response.status_code == 422


########################################################################################################################
# Fetching clinical controls and control options for a score set
########################################################################################################################


def test_can_fetch_current_clinical_controls_for_score_set(client, setup_router_db, session, data_provider, data_files):
    experiment = create_experiment(client)
    score_set = create_seq_score_set_with_mapped_variants(
        client, session, data_provider, experiment["urn"], data_files / "scores.csv"
    )
    link_clinical_controls_to_alleles(session, score_set)

    response = client.get(f"/api/v1/score-sets/{score_set['urn']}/clinical-controls")
    assert response.status_code == 200

    response_data = response.json()
    assert len(response_data) == 2
    for control in response_data:
        clinvar_links = control.pop("clinvarLinks")
        assert len(clinvar_links) == 1
        # Each link carries the digest of the allele the control annotates — the D78 precedence signal.
        assert clinvar_links[0]["alleleDigest"] in ("clinical-control-allele-0", "clinical-control-allele-1")
        assert all(
            control[k] in (TEST_SAVED_CLINVAR_CONTROL[k], TEST_SAVED_GENERIC_CLINICAL_CONTROL[k])
            for k in TEST_SAVED_CLINVAR_CONTROL.keys()
            if k != "clinvarLinks"
        )


def test_clinical_controls_tag_each_link_with_the_annotating_allele_digest(
    client, setup_router_db, session, data_provider, data_files
):
    """A protein-change variant whose DNA siblings carry conflicting ClinVar calls surfaces *both*
    controls against the *same* variant URN — distinguishable only by the digest of the allele each
    one annotates. That digest is D78's precedence signal: the control on the variant's authoritative
    (assayed-level) allele is the direct call; the control on a projection sibling is the fallback.
    Without it the two collapse to one variant and precedence is unimplementable."""
    experiment = create_experiment(client)
    score_set = create_seq_score_set_with_mapped_variants(
        client, session, data_provider, experiment["urn"], data_files / "scores.csv"
    )
    variant_urn = session.scalars(
        select(VariantDbModel.urn)
        .join(ScoreSetDbModel)
        .where(ScoreSetDbModel.urn == score_set["urn"])
        .order_by(VariantDbModel.id)
    ).first()

    # One variant, two alleles in its equivalence class: the assayed (authoritative) allele carries the
    # ClinVar control (id 1); a projection sibling carries the generic control (id 2).
    seed_mapping_record(
        session,
        variant_urn,
        assay_level="protein",
        alleles=[
            AlleleSpec(digest="assayed-level-allele", level="protein", is_authoritative=True, clinvar_control_ids=[1]),
            AlleleSpec(
                digest="projection-sibling-allele", level="cdna", is_authoritative=False, clinvar_control_ids=[2]
            ),
        ],
    )

    response = client.get(f"/api/v1/score-sets/{score_set['urn']}/clinical-controls")
    assert response.status_code == 200

    controls = {c["dbIdentifier"]: c for c in response.json()}
    assert len(controls) == 2

    assayed = controls[TEST_SAVED_CLINVAR_CONTROL["dbIdentifier"]]  # control 1, on the authoritative allele
    sibling = controls[TEST_SAVED_GENERIC_CLINICAL_CONTROL["dbIdentifier"]]  # control 2, on the sibling

    # Both controls point at the same variant, so only the annotating allele's digest tells them apart.
    assert [link["variantUrn"] for link in assayed["clinvarLinks"]] == [variant_urn]
    assert [link["variantUrn"] for link in sibling["clinvarLinks"]] == [variant_urn]
    assert assayed["clinvarLinks"][0]["alleleDigest"] == "assayed-level-allele"
    assert sibling["clinvarLinks"][0]["alleleDigest"] == "projection-sibling-allele"


@pytest.mark.parametrize("clinical_control", [TEST_SAVED_CLINVAR_CONTROL, TEST_SAVED_GENERIC_CLINICAL_CONTROL])
@pytest.mark.parametrize(
    "parameters", [[("db", "dbName")], [("version", "dbVersion")], [("db", "dbName"), ("version", "dbVersion")]]
)
def test_can_fetch_current_clinical_controls_for_score_set_with_parameters(
    client, setup_router_db, session, data_provider, data_files, clinical_control, parameters
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set_with_mapped_variants(
        client, session, data_provider, experiment["urn"], data_files / "scores.csv"
    )
    link_clinical_controls_to_alleles(session, score_set)

    query_string = "?"
    for param, accessor in parameters:
        query_string += f"{param}={clinical_control[accessor]}&"

    # Remove the last '&' from the query string
    query_string = query_string.strip("&")

    response = client.get(f"/api/v1/score-sets/{score_set['urn']}/clinical-controls{query_string}")
    assert response.status_code == 200

    response_data = response.json()
    assert len(response_data)
    for param, accessor in parameters:
        assert all(control[accessor] == clinical_control[accessor] for control in response_data)


def test_cannot_fetch_clinical_controls_for_nonexistent_score_set(
    client, setup_router_db, session, data_provider, data_files
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set_with_mapped_variants(
        client, session, data_provider, experiment["urn"], data_files / "scores.csv"
    )
    link_clinical_controls_to_alleles(session, score_set)

    response = client.get(f"/api/v1/score-sets/{score_set['urn'] + 'xxx'}/clinical-controls")

    assert response.status_code == 404
    response_data = response.json()
    assert f"score set with URN '{score_set['urn'] + 'xxx'}' not found" in response_data["detail"]


def test_cannot_fetch_clinical_controls_for_score_set_when_none_exist(
    client, setup_router_db, session, data_provider, data_files
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set_with_mapped_variants(
        client, session, data_provider, experiment["urn"], data_files / "scores.csv"
    )

    response = client.get(f"/api/v1/score-sets/{score_set['urn']}/clinical-controls")

    assert response.status_code == 404
    response_data = response.json()
    assert (
        f"No clinical control variants matching the provided filters associated with score set URN {score_set['urn']} were found"
        in response_data["detail"]
    )


def test_can_fetch_current_clinical_control_options_for_score_set(
    client, setup_router_db, session, data_provider, data_files
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set_with_mapped_variants(
        client, session, data_provider, experiment["urn"], data_files / "scores.csv"
    )

    link_clinical_controls_to_alleles(session, score_set)

    response = client.get(f"/api/v1/score-sets/{score_set['urn']}/clinical-controls/options")
    assert response.status_code == 200

    response_data = response.json()
    assert len(response_data) == 2
    for control_option in response_data:
        assert len(control_option["availableVersions"]) == 1
        assert control_option["dbName"] in (
            TEST_SAVED_CLINVAR_CONTROL["dbName"],
            TEST_SAVED_GENERIC_CLINICAL_CONTROL["dbName"],
        )
        assert all(
            control_version
            in (TEST_SAVED_CLINVAR_CONTROL["dbVersion"], TEST_SAVED_GENERIC_CLINICAL_CONTROL["dbVersion"])
            for control_version in control_option["availableVersions"]
        )


def test_clinical_control_options_exclude_non_current(client, setup_router_db, session, data_provider, data_files):
    experiment = create_experiment(client)
    score_set = create_seq_score_set_with_mapped_variants(
        client, session, data_provider, experiment["urn"], data_files / "scores.csv"
    )
    link_clinical_controls_to_alleles(session, score_set)

    # The options query only surfaces live allele → ClinVar links; retiring them (as a re-map would,
    # by stamping valid_to) must leave no current controls and 404. Test-isolated DB, so these are
    # the only links present.
    links = session.scalars(select(ClinvarAlleleLink).where(ClinvarAlleleLink.valid_to.is_(None))).all()
    for link in links:
        link.valid_to = datetime.now(timezone.utc)
    session.commit()

    response = client.get(f"/api/v1/score-sets/{score_set['urn']}/clinical-controls/options")
    assert response.status_code == 404


########################################################################################################################
# Downloading a score set's variant details (VRS + Cat-VRS + annotations)
########################################################################################################################


@pytest.mark.parametrize(
    "mock_publication_fetch",
    [
        [
            {"dbName": "PubMed", "identifier": f"{TEST_PUBMED_IDENTIFIER}"},
            {"dbName": "bioRxiv", "identifier": f"{TEST_BIORXIV_IDENTIFIER}"},
        ]
    ],
    indirect=["mock_publication_fetch"],
)
def test_get_score_set_variant_details_withholds_a_private_calibration(
    client, session, data_provider, data_files, setup_router_db, mock_publication_fetch
):
    """Reading a score set does not entitle a caller to a private calibration's classifications.

    The whole-set export resolved calibration visibility by trusting the fetch helper to have narrowed
    ``score_calibrations`` in place. That narrowing moved into the response builder, which this route does
    not go through, so every calibration on the score set became visible to anyone who could read it --
    the single-variant twin filters correctly, and the two serve the same envelope.
    """
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")
    calibration = create_test_score_calibration_in_score_set_via_client(
        client, score_set["urn"], deepcamelize(TEST_BRNICH_SCORE_CALIBRATION_RANGE_BASED)
    )
    seed_annotation_substrate(session, score_set, pre_mapped=TEST_VALID_PRE_MAPPED_VRS_ALLELE_VRS2_X)

    # A community calibration on someone else's score set: private, and readable only by its creator.
    calibration_item = session.query(ScoreCalibrationDbModel).filter_by(urn=calibration["urn"]).one()
    calibration_item.investigator_provided = False
    session.commit()
    change_ownership(session, calibration["urn"], ScoreCalibrationDbModel)

    owner_records = parse_ndjson_response(client.get(f"/api/v1/score-sets/{score_set['urn']}/variant-details"))
    assert owner_records, "the score set's own variants must still stream"
    assert not any(
        classification.get("calibrationId") == calibration_item.id
        for record in owner_records
        for classification in (record.get("classifications") or [])
    ), "a calibration the caller cannot read must not contribute classifications"


def test_get_score_set_variant_details_returns_ndjson(client, session, data_provider, data_files, setup_router_db):
    """The whole-set variant-detail export streams NDJSON — one VariantDetail per mapped variant, each
    carrying the flat preMapped/postMapped VRS pair and the spec-pure Cat-VRS."""
    experiment = create_experiment(client)
    score_set = create_seq_score_set_with_mapped_variants(
        client, session, data_provider, experiment["urn"], data_files / "scores.csv"
    )
    variant_urns = {
        variant.urn
        for variant in seed_annotation_substrate(session, score_set, pre_mapped=TEST_VALID_PRE_MAPPED_VRS_ALLELE_VRS2_X)
    }

    response = client.get(f"/api/v1/score-sets/{score_set['urn']}/variant-details")
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("application/x-ndjson")
    assert response.headers["X-As-Of"] == "current"
    assert response.headers["X-Total-Count"] == str(len(variant_urns))
    assert response.headers["X-Stream-Type"] == "variant-detail"

    records = parse_ndjson_response(response)
    assert len(records) == len(variant_urns)
    assert {record["urn"] for record in records} == variant_urns
    for record in records:
        # The flat VRS pair for VRS consumers, and the spec-pure Cat-VRS for the full picture.
        assert record["preMapped"] == TEST_VALID_PRE_MAPPED_VRS_ALLELE_VRS2_X
        assert record["postMapped"] == TEST_VALID_POST_MAPPED_VRS_ALLELE_VRS2_X
        assert record.get("molecularRepresentation") is not None


def test_get_score_set_variant_details_omits_unmapped_variants(
    client, session, data_provider, data_files, setup_router_db
):
    """Only mapped variants carry VRS/detail, so an un-mapped variant is omitted — the record count is
    the mapped subset, not the whole score set."""
    experiment = create_experiment(client)
    score_set = create_seq_score_set_with_mapped_variants(
        client, session, data_provider, experiment["urn"], data_files / "scores.csv"
    )
    variants = seed_annotation_substrate(session, score_set, skip_first=True)
    unmapped_urn = variants[0].urn  # read before the request expires the instances

    response = client.get(f"/api/v1/score-sets/{score_set['urn']}/variant-details")
    assert response.status_code == 200

    records = parse_ndjson_response(response)
    assert len(records) == score_set["numVariants"] - 1
    assert unmapped_urn not in {record["urn"] for record in records}


def test_get_score_set_variant_details_for_unmapped_returns_empty(
    client, session, data_provider, data_files, setup_router_db
):
    """A score set with no live mapping records has no annotatable variants — an empty NDJSON stream with
    X-Total-Count 0, not a 404."""
    experiment = create_experiment(client)
    score_set = create_seq_score_set_with_mapped_variants(
        client, session, data_provider, experiment["urn"], data_files / "scores.csv"
    )
    # No new-substrate mapping records → no annotatable variants.

    response = client.get(f"/api/v1/score-sets/{score_set['urn']}/variant-details")
    assert response.status_code == 200
    assert response.headers["X-Total-Count"] == "0"
    assert parse_ndjson_response(response) == []


def test_cannot_get_variant_details_for_nonexistent_score_set(client, setup_router_db):
    response = client.get("/api/v1/score-sets/urn:mavedb:00000000-a-1/variant-details")
    assert response.status_code == 404


def test_score_set_mapped_variants_is_permanently_removed(client):
    """The old JSON-array ``mapped-variants`` route is gone in favor of the streaming NDJSON
    ``variant-details`` route; it returns 410 rather than redirecting since the two are not
    wire-compatible."""
    urn = "urn:mavedb:00000001-a-1"
    response = client.get(f"/api/v1/score-sets/{urn}/mapped-variants")

    assert response.status_code == 410
    assert response.json()["detail"] == (
        f"GET /score-sets/{urn}/mapped-variants has been removed. Use GET /score-sets/{urn}/variant-details instead."
    )


def test_get_score_set_variant_details_honors_as_of(client, session, data_provider, data_files, setup_router_db):
    """``as_of`` time-travels the molecular layer: a far-future instant sees the freshly-seeded substrate
    as live (the full set), a far-past instant sees no live mapping (an empty stream). Either way 200 —
    ``as_of`` is a filter, so an empty match is an empty collection, never a 404."""
    experiment = create_experiment(client)
    score_set = create_seq_score_set_with_mapped_variants(
        client, session, data_provider, experiment["urn"], data_files / "scores.csv"
    )
    seed_annotation_substrate(session, score_set)
    url = f"/api/v1/score-sets/{score_set['urn']}/variant-details"

    future = datetime(2999, 1, 1, tzinfo=timezone.utc)
    future_response = client.get(url, params={"as_of": future.isoformat()})
    assert future_response.status_code == 200
    assert datetime.fromisoformat(future_response.headers["X-As-Of"]) == future
    assert len(parse_ndjson_response(future_response)) == score_set["numVariants"]

    past = datetime(2000, 1, 1, tzinfo=timezone.utc)
    past_response = client.get(url, params={"as_of": past.isoformat()})
    assert past_response.status_code == 200
    assert past_response.headers["X-Total-Count"] == "0"
    assert parse_ndjson_response(past_response) == []


########################################################################################################################
# Fetching annotated variants for a score set
########################################################################################################################


@pytest.mark.parametrize("annotation_type", ["pathogenicity-statement", "functional-statement", "study-result"])
def test_cannot_get_annotated_variants_for_nonexistent_score_set(client, setup_router_db, annotation_type):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])

    response = client.get(f"/api/v1/score-sets/{score_set['urn'] + 'xxx'}/annotated-variants/{annotation_type}")
    response_data = response.json()

    assert response.status_code == 404
    assert f"score set with URN '{score_set['urn'] + 'xxx'}' not found" in response_data["detail"]


@pytest.mark.parametrize("annotation_type", ["pathogenicity-statement", "functional-statement", "study-result"])
def test_get_annotated_variants_for_score_set_with_no_mapped_variants_streams_empty(
    client, session, data_provider, data_files, setup_router_db, annotation_type
):
    """A score set that exists but has no annotatable variants is an empty collection, not a 404.

    The route resolves (the URN names a real, readable score set), so it returns 200 with an empty NDJSON
    body and ``X-Total-Count: 0``. 404 is reserved for an unresolvable URN or a permission failure.
    """
    experiment = create_experiment(client)
    score_set = create_seq_score_set_with_variants(
        client, session, data_provider, experiment["urn"], data_files / "scores.csv"
    )

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None) as queue:
        publish_score_set_response = client.post(f"/api/v1/score-sets/{score_set['urn']}/publish")
        assert publish_score_set_response.status_code == 200
        queue.assert_called_once()

    publish_score_set = publish_score_set_response.json()

    download_scores_csv_response = client.get(
        f"/api/v1/score-sets/{publish_score_set['urn']}/scores?drop_unused_hgvs_columns=true"
    )
    assert download_scores_csv_response.status_code == 200
    download_scores_csv = download_scores_csv_response.text
    csv_header = download_scores_csv.split("\n")[0]
    columns = csv_header.split(",")
    assert "hgvs_nt" in columns
    assert "hgvs_pro" in columns
    assert "hgvs_splice" not in columns

    response = client.get(f"/api/v1/score-sets/{publish_score_set['urn']}/annotated-variants/{annotation_type}")

    assert response.status_code == 200
    assert response.headers["X-Total-Count"] == "0"
    assert parse_ndjson_response(response) == []


@pytest.mark.parametrize("annotation_type", ["pathogenicity-statement", "functional-statement", "study-result"])
def test_annotated_variants_honor_as_of(client, session, data_provider, data_files, setup_router_db, annotation_type):
    """The streaming annotation routes time-travel their annotatable set via ``as_of``.

    ``as_of`` is threaded into ``get_annotatable_variants`` (which allele links are live at that instant),
    not only into the per-variant context. So a far-future instant sees the freshly-seeded substrate as
    live (the full set streams, and the route echoes the instant on ``X-As-Of``); a far-past instant sees
    no live mapping data (the annotatable set is empty). Either way the route returns 200 — ``as_of`` is a
    filter, so an empty match is an empty collection, never a 404. This pins the wiring so the set
    enumeration and the per-variant annotation cannot drift to different instants.
    """
    experiment = create_experiment(client)
    score_set = create_seq_score_set_with_mapped_variants(
        client, session, data_provider, experiment["urn"], data_files / "scores.csv"
    )
    seed_annotation_substrate(session, score_set)

    url = f"/api/v1/score-sets/{score_set['urn']}/annotated-variants/{annotation_type}"

    # Far future: the seeded mapping records are live, so the whole set streams and X-As-Of echoes back.
    future = datetime(2999, 1, 1, tzinfo=timezone.utc)
    future_response = client.get(url, params={"as_of": future.isoformat()})

    assert future_response.status_code == 200
    assert datetime.fromisoformat(future_response.headers["X-As-Of"]) == future
    assert len(parse_ndjson_response(future_response)) == score_set["numVariants"]

    # Far past: nothing was live yet, so the annotatable set is empty — an empty 200 stream, not a 404.
    past = datetime(2000, 1, 1, tzinfo=timezone.utc)
    past_response = client.get(url, params={"as_of": past.isoformat()})

    assert past_response.status_code == 200
    assert datetime.fromisoformat(past_response.headers["X-As-Of"]) == past
    assert past_response.headers["X-Total-Count"] == "0"
    assert parse_ndjson_response(past_response) == []


# Tests that annotated variants of the correct type are returned when appropriate. The contents of these
# annotated variants are not tested here, and are tested in more detail via the annotation library tests.


@pytest.mark.parametrize(
    "mock_publication_fetch",
    [
        [
            {"dbName": "PubMed", "identifier": f"{TEST_PUBMED_IDENTIFIER}"},
            {"dbName": "bioRxiv", "identifier": f"{TEST_BIORXIV_IDENTIFIER}"},
        ]
    ],
    indirect=["mock_publication_fetch"],
)
def test_get_annotated_pathogenicity_evidence_lines_for_score_set(
    client, session, data_provider, data_files, setup_router_db, mock_publication_fetch
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set_with_mapped_variants(
        client,
        session,
        data_provider,
        experiment["urn"],
        data_files / "scores.csv",
    )
    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None):
        score_set = publish_score_set(client, score_set["urn"])
    create_publish_and_promote_score_calibration(
        client, score_set["urn"], deepcamelize(TEST_BRNICH_SCORE_CALIBRATION_RANGE_BASED)
    )
    seed_annotation_substrate(session, score_set)

    # The contents of the annotated variants objects should be tested in more detail elsewhere.
    response = client.get(f"/api/v1/score-sets/{score_set['urn']}/annotated-variants/pathogenicity-statement")
    response_data = parse_ndjson_response(response)

    assert response.status_code == 200
    assert len(response_data) == score_set["numVariants"]

    for annotation_response in response_data:
        variant_urn = annotation_response.get("variant_urn")
        annotated_variant = annotation_response.get("annotation")
        assert f"Variant pathogenicity statement for {variant_urn}" in annotated_variant.get("description", "")


@pytest.mark.parametrize(
    "mock_publication_fetch",
    [({"dbName": "PubMed", "identifier": f"{TEST_PUBMED_IDENTIFIER}"})],
    indirect=["mock_publication_fetch"],
)
def test_nonetype_annotated_pathogenicity_evidence_lines_for_score_set_when_thresholds_not_present(
    client, session, data_provider, data_files, setup_router_db, mock_publication_fetch
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set_with_mapped_variants(
        client,
        session,
        data_provider,
        experiment["urn"],
        data_files / "scores.csv",
    )

    # Variants are mapped on the allele substrate, so they are annotatable; the null annotation comes from
    # the missing calibration/thresholds, not from missing mapping.
    seed_annotation_substrate(session, score_set)

    response = client.get(f"/api/v1/score-sets/{score_set['urn']}/annotated-variants/pathogenicity-statement")
    response_data = parse_ndjson_response(response)

    assert response.status_code == 200
    assert len(response_data) == score_set["numVariants"]

    for annotation_response in response_data:
        annotated_variant = annotation_response.get("annotation")
        assert annotated_variant is None


def test_nonetype_annotated_pathogenicity_evidence_lines_for_score_set_when_calibrations_not_present(
    client, session, data_provider, data_files, setup_router_db
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set_with_mapped_variants(
        client,
        session,
        data_provider,
        experiment["urn"],
        data_files / "scores.csv",
    )

    # Variants are mapped on the allele substrate (so annotatable); the null comes from the absent calibration.
    seed_annotation_substrate(session, score_set)

    response = client.get(f"/api/v1/score-sets/{score_set['urn']}/annotated-variants/pathogenicity-statement")
    response_data = parse_ndjson_response(response)

    assert response.status_code == 200
    assert len(response_data) == score_set["numVariants"]

    for annotation_response in response_data:
        annotated_variant = annotation_response.get("annotation")
        assert annotated_variant is None


@pytest.mark.parametrize(
    "mock_publication_fetch",
    [
        [
            {"dbName": "PubMed", "identifier": f"{TEST_PUBMED_IDENTIFIER}"},
            {"dbName": "bioRxiv", "identifier": f"{TEST_BIORXIV_IDENTIFIER}"},
        ]
    ],
    indirect=["mock_publication_fetch"],
)
def test_get_annotated_pathogenicity_evidence_lines_for_score_set_when_some_variants_were_not_mapped(
    client, session, data_provider, data_files, setup_router_db, mock_publication_fetch
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set_with_mapped_variants(
        client,
        session,
        data_provider,
        experiment["urn"],
        data_files / "scores.csv",
    )
    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None):
        score_set = publish_score_set(client, score_set["urn"])
    create_publish_and_promote_score_calibration(
        client, score_set["urn"], deepcamelize(TEST_BRNICH_SCORE_CALIBRATION_RANGE_BASED)
    )

    first_var_urn = seed_annotation_substrate(session, score_set, skip_first=True)[0].urn

    response = client.get(f"/api/v1/score-sets/{score_set['urn']}/annotated-variants/pathogenicity-statement")
    response_data = parse_ndjson_response(response)

    assert response.status_code == 200
    # The first variant is unmapped on the allele substrate, so it is not annotatable and is omitted from
    # the stream entirely (rather than emitted with a null annotation).
    assert len(response_data) == score_set["numVariants"] - 1
    assert first_var_urn not in {annotation_response.get("variant_urn") for annotation_response in response_data}

    for annotation_response in response_data:
        variant_urn = annotation_response.get("variant_urn")
        annotated_variant = annotation_response.get("annotation")
        assert f"Variant pathogenicity statement for {variant_urn}" in annotated_variant.get("description", "")


@pytest.mark.parametrize(
    "mock_publication_fetch",
    [
        [
            {"dbName": "PubMed", "identifier": f"{TEST_PUBMED_IDENTIFIER}"},
            {"dbName": "bioRxiv", "identifier": f"{TEST_BIORXIV_IDENTIFIER}"},
        ]
    ],
    indirect=["mock_publication_fetch"],
)
def test_get_annotated_functional_impact_statement_for_score_set(
    client, session, data_provider, data_files, setup_router_db, mock_publication_fetch
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set_with_mapped_variants(
        client,
        session,
        data_provider,
        experiment["urn"],
        data_files / "scores.csv",
    )
    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None):
        score_set = publish_score_set(client, score_set["urn"])
    create_publish_and_promote_score_calibration(
        client, score_set["urn"], deepcamelize(TEST_BRNICH_SCORE_CALIBRATION_RANGE_BASED)
    )
    seed_annotation_substrate(session, score_set)

    response = client.get(f"/api/v1/score-sets/{score_set['urn']}/annotated-variants/functional-statement")
    response_data = parse_ndjson_response(response)

    assert response.status_code == 200
    assert len(response_data) == score_set["numVariants"]

    for annotation_response in response_data:
        annotated_variant = annotation_response.get("annotation")
        assert annotated_variant.get("type") == "Statement"


@pytest.mark.parametrize(
    "mock_publication_fetch",
    [({"dbName": "PubMed", "identifier": f"{TEST_PUBMED_IDENTIFIER}"})],
    indirect=["mock_publication_fetch"],
)
def test_nonetype_annotated_functional_impact_statement_for_score_set_when_calibrations_not_present(
    client, session, data_provider, data_files, setup_router_db, mock_publication_fetch
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set_with_mapped_variants(
        client,
        session,
        data_provider,
        experiment["urn"],
        data_files / "scores.csv",
        update={
            "secondaryPublicationIdentifiers": [{"dbName": "PubMed", "identifier": f"{TEST_PUBMED_IDENTIFIER}"}],
            "scoreRanges": camelize([TEST_BRNICH_SCORE_CALIBRATION_RANGE_BASED, TEST_PATHOGENICITY_SCORE_CALIBRATION]),
        },
    )

    # Mapped on the allele substrate (so annotatable); the null comes from the absent promoted calibration.
    seed_annotation_substrate(session, score_set)

    response = client.get(f"/api/v1/score-sets/{score_set['urn']}/annotated-variants/functional-statement")
    response_data = parse_ndjson_response(response)

    assert response.status_code == 200
    assert len(response_data) == score_set["numVariants"]

    for annotation_response in response_data:
        annotated_variant = annotation_response.get("annotation")
        assert annotated_variant is None


def test_nonetype_annotated_functional_impact_statement_for_score_set_when_thresholds_and_ranges_not_present(
    client, session, data_provider, data_files, setup_router_db
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set_with_mapped_variants(
        client,
        session,
        data_provider,
        experiment["urn"],
        data_files / "scores.csv",
    )

    # Mapped on the allele substrate (so annotatable); the null comes from the absent calibration/ranges.
    seed_annotation_substrate(session, score_set)

    response = client.get(f"/api/v1/score-sets/{score_set['urn']}/annotated-variants/functional-statement")
    response_data = parse_ndjson_response(response)

    assert response.status_code == 200
    assert len(response_data) == score_set["numVariants"]

    for annotation_response in response_data:
        annotated_variant = annotation_response.get("annotation")
        assert annotated_variant is None


@pytest.mark.parametrize(
    "mock_publication_fetch",
    [
        [
            {"dbName": "PubMed", "identifier": f"{TEST_PUBMED_IDENTIFIER}"},
            {"dbName": "bioRxiv", "identifier": f"{TEST_BIORXIV_IDENTIFIER}"},
        ]
    ],
    indirect=["mock_publication_fetch"],
)
def test_get_annotated_functional_impact_statement_for_score_set_when_some_variants_were_not_mapped(
    client, session, data_provider, data_files, setup_router_db, mock_publication_fetch
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set_with_mapped_variants(
        client,
        session,
        data_provider,
        experiment["urn"],
        data_files / "scores.csv",
    )
    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None):
        score_set = publish_score_set(client, score_set["urn"])
    create_publish_and_promote_score_calibration(
        client, score_set["urn"], deepcamelize(TEST_BRNICH_SCORE_CALIBRATION_RANGE_BASED)
    )

    first_var_urn = seed_annotation_substrate(session, score_set, skip_first=True)[0].urn

    response = client.get(f"/api/v1/score-sets/{score_set['urn']}/annotated-variants/functional-statement")
    response_data = parse_ndjson_response(response)

    assert response.status_code == 200
    # The first variant is unmapped on the allele substrate, so it is not annotatable and is omitted from
    # the stream entirely (rather than emitted with a null annotation).
    assert len(response_data) == score_set["numVariants"] - 1
    assert first_var_urn not in {annotation_response.get("variant_urn") for annotation_response in response_data}

    for annotation_response in response_data:
        annotated_variant = annotation_response.get("annotation")
        assert annotated_variant.get("type") == "Statement"


@pytest.mark.parametrize(
    "mock_publication_fetch",
    [({"dbName": "PubMed", "identifier": f"{TEST_PUBMED_IDENTIFIER}"})],
    indirect=["mock_publication_fetch"],
)
def test_get_annotated_functional_study_result_for_score_set(
    client, session, data_provider, data_files, setup_router_db, mock_publication_fetch
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set_with_mapped_variants(
        client,
        session,
        data_provider,
        experiment["urn"],
        data_files / "scores.csv",
    )
    seed_annotation_substrate(session, score_set)

    response = client.get(f"/api/v1/score-sets/{score_set['urn']}/annotated-variants/study-result")
    response_data = parse_ndjson_response(response)

    assert response.status_code == 200
    assert len(response_data) == score_set["numVariants"]

    for annotation_response in response_data:
        annotated_variant = annotation_response.get("annotation")
        assert annotated_variant.get("type") == "ExperimentalVariantFunctionalImpactStudyResult"


@pytest.mark.parametrize(
    "mock_publication_fetch",
    [({"dbName": "PubMed", "identifier": f"{TEST_PUBMED_IDENTIFIER}"})],
    indirect=["mock_publication_fetch"],
)
def test_annotated_functional_study_result_exists_for_score_set_when_thresholds_not_present(
    client, session, data_provider, data_files, setup_router_db, mock_publication_fetch
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set_with_mapped_variants(
        client,
        session,
        data_provider,
        experiment["urn"],
        data_files / "scores.csv",
        update={
            "secondaryPublicationIdentifiers": [{"dbName": "PubMed", "identifier": f"{TEST_PUBMED_IDENTIFIER}"}],
            "scoreRanges": camelize([TEST_BRNICH_SCORE_CALIBRATION_RANGE_BASED, TEST_PATHOGENICITY_SCORE_CALIBRATION]),
        },
    )
    seed_annotation_substrate(session, score_set)

    response = client.get(f"/api/v1/score-sets/{score_set['urn']}/annotated-variants/study-result")
    response_data = parse_ndjson_response(response)

    assert response.status_code == 200
    assert len(response_data) == score_set["numVariants"]

    for annotation_response in response_data:
        annotated_variant = annotation_response.get("annotation")
        assert annotated_variant.get("type") == "ExperimentalVariantFunctionalImpactStudyResult"


@pytest.mark.parametrize(
    "mock_publication_fetch",
    [({"dbName": "PubMed", "identifier": f"{TEST_PUBMED_IDENTIFIER}"})],
    indirect=["mock_publication_fetch"],
)
def test_annotated_functional_study_result_exists_for_score_set_when_ranges_not_present(
    client, session, data_provider, data_files, setup_router_db, mock_publication_fetch
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set_with_mapped_variants(
        client,
        session,
        data_provider,
        experiment["urn"],
        data_files / "scores.csv",
        update={
            "secondaryPublicationIdentifiers": [{"dbName": "PubMed", "identifier": f"{TEST_PUBMED_IDENTIFIER}"}],
            "scoreRanges": camelize([TEST_BRNICH_SCORE_CALIBRATION_RANGE_BASED, TEST_PATHOGENICITY_SCORE_CALIBRATION]),
        },
    )
    seed_annotation_substrate(session, score_set)

    response = client.get(f"/api/v1/score-sets/{score_set['urn']}/annotated-variants/study-result")
    response_data = parse_ndjson_response(response)

    assert response.status_code == 200
    assert len(response_data) == score_set["numVariants"]

    for annotation_response in response_data:
        annotated_variant = annotation_response.get("annotation")
        assert annotated_variant.get("type") == "ExperimentalVariantFunctionalImpactStudyResult"


def test_annotated_functional_study_result_exists_for_score_set_when_thresholds_and_ranges_not_present(
    client, session, data_provider, data_files, setup_router_db
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set_with_mapped_variants(
        client,
        session,
        data_provider,
        experiment["urn"],
        data_files / "scores.csv",
    )
    seed_annotation_substrate(session, score_set)

    response = client.get(f"/api/v1/score-sets/{score_set['urn']}/annotated-variants/study-result")
    response_data = parse_ndjson_response(response)

    assert response.status_code == 200
    assert len(response_data) == score_set["numVariants"]

    for annotation_response in response_data:
        annotated_variant = annotation_response.get("annotation")
        assert annotated_variant.get("type") == "ExperimentalVariantFunctionalImpactStudyResult"


@pytest.mark.parametrize(
    "mock_publication_fetch",
    [({"dbName": "PubMed", "identifier": f"{TEST_PUBMED_IDENTIFIER}"})],
    indirect=["mock_publication_fetch"],
)
def test_annotated_functional_study_result_exists_for_score_set_when_some_variants_were_not_mapped(
    client, session, data_provider, data_files, setup_router_db, mock_publication_fetch
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set_with_mapped_variants(
        client,
        session,
        data_provider,
        experiment["urn"],
        data_files / "scores.csv",
        update={
            "secondaryPublicationIdentifiers": [{"dbName": "PubMed", "identifier": f"{TEST_PUBMED_IDENTIFIER}"}],
            "scoreRanges": camelize([TEST_BRNICH_SCORE_CALIBRATION_RANGE_BASED, TEST_PATHOGENICITY_SCORE_CALIBRATION]),
        },
    )

    first_var_urn = seed_annotation_substrate(session, score_set, skip_first=True)[0].urn

    response = client.get(f"/api/v1/score-sets/{score_set['urn']}/annotated-variants/study-result")
    response_data = parse_ndjson_response(response)

    assert response.status_code == 200
    # The first variant is unmapped on the allele substrate, so it is not annotatable and is omitted from
    # the stream entirely (rather than emitted with a null annotation).
    assert len(response_data) == score_set["numVariants"] - 1
    assert first_var_urn not in {annotation_response.get("variant_urn") for annotation_response in response_data}

    for annotation_response in response_data:
        annotated_variant = annotation_response.get("annotation")
        assert annotated_variant.get("type") == "ExperimentalVariantFunctionalImpactStudyResult"


def test_annotation_stream_reports_a_failing_variant_instead_of_truncating(
    client, session, data_provider, data_files, setup_router_db
):
    """One variant that cannot be annotated must not cost the consumer the rest of the download."""
    experiment = create_experiment(client)
    score_set = create_seq_score_set_with_variants(
        client, session, data_provider, experiment["urn"], data_files / "scores.csv"
    )
    seed_annotation_substrate(session, score_set)

    failing_annotation = create_failing_side_effect(
        # Representative of lib/annotation/util.py, which raises this on an unrecognized VRS Allele state.
        ValueError("Unsupported VRS state type"),
        variant_study_result,
        fail_on_call=2,
    )

    with patch("mavedb.routers.score_sets.variant_study_result", failing_annotation):
        response = client.get(f"/api/v1/score-sets/{score_set['urn']}/annotated-variants/study-result")

    assert response.status_code == 200

    response_data = parse_ndjson_response(response)
    assert len(response_data) == score_set["numVariants"]

    errored = [record for record in response_data if "error" in record]
    assert len(errored) == 1
    assert errored[0]["annotation"] is None
    assert errored[0]["error"] == {"type": "ValueError", "detail": "Unsupported VRS state type"}

    for record in response_data:
        if "error" not in record:
            assert record["annotation"].get("type") == "ExperimentalVariantFunctionalImpactStudyResult"


def test_annotation_stream_emits_one_record_per_variant_despite_a_failure(
    client, session, data_provider, data_files, setup_router_db
):
    """Every line is a variant record, so a body shorter than X-Total-Count is a truncated one."""
    experiment = create_experiment(client)
    score_set = create_seq_score_set_with_variants(
        client, session, data_provider, experiment["urn"], data_files / "scores.csv"
    )
    unmapped_variant_urn = seed_annotation_substrate(session, score_set, skip_first=True)[0].urn

    failing_annotation = create_failing_side_effect(
        ValueError("Unsupported VRS state type"), variant_study_result, fail_on_call=2
    )

    with patch("mavedb.routers.score_sets.variant_study_result", failing_annotation):
        response = client.get(f"/api/v1/score-sets/{score_set['urn']}/annotated-variants/study-result")

    # X-Total-Count counts annotatable variants; the unmapped one is not among them.
    total_count = int(response.headers["X-Total-Count"])
    assert total_count == score_set["numVariants"] - 1

    response_data = parse_ndjson_response(response)
    # The header and the body must agree — a shorter body is a truncated one.
    assert len(response_data) == total_count
    assert all("variant_urn" in record for record in response_data)
    assert unmapped_variant_urn not in {record["variant_urn"] for record in response_data}

    # The failure is reported in-band rather than by ending the stream early.
    errored = [record for record in response_data if "error" in record]
    assert len(errored) == 1


########################################################################################################################
# Building individual annotation stream records
#
# Driven directly rather than over HTTP: these branches are about how a failure is classified, and
# reaching any one of them through the endpoint costs the whole app and a database.
########################################################################################################################


#: Returned by the stubbed context factory; the stub annotation functions never read it.
_STUB_CONTEXT = object()


class _StubAnnotation:
    def model_dump(self, **kwargs):
        return {"type": "Stub"}


class _UndumpableAnnotation:
    def model_dump(self, **kwargs):
        raise ValueError("Extension.value is required")


def _annotation_raising(exception):
    """An annotation function that fails."""

    def annotate(_context):
        raise exception

    return annotate


@pytest.fixture
def stream_variant():
    """Stands in for the annotatable variant the stream iterates; only its URN is read here."""
    return SimpleNamespace(urn="tmp:test-urn#1")


def _record_for(variant, annotation_function, context=_STUB_CONTEXT):
    """Drive one stream record with the chunk's loaded inputs stubbed out.

    ``context`` is what the inputs build for the variant; pass None for the variant whose mapping substrate
    yields nothing to annotate.
    """
    return _annotation_stream_record(SimpleNamespace(context_for=lambda _: context), variant, annotation_function)


def test_annotation_stream_record_reports_a_context_build_failure_as_an_error(stream_variant):
    """Contexts are built per variant from a chunk's loaded inputs, so one variant failing to build stays
    that variant's error record rather than ending the stream."""

    def _broken(_):
        raise ValueError("Unsupported VRS state type")

    record, outcome = _annotation_stream_record(
        SimpleNamespace(context_for=_broken), stream_variant, lambda ctx: _StubAnnotation()
    )

    assert outcome == "errored"
    assert record["error"] == {"type": "ValueError", "detail": "Unsupported VRS state type"}


def test_annotation_stream_record_serializes_a_successful_annotation(stream_variant):
    record, outcome = _record_for(stream_variant, lambda ctx: _StubAnnotation())

    assert outcome == "annotated"
    assert record == {"variant_urn": stream_variant.urn, "annotation": {"type": "Stub"}}


def test_annotation_stream_record_treats_a_null_annotation_as_unannotated(stream_variant):
    """A variant the annotation layer declines to annotate is an expected outcome, not a failure."""
    record, outcome = _record_for(stream_variant, lambda ctx: None)

    assert outcome == "unannotated"
    assert record == {"variant_urn": stream_variant.urn, "annotation": None}


def test_annotation_stream_record_treats_an_absent_context_as_unannotated(stream_variant):
    """No live mapping record at ``as_of`` means nothing to annotate, so the builder is never called."""
    record, outcome = _record_for(
        stream_variant, _annotation_raising(AssertionError("must not be called")), context=None
    )

    assert outcome == "unannotated"
    assert record == {"variant_urn": stream_variant.urn, "annotation": None}


def test_annotation_stream_record_treats_missing_mapping_data_as_unannotated(stream_variant):
    # Preserved deliberately: a missing mapping is an expected absence, and reporting it as an error would
    # tell consumers a variant failed when nothing went wrong.
    record, outcome = _record_for(
        stream_variant, _annotation_raising(MappingDataDoesntExistException("no post-mapped allele"))
    )

    assert outcome == "unannotated"
    assert "error" not in record
    assert record["annotation"] is None


@pytest.mark.parametrize(
    "exception",
    [
        # lib/annotation/study_result.py, on absent or malformed score data.
        KeyError("score"),
        TypeError("'NoneType' object is not subscriptable"),
        # lib/annotation/util.py, on an unrecognized VRS Allele state type.
        ValueError("Unsupported VRS state type"),
        IndexError("list index out of range"),
    ],
)
def test_annotation_stream_record_reports_any_other_failure_as_an_error(stream_variant, exception):
    record, outcome = _record_for(stream_variant, _annotation_raising(exception))

    assert outcome == "errored"
    assert record["variant_urn"] == stream_variant.urn
    assert record["annotation"] is None
    assert record["error"] == {"type": type(exception).__name__, "detail": str(exception)}


def test_annotation_stream_record_reports_a_serialization_failure_as_an_error(stream_variant):
    """An emitted object that no longer dumps is the shape-dependent failure this stream must survive.

    Commit 5c155f4d fixed exactly this: a required field combined with `exclude_none` produced an object
    that built successfully and then failed on the way out.
    """
    record, outcome = _record_for(stream_variant, lambda ctx: _UndumpableAnnotation())

    assert outcome == "errored"
    assert record["error"] == {"type": "ValueError", "detail": "Extension.value is required"}


########################################################################################################################
# Fetching gnomad variants for a score set
########################################################################################################################


def test_can_fetch_current_gnomad_variants_for_score_set(client, setup_router_db, session, data_provider, data_files):
    experiment = create_experiment(client)
    score_set = create_seq_score_set_with_variants(
        client, session, data_provider, experiment["urn"], data_files / "scores.csv"
    )
    # gnomAD variant id=1 (seeded by setup_router_db) links to the first variant's authoritative allele.
    variants = seed_csv_substrate(
        session,
        score_set,
        assay_level="genomic",
        hgvs_g="NC_000018.10:g.1A>G",
        gnomad_variant_ids=[1],
        annotate="first",
    )
    expected_urn = variants[0].urn
    expected_digest = f"csv-auth-{variants[0].id}"

    response = client.get(f"/api/v1/score-sets/{score_set['urn']}/gnomad-variants")
    assert response.status_code == 200
    assert response.headers["x-as-of"] == "current"

    response_data = response.json()
    assert len(response_data) == 1
    for gnomad_variant in response_data:
        variant_links = gnomad_variant.pop("variantLinks")
        assert len(variant_links) == 1
        assert variant_links[0]["variantUrn"] == expected_urn
        assert variant_links[0]["alleleDigest"] == expected_digest
        gnomad_variant_items = sorted(gnomad_variant.items())
        assert gnomad_variant_items == sorted(TEST_SAVED_GNOMAD_VARIANT.items())


def test_can_fetch_current_gnomad_variants_for_score_set_with_version(
    client, setup_router_db, session, data_provider, data_files
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set_with_variants(
        client, session, data_provider, experiment["urn"], data_files / "scores.csv"
    )
    seed_csv_substrate(
        session,
        score_set,
        assay_level="genomic",
        hgvs_g="NC_000018.10:g.1A>G",
        gnomad_variant_ids=[1],
        annotate="first",
    )

    response = client.get(f"/api/v1/score-sets/{score_set['urn']}/gnomad-variants?version={TEST_GNOMAD_DATA_VERSION}")
    assert response.status_code == 200

    response_data = response.json()
    assert len(response_data) == 1
    for gnomad_variant in response_data:
        variant_links = gnomad_variant.pop("variantLinks")
        assert len(variant_links) == 1
        gnomad_variant_items = sorted(gnomad_variant.items())
        assert gnomad_variant_items == sorted(TEST_SAVED_GNOMAD_VARIANT.items())


def test_cannot_fetch_current_gnomad_variants_for_score_set_with_nonexistent_version(
    client, setup_router_db, session, data_provider, data_files
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set_with_variants(
        client, session, data_provider, experiment["urn"], data_files / "scores.csv"
    )
    seed_csv_substrate(
        session,
        score_set,
        assay_level="genomic",
        hgvs_g="NC_000018.10:g.1A>G",
        gnomad_variant_ids=[1],
        annotate="first",
    )

    response = client.get(f"/api/v1/score-sets/{score_set['urn']}/gnomad-variants?version=nonexistent_version")
    assert response.status_code == 404

    response_data = response.json()
    assert "detail" in response_data
    assert (
        response_data["detail"]
        == f"No gnomad variants matching the provided filters associated with score set URN {score_set['urn']} were found"
    )


def test_cannot_fetch_gnomad_variants_for_nonexistent_score_set(
    client, setup_router_db, session, data_provider, data_files
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set_with_variants(
        client, session, data_provider, experiment["urn"], data_files / "scores.csv"
    )
    seed_csv_substrate(
        session,
        score_set,
        assay_level="genomic",
        hgvs_g="NC_000018.10:g.1A>G",
        gnomad_variant_ids=[1],
        annotate="first",
    )

    response = client.get(f"/api/v1/score-sets/{score_set['urn'] + 'xxx'}/gnomad-variants")

    assert response.status_code == 404
    response_data = response.json()
    assert f"score set with URN '{score_set['urn'] + 'xxx'}' not found" in response_data["detail"]


def test_cannot_fetch_gnomad_variants_for_score_set_when_none_exist(
    client, setup_router_db, session, data_provider, data_files
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set_with_variants(
        client, session, data_provider, experiment["urn"], data_files / "scores.csv"
    )

    response = client.get(f"/api/v1/score-sets/{score_set['urn']}/gnomad-variants")

    assert response.status_code == 404
    response_data = response.json()
    assert (
        f"No gnomad variants matching the provided filters associated with score set URN {score_set['urn']} were found"
        in response_data["detail"]
    )


def _seed_lean_mapping(session, variant_urn):
    """Give one variant a live coding-measured mapping record (with an assay-level HGVS) whose
    authoritative allele carries a digest + ClinGen id + a live VEP consequence, plus its canonical
    genomic projection sibling (shared ``projection_group``) and the protein apex — the full triple."""
    measured = GroupSpec(
        hgvs_c="NM_000546.6:c.1216G>A", hgvs_g="NC_000017.11:g.7676154C>T", hgvs_p="NP_000537.3:p.Ala406Thr"
    )
    seed_mapping_record(
        session,
        variant_urn,
        assay_level="cdna",
        hgvs_assay_level="NM_000546.6:c.1216G>A",
        alleles=[
            AlleleSpec(
                digest="cdna-digest",
                level="cdna",
                is_authoritative=True,
                clingen_allele_id="CA123",
                vep_consequence="missense_variant",
                group=measured,
            ),
            AlleleSpec(
                digest="gen-digest",
                level="genomic",
                hgvs_g="NC_000017.11:g.7676154C>T",
                group=measured,
            ),
            AlleleSpec(digest="prot-digest", level="protein", hgvs_p="NP_000537.3:p.Ala406Thr"),
        ],
    )


def test_get_lean_variants(client, session, data_provider, data_files, setup_router_db):
    experiment = create_experiment(client)
    score_set = create_seq_score_set_with_variants(
        client, session, data_provider, experiment["urn"], data_files / "scores.csv"
    )
    _seed_lean_mapping(session, f"{score_set['urn']}#1")

    response = client.get(f"/api/v1/score-sets/{score_set['urn']}/variants")

    assert response.status_code == 200
    records = response.json()
    # All three variants are returned, ordered by variant number.
    assert [r["variantUrn"] for r in records] == [f"{score_set['urn']}#{n}" for n in (1, 2, 3)]
    for record in records:
        LeanVariant.model_validate_json(json.dumps(record))

    mapped = records[0]
    assert mapped["score"] == 0.3
    assert mapped["consequence"] == "missense_variant"
    assert mapped["clingenAlleleId"] == "CA123"
    assert mapped["assayLevelDigest"] == "cdna-digest"
    # Submitted HGVS (from the uploaded CSV), each with its parsed block riding alongside.
    assert mapped["hgvsNt"] == {"hgvs": "c.1A>T", "position": 1, "ref": "A", "alt": "T"}
    assert mapped["hgvsPro"] == {"hgvs": "p.Thr1Ser", "position": 1, "ref": "Thr", "alt": "Ser"}
    # The mapped triple (reference frame): the measured slot named by assayLevel, its projection_group
    # genomic sibling, and the protein apex. mapped.cdna is the search key even here (measured at cdna).
    assert mapped["assayLevel"] == "cdna"
    assert mapped["mapped"]["cdna"] == {"hgvs": "NM_000546.6:c.1216G>A", "position": 1216, "ref": "G", "alt": "A"}
    assert mapped["mapped"]["genomic"] == {
        "hgvs": "NC_000017.11:g.7676154C>T",
        "position": 7676154,
        "ref": "C",
        "alt": "T",
    }
    assert mapped["mapped"]["protein"] == {
        "hgvs": "NP_000537.3:p.Ala406Thr",
        "position": 406,
        "ref": "Ala",
        "alt": "Thr",
    }

    # An unmapped variant keeps its submitted HGVS + score; the mapped fields are dropped (exclude_none),
    # and the mapped triple serializes empty (no slots) since none is populated.
    unmapped = records[1]
    assert unmapped["score"] == 1.0
    assert unmapped["hgvsNt"]["hgvs"] == "c.2C>T"
    for omitted in ("consequence", "clingenAlleleId", "assayLevelDigest", "assayLevel"):
        assert omitted not in unmapped
    assert unmapped["mapped"] == {}


def test_get_lean_variants_unknown_score_set_is_404(client, setup_router_db):
    response = client.get("/api/v1/score-sets/urn:mavedb:00000000-a-1/variants")
    assert response.status_code == 404


def test_get_lean_variants_echoes_as_of_header(client, session, data_provider, data_files, setup_router_db):
    experiment = create_experiment(client)
    score_set = create_seq_score_set_with_variants(
        client, session, data_provider, experiment["urn"], data_files / "scores.csv"
    )

    # Default is current — the resolved content-time is echoed for the client.
    current = client.get(f"/api/v1/score-sets/{score_set['urn']}/variants")
    assert current.status_code == 200
    assert current.headers["X-As-Of"] == "current"

    # An explicit as_of is accepted and echoed back; before mapping exists everything is unmapped.
    historical = client.get(f"/api/v1/score-sets/{score_set['urn']}/variants", params={"as_of": "2020-01-01T00:00:00Z"})
    assert historical.status_code == 200
    assert historical.headers["X-As-Of"] == "2020-01-01T00:00:00+00:00"
    assert all("assayLevelDigest" not in record for record in historical.json())


def test_get_lean_variants_other_user_cannot_read_private(client, session, data_provider, data_files, setup_router_db):
    """The endpoint gates on READ: a non-owner cannot read another user's private (unpublished) set."""
    experiment = create_experiment(client)
    score_set = create_seq_score_set_with_variants(
        client, session, data_provider, experiment["urn"], data_files / "scores.csv"
    )
    change_ownership(session, score_set["urn"], ScoreSetDbModel)

    response = client.get(f"/api/v1/score-sets/{score_set['urn']}/variants")

    assert response.status_code == 404
    assert f"score set with URN '{score_set['urn']}' not found" in response.json()["detail"]


def test_get_lean_variants_anonymous_cannot_read_private(
    anonymous_client, client, session, data_provider, data_files, setup_router_db
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set_with_variants(
        client, session, data_provider, experiment["urn"], data_files / "scores.csv"
    )
    change_ownership(session, score_set["urn"], ScoreSetDbModel)

    response = anonymous_client.get(f"/api/v1/score-sets/{score_set['urn']}/variants")

    assert response.status_code == 404


def test_get_lean_variants_anonymous_can_read_published(
    owner_client, anonymous_client, session, data_provider, data_files
):
    """A published score set is world-readable, so an anonymous caller gets the full lean set."""
    experiment = create_experiment(owner_client)
    score_set = create_seq_score_set_with_variants(
        owner_client, session, data_provider, experiment["urn"], data_files / "scores.csv"
    )
    published = publish_score_set(owner_client, score_set["urn"])

    response = anonymous_client.get(f"/api/v1/score-sets/{published['urn']}/variants")

    assert response.status_code == 200
    assert len(response.json()) == 3


def test_get_lean_variants_admin_can_read_private(
    admin_client, client, session, data_provider, data_files, setup_router_db
):
    experiment = create_experiment(client)
    score_set = create_seq_score_set_with_variants(
        client, session, data_provider, experiment["urn"], data_files / "scores.csv"
    )
    change_ownership(session, score_set["urn"], ScoreSetDbModel)

    response = admin_client.get(f"/api/v1/score-sets/{score_set['urn']}/variants")

    assert response.status_code == 200
    assert len(response.json()) == 3


def _seed_past_one_lean_batch(client, session):
    """A score set with one more variant than a lean-view batch holds, so the route streams at least two batches.

    Inserted directly rather than uploaded: the upload path would make every test that uses this take seconds.
    """
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set_db = session.scalars(select(ScoreSetDbModel).where(ScoreSetDbModel.urn == score_set["urn"])).one()
    count = LEAN_VARIANT_BATCH_SIZE + 1
    # A Core insert on the table: the ORM's bulk insert path takes seconds for this many rows.
    session.execute(
        insert(VariantDbModel.__table__),
        [
            {
                "urn": f"{score_set['urn']}#{n}",
                "scoreset_id": score_set_db.id,
                "data": {"score_data": {"score": n / 10}, "count_data": {}},
                "hgvs_nt": f"c.{n}A>T",
                # Every other variant has no protein HGVS, so exclude_none drops fields in both batches.
                "hgvs_pro": f"p.Thr{n}Ser" if n % 2 else None,
            }
            for n in range(1, count + 1)
        ],
    )
    score_set_db.num_variants = count
    session.commit()
    return score_set, count


def test_get_lean_variants_streamed_body_is_byte_identical_to_one_encoded_list(
    client, session, data_provider, data_files, setup_router_db
):
    score_set, count = _seed_past_one_lean_batch(client, session)
    _seed_lean_mapping(session, f"{score_set['urn']}#1")

    response = client.get(f"/api/v1/score-sets/{score_set['urn']}/variants")

    # The body the route built before it streamed: every record validated and encoded as one list.
    score_set_db = session.scalars(select(ScoreSetDbModel).where(ScoreSetDbModel.urn == score_set["urn"])).one()
    records = [r for batch in get_lean_score_set_variants(session, score_set_db) for r in batch]
    expected = _LEAN_VARIANTS.dump_json(
        _LEAN_VARIANTS.validate_python(records, from_attributes=True), by_alias=True, exclude_none=True
    )
    assert response.status_code == 200
    assert response.headers["content-type"] == "application/json"
    assert response.headers["x-as-of"] == "current"
    assert len(records) == count
    assert response.content == expected


def test_get_lean_variants_empty_score_set_streams_an_empty_array(client, session, setup_router_db):
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])

    response = client.get(f"/api/v1/score-sets/{score_set['urn']}/variants")

    assert response.status_code == 200
    assert response.content == b"[]"


def _get_streamed(client, path, on_body):
    """Run a GET through ``client``'s ASGI app with its credentials, calling ``on_body`` with each body chunk as
    it's sent.

    TestClient collects the whole body before returning, which hides whether a response streams.
    """
    app = client.app
    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": "GET",
        "scheme": "http",
        "path": path,
        "raw_path": path.encode(),
        "root_path": "",
        "query_string": b"",
        "headers": [
            (b"host", b"testserver"),
            *((name.lower().encode(), value.encode()) for name, value in client.auth_headers.items()),
        ],
        "client": ("testclient", 50000),
        "server": ("testserver", 80),
    }

    requested = False

    async def receive():
        nonlocal requested
        if not requested:
            requested = True
            return {"type": "http.request", "body": b"", "more_body": False}
        # The client stays connected; returning at once would spin the response's disconnect listener.
        await asyncio.Event().wait()

    async def send(message):
        if message["type"] == "http.response.body" and message.get("body"):
            on_body(message["body"])

    asyncio.run(app(scope, receive, send))


def _record_request_sessions(api_sessions):
    """Return a list that collects each request's database session as its transaction begins."""
    opened = []
    event.listen(api_sessions, "after_begin", lambda session, transaction, connection: opened.append(session))
    return opened


def test_get_lean_variants_sends_rows_before_the_last_row_is_read(client, session, api_sessions, setup_router_db):
    score_set, count = _seed_past_one_lean_batch(client, session)
    request_sessions = _record_request_sessions(api_sessions)

    # Each chunk, with whether the query's cursor still had rows to read when the chunk was sent.
    chunks = []

    def on_body(body):
        # pg_cursors lists only its own connection's cursors, so ask the request's.
        open_cursors = request_sessions[-1].execute(text("SELECT count(*) FROM pg_cursors")).scalar_one()
        chunks.append((body, open_cursors > 0))

    _get_streamed(client, f"/api/v1/score-sets/{score_set['urn']}/variants", on_body)

    first_rows, cursor_open = next((body, open_) for body, open_ in chunks if b"variantUrn" in body)
    # The first batch went out while the last row was still unread in the database.
    assert f'"{score_set["urn"]}#{LEAN_VARIANT_BATCH_SIZE}"'.encode() in first_rows
    assert f'"{score_set["urn"]}#{count}"'.encode() not in first_rows
    assert cursor_open
    records = json.loads(b"".join(body for body, _ in chunks))
    assert [r["variantUrn"] for r in records] == [f"{score_set['urn']}#{n}" for n in range(1, count + 1)]


def test_stream_lean_variants_stream_sent_logs_its_duration():
    with logging_context_scope() as context:
        assert b"".join(_stream_lean_variants([[]])) == b"[]"

    assert context["stream_duration_ns"] >= 0


def test_get_lean_variants_failure_mid_stream_never_closes_the_array(
    client, session, api_sessions, admin_session, setup_router_db
):
    score_set, _ = _seed_past_one_lean_batch(client, session)
    request_sessions = _record_request_sessions(api_sessions)

    sent = []

    def on_body(body):
        sent.append(body)
        if b"variantUrn" in body and sum(b"variantUrn" in b for b in sent) == 1:
            # The stream's database connection drops once the first batch is on the wire. Ending another
            # role's backend takes a superuser.
            stream_pid = request_sessions[-1].connection().connection.dbapi_connection.get_backend_pid()
            admin_session.execute(text("SELECT pg_terminate_backend(:pid)"), {"pid": stream_pid})

    # ConnectionDropped has a handler, so once the response has started Starlette re-raises it as a RuntimeError.
    with (
        patch("mavedb.lib.middleware.errors.send_slack_error") as slack_error,
        pytest.raises(RuntimeError, match="response already started") as raised,
    ):
        _get_streamed(client, f"/api/v1/score-sets/{score_set['urn']}/variants", on_body)

    assert isinstance(raised.value.__cause__, ConnectionDropped)
    assert isinstance(slack_error.call_args.kwargs["err"], ConnectionDropped)

    body = b"".join(sent)
    assert body.startswith(b"[")
    assert not body.endswith(b"]")
    with pytest.raises(json.JSONDecodeError):
        json.loads(body)


_CSV_ROUTE_NAMESPACES = {
    "scores": (["scores", "scores_custom"], False),
    "counts": (["counts"], False),
    "variants/data": (["scores"], True),
}


@pytest.mark.parametrize("path", list(_CSV_ROUTE_NAMESPACES))
def test_csv_routes_multi_batch_score_set_sends_every_row_as_the_whole_export(client, session, setup_router_db, path):
    score_set, count = _seed_past_one_lean_batch(client, session)
    assert count > CSV_BATCH_SIZE

    # Uncompressed: GZipMiddleware sends a multi-chunk body chunked, without a length.
    response = client.get(f"/api/v1/score-sets/{score_set['urn']}/{path}", headers={"Accept-Encoding": "identity"})

    score_set_db = session.scalars(select(ScoreSetDbModel).where(ScoreSetDbModel.urn == score_set["urn"])).one()
    namespaces, namespaced = _CSV_ROUTE_NAMESPACES[path]
    expected = get_score_set_variants_as_csv(session, score_set_db, namespaces, namespaced)
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/csv")
    assert response.text == expected
    assert int(response.headers["content-length"]) == len(response.content)
    accessions = [row["accession"] for row in csv.DictReader(io.StringIO(response.text))]
    assert accessions == [f"{score_set['urn']}#{n}" for n in range(1, count + 1)]


def test_get_score_set_scores_csv_multi_batch_score_set_reads_every_row_before_sending(
    client, session, setup_router_db
):
    score_set, count = _seed_past_one_lean_batch(client, session)

    # Whether the query's cursor still had rows to read when each chunk was sent.
    cursor_open_while_sending = []
    sent = []

    def on_body(body):
        sent.append(body)
        cursor_open_while_sending.append(session.execute(text("SELECT count(*) FROM pg_cursors")).scalar_one() > 0)

    _get_streamed(client, f"/api/v1/score-sets/{score_set['urn']}/scores", on_body)

    assert cursor_open_while_sending
    assert not any(cursor_open_while_sending)
    rows = list(csv.DictReader(io.StringIO(b"".join(sent).decode())))
    assert len(rows) == count


def test_get_score_set_scores_csv_holds_no_transaction_while_sending(client, session, setup_router_db):
    score_set, count = _seed_past_one_lean_batch(client, session)

    # Backends left idle inside a transaction while each chunk was sent: the state that
    # idle_in_transaction_session_timeout ends, however slowly the client reads.
    idle_in_transaction_while_sending = []
    sent = []

    def on_body(body):
        sent.append(body)
        with session.get_bind().connect() as other:
            idle_in_transaction_while_sending.append(
                other.execute(
                    text(
                        "SELECT count(*) FROM pg_stat_activity"
                        " WHERE datname = current_database() AND pid <> pg_backend_pid()"
                        " AND state = 'idle in transaction'"
                    )
                ).scalar_one()
            )

    _get_streamed(client, f"/api/v1/score-sets/{score_set['urn']}/scores", on_body)

    assert idle_in_transaction_while_sending
    assert not any(idle_in_transaction_while_sending)
    rows = list(csv.DictReader(io.StringIO(b"".join(sent).decode())))
    assert [row["accession"] for row in rows] == [f"{score_set['urn']}#{n}" for n in range(1, count + 1)]


def test_get_score_set_scores_csv_releases_the_build_slot_before_sending(client, session, setup_router_db, monkeypatch):
    score_set, _ = _seed_past_one_lean_batch(client, session)
    slots = threading.BoundedSemaphore(1)
    monkeypatch.setattr(build_limiter, "_slots", slots)
    monkeypatch.setattr(build_limiter, "CSV_BUILD_MIN_ROWS", 1)

    # Whether another build could have taken the slot while each chunk was sent.
    slot_free_while_sending = []

    def on_body(body):
        free = slots.acquire(blocking=False)
        if free:
            slots.release()
        slot_free_while_sending.append(free)

    _get_streamed(client, f"/api/v1/score-sets/{score_set['urn']}/scores", on_body)

    assert slot_free_while_sending
    assert all(slot_free_while_sending)


def test_csv_file_response_build_failure_raises_before_responding_and_frees_the_slot(session, monkeypatch):
    slots = threading.BoundedSemaphore(1)
    monkeypatch.setattr(build_limiter, "_slots", slots)
    monkeypatch.setattr(build_limiter, "CSV_BUILD_MIN_ROWS", 1)

    def failing_chunks():
        yield "accession,score\r\n"
        raise RuntimeError("the build failed partway")

    with pytest.raises(RuntimeError, match="the build failed partway"):
        _csv_file_response(session, 2, failing_chunks(), headers={})

    assert slots.acquire(blocking=False)


@pytest.mark.parametrize(
    "mock_publication_fetch",
    [
        [
            {"dbName": "PubMed", "identifier": f"{TEST_PUBMED_IDENTIFIER}"},
            {"dbName": "bioRxiv", "identifier": f"{TEST_BIORXIV_IDENTIFIER}"},
        ]
    ],
    indirect=["mock_publication_fetch"],
)
def test_publish_withholds_a_community_private_calibration_from_the_score_set_owner(
    session, data_provider, client, setup_router_db, data_files, mock_publication_fetch
):
    """Owning a score set does not entitle its owner to every calibration attached to it.

    A community calibration -- one contributed by someone who is not a contributor to the score set -- is
    readable only by its own creator while private. The owner-facing mutation endpoints returned the score
    set wholesale, so publishing handed the owner a calibration they cannot fetch directly.
    """
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")
    calibration = create_test_score_calibration_in_score_set_via_client(
        client, score_set["urn"], deepcamelize(TEST_BRNICH_SCORE_CALIBRATION_RANGE_BASED)
    )

    calibration_item = session.query(ScoreCalibrationDbModel).filter_by(urn=calibration["urn"]).one()
    calibration_item.investigator_provided = False
    session.commit()
    change_ownership(session, calibration["urn"], ScoreCalibrationDbModel)

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None):
        published = publish_score_set(client, score_set["urn"])

    assert (published.get("scoreCalibrations") or []) == []


@pytest.mark.parametrize(
    "mock_publication_fetch",
    [
        [
            {"dbName": "PubMed", "identifier": f"{TEST_PUBMED_IDENTIFIER}"},
            {"dbName": "bioRxiv", "identifier": f"{TEST_BIORXIV_IDENTIFIER}"},
        ]
    ],
    indirect=["mock_publication_fetch"],
)
def test_publish_returns_the_owners_own_private_calibration(
    session, data_provider, client, setup_router_db, data_files, mock_publication_fetch
):
    """The filter withholds only what a calibration's own READ rule withholds."""
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, data_files / "scores.csv")
    calibration = create_test_score_calibration_in_score_set_via_client(
        client, score_set["urn"], deepcamelize(TEST_BRNICH_SCORE_CALIBRATION_RANGE_BASED)
    )

    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None):
        published = publish_score_set(client, score_set["urn"])

    assert [c["urn"] for c in (published.get("scoreCalibrations") or [])] == [calibration["urn"]]


def test_patch_with_invalid_data_on_unreadable_score_set_is_404(session, client, setup_router_db):
    """Validation errors echo the stored record, so a caller who may not update the score set must be
    refused before validation: a 422 here would confirm that a private score set exists."""
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"])
    change_ownership(session, score_set["urn"], ScoreSetDbModel)

    response = client.patch(f"/api/v1/score-sets-with-variants/{score_set['urn']}", data={"title": json.dumps(None)})

    assert response.status_code == 404


def test_meta_analyses_are_listed_only_to_callers_who_may_read_them(
    owner_client, outsider_client, anonymous_client, session, data_provider, data_files
):
    """Anyone may start a meta-analysis of a published score set, so the score set must not name a private
    one to callers who can't read it."""
    experiment = create_experiment(owner_client)
    score_set = create_seq_score_set(owner_client, experiment["urn"])
    score_set = mock_worker_variant_insertion(
        owner_client, session, data_provider, score_set, data_files / "scores.csv"
    )
    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None):
        published = publish_score_set(owner_client, score_set["urn"])

    meta_analysis = create_seq_score_set(
        outsider_client, None, update={"title": "Private meta-analysis", "metaAnalyzesScoreSetUrns": [published["urn"]]}
    )
    assert outsider_client.get(f"/api/v1/score-sets/{published['urn']}").json()["metaAnalyzedByScoreSetUrns"] == [
        meta_analysis["urn"]
    ]

    assert owner_client.get(f"/api/v1/score-sets/{published['urn']}").json()["metaAnalyzedByScoreSetUrns"] == []
    assert anonymous_client.get(f"/api/v1/score-sets/{published['urn']}").json()["metaAnalyzedByScoreSetUrns"] == []
    experiment_score_sets = anonymous_client.get(
        f"/api/v1/experiments/{published['experiment']['urn']}/score-sets"
    ).json()
    assert [ss["metaAnalyzedByScoreSetUrns"] for ss in experiment_score_sets] == [[]]


def test_official_collections_list_only_readable_collections_and_members(
    owner_client, anonymous_client, session, data_provider, data_files
):
    """An official collection badges every member, so a public record's response must not reveal the private
    members it shares a badge with, or a private badge collection at all."""
    experiment = create_experiment(owner_client)
    score_set = create_seq_score_set(owner_client, experiment["urn"])
    score_set = mock_worker_variant_insertion(
        owner_client, session, data_provider, score_set, data_files / "scores.csv"
    )
    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None):
        published = publish_score_set(owner_client, score_set["urn"])
    published_experiment_urn = published["experiment"]["urn"]
    private_score_set = create_seq_score_set(owner_client, published_experiment_urn)
    private_experiment = create_experiment(owner_client)

    public_badge = create_collection(owner_client)
    private_badge = create_collection(owner_client)
    for collection, private in ((public_badge, False), (private_badge, True)):
        for member in (published, private_score_set):
            response = owner_client.post(
                f"/api/v1/collections/{collection['urn']}/score-sets", json={"score_set_urn": member["urn"]}
            )
            assert response.status_code == 200, response.text
        for experiment_urn in (published_experiment_urn, private_experiment["urn"]):
            response = owner_client.post(
                f"/api/v1/collections/{collection['urn']}/experiments", json={"experiment_urn": experiment_urn}
            )
            assert response.status_code == 200, response.text
        session.query(CollectionDbModel).filter(CollectionDbModel.urn == collection["urn"]).update(
            {"badge_name": "Badge", "private": private}
        )
    session.commit()

    def members(collections):
        return {c["urn"]: (sorted(c["scoreSetUrns"]), sorted(c["experimentUrns"])) for c in collections}

    everything = (
        sorted([published["urn"], private_score_set["urn"]]),
        sorted([published_experiment_urn, private_experiment["urn"]]),
    )
    owner_view = owner_client.get(f"/api/v1/score-sets/{published['urn']}").json()
    assert members(owner_view["officialCollections"]) == {
        public_badge["urn"]: everything,
        private_badge["urn"]: everything,
    }

    anonymous_view = anonymous_client.get(f"/api/v1/score-sets/{published['urn']}").json()
    experiment_view = anonymous_client.get(f"/api/v1/experiments/{published_experiment_urn}").json()
    experiment_list = anonymous_client.get("/api/v1/experiments/").json()

    expected = {public_badge["urn"]: ([published["urn"]], [published_experiment_urn])}
    assert members(anonymous_view["officialCollections"]) == expected
    assert members(anonymous_view["experiment"]["officialCollections"]) == expected
    assert members(experiment_view["officialCollections"]) == expected
    assert [members(e["officialCollections"]) for e in experiment_list] == [expected]


def test_existing_variant_dataframe_is_what_an_upload_of_those_columns_would_have_produced():
    """Re-uploading one of a score set's files rebuilds the other from its stored variants."""
    variants = [
        VariantDbModel(
            urn="urn:mavedb:00000001-a-1#1",
            hgvs_nt="c.1A>G",
            hgvs_pro=None,
            hgvs_splice=None,
            data={"score_data": {"score": 0.5, "se": "NA"}, "count_data": {"c_0": 3}},
        ),
        VariantDbModel(
            urn="urn:mavedb:00000001-a-1#2",
            hgvs_nt="c.2A>G",
            hgvs_pro="p.Thr2Ala",
            hgvs_splice=None,
            data={"score_data": {"score": -1.0}},
        ),
    ]

    scores = _existing_variant_dataframe(variants, "scores", ["score", "se"])

    assert list(scores.columns) == ["hgvs_nt", "hgvs_splice", "hgvs_pro", "score", "se"]
    assert scores["hgvs_nt"].tolist() == ["c.1A>G", "c.2A>G"]
    assert scores["hgvs_pro"].isna().tolist() == [True, False]
    assert scores["score"].tolist() == ["0.5", "-1.0"]
    # Missing and NA-valued cells both come back as NaN, as a parsed upload's would.
    assert scores["hgvs_splice"].isna().all()
    assert scores["se"].isna().all()

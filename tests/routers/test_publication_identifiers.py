# ruff: noqa: E402

import pytest  # noqa: F401
from sqlalchemy import delete, select

arq = pytest.importorskip("arq")
cdot = pytest.importorskip("cdot")
fastapi = pytest.importorskip("fastapi")

from unittest.mock import patch

from mavedb.models.publication_identifier import PublicationIdentifier
from tests.helpers.constants import TEST_BIORXIV_IDENTIFIER, TEST_PUBMED_IDENTIFIER, TEST_PUBMED_PUBLICATION
from tests.helpers.util.experiment import create_experiment
from tests.helpers.util.score_set import create_seq_score_set, publish_score_set
from tests.helpers.util.variant import mock_worker_variant_insertion

# TODO(#497): Expand test coverage for publication identifier routes.

# A publication shows only through a record that cites it, and MaveDB fetches it the first time it's cited.
CITES_TEST_PUBMED_PUBLICATION = pytest.mark.parametrize(
    "mock_publication_fetch", [{"dbName": "PubMed", "identifier": TEST_PUBMED_IDENTIFIER}], indirect=True
)


def _publish_citing(client, session, data_provider, tmp_path, publications):
    """Publish a score set that cites ``publications``.

    These routes don't sign the caller in, so they show only publications that public records cite.
    """
    # TODO(#1030): A scenario template replaces the direct variant write in mock_worker_variant_insertion.
    scores_csv = tmp_path / "scores.csv"
    scores_csv.write_text("hgvs_nt,hgvs_pro,score\nc.1A>T,p.Thr1Ser,0.3\nc.2C>T,p.Thr1Met,1.0\n")
    experiment = create_experiment(client)
    score_set = create_seq_score_set(client, experiment["urn"], {"secondaryPublicationIdentifiers": publications})
    score_set = mock_worker_variant_insertion(client, session, data_provider, score_set, scores_csv)
    with patch.object(arq.ArqRedis, "enqueue_job", return_value=None):
        publish_score_set(client, score_set["urn"])


@pytest.mark.parametrize(
    "mock_publication_fetch",
    [
        [
            {"dbName": "PubMed", "identifier": TEST_PUBMED_IDENTIFIER},
            {"dbName": "bioRxiv", "identifier": TEST_BIORXIV_IDENTIFIER},
        ]
    ],
    indirect=True,
)
def test_show_publication_identifiers_multiple_exist(
    client, session, data_provider, tmp_path, setup_router_db, mock_publication_fetch
):
    """
    Test the endpoint for listing publication identifiers when multiple exist.
    """
    _publish_citing(client, session, data_provider, tmp_path, mock_publication_fetch)

    response = client.get("/api/v1/publication-identifiers/journals")

    # Assert the response
    assert response.status_code == 200
    # PubMed's record names its journal; a bioRxiv preprint's journal is "Preprint".
    assert response.json() == sorted([TEST_PUBMED_PUBLICATION["publication_journal"], "Preprint"])


@CITES_TEST_PUBMED_PUBLICATION
def test_show_publication_journals_one_exists(
    client, session, data_provider, tmp_path, setup_router_db, mock_publication_fetch
):
    """
    Test the endpoint for listing publication journals when one exists.
    """
    _publish_citing(client, session, data_provider, tmp_path, [mock_publication_fetch])

    # Call the API endpoint
    response = client.get("/api/v1/publication-identifiers/journals")

    # Assert the response
    assert response.status_code == 200
    assert response.json() == [TEST_PUBMED_PUBLICATION["publication_journal"]]


@CITES_TEST_PUBMED_PUBLICATION
def test_show_publication_journals_none_type_journal(client, setup_router_db, session, mock_publication_fetch):
    """
    Test the endpoint for listing publication journals when one is of type None.
    """
    create_experiment(client, {"secondaryPublicationIdentifiers": [mock_publication_fetch]})
    item = session.scalars(select(PublicationIdentifier)).one()
    item.publication_journal = None
    session.add(item)
    session.commit()

    # Call the API endpoint
    response = client.get("/api/v1/publication-identifiers/journals")

    # Assert the response
    assert response.status_code == 200
    assert response.json() == []


def test_show_publication_journals_none_exist(client, setup_router_db, session):
    """
    Test the endpoint for listing publication journals when none are available.
    """
    session.execute(delete(PublicationIdentifier))
    session.commit()

    # Call the API endpoint
    response = client.get("/api/v1/publication-identifiers/journals")

    # Assert the response
    assert response.status_code == 200
    assert response.json() == []


def test_search_publications_by_identifier_and_db_other_database_not_found(client, setup_router_db):
    response = client.get(f"/api/v1/publication-identifiers/search/bioRxiv/{TEST_PUBMED_PUBLICATION['identifier']}")

    assert response.status_code == 404


@CITES_TEST_PUBMED_PUBLICATION
def test_search_publications_by_identifier_and_db_matching_database_found(
    client, session, data_provider, tmp_path, setup_router_db, mock_publication_fetch
):
    _publish_citing(client, session, data_provider, tmp_path, [mock_publication_fetch])

    response = client.get(f"/api/v1/publication-identifiers/search/PubMed/{TEST_PUBMED_PUBLICATION['identifier']}")

    assert response.status_code == 200
    assert [(item["identifier"], item["dbName"]) for item in response.json()] == [
        (TEST_PUBMED_PUBLICATION["identifier"], "PubMed")
    ]

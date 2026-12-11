# ruff: noqa: E402

"""Citing publications under the row-level security policy on ``publication_identifiers`` (#945, #809).

The requests run as the api's login with the caller's principal, with RLS enabled on the publications, the
citation tables and the records they read, so a publication is visible only when a record the caller can see
cites it.
"""

from contextlib import contextmanager

import pytest
from sqlalchemy import func, select, text

arq = pytest.importorskip("arq")
cdot = pytest.importorskip("cdot")
fastapi = pytest.importorskip("fastapi")

from mavedb.db.principal import bind_principal
from mavedb.lib.types.authentication import UserData
from mavedb.models.publication_identifier import PublicationIdentifier
from mavedb.models.score_set import ScoreSet
from mavedb.models.user import User
from tests.helpers.constants import TEST_BIORXIV_IDENTIFIER, TEST_PUBMED_IDENTIFIER, TEST_PUBMED_PUBLICATION, TEST_USER
from tests.helpers.util.experiment import create_experiment
from tests.helpers.util.score_set import create_seq_score_set
from tests.helpers.util.user import change_ownership

# The publications, everything that cites them, and the records the citations' policies read.
ENFORCING = (
    "publication_identifiers",
    "scoreset_publication_identifiers",
    "experiment_publication_identifiers",
    "score_calibration_publication_identifiers",
    "scoresets",
    "experiments",
    "experiment_sets",
    "score_calibrations",
)


@pytest.fixture
def enforcing(session, setup_router_db):
    """Return a context manager that sets RLS on ``ENFORCING`` while it's open, and restores what it found.

    Requests run as the api's login with the caller's principal either way. Pass ``False`` for the state without
    the policy, which the suite's RLS-enabled run (#992) doesn't otherwise have.
    """

    def rls_state() -> dict[str, bool]:
        return dict(
            session.execute(
                text(
                    "SELECT relname, relrowsecurity FROM pg_class WHERE relnamespace = 'public'::regnamespace AND relname = ANY(:tables)"
                ),
                {"tables": list(ENFORCING)},
            ).all()
        )

    def set_rls(state: dict[str, bool]) -> None:
        for table, enabled in state.items():
            session.execute(text(f"ALTER TABLE {table} {'ENABLE' if enabled else 'DISABLE'} ROW LEVEL SECURITY"))
        session.commit()

    @contextmanager
    def rls(on: bool = True):
        found = rls_state()
        set_rls(dict.fromkeys(ENFORCING, on))
        try:
            yield
        finally:
            set_rls(found)

    return rls


@pytest.fixture
def rows_visible_to_caller(api_sessions, session, setup_router_db):
    """Return ``publication_rows`` as ``TEST_USER``'s requests see them, read as the api's login.

    Each read is its own transaction, so it holds no lock that would stop ``enforcing`` turning RLS off.
    """
    caller = session.scalars(select(User).filter_by(username=TEST_USER["username"])).one()

    def read(db_name, identifier):
        with api_sessions() as caller_session:
            bind_principal(caller_session, UserData(caller, []))
            return publication_rows(caller_session, db_name, identifier)

    return read


def publication_rows(session, db_name, identifier):
    return session.scalars(select(PublicationIdentifier).filter_by(db_name=db_name, identifier=identifier)).all()


def cited_keys(score_set):
    return [
        (publication["dbName"], publication["identifier"]) for publication in score_set["primaryPublicationIdentifiers"]
    ]


@pytest.mark.parametrize(
    "mock_publication_fetch",
    [({"dbName": "PubMed", "identifier": f"{TEST_PUBMED_IDENTIFIER}"})],
    indirect=["mock_publication_fetch"],
)
def test_cite_publication_cited_only_by_another_users_private_record_reuses_it(
    client, session, rows_visible_to_caller, enforcing, mock_publication_fetch
):
    publication = {"dbName": "PubMed", "identifier": TEST_PUBMED_IDENTIFIER}
    experiment = create_experiment(client)
    others = create_seq_score_set(client, experiment["urn"], update={"primaryPublicationIdentifiers": [publication]})
    change_ownership(session, others["urn"], ScoreSet)
    (stored,) = publication_rows(session, "PubMed", TEST_PUBMED_IDENTIFIER)

    with enforcing():
        assert rows_visible_to_caller("PubMed", TEST_PUBMED_IDENTIFIER) == []
        score_set = create_seq_score_set(
            client, experiment["urn"], update={"primaryPublicationIdentifiers": [publication]}
        )

    assert [row.id for row in publication_rows(session, "PubMed", TEST_PUBMED_IDENTIFIER)] == [stored.id]
    assert score_set["primaryPublicationIdentifiers"][0]["id"] == stored.id


@pytest.mark.parametrize(
    "mock_publication_fetch",
    [({"dbName": "bioRxiv", "identifier": f"{TEST_BIORXIV_IDENTIFIER}"})],
    indirect=["mock_publication_fetch"],
)
def test_cite_publication_new_to_mavedb_stores_and_cites_it(client, session, enforcing, mock_publication_fetch):
    experiment = create_experiment(client)

    with enforcing():
        score_set = create_seq_score_set(
            client,
            experiment["urn"],
            update={"primaryPublicationIdentifiers": [{"dbName": "bioRxiv", "identifier": TEST_BIORXIV_IDENTIFIER}]},
        )

    assert cited_keys(score_set) == [("bioRxiv", TEST_BIORXIV_IDENTIFIER)]
    assert len(publication_rows(session, "bioRxiv", TEST_BIORXIV_IDENTIFIER)) == 1


@pytest.mark.parametrize(
    "mock_publication_fetch",
    [({"dbName": "bioRxiv", "identifier": f"{TEST_BIORXIV_IDENTIFIER}"})],
    indirect=["mock_publication_fetch"],
)
def test_cite_new_publication_in_both_lists_fetches_it_once(
    client, session, enforcing, mock_publication_fetch, requests_mock
):
    """The row stored for one list stays hidden until its citation commits, so the lists must resolve together."""
    publication = {"dbName": "bioRxiv", "identifier": TEST_BIORXIV_IDENTIFIER}
    experiment = create_experiment(client)
    requests_mock.reset_mock()

    with enforcing():
        score_set = create_seq_score_set(
            client,
            experiment["urn"],
            update={"primaryPublicationIdentifiers": [publication], "secondaryPublicationIdentifiers": [publication]},
        )

    assert requests_mock.call_count == 1
    assert cited_keys(score_set) == [("bioRxiv", TEST_BIORXIV_IDENTIFIER)]


@pytest.mark.parametrize(
    "mock_publication_fetch",
    [({"dbName": "PubMed", "identifier": f"{TEST_PUBMED_IDENTIFIER}"})],
    indirect=["mock_publication_fetch"],
)
def test_search_external_publication_hidden_matches_publication_not_in_mavedb(
    client, session, enforcing, mock_publication_fetch
):
    def search():
        response = client.post("/api/v1/publication-identifiers/search-external", json={"text": TEST_PUBMED_IDENTIFIER})
        assert response.status_code == 200
        return response.json()

    # A stored row cited by nothing, so the policy hides it. Without the policy, its stored metadata shows.
    session.add(PublicationIdentifier(**{**TEST_PUBMED_PUBLICATION, "title": "Stored, not fetched"}))
    session.commit()
    with enforcing(False):
        visible = search()
    with enforcing():
        hidden = search()
    session.execute(PublicationIdentifier.__table__.delete())
    session.commit()
    absent = search()

    assert hidden == absent
    assert visible != absent
    assert session.scalar(select(func.count()).select_from(PublicationIdentifier)) == 0

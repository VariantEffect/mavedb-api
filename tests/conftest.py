import logging  # noqa: F401
import os
import subprocess
import sys
import time
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from unittest import mock

import email_validator
import pytest
import pytest_postgresql
import pytest_socket
from pytest_postgresql import factories
from sqlalchemy import URL, create_engine, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import NullPool

# Set cache backend to memory for all tests BEFORE any mavedb modules are imported
# This ensures ClinGen API caching uses in-memory cache instead of Redis during tests
os.environ.setdefault("CLINGEN_CACHE_BACKEND", "memory")

from mavedb.db.bootstrap import bootstrap_cluster, bootstrap_database
from mavedb.db.errors import translate_database_errors
from mavedb.db.rls import API_ROLE, MIGRATE_ROLE, OWNER_ROLE, RELATIONS, WORKER_ROLE, ApiAccess
from mavedb.lib.logging.context import set_strict_collisions
from mavedb.models import *  # noqa: F403
from mavedb.models.experiment import Experiment
from mavedb.models.experiment_set import ExperimentSet
from mavedb.models.license import License
from mavedb.models.mapped_variant import MappedVariant
from mavedb.models.publication_identifier import PublicationIdentifier
from mavedb.models.score_set import ScoreSet
from mavedb.models.score_set_publication_identifier import ScoreSetPublicationIdentifierAssociation
from mavedb.models.taxonomy import Taxonomy
from mavedb.models.user import Role, User, UserRole
from mavedb.models.variant import Variant
from tests.helpers.constants import (
    ADMIN_USER,
    EXTRA_USER,
    TEST_BRNICH_SCORE_CALIBRATION_RANGE_BASED,
    TEST_INACTIVE_LICENSE,
    TEST_LICENSE,
    TEST_PATHOGENICITY_SCORE_CALIBRATION,
    TEST_PUBMED_IDENTIFIER,
    TEST_SAVED_TAXONOMY,
    TEST_USER,
    TEST_VALID_POST_MAPPED_VRS_ALLELE_VRS2_X,
    TEST_VALID_PRE_MAPPED_VRS_ALLELE_VRS2_X,
    VALID_EXPERIMENT_SET_URN,
    VALID_EXPERIMENT_URN,
    VALID_SCORE_SET_URN,
    VALID_VARIANT_URN,
)

sys.path.append(".")

# Attempt to import optional top level fixtures. If the modules they depend on are not installed,
# we won't have access to our full fixture suite and only a limited subset of tests can be run.
try:
    from tests.conftest_optional import *  # noqa: F401, F403

except ModuleNotFoundError:
    pass

# needs the pytest_postgresql plugin installed
assert pytest_postgresql.factories

# Allow the @test domain name through our email validator.
email_validator.TEST_ENVIRONMENT = True


# Lets tests log in as each role over a real connection. The bootstrap never sets a password, so the test
# harness does, on the test cluster only.
TEST_ROLE_PASSWORD = "mavedb-test-only"

REPO_ROOT = Path(__file__).resolve().parent.parent

SEEDED_TABLES = ("controlled_keywords", "licenses", "mondo_terms", "roles")
"""Tables the baseline migration fills with vocabulary, emptied in the test template."""

_enable_rls = os.environ.get("MAVEDB_TEST_ENABLE_RLS", "")
if _enable_rls not in ("", "1"):
    raise ValueError(f"MAVEDB_TEST_ENABLE_RLS must be 1 or unset, not {_enable_rls!r}")
ENABLE_RLS = _enable_rls == "1"
"""Build the test template with row-level security enabled on every guarded table (#992)."""


def _bootstrap_cluster(engine):
    """
    Bootstrap the PostgreSQL cluster with the necessary roles and grants.

    This function attempts to create or alter the required roles for the MaveDB cluster,
    retrying up to 5 times in case of concurrent modifications by other test runs.

    Parameters
    ----------
    engine : sqlalchemy.engine.Engine
        An SQLAlchemy engine connected to the PostgreSQL cluster.

    Raises
    ------
    sqlalchemy.exc.DBAPIError
        If the role creation or alteration fails after 5 attempts.
    """
    for attempt in range(5):
        try:
            with engine.begin() as conn:
                bootstrap_cluster(conn)
                unset = conn.execute(
                    text("SELECT rolname FROM pg_authid WHERE rolname = ANY(:roles) AND rolpassword IS NULL"),
                    {"roles": [OWNER_ROLE, MIGRATE_ROLE, WORKER_ROLE, API_ROLE]},
                ).scalars()
                for role in unset:
                    conn.execute(text(f"ALTER ROLE {role} PASSWORD '{TEST_ROLE_PASSWORD}'"))
            return
        except DBAPIError:
            if attempt == 4:
                raise
            time.sleep(0.2 * (attempt + 1))


def _load_schema(host, port, user, dbname, password):
    """Build the schema once into the server's template database, which each test's database is cloned from.

    It's built the way a deployed database is: the roles and the database's grants first, then
    ``alembic upgrade head`` as the migration role, which applies the grants after the last migration. Clones
    inherit the grants and default privileges.
    """
    engine = create_engine(
        URL.create("postgresql+psycopg2", username=user, password=password, host=host, port=port, database=dbname),
        poolclass=NullPool,
    )
    _bootstrap_cluster(engine)
    with engine.begin() as conn:
        bootstrap_database(conn)
    engine.dispose()

    migrate_env = {
        **os.environ,
        "DB_HOST": str(host),
        "DB_PORT": str(port),
        "DB_DATABASE_NAME": dbname,
        "DB_USERNAME": MIGRATE_ROLE,
        "DB_PASSWORD": TEST_ROLE_PASSWORD,
    }
    subprocess.run([sys.executable, "-m", "alembic", "upgrade", "head"], cwd=REPO_ROOT, env=migrate_env, check=True)

    # The fixtures add the vocabulary each test needs, so clear what the baseline migration seeds. A table a
    # later migration seeds fails its fixtures' inserts until it's listed here.
    engine = create_engine(
        URL.create(
            "postgresql+psycopg2",
            username=MIGRATE_ROLE,
            password=TEST_ROLE_PASSWORD,
            host=host,
            port=port,
            database=dbname,
        ),
        poolclass=NullPool,
    )
    with engine.begin() as conn:
        conn.execute(text(f"TRUNCATE {', '.join(SEEDED_TABLES)} RESTART IDENTITY CASCADE"))
        if ENABLE_RLS:
            _enable_row_level_security(conn)
    engine.dispose()


def _enable_row_level_security(conn) -> None:
    """Enable row-level security on every guarded table, as #878 will in production (#992)."""
    guarded = [name for name, relation in RELATIONS.items() if relation.api is ApiAccess.GUARDED]
    tables = conn.execute(
        text(
            "SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname = 'public' AND c.relkind IN ('r', 'p') AND c.relname = ANY(:names)"
        ),
        {"names": guarded},
    ).scalars()
    for table in tables:
        conn.execute(text(f"ALTER TABLE {table} ENABLE ROW LEVEL SECURITY"))


# With MAVEDB_TEST_DB_PORT set (bin/t sets it when bin/test-db is running), tests use that tmpfs-backed
# server instead of starting one in $TMPDIR, keeping per-test database churn off the host filesystem.
# The run id keeps concurrent runs against the shared server from colliding on database names; it is
# set before xdist starts its workers so they all inherit the same one.
if os.environ.get("MAVEDB_TEST_DB_PORT"):
    _run_id = os.environ.setdefault("MAVEDB_TEST_RUN_ID", os.urandom(4).hex())
    postgresql_server = factories.postgresql_noproc(
        host="127.0.0.1",
        port=os.environ["MAVEDB_TEST_DB_PORT"],
        user="postgres",
        password="postgres",
        dbname=f"mavedb_test_{_run_id}",
        load=[_load_schema],
    )
else:
    postgresql_server = factories.postgresql_proc(load=[_load_schema])

postgresql = factories.postgresql("postgresql_server")


def pytest_runtest_setup(item):
    # Only block sockets for tests not marked with 'network'
    if "network" not in item.keywords:
        try:
            pytest_socket.socket_allow_hosts(["localhost", "127.0.0.1", "::1"], allow_unix_socket=True)
        except ImportError:
            pass

    else:
        try:
            pytest_socket.enable_socket()
        except ImportError:
            pass


@pytest.fixture(autouse=True, scope="session")
def strict_logging_context():
    """Fail on a logging-context collision, which production only records in ``context_collisions``."""
    set_strict_collisions(True)
    yield
    set_strict_collisions(False)


def _url(postgresql, username: str, password: str | None) -> URL:
    return URL.create(
        "postgresql+psycopg2",
        username=username,
        password=password,
        host=postgresql.info.host,
        port=postgresql.info.port,
        database=postgresql.info.dbname,
    )


@pytest.fixture()
def session(postgresql):
    """The test's own session, logged in as the migration role, which acts as the owner of every table.

    It sets up and inspects data the way a migration or deploy step would: it sees every row, and row-level
    security doesn't apply to it. Requests run on their own ``mavedb_api`` connections (``api_sessions``), so
    they see only what this session has committed, and a lock it holds blocks them.
    """
    # Un-comment this line to log all database queries:
    # logging.getLogger("sqlalchemy.engine").setLevel(logging.INFO)

    # The database is a fresh clone of the schema template and is dropped after the test, so there's
    # no create_all or drop_all here. A pooled engine reuses one connection across commits instead of
    # reconnecting after each; under xdist, reconnecting overwhelms Docker's port forwarding.
    # hide_parameters matches the production engine, so tests see the same exception text it produces.
    engine = create_engine(_url(postgresql, MIGRATE_ROLE, TEST_ROLE_PASSWORD), echo=False, hide_parameters=True)
    translate_database_errors(engine)
    session = sessionmaker(autocommit=False, autoflush=False, bind=engine)()

    try:
        yield session
    finally:
        session.close()
        engine.dispose()


@pytest.fixture
def api_sessions(postgresql):
    """A sessionmaker logged in as the api's role, configured like production's ``SessionLocal``."""
    engine = create_engine(_url(postgresql, API_ROLE, TEST_ROLE_PASSWORD), hide_parameters=True)
    translate_database_errors(engine)
    yield sessionmaker(autocommit=False, autoflush=False, bind=engine)
    engine.dispose()


@pytest.fixture
def admin_session(postgresql):
    """A superuser session, for the few setups no application role may run, such as creating a role.

    Never make a request's assertions depend on it: anything it can do, the deployed api can't.
    """
    engine = create_engine(
        _url(postgresql, postgresql.info.user, postgresql.info.password or None),
        poolclass=NullPool,
        hide_parameters=True,
    )
    translate_database_errors(engine)
    session = sessionmaker(autocommit=False, autoflush=False, bind=engine)()
    try:
        yield session
    finally:
        session.close()
        engine.dispose()


@pytest.fixture
def login_as(postgresql):
    """Return a factory for engines that log in to the test database as a given role, on real connections."""
    engines = []

    def _login(role: str, database: str | None = None):
        engine = create_engine(
            URL.create(
                "postgresql+psycopg2",
                username=role,
                password=TEST_ROLE_PASSWORD,
                host=postgresql.info.host,
                port=postgresql.info.port,
                database=database or postgresql.info.dbname,
            ),
            poolclass=NullPool,
        )
        engines.append(engine)
        return engine

    yield _login
    for engine in engines:
        engine.dispose()


@pytest.fixture
def db_session_fixture(session):
    @contextmanager
    def _db_session_cm():
        yield session

    return _db_session_cm


# ALL locations which use the db_session fixture need to be patched to use
# the test version.
@pytest.fixture
def patch_db_session_ctxmgr(db_session_fixture):
    """Patches all known locations of the db_session fixture to use the test version.

    To use this fixture, add it to the pytestmark list of a test module:
    pytestmark = pytest.mark.usefixtures("patch_db_session_ctxmgr")

    If you see an error about a test being unable to connect to the database, you
    likely need to add another patch here for the module that is trying to use
    db_session or include the above mark in your test module.
    """
    with (
        mock.patch("mavedb.db.session.db_session", db_session_fixture),
        mock.patch("mavedb.worker.lib.decorators.utils.db_session", db_session_fixture),
        # Add other modules that use db_session here as needed
    ):
        yield


@pytest.fixture
def setup_lib_db(session):
    """
    Sets up the lib test db with a user, reference, and license. Its more straightforward to use
    the well tested client methods to insert experiments and score sets to the db for testing.
    """
    db = session
    db.add(User(**TEST_USER))
    db.add(User(**EXTRA_USER))
    db.add(User(**ADMIN_USER, role_objs=[Role(name=UserRole.admin)]))
    db.add(Taxonomy(**TEST_SAVED_TAXONOMY))
    db.add(License(**TEST_LICENSE))
    db.add(License(**TEST_INACTIVE_LICENSE))
    db.commit()


@pytest.fixture
def mock_user():
    mv = mock.Mock(spec=User)
    mv.username = TEST_USER["username"]
    return mv


@pytest.fixture
def mock_publication():
    mv = mock.Mock(spec=PublicationIdentifier)
    mv.identifier = TEST_PUBMED_IDENTIFIER
    mv.url = f"http://www.ncbi.nlm.nih.gov/pubmed/{TEST_PUBMED_IDENTIFIER}"
    return mv


@pytest.fixture
def mock_publication_associations(mock_publication):
    mv = mock.Mock(spec=ScoreSetPublicationIdentifierAssociation)
    mv.publication = mock_publication
    mv.primary = True
    return [mv]


@pytest.fixture
def mock_experiment_set():
    resource = mock.Mock(spec=ExperimentSet)
    resource.urn = VALID_EXPERIMENT_SET_URN
    resource.creation_date = datetime(2023, 1, 1)
    resource.modification_date = datetime(2023, 1, 2)
    return resource


@pytest.fixture
def mock_experiment():
    experiment = mock.Mock(spec=Experiment)
    experiment.title = "Mock Experiment"
    experiment.short_description = "Mock experiment"
    experiment.urn = VALID_EXPERIMENT_URN
    experiment.creation_date = datetime(2023, 1, 1)
    experiment.modification_date = datetime(2023, 1, 2)
    experiment.private = False
    return experiment


@pytest.fixture
def mock_score_set(mock_user, mock_experiment, mock_publication_associations):
    score_set = mock.Mock(spec=ScoreSet)
    score_set.urn = VALID_SCORE_SET_URN
    score_set.score_calibrations = [TEST_BRNICH_SCORE_CALIBRATION_RANGE_BASED, TEST_PATHOGENICITY_SCORE_CALIBRATION]
    score_set.license.short_name = "MIT"
    score_set.created_by = mock_user
    score_set.modified_by = mock_user
    score_set.published_date = datetime(2023, 1, 1)
    score_set.title = "Mock score set"
    score_set.short_description = "Mock score set"
    score_set.creation_date = datetime(2023, 1, 2)
    score_set.modification_date = datetime(2023, 1, 3)
    score_set.private = False
    score_set.experiment = mock_experiment
    score_set.publication_identifier_associations = mock_publication_associations
    return score_set


@pytest.fixture
def mock_variant(mock_score_set):
    variant = mock.Mock(spec=Variant)
    variant.urn = VALID_VARIANT_URN
    variant.score_set = mock_score_set
    variant.data = {"score_data": {"score": 1.0}}
    variant.creation_date = datetime(2023, 1, 2)
    variant.modification_date = datetime(2023, 1, 3)
    return variant


@pytest.fixture
def mock_mapped_variant(mock_variant):
    mv = mock.Mock(spec=MappedVariant)
    mv.mapping_api_version = "pytest.mapping.1.0"
    mv.mapped_date = datetime(2023, 1, 1)
    mv.variant = mock_variant
    mv.pre_mapped = TEST_VALID_PRE_MAPPED_VRS_ALLELE_VRS2_X
    mv.post_mapped = TEST_VALID_POST_MAPPED_VRS_ALLELE_VRS2_X
    mv.mapped_date = datetime(2023, 1, 2)
    mv.modification_date = datetime(2023, 1, 3)
    return mv


@pytest.fixture
def mock_publication_fetch(request, requests_mock):
    """
    Mocks the request that would be sent for the provided publication.

    To use this fixture for a test on which you would like to mock the creation of a publication identifier,
    mark the test with:

    @pytest.mark.parametrize(
        "mock_publication_fetch",
        [
            {
                "dbName": "<name of database to which the publication identifier belongs>",
                "identifier": "<identifier of the publication>"
            },
            ...
        ],
        indirect=["mock_publication_fetch"],
    )
    def test_needing_publication_identifier_mock(mock_publication_fetch, ...):
        ...

    If your test requires use of the mocked publication identifier, this fixture returns it. Just assign the fixture
    to a variable (or use it directly).

    def test_needing_publication_identifier_mock(mock_publication_fetch, ...):
        ...
        mocked_publication = mock_publication_fetch
        experiment = create_experiment(client, {"primaryPublicationIdentifiers": [mocked_publication]})
        ...
    """
    # Support passing either a single publication dict or an iterable (list/tuple) of them.
    raw_param = request.param
    if isinstance(raw_param, (list, tuple)):
        publications_to_mock = list(raw_param)
    else:
        publications_to_mock = [raw_param]

    mocked_publications = []

    for publication_to_mock in publications_to_mock:
        if publication_to_mock["dbName"] == "PubMed":
            # minimal xml to pass validation
            requests_mock.post(
                "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/efetch.fcgi",
                text=f"""<?xml version="1.0"?>
                <PubmedArticleSet>
                <PubmedArticle>
                    <MedlineCitation>
                    <PMID Version="1">{publication_to_mock["identifier"]}</PMID>
                    <Article>
                        <Journal>
                        <Title>test</Title>
                        <JournalIssue>
                            <PubDate>
                            <Year>1999</Year>
                            </PubDate>
                        </JournalIssue>
                        </Journal>
                        <Abstract>
                        <AbstractText>test</AbstractText>
                        </Abstract>
                    </Article>
                    </MedlineCitation>
                    <PubmedData>
                    <ArticleIdList>
                        <ArticleId IdType="doi">test</ArticleId>
                    </ArticleIdList>
                    </PubmedData>
                </PubmedArticle>
                </PubmedArticleSet>
            """,
            )

            # Since 6 digit PubMed identifiers may also be valid bioRxiv identifiers, the code checks that this isn't also a valid bioxriv ID. We return nothing.
            requests_mock.get(
                f"https://api.biorxiv.org/details/medrxiv/10.1101/{publication_to_mock['identifier']}/na/json",
                json={"collection": []},
            )

        elif publication_to_mock["dbName"] == "bioRxiv":
            requests_mock.get(
                f"https://api.biorxiv.org/details/biorxiv/10.1101/{publication_to_mock['identifier']}/na/json",
                json={
                    "collection": [
                        {
                            "title": "test biorxiv",
                            "doi": "test:test:test",
                            "category": "test3",
                            "authors": "",
                            "author_corresponding": "test6",
                            "author_corresponding_institution": "test7",
                            "date": "1999-12-31",
                            "version": "test8",
                            "type": "test9",
                            "license": "test10",
                            "jatsxml": "test11",
                            "abstract": "test abstract",
                            "published": "Preprint",
                            "server": "test14",
                        }
                    ]
                },
            )
        elif publication_to_mock["dbName"] == "medRxiv":
            requests_mock.get(
                f"https://api.biorxiv.org/details/medrxiv/10.1101/{publication_to_mock['identifier']}/na/json",
                json={
                    "collection": [
                        {
                            "title": "test1",
                            "doi": "test2",
                            "category": "test3",
                            "authors": "test4; test5",
                            "author_corresponding": "test6",
                            "author_corresponding_institution": "test7",
                            "date": "1999-12-31",
                            "version": "test8",
                            "type": "test9",
                            "license": "test10",
                            "jatsxml": "test11",
                            "abstract": "test12",
                            "published": "test13",
                            "server": "test14",
                        }
                    ]
                },
            )
        elif publication_to_mock["dbName"] == "Crossref":
            requests_mock.get(
                f"https://api.crossref.org/works/{publication_to_mock['identifier']}",
                json={
                    "status": "ok",
                    "message-type": "work",
                    "message-version": "1.0.0",
                    "message": {
                        "DOI": "10.10/1.2.3",
                        "source": "Crossref",
                        "title": ["Crossref test pub title"],
                        "prefix": "10.10",
                        "author": [
                            {"given": "author", "family": "one", "sequence": "first", "affiliation": []},
                            {"given": "author", "family": "two", "sequence": "additional", "affiliation": []},
                        ],
                        "container-title": ["American Heart Journal"],
                        "abstract": "<jats:title>Abstract</jats:title><jats:p>text test</jats:p>",
                        "URL": "http://dx.doi.org/10.10/1.2.3",
                        "published": {"date-parts": [[2024, 5]]},
                    },
                },
            )
        mocked_publications.append(publication_to_mock)
    # Return a single dict (original behavior) if only one was provided; otherwise the list.
    return mocked_publications[0] if len(mocked_publications) == 1 else mocked_publications


# Automatically set MAVEDB_TEST_MODE=1 for unit tests, unset for integration tests.
@pytest.fixture(autouse=True)
def set_mavedb_test_mode_flag(request):
    # If 'unit' marker is present, set the flag; otherwise, unset it.
    if request.node.get_closest_marker("unit"):
        os.environ["MAVEDB_TEST_MODE"] = "1"
    else:
        os.environ.pop("MAVEDB_TEST_MODE", None)


ROW_VALUE_THAT_MUST_NOT_LEAK = "row-value-that-must-not-leak"
"""Written by every statement ``raise_insufficient_privilege`` runs, so a test can check no payload quotes it."""

INSUFFICIENT_PRIVILEGE_FORMS = {
    "missing_grant": "SELECT * FROM scoresets WHERE title = :value",
    "missing_sequence_grant": "SELECT nextval('rls_probe_seq'), :value",
    "row_security": "INSERT INTO rls_probe (id, note) VALUES (200, :value)",
    "named_policy": "INSERT INTO rls_probe (id, note) VALUES (50, :value)",
    "on_conflict": "INSERT INTO rls_probe (id, note) VALUES (1, :value) ON CONFLICT (id) DO UPDATE SET note = :value",
}
"""Statements raising each form of SQLSTATE 42501, keyed by the name ``raise_insufficient_privilege`` takes.

``missing_sequence_grant`` uses a sequence the role has no grant on. ``row_security`` fails a permissive policy's WITH CHECK, ``named_policy`` a restrictive one's (Postgres
names those), and ``on_conflict`` the UPDATE policy's USING expression on the row it would update.
"""


@pytest.fixture
def raise_insufficient_privilege(admin_session):
    """Return a function that runs one of ``INSUFFICIENT_PRIVILEGE_FORMS`` as a role with no privileges.

    Creating a role takes a superuser, so this runs on ``admin_session``: it switches to a fresh role and
    writes to a scratch table with RLS enabled. Everything is created in that session's transaction and
    rolled back with it. The role name is unique because roles are shared by every database on the server.
    """
    session = admin_session
    role = f"rls_probe_{os.urandom(4).hex()}"
    session.execute(text(f"CREATE ROLE {role} NOLOGIN"))
    session.execute(text("CREATE TABLE rls_probe (id integer PRIMARY KEY, note text)"))
    session.execute(text("CREATE SEQUENCE rls_probe_seq"))
    session.execute(text("INSERT INTO rls_probe (id, note) VALUES (1, 'existing')"))
    session.execute(text("ALTER TABLE rls_probe ENABLE ROW LEVEL SECURITY"))
    session.execute(text("CREATE POLICY probe_select ON rls_probe FOR SELECT USING (true)"))
    session.execute(text("CREATE POLICY probe_insert ON rls_probe FOR INSERT WITH CHECK (id < 100)"))
    session.execute(text("CREATE POLICY probe_restrict ON rls_probe AS RESTRICTIVE FOR INSERT WITH CHECK (id <> 50)"))
    session.execute(text("CREATE POLICY probe_update ON rls_probe FOR UPDATE USING (id <> 1)"))
    session.execute(text(f"GRANT SELECT, INSERT, UPDATE ON rls_probe TO {role}"))

    def raise_error(form: str) -> None:
        savepoint = session.begin_nested()
        try:
            session.execute(text(f"SET LOCAL ROLE {role}"))
            session.execute(text(INSUFFICIENT_PRIVILEGE_FORMS[form]), {"value": ROW_VALUE_THAT_MUST_NOT_LEAK})
        finally:
            # Rolling back to the savepoint also undoes the SET LOCAL ROLE.
            savepoint.rollback()
        raise AssertionError(f"{form} statement did not raise")

    return raise_error

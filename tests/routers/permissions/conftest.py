import pytest

from tests.helpers.constants import TEST_PUBMED_IDENTIFIER
from tests.helpers.util.publication import fake_publication_fetch


@pytest.fixture
def canary(
    session,
    data_provider,
    requests_mock,
    owner_client,
    outsider_client,
    mapper_client,
    admin_client,
    anonymous_client,
    client_for,
    make_contributor,
    make_collection_member,
):
    """The planted canary, with a client for each persona."""
    # Imported here because the canary needs the server extras, and pytest loads this file without them.
    from tests.routers.permissions.canary import plant_canary

    # The calibrations it plants cite this publication, which MaveDB fetches the first time it's cited.
    fake_publication_fetch(requests_mock, [{"dbName": "PubMed", "identifier": TEST_PUBMED_IDENTIFIER}])
    return plant_canary(
        session,
        data_provider,
        owner=owner_client,
        outsider=outsider_client,
        mapper=mapper_client,
        admin=admin_client,
        anonymous=anonymous_client,
        client_for=client_for,
        make_contributor=make_contributor,
        make_collection_member=make_collection_member,
    )

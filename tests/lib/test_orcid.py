# ruff: noqa: E402

import pytest

pytest.importorskip("orcid")

import requests

from mavedb.lib.orcid import ORCID_TIMEOUT, fetch_orcid_user, fetch_orcid_user_email

ORCID_ID = "1111-1111-1111-1111"
TOKEN_URL = "https://pub.orcid.org/oauth/token"
RECORD_URL = f"https://pub.orcid.org/v2.0/{ORCID_ID}/record"
RECORD = {
    "orcid-identifier": {"path": ORCID_ID},
    "person": {
        "name": {"given-names": {"value": "Ada"}, "family-name": {"value": "Lovelace"}},
        "emails": {"email": [{"email": "ada@example.com"}]},
    },
}


@pytest.mark.parametrize("fetch", [fetch_orcid_user, fetch_orcid_user_email])
def test_fetch_orcid_sets_timeout_on_every_request(requests_mock, fetch):
    requests_mock.post(TOKEN_URL, json={"access_token": "token"})
    requests_mock.get(RECORD_URL, json=RECORD)

    assert fetch(ORCID_ID) is not None

    assert [request.timeout for request in requests_mock.request_history] == [ORCID_TIMEOUT, ORCID_TIMEOUT]


def test_fetch_orcid_user_email_token_request_times_out_returns_none(requests_mock):
    """The email is optional, so a stalled ORCID must not fail a new user's first sign-in."""
    requests_mock.post(TOKEN_URL, exc=requests.exceptions.ReadTimeout)

    assert fetch_orcid_user_email(ORCID_ID) is None

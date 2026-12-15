# ruff: noqa: E402

import itertools
import logging
import os
from datetime import datetime
from unittest.mock import MagicMock, patch
from urllib.parse import parse_qs, urlparse

import pytest
import requests

arq = pytest.importorskip("arq")
cdot = pytest.importorskip("cdot")

from mavedb.lib.clingen.constants import (
    CAR_SUBMISSION_MAX_ATTEMPTS,
    CLINGEN_HTTP_TIMEOUT,
    GENBOREE_ACCOUNT_NAME,
    GENBOREE_ACCOUNT_PASSWORD,
)
from mavedb.lib.clingen.services import (
    ClinGenAlleleRegistryService,
    ClinGenLdhService,
)
from mavedb.lib.logging.context import logging_context_scope
from mavedb.lib.utils import batched

TEST_CLINGEN_URL = "https://pytest.clingen.com"
TEST_CAR_URL = "https://pytest.car.clingen.com"


@pytest.fixture
def clingen_service():
    yield ClinGenLdhService(url=TEST_CLINGEN_URL)


@pytest.fixture
def car_service():
    return ClinGenAlleleRegistryService(url=TEST_CAR_URL)


class TestClinGenLdhService:
    def test_init(self, clingen_service):
        assert clingen_service.url == TEST_CLINGEN_URL

    ### Test the authenticate method

    def test_authenticate_with_existing_jwt(self, clingen_service: ClinGenLdhService):
        with patch.object(ClinGenLdhService, "_existing_jwt", return_value="existing_jwt_token") as mock_existing_jwt:
            jwt = clingen_service.authenticate()

        assert jwt == "existing_jwt_token"
        mock_existing_jwt.assert_called_once()

    @patch("mavedb.lib.clingen.services.requests.post")
    @patch("mavedb.lib.clingen.services.ClinGenLdhService._existing_jwt")
    def test_authenticate_with_new_jwt(self, mock_existing_jwt, mock_post, clingen_service):
        mock_existing_jwt.return_value = None

        mock_response = MagicMock()
        mock_response.json.return_value = {"data": {"jwt": "new_jwt_token"}}
        mock_response.raise_for_status = MagicMock()
        mock_post.return_value = mock_response

        jwt = clingen_service.authenticate()
        assert jwt == "new_jwt_token"
        assert os.environ["GENBOREE_JWT"] == "new_jwt_token"
        mock_post.assert_called_once_with(
            f"https://genboree.org/auth/usr/gb:{GENBOREE_ACCOUNT_NAME}/auth",
            json={"type": "plain", "val": GENBOREE_ACCOUNT_PASSWORD},
            timeout=CLINGEN_HTTP_TIMEOUT,
        )

    @patch("mavedb.lib.clingen.services.requests.post")
    @patch("mavedb.lib.clingen.services.ClinGenLdhService._existing_jwt")
    def test_authenticate_http_error(self, mock_existing_jwt, mock_post, clingen_service):
        mock_existing_jwt.return_value = None

        mock_response = MagicMock()
        mock_response.raise_for_status.side_effect = requests.exceptions.HTTPError("HTTP Error")
        mock_post.return_value = mock_response

        with pytest.raises(requests.exceptions.HTTPError, match="HTTP Error"):
            clingen_service.authenticate()

        mock_post.assert_called_once()

    @patch("mavedb.lib.clingen.services.requests.post")
    @patch("mavedb.lib.clingen.services.ClinGenLdhService._existing_jwt")
    def test_authenticate_missing_jwt_in_response(self, mock_existing_jwt, mock_post, clingen_service):
        mock_existing_jwt.return_value = None

        mock_response = MagicMock()
        mock_response.json.return_value = {"data": {}}
        mock_response.raise_for_status = MagicMock()
        mock_post.return_value = mock_response

        with pytest.raises(ValueError, match="Could not parse JWT from valid response"):
            clingen_service.authenticate()

        mock_post.assert_called_once()

    ### Test the _existing_jwt method

    @patch("mavedb.lib.clingen.services.os.getenv")
    @patch("mavedb.lib.clingen.services.jwt.get_unverified_claims")
    def test_existing_jwt_valid(self, mock_get_unverified_claims, mock_getenv, clingen_service):
        mock_getenv.return_value = "valid_jwt_token"
        mock_get_unverified_claims.return_value = {"exp": (datetime.now().timestamp() + 3600)}

        jwt = clingen_service._existing_jwt()

        assert jwt == "valid_jwt_token"
        mock_getenv.assert_called_once_with("GENBOREE_JWT")
        mock_get_unverified_claims.assert_called_once_with("valid_jwt_token")

    @patch("mavedb.lib.clingen.services.os.getenv")
    @patch("mavedb.lib.clingen.services.jwt.get_unverified_claims")
    def test_existing_jwt_expired(self, mock_get_unverified_claims, mock_getenv, clingen_service):
        mock_getenv.return_value = "expired_jwt_token"
        mock_get_unverified_claims.return_value = {"exp": (datetime.now().timestamp() - 3600)}

        jwt = clingen_service._existing_jwt()

        assert jwt is None
        mock_getenv.assert_called_once_with("GENBOREE_JWT")
        mock_get_unverified_claims.assert_called_once_with("expired_jwt_token")

    @patch("mavedb.lib.clingen.services.os.getenv")
    def test_existing_jwt_not_set(self, mock_getenv, clingen_service):
        mock_getenv.return_value = None

        jwt = clingen_service._existing_jwt()

        assert jwt is None
        mock_getenv.assert_called_once_with("GENBOREE_JWT")

    ### Test the dispatch_submissions method

    @patch("mavedb.lib.clingen.services.requests.put")
    @patch("mavedb.lib.clingen.services.ClinGenLdhService.authenticate")
    @patch("mavedb.lib.clingen.services.batched")
    def test_dispatch_submissions_success(self, mock_batched, mock_authenticate, mock_request, clingen_service):
        mock_authenticate.return_value = "test_jwt_token"
        mock_request.return_value.json.return_value = {"success": True}

        content_submissions = [{"id": 1}, {"id": 2}, {"id": 3}]
        mock_batched.return_value = [[{"id": 1}, {"id": 2}], [{"id": 3}]]  # Simulate batching

        batch_size = 2
        successes, failures = clingen_service.dispatch_submissions(content_submissions, batch_size=batch_size)

        assert len(successes) == 2  # 2 batches
        assert len(failures) == 0
        mock_batched.assert_called_once_with(content_submissions, 2)
        for submission in batched(content_submissions, batch_size):
            mock_request.assert_any_call(
                url=clingen_service.url,
                json=submission,
                headers={"Authorization": "Bearer test_jwt_token", "Content-Type": "application/json"},
                timeout=CLINGEN_HTTP_TIMEOUT,
            )

    @patch("mavedb.lib.clingen.services.requests.put")
    @patch("mavedb.lib.clingen.services.ClinGenLdhService.authenticate")
    def test_dispatch_submissions_failure(self, mock_authenticate, mock_request, clingen_service):
        mock_authenticate.return_value = "test_jwt_token"
        mock_request.side_effect = requests.exceptions.RequestException("Request failed")

        content_submissions = [{"id": 1}, {"id": 2}, {"id": 3}]

        successes, failures = clingen_service.dispatch_submissions(content_submissions)

        assert len(successes) == 0
        assert len(failures) == 3
        for submission in content_submissions:
            mock_request.assert_any_call(
                url=clingen_service.url,
                json=submission,
                headers={"Authorization": "Bearer test_jwt_token", "Content-Type": "application/json"},
                timeout=CLINGEN_HTTP_TIMEOUT,
            )

    @patch("mavedb.lib.clingen.services.requests.put")
    @patch("mavedb.lib.clingen.services.ClinGenLdhService.authenticate")
    def test_dispatch_submissions_partial_success(self, mock_authenticate, mock_request, clingen_service):
        mock_authenticate.return_value = "test_jwt_token"

        def mock_request_side_effect(*args, **kwargs):
            if kwargs["json"]["id"] == 2:
                raise requests.exceptions.RequestException("Request failed")
            return MagicMock(json=MagicMock(return_value={"success": True}))

        mock_request.side_effect = mock_request_side_effect

        content_submissions = [{"id": 1}, {"id": 2}, {"id": 3}]

        successes, failures = clingen_service.dispatch_submissions(content_submissions)

        assert len(successes) == 2
        assert len(failures) == 1
        assert failures[0]["id"] == 2

    @patch("mavedb.lib.clingen.services.requests.put")
    @patch("mavedb.lib.clingen.services.ClinGenLdhService.authenticate")
    @patch("mavedb.lib.clingen.services.batched")
    def test_dispatch_submissions_no_batching(self, mock_batched, mock_authenticate, mock_request, clingen_service):
        mock_authenticate.return_value = "test_jwt_token"
        mock_request.return_value.json.return_value = {"success": True}

        content_submissions = [{"id": 1}, {"id": 2}, {"id": 3}]
        mock_batched.return_value = content_submissions  # No batching

        successes, failures = clingen_service.dispatch_submissions(content_submissions)

        assert len(successes) == 3
        assert len(failures) == 0
        mock_batched.assert_not_called()
        for submission in content_submissions:
            mock_request.assert_any_call(
                url=clingen_service.url,
                json=submission,
                headers={"Authorization": "Bearer test_jwt_token", "Content-Type": "application/json"},
                timeout=CLINGEN_HTTP_TIMEOUT,
            )


class TestClinGenAlleleRegistryService:
    def test_init(self, car_service):
        assert car_service.url == TEST_CAR_URL

    @patch("mavedb.lib.clingen.services.GENBOREE_ACCOUNT_NAME", "testuser")
    @patch("mavedb.lib.clingen.services.GENBOREE_ACCOUNT_PASSWORD", "testpass")
    def test_construct_auth_url(self, car_service):
        url = "https://example.com/api?param=1"
        result = car_service.construct_auth_url(url)
        assert result.startswith(url)
        assert "gbLogin=testuser" in result
        assert "gbTime=" in result
        assert "gbToken=" in result

    @patch("mavedb.lib.clingen.services.GENBOREE_ACCOUNT_NAME", None)
    @patch("mavedb.lib.clingen.services.GENBOREE_ACCOUNT_PASSWORD", None)
    def test_construct_auth_url_missing_env(self, car_service):
        with pytest.raises(ValueError, match="Genboree account name and password must be set"):
            car_service.construct_auth_url("https://example.com/api")

    @patch("mavedb.lib.clingen.services.requests.put")
    @patch("mavedb.lib.clingen.services.ClinGenAlleleRegistryService.construct_auth_url")
    def test_dispatch_submissions_success(self, mock_auth_url, mock_put, car_service):
        mock_auth_url.return_value = "https://example.com/api?auth"
        mock_response = MagicMock()
        mock_response.json.return_value = [
            {
                "@id": "http://reg.test.genome.network/allele/CA123",
                "genomicAlleles": [{"hgvs": "NM_0001:c.1A>G"}],
                "transcriptAlleles": [],
            }
        ]
        mock_response.raise_for_status = MagicMock()
        mock_put.return_value = mock_response

        content_submissions = ["NM_0001:c.1A>G"]
        result = car_service.dispatch_submissions(content_submissions)
        assert isinstance(result, list)
        assert result[0]["@id"].endswith("CA123")
        mock_put.assert_called_once()

    @patch("mavedb.lib.clingen.services.requests.put")
    @patch("mavedb.lib.clingen.services.ClinGenAlleleRegistryService.construct_auth_url")
    def test_dispatch_submissions_batches_of_different_sizes_count_every_submission(
        self, mock_auth_url, mock_put, car_service
    ):
        mock_auth_url.return_value = "https://example.com/api?auth"
        mock_put.side_effect = lambda url, data, timeout: MagicMock(
            json=MagicMock(return_value=[{"@id": f"CA{i}"} for i, _ in enumerate(data.split("\n"))])
        )

        with logging_context_scope() as ctx:
            car_service.dispatch_submissions(["NM_0001:c.1A>G", "NM_0001:c.2A>G"])
            car_service.dispatch_submissions(["NM_0001:c.3A>G"])

        assert ctx["car_submission_count"] == 3
        assert ctx["car_submission_response_count"] == 3

    @patch("mavedb.lib.clingen.services.requests.put")
    @patch("mavedb.lib.clingen.services.ClinGenAlleleRegistryService.construct_auth_url")
    def test_dispatch_submissions_failure(self, mock_auth_url, mock_put, car_service):
        mock_auth_url.return_value = "https://example.com/api?auth"
        mock_put.side_effect = requests.exceptions.RequestException("Failed")

        content_submissions = ["NM_0001:c.1A>G"]
        result = car_service.dispatch_submissions(content_submissions)
        assert result == []


def _car_http_response(url, status_code, body=b"{}"):
    """A real ``requests.Response``, so ``raise_for_status`` builds its message from the signed URL as in production."""
    response = requests.Response()
    response.status_code = status_code
    response.url = url
    response._content = body
    return response


@patch("mavedb.lib.clingen.services.GENBOREE_ACCOUNT_NAME", "testuser")
@patch("mavedb.lib.clingen.services.GENBOREE_ACCOUNT_PASSWORD", "testpass")
@patch("mavedb.lib.http.time.sleep")
@patch("mavedb.lib.clingen.services.requests.put")
class TestClinGenAlleleRegistryServiceRetry:
    submissions = ["NM_0001:c.1A>G", "NM_0001:c.2A>G"]

    def _respond_with(self, *outcomes):
        """A ``requests.put`` stand-in answering each attempt with the next outcome: a status code or an exception.

        A 200 returns one result per submitted HGVS, as CAR does.
        """
        outcomes_iter = iter(outcomes)

        def put(url, data, timeout):
            outcome = next(outcomes_iter)
            if isinstance(outcome, type) and issubclass(outcome, BaseException):
                raise outcome(f"Max retries exceeded with url: {url}")
            if outcome == 200:
                body = ("[" + ",".join(f'{{"@id": "CA{i}"}}' for i, _ in enumerate(data.split("\n"))) + "]").encode()
                return _car_http_response(url, 200, body)
            return _car_http_response(url, outcome)

        return put

    @pytest.mark.parametrize(
        "transient",
        [429, 503, 524, requests.exceptions.ConnectionError],
        ids=["429", "503", "524", "connection_error"],
    )
    def test_dispatch_submissions_transient_failure_then_success_returns_registered_alleles(
        self, mock_put, mock_sleep, car_service, transient
    ):
        mock_put.side_effect = self._respond_with(transient, 200)

        result = car_service.dispatch_submissions(self.submissions)

        assert [allele["@id"] for allele in result] == ["CA0", "CA1"]
        assert mock_put.call_count == 2

    def test_dispatch_submissions_persistent_rate_limit_stops_at_attempt_limit_and_returns_empty(
        self, mock_put, mock_sleep, car_service
    ):
        mock_put.side_effect = self._respond_with(*[429] * CAR_SUBMISSION_MAX_ATTEMPTS)

        result = car_service.dispatch_submissions(self.submissions)

        assert result == []
        assert mock_put.call_count == CAR_SUBMISSION_MAX_ATTEMPTS

    @pytest.mark.parametrize(
        "permanent",
        [400, 404, requests.exceptions.ReadTimeout],
        ids=["400", "404", "read_timeout"],
    )
    def test_dispatch_submissions_permanent_failure_is_not_retried(self, mock_put, mock_sleep, car_service, permanent):
        mock_put.side_effect = self._respond_with(permanent, 200)

        result = car_service.dispatch_submissions(self.submissions)

        assert result == []
        assert mock_put.call_count == 1
        mock_sleep.assert_not_called()

    def test_dispatch_submissions_signs_every_attempt_afresh(self, mock_put, mock_sleep, car_service):
        mock_put.side_effect = self._respond_with(429, 503, 200)

        with patch("mavedb.lib.clingen.services.time.time", side_effect=itertools.count(1_700_000_000, 5)):
            car_service.dispatch_submissions(self.submissions)

        signatures = [parse_qs(urlparse(call.kwargs["url"]).query) for call in mock_put.call_args_list]
        assert len(signatures) == 3
        assert len({signature["gbTime"][0] for signature in signatures}) == 3
        assert len({signature["gbToken"][0] for signature in signatures}) == 3

    @pytest.mark.parametrize(
        "failure",
        [429, 400, requests.exceptions.ConnectionError],
        ids=["rate_limited", "client_error", "connection_error"],
    )
    def test_dispatch_submissions_failure_logs_contain_no_signed_query_string(
        self, mock_put, mock_sleep, car_service, caplog, failure
    ):
        mock_put.side_effect = self._respond_with(*[failure] * CAR_SUBMISSION_MAX_ATTEMPTS)

        with caplog.at_level(logging.DEBUG), logging_context_scope() as ctx:
            result = car_service.dispatch_submissions(self.submissions)

        assert result == []
        assert ctx.get("captured_exception_info"), "the failure should still be recorded"
        logged = "\n".join([caplog.text, str(ctx.get("captured_exceptions")), str(ctx.get("captured_exception_info"))])
        assert "gbToken" not in logged
        assert "gbTime" not in logged

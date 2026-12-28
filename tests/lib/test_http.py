import itertools
import logging
from datetime import datetime, timedelta, timezone
from email.utils import format_datetime
from unittest.mock import MagicMock, patch

import pytest
import requests

from mavedb.lib.http import DEFAULT_HTTP_TIMEOUT, TimeoutSession, request_with_backoff

TEST_URL = "https://pytest.example.com/resource?token=secret"


def _response(status_code, headers=None, url=TEST_URL):
    """A real ``requests.Response``, so ``raise_for_status`` behaves as it does in production."""
    response = requests.Response()
    response.status_code = status_code
    response.url = url
    response.headers.update(headers or {})
    response._content = b"{}"
    return response


def _send(*outcomes):
    """A send callable that answers each attempt with the next outcome: a status code or an exception to raise."""
    outcomes_iter = iter(outcomes)

    def send():
        outcome = next(outcomes_iter)
        if isinstance(outcome, BaseException):
            raise outcome
        return _response(outcome)

    return MagicMock(side_effect=send)


@pytest.fixture
def mock_sleep():
    with patch("mavedb.lib.http.time.sleep") as sleep:
        yield sleep


class TestTimeoutSession:
    def test_request_without_timeout_gets_default(self, requests_mock):
        requests_mock.get(TEST_URL)

        TimeoutSession().get(TEST_URL)

        assert requests_mock.last_request.timeout == DEFAULT_HTTP_TIMEOUT

    def test_request_without_timeout_gets_sessions_timeout(self, requests_mock):
        requests_mock.post(TEST_URL)

        TimeoutSession((1, 2)).post(TEST_URL)

        assert requests_mock.last_request.timeout == (1, 2)

    def test_request_with_timeout_keeps_its_own(self, requests_mock):
        requests_mock.get(TEST_URL)

        TimeoutSession((1, 2)).get(TEST_URL, timeout=(3, 4))

        assert requests_mock.last_request.timeout == (3, 4)


class TestRequestWithBackoff:
    @pytest.mark.parametrize(
        "transient",
        [408, 429, 500, 503, 524, requests.exceptions.ConnectionError("refused"), requests.exceptions.Timeout("slow")],
        ids=["408", "429", "500", "503", "524", "connection_error", "timeout"],
    )
    def test_request_with_backoff_transient_failure_then_success_returns_response(self, mock_sleep, transient):
        send = _send(transient, 200)

        response = request_with_backoff(send)

        assert response.status_code == 200
        assert send.call_count == 2

    def test_request_with_backoff_success_on_first_attempt_does_not_wait(self, mock_sleep):
        send = _send(200)

        assert request_with_backoff(send).status_code == 200
        mock_sleep.assert_not_called()

    def test_request_with_backoff_persistent_failure_raises_last_error_after_max_attempts(self, mock_sleep):
        send = _send(*[503] * 3)

        with pytest.raises(requests.exceptions.HTTPError) as exc_info:
            request_with_backoff(send, max_attempts=3)

        assert exc_info.value.response.status_code == 503
        assert send.call_count == 3

    @pytest.mark.parametrize("status", [400, 401, 404, 413], ids=["400", "401", "404", "413"])
    def test_request_with_backoff_client_error_raises_without_retry(self, mock_sleep, status):
        send = _send(status, 200)

        with pytest.raises(requests.exceptions.HTTPError):
            request_with_backoff(send)

        assert send.call_count == 1
        mock_sleep.assert_not_called()

    def test_request_with_backoff_exception_outside_retry_exceptions_raises_without_retry(self, mock_sleep):
        send = _send(requests.exceptions.ReadTimeout("slow"), 200)

        with pytest.raises(requests.exceptions.ReadTimeout):
            request_with_backoff(send, retry_exceptions=(requests.exceptions.ConnectionError,))

        assert send.call_count == 1

    def test_request_with_backoff_custom_retry_statuses_retry_only_those(self, mock_sleep):
        with pytest.raises(requests.exceptions.HTTPError):
            request_with_backoff(_send(500, 200), retry_statuses={429})

        assert request_with_backoff(_send(409, 200), retry_statuses={409}).status_code == 200

    def test_request_with_backoff_waits_grow_exponentially_up_to_the_cap(self, mock_sleep):
        with pytest.raises(requests.exceptions.HTTPError):
            request_with_backoff(_send(*[503] * 5), max_attempts=5, backoff_seconds=2, max_backoff_seconds=10)

        assert [call.args[0] for call in mock_sleep.call_args_list] == [2, 4, 8, 10]

    @pytest.mark.parametrize(
        "retry_after,expected_wait",
        [("7", 7), ("100000", 60), ("soon", 5)],
        ids=["honored", "capped", "unreadable_falls_back_to_backoff"],
    )
    def test_request_with_backoff_retry_after_seconds_sets_the_wait(self, mock_sleep, retry_after, expected_wait):
        send = MagicMock(side_effect=[_response(429, {"Retry-After": retry_after}), _response(200)])

        request_with_backoff(send, backoff_seconds=5, max_backoff_seconds=60)

        mock_sleep.assert_called_once_with(expected_wait)

    def test_request_with_backoff_retry_after_http_date_sets_the_wait(self, mock_sleep):
        retry_at = format_datetime(datetime.now(timezone.utc) + timedelta(seconds=30), usegmt=True)
        send = MagicMock(side_effect=[_response(429, {"Retry-After": retry_at}), _response(200)])

        request_with_backoff(send)

        (wait,) = mock_sleep.call_args.args
        assert 25 <= wait <= 30

    def test_request_with_backoff_calls_send_afresh_for_every_attempt(self, mock_sleep):
        counter = itertools.count()
        built_urls = []

        def send():
            built_urls.append(f"{TEST_URL}&attempt={next(counter)}")
            return _response(503 if len(built_urls) < 3 else 200, url=built_urls[-1])

        request_with_backoff(send)

        assert len(set(built_urls)) == 3

    def test_request_with_backoff_retry_log_omits_query_string_and_keeps_rate_limit_headers(self, mock_sleep, caplog):
        headers = {"Retry-After": "3", "X-RateLimit-Remaining": "0", "Set-Cookie": "session=abc"}
        send = MagicMock(side_effect=[_response(429, headers), _response(200)])

        with caplog.at_level(logging.DEBUG, logger="mavedb.lib.http"):
            request_with_backoff(send)

        assert "secret" not in caplog.text
        (record,) = [record for record in caplog.records if record.levelno == logging.WARNING]
        assert record.rate_limit_headers == {"Retry-After": "3", "X-RateLimit-Remaining": "0"}

    def test_request_with_backoff_rejects_fewer_than_one_attempt(self, mock_sleep):
        with pytest.raises(ValueError):
            request_with_backoff(_send(200), max_attempts=0)

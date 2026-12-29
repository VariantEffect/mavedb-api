import logging
import os
import time
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from typing import Callable, Collection, Optional
from urllib.parse import urlsplit

import requests

from mavedb.lib.logging.context import logging_context

logger = logging.getLogger(__name__)

DEFAULT_HTTP_TIMEOUT = (
    float(os.getenv("HTTP_CONNECT_TIMEOUT", "5")),
    float(os.getenv("HTTP_READ_TIMEOUT", "60")),
)
"""(connect, read) timeout a ``TimeoutSession`` applies when neither it nor the call names one."""

RETRYABLE_STATUSES = frozenset({408, 429, *range(500, 600)})
"""Request timeouts, rate limits and server errors, which can succeed on a later attempt. Other 4xx won't."""
RETRYABLE_EXCEPTIONS: tuple[type[requests.exceptions.RequestException], ...] = (
    requests.exceptions.ConnectionError,
    requests.exceptions.Timeout,
)


class TimeoutSession(requests.Session):  # noqa: TID251 - the one place that wraps it
    """A ``requests.Session`` whose requests time out unless a call passes its own ``timeout``.

    ``requests`` waits forever by default. In the worker a stalled upstream then holds a thread, a
    process-pool slot or the event loop, and cancelling the job doesn't release it.

    Args:
        timeout: The (connect, read) timeout, in seconds, for calls that don't pass one.
    """

    def __init__(self, timeout: tuple[float, float] = DEFAULT_HTTP_TIMEOUT) -> None:
        super().__init__()
        self.timeout = timeout

    def request(self, method, url, **kwargs) -> requests.Response:  # type: ignore[override]
        if kwargs.get("timeout") is None:
            kwargs["timeout"] = self.timeout

        return super().request(method, url, **kwargs)


def request_with_backoff(
    send: Callable[[], requests.Response],
    *,
    max_attempts: int = 4,
    backoff_seconds: float = 5,
    max_backoff_seconds: float = 60,
    retry_statuses: Collection[int] = RETRYABLE_STATUSES,
    retry_exceptions: tuple[type[requests.exceptions.RequestException], ...] = RETRYABLE_EXCEPTIONS,
) -> requests.Response:
    """Make an HTTP request, retrying transient failures with exponential backoff.

    ``send`` is called once per attempt, so a request whose URL or headers must change between attempts, such as
    one signed with a timestamp, is rebuilt each time. The wait doubles from ``backoff_seconds`` up to
    ``max_backoff_seconds``. A ``Retry-After`` header sets the wait instead, under the same cap.

    Args:
        send: Makes one attempt and returns its response, for example ``lambda: requests.get(url, timeout=10)``.
        max_attempts: Attempts in all, including the first.
        backoff_seconds: The wait after the first failed attempt.
        max_backoff_seconds: The longest single wait.
        retry_statuses: Response statuses worth another attempt.
        retry_exceptions: Exceptions from ``send`` worth another attempt.

    Returns:
        The first successful response.

    Raises:
        requests.exceptions.HTTPError: A response's status is not retryable, or the last attempt's isn't a success.
        requests.exceptions.RequestException: ``send`` raised an exception that is not retryable, or raised one on
            the last attempt.
        ValueError: ``max_attempts`` is less than 1.
    """
    if max_attempts < 1:
        raise ValueError("max_attempts must be at least 1.")

    for attempt in range(1, max_attempts):
        try:
            return _attempt(send)
        except requests.exceptions.HTTPError as exc:
            if exc.response is None or exc.response.status_code not in retry_statuses:
                raise
            response: Optional[requests.Response] = exc.response
            failure = str(exc.response.status_code)
        except retry_exceptions as exc:
            response = None
            failure = type(exc).__name__

        wait = _backoff_wait(response, attempt, backoff_seconds, max_backoff_seconds)
        logger.warning(
            msg=f"Request to {_without_query(response)} failed ({failure}) on attempt {attempt} of {max_attempts}; "
            f"retrying in {wait:g} s.",
            extra={**logging_context(), "rate_limit_headers": _rate_limit_headers(response)},
        )
        time.sleep(wait)

    return _attempt(send)


def _attempt(send: Callable[[], requests.Response]) -> requests.Response:
    response = send()
    response.raise_for_status()
    return response


def _backoff_wait(response: Optional[requests.Response], attempt: int, base: float, cap: float) -> float:
    retry_after = _retry_after_seconds(response) if response is not None else None
    wait = retry_after if retry_after is not None else base * 2 ** (attempt - 1)
    return min(wait, cap)


def _retry_after_seconds(response: requests.Response) -> Optional[float]:
    """The wait a ``Retry-After`` header asks for, given as seconds or as an HTTP date, or None if absent or unreadable."""
    value = response.headers.get("Retry-After")
    if not value:
        return None

    try:
        return max(0.0, float(value))
    except ValueError:
        pass

    # An HTTP date has the same format as an email date.
    try:
        retry_at = parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None

    if retry_at.tzinfo is None:
        retry_at = retry_at.replace(tzinfo=timezone.utc)

    return max(0.0, (retry_at - datetime.now(timezone.utc)).total_seconds())


def _rate_limit_headers(response: Optional[requests.Response]) -> dict[str, str]:
    """Headers a server uses to describe its rate limit, logged so we can learn limits that aren't documented."""
    if response is None:
        return {}

    return {
        name: value
        for name, value in response.headers.items()
        if name.lower() == "retry-after" or "ratelimit" in name.lower().replace("-", "")
    }


def _without_query(response: Optional[requests.Response]) -> str:
    # Query strings can carry credentials, such as a signed token.
    if response is None or not response.url:
        return "the server"

    return urlsplit(response.url)._replace(query="", fragment="").geturl()

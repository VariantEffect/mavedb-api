# ruff: noqa: E402
"""Keep a session open through the send on the routes that need it, and only on those.

The app closes a request's session when its route returns, so a route that reads the database while its response is
being sent must take ``get_streaming_db`` (#1036). These tests find the routes that return a ``StreamingResponse`` and
fail when one takes ``get_db`` without being listed as building its whole body first.
"""

import inspect
from typing import Any, Callable

import pytest

pytest.importorskip("fastapi")

from fastapi.responses import StreamingResponse
from fastapi.routing import APIRoute

from mavedb import deps
from mavedb.routers import score_sets, variants
from mavedb.server_main import app
from tests.helpers.util.routes import api_routes

# These finish every database read before they return, and stream only what they built.
BUILT_BEFORE_SENDING: set[Callable[..., Any]] = {
    score_sets.get_score_set_variants_csv,
    score_sets.get_score_set_scores_csv,
    score_sets.get_score_set_counts_csv,
    variants.get_variant_csv_data,
}

READS_WHILE_SENDING: set[Callable[..., Any]] = {
    score_sets.get_score_set_lean_variants,
    score_sets.get_score_set_variant_details,
    score_sets.get_score_set_annotated_variants,
    score_sets.get_score_set_annotated_variants_functional_statement,
    score_sets.get_score_set_annotated_variants_functional_study_result,
}


def _streams(function: Callable[..., Any]) -> bool:
    """Whether ``function``, or a helper it names from its own module, uses ``StreamingResponse``."""
    named = [function.__globals__.get(name) for name in function.__code__.co_names]
    helpers = [f for f in named if inspect.isfunction(f) and f.__module__ == function.__module__]
    return StreamingResponse in named or any(
        helper.__globals__.get(name) is StreamingResponse for helper in helpers for name in helper.__code__.co_names
    )


def _takes(route: APIRoute, dependency: Callable[..., Any]) -> bool:
    return any(sub.call is dependency for sub in route.dependant.dependencies)


@pytest.mark.unit
def test_routes_streaming_on_get_db_build_their_body_first():
    streaming = {route.endpoint for route in api_routes(app) if _streams(route.endpoint) and _takes(route, deps.get_db)}

    assert streaming == BUILT_BEFORE_SENDING, (
        "A route that reads the database while sending must take get_streaming_db. One that finishes its reads before "
        "returning belongs in BUILT_BEFORE_SENDING."
    )


@pytest.mark.unit
def test_routes_on_get_streaming_db_are_the_ones_that_read_while_sending():
    keeping = {route.endpoint for route in api_routes(app) if _takes(route, deps.get_streaming_db)}

    assert keeping == READS_WHILE_SENDING, "Every other route should release its connection before it sends."

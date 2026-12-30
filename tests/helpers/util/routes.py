from typing import Any

from fastapi import FastAPI
from fastapi.routing import APIRoute

# The app has 161 routes; a walk that finds far fewer has stopped seeing them.
MIN_EXPECTED_ROUTES = 150


def api_routes(app: FastAPI) -> list[APIRoute]:
    """Return every API route registered on ``app``, including those of its routers."""
    routes = _walk(app.routes)
    assert len(routes) >= MIN_EXPECTED_ROUTES, f"Found only {len(routes)} routes; the walk no longer sees them all"
    return routes


def _walk(routes: list[Any]) -> list[APIRoute]:
    # FastAPI keeps each included router behind a wrapper instead of copying its routes into the app.
    found = []
    for route in routes:
        included = getattr(route, "original_router", None)
        if included is not None:
            found.extend(_walk(included.routes))
        elif isinstance(route, APIRoute):
            found.append(route)
    return found

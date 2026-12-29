"""HTTP client for the external dcd-mapping VRS mapping service."""

import os

from mavedb.lib.http import TimeoutSession
from mavedb.lib.mapping.schema import ScoreSetMappingResults

DCD_MAPPING_CONNECT_TIMEOUT = float(os.getenv("DCD_MAPPING_CONNECT_TIMEOUT", "10"))
"""Seconds to wait for the mapper to accept a connection."""


class VRSMap:
    url: str

    def __init__(self, url: str) -> None:
        self.url = url

    def map_score_set(self, score_set_urn: str, *, read_timeout: float) -> ScoreSetMappingResults:
        """Map a score set's variants and return the mapper's results.

        Args:
            score_set_urn: The score set to map.
            read_timeout: Seconds to wait for the mapper's response. The response isn't streamed, so this
                bounds the whole mapping. The caller sizes it to the score set.

        Raises:
            requests.exceptions.Timeout: The mapper didn't connect or respond in time.
            requests.exceptions.HTTPError: The mapper returned an error status.
        """
        uri = f"{self.url}/api/v1/map/{score_set_urn}"
        with TimeoutSession() as session:
            response = session.post(uri, timeout=(DCD_MAPPING_CONNECT_TIMEOUT, read_timeout))

        response.raise_for_status()
        return response.json()

import pytest
import requests

from mavedb.lib.mapping.client import DCD_MAPPING_CONNECT_TIMEOUT, VRSMap

TEST_MAPPER_URL = "http://mapper.example.com"
TEST_URN = "urn:mavedb:00000001-a-1"
TEST_MAP_URL = f"{TEST_MAPPER_URL}/api/v1/map/{TEST_URN}"


@pytest.mark.unit
class TestVRSMapMapScoreSet:
    def test_map_score_set_returns_the_mappers_json(self, requests_mock):
        requests_mock.post(TEST_MAP_URL, json={"mapped_scores": []})

        assert VRSMap(TEST_MAPPER_URL).map_score_set(TEST_URN, read_timeout=600) == {"mapped_scores": []}

    def test_map_score_set_request_bounded_by_connect_constant_and_callers_read_timeout(self, requests_mock):
        requests_mock.post(TEST_MAP_URL, json={})

        VRSMap(TEST_MAPPER_URL).map_score_set(TEST_URN, read_timeout=600)

        assert requests_mock.last_request.timeout == (DCD_MAPPING_CONNECT_TIMEOUT, 600)

    def test_map_score_set_stalled_response_raises_timeout(self, requests_mock):
        requests_mock.post(TEST_MAP_URL, exc=requests.exceptions.ReadTimeout)

        with pytest.raises(requests.exceptions.Timeout):
            VRSMap(TEST_MAPPER_URL).map_score_set(TEST_URN, read_timeout=600)

    def test_map_score_set_error_status_raises(self, requests_mock):
        requests_mock.post(TEST_MAP_URL, status_code=500)

        with pytest.raises(requests.exceptions.HTTPError):
            VRSMap(TEST_MAPPER_URL).map_score_set(TEST_URN, read_timeout=600)

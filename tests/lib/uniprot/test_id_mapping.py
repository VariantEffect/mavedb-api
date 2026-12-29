# ruff: noqa: E402

from unittest import mock

import pytest
from requests.exceptions import HTTPError

arq = pytest.importorskip("arq")
cdot = pytest.importorskip("cdot")

from mavedb.lib.http import DEFAULT_HTTP_TIMEOUT
from mavedb.lib.logging.context import logging_context_scope
from mavedb.lib.uniprot.constants import SWISS_PROT_ENTRY_TYPE, UNIPROT_ID_MAPPING_API_URL
from mavedb.lib.uniprot.id_mapping import IdMappingJobState, UniProtIDMappingAPI
from tests.helpers.constants import (
    TEST_UNIPROT_EMPTY_RESULTS_RESPONSE,
    TEST_UNIPROT_ERRORED_JOB_STATUS_RESPONSE,
    TEST_UNIPROT_FINISHED_JOB_STATUS_RESPONSE,
    TEST_UNIPROT_ID_FAILED_ID_MAPPING_RESPONSE,
    TEST_UNIPROT_ID_MAPPING_SWISS_PROT_RESPONSE,
    TEST_UNIPROT_JOB_ID,
    TEST_UNIPROT_JOB_NOT_FOUND_RESPONSE,
    TEST_UNIPROT_JOB_SUBMISSION_ERROR_RESPONSE,
    TEST_UNIPROT_JOB_SUBMISSION_RESPONSE,
    TEST_UNIPROT_REDIRECT_RESPONSE,
    TEST_UNIPROT_RUNNING_JOB_STATUS_RESPONSE,
    VALID_NT_ACCESSION,
)


@pytest.fixture
def uniprot_id_mapping_api():
    return UniProtIDMappingAPI(polling_interval=0, polling_tries=2)


### UniProtIDMappingAPI timeout tests


def test_id_mapping_requests_bounded_by_default_timeout(uniprot_id_mapping_api: UniProtIDMappingAPI, requests_mock):
    redirect_url = f"{UNIPROT_ID_MAPPING_API_URL}/idmapping/results/{TEST_UNIPROT_JOB_ID}"
    requests_mock.post(f"{UNIPROT_ID_MAPPING_API_URL}/idmapping/run", json=TEST_UNIPROT_JOB_SUBMISSION_RESPONSE)
    requests_mock.get(
        f"{UNIPROT_ID_MAPPING_API_URL}/idmapping/status/{TEST_UNIPROT_JOB_ID}",
        json=TEST_UNIPROT_FINISHED_JOB_STATUS_RESPONSE,
    )
    requests_mock.get(
        f"{UNIPROT_ID_MAPPING_API_URL}/idmapping/details/{TEST_UNIPROT_JOB_ID}", json={"redirectURL": redirect_url}
    )
    requests_mock.get(redirect_url, json=TEST_UNIPROT_ID_MAPPING_SWISS_PROT_RESPONSE)

    uniprot_id_mapping_api.submit_id_mapping("RefSeq", "UniProtKB", ["ID1"])
    uniprot_id_mapping_api.check_id_mapping_results_ready(TEST_UNIPROT_JOB_ID)
    uniprot_id_mapping_api.get_id_mapping_results(TEST_UNIPROT_JOB_ID)

    assert [request.timeout for request in requests_mock.request_history] == [DEFAULT_HTTP_TIMEOUT] * 4


### UniProtIDMappingAPI.submit_id_mapping tests


def test_submit_id_mapping_success(uniprot_id_mapping_api: UniProtIDMappingAPI):
    with mock.patch.object(uniprot_id_mapping_api.session, "post") as mock_post:
        mock_post.return_value.json.return_value = TEST_UNIPROT_JOB_SUBMISSION_RESPONSE
        mock_post.return_value.raise_for_status = mock.Mock()
        job_id = uniprot_id_mapping_api.submit_id_mapping("RefSeq", "UniProtKB", ["ID1", "ID2"])
        assert job_id == TEST_UNIPROT_JOB_ID
        mock_post.assert_called_once()


def test_submit_id_mapping_no_ids(uniprot_id_mapping_api: UniProtIDMappingAPI):
    with mock.patch.object(uniprot_id_mapping_api.session, "post") as mock_post:
        job_id = uniprot_id_mapping_api.submit_id_mapping("RefSeq", "UniProtKB", [])
        assert job_id is None
        mock_post.assert_not_called()


def test_submit_id_mapping_no_jobid(uniprot_id_mapping_api: UniProtIDMappingAPI):
    with mock.patch.object(uniprot_id_mapping_api.session, "post") as mock_post:
        mock_post.return_value.json.return_value = {}
        mock_post.return_value.raise_for_status = mock.Mock()
        job_id = uniprot_id_mapping_api.submit_id_mapping("RefSeq", "UniProtKB", ["ID1"])
        assert job_id is None


def test_submit_id_mapping_http_error(uniprot_id_mapping_api: UniProtIDMappingAPI):
    with mock.patch.object(uniprot_id_mapping_api.session, "post") as mock_post:
        mock_post.return_value.json.return_value = TEST_UNIPROT_JOB_SUBMISSION_ERROR_RESPONSE
        mock_post.return_value.raise_for_status = mock.Mock(side_effect=HTTPError("Mocked HTTP error"))

        with pytest.raises(HTTPError):
            uniprot_id_mapping_api.submit_id_mapping("RefSeq", "UniProtKB", ["ID1"])


### UniProtIDMappingAPI.check_id_mapping_results_ready tests


def test_check_id_mapping_results_ready_finished(uniprot_id_mapping_api: UniProtIDMappingAPI):
    with mock.patch.object(uniprot_id_mapping_api.session, "get") as mock_get:
        mock_get.return_value.json.return_value = TEST_UNIPROT_FINISHED_JOB_STATUS_RESPONSE
        mock_get.return_value.raise_for_status = mock.Mock()
        assert uniprot_id_mapping_api.check_id_mapping_results_ready(VALID_NT_ACCESSION) is IdMappingJobState.FINISHED


def test_check_id_mapping_results_ready_not_finished(uniprot_id_mapping_api: UniProtIDMappingAPI):
    with mock.patch.object(uniprot_id_mapping_api.session, "get") as mock_get:
        # First call: not finished, Second call: not finished
        mock_get.return_value.json.return_value = TEST_UNIPROT_RUNNING_JOB_STATUS_RESPONSE
        mock_get.return_value.raise_for_status = mock.Mock()
        assert uniprot_id_mapping_api.check_id_mapping_results_ready(VALID_NT_ACCESSION) is IdMappingJobState.PENDING


def test_check_id_mapping_results_ready_results_key(uniprot_id_mapping_api: UniProtIDMappingAPI):
    with mock.patch.object(uniprot_id_mapping_api.session, "get") as mock_get:
        mock_get.return_value.json.return_value = TEST_UNIPROT_ID_MAPPING_SWISS_PROT_RESPONSE
        mock_get.return_value.raise_for_status = mock.Mock()
        assert uniprot_id_mapping_api.check_id_mapping_results_ready(VALID_NT_ACCESSION) is IdMappingJobState.FINISHED


def test_check_id_mapping_results_ready_failed_ids(uniprot_id_mapping_api: UniProtIDMappingAPI):
    with mock.patch.object(uniprot_id_mapping_api.session, "get") as mock_get:
        mock_get.return_value.json.return_value = TEST_UNIPROT_ID_FAILED_ID_MAPPING_RESPONSE
        mock_get.return_value.raise_for_status = mock.Mock()
        assert uniprot_id_mapping_api.check_id_mapping_results_ready(VALID_NT_ACCESSION) is IdMappingJobState.FINISHED


def test_check_id_mapping_results_ready_retry(uniprot_id_mapping_api: UniProtIDMappingAPI):
    with mock.patch.object(uniprot_id_mapping_api.session, "get") as mock_get:
        # First call: not finished, Second call: finished
        mock_get.side_effect = [
            mock.Mock(
                json=mock.Mock(return_value=TEST_UNIPROT_RUNNING_JOB_STATUS_RESPONSE), raise_for_status=mock.Mock()
            ),
            mock.Mock(
                json=mock.Mock(return_value=TEST_UNIPROT_FINISHED_JOB_STATUS_RESPONSE), raise_for_status=mock.Mock()
            ),
        ]
        assert uniprot_id_mapping_api.check_id_mapping_results_ready(VALID_NT_ACCESSION) is IdMappingJobState.FINISHED


def test_check_id_mapping_results_ready_retry_not_ready(uniprot_id_mapping_api: UniProtIDMappingAPI):
    with mock.patch.object(uniprot_id_mapping_api.session, "get") as mock_get:
        # Never finishes, retries until max attempts
        mock_get.side_effect = [
            mock.Mock(
                json=mock.Mock(return_value=TEST_UNIPROT_RUNNING_JOB_STATUS_RESPONSE), raise_for_status=mock.Mock()
            )
        ] * (uniprot_id_mapping_api.polling_tries + 1)
        assert uniprot_id_mapping_api.check_id_mapping_results_ready(VALID_NT_ACCESSION) is IdMappingJobState.PENDING


def test_check_id_mapping_results_ready_http_error(uniprot_id_mapping_api: UniProtIDMappingAPI):
    with mock.patch.object(uniprot_id_mapping_api.session, "get") as mock_get:
        mock_get.return_value.raise_for_status = mock.Mock(side_effect=HTTPError("Mocked HTTP error"))

        with pytest.raises(HTTPError):
            uniprot_id_mapping_api.check_id_mapping_results_ready(VALID_NT_ACCESSION)


def test_check_id_mapping_results_ready_http_error_on_retry(uniprot_id_mapping_api: UniProtIDMappingAPI):
    with mock.patch.object(uniprot_id_mapping_api.session, "get") as mock_get:
        # First call: not finished, Second call: http error
        mock_get.side_effect = [
            mock.Mock(
                json=mock.Mock(return_value=TEST_UNIPROT_RUNNING_JOB_STATUS_RESPONSE), raise_for_status=mock.Mock()
            ),
            mock.Mock(
                json=mock.Mock(return_value={}), raise_for_status=mock.Mock(side_effect=HTTPError("Mocked HTTP error"))
            ),
        ]

        with pytest.raises(HTTPError):
            uniprot_id_mapping_api.check_id_mapping_results_ready(VALID_NT_ACCESSION)


@pytest.mark.parametrize(
    "status_code, body, expected_state",
    [
        (200, {"jobStatus": "NEW"}, IdMappingJobState.PENDING),
        (400, TEST_UNIPROT_ERRORED_JOB_STATUS_RESPONSE, IdMappingJobState.FAILED),
        (404, TEST_UNIPROT_JOB_NOT_FOUND_RESPONSE, IdMappingJobState.FAILED),
        (200, {"jobStatus": "UNRECOGNISED"}, IdMappingJobState.FAILED),
        (200, TEST_UNIPROT_EMPTY_RESULTS_RESPONSE, IdMappingJobState.EMPTY),
        (200, {"results": [], "failedIds": [VALID_NT_ACCESSION]}, IdMappingJobState.FINISHED),
    ],
    ids=["new", "errored", "purged", "unrecognised status", "empty results", "genuine no-match"],
)
def test_check_id_mapping_results_ready_returns_the_jobs_state(
    uniprot_id_mapping_api: UniProtIDMappingAPI, requests_mock, status_code, body, expected_state
):
    requests_mock.get(
        f"{UNIPROT_ID_MAPPING_API_URL}/idmapping/status/{TEST_UNIPROT_JOB_ID}", status_code=status_code, json=body
    )

    assert uniprot_id_mapping_api.check_id_mapping_results_ready(TEST_UNIPROT_JOB_ID) is expected_state


@pytest.mark.parametrize(
    "response",
    [{"json": {"messages": ["Invalid request"]}}, {"text": "<html>Bad Request</html>"}],
    ids=["json", "not json"],
)
def test_check_id_mapping_results_ready_error_without_a_job_status_raises(
    uniprot_id_mapping_api: UniProtIDMappingAPI, requests_mock, response
):
    requests_mock.get(
        f"{UNIPROT_ID_MAPPING_API_URL}/idmapping/status/{TEST_UNIPROT_JOB_ID}", status_code=400, **response
    )

    with pytest.raises(HTTPError):
        uniprot_id_mapping_api.check_id_mapping_results_ready(TEST_UNIPROT_JOB_ID)


### UniProtIDMappingAPI.get_id_mapping_results tests


def test_get_id_mapping_results_success(uniprot_id_mapping_api: UniProtIDMappingAPI):
    with mock.patch.object(uniprot_id_mapping_api.session, "get") as mock_get:
        # First call returns redirectURL, second call returns results
        mock_get.side_effect = [
            mock.Mock(json=mock.Mock(return_value=TEST_UNIPROT_REDIRECT_RESPONSE), raise_for_status=mock.Mock()),
            mock.Mock(
                json=mock.Mock(return_value=TEST_UNIPROT_ID_MAPPING_SWISS_PROT_RESPONSE),
                raise_for_status=mock.Mock(),
            ),
        ]
        results = uniprot_id_mapping_api.get_id_mapping_results(VALID_NT_ACCESSION)
        assert "results" in results


def test_get_id_mapping_results_missing_redirect(uniprot_id_mapping_api: UniProtIDMappingAPI):
    redirect_response_without_url = TEST_UNIPROT_REDIRECT_RESPONSE.copy()
    redirect_response_without_url.pop("redirectURL")

    with mock.patch.object(uniprot_id_mapping_api.session, "get") as mock_get:
        mock_get.return_value.json.return_value = redirect_response_without_url
        mock_get.return_value.raise_for_status = mock.Mock()
        with pytest.raises(KeyError):
            uniprot_id_mapping_api.get_id_mapping_results(VALID_NT_ACCESSION)


def test_get_id_mapping_results_http_error(uniprot_id_mapping_api: UniProtIDMappingAPI):
    with mock.patch.object(uniprot_id_mapping_api.session, "get") as mock_get:
        mock_get.side_effect = HTTPError("Mocked HTTP error")
        with pytest.raises(HTTPError):
            uniprot_id_mapping_api.get_id_mapping_results(VALID_NT_ACCESSION)


### UniProtIDMappingAPI.extract_uniprot_id_from_results tests


def test_extract_uniprot_id_from_result():
    results = {
        "results": [
            {"from": "A", "to": {"primaryAccession": "P1", "entryType": SWISS_PROT_ENTRY_TYPE}},
        ]
    }
    mappings = UniProtIDMappingAPI.extract_uniprot_id_from_results(results)
    assert mappings == [{"A": {"uniprot_id": "P1", "entry_type": SWISS_PROT_ENTRY_TYPE}}]


def test_extract_uniprot_id_from_results():
    results = {
        "results": [
            {"from": "A", "to": {"primaryAccession": "P1", "entryType": SWISS_PROT_ENTRY_TYPE}},
            {"from": "B", "to": {"primaryAccession": "P2", "entryType": SWISS_PROT_ENTRY_TYPE}},
        ]
    }
    mappings = UniProtIDMappingAPI.extract_uniprot_id_from_results(results)
    assert mappings == [
        {"A": {"uniprot_id": "P1", "entry_type": SWISS_PROT_ENTRY_TYPE}},
        {"B": {"uniprot_id": "P2", "entry_type": SWISS_PROT_ENTRY_TYPE}},
    ]


def test_extract_uniprot_id_from_results_prefer_swiss_prot():
    results = {
        "results": [
            {"from": "A", "to": {"primaryAccession": "P1", "entryType": SWISS_PROT_ENTRY_TYPE}},
            {"from": "B", "to": {"primaryAccession": "P2", "entryType": "TrEMBL"}},
        ]
    }
    mappings = UniProtIDMappingAPI.extract_uniprot_id_from_results(results, prefer_swiss_prot=True)
    assert mappings == [{"A": {"uniprot_id": "P1", "entry_type": SWISS_PROT_ENTRY_TYPE}}]


def test_extract_uniprot_id_from_results_no_swiss_prot():
    results = {
        "results": [
            {"from": "A", "to": {"primaryAccession": "P1", "entryType": "TrEMBL"}},
            {"from": "B", "to": {"primaryAccession": "P2", "entryType": "TrEMBL"}},
        ]
    }
    mappings = UniProtIDMappingAPI.extract_uniprot_id_from_results(results, prefer_swiss_prot=True)
    assert mappings == [
        {"A": {"uniprot_id": "P1", "entry_type": "TrEMBL"}},
        {"B": {"uniprot_id": "P2", "entry_type": "TrEMBL"}},
    ]


def test_extract_uniprot_id_no_swiss_prot_preference():
    results = {
        "results": [
            {"from": "A", "to": {"primaryAccession": "P1", "entryType": SWISS_PROT_ENTRY_TYPE}},
            {"from": "B", "to": {"primaryAccession": "P2", "entryType": "TrEMBL"}},
        ]
    }
    mappings = UniProtIDMappingAPI.extract_uniprot_id_from_results(results, prefer_swiss_prot=False)
    assert mappings == [
        {"A": {"uniprot_id": "P1", "entry_type": SWISS_PROT_ENTRY_TYPE}},
        {"B": {"uniprot_id": "P2", "entry_type": "TrEMBL"}},
    ]


def test_extract_uniprot_id_results_not_present():
    results = {
        "not_results": [
            {"from": "A", "to": {"primaryAccession": "P1", "entryType": SWISS_PROT_ENTRY_TYPE}},
            {"from": "B", "to": {"primaryAccession": "P2", "entryType": SWISS_PROT_ENTRY_TYPE}},
        ]
    }
    mappings = UniProtIDMappingAPI.extract_uniprot_id_from_results(results)
    assert mappings == []


def test_extract_uniprot_id_invalid_result_structure():
    results = {
        "results": [
            {"not_from": "A", "to": {"primaryAccession": "P1", "entryType": SWISS_PROT_ENTRY_TYPE}},
            {"from": "B", "not_to": {"primaryAccession": "P2", "entryType": SWISS_PROT_ENTRY_TYPE}},
            {"from": "B", "to": {"notPrimaryAccession": "P2", "entryType": SWISS_PROT_ENTRY_TYPE}},
        ]
    }
    mappings = UniProtIDMappingAPI.extract_uniprot_id_from_results(results)
    assert mappings == []


def test_extract_uniprot_id_from_results_no_entry_type():
    results = {
        "results": [
            {"from": "A", "to": {"primaryAccession": "P1"}},
            {"from": "B", "to": {"primaryAccession": "P2", "entryType": SWISS_PROT_ENTRY_TYPE}},
        ]
    }
    mappings = UniProtIDMappingAPI.extract_uniprot_id_from_results(results, prefer_swiss_prot=False)
    assert mappings == [
        {"A": {"uniprot_id": "P1", "entry_type": None}},
        {"B": {"uniprot_id": "P2", "entry_type": SWISS_PROT_ENTRY_TYPE}},
    ]


def test_extract_uniprot_id_from_results_empty_list():
    results = {"results": []}
    mappings = UniProtIDMappingAPI.extract_uniprot_id_from_results(results)
    assert mappings == []


def test_extract_uniprot_id_from_results_empty():
    results = {}
    mappings = UniProtIDMappingAPI.extract_uniprot_id_from_results(results)
    assert mappings == []


### Logging across several target genes


def test_id_mapping_one_job_per_target_gene_records_each_without_collisions(
    uniprot_id_mapping_api: UniProtIDMappingAPI,
):
    def respond(payload):
        return mock.Mock(json=mock.Mock(return_value=payload), raise_for_status=mock.Mock())

    with (
        mock.patch.object(uniprot_id_mapping_api.session, "post") as mock_post,
        mock.patch.object(uniprot_id_mapping_api.session, "get") as mock_get,
        logging_context_scope() as ctx,
    ):
        for job_id, accession in (("job-1", "NM_0001.1"), ("job-2", "NM_0002.1")):
            mock_post.return_value = respond({"jobId": job_id})
            mock_get.side_effect = [
                respond(TEST_UNIPROT_FINISHED_JOB_STATUS_RESPONSE),
                respond(TEST_UNIPROT_REDIRECT_RESPONSE),
                respond(TEST_UNIPROT_ID_MAPPING_SWISS_PROT_RESPONSE),
            ]

            submitted = uniprot_id_mapping_api.submit_id_mapping("RefSeq_Nucleotide", "UniProtKB", [accession])
            assert uniprot_id_mapping_api.check_id_mapping_results_ready(submitted)
            uniprot_id_mapping_api.extract_uniprot_id_from_results(
                uniprot_id_mapping_api.get_id_mapping_results(submitted)
            )

    assert [submission["ids"] for submission in ctx["uniprot_submissions"]] == [["NM_0001.1"], ["NM_0002.1"]]
    assert ctx["uniprot_job_id"] == "job-2"
    assert ctx["total_uniprot_results"] == 2 * len(TEST_UNIPROT_ID_MAPPING_SWISS_PROT_RESPONSE["results"])

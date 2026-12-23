# ruff: noqa: E402

import pytest
import requests

pytest.importorskip("arq")

from unittest.mock import Mock

from arq.constants import default_queue_name
from sqlalchemy.exc import DBAPIError

from mavedb.lib.exceptions import CdotServiceError
from mavedb.lib.types.workflow import JobExecutionOutcome
from mavedb.models.enums.job_pipeline import DependencyType, FailureCategory, JobStatus
from mavedb.models.job_run import JobRun
from mavedb.worker.lib.managers.constants import (
    ACTIVE_JOB_STATUSES,
    COMPLETED_JOB_STATUSES,
    RETRYABLE_FAILURE_CATEGORIES,
    RETRYABLE_JOB_STATUSES,
    STARTABLE_JOB_STATUSES,
    TERMINAL_JOB_STATUSES,
)
from mavedb.worker.lib.managers.utils import (
    FAST_LANE_QUEUE_NAME,
    MAPPING_LANE_QUEUE_NAME,
    arq_queue_name,
    classify_exception,
    construct_bulk_cancellation_result,
    job_dependency_is_met,
    job_should_be_skipped_due_to_unfulfillable_dependency,
)


@pytest.mark.unit
class TestConstructBulkCancellationResultUnit:
    def test_construct_bulk_cancellation_result(self):
        reason = "Test cancellation reason"
        result = construct_bulk_cancellation_result(reason)

        assert isinstance(result, JobExecutionOutcome)
        assert result.status == JobStatus.CANCELLED
        assert result.data["reason"] == reason
        assert "timestamp" in result.data
        assert result.exception is None
        assert result.error == reason


@pytest.mark.unit
class TestJobStatusConstantsUnit:
    def test_errored_in_completed_statuses(self):
        assert JobStatus.ERRORED in COMPLETED_JOB_STATUSES

    def test_errored_in_terminal_statuses(self):
        assert JobStatus.ERRORED in TERMINAL_JOB_STATUSES

    def test_errored_in_retryable_statuses(self):
        assert JobStatus.ERRORED in RETRYABLE_JOB_STATUSES

    def test_errored_not_in_startable_statuses(self):
        assert JobStatus.ERRORED not in STARTABLE_JOB_STATUSES

    def test_errored_not_in_active_statuses(self):
        assert JobStatus.ERRORED not in ACTIVE_JOB_STATUSES


@pytest.mark.unit
class TestJobDependencyIsMetUnit:
    @pytest.mark.parametrize(
        "dependency_type, dependent_job_status, expected",
        [
            (None, "any_status", True),
            # success required dependencies-- should only be met if dependent job succeeded
            (DependencyType.SUCCESS_REQUIRED, JobStatus.SUCCEEDED, True),
            *[
                (DependencyType.SUCCESS_REQUIRED, dependent_job_status, False)
                for dependent_job_status in JobStatus._member_map_.values()
                if dependent_job_status != JobStatus.SUCCEEDED
            ],
            # completion required dependencies-- should be met if dependent job is in any terminal state
            *[
                (
                    DependencyType.COMPLETION_REQUIRED,
                    dependent_job_status,
                    dependent_job_status in COMPLETED_JOB_STATUSES,
                )
                for dependent_job_status in JobStatus._member_map_.values()
            ],
        ],
    )
    def test_job_dependency_is_met(self, dependency_type, dependent_job_status, expected):
        result = job_dependency_is_met(dependency_type, dependent_job_status)
        assert result == expected


@pytest.mark.unit
class TestJobShouldBeSkippedDueToUnfulfillableDependencyUnit:
    @pytest.mark.parametrize(
        "dependency_type, dependent_job_status, expected",
        [
            # No dependency-- should not be skipped
            (None, "any_status", False),
            # success required dependencies-- should be skipped if dependent job in terminal non-success state
            (DependencyType.SUCCESS_REQUIRED, JobStatus.SUCCEEDED, False),
            *[
                (
                    DependencyType.SUCCESS_REQUIRED,
                    dependent_job_status,
                    dependent_job_status
                    in (JobStatus.FAILED, JobStatus.ERRORED, JobStatus.SKIPPED, JobStatus.CANCELLED),
                )
                for dependent_job_status in JobStatus._member_map_.values()
            ],
            # completion required dependencies-- should be skipped if dependent job is not in a terminal state
            *[
                (
                    DependencyType.COMPLETION_REQUIRED,
                    dependent_job_status,
                    dependent_job_status in (JobStatus.CANCELLED, JobStatus.SKIPPED),
                )
                for dependent_job_status in JobStatus._member_map_.values()
            ],
        ],
    )
    def test_job_should_be_skipped_due_to_unfulfillable_dependency(
        self, dependency_type, dependent_job_status, expected
    ):
        result = job_should_be_skipped_due_to_unfulfillable_dependency(dependency_type, dependent_job_status)

        if expected:
            assert result[0] is True
            assert isinstance(result[1], str)
        else:
            assert result == (False, None)


@pytest.mark.unit
class TestClassifyException:
    """Tests for classify_exception mapping."""

    def test_connection_error_returns_network_error(self):
        assert classify_exception(ConnectionError("connection refused")) == FailureCategory.NETWORK_ERROR

    def test_timeout_error_returns_timeout(self):
        assert classify_exception(TimeoutError("timed out")) == FailureCategory.TIMEOUT

    def test_os_error_returns_network_error(self):
        assert classify_exception(OSError("socket error")) == FailureCategory.NETWORK_ERROR

    def test_connection_reset_error_returns_network_error(self):
        """ConnectionResetError is a subclass of ConnectionError, so isinstance matches."""
        assert classify_exception(ConnectionResetError("reset by peer")) == FailureCategory.NETWORK_ERROR

    def test_classify_exception_cdot_outage_is_retryable(self):
        assert classify_exception(CdotServiceError("cdot down")) in RETRYABLE_FAILURE_CATEGORIES

    def test_value_error_returns_unknown(self):
        assert classify_exception(ValueError("bad value")) == FailureCategory.UNKNOWN

    def test_runtime_error_returns_unknown(self):
        assert classify_exception(RuntimeError("unexpected")) == FailureCategory.UNKNOWN

    def test_generic_exception_returns_unknown(self):
        assert classify_exception(Exception("generic")) == FailureCategory.UNKNOWN

    @pytest.mark.parametrize(
        "status, expected, retryable",
        [
            (404, FailureCategory.DEPENDENCY_FAILURE, False),
            (408, FailureCategory.SERVICE_UNAVAILABLE, True),
            (429, FailureCategory.SERVICE_UNAVAILABLE, True),
            (500, FailureCategory.SERVICE_UNAVAILABLE, True),
            (503, FailureCategory.SERVICE_UNAVAILABLE, True),
        ],
        ids=["404", "408", "429", "500", "503"],
    )
    def test_classify_exception_http_error_returns_category_for_its_status(self, status, expected, retryable):
        response = requests.Response()
        response.status_code = status

        category = classify_exception(requests.exceptions.HTTPError(response=response))

        assert category == expected
        assert (category in RETRYABLE_FAILURE_CATEGORIES) is retryable

    @pytest.mark.parametrize(
        "exc, expected",
        [
            (requests.exceptions.HTTPError("no response"), FailureCategory.NETWORK_ERROR),
            (requests.exceptions.ConnectTimeout("slow connect"), FailureCategory.TIMEOUT),
            (requests.exceptions.ReadTimeout("slow read"), FailureCategory.TIMEOUT),
            (requests.exceptions.ConnectionError("refused"), FailureCategory.NETWORK_ERROR),
        ],
        ids=["http_error_without_response", "connect_timeout", "read_timeout", "connection_error"],
    )
    def test_classify_exception_request_without_response_is_retryable(self, exc, expected):
        category = classify_exception(exc)

        assert category == expected
        assert category in RETRYABLE_FAILURE_CATEGORIES

    @pytest.mark.parametrize(
        "form",
        ["row_security", "on_conflict", "missing_grant", "missing_sequence_grant"],
        ids=["row_security", "on_conflict", "missing_grant", "missing_sequence_grant"],
    )
    def test_classify_exception_insufficient_privilege_returns_non_retryable_configuration_error(
        self, raise_insufficient_privilege, form
    ):
        with pytest.raises(DBAPIError) as excinfo:
            raise_insufficient_privilege(form)

        category = classify_exception(excinfo.value)

        assert category == FailureCategory.CONFIGURATION_ERROR
        assert category not in RETRYABLE_FAILURE_CATEGORIES


@pytest.mark.unit
class TestArqQueueNameUnit:
    """Tests for routing JobRuns to the fast-lane or default ARQ queue."""

    @pytest.mark.parametrize("job_function", ["start_pipeline", "create_variants_for_score_set"])
    def test_fast_lane_functions_route_to_fast_lane_queue(self, job_function):
        assert arq_queue_name(Mock(spec=JobRun, job_function=job_function)) == FAST_LANE_QUEUE_NAME

    def test_arq_queue_name_mapping_job_routes_to_mapping_lane_queue(self):
        job = Mock(spec=JobRun, job_function="map_variants_for_score_set")
        assert arq_queue_name(job) == MAPPING_LANE_QUEUE_NAME

    @pytest.mark.parametrize("job_function", ["populate_vep_for_score_set", "cleanup_stalled_jobs"])
    def test_other_functions_route_to_default_queue(self, job_function):
        assert arq_queue_name(Mock(spec=JobRun, job_function=job_function)) == default_queue_name

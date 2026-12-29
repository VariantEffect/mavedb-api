# ruff: noqa: E402

import pytest

pytest.importorskip("arq")

from datetime import date

from mavedb.lib.types.workflow import JobExecutionOutcome
from mavedb.models.enums.job_pipeline import JobStatus
from mavedb.models.job_run import JobRun
from mavedb.worker.jobs.data_management.publication import mark_alleles_published_for_score_set

pytestmark = [pytest.mark.integration, pytest.mark.usefixtures("patch_db_session_ctxmgr")]

PUBLISHED = date(2026, 2, 2)


@pytest.fixture
def linked(session, setup_sample_alleles_with_caid):
    """A private score set that links one unmarked allele, and a job run to mark its alleles."""
    variant, allele = setup_sample_alleles_with_caid
    job_run = JobRun(
        job_type="data_management",
        job_function="mark_alleles_published_for_score_set",
        status=JobStatus.PENDING,
        job_params={"score_set_id": variant.score_set_id, "correlation_id": "test-corr-id"},
    )
    session.add(job_run)
    session.commit()
    return variant.score_set, allele, job_run


def _publish(session, score_set) -> None:
    for record in (score_set.experiment.experiment_set, score_set.experiment, score_set):
        record.private = False
        record.published_date = PUBLISHED
    session.commit()


@pytest.mark.asyncio
async def test_mark_alleles_published_for_score_set_published_score_set_marks_its_alleles(
    standalone_worker_context, session, linked
):
    score_set, allele, job_run = linked
    _publish(session, score_set)

    result = await mark_alleles_published_for_score_set(standalone_worker_context, job_run.id)

    assert isinstance(result, JobExecutionOutcome)
    assert result.status == JobStatus.SUCCEEDED
    assert result.data == {"marked_allele_count": 1}
    session.refresh(allele)
    assert allele.first_published_at == PUBLISHED
    session.refresh(job_run)
    assert job_run.status == JobStatus.SUCCEEDED


@pytest.mark.asyncio
async def test_mark_alleles_published_for_score_set_private_score_set_marks_nothing(
    standalone_worker_context, session, linked
):
    _, allele, job_run = linked

    result = await mark_alleles_published_for_score_set(standalone_worker_context, job_run.id)

    assert result.status == JobStatus.SUCCEEDED
    assert result.data == {"marked_allele_count": 0}
    session.refresh(allele)
    assert allele.first_published_at is None

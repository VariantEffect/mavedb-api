"""Jobs that finish publishing a score set after the request has answered."""

import logging

from mavedb.lib.alleles import mark_score_set_alleles_published
from mavedb.lib.types.workflow import JobExecutionOutcome
from mavedb.worker.jobs.utils.setup import validate_job_params
from mavedb.worker.lib.decorators.pipeline_management import with_pipeline_management
from mavedb.worker.lib.managers.job_manager import JobManager

logger = logging.getLogger(__name__)


@with_pipeline_management
async def mark_alleles_published_for_score_set(ctx: dict, job_id: int, job_manager: JobManager) -> JobExecutionOutcome:
    """Set ``first_published_at`` on the alleles a newly published score set links.

    Until this runs the alleles are still shown, through their links to the public score set; the date lets the
    ``alleles`` RLS policy skip that check. The weekly ``check_allele_first_published_at`` job reports alleles a
    failed run left unmarked.

    Job Parameters:
        - score_set_id (int): The ID of the published ScoreSet.
        - correlation_id (str): Correlation ID for tracing requests across services.
    """
    job = job_manager.get_job()

    _job_required_params = ["score_set_id", "correlation_id"]
    validate_job_params(_job_required_params, job)

    score_set_id = job.job_params["score_set_id"]  # type: ignore
    job_manager.save_to_context(
        {
            "application": "mavedb-worker",
            "function": "mark_alleles_published_for_score_set",
            "resource": score_set_id,
            "correlation_id": job.job_params["correlation_id"],  # type: ignore
        }
    )
    job_manager.update_progress(0, 100, "Marking the score set's alleles as published.")

    marked = mark_score_set_alleles_published(job_manager.db, score_set_id)
    job_manager.db.flush()

    job_manager.update_progress(100, 100, f"Marked {marked} alleles as published.")
    return JobExecutionOutcome.succeeded(data={"marked_allele_count": marked})

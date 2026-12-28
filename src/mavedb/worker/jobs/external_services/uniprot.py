"""UniProt ID mapping jobs for protein sequence annotation.

This module handles the submission and polling of UniProt ID mapping jobs
to enrich target gene metadata with UniProt identifiers. This enables
linking of genomic variants to protein-level functional information.

The mapping process is asynchronous, requiring both submission and polling
jobs to handle the UniProt API's batch processing workflow.
"""

import functools
import logging
from typing import Optional, TypedDict

from sqlalchemy import select
from sqlalchemy.orm.attributes import flag_modified

from mavedb.lib.logging.context import run_in_executor_with_logging_context
from mavedb.lib.mapping import extract_ids_from_post_mapped_metadata
from mavedb.lib.types.workflow import JobExecutionOutcome
from mavedb.lib.uniprot.id_mapping import IdMappingJobState, UniProtIDMappingAPI
from mavedb.lib.uniprot.utils import id_mapping_query_accession, infer_db_name_from_sequence_accession
from mavedb.models.enums.job_pipeline import FailureCategory
from mavedb.models.job_dependency import JobDependency
from mavedb.models.score_set import ScoreSet
from mavedb.worker.jobs.utils.setup import validate_job_params
from mavedb.worker.lib.decorators.pipeline_management import with_pipeline_management
from mavedb.worker.lib.managers.job_manager import JobManager

logger = logging.getLogger(__name__)


class MappingJob(TypedDict):
    job_id: Optional[str]
    accession: str


@with_pipeline_management
async def submit_uniprot_mapping_jobs_for_score_set(
    ctx: dict, job_id: int, job_manager: JobManager
) -> JobExecutionOutcome:
    """Submit UniProt ID mapping jobs for all target genes in a given ScoreSet.

    NOTE: This function assumes that a dependent polling job has already been created
    for the same ScoreSet. It is the responsibility of this function to ensure that
    the polling job exists and to set the `mapping_jobs` parameter on the polling job.

    Without running the polling job, the results of the submitted UniProt mapping jobs
    will never be retrieved or processed, so running this function alone is insufficient
    to complete the UniProt mapping workflow.

    Job Parameters:
        - score_set_id (int): The ID of the ScoreSet containing target genes to map.
        - correlation_id (str): Correlation ID for tracing requests across services.

    Args:
        ctx (dict): The job context dictionary.
        job_id (int): The ID of the job being executed.
        job_manager (JobManager): Manager for job lifecycle and DB operations.

    Side Effects:
        - Submits UniProt ID mapping jobs for each target gene in the ScoreSet.
        - Fetches the dependent job for this function, which is the polling job for UniProt results.
          Sets the parameter `mapping_jobs` on the polling job with a dictionary of target gene IDs to UniProt job IDs.
          TODO(#646): Split mapping jobs into one per target gene so that polling can be more granular.

    Raises:
        - UniProtPollingEnqueueError: If the dependent polling job cannot be found.

    Returns:
        dict: Result indicating success and any exception details
    """
    # Get the job definition we are working on
    job = job_manager.get_job()

    _job_required_params = ["score_set_id", "correlation_id"]
    validate_job_params(_job_required_params, job)

    # Fetch required resources based on param inputs. Safely ignore mypy warnings here, as they were checked above.
    score_set = job_manager.db.scalars(select(ScoreSet).where(ScoreSet.id == job.job_params["score_set_id"])).one()  # type: ignore
    correlation_id = job.job_params["correlation_id"]  # type: ignore

    # Setup initial context and progress
    job_manager.save_to_context(
        {
            "application": "mavedb-worker",
            "function": "submit_uniprot_mapping_jobs_for_score_set",
            "resource": score_set.urn,
            "correlation_id": correlation_id,
        }
    )
    job_manager.update_progress(0, 100, "Starting UniProt mapping job submission.")
    logger.info(msg="Started UniProt mapping job submission", extra=job_manager.logging_context())

    # Preset submitted jobs metadata so it persists even if no jobs are submitted.
    job.metadata_["submitted_jobs"] = {}
    job_manager.db.flush()

    if not score_set.target_genes:
        logger.error(
            msg=f"No target genes found for score set {score_set.urn}. Skipped UniProt mapping job submission.",
            extra=job_manager.logging_context(),
        )

        job_manager.db.flush()
        return JobExecutionOutcome.succeeded(data={"jobs_submitted": 0})

    uniprot_api = UniProtIDMappingAPI()
    job_manager.save_to_context({"total_target_genes_to_map_to_uniprot": len(score_set.target_genes)})

    mapping_jobs: dict[str, MappingJob] = {}
    for idx, target_gene in enumerate(score_set.target_genes):
        acs = extract_ids_from_post_mapped_metadata(target_gene.post_mapped_metadata)  # type: ignore
        if not acs:
            logger.warning(
                msg=f"No accession IDs found in post_mapped_metadata for target gene {target_gene.id} in score set {score_set.urn}. Skipped mapping this target.",
                extra=job_manager.logging_context(),
            )
            continue

        if len(acs) != 1:
            logger.warning(
                msg=f"More than one accession ID is associated with target gene {target_gene.id} in score set {score_set.urn}. Skipped mapping this target.",
                extra=job_manager.logging_context(),
            )
            continue

        from_db = infer_db_name_from_sequence_accession(acs[0])
        # Store the submitted form: polling matches results by the accession UniProt echoes back.
        ac_to_map = id_mapping_query_accession(acs[0], from_db)
        # Saved here because anything the client saves in the executor is lost if it raises.
        job_manager.save_to_context({"uniprot_submission_accession": ac_to_map}, overwrite=True)
        spawned_job = await run_in_executor_with_logging_context(
            None,
            functools.partial(uniprot_api.submit_id_mapping, from_db, "UniProtKB", [ac_to_map]),  # type: ignore
        )

        # Explicitly cast ints to strs in mapping job keys. These are converted to strings internally
        # by SQLAlchemy when storing job_params as JSON, so be explicit here to avoid confusion.
        mapping_jobs[str(target_gene.id)] = {"job_id": spawned_job, "accession": ac_to_map}

        job_manager.append_to_context(
            "submitted_uniprot_mapping_jobs",
            {"target_gene_id": str(target_gene.id), **mapping_jobs[str(target_gene.id)]},
        )
        job_manager.update_progress(
            int(((idx + 1) / len(score_set.target_genes)) * 95),
            100,
            f"Submitted UniProt mapping job for target gene {target_gene.name}.",
        )
        logger.info(
            msg=f"Submitted UniProt ID mapping job for target gene {target_gene.id}.",
            extra=job_manager.logging_context(),
        )

    # Save submitted jobs to job metadata for auditing purposes
    job.metadata_["submitted_jobs"] = mapping_jobs
    flag_modified(job, "metadata_")

    # If no mapping jobs were submitted, log and exit early.
    if not mapping_jobs or not any((job_info["job_id"] for job_info in mapping_jobs.values())):
        logger.warning(msg="No UniProt mapping jobs were submitted.", extra=job_manager.logging_context())
        job_manager.db.flush()
        return JobExecutionOutcome.succeeded(data={"jobs_submitted": 0})

    # It's an essential responsibility of the submit job (when submissions exist) to ensure that the polling job exists.
    dependent_polling_job = job_manager.db.scalars(
        select(JobDependency).where(JobDependency.depends_on_job_id == job.id)
    ).all()
    if not dependent_polling_job or len(dependent_polling_job) != 1:
        logger.error(
            msg=f"Could not find unique dependent polling job for UniProt mapping job {job.id}.",
            extra=job_manager.logging_context(),
        )

        job_manager.db.flush()
        return JobExecutionOutcome.failed(
            reason=f"Could not find unique dependent polling job for UniProt mapping job {job.id}.",
            data={"jobs_submitted": len(mapping_jobs)},
            failure_category=FailureCategory.SYSTEM_ERROR,
        )

    # Set mapping jobs on dependent polling job. Only one polling job per score set should be created.
    polling_job = dependent_polling_job[0].job_run
    polling_job.job_params = {
        **(polling_job.job_params or {}),
        "mapping_jobs": mapping_jobs,
    }

    logger.info(msg="Completed UniProt mapping job submission", extra=job_manager.logging_context())
    job_manager.db.flush()
    return JobExecutionOutcome.succeeded(data={"jobs_submitted": len(mapping_jobs)})


def _pending_reason(pending_jobs: list[str], unsuccessful_jobs: dict[str, IdMappingJobState]) -> str:
    """Say why genes have no UniProt results yet, naming UniProt's own failures as such."""
    states = list(unsuccessful_jobs.values())
    counts = {
        "UniProt mapping job errored": states.count(IdMappingJobState.FAILED),
        "UniProt mapping job returned an empty result": states.count(IdMappingJobState.EMPTY),
        "UniProt results not ready": len(pending_jobs) - len(states),
    }
    return " ".join(f"{problem} for {count} target gene(s)." for problem, count in counts.items() if count)


@with_pipeline_management
async def poll_uniprot_mapping_jobs_for_score_set(
    ctx: dict, job_id: int, job_manager: JobManager
) -> JobExecutionOutcome:
    """Submit UniProt ID mapping jobs for all target genes in a given ScoreSet.

    Job Parameters:
        - score_set_id (int): The ID of the ScoreSet containing target genes to map.
        - correlation_id (str): Correlation ID for tracing requests across services.
        - mapping_jobs (dict): Dictionary of target gene IDs to UniProt job IDs.

    Args:
        ctx (dict): The job context dictionary.
        job_id (int): The ID of the job being processed.
        job_manager (JobManager): Manager for job lifecycle and DB operations.

    Side Effects:
        - Polls UniProt ID mapping jobs for each target gene in the ScoreSet.
        - Updates target genes with mapped UniProt IDs in the database.
        - Resubmits UniProt jobs that failed or came back empty, and points `mapping_jobs` at the new
          UniProt job IDs so that this job's next attempt polls those.

    TODO(#646): Split mapping jobs into one per target gene so that polling can be more granular.

    Returns:
        dict: Result indicating success and any exception details
    """
    # Get the job definition we are working on
    job = job_manager.get_job()

    _job_required_params = ["score_set_id", "correlation_id", "mapping_jobs"]
    validate_job_params(_job_required_params, job)

    # Fetch required resources based on param inputs. Safely ignore mypy warnings here, as they were checked above.
    score_set = job_manager.db.scalars(select(ScoreSet).where(ScoreSet.id == job.job_params["score_set_id"])).one()  # type: ignore
    correlation_id = job.job_params["correlation_id"]  # type: ignore
    mapping_jobs: dict[str, MappingJob] = job.job_params.get("mapping_jobs", {})  # type: ignore

    # Setup initial context and progress
    job_manager.save_to_context(
        {
            "application": "mavedb-worker",
            "function": "poll_uniprot_mapping_jobs_for_score_set",
            "resource": score_set.urn,
            "correlation_id": correlation_id,
        }
    )
    job_manager.update_progress(0, 100, "Starting UniProt mapping job polling.")
    logger.info(msg="Started UniProt mapping job polling", extra=job_manager.logging_context())

    if not mapping_jobs or not any(mapping_jobs.values()):
        logger.warning(
            msg=f"No mapping jobs found in job parameters for polling UniProt mapping jobs for score set {score_set.urn}.",
            extra=job_manager.logging_context(),
        )
        job_manager.db.flush()
        return JobExecutionOutcome.succeeded(data={"genes_mapped": 0})

    # Poll each mapping job and update target genes with UniProt IDs
    uniprot_api = UniProtIDMappingAPI()
    pending_jobs = []
    unsuccessful_jobs: dict[str, IdMappingJobState] = {}
    resubmitted_jobs: dict[str, MappingJob] = {}
    failed_genes: dict[str, str] = {}
    for target_gene_id, mapping_job in mapping_jobs.items():
        mapping_job_id = mapping_job["job_id"]

        if not mapping_job_id:
            logger.warning(
                msg=f"No UniProt mapping job ID found for target gene ID {target_gene_id}. Skipped polling this job.",
                extra=job_manager.logging_context(),
            )
            continue

        # Saved here because anything the client saves in the executor is lost if it raises.
        job_manager.save_to_context({"uniprot_job_id": mapping_job_id}, overwrite=True)

        # Check if the mapping job is ready
        # The client blocks on HTTP and sleeps between status polls, so it runs off the event loop.
        job_state = await run_in_executor_with_logging_context(
            None, functools.partial(uniprot_api.check_id_mapping_results_ready, mapping_job_id)
        )
        if job_state is IdMappingJobState.PENDING:
            logger.warning(
                msg=f"Job {mapping_job_id} not ready. Will retry polling.",
                extra=job_manager.logging_context(),
            )
            pending_jobs.append(target_gene_id)
            continue

        if job_state is not IdMappingJobState.FINISHED:
            # Resubmit even on this job's last attempt: every score set that maps this accession shares the UniProt job.
            accession = mapping_job["accession"]

            # UniProt derives job IDs from the request, so repeating it returns the same empty job. Listing the
            # accession twice gets a new job with the same results. If that stops working, the job just fails.
            ids = [accession, accession] if job_state is IdMappingJobState.EMPTY else [accession]
            job_manager.save_to_context({"uniprot_submission_accession": accession}, overwrite=True)
            new_job_id = await run_in_executor_with_logging_context(
                None,
                functools.partial(
                    uniprot_api.submit_id_mapping,
                    infer_db_name_from_sequence_accession(accession),
                    "UniProtKB",
                    ids,
                ),
            )
            logger.warning(
                msg=f"UniProt job {mapping_job_id} is {job_state.value}. Resubmitted it as {new_job_id}.",
                extra=job_manager.logging_context(),
            )

            # Without a new ID, keep the old one: a gene with no job ID is skipped, not retried.
            if new_job_id:
                resubmitted_jobs[target_gene_id] = {"job_id": new_job_id, "accession": accession}

            pending_jobs.append(target_gene_id)
            unsuccessful_jobs[target_gene_id] = job_state
            continue

        # Extract mapped UniProt IDs from results
        results = await run_in_executor_with_logging_context(
            None, functools.partial(uniprot_api.get_id_mapping_results, mapping_job_id)
        )
        mapped_ids = uniprot_api.extract_uniprot_id_from_results(results)
        mapped_ac = mapping_job["accession"]

        # Handle cases where no or ambiguous results are found. These are data quality issues
        # for this specific gene — record the failure and continue mapping remaining genes.
        if not mapped_ids:
            msg = f"No UniProt ID found for accession {mapped_ac}."
            logger.error(msg=msg, extra=job_manager.logging_context())
            failed_genes[target_gene_id] = f"no_results:{mapped_ac}"
            continue

        if len(mapped_ids) != 1:
            msg = f"Ambiguous UniProt ID mapping results for accession {mapped_ac}."
            logger.error(msg=msg, extra=job_manager.logging_context())
            failed_genes[target_gene_id] = f"ambiguous_results:{mapped_ac}"
            continue

        mapped_uniprot_id = mapped_ids[0][mapped_ac]["uniprot_id"]

        # Update target gene with mapped UniProt ID
        target_gene = next(
            (tg for tg in score_set.target_genes if str(tg.id) == str(target_gene_id)),
            None,
        )
        if not target_gene:
            msg = f"Target gene ID {target_gene_id} not found in score set {score_set.urn}."
            logger.error(msg=msg, extra=job_manager.logging_context())
            failed_genes[target_gene_id] = f"gene_not_found:{target_gene_id}"
            continue

        target_gene.uniprot_id_from_mapped_metadata = mapped_uniprot_id
        job_manager.db.add(target_gene)
        logger.info(
            msg=f"Updated target gene {target_gene.id} with UniProt ID {mapped_uniprot_id}",
            extra=job_manager.logging_context(),
        )
        job_manager.update_progress(
            int((list(score_set.target_genes).index(target_gene) + 1) / len(score_set.target_genes) * 95),
            100,
            f"Polled UniProt mapping job for target gene {target_gene.name}.",
        )

    if resubmitted_jobs:
        # Reassign the whole value: the column does not track changes nested inside it.
        job.job_params = {**(job.job_params or {}), "mapping_jobs": {**mapping_jobs, **resubmitted_jobs}}

    # If any polling jobs are still pending, signal for retry via a retryable failure category.
    # The decorator will evaluate should_retry() and re-enqueue if retries remain. This is a little hacky,
    # but it allows us to avoid raising exceptions for expected cases where UniProt results aren't ready yet.
    # A future version of this workflow could be improved by leveraging the _defer_by functionality in ARQ.
    if pending_jobs:
        logger.info(
            msg=f"UniProt results not ready for target gene(s) {pending_jobs}. Requesting retry.",
            extra=job_manager.logging_context(),
        )
        job_manager.db.flush()
        return JobExecutionOutcome.failed(
            reason=_pending_reason(pending_jobs, unsuccessful_jobs),
            data={"pending_target_genes": pending_jobs},
            failure_category=FailureCategory.SERVICE_UNAVAILABLE,
        )

    if failed_genes:
        logger.warning(
            msg=f"UniProt mapping failed for {len(failed_genes)} target gene(s): {failed_genes}",
            extra=job_manager.logging_context(),
        )
        job_manager.db.flush()
        return JobExecutionOutcome.failed(
            reason=f"UniProt mapping failed for {len(failed_genes)} target gene(s).",
            data={"failed_genes": failed_genes, "genes_mapped": len(mapping_jobs) - len(failed_genes)},
            failure_category=FailureCategory.DATA_ERROR,
        )

    job_manager.db.flush()
    return JobExecutionOutcome.succeeded(data={"genes_mapped": len(mapping_jobs)})

"""Variant creation jobs for score sets.

This module contains jobs responsible for creating and validating variants
from uploaded score and count data. It handles the full variant creation
pipeline including data validation, standardization, and database persistence.
"""

import io
import logging
from typing import Optional, cast

import pandas as pd
from sqlalchemy import delete, null, select

from mavedb.data_providers.services import CSV_UPLOAD_S3_BUCKET_NAME, RESTDataProvider, s3_client
from mavedb.lib.annotation_status_manager import AnnotationStatusManager
from mavedb.lib.logging.context import format_raised_exception_info_as_dict
from mavedb.lib.mave.constants import HGVS_NT_COLUMN, HGVS_PRO_COLUMN
from mavedb.lib.pre_mapped_vrs import (
    MintFailure,
    MintResult,
    classify_mint_outcome,
    mint_variant,
    minted_columns,
    submitted_level,
)
from mavedb.lib.score_calibrations import (
    restore_calibration_variant_links,
    snapshot_calibration_variant_links,
)
from mavedb.lib.score_distribution import summarize_variant_data
from mavedb.lib.score_sets import columns_for_dataset, create_variants, create_variants_data
from mavedb.lib.types.score_calibrations import CalibrationVariantLinkSnapshot
from mavedb.lib.types.workflow import JobExecutionOutcome
from mavedb.lib.validation.dataframe.dataframe import validate_and_standardize_dataframe_pair
from mavedb.lib.validation.exceptions import ValidationError
from mavedb.models.calibration_control import CalibrationControl
from mavedb.models.enums.annotation_type import AnnotationType
from mavedb.models.enums.job_pipeline import FailureCategory
from mavedb.models.enums.mapping_state import MappingState
from mavedb.models.enums.processing_state import ProcessingState
from mavedb.models.mapped_variant import MappedVariant
from mavedb.models.score_calibration_functional_classification_variant_association import (
    score_calibration_functional_classification_variants_association_table,
)
from mavedb.models.score_set import ScoreSet
from mavedb.models.user import User
from mavedb.models.variant import Variant
from mavedb.worker.jobs.utils.setup import validate_job_params
from mavedb.worker.lib.decorators.pipeline_management import with_pipeline_management
from mavedb.worker.lib.managers.job_manager import JobManager

logger = logging.getLogger(__name__)


@with_pipeline_management
async def create_variants_for_score_set(ctx: dict, job_id: int, job_manager: JobManager) -> JobExecutionOutcome:
    """
    Create variants for a given ScoreSet based on uploaded score and count data.

    Args:
        ctx: The job context dictionary.
        job_id: The ID of the job being executed.
        job_manager: Manager for job lifecycle and DB operations.

    Job Parameters:
        - score_set_id (int): The ID of the ScoreSet to create variants for.
        - correlation_id (str): Correlation ID for tracing requests across services.
        - updater_id (int): The ID of the user performing the update.
        - scores_file_key (str): S3 key for the uploaded scores CSV file.
        - counts_file_key (str): S3 key for the uploaded counts CSV file.
        - score_columns_metadata (dict): Metadata for score columns.
        - count_columns_metadata (dict): Metadata for count columns.

    Side Effects:
        - Creates Variant and MappedVariant records in the database.

    Returns:
        dict: Result indicating success and any exception details
    """
    # Handle everything prior to score set fetch in an outer layer. Any issues prior to
    # fetching the score set should fail the job outright and we will be unable to set
    # a processing state on the score set itself.
    logger.info(msg="Starting create_variants_for_score_set job", extra=job_manager.logging_context())
    hdp: RESTDataProvider = ctx["hdp"]

    # Get the job definition we are working on
    job = job_manager.get_job()

    _job_required_params = [
        "score_set_id",
        "correlation_id",
        "updater_id",
        "scores_file_key",
        "counts_file_key",
        "score_columns_metadata",
        "count_columns_metadata",
    ]
    validate_job_params(_job_required_params, job)

    # Fetch required resources based on param inputs. Safely ignore mypy warnings here, as they were checked above.
    score_set = job_manager.db.scalars(select(ScoreSet).where(ScoreSet.id == job.job_params["score_set_id"])).one()  # type: ignore

    # Main processing block. Handled in a try/except to ensure we can set score set state appropriately,
    # which is handled independently of the job state.
    # TODO:647 In a future iteration, we should rely on the job manager itself for maintaining processing
    #          state for better cohesion. This try/except is redundant in it's duties with the job manager.
    try:
        correlation_id = job.job_params["correlation_id"]  # type: ignore
        updater_id = job.job_params["updater_id"]  # type: ignore
        score_file_key = job.job_params["scores_file_key"]  # type: ignore
        count_file_key = job.job_params["counts_file_key"]  # type: ignore
        score_columns_metadata = job.job_params["score_columns_metadata"]  # type: ignore
        count_columns_metadata = job.job_params["count_columns_metadata"]  # type: ignore

        job_manager.save_to_context(
            {
                "score_set_id": score_set.id,
                "updater_id": updater_id,
                "correlation_id": correlation_id,
                "score_file_key": score_file_key,
                "count_file_key": count_file_key,
                "bucket_name": CSV_UPLOAD_S3_BUCKET_NAME,
            }
        )
        logger.debug(msg="Fetching file resources from S3 for variant creation", extra=job_manager.logging_context())

        s3 = s3_client()
        scores = io.BytesIO()
        s3.download_fileobj(Bucket=CSV_UPLOAD_S3_BUCKET_NAME, Key=score_file_key, Fileobj=scores)
        scores.seek(0)
        scores_df = pd.read_csv(scores)

        # Counts file is optional
        counts_df = None
        if count_file_key:
            counts = io.BytesIO()
            s3.download_fileobj(Bucket=CSV_UPLOAD_S3_BUCKET_NAME, Key=count_file_key, Fileobj=counts)
            counts.seek(0)
            counts_df = pd.read_csv(counts)

        logger.debug(msg="Successfully fetched file resources from S3", extra=job_manager.logging_context())

        # Setup initial context and progress
        job_manager.save_to_context(
            {
                "application": "mavedb-worker",
                "function": "create_variants_for_score_set",
                "resource": score_set.urn,
                "correlation_id": correlation_id,
            }
        )
        job_manager.update_progress(0, 100, "Starting variant creation job.")
        logger.info(msg="Started variant creation job", extra=job_manager.logging_context())

        updated_by = job_manager.db.scalars(select(User).where(User.id == updater_id)).one()

        score_set.modified_by = updated_by
        score_set.processing_state = ProcessingState.processing
        score_set.mapping_state = MappingState.pending_variant_processing

        job_manager.save_to_context(
            {"processing_state": score_set.processing_state.name, "mapping_state": score_set.mapping_state.name}
        )

        # Flush initial score set state
        job_manager.db.add(score_set)
        job_manager.db.flush()
        job_manager.db.refresh(score_set)

        job_manager.update_progress(10, 100, "Validated score set metadata and beginning data validation.")

        if not score_set.target_genes:
            logger.warning(
                msg="No targets are associated with this score set; could not create variants.",
                extra=job_manager.logging_context(),
            )
            raise ValueError("Can't create variants when score set has no targets.")

        validated_scores, validated_counts, validated_score_columns_metadata, validated_count_columns_metadata = (
            validate_and_standardize_dataframe_pair(
                scores_df=scores_df,
                counts_df=counts_df,
                score_columns_metadata=score_columns_metadata,
                count_columns_metadata=count_columns_metadata,
                targets=score_set.target_genes,
                hdp=hdp,
            )
        )

        job_manager.update_progress(80, 100, "Data validation complete; creating variants in database.")

        score_set.dataset_columns = {
            "score_columns": columns_for_dataset(validated_scores),
            "count_columns": columns_for_dataset(validated_counts),
            "score_columns_metadata": validated_score_columns_metadata
            if validated_score_columns_metadata is not None
            else {},
            "count_columns_metadata": validated_count_columns_metadata
            if validated_count_columns_metadata is not None
            else {},
        }

        # Delete variants after validation occurs so we don't overwrite them in the case of a bad update.
        calibration_link_snapshot: list[CalibrationVariantLinkSnapshot] = []
        relink_calibrations = False
        if score_set.variants:
            existing_variants = job_manager.db.scalars(
                select(Variant.id).where(Variant.score_set_id == score_set.id)
            ).all()

            # Calibration controls and functional classification bin membership reference variants
            # without an ON DELETE action, so the variant delete below fails outright while those
            # links stand. Record what the new upload cannot regenerate, clear the links, and
            # re-establish them once the new variants exist.
            relink_calibrations = bool(score_set.score_calibrations)
            calibration_link_snapshot = snapshot_calibration_variant_links(job_manager.db, score_set)
            job_manager.db.execute(
                delete(CalibrationControl).where(CalibrationControl.variant_id.in_(existing_variants))
            )
            job_manager.db.execute(
                delete(score_calibration_functional_classification_variants_association_table).where(
                    score_calibration_functional_classification_variants_association_table.c.variant_id.in_(
                        existing_variants
                    )
                )
            )

            job_manager.db.execute(delete(MappedVariant).where(MappedVariant.variant_id.in_(existing_variants)))
            job_manager.db.execute(delete(Variant).where(Variant.id.in_(existing_variants)))

            job_manager.save_to_context({"deleted_variants": len(existing_variants)})
            score_set.num_variants = 0

            logger.info(msg="Deleted existing variants from score set.", extra=job_manager.logging_context())

            job_manager.db.flush()
            job_manager.db.refresh(score_set)

        variants_data = create_variants_data(validated_scores, validated_counts, None)

        # Mint before create_variants so each dict carries its pre_mapped_vrs* columns into the same
        # insert. submitted_level records what was submitted regardless of whether minting succeeded;
        # the mint_outcomes kept alongside each entry drive the pre_mapped_vrs annotation event below,
        # once the variants have ids. A minting failure never raises here -- mint_variant returns a
        # MintFailure instead -- so it can never fail this upload.
        seqrepo = getattr(ctx["seqrepo"], "sr", None)
        mint_outcomes: list[tuple[Optional[str], Optional[str], MintResult | MintFailure]] = []
        for variant_data in variants_data:
            # VariantData's declared value type (Optional[dict]) is imprecise for these two keys,
            # which are the submitted HGVS strings, not nested data dicts.
            variant_hgvs_nt = cast(Optional[str], variant_data.get(HGVS_NT_COLUMN))
            variant_hgvs_pro = cast(Optional[str], variant_data.get(HGVS_PRO_COLUMN))
            variant_data["submitted_level"] = submitted_level(variant_hgvs_nt, variant_hgvs_pro)  # type: ignore[assignment]

            outcome = mint_variant(
                variant_hgvs_nt,
                variant_hgvs_pro,
                score_set.target_genes,
                hdp=hdp,
                data_proxy=ctx["seqrepo"],
                seqrepo=seqrepo,
            )
            mint_outcomes.append((variant_hgvs_nt, variant_hgvs_pro, outcome))
            if isinstance(outcome, MintResult):
                variant_data.update(minted_columns(outcome))  # type: ignore[arg-type]

        score_set.score_distribution = summarize_variant_data(variant["data"] for variant in variants_data)
        create_variants(job_manager.db, score_set, variants_data)

        # create_variants uses bulk_save_objects, which doesn't populate ids, and assigns urns in
        # variants_data order, so variant_number order realigns the new rows with mint_outcomes.
        job_manager.db.flush()
        new_variant_ids = (
            job_manager.db.execute(
                select(Variant.id).where(Variant.score_set_id == score_set.id).order_by(Variant.variant_number)
            )
            .scalars()
            .all()
        )

        annotation_manager = AnnotationStatusManager(job_manager.db, job_run_id=job.id, score_set_id=score_set.id)
        for variant_id, (mint_hgvs_nt, mint_hgvs_pro, outcome) in zip(new_variant_ids, mint_outcomes):
            disposition, reason = classify_mint_outcome(mint_hgvs_nt, mint_hgvs_pro, outcome)
            annotation_manager.record_event(
                AnnotationType.PRE_MAPPED_VRS,
                variant_id=variant_id,
                disposition=disposition,
                reason=reason.value,
                source_version=outcome.vrs_version if isinstance(outcome, MintResult) else None,
                metadata=None if isinstance(outcome, MintResult) else {"error_message": str(outcome.error)},
            )
        annotation_manager.flush()

        # Scoped to the replacement path above: only links the delete broke need re-establishing, so a
        # first upload leaves calibrations alone. An empty snapshot is not the same as nothing to do,
        # though, since range-based bins are recomputed from the new scores rather than remembered.
        if relink_calibrations:
            # The new variants need ids and scores on record before anything can point at them.
            job_manager.db.flush()

            relink_report = restore_calibration_variant_links(
                job_manager.db, score_set, calibration_link_snapshot, updated_by
            )
            job_manager.save_to_context(relink_report.to_dict())

            logger.info(
                msg="Re-established calibration variant references against the newly created variants.",
                extra=job_manager.logging_context(),
            )

    except ValidationError as e:
        job_manager.db.rollback()

        score_set.processing_state = ProcessingState.failed
        score_set.mapping_state = MappingState.not_attempted
        score_set.processing_errors = {"exception": str(e), "detail": e.triggering_exceptions}
        if score_set.num_variants:
            score_set.processing_errors["exception"] = (
                f"Update failed, variants were not updated. {score_set.processing_errors.get('exception', '')}"
            )

        job_manager.save_to_context(
            {
                "processing_state": score_set.processing_state.name,
                "mapping_state": score_set.mapping_state.name,
                **format_raised_exception_info_as_dict(e),
                "created_variants": 0,
            }
        )

        # Persist score set state to survive any decorator rollback.
        job_manager.db.add(score_set)
        job_manager.db.commit()

        logger.error(
            msg="Encountered an internal exception while processing variants.", extra=job_manager.logging_context()
        )

        return JobExecutionOutcome.failed(
            reason=str(e), data={"score_set_id": score_set.id}, failure_category=FailureCategory.VALIDATION_ERROR
        )

    except Exception as e:
        job_manager.db.rollback()

        score_set.processing_state = ProcessingState.failed
        score_set.mapping_state = MappingState.not_attempted
        score_set.processing_errors = {"exception": str(e), "detail": []}
        if score_set.num_variants:
            score_set.processing_errors["exception"] = (
                f"Update failed, variants were not updated. {score_set.processing_errors.get('exception', '')}"
            )

        job_manager.save_to_context(
            {
                "processing_state": score_set.processing_state.name,
                "mapping_state": score_set.mapping_state.name,
                **format_raised_exception_info_as_dict(e),
                "created_variants": 0,
            }
        )

        # Persist score set state to survive any decorator rollback.
        job_manager.db.add(score_set)
        job_manager.db.commit()

        logger.error(
            msg="Encountered an internal exception while processing variants.", extra=job_manager.logging_context()
        )
        raise

    # Success path
    score_set.processing_state = ProcessingState.success
    score_set.mapping_state = MappingState.queued
    score_set.processing_errors = null()

    job_manager.save_to_context(
        {
            "processing_state": score_set.processing_state.name,
            "mapping_state": score_set.mapping_state.name,
            "created_variants": score_set.num_variants,
        }
    )

    job_manager.db.add(score_set)
    job_manager.db.flush()
    job_manager.db.refresh(score_set)

    logger.info(msg="Added new variants to score set.", extra=job_manager.logging_context())
    return JobExecutionOutcome.succeeded(data={"score_set_id": score_set.id, "variant_count": score_set.num_variants})

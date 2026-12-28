# ruff: noqa: E402

import pytest

pytest.importorskip("arq")

import threading
from unittest.mock import patch
from urllib.parse import parse_qs

import requests

from mavedb.lib.types.workflow import JobExecutionOutcome
from mavedb.lib.uniprot.constants import UNIPROT_ID_MAPPING_API_URL
from mavedb.lib.uniprot.id_mapping import IdMappingJobState
from mavedb.models.enums.job_pipeline import FailureCategory, JobStatus, PipelineStatus
from mavedb.models.target_gene import TargetGene
from mavedb.models.target_sequence import TargetSequence
from mavedb.worker.jobs.external_services.uniprot import (
    poll_uniprot_mapping_jobs_for_score_set,
    submit_uniprot_mapping_jobs_for_score_set,
)
from mavedb.worker.lib.managers.job_manager import JobManager
from tests.helpers.constants import (
    TEST_UNIPROT_EMPTY_RESULTS_RESPONSE,
    TEST_UNIPROT_ERRORED_JOB_STATUS_RESPONSE,
    TEST_UNIPROT_ID_MAPPING_SWISS_PROT_RESPONSE,
    TEST_UNIPROT_JOB_NOT_FOUND_RESPONSE,
    TEST_UNIPROT_SWISS_PROT_TYPE,
    VALID_NT_ACCESSION,
    VALID_NT_ACCESSION_UNVERSIONED,
    VALID_PRO_ACCESSION,
    VALID_UNIPROT_ACCESSION,
)

pytestmark = pytest.mark.usefixtures("patch_db_session_ctxmgr")


@pytest.mark.unit
@pytest.mark.asyncio
class TestSubmitUniprotMappingJobsForScoreSetUnit:
    """Unit tests for submit_uniprot_mapping_jobs_for_score_set function."""

    async def test_submit_uniprot_mapping_jobs_no_targets(
        self,
        session,
        mock_worker_ctx,
        with_populated_domain_data,
        with_submit_uniprot_mapping_job,
        sample_score_set,
        sample_submit_uniprot_mapping_jobs_run,
    ):
        """Test submitting UniProt mapping jobs when no target genes are present."""

        # Ensure the sample score set has no target genes
        sample_score_set.target_genes = []
        session.commit()

        job_result = await submit_uniprot_mapping_jobs_for_score_set(
            mock_worker_ctx,
            1,
            JobManager(
                db=session,
                redis=mock_worker_ctx["redis"],
                job_id=sample_submit_uniprot_mapping_jobs_run.id,
            ),
        )

        assert isinstance(job_result, JobExecutionOutcome)
        assert job_result.status == JobStatus.SUCCEEDED

        # Verify that the job metadata contains no submitted jobs
        session.refresh(sample_submit_uniprot_mapping_jobs_run)
        assert sample_submit_uniprot_mapping_jobs_run.metadata_["submitted_jobs"] == {}

    async def test_submit_uniprot_mapping_jobs_no_acs_in_post_mapped_metadata(
        self,
        session,
        mock_worker_ctx,
        with_populated_domain_data,
        with_submit_uniprot_mapping_job,
        with_dummy_polling_job_for_submission_run,
        sample_score_set,
        sample_submit_uniprot_mapping_jobs_run,
    ):
        """Test submitting UniProt mapping jobs when no ACs are present in post mapped metadata."""

        job_result = await submit_uniprot_mapping_jobs_for_score_set(
            mock_worker_ctx,
            1,
            JobManager(
                db=session,
                redis=mock_worker_ctx["redis"],
                job_id=sample_submit_uniprot_mapping_jobs_run.id,
            ),
        )

        assert isinstance(job_result, JobExecutionOutcome)
        assert job_result.status == JobStatus.SUCCEEDED

        # Verify that the job metadata contains no submitted jobs
        session.refresh(sample_submit_uniprot_mapping_jobs_run)
        assert sample_submit_uniprot_mapping_jobs_run.metadata_["submitted_jobs"] == {}

    async def test_submit_uniprot_mapping_jobs_too_many_acs_in_post_mapped_metadata(
        self,
        session,
        mock_worker_ctx,
        with_populated_domain_data,
        with_submit_uniprot_mapping_job,
        with_dummy_polling_job_for_submission_run,
        sample_score_set,
        sample_submit_uniprot_mapping_jobs_run,
    ):
        """Test submitting UniProt mapping jobs when too many ACs are present in post mapped metadata."""

        # Arrange the post mapped metadata to have multiple ACs
        target_gene = sample_score_set.target_genes[0]
        target_gene.post_mapped_metadata = {"protein": {"sequence_accessions": [VALID_NT_ACCESSION, "P67890"]}}
        session.commit()

        job_result = await submit_uniprot_mapping_jobs_for_score_set(
            mock_worker_ctx,
            1,
            JobManager(
                db=session,
                redis=mock_worker_ctx["redis"],
                job_id=sample_submit_uniprot_mapping_jobs_run.id,
            ),
        )

        assert isinstance(job_result, JobExecutionOutcome)
        assert job_result.status == JobStatus.SUCCEEDED

        # Verify that the job metadata contains no submitted jobs
        session.refresh(sample_submit_uniprot_mapping_jobs_run)
        assert sample_submit_uniprot_mapping_jobs_run.metadata_["submitted_jobs"] == {}

    async def test_submit_uniprot_mapping_jobs_no_jobs_submitted(
        self,
        session,
        mock_worker_ctx,
        with_populated_domain_data,
        with_submit_uniprot_mapping_job,
        with_dummy_polling_job_for_submission_run,
        sample_score_set,
        sample_submit_uniprot_mapping_jobs_run,
    ):
        """Test submitting UniProt mapping jobs when no jobs are submitted."""

        # Arrange the post mapped metadata to have a single AC
        target_gene = sample_score_set.target_genes[0]
        target_gene.post_mapped_metadata = {"protein": {"sequence_accessions": [VALID_NT_ACCESSION]}}
        session.commit()

        with patch(
            "mavedb.worker.jobs.external_services.uniprot.UniProtIDMappingAPI.submit_id_mapping",
            return_value=None,
        ):
            job_result = await submit_uniprot_mapping_jobs_for_score_set(
                mock_worker_ctx,
                1,
                JobManager(
                    db=session,
                    redis=mock_worker_ctx["redis"],
                    job_id=sample_submit_uniprot_mapping_jobs_run.id,
                ),
            )

        assert isinstance(job_result, JobExecutionOutcome)
        assert job_result.status == JobStatus.SUCCEEDED

        # Verify that the job metadata contains no submitted jobs
        session.refresh(sample_submit_uniprot_mapping_jobs_run)
        assert sample_submit_uniprot_mapping_jobs_run.metadata_["submitted_jobs"] == {
            "1": {"job_id": None, "accession": VALID_NT_ACCESSION_UNVERSIONED}
        }

    async def test_submit_uniprot_mapping_jobs_api_failure_raises(
        self,
        session,
        mock_worker_ctx,
        with_populated_domain_data,
        with_submit_uniprot_mapping_job,
        with_dummy_polling_job_for_submission_run,
        sample_score_set,
        sample_submit_uniprot_mapping_jobs_run,
    ):
        """Test handling of UniProt API failure during job submission."""

        # Arrange the post mapped metadata to have a single AC
        target_gene = sample_score_set.target_genes[0]
        target_gene.post_mapped_metadata = {"protein": {"sequence_accessions": [VALID_NT_ACCESSION]}}
        session.commit()

        with (
            patch(
                "mavedb.worker.jobs.external_services.uniprot.UniProtIDMappingAPI.submit_id_mapping",
                side_effect=Exception("UniProt API failure"),
            ),
            pytest.raises(Exception, match="UniProt API failure"),
        ):
            await submit_uniprot_mapping_jobs_for_score_set(
                mock_worker_ctx,
                1,
                JobManager(
                    db=session,
                    redis=mock_worker_ctx["redis"],
                    job_id=sample_submit_uniprot_mapping_jobs_run.id,
                ),
            )

        # Verify that the job metadata contains no submitted jobs
        session.refresh(sample_submit_uniprot_mapping_jobs_run)
        assert sample_submit_uniprot_mapping_jobs_run.metadata_["submitted_jobs"] == {}

    async def test_submit_uniprot_mapping_jobs_failed_submission_leaves_its_accession_in_the_log_context(
        self,
        session,
        mock_worker_ctx,
        with_populated_domain_data,
        with_submit_uniprot_mapping_job,
        sample_submit_uniprot_mapping_jobs_run,
        sample_score_set,
    ):
        sample_score_set.target_genes[0].post_mapped_metadata = {
            "protein": {"sequence_accessions": [VALID_NT_ACCESSION]}
        }
        session.commit()
        job_manager = JobManager(
            db=session, redis=mock_worker_ctx["redis"], job_id=sample_submit_uniprot_mapping_jobs_run.id
        )

        with (
            patch(
                "mavedb.worker.jobs.external_services.uniprot.UniProtIDMappingAPI.submit_id_mapping",
                side_effect=requests.exceptions.ReadTimeout(),
            ),
            pytest.raises(requests.exceptions.ReadTimeout),
        ):
            await submit_uniprot_mapping_jobs_for_score_set(mock_worker_ctx, 1, job_manager)

        assert job_manager.logging_context()["uniprot_submission_accession"] == VALID_NT_ACCESSION_UNVERSIONED

    async def test_submit_uniprot_mapping_jobs_raises_dependent_job_not_available(
        self,
        session,
        mock_worker_ctx,
        with_populated_domain_data,
        with_submit_uniprot_mapping_job,
        sample_score_set,
        sample_submit_uniprot_mapping_jobs_run,
    ):
        """Test handling when dependent polling job is not available."""

        # Arrange the post mapped metadata to have a single AC
        target_gene = sample_score_set.target_genes[0]
        target_gene.post_mapped_metadata = {"protein": {"sequence_accessions": [VALID_NT_ACCESSION]}}
        session.commit()

        with patch(
            "mavedb.worker.jobs.external_services.uniprot.UniProtIDMappingAPI.submit_id_mapping",
            return_value="job_12345",
        ):
            result = await submit_uniprot_mapping_jobs_for_score_set(
                mock_worker_ctx,
                1,
                JobManager(
                    db=session,
                    redis=mock_worker_ctx["redis"],
                    job_id=sample_submit_uniprot_mapping_jobs_run.id,
                ),
            )

        assert isinstance(result, JobExecutionOutcome)
        assert result.status == JobStatus.FAILED

        # Verify that the job metadata contains the submitted jobs (which were submitted before the error)
        session.refresh(sample_submit_uniprot_mapping_jobs_run)
        assert sample_submit_uniprot_mapping_jobs_run.metadata_["submitted_jobs"] == {
            "1": {"job_id": "job_12345", "accession": VALID_NT_ACCESSION_UNVERSIONED}
        }

    async def test_submit_uniprot_mapping_jobs_successful_submission(
        self,
        session,
        mock_worker_ctx,
        with_populated_domain_data,
        with_submit_uniprot_mapping_job,
        with_dummy_polling_job_for_submission_run,
        sample_score_set,
        sample_submit_uniprot_mapping_jobs_run,
        sample_dummy_polling_job_for_submission_run,
    ):
        """Test successful submission of UniProt mapping jobs."""

        # Arrange the post mapped metadata to have a single AC
        target_gene = sample_score_set.target_genes[0]
        target_gene.post_mapped_metadata = {"protein": {"sequence_accessions": [VALID_NT_ACCESSION]}}
        session.commit()

        with patch(
            "mavedb.worker.jobs.external_services.uniprot.UniProtIDMappingAPI.submit_id_mapping",
            return_value="job_12345",
        ):
            job_result = await submit_uniprot_mapping_jobs_for_score_set(
                mock_worker_ctx,
                1,
                JobManager(
                    db=session,
                    redis=mock_worker_ctx["redis"],
                    job_id=sample_submit_uniprot_mapping_jobs_run.id,
                ),
            )

        assert isinstance(job_result, JobExecutionOutcome)
        assert job_result.status == JobStatus.SUCCEEDED

        expected_submitted_jobs = {"1": {"job_id": "job_12345", "accession": VALID_NT_ACCESSION_UNVERSIONED}}

        # Verify that the job metadata contains the submitted job
        session.refresh(sample_submit_uniprot_mapping_jobs_run)
        assert sample_submit_uniprot_mapping_jobs_run.metadata_["submitted_jobs"] == expected_submitted_jobs

        # Verify that polling job params have been updated correctly
        session.refresh(sample_dummy_polling_job_for_submission_run)
        assert sample_dummy_polling_job_for_submission_run.job_params["mapping_jobs"] == expected_submitted_jobs

    @pytest.mark.parametrize(
        "post_mapped_metadata, expected_from_db, expected_accession",
        [
            (
                {"cdna": {"sequence_accessions": [VALID_NT_ACCESSION]}},
                "RefSeq_Nucleotide",
                VALID_NT_ACCESSION_UNVERSIONED,
            ),
            ({"protein": {"sequence_accessions": [VALID_PRO_ACCESSION]}}, "RefSeq_Protein", VALID_PRO_ACCESSION),
        ],
    )
    async def test_submit_uniprot_mapping_jobs_submits_query_form_of_accession(
        self,
        session,
        mock_worker_ctx,
        with_populated_domain_data,
        with_submit_uniprot_mapping_job,
        with_dummy_polling_job_for_submission_run,
        sample_score_set,
        sample_submit_uniprot_mapping_jobs_run,
        sample_dummy_polling_job_for_submission_run,
        post_mapped_metadata,
        expected_from_db,
        expected_accession,
    ):
        """NM_ accessions are submitted unversioned, other accessions as-is, and the submitted
        form is what the polling job receives to match results against."""
        target_gene = sample_score_set.target_genes[0]
        target_gene.post_mapped_metadata = post_mapped_metadata
        session.commit()

        with patch(
            "mavedb.worker.jobs.external_services.uniprot.UniProtIDMappingAPI.submit_id_mapping",
            return_value="job_12345",
        ) as mock_submit:
            job_result = await submit_uniprot_mapping_jobs_for_score_set(
                mock_worker_ctx,
                1,
                JobManager(
                    db=session,
                    redis=mock_worker_ctx["redis"],
                    job_id=sample_submit_uniprot_mapping_jobs_run.id,
                ),
            )

        assert job_result.status == JobStatus.SUCCEEDED
        mock_submit.assert_called_once_with(expected_from_db, "UniProtKB", [expected_accession])

        session.refresh(sample_dummy_polling_job_for_submission_run)
        assert sample_dummy_polling_job_for_submission_run.job_params["mapping_jobs"] == {
            "1": {"job_id": "job_12345", "accession": expected_accession}
        }

    async def test_submit_uniprot_mapping_jobs_partial_submission(
        self,
        session,
        mock_worker_ctx,
        with_populated_domain_data,
        with_submit_uniprot_mapping_job,
        with_dummy_polling_job_for_submission_run,
        sample_score_set,
        sample_submit_uniprot_mapping_jobs_run,
        sample_dummy_polling_job_for_submission_run,
    ):
        """Test partial submission of UniProt mapping jobs."""

        # Add another target gene to the score set to simulate multiple submissions
        new_target_gene = TargetGene(
            score_set_id=sample_score_set.id,
            name="TP53",
            category="protein_coding",
            target_sequence=TargetSequence(sequence="MEEPQSDPSV", sequence_type="protein"),
        )
        session.add(new_target_gene)
        session.commit()

        # Arrange the post mapped metadata to have a single AC for both target genes
        target_gene_1 = sample_score_set.target_genes[0]
        target_gene_1.post_mapped_metadata = {"protein": {"sequence_accessions": [VALID_NT_ACCESSION]}}
        target_gene_2 = new_target_gene
        target_gene_2.post_mapped_metadata = {"protein": {"sequence_accessions": ["NM_000546"]}}
        session.commit()

        with patch(
            "mavedb.worker.jobs.external_services.uniprot.UniProtIDMappingAPI.submit_id_mapping",
            side_effect=["job_12345", None],
        ):
            job_result = await submit_uniprot_mapping_jobs_for_score_set(
                mock_worker_ctx,
                1,
                JobManager(
                    db=session,
                    redis=mock_worker_ctx["redis"],
                    job_id=sample_submit_uniprot_mapping_jobs_run.id,
                ),
            )

        assert isinstance(job_result, JobExecutionOutcome)
        assert job_result.status == JobStatus.SUCCEEDED

        expected_submitted_jobs = {
            "1": {"job_id": "job_12345", "accession": VALID_NT_ACCESSION_UNVERSIONED},
            "2": {"job_id": None, "accession": "NM_000546"},
        }

        # Verify that the job metadata contains both submitted and failed jobs
        session.refresh(sample_submit_uniprot_mapping_jobs_run)
        assert sample_submit_uniprot_mapping_jobs_run.metadata_["submitted_jobs"] == expected_submitted_jobs

        # Verify that polling job params have been updated correctly
        session.refresh(sample_dummy_polling_job_for_submission_run)
        assert sample_dummy_polling_job_for_submission_run.job_params["mapping_jobs"] == expected_submitted_jobs


@pytest.mark.integration
@pytest.mark.asyncio
class TestSubmitUniprotMappingJobsForScoreSetIntegration:
    """Integration tests for submit_uniprot_mapping_jobs_for_score_set function."""

    async def test_submit_uniprot_mapping_jobs_success_independent_ctx(
        self,
        session,
        mock_worker_ctx,
        with_populated_domain_data,
        with_submit_uniprot_mapping_job,
        with_dummy_polling_job_for_submission_run,
        sample_score_set,
        sample_submit_uniprot_mapping_jobs_run,
        sample_dummy_polling_job_for_submission_run,
    ):
        """Integration test for submitting UniProt mapping jobs."""

        # Add an accession to the target gene's post mapped metadata
        target_gene = sample_score_set.target_genes[0]
        target_gene.post_mapped_metadata = {"protein": {"sequence_accessions": [VALID_NT_ACCESSION]}}
        session.commit()

        with (
            patch(
                "mavedb.worker.jobs.external_services.uniprot.UniProtIDMappingAPI.submit_id_mapping",
                return_value="job_12345",
            ) as mock_submit_id_mapping,
        ):
            job_result = await submit_uniprot_mapping_jobs_for_score_set(
                mock_worker_ctx, sample_submit_uniprot_mapping_jobs_run.id
            )

        mock_submit_id_mapping.assert_called_once()
        assert isinstance(job_result, JobExecutionOutcome)
        assert job_result.status == JobStatus.SUCCEEDED

        expected_submitted_jobs = {"1": {"job_id": "job_12345", "accession": VALID_NT_ACCESSION_UNVERSIONED}}

        # Verify that the job metadata contains the submitted job
        session.refresh(sample_submit_uniprot_mapping_jobs_run)
        sample_submit_uniprot_mapping_jobs_run.metadata_["submitted_jobs"] == expected_submitted_jobs

        # Verify that polling job params have been updated correctly
        session.refresh(sample_dummy_polling_job_for_submission_run)
        assert sample_dummy_polling_job_for_submission_run.job_params["mapping_jobs"] == expected_submitted_jobs

        # Verify that the submission job was completed successfully
        session.refresh(sample_submit_uniprot_mapping_jobs_run)
        assert sample_submit_uniprot_mapping_jobs_run.status == JobStatus.SUCCEEDED

        # Verify that the dependent polling job is still pending (non-pipeline ctx)
        session.refresh(sample_dummy_polling_job_for_submission_run)
        assert sample_dummy_polling_job_for_submission_run.status == JobStatus.PENDING

    async def test_submit_uniprot_mapping_jobs_success_pipeline_ctx(
        self,
        session,
        mock_worker_ctx,
        with_populated_domain_data,
        with_submit_uniprot_mapping_jobs_pipeline,
        with_dummy_polling_job_for_submission_run,
        sample_submit_uniprot_mapping_jobs_run_in_pipeline,
        sample_submit_uniprot_mapping_jobs_pipeline,
        sample_dummy_polling_job_for_submission_run_in_pipeline,
        sample_score_set,
    ):
        """Integration test for submitting UniProt mapping jobs in a pipeline context."""

        # Add an accession to the target gene's post mapped metadata
        target_gene = sample_score_set.target_genes[0]
        target_gene.post_mapped_metadata = {"protein": {"sequence_accessions": [VALID_NT_ACCESSION]}}
        session.commit()

        with (
            patch(
                "mavedb.worker.jobs.external_services.uniprot.UniProtIDMappingAPI.submit_id_mapping",
                return_value="job_12345",
            ) as mock_submit_id_mapping,
        ):
            job_result = await submit_uniprot_mapping_jobs_for_score_set(
                mock_worker_ctx, sample_submit_uniprot_mapping_jobs_run_in_pipeline.id
            )

        mock_submit_id_mapping.assert_called_once()
        assert isinstance(job_result, JobExecutionOutcome)
        assert job_result.status == JobStatus.SUCCEEDED

        expected_submitted_jobs = {"1": {"job_id": "job_12345", "accession": VALID_NT_ACCESSION_UNVERSIONED}}

        # Verify that the job metadata contains the submitted job
        session.refresh(sample_submit_uniprot_mapping_jobs_run_in_pipeline)
        sample_submit_uniprot_mapping_jobs_run_in_pipeline.metadata_["submitted_jobs"] == expected_submitted_jobs

        # Verify that polling job params have been updated correctly
        session.refresh(sample_dummy_polling_job_for_submission_run_in_pipeline)
        assert (
            sample_dummy_polling_job_for_submission_run_in_pipeline.job_params["mapping_jobs"]
            == expected_submitted_jobs
        )

        # Verify that the submission job was completed successfully
        session.refresh(sample_submit_uniprot_mapping_jobs_run_in_pipeline)
        assert sample_submit_uniprot_mapping_jobs_run_in_pipeline.status == JobStatus.SUCCEEDED

        # Verify that the dependent polling job is now queued (pipeline ctx)
        session.refresh(sample_dummy_polling_job_for_submission_run_in_pipeline)
        assert sample_dummy_polling_job_for_submission_run_in_pipeline.status == JobStatus.QUEUED

        # Verify that the pipeline run status is running
        session.refresh(sample_submit_uniprot_mapping_jobs_pipeline)
        assert sample_submit_uniprot_mapping_jobs_pipeline.status == PipelineStatus.RUNNING

    async def test_submit_uniprot_mapping_jobs_no_targets(
        self,
        session,
        mock_worker_ctx,
        with_populated_domain_data,
        with_submit_uniprot_mapping_job,
        with_dummy_polling_job_for_submission_run,
        sample_score_set,
        sample_submit_uniprot_mapping_jobs_run,
        sample_dummy_polling_job_for_submission_run,
    ):
        """Integration test for submitting UniProt mapping jobs when no target genes are present."""

        # Ensure the sample score set has no target genes
        sample_score_set.target_genes = []
        session.commit()

        with (
            patch(
                "mavedb.worker.jobs.external_services.uniprot.UniProtIDMappingAPI.submit_id_mapping",
                return_value="job_12345",
            ) as mock_submit_id_mapping,
        ):
            job_result = await submit_uniprot_mapping_jobs_for_score_set(
                mock_worker_ctx, sample_submit_uniprot_mapping_jobs_run.id
            )

        mock_submit_id_mapping.assert_not_called()
        assert isinstance(job_result, JobExecutionOutcome)
        assert job_result.status == JobStatus.SUCCEEDED

        # Verify that the job metadata contains no submitted jobs
        session.refresh(sample_submit_uniprot_mapping_jobs_run)
        assert sample_submit_uniprot_mapping_jobs_run.metadata_["submitted_jobs"] == {}

        # Verify that the submission job was completed successfully
        session.refresh(sample_submit_uniprot_mapping_jobs_run)
        assert sample_submit_uniprot_mapping_jobs_run.status == JobStatus.SUCCEEDED

        # Verify that the dependent polling job is still pending and no param changes were made
        assert sample_dummy_polling_job_for_submission_run.status == JobStatus.PENDING
        assert sample_dummy_polling_job_for_submission_run.job_params.get("mapping_jobs") == {}

    async def test_submit_uniprot_mapping_jobs_no_acs_in_post_mapped_metadata(
        self,
        session,
        mock_worker_ctx,
        with_populated_domain_data,
        with_submit_uniprot_mapping_job,
        with_dummy_polling_job_for_submission_run,
        sample_score_set,
        sample_submit_uniprot_mapping_jobs_run,
        sample_dummy_polling_job_for_submission_run,
    ):
        """Integration test for submitting UniProt mapping jobs when no ACs are present in post mapped metadata."""

        with (
            patch(
                "mavedb.worker.jobs.external_services.uniprot.UniProtIDMappingAPI.submit_id_mapping",
                return_value="job_12345",
            ) as mock_submit_id_mapping,
        ):
            job_result = await submit_uniprot_mapping_jobs_for_score_set(
                mock_worker_ctx, sample_submit_uniprot_mapping_jobs_run.id
            )

        mock_submit_id_mapping.assert_not_called()
        assert isinstance(job_result, JobExecutionOutcome)
        assert job_result.status == JobStatus.SUCCEEDED

        # Verify that the job metadata contains no submitted jobs
        session.refresh(sample_submit_uniprot_mapping_jobs_run)
        assert sample_submit_uniprot_mapping_jobs_run.metadata_["submitted_jobs"] == {}

        # Verify that the submission job was completed successfully
        session.refresh(sample_submit_uniprot_mapping_jobs_run)
        assert sample_submit_uniprot_mapping_jobs_run.status == JobStatus.SUCCEEDED

        # Verify that the dependent polling job is still pending and no param changes were made
        assert sample_dummy_polling_job_for_submission_run.status == JobStatus.PENDING
        assert sample_dummy_polling_job_for_submission_run.job_params.get("mapping_jobs") == {}

    async def test_submit_uniprot_mapping_jobs_too_many_acs_in_post_mapped_metadata(
        self,
        session,
        mock_worker_ctx,
        with_populated_domain_data,
        with_submit_uniprot_mapping_job,
        with_dummy_polling_job_for_submission_run,
        sample_score_set,
        sample_submit_uniprot_mapping_jobs_run,
        sample_dummy_polling_job_for_submission_run,
    ):
        """Integration test for submitting UniProt mapping jobs when too many ACs are present in post mapped metadata."""

        with (
            patch(
                "mavedb.worker.jobs.external_services.uniprot.UniProtIDMappingAPI.submit_id_mapping",
                return_value="job_12345",
            ) as mock_submit_id_mapping,
        ):
            job_result = await submit_uniprot_mapping_jobs_for_score_set(
                mock_worker_ctx, sample_submit_uniprot_mapping_jobs_run.id
            )

        mock_submit_id_mapping.assert_not_called()
        assert isinstance(job_result, JobExecutionOutcome)
        assert job_result.status == JobStatus.SUCCEEDED

        # Verify that the job metadata contains no submitted jobs
        session.refresh(sample_submit_uniprot_mapping_jobs_run)
        assert sample_submit_uniprot_mapping_jobs_run.metadata_["submitted_jobs"] == {}

        # Verify that the submission job was completed successfully
        session.refresh(sample_submit_uniprot_mapping_jobs_run)
        assert sample_submit_uniprot_mapping_jobs_run.status == JobStatus.SUCCEEDED

        # Verify that the dependent polling job is still pending and no param changes were made
        assert sample_dummy_polling_job_for_submission_run.status == JobStatus.PENDING
        assert sample_dummy_polling_job_for_submission_run.job_params.get("mapping_jobs") == {}

    async def test_submit_uniprot_mapping_jobs_propagates_exceptions(
        self,
        session,
        mock_worker_ctx,
        with_populated_domain_data,
        with_submit_uniprot_mapping_job,
        with_dummy_polling_job_for_submission_run,
        sample_score_set,
        sample_submit_uniprot_mapping_jobs_run,
        sample_dummy_polling_job_for_submission_run,
    ):
        """Integration test to ensure exceptions during UniProt mapping job submission are propagated to decorators."""

        # Add an accession to the target gene's post mapped metadata
        target_gene = sample_score_set.target_genes[0]
        target_gene.post_mapped_metadata = {"protein": {"sequence_accessions": [VALID_NT_ACCESSION]}}
        session.commit()

        with (
            patch(
                "mavedb.worker.jobs.external_services.uniprot.UniProtIDMappingAPI.submit_id_mapping",
                side_effect=Exception("UniProt API failure"),
            ),
            patch("mavedb.worker.lib.decorators.job_management.send_slack_job_error") as mock_send_slack_job_error,
        ):
            result = await submit_uniprot_mapping_jobs_for_score_set(
                mock_worker_ctx, sample_submit_uniprot_mapping_jobs_run.id
            )

        mock_send_slack_job_error.assert_called_once()
        assert isinstance(result, JobExecutionOutcome)
        assert result.status == JobStatus.ERRORED
        assert isinstance(result.exception, Exception)

        # Verify that the job metadata contains no submitted jobs
        session.refresh(sample_submit_uniprot_mapping_jobs_run)
        assert sample_submit_uniprot_mapping_jobs_run.metadata_.get("submitted_jobs") is None

        # Verify that the submission job errored
        session.refresh(sample_submit_uniprot_mapping_jobs_run)
        assert sample_submit_uniprot_mapping_jobs_run.status == JobStatus.ERRORED

        # Verify that the dependent polling job is still pending and no param changes were made
        assert sample_dummy_polling_job_for_submission_run.status == JobStatus.PENDING
        assert sample_dummy_polling_job_for_submission_run.job_params.get("mapping_jobs") == {}

    async def test_submit_uniprot_mapping_jobs_no_jobs_submitted(
        self,
        session,
        mock_worker_ctx,
        with_populated_domain_data,
        with_submit_uniprot_mapping_job,
        with_dummy_polling_job_for_submission_run,
        sample_score_set,
        sample_submit_uniprot_mapping_jobs_run,
        sample_dummy_polling_job_for_submission_run,
    ):
        """Integration test for submitting UniProt mapping jobs when no jobs are submitted."""

        # Add an accession to the target gene's post mapped metadata
        target_gene = sample_score_set.target_genes[0]
        target_gene.post_mapped_metadata = {"protein": {"sequence_accessions": [VALID_NT_ACCESSION]}}
        session.commit()

        with (
            patch(
                "mavedb.worker.jobs.external_services.uniprot.UniProtIDMappingAPI.submit_id_mapping",
                return_value=None,
            ),
        ):
            job_result = await submit_uniprot_mapping_jobs_for_score_set(
                mock_worker_ctx, sample_submit_uniprot_mapping_jobs_run.id
            )

        assert isinstance(job_result, JobExecutionOutcome)
        assert job_result.status == JobStatus.SUCCEEDED

        # Verify that the job metadata contains no submitted jobs
        session.refresh(sample_submit_uniprot_mapping_jobs_run)
        assert sample_submit_uniprot_mapping_jobs_run.metadata_["submitted_jobs"] == {
            "1": {"job_id": None, "accession": VALID_NT_ACCESSION_UNVERSIONED}
        }

        # Verify that the submission job was completed successfully
        session.refresh(sample_submit_uniprot_mapping_jobs_run)
        assert sample_submit_uniprot_mapping_jobs_run.status == JobStatus.SUCCEEDED

        # Verify that the dependent polling job is still pending and no param changes were made
        assert sample_dummy_polling_job_for_submission_run.status == JobStatus.PENDING
        assert sample_dummy_polling_job_for_submission_run.job_params.get("mapping_jobs") == {}

    async def test_submit_uniprot_mapping_jobs_partial_submission(
        self,
        session,
        mock_worker_ctx,
        with_populated_domain_data,
        with_submit_uniprot_mapping_job,
        with_dummy_polling_job_for_submission_run,
        sample_score_set,
        sample_submit_uniprot_mapping_jobs_run,
        sample_dummy_polling_job_for_submission_run,
    ):
        """Integration test for partial submission of UniProt mapping jobs."""

        # Add another target gene to the score set to simulate multiple submissions
        new_target_gene = TargetGene(
            score_set_id=sample_score_set.id,
            name="TP53",
            category="protein_coding",
            target_sequence=TargetSequence(sequence="MEEPQSDPSV", sequence_type="protein"),
        )
        session.add(new_target_gene)
        session.commit()

        # Add accessions to both target genes' post mapped metadata
        for tg, accession in zip(sample_score_set.target_genes, [VALID_NT_ACCESSION, "NM_000546.6"]):
            tg.post_mapped_metadata = {"protein": {"sequence_accessions": [accession]}}
        session.commit()

        with (
            patch(
                "mavedb.worker.jobs.external_services.uniprot.UniProtIDMappingAPI.submit_id_mapping",
                side_effect=["job_12345", None],
            ),
        ):
            job_result = await submit_uniprot_mapping_jobs_for_score_set(
                mock_worker_ctx, sample_submit_uniprot_mapping_jobs_run.id
            )

        assert isinstance(job_result, JobExecutionOutcome)
        assert job_result.status == JobStatus.SUCCEEDED

        expected_submitted_jobs = {
            "1": {"job_id": "job_12345", "accession": VALID_NT_ACCESSION_UNVERSIONED},
            "2": {"job_id": None, "accession": "NM_000546"},
        }

        # Verify that the job metadata contains both submitted and failed jobs
        session.refresh(sample_submit_uniprot_mapping_jobs_run)
        assert sample_submit_uniprot_mapping_jobs_run.metadata_["submitted_jobs"] == expected_submitted_jobs

        # Verify that the submission job was completed successfully
        session.refresh(sample_submit_uniprot_mapping_jobs_run)
        assert sample_submit_uniprot_mapping_jobs_run.status == JobStatus.SUCCEEDED

        # Verify that the dependent polling job is still pending and params were updated correctly
        assert sample_dummy_polling_job_for_submission_run.status == JobStatus.PENDING
        assert sample_dummy_polling_job_for_submission_run.job_params.get("mapping_jobs") == expected_submitted_jobs

    async def test_submit_uniprot_mapping_jobs_no_dependent_job_raises(
        self,
        session,
        mock_worker_ctx,
        with_populated_domain_data,
        with_submit_uniprot_mapping_job,
        sample_score_set,
        sample_submit_uniprot_mapping_jobs_run,
    ):
        """Integration test to ensure error is raised to the decorator when dependent polling job is not available."""

        # Add an accession to the target gene's post mapped metadata
        target_gene = sample_score_set.target_genes[0]
        target_gene.post_mapped_metadata = {"protein": {"sequence_accessions": [VALID_NT_ACCESSION]}}
        session.commit()

        with (
            patch(
                "mavedb.worker.jobs.external_services.uniprot.UniProtIDMappingAPI.submit_id_mapping",
                return_value="job_12345",
            ),
            patch("mavedb.worker.lib.decorators.job_management.send_slack_job_failure") as mock_send_slack_job_failure,
        ):
            result = await submit_uniprot_mapping_jobs_for_score_set(
                mock_worker_ctx, sample_submit_uniprot_mapping_jobs_run.id
            )

        mock_send_slack_job_failure.assert_called_once()
        assert isinstance(result, JobExecutionOutcome)
        assert result.status == JobStatus.FAILED

        # Verify that the job metadata contains the job we submitted before the error
        session.refresh(sample_submit_uniprot_mapping_jobs_run)
        assert sample_submit_uniprot_mapping_jobs_run.metadata_["submitted_jobs"] == {
            "1": {"job_id": "job_12345", "accession": VALID_NT_ACCESSION_UNVERSIONED}
        }

        # Verify that the submission job failed
        session.refresh(sample_submit_uniprot_mapping_jobs_run)
        assert sample_submit_uniprot_mapping_jobs_run.status == JobStatus.FAILED

        # nothing to verify for dependent polling job since it does not exist


@pytest.mark.integration
@pytest.mark.asyncio
class TestSubmitUniprotMappingJobsArqContext:
    """Integration tests for submit_uniprot_mapping_jobs_for_score_set function in ARQ context."""

    async def test_submit_uniprot_mapping_jobs_with_arq_context_independent(
        self,
        session,
        arq_redis,
        arq_worker,
        athena_engine,
        with_populated_domain_data,
        with_submit_uniprot_mapping_job,
        with_dummy_polling_job_for_submission_run,
        sample_score_set,
        sample_submit_uniprot_mapping_jobs_run,
        sample_dummy_polling_job_for_submission_run,
    ):
        # Add an accession to the target gene's post mapped metadata
        target_gene = sample_score_set.target_genes[0]
        target_gene.post_mapped_metadata = {"protein": {"sequence_accessions": [VALID_NT_ACCESSION]}}
        session.commit()

        with (
            patch(
                "mavedb.worker.jobs.external_services.uniprot.UniProtIDMappingAPI.submit_id_mapping",
                return_value="job_12345",
            ),
        ):
            await arq_redis.enqueue_job(
                "submit_uniprot_mapping_jobs_for_score_set", sample_submit_uniprot_mapping_jobs_run.id
            )
            await arq_worker.async_run()
            await arq_worker.run_check()

        expected_submitted_jobs = {"1": {"job_id": "job_12345", "accession": VALID_NT_ACCESSION_UNVERSIONED}}

        # Verify that the job metadata contains the submitted job
        session.refresh(sample_submit_uniprot_mapping_jobs_run)
        sample_submit_uniprot_mapping_jobs_run.metadata_["submitted_jobs"] == expected_submitted_jobs

        # Verify that polling job params have been updated correctly
        session.refresh(sample_dummy_polling_job_for_submission_run)
        assert sample_dummy_polling_job_for_submission_run.job_params["mapping_jobs"] == expected_submitted_jobs

        # Verify that the submission job was completed successfully
        session.refresh(sample_submit_uniprot_mapping_jobs_run)
        assert sample_submit_uniprot_mapping_jobs_run.status == JobStatus.SUCCEEDED

        # Verify that the dependent polling job is still pending (non-pipeline ctx)
        session.refresh(sample_dummy_polling_job_for_submission_run)
        assert sample_dummy_polling_job_for_submission_run.status == JobStatus.PENDING

    async def test_submit_uniprot_mapping_jobs_with_arq_context_pipeline(
        self,
        session,
        arq_redis,
        arq_worker,
        athena_engine,
        with_populated_domain_data,
        with_submit_uniprot_mapping_jobs_pipeline,
        with_dummy_polling_job_for_submission_run,
        sample_submit_uniprot_mapping_jobs_run_in_pipeline,
        sample_submit_uniprot_mapping_jobs_pipeline,
        sample_dummy_polling_job_for_submission_run_in_pipeline,
        sample_score_set,
    ):
        # Add an accession to the target gene's post mapped metadata
        target_gene = sample_score_set.target_genes[0]
        target_gene.post_mapped_metadata = {"protein": {"sequence_accessions": [VALID_NT_ACCESSION]}}
        session.commit()

        with (
            patch(
                "mavedb.worker.jobs.external_services.uniprot.UniProtIDMappingAPI.submit_id_mapping",
                return_value="job_12345",
            ),
        ):
            await arq_redis.enqueue_job(
                "submit_uniprot_mapping_jobs_for_score_set", sample_submit_uniprot_mapping_jobs_run_in_pipeline.id
            )
            await arq_worker.async_run()
            await arq_worker.run_check()

        expected_submitted_jobs = {"1": {"job_id": "job_12345", "accession": VALID_NT_ACCESSION_UNVERSIONED}}

        # Verify that the job metadata contains the submitted job
        session.refresh(sample_submit_uniprot_mapping_jobs_run_in_pipeline)
        sample_submit_uniprot_mapping_jobs_run_in_pipeline.metadata_["submitted_jobs"] == expected_submitted_jobs

        # Verify that polling job params have been updated correctly
        session.refresh(sample_dummy_polling_job_for_submission_run_in_pipeline)
        assert (
            sample_dummy_polling_job_for_submission_run_in_pipeline.job_params["mapping_jobs"]
            == expected_submitted_jobs
        )

        # Verify that the submission job was completed successfully
        session.refresh(sample_submit_uniprot_mapping_jobs_run_in_pipeline)
        assert sample_submit_uniprot_mapping_jobs_run_in_pipeline.status == JobStatus.SUCCEEDED

        # Verify that the dependent polling job is now queued (pipeline ctx)
        session.refresh(sample_dummy_polling_job_for_submission_run_in_pipeline)
        assert sample_dummy_polling_job_for_submission_run_in_pipeline.status == JobStatus.QUEUED

        # Verify that the pipeline run status is running
        session.refresh(sample_submit_uniprot_mapping_jobs_pipeline)
        assert sample_submit_uniprot_mapping_jobs_pipeline.status == PipelineStatus.RUNNING

    async def test_submit_uniprot_mapping_jobs_with_arq_context_exception_handling_independent(
        self,
        session,
        arq_redis,
        arq_worker,
        athena_engine,
        with_populated_domain_data,
        with_submit_uniprot_mapping_job,
        with_dummy_polling_job_for_submission_run,
        sample_score_set,
        sample_submit_uniprot_mapping_jobs_run,
        sample_dummy_polling_job_for_submission_run,
    ):
        """Integration test to ensure exceptions during UniProt mapping job submission are propagated to decorators."""

        # Add an accession to the target gene's post mapped metadata
        target_gene = sample_score_set.target_genes[0]
        target_gene.post_mapped_metadata = {"protein": {"sequence_accessions": [VALID_NT_ACCESSION]}}
        session.commit()

        with (
            patch(
                "mavedb.worker.jobs.external_services.uniprot.UniProtIDMappingAPI.submit_id_mapping",
                side_effect=Exception("UniProt API failure"),
            ),
            patch("mavedb.worker.lib.decorators.job_management.send_slack_job_error") as mock_send_slack_job_error,
        ):
            await arq_redis.enqueue_job(
                "submit_uniprot_mapping_jobs_for_score_set", sample_submit_uniprot_mapping_jobs_run.id
            )
            await arq_worker.async_run()
            await arq_worker.run_check()

        mock_send_slack_job_error.assert_called_once()
        # Verify that the job metadata contains no submitted jobs
        session.refresh(sample_submit_uniprot_mapping_jobs_run)
        assert sample_submit_uniprot_mapping_jobs_run.metadata_.get("submitted_jobs") is None

        # Verify that the submission job errored
        session.refresh(sample_submit_uniprot_mapping_jobs_run)
        assert sample_submit_uniprot_mapping_jobs_run.status == JobStatus.ERRORED

        # Verify that the dependent polling job is still pending and no param changes were made
        assert sample_dummy_polling_job_for_submission_run.status == JobStatus.PENDING
        assert sample_dummy_polling_job_for_submission_run.job_params.get("mapping_jobs") == {}

    async def test_submit_uniprot_mapping_jobs_with_arq_context_exception_handling_pipeline(
        self,
        session,
        arq_redis,
        arq_worker,
        athena_engine,
        with_populated_domain_data,
        with_submit_uniprot_mapping_jobs_pipeline,
        with_dummy_polling_job_for_submission_run,
        sample_submit_uniprot_mapping_jobs_run_in_pipeline,
        sample_submit_uniprot_mapping_jobs_pipeline,
        sample_dummy_polling_job_for_submission_run_in_pipeline,
        sample_score_set,
    ):
        """Integration test to ensure exceptions during UniProt mapping job submission are propagated to decorators."""

        # Add an accession to the target gene's post mapped metadata
        target_gene = sample_score_set.target_genes[0]
        target_gene.post_mapped_metadata = {"protein": {"sequence_accessions": [VALID_NT_ACCESSION]}}
        session.commit()

        with (
            patch(
                "mavedb.worker.jobs.external_services.uniprot.UniProtIDMappingAPI.submit_id_mapping",
                side_effect=Exception("UniProt API failure"),
            ),
            patch("mavedb.worker.lib.decorators.job_management.send_slack_job_error") as mock_send_slack_job_error,
        ):
            await arq_redis.enqueue_job(
                "submit_uniprot_mapping_jobs_for_score_set", sample_submit_uniprot_mapping_jobs_run_in_pipeline.id
            )
            await arq_worker.async_run()
            await arq_worker.run_check()

        mock_send_slack_job_error.assert_called_once()
        # Verify that the job metadata contains no submitted jobs
        session.refresh(sample_submit_uniprot_mapping_jobs_run_in_pipeline)
        assert sample_submit_uniprot_mapping_jobs_run_in_pipeline.metadata_.get("submitted_jobs") is None

        # Verify that the submission job errored
        session.refresh(sample_submit_uniprot_mapping_jobs_run_in_pipeline)
        assert sample_submit_uniprot_mapping_jobs_run_in_pipeline.status == JobStatus.ERRORED

        # Verify that the dependent polling job is now cancelled and no param changes were made
        assert sample_dummy_polling_job_for_submission_run_in_pipeline.status == JobStatus.SKIPPED
        assert sample_dummy_polling_job_for_submission_run_in_pipeline.job_params.get("mapping_jobs") == {}

        # Verify that the pipeline run status is failed
        session.refresh(sample_submit_uniprot_mapping_jobs_pipeline)
        assert sample_submit_uniprot_mapping_jobs_pipeline.status == PipelineStatus.FAILED


@pytest.mark.unit
@pytest.mark.asyncio
class TestPollUniprotMappingJobsForScoreSetUnit:
    """Unit tests for poll_uniprot_mapping_jobs_for_score_set function."""

    async def test_poll_uniprot_mapping_jobs_no_mapping_jobs(
        self,
        session,
        mock_worker_ctx,
        with_independent_polling_job_for_submission_run,
        sample_score_set,
        sample_polling_job_for_submission_run,
    ):
        # Ensure there are no mapping jobs in the polling job params
        sample_polling_job_for_submission_run.job_params["mapping_jobs"] = {}
        session.commit()

        job_result = await poll_uniprot_mapping_jobs_for_score_set(
            mock_worker_ctx,
            1,
            JobManager(
                db=session,
                redis=mock_worker_ctx["redis"],
                job_id=sample_polling_job_for_submission_run.id,
            ),
        )

        assert isinstance(job_result, JobExecutionOutcome)
        assert job_result.status == JobStatus.SUCCEEDED

        # Verify the target gene uniprot id remains unchanged
        session.refresh(sample_score_set)
        assert sample_score_set.target_genes[0].uniprot_id_from_mapped_metadata is None

    async def test_poll_uniprot_mapping_jobs_results_not_ready(
        self,
        session,
        mock_worker_ctx,
        with_populated_domain_data,
        with_independent_polling_job_for_submission_run,
        sample_score_set,
        sample_polling_job_for_submission_run,
    ):
        # Arrange the polling job params to have a single mapping job
        sample_polling_job_for_submission_run.job_params["mapping_jobs"] = {
            "1": {"job_id": "job_12345", "accession": VALID_NT_ACCESSION}
        }
        session.commit()

        with patch(
            "mavedb.worker.jobs.external_services.uniprot.UniProtIDMappingAPI.check_id_mapping_results_ready",
            return_value=IdMappingJobState.PENDING,
        ):
            job_result = await poll_uniprot_mapping_jobs_for_score_set(
                mock_worker_ctx,
                1,
                JobManager(
                    db=session,
                    redis=mock_worker_ctx["redis"],
                    job_id=sample_polling_job_for_submission_run.id,
                ),
            )

        assert isinstance(job_result, JobExecutionOutcome)
        assert job_result.status == JobStatus.FAILED
        assert job_result.failure_category == FailureCategory.SERVICE_UNAVAILABLE
        assert "1" in job_result.data["pending_target_genes"]

        # Verify the target gene uniprot id remains unchanged
        session.refresh(sample_score_set)
        assert sample_score_set.target_genes[0].uniprot_id_from_mapped_metadata is None

    async def test_poll_uniprot_mapping_jobs_uniprot_calls_run_off_the_event_loop(
        self,
        session,
        mock_worker_ctx,
        with_populated_domain_data,
        with_independent_polling_job_for_submission_run,
        sample_score_set,
        sample_polling_job_for_submission_run,
    ):
        sample_polling_job_for_submission_run.job_params["mapping_jobs"] = {
            "1": {"job_id": "job_12345", "accession": VALID_NT_ACCESSION}
        }
        session.commit()
        call_threads = []

        def record_thread(*_):
            call_threads.append(threading.get_ident())
            return IdMappingJobState.PENDING

        with patch(
            "mavedb.worker.jobs.external_services.uniprot.UniProtIDMappingAPI.check_id_mapping_results_ready",
            side_effect=record_thread,
        ):
            job_result = await poll_uniprot_mapping_jobs_for_score_set(
                mock_worker_ctx,
                1,
                JobManager(
                    db=session,
                    redis=mock_worker_ctx["redis"],
                    job_id=sample_polling_job_for_submission_run.id,
                ),
            )

        assert job_result.status == JobStatus.FAILED
        assert job_result.data["pending_target_genes"] == ["1"]
        assert len(call_threads) == 1
        assert call_threads[0] != threading.get_ident()

    async def test_poll_uniprot_mapping_jobs_failed_poll_leaves_its_own_job_id_in_the_log_context(
        self,
        session,
        mock_worker_ctx,
        with_populated_domain_data,
        with_independent_polling_job_for_submission_run,
        sample_score_set,
        sample_polling_job_for_submission_run,
    ):
        sample_polling_job_for_submission_run.job_params["mapping_jobs"] = {
            "1": {"job_id": "job_1", "accession": VALID_NT_ACCESSION},
            "2": {"job_id": "job_2", "accession": VALID_NT_ACCESSION},
        }
        session.commit()
        job_manager = JobManager(
            db=session, redis=mock_worker_ctx["redis"], job_id=sample_polling_job_for_submission_run.id
        )

        with (
            patch(
                "mavedb.worker.jobs.external_services.uniprot.UniProtIDMappingAPI.check_id_mapping_results_ready",
                side_effect=[IdMappingJobState.PENDING, requests.exceptions.ReadTimeout()],
            ),
            pytest.raises(requests.exceptions.ReadTimeout),
        ):
            await poll_uniprot_mapping_jobs_for_score_set(mock_worker_ctx, 1, job_manager)

        assert job_manager.logging_context()["uniprot_job_id"] == "job_2"

    async def test_poll_uniprot_mapping_jobs_no_results(
        self,
        session,
        mock_worker_ctx,
        with_populated_domain_data,
        with_independent_polling_job_for_submission_run,
        sample_score_set,
        sample_polling_job_for_submission_run,
    ):
        # Arrange the polling job params to have a single mapping job
        sample_polling_job_for_submission_run.job_params["mapping_jobs"] = {
            "1": {"job_id": "job_12345", "accession": VALID_NT_ACCESSION}
        }
        session.commit()

        with (
            patch(
                "mavedb.worker.jobs.external_services.uniprot.UniProtIDMappingAPI.check_id_mapping_results_ready",
                return_value=IdMappingJobState.FINISHED,
            ),
            patch(
                "mavedb.worker.jobs.external_services.uniprot.UniProtIDMappingAPI.get_id_mapping_results",
                return_value={"results": []},  # minimal response with no results
            ),
        ):
            job_result = await poll_uniprot_mapping_jobs_for_score_set(
                mock_worker_ctx,
                1,
                JobManager(
                    db=session,
                    redis=mock_worker_ctx["redis"],
                    job_id=sample_polling_job_for_submission_run.id,
                ),
            )

        assert isinstance(job_result, JobExecutionOutcome)
        assert job_result.status == JobStatus.FAILED
        assert job_result.failure_category == FailureCategory.DATA_ERROR
        assert "1" in job_result.data["failed_genes"]

        # Verify the target gene uniprot id remains unchanged
        session.refresh(sample_score_set)
        assert sample_score_set.target_genes[0].uniprot_id_from_mapped_metadata is None

    async def test_poll_uniprot_mapping_jobs_ambiguous_results(
        self,
        session,
        mock_worker_ctx,
        with_populated_domain_data,
        with_independent_polling_job_for_submission_run,
        sample_score_set,
        sample_polling_job_for_submission_run,
    ):
        # Arrange the polling job params to have a single mapping job
        sample_polling_job_for_submission_run.job_params["mapping_jobs"] = {
            "1": {"job_id": "job_12345", "accession": VALID_NT_ACCESSION}
        }
        session.commit()

        with (
            patch(
                "mavedb.worker.jobs.external_services.uniprot.UniProtIDMappingAPI.check_id_mapping_results_ready",
                return_value=IdMappingJobState.FINISHED,
            ),
            patch(
                "mavedb.worker.jobs.external_services.uniprot.UniProtIDMappingAPI.get_id_mapping_results",
                return_value={
                    "results": [
                        {
                            "from": VALID_NT_ACCESSION,
                            "to": {
                                "primaryAccession": f"{VALID_UNIPROT_ACCESSION}",
                                "entryType": TEST_UNIPROT_SWISS_PROT_TYPE,
                            },
                        },
                        {
                            "from": VALID_NT_ACCESSION,
                            "to": {
                                "primaryAccession": "P67890",
                                "entryType": TEST_UNIPROT_SWISS_PROT_TYPE,
                            },
                        },
                    ]
                },
            ),
        ):
            job_result = await poll_uniprot_mapping_jobs_for_score_set(
                mock_worker_ctx,
                1,
                JobManager(
                    db=session,
                    redis=mock_worker_ctx["redis"],
                    job_id=sample_polling_job_for_submission_run.id,
                ),
            )

        assert isinstance(job_result, JobExecutionOutcome)
        assert job_result.status == JobStatus.FAILED
        assert job_result.failure_category == FailureCategory.DATA_ERROR
        assert "1" in job_result.data["failed_genes"]

        # Verify the target gene uniprot id remains unchanged
        session.refresh(sample_score_set)
        assert sample_score_set.target_genes[0].uniprot_id_from_mapped_metadata is None

    async def test_poll_uniprot_mapping_jobs_nonexistent_target(
        self,
        session,
        mock_worker_ctx,
        with_populated_domain_data,
        with_independent_polling_job_for_submission_run,
        sample_score_set,
        sample_polling_job_for_submission_run,
    ):
        # Arrange the polling job params to have a single mapping job with a non-existent target gene ID
        sample_polling_job_for_submission_run.job_params["mapping_jobs"] = {
            "999": {"job_id": "job_12345", "accession": VALID_NT_ACCESSION}
        }
        session.commit()

        with (
            patch(
                "mavedb.worker.jobs.external_services.uniprot.UniProtIDMappingAPI.check_id_mapping_results_ready",
                return_value=IdMappingJobState.FINISHED,
            ),
            patch(
                "mavedb.worker.jobs.external_services.uniprot.UniProtIDMappingAPI.get_id_mapping_results",
                return_value=TEST_UNIPROT_ID_MAPPING_SWISS_PROT_RESPONSE,
            ),
        ):
            job_result = await poll_uniprot_mapping_jobs_for_score_set(
                mock_worker_ctx,
                1,
                JobManager(
                    db=session,
                    redis=mock_worker_ctx["redis"],
                    job_id=sample_polling_job_for_submission_run.id,
                ),
            )

        assert isinstance(job_result, JobExecutionOutcome)
        assert job_result.status == JobStatus.FAILED
        assert job_result.failure_category == FailureCategory.DATA_ERROR
        assert "999" in job_result.data["failed_genes"]

        # Verify the target gene uniprot id remains unchanged
        session.refresh(sample_score_set)
        assert sample_score_set.target_genes[0].uniprot_id_from_mapped_metadata is None

    async def test_poll_uniprot_mapping_jobs_successful_update(
        self,
        session,
        mock_worker_ctx,
        with_populated_domain_data,
        with_independent_polling_job_for_submission_run,
        sample_score_set,
        sample_polling_job_for_submission_run,
    ):
        # Arrange the polling job params to have a single mapping job
        sample_polling_job_for_submission_run.job_params["mapping_jobs"] = {
            "1": {"job_id": "job_12345", "accession": VALID_NT_ACCESSION}
        }
        session.commit()

        with (
            patch(
                "mavedb.worker.jobs.external_services.uniprot.UniProtIDMappingAPI.check_id_mapping_results_ready",
                return_value=IdMappingJobState.FINISHED,
            ),
            patch(
                "mavedb.worker.jobs.external_services.uniprot.UniProtIDMappingAPI.get_id_mapping_results",
                return_value=TEST_UNIPROT_ID_MAPPING_SWISS_PROT_RESPONSE,
            ),
        ):
            job_result = await poll_uniprot_mapping_jobs_for_score_set(
                mock_worker_ctx,
                1,
                JobManager(
                    db=session,
                    redis=mock_worker_ctx["redis"],
                    job_id=sample_polling_job_for_submission_run.id,
                ),
            )

        assert isinstance(job_result, JobExecutionOutcome)
        assert job_result.status == JobStatus.SUCCEEDED

        # Verify the target gene uniprot id has been updated
        session.refresh(sample_score_set)
        assert sample_score_set.target_genes[0].uniprot_id_from_mapped_metadata == VALID_UNIPROT_ACCESSION

    async def test_poll_uniprot_mapping_jobs_partial_success(
        self,
        session,
        mock_worker_ctx,
        with_populated_domain_data,
        with_independent_polling_job_for_submission_run,
        sample_score_set,
        sample_polling_job_for_submission_run,
    ):
        # Arrange the polling job params to have two mapping jobs
        sample_polling_job_for_submission_run.job_params["mapping_jobs"] = {
            "1": {"job_id": "job_12345", "accession": VALID_NT_ACCESSION},
            "2": {"job_id": "job_67890", "accession": "NONEXISTENT_AC"},
        }
        session.commit()

        # Add another target gene to the score set to correspond to the second mapping job
        new_target_gene = TargetGene(
            score_set_id=sample_score_set.id,
            name="TP53",
            category="protein_coding",
            target_sequence=TargetSequence(sequence="MEEPQSDPSV", sequence_type="protein"),
        )
        session.add(new_target_gene)
        session.commit()

        with (
            patch(
                "mavedb.worker.jobs.external_services.uniprot.UniProtIDMappingAPI.check_id_mapping_results_ready",
                side_effect=[IdMappingJobState.FINISHED, IdMappingJobState.PENDING],
            ),
            patch(
                "mavedb.worker.jobs.external_services.uniprot.UniProtIDMappingAPI.get_id_mapping_results",
                side_effect=[
                    TEST_UNIPROT_ID_MAPPING_SWISS_PROT_RESPONSE,  # Successful result for the first mapping job
                    {"results": []},  # No results for the second mapping job
                ],
            ),
        ):
            job_result = await poll_uniprot_mapping_jobs_for_score_set(
                mock_worker_ctx,
                1,
                JobManager(
                    db=session,
                    redis=mock_worker_ctx["redis"],
                    job_id=sample_polling_job_for_submission_run.id,
                ),
            )

        assert isinstance(job_result, JobExecutionOutcome)
        assert job_result.status == JobStatus.FAILED
        assert job_result.failure_category == FailureCategory.SERVICE_UNAVAILABLE
        assert str(new_target_gene.id) in job_result.data["pending_target_genes"]

        # Verify the target gene uniprot id has been updated for the successful mapping and
        # remains None for the failed mapping
        session.refresh(sample_score_set)
        assert sample_score_set.target_genes[0].uniprot_id_from_mapped_metadata == VALID_UNIPROT_ACCESSION
        assert sample_score_set.target_genes[1].uniprot_id_from_mapped_metadata is None

    async def test_poll_uniprot_mapping_jobs_propagates_exceptions(
        self,
        session,
        mock_worker_ctx,
        with_populated_domain_data,
        with_independent_polling_job_for_submission_run,
        sample_score_set,
        sample_polling_job_for_submission_run,
    ):
        # Arrange the polling job params to have a single mapping job
        sample_polling_job_for_submission_run.job_params["mapping_jobs"] = {
            "1": {"job_id": "job_12345", "accession": VALID_NT_ACCESSION}
        }
        session.commit()

        with (
            patch(
                "mavedb.worker.jobs.external_services.uniprot.UniProtIDMappingAPI.check_id_mapping_results_ready",
                side_effect=Exception("UniProt API failure"),
            ),
            pytest.raises(Exception) as exc_info,
        ):
            await poll_uniprot_mapping_jobs_for_score_set(
                mock_worker_ctx,
                1,
                JobManager(
                    db=session,
                    redis=mock_worker_ctx["redis"],
                    job_id=sample_polling_job_for_submission_run.id,
                ),
            )

        assert str(exc_info.value) == "UniProt API failure"


@pytest.mark.integration
@pytest.mark.asyncio
class TestPollUniprotMappingJobsForScoreSetIntegration:
    """Integration tests for poll_uniprot_mapping_jobs_for_score_set function."""

    async def test_poll_uniprot_mapping_jobs_success_independent_ctx(
        self,
        session,
        mock_worker_ctx,
        with_populated_domain_data,
        with_independent_polling_job_for_submission_run,
        with_submit_uniprot_mapping_job,
        sample_score_set,
        sample_polling_job_for_submission_run,
    ):
        # Add an accession to the target gene's post mapped metadata
        target_gene = sample_score_set.target_genes[0]
        target_gene.post_mapped_metadata = {"protein": {"sequence_accessions": [VALID_NT_ACCESSION]}}
        session.commit()

        # Arrange the polling job params to have a single mapping job
        sample_polling_job_for_submission_run.job_params["mapping_jobs"] = {
            "1": {"job_id": "job_12345", "accession": VALID_NT_ACCESSION}
        }
        session.commit()

        with (
            patch(
                "mavedb.worker.jobs.external_services.uniprot.UniProtIDMappingAPI.check_id_mapping_results_ready",
                return_value=IdMappingJobState.FINISHED,
            ),
            patch(
                "mavedb.worker.jobs.external_services.uniprot.UniProtIDMappingAPI.get_id_mapping_results",
                return_value=TEST_UNIPROT_ID_MAPPING_SWISS_PROT_RESPONSE,
            ),
        ):
            job_result = await poll_uniprot_mapping_jobs_for_score_set(
                mock_worker_ctx, sample_polling_job_for_submission_run.id
            )

        assert isinstance(job_result, JobExecutionOutcome)
        assert job_result.status == JobStatus.SUCCEEDED

        # Verify the target gene uniprot id has been updated
        session.refresh(sample_score_set)
        assert sample_score_set.target_genes[0].uniprot_id_from_mapped_metadata == VALID_UNIPROT_ACCESSION

        # Verify that the polling job was completed successfully
        session.refresh(sample_polling_job_for_submission_run)
        assert sample_polling_job_for_submission_run.status == JobStatus.SUCCEEDED

    async def test_poll_uniprot_mapping_jobs_success_pipeline_ctx(
        self,
        session,
        mock_worker_ctx,
        with_populated_domain_data,
        with_poll_uniprot_mapping_jobs_pipeline,
        sample_score_set,
        sample_poll_uniprot_mapping_jobs_run_in_pipeline,
        sample_poll_uniprot_mapping_jobs_pipeline,
    ):
        # Add an accession to the target gene's post mapped metadata
        target_gene = sample_score_set.target_genes[0]
        target_gene.post_mapped_metadata = {"protein": {"sequence_accessions": [VALID_NT_ACCESSION]}}
        session.commit()

        # Arrange the polling job params to have a single mapping job
        sample_poll_uniprot_mapping_jobs_run_in_pipeline.job_params["mapping_jobs"] = {
            "1": {"job_id": "job_12345", "accession": VALID_NT_ACCESSION}
        }
        session.commit()

        with (
            patch(
                "mavedb.worker.jobs.external_services.uniprot.UniProtIDMappingAPI.check_id_mapping_results_ready",
                return_value=IdMappingJobState.FINISHED,
            ),
            patch(
                "mavedb.worker.jobs.external_services.uniprot.UniProtIDMappingAPI.get_id_mapping_results",
                return_value=TEST_UNIPROT_ID_MAPPING_SWISS_PROT_RESPONSE,
            ),
        ):
            job_result = await poll_uniprot_mapping_jobs_for_score_set(
                mock_worker_ctx, sample_poll_uniprot_mapping_jobs_run_in_pipeline.id
            )

        assert isinstance(job_result, JobExecutionOutcome)
        assert job_result.status == JobStatus.SUCCEEDED

        # Verify the target gene uniprot id has been updated
        session.refresh(sample_score_set)
        assert sample_score_set.target_genes[0].uniprot_id_from_mapped_metadata == VALID_UNIPROT_ACCESSION

        # Verify that the polling job was completed successfully
        session.refresh(sample_poll_uniprot_mapping_jobs_run_in_pipeline)
        assert sample_poll_uniprot_mapping_jobs_run_in_pipeline.status == JobStatus.SUCCEEDED

        # Verify that the pipeline run status is succeeded (this is the only job in the test pipeline)
        session.refresh(sample_poll_uniprot_mapping_jobs_pipeline)
        assert sample_poll_uniprot_mapping_jobs_pipeline.status == PipelineStatus.SUCCEEDED

    async def test_poll_uniprot_mapping_jobs_no_mapping_jobs(
        self,
        session,
        mock_worker_ctx,
        with_populated_domain_data,
        with_independent_polling_job_for_submission_run,
        sample_score_set,
        sample_polling_job_for_submission_run,
    ):
        # Ensure there are no mapping jobs in the polling job params
        sample_polling_job_for_submission_run.job_params["mapping_jobs"] = {}
        session.commit()

        job_result = await poll_uniprot_mapping_jobs_for_score_set(
            mock_worker_ctx, sample_polling_job_for_submission_run.id
        )

        assert isinstance(job_result, JobExecutionOutcome)
        assert job_result.status == JobStatus.SUCCEEDED

        # Verify the target gene uniprot id remains unchanged
        session.refresh(sample_score_set)
        assert sample_score_set.target_genes[0].uniprot_id_from_mapped_metadata is None

        # Verify that the polling job succeeded
        session.refresh(sample_polling_job_for_submission_run)
        assert sample_polling_job_for_submission_run.status == JobStatus.SUCCEEDED

    async def test_poll_uniprot_mapping_jobs_partial_mapping_jobs(
        self,
        session,
        mock_worker_ctx,
        with_populated_domain_data,
        with_independent_polling_job_for_submission_run,
        sample_score_set,
        sample_polling_job_for_submission_run,
    ):
        # Arrange the polling job params to have two mapping jobs
        sample_polling_job_for_submission_run.job_params["mapping_jobs"] = {
            "1": {"job_id": "job_12345", "accession": VALID_NT_ACCESSION},
            "2": {"job_id": None, "accession": "NONEXISTENT_AC"},
        }
        session.commit()

        # Add another target gene to the score set to correspond to the second mapping job
        new_target_gene = TargetGene(
            score_set_id=sample_score_set.id,
            name="TP53",
            category="protein_coding",
            target_sequence=TargetSequence(sequence="MEEPQSDPSV", sequence_type="protein"),
        )
        session.add(new_target_gene)
        session.commit()

        with (
            patch(
                "mavedb.worker.jobs.external_services.uniprot.UniProtIDMappingAPI.check_id_mapping_results_ready",
                side_effect=[IdMappingJobState.FINISHED],
            ),
            patch(
                "mavedb.worker.jobs.external_services.uniprot.UniProtIDMappingAPI.get_id_mapping_results",
                side_effect=[TEST_UNIPROT_ID_MAPPING_SWISS_PROT_RESPONSE],
            ),
        ):
            job_result = await poll_uniprot_mapping_jobs_for_score_set(
                mock_worker_ctx, sample_polling_job_for_submission_run.id
            )

        assert isinstance(job_result, JobExecutionOutcome)
        assert job_result.status == JobStatus.SUCCEEDED

        # Verify the target gene uniprot id has been updated for the successful mapping and
        # remains None for the mapping with no job id
        session.refresh(sample_score_set)
        assert sample_score_set.target_genes[0].uniprot_id_from_mapped_metadata == VALID_UNIPROT_ACCESSION
        assert sample_score_set.target_genes[1].uniprot_id_from_mapped_metadata is None

        # Verify that the polling job succeeded
        session.refresh(sample_polling_job_for_submission_run)
        assert sample_polling_job_for_submission_run.status == JobStatus.SUCCEEDED

    async def test_poll_uniprot_mapping_jobs_results_not_ready(
        self,
        session,
        mock_worker_ctx,
        with_populated_domain_data,
        with_independent_polling_job_for_submission_run,
        sample_score_set,
        sample_polling_job_for_submission_run,
    ):
        # Arrange the polling job params to have a single mapping job
        sample_polling_job_for_submission_run.job_params["mapping_jobs"] = {
            "1": {"job_id": "job_12345", "accession": VALID_NT_ACCESSION}
        }
        session.commit()

        with patch(
            "mavedb.worker.jobs.external_services.uniprot.UniProtIDMappingAPI.check_id_mapping_results_ready",
            return_value=IdMappingJobState.PENDING,
        ):
            job_result = await poll_uniprot_mapping_jobs_for_score_set(
                mock_worker_ctx, sample_polling_job_for_submission_run.id
            )

        assert isinstance(job_result, JobExecutionOutcome)
        assert job_result.status == JobStatus.FAILED
        assert job_result.failure_category == FailureCategory.SERVICE_UNAVAILABLE

        # Verify the target gene uniprot id remains unchanged
        session.refresh(sample_score_set)
        assert sample_score_set.target_genes[0].uniprot_id_from_mapped_metadata is None

        # The decorator detects SERVICE_UNAVAILABLE as retryable and resets the job to PENDING
        session.refresh(sample_polling_job_for_submission_run)
        assert sample_polling_job_for_submission_run.status == JobStatus.PENDING

    async def test_poll_uniprot_mapping_jobs_no_results(
        self,
        session,
        mock_worker_ctx,
        with_populated_domain_data,
        with_independent_polling_job_for_submission_run,
        sample_score_set,
        sample_polling_job_for_submission_run,
    ):
        # Arrange the polling job params to have a single mapping job
        sample_polling_job_for_submission_run.job_params["mapping_jobs"] = {
            "1": {"job_id": "job_12345", "accession": VALID_NT_ACCESSION}
        }
        session.commit()

        with (
            patch(
                "mavedb.worker.jobs.external_services.uniprot.UniProtIDMappingAPI.check_id_mapping_results_ready",
                return_value=IdMappingJobState.FINISHED,
            ),
            patch(
                "mavedb.worker.jobs.external_services.uniprot.UniProtIDMappingAPI.get_id_mapping_results",
                return_value={"results": []},  # minimal response with no results
            ),
        ):
            result = await poll_uniprot_mapping_jobs_for_score_set(
                mock_worker_ctx, sample_polling_job_for_submission_run.id
            )

        assert isinstance(result, JobExecutionOutcome)
        assert result.status == JobStatus.FAILED
        assert result.failure_category == FailureCategory.DATA_ERROR
        assert "1" in result.data["failed_genes"]

        # Verify the target gene uniprot id remains unchanged
        session.refresh(sample_score_set)
        assert sample_score_set.target_genes[0].uniprot_id_from_mapped_metadata is None

        # Verify that the polling job failed
        session.refresh(sample_polling_job_for_submission_run)
        assert sample_polling_job_for_submission_run.status == JobStatus.FAILED

    async def test_poll_uniprot_mapping_jobs_ambiguous_results(
        self,
        session,
        mock_worker_ctx,
        with_populated_domain_data,
        with_independent_polling_job_for_submission_run,
        sample_score_set,
        sample_polling_job_for_submission_run,
    ):
        # Arrange the polling job params to have a single mapping job
        sample_polling_job_for_submission_run.job_params["mapping_jobs"] = {
            "1": {"job_id": "job_12345", "accession": VALID_NT_ACCESSION}
        }
        session.commit()

        with (
            patch(
                "mavedb.worker.jobs.external_services.uniprot.UniProtIDMappingAPI.check_id_mapping_results_ready",
                return_value=IdMappingJobState.FINISHED,
            ),
            patch(
                "mavedb.worker.jobs.external_services.uniprot.UniProtIDMappingAPI.get_id_mapping_results",
                return_value={
                    "results": [
                        {
                            "from": VALID_NT_ACCESSION,
                            "to": {
                                "primaryAccession": f"{VALID_UNIPROT_ACCESSION}",
                                "entryType": TEST_UNIPROT_SWISS_PROT_TYPE,
                            },
                        },
                        {
                            "from": VALID_NT_ACCESSION,
                            "to": {
                                "primaryAccession": "P67890",
                                "entryType": TEST_UNIPROT_SWISS_PROT_TYPE,
                            },
                        },
                    ]
                },
            ),
        ):
            result = await poll_uniprot_mapping_jobs_for_score_set(
                mock_worker_ctx, sample_polling_job_for_submission_run.id
            )

        assert isinstance(result, JobExecutionOutcome)
        assert result.status == JobStatus.FAILED
        assert result.failure_category == FailureCategory.DATA_ERROR
        assert "1" in result.data["failed_genes"]

        # Verify the target gene uniprot id remains unchanged
        session.refresh(sample_score_set)
        assert sample_score_set.target_genes[0].uniprot_id_from_mapped_metadata is None

        # Verify that the polling job failed
        session.refresh(sample_polling_job_for_submission_run)
        assert sample_polling_job_for_submission_run.status == JobStatus.FAILED

    async def test_poll_uniprot_mapping_jobs_nonexistent_target(
        self,
        session,
        mock_worker_ctx,
        with_populated_domain_data,
        with_independent_polling_job_for_submission_run,
        sample_score_set,
        sample_polling_job_for_submission_run,
    ):
        # Arrange the polling job params to have a single mapping job with a non-existent target gene ID
        sample_polling_job_for_submission_run.job_params["mapping_jobs"] = {
            "999": {"job_id": "job_12345", "accession": VALID_NT_ACCESSION}
        }
        session.commit()

        with (
            patch(
                "mavedb.worker.jobs.external_services.uniprot.UniProtIDMappingAPI.check_id_mapping_results_ready",
                return_value=IdMappingJobState.FINISHED,
            ),
            patch(
                "mavedb.worker.jobs.external_services.uniprot.UniProtIDMappingAPI.get_id_mapping_results",
                return_value=TEST_UNIPROT_ID_MAPPING_SWISS_PROT_RESPONSE,
            ),
        ):
            result = await poll_uniprot_mapping_jobs_for_score_set(
                mock_worker_ctx, sample_polling_job_for_submission_run.id
            )

        assert isinstance(result, JobExecutionOutcome)
        assert result.status == JobStatus.FAILED
        assert result.failure_category == FailureCategory.DATA_ERROR
        assert "999" in result.data["failed_genes"]

        # Verify the target gene uniprot id remains unchanged
        session.refresh(sample_score_set)
        assert sample_score_set.target_genes[0].uniprot_id_from_mapped_metadata is None

        # Verify that the polling job failed
        session.refresh(sample_polling_job_for_submission_run)
        assert sample_polling_job_for_submission_run.status == JobStatus.FAILED

    async def test_poll_uniprot_mapping_jobs_propagates_exceptions_to_decorator(
        self,
        session,
        mock_worker_ctx,
        with_populated_domain_data,
        with_independent_polling_job_for_submission_run,
        sample_score_set,
        sample_polling_job_for_submission_run,
    ):
        # Arrange the polling job params to have a single mapping job
        sample_polling_job_for_submission_run.job_params["mapping_jobs"] = {
            "1": {"job_id": "job_12345", "accession": VALID_NT_ACCESSION}
        }
        session.commit()

        with (
            patch(
                "mavedb.worker.jobs.external_services.uniprot.UniProtIDMappingAPI.check_id_mapping_results_ready",
                side_effect=Exception("UniProt API failure"),
            ),
            patch("mavedb.worker.lib.decorators.job_management.send_slack_job_error") as mock_send_slack_job_error,
        ):
            result = await poll_uniprot_mapping_jobs_for_score_set(
                mock_worker_ctx, sample_polling_job_for_submission_run.id
            )

        mock_send_slack_job_error.assert_called_once()
        assert isinstance(result, JobExecutionOutcome)
        assert result.status == JobStatus.ERRORED
        assert isinstance(result.exception, Exception)

        # Verify the target gene uniprot id remains unchanged
        session.refresh(sample_score_set)
        assert sample_score_set.target_genes[0].uniprot_id_from_mapped_metadata is None

        # Verify that the polling job errored
        session.refresh(sample_polling_job_for_submission_run)
        assert sample_polling_job_for_submission_run.status == JobStatus.ERRORED


@pytest.mark.integration
@pytest.mark.asyncio
class TestPollUniprotMappingJobsResubmission:
    """How the poll job recovers a UniProt job that can no longer succeed. UniProt is faked at the HTTP level."""

    STATUS_URL = f"{UNIPROT_ID_MAPPING_API_URL}/idmapping/status"
    RUN_URL = f"{UNIPROT_ID_MAPPING_API_URL}/idmapping/run"

    @pytest.fixture
    def polling_job(
        self,
        session,
        with_populated_domain_data,
        with_independent_polling_job_for_submission_run,
        sample_polling_job_for_submission_run,
    ):
        sample_polling_job_for_submission_run.job_params["mapping_jobs"] = {
            "1": {"job_id": "failed_job", "accession": VALID_NT_ACCESSION}
        }
        session.commit()
        return sample_polling_job_for_submission_run

    @staticmethod
    def submissions(requests_mock):
        return [parse_qs(request.text) for request in requests_mock.request_history if request.method == "POST"]

    @pytest.mark.parametrize(
        "status_code, body, expected_ids",
        [
            (400, TEST_UNIPROT_ERRORED_JOB_STATUS_RESPONSE, VALID_NT_ACCESSION),
            (404, TEST_UNIPROT_JOB_NOT_FOUND_RESPONSE, VALID_NT_ACCESSION),
            (200, {"jobStatus": "UNRECOGNISED"}, VALID_NT_ACCESSION),
            (200, TEST_UNIPROT_EMPTY_RESULTS_RESPONSE, f"{VALID_NT_ACCESSION},{VALID_NT_ACCESSION}"),
        ],
        ids=["errored", "purged", "unrecognised status", "empty results"],
    )
    async def test_poll_uniprot_mapping_jobs_unsuccessful_job_is_resubmitted_and_the_retry_maps_the_gene(
        self, session, mock_worker_ctx, polling_job, sample_score_set, requests_mock, status_code, body, expected_ids
    ):
        requests_mock.get(f"{self.STATUS_URL}/failed_job", status_code=status_code, json=body)
        requests_mock.post(self.RUN_URL, json={"jobId": "new_job"})

        result = await poll_uniprot_mapping_jobs_for_score_set(mock_worker_ctx, polling_job.id)

        assert result.status == JobStatus.FAILED
        assert result.failure_category == FailureCategory.SERVICE_UNAVAILABLE
        assert result.data == {"pending_target_genes": ["1"]}
        assert self.submissions(requests_mock) == [
            {"from": ["RefSeq_Nucleotide"], "to": ["UniProtKB"], "ids": [expected_ids]}
        ]

        # Rolling back discards anything uncommitted, so what is left is what the retry will read.
        session.rollback()
        session.refresh(polling_job)
        assert polling_job.status == JobStatus.PENDING
        assert polling_job.job_params["mapping_jobs"] == {"1": {"job_id": "new_job", "accession": VALID_NT_ACCESSION}}

        results_url = f"{UNIPROT_ID_MAPPING_API_URL}/idmapping/uniprotkb/results/new_job"
        requests_mock.reset_mock()
        requests_mock.get(f"{self.STATUS_URL}/new_job", json=TEST_UNIPROT_ID_MAPPING_SWISS_PROT_RESPONSE)
        requests_mock.get(f"{UNIPROT_ID_MAPPING_API_URL}/idmapping/details/new_job", json={"redirectURL": results_url})
        requests_mock.get(results_url, json=TEST_UNIPROT_ID_MAPPING_SWISS_PROT_RESPONSE)

        retry_result = await poll_uniprot_mapping_jobs_for_score_set(mock_worker_ctx, polling_job.id)

        assert retry_result.status == JobStatus.SUCCEEDED
        assert requests_mock.request_history[0].url == f"{self.STATUS_URL}/new_job"
        assert self.submissions(requests_mock) == []
        session.refresh(sample_score_set)
        assert sample_score_set.target_genes[0].uniprot_id_from_mapped_metadata == VALID_UNIPROT_ACCESSION

    @pytest.mark.parametrize(
        "status_code, body, expected_reason",
        [
            (400, TEST_UNIPROT_ERRORED_JOB_STATUS_RESPONSE, "UniProt mapping job errored"),
            (200, TEST_UNIPROT_EMPTY_RESULTS_RESPONSE, "UniProt mapping job returned an empty result"),
        ],
        ids=["errored", "empty results"],
    )
    async def test_poll_uniprot_mapping_jobs_unsuccessful_on_the_last_attempt_reports_uniprots_failure(
        self, session, mock_worker_ctx, polling_job, requests_mock, status_code, body, expected_reason
    ):
        polling_job.retry_count = polling_job.max_retries
        session.commit()
        requests_mock.get(f"{self.STATUS_URL}/failed_job", status_code=status_code, json=body)
        requests_mock.post(self.RUN_URL, json={"jobId": "failed_job"})

        result = await poll_uniprot_mapping_jobs_for_score_set(mock_worker_ctx, polling_job.id)

        assert result.status == JobStatus.FAILED
        assert result.exception is None
        assert len(self.submissions(requests_mock)) == 1
        session.refresh(polling_job)
        assert polling_job.status == JobStatus.FAILED
        assert expected_reason in polling_job.error_message

    async def test_poll_uniprot_mapping_jobs_resubmission_without_a_job_id_keeps_the_old_job(
        self, session, mock_worker_ctx, polling_job, requests_mock
    ):
        requests_mock.get(
            f"{self.STATUS_URL}/failed_job", status_code=400, json=TEST_UNIPROT_ERRORED_JOB_STATUS_RESPONSE
        )
        requests_mock.post(self.RUN_URL, json={})

        result = await poll_uniprot_mapping_jobs_for_score_set(mock_worker_ctx, polling_job.id)

        assert result.data == {"pending_target_genes": ["1"]}
        session.refresh(polling_job)
        assert polling_job.status == JobStatus.PENDING
        assert polling_job.job_params["mapping_jobs"]["1"]["job_id"] == "failed_job"

    async def test_poll_uniprot_mapping_jobs_genuine_no_match_is_neither_retried_nor_resubmitted(
        self, session, mock_worker_ctx, polling_job, requests_mock
    ):
        no_match = {"results": [], "failedIds": [VALID_NT_ACCESSION]}
        results_url = f"{UNIPROT_ID_MAPPING_API_URL}/idmapping/uniprotkb/results/failed_job"
        requests_mock.get(f"{self.STATUS_URL}/failed_job", json=no_match)
        requests_mock.get(
            f"{UNIPROT_ID_MAPPING_API_URL}/idmapping/details/failed_job", json={"redirectURL": results_url}
        )
        requests_mock.get(results_url, json=no_match)

        result = await poll_uniprot_mapping_jobs_for_score_set(mock_worker_ctx, polling_job.id)

        assert result.failure_category == FailureCategory.DATA_ERROR
        assert result.data["failed_genes"] == {"1": f"no_results:{VALID_NT_ACCESSION}"}
        assert self.submissions(requests_mock) == []
        session.refresh(polling_job)
        assert polling_job.status == JobStatus.FAILED


@pytest.mark.integration
@pytest.mark.asyncio
class TestPollUniprotMappingJobsForScoreSetArqContext:
    """Integration tests for poll_uniprot_mapping_jobs_for_score_set function with ARQ context."""

    async def test_poll_uniprot_mapping_jobs_with_arq_context_independent(
        self,
        session,
        arq_worker,
        arq_redis,
        with_populated_domain_data,
        with_independent_polling_job_for_submission_run,
        with_submit_uniprot_mapping_job,
        sample_score_set,
        sample_polling_job_for_submission_run,
    ):
        # Add an accession to the target gene's post mapped metadata
        target_gene = sample_score_set.target_genes[0]
        target_gene.post_mapped_metadata = {"protein": {"sequence_accessions": [VALID_NT_ACCESSION]}}
        session.commit()

        # Arrange the polling job params to have a single mapping job
        sample_polling_job_for_submission_run.job_params["mapping_jobs"] = {
            "1": {"job_id": "job_12345", "accession": VALID_NT_ACCESSION}
        }
        session.commit()

        with (
            patch(
                "mavedb.worker.jobs.external_services.uniprot.UniProtIDMappingAPI.check_id_mapping_results_ready",
                return_value=IdMappingJobState.FINISHED,
            ),
            patch(
                "mavedb.worker.jobs.external_services.uniprot.UniProtIDMappingAPI.get_id_mapping_results",
                return_value=TEST_UNIPROT_ID_MAPPING_SWISS_PROT_RESPONSE,
            ),
        ):
            await arq_redis.enqueue_job(
                "poll_uniprot_mapping_jobs_for_score_set", sample_polling_job_for_submission_run.id
            )
            await arq_worker.async_run()
            await arq_worker.run_check()

        # Verify the target gene uniprot id has been updated
        session.refresh(sample_score_set)
        assert sample_score_set.target_genes[0].uniprot_id_from_mapped_metadata == VALID_UNIPROT_ACCESSION

        # Verify that the polling job was completed successfully
        session.refresh(sample_polling_job_for_submission_run)
        assert sample_polling_job_for_submission_run.status == JobStatus.SUCCEEDED

    async def test_poll_uniprot_mapping_jobs_with_arq_context_pipeline(
        self,
        session,
        arq_worker,
        arq_redis,
        with_populated_domain_data,
        with_poll_uniprot_mapping_jobs_pipeline,
        sample_score_set,
        sample_poll_uniprot_mapping_jobs_run_in_pipeline,
        sample_poll_uniprot_mapping_jobs_pipeline,
    ):
        # Add an accession to the target gene's post mapped metadata
        target_gene = sample_score_set.target_genes[0]
        target_gene.post_mapped_metadata = {"protein": {"sequence_accessions": [VALID_NT_ACCESSION]}}
        session.commit()

        # Arrange the polling job params to have a single mapping job
        sample_poll_uniprot_mapping_jobs_run_in_pipeline.job_params["mapping_jobs"] = {
            "1": {"job_id": "job_12345", "accession": VALID_NT_ACCESSION}
        }
        session.commit()

        with (
            patch(
                "mavedb.worker.jobs.external_services.uniprot.UniProtIDMappingAPI.check_id_mapping_results_ready",
                return_value=IdMappingJobState.FINISHED,
            ),
            patch(
                "mavedb.worker.jobs.external_services.uniprot.UniProtIDMappingAPI.get_id_mapping_results",
                return_value=TEST_UNIPROT_ID_MAPPING_SWISS_PROT_RESPONSE,
            ),
        ):
            await arq_redis.enqueue_job(
                "poll_uniprot_mapping_jobs_for_score_set",
                sample_poll_uniprot_mapping_jobs_run_in_pipeline.id,
            )
            await arq_worker.async_run()
            await arq_worker.run_check()

        # Verify the target gene uniprot id has been updated
        session.refresh(sample_score_set)
        assert sample_score_set.target_genes[0].uniprot_id_from_mapped_metadata == VALID_UNIPROT_ACCESSION

        # Verify that the polling job was completed successfully
        session.refresh(sample_poll_uniprot_mapping_jobs_run_in_pipeline)
        assert sample_poll_uniprot_mapping_jobs_run_in_pipeline.status == JobStatus.SUCCEEDED

        # Verify that the pipeline run status is succeeded (this is the only job in the test pipeline)
        session.refresh(sample_poll_uniprot_mapping_jobs_pipeline)
        assert sample_poll_uniprot_mapping_jobs_pipeline.status == PipelineStatus.SUCCEEDED

    async def test_poll_uniprot_mapping_jobs_with_arq_context_exception_handling_independent(
        self,
        session,
        arq_worker,
        arq_redis,
        mock_worker_ctx,
        with_populated_domain_data,
        with_independent_polling_job_for_submission_run,
        sample_score_set,
        sample_polling_job_for_submission_run,
    ):
        # Arrange the polling job params to have a single mapping job
        sample_polling_job_for_submission_run.job_params["mapping_jobs"] = {
            "1": {"job_id": "job_12345", "accession": VALID_NT_ACCESSION}
        }
        session.commit()

        with (
            patch(
                "mavedb.worker.jobs.external_services.uniprot.UniProtIDMappingAPI.check_id_mapping_results_ready",
                side_effect=Exception("UniProt API failure"),
            ),
            patch("mavedb.worker.lib.decorators.job_management.send_slack_job_error") as mock_send_slack_job_error,
        ):
            await arq_redis.enqueue_job(
                "poll_uniprot_mapping_jobs_for_score_set", sample_polling_job_for_submission_run.id
            )
            await arq_worker.async_run()
            await arq_worker.run_check()

        mock_send_slack_job_error.assert_called_once()
        # Verify that the polling job errored
        session.refresh(sample_polling_job_for_submission_run)
        assert sample_polling_job_for_submission_run.status == JobStatus.ERRORED

        # Verify the target gene uniprot id remains unchanged
        session.refresh(sample_score_set)
        assert sample_score_set.target_genes[0].uniprot_id_from_mapped_metadata is None

    async def test_poll_uniprot_mapping_jobs_with_arq_context_exception_handling_pipeline(
        self,
        session,
        arq_worker,
        arq_redis,
        mock_worker_ctx,
        with_populated_domain_data,
        with_poll_uniprot_mapping_jobs_pipeline,
        sample_score_set,
        sample_poll_uniprot_mapping_jobs_run_in_pipeline,
        sample_poll_uniprot_mapping_jobs_pipeline,
    ):
        # Arrange the polling job params to have a single mapping job
        sample_poll_uniprot_mapping_jobs_run_in_pipeline.job_params["mapping_jobs"] = {
            "1": {"job_id": "job_12345", "accession": VALID_NT_ACCESSION}
        }
        session.commit()

        with (
            patch(
                "mavedb.worker.jobs.external_services.uniprot.UniProtIDMappingAPI.check_id_mapping_results_ready",
                side_effect=Exception("UniProt API failure"),
            ),
            patch("mavedb.worker.lib.decorators.job_management.send_slack_job_error") as mock_send_slack_job_error,
        ):
            await arq_redis.enqueue_job(
                "poll_uniprot_mapping_jobs_for_score_set",
                sample_poll_uniprot_mapping_jobs_run_in_pipeline.id,
            )
            await arq_worker.async_run()
            await arq_worker.run_check()

        mock_send_slack_job_error.assert_called_once()
        # Verify that the polling job errored
        session.refresh(sample_poll_uniprot_mapping_jobs_run_in_pipeline)
        assert sample_poll_uniprot_mapping_jobs_run_in_pipeline.status == JobStatus.ERRORED

        # Verify that the pipeline run status is failed
        session.refresh(sample_poll_uniprot_mapping_jobs_pipeline)
        assert sample_poll_uniprot_mapping_jobs_pipeline.status == PipelineStatus.FAILED

        # Verify the target gene uniprot id remains unchanged
        session.refresh(sample_score_set)
        assert sample_score_set.target_genes[0].uniprot_id_from_mapped_metadata is None

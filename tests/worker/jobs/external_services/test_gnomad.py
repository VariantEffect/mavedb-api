# ruff: noqa: E402

import pytest

pytest.importorskip("arq")

import threading
from unittest.mock import patch

from sqlalchemy import select

from mavedb.lib import gnomad as gnomad_lib
from mavedb.lib.annotation_status_manager import AnnotationStatusManager
from mavedb.lib.gnomad import GNOMAD_DATA_VERSION
from mavedb.lib.types.workflow import JobExecutionOutcome
from mavedb.models.annotation_status import AnnotationStatus
from mavedb.models.enums.annotation_type import AnnotationType
from mavedb.models.enums.disposition import Disposition
from mavedb.models.enums.event_reason import EventReason
from mavedb.models.enums.job_pipeline import JobStatus, PipelineStatus
from mavedb.models.gnomad_allele_link import GnomadAlleleLink
from mavedb.models.gnomad_variant import GnomADVariant
from mavedb.worker.jobs.external_services.gnomad import link_gnomad_variants
from mavedb.worker.lib.managers.job_manager import JobManager

pytestmark = pytest.mark.usefixtures("patch_db_session_ctxmgr")


@pytest.mark.asyncio
@pytest.mark.unit
class TestLinkGnomadVariantsUnit:
    """Unit tests for the link_gnomad_variants job."""

    async def test_link_gnomad_variants_no_alleles_with_caids(
        self,
        session,
        with_populated_domain_data,
        with_gnomad_linking_job,
        mock_worker_ctx,
        sample_link_gnomad_variants_run,
    ):
        """No authoritative alleles with CAIDs -> the job succeeds with nothing to do."""
        result = await link_gnomad_variants(
            mock_worker_ctx,
            1,
            JobManager(session, mock_worker_ctx["redis"], sample_link_gnomad_variants_run.id),
        )

        assert isinstance(result, JobExecutionOutcome)
        assert result.status == JobStatus.SUCCEEDED

    async def test_link_gnomad_variants_no_gnomad_matches(
        self,
        session,
        with_populated_domain_data,
        with_gnomad_linking_job,
        mock_worker_ctx,
        sample_link_gnomad_variants_run,
        setup_sample_alleles_with_caid,
        athena_engine,
    ):
        """Test linking gnomAD variants when no gnomAD variants match the CAIDs."""

        with (
            patch(
                "mavedb.worker.jobs.external_services.gnomad.gnomad_variant_data_for_caids",
                return_value=[],
            ),
            patch("mavedb.worker.jobs.external_services.gnomad.athena.engine", athena_engine),
        ):
            result = await link_gnomad_variants(
                mock_worker_ctx,
                1,
                JobManager(session, mock_worker_ctx["redis"], sample_link_gnomad_variants_run.id),
            )

        assert isinstance(result, JobExecutionOutcome)
        assert result.status == JobStatus.SUCCEEDED

    async def test_link_gnomad_variants_protein_level_allele_skipped(
        self,
        session,
        with_populated_domain_data,
        with_gnomad_linking_job,
        mock_worker_ctx,
        sample_link_gnomad_variants_run,
        setup_sample_alleles_with_caid,
    ):
        """A protein-level allele is never linked to gnomAD (a nucleotide-level, genomic-coordinate
        resource): its frequencies come from its g./c. siblings. Skipped as not-applicable, and it
        never reaches the Athena query — sparing the round-trip."""
        _, allele = setup_sample_alleles_with_caid
        allele.level = "protein"
        session.commit()

        with patch(
            "mavedb.worker.jobs.external_services.gnomad.gnomad_variant_data_for_caids",
        ) as fetch_spy:
            result = await link_gnomad_variants(
                mock_worker_ctx,
                1,
                JobManager(session, mock_worker_ctx["redis"], sample_link_gnomad_variants_run.id),
            )

        assert result.status == JobStatus.SUCCEEDED
        assert session.scalars(select(GnomadAlleleLink)).all() == []
        # The protein allele's CAID was dropped from the query set, so Athena is never queried.
        fetch_spy.assert_not_called()

        # Allele-keyed not-applicable event: gnomAD is nucleotide-level, so a protein allele is a
        # structural gap, not a statement about the source.
        event = session.scalars(select(AnnotationStatus)).one()
        assert event.annotation_type == AnnotationType.GNOMAD_ALLELE_FREQUENCY
        assert event.disposition == Disposition.NOT_APPLICABLE
        assert event.reason == EventReason.PROTEIN_LEVEL_ALLELE
        assert event.allele_id == allele.id and event.variant_id is None

    async def test_link_gnomad_variants_call_linking_method(
        self,
        session,
        with_populated_domain_data,
        with_gnomad_linking_job,
        mock_worker_ctx,
        sample_link_gnomad_variants_run,
        setup_sample_alleles_with_caid,
        athena_engine,
    ):
        """Test that the linking method is called when gnomAD variants match CAIDs."""

        with (
            patch(
                "mavedb.worker.jobs.external_services.gnomad.gnomad_variant_data_for_caids",
                return_value=[object()],
            ),
            patch(
                "mavedb.worker.jobs.external_services.gnomad.link_gnomad_variants_to_alleles",
                return_value={},
            ) as mock_linking_method,
            patch("mavedb.worker.jobs.external_services.gnomad.athena.engine", athena_engine),
        ):
            result = await link_gnomad_variants(
                mock_worker_ctx,
                1,
                JobManager(session, mock_worker_ctx["redis"], sample_link_gnomad_variants_run.id),
            )

        assert isinstance(result, JobExecutionOutcome)
        assert result.status == JobStatus.SUCCEEDED
        mock_linking_method.assert_called_once()

    async def test_link_gnomad_variants_athena_query_runs_off_the_event_loop(
        self,
        session,
        with_populated_domain_data,
        with_gnomad_linking_job,
        mock_worker_ctx,
        sample_link_gnomad_variants_run,
        setup_sample_alleles_with_caid,
        athena_engine,
    ):
        query_threads = []

        def record_thread(*_):
            query_threads.append(threading.get_ident())
            return []

        with (
            patch(
                "mavedb.worker.jobs.external_services.gnomad.gnomad_variant_data_for_caids",
                side_effect=record_thread,
            ),
            patch("mavedb.worker.jobs.external_services.gnomad.athena.engine", athena_engine),
        ):
            result = await link_gnomad_variants(
                mock_worker_ctx,
                1,
                JobManager(session, mock_worker_ctx["redis"], sample_link_gnomad_variants_run.id),
            )

        assert result.status == JobStatus.SUCCEEDED
        assert len(query_threads) == 1
        assert query_threads[0] != threading.get_ident()

    async def test_link_gnomad_variants_athena_query_past_deadline_raises_timeout(
        self,
        session,
        with_populated_domain_data,
        with_gnomad_linking_job,
        mock_worker_ctx,
        sample_link_gnomad_variants_run,
        setup_sample_alleles_with_caid,
        athena_engine,
    ):
        release_query = threading.Event()

        def stalled_query(*_):
            release_query.wait(timeout=10)
            return []

        try:
            with (
                patch(
                    "mavedb.worker.jobs.external_services.gnomad.gnomad_variant_data_for_caids",
                    side_effect=stalled_query,
                ),
                patch("mavedb.worker.jobs.external_services.gnomad.athena.engine", athena_engine),
                patch("mavedb.worker.jobs.external_services.gnomad.GNOMAD_ATHENA_QUERY_TIMEOUT_SECONDS", 0.05),
            ):
                with pytest.raises(TimeoutError, match="Athena did not return gnomAD variants"):
                    await link_gnomad_variants(
                        mock_worker_ctx,
                        1,
                        JobManager(session, mock_worker_ctx["redis"], sample_link_gnomad_variants_run.id),
                    )
        finally:
            release_query.set()

        assert session.scalars(select(GnomadAlleleLink)).all() == []

    async def test_link_gnomad_variants_propagates_exceptions(
        self,
        session,
        with_populated_domain_data,
        with_gnomad_linking_job,
        mock_worker_ctx,
        sample_link_gnomad_variants_run,
        setup_sample_alleles_with_caid,
        athena_engine,
    ):
        """Test that exceptions during the linking process are propagated."""
        with (
            patch(
                "mavedb.worker.jobs.external_services.gnomad.gnomad_variant_data_for_caids",
                side_effect=Exception("Test exception"),
            ),
            patch("mavedb.worker.jobs.external_services.gnomad.athena.engine", athena_engine),
        ):
            with pytest.raises(Exception) as exc_info:
                await link_gnomad_variants(
                    mock_worker_ctx,
                    1,
                    JobManager(session, mock_worker_ctx["redis"], sample_link_gnomad_variants_run.id),
                )

        assert str(exc_info.value) == "Test exception"


@pytest.mark.asyncio
@pytest.mark.integration
class TestLinkGnomadVariantsIntegration:
    """Integration tests for the link_gnomad_variants job."""

    async def test_link_gnomad_variants_no_alleles_with_caids(
        self,
        session,
        with_populated_domain_data,
        with_gnomad_linking_job,
        mock_worker_ctx,
        sample_link_gnomad_variants_run,
    ):
        """Test the end-to-end functionality of the link_gnomad_variants job when no alleles have CAIDs."""

        result = await link_gnomad_variants(mock_worker_ctx, sample_link_gnomad_variants_run.id)
        assert isinstance(result, JobExecutionOutcome)
        assert result.status == JobStatus.SUCCEEDED

        # Verify that no allele links were created
        assert len(session.scalars(select(GnomadAlleleLink)).all()) == 0

        # Verify no annotations were rendered (since there were no alleles with CAIDs)
        events = session.scalars(select(AnnotationStatus)).all()
        assert len(events) == 0

        # Verify job status updates
        session.refresh(sample_link_gnomad_variants_run)
        assert sample_link_gnomad_variants_run.status == JobStatus.SUCCEEDED

    async def test_link_gnomad_variants_no_matching_caids(
        self,
        session,
        with_populated_domain_data,
        with_gnomad_linking_job,
        mock_worker_ctx,
        sample_link_gnomad_variants_run,
        setup_sample_alleles_with_caid,
        athena_engine,
    ):
        """Test the end-to-end functionality of the link_gnomad_variants job when no matching CAIDs are found."""
        # Update the allele to have a CAID that won't match any seeded gnomAD data
        _, allele = setup_sample_alleles_with_caid
        allele.clingen_allele_id = "NON_MATCHING_CAID"
        session.commit()

        # Patch the athena engine to use the mock athena_engine fixture
        with patch("mavedb.worker.jobs.external_services.gnomad.athena.engine", athena_engine):
            result = await link_gnomad_variants(mock_worker_ctx, sample_link_gnomad_variants_run.id)

        assert isinstance(result, JobExecutionOutcome)
        assert result.status == JobStatus.SUCCEEDED

        # Verify that no allele links were created
        assert len(session.scalars(select(GnomadAlleleLink)).all()) == 0

        # Verify an absent event was rendered: the allele's CAID was queried but gnomAD had no record.
        events = session.scalars(select(AnnotationStatus)).all()
        assert len(events) == 1
        assert events[0].disposition == "absent"
        assert events[0].reason == "no_record"
        assert events[0].annotation_type == "gnomad_allele_frequency"
        assert events[0].allele_id == allele.id and events[0].variant_id is None

        # Verify job status updates
        session.refresh(sample_link_gnomad_variants_run)
        assert sample_link_gnomad_variants_run.status == JobStatus.SUCCEEDED

    async def test_link_gnomad_variants_successful_linking_independent(
        self,
        session,
        with_populated_domain_data,
        with_gnomad_linking_job,
        mock_worker_ctx,
        sample_link_gnomad_variants_run,
        setup_sample_alleles_with_caid,
        athena_engine,
    ):
        """Test the end-to-end functionality of the link_gnomad_variants job with successful linking."""
        _, allele = setup_sample_alleles_with_caid

        # Patch the athena engine to use the mock athena_engine fixture
        with patch("mavedb.worker.jobs.external_services.gnomad.athena.engine", athena_engine):
            result = await link_gnomad_variants(mock_worker_ctx, sample_link_gnomad_variants_run.id)

        assert isinstance(result, JobExecutionOutcome)
        assert result.status == JobStatus.SUCCEEDED

        # Verify that a gnomAD variant was created and a live link to the allele established
        assert len(session.scalars(select(GnomADVariant)).all()) > 0
        live_links = session.scalars(
            select(GnomadAlleleLink).where(
                GnomadAlleleLink.allele_id == allele.id,
                GnomadAlleleLink.current,
            )
        ).all()
        assert len(live_links) == 1

        # Verify annotation status was rendered
        events = session.scalars(select(AnnotationStatus)).all()
        assert len(events) == 1
        assert events[0].disposition == "present"
        assert events[0].reason == "created"
        assert events[0].annotation_type == "gnomad_allele_frequency"
        assert events[0].allele_id is not None and events[0].variant_id is None

        # Verify job status updates
        session.refresh(sample_link_gnomad_variants_run)
        assert sample_link_gnomad_variants_run.status == JobStatus.SUCCEEDED

    async def test_link_gnomad_variants_links_and_annotates_rt_derived_allele(
        self,
        session,
        with_populated_domain_data,
        with_gnomad_linking_job,
        mock_worker_ctx,
        sample_link_gnomad_variants_run,
        setup_rt_derived_allele_with_caid,
        athena_engine,
    ):
        """gnomAD linkage covers the full allele set, not just authoritative links: the RT-derived
        allele carries the CAID gnomAD matches and is linked. Events are now allele-keyed, so the
        RT-derived allele's PRESENT status is recorded directly — the limitation the per-variant
        bandaid had (dropping the RT-derived allele's status) is lifted. Each allele in the score set
        gets its own event: present for the linked RT allele, absent for the unmatched authoritative
        one."""
        variant, authoritative_allele, rt_allele = setup_rt_derived_allele_with_caid

        with patch("mavedb.worker.jobs.external_services.gnomad.athena.engine", athena_engine):
            result = await link_gnomad_variants(mock_worker_ctx, sample_link_gnomad_variants_run.id)

        assert result.status == JobStatus.SUCCEEDED

        # The RT-derived (non-authoritative) allele IS linked — the core fix.
        rt_links = session.scalars(
            select(GnomadAlleleLink).where(
                GnomadAlleleLink.allele_id == rt_allele.id,
                GnomadAlleleLink.current,
            )
        ).all()
        assert len(rt_links) == 1
        # The authoritative allele's CAID had no gnomAD match, so it gets no link.
        assert (
            len(
                session.scalars(
                    select(GnomadAlleleLink).where(GnomadAlleleLink.allele_id == authoritative_allele.id)
                ).all()
            )
            == 0
        )

        # One allele-keyed event per allele (never per-variant): the linked RT allele is present,
        # the unmatched authoritative allele is absent. The variant resolves its derived allele's
        # status through the live links — no variant_id on the events.
        events = session.scalars(select(AnnotationStatus)).all()
        assert all(e.annotation_type == "gnomad_allele_frequency" for e in events)
        assert all(e.variant_id is None for e in events)
        by_allele = {e.allele_id: e for e in events}
        assert by_allele[rt_allele.id].disposition == "present"
        assert by_allele[authoritative_allele.id].disposition == "absent"
        assert by_allele[authoritative_allele.id].reason == "no_record"

    async def test_link_gnomad_variants_skips_allele_already_current(
        self,
        session,
        with_populated_domain_data,
        with_gnomad_linking_job,
        mock_worker_ctx,
        sample_link_gnomad_variants_run,
        setup_sample_alleles_with_caid,
    ):
        """An allele already linked at the current gnomAD version is skipped: no Athena query, the
        status reports SUCCESS/preexisting, and the existing link is not churned."""
        _, allele = setup_sample_alleles_with_caid

        # Simulate a prior run: a live link at the current gnomAD version.
        gnomad_variant = GnomADVariant(
            db_name="gnomAD",
            db_identifier="1-12345-G-A",
            db_version=GNOMAD_DATA_VERSION,
            allele_count=1,
            allele_number=2,
            allele_frequency=0.5,
        )
        session.add(gnomad_variant)
        session.commit()
        session.add(GnomadAlleleLink(allele_id=allele.id, gnomad_variant_id=gnomad_variant.id))
        session.commit()

        with patch("mavedb.worker.jobs.external_services.gnomad.gnomad_variant_data_for_caids") as fetch_spy:
            result = await link_gnomad_variants(mock_worker_ctx, sample_link_gnomad_variants_run.id)

        fetch_spy.assert_not_called()  # version-keyed skip avoided the external query entirely
        assert result.data["preexisting_allele_count"] == 1
        assert result.data["created_allele_count"] == 0

        # Link not churned: still exactly one, still live.
        links = session.scalars(select(GnomadAlleleLink).where(GnomadAlleleLink.allele_id == allele.id)).all()
        assert len(links) == 1
        assert links[0].valid_to is None

        # Event is PRESENT, marked preexisting (the link was already current; not created this run).
        events = session.scalars(select(AnnotationStatus)).all()
        assert len(events) == 1
        assert events[0].disposition == "present"
        assert events[0].reason == "preexisting"

    @pytest.mark.parametrize(
        "prior_version, queried", [(GNOMAD_DATA_VERSION, False), ("v2.1.1", True)], ids=["this-version", "older"]
    )
    async def test_link_gnomad_variants_skips_allele_known_absent_at_this_version(
        self,
        session,
        with_populated_domain_data,
        with_gnomad_linking_job,
        mock_worker_ctx,
        sample_link_gnomad_variants_run,
        setup_sample_alleles_with_caid,
        athena_engine,
        prior_version,
        queried,
    ):
        """An allele a prior run found absent at this gnomAD version isn't queried again, and its status doesn't
        change. One found absent at an older version is queried."""
        _, allele = setup_sample_alleles_with_caid
        prior = AnnotationStatusManager(session)
        prior.report(
            AnnotationType.GNOMAD_ALLELE_FREQUENCY,
            allele_id=allele.id,
            disposition=Disposition.ABSENT,
            reason=EventReason.NO_RECORD,
            source_version=prior_version,
        )
        prior.flush()
        session.commit()

        with (
            patch("mavedb.worker.jobs.external_services.gnomad.athena.engine", athena_engine),
            patch(
                "mavedb.worker.jobs.external_services.gnomad.gnomad_variant_data_for_caids", return_value=[]
            ) as fetch_spy,
        ):
            await link_gnomad_variants(mock_worker_ctx, sample_link_gnomad_variants_run.id)

        assert fetch_spy.called is queried
        statuses = session.scalars(select(AnnotationStatus)).all()
        assert len(statuses) == (2 if queried else 1)

    async def test_link_gnomad_variants_force_refetches_without_churn(
        self,
        session,
        with_populated_domain_data,
        with_gnomad_linking_job,
        mock_worker_ctx,
        sample_link_gnomad_variants_run,
        setup_sample_alleles_with_caid,
        athena_engine,
    ):
        """force bypasses the skip and re-fetches, but the linker supersedes only on change, so a
        forced re-run of unchanged data reports preexisting and does not churn the link."""
        _, allele = setup_sample_alleles_with_caid

        # Prior live link pointing at the same variant the Athena mock resolves to (1-12345-G-A).
        gnomad_variant = GnomADVariant(
            db_name="gnomAD",
            db_identifier="1-12345-G-A",
            db_version=GNOMAD_DATA_VERSION,
            allele_count=23,
            allele_number=32432423,
            allele_frequency=23 / 32432423,
        )
        session.add(gnomad_variant)
        session.commit()
        session.add(GnomadAlleleLink(allele_id=allele.id, gnomad_variant_id=gnomad_variant.id))
        session.commit()

        sample_link_gnomad_variants_run.job_params = {**sample_link_gnomad_variants_run.job_params, "force": True}
        session.commit()

        with (
            patch("mavedb.worker.jobs.external_services.gnomad.athena.engine", athena_engine),
            patch(
                "mavedb.worker.jobs.external_services.gnomad.gnomad_variant_data_for_caids",
                side_effect=gnomad_lib.gnomad_variant_data_for_caids,
            ) as fetch_spy,
        ):
            result = await link_gnomad_variants(mock_worker_ctx, sample_link_gnomad_variants_run.id)

        fetch_spy.assert_called_once()  # force bypassed the version-keyed skip
        assert result.data["preexisting_allele_count"] == 1
        assert result.data["created_allele_count"] == 0
        # Unchanged → no churn.
        links = session.scalars(select(GnomadAlleleLink).where(GnomadAlleleLink.allele_id == allele.id)).all()
        assert len(links) == 1
        assert links[0].valid_to is None

    async def test_link_gnomad_variants_successful_linking_pipeline(
        self,
        session,
        with_populated_domain_data,
        mock_worker_ctx,
        sample_link_gnomad_variants_run_pipeline,
        sample_link_gnomad_variants_pipeline,
        setup_sample_alleles_with_caid,
        athena_engine,
    ):
        """Test the end-to-end functionality of the link_gnomad_variants job with successful linking in a pipeline."""

        # Patch the athena engine to use the mock athena_engine fixture
        with patch("mavedb.worker.jobs.external_services.gnomad.athena.engine", athena_engine):
            result = await link_gnomad_variants(mock_worker_ctx, sample_link_gnomad_variants_run_pipeline.id)

        assert isinstance(result, JobExecutionOutcome)
        assert result.status == JobStatus.SUCCEEDED

        # Verify that allele links were created
        assert len(session.scalars(select(GnomadAlleleLink).where(GnomadAlleleLink.current)).all()) > 0

        # Verify annotation status was rendered
        events = session.scalars(select(AnnotationStatus)).all()
        assert len(events) == 1
        assert events[0].disposition == "present"
        assert events[0].reason == "created"
        assert events[0].annotation_type == "gnomad_allele_frequency"
        assert events[0].allele_id is not None and events[0].variant_id is None

        # Verify job status updates
        session.refresh(sample_link_gnomad_variants_run_pipeline)
        assert sample_link_gnomad_variants_run_pipeline.status == JobStatus.SUCCEEDED

        # Verify pipeline status updates
        session.refresh(sample_link_gnomad_variants_pipeline)
        assert sample_link_gnomad_variants_pipeline.status == PipelineStatus.SUCCEEDED

    async def test_link_gnomad_variants_exceptions_handled_by_decorators(
        self,
        session,
        with_populated_domain_data,
        with_gnomad_linking_job,
        mock_worker_ctx,
        sample_link_gnomad_variants_run,
        setup_sample_alleles_with_caid,
        athena_engine,
    ):
        """Test that exceptions during the linking process are handled by decorators."""

        # Patch the athena engine to use the mock athena_engine fixture
        with (
            patch("mavedb.worker.jobs.external_services.gnomad.athena.engine", athena_engine),
            patch(
                "mavedb.worker.jobs.external_services.gnomad.gnomad_variant_data_for_caids",
                side_effect=Exception("Test exception"),
            ),
            patch("mavedb.worker.lib.decorators.job_management.send_slack_job_error") as mock_send_slack_job_error,
        ):
            result = await link_gnomad_variants(
                mock_worker_ctx,
                sample_link_gnomad_variants_run.id,
            )

        mock_send_slack_job_error.assert_called_once()
        assert isinstance(result, JobExecutionOutcome)
        assert result.status == JobStatus.ERRORED
        assert isinstance(result.exception, Exception)

        # Verify job status updates
        session.refresh(sample_link_gnomad_variants_run)
        assert sample_link_gnomad_variants_run.status == JobStatus.ERRORED


@pytest.mark.asyncio
@pytest.mark.integration
class TestLinkGnomadVariantsArqContext:
    """Tests for link_gnomad_variants job using the ARQ context fixture."""

    async def test_link_gnomad_variants_with_arq_context_independent(
        self,
        arq_redis,
        arq_worker,
        session,
        with_populated_domain_data,
        with_gnomad_linking_job,
        athena_engine,
        sample_link_gnomad_variants_run,
        setup_sample_alleles_with_caid,
    ):
        """Test that the link_gnomad_variants job works with the ARQ context fixture."""

        with (
            patch("mavedb.worker.jobs.external_services.gnomad.athena.engine", athena_engine),
        ):
            await arq_redis.enqueue_job("link_gnomad_variants", sample_link_gnomad_variants_run.id)
            await arq_worker.async_run()
            await arq_worker.run_check()

        # Verify that allele links were created
        assert len(session.scalars(select(GnomadAlleleLink).where(GnomadAlleleLink.current)).all()) > 0

        # Verify annotation status was rendered
        events = session.scalars(select(AnnotationStatus)).all()
        assert len(events) == 1
        assert events[0].disposition == "present"
        assert events[0].reason == "created"
        assert events[0].annotation_type == "gnomad_allele_frequency"
        assert events[0].allele_id is not None and events[0].variant_id is None

        # Verify that the job completed successfully
        session.refresh(sample_link_gnomad_variants_run)
        assert sample_link_gnomad_variants_run.status == JobStatus.SUCCEEDED

    async def test_link_gnomad_variants_with_arq_context_pipeline(
        self,
        arq_redis,
        arq_worker,
        session,
        with_populated_domain_data,
        athena_engine,
        sample_link_gnomad_variants_run_pipeline,
        sample_link_gnomad_variants_pipeline,
        setup_sample_alleles_with_caid,
    ):
        """Test that the link_gnomad_variants job works with the ARQ context fixture in a pipeline."""

        with (
            patch("mavedb.worker.jobs.external_services.gnomad.athena.engine", athena_engine),
        ):
            await arq_redis.enqueue_job("link_gnomad_variants", sample_link_gnomad_variants_run_pipeline.id)
            await arq_worker.async_run()
            await arq_worker.run_check()

        # Verify that allele links were created
        assert len(session.scalars(select(GnomadAlleleLink).where(GnomadAlleleLink.current)).all()) > 0

        # Verify annotation status was rendered
        events = session.scalars(select(AnnotationStatus)).all()
        assert len(events) == 1
        assert events[0].disposition == "present"
        assert events[0].reason == "created"
        assert events[0].annotation_type == "gnomad_allele_frequency"
        assert events[0].allele_id is not None and events[0].variant_id is None

        # Verify that the job completed successfully
        session.refresh(sample_link_gnomad_variants_run_pipeline)
        assert sample_link_gnomad_variants_run_pipeline.status == JobStatus.SUCCEEDED

        # Verify pipeline status updates
        session.refresh(sample_link_gnomad_variants_pipeline)
        assert sample_link_gnomad_variants_pipeline.status == PipelineStatus.SUCCEEDED

    async def test_link_gnomad_variants_with_arq_context_exception_handling_independent(
        self,
        arq_redis,
        arq_worker,
        session,
        with_populated_domain_data,
        with_gnomad_linking_job,
        athena_engine,
        sample_link_gnomad_variants_run,
        setup_sample_alleles_with_caid,
    ):
        """Test that exceptions in the link_gnomad_variants job are handled with the ARQ context fixture."""

        with (
            patch("mavedb.worker.jobs.external_services.gnomad.athena.engine", athena_engine),
            patch(
                "mavedb.worker.jobs.external_services.gnomad.gnomad_variant_data_for_caids",
                side_effect=Exception("Test exception"),
            ),
            patch("mavedb.worker.lib.decorators.job_management.send_slack_job_error") as mock_send_slack_job_error,
        ):
            await arq_redis.enqueue_job("link_gnomad_variants", sample_link_gnomad_variants_run.id)
            await arq_worker.async_run()
            await arq_worker.run_check()

        mock_send_slack_job_error.assert_called_once()
        # Verify that no allele links were created
        assert len(session.scalars(select(GnomadAlleleLink)).all()) == 0

        # Verify no annotations were rendered
        events = session.scalars(select(AnnotationStatus)).all()
        assert len(events) == 0

        # Verify that the job errored
        session.refresh(sample_link_gnomad_variants_run)
        assert sample_link_gnomad_variants_run.status == JobStatus.ERRORED

    async def test_link_gnomad_variants_with_arq_context_exception_handling_pipeline(
        self,
        arq_redis,
        arq_worker,
        session,
        with_populated_domain_data,
        athena_engine,
        sample_link_gnomad_variants_pipeline,
        sample_link_gnomad_variants_run_pipeline,
        setup_sample_alleles_with_caid,
    ):
        """Test that exceptions in the link_gnomad_variants job are handled with the ARQ context fixture."""

        with (
            patch("mavedb.worker.jobs.external_services.gnomad.athena.engine", athena_engine),
            patch(
                "mavedb.worker.jobs.external_services.gnomad.gnomad_variant_data_for_caids",
                side_effect=Exception("Test exception"),
            ),
            patch("mavedb.worker.lib.decorators.job_management.send_slack_job_error") as mock_send_slack_job_error,
        ):
            await arq_redis.enqueue_job("link_gnomad_variants", sample_link_gnomad_variants_run_pipeline.id)
            await arq_worker.async_run()
            await arq_worker.run_check()

        mock_send_slack_job_error.assert_called_once()
        # Verify that no allele links were created
        assert len(session.scalars(select(GnomadAlleleLink)).all()) == 0

        # Verify no annotations were rendered
        events = session.scalars(select(AnnotationStatus)).all()
        assert len(events) == 0

        # Verify that the job errored
        session.refresh(sample_link_gnomad_variants_run_pipeline)
        assert sample_link_gnomad_variants_run_pipeline.status == JobStatus.ERRORED

        # Verify that the pipeline failed
        session.refresh(sample_link_gnomad_variants_pipeline)
        assert sample_link_gnomad_variants_pipeline.status == PipelineStatus.FAILED

# ruff: noqa: E402

import pytest
import requests

pytest.importorskip("arq")

from unittest.mock import patch

from sqlalchemy import event, select, text

from mavedb.db.errors import DatabaseBusy
from mavedb.lib.types.workflow import JobExecutionOutcome
from mavedb.models.annotation_status import AnnotationStatus
from mavedb.models.clinical_control import ClinvarControl
from mavedb.models.clinvar_allele_link import ClinvarAlleleLink
from mavedb.models.enums.annotation_type import AnnotationType
from mavedb.models.enums.disposition import Disposition
from mavedb.models.enums.event_reason import EventReason
from mavedb.models.enums.job_pipeline import FailureCategory, JobStatus
from mavedb.worker.jobs.external_services.clinvar import refresh_clinvar_controls
from mavedb.worker.lib.managers.constants import RETRYABLE_FAILURE_CATEGORIES
from mavedb.worker.lib.managers.job_manager import JobManager
from mavedb.worker.lib.managers.utils import classify_exception

pytestmark = pytest.mark.usefixtures("patch_db_session_ctxmgr")

MOCK_CLINVAR_DATA = {
    "VCV000000123": {
        "GeneSymbol": "TEST",
        "ClinicalSignificance": "benign",
        "ReviewStatus": "reviewed by expert panel",
        "VariationID": "987654",
    },
}


def _statuses(session, annotation_type):
    return session.scalars(
        select(AnnotationStatus).where(AnnotationStatus.annotation_type == annotation_type.value)
    ).all()


@pytest.mark.unit
@pytest.mark.asyncio
class TestRefreshClinvarControlsUnit:
    """Unit tests for the allele-model refresh_clinvar_controls job."""

    @pytest.fixture(autouse=True)
    def _mock_clinvar_versions(self):
        """Pin _generate_clinvar_versions to a single version so clinvar_version == '01_2026'."""
        with patch(
            "mavedb.worker.jobs.external_services.clinvar._generate_clinvar_versions",
            return_value=[(2026, 1)],
        ):
            yield

    async def test_no_alleles_with_caids(
        self,
        mock_worker_ctx,
        session,
        with_populated_domain_data,
        with_refresh_clinvar_controls_job,
        sample_refresh_clinvar_controls_job_run,
    ):
        """No current alleles carry a CAID -> the job succeeds with nothing to do."""
        with patch(
            "mavedb.worker.jobs.external_services.clinvar.fetch_clinvar_variant_data",
            return_value=MOCK_CLINVAR_DATA,
        ):
            result = await refresh_clinvar_controls(
                mock_worker_ctx,
                sample_refresh_clinvar_controls_job_run.id,
                JobManager(session, mock_worker_ctx["redis"], sample_refresh_clinvar_controls_job_run.id),
            )

        assert isinstance(result, JobExecutionOutcome)
        assert result.status == JobStatus.SUCCEEDED
        assert session.scalars(select(ClinvarControl)).all() == []
        assert session.scalars(select(ClinvarAlleleLink)).all() == []
        assert session.scalars(select(AnnotationStatus)).all() == []

    async def test_fetch_failure_skips_version(
        self,
        mock_worker_ctx,
        session,
        with_refresh_clinvar_controls_job,
        sample_refresh_clinvar_controls_job_run,
        setup_sample_alleles_with_caid,
    ):
        """A version whose TSV fetch fails is logged and skipped, not propagated."""

        async def boom(*args, **kwargs):
            raise Exception("Network error")

        with (
            patch(
                "mavedb.worker.jobs.external_services.clinvar.get_associated_clinvar_allele_id",
                return_value="VCV000000123",
            ),
            patch(
                "mavedb.worker.jobs.external_services.clinvar.fetch_clinvar_variant_data",
                side_effect=boom,
            ),
        ):
            result = await refresh_clinvar_controls(
                mock_worker_ctx,
                sample_refresh_clinvar_controls_job_run.id,
                JobManager(session, mock_worker_ctx["redis"], sample_refresh_clinvar_controls_job_run.id),
            )

        assert result.status == JobStatus.SUCCEEDED
        assert result.data["versions_completed"] == 0
        assert session.scalars(select(ClinvarAlleleLink)).all() == []

    async def test_multi_variant_caid_skipped(
        self,
        mock_worker_ctx,
        session,
        with_refresh_clinvar_controls_job,
        sample_refresh_clinvar_controls_job_run,
        setup_sample_alleles_with_caid,
    ):
        """An allele whose CAID is a multi-variant identifier is skipped (ClinVar can't key on it)."""
        _, allele = setup_sample_alleles_with_caid
        allele.clingen_allele_id = "CA-MULTI-001,CA-MULTI-002"
        session.commit()

        with patch(
            "mavedb.worker.jobs.external_services.clinvar.fetch_clinvar_variant_data",
            return_value=MOCK_CLINVAR_DATA,
        ):
            result = await refresh_clinvar_controls(
                mock_worker_ctx,
                sample_refresh_clinvar_controls_job_run.id,
                JobManager(session, mock_worker_ctx["redis"], sample_refresh_clinvar_controls_job_run.id),
            )

        assert result.status == JobStatus.SUCCEEDED
        assert session.scalars(select(ClinvarAlleleLink)).all() == []

        # One allele-level status, not one per release: a cis-block CAID structurally can't key ClinVar — a
        # pipeline gap, not a statement about the source.
        event = session.scalars(select(AnnotationStatus)).one()
        assert event.annotation_type == AnnotationType.CLINVAR_ALLELE_ID
        assert event.release is None
        assert event.disposition == Disposition.NOT_APPLICABLE
        assert event.reason == EventReason.MULTI_VARIANT_CAID
        assert event.allele_id == allele.id and event.variant_id is None

    async def test_protein_level_allele_skipped(
        self,
        mock_worker_ctx,
        session,
        with_refresh_clinvar_controls_job,
        sample_refresh_clinvar_controls_job_run,
        setup_sample_alleles_with_caid,
    ):
        """A protein-level allele is never linked to ClinVar (a nucleotide-level DB): its clinical
        calls come from its g./c. siblings. Skipped as not-applicable before any resolution runs."""
        _, allele = setup_sample_alleles_with_caid
        allele.level = "protein"
        session.commit()

        with (
            patch(
                "mavedb.worker.jobs.external_services.clinvar.get_associated_clinvar_allele_id",
                return_value="VCV000000123",
            ) as resolve_spy,
            patch(
                "mavedb.worker.jobs.external_services.clinvar.fetch_clinvar_variant_data",
                return_value=MOCK_CLINVAR_DATA,
            ),
        ):
            result = await refresh_clinvar_controls(
                mock_worker_ctx,
                sample_refresh_clinvar_controls_job_run.id,
                JobManager(session, mock_worker_ctx["redis"], sample_refresh_clinvar_controls_job_run.id),
            )

        assert result.status == JobStatus.SUCCEEDED
        assert session.scalars(select(ClinvarAlleleLink)).all() == []
        assert session.scalars(select(ClinvarControl)).all() == []
        # Short-circuited before touching ClinGen — a protein allele can never resolve to a ClinVar id.
        resolve_spy.assert_not_awaited()

        # One allele-level not-applicable status: ClinVar is nucleotide-level, so a protein allele is a
        # structural gap (like a multi-variant CAID), not a statement about the source.
        event = session.scalars(select(AnnotationStatus)).one()
        assert event.annotation_type == AnnotationType.CLINVAR_ALLELE_ID
        assert event.release is None
        assert event.disposition == Disposition.NOT_APPLICABLE
        assert event.reason == EventReason.PROTEIN_LEVEL_ALLELE
        assert event.allele_id == allele.id and event.variant_id is None

    async def test_no_associated_clinvar_allele_id_skipped(
        self,
        mock_worker_ctx,
        session,
        with_refresh_clinvar_controls_job,
        sample_refresh_clinvar_controls_job_run,
        setup_sample_alleles_with_caid,
    ):
        """ClinGen returns no ClinVar allele id for the CAID -> absent/no_record event, no link."""
        _, allele = setup_sample_alleles_with_caid

        with (
            patch(
                "mavedb.worker.jobs.external_services.clinvar.get_associated_clinvar_allele_id",
                return_value=None,
            ),
            patch(
                "mavedb.worker.jobs.external_services.clinvar.fetch_clinvar_variant_data",
                return_value=MOCK_CLINVAR_DATA,
            ),
        ):
            result = await refresh_clinvar_controls(
                mock_worker_ctx,
                sample_refresh_clinvar_controls_job_run.id,
                JobManager(session, mock_worker_ctx["redis"], sample_refresh_clinvar_controls_job_run.id),
            )

        assert result.status == JobStatus.SUCCEEDED
        assert session.scalars(select(ClinvarAlleleLink)).all() == []
        # ClinGen had no ClinVar AlleleID for this CAID — an informative negative about the source, stored once
        # for the allele, not once per release.
        event = session.scalars(select(AnnotationStatus)).one()
        assert event.annotation_type == AnnotationType.CLINVAR_ALLELE_ID
        assert event.disposition == Disposition.ABSENT
        assert event.reason == EventReason.NO_RECORD
        assert event.allele_id == allele.id and event.variant_id is None

    async def test_clinvar_data_not_found_skipped(
        self,
        mock_worker_ctx,
        session,
        with_refresh_clinvar_controls_job,
        sample_refresh_clinvar_controls_job_run,
        setup_sample_alleles_with_caid,
    ):
        """The resolved ClinVar allele id is absent from the version's TSV -> absent/no_record, no link."""
        _, allele = setup_sample_alleles_with_caid

        with (
            patch(
                "mavedb.worker.jobs.external_services.clinvar.get_associated_clinvar_allele_id",
                return_value="VCV000000123",
            ),
            patch(
                "mavedb.worker.jobs.external_services.clinvar.fetch_clinvar_variant_data",
                return_value={"VCV000000999": {"GeneSymbol": "X", "ClinicalSignificance": "y", "ReviewStatus": "z"}},
            ),
        ):
            result = await refresh_clinvar_controls(
                mock_worker_ctx,
                sample_refresh_clinvar_controls_job_run.id,
                JobManager(session, mock_worker_ctx["redis"], sample_refresh_clinvar_controls_job_run.id),
            )

        assert result.status == JobStatus.SUCCEEDED
        assert session.scalars(select(ClinvarAlleleLink)).all() == []
        # The CAID resolved to a ClinVar AlleleID, but it's absent from this release's snapshot — a
        # genuine, version-scoped negative.
        [allele_id_status] = _statuses(session, AnnotationType.CLINVAR_ALLELE_ID)
        assert allele_id_status.disposition == Disposition.PRESENT
        event = _statuses(session, AnnotationType.CLINVAR_CONTROL)[0]
        assert event.release == "01_2026"
        assert event.disposition == Disposition.ABSENT
        assert event.reason == EventReason.NO_RECORD
        assert event.allele_id == allele.id and event.variant_id is None

    async def test_clingen_api_failure_fails_when_total(
        self,
        mock_worker_ctx,
        session,
        with_refresh_clinvar_controls_job,
        sample_refresh_clinvar_controls_job_run,
        setup_sample_alleles_with_caid,
    ):
        """A ClinGen API error with no successful links returns FAILED/DEPENDENCY_FAILURE."""
        _, allele = setup_sample_alleles_with_caid

        with (
            patch(
                "mavedb.worker.jobs.external_services.clinvar.get_associated_clinvar_allele_id",
                side_effect=requests.exceptions.RequestException("ClinGen API error"),
            ),
            patch(
                "mavedb.worker.jobs.external_services.clinvar.fetch_clinvar_variant_data",
                return_value=MOCK_CLINVAR_DATA,
            ),
        ):
            result = await refresh_clinvar_controls(
                mock_worker_ctx,
                sample_refresh_clinvar_controls_job_run.id,
                JobManager(session, mock_worker_ctx["redis"], sample_refresh_clinvar_controls_job_run.id),
            )

        assert result.status == JobStatus.FAILED
        assert result.failure_category == FailureCategory.DEPENDENCY_FAILURE
        event = session.scalars(select(AnnotationStatus)).one()
        assert event.annotation_type == AnnotationType.CLINVAR_ALLELE_ID
        assert event.disposition == Disposition.FAILED
        assert event.reason == EventReason.API_ERROR
        assert event.allele_id == allele.id and event.variant_id is None

    async def test_successful_link_new_control(
        self,
        mock_worker_ctx,
        session,
        with_refresh_clinvar_controls_job,
        sample_refresh_clinvar_controls_job_run,
        setup_sample_alleles_with_caid,
    ):
        """A resolved + present CAID creates a ClinvarControl, a live link, and a present/created event."""
        _, allele = setup_sample_alleles_with_caid

        with (
            patch(
                "mavedb.worker.jobs.external_services.clinvar.get_associated_clinvar_allele_id",
                return_value="VCV000000123",
            ),
            patch(
                "mavedb.worker.jobs.external_services.clinvar.fetch_clinvar_variant_data",
                return_value=MOCK_CLINVAR_DATA,
            ),
        ):
            result = await refresh_clinvar_controls(
                mock_worker_ctx,
                sample_refresh_clinvar_controls_job_run.id,
                JobManager(session, mock_worker_ctx["redis"], sample_refresh_clinvar_controls_job_run.id),
            )

        assert result.status == JobStatus.SUCCEEDED
        assert result.data["created_link_count"] == 1

        control = session.scalars(select(ClinvarControl)).one()
        assert control.db_identifier == "VCV000000123"
        assert control.db_version == "01_2026"
        assert control.clinical_significance == "benign"
        # AlleleID stays in db_identifier; the canonical VariationID is captured alongside it.
        assert control.clinvar_variation_id == "987654"

        links = session.scalars(
            select(ClinvarAlleleLink).where(ClinvarAlleleLink.allele_id == allele.id, ClinvarAlleleLink.current)
        ).all()
        assert len(links) == 1
        assert links[0].clinvar_control_id == control.id

        [allele_id_status] = _statuses(session, AnnotationType.CLINVAR_ALLELE_ID)
        assert allele_id_status.status_metadata["clinvar_allele_id"] == "VCV000000123"
        [event] = _statuses(session, AnnotationType.CLINVAR_CONTROL)
        assert event.disposition == Disposition.PRESENT
        assert event.reason == EventReason.CREATED
        assert event.release == "01_2026"
        assert event.allele_id == allele.id and event.variant_id is None

    async def test_links_and_annotates_full_allele_set(
        self,
        mock_worker_ctx,
        session,
        with_refresh_clinvar_controls_job,
        sample_refresh_clinvar_controls_job_run,
        setup_rt_derived_allele_with_caid,
    ):
        """ClinVar linkage covers the full allele set, not just authoritative links: the RT-derived
        allele carries the matching CAID and is linked. Events are now allele-keyed, so the RT-derived
        allele's present status is recorded directly — the limitation the per-variant bandaid had
        (dropping the RT-derived allele's status) is lifted. Each allele gets its own event: present for
        the linked RT allele, absent for the unmatched authoritative one.
        """
        _, authoritative_allele, rt_allele = setup_rt_derived_allele_with_caid
        rt_caid = rt_allele.clingen_allele_id

        async def resolve(caid):
            # Only the RT-derived allele's CAID resolves to a ClinVar id present in the TSV.
            return "VCV000000123" if caid == rt_caid else None

        with (
            patch(
                "mavedb.worker.jobs.external_services.clinvar.get_associated_clinvar_allele_id",
                side_effect=resolve,
            ),
            patch(
                "mavedb.worker.jobs.external_services.clinvar.fetch_clinvar_variant_data",
                return_value=MOCK_CLINVAR_DATA,
            ),
        ):
            result = await refresh_clinvar_controls(
                mock_worker_ctx,
                sample_refresh_clinvar_controls_job_run.id,
                JobManager(session, mock_worker_ctx["redis"], sample_refresh_clinvar_controls_job_run.id),
            )

        assert result.status == JobStatus.SUCCEEDED

        # The RT-derived allele IS linked — the core fix.
        rt_links = session.scalars(
            select(ClinvarAlleleLink).where(ClinvarAlleleLink.allele_id == rt_allele.id, ClinvarAlleleLink.current)
        ).all()
        assert len(rt_links) == 1
        # The authoritative allele's CAID had no ClinVar match, so it is not linked.
        assert (
            session.scalars(
                select(ClinvarAlleleLink).where(ClinvarAlleleLink.allele_id == authoritative_allele.id)
            ).all()
            == []
        )

        # Allele-keyed statuses (never per-variant): both alleles get an AlleleID status, present for the RT
        # allele and absent for the unmatched authoritative one. Only the RT allele, which has an AlleleID, is
        # evaluated against the release.
        assert all(e.variant_id is None for e in session.scalars(select(AnnotationStatus)))
        allele_id_statuses = {e.allele_id: e for e in _statuses(session, AnnotationType.CLINVAR_ALLELE_ID)}
        assert allele_id_statuses[rt_allele.id].disposition == Disposition.PRESENT
        assert allele_id_statuses[authoritative_allele.id].disposition == Disposition.ABSENT
        assert allele_id_statuses[authoritative_allele.id].reason == EventReason.NO_RECORD
        [control_status] = _statuses(session, AnnotationType.CLINVAR_CONTROL)
        assert control_status.allele_id == rt_allele.id
        assert (control_status.disposition, control_status.reason) == (Disposition.PRESENT, EventReason.CREATED)

    async def test_checkpoints_progress_within_the_allele_id_lookups(
        self,
        mock_worker_ctx,
        session,
        with_refresh_clinvar_controls_job,
        sample_refresh_clinvar_controls_job_run,
        setup_rt_derived_allele_with_caid,
    ):
        """Many uncached ClinGen lookups keep the stall reaper's heartbeat fresh."""
        manager = JobManager(session, mock_worker_ctx["redis"], sample_refresh_clinvar_controls_job_run.id)

        with (
            patch("mavedb.worker.jobs.external_services.clinvar.CLINVAR_PROGRESS_EVERY_ALLELES", 1),
            patch(
                "mavedb.worker.jobs.external_services.clinvar.get_associated_clinvar_allele_id",
                return_value=None,
            ),
            patch(
                "mavedb.worker.jobs.external_services.clinvar.fetch_clinvar_variant_data",
                return_value=MOCK_CLINVAR_DATA,
            ),
            patch.object(manager, "update_progress", wraps=manager.update_progress) as update_progress,
        ):
            result = await refresh_clinvar_controls(
                mock_worker_ctx, sample_refresh_clinvar_controls_job_run.id, manager
            )

        assert result.status == JobStatus.SUCCEEDED
        within_lookups = [call.args[2] for call in update_progress.call_args_list if "alleles." in call.args[2]]
        assert within_lookups == ["Looking up ClinVar allele IDs: 1/2 alleles."]
        progress = [call.args[0] for call in update_progress.call_args_list]
        assert progress == sorted(progress), "progress never goes backwards"

    async def test_refresh_clinvar_controls_clingen_lookups_hold_no_uncommitted_writes(
        self,
        mock_worker_ctx,
        session,
        with_refresh_clinvar_controls_job,
        sample_refresh_clinvar_controls_job_run,
        setup_rt_derived_allele_with_caid,
    ):
        """A lookup awaited while the job holds a row lock lets a sibling job block on it and freeze the worker."""
        write_xids_during_lookups = []

        async def resolve(caid):
            # Postgres assigns a transaction id at its first write, so one here means uncommitted writes.
            write_xids_during_lookups.append(session.execute(text("SELECT pg_current_xact_id_if_assigned()")).scalar())
            return "VCV000000123"

        with (
            patch(
                "mavedb.worker.jobs.external_services.clinvar.get_associated_clinvar_allele_id",
                side_effect=resolve,
            ),
            patch(
                "mavedb.worker.jobs.external_services.clinvar.fetch_clinvar_variant_data",
                return_value=MOCK_CLINVAR_DATA,
            ),
        ):
            result = await refresh_clinvar_controls(
                mock_worker_ctx,
                sample_refresh_clinvar_controls_job_run.id,
                JobManager(session, mock_worker_ctx["redis"], sample_refresh_clinvar_controls_job_run.id),
            )

        assert result.status == JobStatus.SUCCEEDED
        assert result.data["created_link_count"] == 2
        assert write_xids_during_lookups == [None, None]

    async def test_refresh_clinvar_controls_release_downloads_hold_no_uncommitted_writes(
        self,
        mock_worker_ctx,
        session,
        with_refresh_clinvar_controls_job,
        sample_refresh_clinvar_controls_job_run,
        setup_rt_derived_allele_with_caid,
    ):
        """The second release's download is awaited after the first release's writes, which must be committed by then."""
        write_xids_during_downloads = []

        async def download(month, year):
            write_xids_during_downloads.append(
                session.execute(text("SELECT pg_current_xact_id_if_assigned()")).scalar()
            )
            return MOCK_CLINVAR_DATA

        with (
            patch(
                "mavedb.worker.jobs.external_services.clinvar._generate_clinvar_versions",
                return_value=[(2025, 1), (2026, 1)],
            ),
            patch(
                "mavedb.worker.jobs.external_services.clinvar.get_associated_clinvar_allele_id",
                return_value="VCV000000123",
            ),
            patch(
                "mavedb.worker.jobs.external_services.clinvar.fetch_clinvar_variant_data",
                side_effect=download,
            ),
        ):
            result = await refresh_clinvar_controls(
                mock_worker_ctx,
                sample_refresh_clinvar_controls_job_run.id,
                JobManager(session, mock_worker_ctx["redis"], sample_refresh_clinvar_controls_job_run.id),
            )

        assert result.status == JobStatus.SUCCEEDED
        assert result.data["created_link_count"] == 4
        assert write_xids_during_downloads == [None, None]

    async def test_refresh_clinvar_controls_writes_controls_in_clinvar_id_order(
        self,
        mock_worker_ctx,
        session,
        with_refresh_clinvar_controls_job,
        sample_refresh_clinvar_controls_job_run,
        setup_rt_derived_allele_with_caid,
    ):
        """Jobs in separate worker processes deadlock if they lock shared controls in different orders."""
        _, first_allele, second_allele = setup_rt_derived_allele_with_caid
        clinvar_ids = {first_allele.clingen_allele_id: "200", second_allele.clingen_allele_id: "100"}

        with (
            patch(
                "mavedb.worker.jobs.external_services.clinvar.get_associated_clinvar_allele_id",
                side_effect=clinvar_ids.get,
            ),
            patch(
                "mavedb.worker.jobs.external_services.clinvar.fetch_clinvar_variant_data",
                return_value={clinvar_id: MOCK_CLINVAR_DATA["VCV000000123"] for clinvar_id in clinvar_ids.values()},
            ),
        ):
            result = await refresh_clinvar_controls(
                mock_worker_ctx,
                sample_refresh_clinvar_controls_job_run.id,
                JobManager(session, mock_worker_ctx["redis"], sample_refresh_clinvar_controls_job_run.id),
            )

        assert result.status == JobStatus.SUCCEEDED
        assert result.data["created_link_count"] == 2
        in_write_order = session.scalars(select(ClinvarControl.db_identifier).order_by(ClinvarControl.id)).all()
        assert in_write_order == ["100", "200"]

    async def test_refresh_clinvar_controls_locked_control_fails_with_retryable_lock_timeout(
        self,
        mock_worker_ctx,
        session,
        with_refresh_clinvar_controls_job,
        sample_refresh_clinvar_controls_job_run,
        setup_sample_alleles_with_caid,
    ):
        """A control row another process holds locked fails the job instead of freezing the worker."""
        job_run_id = sample_refresh_clinvar_controls_job_run.id
        control = ClinvarControl(
            db_name="ClinVar",
            db_identifier="VCV000000123",
            db_version="01_2026",
            gene_symbol="TEST",
            clinical_significance="benign",
            clinical_review_status="reviewed by expert panel",
        )
        session.add(control)
        session.commit()
        control_id = control.id
        session.commit()

        # In production the worker's login sets its lock timeout. The login applies it to new connections only, and so
        # does this stand-in, so drop the pooled one.
        engine = session.get_bind()

        @event.listens_for(engine, "connect")
        def _set_worker_lock_timeout(dbapi_connection, _connection_record):
            with dbapi_connection.cursor() as cursor:
                cursor.execute("SET lock_timeout = '1s'")
            dbapi_connection.commit()

        engine.dispose()

        with engine.connect() as other_process:
            # Without a lock timeout the job would wait forever. This ends the wait, so the test fails instead of hanging.
            other_process.execute(text("SET LOCAL idle_in_transaction_session_timeout = '10s'"))
            other_process.execute(select(ClinvarControl.id).where(ClinvarControl.id == control_id).with_for_update())

            with (
                patch(
                    "mavedb.worker.jobs.external_services.clinvar.get_associated_clinvar_allele_id",
                    return_value="VCV000000123",
                ),
                patch(
                    "mavedb.worker.jobs.external_services.clinvar.fetch_clinvar_variant_data",
                    return_value=MOCK_CLINVAR_DATA,
                ),
                pytest.raises(DatabaseBusy) as lock_timeout,
            ):
                await refresh_clinvar_controls(
                    mock_worker_ctx, job_run_id, JobManager(session, mock_worker_ctx["redis"], job_run_id)
                )

        session.rollback()
        assert classify_exception(lock_timeout.value) in RETRYABLE_FAILURE_CATEGORIES
        assert session.scalars(select(ClinvarAlleleLink)).all() == []

    async def test_idempotent_rerun_skips_and_does_not_duplicate(
        self,
        mock_worker_ctx,
        session,
        with_refresh_clinvar_controls_job,
        sample_refresh_clinvar_controls_job_run,
        setup_sample_alleles_with_caid,
    ):
        """A second run finds the AlleleID known and the release evaluated, so it looks nothing up, links
        nothing, and creates neither a duplicate control nor a duplicate link."""
        _, allele = setup_sample_alleles_with_caid

        with (
            patch(
                "mavedb.worker.jobs.external_services.clinvar.get_associated_clinvar_allele_id",
                return_value="VCV000000123",
            ) as resolve_spy,
            patch(
                "mavedb.worker.jobs.external_services.clinvar.fetch_clinvar_variant_data",
                return_value=MOCK_CLINVAR_DATA,
            ),
        ):
            first = await refresh_clinvar_controls(
                mock_worker_ctx,
                sample_refresh_clinvar_controls_job_run.id,
                JobManager(session, mock_worker_ctx["redis"], sample_refresh_clinvar_controls_job_run.id),
            )
            session.commit()
            assert resolve_spy.await_count == 1

            second = await refresh_clinvar_controls(
                mock_worker_ctx,
                sample_refresh_clinvar_controls_job_run.id,
                JobManager(session, mock_worker_ctx["redis"], sample_refresh_clinvar_controls_job_run.id),
            )
            # Second run skipped the lookup: a present AlleleID is stable.
            assert resolve_spy.await_count == 1

        assert first.data["created_link_count"] == 1
        assert second.data["already_evaluated_count"] == 1
        assert second.data["created_link_count"] == 0

        # One control, one live link — no churn.
        assert len(session.scalars(select(ClinvarControl)).all()) == 1
        links = session.scalars(select(ClinvarAlleleLink).where(ClinvarAlleleLink.allele_id == allele.id)).all()
        assert len(links) == 1
        assert links[0].valid_to is None

        # The first run wrote the AlleleID and the release; the second changed neither.
        statuses = session.scalars(
            select(AnnotationStatus).where(AnnotationStatus.allele_id == allele.id).order_by(AnnotationStatus.id)
        ).all()
        assert [(st.annotation_type, st.disposition, st.reason, st.current) for st in statuses] == [
            (AnnotationType.CLINVAR_ALLELE_ID, Disposition.PRESENT, EventReason.CREATED, True),
            (AnnotationType.CLINVAR_CONTROL, Disposition.PRESENT, EventReason.CREATED, True),
        ]

    async def test_allele_that_gains_an_allele_id_is_evaluated_against_every_release(
        self,
        mock_worker_ctx,
        session,
        with_refresh_clinvar_controls_job,
        sample_refresh_clinvar_controls_job_run,
        setup_sample_alleles_with_caid,
    ):
        """An AlleleID absent on one run is looked up again on the next. Once ClinGen links it, every release is
        evaluated on that run: absent from the releases before it appeared, present from then on."""
        _, allele = setup_sample_alleles_with_caid
        releases = {"02_2015": {}, "01_2026": MOCK_CLINVAR_DATA}

        async def release_data(month, year):
            return releases[f"{month:02d}_{year}"]

        def run():
            return refresh_clinvar_controls(
                mock_worker_ctx,
                sample_refresh_clinvar_controls_job_run.id,
                JobManager(session, mock_worker_ctx["redis"], sample_refresh_clinvar_controls_job_run.id),
            )

        with (
            patch(
                "mavedb.worker.jobs.external_services.clinvar._generate_clinvar_versions",
                return_value=[(2015, 2), (2026, 1)],
            ),
            patch(
                "mavedb.worker.jobs.external_services.clinvar.get_associated_clinvar_allele_id",
                side_effect=["", "VCV000000123"],
            ),
            patch(
                "mavedb.worker.jobs.external_services.clinvar.fetch_clinvar_variant_data",
                side_effect=release_data,
            ) as fetch_spy,
        ):
            await run()
            session.commit()
            assert fetch_spy.await_count == 0  # no AlleleID, so no release to evaluate
            await run()

        [allele_id_status] = [s for s in _statuses(session, AnnotationType.CLINVAR_ALLELE_ID) if s.current]
        assert allele_id_status.disposition == Disposition.PRESENT
        controls = {s.release: s.disposition for s in _statuses(session, AnnotationType.CLINVAR_CONTROL)}
        assert controls == {"02_2015": Disposition.ABSENT, "01_2026": Disposition.PRESENT}
        assert all(s.allele_id == allele.id for s in session.scalars(select(AnnotationStatus)))

    async def test_only_releases_not_yet_evaluated_are_fetched(
        self,
        mock_worker_ctx,
        session,
        with_refresh_clinvar_controls_job,
        sample_refresh_clinvar_controls_job_run,
        setup_sample_alleles_with_caid,
    ):
        """Archival releases don't change: a release evaluated for every allele is neither fetched nor written
        again, so a later run only evaluates a release it hasn't seen."""

        def run():
            return refresh_clinvar_controls(
                mock_worker_ctx,
                sample_refresh_clinvar_controls_job_run.id,
                JobManager(session, mock_worker_ctx["redis"], sample_refresh_clinvar_controls_job_run.id),
            )

        with (
            patch(
                "mavedb.worker.jobs.external_services.clinvar.get_associated_clinvar_allele_id",
                return_value="VCV000000123",
            ),
            patch(
                "mavedb.worker.jobs.external_services.clinvar.fetch_clinvar_variant_data",
                return_value=MOCK_CLINVAR_DATA,
            ) as fetch_spy,
        ):
            with patch(
                "mavedb.worker.jobs.external_services.clinvar._generate_clinvar_versions",
                return_value=[(2025, 1)],
            ):
                await run()
            session.commit()

            with patch(
                "mavedb.worker.jobs.external_services.clinvar._generate_clinvar_versions",
                return_value=[(2025, 1), (2026, 1)],
            ):
                second = await run()

        assert [call.args for call in fetch_spy.await_args_list] == [(1, 2025), (1, 2026)]
        assert second.data["already_evaluated_count"] == 1
        assert sorted(s.release for s in _statuses(session, AnnotationType.CLINVAR_CONTROL)) == ["01_2025", "01_2026"]

    @pytest.mark.parametrize(
        "release_data, live_controls",
        [
            (
                {
                    **MOCK_CLINVAR_DATA,
                    "VCV000000999": {
                        "GeneSymbol": "B",
                        "ClinicalSignificance": "pathogenic",
                        "ReviewStatus": "ok",
                        "VariationID": "222",
                    },
                },
                ["VCV000000999"],
            ),
            (MOCK_CLINVAR_DATA, []),
        ],
        ids=["new-allele-id-in-release", "new-allele-id-not-in-release"],
    )
    async def test_forced_run_with_a_changed_allele_id_relinks_through_it(
        self,
        mock_worker_ctx,
        session,
        with_refresh_clinvar_controls_job,
        sample_refresh_clinvar_controls_job_run,
        setup_sample_alleles_with_caid,
        release_data,
        live_controls,
    ):
        """A forced run whose lookup returns a different AlleleID records it as corrected, retires the links made
        through the old one, and evaluates the release again through the new one."""
        _, allele = setup_sample_alleles_with_caid

        def run():
            return refresh_clinvar_controls(
                mock_worker_ctx,
                sample_refresh_clinvar_controls_job_run.id,
                JobManager(session, mock_worker_ctx["redis"], sample_refresh_clinvar_controls_job_run.id),
            )

        with (
            patch(
                "mavedb.worker.jobs.external_services.clinvar.get_associated_clinvar_allele_id",
                side_effect=["VCV000000123", "VCV000000999"],
            ),
            patch(
                "mavedb.worker.jobs.external_services.clinvar.fetch_clinvar_variant_data",
                side_effect=[MOCK_CLINVAR_DATA, release_data],
            ),
        ):
            await run()
            sample_refresh_clinvar_controls_job_run.job_params = {
                **sample_refresh_clinvar_controls_job_run.job_params,
                "force": True,
            }
            session.commit()
            await run()

        [allele_id_status] = [s for s in _statuses(session, AnnotationType.CLINVAR_ALLELE_ID) if s.current]
        assert allele_id_status.reason == EventReason.CORRECTED
        assert allele_id_status.status_metadata["clinvar_allele_id"] == "VCV000000999"

        live = session.scalars(
            select(ClinvarControl.db_identifier)
            .join(ClinvarAlleleLink, ClinvarAlleleLink.clinvar_control_id == ClinvarControl.id)
            .where(ClinvarAlleleLink.allele_id == allele.id, ClinvarAlleleLink.current)
        ).all()
        assert live == live_controls

        [release_status] = [s for s in _statuses(session, AnnotationType.CLINVAR_CONTROL) if s.current]
        assert release_status.disposition == (Disposition.PRESENT if live_controls else Disposition.ABSENT)

    async def test_refresh_clinvar_controls_allele_id_changed_back_relinks_through_it(
        self,
        mock_worker_ctx,
        session,
        with_refresh_clinvar_controls_job,
        sample_refresh_clinvar_controls_job_run,
        setup_sample_alleles_with_caid,
    ):
        """An AlleleID that goes A, then B (in no release), then back to A is a correction too: the release absent
        under B is evaluated again under A and linked."""
        _, allele = setup_sample_alleles_with_caid

        def run(force):
            sample_refresh_clinvar_controls_job_run.job_params = {
                **sample_refresh_clinvar_controls_job_run.job_params,
                "force": force,
            }
            session.commit()
            return refresh_clinvar_controls(
                mock_worker_ctx,
                sample_refresh_clinvar_controls_job_run.id,
                JobManager(session, mock_worker_ctx["redis"], sample_refresh_clinvar_controls_job_run.id),
            )

        with (
            patch(
                "mavedb.worker.jobs.external_services.clinvar.get_associated_clinvar_allele_id",
                side_effect=["VCV000000123", "VCV000000999", "VCV000000123"],
            ),
            patch(
                "mavedb.worker.jobs.external_services.clinvar.fetch_clinvar_variant_data",
                return_value=MOCK_CLINVAR_DATA,
            ),
        ):
            await run(force=False)
            await run(force=True)
            outcome = await run(force=False)

        assert outcome.status == JobStatus.SUCCEEDED
        [allele_id_status] = [s for s in _statuses(session, AnnotationType.CLINVAR_ALLELE_ID) if s.current]
        assert allele_id_status.reason == EventReason.CORRECTED
        assert allele_id_status.status_metadata["clinvar_allele_id"] == "VCV000000123"
        [release_status] = [s for s in _statuses(session, AnnotationType.CLINVAR_CONTROL) if s.current]
        assert release_status.disposition == Disposition.PRESENT
        live = session.scalars(
            select(ClinvarControl.db_identifier)
            .join(ClinvarAlleleLink, ClinvarAlleleLink.clinvar_control_id == ClinvarControl.id)
            .where(ClinvarAlleleLink.allele_id == allele.id, ClinvarAlleleLink.current)
        ).all()
        assert live == ["VCV000000123"]

    async def test_refresh_clinvar_controls_stale_link_from_unfetched_release_is_relinked(
        self,
        mock_worker_ctx,
        session,
        with_refresh_clinvar_controls_job,
        sample_refresh_clinvar_controls_job_run,
        setup_sample_alleles_with_caid,
    ):
        """A correction whose run can't fetch one release leaves that release's link through the old AlleleID. The
        next run finds links through two AlleleIDs, keeps the stored one, and relinks the stale release."""
        _, allele = setup_sample_alleles_with_caid
        both = {**MOCK_CLINVAR_DATA, "VCV000000999": MOCK_CLINVAR_DATA["VCV000000123"]}
        fetches = iter([both, both, requests.exceptions.ConnectionError(), both, both, both])

        async def release_data(month, year):
            result = next(fetches)
            if isinstance(result, Exception):
                raise result
            return result

        def run(force):
            sample_refresh_clinvar_controls_job_run.job_params = {
                **sample_refresh_clinvar_controls_job_run.job_params,
                "force": force,
            }
            session.commit()
            return refresh_clinvar_controls(
                mock_worker_ctx,
                sample_refresh_clinvar_controls_job_run.id,
                JobManager(session, mock_worker_ctx["redis"], sample_refresh_clinvar_controls_job_run.id),
            )

        with (
            patch(
                "mavedb.worker.jobs.external_services.clinvar._generate_clinvar_versions",
                return_value=[(2015, 2), (2026, 1)],
            ),
            patch(
                "mavedb.worker.jobs.external_services.clinvar.get_associated_clinvar_allele_id",
                side_effect=["VCV000000123", "VCV000000999"],
            ) as lookup_spy,
            patch(
                "mavedb.worker.jobs.external_services.clinvar.fetch_clinvar_variant_data",
                side_effect=release_data,
            ),
        ):
            await run(force=False)
            await run(force=True)
            outcome = await run(force=False)

        assert outcome.status == JobStatus.SUCCEEDED
        assert lookup_spy.call_count == 2  # the third run takes the stored AlleleID, not a lookup
        live = session.scalars(
            select(ClinvarControl.db_identifier)
            .join(ClinvarAlleleLink, ClinvarAlleleLink.clinvar_control_id == ClinvarControl.id)
            .where(ClinvarAlleleLink.allele_id == allele.id, ClinvarAlleleLink.current)
        ).all()
        assert live == ["VCV000000999", "VCV000000999"]  # one per release

    async def test_release_reresolution_supersedes_newest_wins(
        self,
        mock_worker_ctx,
        session,
        with_refresh_clinvar_controls_job,
        sample_refresh_clinvar_controls_job_run,
        setup_sample_alleles_with_caid,
    ):
        """Defensive guard: if an allele re-resolves to a *different* control within the same release
        (should never happen — archival data is immutable), the old live link is superseded
        newest-wins, leaving exactly one live link per (allele, version)."""
        variant, allele = setup_sample_alleles_with_caid
        sample_refresh_clinvar_controls_job_run.job_params = {
            **sample_refresh_clinvar_controls_job_run.job_params,
            "force": True,
        }
        session.commit()

        tsv = {
            "VCV000000123": {
                "GeneSymbol": "A",
                "ClinicalSignificance": "benign",
                "ReviewStatus": "ok",
                "VariationID": "111",
            },
            "VCV000000999": {
                "GeneSymbol": "B",
                "ClinicalSignificance": "pathogenic",
                "ReviewStatus": "ok",
                "VariationID": "222",
            },
        }

        with (
            patch(
                "mavedb.worker.jobs.external_services.clinvar.get_associated_clinvar_allele_id",
                side_effect=["VCV000000123", "VCV000000999"],
            ),
            patch(
                "mavedb.worker.jobs.external_services.clinvar.fetch_clinvar_variant_data",
                return_value=tsv,
            ),
        ):
            await refresh_clinvar_controls(
                mock_worker_ctx,
                sample_refresh_clinvar_controls_job_run.id,
                JobManager(session, mock_worker_ctx["redis"], sample_refresh_clinvar_controls_job_run.id),
            )
            session.commit()
            await refresh_clinvar_controls(
                mock_worker_ctx,
                sample_refresh_clinvar_controls_job_run.id,
                JobManager(session, mock_worker_ctx["redis"], sample_refresh_clinvar_controls_job_run.id),
            )

        control_a = session.scalars(select(ClinvarControl).where(ClinvarControl.db_identifier == "VCV000000123")).one()
        control_b = session.scalars(select(ClinvarControl).where(ClinvarControl.db_identifier == "VCV000000999")).one()

        all_links = session.scalars(select(ClinvarAlleleLink).where(ClinvarAlleleLink.allele_id == allele.id)).all()
        live_links = [link for link in all_links if link.valid_to is None]

        # Exactly one live link per (allele, version) — the new control — and the old one is retired.
        assert len(live_links) == 1
        assert live_links[0].clinvar_control_id == control_b.id
        retired = [link for link in all_links if link.clinvar_control_id == control_a.id]
        assert len(retired) == 1
        assert retired[0].valid_to is not None
        # Gap-free handoff: the retired link's valid_to equals the successor's valid_from.
        assert retired[0].valid_to == live_links[0].valid_from
        # Stamped from the DB clock (func.now()), so the boundary is timezone-aware and comparable to
        # every other func.now()-stamped valid-time row — a regression to a naive datetime.now() would
        # land here as a tz-naive value.
        assert live_links[0].valid_from.tzinfo is not None
        assert retired[0].valid_to.tzinfo is not None

    async def test_force_reresolves_without_duplicating_link(
        self,
        mock_worker_ctx,
        session,
        with_refresh_clinvar_controls_job,
        sample_refresh_clinvar_controls_job_run,
        setup_sample_alleles_with_caid,
    ):
        """force bypasses the version-keyed skip and re-resolves, but the get-or-create link write
        does not duplicate an existing live link."""
        variant, allele = setup_sample_alleles_with_caid
        sample_refresh_clinvar_controls_job_run.job_params = {
            **sample_refresh_clinvar_controls_job_run.job_params,
            "force": True,
        }
        session.commit()

        with (
            patch(
                "mavedb.worker.jobs.external_services.clinvar.get_associated_clinvar_allele_id",
                return_value="VCV000000123",
            ) as resolve_spy,
            patch(
                "mavedb.worker.jobs.external_services.clinvar.fetch_clinvar_variant_data",
                return_value=MOCK_CLINVAR_DATA,
            ),
        ):
            await refresh_clinvar_controls(
                mock_worker_ctx,
                sample_refresh_clinvar_controls_job_run.id,
                JobManager(session, mock_worker_ctx["redis"], sample_refresh_clinvar_controls_job_run.id),
            )
            session.commit()
            second = await refresh_clinvar_controls(
                mock_worker_ctx,
                sample_refresh_clinvar_controls_job_run.id,
                JobManager(session, mock_worker_ctx["redis"], sample_refresh_clinvar_controls_job_run.id),
            )

        # force re-resolved on the second run despite an existing link.
        assert resolve_spy.await_count == 2
        assert second.data["preexisting_link_count"] == 1
        assert second.data["created_link_count"] == 0
        links = session.scalars(select(ClinvarAlleleLink).where(ClinvarAlleleLink.allele_id == allele.id)).all()
        assert len(links) == 1
        assert links[0].valid_to is None


@pytest.mark.integration
@pytest.mark.asyncio
class TestRefreshClinvarControlsArqContext:
    """End-to-end tests for refresh_clinvar_controls within an ARQ worker context."""

    @pytest.fixture(autouse=True)
    def _mock_clinvar_versions(self):
        with patch(
            "mavedb.worker.jobs.external_services.clinvar._generate_clinvar_versions",
            return_value=[(2026, 1)],
        ):
            yield

    async def test_arq_context_successful_link(
        self,
        arq_redis,
        arq_worker,
        session,
        with_populated_domain_data,
        with_refresh_clinvar_controls_job,
        sample_refresh_clinvar_controls_job_run,
        setup_sample_alleles_with_caid,
    ):
        """The job links an allele and records a present event under an ARQ worker."""
        with (
            patch(
                "mavedb.worker.jobs.external_services.clinvar.get_associated_clinvar_allele_id",
                return_value="VCV000000123",
            ),
            patch(
                "mavedb.worker.jobs.external_services.clinvar.fetch_clinvar_variant_data",
                return_value=MOCK_CLINVAR_DATA,
            ),
        ):
            await arq_redis.enqueue_job("refresh_clinvar_controls", sample_refresh_clinvar_controls_job_run.id)
            await arq_worker.async_run()
            await arq_worker.run_check()

        assert len(session.scalars(select(ClinvarControl)).all()) >= 1
        assert len(session.scalars(select(ClinvarAlleleLink).where(ClinvarAlleleLink.current)).all()) == 1

        assert len(_statuses(session, AnnotationType.CLINVAR_ALLELE_ID)) == 1
        events = _statuses(session, AnnotationType.CLINVAR_CONTROL)
        assert len(events) == 1
        assert events[0].disposition == Disposition.PRESENT
        assert events[0].allele_id is not None and events[0].variant_id is None

        session.refresh(sample_refresh_clinvar_controls_job_run)
        assert sample_refresh_clinvar_controls_job_run.status == JobStatus.SUCCEEDED

    async def test_arq_context_exception_handling(
        self,
        arq_redis,
        arq_worker,
        session,
        with_populated_domain_data,
        with_refresh_clinvar_controls_job,
        sample_refresh_clinvar_controls_job_run,
        setup_sample_alleles_with_caid,
    ):
        """An unexpected error during resolution is caught by the decorators and the job errors."""
        with (
            patch(
                "mavedb.worker.jobs.external_services.clinvar.get_associated_clinvar_allele_id",
                side_effect=ValueError("Unexpected error"),
            ),
            patch(
                "mavedb.worker.jobs.external_services.clinvar.fetch_clinvar_variant_data",
                return_value=MOCK_CLINVAR_DATA,
            ),
            patch("mavedb.worker.lib.decorators.job_management.send_slack_job_error") as mock_slack,
        ):
            await arq_redis.enqueue_job("refresh_clinvar_controls", sample_refresh_clinvar_controls_job_run.id)
            await arq_worker.async_run()
            await arq_worker.run_check()

        mock_slack.assert_called_once()
        assert session.scalars(select(ClinvarAlleleLink)).all() == []
        assert session.scalars(select(AnnotationStatus)).all() == []

        session.refresh(sample_refresh_clinvar_controls_job_run)
        assert sample_refresh_clinvar_controls_job_run.status == JobStatus.ERRORED

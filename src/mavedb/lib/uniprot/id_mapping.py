import logging
import time
from enum import Enum
from typing import Any, Dict, List, Optional

from requests.adapters import HTTPAdapter, Retry

from mavedb.lib.http import TimeoutSession
from mavedb.lib.logging.context import (
    append_to_logging_context,
    increment_logging_context,
    logging_context,
    save_to_logging_context,
)
from mavedb.lib.types import uniprot
from mavedb.lib.uniprot.constants import SWISS_PROT_ENTRY_TYPE, UNIPROT_ID_MAPPING_API_URL

logger = logging.getLogger(__name__)

PENDING_JOB_STATUSES = ("NEW", "RUNNING")


class IdMappingJobState(str, Enum):
    """Where a UniProt ID mapping job stands, and so what its caller should do next."""

    FINISHED = "finished"
    """The results can be fetched. They may still say that UniProt has no match for an ID."""

    PENDING = "pending"
    """UniProt is still working on the job."""

    FAILED = "failed"
    """The job errored or was purged. Submitting the same request again reruns it, under the same job ID."""

    EMPTY = "empty"
    """The job finished but accounts for none of its IDs, neither as mapped nor as failed.

    This is a fault at UniProt, not a genuine no-match, which lists the ID under ``failedIds``. UniProt keeps
    answering the same request with the same empty job, so only a different request maps the IDs.
    """


class UniProtIDMappingAPI:
    """
    A class to interact with the UniProt REST API for ID mapping.

    Every method blocks, on HTTP calls and on the wait between status polls, so an async caller runs
    them in an executor.

    See: https://www.uniprot.org/help/id_mapping_prog
    """

    API_URL = UNIPROT_ID_MAPPING_API_URL
    polling_interval: int
    polling_tries: int

    def __init__(self, polling_interval: int = 15, polling_tries: int = 5):
        self.polling_interval = polling_interval
        self.polling_tries = polling_tries

        retries = Retry(total=5, backoff_factor=0.25, status_forcelist=[500, 502, 503, 504])
        self.session = TimeoutSession()
        self.session.mount("https://", HTTPAdapter(max_retries=retries))

    def submit_id_mapping(self, from_db: str, to_db: str, ids: List[str]) -> Optional[str]:
        """
        Submits a request to map identifiers from one database to another using the UniProt ID mapping API.

        Args:
            from_db (str): The source database from which the identifiers originate.
            to_db (str): The target database to which the identifiers should be mapped.
            ids (List[str]): A list of identifiers to be mapped.

        Returns:
            str: The job ID assigned by the UniProt API for tracking the mapping request.

        Raises:
            requests.HTTPError: If the API request fails or returns an error status code.
        """
        if not ids:
            logger.warning(msg="No IDs provided for UniProt ID mapping. Skipped submission.", extra=logging_context())
            return None

        # A job submits one mapping per target gene, so each submission is appended.
        append_to_logging_context("uniprot_submissions", {"from_db": from_db, "to_db": to_db, "ids": ids})
        logger.debug(msg=f"Submitting Uniprot ID mapping for {len(ids)} IDs.", extra=logging_context())

        resp = self.session.post(
            f"{self.API_URL}/idmapping/run",
            data={"from": from_db, "to": to_db, "ids": ",".join(ids)},
        )
        resp.raise_for_status()

        if "jobId" not in resp.json():
            logger.error(msg=f"Response from UniProt does not contain jobId: {resp.json()}", extra=logging_context())
            return None

        logger.debug(msg="Submitted new Uniprot ID mapping job.", extra=logging_context())
        return resp.json()["jobId"]

    def check_id_mapping_results_ready(self, job_id: str) -> IdMappingJobState:
        """
        Checks the state of the ID mapping job with the given job_id, waiting for it while it is pending.

        This method polls the UniProt API for the status of the specified job, waiting a set interval between polls
        and giving up after a maximum number of tries.

        Args:
            job_id (str): The identifier of the ID mapping job to check.

        Returns:
            IdMappingJobState: The job's state. PENDING means it was still running at the last try.

        Raises:
            requests.HTTPError: If UniProt returns an error that does not describe the job's own state.
        """
        save_to_logging_context({"polling_interval": self.polling_interval, "max_polling_attempts": self.polling_tries})
        # A job polls one mapping per target gene; the one being polled is what a failure needs.
        save_to_logging_context({"uniprot_job_id": job_id}, overwrite=True)
        logger.debug(msg="Checking status of UniProt ID mapping job.", extra=logging_context())

        for attempt in range(self.polling_tries):
            save_to_logging_context({"polling_attempt": attempt + 1}, overwrite=True)
            logger.debug(msg="Polling status for Uniprot mapping job.", extra=logging_context())

            state = self._get_job_state(job_id)
            if state is not IdMappingJobState.PENDING:
                logger.info(msg=f"UniProt ID mapping job {job_id} is {state.value}.", extra=logging_context())
                return state

            logger.info(
                msg="UniProt ID mapping job has not finished. Retrying after polling interval.",
                extra=logging_context(),
            )
            time.sleep(self.polling_interval)

        logger.warning(
            msg="UniProt ID mapping job did not finish within the allowed attempts.", extra=logging_context()
        )
        return IdMappingJobState.PENDING

    def _get_job_state(self, job_id: str) -> IdMappingJobState:
        resp = self.session.get(f"{self.API_URL}/idmapping/status/{job_id}")
        # UniProt purges failed jobs after a while.
        if resp.status_code == 404:
            save_to_logging_context({"uniprot_job_status": "NOT_FOUND"}, overwrite=True)
            return IdMappingJobState.FAILED

        try:
            status_response = resp.json()
        except ValueError:
            resp.raise_for_status()
            raise

        # UniProt reports a failed job as a 400 whose body holds the job's status, so read the body before raising.
        if "jobStatus" in status_response:
            job_status = status_response["jobStatus"]
            save_to_logging_context({"uniprot_job_status": job_status}, overwrite=True)

            if job_status == "FINISHED":
                return IdMappingJobState.FINISHED
            if job_status in PENDING_JOB_STATUSES:
                return IdMappingJobState.PENDING
            return IdMappingJobState.FAILED

        resp.raise_for_status()

        # A finished job's status redirects to its results, which carry no jobStatus.
        if status_response.get("results") or status_response.get("failedIds"):
            return IdMappingJobState.FINISHED

        save_to_logging_context({"uniprot_job_status": "EMPTY"}, overwrite=True)
        return IdMappingJobState.EMPTY

    def get_id_mapping_results(self, job_id: str) -> Dict[str, Any]:
        """
        Retrieve the results of a UniProt ID mapping job.

        Given a job ID, this method queries the UniProt API for the status and results of an ID mapping job.
        It first fetches the job details to obtain a redirect URL, then retrieves the mapping results from that URL.

        Args:
            job_id (str): The unique identifier for the UniProt ID mapping job.

        Returns:
            Dict[str, Any]: The JSON response containing the mapping results.

        Raises:
            requests.HTTPError: If any of the HTTP requests fail.
            KeyError: If the expected 'redirectURL' key is missing in the response.
        """
        save_to_logging_context({"uniprot_job_id": job_id}, overwrite=True)
        logger.debug(msg=f"Fetching results for UniProt ID mapping job {job_id}.", extra=logging_context())

        result_response = self.session.get(f"{self.API_URL}/idmapping/details/{job_id}")
        result_response.raise_for_status()

        redirect_url = result_response.json()["redirectURL"]
        save_to_logging_context({"uniprot_redirect_url": redirect_url}, overwrite=True)
        logger.debug(msg=f"Redirect URL for UniProt ID mapping job: {redirect_url}", extra=logging_context())

        results_resp = self.session.get(redirect_url)
        results_resp.raise_for_status()
        return results_resp.json()

    @staticmethod
    def extract_uniprot_id_from_results(
        results: Dict[str, Any], prefer_swiss_prot: bool = True
    ) -> uniprot.MappingEntries:
        """
        Extracts UniProt ID mappings from a results dictionary. Retains only mappings with a 5/5 annotation score from

        Args:
            results (Dict[str, Any]): A dictionary containing a "results" key, which is a list of mapping result dictionaries. Each mapping result should contain a "from" key (source ID) and a "to" key (a dictionary with a "primaryAccession" key for the UniProt ID).

        Returns:
            list[dict[str, str]]: A list of dictionaries, each mapping a source ID to its corresponding UniProt primary accession ID.
        """
        uniprot_mappings: uniprot.MappingEntries = []
        swiss_prot_mappings: uniprot.MappingEntries = []
        uniprot_results = results.get("results", [])

        save_to_logging_context({"prefer_swiss_prot": prefer_swiss_prot})
        increment_logging_context("total_uniprot_results", len(uniprot_results))
        logger.debug(msg="Extracting UniProt ID mappings from results.", extra=logging_context())

        for r in uniprot_results:
            from_id = r.get("from")
            to_id = r.get("to", {}).get("primaryAccession")
            entry_type = r.get("to", {}).get("entryType")

            if from_id and to_id:
                uniprot_mappings.append({from_id: {"uniprot_id": to_id, "entry_type": entry_type}})
            else:
                append_to_logging_context("skipped_uniprot_mapping_results", r)
                logger.warning(
                    msg="Skipping mapping for result due to missing 'from' or 'to' ID.", extra=logging_context()
                )

        increment_logging_context("total_uniprot_mappings", len(uniprot_mappings))

        if prefer_swiss_prot:
            swiss_prot_mappings = [
                mapping
                for mapping in uniprot_mappings
                if mapping[next(iter(mapping))]["entry_type"] == SWISS_PROT_ENTRY_TYPE
            ]

            increment_logging_context("total_swiss_prot_mappings", len(swiss_prot_mappings))
            logger.debug(
                msg="Swiss-Prot mappings were preferred. Done extracting Swiss-Prot mappings.", extra=logging_context()
            )

        if prefer_swiss_prot and not swiss_prot_mappings and uniprot_mappings:
            logger.warning(
                msg="No Swiss-Prot mappings found when Swiss-Prot was preferred, falling back to all UniProt mappings.",
                extra=logging_context(),
            )
            return uniprot_mappings
        elif not prefer_swiss_prot:
            logger.debug(
                msg="Swiss-Prot preference is disabled. Returning all UniProt mappings.", extra=logging_context()
            )
            return uniprot_mappings

        logger.debug(msg="Returning Swiss-Prot mappings.", extra=logging_context())
        return swiss_prot_mappings

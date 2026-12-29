import os
from pathlib import Path

from urllib3.util.retry import Retry

TSV_VARIANT_ARCHIVE_BASE_URL = "https://ftp.ncbi.nlm.nih.gov/pub/clinvar/tab_delimited/archive"
CLINVAR_VARIATION_URL = "https://www.ncbi.nlm.nih.gov/clinvar/variation"
"""ClinVar web page for a variation, addressed as ``{CLINVAR_VARIATION_URL}/{variation_id}/``."""

NCBI_REQUEST_HEADERS = {
    "User-Agent": "MaveDB/1.0 (https://mavedb.org)",
}
"""NCBI's FTP servers aggressively throttle requests with non-descriptive User-Agent headers, returning 503.
MaveDB sets a custom User-Agent to identify itself and avoid unnecessary throttling when fetching ClinVar data.
"""

CLINVAR_CACHE_DIR = Path(os.getenv("CLINVAR_CACHE_DIR", Path.home() / ".cache" / "mavedb" / "clinvar"))
"""File-based cache directory for ClinVar TSV files. These files are large (5-50+ MB) so we store them on disk instead of Redis. By default, this is set to a user-specific cache directory under the home directory, but it can be overridden by setting the CLINVAR_CACHE_DIR environment variable.
"""

NCBI_RETRY_STRATEGY = Retry(
    total=3,
    backoff_factor=1,
    status_forcelist=[429, 500, 502, 503, 504],
)
"""Retries protect against transient NCBI failures (brief 500s, connection resets).
Now that ClinVar versions are fetched sequentially (not concurrently), aggressive
backoff for throttling is unnecessary — a modest retry with short backoff suffices.
"""

NCBI_HTTP_TIMEOUT = (
    float(os.getenv("NCBI_CONNECT_TIMEOUT", "10")),
    float(os.getenv("NCBI_READ_TIMEOUT", "120")),
)
"""(connect, read) timeout for ClinVar TSV downloads. On a streamed response the read timeout bounds the gap between
chunks, not the whole download, so large files still finish. It is longer than ``DEFAULT_HTTP_TIMEOUT``
(``lib/http.py``) because ``NCBI_RETRY_STRATEGY`` doesn't retry a stall partway through the body: one long gap loses
the whole version. With no timeout, a stalled NCBI connection holds a worker slot and the version's file lock
indefinitely; cancelling the job does not stop the executor thread waiting on the socket.
"""

CLINVAR_LOCK_TIMEOUT_SECONDS = float(os.getenv("CLINVAR_LOCK_TIMEOUT_SECONDS", "900"))
"""Longest a job waits for another worker to finish downloading and parsing the same ClinVar version. Kept well
under ``PROGRESS_STALL_MINUTES`` (``worker/jobs/system/cleanup.py``): a job that gets the lock but finds nothing cached
still has to download the version itself before it is swept as stalled."""

CLINVAR_FIELDS_TO_KEEP = ("GeneSymbol", "ClinicalSignificance", "ReviewStatus", "VariationID")
"""Only these fields are extracted from each ClinVar TSV row and cached. The full TSV has ~30 columns; trimming to only what we need shrinks the cached pickle from hundreds of MB to tens of MB and speeds up load times.

VariationID is ClinVar's canonical public identifier (anchors the web UI / variation links); we keep it
alongside the AlleleID (the row key) so the link record can carry both. A row missing the column on an
older archival TSV degrades to None rather than failing the whole version's parse.
"""

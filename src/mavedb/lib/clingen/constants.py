import os

CLIN_GEN_SUBMISSION_ENABLED = os.getenv("CLIN_GEN_SUBMISSION_ENABLED", "false").lower() == "true"

GENBOREE_ACCOUNT_NAME = os.getenv("GENBOREE_ACCOUNT_NAME")
GENBOREE_ACCOUNT_PASSWORD = os.getenv("GENBOREE_ACCOUNT_PASSWORD")

CLIN_GEN_TENANT = os.getenv("CLIN_GEN_TENANT")

CAR_SUBMISSION_ENDPOINT = os.getenv("CAR_SUBMISSION_ENDPOINT")

CLINGEN_ALLELE_REGISTRY_API_URL = "https://reg.genome.network/allele"
"""ClinGen Allele Registry REST endpoint for looking up an allele by CAID, PAID or HGVS."""
CLINGEN_ALLELE_REGISTRY_PAGE_URL = "https://reg.clinicalgenome.org/redmine/projects/registry/genboree_registry/by_caid"
"""Allele Registry web page for a CAID or PAID, selected with a ``caid`` query parameter."""
GENBOREE_AUTH_URL = "https://genboree.org/auth/usr"
"""Genboree account authentication, which issues the JWT for ClinGen submissions."""

LDH_SUBMISSION_TYPE = "cg-ldh-ld-submission"
LDH_ENTITY_NAME = "MaveDBMapping"
LDH_ENTITY_ENDPOINT = "maveDb"  # for some reason, not the same :/

DEFAULT_LDH_SUBMISSION_BATCH_SIZE = 100
DEFAULT_CAR_SUBMISSION_BATCH_SIZE = int(os.getenv("CAR_SUBMISSION_BATCH_SIZE", "10000"))
"""Number of HGVS strings sent to the ClinGen Allele Registry per PUT. Reverse translation can
produce very large allele counts, so submissions are chunked rather than sent as a single payload."""
CLINGEN_CACHE_WARMING_CONCURRENCY = int(os.getenv("CLINGEN_CACHE_WARMING_CONCURRENCY", "5"))
"""Maximum number of concurrent requests to make to the ClinGen API when pre-warming the cache for mapped variants."""

CLINGEN_CONNECT_TIMEOUT = float(os.getenv("CLINGEN_CONNECT_TIMEOUT", "5"))
CLINGEN_READ_TIMEOUT = float(os.getenv("CLINGEN_READ_TIMEOUT", "300"))
CLINGEN_HTTP_TIMEOUT = (CLINGEN_CONNECT_TIMEOUT, CLINGEN_READ_TIMEOUT)
"""(connect, read) timeout for ClinGen HTTP calls. Fail fast on connect, with a generous read 
budget because a large batch can take CAR a while to respond."""
CAR_SUBMISSION_MAX_ATTEMPTS = 4
CAR_SUBMISSION_BACKOFF_SECONDS = 5
CAR_SUBMISSION_MAX_BACKOFF_SECONDS = 60
"""Retry budget for a CAR batch PUT on 429, 5xx or a connection error. The job can't checkpoint progress while
a batch retries, so the worst case (every attempt using the full read timeout, plus the waits) has to stay under
the stall sweeper's 30 minutes: 4 x 300 s + 3 x 60 s is 23 minutes."""
CLINGEN_LOOKUP_TIMEOUT = (CLINGEN_CONNECT_TIMEOUT, float(os.getenv("CLINGEN_LOOKUP_READ_TIMEOUT", "30")))
"""(connect, read) timeout for single-allele Allele Registry GETs. Much shorter than the batch read budget: a ClinVar
refresh makes tens of thousands of these one after another, and only checkpoints progress every few hundred, so a few
five-minute waits would trip the stall sweeper on a job that is still working."""
LDH_SUBMISSION_ENDPOINT = f"https://genboree.org/mq/brdg/pulsar/{CLIN_GEN_TENANT}/ldh/submissions/{LDH_ENTITY_ENDPOINT}"
LDH_ACCESS_ENDPOINT = os.getenv("LDH_ACCESS_ENDPOINT", "https://genboree.org/ldh")
LDH_MAVE_ACCESS_ENDPOINT = f"{LDH_ACCESS_ENDPOINT}/{LDH_ENTITY_NAME}/id"

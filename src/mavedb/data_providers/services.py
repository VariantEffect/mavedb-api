import os
from typing import TYPE_CHECKING, Optional

import boto3
import requests
from biocommons.seqrepo import SeqRepo
from cdot.hgvs.dataproviders import ChainedSeqFetcher, FastaSeqFetcher, RESTDataProvider, SeqFetcher
from ga4gh.vrs.dataproxy import SeqRepoDataProxy

from mavedb.lib.exceptions import CdotServiceError
from mavedb.lib.mapping import VRSMap

if TYPE_CHECKING:
    from mypy_boto3_s3.client import S3Client

GENOMIC_FASTA_FILES = [
    "/data/GCF_000001405.39_GRCh38.p13_genomic.fna.gz",
    "/data/GCF_000001405.25_GRCh37.p13_genomic.fna.gz",
]

DCD_MAP_URL = os.environ.get("DCD_MAPPING_URL", "http://dcd-mapping:8000")
CDOT_URL = os.environ.get("CDOT_URL", "http://cdot-rest:8000")
SEQREPO_DIR = os.environ.get("HGVS_SEQREPO_DIR", "/seqrepo")
CSV_UPLOAD_S3_BUCKET_NAME = os.getenv("UPLOAD_S3_BUCKET_NAME", "score-set-csv-uploads-dev")

# (connect, read) seconds for each cdot-rest request.
CDOT_REQUEST_TIMEOUT = (10, 60)


class StrictRESTDataProvider(RESTDataProvider):
    """cdot's REST data provider, raising on a cdot-rest outage instead of reporting the data missing.

    The base client returns ``None`` for any non-OK response, which reads as "no such transcript" (or "no
    transcripts in this region") and is cached for the provider's lifetime. Callers that overwrite stored
    projections with a missing transcript would then erase them during an outage. Only a 404, which
    cdot-rest returns for an unknown transcript or gene, is reported as missing here.
    """

    def _get_from_url(self, url: str) -> Optional[dict]:
        try:
            response = requests.get(url, timeout=CDOT_REQUEST_TIMEOUT)
            if response.status_code == 404:
                return None

            response.raise_for_status()
            return response.json()
        except requests.exceptions.RequestException as exc:
            raise CdotServiceError("cdot-rest could not answer the lookup") from exc


def seqfetcher() -> ChainedSeqFetcher:
    return ChainedSeqFetcher(SeqFetcher(), *[FastaSeqFetcher(file) for file in GENOMIC_FASTA_FILES])


def cdot_rest() -> RESTDataProvider:
    return StrictRESTDataProvider(url=CDOT_URL, seqfetcher=seqfetcher())


def seqrepo() -> SeqRepo:
    return SeqRepo(SEQREPO_DIR)


def seqrepo_data_proxy() -> SeqRepoDataProxy:
    """VRS sequence/refget data proxy backed by local SeqRepo.

    Distinct from cdot_rest(): cdot is an hgvs *coordinate* data provider, while
    AlleleTranslator needs a VRS *sequence* proxy that can derive_refget_accession.
    Mirrors dcd_mapping's SeqRepo-backed translator. Uses the same HGVS_SEQREPO_DIR
    location as deps.get_seqrepo and the refget router.
    """
    return SeqRepoDataProxy(seqrepo())


def vrs_mapper(url: Optional[str] = None) -> VRSMap:
    return VRSMap(DCD_MAP_URL) if not url else VRSMap(url)


def s3_client() -> "S3Client":
    return boto3.client(
        "s3",
        endpoint_url=os.getenv("S3_ENDPOINT_URL"),
        aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID"),
        aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY"),
        region_name=os.getenv("AWS_REGION_NAME", "us-west-2"),
    )

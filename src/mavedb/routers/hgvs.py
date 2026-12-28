from typing import Any

from cdot.hgvs.dataproviders import RESTDataProvider
from fastapi import APIRouter, Depends, HTTPException
from hgvs import parser, validator
from hgvs.exceptions import HGVSDataNotAvailableError, HGVSError

from mavedb.data_providers.uta import gene_names
from mavedb.deps import hgvs_data_provider
from mavedb.lib.logging.logged_route import LoggedRoute
from mavedb.routers.shared import (
    GATEWAY_ERROR_RESPONSES,
    PUBLIC_ERROR_RESPONSES,
    ROUTER_BASE_PREFIX,
    VALIDATION_ERROR_RESPONSES,
)
from mavedb.view_models.hgvs import HgvsValidationRequest

TAG_NAME = "Transcripts"

router = APIRouter(
    prefix=f"{ROUTER_BASE_PREFIX}/hgvs",
    tags=[TAG_NAME],
    responses={**PUBLIC_ERROR_RESPONSES},
    route_class=LoggedRoute,
)

metadata = {
    "name": TAG_NAME,
    "description": "Retrieve transcript information and validate HGVS variants.",
}


@router.get(
    "/fetch/{accession}",
    status_code=200,
    response_model=str,
    summary="Fetch stored sequence by accession",
)
def hgvs_fetch(accession: str, hdp: RESTDataProvider = Depends(hgvs_data_provider)) -> str:
    """
    Fetch a stored sequence by its accession.
    """
    try:
        return hdp.seqfetcher.fetch_seq(accession)
    except HGVSDataNotAvailableError as e:
        raise HTTPException(404, str(e))


@router.post(
    "/validate",
    status_code=200,
    response_model=bool,
    responses={**VALIDATION_ERROR_RESPONSES, **GATEWAY_ERROR_RESPONSES},
    summary="Validate an HGVS variant",
)
def hgvs_validate(request: HgvsValidationRequest, hdp: RESTDataProvider = Depends(hgvs_data_provider)) -> bool:
    """
    Validate an HGVS variant string. A variant that can't be parsed or fails validation returns a 400 that says why.
    """
    hp = parser.Parser()
    try:
        variant_hgvs = hp.parse(request.variant)
        return validator.Validator(hdp=hdp).validate(variant_hgvs, strict=False)
    except HGVSError as e:
        raise HTTPException(400, str(e))


@router.get("/assemblies", status_code=200, response_model=list[str], summary="List stored assemblies")
def list_assemblies(hdp: RESTDataProvider = Depends(hgvs_data_provider)) -> list[str]:
    """
    List the genome assemblies that have stored accessions.
    """
    return list(hdp.assembly_maps.keys())


@router.get(
    "/{assembly}/accessions",
    status_code=200,
    response_model=list[str],
    summary="List stored accessions for an assembly",
)
def list_accessions(assembly: str, hdp: RESTDataProvider = Depends(hgvs_data_provider)) -> list[str]:
    """
    List the stored accessions for a genome assembly.
    """
    if assembly not in hdp.assembly_maps:
        raise HTTPException(404, f"Assembly '{assembly}' Not Found")

    return list(hdp.get_assembly_map(assembly_name=assembly).keys())


@router.get(
    "/genes",
    status_code=200,
    response_model=list[str],
    responses={**GATEWAY_ERROR_RESPONSES},
    summary="List stored genes",
)
def list_genes() -> list[str]:
    """
    List the HGNC names of genes with transcript information available.
    """
    # Even though it doesn't provide the most complete transcript pool, UTA does provide more direct
    # access to a complete list of genes which have transcript information available.
    return gene_names()


@router.get(
    "/genes/{gene}",
    status_code=200,
    response_model=dict[str, Any],
    responses={**GATEWAY_ERROR_RESPONSES},
    summary="Fetch gene information by HGNC name",
)
def gene_info(gene: str, hdp: RESTDataProvider = Depends(hgvs_data_provider)) -> dict[str, Any]:
    """
    Fetch the stored metadata for a gene by its HGNC name.
    """
    gene_info = hdp.get_gene_info(gene)

    if not gene_info:
        raise HTTPException(404, f"No gene info found for {gene}.")

    return gene_info


@router.get(
    "/gene/{gene}",
    status_code=200,
    response_model=list[str],
    responses={**GATEWAY_ERROR_RESPONSES},
    summary="List transcripts for a gene",
)
def list_transcripts_for_gene(gene: str, hdp: RESTDataProvider = Depends(hgvs_data_provider)) -> list[str]:
    """
    List the accessions of the transcripts associated with a gene, by its HGNC name.
    """
    transcripts = set([tx_info["tx_ac"] for tx_info in hdp.get_tx_for_gene(gene)])

    if not transcripts:
        raise HTTPException(404, f"No associated transcripts found for {gene}.")

    return list(transcripts)


@router.get(
    "/{transcript}",
    status_code=200,
    response_model=dict[str, Any],
    responses={**GATEWAY_ERROR_RESPONSES},
    summary="Fetch transcript information by accession",
)
def transcript_info(transcript: str, hdp: RESTDataProvider = Depends(hgvs_data_provider)) -> dict[str, Any]:
    """
    Fetch the stored metadata for a transcript by its accession.
    """
    transcript_info = hdp.get_tx_identity_info(transcript)

    if not transcript_info:
        raise HTTPException(404, f"No transcript information found for {transcript}.")

    return transcript_info


@router.get(
    "/protein/{transcript}",
    status_code=200,
    response_model=str,
    responses={**GATEWAY_ERROR_RESPONSES},
    summary="Convert a transcript accession to its protein accession",
)
def convert_to_protein(transcript: str, hdp: RESTDataProvider = Depends(hgvs_data_provider)) -> str:
    """
    Convert a transcript's nucleotide accession to the accession of the protein it encodes.
    """
    protein_transcript = hdp.get_pro_ac_for_tx_ac(transcript)

    if not protein_transcript:
        raise HTTPException(404, f"No protein transcript found for {transcript}.")

    return protein_transcript

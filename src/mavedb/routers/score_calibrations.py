import logging
from typing import Optional, TypeVar

import pandas as pd
from fastapi import APIRouter, Depends, File, HTTPException, Query, UploadFile
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session, selectinload

from mavedb import deps
from mavedb.lib.authentication import get_current_user
from mavedb.lib.authorization import get_principal, require_current_user, require_current_user_with_email
from mavedb.lib.exceptions import CalibrationAlreadyReplacedError
from mavedb.lib.flexible_model_loader import json_or_form_loader
from mavedb.lib.logging.context import (
    logging_context,
    save_to_logging_context,
)
from mavedb.lib.logging.logged_route import LoggedRoute
from mavedb.lib.permissions import Action, assert_permission, has_permission
from mavedb.lib.permissions.principal import Principal
from mavedb.lib.permissions.score_calibration import ScoreCalibrationViewer
from mavedb.lib.score_calibrations import (
    create_score_calibration_in_score_set,
    delete_score_calibration,
    demote_score_calibration_from_primary,
    modify_score_calibration,
    promote_score_calibration_to_primary,
    publish_score_calibration,
    remove_score_calibration_controls,
    variant_classification_df_to_dict,
    visible_superseding_calibration_urn,
)
from mavedb.lib.score_sets import csv_data_to_df
from mavedb.lib.types.authentication import UserData
from mavedb.lib.validation.constants.general import (
    calibration_class_column_name,
    calibration_control_status_column_name,
    calibration_variant_column_name,
    hgvs_nt_column,
    hgvs_pro_column,
)
from mavedb.lib.validation.dataframe.calibration import (
    validate_and_standardize_calibration_classes_dataframe,
    validate_and_standardize_calibration_controls_dataframe,
)
from mavedb.lib.validation.exceptions import ValidationError
from mavedb.models.score_calibration import ScoreCalibration
from mavedb.models.score_calibration_functional_classification import ScoreCalibrationFunctionalClassification
from mavedb.models.score_set import ScoreSet
from mavedb.routers.shared import (
    ACCESS_CONTROL_ERROR_RESPONSES,
    BASE_400_RESPONSE,
    GATEWAY_ERROR_RESPONSES,
    PUBLIC_ERROR_RESPONSES,
    VALIDATION_ERROR_RESPONSES,
)
from mavedb.view_models import score_calibration

logger = logging.getLogger(__name__)

router = APIRouter(
    prefix="/api/v1/score-calibrations",
    tags=["Score Calibrations"],
    responses={**PUBLIC_ERROR_RESPONSES},
    route_class=LoggedRoute,
)

# Create dependency loaders for flexible JSON/form parsing
calibration_create_loader = json_or_form_loader(
    score_calibration.ScoreCalibrationCreate,
    field_name="calibration_json",
)

calibration_modify_loader = json_or_form_loader(
    score_calibration.ScoreCalibrationModify,
    field_name="calibration_json",
)

CalibrationView = TypeVar("CalibrationView", bound=score_calibration.SavedScoreCalibration)


def _with_readable_replacement(
    item: ScoreCalibration, principal: Principal, view: type[CalibrationView]
) -> CalibrationView:
    """Serialize ``item`` as ``view``, naming its replacement as the caller may see it.

    See :func:`visible_superseding_calibration_urn`; score set responses name replacements the same way.
    """
    return view.model_validate(item).model_copy(
        update={
            "superseding_calibration_urn": visible_superseding_calibration_urn(
                item, principal.viewer_for(ScoreCalibrationViewer)
            )
        }
    )


def _already_replaced(replacement: Optional[ScoreCalibration], principal: Principal) -> HTTPException:
    """The 409 for a second replacement of a calibration.

    Names the replacement only to a caller who may read it, as score set supersession does, so that whoever is
    blocked can find the draft without revealing it to anyone else.
    """
    if replacement is not None and not replacement.private:
        detail = (
            f"This score calibration has already been replaced by {replacement.urn}. "
            "Create a new version of that calibration instead."
        )
    elif replacement is not None and principal.viewer_for(ScoreCalibrationViewer).may_read(replacement):
        detail = (
            f"A new version of this score calibration is already being drafted ({replacement.urn}). "
            "Continue that draft, or ask its creator or a MaveDB admin to delete it before starting another."
        )
    else:
        detail = (
            "Another user is already drafting a new version of this score calibration. "
            "Contact a MaveDB admin if that draft should be removed."
        )
    logger.info(msg="Failed to create score calibration; it already has a replacement.", extra=logging_context())
    return HTTPException(status_code=409, detail=detail)


@router.get(
    "/me",
    status_code=200,
    response_model=list[score_calibration.ScoreCalibrationWithScoreSetUrn],
    responses={**ACCESS_CONTROL_ERROR_RESPONSES},
    summary="List my calibrations",
)
def list_my_calibrations(
    *,
    db: Session = Depends(deps.get_db),
    user_data: UserData = Depends(require_current_user),
    principal: Principal = Depends(get_principal),
) -> list[score_calibration.ScoreCalibrationWithScoreSetUrn]:
    """
    List the score calibrations created by the current user that the user may still read.

    Calibrations on score sets the user can no longer read, for example after being removed as a
    contributor, are omitted.
    """
    calibrations = (
        db.query(ScoreCalibration)
        .filter(ScoreCalibration.created_by_id == user_data.user.id)
        .options(
            selectinload(ScoreCalibration.score_set).selectinload(ScoreSet.contributors),
            selectinload(ScoreCalibration.superseding_calibration),
        )
        .all()
    )

    return [
        _with_readable_replacement(calibration, principal, score_calibration.ScoreCalibrationWithScoreSetUrn)
        for calibration in calibrations
        if has_permission(user_data, calibration, Action.READ).permitted
    ]


@router.get(
    "/{urn}",
    response_model=score_calibration.ScoreCalibrationDetailWithScoreSetUrn,
)
def get_score_calibration(
    *,
    urn: str,
    db: Session = Depends(deps.get_db),
    user_data: Optional[UserData] = Depends(get_current_user),
    principal: Principal = Depends(get_principal),
) -> score_calibration.ScoreCalibrationDetailWithScoreSetUrn:
    """
    Retrieve a score calibration by its URN.
    """
    save_to_logging_context({"requested_resource": urn})

    item = (
        db.query(ScoreCalibration)
        .options(selectinload(ScoreCalibration.score_set).selectinload(ScoreSet.contributors))
        .where(ScoreCalibration.urn == urn)
        .one_or_none()
    )
    if not item:
        logger.debug("The requested score calibration does not exist", extra=logging_context())
        raise HTTPException(status_code=404, detail=f"score calibration with URN '{urn}' not found")

    assert_permission(user_data, item, Action.READ)
    return _with_readable_replacement(item, principal, score_calibration.ScoreCalibrationDetailWithScoreSetUrn)


@router.get(
    "/score-set/{score_set_urn}",
    response_model=list[score_calibration.ScoreCalibrationWithScoreSetUrn],
)
def get_score_calibrations_for_score_set(
    *,
    score_set_urn: str,
    db: Session = Depends(deps.get_db),
    user_data: Optional[UserData] = Depends(get_current_user),
    principal: Principal = Depends(get_principal),
) -> list[score_calibration.ScoreCalibrationWithScoreSetUrn]:
    """
    Retrieve all score calibrations for a given score set URN.
    """
    save_to_logging_context({"requested_resource": score_set_urn, "resource_property": "calibrations"})
    score_set = db.query(ScoreSet).filter(ScoreSet.urn == score_set_urn).one_or_none()

    if not score_set:
        logger.debug("ScoreSet not found", extra=logging_context())
        raise HTTPException(status_code=404, detail=f"score set with URN '{score_set_urn}' not found")

    assert_permission(user_data, score_set, Action.READ)

    calibrations = (
        db.query(ScoreCalibration)
        .filter(ScoreCalibration.score_set_id == score_set.id)
        .options(
            selectinload(ScoreCalibration.score_set).selectinload(ScoreSet.contributors),
            selectinload(ScoreCalibration.superseding_calibration),
        )
        .all()
    )

    permitted_calibrations = [
        calibration for calibration in calibrations if has_permission(user_data, calibration, Action.READ).permitted
    ]
    if not permitted_calibrations:
        logger.debug("No score calibrations found for the requested score set", extra=logging_context())
        raise HTTPException(status_code=404, detail="No score calibrations found for the requested score set")

    return [
        _with_readable_replacement(calibration, principal, score_calibration.ScoreCalibrationWithScoreSetUrn)
        for calibration in permitted_calibrations
    ]


@router.get(
    "/score-set/{score_set_urn}/primary",
    response_model=score_calibration.ScoreCalibrationDetailWithScoreSetUrn,
)
def get_primary_score_calibrations_for_score_set(
    *,
    score_set_urn: str,
    db: Session = Depends(deps.get_db),
    user_data: Optional[UserData] = Depends(get_current_user),
    principal: Principal = Depends(get_principal),
) -> score_calibration.ScoreCalibrationDetailWithScoreSetUrn:
    """
    Retrieve the primary score calibration for a given score set URN.
    """
    save_to_logging_context({"requested_resource": score_set_urn, "resource_property": "calibrations"})

    score_set = db.query(ScoreSet).filter(ScoreSet.urn == score_set_urn).one_or_none()
    if not score_set:
        logger.debug("ScoreSet not found", extra=logging_context())
        raise HTTPException(status_code=404, detail=f"score set with URN '{score_set_urn}' not found")

    assert_permission(user_data, score_set, Action.READ)

    calibrations = (
        db.query(ScoreCalibration)
        .filter(ScoreCalibration.score_set_id == score_set.id)
        .options(selectinload(ScoreCalibration.score_set).selectinload(ScoreSet.contributors))
        .all()
    )

    permitted_calibrations = [
        calibration for calibration in calibrations if has_permission(user_data, calibration, Action.READ).permitted
    ]
    if not permitted_calibrations:
        logger.debug("No score calibrations found for the requested score set", extra=logging_context())
        raise HTTPException(status_code=404, detail="No primary score calibrations found for the requested score set")

    primary_calibrations = [c for c in permitted_calibrations if c.primary]
    if not primary_calibrations:
        logger.debug("No primary score calibrations found for the requested score set", extra=logging_context())
        raise HTTPException(status_code=404, detail="No primary score calibrations found for the requested score set")
    elif len(primary_calibrations) > 1:
        logger.error(
            "Multiple primary score calibrations found for the requested score set",
            extra={**logging_context(), "num_primary_calibrations": len(primary_calibrations)},
        )
        raise HTTPException(
            status_code=500,
            detail="Multiple primary score calibrations found for the requested score set",
        )

    return _with_readable_replacement(
        primary_calibrations[0], principal, score_calibration.ScoreCalibrationDetailWithScoreSetUrn
    )


@router.post(
    "/",
    response_model=score_calibration.ScoreCalibrationDetailWithScoreSetUrn,
    responses={**ACCESS_CONTROL_ERROR_RESPONSES, **VALIDATION_ERROR_RESPONSES, **GATEWAY_ERROR_RESPONSES},
    openapi_extra={
        "requestBody": {
            "content": {
                "application/json": {
                    "schema": {"$ref": "#/components/schemas/ScoreCalibrationCreate"},
                },
                "multipart/form-data": {
                    "schema": {
                        "type": "object",
                        "properties": {
                            "calibration_json": {
                                "type": "string",
                                "description": "JSON string containing the calibration data",
                                "example": '{"score_set_urn":"urn:mavedb:0000000X-X-X","title":"My Calibration","description":"Functional score calibration","baseline_score":1.0}',
                            },
                            "classes_file": {
                                "type": "string",
                                "format": "binary",
                                "description": "CSV file containing variant classifications",
                            },
                            "controls_file": {
                                "type": "string",
                                "format": "binary",
                                "description": "CSV file containing calibration controls",
                            },
                        },
                    }
                },
            },
            "description": "Score calibration data. Can be sent as JSON body or multipart form data",
        }
    },
)
def create_score_calibration_route(
    *,
    calibration: score_calibration.ScoreCalibrationCreate = Depends(calibration_create_loader),
    classes_file: Optional[UploadFile] = File(
        None,
        description=f"CSV file containing variant classifications. This file must contain two columns: '{calibration_variant_column_name}' and '{calibration_class_column_name}'.",
    ),
    controls_file: Optional[UploadFile] = File(
        None,
        description=f"CSV file containing calibration controls. This file must contain a variant column (one of '{calibration_variant_column_name}', '{hgvs_nt_column}', '{hgvs_pro_column}') and a '{calibration_control_status_column_name}' column.",
    ),
    db: Session = Depends(deps.get_db),
    user_data: UserData = Depends(require_current_user_with_email),
    principal: Principal = Depends(get_principal),
) -> ScoreCalibration:
    """
    Create a new score calibration.

    This endpoint supports two different request formats to accommodate various client needs:

    ## Method 1: JSON Request Body (application/json)
    Send calibration data as a standard JSON request body. This method is ideal for 
    creating calibrations without file uploads.

    **Content-Type**: `application/json`

    **Example**:
    ```json
    {
        "score_set_urn": "urn:mavedb:0000000X-X-X",
        "title": "My Calibration",
        "description": "Functional score calibration",
        "baseline_score": 1.0
    }
    ```

    ## Method 2: Multipart Form Data (multipart/form-data)
    Send calibration data as JSON in a form field, optionally with file uploads.
    This method is required when uploading classification files.

    **Content-Type**: `multipart/form-data`

    **Form Fields**:
    - `calibration_json` (string, required): JSON string containing the calibration data
    - `classes_file` (file, optional): CSV file containing variant classifications
    - `controls_file` (file, optional): CSV file containing calibration controls

    **Example**:
    ```bash
    curl -X POST "/api/v1/score-calibrations/" \\
         -H "Authorization: Bearer your-token" \\
         -F 'calibration_json={"score_set_urn":"urn:mavedb:0000000X-X-X","title":"My Calibration","description":"Functional score calibration","baseline_score":"1.0"}' \\
         -F 'classes_file=@variant_classes.csv'
    ```

    ## Requirements
    - The score set URN must be provided to associate the calibration with an existing score set
    - User must have an email address associated with their account
    - If uploading a classes_file, it must be a valid CSV with variant classification data
    - User must have ADD_CALIBRATION permission on the score set (any authenticated user for
      published sets; contributors/owners/admins for private sets)

    ## File Upload Details
    The `classes_file` parameter accepts CSV files containing variant classification data.
    The file should have appropriate headers and contain columns for variant urns and class names.

    The `controls_file` parameter accepts a CSV of calibration controls with a variant column
    (one of `variant_urn`, `hgvs_nt`, `hgvs_pro`) and a `clinical_status` column (`pathogenic` or
    `benign`, case-insensitive). Controls may be supplied either via this file or inline in
    `calibration_json`, but not both. Controls are accepted only with `controls_not_phi: true`, the
    submitter's affirmation that they contain no protected health information (PHI).

    ## Response
    Returns the created score calibration with its generated URN and associated score set information.
    """
    if not calibration.score_set_urn:
        raise HTTPException(status_code=422, detail="score_set_urn must be provided to create a score calibration.")

    save_to_logging_context({"requested_resource": calibration.score_set_urn, "resource_property": "calibrations"})

    score_set = db.query(ScoreSet).filter(ScoreSet.urn == calibration.score_set_urn).one_or_none()
    if not score_set:
        logger.debug("ScoreSet not found", extra=logging_context())
        raise HTTPException(status_code=404, detail=f"score set with URN '{calibration.score_set_urn}' not found")

    assert_permission(user_data, score_set, Action.ADD_CALIBRATION)

    if calibration.superseded_calibration_urn:
        predecessor = db.scalar(
            select(ScoreCalibration).where(ScoreCalibration.urn == calibration.superseded_calibration_urn)
        )
        if predecessor is None:
            raise HTTPException(
                status_code=404,
                detail=f"score calibration with URN '{calibration.superseded_calibration_urn}' not found",
            )
        assert_permission(user_data, predecessor, Action.SUPERSEDE)

    if calibration.class_based and not classes_file:
        raise HTTPException(
            status_code=422,
            detail="A classes_file must be provided when creating a class-based calibration.",
        )

    if classes_file:
        if calibration.range_based:
            raise HTTPException(
                status_code=422,
                detail="A classes_file should not be provided when creating a range-based calibration.",
            )

        try:
            classes_df = csv_data_to_df(classes_file.file, induce_hgvs_cols=False)
        except UnicodeDecodeError as e:
            raise HTTPException(
                status_code=400, detail=f"Error decoding file: {e}. Ensure the file has correct values."
            )
        except pd.errors.ParserError as e:
            raise HTTPException(
                status_code=400, detail=f"Error parsing classes file: {e}. Ensure the file is a valid CSV."
            )

        try:
            standardized_classes_df, index_column = validate_and_standardize_calibration_classes_dataframe(
                db, score_set, calibration, classes_df
            )
            variant_classes = variant_classification_df_to_dict(standardized_classes_df, index_column)
        except ValidationError as e:
            raise HTTPException(
                status_code=422,
                detail=[{"loc": [e.custom_loc or "classesFile"], "msg": str(e), "type": "value_error"}],
            )

    # Controls may be supplied inline in the JSON payload or as a CSV, but not both.
    if calibration.controls is not None and controls_file:
        raise HTTPException(
            status_code=422,
            detail="Provide calibration controls either inline or via controls_file, not both.",
        )

    if controls_file:
        try:
            controls_df = csv_data_to_df(controls_file.file, induce_hgvs_cols=False)
        except UnicodeDecodeError as e:
            raise HTTPException(
                status_code=400, detail=f"Error decoding file: {e}. Ensure the file has correct values."
            )
        except pd.errors.ParserError as e:
            raise HTTPException(
                status_code=400, detail=f"Error parsing controls file: {e}. Ensure the file is a valid CSV."
            )

        try:
            calibration.controls = validate_and_standardize_calibration_controls_dataframe(db, score_set, controls_df)
        except ValidationError as e:
            raise HTTPException(
                status_code=422,
                detail=[{"loc": [e.custom_loc or "controlsFile"], "msg": str(e), "type": "value_error"}],
            )

    try:
        created_calibration = create_score_calibration_in_score_set(
            db, calibration, user_data.user, variant_classes if classes_file else None
        )
    except CalibrationAlreadyReplacedError as e:
        raise _already_replaced(e.replacement, principal)
    except ValidationError as e:
        raise HTTPException(
            status_code=422,
            detail=[{"loc": e.custom_loc or ["body"], "msg": str(e), "type": "value_error"}],
        )

    try:
        db.commit()
    except IntegrityError as e:
        # A concurrent request replaced the same calibration after the check above passed.
        db.rollback()
        if getattr(getattr(e.orig, "diag", None), "constraint_name", None) != "ix_score_calibrations_replaces_id":
            raise
        predecessor = db.scalar(
            select(ScoreCalibration).where(ScoreCalibration.urn == calibration.superseded_calibration_urn)
        )
        raise _already_replaced(predecessor.superseding_calibration if predecessor else None, principal)
    db.refresh(created_calibration)

    return created_calibration


@router.put(
    "/{urn}",
    response_model=score_calibration.ScoreCalibrationDetailWithScoreSetUrn,
    responses={**ACCESS_CONTROL_ERROR_RESPONSES, **VALIDATION_ERROR_RESPONSES, **GATEWAY_ERROR_RESPONSES},
    openapi_extra={
        "requestBody": {
            "content": {
                "application/json": {
                    "schema": {"$ref": "#/components/schemas/ScoreCalibrationModify"},
                },
                "multipart/form-data": {
                    "schema": {
                        "type": "object",
                        "properties": {
                            "calibration_json": {
                                "type": "string",
                                "description": "JSON string containing the calibration update data",
                                "example": '{"title":"Updated Calibration","description":"Updated description","baseline_score":2.0}',
                            },
                            "classes_file": {
                                "type": "string",
                                "format": "binary",
                                "description": "CSV file containing updated variant classifications",
                            },
                            "controls_file": {
                                "type": "string",
                                "format": "binary",
                                "description": "CSV file containing updated calibration controls (replaces existing)",
                            },
                        },
                    }
                },
            },
            "description": "Score calibration update data. Can be sent as JSON body or multipart form data",
        }
    },
)
def modify_score_calibration_route(
    *,
    urn: str,
    calibration_update: score_calibration.ScoreCalibrationModify = Depends(calibration_modify_loader),
    classes_file: Optional[UploadFile] = File(
        None,
        description=f"CSV file containing variant classifications. This file must contain two columns: '{calibration_variant_column_name}' and '{calibration_class_column_name}'.",
    ),
    controls_file: Optional[UploadFile] = File(
        None,
        description=f"CSV file containing calibration controls. This file must contain a variant column (one of '{calibration_variant_column_name}', '{hgvs_nt_column}', '{hgvs_pro_column}') and a '{calibration_control_status_column_name}' column. Replaces existing controls.",
    ),
    db: Session = Depends(deps.get_db),
    user_data: UserData = Depends(require_current_user_with_email),
    principal: Principal = Depends(get_principal),
) -> score_calibration.ScoreCalibrationDetailWithScoreSetUrn:
    """
    Modify an existing score calibration by its URN.

    This endpoint supports two different request formats to accommodate various client needs:

    ## Method 1: JSON Request Body (application/json)
    Send calibration update data as a standard JSON request body. This method is ideal for 
    modifying calibrations without file uploads.

    **Content-Type**: `application/json`

    **Example**:
    ```json
    {
        "score_set_urn": "urn:mavedb:0000000X-X-X",
        "title": "Updated Calibration Title",
        "description": "Updated functional score calibration",
        "baseline_score": 1.0
    }
    ```

    ## Method 2: Multipart Form Data (multipart/form-data)
    Send calibration update data as JSON in a form field, optionally with file uploads.
    This method is required when uploading new classification files.

    **Content-Type**: `multipart/form-data`

    **Form Fields**:
    - `calibration_json` (string, required): JSON string containing the calibration update data
    - `classes_file` (file, optional): CSV file containing updated variant classifications
    - `controls_file` (file, optional): CSV file containing calibration controls (replaces existing)

    **Example**:
    ```bash
    curl -X PUT "/api/v1/score-calibrations/{urn}" \\
         -H "Authorization: Bearer your-token" \\
         -F 'calibration_json={"score_set_urn":"urn:mavedb:0000000X-X-X","title":"My Calibration","description":"Functional score calibration","baseline_score":"1.0"}' \\
         -F 'classes_file=@updated_variant_classes.csv'
    ```

    ## Requirements
    - User must have an email address associated with their account
    - User must have update permission on the calibration
    - If changing the score_set_urn, user must have ADD_CALIBRATION permission on the target score set
    - All fields in the update are optional - only provided fields will be modified

    ## File Upload Details
    The `classes_file` parameter accepts CSV files containing updated variant classification data.
    If provided, this will replace the existing classification data for the calibration.
    The file should have appropriate headers and follow the expected format for variant
    classifications within the associated score set.

    The `controls_file` parameter accepts a CSV of calibration controls with a variant column
    (one of `variant_urn`, `hgvs_nt`, `hgvs_pro`) and a `clinical_status` column (`pathogenic` or
    `benign`, case-insensitive). If provided, it replaces the calibration's existing controls.
    Controls may be supplied either via this file or inline in `calibration_json`, but not both;
    omitting both leaves existing controls unchanged.

    Controls are stored only while `controls_not_phi` is true. New controls must be submitted with
    `controls_not_phi: true` in the same request; setting it to false or null without new controls
    deletes the existing controls.

    ## Response
    Returns the updated score calibration with all modifications applied and any new
    classification data from the uploaded file.
    """
    save_to_logging_context({"requested_resource": urn})

    # The update replaces the calibration, so it names its score set, which may move the calibration to another one.
    if not calibration_update.score_set_urn:
        raise HTTPException(status_code=422, detail="score_set_urn must be provided to modify a score calibration.")

    score_set = db.query(ScoreSet).filter(ScoreSet.urn == calibration_update.score_set_urn).one_or_none()
    if not score_set:
        logger.debug("ScoreSet not found", extra=logging_context())
        raise HTTPException(
            status_code=404, detail=f"score set with URN '{calibration_update.score_set_urn}' not found"
        )

    assert_permission(user_data, score_set, Action.ADD_CALIBRATION)

    item = (
        db.query(ScoreCalibration)
        .options(selectinload(ScoreCalibration.score_set).selectinload(ScoreSet.contributors))
        .where(ScoreCalibration.urn == urn)
        .one_or_none()
    )
    if not item:
        logger.debug("The requested score calibration does not exist", extra=logging_context())
        raise HTTPException(status_code=404, detail=f"score calibration with URN '{urn}' not found")

    assert_permission(user_data, item, Action.UPDATE)

    if item.has_published_replacement:
        logger.debug("Superseded score calibrations cannot be modified", extra=logging_context())
        raise HTTPException(
            status_code=400,
            detail="Superseded score calibrations cannot be modified. To remove their controls, use "
            f"DELETE /api/v1/score-calibrations/{urn}/controls.",
        )

    if calibration_update.class_based and not classes_file:
        raise HTTPException(
            status_code=422,
            detail="A classes_file must be provided when modifying a class-based calibration.",
        )

    if classes_file:
        if calibration_update.range_based:
            raise HTTPException(
                status_code=422,
                detail="A classes_file should not be provided when modifying a range-based calibration.",
            )

        try:
            classes_df = csv_data_to_df(classes_file.file, induce_hgvs_cols=False)
        except UnicodeDecodeError as e:
            raise HTTPException(
                status_code=400, detail=f"Error decoding file: {e}. Ensure the file has correct values."
            )
        except pd.errors.ParserError as e:
            raise HTTPException(
                status_code=400, detail=f"Error parsing classes file: {e}. Ensure the file is a valid CSV."
            )

        try:
            standardized_classes_df, index_column = validate_and_standardize_calibration_classes_dataframe(
                db, score_set, calibration_update, classes_df
            )
            variant_classes = variant_classification_df_to_dict(standardized_classes_df, index_column)
        except ValidationError as e:
            raise HTTPException(
                status_code=422,
                detail=[{"loc": [e.custom_loc or "classesFile"], "msg": str(e), "type": "value_error"}],
            )

    # Controls may be supplied inline in the JSON payload or as a CSV, but not both. A controls_file
    # replaces existing controls; omitting both leaves them unchanged (see modify replace semantics).
    if calibration_update.controls is not None and controls_file:
        raise HTTPException(
            status_code=422,
            detail="Provide calibration controls either inline or via controls_file, not both.",
        )

    if controls_file:
        try:
            controls_df = csv_data_to_df(controls_file.file, induce_hgvs_cols=False)
        except UnicodeDecodeError as e:
            raise HTTPException(
                status_code=400, detail=f"Error decoding file: {e}. Ensure the file has correct values."
            )
        except pd.errors.ParserError as e:
            raise HTTPException(
                status_code=400, detail=f"Error parsing controls file: {e}. Ensure the file is a valid CSV."
            )

        try:
            calibration_update.controls = validate_and_standardize_calibration_controls_dataframe(
                db, score_set, controls_df
            )
        except ValidationError as e:
            raise HTTPException(
                status_code=422,
                detail=[{"loc": [e.custom_loc or "controlsFile"], "msg": str(e), "type": "value_error"}],
            )

    try:
        updated_calibration = modify_score_calibration(
            db, item, calibration_update, user_data.user, variant_classes if classes_file else None
        )
    except ValidationError as e:
        raise HTTPException(
            status_code=422,
            detail=[{"loc": e.custom_loc or ["body"], "msg": str(e), "type": "value_error"}],
        )

    db.commit()
    db.refresh(updated_calibration)

    return _with_readable_replacement(
        updated_calibration, principal, score_calibration.ScoreCalibrationDetailWithScoreSetUrn
    )


@router.delete(
    "/{urn}",
    response_model=None,
    responses={**ACCESS_CONTROL_ERROR_RESPONSES, **BASE_400_RESPONSE},
    status_code=204,
)
def delete_score_calibration_route(
    *,
    urn: str,
    db: Session = Depends(deps.get_db),
    user_data: UserData = Depends(require_current_user_with_email),
) -> None:
    """
    Delete an existing score calibration by its URN.
    """
    save_to_logging_context({"requested_resource": urn})

    item = (
        db.query(ScoreCalibration)
        .options(selectinload(ScoreCalibration.score_set).selectinload(ScoreSet.contributors))
        .where(ScoreCalibration.urn == urn)
        .one_or_none()
    )
    if not item:
        logger.debug("The requested score calibration does not exist", extra=logging_context())
        raise HTTPException(status_code=404, detail=f"score calibration with URN '{urn}' not found")

    assert_permission(user_data, item, Action.DELETE)

    if item.primary:
        logger.debug("Primary score calibrations cannot be deleted", extra=logging_context())
        raise HTTPException(status_code=400, detail="Primary score calibrations cannot be deleted. Demote it first.")

    # Only admins can delete published calibrations, so only they reach these refusals.
    if item.superseded_calibration is not None and not item.private:
        logger.debug("Published score calibration versions cannot be deleted", extra=logging_context())
        raise HTTPException(status_code=400, detail="Published score calibration versions cannot be deleted")

    if item.superseding_calibration is not None:
        logger.debug("Score calibrations with a replacement cannot be deleted", extra=logging_context())
        raise HTTPException(status_code=400, detail="Score calibrations with a replacement cannot be deleted")

    delete_score_calibration(db, item)
    db.commit()

    return None


@router.delete(
    "/{urn}/controls",
    response_model=None,
    responses={404: {}},
    status_code=204,
)
def delete_score_calibration_controls_route(
    *,
    urn: str,
    db: Session = Depends(deps.get_db),
    user_data: UserData = Depends(require_current_user_with_email),
) -> None:
    """
    Delete a score calibration's controls and withdraw its PHI affirmation, changing nothing else.

    This is the only change allowed to a calibration that a newer version has replaced, so protected health
    information found in an old version can be removed. It needs the same permission as modifying the
    calibration.
    """
    save_to_logging_context({"requested_resource": urn, "resource_property": "controls"})

    item = db.scalars(
        select(ScoreCalibration)
        .options(selectinload(ScoreCalibration.score_set).selectinload(ScoreSet.contributors))
        .where(ScoreCalibration.urn == urn)
    ).one_or_none()
    if not item:
        logger.debug("The requested score calibration does not exist", extra=logging_context())
        raise HTTPException(status_code=404, detail=f"score calibration with URN '{urn}' not found")

    assert_permission(user_data, item, Action.UPDATE)

    remove_score_calibration_controls(db, item, user_data.user)
    db.commit()

    return None


@router.post(
    "/{urn}/promote-to-primary",
    response_model=score_calibration.ScoreCalibrationDetailWithScoreSetUrn,
    responses={**ACCESS_CONTROL_ERROR_RESPONSES, **BASE_400_RESPONSE},
)
def promote_score_calibration_to_primary_route(
    *,
    urn: str,
    demote_existing_primary: bool = Query(
        False, description="Whether to demote any existing primary calibration", alias="demoteExistingPrimary"
    ),
    db: Session = Depends(deps.get_db),
    user_data: UserData = Depends(require_current_user_with_email),
    principal: Principal = Depends(get_principal),
) -> score_calibration.ScoreCalibrationDetailWithScoreSetUrn:
    """
    Promote a score calibration to be the primary calibration for its associated score set.
    """
    save_to_logging_context(
        {
            "requested_resource": urn,
            "resource_property": "primary",
            "demote_existing_primary": demote_existing_primary,
        }
    )

    item = (
        db.query(ScoreCalibration)
        .options(selectinload(ScoreCalibration.score_set).selectinload(ScoreSet.contributors))
        .where(ScoreCalibration.urn == urn)
        .one_or_none()
    )
    if not item:
        logger.debug("The requested score calibration does not exist", extra=logging_context())
        raise HTTPException(status_code=404, detail=f"score calibration with URN '{urn}' not found")

    # CHANGE_RANK admits score set contributors to community calibrations they may not READ. Only public
    # calibrations can be ranked, so asserting READ first refuses nothing legitimate and keeps this route
    # from returning, or describing, a calibration the caller cannot see.
    assert_permission(user_data, item, Action.READ)
    assert_permission(user_data, item, Action.CHANGE_RANK)

    if item.primary:
        logger.debug("The requested score calibration is already primary", extra=logging_context())
        return _with_readable_replacement(item, principal, score_calibration.ScoreCalibrationDetailWithScoreSetUrn)

    if item.research_use_only:
        logger.debug("Research use only score calibrations cannot be promoted to primary", extra=logging_context())
        raise HTTPException(
            status_code=400, detail="Research use only score calibrations cannot be promoted to primary"
        )

    if item.private:
        logger.debug("Private score calibrations cannot be promoted to primary", extra=logging_context())
        raise HTTPException(status_code=400, detail="Private score calibrations cannot be promoted to primary")

    if item.has_published_replacement:
        logger.debug("Superseded score calibrations cannot be promoted to primary", extra=logging_context())
        raise HTTPException(status_code=400, detail="Superseded score calibrations cannot be promoted to primary")

    # We've already checked whether the item matching the calibration URN is primary, so this
    # will necessarily be a different calibration, if it exists.
    existing_primary_calibration = next((c for c in item.score_set.score_calibrations if c.primary), None)
    if existing_primary_calibration and not demote_existing_primary:
        logger.debug(
            "A primary score calibration already exists for this score set",
            extra={**logging_context(), "existing_primary_urn": existing_primary_calibration.urn},
        )
        raise HTTPException(
            status_code=400,
            detail="A primary score calibration already exists for this score set. Demote it first or pass demoteExistingPrimary=True.",
        )
    elif existing_primary_calibration and demote_existing_primary:
        assert_permission(user_data, existing_primary_calibration, Action.CHANGE_RANK)

    promoted_calibration = promote_score_calibration_to_primary(db, item, user_data.user, demote_existing_primary)
    db.commit()
    db.refresh(promoted_calibration)

    return _with_readable_replacement(
        promoted_calibration, principal, score_calibration.ScoreCalibrationDetailWithScoreSetUrn
    )


@router.post(
    "/{urn}/demote-from-primary",
    response_model=score_calibration.ScoreCalibrationDetailWithScoreSetUrn,
    responses={**ACCESS_CONTROL_ERROR_RESPONSES},
)
def demote_score_calibration_from_primary_route(
    *,
    urn: str,
    db: Session = Depends(deps.get_db),
    user_data: UserData = Depends(require_current_user_with_email),
    principal: Principal = Depends(get_principal),
) -> score_calibration.ScoreCalibrationDetailWithScoreSetUrn:
    """
    Demote a score calibration from being the primary calibration for its associated score set.
    """
    save_to_logging_context({"requested_resource": urn, "resource_property": "primary"})

    item = (
        db.query(ScoreCalibration)
        .options(selectinload(ScoreCalibration.score_set).selectinload(ScoreSet.contributors))
        .where(ScoreCalibration.urn == urn)
        .one_or_none()
    )
    if not item:
        logger.debug("The requested score calibration does not exist", extra=logging_context())
        raise HTTPException(status_code=404, detail=f"score calibration with URN '{urn}' not found")

    # CHANGE_RANK admits score set contributors to community calibrations they may not READ. Only public
    # calibrations can be ranked, so asserting READ first refuses nothing legitimate and keeps this route
    # from returning, or describing, a calibration the caller cannot see.
    assert_permission(user_data, item, Action.READ)
    assert_permission(user_data, item, Action.CHANGE_RANK)

    if not item.primary:
        logger.debug("The requested score calibration is not primary", extra=logging_context())
        return _with_readable_replacement(item, principal, score_calibration.ScoreCalibrationDetailWithScoreSetUrn)

    demoted_calibration = demote_score_calibration_from_primary(db, item, user_data.user)
    db.commit()
    db.refresh(demoted_calibration)

    return _with_readable_replacement(
        demoted_calibration, principal, score_calibration.ScoreCalibrationDetailWithScoreSetUrn
    )


@router.post(
    "/{urn}/publish",
    response_model=score_calibration.ScoreCalibrationDetailWithScoreSetUrn,
    responses={**ACCESS_CONTROL_ERROR_RESPONSES, **BASE_400_RESPONSE},
)
def publish_score_calibration_route(
    *,
    urn: str,
    db: Session = Depends(deps.get_db),
    user_data: UserData = Depends(require_current_user_with_email),
    principal: Principal = Depends(get_principal),
) -> score_calibration.ScoreCalibrationDetailWithScoreSetUrn:
    """
    Publish a score calibration, making it publicly visible.

    The calibration's score set must already be published.
    """
    save_to_logging_context({"requested_resource": urn, "resource_property": "private"})

    item = (
        db.query(ScoreCalibration)
        .options(selectinload(ScoreCalibration.score_set).selectinload(ScoreSet.contributors))
        .where(ScoreCalibration.urn == urn)
        .one_or_none()
    )
    if not item:
        logger.debug("The requested score calibration does not exist", extra=logging_context())
        raise HTTPException(status_code=404, detail=f"score calibration with URN '{urn}' not found")

    assert_permission(user_data, item, Action.PUBLISH)

    if not item.private:
        logger.debug("The requested score calibration is already public", extra=logging_context())
        return _with_readable_replacement(item, principal, score_calibration.ScoreCalibrationDetailWithScoreSetUrn)

    if item.score_set.private:
        logger.debug(
            "Score calibrations associated with private score sets cannot be published", extra=logging_context()
        )
        raise HTTPException(
            status_code=400,
            detail="Score calibrations associated with private score sets cannot be published. First publish the score set, then calibrations.",
        )

    # Publishing is what supersedes the predecessor, and the right to supersede it can lapse after the draft is
    # created, as when its author stops being a contributor to the score set.
    predecessor = item.superseded_calibration
    if predecessor is not None:
        assert_permission(user_data, predecessor, Action.SUPERSEDE)

    # Publishing a replacement for the primary calibration promotes the replacement and demotes its predecessor,
    # so it needs the same rank permissions as promoting with demoteExistingPrimary.
    if predecessor is not None and predecessor.primary:
        assert_permission(user_data, item, Action.CHANGE_RANK)
        assert_permission(user_data, predecessor, Action.CHANGE_RANK)

        if item.research_use_only:
            logger.debug(
                "Research use only score calibrations cannot replace a primary calibration", extra=logging_context()
            )
            raise HTTPException(
                status_code=400, detail="Research use only score calibrations cannot replace a primary calibration"
            )

    item = publish_score_calibration(db, item, user_data.user)
    db.commit()
    db.refresh(item)

    return _with_readable_replacement(item, principal, score_calibration.ScoreCalibrationDetailWithScoreSetUrn)


@router.get(
    "/{urn}/functional-classifications/{classification_id}/variants",
    response_model=score_calibration.FunctionalClassificationVariants,
)
def get_functional_classification_variants(
    *,
    urn: str,
    classification_id: int,
    db: Session = Depends(deps.get_db),
    user_data: Optional[UserData] = Depends(get_current_user),
) -> score_calibration.FunctionalClassificationVariants:
    """
    Retrieve variants for a specific functional classification within a score calibration.

    Returns the list of variants whose scores fall within the functional classification's
    defined range or class. Use this endpoint when you need the full variant data for a
    specific classification — the main score set and calibration endpoints return only
    a `variant_count` summary for performance.
    """
    save_to_logging_context(
        {
            "requested_resource": urn,
            "requested_classification": classification_id,
            "resource_property": "variants",
        }
    )

    calibration = (
        db.query(ScoreCalibration)
        .options(selectinload(ScoreCalibration.score_set).selectinload(ScoreSet.contributors))
        .where(ScoreCalibration.urn == urn)
        .one_or_none()
    )
    if not calibration:
        logger.debug("The requested score calibration does not exist", extra=logging_context())
        raise HTTPException(status_code=404, detail=f"score calibration with URN '{urn}' not found")

    assert_permission(user_data, calibration, Action.READ)

    functional_classification = (
        db.query(ScoreCalibrationFunctionalClassification)
        .options(selectinload(ScoreCalibrationFunctionalClassification.variants))
        .filter(
            ScoreCalibrationFunctionalClassification.id == classification_id,
            ScoreCalibrationFunctionalClassification.calibration_id == calibration.id,
        )
        .one_or_none()
    )
    if not functional_classification:
        logger.debug("The requested functional classification does not exist", extra=logging_context())
        raise HTTPException(status_code=404, detail="The requested functional classification does not exist")

    return score_calibration.FunctionalClassificationVariants(
        functional_classification_id=functional_classification.id, variants=functional_classification.variants
    )


@router.get(
    "/{urn}/variants",
    response_model=list[score_calibration.FunctionalClassificationVariants],
)
def get_calibration_all_variants(
    *,
    urn: str,
    db: Session = Depends(deps.get_db),
    user_data: Optional[UserData] = Depends(get_current_user),
) -> list[score_calibration.FunctionalClassificationVariants]:
    """
    Retrieve all variants across all functional classifications for a score calibration.

    Returns a list of variant sets, one per functional classification. Use this endpoint
    when you need the full variant data for an entire calibration — the main score set and
    calibration endpoints return only a `variant_count` summary for performance.
    """
    save_to_logging_context({"requested_resource": urn, "resource_property": "variants"})

    calibration = (
        db.query(ScoreCalibration)
        .options(
            selectinload(ScoreCalibration.score_set).selectinload(ScoreSet.contributors),
            selectinload(ScoreCalibration.functional_classifications).selectinload(
                ScoreCalibrationFunctionalClassification.variants
            ),
        )
        .where(ScoreCalibration.urn == urn)
        .one_or_none()
    )
    if not calibration:
        logger.debug("The requested score calibration does not exist", extra=logging_context())
        raise HTTPException(status_code=404, detail=f"score calibration with URN '{urn}' not found")

    assert_permission(user_data, calibration, Action.READ)

    results = []
    for fc in calibration.functional_classifications:
        results.append(
            score_calibration.FunctionalClassificationVariants(functional_classification_id=fc.id, variants=fc.variants)
        )

    return results

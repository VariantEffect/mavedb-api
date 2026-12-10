"""SQLAlchemy model for variant score calibrations."""

from __future__ import annotations

from datetime import date, datetime
from typing import TYPE_CHECKING

from sqlalchemy import (
    Boolean,
    CheckConstraint,
    Column,
    Date,
    DateTime,
    Float,
    ForeignKey,
    Integer,
    String,
    func,
    select,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.ext.associationproxy import AssociationProxy, association_proxy
from sqlalchemy.orm import Mapped, column_property, mapped_column, relationship

from mavedb.db.base import Base
from mavedb.lib.urns import generate_calibration_urn
from mavedb.models.calibration_control import CalibrationControl
from mavedb.models.score_calibration_functional_classification import ScoreCalibrationFunctionalClassification
from mavedb.models.score_calibration_publication_identifier import ScoreCalibrationPublicationIdentifierAssociation

if TYPE_CHECKING:
    from mavedb.models.mondo_term import MondoTerm
    from mavedb.models.publication_identifier import PublicationIdentifier
    from mavedb.models.score_set import ScoreSet
    from mavedb.models.user import User


class ScoreCalibration(Base):
    """A mapping from a score set's functional scores to functional classifications and, optionally, clinical
    evidence strengths.

    Published calibrations can't be edited by their owners, so a correction is a new version. A calibration
    can name the published calibration in the same score set that it replaces (``superseded_calibration``,
    stored as ``replaces_id``). Each calibration has at most one replacement, so a calibration's versions
    form a chain.

    A replacement starts as a private draft and the older version is unaffected: it remains current, keeps
    primary status and still backs annotations. Publishing the replacement is the handover. From then on
    the older version has a published replacement (``has_published_replacement``): it no longer backs
    annotations or MaveMD's default call, can't be promoted to primary, and passes primary status to its
    replacement if it held it.

    A replaced version is frozen, even for admins, because annotations cite calibrations by URN and should
    keep meaning what they cited. The one change it allows is removing its controls
    (``remove_score_calibration_controls``), so protected health information found in an old version can
    still be deleted.

    ``superseding_calibration_urn`` names only a published replacement, so serializations that don't check
    READ never reveal a draft. The calibration and score set routes name a draft to callers who may read it, as
    score set supersession does.
    """

    __tablename__ = "score_calibrations"
    # TODO(#544): Add a partial unique index to enforce only one primary calibration per score set.

    __table_args__ = (
        CheckConstraint("replaces_id IS NULL OR replaces_id <> id", name="ck_score_calibrations_replaces_other"),
        # A primary calibration is always public, so finding one never needs to see private rows (#893).
        CheckConstraint('NOT ("primary" AND private)', name="ck_score_calibrations_primary_is_public"),
    )

    id: Mapped[int] = Column(Integer, primary_key=True)
    urn = Column(String(64), nullable=True, default=generate_calibration_urn, unique=True, index=True)

    score_set_id = Column(Integer, ForeignKey("scoresets.id"), index=True, nullable=False)
    score_set: Mapped["ScoreSet"] = relationship("ScoreSet", back_populates="score_calibrations")

    title = Column(String, nullable=False)
    research_use_only = Column(Boolean, nullable=False, default=False)
    primary: Mapped[bool] = Column(Boolean, nullable=False, default=False)
    investigator_provided: Mapped[bool] = Column(Boolean, nullable=False, default=False)
    private = Column(Boolean, nullable=False, default=True)
    notes = Column(String, nullable=True)

    baseline_score = Column(Float, nullable=True)
    baseline_score_description = Column(String, nullable=True)

    # MONDO-coded disease/disorder context. Non-nullable and defaulted to the generic "disease or disorder" term,
    # so every calibration carries a concept and consumers never branch on null.
    disease_term_id = Column(Integer, ForeignKey("mondo_terms.id"), nullable=False, index=True)
    disease_term: Mapped["MondoTerm"] = relationship("MondoTerm")

    # Submitter's affirmation that the control data contains no PHI. Tristate on purpose: None = not yet addressed,
    # False = explicitly declined, True = affirmed. Controls may be stored only while this is True; withdrawing it
    # deletes them (see lib.score_calibrations.require_phi_affirmation, #752).
    controls_not_phi = Column(Boolean, nullable=True)

    functional_classifications: Mapped[list["ScoreCalibrationFunctionalClassification"]] = relationship(
        "ScoreCalibrationFunctionalClassification",
        back_populates="calibration",
        cascade="all, delete-orphan",
    )

    # Ground-truth controls anchoring this calibration's thresholds. Separate from the per-bin ``variants`` on each
    # functional classification, which record score-range membership rather than known clinical significance
    # (see ``CalibrationControl``).
    controls: Mapped[list["CalibrationControl"]] = relationship(
        "CalibrationControl",
        back_populates="calibration",
        cascade="all, delete-orphan",
    )

    # Efficient count via correlated subquery — lets list/collection responses report how many
    # controls a calibration has without loading the control rows. Mirrors
    # ``ScoreCalibrationFunctionalClassification.variant_count``.
    controls_count: Mapped[int] = column_property(
        select(func.count(CalibrationControl.id))
        .where(CalibrationControl.calibration_id == id)
        .correlate_except(CalibrationControl)
        .scalar_subquery()
    )

    publication_identifier_associations: Mapped[list[ScoreCalibrationPublicationIdentifierAssociation]] = relationship(
        "ScoreCalibrationPublicationIdentifierAssociation",
        back_populates="score_calibration",
        cascade="all, delete-orphan",
    )
    publication_identifiers: AssociationProxy[list[PublicationIdentifier]] = association_proxy(
        "publication_identifier_associations",
        "publication",
    )

    calibration_metadata = Column(JSONB(none_as_null=True), nullable=True)

    superseded_calibration_id = Column(
        "replaces_id", Integer, ForeignKey("score_calibrations.id"), nullable=True, unique=True, index=True
    )
    superseded_calibration: Mapped[ScoreCalibration | None] = relationship(
        "ScoreCalibration", remote_side=[id], back_populates="superseding_calibration"
    )
    # passive_deletes="all": never null a replacement's link, so the foreign key refuses deleting a replaced version
    # by any path, not just delete_score_calibration.
    superseding_calibration: Mapped[ScoreCalibration | None] = relationship(
        "ScoreCalibration", back_populates="superseded_calibration", uselist=False, passive_deletes="all"
    )

    created_by_id = Column(Integer, ForeignKey("users.id"), index=True, nullable=False)
    created_by: Mapped["User"] = relationship("User", foreign_keys="ScoreCalibration.created_by_id")
    modified_by_id = Column(Integer, ForeignKey("users.id"), index=True, nullable=False)
    modified_by: Mapped["User"] = relationship("User", foreign_keys="ScoreCalibration.modified_by_id")
    creation_date = Column(Date, nullable=False, default=date.today)
    modification_date = Column(Date, nullable=False, default=date.today, onupdate=date.today)
    # When the calibration was published, by the database's clock as ValidTime rows are, so a point-in-time query
    # can compare the two. A version stopped being current when its successor was published. Null while private, and
    # for calibrations published before this was recorded, whose publication time is unknown.
    published_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    @property
    def superseded_calibration_urn(self) -> str | None:
        return self.superseded_calibration.urn if self.superseded_calibration is not None else None

    @property
    def published_date(self) -> date | None:
        # The day of published_at, matching the publishedDate that score sets and experiments expose.
        return self.published_at.date() if self.published_at is not None else None

    @property
    def has_published_replacement(self) -> bool:
        """Whether a published calibration has replaced this one. A draft replacement doesn't count until it's
        published, so until then this calibration keeps its standing."""
        successor = self.superseding_calibration
        return successor is not None and not successor.private

    @property
    def superseding_calibration_urn(self) -> str | None:
        # Names only a published replacement, so serializations that don't check READ never reveal a draft. The
        # calibration and score set routes name a draft for callers who may read it.
        successor = self.superseding_calibration
        return successor.urn if successor is not None and not successor.private else None

    def __repr__(self) -> str:  # pragma: no cover - repr utility
        return (
            f"<ScoreCalibration id={self.id} score_set_id={self.score_set_id} "
            f"title={self.title!r} primary={self.primary}>"
        )

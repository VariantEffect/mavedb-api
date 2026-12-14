from datetime import date
from typing import TYPE_CHECKING, Any, List, Optional

from sqlalchemy import Column, ColumnElement, Date, Enum, ForeignKey, Index, Integer, String, cast, func
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.ext.hybrid import hybrid_property
from sqlalchemy.orm import Mapped, relationship

from mavedb.db.base import Base
from mavedb.models.enums.submitted_level import SubmittedLevel

if TYPE_CHECKING:
    from .mapped_variant import MappedVariant
    from .mapping_record import MappingRecord
    from .score_set import ScoreSet


class Variant(Base):
    __tablename__ = "variants"

    id: Mapped[int] = Column(Integer, primary_key=True)

    urn = Column(String(64), index=True, nullable=True, unique=True)
    data = Column(JSONB, nullable=False)

    score_set_id: Mapped[int] = Column("scoreset_id", Integer, ForeignKey("scoresets.id"), index=True, nullable=False)
    # TODO examine if delete-orphan is necessary, explore cascade
    score_set: Mapped["ScoreSet"] = relationship(back_populates="variants")

    hgvs_nt = Column(String, nullable=True)
    hgvs_pro = Column(String, nullable=True)
    hgvs_splice = Column(String, nullable=True)

    pre_mapped_vrs: Optional[Any] = Column(JSONB(none_as_null=True), nullable=True)
    pre_mapped_vrs_digest = Column(String, nullable=True)
    pre_mapped_vrs_version = Column(String, nullable=True)
    # The coordinate type of the HGVS this was minted from, a submitted fact independent of the
    # mapper's own alignment layer (MappingRecord.assay_level).
    submitted_level = Column(
        Enum(
            SubmittedLevel,
            name="submitted_level",
            create_constraint=True,
            length=16,
            native_enum=False,
            validate_strings=True,
        ),
        nullable=True,
    )

    creation_date = Column(Date, nullable=False, default=date.today)
    modification_date = Column(Date, nullable=False, default=date.today, onupdate=date.today)

    mapped_variants: Mapped[List["MappedVariant"]] = relationship(
        back_populates="variant", cascade="all, delete-orphan"
    )

    mapping_records: Mapped[List["MappingRecord"]] = relationship(
        back_populates="variant", cascade="all, delete-orphan"
    )

    # Bidirectional relationship with ScoreCalibrationFunctionalClassification is left
    # purposefully undefined for performance reasons.

    __table_args__ = (
        # Target of mapping_records' composite (variant_id, score_set_id) foreign key. The records
        # carry their score set so an RLS policy can check it without joining through variants (#833).
        Index("uq_variants_id_scoreset", id, score_set_id, unique=True),
        # The VRS identifier lookup queries this directly (#872).
        Index("ix_variants_pre_mapped_vrs_digest", pre_mapped_vrs_digest),
    )

    @hybrid_property
    def variant_number(self) -> Optional[int]:
        """The integer after '#' in the URN, which orders a score set's variants."""
        return int(self.urn.split("#")[1]) if self.urn else None

    @variant_number.inplace.expression
    @classmethod
    def _variant_number_expression(cls) -> ColumnElement[int]:
        # Order by this expression rather than restating it: the index below serves only an identical one.
        return cast(func.split_part(cls.urn, "#", 2), Integer)


# Serves ordering a score set's variants by number, so deep pages of a large score set skip the full sort.
# Including urn lets a page's ids come from an index-only scan: Postgres won't use one for an expression
# index unless the expression's columns are in the index too.
# TODO(#939): index a stored variant_number column instead, which needs no INCLUDE.
Index(
    "ix_variants_scoreset_number_covering",
    Variant.score_set_id,
    Variant.variant_number,
    Variant.id,
    postgresql_include=["urn"],
)

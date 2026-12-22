from datetime import date
from typing import TYPE_CHECKING, List

from sqlalchemy import Boolean, CheckConstraint, Column, Date, ForeignKey, Integer, String, UniqueConstraint
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, relationship
from sqlalchemy.schema import Table

from mavedb.db.base import Base
from mavedb.lib.temp_urns import generate_temp_urn

from .contributor import Contributor
from .doi_identifier import ExperimentSetDoiIdentifier
from .legacy_keyword import LegacyKeyword
from .raw_read_identifier import ExperimentSetRawReadIdentifier
from .user import User

if TYPE_CHECKING:
    from mavedb.models.experiment import Experiment

experiment_sets_contributors_association_table = Table(
    "experiment_set_contributors",
    Base.metadata,
    Column("experiment_set_id", ForeignKey("experiment_sets.id"), primary_key=True),
    Column("contributor_id", ForeignKey("contributors.id"), primary_key=True, index=True),
)


experiment_sets_legacy_keywords_association_table = Table(
    "experiment_set_keywords",
    Base.metadata,
    Column("experiment_set_id", ForeignKey("experiment_sets.id"), primary_key=True),
    Column("keyword_id", ForeignKey("keywords.id"), primary_key=True),
)


class ExperimentSet(Base):
    __tablename__ = "experiment_sets"
    __table_args__ = (
        CheckConstraint("private = (published_date IS NULL)", name="ck_experiment_sets_private_until_published"),
        # The target of fk_experiments_public_experiment_set.
        UniqueConstraint("id", "private", name="uq_experiment_sets_id_private"),
    )

    id = Column(Integer, primary_key=True)

    urn = Column(String(64), nullable=True, default=generate_temp_urn, unique=True, index=True)
    extra_metadata = Column(JSONB, nullable=False)

    private = Column(Boolean, nullable=False, default=True)
    approved = Column(Boolean, nullable=False, default=False)
    published_date = Column(Date, nullable=True)
    processing_state = Column(String, nullable=True)

    # TODO(#980): Remove this obsolete column.
    num_experiments = Column(Integer, nullable=False, default=0)
    experiments: Mapped[List["Experiment"]] = relationship(
        back_populates="experiment_set", cascade="all, delete-orphan", foreign_keys="Experiment.experiment_set_id"
    )

    created_by_id = Column(Integer, ForeignKey("users.id"), index=True, nullable=True)
    created_by: Mapped[User] = relationship("User", foreign_keys="ExperimentSet.created_by_id")
    modified_by_id = Column(Integer, ForeignKey("users.id"), index=True, nullable=True)
    modified_by: Mapped[User] = relationship("User", foreign_keys="ExperimentSet.modified_by_id")
    creation_date = Column(Date, nullable=False, default=date.today)
    modification_date = Column(Date, nullable=False, default=date.today, onupdate=date.today)

    keyword_objs: Mapped[list[LegacyKeyword]] = relationship(
        "LegacyKeyword", secondary=experiment_sets_legacy_keywords_association_table, backref="experiment_sets"
    )
    contributors: Mapped[list["Contributor"]] = relationship(
        "Contributor", secondary=experiment_sets_contributors_association_table, backref="experiment_sets"
    )
    doi_identifiers: Mapped[list[ExperimentSetDoiIdentifier]] = relationship(
        cascade="all, delete-orphan", order_by=ExperimentSetDoiIdentifier.identifier
    )
    raw_read_identifiers: Mapped[list[ExperimentSetRawReadIdentifier]] = relationship(
        cascade="all, delete-orphan", order_by=ExperimentSetRawReadIdentifier.identifier
    )

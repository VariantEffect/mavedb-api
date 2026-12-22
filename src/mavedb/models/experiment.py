from datetime import date
from typing import TYPE_CHECKING, List, Optional

from sqlalchemy import (
    Boolean,
    CheckConstraint,
    Column,
    Computed,
    Date,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    Integer,
    String,
    UniqueConstraint,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.event import listens_for
from sqlalchemy.ext.associationproxy import AssociationProxy, association_proxy
from sqlalchemy.orm import Mapped, relationship
from sqlalchemy.schema import Table

from mavedb.db.base import Base
from mavedb.lib.temp_urns import generate_temp_urn
from mavedb.models.contributor import Contributor
from mavedb.models.controlled_keyword import ControlledKeyword
from mavedb.models.doi_identifier import ExperimentDoiIdentifier
from mavedb.models.experiment_controlled_keyword import (
    ExperimentControlledKeywordAssociation,
)
from mavedb.models.experiment_publication_identifier import (
    ExperimentPublicationIdentifierAssociation,
)
from mavedb.models.experiment_set import ExperimentSet
from mavedb.models.legacy_keyword import LegacyKeyword
from mavedb.models.publication_identifier import PublicationIdentifier
from mavedb.models.raw_read_identifier import ExperimentRawReadIdentifier
from mavedb.models.user import User

if TYPE_CHECKING:
    from mavedb.models.collection import Collection
    from mavedb.models.score_set import ScoreSet

experiments_contributors_association_table = Table(
    "experiment_contributors",
    Base.metadata,
    Column("experiment_id", ForeignKey("experiments.id"), primary_key=True),
    Column("contributor_id", ForeignKey("contributors.id"), primary_key=True, index=True),
)

experiments_legacy_keywords_association_table = Table(
    "experiment_keywords",
    Base.metadata,
    Column("experiment_id", ForeignKey("experiments.id"), primary_key=True),
    Column("keyword_id", ForeignKey("keywords.id"), primary_key=True),
)


class Experiment(Base):
    __tablename__ = "experiments"
    __table_args__ = (
        CheckConstraint("private = (published_date IS NULL)", name="ck_experiments_private_until_published"),
        # The target of fk_scoresets_public_experiment.
        UniqueConstraint("id", "private", name="uq_experiments_id_private"),
        # False once the experiment is public and null while it's private. A foreign key with a null column isn't
        # checked, so the key below requires a public experiment set only of a public experiment (#893).
        Column(
            "experiment_set_must_be_public",
            Boolean,
            Computed("CASE WHEN private THEN NULL ELSE false END", persisted=True),
        ),
        # Deferred, so publishing can update the experiment and its experiment set in any order within one transaction.
        ForeignKeyConstraint(
            ["experiment_set_id", "experiment_set_must_be_public"],
            ["experiment_sets.id", "experiment_sets.private"],
            name="fk_experiments_public_experiment_set",
            deferrable=True,
            initially="DEFERRED",
        ),
        # An experiment set holds at most one meta-analysis experiment (generate_experiment_urn gives it -0). The
        # index holds that across experiments the caller can't see (#879).
        Index(
            "ix_experiments_meta_analysis_experiment_set_id",
            "experiment_set_id",
            unique=True,
            postgresql_where=text("is_meta_analysis"),
        ),
    )
    # The generated column exists only for the foreign key, so the ORM never loads or writes it.
    __mapper_args__ = {"exclude_properties": ["experiment_set_must_be_public"]}

    id = Column(Integer, primary_key=True)

    urn = Column(String(64), nullable=True, default=generate_temp_urn, unique=True, index=True)
    title = Column(String, nullable=False)
    short_description = Column(String, nullable=False)
    abstract_text = Column(String, nullable=False)
    method_text = Column(String, nullable=False)
    extra_metadata = Column(JSONB, nullable=False)
    external_links = Column(JSONB, nullable=False, default={})

    private = Column(Boolean, nullable=False, default=True)
    is_meta_analysis = Column(Boolean, nullable=False, default=False, server_default="false")
    approved = Column(Boolean, nullable=False, default=False)
    published_date = Column(Date, nullable=True)
    processing_state = Column(String, nullable=True)

    # TODO(#980): Remove this obsolete column.
    num_score_sets = Column("num_scoresets", Integer, nullable=False, default=0)
    score_sets: Mapped[List["ScoreSet"]] = relationship(
        back_populates="experiment", cascade="all, delete-orphan", foreign_keys="ScoreSet.experiment_id"
    )

    # View-only back-references to collections (actual relationship managed on Collection side)
    collections: Mapped[list["Collection"]] = relationship(
        "Collection",
        secondary="collection_experiments",
        viewonly=True,
    )
    official_collections: Mapped[list["Collection"]] = relationship(
        "Collection",
        secondary="collection_experiments",
        primaryjoin="Experiment.id == collection_experiments.c.experiment_id",
        secondaryjoin="and_(collection_experiments.c.collection_id == Collection.id, Collection.badge_name != None)",
        viewonly=True,
    )

    experiment_set_id = Column(Integer, ForeignKey("experiment_sets.id"), index=True, nullable=True)
    experiment_set: Mapped[Optional[ExperimentSet]] = relationship(
        back_populates="experiments", foreign_keys=[experiment_set_id]
    )

    created_by_id = Column(Integer, ForeignKey("users.id"), index=True, nullable=True)
    created_by: Mapped[User] = relationship("User", foreign_keys="Experiment.created_by_id")
    modified_by_id = Column(Integer, ForeignKey("users.id"), index=True, nullable=True)
    modified_by: Mapped[User] = relationship("User", foreign_keys="Experiment.modified_by_id")
    creation_date = Column(Date, nullable=False, default=date.today)
    modification_date = Column(Date, nullable=False, default=date.today, onupdate=date.today)
    contributors: Mapped[list["Contributor"]] = relationship(
        "Contributor",
        secondary=experiments_contributors_association_table,
        backref="experiments",
    )
    keyword_objs: Mapped[list["ExperimentControlledKeywordAssociation"]] = relationship(
        back_populates="experiment", cascade="all, delete-orphan"
    )
    legacy_keyword_objs: Mapped[list[LegacyKeyword]] = relationship(
        "LegacyKeyword",
        secondary=experiments_legacy_keywords_association_table,
        backref="experiments",
    )
    doi_identifiers: Mapped[list[ExperimentDoiIdentifier]] = relationship(
        cascade="all, delete-orphan", order_by=ExperimentDoiIdentifier.identifier
    )
    publication_identifier_associations: Mapped[list[ExperimentPublicationIdentifierAssociation]] = relationship(
        "ExperimentPublicationIdentifierAssociation",
        back_populates="experiment",
        cascade="all, delete-orphan",
    )
    publication_identifiers: AssociationProxy[List[PublicationIdentifier]] = association_proxy(
        "publication_identifier_associations",
        "publication",
    )

    raw_read_identifiers: Mapped[list[ExperimentRawReadIdentifier]] = relationship(
        cascade="all, delete-orphan", order_by=ExperimentRawReadIdentifier.identifier
    )

    # Unfortunately, we can't use association_proxy here, because in spite of what the documentation seems to imply, it
    # doesn't check for a pre-existing keyword with the same text.
    # keywords = association_proxy('keyword_objs', 'text', creator=lambda text: Keyword(text=text))

    # _updated_keywords: list[str] = None
    # _updated_doi_identifiers: list[str] = None

    @property
    # Original codes. Not sure this part.
    # def keywords(self) -> Dict[str, ControlledKeyword]:
    # Dict[str, ControlledKeyword] gets error Incompatible return value type in mypy
    def keywords(self) -> list[dict]:
        keyword_objs = self.keyword_objs or []
        keywords = []
        for keyword_assoc in keyword_objs:
            controlled_keyword = keyword_assoc.controlled_keyword
            keywords.append(
                {
                    "keyword": {
                        "key": controlled_keyword.key,
                        "label": controlled_keyword.label,
                        "system": controlled_keyword.system,
                        "code": controlled_keyword.code,
                        "version": controlled_keyword.version,
                        "special": controlled_keyword.special,
                        "description": controlled_keyword.description,
                    },
                    "description": keyword_assoc.description,
                }
            )
        return keywords

    @property
    def legacy_keywords(self) -> list[str]:
        legacy_keyword_objs = self.legacy_keyword_objs or []
        return [keyword_obj.text for keyword_obj in legacy_keyword_objs if keyword_obj.text is not None]

    def set_legacy_keywords(self, db, keywords: Optional[list[str]]):
        if keywords:
            self.keyword_objs = [self._find_or_create_legacy_keyword(db, text) for text in keywords]
        else:
            self.keyword_objs = []

    def set_keywords(self, db, keywords: list):
        if keywords:
            self.keyword_objs = [
                ExperimentControlledKeywordAssociation(
                    experiment=self,
                    controlled_keyword=self._find_keyword(
                        db,
                        keyword_obj.keyword.key,
                        keyword_obj.keyword.label,
                        keyword_obj.keyword.code,
                    ),
                    description=keyword_obj.description,
                )
                for keyword_obj in keywords
            ]
        else:
            self.keyword_objs = []

    # See https://gist.github.com/tachyondecay/e0fe90c074d6b6707d8f1b0b1dcc8e3a
    # @keywords.setter
    # async def set_keywords(self, db, keywords: list[str]):
    #     self._keyword_objs = [await self._find_or_create_keyword(text) for text in keywords]

    def _find_or_create_legacy_keyword(self, db, keyword_text):
        keyword_obj = db.query(LegacyKeyword).filter(LegacyKeyword.text == keyword_text).one_or_none()
        if not keyword_obj:
            keyword_obj = LegacyKeyword(text=keyword_text)
        return keyword_obj

    def _find_keyword(self, db, key: str, label: str, code: Optional[str]):
        query = (
            db.query(ControlledKeyword).filter(ControlledKeyword.key == key).filter(ControlledKeyword.label == label)
        )
        if code:
            query = query.filter(ControlledKeyword.code == code)
        controlled_keyword_obj = query.one_or_none()
        if controlled_keyword_obj is None:
            raise ValueError(f"Unknown keyword {key}:{label}")
        return controlled_keyword_obj


@listens_for(Experiment, "before_insert")
def create_parent_object(mapper, connect, target):
    if target.experiment_set_id is None:
        target.experiment_set = ExperimentSet(
            extra_metadata={},
            num_experiments=1,
            created_by=target.created_by,
            modified_by=target.modified_by,
            contributors=target.contributors,
        )

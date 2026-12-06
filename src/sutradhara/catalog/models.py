"""SQLAlchemy 2.0 declarative models for the catalog.

Catalog tables described in docs/reference-database-schema.md:
  - logical_asset  (content-addressed; PK is the SHA-256 itself)
  - backend        (registered storage backends)
  - copy           (one row per realization of an asset on a backend)

Pool membership and archive bundle tables are layered on this base as the
archive path moves from scenario-era routing tags to explicit storage pools.
"""

from __future__ import annotations

import datetime as dt
from typing import Any, cast

from sqlalchemy import (
    DDL,
    JSON,
    BigInteger,
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    LargeBinary,
    String,
    Table,
    Text,
    UniqueConstraint,
    event,
    text,
)
from sqlalchemy.orm import (
    DeclarativeBase,
    Mapped,
    mapped_column,
    relationship,
)

from sutradhara.catalog.types import (
    ArrangementStatus,
    AssetValidity,
    BackendKind,
    BackendTier,
    CopyHealth,
    CopySource,
    IngestDisposition,
    IntakeFixityOrigin,
    IntakeSourceKind,
    IntakeStatus,
    IntegrityHashProvenance,
    MediaKind,
    RetentionState,
    SubmissionStatus,
    implementation_family_for_kind,
)


def _utcnow() -> dt.datetime:
    return dt.datetime.now(dt.UTC)


class Base(DeclarativeBase):
    """Declarative base for all catalog ORM models."""


class LogicalAsset(Base):
    """A content-addressed logical asset.

    The primary key is the SHA-256 of the asset's bytes — there is no
    surrogate ID. Same hash means same row (full deduplication, per
    docs/architecture-overview.md).
    """

    __tablename__ = "logical_asset"
    __table_args__ = (
        CheckConstraint(
            "validity IN ('ok', 'suspect', 'unvalidated')",
            name="ck_logical_asset_validity",
        ),
    )

    content_sha256: Mapped[bytes] = mapped_column(LargeBinary(32), primary_key=True)
    size_bytes: Mapped[int] = mapped_column(BigInteger, nullable=False)
    first_seen_at: Mapped[dt.datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utcnow
    )

    # Non-authoritative ergonomic metadata.
    human_label: Mapped[str | None] = mapped_column(String(512), nullable=True)
    media_kind: Mapped[MediaKind | None] = mapped_column(String(32), nullable=True)
    media_info: Mapped[dict[str, Any] | None] = mapped_column(JSON, nullable=True)
    validity: Mapped[AssetValidity] = mapped_column(
        String(32), nullable=False, default=AssetValidity.UNVALIDATED
    )
    validity_note: Mapped[str | None] = mapped_column(Text, nullable=True)
    rejected_at: Mapped[dt.datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    rejected_by: Mapped[str | None] = mapped_column(String(256), nullable=True)
    rejection_reason: Mapped[str | None] = mapped_column(Text, nullable=True)

    copies: Mapped[list[Copy]] = relationship(
        back_populates="logical_asset",
        cascade="all, delete-orphan",
        lazy="selectin",
    )
    ingest_items: Mapped[list[IngestItem]] = relationship(
        back_populates="logical_asset",
        lazy="selectin",
    )
    virtual_members: Mapped[list[VirtualArrangementMember]] = relationship(
        back_populates="logical_asset",
        lazy="selectin",
    )

    def __repr__(self) -> str:
        return (
            f"<LogicalAsset hash={self.content_sha256.hex()[:12]}… "
            f"size={self.size_bytes} copies={len(self.copies)}>"
        )


class Intake(Base):
    """A completed landing batch admitted through explicit intake registration.

    Intake treats an `intake.json` sentinel as the boundary between
    receiving and verifying. A quarantined intake records the failed batch but
    does not register any `ingest_item` rows.
    """

    __tablename__ = "intake"
    __table_args__ = (
        CheckConstraint(
            "source_kind IN ('card', 'drive', 'upload', 'handoff', 'download', 'other', 'share')",
            name="ck_intake_source_kind",
        ),
        CheckConstraint(
            "fixity_origin IN ('landed_read', 'legacy_unknown', 'receive_readback')",
            name="ck_intake_fixity_origin",
        ),
        CheckConstraint(
            "status IN ('receiving', 'verifying', 'quarantined', 'registered')",
            name="ck_intake_status",
        ),
        CheckConstraint(
            "retention_state IN ('held', 'released', 'tombstoned', 'abandoned', 'purged', "
            "'handed_over', 'handover_unresolved')",
            name="ck_intake_retention_state",
        ),
        CheckConstraint("skipped_count >= 0", name="ck_intake_skipped_count"),
        CheckConstraint(
            "(staging_tombstoned_at IS NULL AND staging_tombstone_path IS NULL) OR "
            "(staging_tombstoned_at IS NOT NULL AND staging_tombstone_path IS NOT NULL)",
            name="ck_intake_tombstone_pair",
        ),
        CheckConstraint(
            "retention_state != 'tombstoned' OR "
            "(staging_tombstoned_at IS NOT NULL AND staging_tombstone_path IS NOT NULL)",
            name="ck_intake_tombstoned_state",
        ),
        CheckConstraint(
            "retention_state != 'purged' OR staging_deleted_at IS NOT NULL",
            name="ck_intake_purged_state",
        ),
    )

    intake_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    skipped_count: Mapped[int | None] = mapped_column(Integer, nullable=True)
    handover_team_root: Mapped[str | None] = mapped_column(Text, nullable=True)
    operator: Mapped[str] = mapped_column(String(128), nullable=False)
    source_kind: Mapped[IntakeSourceKind] = mapped_column(String(32), nullable=False)
    fixity_origin: Mapped[IntakeFixityOrigin] = mapped_column(
        String(32),
        nullable=False,
        default=IntakeFixityOrigin.LEGACY_UNKNOWN,
        server_default="legacy_unknown",
    )
    source_ref: Mapped[str | None] = mapped_column(String(1024), nullable=True)
    card_id: Mapped[str | None] = mapped_column(String(128), nullable=True, index=True)
    device_id: Mapped[str | None] = mapped_column(String(256), nullable=True)
    artifactclass: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    label: Mapped[str | None] = mapped_column(String(512), nullable=True)
    manifest_path: Mapped[str | None] = mapped_column(String(2048), nullable=True)
    manifest_digest: Mapped[str | None] = mapped_column(String(64), nullable=True)
    requested_profile: Mapped[str | None] = mapped_column(String(128), nullable=True)
    status: Mapped[IntakeStatus] = mapped_column(
        String(32), nullable=False, default=IntakeStatus.RECEIVING
    )
    created_at: Mapped[dt.datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utcnow
    )
    updated_at: Mapped[dt.datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utcnow
    )
    registered_at: Mapped[dt.datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    quarantined_at: Mapped[dt.datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    # When this delivery's receive first started, in UTC; NULL when no source
    # of it could be counted. Written once, by registration or the catch-up.
    receive_started_at: Mapped[dt.datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    retention_state: Mapped[RetentionState] = mapped_column(
        String(32), nullable=False, default=RetentionState.HELD, server_default="held"
    )
    released_at: Mapped[dt.datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    release_policy_fingerprint: Mapped[str | None] = mapped_column(String(67), nullable=True)
    staging_tombstoned_at: Mapped[dt.datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    staging_tombstone_path: Mapped[str | None] = mapped_column(String(2048), nullable=True)
    staging_deleted_at: Mapped[dt.datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )

    items: Mapped[list[IngestItem]] = relationship(
        back_populates="intake",
        cascade="all, delete-orphan",
        lazy="selectin",
        foreign_keys="IngestItem.intake_id",
    )

    def __repr__(self) -> str:
        return (
            f"<Intake id={self.intake_id!r} source_kind={self.source_kind!r} "
            f"status={self.status!r}>"
        )


class IngestItem(Base):
    """One occurrence of a logical asset within an intake.

    Occurrence identity stays separate from content identity: two card intakes
    may carry the same bytes and still deserve separate provenance rows.
    """

    __tablename__ = "ingest_item"
    __table_args__ = (
        CheckConstraint(
            "disposition IN ('new', 'known_durable', 'known_under_durable', "
            "'reverified', 'legacy_unknown')",
            name="ck_ingest_item_disposition",
        ),
        UniqueConstraint(
            "intake_id",
            "as_received_path",
            name="uq_ingest_item_intake_as_received_path",
        ),
        Index(
            "ix_ingest_item_intake_hash",
            "intake_id",
            "logical_asset_hash",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    intake_id: Mapped[str] = mapped_column(
        String(128),
        ForeignKey("intake.intake_id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    logical_asset_hash: Mapped[bytes] = mapped_column(
        LargeBinary(32),
        ForeignKey("logical_asset.content_sha256", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    as_received_path: Mapped[str] = mapped_column(String(2048), nullable=False)
    virtual_path: Mapped[str] = mapped_column(String(2048), nullable=False)
    st_dev: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    st_ino: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    size_bytes: Mapped[int] = mapped_column(BigInteger, nullable=False)
    artifactclass: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    disposition: Mapped[IngestDisposition] = mapped_column(
        String(32),
        nullable=False,
        default=IngestDisposition.LEGACY_UNKNOWN,
        server_default=IngestDisposition.LEGACY_UNKNOWN.value,
    )
    disposition_evaluated_at: Mapped[dt.datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    disposition_policy_generation: Mapped[str | None] = mapped_column(String(128), nullable=True)
    disposition_evidence: Mapped[dict[str, Any] | None] = mapped_column(JSON, nullable=True)
    prior_intake_id: Mapped[str | None] = mapped_column(
        String(128),
        ForeignKey("intake.intake_id"),
        nullable=True,
        index=True,
    )
    item_metadata: Mapped[dict[str, Any]] = mapped_column(
        "metadata",
        JSON,
        nullable=False,
        default=dict,
    )
    created_at: Mapped[dt.datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utcnow
    )

    intake: Mapped[Intake] = relationship(back_populates="items", foreign_keys=[intake_id])
    logical_asset: Mapped[LogicalAsset] = relationship(back_populates="ingest_items")
    derived_from_edges: Mapped[list[AssetDerivation]] = relationship(
        back_populates="derived_item",
        cascade="all, delete-orphan",
        foreign_keys="AssetDerivation.derived_item_id",
        lazy="selectin",
    )
    source_for_edges: Mapped[list[AssetDerivation]] = relationship(
        back_populates="source_item",
        cascade="all, delete-orphan",
        foreign_keys="AssetDerivation.source_item_id",
        lazy="selectin",
    )

    def __repr__(self) -> str:
        return f"<IngestItem id={self.id} intake={self.intake_id!r} path={self.as_received_path!r}>"


class AssetDerivation(Base):
    """A provenance edge from one ingested occurrence to a derived occurrence."""

    __tablename__ = "asset_derivation"
    __table_args__ = (
        UniqueConstraint(
            "derived_item_id",
            "source_item_id",
            "kind",
            name="uq_asset_derivation_derived_source_kind",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    derived_item_id: Mapped[int] = mapped_column(
        Integer,
        ForeignKey("ingest_item.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    source_item_id: Mapped[int] = mapped_column(
        Integer,
        ForeignKey("ingest_item.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    kind: Mapped[str] = mapped_column(String(64), nullable=False)
    created_at: Mapped[dt.datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utcnow
    )

    derived_item: Mapped[IngestItem] = relationship(
        back_populates="derived_from_edges",
        foreign_keys=[derived_item_id],
    )
    source_item: Mapped[IngestItem] = relationship(
        back_populates="source_for_edges",
        foreign_keys=[source_item_id],
    )

    def __repr__(self) -> str:
        return (
            f"<AssetDerivation source_item={self.source_item_id} "
            f"derived_item={self.derived_item_id} kind={self.kind!r}>"
        )


class Arrangement(Base):
    """Mutable pre-archive namespace over registered master ingest items."""

    __tablename__ = "arrangement"
    __table_args__ = (
        CheckConstraint(
            "status IN ('draft', 'pending_derivatives', 'ready', 'submitted', 'abandoned')",
            name="ck_arrangement_status",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    label: Mapped[str] = mapped_column(String(512), nullable=False)
    intake_id: Mapped[str] = mapped_column(
        String(128),
        ForeignKey("intake.intake_id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    artifactclass: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    status: Mapped[ArrangementStatus] = mapped_column(
        String(32), nullable=False, default=ArrangementStatus.DRAFT, index=True
    )
    submission_id: Mapped[str | None] = mapped_column(
        String(64),
        ForeignKey(
            "submission.id",
            ondelete="SET NULL",
            name="fk_arrangement_submission_id",
            use_alter=True,
        ),
        nullable=True,
        index=True,
    )
    cloned_from_arrangement_id: Mapped[int | None] = mapped_column(
        Integer,
        ForeignKey(
            "arrangement.id",
            ondelete="SET NULL",
            name="fk_arrangement_cloned_from_arrangement_id",
            use_alter=True,
        ),
        nullable=True,
        index=True,
    )
    created_at: Mapped[dt.datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utcnow
    )
    updated_at: Mapped[dt.datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utcnow
    )
    submitted_at: Mapped[dt.datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    intake: Mapped[Intake] = relationship()
    members: Mapped[list[ArrangementMember]] = relationship(
        back_populates="arrangement",
        cascade="all, delete-orphan",
        lazy="selectin",
        order_by="ArrangementMember.member_path",
    )

    def __repr__(self) -> str:
        return f"<Arrangement id={self.id} intake={self.intake_id!r} status={self.status!r}>"


class ArrangementMember(Base):
    """One arranged archive entry in a draft arrangement."""

    __tablename__ = "arrangement_member"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    arrangement_id: Mapped[int] = mapped_column(
        Integer,
        ForeignKey("arrangement.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    ingest_item_id: Mapped[int] = mapped_column(
        Integer,
        ForeignKey("ingest_item.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    member_path: Mapped[str] = mapped_column(String(2048), nullable=False)
    excluded: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    created_at: Mapped[dt.datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utcnow
    )
    updated_at: Mapped[dt.datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utcnow
    )

    arrangement: Mapped[Arrangement] = relationship(back_populates="members")
    ingest_item: Mapped[IngestItem] = relationship()

    def __repr__(self) -> str:
        return (
            f"<ArrangementMember arrangement={self.arrangement_id} "
            f"path={self.member_path!r} excluded={self.excluded}>"
        )


class Submission(Base):
    """Frozen source-map payload emitted by arrangement submit."""

    __tablename__ = "submission"
    __table_args__ = (
        CheckConstraint(
            "status IN ('pending_archive', 'accumulated', 'archived')",
            name="ck_submission_status",
        ),
        UniqueConstraint("arrangement_id", name="uq_submission_arrangement_id"),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    arrangement_id: Mapped[int] = mapped_column(
        Integer,
        ForeignKey("arrangement.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    artifactclass: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    source_map_path: Mapped[str] = mapped_column(String(4096), nullable=False)
    manifest_digest: Mapped[str] = mapped_column(String(64), nullable=False)
    member_count: Mapped[int] = mapped_column(Integer, nullable=False)
    status: Mapped[SubmissionStatus] = mapped_column(
        String(32), nullable=False, default=SubmissionStatus.PENDING_ARCHIVE, index=True
    )
    archived_at: Mapped[dt.datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    submitted_by: Mapped[str] = mapped_column(String(256), nullable=False)
    submitted_at: Mapped[dt.datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utcnow
    )

    arrangement: Mapped[Arrangement] = relationship(foreign_keys=[arrangement_id])
    members: Mapped[list[SubmissionMember]] = relationship(
        back_populates="submission",
        cascade="all, delete-orphan",
        lazy="selectin",
        order_by="SubmissionMember.ord",
    )

    def __repr__(self) -> str:
        return (
            f"<Submission id={self.id!r} arrangement={self.arrangement_id} status={self.status!r}>"
        )


class SubmissionMember(Base):
    """DB-queryable mirror of one immutable source-map row."""

    __tablename__ = "submission_member"
    __table_args__ = (
        UniqueConstraint(
            "submission_id",
            "archive_path",
            name="uq_submission_member_submission_archive_path",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    submission_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("submission.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    ingest_item_id: Mapped[int | None] = mapped_column(
        Integer,
        ForeignKey("ingest_item.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    archive_path: Mapped[str] = mapped_column(String(2048), nullable=False)
    source_path: Mapped[str] = mapped_column(String(4096), nullable=False, index=True)
    sha256: Mapped[bytes] = mapped_column(LargeBinary(32), nullable=False)
    size_bytes: Mapped[int] = mapped_column(BigInteger, nullable=False)
    ord: Mapped[int] = mapped_column(Integer, nullable=False)

    submission: Mapped[Submission] = relationship(back_populates="members")
    ingest_item: Mapped[IngestItem | None] = relationship()


Index(
    "uq_arrangement_member_path_active",
    ArrangementMember.arrangement_id,
    ArrangementMember.member_path,
    unique=True,
    sqlite_where=ArrangementMember.excluded.is_(False),
    postgresql_where=ArrangementMember.excluded.is_(False),
)


class VirtualArrangement(Base):
    """A permanently mutable organizational view over archived logical assets."""

    __tablename__ = "virtual_arrangement"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    name: Mapped[str] = mapped_column(String(512), unique=True, nullable=False)
    description: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_by: Mapped[str] = mapped_column(String(256), nullable=False)
    created_at: Mapped[dt.datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utcnow
    )
    updated_at: Mapped[dt.datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utcnow
    )

    members: Mapped[list[VirtualArrangementMember]] = relationship(
        back_populates="view",
        cascade="all, delete-orphan",
        lazy="selectin",
        order_by="VirtualArrangementMember.path",
    )
    history: Mapped[list[VirtualArrangementHistory]] = relationship(
        back_populates="view",
        lazy="selectin",
    )

    def __repr__(self) -> str:
        return f"<VirtualArrangement id={self.id} name={self.name!r}>"


class VirtualArrangementMember(Base):
    """One archived asset placed at a virtual path within one view."""

    __tablename__ = "virtual_arrangement_member"
    __table_args__ = (
        UniqueConstraint(
            "va_id",
            "logical_asset_hash",
            "artifactclass",
            name="uq_virtual_arrangement_member_asset_class",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    va_id: Mapped[int] = mapped_column(
        Integer,
        ForeignKey("virtual_arrangement.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    logical_asset_hash: Mapped[bytes] = mapped_column(
        LargeBinary(32),
        ForeignKey("logical_asset.content_sha256", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    artifactclass: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    path: Mapped[str] = mapped_column(String(2048), nullable=False)
    excluded: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    added_by: Mapped[str] = mapped_column(String(256), nullable=False)
    added_at: Mapped[dt.datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utcnow
    )
    updated_at: Mapped[dt.datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utcnow
    )

    view: Mapped[VirtualArrangement] = relationship(back_populates="members")
    logical_asset: Mapped[LogicalAsset] = relationship(back_populates="virtual_members")
    history: Mapped[list[VirtualArrangementHistory]] = relationship(
        back_populates="member",
        lazy="selectin",
    )

    def __repr__(self) -> str:
        return (
            f"<VirtualArrangementMember va={self.va_id} "
            f"asset={self.logical_asset_hash.hex()[:12]} class={self.artifactclass!r} "
            f"path={self.path!r} excluded={self.excluded}>"
        )


class VirtualArrangementHistory(Base):
    """Append-only audit row for virtual arrangement path moves."""

    __tablename__ = "virtual_arrangement_history"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    va_id: Mapped[int] = mapped_column(
        Integer,
        ForeignKey("virtual_arrangement.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    va_member_id: Mapped[int | None] = mapped_column(
        Integer,
        ForeignKey("virtual_arrangement_member.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    logical_asset_hash: Mapped[bytes] = mapped_column(
        LargeBinary(32),
        ForeignKey("logical_asset.content_sha256", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    artifactclass: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    old_path: Mapped[str] = mapped_column(String(2048), nullable=False)
    new_path: Mapped[str] = mapped_column(String(2048), nullable=False)
    actor: Mapped[str] = mapped_column(String(256), nullable=False)
    changed_at: Mapped[dt.datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utcnow
    )

    view: Mapped[VirtualArrangement] = relationship(back_populates="history")
    member: Mapped[VirtualArrangementMember | None] = relationship(back_populates="history")
    logical_asset: Mapped[LogicalAsset] = relationship()


class AssetTag(Base):
    """Soft-deleted governance tag attached to a logical asset."""

    __tablename__ = "asset_tag"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    logical_asset_hash: Mapped[bytes] = mapped_column(
        LargeBinary(32),
        ForeignKey("logical_asset.content_sha256", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    tag: Mapped[str] = mapped_column(String(256), nullable=False)
    added_by: Mapped[str] = mapped_column(String(256), nullable=False)
    added_at: Mapped[dt.datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utcnow
    )
    removed_by: Mapped[str | None] = mapped_column(String(256), nullable=True)
    removed_at: Mapped[dt.datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    logical_asset: Mapped[LogicalAsset] = relationship()


Index(
    "uq_virtual_arrangement_member_path_active",
    VirtualArrangementMember.va_id,
    VirtualArrangementMember.path,
    unique=True,
    sqlite_where=VirtualArrangementMember.excluded.is_(False),
    postgresql_where=VirtualArrangementMember.excluded.is_(False),
)

Index(
    "uq_asset_tag_active",
    AssetTag.logical_asset_hash,
    AssetTag.tag,
    unique=True,
    sqlite_where=AssetTag.removed_at.is_(None),
    postgresql_where=AssetTag.removed_at.is_(None),
)


class Backend(Base):
    """A registered storage backend (one row per backend instance)."""

    __tablename__ = "backend"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    name: Mapped[str] = mapped_column(String(128), unique=True, nullable=False)
    kind: Mapped[BackendKind] = mapped_column(String(32), nullable=False)
    implementation_family: Mapped[str] = mapped_column(String(64), nullable=False)
    config: Mapped[dict[str, Any] | None] = mapped_column(JSON, nullable=True)
    tier: Mapped[BackendTier] = mapped_column(String(32), nullable=False)
    added_at: Mapped[dt.datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utcnow
    )

    copies: Mapped[list[Copy]] = relationship(
        back_populates="backend",
        cascade="all, delete-orphan",
        lazy="selectin",
    )
    pools: Mapped[list[Pool]] = relationship(
        back_populates="backend",
        cascade="all, delete-orphan",
        lazy="selectin",
    )

    def __repr__(self) -> str:
        return (
            f"<Backend id={self.id} name={self.name!r} kind={self.kind} "
            f"family={self.implementation_family!r} tier={self.tier}>"
        )


@event.listens_for(Backend, "before_insert")
@event.listens_for(Backend, "before_update")
def _set_backend_implementation_family(
    mapper: object,
    connection: object,
    target: Backend,
) -> None:
    """Populate the required durability family from the backend kind registry."""

    del mapper, connection
    target.implementation_family = implementation_family_for_kind(target.kind)


class OffsiteConfirmation(Base):
    """Operator confirmation that one tape/media id is durably offsite."""

    __tablename__ = "offsite_confirmation"
    __table_args__ = (
        CheckConstraint(
            "(revoked_at IS NULL AND revoked_by IS NULL) OR "
            "(revoked_at IS NOT NULL AND revoked_by IS NOT NULL AND length(revoked_by) > 0)",
            name="ck_offsite_confirmation_revocation_pair",
        ),
    )

    media_id: Mapped[str] = mapped_column(String(256), primary_key=True)
    confirmed_at: Mapped[dt.datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utcnow
    )
    confirmed_by: Mapped[str] = mapped_column(String(256), nullable=False)
    shipment_id: Mapped[str | None] = mapped_column(String(256), nullable=True)
    revoked_at: Mapped[dt.datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    revoked_by: Mapped[str | None] = mapped_column(String(256), nullable=True)

    def __repr__(self) -> str:
        return f"<OffsiteConfirmation media_id={self.media_id!r}>"


class RetentionEvent(Base):
    """Append-only audit event for retention gate and deletion actions."""

    __tablename__ = "retention_event"
    __table_args__ = (
        CheckConstraint(
            "action IN ('released', 'cloud_blob_deleted', 'staging_deleted', "
            "'release_attempted', 'purge_attempted', 'staging_tombstoned', "
            "'staging_purge_held', 'batch_invoked', 'batch_refused', "
            "'grace_overridden', 'abandoned', 'correction_recorded', "
            "'offsite_confirmed', 'handover_attempted', 'staging_handed_over', "
            "'handover_unresolved', 'handover_resolved', 'skipped_entries_accepted', "
            "'handover_relocated')",
            name="ck_retention_event_action",
        ),
        CheckConstraint(
            "(subject_type = 'intake' AND intake_id IS NOT NULL AND "
            "intake_id = subject_id AND action IN "
            "('released', 'cloud_blob_deleted', 'staging_deleted', 'release_attempted', "
            "'purge_attempted', 'staging_tombstoned', 'staging_purge_held', 'abandoned', "
            "'correction_recorded', 'handover_attempted', 'staging_handed_over', "
            "'handover_unresolved', 'handover_resolved', 'skipped_entries_accepted', "
            "'handover_relocated')) OR "
            "(subject_type = 'media' AND intake_id IS NULL AND action IN "
            "('offsite_confirmed', 'correction_recorded')) OR "
            "(subject_type = 'batch' AND intake_id IS NULL AND action IN "
            "('batch_invoked', 'batch_refused', 'grace_overridden')) OR "
            "(subject_type = 'receipt' AND intake_id IS NULL AND "
            "action = 'correction_recorded')",
            name="ck_retention_event_subject",
        ),
        CheckConstraint(
            "(supersedes_source IS NULL AND supersedes_event_id IS NULL) OR "
            "(supersedes_source IN ('verify_receipt', 'retention_event') AND "
            "supersedes_event_id IS NOT NULL AND action = 'correction_recorded')",
            name="ck_retention_event_supersession",
        ),
    )

    event_id: Mapped[int] = mapped_column(Integer, primary_key=True)
    intake_id: Mapped[str | None] = mapped_column(
        String(128),
        ForeignKey("intake.intake_id", ondelete="RESTRICT"),
        nullable=True,
        index=True,
    )
    subject_type: Mapped[str] = mapped_column(String(16), nullable=False)
    subject_id: Mapped[str] = mapped_column(String(256), nullable=False)
    action: Mapped[str] = mapped_column(String(64), nullable=False)
    operation_id: Mapped[str] = mapped_column(String(512), nullable=False)
    actor: Mapped[str] = mapped_column(String(256), nullable=False)
    at: Mapped[dt.datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utcnow
    )
    detail: Mapped[dict[str, Any] | None] = mapped_column(JSON, nullable=True)
    supersedes_source: Mapped[str | None] = mapped_column(String(32), nullable=True)
    supersedes_event_id: Mapped[int | None] = mapped_column(Integer, nullable=True)

    intake: Mapped[Intake | None] = relationship()

    def __repr__(self) -> str:
        return f"<RetentionEvent intake={self.intake_id!r} action={self.action!r}>"


Index(
    "uq_retention_event_action_operation_once",
    RetentionEvent.action,
    RetentionEvent.operation_id,
    unique=True,
    sqlite_where=RetentionEvent.action.in_(
        (
            "release_attempted",
            "cloud_blob_deleted",
            "released",
            "purge_attempted",
            "staging_tombstoned",
            "staging_deleted",
            "handover_attempted",
            "staging_handed_over",
            "handover_unresolved",
            "handover_resolved",
            "skipped_entries_accepted",
        )
    ),
    postgresql_where=RetentionEvent.action.in_(
        (
            "release_attempted",
            "cloud_blob_deleted",
            "released",
            "purge_attempted",
            "staging_tombstoned",
            "staging_deleted",
            "handover_attempted",
            "staging_handed_over",
            "handover_unresolved",
            "handover_resolved",
            "skipped_entries_accepted",
        )
    ),
)


class RetentionJournalCheckpoint(Base):
    """Optimization mirror of the last authoritative published journal footer."""

    __tablename__ = "retention_journal_checkpoint"
    __table_args__ = (
        CheckConstraint("id = 1", name="ck_retention_journal_checkpoint_singleton"),
        CheckConstraint("global_sequence >= 0", name="ck_retention_journal_sequence"),
        CheckConstraint(
            "verify_receipt_cursor >= 0 AND retention_event_cursor >= 0",
            name="ck_retention_journal_cursors",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, default=1)
    envelope_id: Mapped[str] = mapped_column(String(128), nullable=False)
    hash_algorithm_id: Mapped[str] = mapped_column(String(32), nullable=False)
    global_sequence: Mapped[int] = mapped_column(Integer, nullable=False)
    head_hash: Mapped[bytes] = mapped_column(LargeBinary(32), nullable=False)
    verify_receipt_cursor: Mapped[int] = mapped_column(Integer, nullable=False)
    retention_event_cursor: Mapped[int] = mapped_column(Integer, nullable=False)
    published_filename: Mapped[str] = mapped_column(String(512), nullable=False)
    published_at: Mapped[dt.datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class Pool(Base):
    """A durable storage pool owned by a backend.

    Pool identity is the storage policy surface. A pool owns its byte
    representation; copies point at the pool they were written through.
    """

    __tablename__ = "pool"
    __table_args__ = (
        UniqueConstraint(
            "backend_id",
            "id",
            name="uq_pool_backend_id",
        ),
        CheckConstraint(
            "min_object_bytes IS NULL OR min_object_bytes >= 0",
            name="ck_pool_min_object_bytes_non_negative",
        ),
    )

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    backend_id: Mapped[int] = mapped_column(
        Integer,
        ForeignKey("backend.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    representation: Mapped[str] = mapped_column(String(64), nullable=False)
    location: Mapped[str] = mapped_column(String(256), nullable=False, default="")
    offsite_gate: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    tier: Mapped[str] = mapped_column(String(64), nullable=False, default="")
    accepts_writes: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    retired: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    media_generation: Mapped[str | None] = mapped_column(String(128), nullable=True)
    # Operator-declared efficiency floor (bytes) for objects sealed to this
    # pool; NULL = no floor declared (clamp inactive), never an implicit zero.
    min_object_bytes: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    created_at: Mapped[dt.datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utcnow
    )

    backend: Mapped[Backend] = relationship(back_populates="pools")
    artifactclass_memberships: Mapped[list[ArtifactClassPool]] = relationship(
        back_populates="pool",
        cascade="all, delete-orphan",
        lazy="selectin",
    )
    copies: Mapped[list[Copy]] = relationship(
        back_populates="pool",
        lazy="selectin",
    )

    def __repr__(self) -> str:
        return (
            f"<Pool id={self.id!r} backend={self.backend_id} "
            f"representation={self.representation!r}>"
        )


class ArtifactClassPool(Base):
    """Active membership from an artifactclass to a storage pool."""

    __tablename__ = "artifactclass_pool"
    __table_args__ = (
        UniqueConstraint(
            "artifactclass",
            "pool_id",
            name="uq_artifactclass_pool_artifactclass_pool",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    artifactclass: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    pool_id: Mapped[str] = mapped_column(
        String(128),
        ForeignKey("pool.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    sort_order: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    role: Mapped[str | None] = mapped_column(String(64), nullable=True)
    created_at: Mapped[dt.datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utcnow
    )

    pool: Mapped[Pool] = relationship(back_populates="artifactclass_memberships")

    def __repr__(self) -> str:
        return (
            f"<ArtifactClassPool artifactclass={self.artifactclass!r} "
            f"pool={self.pool_id!r} active={self.active}>"
        )


class ArtifactClassPolicyRecord(Base):
    """The active strict policy document bound to an artifactclass."""

    __tablename__ = "artifactclass_policy"
    __table_args__ = (
        CheckConstraint(
            "(handover_team_root IS NULL AND handover_name_rule IS NULL) OR "
            "(handover_team_root IS NOT NULL AND handover_name_rule IS NOT NULL)",
            name="ck_artifactclass_policy_handover_pair",
        ),
        CheckConstraint(
            "handover_name_rule IS NULL OR handover_name_rule = 'label-or-id'",
            name="ck_artifactclass_policy_handover_name",
        ),
    )

    handover_team_root: Mapped[str | None] = mapped_column(String(2048), nullable=True)
    handover_name_rule: Mapped[str | None] = mapped_column(String(32), nullable=True)

    artifactclass: Mapped[str] = mapped_column(String(128), primary_key=True)
    ruleset: Mapped[str] = mapped_column(String(256), nullable=False)
    expect: Mapped[str] = mapped_column(String(32), nullable=False)
    # Bundle-group fingerprint projection, written at policy apply and by
    # every path that can change a fingerprint input; recomputable from
    # artifactclass_pool + pool (see sutradhara.bundle_group).
    bundle_group: Mapped[str | None] = mapped_column(String(64), nullable=True, index=True)
    target_bytes: Mapped[int] = mapped_column(BigInteger, nullable=False)
    max_age_seconds: Mapped[int] = mapped_column(Integer, nullable=False)
    restore_preference: Mapped[list[str]] = mapped_column(JSON, nullable=False)
    min_copies: Mapped[int] = mapped_column(Integer, nullable=False, default=3)
    min_impl_families: Mapped[int] = mapped_column(Integer, nullable=False, default=2)
    staging_config: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False, default=dict)
    hdcache_config: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False, default=dict)
    policy_source: Mapped[str | None] = mapped_column(String(1024), nullable=True)
    policy_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
    updated_at: Mapped[dt.datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utcnow
    )

    def __repr__(self) -> str:
        return (
            f"<ArtifactClassPolicy artifactclass={self.artifactclass!r} "
            f"ruleset={self.ruleset!r} expect={self.expect!r}>"
        )


class Bundle(Base):
    """A synthetic archive object containing one or more logical assets.

    One row = one synthetic archive object accumulating (or sealed) for one
    bundle group. Status vocabulary: ``open`` | ``flushing`` | ``held`` |
    ``sealed`` | ``void`` (terminal seal for empty orphan accumulators whose
    fingerprint no longer derives from any live policy). ``bundle_group`` and
    ``group_basis`` are immutable at open; the typed threshold columns remain
    authoritative for ``bundle_due`` and must equal the ``group_basis``
    witness (asserted at open).

    ``claimed_by`` is the flusher's process identity (``hostname:pid``, per
    ``jobs/attempts.py::default_worker_id``) written by the guarded
    ``open -> flushing`` compare-and-set. It is the reaper's liveness handle
    and the token ``close_bundle`` demands, so a reaped-then-returning flusher
    fails loudly instead of sealing a member set that is not on media.
    """

    __tablename__ = "bundle"
    __table_args__ = (
        CheckConstraint(
            "(claim_job_id IS NULL AND claim_job_attempt IS NULL) OR "
            "(claim_job_id IS NOT NULL AND claim_job_attempt IS NOT NULL)",
            name="ck_bundle_claim_job_pair",
        ),
    )

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    bundle_group: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    group_basis: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="open")
    total_bytes: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    member_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    target_bytes: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    max_age_seconds: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    archive_id: Mapped[str | None] = mapped_column(String(128), nullable=True)
    claimed_by: Mapped[str | None] = mapped_column(String(255), nullable=True)
    claim_job_id: Mapped[int | None] = mapped_column(
        Integer, ForeignKey("job.id", ondelete="RESTRICT"), nullable=True
    )
    claim_job_attempt: Mapped[int | None] = mapped_column(Integer, nullable=True)
    scan_summary: Mapped[dict[str, Any] | None] = mapped_column(JSON, nullable=True)
    review_summary: Mapped[dict[str, Any] | None] = mapped_column(JSON, nullable=True)
    customer_manifest_path: Mapped[str | None] = mapped_column(String(2048), nullable=True)
    opened_at: Mapped[dt.datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utcnow
    )
    flushed_at: Mapped[dt.datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    sealed_at: Mapped[dt.datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    held_at: Mapped[dt.datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    members: Mapped[list[BundleMember]] = relationship(
        back_populates="bundle",
        cascade="all, delete-orphan",
        lazy="selectin",
    )
    locators: Mapped[list[AssetLocator]] = relationship(
        back_populates="bundle",
        lazy="selectin",
    )
    copies: Mapped[list[Copy]] = relationship(
        back_populates="bundle",
        lazy="selectin",
    )
    review_decisions: Mapped[list[ReviewDecision]] = relationship(
        back_populates="bundle",
        cascade="all, delete-orphan",
        lazy="selectin",
    )

    def __repr__(self) -> str:
        return f"<Bundle id={self.id!r} group={self.bundle_group[:12]}… status={self.status!r}>"


class BundleMember(Base):
    """Membership of one logical asset inside one bundle under one artifactclass."""

    __tablename__ = "bundle_member"
    __table_args__ = (
        UniqueConstraint(
            "bundle_id",
            "member_path",
            name="uq_bundle_member_bundle_path",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    bundle_id: Mapped[str] = mapped_column(
        String(128),
        ForeignKey("bundle.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    logical_asset_hash: Mapped[bytes] = mapped_column(
        LargeBinary(32),
        ForeignKey("logical_asset.content_sha256", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    artifactclass: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    member_path: Mapped[str] = mapped_column(String(2048), nullable=False)
    source_path: Mapped[str | None] = mapped_column(String(2048), nullable=True)
    size_bytes: Mapped[int] = mapped_column(BigInteger, nullable=False)
    file_sha256: Mapped[bytes] = mapped_column(LargeBinary(32), nullable=False)
    source_metadata: Mapped[dict[str, Any] | None] = mapped_column(JSON, nullable=True)
    added_at: Mapped[dt.datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utcnow
    )

    bundle: Mapped[Bundle] = relationship(back_populates="members")
    logical_asset: Mapped[LogicalAsset] = relationship()
    transforms: Mapped[list[StagingTransform]] = relationship(
        back_populates="bundle_member",
        cascade="all, delete-orphan",
        lazy="selectin",
        order_by="StagingTransform.step_order",
    )


# One open accumulator per bundle group. Funnel-style bundles (cloud-blob,
# quarantine, include-alone, per-submission) carry archive_id from creation
# and stay outside this surface by construction.
Index(
    "uq_bundle_open_accumulator_per_group",
    Bundle.bundle_group,
    unique=True,
    sqlite_where=(Bundle.status == "open") & Bundle.archive_id.is_(None),
    postgresql_where=(Bundle.status == "open") & Bundle.archive_id.is_(None),
)


class StagingTransform(Base):
    """One recorded staging transform applied before bundle fan-out.

    Transform rows are copy-independent. They describe how one bundle member's
    archived bytes differ from the original logical asset and, for reversible
    transforms such as zstd compression, how restore must recover the original
    bytes before verifying the logical asset hash.
    """

    __tablename__ = "staging_transform"
    __table_args__ = (
        UniqueConstraint(
            "bundle_member_id",
            "step_order",
            name="uq_staging_transform_member_step",
        ),
        UniqueConstraint(
            "bundle_id",
            "stored_member_path",
            "step_order",
            name="uq_staging_transform_bundle_stored_step",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    bundle_member_id: Mapped[int] = mapped_column(
        Integer,
        ForeignKey("bundle_member.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    bundle_id: Mapped[str] = mapped_column(
        String(128),
        ForeignKey("bundle.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    logical_asset_hash: Mapped[bytes] = mapped_column(
        LargeBinary(32),
        ForeignKey("logical_asset.content_sha256", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    artifactclass: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    step_order: Mapped[int] = mapped_column(Integer, nullable=False)
    kind: Mapped[str] = mapped_column(String(64), nullable=False)
    reversible: Mapped[bool] = mapped_column(Boolean, nullable=False)
    original_member_path: Mapped[str] = mapped_column(String(1024), nullable=False)
    stored_member_path: Mapped[str] = mapped_column(String(1024), nullable=False)
    original_size_bytes: Mapped[int] = mapped_column(BigInteger, nullable=False)
    stored_size_bytes: Mapped[int] = mapped_column(BigInteger, nullable=False)
    original_sha256: Mapped[bytes] = mapped_column(LargeBinary(32), nullable=False)
    stored_sha256: Mapped[bytes] = mapped_column(LargeBinary(32), nullable=False)
    parameters: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False, default=dict)
    result: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False, default=dict)
    created_at: Mapped[dt.datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utcnow
    )

    bundle_member: Mapped[BundleMember] = relationship(back_populates="transforms")
    logical_asset: Mapped[LogicalAsset] = relationship()
    bundle: Mapped[Bundle] = relationship()


class AssetLocator(Base):
    """A per-asset locator, including bundle-derived locations."""

    __tablename__ = "asset_locator"
    __table_args__ = (
        UniqueConstraint(
            "copy_id",
            "logical_asset_hash",
            "member_path",
            name="uq_asset_locator_copy_asset_member",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    logical_asset_hash: Mapped[bytes] = mapped_column(
        LargeBinary(32),
        ForeignKey("logical_asset.content_sha256", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    pool_id: Mapped[str] = mapped_column(
        String(128),
        ForeignKey("pool.id", ondelete="RESTRICT"),
        nullable=False,
        index=True,
    )
    copy_id: Mapped[int | None] = mapped_column(
        Integer,
        ForeignKey("copy.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    bundle_id: Mapped[str | None] = mapped_column(
        String(128),
        ForeignKey("bundle.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    native_locator: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False)
    member_path: Mapped[str] = mapped_column(String(2048), nullable=False)
    representation: Mapped[str] = mapped_column(String(64), nullable=False)
    created_at: Mapped[dt.datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utcnow
    )

    logical_asset: Mapped[LogicalAsset] = relationship()
    pool: Mapped[Pool] = relationship()
    copy: Mapped[Copy | None] = relationship()
    bundle: Mapped[Bundle | None] = relationship(back_populates="locators")


class BlobRoot(Base):
    """A coarse pointer to a blob entry inside one archive copy."""

    __tablename__ = "blob_root"
    __table_args__ = (
        UniqueConstraint(
            "copy_id",
            "root_path",
            name="uq_blob_root_copy_root",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    bundle_id: Mapped[str] = mapped_column(
        String(128),
        ForeignKey("bundle.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    copy_id: Mapped[int] = mapped_column(
        Integer,
        ForeignKey("copy.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    pool_id: Mapped[str] = mapped_column(
        String(128),
        ForeignKey("pool.id", ondelete="RESTRICT"),
        nullable=False,
        index=True,
    )
    root_path: Mapped[str] = mapped_column(String(1024), nullable=False)
    native_locator: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False)
    archive_id: Mapped[str | None] = mapped_column(String(128), nullable=True)
    created_at: Mapped[dt.datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utcnow
    )

    bundle: Mapped[Bundle] = relationship()
    copy: Mapped[Copy] = relationship()
    pool: Mapped[Pool] = relationship()


class ExclusionRecord(Base):
    """A durable record explaining why material was excluded from bundling."""

    __tablename__ = "exclusion_record"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    bundle_id: Mapped[str | None] = mapped_column(
        String(128),
        ForeignKey("bundle.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    artifactclass: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    logical_asset_hash: Mapped[bytes | None] = mapped_column(
        LargeBinary(32),
        ForeignKey("logical_asset.content_sha256", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    path: Mapped[str | None] = mapped_column(String(1024), nullable=True)
    reason: Mapped[str] = mapped_column(String(128), nullable=False)
    count: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    bytes_total: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    ruleset_name: Mapped[str | None] = mapped_column(String(256), nullable=True)
    ruleset_hash: Mapped[str | None] = mapped_column(String(64), nullable=True)
    detail: Mapped[dict[str, Any] | None] = mapped_column(JSON, nullable=True)
    created_at: Mapped[dt.datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utcnow
    )

    logical_asset: Mapped[LogicalAsset | None] = relationship()
    bundle: Mapped[Bundle | None] = relationship()


class ReviewDecision(Base):
    """A recorded held-bundle review decision."""

    __tablename__ = "review_decision"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    bundle_id: Mapped[str] = mapped_column(
        String(128),
        ForeignKey("bundle.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    action: Mapped[str] = mapped_column(String(64), nullable=False)
    scope: Mapped[str] = mapped_column(String(64), nullable=False)
    subtree: Mapped[str | None] = mapped_column(String(1024), nullable=True)
    reason: Mapped[str | None] = mapped_column(String(2048), nullable=True)
    reviewer: Mapped[str | None] = mapped_column(String(256), nullable=True)
    persisted_rule: Mapped[dict[str, Any] | None] = mapped_column(JSON, nullable=True)
    decided_at: Mapped[dt.datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utcnow
    )

    bundle: Mapped[Bundle] = relationship(back_populates="review_decisions")


class Copy(Base):
    """One realization of a logical asset or bundle on one backend.

    Many copies per asset (per docs/reference-database-schema.md). UNIQUE on
    (backend_id, native_locator_key) so a backend cannot register the
    same locator twice; multiplicity is on (asset, backend) not on the
    locator.
    """

    __tablename__ = "copy"
    __table_args__ = (
        UniqueConstraint(
            "backend_id",
            "native_locator_key",
            name="uq_copy_backend_locator",
        ),
        CheckConstraint(
            "(logical_asset_hash IS NOT NULL AND bundle_id IS NULL) OR "
            "(logical_asset_hash IS NULL AND bundle_id IS NOT NULL)",
            name="ck_copy_asset_xor_bundle",
        ),
        CheckConstraint(
            "health IN ('ok', 'suspect', 'corrupt', 'missing')",
            name="ck_copy_health",
        ),
        CheckConstraint(
            "(last_measured_digest IS NULL AND last_measured_at IS NULL) OR "
            "(last_measured_digest IS NOT NULL AND last_measured_at IS NOT NULL)",
            name="ck_copy_measurement_pair",
        ),
        CheckConstraint(
            "integrity_hash_provenance IN ('locally_computed', 'backend_discovered')",
            name="ck_copy_integrity_hash_provenance",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)

    logical_asset_hash: Mapped[bytes | None] = mapped_column(
        LargeBinary(32),
        ForeignKey("logical_asset.content_sha256", ondelete="CASCADE"),
        nullable=True,
        index=True,
    )
    bundle_id: Mapped[str | None] = mapped_column(
        String(128),
        ForeignKey("bundle.id", ondelete="CASCADE"),
        nullable=True,
        index=True,
    )
    backend_id: Mapped[int] = mapped_column(
        Integer,
        ForeignKey("backend.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    pool_id: Mapped[str | None] = mapped_column(
        String(128),
        ForeignKey("pool.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )

    # The locator itself is structured per-backend; we store the JSON for
    # querying/display AND a deterministic string key for the UNIQUE
    # constraint (SQLite cannot UNIQUE-index on a JSON column directly,
    # and ordering of dict keys in JSON storage is implementation-defined).
    native_locator: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False)
    native_locator_key: Mapped[str] = mapped_column(String(512), nullable=False)
    storage_metadata: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False, default=dict)

    integrity_hash: Mapped[bytes] = mapped_column(LargeBinary(32), nullable=False)
    integrity_hash_provenance: Mapped[IntegrityHashProvenance] = mapped_column(
        String(32),
        nullable=False,
        default=IntegrityHashProvenance.LOCALLY_COMPUTED,
        server_default=IntegrityHashProvenance.LOCALLY_COMPUTED.value,
    )
    health: Mapped[CopyHealth] = mapped_column(String(16), nullable=False, default=CopyHealth.OK)
    health_changed_at: Mapped[dt.datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=_utcnow,
        server_default=text("CURRENT_TIMESTAMP"),
    )
    last_checked_at: Mapped[dt.datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    last_measured_digest: Mapped[bytes | None] = mapped_column(LargeBinary(32), nullable=True)
    last_measured_at: Mapped[dt.datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    deleted_at: Mapped[dt.datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    first_observed_at: Mapped[dt.datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utcnow
    )
    source: Mapped[CopySource] = mapped_column(String(32), nullable=False)

    logical_asset: Mapped[LogicalAsset | None] = relationship(back_populates="copies")
    bundle: Mapped[Bundle | None] = relationship(back_populates="copies")
    backend: Mapped[Backend] = relationship(back_populates="copies")
    pool: Mapped[Pool | None] = relationship(back_populates="copies")

    def __repr__(self) -> str:
        return (
            f"<Copy id={self.id} "
            f"hash={self.logical_asset_hash.hex()[:12] if self.logical_asset_hash else None}… "
            f"backend={self.backend_id} health={self.health}>"
        )


class VerifyReceipt(Base):
    """Append-only audit receipt emitted atomically with measurement projection changes."""

    __tablename__ = "verify_receipt"
    __table_args__ = (
        CheckConstraint(
            "source IN ('fanout', 'verify-job', 'restore', 'scrub')",
            name="ck_verify_receipt_source",
        ),
        CheckConstraint(
            "source != 'scrub' OR measured_digest IS NULL",
            name="ck_verify_receipt_scrub_unmeasured",
        ),
        UniqueConstraint(
            "source",
            "execution_id",
            "copy_id",
            name="uq_verify_receipt_execution_copy",
        ),
    )

    event_id: Mapped[int] = mapped_column(Integer, primary_key=True)
    copy_id: Mapped[int] = mapped_column(
        Integer,
        ForeignKey("copy.id", ondelete="RESTRICT"),
        nullable=False,
        index=True,
    )
    backend_id: Mapped[int] = mapped_column(
        Integer,
        ForeignKey("backend.id", ondelete="RESTRICT"),
        nullable=False,
    )
    expected_digest: Mapped[bytes] = mapped_column(LargeBinary(32), nullable=False)
    measured_digest: Mapped[bytes | None] = mapped_column(LargeBinary(32), nullable=True)
    backend_ok: Mapped[bool] = mapped_column(Boolean, nullable=False)
    failure_kind: Mapped[str | None] = mapped_column(String(64), nullable=True)
    failure_detail: Mapped[str | None] = mapped_column(Text, nullable=True)
    source: Mapped[str] = mapped_column(String(32), nullable=False)
    execution_id: Mapped[str] = mapped_column(String(512), nullable=False)
    producer_process: Mapped[str] = mapped_column(String(512), nullable=False)
    actor: Mapped[str | None] = mapped_column(String(256), nullable=True)
    at: Mapped[dt.datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utcnow
    )

    copy: Mapped[Copy] = relationship()
    backend: Mapped[Backend] = relationship()


event.listen(
    Copy.__table__,
    "after_create",
    DDL(
        "CREATE TRIGGER trg_copy_health_changed_at "
        "AFTER UPDATE OF health ON copy "
        "FOR EACH ROW WHEN NEW.health IS NOT OLD.health "
        "BEGIN UPDATE copy SET health_changed_at = CURRENT_TIMESTAMP WHERE id = NEW.id; END"
    ).execute_if(dialect="sqlite"),
)


class BundleCopyWriteAttempt(Base):
    """Immutable record of one issued write for a bundle/pool/generation/name."""

    __tablename__ = "bundle_copy_write_attempt"
    __table_args__ = (
        CheckConstraint("generation >= 0", name="ck_bundle_copy_write_attempt_generation"),
        CheckConstraint(
            "digest_algorithm = 'sha256'", name="ck_bundle_copy_write_attempt_algorithm"
        ),
        CheckConstraint("size_bytes >= 0", name="ck_bundle_copy_write_attempt_size"),
        CheckConstraint(
            "(job_id IS NULL AND job_attempt IS NULL) OR "
            "(job_id IS NOT NULL AND job_attempt IS NOT NULL)",
            name="ck_bundle_copy_write_attempt_job_pair",
        ),
        Index("ix_bundle_copy_write_attempt_identity", "bundle_id", "pool_id", "generation"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    bundle_id: Mapped[str] = mapped_column(
        String(128), ForeignKey("bundle.id", ondelete="RESTRICT"), nullable=False
    )
    pool_id: Mapped[str] = mapped_column(
        String(128), ForeignKey("pool.id", ondelete="RESTRICT"), nullable=False
    )
    backend_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("backend.id", ondelete="RESTRICT"), nullable=False
    )
    generation: Mapped[int] = mapped_column(Integer, nullable=False)
    object_name: Mapped[str] = mapped_column(Text, nullable=False)
    digest_algorithm: Mapped[str] = mapped_column(Text, nullable=False)
    digest: Mapped[bytes] = mapped_column(LargeBinary(32), nullable=False)
    size_bytes: Mapped[int] = mapped_column(BigInteger, nullable=False)
    recipient_epochs: Mapped[list[str] | None] = mapped_column(JSON, nullable=True)
    member_layout: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False)
    job_id: Mapped[int | None] = mapped_column(
        Integer, ForeignKey("job.id", ondelete="RESTRICT"), nullable=True
    )
    job_attempt: Mapped[int | None] = mapped_column(Integer, nullable=True)
    issued_by: Mapped[str] = mapped_column(Text, nullable=False)
    issued_at: Mapped[dt.datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class BundleCopyWriteResolution(Base):
    """Append-only conclusion about one write; the latest id is authoritative."""

    __tablename__ = "bundle_copy_write_resolution"
    __table_args__ = (
        CheckConstraint(
            "outcome IN ('landed', 'not-landed', 'conflict')",
            name="ck_bundle_copy_write_resolution_outcome",
        ),
        CheckConstraint(
            "learned_by IN ('write-response', 'lookup')",
            name="ck_bundle_copy_write_resolution_learned_by",
        ),
        CheckConstraint(
            "(outcome = 'landed' AND copy_id IS NOT NULL) OR "
            "(outcome != 'landed' AND copy_id IS NULL)",
            name="ck_bundle_copy_write_resolution_copy",
        ),
        CheckConstraint(
            "outcome != 'conflict' OR observed_hash IS NOT NULL",
            name="ck_bundle_copy_write_resolution_conflict_hash",
        ),
        CheckConstraint(
            "(job_id IS NULL AND job_attempt IS NULL) OR "
            "(job_id IS NOT NULL AND job_attempt IS NOT NULL)",
            name="ck_bundle_copy_write_resolution_job_pair",
        ),
        Index("ix_bundle_copy_write_resolution_attempt", "attempt_id"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    attempt_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("bundle_copy_write_attempt.id", ondelete="RESTRICT"), nullable=False
    )
    outcome: Mapped[str] = mapped_column(Text, nullable=False)
    learned_by: Mapped[str] = mapped_column(Text, nullable=False)
    copy_id: Mapped[int | None] = mapped_column(
        Integer, ForeignKey("copy.id", ondelete="RESTRICT"), nullable=True
    )
    observed_hash: Mapped[bytes | None] = mapped_column(LargeBinary(32), nullable=True)
    job_id: Mapped[int | None] = mapped_column(
        Integer, ForeignKey("job.id", ondelete="RESTRICT"), nullable=True
    )
    job_attempt: Mapped[int | None] = mapped_column(Integer, nullable=True)
    resolved_by: Mapped[str] = mapped_column(Text, nullable=False)
    resolved_at: Mapped[dt.datetime] = mapped_column(DateTime(timezone=True), nullable=False)


for _ledger in (
    cast(Table, BundleCopyWriteAttempt.__table__),
    cast(Table, BundleCopyWriteResolution.__table__),
):
    for _operation in ("UPDATE", "DELETE"):
        event.listen(
            _ledger,
            "after_create",
            DDL(  # type: ignore[no-untyped-call]  # SQLAlchemy's DDL constructor is untyped.
                f"CREATE TRIGGER trg_{_ledger.name}_no_{_operation.lower()} "
                f"BEFORE {_operation} ON {_ledger.name} "
                "BEGIN SELECT RAISE(ABORT, 'bundle copy write ledger is append-only'); END"
            ).execute_if(dialect="sqlite"),
        )

event.listen(
    BundleCopyWriteResolution.__table__,
    "after_create",
    DDL(  # type: ignore[no-untyped-call]  # SQLAlchemy's DDL constructor is untyped.
        "CREATE TRIGGER trg_bundle_copy_write_resolution_transition "
        "BEFORE INSERT ON bundle_copy_write_resolution "
        "WHEN (SELECT outcome FROM bundle_copy_write_resolution "
        "WHERE attempt_id = NEW.attempt_id ORDER BY id DESC LIMIT 1) IN ('landed', 'conflict') "
        "OR ((SELECT outcome FROM bundle_copy_write_resolution "
        "WHERE attempt_id = NEW.attempt_id ORDER BY id DESC LIMIT 1) = 'not-landed' "
        "AND NOT (NEW.outcome = 'landed' AND NEW.learned_by = 'lookup')) "
        "BEGIN SELECT RAISE(ABORT, 'invalid bundle copy write resolution transition'); END"
    ).execute_if(dialect="sqlite"),
)

"""Durable Receive ordering and outcomes; payload movement stays in intake_adopt."""

from __future__ import annotations

import datetime as dt

from sqlalchemy import CheckConstraint, DateTime, Index, Integer, String, Text, text
from sqlalchemy.orm import Mapped, mapped_column

from sutradhara.catalog.models import Base


class ReceiveQueueItem(Base):
    """One accepted folder, including its private source and revision evidence."""

    __tablename__ = "receive_queue_item"
    __table_args__ = (
        CheckConstraint("position > 0", name="ck_receive_queue_position"),
        CheckConstraint(
            "state IN ('waiting','running','done','failed','removed')",
            name="ck_receive_queue_state",
        ),
        Index("ix_receive_queue_state_position", "state", "position"),
        Index(
            "uq_receive_queue_active_folder",
            "folder_id",
            unique=True,
            sqlite_where=text("state IN ('waiting','running')"),
            postgresql_where=text("state IN ('waiting','running')"),
        ),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True)
    folder_id: Mapped[str] = mapped_column(Text, nullable=False)
    name: Mapped[str] = mapped_column(Text, nullable=False)
    operator: Mapped[str] = mapped_column(Text, nullable=False)
    position: Mapped[int] = mapped_column(Integer, nullable=False)
    state: Mapped[str] = mapped_column(String(16), nullable=False)
    code: Mapped[str] = mapped_column(String(64), nullable=False)
    line: Mapped[str] = mapped_column(Text, nullable=False)
    error: Mapped[str | None] = mapped_column(Text, nullable=True)
    intake_id: Mapped[str | None] = mapped_column(String(128), nullable=True)
    created_at: Mapped[dt.datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    updated_at: Mapped[dt.datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    started_at: Mapped[dt.datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    finished_at: Mapped[dt.datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    source_ref: Mapped[str] = mapped_column(Text, nullable=False)
    revision: Mapped[str] = mapped_column(Text, nullable=False)
    artifactclass: Mapped[str] = mapped_column(Text, nullable=False)

"""Frozen restore requests and per-occurrence publication facts for Find.

A request has exactly one Job. Occurrence identifiers are frozen values so the
request remains readable even when its source catalogue entry is later removed.
"""

from __future__ import annotations

import datetime as dt
from typing import Any

from sqlalchemy import (
    JSON,
    BigInteger,
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Integer,
    LargeBinary,
    String,
    Text,
    UniqueConstraint,
)
from sqlalchemy.orm import Mapped, mapped_column

from sutradhara.catalog.models import Base


class ShareRestoreRequest(Base):
    __tablename__ = "share_restore_request"
    __table_args__ = (
        CheckConstraint(
            "state IN ('queued','running','done','failed')", name="ck_share_restore_state"
        ),
        CheckConstraint(
            "files_done >= 0 AND files_total >= 0 AND bytes_done >= 0 AND bytes_total >= 0",
            name="ck_share_restore_counts",
        ),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True)
    job_id: Mapped[int] = mapped_column(ForeignKey("job.id"), unique=True, nullable=False)
    requested_at: Mapped[dt.datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    selection_label: Mapped[str] = mapped_column(Text, nullable=False)
    selections: Mapped[list[dict[str, Any]]] = mapped_column(JSON, nullable=False)
    state: Mapped[str] = mapped_column(String(16), nullable=False)
    files_done: Mapped[int] = mapped_column(Integer, nullable=False)
    files_total: Mapped[int] = mapped_column(Integer, nullable=False)
    bytes_done: Mapped[int] = mapped_column(BigInteger, nullable=False)
    bytes_total: Mapped[int] = mapped_column(BigInteger, nullable=False)
    current_file: Mapped[str | None] = mapped_column(Text)
    output_folders: Mapped[list[dict[str, Any]]] = mapped_column(JSON, nullable=False)
    error: Mapped[str | None] = mapped_column(Text)


class ShareRestoreItem(Base):
    __tablename__ = "share_restore_item"
    __table_args__ = (
        UniqueConstraint("request_id", "ordinal", name="uq_share_restore_ordinal"),
        CheckConstraint("ordinal >= 0 AND size_bytes >= 0", name="ck_share_restore_item_counts"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    request_id: Mapped[str] = mapped_column(
        ForeignKey("share_restore_request.id", ondelete="CASCADE"), nullable=False
    )
    ordinal: Mapped[int] = mapped_column(Integer, nullable=False)
    occurrence_id: Mapped[int] = mapped_column(Integer, nullable=False)
    intake_id: Mapped[str] = mapped_column(String(128), nullable=False)
    label: Mapped[str] = mapped_column(Text, nullable=False)
    path: Mapped[str] = mapped_column(Text, nullable=False)
    asset_hash: Mapped[bytes] = mapped_column(LargeBinary(32), nullable=False)
    artifactclass: Mapped[str] = mapped_column(String(128), nullable=False)
    size_bytes: Mapped[int] = mapped_column(BigInteger, nullable=False)
    published: Mapped[bool] = mapped_column(Boolean, nullable=False)


def project_job(session: Any, job: Any) -> None:
    """Project only the request bound by unique Job FK, in the caller's transaction."""
    from sqlalchemy import select

    from sutradhara.jobs.models import JobStatus
    from sutradhara.share_restore import STOPPED

    if job.kind != "restore-share":
        return
    row = session.scalar(select(ShareRestoreRequest).where(ShareRestoreRequest.job_id == job.id))
    if row is None or row.state in {"done", "failed"}:
        return
    if job.status == JobStatus.RUNNING:
        row.state = "running"
    elif job.status in {JobStatus.SUCCEEDED, JobStatus.FAILED, JobStatus.CANCELLED}:
        if job.status == JobStatus.SUCCEEDED and row.files_done == row.files_total:
            row.state = "done"
            row.error = None
        else:
            job.status = JobStatus.FAILED
            row.state = "failed"
            row.error = row.error or STOPPED
        row.current_file = None

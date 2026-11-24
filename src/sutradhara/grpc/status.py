"""Shared status reader for streaming gRPC intakes.

Both the gRPC ``GetIntakeStatus`` RPC and the HTTP operator console status
endpoint report the durable row state, refined by watcher terminal markers when
the landing registrar has finished verification.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path

from sqlalchemy.orm import Session

from sutradhara.catalog.models import ArtifactClassPolicyRecord, Intake
from sutradhara.catalog.types import IntakeStatus, RetentionState
from sutradhara.grpc import store as grpc_store

RECEIPTS_NAME = "receive-receipts.jsonl"


@dataclass(frozen=True)
class IntakeStatusView:
    """Externally visible intake verification state for an online receive."""

    status: str
    errors: list[str]
    release_safe: bool


def source_is_partial(session: Session, intake_id: str) -> bool:
    """Return whether this delivery's agent receive named a sub-path of its source.

    True exactly when the delivery has a ``grpc_intake`` row whose ``source_ref``
    is neither NULL nor the empty string. The gRPC receive stores the folder's
    path there when the receive named a sub-path of the source as the agent
    offered it (a removable volume, a fixed drive, an upload root) and NULL for
    the whole of it; the empty string reads as the whole of it too. A delivery
    with no ``grpc_intake`` row (the HTTP receive route, the CLI) is false:
    nothing here says which part of a source such a receive read. This is the
    only place the condition is written; every other site calls it.
    """

    row = grpc_store.get_intake(session, intake_id)
    return row is not None and row.source_ref not in (None, "")


def keep_until_handover(session: Session, *, intake_id: str, artifactclass: str) -> bool:
    """Return whether the source must be kept until its hand-over is durable.

    A delivery received through the agent that named a sub-path of its source
    (``source_is_partial``) keeps the source before anything below is read,
    whatever its retention state, its obligation or its class's policy.

    A registered intake answers from its persisted obligation, which later policy
    changes never touch: an obligated intake keeps the source until it is
    durably ``handed_over`` (``handover_unresolved`` keeps it), and a
    registered intake without an obligation never keeps it. Before
    registration, while no row exists or the row is not registered, the class's
    current policy decides. This is the wipe statement; ``release_safe`` stays
    the separate eject statement.
    """

    if source_is_partial(session, intake_id):
        return True
    intake = session.get(Intake, intake_id)
    if intake is not None:
        if intake.handover_team_root is not None:
            return intake.retention_state != RetentionState.HANDED_OVER
        if intake.status == IntakeStatus.REGISTERED:
            return False
    policy = session.get(ArtifactClassPolicyRecord, artifactclass)
    return policy is not None and policy.handover_team_root is not None


def intake_status(row: grpc_store.GrpcIntake) -> IntakeStatusView:
    """Return the externally visible status and marker errors for an intake row."""

    status, errors = marker_status(intake_landing_path(row))
    if status is not None:
        return IntakeStatusView(
            status=status,
            errors=errors,
            release_safe=release_safe_for_status(row, status),
        )
    status = "verifying" if row.state == "committed" else row.state
    return IntakeStatusView(
        status=status,
        errors=[],
        release_safe=release_safe_for_status(row, status),
    )


def intake_landing_path(row: grpc_store.GrpcIntake) -> Path:
    """Return the server-side landing directory for a gRPC intake row."""

    return Path(row.landing_root) / row.intake_id


def intake_receipt_bytes(row: grpc_store.GrpcIntake) -> int | None:
    """Return bytes copied to the landing receipt ledger, if the ledger is readable."""

    summary = intake_receipt_summary(row)
    return None if summary is None else summary.bytes_total


@dataclass(frozen=True)
class IntakeReceiptSummary:
    """Summary of durable file receipts already appended by the server."""

    bytes_total: int
    file_count: int


def intake_receipt_summary(row: grpc_store.GrpcIntake) -> IntakeReceiptSummary | None:
    """Return copied bytes and relpaths, caching immutable terminal ledgers."""

    path = intake_landing_path(row) / RECEIPTS_NAME
    if row.state in {"committed", "aborted"}:
        return _terminal_receipt_summary(str(path), row.state)
    return _read_receipt_summary(path)


def _terminal_receipt_summary(
    receipt_path: str,
    terminal_state: str,
) -> IntakeReceiptSummary | None:
    """Memoize only successful immutable terminal-ledger reads."""

    try:
        return _cached_terminal_receipt_summary(receipt_path, terminal_state)
    except _ReceiptSummaryUnavailable:
        return None


class _ReceiptSummaryUnavailable(Exception):
    """Prevent a missing or temporarily unreadable ledger from entering the cache."""


@lru_cache(maxsize=1024)
def _cached_terminal_receipt_summary(
    receipt_path: str,
    terminal_state: str,
) -> IntakeReceiptSummary:
    """Cache a bounded count-and-bytes summary for one terminal ledger."""

    del terminal_state
    summary = _read_receipt_summary(Path(receipt_path))
    if summary is None:
        raise _ReceiptSummaryUnavailable
    return summary


def _read_receipt_summary(path: Path) -> IntakeReceiptSummary | None:
    """Parse a receipt ledger without applying terminal-state caching."""

    if not path.exists():
        return None
    total = 0
    relpaths: set[str] = set()
    try:
        data = path.read_bytes()
        text = data[: data.rfind(b"\n") + 1].decode("utf-8")
        for line in text.splitlines():
            if not line:
                continue
            payload = json.loads(line)
            relpaths.add(str(payload["relpath"]))
            total += int(payload["bytes"])
    except Exception:
        return None
    return IntakeReceiptSummary(bytes_total=total, file_count=len(relpaths))


def release_safe_for_status(row: grpc_store.GrpcIntake, status: str) -> bool:
    """Return whether an online-card source may be released for this status."""

    return row.source_kind == "card" and status in {"committed", "verifying", "verified"}


def marker_status(intake_dir: Path) -> tuple[str | None, list[str]]:
    """Read a watcher terminal marker, if one exists."""

    for name, status in (
        ("intake.discrepancy.json", "discrepancy"),
        ("intake.quarantined.json", "quarantined"),
        ("intake.verified.json", "verified"),
    ):
        marker = intake_dir / name
        if marker.exists():
            return status, _marker_errors(marker)
    return None, []


def _marker_errors(path: Path) -> list[str]:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return [f"unreadable marker: {path.name}"]
    details = payload.get("details") if isinstance(payload, dict) else None
    if not isinstance(details, dict):
        return []
    errors: list[str] = []
    for key in ("missing", "extra", "mismatched", "errors"):
        value = details.get(key)
        if value:
            errors.append(f"{key}: {value}")
    return errors

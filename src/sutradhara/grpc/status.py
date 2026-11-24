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


def source_copy_checked_in_database(session: Session, intake_id: str) -> bool:
    """Return the database half of "the source's copy is checked" for a delivery.

    The source is the source as the agent offered it (a removable volume, a
    fixed drive, an upload root). True exactly when all four hold, and false
    when either row is missing:

    (a) the delivery has a ``grpc_intake`` row and its receive named no sub-path
        of the source (``source_is_partial`` is false): a source is not checked
        because one of its folders is, and a delivery that did not come through
        the agent has no such row and no counts;
    (b) its catalogue row is ``registered`` and still ``held``: before
        registration nothing has validated the delivery, and in any other
        retention state the copy is handed over (the keep statement already
        frees the source), in doubt, out of normal retention, going or gone;
    (c) that row's ``skipped_count`` is 0, NULL being unknown and not zero: a
        skipped entry is footage that is not in the copy;
    (d) the ``grpc_intake`` row's ``committed_file_count`` is above zero and its
        ``readback_file_count`` equals it: a receive with read-back off counts
        zero read back, and a row committed before the counts existed has NULL.

    This half is not the fact alone: it is true for a registered delivery whose
    markers later show a discrepancy. The other half is the markers on the
    share, ``verified_without_errors``, and the fact is both. This is the only
    place the four conditions are written. It reads the database only and
    catches nothing.
    """

    delivery = grpc_store.get_intake(session, intake_id)
    if delivery is None or source_is_partial(session, intake_id):
        return False
    intake = session.get(Intake, intake_id)
    registered_held_and_whole = intake is not None and (
        intake.status == IntakeStatus.REGISTERED
        and intake.retention_state == RetentionState.HELD
        and intake.skipped_count == 0
    )
    committed = delivery.committed_file_count
    every_file_read_back = (
        committed is not None and committed > 0 and delivery.readback_file_count == committed
    )
    return registered_held_and_whole and every_file_read_back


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


def verified_without_errors(status: str | None, errors: list[str]) -> bool:
    """Return the marker half of "the source's copy is checked" for a delivery.

    True exactly when ``status`` is ``verified`` and ``errors`` is empty, the
    two being what ``marker_status`` returns and what an ``IntakeStatusView``
    carries. Both are needed: a discrepancy or quarantine marker outranks the
    verified one, and a verified marker that cannot be parsed or that lists
    errors still reads as ``verified``, with errors.

    This half is not the fact alone: it is true for a delivery of one folder of
    its source, with skipped entries or with no read-back. The other half is
    ``source_copy_checked_in_database``, and the fact is both. This is the only
    place the marker condition is written.
    """

    return status == "verified" and not errors


def source_copy_verified_on_share(intake_dir: Path) -> bool:
    """Return the marker half of "the source's copy is checked", read from the share.

    Reads the delivery's markers in ``intake_dir`` once (``marker_status``) and
    answers ``verified_without_errors`` of them. A share error other than
    absence (an ``OSError`` from the read) answers false: a copy whose markers
    cannot be read is not called checked.

    This half is not the fact alone, as ``verified_without_errors`` says: the
    caller asks ``source_copy_checked_in_database`` first and reads the share
    only when that is true, outside its database session.
    """

    try:
        status, errors = marker_status(intake_dir)
    except OSError:
        return False
    return verified_without_errors(status, errors)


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

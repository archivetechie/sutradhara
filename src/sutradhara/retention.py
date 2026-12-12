"""Authoritative retention gates and the only temporary-byte deletion funnel.

Receipts are audit evidence only.  Every decision below is re-derived from
authoritative catalog columns; remote witnesses are collected before SQLite
write reservations and are reused only for the immediately following act pass.
"""

from __future__ import annotations

import datetime as dt
import errno
import hashlib
import json
import os
import secrets
import shutil
import stat
import uuid
from collections import Counter
from collections.abc import Collection, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass, replace
from pathlib import Path, PurePosixPath
from typing import Any, Generic, Literal, TypeVar

from sqlalchemy import func, inspect, select
from sqlalchemy.orm import Session, joinedload, lazyload

from sutradhara import handover_fs, share_probe
from sutradhara.archive_predicate import submission_is_archived
from sutradhara.backend import factory
from sutradhara.backend.port import (
    BackendLocator,
    ByteRange,
    RetentionWitnessBackend,
    StorageBackend,
    VerifyObserver,
    VerifyResult,
    WitnessResult,
)
from sutradhara.catalog.models import (
    Arrangement,
    ArtifactClassPool,
    Backend,
    Copy,
    IngestItem,
    Intake,
    OffsiteConfirmation,
    Pool,
    RetentionEvent,
)
from sutradhara.catalog.types import (
    ArrangementStatus,
    IntakeStatus,
    RetentionState,
)
from sutradhara.durability import AssetTarget, durable_placements
from sutradhara.intake import _intake_id_day, _receive_start, media_kind_for_path
from sutradhara.jobs.models import Job, JobStatus, ReconciliationCondition
from sutradhara.jobs.reconcilers.conditions import CONDITION_SATISFIED
from sutradhara.jobs.reconcilers.derivation import DOMAIN as DERIVATION_DOMAIN
from sutradhara.jobs.reconcilers.derivation import (
    derivation_entries_for_intake,
    derivation_entries_for_item,
    make_target_key,
    parse_target_key,
)
from sutradhara.jobs.reconcilers.profiles import entries_for
from sutradhara.occurrence import (
    _coverage_holds,
    _covering_copy_figures,
    _original_predicate,
    _originals,
    _receipt_rows,
    _stored_name,
    preview_deadline,
)
from sutradhara.replication import (
    PoolTarget,
    ReplicationError,
    ReplicationPolicyMissing,
    _copy_media_id,
    target_pools,
)
from sutradhara.restore import _fsync_directory
from sutradhara_receive.transient import is_transient_share_error as _transient_text

DEFAULT_STAGING_GRACE_DAYS = 30
DEFAULT_BATCH_LIMIT = 25
HANDOVER_BATCH_LIMIT = 50
RECENT_FLIP_WINDOW = dt.timedelta(hours=24)
WITNESS_MAX_AGE = dt.timedelta(seconds=5)
CLOUD_BLOB_PREFIX = "cloud-blob:"
POLICY_FINGERPRINT_VERSION = "v1"
TOMBSTONE_BASENAME_VERSION = "v1"
TERMINAL_DERIVATION_CONDITIONS = {CONDITION_SATISFIED}
HANDOVER_RECEIPT_NAME = "handed-over.json"
# The console's incoming root: a delivery received from below it may sit in a dated folder.
_INCOMING_ROOT_VARIABLE = "SUTRA_INCOMING_ROOT"

_EVENT_DETAIL_KEYS: dict[str, frozenset[str]] = {
    "released": frozenset({"copy_ids"}),
    "cloud_blob_deleted": frozenset({"bundle_id", "copy_ids", "outcome", "copy_outcomes"}),
    "staging_deleted": frozenset({"path"}),
    "release_attempted": frozenset({"policy_fingerprint"}),
    "purge_attempted": frozenset({"path", "grace_days"}),
    "staging_tombstoned": frozenset({"source_path", "tombstone_path"}),
    "staging_purge_held": frozenset({"reasons"}),
    "batch_invoked": frozenset({"action", "limit", "candidate_count", "dry_run", "refused"}),
    "batch_refused": frozenset(
        {"action", "limit", "candidate_count", "dry_run", "refused", "reason"}
    ),
    "grace_overridden": frozenset({"grace_days", "default_grace_days"}),
    "abandoned": frozenset({"reason", "previous_state"}),
    "correction_recorded": frozenset({"kind", "reason"}),
    "offsite_confirmed": frozenset({"shipment_id", "confirmed_by"}),
    "skipped_entries_accepted": frozenset({"skipped_count", "reason"}),
    "handover_attempted": frozenset(
        {"source_path", "destination_path", "source_inode", "source_created"}
    ),
    "staging_handed_over": frozenset({"source_path", "destination_path", "outcome"}),
    "handover_unresolved": frozenset({"source_path", "destination_path"}),
    "handover_resolved": frozenset({"resolution", "reason"}),
    "handover_relocated": frozenset({"source_path", "destination_path"}),
}
_HANDOVER_OUTCOMES = frozenset({"moved", "recovered", "moved-by-team"})
_HANDOVER_RESOLUTION = "moved-by-team"

PurgeStatusValue = Literal[
    "not-applicable",
    "grace-active",
    "eligible",
    "tombstone-gc-pending",
    "abandoned",
]


class RetentionError(RuntimeError):
    """Base class for retention gate and deletion failures."""


@dataclass(frozen=True)
class PoolGateStatus:
    """Durability decision for one asset and one recipe pool."""

    pool_id: str
    offsite_gate: bool
    satisfied: bool
    copy_id: int | None
    media_id: str | None
    reason: str | None = None


@dataclass(frozen=True)
class AssetGateStatus:
    """Durability decision for one ingest item."""

    ingest_item_id: int
    logical_asset_hash: str
    artifactclass: str
    releasable: bool
    pools: tuple[PoolGateStatus, ...]


@dataclass(frozen=True)
class PurgeStatus:
    """API/CLI projection of the stage-2 disposition."""

    status: str
    assessed_at: dt.datetime


@dataclass(frozen=True)
class IntakeGateStatus:
    """Full retention gate decision for one intake."""

    intake_id: str
    retention_state: str
    releasable: bool
    holds: tuple[str, ...]
    assets: tuple[AssetGateStatus, ...]
    released_at: dt.datetime | None
    staging_deleted_at: dt.datetime | None
    grace_deadline: dt.datetime | None
    purge_status: PurgeStatus


@dataclass(frozen=True)
class RetentionRunResult:
    """Result of one retention-run attempt for an intake."""

    intake_id: str
    released: bool
    deleted_copy_ids: tuple[int, ...]
    reason: str


@dataclass(frozen=True)
class StagingSweepResult:
    """Result of one staging sweep attempt for an intake."""

    intake_id: str
    purged: bool
    deleted_path: str | None
    reason: str


@dataclass(frozen=True)
class HandoverResult:
    """Result of one hand-over attempt for an intake."""

    intake_id: str
    handed_over: bool
    destination_path: str | None
    reason: str
    reasons: tuple[str, ...] = ()


@dataclass(frozen=True)
class HandoverBatchResult:
    """One pass of the hand-over stage over the released, obligated deliveries."""

    limit: int
    candidate_count: int
    refused: bool
    share_available: bool
    share_fault: str | None
    results: tuple[HandoverResult, ...]


@dataclass(frozen=True)
class BatchCandidate:
    """Read-only tripwire evidence for one intake."""

    intake_id: str
    release_condition: str
    evidence: tuple[str, ...]
    recent_flip: bool


@dataclass(frozen=True)
class BatchHold:
    """Authoritative reasons one pre-pass intake cannot act."""

    intake_id: str
    reasons: tuple[str, ...]


@dataclass(frozen=True)
class RetentionBatchResult:
    """One logged batch invocation and its action results."""

    operation_id: str
    action: str
    limit: int
    candidate_count: int
    refused: bool
    dry_run: bool
    all_held: bool
    candidates: tuple[BatchCandidate, ...]
    holds: tuple[BatchHold, ...]
    results: tuple[RetentionRunResult | StagingSweepResult, ...]
    reason: str

    @property
    def exit_code(self) -> int:
        return 2 if self.refused or self.all_held else 0


@dataclass(frozen=True)
class _WitnessEvidence:
    """A witness observation and the copy coordinates it describes."""

    backend_id: int
    locator: BackendLocator
    expected_hash: bytes
    eligible: bool
    result: WitnessResult | None
    observed_at: dt.datetime


@dataclass(frozen=True)
class _WitnessRequest:
    """Detached witness input prepared without making a remote call."""

    copy_id: int
    backend_id: int
    eligible: bool
    adapter: RetentionWitnessBackend | None
    locator: BackendLocator
    expected_hash: bytes
    error: str | None = None


WitnessAnswers = dict[int, _WitnessEvidence]


def _witness_matches_copy(witness: _WitnessEvidence, copy: Copy) -> bool:
    """Check the observed coordinates against the copy loaded by this gate."""
    return (
        witness.backend_id == copy.backend_id
        and witness.locator == dict(copy.native_locator)
        and witness.expected_hash == bytes(copy.integrity_hash)
    )


@dataclass(frozen=True)
class _GateAssessment:
    status: IntakeGateStatus
    witnesses: WitnessAnswers


# One covering copy as a receipt is bound to it: the copy's id, its bundle's id and
# the three figures of the originals it covers (``occurrence._covering_copy_figures``).
_CoveringEntry = tuple[int, str | None, int, int, int]


@dataclass
class _GateEvidence:
    """What the obligated gate used under a lock, handed back to bind a receipt."""

    covering: frozenset[_CoveringEntry] = frozenset()
    originals: int = 0


_R = TypeVar("_R")


@dataclass(frozen=True)
class _MoveFinished(Generic[_R]):
    """A move ended the call itself; its own writes are committed or rolled back."""

    result: _R


class _Reprepare:
    """A move's in-lock validation found its no-lock preparation out of date."""


class _Move(Generic[_R]):
    """What one move of the shared commit loop supplies; ``_commit_move`` owns the rest.

    The loop decides the order: the pre-pass with no lock, the reservation, then
    the lock that acts. A move never begins a transaction for the loop, with one
    exception: in ``prepare_act`` the hand-over's moves read what a receipt needs
    inside a read transaction of their own, opened and ended there. A move may
    end the loop's transaction only where it ends the call: in ``held``, or by
    returning ``_MoveFinished``.
    """

    admitted_state: RetentionState = RetentionState.RELEASED
    grace_days: int

    def prepare(self, session: Session, row: Intake, holds: list[str]) -> None:
        """With no lock, after the gate: prepare, and add the move's own holds."""

    def held(self, session: Session, row: Intake, reasons: list[str]) -> _R:
        """Record a hold the move's way, end the transaction and give the result."""
        raise NotImplementedError

    def reserve(self, session: Session, row: Intake) -> list[str]:
        """Under the reservation's lock: look the attempt event up, then write it."""
        raise NotImplementedError

    def prepare_act(self, session: Session, row: Intake) -> list[str]:
        """With no lock, after the reservation: prepare what the act publishes."""
        return []

    def validate(
        self, session: Session, row: Intake, evidence: _GateEvidence
    ) -> list[str] | _MoveFinished[_R] | _Reprepare:
        """Under the lock that acts, after the gate: the move's own checks."""
        return []

    def act(self, session: Session, row: Intake) -> list[str] | _MoveFinished[_R]:
        """The act itself, the last step before the completion writes."""
        raise NotImplementedError

    def complete(self, session: Session, row: Intake) -> None:
        """The state and event writes of a completed act; the loop commits them."""
        raise NotImplementedError

    def finish(self, session: Session, row: Intake) -> _R:
        """After the commit: the result."""
        raise NotImplementedError


class _PolicyBackend(StorageBackend):
    """Read-only placeholder used to reuse ``target_pools`` policy expansion."""

    def __init__(self, name: str) -> None:
        self._name = name

    @property
    def name(self) -> str:
        return self._name

    def enumerate(self) -> Any:
        return iter(())

    def read_range(self, locator: BackendLocator, byte_range: ByteRange) -> bytes:
        raise NotImplementedError

    def verify(
        self, locator: BackendLocator, *, observe: VerifyObserver | None = None
    ) -> VerifyResult:
        raise NotImplementedError


def confirm_offsite(
    session: Session,
    *,
    media_id: str,
    confirmed_by: str,
    shipment_id: str | None = None,
    confirmed_at: dt.datetime | None = None,
) -> tuple[OffsiteConfirmation, bool]:
    """Confirm known media offsite and append the matching media receipt."""
    if not media_id:
        raise ValueError("media_id must be non-empty")
    if not confirmed_by:
        raise ValueError("confirmed_by must be non-empty")
    if not _known_media_id(session, media_id):
        raise RetentionError(f"media id {media_id!r} matches no known copy")
    existing = session.get(OffsiteConfirmation, media_id)
    if existing is not None and existing.revoked_at is None:
        return existing, False
    now = confirmed_at or _utcnow()
    if existing is None:
        row = OffsiteConfirmation(
            media_id=media_id,
            confirmed_by=confirmed_by,
            shipment_id=shipment_id,
            confirmed_at=now,
        )
        session.add(row)
    else:
        row = existing
        row.confirmed_by = confirmed_by
        row.shipment_id = shipment_id
        row.confirmed_at = now
        row.revoked_at = None
        row.revoked_by = None
    _add_event(
        session,
        subject_type="media",
        subject_id=media_id,
        action="offsite_confirmed",
        operation_id=f"offsite-confirm:{media_id}:{uuid.uuid4()}",
        actor=confirmed_by,
        at=now,
        detail={"shipment_id": shipment_id, "confirmed_by": confirmed_by},
    )
    session.flush()
    return row, True


def revoke_offsite(
    session: Session,
    *,
    media_id: str,
    actor: str,
    reason: str,
) -> tuple[OffsiteConfirmation, bool]:
    """Attribute and persist an offsite-confirmation correction."""
    if not actor or not reason:
        raise ValueError("actor and reason must be non-empty")
    row = session.get(OffsiteConfirmation, media_id)
    if row is None:
        raise RetentionError(f"offsite confirmation {media_id!r} does not exist")
    if row.revoked_at is not None:
        return row, False
    confirmation_receipt = session.scalars(
        select(RetentionEvent)
        .where(
            RetentionEvent.subject_type == "media",
            RetentionEvent.subject_id == media_id,
            RetentionEvent.action == "offsite_confirmed",
        )
        .order_by(RetentionEvent.event_id.desc())
        .limit(1)
    ).first()
    if confirmation_receipt is None:
        raise RetentionError(f"offsite confirmation {media_id!r} has no receipt to supersede")
    now = _utcnow()
    row.revoked_at = now
    row.revoked_by = actor
    _add_event(
        session,
        subject_type="media",
        subject_id=media_id,
        action="correction_recorded",
        operation_id=f"offsite-revoke:{media_id}:{uuid.uuid4()}",
        actor=actor,
        at=now,
        detail={"kind": "offsite-revocation", "reason": reason},
        supersedes_source="retention_event",
        supersedes_event_id=confirmation_receipt.event_id,
    )
    session.flush()
    return row, True


def abandon_retention(
    session: Session,
    intake: Intake | str,
    *,
    actor: str,
    reason: str,
) -> bool:
    """Move HELD/RELEASED to terminal ABANDONED without deleting bytes."""
    if not actor or not reason:
        raise ValueError("actor and reason must be non-empty")
    try:
        if isinstance(intake, Intake):
            identity = inspect(intake).identity
            intake_id = identity[0] if identity is not None else intake.intake_id
        else:
            intake_id = intake
        _begin_immediate(session)
        row = _require_intake(session, intake_id)
        if row.retention_state == RetentionState.ABANDONED:
            session.rollback()
            return False
        if row.retention_state not in (RetentionState.HELD, RetentionState.RELEASED):
            refusal = f"cannot abandon intake in state={row.retention_state}"
            session.rollback()
            raise RetentionError(refusal)
        previous_state = str(row.retention_state)
        now = _utcnow()
        row.retention_state = RetentionState.ABANDONED
        _add_event(
            session,
            intake_id=row.intake_id,
            subject_type="intake",
            subject_id=row.intake_id,
            action="abandoned",
            operation_id=f"abandon:{row.intake_id}:{uuid.uuid4()}",
            actor=actor,
            at=now,
            detail={"reason": reason, "previous_state": previous_state},
        )
        session.commit()
        return True
    except BaseException:
        session.rollback()
        raise


def releasable(session: Session, intake: Intake | str) -> bool:
    """Return True iff the intake passes every stage-1 gate without mutation."""
    return retention_status(session, intake).releasable


def accept_skipped_entries(
    session: Session, intake: Intake | str, *, actor: str, reason: str
) -> bool:
    """Accept a known positive skipped count once, without rewriting the count."""
    if not actor.strip() or not reason.strip():
        raise ValueError("actor and reason must be non-blank")
    row = _get_intake(session, intake)
    if row.handover_team_root is None:
        raise RetentionError("intake has no handover obligation")
    if row.skipped_count is None or row.skipped_count <= 0:
        raise RetentionError("acceptance requires a known positive skipped count")
    operation_id = f"accept-skipped:{row.intake_id}"
    if (
        session.scalar(
            select(RetentionEvent.event_id).where(
                RetentionEvent.action == "skipped_entries_accepted",
                RetentionEvent.operation_id == operation_id,
            )
        )
        is not None
    ):
        return False
    if row.retention_state not in (RetentionState.HELD, RetentionState.RELEASED):
        raise RetentionError(f"cannot accept skipped entries in state {row.retention_state}")
    _add_once_event(
        session,
        intake_id=row.intake_id,
        action="skipped_entries_accepted",
        operation_id=operation_id,
        actor=actor,
        detail={"skipped_count": row.skipped_count, "reason": reason},
    )
    return True


def retention_status(
    session: Session,
    intake: Intake | str,
    *,
    grace_days: int = DEFAULT_STAGING_GRACE_DAYS,
) -> IntakeGateStatus:
    """Report gate truth; witness failures become hold reasons, never errors."""
    row = _get_intake(session, intake)
    status = _assess_intake(session, row, grace_days=grace_days).status
    return replace(status, purge_status=_standing_staging_hold(session, row, status.purge_status))


def purge_status(
    session: Session,
    intake: Intake | str,
    *,
    grace_days: int = DEFAULT_STAGING_GRACE_DAYS,
) -> PurgeStatus:
    """Return the reasoned stage-2 projection without unnecessary witnesses."""
    row = _get_intake(session, intake)
    now = _utcnow()
    if row.retention_state == RetentionState.TOMBSTONED:
        return PurgeStatus("tombstone-gc-pending", now)
    if row.retention_state == RetentionState.ABANDONED:
        return PurgeStatus("abandoned", now)
    if row.retention_state != RetentionState.RELEASED:
        return PurgeStatus("not-applicable", now)
    if row.handover_team_root is not None:
        return PurgeStatus("not-applicable", now)
    status = _assess_intake(session, row, grace_days=grace_days).status.purge_status
    return _standing_staging_hold(session, row, status)


def _standing_staging_hold(session: Session, row: Intake, status: PurgeStatus) -> PurgeStatus:
    """Show the latest sweep's path or inventory hold in public status reads only.

    Batch candidate selection must retain the live projection so a later sweep
    can retry the delivery and clear a hold whose cause has been removed.
    """
    if status.status != "eligible" or row.released_at is None:
        return status
    event = session.scalar(
        select(RetentionEvent)
        .where(
            RetentionEvent.action == "staging_purge_held",
            RetentionEvent.intake_id == row.intake_id,
            RetentionEvent.operation_id == f"purge:{row.intake_id}",
        )
        .order_by(RetentionEvent.at.desc(), RetentionEvent.event_id.desc())
        .limit(1)
    )
    if event is None or _as_utc(event.at) < _as_utc(row.released_at):
        return status
    reasons = (event.detail or {}).get("reasons")
    if isinstance(reasons, list):
        for reason in reasons:
            if isinstance(reason, str) and reason.startswith(
                ("staging-unlisted:", "staging-path:")
            ):
                return replace(status, status=f"blocked:{reason}")
    return status


def run_retention(
    session: Session,
    intake: Intake | str,
    *,
    actor: str,
    _witness_answers: WitnessAnswers | None = None,
) -> RetentionRunResult:
    """Release one intake using attempt-commit/delete/outcome-commit ordering."""
    if not actor:
        raise ValueError("actor must be non-empty")
    row = _get_intake(session, intake)
    intake_id = row.intake_id
    if row.retention_state != RetentionState.HELD:
        return RetentionRunResult(intake_id, False, (), f"state={row.retention_state}")

    witnesses = _fresh_witness_answers(session, row, _witness_answers)
    precheck = _local_gate_status(session, row, witnesses, require_held=True)
    if not precheck.releasable:
        return RetentionRunResult(intake_id, False, (), _hold_reason(precheck))

    operation_id = f"release:{intake_id}"
    session.commit()
    row = _require_intake(session, intake_id)
    witnesses = _fresh_witness_answers(session, row, witnesses)
    _begin_immediate(session)
    row = _require_intake(session, intake_id)
    reserved = _local_gate_status(session, row, witnesses, require_held=True)
    if not reserved.releasable:
        session.rollback()
        return RetentionRunResult(intake_id, False, (), _hold_reason(reserved))
    fingerprint = _intake_policy_fingerprint(session, row)
    _add_once_event(
        session,
        intake_id=intake_id,
        action="release_attempted",
        operation_id=operation_id,
        actor=actor,
        detail={"policy_fingerprint": fingerprint},
    )
    cloud_copies = tuple(_cloud_blob_copies(session, intake_id))
    session.commit()

    outcomes: list[dict[str, object]] = []
    for copy in cloud_copies:
        outcome = _delete_copy_object(copy)
        outcomes.append({"copy_id": copy.id, "outcome": outcome})
    aggregate_outcome = (
        "already-absent"
        if not outcomes or all(item["outcome"] == "already-absent" for item in outcomes)
        else "deleted"
    )

    # The gate passed before the deletions; a covering copy may have turned
    # since. Witness answers are refreshed outside the lock, and the lock that
    # writes the release evaluates the whole gate again, for every class.
    row = _require_intake(session, intake_id)
    witnesses = _fresh_witness_answers(session, row, witnesses)
    _begin_immediate(session)
    row = _require_intake(session, intake_id)
    if row.retention_state != RetentionState.HELD:
        session.rollback()
        return RetentionRunResult(intake_id, False, (), f"state={row.retention_state}")
    second_gate = _local_gate_status(session, row, witnesses, require_held=True)
    now = _utcnow()
    copy_ids = tuple(copy.id for copy in cloud_copies)
    for copy_id in copy_ids:
        copy = session.get(Copy, copy_id)
        if copy is not None and copy.deleted_at is None:
            copy.deleted_at = now
    if second_gate.releasable:
        row.retention_state = RetentionState.RELEASED
        row.released_at = now
        row.release_policy_fingerprint = fingerprint
    elif not copy_ids:
        session.commit()
        return RetentionRunResult(intake_id, False, copy_ids, _hold_reason(second_gate))
    # A completed deletion is recorded even when the intake must stay held.
    deleted = _add_once_event(
        session,
        intake_id=intake_id,
        action="cloud_blob_deleted",
        operation_id=operation_id,
        actor=actor,
        at=now,
        detail={
            "bundle_id": _cloud_bundle_id(intake_id),
            "copy_ids": list(copy_ids),
            "outcome": aggregate_outcome,
            "copy_outcomes": outcomes,
        },
    )
    if not second_gate.releasable:
        session.commit()
        return RetentionRunResult(intake_id, False, copy_ids, _hold_reason(second_gate))
    # A release that completes on a later pass still names the copies an
    # earlier pass of this operation deleted.
    _add_once_event(
        session,
        intake_id=intake_id,
        action="released",
        operation_id=operation_id,
        actor=actor,
        at=now,
        detail={"copy_ids": list((deleted.detail or {}).get("copy_ids", copy_ids))},
    )
    session.commit()
    return RetentionRunResult(intake_id, True, copy_ids, "released")


def sweep_staging(
    session: Session,
    intake: Intake | str,
    *,
    actor: str,
    grace_days: int = DEFAULT_STAGING_GRACE_DAYS,
    break_glass: bool = False,
    _witness_answers: WitnessAnswers | None = None,
    _grace_override_evented: bool = False,
) -> StagingSweepResult:
    """Re-gate, atomically tombstone, then idempotently garbage-collect staging."""
    if not actor:
        raise ValueError("actor must be non-empty")
    row = _get_intake(session, intake)
    intake_id = row.intake_id
    if row.handover_team_root is not None:
        return StagingSweepResult(intake_id, False, None, "handover-obligation")
    if row.retention_state == RetentionState.PURGED:
        return StagingSweepResult(intake_id, False, None, "already-purged")
    if row.retention_state == RetentionState.ABANDONED:
        return StagingSweepResult(intake_id, False, None, "abandoned")
    if grace_days < DEFAULT_STAGING_GRACE_DAYS and not break_glass:
        return StagingSweepResult(intake_id, False, None, "grace-below-floor")
    if grace_days < DEFAULT_STAGING_GRACE_DAYS and not _grace_override_evented:
        _record_grace_override(session, actor=actor, grace_days=grace_days)
        session.commit()

    if row.retention_state == RetentionState.TOMBSTONED:
        return _resume_tombstone_gc(session, row, actor=actor)
    if row.retention_state != RetentionState.RELEASED or row.released_at is None:
        return StagingSweepResult(intake_id, False, None, f"state={row.retention_state}")

    return _commit_move(
        session,
        row,
        _PurgeMove(intake_id, actor=actor, grace_days=grace_days),
        witness_answers=_witness_answers,
    )


def _move_prepass(
    session: Session,
    row: Intake,
    move: _Move[Any],
    witness_answers: WitnessAnswers | None,
) -> tuple[WitnessAnswers, list[str]]:
    """The pre-pass of one move: the gate's holds, then the move's, with no lock."""
    witnesses = _fresh_witness_answers(session, row, witness_answers)
    holds = _purge_holds(
        session,
        row,
        witnesses,
        grace_days=move.grace_days,
        now=_utcnow(),
        _admitted_state=move.admitted_state,
    )
    move.prepare(session, row, holds)
    return witnesses, holds


def _commit_move(
    session: Session,
    row: Intake,
    move: _Move[_R],
    *,
    witness_answers: WitnessAnswers | None,
) -> _R:
    """Commit a staging purge, hand-over or manual resolution (design 3.5).

    After the pre-pass and durable reservation, each acting transaction derives
    the row and the whole gate again. Judge witness ages after validation against
    the moment that transaction took the lock.
    """
    intake_id = row.intake_id
    witnesses, precheck_holds = _move_prepass(session, row, move, witness_answers)
    if precheck_holds:
        return move.held(session, row, precheck_holds)

    session.commit()
    row = _require_intake(session, intake_id)
    witnesses = _fresh_witness_answers(session, row, witnesses)
    _begin_immediate(session)
    row = _require_intake(session, intake_id)
    reservation_holds = _purge_holds(
        session,
        row,
        witnesses,
        grace_days=move.grace_days,
        now=_utcnow(),
        _admitted_state=move.admitted_state,
    )
    if not reservation_holds:
        reservation_holds = move.reserve(session, row)
    if reservation_holds:
        return move.held(session, row, reservation_holds)
    session.commit()
    stopped = move.prepare_act(session, row)
    if stopped:
        return move.held(session, row, stopped)

    # Check ages after local validation, as of transaction B's lock acquisition.
    # Time spent validating under the lock does not age the observations.
    # A stale observation rolls B back for one refresh outside any transaction.
    # A new B re-derives every local predicate.
    refreshed_after_stale = False
    reprepared = False
    while True:
        _begin_immediate(session)
        lock_at = _utcnow()
        row = _require_intake(session, intake_id)
        evidence = _GateEvidence()
        commitment_holds = _purge_holds(
            session,
            row,
            witnesses,
            grace_days=move.grace_days,
            now=_utcnow(),
            _admitted_state=move.admitted_state,
            _evidence=evidence,
        )
        if commitment_holds:
            return move.held(session, row, commitment_holds)
        checked = move.validate(session, row, evidence)
        if isinstance(checked, _MoveFinished):
            return checked.result
        if isinstance(checked, _Reprepare):
            # What the move prepared with no lock no longer matches what this
            # lock derived: prepare once more with no lock, then derive again.
            session.rollback()
            if reprepared:
                raise RuntimeError("a move asked to prepare its act a third time")
            row = _require_intake(session, intake_id)
            stopped = move.prepare_act(session, row)
            if stopped:
                return move.held(session, row, stopped)
            reprepared = True
            continue
        if checked:
            return move.held(session, row, checked)
        if _witness_answers_stale(witnesses, now=lock_at):
            requests = (
                None
                if refreshed_after_stale
                else _prepare_witness_requests(
                    session,
                    row,
                )
            )
            session.rollback()
            if refreshed_after_stale:
                row = _require_intake(session, intake_id)
                return move.held(session, row, ["rem-unconfirmed"])
            if requests is None:
                raise RuntimeError("witness refresh was requested without prepared requests")
            if session.in_transaction():
                raise RuntimeError("witness refresh must run outside a transaction")
            witnesses = _execute_witness_requests(requests)
            refreshed_after_stale = True
            continue

        acted = move.act(session, row)
        if isinstance(acted, _MoveFinished):
            return acted.result
        if acted:
            return move.held(session, row, acted)
        move.complete(session, row)
        session.commit()
        return move.finish(session, row)


def _staging_unlisted_hold(session: Session, row: Intake) -> str | None:
    """Refuse a purge unless every payload entry belongs to the received catalogue.

    Inspect names and lstat types only; derivations live in the job cache. Missing
    metadata or unreadable directories cannot establish a complete inventory.
    """
    from sutradhara_receive.core import DATA_DIR_NAME

    roots: set[Path] = set()
    listed: set[Path] = set()
    unreadable: set[str] = set()
    collisions: set[str] = set()
    for item in _intake_items(session, row):
        metadata = item.item_metadata or {}
        if "generated_by" in metadata:
            if "payload_root" in metadata:
                collisions.add(item.as_received_path)
            continue
        source = metadata.get("source_path")
        payload = metadata.get("payload_root")
        if not isinstance(source, str) or not source or not isinstance(payload, str) or not payload:
            unreadable.add(item.as_received_path)
            continue
        roots.add(Path(payload).absolute())
        listed.add(Path(source).absolute())
        index = metadata.get("package_index_path")
        if index is not None:
            if isinstance(index, str) and index:
                listed.add(Path(index).absolute())
            else:
                unreadable.add(item.as_received_path)
    if collisions:
        return f"staging-unlisted:derivation-collision:{min(collisions)}"
    if unreadable:
        return f"staging-unlisted:unreadable:{min(unreadable)}"

    if not roots:
        staging_root = _staging_root_for_intake(row)
        if staging_root is None:
            return "staging-unlisted:unreadable:data"
        data_root = staging_root / DATA_DIR_NAME
        try:
            if not stat.S_ISDIR(data_root.lstat().st_mode):
                return "staging-unlisted:unreadable:data"
        except FileNotFoundError:
            return None
        except OSError:
            return "staging-unlisted:unreadable:data"
        try:
            with os.scandir(data_root) as scan:
                if next(scan, None) is not None:
                    return "staging-unlisted:no-received-root"
        except OSError:
            return "staging-unlisted:unreadable:data"

    unlisted: dict[Path, str] = {}
    for root in sorted(roots):
        try:
            _assert_no_symlink_components(root)
        except (OSError, ValueError, RetentionError):
            unreadable.add(str(root))
            continue
        pending = [root]
        while pending:
            directory = pending.pop()
            try:
                with os.scandir(directory) as scan:
                    paths = sorted(Path(entry.path) for entry in scan)
            except OSError:
                unreadable.add(directory.relative_to(root).as_posix())
                continue
            for path in paths:
                relpath = path.relative_to(root).as_posix()
                try:
                    mode = path.lstat().st_mode
                except OSError:
                    unreadable.add(relpath)
                    continue
                if stat.S_ISDIR(mode):
                    pending.append(path)
                elif not stat.S_ISREG(mode) or path not in listed:
                    unlisted.setdefault(path, relpath)
    if unreadable:
        return f"staging-unlisted:unreadable:{min(unreadable)}"
    if unlisted:
        return f"staging-unlisted:{len(unlisted)}:{min(unlisted.values())}"
    return None


class _PurgeMove(_Move[StagingSweepResult]):
    """The purge move: tombstone the staging root, then garbage-collect it."""

    def __init__(self, intake_id: str, *, actor: str, grace_days: int) -> None:
        self.intake_id = intake_id
        self.actor = actor
        self.grace_days = grace_days
        self.operation_id = f"purge:{intake_id}"
        self._paths: tuple[Path, Path] | None = None

    def _resolved_paths(self) -> tuple[Path, Path]:
        if self._paths is None:
            raise RuntimeError("purge precheck passed without resolved staging and tombstone paths")
        return self._paths

    def prepare(self, session: Session, row: Intake, holds: list[str]) -> None:
        try:
            self._paths = _preflight_staging_paths(row)
        except RetentionError as exc:
            holds.append(f"staging-path:{exc}")
            self._paths = None
        if self._paths is not None and self._paths[0].exists():
            hold = _staging_unlisted_hold(session, row)
            if hold is not None:
                holds.append(hold)

    def held(self, session: Session, row: Intake, reasons: list[str]) -> StagingSweepResult:
        _record_purge_hold(session, row, actor=self.actor, reasons=reasons)
        session.commit()
        return StagingSweepResult(self.intake_id, False, None, reasons[0])

    def reserve(self, session: Session, row: Intake) -> list[str]:
        staging_root, _tombstone_path = self._resolved_paths()
        _add_once_event(
            session,
            intake_id=self.intake_id,
            action="purge_attempted",
            operation_id=self.operation_id,
            actor=self.actor,
            detail={"path": str(staging_root), "grace_days": self.grace_days},
        )
        return []

    def validate(
        self, session: Session, row: Intake, evidence: _GateEvidence
    ) -> list[str] | _MoveFinished[StagingSweepResult] | _Reprepare:
        # Unguarded as it always was: a RetentionError here leaves the caller
        # to roll the transaction back.
        self._paths = _preflight_staging_paths(row)
        if self._paths[0].exists():
            hold = _staging_unlisted_hold(session, row)
            if hold is not None:
                return [hold]
        return []

    def act(self, session: Session, row: Intake) -> list[str] | _MoveFinished[StagingSweepResult]:
        staging_root, tombstone_path = self._resolved_paths()
        _atomic_tombstone(staging_root, tombstone_path, row.intake_id)
        return []

    def complete(self, session: Session, row: Intake) -> None:
        staging_root, tombstone_path = self._resolved_paths()
        now = _utcnow()
        row.retention_state = RetentionState.TOMBSTONED
        row.staging_tombstoned_at = now
        row.staging_tombstone_path = str(tombstone_path)
        _add_once_event(
            session,
            intake_id=self.intake_id,
            action="staging_tombstoned",
            operation_id=self.operation_id,
            actor=self.actor,
            at=now,
            detail={"source_path": str(staging_root), "tombstone_path": str(tombstone_path)},
        )

    def finish(self, session: Session, row: Intake) -> StagingSweepResult:
        return _resume_tombstone_gc(session, row, actor=self.actor)


class _ShareFault(Exception):
    """A transient share error inside the hand-over: never a verdict, never a hold."""


@dataclass(frozen=True)
class _ShareSetting:
    """The site's storage kind and sentinels, read once per call."""

    kind: str
    sentinels: tuple[str, ...]
    probe_timeout: float


# Each root keeps the mount facts of this admission, in held, Team order.
_Roots = dict[Path, tuple[_ShareSetting, handover_fs.ShareMount, int | None]]
_FirstSource = tuple[Path, int, handover_fs.FolderIdentity]
# None is proven absence. False is an occupied, non-directory name.
_Observation = handover_fs.FolderIdentity | Literal[False] | None


@dataclass(frozen=True)
class _HandoverAttempt:
    source: Path
    destination: Path
    inode: int
    created: int | None
    _has_created: bool = True
    _valid: bool = True

    def refusal(self, share: _ShareSetting) -> str | None:
        if not self._valid:
            return "handover-identity:EINVAL"
        if share.kind == "local":
            return None if self.created is None else "handover-identity:EINVAL"
        if not _server_number(self.inode):
            return "handover-identity:EINVAL"
        if not self._has_created or self.created is None:
            return "no-recorded-creation-time"
        return None

    def matches(self, observation: _Observation) -> bool:
        return observation == handover_fs.FolderIdentity(self.inode, self.created)


_Inventory = tuple[tuple[str, str, int], ...]


@dataclass(frozen=True)
class _PreparedReceipt:
    """A receipt written to its temporary name with no lock, waiting to be bound."""

    temporary: Path
    final: Path
    handed_over_at: dt.datetime
    entries: frozenset[_CoveringEntry]
    rows: int
    inventory: _Inventory
    payload: bytes


_PLAN_RETRY = "retry"
_PLAN_RECOVERED = "recovered"
_PLAN_TAKEN = "taken"
_PLAN_UNRESOLVED = "unresolved"


def handover_staging(
    session: Session,
    intake: Intake | str,
    *,
    actor: str,
    _witness_answers: WitnessAnswers | None = None,
    _share_probed: bool = False,
    _share: _ShareSetting | None = None,
    _first_source: _FirstSource | None = None,
) -> HandoverResult:
    """Move one verified delivery's data to the team's folder, or say what holds it."""
    if not actor:
        raise ValueError("actor must be non-empty")
    try:
        row = _get_intake(session, intake)
        intake_id = row.intake_id
        if row.handover_team_root is None:
            return HandoverResult(intake_id, False, None, "not-obligated")
        if row.retention_state != RetentionState.RELEASED or row.released_at is None:
            return HandoverResult(intake_id, False, None, f"state={row.retention_state}")
        share = _share if _share is not None else _share_setting()
        if not share.sentinels or not (
            _share_probed or share_probe.probe_share(share.sentinels, share.probe_timeout)
        ):
            return HandoverResult(intake_id, False, None, "share-unavailable")
        move = _HandoverMove(intake_id, actor=actor, share=share)
        move.first_source = _first_source
    except BaseException:
        # A batch shares one session: no exception leaves with a transaction open.
        session.rollback()
        raise
    try:
        move.look(session, row)
        if move.plan == _PLAN_UNRESOLVED:
            unresolved = move.confirm_unresolved(session)
            if unresolved is not None:
                return unresolved
        return _commit_move(session, row, move, witness_answers=_witness_answers)
    except _ShareFault:
        session.rollback()
        return HandoverResult(intake_id, False, None, "share-transient")
    except OSError as exc:
        # Every share call maps its own errors; this keeps a stray one from
        # leaving raw (the CLI reports only RetentionError and ValueError).
        session.rollback()
        if _is_transient(exc):
            return HandoverResult(intake_id, False, None, "share-transient")
        raise RetentionError(f"hand-over of {intake_id!r} met a file-system error: {exc}") from exc
    except BaseException:
        session.rollback()
        raise
    finally:
        _remove_unpublished(move.temporaries)


def handover_staging_batch(
    session: Session,
    *,
    actor: str,
    batch_limit: int | None = None,
) -> HandoverBatchResult:
    """The hand-over stage of one pass: a pre-pass with no write, a brake, the moves."""
    if not actor:
        raise ValueError("actor must be non-empty")
    limit = HANDOVER_BATCH_LIMIT if batch_limit is None else batch_limit
    if limit <= 0:
        raise ValueError("batch_limit must be greater than zero")
    try:
        rows = [
            row
            for row in _candidate_intakes(session, None, (RetentionState.RELEASED,))
            if row.handover_team_root is not None and row.released_at is not None
        ]
        if not rows:
            return HandoverBatchResult(limit, 0, False, True, None, ())
        share = _share_setting()
        if not share.sentinels or not share_probe.probe_share(share.sentinels, share.probe_timeout):
            return HandoverBatchResult(limit, 0, False, False, None, ())

        # Step 1 of the hand-over for every row, without its writes.
        looked: list[tuple[Intake, _HandoverMove, WitnessAnswers | None, list[str]]] = []
        for row in rows:
            # A rollback expires the row: what a result names is read before it.
            intake_id = row.intake_id
            move = _HandoverMove(intake_id, actor=actor, share=share)
            try:
                move.look(session, row)
                if move.plan == _PLAN_UNRESOLVED:
                    looked.append((row, move, None, []))
                    continue
                witnesses, holds = _move_prepass(session, row, move, None)
            except _ShareFault:
                session.rollback()
                return HandoverBatchResult(limit, 0, False, True, intake_id, ())
            except OSError as exc:
                session.rollback()
                if _is_transient(exc):
                    return HandoverBatchResult(limit, 0, False, True, intake_id, ())
                raise RetentionError(
                    f"hand-over of {intake_id!r} met a file-system error: {exc}"
                ) from exc
            looked.append((row, move, witnesses, holds))

        results: list[HandoverResult] = []
        candidates: list[tuple[str, WitnessAnswers | None, _FirstSource | None]] = []
        for row, move, answers, holds in looked:
            if move.would_act(holds):
                candidates.append((row.intake_id, answers, move.first_source))
            else:
                results.append(move.held(session, row, holds))
        refused = len(candidates) > limit
        if candidates:
            _record_batch_invocation(
                session,
                operation_id=f"batch:handover:{uuid.uuid4()}",
                actor=actor,
                action="handover",
                limit=limit,
                candidate_count=len(candidates),
                dry_run=False,
                refused=refused,
            )
            session.commit()
        share_fault: str | None = None
        if not refused:
            for intake_id, answers, first_source in candidates:
                result = handover_staging(
                    session,
                    intake_id,
                    actor=actor,
                    _witness_answers=answers,
                    _share_probed=True,
                    _share=share,
                    _first_source=first_source,
                )
                if result.reason == "share-transient":
                    # Never a verdict: the pass ends here and the next one recovers.
                    share_fault = intake_id
                    break
                results.append(result)
        return HandoverBatchResult(
            limit, len(candidates), refused, True, share_fault, tuple(results)
        )
    except BaseException:
        # The pass shares one session: no exception leaves with a transaction open.
        session.rollback()
        raise


class _HandoverMove(_Move[HandoverResult]):
    """The hand-over move: rename ``data`` into the team's folder, never replacing."""

    grace_days = 0

    def __init__(self, intake_id: str, *, actor: str, share: _ShareSetting) -> None:
        self.intake_id = intake_id
        self.actor = actor
        self.share = share
        self.operation_id = f"handover:{intake_id}"
        self.staging_root: Path | None = None
        self.roots: _Roots = {}
        self.first_source: _FirstSource | None = None
        self.share_holds: list[str] = []
        self.attempt: _HandoverAttempt | None = None
        self.plan: str | None = None
        self.plan_hold: str | None = None
        self.receipt: _PreparedReceipt | None = None
        self.temporaries: list[Path] = []
        self.reprepared = False
        self.outcome = "moved"

    def look(self, session: Session, row: Intake) -> None:
        """Step 1's reads before the gate: the share, the attempt and what it means."""
        self.staging_root, self.share_holds = _handover_share_holds(row, self.share, self.roots)
        self.attempt = _handover_attempt(session, self.intake_id)
        self.plan = self.plan_hold = None
        if self.attempt is not None and not self.share_holds:
            self.share_holds, parent_present = _attempt_mismatch_holds(
                row, self.staging_root, self.attempt, self.roots
            )
            if not self.share_holds:
                self.plan, self.plan_hold = _classify_handover(
                    self.attempt, self.share, self._held_folder(), self.roots, parent_present
                )

    def would_act(self, holds: list[str]) -> bool:
        """Whether a pass would move, retry, complete or record an unresolved move."""
        return self.plan == _PLAN_UNRESOLVED or not holds

    def confirm_unresolved(self, session: Session) -> HandoverResult | None:
        """Record an unresolved move if the lock's own look still classifies it so."""
        _begin_immediate(session)
        row = _require_intake(session, self.intake_id)
        if row.retention_state != RetentionState.RELEASED or row.released_at is None:
            reason = f"state={row.retention_state}"
            session.rollback()
            return HandoverResult(self.intake_id, False, None, reason)
        self.look(session, row)
        if self.plan != _PLAN_UNRESOLVED:
            session.rollback()
            return None
        return self._record_unresolved(session, row)

    def _record_unresolved(self, session: Session, row: Intake) -> HandoverResult:
        attempt = self._recorded_attempt()
        _add_once_event(
            session,
            intake_id=self.intake_id,
            action="handover_unresolved",
            operation_id=self.operation_id,
            actor=self.actor,
            detail={
                "source_path": str(attempt.source),
                "destination_path": str(attempt.destination),
            },
        )
        row.retention_state = RetentionState.HANDOVER_UNRESOLVED
        session.commit()
        refusal = attempt.refusal(self.share)
        reasons = (refusal,) if refusal == "no-recorded-creation-time" else ()
        return HandoverResult(self.intake_id, False, None, "unresolved", reasons)

    def _recorded_attempt(self) -> _HandoverAttempt:
        if self.attempt is None:
            raise RuntimeError("the hand-over reached its act without a recorded attempt")
        return self.attempt

    def _held_folder(self) -> Path:
        if self.staging_root is None:
            raise RuntimeError("the hand-over reached its act without a validated held folder")
        return self.staging_root

    def _source(self) -> tuple[handover_fs.FolderIdentity | None, str | None]:
        root = self._held_folder()
        path = root / "data"
        found, hold = _observe(path, root, self.roots, "staging-path:")
        if not found:
            return None, hold or "handover-source:not-a-directory"
        if self.share.kind == "cifs":
            current = (path, self.roots[root][1].device, found)
            if self.first_source is None:
                self.first_source = current
            elif self.first_source != current:
                return None, "handover-source:changed"
        return found, None

    def prepare(self, session: Session, row: Intake, holds: list[str]) -> None:
        own: list[str] = []
        if not self.share_holds:
            staging_root = self._held_folder()
            team_root = Path(str(row.handover_team_root))
            if self.attempt is None:
                _, source_hold = self._source()
                if source_hold is not None:
                    own.append(source_hold)
                _, destination_hold = _handover_destination(session, row, team_root, self.roots)
                if destination_hold is not None:
                    own.append(destination_hold)
            elif self.plan_hold is not None:
                own.append(self.plan_hold)
            elif self.plan == _PLAN_TAKEN:
                own.append("handover-destination:taken")
            # Nothing is moved on a share that cannot make a directory durable.
            for directory in (team_root, staging_root):
                try:
                    _fsync_directory(directory)
                except OSError as exc:
                    own.append(_share_hold(exc, "handover-fsync"))
                    break
        holds[:0] = self.share_holds
        holds.extend(own)

    def held(self, session: Session, row: Intake, reasons: list[str]) -> HandoverResult:
        if row.retention_state != self.admitted_state or row.released_at is None:
            # Another writer took the intake: nothing is written for it here.
            reason = f"state={row.retention_state}"
            session.rollback()
            return HandoverResult(self.intake_id, False, None, reason)
        _record_handover_hold(session, row, actor=self.actor, reasons=reasons)
        session.commit()
        return HandoverResult(self.intake_id, False, None, reasons[0], tuple(reasons))

    def reserve(self, session: Session, row: Intake) -> list[str]:
        attempt = _handover_attempt(session, self.intake_id)
        if attempt is not None:
            # After a crash the source may be gone: its recorded values stand.
            self.attempt = attempt
            return []
        self.staging_root, share_holds = _handover_share_holds(row, self.share, self.roots)
        if share_holds:
            return share_holds
        source = self._held_folder() / "data"
        found, source_hold = self._source()
        if found is None:
            return [source_hold or "handover-source:not-a-directory"]
        team_root = Path(str(row.handover_team_root))
        destination, destination_hold = _handover_destination(session, row, team_root, self.roots)
        drift = _reread_roots(self.roots)
        if drift is not None:
            return [drift]
        if destination is None:
            return [destination_hold or "handover-destination:taken"]
        _add_once_event(
            session,
            intake_id=self.intake_id,
            action="handover_attempted",
            operation_id=self.operation_id,
            actor=self.actor,
            detail={
                "source_path": str(source),
                "destination_path": str(destination),
                "source_inode": found.inode,
                "source_created": found.created,
            },
        )
        self.attempt = _HandoverAttempt(source, destination, found.inode, found.created)
        return []

    def prepare_act(self, session: Session, row: Intake) -> list[str]:
        attempt = self._recorded_attempt()
        self.receipt, stopped = _prepare_receipt(
            session,
            row,
            self._held_folder(),
            destination=attempt.destination,
            created=self.temporaries,
        )
        return [stopped] if stopped is not None else []

    def validate(
        self, session: Session, row: Intake, evidence: _GateEvidence
    ) -> list[str] | _MoveFinished[HandoverResult] | _Reprepare:
        attempt = self._recorded_attempt()
        self.staging_root, holds = _handover_share_holds(row, self.share, self.roots)
        if holds:
            return holds
        holds, parent_present = _attempt_mismatch_holds(row, self.staging_root, attempt, self.roots)
        if holds:
            return holds
        self.plan, plan_hold = _classify_handover(
            attempt, self.share, self._held_folder(), self.roots, parent_present
        )
        if plan_hold is not None:
            return [plan_hold]
        if self.plan == _PLAN_UNRESOLVED:
            return _MoveFinished(self._record_unresolved(session, row))
        if self.plan == _PLAN_TAKEN:
            return ["handover-destination:taken"]
        receipt = self.receipt
        if receipt is not None and _receipt_is_bound(receipt, evidence, self._held_folder()):
            if self.plan != _PLAN_RETRY:
                return []
            if receipt.inventory == _handover_inventory(session, row):
                hold = _held_files_hold(attempt.source, row.intake_id, receipt.inventory)
                return [hold] if hold is not None else []
        if self.reprepared:
            return ["handover-receipt:stale"]
        self.reprepared = True
        return _Reprepare()

    def act(self, session: Session, row: Intake) -> list[str] | _MoveFinished[HandoverResult]:
        attempt = self._recorded_attempt()
        staging_root = self._held_folder()
        team_root = Path(str(row.handover_team_root))
        # A destination recorded directly in the team root has no date folder.
        date_folder = (
            attempt.destination.parent if attempt.destination.parent != team_root else None
        )
        if date_folder is not None:
            # A retry makes the date folder; a recovered move only checks it again.
            date_hold = _ready_date_folder(
                session, team_root, date_folder, make=self.plan == _PLAN_RETRY, roots=self.roots
            )
            if date_hold is not None:
                return [date_hold]
            if self.plan == _PLAN_RETRY:
                hold = _check_child(attempt.destination, team_root, self.roots)
                if hold:
                    return [hold]
        if self.plan == _PLAN_RETRY:
            failure = None
            try:
                handover_fs.rename_noreplace(attempt.source, attempt.destination)
            except OSError as exc:
                failure = exc
            # Leave the handler before re-reading. Its errno must not be the
            # exception context of a separate observation failure.
            if failure is not None:
                holds, parent_present = _attempt_mismatch_holds(
                    row, staging_root, attempt, self.roots
                )
                if holds:
                    return holds
                self.plan, hold = _classify_handover(
                    attempt, self.share, staging_root, self.roots, parent_present, after_error=True
                )
                if hold:
                    return [hold]
                if self.plan == _PLAN_TAKEN:
                    return ["handover-destination:taken"]
                if self.plan == _PLAN_RETRY:
                    return [_share_hold(failure, "handover-rename")]
                if self.plan == _PLAN_UNRESOLVED:
                    return _MoveFinished(self._record_unresolved(session, row))
        self.outcome = "recovered" if self.plan == _PLAN_RECOVERED else "moved"
        failed = _publish_handover(
            attempt.destination.parent, staging_root, self.receipt, self.temporaries, self.roots
        )
        if failed is None:
            return []
        # The bytes are in the team's folder and the attempt is recorded: leave
        # the intake released, so that the next pass completes the move.
        session.rollback()
        _begin_immediate(session)
        row = _require_intake(session, self.intake_id)
        return _MoveFinished(self.held(session, row, [failed]))

    def complete(self, session: Session, row: Intake) -> None:
        attempt = self._recorded_attempt()
        if self.receipt is None:
            raise RuntimeError("the hand-over completed without a published receipt")
        row.retention_state = RetentionState.HANDED_OVER
        _add_once_event(
            session,
            intake_id=self.intake_id,
            action="staging_handed_over",
            operation_id=self.operation_id,
            actor=self.actor,
            at=self.receipt.handed_over_at,
            detail={
                "source_path": str(attempt.source),
                "destination_path": str(attempt.destination),
                "outcome": self.outcome,
            },
        )

    def finish(self, session: Session, row: Intake) -> HandoverResult:
        return HandoverResult(
            self.intake_id,
            True,
            str(self._recorded_attempt().destination),
            "handed-over" if self.outcome == "moved" else "recovered",
        )


def resolve_handover(
    session: Session,
    intake: Intake | str,
    *,
    actor: str,
    reason: str,
) -> HandoverResult:
    """Complete an unresolved hand-over the team finished by hand; rename nothing."""
    if not actor.strip() or not reason.strip():
        raise ValueError("actor and reason must be non-blank")
    try:
        row = _get_intake(session, intake)
        intake_id = row.intake_id
        if row.retention_state != RetentionState.HANDOVER_UNRESOLVED:
            raise RetentionError(f"cannot resolve a hand-over in state={row.retention_state}")
        if row.handover_team_root is None:
            raise RetentionError("intake has no handover obligation")
        attempt = _handover_attempt(session, intake_id)
        if attempt is None:
            raise RetentionError(f"intake {intake_id!r} has no recorded hand-over attempt")
        share = _share_setting()
        refusal = f"cannot resolve the hand-over of {intake_id!r}"
        if not share.sentinels or not share_probe.probe_share(share.sentinels, share.probe_timeout):
            raise RetentionError(f"{refusal}: share-unavailable")
        move = _ResolveMove(intake_id, actor=actor, reason=reason, share=share, attempt=attempt)
    except BaseException:
        # Every refusal leaves with no transaction open, as the move's own do.
        session.rollback()
        raise
    try:
        return _commit_move(session, row, move, witness_answers=None)
    except _ShareFault as exc:
        session.rollback()
        raise RetentionError(f"{refusal}: share-transient") from exc
    except OSError as exc:
        session.rollback()
        raise RetentionError(f"{refusal}: {exc}") from exc
    except BaseException:
        session.rollback()
        raise
    finally:
        _remove_unpublished(move.temporaries)


class _ResolveMove(_Move[HandoverResult]):
    """The third move: the team moved the data; record it and write the receipt.

    It checks no identity of the source or the destination and never renames,
    creates or deletes a directory. Every hold refuses, and nothing is written.
    """

    admitted_state = RetentionState.HANDOVER_UNRESOLVED
    grace_days = 0

    def __init__(
        self,
        intake_id: str,
        *,
        actor: str,
        reason: str,
        share: _ShareSetting,
        attempt: _HandoverAttempt,
    ) -> None:
        self.intake_id = intake_id
        self.actor = actor
        self.reason = reason
        self.share = share
        self.attempt = attempt
        self.operation_id = f"handover:{intake_id}"
        self.staging_root: Path | None = None
        self.roots: _Roots = {}
        self.receipt: _PreparedReceipt | None = None
        self.temporaries: list[Path] = []
        self.reprepared = False

    def _held_folder(self) -> Path:
        if self.staging_root is None:
            raise RuntimeError("resolve reached its act without a validated held folder")
        return self.staging_root

    def prepare(self, session: Session, row: Intake, holds: list[str]) -> None:
        self.staging_root, share_holds = _handover_share_holds(row, self.share, self.roots)
        holds[:0] = (
            share_holds
            or _attempt_mismatch_holds(row, self.staging_root, self.attempt, self.roots)[0]
        )

    def held(self, session: Session, row: Intake, reasons: list[str]) -> HandoverResult:
        session.rollback()
        words = handover_file_number_words(reasons)
        message = f"cannot resolve the hand-over of {self.intake_id!r}: {', '.join(reasons)}"
        if words is not None:
            message += f" {words[0]} {words[1]}"
        raise RetentionError(message)

    def reserve(self, session: Session, row: Intake) -> list[str]:
        # The attempt was recorded by the hand-over; resolve writes none.
        return []

    def prepare_act(self, session: Session, row: Intake) -> list[str]:
        self.receipt, stopped = _prepare_receipt(
            session,
            row,
            self._held_folder(),
            destination=self.attempt.destination,
            created=self.temporaries,
        )
        return [stopped] if stopped is not None else []

    def validate(
        self, session: Session, row: Intake, evidence: _GateEvidence
    ) -> list[str] | _MoveFinished[HandoverResult] | _Reprepare:
        self.staging_root, holds = _handover_share_holds(row, self.share, self.roots)
        holds = (
            holds or _attempt_mismatch_holds(row, self.staging_root, self.attempt, self.roots)[0]
        )
        if holds:
            return holds
        if not _receipt_is_bound(self.receipt, evidence, self._held_folder()):
            if self.reprepared:
                return ["handover-receipt:stale"]
            self.reprepared = True
            return _Reprepare()
        return []

    def act(self, session: Session, row: Intake) -> list[str] | _MoveFinished[HandoverResult]:
        failed = _publish_handover(
            None, self._held_folder(), self.receipt, self.temporaries, self.roots
        )
        return [failed] if failed is not None else []

    def complete(self, session: Session, row: Intake) -> None:
        if self.receipt is None:
            raise RuntimeError("resolve completed without a published receipt")
        _add_once_event(
            session,
            intake_id=self.intake_id,
            action="handover_resolved",
            operation_id=self.operation_id,
            actor=self.actor,
            detail={"resolution": _HANDOVER_RESOLUTION, "reason": self.reason},
        )
        _add_once_event(
            session,
            intake_id=self.intake_id,
            action="staging_handed_over",
            operation_id=self.operation_id,
            actor=self.actor,
            at=self.receipt.handed_over_at,
            detail={
                "source_path": str(self.attempt.source),
                "destination_path": str(self.attempt.destination),
                "outcome": "moved-by-team",
            },
        )
        row.retention_state = RetentionState.HANDED_OVER

    def finish(self, session: Session, row: Intake) -> HandoverResult:
        return HandoverResult(self.intake_id, True, str(self.attempt.destination), "handed-over")


def _share_setting() -> _ShareSetting:
    """Read the storage kind and the sentinels once for one call."""
    kind = handover_fs.storage_kind()
    sentinels, timeout = share_probe.probe_configuration()
    return _ShareSetting(kind, sentinels, timeout)


def _errno_name(exc: OSError) -> str:
    if exc.errno is None:
        return "UNKNOWN"
    return errno.errorcode.get(exc.errno, f"E{exc.errno}")


def _is_transient(exc: BaseException) -> bool:
    """Only non-OS errors can report transient codes through text."""
    pending = [exc]
    seen: set[int] = set()
    while pending:
        current = pending.pop()
        if id(current) in seen:
            continue
        seen.add(id(current))
        if isinstance(current, share_probe.ShareTransientError):
            return True
        if isinstance(current, OSError):
            if current.errno in share_probe.TRANSIENT_SHARE_ERRNOS:
                return True
        # Pass only this link's text so the shared classifier cannot follow
        # a link of its own into a filename-bearing OSError.
        elif _transient_text(str(current)):
            return True
        for link in (current.__cause__, current.__context__):
            if link is not None:
                pending.append(link)
    return False


def _raise_if_transient(exc: BaseException) -> None:
    """Classify before any verdict."""
    if _is_transient(exc):
        raise _ShareFault(str(exc)) from exc


def _share_hold(exc: BaseException, prefix: str) -> str:
    """The hold of the thing being touched, for an error that is not transient."""
    _raise_if_transient(exc)
    if isinstance(exc, OSError):
        return f"{prefix}:{_errno_name(exc)}"
    return f"{prefix}:{exc}"


# Operator-facing text for rename holds that the hand-over retries each pass.
HANDOVER_WAITS: dict[str, tuple[str, str]] = {
    "handover-rename:EBUSY": (
        "Folder in use on the share; will retry.",
        "Nothing to do now: the next hand-over pass tries again. If it stays held, close any file or window open inside the folder.",
    ),
    "handover-rename:EACCES": (
        "The file server refused the move: usually a file or window open inside the folder, otherwise a rights problem; will retry.",
        "Close any file or window open inside the folder. If it stays held, ask the archive administrator to check the rights.",
    ),
}


def handover_file_number_words(reasons: Sequence[str]) -> tuple[str, str] | None:
    """Explain the first whole identity code, preserving the recorded reason order."""
    for reason in reasons:
        if reason in {"handover-share:no-server-inodes", "no-server-inodes"}:
            return (
                "The archive could not confirm the folder at the earlier check.",
                "Ask the archive administrator to check the latest hand-over.",
            )
        prefix = "handover-identity:"
        if not reason.startswith(prefix):
            continue
        suffix = reason[len(prefix) :]
        if suffix == "UNKNOWN" or (
            suffix.startswith("E")
            and (
                type(getattr(errno, suffix, None)) is int
                or (suffix.isascii() and suffix[1:].isdecimal())
            )
        ):
            return (
                "The archive could not confirm the folder.",
                "Ask the archive administrator to check the share.",
            )
    return None


def _handover_share_holds(
    row: Intake, share: _ShareSetting, roots: _Roots
) -> tuple[Path | None, list[str]]:
    """G4's checks of the held folder and the team root, then G3's items 2-5."""
    roots.clear()
    holds: list[str] = []
    staging_root = _staging_root_for_intake(row)
    if staging_root is None:
        holds.append("staging-path:staging root is not recorded")
    else:
        try:
            # The hand-over's own first touch, so that a missing folder is named
            # by its errno; the validation then names everything else.
            os.lstat(staging_root)
            _validate_staging_root(staging_root, row)
        except (RetentionError, OSError) as exc:
            holds.append(_share_hold(exc, "staging-path"))
    team_root = Path(str(row.handover_team_root))
    try:
        team_ok = team_root.is_absolute()
        if team_ok:
            _assert_no_symlink_components(team_root)
            team_ok = stat.S_ISDIR(os.lstat(team_root).st_mode)
    except (RetentionError, OSError) as exc:
        _raise_if_transient(exc)
        team_ok = False
    if not team_ok:
        holds.append("handover-destination:team-root")
    if holds or staging_root is None:
        return staging_root, holds
    try:
        held = handover_fs.share_mount(staging_root)
    except OSError as exc:
        return staging_root, [_share_hold(exc, "staging-path")]
    try:
        team = handover_fs.share_mount(team_root)
    except OSError as exc:
        _raise_if_transient(exc)
        return staging_root, ["handover-destination:team-root"]
    admitted = handover_fs.CIFS_MAGICS if share.kind == "cifs" else handover_fs.LOCAL_MAGICS
    if held.magic not in admitted or team.magic not in admitted:
        holds.append("handover-share:wrong-filesystem")
    if held.device != team.device:
        holds.append("handover-share:different-filesystems")
    if not holds:
        for path, mount in ((staging_root, held), (team_root, team)):
            hold = _admit_root(roots, path, share, mount, team_root)
            if hold:
                return staging_root, [hold]
        if roots[staging_root][2] != roots[team_root][2]:
            holds.append("handover-identity:EXDEV")
    if held.device == team.device and not _sentinel_on_device(share.sentinels, held.device):
        holds.append("handover-share:no-sentinel-on-this-share")
    return staging_root, holds


def _sentinel_on_device(sentinels: tuple[str, ...], device: int) -> bool:
    for sentinel in sentinels:
        try:
            if os.stat(sentinel).st_dev == device:
                return True
        except OSError as exc:
            # A sentinel that cannot be read for good does not count.
            _raise_if_transient(exc)
    return False


def _root_error(path: Path, team_root: Path, exc: OSError) -> str:
    _raise_if_transient(exc)
    if isinstance(exc, handover_fs._MountMismatch):
        return "handover-identity:EXDEV"
    if path == team_root:
        return "handover-destination:team-root"
    return _share_hold(exc, "staging-path")


def _root_fd(path: Path, mount: handover_fs.ShareMount) -> int:
    fd = handover_fs._read(os.open, path, os.O_PATH | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC)
    try:
        if (
            handover_fs._read(os.fstat, fd).st_dev != mount.device
            or handover_fs._fstatfs_magic(fd) != mount.magic
        ):
            raise handover_fs._MountMismatch("root filesystem changed")
        handover_fs._check_path(fd, os.fspath(path))
        return fd
    except BaseException:
        handover_fs._read(os.close, fd)
        raise


def _admit_root(
    roots: _Roots, path: Path, share: _ShareSetting, mount: handover_fs.ShareMount, team_root: Path
) -> str | None:
    mount_id = None
    if share.kind == "cifs":
        try:
            fd = _root_fd(path, mount)
            try:
                mount_id = handover_fs._mount_id(fd)
            finally:
                handover_fs._read(os.close, fd)
        except OSError as exc:
            return _root_error(path, team_root, exc)
    roots[path] = share, mount, mount_id
    return None


def _reread_roots(roots: _Roots) -> str | None:
    """Reopen by name in admission order. Even a coordinated remount is drift."""
    team = next(reversed(roots))
    for path, (share, mount, mount_id) in roots.items():
        if share.kind == "local":
            continue
        try:
            if handover_fs.share_mount(path) != mount:
                return "handover-identity:EXDEV"
            fd = _root_fd(path, mount)
            try:
                if handover_fs._mount_id(fd) != mount_id:
                    return "handover-identity:EXDEV"
            finally:
                handover_fs._read(os.close, fd)
        except OSError as exc:
            return _root_error(path, team, exc)
    return None


def _server_number(value: object) -> bool:
    return type(value) is int and 0 < value < 2**64 - 1


def _handover_attempt(session: Session, intake_id: str) -> _HandoverAttempt | None:
    event = session.scalars(
        select(RetentionEvent).where(
            RetentionEvent.action == "handover_attempted",
            RetentionEvent.operation_id == f"handover:{intake_id}",
        )
    ).one_or_none()
    if event is None or event.detail is None:
        return None
    inode = event.detail.get("source_inode")
    created = event.detail.get("source_created")
    valid = type(inode) is int and inode >= 0 and (created is None or _server_number(created))
    return _HandoverAttempt(
        Path(str(event.detail["source_path"])),
        Path(str(event.detail["destination_path"])),
        inode if type(inode) is int else 0,
        created if type(created) is int else None,
        "source_created" in event.detail,
        valid,
    )


def _attempt_mismatch_holds(
    row: Intake, staging_root: Path | None, attempt: _HandoverAttempt, roots: _Roots
) -> tuple[list[str], bool]:
    """Check the recorded geometry first. The second result says the parent exists."""
    holds: list[str] = []
    if staging_root is None or attempt.source != staging_root / "data":
        holds.append("staging-path:the recorded attempt names another source")
    team_root = Path(str(row.handover_team_root))
    parent = attempt.destination.parent
    if parent == team_root:
        return holds, True
    if parent.parent != team_root:
        holds.append("handover-destination:team-root")
        return holds, False
    found, date_hold = _date_folder_on_share(team_root, parent, roots)
    if date_hold is not None:
        holds.append(date_hold)
    return holds, found is not None


def _local_root_hold(root: Path, roots: _Roots) -> str | None:
    team_root = next(reversed(roots))
    try:
        found = os.lstat(root)
    except OSError as exc:
        _raise_if_transient(exc)
        return (
            "handover-destination:team-root"
            if root == team_root
            else _share_hold(exc, "staging-path")
        )
    if not stat.S_ISDIR(found.st_mode) or found.st_dev != roots[root][1].device:
        return "handover-destination:team-root" if root == team_root else "staging-path:EXDEV"
    return None


def _parent_listing(folder: Path, root: Path, roots: _Roots) -> list[str]:
    _, mount, mount_id = roots[root]
    if mount_id is None:
        return os.listdir(folder)
    return handover_fs._cifs_listing(folder, mount.device, mount_id)


def _observe(
    path: Path, root: Path, roots: _Roots, local_error: str
) -> tuple[_Observation, str | None]:
    """Distinguish a directory, another occupant, proven absence and a failed read."""
    share, mount, mount_id = roots[root]
    fd = None
    if mount_id is not None:
        try:
            fd = _root_fd(root, mount)
        except OSError as exc:
            return None, _root_error(root, next(reversed(roots)), exc)

    def lookup() -> _Observation:
        try:
            found = handover_fs.folder_identity(path, share.kind, mount.device, share_root_fd=fd)
        except FileNotFoundError as exc:
            _raise_if_transient(exc)
            return None
        return found if found is not None else False

    try:
        try:
            if fd is not None and handover_fs._mount_id(fd) != mount_id:
                return None, "handover-identity:EXDEV"
            first = lookup()
            if first is not None:
                return first, None

            # Both CIFS servers can cache a peer's name as absent. Ask for
            # a new enumeration before trusting a second missing lookup.
            try:
                names = _parent_listing(path.parent, root, roots)
            except OSError as exc:
                if mount_id is not None:
                    raise _ShareFault("cannot verify parent listing") from exc
                _raise_if_transient(exc)
                if path.parent != root:
                    return None, _share_hold(exc, "handover-date-folder")
                root_hold = _local_root_hold(root, roots)
                if root_hold:
                    return None, root_hold
                if local_error == "handover-destination:team-root":
                    return None, local_error
                return None, local_error + _errno_name(exc)
            if path.name in names:
                raise _ShareFault("conflicting lookup and listing")
            if any(name.casefold() == path.name.casefold() for name in names):
                if mount_id is not None:
                    raise _ShareFault("conflicting lookup and listing")
                return False, None
            if fd is not None:
                handover_fs._check_path(fd, os.fspath(root))
            else:
                root_hold = _local_root_hold(root, roots)
                if root_hold:
                    return None, root_hold
            if lookup() is not None:
                raise _ShareFault("conflicting directory lookups")
            return None, None
        finally:
            if fd is not None:
                handover_fs._read(os.close, fd)
    except OSError as exc:
        _raise_if_transient(exc)
        if share.kind == "cifs":
            return None, _share_hold(exc, "handover-identity")
        if isinstance(exc, handover_fs._MountMismatch) and local_error == "handover-date-folder:":
            return None, "handover-destination:date-folder"
        return None, local_error + _errno_name(exc) if local_error.endswith(":") else local_error


def _incoming_root() -> PurePosixPath | None:
    """The console's incoming root as the console normalises it, or none when unset."""
    raw = os.environ.get(_INCOMING_ROOT_VARIABLE)
    if raw is None or not raw.strip():
        return None
    if "\0" in raw or not os.path.isabs(raw):
        raise ValueError(f"{_INCOMING_ROOT_VARIABLE} must be an absolute path; got {raw!r}")
    return PurePosixPath(os.path.abspath(raw))


def _dated_ancestor(source_ref: str | None) -> str | None:
    """The nearest folder above the received one, below the incoming root, named as a date.

    The comparison is lexical: nothing on the share is read. A delivery received
    from outside the incoming root (a desk or a device) has no such ancestor.
    """
    root = _incoming_root()
    if root is None or not source_ref:
        return None
    received = PurePosixPath(source_ref)
    if ".." in received.parts:
        return None
    try:
        above = received.relative_to(root).parts[:-1]
    except ValueError:
        return None
    for name in reversed(above):
        if handover_fs._names_its_date(name):
            return name
    return None


def handover_date_folder(source_ref: str | None, started: dt.datetime | None) -> str | None:
    """Share the hand-over's date choice with the console, without reading the share.

    A dated ancestor wins even without a receive start. Otherwise use the
    site's day of the start, when known; an intake id's fallback stays with
    the delivery-specific caller.
    """
    ancestor = _dated_ancestor(source_ref)
    if ancestor is not None:
        return ancestor
    return handover_fs.date_folder(started) if started is not None else None


def _delivery_date_folder(row: Intake, *, started: dt.datetime | None = None) -> str | None:
    """The name of a delivery's date folder; the one place it is decided.

    First the dated folder the delivery was received from below; with none, the
    site's day of the receive's first start; with no start, the day its id names.
    Nothing else is a date: no day is guessed. ``started`` is the start the
    catch-up's dry run would fill, used only while the row has none.
    """
    ancestor = handover_date_folder(
        row.source_ref, row.receive_started_at if row.receive_started_at is not None else started
    )
    if ancestor is not None:
        return ancestor
    day = _intake_id_day(row.intake_id)
    return handover_fs.date_folder(day) if day is not None else None


def _check_date_folder_settings() -> None:
    """Read the zone, the format and the incoming root once: a wrong one is a ``ValueError``."""
    handover_fs.date_folder(_utcnow())
    _incoming_root()


def _handover_locations(
    session: Session,
) -> tuple[frozenset[str], frozenset[str], frozenset[str]]:
    """Return all attempted destinations, current locations and outstanding reservations.

    A delivery's current location is the destination of its newest relocation,
    else of its completion. Only that delivery's completion ends its reservation.
    All three sets contain full paths folded with ``str.casefold``.
    """
    attempts: list[tuple[str, str]] = []
    completed: dict[str, str] = {}
    relocated: dict[str, str] = {}
    events = session.execute(
        select(RetentionEvent.intake_id, RetentionEvent.action, RetentionEvent.detail)
        .where(
            RetentionEvent.action.in_(
                ("handover_attempted", "staging_handed_over", "handover_relocated")
            )
        )
        .order_by(RetentionEvent.at.desc(), RetentionEvent.event_id.desc())
    )
    for intake_id, action, detail in events:
        destination = (detail or {}).get("destination_path")
        if not isinstance(destination, str) or intake_id is None:
            continue
        if action == "handover_attempted":
            attempts.append((intake_id, destination.casefold()))
        else:
            (relocated if action == "handover_relocated" else completed).setdefault(
                intake_id, destination.casefold()
            )
    attempted = frozenset(path for _, path in attempts)
    located = frozenset({**completed, **relocated}.values())
    reserved = frozenset(path for owner, path in attempts if owner not in completed)
    return attempted, located, reserved


def _date_folder_on_share(
    team_root: Path, date_folder: Path, roots: _Roots
) -> tuple[handover_fs.FolderIdentity | None, str | None]:
    found, hold = _observe(date_folder, team_root, roots, "handover-date-folder:")
    if found is False:
        return None, "handover-destination:date-folder"
    if found is not None and roots[team_root][2] is None:
        hold = _local_root_hold(team_root, roots)
        if hold:
            return None, hold
    return found, hold


def _date_folder_holds(
    session: Session, team_root: Path, date_folder: Path, roots: _Roots
) -> tuple[handover_fs.FolderIdentity | None, str | None, frozenset[str]]:
    """An attempted destination or a delivery's location cannot be a date folder."""
    key = str(date_folder).casefold()
    attempted, located, reserved = _handover_locations(session)
    if key in attempted or key in located:
        return None, "handover-destination:date-folder", reserved
    found, hold = _date_folder_on_share(team_root, date_folder, roots)
    return found, hold, reserved


def _ready_date_folder(
    session: Session, team_root: Path, date_folder: Path, *, make: bool, roots: _Roots | None = None
) -> str | None:
    """Under the lock that renames: make the date folder durable, then check it afresh."""
    if roots is None:
        roots = {}
        hold = _team_share_hold(team_root, _share_setting(), roots)
        if hold:
            return hold
    if make:
        try:
            os.mkdir(date_folder)
        except FileExistsError:
            pass
        except OSError as exc:
            return _share_hold(exc, "handover-date-folder")
        try:
            _fsync_directory(team_root)
        except OSError as exc:
            return _share_hold(exc, "handover-fsync")
    found, hold, _ = _date_folder_holds(session, team_root, date_folder, roots)
    return hold or ("handover-destination:date-folder" if found is None else None)


def _name_taken(
    candidate: Path,
    listing: frozenset[str],
    reserved: frozenset[str],
    team_root: Path,
    roots: _Roots,
    *,
    parent_present: bool = True,
) -> tuple[bool, str | None]:
    """A positive listing or reservation vetoes the name before any lookup."""
    if candidate.name.casefold() in listing or str(candidate).casefold() in reserved:
        return True, None
    if not parent_present:
        # Team's listing and the two lookups proved the date parent absent.
        # Check its child after mkdir, including when a peer won the mkdir.
        return False, None
    found, hold = _observe(candidate, team_root, roots, "handover-destination:team-root")
    return found is not None, hold


def _folded_listing(
    folder: Path, team_root: Path, roots: _Roots, *, after_mkdir: bool = False
) -> tuple[frozenset[str], str | None]:
    _, _, mount_id = roots[team_root]
    try:
        names = _parent_listing(folder, team_root, roots)
        return frozenset(entry.casefold() for entry in names), None
    except OSError as exc:
        if after_mkdir and mount_id is not None:
            raise _ShareFault("cannot verify parent listing") from exc
        return frozenset(), _share_hold(
            exc, "handover-date-folder" if mount_id is None else "handover-identity"
        )


def _check_child(destination: Path, team_root: Path, roots: _Roots) -> str | None:
    """After mkdir the child has a real parent. Do not veto our own reservation."""
    listing, hold = _folded_listing(destination.parent, team_root, roots, after_mkdir=True)
    if hold:
        return hold
    taken, hold = _name_taken(destination, listing, frozenset(), team_root, roots)
    return hold or ("handover-destination:taken" if taken else None)


def _handover_destination(
    session: Session, row: Intake, team_root: Path, roots: _Roots
) -> tuple[Path | None, str | None]:
    """Choose the destination of a first move: the date folder, then a name in it.

    The name is the label or the id, then one more; a folder received from the
    share with no label keeps its own name. The date folder is checked before any
    name is tried.
    """
    label = row.label
    if not label and row.source_kind == "share" and row.source_ref:
        # Only a share delivery's source is the received folder; its last component is its name.
        label = PurePosixPath(row.source_ref).name
    name = label if label and handover_fs.safe_component(label) else row.intake_id
    if not handover_fs.safe_component(name):
        return None, "handover-destination:unsafe-name"
    dated = _delivery_date_folder(row)
    if dated is None:
        return None, "handover-destination:no-receive-start"
    date_folder = team_root / dated
    found, hold, reserved = _date_folder_holds(session, team_root, date_folder, roots)
    if hold is not None:
        return None, hold
    listing: frozenset[str] = frozenset()
    if found is not None:
        listing, hold = _folded_listing(date_folder, team_root, roots)
        if hold is not None:
            return None, hold
    candidates = [name]
    # The second name is one more component on the same server: it is tried
    # only when it is safe there too (D-C3a2-2).
    second = f"{name} ({row.intake_id})"
    if handover_fs.safe_component(second):
        candidates.append(second)
    for candidate in (date_folder / choice for choice in candidates):
        taken, hold = _name_taken(
            candidate, listing, reserved, team_root, roots, parent_present=found is not None
        )
        if hold is not None:
            return None, hold
        if not taken:
            return candidate, None
    return None, "handover-destination:taken"


def _classify_handover(
    attempt: _HandoverAttempt,
    share: _ShareSetting,
    staging_root: Path,
    roots: _Roots,
    parent_present: bool,
    *,
    after_error: bool = False,
) -> tuple[str | None, str | None]:
    """Classify both original names, after geometry, using the same admitted roots."""
    refusal = attempt.refusal(share)
    if refusal == "no-recorded-creation-time":
        return _PLAN_UNRESOLVED, None
    if refusal is not None:
        return None, refusal
    source, hold = _observe(attempt.source, staging_root, roots, "staging-path:")
    if hold is not None:
        return None, hold
    destination: _Observation = None
    if parent_present:
        destination, hold = _observe(
            attempt.destination,
            next(reversed(roots)),
            roots,
            "handover-destination:team-root",
        )
        if hold is not None:
            return None, hold
    hold = _reread_roots(roots)
    if hold is not None:
        return None, hold
    if attempt.matches(source):
        if destination is None:
            return _PLAN_RETRY, None
        if after_error and attempt.matches(destination):
            return _PLAN_UNRESOLVED, None
        return _PLAN_TAKEN, None
    if source is None and attempt.matches(destination):
        return _PLAN_RECOVERED, None
    return _PLAN_UNRESOLVED, None


def _handover_inventory(session: Session, row: Intake) -> _Inventory:
    """Re-read the receipt's ordered original names and sizes under the renaming lock."""
    statement = (
        select(IngestItem.as_received_path, _stored_name(), IngestItem.size_bytes)
        .where(_original_predicate(row))
        .order_by(IngestItem.as_received_path, IngestItem.id)
    )
    return tuple((received, member, size) for received, member, size in session.execute(statement))


def _held_files_hold(source: Path, intake_id: str, inventory: _Inventory) -> str | None:
    """Compare literal stored names and sizes without reading payload bytes or following links."""
    prefix = f"{intake_id}/data/"
    missing: dict[str, int] = {}
    for _, member, size in inventory:
        name = member.removeprefix(prefix)
        if (
            name == member
            or name in missing
            or any(part in {"", ".", ".."} for part in name.split("/"))
        ):
            return (
                "Cannot check the held files. The catalogue has an invalid or repeated file name."
            )
        missing[name] = size

    def unreadable(path: str, exc: OSError) -> str:
        # A file name in the exception text can itself contain "(os error 5)".
        if exc.errno in share_probe.TRANSIENT_SHARE_ERRNOS:
            raise _ShareFault(_errno_name(exc)) from exc
        quoted = json.dumps(path, ensure_ascii=True)
        return f"Cannot check the held files. Could not inspect {quoted} ({_errno_name(exc)})."

    extra: list[str] = []
    changed: list[str] = []
    pending = [""]
    while pending:
        directory = pending.pop()
        try:
            with os.scandir(source / directory) as scan:
                for entry in scan:
                    name = f"{directory}/{entry.name}" if directory else entry.name
                    try:
                        found = entry.stat(follow_symlinks=False)
                    except OSError as exc:
                        return unreadable(name, exc)
                    if stat.S_ISDIR(found.st_mode):
                        pending.append(name)
                    elif not stat.S_ISREG(found.st_mode) or name not in missing:
                        extra.append(name)
                    elif missing.pop(name) != found.st_size:
                        changed.append(name)
        except OSError as exc:
            return unreadable(directory or ".", exc)

    if not (missing or extra or changed):
        return None

    def first(names: Collection[str]) -> str:
        return json.dumps(min(names), ensure_ascii=True) if names else "none"

    return (
        "Held files differ from the catalogue. "
        f"Missing {len(missing)} (first {first(missing)}). "
        f"Extra {len(extra)} (first {first(extra)}). "
        f"Different size {len(changed)} (first {first(changed)})."
    )


def _receipt_token() -> str:
    """Fresh randomness for one preparation's temporary name: 32 hexadecimal characters."""
    return secrets.token_hex(16)


def _remove_unpublished(temporaries: list[Path]) -> None:
    """Remove the temporary receipts a call created and did not publish.

    Exactly the paths that call's own exclusive opens returned: never a pattern,
    never a listing of the folder, never another name. A published temporary is
    gone already, since the replace moved its name. No error of a removal changes
    the call's result or its exception.
    """
    for temporary in temporaries:
        with suppress(OSError):
            os.unlink(temporary)


def _prepare_receipt(
    session: Session,
    row: Intake,
    staging_root: Path,
    *,
    destination: Path,
    created: list[Path] | None = None,
) -> tuple[_PreparedReceipt | None, str | None]:
    """With no lock: the rows, the bytes and the temporary file, written and synced.

    The temporary is this preparation's own, ``handed-over.json.<token>.tmp``, and
    is created exclusively: a name that exists is never opened, so nothing is
    truncated and no two preparations share a file. Its path joins ``created`` as
    soon as the open returns, whatever the write after it does, so that the call
    can remove what it does not publish.

    The rows and the figures that bind them are read from one snapshot of the
    catalogue. The driver opens no transaction for a read, so two reads of one
    session each see the newest commit: a deferred transaction is opened here
    before the first read. It takes no write lock and stops no writer. It is
    ended before anything else is done, because a write that starts inside a read
    transaction whose snapshot has aged is refused.
    """
    connection = session.connection()
    if connection.dialect.name == "sqlite":
        connection.exec_driver_sql("BEGIN")
    try:
        rows = _receipt_rows(session, row)
        figures = {entry[0]: entry[1:] for entry in _covering_copy_figures(session, row)}
        # Read here: a commit may expire the row, and a read after it would
        # open a transaction before the file is written.
        intake_id = row.intake_id
    except BaseException:
        session.rollback()
        raise
    session.commit()
    named = {(entry.copy_id, entry.bundle_id) for entry in rows}
    if any(copy_id is None or copy_id not in figures for copy_id, _ in named):
        # The catalogue moved after the reservation's gate passed; the next
        # pass's gate names what is missing.
        return None, "handover-receipt:stale"
    handed_over_at = _utcnow()
    payload = json.dumps(
        {
            "version": 1,
            "intake_id": intake_id,
            "handed_over_at": handed_over_at.isoformat(),
            "destination_path": str(destination),
            "files": [
                {
                    "as_received_path": entry.as_received_path,
                    "member_name": entry.member_name,
                    "sha256": bytes(entry.digest).hex(),
                    "size_bytes": entry.size_bytes,
                    "bundle_id": entry.bundle_id,
                    "copy_id": entry.copy_id,
                    "tape_uuid": (entry.native_locator or {}).get("tape_uuid"),
                }
                for entry in rows
            ],
        }
    ).encode("ascii")
    temporary = staging_root / f"{HANDOVER_RECEIPT_NAME}.{_receipt_token()}.tmp"
    try:
        descriptor = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o644)
        if created is not None:
            created.append(temporary)
        with os.fdopen(descriptor, "wb") as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
    except OSError as exc:
        return None, _share_hold(exc, "handover-receipt")
    return (
        _PreparedReceipt(
            temporary=temporary,
            payload=payload,
            final=staging_root / HANDOVER_RECEIPT_NAME,
            handed_over_at=handed_over_at,
            entries=frozenset(
                (copy_id, bundle_id, *figures[copy_id]) for copy_id, bundle_id in named
            ),
            rows=len(rows),
            inventory=tuple(
                (entry.as_received_path, entry.member_name, entry.size_bytes) for entry in rows
            ),
        ),
        None,
    )


def _receipt_is_bound(
    receipt: _PreparedReceipt | None, evidence: _GateEvidence, staging_root: Path
) -> bool:
    """Every copy the receipt names covers the same originals under this lock.

    An entry carries a copy's three figures of the originals it covers, so a copy
    that covers one original fewer, one more or another one is not among the
    lock's entries.
    """
    return (
        receipt is not None
        and receipt.final.parent == staging_root
        and receipt.entries <= evidence.covering
        and receipt.rows == evidence.originals
    )


def _receipt_matches(path: Path, payload: bytes) -> bool | None:
    """True for our bytes, None for missing, False for every uncertain observation."""
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC)
    except FileNotFoundError:
        return None
    except OSError:
        return False
    try:
        try:
            if not stat.S_ISREG(os.fstat(fd).st_mode):
                return False
            with os.fdopen(fd, "rb", closefd=False) as stream:
                return stream.read(len(payload) + 1) == payload
        finally:
            os.close(fd)
    except OSError:
        return False


def _temporary_only(receipt: _PreparedReceipt, roots: _Roots) -> bool:
    """A missing final is provisional. Conflicting or incomplete evidence keeps the temporary."""
    temporary = _receipt_matches(receipt.temporary, receipt.payload)
    final = _receipt_matches(receipt.final, receipt.payload)
    if temporary is not True or final is not None:
        return False
    root = receipt.final.parent
    try:
        names = _parent_listing(root, root, roots)
        if receipt.temporary.name not in names or any(
            name.casefold() == receipt.final.name.casefold() for name in names
        ):
            return False
        return (
            _receipt_matches(receipt.final, receipt.payload) is None
            and _reread_roots(roots) is None
        )
    except (OSError, _ShareFault):
        return False


def _publish_handover(
    team_root: Path | None,
    staging_root: Path,
    receipt: _PreparedReceipt | None,
    temporaries: list[Path],
    roots: _Roots,
) -> str | None:
    """After a rename: both parents durable; then the receipt. A hold on failure.

    ``resolve`` renamed nothing and passes no team root: it publishes the receipt only.
    """
    if receipt is None:
        raise RuntimeError("the hand-over reached its act without a prepared receipt")
    step = "handover-fsync"
    try:
        if team_root is not None:
            _fsync_directory(team_root)
            _fsync_directory(staging_root)
        step = "handover-receipt"
        os.replace(receipt.temporary, receipt.final)
        temporaries[:] = [path for path in temporaries if path != receipt.temporary]
        step = "handover-fsync"
        _fsync_directory(staging_root)
    except OSError as exc:
        # A failed replace can have moved the file. Only a proven temporary
        # alone still belongs to this call for cleanup. Never remove final.
        if step == "handover-receipt" and not _temporary_only(receipt, roots):
            temporaries[:] = [path for path in temporaries if path != receipt.temporary]
        return _share_hold(exc, step)
    return None


@dataclass(frozen=True)
class _RelocationLine:
    """One line of the catch-up's plan or outcome; ``left`` when the delivery stays where it is."""

    intake_id: str
    text: str
    left: bool = False


@dataclass(frozen=True)
class _Relocations:
    """What the catch-up found: its lines in order, and where a share fault ended it."""

    share_available: bool
    share_fault: str | None
    lines: tuple[_RelocationLine, ...]

    @property
    def left(self) -> int:
        return sum(1 for line in self.lines if line.left)


def relocate_flat_handovers(session: Session, *, actor: str, apply: bool = False) -> _Relocations:
    """Move hand-overs that lie directly in the team root into their date folders.

    Run by the owner with the timers stopped. Without ``apply`` it only says what
    it would do and writes nothing. Folders move and keep their names; only a
    directory with the identity the hand-over recorded is moved. It never deletes
    or replaces, tries each delivery once, and is safe to run again.
    """
    if not actor:
        raise ValueError("actor must be non-empty")
    try:
        share = _share_setting()
        _check_date_folder_settings()
        if not share.sentinels or not share_probe.probe_share(share.sentinels, share.probe_timeout):
            return _Relocations(False, None, ())
        intake_ids = list(
            session.scalars(
                select(Intake.intake_id)
                .where(Intake.handover_team_root.is_not(None))
                .order_by(Intake.intake_id)
            )
        )
        lines: list[_RelocationLine] = []
        # A dry run moves nothing, so it remembers the names it would have taken.
        planned: set[str] = set()
        for intake_id in intake_ids:
            try:
                lines.extend(
                    _relocate_delivery(
                        session, intake_id, share, actor=actor, apply=apply, planned=planned
                    )
                )
            except _ShareFault:
                # Never a verdict: the run ends here and a rerun goes on.
                session.rollback()
                return _Relocations(True, intake_id, tuple(lines))
            except OSError as exc:
                session.rollback()
                if _is_transient(exc):
                    return _Relocations(True, intake_id, tuple(lines))
                raise RetentionError(
                    f"date folder of {intake_id!r} met a file-system error: {exc}"
                ) from exc
        return _Relocations(True, None, tuple(lines))
    except BaseException:
        session.rollback()
        raise


def _held_sentinel(row: Intake) -> dict[str, Any]:
    """The held folder's ``intake.json``, read only after its identity check passes."""
    staging_root = _staging_root_for_intake(row)
    if staging_root is None:
        return {}
    try:
        _validate_sentinel(staging_root, row.intake_id)
        payload = json.loads((staging_root / "intake.json").read_text(encoding="utf-8"))
    except (RetentionError, OSError, ValueError) as exc:
        _raise_if_transient(exc)
        return {}
    return payload if isinstance(payload, dict) else {}


def _current_location(session: Session, intake_id: str) -> Path | None:
    """Where a handed-over delivery is recorded now: its newest relocation, else its completion."""
    relocated: str | None = None
    completed: str | None = None
    events = session.execute(
        select(RetentionEvent.action, RetentionEvent.detail)
        .where(
            RetentionEvent.intake_id == intake_id,
            RetentionEvent.action.in_(("staging_handed_over", "handover_relocated")),
        )
        .order_by(RetentionEvent.at.desc(), RetentionEvent.event_id.desc())
    )
    for action, detail in events:
        destination = (detail or {}).get("destination_path")
        if not isinstance(destination, str):
            continue
        if action == "handover_relocated":
            relocated = relocated or destination
        else:
            completed = completed or destination
    found = relocated or completed
    return Path(found) if found is not None else None


def _team_share_hold(team_root: Path, share: _ShareSetting, roots: _Roots) -> str | None:
    """The team root's half of the hand-over's share checks, for a move inside it."""
    try:
        team_ok = team_root.is_absolute()
        if team_ok:
            _assert_no_symlink_components(team_root)
            team_ok = stat.S_ISDIR(os.lstat(team_root).st_mode)
    except (RetentionError, OSError) as exc:
        _raise_if_transient(exc)
        team_ok = False
    if not team_ok:
        return "handover-destination:team-root"
    try:
        team = handover_fs.share_mount(team_root)
    except OSError as exc:
        _raise_if_transient(exc)
        return "handover-destination:team-root"
    admitted = handover_fs.CIFS_MAGICS if share.kind == "cifs" else handover_fs.LOCAL_MAGICS
    if team.magic not in admitted:
        return "handover-share:wrong-filesystem"
    if not _sentinel_on_device(share.sentinels, team.device):
        return "handover-share:no-sentinel-on-this-share"
    return _admit_root(roots, team_root, share, team, team_root)


def _completed_flat(session: Session, row: Intake) -> bool:
    if row.retention_state != RetentionState.HANDED_OVER:
        return False
    location = _current_location(session, row.intake_id)
    return location is not None and location.parent == Path(str(row.handover_team_root))


def _relocate_delivery(
    session: Session,
    intake_id: str,
    share: _ShareSetting,
    *,
    actor: str,
    apply: bool,
    planned: set[str],
) -> list[_RelocationLine]:
    """For completed flat rows, decide comparability before proposing a start."""
    lines: list[_RelocationLine] = []
    row = _require_intake(session, intake_id)
    started = row.receive_started_at
    if started is None:
        flat = _completed_flat(session, row)
        # Keep the ordinary start lookup outside the lock. A completed flat
        # row must first prove comparability, under the repair lock on apply.
        if not flat:
            started = _receive_start(session, intake_id, _held_sentinel(row))
        repair_lock = apply and (flat or started is not None)
        if repair_lock:
            _begin_immediate(session)
            row = _require_intake(session, intake_id)
            flat = _completed_flat(session, row)
        if flat:
            attempt = _handover_attempt(session, intake_id)
            refusal = "other-inode" if attempt is None else attempt.refusal(share)
            if refusal:
                session.rollback()
                return [_RelocationLine(intake_id, f"left: {refusal}", True)]
        if row.receive_started_at is None:
            if flat or (repair_lock and started is None):
                started = _receive_start(session, intake_id, _held_sentinel(row))
            if started is not None:
                if apply:
                    row.receive_started_at = started
                verb = "start filled" if apply else "would fill start"
                lines.append(_RelocationLine(intake_id, f"{verb} {started.isoformat()}"))
        if repair_lock:
            session.commit()
            row = _require_intake(session, intake_id)
            started = row.receive_started_at
    team_root = Path(str(row.handover_team_root))
    if row.retention_state == RetentionState.HANDED_OVER:
        try:
            if apply:
                # The move is still a separate transaction from any start repair.
                _begin_immediate(session)
                row = _require_intake(session, intake_id)
                team_root = Path(str(row.handover_team_root))
                started = row.receive_started_at
            location = _current_location(session, intake_id)
            if (
                row.retention_state == RetentionState.HANDED_OVER
                and location is not None
                and location.parent == team_root
            ):
                lines.append(
                    _relocate_flat(
                        session,
                        row,
                        location,
                        started,
                        share,
                        actor=actor,
                        apply=apply,
                        planned=planned,
                    )
                )
        finally:
            session.rollback()
    elif row.retention_state in {
        RetentionState.HELD,
        RetentionState.RELEASED,
        RetentionState.HANDOVER_UNRESOLVED,
    }:
        attempt = _handover_attempt(session, intake_id)
        if attempt is not None:
            if attempt.destination.parent == team_root:
                # Its recorded attempt stands: the hand-over completes it flat first.
                lines.append(_RelocationLine(intake_id, "left: pending", True))
        elif _delivery_date_folder(row, started=started) is None:
            lines.append(_RelocationLine(intake_id, "left: no-receive-start", True))
    return lines


def _relocate_flat(
    session: Session,
    row: Intake,
    location: Path,
    started: dt.datetime | None,
    share: _ShareSetting,
    *,
    actor: str,
    apply: bool,
    planned: set[str],
) -> _RelocationLine:
    """Move one flat hand-over into its date folder, or say why it is left."""
    intake_id = row.intake_id
    team_root = Path(str(row.handover_team_root))

    def left(reason: str) -> _RelocationLine:
        return _RelocationLine(intake_id, f"left: {reason}", True)

    attempt = _handover_attempt(session, intake_id)
    if attempt is None:
        return left("other-inode")
    refusal = attempt.refusal(share)
    if refusal:
        return left(refusal)
    dated = _delivery_date_folder(row, started=started)
    if dated is None:
        return left("no-receive-start")
    date_folder = team_root / dated
    destination = date_folder / location.name
    if str(date_folder).casefold() == str(location).casefold():
        return left("named-like-its-date-folder")
    roots: _Roots = {}
    hold = _team_share_hold(team_root, share, roots)
    if hold is not None:
        return left(hold)
    found, hold = _observe(location, team_root, roots, "handover-destination:team-root")
    if hold is not None:
        return left(hold)
    moved_already = found is None
    folder_found, hold, reserved = _date_folder_holds(session, team_root, date_folder, roots)
    if hold is not None:
        return left(hold)
    if moved_already and folder_found is not None:
        found, hold = _observe(destination, team_root, roots, "handover-destination:team-root")
        if hold is not None:
            return left(hold)
    hold = _reread_roots(roots)
    if hold is not None:
        return left(hold)
    if not attempt.matches(found):
        return left("absent" if moved_already else "other-inode")
    if not moved_already:
        listing: frozenset[str] = frozenset()
        if folder_found is not None:
            listing, hold = _folded_listing(date_folder, team_root, roots)
            if hold is not None:
                return left(hold)
        taken, hold = _name_taken(
            destination,
            listing,
            reserved,
            team_root,
            roots,
            parent_present=folder_found is not None,
        )
        if hold is not None:
            return left(hold)
        if taken or str(destination).casefold() in planned:
            return left("taken")
    if not apply:
        planned.add(str(destination).casefold())
        verb = "would record at" if moved_already else "would move to"
        return _RelocationLine(intake_id, f"{verb} {destination}")
    if not moved_already:
        hold = _ready_date_folder(session, team_root, date_folder, make=True, roots=roots)
        if hold is not None:
            return left(hold)
        hold = _check_child(destination, team_root, roots)
        if hold:
            return left("taken" if hold == "handover-destination:taken" else hold)
        failure = None
        try:
            handover_fs.rename_noreplace(location, destination)
        except OSError as exc:
            failure = exc
        if failure is not None:
            flat, hold = _observe(location, team_root, roots, "handover-destination:team-root")
            if hold:
                return left(hold)
            folder_found, hold, _ = _date_folder_holds(session, team_root, date_folder, roots)
            if hold:
                return left(hold)
            child: _Observation = None
            if folder_found is not None:
                child, hold = _observe(
                    destination, team_root, roots, "handover-destination:team-root"
                )
                if hold:
                    return left(hold)
            hold = _reread_roots(roots)
            if hold:
                return left(hold)
            if flat is None:
                if not attempt.matches(child):
                    return left("absent")
                moved_already = True
            elif not attempt.matches(flat) or attempt.matches(child):
                return left("other-inode")
            elif child is not None:
                return left("taken")
            else:
                _raise_if_transient(failure)
                return left(f"busy {_errno_name(failure)}")
    try:
        _fsync_directory(date_folder)
        _fsync_directory(team_root)
    except OSError as exc:
        return left(_share_hold(exc, "handover-fsync"))
    _add_event(
        session,
        intake_id=intake_id,
        subject_type="intake",
        subject_id=intake_id,
        action="handover_relocated",
        operation_id=f"handover-relocate:{intake_id}:{uuid.uuid4()}",
        actor=actor,
        detail={"source_path": str(location), "destination_path": str(destination)},
    )
    session.commit()
    verb = "recorded at" if moved_already else "moved to"
    return _RelocationLine(intake_id, f"{verb} {destination}")


def _record_handover_hold(session: Session, row: Intake, *, actor: str, reasons: list[str]) -> None:
    """Write the hold only when its reasons differ from the last ones recorded."""
    operation_id = f"handover:{row.intake_id}"
    last = session.scalars(
        select(RetentionEvent)
        .where(
            RetentionEvent.intake_id == row.intake_id,
            RetentionEvent.action == "staging_purge_held",
            RetentionEvent.operation_id == operation_id,
        )
        .order_by(RetentionEvent.event_id.desc())
        .limit(1)
    ).first()
    if last is not None and list((last.detail or {}).get("reasons", ())) == list(reasons):
        return
    _add_event(
        session,
        intake_id=row.intake_id,
        subject_type="intake",
        subject_id=row.intake_id,
        action="staging_purge_held",
        operation_id=operation_id,
        actor=actor,
        detail={"reasons": list(reasons)},
    )


def run_retention_batch(
    session: Session,
    *,
    actor: str,
    intake_id: str | None = None,
    batch_limit: int | None = None,
    dry_run: bool = False,
    handover_only: bool = False,
) -> RetentionBatchResult:
    """Logged stage-1 batch funnel with a read-only pre-pass and tripwire."""
    if not actor:
        raise ValueError("actor must be non-empty")
    limit = _batch_limit(batch_limit)
    rows = _candidate_intakes(session, intake_id, (RetentionState.HELD,))
    if handover_only:
        rows = [row for row in rows if row.handover_team_root is not None]
    assessments = [(_assess_intake(session, row), row.intake_id) for row in rows]
    candidates = tuple(
        _batch_candidate(
            session,
            assessment.status,
            release_condition=_release_condition(session, assessment.status),
        )
        for assessment, _ in assessments
        if assessment.status.releasable
    )
    holds = tuple(
        BatchHold(
            candidate_id, assessment.status.holds or (f"state={assessment.status.retention_state}",)
        )
        for assessment, candidate_id in assessments
        if not assessment.status.releasable
    )
    operation_id = f"batch:release:{uuid.uuid4()}"
    refused = len(candidates) > limit
    # The hand-over's release step runs every few minutes: with nothing to
    # release it stays quiet.
    if candidates or not handover_only:
        _record_batch_invocation(
            session,
            operation_id=operation_id,
            actor=actor,
            action="release",
            limit=limit,
            candidate_count=len(candidates),
            dry_run=dry_run,
            refused=refused,
        )
    session.commit()
    results: list[RetentionRunResult] = []
    if not refused and not dry_run:
        by_id = {candidate.intake_id for candidate in candidates}
        for assessment, candidate_id in assessments:
            if candidate_id in by_id:
                results.append(
                    run_retention(
                        session,
                        candidate_id,
                        actor=actor,
                        _witness_answers=assessment.witnesses,
                    )
                )
    all_held = (
        not candidates if dry_run or refused else not any(result.released for result in results)
    )
    reason = (
        "batch-limit-exceeded"
        if refused
        else "all-held"
        if all_held
        else "dry-run"
        if dry_run
        else "completed"
    )
    return RetentionBatchResult(
        operation_id=operation_id,
        action="release",
        limit=limit,
        candidate_count=len(candidates),
        refused=refused,
        dry_run=dry_run,
        all_held=all_held,
        candidates=candidates,
        holds=holds,
        results=tuple(results),
        reason=reason,
    )


def sweep_staging_batch(
    session: Session,
    *,
    actor: str,
    intake_id: str | None = None,
    batch_limit: int | None = None,
    dry_run: bool = False,
    grace_days: int = DEFAULT_STAGING_GRACE_DAYS,
    break_glass: bool = False,
) -> RetentionBatchResult:
    """Logged stage-2 batch funnel with grace floor and candidate brake."""
    if not actor:
        raise ValueError("actor must be non-empty")
    limit = _batch_limit(batch_limit)
    operation_id = f"batch:purge:{uuid.uuid4()}"
    if grace_days < DEFAULT_STAGING_GRACE_DAYS and not break_glass:
        _record_batch_invocation(
            session,
            operation_id=operation_id,
            actor=actor,
            action="purge",
            limit=limit,
            candidate_count=0,
            dry_run=dry_run,
            refused=True,
            refusal_reason="grace-below-floor",
        )
        session.commit()
        return RetentionBatchResult(
            operation_id,
            "purge",
            limit,
            0,
            True,
            dry_run,
            False,
            (),
            (),
            (),
            "grace-below-floor",
        )
    if grace_days < DEFAULT_STAGING_GRACE_DAYS:
        _record_grace_override(
            session,
            actor=actor,
            grace_days=grace_days,
            operation_id=operation_id,
        )

    rows = _candidate_intakes(
        session,
        intake_id,
        (RetentionState.RELEASED, RetentionState.TOMBSTONED),
    )
    obligated_holds = tuple(
        BatchHold(row.intake_id, ("handover-obligation",))
        for row in rows
        if row.handover_team_root is not None
    )
    rows = [row for row in rows if row.handover_team_root is None]
    assessments = [
        (_assess_intake(session, row, grace_days=grace_days), row.intake_id) for row in rows
    ]
    candidates = tuple(
        _batch_candidate(
            session,
            assessment.status,
            release_condition=(
                "purge:tombstone-gc-pending"
                if assessment.status.purge_status.status == "tombstone-gc-pending"
                else _release_condition(session, assessment.status)
            ),
        )
        for assessment, _ in assessments
        if assessment.status.purge_status.status in ("eligible", "tombstone-gc-pending")
    )
    holds = obligated_holds + tuple(
        BatchHold(candidate_id, (assessment.status.purge_status.status,))
        for assessment, candidate_id in assessments
        if assessment.status.purge_status.status not in ("eligible", "tombstone-gc-pending")
    )
    refused = len(candidates) > limit
    _record_batch_invocation(
        session,
        operation_id=operation_id,
        actor=actor,
        action="purge",
        limit=limit,
        candidate_count=len(candidates),
        dry_run=dry_run,
        refused=refused,
    )
    session.commit()
    results: list[StagingSweepResult] = []
    if not refused and not dry_run:
        by_id = {candidate.intake_id for candidate in candidates}
        for assessment, candidate_id in assessments:
            if candidate_id in by_id:
                results.append(
                    sweep_staging(
                        session,
                        candidate_id,
                        actor=actor,
                        grace_days=grace_days,
                        break_glass=break_glass,
                        _witness_answers=assessment.witnesses,
                        _grace_override_evented=True,
                    )
                )
    all_held = (
        not candidates if dry_run or refused else not any(result.purged for result in results)
    )
    reason = (
        "batch-limit-exceeded"
        if refused
        else "all-held"
        if all_held
        else "dry-run"
        if dry_run
        else "completed"
    )
    return RetentionBatchResult(
        operation_id=operation_id,
        action="purge",
        limit=limit,
        candidate_count=len(candidates),
        refused=refused,
        dry_run=dry_run,
        all_held=all_held,
        candidates=candidates,
        holds=holds,
        results=tuple(results),
        reason=reason,
    )


def _assess_intake(
    session: Session,
    intake: Intake | str,
    *,
    grace_days: int = DEFAULT_STAGING_GRACE_DAYS,
) -> _GateAssessment:
    row = _get_intake(session, intake)
    witnesses = (
        {}
        if row.retention_state
        in (
            RetentionState.TOMBSTONED,
            RetentionState.ABANDONED,
            RetentionState.PURGED,
            RetentionState.HANDED_OVER,
            RetentionState.HANDOVER_UNRESOLVED,
        )
        else _collect_witness_answers(session, row)
    )
    status = _local_gate_status(session, row, witnesses, require_held=True, grace_days=grace_days)
    return _GateAssessment(status, witnesses)


def _local_gate_status(
    session: Session,
    row: Intake,
    witnesses: WitnessAnswers,
    *,
    require_held: bool,
    grace_days: int = DEFAULT_STAGING_GRACE_DAYS,
    _evidence: _GateEvidence | None = None,
) -> IntakeGateStatus:
    items: tuple[IngestItem, ...]
    assets: tuple[AssetGateStatus, ...]
    state_allows = not require_held or row.retention_state == RetentionState.HELD
    if row.handover_team_root is not None:
        items = ()
        assets = ()
        holds = tuple(_obligated_holds(session, row, witnesses, _evidence))
        is_releasable = state_allows and not holds
    else:
        items = tuple(_intake_items(session, row))
        eligibility_holds = _intake_eligibility_holds(row, items)
        base_holds = [
            *eligibility_holds,
            *_arrangement_holds(session, row),
            *_prepared_profile_holds(session, row),
        ]
        assets = (
            tuple(_asset_gate_status(session, item, witnesses=witnesses) for item in items)
            if not eligibility_holds
            else ()
        )
        asset_holds = _asset_holds(assets)
        holds = tuple([*base_holds, *asset_holds])
        assets_releasable = bool(assets) and all(asset.releasable for asset in assets)
        is_releasable = state_allows and not base_holds and assets_releasable
    now = _utcnow()
    deadline = (
        _as_utc(row.released_at) + dt.timedelta(days=grace_days)
        if row.released_at is not None
        else None
    )
    purge = _purge_projection(session, row, holds, deadline=deadline, now=now, items=items)
    return IntakeGateStatus(
        intake_id=row.intake_id,
        retention_state=str(row.retention_state),
        releasable=is_releasable,
        holds=holds,
        assets=assets,
        released_at=row.released_at,
        staging_deleted_at=row.staging_deleted_at,
        grace_deadline=deadline,
        purge_status=PurgeStatus(purge, now),
    )


def _purge_projection(
    session: Session,
    row: Intake,
    holds: tuple[str, ...],
    *,
    deadline: dt.datetime | None,
    now: dt.datetime,
    items: tuple[IngestItem, ...],
) -> str:
    if row.retention_state == RetentionState.TOMBSTONED:
        return "tombstone-gc-pending"
    if row.retention_state == RetentionState.ABANDONED:
        return "abandoned"
    if row.retention_state != RetentionState.RELEASED:
        return "not-applicable"
    if row.handover_team_root is not None:
        return "not-applicable"
    if deadline is None or deadline >= now:
        return "grace-active"
    if row.release_policy_fingerprint is None:
        return "blocked:missing-policy-fingerprint"
    if _policy_fingerprint(session, items) != row.release_policy_fingerprint:
        return "blocked:policy-changed"
    if holds:
        return f"blocked:{holds[0]}"
    return "eligible"


def _purge_holds(
    session: Session,
    row: Intake,
    witnesses: WitnessAnswers,
    *,
    grace_days: int,
    now: dt.datetime,
    _admitted_state: RetentionState = RetentionState.RELEASED,
    _evidence: _GateEvidence | None = None,
) -> list[str]:
    if row.retention_state != _admitted_state or row.released_at is None:
        return [f"state={row.retention_state}"]
    status = _local_gate_status(
        session,
        row,
        witnesses,
        require_held=False,
        grace_days=grace_days,
        _evidence=_evidence,
    )
    holds = list(status.holds)
    deadline = _as_utc(row.released_at) + dt.timedelta(days=grace_days)
    if deadline >= now:
        holds.append("grace-active")
    if row.release_policy_fingerprint is None:
        holds.append("missing-policy-fingerprint")
    elif _intake_policy_fingerprint(session, row) != row.release_policy_fingerprint:
        holds.append("policy-changed")
    return holds


def _covering_copies(
    session: Session,
    intake: Intake,
    _figures: dict[int, tuple[int, int, int]] | None = None,
) -> tuple[Copy, ...]:
    """Load exactly the covering copies and their gate inputs in one statement.

    ``_figures``, when given, receives each covering copy's three figures from the
    one execution of the covering statement that names the copies.
    """
    covering = _covering_copy_figures(session, intake)
    if _figures is not None:
        _figures.update({entry[0]: entry[1:] for entry in covering})
    ids = func.json_each(json.dumps([entry[0] for entry in covering])).table_valued("value")
    return tuple(
        session.scalars(
            select(Copy)
            .options(
                lazyload("*"),
                joinedload(Copy.backend).lazyload("*"),
                joinedload(Copy.pool).lazyload("*"),
            )
            .where(Copy.id.in_(select(ids.c.value)))
            .order_by(Copy.id)
        )
    )


def _obligated_holds(
    session: Session,
    intake: Intake,
    witnesses: WitnessAnswers,
    _evidence: _GateEvidence | None = None,
) -> list[str]:
    """Aggregate the obligated gate in the contract's evidence-first order."""
    holds, originals = _coverage_holds(session, intake)
    figures: dict[int, tuple[int, int, int]] = {}
    copies = _covering_copies(session, intake, figures)
    if _evidence is not None:
        _evidence.originals = originals
        _evidence.covering = frozenset(
            (copy.id, copy.bundle_id, *figures[copy.id]) for copy in copies
        )
    confirmed = (
        _confirmed_media_ids(session)
        if any(c.pool is not None and c.pool.offsite_gate for c in copies)
        else set()
    )
    pool_holds: list[str] = []
    for copy in copies:
        witness = witnesses.get(copy.id)
        if witness is None:
            try:
                eligible = factory.backend_declares_retention_witness(copy.backend)
            except Exception:
                eligible = True
            if eligible:
                pool_holds.append("rem-unconfirmed")
        elif not _witness_matches_copy(witness, copy) or (
            witness.eligible and (witness.result is None or not witness.result.confirmed)
        ):
            pool_holds.append("rem-unconfirmed")
        if copy.pool is not None and copy.pool.offsite_gate:
            media_id = _copy_media_id(copy)
            if not media_id:
                pool_holds.append("missing-media-id")
            elif media_id not in confirmed:
                pool_holds.append("offsite-unconfirmed")
    classes = session.scalars(
        select(IngestItem.artifactclass)
        .where(_original_predicate(intake))
        .distinct()
        .order_by(IngestItem.artifactclass)
    )
    for artifactclass in classes:
        try:
            _policy_targets(session, artifactclass)
        except (ReplicationError, ValueError) as exc:
            pool_holds.append(_policy_expansion_hold(exc))
    reason_order = {"rem-unconfirmed": 0, "missing-media-id": 1, "offsite-unconfirmed": 2}
    holds.extend(sorted(dict.fromkeys(pool_holds), key=lambda reason: reason_order.get(reason, 3)))
    if intake.status != IntakeStatus.REGISTERED:
        holds.append(f"intake-status:{intake.status}")
    if not session.scalar(
        select(select(IngestItem.id).where(_original_predicate(intake)).exists())
    ):
        holds.append("intake-empty")
    if intake.skipped_count is None:
        holds.append("skipped-unknown")
    elif intake.skipped_count > 0 and not session.scalar(
        select(
            select(RetentionEvent.event_id)
            .where(
                RetentionEvent.intake_id == intake.intake_id,
                RetentionEvent.action == "skipped_entries_accepted",
            )
            .exists()
        )
    ):
        holds.append(f"skipped-entries:{intake.skipped_count}")
    holds.extend(_arrangement_holds(session, intake))
    holds.extend(_preview_running_holds(session, intake))
    holds.extend(_obligated_profile_holds(session, intake))
    return holds


def _preview_running_holds(session: Session, intake: Intake) -> list[str]:
    return _running_preview_holds(
        _preview_running_counts(session, (intake,)).get(intake.intake_id, 0)
    )


def _running_preview_holds(count: int) -> list[str]:
    """Keep the gate's running-count reason shared with the page projection."""
    return [f"preview-running:{count}"] if count else []


def _preview_running_counts(session: Session, intakes: Sequence[Intake]) -> dict[str, int]:
    """Read running keys once, then count distinct matching originals by delivery."""
    ids: set[int] = set()
    for key in session.scalars(
        select(Job.recon_target_key).where(
            Job.kind == "transcode",
            Job.status == JobStatus.RUNNING,
            Job.recon_domain == DERIVATION_DOMAIN,
        )
    ):
        if key is None:
            continue
        try:
            item_id, _ = parse_target_key(key)
        except ValueError:
            continue
        ids.add(item_id)
    bound = func.json_each(json.dumps(sorted(ids))).table_valued("value")
    return {
        intake_id: int(count)
        for intake_id, count in session.execute(
            select(IngestItem.intake_id, func.count(IngestItem.id))
            .where(
                _originals([intake.intake_id for intake in intakes]),
                IngestItem.id.in_(select(bound.c.value)),
            )
            .group_by(IngestItem.intake_id)
        )
    }


@dataclass(frozen=True)
class _ProfileHolds:
    """Grouped gate reasons plus the actual condition rows contributing to them."""

    holds: tuple[str, ...]
    conditions: tuple[ReconciliationCondition, ...]


def _profile_condition_rows(
    session: Session, target_keys: Sequence[str]
) -> dict[str, ReconciliationCondition]:
    """Read the selected derivation conditions together, retaining ids and clocks."""
    keys = func.json_each(json.dumps(list(target_keys))).table_valued("value")
    return {
        row.target_key: row
        for row in session.scalars(
            select(ReconciliationCondition)
            .execution_options(populate_existing=True)
            .where(
                ReconciliationCondition.domain == DERIVATION_DOMAIN,
                ReconciliationCondition.target_key.in_(select(keys.c.value)),
            )
        )
    }


def _profile_needs_deadline(
    entries: Sequence[tuple[str, str, bool]],
    conditions: Mapping[str, ReconciliationCondition],
) -> bool:
    return any(
        preview
        and (
            key not in conditions
            or conditions[key].condition not in {CONDITION_SATISFIED, "blocked"}
        )
        for key, _kind, preview in entries
    )


def _reduce_profile_holds(
    entries: Sequence[tuple[str, str, bool]],
    conditions: Mapping[str, ReconciliationCondition],
    *,
    now: dt.datetime,
    deadline: dt.datetime | None,
) -> _ProfileHolds:
    """The release gate's existing satisfied, blocked-preview and deadline rules."""
    held: Counter[tuple[str, str]] = Counter()
    contributing: list[ReconciliationCondition] = []
    for key, job_kind, preview in entries:
        row = conditions.get(key)
        condition = row.condition if row is not None else None
        if condition == CONDITION_SATISFIED:
            continue
        if preview and (condition == "blocked" or (deadline is not None and now >= deadline)):
            continue
        held[job_kind, condition if condition is not None else "missing-condition"] += 1
        if row is not None:
            contributing.append(row)
    return _ProfileHolds(
        tuple(
            f"derivation:{kind}:{reason}:{count}" for (kind, reason), count in sorted(held.items())
        ),
        tuple(contributing),
    )


def _obligated_profile_holds(session: Session, intake: Intake) -> list[str]:
    if intake.requested_profile is None:
        return []
    now = _utcnow()
    # The grouped answer leaves the preview clock to this function, which
    # reads it only when it can change the answer (below).
    entries = [
        (
            make_target_key(item_id, entry.job_kind),
            entry.job_kind,
            any(f.kind == "preview-v1" for f in entry.produces),
        )
        for item_id, entry in derivation_entries_for_intake(
            session, intake, now=now, with_deadline=False
        )
    ]
    conditions = _profile_condition_rows(session, [key for key, _, _ in entries])
    deadline = (
        preview_deadline(session, intake) if _profile_needs_deadline(entries, conditions) else None
    )
    return list(_reduce_profile_holds(entries, conditions, now=now, deadline=deadline).holds)


def _intake_eligibility_holds(intake: Intake, items: tuple[IngestItem, ...]) -> list[str]:
    holds: list[str] = []
    if intake.status != IntakeStatus.REGISTERED:
        holds.append(f"intake-status:{intake.status}")
    if not items:
        holds.append("intake-empty")
    return holds


def _arrangement_holds(session: Session, intake: Intake) -> list[str]:
    holds: list[str] = []
    arrangements = list(
        session.scalars(
            select(Arrangement)
            .where(Arrangement.intake_id == intake.intake_id)
            .order_by(Arrangement.id)
        )
    )
    for arrangement in arrangements:
        if arrangement.status == ArrangementStatus.ABANDONED:
            continue
        if arrangement.status == ArrangementStatus.SUBMITTED:
            if not arrangement.submission_id:
                holds.append(f"arrangement:{arrangement.id}:submitted-missing-submission")
                continue
            # Derived, never the stored flag (design §4): the submission's
            # status is a projection of this same predicate and reading it
            # back would let a submission whose material is still sitting in
            # an OPEN bundle release its sources. Material in an open bundle
            # is not archive evidence.
            if submission_is_archived(session, arrangement.submission_id):
                continue
            holds.append(f"arrangement:{arrangement.id}:submitted-not-archived")
            continue
        holds.append(f"arrangement:{arrangement.id}:{arrangement.status}")
    return holds


def _prepared_profile_holds(session: Session, intake: Intake) -> list[str]:
    if not intake.requested_profile:
        return []
    holds: list[str] = []
    for item in _intake_items(session, intake):
        media_kind = media_kind_for_path(item.as_received_path)
        entries = entries_for(item.artifactclass, intake.requested_profile, media_kind)
        # A preview-mode entry is expected only when the one selection rule
        # wants it for this item; every other entry is expected as before.
        if any(entry.params.get("mode") == "preview" for entry in entries):
            wanted = derivation_entries_for_item(session, item)
            entries = tuple(
                entry
                for entry in entries
                if entry.params.get("mode") != "preview" or entry in wanted
            )
        for entry in entries:
            target_key = make_target_key(item.id, entry.job_kind)
            condition = session.scalars(
                select(ReconciliationCondition).where(
                    ReconciliationCondition.domain == DERIVATION_DOMAIN,
                    ReconciliationCondition.target_key == target_key,
                )
            ).one_or_none()
            if condition is None:
                holds.append(f"derivation:{target_key}:missing-condition")
            elif condition.condition not in TERMINAL_DERIVATION_CONDITIONS:
                holds.append(f"derivation:{target_key}:{condition.condition}")
    return holds


def _asset_gate_status(
    session: Session,
    item: IngestItem,
    *,
    witnesses: WitnessAnswers | None = None,
) -> AssetGateStatus:
    """Existing per-item gate, extended with cached independent witnesses."""
    try:
        targets = _policy_targets(session, item.artifactclass)
    except (ReplicationError, ValueError) as exc:
        reason = _policy_expansion_hold(exc)
        return AssetGateStatus(
            ingest_item_id=item.id,
            logical_asset_hash=item.logical_asset_hash.hex(),
            artifactclass=item.artifactclass,
            releasable=False,
            pools=(
                PoolGateStatus(
                    pool_id="<policy>",
                    offsite_gate=False,
                    satisfied=False,
                    copy_id=None,
                    media_id=None,
                    reason=reason,
                ),
            ),
        )
    pool_statuses = tuple(
        _pool_gate_status(
            session,
            item.logical_asset_hash,
            target,
            witnesses=witnesses or {},
        )
        for target in targets
    )
    return AssetGateStatus(
        ingest_item_id=item.id,
        logical_asset_hash=item.logical_asset_hash.hex(),
        artifactclass=item.artifactclass,
        releasable=bool(pool_statuses) and all(status.satisfied for status in pool_statuses),
        pools=pool_statuses,
    )


def _pool_gate_status(
    session: Session,
    asset_hash: bytes,
    target: PoolTarget,
    *,
    witnesses: WitnessAnswers,
) -> PoolGateStatus:
    pool = session.get(Pool, target.pool_id)
    if pool is None:
        return PoolGateStatus(
            target.pool_id, target.offsite_gate, False, None, None, "pool-missing"
        )
    candidates = [
        copy
        for copy in _qualifying_copies_for_pool(
            session,
            asset_hash,
            target.pool_id,
            target.artifactclass,
        )
        if copy.pool_id == pool.id and copy.backend_id == pool.backend_id
    ]
    if not candidates:
        return PoolGateStatus(
            target.pool_id,
            target.offsite_gate,
            False,
            None,
            None,
            "no-verified-copy",
        )
    confirmed = _confirmed_media_ids(session) if target.offsite_gate else set()
    saw_missing_media = False
    saw_witness_hold = False
    for copy in candidates:
        witness = witnesses.get(copy.id)
        if witness is None:
            try:
                witness_eligible = factory.backend_declares_retention_witness(copy.backend)
            except Exception:
                witness_eligible = True
            if witness_eligible:
                saw_witness_hold = True
                continue
        elif not _witness_matches_copy(witness, copy) or (
            witness.eligible and (witness.result is None or not witness.result.confirmed)
        ):
            saw_witness_hold = True
            continue
        media_id = _copy_media_id(copy)
        if target.offsite_gate:
            if not media_id:
                saw_missing_media = True
                continue
            if media_id not in confirmed:
                continue
        return PoolGateStatus(
            target.pool_id,
            target.offsite_gate,
            True,
            copy.id,
            media_id,
        )
    reason = (
        "rem-unconfirmed"
        if saw_witness_hold
        else "missing-media-id"
        if saw_missing_media
        else "offsite-unconfirmed"
    )
    return PoolGateStatus(
        target.pool_id,
        target.offsite_gate,
        False,
        candidates[0].id,
        _copy_media_id(candidates[0]),
        reason,
    )


def _qualifying_copies_for_pool(
    session: Session,
    asset_hash: bytes,
    pool_id: str,
    artifactclass: str,
) -> list[Copy]:
    return list(
        durable_placements(
            session,
            AssetTarget(asset_hash, artifactclass),
            require_verified=True,
            artifactclass=artifactclass,
            pool_id=pool_id,
        )
    )


def _collect_witness_answers(
    session: Session,
    items: tuple[IngestItem, ...] | Intake,
) -> WitnessAnswers:
    """Perform bounded adapter witness calls before any write reservation."""

    return _execute_witness_requests(_prepare_witness_requests(session, items))


def _prepare_witness_requests(
    session: Session,
    items: tuple[IngestItem, ...] | Intake,
) -> tuple[_WitnessRequest, ...]:
    """Resolve witness adapters and copy inputs without contacting a backend."""

    if isinstance(items, Intake):
        if items.handover_team_root is not None:
            return tuple(_prepare_copy_witness(copy) for copy in _covering_copies(session, items))
        items = tuple(_intake_items(session, items))
    requests: list[_WitnessRequest] = []
    seen: set[int] = set()
    for item in items:
        try:
            targets = _policy_targets(session, item.artifactclass)
        except (ReplicationError, ValueError):
            continue
        for target in targets:
            for copy in _qualifying_copies_for_pool(
                session,
                item.logical_asset_hash,
                target.pool_id,
                target.artifactclass,
            ):
                if copy.id in seen:
                    continue
                seen.add(copy.id)
                requests.append(_prepare_copy_witness(copy))
    return tuple(requests)


def _prepare_copy_witness(copy: Copy) -> _WitnessRequest:
    """Resolve one copy's adapter without performing remote I/O."""
    try:
        eligible = factory.backend_declares_retention_witness(copy.backend)
    except Exception as exc:
        return _WitnessRequest(
            copy_id=copy.id,
            backend_id=copy.backend_id,
            eligible=True,
            adapter=None,
            locator=dict(copy.native_locator),
            expected_hash=bytes(copy.integrity_hash),
            error=f"witness capability unavailable: {exc}",
        )
    if not eligible:
        return _WitnessRequest(
            copy_id=copy.id,
            backend_id=copy.backend_id,
            eligible=False,
            adapter=None,
            locator=dict(copy.native_locator),
            expected_hash=bytes(copy.integrity_hash),
        )
    try:
        adapter = factory.backend_from_row(copy.backend)
    except Exception as exc:
        return _WitnessRequest(
            copy_id=copy.id,
            backend_id=copy.backend_id,
            eligible=True,
            adapter=None,
            locator=dict(copy.native_locator),
            expected_hash=bytes(copy.integrity_hash),
            error=f"witness unavailable: {exc}",
        )
    if not isinstance(adapter, RetentionWitnessBackend):
        return _WitnessRequest(
            copy_id=copy.id,
            backend_id=copy.backend_id,
            eligible=True,
            adapter=None,
            locator=dict(copy.native_locator),
            expected_hash=bytes(copy.integrity_hash),
            error="adapter declares but does not implement witness capability",
        )
    return _WitnessRequest(
        copy_id=copy.id,
        backend_id=copy.backend_id,
        eligible=True,
        adapter=adapter,
        locator=dict(copy.native_locator),
        expected_hash=bytes(copy.integrity_hash),
    )


def _execute_witness_requests(
    requests: tuple[_WitnessRequest, ...],
) -> WitnessAnswers:
    """Execute already-detached witness calls without consulting the database."""

    answers: WitnessAnswers = {}
    for request in requests:
        if not request.eligible:
            answers[request.copy_id] = _WitnessEvidence(
                eligible=False,
                result=None,
                observed_at=_utcnow(),
                backend_id=request.backend_id,
                locator=request.locator,
                expected_hash=request.expected_hash,
            )
            continue
        if request.error is not None:
            answers[request.copy_id] = _WitnessEvidence(
                eligible=True,
                result=WitnessResult(False, request.error),
                observed_at=_utcnow(),
                backend_id=request.backend_id,
                locator=request.locator,
                expected_hash=request.expected_hash,
            )
            continue
        if request.adapter is None:
            raise RuntimeError("eligible retention witness request has no backend adapter")
        try:
            result = request.adapter.witness_copy(
                request.locator,
                expected_hash=request.expected_hash,
            )
        except Exception as exc:
            result = WitnessResult(False, f"witness unavailable: {exc}")
        answers[request.copy_id] = _WitnessEvidence(
            eligible=True,
            result=result,
            observed_at=_utcnow(),
            backend_id=request.backend_id,
            locator=request.locator,
            expected_hash=request.expected_hash,
        )
    return answers


def _fresh_witness_answers(
    session: Session,
    items: tuple[IngestItem, ...] | Intake,
    answers: WitnessAnswers | None,
) -> WitnessAnswers:
    """Reuse witness evidence only while every observation remains fresh."""

    if answers is None:
        return _collect_witness_answers(session, items)
    if _witness_answers_stale(answers):
        return _collect_witness_answers(session, items)
    return answers


def _witness_answers_stale(answers: WitnessAnswers, *, now: dt.datetime | None = None) -> bool:
    """Return whether any release-authorizing remote observation has expired."""

    if now is None:
        now = _utcnow()
    return any(
        answer.eligible and now - _as_utc(answer.observed_at) > WITNESS_MAX_AGE
        for answer in answers.values()
    )


def _policy_expansion_hold(exc: Exception) -> str:
    """Turn policy expansion failures into stable fail-closed gate evidence."""

    if isinstance(exc, ReplicationPolicyMissing):
        return "policy-missing"
    return f"policy-invalid:{type(exc).__name__}:{exc}"


def _policy_targets(session: Session, artifactclass: str) -> list[PoolTarget]:
    backend_rows: dict[int, StorageBackend] = {}
    for backend_id, backend_name in session.execute(
        select(Backend.id, Backend.name)
        .join(Pool, Pool.backend_id == Backend.id)
        .join(ArtifactClassPool, ArtifactClassPool.pool_id == Pool.id)
        .where(
            ArtifactClassPool.artifactclass == artifactclass,
            ArtifactClassPool.active.is_(True),
        )
    ):
        backend_rows[int(backend_id)] = _PolicyBackend(str(backend_name))
    return [
        target
        for _, target in target_pools(
            session,
            artifactclass,
            backend_rows,
            write_eligible_only=False,
        )
    ]


def _policy_fingerprint(session: Session, items: tuple[IngestItem, ...]) -> str:
    return _policy_fingerprint_classes(session, sorted({item.artifactclass for item in items}))


def _intake_policy_fingerprint(session: Session, intake: Intake) -> str:
    if intake.handover_team_root is None:
        return _policy_fingerprint(session, tuple(_intake_items(session, intake)))
    # Originals only, as the gate's policy loop reads them: a derived item of
    # another class recorded after release must not change the fingerprint.
    classes = session.scalars(
        select(IngestItem.artifactclass)
        .where(_original_predicate(intake))
        .distinct()
        .order_by(IngestItem.artifactclass)
    )
    return _policy_fingerprint_classes(session, list(classes))


def _policy_fingerprint_classes(session: Session, artifactclasses: list[str]) -> str:
    snapshot: list[dict[str, object]] = []
    for artifactclass in artifactclasses:
        pools: list[dict[str, object]] = []
        for membership, pool, backend in session.execute(
            select(ArtifactClassPool, Pool, Backend)
            .join(Pool, Pool.id == ArtifactClassPool.pool_id)
            .join(Backend, Backend.id == Pool.backend_id)
            .where(
                ArtifactClassPool.artifactclass == artifactclass,
                ArtifactClassPool.active.is_(True),
            )
            .order_by(Pool.id)
        ):
            del membership
            pools.append(
                {
                    "pool_id": pool.id,
                    "backend_id": backend.id,
                    "backend_name": backend.name,
                    "backend_kind": str(backend.kind),
                    "offsite_gate": pool.offsite_gate,
                    "witness_eligible": factory.backend_declares_retention_witness(backend),
                }
            )
        snapshot.append({"artifactclass": artifactclass, "pools": pools})
    canonical = json.dumps(
        {"version": 1, "artifactclasses": snapshot},
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
    ).encode("utf-8")
    return f"{POLICY_FINGERPRINT_VERSION}:{hashlib.sha256(canonical).hexdigest()}"


def _preflight_staging_paths(intake: Intake) -> tuple[Path, Path]:
    staging_root = _staging_root_for_intake(intake)
    if staging_root is None:
        raise RetentionError("staging root is not recorded")
    tombstone_root = _tombstone_root()
    _assert_no_symlink_components(tombstone_root, allow_missing_leaf=True)
    tombstone_root.mkdir(parents=True, exist_ok=True)
    _assert_no_symlink_components(tombstone_root)
    digest = hashlib.sha256(intake.intake_id.encode("utf-8")).hexdigest()
    tombstone_path = tombstone_root / f"{TOMBSTONE_BASENAME_VERSION}-{digest}"
    if tombstone_path.exists() and not staging_root.exists():
        _validate_tombstone_path(tombstone_path, intake.intake_id)
        return staging_root, tombstone_path
    _validate_staging_root(staging_root, intake)
    if staging_root.stat().st_dev != tombstone_root.stat().st_dev:
        raise RetentionError("tombstone root is not on the staging filesystem")
    return staging_root, tombstone_path


def _validate_staging_root(root: Path, intake: Intake) -> None:
    lexical = root.absolute()
    _assert_no_symlink_components(lexical)
    resolved = lexical.resolve(strict=True)
    if _unsafe_delete_root(resolved):
        raise RetentionError(f"unsafe staging root: {resolved}")
    if not any(_is_relative_to(resolved, allowed) for allowed in _landing_roots()):
        raise RetentionError(f"staging root is outside the configured landing roots: {resolved}")
    _validate_sentinel(resolved, intake.intake_id)
    if intake.manifest_path is not None:
        manifest = Path(intake.manifest_path)
        _assert_no_symlink_components(manifest)
        manifest_resolved = manifest.resolve(strict=True)
        if not _is_relative_to(manifest_resolved, resolved):
            raise RetentionError("manifest escapes the staging root")
        if not manifest_resolved.is_file():
            raise RetentionError("manifest is not a regular file")
        if intake.manifest_digest is None:
            raise RetentionError("manifest digest is missing")
        if _sha256_file(manifest_resolved) != intake.manifest_digest:
            raise RetentionError("manifest digest mismatch")


def _validate_sentinel(root: Path, intake_id: str) -> None:
    sentinel = root / "intake.json"
    _assert_no_symlink_components(sentinel)
    try:
        if not sentinel.is_file():
            raise RetentionError("intake sentinel is not a regular file")
        payload = json.loads(sentinel.read_text(encoding="utf-8"))
    except (OSError, ValueError, TypeError) as exc:
        raise RetentionError(f"invalid intake sentinel: {exc}") from exc
    if not isinstance(payload, dict) or payload.get("intake_id") != intake_id:
        raise RetentionError("intake sentinel identity mismatch")


def _atomic_tombstone(source: Path, destination: Path, intake_id: str) -> None:
    if destination.exists():
        _validate_sentinel(destination, intake_id)
        if source.exists():
            raise RetentionError("both staging and tombstone paths exist")
        return
    if not source.exists():
        raise RetentionError("staging path disappeared before tombstone rename")
    os.replace(source, destination)
    _fsync_if_exists(destination.parent)
    _fsync_if_exists(source.parent)
    _validate_sentinel(destination, intake_id)


def _resume_tombstone_gc(
    session: Session,
    row: Intake,
    *,
    actor: str,
) -> StagingSweepResult:
    intake_id = row.intake_id
    if row.staging_tombstone_path is None:
        raise RetentionError("tombstoned intake is missing its tombstone path")
    tombstone_path = Path(row.staging_tombstone_path)
    _validate_tombstone_path(tombstone_path, intake_id)
    deleted_path = str(tombstone_path)
    _delete_path_idempotent(tombstone_path)
    operation_id = f"purge:{intake_id}"
    _begin_immediate_after_read(session)
    current = _require_intake(session, intake_id)
    if current.retention_state == RetentionState.PURGED:
        session.rollback()
        return StagingSweepResult(intake_id, False, deleted_path, "already-purged")
    if current.retention_state != RetentionState.TOMBSTONED:
        session.rollback()
        return StagingSweepResult(
            intake_id, False, deleted_path, f"state={current.retention_state}"
        )
    now = _utcnow()
    current.retention_state = RetentionState.PURGED
    current.staging_deleted_at = now
    _add_once_event(
        session,
        intake_id=intake_id,
        action="staging_deleted",
        operation_id=operation_id,
        actor=actor,
        at=now,
        detail={"path": deleted_path},
    )
    session.commit()
    return StagingSweepResult(intake_id, True, deleted_path, "purged")


def _validate_tombstone_path(path: Path, intake_id: str) -> None:
    expected_root = _tombstone_root().resolve(strict=True)
    lexical = path.absolute()
    _assert_no_symlink_components(lexical, allow_missing_leaf=True)
    resolved = lexical.resolve(strict=False)
    if resolved.parent != expected_root:
        raise RetentionError("recorded tombstone path is outside the configured root")
    expected = f"{TOMBSTONE_BASENAME_VERSION}-{hashlib.sha256(intake_id.encode()).hexdigest()}"
    if resolved.name != expected:
        raise RetentionError("recorded tombstone basename does not match the intake")
    if resolved.exists():
        _validate_sentinel(resolved, intake_id)


def _landing_roots() -> tuple[Path, ...]:
    raw = os.environ.get("SUTRADHARA_RETENTION_LANDING_ROOTS")
    values = [part for part in (raw or "").split(os.pathsep) if part]
    if not values:
        values = [os.environ.get("SUTRA_RECEIVE_LANDING_ROOT", "/replica/landing")]
    roots: list[Path] = []
    for value in values:
        path = Path(value).absolute()
        _assert_no_symlink_components(path, allow_missing_leaf=False)
        roots.append(path.resolve(strict=True))
    return tuple(roots)


def _tombstone_root() -> Path:
    configured = os.environ.get("SUTRADHARA_RETENTION_TOMBSTONE_ROOT")
    if configured:
        return Path(configured).absolute()
    [first, *_] = _landing_roots()
    return first / ".retention-tombstones"


def _assert_no_symlink_components(path: Path, *, allow_missing_leaf: bool = False) -> None:
    current = Path(path.anchor)
    parts = path.parts[1:] if path.is_absolute() else path.parts
    for index, part in enumerate(parts):
        current /= part
        try:
            mode = current.lstat().st_mode
        except FileNotFoundError:
            if allow_missing_leaf and index == len(parts) - 1:
                return
            if allow_missing_leaf:
                continue
            raise RetentionError(f"path component does not exist: {current}") from None
        if stat.S_ISLNK(mode):
            raise RetentionError(f"symlink path component rejected: {current}")


def _staging_root_for_intake(intake: Intake) -> Path | None:
    if intake.manifest_path:
        return Path(intake.manifest_path).absolute().parent
    source_paths = [
        Path(value).absolute()
        for item in intake.items
        if isinstance((value := item.item_metadata.get("source_path")), str) and value
    ]
    if not source_paths:
        return None
    return Path(os.path.commonpath([str(path.parent) for path in source_paths])).absolute()


def _delete_path_idempotent(path: Path) -> None:
    resolved = path.resolve(strict=False)
    if _unsafe_delete_root(resolved):
        raise RetentionError(f"refusing to delete unsafe staging path: {resolved}")
    parent = resolved.parent
    if resolved.is_dir():
        shutil.rmtree(resolved)
        _fsync_if_exists(parent)
        return
    try:
        resolved.unlink()
    except FileNotFoundError:
        return
    _fsync_if_exists(parent)


def _cloud_blob_copies(session: Session, intake_id: str) -> list[Copy]:
    return list(
        session.scalars(
            select(Copy)
            .where(Copy.bundle_id == _cloud_bundle_id(intake_id), Copy.deleted_at.is_(None))
            .order_by(Copy.id)
        )
    )


def _cloud_bundle_id(intake_id: str) -> str:
    return f"{CLOUD_BLOB_PREFIX}{intake_id}"


def _delete_copy_object(copy: Copy) -> str:
    backend = factory.backend_from_row(copy.backend)
    delete_object = getattr(backend, "delete_object", None)
    if not callable(delete_object):
        raise RetentionError(
            f"backend {copy.backend.name!r} for copy id={copy.id} does not support delete_object"
        )
    deleted = delete_object(copy.native_locator)
    return "already-absent" if deleted is False else "deleted"


def _confirmed_media_ids(session: Session) -> set[str]:
    return set(
        session.scalars(
            select(OffsiteConfirmation.media_id).where(OffsiteConfirmation.revoked_at.is_(None))
        )
    )


def _known_media_id(session: Session, media_id: str) -> bool:
    return any(
        _copy_media_id(copy) == media_id
        for copy in session.scalars(select(Copy).where(Copy.deleted_at.is_(None)))
    )


def _asset_holds(assets: tuple[AssetGateStatus, ...]) -> list[str]:
    return [
        f"asset:{asset.ingest_item_id}:pool:{pool.pool_id}:{pool.reason}"
        for asset in assets
        for pool in asset.pools
        if not pool.satisfied
    ]


def _hold_reason(status: IntakeGateStatus) -> str:
    if status.holds:
        return status.holds[0]
    return f"state={status.retention_state}"


def _batch_candidate(
    session: Session,
    status: IntakeGateStatus,
    *,
    release_condition: str,
) -> BatchCandidate:
    """Capture one candidate under the explicit condition that releases it."""

    row = _get_intake(session, status.intake_id)
    if row.handover_team_root is not None:
        copies = _covering_copies(session, row)
        evidence = tuple(f"pool:{copy.pool_id}:copy:{copy.id}" for copy in copies)
        cutoff = _utcnow() - RECENT_FLIP_WINDOW
        recent = any(_as_utc(copy.health_changed_at) >= cutoff for copy in copies)
        return BatchCandidate(status.intake_id, release_condition, evidence, recent)
    selected = [pool for asset in status.assets for pool in asset.pools if pool.satisfied]
    evidence = tuple(
        f"asset:{asset.ingest_item_id}:pool:{pool.pool_id}:copy:{pool.copy_id}"
        for asset in status.assets
        for pool in asset.pools
        if pool.satisfied
    )
    cutoff = _utcnow() - RECENT_FLIP_WINDOW
    recent = any(
        copy is not None and _as_utc(copy.health_changed_at) >= cutoff
        for pool in selected
        if pool.copy_id is not None
        for copy in (session.get(Copy, pool.copy_id),)
    )
    return BatchCandidate(status.intake_id, release_condition, evidence, recent)


def _release_condition(session: Session, status: IntakeGateStatus) -> str:
    """Name the latest concrete evidence item that completed the gate."""

    evidence: list[tuple[dt.datetime, str]] = []
    row = _get_intake(session, status.intake_id)
    if row.handover_team_root is not None:
        for covering_copy in _covering_copies(session, row):
            if covering_copy.last_measured_at is None:
                continue
            evidence.append(
                (_as_utc(covering_copy.last_measured_at), f"verified:{covering_copy.pool_id}")
            )
            media_id = _copy_media_id(covering_copy)
            if (
                covering_copy.pool is not None
                and covering_copy.pool.offsite_gate
                and media_id is not None
            ):
                confirmation = session.get(OffsiteConfirmation, media_id)
                if confirmation is not None and confirmation.revoked_at is None:
                    evidence.append(
                        (
                            _as_utc(confirmation.confirmed_at),
                            f"offsite-confirmed:{media_id}",
                        )
                    )
    for asset in status.assets:
        for pool in asset.pools:
            if not pool.satisfied or pool.copy_id is None:
                continue
            copy = session.get(Copy, pool.copy_id)
            if copy is None or copy.last_measured_at is None:
                continue
            evidence.append((_as_utc(copy.last_measured_at), f"verified:{pool.pool_id}"))
            if not pool.offsite_gate or pool.media_id is None:
                continue
            confirmation = session.get(OffsiteConfirmation, pool.media_id)
            if confirmation is not None and confirmation.revoked_at is None:
                evidence.append(
                    (
                        _as_utc(confirmation.confirmed_at),
                        f"offsite-confirmed:{pool.media_id}",
                    )
                )
    if not evidence:
        raise RetentionError(
            f"releasable intake {status.intake_id!r} has no release-enabling evidence"
        )
    return max(evidence, key=lambda item: (item[0], item[1]))[1]


def _record_batch_invocation(
    session: Session,
    *,
    operation_id: str,
    actor: str,
    action: str,
    limit: int,
    candidate_count: int,
    dry_run: bool,
    refused: bool,
    refusal_reason: str = "batch-limit-exceeded",
) -> None:
    detail = {
        "action": action,
        "limit": limit,
        "candidate_count": candidate_count,
        "dry_run": dry_run,
        "refused": refused,
    }
    _add_event(
        session,
        subject_type="batch",
        subject_id=operation_id,
        action="batch_invoked",
        operation_id=operation_id,
        actor=actor,
        detail=detail,
    )
    if refused:
        _add_event(
            session,
            subject_type="batch",
            subject_id=operation_id,
            action="batch_refused",
            operation_id=operation_id,
            actor=actor,
            detail={**detail, "reason": refusal_reason},
        )


def _record_grace_override(
    session: Session,
    *,
    actor: str,
    grace_days: int,
    operation_id: str | None = None,
) -> None:
    correlation = operation_id or f"grace-override:{uuid.uuid4()}"
    _add_event(
        session,
        subject_type="batch",
        subject_id=correlation,
        action="grace_overridden",
        operation_id=correlation,
        actor=actor,
        detail={"grace_days": grace_days, "default_grace_days": DEFAULT_STAGING_GRACE_DAYS},
    )


def _record_purge_hold(
    session: Session,
    row: Intake,
    *,
    actor: str,
    reasons: list[str],
) -> None:
    _add_event(
        session,
        intake_id=row.intake_id,
        subject_type="intake",
        subject_id=row.intake_id,
        action="staging_purge_held",
        operation_id=f"purge:{row.intake_id}",
        actor=actor,
        detail={"reasons": reasons},
    )


def _add_once_event(
    session: Session,
    *,
    intake_id: str,
    action: str,
    operation_id: str,
    actor: str,
    detail: dict[str, object],
    at: dt.datetime | None = None,
) -> RetentionEvent:
    existing = session.scalars(
        select(RetentionEvent).where(
            RetentionEvent.action == action,
            RetentionEvent.operation_id == operation_id,
        )
    ).one_or_none()
    if existing is not None:
        return existing
    return _add_event(
        session,
        intake_id=intake_id,
        subject_type="intake",
        subject_id=intake_id,
        action=action,
        operation_id=operation_id,
        actor=actor,
        at=at,
        detail=detail,
    )


def _add_event(
    session: Session,
    *,
    subject_type: str,
    subject_id: str,
    action: str,
    operation_id: str,
    actor: str,
    detail: dict[str, object],
    intake_id: str | None = None,
    at: dt.datetime | None = None,
    supersedes_source: str | None = None,
    supersedes_event_id: int | None = None,
) -> RetentionEvent:
    _validate_event_detail(action, detail)
    row = RetentionEvent(
        intake_id=intake_id,
        subject_type=subject_type,
        subject_id=subject_id,
        action=action,
        operation_id=operation_id,
        actor=actor,
        at=at or _utcnow(),
        detail=detail,
        supersedes_source=supersedes_source,
        supersedes_event_id=supersedes_event_id,
    )
    session.add(row)
    return row


def _validate_event_detail(action: str, detail: dict[str, object]) -> None:
    """Enforce the canonical payload shape for every audit action."""
    expected = _EVENT_DETAIL_KEYS.get(action)
    if expected is None:
        raise ValueError(f"unknown retention event action: {action}")
    actual = frozenset(detail)
    if actual != expected:
        missing = sorted(expected - actual)
        unknown = sorted(actual - expected)
        raise ValueError(f"invalid {action} detail keys: missing={missing!r} unknown={unknown!r}")
    if action == "skipped_entries_accepted":
        count = detail["skipped_count"]
        reason = detail["reason"]
        if isinstance(count, bool) or not isinstance(count, int) or count <= 0:
            raise ValueError("skipped_count must be a positive integer")
        if not isinstance(reason, str) or not reason.strip():
            raise ValueError("reason must be a non-blank string")
    if action == "cloud_blob_deleted" and detail["outcome"] not in {
        "deleted",
        "already-absent",
    }:
        raise ValueError("cloud_blob_deleted outcome must be deleted or already-absent")
    if action in {
        "handover_attempted",
        "staging_handed_over",
        "handover_unresolved",
        "handover_relocated",
    }:
        for key in ("source_path", "destination_path"):
            path = detail[key]
            if not isinstance(path, str) or not path or not os.path.isabs(path):
                raise ValueError(f"{key} must be a non-empty absolute path")
    if action == "handover_attempted":
        inode = detail["source_inode"]
        created = detail["source_created"]
        if (
            type(inode) is not int
            or inode < 0
            or (created is not None and not _server_number(inode))
        ):
            raise ValueError("source_inode must be a valid folder number")
        if created is not None and not _server_number(created):
            raise ValueError("source_created must be a valid creation time")
    if action == "staging_handed_over" and detail["outcome"] not in _HANDOVER_OUTCOMES:
        raise ValueError("staging_handed_over outcome must be moved, recovered or moved-by-team")
    if action == "handover_resolved":
        if detail["resolution"] != _HANDOVER_RESOLUTION:
            raise ValueError("handover_resolved resolution must be moved-by-team")
        resolved_reason = detail["reason"]
        if not isinstance(resolved_reason, str) or not resolved_reason.strip():
            raise ValueError("reason must be a non-blank string")


def _batch_limit(value: int | None) -> int:
    limit = DEFAULT_BATCH_LIMIT if value is None else value
    if limit <= 0:
        raise ValueError("batch_limit must be greater than zero")
    return limit


def _candidate_intakes(
    session: Session,
    intake_id: str | None,
    states: tuple[RetentionState, ...],
) -> list[Intake]:
    query = select(Intake).options(lazyload(Intake.items)).order_by(Intake.intake_id)
    if intake_id is not None:
        query = query.where(Intake.intake_id == intake_id)
    else:
        query = query.where(Intake.retention_state.in_(states))
    return list(session.scalars(query))


def _intake_items(session: Session, intake: Intake) -> list[IngestItem]:
    return list(
        session.scalars(
            select(IngestItem)
            .where(IngestItem.intake_id == intake.intake_id)
            .order_by(IngestItem.id)
        )
    )


def _get_intake(session: Session, intake: Intake | str) -> Intake:
    if isinstance(intake, Intake):
        return intake
    return _require_intake(session, intake)


def _require_intake(session: Session, intake_id: str) -> Intake:
    row = session.get(Intake, intake_id, options=[lazyload(Intake.items)], populate_existing=True)
    if row is None:
        raise RetentionError(f"intake {intake_id!r} does not exist")
    return row


def _begin_immediate(session: Session) -> None:
    """Open a deciding lock: every read under it comes from the committed catalogue.

    The commit below would flush an unflushed change and hide it, so the refusal
    stands before it. What the session loaded earlier is expired once the lock is
    held, so that no hold another writer committed is read from a kept instance.
    """
    if session.new or session.dirty or session.deleted:
        raise RuntimeError("a deciding lock was asked for with an unflushed change in the session")
    if session.in_transaction():
        session.commit()
    connection = session.connection()
    if connection.dialect.name == "sqlite":
        connection.exec_driver_sql("BEGIN IMMEDIATE")
    session.expire_all()


def _begin_immediate_after_read(session: Session) -> None:
    _begin_immediate(session)


def _unsafe_delete_root(path: Path) -> bool:
    return path.parent == path or len(path.parts) < 3


def _is_relative_to(path: Path, root: Path) -> bool:
    try:
        path.relative_to(root)
    except ValueError:
        return False
    return path != root


def _fsync_if_exists(path: Path) -> None:
    if path.is_dir():
        _fsync_directory(path)


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _utcnow() -> dt.datetime:
    return dt.datetime.now(dt.UTC)


def _as_utc(value: dt.datetime) -> dt.datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=dt.UTC)
    return value.astimezone(dt.UTC)

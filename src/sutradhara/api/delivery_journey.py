"""Catalogue-only delivery journey for the console's intake read models.

Times describe current recorded evidence, not state-transition guesses. This
projection never reads a share or calls a backend; both routes supply a single
catalogue snapshot. Activity handles the earlier, pre-registration journey.
"""

from __future__ import annotations

import datetime as dt
import logging
import re
from pathlib import PurePosixPath

from sqlalchemy import select
from sqlalchemy.orm import Session, joinedload

from sutradhara.api.console import iso_utc, sanitize_text
from sutradhara.api.paths import DevicePathError, canonical_device_rel_path
from sutradhara.api.store import DEVICE_RECEIVE_ENDPOINT, IdempotencyRecord
from sutradhara.catalog.models import Copy, Intake, RetentionEvent
from sutradhara.durability import DurabilityMediaIdentityError, copy_media_identity
from sutradhara.grpc import store as grpc_store
from sutradhara.grpc.status import source_is_partial
from sutradhara.occurrence import (
    CoverageTimes,
    _covering_copy_ids,
    coverage_times,
    occurrence_coverage,
)

logger = logging.getLogger(__name__)
_MEDIA_ID = re.compile(r"[A-Za-z0-9._:-]{1,128}")
_ATTENTION = {
    "check_failed": (
        "This delivery failed its intake checks. No files were registered from this attempt.",
        "Ask the archive administrator to review the failure before receiving it again.",
    ),
    "held_for_review": (
        "A bundle member of this delivery is marked for review.",
        "Ask the archive administrator to review it.",
    ),
    "handover_unresolved": (
        "The move of the team's copy into the team's folder could not be confirmed.",
        "Ask the archive administrator to investigate the hand-over.",
    ),
    "handover_held": (
        "The hand-over has not been confirmed.",
        "Ask the archive administrator to review the recorded reason.",
    ),
}
_HOLD_ATTENTION = {
    "handover-destination:taken": (
        "The last hand-over attempt found a destination name in use.",
        "Ask the archive administrator to check the destination before anything is moved.",
    ),
    "handover-destination:unsafe-name": (
        "The last hand-over attempt could not choose a safe folder name from the delivery's label or number.",
        "Ask the archive administrator.",
    ),
}


def journey_stage(
    *,
    status: str,
    obligated: bool,
    retention_state: str,
    handover_held: bool,
    quarantined_originals: bool,
    tape_written_at: dt.datetime | None,
    tape_checked_at: dt.datetime | None,
) -> str | None:
    """Return the journey stage, first match wins (pure; no session or I/O).

    (1) status quarantined -> needs_attention (check_failed), whatever the obligation;
    (2) no obligation -> null;
    (3) handover_unresolved -> needs_attention;
    (4) handed_over -> done;
    (5) released with a hand-over hold recorded after released_at -> needs_attention
        (handover_held);
    (6) abandoned, tombstoned, purged -> null;
    (7) registered with a quarantined original -> needs_attention (held_for_review);
    (8) registered: tape_checked_at -> tape_checked, else tape_written_at -> on_tape,
        else waiting_for_tape;
    (9) else null.
    A released row without a hold passes through (7) and (8) on current evidence:
    release needs measured coverage, not a clean receipt, so it can show on_tape.
    """
    if status == "quarantined":
        return "needs_attention"
    if not obligated:
        return None
    if retention_state == "handover_unresolved":
        return "needs_attention"
    if retention_state == "handed_over":
        return "done"
    if retention_state == "released" and handover_held:
        return "needs_attention"
    if retention_state in {"abandoned", "tombstoned", "purged"}:
        return None
    if status == "registered":
        if quarantined_originals:
            return "needs_attention"
        if tape_checked_at is not None:
            return "tape_checked"
        if tape_written_at is not None:
            return "on_tape"
        return "waiting_for_tape"
    return None


def _journey_payload(session: Session, intake: Intake) -> dict[str, object]:
    """Read the delivery's supported milestones and attention within the caller's snapshot."""
    obligated = intake.handover_team_root is not None
    times = CoverageTimes(None, None)
    media_ids: list[str] = []
    quarantined = False
    if obligated and intake.status == "registered":
        times = coverage_times(session, intake)
        media_ids = _media_ids(session, intake)
        quarantined = occurrence_coverage(session, intake).quarantined.files > 0
    completion = session.scalars(
        select(RetentionEvent)
        .where(
            RetentionEvent.intake_id == intake.intake_id,
            RetentionEvent.action == "staging_handed_over",
        )
        .order_by(RetentionEvent.at.desc(), RetentionEvent.event_id.desc())
        .limit(1)
    ).first()
    hold = None
    if intake.released_at is not None:
        hold = session.scalars(
            select(RetentionEvent)
            .where(
                RetentionEvent.intake_id == intake.intake_id,
                RetentionEvent.action == "staging_purge_held",
                RetentionEvent.operation_id == f"handover:{intake.intake_id}",
                RetentionEvent.at > intake.released_at,
            )
            .order_by(RetentionEvent.at.desc(), RetentionEvent.event_id.desc())
            .limit(1)
        ).first()
    stage = journey_stage(
        status=intake.status,
        obligated=obligated,
        retention_state=intake.retention_state,
        handover_held=hold is not None,
        quarantined_originals=quarantined,
        tape_written_at=times.written_at,
        tape_checked_at=times.checked_at,
    )
    attention = None
    if stage == "needs_attention":
        holds: list[str] = []
        if intake.status == "quarantined":
            code = "check_failed"
        elif intake.retention_state == "handover_unresolved":
            code = "handover_unresolved"
        elif intake.retention_state == "released" and hold is not None:
            code = "handover_held"
            reasons = (hold.detail or {}).get("reasons", [])
            if isinstance(reasons, list):
                holds = [sanitize_text(reason) for reason in reasons if isinstance(reason, str)]
        else:
            code = "held_for_review"
        reason, next_action = _ATTENTION[code]
        if code == "handover_held" and holds:
            reason, next_action = _HOLD_ATTENTION.get(holds[0], (reason, next_action))
        attention = {"code": code, "reason": reason, "next_action": next_action, "holds": holds}

    delivery = grpc_store.get_intake(session, intake.intake_id)
    source_paths: list[str] | None = []
    if source_is_partial(session, intake.intake_id) and delivery is not None:
        try:
            canonical = canonical_device_rel_path(delivery.source_ref)
            source_paths = [canonical] if canonical == delivery.source_ref else None
        except DevicePathError:
            source_paths = None
    handed_over_at = completion.at if completion is not None else None
    milestones = (
        ("copy_in_started", delivery.created_at if delivery is not None else None),
        ("check_failed", intake.quarantined_at),
        ("checked", intake.registered_at),
        ("tape_written", times.written_at),
        ("tape_checked", times.checked_at),
        ("handed_over", handed_over_at),
    )
    # Python's stable sort preserves the contract's kind order for equal times.
    history = sorted(
        [{"kind": kind, "at": iso_utc(at)} for kind, at in milestones if at is not None],
        key=lambda item: item["at"],
    )
    return {
        "journey_stage": stage,
        "tape_written_at": _iso(times.written_at),
        "tape_checked_at": _iso(times.checked_at),
        "tape_media_ids": media_ids,
        "handed_over_at": _iso(handed_over_at),
        "handover_path": _handover_path(intake.handover_team_root, completion),
        "source_label": _source_label(session, intake),
        "source_paths": source_paths,
        "attention": attention,
        "history": history,
    }


def _media_ids(session: Session, intake: Intake) -> list[str]:
    """Project only safe, opaque Remanence tape identities from covering copies."""
    ids = _covering_copy_ids(session, intake)
    if not ids:
        return []
    result: set[str] = set()
    copies = session.scalars(select(Copy).where(Copy.id.in_(ids)).options(joinedload(Copy.backend)))
    for copy in copies:
        try:
            identity = copy_media_identity(copy)
        except DurabilityMediaIdentityError:
            logger.debug("omitting unavailable media identity for copy %s", copy.id, exc_info=True)
            continue
        if identity is None or identity.family != "tape":
            continue
        if _MEDIA_ID.fullmatch(identity.media_id) is None:
            logger.debug("omitting malformed tape identity for copy %s", copy.id)
            continue
        result.add(identity.media_id)
    return sorted(result)


def _label(value: str | None) -> str | None:
    if not value or "\\" in value or sanitize_text(value) != value:
        return None
    return value


def _source_label(session: Session, intake: Intake) -> str | None:
    intent = session.scalars(
        select(IdempotencyRecord)
        .where(
            IdempotencyRecord.endpoint == DEVICE_RECEIVE_ENDPOINT,
            IdempotencyRecord.intake_id == intake.intake_id,
        )
        .order_by(IdempotencyRecord.created_at.desc(), IdempotencyRecord.id.desc())
        .limit(1)
    ).first()
    if intent is not None:
        return _label(intent.card_label)
    if intake.source_kind == "share" and intake.source_ref:
        return _label(PurePosixPath(intake.source_ref).name)
    return None


def _handover_path(root: str | None, event: RetentionEvent | None) -> str | None:
    """Expose a lexical team-relative destination without resolving or reading the share."""
    if root is None or event is None:
        return None
    destination = (event.detail or {}).get("destination_path")
    if not isinstance(destination, str):
        return None
    for value in (root, destination):
        if (
            not value.startswith("/")
            or value.startswith("//")
            or "\\" in value
            or any(ord(char) < 32 for char in value)
            or ".." in value.split("/")
        ):
            return None
    team = PurePosixPath(root)
    if not team.name or _label(team.name) is None:
        return None
    try:
        relative = PurePosixPath(destination).relative_to(team)
    except ValueError:
        return None
    if not relative.parts:
        return None
    return (PurePosixPath(team.name) / relative).as_posix()


def _iso(at: dt.datetime | None) -> str | None:
    return iso_utc(at) if at is not None else None

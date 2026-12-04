"""Catalogue-only delivery journey for the console's intake read models.

Times describe current recorded evidence, not state-transition guesses. This
projection never reads a share or calls a backend; both routes supply a single
catalogue snapshot. Activity handles the earlier, pre-registration journey.
"""

from __future__ import annotations

import datetime as dt
import logging
import re
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import PurePosixPath
from typing import Any, cast

from sqlalchemy import and_, or_, select
from sqlalchemy.orm import Session, joinedload

from sutradhara.api.console import iso_utc, sanitize_text
from sutradhara.api.paths import DevicePathError, canonical_device_rel_path
from sutradhara.api.store import DEVICE_RECEIVE_ENDPOINT, IdempotencyRecord
from sutradhara.catalog.models import ArtifactClassPolicyRecord, Copy, Intake, RetentionEvent
from sutradhara.durability import DurabilityMediaIdentityError, copy_media_identity
from sutradhara.grpc import store as grpc_store
from sutradhara.grpc.status import keep_until_handover, source_is_partial
from sutradhara.occurrence import (
    CoverageTimes,
    _coverage_times_for_intakes,
    _covering_copy_ids_for_intakes,
    _occurrence_coverages,
)
from sutradhara.retention import HANDOVER_WAITS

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
    **HANDOVER_WAITS,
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


@dataclass(frozen=True)
class _Journey:
    """Journey fields and existing source facts from one page snapshot."""

    fields: dict[str, object]
    source_partial: bool
    source_keep_until_handover: bool


@dataclass(frozen=True)
class _SourceRows:
    """Supply preloaded primary-key reads to the unchanged source-status helpers.

    SQLAlchemy does not retain negative Session.get results. This read-only
    facade includes absent gRPC rows, so share deliveries do not each trigger
    repeated queries. It contains no copy of either helper's decision rules.
    """

    session: Session
    rows: dict[Any, dict[str, Any]]

    def get(self, model: Any, identifier: str) -> Any:
        if model in self.rows:
            return self.rows[model].get(identifier)
        return self.session.get(model, identifier)


def _journey_payload(session: Session, intake: Intake) -> _Journey:
    """The single-delivery entry uses the same page projection."""
    return _journey_payloads(session, (intake,))[intake.intake_id]


def _journey_payloads(session: Session, intakes: Sequence[Intake]) -> dict[str, _Journey]:
    """Load catalogue journey facts for the page with no per-delivery SQL reads."""
    if not intakes:
        return {}
    intake_by_id = {intake.intake_id: intake for intake in intakes}
    ids = list(intake_by_id)
    eligible = [
        intake
        for intake in intakes
        if intake.handover_team_root is not None and intake.status == "registered"
    ]
    times = _coverage_times_for_intakes(session, eligible) if eligible else {}
    media_ids = _media_ids_for_intakes(session, eligible) if eligible else {}
    coverage = _occurrence_coverages(session, eligible) if eligible else {}
    completions: dict[str, RetentionEvent] = {}
    relocations: dict[str, RetentionEvent] = {}
    holds: dict[str, RetentionEvent] = {}
    events = session.scalars(
        select(RetentionEvent)
        .join(Intake, Intake.intake_id == RetentionEvent.intake_id)
        .where(
            Intake.intake_id.in_(ids),
            or_(
                RetentionEvent.action.in_(("staging_handed_over", "handover_relocated")),
                and_(
                    RetentionEvent.action == "staging_purge_held",
                    RetentionEvent.operation_id == "handover:" + Intake.intake_id,
                    RetentionEvent.at > Intake.released_at,
                ),
            ),
        )
        .order_by(RetentionEvent.at.desc(), RetentionEvent.event_id.desc())
    )
    for event in events:
        if event.intake_id is not None:
            # Newest first: the first relocation seen is the current location.
            target = {"staging_handed_over": completions, "handover_relocated": relocations}.get(
                event.action, holds
            )
            target.setdefault(event.intake_id, event)
    intents: dict[str, IdempotencyRecord] = {}
    for intent in session.scalars(
        select(IdempotencyRecord)
        .where(
            IdempotencyRecord.endpoint == DEVICE_RECEIVE_ENDPOINT,
            IdempotencyRecord.intake_id.in_(ids),
        )
        .order_by(IdempotencyRecord.created_at.desc(), IdempotencyRecord.id.desc())
    ):
        if intent.intake_id is not None:
            intents.setdefault(intent.intake_id, intent)
    deliveries = {
        row.intake_id: row
        for row in session.scalars(
            select(grpc_store.GrpcIntake).where(grpc_store.GrpcIntake.intake_id.in_(ids))
        )
    }
    policy_classes = {
        intake.artifactclass
        for intake in intakes
        if intake.status != "registered" and intake.handover_team_root is None
    }
    policies = (
        {
            row.artifactclass: row
            for row in session.scalars(
                select(ArtifactClassPolicyRecord).where(
                    ArtifactClassPolicyRecord.artifactclass.in_(policy_classes)
                )
            )
        }
        if policy_classes
        else {}
    )
    # These helpers only use Session.get; supply their reads from this same
    # transaction, including known-absent rows. No status rule is repeated here.
    sources = cast(
        Session,
        _SourceRows(
            session,
            {
                Intake: intake_by_id,
                grpc_store.GrpcIntake: deliveries,
                ArtifactClassPolicyRecord: policies,
            },
        ),
    )
    result = {}
    for intake in intakes:
        intake_id = intake.intake_id
        partial = source_is_partial(sources, intake_id)
        result[intake_id] = _Journey(
            fields=_render_journey(
                intake,
                times=times.get(intake_id, CoverageTimes(None, None)),
                media_ids=media_ids.get(intake_id, []),
                quarantined=intake_id in coverage and coverage[intake_id].quarantined.files > 0,
                completion=completions.get(intake_id),
                relocation=relocations.get(intake_id),
                hold=holds.get(intake_id),
                delivery=deliveries.get(intake_id),
                intent=intents.get(intake_id),
                source_partial=partial,
            ),
            source_partial=partial,
            source_keep_until_handover=keep_until_handover(
                sources, intake_id=intake_id, artifactclass=intake.artifactclass
            ),
        )
    return result


def _render_journey(
    intake: Intake,
    *,
    times: CoverageTimes,
    media_ids: list[str],
    quarantined: bool,
    completion: RetentionEvent | None,
    relocation: RetentionEvent | None,
    hold: RetentionEvent | None,
    delivery: grpc_store.GrpcIntake | None,
    intent: IdempotencyRecord | None,
    source_partial: bool,
) -> dict[str, object]:
    """Project supported catalogue facts without any further reads."""
    stage = journey_stage(
        status=intake.status,
        obligated=intake.handover_team_root is not None,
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

    source_paths: list[str] | None = []
    if source_partial and delivery is not None:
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
        # Where the delivery is now: its newest relocation, else where it was handed over.
        "handover_path": _handover_path(
            intake.handover_team_root,
            relocation if completion is not None and relocation is not None else completion,
        ),
        "source_label": _source_label(intake, intent),
        "source_paths": source_paths,
        "attention": attention,
        "history": history,
    }


def _media_ids_for_intakes(session: Session, intakes: Sequence[Intake]) -> dict[str, list[str]]:
    """Project only safe, opaque Remanence tape identities from covering copies."""
    by_intake = _covering_copy_ids_for_intakes(session, intakes)
    ids = {copy_id for copy_ids in by_intake.values() for copy_id in copy_ids}
    result: dict[int, str] = {}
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
        result[copy.id] = identity.media_id
    return {
        intake_id: sorted({result[copy_id] for copy_id in copy_ids if copy_id in result})
        for intake_id, copy_ids in by_intake.items()
    }


def _label(value: str | None) -> str | None:
    if not value or "\\" in value or sanitize_text(value) != value:
        return None
    return value


def _source_label(intake: Intake, intent: IdempotencyRecord | None) -> str | None:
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

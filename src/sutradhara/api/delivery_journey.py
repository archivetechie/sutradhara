"""Delivery journeys for the console's intake read models.

Both routes project one catalogue snapshot. An all-kind Remanence listing
supplements recorded losses without changing coverage or historical clocks.
Activity handles the earlier, pre-registration journey.
"""

from __future__ import annotations

import datetime as dt
import json
import logging
import re
from collections import defaultdict
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, replace
from pathlib import PurePosixPath
from threading import Lock
from time import monotonic
from typing import Any, cast

import grpc
from fastapi import Request
from sqlalchemy import and_, func, or_, select
from sqlalchemy.orm import Session, aliased, joinedload, lazyload

from sutradhara._proto import layer5_pb2
from sutradhara.api import delivery_stage as stages
from sutradhara.api import routes_library
from sutradhara.api.console import iso_utc, sanitize_text
from sutradhara.api.paths import DevicePathError, canonical_device_rel_path
from sutradhara.api.store import DEVICE_RECEIVE_ENDPOINT, IdempotencyRecord
from sutradhara.bundle_copy_ledger import attempts_with_latest_resolution
from sutradhara.bundle_group import basis_pool_ids
from sutradhara.catalog.models import (
    ArtifactClassPolicyRecord,
    Bundle,
    BundleMember,
    Copy,
    IngestItem,
    Intake,
    Pool,
    RetentionEvent,
    ReviewDecision,
    VerifyReceipt,
)
from sutradhara.catalog.types import BackendKind, CopyHealth
from sutradhara.delivery_bag import held_bag_files_for_intakes
from sutradhara.durability import DurabilityMediaIdentityError, copy_media_identity
from sutradhara.grpc import store as grpc_store
from sutradhara.grpc.status import keep_until_handover, source_is_partial
from sutradhara.jobs.models import Job, JobAttempt, ReconciliationCondition
from sutradhara.jobs.reconcilers.derivation import derivation_entries_for_intake, make_target_key
from sutradhara.occurrence import (
    CoverageTimes,
    _clean_receipt,
    _coverage_times_for_intakes,
    _covering_copy_ids_for_intakes,
    _covering_query,
    _matching_members,
    _originals,
    _placed_copy_query,
    _quarantined_members,
    _required_pools_for_intakes,
    preview_deadline,
)
from sutradhara.retention import (
    HANDOVER_WAITS,
    _preview_running_counts,
    _profile_condition_rows,
    _profile_needs_deadline,
    _reduce_profile_holds,
    _running_preview_holds,
    handover_file_number_words,
)

logger = logging.getLogger(__name__)
_TAPE_UUID = re.compile(r"[0-9a-f]{32}")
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
    "bag_file_held": (
        "{count} bag {noun} of this delivery could not be written to tape: {names}.",
        "Ask the archive administrator to write the delivery's bag files to tape again.",
    ),
    "handover_unresolved": (
        "The move of the team's copy into the team's folder could not be confirmed.",
        "Ask the archive administrator to investigate the hand-over.",
    ),
    "handover_held": (
        "The hand-over has not been confirmed.",
        "Ask the archive administrator to review the recorded reason.",
    ),
    "no_tape_rule": (
        "Some files of this delivery have no tape rule, so they cannot be made safe.",
        "Ask the archive administrator.",
    ),
    "batch_aborted": (
        "The batch holding some files of this delivery was cancelled.",
        "Ask the archive administrator.",
    ),
    "batch_held_other": (
        "The batch holding this delivery is held because of another file.",
        "Ask the archive administrator to review the held batch.",
    ),
    "tape_conflict": (
        "A tape copy of this delivery's batch disagrees with the archive's records.",
        "Ask the archive administrator.",
    ),
    "tape_blocked": (
        "Writing this delivery's batch to tape is blocked.",
        "Ask the archive administrator.",
    ),
    "tape_check_failed": (
        "A tape copy of this delivery needs an integrity check.",
        "Ask the archive administrator.",
    ),
    "batch_overdue": (
        "A tape sweep failed before this batch was written.",
        "Ask the archive administrator.",
    ),
    "copy_overdue": (
        "A repair job ended while this batch still needed a tape copy.",
        "Ask the archive administrator.",
    ),
    "preview_blocked": (
        "Previews for some files of this delivery cannot be made, so the hand-over waits.",
        "Ask the archive administrator.",
    ),
    "preview_not_started": (
        "Previews for some files of this delivery have not been started, and the hand-over waits for them.",
        "Ask the archive administrator.",
    ),
    "preview_overdue": (
        "Previews for some files of this delivery were not made in time.",
        "Ask the archive administrator.",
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


@dataclass(frozen=True)
class _StageView:
    stage: str | None
    time: dt.datetime | None = None
    attention: dict[str, object] | None = None
    detail: dict[str, object] | None = None
    due_at: dt.datetime | None = None
    copy_index: int | None = None
    copy_count: int | None = None


@dataclass(frozen=True)
class _PreviewFacts:
    holds: tuple[str, ...] = ()
    running: int = 0
    blocked_id: int | None = None
    blocked_at: dt.datetime | None = None
    missing: bool = False
    deadline: dt.datetime | None = None
    overlay: str | None = None


def _attention(
    code: str,
    holds: Sequence[str] = (),
    *,
    affirmative: bool = False,
    overlay: bool = False,
    bag_files: Sequence[str] = (),
) -> dict[str, object]:
    reason, action = _ATTENTION[code]
    if code == "tape_check_failed" and affirmative:
        reason = "A tape copy of this delivery failed its read-back check."
    if code == "preview_blocked" and overlay:
        reason = "Previews for some files of this delivery could not be made."
    attention: dict[str, object] = {
        "code": code,
        "reason": reason,
        "next_action": action,
        "holds": list(holds),
    }
    if code == "bag_file_held":
        count = len(bag_files)
        attention["reason"] = reason.format(
            count=count, noun="file" if count == 1 else "files", names=", ".join(bag_files)
        )
        attention["bag_files"] = list(bag_files)
    return attention


def _cell_attention(cell: stages.Cell) -> dict[str, object]:
    """A batch fault without a Job witness is the age backstop, not a sweep failure."""
    attention = _attention(cell.code or "no_tape_rule", affirmative=cell.affirmative_failure)
    if cell.code == "batch_overdue" and cell.witness_id is None:
        attention["reason"] = "Waiting for tape for over a day."
    return attention


def _raw_holds(hold: RetentionEvent | None) -> Any:
    return (
        hold.detail.get("reasons") if hold is not None and isinstance(hold.detail, dict) else None
    )


def _wait_words(hold: RetentionEvent | None) -> tuple[str, str] | None:
    raw = _raw_holds(hold)
    if (
        isinstance(raw, list)
        and raw
        and all(isinstance(reason, str) and reason in HANDOVER_WAITS for reason in raw)
    ):
        return HANDOVER_WAITS[raw[0]]
    return None


def _handover_attention(hold: RetentionEvent) -> dict[str, object]:
    raw = _raw_holds(hold)
    reasons = [reason for reason in raw if isinstance(reason, str)] if isinstance(raw, list) else []
    result = _attention("handover_held", [sanitize_text(reason) for reason in reasons])
    words = handover_file_number_words(reasons)
    if words is not None:
        result["reason"], result["next_action"] = words
        return result
    for reason in reasons:
        if reason in _HOLD_ATTENTION and reason not in HANDOVER_WAITS:
            result["reason"], result["next_action"] = _HOLD_ATTENTION[reason]
            break
    return result


def journey_stage(
    intake: Intake,
    *,
    completion: RetentionEvent | None,
    unresolved: RetentionEvent | None,
    hold: RetentionEvent | None,
) -> _StageView | None:
    """The unchanged first-match status/obligation rows, with recorded clocks.

    None means a registered delivery continues to cell aggregation. A view
    whose stage is null means the delivery has no tracked journey.
    """
    if intake.status == "quarantined":
        return _StageView("needs_attention", intake.quarantined_at, _attention("check_failed"))
    if intake.handover_team_root is None:
        return _StageView(None)
    if intake.retention_state == "handover_unresolved":
        return _StageView(
            "needs_attention",
            unresolved.at if unresolved else None,
            _attention("handover_unresolved"),
        )
    if intake.retention_state == "handed_over":
        return _StageView("done", completion.at if completion else None)
    if intake.retention_state == "released" and hold is not None:
        if _wait_words(hold) is not None:
            return _StageView("handing_over", hold.at)
        return _StageView("needs_attention", hold.at, _handover_attention(hold))
    if intake.retention_state in {"abandoned", "tombstoned", "purged"}:
        return _StageView(None)
    return None if intake.status == "registered" else _StageView(None)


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


_TAPE_REQUEST = "delivery_journey.tape_request"
_CACHE_INIT = Lock()
_LISTING_TTL = 60.0


def bind_tape_request(session: Session, request: Request) -> None:
    """Make remote evidence available only in the route's read session."""
    session.info[_TAPE_REQUEST] = request


@dataclass(frozen=True)
class _TapeListing:
    started: float
    states: dict[str, int] | None
    candidates: set[str]


class _TapeCache:
    def __init__(self) -> None:
        self.lock = Lock()
        self.catalog: object | None = None
        self.endpoint: str | None = None
        self.listing: _TapeListing | None = None


def _fetch_tapes(
    request: Request, endpoint: str | None, *, injected: routes_library._RemanenceClients | None
) -> dict[str, int] | None:
    if injected is not None:
        clients = injected
    elif endpoint is not None:
        try:
            clients = routes_library._remanence_clients(request, endpoint=endpoint)
        except (ValueError, grpc.RpcError, OSError):
            # The channel builder rejects unsupported endpoint schemes.
            return None
    else:
        return None
    try:
        if clients.catalog is None:
            return None
        response = clients.catalog.ListTapes(
            layer5_pb2.ListTapesRequest(kind="all"),
            timeout=routes_library.REMOTE_TIMEOUT_SECONDS,
        )
    except (grpc.RpcError, OSError):
        return None
    finally:
        clients.close()

    if response.next_page_token.value:
        return None
    records: dict[str, layer5_pb2.Tape] = {}
    for tape in response.tapes:
        if len(tape.tape_uuid) != 16:
            return None
        key = tape.tape_uuid.hex()
        if key in records and records[key] != tape:
            return None
        records[key] = tape
    return {key: tape.state for key, tape in records.items()}


def _lost_tape_copies(session: Session, candidates: dict[int, tuple[str, str | None]]) -> set[int]:
    """Compare covering copy IDs only with the authority for their backend."""
    request: Request | None = session.info.get(_TAPE_REQUEST)
    if not candidates or request is None:
        return set()
    state = request.app.state
    with _CACHE_INIT:
        cache: _TapeCache | None = getattr(state, "_delivery_tape_cache", None)
        if cache is None:
            cache = state._delivery_tape_cache = _TapeCache()

    with cache.lock:
        library = getattr(state, "remanence_library_client", None)
        catalog = getattr(state, "remanence_catalog_client", None)
        injected = (
            routes_library._RemanenceClients(library=library, catalog=catalog)
            if library is not None or catalog is not None
            else None
        )
        endpoint = (
            None
            if injected is not None
            else routes_library._remanence_endpoint(request, session=session)
        )
        if cache.catalog is not catalog or cache.endpoint != endpoint:
            cache.catalog = catalog
            cache.endpoint = endpoint
            cache.listing = None

        comparable = {
            copy_id: uuid
            for copy_id, (uuid, backend) in candidates.items()
            if catalog is not None or (endpoint and endpoint.strip() and backend == endpoint)
        }
        if not comparable and endpoint:
            return set()

        uuids = set(comparable.values())
        previous = cache.listing
        now = monotonic()
        # A newly written tape could be missing from an otherwise fresh listing.
        # Only the pages seen at fetch time may rely on negative evidence.
        if (
            previous is None
            or now - previous.started >= _LISTING_TTL
            or (
                previous.states is not None
                and any(
                    uuid not in previous.states and uuid not in previous.candidates
                    for uuid in uuids
                )
            )
        ):
            cache.listing = None
            states = _fetch_tapes(request, endpoint, injected=injected)
            if states is None:
                logger.warning("Complete tape listing unavailable for delivery checks")
                uuids.clear()
            elif previous is not None:
                uuids.update(previous.candidates)
            cache.listing = _TapeListing(now, states, uuids)
        else:
            states = previous.states
    if states is None:
        return set()
    return {
        copy_id
        for copy_id, uuid in comparable.items()
        if uuid not in states or states[uuid] == layer5_pb2.Tape.TAPE_STATE_RETIRED
    }


def _journey_payload(session: Session, intake: Intake) -> _Journey:
    """The single-delivery entry uses the same page projection."""
    return _journey_payloads(session, (intake,))[intake.intake_id]


def _journey_payloads(session: Session, intakes: Sequence[Intake]) -> dict[str, _Journey]:
    """Load catalogue journey facts for the page with no per-delivery SQL reads."""
    if not intakes:
        return {}
    now = stages.utc(_utcnow())
    intake_by_id = {intake.intake_id: intake for intake in intakes}
    ids = list(intake_by_id)
    eligible = [
        intake
        for intake in intakes
        if intake.handover_team_root is not None and intake.status == "registered"
    ]
    times = _coverage_times_for_intakes(session, eligible) if eligible else {}
    facts = _load_cell_facts(session, eligible)
    media_ids, losses = _media_ids_for_intakes(session, eligible, facts) if eligible else ({}, {})
    aggregates = {
        intake.intake_id: stages.aggregate(
            [stages.classify_cell(cell, now) for cell in facts[intake.intake_id]],
            times[intake.intake_id].checked_at,
            intake.registered_at,
        )
        for intake in eligible
    }
    completions: dict[str, RetentionEvent] = {}
    relocations: dict[str, RetentionEvent] = {}
    holds: dict[str, RetentionEvent] = {}
    reservations: dict[str, RetentionEvent] = {}
    unresolved: dict[str, RetentionEvent] = {}
    any_attempt: set[str] = set()
    events = session.scalars(
        select(RetentionEvent)
        .join(Intake, Intake.intake_id == RetentionEvent.intake_id)
        .where(
            Intake.intake_id.in_(ids),
            or_(
                RetentionEvent.action.in_(
                    (
                        "staging_handed_over",
                        "handover_relocated",
                        "handover_attempted",
                        "handover_unresolved",
                    )
                ),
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
            if event.action == "handover_attempted":
                any_attempt.add(event.intake_id)
            if event.action in {"handover_attempted", "handover_unresolved"}:
                if event.operation_id == f"handover:{event.intake_id}":
                    target = reservations if event.action == "handover_attempted" else unresolved
                    target.setdefault(event.intake_id, event)
            else:
                target = {
                    "staging_handed_over": completions,
                    "handover_relocated": relocations,
                }.get(event.action, holds)
                target.setdefault(event.intake_id, event)
    initial = {
        intake.intake_id: journey_stage(
            intake,
            completion=completions.get(intake.intake_id),
            unresolved=unresolved.get(intake.intake_id),
            hold=holds.get(intake.intake_id),
        )
        for intake in intakes
    }
    bearing = [
        intake
        for intake in intakes
        if (view := initial[intake.intake_id]) is None or view.stage is not None
    ]
    step_four = {
        intake_id
        for intake_id, aggregate in aggregates.items()
        if initial[intake_id] is None and aggregate.stage == "tape_checked"
    }
    previews = _preview_facts(
        session, bearing, now=now, any_attempt=any_attempt, step_four=step_four
    )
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
    bag_files = held_bag_files_for_intakes(session, ids)
    result = {}
    for intake in intakes:
        intake_id = intake.intake_id
        partial = source_is_partial(sources, intake_id)
        result[intake_id] = _Journey(
            fields=_render_journey(
                intake,
                times=times.get(intake_id, CoverageTimes(None, None)),
                media_ids=media_ids.get(intake_id, []),
                lost_copies=losses.get(intake_id, 0),
                initial=initial[intake_id],
                aggregate=aggregates.get(
                    intake_id, stages.aggregate((), None, intake.registered_at)
                ),
                preview=previews.get(intake_id, _PreviewFacts()),
                bag_files=bag_files.get(intake_id, ()),
                reservation=reservations.get(intake_id),
                now=now,
                batched_at=min(
                    (
                        stages.utc(member.added_at)
                        for cell in facts.get(intake_id, ())
                        for member in cell.members
                        if member.added_at is not None
                    ),
                    default=None,
                ),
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
    lost_copies: int = 0,
    initial: _StageView | None,
    aggregate: stages.Stage,
    preview: _PreviewFacts,
    bag_files: Sequence[str],
    reservation: RetentionEvent | None,
    now: dt.datetime,
    batched_at: dt.datetime | None,
    completion: RetentionEvent | None,
    relocation: RetentionEvent | None,
    hold: RetentionEvent | None,
    delivery: grpc_store.GrpcIntake | None,
    intent: IdempotencyRecord | None,
    source_partial: bool,
) -> dict[str, object]:
    """Project supported catalogue facts without any further reads."""
    view = _render_stage(
        initial,
        aggregate,
        preview,
        reservation=reservation,
        hold=hold,
        now=now,
        bag_files=bag_files,
        lost_copies=lost_copies,
    )

    source_paths: list[str] | None = []
    if source_partial and delivery is not None:
        try:
            canonical = canonical_device_rel_path(delivery.source_ref)
            source_paths = [canonical] if canonical == delivery.source_ref else None
        except DevicePathError:
            source_paths = None
    handed_over_at = completion.at if completion is not None else None
    milestones = (
        (
            "copy_in_started",
            delivery.created_at if delivery is not None else intake.receive_started_at,
        ),
        ("check_failed", intake.quarantined_at),
        ("checked", intake.registered_at),
        ("batched", batched_at),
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
        "journey_stage": view.stage,
        "stage_started_at": _iso(view.time),
        "stage_due_at": _iso(view.due_at),
        "copy_index": view.copy_index,
        "copy_count": view.copy_count,
        "stage_detail": view.detail,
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
        "attention": view.attention,
        "history": history,
    }


def _preview_facts(
    session: Session,
    intakes: Sequence[Intake],
    *,
    now: dt.datetime,
    any_attempt: set[str],
    step_four: set[str],
) -> dict[str, _PreviewFacts]:
    """Share gate reduction while selecting the full display window exactly once."""
    if not intakes:
        return {}
    running = _preview_running_counts(session, intakes)
    display = {
        intake.intake_id: derivation_entries_for_intake(session, intake, now=now, with_window=False)
        for intake in intakes
        if intake.requested_profile is not None
    }
    keys = [
        make_target_key(item_id, entry.job_kind)
        for entries in display.values()
        for item_id, entry in entries
    ]
    conditions = _profile_condition_rows(session, keys) if keys else {}
    result = {}
    for intake in intakes:
        selected = display.get(intake.intake_id, [])
        admission = (
            intake.retention_state in {"held", "released"} and intake.intake_id not in any_attempt
        )
        admitted = [
            (
                make_target_key(item_id, entry.job_kind),
                entry.job_kind,
                any(f.kind == "preview-v1" for f in entry.produces),
            )
            for item_id, entry in selected
            if entry.params.get("mode") != "preview" or admission
        ]
        preview_keys = [
            make_target_key(item_id, entry.job_kind)
            for item_id, entry in selected
            if any(f.kind == "preview-v1" for f in entry.produces)
        ]
        unsatisfied_preview = [
            key
            for key in preview_keys
            if key not in conditions or conditions[key].condition != "satisfied"
        ]
        needs_deadline = (
            _profile_needs_deadline(admitted, conditions)
            or any(
                key not in conditions or conditions[key].condition != "blocked"
                for key in unsatisfied_preview
            )
            or (
                intake.intake_id in step_four
                and any(key not in conditions for key, _kind, _preview in admitted)
            )
        )
        deadline = preview_deadline(session, intake) if needs_deadline else None
        reduced = _reduce_profile_holds(admitted, conditions, now=now, deadline=deadline)
        blockers = [row for row in reduced.conditions if row.condition in {"blocked", "suppressed"}]
        dated = [row for row in blockers if row.updated_at is not None]
        if dated:
            latest = max(stages.utc(row.updated_at) for row in dated)
            blockers = [row for row in dated if stages.utc(row.updated_at) == latest]
        blocked = min(blockers, key=lambda row: row.id, default=None)
        overlay = None
        if any(
            key in conditions and conditions[key].condition == "blocked"
            for key in unsatisfied_preview
        ):
            overlay = "preview_blocked"
        elif unsatisfied_preview and deadline is not None and now >= deadline:
            overlay = "preview_overdue"
        count = running.get(intake.intake_id, 0)
        result[intake.intake_id] = _PreviewFacts(
            holds=tuple(_running_preview_holds(count)) + reduced.holds,
            running=count,
            blocked_id=blocked.id if blocked is not None else None,
            blocked_at=blocked.updated_at if blocked is not None else None,
            missing=any(
                reason.rsplit(":", 2)[-2] == "missing-condition" for reason in reduced.holds
            ),
            deadline=deadline,
            overlay=overlay,
        )
    return result


def _render_stage(
    initial: _StageView | None,
    aggregate: stages.Stage,
    preview: _PreviewFacts,
    *,
    reservation: RetentionEvent | None,
    hold: RetentionEvent | None,
    now: dt.datetime,
    bag_files: Sequence[str] = (),
    lost_copies: int = 0,
) -> _StageView:
    """Keep primary faults ahead of copy loss, held bag files and preview overlays."""
    tape_safe = aggregate.tape_safe and not lost_copies
    view = initial
    wait = _wait_words(hold)
    if view is None:
        view = _StageView(
            aggregate.stage,
            aggregate.time,
            _cell_attention(aggregate.fault) if aggregate.fault is not None else None,
            due_at=aggregate.due_at,
            copy_index=aggregate.copy_index,
            copy_count=aggregate.copy_count,
        )
        if aggregate.stage == "tape_checked":
            if preview.blocked_id is not None:
                view = _StageView(
                    "needs_attention",
                    preview.blocked_at,
                    _attention("preview_blocked", preview.holds),
                )
            elif preview.missing and (
                preview.deadline is None or now >= stages.utc(preview.deadline)
            ):
                view = _StageView(
                    "needs_attention", attention=_attention("preview_not_started", preview.holds)
                )
            elif preview.running or preview.holds:
                view = _StageView(
                    "making_previews",
                    detail={
                        "reason": "Making previews"
                        if preview.running
                        else "Waiting to make previews",
                        "next_action": None,
                        "tape_safe": tape_safe,
                    },
                )
            else:
                candidates = [
                    event
                    for event in (reservation, hold if wait is not None else None)
                    if event is not None
                    and aggregate.time is not None
                    and stages.utc(event.at) > stages.utc(aggregate.time)
                ]
                if candidates:
                    latest = max(
                        candidates, key=lambda event: (stages.utc(event.at), event.event_id)
                    )
                    words = wait if latest is hold else None
                    view = _StageView(
                        "handing_over",
                        latest.at,
                        detail={
                            "reason": words[0] if words is not None else None,
                            "next_action": words[1] if words is not None else None,
                            "tape_safe": tape_safe,
                        },
                    )
    if view.stage == "handing_over" and view.detail is None:
        view = replace(
            view,
            detail={
                "reason": wait[0] if wait is not None else None,
                "next_action": wait[1] if wait is not None else None,
                "tape_safe": tape_safe,
            },
        )
    if view.stage is not None and view.attention is None:
        if lost_copies:
            reason = (
                "1 tape copy of this delivery is on a tape the archive no longer holds."
                if lost_copies == 1
                else f"{lost_copies} tape copies of this delivery are on a tape the archive no longer holds."
            )
            view = _StageView(
                "needs_attention",
                attention={
                    "code": "copy_lost",
                    "reason": reason,
                    "next_action": "Ask the archive administrator to make a new tape copy.",
                    "holds": [],
                },
                detail={"reason": None, "next_action": None, "tape_safe": False},
            )
        elif bag_files:
            view = _StageView(
                "needs_attention", attention=_attention("bag_file_held", bag_files=bag_files)
            )
        elif preview.overlay is not None:
            view = replace(view, attention=_attention(preview.overlay, preview.holds, overlay=True))
    return view


def _utcnow() -> dt.datetime:
    return dt.datetime.now(dt.UTC)


def _json_ids(values: Iterable[str | int]) -> Any:
    bound = func.json_each(json.dumps(list(values))).table_valued("value")
    return select(bound.c.value)


def _basis(raw: Any, pools: dict[str, Pool]) -> tuple[stages.PoolFacts, ...] | None:
    """Validate the original witness before the permissive basis reader normalizes it."""
    if not isinstance(raw, dict) or not isinstance(raw.get("basis"), list) or not raw["basis"]:
        return None
    seen: set[str] = set()
    for entry in raw["basis"]:
        if not isinstance(entry, dict):
            return None
        identifier = entry.get("pool")
        if not isinstance(identifier, str) or not identifier or identifier in seen:
            return None
        pool = pools.get(identifier)
        if pool is None or entry.get("representation") != pool.representation:
            return None
        seen.add(identifier)
    return tuple(
        stages.PoolFacts(identifier, pools[identifier].backend_id, pools[identifier].accepts_writes)
        for identifier in basis_pool_ids(raw)
    )


def _sweep_selection(detail: Any) -> dict[str, Any] | None:
    """Read the last selection dict, treating an unreadable stream as absent.

    Matches archive_window._last_selection's reverse scan of the newest attempt;
    an existing selection dict stays present even when its lists are empty.
    """
    if not isinstance(detail, dict):
        return None
    observations = detail.get("observations")
    if not isinstance(observations, list):
        return None
    for observation in reversed(observations):
        if isinstance(observation, dict) and "selected" in observation:
            return observation
    return None


def _job_facts(job: Job, selection: dict[str, Any] | None = None) -> stages.JobFacts:
    """Project exclusions and identity-only sweep evidence, keeping Job clocks."""
    params = job.params if isinstance(job.params, dict) else {}
    excluded = params.get("exclude", [])
    exclusions = (
        ()
        if excluded is None
        else (
            tuple(excluded)
            if isinstance(excluded, list) and all(isinstance(value, str) for value in excluded)
            else None
        )
    )
    target = params.get("bundle_id")
    selected = selection.get("selected") if selection is not None else None
    failures = selection.get("failures") if selection is not None else None
    return stages.JobFacts(
        job.id,
        job.kind,
        job.status,
        job.attempts,
        job.started_at,
        job.finished_at,
        job.recon_target_key,
        target if isinstance(target, str) else None,
        exclusions,
        has_selection=selection is not None,
        selected_bundle_ids=tuple(value for value in selected if isinstance(value, str))
        if isinstance(selected, list)
        else (),
        failed_bundle_ids=tuple(
            entry["id"]
            for entry in failures
            if isinstance(entry, dict) and isinstance(entry.get("id"), str)
        )
        if isinstance(failures, list)
        else (),
    )


def _deficiency_bound(
    bundle: Bundle,
    copies: Sequence[Copy],
    receipts: dict[int, tuple[stages.ReceiptFacts, ...]],
) -> stages.Bound | None:
    """Keep placement history separate from the unknowable policy activation.

    A healthy placement ends a write deficiency. A missing row's insertion or
    migration clock is insufficient: require earlier positive usability
    evidence and a later persisted health transition. The loss bound keeps
    SQLite's whole-second precision, independent of the old check timestamp.
    """
    if bundle.status != "sealed" or bundle.sealed_at is None:
        return None
    if any(copy.health == "ok" and copy.deleted_at is None for copy in copies):
        return None
    seal = stages.Bound(stages.utc(bundle.sealed_at))
    if not copies:
        return seal
    bounds = []
    for copy in copies:
        clean = [stages.utc(receipt.at) for receipt in receipts.get(copy.id, ()) if receipt.clean]
        if copy.deleted_at is not None and (copy.health == "ok" or clean):
            bounds.append(stages.Bound(stages.utc(copy.deleted_at)))
        elif copy.health == "missing" and clean:
            changed = stages.utc(copy.health_changed_at).replace(microsecond=0)
            if changed <= max(clean).replace(microsecond=0):
                return None
            bounds.append(stages.Bound(changed, whole_seconds=True))
        else:
            return None
    latest = max(bounds, key=lambda bound: stages.utc(bound.at))
    return seal if seal.at > stages.utc(latest.at) else latest


def _load_cell_facts(
    session: Session, intakes: Sequence[Intake]
) -> dict[str, tuple[stages.CellFacts, ...]]:
    """Batch all current-stage witnesses from the caller's catalogue snapshot."""
    result: dict[str, tuple[stages.CellFacts, ...]] = {intake.intake_id: () for intake in intakes}
    if not intakes:
        return result
    ids = [intake.intake_id for intake in intakes]
    intake_by_id = {intake.intake_id: intake for intake in intakes}
    required = _required_pools_for_intakes(session, intakes)
    pairs = session.execute(
        select(IngestItem.id, IngestItem.intake_id, required.c.pool_id, required.c.backend_id)
        .select_from(IngestItem)
        .outerjoin(required, required.c.artifactclass == IngestItem.artifactclass)
        .where(_originals(ids))
    ).all()
    if not pairs:
        return result

    member_alias = aliased(BundleMember)
    bundle_alias = aliased(Bundle)
    matching = (
        _matching_members()
        .where(BundleMember.id == member_alias.id)
        .correlate(IngestItem, member_alias)
    )
    member_rows = session.execute(
        select(
            IngestItem.id,
            member_alias.id,
            member_alias.added_at,
            bundle_alias,
            _quarantined_members(matching),
        )
        .select_from(IngestItem)
        .join(member_alias, member_alias.id.in_(_matching_members()))
        .join(bundle_alias, bundle_alias.id == member_alias.bundle_id)
        .where(_originals(ids))
        .options(lazyload("*"))
    ).all()
    bundles = {bundle.id: bundle for _original, _member, _added, bundle, _quarantine in member_rows}
    bundle_ids = list(bundles)
    claim_ids = {
        bundle.claim_job_id for bundle in bundles.values() if bundle.claim_job_id is not None
    }
    job_rows = list(
        session.scalars(
            select(Job).where(
                or_(
                    Job.kind == "bundle-sweep",
                    and_(
                        Job.kind == "bundle-repair",
                        or_(
                            Job.recon_target_key.in_(_json_ids(bundle_ids)),
                            func.json_extract(Job.params, "$.bundle_id").in_(_json_ids(bundle_ids)),
                        ),
                    ),
                    Job.id.in_(_json_ids(claim_ids)),
                )
            )
        )
    )
    sweep_ids = [job.id for job in job_rows if job.kind == "bundle-sweep"]
    # P15: greatest row id, without attempt-number/outcome filtering or fallback.
    # Select only the newest rows in one query for the entire page snapshot.
    newest_attempt_ids = (
        select(func.max(JobAttempt.id))
        .where(JobAttempt.job_id.in_(_json_ids(sweep_ids)))
        .group_by(JobAttempt.job_id)
    )
    selections = (
        {
            job_id: _sweep_selection(detail)
            for job_id, detail in session.execute(
                select(JobAttempt.job_id, JobAttempt.detail).where(
                    JobAttempt.id.in_(newest_attempt_ids)
                )
            )
        }
        if sweep_ids
        else {}
    )
    executions = [
        (job.id, job.attempts)
        for job in job_rows
        if job.status == "running" and (job.id in claim_ids or job.kind == "bundle-repair")
    ]
    ledger = attempts_with_latest_resolution(session, bundle_ids=bundle_ids, executions=executions)

    copy_alias = aliased(Copy)
    covering = (
        _covering_query(required)
        .where(Copy.id == copy_alias.id)
        .correlate(IngestItem, required, copy_alias)
        .exists()
    )
    placement_rows = session.execute(
        select(IngestItem.id, required.c.pool_id, copy_alias, covering)
        .select_from(IngestItem)
        .join(required, required.c.artifactclass == IngestItem.artifactclass)
        .join(
            copy_alias,
            copy_alias.id.in_(
                _placed_copy_query(required, Bundle.status.in_(("sealed", "flushing")))
            ),
        )
        .where(_originals(ids))
        .options(lazyload("*"))
    ).all()
    copy_ids = {copy.id for _original, _pool, copy, _covering in placement_rows}
    receipt_lists: dict[int, list[stages.ReceiptFacts]] = defaultdict(list)
    for receipt, clean in session.execute(
        select(VerifyReceipt, _clean_receipt()).where(
            VerifyReceipt.copy_id.in_(_json_ids(copy_ids))
        )
    ):
        invalidation = (
            receipt.backend_ok
            and receipt.measured_digest is None
            and receipt.failure_kind == "measurement-invalidated"
        )
        failed = (
            not receipt.backend_ok
            or (
                receipt.measured_digest is not None
                and receipt.measured_digest != receipt.expected_digest
            )
            or (receipt.failure_kind is not None and not invalidation)
        )
        receipt_lists[receipt.copy_id].append(
            stages.ReceiptFacts(receipt.event_id, stages.utc(receipt.at), bool(clean), failed)
        )
    receipts = {copy_id: tuple(values) for copy_id, values in receipt_lists.items()}
    committed = session.execute(
        select(Copy.bundle_id, Copy.pool_id, Copy.backend_id).where(
            Copy.bundle_id.in_(_json_ids(bundle_ids)),
            Copy.health == "ok",
            Copy.deleted_at.is_(None),
        )
    ).all()
    pool_ids = {
        str(pool_id) for _original, _intake, pool_id, _backend in pairs if pool_id is not None
    }
    pool_ids.update(attempt.pool_id for attempt, _resolution in ledger)
    pool_ids.update(pool_id for _bundle, pool_id, _backend in committed if pool_id is not None)
    for bundle in bundles.values():
        raw = bundle.group_basis
        if isinstance(raw, dict) and isinstance(raw.get("basis"), list):
            pool_ids.update(
                entry["pool"]
                for entry in raw["basis"]
                if isinstance(entry, dict) and isinstance(entry.get("pool"), str)
            )
    pools = {
        pool.id: pool
        for pool in session.scalars(
            select(Pool).options(lazyload("*")).where(Pool.id.in_(_json_ids(pool_ids)))
        )
    }
    bases = {bundle_id: _basis(bundle.group_basis, pools) for bundle_id, bundle in bundles.items()}
    written: dict[str, set[str]] = defaultdict(set)
    for bundle_id, pool_id, backend_id in committed:
        if bundle_id is not None and pool_id in pools and pools[pool_id].backend_id == backend_id:
            written[bundle_id].add(pool_id)
    aborts: dict[str, ReviewDecision] = {}
    for decision in session.scalars(
        select(ReviewDecision)
        .where(
            ReviewDecision.bundle_id.in_(_json_ids(bundle_ids)), ReviewDecision.action == "abort"
        )
        .order_by(ReviewDecision.decided_at.desc(), ReviewDecision.id.desc())
    ):
        aborts.setdefault(decision.bundle_id, decision)
    conditions = {
        row.target_key: row
        for row in session.scalars(
            select(ReconciliationCondition).where(
                ReconciliationCondition.domain == "bundle_copy",
                ReconciliationCondition.target_key.in_(_json_ids(bundle_ids)),
                ReconciliationCondition.condition == "blocked",
            )
        )
    }
    issues = tuple(
        stages.IssueFacts(
            attempt.id,
            attempt.bundle_id,
            attempt.pool_id,
            attempt.backend_id,
            stages.utc(attempt.issued_at),
            attempt.job_id,
            attempt.job_attempt,
            attempt.generation,
            resolution.outcome if resolution else None,
            resolution.id if resolution else None,
            stages.utc(resolution.resolved_at) if resolution else None,
            attempt.pool_id in pools and pools[attempt.pool_id].backend_id == attempt.backend_id,
        )
        for attempt, resolution in ledger
    )
    landed: dict[int, dt.datetime] = {}
    for _attempt, resolution in ledger:
        if (
            resolution is not None
            and resolution.outcome == "landed"
            and resolution.copy_id is not None
        ):
            at = stages.utc(resolution.resolved_at)
            landed[resolution.copy_id] = min(at, landed.get(resolution.copy_id, at))
    placement_facts: dict[tuple[int, str], list[stages.PlacementFacts]] = defaultdict(list)
    raw_copies: dict[tuple[int, str, str], list[Copy]] = defaultdict(list)
    for original, pool_id, copy, qualified in placement_rows:
        checked = copy.last_checked_at
        health_check = (
            stages.utc(checked)
            if checked is not None
            and stages.utc(checked).replace(microsecond=0)
            == stages.utc(copy.health_changed_at).replace(microsecond=0)
            else None
        )
        placement_facts[original, pool_id].append(
            stages.PlacementFacts(
                copy.id,
                copy.bundle_id,
                copy.pool_id,
                copy.backend_id,
                copy.health,
                copy.deleted_at,
                copy.first_observed_at,
                bool(qualified),
                receipts.get(copy.id, ()),
                health_check,
                landed.get(copy.id),
            )
        )
        raw_copies[original, pool_id, copy.bundle_id].append(copy)
    by_original: dict[int, list[Any]] = defaultdict(list)
    for row in member_rows:
        by_original[row[0]].append(row)
    jobs = tuple(_job_facts(job, selections.get(job.id)) for job in job_rows)
    by_intake: dict[str, list[stages.CellFacts]] = defaultdict(list)
    for original, intake_id, pool_id, backend_id in pairs:
        members = []
        for _original, member_id, added_at, bundle, quarantine in by_original[original]:
            abort, condition = aborts.get(bundle.id), conditions.get(bundle.id)
            members.append(
                stages.MemberFacts(
                    member_id,
                    bundle.id,
                    bundle.status,
                    bundle.opened_at,
                    added_at,
                    bundle.held_at,
                    bundle.flushed_at,
                    bundle.sealed_at,
                    bundle.max_age_seconds,
                    bundle.claimed_by,
                    bundle.claim_job_id,
                    bundle.claim_job_attempt,
                    bases[bundle.id],
                    frozenset(written[bundle.id]),
                    bool(quarantine),
                    abort.id if abort else None,
                    abort.decided_at if abort else None,
                    condition.id if condition else None,
                    condition.updated_at if condition else None,
                    _deficiency_bound(
                        bundle, raw_copies.get((original, pool_id, bundle.id), ()), receipts
                    ),
                )
            )
        by_intake[intake_id].append(
            stages.CellFacts(
                original,
                pool_id,
                backend_id,
                intake_by_id[intake_id].registered_at,
                pools[pool_id].accepts_writes if pool_id in pools else False,
                tuple(members),
                tuple(placement_facts.get((original, pool_id), ())),
                issues,
                jobs,
                # Derived/backfilled bases and current active bits do not date reactivation.
                activation=None,
            )
        )
    result.update({intake_id: tuple(cells) for intake_id, cells in by_intake.items()})
    return result


def _missing_copy_ids(cells: Sequence[stages.CellFacts]) -> set[int]:
    """Reuse the placement join, excluding the loader's in-progress bundles."""
    missing: set[int] = set()
    for cell in cells:
        sealed = {member.bundle_id for member in cell.members if member.status == "sealed"}
        missing.update(
            placement.id
            for placement in cell.placements
            if placement.health == CopyHealth.MISSING
            and placement.deleted_at is None
            and placement.bundle_id in sealed
        )
    return missing


def _media_ids_for_intakes(
    session: Session,
    intakes: Sequence[Intake],
    facts: dict[str, tuple[stages.CellFacts, ...]],
) -> tuple[dict[str, list[str]], dict[str, int]]:
    """Keep display media on covering copies, counting losses by distinct placement."""
    by_intake = _covering_copy_ids_for_intakes(session, intakes)
    missing = {key: _missing_copy_ids(cells) for key, cells in facts.items()}
    covering = {copy_id for copy_ids in by_intake.values() for copy_id in copy_ids}
    ids = covering.union(*missing.values())
    candidates: dict[int, tuple[str, str | None]] = {}
    lost: set[int] = set()
    result: dict[int, str] = {}
    copies = session.scalars(
        select(Copy)
        .options(lazyload("*"))
        .where(Copy.id.in_(_json_ids(ids)))
        .options(joinedload(Copy.backend))
    )
    for copy in copies:
        if copy.id not in covering:
            if copy.backend.kind == BackendKind.REM_TAPE:
                lost.add(copy.id)
            continue
        if not isinstance(cast(object, copy.native_locator), dict):
            continue
        if copy.backend.kind == BackendKind.REM_TAPE:
            uuid = copy.native_locator.get("tape_uuid")
            if isinstance(uuid, str) and _TAPE_UUID.fullmatch(uuid):
                candidates[copy.id] = (uuid, (copy.backend.config or {}).get("daemon_endpoint"))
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
    lost.update(_lost_tape_copies(session, candidates))
    media = {
        intake_id: sorted({result[copy_id] for copy_id in copy_ids if copy_id in result})
        for intake_id, copy_ids in by_intake.items()
    }
    counts = {
        intake_id: len(lost.intersection(missing[intake_id].union(copy_ids)))
        for intake_id, copy_ids in by_intake.items()
    }
    return media, counts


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

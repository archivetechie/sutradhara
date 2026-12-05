"""Pure, evidence-based delivery stages for the operator read model.

These immutable facts describe one catalogue snapshot. They authorize no write,
release or retention action. Coverage supplies copy qualification; this module
adds current receipt, ownership and witness ordering for display only.
"""

from __future__ import annotations

import datetime as dt
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Literal

CellKind = Literal[
    "fault", "unbatched", "held_batch", "in_batch", "writing", "written", "retry", "checked"
]
FAULT_ORDER = (
    "held_for_review",
    "no_tape_rule",
    "batch_aborted",
    "tape_conflict",
    "tape_blocked",
    "tape_check_failed",
    "batch_overdue",
    "copy_overdue",
)
BATCH_OVERDUE_BACKSTOP = dt.timedelta(hours=24)


def utc(value: dt.datetime) -> dt.datetime:
    """Treat SQLite's naive stored values as UTC without losing precision."""
    return value.replace(tzinfo=dt.UTC) if value.tzinfo is None else value.astimezone(dt.UTC)


@dataclass(frozen=True)
class Bound:
    """A proven point in a continuous interval, with its stored precision."""

    at: dt.datetime
    whole_seconds: bool = False


@dataclass(frozen=True)
class PoolFacts:
    id: str
    backend_id: int
    accepts_writes: bool = True


@dataclass(frozen=True)
class ReceiptFacts:
    id: int
    at: dt.datetime
    clean: bool
    failed: bool = False


@dataclass(frozen=True)
class PlacementFacts:
    id: int
    bundle_id: str
    pool_id: str
    backend_id: int
    health: str = "ok"
    deleted_at: dt.datetime | None = None
    first_observed_at: dt.datetime | None = None
    covering: bool = False
    receipts: tuple[ReceiptFacts, ...] = ()
    health_check_at: dt.datetime | None = None
    landed_at: dt.datetime | None = None


@dataclass(frozen=True)
class IssueFacts:
    id: int
    bundle_id: str
    pool_id: str
    backend_id: int
    issued_at: dt.datetime
    job_id: int | None = None
    job_attempt: int | None = None
    generation: int = 0
    outcome: str | None = None
    resolution_id: int | None = None
    resolved_at: dt.datetime | None = None
    backend_matches: bool = True


@dataclass(frozen=True)
class JobFacts:
    id: int
    kind: str
    status: str
    attempts: int = 1
    started_at: dt.datetime | None = None
    finished_at: dt.datetime | None = None
    target_key: str | None = None
    param_bundle_id: str | None = None
    excluded_bundle_ids: tuple[str, ...] | None = ()
    has_selection: bool = False
    selected_bundle_ids: tuple[str, ...] = ()
    failed_bundle_ids: tuple[str, ...] = ()


@dataclass(frozen=True)
class MemberFacts:
    id: int
    bundle_id: str
    status: str
    opened_at: dt.datetime | None = None
    added_at: dt.datetime | None = None
    held_at: dt.datetime | None = None
    flushed_at: dt.datetime | None = None
    sealed_at: dt.datetime | None = None
    max_age_seconds: int = 0
    claimed_by: str | None = None
    claim_job_id: int | None = None
    claim_job_attempt: int | None = None
    basis: tuple[PoolFacts, ...] | None = None
    written_pool_ids: frozenset[str] = frozenset()
    quarantined: bool = False
    abort_id: int | None = None
    aborted_at: dt.datetime | None = None
    blocked_id: int | None = None
    blocked_at: dt.datetime | None = None
    deficiency: Bound | None = None


@dataclass(frozen=True)
class CellFacts:
    """One original/required-pool pair, including all independent executions.

    Issues include the other targets of each live execution, even when those
    targets do not belong to any visible cell. A null pool means no tape rule.
    Catalogue policy rows cannot establish ``activation``; the loader leaves
    it unknown. Explicit interval facts allow the overdue comparison to be
    tested without inventing a catalogue clock.
    """

    original_id: int
    pool_id: str | None
    backend_id: int | None
    registered_at: dt.datetime | None = None
    accepts_writes: bool = True
    members: tuple[MemberFacts, ...] = ()
    placements: tuple[PlacementFacts, ...] = ()
    issues: tuple[IssueFacts, ...] = ()
    jobs: tuple[JobFacts, ...] = ()
    activation: Bound | None = None


@dataclass(frozen=True)
class Cell:
    """The selected witness, with its clock and ordinals kept together."""

    kind: CellKind
    original_id: int
    pool_id: str | None
    bundle_id: str | None = None
    witness_id: int | None = None
    time: dt.datetime | None = None
    code: str | None = None
    due_at: dt.datetime | None = None
    issue_id: int | None = None
    copy_index: int | None = None
    copy_count: int | None = None
    affirmative_failure: bool = False


@dataclass(frozen=True)
class Stage:
    stage: str
    time: dt.datetime | None = None
    due_at: dt.datetime | None = None
    copy_index: int | None = None
    copy_count: int | None = None
    fault: Cell | None = None
    tape_safe: bool = False


def _result(
    facts: CellFacts,
    kind: CellKind,
    member: MemberFacts | None = None,
    *,
    time: dt.datetime | None = None,
    witness_id: int | None = None,
    code: str | None = None,
    due_at: dt.datetime | None = None,
    issue_id: int | None = None,
    copy_index: int | None = None,
    copy_count: int | None = None,
    affirmative_failure: bool = False,
) -> Cell:
    return Cell(
        kind=kind,
        original_id=facts.original_id,
        pool_id=facts.pool_id,
        bundle_id=member.bundle_id if member else None,
        witness_id=witness_id,
        time=utc(time) if time is not None else None,
        code=code,
        due_at=utc(due_at) if due_at is not None else None,
        issue_id=issue_id,
        copy_index=copy_index,
        copy_count=copy_count,
        affirmative_failure=affirmative_failure,
    )


def _stable(cell: Cell) -> tuple[int, bool, str, bool, str, bool, int]:
    return (
        cell.original_id,
        cell.pool_id is None,
        cell.pool_id or "",
        cell.bundle_id is None,
        cell.bundle_id or "",
        cell.witness_id is None,
        cell.witness_id or 0,
    )


def _dated(cells: Sequence[Cell], *, earliest: bool) -> list[Cell]:
    known = [cell for cell in cells if cell.time is not None]
    if not known:
        return list(cells)
    times = [utc(cell.time) for cell in known if cell.time is not None]
    chosen = min(times) if earliest else max(times)
    return [cell for cell in known if cell.time is not None and utc(cell.time) == chosen]


def _cell_choice(facts: CellFacts, cells: Sequence[Cell], *, earliest: bool) -> Cell:
    """Resolve witness clocks before the newest-membership tie-break."""
    choices = _dated(cells, earliest=earliest)
    members = {member.bundle_id: member for member in facts.members}
    dated_members = [
        member
        for cell in choices
        if cell.bundle_id is not None
        and (member := members.get(cell.bundle_id)) is not None
        and member.opened_at is not None
    ]
    if dated_members:
        opened = max(
            utc(member.opened_at) for member in dated_members if member.opened_at is not None
        )
        identifiers = {
            member.bundle_id
            for member in dated_members
            if member.opened_at is not None and utc(member.opened_at) == opened
        }
        latest_id = max(identifiers)
        choices = [cell for cell in choices if cell.bundle_id == latest_id]
    elif any(cell.bundle_id is not None for cell in choices):
        latest_id = max(cell.bundle_id for cell in choices if cell.bundle_id is not None)
        choices = [cell for cell in choices if cell.bundle_id == latest_id]
    return min(choices, key=_stable)


def _pair(facts: CellFacts, pool_id: str, backend_id: int) -> bool:
    return pool_id == facts.pool_id and backend_id == facts.backend_id


def _repair(job: JobFacts, member: MemberFacts) -> bool:
    return job.kind == "bundle-repair" and member.bundle_id in (job.target_key, job.param_bundle_id)


def _claim(facts: CellFacts, member: MemberFacts) -> tuple[bool, JobFacts | None]:
    if not member.claimed_by:
        return False, None
    if member.claim_job_id is None and member.claim_job_attempt is None:
        return True, None
    for job in facts.jobs:
        if (
            job.id == member.claim_job_id
            and job.status == "running"
            and job.attempts == member.claim_job_attempt
        ):
            return True, job
    return False, None


def _execution(
    facts: CellFacts, member: MemberFacts, job: JobFacts, started_at: dt.datetime | None
) -> tuple[IssueFacts | None, tuple[IssueFacts, ...]]:
    """Order the full execution by id before checking any candidate's clock."""
    issues = [
        issue
        for issue in facts.issues
        if issue.generation == 0 and (issue.job_id, issue.job_attempt) == (job.id, job.attempts)
    ]
    unresolved = tuple(issue for issue in issues if issue.outcome is None)
    if len(unresolved) > 1:
        return None, unresolved
    if not unresolved or started_at is None:
        return None, ()
    issue = unresolved[0]
    if (
        issue.id == max(value.id for value in issues)
        and issue.bundle_id == member.bundle_id
        and issue.backend_matches
        and utc(issue.issued_at) >= utc(started_at)
    ):
        return issue, ()
    return None, ()


def _due(member: MemberFacts) -> dt.datetime | None:
    """Leave the due time unknown when a positive age exceeds datetime's range."""
    if member.max_age_seconds <= 0 or member.opened_at is None:
        return None
    try:
        return utc(member.opened_at) + dt.timedelta(seconds=member.max_age_seconds)
    except OverflowError:
        return None


def _overdue(
    facts: CellFacts, member: MemberFacts, now: dt.datetime, *, has_placed_bytes: bool
) -> Cell | None:
    """Prefer job failure evidence, then backstop old batches without live claims."""
    candidates: list[JobFacts] = []
    code = "batch_overdue"
    live_claim, _ = _claim(facts, member)
    live_repairs = any(job.status == "running" and _repair(job, member) for job in facts.jobs)
    for job in facts.jobs:
        if (
            job.status not in {"succeeded", "failed"}
            or job.started_at is None
            or job.finished_at is None
        ):
            continue
        start = utc(job.started_at)
        if member.status in {"open", "flushing"}:
            if (
                job.kind != "bundle-sweep"
                or job.excluded_bundle_ids is None
                or member.bundle_id in job.excluded_bundle_ids
            ):
                continue
            if member.status == "flushing" and live_claim:
                continue
            if job.has_selection:
                if (
                    member.bundle_id not in job.selected_bundle_ids
                    or member.bundle_id not in job.failed_bundle_ids
                ):
                    continue
                # Selection can be size-driven, or precede the flush claim clock.
                candidates.append(job)
                continue
            if job.status != "failed":
                continue
            if member.status == "open":
                due = _due(member)
                if due is None or now <= due:
                    continue
                if not start > due:
                    continue
            else:
                if member.flushed_at is None:
                    continue
                if not start > utc(member.flushed_at):
                    continue
        elif member.status == "sealed":
            if has_placed_bytes or live_repairs or not _repair(job, member):
                continue
            activation, deficiency = facts.activation, member.deficiency
            if activation is None or deficiency is None:
                continue
            if not start > utc(activation.at):
                continue
            loss_start = start.replace(microsecond=0) if deficiency.whole_seconds else start
            loss_bound = utc(deficiency.at)
            if deficiency.whole_seconds:
                loss_bound = loss_bound.replace(microsecond=0)
            if not loss_start > loss_bound:
                continue
            code = "copy_overdue"
        else:
            continue
        candidates.append(job)
    if not candidates:
        if member.status not in {"open", "flushing"} or live_claim:
            return None
        due = _due(member)
        if member.status == "flushing" and member.flushed_at is not None:
            flushed = utc(member.flushed_at)
            due = min(due, flushed) if due is not None else flushed
        if due is None:
            return None
        try:
            overdue_at = due + BATCH_OVERDUE_BACKSTOP
        except OverflowError:
            # No representable snapshot can be later than this threshold.
            return None
        if now <= overdue_at:
            return None
        return _result(facts, "fault", member, time=overdue_at, code="batch_overdue")
    job = max(
        candidates,
        key=lambda value: (
            utc(value.finished_at) if value.finished_at else dt.datetime.min.replace(tzinfo=dt.UTC),
            -value.id,
        ),
    )
    return _result(facts, "fault", member, time=job.finished_at, witness_id=job.id, code=code)


def classify_cell(facts: CellFacts, now: dt.datetime) -> Cell:
    """Choose current evidence for one original/pool, independent of input order."""
    now = utc(now)
    quarantine = [
        _result(
            facts,
            "fault",
            member,
            time=member.held_at,
            witness_id=member.id,
            code="held_for_review",
        )
        for member in facts.members
        if member.quarantined
    ]
    if quarantine:
        return _cell_choice(facts, quarantine, earliest=False)
    if facts.pool_id is None:
        return _result(facts, "fault", code="no_tape_rule")
    live = [member for member in facts.members if member.status not in {"void", "aborted"}]
    if not live:
        aborted = [
            _result(
                facts,
                "fault",
                member,
                time=member.aborted_at,
                witness_id=member.abort_id,
                code="batch_aborted",
            )
            for member in facts.members
            if member.status == "aborted"
        ]
        return (
            _cell_choice(facts, aborted, earliest=False)
            if aborted
            else _result(facts, "unbatched", time=facts.registered_at)
        )

    members = {member.bundle_id: member for member in live}
    placements = [
        copy
        for copy in facts.placements
        if copy.bundle_id in members
        and members[copy.bundle_id].status in {"sealed", "flushing"}
        and _pair(facts, copy.pool_id, copy.backend_id)
        and copy.deleted_at is None
        and copy.health != "missing"
    ]
    issues = [issue for issue in facts.issues if issue.generation == 0]
    conflicts = {
        issue.bundle_id
        for issue in issues
        if issue.pool_id == facts.pool_id and issue.outcome == "conflict"
    }
    checked: list[tuple[PlacementFacts, dt.datetime]] = []
    for copy in placements:
        if (
            not copy.covering
            or copy.health != "ok"
            or members[copy.bundle_id].status != "sealed"
            or copy.bundle_id in conflicts
        ):
            continue
        receipts = sorted(copy.receipts, key=lambda value: (utc(value.at), value.id))
        if not receipts or not receipts[-1].clean:
            continue
        clean_start = len(receipts) - 1
        while clean_start > 0 and receipts[clean_start - 1].clean:
            clean_start -= 1
        checked.append((copy, utc(receipts[clean_start].at)))
    if checked:
        copy, clean_time = min(checked, key=lambda value: (value[1], value[0].id))
        return _result(
            facts, "checked", members[copy.bundle_id], time=clean_time, witness_id=copy.id
        )

    relevant = [
        member
        for member in live
        if member.status == "sealed"
        or (
            member.status in {"open", "held", "flushing"}
            and (
                any(pool.id == facts.pool_id for pool in member.basis or ())
                or any(copy.bundle_id == member.bundle_id for copy in placements)
                or any(
                    issue.bundle_id == member.bundle_id and issue.pool_id == facts.pool_id
                    for issue in issues
                )
            )
        )
    ]
    relevant_ids = {member.bundle_id for member in relevant}
    faults: list[Cell] = []
    for issue in issues:
        if (
            issue.bundle_id in relevant_ids
            and issue.pool_id == facts.pool_id
            and issue.outcome == "conflict"
        ):
            faults.append(
                _result(
                    facts,
                    "fault",
                    members[issue.bundle_id],
                    time=issue.resolved_at,
                    witness_id=issue.resolution_id,
                    code="tape_conflict",
                )
            )
    for member in relevant:
        if member.blocked_id is not None:
            faults.append(
                _result(
                    facts,
                    "fault",
                    member,
                    time=member.blocked_at,
                    witness_id=member.blocked_id,
                    code="tape_blocked",
                )
            )
    for copy in placements:
        receipt = max(copy.receipts, key=lambda value: (utc(value.at), value.id), default=None)
        affirmative = receipt is not None and receipt.failed
        if affirmative or copy.health in {"suspect", "corrupt"}:
            faults.append(
                _result(
                    facts,
                    "fault",
                    members[copy.bundle_id],
                    time=receipt.at
                    if receipt is not None and affirmative
                    else copy.health_check_at,
                    witness_id=receipt.id if receipt is not None and affirmative else copy.id,
                    code="tape_check_failed",
                    affirmative_failure=affirmative,
                )
            )
    written = [copy for copy in placements if copy.health == "ok"]
    for member in relevant:
        overdue = _overdue(facts, member, now, has_placed_bytes=bool(written))
        if overdue is not None:
            faults.append(overdue)
    if faults:
        rank = min(FAULT_ORDER.index(cell.code or "no_tape_rule") for cell in faults)
        return _cell_choice(
            facts,
            [cell for cell in faults if FAULT_ORDER.index(cell.code or "no_tape_rule") == rank],
            earliest=False,
        )
    if written:
        return _cell_choice(
            facts,
            [
                _result(
                    facts,
                    "written",
                    members[copy.bundle_id],
                    time=copy.first_observed_at,
                    witness_id=copy.id,
                )
                for copy in written
            ],
            earliest=True,
        )

    writing: list[Cell] = []
    preparing: list[Cell] = []
    ambiguous_ids: set[int] = set()
    for member in relevant:
        executions: list[tuple[JobFacts, dt.datetime | None]] = []
        live_flush = False
        if member.status == "flushing":
            live_flush, job = _claim(facts, member)
            if live_flush and job is not None:
                executions.append((job, member.flushed_at))
        elif member.status == "sealed":
            executions = [
                (job, job.started_at)
                for job in facts.jobs
                if job.status == "running" and _repair(job, member)
            ]
        execution_has_issue = False
        for job, start in executions:
            current_issue, ambiguous = _execution(facts, member, job, start)
            ambiguous_ids.update(value.id for value in ambiguous)
            execution_has_issue |= current_issue is not None or bool(ambiguous)
            if not facts.accepts_writes:
                continue
            if current_issue is not None and _pair(
                facts, current_issue.pool_id, current_issue.backend_id
            ):
                index = count = None
                if member.status == "flushing" and member.basis is not None:
                    ids = [pool.id for pool in member.basis]
                    if current_issue.pool_id in ids:
                        index, count = ids.index(current_issue.pool_id) + 1, len(ids)
                writing.append(
                    _result(
                        facts,
                        "writing",
                        member,
                        time=current_issue.issued_at,
                        witness_id=current_issue.id,
                        issue_id=current_issue.id,
                        copy_index=index,
                        copy_count=count,
                    )
                )
            elif any(
                value.bundle_id == member.bundle_id
                and _pair(facts, value.pool_id, value.backend_id)
                and value.backend_matches
                for value in ambiguous
            ):
                writing.append(_result(facts, "writing", member))
        if live_flush and not execution_has_issue and member.basis is not None:
            first = next(
                (
                    pool
                    for pool in member.basis
                    if pool.accepts_writes and pool.id not in member.written_pool_ids
                ),
                None,
            )
            if first is not None and first.id == facts.pool_id and facts.accepts_writes:
                preparing.append(_result(facts, "writing", member))
    if writing:
        attributed = [cell for cell in writing if cell.issue_id is not None]
        return _cell_choice(facts, attributed or writing, earliest=True)
    if preparing:
        return _cell_choice(facts, preparing, earliest=True)
    held = [
        _result(
            facts,
            "held_batch",
            member,
            time=member.held_at,
            witness_id=member.id,
            code="batch_held_other",
        )
        for member in relevant
        if member.status == "held"
    ]
    if held:
        return _cell_choice(facts, held, earliest=False)
    opened = [
        _result(
            facts,
            "in_batch",
            member,
            time=member.added_at,
            witness_id=member.id,
            due_at=_due(member),
        )
        for member in relevant
        if member.status == "open"
    ]
    if opened:
        return _cell_choice(facts, opened, earliest=True)
    retry = [
        issue
        for issue in issues
        if issue.id not in ambiguous_ids
        and issue.bundle_id in relevant_ids
        and _pair(facts, issue.pool_id, issue.backend_id)
    ]
    if retry:
        latest = max(retry, key=lambda value: value.id)
        return _result(
            facts, "retry", members[latest.bundle_id], time=latest.issued_at, witness_id=latest.id
        )
    return _result(facts, "retry")


def aggregate(
    cells: Sequence[Cell], checked_at: dt.datetime | None, registered_at: dt.datetime | None
) -> Stage:
    """Reduce cells using delivery precedence, independently of membership order."""
    if not cells:
        return Stage("waiting_to_batch", utc(registered_at) if registered_at is not None else None)
    for kind, stage, earliest in (
        ("fault", "needs_attention", False),
        ("held_batch", "needs_attention", False),
        ("unbatched", "waiting_to_batch", True),
        ("in_batch", "in_batch", True),
        ("writing", "writing", True),
        ("retry", "waiting_retry", False),
        ("written", "on_tape", True),
    ):
        candidates = [cell for cell in cells if cell.kind == kind]
        if not candidates:
            continue
        if kind == "fault":
            rank = min(FAULT_ORDER.index(cell.code or "no_tape_rule") for cell in candidates)
            candidates = [
                cell
                for cell in candidates
                if FAULT_ORDER.index(cell.code or "no_tape_rule") == rank
            ]
        if kind == "writing":
            candidates = [cell for cell in candidates if cell.issue_id is not None] or candidates
        chosen = min(_dated(candidates, earliest=earliest), key=_stable)
        dues = [utc(cell.due_at) for cell in candidates if cell.due_at is not None]
        return Stage(
            stage,
            chosen.time,
            due_at=min(dues) if kind == "in_batch" and dues else None,
            copy_index=chosen.copy_index if kind == "writing" else None,
            copy_count=chosen.copy_count if kind == "writing" else None,
            fault=chosen if kind in {"fault", "held_batch"} else None,
        )
    if checked_at is None:
        first = min(cells, key=_stable)
        return Stage(
            "needs_attention",
            fault=Cell("fault", first.original_id, first.pool_id, code="no_tape_rule"),
        )
    return Stage("tape_checked", utc(checked_at), tape_safe=True)

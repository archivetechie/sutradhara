"""Generic reconcile loop over durable condition rows.

``discover`` refreshes condition rows from catalog reality, while ``process``
uses the condition index as a bounded worklist, re-observes each due target, and
enqueues one ordinary job when the gate is open.
"""

from __future__ import annotations

import datetime as dt
from collections.abc import Collection
from dataclasses import dataclass

from sqlalchemy import select
from sqlalchemy.orm import Session

from sutradhara.jobs.models import LIVE_JOB_STATUS_VALUES, Job, ReconciliationCondition
from sutradhara.jobs.reconcilers.conditions import (
    CONDITION_BACKOFF,
    CONDITION_BLOCKED,
    CONDITION_OPEN,
    record_observation,
    reopen_condition,
)
from sutradhara.jobs.reconcilers.registry import get_reconciler
from sutradhara.jobs.tool_versions import current_tool_version


def discover(
    session: Session,
    domain: str,
    *,
    batch: int = 1000,
    cursor: int | None = None,
) -> int:
    """Refresh condition rows from a bounded batch of observed reality."""

    reconciler = get_reconciler(domain)
    count = 0
    for observation in reconciler.enumerate_targets(session, cursor, batch):
        condition = record_observation(
            session,
            domain=domain,
            target_key=observation.target_key,
            desired=observation.desired,
            observed_state=observation.observed_state,
        )
        if reconciler.classify_condition is not None:
            reconciler.classify_condition(session, observation.target_key, condition)
        count += 1
    return count


@dataclass(frozen=True)
class ProcessedTarget:
    """One condition ``process_targets`` worked, with its live job when it has one."""

    target_key: str
    job_id: int | None


def process(
    session: Session,
    domain: str,
    *,
    limit: int = 100,
) -> int:
    """Act on due workable conditions for ``domain``."""

    return len(process_targets(session, domain, limit=limit))


def process_targets(
    session: Session,
    domain: str,
    *,
    limit: int = 100,
    now: dt.datetime | None = None,
    exclude: Collection[str] = (),
) -> list[ProcessedTarget]:
    """Act on due workable conditions for ``domain`` and name each one worked.

    ``job_id`` is the job the reconciler submitted when the gate was open, or
    the live job of that target when that job is what kept the gate closed;
    otherwise ``None``. Target keys in ``exclude`` are neither worked nor
    counted against ``limit``. A given ``now`` replaces the real clock for the
    worklist and for the gate alike.
    """

    reconciler = get_reconciler(domain)
    worked: list[ProcessedTarget] = []
    for condition in due_workable(session, domain, limit=limit, now=now, exclude=exclude):
        observation = reconciler.observe(session, condition.target_key)
        refreshed = record_observation(
            session,
            domain=domain,
            target_key=condition.target_key,
            desired=observation.desired,
            observed_state=observation.observed_state,
        )
        if reconciler.classify_condition is not None:
            reconciler.classify_condition(session, condition.target_key, refreshed)
        is_open, job_id = _gate(
            session,
            domain=domain,
            target_key=condition.target_key,
            condition=refreshed,
            desired=observation.desired,
            now=now,
        )
        if is_open:
            job = reconciler.reconcile_target(session, condition.target_key)
            job_id = None if job is None else job.id
        worked.append(ProcessedTarget(target_key=condition.target_key, job_id=job_id))
    return worked


def reconcile(
    session: Session,
    domain: str,
    *,
    batch: int = 1000,
    cursor: int | None = None,
    limit: int = 100,
) -> tuple[int, int]:
    """Run one bounded discover pass followed by one bounded process pass."""

    reopen_version_bumped(session, domain)
    discovered = discover(session, domain, batch=batch, cursor=cursor)
    processed = process(session, domain, limit=limit)
    return discovered, processed


def reopen_version_bumped(session: Session, domain: str) -> int:
    """Reopen blocked conditions whose recorded tool version has changed."""

    reopened = 0
    rows = list(
        session.scalars(
            select(ReconciliationCondition)
            .where(
                ReconciliationCondition.domain == domain,
                ReconciliationCondition.condition == CONDITION_BLOCKED,
                ReconciliationCondition.blocked_tool_name.is_not(None),
            )
            .order_by(ReconciliationCondition.id)
        )
    )
    for row in rows:
        tool = row.blocked_tool_name
        if tool is None:
            continue
        current = current_tool_version(tool)
        if current == "unknown" or current == row.blocked_tool_version:
            continue
        previous = row.blocked_tool_version or "unknown"
        reopen_condition(
            session,
            row,
            actor="version-bump",
            note=f"{tool} version changed from {previous} to {current}",
        )
        reopened += 1
    return reopened


def due_workable(
    session: Session,
    domain: str,
    *,
    limit: int,
    now: dt.datetime | None = None,
    exclude: Collection[str] = (),
) -> list[ReconciliationCondition]:
    """Return due open/backoff rows using ``ix_condition_work``.

    Target keys in ``exclude`` are left out before the limit is applied.
    """

    due_at = _utcnow() if now is None else _as_utc(now)
    query = select(ReconciliationCondition).where(
        ReconciliationCondition.domain == domain,
        ReconciliationCondition.condition.in_((CONDITION_OPEN, CONDITION_BACKOFF)),
        ReconciliationCondition.next_eligible_at <= due_at,
    )
    excluded = sorted(set(exclude))
    if excluded:
        query = query.where(ReconciliationCondition.target_key.not_in(excluded))
    return list(
        session.scalars(
            query.order_by(
                ReconciliationCondition.next_eligible_at, ReconciliationCondition.id
            ).limit(limit)
        )
    )


def gate_open(
    session: Session,
    *,
    domain: str,
    target_key: str,
    condition: ReconciliationCondition,
    desired: bool,
    now: dt.datetime | None = None,
) -> bool:
    """Return true when a condition can enqueue a new attempt."""

    is_open, _live_job_id = _gate(
        session,
        domain=domain,
        target_key=target_key,
        condition=condition,
        desired=desired,
        now=now,
    )
    return is_open


def _gate(
    session: Session,
    *,
    domain: str,
    target_key: str,
    condition: ReconciliationCondition,
    desired: bool,
    now: dt.datetime | None = None,
) -> tuple[bool, int | None]:
    """``gate_open``'s answer, with the live job's id when that job closed the gate."""

    if not desired:
        return False, None
    if condition.condition not in (CONDITION_OPEN, CONDITION_BACKOFF):
        return False, None
    if condition.next_eligible_at is None:
        return False, None
    if _as_utc(condition.next_eligible_at) > _as_utc(now or _utcnow()):
        return False, None
    live_job_id = session.scalars(
        select(Job.id)
        .where(
            Job.recon_domain == domain,
            Job.recon_target_key == target_key,
            Job.status.in_(LIVE_JOB_STATUS_VALUES),
        )
        .limit(1)
    ).first()
    return live_job_id is None, live_job_id


def _utcnow() -> dt.datetime:
    return dt.datetime.now(dt.UTC)


def _as_utc(value: dt.datetime) -> dt.datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=dt.UTC)
    return value.astimezone(dt.UTC)

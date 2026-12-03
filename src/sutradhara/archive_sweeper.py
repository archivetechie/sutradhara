"""The bundle sweeper: due flushes, the agreement check, and the claim reaper.

``bundle_due`` had no production caller before this module — the size arm fired
only because a fat member happened to push the accumulator over its target
during an enqueue, and **the age arm ran nowhere at all**. A trickle class
could therefore hold an open accumulator forever. The sweeper is the missing
caller, and it runs three things in one pass:

1. **The reaper.** A dead claim without attempts returns to ``open``; a claim
   with attempts is released for resolution. Liveness is not a timeout: the
   claim carries the flusher's ``hostname:pid`` and the reaper checks it
   against the worker-lock holder (and, on this host, against the process
   itself, so an operator's foreground CLI flush is never reaped out from
   under itself).
2. **The agreement check.** An accumulator drains only when **no live class's
   policy derives its fingerprint**. A partial edit — class A leaves the group,
   class B stays — is *not* a drain: the fingerprint is still B's live
   fingerprint, A's next member simply routes to its new group, and the
   accumulator carries on. A policy that reverts re-adopts a still-open
   accumulator, which is fine and intended. An **empty** orphan is sealed
   ``void`` directly, because ``bundle_due`` refuses empty bundles by design
   and would otherwise strand it forever.
3. **The due scan.** Due open bundles and resumable flushing bundles are
   flushed through the map route.

The due scan covers **open funnel bundles too** (``archive_id IS NOT NULL``),
not just accumulators. Include-alone bundles are minted immediately-due funnels
with no flusher of their own; a sweeper that scanned only accumulators would
strand every oversized member forever. That is P1 gate condition C3 and it is
the reason ``_open_bundles`` filters on nothing but ``status``.

**Deferred, stated:** §4 also names a post-append check — flush the bundle the
appender can already see is due, as a latency shortcut. It is not here. The
enqueue seam (``archive_enqueue.scan_enqueue_batch``) is reached by the CLI and
by the intake-archive API route, and neither has, or should have, a writable
backend set and an archive builder to hand: wiring it there would make an HTTP
request write to tape synchronously, inside the enqueue's own transaction,
where a flush failure would roll the whole enqueue batch back. The periodic
pass is what guarantees the seal; the shortcut only ever bought latency, and it
belongs behind a job enqueue rather than inside the appender's transaction.
"""

from __future__ import annotations

import datetime as dt
import os
import socket
from collections.abc import Collection, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from sqlalchemy import ColumnElement, and_, literal, select, union_all, update
from sqlalchemy.orm import Session

from sutradhara.archive_bundle import BUNDLE_MEMBER_LIMIT
from sutradhara.archive_fanout import ArchiveBuilder, flush_bundle
from sutradhara.bundle_group import compute_group_basis, fingerprint_basis
from sutradhara.catalog.models import (
    ArtifactClassPolicyRecord,
    ArtifactClassPool,
    Bundle,
    BundleCopyWriteAttempt,
    Pool,
)
from sutradhara.durability import BundleTarget, durable_placements
from sutradhara.jobs.commit_point import commit_point_for
from sutradhara.jobs.engine import AttemptBoundaryError, AttemptSuperseded, is_sqlite_lock_error
from sutradhara.jobs.models import Job, JobStatus
from sutradhara.jobs.worker_lock import held_process_lock_identity, process_lockfile_for
from sutradhara.rem_archive_cli import operator_words
from sutradhara.replication import WritableStorageBackend
from sutradhara.structured_logs import emit_structured_event

VOID_STATUS = "void"


@dataclass
class SweepResult:
    """What one sweeper pass did, in the order it did it."""

    reaped: tuple[str, ...] = ()
    voided: tuple[str, ...] = ()
    drained: tuple[str, ...] = ()
    flushed: tuple[str, ...] = ()
    failed: list[tuple[str, str]] = field(default_factory=list)
    selected: tuple[str, ...] = ()
    # One kind per entry of ``failed``, in the same order: the exception's
    # class name, or ``sealed-without-copy`` (the structured event's reason).
    failed_kinds: list[str] = field(default_factory=list)
    # One flag per failed entry: only an exception marked by a failed probe.
    failed_unwell: list[bool] = field(default_factory=list)

    @property
    def acted(self) -> int:
        return len(self.reaped) + len(self.voided) + len(self.flushed)


def live_group_fingerprints(session: Session) -> set[str]:
    """Return every fingerprint some live class's policy derives right now.

    Derived from ``artifactclass_pool`` + ``pool`` rather than read off the
    ``artifactclass_policy.bundle_group`` projection: this pass is the
    projection's drift detector (§3), so trusting the projection here would
    make the check circular. Drift is reported, never silently repaired — a
    projection writer that stopped writing is a defect the operator should see.
    """
    live: set[str] = set()
    for record in session.scalars(select(ArtifactClassPolicyRecord)):
        derived = fingerprint_basis(compute_group_basis(session, record.artifactclass))
        live.add(derived)
        if record.bundle_group != derived:
            emit_structured_event(
                "bundle_group_projection_drift",
                artifactclass=record.artifactclass,
                projected=record.bundle_group,
                derived=derived,
            )
    return live


def _open_bundles(session: Session) -> list[Bundle]:
    # No archive_id filter, deliberately: C3 (P1). Funnel bundles
    # (include-alone, cloud-blob) sit ``open`` with archive_id set and have no
    # flusher of their own.
    return list(
        session.scalars(
            select(Bundle).where(Bundle.status == "open").order_by(Bundle.opened_at, Bundle.id)
        )
    )


def _bundles_for_ids(session: Session, identifiers: list[str]) -> list[Bundle]:
    """Load entities for scalar-selected IDs without reevaluating cached attributes."""
    if not identifiers:
        return []
    bundles = {
        bundle.id: bundle
        for bundle in session.scalars(select(Bundle).where(Bundle.id.in_(identifiers)))
    }
    return [bundles[identifier] for identifier in identifiers if identifier in bundles]


def void_seal_orphans(
    session: Session,
    *,
    live: set[str] | None = None,
    now: dt.datetime | None = None,
) -> list[str]:
    """Seal empty orphan accumulators with the terminal ``void`` status.

    Only accumulators (``archive_id IS NULL``). An empty *funnel* is a bundle
    waiting for its content — a cloud-blob funnel before its wrap lands — and
    voiding it would delete the destination out from under the wrap job.
    """
    fingerprints = live_group_fingerprints(session) if live is None else live
    stamp = now or dt.datetime.now(dt.UTC)
    voided: list[str] = []
    eligible = (
        Bundle.status == "open",
        Bundle.archive_id.is_(None),
        Bundle.member_count == 0,
        Bundle.bundle_group.not_in(fingerprints),
    )
    candidates = session.execute(
        select(Bundle.id, Bundle.bundle_group)
        .where(*eligible)
        .order_by(Bundle.opened_at, Bundle.id)
    ).all()
    for identifier, group in candidates:
        result = session.execute(
            update(Bundle)
            .where(Bundle.id == identifier, *eligible)
            .values(status=VOID_STATUS, sealed_at=stamp)
            .execution_options(synchronize_session=False)
        )
        if result.rowcount != 1:  # A selected row ceased to be an empty orphan.
            continue
        bundle = session.get(Bundle, identifier)
        session.expire(bundle, ["status", "sealed_at"])
        emit_structured_event(
            "bundle_void_sealed",
            bundle_id=identifier,
            bundle_group=group,
            reason="no-live-class-derives-fingerprint",
        )
        voided.append(identifier)
    return voided


def drain_candidates(session: Session, *, live: set[str] | None = None) -> list[Bundle]:
    """Return non-empty accumulators no live class's policy derives any more.

    These seal on the drain rule instead of waiting out their age arm: nothing
    will ever be appended to them again, so waiting buys nothing.
    """
    fingerprints = live_group_fingerprints(session) if live is None else live
    identifiers = list(
        session.scalars(
            select(Bundle.id)
            .where(
                Bundle.status == "open",
                Bundle.archive_id.is_(None),
                Bundle.member_count > 0,
                Bundle.bundle_group.not_in(fingerprints),
            )
            .order_by(Bundle.opened_at, Bundle.id)
        )
    )
    return _bundles_for_ids(session, identifiers)


def was_reaped(bundle: Bundle) -> bool:
    """Return whether the reaper is what put this bundle back to ``open``.

    ``flushed_at`` is written by ``claim_bundle_for_flush`` and by nothing else,
    and the reaper is the only thing that clears ``claimed_by`` while leaving
    the bundle ``open``. So an open bundle with a flush stamp and no claimer was
    claimed once and returned — and it kept ``archive_id``, which makes it
    non-adoptable: no member can ever be appended to it again.
    """
    return (
        bundle.status == "open"
        and bundle.archive_id is not None
        and bundle.flushed_at is not None
        and bundle.claimed_by is None
        and bundle.member_count > 0
    )


def due_bundles(session: Session, *, now: dt.datetime | None = None) -> list[Bundle]:
    """Return every open bundle that should flush — funnels and reaped ones included.

    A reaped bundle is due *because it was reaped*, without consulting
    ``bundle_due`` again. It was already judged flush-worthy when it was
    claimed, and it cannot grow: the reaper deliberately keeps ``archive_id``
    so the bundle stays non-adoptable and cannot collide with the fresh
    accumulator that opened while it sat ``flushing``. Re-asking ``bundle_due``
    therefore asks the wrong question, and answers it wrongly in the ordinary
    case: a short accumulator sealed by the DRAIN rule is under its byte target
    by construction, and ``max_age_seconds`` defaults to 0 (no age arm), so
    ``bundle_due`` returns False forever. Nothing else would ever look at it and
    nothing would alarm — the material would simply never reach media.
    """
    reference = _selection_utc(now or dt.datetime.now(dt.UTC))
    rows = session.execute(
        select(
            Bundle.id,
            Bundle.opened_at,
            Bundle.member_count,
            Bundle.archive_id,
            Bundle.flushed_at,
            Bundle.claimed_by,
            Bundle.target_bytes,
            Bundle.total_bytes,
            Bundle.max_age_seconds,
        )
        .where(Bundle.status == "open", Bundle.member_count != 0)
        .order_by(Bundle.opened_at, Bundle.id)
    )
    identifiers = [
        row.id
        for row in rows
        if (
            row.member_count > 0
            and row.archive_id is not None
            and row.flushed_at is not None
            and row.claimed_by is None
        )
        or (row.target_bytes and row.total_bytes >= row.target_bytes)
        or row.member_count >= BUNDLE_MEMBER_LIMIT
        or (
            row.max_age_seconds
            and row.opened_at is not None
            and (reference - _selection_utc(row.opened_at)).total_seconds() >= row.max_age_seconds
        )
    ]
    return _bundles_for_ids(session, identifiers)


def claim_is_live(session: Session, token: str | None) -> bool:
    """Return whether a bundle's flush claim still has a process behind it.

    Two conjunct checks, both conservative (an unsure answer means "live", so
    the reaper leaves the bundle alone and a human sees a stuck flush rather
    than a duplicated one):

    - the worker-lock holder identity, which is the design's named mechanism
      and covers the single-node worker; and
    - a same-host pid probe, which the worker lock alone does not cover: a
      foreground ``sutra archive bundle flush`` claims under its **own**
      ``hostname:pid`` and never holds the worker lock, so the lock check by
      itself would reap a live operator flush mid-write.
    """
    if not token:
        # No claim identity at all: nothing to be alive. (Only reachable for
        # rows that entered `flushing` before the claim column existed.)
        return False
    bind = session.get_bind()
    lockfile = process_lockfile_for(bind.engine, namespace="worker")
    if held_process_lock_identity(lockfile) == token:
        return True
    host, _, raw_pid = token.rpartition(":")
    if host != socket.gethostname():
        return False
    try:
        pid = int(raw_pid)
    except ValueError:
        return False
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        # Alive, owned by someone else.
        return True
    return True


def _owns_bundle_claim(session: Session, bundle: Bundle) -> bool:
    """Only a job retry with the same attempt owns an existing claim."""
    point = session.info.get("sutradhara_commit_point")
    return (
        point is not None
        and point._job_id is not None
        and (bundle.claim_job_id, bundle.claim_job_attempt) == (point._job_id, point._attempt)
    )


def _bundle_claim_is_live(session: Session, bundle: Bundle) -> bool:
    """A job claim requires both a current RUNNING attempt and a live process."""
    if bundle.claim_job_id is not None:
        current = session.execute(
            select(Job.status, Job.attempts).where(Job.id == bundle.claim_job_id)
        ).one_or_none()
        if current != (JobStatus.RUNNING, bundle.claim_job_attempt):
            return False
    return claim_is_live(session, bundle.claimed_by)


def reap_stuck_flushing(session: Session) -> list[str]:
    """Reopen dead claims without attempts; release attempted ones for resolution.

    The reaped bundle keeps its ``archive_id``. That is load-bearing, not
    laziness: while it sat ``flushing`` a fresh accumulator may have opened
    under the same fingerprint, and re-opening this one as an *adoptable*
    accumulator (``archive_id IS NULL``) would collide with the
    one-open-accumulator partial unique index. Kept non-adoptable it stops
    taking new members, stays visible to ``bundle_due``, and flushes on its
    own — which is exactly the wanted outcome.

    Its old claim token is cleared, so a flusher that comes back from the dead
    fails the ``close_bundle`` compare-and-set loudly instead of sealing a
    member set that may no longer be the one it built.
    """
    reaped: list[str] = []
    stuck = list(
        session.scalars(select(Bundle).where(Bundle.status == "flushing").order_by(Bundle.id))
    )
    for bundle in stuck:
        token = bundle.claimed_by
        if _owns_bundle_claim(session, bundle):
            continue
        if _bundle_claim_is_live(session, bundle):
            # Emitted, not passed over in silence: a claim that reads as live
            # is indistinguishable from a claim that IS live, and the two have
            # opposite meanings. A flush in progress produces one of these per
            # pass and stops; a bundle stuck behind a claim the liveness check
            # cannot retire produces one every pass, forever, which is the only
            # signal that says so.
            emit_structured_event(
                "bundle_flush_claim_live",
                bundle_id=bundle.id,
                bundle_group=bundle.bundle_group,
                claimed_by=token,
                flushed_at=None if bundle.flushed_at is None else bundle.flushed_at.isoformat(),
            )
            continue
        has_attempt = (
            session.scalar(
                select(BundleCopyWriteAttempt.id)
                .where(BundleCopyWriteAttempt.bundle_id == bundle.id)
                .limit(1)
            )
            is not None
        )
        if (
            has_attempt
            and token is None
            and bundle.claim_job_id is None
            and bundle.claim_job_attempt is None
        ):
            continue
        result = session.execute(
            update(Bundle)
            .where(Bundle.id == bundle.id, Bundle.status == "flushing")
            .values(
                status="flushing" if has_attempt else "open",
                claimed_by=None,
                claim_job_id=None,
                claim_job_attempt=None,
            )
        )
        if result.rowcount != 1:  # pragma: no cover - lost to a concurrent seal
            continue
        session.expire(bundle, ["status", "claimed_by", "claim_job_id", "claim_job_attempt"])
        emit_structured_event(
            "bundle_flush_claim_reaped",
            bundle_id=bundle.id,
            bundle_group=bundle.bundle_group,
            claimed_by=token,
            flushed_at=None if bundle.flushed_at is None else bundle.flushed_at.isoformat(),
        )
        reaped.append(bundle.id)
    return reaped


def _validate_max_flushes(max_flushes: int | None) -> None:
    """Reject limits before any catalogue housekeeping or claim."""
    if max_flushes is not None and (
        isinstance(max_flushes, bool) or not isinstance(max_flushes, int) or max_flushes <= 0
    ):
        raise ValueError("max_flushes must be a positive integer or None")


def due_selection(
    session: Session,
    max_flushes: int | None,
    *,
    now: dt.datetime | None = None,
    exclude: Collection[str] = (),
) -> list[str]:
    """Select the distinct due/drained/reclaimable union without changing state.

    Bundle ids in ``exclude`` are dropped before the limit is applied, so a
    caller that skips one bundle still gets the next due one.
    """
    _validate_max_flushes(max_flushes)
    with session.no_autoflush:
        return _scalar_due_selection(session, max_flushes, now=now, exclude=exclude)


def _scalar_due_selection(
    session: Session,
    max_flushes: int | None,
    *,
    now: dt.datetime | None,
    exclude: Collection[str] = (),
) -> list[str]:
    """Read bundle, job and policy facts in one statement without ORM population."""
    columns = [
        Bundle.id,
        Bundle.status,
        Bundle.opened_at,
        Bundle.member_count,
        Bundle.archive_id,
        Bundle.bundle_group,
        Bundle.flushed_at,
        Bundle.total_bytes,
        Bundle.target_bytes,
        Bundle.max_age_seconds,
        Bundle.claimed_by,
        Bundle.claim_job_id,
        Bundle.claim_job_attempt,
        Job.status.label("job_status"),
        Job.attempts.label("job_attempts"),
    ]
    policies: list[ColumnElement[Any]] = [
        ArtifactClassPolicyRecord.artifactclass.label("policy_class"),
        ArtifactClassPolicyRecord.bundle_group.label("projected_group"),
        Pool.id.label("pool_id"),
        Pool.representation.label("representation"),
    ]
    bundles = (
        select(
            literal("bundle").label("kind"),
            *columns,
            *[literal(None).label(column.key) for column in policies],
        )
        .select_from(Bundle)
        .outerjoin(Job, Job.id == Bundle.claim_job_id)
        .where(Bundle.status.in_(("open", "flushing")))
    )
    placements = (
        select(literal("policy"), *[literal(None) for _ in columns], *policies)
        .select_from(ArtifactClassPolicyRecord)
        .outerjoin(
            ArtifactClassPool,
            and_(
                ArtifactClassPool.artifactclass == ArtifactClassPolicyRecord.artifactclass,
                ArtifactClassPool.active.is_(True),
            ),
        )
        .outerjoin(Pool, Pool.id == ArtifactClassPool.pool_id)
    )
    snapshot = session.execute(union_all(bundles, placements)).mappings().all()
    bases: dict[str, list[dict[str, str]]] = {}
    projections = {}
    for row in snapshot:
        if row.kind != "policy":
            continue
        basis = bases.setdefault(row.policy_class, [])
        projections[row.policy_class] = row.projected_group
        if row.pool_id is not None:
            entry = {"pool": row.pool_id}
            if row.representation is not None:
                entry["representation"] = row.representation
            basis.append(entry)
    live = set()
    for artifactclass, basis in bases.items():
        derived = fingerprint_basis(sorted(basis, key=lambda entry: entry["pool"]))
        live.add(derived)
        if projections[artifactclass] != derived:
            emit_structured_event(
                "bundle_group_projection_drift",
                artifactclass=artifactclass,
                projected=projections[artifactclass],
                derived=derived,
            )
    reference = _selection_utc(now or dt.datetime.now(dt.UTC))
    point = session.info.get("sutradhara_commit_point")
    excluded = frozenset(exclude)
    selected = []
    for row in snapshot:
        if row.kind != "bundle" or row.member_count <= 0 or row.id in excluded:
            continue
        opened = _selection_utc(row.opened_at)
        if row.status == "flushing":
            owned = (
                point is not None
                and point._job_id is not None
                and (row.claim_job_id, row.claim_job_attempt) == (point._job_id, point._attempt)
            )
            current_job = row.claim_job_id is None or (
                row.job_status == JobStatus.RUNNING and row.job_attempts == row.claim_job_attempt
            )
            eligible = owned or not (current_job and claim_is_live(session, row.claimed_by))
        else:
            eligible = (
                (row.archive_id is None and row.bundle_group not in live)
                or (
                    row.archive_id is not None
                    and row.flushed_at is not None
                    and row.claimed_by is None
                )
                or (row.target_bytes and row.total_bytes >= row.target_bytes)
                or row.member_count >= BUNDLE_MEMBER_LIMIT
                or (
                    row.max_age_seconds
                    and (reference - opened).total_seconds() >= row.max_age_seconds
                )
            )
        if eligible:
            selected.append((opened, row.id))
    return [identifier for _opened, identifier in sorted(selected)[:max_flushes]]


def _selection_utc(value: dt.datetime) -> dt.datetime:
    """Compare snapshot timestamps with the catalogue's naive-is-UTC convention."""
    return value.replace(tzinfo=dt.UTC) if value.tzinfo is None else value.astimezone(dt.UTC)


def sweep_bundles(
    session: Session,
    *,
    backends: Mapping[int, WritableStorageBackend],
    builder: ArchiveBuilder,
    key_epoch: str | None = None,
    deliverables_dir: Path | str | None = None,
    now: dt.datetime | None = None,
    reap: bool = True,
    max_flushes: int | None = None,
    exclude: Collection[str] = (),
) -> SweepResult:
    """Run one full sweeper pass: reap, void-seal, drain, then flush what is due.

    Order matters. Reaping first makes dead claims resumable in this pass.
    Void-sealing before the due scan keeps empty
    orphans out of a scan that would refuse them anyway. Draining marks the
    orphaned accumulators that must seal now rather than wait out an age arm
    nothing will ever restart.

    Ordinary flush failures are recorded and the pass continues. Each flush
    handles its own step rollback and durable claim cleanup. Worker control
    exceptions propagate, preserving the claim for a retry of that attempt.
    """
    _validate_max_flushes(max_flushes)
    point = commit_point_for(session)
    with point.window():
        pass
    result = SweepResult()
    if reap:
        result.reaped = tuple(reap_stuck_flushing(session))
    live = live_group_fingerprints(session)
    result.voided = tuple(void_seal_orphans(session, live=live, now=now))

    drained = {bundle.id: bundle for bundle in drain_candidates(session, live=live)}
    result.drained = tuple(sorted(drained))
    result.selected = tuple(due_selection(session, max_flushes, now=now, exclude=exclude))
    flushed: list[str] = []
    for bundle_id in result.selected:
        try:
            flush_result = flush_bundle(
                session,
                bundle_id=bundle_id,
                backends=backends,
                builder=builder,
                key_epoch=key_epoch,
                deliverables_dir=deliverables_dir,
            )
        except Exception as exc:
            if isinstance(exc, (AttemptSuperseded, AttemptBoundaryError)) or is_sqlite_lock_error(
                exc
            ):
                raise
            # Deliberately broad: the sweep is a batch over independent
            # bundles, and one group's bad member, missing source, or
            # unreachable backend must not stop every other group from
            # sealing. The flush has cleaned up its claim while preserving
            # committed attempts. The result and structured event report the
            # failure, and the CLI exits non-zero.
            result.failed.append((bundle_id, str(exc)))
            result.failed_kinds.append(type(exc).__name__)
            result.failed_unwell.append(vars(exc).get("_sutradhara_share_unwell") is True)
            said = operator_words(str(exc))
            emit_structured_event(
                "bundle_sweep_flush_failed",
                bundle_id=bundle_id,
                reason=type(exc).__name__,
                message=str(exc)[:500],
                **({"said": said} if said is not None else {}),
            )
            continue
        if not durable_placements(
            session, BundleTarget(bundle_id), require_verified=False, artifactclass=None
        ):
            message = "sealed with no copy"
            if flush_result.condition_reason:
                message += f": {flush_result.condition_reason}"
            if flush_result.condition_message:
                message += f": {flush_result.condition_message}"
            result.failed.append((bundle_id, message))
            result.failed_kinds.append("sealed-without-copy")
            result.failed_unwell.append(False)
            emit_structured_event(
                "bundle_sweep_flush_failed",
                bundle_id=bundle_id,
                reason="sealed-without-copy",
                message=message[:500],
            )
            continue
        flushed.append(bundle_id)
    result.flushed = tuple(flushed)
    return result

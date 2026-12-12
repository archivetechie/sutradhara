"""The night window: write waiting batches to tape unattended, one at a time.

``run_window`` is the loop behind ``sutra archive window --until HH:MM``. Each
cycle it checks the share and runs the held-delivery enqueue pass. A write job
of its own that is already live is followed at once; otherwise it asks whether
the drive bay is free, repairs a sealed batch that has no verified copy before
it starts a new flush, and follows the one job it started until that job ends.
It stops at the deadline, or earlier when a person has to act, and appends one
line to the window log saying which.

The window is an orchestrator only. It never opens a tape session, never calls
``rem``, never loads, unloads, moves, initialises, erases or repairs a
cartridge, and deletes nothing: placement is Remanence's, and the writes are
ordinary ``bundle-sweep`` and ``bundle-repair`` jobs run by the worker. One
write attempt runs at a time because the library has one drive; that rule is
the window's own, so neither job asks for a resource pool.

Times stored here are UTC. The caller's ``now`` is passed to the repair
worklist only; the sweep job selects on the real clock, so the due selection
is asked without it.
"""

from __future__ import annotations

import datetime as dt
import json
import os
import re
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol, runtime_checkable
from zoneinfo import ZoneInfo

from sqlalchemy import Engine, func, select
from sqlalchemy.orm import Session

from sutradhara.archive_enqueue import ArchiveEnqueueError, enqueue_held_deliveries
from sutradhara.archive_sweeper import due_selection
from sutradhara.backend import factory
from sutradhara.backend.remanence import TORN_TAIL_MARK
from sutradhara.catalog.models import Backend, Bundle, BundleCopyWriteAttempt, Copy
from sutradhara.catalog.session import session_scope
from sutradhara.durability import bundle_replication_status
from sutradhara.jobs.engine import submit
from sutradhara.jobs.models import (
    LIVE_JOB_STATUS_VALUES,
    Job,
    JobAttempt,
    JobStatus,
    ReconciliationCondition,
)
from sutradhara.jobs.reconcilers import bundle_copy, spine
from sutradhara.jobs.reconcilers.conditions import (
    CONDITION_BACKOFF,
    CONDITION_BLOCKED,
    REASON_MEDIA_SETTLING,
)
from sutradhara.media_readiness import is_rollover, is_settling, settling_operation_id
from sutradhara.rem_archive_cli import operator_words
from sutradhara.share_probe import is_transient_share_error, probe_share

# The contract's waits, in seconds. They are not site settings.
SHARE_WAIT_SECONDS = 300
SHARE_STRIKE_LIMIT = 3
ROLLOVER_LIMIT = 3
IDLE_WAIT_SECONDS = 300
BAY_POLL_SECONDS = 60
BAY_BUSY_LIMIT_SECONDS = 1800
SETTLE_LIMIT_SECONDS = 5400
JOB_POLL_SECONDS = 5
UNCLAIMED_LIMIT_SECONDS = 900

SWEEP_KIND = "bundle-sweep"
REPAIR_KIND = "bundle-repair"
SWEEP_DEDUPE_KEY = "archive-window:bundle-sweep"
SWEEP_PRIORITY = -10
_DISCOVER_BATCH = 1000
_PROCESS_CALL_LIMIT = 100
_TEXT_LIMIT = 500

STOP_DEADLINE = "deadline"
STOP_INSUFFICIENT_TIME = "insufficient-time"
STOP_BAY_UNKNOWN = "bay-unknown"
STOP_BAY_BUSY = "bay-busy"
STOP_BLANK = "load a blank tape"
STOP_CLOSING = "tape needs its closing step"
STOP_TOO_LARGE = "file too large for one tape"
STOP_TORN_END = "tape end unreadable"
STOP_FLUSH_FAILED = "flush failed"
STOP_REPAIR_FAILED = "repair failed"
STOP_WORKER = "worker not claiming"

# Stop reasons that need nobody: the window ends with exit 0. Every other
# recorded stop reason ends with exit 2.
QUIET_STOP_REASONS = frozenset({STOP_DEADLINE, STOP_INSUFFICIENT_TIME})

_TWO_WRITES_FAILED = (
    "Two writes in a row failed. Section 1 of the morning report gives the recorded reasons."
)

# What the operator is told for each stop reason that needs a person. The
# window prints the sentence when it stops and the morning report repeats it.
OPERATOR_SENTENCES: dict[str, str] = {
    STOP_BAY_UNKNOWN: (
        "The drive's state could not be read from Remanence (service down, no live "
        "Remanence backend, or the configured library serial and bay did not report "
        "exactly one idle or active drive). Nothing was written after that."
    ),
    STOP_BAY_BUSY: (
        "The drive stayed in use by another session for 30 minutes (a restore or a "
        "field test). Nothing was written after that."
    ),
    STOP_BLANK: (
        "No tape of the pool in the library can take the next batch. Put a new "
        "cartridge in the library partition and initialise it for the pool; unless the "
        "batch is listed as blocked below, the next window writes the waiting batch "
        "first."
    ),
    STOP_CLOSING: (
        "No tape of the pool in the library can take a new batch: each is full, closed "
        "or being closed (sealed, seal-due or finalizing), and a closed tape takes no "
        "more. Put a new cartridge in the library partition and initialise it for the "
        "pool. Closing a full tape is Remanence's own work and it retries it when the "
        "drive is free; if a tape stays unfinished, tell the maintainers."
    ),
    STOP_TOO_LARGE: (
        "A batch is larger than a fresh or empty tape of the pool can accept. It cannot "
        "be written as built; tell the maintainers."
    ),
    STOP_TORN_END: (
        "A tape's end could not be read: a write to it was probably cut (power loss). "
        "Leave that cartridge as it is: do not erase, initialise or repair it. "
        "Everything confirmed on it before the cut is safe. This build keeps choosing "
        "that tape and refusing, so nothing more is written until the cartridge is "
        "taken out of the library partition; tell the maintainers which tape and when."
    ),
    STOP_FLUSH_FAILED: _TWO_WRITES_FAILED,
    STOP_REPAIR_FAILED: _TWO_WRITES_FAILED,
    STOP_WORKER: (
        "The window's job was not claimed by a worker within 15 minutes, so nothing was "
        "written after that. Check that the Sutradhara worker is running."
    ),
}

# Failure classes (first match wins; see ``classify_failure``).
CLASS_CLAIM_LOST = "claim-lost"
CLASS_SHARE = "share"
CLASS_TORN_END = "torn-end"
CLASS_ROLLED = "rolled"
CLASS_TOO_LARGE = "too-large"
CLASS_BLANK = "blank"
CLASS_CLOSING = "closing"
CLASS_OTHER = "other"

_STOP_FOR_CLASS = {
    CLASS_TORN_END: STOP_TORN_END,
    CLASS_TOO_LARGE: STOP_TOO_LARGE,
    CLASS_BLANK: STOP_BLANK,
    CLASS_CLOSING: STOP_CLOSING,
}

# The daemon's own words (Remanence 0.2.0), matched as fragments.
_TOO_LARGE_FRAGMENTS = (
    "object too large for an empty tape:",
    "rejected the Object on a fresh tape",
)
_INSUFFICIENT_CAPACITY_FRAGMENT = "selected tape has insufficient capacity:"
_NO_ELIGIBLE_TAPES = re.compile(r"pool \S+ has no eligible tapes")
_NO_WRITABLE_FRAGMENT = "has no writable tapes ("
_MAINTENANCE_FRAGMENT = (
    "is sealed, seal-due or finalizing; maintenance must complete before Object admission"
)
# Any of these beside "has no writable tapes" means the pool has another fault,
# not a missing blank: the substring alone is not enough.
_OTHER_FAULT_FRAGMENTS = (
    "ContradictedTapeAdmission",
    "tape is missing write geometry",
    "does not match pool configured block size",
    "parity tape already has committed contents",
    "active tape-I/O fence",
)
_NOT_READY_FRAGMENT = "tape is not ready for writing: state="
_NOT_READY_SEALED = '"sealed"'
# A write-open whose proof of the tape's end failed on a READ, in the daemon's
# two wordings: the failed READ's own error, and the evidence clause of a
# refusal that names the probe's READ (opcode 0x08) with a medium error (sense
# key 03) or with no answer (no sense, host status 0x0003). Either is a torn
# end, with or without our backend's mark. The words such a refusal opens with
# are not tested: any reset says them.
_TORN_SUFFIX_FRAGMENT = "append suffix at LBA "
_TORN_PROBE_READ = re.compile(
    r"; admission evidence: phase=probe; kind=io; step_target_lba=[^;]*; opcode=0x08; "
    r"sense=(?:03/|unavailable; sense_timing=unavailable; host_status=0x0003;)"
)
# Our backend puts this word on every refusal it passes on from the daemon, so
# a drive's input/output error is never read as the share's.
_DAEMON_WORD = "Remanence "

_KIND_CLAIM_LOST = "BundleClaimLost"
_KIND_SHARE = "ShareTransientError"
_KIND_SEALED_WITHOUT_COPY = "sealed-without-copy"
_KIND_UNVERIFIED = "unverified-copy"
_TEXT_UNVERIFIED = "sealed; the copy is not verified by read-back"
_TEXT_REPAIR_UNVERIFIED = "repair ended without a verified copy"

_LANE_FLUSH = "flush"
_LANE_REPAIR = "repair"
_UNCLAIMED_STATUSES = (JobStatus.PENDING.value, JobStatus.QUEUED.value)
_ENDED_STATUSES = (
    JobStatus.SUCCEEDED.value,
    JobStatus.FAILED.value,
    JobStatus.CANCELLED.value,
)


@dataclass(frozen=True)
class WindowConfig:
    """What one window is told at its start; nothing here is read again."""

    library_serial: str
    bay: int
    rate_bytes_per_s: float
    probe_paths: tuple[str, ...]
    probe_timeout_s: float
    timezone: ZoneInfo


@dataclass(frozen=True)
class WindowResult:
    """How a window ended: its stop reason and the line it appended to the log."""

    stop_reason: str
    stop_detail: str | None
    line: dict[str, Any]

    @property
    def exit_code(self) -> int:
        return 0 if self.stop_reason in QUIET_STOP_REASONS else 2


@runtime_checkable
class _BayReporter(Protocol):
    """A backend that can say whether one drive bay is free."""

    def bay_state(self, library_serial: str, bay: int) -> str: ...


@dataclass(frozen=True)
class _Stop:
    reason: str
    detail: str | None = None


@runtime_checkable
class _ReadinessReporter(Protocol):
    """A backend that can read a media-readiness operation's outcome."""

    def media_readiness_outcome(self, operation_id: str, *, timeout_s: float) -> str: ...


@dataclass(frozen=True)
class _EndedJob:
    """A followed job read at the poll that found it ended."""

    job_id: int
    kind: str
    status: str
    params: dict[str, Any]
    recon_target_key: str | None
    last_error: str | None
    observation: dict[str, Any] | None


@dataclass(frozen=True)
class _ShareStrike:
    """The latest batch-local share failure and its observed flush try count."""

    tries: int
    kind: str
    text: str
    said: str | None


@dataclass
class _Night:
    """What this window has done so far; it becomes the line."""

    selected: list[str] = field(default_factory=list)
    flushed: list[str] = field(default_factory=list)
    repaired: list[str] = field(default_factory=list)
    rolled: list[str] = field(default_factory=list)
    failed: list[dict[str, Any]] = field(default_factory=list)
    strikes: dict[str, _ShareStrike] = field(default_factory=dict)
    settling: dict[str, dt.datetime] = field(default_factory=dict)
    rollovers: dict[str, int] = field(default_factory=dict)
    released: set[str] = field(default_factory=set)
    share_waits: dict[str, int] = field(default_factory=dict)
    enqueue_errors: list[str] = field(default_factory=list)
    enqueue_refused: set[str] = field(default_factory=set)
    # Bundles an unrecognised failure took out of both lanes for this window.
    excluded: set[str] = field(default_factory=set)
    # Every bundle selected, tried or repaired: the pools ``last_tape`` reads.
    touched: set[str] = field(default_factory=set)
    # True after a counted unrecognised failure with no success since.
    failing: bool = False


def next_deadline(start: dt.datetime, wall_time: dt.time, zone: ZoneInfo) -> dt.datetime:
    """The next occurrence of ``wall_time`` in ``zone`` after ``start``, in UTC."""

    local = start.astimezone(zone)
    candidate = local.replace(hour=wall_time.hour, minute=wall_time.minute, second=0, microsecond=0)
    if candidate <= local:
        candidate += dt.timedelta(days=1)
    return candidate.astimezone(dt.UTC)


def classify_failure(kind: str, text: str, *, probe: Callable[[], bool]) -> str:
    """Sort one failed write into its class: by kind first, then the daemon's words.

    ``probe`` is the window's own share probe. It is run at most once, and only
    for a failure nothing else explains and the daemon did not word.
    """

    if kind == _KIND_CLAIM_LOST:
        return CLASS_CLAIM_LOST
    if kind == _KIND_SHARE:
        return CLASS_SHARE
    if (
        TORN_TAIL_MARK in text
        or _TORN_SUFFIX_FRAGMENT in text
        or _TORN_PROBE_READ.search(text) is not None
    ):
        return CLASS_TORN_END
    if is_rollover(text):
        return CLASS_ROLLED
    if any(fragment in text for fragment in _TOO_LARGE_FRAGMENTS):
        return CLASS_TOO_LARGE
    no_writable = _NO_WRITABLE_FRAGMENT in text
    other_fault = _names_another_fault(text)
    maintenance = _MAINTENANCE_FRAGMENT in text
    if (
        _INSUFFICIENT_CAPACITY_FRAGMENT in text
        or _NO_ELIGIBLE_TAPES.search(text) is not None
        or (no_writable and not other_fault and not maintenance)
    ):
        return CLASS_BLANK
    if no_writable and maintenance and not other_fault:
        return CLASS_CLOSING
    if (
        kind != _KIND_SEALED_WITHOUT_COPY
        and _DAEMON_WORD not in text
        and (is_transient_share_error(text) or not probe())
    ):
        return CLASS_SHARE
    return CLASS_OTHER


def _names_another_fault(text: str) -> bool:
    if any(fragment in text for fragment in _OTHER_FAULT_FRAGMENTS):
        return True
    start = text.find(_NOT_READY_FRAGMENT)
    while start != -1:
        start += len(_NOT_READY_FRAGMENT)
        if not text.startswith(_NOT_READY_SEALED, start):
            return True
        start = text.find(_NOT_READY_FRAGMENT, start)
    return False


def run_window(
    engine: Engine,
    *,
    until: dt.datetime,
    config: WindowConfig,
    log_path: Path,
    now: Callable[[], dt.datetime] | None = None,
    sleep: Callable[[float], None] = time.sleep,
    notice: Callable[[str], None] | None = None,
) -> WindowResult:
    """Run one window to its stop reason and append its line to the log.

    ``notice`` is told, once a window, of each backend row that could not be
    built; ``None`` says nothing.
    """

    until = _as_utc(until)
    window = _Window(engine, until, config, now or _utcnow, sleep, notice)
    started = window.now()
    stop = window.run()
    ended = window.now()
    night = window.night
    failed = list(night.failed)
    for bundle_id, strike in night.strikes.items():
        if bundle_id in night.excluded:
            continue
        entry: dict[str, Any] = {
            "id": bundle_id,
            "lane": _LANE_FLUSH,
            "kind": strike.kind,
            "text": strike.text[:_TEXT_LIMIT],
            "tries": strike.tries,
            "pending": True,
        }
        if strike.said is not None:
            entry["said"] = strike.said
        failed.append(entry)
    line: dict[str, Any] = {
        "date": started.astimezone(config.timezone).strftime("%Y-%m-%d"),
        "started_at": _iso(started),
        "ended_at": _iso(ended),
        "until": _iso(until),
        "stop_reason": stop.reason,
        "stop_detail": None if stop.detail is None else stop.detail[:_TEXT_LIMIT],
        "selected": list(night.selected),
        "flushed": list(night.flushed),
        "repaired": list(night.repaired),
        "rolled": list(night.rolled),
        "blocked_repairs": window.blocked_repairs(),
        "failed": failed,
        "enqueue_errors": list(night.enqueue_errors),
        "last_tape": window.last_tape(),
    }
    if night.share_waits:
        line["share_waits"] = dict(night.share_waits)
    if night.enqueue_refused:
        line["enqueue_refused"] = sorted(night.enqueue_refused)
    _append_line(log_path, line)
    return WindowResult(stop_reason=stop.reason, stop_detail=line["stop_detail"], line=line)


class _Window:
    """One window's loop. Every catalogue step is its own short transaction."""

    def __init__(
        self,
        engine: Engine,
        until: dt.datetime,
        config: WindowConfig,
        now: Callable[[], dt.datetime],
        sleep: Callable[[float], None],
        notice: Callable[[str], None] | None = None,
    ) -> None:
        self.engine = engine
        self.until = until
        self.config = config
        self._now = now
        self._sleep = sleep
        self._notice = notice
        # Backend rows already named as unbuildable in this window.
        self._unbuildable: set[int] = set()
        self.night = _Night()

    def now(self) -> dt.datetime:
        return _as_utc(self._now())

    def run(self) -> _Stop:
        while True:
            stop = self._cycle()
            if stop is not None:
                return stop

    # --- one cycle -------------------------------------------------------

    def _cycle(self) -> _Stop | None:
        if self._past_deadline():
            return _Stop(STOP_DEADLINE)
        # 1. The share. A false answer is a share fault for this cycle only.
        if not self._probe():
            self._share_wait("probe")
            return None
        # 2. The enqueue pass, in a session of its own (it commits and rolls back).
        try:
            with session_scope(self.engine) as session:
                enqueue_held_deliveries(session)
        except Exception as exc:
            if isinstance(exc, ArchiveEnqueueError):
                # Refusal text includes delivery names that can look like OS
                # errors. Only a linked share fault counts as one.
                transient = any(
                    is_transient_share_error(link)
                    for link in (exc.__cause__, exc.__context__)
                    if link is not None
                )
                if not transient:
                    self.night.enqueue_refused.update(exc.refused_ids)
            else:
                transient = is_transient_share_error(exc)
            if transient:
                self._share_wait("enqueue")
                return None
            # A delivery that cannot be enqueued must not stop batches that are
            # already due from being written.
            text = str(exc) or type(exc).__name__
            if text not in self.night.enqueue_errors:
                self.night.enqueue_errors.append(text)
        # 3. A write job that is already live is this cycle's write attempt. It
        #    is ours and already holds the drive, so it is followed at once: no
        #    bay check could hold it back.
        live = self._live_write_job()
        if live is not None:
            job_id, kind = live
            lane = _LANE_REPAIR if kind == REPAIR_KIND else _LANE_FLUSH
            return self._follow_and_judge(job_id, lane, expected=None)
        # 4. The bay, asked before any new work is chosen; then a repair that
        #    is due goes before any new flush.
        stop = self._wait_for_idle_bay()
        if stop is not None:
            return stop
        # The deadline, before a new repair is chosen: the bay's answer may
        # itself have taken the time past it.
        if self._past_deadline():
            return _Stop(STOP_DEADLINE)
        repair_job = self._due_repair()
        if repair_job is not None:
            return self._follow_and_judge(repair_job, _LANE_REPAIR, expected=None)
        # 5. Else one flush; the deadline again first, so that a night that ran
        #    out in the repair step's catalogue work ends as `deadline`.
        if self._past_deadline():
            return _Stop(STOP_DEADLINE)
        chosen = self._submit_flush()
        if isinstance(chosen, _Stop):
            return chosen
        if chosen is None:
            self._wait(IDLE_WAIT_SECONDS)
            return None
        job_id, expected = chosen
        return self._follow_and_judge(job_id, _LANE_FLUSH, expected=expected)

    def _past_deadline(self) -> bool:
        return self.now() >= self.until

    def _wait(self, seconds: float) -> None:
        """Wait, never past the deadline."""
        remaining = (self.until - self.now()).total_seconds()
        if remaining > 0:
            self._sleep(min(float(seconds), remaining))

    def _probe(self) -> bool:
        return probe_share(self.config.probe_paths, timeout_s=self.config.probe_timeout_s)

    def _share_wait(self, cause: str) -> None:
        """Count entry into a share wait, even when the deadline clips it to zero."""
        self.night.share_waits[cause] = self.night.share_waits.get(cause, 0) + 1
        self._wait(SHARE_WAIT_SECONDS)

    # --- step 3: the bay -------------------------------------------------

    def _bay_state(self) -> str:
        backends: list[Any] = []
        with Session(self.engine) as session:
            for row in session.scalars(select(Backend).order_by(Backend.id)):
                try:
                    backends.append(factory.backend_from_row(row))
                except Exception as exc:
                    # A row that cannot be built gives no answer, exactly as a
                    # backend without the method gives none.
                    self._name_unbuildable(row, exc)
        answers = {
            backend.bay_state(self.config.library_serial, self.config.bay)
            for backend in backends
            if isinstance(backend, _BayReporter)
        }
        if "busy" in answers:
            return "busy"
        if "idle" in answers:
            return "idle"
        return "unknown"

    def _name_unbuildable(self, row: Backend, exc: Exception) -> None:
        """Say once a window that a backend row could not be built."""
        if row.id in self._unbuildable:
            return
        self._unbuildable.add(row.id)
        if self._notice is None:
            return
        lines = str(exc).splitlines()
        first_line = lines[0] if lines and lines[0] else type(exc).__name__
        kind = getattr(row.kind, "value", row.kind)
        self._notice(f"backend {row.id} ({kind}) could not be built: {first_line}")

    def _wait_for_idle_bay(self) -> _Stop | None:
        busy_since: dt.datetime | None = None
        while True:
            # The deadline, before the bay is asked: neither `idle` nor an
            # unreadable bay found at or after it is acted on.
            if self._past_deadline():
                return _Stop(STOP_DEADLINE)
            state = self._bay_state()
            if state == "idle":
                return None
            if state != "busy":
                return _Stop(STOP_BAY_UNKNOWN)
            moment = self.now()
            if moment >= self.until:
                return _Stop(STOP_DEADLINE)
            if busy_since is None:
                busy_since = moment
            if (moment - busy_since).total_seconds() >= BAY_BUSY_LIMIT_SECONDS:
                return _Stop(STOP_BAY_BUSY)
            self._wait(BAY_POLL_SECONDS)

    # --- step 4: repair first --------------------------------------------

    def _live_write_job(self) -> tuple[int, str] | None:
        """A repair or the window's own sweep left live: two writes never contend."""
        with Session(self.engine) as session:
            repair = session.scalars(
                select(Job.id)
                .where(Job.kind == REPAIR_KIND, Job.status.in_(LIVE_JOB_STATUS_VALUES))
                .order_by(Job.id)
                .limit(1)
            ).first()
            if repair is not None:
                return repair, REPAIR_KIND
            sweep = session.execute(
                select(Job.id, Job.kind)
                .where(Job.dedupe_key == SWEEP_DEDUPE_KEY, Job.status.in_(LIVE_JOB_STATUS_VALUES))
                .order_by(Job.id)
                .limit(1)
            ).first()
            if sweep is not None:
                return int(sweep[0]), str(sweep[1])
        return None

    def _due_repair(self) -> int | None:
        """Refresh every sealed bundle's condition, then submit one due repair."""
        domain = bundle_copy.DOMAIN
        with session_scope(self.engine) as session:
            sealed = session.scalar(
                select(func.count()).select_from(Bundle).where(Bundle.status == "sealed")
            )
            # Paged by raw sealed rows: a page may yield no observation at all.
            for offset in range(0, int(sealed or 0), _DISCOVER_BATCH):
                spine.discover(session, domain, batch=_DISCOVER_BATCH, cursor=offset)
            excluded = sorted(self.night.excluded)
            for _ in range(_PROCESS_CALL_LIMIT):
                worked = spine.process_targets(
                    session, domain, limit=1, now=self.now(), exclude=excluded
                )
                if not worked:
                    return None
                if worked[0].job_id is not None:
                    return worked[0].job_id
                # That condition needed no job and has left the worklist; the
                # next call takes the next one.
        return None

    # --- step 5: one flush -----------------------------------------------

    def _submit_flush(self) -> tuple[int, str] | _Stop | None:
        excluded = sorted(self.night.excluded)
        with session_scope(self.engine) as session:
            due = due_selection(session, 1, exclude=excluded)
            if not due:
                return None
            bundle = session.get(Bundle, due[0])
            total_bytes = 0 if bundle is None else int(bundle.total_bytes)
            seconds_left = (self.until - self.now()).total_seconds()
            if total_bytes / self.config.rate_bytes_per_s > seconds_left:
                return _Stop(STOP_INSUFFICIENT_TIME)
            # No resource pool is requested: the one-drive rule is the window's.
            job = submit(
                session,
                SWEEP_KIND,
                {"max_flushes": 1, "exclude": excluded},
                priority=SWEEP_PRIORITY,
                dedupe_key=SWEEP_DEDUPE_KEY,
            )
            job_id = job.id
        self._note_selected(due[0])
        return job_id, due[0]

    def _note_selected(self, bundle_id: str) -> None:
        if bundle_id not in self.night.selected:
            self.night.selected.append(bundle_id)
        self.night.touched.add(bundle_id)

    # --- step 6: follow and judge ----------------------------------------

    def _follow_and_judge(self, job_id: int, lane: str, *, expected: str | None) -> _Stop | None:
        followed = self._follow(job_id)
        if isinstance(followed, _Stop):
            return followed
        if lane == _LANE_REPAIR:
            return self._judge_repair(followed)
        return self._judge_flush(followed, expected)

    def _follow(self, job_id: int) -> _EndedJob | _Stop:
        """Poll the job until it ends, the deadline passes or no worker claims it."""
        unclaimed_mark = self.now()
        while True:
            with Session(self.engine) as session:
                job = session.get(Job, job_id)
                if job is None:
                    raise RuntimeError(f"job {job_id} followed by the window no longer exists")
                status = str(job.status.value if isinstance(job.status, JobStatus) else job.status)
                kind = job.kind
                running = None
                ended = None
                if status in _UNCLAIMED_STATUSES:
                    running = session.execute(
                        select(Job.id, Job.kind)
                        .where(Job.status == JobStatus.RUNNING.value)
                        .order_by(Job.id)
                        .limit(1)
                    ).first()
                elif status in _ENDED_STATUSES:
                    ended = _EndedJob(
                        job_id=job.id,
                        kind=kind,
                        status=status,
                        params=dict(job.params or {}),
                        recon_target_key=job.recon_target_key,
                        last_error=job.last_error,
                        observation=_last_selection(session, job.id),
                    )
            if ended is not None:
                # An ended job is judged even when the deadline has passed at
                # this poll: its batch is recorded, and a stop is heard of.
                return ended
            moment = self.now()
            if moment >= self.until:
                # Then the deadline, before the 900 s rule; the job is left to
                # the worker.
                if status not in _UNCLAIMED_STATUSES:
                    return _Stop(STOP_DEADLINE)
                detail = f"job {job_id} ({kind}) was still {status} at the deadline"
                if running is not None:
                    detail += f"; job {running[0]} ({running[1]}) was running"
                return _Stop(STOP_DEADLINE, detail)
            if status in _UNCLAIMED_STATUSES and running is None:
                # The job row has no heartbeat, so only a worker with nothing
                # running reads as one that is not claiming.
                if (moment - unclaimed_mark).total_seconds() >= UNCLAIMED_LIMIT_SECONDS:
                    return _Stop(
                        STOP_WORKER,
                        f"job {job_id} ({kind}) was still {status} "
                        f"after {UNCLAIMED_LIMIT_SECONDS} s",
                    )
            else:
                unclaimed_mark = moment
            self._wait(JOB_POLL_SECONDS)

    def _judge_flush(self, job: _EndedJob, expected: str | None) -> _Stop | None:
        observation = job.observation
        if observation is None or job.status != JobStatus.SUCCEEDED.value:
            # A succeeded job alone proves nothing, and a failed one says only this.
            return self._other(expected or "", _LANE_FLUSH, job.status, job.last_error or "")
        selected = [str(item) for item in observation.get("selected") or []]
        if not selected:
            # Nothing was due when the sweep looked: wait as when nothing is due.
            self._wait(IDLE_WAIT_SECONDS)
            return None
        flushed = {str(item) for item in observation.get("flushed") or []}
        failures = {
            str(entry.get("id")): entry
            for entry in observation.get("failures") or []
            if isinstance(entry, dict)
        }
        for bundle_id in selected:
            self._note_selected(bundle_id)
            if bundle_id in flushed:
                if self._verified(bundle_id):
                    self.night.flushed.append(bundle_id)
                    self.night.strikes.pop(bundle_id, None)
                    self.night.settling.pop(bundle_id, None)
                    self.night.rollovers.pop(bundle_id, None)
                    self.night.failing = False
                    continue
                stop = self._other(bundle_id, _LANE_FLUSH, _KIND_UNVERIFIED, _TEXT_UNVERIFIED)
            else:
                entry = failures.get(bundle_id, {})
                stop = self._classified(
                    bundle_id,
                    _LANE_FLUSH,
                    str(entry.get("kind") or job.status),
                    str(entry.get("reason") or ""),
                    share_unwell=entry.get("share_unwell") is True,
                )
            if stop is not None:
                return stop
        return None

    def _judge_repair(self, job: _EndedJob) -> _Stop | None:
        bundle_id = job.params.get("bundle_id")
        if not isinstance(bundle_id, str) or not bundle_id:
            bundle_id = job.recon_target_key or ""
        if bundle_id:
            self.night.touched.add(bundle_id)
        if job.status == JobStatus.SUCCEEDED.value and self._verified(bundle_id):
            self.night.repaired.append(bundle_id)
            self.night.strikes.pop(bundle_id, None)
            self.night.settling.pop(bundle_id, None)
            self.night.rollovers.pop(bundle_id, None)
            self.night.failing = False
            return None
        reason, message = self._condition_text(bundle_id)
        text = job.last_error or message or _TEXT_REPAIR_UNVERIFIED
        return self._classified(bundle_id, _LANE_REPAIR, reason or job.status, text, job=job)

    def _classified(
        self,
        bundle_id: str,
        lane: str,
        kind: str,
        text: str,
        *,
        share_unwell: bool = False,
        job: _EndedJob | None = None,
    ) -> _Stop | None:
        settling_text = self._settling(bundle_id, lane, kind, text, job)
        if settling_text is not None:
            return self._wait_settling(bundle_id, lane, kind, settling_text)
        failure_class = classify_failure(kind, text, probe=self._probe)
        if failure_class == CLASS_CLAIM_LOST:
            return None
        if failure_class == CLASS_SHARE:
            if (
                lane == _LANE_FLUSH
                and bundle_id
                and not share_unwell
                and bundle_id not in self.night.excluded
            ):
                previous = self.night.strikes.get(bundle_id)
                strike = _ShareStrike(
                    tries=1 if previous is None else previous.tries + 1,
                    kind=kind,
                    text=text,
                    said=operator_words(text),
                )
                self.night.strikes[bundle_id] = strike
                if strike.tries >= SHARE_STRIKE_LIMIT:
                    return self._other(bundle_id, lane, kind, text, tries=SHARE_STRIKE_LIMIT)
            self._share_wait(lane)
            return None
        if failure_class == CLASS_ROLLED:
            if not bundle_id:
                return None
            if bundle_id not in self.night.rolled:
                self.night.rolled.append(bundle_id)
            # Flush and repair share one limit for this window. A roll never
            # spends a durable repair attempt.
            rolls = self.night.rollovers.get(bundle_id, 0) + 1
            self.night.rollovers[bundle_id] = rolls
            if rolls >= ROLLOVER_LIMIT:
                return self._other(bundle_id, lane, kind, text, tries=ROLLOVER_LIMIT)
            return None
        if failure_class in _STOP_FOR_CLASS:
            return _Stop(_STOP_FOR_CLASS[failure_class], text)
        return self._other(bundle_id, lane, kind, text)

    def _settling(
        self, bundle_id: str, lane: str, kind: str, text: str, job: _EndedJob | None
    ) -> str | None:
        """Return the winning refusal's text only when this lane proves settling."""
        if lane == _LANE_REPAIR:
            if job is None or job.status != JobStatus.FAILED.value:
                return None
            with Session(self.engine) as session:
                row = session.execute(
                    select(ReconciliationCondition.message)
                    .join(JobAttempt, JobAttempt.id == ReconciliationCondition.last_attempt_id)
                    .where(
                        ReconciliationCondition.domain == bundle_copy.DOMAIN,
                        ReconciliationCondition.target_key == bundle_id,
                        ReconciliationCondition.condition == CONDITION_BACKOFF,
                        ReconciliationCondition.reason == REASON_MEDIA_SETTLING,
                        JobAttempt.job_id == job.job_id,
                    )
                ).first()
            return None if row is None else (row[0] or "")
        if kind in (_KIND_CLAIM_LOST, _KIND_SHARE):
            return None
        if kind == _KIND_SEALED_WITHOUT_COPY:
            return (
                text if text.startswith(f"sealed with no copy: {REASON_MEDIA_SETTLING}: ") else None
            )
        return text if is_settling(text) else None

    def _wait_settling(self, bundle_id: str, lane: str, kind: str, text: str) -> _Stop | None:
        """Watch in place, sharing one cutoff across both lanes and all backends."""
        first = self.night.settling.setdefault(bundle_id, self.now())
        cutoff = min(self.until, first + dt.timedelta(seconds=SETTLE_LIMIT_SECONDS))

        def at_cutoff() -> _Stop | None:
            # The deadline wins a tie and leaves the batch pending.
            if cutoff == self.until:
                return _Stop(STOP_DEADLINE)
            return self._other(bundle_id, lane, kind, text)

        def wait_once() -> None:
            remaining = (cutoff - self.now()).total_seconds()
            if remaining > 0:
                self._wait(min(BAY_POLL_SECONDS, remaining))

        if self.now() >= cutoff:
            return at_cutoff()
        operation_id = settling_operation_id(text)
        if operation_id is None:
            wait_once()
            return at_cutoff() if self.now() >= cutoff else None

        nonanswers = 0
        while True:
            if self.now() >= cutoff:
                return at_cutoff()
            answer = self._readiness_round(operation_id, cutoff)
            if self.now() >= cutoff:
                return at_cutoff()
            if answer == "failed":
                return self._other(bundle_id, lane, kind, text)
            if answer == "ready":
                return None
            nonanswers += 1
            if nonanswers >= 2 and operation_id not in self.night.released:
                self.night.released.add(operation_id)
                return None
            wait_once()
            if self.now() >= cutoff:
                return at_cutoff()

    def _readiness_round(self, operation_id: str, cutoff: dt.datetime) -> str:
        """Ask every reporter with the remaining budget; a failed watch wins."""
        backends: list[Any] = []
        with Session(self.engine) as session:
            for row in session.scalars(select(Backend).order_by(Backend.id)):
                try:
                    backends.append(factory.backend_from_row(row))
                except Exception as exc:
                    self._name_unbuildable(row, exc)
        answers: set[str] = set()
        for backend in backends:
            if not isinstance(backend, _ReadinessReporter):
                continue
            remaining = (cutoff - self.now()).total_seconds()
            if remaining <= 0:
                break
            answers.add(backend.media_readiness_outcome(operation_id, timeout_s=remaining))
            if self.now() >= cutoff:
                break
        for answer in ("failed", "ready", "not-found"):
            if answer in answers:
                return answer
        return "unanswered"

    def _other(
        self, bundle_id: str, lane: str, kind: str, text: str, tries: int | None = None
    ) -> _Stop | None:
        """Record a set-aside failure; two in a row on two bundles end the window."""
        seen = bool(bundle_id) and any(entry["id"] == bundle_id for entry in self.night.failed)
        said = operator_words(text)
        entry: dict[str, Any] = {
            "id": bundle_id,
            "lane": lane,
            "kind": kind,
            "text": text[:_TEXT_LIMIT],
        }
        if said is not None:
            entry["said"] = said
        if tries is not None:
            entry["tries"] = tries
        self.night.failed.append(entry)
        self.night.strikes.pop(bundle_id, None)
        self.night.settling.pop(bundle_id, None)
        self.night.rollovers.pop(bundle_id, None)
        if seen:
            # A further failure of a bundle already skipped is recorded, not counted.
            return None
        if bundle_id:
            self.night.excluded.add(bundle_id)
        if self.night.failing:
            reason = STOP_FLUSH_FAILED if lane == _LANE_FLUSH else STOP_REPAIR_FAILED
            return _Stop(reason, said if said is not None else text)
        self.night.failing = True
        return None

    # --- catalogue reads --------------------------------------------------

    def _verified(self, bundle_id: str) -> bool:
        """On tape and read back: the one answer for a flush and for a repair."""
        if not bundle_id:
            return False
        with Session(self.engine) as session:
            if session.get(Bundle, bundle_id) is None:
                return False
            status = bundle_replication_status(session, bundle_id)
            return bool(status["want"]) and bool(status["complete"])

    def _condition_text(self, bundle_id: str) -> tuple[str | None, str | None]:
        if not bundle_id:
            return None, None
        with Session(self.engine) as session:
            row = session.execute(
                select(ReconciliationCondition.reason, ReconciliationCondition.message).where(
                    ReconciliationCondition.domain == bundle_copy.DOMAIN,
                    ReconciliationCondition.target_key == bundle_id,
                )
            ).first()
        return (None, None) if row is None else (row[0], row[1])

    def blocked_repairs(self) -> list[str]:
        """Blocked repairs are listed; the window never reopens one."""
        with Session(self.engine) as session:
            return list(
                session.scalars(
                    select(ReconciliationCondition.target_key)
                    .where(
                        ReconciliationCondition.domain == bundle_copy.DOMAIN,
                        ReconciliationCondition.condition == CONDITION_BLOCKED,
                    )
                    .order_by(ReconciliationCondition.target_key)
                )
            )

    def last_tape(self) -> str | None:
        """The catalogue's answer to "which tape was in use": the refusal names none."""
        if not self.night.touched:
            return None
        with Session(self.engine) as session:
            pools = (
                select(BundleCopyWriteAttempt.pool_id)
                .where(BundleCopyWriteAttempt.bundle_id.in_(sorted(self.night.touched)))
                .distinct()
            )
            locators = session.scalars(
                select(Copy.native_locator)
                .where(Copy.deleted_at.is_(None), Copy.pool_id.in_(pools))
                .order_by(Copy.first_observed_at.desc(), Copy.id.desc())
            )
            for locator in locators:
                tape = (locator or {}).get("tape_uuid")
                if tape:
                    return str(tape)
        return None


def _last_selection(session: Session, job_id: int) -> dict[str, Any] | None:
    """The last observation of the job's newest attempt that names a selection."""
    attempt = session.scalars(
        select(JobAttempt)
        .where(JobAttempt.job_id == job_id)
        .order_by(JobAttempt.id.desc())
        .limit(1)
    ).first()
    if attempt is None:
        return None
    observations = (attempt.detail or {}).get("observations") or []
    for observation in reversed(observations):
        if isinstance(observation, dict) and "selected" in observation:
            return dict(observation)
    return None


def _append_line(log_path: Path, line: dict[str, Any]) -> None:
    """Append one line and fsync it; the log is created if absent, never rewritten."""
    log_path.parent.mkdir(parents=True, exist_ok=True)
    with log_path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(line, sort_keys=True) + "\n")
        handle.flush()
        os.fsync(handle.fileno())


def _as_utc(value: dt.datetime) -> dt.datetime:
    return value.replace(tzinfo=dt.UTC) if value.tzinfo is None else value.astimezone(dt.UTC)


def _iso(value: dt.datetime) -> str:
    return _as_utc(value).isoformat()


def _utcnow() -> dt.datetime:
    return dt.datetime.now(dt.UTC)

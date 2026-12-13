"""The morning report behind ``sutra archive window report``.

``render_report`` turns the window log and the catalogue into one page of text
for the person who looks after the tape library: what last night's window did,
what (if anything) they must do, and what is still waiting. It only reads. It
is given a read-only session, writes nothing anywhere, and a section whose
source fails says ``unavailable: <error class>`` while the rest is printed; a
Remanence daemon that cannot be asked never fails the report.

The site kit copies this output into a pack through a filter that drops lines
holding certain words (the fixed text here uses none of them) and blanks long
unbroken identifiers. So the fixed text prints no file-system path, and beside
every long identifier it prints a handle that survives: a tape's barcode, a
delivery's label, a batch's short id. A failure's reason is printed as the failing
code worded it, and can name a file-system path, usually a share file a tool could
not read.

The period runs from the end of the last-but-one window in the log to now, or
from the beginning while the log has fewer than two lines: nothing is stored
to remember when a report was last made. Times are printed in the site's zone.
"""

from __future__ import annotations

import datetime as dt
import json
import logging
import math
import os
import re
from collections import Counter
from collections.abc import Callable, Iterable, Iterator, Mapping
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path
from typing import Any, BinaryIO, Protocol, runtime_checkable
from zoneinfo import ZoneInfo

from sqlalchemy import and_, func, select
from sqlalchemy.orm import Session, lazyload

from sutradhara.api.store import DEVICE_RECEIVE_ENDPOINT, IdempotencyRecord
from sutradhara.archive_window import (
    OPERATOR_SENTENCES,
    QUIET_STOP_REASONS,
    REPAIR_KIND,
    STOP_DEADLINE,
    SWEEP_DEDUPE_KEY,
)
from sutradhara.backend import factory
from sutradhara.catalog.facts import preview_fact
from sutradhara.catalog.models import (
    Backend,
    Bundle,
    BundleMember,
    Copy,
    IngestItem,
    Intake,
    LogicalAsset,
    RetentionEvent,
)
from sutradhara.catalog.types import (
    AssetValidity,
    CopyHealth,
    IntakeStatus,
    RetentionState,
)
from sutradhara.durability import bundle_replication_status
from sutradhara.jobs.config import derivation_cache_root
from sutradhara.jobs.models import LIVE_JOB_STATUS_VALUES, Job, ReconciliationCondition
from sutradhara.jobs.reconcilers import profiles
from sutradhara.jobs.reconcilers.conditions import CONDITION_BLOCKED, CONDITION_SATISFIED
from sutradhara.jobs.reconcilers.derivation import DOMAIN as DERIVATION_DOMAIN
from sutradhara.jobs.reconcilers.derivation import derivation_entries_for_intake, make_target_key
from sutradhara.occurrence import occurrence_coverage
from sutradhara.rem_archive_cli import visible_escapes
from sutradhara.retention import HANDOVER_WAITS, handover_file_number_words, retention_status

LOG = logging.getLogger(__name__)
_PREVIEW_FACT = "preview-v1"
_BUNDLE_COPY_DOMAIN = "bundle_copy"
_SHORT = 12
_NIGHTS = 7
_BARCODE_UNAVAILABLE = "barcode unavailable"
_UNFINISHED_RECEIVES = ("aborted", "failed", "quarantined")
_IN_CHUNK = 500
_WAIT_CAUSES = ("probe", "enqueue", "flush", "repair")


@runtime_checkable
class _TapeFactsReader(Protocol):
    """A backend that can read one tape's catalogue facts from its daemon."""

    def get_tape_facts(self, tape_uuid: bytes) -> Any: ...


@dataclass(frozen=True)
class _FailedEntry:
    """One recorded attempt, with malformed fields replaced independently."""

    id: str
    lane: str
    kind: str
    reason: str
    tries: int | None
    pending: bool


@dataclass(frozen=True)
class _WindowLine:
    """One valid line of the window log."""

    date: str
    started_at: dt.datetime
    ended_at: dt.datetime
    until: dt.datetime | None
    stop_reason: str
    stop_detail: str | None
    flushed: tuple[str, ...]
    repaired: tuple[str, ...]
    rolled: tuple[str, ...]
    failed: int
    failed_entries: tuple[_FailedEntry, ...]
    share_waits: tuple[tuple[str, int], ...]
    enqueue_refused: frozenset[str]
    last_tape: str | None


def _reverse_lines(log: BinaryIO) -> Iterator[bytes]:
    """Read from a snapshot of the end, joining split records before decoding."""
    offset = log.seek(0, os.SEEK_END)
    fragments: list[bytes] = []
    while offset:
        size = min(offset, 65536)
        offset -= size
        log.seek(offset)
        lines = log.read(size).split(b"\n")
        if len(lines) > 1:
            fragments.append(lines.pop())
            yield b"".join(reversed(fragments))
            fragments.clear()
            yield from reversed(lines[1:])
        fragments.append(lines[0])
    if fragments:
        yield b"".join(reversed(fragments))


def latest_window_line(
    log_path: Path, *, diagnostics: dict[str, str] | None = None
) -> _WindowLine | None:
    """Return the last valid record. Diagnostics describe the newest nonblank one."""
    status = "not_reported"
    try:
        with log_path.open("rb") as log:
            for raw in _reverse_lines(log):
                if not raw.strip():
                    continue
                try:
                    line = _parse_record(raw.decode("utf-8", errors="replace"))
                except (OverflowError, RecursionError):
                    # Only the tail reader can fall back to an earlier window.
                    line = None
                if status == "not_reported":
                    status = "valid" if line is not None else "torn"
                if line is not None:
                    return line
    except OSError as exc:
        status = "missing" if isinstance(exc, FileNotFoundError) else "unreadable"
        LOG.debug("Window log unavailable", exc_info=True)
    finally:
        if diagnostics is not None:
            diagnostics["status"] = status
    return None


def render_report(
    session: Session,
    log_path: Path,
    *,
    zone: ZoneInfo,
    now: dt.datetime | None = None,
) -> str:
    """Render the whole morning report as text; read only."""

    return _Report(session, log_path, zone, _as_utc(now or dt.datetime.now(dt.UTC))).render()


class _Report:
    def __init__(self, session: Session, log_path: Path, zone: ZoneInfo, now: dt.datetime) -> None:
        self.session = session
        self.log_path = log_path
        self.zone = zone
        self.now = now
        self.start: dt.datetime | None = None
        self.tapes = _Tapes(session)
        self._window_log: tuple[list[_WindowLine], int] | Exception
        try:
            self._window_log = self._log()
        except Exception as exc:
            self._window_log = exc

    def render(self) -> str:
        out = ["Sutradhara morning report", ""]
        try:
            # The period: from the end of the last-but-one window, so that the
            # newest window's night is inside it.
            lines, _unreadable = self._log_snapshot()
            self.start = lines[-2].ended_at if len(lines) >= 2 else None
        except Exception:
            self.start = None  # section 1 says why the log could not be read
        sections: list[tuple[str, Callable[[], list[str]]]] = [
            ("1. Period and windows", self._windows),
            ("2. What to do", self._what_to_do),
            ("3. Batches", self._batches),
            ("4. Hand-over", self._handover),
            ("5. Deliveries held", self._held),
            ("6. Previews", self._previews),
            ("7. Integrity", self._integrity),
            ("8. Untaped and the rate", self._untaped),
            ("9. Tape room", self._tape_room),
            ("10. Receives that ended without registering", self._receives),
        ]
        for title, build in sections:
            try:
                body = build()
            except Exception as exc:
                # One failed source never takes the rest of the report with it.
                self.session.rollback()
                body = [f"unavailable: {type(exc).__name__}"]
            out.append(title)
            out.extend(f"  {line}" for line in body)
            out.append("")
        return "\n".join(out).rstrip("\n")

    # --- the window log ---------------------------------------------------

    def _log_snapshot(self) -> tuple[list[_WindowLine], int]:
        """Give every section the same log read, including a failed read."""
        snapshot = self._window_log
        if isinstance(snapshot, Exception):
            raise snapshot
        return snapshot

    def _log(self) -> tuple[list[_WindowLine], int]:
        try:
            raw = self.log_path.read_text(encoding="utf-8", errors="replace")
        except FileNotFoundError:
            return [], 0
        lines: list[_WindowLine] = []
        unreadable = 0
        for text in raw.splitlines():
            if not text.strip():
                continue
            line = _parse_record(text)
            if line is None:
                unreadable += 1
            else:
                lines.append(line)
        return lines, unreadable

    def _dates(self) -> list[str]:
        """The seven local dates ending yesterday."""
        today = self.now.astimezone(self.zone).date()
        return [(today - dt.timedelta(days=back)).isoformat() for back in range(_NIGHTS, 0, -1)]

    def _local(self, value: dt.datetime) -> str:
        return _as_utc(value).astimezone(self.zone).strftime("%Y-%m-%d %H:%M %Z")

    def _in_period(self, column: Any) -> Any:
        bounds = [column.is_not(None), column <= self.now]
        if self.start is not None:
            bounds.append(column >= self.start)
        return and_(*bounds)

    # --- 1 ----------------------------------------------------------------

    def _windows(self) -> list[str]:
        lines, unreadable = self._log_snapshot()
        opening = "the beginning" if self.start is None else self._local(self.start)
        out = [f"period: {opening} to {self._local(self.now)}"]
        today = self.now.astimezone(self.zone).date().isoformat()
        dates = self._dates()
        if any(line.date == today for line in lines):
            dates.append(today)
        if lines and lines[-1].date not in dates:
            dates.append(lines[-1].date)
            dates.sort()
        for date in dates:
            night = [line for line in lines if line.date == date]
            if not night:
                out.append(f"no window finished on {date} (none started, or one was interrupted)")
            for line in night:
                out.append(
                    f"{date}: {self._local(line.started_at)} to {self._local(line.ended_at)}, "
                    f"{line.stop_reason}; flushed {len(line.flushed)}, "
                    f"repaired {len(line.repaired)}, failed {line.failed}, "
                    f"rolled {len(line.rolled)}"
                )
                if line.stop_reason == STOP_DEADLINE and line.stop_detail is not None:
                    out.append(f"  {_display(line.stop_detail)}")
                out.extend(_failure_lines(line))
                refused = len(line.enqueue_refused)
                if refused:
                    out.append(
                        "  1 delivery was refused during batching."
                        if refused == 1
                        else f"  {refused} deliveries were refused during batching."
                    )
        if unreadable:
            out.append(f"unreadable line count in the window log: {unreadable} (skipped)")
        return out

    # --- 2 ----------------------------------------------------------------

    def _what_to_do(self) -> list[str]:
        lines, _unreadable = self._log_snapshot()
        if not lines:
            return ["no window has finished yet"]
        newest = lines[-1]
        refused = len(newest.enqueue_refused)
        batching = []
        if refused:
            deliveries = "1 delivery" if refused == 1 else f"{refused} deliveries"
            batching.append(f"The last window refused {deliveries} during batching. See section 1.")
        if newest.stop_reason in QUIET_STOP_REASONS:
            if newest.failed > 0:
                if not newest.failed_entries:
                    return [
                        f"the last window recorded {newest.failed} failed attempts; "
                        "no batch details were recorded",
                        "A sealed batch that does not yet have all its copies is listed in "
                        "section 3. If the same batch is listed again tomorrow, send this "
                        "report to the maintainers.",
                        *batching,
                    ]
                batches = ", ".join(
                    _short(identifier) if identifier else "a job that named no batch"
                    for identifier in _failure_groups(newest.failed_entries)
                )
                return [
                    f"the last window recorded failed attempts on these batches: {batches}",
                    "Their recorded reasons are in section 1. A sealed batch that does not yet "
                    "have all its copies is listed in section 3. If the same batch is listed "
                    "again tomorrow, send this report to the maintainers.",
                    *batching,
                ]
            return batching or [f"nothing: the last window ended on {newest.stop_reason}"]
        out = [
            f"the last window stopped: {newest.stop_reason}",
            OPERATOR_SENTENCES.get(newest.stop_reason, "This stop reason has no instruction."),
        ]
        if newest.stop_detail is not None:
            out.append(_display(newest.stop_detail))
        if newest.last_tape:
            out.append(
                f"tape last written: {self.tapes.barcode(newest.last_tape)} ({newest.last_tape})"
            )
        out.extend(batching)
        return out

    # --- 3 ----------------------------------------------------------------

    def _batches(self) -> list[str]:
        session = self.session
        count, total = session.execute(
            select(func.count(), func.coalesce(func.sum(Bundle.total_bytes), 0)).where(
                Bundle.status == "sealed", self._in_period(Bundle.sealed_at)
            )
        ).one()
        out = [f"sealed in the period: {count} batch(es), {_size(int(total))}"]
        conditions = {
            row.target_key: row
            for row in session.scalars(
                select(ReconciliationCondition).where(
                    ReconciliationCondition.domain == _BUNDLE_COPY_DOMAIN
                )
            )
        }
        unverified: list[str] = []
        for bundle_id in session.scalars(
            select(Bundle.id).where(Bundle.status == "sealed").order_by(Bundle.sealed_at, Bundle.id)
        ):
            status = bundle_replication_status(session, bundle_id)
            if not (status["want"] and status["complete"]):
                unverified.append(bundle_id)
        out.append(f"sealed without a verified copy now: {len(unverified)}")
        for bundle_id in unverified:
            row = conditions.get(bundle_id)
            if row is None:
                out.append(f"  {_short(bundle_id)}: no repair condition recorded")
                continue
            out.append(f"  {_short(bundle_id)}: {row.condition}, attempts {row.attempt_count}")
            # On its own line: a message the pack's filter drops must not take
            # the batch's line with it.
            out.append(
                f"    {_display(row.reason or 'no reason')}: "
                f"{_display(row.message or 'no message')}"
            )
            if row.condition == CONDITION_BLOCKED:
                out.append(
                    "    after the cause is fixed: sutra reconcile bundle_copy --reopen-blocked"
                )
        live = list(
            session.scalars(
                select(Job)
                .where(
                    Job.status.in_(LIVE_JOB_STATUS_VALUES),
                    (Job.kind == REPAIR_KIND) | (Job.dedupe_key == SWEEP_DEDUPE_KEY),
                )
                .order_by(Job.id)
            )
        )
        out.append(f"write jobs live now: {len(live)}")
        out.extend(
            f"  {job.kind} job {job.id}: {_value(job.status)}, created "
            f"{self._local(job.created_at)}"
            for job in live
        )
        finished = Counter(
            _value(status)
            for status in session.scalars(
                select(Job.status).where(Job.kind == REPAIR_KIND, self._in_period(Job.finished_at))
            )
        )
        outcome = ", ".join(f"{name} {finished[name]}" for name in sorted(finished)) or "none"
        out.append(f"repair jobs finished in the period: {outcome}")
        return out

    # --- 4 ----------------------------------------------------------------

    def _handover(self) -> list[str]:
        session = self.session
        events = list(
            session.scalars(
                select(RetentionEvent)
                .where(
                    RetentionEvent.action == "staging_handed_over",
                    self._in_period(RetentionEvent.at),
                )
                .order_by(RetentionEvent.at, RetentionEvent.event_id)
            )
        )
        outcomes = Counter(
            str((event.detail or {}).get("outcome") or "handed_over") for event in events
        )
        summary = ", ".join(f"{name} {outcomes[name]}" for name in sorted(outcomes)) or "none"
        out = [f"handed over in the period: {summary}"]
        previews_on = _previews_registered()
        for event in events:
            intake = session.get(Intake, event.intake_id) if event.intake_id else None
            outcome = str((event.detail or {}).get("outcome") or "handed_over")
            text = f"  {_delivery(event.intake_id, intake)}: {outcome}"
            if previews_on and intake is not None and self._lacks_a_preview(intake):
                text += "; handed over without every preview"
            out.append(text)
        unresolved = list(
            session.scalars(
                select(Intake)
                .where(Intake.retention_state == RetentionState.HANDOVER_UNRESOLVED)
                .order_by(Intake.intake_id)
            )
        )
        out.append(f"hand-over unresolved: {len(unresolved)}")
        out.extend(f"  {_delivery(intake.intake_id, intake)}" for intake in unresolved)
        refused = [
            event
            for event in session.scalars(
                select(RetentionEvent)
                .where(
                    RetentionEvent.action == "batch_refused",
                    self._in_period(RetentionEvent.at),
                )
                .order_by(RetentionEvent.at, RetentionEvent.event_id)
            )
            if (event.detail or {}).get("action") == "handover"
        ]
        out.append(f"hand-over batches refused in the period: {len(refused)}")
        out.extend(
            f"  {self._local(event.at)}: to proceed run: sutra retention handover run "
            f"--limit {(event.detail or {}).get('candidate_count')}"
            for event in refused
        )
        return out

    def _wanted_previews(
        self,
        intake: Intake,
        *,
        with_window: bool,
        camera_proxy_skips: dict[int, str] | None = None,
    ) -> dict[str, int]:
        """Map the funnel's wanted preview targets of an intake's originals to item ids."""
        return {
            make_target_key(item_id, entry.job_kind): item_id
            for item_id, entry in derivation_entries_for_intake(
                self.session,
                intake,
                now=self.now,
                with_window=with_window,
                camera_proxy_skips=camera_proxy_skips,
            )
            if any(fact.kind == _PREVIEW_FACT for fact in entry.produces)
        }

    def _preview_states(
        self, intake: Intake, *, camera_proxy_skips: dict[int, str] | None = None
    ) -> list[tuple[int, int, str, Any]]:
        """Each wanted preview in its window: item id, bytes, condition state, its row."""
        session = self.session
        wanted = self._wanted_previews(
            intake, with_window=True, camera_proxy_skips=camera_proxy_skips
        )
        ids = sorted(set(wanted.values()))
        sizes: dict[int, int] = {}
        for index in range(0, len(ids), _IN_CHUNK):
            for item_id, size in session.execute(
                select(IngestItem.id, IngestItem.size_bytes).where(
                    IngestItem.id.in_(ids[index : index + _IN_CHUNK])
                )
            ):
                sizes[item_id] = int(size)
        rows: dict[str, ReconciliationCondition] = {}
        keys = sorted(wanted)
        for index in range(0, len(keys), _IN_CHUNK):
            for row in session.scalars(
                select(ReconciliationCondition).where(
                    ReconciliationCondition.domain == DERIVATION_DOMAIN,
                    ReconciliationCondition.target_key.in_(keys[index : index + _IN_CHUNK]),
                )
            ):
                rows[row.target_key] = row
        return [
            (
                item_id,
                sizes[item_id],
                rows[key].condition if key in rows else "missing-condition",
                rows.get(key),
            )
            for key, item_id in wanted.items()
        ]

    def _lacks_a_preview(self, intake: Intake) -> bool:
        """Whether a wanted original lacks a recorded preview, even after its window closes."""
        ids = sorted(set(self._wanted_previews(intake, with_window=False).values()))
        for index in range(0, len(ids), _IN_CHUNK):
            items = self.session.scalars(
                select(IngestItem)
                .options(lazyload("*"))
                .where(IngestItem.id.in_(ids[index : index + _IN_CHUNK]))
            )
            if any(preview_fact(item) is None for item in items):
                return True
        return False

    # --- 5 ----------------------------------------------------------------

    def _obligated(self, *states: RetentionState) -> list[Intake]:
        return list(
            self.session.scalars(
                select(Intake)
                .where(
                    Intake.status == IntakeStatus.REGISTERED,
                    Intake.handover_team_root.is_not(None),
                    Intake.retention_state.in_(states),
                )
                .order_by(Intake.intake_id)
            )
        )

    def _held(self) -> list[str]:
        session = self.session
        out: list[str] = []
        skipped_seen = False
        held = self._obligated(RetentionState.HELD)
        released = self._obligated(RetentionState.RELEASED)
        out.append(f"held: {len(held)}")
        for intake in held:
            out.append(f"  {_delivery(intake.intake_id, intake)}")
            holds = retention_status(session, intake).holds
            out.extend(f"    hold: {hold}" for hold in holds)
            if not holds:
                out.append("    no hold: the next hand-over pass releases it")
            skipped_seen |= self._skipped(intake, out)
        out.append(f"released, waiting for hand-over: {len(released)}")
        for intake in released:
            out.append(f"  {_delivery(intake.intake_id, intake)}: released, waiting for hand-over")
            newest = session.scalars(
                select(RetentionEvent)
                .where(
                    RetentionEvent.action == "staging_purge_held",
                    RetentionEvent.intake_id == intake.intake_id,
                )
                .order_by(RetentionEvent.at.desc(), RetentionEvent.event_id.desc())
                .limit(1)
            ).first()
            if newest is not None:
                current = None
                if intake.released_at is not None:
                    released_at = _as_utc(intake.released_at)
                    if _as_utc(newest.at) > released_at:
                        operation = f"handover:{intake.intake_id}"
                        if newest.operation_id == operation:
                            current = newest
                        else:
                            current = session.scalars(
                                select(RetentionEvent)
                                .where(
                                    RetentionEvent.action == "staging_purge_held",
                                    RetentionEvent.intake_id == intake.intake_id,
                                    RetentionEvent.operation_id == operation,
                                    RetentionEvent.at > released_at,
                                )
                                .order_by(RetentionEvent.at.desc(), RetentionEvent.event_id.desc())
                                .limit(1)
                            ).first()
                current_reasons = (
                    current.detail.get("reasons")
                    if current is not None and isinstance(current.detail, dict)
                    else None
                )
                words = None
                first_hit = None
                if isinstance(current_reasons, list):
                    for index, reason in enumerate(current_reasons):
                        if isinstance(reason, str):
                            words = handover_file_number_words((reason,))
                            if words is not None:
                                first_hit = index
                                break
                reasons = (newest.detail or {}).get("reasons") or []
                if words is not None:
                    reasons = current_reasons
                for index, reason in enumerate(reasons):
                    if words is not None and not isinstance(reason, str):
                        continue
                    text = _display(reason)
                    if words is not None and index == first_hit:
                        text += f" {words[0]} {words[1]}"
                    elif words is None and isinstance(reason, str) and reason in HANDOVER_WAITS:
                        text += f": {HANDOVER_WAITS[reason][0]}"
                    out.append(f"    reason: {text}")
            skipped_seen |= self._skipped(intake, out)
        if skipped_seen:
            out.append(
                "skipped entries are symbolic links and special files; "
                "the receive app skips no regular file"
            )
        return out

    def _skipped(self, intake: Intake, out: list[str]) -> bool:
        if intake.skipped_count == 0:
            return False
        accepted = (
            self.session.scalar(
                select(func.count())
                .select_from(RetentionEvent)
                .where(
                    RetentionEvent.action == "skipped_entries_accepted",
                    RetentionEvent.intake_id == intake.intake_id,
                )
            )
            or 0
        )
        count = "an unknown number of" if intake.skipped_count is None else intake.skipped_count
        verdict = "accepted" if accepted else "not accepted"
        out.append(f"    {count} skipped entries, {verdict}")
        return True

    # --- 6 ----------------------------------------------------------------

    def _previews(self) -> list[str]:
        if not _previews_registered():
            return ["previews: not in this build"]
        files: Counter[str] = Counter()
        sizes: Counter[str] = Counter()
        oldest: dict[str, dt.datetime] = {}
        blocked: list[str] = []
        camera_proxies: Counter[str] = Counter()
        for intake in self.session.scalars(
            select(Intake)
            .where(
                Intake.handover_team_root.is_not(None),
                Intake.retention_state != RetentionState.HANDED_OVER,
            )
            .order_by(Intake.intake_id)
        ):
            camera_proxy_skips: dict[int, str] = {}
            for item_id, size, state, row in self._preview_states(
                intake, camera_proxy_skips=camera_proxy_skips
            ):
                files[state] += 1
                sizes[state] += size
                if row is None or state == CONDITION_SATISFIED:
                    continue
                updated = _as_utc(row.updated_at)
                if state not in oldest or updated < oldest[state]:
                    oldest[state] = updated
                if state == CONDITION_BLOCKED:
                    blocked.append(
                        f"blocked: item {item_id} of {_delivery(intake.intake_id, intake)}"
                    )
                    blocked.append(f"  {_display(row.message or 'no message')}")
            camera_proxies.update(camera_proxy_skips.values())
        out = ["previews waiting, by state:"]
        for state in sorted(files):
            text = f"  {state}: {files[state]} file(s), {_size(sizes[state])}"
            if state in oldest:
                text += f", oldest change {self._local(oldest[state])}"
            out.append(text)
        if not files:
            out.append("  none")
        out.extend(blocked)
        try:
            usage = os.statvfs(derivation_cache_root())
            free = _size(usage.f_bavail * usage.f_frsize)
        except OSError:
            free = "unknown"
        if camera_proxies:
            out.append("camera proxies given no preview, by the current rules:")
            out.extend(
                f"  {_display(rule)}: {camera_proxies[rule]} file(s)"
                for rule in sorted(camera_proxies)
            )
        out.append(f"free space of the preview store: {free}")
        return out

    # --- 7 ----------------------------------------------------------------

    def _integrity(self) -> list[str]:
        session = self.session
        suspects = session.execute(
            select(Copy.bundle_id, Copy.pool_id, Copy.native_locator, Copy.health_changed_at)
            .where(Copy.health == CopyHealth.SUSPECT, self._in_period(Copy.health_changed_at))
            .order_by(Copy.health_changed_at, Copy.id)
        ).all()
        out = [f"copies made suspect in the period: {len(suspects)}"]
        for bundle_id, pool_id, locator, changed in suspects:
            tape = (locator or {}).get("tape_uuid")
            where = f"tape {self.tapes.barcode(str(tape))} ({tape})" if tape else "no tape recorded"
            out.append(
                f"  batch {_short(bundle_id or 'none')}, pool {pool_id}, {where}, "
                f"since {self._local(changed)}"
            )
        assets = session.scalar(
            select(func.count())
            .select_from(LogicalAsset)
            .where(LogicalAsset.validity == AssetValidity.SUSPECT)
        )
        out.append(f"files marked suspect: {assets or 0} (the catalogue records no time for this)")
        return out

    # --- 8 ----------------------------------------------------------------

    def _untaped(self) -> list[str]:
        untaped_bytes = 0
        untaped_files = 0
        for intake in self._obligated(RetentionState.HELD):
            coverage = occurrence_coverage(self.session, intake)
            untaped_bytes += coverage.total.bytes - coverage.verified.bytes
            untaped_files += coverage.total.files - coverage.verified.files
        out = [f"not yet on tape: {untaped_files} file(s), {_size(untaped_bytes)}"]
        lines, _unreadable = self._log_snapshot()
        dates = set(self._dates())
        week = [line for line in lines if line.date in dates]
        nights = len({line.date for line in week})
        written = self._bundle_bytes(
            bundle_id for line in week for bundle_id in (*line.flushed, *line.repaired)
        )
        if written <= 0 or nights == 0:
            out.append("nights to clear: unknown (nothing was written in the last seven nights)")
            return out
        rate = written / nights
        out.append(f"the week's rate: {_size(int(rate))} a night over {nights} night(s)")
        out.append(f"nights to clear: {math.ceil(untaped_bytes / rate)}")
        return out

    def _bundle_bytes(self, bundle_ids: Iterable[str]) -> int:
        ids = sorted(set(bundle_ids))
        total = 0
        for index in range(0, len(ids), _IN_CHUNK):
            total += int(
                self.session.scalar(
                    select(func.coalesce(func.sum(Bundle.total_bytes), 0)).where(
                        Bundle.id.in_(ids[index : index + _IN_CHUNK])
                    )
                )
                or 0
            )
        return total

    # --- 9 ----------------------------------------------------------------

    def _tape_room(self) -> list[str]:
        session = self.session
        classes = (
            select(IngestItem.artifactclass)
            .join(Intake, Intake.intake_id == IngestItem.intake_id)
            .where(Intake.handover_team_root.is_not(None))
            .distinct()
        )
        bundles = select(BundleMember.bundle_id).where(BundleMember.artifactclass.in_(classes))
        pools = (
            select(Copy.pool_id)
            .where(Copy.bundle_id.in_(bundles), Copy.pool_id.is_not(None))
            .distinct()
        )
        tapes: list[str] = []
        for locator in session.scalars(
            select(Copy.native_locator)
            .where(Copy.deleted_at.is_(None), Copy.pool_id.in_(pools))
            .order_by(Copy.id)
        ):
            tape = (locator or {}).get("tape_uuid")
            if tape and str(tape) not in tapes:
                tapes.append(str(tape))
        out = [f"tapes holding these deliveries' batches: {len(tapes)}"]
        out.extend(
            f"  {self.tapes.barcode(tape)} ({tape}): written {self.tapes.written(tape)}"
            for tape in tapes
        )
        out.append(
            "room left: unknown (this Remanence build reports no capacity or remaining room)"
        )
        return out

    # --- 10 ---------------------------------------------------------------

    def _receives(self) -> list[str]:
        session = self.session
        unfinished = and_(
            IdempotencyRecord.endpoint == DEVICE_RECEIVE_ENDPOINT,
            IdempotencyRecord.status.in_(_UNFINISHED_RECEIVES),
        )
        rows = session.execute(
            select(IdempotencyRecord.status, IdempotencyRecord.intake_id)
            .where(unfinished, self._in_period(IdempotencyRecord.terminal_at))
            .order_by(IdempotencyRecord.status, IdempotencyRecord.id)
        ).all()
        out: list[str] = []
        for status in _UNFINISHED_RECEIVES:
            ids = [intake_id for row_status, intake_id in rows if row_status == status]
            out.append(f"{status}: {len(ids)}")
            out.extend(
                f"  {_short(intake_id or 'no delivery id')} ({intake_id})" for intake_id in ids
            )
        undated = session.scalar(
            select(func.count())
            .select_from(IdempotencyRecord)
            .where(unfinished, IdempotencyRecord.terminal_at.is_(None))
        )
        out.append(f"ended at an unrecorded time: {undated or 0}")
        return out


class _Tapes:
    """Tape facts by uuid, asked of the daemon at most once each."""

    def __init__(self, session: Session) -> None:
        self._session = session
        self._readers: list[_TapeFactsReader] | None = None
        self._facts: dict[str, Any] = {}

    def _backends(self) -> list[_TapeFactsReader]:
        if self._readers is None:
            readers: list[_TapeFactsReader] = []
            for row in self._session.scalars(select(Backend).order_by(Backend.id)):
                try:
                    backend = factory.backend_from_row(row)
                except Exception:
                    # A row that cannot be built has no facts for any tape.
                    continue
                if isinstance(backend, _TapeFactsReader):
                    readers.append(backend)
            self._readers = readers
        return self._readers

    def _ask(self, tape_uuid: str) -> Any | None:
        for backend in self._backends():
            try:
                # The locator holds hexadecimal text; the call takes 16 bytes.
                return backend.get_tape_facts(bytes.fromhex(tape_uuid.replace("-", "")))
            except Exception:
                # No live daemon, an unknown tape, a malformed uuid or any other
                # failure of the lookup: no barcode. A lookup never fails a section.
                continue
        return None

    def _get(self, tape_uuid: str) -> Any | None:
        if tape_uuid not in self._facts:
            self._facts[tape_uuid] = self._ask(tape_uuid)
        return self._facts[tape_uuid]

    def barcode(self, tape_uuid: str) -> str:
        facts = self._get(tape_uuid)
        voltag = "" if facts is None else str(getattr(facts, "voltag", "") or "")
        return voltag or _BARCODE_UNAVAILABLE

    def written(self, tape_uuid: str) -> str:
        facts = self._get(tape_uuid)
        extent = None if facts is None else getattr(facts, "written_extent_lba", None)
        block = 0 if facts is None else int(getattr(facts, "block_size_bytes", 0) or 0)
        if extent is None or block <= 0:
            return "unavailable"
        return _size(int(extent) * block)


def _previews_registered() -> bool:
    """True when some registered profile entry produces the preview fact."""
    return any(
        fact.kind == _PREVIEW_FACT
        for entries in profiles.PROFILES.values()
        for entry in entries
        for fact in entry.produces
    )


def _parse_record(text: str) -> _WindowLine | None:
    try:
        return _parse_line(json.loads(text))
    except (ValueError, KeyError, TypeError, AttributeError):
        return None


def _parse_line(raw: Any) -> _WindowLine:
    if not isinstance(raw, dict):
        raise TypeError("a window line is a JSON object")
    detail = raw.get("stop_detail")
    tape = raw.get("last_tape")
    failed = raw.get("failed")
    refused = raw.get("enqueue_refused")
    # Older windows omitted the deadline. A bad optional field must not
    # invalidate a record that the morning report previously accepted.
    until = None
    if isinstance(raw.get("until"), str):
        with suppress(ValueError, OverflowError):
            until = _as_utc(dt.datetime.fromisoformat(raw["until"]))
    return _WindowLine(
        date=dt.date.fromisoformat(str(raw["date"])).isoformat(),
        started_at=_as_utc(dt.datetime.fromisoformat(str(raw["started_at"]))),
        ended_at=_as_utc(dt.datetime.fromisoformat(str(raw["ended_at"]))),
        until=until,
        stop_reason=str(raw["stop_reason"]),
        stop_detail=None if detail is None else str(detail),
        flushed=tuple(str(item) for item in raw.get("flushed") or ()),
        repaired=tuple(str(item) for item in raw.get("repaired") or ()),
        rolled=tuple(str(item) for item in raw.get("rolled") or ()),
        failed=len(raw.get("failed") or ()),
        failed_entries=tuple(_parse_failure(entry) for entry in failed)
        if isinstance(failed, list)
        else (),
        share_waits=_parse_waits(raw.get("share_waits")),
        enqueue_refused=frozenset(item for item in refused if isinstance(item, str))
        if isinstance(refused, list)
        else frozenset(),
        last_tape=None if tape is None else str(tape),
    )


def _display(text: str) -> str:
    """Fold whitespace, visibly escape controls and shorten hyphen runs for the kit."""
    return re.sub(r"-{5,}", "---", visible_escapes(" ".join(text.split())))


def _positive_int(value: Any) -> int | None:
    """Accept only positive integer counts, excluding JSON booleans."""
    if isinstance(value, int) and not isinstance(value, bool) and value >= 1:
        return value
    return None


def _parse_failure(raw: Any) -> _FailedEntry:
    """Read an attempt field by field without making its window unreadable."""
    if not isinstance(raw, Mapping):
        raw = {}
    identifier = raw.get("id")
    lane = raw.get("lane")
    kind = raw.get("kind")
    reason = "unknown"
    for field in ("said", "text"):
        value = raw.get(field)
        if isinstance(value, str) and (shown := _display(value)):
            reason = shown
            break
    return _FailedEntry(
        id=identifier if isinstance(identifier, str) else "",
        lane=lane if isinstance(lane, str) and lane.strip() else "unknown",
        kind=kind if isinstance(kind, str) and kind.strip() else "unknown",
        reason=reason,
        tries=_positive_int(raw.get("tries")),
        pending=raw.get("pending") is True,
    )


def _parse_waits(raw: Any) -> tuple[tuple[str, int], ...]:
    """Keep recognized share-fault counts in the report's fixed cause order."""
    if not isinstance(raw, Mapping):
        return ()
    return tuple(
        (cause, count)
        for cause in _WAIT_CAUSES
        if (count := _positive_int(raw.get(cause))) is not None
    )


def _failure_groups(entries: Iterable[_FailedEntry]) -> dict[str, list[_FailedEntry]]:
    """Group by full id, retaining first appearance and one group for unnamed jobs."""
    groups: dict[str, list[_FailedEntry]] = {}
    for entry in entries:
        groups.setdefault(entry.id, []).append(entry)
    return groups


def _failure_lines(line: _WindowLine) -> list[str]:
    """Build nested batch headings, distinct recorded reasons and retry waits."""
    out: list[str] = []
    for identifier, group in _failure_groups(line.failed_entries).items():
        if not identifier:
            heading = "a write job failed without naming its batch"
        else:
            heading = f"batch {_short(identifier)} ({group[0].lane}): "
            tries = max(entry.tries or 0 for entry in group)
            if any(entry.pending for entry in group):
                heading += "failed"
                if tries:
                    heading += f" {tries} {'time' if tries == 1 else 'times'}"
                heading += "; the window ended before it was set aside"
            else:
                heading += "set aside"
                if tries:
                    heading += f" after {tries} {'try' if tries == 1 else 'tries'}"
        out.append(f"  {heading}")
        seen: set[tuple[str, str]] = set()
        for entry in group:
            pair = (_display(entry.kind), _display(entry.reason))
            if pair not in seen:
                seen.add(pair)
                out.append(f"    {pair[0]}: {pair[1]}")
    if line.share_waits:
        total = sum(count for _cause, count in line.share_waits)
        causes = ", ".join(f"{cause} {count}" for cause, count in line.share_waits)
        out.append(
            f"  waited to retry after a share fault {total} "
            f"{'time' if total == 1 else 'times'} ({causes})"
        )
    return out


def _delivery(intake_id: str | None, intake: Intake | None) -> str:
    """A delivery by the handle that survives the pack's filter, then its id."""
    label = None if intake is None else intake.label
    handle = _display(label) if label else _short(intake_id or "unknown delivery")
    return f"{handle} ({intake_id})"


def _short(identifier: str) -> str:
    return identifier[:_SHORT]


def _size(count: int) -> str:
    return f"{count:,} bytes ({count / 1_000_000_000:,.2f} GB)"


def _value(status: Any) -> str:
    return str(getattr(status, "value", status))


def _as_utc(value: dt.datetime) -> dt.datetime:
    return value.replace(tzinfo=dt.UTC) if value.tzinfo is None else value.astimezone(dt.UTC)

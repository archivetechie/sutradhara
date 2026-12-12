"""One server-owned Receive dispatcher and transactional waiting-list controls.

Writer reservations serialize admission, claim, removal and swaps. Filesystem
inspection and the existing adopter run outside those reservations; the database
is the queue, while the incoming state remains an Activity observation only.
"""

from __future__ import annotations

import datetime as dt
import json
import logging
import stat
import threading
from collections import deque
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from typing import Any, Literal, cast
from uuid import uuid4

from fastapi import APIRouter, FastAPI, Request
from fastapi.exceptions import HTTPException
from pydantic import BaseModel, ConfigDict
from sqlalchemy import Engine, func, select, text
from sqlalchemy.orm import Session

from sutradhara import intake_adopt as adopt
from sutradhara.api import routes_incoming as incoming
from sutradhara.api.identity import parse_identity
from sutradhara.catalog.models import Intake
from sutradhara.catalog.receive_queue import ReceiveQueueItem
from sutradhara.handover_fs import safe_component
from sutradhara.intake import _sentinel_receive_start
from sutradhara_receive import read_bag_info

LOG = logging.getLogger(__name__)
router = APIRouter(prefix="/api/ui/intake-adoptions/queue")
_ACTIVE = ("waiting", "running")
_TERMINAL = ("done", "failed", "removed")


def _utc(value: dt.datetime) -> dt.datetime:
    return value.replace(tzinfo=dt.UTC) if value.tzinfo is None else value.astimezone(dt.UTC)


def _line(code: str) -> str:
    return str(incoming._refusal(code)["reason"])


def _snapshot(row: ReceiveQueueItem) -> dict[str, Any]:
    result = {
        key: getattr(row, key)
        for key in (
            "id",
            "folder_id",
            "name",
            "operator",
            "position",
            "state",
            "code",
            "line",
            "error",
            "intake_id",
        )
    }
    for key in ("created_at", "updated_at", "started_at", "finished_at"):
        value = getattr(row, key)
        result[key] = incoming._iso(_utc(value)) if value is not None else None
    return result


@contextmanager
def _writer(engine: Engine) -> Iterator[Session]:
    """Reserve SQLite's writer before reading any state that a mutation uses."""
    with Session(engine, expire_on_commit=False) as session:
        session.execute(text("BEGIN IMMEDIATE"))
        try:
            yield session
            session.commit()
        except BaseException:
            session.rollback()
            raise


def _active(session: Session, folder_id: str) -> bool:
    return (
        session.scalar(
            select(ReceiveQueueItem.id)
            .where(
                ReceiveQueueItem.folder_id == folder_id,
                ReceiveQueueItem.state.in_(_ACTIVE),
            )
            .limit(1)
        )
        is not None
    )


def receiver(request: Request) -> str:
    identity = parse_identity(request.headers)
    if (
        not identity.has_capability("can_receive")
        or not request.headers.get("x-authentik-username", "").strip()
    ):
        incoming._error(403, "forbidden", "You cannot receive incoming folders.")
    return identity.operator_username


def _dispatcher(app: FastAPI) -> ReceiveDispatcher:
    dispatcher: ReceiveDispatcher | None = getattr(app.state, "receive_dispatcher", None)
    if dispatcher is None:
        incoming._error(503, "unavailable", _line("configuration"))
    dispatcher.require_available()
    return dispatcher


def _outcome(
    folder_id: str,
    code: str,
    item: dict[str, Any] | None = None,
    *,
    problems: tuple[str, ...] = (),
    problem_reasons: dict[str, str] | None = None,
) -> dict[str, Any]:
    """Include folder-view problem details only for content and empty refusals."""
    result = {
        "folder_id": folder_id,
        "disposition": "queued" if item is not None else "refused",
        "item": item,
        "code": code,
        "line": _line(code),
    }
    if item is None and code in {"folder_contents", "empty"}:
        refusal = incoming._refusal(code, problems=problems, problem_reasons=problem_reasons)
        result.update(
            problems=refusal["problems"],
            problem_count=refusal["problem_count"],
            problem_reasons=refusal["problem_reasons"],
        )
    return result


def admit(app: FastAPI, operator: str, items: list[incoming._ReceiveItem]) -> dict[str, Any]:
    """Log whole-press HTTP failures once, preserving the admission response."""
    try:
        return _admit(app, operator, items)
    except HTTPException as exc:
        detail = cast(dict[str, Any], exc.detail)  # incoming._error's structured payload
        LOG.warning(
            "Receive press failed for %s: %s: %s",
            operator,
            detail["error"],
            detail["detail"],
        )
        raise


def _admit(app: FastAPI, operator: str, items: list[incoming._ReceiveItem]) -> dict[str, Any]:
    """Inspect without a writer, then recheck duplicates and commit in input order."""
    dispatcher = _dispatcher(app)
    engine: Engine = app.state.engine
    config = incoming._configuration(engine)
    prepared: list[
        tuple[incoming._ReceiveItem, str, str | None, tuple[str, ...], dict[str, str]]
    ] = []
    try:
        with Session(engine) as session:
            active = set(
                session.scalars(
                    select(ReceiveQueueItem.folder_id).where(ReceiveQueueItem.state.in_(_ACTIVE))
                )
            )
    except Exception:
        dispatcher.save_failed()
        incoming._error(503, "unavailable", _line("queue_save"))
    for body in items:
        name = body.name
        code = None
        problems: tuple[str, ...] = ()
        problem_reasons: dict[str, str] = {}
        segments = incoming._parse_id(body.folder_id)
        if body.folder_id in active:
            code = "already_queued"
        elif segments is None:
            code = "folder_missing"
        else:
            name = adopt.effective_name(body.name, segments[-1])
            if not safe_component(name):
                code = "name_invalid"
            else:
                try:
                    with incoming._read_engine(engine) as read_engine:
                        result = incoming._find(
                            config,
                            segments,
                            operator,
                            name,
                            read_engine,
                            app.state.incoming.settle,
                            running_intake_id=app.state.incoming._running_intake_id,
                        )
                except HTTPException:
                    result = incoming._Resolved(code="unreadable")
                if result.inspection is None:
                    code = result.code or "refused"
                    if code in {"folder_contents", "empty"}:
                        problems = result.problems
                        problem_reasons = result.problem_reasons
                elif result.inspection.revision != body.revision:
                    code = "folder_changed"
                elif not result.ready:
                    code = "still_being_written"
        prepared.append((body, name, code, problems, problem_reasons))
        if code is None:
            active.add(body.folder_id)
    try:
        with dispatcher._write_guard():
            dispatcher.require_available()
            with _writer(engine) as session:
                position = session.scalar(select(func.max(ReceiveQueueItem.position))) or 0
                outcomes = []
                for body, name, code, problems, problem_reasons in prepared:
                    if _active(session, body.folder_id):
                        code = "already_queued"
                    elif code == "already_queued":
                        code = "folder_changed"
                    if code is not None:
                        problem_count = len(set(problems))
                        suffix = (
                            f" · {problem_count} items"
                            if code in {"folder_contents", "empty"} and problem_count
                            else ""
                        )
                        LOG.info(
                            "Receive press refused for %s: %r (%s): %s%s",
                            operator,
                            body.folder_id,
                            code,
                            _line(code),
                            suffix,
                        )
                        outcomes.append(
                            _outcome(
                                body.folder_id,
                                code,
                                problems=problems,
                                problem_reasons=problem_reasons,
                            )
                        )
                        continue
                    position += 1
                    now = incoming._now()
                    row = ReceiveQueueItem(
                        id=str(uuid4()),
                        folder_id=body.folder_id,
                        name=name,
                        operator=operator,
                        position=position,
                        state="waiting",
                        code="waiting",
                        line=_line("waiting"),
                        error=None,
                        intake_id=None,
                        created_at=now,
                        updated_at=now,
                        started_at=None,
                        finished_at=None,
                        source_ref=str(config.incoming.joinpath(*body.folder_id.split("/"))),
                        revision=body.revision,
                        artifactclass=config.artifactclass,
                    )
                    session.add(row)
                    session.flush()
                    outcomes.append(_outcome(body.folder_id, "waiting", _snapshot(row)))
            dispatcher.condition.notify_all()
        return {"items": outcomes}
    except HTTPException:
        raise
    except Exception:
        incoming._error(503, "unavailable", _line("queue_save"))


@router.get("")
def queue(request: Request) -> dict[str, Any]:
    incoming._viewer(request)
    try:
        with Session(request.app.state.engine) as session:
            # SQLite's legacy SELECT handling does not begin a read snapshot.
            # Keep all three lists at one point in time, including identity-map rows.
            session.execute(text("BEGIN"))
            current = session.scalar(
                select(ReceiveQueueItem)
                .where(ReceiveQueueItem.state == "running")
                .order_by(ReceiveQueueItem.position, ReceiveQueueItem.id)
            )
            waiting = session.scalars(
                select(ReceiveQueueItem)
                .where(ReceiveQueueItem.state == "waiting")
                .order_by(ReceiveQueueItem.position, ReceiveQueueItem.id)
            ).all()
            recent = session.scalars(
                select(ReceiveQueueItem)
                .where(ReceiveQueueItem.state.in_(_TERMINAL))
                .order_by(ReceiveQueueItem.finished_at.desc(), ReceiveQueueItem.id.desc())
                .limit(20)
            ).all()
            dispatcher = getattr(request.app.state, "receive_dispatcher", None)
            return {
                "as_of": incoming._iso(incoming._now()),
                "current": _snapshot(current) if current is not None else None,
                "waiting": [_snapshot(row) for row in waiting],
                "recent": [_snapshot(row) for row in recent],
                "queue_error": dispatcher.error if dispatcher is not None else None,
            }
    except Exception:
        LOG.exception("Receive queue could not be read")
        incoming._error(503, "unavailable", _line("queue_save"))


class _Move(BaseModel):
    model_config = ConfigDict(extra="forbid")
    direction: Literal["up", "down"]


def _change(request: Request, identifier: str, direction: str | None) -> dict[str, Any]:
    receiver(request)
    dispatcher = _dispatcher(request.app)
    try:
        with dispatcher._write_guard():
            dispatcher.require_available()
            with _writer(request.app.state.engine) as session:
                row = session.get(ReceiveQueueItem, identifier)
                if row is None:
                    incoming._error(404, "not_found", "This queue item was not found.")
                if row.state != "waiting":
                    incoming._error(409, "not_waiting", _line("not_waiting"))
                now = incoming._now()
                if direction is None:
                    row.state, row.code, row.line = "removed", "removed", _line("removed")
                    row.updated_at = row.finished_at = now
                else:
                    waiting = list(
                        session.scalars(
                            select(ReceiveQueueItem)
                            .where(ReceiveQueueItem.state == "waiting")
                            .order_by(ReceiveQueueItem.position, ReceiveQueueItem.id)
                        )
                    )
                    index = next(i for i, item in enumerate(waiting) if item.id == identifier)
                    neighbour = index + (-1 if direction == "up" else 1)
                    if 0 <= neighbour < len(waiting):
                        other = waiting[neighbour]
                        row.position, other.position = other.position, row.position
                        row.updated_at = other.updated_at = now
                result = _snapshot(row)
            if direction is None:
                dispatcher._deferred.pop(identifier, None)
            dispatcher.condition.notify_all()
        return {"item": result}
    except HTTPException:
        raise
    except Exception:
        incoming._error(503, "unavailable", _line("queue_save"))


@router.delete("/{identifier}")
def remove(identifier: str, request: Request) -> dict[str, Any]:
    return _change(request, identifier, None)


@router.patch("/{identifier}")
def move(identifier: str, request: Request, body: _Move) -> dict[str, Any]:
    return _change(request, identifier, body.direction)


def _delivery(engine: Engine, row: ReceiveQueueItem) -> str | None:
    """Require the observed adoption start and a unique exposed delivery identity."""
    if row.started_at is None:
        return None
    started = _utc(row.started_at)
    try:
        with Session(engine) as session:
            candidates = session.scalars(
                select(Intake).where(
                    Intake.source_kind == "share", Intake.source_ref == row.source_ref
                )
            ).all()
            identifiers = {
                item.intake_id
                for item in candidates
                if item.receive_started_at is not None and _utc(item.receive_started_at) == started
            }
        config = incoming._configuration(engine)
        for child in config.landing.iterdir():
            if child.name.startswith(".") or not stat.S_ISDIR(child.lstat().st_mode):
                continue
            info_path, sentinel_path = child / "bag-info.txt", child / "intake.json"
            try:
                metadata_modes = [path.lstat().st_mode for path in (info_path, sentinel_path)]
            except FileNotFoundError:
                continue
            if not all(stat.S_ISREG(mode) for mode in metadata_modes):
                return None
            info = read_bag_info(info_path)
            if info.get("Source-Kind") != "share" or info.get("Source-Ref") != row.source_ref:
                continue
            if info.get("Intake-Id") != child.name:
                return None
            sentinel = json.loads(sentinel_path.read_text(encoding="utf-8"))
            if not isinstance(sentinel, dict) or sentinel.get("intake_id") != child.name:
                return None
            if _sentinel_receive_start(child.name, sentinel) == started:
                identifiers.add(child.name)
        return next(iter(identifiers)) if len(identifiers) == 1 else None
    except Exception:
        LOG.exception("Receive recovery evidence was unreadable or ambiguous")
        return None


class ReceiveDispatcher:
    """A single serve-owned thread; no API request owns an adoption's lifetime."""

    def __init__(self, app: FastAPI, stop_requested: Callable[[], bool]) -> None:
        self.app = app
        self.engine: Engine = app.state.engine
        self.condition = threading.Condition()
        # Protected by the condition. A deadline only schedules another full inspection.
        self._deferred: dict[str, tuple[dt.datetime, int]] = {}
        self.stopping = False
        self.available = False
        self.error: str | None = None
        self.thread: threading.Thread | None = None
        self.stop_requested = stop_requested

    def require_available(self) -> None:
        if (
            not self.available
            or self.thread is None
            or not self.thread.is_alive()
            or self.stopping
            or self.stop_requested()
            or self.error is not None
        ):
            incoming._error(503, "unavailable", self.error or _line("configuration"))

    def _record_failure(self) -> None:
        with self.condition:
            if self.error is not None:
                return
            self.error = _line("queue_save")
            self.available = False
            self.condition.notify_all()

    def save_failed(self) -> None:
        self._record_failure()
        LOG.exception("Receive queue could not be saved")

    @contextmanager
    def _write_guard(self) -> Iterator[None]:
        """Disable claims on write failure before releasing the protecting condition."""
        with self.condition:
            try:
                yield
            except HTTPException:
                raise
            except Exception:
                self.save_failed()
                raise

    def recover(self) -> None:
        with Session(self.engine, expire_on_commit=False) as session:
            rows = session.scalars(
                select(ReceiveQueueItem).where(ReceiveQueueItem.state == "running")
            ).all()
        for row in rows:
            identifier = _delivery(self.engine, row)
            with _writer(self.engine) as session:
                current = session.get(ReceiveQueueItem, row.id)
                if current is None or current.state != "running":
                    continue
                self._finish(
                    current,
                    "done" if identifier else "failed",
                    "done" if identifier else "interrupted",
                    identifier,
                )

    @staticmethod
    def _finish(row: ReceiveQueueItem, state: str, code: str, identifier: str | None) -> None:
        row.state, row.code, row.line = state, code, _line(code)
        row.error = row.line if state == "failed" else None
        row.intake_id = identifier
        row.updated_at = row.finished_at = incoming._now()

    def start(self) -> None:
        try:
            self.recover()
        except Exception:
            self.save_failed()
            return
        with self.condition:
            self.available = True
            self.thread = threading.Thread(
                target=self._run, name="sutra-receive-queue", daemon=True
            )
            self.thread.start()

    def stop(self) -> None:
        with self.condition:
            self.stopping = True
            self.available = False
            self.condition.notify_all()
        if self.thread is not None:
            self.thread.join()

    def _defer(self, identifier: str, first_seen: dt.datetime | None, seconds: int) -> None:
        now = incoming._now()
        start = first_seen or now
        if seconds == 0 or (now - start).total_seconds() >= seconds:
            # A concurrent observation or elapsed deadline must not cause a tight loop.
            start, seconds = now, 1
        self._deferred[identifier] = (start, seconds)

    def _retry_timeout(self) -> float | None:
        """Recheck after closing the writer. Zero means rescan without waiting."""
        if not self._deferred:
            return None
        now = incoming._now()
        timeout = threading.TIMEOUT_MAX
        for start, seconds in self._deferred.values():
            elapsed = (now - start).total_seconds()
            if elapsed >= seconds:
                return 0.0
            # The configured integer may be too large even to convert to float.
            if seconds <= elapsed + threading.TIMEOUT_MAX:
                timeout = min(timeout, seconds - elapsed)
        return timeout

    def _claim(self) -> ReceiveQueueItem | None:
        with _writer(self.engine) as session:
            if self.stopping or self.stop_requested():
                return None
            now = incoming._now()
            for identifier, (start, seconds) in list(self._deferred.items()):
                if (now - start).total_seconds() >= seconds:
                    del self._deferred[identifier]
            # With N deferred IDs the first eligible row must be among the first N + 1.
            candidates = session.scalars(
                select(ReceiveQueueItem)
                .where(ReceiveQueueItem.state == "waiting")
                .order_by(ReceiveQueueItem.position, ReceiveQueueItem.id)
                .limit(len(self._deferred) + 1)
            )
            row = next((item for item in candidates if item.id not in self._deferred), None)
            if row is not None:
                row.state, row.code, row.line = "running", "running", _line("running")
                row.updated_at = incoming._now()
            return row

    def _observe_start(self, identifier: str, started_at: dt.datetime) -> None:
        # Observe the existing minter; never reserve or publish its intake ID.
        try:
            with self._write_guard():
                if self.error is not None:
                    return
                with _writer(self.engine) as session:
                    row = session.get(ReceiveQueueItem, identifier)
                    if row is not None and row.state == "running":
                        row.started_at = started_at
                        row.updated_at = incoming._now()
        except Exception:
            # Observation failure stops subsequent claims, not the active mover.
            pass

    def _execute(
        self, row: ReceiveQueueItem
    ) -> tuple[dict[str, Any], tuple[dt.datetime | None, int] | None]:
        try:
            config = incoming._configuration(self.engine)
        except HTTPException:
            return incoming._post_refusal("configuration"), None
        segments = incoming._parse_id(row.folder_id)
        if (
            segments is None
            or str(config.incoming.joinpath(*segments)) != row.source_ref
            or config.artifactclass != row.artifactclass
        ):
            return incoming._post_refusal("configuration"), None
        state: incoming._IncomingState = self.app.state.incoming
        token = object()
        with state.state_lock:
            state.current = {
                "token": token,
                "folder_id": row.folder_id,
                "name": row.name,
                "started_at": incoming._iso(incoming._now()),
                "started": False,
                "bytes_done": None,
                "bytes_total": None,
                "intake_id": None,
                "operator": row.operator,
                "artifactclass": row.artifactclass,
            }
        result = incoming._receive_worker(
            self.engine,
            state,
            token,
            row.operator,
            config,
            incoming._ReceiveItem(folder_id=row.folder_id, revision=row.revision, name=row.name),
            segments,
            row.name,
            lambda started: self._observe_start(row.id, started),
        )
        if result.get("status") == "refused" and result.get("code") == "still_being_written":
            first_seen = incoming._settle_first_seen(
                state.settle, config.incoming, row.folder_id, row.revision
            )
            return result, (first_seen, config.settle_seconds)
        return result, None

    def _run(self) -> None:
        requested_stop = False
        try:
            requested_stop = self._dispatch()
        finally:
            # Only an explicit shutdown exit is clean. A later stop request
            # must not hide an earlier failure outside the writer guard.
            if not requested_stop:
                try:
                    self._record_failure()
                except Exception:
                    LOG.exception("Could not record Receive dispatcher failure")

    def _dispatch(self) -> bool:
        """Return True only when a shutdown request ended the loop."""
        while True:
            try:
                with self._write_guard():
                    error_before_claim = self.error
                    if self.stopping or self.stop_requested():
                        return True
                    if error_before_claim is not None:
                        return False
                    row = self._claim()
                    if row is None:
                        if self.stopping or self.stop_requested():
                            return True
                        timeout = self._retry_timeout()
                        if timeout != 0:
                            self.condition.wait(timeout)
                        continue
            except Exception:
                return False
            hint = None
            try:
                result, hint = self._execute(row)
            except Exception:
                LOG.exception("Receive execution failed")
                result = incoming._post_refusal("adoption_failed")
            try:
                identifier = None
                if result.get("status") != "adopted" and result.get("code") == "adoption_failed":
                    # The claimed snapshot predates _observe_start's own transaction.
                    # Inspect exposure without a writer reservation, just as recover does.
                    with Session(self.engine) as session:
                        reloaded = session.get(ReceiveQueueItem, row.id)
                        if reloaded is None:
                            raise RuntimeError("claimed queue item disappeared")
                        identifier = _delivery(self.engine, reloaded)
                    if identifier is not None:
                        state: incoming._IncomingState = self.app.state.incoming
                        with state.state_lock:
                            state.failed = deque(
                                (
                                    entry
                                    for entry in state.failed
                                    if entry["intake_id"] != identifier
                                ),
                                maxlen=20,
                            )
                with self._write_guard():
                    if self.error is not None:
                        return False
                    with _writer(self.engine) as session:
                        current = session.get(ReceiveQueueItem, row.id)
                        if current is None:
                            raise RuntimeError("claimed queue item disappeared")
                        if result.get("status") == "adopted":
                            code = "adopted_warning" if result.get("warning") else "done"
                            self._finish(current, "done", code, result["intake_id"])
                        elif identifier is not None:
                            self._finish(current, "done", "done", identifier)
                        elif hint is not None:
                            current.state = current.code = "waiting"
                            current.line = _line("waiting")
                            current.updated_at = incoming._now()
                            current.error = current.intake_id = None
                            current.started_at = current.finished_at = None
                        else:
                            self._finish(current, "failed", result.get("code", "refused"), None)
                    if hint is not None:
                        self._defer(row.id, *hint)
            except Exception:
                return False


def start_receive_dispatcher(
    app: FastAPI, *, stop_requested: Callable[[], bool] = lambda: False
) -> ReceiveDispatcher:
    """Start after schema/app setup; bare create_app deliberately does not call this."""
    previous = getattr(app.state, "receive_dispatcher", None)
    if previous is not None:
        raise RuntimeError("Receive dispatcher already installed")
    dispatcher = ReceiveDispatcher(app, stop_requested)
    app.state.receive_dispatcher = dispatcher
    dispatcher.start()
    return dispatcher

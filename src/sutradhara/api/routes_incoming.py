"""Incoming-folder views and serialized Receives through durable adoption.

Each request validates the full site configuration before resolving children.
A folder id is its path beneath the incoming root; every level of it is checked
from the root down before anything beneath that level is read.
Synchronous GETs and threaded Receive work keep I/O off the event loop; ordered
observations prevent slow inspections from restoring stale settle ages.
"""

from __future__ import annotations

import datetime as dt
import logging
import os
import re
import stat
import threading
import time
from collections import deque
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any, Literal, NoReturn

from fastapi import APIRouter, FastAPI, Request
from fastapi.exceptions import HTTPException
from pydantic import BaseModel, ConfigDict, Field, StrictStr, field_validator
from sqlalchemy import Engine
from sqlalchemy.orm import Session

from sutradhara import intake_adopt as adopt
from sutradhara.api.identity import parse_identity
from sutradhara.catalog.models import ArtifactClassPolicyRecord
from sutradhara.catalog.session import make_read_only_engine
from sutradhara.jobs.config import derivation_cache_root
from sutradhara.jobs.worker_lock import held_process_lock_identity

router = APIRouter(prefix="/api/ui")
LOG = logging.getLogger(__name__)
# Keep a route-local seam: adoption's lstat remains independently injectable.
_lstat = os.lstat
_FOLDER_REFUSALS = frozenset(
    {"not_a_folder", "folder_contents", "empty", "location", "protected_area", "folder_changed"}
)
_MAX_DEPTH = 8
_WATCH_OPERATOR = "sutradhara-watch"
_REFUSALS = {
    "unchecked": "Checking folder",
    "ready": "Ready to receive",
    "waiting": "Waiting",
    "running": "Receiving now",
    "done": "Received",
    "adopted_warning": "Received; the archive administrator must check the saved folder",
    "removed": "Removed",
    "empty": "Empty folder",
    "folder_contents": "Some items cannot be received",
    "name_taken": "That name is already in use",
    "folder_changed": "Folder changed; check it again",
    "still_being_written": "Waiting for the folder to stay unchanged",
    "adoption_residue": "Receive needs the archive administrator",
    "adoption_running": "this receive is still running",
    "adoption_failed": "Receive needs the archive administrator",
    "folder_missing": "Folder is no longer here",
    "not_a_folder": "This is not an ordinary folder",
    "protected_area": "This folder belongs to the archive's working area",
    "location": "This folder cannot be received from here",
    "metadata": (
        "Some text for this delivery cannot be stored by the archive, for example a space "
        "at the end of the folder or delivery name. Check both names; if they look right, "
        "tell the archive administrator."
    ),
    "name_invalid": "Choose a name without slashes or control characters",
    "id_collision": "Could not assign a delivery ID; try again",
    "unreadable": "Folder could not be read",
    "configuration": "Receiving needs the archive administrator",
    "refused": "Folder could not be received",
    "already_queued": "Already in the queue",
    "not_waiting": "Only waiting folders can be changed",
    "interrupted": "Interrupted when the console restarted; check Deliveries before receiving it again",
    "queue_save": "Queue could not be saved",
}
ADOPTION_FAILED_ATTENTION = {
    "code": "adoption_failed",
    "reason": _REFUSALS["adoption_failed"],
    "next_action": "",
}


def _now() -> dt.datetime:
    return dt.datetime.now(dt.UTC)


def _iso(value: dt.datetime) -> str:
    return value.isoformat(timespec="microseconds")


def _error(status: int, code: str, detail: str) -> NoReturn:
    raise HTTPException(status, detail={"error": code, "detail": detail})


def _refusal(
    code: str,
    *,
    problems: tuple[str, ...] = (),
    settle_seconds: int = 0,
    problem_reasons: dict[str, str] | None = None,
) -> dict[str, Any]:
    if code not in _REFUSALS:
        code = "refused"
    reason = _REFUSALS[code]
    keys = sorted(set(problems)) if code in {"folder_contents", "empty"} else []
    return {
        "code": code,
        "reason": reason,
        "next_action": "",
        "problems": [
            key.encode("utf-8", "surrogateescape").decode("utf-8", "backslashreplace")
            for key in keys[:50]
        ],
        "problem_count": len(keys),
        "problem_reasons": [(problem_reasons or {}).get(key) for key in keys[:50]],
    }


@dataclass(frozen=True)
class _Settled:
    number: int
    revision: str | None
    first_seen: dt.datetime | None


class _SettleStore:
    """Publish observations in reservation order, including disappearance tombstones.

    A key is (incoming root, folder id); the id is the folder's path beneath the root.
    """

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.counter = 0
        self.entries: dict[tuple[Path, str], _Settled] = {}
        self.inflight: dict[tuple[Path, str], set[int]] = {}

    def reserve_listing(self) -> int:
        """Reserve a number before an enumeration: a listing's, a detail's or a Receive's."""
        with self.lock:
            self.counter += 1
            return self.counter

    @contextmanager
    def observation(self, root: Path, name: str) -> Iterator[int]:
        key = (root, name)
        with self.lock:
            self.counter += 1
            number = self.counter
            self.inflight.setdefault(key, set()).add(number)
        try:
            yield number
        finally:
            with self.lock:
                self.inflight[key].remove(number)
                if not self.inflight[key]:
                    del self.inflight[key]

    def absent(self, root: Path, names: set[str], number: int, parent: str | None = None) -> None:
        """Only a complete enumeration may publish absence, including in-flight names.

        The enumeration speaks for the folders directly inside `parent` (None: the root).
        One of them that is absent has vanished, with every key beneath it; a key beneath
        one that is present, or outside `parent`, is left alone.
        """
        prefix = "" if parent is None else parent + "/"
        with self.lock:
            for key in self.entries.keys() | self.inflight.keys():
                if key[0] != root or not key[1].startswith(prefix):
                    continue
                if key[1][len(prefix) :].split("/", 1)[0] not in names:
                    self._tombstone(key, number)

    def _tombstone(self, key: tuple[Path, str], number: int) -> None:
        entry = self.entries.get(key)
        if entry is None or number > entry.number:
            self.entries[key] = _Settled(number, None, None)

    def refused(self, root: Path, name: str, number: int, code: str, *, known: bool) -> None:
        """A refusal about the folder itself, a Receive refused because the folder
        changed during adoption, or a failed Receive (recorded as `folder_changed`)
        covers its id only; `folder_missing` covers its id and every key beneath it.
        """
        key = (root, name)
        with self.lock:
            if code in _FOLDER_REFUSALS:
                self._tombstone(key, number)
            elif code == "folder_missing":
                if known or key in self.entries or key in self.inflight:
                    self._tombstone(key, number)
                prefix = name + "/"
                for other in self.entries.keys() | self.inflight.keys():
                    if other[0] == root and other[1].startswith(prefix):
                        self._tombstone(other, number)

    def inspected(
        self, root: Path, name: str, number: int, revision: str, now: dt.datetime, seconds: int
    ) -> bool:
        key = (root, name)
        with self.lock:
            entry = self.entries.get(key)
            if entry is None or number > entry.number:
                first_seen = (
                    entry.first_seen if entry is not None and entry.revision == revision else now
                )
                entry = _Settled(number, revision, first_seen)
                self.entries[key] = entry
            return (
                entry.revision == revision
                and entry.first_seen is not None
                and (now - entry.first_seen).total_seconds() >= seconds
            )


def _settle_first_seen(
    store: _SettleStore, root: Path, folder_id: str, revision: str
) -> dt.datetime | None:
    """Return when the selected revision was first seen, if it is still current."""
    with store.lock:
        entry = store.entries.get((root, folder_id))
        return entry.first_seen if entry is not None and entry.revision == revision else None


class _IncomingState:
    """One app's receive coordination and independently locked settle observations."""

    def __init__(self) -> None:
        self.state_lock = threading.Lock()
        self.current: dict[str, Any] | None = None
        self.failed: deque[dict[str, Any]] = deque(maxlen=20)
        self.settle = _SettleStore()

    def _running_intake_id(self) -> str | None:
        """Read the current ID under the lock without holding it during filesystem scans."""
        with self.state_lock:
            return self.current.get("intake_id") if self.current is not None else None

    def adoption(self) -> dict[str, Any] | None:
        with self.state_lock:
            if self.current is None:
                return None
            return {
                key: self.current[key]
                for key in (
                    "folder_id",
                    "name",
                    "started_at",
                    "bytes_done",
                    "bytes_total",
                    "intake_id",
                )
            }

    def share_receive(self) -> dict[str, Any]:
        """Copy the live identified slot and bounded failures under the existing lock."""
        with self.state_lock:
            live = None
            if self.current is not None and self.current.get("intake_id") is not None:
                live = {
                    key: self.current[key]
                    for key in (
                        "folder_id",
                        "name",
                        "started_at",
                        "bytes_done",
                        "bytes_total",
                        "intake_id",
                        "operator",
                        "artifactclass",
                    )
                }
            return {"live": live, "failed": [dict(entry) for entry in self.failed]}


def install_default_state(app: FastAPI) -> None:
    app.state.incoming = _IncomingState()


@dataclass(frozen=True)
class _Configuration:
    incoming: Path
    share: Path
    landing: Path
    team: Path
    restored: Path
    previews: Path
    artifactclass: str
    settle_seconds: int

    @property
    def protected(self) -> tuple[Path, ...]:
        return self.landing, self.team, self.restored, self.previews


@contextmanager
def _read_engine(app_engine: Engine) -> Iterator[Engine]:
    engine = make_read_only_engine(app_engine.url.render_as_string(hide_password=False))
    try:
        yield engine
    finally:
        try:
            engine.dispose()
        except Exception:
            LOG.exception("Incoming read-only engine disposal failed")


def _configuration(app_engine: Engine, *, log: bool = True) -> _Configuration:
    setting = "SUTRA_INCOMING_ROOT"
    try:
        paths = {}
        for setting in (
            "SUTRA_INCOMING_ROOT",
            "SUTRA_SHARE_ROOT",
            "SUTRA_RECEIVE_LANDING_ROOT",
            "SUTRA_RESTORED_ROOT",
        ):
            raw = os.environ.get(setting, "")
            if not raw.strip() or "\0" in raw:
                raise ValueError("missing or malformed root")
            paths[setting] = Path(raw)
        setting = "SUTRA_INCOMING_ARTIFACTCLASS"
        artifactclass = os.environ.get(setting, "")
        if not artifactclass.strip() or not adopt._representable(artifactclass):
            raise ValueError("missing or malformed class")
        setting = "SUTRA_INCOMING_SETTLE_SECONDS"
        raw_seconds = os.environ.get(setting, "300")
        if re.fullmatch(r"[0-9]+", raw_seconds) is None:
            raise ValueError("not a non-negative decimal integer")
        seconds = int(raw_seconds)
        setting = "SUTRADHARA_CACHE_ROOT"
        previews = derivation_cache_root()
        for setting, path in paths.items():
            if not path.is_absolute():
                raise ValueError(f"{setting} is not absolute")
        setting = "SUTRA_INCOMING_ARTIFACTCLASS"
        with _read_engine(app_engine) as engine, Session(engine) as session:
            policy = session.get(ArtifactClassPolicyRecord, artifactclass)
            if policy is None or not policy.handover_team_root:
                raise ValueError("class has no team root")
            team = Path(policy.handover_team_root)
            if not team.is_absolute():
                raise ValueError("team root is not absolute")
        paths["SUTRA_INCOMING_ARTIFACTCLASS"] = team
        paths["SUTRADHARA_CACHE_ROOT"] = previews
        for setting, path in paths.items():
            paths[setting] = adopt._real_directory(path)
        incoming = paths["SUTRA_INCOMING_ROOT"]
        share = paths["SUTRA_SHARE_ROOT"]
        setting = "SUTRA_INCOMING_ROOT"
        if incoming == share or not incoming.is_relative_to(share):
            raise ValueError("incoming must lie strictly under share")
        ancestors = {adopt._identity(p) for p in incoming.parents}
        if adopt._identity(share) not in ancestors:
            raise ValueError("incoming does not have the share as an ancestor")
        incoming.relative_to(share).as_posix().encode("utf-8")
        incoming_ancestors = ancestors | {adopt._identity(incoming)}
        for setting in (
            "SUTRA_RECEIVE_LANDING_ROOT",
            "SUTRA_INCOMING_ARTIFACTCLASS",
            "SUTRA_RESTORED_ROOT",
            "SUTRADHARA_CACHE_ROOT",
        ):
            root = paths[setting]
            if adopt._contains(root, incoming) or adopt._identity(root) in incoming_ancestors:
                raise ValueError("protected root contains incoming")
        return _Configuration(
            incoming,
            share,
            paths["SUTRA_RECEIVE_LANDING_ROOT"],
            paths["SUTRA_INCOMING_ARTIFACTCLASS"],
            paths["SUTRA_RESTORED_ROOT"],
            paths["SUTRADHARA_CACHE_ROOT"],
            artifactclass,
            seconds,
        )
    except Exception:
        if log:
            LOG.exception("Incoming configuration failed at %s", setting)
        _error(503, "incoming_not_configured", f"Check {setting}.")


def _valid_id(name: str) -> bool:
    if not name or name.startswith(".") or any(char in name for char in "/\\\0"):
        return False
    try:
        name.encode("utf-8")
    except UnicodeError:
        return False
    return True


def _parse_id(text: str) -> tuple[str, ...] | None:
    """Split a folder id into its 1 to 8 names, joined by "/" beneath the incoming root.

    An empty name (a doubled, leading or trailing "/"), "." or "..", a hidden name and
    one holding a backslash or NUL fail `_valid_id`, wherever in the id they stand.
    """
    segments = tuple(text.split("/"))
    if len(segments) > _MAX_DEPTH or not all(_valid_id(segment) for segment in segments):
        return None
    return segments


def _enumerate(config: _Configuration, parent: tuple[str, ...] = ()) -> set[str] | None:
    """Row 9: the names in the incoming root (503 when unreadable) or in a folder beneath
    it (None when unreadable; the caller gives that route's outcome)."""
    try:
        with os.scandir(config.incoming.joinpath(*parent)) as scan:
            return {entry.name for entry in scan}
    except OSError:
        LOG.exception("Incoming enumeration failed")
        if parent:
            return None
        _error(503, "incoming_unavailable", "The incoming folder could not be read.")


@dataclass(frozen=True)
class _Resolved:
    code: str | None = None
    problems: tuple[str, ...] = ()
    inspection: adopt.FolderInspection | None = None
    ready: bool = False
    hidden: bool = False
    observed_at: dt.datetime | None = None
    problem_reasons: dict[str, str] = field(default_factory=dict)


def _vanished(child: Path) -> bool:
    try:
        _lstat(child)
    except FileNotFoundError:
        return True
    except OSError:
        pass
    return False


def _member(
    config: _Configuration,
    level: tuple[str, ...],
    names: set[str],
    store: _SettleStore,
    number: int,
) -> _Resolved | None:
    """Row 10's membership for one level: its name among its parent's, spelled exactly.

    Answered before any observation is taken, under the number the request reserved
    before it enumerated, so an id that names no folder is never stored or in flight.
    """
    if level[-1] in names:
        return None
    store.refused(config.incoming, "/".join(level), number, "folder_missing", known=False)
    return _Resolved(code="folder_missing", hidden=True)


def _locate(
    config: _Configuration, segments: tuple[str, ...], store: _SettleStore, number: int
) -> _Resolved | None:
    """Walk `segments` from the incoming root: rows 9-13 at every level, in order.

    A level is enumerated only after the level above it has passed, so nothing beneath
    a link, a protected root or a name spelled otherwise is read. Returns the outcome of
    the first level that fails (published under `number`, reserved by the caller before
    this walk, for the level it is about), or None when every level may be entered.
    """
    for depth in range(1, len(segments) + 1):
        level = segments[:depth]
        names = _enumerate(config, level[:-1])
        if names is None:
            return _Resolved(code="unreadable")
        failure = _member(config, level, names, store, number)
        if failure is not None:
            return failure
        failure = _check_level(config, config.incoming.joinpath(*level))
        if failure is not None:
            if failure.code is not None:
                store.refused(config.incoming, "/".join(level), number, failure.code, known=True)
            return failure
    return None


def _resolve(
    config: _Configuration,
    segments: tuple[str, ...],
    names: set[str],
    operator: str,
    label: str,
    engine: Engine,
    store: _SettleStore,
    number: int,
    open_probe: bool = True,
    *,
    running_intake_id: Callable[[], str | None] | None = None,
) -> _Resolved:
    """Resolve the folder `segments`, whose parent has passed the walk and holds `names`.

    Listing enrichment and the watcher omit probes; normal detail and Receives probe.
    """
    failure = _member(config, segments, names, store, number)
    if failure is not None:
        return failure
    folder_id = "/".join(segments)
    with store.observation(config.incoming, folder_id) as observed:
        result = _inspect_child(
            config,
            config.incoming.joinpath(*segments),
            operator,
            label,
            engine,
            open_probe=open_probe,
            running_intake_id=running_intake_id,
        )
        observed_at = _now()
        if result.inspection is not None:
            ready = store.inspected(
                config.incoming,
                folder_id,
                observed,
                result.inspection.revision,
                observed_at,
                config.settle_seconds,
            )
            return replace(result, ready=ready, observed_at=observed_at)
        if result.code is not None:
            store.refused(config.incoming, folder_id, observed, result.code, known=True)
        return replace(result, observed_at=observed_at)


def _find(
    config: _Configuration,
    segments: tuple[str, ...],
    operator: str,
    label: str,
    engine: Engine,
    store: _SettleStore,
    *,
    open_probe: bool = True,
    running_intake_id: Callable[[], str | None] | None = None,
) -> _Resolved:
    """One folder for the detail and the Receive: reserve, walk to its parent, resolve it."""
    number = store.reserve_listing()
    failure = _locate(config, segments[:-1], store, number)
    if failure is not None:
        return replace(failure, observed_at=_now())
    names = _enumerate(config, segments[:-1])
    if names is None:
        return _Resolved(code="unreadable", observed_at=_now())
    return _resolve(
        config,
        segments,
        names,
        operator,
        label,
        engine,
        store,
        number,
        open_probe=open_probe,
        running_intake_id=running_intake_id,
    )


def _check_level(config: _Configuration, child: Path) -> _Resolved | None:
    """Rows 10 (protected roots, lexically) to 13 for one level, never following a link.

    None when the level is an ordinary directory, separate from every protected root.
    """
    if any(
        adopt._contains(root, child) or adopt._contains(child, root) for root in config.protected
    ):
        return _Resolved(code="protected_area", hidden=True)
    try:
        found = _lstat(child)
    except FileNotFoundError:
        return _Resolved(code="folder_missing", hidden=True)
    except OSError:
        LOG.exception("Incoming child stat failed")
        return _Resolved(code="unreadable")
    if not stat.S_ISDIR(found.st_mode):
        return _Resolved(code="not_a_folder", hidden=True)
    try:
        if adopt._overlaps_protected(child, config.protected) is not None:
            return _Resolved(code="protected_area", hidden=True)
    except Exception:
        LOG.exception("Incoming protection check failed")
        return _Resolved(
            code="folder_missing" if _vanished(child) else "protected_area", hidden=True
        )
    return None


def _inspect_child(
    config: _Configuration,
    child: Path,
    operator: str,
    label: str,
    engine: Engine,
    open_probe: bool = True,
    *,
    running_intake_id: Callable[[], str | None] | None = None,
) -> _Resolved:
    """The folder's own level (rows 10-13), then row 14: adoption's inspection."""
    failure = _check_level(config, child)
    if failure is not None:
        return failure
    try:
        inspection = adopt.inspect_folder(
            child,
            landing_root=config.landing,
            share_root=config.share,
            restored_root=config.restored,
            previews_root=config.previews,
            artifactclass=config.artifactclass,
            operator=operator,
            label=label,
            engine=engine,
            open_probe=open_probe,
            running_intake_id=running_intake_id,
        )
        return _Resolved(inspection=inspection)
    except Exception as exc:
        if (
            isinstance(exc, adopt.AdoptionRefused)
            and exc.__cause__ is None
            and exc.code not in {"configuration", "adoption_residue"}
        ):
            LOG.info("Incoming inspection refused (%s): %r", exc.code, str(exc))
        else:
            LOG.exception("Incoming inspection refused or failed")
        if _vanished(child):
            return _Resolved(code="folder_missing", hidden=True)
        if isinstance(exc, adopt.AdoptionRefused):
            return _Resolved(
                code=exc.code, problems=exc.problems, problem_reasons=exc.problem_reasons
            )
        return _Resolved(code="unreadable" if isinstance(exc, OSError) else "refused")


def _folder(config: _Configuration, segments: tuple[str, ...], result: _Resolved) -> dict[str, Any]:
    """Build a checked row with its observation time and predicted hand-over destination."""
    from sutradhara import handover_fs
    from sutradhara.retention import handover_date_folder

    now = result.observed_at if result.observed_at is not None else _now()
    try:
        date = handover_date_folder(
            str(config.incoming.joinpath(*segments)), now
        ) or handover_fs.date_folder(now)
    except ValueError as exc:
        setting = str(exc).split(" ", 1)[0]
        LOG.exception("Incoming configuration failed at %s", setting)
        _error(503, "incoming_not_configured", f"Check {setting}.")
    team = (
        config.team.relative_to(config.share)
        if config.team.is_relative_to(config.share)
        else config.team
    )
    inspection = result.inspection
    state = "refused" if inspection is None else "ready" if result.ready else "still_being_written"
    return {
        "id": "/".join(segments),
        "name": segments[-1],
        "path": config.incoming.relative_to(config.share).joinpath(*segments).as_posix(),
        "handover_folder": team.joinpath(date).as_posix(),
        "state": state,
        "eligible": state == "ready",
        "status_line": _refusal(result.code or state)["reason"],
        "size_bytes": inspection.size_bytes if inspection is not None else None,
        "file_count": inspection.file_count if inspection is not None else None,
        # Directories directly inside: the screen offers to open a folder that has some.
        "subfolder_count": sum(
            kind == "directory" and "/" not in path for path, kind, _, _ in inspection.rows
        )
        if inspection is not None
        else None,
        "last_changed_at": _iso(inspection.last_changed_at) if inspection is not None else None,
        "revision": inspection.revision if inspection is not None else None,
        "checked_at": _iso(now),
        "refusal": None
        if state == "ready"
        else _refusal(
            result.code or "still_being_written",
            problems=result.problems,
            problem_reasons=result.problem_reasons,
            settle_seconds=config.settle_seconds,
        ),
    }


def _unchecked_folder(
    config: _Configuration, segments: tuple[str, ...], result: _Resolved
) -> dict[str, Any]:
    """Expose a guarded name or shallow refusal without implying inspected contents."""
    refusal = _refusal(result.code) if result.code is not None else None
    return {
        "id": "/".join(segments),
        "name": segments[-1],
        "path": config.incoming.relative_to(config.share).joinpath(*segments).as_posix(),
        "state": "refused" if refusal is not None else "unchecked",
        "eligible": False,
        "status_line": refusal["reason"] if refusal is not None else _REFUSALS["unchecked"],
        "size_bytes": None,
        "file_count": None,
        "subfolder_count": None,
        "last_changed_at": None,
        "revision": None,
        "handover_folder": None,
        "refusal": refusal,
        "checked_at": None,
    }


def _names_level(
    config: _Configuration, store: _SettleStore, above: tuple[str, ...], parent: str | None
) -> list[dict[str, Any]] | None:
    """Enumerate a guarded level once, publishing absence and shallow failures only.

    Ordinary directories acquire no inspected revision: names neither seed nor reset
    their settle age. Absence includes every name, even at the depth limit.
    """
    number = store.reserve_listing()
    names = _enumerate(config, above)
    if names is None:
        return None
    store.absent(config.incoming, names, number, parent)
    folders: list[dict[str, Any]] = []
    if len(above) == _MAX_DEPTH:
        return folders
    for name in sorted(names, key=lambda name: (name.casefold(), name)):
        if not _valid_id(name):
            continue
        child = (*above, name)
        result = _member(config, child, names, store, number)
        if result is None:
            folder_id = "/".join(child)
            with store.observation(config.incoming, folder_id) as observed:
                result = _check_level(config, config.incoming.joinpath(*child)) or _Resolved()
                if result.code is not None:
                    store.refused(config.incoming, folder_id, observed, result.code, known=True)
        if not result.hidden:
            folders.append(_unchecked_folder(config, child, result))
    return folders


def _directories(inspection: adopt.FolderInspection | None) -> list[dict[str, Any]]:
    if inspection is None:
        return []
    # Accumulate each row into its directory ancestors once, without an O(D*N) scan.
    totals = {
        path: {"size_bytes": 0, "file_count": 0, "latest": mtime}
        for path, kind, _, mtime in inspection.rows
        if kind == "directory"
    }
    for path, kind, size, mtime in inspection.rows:
        for parent in Path(path).parents:
            key = parent.as_posix()
            if key not in totals:
                continue
            row = totals[key]
            if kind == "file":
                row["size_bytes"] += size
                row["file_count"] += 1
            row["latest"] = max(row["latest"], mtime)
    return [
        {
            "path": key,
            "size_bytes": row["size_bytes"],
            "file_count": row["file_count"],
            "last_changed_at": _iso(
                dt.datetime.fromtimestamp(row["latest"] // 1_000_000_000, dt.UTC)
                + dt.timedelta(microseconds=(row["latest"] % 1_000_000_000) // 1000)
            ),
        }
        for key, row in sorted(totals.items())
    ]


def _viewer(request: Request) -> str:
    identity = parse_identity(request.headers)
    if not identity.has_capability("can_view"):
        _error(403, "forbidden", "You cannot view incoming folders.")
    return identity.operator_username


def _check_handover_date_settings(*, log: bool = True) -> None:
    """Reject invalid date settings before reading any incoming level, even an empty one."""
    from sutradhara import handover_fs

    try:
        handover_fs.date_folder(_now())
    except ValueError as exc:
        setting = str(exc).split(" ", 1)[0]
        if log:
            LOG.exception("Incoming configuration failed at %s", setting)
        _error(503, "incoming_not_configured", f"Check {setting}.")


@router.get("/intake-adoptions/current")
def current_adoption(request: Request) -> dict[str, Any]:
    """Read only this app's Receive slot, independently of incoming configuration."""
    _viewer(request)
    state: _IncomingState = request.app.state.incoming
    return {"as_of": _iso(_now()), "adoption": state.adoption()}


@router.get("/intake-adoptions/wrappers")
def adoption_wrappers(request: Request) -> dict[str, Any]:
    """List recovery candidates without acquiring locks or changing a wrapper."""
    _viewer(request)
    config = _configuration(request.app.state.engine)
    with _read_engine(request.app.state.engine) as engine:
        scan = adopt._scan_wrappers(config.landing)
        wrappers = []
        listing = list(scan.errors)
        for path in scan.paths:
            classification = adopt.classify_wrapper(path)
            running = (
                classification.intake_id is not None
                and held_process_lock_identity(
                    adopt.adoption_lock_directory(engine) / f"{classification.intake_id}.lock"
                )
                is not None
            )
            lines = adopt._residue_listing(config.landing, scan=adopt._WrapperScan([path], []))
            listing.extend(lines)
            wrappers.append(
                {
                    "name": path.name,
                    "intake_id": classification.intake_id,
                    "source_ref": classification.source_ref,
                    "state": "running"
                    if running
                    else {"A": "removable", "B": "put-back", "held": "held"}[classification.state],
                    "listing": lines,
                }
            )
    return {"wrappers": wrappers, "listing": listing}


@router.post("/intake-adoptions/wrappers/{name}/put-back")
def put_back_adoption_wrapper(name: str, request: Request) -> dict[str, Any]:
    """An administrator can recover an idle wrapper using the console's configured roots."""
    if not parse_identity(request.headers).has_capability("can_admin"):
        _error(403, "forbidden", "You cannot administer adoption wrappers.")
    config = _configuration(request.app.state.engine)
    with _read_engine(request.app.state.engine) as engine:
        result = adopt.put_back_wrapper(
            name,
            landing_root=config.landing,
            share_root=config.share,
            restored_root=config.restored,
            previews_root=config.previews,
            engine=engine,
        )
    return {"status": result.status, "line": result.line, "listing": result.listing}


def _sample_level(
    config: _Configuration,
    store: _SettleStore,
    above: tuple[str, ...],
    parent: str | None,
    operator: str,
    app_engine: Engine,
    on_child: Callable[[tuple[str, ...], _Resolved], None],
    *,
    admit: Callable[[bool], str | None] | None = None,
    running_intake_id: Callable[[], str | None] | None = None,
) -> str:
    """Publish one listing's observations, closing its engine before any early return.

    The route builds each row in the callback; a background sampler can instead
    collect child ids and interrupt admission without changing the settle rule.
    """
    number = store.reserve_listing()
    names = _enumerate(config, above)
    if names is None:
        return "failed"
    store.absent(config.incoming, names, number, parent)
    with _read_engine(app_engine) as engine:
        first = True
        for name in sorted(names, key=lambda name: (name.casefold(), name)):
            # Row 6: a name that cannot be an id, or one a level too deep, is omitted.
            if not _valid_id(name) or len(above) == _MAX_DEPTH:
                continue
            if admit is not None:
                outcome = admit(first)
                if outcome is not None:
                    return outcome
            first = False
            child = (*above, name)
            # Sampling moves nothing, so leave out the open of every payload file;
            # the detail and a Receive keep it, as does adoption itself.
            result = _resolve(
                config,
                child,
                names,
                operator,
                name,
                engine,
                store,
                number,
                open_probe=False,
                running_intake_id=running_intake_id,
            )
            on_child(child, result)
    return "completed"


@dataclass(frozen=True)
class _WatchSettings:
    """Bounded settings parsed once by the merged server's command."""

    depth: int
    pause_seconds: int
    interval_seconds: int


def _watch_wait(stop: threading.Event, seconds: float) -> bool:
    """Keep every watcher wait interruptible through one testable seam."""
    return stop.wait(seconds)


def start_incoming_watch_loop(
    app: FastAPI, settings: _WatchSettings
) -> tuple[threading.Event, threading.Thread]:
    """Warm this app's settle store through the same observations as a listing.

    Each breadth-first level revalidates configuration and yields to Receives.
    Queued ids are provisional until their parent completes; an interrupted
    parent is enumerated again after releasing its read engine.
    """
    state: _IncomingState = app.state.incoming
    app_engine: Engine = app.state.engine
    stop = threading.Event()

    def run() -> None:
        # One entry per level, remembering codes until that level completes.
        failures: dict[tuple[str, ...], set[str]] = {}
        configuration_failures: set[str] = set()
        while not stop.is_set():
            started = time.monotonic()
            attempted = completed = sampled = restarts = failed = vanished = 0
            slot_seconds = pacing_seconds = 0.0
            reason = "complete"
            visited: set[tuple[str, ...]] = set()
            baseline: tuple[Path, frozenset[Path]] | None = None
            pending: deque[tuple[tuple[str, ...], bool]] = deque([((), False)])

            def admit(first: bool) -> str | None:
                nonlocal pacing_seconds
                if not first and settings.pause_seconds:
                    before = time.monotonic()
                    stopped = _watch_wait(stop, settings.pause_seconds)
                    pacing_seconds += time.monotonic() - before
                    if stopped:
                        return "stopped"
                # The check follows the wait. No lock spans a wait or filesystem work.
                with state.state_lock:
                    if stop.is_set():
                        return "stopped"
                    if state.current is not None:
                        return "interrupted"
                return None

            try:
                first_level = True
                while pending:
                    above, retry = pending.popleft()
                    admission = admit(first_level or retry)
                    first_level = False
                    while admission == "interrupted":
                        before = time.monotonic()
                        stopped = _watch_wait(stop, 1.0)
                        slot_seconds += time.monotonic() - before
                        if stopped:
                            admission = "stopped"
                            break
                        admission = admit(True)
                    if admission == "stopped":
                        reason = "stop"
                        break
                    attempted += 1
                    visited.add(above)
                    # Preflight is deliberately outside the level's exception handler.
                    try:
                        config = _configuration(app_engine, log=False)
                        _check_handover_date_settings(log=False)
                    except HTTPException as exc:
                        # FastAPI accepts structured details despite the inherited str stub.
                        detail: Any = exc.detail
                        setting = (
                            re.fullmatch(r"Check ([A-Z][A-Z0-9_]*)\.", detail.get("detail", ""))
                            if exc.status_code == 503
                            and isinstance(detail, dict)
                            and detail.get("error") == "incoming_not_configured"
                            else None
                        )
                        if setting is None:
                            raise
                        key = setting[1]
                        if key not in configuration_failures:
                            LOG.warning("Incoming watch configuration_failure: Check %s.", key)
                            configuration_failures.add(key)
                        reason = "configuration_failure"
                        break
                    current = config.incoming, frozenset(config.protected)
                    if baseline is None:
                        baseline = current
                    elif current != baseline:
                        LOG.info("Incoming watch configuration_change before level %r", above)
                        reason = "configuration_change"
                        break

                    children: list[tuple[str, ...]] = []

                    def on_child(
                        child: tuple[str, ...],
                        result: _Resolved,
                        *,
                        queued: list[tuple[str, ...]] = children,
                    ) -> None:
                        nonlocal sampled
                        sampled += 1
                        if (
                            not result.hidden
                            and result.code != "protected_area"
                            and len(child) < settings.depth
                        ):
                            queued.append(child)

                    code = "unreadable"
                    exc_info: BaseException | None = None
                    try:
                        failure = (
                            _locate(config, above, state.settle, state.settle.reserve_listing())
                            if above
                            else None
                        )
                        if failure is not None:
                            outcome = "failed"
                            code = failure.code or "refused"
                        else:
                            outcome = _sample_level(
                                config,
                                state.settle,
                                above,
                                "/".join(above) if above else None,
                                _WATCH_OPERATOR,
                                app_engine,
                                on_child,
                                admit=admit,
                                running_intake_id=state._running_intake_id,
                            )
                    except Exception as exc:
                        outcome = "failed"
                        if isinstance(exc, HTTPException):
                            error_detail: Any = exc.detail
                            detail_code = (
                                error_detail.get("error", "unknown")
                                if isinstance(error_detail, dict)
                                else "unknown"
                            )
                            code = (
                                "incoming_unavailable"
                                if exc.status_code == 503 and detail_code == "incoming_unavailable"
                                else f"http_{exc.status_code}_{detail_code}"
                            )
                        else:
                            code = f"exception_{type(exc).__name__}"
                            exc_info = exc
                    try:
                        if outcome == "completed":
                            completed += 1
                            failures.pop(above, None)
                            pending.extend((child, False) for child in children)
                        elif outcome == "interrupted":
                            restarts += 1
                            pending.appendleft((above, True))
                        elif outcome == "stopped":
                            reason = "stop"
                            break
                        else:
                            if code == "folder_missing":
                                vanished += 1
                            else:
                                failed += 1
                                codes = failures.setdefault(above, set())
                                if code not in codes:
                                    LOG.warning(
                                        "Incoming watch level %r failed: %s",
                                        above,
                                        code,
                                        exc_info=exc_info,
                                    )
                                    codes.add(code)
                    finally:
                        exc_info = None
                    if stop.is_set():
                        reason = "stop"
                        break
            except Exception:
                LOG.warning("Incoming watch pass_failure", exc_info=True)
                reason = "pass_failure"
            if stop.is_set():
                reason = "stop"
            if reason == "complete":
                failures = {level: codes for level, codes in failures.items() if level in visited}
                configuration_failures.clear()
            LOG.info(
                "Incoming watch pass: end=%s duration_seconds=%.6f levels_attempted=%d "
                "levels_completed=%d children_sampled=%d receive_restarts=%d "
                "receive_wait_seconds=%.6f pacing_wait_seconds=%.6f "
                "levels_failed=%d levels_vanished=%d",
                reason,
                time.monotonic() - started,
                attempted,
                completed,
                sampled,
                restarts,
                slot_seconds,
                pacing_seconds,
                failed,
                vanished,
            )
            if reason == "stop" or _watch_wait(stop, settings.interval_seconds):
                return

    thread = threading.Thread(target=run, name="sutra-incoming-watch", daemon=True)
    thread.start()
    return stop, thread


@router.get("/incoming-folders")
def list_incoming(request: Request, parent: str | None = None) -> dict[str, Any]:
    """The folders directly inside `parent`, or inside the incoming root without one."""
    _viewer(request)
    config = _configuration(request.app.state.engine)
    _check_handover_date_settings()
    state: _IncomingState = request.app.state.incoming
    above: tuple[str, ...] = ()
    if parent is not None:
        parsed = _parse_id(parent)
        if parsed is None:
            _error(404, "not_found", "This incoming folder was not found.")
        above = parsed
        failure = _locate(config, above, state.settle, state.settle.reserve_listing())
        if failure is not None:
            if failure.hidden:
                _error(404, "not_found", "This incoming folder was not found.")
            _error(503, "incoming_unavailable", "The incoming folder could not be read.")
    folders = _names_level(config, state.settle, above, parent)
    if folders is None:
        _error(503, "incoming_unavailable", "The incoming folder could not be read.")
    return {
        "as_of": _iso(_now()),
        "settle_seconds": config.settle_seconds,
        "adoption": state.adoption(),
        "parent": parent,
        "folders": folders,
    }


@router.get("/incoming-folders/{folder_id:path}")
def incoming_detail(
    folder_id: str, request: Request, purpose: Literal["listing", "detail"] = "detail"
) -> dict[str, Any]:
    """Inspect with the live wrapper exempted; listing also omits regular-file opens."""
    operator = _viewer(request)
    config = _configuration(request.app.state.engine)
    _check_handover_date_settings()
    segments = _parse_id(folder_id)
    if segments is None:
        _error(404, "not_found", "This incoming folder was not found.")
    state: _IncomingState = request.app.state.incoming

    with _read_engine(request.app.state.engine) as engine:
        result = _find(
            config,
            segments,
            operator,
            segments[-1],
            engine,
            state.settle,
            open_probe=purpose != "listing",
            running_intake_id=state._running_intake_id,
        )
    if result.hidden:
        _error(404, "not_found", "This incoming folder was not found.")
    return {
        "folder": _folder(config, segments, result),
        "directories": _directories(result.inspection),
    }


class _ReceiveItem(BaseModel):
    """Strict input strings; identity and source configuration remain server held."""

    model_config = ConfigDict(extra="forbid")
    folder_id: StrictStr
    revision: StrictStr
    name: StrictStr

    @field_validator("folder_id", "name", "revision")
    @classmethod
    def encodable_string(cls, value: str) -> str:
        value.encode("utf-8")
        return value


class _ReceiveRequest(BaseModel):
    """Validate the entire batch before inspecting or admitting any item."""

    model_config = ConfigDict(extra="forbid")
    items: list[_ReceiveItem] = Field(min_length=1, max_length=100)


def _post_refusal(
    code: str,
    *,
    problems: tuple[str, ...] = (),
    settle_seconds: int = 0,
    problem_reasons: dict[str, str] | None = None,
) -> dict[str, Any]:
    return {
        "status": "refused",
        **_refusal(
            code, problems=problems, settle_seconds=settle_seconds, problem_reasons=problem_reasons
        ),
    }


def _receive_worker(
    app_engine: Engine,
    state: _IncomingState,
    token: object,
    operator: str,
    config: _Configuration,
    body: _ReceiveItem,
    segments: tuple[str, ...],
    name: str,
    observe_start: Callable[[dt.datetime], None],
) -> dict[str, Any]:
    """Own the Activity slot through exposure and read-engine disposal.

    `name` is the delivery's effective name; `body.name` stays as it was sent.
    """
    with state.state_lock:
        if state.current is None or state.current["token"] is not token:
            return {}
        state.current["started"] = True
    response = None
    adoption_failed = False

    def minted(identifier: str, started_at: dt.datetime) -> None:
        observe_start(started_at)
        with state.state_lock:
            if state.current is not None and state.current["token"] is token:
                state.current["intake_id"] = identifier
                state.current["started_at"] = _iso(started_at)
                state.failed = deque(
                    (entry for entry in state.failed if entry["intake_id"] != identifier),
                    maxlen=20,
                )

    def progress(done: int, total: int) -> None:
        with state.state_lock:
            if state.current is not None and state.current["token"] is token:
                state.current["bytes_done"] = done
                state.current["bytes_total"] = total

    try:
        with _read_engine(app_engine) as engine:
            result = _find(config, segments, operator, name, engine, state.settle)
            if result.inspection is None:
                return _post_refusal(
                    result.code or "refused",
                    problems=result.problems,
                    problem_reasons=result.problem_reasons,
                )
            if result.inspection.revision != body.revision:
                return _post_refusal("folder_changed")
            if not result.ready:
                return _post_refusal("still_being_written", settle_seconds=config.settle_seconds)
            # Reserved before adoption reads the folder: a refusal must not outrank an
            # inspection published while adoption ran.
            with state.settle.observation(config.incoming, body.folder_id) as number:
                try:
                    adopted = adopt.adopt_intake(
                        config.incoming.joinpath(*segments),
                        landing_root=config.landing,
                        share_root=config.share,
                        restored_root=config.restored,
                        previews_root=config.previews,
                        artifactclass=config.artifactclass,
                        operator=operator,
                        engine=engine,
                        label=name,
                        expected_revision=body.revision,
                        progress=progress,
                        minted=minted,
                    )
                except adopt.AdoptionRefused as exc:
                    if exc.__cause__ is None and exc.code not in {
                        "configuration",
                        "adoption_residue",
                    }:
                        LOG.info("Incoming adoption refused (%s): %r", exc.code, str(exc))
                    else:
                        LOG.exception("Incoming adoption refused")
                    state.settle.refused(
                        config.incoming, body.folder_id, number, exc.code, known=True
                    )
                    return _post_refusal(
                        exc.code, problems=exc.problems, problem_reasons=exc.problem_reasons
                    )
                except adopt.AdoptionFailed:
                    LOG.exception("Incoming adoption failed")
                    state.settle.refused(
                        config.incoming, body.folder_id, number, "folder_changed", known=True
                    )
                    adoption_failed = True
                    return {"status": "failed", **ADOPTION_FAILED_ATTENTION}
            # A fresh number once adoption has returned: the folder, and all beneath it, left.
            with state.settle.observation(config.incoming, body.folder_id) as number:
                state.settle.refused(
                    config.incoming, body.folder_id, number, "folder_missing", known=True
                )
            response = {
                "status": "adopted",
                "intake_id": adopted.intake_id,
                "warning": _REFUSALS["adopted_warning"] if adopted.warning is not None else None,
            }
            if adopted.warning is not None:
                LOG.error("Incoming adoption warning: %s", adopted.warning)
            return response
    finally:
        # Independent of the engine context: disposal failure must not retain ownership.
        failed_at = _iso(_now()) if adoption_failed else None
        with state.state_lock:
            if state.current is not None and state.current["token"] is token:
                identifier = state.current["intake_id"]
                if adoption_failed and identifier is not None:
                    state.failed = deque(
                        (entry for entry in state.failed if entry["intake_id"] != identifier),
                        maxlen=20,
                    )
                    state.failed.append(
                        {
                            "intake_id": identifier,
                            "name": state.current["name"],
                            "operator": state.current["operator"],
                            "artifactclass": state.current["artifactclass"],
                            "started_at": state.current["started_at"],
                            "failed_at": failed_at,
                        }
                    )
                state.current = None


@router.post("/intake-adoptions", status_code=202)
def receive_incoming(request: Request, body: _ReceiveRequest) -> dict[str, Any]:
    """Commit a batch's waiting snapshots before acknowledging acceptance."""
    from sutradhara.api.receive_queue import admit, receiver

    return admit(request.app, receiver(request), body.items)

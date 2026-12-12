"""Advisory bundle progress shared by workers and request-time readers.

Only the locked work root and the daemon snapshot cross process boundaries.
The caller uses the ledger to decide whether a build or a copy is still current.
"""

from __future__ import annotations

import datetime as dt
import fcntl
import json
import logging
import os
import re
import stat
import tempfile
from collections.abc import Callable, Iterator, Sequence
from contextlib import closing, contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

import grpc
from sqlalchemy import select
from sqlalchemy.orm import Session, lazyload

from sutradhara._proto import layer5_pb2_grpc
from sutradhara.backend.remanence import (
    LiveDriveStatus,
    _grpc_channel_options,
    _grpc_target,
    _LibraryClient,
    live_drive_status,
)
from sutradhara.catalog.models import Backend
from sutradhara.catalog.types import BackendKind
from sutradhara.work_dirs import DIRECTORY_FLAGS, marker_matches, work_root

logger = logging.getLogger(__name__)
_SIDECAR = ".write-progress.json"


@dataclass(frozen=True)
class RemanenceClients:
    """Injected clients remain caller-owned. Close only channels opened here."""

    library: Any | None
    catalog: Any | None
    channel: grpc.Channel | None = None

    def close(self) -> None:
        if self.channel is not None:
            self.channel.close()


def remanence_endpoint(app: Any, session: Session) -> str | None:
    """Resolve the configured daemon or the first configured tape backend in name order."""
    configured = getattr(app.state, "remanence_endpoint", None)
    if isinstance(configured, str) and configured:
        return configured
    rows = session.scalars(
        select(Backend)
        .options(lazyload("*"))
        .where(Backend.kind == BackendKind.REM_TAPE)
        .order_by(Backend.name, Backend.id)
    )
    for backend in rows:
        endpoint = (backend.config or {}).get("daemon_endpoint")
        if isinstance(endpoint, str) and endpoint:
            return endpoint
    return None


def remanence_clients(app: Any, endpoint_lookup: Callable[[], str | None]) -> RemanenceClients:
    """Use injected clients first, resolving an endpoint only when needed."""
    library = getattr(app.state, "remanence_library_client", None)
    catalog = getattr(app.state, "remanence_catalog_client", None)
    if library is not None or catalog is not None:
        return RemanenceClients(library=library, catalog=catalog)
    endpoint = endpoint_lookup()
    if endpoint is None:
        return RemanenceClients(library=None, catalog=None)
    channel = grpc.insecure_channel(_grpc_target(endpoint), options=_grpc_channel_options(endpoint))
    return RemanenceClients(
        library=layer5_pb2_grpc.LibraryServiceStub(channel),  # type: ignore[no-untyped-call]
        catalog=layer5_pb2_grpc.CatalogStub(channel),  # type: ignore[no-untyped-call]
        channel=channel,
    )


def live_drive_status_for(app: Any, session: Session) -> LiveDriveStatus | None:
    """Fetch once per request with the caller's session, after finding a live sidecar."""
    try:
        with closing(remanence_clients(app, lambda: remanence_endpoint(app, session))) as clients:
            return live_drive_status(clients.library) if clients.library is not None else None
    except Exception:
        logger.debug("Cannot sample progress from Remanence", exc_info=True)
        return None


@dataclass(frozen=True)
class BuildProgress:
    """Raw artifact sizes, including framing. Only the display clamps the bar."""

    prepared_bytes: int
    estimated_bytes: int
    phase: Literal["building", "finishing"]


@dataclass(frozen=True)
class WriteProgress:
    """Copy observations without host paths, hardware identities or session IDs."""

    copy_index: int | None
    copy_count: int | None
    written_bytes: int | None
    feed_bytes_per_second: int | None
    sampled_at: str | None
    readback_started_at: str | None


@contextmanager
def _directory(name: str | Path, parent: int | None = None) -> Iterator[int]:
    fd = os.open(name, DIRECTORY_FLAGS, dir_fd=parent)
    try:
        yield fd
    finally:
        os.close(fd)


def _live(fd: int) -> bool:
    if not marker_matches(fd):
        return False
    try:
        fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
    except BlockingIOError:
        return True
    return False


def _prefixes(bundle_id: str) -> tuple[str, str]:
    if not bundle_id or "/" in bundle_id or bundle_id in {".", ".."}:
        raise ValueError("invalid bundle ID")
    return f"sutradhara-bundle-{bundle_id}-", f"sutradhara-bundle-repair-{bundle_id}-"


def find_live_work_dir(bundle_id: str) -> Path | None:
    """Locate a single worker-locked flush or repair root. Never serialize this path."""
    try:
        prefixes = _prefixes(bundle_id)
        root = work_root()
        found = None
        with _directory(root) as parent:
            for name in os.listdir(parent):
                if not name.startswith(prefixes):
                    continue
                try:
                    with _directory(name, parent) as fd:
                        if _live(fd):
                            if found is not None:
                                return None
                            found = root / name
                except (FileNotFoundError, NotADirectoryError):
                    continue
        return found
    except Exception:
        logger.debug("Cannot locate live bundle work", exc_info=True)
        return None


@contextmanager
def _live_root(path: Path) -> Iterator[int]:
    # Recheck liveness when sampling. The worker may have finished since discovery.
    root = work_root()
    if path.parent != root or not path.name.startswith("sutradhara-bundle-"):
        raise ValueError("invalid bundle work directory")
    with _directory(root) as parent, _directory(path.name, parent) as fd:
        if not _live(fd):
            raise ValueError("inactive bundle work directory")
        yield fd


def sample_build_progress(
    work_dir: Path, *, bundle_id: str, total_bytes: int, target_count: int
) -> BuildProgress | None:
    """Sample the latest flush attempt or repair build until the first write starts.

    Pass the bundle's input bytes and expected build target count, including targets
    whose directories have yet to appear.
    """
    try:
        flush, repair = _prefixes(bundle_id)
        if total_bytes < 0 or target_count <= 0 or not work_dir.name.startswith((flush, repair)):
            return None
        artifact = rf"{re.escape(bundle_id)}-(?:.+\.rem-object|d2tar-raw\.tar)"
        names = re.compile(rf"(?:{artifact}|\.{artifact}\.tmp\.[0-9]+)")
        sizes = []
        with _live_root(work_dir) as root:
            if work_dir.name.startswith(repair):
                attempt = "build"
            else:
                attempts = [n for n in os.listdir(root) if re.fullmatch(r"attempt-[0-9]+", n)]
                attempt = max(attempts, key=lambda n: int(n.removeprefix("attempt-")))
            with _directory(attempt, root) as build:
                for target in os.listdir(build):
                    if not re.fullmatch(r"target-[0-9]{2,}-.+", target):
                        continue
                    with _directory(target, build) as directory:
                        size = 0
                        for name in os.listdir(directory):
                            if names.fullmatch(name):
                                info = os.stat(name, dir_fd=directory, follow_symlinks=False)
                                if not stat.S_ISREG(info.st_mode):
                                    return None
                                size += info.st_size
                        sizes.append(size)
        if not sizes or len(sizes) > target_count:
            return None
        complete = len(sizes) == target_count and all(size >= total_bytes for size in sizes)
        return BuildProgress(
            sum(sizes), total_bytes * target_count, "finishing" if complete else "building"
        )
    except Exception:
        logger.debug("Cannot sample bundle build", exc_info=True)
        return None


@dataclass(frozen=True)
class _CopyContext:
    work_dir_root: Path
    pool_id: str
    copy_index: int | None
    copy_count: int


_current: ContextVar[_CopyContext | None] = ContextVar("bundle_copy_progress", default=None)


@contextmanager
def bind_copy_progress(
    work_dir_root: Path | None, pool_id: str, pool_ids: Sequence[str]
) -> Iterator[None]:
    """Bind one media operation using the full target order, including skipped pools."""
    context = None
    if work_dir_root is not None:
        try:
            index = pool_ids.index(pool_id) + 1 if pool_id in pool_ids else None
            context = _CopyContext(work_dir_root, pool_id, index, len(pool_ids))
            # A failed sample or a lookup-only read must not inherit the previous copy.
            (work_dir_root / _SIDECAR).unlink(missing_ok=True)
        except Exception:
            logger.debug("Cannot reset copy progress", exc_info=True)
    token = _current.set(context)
    try:
        yield
    finally:
        _current.reset(token)


def _publish(root: Path, payload: dict[str, Any]) -> None:
    fd, name = tempfile.mkstemp(dir=root)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as tmp:
            json.dump(payload, tmp)
        os.replace(name, root / _SIDECAR)
    except Exception:
        Path(name).unlink(missing_ok=True)
        raise


def record_write_open(client: _LibraryClient, session_id: bytes) -> None:
    """Capture a baseline under open_batch's exception guard, only for a bound job."""
    context = _current.get()
    if context is None:
        return
    snapshot = live_drive_status(client)
    if snapshot is None:
        return
    match = snapshot.session_drive(session_id.hex())
    if match is None:
        return
    serial, drive = match
    _publish(
        context.work_dir_root,
        {
            "session_id": drive.session_id,
            "drive_uuid": drive.drive_uuid,
            "library_serial": serial,
            "drive_bay": drive.drive_bay,
            "baseline_write_bytes": drive.lifetime_write_bytes,
            "counter_epoch": drive.counter_epoch,
            "sampled_at": snapshot.sampled_at,
            "copy_index": context.copy_index,
            "copy_count": context.copy_count,
            "pool_id": context.pool_id,
        },
    )


def _read_sidecar(root: int) -> dict[str, Any]:
    fd = os.open(_SIDECAR, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW, dir_fd=root)
    with os.fdopen(fd, "rb") as file:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_size > 16384:
            raise ValueError("invalid write progress file")
        data = json.loads(file.read(16385))
    if not isinstance(data, dict):
        raise ValueError("invalid write progress")
    return data


def mark_readback_started() -> None:
    """Publish the start even for lookup-only repairs with no write baseline."""
    context = _current.get()
    if context is None:
        return
    try:
        root = context.work_dir_root
        try:
            with _directory(root) as fd:
                data = _read_sidecar(fd)
            if data.get("pool_id") != context.pool_id:
                data = {}
        except (FileNotFoundError, ValueError):
            data = {}
        data["readback_started_at"] = dt.datetime.now(dt.UTC).isoformat()
        _publish(root, data)
    except Exception:
        logger.debug("Cannot record copy read-back", exc_info=True)


def _timestamp(value: str | None) -> str | None:
    if value is not None and (
        value[10:11] != "T" or dt.datetime.fromisoformat(value).tzinfo is None
    ):
        raise ValueError("invalid progress timestamp")
    return value


def sample_write_progress(
    work_dir: Path, live_drives: LiveDriveStatus | None
) -> WriteProgress | None:
    """Join the live sidecar to one shared snapshot. Pass None for sidecar-only reads.

    Missing or corrupt files give None. A missing or mismatched counter leaves the
    byte figure unknown without losing independent read-back evidence.
    """
    try:
        with _live_root(work_dir) as root:
            data = _read_sidecar(root)
        readback = _timestamp(data.get("readback_started_at"))
        if readback is not None and len(data) == 1:
            return WriteProgress(None, None, None, None, None, readback)
        # Do not join partial or malformed data to a live session.
        _timestamp(data["sampled_at"])
        if not isinstance(data["pool_id"], str) or not isinstance(data["library_serial"], str):
            return None
        uuid = data["drive_uuid"]
        if uuid is not None and (
            not isinstance(uuid, str) or not re.fullmatch(r"(?:[a-f0-9]{2})*", uuid)
        ):
            return None
        index, count = data["copy_index"], data["copy_count"]
        if type(index) is not int or type(count) is not int or not 1 <= index <= count:
            return None
        baseline, epoch = data["baseline_write_bytes"], data["counter_epoch"]
        if any(
            v is not None and (type(v) is not int or v < 0)
            for v in (baseline, epoch, data["drive_bay"])
        ):
            return None
        session_id = data["session_id"]
        if not isinstance(session_id, str) or not re.fullmatch(r"(?:[a-f0-9]{2})+", session_id):
            return None
        written = rate = sampled = None
        if live_drives is not None and (match := live_drives.session_drive(session_id)):
            _, drive = match
            current = drive.lifetime_write_bytes
            if (
                epoch is not None
                and drive.counter_epoch == epoch
                and baseline is not None
                and current is not None
                and current >= baseline
            ):
                written = current - baseline
                rate = drive.feed_bytes_per_second
                sampled = _timestamp(live_drives.sampled_at)
        return WriteProgress(index, count, written, rate, sampled, readback)
    except Exception:
        logger.debug("Cannot sample copy progress", exc_info=True)
        return None

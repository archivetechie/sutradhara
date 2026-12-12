"""Console preview read model and playback of recorded preview-v1 facts.

Selection and privacy are catalogue decisions made in one read snapshot. A
ready row promises a bound fact, not a file: playback separately checks the
configured cache using directory descriptors and never reopens a checked path.
"""

from __future__ import annotations

import base64
import binascii
import json
import logging
import os
import re
import stat
import threading
from collections.abc import AsyncIterator, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import NoReturn, cast

import anyio
from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import JSONResponse, Response, StreamingResponse
from sqlalchemy import Engine, select
from sqlalchemy.orm import Session
from starlette.types import Receive, Scope, Send

from sutradhara.api.console import require_view, sanitize_text
from sutradhara.api.identity import Identity, parse_identity
from sutradhara.artifactclass_policy import hdcache_privacy_capability_map_from_env
from sutradhara.catalog.facts import preview_fact
from sutradhara.catalog.models import AssetDerivation, IngestItem, Intake
from sutradhara.catalog.types import IntakeStatus, MediaKind
from sutradhara.hdcache.fill import effective_privacy_level
from sutradhara.intake import media_kind_for_path
from sutradhara.jobs.config import derivation_cache_root
from sutradhara.jobs.models import ReconciliationCondition
from sutradhara.jobs.reconcilers.conditions import CONDITION_BLOCKED
from sutradhara.jobs.reconcilers.derivation import (
    _PREVIEW_MIN_BYTES,
    derivation_entries_for_intake,
    make_target_key,
)
from sutradhara.jobs.reconcilers.derivation import DOMAIN as DERIVATION_DOMAIN
from sutradhara.jobs.reconcilers.profiles import entries_for
from sutradhara.occurrence import _original_predicate

router = APIRouter()
LOG = logging.getLogger(__name__)
_PRIVATE = {"Cache-Control": "private, no-store"}
_DIGITS = re.compile(r"[0-9]+")
_PREVIEW_REASONS = {
    "stderr-pattern:damage": "damage",
    "stderr-pattern:capability": "capability",
    "no-video-stream": "no_video_stream",
}


def _error(status: int, code: str, message: str) -> NoReturn:
    raise HTTPException(status, {"error": code, "detail": message}, headers=_PRIVATE)


def _viewer(request: Request) -> Identity:
    try:
        return require_view(parse_identity(request.headers))
    except HTTPException as exc:
        exc.headers = {**(exc.headers or {}), **_PRIVATE}
        raise


@contextmanager
def _snapshot(engine: Engine) -> Iterator[Session]:
    try:
        with Session(engine) as session:
            connection = session.connection()
            if connection.dialect.name == "sqlite":
                connection.exec_driver_sql("BEGIN")
            yield session
    except HTTPException:
        raise
    except Exception:
        LOG.exception("Preview catalogue read failed")
        _error(503, "unavailable", "The catalogue could not be read.")


def _permitted(session: Session, digest: bytes, identity: Identity) -> bool:
    try:
        level = effective_privacy_level(session, digest)
        if level == "none":
            return True
        capability = hdcache_privacy_capability_map_from_env().get(level)
        if capability is None:
            LOG.warning("Preview privacy level has no mapped capability")
            return False
        return identity.has_capability(capability)
    except Exception:
        LOG.exception("Preview privacy read failed; denying access")
        return False


@dataclass(frozen=True)
class _Preview:
    path: str
    digest: str
    size: int


def _bound_preview(item: IngestItem) -> _Preview | None:
    intake_id = item.intake_id
    if intake_id in ("", ".", "..") or any(c in intake_id for c in "/\\\0"):
        return None
    try:
        fact = preview_fact(item)
    except (AttributeError, TypeError):
        LOG.warning("Invalid preview metadata container for item %s", item.id, exc_info=True)
        return None
    if fact is None or fact["path"] != f"{intake_id}/{item.as_received_path}.preview.mp4":
        return None
    # preview_fact has validated each type, including a non-negative integer size.
    return _Preview(fact["path"], cast(str, fact["sha256"]), cast(int, fact["size"]))


def _donor(session: Session, digest: bytes) -> _Preview | None:
    candidates = session.scalars(
        select(IngestItem)
        .where(
            IngestItem.logical_asset_hash == digest,
            ~select(AssetDerivation.id)
            .where(AssetDerivation.derived_item_id == IngestItem.id)
            .correlate(IngestItem)
            .exists(),
        )
        .order_by(IngestItem.created_at.desc(), IngestItem.id.desc())
    )
    for item in candidates:
        if (fact := _bound_preview(item)) is not None:
            return fact
    return None


def _query(request: Request, intake_id: str) -> tuple[int, bool, tuple[str, int] | None]:
    def invalid() -> NoReturn:
        _error(400, "bad_request", "The query is not valid.")

    params = request.query_params
    for name in params:
        if len(params.getlist(name)) > 1:
            invalid()
    raw_limit = params.get("limit") or "200"
    # Compare before conversion, including arbitrarily long input numerals.
    normalized = raw_limit.lstrip("0") or "0"
    if not _DIGITS.fullmatch(raw_limit) or len(normalized) > 3:
        invalid()
    limit = int(normalized)
    if not 1 <= limit <= 200:
        invalid()
    raw_video = params.get("video_only") or "false"
    if raw_video not in ("true", "false"):
        invalid()
    video = raw_video == "true"
    cursor = None
    if token := params.get("cursor"):
        try:
            data = json.loads(
                base64.b64decode(token.encode("ascii"), altchars=b"-_", validate=True)
            )
            if (
                not isinstance(data, list)
                or len(data) != 4
                or data[0] != intake_id
                or type(data[1]) is not bool
                or data[1] != video
                or not isinstance(data[2], str)
                or type(data[3]) is not int
                or not 0 <= data[3] <= 2**63 - 1
            ):
                invalid()
            data[2].encode("utf-8")
            cursor = (data[2], data[3])
        except (ValueError, UnicodeError, binascii.Error, RecursionError):
            invalid()
    return limit, video, cursor


def _cursor(intake_id: str, video: bool, item: IngestItem) -> str:
    data = json.dumps([intake_id, video, item.virtual_path, item.id], ensure_ascii=True)
    return base64.urlsafe_b64encode(data.encode("ascii")).decode("ascii")


def _blocked_previews(
    session: Session, items: list[IngestItem], identity: Identity
) -> dict[int, tuple[str, str | None]]:
    """Fetch only blocked transcodes on this page. Other states can hold private notes."""
    keys = {make_target_key(item.id, "transcode"): item.id for item in items}
    if not keys:
        return {}
    is_admin = identity.has_capability("can_admin")
    condition = ReconciliationCondition
    rows = session.execute(
        select(condition.target_key, condition.reason, condition.message).where(
            condition.domain == DERIVATION_DOMAIN,
            condition.condition == CONDITION_BLOCKED,
            condition.target_key.in_(keys),
        )
    )
    return {
        keys[key]: (
            _PREVIEW_REASONS.get(reason or "", "blocked"),
            sanitize_text(message) if is_admin and message is not None else None,
        )
        for key, reason, message in rows
    }


def _item_payload(
    session: Session,
    intake: Intake,
    item: IngestItem,
    wanted: set[int],
    identity: Identity,
    *,
    camera_proxy_skips: dict[int, str],
    blocked: tuple[str, str | None] | None,
) -> dict[str, object]:
    url = None
    reason = None
    if _bound_preview(item) is not None:
        url = f"/api/ui/previews/{item.id}"
    elif _donor(session, item.logical_asset_hash) is not None:
        url = f"/api/ui/previews/by-sha256/{item.logical_asset_hash.hex()}"
    if url is not None:
        status = "ready"
        if not _permitted(session, item.logical_asset_hash, identity):
            status, reason, url = "unavailable", "restricted", None
    elif intake.status != IntakeStatus.REGISTERED:
        status, reason = "unavailable", "not_registered"
    elif item.id in wanted:
        status, reason = "unavailable", "not_made"
    elif not intake.requested_profile:
        status, reason = "no_preview_by_design", "not_requested"
    elif not any(
        fact.kind == "preview-v1"
        for entry in entries_for(
            item.artifactclass, intake.requested_profile, media_kind_for_path(item.as_received_path)
        )
        for fact in entry.produces
    ):
        status, reason = "no_preview_by_design", "not_in_profile"
    elif item.as_received_path.rsplit("/", 1)[-1].startswith("._"):
        status, reason = "no_preview_by_design", "apple_double"
    elif item.size_bytes < _PREVIEW_MIN_BYTES:
        status, reason = "no_preview_by_design", "below_size_floor"
    elif item.id in camera_proxy_skips:
        status, reason = "no_preview_by_design", "camera_proxy"
    else:
        status, reason = "unavailable", "not_made"
    message = None
    if reason == "not_made" and blocked is not None:
        reason, message = blocked
    preview = {"status": status, "reason": reason, "message": message, "url": url}
    if reason == "camera_proxy":
        preview["rule"] = camera_proxy_skips[item.id]
    return {
        "id": str(item.id),
        "virtual_path": sanitize_text(item.virtual_path),
        "size_bytes": item.size_bytes,
        "content_sha256": item.logical_asset_hash.hex(),
        "preview_available": status == "ready",
        "preview": preview,
    }


@router.get("/api/ui/intakes/{intake_id}/items")
def get_items(request: Request, intake_id: str) -> JSONResponse:
    """List originals in stored path order, with recorded preview availability."""
    identity = _viewer(request)
    limit, video, cursor = _query(request, intake_id)
    with _snapshot(request.app.state.engine) as session:
        intake = session.get(Intake, intake_id)
        if intake is None:
            _error(404, "not_found", "No such delivery.")
        camera_proxy_skips: dict[int, str] = {}
        wanted = {
            item_id
            for item_id, entry in derivation_entries_for_intake(
                session, intake, with_window=False, camera_proxy_skips=camera_proxy_skips
            )
            if any(fact.kind == "preview-v1" for fact in entry.produces)
        }
        query = select(IngestItem).where(_original_predicate(intake))
        if cursor is not None:
            path, item_id = cursor
            query = query.where(
                (IngestItem.virtual_path > path)
                | ((IngestItem.virtual_path == path) & (IngestItem.id > item_id))
            )
        matches = []
        for item in session.scalars(query.order_by(IngestItem.virtual_path, IngestItem.id)):
            if video and media_kind_for_path(item.as_received_path) != MediaKind.VIDEO:
                continue
            matches.append(item)
            if len(matches) > limit:
                break
        next_cursor = (
            _cursor(intake_id, video, matches[limit - 1]) if len(matches) > limit else None
        )
        page = matches[:limit]
        blocked = _blocked_previews(session, page, identity)
        payload = [
            _item_payload(
                session,
                intake,
                item,
                wanted,
                identity,
                camera_proxy_skips=camera_proxy_skips,
                blocked=blocked.get(item.id),
            )
            for item in page
        ]
    return JSONResponse({"items": payload, "next_cursor": next_cursor}, headers=_PRIVATE)


def _missing() -> NoReturn:
    _error(404, "not_found", "No preview is available.")


def _privacy_gate(session: Session, digest: bytes, identity: Identity) -> None:
    if not _permitted(session, digest, identity):
        _error(403, "forbidden", "This content needs a permission you do not have.")


# The literal by-sha256 route precedes the item route, for router discovery too.
@router.get("/api/ui/previews/by-sha256/{sha256}")
def get_preview_by_sha256(request: Request, sha256: str) -> Response:
    """Play the newest bound original's preview, after content-wide privacy."""
    identity = _viewer(request)
    if re.fullmatch(r"[0-9a-f]{64}", sha256) is None:
        _missing()
    digest = bytes.fromhex(sha256)
    with _snapshot(request.app.state.engine) as session:
        _privacy_gate(session, digest, identity)
        preview = _donor(session, digest)
        if preview is None:
            _missing()
    return _PreviewResponse(request, preview)


@router.get("/api/ui/previews/{item_id}")
def get_preview(request: Request, item_id: str) -> Response:
    """Play this original's own bound preview; the URL has no intake context."""
    identity = _viewer(request)
    number = item_id.lstrip("0") or "0"
    if not _DIGITS.fullmatch(item_id) or not _decimal_le(number, str(2**63 - 1)):
        _missing()
    with _snapshot(request.app.state.engine) as session:
        item = session.get(IngestItem, int(number))
        if item is None:
            _missing()
        _privacy_gate(session, item.logical_asset_hash, identity)
        if (
            session.scalar(
                select(AssetDerivation.id)
                .where(AssetDerivation.derived_item_id == item.id)
                .limit(1)
            )
            is not None
        ):
            _missing()
        preview = _bound_preview(item)
        if preview is None:
            _missing()
    return _PreviewResponse(request, preview)


def _decimal_le(a: str, b: str) -> bool:
    """Compare normalized ASCII decimals without converting unbounded input."""
    return (len(a), a) <= (len(b), b)


def _range_error(size: int | None = None) -> JSONResponse:
    if size is None:
        return JSONResponse(
            {
                "detail": {
                    "error": "bad_range",
                    "detail": "The Range header is not one valid byte range.",
                }
            },
            status_code=400,
            headers=_PRIVATE,
        )
    return JSONResponse(
        {
            "detail": {
                "error": "range_not_satisfiable",
                "detail": "The range is outside the preview.",
            }
        },
        status_code=416,
        headers={**_PRIVATE, "Content-Range": f"bytes */{size}"},
    )


def _byte_range(request: Request, size: int, etag: str) -> tuple[int, int, int] | JSONResponse:
    """Return status, offset and count, or the ordered Range error response."""
    fields = request.headers.getlist("range")
    if not fields:
        return 200, 0, size
    if len(fields) != 1:
        return _range_error()
    match = re.fullmatch(
        r"bytes=(?:([0-9]+)-([0-9]*)|-([0-9]+))", fields[0], re.IGNORECASE | re.ASCII
    )
    if match is None:
        return _range_error()
    a, b, suffix = (s.lstrip("0") or "0" if s else s for s in match.groups())
    if a is not None and b and not _decimal_le(a, b):
        return _range_error()
    if_range = request.headers.getlist("if-range")
    if len(if_range) > 1:
        return _range_error()
    if if_range and if_range[0] != etag:
        return 200, 0, size
    if size == 0:
        return _range_error(size)
    if suffix is not None:
        if suffix == "0":
            return _range_error(size)
        count = int(suffix) if _decimal_le(suffix, str(size)) else size
        return 206, size - count, count
    if a is None:
        return _range_error()
    if not _decimal_le(a, str(size - 1)):
        return _range_error(size)
    start = int(a)
    end = int(b) if b and _decimal_le(b, str(size - 1)) else size - 1
    return 206, start, end - start + 1


class _Descriptor:
    """Response-owned descriptor with a lease for an outstanding worker read.

    Cancellation may abandon a worker, but must never close or reuse its fd
    while pread is running. Closing marks the owner; the last read then closes
    the fd itself. An open that finishes after cancellation is refused too.
    No blocking syscall is made while holding the bookkeeping lock.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._fd: int | None = None
        self._readers = 0
        self._closed = False

    def adopt(self, fd: int) -> None:
        with self._lock:
            closed = self._closed
            if not closed:
                self._fd = fd
        if closed:
            os.close(fd)

    def close(self) -> None:
        fd = None
        with self._lock:
            self._closed = True
            if not self._readers:
                fd, self._fd = self._fd, None
        if fd is not None:
            os.close(fd)

    def read(self, count: int, offset: int) -> bytes:
        with self._lock:
            if self._closed or self._fd is None:
                raise OSError("Preview stream already closed")
            fd = self._fd
            self._readers += 1
        try:
            return os.pread(fd, count, offset)
        finally:
            self._release_read()

    def _release_read(self) -> None:
        closing = None
        with self._lock:
            self._readers -= 1
            if self._closed and not self._readers:
                closing, self._fd = self._fd, None
        if closing is not None:
            os.close(closing)


def _open_preview(owner: _Descriptor, preview: _Preview) -> bool:
    """Walk one component at a time from the configured, trusted root fd."""
    directory = None
    leaf = None
    try:
        root = derivation_cache_root()
        directory = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        parts = preview.path.split("/")
        for part in parts[:-1]:
            child = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=directory)
            os.close(directory)
            directory = child
        leaf = os.open(parts[-1], os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
        info = os.fstat(leaf)
        if not stat.S_ISREG(info.st_mode) or info.st_size != preview.size:
            return False
        owner.adopt(leaf)
        leaf = None
        return True
    except (OSError, ValueError, RuntimeError):
        LOG.warning("Recorded preview could not be opened safely", exc_info=True)
        return False
    finally:
        if leaf is not None:
            os.close(leaf)
        if directory is not None:
            os.close(directory)


class _PreviewResponse(Response):
    """Own the fd before the stream starts and through every response exit."""

    def __init__(self, request: Request, preview: _Preview) -> None:
        super().__init__(headers=_PRIVATE)
        self._request = request
        self._preview = preview

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        owner = _Descriptor()
        try:
            opened = await anyio.to_thread.run_sync(
                _open_preview, owner, self._preview, abandon_on_cancel=True
            )
            if not opened:
                response: Response = JSONResponse(
                    {"detail": {"error": "not_found", "detail": "No preview is available."}},
                    status_code=404,
                    headers=_PRIVATE,
                )
                await response(scope, receive, send)
                return
            etag = f'"{self._preview.digest}"'
            selection = _byte_range(self._request, self._preview.size, etag)
            if isinstance(selection, JSONResponse):
                owner.close()
                await selection(scope, receive, send)
                return
            status, offset, count = selection
            headers = {
                **_PRIVATE,
                "Accept-Ranges": "bytes",
                "Content-Length": str(count),
                "ETag": etag,
            }
            if status == 206:
                headers["Content-Range"] = (
                    f"bytes {offset}-{offset + count - 1}/{self._preview.size}"
                )

            async def body() -> AsyncIterator[bytes]:
                position, remaining = offset, count
                while remaining:
                    amount = min(remaining, 1024 * 1024)
                    try:
                        chunk = await anyio.to_thread.run_sync(
                            owner.read, amount, position, abandon_on_cancel=True
                        )
                        if len(chunk) != amount:
                            raise OSError("Preview became shorter during playback")
                    except Exception:
                        LOG.exception("Preview read failed after response headers")
                        raise
                    yield chunk
                    position += len(chunk)
                    remaining -= len(chunk)

            response = StreamingResponse(
                body(), status_code=status, headers=headers, media_type="video/mp4"
            )
            await response(scope, receive, send)
        finally:
            owner.close()

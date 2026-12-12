"""Live Find search, atomic restore admission and durable request read models.

All queries use catalogue metadata only. Error handling is local to this router
so the existing application middleware and other route envelopes stay unchanged.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import re
from collections.abc import Iterator
from contextlib import AbstractContextManager, contextmanager
from pathlib import PureWindowsPath
from typing import Any, NamedTuple, NoReturn
from uuid import uuid4

import anyio
from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import JSONResponse
from fastapi.routing import APIRoute
from sqlalchemy import Engine, func, or_, select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session, lazyload

from sutradhara.api.console import (
    ABSOLUTE_PATH_RE,
    iso_utc,
    raise_console_error,
    require_restore,
    require_view,
    sanitize_text,
)
from sutradhara.api.identity import parse_identity
from sutradhara.archive_restore import ArchiveRestoreError, RemArchiveExtractor
from sutradhara.backend.port import StorageBackend
from sutradhara.catalog.models import IngestItem, Intake
from sutradhara.catalog.session import find_catalogue_id, session_scope
from sutradhara.hdcache.manager import RestoreDenied
from sutradhara.jobs.engine import submit
from sutradhara.jobs.models import Job, JobStatus
from sutradhara.occurrence import _originals
from sutradhara.share_restore import (
    check_eligibility,
    destination_roots,
    eligibility_reason,
    relative_path,
    restore_backends,
    staging_root,
)
from sutradhara.share_restore_models import ShareRestoreItem, ShareRestoreRequest
from sutradhara.site_zone import site_zone


class _FindRoute(APIRoute):
    def get_route_handler(self) -> Any:
        handler = super().get_route_handler()

        async def route(request: Request) -> Any:
            try:
                return await handler(request)
            except HTTPException as exc:
                return JSONResponse({"detail": exc.detail}, status_code=exc.status_code)
            except (SQLAlchemyError, ValueError, OSError):
                return JSONResponse(
                    {
                        "detail": {
                            "error": "unavailable",
                            "detail": "The catalogue or restore configuration is unavailable",
                        }
                    },
                    status_code=503,
                )

        return route


router = APIRouter(route_class=_FindRoute)


def _relative_display_path(value: str) -> bool:
    return bool(value) and not (
        value.startswith(("/", "\\"))
        or PureWindowsPath(value).drive
        or ".." in value.replace("\\", "/").split("/")
        or "\0" in value
    )


def _path_text(value: str) -> str:
    """Preserve path syntax; free-text redaction is only a fallback for unsafe paths.

    The configured UNC display root is optional (absent by default), as in
    destination_roots. Progress remains readable if destination config is absent.
    """
    if _relative_display_path(value):
        return value
    try:
        _, _, display = destination_roots()
    except ValueError:
        display = None
    if (
        display is not None
        and value.startswith(display + "\\")
        and _relative_display_path(value[len(display) + 1 :])
    ):
        return value
    return sanitize_text(value)


def _path_values(value: Any) -> Any:
    """Render every stored output-folder value using the path-field rule."""
    if isinstance(value, str):
        return _path_text(value)
    if isinstance(value, dict):
        return {sanitize_text(key): _path_values(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_path_values(item) for item in value]
    return value


def _configured_destination() -> tuple[str, str | None]:
    _, relative, windows = destination_roots()
    try:
        staging_root()
    except ArchiveRestoreError as exc:
        raise ValueError("restore staging configuration is unavailable") from exc
    return relative, windows


def _snapshot(request: Request) -> AbstractContextManager[Session]:
    return _read_snapshot(request.app.state.engine)


@contextmanager
def _read_snapshot(engine: Engine) -> Iterator[Session]:
    with session_scope(engine) as session:
        if session.get_bind().dialect.name == "sqlite":
            session.connection().exec_driver_sql("BEGIN")
        yield session


def _page(request: Request) -> tuple[int, int]:
    try:
        offset = int(request.query_params.get("offset", "0"))
        limit = int(request.query_params.get("limit", "50"))
        if offset < 0 or limit != 50:
            raise ValueError
    except ValueError:
        raise_console_error(400, "bad_request", "offset must be nonnegative and limit must be 50")
    return offset, limit


def _literal(value: str) -> str:
    return value.replace("!", "!!").replace("%", "!%").replace("_", "!_")


def _validate_scope(intake_id: str | None, prefix: str | None) -> None:
    if intake_id == "":
        raise_console_error(400, "bad_request", "intake_id must not be empty")
    if prefix is not None:
        if intake_id is None:
            raise_console_error(400, "bad_request", "path_prefix requires intake_id")
        try:
            relative_path(prefix)
        except ArchiveRestoreError:
            raise_console_error(400, "bad_request", "invalid folder path")


def _scope(query: Any, intake_id: str, prefix: str | None) -> Any:
    _validate_scope(intake_id, prefix)
    query = query.where(IngestItem.intake_id == intake_id)
    if prefix is not None:
        query = query.where(
            func.substr(IngestItem.as_received_path, 1, len(prefix) + 1) == prefix + "/"
        )
    return query


def _original_query() -> Any:
    return (
        select(IngestItem, Intake.label)
        .join(Intake, Intake.intake_id == IngestItem.intake_id)
        .where(_originals())
    )


_Scope = tuple[str, str | None]


def _ambiguous(prefix: str | None) -> None:
    raise_console_error(
        409,
        "ambiguous_scope",
        "This delivery cannot be identified uniquely. Select its files one by one."
        if prefix is None
        else "This folder cannot be identified by name; select its files one by one",
    )


def _folder_candidates(session: Session, intake_id: str, wanted: set[str]) -> dict[str, set[str]]:
    """Map each requested public folder to the raw prefixes at surviving slashes."""
    candidates: dict[str, set[str]] = {prefix: set() for prefix in wanted}
    paths = (
        _original_query()
        .with_only_columns(IngestItem.as_received_path)
        .where(IngestItem.intake_id == intake_id)
    )
    for path in session.scalars(paths):
        shown = _path_text(path)
        for slash in re.finditer("/", shown):
            prefix = shown[: slash.start()]
            if prefix not in candidates:
                continue
            # Only actual substitutions change the coordinate of this slash.
            # A literal "<path>" in either string is not evidence of redaction.
            index = slash.start()
            if shown != path:
                for span in ABSOLUTE_PATH_RE.finditer(path):
                    if span.start() >= index:
                        break
                    index += span.end() - span.start() - len("<path>")
            candidates[prefix].add(path[:index])
    return candidates


def _resolve_scopes(session: Session, scopes: list[_Scope]) -> dict[_Scope, _Scope | None]:
    """Scan intake ids once and the original paths once per requested folder intake."""
    if not scopes:
        return {}
    intakes: dict[str, list[str]] = {public: [] for public, _ in scopes}
    wanted: dict[str, set[str]] = {}
    for public, prefix in scopes:
        if prefix is not None:
            wanted.setdefault(public, set()).add(prefix)
    for raw in session.scalars(select(Intake.intake_id)):
        shown = sanitize_text(raw)
        if shown in intakes:
            intakes[shown].append(raw)

    folders: dict[str, dict[str, set[str]]] = {}
    resolved: dict[_Scope, _Scope | None] = {}
    for public, prefix in scopes:
        matches = intakes[public]
        if len(matches) > 1:
            _ambiguous(prefix)
        if not matches:
            resolved[public, prefix] = None
            continue
        intake_id = matches[0]
        if prefix is None:
            resolved[public, prefix] = (intake_id, None)
            continue
        if intake_id not in folders:
            folders[intake_id] = _folder_candidates(session, intake_id, wanted[public])
        prefixes = folders[intake_id][prefix]
        if len(prefixes) > 1:
            _ambiguous(prefix)
        resolved[public, prefix] = (intake_id, next(iter(prefixes))) if prefixes else None
    return resolved


def _backends_for_class(session: Session, artifactclass: str) -> dict[int, StorageBackend]:
    # Each search or admission owns one read session, including its adapter cache.
    cache: dict[str, dict[int, StorageBackend] | Exception] = session.info.setdefault(
        "find_backends", {}
    )
    if artifactclass not in cache:
        try:
            cache[artifactclass] = restore_backends(session, artifactclass)
        except Exception as exc:
            cache[artifactclass] = exc
    result = cache[artifactclass]
    if isinstance(result, Exception):
        raise result
    return result


def _denial(session: Session, item: IngestItem) -> str | None:
    try:
        backends = _backends_for_class(session, item.artifactclass)
        if "find_extractor" not in session.info:
            session.info["find_extractor"] = RemArchiveExtractor()
        extractor = session.info["find_extractor"]
    except Exception as exc:
        # This boundary only constructs metadata/configuration adapters; no byte
        # work has begun. Include optional-adapter/config parser failures too.
        raise ValueError("restore backend configuration is unavailable") from exc
    try:
        relative_path(item.as_received_path)
        check_eligibility(
            session,
            asset_hash=item.logical_asset_hash,
            artifactclass=item.artifactclass,
            size_bytes=item.size_bytes,
            backends=backends,
            extractor=extractor,
            identity_or_override=None,
        )
    except (ArchiveRestoreError, RestoreDenied) as exc:
        return eligibility_reason(exc)
    return None


def _dates(request: Request) -> tuple[dt.datetime | None, dt.datetime | None]:
    zone = site_zone()
    dates: list[dt.datetime | None] = []
    for key in ("from", "to"):
        value = request.query_params.get(key)
        if value is None:
            dates.append(None)
            continue
        try:
            date = dt.date.fromisoformat(value)
            if date.isoformat() != value:
                raise ValueError
        except ValueError:
            raise_console_error(400, "bad_request", "dates must use YYYY-MM-DD")
        dates.append(dt.datetime.combine(date, dt.time(), zone).astimezone(dt.UTC))
    start, end = dates
    if start is not None and end is not None and start > end:
        raise_console_error(400, "bad_request", "date range is reversed")
    return start, end


def _file_token(item: IngestItem | _Occurrence) -> str:
    raw = json.dumps(
        [item.id, item.intake_id, item.as_received_path], ensure_ascii=True, separators=(",", ":")
    )
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _valid_hex(value: object, size: int) -> bool:
    return (
        isinstance(value, str)
        and len(value) == size
        and re.fullmatch("[0-9a-f]+", value) is not None
    )


def _foreign_catalogue() -> None:
    raise_console_error(
        409,
        "catalogue_changed",
        "This request carries a catalogue identity that does not match the current catalogue. Search again and select the files.",
    )


@router.get("/api/ui/backup-search")
def search(request: Request) -> dict[str, Any]:
    require_view(parse_identity(request.headers))
    relative, windows = _configured_destination()
    start, end = _dates(request)
    intake_id = request.query_params.get("intake_id")
    prefix = request.query_params.get("path_prefix")
    _validate_scope(intake_id, prefix)
    query = _original_query()
    term = "%" + _literal(request.query_params.get("q", "").casefold()) + "%"
    query = query.where(
        or_(
            func.casefold(IngestItem.as_received_path).like(term, escape="!"),
            func.casefold(func.coalesce(func.nullif(Intake.label, ""), Intake.intake_id)).like(
                term, escape="!"
            ),
        )
    )
    if start is not None:
        query = query.where(Intake.receive_started_at >= start)
    if end is not None:
        query = query.where(Intake.receive_started_at < end)
    with _snapshot(request) as session:
        catalogue_id = find_catalogue_id(session.connection())
        supplied = request.query_params.get("catalogue_id")
        if supplied is not None:
            if not _valid_hex(supplied, 32):
                raise_console_error(400, "bad_request", "invalid catalogue_id")
            if supplied != catalogue_id:
                _foreign_catalogue()
        offset, limit = _page(request)
        if intake_id is not None:
            key = (intake_id, prefix)
            resolved = _resolve_scopes(session, [key])[key]
            query = _scope(query, *resolved) if resolved is not None else query.where(False)
        rows = list(session.execute(query.order_by(IngestItem.id).offset(offset).limit(limit + 1)))
        items = []
        for item, label in rows[:limit]:
            reason = _denial(session, item)
            items.append(
                {
                    "item_id": item.id,
                    "catalogue_id": catalogue_id,
                    "file_token": _file_token(item),
                    "intake_id": sanitize_text(item.intake_id),
                    "delivery": sanitize_text(label or item.intake_id),
                    "path": _path_text(item.as_received_path),
                    "size_bytes": item.size_bytes,
                    "restorable": reason is None,
                    "reason": reason,
                }
            )
    return {
        "catalogue_id": catalogue_id,
        "items": items,
        "next_offset": offset + limit if len(rows) > limit else None,
        "destination": {"relative": relative, "windows": windows},
    }


_FILE_FIELDS = {"kind", "item_id", "intake_id", "path"}
_CURRENT_FILE_FIELDS = _FILE_FIELDS | {"catalogue_id", "file_token"}
_MAX_ITEM_ID = 2**63 - 1
_ID_CHUNK = 500
_Original = tuple[IngestItem, str | None]


def _valid_identity(intake_id: object, path: object) -> bool:
    return all(isinstance(value, str) and value != "" for value in (intake_id, path))


def _file_identity(intake_id: str, path: str) -> tuple[str, str]:
    """Use the exact public values returned by Find, independent of the delivery label."""
    return sanitize_text(intake_id), _path_text(path)


def _public_file(item_id: int, intake_id: str, path: str) -> dict[str, Any]:
    intake_id, path = _file_identity(intake_id, path)
    return {"kind": "file", "item_id": item_id, "intake_id": intake_id, "path": path}


def _file_selection(item: IngestItem | _Occurrence, catalogue_id: str) -> dict[str, Any]:
    return {
        **_public_file(item.id, item.intake_id, item.as_received_path),
        "catalogue_id": catalogue_id,
        "file_token": _file_token(item),
    }


def _changed_files(
    selections: list[dict[str, Any]], resolved_by_id: dict[int, dict[str, Any]]
) -> list[dict[str, Any]]:
    """Compare every explicit choice before overlaps are collapsed for admission."""
    return [
        selection
        for selection in selections
        if selection["kind"] == "file"
        and any(
            selection[key] != resolved_by_id[selection["item_id"]][key]
            for key in ("file_token", "intake_id", "path")
        )
    ]


def _selection_changed(paths: list[str]) -> NoReturn:
    raise HTTPException(
        409,
        {
            "error": "selection_changed",
            "detail": "Some selected files no longer match the archive's records. "
            "Search again and select the files you want.",
            "count": len(paths),
            "paths": [_path_text(path) for path in paths[:20]],
        },
    )


def _originals_by_id(session: Session, ids: list[int]) -> dict[int, _Original]:
    # Neither phase needs the two select-in derivation collections.
    query = _original_query().options(lazyload("*"))
    rows = {}
    for start in range(0, len(ids), _ID_CHUNK):
        chunk = ids[start : start + _ID_CHUNK]
        for item, label in session.execute(query.where(IngestItem.id.in_(chunk))):
            rows[item.id] = (item, label)
    return rows


def _file_ids(selections: list[dict[str, Any]]) -> list[int]:
    # Preflight validated all fields. Leave oversized ids for their own lookup.
    ids = {
        selection["item_id"]
        for selection in selections
        if selection["kind"] == "file" and selection["item_id"] <= _MAX_ITEM_ID
    }
    return sorted(ids)


def _preflight(selections: Any, catalogue_id: str) -> None:
    if not isinstance(selections, list) or not selections:
        raise_console_error(400, "bad_request", "selections must be a nonempty list")
    old = False
    for selection in selections:
        if not isinstance(selection, dict):
            raise_console_error(400, "bad_request", "invalid selection")
        kind = selection.get("kind")
        fields = selection.keys()
        if kind == "file":
            legacy = fields == {"kind", "item_id"} or fields == _FILE_FIELDS
            if not legacy and (
                fields != _CURRENT_FILE_FIELDS or not _valid_hex(selection["file_token"], 64)
            ):
                raise_console_error(400, "bad_request", "invalid selection fields")
            item_id = selection["item_id"]
            if type(item_id) is not int or item_id < 1:
                raise_console_error(400, "bad_request", "item_id must be a positive integer")
            if "path" in fields and not _valid_identity(selection["intake_id"], selection["path"]):
                raise_console_error(400, "bad_request", "invalid selection fields")
        elif kind in ("folder", "delivery"):
            expected = {"kind", "intake_id", "path"} if kind == "folder" else {"kind", "intake_id"}
            legacy = fields == expected
            if not legacy and fields != expected | {"catalogue_id"}:
                raise_console_error(400, "bad_request", "invalid selection fields")
            intake_id = selection["intake_id"]
            prefix = selection.get("path")
            if (
                not isinstance(intake_id, str)
                or not intake_id
                or (kind == "folder" and not isinstance(prefix, str))
            ):
                raise_console_error(400, "bad_request", "invalid scope")
            _validate_scope(intake_id, prefix)
        else:
            raise_console_error(400, "bad_request", "invalid selection fields")
        if legacy:
            old = True
        elif not _valid_hex(selection["catalogue_id"], 32):
            raise_console_error(400, "bad_request", "invalid selection fields")
    if old:
        raise_console_error(
            409,
            "basket_before_update",
            "This selection lacks the required information. Reload Find and select the files again.",
        )
    if any(selection["catalogue_id"] != catalogue_id for selection in selections):
        _foreign_catalogue()


def _expand(session: Session, selections: Any, catalogue_id: str) -> tuple[list[_Original], str]:
    _preflight(selections, catalogue_id)
    scopes = _resolve_scopes(
        session,
        [
            (selection["intake_id"], selection.get("path"))
            for selection in selections
            if selection["kind"] != "file"
        ],
    )
    selected: dict[int, _Original] = {}
    files = None
    labels = []
    for selection in selections:
        kind = selection["kind"]
        if kind == "file":
            item_id = selection["item_id"]
            if files is None and item_id <= _MAX_ITEM_ID:
                files = _originals_by_id(session, _file_ids(selections))
            if files is not None and item_id in files:
                rows = [files[item_id]]
            else:
                # Preserve the original lookup for missing and out-of-range ids.
                query = _original_query().where(IngestItem.id == item_id)
                rows = list(session.execute(query.order_by(IngestItem.id)).tuples())
        else:
            resolved = scopes[selection["intake_id"], selection.get("path")]
            if resolved is None:
                raise_console_error(404, "not_found", "selection was not found")
            intake_id, prefix = resolved
            query = _scope(_original_query(), intake_id, prefix)
            rows = list(session.execute(query.order_by(IngestItem.id)).tuples())
        if not rows:
            if kind == "delivery" and session.get(Intake, intake_id) is not None:
                raise_console_error(400, "bad_request", "selection contains no original files")
            raise_console_error(404, "not_found", "selection was not found")
        delivery = rows[0][1] or rows[0][0].intake_id
        label = (
            delivery
            if kind == "delivery"
            else f"{delivery}: {selection['path'] if kind == 'folder' else rows[0][0].as_received_path}"
        )
        labels.append(label)
        selected.update((item.id, (item, label)) for item, label in rows)
    changed = _changed_files(
        selections,
        {item_id: _file_selection(item, catalogue_id) for item_id, (item, _) in selected.items()},
    )
    if changed:
        _selection_changed([selection["path"] for selection in changed])
    return [selected[key] for key in sorted(selected)], "; ".join(dict.fromkeys(labels))


def queue_positions(session: Session) -> dict[int, int]:
    ids = session.scalars(
        select(Job.id)
        .where(Job.kind == "restore-share", Job.status == JobStatus.PENDING)
        .order_by(Job.priority, Job.created_at, Job.id)
    )
    return {job_id: index for index, job_id in enumerate(ids, 1)}


class _Occurrence(NamedTuple):
    id: int
    logical_asset_hash: bytes
    artifactclass: str
    size_bytes: int
    intake_id: str
    as_received_path: str

    @classmethod
    def from_item(cls, item: IngestItem) -> _Occurrence:
        return cls(
            item.id,
            item.logical_asset_hash,
            item.artifactclass,
            item.size_bytes,
            item.intake_id,
            item.as_received_path,
        )


_FrozenRows = list[tuple[_Occurrence, str | None]]


@router.post("/api/ui/backup-restores", status_code=201)
async def admit(request: Request) -> dict[str, Any]:
    require_restore(parse_identity(request.headers))
    try:
        body = await request.json()
    except (ValueError, json.JSONDecodeError):
        raise_console_error(400, "bad_request", "invalid JSON")
    if not isinstance(body, dict) or set(body) != {"selections"}:
        raise_console_error(400, "bad_request", "only selections may be submitted")
    _configured_destination()
    engine = request.app.state.engine
    rows, label, catalogue_id = await anyio.to_thread.run_sync(
        _read_admission, engine, body["selections"]
    )
    return await anyio.to_thread.run_sync(_write_admission, engine, rows, label, catalogue_id)


def _read_admission(engine: Engine, selections: Any) -> tuple[_FrozenRows, str, str]:
    with _read_snapshot(engine) as session:
        catalogue_id = find_catalogue_id(session.connection())
        rows, label = _expand(session, selections, catalogue_id)
        denied = [
            (item, reason) for item, _ in rows if (reason := _denial(session, item)) is not None
        ]
        if denied:
            denied.sort(key=lambda pair: (pair[0].intake_id, pair[0].as_received_path, pair[0].id))
            raise HTTPException(
                409,
                {
                    "error": "unrestorable",
                    "detail": denied[0][1],
                    "count": len(denied),
                    "paths": [_path_text(item.as_received_path) for item, _ in denied[:20]],
                },
            )
        frozen = [(_Occurrence.from_item(item), delivery) for item, delivery in rows]
        return frozen, label, catalogue_id


def _write_admission(
    engine: Engine, rows: _FrozenRows, label: str, catalogue_id: str
) -> dict[str, Any]:
    # A heartbeat can invalidate a read snapshot for writes. Take the writer slot
    # before re-reading identities. The worker checks eligibility again before I/O.
    with session_scope(engine) as session:
        connection = session.connection()
        if connection.dialect.name == "sqlite":
            connection.exec_driver_sql("BEGIN IMMEDIATE")
        if find_catalogue_id(connection) != catalogue_id:
            _foreign_catalogue()
        live = _originals_by_id(session, [item.id for item, _ in rows])
        changed = [
            item.as_received_path
            for item, _ in rows
            if item.id not in live or _Occurrence.from_item(live[item.id][0]) != item
        ]
        if changed:
            _selection_changed(changed)
        request_id = str(uuid4())
        requested_at = dt.datetime.now(dt.UTC)
        job = submit(
            session,
            "restore-share",
            {"request_id": request_id},
            required_resources=[{"pool": "restore_share", "count": 1}],
        )
        record = ShareRestoreRequest(
            id=request_id,
            job_id=job.id,
            requested_at=requested_at,
            selection_label=sanitize_text(label),
            selections=[_file_selection(item, catalogue_id) for item, _ in rows],
            state="queued",
            files_done=0,
            files_total=len(rows),
            bytes_done=0,
            bytes_total=sum(item.size_bytes for item, _ in rows),
            current_file=None,
            output_folders=[],
            error=None,
        )
        session.add(record)
        session.flush()
        for ordinal, (item, delivery) in enumerate(rows):
            session.add(
                ShareRestoreItem(
                    request_id=request_id,
                    ordinal=ordinal,
                    occurrence_id=item.id,
                    intake_id=item.intake_id,
                    label=delivery or item.intake_id,
                    path=item.as_received_path,
                    asset_hash=item.logical_asset_hash,
                    artifactclass=item.artifactclass,
                    size_bytes=item.size_bytes,
                    published=False,
                )
            )
        session.flush()
        position = queue_positions(session)[job.id]
        return {
            "request_id": request_id,
            "job_id": job.id,
            "state": "queued",
            "queue_position": position,
        }


def _is_legacy(selections: Any) -> bool:
    """Validate all three saved shapes. Only id-only records need frozen item reads."""
    if not isinstance(selections, list) or not selections or not isinstance(selections[0], dict):
        raise ValueError("invalid saved selections")
    fields = set(selections[0])
    legacy = fields == {"kind", "item_id"}
    current = fields == _CURRENT_FILE_FIELDS
    if not legacy and not current and fields != _FILE_FIELDS:
        raise ValueError("invalid saved selection fields")
    for selection in selections:
        if (
            not isinstance(selection, dict)
            or selection.keys() != fields
            or selection["kind"] != "file"
            or type(selection["item_id"]) is not int
            or selection["item_id"] < 1
            or (not legacy and not _valid_identity(selection["intake_id"], selection["path"]))
        ):
            raise ValueError("invalid saved file")
        if current and (
            not _valid_hex(selection["catalogue_id"], 32)
            or selection["catalogue_id"] != selections[0]["catalogue_id"]
            or not _valid_hex(selection["file_token"], 64)
        ):
            raise ValueError("invalid saved catalogue or file token")
    return legacy


def _saved_selections(
    session: Session, records: list[ShareRestoreRequest]
) -> dict[str, list[dict[str, Any]]]:
    """Resolve old id-only lists from their own frozen items within the GET snapshot."""
    saved = {record.id: record.selections for record in records}
    legacy: dict[str, list[tuple[int, int, str, str]]] = {
        request_id: [] for request_id, files in saved.items() if _is_legacy(files)
    }
    if not legacy:
        return saved

    query = (
        select(
            ShareRestoreItem.request_id,
            ShareRestoreItem.ordinal,
            ShareRestoreItem.occurrence_id,
            ShareRestoreItem.intake_id,
            ShareRestoreItem.path,
        )
        .where(ShareRestoreItem.request_id.in_(list(legacy)))
        .order_by(ShareRestoreItem.request_id, ShareRestoreItem.ordinal)
    )
    for request_id, ordinal, occurrence_id, intake_id, path in session.execute(query):
        legacy[request_id].append((ordinal, occurrence_id, intake_id, path))

    for request_id, items in legacy.items():
        selections = saved[request_id]
        if len(items) != len(selections):
            raise ValueError("wrong number of frozen restore items")
        files = []
        for index, (ordinal, occurrence_id, intake_id, path) in enumerate(items):
            if ordinal != index or occurrence_id != selections[index]["item_id"]:
                raise ValueError("frozen item does not match the saved selection")
            if not _valid_identity(intake_id, path):
                raise ValueError("invalid frozen file identity")
            files.append(_public_file(occurrence_id, intake_id, path))
        saved[request_id] = files
    return saved


def _payload(
    record: ShareRestoreRequest, positions: dict[int, int], selections: list[dict[str, Any]]
) -> dict[str, Any]:
    return {
        "request_id": record.id,
        "job_id": record.job_id,
        "requested_at": iso_utc(record.requested_at),
        "selection_label": sanitize_text(record.selection_label),
        "selections": selections,
        "state": record.state,
        "queue_position": positions.get(record.job_id) if record.state == "queued" else None,
        "files_done": record.files_done,
        "files_total": record.files_total,
        "bytes_done": record.bytes_done,
        "bytes_total": record.bytes_total,
        "current_file": None if record.current_file is None else _path_text(record.current_file),
        "output_folders": _path_values(record.output_folders),
        "error": record.error,
    }


@router.get("/api/ui/backup-restores")
def recent(request: Request) -> dict[str, Any]:
    require_view(parse_identity(request.headers))
    offset, limit = _page(request)
    with _snapshot(request) as session:
        rows = list(
            session.scalars(
                select(ShareRestoreRequest)
                .order_by(ShareRestoreRequest.requested_at.desc(), ShareRestoreRequest.id.desc())
                .offset(offset)
                .limit(limit + 1)
            )
        )
        positions = queue_positions(session)
        page = rows[:limit]
        saved = _saved_selections(session, page)
        return {
            "requests": [_payload(row, positions, saved[row.id]) for row in page],
            "next_offset": offset + limit if len(rows) > limit else None,
        }


@router.get("/api/ui/backup-restores/{request_id}")
def detail(request: Request, request_id: str) -> dict[str, Any]:
    require_view(parse_identity(request.headers))
    with _snapshot(request) as session:
        record = session.get(ShareRestoreRequest, request_id)
        if record is None:
            raise_console_error(404, "not_found", "restore request was not found")
        saved = _saved_selections(session, [record])
        return _payload(record, queue_positions(session), saved[record.id])

"""Read the backup pool and its daemon's live evidence for console viewers."""

from __future__ import annotations

import datetime as dt
import os
import re
import unicodedata
from collections import Counter, defaultdict
from collections.abc import Iterable
from dataclasses import dataclass
from zoneinfo import ZoneInfo

from fastapi import APIRouter, Request
from sqlalchemy import select
from sqlalchemy.engine import Engine

from sutradhara import archive_report, archive_window, site_settings
from sutradhara._proto import layer5_pb2
from sutradhara._proto.layer5_pb2 import (
    ComponentHealth,
    Drive,
    DriveAssignment,
    GetLiveStatusResponse,
    LibraryState,
    ListTapesResponse,
    Slot,
    Tape,
    TapeIoFence,
)
from sutradhara.api import routes_library
from sutradhara.api.console import iso_utc, require_view, sanitize_text
from sutradhara.api.identity import parse_identity
from sutradhara.catalog.models import Backend, Pool
from sutradhara.catalog.types import BackendKind
from sutradhara.site_zone import site_zone

router = APIRouter()
_POOL = "backup-tape"


def _notice(level: str, kind: str) -> dict[str, object]:
    return {"level": level, "kind": kind, "deliveries": kind not in ("spare", "history")}


def _unknown() -> dict[str, object]:
    return dict(
        read_at=None,
        timezone=None,
        tape_loader_label=None,
        cartridges=None,
        inventory=None,
        window=None,
        attention=_notice("check", "other"),
    )


def _loader() -> str | None:
    value = site_settings.tape_loader_label()
    if not 1 <= len(value) <= 80:
        return None
    for word in value.split(" "):
        if (
            not word
            or not word[0].isalpha()
            or any(unicodedata.category(c)[0] not in "LM" for c in word)
        ):
            return None
    return sanitize_text(value)


def _owner(engine: Engine) -> tuple[str, bool] | None:
    query = (
        select(Backend.kind, Backend.config, Pool.retired, Pool.accepts_writes)
        .select_from(Pool)
        .join(Backend, Pool.backend_id == Backend.id)
        .where(Pool.id == _POOL)
    )
    with engine.connect() as conn:
        kind, config, retired, writable = conn.execute(query).one()
    if kind != BackendKind.REM_TAPE or not isinstance(config, dict) or "fixture_path" in config:
        return None
    endpoint = config.get("daemon_endpoint")
    if not isinstance(endpoint, str) or not endpoint.strip():
        return None
    return endpoint, retired or not writable


def _list_tapes(clients: routes_library._RemanenceClients) -> layer5_pb2.ListTapesResponse | None:
    try:
        if clients.catalog is None:
            return None
        reply = clients.catalog.ListTapes(
            layer5_pb2.ListTapesRequest(pool_id="backup-tape"),
            timeout=routes_library.REMOTE_TIMEOUT_SECONDS,
        )
    except Exception:
        return None
    if not isinstance(reply, layer5_pb2.ListTapesResponse) or reply.next_page_token.value:
        return None
    if any(t.pool_id != _POOL or t.kind != "data" for t in reply.tapes):
        return None
    return reply


@router.get("/api/ui/tape")
def get_tape(request: Request) -> dict[str, object]:
    """Only publish facts after both ownership and library association are proved."""
    require_view(parse_identity(request.headers))
    serial = os.environ.get("SUTRA_WINDOW_LIBRARY_SERIAL", "")
    if not serial.strip():
        return _unknown()
    try:
        owner = _owner(request.app.state.engine)
        if owner is None:
            return _unknown()
        endpoint, blocked = owner
        clients = routes_library._clients_for_endpoint(endpoint)
        try:
            now = dt.datetime.now(dt.UTC)
            catalog = _list_tapes(clients)
            if clients.library is None:
                return _unknown()
            live = clients.library.GetLiveStatus(
                layer5_pb2.GetLiveStatusRequest(), timeout=routes_library.REMOTE_TIMEOUT_SECONDS
            )
        finally:
            clients.close()
    except Exception:
        return _unknown()
    if not isinstance(live, layer5_pb2.GetLiveStatusResponse):
        return _unknown()
    matches = [lib for lib in live.libraries if lib.library.library_serial == serial]
    if len(matches) != 1 or matches[0].managed != "rem":
        return _unknown()
    target = matches[0]
    try:
        zone = site_zone()
    except ValueError:
        zone = None
    window, end = _history(now, zone)
    loader = _loader()
    bay = _configured_drive(target)
    inventory = _Inventory(target, bay, now, end)
    rows = None
    if catalog is None:
        attention = _notice("check", "list")
    else:
        results = _evaluate(catalog, live, target, bay, inventory, blocked)
        rows = [result.row for result in results]
        attention = _attention(results, inventory.incomplete, loader, window["status"])
    return dict(
        read_at=iso_utc(now),
        timezone=zone.key if zone else None,
        tape_loader_label=loader,
        cartridges=rows,
        inventory=inventory.public,
        window=window,
        attention=attention,
    )


_STOPS = {
    archive_window.STOP_DEADLINE: "deadline",
    archive_window.STOP_INSUFFICIENT_TIME: "insufficient_time",
    archive_window.STOP_BAY_UNKNOWN: "bay_unknown",
    archive_window.STOP_BAY_BUSY: "bay_busy",
    archive_window.STOP_BLANK: "blank",
    archive_window.STOP_CLOSING: "closing",
    archive_window.STOP_TOO_LARGE: "too_large",
    archive_window.STOP_TORN_END: "torn_end",
    archive_window.STOP_FLUSH_FAILED: "flush_failed",
    archive_window.STOP_REPAIR_FAILED: "repair_failed",
    archive_window.STOP_WORKER: "worker",
}


def _no_run(status: str) -> tuple[dict[str, object], None]:
    return dict(status=status, started_at=None, ended_at=None, stop_reason=None), None


def _history(
    now: dt.datetime, zone: ZoneInfo | None
) -> tuple[dict[str, object], dt.datetime | None]:
    path = site_settings.window_log_path()
    if path is None:
        return _no_run("missing")
    try:
        diagnostics: dict[str, str] = {}
        line = archive_report.latest_window_line(path, diagnostics=diagnostics)
        status = diagnostics["status"]
        if status in ("missing", "unreadable", "torn", "not_reported"):
            return _no_run(status)
        if status != "valid" or line is None or zone is None:
            return _no_run("unreadable")
        start, end = line.started_at, line.ended_at
        day = start.astimezone(zone).date()
        if day.isoformat() != line.date or not start <= end <= now:
            return _no_run("unreadable")
        if day != now.astimezone(zone).date() - dt.timedelta(days=1):
            return _no_run("not_reported")
    except Exception:
        return _no_run("unreadable")
    reason = _STOPS.get(line.stop_reason)
    if reason is None:
        return _no_run("unreadable")
    status = "finished" if line.stop_reason in archive_window.QUIET_STOP_REASONS else "stopped"
    return dict(
        status=status, started_at=iso_utc(start), ended_at=iso_utc(end), stop_reason=reason
    ), end


def _uuid(value: bytes) -> bool:
    return len(value) == 16 and any(value)


def _barcode(value: str) -> str | None:
    label = value.strip(" ")
    return label if re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_-]{0,23}", label) else None


# Keep the usable half of a broken pair for detecting splits, reservations and
# positive fences. Such a pair can never establish a location.
@dataclass(frozen=True)
class _Keys:
    uid: bytes | None
    label: str | None
    invalid: bool
    occupied: bool

    @property
    def tokens(self) -> tuple[bytes | str, ...]:
        return tuple(v for v in (self.uid, self.label) if v is not None)

    def clashes(self, other: _Keys) -> bool:
        return bool(
            (self.uid and other.uid and self.uid != other.uid)
            or (self.label and other.label and self.label != other.label)
        )


def _keys(item: Tape | Slot | Drive | TapeIoFence) -> _Keys:
    if isinstance(item, Drive):
        raw = item.loaded_tape_uuid if item.HasField("loaded_tape_uuid") else None
        text = item.loaded_tape_barcode if item.HasField("loaded_tape_barcode") else None
    else:
        raw = (
            item.tape_uuid
            if isinstance(item, Slot) and item.HasField("tape_uuid")
            else item.tape_uuid or None
        )
        if isinstance(item, TapeIoFence):
            text = item.barcode if item.HasField("barcode") else None
        else:
            text = item.voltag if item.HasField("voltag") else None
    uid = raw if raw and _uuid(raw) else None
    label = _barcode(text) if text is not None else None
    invalid = (raw is not None and uid is None) or (text is not None and label is None)
    return _Keys(uid, label, invalid, bool(raw or (text and text.strip(" "))))


class _Index:
    """Find every implicated row before deciding whether a join is unique."""

    def __init__(self, keys: Iterable[_Keys]):
        self.keys = list(keys)
        self.by_key: dict[bytes | str, set[int]] = defaultdict(set)
        for i, k in enumerate(self.keys):
            for token in k.tokens:
                self.by_key[token].add(i)

    def hits(self, k: _Keys) -> set[int]:
        return {i for token in k.tokens for i in self.by_key.get(token, ())}

    def unique(self, k: _Keys) -> bool:
        return not k.invalid and bool(k.tokens) and all(len(self.by_key[t]) == 1 for t in k.tokens)


def _address(d: Drive) -> int | None:
    return d.element_address if d.HasField("element_address") else None


def _configured_drive(target: LibraryState) -> Drive | None:
    raw = os.environ.get("SUTRA_WINDOW_BAY", "")
    if not raw.isascii() or not raw.isdigit():
        return None
    bay = raw.lstrip("0") or "0"
    matches = [d for d in target.drives if str(_address(d)) == bay]
    return matches[0] if len(matches) == 1 else None


@dataclass(frozen=True)
class _Place:
    keys: _Keys
    address: int | None
    occupancy: str
    drive: Drive | None

    def public(self) -> dict[str, object]:
        return dict(
            address=self.address,
            occupancy=self.occupancy,
            barcode=self.keys.label if self.occupancy == "occupied" else None,
        )


def _place(item: Slot | Drive) -> _Place:
    keys = _keys(item)
    if isinstance(item, Slot):
        return _Place(keys, item.element_address, "occupied" if keys.occupied else "unknown", None)
    occupancy = "unknown"
    if item.status == Drive.DRIVE_STATUS_IDLE:
        if not (keys.occupied or keys.invalid):
            occupancy = "empty"
    elif item.status == Drive.DRIVE_STATUS_LOADED or keys.occupied:
        occupancy = "occupied"
    return _Place(keys, _address(item), occupancy, item)


def _inventory_at(lib: LibraryState, now: dt.datetime) -> dt.datetime | None:
    if not lib.HasField("last_inventory_at"):
        return None
    stamp = lib.last_inventory_at
    if not 0 <= stamp.nanos < 1_000_000_000:
        return None
    try:
        at = stamp.ToDatetime(tzinfo=dt.UTC)
    except (ValueError, OverflowError):
        return None
    if at > now or (at == now and stamp.nanos % 1000):
        return None
    return at


class _Inventory:
    """Positive matches are local. Negative searches need complete coverage."""

    def __init__(
        self, target: LibraryState, bay: Drive | None, now: dt.datetime, end: dt.datetime | None
    ):
        self.public: dict[str, object] | None = None
        self.incomplete = True
        self.at = _inventory_at(target, now) if bay is not None else None
        drives = [_place(d) for d in target.drives]
        slots = [_place(s) for s in target.slots]
        self.places = drives + slots
        self.index = _Index(p.keys for p in self.places)
        counts = Counter((p.drive is None, p.address) for p in self.places if p.address is not None)
        self.ambiguous = {
            i
            for i, p in enumerate(self.places)
            if p.keys.invalid
            or (p.keys.occupied and (not self.index.unique(p.keys) or p.occupancy != "occupied"))
            or (p.address is not None and counts[p.drive is None, p.address] > 1)
        }
        self.complete = bool(
            self.at
            and drives
            and slots
            and not self.ambiguous
            and all(
                p.address is not None
                and not (p.drive is not None and p.occupancy == "unknown")
                and not (p.occupancy == "occupied" and not p.keys.label)
                for p in self.places
            )
        )
        if bay is None:
            return
        stale = self.at < end if self.at and end else None
        self.incomplete = not self.complete or stale is True
        self.public = dict(
            at=iso_utc(self.at) if self.at else None,
            stale=stale,
            drives=[p.public() for p in drives],
            slots=[p.public() for p in slots],
        )

    def locate(self, catalog: _Index) -> list[tuple[str, _Place | None]]:
        # Check both directions. A single-key hit can belong to a split pair
        # on the opposite side, even if neither key was repeated there.
        matches: dict[int, _Place] = {}
        conflicted = False
        for i, keys in enumerate(catalog.keys):
            hits = self.index.hits(keys)
            if not catalog.unique(keys) or len(hits) > 1:
                conflicted |= bool(hits)
            elif hits:
                j = next(iter(hits))
                place = self.places[j]
                if (
                    j in self.ambiguous
                    or keys.clashes(place.keys)
                    or len(catalog.hits(place.keys)) != 1
                ):
                    conflicted = True
                else:
                    matches[i] = place
        locations: list[tuple[str, _Place | None]] = []
        for i, keys in enumerate(catalog.keys):
            if self.at and i in matches:
                place = matches[i]
                locations.append(("drive" if place.drive is not None else "slot", place))
            elif (
                self.complete
                and not conflicted
                and catalog.unique(keys)
                and keys.uid
                and keys.label
            ):
                locations.append(("absent", None))
            else:
                self.incomplete = True
                locations.append(("unknown", None))
        return locations


def _idle_pair(d: Drive, rows: list[DriveAssignment]) -> bool:
    if len(rows) != 1 or d.HasField("session_id"):
        return False
    a = rows[0]
    if (
        a.state != DriveAssignment.DRIVE_ASSIGNMENT_STATE_IDLE
        or a.HasField("current_session_id")
        or (a.HasField("drive_uuid") and a.drive_uuid != d.drive_uuid)
    ):
        return False
    keys = _keys(d)
    if keys.invalid:
        return False
    if d.status == Drive.DRIVE_STATUS_IDLE:
        return not keys.occupied and not a.HasField("loaded_tape_uuid")
    return d.status == Drive.DRIVE_STATUS_LOADED and keys.uid == a.loaded_tape_uuid


class _Activity:
    """A session can be a read. Only complete, consistent coverage proves idle."""

    def __init__(self, live: GetLiveStatusResponse, catalog: _Index):
        managed = [lib for lib in live.libraries if lib.managed == "rem"]
        serials = [lib.library.library_serial for lib in managed]
        self.ids = Counter(d.drive_uuid for lib in managed for d in lib.drives)
        self.bays = Counter(
            (lib.library.library_serial, _address(d)) for lib in managed for d in lib.drives
        )
        self.assignments: dict[tuple[str, int], list[DriveAssignment]] = defaultdict(list)
        self.active: set[bytes | str] = set()
        active_bays = set()
        session_or_busy = False
        for a in live.drive_assignments:
            key = (a.library_serial, a.bay)
            self.assignments[key].append(a)
            if (
                a.HasField("current_session_id")
                or a.state == DriveAssignment.DRIVE_ASSIGNMENT_STATE_ACTIVE
            ):
                active_bays.add(key)
        idle = (
            bool(managed)
            and all(lib.managed in ("rem", "foreign") for lib in live.libraries)
            and all(s.strip() for s in serials)
            and len(set(serials)) == len(serials)
            and all(lib.drives for lib in managed)
            and len(self.bays) == len(live.drive_assignments)
        )
        loaded = Counter(t for lib in managed for d in lib.drives for t in _keys(d).tokens)
        stored = {t for lib in managed for slot in lib.slots for t in _keys(slot).tokens}
        self.duplicates = {token for token, count in loaded.items() if count > 1 or token in stored}
        labelled = set()
        for lib in live.libraries:
            serial = lib.library.library_serial
            for d in lib.drives:
                pair = serial, d.element_address
                keys = _keys(d)
                if d.HasField("session_id") or d.status == Drive.DRIVE_STATUS_BUSY:
                    session_or_busy = True
                    if _address(d) is not None:
                        active_bays.add(pair)
                    self.active.update(keys.tokens)
                if keys.uid and keys.label and not keys.invalid:
                    labelled.add(keys.uid)
                if lib.managed == "rem":
                    hits = catalog.hits(keys)
                    if (
                        not self.identified(serial, d)
                        or not self.idle(serial, d)
                        or len(hits) > 1
                        or any(keys.clashes(catalog.keys[i]) for i in hits)
                    ):
                        idle = False
        for lib in live.libraries:
            for d in lib.drives:
                if (
                    d.HasField("element_address")
                    and (lib.library.library_serial, d.element_address) in active_bays
                ):
                    self.active.update(_keys(d).tokens)
        for key in active_bays:
            for a in self.assignments.get(key, []):
                if _uuid(a.loaded_tape_uuid):
                    self.active.add(a.loaded_tape_uuid)
        self.unlabelled = {t for t in self.active if isinstance(t, bytes) and t not in labelled}
        self.writing = False if idle and not active_bays and not session_or_busy else None

    def identified(self, serial: str, d: Drive) -> bool:
        return (
            d.catalog_state == layer5_pb2.DRIVE_CATALOG_STATE_CATALOGED
            and _uuid(d.drive_uuid)
            and self.ids[d.drive_uuid] == 1
            and _address(d) is not None
            and self.bays[serial, d.element_address] == 1
        )

    def idle(self, serial: str, d: Drive) -> bool:
        return (
            _address(d) is not None
            and not self.duplicates.intersection(_keys(d).tokens)
            and _idle_pair(d, self.assignments.get((serial, d.element_address), []))
        )

    def implicated(self, keys: _Keys) -> bool:
        return bool(self.active.intersection(keys.tokens) or (not keys.uid and self.unlabelled))


@dataclass
class _Clearance:
    blocked: bool = False
    incomplete: bool = False

    def require(self, clear: bool, blocked: bool) -> None:
        self.blocked |= blocked
        self.incomplete |= not (clear or blocked)

    def drive(self, serial: str, d: Drive, activity: _Activity) -> None:
        self.require(
            activity.identified(serial, d),
            d.catalog_state == layer5_pb2.DRIVE_CATALOG_STATE_RETIRED,
        )
        self.require(d.HasField("fenced") and not d.fenced, d.fenced)
        self.require(
            d.status
            in (Drive.DRIVE_STATUS_IDLE, Drive.DRIVE_STATUS_LOADED, Drive.DRIVE_STATUS_BUSY),
            d.status
            in (
                Drive.DRIVE_STATUS_FENCED,
                Drive.DRIVE_STATUS_UNREACHABLE,
                Drive.DRIVE_STATUS_CLEANING,
            ),
        )
        if d.status == Drive.DRIVE_STATUS_IDLE and _place(d).occupancy != "empty":
            self.incomplete = True
        cleaning = any(
            re.search(r"\bclean(?:ing)?\b", name.lower().replace("_", " "))
            for name in d.active_alert_names
        )
        self.require(d.cleaning_due == "none", d.cleaning_due in ("now", "periodic") or cleaning)


def _common_clearance(
    live: GetLiveStatusResponse,
    target: LibraryState,
    bay: Drive | None,
    activity: _Activity,
    blocked: bool,
) -> _Clearance:
    checks = _Clearance(blocked)
    health = live.library_authority_health.status
    checks.require(
        health == ComponentHealth.STATUS_HEALTHY,
        health in (ComponentHealth.STATUS_READ_ONLY, ComponentHealth.STATUS_FAILED),
    )
    checks.require(not target.HasField("changer_wait"), bool(target.changer_wait.strip()))
    if bay is None:
        checks.incomplete = True
    else:
        checks.drive(target.library.library_serial, bay, activity)
    return checks


class _Fences:
    def __init__(self, catalog: ListTapesResponse, live: GetLiveStatusResponse):
        self.tokens: set[bytes | str] = set()
        self.incomplete = False
        self.needs_uuid = False
        self.needs_label = False
        for reply in (catalog, live):
            if reply.active_tape_io_fence_count != len(reply.active_tape_io_fences):
                self.incomplete = True
            for fence in reply.active_tape_io_fences:
                keys = _keys(fence)
                if not keys.tokens or keys.invalid:
                    self.incomplete = True
                self.tokens.update(keys.tokens)
                self.needs_uuid |= not keys.label
                self.needs_label |= not keys.uid

    def apply(self, keys: _Keys, checks: _Clearance) -> None:
        checks.blocked |= bool(self.tokens.intersection(keys.tokens))
        checks.incomplete |= (
            self.incomplete
            or (self.needs_uuid and not keys.uid)
            or (self.needs_label and not keys.label)
        )


def _geometry(t: Tape) -> bool:
    if not 1 <= t.block_size_bytes <= 4294967295:
        return False
    fields = (
        "scheme_id",
        "data_blocks_per_stripe",
        "parity_blocks_per_stripe",
        "stripes_per_neighborhood",
    )
    if not any(t.HasField(name) for name in fields):
        return True
    k, m, n = t.data_blocks_per_stripe, t.parity_blocks_per_stripe, t.stripes_per_neighborhood
    return (
        bool(t.scheme_id.strip())
        and k >= 2
        and 1 <= m <= k
        and k + m <= 255
        and n >= 1
        and n * (k + m) <= 4294967295
    )


def _state(t: Tape) -> str:
    if t.state == Tape.TAPE_STATE_UNSPECIFIED:
        return "unknown"
    try:
        return Tape.State.Name(t.state).removeprefix("TAPE_STATE_").lower()
    except ValueError:
        return "unknown"


def _disagree(items: list[Tape | Drive], fields: tuple[str, ...]) -> bool:
    for name in fields:
        values = [getattr(item, name) for item in items if item.HasField(name)]
        if values and any(v != values[0] for v in values[1:]):
            return True
    return False


@dataclass
class _Evidence:
    file: bool
    written: bool
    amount: str
    size: str | None
    closing: bool | None
    conflict: bool
    incomplete: bool


def _evidence(t: Tape, debt: list[Tape], drives: list[Drive]) -> _Evidence:
    """Compare like observations, without filling holes in the catalogue."""
    tapes: list[Tape | Drive] = [t, *debt]
    items = tapes + drives
    file = t.HasField("last_committed_tape_file")
    extent = t.HasField("written_extent_lba")
    recorded = file or extent
    positive = False
    markers = False
    for item in items:
        start = item.HasField("open_epoch_start")
        end = item.HasField("open_epoch_end")
        positive |= item.unprotected_bytes > 0 or (
            start and end and item.open_epoch_start < item.open_epoch_end
        )
        markers |= start or end or item.unprotected_bytes > 0 or item.HasField("unprotected_since")

    amount_conflict = any(
        item.HasField("last_committed_tape_file") != file
        or item.HasField("written_extent_lba") != extent
        for item in debt
    ) or _disagree(tapes, ("last_committed_tape_file", "written_extent_lba", "block_size_bytes"))
    debt_conflict = _disagree(
        items, ("unprotected_bytes", "unprotected_since", "open_epoch_start", "open_epoch_end")
    )
    size = None
    if amount_conflict:
        amount = "unknown"
    elif extent and t.HasField("block_size_bytes") and t.block_size_bytes > 0:
        amount = "known"
        size = str(t.written_extent_lba * t.block_size_bytes)
    elif recorded or markers:
        amount = "unknown"
    else:
        amount = "unrecorded"

    closing_conflict = _disagree(items, ("closeout_due", "closeout_overdue")) or _disagree(
        tapes, ("seal_due",)
    )
    due = any(item.HasField("seal_due") for item in (t, *debt)) or any(
        item.closeout_due or item.closeout_overdue for item in items
    )
    missing = any(
        item.HasField("closeout_authority_error")
        or not all(
            item.HasField(name)
            for name in ("closeout_due", "closeout_overdue", "unprotected_bytes")
        )
        for item in items
    )
    closing = None if closing_conflict or (missing and not due) else due
    conflict = (
        amount_conflict
        or debt_conflict
        or closing_conflict
        or any(
            item.state != t.state or item.assignment_generation != t.assignment_generation
            for item in debt
        )
        or _disagree(
            tapes,
            (
                "pool_id",
                "kind",
                "scheme_id",
                "data_blocks_per_stripe",
                "parity_blocks_per_stripe",
                "stripes_per_neighborhood",
            ),
        )
    )
    incomplete = (
        missing
        or (markers and not positive)
        or (bool(debt) and not due)
        or any(item.HasField("closeout_retry_reason") for item in items)
    )
    return _Evidence(file, recorded or positive, amount, size, closing, conflict, incomplete)


class _Witnesses:
    """Index the later observations separately from the target inventory."""

    def __init__(self, live: GetLiveStatusResponse, catalog: _Index):
        self.debt: dict[int, list[Tape]] = defaultdict(list)
        self.drives: dict[int, list[Drive]] = defaultdict(list)
        self.split: set[int] = set()
        self.missing_key = False
        self.needs_uuid = False
        self.needs_label = False
        for item in live.closeout_debt:
            keys = _keys(item)
            self.missing_key |= not keys.tokens or keys.invalid
            self.needs_uuid |= not keys.label
            self.needs_label |= not keys.uid
            for i in self._match(keys, catalog):
                self.debt[i].append(item)
        for lib in live.libraries:
            for d in lib.drives:
                keys = _keys(d)
                for i in self._match(keys, catalog):
                    self.drives[i].append(d)

    def _match(self, keys: _Keys, catalog: _Index) -> set[int]:
        hits = catalog.hits(keys)
        if len(hits) > 1 or any(keys.clashes(catalog.keys[i]) for i in hits):
            self.split.update(hits)
            return set()
        if keys.invalid:
            self.split.update(hits)
            return set()
        return hits

    def incomplete(self, keys: _Keys) -> bool:
        return (
            self.missing_key
            or (self.needs_uuid and not keys.uid)
            or (self.needs_label and not keys.label)
        )


@dataclass
class _Result:
    row: dict[str, object]
    blank: bool
    incomplete: bool


def _result(
    t: Tape,
    keys: _Keys,
    location: str,
    place: _Place | None,
    e: _Evidence,
    checks: _Clearance,
    override: bool,
    writing: bool | None,
) -> _Result:
    state = _state(t)
    ready = state == "ready"
    geometry = _geometry(t)
    eligible = (
        ready
        and e.amount == "unrecorded"
        and geometry
        and place is not None
        and not (override or e.conflict or e.incomplete or checks.blocked or checks.incomplete)
    )
    reason: str | None
    if override or e.conflict:
        reason = "unknown"
    elif state not in ("ready", "unknown"):
        reason = "state"
    elif e.closing:
        reason = "closing"
    elif e.written:
        reason = "written"
    elif location == "absent":
        reason = "absent"
    elif checks.blocked:
        reason = "blocked"
    elif eligible and e.closing is False:
        reason = None
    else:
        reason = "unknown"
    spare = None if reason == "unknown" else reason is None
    row: dict[str, object] = dict(
        barcode=keys.label,
        state=state,
        file_recorded=e.file,
        amount=e.amount,
        written_bytes=e.size,
        location=location,
        address=place.address if place else None,
        closing_due=e.closing,
        spare=spare,
        exclusion=reason,
        writing=writing,
    )
    incomplete = (
        not keys.label
        or state == "unknown"
        or e.amount == "unknown"
        or spare is None
        or checks.incomplete
        or (ready and (e.incomplete or not geometry or e.closing is None))
    )
    return _Result(row, eligible, incomplete)


def _evaluate(
    catalog: ListTapesResponse,
    live: GetLiveStatusResponse,
    target: LibraryState,
    bay: Drive | None,
    inventory: _Inventory,
    blocked: bool,
) -> list[_Result]:
    index = _Index(_keys(t) for t in catalog.tapes)
    locations = inventory.locate(index)
    activity = _Activity(live, index)
    common = _common_clearance(live, target, bay, activity, blocked)
    fences = _Fences(catalog, live)
    witnesses = _Witnesses(live, index)
    results = []
    for i, t in enumerate(catalog.tapes):
        keys = index.keys[i]
        location, place = locations[i]
        checks = _Clearance(common.blocked, common.incomplete)
        fences.apply(keys, checks)
        checks.incomplete |= witnesses.incomplete(keys)
        if place and place.drive is not None:
            if bay is not None and bay.status == Drive.DRIVE_STATUS_BUSY:
                checks.incomplete = True
            serial = target.library.library_serial
            checks.drive(serial, place.drive, activity)
            if (
                not activity.idle(serial, place.drive)
                or place.drive.status != Drive.DRIVE_STATUS_LOADED
            ):
                checks.incomplete = True
        drives = witnesses.drives[i]
        debt = witnesses.debt[i]
        e = _evidence(t, debt, drives)
        override = activity.implicated(keys) or i in witnesses.split
        if (
            len(drives) > 1
            or len(debt) > 1
            or (location == "slot" and drives)
            or activity.duplicates.intersection(keys.tokens)
        ):
            checks.incomplete = True
        results.append(_result(t, keys, location, place, e, checks, override, activity.writing))
    return results


def _all_due(rows: list[_Result]) -> bool:
    return bool(rows) and all(r.row["closing_due"] is True for r in rows)


def _attention(
    results: list[_Result], inventory_incomplete: bool, loader: str | None, history: object
) -> dict[str, object]:
    if all(r.row["spare"] is False for r in results):
        if all(r.row["state"] != "unknown" for r in results):
            ready = [r for r in results if r.row["state"] == "ready"]
            if not ready:
                return _notice("urgent", "none_ready")
            blanks = [r for r in ready if r.blank]
            if _all_due(ready) or _all_due(blanks):
                return _notice("urgent", "closing")
        return _notice("prepare", "no_spare")
    if inventory_incomplete:
        return _notice("check", "inventory")
    if loader is None or any(r.incomplete for r in results):
        return _notice("check", "other")
    if history != "finished":
        return _notice("check", "history")
    return _notice("calm", "spare")

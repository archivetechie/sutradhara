"""Read the backup pool and its daemon's live evidence for console viewers."""

from __future__ import annotations

import datetime as dt
import os
import re
import unicodedata
from collections import Counter, defaultdict
from collections.abc import Iterable
from dataclasses import dataclass
from itertools import chain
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
    identities = _Identities(catalog, live)
    activity = _Activity(live, identities)
    inventory = _Inventory(target, bay, now, end, activity)
    rows = None
    if catalog is None:
        attention = _notice("check", "list")
    else:
        results = _evaluate(catalog, live, target, bay, inventory, blocked, activity)
        rows = [result.row for result in results]
        attention = _attention(results, inventory, loader, window["status"])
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


def _keys(item: Tape | Slot | Drive | DriveAssignment | TapeIoFence) -> _Keys:
    if isinstance(item, (Drive, DriveAssignment)):
        raw = item.loaded_tape_uuid if item.HasField("loaded_tape_uuid") else None
        text = (
            item.loaded_tape_barcode
            if isinstance(item, Drive) and item.HasField("loaded_tape_barcode")
            else None
        )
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


_Group = frozenset[bytes | str]


def _components(edges: dict[bytes | str, set[bytes | str]]) -> dict[bytes | str, _Group]:
    groups: dict[bytes | str, _Group] = {}
    for root in edges:
        if root in groups:
            continue
        pending = [root]
        members: set[bytes | str] = set()
        while pending:
            token = pending.pop()
            if token not in members:
                members.add(token)
                pending.extend(edges[token])
        group = frozenset(members)
        for token in members:
            groups[token] = group
    return groups


class _Identities:
    """Connected keys propagate doubt. Only direct keys can establish a match."""

    def __init__(self, catalog: ListTapesResponse | None, live: GetLiveStatusResponse):
        self.catalog = (
            _Index(_keys(t) for t in catalog.tapes) if catalog is not None else _Index([])
        )
        managed = [lib for lib in live.libraries if lib.managed == "rem"]
        places = [_keys(slot) for lib in managed for slot in lib.slots]
        self.witnesses: list[tuple[Tape | Drive, _Keys]] = [
            (t, _keys(t)) for t in live.closeout_debt
        ]
        for lib in live.libraries:
            for d in lib.drives:
                keys = _keys(d)
                self.witnesses.append((d, keys))
                if lib.managed == "rem":
                    places.append(keys)
        self.fences = [
            _keys(f)
            for reply in (catalog, live)
            if reply is not None
            for f in reply.active_tape_io_fences
        ]
        edges: dict[bytes | str, set[bytes | str]] = defaultdict(set)
        for keys in chain(
            self.catalog.keys,
            places,
            map(_keys, live.drive_assignments),
            (keys for _, keys in self.witnesses),
        ):
            for token in keys.tokens:
                edges[token].update(keys.tokens)
        # Fence edges can establish a bar, never a shared factual identity.
        self.facts = _components(edges)
        self.fact_rows = Counter(self.fact(k) for k in self.catalog.keys if k.tokens)
        listed = Counter(self.fact(k) for k in places if k.tokens)
        seated = Counter(
            self.fact(k) for item, k in self.witnesses if isinstance(item, Drive) and k.tokens
        )
        # Every edge pairs a UUID with a label. A third token repeats one side.
        self.ambiguous = {
            fact
            for fact in self.facts.values()
            if len(fact) > 2 or self.fact_rows[fact] > 1 or listed[fact] > 1 or seated[fact] > 1
        }
        for keys in self.fences:
            for token in keys.tokens:
                edges[token].update(keys.tokens)
        self.groups = _components(edges) if self.fences else self.facts
        # Keep the wider negative-search and idle checks, even for split fences.
        if self.fences:
            self.rows = Counter(self.group(k) for k in self.catalog.keys if k.tokens)
            self.listed = Counter(self.group(k) for k in places if k.tokens)
        else:
            self.rows = self.fact_rows
            self.listed = listed

    def fact(self, keys: _Keys) -> _Group:
        tokens = keys.tokens
        return self.facts[tokens[0]] if tokens else frozenset()

    def group(self, keys: _Keys) -> _Group:
        tokens = keys.tokens
        return self.groups[tokens[0]] if tokens else frozenset()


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


def _place(item: Slot | Drive, serial: str, activity: _Activity) -> _Place:
    keys = _keys(item)
    if isinstance(item, Slot):
        return _Place(keys, item.element_address, "occupied" if keys.occupied else "unknown", None)
    if activity.conflicted(serial, item):
        return _Place(keys, _address(item), "unknown", item)
    occupancy = "unknown"
    if item.status == Drive.DRIVE_STATUS_IDLE:
        if activity.empty(serial, item):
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
        self,
        target: LibraryState,
        bay: Drive | None,
        now: dt.datetime,
        end: dt.datetime | None,
        activity: _Activity,
    ):
        self.public: dict[str, object] | None = None
        self.visible_fault = True
        self.at = _inventory_at(target, now) if bay is not None else None
        serial = target.library.library_serial
        drives = [_place(d, serial, activity) for d in target.drives]
        slots = [_place(s, serial, activity) for s in target.slots]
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
        # A hidden UUID fault prevents a negative search. Only faults visible
        # in the published places and locations justify an inventory notice.
        visible_complete = bool(
            self.at
            and drives
            and slots
            and all(
                p.address is not None
                and counts[p.drive is None, p.address] == 1
                and not (p.drive is not None and p.occupancy == "unknown")
                and (
                    p.occupancy != "occupied"
                    or (p.keys.label is not None and len(self.index.by_key[p.keys.label]) == 1)
                )
                for p in self.places
            )
        )
        self.complete = visible_complete and not self.ambiguous
        if bay is None:
            return
        stale = self.at < end if self.at and end else None
        self.visible_fault = not visible_complete or stale is True
        self.public = dict(
            at=iso_utc(self.at) if self.at else None,
            stale=stale,
            drives=[p.public() for p in drives],
            slots=[p.public() for p in slots],
        )

    def locate(self, activity: _Activity) -> list[tuple[str, _Place | None]]:
        identities = activity.identities
        catalog = identities.catalog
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
                and len(identities.group(keys)) == 2
                and not identities.listed[identities.group(keys)]
                and not activity.implicated(keys)
                and identities.fact(keys) not in activity.contradictory
            ):
                locations.append(("absent", None))
            else:
                self.visible_fault = True
                locations.append(("unknown", None))
        return locations


class _Activity:
    """A session can be a read. Only complete, consistent coverage proves idle."""

    def __init__(self, live: GetLiveStatusResponse, identities: _Identities):
        self.identities = identities
        managed = [lib for lib in live.libraries if lib.managed == "rem"]
        serials = [lib.library.library_serial for lib in managed]
        self.ids = Counter(d.drive_uuid for lib in managed for d in lib.drives)
        self.bays = Counter(
            (lib.library.library_serial, _address(d)) for lib in managed for d in lib.drives
        )
        self.assignments: dict[tuple[str, int], list[DriveAssignment]] = defaultdict(list)
        self.active: set[_Group] = set()
        self.unresolved = False
        self.active_bays: set[tuple[str, int]] = set()
        self.assigned_loads: set[tuple[str, int]] = set()
        self.contradictory: set[_Group] = set()
        self.conflicting_ids: set[bytes] = set()
        self.conflicting_bays: set[tuple[str, int]] = set()
        self._index_drives(live)
        idle = (
            bool(managed)
            and all(lib.managed in ("rem", "foreign") for lib in live.libraries)
            and all(s.strip() for s in serials)
            and len(set(serials)) == len(serials)
            and all(lib.drives for lib in managed)
            and len(self.bays) == len(live.drive_assignments)
        )
        labelled = set()
        for lib in live.libraries:
            serial = lib.library.library_serial
            for d in lib.drives:
                keys = _keys(d)
                if d.HasField("session_id") or d.status == Drive.DRIVE_STATUS_BUSY:
                    idle = False
                    if _address(d) is not None:
                        self.active_bays.add((serial, d.element_address))
                    else:
                        self._reserve(d)
                if keys.uid and keys.label and not keys.invalid:
                    labelled.add(keys.uid)
                if lib.managed == "rem" and (
                    not self.identified(serial, d) or not self.idle(serial, d)
                ):
                    idle = False
        for lib in live.libraries:
            for d in lib.drives:
                if (
                    d.HasField("element_address")
                    and (lib.library.library_serial, d.element_address) in self.active_bays
                ):
                    self._reserve(d)
        for key in self.active_bays:
            for a in self.assignments.get(key, []):
                self._reserve(a)
        self.unlabelled = any(
            isinstance(t, bytes) and t not in labelled for group in self.active for t in group
        )
        self.writing = False if idle and not self.active_bays and not self.drive_conflict else None

    def _index_drives(self, live: GetLiveStatusResponse) -> None:
        # Index both ways before looking at assignments. A hint can implicate
        # the drive at the claimed bay and another drive at its actual bay.
        named: dict[bytes, tuple[str, Drive]] = {}
        drives: dict[tuple[str, int], Drive] = {}
        managed_loads: dict[tuple[str, int], bytes] = {}
        for lib in live.libraries:
            serial = lib.library.library_serial
            for d in lib.drives:
                address = _address(d)
                if d.drive_uuid:
                    if d.drive_uuid in named:
                        self.conflicting_ids.add(d.drive_uuid)
                    named[d.drive_uuid] = (serial, d)
                if d.status == Drive.DRIVE_STATUS_IDLE and self.load_evidence(d):
                    # An idle record with mount evidence already projects unknown.
                    self.unresolved = True
                if address is None:
                    continue
                key = (serial, address)
                if key in drives:
                    self.conflicting_bays.add(key)
                drives[key] = d
                if lib.managed == "rem" and d.status == Drive.DRIVE_STATUS_LOADED:
                    managed_loads[key] = d.loaded_tape_uuid

        for a in live.drive_assignments:
            key = (a.library_serial, a.bay)
            self.assignments[key].append(a)
            if (
                a.HasField("current_session_id")
                or a.state == DriveAssignment.DRIVE_ASSIGNMENT_STATE_ACTIVE
            ):
                self.active_bays.add(key)

            if a.HasField("loaded_tape_uuid"):
                self.assigned_loads.add(key)
                assigned = _keys(a)
                if assigned.tokens and (
                    self.bays[key] != 1 or managed_loads.get(key) != assigned.uid
                ):
                    self.contradictory.add(self.identities.fact(assigned))

            occupant = drives.get(key)
            if occupant is not None and self._load_disagrees(occupant, a):
                self.conflicting_bays.add(key)
            if a.drive_uuid in named:
                serial, d = named[a.drive_uuid]
                if (
                    a.drive_uuid in self.conflicting_ids
                    or (d.HasField("element_address") and (serial, d.element_address) != key)
                    or self._load_disagrees(d, a)
                ):
                    self.conflicting_ids.add(a.drive_uuid)
                    self.conflicting_bays.add(key)

    @staticmethod
    def _load_disagrees(d: Drive, a: DriveAssignment) -> bool:
        # A barcode alone (including a fresh mount in a session) has no
        # assignment counterpart. Compare only observed tape UUIDs.
        if not a.HasField("loaded_tape_uuid"):
            return _uuid(d.loaded_tape_uuid)
        return (
            d.status != Drive.DRIVE_STATUS_LOADED
            or not _uuid(a.loaded_tape_uuid)
            or a.loaded_tape_uuid != d.loaded_tape_uuid
        )

    @property
    def drive_conflict(self) -> bool:
        return bool(self.conflicting_ids or self.conflicting_bays)

    def conflicted(self, serial: str, d: Drive) -> bool:
        return d.drive_uuid in self.conflicting_ids or (
            d.HasField("element_address") and (serial, d.element_address) in self.conflicting_bays
        )

    def _reserve(self, item: Drive | DriveAssignment) -> None:
        keys = _keys(item)
        if keys.tokens:
            self.active.add(self.identities.group(keys))
        if keys.invalid or (
            isinstance(item, Drive)
            and keys.uid is None
            and (item.status == Drive.DRIVE_STATUS_LOADED or self.load_evidence(item))
        ):
            self.unresolved = True

    @staticmethod
    def load_evidence(d: Drive) -> bool:
        # Even a fresh mount has age zero. Vacant drives have no debt fields.
        keys = _keys(d)
        return (
            keys.occupied
            or keys.invalid
            or any(
                d.HasField(name)
                for name in (
                    "mount_age_seconds",
                    "open_epoch_start",
                    "open_epoch_end",
                    "unprotected_bytes",
                    "unprotected_since",
                    "closeout_due",
                    "closeout_overdue",
                    "closeout_authority_error",
                    "closeout_retry_reason",
                )
            )
        )

    def empty(self, serial: str, d: Drive) -> bool:
        if self.conflicted(serial, d) or d.HasField("session_id") or self.load_evidence(d):
            return False
        key = (serial, d.element_address)
        return not d.HasField("element_address") or (
            key not in self.assigned_loads and key not in self.active_bays
        )

    def reserved(self, serial: str, d: Drive) -> bool:
        # A session on either side reserves its own cartridge. Like BUSY it
        # doesn't bar unrelated slots, but cannot prove an empty drive.
        return (
            d.HasField("element_address")
            and (serial, d.element_address) in self.active_bays
            and not self.load_evidence(d)
        )

    def identified(self, serial: str, d: Drive) -> bool:
        return (
            d.catalog_state == layer5_pb2.DRIVE_CATALOG_STATE_CATALOGED
            and _uuid(d.drive_uuid)
            and self.ids[d.drive_uuid] == 1
            and _address(d) is not None
            and self.bays[serial, d.element_address] == 1
        )

    def idle(self, serial: str, d: Drive) -> bool:
        rows = self.assignments.get((serial, d.element_address), [])
        if _address(d) is None or len(rows) != 1 or d.HasField("session_id"):
            return False
        a = rows[0]
        if (
            a.state != DriveAssignment.DRIVE_ASSIGNMENT_STATE_IDLE
            or a.HasField("current_session_id")
            or (a.HasField("drive_uuid") and a.drive_uuid != d.drive_uuid)
        ):
            return False
        if d.status == Drive.DRIVE_STATUS_IDLE:
            return self.empty(serial, d)
        keys = _keys(d)
        group = self.identities.group(keys)
        return (
            d.status == Drive.DRIVE_STATUS_LOADED
            and not keys.invalid
            and keys.uid == a.loaded_tape_uuid
            and len(group) <= 2
            and self.identities.rows[group] <= 1
            and self.identities.listed[group] == 1
        )

    def implicated(self, keys: _Keys) -> bool:
        return self.identities.group(keys) in self.active or (not keys.uid and self.unlabelled)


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
        if (
            d.status == Drive.DRIVE_STATUS_IDLE
            and not activity.empty(serial, d)
            and not activity.reserved(serial, d)
        ):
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
    def __init__(
        self,
        catalog: ListTapesResponse,
        live: GetLiveStatusResponse,
        identities: _Identities,
        contradicted: set[_Group],
    ):
        self.tokens = {token for keys in identities.fences for token in keys.tokens}
        self.groups = {identities.group(k) for k in identities.fences if k.tokens}
        # A contradiction in a catalogue component defeats the split-fence
        # ruling for its group. An unmatched witness in another pool cannot
        # erase this pool's facts through a fence.
        self.withheld: set[_Group] = set()
        self.split = {group for group in self.groups if len(group) > 2}
        for fact in contradicted:
            group = identities.groups[next(iter(fact))]
            self.split.discard(group)
            if identities.fact_rows[fact]:
                self.withheld.add(group)
        self.incomplete = any(
            reply.active_tape_io_fence_count != len(reply.active_tape_io_fences)
            for reply in (catalog, live)
        ) or any(not k.tokens or k.invalid for k in identities.fences)
        self.needs_uuid = any(not k.label for k in identities.fences)
        self.needs_label = any(not k.uid for k in identities.fences)

    def apply(self, keys: _Keys, group: _Group, checks: _Clearance) -> None:
        direct = bool(self.tokens.intersection(keys.tokens))
        # A split fence bars both sides, including a key linked by the place.
        # A lone UUID fence still cannot prove a match to a UUID-less row.
        checks.blocked |= direct or group in self.split
        checks.incomplete |= (
            self.incomplete
            or (group in self.groups and not direct)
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
        values = [(item.HasField(name), getattr(item, name)) for item in items]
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

    amount_conflict = _disagree(
        tapes, ("last_committed_tape_file", "written_extent_lba", "block_size_bytes")
    )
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

    def __init__(self, identities: _Identities):
        self.debt: dict[int, list[Tape]] = defaultdict(list)
        self.drives: dict[int, list[Drive]] = defaultdict(list)
        self.uncertain: set[_Group] = set()
        self.missing_key = False
        self.needs_uuid = False
        self.needs_label = False
        uncatalogued: dict[_Group, list[Tape | Drive]] = defaultdict(list)
        for item, keys in identities.witnesses:
            if isinstance(item, Tape):
                self.missing_key |= not keys.tokens or keys.invalid
                self.needs_uuid |= not keys.label
                self.needs_label |= not keys.uid
            if not keys.tokens:
                continue
            fact = identities.fact(keys)
            hits = identities.catalog.hits(keys)
            if (
                keys.invalid
                or fact in identities.ambiguous
                or len(hits) > 1
                or (not hits and identities.fact_rows[fact])
            ):
                self.uncertain.add(fact)
                continue
            if not hits:
                uncatalogued[fact].append(item)
                continue
            i = next(iter(hits))
            if isinstance(item, Tape):
                self.debt[i].append(item)
            else:
                self.drives[i].append(item)

        # A different pool needs no catalogue match. It still needs a
        # coherent identity and agreement among its own observations.
        for fact, items in uncatalogued.items():
            if not any(isinstance(token, bytes) for token in fact):
                self.uncertain.add(fact)
            elif len(items) > 1:
                debt = [item for item in items if isinstance(item, Tape)]
                drives = [item for item in items if isinstance(item, Drive)]
                if debt and _evidence(debt[0], debt[1:], drives).conflict:
                    self.uncertain.add(fact)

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
    barcode: str | None,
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
        barcode=barcode,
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
        not barcode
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
    activity: _Activity,
) -> list[_Result]:
    identities = activity.identities
    index = identities.catalog
    locations = inventory.locate(activity)
    common = _common_clearance(live, target, bay, activity, blocked)
    witnesses = _Witnesses(identities)
    conflicts = identities.ambiguous | witnesses.uncertain | activity.contradictory
    fences = _Fences(catalog, live, identities, conflicts)
    row_evidence = [
        _evidence(t, witnesses.debt[i], witnesses.drives[i]) for i, t in enumerate(catalog.tapes)
    ]
    contradicted = (
        bool(conflicts)
        or activity.unresolved
        or activity.drive_conflict
        or any(e.conflict for e in row_evidence)
    )
    serial = target.library.library_serial
    results = []
    for i, t in enumerate(catalog.tapes):
        keys = index.keys[i]
        location, place = locations[i]
        checks = _Clearance(common.blocked, common.incomplete)
        group = identities.group(keys)
        fences.apply(keys, group, checks)
        checks.incomplete |= witnesses.incomplete(keys)
        if place and place.drive is not None:
            if bay is not None and bay.status == Drive.DRIVE_STATUS_BUSY:
                checks.incomplete = True
            checks.drive(serial, place.drive, activity)
            if (
                not activity.idle(serial, place.drive)
                or place.drive.status != Drive.DRIVE_STATUS_LOADED
            ):
                checks.incomplete = True
        e = row_evidence[i]
        override = activity.implicated(keys) or (
            place is not None and activity.implicated(place.keys)
        )
        if group in fences.withheld:
            e.amount = "unknown"
            e.size = None
        if contradicted:
            override = True
            e.closing = None
        drives = witnesses.drives[i]
        if (
            len(witnesses.debt[i]) > 1
            or identities.listed[group] > 1
            or (location == "slot" and drives)
        ):
            checks.incomplete = True
        barcode = keys.label
        if barcode is not None and len(index.by_key[barcode]) > 1:
            barcode = None
        results.append(_result(t, barcode, location, place, e, checks, override, activity.writing))
    return results


def _all_due(rows: list[_Result]) -> bool:
    return bool(rows) and all(r.row["closing_due"] is True for r in rows)


def _attention(
    results: list[_Result], inventory: _Inventory, loader: str | None, history: object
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
    if inventory.visible_fault:
        return _notice("check", "inventory")
    if not inventory.complete or loader is None or any(r.incomplete for r in results):
        return _notice("check", "other")
    if history != "finished":
        return _notice("check", "history")
    return _notice("calm", "spare")

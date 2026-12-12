"""Remanence Layer 5 adapter.

Implements the `StorageBackend` Protocol against Remanence's Layer 5 gRPC
contract (proto/layer5.proto).

Fixture construction remains available for tests and dev-only scrubs. The live
constructor, `from_grpc()`, opens a Remanence daemon Catalog channel and maps
`ObjectRecord`/`ObjectCopy` messages into Sutradhara `CopyRecord`s. Object byte
reads use `ReadSessionService.ReadObjectRange`; Catalog metadata is never used
as a byte source.

Sutradhara's object-level model: one logical asset = one Remanence object
(content_sha256 == rem-tar manifest_sha256, per the architecture overview and
remanence/spec-v0.4.md §8.6.5). File-level (per-pax-entry) addressing
lands in a later slice; for day-1 every copy is whole-object.
"""

from __future__ import annotations

import base64
import datetime as dt
import hashlib
import json
import logging
import math
import os
import threading
import time
import uuid
from collections.abc import Iterable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from enum import StrEnum
from functools import lru_cache
from pathlib import Path
from types import TracebackType
from typing import TYPE_CHECKING, Any, Generic, Literal, Protocol, TypeVar, cast

import grpc
from google.protobuf.empty_pb2 import Empty

from sutradhara._proto import layer5_pb2, layer5_pb2_grpc
from sutradhara.backend.port import (
    BackendError,
    BackendLocator,
    BackendMediaError,
    BackendNotFoundError,
    BackendObjectExistsError,
    BackendSessionInvalidatedError,
    BackendStoredCorruptError,
    BackendTransientError,
    BackendUnavailableError,
    BackendWriteInDoubtError,
    ByteRange,
    CopyRecord,
    StreamKind,
    VerifyObserver,
    VerifyResult,
    WitnessResult,
    _hash_observed_chunks,
)
from sutradhara.catalog.types import ContentHash, content_hash
from sutradhara.jobs.runtime_observations import (
    report_batch_checkpointed,
    report_batch_written,
    report_session_open,
)

if TYPE_CHECKING:
    from sutradhara.replication import PoolObject

_WRITE_CHUNK_BYTES = 1024 * 1024
_DRIVE_ASSIGNMENT_POLL_SECONDS = 0.1
# Read-ordering plan calls are metadata-only and bounded so a dead daemon
# can never hang restore admission; a timeout degrades to unordered.
_PLAN_METADATA_TIMEOUT_SECONDS = 15.0
_SESSION_CALL_TIMEOUT_SECONDS = 1800.0
_APPEND_MIN_BYTES_PER_SECOND = 10 * 1024 * 1024
_READ_IDLE_TIMEOUT_SECONDS = 1800.0
_SESSION_CLEANUP_TIMEOUT_SECONDS = 60.0
_PLAN_RPC_TIMEOUT_SECONDS = 30.0
_DRIVE_ASSIGNMENT_ACTIVE = layer5_pb2.DriveAssignment.State.Value("DRIVE_ASSIGNMENT_STATE_ACTIVE")
_DRIVE_ASSIGNMENT_IDLE = layer5_pb2.DriveAssignment.State.Value("DRIVE_ASSIGNMENT_STATE_IDLE")

DriveQueueKey = tuple[str, int]

# Appended to a refused write-open's message when the daemon labels the refusal
# with its torn-tail trailer. The window tests for this constant first and also
# knows the refusal by the daemon's own words: the trailer is often absent.
TORN_TAIL_MARK = "[remanence-torn-tail]"
_TORN_TAIL_METADATA_KEY = "remanence-torn-tail"


@dataclass(frozen=True)
class _RemanenceObjectCopy:
    """One Remanence ObjectCopy entry (proto/layer5.proto: ObjectCopy)."""

    tape_uuid: bytes
    tape_file_number: int
    first_body_lba: int
    pool_id: str
    health: str
    last_verified_at: str | None


@dataclass(frozen=True)
class _RemanenceObject:
    """One Remanence ObjectRecord (proto/layer5.proto: ObjectRecord).

    Only the fields Sutradhara's day-1 slice consumes — the proto has more,
    add them when needed.
    """

    object_id: bytes
    caller_object_id: str
    content_sha256: ContentHash
    size_bytes: int
    body_format: str
    caller_metadata: dict[str, str]
    copies: tuple[_RemanenceObjectCopy, ...]
    # Fixture-mode only: the actual bytes, so read_range can slice. In gRPC
    # mode this is None and reads go to Remanence.
    content: bytes | None = None


@dataclass(frozen=True)
class RemanenceWriteResult:
    """A committed copy plus the identity of its Remanence write session."""

    copy_record: CopyRecord
    session_id: bytes
    drive_element_address: int

    @property
    def logical_id(self) -> ContentHash:
        return self.copy_record.logical_id

    @property
    def native_locator(self) -> BackendLocator:
        return self.copy_record.native_locator

    @property
    def integrity_hash(self) -> ContentHash:
        return self.copy_record.integrity_hash

    @property
    def size_bytes(self) -> int:
        return self.copy_record.size_bytes

    @property
    def metadata(self) -> dict[str, Any]:
        return self.copy_record.metadata


class AppendDurability(StrEnum):
    """Object-grain durability reported by Remanence AppendCommitInfo."""

    WRITTEN = "WRITTEN"
    CHECKPOINTED = "CHECKPOINTED"


@dataclass(frozen=True)
class WrittenReceipt:
    """Advisory identity for an append that is not yet copy-accountable."""

    batch_id: str
    provisional_ordinal: int


@dataclass(frozen=True)
class CommittedCopy:
    """One copy made durable by a checkpoint or checkpointing close."""

    caller_object_id: str
    copy_record: CopyRecord
    batch_id: str
    provisional_ordinal: int

    @property
    def logical_id(self) -> ContentHash:
        return self.copy_record.logical_id

    @property
    def native_locator(self) -> BackendLocator:
        return self.copy_record.native_locator

    @property
    def integrity_hash(self) -> ContentHash:
        return self.copy_record.integrity_hash

    @property
    def size_bytes(self) -> int:
        return self.copy_record.size_bytes

    @property
    def metadata(self) -> dict[str, Any]:
        return self.copy_record.metadata


@dataclass(frozen=True)
class RequeueObject:
    """A caller object that must be re-sent from byte zero after batch loss."""

    caller_object_id: str
    source: Path
    batch_id: str
    provisional_ordinal: int | None


class RemanenceDigestMismatchError(BackendError):
    """The source changes or its supplied digest disagrees with the streamed bytes."""


class RemanenceWriteSessionError(BackendUnavailableError):
    """A write failed after Remanence returned an opened session identity."""

    def __init__(
        self,
        message: str,
        *,
        session_id: bytes,
        drive_element_address: int,
        requeue_objects: tuple[RequeueObject, ...] = (),
    ) -> None:
        super().__init__(message)
        self.session_id = session_id
        self.drive_element_address = drive_element_address
        self.requeue_objects = requeue_objects


class RemanenceWriteInDoubtError(RemanenceWriteSessionError, BackendWriteInDoubtError):
    """Remanence holds the write identity live or quarantined after ABORTED.
    The same holds when a client deadline expires.
    """


class _EnumerateCall(Protocol):
    """A cancellable catalogue stream, with its call retained during iteration."""

    def __iter__(self) -> Iterator[layer5_pb2.ObjectRecord]: ...

    def cancel(self) -> bool: ...


class _CatalogClient(Protocol):
    def EnumerateObjects(self, request: layer5_pb2.EnumerateObjectsRequest) -> _EnumerateCall: ...

    def GetObject(
        self,
        request: layer5_pb2.GetObjectRequest,
        timeout: float | None = None,
    ) -> layer5_pb2.ObjectRecord: ...

    def GetTape(
        self,
        request: layer5_pb2.GetTapeRequest,
        timeout: float | None = None,
    ) -> layer5_pb2.Tape: ...

    def ListTapePools(
        self, request: layer5_pb2.ListTapePoolsRequest
    ) -> layer5_pb2.ListTapePoolsResponse: ...

    def GetFile(
        self, request: layer5_pb2.GetFileRequest, timeout: float | None = None
    ) -> layer5_pb2.FileRecord: ...


class _WriteSessionClient(Protocol):
    def OpenWriteSession(
        self, request: layer5_pb2.OpenWriteSessionRequest, timeout: float | None = None
    ) -> layer5_pb2.WriteSession: ...

    def AppendObject(
        self,
        request_iterator: Iterator[layer5_pb2.AppendObjectMessage],
        timeout: float | None = None,
    ) -> layer5_pb2.ObjectRecord: ...

    def CheckpointSession(
        self, request: layer5_pb2.CheckpointSessionRequest, timeout: float | None = None
    ) -> layer5_pb2.CheckpointSessionResponse | layer5_pb2.WriteSession: ...

    def CloseWriteSession(
        self, request: layer5_pb2.CloseWriteSessionRequest, timeout: float | None = None
    ) -> layer5_pb2.WriteSession: ...

    def AbortWriteSession(
        self, request: layer5_pb2.AbortWriteSessionRequest, timeout: float | None = None
    ) -> layer5_pb2.WriteSession: ...


class _ReadRangeCall(Protocol):
    """The cancellable gRPC call, retained separately from its iteration."""

    def __iter__(self) -> Iterator[layer5_pb2.BytesChunk]: ...

    def cancel(self) -> bool: ...


_StreamItem = TypeVar("_StreamItem")


class _IdleWatch(Generic[_StreamItem]):
    """Bound each daemon-stream next(), excluding work done by its consumer.

    One lazily started thread cancels under the same lock used to arm and
    disarm the deadline. The owner closes the watch in its iteration's finally,
    including when a consumer abandons the stream before exhausting it.
    """

    def __init__(self, call: Iterable[_StreamItem], timeout: float) -> None:
        self._call = cast(_ReadRangeCall | _EnumerateCall, call)
        self._iterator = iter(call)
        self.timeout = timeout
        self.fired = False
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._deadline: float | None = None
        self._thread: threading.Thread | None = None

    def __iter__(self) -> _IdleWatch[_StreamItem]:
        return self

    def __next__(self) -> _StreamItem:
        with self._lock:
            if not self._stop.is_set():
                self._deadline = time.monotonic() + self.timeout
                if self._thread is None:
                    self._thread = threading.Thread(
                        target=self._run, name="remanence-idle-watch", daemon=True
                    )
                    self._thread.start()
        try:
            return next(self._iterator)
        finally:
            with self._lock:
                self._deadline = None

    def _run(self) -> None:
        while not self._stop.wait(self.timeout / 4):
            with self._lock:
                if self._deadline is not None and time.monotonic() >= self._deadline:
                    # Fast direct fakes may be plain generators. Access cancel
                    # only on expiry; production gRPC calls are cancellable.
                    self.fired = bool(self._call.cancel())
                    return

    def close(self) -> None:
        """Disarm and join before the enclosing RPC/session is released."""
        with self._lock:
            self._deadline = None
            self._stop.set()
        if self._thread is not None:
            self._thread.join()


class _ReadSessionClient(Protocol):
    def OpenReadSession(
        self, request: layer5_pb2.OpenReadSessionRequest, timeout: float | None = None
    ) -> layer5_pb2.ReadSession: ...

    def ReadObjectRange(self, request: layer5_pb2.ReadObjectRangeRequest) -> _ReadRangeCall: ...

    def CloseReadSession(
        self, request: layer5_pb2.CloseReadSessionRequest, timeout: float | None = None
    ) -> layer5_pb2.ReadSession: ...


class _LibraryClient(Protocol):
    def GetLiveStatus(
        self, request: layer5_pb2.GetLiveStatusRequest, timeout: float | None = None
    ) -> layer5_pb2.GetLiveStatusResponse: ...


@dataclass(frozen=True)
class LiveDrive:
    """One drive in a snapshot. Byte identities use the catalogue's hex spelling."""

    drive_bay: int | None
    status: int
    drive_serial: str | None
    loaded_tape_uuid: str | None
    drive_uuid: str | None
    session_id: str | None
    lifetime_write_bytes: int | None
    counter_epoch: int | None
    feed_bytes_per_second: int | None


@dataclass(frozen=True)
class LiveLibrary:
    """Keep drives with their own changer and slot inventory, including physical libraries."""

    library: layer5_pb2.Library
    drives: tuple[LiveDrive, ...]
    slots: tuple[layer5_pb2.Slot, ...]
    import_export_ports: tuple[layer5_pb2.PortalSlot, ...]

    @classmethod
    def from_state(cls, state: layer5_pb2.LibraryState, *, live: bool) -> LiveLibrary:
        """Map one library. Only a live snapshot can supply current drive counters."""
        return cls(
            state.library,
            tuple(_live_drive(drive, live=live) for drive in state.drives),
            tuple(state.slots),
            tuple(state.import_export_ports),
        )


@dataclass(frozen=True)
class LiveDriveStatus:
    """One daemon snapshot for all libraries, shared by every row on a page."""

    sampled_at: str | None
    daemon_epoch: int | None
    libraries: tuple[LiveLibrary, ...]

    def session_drive(self, session_id: str) -> tuple[str, LiveDrive] | None:
        """Return the unique session match. A bay alone cannot identify a session."""
        matches = [
            (state.library.library_serial, drive)
            for state in self.libraries
            for drive in state.drives
            if session_id and drive.session_id == session_id
        ]
        return matches[0] if len(matches) == 1 else None


def _live_drive(drive: layer5_pb2.Drive, *, live: bool) -> LiveDrive:
    return LiveDrive(
        drive_bay=drive.element_address if drive.HasField("element_address") else None,
        status=drive.status,
        drive_serial=drive.drive_serial if drive.HasField("drive_serial") else None,
        loaded_tape_uuid=drive.loaded_tape_uuid.hex()
        if drive.HasField("loaded_tape_uuid")
        else None,
        drive_uuid=drive.drive_uuid.hex() if live and drive.HasField("drive_uuid") else None,
        session_id=drive.session_id.hex() if live and drive.HasField("session_id") else None,
        lifetime_write_bytes=drive.lifetime_write_bytes
        if live and drive.HasField("lifetime_write_bytes")
        else None,
        counter_epoch=drive.counter_epoch if live and drive.HasField("counter_epoch") else None,
        feed_bytes_per_second=(
            drive.tape_io_window_feed_bytes_per_second
            if live and drive.HasField("tape_io_window_feed_bytes_per_second")
            else None
        ),
    )


@lru_cache(maxsize=1)
def _progress_timeout(setting: str) -> float:
    """Warn once for an invalid setting, even when the console samples repeatedly."""
    try:
        timeout = float(setting)
    except ValueError:
        pass
    else:
        if 0 < timeout <= 1:
            return timeout
    logging.getLogger(__name__).warning(
        "SUTRA_PROGRESS_TIMEOUT_SECONDS must be in (0, 1] seconds. Using one second."
    )
    return 1.0


def live_drive_status(client: _LibraryClient) -> LiveDriveStatus | None:
    """Sample once. SUTRA_PROGRESS_TIMEOUT_SECONDS defaults to one second and can shorten it."""
    try:
        timeout = _progress_timeout(os.environ.get("SUTRA_PROGRESS_TIMEOUT_SECONDS", "1"))
        response = client.GetLiveStatus(layer5_pb2.GetLiveStatusRequest(), timeout=timeout)
        return LiveDriveStatus(
            sampled_at=response.snapshot_at_utc or None,
            daemon_epoch=response.daemon_epoch or None,
            libraries=tuple(
                LiveLibrary.from_state(state, live=True) for state in response.libraries
            ),
        )
    except Exception:
        logging.getLogger(__name__).debug("Live drive status unavailable", exc_info=True)
        return None


class _DaemonClient(Protocol):
    """The daemon's read-only operation watch; never starts media work."""

    def WatchOperation(
        self, request: layer5_pb2.GetOperationRequest, *, timeout: float
    ) -> Iterator[layer5_pb2.OperationStatus]: ...


class _ReadPlanClient(Protocol):
    def PlanBatchRead(
        self,
        request: layer5_pb2.PlanBatchReadRequest,
        timeout: float | None = None,
    ) -> layer5_pb2.PlanBatchReadResponse: ...


class TapeReadFactsError(BackendError):
    """A single tape's catalog facts are unavailable for restore planning."""

    def __init__(self, tape_uuid: bytes, error: grpc.RpcError) -> None:
        self.tape_uuid = tape_uuid
        self.rpc_error = error
        super().__init__(
            f"Remanence GetTape for {tape_uuid.hex()} failed: {_rpc_error_text(error)}"
        )


@dataclass(frozen=True)
class TapeReadFacts:
    """The `GetTape` facts the read-ordering planning pass consumes.

    `written_extent_lba` is `None` when the R1 optional field is absent —
    absent means unknown and is never defaulted to 0 here; the 0-as-unknown
    conflation is `block_size_bytes`' precedent and stops with it.
    """

    voltag: str
    block_size_bytes: int
    written_extent_lba: int | None


class _ReadOpenBudget:
    """One open's monotonic budget, excluding only process-local bay-lock waits."""

    def __init__(
        self, seconds: float, endpoint: str | None, tape_uuid: bytes, *, started_at: float
    ) -> None:
        self._deadline = started_at + seconds
        self._message = (
            f"Remanence OpenReadSession at {endpoint!r} for tape {tape_uuid.hex()} "
            f"exhausted its {seconds:g}s budget"
        )

    def remaining(self) -> float:
        remaining = self._deadline - time.monotonic()
        if remaining <= 0:
            raise self.expired()
        return remaining

    def exclude_lock_wait(self, seconds: float) -> None:
        self._deadline += seconds

    def expired(self, detail: str | None = None) -> BackendTransientError:
        """Keep the budget context and, for a daemon deadline, its RPC detail."""
        message = self._message if detail is None else f"{self._message}: {detail}"
        return BackendTransientError(message)


class _DriveQueueLease:
    """One process-local turn for an advisory ``(library_serial, bay)`` queue."""

    def __init__(self, key: DriveQueueKey, lock: threading.Lock) -> None:
        self.key = key
        self._lock = lock
        self._released = False

    def release(self) -> None:
        if self._released:
            return
        self._released = True
        self._lock.release()


class _DriveRestoreQueue:
    """Serialize tape session opens by Remanence's bay enforcement unit.

    Live status is advisory. Every turn still calls ``OpenReadSession`` and a
    lost atomic-reservation race is returned to this queue for another turn.
    """

    def __init__(
        self,
        client: _LibraryClient,
        *,
        poll_seconds: float = _DRIVE_ASSIGNMENT_POLL_SECONDS,
    ) -> None:
        self._client = client
        self._poll_seconds = poll_seconds
        self._guard = threading.Lock()
        self._locks: dict[DriveQueueKey, threading.Lock] = {}

    def acquire(
        self, tape_uuid: bytes, budget: _ReadOpenBudget | None = None
    ) -> _DriveQueueLease | None:
        # Advisory: with no usable assignment (surface absent / no match for this tape /
        # assignment vanished / unspecified state) return None — the caller opens directly
        # and the atomic bay reservation + FailedPrecondition-requeue still arbitrate.
        assignments = self._assignments(budget)
        with self._guard:
            held_keys = frozenset(key for key, lock in self._locks.items() if lock.locked())
            assignment = _select_drive_assignment(assignments, tape_uuid, held_keys)
            if assignment is None:
                return None
            key = (assignment.library_serial, int(assignment.bay))
            lock = self._locks.setdefault(key, threading.Lock())
        if budget is not None:
            budget.remaining()
        waiting_since = time.monotonic()
        lock.acquire()
        try:
            if budget is not None:
                budget.exclude_lock_wait(time.monotonic() - waiting_since)
            while True:
                current = _assignment_for_key(self._assignments(budget), key)
                if current is None or current.state not in (
                    _DRIVE_ASSIGNMENT_IDLE,
                    _DRIVE_ASSIGNMENT_ACTIVE,
                ):
                    lock.release()
                    return None
                if current.state == _DRIVE_ASSIGNMENT_IDLE:
                    return _DriveQueueLease(key, lock)
                time.sleep(
                    self._poll_seconds
                    if budget is None
                    else min(self._poll_seconds, budget.remaining())
                )
        except BaseException:
            lock.release()
            raise

    def _assignments(
        self, budget: _ReadOpenBudget | None = None
    ) -> list[layer5_pb2.DriveAssignment]:
        # The drive-assignment surface is ADVISORY. An older daemon without the RPC
        # (UNIMPLEMENTED), or a transient GetLiveStatus failure, degrades to "no
        # assignment info": the caller then opens directly and re-queues on a lost
        # FailedPrecondition race. Never hard-fail a restore on the advisory surface.
        try:
            request = layer5_pb2.GetLiveStatusRequest()
            response = (
                self._client.GetLiveStatus(request)
                if budget is None
                else self._client.GetLiveStatus(request, timeout=budget.remaining())
            )
        except grpc.RpcError:
            return []
        return list(response.drive_assignments)


_DRIVE_QUEUES_GUARD = threading.Lock()
_DRIVE_QUEUES: dict[str, _DriveRestoreQueue] = {}


def _drive_queue_for_endpoint(endpoint: str, client: _LibraryClient) -> _DriveRestoreQueue:
    """Share bay queues across backend instances resolving the same daemon."""

    with _DRIVE_QUEUES_GUARD:
        return _DRIVE_QUEUES.setdefault(endpoint, _DriveRestoreQueue(client))


def _select_drive_assignment(
    assignments: list[layer5_pb2.DriveAssignment],
    tape_uuid: bytes,
    held_keys: frozenset[DriveQueueKey] = frozenset(),
) -> layer5_pb2.DriveAssignment | None:
    """Choose by bay state and loaded tape; ``drive_uuid`` is never a key."""

    ordered = sorted(assignments, key=lambda item: (item.library_serial, int(item.bay)))
    for assignment in ordered:
        if bytes(assignment.loaded_tape_uuid) == tape_uuid:
            return assignment
    for assignment in ordered:
        key = (assignment.library_serial, int(assignment.bay))
        if assignment.state == _DRIVE_ASSIGNMENT_IDLE and key not in held_keys:
            return assignment
    for assignment in ordered:
        key = (assignment.library_serial, int(assignment.bay))
        if key not in held_keys:
            return assignment
    return ordered[0] if ordered else None


def _assignment_for_key(
    assignments: list[layer5_pb2.DriveAssignment], key: DriveQueueKey
) -> layer5_pb2.DriveAssignment | None:
    return next(
        (
            assignment
            for assignment in assignments
            if (assignment.library_serial, int(assignment.bay)) == key
        ),
        None,
    )


class RemanenceBackend:
    """Adapter implementing `StorageBackend` over a Remanence Layer 5 contract.

    Construct via `from_fixture_file()` (dev fixture), `from_objects()` (tests),
    or `from_grpc()` (live daemon Catalog).
    """

    reissue_after_absent = True
    holds_names = True

    def lookup_pool_object(
        self, pool: str, object_name: str, *, candidate_digests: Sequence[bytes]
    ) -> PoolObject | None:
        """Ask the catalogue for the committed caller name in precisely this pool."""
        from sutradhara.replication import PoolObject

        try:
            record = self._require_catalog().GetObject(
                layer5_pb2.GetObjectRequest(pool_id=pool, caller_object_id=object_name),
                timeout=_PLAN_METADATA_TIMEOUT_SECONDS,
            )
        except grpc.RpcError as exc:
            if exc.code() == grpc.StatusCode.NOT_FOUND:
                return None
            raise BackendUnavailableError(
                f"Remanence pool lookup failed: {_rpc_error_text(exc)}"
            ) from exc
        copies = [cp for cp in record.copies if cp.pool_id == pool]
        if not copies:
            return None
        if len(copies) != 1:
            raise BackendUnavailableError(f"Remanence pool {pool!r} returned {len(copies)} copies")
        try:
            copy_record = _copy_record_from_proto(record, copies[0])
        except (ValueError, TypeError) as exc:
            raise BackendUnavailableError(
                "Remanence pool lookup returned a malformed object"
            ) from exc
        return PoolObject(copy_record, bytes(record.content_sha256))

    def __init__(
        self,
        name: str,
        objects: list[_RemanenceObject] | None = None,
        *,
        endpoint: str | None = None,
        catalog: _CatalogClient | None = None,
        write_session: _WriteSessionClient | None = None,
        read_session: _ReadSessionClient | None = None,
        library: _LibraryClient | None = None,
        library_identity: bytes | str | None = None,
        channel: grpc.Channel | None = None,
        read_plan: _ReadPlanClient | None = None,
        read_open_deadline_seconds: float = 600.0,
        daemon: _DaemonClient | None = None,
    ) -> None:
        if not math.isfinite(read_open_deadline_seconds) or read_open_deadline_seconds <= 0:
            raise ValueError("read_open_deadline_seconds must be finite and greater than zero")
        self._read_open_deadline_seconds = read_open_deadline_seconds
        self._name = name
        self._endpoint = endpoint
        self._catalog = catalog
        self._write_session = write_session
        self._read_session = read_session
        self._library = library
        self._read_plan = read_plan
        self._daemon = daemon
        self._library_identity = library_identity
        self._channel = channel
        self._drive_queue = (
            _drive_queue_for_endpoint(endpoint, library)
            if endpoint is not None and library is not None
            else None
        )
        self._objects = objects or []
        # Index by (tape_uuid, tape_file_number) for fast read_range lookup.
        # Live mode (endpoint set) holds no fixture objects, so the index is empty.
        self._by_locator: dict[tuple[bytes, int], _RemanenceObject] = {}
        for obj in self._objects:
            for cp in obj.copies:
                key = (cp.tape_uuid, cp.tape_file_number)
                if key in self._by_locator:
                    raise ValueError(
                        f"duplicate (tape_uuid, tape_file_number) in fixture: "
                        f"{cp.tape_uuid.hex()}/{cp.tape_file_number}"
                    )
                self._by_locator[key] = obj

    @property
    def name(self) -> str:
        return self._name

    @property
    def has_live_catalog(self) -> bool:
        """Return whether Catalog RPCs are available for live metadata checks."""

        return self._catalog is not None

    @property
    def stream_kind(self) -> StreamKind:
        """Remanence ranges are pulled directly from the live gRPC stream."""

        return StreamKind.native_stream

    # --- constructors ----------------------------------------------------

    @classmethod
    def from_fixture_file(cls, name: str, path: Path | str) -> RemanenceBackend:
        """Load a JSON fixture of ObjectRecord-shaped dicts."""
        path = Path(path)
        raw = json.loads(path.read_text())
        return cls.from_object_dicts(name, raw)

    @classmethod
    def from_object_dicts(cls, name: str, dicts: list[dict[str, Any]]) -> RemanenceBackend:
        """Construct from in-memory dicts. Convenient for tests."""
        return cls(name, [_object_from_dict(d) for d in dicts])

    @classmethod
    def from_objects(cls, name: str, objects: list[_RemanenceObject]) -> RemanenceBackend:
        return cls(name, list(objects))

    @classmethod
    def from_grpc(
        cls,
        name: str,
        endpoint: str | None = None,
        *,
        library_identity: bytes | str | None = None,
        read_open_deadline_seconds: float = 600.0,
    ) -> RemanenceBackend:
        """Construct a live adapter targeting a local Remanence daemon.

        Prefer `from_grpc(name, endpoint)`. `from_grpc(endpoint)` is accepted for
        callers that do not have an operator-visible backend name at hand. Only
        Unix-domain sockets are accepted until this adapter has an mTLS client
        credential path for the daemon's TCP listener.
        """
        if endpoint is None:
            endpoint = name
            name = "remanence"
        if not math.isfinite(read_open_deadline_seconds) or read_open_deadline_seconds <= 0:
            raise ValueError("read_open_deadline_seconds must be finite and greater than zero")
        channel = grpc.insecure_channel(
            _grpc_target(endpoint),
            options=_grpc_channel_options(endpoint),
        )
        catalog = cast(
            _CatalogClient,
            layer5_pb2_grpc.CatalogStub(channel),  # type: ignore[no-untyped-call]
        )
        write_session = cast(
            _WriteSessionClient,
            layer5_pb2_grpc.WriteSessionServiceStub(channel),  # type: ignore[no-untyped-call]
        )
        read_session = cast(
            _ReadSessionClient,
            layer5_pb2_grpc.ReadSessionServiceStub(channel),  # type: ignore[no-untyped-call]
        )
        library = cast(
            _LibraryClient,
            layer5_pb2_grpc.LibraryServiceStub(channel),  # type: ignore[no-untyped-call]
        )
        read_plan = cast(
            _ReadPlanClient,
            layer5_pb2_grpc.ReadPlanServiceStub(channel),  # type: ignore[no-untyped-call]
        )
        daemon = cast(
            _DaemonClient,
            layer5_pb2_grpc.DaemonStub(channel),  # type: ignore[no-untyped-call]
        )
        return cls(
            name,
            endpoint=endpoint,
            catalog=catalog,
            write_session=write_session,
            read_session=read_session,
            library=library,
            library_identity=library_identity,
            channel=channel,
            read_plan=read_plan,
            read_open_deadline_seconds=read_open_deadline_seconds,
            daemon=daemon,
        )

    # --- StorageBackend protocol -----------------------------------------

    def enumerate(self) -> Iterator[CopyRecord]:
        if self._catalog is not None:
            return self._enumerate_grpc()
        return self._enumerate_fixture()

    def _enumerate_grpc(self) -> Iterator[CopyRecord]:
        catalog = self._require_catalog()
        request = layer5_pb2.EnumerateObjectsRequest(all=Empty())
        watch: _IdleWatch[layer5_pb2.ObjectRecord] | None = None
        try:
            watch = _IdleWatch(catalog.EnumerateObjects(request), _PLAN_METADATA_TIMEOUT_SECONDS)
            for obj in watch:
                for cp in obj.copies:
                    yield _copy_record_from_proto(obj, cp)
        except grpc.RpcError as e:
            text = (
                f"Remanence Catalog.EnumerateObjects at {self._endpoint!r} failed: "
                f"{_rpc_error_text(e)}"
            )
            if watch is not None and watch.fired and e.code() == grpc.StatusCode.CANCELLED:
                raise BackendTransientError(
                    f"{text}; idle wait exceeded {watch.timeout} seconds"
                ) from e
            if e.code() == grpc.StatusCode.DEADLINE_EXCEEDED:
                raise BackendTransientError(text) from e
            raise BackendUnavailableError(text) from e
        finally:
            if watch is not None:
                watch.close()

    def _enumerate_fixture(self) -> Iterator[CopyRecord]:
        for obj in self._objects:
            for cp in obj.copies:
                yield CopyRecord(
                    logical_id=obj.content_sha256,
                    native_locator={
                        "tape_uuid": cp.tape_uuid.hex(),
                        "tape_file_number": cp.tape_file_number,
                        "first_body_lba": cp.first_body_lba,
                        "object_id": obj.object_id.hex(),
                        "caller_object_id": obj.caller_object_id,
                        "content_sha256": obj.content_sha256.hex(),
                        "pool_id": cp.pool_id,
                        "body_format": obj.body_format,
                    },
                    integrity_hash=obj.content_sha256,
                    size_bytes=obj.size_bytes,
                    metadata={
                        "body_format": obj.body_format,
                        "caller_object_id": obj.caller_object_id,
                        "health": cp.health,
                        "last_verified_at": cp.last_verified_at or "",
                        **{f"caller_meta:{k}": v for k, v in obj.caller_metadata.items()},
                    },
                )

    def read_range(self, locator: BackendLocator, byte_range: ByteRange) -> bytes:
        if self._read_session is not None:
            with self.open_read_session(locator) as reader:
                return reader.read_range(byte_range)
        obj = self._object_for_locator(locator)
        if obj.content is None:
            raise BackendNotFoundError(
                "RemanenceBackend fixture mode has no bytes for this object; "
                "fixture is missing 'content_b64' / 'content_hex'"
            )
        if byte_range.is_whole_object:
            return obj.content
        if byte_range.end > len(obj.content):
            raise ValueError(
                f"byte range end {byte_range.end} exceeds object size {len(obj.content)}"
            )
        return obj.content[byte_range.start : byte_range.end]

    @contextmanager
    def open_range_chunks(
        self,
        locator: BackendLocator,
        byte_range: ByteRange,
        *,
        chunk_bytes: int,
    ) -> Iterator[Iterator[bytes]]:
        """Own a lazy range stream and cancel it before closing its session."""

        with (
            self.open_read_session(locator) as reader,
            reader.open_range_chunks(byte_range, chunk_bytes=chunk_bytes) as chunks,
        ):
            yield chunks

    def open_read_session(self, locator: BackendLocator) -> RemanenceReadSession:
        """Open one reusable session through the advisory per-bay tape queue."""

        if self._read_session is None:
            return RemanenceReadSession.fixture(self, locator)
        started_at = time.monotonic()
        client = self._require_read_session()
        tape_uuid = _uuid_bytes_from_locator(locator, "tape_uuid")
        object_id = _uuid_bytes_from_locator(locator, "object_id")
        budget = _ReadOpenBudget(
            self._read_open_deadline_seconds, self._endpoint, tape_uuid, started_at=started_at
        )
        while True:
            lease = (
                self._drive_queue.acquire(tape_uuid, budget)
                if self._drive_queue is not None
                else None
            )
            try:
                session = client.OpenReadSession(
                    layer5_pb2.OpenReadSessionRequest(
                        tape_target=layer5_pb2.TapeTarget(
                            tape_uuid=tape_uuid,
                            mount_if_needed=True,
                        )
                    ),
                    timeout=budget.remaining(),
                )
            except grpc.RpcError as e:
                if lease is not None:
                    lease.release()
                if e.code() == grpc.StatusCode.DEADLINE_EXCEEDED:
                    raise budget.expired(_rpc_error_text(e)) from e
                if self._drive_queue is not None and _is_active_read_session_race(e):
                    # Bounded backoff so a persistently-busy bay (or a degraded advisory
                    # surface that returned no lease) re-queues without busy-spinning.
                    time.sleep(min(_DRIVE_ASSIGNMENT_POLL_SECONDS, budget.remaining()))
                    continue
                raise BackendUnavailableError(
                    f"Remanence OpenReadSession at {self._endpoint!r} failed: {_rpc_error_text(e)}"
                ) from e
            except BaseException:
                if lease is not None:
                    lease.release()
                raise
            try:
                report_session_open(
                    session_id=session.session_id,
                    drive_element_address=session.drive_element_address,
                    tape_uuid=session.tape_uuid,
                    library=self._library_identity,
                )
                return RemanenceReadSession.live(
                    backend=self,
                    client=client,
                    session_id=session.session_id,
                    drive_element_address=session.drive_element_address,
                    object_id=object_id,
                    drive_queue_lease=lease,
                )
            except BaseException:
                try:
                    self._safe_close_read(client, session.session_id)
                finally:
                    if lease is not None:
                        lease.release()
                raise

    def get_file(self, locator: BackendLocator, *, path: str) -> layer5_pb2.FileRecord:
        """Return one Remanence file catalog row for a stored object path."""

        object_id = _uuid_bytes_from_locator(locator, "object_id")
        if self._catalog is not None:
            try:
                return self._catalog.GetFile(
                    layer5_pb2.GetFileRequest(
                        object_id=object_id,
                        path=path,
                    ),
                    timeout=_PLAN_METADATA_TIMEOUT_SECONDS,
                )
            except grpc.RpcError as e:
                error_type = (
                    BackendTransientError
                    if e.code() == grpc.StatusCode.DEADLINE_EXCEEDED
                    else BackendUnavailableError
                )
                raise error_type(
                    f"Remanence Catalog.GetFile at {self._endpoint!r} failed: {_rpc_error_text(e)}"
                ) from e
        obj = self._object_for_locator(locator)
        if obj.content is None:
            raise BackendNotFoundError("fixture object has no bytes for file size cross-check")
        return layer5_pb2.FileRecord(
            object_id=obj.object_id,
            path=path,
            size_bytes=len(obj.content),
            first_chunk_body_lba=0,
            chunk_count=0,
        )

    # --- read-ordering planner (design-restore-read-ordering §4) ----------
    #
    # These three calls are the whole surface the restore planning pass
    # consumes (hdcache/read_ordering.py). They are metadata-only: no read
    # session, no mount, no tape motion. GetTape errors are typed per tape;
    # other gRPC errors propagate — the
    # ordering module owns the §5 degradation mapping, and a restore must
    # never fail because ordering could not be computed.

    def read_ordering_planner(self) -> RemanenceBackend | None:
        """Return self when the live plan surface is available, else None."""

        if self._catalog is not None and self._read_plan is not None:
            return self
        return None

    def get_tape_facts(self, tape_uuid: bytes) -> TapeReadFacts:
        """Fetch `CartridgeFacts` inputs, or raise a per-tape facts error."""

        catalog = self._require_catalog()
        try:
            tape = catalog.GetTape(
                layer5_pb2.GetTapeRequest(tape_uuid=tape_uuid),
                timeout=_PLAN_METADATA_TIMEOUT_SECONDS,
            )
        except grpc.RpcError as error:
            raise TapeReadFactsError(tape_uuid, error) from error
        return TapeReadFacts(
            voltag=tape.voltag,
            block_size_bytes=int(tape.block_size_bytes),
            written_extent_lba=_optional_u64(tape, "written_extent_lba"),
        )

    def bay_state(self, library_serial: str, bay: int) -> Literal["idle", "busy", "unknown"]:
        """Report one drive bay from live status; reserve nothing, take no lock.

        Exactly one assignment with this serial and bay answers ``idle`` or
        ``busy``. No library client, a failed call, no match, more than one
        match and any other state are all ``unknown``: an unreadable bay is
        never read as a free one (the restore queue's advisory reader, which
        treats a failed call as "no assignments", is deliberately not used).
        """

        if self._library is None:
            return "unknown"
        try:
            response = self._library.GetLiveStatus(
                layer5_pb2.GetLiveStatusRequest(), timeout=_PLAN_METADATA_TIMEOUT_SECONDS
            )
        except grpc.RpcError:
            return "unknown"
        matches = [
            assignment
            for assignment in response.drive_assignments
            if assignment.library_serial == library_serial and int(assignment.bay) == bay
        ]
        if len(matches) != 1:
            return "unknown"
        state = matches[0].state
        if state == _DRIVE_ASSIGNMENT_IDLE:
            return "idle"
        if state == _DRIVE_ASSIGNMENT_ACTIVE:
            return "busy"
        return "unknown"

    def media_readiness_outcome(
        self, operation_id: str, *, timeout_s: float
    ) -> Literal["ready", "failed", "not-found", "unanswered"]:
        """Read a readiness wait from the daemon's live registry, within one RPC budget.

        This neither starts an operation nor changes media. Missing clients,
        interrupted watches and mismatched identities give no readiness evidence.
        """
        if self._daemon is None or not math.isfinite(timeout_s) or timeout_s <= 0:
            return "unanswered"
        try:
            identity = uuid.UUID(operation_id).bytes
        except ValueError:
            return "unanswered"
        try:
            statuses = self._daemon.WatchOperation(
                layer5_pb2.GetOperationRequest(operation_id=identity), timeout=timeout_s
            )
            try:
                for status in statuses:
                    if (
                        status.operation_id != identity
                        or status.operation_kind != "media_readiness_wait"
                    ):
                        return "unanswered"
                    if status.state == layer5_pb2.OPERATION_STATE_SUCCEEDED:
                        return "ready"
                    if status.state in (
                        layer5_pb2.OPERATION_STATE_FAILED,
                        layer5_pb2.OPERATION_STATE_CANCELLED,
                        layer5_pb2.OPERATION_STATE_COMPLETION_UNKNOWN,
                    ):
                        return "failed"
            finally:
                cancel = getattr(statuses, "cancel", None)
                if cancel is not None:
                    cancel()
        except grpc.RpcError as exc:
            return "not-found" if exc.code() == grpc.StatusCode.NOT_FOUND else "unanswered"
        return "unanswered"

    def get_copy_read_span(self, locator: BackendLocator) -> tuple[int, int] | None:
        """Return this copy's volume-global `[start, end)` span, or None.

        None means the tape file predates span capture (the R1 optional
        fields are absent) or the copy is unknown to the daemon — the item
        joins the unordered tail; absence is never guessed and never 0.
        """

        object_id = _uuid_bytes_from_locator(locator, "object_id")
        tape_uuid = _uuid_bytes_from_locator(locator, "tape_uuid")
        tape_file_number = int(locator["tape_file_number"])
        catalog = self._require_catalog()
        record = catalog.GetObject(
            layer5_pb2.GetObjectRequest(object_id=object_id),
            timeout=_PLAN_METADATA_TIMEOUT_SECONDS,
        )
        for cp in record.copies:
            if bytes(cp.tape_uuid) != tape_uuid:
                continue
            if int(cp.tape_file_number) != tape_file_number:
                continue
            if cp.HasField("global_start_block") and cp.HasField("global_end_block"):
                return (int(cp.global_start_block), int(cp.global_end_block))
            return None
        return None

    def plan_batch_read(
        self, request: layer5_pb2.PlanBatchReadRequest
    ) -> layer5_pb2.PlanBatchReadResponse:
        """One `ReadPlanService.PlanBatchRead` call; RpcError propagates."""

        if self._read_plan is None:
            raise BackendUnavailableError(
                "RemanenceBackend has no ReadPlanService client (fixture mode)"
            )
        return self._read_plan.PlanBatchRead(request, timeout=_PLAN_RPC_TIMEOUT_SECONDS)

    def verify(
        self, locator: BackendLocator, *, observe: VerifyObserver | None = None
    ) -> VerifyResult:
        """Measure the stored object in one read session, observing the hashed bytes."""
        if self._read_session is not None:
            with self.open_range_chunks(locator, ByteRange(0, 0), chunk_bytes=256 * 1024) as chunks:
                actual = _hash_observed_chunks(chunks, observe)
            expected = _hash_from_locator_required(locator)
            if actual == expected:
                return VerifyResult(ok=True, measured=True, actual_hash=actual)
            return VerifyResult(
                ok=False,
                measured=True,
                actual_hash=actual,
                detail=f"expected {expected.hex()[:12]}…, got {actual.hex()[:12]}…",
            )
        obj = self._object_for_locator(locator)
        if obj.content is None:
            # Fixture without bytes: trust the declared hash.
            return VerifyResult(
                ok=True,
                measured=False,
                actual_hash=obj.content_sha256,
                detail="fixture mode: bytes not available; declared hash assumed",
            )
        actual = _hash_observed_chunks((obj.content,), observe)
        if actual == obj.content_sha256:
            return VerifyResult(ok=True, measured=True, actual_hash=actual)
        return VerifyResult(
            ok=False,
            measured=True,
            actual_hash=actual,
            detail=f"expected {obj.content_sha256.hex()[:12]}…, got {actual.hex()[:12]}…",
        )

    def witness_copy(
        self,
        locator: BackendLocator,
        *,
        expected_hash: ContentHash,
    ) -> WitnessResult:
        """Cross-check one tape locator through Catalog.GetObject by object id."""

        if self._catalog is None:
            return WitnessResult(False, "Remanence live catalog unavailable")
        object_id = _uuid_bytes_from_locator(locator, "object_id")
        tape_uuid = _uuid_bytes_from_locator(locator, "tape_uuid")
        request = layer5_pb2.GetObjectRequest(object_id=object_id)
        last_error = "unknown catalog failure"
        for attempt in range(2):
            try:
                try:
                    obj = self._catalog.GetObject(request, timeout=1.0)
                except TypeError:
                    # Lightweight test stubs may not model gRPC call options.
                    obj = self._catalog.GetObject(request)
                break
            except grpc.RpcError as exc:
                last_error = _rpc_error_text(exc)
                if attempt == 0:
                    time.sleep(0.05)
        else:
            return WitnessResult(False, f"Catalog.GetObject unavailable: {last_error}")
        if bytes(obj.content_sha256) != bytes(expected_hash):
            return WitnessResult(False, "catalog digest disagreement")
        matching = [copy for copy in obj.copies if bytes(copy.tape_uuid) == tape_uuid]
        if not matching:
            return WitnessResult(False, "catalog object does not include locator tape")
        if not any(copy.health == layer5_pb2.ObjectCopy.OBJECT_COPY_HEALTH_OK for copy in matching):
            return WitnessResult(False, "locator tape health is not OK")
        return WitnessResult(True)

    def open_batch(self, pool: str) -> BatchWriter:
        """Open one checkpoint batch against a Remanence tape pool."""

        client = self._require_write_session()
        try:
            session = client.OpenWriteSession(
                layer5_pb2.OpenWriteSessionRequest(
                    pool_target=layer5_pb2.TapePoolTarget(
                        pool_id=pool,
                        mount_if_needed=True,
                    )
                ),
                timeout=_SESSION_CALL_TIMEOUT_SECONDS,
            )
        except grpc.RpcError as e:
            error_type = (
                BackendTransientError
                if e.code() == grpc.StatusCode.DEADLINE_EXCEEDED
                else BackendUnavailableError
            )
            message = (
                f"Remanence OpenWriteSession at {self._endpoint!r} failed: {_rpc_error_text(e)}"
            )
            if _has_torn_tail_label(e):
                message = f"{message} {TORN_TAIL_MARK}"
            raise error_type(message) from e
        if self._library is not None:
            try:
                from sutradhara.job_progress import record_write_open

                record_write_open(self._library, session.session_id)
            except Exception:
                # The caller cannot abort this session until we return its BatchWriter.
                logging.getLogger(__name__).debug("Write baseline unavailable", exc_info=True)
        report_session_open(
            session_id=session.session_id,
            drive_element_address=session.drive_element_address,
            tape_uuid=session.tape_uuid,
            library=self._library_identity,
        )
        return BatchWriter(
            backend=self,
            client=client,
            session_id=bytes(session.session_id),
            tape_uuid=bytes(session.tape_uuid),
            drive_element_address=int(session.drive_element_address),
        )

    def write_object_to_pool(
        self,
        source: Path | str,
        pool: str,
        *,
        caller_object_id: str | None = None,
        content_sha256: bytes | None = None,
    ) -> RemanenceWriteResult:
        """Write one local file through the checkpoint batch funnel.

        Existing callers retain the synchronous batch-of-one contract: this
        method opens, appends, checkpoints, and closes before returning the
        checkpoint-returned copy. The source stays unchanged while it streams.
        A failed append is never resent within the session; a later attempt
        rebuilds or reseals the artifact and sends a new object.
        """

        if content_sha256 is not None and len(content_sha256) != 32:
            raise ValueError("content_sha256 must be exactly 32 bytes")
        source = Path(source)
        caller_id = caller_object_id or source.name
        return self._write_one_object(source, pool, caller_id, content_sha256=content_sha256)

    def write_canonical_object_to_pool(
        self,
        source: Path | str,
        pool: str,
        *,
        object_id: bytes,
        caller_object_id: str,
        content_sha256: bytes,
    ) -> RemanenceWriteResult:
        """Store a built plaintext REM-OBJECT with its build identity, without wrapping."""
        if not isinstance(object_id, bytes) or len(object_id) != 16 or not any(object_id):
            raise ValueError("object_id must be a non-nil 16-byte UUID")
        if not caller_object_id:
            raise ValueError("caller_object_id must be non-empty")
        if not isinstance(content_sha256, bytes) or len(content_sha256) != 32:
            raise ValueError("content_sha256 must be exactly 32 bytes")
        source = Path(source)
        if source.stat().st_size == 0:
            raise ValueError("canonical object must have nonzero size")
        return self._write_one_object(
            source,
            pool,
            caller_object_id,
            content_sha256=content_sha256,
            stored_object_id=object_id,
        )

    def _write_one_object(
        self,
        source: Path,
        pool: str,
        caller_id: str,
        *,
        content_sha256: bytes | None,
        stored_object_id: bytes | None = None,
    ) -> RemanenceWriteResult:
        """Share the batch-of-one commit and abort boundary for both write routes."""
        batch = self.open_batch(pool)
        try:
            batch.append(
                source,
                caller_id,
                content_sha256=content_sha256,
                stored_object_id=stored_object_id,
            )
            committed = [*batch.checkpoint(), *batch.close()]
        except Exception:
            batch.abort("batch-of-one write failed")
            raise
        except BaseException:
            if stored_object_id is not None:
                # Give up the local-file session before its work folder is removed.
                # An interrupted abort must not replace the original interruption.
                try:  # noqa: SIM105 -- keep the explicit interruption guard required by SW-S2.
                    batch.abort("batch-of-one write interrupted")
                except BaseException:
                    pass
            raise
        matches = [copy for copy in committed if copy.caller_object_id == caller_id]
        if len(matches) != 1:
            raise RemanenceWriteSessionError(
                f"Remanence checkpoint returned {len(matches)} committed copies for "
                f"caller_object_id={caller_id!r}",
                session_id=batch.session_id,
                drive_element_address=batch.drive_element_address,
            )
        return RemanenceWriteResult(
            copy_record=matches[0].copy_record,
            session_id=batch.session_id,
            drive_element_address=batch.drive_element_address,
        )

    # --- helpers ---------------------------------------------------------

    def _require_catalog(self) -> _CatalogClient:
        if self._catalog is None:
            raise BackendUnavailableError(
                "RemanenceBackend is not configured with a live Catalog client"
            )
        return self._catalog

    def _require_write_session(self) -> _WriteSessionClient:
        if self._write_session is None:
            raise BackendError(
                "RemanenceBackend has no live WriteSession client; "
                "write_object_to_pool requires a live daemon (from_grpc)"
            )
        return self._write_session

    def _require_read_session(self) -> _ReadSessionClient:
        if self._read_session is None:
            raise BackendUnavailableError(
                "RemanenceBackend has no live ReadSession client; "
                "live read_range/verify require a live daemon (from_grpc)"
            )
        return self._read_session

    def _safe_close_read(
        self,
        client: _ReadSessionClient,
        session_id: bytes,
    ) -> None:
        try:
            client.CloseReadSession(
                layer5_pb2.CloseReadSessionRequest(session_id=session_id),
                timeout=_SESSION_CLEANUP_TIMEOUT_SECONDS,
            )
        except grpc.RpcError:
            return

    def _append_messages(
        self,
        session_id: bytes,
        source: Path,
        caller_object_id: str,
        *,
        content_sha256: bytes | None = None,
        stored_object_id: bytes | None = None,
    ) -> Iterator[layer5_pb2.AppendObjectMessage]:
        """Hand a canonical file over by path, or stream an ordinary append.

        A canonical start uses the supplied digest without reading the file;
        the daemon checks the bytes through its own spool link. The caller
        keeps its name until checkpoint or until it gives up the session.
        For an ordinary start, the replay promise means the file stays unchanged while it streams.
        Sutradhara never resends a failed append from the same file within the
        session; a later attempt rebuilds or reseals and sends a new object.
        For raw representations, the sealed path is the intake file itself,
        so the mismatch check also covers a change to that file.
        """

        if content_sha256 is not None and len(content_sha256) != 32:
            raise ValueError("content_sha256 must be exactly 32 bytes")
        digest = hashlib.sha256()
        if stored_object_id is not None:
            yield layer5_pb2.AppendObjectMessage(
                canonical_local_start=layer5_pb2.AppendCanonicalLocalObjectStart(
                    session_id=session_id,
                    declared_size_bytes=source.stat().st_size,
                    expected_plaintext_digest=layer5_pb2.Digest(
                        algorithm="sha256",
                        value=content_sha256,
                    ),
                    expected_object_id=stored_object_id,
                    expected_caller_object_id=caller_object_id,
                    local_source_path=str(source.absolute()),
                )
            )
            yield layer5_pb2.AppendObjectMessage(
                finish=layer5_pb2.AppendObjectFinish(
                    session_id=session_id,
                    expected_content_sha256=content_sha256,
                    expected_content_digest=layer5_pb2.Digest(
                        algorithm="sha256", value=content_sha256
                    ),
                )
            )
            return
        else:
            start = layer5_pb2.AppendObjectStart(
                session_id=session_id,
                caller_object_id=caller_object_id,
                declared_size_bytes=source.stat().st_size,
            )
            if content_sha256 is not None:
                start.expected_content_sha256 = content_sha256
                start.expected_content_digest.CopyFrom(
                    layer5_pb2.Digest(algorithm="sha256", value=content_sha256)
                )
                start.source_replay_capability = (
                    layer5_pb2.SOURCE_REPLAY_CAPABILITY_REPLAY_FROM_START
                )
            yield layer5_pb2.AppendObjectMessage(start=start)
        with source.open("rb") as f:
            while True:
                chunk = f.read(_WRITE_CHUNK_BYTES)
                if not chunk:
                    break
                digest.update(chunk)
                yield layer5_pb2.AppendObjectMessage(
                    chunk=layer5_pb2.AppendObjectChunk(
                        session_id=session_id,
                        data=chunk,
                    )
                )
        streamed_digest = digest.digest()
        if content_sha256 is not None and streamed_digest != content_sha256:
            raise RemanenceDigestMismatchError(
                f"Remanence content SHA-256 mismatch: supplied={content_sha256.hex()} "
                f"streamed={streamed_digest.hex()}"
            )
        finish_digest = content_sha256 if content_sha256 is not None else streamed_digest
        yield layer5_pb2.AppendObjectMessage(
            finish=layer5_pb2.AppendObjectFinish(
                session_id=session_id,
                expected_content_sha256=finish_digest,
                expected_content_digest=layer5_pb2.Digest(algorithm="sha256", value=finish_digest),
            )
        )

    def _safe_abort(
        self,
        client: _WriteSessionClient,
        session_id: bytes,
        reason: str,
    ) -> None:
        try:
            client.AbortWriteSession(
                layer5_pb2.AbortWriteSessionRequest(
                    session_id=session_id,
                    reason=reason,
                ),
                timeout=_SESSION_CLEANUP_TIMEOUT_SECONDS,
            )
        except Exception:
            return

    def _object_for_locator(self, locator: BackendLocator) -> _RemanenceObject:
        try:
            tape_uuid = bytes.fromhex(str(locator["tape_uuid"]))
            tape_file_number = int(locator["tape_file_number"])
        except (KeyError, ValueError, TypeError) as e:
            raise BackendNotFoundError(
                f"remanence locator must have 'tape_uuid' (hex) + "
                f"'tape_file_number' (int); got {locator!r}: {e}"
            ) from e
        try:
            return self._by_locator[(tape_uuid, tape_file_number)]
        except KeyError as e:
            raise BackendNotFoundError(
                f"no object at tape {tape_uuid.hex()[:12]}…, file {tape_file_number}"
            ) from e


@dataclass(frozen=True)
class _PendingAppend:
    """Process-local append state retained until a committed-copy response."""

    source: Path
    caller_object_id: str
    receipt: WrittenReceipt
    legacy_record: layer5_pb2.ObjectRecord | None


class BatchWriter:
    """Checkpoint-scoped Remanence writer with explicit WRITTEN accounting.

    ``append`` never exposes a ``CopyRecord``. Only ``checkpoint`` or a
    checkpointing ``close`` can return ``CommittedCopy`` values, so callers
    cannot accidentally register provisional tape positions.
    """

    def __init__(
        self,
        *,
        backend: RemanenceBackend,
        client: _WriteSessionClient,
        session_id: bytes,
        tape_uuid: bytes,
        drive_element_address: int,
    ) -> None:
        self._backend = backend
        self._client = client
        self.session_id = session_id
        self.tape_uuid = tape_uuid
        self.drive_element_address = drive_element_address
        self._pending: list[_PendingAppend] = []
        self._closed = False
        self._batch_id: str | None = None
        self._next_ordinal = 1

    def __enter__(self) -> BatchWriter:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        if exc_type is None:
            self.close()
        else:
            self.abort(str(exc or exc_type.__name__))

    def append(
        self,
        source: Path | str,
        caller_object_id: str,
        *,
        content_sha256: bytes | None = None,
        stored_object_id: bytes | None = None,
    ) -> WrittenReceipt:
        """Stream one object and return only its advisory WRITTEN identity.

        The replay promise means the file stays unchanged while it streams.
        Sutradhara never resends a failed append from the same file within the
        session; a later attempt rebuilds or reseals and sends a new object.
        For raw representations, the sealed path is the intake file itself,
        so the mismatch check also covers a change to that file.
        """

        self._require_open()
        if content_sha256 is not None and len(content_sha256) != 32:
            raise ValueError("content_sha256 must be exactly 32 bytes")
        if stored_object_id is not None:
            if (
                not isinstance(stored_object_id, bytes)
                or len(stored_object_id) != 16
                or not any(stored_object_id)
            ):
                raise ValueError("stored_object_id must be a non-nil 16-byte UUID")
            if content_sha256 is None:
                raise ValueError("stored_object_id requires content_sha256")
        source = Path(source)
        if not caller_object_id:
            raise ValueError("caller_object_id must be non-empty")
        if any(item.caller_object_id == caller_object_id for item in self._pending):
            raise ValueError(f"caller_object_id {caller_object_id!r} is already pending")
        stream_error: RemanenceDigestMismatchError | None = None

        def messages() -> Iterator[layer5_pb2.AppendObjectMessage]:
            """End a mismatched stream cleanly and raise in the caller's thread."""

            nonlocal stream_error
            try:
                yield from self._backend._append_messages(
                    self.session_id,
                    source,
                    caller_object_id,
                    content_sha256=content_sha256,
                    stored_object_id=stored_object_id,
                )
            except RemanenceDigestMismatchError as exc:
                stream_error = exc

        try:
            size = source.stat().st_size
            response = self._client.AppendObject(
                messages(),
                timeout=_SESSION_CALL_TIMEOUT_SECONDS + size / _APPEND_MIN_BYTES_PER_SECOND,
            )
            if stream_error is not None:
                raise stream_error
            receipt, durability = _written_receipt_from_response(
                response,
                fallback_batch_id=self._batch_id or self.session_id.hex(),
                fallback_ordinal=self._next_ordinal,
            )
            if self._batch_id is not None and receipt.batch_id != self._batch_id:
                raise BackendError(
                    f"Remanence changed batch id {self._batch_id!r} -> {receipt.batch_id!r}"
                )
            self._batch_id = receipt.batch_id
            self._next_ordinal = max(self._next_ordinal + 1, receipt.provisional_ordinal + 1)
            self._pending.append(
                _PendingAppend(
                    source=source,
                    caller_object_id=caller_object_id,
                    receipt=receipt,
                    legacy_record=response if durability is None else None,
                )
            )
            report_batch_written(
                batch_id=receipt.batch_id,
                provisional_ordinal=receipt.provisional_ordinal,
                caller_object_id=caller_object_id,
                source=source,
            )
            return receipt
        except Exception as exc:
            requeue = [*self._requeue_objects()]
            if not any(item.caller_object_id == caller_object_id for item in requeue):
                requeue.append(
                    RequeueObject(
                        caller_object_id=caller_object_id,
                        source=source,
                        batch_id=self._batch_id or self.session_id.hex(),
                        provisional_ordinal=None,
                    )
                )
            error = self._fail(stream_error or exc, tuple(requeue))
            if error is exc:
                raise
            raise error from exc

    def checkpoint(self) -> list[CommittedCopy]:
        """Barrier the current batch and return exactly its committed copies."""

        self._require_open()
        try:
            response = self._client.CheckpointSession(
                layer5_pb2.CheckpointSessionRequest(session_id=self.session_id),
                timeout=_SESSION_CALL_TIMEOUT_SECONDS,
            )
            return self._accept_committed(response, operation="CheckpointSession")
        except Exception as exc:
            if isinstance(exc, RemanenceWriteSessionError):
                raise
            raise self._fail(exc, self._requeue_objects()) from exc

    def close(self) -> list[CommittedCopy]:
        """Close the session, checkpointing and returning any pending copies."""

        if self._closed:
            return []
        try:
            response = self._client.CloseWriteSession(
                layer5_pb2.CloseWriteSessionRequest(session_id=self.session_id),
                timeout=_SESSION_CALL_TIMEOUT_SECONDS,
            )
            committed = self._accept_committed(response, operation="CloseWriteSession")
            self._closed = True
            return committed
        except Exception as exc:
            if isinstance(exc, RemanenceWriteSessionError):
                raise
            raise self._fail(exc, self._requeue_objects()) from exc

    def abort(self, reason: str) -> None:
        """Best-effort abort; safe after failure or a prior close."""

        if self._closed:
            return
        self._backend._safe_abort(self._client, self.session_id, reason)
        self._closed = True

    def _accept_committed(
        self,
        response: layer5_pb2.CheckpointSessionResponse | layer5_pb2.WriteSession,
        *,
        operation: str,
    ) -> list[CommittedCopy]:
        response_commits = _committed_proto_pairs_from_response(response, operation=operation)
        legacy_fallback = response_commits is None
        if response_commits is None:
            # PRE-CHECKPOINT COMPATIBILITY NOTE: a legacy daemon/client pair returned
            # WriteSession without a committed set after AppendObject had already
            # returned the durable ObjectRecord. Keep that fallback only for an
            # actual WriteSession response; modern CheckpointSessionResponse values
            # must carry the generated committed-object/copy set.
            if any(item.legacy_record is None for item in self._pending):
                raise BackendError(f"Remanence {operation} response omitted the committed-copy set")
            response_commits = [
                (record, _select_written_copy(record, self.tape_uuid))
                for pending_item in self._pending
                if (record := pending_item.legacy_record) is not None
            ]

        by_caller = {item.caller_object_id: item for item in self._pending}
        committed: list[CommittedCopy] = []
        seen: set[str] = set()
        item: _PendingAppend | None
        for index, (obj, cp) in enumerate(response_commits):
            if legacy_fallback and index < len(self._pending):
                item = self._pending[index]
                caller_object_id = item.caller_object_id
            else:
                caller_object_id = obj.caller_object_id
                item = by_caller.get(caller_object_id)
            if item is None:
                raise BackendError(
                    f"Remanence {operation} returned unknown caller_object_id {caller_object_id!r}"
                )
            value = CommittedCopy(
                caller_object_id=caller_object_id,
                copy_record=_copy_record_from_proto(obj, cp),
                batch_id=item.receipt.batch_id,
                provisional_ordinal=item.receipt.provisional_ordinal,
            )
            if value.caller_object_id in seen:
                raise BackendError(
                    f"Remanence {operation} returned duplicate committed copy for "
                    f"{value.caller_object_id!r}"
                )
            seen.add(value.caller_object_id)
            committed.append(value)

        expected = set(by_caller)
        if seen != expected:
            missing = sorted(expected - seen)
            raise BackendError(
                f"Remanence {operation} did not commit every pending caller object: {missing}"
            )
        if self._batch_id is not None:
            report_batch_checkpointed(
                batch_id=self._batch_id,
                caller_object_ids=tuple(sorted(seen)),
            )
        self._pending.clear()
        self._batch_id = None
        return committed

    def _require_open(self) -> None:
        if self._closed:
            raise BackendError("Remanence batch writer is closed")

    def _requeue_objects(self) -> tuple[RequeueObject, ...]:
        return tuple(
            RequeueObject(
                caller_object_id=item.caller_object_id,
                source=item.source,
                batch_id=item.receipt.batch_id,
                provisional_ordinal=item.receipt.provisional_ordinal,
            )
            for item in self._pending
        )

    def _fail(
        self,
        exc: BaseException,
        requeue_objects: tuple[RequeueObject, ...],
    ) -> BackendError:
        detail = _rpc_error_text(exc) if isinstance(exc, grpc.RpcError) else str(exc)
        self._backend._safe_abort(self._client, self.session_id, detail)
        self._closed = True
        if isinstance(exc, RemanenceDigestMismatchError):
            return exc
        if isinstance(exc, grpc.RpcError) and exc.code() == grpc.StatusCode.ALREADY_EXISTS:
            return BackendObjectExistsError(f"Remanence pool already holds the object: {detail}")
        error_type = (
            RemanenceWriteInDoubtError
            if isinstance(exc, grpc.RpcError)
            and exc.code() in {grpc.StatusCode.ABORTED, grpc.StatusCode.DEADLINE_EXCEEDED}
            else RemanenceWriteSessionError
        )
        return error_type(
            f"Remanence write session at {self._backend._endpoint!r} failed: {detail}",
            session_id=self.session_id,
            drive_element_address=self.drive_element_address,
            requeue_objects=requeue_objects,
        )


class RemanenceReadSession:
    """Reusable read-session wrapper for several ranges from one Remanence object."""

    def __init__(
        self,
        *,
        backend: RemanenceBackend,
        client: _ReadSessionClient | None,
        session_id: bytes | None,
        drive_element_address: int | None,
        object_id: bytes | None,
        fixture_locator: BackendLocator | None = None,
        drive_queue_lease: _DriveQueueLease | None = None,
    ) -> None:
        self._backend = backend
        self._client = client
        self._session_id = session_id
        self._drive_element_address = drive_element_address
        self._object_id = object_id
        self._fixture_locator = fixture_locator
        self._drive_queue_lease = drive_queue_lease
        self._closed = False

    @classmethod
    def live(
        cls,
        *,
        backend: RemanenceBackend,
        client: _ReadSessionClient,
        session_id: bytes,
        drive_element_address: int,
        object_id: bytes,
        drive_queue_lease: _DriveQueueLease | None = None,
    ) -> RemanenceReadSession:
        return cls(
            backend=backend,
            client=client,
            session_id=session_id,
            drive_element_address=drive_element_address,
            object_id=object_id,
            drive_queue_lease=drive_queue_lease,
        )

    @classmethod
    def fixture(cls, backend: RemanenceBackend, locator: BackendLocator) -> RemanenceReadSession:
        return cls(
            backend=backend,
            client=None,
            session_id=None,
            drive_element_address=None,
            object_id=None,
            fixture_locator=dict(locator),
        )

    def __enter__(self) -> RemanenceReadSession:
        return self

    @property
    def session_id(self) -> bytes | None:
        """Return the opened Remanence session id, or ``None`` in fixture mode."""

        return self._session_id

    @property
    def drive_element_address(self) -> int | None:
        """Return the drive element address selected for this live session."""

        return self._drive_element_address

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()

    def read_range(self, byte_range: ByteRange) -> bytes:
        if self._closed:
            raise BackendUnavailableError("Remanence read session is already closed")
        if self._client is None:
            if self._fixture_locator is None:
                raise BackendUnavailableError("fixture read session has no locator")
            obj = self._backend._object_for_locator(self._fixture_locator)
            if obj.content is None:
                raise BackendNotFoundError(
                    "RemanenceBackend fixture mode has no bytes for this object; "
                    "fixture is missing 'content_b64' / 'content_hex'"
                )
            if byte_range.is_whole_object:
                return obj.content
            if byte_range.end > len(obj.content):
                raise ValueError(
                    f"byte range end {byte_range.end} exceeds object size {len(obj.content)}"
                )
            return obj.content[byte_range.start : byte_range.end]

        session_id, drive_element_address, object_id = self._require_live_state()
        watch: _IdleWatch[layer5_pb2.BytesChunk] | None = None
        try:
            stream = self._client.ReadObjectRange(
                layer5_pb2.ReadObjectRangeRequest(
                    session_id=session_id,
                    object_id=object_id,
                    start_byte=byte_range.start,
                    end_byte=byte_range.end,
                )
            )
            watch = _IdleWatch(stream, _READ_IDLE_TIMEOUT_SECONDS)
            return b"".join(chunk.data for chunk in watch)
        except grpc.RpcError as e:
            if watch is not None and watch.fired and e.code() == grpc.StatusCode.CANCELLED:
                raise _read_idle_error(
                    self._backend._endpoint,
                    e,
                    watch.timeout,
                    session_id=session_id,
                    drive_element_address=drive_element_address,
                ) from e
            raise _read_object_range_error(
                self._backend._endpoint,
                e,
                session_id=session_id,
                drive_element_address=drive_element_address,
            ) from e
        finally:
            if watch is not None:
                watch.close()

    @contextmanager
    def open_range_chunks(
        self,
        byte_range: ByteRange,
        *,
        chunk_bytes: int,
    ) -> Iterator[Iterator[bytes]]:
        """Yield range chunks while retaining ownership of the cancellable RPC call."""

        if chunk_bytes <= 0:
            raise ValueError("chunk_bytes must be greater than zero")
        if self._closed:
            raise BackendUnavailableError("Remanence read session is already closed")
        if self._client is None:
            yield self._fixture_range_chunks(byte_range, chunk_bytes=chunk_bytes)
            return

        session_id, drive_element_address, object_id = self._require_live_state()
        try:
            call = self._client.ReadObjectRange(
                layer5_pb2.ReadObjectRangeRequest(
                    session_id=session_id,
                    object_id=object_id,
                    start_byte=byte_range.start,
                    end_byte=byte_range.end,
                )
            )
        except grpc.RpcError as e:
            raise _read_object_range_error(
                self._backend._endpoint,
                e,
                session_id=session_id,
                drive_element_address=drive_element_address,
            ) from e
        watch: _IdleWatch[layer5_pb2.BytesChunk] | None = None
        try:
            watch = _IdleWatch(call, _READ_IDLE_TIMEOUT_SECONDS)
            yield self._grpc_range_chunks(watch)
        finally:
            if watch is not None:
                watch.close()
            # Correctness-critical ordering: dropping the server receiver must
            # unblock its bounded producer before CloseReadSession reaches the
            # same drive actor.
            call.cancel()

    def _fixture_range_chunks(
        self,
        byte_range: ByteRange,
        *,
        chunk_bytes: int,
    ) -> Iterator[bytes]:
        if self._fixture_locator is None:
            raise BackendUnavailableError("fixture read session has no locator")
        obj = self._backend._object_for_locator(self._fixture_locator)
        if obj.content is None:
            raise BackendNotFoundError(
                "RemanenceBackend fixture mode has no bytes for this object; "
                "fixture is missing 'content_b64' / 'content_hex'"
            )
        end = len(obj.content) if byte_range.is_whole_object else byte_range.end
        if end > len(obj.content):
            raise ValueError(f"byte range end {end} exceeds object size {len(obj.content)}")
        position = byte_range.start
        while position < end:
            next_position = min(position + chunk_bytes, end)
            yield obj.content[position:next_position]
            position = next_position

    def _grpc_range_chunks(self, watch: _IdleWatch[layer5_pb2.BytesChunk]) -> Iterator[bytes]:
        session_id, drive_element_address, _object_id = self._require_live_state()
        try:
            for chunk in watch:
                yield chunk.data
        except grpc.RpcError as e:
            if watch.fired and e.code() == grpc.StatusCode.CANCELLED:
                raise _read_idle_error(
                    self._backend._endpoint,
                    e,
                    watch.timeout,
                    session_id=session_id,
                    drive_element_address=drive_element_address,
                ) from e
            raise _read_object_range_error(
                self._backend._endpoint,
                e,
                session_id=session_id,
                drive_element_address=drive_element_address,
            ) from e
        finally:
            watch.close()

    def _require_live_state(self) -> tuple[bytes, int, bytes]:
        """Return complete live-session state or fail without relying on assertions."""

        session_id = self._session_id
        drive_element_address = self._drive_element_address
        object_id = self._object_id
        if session_id is None or drive_element_address is None or object_id is None:
            raise BackendUnavailableError("Remanence live read session state is incomplete")
        return session_id, drive_element_address, object_id

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        if self._client is None or self._session_id is None:
            if self._drive_queue_lease is not None:
                self._drive_queue_lease.release()
            return
        try:
            self._backend._safe_close_read(self._client, self._session_id)
        finally:
            if self._drive_queue_lease is not None:
                self._drive_queue_lease.release()


# --- fixture decoding ----------------------------------------------------


def _object_from_dict(d: dict[str, Any]) -> _RemanenceObject:
    """Decode one ObjectRecord-shaped fixture dict."""
    content = _decode_content(d)
    return _RemanenceObject(
        object_id=_decode_uuid_field(d, "object_id"),
        caller_object_id=str(d.get("caller_object_id", "")),
        content_sha256=_decode_hash_field(d, "content_sha256"),
        size_bytes=int(d["logical_size_bytes"]),
        body_format=str(d.get("body_format", "rem-tar-v1")),
        caller_metadata={str(k): str(v) for k, v in d.get("caller_metadata", {}).items()},
        copies=tuple(_copy_from_dict(c) for c in d.get("copies", [])),
        content=content,
    )


def _copy_from_dict(d: dict[str, Any]) -> _RemanenceObjectCopy:
    return _RemanenceObjectCopy(
        tape_uuid=_decode_uuid_field(d, "tape_uuid"),
        tape_file_number=int(d["tape_file_number"]),
        first_body_lba=int(d.get("first_body_lba", 0)),
        pool_id=str(d.get("pool_id", "")),
        health=str(d.get("health", "ok")),
        last_verified_at=d.get("last_verified_at"),
    )


def _decode_hash_field(d: dict[str, Any], key: str) -> ContentHash:
    value = d[key]
    if isinstance(value, str):
        return content_hash(bytes.fromhex(value))
    if isinstance(value, bytes):
        return content_hash(value)
    raise ValueError(f"{key} must be hex string or bytes; got {type(value).__name__}")


def _decode_uuid_field(d: dict[str, Any], key: str) -> bytes:
    value = d[key]
    if isinstance(value, str):
        # Accept either 36-char hyphenated UUID or 32-char hex.
        decoded = bytes.fromhex(value.replace("-", ""))
    elif isinstance(value, bytes):
        decoded = value
    else:
        raise ValueError(f"{key} must be UUID string or bytes; got {type(value).__name__}")

    if len(decoded) != 16:
        raise ValueError(f"{key} must be a 16-byte UUID; got {len(decoded)} bytes")
    return decoded


def _decode_content(d: dict[str, Any]) -> bytes | None:
    """Optional content bytes from fixture."""
    if "content_b64" in d:
        return base64.b64decode(d["content_b64"])
    if "content_hex" in d:
        return bytes.fromhex(d["content_hex"])
    return None


# --- live proto decoding -------------------------------------------------


def _copy_record_from_proto(obj: layer5_pb2.ObjectRecord, cp: layer5_pb2.ObjectCopy) -> CopyRecord:
    digest = content_hash(obj.content_sha256)
    metadata: dict[str, Any] = {
        "body_format": obj.body_format,
        "caller_object_id": obj.caller_object_id,
        "health": _copy_health(cp.health),
        "last_verified_at": _timestamp_text(cp, "last_verified_at"),
        **{f"caller_meta:{k}": v for k, v in obj.caller_metadata.items()},
    }
    if obj.HasField("append_commit_info"):
        metadata["append_commit_info"] = _append_commit_info_from_proto(obj.append_commit_info)
    return CopyRecord(
        logical_id=digest,
        native_locator=_native_locator_from_proto(obj, cp),
        integrity_hash=digest,
        size_bytes=int(obj.logical_size_bytes),
        metadata=metadata,
    )


def _select_written_copy(
    obj: layer5_pb2.ObjectRecord,
    tape_uuid: bytes,
) -> layer5_pb2.ObjectCopy:
    """Pick the ObjectCopy committed by the write session."""
    matching = [cp for cp in obj.copies if cp.tape_uuid == tape_uuid]
    if len(matching) == 1:
        return matching[0]
    if not matching and len(obj.copies) == 1:
        return obj.copies[0]
    raise BackendError(
        f"Remanence committed-copy response returned {len(obj.copies)} copies; cannot "
        f"identify the one written to tape {tape_uuid.hex()[:12]}…"
    )


def _written_receipt_from_response(
    obj: layer5_pb2.ObjectRecord,
    *,
    fallback_batch_id: str,
    fallback_ordinal: int,
) -> tuple[WrittenReceipt, AppendDurability | None]:
    """Map generated AppendCommitInfo while tolerating a legacy absent field."""

    info = obj.append_commit_info if obj.HasField("append_commit_info") else None
    durability = _append_durability(info)
    if durability is AppendDurability.WRITTEN:
        if obj.copies:
            raise BackendError("Remanence WRITTEN ack exposed a committed ObjectCopy")
        if info is not None and info.HasField("tape_file_number"):
            raise BackendError("Remanence WRITTEN ack exposed provisional tape_file_number")

    batch_id = info.batch_id.hex() if info is not None and info.batch_id else fallback_batch_id
    provisional_ordinal = (
        int(info.provisional_ordinal)
        if info is not None and info.HasField("provisional_ordinal")
        else fallback_ordinal
    )
    if provisional_ordinal < 0:
        raise BackendError("Remanence provisional ordinal must be non-negative")
    return WrittenReceipt(batch_id, provisional_ordinal), durability


def _append_durability(
    info: layer5_pb2.AppendCommitInfo | None,
) -> AppendDurability | None:
    """Map the generated durability enum; absent marks a legacy append response."""

    if info is None:
        return None
    value = info.durability
    if value == layer5_pb2.APPEND_DURABILITY_WRITTEN:
        return AppendDurability.WRITTEN
    if value == layer5_pb2.APPEND_DURABILITY_CHECKPOINTED:
        return AppendDurability.CHECKPOINTED
    raise BackendError(f"Remanence AppendCommitInfo has unknown durability {value!r}")


def _committed_proto_pairs_from_response(
    response: layer5_pb2.CheckpointSessionResponse | layer5_pb2.WriteSession,
    *,
    operation: str,
) -> list[tuple[layer5_pb2.ObjectRecord, layer5_pb2.ObjectCopy]] | None:
    """Pair the generated committed object/copy sets, or identify legacy WriteSession."""

    if isinstance(response, layer5_pb2.CheckpointSessionResponse):
        objects = list(response.committed_objects)
        copies = list(response.committed_copies)
    elif isinstance(response, layer5_pb2.WriteSession):
        objects = list(response.checkpointed_objects)
        copies = list(response.committed_copies)
        if not objects and not copies:
            return None
    else:
        raise BackendError(
            f"Remanence {operation} returned unexpected response type {type(response).__name__}"
        )
    if len(objects) != len(copies):
        raise BackendError(
            f"Remanence {operation} returned {len(copies)} copies for "
            f"{len(objects)} committed objects"
        )
    return list(zip(objects, copies, strict=True))


def _native_locator_from_proto(
    obj: layer5_pb2.ObjectRecord, cp: layer5_pb2.ObjectCopy
) -> BackendLocator:
    """Canonical proto -> native_locator mapping.

    This shape must match the write path's canonical locator exactly, because
    Sutradhara keys copies by json.dumps(native_locator, sort_keys=True,
    separators=(",", ":")).
    """
    return {
        "tape_uuid": _hex_bytes(cp.tape_uuid, "tape_uuid", length=16),
        "tape_file_number": int(cp.tape_file_number),
        "first_body_lba": int(cp.first_body_lba),
        "object_id": _hex_bytes(obj.object_id, "object_id", length=16),
        "caller_object_id": obj.caller_object_id,
        "content_sha256": _hex_bytes(obj.content_sha256, "content_sha256", length=32),
        "pool_id": cp.pool_id,
        "body_format": obj.body_format,
    }


def _canonical_locator_from_mapping(locator: BackendLocator) -> BackendLocator:
    return {
        "tape_uuid": _uuid_bytes_from_locator(locator, "tape_uuid").hex(),
        "tape_file_number": int(locator["tape_file_number"]),
        "first_body_lba": int(locator["first_body_lba"]),
        "object_id": _uuid_bytes_from_locator(locator, "object_id").hex(),
        "caller_object_id": str(locator["caller_object_id"]),
        "content_sha256": _hash_from_locator_required(locator).hex(),
        "pool_id": str(locator["pool_id"]),
        "body_format": str(locator["body_format"]),
    }


def _copy_identity_from_locator(locator: BackendLocator) -> tuple[bytes, int, int]:
    try:
        return (
            _uuid_bytes_from_locator(locator, "tape_uuid"),
            int(locator["tape_file_number"]),
            int(locator["first_body_lba"]),
        )
    except (KeyError, ValueError, TypeError) as e:
        raise BackendNotFoundError(
            "remanence locator must have tape_uuid, tape_file_number, and "
            f"first_body_lba; got {locator!r}: {e}"
        ) from e


def _hash_from_locator(locator: BackendLocator) -> ContentHash | None:
    if "content_sha256" not in locator:
        return None
    return _hash_from_locator_required(locator)


def _hash_from_locator_required(locator: BackendLocator) -> ContentHash:
    try:
        value = locator["content_sha256"]
        if not isinstance(value, str):
            raise TypeError(f"content_sha256 must be a hex string, got {type(value).__name__}")
        return content_hash(bytes.fromhex(value))
    except (KeyError, ValueError, TypeError) as e:
        raise BackendNotFoundError(
            f"remanence locator must have content_sha256 hex; got {locator!r}: {e}"
        ) from e


def _uuid_bytes_from_locator(locator: BackendLocator, key: str) -> bytes:
    try:
        value = locator[key]
        if not isinstance(value, str):
            raise TypeError(f"{key} must be a UUID hex string, got {type(value).__name__}")
        decoded = bytes.fromhex(value.replace("-", ""))
    except (KeyError, ValueError, TypeError) as e:
        raise BackendNotFoundError(
            f"remanence locator must have {key!r} as UUID hex; got {locator!r}: {e}"
        ) from e
    if len(decoded) != 16:
        raise BackendNotFoundError(
            f"remanence locator {key!r} must be 16 bytes; got {len(decoded)}"
        )
    return decoded


def _hex_bytes(value: bytes, field: str, *, length: int) -> str:
    if len(value) != length:
        raise BackendUnavailableError(
            f"Remanence Catalog returned {field} with {len(value)} bytes; expected {length}"
        )
    return value.hex()


def _copy_health(value: int) -> str:
    health = int(value)
    labels: dict[int, str] = {
        int(layer5_pb2.ObjectCopy.OBJECT_COPY_HEALTH_UNSPECIFIED): "unspecified",
        int(layer5_pb2.ObjectCopy.OBJECT_COPY_HEALTH_OK): "ok",
        int(layer5_pb2.ObjectCopy.OBJECT_COPY_HEALTH_SUSPECT): "suspect",
        int(layer5_pb2.ObjectCopy.OBJECT_COPY_HEALTH_DEGRADED): "degraded",
        int(layer5_pb2.ObjectCopy.OBJECT_COPY_HEALTH_LOST): "lost",
    }
    return labels.get(health, f"unknown:{health}")


def _append_commit_info_from_proto(info: layer5_pb2.AppendCommitInfo) -> dict[str, Any]:
    return {
        "append_mode": _append_mode(info.append_mode),
        "tape_uuid": _hex_bytes(info.tape_uuid, "append_commit_info.tape_uuid", length=16),
        "voltag": info.voltag if info.HasField("voltag") else None,
        "tape_file_number": int(info.tape_file_number),
        "first_body_lba": int(info.first_body_lba),
        "position_before_lba": _optional_u64(info, "position_before_lba"),
        "position_after_lba": _optional_u64(info, "position_after_lba"),
        "journal_record_ordinal": _optional_u64(info, "journal_record_ordinal"),
        "estimated_remaining_bytes": _optional_u64(info, "estimated_remaining_bytes"),
        "sealed_after_write": info.sealed_after_write
        if info.HasField("sealed_after_write")
        else None,
    }


def _append_mode(value: int) -> str:
    labels: dict[int, str] = {
        int(layer5_pb2.APPEND_MODE_UNSPECIFIED): "unspecified",
        int(layer5_pb2.APPEND_MODE_FRESH): "fresh",
        int(layer5_pb2.APPEND_MODE_APPEND): "append",
        int(layer5_pb2.APPEND_MODE_RESUME_CONTROL): "resume_control",
        int(layer5_pb2.APPEND_MODE_SEAL): "seal",
    }
    return labels.get(int(value), f"unknown:{int(value)}")


def _optional_u64(message: Any, field: str) -> int | None:
    if not message.HasField(field):
        return None
    return int(getattr(message, field))


def _timestamp_text(message: Any, field: str) -> str:
    if not message.HasField(field):
        return ""
    value = getattr(message, field)
    return str(value.ToDatetime(tzinfo=dt.UTC).isoformat())


def _grpc_target(endpoint: str) -> str:
    if not endpoint.startswith("unix:"):
        raise ValueError(
            "Remanence daemon endpoints must use unix: sockets; "
            "TCP requires mTLS, which this adapter does not configure"
        )
    return endpoint


def _grpc_channel_options(endpoint: str) -> tuple[tuple[str, str], ...]:
    if endpoint.startswith("unix:"):
        # tonic's UDS connector uses a dummy HTTP authority. grpcio otherwise
        # sends the socket path as :authority, which the daemon rejects.
        return (("grpc.default_authority", "127.0.0.1:50051"),)
    return ()


def _read_idle_error(
    endpoint: str | None,
    error: grpc.RpcError,
    timeout: float,
    *,
    session_id: bytes,
    drive_element_address: int,
) -> BackendTransientError:
    """Attach the existing read-session identity to a watch-caused cancellation."""
    result = BackendTransientError(
        f"Remanence ReadObjectRange at {endpoint!r} idle wait exceeded {timeout} seconds: "
        f"{_rpc_error_text(error)}"
    )
    result.session_id = session_id  # type: ignore[attr-defined]
    result.drive_element_address = drive_element_address  # type: ignore[attr-defined]
    return result


def _has_media_finding(error: grpc.RpcError) -> bool:
    """Read the daemon's finding without decoding entries; tolerate unavailable metadata."""
    try:
        trailers = getattr(error, "trailing_metadata", None)
        if not callable(trailers):
            return False
        for key, value in trailers() or ():
            if (
                (isinstance(key, str) and key == "remanence-finding")
                or (isinstance(key, bytes) and key == b"remanence-finding")
            ) and (
                (isinstance(value, str) and value == "media-damage")
                or (isinstance(value, bytes) and value == b"media-damage")
            ):
                return True
    except Exception:
        return False
    return False


def _has_torn_tail_label(error: grpc.RpcError) -> bool:
    """True when the refusal carries the daemon's torn-tail trailer, whatever its value."""
    try:
        trailers = getattr(error, "trailing_metadata", None)
        if not callable(trailers):
            return False
        for key, _value in trailers() or ():
            if (isinstance(key, str) and key == _TORN_TAIL_METADATA_KEY) or (
                isinstance(key, bytes) and key == _TORN_TAIL_METADATA_KEY.encode()
            ):
                return True
    except Exception:
        return False
    return False


def _read_object_range_error(
    endpoint: str | None,
    error: grpc.RpcError,
    *,
    session_id: bytes,
    drive_element_address: int,
) -> BackendError:
    text = f"Remanence ReadObjectRange at {endpoint!r} failed: {_rpc_error_text(error)}"
    code = error.code()
    if code == grpc.StatusCode.DATA_LOSS:
        result: BackendError = BackendStoredCorruptError(text)
    elif _has_media_finding(error):
        result = BackendMediaError(
            f"{text}; remanence-finding=media-damage; "
            f"could not be read at its recorded position; "
            f"drive_element_address={drive_element_address}"
        )
    elif code in {
        grpc.StatusCode.UNAVAILABLE,
        grpc.StatusCode.DEADLINE_EXCEEDED,
    }:
        result = BackendTransientError(text)
    elif code in {
        grpc.StatusCode.NOT_FOUND,
        grpc.StatusCode.FAILED_PRECONDITION,
        grpc.StatusCode.ABORTED,
        grpc.StatusCode.INVALID_ARGUMENT,
    }:
        result = BackendSessionInvalidatedError(text)
    else:
        result = BackendUnavailableError(text)
    result.session_id = session_id  # type: ignore[attr-defined]
    result.drive_element_address = drive_element_address  # type: ignore[attr-defined]
    return result


def _is_active_read_session_race(error: grpc.RpcError) -> bool:
    """Recognize a lost open race that must return to the queue.

    Both refusals mean another session holds the bay or the tape: the bay-level
    "read session already active" and the tape-level "tape is already mounted"
    (another process, such as a worker verify job, won the reservation).
    """

    if error.code() != grpc.StatusCode.FAILED_PRECONDITION:
        return False
    details = str(error.details() or "").lower()
    return "read session already active" in details or "tape is already mounted" in details


def _rpc_error_text(error: grpc.RpcError) -> str:
    details_raw = error.details()
    details = "" if details_raw is None else str(details_raw)
    code = error.code()
    code_name = str(getattr(code, "name", code))
    if details:
        return f"{code_name}: {details}"
    return code_name

"""IntakeService implementation for streaming card/drive intake.

The servicer writes streamed payload units into a landing directory and seals a
standard receive BagIt bag at commit. Verification, catalog registration, and
terminal markers remain owned by ``sutra intake watch``.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import itertools
import json
import logging
import os
import shutil
import tempfile
import threading
import time
import uuid
from collections.abc import Iterable
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath
from typing import Any

import grpc
from sqlalchemy import Engine

from sutradhara._proto import intake_pb2, intake_pb2_grpc
from sutradhara.api import store as api_store
from sutradhara.artifactclass_policy import ArtifactClassPolicyError, get_artifactclass_policy
from sutradhara.catalog.session import make_session_factory
from sutradhara.grpc import assembly
from sutradhara.grpc import ca as grpc_ca
from sutradhara.grpc import store as grpc_store
from sutradhara.grpc.progress import ReceiveProgressRegistry
from sutradhara.grpc.status import intake_status
from sutradhara_receive import (
    CANONICALIZATION_VERSION,
    DATA_DIR_NAME,
    ReceiveError,
    canonicalize_manifest_path,
    safe_payload_path,
    slug_operator,
)

LOG = logging.getLogger(__name__)
LEASE_LOST_DETAIL = "source lease lost during upload"


@dataclass(frozen=True)
class GrpcIntakeConfig:
    """Runtime dependencies for the IntakeService."""

    engine: Engine
    landing_root: Path
    validate_artifactclass: bool = True
    progress_registry: ReceiveProgressRegistry | None = None
    lease_renewal_floor: dt.timedelta = api_store.DEFAULT_HEARTBEAT_INTERVAL


@dataclass
class _RuntimeState:
    """Process-local coordination for concurrent streams of one intake."""

    lock: threading.Lock = field(default_factory=threading.Lock)
    ledger_lock: threading.Lock = field(default_factory=threading.Lock)
    lease_renewal_lock: threading.Lock = field(default_factory=threading.Lock)
    next_lease_renewal_at: float = 0.0
    next_marker_touch_at: float = 0.0
    lease_lost: bool = False
    in_flight: int = 0


class IntakeServicer(intake_pb2_grpc.IntakeServiceServicer):
    """gRPC servicer for streaming intake."""

    def __init__(self, config: GrpcIntakeConfig) -> None:
        self.config = config
        self.progress_registry = config.progress_registry or ReceiveProgressRegistry()
        self._runtime: dict[str, _RuntimeState] = {}
        self._runtime_lock = threading.Lock()

    def StartIntake(self, request: Any, context: Any) -> Any:
        identity = self._identity(context)
        self._validate_start_request(request, context)
        now = dt.datetime.now(dt.UTC)
        intake_id = _mint_intake_id(identity.operator, now, self.config.landing_root)
        intake_dir = self.config.landing_root / intake_id
        try:
            factory = make_session_factory(self.config.engine)
            with factory.begin() as session:
                decision = api_store.claim_start_intake(
                    session,
                    operator_username=identity.operator,
                    device_id=identity.device_id,
                    idempotency_key=request.idempotency_key,
                    intake_id=intake_id,
                )
                if decision.state == "resume":
                    if decision.intake_id is None:
                        raise RuntimeError("resume decision has no intake id")
                    self._assert_resume_request(
                        decision.intake_id,
                        identity,
                        request,
                        context,
                    )
                elif decision.state == "claimed":
                    intake_dir.mkdir(parents=True, mode=0o755)
                    (intake_dir / DATA_DIR_NAME).mkdir()
                    (intake_dir / ".incoming").mkdir()
                    _write_json(
                        intake_dir / ".receiving.json",
                        {
                            "intake_id": intake_id,
                            "landing": str(self.config.landing_root),
                            "source_kind": request.source_kind,
                            "operator": identity.operator,
                            "device_id": identity.device_id,
                            "source_ref": request.source_ref,
                            "artifactclass": request.artifactclass,
                            "label": request.label,
                            "started_at": now.isoformat(),
                            "receive_version": "grpc-stream-v1",
                            "canonicalization_version": CANONICALIZATION_VERSION,
                            "transport": "grpc-stream",
                            "state": "streaming",
                        },
                    )
                    grpc_store.insert_intake(
                        session,
                        intake_id=intake_id,
                        operator=identity.operator,
                        device_id=identity.device_id,
                        idempotency_key=request.idempotency_key,
                        source_plan_digest=request.source_plan_digest,
                        artifactclass=request.artifactclass,
                        source_kind=request.source_kind,
                        source_ref=request.source_ref or None,
                        label=request.label or None,
                        landing_root=str(self.config.landing_root),
                    )
            if decision.state == "missing":
                _abort(
                    context,
                    grpc.StatusCode.FAILED_PRECONDITION,
                    "no authorized receive intent",
                )
            if decision.state == "resume":
                if decision.intake_id is None:
                    raise RuntimeError("resume decision has no intake id")
                self.progress_registry.start(
                    decision.intake_id,
                    planned_bytes_total=_planned_bytes_total(request),
                )
                return intake_pb2.StartIntakeResponse(intake_id=decision.intake_id)
            self.progress_registry.start(
                intake_id,
                planned_bytes_total=_planned_bytes_total(request),
            )
        except Exception:
            if intake_dir.exists():
                shutil.rmtree(intake_dir)
            raise
        return intake_pb2.StartIntakeResponse(intake_id=intake_id)

    def UploadFile(self, request_iterator: Iterable[Any], context: Any) -> Any:
        iterator = iter(request_iterator)
        try:
            first = next(iterator)
        except StopIteration:
            _abort(context, grpc.StatusCode.INVALID_ARGUMENT, "UploadFile requires chunks")
        relpath = _validate_wire_relpath(first.relpath, context)
        runtime = self._runtime_for(first.intake_id)
        with runtime.lock:
            row = self._owned_row(first.intake_id, context)
            if row.state != "streaming":
                _abort(context, grpc.StatusCode.FAILED_PRECONDITION, "intake is not streaming")
            runtime.in_flight += 1
        try:
            return self._receive_file(row, relpath, first, iterator, runtime, context)
        finally:
            with runtime.lock:
                runtime.in_flight = max(0, runtime.in_flight - 1)

    def ListIntakeFiles(self, request: Any, context: Any) -> Any:
        row = self._owned_row(request.intake_id, context)
        runtime = self._runtime_for(row.intake_id)
        with runtime.lock:
            if row.state == "streaming" and runtime.in_flight == 0:
                _clear_incoming(_intake_dir(row))
        records = _read_receipts(_intake_dir(row))
        return intake_pb2.ListIntakeFilesResponse(
            files=[
                intake_pb2.FileRecord(relpath=relpath, server_sha256=digest, bytes=size)
                for relpath, (digest, size) in sorted(records.items())
            ]
        )

    def CommitIntake(self, request: Any, context: Any) -> Any:
        row = self._owned_row(request.intake_id, context)
        if row.state == "committed":
            if row.manifest_digest != request.manifest_digest:
                _abort(context, grpc.StatusCode.FAILED_PRECONDITION, "manifest digest conflict")
            (_intake_dir(row) / ".receiving.json").unlink(missing_ok=True)
            _fsync_dir(_intake_dir(row))
            self.progress_registry.discard(row.intake_id)
            return intake_pb2.CommitIntakeResponse(
                intake_id=row.intake_id,
                status=self._live_status(row),
            )
        if row.state == "aborted":
            _abort(context, grpc.StatusCode.FAILED_PRECONDITION, "intake is aborted")
        runtime = self._runtime_for(row.intake_id)
        with runtime.lock:
            if runtime.in_flight:
                _abort(context, grpc.StatusCode.FAILED_PRECONDITION, "upload in flight")
            factory = make_session_factory(self.config.engine)
            with factory.begin() as session:
                if not grpc_store.compare_and_set_state(
                    session,
                    row.intake_id,
                    expect="streaming",
                    update="committing",
                ):
                    _abort(context, grpc.StatusCode.FAILED_PRECONDITION, "intake is not streaming")

        rollback_attempted = False
        try:
            missing = _reupload_relpaths(_read_receipts(_intake_dir(row)), request.files)
            if missing:
                rollback_attempted = True
                try:
                    matched = self._rollback_to_streaming(row.intake_id)
                except BaseException:
                    LOG.exception("receive rollback failed: intake_id=%s", row.intake_id)
                    raise
                if not matched:
                    LOG.error("receive rollback matched no row: intake_id=%s", row.intake_id)
                    _abort(context, grpc.StatusCode.FAILED_PRECONDITION, "intake is not streaming")
                return intake_pb2.CommitIntakeResponse(
                    intake_id=row.intake_id,
                    status="streaming",
                    reupload_relpaths=missing,
                )

            try:
                if assembly.manifest_digest(request.files) != request.manifest_digest:
                    raise assembly.AssemblyError("manifest_digest does not match commit files")
                assembly.assemble_committed_bag(
                    _intake_dir(row),
                    row=row,
                    files=request.files,
                    receive_facts=request.receive_facts,
                    package_indexes=request.package_indexes,
                )
            except ReceiveError as exc:
                _abort(context, grpc.StatusCode.FAILED_PRECONDITION, str(exc))

            factory = make_session_factory(self.config.engine)
            with factory.begin() as session:
                grpc_store.set_committed_digest(session, row.intake_id, request.manifest_digest)
        except BaseException:
            if not rollback_attempted:
                rollback_attempted = True
                try:
                    if not self._rollback_to_streaming(row.intake_id):
                        LOG.error("receive rollback matched no row: intake_id=%s", row.intake_id)
                except BaseException:
                    LOG.exception("receive rollback failed: intake_id=%s", row.intake_id)
            raise
        (_intake_dir(row) / ".receiving.json").unlink(missing_ok=True)
        _fsync_dir(_intake_dir(row))
        self.progress_registry.discard(row.intake_id)
        return intake_pb2.CommitIntakeResponse(intake_id=row.intake_id, status="verifying")

    def GetIntakeStatus(self, request: Any, context: Any) -> Any:
        row = self._owned_row(request.intake_id, context)
        view = intake_status(row)
        return intake_pb2.IntakeStatusResponse(
            intake_id=row.intake_id,
            status=view.status,
            errors=view.errors,
        )

    def AbortIntake(self, request: Any, context: Any) -> Any:
        row = self._owned_row(request.intake_id, context)
        if row.state == "committed":
            _abort(
                context, grpc.StatusCode.FAILED_PRECONDITION, "committed intake cannot be aborted"
            )
        if row.state != "aborted":
            intake_dir = _intake_dir(row)
            if intake_dir.exists():
                shutil.rmtree(intake_dir)
            factory = make_session_factory(self.config.engine)
            with factory.begin() as session:
                grpc_store.set_state(session, row.intake_id, "aborted")
                api_store.transition_device_intent_terminal(
                    session,
                    intake_id=row.intake_id,
                    terminal_state="aborted",
                )
        self.progress_registry.discard(row.intake_id)
        return intake_pb2.AbortIntakeResponse(intake_id=row.intake_id, status="aborted")

    def _receive_file(
        self,
        row: grpc_store.GrpcIntake,
        relpath: str,
        first: Any,
        iterator: Iterable[Any],
        runtime: _RuntimeState,
        context: Any,
    ) -> Any:
        intake_dir = _intake_dir(row)
        incoming = intake_dir / ".incoming"
        incoming.mkdir(exist_ok=True)
        temp_path = incoming / f"{uuid.uuid4().hex}.tmp"
        destination = safe_payload_path(intake_dir / DATA_DIR_NAME, relpath)
        digest = hashlib.sha256()
        received = 0
        total = max(0, int(first.file_size))
        last_seen = False
        self.progress_registry.update_file(
            row.intake_id,
            relpath=relpath,
            bytes_received=0,
            bytes_total=total,
        )
        try:
            with temp_path.open("xb") as handle:
                for chunk in itertools.chain((first,), iterator):
                    if chunk.intake_id != row.intake_id or chunk.relpath != relpath:
                        _abort(context, grpc.StatusCode.INVALID_ARGUMENT, "chunk identity changed")
                    self._renew_lease_on_activity(row.intake_id, intake_dir, runtime, context)
                    if chunk.file_size > 0:
                        total = max(total, int(chunk.file_size))
                    if chunk.data:
                        if chunk.offset != received:
                            _abort(
                                context, grpc.StatusCode.INVALID_ARGUMENT, "unexpected chunk offset"
                            )
                        digest.update(chunk.data)
                        handle.write(chunk.data)
                        received += len(chunk.data)
                        self.progress_registry.update_file(
                            row.intake_id,
                            relpath=relpath,
                            bytes_received=received,
                            bytes_total=total,
                        )
                    if chunk.is_last:
                        last_seen = True
                        break
                if not last_seen:
                    _abort(context, grpc.StatusCode.INVALID_ARGUMENT, "stream ended before is_last")
                handle.flush()
                os.fsync(handle.fileno())
            destination.parent.mkdir(parents=True, exist_ok=True)
            temp_path.replace(destination)
            _fsync_dir(destination.parent)
            server_sha = digest.hexdigest()
            self.progress_registry.update_file(
                row.intake_id,
                relpath=relpath,
                bytes_received=received,
                bytes_total=max(total, received),
            )
            with runtime.ledger_lock:
                _append_receipt(intake_dir, relpath=relpath, digest=server_sha, size=received)
            self.progress_registry.complete_file(row.intake_id, relpath=relpath)
            return intake_pb2.FileReceipt(
                relpath=relpath,
                server_sha256=server_sha,
                received_bytes=received,
            )
        except Exception:
            temp_path.unlink(missing_ok=True)
            raise

    def _renew_lease_on_activity(
        self,
        intake_id: str,
        intake_dir: Path,
        runtime: _RuntimeState,
        context: Any,
    ) -> None:
        """Throttle durable lease renewal while upload chunks are arriving."""

        now = time.monotonic()
        renewal: api_store.LeaseRenewalState | None = None
        with runtime.lease_renewal_lock:
            if runtime.lease_lost:
                renewal = "lost"
            elif now >= runtime.next_lease_renewal_at:
                runtime.next_lease_renewal_at = now + max(
                    0.0,
                    self.config.lease_renewal_floor.total_seconds(),
                )
                try:
                    renewal = api_store.renew_device_intake_lease(
                        self.config.engine,
                        intake_id=intake_id,
                        floor=self.config.lease_renewal_floor,
                    )
                except Exception:
                    runtime.next_lease_renewal_at = 0.0
                    LOG.warning(
                        "transient receive lease renewal error; upload continues: intake_id=%s",
                        intake_id,
                        exc_info=True,
                    )
                if renewal == "lost":
                    runtime.lease_lost = True
            if renewal != "lost" and now >= runtime.next_marker_touch_at:
                runtime.next_marker_touch_at = now + max(
                    0.0, self.config.lease_renewal_floor.total_seconds()
                )
                try:
                    os.utime(intake_dir / ".receiving.json", None)
                except OSError:
                    LOG.warning(
                        "receive marker touch failed; upload continues: intake_id=%s",
                        intake_id,
                        exc_info=True,
                    )
        if renewal != "lost":
            return
        self._fail_intake_after_lease_loss(intake_id)
        self.progress_registry.discard(intake_id)
        _abort(context, grpc.StatusCode.FAILED_PRECONDITION, LEASE_LOST_DETAIL)

    def _fail_intake_after_lease_loss(self, intake_id: str) -> None:
        """Durably fail an intake without disturbing a replacement lease owner."""

        factory = make_session_factory(self.config.engine)
        with factory.begin() as session:
            row = grpc_store.get_intake(session, intake_id)
            if row is not None and row.state in {"streaming", "committing"}:
                grpc_store.set_state(session, intake_id, "aborted")
            api_store.transition_device_intent_terminal(
                session,
                intake_id=intake_id,
                terminal_state="failed",
            )

    def _identity(self, context: Any) -> grpc_store.DeviceIdentity:
        try:
            return grpc_ca.resolve_peer_identity(self.config.engine, context)
        except PermissionError as exc:
            _abort(context, grpc.StatusCode.UNAUTHENTICATED, str(exc))

    def _owned_row(self, intake_id: str, context: Any) -> grpc_store.GrpcIntake:
        identity = self._identity(context)
        factory = make_session_factory(self.config.engine)
        with factory() as session:
            row = grpc_store.get_intake(session, intake_id)
            if row is None:
                _abort(context, grpc.StatusCode.NOT_FOUND, "unknown intake")
            if row.operator != identity.operator or row.device_id != identity.device_id:
                _abort(context, grpc.StatusCode.PERMISSION_DENIED, "intake owner mismatch")
            session.expunge(row)
            return row

    def _runtime_for(self, intake_id: str) -> _RuntimeState:
        with self._runtime_lock:
            return self._runtime.setdefault(intake_id, _RuntimeState())

    def _rollback_to_streaming(self, intake_id: str) -> bool:
        factory = make_session_factory(self.config.engine)
        with factory.begin() as session:
            matched = grpc_store.rollback_committing(session, intake_id)
        return matched  # noqa: RET504 -- report success only after transaction exit.

    def _live_status(self, row: grpc_store.GrpcIntake) -> str:
        return intake_status(row).status

    def _validate_start_request(self, request: Any, context: Any) -> None:
        if not request.idempotency_key:
            _abort(context, grpc.StatusCode.INVALID_ARGUMENT, "idempotency_key is required")
        if not request.artifactclass:
            _abort(context, grpc.StatusCode.INVALID_ARGUMENT, "artifactclass is required")
        if not request.source_plan_digest:
            _abort(context, grpc.StatusCode.INVALID_ARGUMENT, "source_plan_digest is required")
        if request.source_kind not in {"card", "drive", "upload", "handoff", "download", "other"}:
            _abort(context, grpc.StatusCode.INVALID_ARGUMENT, "invalid source_kind")
        if self.config.validate_artifactclass:
            try:
                factory = make_session_factory(self.config.engine)
                with factory() as session:
                    get_artifactclass_policy(session, request.artifactclass)
            except ArtifactClassPolicyError as exc:
                _abort(context, grpc.StatusCode.INVALID_ARGUMENT, str(exc))

    def _assert_resume_request(
        self,
        intake_id: str,
        identity: grpc_store.DeviceIdentity,
        request: Any,
        context: Any,
    ) -> None:
        if not intake_id:
            _abort(context, grpc.StatusCode.FAILED_PRECONDITION, "resume has no intake id")
        factory = make_session_factory(self.config.engine)
        with factory() as session:
            row = grpc_store.get_intake(session, intake_id)
            if row is None:
                _abort(context, grpc.StatusCode.FAILED_PRECONDITION, "resume intake is unknown")
            if row.operator != identity.operator or row.device_id != identity.device_id:
                _abort(context, grpc.StatusCode.PERMISSION_DENIED, "intake owner mismatch")
            if row.source_plan_digest != request.source_plan_digest:
                _abort(
                    context,
                    grpc.StatusCode.FAILED_PRECONDITION,
                    "source changed; start a new intake",
                )
            if (
                row.artifactclass != request.artifactclass
                or row.source_kind != request.source_kind
                or (row.source_ref or "") != request.source_ref
                or (row.label or "") != request.label
            ):
                _abort(context, grpc.StatusCode.FAILED_PRECONDITION, "idempotency key conflict")


def _validate_wire_relpath(raw: str, context: Any) -> str:
    if raw.startswith(f"{DATA_DIR_NAME}/"):
        _abort(context, grpc.StatusCode.INVALID_ARGUMENT, "relpath must not start with data/")
    pure = PurePosixPath(raw)
    if pure.is_absolute() or any(part in {"", ".", ".."} for part in pure.parts):
        _abort(context, grpc.StatusCode.INVALID_ARGUMENT, "unsafe relpath")
    canonical = canonicalize_manifest_path(raw)
    if raw != canonical:
        _abort(context, grpc.StatusCode.INVALID_ARGUMENT, "relpath is not canonical")
    return canonical


def _read_receipts(intake_dir: Path) -> dict[str, tuple[str, int]]:
    path = intake_dir / "receive-receipts.jsonl"
    records: dict[str, tuple[str, int]] = {}
    if not path.exists():
        return records
    data = path.read_bytes()
    text = data[: data.rfind(b"\n") + 1].decode("utf-8")
    for line in text.splitlines():
        if not line:
            continue
        payload = json.loads(line)
        relpath = canonicalize_manifest_path(str(payload["relpath"]))
        records[relpath] = (str(payload["server_sha256"]), int(payload["bytes"]))
    return records


def _clear_incoming(intake_dir: Path) -> None:
    incoming = intake_dir / ".incoming"
    if not incoming.exists():
        return
    for child in incoming.iterdir():
        if child.is_dir():
            shutil.rmtree(child)
        else:
            child.unlink(missing_ok=True)


def _append_receipt(intake_dir: Path, *, relpath: str, digest: str, size: int) -> None:
    """Publish a complete prefix before appending, preserving open readers' inodes."""

    path = intake_dir / "receive-receipts.jsonl"
    payload = {"relpath": relpath, "server_sha256": digest, "bytes": size}
    temp_path: Path | None = None
    try:
        with path.open("a+b") as ledger:
            size_bytes = ledger.tell()
            if size_bytes:
                ledger.seek(-1, os.SEEK_END)
                if ledger.read(1) != b"\n":
                    end = size_bytes
                    prefix_length = 0
                    while end:
                        start = max(0, end - 65536)
                        ledger.seek(start)
                        block = ledger.read(end - start)
                        newline = block.rfind(b"\n")
                        if newline >= 0:
                            prefix_length = start + newline + 1
                            break
                        end = start
                    with tempfile.NamedTemporaryFile(
                        dir=intake_dir,
                        prefix=".receive-receipts.jsonl.",
                        suffix=".tmp",
                        delete=False,
                    ) as repaired:
                        temp_path = Path(repaired.name)
                        ledger.seek(0)
                        remaining = prefix_length
                        while remaining:
                            block = ledger.read(min(65536, remaining))
                            if not block:
                                raise OSError(
                                    f"receipt ledger {path} read short during tail repair"
                                )
                            repaired.write(block)
                            remaining -= len(block)
                        repaired.flush()
                        os.fsync(repaired.fileno())
        # The ledger handle is closed here, so no descriptor of ours holds the old inode at replace.
        if temp_path is not None:
            os.replace(temp_path, path)
            directory_fd = os.open(intake_dir, os.O_RDONLY)
            try:
                os.fsync(directory_fd)
            finally:
                os.close(directory_fd)
    finally:
        if temp_path is not None:
            temp_path.unlink(missing_ok=True)
    with path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(payload, sort_keys=True, separators=(",", ":")) + "\n")
        handle.flush()
        os.fsync(handle.fileno())


def _reupload_relpaths(
    receipts: dict[str, tuple[str, int]],
    files: Iterable[Any],
) -> list[str]:
    missing: list[str] = []
    for item in files:
        relpath = canonicalize_manifest_path(str(item.relpath))
        landed = receipts.get(relpath)
        if landed is None:
            missing.append(relpath)
            continue
        digest, size = landed
        if digest != str(item.client_sha256).lower() or size != int(item.bytes):
            missing.append(relpath)
    return sorted(missing)


def _intake_dir(row: grpc_store.GrpcIntake) -> Path:
    return Path(row.landing_root) / row.intake_id


def _planned_bytes_total(request: Any) -> int | None:
    value = int(getattr(request, "planned_bytes_total", 0) or 0)
    return value if value > 0 else None


def _mint_intake_id(operator: str, now: dt.datetime, landing_root: Path) -> str:
    prefix = f"{now:%Y%m%d}-{slug_operator(operator)}"
    for _ in range(100):
        candidate = f"{prefix}-{uuid.uuid4().hex}"
        if not (landing_root / candidate).exists():
            return candidate
    raise RuntimeError("could not mint unique intake id")


def _write_json(path: Path, payload: dict[str, Any]) -> None:
    path.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    _fsync_dir(path.parent)


def _fsync_dir(path: Path) -> None:
    try:
        fd = os.open(path, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def _abort(context: Any, code: grpc.StatusCode, message: str) -> Any:
    context.abort(code, message)
    raise RuntimeError(message)

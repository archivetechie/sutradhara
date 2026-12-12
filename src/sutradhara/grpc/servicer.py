"""IntakeService implementation for streaming card/drive intake.

The servicer writes streamed payload units into a landing directory and seals a
standard receive BagIt bag at commit. Verification, catalog registration, and
terminal markers remain owned by ``sutra intake watch``.
"""

from __future__ import annotations

import datetime as dt
import errno
import hashlib
import itertools
import json
import logging
import os
import shutil
import stat
import tempfile
import threading
import time
import uuid
from collections.abc import Callable, Iterable
from contextvars import ContextVar
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath
from typing import Any

import grpc
from sqlalchemy import Engine, select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from sutradhara._proto import intake_pb2, intake_pb2_grpc
from sutradhara.api import store as api_store
from sutradhara.artifactclass_policy import ArtifactClassPolicyError, get_artifactclass_policy
from sutradhara.catalog.models import Intake
from sutradhara.catalog.session import make_session_factory
from sutradhara.grpc import assembly, readback
from sutradhara.grpc import ca as grpc_ca
from sutradhara.grpc import evidence as receive_evidence
from sutradhara.grpc import store as grpc_store
from sutradhara.grpc.incoming import (
    clear_incoming,
    new_temp_name,
    open_child_directory,
    open_incoming,
)
from sutradhara.grpc.progress import ReceiveProgressRegistry
from sutradhara.grpc.status import intake_status
from sutradhara.site_zone import site_zone
from sutradhara_receive import (
    CANONICALIZATION_VERSION,
    DATA_DIR_NAME,
    ReceiveError,
    canonicalize_manifest_path,
    safe_payload_path,
)
from sutradhara_receive.core import _check_receivable_names, _landing_entry_exists, mint_intake_id
from sutradhara_receive.member_name import unescape_member_name

LOG = logging.getLogger(__name__)
LEASE_LOST_DETAIL = "source lease lost during upload"


class ReceiveActivity:
    """Exclude the landing sweep while any upload for the same intake is active.

    Only admission and release take the lock. Neither SQL nor file I/O needs it.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._uploads: dict[str, int] = {}
        self._sweeping: set[str] = set()

    def try_start_upload(self, intake_id: str) -> bool:
        with self._lock:
            if intake_id in self._sweeping:
                return False
            self._uploads[intake_id] = self._uploads.get(intake_id, 0) + 1
            return True

    def finish_upload(self, intake_id: str) -> None:
        with self._lock:
            self._uploads[intake_id] -= 1
            if not self._uploads[intake_id]:
                del self._uploads[intake_id]

    def try_start_sweep(self, intake_id: str) -> bool:
        with self._lock:
            if intake_id in self._uploads or intake_id in self._sweeping:
                return False
            self._sweeping.add(intake_id)
            return True

    def finish_sweep(self, intake_id: str) -> None:
        with self._lock:
            self._sweeping.remove(intake_id)


@dataclass(frozen=True)
class GrpcIntakeConfig:
    """Runtime dependencies for the IntakeService."""

    engine: Engine
    landing_root: Path
    validate_artifactclass: bool = True
    progress_registry: ReceiveProgressRegistry | None = None
    lease_renewal_floor: dt.timedelta = api_store.DEFAULT_HEARTBEAT_INTERVAL
    # Read-back verification: both unset means none. The root is a second, read-only,
    # uncached mount of the landing root; the events file takes one line per difference.
    readback_root: Path | None = None
    readback_events: Path | None = None
    readback_mount_check: Callable[[int, int], None] = readback.check_mount
    activity: ReceiveActivity = field(default_factory=ReceiveActivity, kw_only=True)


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


@dataclass(eq=False)
class _CommitAttempt:
    """One call's ownership token and pending abort, independent of later retries."""

    row: grpc_store.GrpcIntake
    abort_requested: bool = False
    abort_completed: bool = False


class IntakeServicer(intake_pb2_grpc.IntakeServiceServicer):
    """gRPC servicer for streaming intake."""

    def __init__(self, config: GrpcIntakeConfig) -> None:
        self.config = config
        self.server_session = uuid.uuid4().hex
        self.progress_registry = config.progress_registry or ReceiveProgressRegistry()
        self._runtime: dict[str, _RuntimeState] = {}
        self._runtime_lock = threading.Lock()
        # Production runs one servicer; commits in another instance are not visible here.
        self._commits: dict[str, _CommitAttempt] = {}
        self._commits_lock = threading.Lock()
        # Bind rollback to its caller without changing the existing one-argument hook.
        # Only _commits, registered after the SQL move, establishes a live commit.
        self._current_commit: ContextVar[_CommitAttempt | None] = ContextVar(
            "intake_commit_attempt", default=None
        )

    def StartIntake(self, request: Any, context: Any) -> Any:
        identity = self._identity(context)
        self._validate_start_request(request, context)
        now = dt.datetime.now(dt.UTC)
        try:
            intake_id = _mint_intake_id(
                identity.operator, now, self.config.landing_root, self.config.engine
            )
        except ValueError as exc:
            # A bad site zone setting: refuse before anything is written.
            _abort(context, grpc.StatusCode.FAILED_PRECONDITION, str(exc))
        intake_dir = self.config.landing_root / intake_id
        made_intake_dir = False
        row_committed = False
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
                    made_intake_dir = True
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
                        created_at=now,
                    )
            if decision.state == "claimed":
                row_committed = True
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
        # Keep committed starts for retry or cleanup by reconciliation and the landing sweep.
        except Exception:
            if made_intake_dir and not row_committed and intake_dir.exists():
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
        intake_id = first.intake_id
        runtime = self._runtime_for(intake_id)
        registered = False
        try:
            with runtime.lock:
                row = self._owned_row(intake_id, context)
                if row.state != "streaming":
                    _abort(context, grpc.StatusCode.FAILED_PRECONDITION, "intake is not streaming")
                registered = self.config.activity.try_start_upload(intake_id)
                if not registered:
                    _abort(
                        context, grpc.StatusCode.UNAVAILABLE, "receive is being cleaned up; retry"
                    )
                # Judge decoded bytes before creating a temporary or consuming more chunks.
                display = tuple(relpath.split("/"))
                try:
                    _check_receivable_names(
                        [(tuple(unescape_member_name(part) for part in display), display, True)]
                    )
                except ReceiveError as exc:
                    self._abort_intake(row.intake_id, context, refusal_detail=str(exc))
                    _abort(context, grpc.StatusCode.INVALID_ARGUMENT, str(exc))
                runtime.in_flight += 1
            try:
                return self._receive_file(row, relpath, first, iterator, runtime, context)
            finally:
                with runtime.lock:
                    runtime.in_flight = max(0, runtime.in_flight - 1)
        finally:
            if registered:
                self.config.activity.finish_upload(intake_id)

    def ListIntakeFiles(self, request: Any, context: Any) -> Any:
        row = self._owned_row(request.intake_id, context)
        runtime = self._runtime_for(row.intake_id)
        with runtime.lock:
            if row.state == "streaming" and runtime.in_flight == 0:
                _clear_incoming(_intake_dir(row))
        records = _read_receipts(
            _intake_dir(row), require_readback=self.config.readback_root is not None
        )
        return intake_pb2.ListIntakeFilesResponse(
            files=[
                intake_pb2.FileRecord(relpath=relpath, server_sha256=digest, bytes=size)
                for relpath, (digest, size) in sorted(records.items())
            ]
        )

    def CommitIntake(self, request: Any, context: Any) -> Any:
        row = self._owned_row(request.intake_id, context)
        attempt = _CommitAttempt(row)
        binding = self._current_commit.set(attempt)
        try:
            return self._commit_intake(request, context, row, attempt)
        finally:
            with self._commits_lock:
                if self._commits.get(row.intake_id) is attempt:
                    del self._commits[row.intake_id]
            self._current_commit.reset(binding)

    def _commit_intake(
        self, request: Any, context: Any, row: grpc_store.GrpcIntake, attempt: _CommitAttempt
    ) -> Any:
        """Run the commit with final cleanup owned by this call's identity token."""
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
        seen_relpaths: set[str] = set()
        for item in request.files:
            relpath = canonicalize_manifest_path(str(item.relpath))
            if relpath in seen_relpaths:
                detail = f"duplicate relpath: {relpath}"
                self._record_commit_refusal(row.intake_id, detail)
                _abort(context, grpc.StatusCode.INVALID_ARGUMENT, detail)
            seen_relpaths.add(relpath)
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
                # Lock order: runtime lock, SQLite write transaction, then registry lock.
                with self._commits_lock:
                    self._commits[row.intake_id] = attempt

        rollback_attempted = False
        try:
            missing = _reupload_relpaths(
                _read_receipts(
                    _intake_dir(row), require_readback=self.config.readback_root is not None
                ),
                request.files,
            )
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
                if attempt.abort_completed:
                    _abort(context, grpc.StatusCode.FAILED_PRECONDITION, "intake is aborted")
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
                self._record_commit_refusal(row.intake_id, str(exc))
                _abort(context, grpc.StatusCode.FAILED_PRECONDITION, str(exc))

            # Measured once, here: the files of this commit, and how many of them have a
            # receipt with read-back evidence. Both become durable with the commit itself.
            committed_relpaths = {
                canonicalize_manifest_path(str(item.relpath)) for item in request.files
            }
            receipts = _parse_receipts(_intake_dir(row))
            readback_file_count = sum(
                1
                for relpath in committed_relpaths
                if relpath in receipts and receipts[relpath][2] == receipts[relpath][0]
            )
            factory = make_session_factory(self.config.engine)
            try:
                with factory.begin() as session:
                    grpc_store.set_committed_digest(session, row.intake_id, request.manifest_digest)
                    grpc_store.set_readback_counts(
                        session,
                        row.intake_id,
                        committed_file_count=len(committed_relpaths),
                        readback_file_count=readback_file_count,
                    )
                    grpc_store.set_commit_session(session, row.intake_id, self.server_session)
            except grpc_store.IntakeNotCommittingError:
                _abort(context, grpc.StatusCode.FAILED_PRECONDITION, "intake is not committing")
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
        return self._abort_intake(request.intake_id, context)

    def _abort_intake(
        self, intake_id: str, context: Any, *, refusal_detail: str | None = None
    ) -> Any:
        """Remove only a folder whose abort move this call committed."""
        row = self._owned_row(intake_id, context)
        if row.state == "committed":
            _abort(
                context, grpc.StatusCode.FAILED_PRECONDITION, "committed intake cannot be aborted"
            )
        if refusal_detail is None:
            moved = self._write_abort(row, context)
        else:
            try:
                moved = self._write_abort(row, context, refusal_detail=refusal_detail)
            except SQLAlchemyError:
                LOG.warning(
                    "receive refusal ledger write failed: intake_id=%s code=name_not_receivable",
                    row.intake_id,
                )
                moved = self._write_abort(row, context)
        if moved:
            intake_dir = _intake_dir(row)
            if intake_dir.exists():
                shutil.rmtree(intake_dir)
        self.progress_registry.discard(row.intake_id)
        return intake_pb2.AbortIntakeResponse(intake_id=row.intake_id, status="aborted")

    def _try_abort(self, session: Session, intake_id: str) -> str:
        """Claim an abort or report the state that prevented it in this transaction."""
        if grpc_store.compare_and_set_state(
            session, intake_id, expect="streaming", update="aborted"
        ):
            return "moved"
        query = select(grpc_store.GrpcIntake.state).where(
            grpc_store.GrpcIntake.intake_id == intake_id
        )
        state = session.scalar(query)
        if state == "committing":
            # The SQL write precedes this lock, just as it does for commit registration.
            with self._commits_lock:
                attempt = self._commits.get(intake_id)
                if attempt is not None:
                    attempt.abort_requested = True
                    return "committing"
            if grpc_store.compare_and_set_state(
                session, intake_id, expect="committing", update="aborted"
            ):
                return "moved"
            state = session.scalar(query)
        if state is None:
            return "missing"
        return state if state in {"aborted", "committing", "committed"} else "other"

    def _write_abort(
        self, row: grpc_store.GrpcIntake, context: Any, *, refusal_detail: str | None = None
    ) -> bool:
        """Commit the conditional abort and report whether this call owns folder removal."""
        factory = make_session_factory(self.config.engine)
        with factory.begin() as session:
            outcome = self._try_abort(session, row.intake_id)
            if outcome == "moved":
                api_store.transition_device_intent_terminal(
                    session, intake_id=row.intake_id, terminal_state="aborted"
                )
            elif outcome == "committing":
                _abort(context, grpc.StatusCode.FAILED_PRECONDITION, "commit in progress")
            elif outcome == "committed":
                _abort(
                    context,
                    grpc.StatusCode.FAILED_PRECONDITION,
                    "committed intake cannot be aborted",
                )
            elif outcome != "aborted":
                _abort(context, grpc.StatusCode.FAILED_PRECONDITION, "intake is not streaming")
            if refusal_detail is not None:
                session.add(
                    grpc_store.GrpcIntakeRefusal(
                        intake_id=row.intake_id,
                        code="name_not_receivable",
                        detail=refusal_detail,
                    )
                )
        return outcome == "moved"  # Report ownership only after the transaction commits.

    def _record_commit_refusal(self, intake_id: str, detail: str) -> None:
        """Attempt the ledger transaction without replacing the commit's RPC refusal."""
        factory = make_session_factory(self.config.engine)
        try:
            with factory.begin() as session:
                session.add(
                    grpc_store.GrpcIntakeRefusal(
                        intake_id=intake_id, code="commit_refused", detail=detail
                    )
                )
        except SQLAlchemyError:
            LOG.warning(
                "receive refusal ledger write failed: intake_id=%s code=commit_refused", intake_id
            )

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
        readback_root = self.config.readback_root
        if readback_root is not None:
            self._check_readback_mount(readback_root / row.intake_id, intake_dir, context)
        incoming = intake_dir / ".incoming"
        incoming.mkdir(exist_ok=True)
        temp_path = incoming / new_temp_name()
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
        verifier: readback.Verifier | None = None
        written: os.stat_result | None = None
        named: os.stat_result | None = None
        try:
            with temp_path.open("xb") as handle:
                if readback_root is not None:
                    verifier = readback.Verifier(
                        path=readback_root / row.intake_id / ".incoming" / temp_path.name,
                        written_dev=os.fstat(handle.fileno()).st_dev,
                        mount_check=self.config.readback_mount_check,
                        events_path=self.config.readback_events,
                        intake_id=row.intake_id,
                        relpath=relpath,
                        is_active=context.is_active,
                        in_flight=runtime,
                    )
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
                        crossed: list[tuple[int, Any]] = []
                        if verifier is None:
                            digest.update(chunk.data)
                            handle.write(chunk.data)
                        elif verifier.failed():
                            # A difference or a read-back fault never ends the upload: the rest
                            # is taken with every check above, and nothing more is written.
                            digest.update(chunk.data)
                        else:
                            crossed = verifier.hash_chunk(digest, received, chunk.data)
                            handle.write(chunk.data)
                        received += len(chunk.data)
                        self.progress_registry.update_file(
                            row.intake_id,
                            relpath=relpath,
                            bytes_received=received,
                            bytes_total=total,
                        )
                        if verifier is not None and crossed:
                            # Flush precedes read: a boundary is handed over only once durable.
                            handle.flush()
                            os.fsync(handle.fileno())
                            for boundary, prefix_digest in crossed:
                                verifier.hand_over(boundary, prefix_digest)
                    if chunk.is_last:
                        last_seen = True
                        break
                if not last_seen:
                    _abort(context, grpc.StatusCode.INVALID_ARGUMENT, "stream ended before is_last")
                if verifier is None or not verifier.failed():
                    handle.flush()
                    os.fsync(handle.fileno())
                else:
                    # The reader is stopped and joined before the writing handle closes.
                    verifier.stop()
                server_sha = digest.hexdigest()
                if verifier is not None:
                    agreed = not verifier.failed() and verifier.finish(received, server_sha)
                    reader_ended = verifier.stop()
                    if agreed and reader_ended:
                        written = os.fstat(handle.fileno())
            if verifier is not None and not (agreed and reader_ended):
                # Not receipted: the commit asks for the file again. A reader that could
                # not be joined still holds the file, which then stays where it is.
                if reader_ended:
                    temp_path.unlink(missing_ok=True)
                self.progress_registry.complete_file(row.intake_id, relpath=relpath)
                return intake_pb2.FileReceipt(
                    relpath=relpath,
                    server_sha256=server_sha,
                    received_bytes=received,
                )
            destination.parent.mkdir(parents=True, exist_ok=True)
            temp_path.replace(destination)
            _fsync_dir(destination.parent)
            if written is not None:
                named = os.lstat(destination)
                if not (
                    stat.S_ISREG(named.st_mode)
                    and (named.st_dev, named.st_ino) == (written.st_dev, written.st_ino)
                    and named.st_size == received
                ):
                    LOG.error(
                        "receive read-back identity changed: intake_id=%s relpath=%s",
                        row.intake_id,
                        relpath,
                    )
                    self.progress_registry.complete_file(row.intake_id, relpath=relpath)
                    return intake_pb2.FileReceipt(
                        relpath=relpath,
                        server_sha256=server_sha,
                        received_bytes=received,
                    )
            self.progress_registry.update_file(
                row.intake_id,
                relpath=relpath,
                bytes_received=received,
                bytes_total=max(total, received),
            )
            with runtime.ledger_lock:
                _append_receipt(
                    intake_dir,
                    relpath=relpath,
                    digest=server_sha,
                    size=received,
                    readback_sha256=None if verifier is None else verifier.readback_sha256,
                    ino=None if named is None else named.st_ino,
                    mtime_ns=None if named is None else named.st_mtime_ns,
                    server_session=None if named is None else self.server_session,
                )
            self.progress_registry.complete_file(row.intake_id, relpath=relpath)
            return intake_pb2.FileReceipt(
                relpath=relpath,
                server_sha256=server_sha,
                received_bytes=received,
            )
        except Exception:
            if verifier is None or verifier.stop():
                temp_path.unlink(missing_ok=True)
            raise
        except BaseException:
            # Whatever ends the call, the reader is stopped and joined before it does.
            if verifier is not None:
                verifier.stop()
            raise

    def _check_readback_mount(self, readback_dir: Path, intake_dir: Path, context: Any) -> None:
        """Refuse a file before its first byte unless the read-back mount is usable now.

        The check is made afresh for every file; no verdict is remembered.
        """

        written_dev = os.stat(intake_dir).st_dev
        reason: str | None = None
        try:
            fd = os.open(readback_dir, os.O_RDONLY | os.O_DIRECTORY)
            try:
                self.config.readback_mount_check(fd, written_dev)
            finally:
                os.close(fd)
        except readback.ReadbackMountError as exc:
            reason = exc.reason
        except OSError as exc:
            reason = f"open-failed: {exc.strerror or exc}"
        if reason is not None:
            _abort(
                context,
                grpc.StatusCode.FAILED_PRECONDITION,
                f"read-back mount unusable: {reason}",
            )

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
            outcome = self._try_abort(session, intake_id)
            if outcome in {"moved", "aborted", "missing"}:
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
        """Release the commit and honour its pending abort in the same write transaction."""
        attempt = self._current_commit.get()
        aborted = False
        factory = make_session_factory(self.config.engine)
        with factory.begin() as session:
            matched = grpc_store.rollback_committing(session, intake_id)
            if matched and attempt is not None and attempt.row.intake_id == intake_id:
                with self._commits_lock:
                    requested = attempt.abort_requested
                    attempt.abort_requested = False
                if requested:
                    aborted = grpc_store.compare_and_set_state(
                        session, intake_id, expect="streaming", update="aborted"
                    )
                    if aborted:
                        api_store.transition_device_intent_terminal(
                            session, intake_id=intake_id, terminal_state="aborted"
                        )
        if aborted and attempt is not None:
            attempt.abort_completed = True
            intake_dir = _intake_dir(attempt.row)
            if intake_dir.exists():
                shutil.rmtree(intake_dir)
            self.progress_registry.discard(intake_id)
        return matched  # Report success only after transaction exit.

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


def _parse_receipts(intake_dir: Path) -> dict[str, tuple[str, int, str | None]]:
    """Read the ledger, cut at its last newline: each relpath's latest line.

    The values are the arrival hash, the byte count and the read-back hash, None on
    a line that carries no read-back evidence.
    """

    latest, _ = receive_evidence.read_ledger(intake_dir)
    return {
        relpath: (
            str(payload["server_sha256"]),
            int(payload["bytes"]),
            None if payload.get("readback_sha256") is None else str(payload["readback_sha256"]),
        )
        for relpath, payload in latest.items()
    }


def _read_receipts(
    intake_dir: Path, *, require_readback: bool = False
) -> dict[str, tuple[str, int]]:
    """Return the landed files of the ledger.

    With ``require_readback`` a file whose latest line lacks a read-back hash equal
    to its arrival hash is left out: a receipt without evidence is not landed.
    """

    records: dict[str, tuple[str, int]] = {}
    for relpath, (digest, size, evidence) in _parse_receipts(intake_dir).items():
        if require_readback and evidence != digest:
            continue
        records[relpath] = (digest, size)
    return records


def _clear_incoming(intake_dir: Path) -> None:
    incoming = intake_dir / ".incoming"
    try:
        landing_fd = os.open(intake_dir.parent, os.O_PATH | os.O_DIRECTORY)
    except (FileNotFoundError, NotADirectoryError):
        return
    try:
        try:
            intake_fd = open_child_directory(landing_fd, intake_dir.name, intake_dir)
        except OSError as exc:
            if exc.errno in {errno.ENOENT, errno.ENOTDIR, errno.ELOOP}:
                return
            raise
        try:
            try:
                incoming_fd = open_incoming(intake_fd, incoming)
            except (FileNotFoundError, NotADirectoryError):
                return
            try:
                clear_incoming(incoming_fd, incoming)
            finally:
                os.close(incoming_fd)
        finally:
            os.close(intake_fd)
    finally:
        os.close(landing_fd)


def _append_receipt(
    intake_dir: Path,
    *,
    relpath: str,
    digest: str,
    size: int,
    readback_sha256: str | None = None,
    ino: int | None = None,
    mtime_ns: int | None = None,
    server_session: str | None = None,
) -> None:
    """Publish a complete prefix before appending, preserving open readers' inodes."""

    path = intake_dir / "receive-receipts.jsonl"
    payload: dict[str, str | int] = {"relpath": relpath, "server_sha256": digest, "bytes": size}
    if readback_sha256 is not None:
        payload["readback_sha256"] = readback_sha256
    if ino is not None:
        payload["ino"] = ino
    if mtime_ns is not None:
        payload["mtime_ns"] = mtime_ns
    if server_session is not None:
        payload["server_session"] = server_session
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


def _mint_intake_id(operator: str, now: dt.datetime, landing_root: Path, engine: Engine) -> str:
    """Mint a delivery id in site time that neither the landing folder nor the catalogue holds.

    Every path that runs with a catalogue mints here. A bad site zone setting is
    `site_zone()`'s `ValueError`, raised before anything is read or written.
    """
    zone = site_zone()
    with Session(engine) as session:

        def taken(candidate: str) -> bool:
            if _landing_entry_exists(landing_root, candidate):
                return True
            for table in (Intake, grpc_store.GrpcIntake):
                held = session.scalar(select(table.intake_id).where(table.intake_id == candidate))
                if held is not None:
                    return True
            return False

        try:
            return mint_intake_id(operator, now, zone, taken)
        except ReceiveError as exc:
            raise RuntimeError("could not mint unique intake id") from exc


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

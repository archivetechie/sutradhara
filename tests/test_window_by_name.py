"""U1-WT: a settling window rebuilds a plaintext REM batch for a by-name repair.

The real builder, ledger, worker and Remanence adapter run against local gRPC
servicers. Only the bay probe is replaced: these fakes serve no library.
"""

from __future__ import annotations

import hashlib
import tempfile
from concurrent import futures
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from uuid import UUID

import grpc
import pytest
from sqlalchemy import select

from sutradhara._proto import layer5_pb2 as pb
from sutradhara._proto import layer5_pb2_grpc as rpc
from sutradhara.archive_fanout import RemArchiveBuilder
from sutradhara.backend.remanence import RemanenceBackend
from sutradhara.catalog.models import Backend, Pool
from sutradhara.catalog.session import session_scope
from sutradhara.catalog.types import BackendKind
from sutradhara.sealing.port import Representation
from tests.test_archive_window import _enqueue, _install_class, _Night, _source
from tests.test_archive_window import engine as engine
from tests.test_media_settle import OPERATION, RAW_REFUSAL
from tests.test_single_wrap import _Catalog, _Read, _Store, _Write

REFUSAL_DETAIL = RAW_REFUSAL.split("FAILED_PRECONDITION: ", 1)[1]


@dataclass
class _Append:
    """Wire messages and the source's properties at receipt of the start."""

    messages: list[pb.AppendObjectMessage] = field(default_factory=list)
    path: Path | None = None
    regular: bool = False
    size: int | None = None
    digest: bytes | None = None

    def receive(self, message):
        self.messages.append(message)
        if message.HasField("canonical_local_start"):
            self.path = Path(message.canonical_local_start.local_source_path)
            self.regular = self.path.is_file()
            if self.regular:
                self.size = self.path.stat().st_size
                self.digest = hashlib.sha256(self.path.read_bytes()).digest()


class _WindowStore(_Store):
    """Keep observations across the refused flush and its subsequent repair."""

    def __init__(self, phase, work_root):
        super().__init__()
        self.phase = phase
        self.work_root = work_root
        self.refused = False
        self.open_folders = []
        self.attempts = []
        self.abort_sessions = []
        self.watches = []
        self.first_folder_exists_at_watch = []


class _SettlingWrite(_Write):
    """Refuse once at open or at the append's first message, before storage."""

    def OpenWriteSession(self, request, context):
        self.s.open_folders.append(tuple(self.s.work_root.iterdir()))
        if self.s.phase == "open" and not self.s.refused:
            self.s.refused = True
            context.abort(grpc.StatusCode.FAILED_PRECONDITION, REFUSAL_DETAIL)
        return super().OpenWriteSession(request, context)

    def AppendObject(self, request_iterator, context):
        attempt = _Append()
        self.s.attempts.append(attempt)
        first = next(request_iterator)
        attempt.receive(first)
        self.s.local_path = attempt.path
        if self.s.phase == "append" and not self.s.refused:
            self.s.refused = True
            self.s.appends += 1
            # Decide the refusal on the first message. Drain only to observe
            # the sent finish deterministically, without accepting any object.
            context.set_code(grpc.StatusCode.FAILED_PRECONDITION)
            context.set_details(REFUSAL_DETAIL)
            for message in request_iterator:
                attempt.receive(message)
            context.abort(grpc.StatusCode.FAILED_PRECONDITION, REFUSAL_DETAIL)

        def observed():
            yield first
            for message in request_iterator:
                attempt.receive(message)
                yield message

        # The imported writer's messages describe one successful object; keep
        # all attempts separately so its first-message identity stays correct.
        self.s.messages = []
        return super().AppendObject(observed(), context)

    def AbortWriteSession(self, request, context):
        self.s.abort_sessions.append(bytes(request.session_id))
        return super().AbortWriteSession(request, context)


class _ReadyDaemon(rpc.DaemonServicer):
    """Observe cleanup before returning the named readiness operation's states."""

    def __init__(self, store):
        self.s = store

    def WatchOperation(self, request, context):
        self.s.watches.append((str(UUID(bytes=request.operation_id)), "ready"))
        (first_folder,) = self.s.open_folders[0]
        self.s.first_folder_exists_at_watch.append(first_folder.exists())
        for state in (pb.OPERATION_STATE_RUNNING, pb.OPERATION_STATE_SUCCEEDED):
            yield pb.OperationStatus(
                operation_id=UUID(OPERATION).bytes,
                operation_kind="media_readiness_wait",
                state=state,
            )


@contextmanager
def _serve(store):
    """Add the readiness service beside the single-wrap fake's three services."""
    with futures.ThreadPoolExecutor(max_workers=4) as executor:
        server = grpc.server(executor)
        rpc.add_WriteSessionServiceServicer_to_server(_SettlingWrite(store), server)
        rpc.add_CatalogServicer_to_server(_Catalog(store), server)
        rpc.add_ReadSessionServiceServicer_to_server(_Read(store), server)
        rpc.add_DaemonServicer_to_server(_ReadyDaemon(store), server)
        with tempfile.TemporaryDirectory(prefix="uwt-rpc-") as raw:
            endpoint = f"unix:{raw}/rpc.sock"
            assert server.add_insecure_port(endpoint) == 1
            server.start()
            try:
                yield RemanenceBackend.from_grpc("rem", endpoint=endpoint)
            finally:
                server.stop(None).wait()


@pytest.mark.parametrize("phase", ["open", "append"])
def test_settling_window_rebuilds_by_name(engine, tmp_path, monkeypatch, phase):
    """One ready watch releases one rebuild; every append names its own live file."""
    work_root = tmp_path / "bundle-work"
    work_root.mkdir()
    monkeypatch.setenv("SUTRA_BUNDLE_WORK_DIR", str(work_root))
    with session_scope(engine) as session:
        _install_class(session, "window-rem", pools=("window-rem-pool",))
        pool = session.scalars(select(Pool)).one()
        pool.representation = Representation.REM_OBJECT_V1.value
        session.get(Backend, pool.backend_id).kind = BackendKind.REM_TAPE
        session.flush()
        for name in ("a", "b"):
            bundle = _enqueue(
                session,
                artifactclass="window-rem",
                source=_source(tmp_path, name),
                member_path=name,
            )
        batch = bundle.id

    store = _WindowStore(phase, work_root)
    with _serve(store) as backend:
        monkeypatch.setattr(backend, "bay_state", lambda library_serial, bay: "idle")
        night = _Night(engine, tmp_path, monkeypatch, backend=backend)
        night.builder = RemArchiveBuilder
        result = night.run(seconds=900)

    assert store.refused, str(result.line)
    assert store.watches == [(OPERATION, "ready")], str(result.line)
    assert len([job for job in night.jobs() if job.kind == "bundle-repair"]) == 1
    assert result.line["repaired"] == [batch]
    assert result.line["failed"] == []
    assert len(store.open_folders) == 2
    assert store.first_folder_exists_at_watch == [False]
    assert all(len(folders) == 1 for folders in store.open_folders)
    first_folder, repair_folder = (folders[0] for folders in store.open_folders)
    assert first_folder.parent == repair_folder.parent == work_root
    assert first_folder != repair_folder

    assert len(store.attempts) == (2 if phase == "append" else 1)
    assert store.appends == len(store.attempts)
    for attempt in store.attempts:
        assert [m.WhichOneof("payload") for m in attempt.messages] == [
            "canonical_local_start",
            "finish",
        ]
        start = attempt.messages[0].canonical_local_start
        assert attempt.regular
        assert attempt.path.is_absolute()
        assert work_root in attempt.path.parents
        assert start.declared_size_bytes == attempt.size
        assert start.expected_plaintext_digest.algorithm == "sha256"
        assert start.expected_plaintext_digest.value == attempt.digest
        finish = attempt.messages[1].finish
        assert finish.session_id == start.session_id
        assert finish.expected_content_sha256 == attempt.digest

    repair = store.attempts[-1]
    assert repair_folder in repair.path.parents
    assert store.record is not None
    assert store.pending is None
    assert (
        repair.messages[0].canonical_local_start.expected_object_id
        == UUID(store.inspected["object_id"]).bytes
    )
    assert (
        repair.messages[0].canonical_local_start.expected_caller_object_id
        == store.inspected["caller_object_id"]
    )
    assert store.record.content_sha256 == repair.digest
    assert night.verified(batch)
    assert list(work_root.iterdir()) == []
    if phase == "append":
        first = store.attempts[0]
        assert first_folder in first.path.parents
        assert repair.path != first.path
        assert store.aborts == 1
        assert store.abort_sessions == [first.messages[0].canonical_local_start.session_id]
        assert store.source_exists_on_abort == [True]
    else:
        assert store.aborts == 0
        assert store.abort_sessions == []
        assert store.source_exists_on_abort == []

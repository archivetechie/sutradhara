"""SW-S1: real REM builds through canonical write and repair ledger funnels."""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import subprocess
import tempfile
from concurrent import futures
from contextlib import contextmanager
from pathlib import Path
from uuid import UUID, uuid4

import grpc
import pytest
from sqlalchemy import select

from sutradhara._proto import layer5_pb2 as pb
from sutradhara._proto import layer5_pb2_grpc as rpc
from sutradhara.archive_fanout import RemArchiveBuilder, flush_bundle
from sutradhara.archive_sweeper import sweep_bundles
from sutradhara.archive_window import classify_failure
from sutradhara.backend.remanence import RemanenceBackend
from sutradhara.bundle_copy_ledger import attempt_outcome
from sutradhara.catalog.models import Backend, Bundle, BundleCopyWriteAttempt, Copy
from sutradhara.catalog.session import create_all, make_engine, session_scope
from sutradhara.catalog.types import CopyHealth
from sutradhara.rem_archive_cli import resolve_rem_bin
from tests.test_archive_flush_map import _two_member_bundle
from tests.test_bundle_sweeper import _rba_repair
from tests.test_remanence_adapter import _checkpoint_response, _write_session_response, _written_ack


@pytest.fixture
def engine(tmp_path):
    """Use a real SQLite file for the repair worker's transaction boundary."""
    engine = make_engine(f"sqlite:///{tmp_path / 'catalog.db'}")
    create_all(engine)
    yield engine
    engine.dispose()


class _Store:
    """Daemon-shaped state: canonical logical size is the member sum."""

    def __init__(self, *, refusal=None, midstream=False, checkpoint_lost=False):
        self.refusal = refusal
        self.midstream = midstream
        self.checkpoint_lost = checkpoint_lost
        self.tape = uuid4().bytes
        self.write_session = b"sw-write"
        self.pool = ""
        self.messages = []
        self.data = b""
        self.record = None
        self.pending = None
        self.appends = 0
        self.aborts = 0
        self.lookups = []
        self.inspected = None


class _Write(rpc.WriteSessionServiceServicer):
    """Receive wire messages and return WRITTEN then committed records."""

    def __init__(self, store):
        self.s = store

    def OpenWriteSession(self, request, context):
        self.s.pool = request.pool_target.pool_id
        return pb.WriteSession(session_id=self.s.write_session, tape_uuid=self.s.tape)

    def AppendObject(self, request_iterator, context):
        s = self.s
        s.appends += 1
        data = bytearray()
        for message in request_iterator:
            s.messages.append(message)
            if s.refusal and not s.midstream:
                context.abort(grpc.StatusCode.RESOURCE_EXHAUSTED, s.refusal)
            if message.HasField("chunk"):
                data.extend(message.chunk.data)
                if s.refusal:
                    context.abort(grpc.StatusCode.RESOURCE_EXHAUSTED, s.refusal)
        s.data = bytes(data)
        with tempfile.TemporaryDirectory(prefix="sw-inspect-") as raw:
            path = Path(raw) / "received.rem-object"
            path.write_bytes(s.data)
            s.inspected = json.loads(
                subprocess.check_output(
                    [resolve_rem_bin(), "archive", "inspect", "--object", str(path)], text=True
                )
            )
        first = s.messages[0]
        if first.HasField("canonical_start"):
            start = first.canonical_start
            object_id = start.expected_object_id
            caller = start.expected_caller_object_id
            logical_size = sum(f["size_bytes"] for f in s.inspected["files"])
        else:
            object_id, caller, logical_size = (
                uuid4().bytes,
                first.start.caller_object_id,
                len(s.data),
            )
        s.record = pb.ObjectRecord(
            object_id=object_id,
            caller_object_id=caller,
            content_sha256=hashlib.sha256(s.data).digest(),
            logical_size_bytes=logical_size,
            body_format="rem-object-v1",
            copies=[
                pb.ObjectCopy(
                    tape_uuid=s.tape,
                    tape_file_number=1,
                    first_body_lba=1,
                    health=pb.ObjectCopy.OBJECT_COPY_HEALTH_OK,
                    pool_id=s.pool,
                )
            ],
            append_commit_info=pb.AppendCommitInfo(
                append_mode=pb.APPEND_MODE_FRESH,
                tape_uuid=s.tape,
                tape_file_number=1,
                first_body_lba=1,
                durability=pb.APPEND_DURABILITY_CHECKPOINTED,
            ),
        )
        s.pending = s.record
        return _written_ack(caller, object_id=object_id)

    def CheckpointSession(self, request, context):
        s = self.s
        if s.checkpoint_lost:
            context.abort(grpc.StatusCode.ABORTED, "checkpoint reply lost after commit")
        committed = [] if s.pending is None else [s.pending]
        s.pending = None
        return _checkpoint_response(s.write_session, s.tape, committed)

    def CloseWriteSession(self, request, context):
        s = self.s
        committed = [] if s.pending is None else [s.pending]
        s.pending = None
        return _write_session_response(s.write_session, s.tape, committed)

    def AbortWriteSession(self, request, context):
        self.s.aborts += 1
        return pb.WriteSession(session_id=self.s.write_session, tape_uuid=self.s.tape)


class _Catalog(rpc.CatalogServicer):
    """Look up commits by caller filename, including a lost checkpoint reply."""

    def __init__(self, store):
        self.s = store

    def GetObject(self, request, context):
        self.s.lookups.append((request.pool_id, request.caller_object_id))
        record = self.s.record
        if record is None or request.caller_object_id != record.caller_object_id:
            context.abort(grpc.StatusCode.NOT_FOUND, "object absent")
        return record


class _Read(rpc.ReadSessionServiceServicer):
    """Serve stored bytes verbatim as the contract's empty-file read."""

    def __init__(self, store):
        self.s = store

    def OpenReadSession(self, request, context):
        return pb.ReadSession(session_id=b"sw-read", tape_uuid=self.s.tape)

    def ReadObjectRange(self, request, context):
        data = self.s.data
        if request.start_byte or request.end_byte:
            data = data[request.start_byte : request.end_byte]
        yield pb.BytesChunk(data=data, is_last=True)

    def CloseReadSession(self, request, context):
        return pb.ReadSession(session_id=b"sw-read", tape_uuid=self.s.tape)


@contextmanager
def _serve(store):
    """Run three services on one local socket, with bounded lifetime."""
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=3))
    rpc.add_WriteSessionServiceServicer_to_server(_Write(store), server)
    rpc.add_CatalogServicer_to_server(_Catalog(store), server)
    rpc.add_ReadSessionServiceServicer_to_server(_Read(store), server)
    with tempfile.TemporaryDirectory(prefix="sw-rpc-") as raw:
        endpoint = f"unix:{raw}/rpc.sock"
        assert server.add_insecure_port(endpoint) == 1
        server.start()
        try:
            yield RemanenceBackend.from_grpc("rem", endpoint=endpoint)
        finally:
            server.stop(None).wait()


def _flush(engine, bundle_id, backend):
    """Drive the real build, ledger and read-back with one pool backend."""
    with session_scope(engine) as session:
        backends = {identifier: backend for identifier in session.scalars(select(Backend.id))}
        return flush_bundle(
            session, bundle_id=bundle_id, backends=backends, builder=RemArchiveBuilder()
        )


def _healthy(engine, bundle_id, stored_size, diagnostic=None):
    """Assert measured health and attempt-sized storage, returning its filename."""
    with session_scope(engine) as session:
        copy = session.scalars(select(Copy).where(Copy.bundle_id == bundle_id)).one()
        attempt = session.scalars(select(BundleCopyWriteAttempt)).one()
        assert copy.health == CopyHealth.OK, diagnostic or copy.storage_metadata
        assert copy.last_measured_digest == copy.integrity_hash
        assert copy.last_measured_at is not None
        assert copy.storage_metadata["stored_size_bytes"] == stored_size == attempt.size_bytes
        assert attempt_outcome(session, attempt.id) == "landed"
        return attempt.object_name


def test_t1_canonical_write_and_readback(engine, tmp_path):
    """A two-member map build is stored as built with matching IDs and digest."""
    bundle_id, _ = _two_member_bundle(engine, tmp_path)
    store = _Store()
    with _serve(store) as backend:
        result = _flush(engine, bundle_id, backend)
    first = store.messages[0]
    assert first.HasField("canonical_start"), first
    assert not any(m.HasField("start") for m in store.messages)
    start = first.canonical_start
    assert start.declared_size_bytes == len(store.data)
    assert start.expected_plaintext_digest.algorithm == "sha256"
    assert start.expected_plaintext_digest.value == hashlib.sha256(store.data).digest()
    assert start.source_replay_capability == pb.SOURCE_REPLAY_CAPABILITY_REPLAY_FROM_START
    assert start.expected_object_id == UUID(store.inspected["object_id"]).bytes
    assert start.expected_caller_object_id == store.inspected["caller_object_id"]
    assert store.record.logical_size_bytes == 19 < len(store.data)
    assert store.messages[-1].HasField("finish")
    assert (
        store.messages[-1].finish.expected_content_digest.value
        == hashlib.sha256(store.data).digest()
    )
    assert start.expected_caller_object_id == _healthy(
        engine, bundle_id, len(store.data), result.condition_message
    )


def test_t2_repair_resolves_lost_checkpoint_without_append(engine, tmp_path, monkeypatch):
    """Repair adopts an in-doubt commit by caller-name lookup and read-back."""
    bundle_id, _ = _two_member_bundle(engine, tmp_path)
    store = _Store(checkpoint_lost=True)
    with _serve(store) as backend:
        _flush(engine, bundle_id, backend)
        with session_scope(engine) as session:
            attempt = session.scalars(select(BundleCopyWriteAttempt)).one()
            name = attempt.object_name
            assert attempt_outcome(session, attempt.id) is None
            assert list(session.scalars(select(Copy))) == []
            assert session.get(Bundle, bundle_id).status == "sealed"
        assert store.appends == 1
        result = _rba_repair(engine, bundle_id, backend, monkeypatch, builder=RemArchiveBuilder())
        assert result.ok, result.detail
        assert store.appends == 1
        assert store.lookups == [(store.pool, name)]
    assert _healthy(engine, bundle_id, len(store.data)) == name


_REFUSALS = [
    (
        "append spool has no room: object of 1048576 bytes plus daemon.spool_disk_reserve of 1024 bytes exceeds 100 bytes free in /test/spool (0 bytes of other appends still arriving)",
        False,
        "other",
    ),
    (
        "append spool is full: /test/spool ran out of space after 262144 bytes of this object; no tape was written",
        True,
        "other",
    ),
    (
        "object exceeds append spool size cap: spool size cap exceeded at /test/spool/object",
        False,
        "other",
    ),
    (
        "starting object would exceed required reserve: ParitySpoolCapacity; active parity operations []",
        False,
        "other",
    ),
    (
        "whole-Object terminal-capacity rollover was reached before Object tape motion; terminal finalization is decided, reopen against the pool to roll placement: full",
        False,
        "rolled",
    ),
    (
        "rejected the Object on a fresh tape; no Object was written and the tape may accept a smaller object: full",
        False,
        "too-large",
    ),
]


@pytest.mark.parametrize(
    ("text", "midstream", "classification"),
    _REFUSALS,
    ids=["admission", "midstream", "overlong", "parity", "roll", "fresh"],
)
def test_t3_refusals_do_not_retry(engine, tmp_path, monkeypatch, text, midstream, classification):
    """Each refusal is aborted, resolved absent and left sealed, without retry."""
    if midstream:
        monkeypatch.setattr("sutradhara.backend.remanence._WRITE_CHUNK_BYTES", 262144)
    bundle_id, _ = _two_member_bundle(engine, tmp_path)
    store = _Store(refusal=text, midstream=midstream)
    with _serve(store) as backend:
        result = _flush(engine, bundle_id, backend)
    assert store.appends == 1
    assert store.aborts == 1
    assert not any(m.HasField("finish") for m in store.messages)
    assert sum(m.HasField("chunk") for m in store.messages) == int(midstream)
    assert result.condition_reason == "transient-backend-failure"
    assert text in result.condition_message
    with session_scope(engine) as session:
        assert session.get(Bundle, bundle_id).status == "sealed"
        assert list(session.scalars(select(Copy))) == []
        attempt = session.scalars(select(BundleCopyWriteAttempt)).one()
        assert attempt_outcome(session, attempt.id) == "not-landed"

    def forbidden_probe():
        pytest.fail("daemon refusal must not probe the share")

    assert (
        classify_failure("sealed-without-copy", result.condition_message, probe=forbidden_probe)
        == classification
    )


def test_t3_sweeper_reports_sealed_without_copy(engine, tmp_path):
    """The sweeper carries the daemon's exact shortage text into its result."""
    bundle_id, _ = _two_member_bundle(engine, tmp_path)
    text = _REFUSALS[0][0]
    store = _Store(refusal=text)
    with _serve(store) as backend, session_scope(engine) as session:
        session.get(Bundle, bundle_id).opened_at = dt.datetime.now(dt.UTC) - dt.timedelta(days=1)
        result = sweep_bundles(
            session,
            backends={i: backend for i in session.scalars(select(Backend.id))},
            builder=RemArchiveBuilder(),
        )
    assert result.failed_kinds == ["sealed-without-copy"]
    assert result.failed[0][0] == bundle_id
    assert text in result.failed[0][1]
    assert store.appends == 1


def test_t6_backend_without_capability(engine, tmp_path, monkeypatch):
    """A real build uses precisely the ordinary port when capability is absent."""
    bundle_id, backend = _two_member_bundle(engine, tmp_path)
    original = backend.write_object_to_pool
    calls = []

    def write(*args, **kwargs):
        calls.append((args, kwargs, Path(args[0]).read_bytes()))
        return original(*args, **kwargs)

    monkeypatch.setattr(backend, "write_object_to_pool", write)
    assert not hasattr(backend, "write_canonical_object_to_pool")
    _flush(engine, bundle_id, backend)
    assert len(calls) == 1
    args, kwargs, data = calls[0]
    assert len(args) == 2
    assert args[1] == "o-copy-1-pool"
    assert kwargs == {"content_sha256": hashlib.sha256(data).digest()}
    assert _healthy(engine, bundle_id, len(data)) == Path(args[0]).name


@pytest.mark.parametrize(
    "fault", ["short-id", "nil-id", "empty-caller", "short-digest", "empty-file"]
)
def test_canonical_rejects_bad_start_before_open(tmp_path, monkeypatch, fault):
    """The new entry point rejects invalid admission fields before its first RPC."""
    source = tmp_path / "object"
    source.write_bytes(b"" if fault == "empty-file" else b"bytes")
    identifier = b"x" * 16
    if fault == "short-id":
        identifier = b"x" * 15
    elif fault == "nil-id":
        identifier = bytes(16)
    backend = RemanenceBackend("test")
    monkeypatch.setattr(backend, "open_batch", lambda _: pytest.fail("must validate before open"))
    with pytest.raises(ValueError, match="must"):
        backend.write_canonical_object_to_pool(
            source,
            "pool",
            object_id=identifier,
            caller_object_id="" if fault == "empty-caller" else source.name,
            content_sha256=b"x" * (31 if fault == "short-digest" else 32),
        )


@pytest.mark.parametrize(
    ("identifier", "digest"), [(b"x" * 15, b"d" * 32), (bytes(16), b"d" * 32), (b"x" * 16, None)]
)
def test_append_rejects_invalid_stored_identity_before_rpc(tmp_path, identifier, digest):
    """Batch callers cannot bypass the non-nil ID and required digest checks."""
    source = tmp_path / "object"
    source.write_bytes(b"bytes")
    store = _Store()
    with _serve(store) as backend:
        batch = backend.open_batch("pool")
        try:
            with pytest.raises(ValueError, match="stored_object_id"):
                batch.append(
                    source, source.name, stored_object_id=identifier, content_sha256=digest
                )
            assert store.appends == 0
        finally:
            batch.abort("test cleanup")

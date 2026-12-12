"""Single-wrap real REM builds, in-place handoff and repair ledger funnels."""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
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
from sutradhara.backend.remanence import BatchWriter, RemanenceBackend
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

    def __init__(
        self,
        *,
        refusal=None,
        code=grpc.StatusCode.RESOURCE_EXHAUSTED,
        midstream=False,
        checkpoint_lost=False,
    ):
        self.refusal = refusal
        self.code = code
        self.refusal_detail = None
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
        self.local_path = None
        self.local_path_existed = False
        self.source_exists_on_abort = []
        self.chunk_refusal = None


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
            if message.HasField("canonical_local_start"):
                s.local_path = Path(message.canonical_local_start.local_source_path)
            if s.refusal and not s.midstream:
                s.refusal_detail = s.refusal(s.local_path) if callable(s.refusal) else s.refusal
                context.abort(s.code, s.refusal_detail)
            if message.HasField("chunk"):
                if s.local_path is not None:
                    s.chunk_refusal = "canonical local start takes no chunks"
                    context.abort(grpc.StatusCode.INVALID_ARGUMENT, s.chunk_refusal)
                data.extend(message.chunk.data)
        if s.refusal:
            s.refusal_detail = s.refusal(s.local_path) if callable(s.refusal) else s.refusal
            context.abort(s.code, s.refusal_detail)
        if s.local_path is not None:
            s.local_path_existed = s.local_path.is_file()
            data = s.local_path.read_bytes()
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
        if first.HasField("canonical_start") or first.HasField("canonical_local_start"):
            start = (
                first.canonical_local_start
                if first.HasField("canonical_local_start")
                else first.canonical_start
            )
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
        self.s.source_exists_on_abort.append(
            self.s.local_path is not None and self.s.local_path.is_file()
        )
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


def test_t1_canonical_write_and_readback(engine, tmp_path, monkeypatch):
    """A two-member map build is stored as built with matching IDs and digest."""
    monkeypatch.delenv("SUTRA_BUNDLE_WORK_DIR", raising=False)
    bundle_id, _ = _two_member_bundle(engine, tmp_path)
    store = _Store()
    artifacts = []
    original_build = RemArchiveBuilder.build

    def build(self, **kwargs):
        artifact = original_build(self, **kwargs)
        artifacts.append(artifact.artifact_path)
        return artifact

    monkeypatch.setattr(RemArchiveBuilder, "build", build)
    with _serve(store) as backend:
        result = _flush(engine, bundle_id, backend)
    first = store.messages[0]
    assert first.HasField("canonical_local_start"), first
    assert [m.WhichOneof("payload") for m in store.messages] == [
        "canonical_local_start",
        "finish",
    ], store.chunk_refusal
    assert not any(m.HasField("start") for m in store.messages)
    start = first.canonical_local_start
    assert start.session_id == store.write_session
    assert start.declared_size_bytes == len(store.data)
    assert start.expected_plaintext_digest.algorithm == "sha256"
    assert start.expected_plaintext_digest.value == hashlib.sha256(store.data).digest()
    assert start.expected_object_id == UUID(store.inspected["object_id"]).bytes
    assert start.expected_caller_object_id == store.inspected["caller_object_id"]
    assert len(artifacts) == 1
    assert start.local_source_path == str(artifacts[0])
    assert store.local_path_existed
    folder = next(p for p in artifacts[0].parents if p.name.startswith("sutradhara-bundle-"))
    assert folder.parent == Path(tempfile.gettempdir())
    assert folder.name.startswith(f"sutradhara-bundle-{bundle_id}-")
    assert not folder.exists()
    assert store.record.logical_size_bytes == 19 < len(store.data)
    assert store.messages[-1].HasField("finish")
    assert store.messages[-1].finish.session_id == start.session_id
    assert (
        store.messages[-1].finish.expected_content_sha256 == start.expected_plaintext_digest.value
    )
    assert store.messages[-1].finish.expected_content_digest.algorithm == "sha256"
    assert (
        store.messages[-1].finish.expected_content_digest.value
        == hashlib.sha256(store.data).digest()
    )
    assert start.expected_caller_object_id == _healthy(
        engine, bundle_id, len(store.data), result.condition_message
    )


@pytest.mark.skipif(
    os.geteuid() == 0, reason="root can read mode-000 files; unreadability proof requires non-root"
)
def test_t1b_local_start_does_not_read_file(tmp_path):
    """The canonical adapter stats an unreadable file and sends supplied declarations."""
    source = tmp_path / "finished"
    source.write_bytes(b"complete")
    source.chmod(0o000)
    try:
        messages = list(
            RemanenceBackend("test")._append_messages(
                b"session", source, "caller", content_sha256=b"d" * 32, stored_object_id=b"i" * 16
            )
        )
    finally:
        source.chmod(0o600)
    assert [m.WhichOneof("payload") for m in messages] == ["canonical_local_start", "finish"]
    assert messages[0].canonical_local_start.declared_size_bytes == len(b"complete")
    assert messages[-1].finish.expected_content_sha256 == b"d" * 32


def test_t1b_local_path_keeps_spelling(tmp_path, monkeypatch):
    """Relative paths retain both link names and dot-dot components on the wire."""
    real = tmp_path / "real"
    (real / "child").mkdir(parents=True)
    (real / "object").write_bytes(b"complete")
    (tmp_path / "link").symlink_to(real, target_is_directory=True)
    monkeypatch.chdir(tmp_path)
    source = Path("link/child/../object")
    messages = list(
        RemanenceBackend("test")._append_messages(
            b"session", source, "caller", content_sha256=b"d" * 32, stored_object_id=b"i" * 16
        )
    )
    assert messages[0].canonical_local_start.local_source_path == str(Path.cwd() / source)


@pytest.mark.parametrize("abort_interrupt", [False, True])
def test_t1c_interrupt_aborts_before_cleanup(engine, tmp_path, monkeypatch, abort_interrupt):
    """The original interruption survives cleanup, with the source kept until abort."""
    bundle_id, _ = _two_member_bundle(engine, tmp_path)
    store = _Store()
    calls = []

    def interrupt(self):
        raise KeyboardInterrupt("checkpoint interrupted")

    def interrupt_abort(*args):
        calls.append(args)
        store.source_exists_on_abort.append(store.local_path.is_file())
        raise SystemExit("abort interrupted")

    monkeypatch.setattr(BatchWriter, "checkpoint", interrupt)
    with _serve(store) as backend:
        if abort_interrupt:
            monkeypatch.setattr(backend, "_safe_abort", interrupt_abort)
        with pytest.raises(KeyboardInterrupt, match="checkpoint interrupted"):
            _flush(engine, bundle_id, backend)
    if abort_interrupt:
        assert len(calls) == 1
        assert store.source_exists_on_abort == [True]
    else:
        assert store.aborts == 1
        assert store.source_exists_on_abort == [True]
    assert store.local_path is not None
    folder = next(p for p in store.local_path.parents if p.name.startswith("sutradhara-bundle-"))
    assert not folder.exists()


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


# Full wire details and phases staged from Remanence 5050fe97 for SW-S2.
_REFUSALS = [(*row, grpc.StatusCode.RESOURCE_EXHAUSTED) for row in _REFUSALS] + [
    (
        "canonical local start is not enabled: daemon.local_source_roots is empty",
        False,
        "other",
        grpc.StatusCode.FAILED_PRECONDITION,
    ),
    (
        "local_source_path /srv/elsewhere/sutradhara-bundle-0001/b-0001.rem is not beneath any daemon.local_source_roots directory",
        False,
        "other",
        grpc.StatusCode.FAILED_PRECONDITION,
    ),
    (
        "cannot link local_source_path /var/lib/sutradhara/work/sutradhara-bundle-0001/b-0001.rem into the spool /var/lib/remanence/spool: Permission denied (os error 13)",
        True,
        "other",
        grpc.StatusCode.FAILED_PRECONDITION,
    ),
    (
        "invalid pool write input: canonical plaintext REM object grew after admission",
        True,
        "other",
        grpc.StatusCode.INVALID_ARGUMENT,
    ),
    (
        "content SHA-256 mismatch: expected 9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08, actual 60303ae22b998861bce3b28f33eec1be758a213c86c93c076dbe9f558c11c752",
        True,
        "other",
        grpc.StatusCode.FAILED_PRECONDITION,
    ),
]


@pytest.mark.parametrize(
    ("text", "midstream", "classification", "code"),
    _REFUSALS,
    ids=[
        "admission",
        "midstream",
        "overlong",
        "parity",
        "roll",
        "fresh",
        "empty-roots",
        "outside-root",
        "cannot-link",
        "grew",
        "hash",
    ],
)
def test_t3_refusals_do_not_retry(engine, tmp_path, text, midstream, classification, code):
    """Each refusal is aborted, resolved absent and left sealed, without retry."""
    bundle_id, _ = _two_member_bundle(engine, tmp_path)
    store = _Store(refusal=text, code=code, midstream=midstream)
    with _serve(store) as backend:
        result = _flush(engine, bundle_id, backend)
    assert store.appends == 1
    assert store.aborts == 1
    assert not any(m.HasField("chunk") for m in store.messages)
    assert sum(m.HasField("finish") for m in store.messages) == int(midstream)
    assert result.condition_reason == (
        "tape-rollover" if classification == "rolled" else "transient-backend-failure"
    )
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


def test_t3_worker_persists_full_outside_root_detail(engine, tmp_path, monkeypatch):
    """The job's persisted failure retains a real path beyond the nightly text limit."""
    from sutradhara.jobs.config import WorkerConfig
    from sutradhara.jobs.engine import submit
    from sutradhara.jobs.models import JobAttempt
    from sutradhara.jobs.worker import JobWorker

    root = tmp_path
    for index in range(6):
        root /= f"work-{index}-" + "x" * 85
    root.mkdir(parents=True)
    monkeypatch.setenv("SUTRA_BUNDLE_WORK_DIR", str(root))
    bundle_id, _ = _two_member_bundle(engine, tmp_path)
    store = _Store(
        refusal=lambda path: (
            f"local_source_path {path} is not beneath any daemon.local_source_roots directory"
        ),
        code=grpc.StatusCode.FAILED_PRECONDITION,
    )
    with _serve(store) as backend:
        monkeypatch.setattr("sutradhara.backend.factory.backend_from_row", lambda _: backend)
        with session_scope(engine) as session:
            session.get(Bundle, bundle_id).opened_at = dt.datetime.now(dt.UTC) - dt.timedelta(
                days=1
            )
            job = submit(session, "bundle-sweep", {"rem_bin": resolve_rem_bin()})
            job_id = job.id
        outcomes = JobWorker(engine, config=WorkerConfig(executor_workers=1)).drain()
        assert len(outcomes) == 1
        assert outcomes[0].result.ok, outcomes[0].result.detail
    assert store.appends == store.aborts == 1
    assert [m.WhichOneof("payload") for m in store.messages] == ["canonical_local_start"]
    assert store.local_path.is_relative_to(root)
    detail = f"local_source_path {store.local_path} is not beneath any daemon.local_source_roots directory"
    assert store.refusal_detail == detail
    assert len(detail) > 500
    with session_scope(engine) as session:
        attempt = session.scalars(select(JobAttempt).where(JobAttempt.job_id == job_id)).one()
        failures = [
            failure
            for observation in attempt.detail["observations"]
            for failure in observation.get("failures", [])
            if failure["id"] == bundle_id
        ]
        assert len(failures) == 1
        assert failures[0]["kind"] == "sealed-without-copy"
        assert detail in failures[0]["reason"]

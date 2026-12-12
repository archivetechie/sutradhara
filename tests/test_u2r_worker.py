"""HTTP-admitted restores executed by the real worker, including durable failure."""

from __future__ import annotations

import datetime as dt
import os
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path
from threading import Event
from types import SimpleNamespace

import pytest
from sqlalchemy import event, select
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session

from sutradhara.backend.port import BackendNotFoundError
from sutradhara.catalog.models import IngestItem, Intake
from sutradhara.catalog.session import session_scope
from sutradhara.jobs.config import RetryPolicy, WorkerConfig
from sutradhara.jobs.engine import apply_retry_policy
from sutradhara.jobs.models import Job, JobStatus
from sutradhara.jobs.registry import HandlerNotRegistered
from sutradhara.jobs.worker import JobWorker
from sutradhara.share_restore import MISSING, STOPPED
from sutradhara.share_restore_models import ShareRestoreItem, ShareRestoreRequest
from tests.api.test_u2r_restore import post
from tests.api.test_u2r_restore import setup as api_setup


@pytest.fixture(name="setup")
def worker_setup(tmp_path, monkeypatch):
    yield from api_setup.__wrapped__(tmp_path, monkeypatch)


def admitted(client, selections=None):
    response = post(client, selections or [{"kind": "delivery", "intake_id": "delivery"}])
    assert response.status_code == 201, response.text
    return response.json()


def progress(client, request):
    response = client.get("/api/ui/backup-restores/" + request["request_id"])
    assert response.status_code == 200, response.text
    return response.json()


def pair(engine, request):
    with session_scope(engine) as session:
        return session.get(Job, request["job_id"]).status, session.get(
            ShareRestoreRequest, request["request_id"]
        ).state


def fixed_clock(monkeypatch):
    instant = dt.datetime(2026, 12, 4, 20, tzinfo=dt.UTC)

    class Clock(dt.datetime):
        @classmethod
        def now(cls, tz=None):
            return instant.astimezone(tz) if tz else instant.replace(tzinfo=None)

    monkeypatch.setattr(
        "sutradhara.jobs.handlers.restore_share.dt", SimpleNamespace(datetime=Clock, UTC=dt.UTC)
    )


def test_capacity_order_blocked_reader_progress_and_restore_again(setup, monkeypatch):
    client, engine, _, backend, root = setup
    fixed_clock(monkeypatch)
    first = admitted(client)
    second = admitted(
        client, [{"kind": "file", "item_id": 1, "intake_id": "delivery", "path": "A/one.mov"}]
    )
    entered, release = Event(), Event()
    original = backend.open_materialized_range_chunks
    observations = []

    @contextmanager
    def blocked(*args, **kwargs):
        observations.append(progress(client, first))
        if len(observations) == 1:
            entered.set()
            assert release.wait(20)
        with original(*args, **kwargs) as chunks:
            yield chunks

    monkeypatch.setattr(backend, "open_materialized_range_chunks", blocked)
    worker = JobWorker(engine, config=replace(WorkerConfig.defaults(), executor_workers=2))
    decided = Event()
    decisions = []
    fits = worker.leases.fits

    def observe_lease(required):
        result = fits(required)
        if required.get("restore_share") == 1 and worker.leases.leased["restore_share"] == 1:
            decisions.append(result)
            decided.set()
        return result

    monkeypatch.setattr(worker.leases, "fits", observe_lease)
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(worker.drain)
        try:
            assert entered.wait(20)
            assert decided.wait(20)
            assert decisions
            assert not any(decisions)
            live = progress(client, first)
            assert live["state"] == "running"
            assert live["files_done"] == 0
            assert live["current_file"] == "A/one.mov"
            assert live["output_folders"] == [
                {
                    "intake_id": "delivery",
                    "relative": "team/restored/2026-12-05 Straße Shoot",
                    "windows": r"\\host\share\team\restored\2026-12-05 Straße Shoot",
                }
            ]
            assert progress(client, second)["state"] == "queued"
            assert progress(client, second)["queue_position"] == 1
        finally:
            release.set()
        outcomes = future.result(timeout=30)
    assert [outcome.job_id for outcome in outcomes] == [first["job_id"], second["job_id"]]
    assert all(outcome.result.ok for outcome in outcomes), outcomes
    assert [observation["files_done"] for observation in observations[:3]] == [0, 1, 2]
    assert pair(engine, first) == (JobStatus.SUCCEEDED, "done")
    assert pair(engine, second) == (JobStatus.SUCCEEDED, "done")
    assert (
        root / "2026-12-05 Straße Shoot" / "A/one.mov"
    ).read_bytes() == b"original bytes from tape"
    assert (root / "2026-12-05 Straße Shoot (2)" / "A/one.mov").exists()
    finished = progress(client, first)
    assert finished["files_done"] == finished["files_total"] == 3
    assert finished["bytes_done"] == finished["bytes_total"] == 72
    assert finished["current_file"] is None
    third = admitted(client, finished["selections"])
    assert third["request_id"] != first["request_id"]
    assert all(outcome.result.ok for outcome in JobWorker(engine).drain())
    assert " (3)" in progress(client, third)["output_folders"][0]["relative"]


def test_first_failure_preserves_completed_file_and_stops(setup, monkeypatch):
    client, engine, _, backend, root = setup
    request = admitted(client)
    original = backend.open_materialized_range_chunks
    calls = []

    @contextmanager
    def fail_second(*args, **kwargs):
        calls.append(1)
        if len(calls) == 2:
            raise BackendNotFoundError("missing transport object")
        with original(*args, **kwargs) as chunks:
            yield chunks

    monkeypatch.setattr(backend, "open_materialized_range_chunks", fail_second)
    JobWorker(engine).drain()
    state = progress(client, request)
    assert state["files_done"] == 1
    assert state["bytes_done"] == 24
    assert pair(engine, request) == (JobStatus.FAILED, "failed")
    assert state["error"] == MISSING
    folder = root.parent.parent / state["output_folders"][0]["relative"]
    assert (folder / "A/one.mov").read_bytes() == b"original bytes from tape"
    assert not (folder / "AB/two.mov").exists()
    assert len(calls) == 2
    assert JobWorker(engine).drain() == []
    with session_scope(engine) as session:
        apply_retry_policy(
            session,
            session.get(Job, request["job_id"]),
            config=WorkerConfig(retry=RetryPolicy(max_attempts=100)),
        )
    assert pair(engine, request) == (JobStatus.FAILED, "failed")


@pytest.fixture(params=["absent-socket", "reachable-internal"])
def tape_read_failure(request, tmp_path):
    """Use a missing socket or the adapter suite's reachable INTERNAL server."""
    import grpc

    from tests.test_remanence_adapter import _ReadSession, _serve_read

    if request.param == "absent-socket":
        endpoint = tmp_path / "missing.sock"
        assert not endpoint.exists()
        yield f"unix:{endpoint}", grpc.StatusCode.UNAVAILABLE
    else:
        servicer = _ReadSession(b"x", read_error=grpc.StatusCode.INTERNAL)
        with _serve_read(servicer) as endpoint:
            yield endpoint, grpc.StatusCode.INTERNAL
        assert servicer.opened
        assert servicer.read_requests
        assert servicer.closed


def test_tape_read_failure_reports_public_reason(setup, monkeypatch, tape_read_failure):
    """Persist the safe reason through the real reader, handler and worker."""
    import grpc

    from sutradhara.archive_restore import RestoreIntegrityError
    from sutradhara.backend.port import BackendUnavailableError
    from sutradhara.catalog.models import Backend, Copy
    from sutradhara.catalog.session import locator_key
    from sutradhara.catalog.types import BackendKind
    from sutradhara.share_restore import eligibility_reason

    client, engine, digest, _, root = setup
    endpoint, rpc_status = tape_read_failure
    expected = (
        "The archive could not read this from tape, so nothing was restored. "
        "Try again later; if it keeps happening, tell the archive administrator."
    )
    with session_scope(engine) as session:
        backend = session.scalar(select(Backend))
        backend.kind = BackendKind.REM_TAPE
        backend.config = {"daemon_endpoint": endpoint}
        copy = session.scalar(select(Copy))
        copy.native_locator = {
            "tape_uuid": "11" * 16,
            "object_id": "22" * 16,
            "tape_file_number": 1,
            "first_body_lba": 0,
            "content_sha256": digest.hex(),
        }
        copy.native_locator_key = locator_key(copy.native_locator)
    request = admitted(
        client, [{"kind": "file", "item_id": 1, "intake_id": "delivery", "path": "A/one.mov"}]
    )
    observed = []

    def observe(error):
        observed.append(error)
        return eligibility_reason(error)

    monkeypatch.setattr("sutradhara.jobs.handlers.restore_share.eligibility_reason", observe)
    outcomes = JobWorker(engine).drain()
    assert len(outcomes) == len(observed) == 1
    error = observed[0]
    aggregate = error.__cause__
    assert isinstance(aggregate, RestoreIntegrityError)
    assert len(aggregate.causes) == 1
    backend_error = aggregate.causes[0]
    assert type(backend_error) is BackendUnavailableError
    assert isinstance(backend_error.__cause__, grpc.RpcError)
    assert backend_error.__cause__.code() == rpc_status
    state = progress(client, request)
    assert state["error"] == expected
    assert state["files_done"] == state["bytes_done"] == 0
    assert pair(engine, request) == (JobStatus.FAILED, "failed")
    assert list(root.rglob("*.mov")) == []
    with session_scope(engine) as session:
        assert session.get(ShareRestoreRequest, request["request_id"]).error == expected
        assert session.scalar(select(ShareRestoreItem)).published is False


@pytest.mark.parametrize("other_cause", ["integrity", "missing", "unverified", "unknown"])
def test_mixed_tape_read_failure_keeps_existing_reason(setup, monkeypatch, other_cause):
    """One unavailable backend must not hide a different candidate failure."""
    from sutradhara.archive_restore import RestoreIntegrityError, StoredMemberIntegrityError
    from sutradhara.backend.port import BackendStoredCorruptError, BackendUnavailableError

    client, engine, _, backend, root = setup
    request = admitted(
        client, [{"kind": "file", "item_id": 1, "intake_id": "delivery", "path": "A/one.mov"}]
    )
    other = {
        "integrity": StoredMemberIntegrityError("member digest mismatch"),
        "missing": BackendNotFoundError("missing member"),
        "unverified": BackendStoredCorruptError("unverified member"),
        "unknown": RuntimeError("unknown reader failure"),
    }[other_cause]

    @contextmanager
    def fail_read(*args, **kwargs):
        raise RestoreIntegrityError(
            "candidate failures",
            causes=(BackendUnavailableError("backend diagnostic"), other),
        )
        yield

    monkeypatch.setattr(backend, "open_materialized_range_chunks", fail_read)
    JobWorker(engine).drain()
    state = progress(client, request)
    assert state["error"] == STOPPED
    assert state["files_done"] == state["bytes_done"] == 0
    assert pair(engine, request) == (JobStatus.FAILED, "failed")
    assert list(root.rglob("*.mov")) == []
    with session_scope(engine) as session:
        assert session.get(ShareRestoreRequest, request["request_id"]).error == STOPPED
        assert session.scalar(select(ShareRestoreItem)).published is False


@pytest.mark.parametrize("requested_stop", [False, True])
def test_restart_after_one_file_fails_pair_without_second_read(setup, monkeypatch, requested_stop):
    client, engine, _, backend, _ = setup
    request = admitted(client)
    original = backend.open_materialized_range_chunks
    calls = []

    @contextmanager
    def interrupted(*args, **kwargs):
        calls.append(1)
        if len(calls) == 2:
            raise SystemExit("simulated lost worker")
        with original(*args, **kwargs) as chunks:
            yield chunks

    monkeypatch.setattr(backend, "open_materialized_range_chunks", interrupted)
    with pytest.raises(SystemExit, match="simulated lost worker"):
        JobWorker(engine).drain()
    before = progress(client, request)
    assert before["files_done"] == 1
    assert pair(engine, request) == (JobStatus.RUNNING, "running")
    fresh = JobWorker(engine, previous_worker_stop_requested=requested_stop)
    fresh.recover_orphans()
    assert pair(engine, request) == (JobStatus.FAILED, "failed")
    assert fresh.drain() == []
    assert len(calls) == 2
    after = progress(client, request)
    assert after["files_done"] == 1
    assert after["bytes_done"] == 24
    assert after["output_folders"] == before["output_folders"]
    assert after["error"] == STOPPED


def test_terminal_transaction_rollback_keeps_pair_together(setup):
    client, engine, _, _, _ = setup
    request = admitted(
        client, [{"kind": "file", "item_id": 1, "intake_id": "delivery", "path": "A/one.mov"}]
    )
    snapshots = []

    def fail_terminal(session):
        if any(
            isinstance(row, Job) and row.status == JobStatus.SUCCEEDED
            for row in session.identity_map.values()
        ):
            snapshots.append(pair(engine, request))
            raise RuntimeError("terminal rollback probe")

    event.listen(Session, "before_commit", fail_terminal)
    try:
        with pytest.raises(RuntimeError, match="terminal rollback probe"):
            JobWorker(engine).drain()
    finally:
        event.remove(Session, "before_commit", fail_terminal)
    assert snapshots == [(JobStatus.RUNNING, "running")]
    assert pair(engine, request) == (JobStatus.RUNNING, "running")
    assert progress(client, request)["files_done"] == 1
    JobWorker(engine).recover_orphans()
    assert pair(engine, request) == (JobStatus.FAILED, "failed")


@pytest.mark.parametrize("fault", ["binding", "missing-handler", "never-fit", "frozen"])
def test_prehandler_or_admission_failure_projects_only_bound_request(setup, monkeypatch, fault):
    client, engine, _, backend, _ = setup
    first = admitted(
        client, [{"kind": "file", "item_id": 1, "intake_id": "delivery", "path": "A/one.mov"}]
    )
    other = admitted(
        client, [{"kind": "file", "item_id": 2, "intake_id": "delivery", "path": "AB/two.mov"}]
    )
    with session_scope(engine) as session:
        second_job = session.get(Job, other["job_id"])
        second_job.not_before = second_job.not_before.replace(year=2099)
        if fault == "binding":
            session.get(Job, first["job_id"]).params = {"request_id": other["request_id"]}
        if fault == "frozen":
            session.get(IngestItem, 1).size_bytes += 1
    if fault == "missing-handler":

        def absent(kind):
            raise HandlerNotRegistered(kind)

        monkeypatch.setattr("sutradhara.jobs.engine.get_handler", absent)
    monkeypatch.setattr(backend, "read_range", lambda *a: pytest.fail("must not read"))
    config = WorkerConfig.defaults()
    if fault == "never-fit":
        config = config.with_pool_overrides({"restore_share": 0})
    JobWorker(engine, config=config).drain()
    assert pair(engine, first) == (JobStatus.FAILED, "failed")
    assert pair(engine, other) == (JobStatus.PENDING, "queued")
    assert progress(client, first)["error"] == STOPPED


def test_sqlite_lock_failure_does_not_replay_publication(setup, monkeypatch):
    client, engine, _, backend, _ = setup
    request = admitted(client)
    original = backend.open_materialized_range_chunks
    calls = []

    @contextmanager
    def locked(*args, **kwargs):
        calls.append(1)
        if len(calls) >= 2:
            raise OperationalError("test", {}, Exception("database is locked"))
        with original(*args, **kwargs) as chunks:
            yield chunks

    monkeypatch.setattr(backend, "open_materialized_range_chunks", locked)
    JobWorker(engine).drain()
    assert len(calls) == 2
    assert pair(engine, request) == (JobStatus.FAILED, "failed")
    assert progress(client, request)["files_done"] == 1


def test_equal_labels_and_invalid_label_fallback_get_distinct_folders(setup, monkeypatch):
    client, engine, digest, _, _ = setup
    fixed_clock(monkeypatch)
    with session_scope(engine) as session:
        for intake_id, label in (("same", "Straße Shoot"), ("fallback", "../unsafe")):
            session.add(
                Intake(
                    intake_id=intake_id,
                    label=label,
                    operator="test",
                    source_kind="share",
                    artifactclass="s-masters",
                    status="registered",
                )
            )
            session.flush()
            session.add(
                IngestItem(
                    intake_id=intake_id,
                    logical_asset_hash=digest,
                    artifactclass="s-masters",
                    as_received_path=".hidden/file",
                    virtual_path=".hidden/file",
                    size_bytes=24,
                )
            )
    request = admitted(
        client,
        [
            {"kind": "file", "item_id": 1, "intake_id": "delivery", "path": "A/one.mov"},
            {"kind": "delivery", "intake_id": "same"},
            {"kind": "delivery", "intake_id": "fallback"},
        ],
    )
    outcomes = JobWorker(engine).drain()
    assert all(outcome.result.ok for outcome in outcomes), outcomes
    assert [row["relative"] for row in progress(client, request)["output_folders"]] == [
        "team/restored/2026-12-05 Straße Shoot",
        "team/restored/2026-12-05 Straße Shoot (2)",
        "team/restored/2026-12-05 fallback",
    ]


def test_capacity_above_one_refused():
    with pytest.raises(ValueError, match="restore_share"):
        WorkerConfig.defaults().with_pool_overrides({"restore_share": 2})


def test_terminal_lock_exhaustion_defers_failure_without_handler_replay(setup, monkeypatch):
    import sutradhara.jobs.engine as job_engine

    client, engine, _, _, _ = setup
    request = admitted(
        client, [{"kind": "file", "item_id": 1, "intake_id": "delivery", "path": "A/one.mov"}]
    )
    handler = job_engine.get_handler("restore-share")
    calls = []

    def counted(ctx):
        calls.append(ctx.job.id)
        return handler(ctx)

    monkeypatch.setattr(job_engine, "get_handler", lambda kind: counted)
    injected = []

    def fail_terminal(conn, cursor, statement, params, context, many):
        if statement.startswith("UPDATE job SET"):
            status = context.compiled_parameters[0].get("status")
            if status in {JobStatus.SUCCEEDED, JobStatus.FAILED}:
                injected.append(status)
                raise OperationalError(statement, params, Exception("database is locked"))

    event.listen(engine, "before_cursor_execute", fail_terminal)
    worker = JobWorker(engine)
    try:
        outcomes = worker.drain()
    finally:
        event.remove(engine, "before_cursor_execute", fail_terminal)
    assert injected[0] == JobStatus.SUCCEEDED
    assert JobStatus.FAILED in injected
    assert calls == [request["job_id"]]
    assert outcomes[0].failure_record_pending
    assert pair(engine, request) == (JobStatus.RUNNING, "running")
    assert worker.drain() == []
    assert pair(engine, request) == (JobStatus.FAILED, "failed")
    assert progress(client, request)["files_done"] == 1
    assert calls == [request["job_id"]]


def test_config_failure_is_public_and_terminal_request_never_executes(setup, monkeypatch):
    client, engine, _, backend, _ = setup
    request = admitted(
        client, [{"kind": "file", "item_id": 1, "intake_id": "delivery", "path": "A/one.mov"}]
    )
    staging = os.environ["SUTRA_RESTORE_STAGING_ROOT"]
    monkeypatch.delenv("SUTRA_RESTORE_STAGING_ROOT")
    JobWorker(engine).drain()
    assert progress(client, request)["error"] == STOPPED
    with session_scope(engine) as session:
        session.get(Job, request["job_id"]).status = JobStatus.PENDING
    monkeypatch.setenv("SUTRA_RESTORE_STAGING_ROOT", staging)
    monkeypatch.setattr(backend, "read_range", lambda *a: pytest.fail("terminal request read tape"))
    JobWorker(engine).drain()
    assert pair(engine, request) == (JobStatus.FAILED, "failed")


def test_folder_scope_preserves_case_and_rejects_windows_absolute_paths(setup):
    client, engine, digest, _, _ = setup
    with session_scope(engine) as session:
        session.add(
            IngestItem(
                intake_id="delivery",
                logical_asset_hash=digest,
                artifactclass="s-masters",
                as_received_path="a/other.mov",
                virtual_path="a/other.mov",
                size_bytes=24,
            )
        )
    request = admitted(client, [{"kind": "folder", "intake_id": "delivery", "path": "A"}])
    assert progress(client, request)["files_total"] == 2
    invalid = post(client, [{"kind": "folder", "intake_id": "delivery", "path": "C:/outside"}])
    assert invalid.status_code == 400


def test_stage_cleanup_failure_keeps_durable_publication_count(setup, monkeypatch):
    import errno

    client, engine, _, _, root = setup
    request = admitted(
        client, [{"kind": "file", "item_id": 1, "intake_id": "delivery", "path": "A/one.mov"}]
    )
    original = Path.unlink

    def unlink(path, *args, **kwargs):
        if path.name == "verified":
            raise OSError(errno.EIO, "stage cleanup failed")
        return original(path, *args, **kwargs)

    monkeypatch.setattr(Path, "unlink", unlink)
    JobWorker(engine).drain()
    state = progress(client, request)
    assert pair(engine, request) == (JobStatus.FAILED, "failed")
    assert state["files_done"] == 1
    assert state["bytes_done"] == 24
    assert state["error"] == STOPPED
    folder = root.parent.parent / state["output_folders"][0]["relative"]
    assert (folder / "A/one.mov").read_bytes() == b"original bytes from tape"
    with session_scope(engine) as session:
        assert session.scalar(select(ShareRestoreItem)).published is True


def fallback_copy(engine):
    from sutradhara.catalog.models import ArtifactClassPool, AssetLocator, Backend, Copy, Pool
    from sutradhara.catalog.session import locator_key
    from sutradhara.catalog.types import BackendKind, BackendTier

    with session_scope(engine) as session:
        first = session.scalar(select(Copy))
        locator = session.scalar(select(AssetLocator))
        backend = Backend(
            name="fallback", kind=BackendKind.MEMORY, tier=BackendTier.SELF_DESCRIBING
        )
        session.add(backend)
        session.flush()
        session.add(
            Pool(
                id="fallback-pool",
                backend_id=backend.id,
                representation=locator.representation,
            )
        )
        session.add(
            ArtifactClassPool(
                artifactclass="s-masters", pool_id="fallback-pool", active=True, sort_order=1
            )
        )
        native = {**first.native_locator, "candidate": "fallback"}
        second = Copy(
            bundle_id=first.bundle_id,
            backend_id=backend.id,
            pool_id="fallback-pool",
            native_locator=native,
            native_locator_key=locator_key(native),
            storage_metadata=first.storage_metadata,
            integrity_hash=first.integrity_hash,
            health=first.health,
            source=first.source,
        )
        session.add(second)
        session.flush()
        session.add(
            AssetLocator(
                logical_asset_hash=locator.logical_asset_hash,
                pool_id="fallback-pool",
                copy_id=second.id,
                bundle_id=locator.bundle_id,
                native_locator=locator.native_locator,
                member_path=locator.member_path,
                representation=locator.representation,
            )
        )
        return first.id


def test_damaged_candidate_does_not_lock_catalog_during_fallback(setup, monkeypatch):
    from sutradhara.backend.port import BackendMediaError
    from sutradhara.catalog.models import Copy, VerifyReceipt
    from sutradhara.catalog.types import CopyHealth

    client, engine, _, backend, _ = setup
    damaged_id = fallback_copy(engine)
    monkeypatch.setattr("sutradhara.backend.factory.MemoryBackend", lambda name: backend)
    request = admitted(
        client, [{"kind": "file", "item_id": 1, "intake_id": "delivery", "path": "A/one.mov"}]
    )
    entered, release = Event(), Event()
    original = backend.open_materialized_range_chunks

    @contextmanager
    def damaged_then_blocked(locator, *args, **kwargs):
        if locator.get("candidate") != "fallback":
            raise BackendMediaError("damaged first copy")
        entered.set()
        assert release.wait(20)
        with original(locator, *args, **kwargs) as chunks:
            yield chunks

    # A one-second writer timeout makes a held transaction observable without
    # waiting for the simulated tape read to finish.
    def short_timeout(conn, cursor, statement, params, context, many):
        cursor.execute("PRAGMA busy_timeout=1000")

    event.listen(engine, "before_cursor_execute", short_timeout)
    monkeypatch.setattr(backend, "open_materialized_range_chunks", damaged_then_blocked)
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(JobWorker(engine).drain)
        try:
            assert entered.wait(20)
            second = admitted(
                client,
                [{"kind": "file", "item_id": 2, "intake_id": "delivery", "path": "AB/two.mov"}],
            )
            assert progress(client, second)["state"] == "queued"
            assert progress(client, request)["files_done"] == 0
        finally:
            release.set()
            event.remove(engine, "before_cursor_execute", short_timeout)
        outcomes = future.result(timeout=30)
    assert all(outcome.result.ok for outcome in outcomes), outcomes
    with session_scope(engine) as session:
        assert session.get(Copy, damaged_id).health == CopyHealth.SUSPECT
        receipts = list(
            session.scalars(select(VerifyReceipt).where(VerifyReceipt.copy_id == damaged_id))
        )
        assert len(receipts) == 1
        assert receipts[0].failure_kind == "media-damage"


def test_deferred_health_still_obeys_caller_rollback(setup, monkeypatch, tmp_path):
    from sutradhara.archive_restore import restore_asset
    from sutradhara.backend.port import BackendMediaError
    from sutradhara.catalog.models import Copy, VerifyReceipt
    from sutradhara.catalog.types import CopyHealth
    from sutradhara.share_restore import restore_backends

    _, engine, digest, backend, _ = setup
    damaged_id = fallback_copy(engine)
    monkeypatch.setattr("sutradhara.backend.factory.MemoryBackend", lambda name: backend)
    original = backend.open_materialized_range_chunks

    @contextmanager
    def damaged_first(locator, *args, **kwargs):
        if locator.get("candidate") != "fallback":
            raise BackendMediaError("damaged first copy")
        with original(locator, *args, **kwargs) as chunks:
            yield chunks

    monkeypatch.setattr(backend, "open_materialized_range_chunks", damaged_first)
    with Session(engine) as session:
        result = restore_asset(
            session,
            asset_hash=digest,
            artifactclass="s-masters",
            destination=tmp_path / "restored",
            backends=restore_backends(session, "s-masters"),
        )
        assert result.pool_id == "fallback-pool"
        assert session.scalar(select(VerifyReceipt)).failure_kind == "media-damage"
        session.rollback()
    with Session(engine) as session:
        assert session.get(Copy, damaged_id).health == CopyHealth.OK
        assert session.scalar(select(VerifyReceipt)) is None


@pytest.mark.parametrize("failures", [1, 5])
def test_kind_lookup_lock_is_retried_or_projected_to_terminal(setup, monkeypatch, failures):
    import sutradhara.jobs.worker as job_worker

    client, engine, _, _, _ = setup
    request = admitted(
        client, [{"kind": "file", "item_id": 1, "intake_id": "delivery", "path": "A/one.mov"}]
    )
    attempts = []

    class LookupSession(Session):
        def get(self, *args, **kwargs):
            attempts.append(True)
            if len(attempts) <= failures:
                raise OperationalError("SELECT job", {}, Exception("database is locked"))
            return super().get(*args, **kwargs)

    monkeypatch.setattr(job_worker, "Session", LookupSession)
    outcomes = JobWorker(engine).drain()
    assert len(outcomes) == 1
    if failures == 1:
        assert outcomes[0].result.ok
        assert pair(engine, request) == (JobStatus.SUCCEEDED, "done")
    else:
        assert not outcomes[0].result.ok
        assert pair(engine, request) == (JobStatus.FAILED, "failed")
        assert progress(client, request)["files_done"] == 0


@pytest.mark.parametrize("fault", ["temp-probe", "directory-close"])
def test_post_publication_cleanup_always_counts_file(setup, monkeypatch, fault):
    import errno

    from sutradhara import share_restore as share

    client, engine, _, _, root = setup
    request = admitted(
        client, [{"kind": "file", "item_id": 1, "intake_id": "delivery", "path": "A/one.mov"}]
    )
    renamed = []
    rename, unlink, close = share.rename_noreplace, Path.unlink, os.close
    injected = []

    def published(source, destination):
        rename(source, destination)
        renamed.append((source, destination))

    def no_temp_probe(path, *args, **kwargs):
        if renamed and path == renamed[0][0]:
            injected.append("temp-probe")
            raise OSError(errno.EIO, "post-rename temp lookup failed")
        return unlink(path, *args, **kwargs)

    def close_directory(fd):
        if (
            fault == "directory-close"
            and renamed
            and not injected
            and os.readlink(f"/proc/self/fd/{fd}") == str(renamed[0][1].parent)
        ):
            close(fd)
            injected.append("directory-close")
            raise OSError(errno.EIO, "directory close failed after fsync")
        return close(fd)

    monkeypatch.setattr(share, "rename_noreplace", published)
    monkeypatch.setattr(Path, "unlink", no_temp_probe)
    monkeypatch.setattr(share.os, "close", close_directory)
    JobWorker(engine).drain()
    state = progress(client, request)
    assert state["files_done"] == 1
    assert state["bytes_done"] == 24
    assert injected == (["directory-close"] if fault == "directory-close" else [])
    assert pair(engine, request) == (
        (JobStatus.FAILED, "failed")
        if fault == "directory-close"
        else (JobStatus.SUCCEEDED, "done")
    )
    folder = root.parent.parent / state["output_folders"][0]["relative"]
    assert (folder / "A/one.mov").read_bytes() == b"original bytes from tape"
    with session_scope(engine) as session:
        assert session.scalar(select(ShareRestoreItem)).published is True


@pytest.mark.parametrize("observation", ["media", "logical"])
def test_deferred_observation_preserves_concurrent_corrupt_verdict(setup, monkeypatch, observation):
    from sutradhara.archive_restore import LogicalMemberIntegrityError
    from sutradhara.backend.port import BackendMediaError
    from sutradhara.catalog.models import Copy, VerifyReceipt
    from sutradhara.catalog.session import make_engine
    from sutradhara.catalog.types import CopyHealth

    client, engine, _, backend, _ = setup
    damaged_id = fallback_copy(engine)
    monkeypatch.setattr("sutradhara.backend.factory.MemoryBackend", lambda name: backend)
    request = admitted(
        client, [{"kind": "file", "item_id": 1, "intake_id": "delivery", "path": "A/one.mov"}]
    )
    entered, release = Event(), Event()
    original = backend.open_materialized_range_chunks

    @contextmanager
    def damaged_then_blocked(locator, *args, **kwargs):
        if locator.get("candidate") != "fallback":
            error = BackendMediaError if observation == "media" else LogicalMemberIntegrityError
            raise error("first candidate failed")
        entered.set()
        assert release.wait(20)
        with original(locator, *args, **kwargs) as chunks:
            yield chunks

    monkeypatch.setattr(backend, "open_materialized_range_chunks", damaged_then_blocked)
    independent = make_engine(str(engine.url), busy_timeout=1)
    try:
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(JobWorker(engine).drain)
            try:
                assert entered.wait(20)
                with session_scope(independent) as verifier:
                    verifier.get(Copy, damaged_id).health = CopyHealth.CORRUPT
                with session_scope(independent) as verifier:
                    assert verifier.get(Copy, damaged_id).health == CopyHealth.CORRUPT
                assert progress(client, request)["state"] == "running"
            finally:
                release.set()
            outcomes = future.result(timeout=30)
        assert all(outcome.result.ok for outcome in outcomes), outcomes
        assert progress(client, request)["files_done"] == 1
        with session_scope(independent) as verifier:
            assert verifier.get(Copy, damaged_id).health == CopyHealth.CORRUPT
            receipts = list(
                verifier.scalars(select(VerifyReceipt).where(VerifyReceipt.copy_id == damaged_id))
            )
            assert [row.failure_kind for row in receipts] == (
                ["media-damage"] if observation == "media" else []
            )
    finally:
        independent.dispose()


@pytest.mark.parametrize("completed", [0, 1, 3])
def test_staging_space_is_checked_per_file_before_tape(setup, monkeypatch, completed):
    from sutradhara import share_restore as share

    client, engine, _, backend, root = setup
    checks, reads = [], []
    staging = Path(os.environ["SUTRA_RESTORE_STAGING_ROOT"])
    original_header = backend.read_range
    original_stream = backend.open_materialized_range_chunks

    def space(path):
        checks.append(Path(path))
        assert Path(path).parent == staging
        assert not (Path(path) / "verified").exists()
        # Exactly enough for one file, less than the three-file request total.
        blocks = (24 + 1024**3) // 8 - (len(checks) > completed)
        return SimpleNamespace(f_bavail=blocks, f_frsize=8, f_bsize=4096)

    def header(*args, **kwargs):
        reads.append(len(checks))
        return original_header(*args, **kwargs)

    def stream(*args, **kwargs):
        reads.append(len(checks))
        return original_stream(*args, **kwargs)

    monkeypatch.setattr(share.os, "statvfs", space)
    monkeypatch.setattr(backend, "read_range", header)
    monkeypatch.setattr(backend, "open_materialized_range_chunks", stream)
    request = admitted(client)
    assert checks == []
    JobWorker(engine).drain()
    assert set(reads) == set(range(1, completed + 1))
    assert len(checks) == min(completed + 1, 3)
    assert len(set(checks)) == 1
    state = progress(client, request)
    assert state["files_done"] == completed
    assert state["bytes_done"] == 24 * completed
    assert state["files_total"] == 3
    recent = client.get("/api/ui/backup-restores").json()["requests"][0]
    if completed < 3:
        assert pair(engine, request) == (JobStatus.FAILED, "failed")
        assert state["error"] == share.STAGING_NO_ROOM
        assert recent["error"] == "Not enough free space on the staging disk. Ask the archive team."
    else:
        assert pair(engine, request) == (JobStatus.SUCCEEDED, "done")
        assert recent["error"] is None
    assert recent["files_done"] == completed
    files = list(root.rglob("*.mov"))
    assert len(files) == completed
    assert all(path.read_bytes() == b"original bytes from tape" for path in files)
    assert list(staging.iterdir()) == []


@pytest.fixture
def damaged_fallback(setup, monkeypatch):
    from sutradhara.backend.port import BackendMediaError

    _, engine, _, backend, _ = setup
    damaged_id = fallback_copy(engine)
    monkeypatch.setattr("sutradhara.backend.factory.MemoryBackend", lambda name: backend)
    original = backend.open_materialized_range_chunks

    @contextmanager
    def damaged_first(locator, *args, **kwargs):
        if locator.get("candidate") != "fallback":
            raise BackendMediaError("damaged first copy")
        with original(locator, *args, **kwargs) as chunks:
            yield chunks

    monkeypatch.setattr(backend, "open_materialized_range_chunks", damaged_first)
    return (*setup, damaged_id)


def test_fallback_releases_writer_before_share_copy(damaged_fallback, monkeypatch):
    from sutradhara import share_restore as share
    from sutradhara.catalog.models import Copy, VerifyReceipt
    from sutradhara.catalog.session import make_engine
    from sutradhara.catalog.types import CopyHealth

    client, engine, _, _, _, damaged_id = damaged_fallback
    request = admitted(
        client, [{"kind": "file", "item_id": 1, "intake_id": "delivery", "path": "A/one.mov"}]
    )
    entered, release = Event(), Event()
    copy = share._copy_staged

    def blocked(staged, output):
        assert staged.read_bytes() == b"original bytes from tape"
        entered.set()
        assert release.wait(20)
        copy(staged, output)

    monkeypatch.setattr(share, "_copy_staged", blocked)
    independent = make_engine(str(engine.url), busy_timeout=1)
    try:
        with independent.connect() as connection:
            connection.exec_driver_sql("SELECT 1")
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(JobWorker(engine).drain)
            try:
                assert entered.wait(20)
                with session_scope(independent) as writer:
                    writer.get(Intake, "delivery").operator = "independent writer"
                with session_scope(independent) as reader:
                    assert reader.get(Intake, "delivery").operator == "independent writer"
                    assert reader.get(Copy, damaged_id).health == CopyHealth.SUSPECT
                    assert reader.scalar(select(VerifyReceipt)).failure_kind == "media-damage"
                assert progress(client, request)["files_done"] == 0
            finally:
                release.set()
            outcomes = future.result(timeout=30)
        assert all(outcome.result.ok for outcome in outcomes), outcomes
        assert pair(engine, request) == (JobStatus.SUCCEEDED, "done")
        assert progress(client, request)["files_done"] == 1
    finally:
        independent.dispose()


def test_reader_commit_failure_prevents_publication(damaged_fallback, monkeypatch):
    client, engine, _, _, root, _ = damaged_fallback
    staging = Path(os.environ["SUTRA_RESTORE_STAGING_ROOT"])
    request = admitted(
        client, [{"kind": "file", "item_id": 1, "intake_id": "delivery", "path": "A/one.mov"}]
    )
    snapshots = []

    class CommitFailureSession(Session):
        def commit(self):
            snapshots.append((list(staging.glob("*/verified")), list(root.rglob("*.mov"))))
            if len(snapshots) == 1:
                raise OperationalError("COMMIT", {}, Exception("disk I/O error"))
            return super().commit()

    monkeypatch.setattr("sutradhara.jobs.handlers.restore_share.Session", CommitFailureSession)
    JobWorker(engine).drain()
    assert len(snapshots[0][0]) == 1
    assert snapshots[0][1] == []
    assert pair(engine, request) == (JobStatus.FAILED, "failed")
    state = progress(client, request)
    assert state["files_done"] == 0
    assert state["bytes_done"] == 0
    assert state["error"] == STOPPED
    assert list(root.rglob("*.mov")) == []
    assert list(staging.iterdir()) == []
    with session_scope(engine) as session:
        assert session.scalar(select(ShareRestoreItem)).published is False


def test_shared_wrapper_without_callback_keeps_caller_rollback(damaged_fallback, tmp_path):
    from sutradhara import share_restore as share
    from sutradhara.catalog.models import Copy, VerifyReceipt
    from sutradhara.catalog.types import CopyHealth

    _, engine, digest, _, _, damaged_id = damaged_fallback
    destination = tmp_path / "cli-output"
    with Session(engine) as caller:
        result = share.restore_to_share(
            caller,
            asset_hash=digest,
            artifactclass="s-masters",
            destination=destination,
            backends=share.restore_backends(caller, "s-masters"),
        )
        assert result.pool_id == "fallback-pool"
        assert caller.scalar(select(VerifyReceipt)).failure_kind == "media-damage"
        with Session(engine) as independent:
            assert independent.get(Copy, damaged_id).health == CopyHealth.OK
            assert independent.scalar(select(VerifyReceipt)) is None
        caller.rollback()
    with Session(engine) as independent:
        assert independent.get(Copy, damaged_id).health == CopyHealth.OK
        assert independent.scalar(select(VerifyReceipt)) is None
    assert destination.read_bytes() == b"original bytes from tape"

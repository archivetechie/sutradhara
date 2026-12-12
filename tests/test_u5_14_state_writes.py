"""Receive ownership across startup, lease loss, commit and landing cleanup."""

from __future__ import annotations

import datetime as dt
import logging
import os
import shutil
import threading
from collections.abc import Callable
from contextlib import AbstractContextManager
from importlib import import_module
from pathlib import Path
from typing import Any, Protocol
from unittest.mock import Mock

import grpc
import pytest
from click.testing import CliRunner
from sqlalchemy import Engine, event, select
from sqlalchemy.orm import Session

from sutradhara._proto import intake_pb2
from sutradhara.api import store as api_store
from sutradhara.api.activity import read_activity
from sutradhara.api.app import create_app
from sutradhara.catalog.session import session_scope
from sutradhara.cli import grpc as grpc_cli
from sutradhara.cli import serve
from sutradhara.cli.main import cli
from sutradhara.grpc import assembly, server, store
from sutradhara.grpc.server import sweep_landing_once
from sutradhara.grpc.servicer import IntakeServicer
from sutradhara.intake_watch import process_landing_once
from sutradhara_receive import core


class _Context(Protocol):
    device_id: str


class _WindowA(Protocol):
    engine: Engine
    landing: Path
    request: intake_pb2.CommitIntakeRequest


Receive = tuple[IntakeServicer, _Context, intake_pb2.CommitIntakeRequest]
State = tuple[str | None, str | None, bool]

# Reuse the pytest fixtures at runtime without bringing the untyped test suites
# into the strict type check for this module.
grpc_cases = import_module("tests.test_grpc_servicer")
abort_commit = import_module("tests.test_u4_18_abort_commit")
crash = import_module("tests.test_c1_commit_window_a")
c1_receive = grpc_cases.c1_receive
receive = abort_commit.receive
window_a = crash.window_a
seed_artifactclass: Callable[[Engine, str], None] = import_module(
    "tests.api.conftest"
).seed_artifactclass
_held_commit: Callable[[Receive, pytest.MonkeyPatch], AbstractContextManager[list[Any]]] = (
    abort_commit._held_commit
)
_assert_whole_commit: Callable[[Receive, Any], None] = abort_commit._assert_whole_commit
_upload: Callable[[IntakeServicer, _Context, intake_pb2.CommitIntakeRequest, str, bytes], Any] = (
    grpc_cases._c1_upload
)
GRPC = b'{"transport":"grpc-stream"}'
BAD = b'{"transport":'


def _state(engine: Engine, intake_id: str) -> State:
    """Observe the row, intent and owned lease through an independent transaction."""
    with session_scope(engine) as session:
        row = store.get_intake(session, intake_id)
        intent = session.scalars(
            select(api_store.IdempotencyRecord).where(
                api_store.IdempotencyRecord.intake_id == intake_id
            )
        ).one_or_none()
        if intent is None:
            return (row.state if row else None, None, False)
        assert intent.lease_source_id is not None
        claim = session.get(api_store.SourceClaim, intent.lease_source_id)
        if claim is not None:
            assert claim.intake_id == intake_id
            assert claim.idempotency_key == intent.idempotency_key
            assert claim.operator_username == intent.operator_username
        return (row.state if row else None, intent.status, claim is not None)


def _tree(root: Path) -> dict[Path, bytes | None]:
    return {
        path.relative_to(root): path.read_bytes() if path.is_file() else None
        for path in root.rglob("*")
    }


def _age(path: Path, when: dt.datetime) -> None:
    os.utime(path, (when.timestamp(), when.timestamp()))


def _warnings(caplog: pytest.LogCaptureFixture, prefix: str) -> list[str]:
    return [
        record.getMessage()
        for record in caplog.records
        if record.levelno == logging.WARNING and record.getMessage().startswith(prefix)
    ]


def test_f3_commit_beats_orphan_reaper(
    receive: Receive, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    service, context, request = receive
    engine, identifier = service.config.engine, request.intake_id
    root = service.config.landing_root / identifier
    old = dt.datetime.now(dt.UTC) - dt.timedelta(hours=2)
    with session_scope(engine) as session:
        assert api_store.transition_device_intent_terminal(
            session, intake_id=identifier, terminal_state="failed"
        )
        row = store.get_intake(session, identifier)
        assert row is not None
        row.updated_at = old
    incoming = root / ".incoming"
    (incoming / ("a" * 32 + ".tmp")).write_bytes(b"partial")
    for path in (
        root,
        root / ".receiving.json",
        root / "receive-receipts.jsonl",
        *incoming.iterdir(),
    ):
        _age(path, old)

    activity = api_store._grpc_landing_last_activity
    calls: list[str] = []
    updates: list[tuple[str, tuple[Any, ...]]] = []

    def commit_after_check(selected: store.GrpcIntake) -> dt.datetime:
        calls.append(selected.intake_id)
        assert calls == [identifier]
        latest = activity(selected)
        assert latest + api_store.DEFAULT_TTL < dt.datetime.now(dt.UTC)
        _assert_whole_commit(receive, service.CommitIntake(request, context))
        return latest

    def capture(_conn: Any, _cursor: Any, sql: str, params: Any, _ctx: Any, _many: bool) -> None:
        if sql.startswith("UPDATE grpc_intake SET") and "aborted" in params:
            updates.append((sql, tuple(params)))

    monkeypatch.setattr(api_store, "_grpc_landing_last_activity", commit_after_check)
    event.listen(engine, "before_cursor_execute", capture)
    try:
        counts = api_store.reconcile_device_receive_leases(engine)
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    assert calls == [identifier]
    with session_scope(engine) as session:
        current = store.get_intake(session, identifier)
        assert current is not None
        assert current.state == "committed"
        assert current.manifest_digest == request.manifest_digest
    assert counts == {"rebuilt": 0, "expired": 0, "orphaned": 0}
    assert _warnings(caplog, "terminalized inactive orphan grpc intake") == []
    [(statement, bindings)] = updates
    predicates = statement.split(" WHERE ")[1].split(" AND ")
    assert dict(zip(predicates, bindings[2:], strict=True)) == {
        "grpc_intake.intake_id = ?": identifier,
        "grpc_intake.state = ?": "streaming",
        "grpc_intake.updated_at = ?": old.strftime("%Y-%m-%d %H:%M:%S.%f"),
    }


def test_lease_loss_during_commit(
    receive: Receive, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    service, _, request = receive
    engine, identifier = service.config.engine, request.intake_id
    seed_artifactclass(engine, "pre-archive-backup")
    assemble = Mock(wraps=assembly.assemble_committed_bag)
    monkeypatch.setattr(assembly, "assemble_committed_bag", assemble)
    with _held_commit(receive, monkeypatch) as outcome:
        assert _state(engine, identifier) == ("committing", "started", True)
        service._fail_intake_after_lease_loss(identifier)
        held = _state(engine, identifier)
        with service._commits_lock:
            requested = service._commits[identifier].abort_requested
    assemble.assert_called_once()
    assert held == ("committing", "started", True)
    assert requested
    _assert_whole_commit(receive, outcome[0])
    assert _state(engine, identifier) == ("committed", "started", True)
    events = process_landing_once(
        service.config.landing_root,
        engine=engine,
        settle_seconds=0,
        stable_polls=1,
        use_lock=False,
        cloud_backend_name="none",
        cache_root=tmp_path / "cache",
    )
    assert [item.event for item in events] == ["intake-registered"]
    assert _state(engine, identifier) == ("committed", "committed", False)


def _activity(engine: Engine, identifier: str) -> tuple[str, str | None]:
    items = read_activity(engine)["intakes"]
    assert isinstance(items, list)
    [item] = [row for row in items if row["intakeId"] == identifier]
    return item["status"], item["journeyStage"]


def test_serve_recovers_stranded_commit(
    window_a: _WindowA, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    engine, identifier = window_a.engine, window_a.request.intake_id
    root = window_a.landing / identifier
    crash._step1_child_died_in_window_a(window_a, crash._kill_in_window_a(window_a), root)
    before = _tree(root)
    assert _activity(engine, identifier) == ("committing", "copying_in")
    observed: list[tuple[str, State]] = []
    sentinel = RuntimeError("reached fake gRPC start")

    def application(*args: Any, **kwargs: Any) -> Any:
        app = create_app(*args, **kwargs)
        assert app.state.engine is engine
        observed.append(("app", _state(engine, identifier)))
        return app

    def start() -> None:
        observed.append(("grpc", _state(engine, identifier)))
        raise sentinel

    parts = Mock()
    parts.server.start.side_effect = start
    dispatcher = Mock()
    monkeypatch.delenv("SUTRA_AGENT_BUNDLE_CONFIG", raising=False)
    monkeypatch.setattr(serve, "make_engine", lambda: engine)
    monkeypatch.setattr(serve, "make_server", lambda config: parts)
    monkeypatch.setattr(serve, "create_app", application)
    monkeypatch.setattr(serve, "start_receive_dispatcher", lambda *a, **kw: dispatcher)
    result = CliRunner().invoke(
        cli,
        [
            "serve",
            "--landing-root",
            str(window_a.landing),
            "--pki-dir",
            str(root.parent.parent / "pki"),
        ],
    )
    assert result.exception is sentinel, (result.output, result.exception)
    parts.server.start.assert_called_once_with()
    parts.server.stop.return_value.wait.assert_called_once_with()
    parts.restore_service.start.assert_called_once_with()
    parts.restore_service.stop.assert_called_once_with()
    dispatcher.stop.assert_called_once_with()
    assert observed == [
        ("app", ("committing", "started", True)),
        ("grpc", ("aborted", "aborted", False)),
    ]
    assert _state(engine, identifier) == ("aborted", "aborted", False)
    assert _tree(root) == before
    assert _warnings(caplog, "aborted stranded grpc intake") == [
        f"aborted stranded grpc intake: intake_id={identifier}"
    ]
    assert _warnings(caplog, "stranded grpc intakes aborted") == [
        "stranded grpc intakes aborted: count=1"
    ]
    assert _activity(engine, identifier) == ("aborted", None)


def test_f4_commit_beats_landing_sweep(receive: Receive, monkeypatch: pytest.MonkeyPatch) -> None:
    service, context, request = receive
    identifier = request.intake_id
    root = service.config.landing_root / identifier
    _age(root / ".receiving.json", dt.datetime.now(dt.UTC) - dt.timedelta(days=2))
    monkeypatch.setattr(core, "_native", None)
    remove = shutil.rmtree
    move = store.compare_and_set_state
    sites: list[str] = []
    bag: dict[Path, bytes | None] = {}

    def commit(site: str) -> None:
        sites.append(site)
        assert len(sites) == 1
        _assert_whole_commit(receive, service.CommitIntake(request, context))
        bag.update(_tree(root))

    def before_remove(path: Any, *args: Any, **kwargs: Any) -> None:
        if path == root and not sites:
            commit("rmtree")
        remove(path, *args, **kwargs)

    def before_move(
        session: Session, intake_id: str, *, expect: str, update: store.GrpcIntakeState
    ) -> bool:
        if (intake_id, expect, update) == (identifier, "streaming", "aborted"):
            commit("CAS")
        return move(session, intake_id, expect=expect, update=update)

    monkeypatch.setattr(shutil, "rmtree", before_remove)
    monkeypatch.setattr(store, "compare_and_set_state", before_move)
    sweep_landing_once(service.config.landing_root, engine=service.config.engine)
    assert len(sites) == 1
    assert root.is_dir(), sites
    assert sites == ["CAS"]
    assert (root / "intake.json").is_file()
    assert _tree(root) == bag
    assert _state(service.config.engine, identifier) == ("committed", "started", True)
    with session_scope(service.config.engine) as session:
        row = store.get_intake(session, identifier)
        assert row is not None
        assert row.manifest_digest == request.manifest_digest


def _receive_records(engine: Engine) -> tuple[dict[str, Any], ...]:
    """Snapshot all three durable records of the single receive in c1_receive."""
    with session_scope(engine) as session:
        return tuple(
            dict(session.execute(select(model.__table__)).mappings().one())
            for model in (store.GrpcIntake, api_store.IdempotencyRecord, api_store.SourceClaim)
        )


def test_sweep_skips_upload_after_lease_renewal(
    c1_receive: Receive, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Pause after the renewal commits, while the marker still looks abandoned."""
    service, context, request = c1_receive
    engine, identifier = service.config.engine, request.intake_id
    root = service.config.landing_root / identifier
    marker = root / ".receiving.json"
    now = dt.datetime.now(dt.UTC)
    _age(marker, now - dt.timedelta(days=2))
    stale = marker.stat().st_mtime_ns
    _, intent, claim = _receive_records(engine)
    renewed, release = threading.Event(), threading.Event()
    renew = api_store.renew_device_intake_lease
    terminal = api_store.transition_device_intent_terminal
    outcomes: list[Any] = []
    renewals: list[str] = []

    def hold_renewal(*args: Any, **kwargs: Any) -> str:
        result = renew(*args, **kwargs)
        renewals.append(result)
        renewed.set()
        if not release.wait(30):
            pytest.fail("upload was not released")
        return result

    def upload() -> None:
        try:
            outcomes.append(_upload(service, context, request, "clip.mov", b"video"))
        except BaseException as exc:
            outcomes.append(exc)

    def finish_upload() -> None:
        release.set()
        worker.join(30)
        assert not worker.is_alive()
        [answer] = outcomes
        if isinstance(answer, BaseException):
            raise answer

    def before_terminal(*args: Any, **kwargs: Any) -> bool:
        # If cleanup reaches this point, let the client get its receipt between
        # the last eligibility check and the deletion that used to follow it.
        finish_upload()
        return terminal(*args, **kwargs)

    move = Mock(wraps=store.compare_and_set_state)
    monkeypatch.setattr(store, "compare_and_set_state", move)
    monkeypatch.setattr(api_store, "renew_device_intake_lease", hold_renewal)
    monkeypatch.setattr(api_store, "transition_device_intent_terminal", before_terminal)
    worker = threading.Thread(target=upload, daemon=True)
    worker.start()
    try:
        assert renewed.wait(30)
        records = _receive_records(engine)
        assert records[1]["last_heartbeat"] > intent["last_heartbeat"]
        assert records[2]["last_heartbeat"] > claim["last_heartbeat"]
        assert marker.stat().st_mtime_ns == stale
        sweep_landing_once(
            service.config.landing_root, engine=engine, activity=service.config.activity, now=now
        )
        held = _state(engine, identifier)
    finally:
        finish_upload()
    assert renewals == ["renewed"]
    [receipt] = outcomes
    assert isinstance(receipt, intake_pb2.FileReceipt)
    assert (receipt.relpath, receipt.received_bytes) == ("clip.mov", 5)
    assert root.is_dir(), (receipt, held)
    assert held == ("streaming", "started", True)
    move.assert_not_called()
    assert _receive_records(engine) == records
    assert marker.stat().st_mtime_ns > stale
    assert (root / "data" / "clip.mov").read_bytes() == b"video"
    assert receipt.server_sha256 in (root / "receive-receipts.jsonl").read_text()


def test_upload_refused_during_landing_sweep(
    c1_receive: Receive, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Try a single-chunk upload while the sweep is about to execute its CAS."""
    service, context, request = c1_receive
    engine, identifier = service.config.engine, request.intake_id
    root = service.config.landing_root / identifier
    marker = root / ".receiving.json"
    _age(marker, dt.datetime.now(dt.UTC) - dt.timedelta(days=2))
    move = store.compare_and_set_state
    answers: list[Any] = []
    after: list[tuple[Any, ...]] = []

    def snapshot() -> tuple[Any, ...]:
        return (
            _receive_records(engine),
            _tree(root),
            marker.stat().st_mtime_ns,
            service.progress_registry.snapshot(identifier),
        )

    before = snapshot()

    def before_move(
        session: Session, intake_id: str, *, expect: str, update: store.GrpcIntakeState
    ) -> bool:
        if (intake_id, expect, update) == (identifier, "streaming", "aborted"):
            try:
                answers.append(_upload(service, context, request, "clip.mov", b"video"))
            except grpc_cases._Abort as exc:
                answers.append((exc.code, exc.details))
            after.append(snapshot())
        return move(session, intake_id, expect=expect, update=update)

    receive_file = Mock(wraps=service._receive_file)
    monkeypatch.setattr(service, "_receive_file", receive_file)
    monkeypatch.setattr(store, "compare_and_set_state", before_move)
    sweep_landing_once(service.config.landing_root, engine=engine, activity=service.config.activity)
    assert answers == [(grpc.StatusCode.UNAVAILABLE, "receive is being cleaned up; retry")]
    assert after == [before]
    receive_file.assert_not_called()
    assert _state(engine, identifier) == ("aborted", "aborted", False)
    assert not root.exists()


@pytest.mark.parametrize("command", ["serve", "serve-grpc"])
def test_cli_shares_upload_activity_with_sweep(
    c1_receive: Receive, command: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    service, _, _ = c1_receive
    landing = service.config.landing_root
    module = serve if command == "serve" else grpc_cli
    stop = RuntimeError("reached landing sweep")
    make = Mock()
    sweep = Mock(side_effect=stop)
    monkeypatch.setattr(module, "make_engine", lambda: service.config.engine)
    monkeypatch.setattr(module, "make_server", make)
    monkeypatch.setattr(module, "start_sweep_loop", sweep)
    monkeypatch.setattr(serve, "create_app", Mock())
    monkeypatch.setattr(serve, "start_receive_dispatcher", Mock())
    result = CliRunner().invoke(
        cli, [command, "--landing-root", str(landing), "--pki-dir", str(landing.parent / "pki")]
    )
    assert result.exception is stop, (result.output, result.exception)
    make.assert_called_once()
    sweep.assert_called_once()
    assert "activity" in sweep.call_args.kwargs
    activity = sweep.call_args.kwargs["activity"]
    assert activity is not None
    assert make.call_args.args[0].activity is activity


@pytest.mark.parametrize("race", ["upload", "commit-rollback"])
def test_sweep_rechecks_receive_after_cas(
    c1_receive: Receive, monkeypatch: pytest.MonkeyPatch, race: str
) -> None:
    """Activity or a sentinel between selection and the write must undo the sweep's CAS."""
    service, context, request = c1_receive
    engine, identifier = service.config.engine, request.intake_id
    root = service.config.landing_root / identifier
    marker = root / ".receiving.json"
    if race == "commit-rollback":
        _upload(service, context, request, "clip.mov", b"video")
    now = dt.datetime.now(dt.UTC)
    _age(marker, now - dt.timedelta(days=2))
    move = store.compare_and_set_state
    snapshots: list[tuple[tuple[dict[str, Any], ...], dict[Path, bytes | None]]] = []

    def before_move(
        session: Session, intake_id: str, *, expect: str, update: store.GrpcIntakeState
    ) -> bool:
        if (intake_id, expect, update) == (identifier, "streaming", "aborted"):
            if race == "upload":
                _, intent, claim = _receive_records(engine)
                _upload(service, context, request, "clip.mov", b"video")
                _, renewed, owned = _receive_records(engine)
                assert renewed["last_heartbeat"] > intent["last_heartbeat"]
                assert owned["last_heartbeat"] > claim["last_heartbeat"]
                assert marker.stat().st_mtime > (now - dt.timedelta(days=1)).timestamp()
                assert not (root / "intake.json").exists()
            else:
                failure = Mock(side_effect=OSError("digest write failed"))
                monkeypatch.setattr(store, "set_committed_digest", failure)
                with pytest.raises(OSError, match="digest write failed"):
                    service.CommitIntake(request, context)
                failure.assert_called_once()
                assert (root / "intake.json").is_file()
                assert marker.stat().st_mtime < (now - dt.timedelta(days=1)).timestamp()
            assert (root / "data" / "clip.mov").read_bytes() == b"video"
            assert _state(engine, identifier) == ("streaming", "started", True)
            snapshots.append((_receive_records(engine), _tree(root)))
        return move(session, intake_id, expect=expect, update=update)

    monkeypatch.setattr(store, "compare_and_set_state", before_move)
    sweep_landing_once(service.config.landing_root, engine=engine, now=now)
    [(records, files)] = snapshots
    assert _state(engine, identifier) == ("streaming", "started", True)
    assert _receive_records(engine) == records
    assert _tree(root) == files


def _authorize(fixture: Receive, key: str) -> intake_pb2.StartIntakeRequest:
    service, context, _ = fixture
    grpc_cases._authorize_receive_intent(
        service.config.engine, key=key, device_id=context.device_id
    )
    return intake_pb2.StartIntakeRequest(
        idempotency_key=key,
        source_plan_digest="b" * 64,
        artifactclass="pre-archive-backup",
        source_kind="card",
    )


def _marker(root: Path, data: bytes, when: dt.datetime) -> None:
    root.mkdir(exist_ok=True)
    path = root / ".receiving.json"
    path.write_bytes(data)
    _age(path, when)


def test_sweep_worker_survives_non_utf8_name(
    c1_receive: Receive, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Run the actual worker target synchronously for two bounded ticks."""
    service, _, request = c1_receive
    landing = service.config.landing_root
    odd = landing / os.fsdecode(b"old-\xff")
    old = dt.datetime.now(dt.UTC) - dt.timedelta(days=2)
    _marker(odd, BAD, old)
    before = _tree(odd)
    temp = landing / request.intake_id / ".incoming" / ("a" * 32 + ".tmp")
    ticks: list[list[str]] = []

    def tick(*args: Any, **kwargs: Any) -> None:
        assert kwargs["activity"] is service.config.activity
        temp.write_bytes(b"partial")
        _age(temp, old)
        caplog.clear()
        sweep_landing_once(*args, **kwargs)
        assert not temp.exists()
        assert _tree(odd) == before
        ticks.append(_warnings(caplog, "landing sweep"))

    clock = Mock()
    clock.Event.return_value.wait.side_effect = [False, False, True]
    monkeypatch.setattr(server, "threading", clock)
    monkeypatch.setattr(server, "sweep_landing_once", tick)
    server.start_sweep_loop(landing, engine=service.config.engine, activity=service.config.activity)
    clock.Thread.return_value.start.assert_called_once_with()
    clock.Thread.call_args.kwargs["target"]()
    assert len(ticks) == 2
    for messages in ticks:
        [warning] = messages
        assert r"old-\xff" in warning
        warning.encode("utf-8")


def test_sweep_rolls_back_lookup_error_and_continues(
    c1_receive: Receive, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """An exception after one candidate's SQL write cannot affect another candidate."""
    service, _, request = c1_receive
    engine, landing = service.config.engine, service.config.landing_root
    root = landing / request.intake_id
    old = dt.datetime.now(dt.UTC) - dt.timedelta(days=2)
    _age(root / ".receiving.json", old)
    residue = landing / "no-row-grpc"
    _marker(residue, GRPC, old)
    records, files = _receive_records(engine), _tree(root)
    move = store.compare_and_set_state
    failures: list[str] = []

    def fail_lookup(
        session: Session, intake_id: str, *, expect: str, update: store.GrpcIntakeState
    ) -> bool:
        moved = move(session, intake_id, expect=expect, update=update)
        if moved:
            failures.append(intake_id)
            raise RuntimeError("intake lookup failed")
        return moved

    monkeypatch.setattr(store, "compare_and_set_state", fail_lookup)
    sweep_landing_once(landing, engine=engine)
    assert failures == [request.intake_id]
    assert _receive_records(engine) == records
    assert _tree(root) == files
    assert not residue.exists()
    [warning] = _warnings(caplog, "landing sweep")
    assert request.intake_id in warning


@pytest.mark.parametrize("native", [False, True], ids=["python", "native"])
@pytest.mark.parametrize("alias", ["sweep", "sweep-orphans"])
def test_sweep_reports_no_removals_for_stale_grpc(
    c1_receive: Receive, monkeypatch: pytest.MonkeyPatch, native: bool, alias: str
) -> None:
    """Both standalone aliases leave even an aborted gRPC receive to the server."""
    if native:
        assert vars(core)["_native"] is not None
    else:
        monkeypatch.setattr(core, "_native", None)
    service, _, request = c1_receive
    landing, identifier = service.config.landing_root, request.intake_id
    root = landing / identifier
    with session_scope(service.config.engine) as session:
        assert store.compare_and_set_state(
            session, identifier, expect="streaming", update="aborted"
        )
    _age(root / ".receiving.json", dt.datetime.now(dt.UTC) - dt.timedelta(days=2))
    assert not (root / "intake.json").exists()
    before = _tree(root)
    result = CliRunner().invoke(cli, ["receive", alias, "--landing", str(landing)])
    assert result.exit_code == 0, (result.exception, result.output)
    assert _tree(root) == before
    assert result.output == "(no receives removed)\n"


def test_server_sweep_state_table(
    c1_receive: Receive,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    tmp_path: Path,
) -> None:
    assert vars(core)["_native"] is not None
    service, context, request = c1_receive
    landing, engine = service.config.landing_root, service.config.engine
    now = dt.datetime.now(dt.UTC)
    old = now - dt.timedelta(days=2)
    expected: dict[str, State] = {}
    removals: set[str] = set()
    streaming: set[str] = set()
    for kind, marker in (("grpc", GRPC), ("bad", BAD)):
        for state in ("streaming", "committing", "committed", "aborted"):
            start = _authorize(c1_receive, f"{kind}-{state}")
            identifier = service.StartIntake(start, context).intake_id
            root = landing / identifier
            _marker(root, marker, old)
            (root / "data" / "clip").write_bytes(start.idempotency_key.encode())
            with session_scope(engine) as session:
                if state in {"committed", "committing"}:
                    assert store.compare_and_set_state(
                        session, identifier, expect="streaming", update="committing"
                    )
                    if state == "committed":
                        store.set_committed_digest(session, identifier, "a" * 64)
                elif state == "aborted":
                    assert store.compare_and_set_state(
                        session, identifier, expect="streaming", update="aborted"
                    )
            assert _state(engine, identifier) == (state, "started", True)
            if state in {"streaming", "aborted"}:
                removals.add(identifier)
            if state == "streaming":
                streaming.add(identifier)
                expected[identifier] = ("aborted", "aborted", False)
            else:
                expected[identifier] = (state, "started", True)

    for name, data in (("no-row-grpc", GRPC), ("no-row-bad", BAD)):
        _marker(landing / name, data, old)
        expected[name] = (None, None, False)
    removals.add("no-row-grpc")
    fresh = request.intake_id
    _marker(landing / fresh, GRPC, now)
    expected[fresh] = ("streaming", "started", True)
    complete = service.StartIntake(_authorize(c1_receive, "complete"), context).intake_id
    _marker(landing / complete, BAD, old)
    (landing / complete / "intake.json").write_bytes(b"{}")
    expected[complete] = ("streaming", "started", True)
    outside = tmp_path / "outside"
    _marker(outside, GRPC, old)
    link = landing / "link"
    link.symlink_to(outside, target_is_directory=True)
    before = {name: _tree(landing / name) for name in expected if name not in removals}
    target = _tree(outside)
    remove = shutil.rmtree
    at_removal: list[tuple[str, State]] = []

    def observe(path: Any, *args: Any, **kwargs: Any) -> None:
        name = Path(path).name
        if name in streaming:
            at_removal.append((name, _state(engine, name)))
        remove(path, *args, **kwargs)

    monkeypatch.setattr(shutil, "rmtree", observe)
    sweep_landing_once(landing, now=now, engine=service.config.engine)
    observed = {name: _state(engine, name) for name in expected}
    children = {entry.name for entry in landing.iterdir()}
    print("Streaming removals observed", at_removal)
    print("Lost protected folders", sorted(set(before) - children))
    assert (observed, children) == (expected, set(before) | {link.name})
    assert sorted(at_removal) == sorted((name, ("aborted", "aborted", False)) for name in streaming)
    assert {name: _tree(landing / name) for name in before} == before
    assert link.is_symlink()
    assert link.readlink() == outside
    assert _tree(outside) == target
    assert _warnings(caplog, "landing sweep") == [
        f"landing sweep kept unreadable receive marker without grpc intake: folder={landing / 'no-row-bad'}"
    ]
    assert _warnings(caplog, "incoming guard") == [f"incoming guard left a link in place: {link}"]


@pytest.mark.parametrize("native", [False, True], ids=["python", "native"])
def test_crate_sweep_skips_grpc_and_unreadable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, native: bool
) -> None:
    if native:
        module = vars(core)["_native"]
        assert module is not None
        loaded = Path(module.__file__).resolve()
        print(f"loaded native receive core {loaded}")
        assert loaded.is_relative_to(Path(__file__).resolve().parents[1])
    else:
        monkeypatch.setattr(core, "_native", None)
    now = dt.datetime(2026, 1, 3, tzinfo=dt.UTC)
    old = now - dt.timedelta(days=1)
    markers = {
        "grpc": GRPC,
        "malformed": BAD,
        "encoding": b'{"value":"\xff"}',
        "array": b"[]",
        "depth": b'{"nested":' + b"[" * 1500 + b"]" * 1500 + b"}",
        "ordinary": b"{}",
        "another": b'{"transport":"local"}',
        "fresh": b"{}",
        "complete": b"{}",
    }
    for name, marker in markers.items():
        _marker(tmp_path / name, marker, now if name == "fresh" else old)
    (tmp_path / "complete" / "intake.json").write_bytes(b"{}")
    survivors = {
        name: _tree(tmp_path / name) for name in markers if name not in {"another", "ordinary"}
    }
    result = core.sweep_orphans(tmp_path, now=now)
    assert result.removed == (tmp_path / "another", tmp_path / "ordinary")
    assert {path.name: _tree(path) for path in tmp_path.iterdir()} == survivors


def test_start_failure_after_commit_keeps_folder(
    c1_receive: Receive, monkeypatch: pytest.MonkeyPatch
) -> None:
    service, context, template = c1_receive
    start = _authorize(c1_receive, "resume-after-claim")
    real_start = service.progress_registry.start
    resume = Mock(wraps=service._assert_resume_request)
    monkeypatch.setattr(service, "_assert_resume_request", resume)
    creators: list[str] = []
    failure = RuntimeError("creator failed after resume committed")
    bag: dict[Path, bytes | None] = {}

    def fail_creator(intake_id: str, *, planned_bytes_total: int | None) -> None:
        creators.append(intake_id)
        monkeypatch.setattr(service.progress_registry, "start", real_start)
        assert _state(service.config.engine, intake_id) == ("streaming", "started", True)
        resumed = service.StartIntake(start, context)
        resume.assert_called_once()
        assert resumed.intake_id == intake_id
        request = intake_pb2.CommitIntakeRequest(
            intake_id=intake_id, receive_facts=template.receive_facts
        )
        for path, data in abort_commit.PAYLOADS.items():
            _upload(service, context, request, path, data)
        _assert_whole_commit((service, context, request), service.CommitIntake(request, context))
        bag.update(_tree(service.config.landing_root / intake_id))
        raise failure

    monkeypatch.setattr(service.progress_registry, "start", fail_creator)
    with pytest.raises(RuntimeError, match="creator failed") as caught:
        service.StartIntake(start, context)
    assert caught.value is failure
    [identifier] = creators
    root = service.config.landing_root / identifier
    assert root.is_dir()
    assert (root / "intake.json").is_file()
    assert _tree(root) == bag
    assert _state(service.config.engine, identifier) == ("committed", "started", True)


def test_start_failure_before_commit_removes_own_folder(
    c1_receive: Receive, monkeypatch: pytest.MonkeyPatch
) -> None:
    service, context, _ = c1_receive
    start = _authorize(c1_receive, "rollback-start")
    created: list[str] = []
    failure = RuntimeError("insert failed")

    def fail_insert(session: Session, *, intake_id: str, **kwargs: Any) -> None:
        created.append(intake_id)
        assert (service.config.landing_root / intake_id / ".receiving.json").is_file()
        assert (
            session.scalar(
                select(api_store.IdempotencyRecord.status).where(
                    api_store.IdempotencyRecord.intake_id == intake_id
                )
            )
            == "started"
        )
        raise failure

    monkeypatch.setattr(store, "insert_intake", fail_insert)
    with pytest.raises(RuntimeError, match="insert failed") as caught:
        service.StartIntake(start, context)
    assert caught.value is failure
    [identifier] = created
    assert not (service.config.landing_root / identifier).exists()
    with session_scope(service.config.engine) as session:
        assert store.get_intake(session, identifier) is None
        intent = session.scalars(
            select(api_store.IdempotencyRecord).where(
                api_store.IdempotencyRecord.idempotency_key == start.idempotency_key
            )
        ).one()
        assert intent.status == "authorized"
        assert intent.intake_id is None

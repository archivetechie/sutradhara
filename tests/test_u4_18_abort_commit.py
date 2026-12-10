"""U4-18: abort and commit arbitrate through durable state before removing payloads."""

import threading
from contextlib import contextmanager

import grpc
import pytest
from sqlalchemy import select

from sutradhara._proto import intake_pb2
from sutradhara.api import store as api_store
from sutradhara.catalog.session import session_scope
from sutradhara.grpc import assembly, store
from sutradhara.grpc import servicer as rpc
from tests.test_grpc_servicer import _Abort, _c1_upload
from tests.test_grpc_servicer import c1_receive as c1_receive

PAYLOADS = {"clip.mov": b"first video payload", "audio/track.wav": b"second audio payload"}


@pytest.fixture
def receive(c1_receive):
    """Populate the existing file-backed fixture with a station-shaped two-file commit."""
    service, context, request = c1_receive
    for relpath, payload in PAYLOADS.items():
        _c1_upload(service, context, request, relpath=relpath, payload=payload)
    return service, context, request


def _row(service, intake_id):
    with session_scope(service.config.engine) as session:
        return store.get_intake(session, intake_id)


def _intent(service, intake_id):
    with session_scope(service.config.engine) as session:
        return session.scalar(
            select(api_store.IdempotencyRecord.status).where(
                api_store.IdempotencyRecord.intake_id == intake_id
            )
        )


def _refusals(service, intake_id):
    with session_scope(service.config.engine) as session:
        return list(
            session.scalars(
                select(store.GrpcIntakeRefusal.code).where(
                    store.GrpcIntakeRefusal.intake_id == intake_id
                )
            )
        )


def _files(root):
    return {
        str(path.relative_to(root)): path.read_bytes() for path in root.rglob("*") if path.is_file()
    }


def _call(call):
    """Keep the RPC refusal inspectable alongside normal responses and thread errors."""
    try:
        return call()
    except _Abort as exc:
        return exc


def _assert_refused(answer, detail):
    assert isinstance(answer, _Abort), repr(answer)
    assert (answer.code, answer.details) == (grpc.StatusCode.FAILED_PRECONDITION, detail)


@contextmanager
def _held_commit(receive, monkeypatch, *, before_move=False):
    """Hold one commit with bounded events; always release, join, and expose its result."""
    service, context, request = receive
    entered = threading.Event()
    release = threading.Event()
    outcome = []
    target = store if before_move else assembly
    name = "compare_and_set_state" if before_move else "assemble_committed_bag"
    real = getattr(target, name)

    def held(*args, **kwargs):
        if not before_move or kwargs.get("update") == "committing":
            entered.set()
            assert release.wait(30), "commit hold timed out"
        return real(*args, **kwargs)

    def commit():
        try:
            outcome.append(service.CommitIntake(request, context))
        except BaseException as exc:
            outcome.append(exc)

    monkeypatch.setattr(target, name, held)
    thread = threading.Thread(target=commit, daemon=True)
    thread.start()
    try:
        assert entered.wait(30), f"commit did not reach hold: {outcome!r}"
        yield outcome
    finally:
        release.set()
        thread.join(30)
        assert not thread.is_alive(), "commit did not finish after release"
        assert len(outcome) == 1
        print(f"commit thread outcome: {outcome[0]!r}")
        if isinstance(outcome[0], BaseException) and not isinstance(outcome[0], _Abort):
            raise outcome[0]


def _assert_whole_commit(receive, answer):
    service, _context, request = receive
    assert not isinstance(answer, BaseException), repr(answer)
    assert answer.status == "verifying"
    row = _row(service, request.intake_id)
    assert row.state == "committed"
    assert row.manifest_digest == request.manifest_digest
    root = service.config.landing_root / request.intake_id
    for relpath, payload in PAYLOADS.items():
        assert (root / "data" / relpath).read_bytes() == payload
    for name in (
        "bagit.txt",
        "bag-info.txt",
        "manifest-sha256.txt",
        "tagmanifest-sha256.txt",
        "intake.json",
    ):
        assert (root / name).is_file(), name
    assert not (root / ".receiving.json").exists()
    assert _intent(service, request.intake_id) != "aborted"


def _abort_while_held(receive):
    """Assert the refusal and the entire folder snapshot before releasing the commit."""
    service, context, request = receive
    root = service.config.landing_root / request.intake_id
    before = _files(root)
    progress = service.progress_registry.snapshot(request.intake_id)
    assert progress is not None
    answer = _call(
        lambda: service.AbortIntake(
            intake_pb2.AbortIntakeRequest(intake_id=request.intake_id), context
        )
    )
    state = _row(service, request.intake_id).state
    print(f"before release: abort={answer!r}, state={state}, folder_exists={root.exists()}")
    _assert_refused(answer, "commit in progress")
    assert state == "committing"
    assert root.is_dir()
    assert _files(root) == before
    assert _intent(service, request.intake_id) == "started"
    assert _refusals(service, request.intake_id) == []
    assert service.progress_registry.snapshot(request.intake_id) == progress


def test_t1_abort_cannot_remove_running_commit(receive, monkeypatch):
    """An abort during assembly must leave the held commit's bytes and intent intact."""
    with _held_commit(receive, monkeypatch) as outcome:
        assert _row(receive[0], receive[2].intake_id).state == "committing"
        _abort_while_held(receive)
    _assert_whole_commit(receive, outcome[0])


def test_t3_newer_aborted_state_refuses_commit(receive, monkeypatch, caplog):
    """A winning external state write must prevent the final commit transaction."""
    service, _context, request = receive
    root = service.config.landing_root / request.intake_id
    with _held_commit(receive, monkeypatch) as outcome:
        assert _row(service, request.intake_id).state == "committing"
        with session_scope(service.config.engine) as session:
            store.set_state(session, request.intake_id, "aborted")
        assert _row(service, request.intake_id).state == "aborted"
    row = _row(service, request.intake_id)
    print(f"after release: state={row.state}, digest={row.manifest_digest!r}")
    _assert_refused(outcome[0], "intake is not committing")
    assert row.state == "aborted"
    assert row.manifest_digest is None
    assert row.committed_file_count is None
    assert row.readback_file_count is None
    assert row.commit_session is None
    assert (root / ".receiving.json").is_file()
    assert "receive rollback matched no row" in caplog.text


def test_t4_station_retry_then_abort_keeps_original_commit(receive, monkeypatch):
    """Replay the station's list, failed retry, and abort while attempt zero is held."""
    service, context, request = receive
    with _held_commit(receive, monkeypatch) as outcome:
        listed = service.ListIntakeFiles(
            intake_pb2.ListIntakeFilesRequest(intake_id=request.intake_id), context
        )
        assert {(item.relpath, item.server_sha256, item.bytes) for item in listed.files} == {
            (item.relpath, item.client_sha256, item.bytes) for item in request.files
        }
        _assert_refused(
            _call(lambda: service.CommitIntake(request, context)), "intake is not streaming"
        )
        _abort_while_held(receive)
    _assert_whole_commit(receive, outcome[0])


def _assert_aborted(receive):
    service, _context, request = receive
    row = _row(service, request.intake_id)
    assert row.state == "aborted"
    assert row.manifest_digest is None
    assert row.committed_file_count is None
    assert row.readback_file_count is None
    assert row.commit_session is None
    assert _intent(service, request.intake_id) == "aborted"
    assert not (service.config.landing_root / request.intake_id).exists()
    assert service.progress_registry.snapshot(request.intake_id) is None


def test_t2a_abort_before_commit_keeps_receive_aborted(receive):
    """A later commit cannot recreate the folder of a successfully aborted receive."""
    service, context, request = receive
    answer = service.AbortIntake(
        intake_pb2.AbortIntakeRequest(intake_id=request.intake_id), context
    )
    assert answer.status == "aborted"
    _assert_aborted(receive)
    _assert_refused(_call(lambda: service.CommitIntake(request, context)), "intake is aborted")
    _assert_aborted(receive)


def test_t2b_abort_wins_before_commit_conditional_move(receive, monkeypatch):
    """The commit's stale streaming snapshot cannot overwrite the abort's winning move."""
    service, context, request = receive
    with _held_commit(receive, monkeypatch, before_move=True) as outcome:
        assert _row(service, request.intake_id).state == "streaming"
        answer = service.AbortIntake(
            intake_pb2.AbortIntakeRequest(intake_id=request.intake_id), context
        )
        assert answer.status == "aborted"
        _assert_aborted(receive)
    _assert_refused(outcome[0], "intake is not streaming")
    _assert_aborted(receive)


def test_missing_row_at_final_commit_gets_guard_answer(receive, monkeypatch):
    """A missing row reaches the digest guard before either KeyError-raising count writer."""
    service, _context, request = receive
    with (
        _held_commit(receive, monkeypatch) as outcome,
        session_scope(service.config.engine) as session,
    ):
        session.delete(store.get_intake(session, request.intake_id))
    _assert_refused(outcome[0], "intake is not committing")
    assert _row(service, request.intake_id) is None
    assert (service.config.landing_root / request.intake_id / ".receiving.json").is_file()


@pytest.mark.parametrize("refusal_detail", [None, "name refused"])
def test_removal_failure_keeps_abort_durable_and_is_not_retried(
    receive, monkeypatch, refusal_detail
):
    """Removal sees committed state, intent and ledger; a later abort never removes again."""
    service, context, request = receive
    root = service.config.landing_root / request.intake_id
    before = _files(root)
    failure = OSError("removal failed")
    calls = []
    ledger = [] if refusal_detail is None else ["name_not_receivable"]

    def fail_remove(path):
        calls.append(path)
        assert path == root
        assert _row(service, request.intake_id).state == "aborted"
        assert _intent(service, request.intake_id) == "aborted"
        assert _refusals(service, request.intake_id) == ledger
        raise failure

    monkeypatch.setattr(rpc.shutil, "rmtree", fail_remove)
    with pytest.raises(OSError, match="removal failed") as caught:
        service._abort_intake(request.intake_id, context, refusal_detail=refusal_detail)
    assert caught.value is failure
    assert service.progress_registry.snapshot(request.intake_id) is not None
    assert _files(root) == before
    assert (
        service.AbortIntake(
            intake_pb2.AbortIntakeRequest(intake_id=request.intake_id), context
        ).status
        == "aborted"
    )
    assert calls == [root]
    assert _files(root) == before
    assert _refusals(service, request.intake_id) == ledger
    assert service.progress_registry.snapshot(request.intake_id) is None


@pytest.mark.parametrize("state", ["committing", "committed", "aborted", "missing"])
@pytest.mark.parametrize("refusal_detail", [None, "name refused"])
def test_abort_uses_current_state_after_stale_owned_snapshot(
    receive, monkeypatch, state, refusal_detail
):
    """A zero-match move decides from a fresh state read, without removing another call's folder."""
    service, context, request = receive
    root = service.config.landing_root / request.intake_id
    before = _files(root)
    snapshot = service._owned_row(request.intake_id, context)
    assert snapshot.state == "streaming"
    with session_scope(service.config.engine) as session:
        if state == "missing":
            session.delete(store.get_intake(session, request.intake_id))
        else:
            store.set_state(session, request.intake_id, state)
    monkeypatch.setattr(service, "_owned_row", lambda *_args: snapshot)
    progress = service.progress_registry.snapshot(request.intake_id)
    answer = _call(
        lambda: service._abort_intake(request.intake_id, context, refusal_detail=refusal_detail)
    )
    if state in {"aborted", "committing"}:
        assert answer.status == "aborted"
        assert service.progress_registry.snapshot(request.intake_id) is None
    else:
        _assert_refused(
            answer,
            {
                "committing": "commit in progress",
                "committed": "committed intake cannot be aborted",
                "missing": "intake is not streaming",
            }[state],
        )
        assert service.progress_registry.snapshot(request.intake_id) == progress
    if state == "committing":
        assert not root.exists()
    else:
        assert _files(root) == before
    row = _row(service, request.intake_id)
    assert (row.state if row else "missing") == ("aborted" if state == "committing" else state)
    assert _intent(service, request.intake_id) == (
        "aborted" if state == "committing" else "started"
    )
    assert _refusals(service, request.intake_id) == (
        ["name_not_receivable"]
        if state in {"aborted", "committing"} and refusal_detail is not None
        else []
    )


@contextmanager
def _fr1_commit_thread(receive, *releases):
    """Surface each commit result and always release its bounded test barriers."""
    service, context, request = receive
    outcome = []

    def commit():
        try:
            outcome.append(service.CommitIntake(request, context))
        except BaseException as exc:
            outcome.append(exc)

    thread = threading.Thread(target=commit, daemon=True)
    thread.start()
    try:
        yield thread, outcome
    finally:
        for release in releases:
            release.set()
        thread.join(60)
        assert not thread.is_alive(), "FR1 commit did not finish after release"
        assert len(outcome) == 1
        print(f"FR1 commit thread outcome: {outcome[0]!r}")


def _fr1_hold(entered, release):
    entered.set()
    assert release.wait(60), "FR1 commit hold timed out"


def test_t6_requested_abort_is_honoured_after_commit_exception(receive, monkeypatch):
    """The same assembly error escapes, but the pending abort releases the receive."""
    service, _context, request = receive
    entered, release = threading.Event(), threading.Event()
    failure = OSError("FR1 assembly failure")

    def fail_assembly(*_args, **_kwargs):
        _fr1_hold(entered, release)
        raise failure

    monkeypatch.setattr(assembly, "assemble_committed_bag", fail_assembly)
    with _fr1_commit_thread(receive, release) as (_thread, outcome):
        assert entered.wait(60), f"assembly hold not reached: {outcome!r}"
        _abort_while_held(receive)
    assert outcome[0] is failure
    print(f"after exception: state={_row(service, request.intake_id).state}")
    _assert_aborted(receive)
    assert _refusals(service, request.intake_id) == []


def test_t7_requested_abort_is_honoured_after_missing_receipt(receive, monkeypatch):
    """A refused abort followed by missing-file rollback must not request more uploads."""
    service, _context, request = receive
    ledger = service.config.landing_root / request.intake_id / "receive-receipts.jsonl"
    lines = ledger.read_text().splitlines()
    assert len(lines) == 2
    ledger.write_text(lines[1] + "\n")
    entered, release = threading.Event(), threading.Event()
    rollback = service._rollback_to_streaming

    def held_rollback(intake_id):
        _fr1_hold(entered, release)
        return rollback(intake_id)

    monkeypatch.setattr(service, "_rollback_to_streaming", held_rollback)
    with _fr1_commit_thread(receive, release) as (_thread, outcome):
        assert entered.wait(60), f"rollback hold not reached: {outcome!r}"
        _abort_while_held(receive)
    print(f"after missing receipt: state={_row(service, request.intake_id).state}")
    _assert_refused(outcome[0], "intake is aborted")
    _assert_aborted(receive)
    assert _refusals(service, request.intake_id) == []


def test_t8_stranded_committing_receive_can_be_aborted(receive):
    """A committing row without a running handler is recoverable by explicit abort."""
    service, context, request = receive
    with session_scope(service.config.engine) as session:
        assert store.compare_and_set_state(
            session, request.intake_id, expect="streaming", update="committing"
        )
    answer = _call(
        lambda: service.AbortIntake(
            intake_pb2.AbortIntakeRequest(intake_id=request.intake_id), context
        )
    )
    print(f"stranded abort: answer={answer!r}, state={_row(service, request.intake_id).state}")
    assert not isinstance(answer, BaseException), repr(answer)
    assert answer.status == "aborted"
    _assert_aborted(receive)
    assert _refusals(service, request.intake_id) == []


def test_t9_finishing_old_attempt_keeps_winning_retry_registered(receive, monkeypatch):
    """Attempt A's final cleanup must not unregister B after B wins the next move."""
    service, _context, request = receive
    a_assembly, a_release = threading.Event(), threading.Event()
    a_rolled_back, a_finish = threading.Event(), threading.Event()
    b_assembly, b_release = threading.Event(), threading.Event()
    real_assembly = assembly.assemble_committed_bag
    real_rollback = service._rollback_to_streaming
    assembly_calls = []
    failure = OSError("FR1 attempt A failure")

    def held_assembly(*args, **kwargs):
        assembly_calls.append(threading.current_thread())
        if len(assembly_calls) == 1:
            _fr1_hold(a_assembly, a_release)
            raise failure
        _fr1_hold(b_assembly, b_release)
        return real_assembly(*args, **kwargs)

    def held_rollback(intake_id):
        matched = real_rollback(intake_id)
        _fr1_hold(a_rolled_back, a_finish)
        return matched

    monkeypatch.setattr(assembly, "assemble_committed_bag", held_assembly)
    monkeypatch.setattr(service, "_rollback_to_streaming", held_rollback)
    with _fr1_commit_thread(receive, a_release, a_finish) as (a_thread, a_outcome):
        assert a_assembly.wait(60), f"A assembly hold not reached: {a_outcome!r}"
        a_release.set()
        assert a_rolled_back.wait(60), f"A rollback hold not reached: {a_outcome!r}"
        assert _row(service, request.intake_id).state == "streaming"
        with _fr1_commit_thread(receive, b_release) as (_b_thread, b_outcome):
            assert b_assembly.wait(60), f"B assembly hold not reached: {b_outcome!r}"
            assert _row(service, request.intake_id).state == "committing"
            a_finish.set()
            a_thread.join(60)
            assert not a_thread.is_alive(), "A did not finish while B was held"
            assert a_outcome == [failure]
            _abort_while_held(receive)
        _assert_whole_commit(receive, b_outcome[0])

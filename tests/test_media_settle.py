"""MEDIA-SETTLE: refusal matching, the shared projection and read-only watch.

All daemon answers are local fakes; these tests never create a live channel.
The incident text is retained verbatim so changes in wrapping cannot hide it.
"""

from __future__ import annotations

import datetime as dt
import uuid

import grpc
import pytest
from sqlalchemy.orm import Session

from sutradhara._proto import layer5_pb2 as pb
from sutradhara.archive_fanout import _project_copy_problems
from sutradhara.backend.remanence import RemanenceBackend
from sutradhara.catalog.session import create_all, make_engine
from sutradhara.jobs.reconcilers.conditions import record_condition, record_observation
from sutradhara.jobs.registry import ConditionProjection

HISTORICAL_REFUSAL = "sealed with no copy: transient-backend-failure: pool backup-tape: transient-backend-failure: Remanence OpenWriteSession at 'unix:/var/lib/remanence/rem.sock' failed: FAILED_PRECONDITION: open write session blocked by media-readiness fence operation=967041b1-5216-4152-827b-c8a765fecd77 library=DEC418146K_LL01 drive=0x0001 barcode=B10001L9 media_readiness_state=media_initializing: media initializing/calibrating on TEST UNIT READY sense 02/04/01; leave the cartridge in place and run `rem tape wait-ready --library DEC418146K_LL01 --resume 967041b1-5216-4152-827b-c8a765fecd77 --wait --json`"
OPERATION = "967041b1-5216-4152-827b-c8a765fecd77"
SECOND_OPERATION = "4a352b37-4631-4c45-982c-60a626fba6eb"
RAW_REFUSAL = HISTORICAL_REFUSAL[HISTORICAL_REFUSAL.index("Remanence OpenWriteSession") :]
# Synthetic: the active-fence format in Remanence's startup readiness module.
ACTIVE_REFUSAL = (
    "Remanence OpenWriteSession at 'unix:/var/lib/remanence/rem.sock' failed: "
    "FAILED_PRECONDITION: open write session is blocked by active media-readiness fence "
    f"mrq-test operation={SECOND_OPERATION} library=DEC418146K_LL01 drive=0x0001 "
    "barcode=B10001L9 state=media_initializing"
)


@pytest.fixture
def settle_engine():
    engine = make_engine("sqlite:///:memory:")
    create_all(engine)
    yield engine
    engine.dispose()


@pytest.mark.parametrize(
    ("text", "operation"),
    [(HISTORICAL_REFUSAL, OPERATION), (ACTIVE_REFUSAL, SECOND_OPERATION)],
    ids=["historical", "synthetic-active"],
)
@pytest.mark.parametrize("state", ["media_initializing", "becoming_ready"])
def test_media_settle_t1_matching_and_id(text, operation, state):
    from sutradhara.media_readiness import is_settling, settling_operation_id

    text = text.replace("media_initializing", state)
    assert is_settling(text)
    assert settling_operation_id(text) == operation
    assert settling_operation_id(text.replace(operation, operation.upper())) == operation


@pytest.mark.parametrize("state", ["media_initializing", "becoming_ready"])
def test_u11_b_t1_active_conflicts_use_first_operation(state):
    """Form C retains its first conflict's operation when several are listed."""
    from sutradhara.media_readiness import is_settling, settling_operation_id

    text = (
        "Remanence OpenWriteSession at 'unix:/var/lib/remanence/rem.sock' failed: "
        "FAILED_PRECONDITION: open write session blocked by active media-readiness fence "
        "library=DEC418146K_LL01 drive=0x0001 barcode=B10001L9: "
        f"operation={OPERATION} state={state} sense=02/04/01 "
        "drive=0x0001 barcode=B10001L9 quarantine=mrq-first; "
        f"operation={SECOND_OPERATION} state={state} "
        "drive=0x0001 barcode=B10001L9 quarantine=mrq-second; "
        "run `rem tape wait-ready --library DEC418146K_LL01 --wait --json`"
    )
    assert is_settling(text)
    assert settling_operation_id(text) == OPERATION


@pytest.mark.parametrize(
    "text",
    [
        (
            "Remanence write session at 'unix:/var/lib/remanence/rem.sock' failed: "
            "FAILED_PRECONDITION: local_source_path /srv/elsewhere/"
            f"media-readiness fence state=media_initializing operation={OPERATION}/b-0001.rem "
            "is not beneath any daemon.local_source_roots directory"
        ),
        (
            "Remanence write session at 'unix:/var/lib/remanence/rem.sock' failed: "
            "FAILED_PRECONDITION: cannot link local_source_path /var/lib/sutradhara/work/"
            f"media-readiness fence state=media_initializing operation={OPERATION}/b-0001.rem "
            "into the spool /var/lib/remanence/spool: Permission denied (os error 13)"
        ),
        (
            "Remanence write session at 'unix:/var/lib/remanence/rem.sock' failed: "
            "FAILED_PRECONDITION: local_source_path /srv/elsewhere/"
            "FAILED_PRECONDITION: open write session blocked by media-readiness fence "
            "state=becoming_ready/b-0001.rem is not beneath any daemon.local_source_roots directory"
        ),
        (
            "Remanence write session at 'unix:/var/lib/remanence/rem.sock' failed: "
            "RESOURCE_EXHAUSTED: append spool is full: /test/spool/"
            "FAILED_PRECONDITION: open write session blocked by media-readiness fence "
            "state=becoming_ready ran out of space after 262144 bytes of this object; "
            "no tape was written"
        ),
        (
            "no attempt landed FAILED_PRECONDITION: open write session blocked by "
            "media-readiness fence state=media_initializing"
        ),
        RAW_REFUSAL.replace("FAILED_PRECONDITION: ", "UNAVAILABLE: ").replace(
            "'unix:/var/lib/remanence/rem.sock'", "'x'"
        ),
    ],
    ids=[
        "outside-root",
        "link-denied",
        "status-in-path",
        "spool-path",
        "no-wrapper",
        "unavailable",
    ],
)
def test_u11_b_t2_only_daemon_fence_refusals_settle(text):
    """Quoted paths and status words cannot introduce a readiness refusal."""
    from sutradhara.media_readiness import is_settling, settling_operation_id

    assert not is_settling(text)
    assert settling_operation_id(text) is None


@pytest.mark.parametrize("first_settles", [True, False], ids=["first-fence", "first-other"])
def test_u11_b_t2_first_complete_wrapper_wins(first_settles):
    """Two complete wrappers: a settling first gives its own operation; a non-fence first never settles."""
    from sutradhara.media_readiness import is_settling, settling_operation_id

    fence = (
        "Remanence OpenWriteSession at 'unix:/var/lib/remanence/rem.sock' failed: "
        "FAILED_PRECONDITION: open write session blocked by media-readiness fence "
        "state=media_initializing operation={op} "
    )
    other = (
        "Remanence OpenWriteSession at 'unix:/var/lib/remanence/rem.sock' failed: "
        "UNAVAILABLE: connection refused; "
    )
    first = fence.format(op=OPERATION) if first_settles else other
    text = first + fence.format(op=SECOND_OPERATION)
    assert is_settling(text) is first_settles
    assert settling_operation_id(text) == (OPERATION if first_settles else None)


@pytest.mark.parametrize("text", [HISTORICAL_REFUSAL, ACTIVE_REFUSAL])
@pytest.mark.parametrize("state", ["transport_unknown", "timeout_unknown", "aborted_unknown"])
def test_media_settle_t1_other_states_are_not_settling(text, state):
    from sutradhara.media_readiness import is_settling, settling_operation_id

    text = text.replace("media_initializing", state)
    assert not is_settling(text)
    assert settling_operation_id(text) is None


@pytest.mark.parametrize(
    "suffix",
    ["", "operation=broken", f"operation=broken operation={OPERATION}", f"operation= {OPERATION}"],
)
def test_media_settle_t1_absent_or_invalid_first_id(suffix):
    from sutradhara.media_readiness import is_settling, settling_operation_id

    text = f"Remanence OpenWriteSession at 'x' failed: FAILED_PRECONDITION: open write session blocked by media-readiness fence state=media_initializing {suffix}"
    assert is_settling(text)
    assert settling_operation_id(text) is None
    assert not is_settling(f"state=media_initializing operation={OPERATION}")


@pytest.mark.parametrize("mixed", [False, True])
def test_media_settle_t2_projection(settle_engine, mixed):
    with Session(settle_engine) as session:
        settling = ConditionProjection(
            condition="backoff", reason="transient-backend-failure", message=RAW_REFUSAL
        )
        problems = {("batch", "pool-a"): settling}
        if mixed:
            problems[("batch", "pool-b")] = ConditionProjection(
                condition="backoff", reason="transient-backend-failure", message="ordinary refusal"
            )
        session.info["bundle_copy_problems"] = problems
        projection, pools = _project_copy_problems(session, "batch")
        assert projection is not None
        assert projection.reason == ("transient-backend-failure" if mixed else "media-settling")
        assert projection.message == RAW_REFUSAL + ("; ordinary refusal" if mixed else "")
        assert pools == (("pool-a", "pool-b") if mixed else ("pool-a",))


@pytest.mark.parametrize("blocked", [False, True])
def test_media_settle_t2_not_counted(settle_engine, blocked):
    from sutradhara.jobs.reconcilers.conditions import REASON_MEDIA_SETTLING

    with Session(settle_engine) as session:
        row = record_observation(
            session,
            domain="bundle_copy",
            target_key="batch",
            desired=True,
            observed_state="missing",
        )
        row.attempt_count = 2
        if blocked:
            row.condition, row.reason = "blocked", "old-reason"
            row.message, row.next_eligible_at = "parked", None
        for _ in range(3):
            before = dt.datetime.now(dt.UTC)
            record_condition(
                session,
                domain="bundle_copy",
                target_key="batch",
                condition="backoff",
                reason=REASON_MEDIA_SETTLING,
                message=RAW_REFUSAL,
            )
            assert row.attempt_count == 2
            if blocked:
                assert (row.condition, row.reason, row.message) == (
                    "blocked",
                    "old-reason",
                    "parked",
                )
                assert row.next_eligible_at is None
            else:
                assert (row.condition, row.reason, row.message) == (
                    "backoff",
                    "media-settling",
                    RAW_REFUSAL,
                )
                due = row.next_eligible_at.replace(tzinfo=dt.UTC)
                assert 48 <= (due - before).total_seconds() <= 72.1


class _WatchError(grpc.RpcError):
    def __init__(self, code):
        self._code = code

    def code(self):
        return self._code


class _Daemon:
    """A finite watch with observable request, timeout and cancellation."""

    def __init__(self, statuses=(), error=None):
        self.statuses = statuses
        self.error = error
        self.calls = []
        self.cancelled = False

    def WatchOperation(self, request, *, timeout):
        self.calls.append((request, timeout))
        return self

    def __iter__(self):
        yield from self.statuses
        if self.error is not None:
            raise _WatchError(self.error)

    def cancel(self):
        self.cancelled = True
        return True


@pytest.mark.parametrize(
    ("states", "error", "mismatch", "expected"),
    [
        ([pb.OPERATION_STATE_RUNNING, pb.OPERATION_STATE_SUCCEEDED], None, None, "ready"),
        ([pb.OPERATION_STATE_FAILED], None, None, "failed"),
        ([pb.OPERATION_STATE_CANCELLED], None, None, "failed"),
        ([pb.OPERATION_STATE_COMPLETION_UNKNOWN], None, None, "failed"),
        ([], grpc.StatusCode.NOT_FOUND, None, "not-found"),
        ([], grpc.StatusCode.UNAVAILABLE, None, "unanswered"),
        ([], grpc.StatusCode.DEADLINE_EXCEEDED, None, "unanswered"),
        ([pb.OPERATION_STATE_RUNNING], None, None, "unanswered"),
        ([], None, None, "unanswered"),
        ([pb.OPERATION_STATE_SUCCEEDED], None, "id", "unanswered"),
        ([pb.OPERATION_STATE_SUCCEEDED], None, "kind", "unanswered"),
    ],
)
def test_media_settle_t3_backend_mapping(states, error, mismatch, expected):
    operation = uuid.UUID(OPERATION).bytes
    statuses = [
        pb.OperationStatus(
            operation_id=uuid.UUID(SECOND_OPERATION).bytes if mismatch == "id" else operation,
            operation_kind="tape_closeout" if mismatch == "kind" else "media_readiness_wait",
            state=state,
        )
        for state in states
    ]
    daemon = _Daemon(statuses, error)
    backend = RemanenceBackend("fake", daemon=daemon)
    assert backend.media_readiness_outcome(OPERATION, timeout_s=123.5) == expected
    assert len(daemon.calls) == 1
    request, timeout = daemon.calls[0]
    assert request.operation_id == operation
    assert timeout == 123.5
    assert daemon.cancelled


def test_media_settle_t3_no_client():
    assert (
        RemanenceBackend("fixture").media_readiness_outcome(OPERATION, timeout_s=10) == "unanswered"
    )


def test_media_settle_t3_from_grpc_reuses_the_channel(monkeypatch):
    """Wire the new daemon stub without opening or probing any socket."""
    from sutradhara.backend import remanence

    channel = object()
    seen = []
    daemon = _Daemon(
        [
            pb.OperationStatus(
                operation_id=uuid.UUID(OPERATION).bytes,
                operation_kind="media_readiness_wait",
                state=pb.OPERATION_STATE_SUCCEEDED,
            )
        ]
    )
    monkeypatch.setattr(remanence.grpc, "insecure_channel", lambda *args, **kwargs: channel)

    def stub(shared):
        seen.append(shared)
        return object()

    def daemon_stub(shared):
        seen.append(shared)
        return daemon

    for name in (
        "CatalogStub",
        "WriteSessionServiceStub",
        "ReadSessionServiceStub",
        "LibraryServiceStub",
        "ReadPlanServiceStub",
    ):
        monkeypatch.setattr(remanence.layer5_pb2_grpc, name, stub)
    monkeypatch.setattr(remanence.layer5_pb2_grpc, "DaemonStub", daemon_stub)
    backend = RemanenceBackend.from_grpc("fake", "unix:/fake-media-settle.sock")
    assert backend.media_readiness_outcome(OPERATION, timeout_s=10) == "ready"
    assert seen == [channel] * 6
    assert daemon.cancelled


@pytest.mark.parametrize("code", [grpc.StatusCode.NOT_FOUND, grpc.StatusCode.DEADLINE_EXCEEDED])
def test_media_settle_t3_error_before_stream_creation(code):
    class Daemon:
        def WatchOperation(self, request, *, timeout):
            raise _WatchError(code)

    backend = RemanenceBackend("fake", daemon=Daemon())
    assert backend.media_readiness_outcome(OPERATION, timeout_s=10) == (
        "not-found" if code == grpc.StatusCode.NOT_FOUND else "unanswered"
    )

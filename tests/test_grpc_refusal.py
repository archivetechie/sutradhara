"""U4-S7: durable station refusals through real RPCs and the activity route."""

import datetime as dt
import json

import grpc
import pytest
from fastapi.testclient import TestClient
from sqlalchemy import event, select
from sqlalchemy.orm import Session

from sutradhara._proto import intake_pb2
from sutradhara.api import activity
from sutradhara.api import store as api_store
from sutradhara.catalog.session import session_scope
from sutradhara.grpc import servicer as rpc
from sutradhara.grpc import store
from sutradhara_receive import ReceiveError
from tests.api.conftest import auth_headers, make_api_app
from tests.test_grpc_servicer import _Abort, _c1_state, _c1_upload
from tests.test_grpc_servicer import c1_receive as c1_receive

NAME_DETAIL = (
    'cannot receive "Day 2 /clip.mov": the name "Day 2 " '
    "ends with a space, which Windows does not allow"
)
NAME_ATTENTION = {
    "code": "receive_refused",
    "reason": 'The archive cannot receive a name in this delivery: "Day 2 /clip.mov": '
    'the name "Day 2 " ends with a space, which Windows does not allow',
    "next_action": "Rename it on the source disk, then receive the delivery again. "
    "If the name looks right, ask the archive administrator.",
}
COMMIT_ATTENTION = {
    "code": "receive_refused",
    "reason": "The archive refused this delivery when it was complete.",
    "next_action": "Keep the source disk and ask the archive administrator.",
}


def _feed(service, monkeypatch):
    monkeypatch.setenv("SUTRA_RECEIVE_LANDING_ROOT", str(service.config.landing_root))
    client = TestClient(make_api_app(service.config.engine))
    response = client.get("/api/activity", headers=auth_headers("viewer"))
    assert response.status_code == 200, response.text
    return response.json()["intakes"][0]


def _ledger(service):
    with Session(service.config.engine) as session:
        return list(
            session.scalars(select(store.GrpcIntakeRefusal).order_by(store.GrpcIntakeRefusal.id))
        )


def _abort(service, context, request):
    service.AbortIntake(intake_pb2.AbortIntakeRequest(intake_id=request.intake_id), context)


def test_upload_name_refusal_is_durable_and_visible(c1_receive, monkeypatch):
    service, context, request = c1_receive
    before = dt.datetime.now(dt.UTC)
    with pytest.raises(_Abort) as caught:
        _c1_upload(service, context, request, relpath="Day 2 /clip.mov")
    assert (caught.value.code, caught.value.details) == (
        grpc.StatusCode.INVALID_ARGUMENT,
        NAME_DETAIL,
    )
    assert _c1_state(service, request.intake_id) == "aborted"
    assert not (service.config.landing_root / request.intake_id).exists()
    rows = _ledger(service)
    assert len(rows) == 1
    row = rows[0]
    assert (row.intake_id, row.code, row.detail) == (
        request.intake_id,
        "name_not_receivable",
        NAME_DETAIL,
    )
    assert before <= row.refused_at.replace(tzinfo=dt.UTC) <= dt.datetime.now(dt.UTC)
    with Session(service.config.engine) as session:
        assert session.scalar(select(api_store.IdempotencyRecord.status)) == "aborted"
    assert _feed(service, monkeypatch)["attention"] == NAME_ATTENTION


def test_station_abort_without_refusal(c1_receive, monkeypatch):
    service, context, request = c1_receive
    _abort(service, context, request)
    assert _ledger(service) == []
    assert _feed(service, monkeypatch)["attention"] is None


@pytest.mark.parametrize("kind", ["duplicate", "assembly", "digest"])
def test_commit_refusal_keeps_state_and_is_visible_after_abort(c1_receive, monkeypatch, kind):
    service, context, request = c1_receive
    _c1_upload(service, context, request)
    detail = "private checksum abc123 and /private/server/path"
    with monkeypatch.context() as patch:
        if kind == "duplicate":
            request.files.append(request.files[0])
            detail = "duplicate relpath: clip.mov"
        elif kind == "digest":
            request.manifest_digest = "0" * 64
            detail = "manifest_digest does not match commit files"
        else:

            def refuse(*args, **kwargs):
                raise ReceiveError(detail)

            patch.setattr(rpc.assembly, "assemble_committed_bag", refuse)
        for _ in range(2):
            with pytest.raises(_Abort) as caught:
                service.CommitIntake(request, context)
            assert caught.value.details == detail
            assert caught.value.code == (
                grpc.StatusCode.INVALID_ARGUMENT
                if kind == "duplicate"
                else grpc.StatusCode.FAILED_PRECONDITION
            )
            assert _c1_state(service, request.intake_id) == "streaming"
    rows = _ledger(service)
    assert [(r.code, r.detail) for r in rows] == [("commit_refused", detail)] * 2
    assert _feed(service, monkeypatch)["attention"] is None
    _abort(service, context, request)
    row = _feed(service, monkeypatch)
    assert row["attention"] == COMMIT_ATTENTION
    assert detail not in json.dumps(row)


def test_successful_retry_does_not_show_old_refusal(c1_receive, monkeypatch):
    service, context, request = c1_receive
    _c1_upload(service, context, request)
    digest = request.manifest_digest
    request.manifest_digest = "0" * 64
    with pytest.raises(_Abort):
        service.CommitIntake(request, context)
    request.manifest_digest = digest
    service.CommitIntake(request, context)
    assert _c1_state(service, request.intake_id) == "committed"
    assert len(_ledger(service)) == 1
    assert _feed(service, monkeypatch)["attention"] is None


@pytest.mark.parametrize("same_time", [False, True])
def test_latest_refusal_orders_by_time_then_id(c1_receive, monkeypatch, same_time):
    service, context, request = c1_receive
    stamp = dt.datetime.now(dt.UTC)
    # Insert the newer time first: greatest id alone must not choose the winner.
    records = [
        (stamp, "commit_refused", "private"),
        (
            stamp if same_time else stamp - dt.timedelta(seconds=1),
            "name_not_receivable",
            NAME_DETAIL,
        ),
    ]
    with session_scope(service.config.engine) as session:
        for when, code, detail in records:
            session.add(
                store.GrpcIntakeRefusal(
                    intake_id=request.intake_id, refused_at=when, code=code, detail=detail
                )
            )
            session.flush()
    _abort(service, context, request)
    assert _feed(service, monkeypatch)["attention"] == (
        NAME_ATTENTION if same_time else COMMIT_ATTENTION
    )


def test_marker_status_overrides_aborted_state(c1_receive, monkeypatch):
    service, context, request = c1_receive
    with pytest.raises(_Abort):
        _c1_upload(service, context, request, relpath="Day 2 /clip.mov")
    root = service.config.landing_root / request.intake_id
    root.mkdir()
    (root / "intake.verified.json").write_text(json.dumps({"status": "registered"}))
    row = _feed(service, monkeypatch)
    assert row["status"] == "verified"
    assert row["attention"] is None


def test_name_refusal_transaction_rolls_back_state_intent_and_ledger(c1_receive):
    service, context, request = c1_receive

    # The fault is triggered by the refusal insert, so a preceding state-only
    # transaction would leak an aborted state and be caught by the assertions.
    def fail_insert(session, flush_context, instances):
        if any(isinstance(row, store.GrpcIntakeRefusal) for row in session.new):
            raise RuntimeError("injected refusal insert failure")

    event.listen(Session, "before_flush", fail_insert)
    try:
        with pytest.raises(RuntimeError, match="injected refusal insert failure"):
            _c1_upload(service, context, request, relpath="Day 2 /clip.mov")
    finally:
        event.remove(Session, "before_flush", fail_insert)
    assert _c1_state(service, request.intake_id) == "streaming"
    assert _ledger(service) == []
    with Session(service.config.engine) as session:
        assert session.scalar(select(api_store.IdempotencyRecord.status)) == "started"


@pytest.mark.parametrize(
    ("code", "detail", "expected"),
    [
        ("name_not_receivable", NAME_DETAIL + "\nSECOND LINE MUST NOT APPEAR", NAME_ATTENTION),
        (
            "name_not_receivable",
            "",
            {**NAME_ATTENTION, "reason": "The archive cannot receive a name in this delivery."},
        ),
        (
            "name_not_receivable",
            "cannot receive unquoted",
            {
                **NAME_ATTENTION,
                "reason": "The archive cannot receive a name in this delivery: cannot receive unquoted",
            },
        ),
        ("commit_refused", "checksum abc123 /secret/server/path", COMMIT_ATTENTION),
    ],
)
def test_pure_refusal_formatter(code, detail, expected):
    assert activity._refusal_attention(code, detail) == expected

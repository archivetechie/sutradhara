"""Contract H4, window A: a server killed after ``intake.json`` and before the digest commits.

A child process runs ``CommitIntake`` and dies at the digest transaction; this process then
acts as the restarted server and checks what the contract promises for the intake it left.
"""

from __future__ import annotations

import datetime as dt
import os
import subprocess
import sys
import textwrap
from dataclasses import dataclass
from pathlib import Path

import grpc
import pytest
from fastapi.testclient import TestClient
from sqlalchemy import Engine, select

from sutradhara._proto import intake_pb2
from sutradhara.api import store as api_store
from sutradhara.catalog.models import ArtifactClassPolicyRecord, Intake
from sutradhara.catalog.session import create_all, make_engine, session_scope
from sutradhara.grpc import store as grpc_store
from sutradhara.grpc.assembly import manifest_digest
from sutradhara.grpc.server import sweep_landing_once
from sutradhara.grpc.servicer import GrpcIntakeConfig, IntakeServicer
from sutradhara.intake_watch import process_landing_once
from tests.api.conftest import make_api_app, post_headers, seed_artifactclass

WINDOW_A_EXIT = 86
DEVICE_ID = "mac-1"
FINGERPRINT = "AA" * 32
CARD_IDENTITY = "card-window-a"
ARTIFACTCLASS = "pre-archive-backup"

# The child is the server that dies: the digest transaction is replaced, in it only, by an exit.
_CHILD = textwrap.dedent(
    """
    import datetime as dt
    import os
    import sys
    from pathlib import Path

    from sutradhara._proto import intake_pb2
    from sutradhara.catalog.session import make_engine
    from sutradhara.grpc import store
    from sutradhara.grpc.servicer import GrpcIntakeConfig, IntakeServicer


    class Context:
        device_id = sys.argv[4]
        fingerprint = sys.argv[5]

        def abort(self, code, details):
            raise RuntimeError(f"child refused: {code} {details}")


    def window_a_end(*args, **kwargs):
        os._exit(int(sys.argv[6]))


    store.set_committed_digest = window_a_end
    engine = make_engine(f"sqlite:///{sys.argv[1]}")
    service = IntakeServicer(
        GrpcIntakeConfig(
            engine=engine,
            landing_root=Path(sys.argv[2]),
            validate_artifactclass=False,
            lease_renewal_floor=dt.timedelta(0),
        )
    )
    request = intake_pb2.CommitIntakeRequest.FromString(Path(sys.argv[3]).read_bytes())
    response = service.CommitIntake(request, Context())
    print(f"child returned: {response.status}")
    """
)


class _Abort(Exception):
    def __init__(self, code: grpc.StatusCode, details: str) -> None:
        super().__init__(details)
        self.code = code
        self.details = details


class _FakeContext:
    def __init__(self, device_id: str, fingerprint: str) -> None:
        self.device_id = device_id
        self.fingerprint = fingerprint

    def abort(self, code: grpc.StatusCode, details: str) -> None:
        raise _Abort(code, details)


@dataclass
class _WindowA:
    engine: Engine
    db_path: Path
    landing: Path
    context: _FakeContext
    service: IntakeServicer
    request: intake_pb2.CommitIntakeRequest
    first_key: str


def _begin_intent(engine: Engine, key: str) -> api_store.DeviceIntentDecision:
    """Ask for a receive of the same card under a fresh key, as the console would."""

    return api_store.begin_device_receive_intent(
        engine,
        operator_username="ada",
        device_id=DEVICE_ID,
        card_identity=CARD_IDENTITY,
        card_label="Card",
        idempotency_key=key,
        request_hash=f"hash-{key}",
        acknowledge_duplicate=False,
    )


def _servicer(engine: Engine, landing: Path) -> IntakeServicer:
    return IntakeServicer(
        GrpcIntakeConfig(
            engine=engine,
            landing_root=landing,
            validate_artifactclass=False,
            lease_renewal_floor=dt.timedelta(0),
        )
    )


def _start_and_upload(
    service: IntakeServicer, context: _FakeContext, key: str
) -> intake_pb2.CommitIntakeRequest:
    started = service.StartIntake(
        intake_pb2.StartIntakeRequest(
            idempotency_key=key,
            source_plan_digest="a" * 64,
            artifactclass=ARTIFACTCLASS,
            source_kind="card",
            label="Card",
        ),
        context,
    )
    request = intake_pb2.CommitIntakeRequest(
        intake_id=started.intake_id,
        receive_facts=intake_pb2.ReceiveFacts(
            canonicalization_version="receive-bagit-path-v2",
            skipped_count=0,
        ),
    )
    payload = b"video"
    receipt = service.UploadFile(
        iter(
            [
                intake_pb2.FileChunk(
                    intake_id=started.intake_id,
                    relpath="clip.mov",
                    data=payload,
                    offset=0,
                    file_size=len(payload),
                    is_last=True,
                )
            ]
        ),
        context,
    )
    request.files.append(
        intake_pb2.ManifestEntry(
            relpath="clip.mov", client_sha256=receipt.server_sha256, bytes=len(payload)
        )
    )
    request.manifest_digest = manifest_digest(request.files)
    return request


@pytest.fixture
def window_a(tmp_path: Path):
    """A file database, an obligated class, the card's authorisation, a start and an upload."""

    db_path = tmp_path / "c1.db"
    engine = make_engine(f"sqlite:///{db_path}")
    create_all(engine)
    seed_artifactclass(engine, ARTIFACTCLASS)
    with session_scope(engine) as session:
        policy = session.get(ArtifactClassPolicyRecord, ARTIFACTCLASS)
        assert policy is not None
        policy.handover_team_root = "/srv/seg-team"
        policy.handover_name_rule = "label-or-id"
        grpc_store.record_device_enrollment(
            session, device_id=DEVICE_ID, cert_fingerprint=FINGERPRINT, operator="ada"
        )
    first_key = "window-a-1"
    assert _begin_intent(engine, first_key).state == "authorized"
    landing = tmp_path / "landing"
    context = _FakeContext(DEVICE_ID, FINGERPRINT)
    service = _servicer(engine, landing)
    request = _start_and_upload(service, context, first_key)
    yield _WindowA(engine, db_path, landing, context, service, request, first_key)
    engine.dispose()


def _kill_in_window_a(window: _WindowA) -> subprocess.CompletedProcess[str]:
    """Run CommitIntake in a child server that dies where the digest transaction would write."""

    request_path = window.db_path.parent / "commit-request.bin"
    request_path.write_bytes(window.request.SerializeToString())
    return subprocess.run(
        [
            sys.executable,
            "-c",
            _CHILD,
            str(window.db_path),
            str(window.landing),
            str(request_path),
            DEVICE_ID,
            FINGERPRINT,
            str(WINDOW_A_EXIT),
        ],
        capture_output=True,
        text=True,
        timeout=300,
        check=False,
    )


def _watch_once(window: _WindowA):
    return process_landing_once(
        window.landing,
        engine=window.engine,
        settle_seconds=0,
        stable_polls=1,
        validation_attempts=1,
        use_lock=False,
        cloud_backend_name="none",
    )


def _row_state(engine: Engine, intake_id: str) -> str:
    with session_scope(engine) as session:
        row = grpc_store.get_intake(session, intake_id)
        assert row is not None
        return row.state


def _registered(engine: Engine, intake_id: str) -> bool:
    with session_scope(engine) as session:
        return session.get(Intake, intake_id) is not None


def _intents(engine: Engine) -> list[tuple[str, str]]:
    with session_scope(engine) as session:
        return [
            (record.idempotency_key, record.status)
            for record in session.scalars(
                select(api_store.IdempotencyRecord).order_by(api_store.IdempotencyRecord.id)
            )
        ]


def _card_claim_held(engine: Engine) -> bool:
    with session_scope(engine) as session:
        source_id = api_store.card_lease_source_id(CARD_IDENTITY)
        return session.get(api_store.SourceClaim, source_id) is not None


def _live_payloads(client: TestClient, intake_id: str) -> tuple[dict, list[dict]]:
    """Return the intake status payload and the device listing's entries for the intake."""

    status = client.get(f"/api/intake/{intake_id}/status", headers=post_headers("operator"))
    assert status.status_code == 200
    devices = client.get("/api/devices", headers=post_headers("operator"))
    assert devices.status_code == 200
    listed = [item for item in devices.json()["receives"] if item["intakeId"] == intake_id]
    return status.json(), listed


def _replay_refusal(window: _WindowA, service: IntakeServicer) -> tuple[grpc.StatusCode, str]:
    with pytest.raises(_Abort) as refused:
        service.CommitIntake(window.request, window.context)
    return refused.value.code, refused.value.details


def _watch_outcomes(window: _WindowA) -> dict[str, tuple[str, str | None]]:
    return {
        event.path.name: (event.event, event.reason)
        for event in _watch_once(window)
        if event.path is not None
    }


def _folder_listing(folder: Path) -> list[str]:
    return sorted(str(path.relative_to(folder)) for path in folder.rglob("*"))


def _step1_child_died_in_window_a(
    window: _WindowA, child: subprocess.CompletedProcess[str], folder: Path
) -> None:
    assert child.returncode == WINDOW_A_EXIT, child.stdout + child.stderr
    assert (folder / "intake.json").exists()
    assert (folder / ".receiving.json").exists()
    assert _row_state(window.engine, folder.name) == "committing"


def _step2_live_payloads_keep_disk(
    window: _WindowA, client: TestClient, restarted: IntakeServicer, intake_id: str
) -> None:
    status, listed = _live_payloads(client, intake_id)
    assert status["status"] == "committing"
    assert status["releaseSafe"] is False
    assert status["keepUntilHandover"] is True
    assert len(listed) == 1
    assert listed[0]["releaseSafe"] is False
    assert listed[0]["keepUntilHandover"] is True
    assert _replay_refusal(window, restarted) == (
        grpc.StatusCode.FAILED_PRECONDITION,
        "intake is not streaming",
    )


def _step3_watcher_holds(window: _WindowA, intake_id: str) -> None:
    assert _watch_outcomes(window)[intake_id] == ("intake-skipped", "active-receive")
    assert not _registered(window.engine, intake_id)


def _step3b_same_card_is_busy(window: _WindowA) -> None:
    """M1: the card's claim is fresh, so a new key for the same card is refused, unrecorded."""

    before = _intents(window.engine)
    assert _begin_intent(window.engine, "window-a-busy").state == "busy"
    assert _intents(window.engine) == before == [(window.first_key, "started")]


def _step4_age_reconciler_inputs(
    window: _WindowA, intake_id: str, folder: Path, old: dt.datetime
) -> None:
    """Age every input the orphan reconciler reads, after the last write into the folder."""

    with session_scope(window.engine) as session:
        intent = session.scalars(
            select(api_store.IdempotencyRecord).where(
                api_store.IdempotencyRecord.idempotency_key == window.first_key
            )
        ).one()
        intent.last_heartbeat = old
        row = grpc_store.get_intake(session, intake_id)
        assert row is not None
        row.updated_at = old
    stamp = old.timestamp()
    aged = [folder, folder / ".receiving.json", folder / "receive-receipts.jsonl"]
    aged.extend((folder / ".incoming").iterdir())
    for path in aged:
        os.utime(path, (stamp, stamp))


def _step4_orphan_aborted_and_held(
    window: _WindowA,
    client: TestClient,
    restarted: IntakeServicer,
    intake_id: str,
    folder: Path,
    now: dt.datetime,
) -> None:
    api_store.reconcile_device_receive_leases(window.engine, ttl=dt.timedelta(minutes=5))
    assert _row_state(window.engine, intake_id) == "aborted"
    assert _intents(window.engine) == [(window.first_key, "failed")]
    assert not _card_claim_held(window.engine)
    status, listed = _live_payloads(client, intake_id)
    assert status["status"] == "aborted"
    assert status["releaseSafe"] is False
    assert status["keepUntilHandover"] is True
    assert listed == []
    assert _replay_refusal(window, restarted) == (
        grpc.StatusCode.FAILED_PRECONDITION,
        "intake is aborted",
    )
    _step3_watcher_holds(window, intake_id)
    held = _folder_listing(folder)
    # Two days on, a sentinel-less receive this old would be swept; intake.json holds this one.
    sweep_landing_once(window.landing, now=now + dt.timedelta(days=2))
    assert folder.is_dir()
    assert _folder_listing(folder) == held
    for name in ("intake.json", ".receiving.json", "receive-receipts.jsonl", "data/clip.mov"):
        assert (folder / name).exists(), name


def _step5_resend_registers(
    window: _WindowA, restarted: IntakeServicer, first_id: str, folder: Path
) -> None:
    second_key = "window-a-2"
    assert _begin_intent(window.engine, second_key).state == "authorized"
    second = _start_and_upload(restarted, window.context, second_key)
    assert second.intake_id != first_id
    assert restarted.CommitIntake(second, window.context).status == "verifying"
    outcomes = _watch_outcomes(window)
    assert outcomes[second.intake_id][0] == "intake-registered"
    assert outcomes[first_id] == ("intake-skipped", "active-receive")
    assert _registered(window.engine, second.intake_id)
    assert not _registered(window.engine, first_id)
    assert folder.is_dir()


def test_c1_window_a_kill_keeps_disk_and_holds_folder(window_a: _WindowA, monkeypatch) -> None:
    """H4 window A: kept disk, held folder, aborted row, and a resend that registers."""

    monkeypatch.delenv("SUTRA_AGENT_BUNDLE_CONFIG", raising=False)
    intake_id = window_a.request.intake_id
    folder = window_a.landing / intake_id
    child = _kill_in_window_a(window_a)
    _step1_child_died_in_window_a(window_a, child, folder)
    # The API is built now, before any aging: building it runs the lease reconciler.
    client = TestClient(make_api_app(window_a.engine))
    restarted = _servicer(window_a.engine, window_a.landing)
    _step2_live_payloads_keep_disk(window_a, client, restarted, intake_id)
    _step3_watcher_holds(window_a, intake_id)
    _step3b_same_card_is_busy(window_a)
    now = dt.datetime.now(dt.UTC)
    _step4_age_reconciler_inputs(window_a, intake_id, folder, now - dt.timedelta(hours=1))
    _step4_orphan_aborted_and_held(window_a, client, restarted, intake_id, folder, now)
    _step5_resend_registers(window_a, restarted, intake_id, folder)

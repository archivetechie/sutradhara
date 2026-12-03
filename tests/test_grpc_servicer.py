"""Servicer and in-process gRPC flow tests for streaming intake."""

from __future__ import annotations

import datetime as dt
import errno
import hashlib
import json
import os
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import grpc
import pytest
from sqlalchemy import Engine, select

from sutradhara._proto import intake_pb2
from sutradhara.api import store as api_store
from sutradhara.catalog.models import Intake
from sutradhara.catalog.session import create_all, make_engine, session_scope
from sutradhara.grpc import servicer as servicer_module
from sutradhara.grpc import store
from sutradhara.grpc.assembly import manifest_digest
from sutradhara.grpc.progress import ReceiveProgressRegistry
from sutradhara.grpc.server import sweep_landing_once, validate_bind_address
from sutradhara.grpc.servicer import LEASE_LOST_DETAIL, GrpcIntakeConfig, IntakeServicer
from sutradhara.intake_watch import process_landing_once
from sutradhara_receive import ReceiveError
from tests.policy_helpers import seed_policy_rows


@pytest.fixture
def engine() -> Iterator[Engine]:
    eng = make_engine("sqlite:///:memory:")
    create_all(eng)
    seed_policy_rows(eng, "video-master")
    yield eng
    eng.dispose()


def test_servicer_start_upload_commit_watch_and_owner_check(engine: Engine, tmp_path: Path) -> None:
    fingerprint = "AA" * 32
    other_fingerprint = "BB" * 32
    with session_scope(engine) as session:
        store.record_device_enrollment(
            session,
            device_id="mac-1",
            cert_fingerprint=fingerprint,
            operator="ada",
        )
        store.record_device_enrollment(
            session,
            device_id="mac-2",
            cert_fingerprint=other_fingerprint,
            operator="other",
        )
    landing = tmp_path / "landing"
    payload = b"video"
    progress_registry = ReceiveProgressRegistry()
    servicer = IntakeServicer(
        GrpcIntakeConfig(
            engine=engine,
            landing_root=landing,
            validate_artifactclass=False,
            progress_registry=progress_registry,
        )
    )
    context = _FakeContext("mac-1", fingerprint)
    _authorize_receive_intent(engine, key="key-1", device_id="mac-1")

    start = servicer.StartIntake(
        intake_pb2.StartIntakeRequest(
            idempotency_key="key-1",
            artifactclass="video-master",
            source_kind="card",
            source_ref="card-a",
            label="Card A",
            source_plan_digest="a" * 64,
            planned_bytes_total=len(payload),
        ),
        context,
    )
    same = servicer.StartIntake(
        intake_pb2.StartIntakeRequest(
            idempotency_key="key-1",
            artifactclass="video-master",
            source_kind="card",
            source_ref="card-a",
            label="Card A",
            source_plan_digest="a" * 64,
            planned_bytes_total=len(payload),
        ),
        context,
    )
    assert same.intake_id == start.intake_id
    with session_scope(engine) as session:
        assert store.set_card_id(
            session,
            intake_id=start.intake_id,
            operator="ada",
            device_id="mac-1",
            card_id="card-key-1",
        )
    with pytest.raises(_Abort) as conflict:
        servicer.StartIntake(
            intake_pb2.StartIntakeRequest(
                idempotency_key="key-1",
                artifactclass="other-class",
                source_kind="card",
                source_plan_digest="a" * 64,
            ),
            context,
        )
    assert conflict.value.code == grpc.StatusCode.FAILED_PRECONDITION

    with pytest.raises(_Abort) as changed_source:
        servicer.StartIntake(
            intake_pb2.StartIntakeRequest(
                idempotency_key="key-1",
                artifactclass="video-master",
                source_kind="card",
                source_ref="card-a",
                label="Card A",
                source_plan_digest="b" * 64,
            ),
            context,
        )
    assert changed_source.value.code == grpc.StatusCode.FAILED_PRECONDITION
    assert "source changed" in changed_source.value.details

    receipt = servicer.UploadFile(
        iter(
            [
                intake_pb2.FileChunk(
                    intake_id=start.intake_id,
                    relpath="clip.mov",
                    data=payload,
                    offset=0,
                    is_last=False,
                    file_size=len(payload),
                ),
                intake_pb2.FileChunk(
                    intake_id=start.intake_id,
                    relpath="clip.mov",
                    offset=len(payload),
                    is_last=True,
                ),
            ]
        ),
        context,
    )
    assert receipt.server_sha256 == hashlib.sha256(payload).hexdigest()
    progress = progress_registry.snapshot(start.intake_id)
    assert progress is not None
    assert progress.bytes_received == 0
    assert progress.bytes_total == len(payload)
    assert progress.files == ()
    leftover = landing / start.intake_id / ".incoming" / "0123456789abcdef0123456789abcdef.tmp"
    leftover.write_bytes(b"partial")
    listed = servicer.ListIntakeFiles(
        intake_pb2.ListIntakeFilesRequest(intake_id=start.intake_id),
        context,
    )
    assert [item.relpath for item in listed.files] == ["clip.mov"]
    assert not leftover.exists()
    with pytest.raises(_Abort) as owner_error:
        servicer.ListIntakeFiles(
            intake_pb2.ListIntakeFilesRequest(intake_id=start.intake_id),
            _FakeContext("mac-2", other_fingerprint),
        )
    assert owner_error.value.code == grpc.StatusCode.PERMISSION_DENIED

    files = [
        intake_pb2.ManifestEntry(
            relpath="clip.mov",
            client_sha256=receipt.server_sha256,
            bytes=len(payload),
        )
    ]
    commit = servicer.CommitIntake(
        intake_pb2.CommitIntakeRequest(
            intake_id=start.intake_id,
            files=files,
            receive_facts=intake_pb2.ReceiveFacts(
                canonicalization_version="receive-bagit-path-v2",
                skipped_count=0,
                package_profile_version="",
            ),
            manifest_digest=manifest_digest(files),
        ),
        context,
    )
    assert commit.status == "verifying"
    assert progress_registry.snapshot(start.intake_id) is None
    assert not (landing / start.intake_id / ".receiving.json").exists()
    assert (
        servicer.GetIntakeStatus(
            intake_pb2.IntakeStatusRequest(intake_id=start.intake_id),
            context,
        ).status
        == "verifying"
    )

    events = process_landing_once(
        landing,
        engine=engine,
        settle_seconds=0,
        stable_polls=1,
        cache_root=tmp_path / "cache",
        use_lock=False,
    )
    assert [event.event for event in events] == ["intake-registered"]
    assert (landing / start.intake_id / "intake.verified.json").is_file()
    with session_scope(engine) as session:
        intake = session.get(Intake, start.intake_id)
        assert intake is not None
        assert intake.fixity_origin == "landed_read"
        assert intake.card_id == "card-key-1"
        assert intake.device_id == "mac-1"
        intent = session.scalars(
            select(api_store.IdempotencyRecord).where(
                api_store.IdempotencyRecord.intake_id == start.intake_id
            )
        ).one()
        assert intent.status == "committed"
        assert session.get(api_store.SourceClaim, intent.lease_source_id) is None


def test_servicer_rejects_leading_data_relpath_and_abort_after_commit(
    engine: Engine,
    tmp_path: Path,
) -> None:
    with session_scope(engine) as session:
        store.record_device_enrollment(
            session,
            device_id="mac-1",
            cert_fingerprint="AA" * 32,
            operator="ada",
        )
    servicer = IntakeServicer(
        GrpcIntakeConfig(
            engine=engine, landing_root=tmp_path / "landing", validate_artifactclass=False
        )
    )
    context = _FakeContext("mac-1", "AA" * 32)
    _authorize_receive_intent(engine, key="key-2", device_id="mac-1")
    start = servicer.StartIntake(
        intake_pb2.StartIntakeRequest(
            idempotency_key="key-2",
            artifactclass="video-master",
            source_kind="card",
            source_plan_digest="a" * 64,
        ),
        context,
    )
    with pytest.raises(_Abort) as rejected:
        servicer.UploadFile(
            iter(
                [
                    intake_pb2.FileChunk(
                        intake_id=start.intake_id,
                        relpath="data/clip.mov",
                        is_last=True,
                    )
                ]
            ),
            context,
        )
    assert rejected.value.code == grpc.StatusCode.INVALID_ARGUMENT


def test_start_intake_requires_authorized_http_intent(engine: Engine, tmp_path: Path) -> None:
    with session_scope(engine) as session:
        store.record_device_enrollment(
            session,
            device_id="mac-1",
            cert_fingerprint="AA" * 32,
            operator="ada",
        )
    servicer = IntakeServicer(
        GrpcIntakeConfig(
            engine=engine,
            landing_root=tmp_path / "landing",
            validate_artifactclass=False,
        )
    )

    with pytest.raises(_Abort) as missing:
        servicer.StartIntake(
            intake_pb2.StartIntakeRequest(
                idempotency_key="unlinked",
                artifactclass="video-master",
                source_kind="card",
                source_plan_digest="a" * 64,
            ),
            _FakeContext("mac-1", "AA" * 32),
        )

    assert missing.value.code == grpc.StatusCode.FAILED_PRECONDITION
    assert "authorized receive intent" in missing.value.details


def test_stream_activity_renews_lease_before_any_file_receipt(
    engine: Engine,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A single multi-TTL file must keep excluding a concurrent card receive."""

    clock = [dt.datetime(2026, 7, 10, tzinfo=dt.UTC)]
    monkeypatch.setattr(api_store, "_utcnow", lambda: clock[0])
    with session_scope(engine) as session:
        store.record_device_enrollment(
            session,
            device_id="mac-1",
            cert_fingerprint="AA" * 32,
            operator="ada",
        )
    decision = api_store.begin_device_receive_intent(
        engine,
        operator_username="ada",
        device_id="mac-1",
        card_identity="card-long",
        card_label="Long Card",
        idempotency_key="long-key",
        request_hash="long-hash",
        acknowledge_duplicate=False,
    )
    assert decision.state == "authorized"
    servicer = IntakeServicer(
        GrpcIntakeConfig(
            engine=engine,
            landing_root=tmp_path / "landing",
            validate_artifactclass=False,
            lease_renewal_floor=dt.timedelta(0),
        )
    )
    context = _FakeContext("mac-1", "AA" * 32)
    started = servicer.StartIntake(
        intake_pb2.StartIntakeRequest(
            idempotency_key="long-key",
            artifactclass="video-master",
            source_kind="card",
            source_plan_digest="a" * 64,
        ),
        context,
    )

    def chunks() -> Iterator[object]:
        yield intake_pb2.FileChunk(
            intake_id=started.intake_id,
            relpath="event.mov",
            data=b"a",
            offset=0,
            file_size=3,
        )
        for minutes, offset, data, is_last in (
            (20, 1, b"b", False),
            (40, 2, b"c", True),
        ):
            clock[0] = dt.datetime(2026, 7, 10, tzinfo=dt.UTC) + dt.timedelta(minutes=minutes)
            competing = api_store.begin_device_receive_intent(
                engine,
                operator_username="other",
                device_id="mac-2",
                card_identity="card-long",
                card_label="Long Card",
                idempotency_key=f"other-{minutes}",
                request_hash=f"other-hash-{minutes}",
                acknowledge_duplicate=False,
            )
            assert competing.state == "busy"
            yield intake_pb2.FileChunk(
                intake_id=started.intake_id,
                relpath="event.mov",
                data=data,
                offset=offset,
                is_last=is_last,
                file_size=3,
            )

    receipt = servicer.UploadFile(chunks(), context)

    assert receipt.received_bytes == 3
    assert receipt.server_sha256 == hashlib.sha256(b"abc").hexdigest()


def test_upload_aborts_when_source_lease_is_lost(
    engine: Engine,
    tmp_path: Path,
) -> None:
    """A resumed leaseless stream fails while preserving the replacement owner."""

    with session_scope(engine) as session:
        store.record_device_enrollment(
            session,
            device_id="mac-1",
            cert_fingerprint="AA" * 32,
            operator="ada",
        )
    _authorize_receive_intent(engine, key="lost-key", device_id="mac-1")
    servicer = IntakeServicer(
        GrpcIntakeConfig(
            engine=engine,
            landing_root=tmp_path / "landing",
            validate_artifactclass=False,
            lease_renewal_floor=dt.timedelta(0),
        )
    )
    context = _FakeContext("mac-1", "AA" * 32)
    started = servicer.StartIntake(
        intake_pb2.StartIntakeRequest(
            idempotency_key="lost-key",
            artifactclass="video-master",
            source_kind="card",
            source_plan_digest="a" * 64,
        ),
        context,
    )
    with session_scope(engine) as session:
        intent = session.scalars(
            select(api_store.IdempotencyRecord).where(
                api_store.IdempotencyRecord.idempotency_key == "lost-key"
            )
        ).one()
        assert intent.lease_source_id is not None
        lease_source_id = intent.lease_source_id
        old_claim = session.get(api_store.SourceClaim, lease_source_id)
        assert old_claim is not None
        session.delete(old_claim)
        session.flush()
        session.add(
            api_store.SourceClaim(
                source_id=lease_source_id,
                operator_username="other",
                idempotency_key="replacement-key",
                intake_id="replacement-intake",
            )
        )

    with pytest.raises(_Abort) as lost:
        servicer.UploadFile(
            iter(
                [
                    intake_pb2.FileChunk(
                        intake_id=started.intake_id,
                        relpath="clip.mov",
                        data=b"x",
                        offset=0,
                        is_last=True,
                        file_size=1,
                    )
                ]
            ),
            context,
        )

    assert lost.value.code == grpc.StatusCode.FAILED_PRECONDITION
    assert lost.value.details == LEASE_LOST_DETAIL
    with session_scope(engine) as session:
        intent = session.scalars(
            select(api_store.IdempotencyRecord).where(
                api_store.IdempotencyRecord.idempotency_key == "lost-key"
            )
        ).one()
        row = store.get_intake(session, started.intake_id)
        replacement = session.get(api_store.SourceClaim, lease_source_id)
        assert intent.status == "failed"
        assert row is not None
        assert row.state == "aborted"
        assert replacement is not None
        assert replacement.idempotency_key == "replacement-key"


def test_transient_lease_renewal_error_retries_without_aborting_upload(
    engine: Engine,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A DB renewal error is tolerated and the next chunk retries renewal."""

    with session_scope(engine) as session:
        store.record_device_enrollment(
            session,
            device_id="mac-1",
            cert_fingerprint="AA" * 32,
            operator="ada",
        )
    _authorize_receive_intent(engine, key="retry-renewal", device_id="mac-1")
    servicer = IntakeServicer(
        GrpcIntakeConfig(
            engine=engine,
            landing_root=tmp_path / "landing",
            validate_artifactclass=False,
            lease_renewal_floor=dt.timedelta(0),
        )
    )
    context = _FakeContext("mac-1", "AA" * 32)
    started = servicer.StartIntake(
        intake_pb2.StartIntakeRequest(
            idempotency_key="retry-renewal",
            artifactclass="video-master",
            source_kind="card",
            source_plan_digest="a" * 64,
        ),
        context,
    )
    original = api_store.renew_device_intake_lease
    calls = 0

    def flaky_renewal(*args, **kwargs):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise RuntimeError("temporary database outage")
        return original(*args, **kwargs)

    monkeypatch.setattr(api_store, "renew_device_intake_lease", flaky_renewal)
    receipt = servicer.UploadFile(
        iter(
            [
                intake_pb2.FileChunk(
                    intake_id=started.intake_id,
                    relpath="clip.mov",
                    data=b"a",
                    offset=0,
                    file_size=2,
                ),
                intake_pb2.FileChunk(
                    intake_id=started.intake_id,
                    relpath="clip.mov",
                    data=b"b",
                    offset=1,
                    is_last=True,
                    file_size=2,
                ),
            ]
        ),
        context,
    )

    assert calls == 2
    assert receipt.received_bytes == 2
    with session_scope(engine) as session:
        row = store.get_intake(session, started.intake_id)
        assert row is not None
        assert row.state == "streaming"


def test_start_intake_commits_stale_intent_expiry_before_rpc_abort(
    engine: Engine,
    tmp_path: Path,
) -> None:
    """The FAILED_PRECONDITION abort must not roll back stale lease cleanup."""

    with session_scope(engine) as session:
        store.record_device_enrollment(
            session,
            device_id="mac-1",
            cert_fingerprint="AA" * 32,
            operator="ada",
        )
    _authorize_receive_intent(engine, key="stale-key", device_id="mac-1")
    with session_scope(engine) as session:
        intent = session.scalars(
            select(api_store.IdempotencyRecord).where(
                api_store.IdempotencyRecord.idempotency_key == "stale-key"
            )
        ).one()
        stale = dt.datetime.now(dt.UTC) - dt.timedelta(hours=1)
        intent.last_heartbeat = stale
        assert intent.lease_source_id is not None
        claim = session.get(api_store.SourceClaim, intent.lease_source_id)
        assert claim is not None
        claim.last_heartbeat = stale
    servicer = IntakeServicer(
        GrpcIntakeConfig(
            engine=engine,
            landing_root=tmp_path / "landing",
            validate_artifactclass=False,
        )
    )

    with pytest.raises(_Abort) as rejected:
        servicer.StartIntake(
            intake_pb2.StartIntakeRequest(
                idempotency_key="stale-key",
                artifactclass="video-master",
                source_kind="card",
                source_plan_digest="a" * 64,
            ),
            _FakeContext("mac-1", "AA" * 32),
        )

    assert rejected.value.code == grpc.StatusCode.FAILED_PRECONDITION
    with session_scope(engine) as session:
        intent = session.scalars(
            select(api_store.IdempotencyRecord).where(
                api_store.IdempotencyRecord.idempotency_key == "stale-key"
            )
        ).one()
        assert intent.status == "failed"
        assert session.get(api_store.SourceClaim, intent.lease_source_id) is None


def test_abort_terminalizes_http_intent_and_releases_card_lease(
    engine: Engine,
    tmp_path: Path,
) -> None:
    with session_scope(engine) as session:
        store.record_device_enrollment(
            session,
            device_id="mac-1",
            cert_fingerprint="AA" * 32,
            operator="ada",
        )
    _authorize_receive_intent(engine, key="abort-key", device_id="mac-1")
    servicer = IntakeServicer(
        GrpcIntakeConfig(
            engine=engine,
            landing_root=tmp_path / "landing",
            validate_artifactclass=False,
        )
    )
    context = _FakeContext("mac-1", "AA" * 32)
    started = servicer.StartIntake(
        intake_pb2.StartIntakeRequest(
            idempotency_key="abort-key",
            artifactclass="video-master",
            source_kind="card",
            source_plan_digest="a" * 64,
        ),
        context,
    )

    response = servicer.AbortIntake(
        intake_pb2.AbortIntakeRequest(intake_id=started.intake_id),
        context,
    )

    assert response.status == "aborted"
    with session_scope(engine) as session:
        intent = session.scalars(
            select(api_store.IdempotencyRecord).where(
                api_store.IdempotencyRecord.idempotency_key == "abort-key"
            )
        ).one()
        assert intent.status == "aborted"
        assert session.get(api_store.SourceClaim, intent.lease_source_id) is None


def test_bind_validation_rejects_wildcard_and_public() -> None:
    validate_bind_address("127.0.0.1")
    validate_bind_address("100.81.52.26")
    with pytest.raises(ValueError, match="wildcard"):
        validate_bind_address("0.0.0.0")
    with pytest.raises(ValueError, match="loopback, LAN, or Tailscale"):
        validate_bind_address("8.8.8.8")


def test_server_sweep_removes_stale_receiving_and_incoming(tmp_path: Path) -> None:
    landing = tmp_path / "landing"
    stale = landing / "stale"
    active = landing / "active"
    stale_incoming = active / ".incoming"
    stale.mkdir(parents=True)
    stale_incoming.mkdir(parents=True)
    receiving = stale / ".receiving.json"
    receiving.write_text("{}", encoding="utf-8")
    temp = stale_incoming / "fedcba9876543210fedcba9876543210.tmp"
    temp.write_bytes(b"partial")
    old_time = (dt.datetime.now(dt.UTC) - dt.timedelta(hours=25)).timestamp()
    os.utime(receiving, (old_time, old_time))
    os.utime(temp, (old_time, old_time))

    sweep_landing_once(landing)

    assert not stale.exists()
    assert stale_incoming.is_dir()
    assert not temp.exists()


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


def _authorize_receive_intent(engine: Engine, *, key: str, device_id: str) -> None:
    """Create the REST authorization that the proto-unchanged StartIntake consumes."""

    decision = api_store.begin_device_receive_intent(
        engine,
        operator_username="ada",
        device_id=device_id,
        card_identity=f"card-{key}",
        card_label="Card",
        idempotency_key=key,
        request_hash=f"hash-{key}",
        acknowledge_duplicate=False,
    )
    assert decision.state == "authorized"


def test_validate_card_id_accepts_real_agent_volume_ids() -> None:
    """The Rust agent derives ids like ``volume:<uuid>``; the colon must pass
    every ingress validator or the first card snapshot kills the device stream
    (2026-07-10 diff-gate blocker)."""
    from sutradhara.grpc.registry import validate_card_id

    for card_id in ("volume:9AA5-66F8", "volume:abcdef012345abcdef012345", "volume:test"):
        assert validate_card_id(card_id) == card_id


@pytest.fixture
def c1_receive(tmp_path: Path):
    """Use a file database so independent writers observe durable RPC boundaries."""
    eng = make_engine(f"sqlite:///{tmp_path / 'c1.db'}")
    create_all(eng)
    fingerprint = "AA" * 32
    with session_scope(eng) as session:
        store.record_device_enrollment(
            session, device_id="mac-1", cert_fingerprint=fingerprint, operator="ada"
        )
    _authorize_receive_intent(eng, key="c1", device_id="mac-1")
    service = IntakeServicer(
        GrpcIntakeConfig(
            engine=eng,
            landing_root=tmp_path / "landing",
            validate_artifactclass=False,
            lease_renewal_floor=dt.timedelta(0),
        )
    )
    context = _FakeContext("mac-1", fingerprint)
    started = service.StartIntake(
        intake_pb2.StartIntakeRequest(
            idempotency_key="c1",
            source_plan_digest="a" * 64,
            artifactclass="pre-archive-backup",
            source_kind="card",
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
    yield service, context, request
    eng.dispose()


def _c1_upload(service, context, request, relpath="clip.mov", payload=b"video"):
    receipt = service.UploadFile(
        iter(
            [
                intake_pb2.FileChunk(
                    intake_id=request.intake_id,
                    relpath=relpath,
                    data=payload,
                    offset=0,
                    file_size=len(payload),
                    is_last=True,
                )
            ]
        ),
        context,
    )
    item = intake_pb2.ManifestEntry(
        relpath=relpath, client_sha256=receipt.server_sha256, bytes=len(payload)
    )
    request.files.append(item)
    request.manifest_digest = manifest_digest(request.files)
    return receipt


def _c1_state(service, intake_id):
    with session_scope(service.config.engine) as session:
        return store.get_intake(session, intake_id).state


def _cpd_upload_package(c1_receive, tmp_path, *, wrong_tar=False, stored_member_path=None):
    """Upload a collision-shaped package and attach the source package's index."""
    from sutradhara_receive import PACKAGE_PROFILE_VERSION, plan_payload_units

    service, context, request = c1_receive
    source = tmp_path / "source"
    for relpath, payload in (("a/b.app", b"AAAA"), ("a_b.app", b"BBBB")):
        contents = source / relpath / "Contents"
        contents.mkdir(parents=True)
        (contents / "x").write_bytes(payload)

    packages = {}
    for unit in plan_payload_units(source).units:
        tar_bytes = b"".join(unit.byte_chunks(1024))
        index = unit.package_index(hashlib.sha256(tar_bytes).hexdigest())
        assert index is not None
        packages[unit.relpath] = (tar_bytes, index)
    own_tar, index = packages["a/b.app.tar"]
    other_tar, other_index = packages["a_b.app.tar"]
    assert len(own_tar) == len(other_tar)
    assert index["sha256"] != other_index["sha256"]
    receipt = _c1_upload(
        service,
        context,
        request,
        relpath="a/b.app.tar",
        payload=other_tar if wrong_tar else own_tar,
    )
    request.receive_facts.package_profile_version = PACKAGE_PROFILE_VERSION
    if stored_member_path is not None:
        index["stored_member_path"] = stored_member_path
    package = intake_pb2.PackageIndex(
        logical_member_path=index["logical_member_path"],
        stored_member_path=index["stored_member_path"],
        sha256=index["sha256"],
    )
    for member in index["members"]:
        entry = package.members.add(
            member=member["member"], type=member["type"], length=member["length"]
        )
        for field in ("sha256", "data_offset", "linkname"):
            value = member.get(field)
            if value is not None:
                setattr(entry, field, value)
    request.package_indexes.append(package)
    return index["sha256"], receipt.server_sha256


def test_cpd_commit_refuses_mismatched_package_digest(c1_receive, tmp_path):
    """A receipt matching the wrong tar must not let Commit publish tag files."""
    service, context, request = c1_receive
    package_digest, manifest_sha256 = _cpd_upload_package(c1_receive, tmp_path, wrong_tar=True)

    with pytest.raises(_Abort) as caught:
        service.CommitIntake(request, context)

    assert caught.value.code == grpc.StatusCode.FAILED_PRECONDITION
    assert "a/b.app.tar" in caught.value.details
    assert package_digest in caught.value.details
    assert manifest_sha256 in caught.value.details
    assert _c1_state(service, request.intake_id) == "streaming"
    root = service.config.landing_root / request.intake_id
    for tag in (
        "package-index.json",
        "manifest-sha256.txt",
        "bag-info.txt",
        "bagit.txt",
        "tagmanifest-sha256.txt",
        "intake.json",
    ):
        assert not (root / tag).exists()


def test_cpd_commit_refuses_package_without_manifest_line(c1_receive, tmp_path):
    """An index referring to an unlisted stored path is refused before writing."""
    service, context, request = c1_receive
    _cpd_upload_package(c1_receive, tmp_path, stored_member_path="never/uploaded.app.tar")

    with pytest.raises(_Abort) as caught:
        service.CommitIntake(request, context)

    assert caught.value.code == grpc.StatusCode.FAILED_PRECONDITION
    assert "never/uploaded.app.tar" in caught.value.details
    assert "no manifest line" in caught.value.details
    assert _c1_state(service, request.intake_id) == "streaming"
    root = service.config.landing_root / request.intake_id
    for tag in (
        "package-index.json",
        "manifest-sha256.txt",
        "bag-info.txt",
        "bagit.txt",
        "tagmanifest-sha256.txt",
        "intake.json",
    ):
        assert not (root / tag).exists()


def test_cpd_commit_accepts_matching_package_digest(c1_receive, tmp_path):
    """Matching stored-path digests still produce a valid committed receive bag."""
    from sutradhara_receive import validate_bag

    service, context, request = c1_receive
    _cpd_upload_package(c1_receive, tmp_path)

    assert service.CommitIntake(request, context).status == "verifying"
    assert _c1_state(service, request.intake_id) == "committed"
    assert validate_bag(service.config.landing_root / request.intake_id).valid


class _C1Interrupt(BaseException):
    """Exercise the commit guarantee beyond ordinary Exception subclasses."""


@pytest.mark.parametrize(
    "fault",
    [
        "receipts",
        "assembly",
        "digest-body",
        "digest-exit",
        "base-exception",
        "receive-error",
        "rollback-error",
        "newer-aborted",
        "newer-committed",
        "missing-error",
        "missing-zero",
        "missing-ok",
        "cas-refusal",
        "post-digest",
    ],
)
def test_c1_commit_rollback_boundary(c1_receive, monkeypatch, caplog, fault):
    """Rollback owns only the successfully acquired, not-yet-durable commit span."""
    service, context, request = c1_receive
    _c1_upload(service, context, request)
    root = service.config.landing_root / request.intake_id
    original = (
        _C1Interrupt("c1 interrupt") if fault == "base-exception" else OSError(errno.EIO, fault)
    )
    rollback_error = OSError(errno.EIO, "rollback failed")
    rollback = service._rollback_to_streaming
    calls = []
    digest_sessions = []

    def counted_rollback(intake_id):
        calls.append(intake_id)
        if fault == "digest-exit":
            assert digest_sessions
            assert not digest_sessions[0].in_transaction()
            # A second writer must succeed before rollback opens its transaction.
            with session_scope(service.config.engine) as session:
                row = store.get_intake(session, intake_id)
                row.updated_at = dt.datetime.now(dt.UTC)
        if fault in {"rollback-error", "missing-error"}:
            raise rollback_error
        if fault == "missing-zero":
            return False
        return rollback(intake_id)

    def fail(*args, **kwargs):
        raise original

    def assembly_fail(*args, **kwargs):
        if fault.startswith("newer-"):
            with session_scope(service.config.engine) as session:
                store.set_state(session, request.intake_id, fault.removeprefix("newer-"))
        raise ReceiveError("c1 assembly verdict")

    with monkeypatch.context() as patch:
        patch.setattr(service, "_rollback_to_streaming", counted_rollback)
        if fault == "receipts":
            patch.setattr(servicer_module, "_read_receipts", fail)
        elif fault in {"assembly", "base-exception"}:
            patch.setattr(servicer_module.assembly, "assemble_committed_bag", fail)
        elif fault in {"receive-error", "rollback-error", "newer-aborted", "newer-committed"}:
            patch.setattr(servicer_module.assembly, "assemble_committed_bag", assembly_fail)
        elif fault == "digest-body":
            patch.setattr(store, "set_committed_digest", fail)
        elif fault == "digest-exit":
            real_factory = servicer_module.make_session_factory
            real_set_digest = store.set_committed_digest

            def set_digest(session, *args):
                real_set_digest(session, *args)
                session.info["c1_digest"] = True

            class Factory:
                def __init__(self, engine):
                    self.factory = real_factory(engine)

                def __call__(self):
                    return self.factory()

                @contextmanager
                def begin(self):
                    with self.factory.begin() as session:
                        yield session
                        if session.info.get("c1_digest"):
                            digest_sessions.append(session)
                            raise original

            patch.setattr(store, "set_committed_digest", set_digest)
            patch.setattr(servicer_module, "make_session_factory", Factory)
        elif fault.startswith("missing-"):
            (root / "receive-receipts.jsonl").unlink()
        elif fault == "cas-refusal":
            with session_scope(service.config.engine) as session:
                store.set_state(session, request.intake_id, "committing")
        elif fault == "post-digest":
            unlink = Path.unlink

            def fail_unlink(path, *args, **kwargs):
                if path == root / ".receiving.json":
                    raise original
                return unlink(path, *args, **kwargs)

            patch.setattr(Path, "unlink", fail_unlink)
        caught = None
        response = None
        try:
            response = service.CommitIntake(request, context)
        except BaseException as exc:
            caught = exc

    if fault.startswith("newer-"):
        assert _c1_state(service, request.intake_id) == fault.removeprefix("newer-")
    elif fault not in {
        "rollback-error",
        "missing-error",
        "missing-zero",
        "cas-refusal",
        "post-digest",
    }:
        assert _c1_state(service, request.intake_id) == "streaming"
    if fault in {"receive-error", "rollback-error", "newer-aborted", "newer-committed"}:
        assert isinstance(caught, _Abort)
        assert (caught.code, caught.details) == (
            grpc.StatusCode.FAILED_PRECONDITION,
            "c1 assembly verdict",
        )
    elif fault in {"cas-refusal", "missing-zero"}:
        assert isinstance(caught, _Abort)
        assert (caught.code, caught.details) == (
            grpc.StatusCode.FAILED_PRECONDITION,
            "intake is not streaming",
        )
    elif fault == "missing-ok":
        assert caught is None
        assert response.status == "streaming"
        assert list(response.reupload_relpaths) == ["clip.mov"]
    else:
        assert caught is (rollback_error if fault == "missing-error" else original)
    if fault in {
        "rollback-error",
        "missing-error",
        "missing-zero",
        "newer-aborted",
        "newer-committed",
    }:
        assert request.intake_id in caplog.text
        assert "rollback" in caplog.text
    assert len(calls) == (0 if fault in {"cas-refusal", "post-digest"} else 1)
    assert (root / ".receiving.json").exists()
    if fault == "post-digest":
        assert _c1_state(service, request.intake_id) == "committed"
    if fault in {
        "receipts",
        "assembly",
        "digest-body",
        "digest-exit",
        "base-exception",
        "receive-error",
    }:
        assert service.CommitIntake(request, context).status == "verifying"


@pytest.mark.parametrize(
    "state", ["streaming", "committing", "same", "verified", "conflict", "aborted", "in-flight"]
)
def test_c1_commit_replay_by_starting_state(c1_receive, monkeypatch, state):
    """Replay clears receiving hints and keeps the existing wire refusal vocabulary."""
    service, context, request = c1_receive
    _c1_upload(service, context, request)
    root = service.config.landing_root / request.intake_id
    if state in {"same", "verified", "conflict"}:
        service.CommitIntake(request, context)
        (root / ".receiving.json").write_text("{}")
        if state == "verified":
            (root / "intake.verified.json").write_text("{}")
        elif state == "conflict":
            request.manifest_digest = "f" * 64
    elif state in {"committing", "aborted"}:
        with session_scope(service.config.engine) as session:
            store.set_state(session, request.intake_id, state)
    elif state == "in-flight":
        service._runtime_for(request.intake_id).in_flight = 1
    calls = []
    rollback = service._rollback_to_streaming

    def counted(intake_id):
        calls.append(intake_id)
        return rollback(intake_id)

    monkeypatch.setattr(service, "_rollback_to_streaming", counted)
    refusals = {
        "committing": "intake is not streaming",
        "aborted": "intake is aborted",
        "conflict": "manifest digest conflict",
        "in-flight": "upload in flight",
    }
    if state in refusals:
        with pytest.raises(_Abort) as exc:
            service.CommitIntake(request, context)
        assert exc.value.code == grpc.StatusCode.FAILED_PRECONDITION
        assert exc.value.details == refusals[state]
        assert (root / ".receiving.json").exists()
    else:
        result = service.CommitIntake(request, context)
        assert not (root / ".receiving.json").exists()
        assert result.status == ("verified" if state == "verified" else "verifying")
        assert service.progress_registry.snapshot(request.intake_id) is None
    assert calls == []


def _c1_torn_ledger(c1_receive):
    service, context, request = c1_receive
    _c1_upload(service, context, request, "a.mov", b"first")
    _c1_upload(service, context, request, "b.mov", b"second")
    path = service.config.landing_root / request.intake_id / "receive-receipts.jsonl"
    complete = path.read_bytes()
    first, second = complete.splitlines(keepends=True)
    old = first + second[:20]
    path.write_bytes(old)
    return path, complete, old


def test_c1_torn_receipt_tail(c1_receive):
    """Only complete receipts authorize commit; reupload repairs the published ledger."""
    service, context, request = c1_receive
    path, complete, _ = _c1_torn_ledger(c1_receive)
    listed = service.ListIntakeFiles(
        intake_pb2.ListIntakeFilesRequest(intake_id=request.intake_id), context
    )
    assert [item.relpath for item in listed.files] == ["a.mov"]
    response = service.CommitIntake(request, context)
    assert list(response.reupload_relpaths) == ["b.mov"]
    retry_request = intake_pb2.CommitIntakeRequest(intake_id=request.intake_id)
    _c1_upload(service, context, retry_request, "b.mov", b"second")
    assert path.read_bytes() == complete
    assert service.CommitIntake(request, context).status == "verifying"


def test_c1_receipt_repair_preserves_open_reader(c1_receive):
    """A reader spanning repair keeps the complete old inode, never a regrown prefix."""
    service, context, request = c1_receive
    path, complete, old = _c1_torn_ledger(c1_receive)
    with path.open("rb", buffering=0) as reader:
        prefix = reader.read(7)
        retry = intake_pb2.CommitIntakeRequest(intake_id=request.intake_id)
        _c1_upload(service, context, retry, "b.mov", b"second")
        observed = prefix + reader.read()
    assert observed == old
    assert [
        json.loads(line)["relpath"] for line in observed[: observed.rfind(b"\n") + 1].splitlines()
    ] == ["a.mov"]
    assert path.read_bytes() == complete


def test_c1_complete_corrupt_receipt_stays_strict(c1_receive):
    service, context, request = c1_receive
    root = service.config.landing_root / request.intake_id
    (root / "receive-receipts.jsonl").write_text("{bad}\n")
    with pytest.raises(json.JSONDecodeError):
        service.ListIntakeFiles(
            intake_pb2.ListIntakeFilesRequest(intake_id=request.intake_id), context
        )


def _c1f1_observed_repair(c1_receive, monkeypatch):
    """Re-upload over a torn ledger, observing the process at the ledger's replace."""
    service, context, request = c1_receive
    path, complete, _ = _c1_torn_ledger(c1_receive)
    real_replace = os.replace
    observed = []

    def replace(src, dst, *args, **kwargs):
        if Path(dst) == path:
            old = os.stat(path)
            holders = []
            for name in os.listdir("/proc/self/fd"):
                try:
                    held = os.fstat(int(name))
                except OSError:
                    continue
                if (held.st_dev, held.st_ino) == (old.st_dev, old.st_ino):
                    holders.append(int(name))
            observed.append((Path(src).name, holders))
        return real_replace(src, dst, *args, **kwargs)

    retry = intake_pb2.CommitIntakeRequest(intake_id=request.intake_id)
    with monkeypatch.context() as patch:
        patch.setattr(os, "replace", replace)
        _c1_upload(service, context, retry, "b.mov", b"second")
    assert path.read_bytes() == complete
    assert len(observed) == 1
    return observed[0]


def test_c1f1_repair_releases_old_ledger_before_replace(c1_receive, monkeypatch):
    """No descriptor of the process refers to the old ledger when the repair replaces it."""
    _, holders = _c1f1_observed_repair(c1_receive, monkeypatch)
    assert holders == []


def test_c1f1_repair_temp_is_named_for_the_ledger(c1_receive, monkeypatch):
    """The repair's temp is a hidden sibling named for the ledger it replaces."""
    temp_name, _ = _c1f1_observed_repair(c1_receive, monkeypatch)
    assert temp_name.startswith(".receive-receipts.jsonl.")
    assert temp_name.endswith(".tmp")


def test_c1f1_repair_short_read_raises(c1_receive, monkeypatch):
    """A ledger that shrinks under the repair fails it loudly and leaves no temp."""
    service, context, request = c1_receive
    path, _, _ = _c1_torn_ledger(c1_receive)
    real_temp = servicer_module.tempfile.NamedTemporaryFile
    truncated = []

    def shrinking_temp(*args, **kwargs):
        with path.open("r+b") as ledger:
            ledger.truncate(10)
        truncated.append(path.read_bytes())
        return real_temp(*args, **kwargs)

    retry = intake_pb2.CommitIntakeRequest(intake_id=request.intake_id)
    with monkeypatch.context() as patch:
        patch.setattr(servicer_module.tempfile, "NamedTemporaryFile", shrinking_temp)
        with pytest.raises(OSError, match="read short"):
            _c1_upload(service, context, retry, "b.mov", b"second")
    assert len(truncated) == 1
    assert path.read_bytes() == truncated[0]
    assert list(path.parent.glob(".receive-receipts.jsonl.*.tmp")) == []


def test_c1f1_list_ignores_non_utf8_torn_tail(c1_receive):
    """A non-UTF-8 byte in the torn tail cannot fail the listing of complete receipts."""
    service, context, request = c1_receive
    _c1_upload(service, context, request, "a.mov", b"first")
    path = service.config.landing_root / request.intake_id / "receive-receipts.jsonl"
    with path.open("ab") as ledger:
        ledger.write(b'{"relpath":"x\xff')
    listed = service.ListIntakeFiles(
        intake_pb2.ListIntakeFilesRequest(intake_id=request.intake_id), context
    )
    assert [(item.relpath, item.bytes) for item in listed.files] == [("a.mov", 5)]


def test_c1_activity_touch_survives_sweep(c1_receive):
    """Successful activity refresh protects the receive; missing markers stay missing."""
    service, context, request = c1_receive
    root = service.config.landing_root / request.intake_id
    marker = root / ".receiving.json"
    old = (dt.datetime.now(dt.UTC) - dt.timedelta(hours=25)).timestamp()
    os.utime(marker, (old, old))
    idle = service.config.landing_root / "idle"
    idle.mkdir()
    (idle / ".receiving.json").write_text("{}")
    os.utime(idle / ".receiving.json", (old, old))
    start = dt.datetime.now(dt.UTC).timestamp()
    _c1_upload(service, context, request)
    sweep_landing_once(service.config.landing_root)
    assert root.is_dir()
    assert marker.stat().st_mtime >= start
    assert not idle.exists()
    marker.unlink()
    _c1_upload(service, context, request, "second.mov")
    assert not marker.exists()


def test_c1_marker_attempt_deadline_is_independent(c1_receive, monkeypatch, caplog):
    """Database retry resets cannot make failed marker touches exceed their floor."""
    from dataclasses import replace
    from types import SimpleNamespace

    service, context, request = c1_receive
    service.config = replace(service.config, lease_renewal_floor=dt.timedelta(seconds=5))
    clock = [100.0]
    monkeypatch.setattr(servicer_module, "time", SimpleNamespace(monotonic=lambda: clock[0]))
    renewals = []
    touches = []

    def renewal(*args, **kwargs):
        renewals.append(clock[0])
        raise OSError(errno.EIO, "DB unavailable")

    def touch(path, times):
        touches.append(clock[0])
        raise OSError(errno.EIO, "share unavailable")

    monkeypatch.setattr(api_store, "renew_device_intake_lease", renewal)
    monkeypatch.setattr(servicer_module.os, "utime", touch)
    for now in (100.0, 101.0, 104.9, 105.0, 106.0):
        clock[0] = now
        _c1_upload(service, context, request, f"clip-{now}.mov")
        assert touches == [t for t in (100.0, 105.0) if t <= now]
    assert renewals == [100.0, 101.0, 104.9, 105.0, 106.0]
    assert request.intake_id in caplog.text


def test_c1_lost_and_cached_lost_never_touch(c1_receive, monkeypatch):
    """Both streams are admitted before one discovers loss and the other sees its cache."""
    service, context, request = c1_receive
    touches = []
    renewals = iter(("renewed", "lost"))
    monkeypatch.setattr(api_store, "renew_device_intake_lease", lambda *a, **k: next(renewals))
    monkeypatch.setattr(servicer_module.os, "utime", lambda *a, **k: touches.append(1))
    losses = []

    def chunks():
        yield intake_pb2.FileChunk(
            intake_id=request.intake_id, relpath="outer.mov", data=b"a", file_size=2
        )
        touches.clear()
        with pytest.raises(_Abort) as loss:
            service.UploadFile(
                iter(
                    [
                        intake_pb2.FileChunk(
                            intake_id=request.intake_id,
                            relpath="inner.mov",
                            data=b"a",
                            is_last=True,
                        )
                    ]
                ),
                context,
            )
        losses.append(loss.value)
        assert touches == []
        yield intake_pb2.FileChunk(
            intake_id=request.intake_id, relpath="outer.mov", offset=1, data=b"b", is_last=True
        )

    caught = None
    try:
        service.UploadFile(chunks(), context)
    except _Abort as exc:
        caught = exc
    assert touches == []
    assert caught is not None
    losses.append(caught)
    assert len(losses) == 2
    assert all(error.details == LEASE_LOST_DETAIL for error in losses)


@pytest.mark.parametrize("case", ["touch", "assembly", "replay"])
def test_c1_serve_assembly_commit_recovery(tmp_path: Path, monkeypatch, case):
    """Production mTLS assembly, HTTP authorization, commit recovery, and watcher admission."""
    import socket

    from fastapi.testclient import TestClient

    from sutradhara._proto import intake_pb2_grpc
    from sutradhara.grpc import ca
    from sutradhara.grpc.registry import Card, CommandAck, ConnectedDeviceRegistry
    from sutradhara.grpc.server import GrpcServerConfig, make_server
    from tests.api.conftest import make_api_app, post_headers, seed_artifactclass

    engine = make_engine(f"sqlite:///{tmp_path / 'socket.db'}")
    create_all(engine)
    seed_artifactclass(engine, "pre-archive-backup")
    pki = tmp_path / "pki"
    material = ca.generate_device_csr(tmp_path / "client", device_id="c1-socket")
    with session_scope(engine) as session:
        token = store.issue_enroll_token(session, operator="ada", device_id="c1-socket")
    signed = ca.sign_device_csr(engine, pki_dir=pki, csr_path=material.csr_path, token=token)
    registry = ConnectedDeviceRegistry()
    stream = registry.register(
        store.DeviceIdentity(
            operator="ada",
            device_id="c1-socket",
            fingerprint=signed.fingerprint,
        )
    )
    stream.update_cards(
        [Card(card_id="card-c1", label="C1", kind="card", size_bytes=5, status="available")]
    )
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    parts = make_server(
        GrpcServerConfig(
            engine=engine,
            landing_root=tmp_path / "landing",
            pki_dir=pki,
            bind="127.0.0.1",
            port=port,
            validate_artifactclass=False,
            registry=registry,
        )
    )
    parts.restore_service.start(background=False)
    parts.server.start()
    ca_cert, _ = ca.ensure_ca(pki)
    credentials = grpc.ssl_channel_credentials(
        root_certificates=ca_cert.read_bytes(),
        private_key=material.key_path.read_bytes(),
        certificate_chain=signed.cert_path.read_bytes(),
    )
    try:
        with grpc.secure_channel(f"localhost:{port}", credentials) as channel:
            grpc.channel_ready_future(channel).result(timeout=10)
            stub = intake_pb2_grpc.IntakeServiceStub(channel)
            started = []
            dispatch = registry.send_start_receive

            def acknowledge(**kwargs):
                pending = dispatch(**kwargs)
                result = stub.StartIntake(
                    intake_pb2.StartIntakeRequest(
                        idempotency_key=kwargs["idempotency_key"],
                        artifactclass="pre-archive-backup",
                        source_kind="card",
                        source_ref="card-c1",
                        source_plan_digest="a" * 64,
                    ),
                    timeout=10,
                )
                started.append(result.intake_id)
                pending.future.set_result(
                    CommandAck(
                        command_id=pending.command_id,
                        accepted=True,
                        reason=None,
                        intake_id=result.intake_id,
                    )
                )
                return pending

            monkeypatch.setattr(registry, "send_start_receive", acknowledge)
            app = make_api_app(engine)
            app.state.registry = registry
            with TestClient(app) as client:
                response = client.post(
                    "/api/devices/c1-socket/receive",
                    headers=post_headers(),
                    json={
                        "card_id": "card-c1",
                        "artifactclass": "pre-archive-backup",
                        "idempotencyKey": "00000000-0000-4000-8000-000000000001",
                    },
                )
            assert response.status_code == 200, response.text
            intake_id = started[0]
            root = tmp_path / "landing" / intake_id
            marker = root / ".receiving.json"
            if case == "touch":
                old = (dt.datetime.now(dt.UTC) - dt.timedelta(hours=25)).timestamp()
                os.utime(marker, (old, old))
            receipt = stub.UploadFile(
                iter(
                    [
                        intake_pb2.FileChunk(
                            intake_id=intake_id,
                            relpath="clip.mov",
                            data=b"video",
                            file_size=5,
                            is_last=True,
                        )
                    ]
                ),
                timeout=10,
            )
            if case == "touch":
                sweep_landing_once(tmp_path / "landing")
                assert root.is_dir()
            files = [
                intake_pb2.ManifestEntry(
                    relpath="clip.mov", client_sha256=receipt.server_sha256, bytes=5
                )
            ]
            request = intake_pb2.CommitIntakeRequest(
                intake_id=intake_id,
                files=files,
                manifest_digest=manifest_digest(files),
                receive_facts=intake_pb2.ReceiveFacts(
                    canonicalization_version="receive-bagit-path-v2"
                ),
            )
            if case == "assembly":
                with monkeypatch.context() as patch:

                    def fail(*args, **kwargs):
                        raise OSError(errno.EIO, "socket assembly")

                    patch.setattr(servicer_module.assembly, "assemble_committed_bag", fail)
                    with pytest.raises(grpc.RpcError):
                        stub.CommitIntake(request, timeout=10)
                with session_scope(engine) as session:
                    assert store.get_intake(session, intake_id).state == "streaming"
            assert stub.CommitIntake(request, timeout=10).status == "verifying"
            if case == "replay":
                marker.write_text("{}")
                assert stub.CommitIntake(request, timeout=10).status == "verifying"
                assert not marker.exists()
            events = process_landing_once(
                tmp_path / "landing",
                engine=engine,
                settle_seconds=0,
                stable_polls=1,
                cache_root=tmp_path / "cache",
                cloud_backend_name="none",
            )
            assert [event.event for event in events] == ["intake-registered"]
    finally:
        parts.server.stop(grace=0).wait()
        parts.restore_service.stop()
        engine.dispose()

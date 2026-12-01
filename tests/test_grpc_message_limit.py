"""Exercise the shared gRPC server's receive limit and its two CLI entry points."""

from __future__ import annotations

import json
import socket
from pathlib import Path

import grpc
import pytest
from click.testing import CliRunner
from sqlalchemy import Engine

from sutradhara._proto import intake_pb2, intake_pb2_grpc
from sutradhara.api import store as api_store
from sutradhara.catalog.session import create_all, make_engine, session_scope
from sutradhara.cli import grpc as cli_grpc
from sutradhara.cli import serve as cli_serve
from sutradhara.cli.main import cli
from sutradhara.grpc import ca, store
from sutradhara.grpc.assembly import manifest_digest
from sutradhara.grpc.server import GrpcServerConfig, make_server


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


def _production_server(tmp_path: Path, **config):
    """A production mTLS server on a free loopback port, and a device's channel credentials."""
    engine = make_engine(f"sqlite:///{tmp_path / 'rbvc.db'}")
    create_all(engine)
    pki = tmp_path / "pki"
    material = ca.generate_device_csr(tmp_path / "client", device_id="rbvc-device")
    with session_scope(engine) as session:
        token = store.issue_enroll_token(session, operator="ada", device_id="rbvc-device")
    signed = ca.sign_device_csr(engine, pki_dir=pki, csr_path=material.csr_path, token=token)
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
            **config,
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
    return engine, parts, port, credentials


def _commit_request(intake_id: str, count: int):
    files = [
        intake_pb2.ManifestEntry(
            relpath=f"reel-{index // 1000:03d}/frame-{index:07d}-of-the-sequence.dpx",
            client_sha256=f"{index:064x}",
            bytes=index + 1,
        )
        for index in range(count)
    ]
    return intake_pb2.CommitIntakeRequest(
        intake_id=intake_id,
        files=files,
        receive_facts=intake_pb2.ReceiveFacts(
            canonicalization_version="receive-bagit-path-v2", skipped_count=0
        ),
        manifest_digest=manifest_digest(files),
    )


def test_t1_a_commit_of_200000_files_passes_the_production_server(tmp_path: Path) -> None:
    """One commit message lists every file; 200,000 of them are far over gRPC's 4 MiB default."""
    engine, parts, port, credentials = _production_server(tmp_path)
    try:
        _authorize_receive_intent(engine, key="rbvc", device_id="rbvc-device")
        with grpc.secure_channel(f"localhost:{port}", credentials) as channel:
            grpc.channel_ready_future(channel).result(timeout=10)
            stub = intake_pb2_grpc.IntakeServiceStub(channel)
            started = stub.StartIntake(
                intake_pb2.StartIntakeRequest(
                    idempotency_key="rbvc",
                    source_plan_digest="a" * 64,
                    artifactclass="pre-archive-backup",
                    source_kind="card",
                ),
                timeout=10,
            )
            request = _commit_request(started.intake_id, 200_000)
            root = tmp_path / "landing" / started.intake_id
            # Seed the receipts so the RPC measures a single commit covering all 200,000 files.
            with (root / "receive-receipts.jsonl").open("w", encoding="utf-8") as ledger:
                for item in request.files:
                    ledger.write(
                        json.dumps(
                            {
                                "relpath": item.relpath,
                                "server_sha256": item.client_sha256,
                                "bytes": item.bytes,
                            }
                        )
                        + "\n"
                    )
            size = request.ByteSize()
            assert size > 4 * 1024 * 1024
            response = stub.CommitIntake(request, timeout=600)
        assert response.status == "verifying"
        assert list(response.reupload_relpaths) == []
        with session_scope(engine) as session:
            row = store.get_intake(session, started.intake_id)
            assert row.state == "committed"
            assert row.committed_file_count == 200_000
        assert (root / "intake.json").is_file()
        assert not (root / ".receiving.json").exists()
    finally:
        parts.server.stop(grace=0).wait()
        parts.restore_service.stop()
        engine.dispose()


def test_t2_the_receive_limit_is_the_configured_one(tmp_path: Path) -> None:
    """A message over the configured limit is refused by the transport, with gRPC's own text."""
    limit = 64 * 1024
    engine, parts, port, credentials = _production_server(tmp_path, max_receive_message_bytes=limit)
    try:
        with grpc.secure_channel(f"localhost:{port}", credentials) as channel:
            grpc.channel_ready_future(channel).result(timeout=10)
            stub = intake_pb2_grpc.IntakeServiceStub(channel)
            over = _commit_request("no-such-intake", 1_000)
            assert over.ByteSize() > limit
            with pytest.raises(grpc.RpcError) as refused:
                stub.CommitIntake(over, timeout=30)
            assert refused.value.code() == grpc.StatusCode.RESOURCE_EXHAUSTED
            assert f"vs. {limit})" in refused.value.details()
            # A message under the limit reaches the handler, which answers for itself.
            under = _commit_request("no-such-intake", 10)
            assert under.ByteSize() < limit
            with pytest.raises(grpc.RpcError) as answered:
                stub.CommitIntake(under, timeout=30)
            assert answered.value.code() != grpc.StatusCode.RESOURCE_EXHAUSTED
    finally:
        parts.server.stop(grace=0).wait()
        parts.restore_service.stop()
        engine.dispose()


class _ServerConfigRecorded(Exception):
    """Stop the command after it hands its configuration to make_server."""


@pytest.mark.parametrize(
    ("command", "flag"),
    [("serve", "--grpc-max-receive-message-bytes"), ("serve-grpc", "--max-receive-message-bytes")],
)
def test_t3_command_receive_limit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, command: str, flag: str
) -> None:
    setting = "SUTRA_GRPC_MAX_RECEIVE_MESSAGE_BYTES"
    monkeypatch.delenv(setting, raising=False)
    monkeypatch.delenv("SUTRA_RECEIVE_READBACK_ROOT", raising=False)
    monkeypatch.delenv("SUTRA_RECEIVE_READBACK_EVENTS", raising=False)
    monkeypatch.setenv("SUTRADHARA_DB_URL", f"sqlite:///{tmp_path / 'cli.db'}")
    seen: list[GrpcServerConfig] = []

    def recorder(config: GrpcServerConfig) -> None:
        seen.append(config)
        raise _ServerConfigRecorded

    monkeypatch.setattr(cli_serve if command == "serve" else cli_grpc, "make_server", recorder)
    base = [
        command,
        "--landing-root",
        str(tmp_path / "landing"),
        "--pki-dir",
        str(tmp_path / "pki"),
    ]
    if command == "serve":
        base += ["--api-socket", str(tmp_path / "api.sock")]

    runner = CliRunner()
    for arguments, environment, expected in [
        ([flag, "8388608"], {}, 8388608),
        ([], {setting: "8388608"}, 8388608),
        ([], {}, 268435456),
    ]:
        result = runner.invoke(cli, base + arguments, env=environment)
        assert isinstance(result.exception, _ServerConfigRecorded), result.output
        assert seen[-1].max_receive_message_bytes == expected

    assert len(seen) == 3
    for invalid in ("4194303", "2147483648"):
        result = runner.invoke(cli, [*base, flag, invalid])
        assert result.exit_code == 2, result.output
        assert flag in result.output
        assert len(seen) == 3

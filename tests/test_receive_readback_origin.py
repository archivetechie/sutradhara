"""ROUTE-C registration uses bound read-back evidence or the existing full read."""

from __future__ import annotations

import json
import os
import stat
from types import SimpleNamespace

import pytest
from click.testing import CliRunner

from sutradhara import handover_fs
from sutradhara._proto import intake_pb2
from sutradhara.catalog.models import ArtifactClassPolicyRecord, Intake
from sutradhara.catalog.session import session_scope
from sutradhara.cli.main import cli
from sutradhara.grpc import store
from sutradhara.grpc.servicer import GrpcIntakeConfig, IntakeServicer
from sutradhara.intake import register_intake
from sutradhara_receive import core
from tests.policy_helpers import seed_policy_rows
from tests.test_grpc_readback import _Context
from tests.test_grpc_servicer import _authorize_receive_intent, _c1_upload
from tests.test_intake import _write_intake
from tests.test_intake_watch import _c1_watch_command
from tests.test_pools import _c1_migrate_catalog


@pytest.fixture
def delivery(tmp_path, monkeypatch):
    """Use deployed migrations and actual RPC entry points with a recording mount check."""
    engine = _c1_migrate_catalog(tmp_path, monkeypatch)
    seed_policy_rows(engine, "seg-original", "video-master")
    with session_scope(engine) as session:
        session.get(ArtifactClassPolicyRecord, "seg-original").handover_team_root = str(
            tmp_path / "handover"
        )
        session.get(ArtifactClassPolicyRecord, "seg-original").handover_name_rule = "label-or-id"
    monkeypatch.setenv("SUTRA_SHARE_KIND", "local")
    context = _Context()
    with session_scope(engine) as session:
        store.record_device_enrollment(
            session,
            device_id=context.device_id,
            cert_fingerprint=context.fingerprint,
            operator="ada",
        )
    landing = tmp_path / "landing"
    checks = []

    def mount_check(fd, written_dev):
        checks.append(("dir" if stat.S_ISDIR(os.fstat(fd).st_mode) else "file", written_dev))

    def build(*, configured=True, split_session=False):
        _authorize_receive_intent(engine, key="route-c", device_id=context.device_id)
        service = IntakeServicer(
            GrpcIntakeConfig(
                engine=engine,
                landing_root=landing,
                validate_artifactclass=False,
                readback_root=landing if configured else None,
                readback_mount_check=mount_check,
            )
        )
        started = service.StartIntake(
            intake_pb2.StartIntakeRequest(
                idempotency_key="route-c",
                source_plan_digest="a" * 64,
                artifactclass="seg-original",
                source_kind="card",
            ),
            context,
        )
        request = intake_pb2.CommitIntakeRequest(
            intake_id=started.intake_id,
            receive_facts=intake_pb2.ReceiveFacts(
                canonicalization_version=core.CANONICALIZATION_VERSION
            ),
        )
        files = {"nested/clip.mov": b"nested payload", "space name.mov": b"second payload"}
        for index, (relpath, payload) in enumerate(files.items()):
            if split_session and index == 1:
                service = IntakeServicer(service.config)
            _c1_upload(service, context, request, relpath, payload)
        assert service.CommitIntake(request, context).status == "verifying"
        if configured:
            assert [kind for kind, _ in checks] == ["dir", "file", "dir", "file"]
        return SimpleNamespace(
            engine=engine,
            landing=landing,
            root=landing / started.intake_id,
            intake_id=started.intake_id,
            cache=tmp_path / "cache",
            files=files,
            service=service,
        )

    yield build
    engine.dispose()


def _hash_probe(monkeypatch, root, *, forbid=False):
    """Observe both payload implementations, leaving tag-file validation enabled."""
    calls = []
    original = core.sha256_file

    def sha(path, *args, **kwargs):
        if (root / "data") in path.parents:
            calls.append(path)
            if forbid:
                raise AssertionError("registration read payload bytes")
        return original(path, *args, **kwargs)

    monkeypatch.setattr(core, "sha256_file", sha)
    native = core._native
    assert native is not None, "the production native module must be available"
    original_tree = native.hash_payload_tree_json

    def tree(*args, **kwargs):
        calls.append(args[0])
        if forbid:
            raise AssertionError("registration invoked the native payload tree hash")
        return original_tree(*args, **kwargs)

    monkeypatch.setattr(native, "hash_payload_tree_json", tree)
    return calls


def _watch(bag):
    result = CliRunner().invoke(cli, _c1_watch_command(bag))
    assert result.exit_code == 0, result.output
    events = [json.loads(line) for line in result.output.splitlines()]
    assert len(events) == 1
    return events[0]


def _assert_registered(bag, origin, *, intake_id=None):
    with session_scope(bag.engine) as session:
        row = session.get(Intake, intake_id or bag.intake_id)
        assert row is not None
        assert row.status == "registered"
        assert row.fixity_origin == origin
        manifest = core.read_manifest_sha256(bag.root / "manifest-sha256.txt")
        assert {
            item.as_received_path: item.logical_asset_hash.hex() for item in row.items
        } == manifest


def test_t5_watcher_uses_readback(delivery, monkeypatch):
    bag = delivery()
    calls = _hash_probe(monkeypatch, bag.root, forbid=True)
    event = _watch(bag)
    assert event["event"] == "intake-registered", event
    _assert_registered(bag, "receive_readback")
    assert calls == []


def test_t5b_direct_register_uses_readback(delivery, monkeypatch):
    bag = delivery()
    calls = _hash_probe(monkeypatch, bag.root, forbid=True)
    with session_scope(bag.engine) as session:
        outcome = register_intake(session, bag.root, cloud_backend_name="none")
        assert outcome.status == "registered"
    _assert_registered(bag, "receive_readback")
    assert calls == []


@pytest.mark.parametrize(
    "miss",
    [
        "mtime",
        "inode",
        "extra",
        "session",
        "unconfigured",
        "no-serverino",
        "existing",
        "digest",
        "manual",
        "identity",
        "manifest",
        "overflow",
    ],
)
def test_t6_miss_reads_payload(delivery, monkeypatch, tmp_path, miss):
    bag = delivery(configured=miss != "unconfigured", split_session=miss == "session")
    first = bag.root / "data/nested/clip.mov"
    registered_id = bag.intake_id
    if miss == "mtime":
        before = first.stat()
        os.utime(first, ns=(before.st_atime_ns, before.st_mtime_ns + 1_000_000))
        assert first.stat().st_size == before.st_size
    elif miss == "inode":
        before = first.stat()
        replacement = tmp_path / "replacement"
        replacement.write_bytes(first.read_bytes())
        os.utime(replacement, ns=(before.st_atime_ns, before.st_mtime_ns))
        replacement.replace(first)
        assert first.stat().st_ino != before.st_ino
        assert first.stat().st_mtime_ns == before.st_mtime_ns
    elif miss == "extra":
        (bag.root / "data/extra.mov").write_bytes(b"extra")
    elif miss == "no-serverino":
        monkeypatch.setenv("SUTRA_SHARE_KIND", "cifs")
        monkeypatch.setattr(
            handover_fs,
            "share_identity",
            lambda path: handover_fs.ShareIdentity(
                magic=0, device=first.stat().st_dev, server_inodes=False
            ),
        )
    elif miss == "existing":
        with session_scope(bag.engine) as session:
            session.add(
                Intake(
                    intake_id=bag.intake_id,
                    operator="ada",
                    source_kind="card",
                    artifactclass="seg-original",
                    status="verifying",
                    fixity_origin="landed_read",
                )
            )
    elif miss == "digest":
        with session_scope(bag.engine) as session:
            session.get(store.GrpcIntake, bag.intake_id).manifest_digest = "f" * 64
    elif miss == "manual":
        clip = _write_intake(
            bag.landing,
            "manual",
            source_kind="card",
            files={"clip.mov": b"manual payload"},
            manifest=True,
        )
        bag.root = clip.parents[1]
        registered_id = bag.intake_id = "manual"
    elif miss == "identity":
        info = bag.root / "bag-info.txt"
        registered_id = "another-intake"
        text = info.read_text()
        assert f"Intake-Id: {bag.intake_id}" in text
        info.write_text(text.replace(f"Intake-Id: {bag.intake_id}", f"Intake-Id: {registered_id}"))
        (bag.root / "tagmanifest-sha256.txt").write_text(
            core.tagmanifest_text(bag.root, ["bagit.txt", "bag-info.txt", "manifest-sha256.txt"])
        )
    elif miss == "manifest":
        manifest = bag.root / "manifest-sha256.txt"
        lines = manifest.read_text().splitlines(keepends=True)
        lines[0] = "malformed manifest line\n"
        manifest.write_text("".join(lines))
    elif miss == "overflow":
        ledger = bag.root / "receive-receipts.jsonl"
        lines = [json.loads(line) for line in ledger.read_text().splitlines()]
        lines[0]["bytes"] = float("inf")
        # JSON's numeric overflow, rather than a string that int() rejects with ValueError.
        ledger.write_text(
            "".join(json.dumps(line).replace("Infinity", "1e309") + "\n" for line in lines)
        )
    calls = _hash_probe(monkeypatch, bag.root)
    if miss in {"manual", "identity"}:
        with session_scope(bag.engine) as session:
            outcome = register_intake(session, bag.root, cloud_backend_name="none")
            if miss == "identity":
                assert outcome.status == "quarantined"
                assert outcome.reason == "anchor-disagrees"
                assert outcome.intake_id == bag.intake_id
                assert (
                    outcome.marker.payload["details"]["expected"]["bag_intake_id"] == bag.intake_id
                )
                assert (
                    outcome.marker.payload["details"]["observed"]["bag_intake_id"] == registered_id
                )
                assert session.get(Intake, registered_id) is None
            else:
                assert outcome.status == "registered"
    else:
        if miss == "digest":
            result = CliRunner().invoke(cli, _c1_watch_command(bag))
            assert result.exit_code == 1, result.output
            events = [json.loads(line) for line in result.output.splitlines()]
            assert len(events) == 1
            event = events[0]
        else:
            event = _watch(bag)
        if miss in {"extra", "manifest"}:
            assert event["event"] == "intake-validation-retry", event
            with session_scope(bag.engine) as session:
                assert session.get(Intake, bag.intake_id) is None
        elif miss == "digest":
            assert event["event"] == "intake-quarantined", event
            assert event["reason"] == "anchor-disagrees"
            assert event["details"]["expected"]["manifest_digest"] == "f" * 64
        else:
            assert event["event"] == "intake-registered", event
    assert calls, "a miss must take the full payload read"
    if miss not in {"extra", "manifest", "digest", "identity"}:
        _assert_registered(bag, "landed_read", intake_id=registered_id)


def test_t7_symlink_keeps_full_read_refusal(delivery):
    bag = delivery()
    (bag.root / "data/link.mov").symlink_to("nested/clip.mov")
    expected = core.validate_bag(bag.root, progress=lambda done, total: None)
    assert not expected.complete
    event = _watch(bag)
    assert event["event"] == "intake-validation-retry", event
    assert event["details"]["errors"] == expected.details()["errors"]
    assert any("unsupported symlink: link.mov" in error for error in event["details"]["errors"])
    with session_scope(bag.engine) as session:
        assert session.get(Intake, bag.intake_id) is None


def test_ledger_projection_preserves_complete_line_failures(tmp_path):
    """Superseded lines are still parsed; a torn tail contributes no session."""
    from sutradhara.grpc import evidence
    from sutradhara.grpc.servicer import _parse_receipts

    path = tmp_path / "receive-receipts.jsonl"
    old = {
        "relpath": "clip.mov",
        "server_sha256": "a" * 64,
        "bytes": "3",
        "server_session": "first",
    }
    latest = {**old, "bytes": 5, "server_session": "second", "readback_sha256": "a" * 64}
    path.write_text(json.dumps(old) + "\n" + json.dumps(latest) + '\n{"torn":')
    records, sessions = evidence.read_ledger(tmp_path)
    assert records == {"clip.mov": latest}
    assert sessions == ["first", "second"]
    assert _parse_receipts(tmp_path) == {"clip.mov": ("a" * 64, 5, "a" * 64)}
    path.write_text(json.dumps({**old, "bytes": "invalid"}) + "\n" + json.dumps(latest) + "\n")
    with pytest.raises(ValueError, match="invalid literal for int"):
        evidence.read_ledger(tmp_path)
    with pytest.raises(ValueError, match="invalid literal for int"):
        _parse_receipts(tmp_path)


@pytest.mark.parametrize(
    "fault", ["ledger-transient", "share-transient", "database", "walk-oserror", "walk-valueerror"]
)
def test_errors_outside_the_miss_contract_propagate(delivery, monkeypatch, fault):
    """A retryable share fault or unexpected walk/SQL error cannot become a full read."""
    import errno

    from sqlalchemy.exc import OperationalError

    from sutradhara import intake
    from sutradhara.grpc import evidence

    bag = delivery()
    calls = _hash_probe(monkeypatch, bag.root)
    if fault == "database":
        injected = OperationalError("SELECT grpc_intake", {}, RuntimeError("database failure"))
    elif fault == "walk-valueerror":
        injected = ValueError("unexpected walk error")
    else:
        injected = OSError(errno.ESTALE if fault.endswith("transient") else errno.EPERM, fault)

    def fail(*args, **kwargs):
        raise injected

    if fault == "ledger-transient":
        monkeypatch.setattr(evidence, "read_ledger", fail)
    elif fault == "share-transient":
        monkeypatch.setenv("SUTRA_SHARE_KIND", "cifs")
        monkeypatch.setattr(handover_fs, "share_identity", fail)
    elif fault.startswith("walk-"):
        monkeypatch.setattr(intake, "_validate_bag", fail)
    expected_type = core.ShareTransientError if fault.endswith("transient") else type(injected)
    with session_scope(bag.engine) as session:
        if fault == "database":
            monkeypatch.setattr(session, "get", fail)
        with pytest.raises(expected_type) as caught:
            register_intake(session, bag.root, cloud_backend_name="none")
    if fault.endswith("transient"):
        assert caught.value.__cause__ is injected
    else:
        assert caught.value is injected
    assert calls == []


@pytest.mark.parametrize(
    "fault",
    [
        "ledger-unicode",
        "ledger-permission",
        "invalid-kind",
        "share-permission",
        "tag-invalid",
        "receipt-bool",
        "counts",
        "ledger-set",
        "old-session",
    ],
)
def test_record_and_metadata_misses_use_full_read(delivery, monkeypatch, caplog, fault):
    """Record errors and invalid fast results fall through with one INFO member."""
    import errno
    import logging

    from sutradhara.grpc import evidence

    bag = delivery()
    expected_member = "G5"
    if fault == "ledger-unicode":
        (bag.root / "receive-receipts.jsonl").write_bytes(b"\xff\n")
    elif fault == "ledger-permission":

        def fail(root):
            raise PermissionError(errno.EACCES, "ledger inaccessible")

        monkeypatch.setattr(evidence, "read_ledger", fail)
    elif fault == "invalid-kind":
        monkeypatch.setenv("SUTRA_SHARE_KIND", "invalid")
        expected_member = "G9"
    elif fault == "share-permission":
        monkeypatch.setenv("SUTRA_SHARE_KIND", "cifs")

        def fail(root):
            raise PermissionError(errno.EACCES, "share identity inaccessible")

        monkeypatch.setattr(handover_fs, "share_identity", fail)
        expected_member = "G9"
    elif fault == "counts":
        with session_scope(bag.engine) as session:
            session.get(store.GrpcIntake, bag.intake_id).readback_file_count = 1
        expected_member = "G4"
    elif fault in {"ledger-set", "old-session"}:
        ledger = bag.root / "receive-receipts.jsonl"
        lines = ledger.read_text().splitlines(keepends=True)
        if fault == "ledger-set":
            ledger.write_text(lines[0])
            expected_member = "G6"
        else:
            old = json.loads(lines[0])
            old["server_session"] = "different earlier server"
            ledger.write_text(json.dumps(old) + "\n" + "".join(lines))
    elif fault == "tag-invalid":
        (bag.root / "bag-info.txt").write_text(
            (bag.root / "bag-info.txt").read_text() + "Label: changed\n"
        )
        expected_member = "G10"
    else:
        ledger = bag.root / "receive-receipts.jsonl"
        records = [json.loads(line) for line in ledger.read_text().splitlines()]
        records[0]["ino"] = True
        ledger.write_text("".join(json.dumps(line) + "\n" for line in records))
    calls = _hash_probe(monkeypatch, bag.root)
    with (
        caplog.at_level(logging.INFO, logger="sutradhara.intake"),
        session_scope(bag.engine) as session,
    ):
        outcome = register_intake(session, bag.root, cloud_backend_name="none")
        assert outcome.status == ("quarantined" if fault == "tag-invalid" else "registered")
        assert session.get(Intake, bag.intake_id).fixity_origin == "landed_read"
    assert calls
    misses = [
        record.getMessage()
        for record in caplog.records
        if record.getMessage().startswith("receive_readback miss:")
    ]
    assert misses == [f"receive_readback miss: intake_id={bag.intake_id} member={expected_member}"]

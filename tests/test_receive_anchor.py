"""OP-1 binds registration to committed database facts and retained source custody."""

from __future__ import annotations

import errno
import hashlib
import json
import logging
import os
import stat
from pathlib import Path

import grpc
import pytest
from click.testing import CliRunner
from sqlalchemy import select

from sutradhara import intake, intake_watch
from sutradhara._proto import intake_pb2
from sutradhara.catalog.models import ArtifactClassPolicyRecord, IngestItem, Intake
from sutradhara.catalog.session import session_scope
from sutradhara.cli.main import cli
from sutradhara.grpc import evidence, store
from sutradhara.intake import inspect_intake_attempt, register_intake
from sutradhara.jobs.models import Job
from sutradhara_receive import core
from tests.policy_helpers import seed_policy_rows
from tests.test_grpc_readback import _Abort
from tests.test_grpc_readback import make_rig as make_rig
from tests.test_receive_readback_origin import delivery as delivery


def _policy(bag, root):
    """Change the applied class obligation in its own committed transaction."""
    with session_scope(bag.engine) as session:
        session.get(ArtifactClassPolicyRecord, "seg-original").handover_team_root = root
        session.get(ArtifactClassPolicyRecord, "seg-original").handover_name_rule = (
            "label-or-id" if root is not None else None
        )


def _watch(bag):
    """Exercise the production watcher with enough attempts to expose a repeated read."""
    return intake_watch.process_landing_once(
        bag.landing,
        engine=bag.engine,
        settle_seconds=0,
        stable_polls=1,
        validation_attempts=2,
        cache_root=bag.cache,
        use_lock=False,
    )


@pytest.mark.parametrize("alias", ["empty", "data/empty"])
def test_d6_duplicate_commit(make_rig, monkeypatch, alias):
    """Duplicate canonical names abort before a state transition, including empty files."""
    rig = make_rig()
    rig.upload("empty", b"")
    entries = [
        intake_pb2.ManifestEntry(
            relpath=name, client_sha256=hashlib.sha256(b"").hexdigest(), bytes=0
        )
        for name in ("empty", alias)
    ]
    request = intake_pb2.CommitIntakeRequest(
        intake_id=rig.intake_id,
        files=entries,
        manifest_digest=core.manifest_digest(entries),
        receive_facts=intake_pb2.ReceiveFacts(
            canonicalization_version=core.CANONICALIZATION_VERSION
        ),
    )
    transitions = []
    original = store.compare_and_set_state

    def transition(*args, **kwargs):
        transitions.append(kwargs)
        return original(*args, **kwargs)

    monkeypatch.setattr(store, "compare_and_set_state", transition)
    with pytest.raises(_Abort) as refused:
        rig.service.CommitIntake(request, rig.context)
    assert refused.value.code == grpc.StatusCode.INVALID_ARGUMENT
    assert "empty" in refused.value.details
    assert transitions == []
    assert rig.row().state == "streaming"
    assert rig.row().manifest_digest is None


def test_d6_committed_replay(make_rig, monkeypatch):
    """A historical committed replay still uses only the stored digest."""
    rig = make_rig()
    rig.upload("empty", b"")
    assert rig.commit({"empty": b""}).status == "verifying"
    row = rig.row()

    def forbidden(*args, **kwargs):
        pytest.fail("replay changed state")

    monkeypatch.setattr(store, "compare_and_set_state", forbidden)
    request = intake_pb2.CommitIntakeRequest(
        intake_id=rig.intake_id,
        manifest_digest=row.manifest_digest,
        files=[intake_pb2.ManifestEntry(relpath="empty") for _ in range(2)],
    )
    assert rig.service.CommitIntake(request, rig.context).status == "verifying"
    assert rig.row().commit_session == row.commit_session
    assert rig.row().manifest_digest == row.manifest_digest


@pytest.mark.parametrize("partial", [False, True], ids=["whole", "partial"])
def test_e12_release_guard(delivery, partial):
    """G12 requires hand-over custody or a partial source even at inspection."""
    bag = delivery()
    _policy(bag, None)
    if partial:
        with session_scope(bag.engine) as session:
            session.get(store.GrpcIntake, bag.intake_id).source_ref = "subfolder"
    expected = "receive_readback" if partial else "landed_read"
    with session_scope(bag.engine) as session:
        attempt = inspect_intake_attempt(session, bag.root)
        assert attempt._validated.fixity_origin == expected
        outcome = register_intake(session, bag.root, attempt=attempt, cloud_backend_name="none")
        assert outcome.status == "registered"
        assert session.get(Intake, bag.intake_id).fixity_origin == expected


def test_e3_policy_changes_after_inspection(delivery, monkeypatch):
    """Registration re-reads honest bytes if inspection's release obligation disappears."""
    bag = delivery()
    original = intake_watch._inspect_once
    full_reads = []
    validate = intake.validate_bag

    def read(*args, **kwargs):
        full_reads.append(1)
        return validate(*args, **kwargs)

    def inspect(*args, **kwargs):
        attempt = original(*args, **kwargs)
        assert attempt._validated.fixity_origin == "receive_readback"
        _policy(bag, None)
        return attempt

    monkeypatch.setattr(intake, "validate_bag", read)
    monkeypatch.setattr(intake_watch, "_inspect_once", inspect)
    events = _watch(bag)
    assert [event.event for event in events] == ["intake-registered"]
    assert events[0].jobs_submitted == 1
    assert full_reads == [1]
    with session_scope(bag.engine) as session:
        row = session.get(Intake, bag.intake_id)
        assert row.fixity_origin == "landed_read"
        assert row.handover_team_root is None
        assert len(list(session.scalars(select(IngestItem)))) == len(bag.files)
        assert len(list(session.scalars(select(Job).where(Job.kind == "cloud-blob")))) == 1


def test_n_native_manifest_projection(monkeypatch):
    """The wire projection agrees across native and Python Unicode/escape handling."""
    entries = [
        {"relpath": name, "client_sha256": "A" * 64, "bytes": index}
        for index, name in enumerate(
            [
                "ascii",
                "café",
                "cafe\u0301",
                "clip-😀",
                core.escape_member_name(b'quote"\\percent%.mov'),
            ]
        )
    ]
    assert core._native is not None
    native = core.manifest_digest(entries)
    with monkeypatch.context() as patch:
        patch.setattr(core, "_native", None)
        assert core.manifest_digest(entries) == native


@pytest.mark.parametrize("miss", [False, True], ids=["hit", "miss"])
def test_f1_progress(delivery, miss):
    """The speculative walk never reports progress; only the chosen result does."""
    bag = delivery()
    if miss:
        path = bag.root / "data" / next(iter(bag.files))
        before = path.stat()
        os.utime(path, ns=(before.st_atime_ns, before.st_mtime_ns + 1_000_000))
    seen = []
    with session_scope(bag.engine) as session:
        result = intake._validate_payload(
            intake._read_intake_context(bag.root),
            session=session,
            verification_progress=lambda done, total: seen.append((done, total)),
        )
    total = sum(len(payload) for payload in bag.files.values())
    if miss:
        expected = []
        core.validate_bag(bag.root, progress=lambda done, total: expected.append((done, total)))
        assert seen == expected
        assert seen[0] == (0, total)
    else:
        assert seen == [(total, total)]
    assert result.valid


@pytest.mark.parametrize("fault", [RuntimeError("symlink loop"), OSError(errno.EACCES, "denied")])
def test_f4_stored_root_resolve(delivery, monkeypatch, caplog, fault):
    """Only the stored G2 path is faulted; the actual delivery still reads normally."""
    bag = delivery()
    stored = bag.root.parent / "faulted-root" / bag.intake_id
    with session_scope(bag.engine) as session:
        session.get(store.GrpcIntake, bag.intake_id).landing_root = str(stored.parent)
    original = Path.resolve

    def resolve(path, *args, **kwargs):
        if path == stored:
            raise fault
        return original(path, *args, **kwargs)

    monkeypatch.setattr(Path, "resolve", resolve)
    with caplog.at_level(logging.INFO), session_scope(bag.engine) as session:
        result = register_intake(session, bag.root, cloud_backend_name="none")
        assert result.status == "registered"
        assert session.get(Intake, bag.intake_id).fixity_origin == "landed_read"
    assert "member=G2" in caplog.text


def _retag(bag, **labels):
    """Regenerate a valid bag from the files actually present, preserving receive labels."""
    records = core.hash_payload_tree(bag.root / "data")
    info = core.read_bag_info(bag.root / "bag-info.txt")
    info.update(labels)
    info = {key: value for key, value in info.items() if value is not None}
    info["Payload-Oxum"] = f"{sum(r.size_bytes for r in records)}.{len(records)}"
    (bag.root / "bag-info.txt").write_text(core.bag_info_text(info))
    # Write literal bag-relative paths, including the adversarial nested data/ case.
    (bag.root / "manifest-sha256.txt").write_text(
        "".join(f"{r.sha256_hex}  data/{r.relpath}\n" for r in records)
    )
    (bag.root / "tagmanifest-sha256.txt").write_text(
        core.tagmanifest_text(bag.root, ["bagit.txt", "bag-info.txt", "manifest-sha256.txt"])
    )
    validated = core.validate_bag(bag.root)
    assert validated.valid, validated.details()
    return records


def _rewrite(bag):
    """Change payload and tags together without changing payload size."""
    path = bag.root / "data" / next(iter(bag.files))
    old = path.read_bytes()
    path.write_bytes(b"!" * len(old))
    assert path.read_bytes() != old
    return _retag(bag)


def _expected_digest(bag):
    with session_scope(bag.engine) as session:
        return session.get(store.GrpcIntake, bag.intake_id).manifest_digest


def _records_digest(records):
    return core.manifest_digest(
        {"relpath": r.relpath, "client_sha256": r.sha256_hex, "bytes": r.size_bytes}
        for r in records
    )


def _assert_quarantine(outcome, bag, *, key, expected, observed):
    """Check the public outcome and the terminal marker under the database identity."""
    assert outcome.status == "quarantined"
    assert outcome.reason == "anchor-disagrees"
    assert outcome.intake_id == bag.intake_id
    assert outcome.artifactclass == "seg-original"
    assert outcome.marker.payload["intake_id"] == bag.intake_id
    assert outcome.marker.payload["reason"] == "anchor-disagrees"
    assert outcome.marker.payload["details"]["expected"][key] == expected
    assert outcome.marker.payload["details"]["observed"][key] == observed


def test_d3a_honest_mtime_miss(delivery):
    bag = delivery()
    path = bag.root / "data" / next(iter(bag.files))
    before = path.stat()
    os.utime(path, ns=(before.st_atime_ns, before.st_mtime_ns + 1_000_000))
    with session_scope(bag.engine) as session:
        result = register_intake(session, bag.root, cloud_backend_name="none")
        assert result.status == "registered"
        assert result.marker.payload["status"] == "registered"
        assert session.get(Intake, bag.intake_id).fixity_origin == "landed_read"


def test_d3b_rewrite_direct_twice(delivery):
    """A quarantined catalogue row must not remove the anchor on a later registration."""
    bag = delivery()
    expected = _expected_digest(bag)
    observed = _records_digest(_rewrite(bag))
    assert expected != observed
    for _ in range(2):
        with session_scope(bag.engine) as session:
            result = register_intake(session, bag.root, cloud_backend_name="none")
            _assert_quarantine(
                result, bag, key="manifest_digest", expected=expected, observed=observed
            )
            assert list(session.scalars(select(IngestItem))) == []
            assert session.get(Intake, bag.intake_id).status == "quarantined"


def test_d3b_rewrite_watcher_terminal(delivery, monkeypatch):
    bag = delivery()
    expected = _expected_digest(bag)
    observed = _records_digest(_rewrite(bag))
    full_reads = []
    original = intake.validate_bag

    def read(*args, **kwargs):
        full_reads.append(1)
        return original(*args, **kwargs)

    monkeypatch.setattr(intake, "validate_bag", read)
    events = _watch(bag)
    assert [event.event for event in events] == ["intake-quarantined"]
    assert events[0].reason == "anchor-disagrees"
    assert full_reads == [1]
    marker = json.loads((bag.root / "intake.quarantined.json").read_text())
    assert marker["intake_id"] == bag.intake_id
    assert marker["details"]["expected"]["manifest_digest"] == expected
    assert marker["details"]["observed"]["manifest_digest"] == observed


def test_d3c_nested_data_alias(delivery):
    bag = delivery()
    source = bag.root / "data/nested/clip.mov"
    target = bag.root / "data/data/nested/clip.mov"
    target.parent.mkdir(parents=True)
    source.rename(target)
    records = _retag(bag)
    assert _records_digest(records) == _expected_digest(bag), (
        "wire check must distinguish this alias"
    )
    with session_scope(bag.engine) as session:
        result = register_intake(session, bag.root, cloud_backend_name="none")
        _assert_quarantine(
            result,
            bag,
            key="relpath",
            expected="canonical UploadFile relpath",
            observed="data/nested/clip.mov",
        )


@pytest.mark.parametrize("touch", [False, True], ids=["hit", "g8-miss"])
def test_d2a_class_contradiction(delivery, touch):
    bag = delivery()
    seed_policy_rows(bag.engine, "second-class")
    if touch:
        path = bag.root / "data/nested/clip.mov"
        before = path.stat()
        os.utime(path, ns=(before.st_atime_ns, before.st_mtime_ns + 1_000_000))
    _retag(bag, **{"Artifact-Class": "second-class"})
    with session_scope(bag.engine) as session:
        result = register_intake(session, bag.root, cloud_backend_name="none")
        _assert_quarantine(
            result, bag, key="artifactclass", expected="seg-original", observed="second-class"
        )
        assert session.get(Intake, bag.intake_id).artifactclass == "seg-original"


def test_d2b_sentinel_class_fallback(delivery):
    bag = delivery()
    sentinel = bag.root / "intake.json"
    payload = json.loads(sentinel.read_text())
    payload["artifactclass"] = "unapplied-class"
    sentinel.write_text(json.dumps(payload))
    _retag(bag, **{"Artifact-Class": None})
    # Neither the contradictory class nor a missing trusted policy can mask quarantine.
    with session_scope(bag.engine) as session:
        session.delete(session.get(ArtifactClassPolicyRecord, "seg-original"))
    with session_scope(bag.engine) as session:
        result = register_intake(session, bag.root, cloud_backend_name="none")
        _assert_quarantine(
            result, bag, key="artifactclass", expected="seg-original", observed="unapplied-class"
        )


def test_d2c_sentinel_id_contradiction(delivery):
    bag = delivery()
    sentinel = bag.root / "intake.json"
    payload = json.loads(sentinel.read_text())
    payload["intake_id"] = "different-id"
    sentinel.write_text(json.dumps(payload))
    with session_scope(bag.engine) as session:
        result = register_intake(session, bag.root, cloud_backend_name="none")
        _assert_quarantine(
            result, bag, key="sentinel_intake_id", expected=bag.intake_id, observed="different-id"
        )
        assert session.get(Intake, "different-id") is None


def test_d2d_non_bag(delivery):
    bag = delivery()
    for name in ("bagit.txt", "bag-info.txt", "manifest-sha256.txt", "tagmanifest-sha256.txt"):
        (bag.root / name).unlink()
    assert not (bag.root / "payload").exists()
    with session_scope(bag.engine) as session:
        report = intake.inspect_intake(session, bag.root)
        assert report.reason == "anchor-disagrees"
        result = register_intake(session, bag.root, cloud_backend_name="none")
        _assert_quarantine(result, bag, key="format", expected="bag", observed="not a bag")


def test_d2e_registered_uses_folder_id(delivery):
    bag = delivery()
    with session_scope(bag.engine) as session:
        assert register_intake(session, bag.root, cloud_backend_name="none").status == "registered"
    _retag(bag, **{"Intake-Id": "another-intake"})
    with session_scope(bag.engine) as session:
        result = register_intake(session, bag.root, cloud_backend_name="none")
        assert result.status == "registered"
        assert result.intake_id == bag.intake_id
        assert result.reason == "already-registered"
        assert result.marker.payload["intake_id"] == bag.intake_id
        assert session.get(Intake, "another-intake") is None


@pytest.mark.parametrize("state", ["no-row", "streaming", "empty-digest"])
def test_d1_unanchored(delivery, monkeypatch, state):
    bag = delivery()
    with session_scope(bag.engine) as session:
        row = session.get(store.GrpcIntake, bag.intake_id)
        if state == "no-row":
            session.delete(row)
        elif state == "streaming":
            row.state = "streaming"
        else:
            row.manifest_digest = ""
    _rewrite(bag)

    def forbidden(*args, **kwargs):
        pytest.fail("unanchored delivery compared against an anchor")

    monkeypatch.setattr(intake, "_anchor_digest", forbidden)
    with session_scope(bag.engine) as session:
        result = register_intake(session, bag.root, cloud_backend_name="none")
        assert result.status == "registered"
        assert session.get(Intake, bag.intake_id).fixity_origin == "landed_read"


@pytest.mark.parametrize("state", ["streaming", "empty-digest"])
def test_d1_unanchored_row_binds_folder_id(delivery, state):
    """An unfinished gRPC row still prevents a bag label from creating a different intake."""
    bag = delivery()
    with session_scope(bag.engine) as session:
        row = session.get(store.GrpcIntake, bag.intake_id)
        if state == "streaming":
            row.state = "streaming"
        else:
            row.manifest_digest = ""
    _retag(bag, **{"Intake-Id": "another-intake"})
    with session_scope(bag.engine) as session:
        assert intake.inspect_intake(session, bag.root).intake_id == bag.intake_id
        assert inspect_intake_attempt(session, bag.root).report.intake_id == bag.intake_id
        result = register_intake(session, bag.root, cloud_backend_name="none")
        assert result.status == "registered"
        assert result.intake_id == bag.intake_id
        assert session.get(Intake, "another-intake") is None


@pytest.mark.parametrize("rewrite", [False, True], ids=["honest", "rewrite"])
@pytest.mark.parametrize("miss", ["legacy-session", "moved-root"])
def test_d1_anchored_despite_fast_miss(delivery, monkeypatch, miss, rewrite):
    bag = delivery()
    if miss == "legacy-session":
        with session_scope(bag.engine) as session:
            session.get(store.GrpcIntake, bag.intake_id).commit_session = None
    else:
        moved = bag.landing.parent / "moved"
        moved.mkdir()
        bag.root = bag.root.rename(moved / bag.intake_id)
        bag.landing = moved
    expected = _expected_digest(bag)
    observed = _records_digest(_rewrite(bag)) if rewrite else expected
    comparisons = []
    original = getattr(intake, "_anchor_digest", None)

    def compare(records):
        comparisons.append(1)
        assert original is not None
        return original(records)

    if not rewrite:
        monkeypatch.setattr(intake, "_anchor_digest", compare)
    with session_scope(bag.engine) as session:
        result = register_intake(session, bag.root, cloud_backend_name="none")
        if rewrite:
            _assert_quarantine(
                result, bag, key="manifest_digest", expected=expected, observed=observed
            )
        else:
            assert result.status == "registered"
            assert session.get(Intake, bag.intake_id).fixity_origin == "landed_read"
    if not rewrite:
        assert comparisons == [1]


def test_d4_whole_walk_set(delivery, monkeypatch):
    """Delete a member after G7, before enumeration: the retained set must still govern."""
    bag = delivery()
    original = evidence.payload_hash

    def factory(*args, **kwargs):
        callback = original(*args, **kwargs)
        (bag.root / "data/nested/clip.mov").unlink()
        _retag(bag)
        return callback

    monkeypatch.setattr(evidence, "payload_hash", factory)
    with session_scope(bag.engine) as session:
        result = register_intake(session, bag.root, cloud_backend_name="none")
        assert result.status == "quarantined"
        assert result.reason == "anchor-disagrees"
        assert session.get(Intake, bag.intake_id).fixity_origin == "landed_read"


def test_e3_policy_changes_with_rewrite(delivery, monkeypatch):
    """The deciding read happens before inserting any items or submitting a cloud job."""
    bag = delivery()
    original = intake_watch.register_intake
    reads = []
    validate = intake.validate_bag

    def read(*args, **kwargs):
        reads.append(1)
        return validate(*args, **kwargs)

    def register(session, *args, **kwargs):
        assert kwargs["attempt"]._validated.fixity_origin == "receive_readback"
        policy = session.get(ArtifactClassPolicyRecord, "seg-original")
        policy.handover_team_root = policy.handover_name_rule = None
        _rewrite(bag)
        return original(session, *args, **kwargs)

    monkeypatch.setattr(intake, "validate_bag", read)
    monkeypatch.setattr(intake_watch, "register_intake", register)
    events = _watch(bag)
    assert [event.event for event in events] == ["intake-quarantined"]
    assert events[0].reason == "anchor-disagrees"
    assert reads == [1]
    with session_scope(bag.engine) as session:
        assert list(session.scalars(select(IngestItem))) == []
        assert list(session.scalars(select(Job))) == []


def test_d2_cli_class_remains_operator_error(delivery):
    bag = delivery()
    _retag(bag, **{"Artifact-Class": "contradictory-class"})
    with session_scope(bag.engine) as session:
        with pytest.raises(ValueError, match="artifactclass mismatch"):
            register_intake(session, bag.root, artifactclass="contradictory-class")
        assert session.get(Intake, bag.intake_id) is None
    assert not (bag.root / "intake.quarantined.json").exists()


@pytest.mark.parametrize("route", ["direct", "cli"])
@pytest.mark.parametrize("kind", ["absent", "file"])
def test_fr1_registration_requires_directory(delivery, tmp_path, route, kind):
    """A desk id cannot turn an absent or non-directory path into a quarantine."""
    bag = delivery()
    presented = tmp_path / "other-landing" / bag.intake_id
    if kind == "file":
        presented.parent.mkdir()
        presented.write_bytes(b"not a delivery directory")
    error = FileNotFoundError if kind == "absent" else NotADirectoryError
    if route == "direct":
        with session_scope(bag.engine) as session, pytest.raises(error) as caught:
            register_intake(session, presented, cloud_backend_name="none")
        assert str(presented) in str(caught.value)
    else:
        result = CliRunner().invoke(cli, ["intake", "register", str(presented)])
        if kind == "absent":
            assert result.exit_code == 2, result.output
            assert f"error: {presented}" in result.output
        else:
            assert result.exit_code != 0
            assert isinstance(result.exception, NotADirectoryError)
            assert str(presented) in str(result.exception)
    with session_scope(bag.engine) as session:
        assert session.get(Intake, bag.intake_id) is None
        assert list(session.scalars(select(IngestItem))) == []
    if kind == "absent":
        assert not presented.exists()
        assert not presented.parent.exists()
    else:
        assert presented.read_bytes() == b"not a delivery directory"
    assert not (bag.root / "intake.quarantined.json").exists()
    assert not (bag.root / "intake.verified.json").exists()


@pytest.mark.parametrize("route", ["direct", "watch"])
def test_fr1_row167_added_file_committed_tags(delivery, route):
    """An added file with the committed tags stays incomplete and never gets items."""
    bag = delivery()
    (bag.root / "data/stray.bin").write_bytes(b"added after CommitIntake")
    if route == "direct":
        with session_scope(bag.engine) as session:
            outcome = register_intake(session, bag.root, cloud_backend_name="none")
        assert outcome.status == "quarantined"
        assert outcome.reason == "bag-incomplete"
        assert outcome.marker.payload["reason"] == "bag-incomplete"
        assert outcome.marker.payload["details"]["extra"] == ["stray.bin"]
    else:
        events = _watch(bag)
        assert [event.event for event in events] == ["intake-validation-retry"]
        assert events[0].reason == "bag-incomplete"
        assert events[0].details["extra"] == ["stray.bin"]
        assert not (bag.root / "intake.quarantined.json").exists()
        assert not (bag.root / "intake.verified.json").exists()
    with session_scope(bag.engine) as session:
        assert list(session.scalars(select(IngestItem))) == []
        row = session.get(Intake, bag.intake_id)
        if route == "watch":
            assert row is None
        else:
            assert row.status == "quarantined"


@pytest.mark.skipif(os.geteuid() == 0, reason="root can list directories with mode zero")
@pytest.mark.parametrize("route", ["direct", "watch"])
def test_fr1_unlistable_payload_directory(delivery, request, route):
    """An invisible extra file must invalidate an otherwise anchored desk delivery."""
    bag = delivery()
    folder = bag.root / "data/imported"
    folder.mkdir()
    (folder / "extra.mov").write_bytes(b"not in the committed receipts")
    mode = stat.S_IMODE(folder.stat().st_mode)
    request.addfinalizer(lambda: folder.chmod(mode))
    folder.chmod(0)
    if route == "direct":
        with session_scope(bag.engine) as session:
            outcome = register_intake(session, bag.root, cloud_backend_name="none")
        assert outcome.status == "quarantined"
        assert outcome.reason == "bag-invalid"
        marker = outcome.marker.payload
    else:
        events = _watch(bag)
        assert [event.event for event in events] == ["intake-quarantined"]
        assert events[0].reason == "bag-invalid"
        marker = json.loads((bag.root / "intake.quarantined.json").read_text())
    assert marker["reason"] == "bag-invalid"
    assert any(
        error.startswith("cannot list data/imported: ") for error in marker["details"]["errors"]
    )
    with session_scope(bag.engine) as session:
        assert list(session.scalars(select(IngestItem))) == []
        assert session.get(Intake, bag.intake_id).status == "quarantined"


@pytest.mark.skipif(os.geteuid() == 0, reason="root can list directories with mode zero")
@pytest.mark.parametrize("native", [False, True], ids=["python", "native"])
def test_fr1_unlistable_directories_sorted(delivery, request, monkeypatch, native):
    """Both validators retain readable receipts and sort every directory-open error."""
    bag = delivery()
    for name in ("z-imported", "a-imported"):
        folder = bag.root / "data" / name
        folder.mkdir()
        (folder / "extra.mov").write_bytes(b"not in the committed receipts")
        mode = stat.S_IMODE(folder.stat().st_mode)
        request.addfinalizer(lambda folder=folder, mode=mode: folder.chmod(mode))
        folder.chmod(0)
    if native:
        assert core._native is not None
    else:
        monkeypatch.setattr(core, "_native", None)
    validation = core.validate_bag(bag.root)
    assert validation.valid is False
    assert validation.complete is True
    assert validation.missing == []
    assert {record.relpath for record in validation.actual_records} == set(bag.files)
    assert [error.split(":", 1)[0] for error in validation.errors] == [
        "cannot list data/a-imported",
        "cannot list data/z-imported",
    ]


@pytest.mark.parametrize("route", ["direct", "watch"])
def test_fr1_row167_added_file_regenerated_tags(delivery, route):
    """Regenerated bag tags cannot expand a desk receive's committed file set."""
    bag = delivery()
    expected = _expected_digest(bag)
    (bag.root / "data/stray.bin").write_bytes(b"added after CommitIntake")
    observed = _records_digest(_retag(bag))
    assert observed != expected
    if route == "direct":
        with session_scope(bag.engine) as session:
            outcome = register_intake(session, bag.root, cloud_backend_name="none")
        assert outcome.status == "quarantined"
        assert outcome.reason == "anchor-disagrees"
        marker = outcome.marker.payload
    else:
        events = _watch(bag)
        assert [event.event for event in events] == ["intake-quarantined"]
        assert events[0].reason == "anchor-disagrees"
        marker = json.loads((bag.root / "intake.quarantined.json").read_text())
    assert marker["reason"] == "anchor-disagrees"
    assert "anchor disagrees: manifest_digest" in marker["details"]["errors"]
    assert marker["details"]["expected"]["manifest_digest"] == expected
    assert marker["details"]["observed"]["manifest_digest"] == observed
    with session_scope(bag.engine) as session:
        assert list(session.scalars(select(IngestItem))) == []
        assert session.get(Intake, bag.intake_id).status == "quarantined"


@pytest.mark.skipif(os.geteuid() == 0, reason="root can list directories with mode zero")
def test_fr1_native_transient_with_unlistable_directory(tmp_path, request, monkeypatch):
    """An unlistable directory cannot mask a transient failure of native hashing."""
    folder = tmp_path / "data/imported"
    folder.mkdir(parents=True)
    mode = stat.S_IMODE(folder.stat().st_mode)
    request.addfinalizer(lambda: folder.chmod(mode))
    folder.chmod(0)
    assert core._native is not None

    def failed_hash(*args, **kwargs):
        raise RuntimeError("payload read failed (os error 5)")

    monkeypatch.setattr(core._native, "hash_payload_tree_json", failed_hash)
    with pytest.raises(core.ShareTransientError):
        core.validate_bag(tmp_path)

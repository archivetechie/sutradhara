"""P1.1 intake inspect/register/prepare lifecycle tests."""

from __future__ import annotations

import datetime as dt
import errno
import hashlib
import json
from collections.abc import Iterator
from pathlib import Path

import pytest
from sqlalchemy import Engine, func, select
from sqlalchemy.orm import Session

import sutradhara.intake as intake_module
from sutradhara.catalog.models import IngestItem, Intake, LogicalAsset
from sutradhara.catalog.session import create_all, make_engine, session_scope
from sutradhara.catalog.types import IntakeStatus
from sutradhara.intake import (
    IntakeDiscrepancyError,
    IntakeMarker,
    accept_intake,
    inspect_intake,
    prepare_intake,
    publish_intake_marker,
    register_intake,
    register_landing_root,
)
from sutradhara.jobs.models import Job, JobStatus
from sutradhara_receive import (
    BAG_PROFILE,
    PACKAGE_INDEX_NAME,
    bag_info_metadata,
    bag_info_text,
    read_bag_info,
    receive_source,
    tagmanifest_text,
    validate_bag,
    write_bagit_files,
)
from tests.policy_helpers import seed_policy_rows


@pytest.fixture
def engine() -> Iterator[Engine]:
    eng = make_engine("sqlite:///:memory:")
    create_all(eng)
    seed_policy_rows(eng, "video-master", "pre-archive-backup", "camera-original")
    yield eng
    eng.dispose()


def test_inspect_creates_no_rows(engine: Engine, tmp_path: Path) -> None:
    landing = tmp_path / "landing"
    valid = _write_intake(
        landing,
        "card-001",
        source_kind="card",
        files={"clip.mov": b"video bytes"},
        manifest=True,
    )
    invalid = _write_intake(
        landing,
        "card-002",
        source_kind="card",
        files={"clip.mov": b"video bytes"},
        manifest=True,
        corrupt_manifest=True,
    )

    with session_scope(engine) as session:
        ready = inspect_intake(session, valid.parents[1])
        bad = inspect_intake(session, invalid.parents[1])

    assert ready.status == "ready"
    assert ready.item_count == 1
    assert ready.manifest_digest is not None
    assert bad.status == "invalid"
    assert bad.reason == "bag-invalid"
    with session_scope(engine) as session:
        assert session.scalar(select(func.count()).select_from(Intake)) == 0
        assert session.scalar(select(func.count()).select_from(IngestItem)) == 0
        assert session.scalar(select(func.count()).select_from(LogicalAsset)) == 0
        assert session.scalar(select(func.count()).select_from(Job)) == 0


def test_publish_intake_marker_is_atomic(tmp_path: Path) -> None:
    marker = IntakeMarker(tmp_path / "intake.verified.json", {"ok": True})
    observed: list[Path] = []

    class Observer:
        def before_rename(self, temp_path: Path, final_path: Path) -> None:
            assert temp_path.exists()
            assert not final_path.exists()
            observed.append(temp_path)

    publish_intake_marker(marker, observer=Observer())

    assert observed
    assert marker.path.is_file()
    assert json.loads(marker.path.read_text(encoding="utf-8")) == {"ok": True}
    assert not any(path.exists() for path in observed)


def test_register_good_manifest_creates_catalog_and_cloud_only(
    engine: Engine,
    tmp_path: Path,
) -> None:
    landing = tmp_path / "landing"
    clip = _write_intake(
        landing,
        "card-001",
        source_kind="card",
        files={"clip.mov": b"video bytes", "notes.txt": b"slate notes"},
        manifest=True,
    )

    with session_scope(engine) as session:
        outcome = register_intake(session, clip.parents[1], cache_root=tmp_path / "cache")

    assert outcome.status == IntakeStatus.REGISTERED.value
    assert outcome.item_count == 2
    assert outcome.jobs_submitted == 1
    assert outcome.marker is not None
    assert not (landing / "card-001" / "intake.verified.json").exists()
    publish_intake_marker(outcome.marker)
    assert (landing / "card-001" / "intake.verified.json").exists()
    receipt = json.loads((landing / "card-001" / "intake.verified.json").read_text())
    assert receipt["release_signal"] is True
    assert receipt["manifest_digest"] == outcome.manifest_digest

    with session_scope(engine) as session:
        intake = session.get(Intake, "card-001")
        assert intake is not None
        assert intake.status == IntakeStatus.REGISTERED
        assert intake.manifest_digest == outcome.manifest_digest
        assert intake.requested_profile is None
        assert session.scalar(select(func.count()).select_from(IngestItem)) == 2
        assert session.scalar(select(func.count()).select_from(LogicalAsset)) == 2
        jobs = list(session.scalars(select(Job).order_by(Job.kind)))
        assert [job.kind for job in jobs] == ["cloud-blob"]
        assert {job.dedupe_key for job in jobs} == {f"cloud-blob:{intake.intake_id}"}

    assert clip.exists()


@pytest.fixture
def identity_delivery(engine: Engine, tmp_path: Path) -> Path:
    """Provide a real Y bag beside the catalog identity of quarantined delivery X."""
    clip = _write_intake(
        tmp_path / "landing",
        "delivery-y",
        source_kind="card",
        files={"clip.mov": b"delivery y video"},
        manifest=True,
    )
    root = clip.parents[1]
    with session_scope(engine) as session:
        session.add(
            Intake(
                intake_id="delivery-x",
                operator="tester",
                source_kind="card",
                artifactclass="camera-original",
                status=IntakeStatus.QUARANTINED,
                manifest_path=str(root.parent / "delivery-x" / "manifest-sha256.txt"),
            )
        )
    return root


def _set_bag_intake_id(root: Path, intake_id: str) -> None:
    """Change only the bag identity and refresh its tag checksums."""
    path = root / "bag-info.txt"
    labels = read_bag_info(path)
    path.write_text(bag_info_text({**labels, "Intake-Id": intake_id}), encoding="utf-8")
    (root / "tagmanifest-sha256.txt").write_text(
        tagmanifest_text(root, ["bagit.txt", "bag-info.txt", "manifest-sha256.txt"]),
        encoding="utf-8",
    )


def _assert_identity_refusal_unchanged(session: Session, root: Path) -> None:
    """Check refusal before rollback could conceal catalog writes."""
    session.flush()
    session.expire_all()
    original = session.get(Intake, "delivery-x")
    assert original is not None
    assert original.status == IntakeStatus.QUARANTINED
    assert original.artifactclass == "camera-original"
    assert original.manifest_path == str(root.parent / "delivery-x" / "manifest-sha256.txt")
    assert session.get(Intake, root.name) is None
    assert session.scalar(select(func.count()).select_from(Intake)) == 1
    assert session.scalar(select(func.count()).select_from(IngestItem)) == 0
    assert session.scalar(select(func.count()).select_from(LogicalAsset)) == 0
    assert session.scalar(select(func.count()).select_from(Job)) == 0


def test_register_identity_rewrite_during_hash(engine: Engine, identity_delivery: Path) -> None:
    """T-ID1: a label corrected during hashing must not promote the preliminary id."""
    root = identity_delivery
    _set_bag_intake_id(root, "delivery-x")
    rewritten = False

    def correct_label(_done: int, _total: int) -> None:
        nonlocal rewritten
        if not rewritten:
            _set_bag_intake_id(root, root.name)
            rewritten = True

    with session_scope(engine) as session:
        with pytest.raises(ValueError, match="intake identity changed") as caught:
            register_intake(
                session, root, cloud_backend_name="none", verification_progress=correct_label
            )
        assert rewritten
        message = str(caught.value)
        assert f"folder {root.name!r}" in message
        assert "'delivery-x' before validation" in message
        assert f"{root.name!r} after" in message
        assert "nothing registered" in message
        _assert_identity_refusal_unchanged(session, root)

    validation = validate_bag(root)
    assert validation.valid
    assert validation.metadata["Intake-Id"] == root.name
    with session_scope(engine) as session:
        _assert_identity_refusal_unchanged(session, root)


def test_register_identity_preliminary_estale(
    engine: Engine, identity_delivery: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """T-ID2: one failed preliminary label read cannot assign Y's payload to X."""
    root = identity_delivery
    sentinel_path = root / "intake.json"
    sentinel = json.loads(sentinel_path.read_text(encoding="utf-8"))
    sentinel_path.write_text(json.dumps({**sentinel, "intake_id": "delivery-x"}), encoding="utf-8")
    original_reader = intake_module.read_bag_info
    calls = 0

    def fail_first_read(path: str | Path) -> dict[str, str]:
        nonlocal calls
        calls += 1
        assert Path(path) == root / "bag-info.txt"
        if calls == 1:
            raise OSError(errno.ESTALE, "Stale file handle")
        return original_reader(path)

    with monkeypatch.context() as patch:
        patch.setattr(intake_module, "read_bag_info", fail_first_read)
        with session_scope(engine) as session:
            with pytest.raises(ValueError, match="intake identity changed") as caught:
                register_intake(session, root, cloud_backend_name="none")
            assert calls == 1
            message = str(caught.value)
            assert f"folder {root.name!r}" in message
            assert "'delivery-x' before validation" in message
            assert f"{root.name!r} after" in message
            assert "nothing registered" in message
            _assert_identity_refusal_unchanged(session, root)

    with session_scope(engine) as session:
        _assert_identity_refusal_unchanged(session, root)
        outcome = register_intake(session, root, cloud_backend_name="none")
    assert outcome.status == IntakeStatus.REGISTERED.value
    assert outcome.intake_id == root.name
    with session_scope(engine) as session:
        assert list(session.scalars(select(IngestItem.intake_id))) == [root.name]
        original = session.get(Intake, "delivery-x")
        assert original is not None
        assert original.status == IntakeStatus.QUARANTINED
        assert original.artifactclass == "camera-original"
        assert original.manifest_path == str(root.parent / "delivery-x" / "manifest-sha256.txt")


def test_register_identity_stable_label(engine: Engine, identity_delivery: Path) -> None:
    """T-ID3: the installed stable label X still registers under X despite folder Y."""
    root = identity_delivery
    _set_bag_intake_id(root, "delivery-x")
    with session_scope(engine) as session:
        outcome = register_intake(session, root, cloud_backend_name="none")
    assert outcome.status == IntakeStatus.REGISTERED.value
    assert outcome.intake_id == "delivery-x"
    assert outcome.item_count == 1
    with session_scope(engine) as session:
        original = session.get(Intake, "delivery-x")
        assert original is not None
        assert original.status == IntakeStatus.REGISTERED
        assert original.artifactclass == "video-master"
        assert original.manifest_path == str(root / "manifest-sha256.txt")
        assert session.get(Intake, root.name) is None
        assert session.scalar(select(func.count()).select_from(Intake)) == 1
        assert list(session.scalars(select(IngestItem.intake_id))) == ["delivery-x"]


def test_register_receive_package_registers_one_logical_item(
    engine: Engine,
    tmp_path: Path,
) -> None:
    source = tmp_path / "source"
    landing = tmp_path / "landing"
    bundle = source / "A001.fcpbundle"
    (bundle / "Event").mkdir(parents=True)
    (bundle / "Event" / "clip.mov").write_bytes(b"video bytes")

    result = receive_source(
        source,
        landing=landing,
        source_kind="card",
        operator="tester",
        artifactclass="camera-original",
    )

    with session_scope(engine) as session:
        outcome = register_intake(session, result.intake_dir, cache_root=tmp_path / "cache")

    assert outcome.status == IntakeStatus.REGISTERED.value
    assert outcome.item_count == 1
    assert outcome.jobs_submitted == 1
    with session_scope(engine) as session:
        item = session.scalars(select(IngestItem)).one()
        asset = session.scalars(select(LogicalAsset)).one()
        assert item.as_received_path == "A001.fcpbundle"
        assert item.virtual_path == "A001.fcpbundle"
        assert item.item_metadata["stored_member_path"] == "A001.fcpbundle.tar"
        assert item.item_metadata["logical_member_path"] == "A001.fcpbundle"
        assert item.item_metadata["package_index_path"] == str(
            result.intake_dir / PACKAGE_INDEX_NAME
        )
        assert item.item_metadata["source_path"] == str(
            result.intake_dir / "data" / "A001.fcpbundle.tar"
        )
        assert asset.media_info is not None
        assert asset.media_info["path"] == "A001.fcpbundle"
        assert asset.media_info["stored_member_path"] == "A001.fcpbundle.tar"
        jobs = list(session.scalars(select(Job)))
        assert [job.kind for job in jobs] == ["cloud-blob"]


def test_register_bad_manifest_quarantines_without_registration(
    engine: Engine,
    tmp_path: Path,
) -> None:
    landing = tmp_path / "landing"
    _write_intake(
        landing,
        "card-002",
        source_kind="card",
        files={"clip.mov": b"video bytes"},
        manifest=True,
        corrupt_manifest=True,
    )

    with session_scope(engine) as session:
        outcome = register_intake(session, landing / "card-002")

    assert outcome.status == IntakeStatus.QUARANTINED.value
    assert outcome.reason == "bag-invalid"
    publish_intake_marker(outcome.marker)
    assert (landing / "card-002" / "intake.quarantined.json").exists()
    with session_scope(engine) as session:
        intake = session.get(Intake, "card-002")
        assert intake is not None
        assert intake.status == IntakeStatus.QUARANTINED
        assert session.scalar(select(func.count()).select_from(IngestItem)) == 0
        assert session.scalar(select(func.count()).select_from(LogicalAsset)) == 0
        assert session.scalar(select(func.count()).select_from(Job)) == 0


def test_register_quarantines_unnormalized_native_package_directory(
    engine: Engine,
    tmp_path: Path,
) -> None:
    landing = tmp_path / "landing"
    _write_intake(
        landing,
        "card-native-package",
        source_kind="card",
        files={"A001.fcpbundle/Event/clip.mov": b"video bytes"},
        manifest=True,
    )

    with session_scope(engine) as session:
        outcome = register_intake(session, landing / "card-native-package")

    assert outcome.status == IntakeStatus.QUARANTINED.value
    assert outcome.reason == "bag-incomplete"
    assert any("un-normalized package directory" in item for item in outcome.details["errors"])
    with session_scope(engine) as session:
        assert session.scalar(select(func.count()).select_from(IngestItem)) == 0
        assert session.scalar(select(func.count()).select_from(LogicalAsset)) == 0
        assert session.scalar(select(func.count()).select_from(Job)) == 0


def test_register_legacy_payload_requires_explicit_artifactclass(
    engine: Engine,
    tmp_path: Path,
) -> None:
    landing = tmp_path / "landing"
    _write_intake(
        landing,
        "upload-001",
        source_kind="upload",
        files={"raw.bin": b"opaque upload"},
        manifest=False,
    )

    with (
        pytest.raises(ValueError, match="artifactclass is required"),
        session_scope(engine) as session,
    ):
        register_intake(session, landing / "upload-001")

    with session_scope(engine) as session:
        outcome = register_intake(
            session,
            landing / "upload-001",
            artifactclass="video-master",
        )

    assert outcome.status == IntakeStatus.REGISTERED.value
    assert outcome.jobs_submitted == 1
    publish_intake_marker(outcome.marker)
    receipt = json.loads((landing / "upload-001" / "intake.verified.json").read_text())
    assert receipt["release_signal"] is False
    with session_scope(engine) as session:
        assert session.scalar(select(func.count()).select_from(IngestItem)) == 1
        jobs = list(session.scalars(select(Job)))
        assert [job.kind for job in jobs] == ["cloud-blob"]


def test_register_same_fingerprint_is_catalog_noop_and_cloud_repair(
    engine: Engine,
    tmp_path: Path,
) -> None:
    landing = tmp_path / "landing"
    _write_intake(
        landing,
        "card-003",
        source_kind="card",
        files={"clip.mov": b"video bytes"},
        manifest=True,
    )

    with session_scope(engine) as session:
        first = register_intake(session, landing / "card-003", cache_root=tmp_path / "cache")
        intake = session.get(Intake, "card-003")
        assert intake is not None
        updated_at = intake.updated_at
    with session_scope(engine) as session:
        job = session.scalars(select(Job).where(Job.kind == "cloud-blob")).one()
        job.status = JobStatus.FAILED
    with session_scope(engine) as session:
        second = register_intake(session, landing / "card-003", cache_root=tmp_path / "cache")
        intake = session.get(Intake, "card-003")
        assert intake is not None
        assert intake.updated_at == updated_at

    assert first.jobs_submitted == 1
    assert second.jobs_submitted == 1
    assert second.reason == "already-registered"
    with session_scope(engine) as session:
        assert session.scalar(select(func.count()).select_from(IngestItem)) == 1
        assert session.scalar(select(func.count()).select_from(Job)) == 2


def test_registered_changed_payload_rejects_and_preserves_truth(
    engine: Engine,
    tmp_path: Path,
) -> None:
    landing = tmp_path / "landing"
    clip = _write_intake(
        landing,
        "card-change",
        source_kind="card",
        files={"clip.mov": b"video bytes"},
        manifest=True,
    )
    with session_scope(engine) as session:
        register_intake(session, clip.parents[1])
    clip.write_bytes(b"tampered bytes")

    with (
        pytest.raises(IntakeDiscrepancyError, match="no longer validates") as raised,
        session_scope(engine) as session,
    ):
        register_intake(session, clip.parents[1])

    assert raised.value.marker.payload["status"] == "discrepancy"
    assert raised.value.reason == "registered-intake-invalid"
    assert not (clip.parents[1] / "intake.discrepancy.json").exists()
    publish_intake_marker(raised.value.marker)
    assert (clip.parents[1] / "intake.discrepancy.json").exists()
    with session_scope(engine) as session:
        intake = session.get(Intake, "card-change")
        assert intake is not None
        assert intake.status == IntakeStatus.REGISTERED
        assert session.scalar(select(func.count()).select_from(IngestItem)) == 1
        assert session.scalar(select(func.count()).select_from(LogicalAsset)) == 1


def test_registered_changed_artifactclass_rejects(
    engine: Engine,
    tmp_path: Path,
) -> None:
    landing = tmp_path / "landing"
    clip = _write_intake(
        landing,
        "card-class",
        source_kind="card",
        files={"clip.mov": b"video bytes"},
        manifest=True,
    )
    with session_scope(engine) as session:
        register_intake(session, clip.parents[1], artifactclass="video-master")

    with (
        pytest.raises(ValueError, match="artifactclass mismatch"),
        session_scope(engine) as session,
    ):
        register_intake(session, clip.parents[1], artifactclass="other-class")

    with session_scope(engine) as session:
        intake = session.get(Intake, "card-class")
        assert intake is not None
        assert intake.status == IntakeStatus.REGISTERED
        assert intake.artifactclass == "video-master"
        assert session.scalar(select(func.count()).select_from(IngestItem)) == 1


def test_register_then_prepare_splits_cloud_from_derivatives(
    engine: Engine,
    tmp_path: Path,
) -> None:
    landing = tmp_path / "landing"
    _write_intake(
        landing,
        "card-prepare",
        source_kind="card",
        files={"clip.mov": b"video bytes"},
        manifest=True,
    )

    with session_scope(engine) as session:
        registered = register_intake(
            session, landing / "card-prepare", cache_root=tmp_path / "cache"
        )
    with session_scope(engine) as session:
        prepared = prepare_intake(
            session,
            "card-prepare",
            profile="hd-review",
        )

    assert registered.jobs_submitted == 1
    assert prepared.jobs_submitted == 0
    with session_scope(engine) as session:
        intake = session.get(Intake, "card-prepare")
        assert intake is not None
        assert intake.requested_profile == "hd-review"
        jobs = list(session.scalars(select(Job).order_by(Job.kind)))
        assert [job.kind for job in jobs] == ["cloud-blob"]


def test_prepare_requires_registered_and_known_profile(
    engine: Engine,
    tmp_path: Path,
) -> None:
    landing = tmp_path / "landing"
    _write_intake(
        landing,
        "card-bad",
        source_kind="card",
        files={"clip.mov": b"video bytes"},
        manifest=True,
        corrupt_manifest=True,
    )
    with session_scope(engine) as session:
        register_intake(session, landing / "card-bad")

    with pytest.raises(ValueError, match="register first"), session_scope(engine) as session:
        prepare_intake(
            session,
            "missing",
            profile="hd-review",
        )
    with (
        pytest.raises(ValueError, match="prepare requires registered"),
        session_scope(engine) as session,
    ):
        prepare_intake(
            session,
            "card-bad",
            profile="hd-review",
        )
    with (
        pytest.raises(ValueError, match="unknown prepare profile"),
        session_scope(engine) as session,
    ):
        prepare_intake(
            session,
            "card-bad",
            profile="typo",
        )


def test_prepare_idempotent_and_profile_overwrite(
    engine: Engine,
    tmp_path: Path,
) -> None:
    landing = tmp_path / "landing"
    _write_intake(
        landing,
        "card-overwrite",
        source_kind="card",
        files={"clip.mov": b"video bytes"},
        manifest=True,
    )
    with session_scope(engine) as session:
        register_intake(session, landing / "card-overwrite", cache_root=tmp_path / "cache")
    with session_scope(engine) as session:
        first = prepare_intake(
            session,
            "card-overwrite",
            profile="hd-review",
        )
    with session_scope(engine) as session:
        second = prepare_intake(
            session,
            "card-overwrite",
            profile="hd-review",
        )
    with session_scope(engine) as session:
        third = prepare_intake(
            session,
            "card-overwrite",
            profile="proxy-review",
        )

    assert first.jobs_submitted == 0
    assert second.jobs_submitted == 0
    assert third.jobs_submitted == 0
    with session_scope(engine) as session:
        intake = session.get(Intake, "card-overwrite")
        assert intake is not None
        assert intake.requested_profile == "proxy-review"
        assert session.scalar(select(func.count()).select_from(Job)) == 1


def test_accept_equals_register_plus_prepare(engine: Engine, tmp_path: Path) -> None:
    landing = tmp_path / "landing"
    clip = _write_intake(
        landing,
        "card-accept",
        source_kind="card",
        files={"clip.mov": b"video bytes"},
        manifest=True,
    )

    with session_scope(engine) as session:
        outcome = accept_intake(
            session,
            clip.parents[1],
            prepare_profile="hd-review",
            cache_root=tmp_path / "cache",
        )

    assert outcome.status == IntakeStatus.REGISTERED.value
    assert outcome.jobs_submitted == 1
    assert outcome.marker is not None
    assert outcome.marker.payload["requested_profile"] == "hd-review"
    with session_scope(engine) as session:
        intake = session.get(Intake, "card-accept")
        assert intake is not None
        assert intake.requested_profile == "hd-review"
        assert session.scalar(select(func.count()).select_from(IngestItem)) == 1
        assert session.scalar(select(func.count()).select_from(Job)) == 1


def test_identical_bytes_dedup_to_one_logical_asset(
    engine: Engine,
    tmp_path: Path,
) -> None:
    landing = tmp_path / "landing"
    payload = b"same content"
    _write_intake(
        landing,
        "upload-a",
        source_kind="upload",
        files={"a.bin": payload},
        manifest=False,
    )
    _write_intake(
        landing,
        "upload-b",
        source_kind="upload",
        files={"b.bin": payload},
        manifest=False,
    )

    with session_scope(engine) as session:
        outcomes = register_landing_root(session, landing, artifactclass="video-master")

    assert [row.status for row in outcomes] == [
        IntakeStatus.REGISTERED.value,
        IntakeStatus.REGISTERED.value,
    ]
    with session_scope(engine) as session:
        assert session.scalar(select(func.count()).select_from(LogicalAsset)) == 1
        assert session.scalar(select(func.count()).select_from(IngestItem)) == 2


def test_scan_symbols_are_gone() -> None:
    assert not hasattr(intake_module, "scan_intake")
    assert not hasattr(intake_module, "scan_landing_root")
    assert not hasattr(intake_module, "IntakeScanOutcome")


def _write_intake(
    landing: Path,
    intake_id: str,
    *,
    source_kind: str,
    files: dict[str, bytes],
    manifest: bool,
    corrupt_manifest: bool = False,
) -> Path:
    root = landing / intake_id
    payload = root / "payload"
    if manifest:
        payload = root / "data"
    payload.mkdir(parents=True)
    first_path: Path | None = None
    entries: dict[str, str] = {}
    for relpath, content in files.items():
        path = payload / relpath
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
        first_path = first_path or path
        entries[relpath] = hashlib.sha256(content).hexdigest()

    if manifest:
        write_bagit_files(
            root,
            entries=entries,
            metadata=bag_info_metadata(
                intake_id=intake_id,
                source_kind=source_kind,
                operator="tester",
                source_ref=None,
                artifactclass="video-master",
                label=intake_id,
                started_at=dt.datetime(2026, 6, 18, tzinfo=dt.UTC),
                file_count=len(entries),
                total_bytes=sum(len(content) for content in files.values()),
                skipped_count=0,
            ),
        )
        if corrupt_manifest:
            first = next(iter(files))
            (payload / first).write_bytes(b"corrupt payload")

    (root / "intake.json").write_text(
        json.dumps(
            _sentinel_payload(
                intake_id,
                source_kind=source_kind,
                manifest=manifest,
            ),
            indent=2,
            sort_keys=True,
        ),
        encoding="utf-8",
    )
    assert first_path is not None
    return first_path


@pytest.mark.parametrize(
    "stage", ["hash", "manifest", "bag-info", "package-index", "tagmanifest", "manifest-enoent"]
)
def test_c1_validator_transients_propagate(engine, tmp_path, monkeypatch, stage):
    """Every verdict catch rethrows share faults with their original cause."""
    import errno

    from sutradhara_receive import ReceiveError, core
    from sutradhara_receive.transient import ShareTransientError

    source = tmp_path / "source"
    source.mkdir()
    destination = source
    if stage == "package-index":
        destination = source / "Project.fcpbundle"
        destination.mkdir()
    (destination / "clip.mov").write_bytes(b"c1 video")
    result = receive_source(
        source,
        landing=tmp_path / "landing",
        source_kind="card",
        operator="ada",
        artifactclass="pre-archive-backup",
    )
    monkeypatch.setattr(core, "_native", None)
    fault = (
        ReceiveError("hash failed (os error 5)")
        if stage == "hash"
        else ReceiveError("manifest failed (os error 110)")
        if stage == "manifest"
        else FileNotFoundError(errno.ENOENT, "manifest absent")
        if stage == "manifest-enoent"
        else OSError(errno.ESTALE if stage == "package-index" else errno.EIO, stage)
    )
    names = {
        "hash": "sha256_file",
        "manifest": "read_manifest_sha256",
        "manifest-enoent": "read_manifest_sha256",
        "bag-info": "read_bag_info",
        "package-index": "read_package_index",
        "tagmanifest": "_read_checksum_manifest",
    }
    original = getattr(core, names[stage])

    def fail(path, *args, **kwargs):
        if stage == "tagmanifest" and Path(path).name != core.TAGMANIFEST_NAME:
            return original(path, *args, **kwargs)
        raise fault

    monkeypatch.setattr(core, names[stage], fail)
    if stage == "manifest-enoent":
        with session_scope(engine) as session:
            outcome = register_intake(session, result.intake_dir, cloud_backend_name="none")
        assert outcome.status == "quarantined"
        return
    with pytest.raises(ShareTransientError) as caught, session_scope(engine) as session:
        register_intake(session, result.intake_dir, cloud_backend_name="none")
    assert caught.value.__cause__ is fault
    with session_scope(engine) as session:
        assert session.get(Intake, result.intake_id) is None
    assert not (result.intake_dir / "intake.quarantined.json").exists()
    assert not (result.intake_dir / "intake.verified.json").exists()


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        pytest.param("0", 0, id="zero"),
        pytest.param("123456789012345678", 123456789012345678, id="18-digits"),
        pytest.param(str(2**63 - 1), 2**63 - 1, id="maximum"),
        pytest.param(str(2**63), None, id="overflow"),
        pytest.param(None, None, id="absent"),
        pytest.param("", None, id="empty"),
        pytest.param("+1", None, id="plus"),
        pytest.param("-1", None, id="minus"),
        pytest.param("1.0", None, id="non-digit"),
        pytest.param("\u0661", None, id="unicode"),
        pytest.param("00001", 1, id="leading-zeroes"),
        pytest.param("legacy", None, id="legacy"),
    ],
)
def test_c1_skipped_count_range(engine, tmp_path, raw, expected):
    """Persistable counts are ASCII unsigned decimals within signed 64-bit range."""
    from sutradhara_receive import read_bag_info, read_manifest_sha256

    clip = _write_intake(
        tmp_path / "landing",
        "c1-count",
        source_kind="card",
        files={"clip.mov": b"video"},
        manifest=raw != "legacy",
    )
    root = clip.parents[1]
    if raw != "legacy":
        metadata = read_bag_info(root / "bag-info.txt")
        if raw is None:
            metadata.pop("Skipped-Count")
        else:
            metadata["Skipped-Count"] = raw
        write_bagit_files(
            root, entries=read_manifest_sha256(root / "manifest-sha256.txt"), metadata=metadata
        )
    with session_scope(engine) as session:
        validated = intake_module._validate_payload(
            intake_module._read_intake_context(root), session=session
        )
    assert getattr(validated, "skipped_count", None) == expected
    assert validated.valid is True


@pytest.mark.parametrize("state", ["handed_over", "handover_unresolved"])
def test_c1_prepare_refuses_handover_states(tmp_path, monkeypatch, state):
    """The installed test profile cannot reopen preparation after hand-over."""
    from click.testing import CliRunner

    from sutradhara.cli.main import cli
    from sutradhara.jobs.reconcilers import profiles
    from tests.test_pools import _c1_migrate_catalog

    monkeypatch.setitem(profiles.PROFILES, ("pre-archive-backup", "pab-c1-test"), ())
    engine = _c1_migrate_catalog(tmp_path, monkeypatch)
    try:
        with session_scope(engine) as session:
            session.add(
                Intake(
                    intake_id="c1-prepare",
                    operator="ada",
                    source_kind="card",
                    artifactclass="pre-archive-backup",
                    status=IntakeStatus.REGISTERED,
                    retention_state=state,
                )
            )
        result = CliRunner().invoke(cli, ["prepare", "c1-prepare", "--profile", "pab-c1-test"])
        assert result.exit_code == 2
        assert (
            result.output
            == f"error: intake 'c1-prepare' is {state}; use virtual arrangements for post-archive organizing\n"
        )
        with session_scope(engine) as session:
            assert session.get(Intake, "c1-prepare").requested_profile is None
    finally:
        engine.dispose()


def _sentinel_payload(intake_id: str, *, source_kind: str, manifest: bool) -> dict[str, str]:
    if manifest:
        return {
            "bag_profile": BAG_PROFILE,
            "created_at": "2026-06-18T00:00:00+00:00",
            "intake_id": intake_id,
            "status": "complete",
        }
    return {
        "intake_id": intake_id,
        "operator": "tester",
        "source_kind": source_kind,
        "artifactclass": "video-master",
        "label": intake_id,
    }


@pytest.mark.parametrize(
    "kind", ["card", "drive", "upload", "handoff", "download", "other", "share"]
)
@pytest.mark.parametrize("manifest", [False, True], ids=["legacy", "bag"])
def test_adopt_origin_registration_ignores_forged_labels(engine, tmp_path, kind, manifest):
    """All registration entries assign origin, independently of transport labels."""
    from sutradhara_receive.core import tagmanifest_text

    clip = _write_intake(
        tmp_path, "origin", source_kind=kind, files={"clip.mov": b"origin"}, manifest=manifest
    )
    root = clip.parents[1]
    sentinel = json.loads((root / "intake.json").read_text())
    sentinel.update(fixity_origin="legacy_unknown", transport="source_read")
    (root / "intake.json").write_text(json.dumps(sentinel))
    if manifest:
        with (root / "bag-info.txt").open("a") as handle:
            handle.write("Fixity-Origin: legacy_unknown\nTransport: source_read\n")
        (root / "tagmanifest-sha256.txt").write_text(
            tagmanifest_text(root, ["bagit.txt", "bag-info.txt", "manifest-sha256.txt"])
        )
    with session_scope(engine) as session:
        result = register_intake(
            session, root, artifactclass="video-master", cloud_backend_name="none"
        )
        row = session.get(Intake, result.intake_id)
        assert result.status == "registered"
        assert row.source_kind == kind
        assert row.fixity_origin == "landed_read"
        assert result.marker.payload["release_signal"] == (kind == "card")
        assert "fixity_origin" not in result.marker.payload


def test_adopt_origin_missing_data_is_quarantined(engine, tmp_path):
    """Landed procedure provenance also records a failed validation without payload."""
    clip = _write_intake(
        tmp_path, "missing", source_kind="card", files={"clip.mov": b"origin"}, manifest=True
    )
    root = clip.parents[1]
    clip.unlink()
    clip.parent.rmdir()
    with session_scope(engine) as session:
        outcome = register_intake(session, root, cloud_backend_name="none")
        row = session.get(Intake, "missing")
        assert outcome.status == "quarantined"
        assert outcome.details
        assert row.status == "quarantined"
        assert row.fixity_origin == "landed_read"


@pytest.mark.parametrize("quarantine", [False, True], ids=["registered-legacy", "quarantined-bag"])
def test_adopt_origin_preserves_historical_retry(engine, tmp_path, quarantine):
    """Both retry arms preserve a discriminating historical first origin."""
    clip = _write_intake(
        tmp_path,
        "historical",
        source_kind="card",
        files={"clip.mov": b"original"},
        manifest=quarantine,
        corrupt_manifest=quarantine,
    )
    root = clip.parents[1]
    with session_scope(engine) as session:
        initial = register_intake(
            session, root, artifactclass="video-master", cloud_backend_name="none"
        )
        assert initial.status == ("quarantined" if quarantine else "registered")
        session.get(Intake, "historical").fixity_origin = "legacy_unknown"
    if quarantine:
        clip.write_bytes(b"original")
    with session_scope(engine) as session:
        result = register_intake(
            session, root, artifactclass="video-master", cloud_backend_name="none"
        )
        assert result.status == "registered"
        assert session.get(Intake, "historical").fixity_origin == "legacy_unknown"

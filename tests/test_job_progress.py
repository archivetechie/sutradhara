"""Cross-process progress observations for running bundle jobs."""

import json
import shutil
from dataclasses import asdict, replace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from sutradhara import job_progress as progress
from sutradhara._proto import layer5_pb2
from sutradhara.work_dirs import bundle_work_dir


@pytest.mark.parametrize("contents", [None, "{", "[]", '{"readback_started_at":"/host/path"}'])
def test_unreadable_write_progress_is_unknown(tmp_path, monkeypatch, contents):
    monkeypatch.setenv("SUTRA_BUNDLE_WORK_DIR", str(tmp_path))
    with bundle_work_dir("sutradhara-bundle-b1-") as raw:
        root = Path(raw)
        if contents is not None:
            (root / ".write-progress.json").write_text(contents)
        assert progress.find_live_work_dir("b1") == root
        assert progress.sample_write_progress(root, live_drives=None) is None


@pytest.fixture
def live_root(tmp_path, monkeypatch):
    monkeypatch.setenv("SUTRA_BUNDLE_WORK_DIR", str(tmp_path))
    with bundle_work_dir("sutradhara-bundle-b1-") as raw:
        yield Path(raw)


def _build(root, targets=2):
    return progress.sample_build_progress(
        root, bundle_id="b1", total_bytes=10, target_count=targets
    )


def test_latest_build_waits_for_each_target(live_root):
    old = live_root / "attempt-9" / "target-00-old"
    old.mkdir(parents=True)
    (old / "b1-rem-object-v1.rem-object").write_bytes(b"x" * 100)
    attempt = live_root / "attempt-10"
    first = attempt / "target-00-main"
    first.mkdir(parents=True)
    for name in (
        "b1.map.tsv",
        "b1-rem.manifest.json",
        "verify-copy.rem-object",
        "b2-a.rem-object",
        "b1-other.tar",
        ".b1-xyz.rem-object.tmp.bad",
    ):
        (first / name).write_bytes(b"x" * 100)
    tmp = first / ".b1-rem-object-v1.rem-object.tmp.544"
    tmp.write_bytes(b"x" * 21)
    assert _build(live_root) == progress.BuildProgress(21, 20, "building")
    tmp.rename(first / "b1-rem-object-v1.rem-object")
    second = attempt / "target-01-d2"
    second.mkdir()
    tar = second / "b1-d2tar-raw.tar"
    tar.write_bytes(b"x" * 9)
    assert _build(live_root) == progress.BuildProgress(30, 20, "building")
    tar.write_bytes(b"x" * 10)
    assert asdict(_build(live_root)) == {
        "prepared_bytes": 31,
        "estimated_bytes": 20,
        "phase": "finishing",
    }


def test_repair_finishing_before_rename(tmp_path, monkeypatch):
    monkeypatch.setenv("SUTRA_BUNDLE_WORK_DIR", str(tmp_path))
    with bundle_work_dir("sutradhara-bundle-repair-b1-") as raw:
        root = Path(raw)
        assert progress.find_live_work_dir("b1") == root
        target = root / "build" / "target-00-repair"
        target.mkdir(parents=True)
        tmp = target / ".b1-rem-encrypt-v1.rem-object.tmp.3"
        tmp.write_bytes(b"x" * 9)
        assert _build(root, 1) == progress.BuildProgress(9, 10, "building")
        tmp.write_bytes(b"x" * 10)
        assert _build(root, 1) == progress.BuildProgress(10, 10, "finishing")
        tmp.rename(target / "b1-rem-encrypt-v1.rem-object")
        assert _build(root, 1) == progress.BuildProgress(10, 10, "finishing")
    assert _build(root, 1) is None
    assert progress.sample_write_progress(root, None) is None


def test_progress_rejects_symlinks_and_ambiguous_jobs(live_root):
    alias = live_root.parent / "sutradhara-bundle-b2-alias123"
    alias.symlink_to(live_root)
    assert progress.find_live_work_dir("b2") is None
    assert progress.find_live_work_dir("../b1") is None
    with bundle_work_dir("sutradhara-bundle-repair-b1-"):
        assert progress.find_live_work_dir("b1") is None
    (live_root / "attempt-1").symlink_to(live_root.parent)
    assert _build(live_root) is None
    outside = live_root.parent / "outside"
    outside.write_text('{"readback_started_at":"2026-01-02T03:04:05Z"}')
    (live_root / ".write-progress.json").symlink_to(outside)
    assert progress.sample_write_progress(live_root, None) is None


def test_worker_cleanup_during_sample(live_root, monkeypatch):
    attempt = live_root / "attempt-8"
    target = attempt / "target-00-main"
    target.mkdir(parents=True)
    (target / "b1-a.rem-object").write_bytes(b"partial")
    original = progress.os.listdir

    def disappearing(fd):
        names = original(fd)
        if "attempt-8" in names:
            shutil.rmtree(live_root)
        return names

    with monkeypatch.context() as patch:
        patch.setattr(progress.os, "listdir", disappearing)
        assert _build(live_root) is None
    assert not live_root.exists()


class _Library:
    def __init__(self):
        self.calls = 0
        self.drive = layer5_pb2.Drive(
            session_id=b"session",
            counter_epoch=0,
            lifetime_write_bytes=10,
            tape_io_window_feed_bytes_per_second=0,
        )

    def GetLiveStatus(self, request, timeout=None):
        self.calls += 1
        return layer5_pb2.GetLiveStatusResponse(
            libraries=[
                layer5_pb2.LibraryState(
                    library=layer5_pb2.Library(library_serial="private-serial"),
                    drives=[self.drive],
                )
            ],
            snapshot_at_utc="2026-01-02T03:04:05Z",
            daemon_epoch=42,
        )


@pytest.mark.parametrize(
    ("field", "value", "expected"),
    [
        ("lifetime_write_bytes", 10, 0),
        ("lifetime_write_bytes", 55, 45),
        ("lifetime_write_bytes", 9, None),
        ("lifetime_write_bytes", None, None),
        ("session_id", b"elsewhere", None),
        ("session_id", None, None),
        ("counter_epoch", 1, None),
        ("counter_epoch", None, None),
    ],
)
def test_counter_continuity(live_root, field, value, expected):
    library = _Library()
    with progress.bind_copy_progress(live_root, "p2", ["p1", "p2"]):
        progress.record_write_open(library, b"session")
        assert library.calls == 1
        if value is None:
            library.drive.ClearField(field)
        else:
            setattr(library.drive, field, value)
        app = SimpleNamespace(state=SimpleNamespace(remanence_library_client=library))
        status = progress.live_drive_status_for(app, Mock())
        assert status.daemon_epoch == 42
        assert status.sampled_at == "2026-01-02T03:04:05Z"
        result = progress.sample_write_progress(live_root, status)
        assert asdict(result) == {
            "copy_index": 2,
            "copy_count": 2,
            "written_bytes": expected,
            "feed_bytes_per_second": 0 if expected is not None else None,
            "sampled_at": status.sampled_at if expected is not None else None,
            "readback_started_at": None,
        }
        progress.mark_readback_started()
        observed = progress.sample_write_progress(live_root, None)
        assert observed.readback_started_at
        assert observed.written_bytes is None
        assert observed.copy_index == 2
        assert library.calls == 2


def test_absent_baseline_is_not_zero_and_next_copy_cannot_inherit_it(live_root):
    library = _Library()
    library.drive.ClearField("lifetime_write_bytes")
    with progress.bind_copy_progress(live_root, "p1", ["p1", "p2"]):
        progress.record_write_open(library, b"session")
        library.drive.lifetime_write_bytes = 12
        status = progress.live_drive_status(library)
        assert progress.sample_write_progress(live_root, status).written_bytes is None
        progress.mark_readback_started()
    with progress.bind_copy_progress(live_root, "p2", ["p1", "p2"]):
        assert progress.sample_write_progress(live_root, status) is None
        progress.mark_readback_started()
        data = json.loads((live_root / ".write-progress.json").read_text())
        assert data == {
            "pool_id": "p2",
            "copy_index": 2,
            "copy_count": 2,
            "readback_started_at": data["readback_started_at"],
        }
        assert progress.sample_write_progress(live_root, status) == progress.WriteProgress(
            2, 2, None, None, None, data["readback_started_at"]
        )
    progress.record_write_open(library, b"session")
    assert library.calls == 2


def test_readback_publication_failure_preserves_baseline(live_root, monkeypatch):
    with progress.bind_copy_progress(live_root, "p1", ["p1"]):
        progress.record_write_open(_Library(), b"session")
        path = live_root / ".write-progress.json"
        original = path.read_bytes()
        replace = Mock(side_effect=OSError("disk full"))
        monkeypatch.setattr(progress.os, "replace", replace)
        progress.mark_readback_started()
        replace.assert_called_once()
        assert path.read_bytes() == original


def test_status_uses_provided_session_and_closes_channel(monkeypatch):
    library = _Library()
    channel = Mock()
    connect = Mock(return_value=channel)
    monkeypatch.setattr(progress.grpc, "insecure_channel", connect)
    monkeypatch.setattr(progress.layer5_pb2_grpc, "LibraryServiceStub", lambda channel: library)
    monkeypatch.setattr(progress.layer5_pb2_grpc, "CatalogStub", lambda channel: object())
    session = Mock()
    session.scalars.return_value = [
        SimpleNamespace(config={}),
        SimpleNamespace(config={"daemon_endpoint": "unix:/private/socket"}),
    ]
    app = SimpleNamespace(state=SimpleNamespace())
    assert progress.live_drive_status_for(app, session).daemon_epoch == 42
    session.scalars.assert_called_once()
    connect.assert_called_once()
    assert connect.call_args.args[0] == "unix:/private/socket"
    channel.close.assert_called_once()
    assert library.calls == 1
    session.scalars.side_effect = RuntimeError("unavailable")
    assert progress.live_drive_status_for(app, session) is None


def test_status_unavailable_is_unknown():
    library = Mock()
    library.GetLiveStatus.side_effect = TimeoutError
    app = SimpleNamespace(state=SimpleNamespace(remanence_library_client=library))
    assert progress.live_drive_status_for(app, Mock()) is None
    library.GetLiveStatus.assert_called_once()


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("baseline_write_bytes", True),
        ("counter_epoch", -1),
        ("sampled_at", "/host/path"),
        ("copy_index", 0),
        ("session_id", None),
    ],
)
def test_corrupt_baseline_rejected(live_root, key, value):
    library = _Library()
    with progress.bind_copy_progress(live_root, "p1", ["p1"]):
        progress.record_write_open(library, b"session")
        path = live_root / ".write-progress.json"
        data = json.loads(path.read_text())
        data[key] = value
        path.write_text(json.dumps(data))
        assert (
            progress.sample_write_progress(live_root, progress.live_drive_status(library)) is None
        )


def test_find_live_work_dir_requires_exact_bundle_id(tmp_path, monkeypatch):
    monkeypatch.setenv("SUTRA_BUNDLE_WORK_DIR", str(tmp_path))
    with bundle_work_dir("sutradhara-bundle-b1-extra-") as other:
        assert progress.find_live_work_dir("b1-extra") == Path(other)
        assert progress.find_live_work_dir("b1") is None
        with bundle_work_dir("sutradhara-bundle-b1-") as own:
            assert progress.find_live_work_dir("b1") == Path(own)


def test_exact_name_for_build_sampling_and_escaped_lookup(tmp_path, monkeypatch):
    monkeypatch.setenv("SUTRA_BUNDLE_WORK_DIR", str(tmp_path))
    with bundle_work_dir("sutradhara-bundle-b1-extra-") as raw:
        target = Path(raw) / "attempt-1" / "target-00-main"
        target.mkdir(parents=True)
        (target / "b1-a.rem-object").touch()
        assert _build(Path(raw)) is None
        assert progress.find_live_work_dir("b.-extra") is None
    with bundle_work_dir("sutradhara-bundle-b.-extra-") as raw:
        assert progress.find_live_work_dir("b.-extra") == Path(raw)


def test_restore_root_is_never_copy_progress(tmp_path, monkeypatch):
    monkeypatch.setenv("SUTRA_BUNDLE_WORK_DIR", str(tmp_path))
    with bundle_work_dir("sutradhara-bundle-restore-") as raw:
        root = Path(raw)
        assert progress.find_live_work_dir("restore") is None
        with progress.bind_copy_progress(root, "p1", ["p1"]):
            progress.mark_readback_started()
            assert progress.sample_write_progress(root, None) is None


@pytest.mark.parametrize("suffix", ["abcdefg", "abcdefghi", "abcdefgh!", "ABCD1234", "a_b-1234"])
def test_malformed_suffix_rejected_for_lookup_and_sampling(live_root, suffix):
    renamed = live_root.with_name(f"sutradhara-bundle-b1-{suffix}")
    live_root.rename(renamed)
    try:
        assert progress.find_live_work_dir("b1") is None
        with progress.bind_copy_progress(renamed, "p1", ["p1"]):
            progress.mark_readback_started()
            assert progress.sample_write_progress(renamed, None) is None
    finally:
        renamed.rename(live_root)


@pytest.mark.parametrize("name", [None, "b1.map.tsv", "b1-rem.manifest.json"])
def test_no_build_artifact_means_unknown(live_root, name):
    target = live_root / "attempt-1" / "target-00-main"
    target.mkdir(parents=True)
    if name:
        (target / name).write_bytes(b"metadata")
    assert _build(live_root, 1) == progress.BuildProgress(None, 10, "building")


def test_zero_length_build_artifact_is_observed(live_root):
    target = live_root / "attempt-1" / "target-00-main"
    target.mkdir(parents=True)
    (target / ".b1-a.rem-object.tmp.1").touch()
    assert _build(live_root, 1) == progress.BuildProgress(0, 10, "building")


def test_copy_exit_removes_progress_even_on_exception(live_root):
    with progress.bind_copy_progress(live_root, "p1", ["p1"]):
        progress.record_write_open(_Library(), b"session")
        assert progress.sample_write_progress(live_root, None) is not None
    assert progress.sample_write_progress(live_root, None) is None

    def failed_copy():
        with progress.bind_copy_progress(live_root, "p1", ["p1"]):
            progress.mark_readback_started()
            assert progress.sample_write_progress(live_root, None).readback_started_at
            raise RuntimeError("media failure")

    with pytest.raises(RuntimeError, match="media failure"):
        failed_copy()
    assert progress.sample_write_progress(live_root, None) is None


def test_exit_unlink_failure_is_advisory(live_root, monkeypatch, caplog):
    caplog.set_level("DEBUG", logger=progress.__name__)
    with progress.bind_copy_progress(live_root, "p1", ["p1"]):
        progress.mark_readback_started()
        denied = Mock(side_effect=PermissionError)
        monkeypatch.setattr(Path, "unlink", denied)
    denied.assert_called_once_with(missing_ok=True)
    assert "Cannot clear copy progress" in caplog.messages
    library = _Library()
    progress.record_write_open(library, b"session")
    assert library.calls == 0


def test_readback_outside_basis_has_no_index(live_root):
    with progress.bind_copy_progress(live_root, "new", ["p1", "p2"]):
        progress.mark_readback_started()
        data = json.loads((live_root / ".write-progress.json").read_text())
        assert data["pool_id"] == "new"
        assert data["copy_index"] is None
        assert progress.sample_write_progress(live_root, None) == progress.WriteProgress(
            None, 2, None, None, None, data["readback_started_at"]
        )


def test_write_and_readback_outside_basis_have_no_index(live_root):
    library = _Library()
    with progress.bind_copy_progress(live_root, "new", ["p1", "p2"]):
        progress.record_write_open(library, b"session")
        library.drive.lifetime_write_bytes = 55
        status = progress.live_drive_status(library)
        write = progress.sample_write_progress(live_root, status)
        progress.mark_readback_started()
        readback = progress.sample_write_progress(live_root, None)
        data = json.loads((live_root / ".write-progress.json").read_text())
        assert data["baseline_write_bytes"] == 10
        assert write == progress.WriteProgress(None, 2, 45, 0, status.sampled_at, None)
        assert readback == progress.WriteProgress(
            None, 2, None, None, None, data["readback_started_at"]
        )


def test_partial_baseline_with_readback_is_rejected(live_root):
    with progress.bind_copy_progress(live_root, "p1", ["p1"]):
        progress.mark_readback_started()
        path = live_root / ".write-progress.json"
        data = json.loads(path.read_text())
        data["baseline_write_bytes"] = 0
        path.write_text(json.dumps(data))
        assert progress.sample_write_progress(live_root, None) is None


def test_bad_live_timestamp_preserves_readback(live_root):
    library = _Library()
    with progress.bind_copy_progress(live_root, "p2", ["p1", "p2"]):
        progress.record_write_open(library, b"session")
        progress.mark_readback_started()
        library.drive.lifetime_write_bytes = 99
        status = progress.live_drive_status(library)
        good = progress.sample_write_progress(live_root, status)
        assert good.written_bytes == 89
        assert good.readback_started_at
        bad = replace(status, sampled_at="not-a-timestamp")
        assert progress.sample_write_progress(live_root, bad) == progress.WriteProgress(
            2, 2, None, None, None, good.readback_started_at
        )

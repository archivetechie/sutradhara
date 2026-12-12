"""SW-S1 work-directory liveness, marker identity and worker-start integration."""

from __future__ import annotations

import errno
import fcntl
import os
import selectors
import subprocess
import sys
import tempfile
import threading
from functools import wraps
from pathlib import Path

import pytest
from click.testing import CliRunner

from sutradhara import work_dirs
from sutradhara.catalog.session import create_all, make_engine
from sutradhara.cli.worker import worker_cmd


@pytest.fixture
def temp_root(tmp_path, monkeypatch):
    """Set both TMPDIR and its in-process cache; each test owns this whole root."""
    # Resolve pytest's tmp_path before changing its temporary-directory parent.
    # Keep real gRPC sockets below the Unix-socket pathname limit as well.
    with tempfile.TemporaryDirectory(prefix="sws1-work-") as raw:
        root = Path(raw)
        monkeypatch.setenv("TMPDIR", str(root))
        monkeypatch.setattr(tempfile, "tempdir", str(root))
        monkeypatch.delenv("SUTRA_BUNDLE_WORK_DIR", raising=False)
        yield root


@pytest.fixture
def events(monkeypatch):
    """Capture structured events without changing global logging configuration."""
    recorded = []
    monkeypatch.setattr(
        work_dirs, "emit_structured_event", lambda event, **fields: recorded.append((event, fields))
    )
    return recorded


_CHILD = """
from pathlib import Path
from sutradhara.work_dirs import bundle_work_dir
with bundle_work_dir("sutradhara-bundle-child-") as name:
    (Path(name) / "payload").write_bytes(b"kept")
    print(name, flush=True)
    input()
"""


def _child():
    """Start a child and bound waiting for its ready line; callers own exact-PID cleanup."""
    child = subprocess.Popen(
        [sys.executable, "-c", _CHILD],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    with selectors.DefaultSelector() as selector:
        selector.register(child.stdout, selectors.EVENT_READ)
        if not selector.select(20):
            child.kill()
            child.communicate(timeout=20)
            pytest.fail("work-directory child did not become ready")
    name = child.stdout.readline().strip()
    if not name:
        _, error = child.communicate(timeout=20)
        pytest.fail(error)
    return child, Path(name)


def _dead_folder():
    """Kill only our child after it has created and locked its work directory."""
    child, path = _child()
    child.kill()
    child.communicate(timeout=20)
    assert child.returncode < 0
    assert path.is_dir()
    return path


def test_w1_dead_live_process_and_thread(temp_root, events):
    """A dead run is swept; a live process and another thread retain their files."""
    dead = _dead_folder()
    child, live = _child()
    ready = threading.Event()
    release = threading.Event()
    names = []

    def hold():
        with work_dirs.bundle_work_dir("sutradhara-bundle-thread-") as raw:
            path = Path(raw)
            (path / "payload").write_bytes(b"kept")
            names.append(path)
            ready.set()
            release.wait(20)

    thread = threading.Thread(target=hold)
    thread.start()
    try:
        assert ready.wait(20)
        removed = work_dirs.sweep_leftover_work_dirs()
        assert live.exists(), "live process folder must be left"
        assert names[0].exists(), "live thread folder must be left"
        assert (live / "payload").read_bytes() == b"kept"
        assert (names[0] / "payload").read_bytes() == b"kept"
        assert removed == [str(dead)]
        assert not dead.exists()
        reasons = {fields["path"]: fields.get("reason") for _, fields in events}
        assert reasons[str(live)] == reasons[str(names[0])] == "in-use"
        child.communicate("exit\n", timeout=20)
        assert child.returncode == 0
        assert not live.exists()
    finally:
        release.set()
        thread.join(timeout=20)
        if child.poll() is None:
            child.kill()
            child.communicate(timeout=20)
    assert not thread.is_alive()
    assert not names[0].exists()


def _marked(path):
    """Create an unlocked marked folder with the same identity format as production."""
    path.mkdir()
    info = path.stat()
    (path / ".sutradhara-work").write_text(f"{info.st_dev}:{info.st_ino}", encoding="ascii")
    return path


def test_w2_foreign_entries_left_with_reasons(temp_root, tmp_path, events):
    """Foreign names and marker types never authorize deleting a folder."""
    expected = {}
    for suffix in ("unmarked", "wrong", "link-marker", "fifo", "directory-marker"):
        path = temp_root / f"sutradhara-bundle-{suffix}"
        path.mkdir()
        expected[str(path)] = "no-marker"
        marker = path / ".sutradhara-work"
        if suffix == "wrong":
            info = path.stat()
            marker.write_text(f"{info.st_dev}:{info.st_ino + 1}")
        elif suffix == "link-marker":
            outside_marker = tmp_path / "foreign-marker"
            info = path.stat()
            outside_marker.write_text(f"{info.st_dev}:{info.st_ino}")
            marker.symlink_to(outside_marker)
        elif suffix == "fifo":
            os.mkfifo(marker)
        elif suffix == "directory-marker":
            marker.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "payload").write_text("leave")
    link = temp_root / "sutradhara-bundle-link"
    link.symlink_to(outside, target_is_directory=True)
    regular = temp_root / "sutradhara-bundle-file"
    regular.write_text("leave")
    expected.update({str(link): "not-a-folder", str(regular): "not-a-folder"})
    ignored = _marked(temp_root / "sutradhara-restore-x")
    # A subprocess bounds the FIFO check; O_NONBLOCK's removal must fail promptly.
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            "from sutradhara.work_dirs import sweep_leftover_work_dirs; assert sweep_leftover_work_dirs() == []",
        ],
        timeout=10,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr
    assert work_dirs.sweep_leftover_work_dirs() == []
    assert {
        fields["path"]: fields["reason"]
        for event, fields in events
        if event == "bundle_work_dir_left"
    } == expected
    assert all(Path(path).exists() for path in expected)
    assert ignored.is_dir()
    assert (outside / "payload").read_text() == "leave"


def test_w3_worker_once_sweeps_before_drain(temp_root, tmp_path, monkeypatch):
    """An empty migrated worker run removes a dead run's batch work directory."""
    dead = _dead_folder()
    url = f"sqlite:///{tmp_path / 'worker.db'}"
    engine = make_engine(url)
    create_all(engine)
    engine.dispose()
    monkeypatch.setenv("SUTRADHARA_DB_URL", url)
    result = CliRunner().invoke(worker_cmd, ["--once"])
    assert result.exit_code == 0, result.output or repr(result.exception)
    assert "worker drained 0 job(s)" in result.output
    assert not dead.exists()
    assert "bundle_work_dir_swept" in result.output


def _assert_locked(path):
    """Check the actual maker's root from a build or media call, with another fd."""
    root = next(p for p in (path, *path.parents) if p.name.startswith("sutradhara-bundle-"))
    info = root.stat()
    assert (root / ".sutradhara-work").read_bytes() == f"{info.st_dev}:{info.st_ino}".encode(
        "ascii"
    )
    descriptor = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        with pytest.raises(OSError, match=r"temporarily unavailable|Permission denied") as caught:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        assert caught.value.errno in {errno.EACCES, errno.EAGAIN}
    finally:
        os.close(descriptor)


@pytest.mark.parametrize("configured", [False, True])
def test_w4_flush_and_restore_makers(temp_root, tmp_path, monkeypatch, configured):
    """The real build and batch-restore media call observe locked, marked roots."""
    from contextlib import contextmanager

    from sqlalchemy import select

    from sutradhara.archive_fanout import RemArchiveBuilder
    from sutradhara.archive_restore import RemArchiveExtractor
    from sutradhara.catalog.models import AssetLocator, Copy
    from sutradhara.catalog.session import session_scope
    from sutradhara.rem_archive_cli import resolve_rem_bin
    from tests.test_archive_flush_map import _two_member_bundle
    from tests.test_single_wrap import _flush, _healthy, _serve, _Store

    engine = make_engine(f"sqlite:///{tmp_path / 'makers.db'}")
    create_all(engine)
    observed = []
    original_build = RemArchiveBuilder.build
    work_root = temp_root
    if configured:
        work_root = tmp_path / "configured-work"
        work_root.mkdir()
        monkeypatch.setenv("SUTRA_BUNDLE_WORK_DIR", str(work_root))

    def build(self, **kwargs):
        _assert_locked(kwargs["work_dir"])
        folder = next(
            p
            for p in (kwargs["work_dir"], *kwargs["work_dir"].parents)
            if p.name.startswith("sutradhara-bundle-")
        )
        assert folder.parent == work_root
        if configured:
            assert list(temp_root.glob("sutradhara-bundle-*")) == []
        observed.append("flush")
        return original_build(self, **kwargs)

    monkeypatch.setattr(RemArchiveBuilder, "build", build)
    bundle_id, _ = _two_member_bundle(engine, tmp_path)
    store = _Store()
    try:
        with _serve(store) as backend:
            _flush(engine, bundle_id, backend)
            _healthy(engine, bundle_id, len(store.data))
            original_read = backend.open_range_chunks

            @contextmanager
            def read(*args, **kwargs):
                roots = list(work_root.glob("sutradhara-bundle-restore-*"))
                assert len(roots) == 1
                if configured:
                    assert list(temp_root.glob("sutradhara-bundle-*")) == []
                _assert_locked(roots[0])
                observed.append("restore")
                with original_read(*args, **kwargs) as chunks:
                    yield chunks

            monkeypatch.setattr(backend, "open_range_chunks", read)
            with session_scope(engine) as session:
                copy = session.scalars(select(Copy)).one()
                locators = list(session.scalars(select(AssetLocator)))
                destinations = {
                    loc.logical_asset_hash: tmp_path / f"restored-{index}"
                    for index, loc in enumerate(locators)
                }
                RemArchiveExtractor(resolve_rem_bin()).extract_bundle_to_paths(
                    locators=locators, copy=copy, backend=backend, destinations=destinations
                )
                assert {path.read_bytes() for path in destinations.values()} == {
                    b"alpha body",
                    b"beta body",
                }
        assert observed == ["flush", "restore"]
    finally:
        engine.dispose()


@pytest.mark.parametrize("configured", [False, True])
def test_w4_repair_maker(temp_root, tmp_path, monkeypatch, configured):
    """A rebuild after reading an existing copy holds the repair root's lock."""
    from sqlalchemy import select

    from sutradhara.catalog.models import Copy
    from sutradhara.catalog.session import session_scope
    from sutradhara.catalog.types import CopyHealth
    from sutradhara.jobs.engine import run_one, submit
    from sutradhara.jobs.handlers import bundle_repair
    from tests.test_bundle_repair import _Backend, _flushed_bundle, _OutputsBuilder

    engine = make_engine(f"sqlite:///{tmp_path / 'repair.db'}")
    create_all(engine)
    backend = _Backend()
    observed = []
    work_root = temp_root
    if configured:
        work_root = tmp_path / "configured-work"
        work_root.mkdir()
        monkeypatch.setenv("SUTRA_BUNDLE_WORK_DIR", str(work_root))

    class Builder(_OutputsBuilder):
        def build(self, **kwargs):
            _assert_locked(kwargs["work_dir"])
            folder = next(
                p
                for p in (kwargs["work_dir"], *kwargs["work_dir"].parents)
                if p.name.startswith("sutradhara-bundle-")
            )
            assert folder.parent == work_root
            if configured:
                assert list(temp_root.glob("sutradhara-bundle-*")) == []
            observed.append(kwargs["work_dir"])
            return super().build(**kwargs)

    try:
        bundle_id, _, _ = _flushed_bundle(engine, tmp_path, backend, ("p1", "p2"))
        monkeypatch.setattr(bundle_repair.factory, "backend_from_row", lambda _: backend)
        monkeypatch.setattr(bundle_repair, "make_archive_builder", lambda **kw: Builder())
        with session_scope(engine) as session:
            session.scalars(
                select(Copy).where(Copy.pool_id == "p2")
            ).one().health = CopyHealth.MISSING
            job = submit(session, "bundle-repair", {"bundle_id": bundle_id})
            result = run_one(session, job.id)
            assert result.ok, result.detail
        assert len(observed) == 1
    finally:
        engine.dispose()


def test_work_folder_fallback_removes_marker_and_closes_descriptor(temp_root, events, monkeypatch):
    """A marker creation failure preserves the body and releases its directory fd."""
    opened = []
    original_open = os.open

    def opening(path, flags, *args, **kwargs):
        if path == ".sutradhara-work":
            raise PermissionError(errno.EACCES, "marker refused")
        descriptor = original_open(path, flags, *args, **kwargs)
        if flags == work_dirs._DIRECTORY_FLAGS:
            opened.append(descriptor)
        return descriptor

    monkeypatch.setattr(work_dirs.os, "open", opening)
    with work_dirs.bundle_work_dir("sutradhara-bundle-fallback-") as name:
        assert Path(name).is_dir()
        assert not (Path(name) / ".sutradhara-work").exists()
    assert not Path(name).exists()
    assert len(opened) == 1
    with pytest.raises(OSError, match="Bad file descriptor") as caught:
        os.fstat(opened[0])
    assert caught.value.errno == errno.EBADF
    assert [event for event, _ in events] == ["bundle_work_dir_unlocked"]


def test_sweep_leaves_other_owner_and_closes_after_removal_error(temp_root, events, monkeypatch):
    """Owner and removal-error paths leave the candidate and never retain its lock."""
    candidate = _marked(temp_root / "sutradhara-bundle-owner")
    owner = os.geteuid()
    with monkeypatch.context() as patch:
        patch.setattr(work_dirs.os, "geteuid", lambda: owner + 1)
        assert work_dirs.sweep_leftover_work_dirs() == []
        assert events[-1][1]["reason"] == "not-ours"

    @wraps(work_dirs.shutil.rmtree)
    def fail(_, **kwargs):
        raise PermissionError(errno.EACCES, "remove refused")

    with monkeypatch.context() as patch:
        patch.setattr(work_dirs.shutil, "rmtree", fail)
        assert work_dirs.sweep_leftover_work_dirs() == []
        assert events[-1][1]["reason"] == "error:EACCES"
    descriptor = os.open(candidate, os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
    finally:
        os.close(descriptor)
    assert work_dirs.sweep_leftover_work_dirs() == [str(candidate)]


def test_g1_removal_stays_on_opened_root(temp_root, tmp_path, monkeypatch):
    """Replacing an ancestor at the removal call cannot redirect the traversal."""
    candidate = _marked(temp_root / "sutradhara-bundle-original")
    (candidate / "payload").write_text("original")
    root_identity = temp_root.stat()
    displaced = tmp_path / "displaced-root"
    replacement = tmp_path / "replacement-root"
    replacement.mkdir()
    foreign = replacement / candidate.name
    foreign.mkdir()
    (foreign / "payload").write_text("foreign")
    original_remove = work_dirs.shutil.rmtree
    swapped = False
    removal_root = None

    @wraps(original_remove)
    def replace_root(path, *args, **kwargs):
        nonlocal swapped, removal_root
        if not swapped and Path(path).name == candidate.name:
            swapped = True
            descriptor = kwargs.get("dir_fd")
            if descriptor is not None:
                removal_root = os.fstat(descriptor)
            temp_root.rename(displaced)
            replacement.rename(temp_root)
        return original_remove(path, *args, **kwargs)

    monkeypatch.setattr(work_dirs.shutil, "rmtree", replace_root)
    removed = work_dirs.sweep_leftover_work_dirs()
    assert swapped
    assert (candidate / "payload").exists(), "replacement root contents must be left"
    assert (candidate / "payload").read_text() == "foreign"
    assert not (displaced / candidate.name).exists(), "original root candidate must be removed"
    assert removed == [str(candidate)]
    assert removal_root is not None
    assert (removal_root.st_dev, removal_root.st_ino) == (
        root_identity.st_dev,
        root_identity.st_ino,
    )


def test_g1_recheck_leaves_replaced_candidate(temp_root, tmp_path, events, monkeypatch):
    """A different inode installed before the final recheck is left intact."""
    candidate = _marked(temp_root / "sutradhara-bundle-candidate")
    (candidate / "payload").write_text("original")
    displaced = tmp_path / "displaced-candidate"
    replacement = tmp_path / "replacement-candidate"
    replacement.mkdir()
    (replacement / "payload").write_text("replacement")
    original_match = work_dirs._marker_matches

    def replace_candidate(descriptor, identity):
        matched = original_match(descriptor, identity)
        candidate.rename(displaced)
        replacement.rename(candidate)
        return matched

    monkeypatch.setattr(work_dirs, "_marker_matches", replace_candidate)
    removed = work_dirs.sweep_leftover_work_dirs()
    assert candidate.exists(), "replacement candidate must be left"
    assert (candidate / "payload").read_text() == "replacement"
    assert (displaced / "payload").read_text() == "original"
    assert removed == []
    assert events == [("bundle_work_dir_left", {"path": str(candidate), "reason": "changed"})]


def test_g2_recursion_failure_keeps_worker_starting(temp_root, tmp_path, events, monkeypatch):
    """A failing removal leaves its folder and the worker still drains normally."""
    candidate = _marked(temp_root / "sutradhara-bundle-deep")
    other = _marked(temp_root / "sutradhara-bundle-other")
    original_remove = work_dirs.shutil.rmtree

    @wraps(original_remove)
    def recurse(path, *args, **kwargs):
        if Path(path).name == candidate.name:
            raise RecursionError("nested cleanup exhausted recursion")
        return original_remove(path, *args, **kwargs)

    url = f"sqlite:///{tmp_path / 'recursion-worker.db'}"
    engine = make_engine(url)
    create_all(engine)
    engine.dispose()
    monkeypatch.setenv("SUTRADHARA_DB_URL", url)
    with monkeypatch.context() as patch:
        patch.setattr(work_dirs.shutil, "rmtree", recurse)
        result = CliRunner().invoke(worker_cmd, ["--once"])
    assert result.exit_code == 0, "cleanup recursion must not prevent worker startup"
    assert "worker drained 0 job(s)" in result.output
    assert candidate.is_dir()
    assert not other.exists()
    failures = [fields for event, fields in events if event == "bundle_work_dir_left"]
    assert failures == [
        {
            "path": str(candidate),
            "reason": "error:RecursionError",
            "error": "nested cleanup exhausted recursion",
        }
    ]
    descriptor = os.open(candidate, work_dirs._DIRECTORY_FLAGS)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
    finally:
        os.close(descriptor)


@pytest.mark.parametrize("failure", ["lock", "exclusive-create"])
def test_g3_fallback_preserves_existing_marker(temp_root, events, monkeypatch, failure):
    """Neither a refused lock nor exclusive-create failure owns the existing marker."""
    original_lock = work_dirs.fcntl.flock

    def existing_marker(descriptor, operation):
        if failure == "exclusive-create":
            original_lock(descriptor, operation)
        marker = os.open(
            ".sutradhara-work", os.O_WRONLY | os.O_CREAT | os.O_EXCL, dir_fd=descriptor
        )
        try:
            os.write(marker, b"pre-existing marker")
        finally:
            os.close(marker)
        if failure == "lock":
            raise BlockingIOError(errno.EAGAIN, "lock refused")

    monkeypatch.setattr(work_dirs.fcntl, "flock", existing_marker)
    with work_dirs.bundle_work_dir("sutradhara-bundle-existing-") as name:
        marker = Path(name) / ".sutradhara-work"
        assert marker.exists(), "pre-existing marker must survive maker fallback"
        assert marker.read_bytes() == b"pre-existing marker"
    assert [event for event, _ in events] == ["bundle_work_dir_unlocked"]


def test_g3_fallback_removes_its_own_partial_marker(temp_root, events, monkeypatch):
    """After exclusive creation, a write failure still removes this maker's marker."""

    def fail_identity(_):
        raise OSError(errno.EIO, "marker identity unavailable")

    monkeypatch.setattr(work_dirs, "_identity", fail_identity)
    with work_dirs.bundle_work_dir("sutradhara-bundle-partial-") as name:
        assert not (Path(name) / ".sutradhara-work").exists()
    assert [event for event, _ in events] == ["bundle_work_dir_unlocked"]


def test_g1_refuses_unsafe_rmtree(temp_root, events, monkeypatch):
    """A platform without descriptor-safe recursive deletion leaves the candidate."""
    candidate = _marked(temp_root / "sutradhara-bundle-unsafe")
    monkeypatch.setattr(work_dirs.shutil.rmtree, "avoids_symlink_attacks", False)
    assert work_dirs.sweep_leftover_work_dirs() == []
    assert candidate.is_dir()
    assert events[-1][1]["reason"] == f"error:{errno.errorcode[errno.ENOTSUP]}"
    assert "safe removal is unavailable" in events[-1][1]["error"]


def test_g4_outer_error_names_resolved_root(temp_root, events, monkeypatch):
    """A root scan error reports the selected root, independent of tempfile's cache."""

    def fail_scan(_):
        raise PermissionError(errno.EACCES, "scan refused")

    with monkeypatch.context() as patch:
        patch.setattr(work_dirs.tempfile, "gettempdir", lambda: str(temp_root))
        patch.setattr(work_dirs.tempfile, "tempdir", None)
        patch.setattr(work_dirs.os, "scandir", fail_scan)
        assert work_dirs.sweep_leftover_work_dirs() == []
    assert events == [
        (
            "bundle_work_dir_left",
            {
                "path": str(temp_root),
                "reason": "error:EACCES",
                "error": "[Errno 13] scan refused",
            },
        )
    ]


def test_t2_sweep_uses_configured_root(temp_root, tmp_path, monkeypatch, events):
    """The worker sweeps marked dead folders only in the configured work root."""
    temporary = _dead_folder()
    root = tmp_path / "configured-work"
    root.mkdir()
    monkeypatch.setenv("SUTRA_BUNDLE_WORK_DIR", str(root))
    configured = _dead_folder()
    assert configured.parent == root
    assert work_dirs.sweep_leftover_work_dirs() == [str(configured)]
    assert temporary.is_dir()
    assert not configured.exists()
    assert events == [("bundle_work_dir_swept", {"path": str(configured)})]


@pytest.mark.parametrize("kind", ["relative", "missing", "link", "link-slash"])
def test_t2_invalid_setting_makes_nothing(temp_root, tmp_path, monkeypatch, events, kind):
    """Both entry points reject the same raw value before creating any folder."""
    existing = tmp_path / "existing"
    existing.mkdir()
    link = tmp_path / "linked"
    link.symlink_to(existing, target_is_directory=True)
    monkeypatch.chdir(tmp_path)
    value = {
        "relative": "existing",
        "missing": str(tmp_path / "missing"),
        "link": str(link),
        "link-slash": str(link) + "/",
    }[kind]
    monkeypatch.setenv("SUTRA_BUNDLE_WORK_DIR", value)
    expected = (
        "SUTRA_BUNDLE_WORK_DIR must be an absolute existing directory "
        f"that is not a symbolic link and has no '..' component, not {value!r}"
    )
    before = sorted(tmp_path.rglob("*"))
    temporary_before = sorted(temp_root.rglob("*"))
    with (
        pytest.raises(ValueError, match="SUTRA_BUNDLE_WORK_DIR") as caught,
        work_dirs.bundle_work_dir("sutradhara-bundle-invalid-"),
    ):
        pytest.fail("invalid setting reached the work body")
    assert str(caught.value) == expected
    assert work_dirs.sweep_leftover_work_dirs() == []
    assert events == [
        (
            "bundle_work_dir_left",
            {"path": value, "reason": "invalid-setting", "error": expected},
        )
    ]
    assert sorted(tmp_path.rglob("*")) == before
    assert sorted(temp_root.rglob("*")) == temporary_before


@pytest.mark.parametrize("value", [None, ""])
def test_t2_default_root_for_maker_and_sweep(temp_root, monkeypatch, value):
    """Unset and empty retain the process's temporary directory for both routes."""
    if value is None:
        monkeypatch.delenv("SUTRA_BUNDLE_WORK_DIR", raising=False)
    else:
        monkeypatch.setenv("SUTRA_BUNDLE_WORK_DIR", value)
    with work_dirs.bundle_work_dir("sutradhara-bundle-default-") as raw:
        assert Path(raw).parent == temp_root
    leftover = _marked(temp_root / "sutradhara-bundle-leftover")
    assert work_dirs.sweep_leftover_work_dirs() == [str(leftover)]


def test_t2_invalid_setting_flush_preserves_bundle(temp_root, tmp_path, monkeypatch):
    """The real flush propagates the exact setting error before any claim or attempt."""
    from sqlalchemy import select

    from sutradhara.catalog.models import Bundle, BundleCopyWriteAttempt
    from sutradhara.catalog.session import session_scope
    from tests.test_archive_flush_map import _two_member_bundle
    from tests.test_single_wrap import _flush

    engine = make_engine(f"sqlite:///{tmp_path / 'invalid-setting.db'}")
    create_all(engine)
    try:
        bundle_id, backend = _two_member_bundle(engine, tmp_path)
        with session_scope(engine) as session:
            before = session.get(Bundle, bundle_id).status
        monkeypatch.setenv("SUTRA_BUNDLE_WORK_DIR", "relative-work")
        with pytest.raises(ValueError, match="SUTRA_BUNDLE_WORK_DIR") as caught:
            _flush(engine, bundle_id, backend)
        assert str(caught.value) == (
            "SUTRA_BUNDLE_WORK_DIR must be an absolute existing directory "
            "that is not a symbolic link and has no '..' component, not 'relative-work'"
        )
        with session_scope(engine) as session:
            assert session.get(Bundle, bundle_id).status == before
            assert list(session.scalars(select(BundleCopyWriteAttempt))) == []
        assert list(temp_root.glob("sutradhara-bundle-*")) == []
    finally:
        engine.dispose()


@pytest.mark.parametrize(
    ("entry_point", "through_link"),
    [("maker", False), ("sweep", False), ("maker", True)],
    ids=["maker-dotdot", "sweep-dotdot", "maker-link-dotdot"],
)
def test_fix1_dotdot_setting_is_rejected(
    temp_root, tmp_path, monkeypatch, events, entry_point, through_link
):
    """Reject dot-dot before mkdtemp can create a folder under a different spelling."""
    ancestor = tmp_path / "a"
    ancestor.mkdir()
    (tmp_path / "work").mkdir()
    if through_link:
        target = tmp_path / "x" / "y"
        target.mkdir(parents=True)
        (tmp_path / "x" / "work").mkdir()
        (ancestor / "link").symlink_to(target, target_is_directory=True)
        root = ancestor / "link" / ".." / "work"
        assert not (ancestor / "work").exists()
    else:
        root = ancestor / ".." / "work"
    # All three former validation checks accept this spelling.
    assert root.is_absolute()
    assert root.is_dir()
    assert not root.is_symlink()
    value = str(root)
    monkeypatch.setenv("SUTRA_BUNDLE_WORK_DIR", value)
    expected = (
        "SUTRA_BUNDLE_WORK_DIR must be an absolute existing directory "
        f"that is not a symbolic link and has no '..' component, not {value!r}"
    )
    before = sorted(tmp_path.rglob("*"))
    temporary_before = sorted(temp_root.rglob("*"))
    if entry_point == "maker":
        with (
            pytest.raises(ValueError, match="SUTRA_BUNDLE_WORK_DIR") as caught,
            work_dirs.bundle_work_dir("sutradhara-bundle-dotdot-"),
        ):
            pass
        assert str(caught.value) == expected
        assert events == []
    else:
        assert work_dirs.sweep_leftover_work_dirs() == []
        assert events == [
            (
                "bundle_work_dir_left",
                {"path": value, "reason": "invalid-setting", "error": expected},
            )
        ]
    assert sorted(tmp_path.rglob("*")) == before
    assert sorted(temp_root.rglob("*")) == temporary_before


_U11_AREA_SOURCES = (
    "SUTRADHARA_RETENTION_LANDING_ROOTS",
    "SUTRA_RECEIVE_LANDING_ROOT",
    "SUTRADHARA_RETENTION_TOMBSTONE_ROOT",
    "SUTRA_INCOMING_ROOT",
    "SUTRA_SHARE_ROOT",
    "default gRPC landing",
)


def _u11_delivery_area(tmp_path, monkeypatch, source):
    """Isolate the protected-area union, including a default the base lacks a seam for."""
    for setting in _U11_AREA_SOURCES[:-1]:
        monkeypatch.delenv(setting, raising=False)
    default = tmp_path / "default-landing"
    monkeypatch.setattr(work_dirs, "_DEFAULT_GRPC_LANDING_ROOT", default, raising=False)
    area = default if source == "default gRPC landing" else tmp_path / source.lower()
    area.mkdir()
    if source == "SUTRADHARA_RETENTION_LANDING_ROOTS":
        first = tmp_path / "first-retention-landing"
        monkeypatch.setenv(source, os.pathsep.join((str(first), str(area))))
    elif source != "default gRPC landing":
        monkeypatch.setenv(source, str(area))
    if source in ("SUTRA_RECEIVE_LANDING_ROOT", "default gRPC landing"):
        monkeypatch.setenv("SUTRADHARA_RETENTION_LANDING_ROOTS", str(tmp_path / "other-retention"))
    if source == "default gRPC landing":
        monkeypatch.setenv("SUTRA_RECEIVE_LANDING_ROOT", str(tmp_path / "other-receive"))
    return area


@pytest.mark.parametrize("source", _U11_AREA_SOURCES)
@pytest.mark.parametrize("placement", ["equal", "beneath", "parent-link"])
def test_u11_delivery_area_refuses_work_root(tmp_path, monkeypatch, source, placement):
    """No explicit work directory may live at or beneath any delivery area."""
    area = _u11_delivery_area(tmp_path, monkeypatch, source)
    if placement == "equal":
        root = area
    else:
        (area / "work").mkdir()
        parent = area
        if placement == "parent-link":
            parent = tmp_path / "outside-link"
            parent.symlink_to(area, target_is_directory=True)
        root = parent / "work"
    monkeypatch.setenv("SUTRA_BUNDLE_WORK_DIR", str(root))
    with (
        pytest.raises(ValueError, match="SUTRA_BUNDLE_WORK_DIR") as caught,
        work_dirs.bundle_work_dir("sutradhara-bundle-u11-"),
    ):
        pass
    assert "SUTRA_BUNDLE_WORK_DIR" in str(caught.value)
    assert source in str(caught.value)
    assert str(area) in str(caught.value)
    assert list(tmp_path.rglob("sutradhara-bundle-*")) == []


@pytest.mark.parametrize("source", _U11_AREA_SOURCES)
@pytest.mark.parametrize("sibling", ["work", "<area>2"])
def test_u11_delivery_area_sibling_is_accepted(tmp_path, monkeypatch, source, sibling):
    """A sibling is outside the protected area even with the same parent or a shared name prefix."""
    area = _u11_delivery_area(tmp_path, monkeypatch, source)
    root = tmp_path / (area.name + "2" if sibling == "<area>2" else sibling)
    root.mkdir()
    assert root.parent == area.parent
    monkeypatch.setenv("SUTRA_BUNDLE_WORK_DIR", str(root))
    with work_dirs.bundle_work_dir("sutradhara-bundle-u11-") as raw:
        assert Path(raw).parent == root
        assert Path(raw).is_dir()
    assert list(root.iterdir()) == []


def test_u11_sweep_leaves_work_in_delivery_area(tmp_path, monkeypatch, events):
    """An invalid work setting leaves marked leftovers untouched and reports why."""
    source = "SUTRA_RECEIVE_LANDING_ROOT"
    area = _u11_delivery_area(tmp_path, monkeypatch, source)
    root = area / "work"
    root.mkdir()
    leftover = _marked(root / "sutradhara-bundle-leftover")
    monkeypatch.setenv("SUTRA_BUNDLE_WORK_DIR", str(root))
    assert work_dirs.sweep_leftover_work_dirs() == []
    assert leftover.is_dir()
    (event,) = events
    assert event[0] == "bundle_work_dir_left"
    assert event[1]["reason"] == "invalid-setting"
    assert event[1]["path"] == str(root)
    assert all(text in event[1]["error"] for text in ("SUTRA_BUNDLE_WORK_DIR", source, str(area)))


@pytest.mark.parametrize("value", [None, ""])
def test_u11_default_tempdir_inside_delivery_area_is_unchanged(tmp_path, monkeypatch, value):
    """Only an explicit nonempty setting is subject to the delivery-area guard."""
    area = _u11_delivery_area(tmp_path, monkeypatch, "SUTRA_RECEIVE_LANDING_ROOT")
    root = area / "temporary"
    root.mkdir()
    monkeypatch.setattr(tempfile, "tempdir", str(root))
    if value is None:
        monkeypatch.delenv("SUTRA_BUNDLE_WORK_DIR", raising=False)
    else:
        monkeypatch.setenv("SUTRA_BUNDLE_WORK_DIR", value)
    with work_dirs.bundle_work_dir("sutradhara-bundle-u11-") as raw:
        assert Path(raw).parent == root
        assert Path(raw).is_dir()
    assert list(root.iterdir()) == []


def test_default_landing_roots_agree():
    """The work-root guard's default landing area is the one the gRPC server commands default to."""
    from sutradhara.api import sources
    from sutradhara.grpc import server

    assert work_dirs._DEFAULT_GRPC_LANDING_ROOT == sources.DEFAULT_LANDING_ROOT
    assert sources.DEFAULT_LANDING_ROOT == server.DEFAULT_LANDING_ROOT


def test_progress_checks_directory_lock_and_marker_across_processes(temp_root):
    from sutradhara.job_progress import find_live_work_dir

    child, path = _child()
    try:
        assert work_dirs.work_root() == temp_root
        assert find_live_work_dir("child") == path
        marker = path / ".sutradhara-work"
        identity = marker.read_bytes()
        marker.write_bytes(b"0:0")
        assert find_live_work_dir("child") is None
        marker.write_bytes(identity)
    finally:
        child.kill()
        child.communicate(timeout=20)

    descriptor = os.open(path, work_dirs.DIRECTORY_FLAGS)
    try:
        assert work_dirs.marker_matches(descriptor)
        # A marker lock cannot substitute for the worker's directory lock.
        with marker.open("rb") as handle:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
            assert find_live_work_dir("child") is None
    finally:
        os.close(descriptor)

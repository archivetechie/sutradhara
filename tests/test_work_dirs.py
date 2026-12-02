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
from pathlib import Path

import pytest
from click.testing import CliRunner

from sutradhara import work_dirs
from sutradhara.catalog.session import create_all, make_engine
from sutradhara.cli.worker import worker_cmd


@pytest.fixture
def temp_root(tmp_path, monkeypatch):
    """Set both TMPDIR and its in-process cache; each test owns this whole root."""
    root = tmp_path / "temporary"
    root.mkdir()
    monkeypatch.setenv("TMPDIR", str(root))
    monkeypatch.setattr(tempfile, "tempdir", str(root))
    return root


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


def test_w4_flush_and_restore_makers(tmp_path, monkeypatch):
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

    def build(self, **kwargs):
        _assert_locked(kwargs["work_dir"])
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
                roots = list(Path(tempfile.gettempdir()).glob("sutradhara-bundle-restore-*"))
                assert len(roots) == 1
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


def test_w4_repair_maker(tmp_path, monkeypatch):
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

    class Builder(_OutputsBuilder):
        def build(self, **kwargs):
            _assert_locked(kwargs["work_dir"])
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

    def fail(_):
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

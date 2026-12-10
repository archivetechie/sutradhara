"""U4-F2a: refuse unreadable deliveries without holding up their neighbours."""

from __future__ import annotations

import errno
import json
import os
import stat
from contextlib import contextmanager
from pathlib import Path

import pytest
from sqlalchemy import select

from sutradhara import intake_watch as watch
from sutradhara.catalog.models import IngestItem
from sutradhara.catalog.session import session_scope
from sutradhara.intake import publish_intake_marker, register_intake
from sutradhara_receive import core, receive_source, validate_bag
from tests.test_intake_watch import _watch
from tests.test_intake_watch import engine as engine
from tests.test_receive_front_door import _c1_scandir_fault


def _receive_bag(parent, name="a-delivery", *, files=("top.mov",), landing=None):
    """Use production receive, with explicit ids to fix candidate ordering."""
    source = parent / f"source-{name}"
    source.mkdir(parents=True)
    for member in files:
        path = source / member
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(member.encode())
    return receive_source(
        source,
        landing=landing if landing is not None else parent / "landing",
        source_kind="card",
        operator="op",
        artifactclass="video-master",
        intake_id_minter=lambda *_args: name,
    ).intake_dir


def _simulate_denied_read(monkeypatch, folder):
    """Open succeeds, readdir fails; native hashing fails on that payload too."""
    _c1_scandir_fault(
        monkeypatch,
        folder,
        "advance",
        PermissionError(errno.EACCES, "Permission denied", str(folder)),
    )
    native = core._native
    assert native is not None, "this proof requires the installed native extension"

    class Native:
        def __getattr__(self, name):
            return getattr(native, name)

        def hash_payload_tree_json(self, root, **kwargs):
            if folder.is_relative_to(Path(root)):
                raise RuntimeError(f"Permission denied: {folder}")
            return native.hash_payload_tree_json(root, **kwargs)

    monkeypatch.setattr(core, "_native", Native())


def _register(engine, root):
    """Commit before publishing the deferred quarantine marker, as the watcher does."""
    with session_scope(engine) as session:
        outcome = register_intake(
            session, root, cache_root=root.parent.parent / "cache", cloud_backend_name="none"
        )
    publish_intake_marker(outcome.marker)
    return outcome


def _assert_quarantine(root, *, denied="imported", members=()):
    """Pin the operator-visible reason and folder, and exclude unknown missing members."""
    marker = json.loads((root / "intake.quarantined.json").read_text())
    assert marker["reason"] == "bag-invalid"
    assert any(
        error.startswith(f"cannot list data/{denied}: ") for error in marker["details"]["errors"]
    )
    assert not set(members).intersection(marker["details"].get("missing", []))
    return marker


@contextmanager
def _deny_folder(folder):
    """Restore access even when the real permission-denial proof fails."""
    mode = stat.S_IMODE(folder.stat().st_mode)
    folder.chmod(0)
    try:
        yield
    finally:
        folder.chmod(mode)


def test_t2_register_read_time_denial(engine, tmp_path, monkeypatch):
    """A readdir denial reaches FR1 refusal through the native fallback."""
    root = _receive_bag(tmp_path)
    denied = root / "data" / "imported"
    denied.mkdir()
    (denied / "extra.mov").write_bytes(b"extra")
    _simulate_denied_read(monkeypatch, denied)

    outcome = _register(engine, root)

    assert (outcome.status, outcome.reason) == ("quarantined", "bag-invalid")
    _assert_quarantine(root)


@pytest.mark.skipif(os.geteuid() == 0, reason="root bypasses chmod-based denial")
def test_t3a_register_denied_manifest_members(engine, tmp_path):
    """Unknown members below an unlistable folder are invalid, not incomplete."""
    members = ("imported/one.mov", "imported/two.mov")
    root = _receive_bag(tmp_path, files=("top.mov", *members))
    with _deny_folder(root / "data" / "imported"):
        outcome = _register(engine, root)
        assert (outcome.status, outcome.reason) == ("quarantined", "bag-invalid")
        _assert_quarantine(root, members=members)
        validation = validate_bag(root)
        assert validation.complete is True
        assert validation.valid is False
        assert validation.missing == []

    control = _receive_bag(tmp_path, "control", files=("imp/member.mov", "imported/clip.mov"))
    (control / "data" / "imported" / "clip.mov").unlink()
    with _deny_folder(control / "data" / "imp"):
        validation = validate_bag(control)
        assert validation.missing == ["imported/clip.mov"]
        assert any(error.startswith("cannot list data/imp: ") for error in validation.errors)


def _simulated_pair(parent, monkeypatch):
    """Place the denied extra folder on A, with a healthy B later in path order."""
    first = _receive_bag(parent)
    second = _receive_bag(parent, "b-delivery")
    denied = first / "data" / "imported"
    denied.mkdir()
    (denied / "extra.mov").write_bytes(b"extra")
    _simulate_denied_read(monkeypatch, denied)
    return first, second


def _assert_pair(events, first, second, engine, *, members=()):
    """Pin same-pass ordering, refusal details and the absence of admitted A items."""
    assert [(event.path, event.event, event.reason) for event in events] == [
        (first, "intake-quarantined", "bag-invalid"),
        (second, "intake-registered", None),
    ]
    marker = _assert_quarantine(first, members=members)
    assert events[0].payload()["details"]["errors"] == marker["details"]["errors"]
    with session_scope(engine) as session:
        assert (
            list(session.scalars(select(IngestItem).where(IngestItem.intake_id == first.name)))
            == []
        )
        assert (
            len(
                list(session.scalars(select(IngestItem).where(IngestItem.intake_id == second.name)))
            )
            == 1
        )


def test_t1_one_pass_read_time_denial(engine, tmp_path, monkeypatch):
    """One read-time listing failure refuses A and still registers B in this pass."""
    first, second = _simulated_pair(tmp_path, monkeypatch)
    events = _watch(first.parent, engine)
    snapshot = watch._stability_snapshot(first)
    assert snapshot.count(("data/imported", "unlistable", 0, 0)) == 1
    assert snapshot == watch._stability_snapshot(first)

    _assert_pair(events, first, second, engine)


def test_t1_watch_two_polls_read_time_denial(engine, tmp_path, monkeypatch):
    """The unreadable tree becomes stable and the foreground watcher returns."""
    first, second = _simulated_pair(tmp_path, monkeypatch)
    events = watch.watch_landing(
        first.parent,
        engine=engine,
        max_iterations=2,
        stable_polls=2,
        settle_seconds=0,
        validation_attempts=1,
        cache_root=tmp_path / "cache",
        cloud_backend_name="none",
        use_lock=False,
        sleep=lambda _seconds: None,
    )
    assert [event.event for event in events] == [
        "watch-start",
        "intake-skipped",
        "intake-skipped",
        "intake-quarantined",
        "intake-registered",
        "watch-stop",
    ]
    assert [(event.path, event.reason) for event in events[1:3]] == [
        (first, "not-stable"),
        (second, "not-stable"),
    ]
    _assert_pair(events[3:5], first, second, engine)


@pytest.mark.skipif(os.geteuid() == 0, reason="root bypasses chmod-based denial")
def test_t3b_watch_denied_manifest_members(engine, tmp_path):
    """The real local denial records both unreadable manifest paths and keeps B moving."""
    members = ("imported/one.mov", "imported/two.mov")
    first = _receive_bag(tmp_path, files=("top.mov", *members))
    second = _receive_bag(tmp_path, "b-delivery")
    with _deny_folder(first / "data" / "imported"):
        events = _watch(first.parent, engine)
        snapshot = watch._stability_snapshot(first)
        assert snapshot.count(("data/imported", "unlistable", 0, 0)) == 1
        for member in members:
            assert (f"data/{member}", "unreadable", 0, 0) in snapshot
        _assert_pair(events, first, second, engine, members=members)


@pytest.mark.parametrize("operation", ["exists", "is_dir"])
@pytest.mark.parametrize("transient", [False, True])
def test_t4_discovery_failure_keeps_held_verdict(
    engine, tmp_path, monkeypatch, operation, transient
):
    """A child's unknown membership preserves its memo and does not hide B."""
    first = _receive_bag(tmp_path)
    second = _receive_bag(tmp_path, "b-delivery")
    state = watch.WatchState()
    held = ((), watch.WatchEvent(event="intake-validation-retry", path=first), 1.0)
    state.held_verdicts[first] = held
    fault = OSError(errno.EIO if transient else errno.EACCES, "discovery denied")
    method = getattr(Path, operation)
    target = first / "intake.json" if operation == "exists" else first

    def failed(path, *args, **kwargs):
        if path == target:
            raise fault
        return method(path, *args, **kwargs)

    monkeypatch.setattr(Path, operation, failed)
    events = _watch(first.parent, engine, state=state)

    assert [(event.path, event.event) for event in events] == [
        (first, "intake-validation-retry" if transient else "intake-error"),
        (second, "intake-registered"),
    ]
    assert events[0].reason == ("share-transient" if transient else "PermissionError")
    assert events[0].status == ("retry" if transient else "error")
    assert events[0].error == str(fault)
    assert state.held_verdicts[first] is held


@pytest.mark.parametrize("transient", [False, True])
def test_t5_candidate_backstop(engine, tmp_path, monkeypatch, transient):
    """An escaped exception is a per-candidate event in one-shot and looping runs."""
    first = _receive_bag(tmp_path)
    second = _receive_bag(tmp_path, "b-delivery")
    process = watch._process_candidate
    fault = (
        OSError(errno.EIO, "share read failed") if transient else RuntimeError("candidate failed")
    )

    def failed(candidate, **kwargs):
        if candidate == first:
            raise fault
        return process(candidate, **kwargs)

    monkeypatch.setattr(watch, "_process_candidate", failed)
    state = watch.WatchState()
    events = _watch(first.parent, engine, state=state)
    assert [(event.path, event.event) for event in events] == [
        (first, "intake-validation-retry" if transient else "intake-error"),
        (second, "intake-registered"),
    ]
    assert events[0].reason == ("share-transient" if transient else "RuntimeError")
    assert events[0].error == str(fault)
    assert state.error_counts == ({} if transient else {first: 1})
    assert watch.read_verification_progress(first) is None
    events = watch.watch_landing(
        first.parent,
        engine=engine,
        max_iterations=2,
        stable_polls=1,
        settle_seconds=0,
        cache_root=tmp_path / "cache",
        cloud_backend_name="none",
        use_lock=False,
        sleep=lambda _seconds: None,
    )
    assert events[0].event == "watch-start"
    assert events[-1].event == "watch-stop"
    assert [event.path for event in events[1:-1]] == [first, second, first, second]
    assert [event.event for event in events[1:-1:2]] == [
        "intake-validation-retry" if transient else "intake-error"
    ] * 2
    assert watch.read_verification_progress(first) is None


def test_t6_snapshot_readable_tree_paths(tmp_path):
    """Match rglob's lexical paths, including a directory link without its descendants."""
    root = _receive_bag(tmp_path, files=("top.mov", "nested/child.mov", "nested/.dot"))
    data = root / "data"
    (data / "empty").mkdir()
    (data / "linked").symlink_to(data / "nested", target_is_directory=True)
    expected = {path.relative_to(root).as_posix() for path in data.rglob("*")}

    snapshot = watch._stability_snapshot(root)

    actual = {entry[0] for entry in snapshot if entry[0].startswith("data/")}
    assert actual == expected
    assert "data/linked" in actual
    assert "data/linked/child.mov" not in actual
    assert snapshot == watch._stability_snapshot(root)


@pytest.mark.parametrize("operation", ["open", "advance", "entry-type"])
@pytest.mark.parametrize("transient", [False, True])
def test_snapshot_directory_fault_classification(tmp_path, monkeypatch, operation, transient):
    """Snapshot listing/type denials are stable observations; share faults still raise."""
    root = _receive_bag(tmp_path, files=("top.mov", "nested/clip.mov"))
    folder = root / "data" / "nested"
    fault = OSError(errno.EIO if transient else errno.EACCES, "snapshot directory fault")
    _c1_scandir_fault(monkeypatch, folder, operation, fault)
    if transient:
        with pytest.raises(OSError, match="snapshot directory fault") as caught:
            watch._stability_snapshot(root)
        assert caught.value is fault
    else:
        snapshot = watch._stability_snapshot(root)
        kind = "unreadable" if operation == "entry-type" else "unlistable"
        assert snapshot.count(("data/nested", kind, 0, 0)) == 1
        assert snapshot == watch._stability_snapshot(root)


@pytest.mark.parametrize("operation", ["exists", "is_dir", "is_file", "root-exists"])
@pytest.mark.parametrize("transient", [False, True])
def test_snapshot_path_fault_classification(tmp_path, monkeypatch, operation, transient):
    """Member existence/type faults and payload-root faults keep their classification."""
    root = _receive_bag(tmp_path)
    target = root / "data" if operation == "root-exists" else root / "data" / "top.mov"
    method_name = "exists" if operation == "root-exists" else operation
    method = getattr(Path, method_name)
    fault = OSError(errno.EIO if transient else errno.EACCES, "snapshot path fault")

    def failed(path, *args, **kwargs):
        if path == target:
            raise fault
        return method(path, *args, **kwargs)

    monkeypatch.setattr(Path, method_name, failed)
    if transient:
        with pytest.raises(OSError, match="snapshot path fault") as caught:
            watch._stability_snapshot(root)
        assert caught.value is fault
    else:
        snapshot = watch._stability_snapshot(root)
        assert (target.relative_to(root).as_posix(), "unreadable", 0, 0) in snapshot
        assert snapshot == watch._stability_snapshot(root)


def test_root_listing_failure_does_not_prune_held_verdict(engine, tmp_path, monkeypatch):
    """Failure to enumerate the landing root keeps the existing root event and memo."""
    root = _receive_bag(tmp_path)
    state = watch.WatchState()
    held = ((), watch.WatchEvent(event="intake-validation-retry", path=root), 1.0)
    state.held_verdicts[root] = held
    iterdir = Path.iterdir
    fault = PermissionError(errno.EACCES, "landing listing denied")

    def failed(path):
        if path == root.parent:
            raise fault
        return iterdir(path)

    monkeypatch.setattr(Path, "iterdir", failed)
    events = _watch(root.parent, engine, state=state)
    assert [(event.path, event.event, event.reason, event.error) for event in events] == [
        (root.parent, "intake-error", "PermissionError", str(fault))
    ]
    assert state.held_verdicts[root] is held

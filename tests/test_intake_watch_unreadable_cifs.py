"""U4-F2a acceptance on an opt-in CIFS mount with server-side permission denial.

SUTRA_F2A_CIFS_ROOT is the mounted test root; SUTRA_F2A_CIFS_EXPORT names the
same root on the server filesystem. There are no site-path defaults: without
a configured CIFS root these tests skip. Sources and catalogue stay local.
"""

from __future__ import annotations

import os
import shutil
import stat
import time
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pytest

from sutradhara import handover_fs
from sutradhara import intake_watch as watch
from sutradhara_receive import validate_bag
from tests.test_intake_watch import _watch
from tests.test_intake_watch import engine as engine
from tests.test_intake_watch_unreadable import (
    _assert_pair,
    _assert_quarantine,
    _receive_bag,
    _register,
)


@pytest.fixture
def site(tmp_path):
    """Keep every mount write in one fresh subtree and require its matching export."""
    configured = os.environ.get("SUTRA_F2A_CIFS_ROOT")
    if not configured or not Path(configured).is_dir():
        pytest.skip("SUTRA_F2A_CIFS_ROOT does not name a directory on a CIFS mount")
    identity = handover_fs.share_identity(configured)
    if identity.magic not in handover_fs.CIFS_MAGICS:
        pytest.skip(f"SUTRA_F2A_CIFS_ROOT is on a file system of type {identity.magic:#x}")
    export = os.environ.get("SUTRA_F2A_CIFS_EXPORT")
    assert export, "SUTRA_F2A_CIFS_EXPORT must name the server-side root"
    assert Path(export).is_dir(), "SUTRA_F2A_CIFS_EXPORT must name the server-side root"
    root = Path(configured) / f"f2a-{uuid4().hex}"
    root.mkdir()
    try:
        yield SimpleNamespace(
            root=root,
            landing=root / "landing",
            export=Path(export) / root.name,
            local=tmp_path,
        )
    finally:
        shutil.rmtree(root)


@contextmanager
def _deny_on_server(site, request, folder, *, discovery=False):
    """Prove this case's actual denial mode and always restore the export permissions."""
    exported = site.export / folder.relative_to(site.root)
    mode = stat.S_IMODE(exported.stat().st_mode)
    pending = {folder / "intake.json"} if discovery else set(folder.iterdir())
    # Register before denial so assertion failures cannot strand an unreadable tree.
    request.addfinalizer(lambda: exported.chmod(mode))
    exported.chmod(0)
    try:
        # Receive may have cached child attributes before the server-side denial.
        # Expire those observations before checking the actual denial precondition.
        deadline = time.monotonic() + 10
        while pending:
            for child in tuple(pending):
                try:
                    child.stat()
                except PermissionError:
                    pending.remove(child)
            if not pending:
                break
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                pytest.fail(
                    "child stat must raise PermissionError on the mount within 10 seconds: "
                    + ", ".join(str(child) for child in sorted(pending))
                )
            time.sleep(min(0.25, remaining))
        if discovery:
            try:
                (folder / "intake.json").exists()
            except PermissionError:
                pass
            else:
                pytest.fail(
                    f"{folder / 'intake.json'}.exists() must raise PermissionError on the mount"
                )
        else:
            # Opening must succeed: a local-style open denial is not this acceptance arm.
            with (
                os.scandir(folder) as scan,
                pytest.raises(PermissionError, match="Permission denied"),
            ):
                next(scan)
        yield
    finally:
        exported.chmod(mode)


def test_t7_t1_one_pass_read_time_denial(engine, site, request):
    """A real readdir-denied extra folder refuses A while B registers in this pass."""
    first = _receive_bag(site.local, landing=site.landing)
    second = _receive_bag(site.local, "b-delivery", landing=site.landing)
    denied = first / "data" / "imported"
    denied.mkdir()
    (denied / "extra.mov").write_bytes(b"extra")
    with _deny_on_server(site, request, denied):
        events = _watch(site.landing, engine)
        _assert_pair(events, first, second, engine)
        assert watch._stability_snapshot(first).count(("data/imported", "unlistable", 0, 0)) == 1


def test_t7_t2_register_read_time_denial(engine, site, request):
    """Standalone registration reaches the same bag-invalid refusal on CIFS."""
    root = _receive_bag(site.local, landing=site.landing)
    denied = root / "data" / "imported"
    denied.mkdir()
    (denied / "extra.mov").write_bytes(b"extra")
    with _deny_on_server(site, request, denied):
        outcome = _register(engine, root)
        assert (outcome.status, outcome.reason) == ("quarantined", "bag-invalid")
        _assert_quarantine(root)


def test_t7_t3a_register_denied_manifest_members(engine, site, request):
    """Denied manifest members are unknown; a missing sibling prefix stays missing."""
    members = ("imported/one.mov", "imported/two.mov")
    root = _receive_bag(site.local, files=("top.mov", *members), landing=site.landing)
    with _deny_on_server(site, request, root / "data" / "imported"):
        outcome = _register(engine, root)
        assert (outcome.status, outcome.reason) == ("quarantined", "bag-invalid")
        _assert_quarantine(root, members=members)
        validation = validate_bag(root)
        assert validation.complete is True
        assert validation.valid is False
        assert validation.missing == []

    control = _receive_bag(
        site.local,
        "control",
        files=("imp/member.mov", "imported/clip.mov"),
        landing=site.landing,
    )
    (control / "data" / "imported" / "clip.mov").unlink()
    with _deny_on_server(site, request, control / "data" / "imp"):
        validation = validate_bag(control)
        assert validation.missing == ["imported/clip.mov"]
        assert any(error.startswith("cannot list data/imp: ") for error in validation.errors)


def test_t7_t3b_watch_denied_manifest_members(engine, site, request):
    """A fresh denied folder containing two manifest members cannot hold B up."""
    members = ("imported/one.mov", "imported/two.mov")
    first = _receive_bag(site.local, files=("top.mov", *members), landing=site.landing)
    second = _receive_bag(site.local, "b-delivery", landing=site.landing)
    with _deny_on_server(site, request, first / "data" / "imported"):
        events = _watch(site.landing, engine)
        _assert_pair(events, first, second, engine, members=members)
        snapshot = watch._stability_snapshot(first)
        assert snapshot.count(("data/imported", "unlistable", 0, 0)) == 1
        for member in members:
            assert (f"data/{member}", "unreadable", 0, 0) in snapshot


def test_t7_t4_discovery_failure_keeps_held_verdict(engine, site, request):
    """A delivery root denied by the server stays a child fault with its memo intact."""
    first = _receive_bag(site.local, landing=site.landing)
    second = _receive_bag(site.local, "b-delivery", landing=site.landing)
    state = watch.WatchState()
    held = ((), watch.WatchEvent(event="intake-validation-retry", path=first), 1.0)
    state.held_verdicts[first] = held
    with _deny_on_server(site, request, first, discovery=True):
        events = _watch(site.landing, engine, state=state)
        assert [(event.path, event.event, event.reason) for event in events] == [
            (first, "intake-error", "PermissionError"),
            (second, "intake-registered", None),
        ]
        assert events[0].error
        assert "Permission denied" in events[0].error
        assert state.held_verdicts[first] is held

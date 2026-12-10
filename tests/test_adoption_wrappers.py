"""U4-8 recovery, ownership, and parallel adoption contracts on local folders."""

from __future__ import annotations

import errno
import hashlib
import logging
import os
import threading
from contextlib import contextmanager
from pathlib import Path

import pytest
from click.testing import CliRunner

from sutradhara import intake_adopt as adopt
from sutradhara.cli.main import cli
from sutradhara_receive.core import BAGIT_TEXT, bag_info_text
from tests.test_intake_adopt import FILES, _cli_args, _tree
from tests.test_intake_adopt import adopt_site as adopt_site
from tests.test_intake_adopt import adopt_template as adopt_template


def wrapper(site, identifier="waiting", *, moved=False):
    """Plant the five adoption files, optionally moving the complete source into data."""
    path = site.landing / f".adopt-{identifier}"
    path.mkdir()
    for name in FILES:
        (path / name).write_text("", encoding="utf-8")
    (path / "bagit.txt").write_text(BAGIT_TEXT, encoding="utf-8")
    (path / "bag-info.txt").write_text(
        bag_info_text(
            {
                "Intake-Id": identifier,
                "Source-Ref": str(site.source),
                "Payload-Oxum": f"{len(b'original bytes')}.1",
                "Label": site.source.name,
            }
        ),
        encoding="utf-8",
    )
    if moved:
        site.source.rename(path / "data")
    return path


def other_folder(site):
    """A different delivery with its own name and payload."""
    other = site.share / "Other"
    other.mkdir()
    (other / "other.txt").write_bytes(b"other delivery")
    return other


def test_t1_overlapping_adoptions_leave_live_wrapper(adopt_site, monkeypatch):
    """The second receive completes while the first is paused before its source rename."""
    site = adopt_site
    other = other_folder(site)
    entered, release = threading.Event(), threading.Event()
    real = adopt._rename
    live = []
    failures = []
    results = []

    def rename(source, destination):
        if source == site.source:
            live.append(destination.parent)
            entered.set()
            assert release.wait(20)
        real(source, destination)

    def first():
        try:
            results.append(adopt.adopt_intake(site.source, **site.kwargs()))
        except BaseException as exc:
            failures.append(exc)

    monkeypatch.setattr(adopt, "_rename", rename)
    thread = threading.Thread(target=first)
    thread.start()
    try:
        assert entered.wait(10)
        before = _tree(live[0])
        second = adopt.adopt_intake(other, **site.kwargs())
        assert (second.path / "data" / "other.txt").read_bytes() == b"other delivery"
        assert _tree(live[0]) == before
    finally:
        release.set()
        thread.join(20)
    assert not thread.is_alive()
    assert failures == []
    assert len(results) == 1


def test_t1_lock_paths_and_own_id_collision(adopt_site, monkeypatch):
    from sutradhara.intake_adopt import adoption_lock_directory
    from sutradhara.jobs.worker_lock import exclusive_process_lock

    site = adopt_site
    directory = adoption_lock_directory(site.ro)
    assert directory == adoption_lock_directory(site.engine)
    assert directory == site.db.with_name(site.db.name + ".adoption-locks")
    identifier = "already-running"
    monkeypatch.setattr(adopt, "_mint_intake_id", lambda *a: identifier)
    before = _tree(site.share)
    lock = directory / f"{identifier}.lock"
    with (
        exclusive_process_lock(lock, purpose="adoption"),
        pytest.raises(adopt.AdoptionRefused) as refused,
    ):
        adopt.adopt_intake(site.source, **site.kwargs())
    assert refused.value.code == "id_collision"
    assert _tree(site.share) == before
    assert lock.is_file(), "lock paths must never be unlinked"


def test_t1_sweep_skips_locked_empty_wrapper(adopt_site):
    from sutradhara.intake_adopt import adoption_lock_directory
    from sutradhara.jobs.worker_lock import exclusive_process_lock

    site = adopt_site
    waiting = wrapper(site)
    before = _tree(waiting)
    lock = adoption_lock_directory(site.ro) / "waiting.lock"
    with exclusive_process_lock(lock, purpose="adoption"):
        adopt.adopt_intake(other_folder(site), **site.kwargs())
        assert _tree(waiting) == before
    assert lock.is_file()


def test_t2_inventory_failure_logs_before_unlink(adopt_site, monkeypatch, caplog):
    site = adopt_site
    before = _tree(site.source)
    inventory, unlink = adopt._inventory, os.unlink
    calls = 0
    removed = []
    caplog.set_level(logging.WARNING, logger=adopt.__name__)

    def drift(*args, **kwargs):
        nonlocal calls
        calls += 1
        rows = inventory(*args, **kwargs)
        return rows[:-1] if calls == 2 else rows

    def checked_unlink(name, *, dir_fd=None):
        assert "adoption wrapper cleanup" in caplog.text
        assert "sha256=" in caplog.text
        assert dir_fd is not None
        removed.append(name)
        return unlink(name, dir_fd=dir_fd)

    with monkeypatch.context() as patch:
        patch.setattr(adopt, "_inventory", drift)
        patch.setattr(os, "unlink", checked_unlink)
        with pytest.raises(adopt.AdoptionFailed):
            adopt.adopt_intake(site.source, **site.kwargs())
    assert _tree(site.source) == before
    assert list(site.landing.iterdir()) == []
    assert set(removed) == set(FILES)
    assert removed[-1] == "bag-info.txt"


@pytest.mark.parametrize("name", ["bagit.txt", "bag-info.txt"])
def test_t2_partial_metadata_write_removed(adopt_site, monkeypatch, name):
    site = adopt_site
    before = _tree(site.source)
    opened = Path.open

    class Writer:
        def __init__(self, stream):
            self.stream = stream

        def __enter__(self):
            self.stream.__enter__()
            return self

        def __exit__(self, *args):
            return self.stream.__exit__(*args)

        def write(self, data):
            self.stream.write(data[: len(data) // 2])
            self.stream.flush()
            raise OSError(errno.EIO, "half-written metadata")

    def partial(path, mode="r", *args, **kwargs):
        stream = opened(path, mode, *args, **kwargs)
        return Writer(stream) if mode == "xb" and path.name == name else stream

    monkeypatch.setattr(Path, "open", partial)
    with pytest.raises(adopt.AdoptionFailed):
        adopt.adopt_intake(site.source, **site.kwargs())
    assert _tree(site.source) == before
    assert list(site.landing.iterdir()) == []


def test_t3_next_adoption_removes_a(adopt_site, caplog):
    site = adopt_site
    waiting = wrapper(site)
    source = _tree(site.source)
    manifest = b"foreign manifest bytes\n"
    (waiting / "manifest-sha256.txt").write_bytes(manifest)
    adopt.adopt_intake(other_folder(site), **site.kwargs())
    assert not waiting.exists()
    assert _tree(site.source) == source
    assert "adoption wrapper cleanup" in caplog.text
    assert hashlib.sha256(manifest).hexdigest() in caplog.text
    assert "foreign manifest bytes" in caplog.text


@pytest.mark.parametrize("extra", ["foreign", "info-link", "data"])
def test_t3b_non_a_is_never_removed(adopt_site, extra):
    site = adopt_site
    waiting = wrapper(site)
    if extra == "foreign":
        (waiting / "sixth").write_bytes(b"foreign")
    elif extra == "info-link":
        info = waiting / "bag-info.txt"
        target = site.base / "valid-bag-info.txt"
        info.rename(target)
        info.symlink_to(target)
    else:
        (waiting / "data").mkdir()
    before = _tree(waiting)
    refusal = None
    try:
        adopt.adopt_intake(other_folder(site), **site.kwargs())
    except adopt.AdoptionRefused as exc:
        refusal = exc
    assert refusal is None or refusal.code == "adoption_residue"
    assert _tree(waiting) == before


def test_t4_b_refuses_only_its_named_delivery(adopt_site):
    site = adopt_site
    waiting = wrapper(site, moved=True)
    before = _tree(waiting)
    other = other_folder(site)
    assert adopt.inspect_folder(other, label=other.name, **site.kwargs()).file_count == 1
    assert adopt.adopt_intake(other, **site.kwargs()).path.is_dir()
    assert _tree(waiting) == before
    site.source.mkdir()
    (site.source / "new").write_bytes(b"replacement")
    for operation in (adopt.inspect_folder, adopt.adopt_intake):
        with pytest.raises(adopt.AdoptionRefused) as refused:
            operation(site.source, label=site.source.name, **site.kwargs())
        assert refused.value.code == "adoption_residue"


def test_t4_unreadable_info_refuses_other(adopt_site):
    site = adopt_site
    waiting = wrapper(site, moved=True)
    (waiting / "bag-info.txt").write_bytes(b"not bag info")
    other = other_folder(site)
    for operation in (adopt.inspect_folder, adopt.adopt_intake):
        with pytest.raises(adopt.AdoptionRefused) as refused:
            operation(other, label=other.name, **site.kwargs())
        assert refused.value.code == "adoption_residue"


def recovery_options(site):
    """The configured roots shared by CLI, console, and automatic recovery."""
    return {
        key: value
        for key, value in site.kwargs().items()
        if key not in {"operator", "artifactclass"}
    }


def leave_unknown_wrapper(site, monkeypatch):
    """Fail exposure and one observation; a fresh look can still read the complete B."""
    rename, lstat = adopt._rename, adopt._lstat
    unknown = []

    def fail(source, destination):
        if source.parent == site.landing:
            unknown.append(source)
            raise OSError(errno.EPERM, "exposure denied")
        rename(source, destination)

    def uncertain(path):
        if unknown and path == unknown[0]:
            unknown.clear()
            raise PermissionError(errno.EACCES, "cannot confirm exposure")
        return lstat(path)

    with monkeypatch.context() as patch:
        patch.setattr(adopt, "_rename", fail)
        patch.setattr(adopt, "_lstat", uncertain)
        with pytest.raises(adopt.AdoptionFailed):
            adopt.adopt_intake(site.source, **site.kwargs())
    (waiting,) = site.landing.iterdir()
    assert waiting.name.startswith(".adopt-")
    assert (waiting / "data").is_dir()
    assert not site.source.exists()
    return waiting


def test_t5_confirmed_exposure_failure_puts_back(adopt_site, monkeypatch):
    site = adopt_site
    before = _tree(site.source)
    rename = adopt._rename

    def fail(source, destination):
        if source.parent == site.landing:
            raise OSError(errno.EPERM, "exposure denied")
        rename(source, destination)

    with monkeypatch.context() as patch:
        patch.setattr(adopt, "_rename", fail)
        with pytest.raises(adopt.AdoptionFailed) as failed:
            adopt.adopt_intake(site.source, **site.kwargs())
    assert _tree(site.source) == before
    assert list(site.landing.iterdir()) == []
    assert "put-back" in str(failed.value)
    result = adopt.adopt_intake(site.source, **site.kwargs())
    assert _tree(result.path / "data") == before


def test_t6_unknown_exposure_waits_for_action(adopt_site, monkeypatch):
    site = adopt_site
    before = _tree(site.source)
    waiting = leave_unknown_wrapper(site, monkeypatch)
    from sutradhara.intake_adopt import put_back_wrapper

    assert put_back_wrapper(waiting.name, **recovery_options(site)).status == "put-back"
    assert _tree(site.source) == before
    assert not waiting.exists()
    assert put_back_wrapper(waiting.name, **recovery_options(site)).status == "nothing"


@pytest.mark.parametrize(
    "obstacle", ["count", "bytes", "missing-parent", "occupied", "rename-race"]
)
def test_t6_put_back_refuses_without_moving(adopt_site, monkeypatch, obstacle):
    from sutradhara.intake_adopt import put_back_wrapper

    site = adopt_site
    waiting = wrapper(site, moved=True)
    info_path = waiting / "bag-info.txt"
    info = adopt.read_bag_info(info_path)
    if obstacle in {"count", "bytes"}:
        info["Payload-Oxum"] = "14.2" if obstacle == "count" else "15.1"
    elif obstacle == "missing-parent":
        info["Source-Ref"] = str(site.share / "missing-parent" / site.source.name)
    elif obstacle == "occupied":
        site.source.mkdir()
        (site.source / "foreign").write_bytes(b"occupied")
    else:
        rename = adopt.handover_fs.rename_noreplace

        def occupied(source, destination):
            destination.mkdir()
            (destination / "foreign").write_bytes(b"occupied")
            rename(source, destination)

        monkeypatch.setattr(adopt.handover_fs, "rename_noreplace", occupied)
    info_path.write_text(bag_info_text(info), encoding="utf-8")
    before = _tree(waiting)
    result = put_back_wrapper(waiting.name, **recovery_options(site))
    assert result.status == "refused"
    assert result.listing
    assert _tree(waiting) == before
    if obstacle == "missing-parent":
        assert not (site.share / "missing-parent").exists()
    if obstacle in {"occupied", "rename-race"}:
        assert (site.source / "foreign").read_bytes() == b"occupied"


def test_t1_action_refuses_live_wrapper(adopt_site):
    from sutradhara.intake_adopt import adoption_lock_directory, put_back_wrapper
    from sutradhara.jobs.worker_lock import exclusive_process_lock

    site = adopt_site
    waiting = wrapper(site, moved=True)
    before = _tree(waiting)
    with exclusive_process_lock(
        adoption_lock_directory(site.ro) / "waiting.lock", purpose="adoption"
    ):
        result = put_back_wrapper(waiting.name, **recovery_options(site))
    assert result.status == "refused"
    assert result.code == "adoption_running"
    assert result.line == "this receive is still running"
    assert _tree(waiting) == before


@pytest.mark.parametrize("oxum", ["014.01", "14.1"])
def test_t6_put_back_compares_numeric_oxum(adopt_site, oxum):
    from sutradhara.intake_adopt import put_back_wrapper

    site = adopt_site
    before = _tree(site.source)
    waiting = wrapper(site, moved=True)
    path = waiting / "bag-info.txt"
    info = adopt.read_bag_info(path)
    info["Payload-Oxum"] = oxum
    path.write_text(bag_info_text(info), encoding="utf-8")
    assert put_back_wrapper(waiting.name, **recovery_options(site)).status == "put-back"
    assert _tree(site.source) == before
    assert not waiting.exists()


@pytest.mark.parametrize(
    "name", ["../escape", ".adopt-", ".ADOPT-x", ".adopt-a/b", ".adopt-a\\b", ".adopt-a\0b"]
)
def test_t6_invalid_name_touches_no_lock(adopt_site, name):
    from sutradhara.intake_adopt import adoption_lock_directory, put_back_wrapper

    site = adopt_site
    before = _tree(site.share)
    result = put_back_wrapper(name, **recovery_options(site))
    assert result.status == "refused"
    assert _tree(site.share) == before
    assert not adoption_lock_directory(site.ro).exists()


def test_t4_running_id_is_read_at_each_examination(adopt_site, monkeypatch):
    site = adopt_site
    for name in (".adopt-A", ".adopt-B"):
        entry = site.landing / name
        entry.mkdir()
        (entry / "foreign").write_bytes(b"held")
    real = adopt._lstat
    running = None
    reads = []

    def lstat(path):
        nonlocal running
        if path == site.landing / ".adopt-A":
            running = "B"
        assert path != site.landing / ".adopt-B", "the newly running wrapper is exempt"
        return real(path)

    def current_id():
        reads.append(running)
        return running

    monkeypatch.setattr(adopt, "_lstat", lstat)
    with pytest.raises(adopt.AdoptionRefused) as refused:
        adopt.inspect_folder(
            site.source, label=site.source.name, running_intake_id=current_id, **site.kwargs()
        )
    assert refused.value.code == "adoption_residue"
    assert reads == [None, None, "B"]
    assert ".adopt-A" in str(refused.value)
    assert ".adopt-B" not in str(refused.value)


@pytest.mark.parametrize("listing_error", [False, True])
def test_r3_cleanup_failure_preserves_put_back(adopt_site, monkeypatch, listing_error):
    """A returned rename remains successful even if cleanup or its listing fails."""
    site = adopt_site
    before = _tree(site.source)
    waiting = wrapper(site, moved=True)

    def fail_cleanup(*args, **kwargs):
        raise OSError("cleanup denied")

    def fail_listing(*args, **kwargs):
        raise RuntimeError("listing denied")

    with monkeypatch.context() as patch:
        patch.setattr(adopt, "_remove_wrapper", fail_cleanup)
        if listing_error:
            patch.setattr(adopt, "_residue_listing", fail_listing)
        result = adopt.put_back_wrapper(waiting.name, **recovery_options(site))
    assert result.status == "put-back"
    assert result.code is None
    assert result.line == (
        f"Delivery put back at {site.source}. The holding folder {waiting.name} "
        "could not be removed: cleanup denied"
    )
    assert _tree(site.source) == before
    assert not (waiting / "data").exists()
    assert result.listing
    if listing_error:
        assert result.listing == [f"{str(site.landing)!r}: listing error: listing denied"]
    else:
        assert str(waiting) in "\n".join(result.listing)
    again = adopt.put_back_wrapper(waiting.name, **recovery_options(site))
    assert again.status == "removed"
    assert not waiting.exists()
    assert _tree(site.source) == before


@pytest.mark.parametrize(
    "check", ["source-error", "source-not-directory", "data-error", "data-present"]
)
def test_r3_post_move_check_preserves_put_back(adopt_site, monkeypatch, check):
    """Every post-move check is downstream of the successful delivery rename."""
    site = adopt_site
    before = _tree(site.source)
    waiting = wrapper(site, moved=True)
    rename, lstat = adopt.handover_fs.rename_noreplace, adopt._lstat
    moved = False
    errors = {
        "source-error": "post-move check denied",
        "source-not-directory": "put-back destination is not a real directory",
        "data-error": "post-move check denied",
        "data-present": "put-back payload is still present in the wrapper",
    }

    def move(source, destination):
        nonlocal moved
        rename(source, destination)
        moved = True

    def fail_check(path):
        if moved:
            if path == site.source:
                if check == "source-error":
                    raise OSError(errors[check])
                if check == "source-not-directory":
                    return lstat(waiting / "bagit.txt")
            if path == waiting / "data":
                if check == "data-error":
                    raise OSError(errors[check])
                if check == "data-present":
                    return lstat(site.source)
        return lstat(path)

    with monkeypatch.context() as patch:
        patch.setattr(adopt.handover_fs, "rename_noreplace", move)
        patch.setattr(adopt, "_lstat", fail_check)
        result = adopt.put_back_wrapper(waiting.name, **recovery_options(site))
    assert moved
    assert result.status == "put-back"
    assert result.line == (
        f"Delivery put back at {site.source}. The holding folder {waiting.name} "
        f"could not be removed: {errors[check]}"
    )
    assert str(waiting) in "\n".join(result.listing)
    assert _tree(site.source) == before
    assert not (waiting / "data").exists()
    assert adopt.put_back_wrapper(waiting.name, **recovery_options(site)).status == "removed"


@pytest.mark.parametrize("observed", ["moved", "not-moved", "both", "neither", "unreadable"])
def test_r3_rename_error_reports_observed_location(adopt_site, monkeypatch, observed):
    """A rename error is interpreted by two lstat observations, without a second move."""
    site = adopt_site
    before = _tree(site.source)
    waiting = wrapper(site, moved=True)
    rename, lstat = adopt.handover_fs.rename_noreplace, adopt._lstat
    elsewhere = site.share / "elsewhere"
    attempted = False

    def fail_move(source, destination):
        nonlocal attempted
        assert source == waiting / "data"
        assert destination == site.source
        assert not attempted, "the failed rename must not be retried"
        if observed in {"moved", "both"}:
            rename(source, destination)
        if observed == "both":
            source.mkdir()
            (source / "foreign").write_bytes(b"other directory")
        if observed == "neither":
            rename(source, elsewhere)
        attempted = True
        raise OSError("rename failed")

    def observe(path):
        if attempted and observed == "unreadable" and path == site.source:
            raise PermissionError("source observation denied")
        return lstat(path)

    with monkeypatch.context() as patch:
        patch.setattr(adopt.handover_fs, "rename_noreplace", fail_move)
        patch.setattr(adopt, "_lstat", observe)
        result = adopt.put_back_wrapper(waiting.name, **recovery_options(site))
    assert attempted
    if observed == "moved":
        assert result.status == "put-back"
        assert result.line == (
            f"Delivery put back at {site.source}. The move reported an error: rename failed"
        )
        assert _tree(site.source) == before
        assert not (waiting / "data").exists()
        assert adopt.put_back_wrapper(waiting.name, **recovery_options(site)).status == "removed"
    else:
        assert result.status == "refused"
        assert result.line == (
            "Put-back refused: rename failed"
            if observed == "not-moved"
            else "Put back could not confirm where the delivery is: rename failed"
        )
        actual = (
            site.source
            if observed == "both"
            else elsewhere
            if observed == "neither"
            else waiting / "data"
        )
        assert _tree(actual) == before
    assert str(waiting) in "\n".join(result.listing)


def test_r3_cli_cleanup_failure_exits_zero(adopt_site, monkeypatch):
    """The real CLI reports the completed move even while its holding folder remains."""
    site = adopt_site
    before = _tree(site.source)
    waiting = wrapper(site, moved=True)

    def fail_cleanup(*args, **kwargs):
        raise OSError("cleanup denied")

    monkeypatch.setattr(adopt, "_remove_wrapper", fail_cleanup)
    args = ["intake", "put-back", waiting.name]
    for key, value in recovery_options(site).items():
        if key != "engine":
            args.extend(["--" + key.replace("_", "-"), str(value)])
    result = CliRunner().invoke(cli, args)
    assert result.exit_code == 0, result.output
    assert result.stdout == (
        f"put-back: Delivery put back at {site.source}. The holding folder {waiting.name} "
        "could not be removed: cleanup denied\n"
    )
    assert str(waiting) in result.stderr
    assert _tree(site.source) == before
    assert not (waiting / "data").exists()


@pytest.mark.parametrize("outcome", ["put-back", "cleanup-failure", "refused"])
def test_r3_automatic_put_back_reports_current_location(adopt_site, monkeypatch, outcome):
    """Receive replaces its obsolete pre-recovery message only after a put-back."""
    site = adopt_site
    before = _tree(site.source)
    rename, put_back = adopt._rename, adopt.handover_fs.rename_noreplace

    def fail_exposure(source, destination):
        if source.parent == site.landing:
            raise OSError(errno.EPERM, "exposure denied")
        rename(source, destination)

    def fail_put_back(source, destination):
        if destination == site.source:
            raise OSError("put-back denied")
        put_back(source, destination)

    def fail_cleanup(*args, **kwargs):
        raise OSError("cleanup denied")

    monkeypatch.setattr(adopt, "_rename", fail_exposure)
    if outcome == "refused":
        monkeypatch.setattr(adopt.handover_fs, "rename_noreplace", fail_put_back)
    elif outcome == "cleanup-failure":
        monkeypatch.setattr(adopt, "_remove_wrapper", fail_cleanup)
    result = CliRunner().invoke(cli, _cli_args(site))
    assert result.exit_code == 1, result.output
    if outcome == "refused":
        assert "the folder is inside" in result.output
        assert "refused: Put-back refused: put-back denied" in result.output
        (waiting,) = site.landing.iterdir()
        assert _tree(waiting / "data") == before
        assert not site.source.exists()
    else:
        assert "the folder is inside" not in result.output
        assert f"put-back: Delivery put back at {site.source}" in result.output
        assert _tree(site.source) == before
        if outcome == "cleanup-failure":
            assert "could not be removed: cleanup denied" in result.output
        else:
            assert list(site.landing.iterdir()) == []


def test_r3_no_data_listing_reports_absence(adopt_site):
    """A refusal describes the current holding folder, without claiming a past move."""
    site = adopt_site
    waiting = wrapper(site)
    (waiting / "foreign").write_bytes(b"held")
    result = adopt.put_back_wrapper(waiting.name, **recovery_options(site))
    assert result.status == "refused"
    assert (
        f"  the folder adopted from {site.source} (start unknown) is not inside it (no data folder)"
    ) in result.listing
    assert all("the adoption did not move" not in line for line in result.listing)


@pytest.mark.parametrize("boundary", ["wrapper", "source-parent"])
def test_r4_automatic_put_back_keeps_sync_error(adopt_site, monkeypatch, boundary):
    """The real post-move error precedes the recovery line without a location claim."""
    site = adopt_site
    before = _tree(site.source)
    sync = adopt._sync_directory
    failures = []
    error = f"injected post-move {boundary} sync failure"

    def fail_sync(path):
        at_boundary = (
            path.parent == site.landing and path.name.startswith(".adopt-")
            if boundary == "wrapper"
            else path == site.source.parent
        )
        if not site.source.exists() and at_boundary:
            failures.append(path)
            raise OSError(errno.EIO, error)
        sync(path)

    monkeypatch.setattr(adopt, "_sync_directory", fail_sync)
    result = CliRunner().invoke(cli, _cli_args(site))
    assert result.exit_code == 1, result.output
    assert len(failures) == 1
    recovery_line = f"put-back: Delivery put back at {site.source}"
    assert error in result.output
    assert recovery_line in result.output
    assert result.output.index(error) < result.output.index(recovery_line)
    assert "the folder is inside" not in result.output
    assert _tree(site.source) == before
    assert list(site.landing.iterdir()) == []


@pytest.mark.parametrize("failure", ["unreadable-source", "pre-rename"])
def test_r4_automatic_location_follows_put_back_observation(adopt_site, monkeypatch, failure):
    """Only a confirmed still-inside refusal may keep the pre-recovery location line."""
    site = adopt_site
    before = _tree(site.source)
    rename, lstat, inventory = adopt._rename, adopt._lstat, adopt._inventory
    put_back = adopt.handover_fs.rename_noreplace
    attempted = False

    def fail_exposure(source, destination):
        if source.parent == site.landing:
            raise OSError(errno.EPERM, "exposure denied")
        rename(source, destination)

    def fail_put_back(source, destination):
        nonlocal attempted
        if destination == site.source:
            attempted = True
            raise OSError("automatic put-back rename failed")
        put_back(source, destination)

    def observe(path):
        if attempted and path == site.source:
            raise PermissionError("source observation denied")
        return lstat(path)

    def fail_inventory(*args, **kwargs):
        if kwargs.get("open_probe") is False:
            raise OSError("pre-put-back inventory denied")
        return inventory(*args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(adopt, "_rename", fail_exposure)
        if failure == "unreadable-source":
            patch.setattr(adopt.handover_fs, "rename_noreplace", fail_put_back)
            patch.setattr(adopt, "_lstat", observe)
        else:
            patch.setattr(adopt, "_inventory", fail_inventory)
        result = CliRunner().invoke(cli, _cli_args(site))
    assert result.exit_code == 1, result.output
    if failure == "unreadable-source":
        assert attempted
        assert (
            "refused: Put back could not confirm where the delivery is: "
            "automatic put-back rename failed"
        ) in result.output
        assert "the folder is inside" not in result.output
    else:
        assert not attempted
        assert "refused: Put-back refused: pre-put-back inventory denied" in result.output
        assert "the folder is inside" in result.output
    (waiting,) = site.landing.iterdir()
    assert _tree(waiting / "data") == before
    assert not site.source.exists()


def fail_put_back_lock_exit(monkeypatch, *, before_yield=False):
    """Raise on entry or after a real lock's normal release, without leaving it held."""
    lock = adopt.exclusive_process_lock

    @contextmanager
    def fail_exit(*args, **kwargs):
        with lock(*args, **kwargs) as held:
            if before_yield:
                raise OSError("lock entry failed")
            yield held
        raise OSError("lock exit failed")

    monkeypatch.setattr(adopt, "exclusive_process_lock", fail_exit)


@pytest.mark.parametrize("kind", ["B", "A", "missing", "held"])
def test_r4_lock_exit_preserves_recovery_answer(adopt_site, monkeypatch, kind):
    """Release errors append diagnostics while retaining status, own line and listing."""
    site = adopt_site
    before = _tree(site.source)
    name = ".adopt-waiting"
    if kind != "missing":
        waiting = wrapper(site, moved=kind == "B")
        if kind == "held":
            (waiting / "foreign").write_bytes(b"held")
    with monkeypatch.context() as patch:
        fail_put_back_lock_exit(patch)
        result = adopt.put_back_wrapper(name, **recovery_options(site))
    assert (
        result.status
        == {"B": "put-back", "A": "removed", "missing": "nothing", "held": "refused"}[kind]
    )
    own_line = {
        "B": f"Delivery put back at {site.source}",
        "A": "Empty adoption wrapper removed",
        "missing": "No adoption wrapper remains",
        "held": "Send this listing to the archive administrator",
    }[kind]
    assert (
        result.line
        == own_line + "\nReleasing the put-back lock reported an error: lock exit failed"
    )
    assert result.code == ("adoption_residue" if kind == "held" else None)
    assert _tree(site.source) == before
    if kind == "held":
        assert any("foreign" in line for line in result.listing)
        assert _tree(waiting / "data") == {}
    else:
        assert result.listing == []
        assert list(site.landing.iterdir()) == []
        assert adopt.put_back_wrapper(name, **recovery_options(site)).status == "nothing"


@pytest.mark.parametrize("phase", ["entry", "core"])
def test_r4_lock_failure_before_answer_still_refuses(adopt_site, monkeypatch, phase):
    """An entry or core exception has no completed answer to preserve."""
    site = adopt_site
    waiting = wrapper(site, moved=True)
    before = _tree(waiting)

    def fail_core(*args, **kwargs):
        raise OSError("core failed")

    fail_put_back_lock_exit(monkeypatch, before_yield=phase == "entry")
    if phase == "core":
        monkeypatch.setattr(adopt, "_put_back_wrapper", fail_core)
    result = adopt.put_back_wrapper(waiting.name, **recovery_options(site))
    assert result.status == "refused"
    assert result.line == f"Put-back refused: {'lock entry' if phase == 'entry' else 'core'} failed"
    assert result.listing
    assert _tree(waiting) == before
    assert not site.source.exists()


def test_r4_cli_lock_exit_after_move_exits_zero(adopt_site, monkeypatch):
    """CLI success follows the completed move even when the lock release reports an error."""
    site = adopt_site
    before = _tree(site.source)
    waiting = wrapper(site, moved=True)
    fail_put_back_lock_exit(monkeypatch)
    args = ["intake", "put-back", waiting.name]
    for key, value in recovery_options(site).items():
        if key != "engine":
            args.extend(["--" + key.replace("_", "-"), str(value)])
    result = CliRunner().invoke(cli, args)
    assert result.exit_code == 0, result.output
    assert result.stdout == (
        f"put-back: Delivery put back at {site.source}\n"
        "Releasing the put-back lock reported an error: lock exit failed\n"
    )
    assert result.stderr == ""
    assert _tree(site.source) == before
    assert not waiting.exists()

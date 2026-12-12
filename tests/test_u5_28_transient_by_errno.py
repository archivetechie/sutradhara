"""Keep delivery names out of errno decisions in hand-over and archive enqueue."""

from __future__ import annotations

import errno
from pathlib import Path

import pytest
from sqlalchemy.orm import Session

from sutradhara import handover_fs, retention
from sutradhara.catalog.types import RetentionState
from sutradhara.retention import RetentionError
from sutradhara.staging import StagingError
from sutradhara_receive.transient import (
    TRANSIENT_SHARE_ERRNOS,
    ShareTransientError,
    is_transient_share_error,
)
from tests.test_archive_enqueue import _c2_cli_catalog, _c2_register_bag
from tests.test_archive_window import _due_bundles, _FixNight
from tests.test_delivery_bag import _refuse_open
from tests.test_handover_move import DAY, Site, _deliver, _state
from tests.test_handover_move import catalog_template as catalog_template
from tests.test_handover_move import site as site

_NAME = "copy (os error 5)"


@pytest.mark.parametrize("number", sorted(TRANSIENT_SHARE_ERRNOS))
def test_os_error_uses_only_errno(number: int) -> None:
    assert is_transient_share_error(OSError(number, "x", "plain"))
    token = f"(os error {number})"
    name = f"copy {token}"
    assert not is_transient_share_error(OSError(errno.EACCES, f"denied {token}", name))
    assert not is_transient_share_error(OSError(errno.EACCES, "denied", "plain", None, name))


def test_transient_os_cause() -> None:
    with pytest.raises(RuntimeError) as caught:
        raise RuntimeError("wrapped") from OSError(errno.EIO, "x")
    assert is_transient_share_error(caught.value)


def test_sentinel_wrapper_uses_explicit_os_cause() -> None:
    exc = OSError(errno.EACCES, "Permission denied", f"/s/{_NAME}/intake.json")
    with pytest.raises(RetentionError) as caught:
        raise RetentionError(f"invalid intake sentinel: {exc}") from exc
    assert not is_transient_share_error(caught.value)


def test_text_without_errno() -> None:
    assert is_transient_share_error(RuntimeError("native (os error 11)"))
    assert is_transient_share_error(OSError("native (os error 11)"))


def test_share_marker_beyond_permanent_errno() -> None:
    cause = OSError(errno.EACCES, "x")
    cause.__context__ = ShareTransientError()
    with pytest.raises(RuntimeError) as caught:
        raise RuntimeError("wrapped") from cause
    assert is_transient_share_error(caught.value)


def test_implicit_os_context_keeps_native_text() -> None:
    def native_failure() -> None:
        raise RuntimeError("native: Input/output error (os error 5)")

    try:
        raise OSError(errno.EACCES, "x")
    except OSError:
        with pytest.raises(RuntimeError) as caught:
            native_failure()
    assert caught.value.__cause__ is None
    assert isinstance(caught.value.__context__, OSError)
    assert is_transient_share_error(caught.value)


def test_native_symlink_known_residue() -> None:
    assert is_transient_share_error(RuntimeError(f"payload contains unsupported symlink: {_NAME}"))


def test_scan_command_known_residue() -> None:
    command = f"rem archive build --scan-only --inputs '/s/{_NAME}'"
    error = RuntimeError(
        f"rem archive scan failed (exit 1): command={command!r} stdout='' stderr=''"
    )
    assert is_transient_share_error(error)


def test_retention_path_known_residue() -> None:
    assert is_transient_share_error(RetentionError(f"unsafe staging root: /s/{_NAME}"))


def test_staging_source_known_residue() -> None:
    error = StagingError(f"staging currently requires a regular file: /s/{_NAME}")
    assert is_transient_share_error(error)


def test_refused_rename_does_not_end_handover(site: Site, monkeypatch: pytest.MonkeyPatch) -> None:
    _deliver(site, "first", label=_NAME)
    _deliver(site, "second")
    rename = handover_fs.rename_noreplace

    def refuse_first(source: Path, destination: Path) -> None:
        if destination == site.team / DAY / _NAME:
            raise OSError(errno.EACCES, "Permission denied", str(destination))
        rename(source, destination)

    monkeypatch.setattr(handover_fs, "rename_noreplace", refuse_first)
    with Session(site.engine) as session:
        batch = retention.handover_staging_batch(session, actor="test")

    assert batch.share_fault is None
    first, second = batch.results
    assert first.intake_id == "first"
    assert first.reasons == ("handover-rename:EACCES",)
    assert _state(site, "first") == RetentionState.RELEASED
    assert (site.held / "first" / "data" / "clip.mov").exists()
    assert second.intake_id == "second"
    assert second.handed_over
    assert _state(site, "second") == RetentionState.HANDED_OVER
    assert (site.team / DAY / "second" / "clip.mov").read_bytes() == b"second"


def test_refused_bag_does_not_block_due_write(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    engine = _c2_cli_catalog(tmp_path, monkeypatch)
    try:
        held = tmp_path / _NAME
        _c2_register_bag(engine, held, {"one.bin": b"one"})
        (due,) = _due_bundles(engine, tmp_path, 1)
        night = _FixNight(engine, tmp_path, monkeypatch, real_enqueue=True)
        _refuse_open(monkeypatch, held / "bag-info.txt", errno.EACCES)

        line = night.run(seconds=600).line
        assert "enqueue" not in line.get("share_waits", {}), (
            line["flushed"],
            line["enqueue_errors"],
        )
        (refusal,) = line["enqueue_errors"]
        assert f"bag-tag-hold: {_NAME}: bag-info.txt: cannot be read: EACCES" in refusal
        assert line["flushed"] == [due]
        assert night.status(due) == "sealed"
    finally:
        engine.dispose()

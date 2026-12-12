"""Exercise the shared restore byte path through real CLIs and production reader."""

from __future__ import annotations

import errno
import hashlib
import os
import re
from contextlib import contextmanager
from pathlib import Path

import pytest
from click.testing import CliRunner

from sutradhara import share_restore as share
from sutradhara.archive_restore import RestoreIntegrityError
from sutradhara.backend.memory import MemoryBackend
from sutradhara.catalog.models import LogicalAsset
from sutradhara.catalog.session import create_all, make_engine, session_scope
from sutradhara.catalog.types import AssetValidity
from sutradhara.cli.archive import archive_group
from sutradhara.cli.virtual import virtual_group
from sutradhara.staging import StagingError
from sutradhara.virtual_arrangement import add_member, create_view
from tests.test_hdcache_restore_manager import _seed_archived_asset

DATA = b"verified original bytes"


@pytest.fixture
def setup(tmp_path, monkeypatch):
    engine = make_engine(f"sqlite:///{tmp_path / 'catalog.db'}")
    create_all(engine)
    with session_scope(engine) as session:
        digest, backend_id, backend = _seed_archived_asset(session, data=DATA)
        view = create_view(session, "program", created_by="test")
        add_member(session, view, digest, "clip.mov", added_by="test")
    stage = tmp_path / "staging"
    stage.mkdir()
    monkeypatch.setenv("SUTRA_RESTORE_STAGING_ROOT", str(stage))
    for key in ("SUTRA_RESTORED_ROOT", "SUTRA_RESTORED_DISPLAY_ROOT"):
        monkeypatch.delenv(key, raising=False)
    for module in ("archive", "virtual"):
        monkeypatch.setattr(f"sutradhara.cli.{module}.make_engine", lambda: engine)
    monkeypatch.setattr(
        "sutradhara.backend.factory.MemoryBackend",
        lambda name: backend if name == "mem" else MemoryBackend(name),
    )
    yield engine, digest, backend_id, backend, stage
    engine.dispose()


def invoke(kind, digest, destination, *flags):
    group, args = (
        (archive_group, [digest.hex(), "--artifactclass", "s-masters"])
        if kind == "archive"
        else (virtual_group, ["program", "clip.mov"])
    )
    return CliRunner().invoke(group, ["restore", *args, "--dest", str(destination), *flags])


@pytest.mark.parametrize("kind", ["archive", "virtual"])
def test_cli_stages_verifies_closes_then_publishes(setup, tmp_path, monkeypatch, kind):
    _, digest, _, backend, stage = setup
    events = []
    original_open = backend.open_materialized_range_chunks

    @contextmanager
    def transport(*args, **kwargs):
        events.append("read")
        try:
            with original_open(*args, **kwargs) as chunks:
                yield chunks
        finally:
            events.append("closed")

    monkeypatch.setattr(backend, "open_materialized_range_chunks", transport)
    original_open_fd = os.open
    destination = tmp_path / "share" / ".ordinary-dotfile"

    def temp(path, flags, *args, **kwargs):
        if flags & os.O_CREAT and Path(path).parent == destination.parent:
            assert re.fullmatch(r"\.restore-[0-9a-f]{16}\.tmp", Path(path).name)
            events.append("share")
            assert events[:2] == ["read", "closed"]
            assert next(stage.glob("sutradhara-restore-*/verified")).read_bytes() == DATA
        elif flags & os.O_CREAT:
            assert Path(path).parent.is_relative_to(stage)
        return original_open_fd(path, flags, *args, **kwargs)

    monkeypatch.setattr(os, "open", temp)
    result = invoke(kind, digest, destination)
    assert events == ["read", "closed", "share"]
    assert result.exit_code == 0, (result.output, result.exception)
    assert "from pool mem-pool copy " in result.output
    assert str(destination) in result.output
    assert destination.read_bytes() == DATA
    assert events == ["read", "closed", "share"]
    assert list(stage.iterdir()) == []
    assert list(destination.parent.iterdir()) == [destination]


@pytest.mark.parametrize("kind", ["archive", "virtual"])
@pytest.mark.parametrize("fault", ["hash", "size", "missing", "enospc", "child"])
def test_reader_failure_never_publishes(setup, tmp_path, monkeypatch, kind, fault):
    engine, digest, _, backend, stage = setup
    expected = share.UNVERIFIED
    if fault == "hash":
        backend.corrupt(digest, b"x" * len(DATA))
    elif fault == "size":
        with session_scope(engine) as session:
            session.get(LogicalAsset, digest).size_bytes += 1
    elif fault == "missing":
        backend.delete_object({"hash_hex": digest.hex()})
        expected = share.MISSING
    else:

        @contextmanager
        def broken(*args, **kwargs):
            try:
                if fault == "enospc":
                    raise OSError(errno.ENOSPC, "local scratch")
                raise RuntimeError("helper said hash mismatch and ENOSPC")
            except Exception as exc:
                raise StagingError("child failed") from exc
            yield

        monkeypatch.setattr(backend, "open_materialized_range_chunks", broken)
        expected = share.STAGING_FULL if fault == "enospc" else share.STOPPED
    destination = tmp_path / "out.mov"
    result = invoke(kind, digest, destination)
    if destination.exists():
        assert hashlib.sha256(destination.read_bytes()).digest() == digest
    assert result.exit_code == 1, (result.output, result.exception)
    assert expected in result.output
    assert not destination.exists()
    assert list(stage.iterdir()) == []


@pytest.mark.parametrize("kind", ["archive", "virtual"])
def test_missing_staging_refuses_before_read(setup, tmp_path, monkeypatch, kind):
    _, digest, _, backend, _ = setup
    monkeypatch.delenv("SUTRA_RESTORE_STAGING_ROOT")
    monkeypatch.setattr(backend, "read_range", lambda *a: pytest.fail("tape read"))
    result = invoke(kind, digest, tmp_path / "out")
    assert result.exit_code == 1
    assert "SUTRA_RESTORE_STAGING_ROOT" in result.output


@pytest.mark.parametrize("entry", ["existing", "symlink", "ancestor", "traversal"])
def test_existing_bytes_and_visible_path_boundaries(setup, tmp_path, entry):
    _, digest, _, _, stage = setup
    target = tmp_path / "protected"
    target.write_bytes(b"keep")
    destination = target
    if entry == "symlink":
        destination = tmp_path / "link"
        destination.symlink_to(target)
    elif entry == "ancestor":
        link = tmp_path / "link"
        link.symlink_to(tmp_path, target_is_directory=True)
        destination = link / "new"
    elif entry == "traversal":
        destination = tmp_path / "nested" / ".." / "new"
    result = invoke("archive", digest, destination)
    assert result.exit_code == 1
    assert target.read_bytes() == b"keep"
    assert not (tmp_path / "new").exists()
    assert list(stage.iterdir()) == []


@pytest.mark.parametrize("fault", ["copy", "fsync", "race", "stage-full"])
def test_publication_faults_cleanup_and_preserve_existing(setup, tmp_path, monkeypatch, fault):
    _, digest, _, _, stage = setup
    final = tmp_path / "out"
    if fault == "copy":

        def broken(*args):
            raise OSError(errno.EIO, "copy failed")

        monkeypatch.setattr(share, "_copy_staged", broken)
    elif fault in {"fsync", "stage-full"}:
        original = os.fsync

        def fsync(fd):
            path = Path(os.readlink(f"/proc/self/fd/{fd}"))
            if (fault == "stage-full") == path.is_relative_to(stage):
                raise OSError(errno.ENOSPC if fault == "stage-full" else errno.EIO, "fsync failed")
            original(fd)

        monkeypatch.setattr(share.os, "fsync", fsync)
    else:
        copy = share._copy_staged

        def collide(source, destination, expected_sha256, expected_size_bytes):
            copy(source, destination, expected_sha256, expected_size_bytes)
            final.write_bytes(b"winner")

        monkeypatch.setattr(share, "_copy_staged", collide)
    result = invoke("archive", digest, final)
    assert final.read_bytes() == b"winner" if fault == "race" else not final.exists()
    assert result.exit_code == 1, result.output
    expected = (
        share.EXISTS
        if fault == "race"
        else share.STAGING_FULL
        if fault == "stage-full"
        else share.DESTINATION_FAILED
    )
    assert expected in result.output
    assert final.read_bytes() == b"winner" if fault == "race" else not final.exists()
    assert list(tmp_path.glob(".restore-*.tmp")) == []
    assert list(stage.iterdir()) == []


@pytest.mark.parametrize("kind", ["archive", "virtual"])
@pytest.mark.parametrize("flag", ["--force", "--force-rejected"])
def test_cli_preserves_validity_override(setup, tmp_path, kind, flag):
    engine, digest, _, _, _ = setup
    with session_scope(engine) as session:
        asset = session.get(LogicalAsset, digest)
        if flag == "--force":
            asset.validity = AssetValidity.SUSPECT
        else:
            import datetime as dt

            asset.rejected_at = dt.datetime.now(dt.UTC)
    final = tmp_path / "forced"
    denied = invoke(kind, digest, final)
    assert denied.exit_code == 1
    result = invoke(kind, digest, final, flag)
    assert result.exit_code == 0, (result.output, result.exception)
    assert final.read_bytes() == DATA


def test_aggregate_requires_typed_causes():
    assert share.failure_message(RestoreIntegrityError("hash mismatch ENOSPC")) == share.STOPPED
    assert RestoreIntegrityError("legacy").causes == ()


@pytest.mark.parametrize("kind", ["archive", "virtual"])
def test_private_console_denial_and_trusted_cli_override(setup, tmp_path, kind):
    from sutradhara.catalog.models import ArtifactClassPolicyRecord
    from sutradhara.hdcache.manager import RestoreDenied

    engine, digest, backend_id, backend, _ = setup
    with session_scope(engine) as session:
        policy = session.get(ArtifactClassPolicyRecord, "s-masters")
        policy.hdcache_config = {"enabled": True, "privacy_level": "p2"}
    with session_scope(engine) as session:
        with pytest.raises(RestoreDenied) as refused:
            share.check_eligibility(
                session,
                asset_hash=digest,
                artifactclass="s-masters",
                backends={backend_id: backend},
                identity_or_override=None,
            )
        assert share.eligibility_reason(refused.value) == share.PRIVATE
    final = tmp_path / "private"
    assert invoke(kind, digest, final).exit_code == 1
    result = invoke(kind, digest, final, "--privacy-override", "supervised export")
    assert result.exit_code == 0, (result.output, result.exception)
    assert final.read_bytes() == DATA


def test_stored_corruption_from_reader_is_unverified(setup, tmp_path, monkeypatch):
    from sutradhara.backend.port import BackendStoredCorruptError

    _, digest, _, backend, _ = setup

    @contextmanager
    def corrupt(*args, **kwargs):
        raise BackendStoredCorruptError("stored verification failed")
        yield

    monkeypatch.setattr(backend, "open_materialized_range_chunks", corrupt)
    result = invoke("archive", digest, tmp_path / "out")
    assert result.exit_code == 1
    assert share.UNVERIFIED in result.output
    assert not (tmp_path / "out").exists()


@pytest.mark.parametrize("code", ["NoSuchKey", "AccessDenied", "timeout"])
def test_actual_s3_reader_only_reports_missing_for_absence(setup, tmp_path, monkeypatch, code):
    from types import SimpleNamespace

    from botocore.exceptions import ClientError
    from sqlalchemy import select

    from sutradhara.backend.s3 import S3Backend
    from sutradhara.catalog.models import Copy

    engine, digest, _, _, _ = setup
    with session_scope(engine) as session:
        session.scalar(select(Copy)).native_locator = {"bucket": "test", "key": "object"}

    def get_object(**kwargs):
        if code == "timeout":
            raise TimeoutError("test transport timeout")
        raise ClientError({"Error": {"Code": code}}, "GetObject")

    backend = S3Backend("mem", bucket="test", client=SimpleNamespace(get_object=get_object))
    monkeypatch.setattr("sutradhara.backend.factory.MemoryBackend", lambda name: backend)
    result = invoke("archive", digest, tmp_path / "out")
    assert result.exit_code == 1
    assert (share.MISSING if code == "NoSuchKey" else share.STOPPED) in result.output
    assert not (tmp_path / "out").exists()


@pytest.mark.parametrize("fault", ["open", "read"])
def test_stage_read_error_does_not_blame_destination(setup, tmp_path, monkeypatch, fault):
    from types import SimpleNamespace

    _, digest, _, _, stage = setup
    original = Path.open

    def read(*args):
        raise OSError(errno.EIO, "stage read failed")

    def open_stage(path, *args, **kwargs):
        if path.name == "verified" and args == ("rb",):
            if fault == "open":
                read()
            return SimpleNamespace(read=read, close=lambda: None)
        return original(path, *args, **kwargs)

    monkeypatch.setattr(Path, "open", open_stage)
    result = invoke("archive", digest, tmp_path / "out")
    assert result.exit_code == 1
    assert share.STOPPED in result.output
    assert share.DESTINATION_FAILED not in result.output
    assert not (tmp_path / "out").exists()
    assert list(stage.iterdir()) == []


@pytest.mark.parametrize("kind", ["archive", "virtual"])
@pytest.mark.parametrize(("size", "delta"), [(len(DATA), -1), (len(DATA), 0), (200 * 1024**3, -1)])
def test_cli_staging_space_bound_precedes_reader(setup, tmp_path, monkeypatch, kind, size, delta):
    from types import SimpleNamespace
    from unittest.mock import Mock

    engine, digest, _, backend, stage = setup
    if size != len(DATA):
        with session_scope(engine) as session:
            session.get(LogicalAsset, digest).size_bytes = size
    checks = []

    def space(path):
        checks.append(Path(path))
        assert Path(path).parent == stage
        assert not (Path(path) / "verified").exists()
        return SimpleNamespace(
            f_bavail=size + max(1024**3, size // 100) + delta, f_frsize=1, f_bsize=4096
        )

    header = Mock(wraps=backend.read_range)
    stream = Mock(wraps=backend.open_materialized_range_chunks)
    monkeypatch.setattr(backend, "read_range", header)
    monkeypatch.setattr(backend, "open_materialized_range_chunks", stream)
    monkeypatch.setattr(share.os, "statvfs", space)
    final = tmp_path / "out"
    result = invoke(kind, digest, final)
    assert len(checks) == 1
    if delta < 0:
        header.assert_not_called()
        stream.assert_not_called()
        assert result.exit_code == 1, result.output
        assert share.STAGING_NO_ROOM in result.output
        assert not final.exists()
    else:
        assert result.exit_code == 0, (result.output, result.exception)
        assert header.called
        assert stream.called
        assert final.read_bytes() == DATA
    assert list(stage.iterdir()) == []

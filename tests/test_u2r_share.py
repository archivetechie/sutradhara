"""Exercise the shared restore byte path through real CLIs and production reader."""

from __future__ import annotations

import errno
import hashlib
import os
from contextlib import contextmanager
from pathlib import Path

import pytest
from click.testing import CliRunner

from sutradhara import share_restore as share
from sutradhara.archive_restore import RestoreIntegrityError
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
            f"sutradhara.cli.{module}._restore_backends", lambda *a: {backend_id: backend}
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
    original_temp = share.tempfile.mkstemp
    destination = tmp_path / "share" / ".ordinary-dotfile"

    def temp(*args, **kwargs):
        if Path(kwargs["dir"]) == destination.parent:
            events.append("share")
            assert events[:2] == ["read", "closed"]
            assert next(stage.glob("sutradhara-restore-*/verified")).read_bytes() == DATA
        else:
            assert Path(kwargs["dir"]).is_relative_to(stage)
        return original_temp(*args, **kwargs)

    monkeypatch.setattr(share.tempfile, "mkstemp", temp)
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

        monkeypatch.setattr(share.shutil, "copyfileobj", broken)
    elif fault in {"fsync", "stage-full"}:
        original = os.fsync

        def fsync(fd):
            path = Path(os.readlink(f"/proc/self/fd/{fd}"))
            if (fault == "stage-full") == path.is_relative_to(stage):
                raise OSError(errno.ENOSPC if fault == "stage-full" else errno.EIO, "fsync failed")
            original(fd)

        monkeypatch.setattr(share.os, "fsync", fsync)
    else:
        original = share.shutil.copyfileobj

        def collide(source, destination):
            original(source, destination)
            final.write_bytes(b"winner")

        monkeypatch.setattr(share.shutil, "copyfileobj", collide)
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
    assert list(tmp_path.glob(".out.*")) == []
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

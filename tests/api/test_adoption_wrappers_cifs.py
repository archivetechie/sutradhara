"""U4-8 wrapper recovery on an opt-in real CIFS mount through the Receive queue."""

from __future__ import annotations

import errno
import os
import shutil
from dataclasses import replace
from pathlib import Path
from uuid import uuid4

import pytest

from sutradhara import handover_fs
from sutradhara import intake_adopt as adopt
from sutradhara.catalog.models import ArtifactClassPolicyRecord
from sutradhara.catalog.session import session_scope
from tests.api.conftest import post_headers
from tests.api.test_adoption_wrappers import WRAPPERS, assert_exposed_failure_done
from tests.api.test_incoming_routes import adopt_site as adopt_site
from tests.api.test_incoming_routes import adopt_template as adopt_template
from tests.api.test_incoming_routes import app as app
from tests.api.test_incoming_routes import client as client
from tests.api.test_incoming_routes import post, queue_result, receive_body
from tests.test_intake_adopt import _tree


@pytest.fixture
def site(adopt_site, monkeypatch):
    """Use a local catalogue and real CIFS source/landing paths; no storage seams."""
    configured = os.environ.get("SUTRA_C3A2_CIFS_ROOT")
    if not configured or not Path(configured).is_dir():
        pytest.skip("SUTRA_C3A2_CIFS_ROOT does not name a directory on a CIFS mount")
    identity = handover_fs.share_identity(configured)
    if identity.magic not in handover_fs.CIFS_MAGICS:
        pytest.skip(f"SUTRA_C3A2_CIFS_ROOT is on a file system of type {identity.magic:#x}")
    root = Path(configured) / f"u48-{uuid4().hex}"
    root.mkdir()
    try:
        incoming = root / "incoming"
        incoming.mkdir()
        mounted = replace(
            adopt_site,
            share=root,
            source=incoming / adopt_site.source.name,
            landing=incoming / adopt_site.landing.name,
            team=root / adopt_site.team.name,
            restored=root / adopt_site.restored.name,
            previews=root / adopt_site.previews.name,
        )
        for directory in (mounted.landing, mounted.team, mounted.restored, mounted.previews):
            directory.mkdir()
        shutil.copytree(adopt_site.source, mounted.source)
        with session_scope(mounted.engine) as session:
            policy = session.get(ArtifactClassPolicyRecord, "original")
            assert policy is not None
            policy.handover_team_root = str(mounted.team)
        for key, value in {
            "SUTRA_SHARE_KIND": "cifs",
            "SUTRA_INCOMING_ROOT": incoming,
            "SUTRA_INCOMING_ARTIFACTCLASS": "original",
            "SUTRA_INCOMING_SETTLE_SECONDS": "0",
            "SUTRA_SHARE_ROOT": mounted.share,
            "SUTRA_RECEIVE_LANDING_ROOT": mounted.landing,
            "SUTRA_RESTORED_ROOT": mounted.restored,
            "SUTRADHARA_CACHE_ROOT": mounted.previews,
        }.items():
            monkeypatch.setenv(key, str(value))
        yield mounted
    finally:
        shutil.rmtree(root)


def test_t8_exposed_failure_on_cifs_is_done(client, site, app, monkeypatch):
    """One failing post-exposure check leaves D done and absent from failed Activity."""
    assert_exposed_failure_done(client, site, app, monkeypatch)


def test_t8_sa07_exposure_refusal_on_cifs(client, site, monkeypatch):
    """The real mount's inode capability selects automatic recovery or the admin action."""
    original = _tree(site.source)
    body = receive_body(client, site)
    rename = adopt._rename
    failed = []

    def fail_one_exposure(source, destination):
        if source.parent == site.landing and not failed:
            failed.append(source)
            raise OSError(errno.EPERM, "injected exposure refusal")
        rename(source, destination)

    with monkeypatch.context() as patch:
        patch.setattr(adopt, "_rename", fail_one_exposure)
        outcome = queue_result(post(client, body))
    assert outcome["state"] == "failed"
    assert outcome["code"] == "adoption_failed"
    assert len(failed) == 1
    waiting = failed[0]
    if handover_fs.share_identity(site.landing).server_inodes:
        assert not waiting.exists()
    else:
        assert waiting.is_dir()
        assert not site.source.exists()
        assert _tree(waiting / "data") == original
        response = client.post(
            WRAPPERS + f"/{waiting.name}/put-back", headers=post_headers("admin"), json={}
        )
        assert response.status_code == 200, response.text
        assert response.json()["status"] == "put-back"
    assert _tree(site.source) == original
    assert not waiting.exists()
    second = queue_result(post(client, receive_body(client, site)))
    assert second["state"] == "done"
    assert (
        site.landing / second["intake_id"] / "data" / "clip.mov"
    ).read_bytes() == b"original bytes"


def test_t8_a_before_source_move_on_cifs(client, site, monkeypatch, caplog):
    """A single failed metadata-directory sync removes the owned A wrapper."""
    body = receive_body(client, site)
    original = _tree(site.source)
    sync = adopt._sync_directory
    failed = []

    def fail_one_sync(path):
        if path.name.startswith(".adopt-") and not failed:
            failed.append(path)
            raise OSError(errno.EIO, "injected pre-move failure")
        sync(path)

    with monkeypatch.context() as patch:
        patch.setattr(adopt, "_sync_directory", fail_one_sync)
        result = queue_result(post(client, body))
    assert result["state"] == "failed"
    assert result["code"] == "adoption_failed"
    assert len(failed) == 1
    assert list(site.landing.iterdir()) == []
    assert _tree(site.source) == original
    assert "adoption wrapper cleanup" in caplog.text


def test_t8_second_folder_receives_while_wrapper_waits(client, site, monkeypatch):
    """An interrupted exposure leaves B on either mount kind; another folder receives."""
    from types import SimpleNamespace

    body = receive_body(client, site)
    rename = adopt._rename
    failed = []

    def interrupt_one_exposure(source, destination):
        if source.parent == site.landing and not failed:
            failed.append(source)
            raise KeyboardInterrupt
        rename(source, destination)

    with monkeypatch.context() as patch:
        patch.setattr(adopt, "_rename", interrupt_one_exposure)
        result = queue_result(post(client, body))
    assert result["state"] == "failed"
    assert result["code"] == "adoption_failed"
    assert len(failed) == 1
    waiting = failed[0]
    before = _tree(waiting)
    assert (waiting / "data").is_dir()
    other = site.source.parent / "Other"
    other.mkdir()
    (other / "other.txt").write_bytes(b"other delivery")
    other_body = receive_body(client, SimpleNamespace(source=other), name="Other delivery")
    completed = queue_result(post(client, other_body))
    assert completed["state"] == "done"
    assert _tree(waiting) == before
    assert (
        site.landing / completed["intake_id"] / "data" / "other.txt"
    ).read_bytes() == b"other delivery"

"""U4-8 D on an opt-in real CIFS mount through the production Receive queue."""

from __future__ import annotations

import os
import shutil
from dataclasses import replace
from pathlib import Path
from uuid import uuid4

import pytest

from sutradhara import handover_fs
from sutradhara.catalog.models import ArtifactClassPolicyRecord
from sutradhara.catalog.session import session_scope
from tests.api.test_adoption_wrappers import assert_exposed_failure_done
from tests.api.test_incoming_routes import adopt_site as adopt_site
from tests.api.test_incoming_routes import adopt_template as adopt_template
from tests.api.test_incoming_routes import app as app
from tests.api.test_incoming_routes import client as client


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

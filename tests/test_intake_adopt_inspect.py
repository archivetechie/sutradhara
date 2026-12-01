"""Inspection/adoption parity and inventory identity without filesystem mutation."""

from __future__ import annotations

import datetime as dt
import hashlib
import os
import shutil

import pytest
from sqlalchemy.orm import Session

from sutradhara import intake_adopt as adopt
from sutradhara.catalog.models import ArtifactClassPolicyRecord
from tests.test_intake_adopt import _tree
from tests.test_intake_adopt import adopt_site as adopt_site
from tests.test_intake_adopt import adopt_template as adopt_template


@pytest.mark.parametrize(
    ("case", "code"),
    [
        ("symlink", "not_a_folder"),
        ("fifo", "folder_contents"),
        ("data", "folder_contents"),
        ("empty", "folder_contents"),
        ("canonical", "folder_contents"),
        ("protected", "protected_area"),
    ],
)
def test_inspection_adoption_refusal_parity(adopt_site, case, code):
    site = adopt_site
    if case == "symlink":
        original = site.source
        site.source = site.share / "Link"
        site.source.symlink_to(original, target_is_directory=True)
    elif case == "fifo":
        os.mkfifo(site.source / "pipe")
    elif case == "data":
        (site.source / "data").mkdir()
    elif case == "empty":
        (site.source / "clip.mov").unlink()
    elif case == "canonical":
        (site.source / "e\u0301.txt").write_bytes(b"non-NFC")
    elif case == "protected":
        team = site.source / "team"
        team.mkdir()
        with Session(site.engine) as session, session.begin():
            session.get(ArtifactClassPolicyRecord, "original").handover_team_root = str(team)
    before = _tree(site.share)
    with pytest.raises(adopt.AdoptionRefused) as inspected:
        adopt.inspect_folder(site.source, label=site.source.name, **site.kwargs())
    assert _tree(site.share) == before
    with pytest.raises(adopt.AdoptionRefused) as adopted:
        adopt.adopt_intake(site.source, **site.kwargs())
    assert inspected.value.code == adopted.value.code == code
    assert str(inspected.value) == str(adopted.value)
    assert _tree(site.share) == before


@pytest.mark.parametrize("identifier_bytes", [200, 201])
def test_operator_id_length_matches_adoption(adopt_site, identifier_bytes):
    site = adopt_site
    options = site.kwargs() | {"operator": "a" * (identifier_bytes - 42)}
    before = _tree(site.share)
    if identifier_bytes == 201:
        with pytest.raises(adopt.AdoptionRefused) as inspected:
            adopt.inspect_folder(site.source, label=site.source.name, **options)
        with pytest.raises(adopt.AdoptionRefused) as adopted:
            adopt.adopt_intake(site.source, **options)
        assert inspected.value.code == adopted.value.code == "configuration"
        assert str(inspected.value) == str(adopted.value)
        assert _tree(site.share) == before
    else:
        inspection = adopt.inspect_folder(site.source, label=site.source.name, **options)
        assert inspection.file_count == 1
        assert _tree(site.share) == before
        result = adopt.adopt_intake(site.source, **options)
        assert len(result.intake_id.encode("utf-8")) == identifier_bytes
        assert result.path.is_dir()


def test_inspection_revision_and_measurements(adopt_site):
    site = adopt_site
    before = _tree(site.share)
    inspection = adopt.inspect_folder(site.source, label=site.source.name, **site.kwargs())
    inventory = adopt._inventory(site.source, site.landing / "standin" / "data")
    assert inspection.rows == inventory
    assert inspection.revision == adopt.inventory_revision(inventory)
    assert inspection.size_bytes == len(b"original bytes")
    assert inspection.file_count == 1
    assert inspection.last_changed_at.tzinfo == dt.UTC
    assert _tree(site.share) == before


def test_fixed_inventory_digest(adopt_site, monkeypatch):
    site = adopt_site
    rows = (
        ("dir", "directory", 4096, 1000000123000),
        ("dir/a", "file", 2, 2000000456000),
        ("z", "file", 3, 1500000789000),
    )
    literal = '[["dir","directory",4096,1000000123000],["dir/a","file",2,2000000456000],["z","file",3,1500000789000]]'
    expected = hashlib.sha256(literal.encode("utf-8")).hexdigest()
    monkeypatch.setattr(adopt, "_inventory", lambda *args: rows)
    result = adopt.inspect_folder(site.source, label=site.source.name, **site.kwargs())
    assert result.rows == rows
    assert result.revision == expected
    assert result.size_bytes == 5
    assert result.file_count == 2
    assert result.last_changed_at == dt.datetime(1970, 1, 1, 0, 33, 20, 456, tzinfo=dt.UTC)


def test_revision_uses_surrogateescape():
    rows = (("x\udcff", "file", 1, 0),)
    assert adopt.inventory_revision(rows) == hashlib.sha256(b'[["x\xff","file",1,0]]').hexdigest()


def test_inspection_label_and_residue_order(adopt_site):
    site = adopt_site
    with pytest.raises(adopt.AdoptionRefused) as caught:
        adopt.inspect_folder(site.source, label="Name\u2028bad", **site.kwargs())
    assert caught.value.code == "metadata"
    shutil.rmtree(site.source)
    (site.landing / ".adopt-existing").mkdir()
    with pytest.raises(adopt.AdoptionRefused) as caught:
        adopt.inspect_folder(site.source, label="Name", **site.kwargs())
    assert caught.value.code == "adoption_residue"


def test_native_and_callback_payload_receipts_and_manifest_match(adopt_site):
    from sutradhara_receive import core

    assert core._native is not None
    site = adopt_site
    nested = site.source / "nested"
    nested.mkdir()
    (nested / "unicode-é").write_bytes(b"nested data" * 100)
    (nested / "empty").write_bytes(b"")
    native = core.hash_payload_tree(site.source, reject_native_packages=True)
    progress = []
    python = core.hash_payload_tree(
        site.source,
        reject_native_packages=True,
        progress=lambda done, total: progress.append((done, total)),
    )
    assert {r.relpath: r for r in native} == {r.relpath: r for r in python}
    assert core.bagit_manifest_text(
        {r.relpath: r.sha256_hex for r in native}
    ) == core.bagit_manifest_text({r.relpath: r.sha256_hex for r in python})
    total = sum(r.size_bytes for r in native)
    assert progress[0] == (0, total)
    assert progress[-1] == (total, total)

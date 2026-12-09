"""Inspection/adoption parity and inventory identity without filesystem mutation."""

from __future__ import annotations

import datetime as dt
import errno
import hashlib
import os
import shutil
from contextlib import contextmanager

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
        ("empty", "empty"),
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
    options = site.kwargs() | {"operator": "a" * (identifier_bytes - 19)}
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
    ((site.landing / ".adopt-existing") / "foreign").write_bytes(b"held")
    with pytest.raises(adopt.AdoptionRefused) as caught:
        adopt.inspect_folder(site.source, label="Name", **site.kwargs())
    assert caught.value.code == "not_a_folder"


@pytest.mark.parametrize(
    ("entry", "running", "ignored"),
    [
        (".adopt-X", "X", True),
        (".adopt-Y", "X", False),
        (".ADOPT-X", "X", False),
        (".adopt-x", "X", False),
        (".adopt-X-tail", "X", False),
        (".adopt-X", None, False),
        (".adopt-None", None, False),
    ],
)
def test_uf_s_inspection_ignores_only_exact_running_residue(adopt_site, entry, running, ignored):
    """Only the exact live wrapper is exempt; other residue keeps its original diagnostic."""
    site = adopt_site
    expected = adopt.inspect_folder(site.source, label=site.source.name, **site.kwargs())
    (site.landing / entry).mkdir()
    ((site.landing / entry) / "foreign").write_bytes(b"held")
    before = _tree(site.share)
    with pytest.raises(adopt.AdoptionRefused) as original:
        adopt.inspect_folder(site.source, label=site.source.name, **site.kwargs())
    options = site.kwargs() | {"running_intake_id": lambda: running}
    if ignored:
        assert adopt.inspect_folder(site.source, label=site.source.name, **options) == expected
    else:
        with pytest.raises(adopt.AdoptionRefused) as caught:
            adopt.inspect_folder(site.source, label=site.source.name, **options)
        assert caught.value.code == original.value.code == "adoption_residue"
        assert str(caught.value) == str(original.value)
    assert _tree(site.share) == before


@pytest.mark.parametrize("transition", ["minted", "finished"])
def test_uf_s_inspection_reads_running_id_during_scan(adopt_site, monkeypatch, transition):
    """Use both scan-start and entry-time IDs; a failed run's leftover refuses next check."""
    site = adopt_site
    (site.landing / ".adopt-X").mkdir()
    ((site.landing / ".adopt-X") / "foreign").write_bytes(b"held")
    running = None if transition == "minted" else "X"
    scanned = False
    reads = []
    real_scan = os.scandir

    @contextmanager
    def scan(path):
        nonlocal running, scanned
        with real_scan(path) as entries:
            if path == site.landing:
                scanned = True
                running = "X" if transition == "minted" else None
            yield entries

    def current_id():
        reads.append((scanned, running))
        return running

    monkeypatch.setattr(adopt.os, "scandir", scan)
    options = site.kwargs() | {"running_intake_id": current_id}
    assert adopt.inspect_folder(site.source, label=site.source.name, **options).file_count == 1
    assert reads == [(False, None if transition == "minted" else "X"), (True, running)]
    if transition == "finished":
        # A failed receive left its wrapper: runtime guards still refuse this very check.
        with pytest.raises(adopt.AdoptionRefused) as guarded:
            adopt.adopt_intake(site.source, **site.kwargs())
        assert guarded.value.code == "adoption_residue"
        # The next observational check has no live ID to exempt the leftover.
        reads.clear()
        scanned = False
        with pytest.raises(adopt.AdoptionRefused) as caught:
            adopt.inspect_folder(site.source, label=site.source.name, **options)
        assert caught.value.code == "adoption_residue"
        assert reads == [(False, None), (True, None)]


def test_uf_s_inspection_reads_running_id_for_each_hidden_entry(adopt_site):
    """A scan must not reuse one callback result for subsequent hidden entries."""
    site = adopt_site
    for name in (".adopt-A", ".adopt-B"):
        (site.landing / name).mkdir()
        ((site.landing / name) / "foreign").write_bytes(b"held")
    values = iter([None, "A", None])
    reads = []

    def current_id():
        value = next(values)
        reads.append(value)
        return value

    with pytest.raises(adopt.AdoptionRefused) as caught:
        adopt.inspect_folder(
            site.source, label=site.source.name, running_intake_id=current_id, **site.kwargs()
        )
    assert reads == [None, "A", None]
    assert caught.value.code == "adoption_residue"
    assert ".adopt-A" not in str(caught.value)
    assert ".adopt-B" in str(caught.value)


@pytest.mark.parametrize("wrapper_id", ["X", "Y"])
def test_fr2_inspection_after_receive_finishes_during_scan(adopt_site, monkeypatch, wrapper_id):
    """Complete X after scandir collects its old name; unrelated residue must still refuse."""
    site = adopt_site
    expected = adopt.inspect_folder(site.source, label=site.source.name, **site.kwargs())
    wrapper = site.landing / f".adopt-{wrapper_id}"
    wrapper.mkdir()
    (wrapper / "foreign").write_bytes(b"held")
    with pytest.raises(adopt.AdoptionRefused) as original:
        adopt.inspect_folder(site.source, label=site.source.name, **site.kwargs())
    running = "X"
    completed = False
    reads = []
    real_scan = os.scandir

    @contextmanager
    def scan(path):
        nonlocal running, completed
        with real_scan(path) as entries:
            yield entries
        if path == site.landing:
            # _residue_listing has collected DirEntries, but has not examined them.
            if wrapper_id == "X":
                wrapper.rename(site.landing / "X")
            running = None
            completed = True

    def current_id():
        reads.append(running)
        return running

    monkeypatch.setattr(adopt.os, "scandir", scan)
    options = site.kwargs() | {"running_intake_id": current_id}
    if wrapper_id == "X":
        assert adopt.inspect_folder(site.source, label=site.source.name, **options) == expected
        assert not wrapper.exists()
        assert (site.landing / "X").is_dir()
    else:
        with pytest.raises(adopt.AdoptionRefused) as caught:
            adopt.inspect_folder(site.source, label=site.source.name, **options)
        assert caught.value.code == original.value.code == "adoption_residue"
        assert str(caught.value) == str(original.value)
        assert wrapper.is_dir()
    assert completed
    assert reads[-1] is None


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


# CLA-2D-S1: `open_probe=False` leaves out the per-file open and nothing else.


def test_inspection_without_open_probe_is_the_same_inventory(adopt_site, monkeypatch):
    site = adopt_site
    session = site.source / "day" / "session"
    session.mkdir(parents=True)
    (session / "b.mov").write_bytes(b"more bytes")
    before = _tree(site.share)
    real = os.open
    opened = []
    denied = []

    def spy(path, *args, **kwargs):
        opened.append(os.fspath(path))
        if os.fspath(path) in denied:
            raise PermissionError(errno.EACCES, "open denial", os.fspath(path))
        return real(path, *args, **kwargs)

    monkeypatch.setattr(adopt.os, "open", spy)
    probed = adopt.inspect_folder(site.source, label=site.source.name, **site.kwargs())
    assert sorted(opened) == sorted([str(site.source / "clip.mov"), str(session / "b.mov")])
    opened.clear()
    bare = adopt.inspect_folder(
        site.source, label=site.source.name, open_probe=False, **site.kwargs()
    )
    assert opened == []
    assert bare == probed
    assert bare.revision == probed.revision
    assert bare.rows == probed.rows
    payload = site.landing / "standin" / "data"
    assert adopt._inventory(site.source, payload, open_probe=False) == probed.rows
    # A file that cannot be opened is found only with the probe; the inventory is the same.
    denied.append(str(session / "b.mov"))
    with pytest.raises(adopt.AdoptionRefused) as refused:
        adopt.inspect_folder(site.source, label=site.source.name, **site.kwargs())
    assert (refused.value.code, refused.value.problems) == (
        "folder_contents",
        ("day/session/b.mov",),
    )
    assert (
        adopt.inspect_folder(site.source, label=site.source.name, open_probe=False, **site.kwargs())
        == probed
    )
    assert _tree(site.share) == before


def test_inspection_without_open_probe_keeps_every_other_refusal(adopt_site):
    site = adopt_site
    os.mkfifo(site.source / "pipe")
    (site.source / "data").mkdir()
    (site.source / "é.txt").write_bytes(b"non-NFC")
    (site.source / "link").symlink_to(site.source / "clip.mov")
    before = _tree(site.share)
    with pytest.raises(adopt.AdoptionRefused) as probed:
        adopt.inspect_folder(site.source, label=site.source.name, **site.kwargs())
    with pytest.raises(adopt.AdoptionRefused) as bare:
        adopt.inspect_folder(site.source, label=site.source.name, open_probe=False, **site.kwargs())
    assert bare.value.code == probed.value.code == "folder_contents"
    assert bare.value.problems == probed.value.problems
    assert len(probed.value.problems) == 4
    assert str(bare.value) == str(probed.value)
    assert _tree(site.share) == before

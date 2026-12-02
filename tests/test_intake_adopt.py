"""ADOPT-1 filesystem, CLI, refusal and crash contracts on generated fixture data."""

from __future__ import annotations

import datetime as dt
import errno
import hashlib
import json
import os
import shutil
import sqlite3
import stat
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace

import pytest
from alembic import command
from alembic.config import Config
from click.testing import CliRunner

from sutradhara import intake_adopt as adopt
from sutradhara.catalog.models import ArtifactClassPolicyRecord, Intake
from sutradhara.catalog.session import make_engine, make_read_only_engine, session_scope
from sutradhara.cli.main import cli
from sutradhara.grpc.store import GrpcIntake
from sutradhara.intake_watch import process_landing_once
from sutradhara_receive import core

FILES = (
    "bagit.txt",
    "bag-info.txt",
    "manifest-sha256.txt",
    "tagmanifest-sha256.txt",
    "intake.json",
)


@dataclass
class AdoptSite:
    base: Path
    source: Path
    landing: Path
    share: Path
    team: Path
    restored: Path
    previews: Path
    engine: object
    ro: object
    db: Path

    def kwargs(self):
        return dict(
            landing_root=self.landing,
            share_root=self.share,
            restored_root=self.restored,
            previews_root=self.previews,
            artifactclass="original",
            operator="Ada Human",
            engine=self.ro,
        )


@pytest.fixture(scope="module")
def adopt_template(tmp_path_factory):
    root = tmp_path_factory.mktemp("adopt-template")
    db = root / "catalog.db"
    previous = os.environ.get("SUTRADHARA_DB_URL")
    os.environ["SUTRADHARA_DB_URL"] = f"sqlite:///{db}"
    config = Config()
    config.set_main_option("script_location", str(Path(__file__).resolve().parents[1] / "alembic"))
    try:
        command.upgrade(config, "f9a1b3c5d7e0")
    finally:
        if previous is None:
            os.environ.pop("SUTRADHARA_DB_URL")
        else:
            os.environ["SUTRADHARA_DB_URL"] = previous
    return db


@pytest.fixture
def adopt_site(tmp_path, adopt_template, monkeypatch):
    share = tmp_path / "share"
    share.mkdir()
    source, landing, team, restored = [
        share / name for name in ("Finished Folder", "landing", "team", "restored")
    ]
    previews = tmp_path / "previews"
    for root in (source, landing, team, restored, previews):
        root.mkdir()
    (source / "clip.mov").write_bytes(b"original bytes")
    (source / "empty").mkdir()
    db = tmp_path / "catalog.db"
    shutil.copyfile(adopt_template, db)
    url = f"sqlite:///{db}"
    engine, ro = make_engine(url), make_read_only_engine(url)
    with session_scope(engine) as session:
        session.add(
            ArtifactClassPolicyRecord(
                artifactclass="original",
                ruleset="keep-all",
                expect="messy",
                target_bytes=1024,
                max_age_seconds=3600,
                restore_preference=[],
                handover_team_root=str(team),
                handover_name_rule="label-or-id",
            )
        )
    monkeypatch.setenv("SUTRADHARA_DB_URL", url)
    monkeypatch.delenv("SUTRA_SHARE_SENTINELS", raising=False)
    site = AdoptSite(tmp_path, source, landing, share, team, restored, previews, engine, ro, db)
    yield site
    ro.dispose()
    engine.dispose()


def _catalog_rows(site):
    with sqlite3.connect(site.db) as conn:
        return {
            name: conn.execute(f"SELECT * FROM {name} ORDER BY rowid").fetchall()
            for name in ("intake", "ingest_item", "grpc_intake", "artifactclass_policy")
        }


def _tree(root):
    result = {}
    if not root.exists():
        return result
    for path in [root, *root.rglob("*")]:
        found = path.lstat()
        result[str(path.relative_to(root))] = (
            stat.S_IFMT(found.st_mode),
            found.st_ino,
            path.read_bytes()
            if stat.S_ISREG(found.st_mode)
            else os.readlink(path)
            if stat.S_ISLNK(found.st_mode)
            else None,
        )
    return result


def _watch(site, root=None):
    return process_landing_once(
        root or site.landing,
        engine=site.engine,
        settle_seconds=0,
        stable_polls=1,
        validation_attempts=1,
        use_lock=False,
        cloud_backend_name="none",
        cache_root=site.previews,
    )


def _cli_args(site):
    return [
        "intake",
        "adopt",
        str(site.source),
        "--operator",
        "Ada Human",
        "--artifactclass",
        "original",
        "--landing-root",
        str(site.landing),
        "--share-root",
        str(site.share),
        "--restored-root",
        str(site.restored),
        "--previews-root",
        str(site.previews),
    ]


def _assert_refused(site, *, folder=None, options=None, contains=None):
    before = (_tree(site.share), _tree(site.previews), _catalog_rows(site))
    with pytest.raises(adopt.AdoptionRefused) as caught:
        adopt.adopt_intake(folder or site.source, **(site.kwargs() | (options or {})))
    if contains:
        assert contains in str(caught.value)
    assert (_tree(site.share), _tree(site.previews), _catalog_rows(site)) == before
    return str(caught.value)


def test_adopt_real_no_replace_and_empty_directory(adopt_site):
    site = adopt_site
    before = _tree(site.source)
    result = adopt.adopt_intake(site.source, **site.kwargs())
    assert result.warning is None
    assert result.path == site.landing / result.intake_id
    assert not site.source.exists()
    assert _tree(result.path / "data") == before
    assert {p.name for p in result.path.iterdir()} == {*FILES, "data"}
    assert _catalog_rows(site)["intake"] == []
    info = core.read_bag_info(result.path / "bag-info.txt")
    assert info["Operator"] == "Ada Human"
    assert info["Label"] == "Finished Folder"
    assert info["Source-Ref"] == str(site.source)
    assert info["Source-Kind"] == "share"
    assert info["Skipped-Count"] == "0"
    sentinel = json.loads((result.path / "intake.json").read_text())
    assert sentinel["intake_id"] == result.intake_id
    assert sentinel["bag_profile"] == core.BAG_PROFILE
    assert sentinel["status"] == "complete"
    assert "transport" not in sentinel


@pytest.mark.parametrize(
    "case",
    [
        "empty",
        "dir-only",
        "data",
        "Data",
        "DATA",
        "package-root",
        "package-child",
        "symlink",
        "fifo",
        "unicode",
        "collision",
        "directory-collision",
        "line",
        "control",
        "bad-component",
    ],
)
@pytest.mark.parametrize("native", [False, True], ids=["python", "native"])
def test_adopt_member_refusals(adopt_site, monkeypatch, case, native):
    site = adopt_site
    if not native:
        monkeypatch.setattr(core, "_native", None)
    else:
        assert core._native is not None
    if case in ("empty", "dir-only"):
        (site.source / "clip.mov").unlink()
        if case == "empty":
            (site.source / "empty").rmdir()
    elif case in ("data", "Data", "DATA"):
        (site.source / case).mkdir()
        (site.source / case / "a").write_bytes(b"x")
    elif case == "package-root":
        renamed = site.source.with_name("Project.fcpbundle")
        site.source.rename(renamed)
        site.source = renamed
    elif case == "package-child":
        (site.source / "Project.fcpbundle").mkdir()
    elif case == "symlink":
        (site.source / "link").symlink_to("clip.mov")
    elif case == "fifo":
        os.mkfifo(site.source / "pipe")
    elif case in ("unicode", "collision", "directory-collision"):
        (site.source / "e\u0301").mkdir()
        if case != "unicode":
            (site.source / "\u00e9").mkdir()
    else:
        name = {"line": "a\u2028b", "control": "a\x85b", "bad-component": "a\\b"}[case]
        (site.source / name).write_bytes(b"bad")
    cause = {
        "empty": "no regular file",
        "dir-only": "no regular file",
        "data": "top-level data",
        "Data": "top-level data",
        "DATA": "top-level data",
        "package-root": "native package root",
        "package-child": "native package directory",
        "symlink": "unsupported symlink",
        "fifo": "unsupported special",
        "unicode": "canonical name changes",
        "collision": "canonical path collision",
        "directory-collision": "canonical path collision",
        "line": "line boundary",
        "control": "control",
        "bad-component": "name rejected by registration",
    }[case]
    _assert_refused(site, contains=cause)


@pytest.mark.parametrize(
    "root", ["share_root", "landing_root", "restored_root", "previews_root", "team"]
)
@pytest.mark.parametrize("kind", ["missing", "file", "symlink"])
def test_adopt_invalid_roots(adopt_site, root, kind):
    site = adopt_site
    bad = site.base / "bad-root"
    if kind == "file":
        bad.write_bytes(b"file")
    if kind == "symlink":
        bad.symlink_to(site.team, target_is_directory=True)
    if root == "team":
        with session_scope(site.engine) as session:
            session.get(ArtifactClassPolicyRecord, "original").handover_team_root = str(bad)
        options = {}
    else:
        options = {root: bad}
    _assert_refused(site, options=options, contains="invalid directory")


@pytest.mark.parametrize(
    "case",
    [
        "outside",
        "share",
        "landing",
        "team",
        "restored",
        "previews",
        "ancestor",
        "case-alias",
        "inode-alias",
        "device",
        "nested-device",
    ],
)
def test_adopt_protected_roots_and_devices(adopt_site, monkeypatch, case):
    site = adopt_site
    folder = site.source
    if case == "previews":
        target = site.share / "previews"
        site.previews.rename(target)
        site.previews = target
    if case in ("share", "landing", "team", "restored", "previews"):
        folder = getattr(site, case)
    elif case == "outside":
        folder = site.base / "outside"
        folder.mkdir()
        (folder / "file").write_bytes(b"x")
    elif case == "ancestor":
        protected = site.source / "protected"
        protected.mkdir()
        _assert_refused(site, options={"restored_root": protected}, contains="protected root")
        return
    elif case == "case-alias":
        folder = site.share / "TEAM"
        folder.mkdir()
    elif case == "inode-alias":
        real = adopt._lstat

        def alias(path):
            value = real(path)
            if path == site.source:
                fields = list(value)
                fields[1] = site.team.stat().st_ino
                return os.stat_result(fields)
            return value

        monkeypatch.setattr(adopt, "_lstat", alias)
    elif case in ("device", "nested-device"):
        target = site.landing if case == "device" else site.source / "empty"
        real = adopt._device
        monkeypatch.setattr(
            adopt, "_device", lambda path: real(path) + (1 if path == target else 0)
        )
    cause = {
        "outside": "strictly under share",
        "share": "strictly under share",
        "device": "devices differ",
        "nested-device": "nested different-device",
    }.get(case, "protected root")
    _assert_refused(site, folder=folder, contains=cause)


@pytest.mark.parametrize("failure", ["traverse", "stat", "open"])
def test_adopt_collects_access_errors(adopt_site, monkeypatch, failure):
    site = adopt_site
    target = site.source / ("empty" if failure == "traverse" else "clip.mov")
    (site.source / "bad\u2028path").write_bytes(b"x")
    if failure == "traverse":
        real = os.scandir

        def injected(path):
            if Path(path) == target:
                raise PermissionError(errno.EACCES, "traverse denial")
            return real(path)

        monkeypatch.setattr(adopt.os, "scandir", injected)
    elif failure == "stat":
        real = adopt._lstat

        def injected(path):
            if path == target:
                raise PermissionError(errno.EACCES, "stat denial")
            return real(path)

        monkeypatch.setattr(adopt, "_lstat", injected)
    else:
        real = os.open

        def injected(path, *args, **kwargs):
            if Path(path) == target:
                raise PermissionError(errno.EACCES, "open denial")
            return real(path, *args, **kwargs)

        monkeypatch.setattr(adopt.os, "open", injected)
    # Take snapshots before hooks when they intercept traversal itself.
    with pytest.raises(adopt.AdoptionRefused) as caught:
        adopt.adopt_intake(site.source, **site.kwargs())
    assert failure in str(caught.value)
    assert "bad\\u2028path" in str(caught.value)
    assert list(site.landing.iterdir()) == []
    assert _catalog_rows(site)["intake"] == []


@pytest.mark.parametrize("count", [49, 50, 53])
def test_adopt_error_cap_counts_distinct_paths(adopt_site, count):
    site = adopt_site
    for number in range(count):
        (site.source / f"{number:03d}\u2028bad").symlink_to("missing")
    text = _assert_refused(site)
    for number in range(min(50, count)):
        assert repr(f"{number:03d}\u2028bad") in text
    assert f"{max(count - 50, 0)} additional offending paths" in text
    assert repr("050\u2028bad") not in text
    assert "unsupported symlink" in text
    assert "line boundary" in text


@pytest.mark.parametrize(
    "field", ["operator", "artifactclass", "label", "source-parent", "landing"]
)
@pytest.mark.parametrize("suffix", [" ", "\n", "\r", "\u2028", "\x85"])
def test_adopt_metadata_and_eventual_paths(adopt_site, field, suffix):
    site = adopt_site
    options = {}
    if field == "operator":
        options["operator"] = "Ada" + suffix
    elif field == "artifactclass":
        with session_scope(site.engine) as session:
            policy = session.get(ArtifactClassPolicyRecord, "original")
            policy.artifactclass = "original" + suffix
        options["artifactclass"] = "original" + suffix
    elif field == "label":
        new = site.source.with_name(site.source.name + suffix)
        site.source.rename(new)
        site.source = new
    elif field == "source-parent":
        parent = site.share / ("parent" + suffix)
        parent.mkdir()
        new = parent / site.source.name
        site.source.rename(new)
        site.source = new
        if suffix == " ":
            # Embedded parent whitespace survives metadata and is representable.
            result = adopt.adopt_intake(site.source, **site.kwargs())
            assert result.path.is_dir()
            return
    else:
        new = site.landing.with_name("landing" + suffix)
        site.landing.rename(new)
        site.landing = new
        if suffix == " ":
            assert adopt.adopt_intake(site.source, **site.kwargs()).path.is_dir()
            return
    _assert_refused(site, options=options)


@pytest.mark.parametrize("case", ["absent", "no-obligation", "two-copies", "empty-operator"])
def test_adopt_policy_and_operator(adopt_site, case):
    site = adopt_site
    options = {}
    if case == "absent":
        options["artifactclass"] = "absent"
    elif case == "empty-operator":
        options["operator"] = ""
    else:
        with session_scope(site.engine) as session:
            policy = session.get(ArtifactClassPolicyRecord, "original")
            if case == "no-obligation":
                policy.handover_team_root = policy.handover_name_rule = None
            else:
                policy.min_copies = policy.min_impl_families = 2
    if case == "two-copies":
        assert adopt.adopt_intake(site.source, **site.kwargs()).path.is_dir()
    else:
        _assert_refused(site, options=options)


@pytest.fixture
def pinned_id(monkeypatch):
    now = dt.datetime(2026, 11, 29, 1, 2, tzinfo=dt.UTC)
    monkeypatch.setattr(
        adopt, "dt", SimpleNamespace(UTC=dt.UTC, datetime=SimpleNamespace(now=lambda tz: now))
    )
    monkeypatch.setattr(core, "_draw_intake_id_suffix", lambda: "kmtx")
    monkeypatch.delenv("SUTRA_WINDOW_TIMEZONE", raising=False)
    return "20261129-0632-ada-human-kmtx"


@pytest.mark.parametrize("collision", ["disk", "dangling", "intake", "grpc"])
def test_adopt_id_collisions(adopt_site, pinned_id, monkeypatch, collision):
    site = adopt_site
    # Separate from generator exhaustion: the minter now skips each of these
    # plants, so force the returned candidate to reach adoption's own
    # admission guards (lstat, then the two catalogue reads).
    monkeypatch.setattr(adopt, "_mint_intake_id", lambda *args: pinned_id)
    if collision == "disk":
        (site.landing / pinned_id).mkdir()
    elif collision == "dangling":
        (site.landing / pinned_id).symlink_to("absent")
    else:
        with session_scope(site.engine) as session:
            if collision == "intake":
                session.add(
                    Intake(
                        intake_id=pinned_id,
                        operator="op",
                        source_kind="card",
                        artifactclass="original",
                    )
                )
            else:
                session.add(
                    GrpcIntake(
                        intake_id=pinned_id,
                        operator="op",
                        device_id="fixture",
                        state="streaming",
                        idempotency_key="fixture",
                        source_plan_digest="a" * 64,
                        artifactclass="original",
                        source_kind="card",
                        landing_root=str(site.landing),
                    )
                )
    _assert_refused(site, contains="already exists")


def test_adopt_generator_exhaustion(adopt_site, pinned_id):
    site = adopt_site
    (site.landing / pinned_id).mkdir()
    _assert_refused(site, contains="could not mint unique intake id")


@pytest.mark.parametrize("length", [200, 201])
def test_adopt_id_byte_boundary(adopt_site, pinned_id, length):
    site = adopt_site
    options = site.kwargs() | {"operator": "a" * (length - 19)}
    if length == 201:
        _assert_refused(site, options=options, contains="200 UTF-8 bytes")
    else:
        result = adopt.adopt_intake(site.source, **options)
        assert len(result.intake_id.encode()) == 200
        assert result.intake_id == "20261129-0632-" + "a" * 181 + "-kmtx"


def test_adopt_pinned_generator_and_human(adopt_site, pinned_id):
    result = adopt.adopt_intake(adopt_site.source, **adopt_site.kwargs())
    assert result.intake_id == pinned_id
    assert core.read_bag_info(result.path / "bag-info.txt")["Operator"] == "Ada Human"


@pytest.mark.parametrize(
    ("option", "env"),
    [
        ("--landing-root", "SUTRA_RECEIVE_LANDING_ROOT"),
        ("--share-root", "SUTRA_SHARE_ROOT"),
        ("--restored-root", "SUTRA_RESTORED_ROOT"),
        ("--previews-root", "SUTRADHARA_CACHE_ROOT"),
    ],
)
@pytest.mark.parametrize("mode", ["explicit", "environment", "missing", "invalid"])
def test_adopt_cli_roots(adopt_site, monkeypatch, option, env, mode):
    site = adopt_site
    args = _cli_args(site)
    index = args.index(option)
    value = args[index + 1]
    monkeypatch.delenv(env, raising=False)
    if mode in ("environment", "missing"):
        del args[index : index + 2]
    if mode == "environment":
        monkeypatch.setenv(env, value)
    elif mode == "invalid":
        args[index + 1] = str(site.base / "absent")
    result = CliRunner().invoke(cli, args)
    assert result.exit_code == (2 if mode in ("missing", "invalid") else 0), result.output
    if result.exit_code == 0:
        exposed = next(site.landing.iterdir())
        assert exposed.name in result.output
        assert str(exposed) in result.output
        assert "registered" not in result.output.lower()
        assert _catalog_rows(site)["intake"] == []
    else:
        assert site.source.is_dir()
        assert list(site.landing.iterdir()) == []


@pytest.mark.parametrize("call", [1, 2])
@pytest.mark.parametrize("error", [errno.EXDEV, errno.EACCES, errno.ENOTSUP, errno.EIO])
@pytest.mark.parametrize("moved", [False, True], ids=["before-move", "real-move-then-error"])
def test_adopt_rename_uncertainty(adopt_site, monkeypatch, call, error, moved):
    site = adopt_site
    before = _tree(site.source)
    real = adopt._rename
    calls = []

    def rename(source, destination):
        calls.append((source, destination))
        if len(calls) == call:
            if moved:
                real(source, destination)
            raise OSError(error, "injected rename failure")
        real(source, destination)

    monkeypatch.setattr(adopt, "_rename", rename)
    result = CliRunner().invoke(cli, _cli_args(site))
    assert result.exit_code == 1, result.output
    assert "send this text to the archive administrator" in result.output
    assert "device=" in result.output
    assert "inode=" in result.output
    for source, destination in calls:
        assert repr(str(source)) in result.output
        assert repr(str(destination)) in result.output
    wrapper = calls[0][1].parent
    final = site.landing / wrapper.name.removeprefix(".adopt-")
    package = final if call == 2 and moved else wrapper
    payload = site.source if call == 1 and not moved else package / "data"
    assert _tree(payload) == before
    assert package.is_dir(), "rename uncertainty must preserve the package"
    assert {*FILES} <= {p.name for p in package.iterdir()}
    assert _catalog_rows(site)["intake"] == []


@pytest.mark.parametrize("call", [1, 2])
def test_adopt_post_rename_identity_mismatch(adopt_site, monkeypatch, call):
    site = adopt_site
    real_move, real_stat = adopt._rename, adopt._lstat
    mismatch = None
    counter = 0

    def move(src, dst):
        nonlocal mismatch, counter
        real_move(src, dst)
        counter += 1
        if counter == call:
            mismatch = dst

    def lstat(path):
        found = real_stat(path)
        if path == mismatch:
            fields = list(found)
            fields[1] += 1
            return os.stat_result(fields)
        return found

    monkeypatch.setattr(adopt, "_rename", move)
    monkeypatch.setattr(adopt, "_lstat", lstat)
    result = CliRunner().invoke(cli, _cli_args(site))
    assert result.exit_code == 1
    assert "identity mismatch" in result.output
    assert "send this text to the archive administrator" in result.output
    package = next(site.landing.iterdir())
    assert {*FILES, "data"} == {p.name for p in package.iterdir()}
    assert (package / "data/clip.mov").read_bytes() == b"original bytes"


@pytest.mark.parametrize("boundary", range(5))
@pytest.mark.parametrize("error", [errno.EINVAL, errno.ENOTSUP, errno.EIO])
def test_adopt_directory_sync_boundaries(adopt_site, monkeypatch, boundary, error):
    site = adopt_site
    calls = []
    real = adopt._sync_directory

    def sync(path):
        calls.append(path)
        if len(calls) - 1 == boundary:
            raise OSError(error, "injected directory sync")
        real(path)

    monkeypatch.setattr(adopt, "_sync_directory", sync)
    result = CliRunner().invoke(cli, _cli_args(site))
    fatal = error == errno.EIO and boundary < 4
    assert result.exit_code == (1 if fatal else 0), result.output
    assert calls[0] == site.landing
    if fatal:
        if boundary < 2:
            assert site.source.is_dir()
            assert list(site.landing.iterdir()) == []
        else:
            package = next(site.landing.iterdir())
            assert package.name.startswith(".adopt-")
            assert (package / "data/clip.mov").is_file()
        assert "send this text to the archive administrator" in result.output
    else:
        package = next(site.landing.iterdir())
        wrapper = site.landing / (".adopt-" + package.name)
        assert calls == [site.landing, wrapper, wrapper, site.source.parent, site.landing]
        assert str(package) in result.output
        assert "warning" in result.output.lower()
        assert result.output.count("directory sync unsupported") == (0 if error == errno.EIO else 1)
        assert (package / "data/clip.mov").read_bytes() == b"original bytes"
    assert _catalog_rows(site)["intake"] == []


def test_adopt_no_replace_occupied_empty_final(adopt_site, monkeypatch):
    site = adopt_site
    real = adopt._rename
    destination_inode = None

    def move(src, dst):
        nonlocal destination_inode
        if src.parent == site.landing:
            dst.mkdir()
            destination_inode = dst.stat().st_ino
        real(src, dst)

    monkeypatch.setattr(adopt, "_rename", move)
    caught = None
    try:
        adopt.adopt_intake(site.source, **site.kwargs())
    except adopt.AdoptionFailed as exc:
        caught = exc
    exposed = next(p for p in site.landing.iterdir() if not p.name.startswith("."))
    assert exposed.stat().st_ino == destination_inode
    assert list(exposed.iterdir()) == []
    wrapper = next(p for p in site.landing.iterdir() if p.name.startswith("."))
    assert (wrapper / "data/clip.mov").read_bytes() == b"original bytes"

    assert caught is not None
    assert "the archive administrator" in str(caught)


@pytest.mark.parametrize(
    "state", ["empty", "partial", "complete", "with-data", "foreign", "symlink", "malformed"]
)
def test_adopt_residue_is_inspection_only(adopt_site, state):
    site = adopt_site
    residue = site.landing / ".adopt-foreign $(touch nope)"
    if state == "symlink":
        residue.symlink_to(site.source, target_is_directory=True)
    elif state == "malformed":
        residue.write_bytes(b"not a directory")
    else:
        residue.mkdir()
        if state not in ("empty", "foreign"):
            for name in FILES if state in ("complete", "with-data") else FILES[:2]:
                (residue / name).write_bytes(b"fixture")
        if state == "with-data":
            (residue / "data").mkdir()
            (residue / "data/file").write_bytes(b"payload")
        if state == "foreign":
            (residue / "foreign.txt").write_bytes(b"foreign")
            (residue / "data").symlink_to(site.source, target_is_directory=True)
    another = site.landing / ".ADOPT-second"
    another.mkdir()
    text = _assert_refused(site, contains="send this listing to the archive administrator")
    assert repr(str(residue)) in text
    assert repr(str(another)) in text
    assert f"real data directory: {state == 'with-data'}" in text
    if state not in ("symlink", "malformed"):
        for child in residue.iterdir():
            found = child.lstat()
            assert f"{child.name!r}: type={adopt._kind(found)} size={found.st_size}" in text
    assert "rm " not in text
    assert "mv " not in text


@pytest.mark.parametrize("fault", ["listing", "child-stat"])
def test_adopt_residue_reports_listing_errors(adopt_site, monkeypatch, fault):
    site = adopt_site
    residue = site.landing / ".adopt-unknown"
    residue.mkdir()
    child = residue / "foreign"
    child.write_bytes(b"foreign")
    if fault == "listing":
        real = os.scandir

        def denied(path):
            if Path(path) == residue:
                raise PermissionError(errno.EACCES, "listing denied")
            return real(path)

        monkeypatch.setattr(adopt.os, "scandir", denied)
    else:
        real = adopt._lstat

        def denied(path):
            if path == child:
                raise PermissionError(errno.EACCES, "stat denied")
            return real(path)

        monkeypatch.setattr(adopt, "_lstat", denied)
    with pytest.raises(adopt.AdoptionRefused) as caught:
        adopt.adopt_intake(site.source, **site.kwargs())
    assert "listing error" in str(caught.value)
    assert "send this listing to the archive administrator" in str(caught.value)
    assert child.read_bytes() == b"foreign"
    assert site.source.is_dir()


def test_adopt_exclusive_create_cleanup_owns_only_successful_names(adopt_site, monkeypatch):
    site = adopt_site
    real = adopt._sync_directory
    conflict = None

    def plant(path):
        nonlocal conflict
        if path == site.landing and conflict is None:
            wrapper = next(site.landing.iterdir())
            conflict = wrapper / "manifest-sha256.txt"
            conflict.write_bytes(b"foreign")
        real(path)

    monkeypatch.setattr(adopt, "_sync_directory", plant)
    with pytest.raises(adopt.AdoptionFailed, match="send this text to the archive administrator"):
        adopt.adopt_intake(site.source, **site.kwargs())
    assert conflict.read_bytes() == b"foreign"
    assert {p.name for p in conflict.parent.iterdir()} == {"manifest-sha256.txt"}
    assert site.source.is_dir()
    text = _assert_refused(site)
    assert "'manifest-sha256.txt': type=file size=7" in text


class _Paused(BaseException):
    pass


@pytest.mark.parametrize("after_move", [False, True], ids=["after-step4", "after-step5"])
@pytest.mark.parametrize("uppercase", [False, True], ids=["lower", "mixed-case"])
def test_adopt_staging_admission_routes(adopt_site, monkeypatch, after_move, uppercase):
    from sutradhara.intake import (
        _iter_intake_dirs,
        accept_intake,
        accept_landing_root,
        inspect_intake_attempt,
        register_intake,
        register_landing_root,
    )

    site = adopt_site
    real = adopt._rename
    stage = None

    def pause(source, destination):
        nonlocal stage
        if not after_move or source.parent == site.landing:
            stage = source if after_move else destination.parent
            raise _Paused()
        real(source, destination)

    monkeypatch.setattr(adopt, "_rename", pause)
    with pytest.raises(_Paused):
        adopt.adopt_intake(site.source, **site.kwargs())
    if uppercase:
        target = stage.with_name(stage.name.replace(".adopt-", ".ADOPT-", 1))
        stage.rename(target)
        stage = target
    before = _tree(stage)
    assert _iter_intake_dirs(site.landing) == []
    assert _iter_intake_dirs(stage) == []
    with session_scope(site.engine) as session:
        attempt = inspect_intake_attempt(session, stage)
        for route in (register_landing_root, accept_landing_root):
            assert route(session, site.landing, cloud_backend_name="none") == []
            assert route(session, stage, cloud_backend_name="none") == []
        for route in (register_intake, accept_intake):
            for supplied in (None, attempt):
                with pytest.raises(ValueError, match="adoption staging"):
                    route(session, stage, attempt=supplied, cloud_backend_name="none")
    assert _watch(site) == []
    events = _watch(site, stage)
    assert [event.event for event in events] == ["intake-error"]
    assert "adoption staging" in events[0].error
    assert _tree(stage) == before
    assert _catalog_rows(site)["intake"] == []


# True process termination: no unwinding and no finally/cleanup in the child.
_CRASH_POINTS = ["inventory:1", "hash", "mkdir", "inventory:2", "rename:1", "rename:2"]
_CRASH_POINTS += [f"sync:{n}" for n in range(5)]
_CRASH_POINTS += [
    f"{phase}:{name}" for name in FILES for phase in ("create", "write", "partial", "fsync")
]


@pytest.mark.parametrize("point", _CRASH_POINTS)
def test_adopt_process_crash_preserves_exact_payload(adopt_site, monkeypatch, pinned_id, point):
    site = adopt_site
    before = _tree(site.source)
    from sutradhara.site_zone import site_zone

    # Adoption's start in site time: the site date, the zone's name and the instant.
    started_at = dt.datetime(2026, 11, 29, 1, 2, tzinfo=dt.UTC).astimezone(site_zone())
    metadata = core.bag_info_metadata(
        intake_id=pinned_id,
        source_kind="share",
        operator="Ada Human",
        source_ref=str(site.source),
        artifactclass="original",
        label=site.source.name,
        started_at=started_at,
        file_count=1,
        total_bytes=len(b"original bytes"),
        skipped_count=0,
        zone=site_zone(),
    )
    metadata["Bagging-Timezone"] = site_zone().key
    metadata["Receive-Started"] = started_at.isoformat(timespec="seconds")
    expected_files = {
        "bagit.txt": core.BAGIT_TEXT,
        "bag-info.txt": core.bag_info_text(metadata),
        "manifest-sha256.txt": core.bagit_manifest_text(
            {"clip.mov": hashlib.sha256(b"original bytes").hexdigest()}
        ),
        "intake.json": json.dumps(
            {
                "intake_id": pinned_id,
                "status": "complete",
                "bag_profile": core.BAG_PROFILE,
                "created_at": "2026-11-29T01:02:00+00:00",
            },
            sort_keys=True,
        )
        + "\n",
    }
    expected_files["tagmanifest-sha256.txt"] = "".join(
        hashlib.sha256(expected_files[name].encode()).hexdigest() + "  " + name + "\n"
        for name in sorted(FILES[:3])
    )
    real_open, real_mkdir, real_fsync = Path.open, Path.mkdir, os.fsync
    real_move, real_sync = adopt._rename, adopt._sync_directory
    real_inventory, real_hash = adopt._inventory, adopt.hash_payload_tree
    descriptors = {}
    counts = {"sync": -1, "rename": 0, "inventory": 0}

    def hit(name):
        if point == name:
            os._exit(73)

    class Stream:
        def __init__(self, stream, name):
            self.stream, self.name = stream, name

        def __enter__(self):
            self.stream.__enter__()
            descriptors[self.stream.fileno()] = self.name
            hit("create:" + self.name)
            return self

        def __exit__(self, *args):
            descriptors.pop(self.stream.fileno(), None)
            return self.stream.__exit__(*args)

        def __getattr__(self, name):
            return getattr(self.stream, name)

        def write(self, data):
            if point == "partial:" + self.name:
                os.write(self.stream.fileno(), data[: max(1, len(data) // 2)])
                hit(point)
            result = self.stream.write(data)
            hit("write:" + self.name)
            return result

    def opened(path, mode="r", *args, **kwargs):
        stream = real_open(path, mode, *args, **kwargs)
        return Stream(stream, path.name) if mode == "xb" and path.name in FILES else stream

    def mkdir(path, *args, **kwargs):
        result = real_mkdir(path, *args, **kwargs)
        if path.parent == site.landing:
            hit("mkdir")
        return result

    def fsync(fd):
        real_fsync(fd)
        if fd in descriptors:
            hit("fsync:" + descriptors[fd])

    def sync(path):
        counts["sync"] += 1
        real_sync(path)
        hit(f"sync:{counts['sync']}")

    def move(source, destination):
        real_move(source, destination)
        counts["rename"] += 1
        hit(f"rename:{counts['rename']}")

    def inventory(*args):
        result = real_inventory(*args)
        counts["inventory"] += 1
        hit(f"inventory:{counts['inventory']}")
        return result

    def hashed(*args, **kwargs):
        result = real_hash(*args, **kwargs)
        hit("hash")
        return result

    with monkeypatch.context() as patch:
        patch.setattr(Path, "open", opened)
        patch.setattr(Path, "mkdir", mkdir)
        patch.setattr(os, "fsync", fsync)
        patch.setattr(adopt, "_sync_directory", sync)
        patch.setattr(adopt, "_rename", move)
        patch.setattr(adopt, "_inventory", inventory)
        patch.setattr(adopt, "hash_payload_tree", hashed)
        pid = os.fork()
        if pid == 0:
            try:
                adopt.adopt_intake(site.source, **site.kwargs())
            except BaseException:
                os._exit(74)
            os._exit(75)
        _, status = os.waitpid(pid, 0)
    assert os.waitstatus_to_exitcode(status) == 73
    packages = list(site.landing.iterdir())
    exposed = point in ("rename:2", "sync:4")
    moved = exposed or point in ("rename:1", "sync:2", "sync:3")
    package = packages[0] if packages else None
    assert _tree(package / "data" if moved else site.source) == before
    assert site.source.exists() is (not moved)
    assert _catalog_rows(site)["intake"] == []
    if point in ("inventory:1", "hash"):
        assert packages == []
    else:
        assert len(packages) == 1
        assert package.name.startswith(".adopt-") is (not exposed)
        names = {path.name for path in package.iterdir()}
        if point in ("mkdir", "sync:0"):
            assert names == set()
        elif ":" in point and point.split(":")[0] in ("create", "write", "partial", "fsync"):
            phase, name = point.split(":")
            assert names == set(FILES[: FILES.index(name) + 1])
            if phase in ("create", "write"):
                assert (package / name).stat().st_size == 0
            else:
                assert (package / name).stat().st_size > 0
        else:
            assert names == {*FILES, *(["data"] if moved else [])}
    if package is not None:
        for name in FILES:
            if not (package / name).exists():
                continue
            expected = expected_files[name].encode()
            if point in ("create:" + name, "write:" + name):
                expected = b""
            elif point == "partial:" + name:
                expected = expected[: max(1, len(expected) // 2)]
            assert (package / name).read_bytes() == expected
    events = _watch(site)
    assert [event.event for event in events] == (["intake-registered"] if exposed else [])
    if not exposed and package is not None:
        text = _assert_refused(site)
        assert "send this listing to the archive administrator" in text


def test_adopt_hidden_visibility_before_exposure(adopt_site, monkeypatch):
    site = adopt_site
    real = adopt._rename

    def pause(source, destination):
        if source.parent == site.landing:
            assert _watch(site) == [], "watcher registered a package before exposure"
            raise _Paused()
        real(source, destination)

    monkeypatch.setattr(adopt, "_rename", pause)
    with pytest.raises(_Paused):
        adopt.adopt_intake(site.source, **site.kwargs())
    assert _catalog_rows(site)["intake"] == []


@pytest.mark.parametrize("name", FILES)
@pytest.mark.parametrize("phase", ["partial-write", "file-sync"])
def test_adopt_ordinary_file_failure_cleans_only_metadata(adopt_site, monkeypatch, name, phase):
    site = adopt_site
    before = _tree(site.source)
    real_open, real_sync = Path.open, os.fsync
    target_fds = set()

    class Writer:
        def __init__(self, stream):
            self.stream = stream

        def __enter__(self):
            self.stream.__enter__()
            target_fds.add(self.stream.fileno())
            return self

        def __exit__(self, *args):
            target_fds.discard(self.stream.fileno())
            return self.stream.__exit__(*args)

        def __getattr__(self, key):
            return getattr(self.stream, key)

        def write(self, data):
            if phase == "partial-write":
                os.write(self.stream.fileno(), data[: max(1, len(data) // 2)])
                raise OSError(errno.EIO, "partial metadata write")
            return self.stream.write(data)

    def opened(path, mode="r", *args, **kwargs):
        stream = real_open(path, mode, *args, **kwargs)
        return Writer(stream) if path.name == name and mode in ("xb", "wb") else stream

    def fsync(fd):
        if fd in target_fds and phase == "file-sync":
            raise OSError(errno.EIO, "file sync")
        real_sync(fd)

    monkeypatch.setattr(Path, "open", opened)
    monkeypatch.setattr(os, "fsync", fsync)
    with pytest.raises(adopt.AdoptionFailed, match="send this text to the archive administrator"):
        adopt.adopt_intake(site.source, **site.kwargs())
    assert _tree(site.source) == before
    assert list(site.landing.iterdir()) == []
    assert _catalog_rows(site)["intake"] == []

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
from contextlib import contextmanager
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
        command.upgrade(config, "head")
    finally:
        if previous is None:
            os.environ.pop("SUTRADHARA_DB_URL")
        else:
            os.environ["SUTRADHARA_DB_URL"] = previous
    return db


@pytest.fixture
def adopt_site(tmp_path, adopt_template, monkeypatch):
    monkeypatch.setenv("SUTRA_SHARE_KIND", "local")
    monkeypatch.setenv("SUTRA_ADOPT_RENAME_WAIT_SECONDS", "0.5")
    monkeypatch.setenv("SUTRA_ADOPT_RENAME_INTERVAL_SECONDS", "0.01")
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
        "bad-component": (
            r'cannot receive "a\\b": the name "a\\b" contains "\", '
            "which Windows does not allow in a name"
        ),
    }[case]
    _assert_refused(site, contains=cause)


def test_adopt_duplicate_directory_entry_has_no_collision_clause(adopt_site, monkeypatch):
    site = adopt_site
    real_scandir = os.scandir

    def repeat_file(scan):
        for entry in scan:
            yield entry
            if entry.name == "clip.mov":
                yield entry

    @contextmanager
    def scandir(path):
        with real_scandir(path) as scan:
            yield repeat_file(scan) if path == site.source else scan

    monkeypatch.setattr(adopt.os, "scandir", scandir)
    with pytest.raises(adopt.AdoptionRefused) as caught:
        adopt.adopt_intake(site.source, **site.kwargs())
    refused = caught.value
    assert refused.code == "folder_contents"
    assert refused.problems == ("clip.mov",)
    assert "its name clashes with another item's once stored" not in refused.problem_reasons.get(
        "clip.mov", ""
    )
    assert refused.problem_reasons == {}
    assert "'clip.mov': repeated raw relative path" in str(refused)
    assert "canonical path collision" not in str(refused)
    assert (site.source / "clip.mov").read_bytes() == b"original bytes"
    assert list(site.landing.iterdir()) == []
    assert _catalog_rows(site)["intake"] == []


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


def _fail_read_only_close(monkeypatch, path):
    """Close real probe descriptors before reporting a failure, without leaking them."""
    real_open, real_close = os.open, os.close
    descriptors = set()
    failures = []

    def opened(candidate, *args, **kwargs):
        descriptor = real_open(candidate, *args, **kwargs)
        if candidate == path:
            descriptors.add(descriptor)
        return descriptor

    def closed(descriptor):
        real_close(descriptor)
        if descriptor in descriptors:
            descriptors.remove(descriptor)
            failures.append(descriptor)
            raise OSError(errno.EIO, "secret error", str(path))

    monkeypatch.setattr(adopt.os, "open", opened)
    monkeypatch.setattr(adopt.os, "close", closed)
    return failures


def test_adopt_close_failure_has_its_own_private_reason(adopt_site, monkeypatch):
    path = adopt_site.source / "clip.mov"
    failures = _fail_read_only_close(monkeypatch, path)
    message = _assert_refused(adopt_site, contains="'clip.mov': read-only close failed: ")
    assert failures
    assert "read-only open denied" not in message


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
    snapshot = None

    def rename(source, destination):
        nonlocal snapshot
        calls.append((source, destination))
        if len(calls) == call:
            if moved:
                real(source, destination)
            snapshot = _failure_trees(site)
            raise OSError(error, "injected rename failure")
        real(source, destination)

    monkeypatch.setattr(adopt, "_rename", rename)
    result = CliRunner().invoke(cli, _cli_args(site))
    succeeds = moved or error in (errno.EACCES, errno.EIO)
    assert result.exit_code == (0 if succeeds else 1), result.output
    wrapper = calls[0][1].parent
    final = site.landing / wrapper.name.removeprefix(".adopt-")
    if succeeds:
        assert {p.name for p in final.iterdir()} == {*FILES, "data"}
        assert _tree(final / "data") == before
        assert not wrapper.exists()
        assert not site.source.exists()
    else:
        if call == 1:
            _assert_removed_metadata_snapshot(site, snapshot)
        assert "send this text to the archive administrator" in result.output
        assert "device=" in result.output
        assert "inode=" in result.output
        for source, destination in calls:
            assert repr(str(source)) in result.output
            assert repr(str(destination)) in result.output
        if call == 1:
            assert not wrapper.exists()
            assert "left in place" not in result.output
            assert _tree(site.source) == before
        else:
            assert not wrapper.exists()
            assert _tree(site.source) == before
            assert "put-back" in result.output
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
    before = _tree(site.source)
    calls = []
    real = adopt._sync_directory
    snapshot = None

    def sync(path):
        nonlocal snapshot
        calls.append(path)
        if len(calls) - 1 == boundary:
            snapshot = _failure_trees(site)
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
            _assert_removed_metadata_snapshot(site, snapshot)
            assert list(site.landing.iterdir()) == []
            assert "left in place" not in result.output
        else:
            assert list(site.landing.iterdir()) == []
            assert _tree(site.source) == before
            assert "put-back" in result.output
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
        if state == "empty":
            (residue / "foreign").write_bytes(b"held")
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


def test_adopt_exclusive_create_cleanup_owns_only_successful_names(adopt_site, monkeypatch, caplog):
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
    with pytest.raises(
        adopt.AdoptionFailed, match="send this text to the archive administrator"
    ) as caught:
        adopt.adopt_intake(site.source, **site.kwargs())
    assert conflict.read_bytes() == b"foreign"
    wrapper = conflict.parent
    assert {p.name for p in wrapper.iterdir()} == set(FILES[:3])
    assert (wrapper / "bagit.txt").read_bytes() == core.BAGIT_TEXT.encode("utf-8")
    info = core.read_bag_info(wrapper / "bag-info.txt")
    from sutradhara.site_zone import site_zone

    expected = adopt._metadata(
        site.source,
        site.source.name,
        wrapper.name.removeprefix(".adopt-"),
        "Ada Human",
        "original",
        dt.datetime.fromisoformat(info["Receive-Started"]),
        site_zone(),
        1,
        len(b"original bytes"),
    )
    assert (wrapper / "bag-info.txt").read_bytes() == core.bag_info_text(expected).encode("utf-8")
    assert f"left in place: {str(wrapper)!r}" in str(caught.value)
    assert site.source.is_dir()
    assert adopt.adopt_intake(site.source, **site.kwargs()).path.is_dir()
    assert "adoption wrapper cleanup" in caplog.text
    assert "foreign" in caplog.text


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
# A half-written bag-info.txt is cut at fixed places, never at half its length: its
# length follows the temporary path in Source-Ref, so a half cut lands in a different
# line from one run to the next, and each line gives the retry a different outcome.
_BAG_INFO_CUTS = ("partial-key", "partial-parent", "partial-named")
_CRASH_POINTS += [f"{phase}:bag-info.txt" for phase in _BAG_INFO_CUTS]


def _partial_bytes(point, data):
    """The bytes a partial-write crash point leaves on disk for one file's data."""
    phase, name = point.split(":")
    if name != "bag-info.txt":
        return data[: max(1, len(data) // 2)]
    source = data.index(b"\nSource-Ref: ") + len(b"\nSource-Ref: ")
    end = data.index(b"\n", source)
    if phase == "partial":
        # Inside the value's last name: a path that neither holds nor is the source.
        return data[: end - 3]
    if phase == "partial-parent":
        # At a separator: an existing folder (the source's parent), so the wrapper is
        # still adoption's own residue of metadata only, which the retry removes.
        return data[: data.rindex(b"/", source, end)]
    if phase == "partial-key":
        # Inside the next line's label: the file no longer parses.
        return data[: end + 1 + 3]
    assert phase == "partial-named"
    # After the whole Source-Ref line: the id and the source are both complete.
    return data[: end + 1]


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
            if point.split(":")[0].startswith("partial") and point.endswith(":" + self.name):
                os.write(self.stream.fileno(), _partial_bytes(point, data))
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
        elif ":" in point and point.split(":")[0] in (
            "create",
            "write",
            "partial",
            "fsync",
            *_BAG_INFO_CUTS,
        ):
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
            elif point.split(":")[0].startswith("partial") and point.endswith(":" + name):
                expected = _partial_bytes(point, expected)
            assert (package / name).read_bytes() == expected
    events = _watch(site)
    assert [event.event for event in events] == (["intake-registered"] if exposed else [])
    if not exposed and package is not None:
        incomplete = point in {
            f"{phase}:{name}"
            # partial-parent and partial-named leave provable residue, which the retry
            # removes (the last branch below).
            for phase in ("create", "write", "partial", "partial-key")
            for name in ("bagit.txt", "bag-info.txt")
        }
        if point == "partial:bag-info.txt":
            held = _tree(package)
            info = core.read_bag_info(package / "bag-info.txt")
            assert info["Source-Ref"] != str(site.source)
            monkeypatch.setattr(adopt, "_mint_intake_id", lambda *args: pinned_id + "-retry")
            received = adopt.adopt_intake(site.source, **site.kwargs())
            assert _tree(received.path / "data") == before
            assert _tree(package) == held
        elif moved or incomplete:
            with pytest.raises(adopt.AdoptionRefused) as refused:
                adopt.adopt_intake(site.source, **site.kwargs())
            assert refused.value.code == ("not_a_folder" if moved else "adoption_residue")
            assert package.exists()
        else:
            received = adopt.adopt_intake(site.source, **site.kwargs())
            assert _tree(received.path / "data") == before
            assert not package.exists()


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
def test_adopt_ordinary_file_failure_cleans_only_metadata(
    adopt_site, monkeypatch, caplog, name, phase
):
    site = adopt_site
    before = _tree(site.source)
    real_open, real_sync = Path.open, os.fsync
    target_fds = set()
    snapshot = None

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
            nonlocal snapshot
            if phase == "partial-write":
                os.write(self.stream.fileno(), data[: max(1, len(data) // 2)])
                snapshot = _failure_trees(site)
                raise OSError(errno.EIO, "partial metadata write")
            return self.stream.write(data)

    def opened(path, mode="r", *args, **kwargs):
        stream = real_open(path, mode, *args, **kwargs)
        return Writer(stream) if path.name == name and mode in ("xb", "wb") else stream

    def fsync(fd):
        nonlocal snapshot
        if fd in target_fds and phase == "file-sync":
            snapshot = _failure_trees(site)
            raise OSError(errno.EIO, "file sync")
        real_sync(fd)

    monkeypatch.setattr(Path, "open", opened)
    monkeypatch.setattr(os, "fsync", fsync)
    with pytest.raises(
        adopt.AdoptionFailed, match="send this text to the archive administrator"
    ) as caught:
        adopt.adopt_intake(site.source, **site.kwargs())
    assert _tree(site.source) == before
    _assert_removed_metadata_snapshot(site, snapshot)
    assert list(site.landing.iterdir()) == []
    assert "left in place" not in str(caught.value)
    assert "adoption wrapper cleanup" in caplog.text
    assert _catalog_rows(site)["intake"] == []


def test_a6_residue_describes_adoption_and_partial_listing(adopt_site, monkeypatch):
    """Residue names its payload and start, retaining children seen before a listing error."""
    site = adopt_site
    monkeypatch.setenv("SUTRA_SHARE_KIND", "cifs")
    real_move = adopt._rename

    def refuse_exposure(source, destination):
        if source.parent == site.landing:
            raise OSError(errno.EPERM, "exposure refused")
        real_move(source, destination)

    monkeypatch.setattr(adopt, "_rename", refuse_exposure)
    failed = CliRunner().invoke(cli, _cli_args(site))
    assert failed.exit_code == 1
    (wrapper,) = site.landing.iterdir()
    info = core.read_bag_info(wrapper / "bag-info.txt")
    adopted = f"the folder adopted from {info['Source-Ref']} (started {info['Receive-Started']})"
    upper, empty, unnamed, partial = [
        site.landing / name
        for name in (".adopt-upper", ".adopt-empty", ".adopt-unnamed", ".adopt-partial")
    ]
    for entry in (upper, empty, unnamed, partial):
        entry.mkdir()
    (unnamed / "foreign").write_bytes(b"held")
    site.source.mkdir()
    (upper / "DATA").mkdir()
    (upper / "bag-info.txt").write_text("Source-Ref: upper source\nBagging-Date: 2026-12-02\n")
    (empty / "bag-info.txt").write_text("Source-Ref: empty source\n")
    (partial / "bag-info.txt").write_text("Source-Ref: partial source\n")
    first = partial / "first.txt"
    first.write_bytes(b"first child")
    real_scan = adopt.os.scandir

    class PartialScan:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def __iter__(self):
            with real_scan(partial) as entries:
                yield next(entry for entry in entries if entry.name == first.name)
            raise OSError(errno.EACCES, "partial listing denied")

    def scan(path):
        return PartialScan() if Path(path) == partial else real_scan(path)

    monkeypatch.setattr(adopt.os, "scandir", scan)
    result = CliRunner().invoke(cli, _cli_args(site))
    assert result.exit_code == 2
    assert f"{adopted} is inside this hidden folder, at {wrapper}/data" in result.output
    assert (
        f"the folder adopted from upper source (started 2026-12-02) is inside this hidden folder, at {upper}/data"
        in result.output
    )
    upper_text = result.output.split(repr(str(upper)) + ":", 1)[1]
    assert "real data directory: True" in upper_text
    assert (
        "the folder adopted from empty source (start unknown) is not inside it (no data folder)"
        in result.output
    )
    assert any(
        line.startswith("  an unnamed folder (bag-info.txt:")
        and line.endswith(" is not inside it (no data folder)")
        for line in result.output.splitlines()
    )
    assert str(unnamed / "bag-info.txt") in result.output
    assert (
        "this hidden folder could not be fully listed, so whether it holds the folder adopted from partial source (start unknown) is not known"
        in result.output
    )
    assert "'first.txt': type=file size=11" in result.output
    assert "listing error: [Errno 13] partial listing denied" in result.output
    assert result.output.rstrip().endswith("send this listing to the archive administrator")


@pytest.mark.parametrize(
    ("variable", "value"),
    [
        *(("SUTRA_ADOPT_RENAME_WAIT_SECONDS", value) for value in ("0", "-1", "abc", "nan", "inf")),
        ("SUTRA_ADOPT_RENAME_INTERVAL_SECONDS", "1"),
        ("SUTRA_SHARE_KIND", "smb"),
    ],
)
def test_a7_settings_refused_before_changes(adopt_site, monkeypatch, variable, value):
    """Invalid rename settings refuse admission before touching the source or landing."""
    site = adopt_site
    before = _tree(site.source)
    monkeypatch.setenv(variable, value)
    result = CliRunner().invoke(cli, _cli_args(site))
    assert result.exit_code == 2, result.output
    assert "refused:" in result.output
    assert variable in result.output
    assert value in result.output
    assert _tree(site.source) == before
    assert list(site.landing.iterdir()) == []


@pytest.mark.parametrize("name", ["manifest-sha256.txt", "bagit.txt"])
def test_a13_cleanup_preserves_replaced_objects(adopt_site, monkeypatch, name):
    """A pre-move failure cannot unlink foreign metadata or remove a replacement wrapper."""
    site = adopt_site
    real_open = Path.open
    aside = site.base / "original-wrapper"
    wrapper = None
    old_tree = None

    def opened(path, mode="r", *args, **kwargs):
        nonlocal wrapper, old_tree
        if path.name == name and mode == "xb":
            wrapper = path.parent
            wrapper.rename(aside)
            wrapper.mkdir()
            if name == "manifest-sha256.txt":
                (wrapper / "bagit.txt").write_bytes(b"foreign bagit")
            old_tree = _tree(aside)
            raise OSError(errno.EIO, "create failed after wrapper replacement")
        return real_open(path, mode, *args, **kwargs)

    monkeypatch.setattr(Path, "open", opened)
    result = CliRunner().invoke(cli, _cli_args(site))
    assert result.exit_code == 1
    if name == "manifest-sha256.txt":
        foreign = wrapper / "bagit.txt"
        assert foreign.is_file()
        assert foreign.read_bytes() == b"foreign bagit"
        assert f"left in place: {str(wrapper)!r}" in result.output
    else:
        assert wrapper.is_dir()
    assert _tree(aside) == old_tree


def test_a1_exposure_refused_then_succeeds(adopt_site, monkeypatch):
    """Held-folder refusals wait and eventually expose the original payload."""
    site = adopt_site
    before = _tree(site.source)
    real = adopt._rename
    calls = []

    def rename(source, destination):
        if source.parent == site.landing:
            calls.append((source, destination))
            if len(calls) <= 2:
                raise OSError([errno.EACCES, errno.EBUSY][len(calls) - 1], "held open")
        real(source, destination)

    monkeypatch.setattr(adopt, "_rename", rename)
    result = CliRunner().invoke(cli, _cli_args(site))
    assert result.exit_code == 0, result.output
    wrapper, final = calls[0]
    assert {p.name for p in final.iterdir()} == {*FILES, "data"}
    assert _tree(final / "data") == before
    assert not wrapper.exists()
    assert "the exposure: the server refused the rename (EACCES)" in result.output
    assert "succeeded after 3 attempts" in result.output
    assert "warning:" not in result.output


def test_a2_exposure_refused_past_bound(adopt_site, monkeypatch):
    """A bounded exposure refusal puts the delivery back at its source and says only that."""
    site = adopt_site
    before = _tree(site.source)
    real = adopt._rename
    calls = []

    def rename(source, destination):
        if source.parent == site.landing:
            calls.append((source, destination))
            raise OSError(errno.EACCES, "held open")
        real(source, destination)

    monkeypatch.setattr(adopt, "_rename", rename)
    result = CliRunner().invoke(cli, _cli_args(site))
    assert result.exit_code == 1
    assert len(calls) >= 2
    wrapper = calls[0][0]
    assert "the folder is inside" not in result.output
    assert f"put-back: Delivery put back at {site.source}" in result.output
    assert str(wrapper / "data") in result.output
    assert not wrapper.exists()
    assert _tree(site.source) == before
    assert "put-back" in result.output
    assert _catalog_rows(site)["intake"] == []


@pytest.mark.parametrize("stage", ["source", "exposure"])
@pytest.mark.parametrize(
    "error", [errno.EXDEV, errno.EPERM, errno.ENOTSUP, errno.EEXIST, "ValueError"]
)
def test_a3_definite_refusals(adopt_site, monkeypatch, stage, error):
    """A definite failure never retries; confirmed non-moves recover the wrapper."""
    site = adopt_site
    before = _tree(site.source)
    real = adopt._rename
    calls = []
    snapshot = None

    def rename(source, destination):
        nonlocal snapshot
        if (source == site.source) == (stage == "source"):
            snapshot = _failure_trees(site)
            calls.append((source, destination))
            if error == "ValueError":
                raise ValueError("definite failure")
            raise OSError(error, "definite failure")
        real(source, destination)

    monkeypatch.setattr(adopt, "_rename", rename)
    result = CliRunner().invoke(cli, _cli_args(site))
    assert result.exit_code == 1
    assert len(calls) == 1
    if stage == "source":
        _assert_removed_metadata_snapshot(site, snapshot)
        wrapper = calls[0][1].parent
        assert not wrapper.exists()
        assert "left in place" not in result.output
        assert _tree(site.source) == before
        assert "was not moved; it is still at" in result.output
    else:
        wrapper = calls[0][0]
        assert not wrapper.exists()
        assert _tree(site.source) == before
        assert "put-back" in result.output


@pytest.mark.parametrize(
    "change", ["final-occupied", "wrapper-replaced", "data-removed", "source-wrapper-replaced"]
)
def test_a4_changed_names_stop_without_cleanup(adopt_site, monkeypatch, change):
    """An ambiguous observation preserves exactly the directories the failed attempt left."""
    site = adopt_site
    real = adopt._rename
    calls = []
    aside = site.base / "aside"
    observed = None

    def rename(source, destination):
        nonlocal observed
        is_source = source == site.source
        if is_source != (change == "source-wrapper-replaced"):
            real(source, destination)
            return
        calls.append((source, destination))
        if len(calls) == 1:
            wrapper = destination.parent if is_source else source
            if change == "final-occupied":
                destination.mkdir()
            elif change in ("wrapper-replaced", "source-wrapper-replaced"):
                wrapper.rename(aside)
                wrapper.mkdir()
            else:
                (wrapper / "data").rename(aside)
            observed = (_tree(site.share), _tree(aside))
        raise OSError(errno.EACCES, "held open after names changed")

    monkeypatch.setattr(adopt, "_rename", rename)
    result = CliRunner().invoke(cli, _cli_args(site))
    assert result.exit_code == 1
    assert len(calls) == 1
    assert (_tree(site.share), _tree(aside)) == observed
    if change == "source-wrapper-replaced":
        assert site.source.is_dir()
        assert calls[0][1].parent.is_dir()
        assert aside.is_dir()
    assert "could not confirm where the folder is" in result.output


@pytest.mark.parametrize("stage", ["exposure", "source"])
def test_a5_error_after_real_rename(adopt_site, monkeypatch, stage):
    """Looking at both names recognizes a completed move despite a transient error."""
    site = adopt_site
    before = _tree(site.source)
    real = adopt._rename

    def rename(source, destination):
        real(source, destination)
        if (source == site.source) == (stage == "source"):
            raise OSError(errno.EIO, "reply lost")

    monkeypatch.setattr(adopt, "_rename", rename)
    result = CliRunner().invoke(cli, _cli_args(site))
    assert result.exit_code == 0, result.output
    (final,) = site.landing.iterdir()
    assert not final.name.startswith(".adopt-")
    assert {p.name for p in final.iterdir()} == {*FILES, "data"}
    assert _tree(final / "data") == before
    assert "was found complete after EIO" in result.output


def test_a9_source_refused_past_bound(adopt_site, monkeypatch):
    """A source that never moved remains intact; its owned metadata is removed."""
    site = adopt_site
    before = _tree(site.source)
    calls = []
    snapshot = None

    def rename(source, destination):
        nonlocal snapshot
        snapshot = _failure_trees(site)
        calls.append((source, destination))
        raise OSError(errno.EACCES, "held open")

    monkeypatch.setattr(adopt, "_rename", rename)
    result = CliRunner().invoke(cli, _cli_args(site))
    assert result.exit_code == 1
    assert len(calls) >= 2
    assert all(source == site.source for source, _ in calls)
    _assert_removed_metadata_snapshot(site, snapshot)
    assert "was not moved; it is still at" in result.output
    wrapper = calls[0][1].parent
    assert not wrapper.exists()
    assert _tree(site.source) == before


def test_a10_cifs_without_server_inodes(adopt_site, monkeypatch):
    """CIFS inode observations are untrusted unless the mount declares serverino."""
    site = adopt_site
    monkeypatch.setenv("SUTRA_SHARE_KIND", "cifs")
    before = _tree(site.source)
    real = adopt._rename
    calls = []

    def rename(source, destination):
        if source.parent == site.landing:
            calls.append((source, destination))
            if len(calls) == 1:
                raise OSError(errno.EIO, "uncertain reply")
        real(source, destination)

    monkeypatch.setattr(adopt, "_rename", rename)
    result = CliRunner().invoke(cli, _cli_args(site))
    assert result.exit_code == 1
    assert len(calls) == 1
    assert "could not confirm where the folder is" in result.output
    wrapper = calls[0][0]
    assert {p.name for p in wrapper.iterdir()} == {*FILES, "data"}
    assert _tree(wrapper / "data") == before


def test_a11a_interrupt_source_retry(adopt_site, monkeypatch):
    """Ctrl-C on a source retry observes once; a confirmed non-move permits metadata cleanup."""
    site = adopt_site
    calls = []
    snapshot = None

    def rename(source, destination):
        nonlocal snapshot
        snapshot = _failure_trees(site)
        calls.append((source, destination))
        if len(calls) == 1:
            raise OSError(errno.EACCES, "held open")
        raise KeyboardInterrupt

    monkeypatch.setattr(adopt, "_rename", rename)
    result = CliRunner().invoke(cli, _cli_args(site))
    assert result.exit_code == 1
    assert len(calls) == 2
    assert all(source == site.source for source, _ in calls)
    _assert_removed_metadata_snapshot(site, snapshot)
    assert "was not moved; it is still at" in result.output
    wrapper = calls[0][1].parent
    assert not wrapper.exists()


def test_a11b_interrupt_after_exposure(adopt_site, monkeypatch):
    """Ctrl-C after exposure reports the receiving-area location without claiming success."""
    site = adopt_site
    before = _tree(site.source)
    real = adopt._rename
    final = None

    def rename(source, destination):
        nonlocal final
        real(source, destination)
        if source.parent == site.landing:
            final = destination
            raise KeyboardInterrupt

    monkeypatch.setattr(adopt, "_rename", rename)
    # Expose an unhandled interrupt on the base instead of Click's generic "Aborted!".
    result = CliRunner().invoke(cli, _cli_args(site), standalone_mode=False, catch_exceptions=False)
    assert result.exit_code == 1
    assert "is in the receiving area at" in result.output
    assert str(final) in result.output
    assert {p.name for p in final.iterdir()} == {*FILES, "data"}
    assert _tree(final / "data") == before


def test_a11c_interrupt_wait(adopt_site, monkeypatch):
    """Ctrl-C in the first wait observes immediately without another rename or wait."""
    import time

    site = adopt_site
    # Equal bound and interval must still reach the first observation wait.
    monkeypatch.setenv("SUTRA_ADOPT_RENAME_WAIT_SECONDS", "0.01")
    calls, sleeps = [], []
    snapshot = None

    def rename(source, destination):
        calls.append((source, destination))
        raise OSError(errno.EACCES, "held open")

    def sleep(seconds):
        nonlocal snapshot
        sleeps.append(seconds)
        snapshot = _failure_trees(site)
        raise KeyboardInterrupt

    monkeypatch.setattr(adopt, "_rename", rename)
    monkeypatch.setattr(time, "sleep", sleep)
    result = CliRunner().invoke(cli, _cli_args(site))
    assert len(sleeps) == 1
    assert result.exit_code == 1
    assert len(calls) == 1
    _assert_removed_metadata_snapshot(site, snapshot)
    wrapper = calls[0][1].parent
    assert not wrapper.exists()
    assert "was not moved; it is still at" in result.output


@pytest.mark.parametrize("outcome", ["source-not-moved", "exposure-moved", "exposure-unknown"])
def test_a14_enoent_is_uncertain(adopt_site, monkeypatch, outcome):
    """ENOENT requires observation but never licenses another rename attempt."""
    site = adopt_site
    before = _tree(site.source)
    real = adopt._rename
    calls = []
    snapshot = None
    aside = site.base / "aside"
    observed = None

    def rename(source, destination):
        nonlocal snapshot
        nonlocal observed
        if (source == site.source) != (outcome == "source-not-moved"):
            real(source, destination)
            return
        snapshot = _failure_trees(site)
        calls.append((source, destination))
        if outcome == "exposure-moved":
            real(source, destination)
        elif outcome == "exposure-unknown":
            source.rename(aside)
            observed = (_tree(site.share), _tree(aside))
        raise OSError(errno.ENOENT, "uncertain reply")

    monkeypatch.setattr(adopt, "_rename", rename)
    result = CliRunner().invoke(cli, _cli_args(site))
    assert result.exit_code == (0 if outcome == "exposure-moved" else 1), result.output
    if outcome == "source-not-moved":
        assert len(calls) == 1
        _assert_removed_metadata_snapshot(site, snapshot)
        wrapper = calls[0][1].parent
        assert not wrapper.exists()
        assert _tree(site.source) == before
        assert "was not moved; it is still at" in result.output
    elif outcome == "exposure-moved":
        final = calls[0][1]
        assert {p.name for p in final.iterdir()} == {*FILES, "data"}
        assert _tree(final / "data") == before
        assert "was found complete after ENOENT" in result.output
    else:
        assert len(calls) == 1
        assert (_tree(site.share), _tree(aside)) == observed
        assert "could not confirm where the folder is" in result.output


def _failure_trees(site):
    """Record both failure endpoints, including every regular file's bytes."""
    return _tree(site.landing), _tree(site.source.parent)


def _assert_removed_metadata_snapshot(site, snapshot):
    """Preserve every snapshot entry except the one removed metadata wrapper subtree."""
    names = {name.split("/", 1)[0] for name in snapshot[0] if name.startswith(".adopt-")}
    assert len(names) == 1
    name = names.pop()
    wrapper = site.landing / name
    expected = []
    for root, tree in zip((site.landing, site.source.parent), snapshot, strict=True):
        relative = wrapper.relative_to(root).as_posix()
        expected.append(
            {
                key: value
                for key, value in tree.items()
                if key != relative and not key.startswith(relative + "/")
            }
        )
    assert _failure_trees(site) == tuple(expected)
    assert not wrapper.exists()


def _second_adoption_folder(site):
    """Prepare the later attempt before any failure snapshot is taken."""
    other = site.source.parent / "Second Folder"
    other.mkdir()
    (other / "second.txt").write_bytes(b"another delivery")
    return other


def _assert_adoption_mark(site, other, wrapper, text):
    """The failure's listing must equal a fresh residue refusal's entire listing."""
    lines = text.splitlines()
    mark = f"left in place: {str(wrapper)!r} (adoption removes nothing after a failure)"
    assert mark in lines
    start = lines.index(mark) + 1
    end = next(i for i in range(start, len(lines)) if lines[i].startswith(f"{str(site.source)!r}:"))
    with pytest.raises(adopt.AdoptionRefused) as caught:
        adopt.adopt_intake(other, **site.kwargs())
    assert caught.value.code == "adoption_residue"
    refusal = str(caught.value).splitlines()
    assert refusal[-1] == "send this listing to the archive administrator"
    assert lines[start:end] == refusal[:-1]


def test_w2_raised_pre_attempt_recheck(adopt_site, monkeypatch):
    """A raised first recheck removes owned metadata and permits a later delivery."""
    site = adopt_site
    other = _second_adoption_folder(site)
    before = _tree(site.source)
    real_inventory = adopt._inventory
    inventory_calls = 0
    snapshot = None

    def inventory(*args, **kwargs):
        nonlocal inventory_calls, snapshot
        inventory_calls += 1
        if inventory_calls == 2:
            snapshot = _failure_trees(site)
            raise OSError(errno.EIO, "injected")
        return real_inventory(*args, **kwargs)

    monkeypatch.setattr(adopt, "_inventory", inventory)
    result = CliRunner().invoke(cli, _cli_args(site))
    assert snapshot is not None
    _assert_removed_metadata_snapshot(site, snapshot)
    assert result.exit_code == 1
    assert list(site.landing.iterdir()) == []
    assert _tree(site.source) == before
    assert adopt.adopt_intake(other, **site.kwargs()).path.is_dir()


def test_w3_interrupt_retry_recheck(adopt_site, monkeypatch):
    """An interrupt in the retry recheck leaves every byte and the refusal mark."""
    site = adopt_site
    monkeypatch.setenv("SUTRA_ADOPT_RENAME_WAIT_SECONDS", "5")
    other = _second_adoption_folder(site)
    before = _tree(site.source)
    real_inventory = adopt._inventory
    calls = []
    inventory_calls = 0
    snapshot = None

    def rename(source, destination):
        calls.append((source, destination))
        raise OSError(errno.EACCES, "held open")

    def inventory(*args, **kwargs):
        nonlocal inventory_calls, snapshot
        inventory_calls += 1
        if inventory_calls == 3:
            snapshot = _failure_trees(site)
            raise KeyboardInterrupt
        return real_inventory(*args, **kwargs)

    monkeypatch.setattr(adopt, "_rename", rename)
    monkeypatch.setattr(adopt, "_inventory", inventory)
    result = CliRunner().invoke(cli, _cli_args(site))
    assert snapshot is not None
    _assert_removed_metadata_snapshot(site, snapshot)
    assert result.exit_code == 1
    assert inventory_calls == 3
    assert len(calls) == 1
    wrapper = calls[0][1].parent
    assert not wrapper.exists()
    assert _tree(site.source) == before
    with monkeypatch.context() as patch:
        patch.setattr(
            adopt,
            "_rename",
            lambda source, destination: adopt.handover_fs.rename_noreplace(source, destination),
        )
        assert adopt.adopt_intake(other, **site.kwargs()).path.is_dir()
    assert not wrapper.exists()


def test_w4_wrapper_substituted_before_identity(adopt_site, monkeypatch):
    """Cleanup follows the recorded identity and owned bytes, even after pre-record substitution."""
    site = adopt_site
    other = _second_adoption_folder(site)
    real_mkdir, real_open = Path.mkdir, Path.open
    aside = site.base / "displaced-wrapper"
    wrapper = None
    snapshot = aside_snapshot = None

    def mkdir(path, *args, **kwargs):
        nonlocal wrapper
        real_mkdir(path, *args, **kwargs)
        if path.parent == site.landing and path.name.startswith(".adopt-"):
            wrapper = path
            path.rename(aside)
            real_mkdir(path)

    def opened(path, mode="r", *args, **kwargs):
        nonlocal snapshot, aside_snapshot
        if mode == "xb" and path.name == "manifest-sha256.txt":
            snapshot = _failure_trees(site)
            aside_snapshot = _tree(aside)
            raise OSError(errno.EIO, "injected")
        return real_open(path, mode, *args, **kwargs)

    monkeypatch.setattr(Path, "mkdir", mkdir)
    monkeypatch.setattr(Path, "open", opened)
    result = CliRunner().invoke(cli, _cli_args(site))
    assert snapshot is not None
    _assert_removed_metadata_snapshot(site, snapshot)
    assert _tree(aside) == aside_snapshot
    assert result.exit_code == 1
    assert not wrapper.exists()
    with monkeypatch.context() as patch:
        patch.setattr(Path, "open", real_open)
        patch.setattr(Path, "mkdir", real_mkdir)
        assert adopt.adopt_intake(other, **site.kwargs()).path.is_dir()


def test_w5_same_inode_rewrite(adopt_site, monkeypatch):
    """A same-inode foreign rewrite survives a failed wrapper sync byte for byte."""
    site = adopt_site
    other = _second_adoption_folder(site)
    real_sync = adopt._sync_directory
    calls = []
    snapshot = None
    foreign = b"foreign bagit bytes"

    def sync(path):
        nonlocal snapshot
        calls.append(path)
        if len(calls) == 2:
            target = path / "bagit.txt"
            identity = target.stat().st_ino
            with target.open("r+b") as stream:
                stream.truncate(0)
                stream.write(foreign)
            assert target.stat().st_ino == identity
            snapshot = _failure_trees(site)
            raise OSError(errno.EIO, "injected")
        real_sync(path)

    monkeypatch.setattr(adopt, "_sync_directory", sync)
    result = CliRunner().invoke(cli, _cli_args(site))
    assert snapshot is not None
    assert _failure_trees(site) == snapshot
    assert result.exit_code == 1
    wrapper = calls[1]
    assert {path.name for path in wrapper.iterdir()} == set(FILES)
    assert (wrapper / "bagit.txt").read_bytes() == foreign
    with pytest.raises(adopt.AdoptionRefused) as refused:
        adopt.adopt_intake(site.source, **site.kwargs())
    assert refused.value.code == "adoption_residue"
    assert adopt.adopt_intake(other, **site.kwargs()).path.is_dir()


@pytest.mark.parametrize("change", ["error", "source-moved", "source-replaced"])
def test_f1_failed_source_recheck_preserves_metadata(adopt_site, monkeypatch, change):
    """A retry recheck cannot authorize cleanup using an earlier non-move observation."""
    site = adopt_site
    before = _tree(site.source)
    real_inventory = adopt._inventory
    calls = []
    snapshot = None
    aside = site.base / "original-source"

    def rename(source, destination):
        calls.append((source, destination))
        raise OSError(errno.EACCES, "held open")

    def inventory(*args, **kwargs):
        nonlocal snapshot
        if calls:
            if change == "source-moved":
                site.source.rename(calls[0][1])
            elif change == "source-replaced":
                site.source.rename(aside)
                shutil.copytree(aside, site.source)
            snapshot = (_tree(site.share), _tree(aside))
            raise OSError(errno.EIO, "source retry recheck failed")
        return real_inventory(*args, **kwargs)

    monkeypatch.setattr(adopt, "_rename", rename)
    monkeypatch.setattr(adopt, "_inventory", inventory)
    result = CliRunner().invoke(cli, _cli_args(site))
    assert result.exit_code == 1
    wrapper = calls[0][1].parent
    assert set(FILES) <= {path.name for path in wrapper.iterdir()}
    assert (_tree(site.share), _tree(aside)) == snapshot
    assert len(calls) == 1
    assert "could not confirm where the folder is" in result.output
    assert "source retry recheck failed" in result.output
    assert (
        _tree(calls[0][1] if change == "source-moved" else aside if aside.exists() else site.source)
        == before
    )
    assert _catalog_rows(site)["intake"] == []


@pytest.mark.parametrize("change", ["source-between-reads", "before-exposure", "after-exposure"])
def test_f2_first_source_identity_and_payload_are_preserved(adopt_site, monkeypatch, change):
    """Neither a replacement source nor an empty delivery can pass the success path."""
    site = adopt_site
    before = _tree(site.source)
    aside = site.base / "original-payload"
    real_identity, real_inventory = adopt._identity, adopt._inventory
    real_rename, real_sync = adopt._rename, adopt._sync_directory
    real_check_roots = adopt._check_roots
    inventory_calls = source_reads = 0
    checked_roots = False
    calls = []

    def inventory(*args, **kwargs):
        nonlocal inventory_calls
        inventory_calls += 1
        return real_inventory(*args, **kwargs)

    def identity(path):
        nonlocal source_reads
        found = real_identity(path)
        if change == "source-between-reads" and checked_roots and path == site.source:
            source_reads += 1
            if source_reads == 1:
                site.source.rename(aside)
                site.source.mkdir()
                (site.source / "foreign.txt").write_bytes(b"replacement source")
        return found

    def check_roots(*args):
        nonlocal checked_roots
        real_check_roots(*args)
        checked_roots = inventory_calls == 2

    def rename(source, destination):
        calls.append((source, destination))
        real_rename(source, destination)
        if change == "after-exposure" and source.parent == site.landing:
            (destination / "data").rename(aside)

    def sync(path):
        real_sync(path)
        if change == "before-exposure" and calls and path == site.source.parent:
            calls[0][1].rename(aside)

    monkeypatch.setattr(adopt, "_identity", identity)
    monkeypatch.setattr(adopt, "_inventory", inventory)
    monkeypatch.setattr(adopt, "_check_roots", check_roots)
    monkeypatch.setattr(adopt, "_rename", rename)
    monkeypatch.setattr(adopt, "_sync_directory", sync)
    result = CliRunner().invoke(cli, _cli_args(site))
    assert result.exit_code == 1, result.output
    assert (
        len(calls) == {"source-between-reads": 0, "before-exposure": 1, "after-exposure": 2}[change]
    )
    if change == "source-between-reads":
        assert list(site.landing.iterdir()) == []
    else:
        (package,) = site.landing.iterdir()
        assert {path.name for path in package.iterdir()} == set(FILES)
    assert _tree(aside) == before
    if change == "source-between-reads":
        assert (site.source / "foreign.txt").read_bytes() == b"replacement source"
    else:
        assert not site.source.exists()
    assert "could not confirm where the folder is" in result.output
    assert _catalog_rows(site)["intake"] == []


@pytest.mark.parametrize("stage", ["source", "exposure"])
@pytest.mark.parametrize("moved", [False, True], ids=["refused", "reply-lost"])
def test_f4_notice_failure_cannot_bypass_observation(adopt_site, monkeypatch, caplog, stage, moved):
    """A broken notice sink still observes, syncs and completes a real adoption."""
    site = adopt_site
    before = _tree(site.source)
    real_rename, real_lstat, real_sync = adopt._rename, adopt._lstat, adopt._sync_directory
    failed = None
    observed, notes, synced = set(), [], []

    def rename(source, destination):
        nonlocal failed
        if failed is None and (source == site.source) == (stage == "source"):
            failed = (source, destination)
            if moved:
                real_rename(source, destination)
            raise OSError(errno.EIO, "rename reply lost")
        real_rename(source, destination)

    def lstat(path):
        if failed is not None:
            observed.add(path)
        return real_lstat(path)

    def sync(path):
        synced.append(path)
        real_sync(path)

    def notice(text):
        notes.append((text, set(observed)))
        raise RuntimeError("notice sink failed")

    monkeypatch.setattr(adopt, "_rename", rename)
    monkeypatch.setattr(adopt, "_lstat", lstat)
    monkeypatch.setattr(adopt, "_sync_directory", sync)
    result = adopt.adopt_intake(site.source, **site.kwargs(), notice=notice)
    assert result.path.is_dir()
    assert _tree(result.path / "data") == before
    assert result.warning is None
    assert notes
    assert all(set(failed) <= seen for _, seen in notes)
    assert synced[-1] == site.landing
    assert synced.count(site.landing) == 2
    assert "adoption notice delivery failed" in caplog.text
    assert "notice sink failed" in caplog.text
    assert _catalog_rows(site)["intake"] == []


@pytest.mark.parametrize("delay", ["past-deadline", "partial-interval", "large-interval"])
def test_f5_wait_never_starts_past_deadline(adopt_site, monkeypatch, delay):
    """Slow retries use only remaining time; accepted huge waits use safe chunks."""
    site = adopt_site
    before = _tree(site.source)
    clock = 100.0
    snapshot = None
    sleeps, calls = [], []
    if delay == "large-interval":
        monkeypatch.setenv("SUTRA_ADOPT_RENAME_WAIT_SECONDS", "1e100")
        monkeypatch.setenv("SUTRA_ADOPT_RENAME_INTERVAL_SECONDS", "1e100")

    def monotonic():
        return clock

    def sleep(seconds):
        nonlocal clock, snapshot
        sleeps.append((clock, seconds))
        if delay == "large-interval":
            # Exercise the first platform-safe chunk without a real enormous wait.
            snapshot = _failure_trees(site)
            raise KeyboardInterrupt
        clock += seconds

    def rename(source, destination):
        nonlocal clock, snapshot
        calls.append((source, destination))
        if len(calls) == 2:
            clock = 101.0 if delay == "past-deadline" else 100.495
        snapshot = _failure_trees(site)
        raise OSError(errno.EACCES, "held open")

    monkeypatch.setattr(adopt, "time", SimpleNamespace(monotonic=monotonic, sleep=sleep))
    monkeypatch.setattr(adopt, "_rename", rename)
    result = CliRunner().invoke(cli, _cli_args(site))
    assert result.exit_code == 1
    if delay == "past-deadline":
        assert len(sleeps) == 1
        assert len(calls) == 2
    elif delay == "partial-interval":
        assert len(sleeps) == 2
        assert sleeps[-1][1] == pytest.approx(0.005)
        assert all(start < 100.5 and seconds <= 100.5 - start for start, seconds in sleeps)
        assert len(calls) == 2
    else:
        assert 0 < sleeps[0][1] <= 60
        assert len(sleeps) == 1
        assert len(calls) == 1
    assert _tree(site.source) == before
    wrapper = calls[0][1].parent
    _assert_removed_metadata_snapshot(site, snapshot)
    assert not wrapper.exists()
    assert "was not moved; it is still at" in result.output
    assert _catalog_rows(site)["intake"] == []


def test_f6_lookup_failure_does_not_inherit_rename_errno(adopt_site, monkeypatch):
    """A permanent lookup failure after EIO is unknown immediately, without a retry."""
    site = adopt_site
    before = _tree(site.source)
    real_rename, real_lstat = adopt._rename, adopt._lstat
    calls = []
    lookup_failed = False

    def rename(source, destination):
        calls.append((source, destination))
        if len(calls) == 1:
            raise OSError(errno.EIO, "transient rename failure")
        real_rename(source, destination)

    def lstat(path):
        nonlocal lookup_failed
        if calls and not lookup_failed and path == site.source:
            lookup_failed = True
            raise PermissionError(errno.EACCES, "permanent observation failure")
        return real_lstat(path)

    monkeypatch.setattr(adopt, "_rename", rename)
    monkeypatch.setattr(adopt, "_lstat", lstat)
    result = CliRunner().invoke(cli, _cli_args(site))
    assert result.exit_code == 1, result.output
    assert len(calls) == 1
    assert lookup_failed
    assert "could not confirm where the folder is" in result.output
    (wrapper,) = site.landing.iterdir()
    assert {path.name for path in wrapper.iterdir()} == set(FILES)
    assert _tree(site.source) == before
    assert _catalog_rows(site)["intake"] == []


def test_w1_stale_observation_across_notice(adopt_site, monkeypatch):
    """A move during notice delivery invalidates the earlier non-move observation."""
    site = adopt_site
    monkeypatch.setenv("SUTRA_ADOPT_RENAME_WAIT_SECONDS", "5")
    other = _second_adoption_folder(site)
    before = _tree(site.source)
    real_inventory, real_rename = adopt._inventory, adopt._rename
    calls = []
    notices = []
    inventory_calls = 0
    snapshot = None

    def rename(source, destination):
        calls.append((source, destination))
        if len(calls) == 1:
            raise OSError(errno.EACCES, "held open")
        real_rename(source, destination)

    def inventory(*args, **kwargs):
        nonlocal inventory_calls
        inventory_calls += 1
        return real_inventory(*args, **kwargs)

    def notice(text):
        nonlocal snapshot
        notices.append(text)
        if len(notices) == 1:
            site.source.rename(calls[0][1])
            snapshot = _failure_trees(site)

    monkeypatch.setattr(adopt, "_rename", rename)
    monkeypatch.setattr(adopt, "_inventory", inventory)
    with pytest.raises(adopt.AdoptionFailed) as caught:
        adopt.adopt_intake(site.source, **site.kwargs(), notice=notice)
    assert snapshot is not None
    assert _failure_trees(site) == snapshot
    assert inventory_calls == 3
    assert len(calls) == 1
    wrapper = calls[0][1].parent
    assert {path.name for path in wrapper.iterdir()} == {*FILES, "data"}
    assert _tree(wrapper / "data") == before
    text = str(caught.value)
    assert "adoption could not confirm where the folder is" in text
    assert "the folder was not moved" not in text
    assert adopt.adopt_intake(other, **site.kwargs()).path.is_dir()


def test_w7_move_during_last_notice(adopt_site, monkeypatch):
    """A move during the last notice preserves the payload without a stale location claim."""
    site = adopt_site
    monkeypatch.setenv("SUTRA_ADOPT_RENAME_WAIT_SECONDS", "5")
    other = _second_adoption_folder(site)
    before = _tree(site.source)
    real_rename = adopt._rename
    calls = []
    notices = []
    clock = 100.0
    snapshot = None

    def monotonic():
        return clock

    def sleep(seconds):
        nonlocal clock
        clock += seconds

    def rename(source, destination):
        calls.append((source, destination))
        if len(calls) == 1:
            raise OSError(errno.EACCES, "held open")
        real_rename(source, destination)

    def notice(text):
        nonlocal clock, snapshot
        notices.append(text)
        if len(notices) == 1:
            site.source.rename(calls[0][1])
            snapshot = _failure_trees(site)
            clock += 10

    monkeypatch.setattr(adopt, "time", SimpleNamespace(monotonic=monotonic, sleep=sleep))
    monkeypatch.setattr(adopt, "_rename", rename)
    with pytest.raises(adopt.AdoptionFailed) as caught:
        adopt.adopt_intake(site.source, **site.kwargs(), notice=notice)
    assert snapshot is not None
    assert _failure_trees(site) == snapshot
    assert len(calls) == 1
    wrapper = calls[0][1].parent
    assert {path.name for path in wrapper.iterdir()} == {*FILES, "data"}
    assert _tree(wrapper / "data") == before
    text = str(caught.value)
    assert text.splitlines()[0].startswith("adoption could not confirm where the folder is")
    assert "the folder was not moved" not in text
    assert adopt.adopt_intake(other, **site.kwargs()).path.is_dir()

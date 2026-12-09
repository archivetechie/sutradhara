"""End-to-end CLI tests.

Exercises the full vertical slice: `db init` → `backends add` →
`backends list` → `scrub --backend` → `list assets`. This is the
demo of the rebuildable-index principle that the day-1 slice is
designed to prove.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
import sqlite3
import stat
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner
from sqlalchemy import Engine, select

from sutradhara.artifactclass_policy import AppleDoubleStagingPolicy, StagingPolicy
from sutradhara.catalog.models import (
    ArtifactClassPolicyRecord,
    ArtifactClassPool,
    Backend,
    Bundle,
    BundleMember,
    ExclusionRecord,
    IngestItem,
    Intake,
    LogicalAsset,
    Pool,
    ReviewDecision,
    Submission,
)
from sutradhara.catalog.session import create_all, make_engine, session_scope
from sutradhara.catalog.types import (
    AssetValidity,
    BackendKind,
    BackendTier,
    IntakeSourceKind,
    IntakeStatus,
    SubmissionStatus,
)
from sutradhara.cli.main import cli
from sutradhara.jobs.engine import submit
from sutradhara.jobs.models import Job, JobStatus
from sutradhara_receive import receive_source
from tests.bundle_group_helpers import bundle_kwargs
from tests.policy_helpers import seed_policy_rows
from tests.test_intake_adopt import adopt_site as adopt_site
from tests.test_intake_adopt import adopt_template as adopt_template

FIXTURE = Path(__file__).parent / "fixtures" / "remanence_objects.json"


@pytest.fixture
def cli_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> dict[str, str]:
    """Isolated per-test DB + CWD (monkeypatch handles cleanup)."""
    db_path = tmp_path / "sutradhara.db"
    monkeypatch.setenv("SUTRADHARA_DB_URL", f"sqlite:///{db_path}")
    monkeypatch.chdir(tmp_path)
    return {"db": str(db_path)}


def _run(args: list[str], expect_exit: int = 0) -> Any:
    runner = CliRunner()
    result = runner.invoke(cli, args)
    if result.exit_code != expect_exit:
        msg = (
            f"CLI args {args!r} exited {result.exit_code}, expected {expect_exit}\n"
            f"output:\n{result.output}"
        )
        if result.exception:
            import traceback

            msg += "\n" + "".join(
                traceback.format_exception(
                    type(result.exception),
                    result.exception,
                    result.exception.__traceback__,
                )
            )
        pytest.fail(msg)
    return result


def test_version(cli_env: dict[str, str]) -> None:
    result = _run(["--version"])
    assert "0.0.1" in result.output


def test_help_lists_subcommands(cli_env: dict[str, str]) -> None:
    result = _run(["--help"])
    for cmd in (
        "db",
        "backends",
        "list",
        "scrub",
        "intake",
        "admin",
        "arrangement",
        "archive",
        "review",
        "receive",
        "prepare",
        "offsite",
        "retention",
        "worker",
        "virtual",
        "reject",
        "unreject",
        "tag",
    ):
        assert cmd in result.output


def test_virtual_and_tag_help_surface_expected_verbs(cli_env: dict[str, str]) -> None:
    virtual = _run(["virtual", "--help"])
    for cmd in ("create", "add", "mv", "exclude", "include", "ls", "show", "restore"):
        assert cmd in virtual.output

    tag = _run(["tag", "--help"])
    assert "add" in tag.output
    assert "rm" in tag.output

    restore = _run(["archive", "restore", "--help"])
    assert "--force-rejected" in restore.output


def test_archive_help_surfaces_predicate_audit(cli_env: dict[str, str]) -> None:
    archive = _run(["archive", "--help"])
    assert "predicate-audit" in archive.output


def test_archive_predicate_audit_writes_artifact(cli_env: dict[str, str], tmp_path: Path) -> None:
    _run(["db", "init"])
    output = tmp_path / "archive-predicate-audit.json"

    result = _run(["archive", "predicate-audit", "--output", str(output)])

    assert "audited=0 affected=0 clean=True" in result.output
    report = json.loads(output.read_text())
    assert report["summary"] == {
        "audited_intakes": 0,
        "affected_intakes": 0,
        "missing_distinct_assets": 0,
        "clean": True,
    }
    duplicate = _run(["archive", "predicate-audit", "--output", str(output)], expect_exit=1)
    assert "pass --force" in duplicate.output


def test_archive_predicate_audit_accepts_mode_ro_url_without_changing_journal(
    cli_env: dict[str, str],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db_path = Path(cli_env["db"])
    engine = make_engine(f"sqlite:///{db_path}")
    create_all(engine)
    engine.dispose()
    with sqlite3.connect(db_path) as connection:
        assert connection.execute("PRAGMA journal_mode = DELETE").fetchone() == ("delete",)
    monkeypatch.setenv(
        "SUTRADHARA_DB_URL",
        f"sqlite:///file:{db_path}?mode=ro&uri=true",
    )
    output = tmp_path / "read-only-audit.json"

    result = _run(["archive", "predicate-audit", "--output", str(output)])

    assert "clean=True" in result.output
    assert output.exists()
    with sqlite3.connect(db_path) as connection:
        assert connection.execute("PRAGMA journal_mode").fetchone() == ("delete",)


def test_retention_help_surfaces_expected_verbs(cli_env: dict[str, str]) -> None:
    offsite = _run(["offsite", "--help"])
    assert "confirm" in offsite.output

    retention = _run(["retention", "--help"])
    for cmd in ("run", "status", "sweep-staging", "journal", "sitrep"):
        assert cmd in retention.output

    journal = _run(["retention", "journal", "--help"])
    for cmd in ("export", "check", "correct"):
        assert cmd in journal.output


def test_intake_help_replaces_scan_with_explicit_verbs(cli_env: dict[str, str]) -> None:
    result = _run(["intake", "--help"])
    assert "inspect" in result.output
    assert "register" in result.output
    assert "accept" in result.output
    assert "watch" in result.output
    assert "scan" not in result.output


def test_intake_register_and_accept_cli_publish_markers_post_commit(
    cli_env: dict[str, str],
    tmp_path: Path,
) -> None:
    _run(["db", "init"])
    engine = make_engine()
    try:
        seed_policy_rows(engine, "video-master")
    finally:
        engine.dispose()
    source = tmp_path / "source"
    source.mkdir()
    (source / "clip.mov").write_bytes(b"video")
    landing = tmp_path / "landing"
    first = receive_source(
        source,
        landing=landing,
        source_kind="card",
        operator="op",
        artifactclass="video-master",
    )
    second = receive_source(
        source,
        landing=landing,
        source_kind="card",
        operator="op",
        artifactclass="video-master",
    )

    _run(["intake", "register", first.intake_id, "--landing-root", str(landing)])
    _run(
        [
            "intake",
            "accept",
            second.intake_id,
            "--landing-root",
            str(landing),
            "--prepare",
            "hd-review",
        ]
    )

    assert (first.intake_dir / "intake.verified.json").is_file()
    accepted_receipt = json.loads((second.intake_dir / "intake.verified.json").read_text())
    assert accepted_receipt["requested_profile"] == "hd-review"


def test_intake_watch_cli_once_registers_prepares_and_surfaces_quarantine(
    cli_env: dict[str, str],
    tmp_path: Path,
) -> None:
    _run(["db", "init"])
    engine = make_engine()
    try:
        seed_policy_rows(engine, "video-master")
    finally:
        engine.dispose()
    source = tmp_path / "watch-source"
    source.mkdir()
    (source / "clip.mov").write_bytes(b"video")
    landing = tmp_path / "watch-landing"
    registered = receive_source(
        source,
        landing=landing,
        source_kind="card",
        operator="op",
        artifactclass="video-master",
    )

    result = _run(
        [
            "intake",
            "watch",
            "--landing-root",
            str(landing),
            "--once",
            "--settle-seconds",
            "0",
            "--stable-polls",
            "1",
            "--prepare",
            "hd-review",
        ]
    )

    assert "registered items=1" in result.output
    receipt = json.loads((registered.intake_dir / "intake.verified.json").read_text())
    assert receipt["requested_profile"] == "hd-review"
    with session_scope(make_engine()) as session:
        intake = session.get(Intake, registered.intake_id)
        assert intake is not None
        assert intake.requested_profile == "hd-review"

    bad = receive_source(
        source,
        landing=landing,
        source_kind="card",
        operator="op",
        artifactclass="video-master",
    )
    manifest = bad.manifest_path
    manifest.write_text(
        manifest.read_text(encoding="utf-8").replace(
            hashlib.sha256(b"video").hexdigest(), "0" * 64
        ),
        encoding="utf-8",
    )
    quarantined = _run(
        [
            "intake",
            "watch",
            "--landing-root",
            str(landing),
            "--once",
            "--settle-seconds",
            "0",
            "--stable-polls",
            "1",
            "--validation-attempts",
            "1",
        ],
        expect_exit=1,
    )
    assert "quarantined reason=bag-invalid" in quarantined.output
    assert (bad.intake_dir / "intake.quarantined.json").is_file()


def test_serve_grpc_enrollment_admin_actions(cli_env: dict[str, str], tmp_path: Path) -> None:
    _run(["db", "init"])
    token = _run(
        [
            "serve-grpc",
            "--issue-enroll-token",
            "--operator",
            "ada",
            "--device-id",
            "mac-1",
        ]
    ).output.strip()
    assert token

    device_dir = tmp_path / "device"
    from sutradhara.grpc.ca import generate_device_csr

    material = generate_device_csr(device_dir, device_id="mac-1")
    cert_path = tmp_path / "client.crt"
    signed = _run(
        [
            "serve-grpc",
            "--pki-dir",
            str(tmp_path / "pki"),
            "--sign-csr",
            str(material.csr_path),
            "--token",
            token,
            "--cert-out",
            str(cert_path),
        ]
    )
    assert "signed mac-1 for ada" in signed.output
    assert cert_path.is_file()
    revoked = _run(["serve-grpc", "--revoke-device", "mac-1"])
    assert "revoked 1 enrollment" in revoked.output


def test_db_init_creates_schema(cli_env: dict[str, str]) -> None:
    result = _run(["db", "init"])
    assert "OK" in result.output
    assert os.path.exists(cli_env["db"])


def test_arrangement_create_and_show_plain_text(
    cli_env: dict[str, str],
    tmp_path: Path,
) -> None:
    _run(["db", "init"])
    _seed_registered_intake(tmp_path, "intake-cli", "DCIM/A001.MOV", b"clip-a")

    created = _run(["arrangement", "create", "--from-intake", "intake-cli", "--label", "plain"])

    assert "arrangement 1: draft" in created.output
    assert "members=1/1" in created.output
    assert "submitted arrangement" not in created.output

    shown = _run(["arrangement", "show", "1"])

    assert "arrangement 1: draft" in shown.output
    assert "DCIM/A001.MOV item=1" in shown.output
    assert "submitted arrangement" not in shown.output


def test_arrangement_submit_cli_freezes_source_map(
    cli_env: dict[str, str],
    tmp_path: Path,
) -> None:
    _run(["db", "init"])
    _seed_registered_intake(tmp_path, "intake-cli", "DCIM/A001.MOV", b"clip-a")
    _run(["arrangement", "create", "--from-intake", "intake-cli", "--label", "plain"])

    submission_root = tmp_path / "submissions"
    submitted = _run(
        [
            "arrangement",
            "submit",
            "1",
            "--submission-root",
            str(submission_root),
            "--submitted-by",
            "tester",
        ]
    )

    assert "submitted arrangement 1:" in submitted.output

    engine = make_engine()
    with session_scope(engine) as session:
        submission = session.scalar(select(Submission))
        assert submission is not None
        assert submission.status == SubmissionStatus.PENDING_ARCHIVE
        assert Path(submission.source_map_path).is_file()

    # show now reflects the frozen (submitted) status.
    shown = _run(["arrangement", "show", "1"])
    assert "arrangement 1: submitted" in shown.output


def test_worker_once_cli_drains_validate_job(
    cli_env: dict[str, str],
    tmp_path: Path,
) -> None:
    _run(["db", "init"])
    source = tmp_path / "payload.txt"
    source.write_text("valid text", encoding="utf-8")
    payload = source.read_bytes()
    digest = hashlib.sha256(payload).digest()

    engine = make_engine()
    with session_scope(engine) as session:
        session.add(LogicalAsset(content_sha256=digest, size_bytes=len(payload)))
        job = submit(
            session,
            "validate",
            {
                "asset_hash": digest.hex(),
                "path": str(source),
                "validator": "utf-8",
            },
        )
        job_id = job.id

    result = _run(["worker", "--once", "--pools", "cpu=2"])

    assert "worker drained 1 job(s)" in result.output
    with session_scope(engine) as session:
        row = session.get(Job, job_id)
        asset = session.get(LogicalAsset, digest)
        assert row is not None
        assert row.status == JobStatus.SUCCEEDED
        assert asset is not None
        assert asset.validity == AssetValidity.OK


def test_backends_list_empty(cli_env: dict[str, str]) -> None:
    _run(["db", "init"])
    result = _run(["backends", "list"])
    assert "(no backends registered)" in result.output


def test_backends_add_and_list(cli_env: dict[str, str]) -> None:
    _run(["db", "init"])
    _run(
        [
            "backends",
            "add",
            "rem-primary",
            "--kind",
            "rem_tape",
            "--tier",
            "self_describing",
            "--fixture",
            str(FIXTURE),
        ]
    )
    result = _run(["backends", "list"])
    assert "rem-primary" in result.output
    assert "rem_tape" in result.output
    assert "tape" in result.output

    # JSON mode round-trips.
    result_json = _run(["backends", "list", "--json"])
    payload = json.loads(result_json.output.strip())
    assert payload["name"] == "rem-primary"
    assert payload["kind"] == "rem_tape"
    assert payload["implementation_family"] == "tape"
    assert payload["config"] == {"fixture_path": str(FIXTURE)}


def test_admin_reset_clears_catalog(cli_env: dict[str, str]) -> None:
    _run(["db", "init"])
    _run(
        [
            "backends",
            "add",
            "rem-primary",
            "--kind",
            "rem_tape",
            "--tier",
            "self_describing",
            "--fixture",
            str(FIXTURE),
        ]
    )

    result = _run(["admin", "reset", "--i-mean-it"])

    assert "OK" in result.output
    listed = _run(["backends", "list"])
    assert "(no backends registered)" in listed.output


def test_admin_reset_requires_confirmation(cli_env: dict[str, str]) -> None:
    _run(["admin", "reset"], expect_exit=2)


def test_top_level_review_shows_and_records_held_bundle(
    cli_env: dict[str, str],
) -> None:
    _run(["db", "init"])
    engine = make_engine()
    with session_scope(engine) as session:
        session.add(
            Bundle(
                id="bundle-held",
                **bundle_kwargs(seed="o-archive"),
                status="held",
                review_summary={"clusters": [{"prefix": "tmp/", "count": 2}]},
            )
        )
        session.add(
            Bundle(
                id="bundle-open",
                **bundle_kwargs(seed="o-archive"),
                status="open",
            )
        )

    shown = _run(["review", "bundle-held"])
    assert '"prefix": "tmp/"' in shown.output

    missing_actor = _run(
        ["review", "bundle-held", "--action", "exclude", "--why", "temporary files"],
        expect_exit=1,
    )
    assert "--who is required" in missing_actor.output

    not_held = _run(
        [
            "review",
            "bundle-open",
            "--action",
            "exclude",
            "--why",
            "temporary files",
            "--who",
            "operator",
        ],
        expect_exit=1,
    )
    assert "only held bundles can be reviewed" in not_held.output

    result = _run(
        [
            "review",
            "bundle-held",
            "--action",
            "exclude",
            "--scope",
            "just-this-ingest",
            "--subtree",
            "tmp/",
            "--why",
            "temporary files",
            "--who",
            "operator",
        ]
    )
    assert "recorded review decision" in result.output
    with session_scope(engine) as session:
        [decision] = session.query(ReviewDecision).all()
        assert decision.bundle_id == "bundle-held"
        assert decision.action == "exclude"
        assert decision.reason == "temporary files"
        assert decision.reviewer == "operator"


def test_archive_bundle_enqueue_persists_held_bundle_after_staging_failure(
    cli_env: dict[str, str],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The enqueue wrapper scans its (class, tree root) batch first; mock the
    # rem process boundary so the staging-hold path under test is reached.
    monkeypatch.setattr(
        "sutradhara.archive_enqueue.run_rem_archive_scan",
        lambda **kwargs: {"clusters": [], "exclusions": []},
    )
    _run(["db", "init"])
    source = tmp_path / "photo.tif"
    source.write_bytes(b"image-data")
    source.with_name("._photo.tif").write_bytes(b"not-appledouble")
    engine = make_engine()
    with session_scope(engine) as session:
        backend = Backend(
            name="rem-photo",
            kind=BackendKind.REM_TAPE,
            tier=BackendTier.SELF_DESCRIBING,
        )
        session.add(backend)
        session.flush()
        session.add(
            Pool(
                id="pool-photo",
                backend_id=backend.id,
                representation="rem-object-v1",
            )
        )
        session.add(ArtifactClassPool(artifactclass="photo", pool_id="pool-photo", active=True))
        session.add(
            ArtifactClassPolicyRecord(
                artifactclass="photo",
                ruleset="rem-object.photo.v1",
                expect="messy",
                target_bytes=1024,
                max_age_seconds=60,
                restore_preference=[],
                staging_config=StagingPolicy(
                    appledouble=AppleDoubleStagingPolicy(action="merge-to-xattrs")
                ).to_json(),
            )
        )

    result = _run(
        [
            "archive",
            "bundle",
            "enqueue",
            "photo",
            hashlib.sha256(b"image-data").hexdigest(),
            str(source),
            "--scan-root",
            str(tmp_path),
        ],
        expect_exit=1,
    )

    assert "appledouble-merge-failed" in result.output
    with session_scope(engine) as session:
        [bundle] = session.query(Bundle).all()
        assert bundle.status == "held"
        assert bundle.review_summary is not None
        assert bundle.review_summary["clusters"][0]["reason"] == "appledouble-merge-failed"


def _install_photo_class(engine: Engine, *, target_bytes: int) -> None:
    """One artifactclass with one REM-OBJECT pool, for the enqueue-wrapper tests."""
    with session_scope(engine) as session:
        backend = Backend(
            name="rem-photo",
            kind=BackendKind.REM_TAPE,
            tier=BackendTier.SELF_DESCRIBING,
        )
        session.add(backend)
        session.flush()
        session.add(Pool(id="pool-photo", backend_id=backend.id, representation="rem-object-v1"))
        session.add(ArtifactClassPool(artifactclass="photo", pool_id="pool-photo", active=True))
        session.add(
            ArtifactClassPolicyRecord(
                artifactclass="photo",
                ruleset="rem-object.photo.v1",
                expect="messy",
                target_bytes=target_bytes,
                max_age_seconds=60,
                restore_preference=[],
            )
        )


def test_archive_bundle_enqueue_reports_the_include_alone_bundle_not_the_accumulator(
    cli_env: dict[str, str],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """P1 gate residue F6: the CLI used to re-derive the group accumulator and
    print its id. A member at or over the group target routes include-alone to
    its own non-adoptable bundle, so the printed id named a bundle the member
    is not in — an operator following it reviews the wrong member set. The CLI
    must report the bundle the member actually landed in.

    Both members live in ONE tree with the big one in a subdirectory, and both
    are enqueued against that tree's root. Giving each fixture its own parent
    directory would make ``--scan-root`` and ``source.parent`` coincide and
    hide whether the wrapper scans the tree or just the file's own folder."""
    scans: list[dict[str, Any]] = []

    def fake_scan(**kwargs: Any) -> dict[str, Any]:
        scans.append(kwargs)
        return {"clusters": [], "exclusions": []}

    monkeypatch.setattr("sutradhara.archive_enqueue.run_rem_archive_scan", fake_scan)
    _run(["db", "init"])
    engine = make_engine()
    _install_photo_class(engine, target_bytes=64)

    tree = tmp_path / "tree"
    (tree / "proxies").mkdir(parents=True)
    small = tree / "small.tif"
    small.write_bytes(b"s" * 8)
    big = tree / "proxies" / "big.tif"
    big.write_bytes(b"b" * 128)

    accumulated = _run(
        [
            "archive",
            "bundle",
            "enqueue",
            "photo",
            hashlib.sha256(b"s" * 8).hexdigest(),
            str(small),
            "--scan-root",
            str(tree),
        ]
    )
    include_alone = _run(
        [
            "archive",
            "bundle",
            "enqueue",
            "photo",
            hashlib.sha256(b"b" * 128).hexdigest(),
            str(big),
            "--scan-root",
            str(tree),
        ]
    )

    # Both scans ran over the TREE, never over the member's own directory:
    # rules match paths relative to whatever root rem is handed.
    assert [kwargs["inputs"] for kwargs in scans] == [[tree], [tree]]

    accumulator_id = accumulated.output.rsplit("bundle ", 1)[1].strip()
    funnel_id = include_alone.output.rsplit("bundle ", 1)[1].strip()
    assert funnel_id != accumulator_id
    with session_scope(engine) as session:
        funnel = session.get(Bundle, funnel_id)
        assert funnel is not None
        # Non-adoptable by construction, and it really holds the big member,
        # recorded under its tree-relative name rather than a bare basename.
        assert funnel.archive_id is not None
        assert [member.member_path for member in funnel.members] == ["proxies/big.tif"]
        accumulator = session.get(Bundle, accumulator_id)
        assert accumulator is not None
        assert accumulator.status == "open"
        assert [member.member_path for member in accumulator.members] == ["small.tif"]


def test_archive_bundle_enqueue_honours_a_path_scoped_exclusion_prefix(
    cli_env: dict[str, str],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The round-4 inversion, pinned at the CLI. The single-file wrapper used
    to scan ``source.parent`` and call the member by its basename, so for
    ``<tree>/proxies/x.mov`` rem saw a root containing only ``x.mov`` and a
    rule scoped ``proxies/**`` could never fire — the member was silently
    enqueued and archived under a rule that says do not archive it. The
    wrapper must scan the tree root and match the member by its tree-relative
    path, so a prefix verdict reported for that tree actually withholds it."""
    monkeypatch.setattr(
        "sutradhara.archive_enqueue.run_rem_archive_scan",
        lambda **kwargs: {
            "clusters": [],
            "exclusions": [
                {
                    "prefix": "proxies",
                    "reason": "exclude-rule",
                    "count": 1,
                    "bytes_total": 9,
                    "samples": ["proxies/x.mov"],
                }
            ],
        },
    )
    _run(["db", "init"])
    engine = make_engine()
    _install_photo_class(engine, target_bytes=1024)

    tree = tmp_path / "tree"
    (tree / "proxies").mkdir(parents=True)
    proxy = tree / "proxies" / "x.mov"
    proxy.write_bytes(b"proxy-fps")

    result = _run(
        [
            "archive",
            "bundle",
            "enqueue",
            "photo",
            hashlib.sha256(b"proxy-fps").hexdigest(),
            str(proxy),
            "--scan-root",
            str(tree),
        ]
    )

    assert "not enqueued" in result.output
    assert "'proxies/x.mov'" in result.output
    assert "excluded=['proxies']" in result.output
    with session_scope(engine) as session:
        assert session.query(BundleMember).all() == []
        [record] = session.query(ExclusionRecord).all()
        assert record.path == "proxies"
        assert record.logical_asset_hash is None
        assert record.detail["scan_root"] == str(tree)


def test_archive_bundle_enqueue_refuses_a_source_outside_the_scan_root(
    cli_env: dict[str, str],
    tmp_path: Path,
) -> None:
    """A source outside ``--scan-root`` has no tree-relative path, so no
    path-scoped rule could match it. Guards a wrapper that quietly falls back
    to the basename — the same silent-disarm the scan root exists to stop."""
    _run(["db", "init"])
    _install_photo_class(make_engine(), target_bytes=1024)

    tree = tmp_path / "tree"
    tree.mkdir()
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    stray = elsewhere / "x.mov"
    stray.write_bytes(b"stray")

    result = _run(
        [
            "archive",
            "bundle",
            "enqueue",
            "photo",
            hashlib.sha256(b"stray").hexdigest(),
            str(stray),
            "--scan-root",
            str(tree),
        ],
        expect_exit=1,
    )
    assert "is not under --scan-root" in result.output


def test_admin_doctor_reports_rem_and_key_registry(
    cli_env: dict[str, str],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rem = tmp_path / "rem"
    rem.write_text("#!/bin/sh\nexit 0\n")
    rem.chmod(rem.stat().st_mode | stat.S_IXUSR)
    monkeypatch.setenv("REM_BIN", str(rem))
    monkeypatch.setenv("SUTRADHARA_KEY_REGISTRY_DIR", str(tmp_path / "keys"))

    result = _run(["admin", "doctor"])

    assert f"rem: OK - using {rem}" in result.output
    assert "key-registry: OK" in result.output


def test_admin_doctor_strict_fails_on_missing_rem(
    cli_env: dict[str, str],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("REM_BIN", str(tmp_path / "missing-rem"))
    monkeypatch.setenv("SUTRADHARA_KEY_REGISTRY_DIR", str(tmp_path / "keys"))

    result = _run(["admin", "doctor", "--strict"], expect_exit=1)

    assert "rem: WARN" in result.output
    assert "one or more diagnostics" in result.output


def test_scrub_against_empty_catalog_populates_everything(cli_env: dict[str, str]) -> None:
    """The load-bearing demo: scrub fills an empty catalog from a backend."""
    _run(["db", "init"])
    _run(
        [
            "backends",
            "add",
            "rem-primary",
            "--kind",
            "rem_tape",
            "--tier",
            "self_describing",
            "--fixture",
            str(FIXTURE),
        ]
    )

    result = _run(["scrub", "--backend", "rem-primary"])
    # Fixture has 3 unique assets, 4 copies (one asset has 2 copies).
    assert "assets added:      3" in result.output
    assert "copies added:      4" in result.output
    assert "copies updated:    0" in result.output
    assert "copies missing:    0" in result.output

    # List shows them.
    listed = _run(["list", "assets"])
    assert listed.output.count("rem-primary") == 3
    # First two assets have 1 copy; third has 2.
    assert "  1  " in listed.output  # at least one row with copy count 1
    assert "  2  " in listed.output  # at least one row with copy count 2


def test_second_scrub_is_idempotent(cli_env: dict[str, str]) -> None:
    """Re-scrubbing the same backend updates timestamps, adds nothing."""
    _run(["db", "init"])
    _run(
        [
            "backends",
            "add",
            "rem-primary",
            "--kind",
            "rem_tape",
            "--fixture",
            str(FIXTURE),
        ]
    )
    _run(["scrub", "--backend", "rem-primary"])  # first scrub

    result = _run(["scrub", "--backend", "rem-primary"])  # second scrub
    assert "assets added:      0" in result.output
    assert "copies added:      0" in result.output
    assert "copies updated:    4" in result.output
    assert "copies missing:    0" in result.output


def test_dedup_across_two_backends_into_one_asset(cli_env: dict[str, str], tmp_path: Path) -> None:
    """Same content on two backends → one logical asset, two copies.

    This is the spec's load-bearing dedup claim (spec-v0.1.md §2
    principle 3, §4.1: same hash = same row).
    """
    # Build a second fixture with the same first-asset content but a
    # different tape_uuid / object_id (so the copy isn't a duplicate-locator).
    import base64
    import hashlib

    content = b"hello world"  # matches the first object in the main fixture
    h = hashlib.sha256(content).hexdigest()
    second_fixture = tmp_path / "second.json"
    second_fixture.write_text(
        json.dumps(
            [
                {
                    "object_id": "00000000-0000-0000-0000-000000000099",
                    "caller_object_id": "asset-on-second-backend",
                    "content_sha256": h,
                    "logical_size_bytes": len(content),
                    "body_format": "rem-tar-v1",
                    "caller_metadata": {"campaign": "second"},
                    "content_b64": base64.b64encode(content).decode(),
                    "copies": [
                        {
                            "tape_uuid": "d" * 32,
                            "tape_file_number": 1,
                            "first_body_lba": 0,
                            "health": "ok",
                        }
                    ],
                }
            ]
        )
    )

    _run(["db", "init"])
    _run(["backends", "add", "primary", "--kind", "rem_tape", "--fixture", str(FIXTURE)])
    _run(["backends", "add", "mirror", "--kind", "rem_tape", "--fixture", str(second_fixture)])

    _run(["scrub", "--backend", "primary"])
    second = _run(["scrub", "--backend", "mirror"])

    # The mirror's only asset is byte-identical to one already in catalog.
    # → 0 assets added (deduplicated), 1 copy added.
    assert "assets added:      0" in second.output
    assert "copies added:      1" in second.output

    # JSON listing confirms one asset now has copies across two backends.
    listed = _run(["list", "assets", "--json"])
    rows = [json.loads(line) for line in listed.output.strip().split("\n")]
    [shared] = [r for r in rows if r["content_sha256"] == h]
    assert shared["copies_by_backend"] == {"primary": 1, "mirror": 1}


def test_scrub_marks_missing_when_backend_loses_an_object(
    cli_env: dict[str, str], tmp_path: Path
) -> None:
    """A copy that was previously present and is no longer enumerated must
    be marked MISSING, not deleted."""
    import base64
    import hashlib

    # Initial fixture: two objects.
    full = tmp_path / "full.json"
    objects = []
    for i, content in enumerate([b"first", b"second"]):
        objects.append(
            {
                "object_id": f"00000000-0000-0000-0000-{i:012x}",
                "caller_object_id": f"a{i}",
                "content_sha256": hashlib.sha256(content).hexdigest(),
                "logical_size_bytes": len(content),
                "content_b64": base64.b64encode(content).decode(),
                "copies": [
                    {
                        "tape_uuid": f"{i:032x}",
                        "tape_file_number": 1,
                        "first_body_lba": 0,
                        "health": "ok",
                    }
                ],
            }
        )
    full.write_text(json.dumps(objects))
    _run(["db", "init"])
    _run(["backends", "add", "tape1", "--kind", "rem_tape", "--fixture", str(full)])
    _run(["scrub", "--backend", "tape1"])

    # Now point the same backend at a smaller fixture missing the second object.
    smaller = tmp_path / "smaller.json"
    smaller.write_text(json.dumps(objects[:1]))

    # Re-register at the new fixture (in production this would be an
    # operator's `backends update` or moved underlying storage; we simulate
    # by re-creating the backend via SQL).
    from sqlalchemy import select

    from sutradhara.catalog.models import Backend
    from sutradhara.catalog.session import make_engine, session_scope

    engine = make_engine()
    with session_scope(engine) as s:
        b = s.scalars(select(Backend).where(Backend.name == "tape1")).one()
        b.config = {"fixture_path": str(smaller)}

    result = _run(["scrub", "--backend", "tape1"])
    assert "copies updated:    1" in result.output
    assert "copies missing:    1" in result.output

    listed = _run(["list", "assets", "--json"])
    rows = [json.loads(line) for line in listed.output.strip().split("\n")]
    missing_hash = hashlib.sha256(b"second").hexdigest()
    [missing_asset] = [r for r in rows if r["content_sha256"] == missing_hash]
    assert missing_asset["copies_by_backend"] == {}


def test_scrub_unknown_backend_exits_nonzero(cli_env: dict[str, str]) -> None:
    _run(["db", "init"])
    result = _run(["scrub", "--backend", "no-such-backend"], expect_exit=2)
    assert "no backend named" in result.output


def test_backend_without_required_config_errors(cli_env: dict[str, str]) -> None:
    """rem_tape backend needs either live daemon config or an explicit dev fixture."""
    _run(["db", "init"])
    _run(["backends", "add", "broken", "--kind", "rem_tape"])
    result = _run(["scrub", "--backend", "broken"], expect_exit=2)
    assert "needs config.fixture_path" in result.output
    assert "config.daemon_endpoint" in result.output


def _seed_registered_intake(
    tmp_path: Path,
    intake_id: str,
    relpath: str,
    payload: bytes,
) -> None:
    source = tmp_path / intake_id / "data" / relpath
    source.parent.mkdir(parents=True, exist_ok=True)
    source.write_bytes(payload)
    digest = hashlib.sha256(payload).digest()
    now = dt.datetime.now(dt.UTC)
    engine = make_engine()
    with session_scope(engine) as session:
        session.add(
            Intake(
                intake_id=intake_id,
                operator="tester",
                source_kind=IntakeSourceKind.CARD,
                source_ref="card-a",
                artifactclass="s-masters",
                label=intake_id,
                manifest_path=str(tmp_path / intake_id / "manifest-sha256.txt"),
                manifest_digest=hashlib.sha256(payload).hexdigest(),
                status=IntakeStatus.REGISTERED,
                registered_at=now,
            )
        )
        session.add(LogicalAsset(content_sha256=digest, size_bytes=len(payload)))
        session.flush()
        stat_result = source.stat()
        session.add(
            IngestItem(
                intake_id=intake_id,
                logical_asset_hash=digest,
                as_received_path=relpath,
                virtual_path=relpath,
                st_dev=stat_result.st_dev,
                st_ino=stat_result.st_ino,
                size_bytes=len(payload),
                artifactclass="s-masters",
                item_metadata={"source_path": str(source)},
            )
        )


@pytest.mark.parametrize("kind", ["A", "B", "missing", "held"])
def test_intake_put_back_status_and_exit(adopt_site, kind):
    from tests.test_adoption_wrappers import wrapper
    from tests.test_intake_adopt import _tree

    site = adopt_site
    before = _tree(site.source)
    name = ".adopt-waiting"
    if kind != "missing":
        waiting = wrapper(site, moved=kind == "B")
        if kind == "held":
            (waiting / "foreign").write_bytes(b"held")
    args = ["intake", "put-back", name]
    for flag, value in (
        ("--landing-root", site.landing),
        ("--share-root", site.share),
        ("--restored-root", site.restored),
        ("--previews-root", site.previews),
    ):
        args.extend([flag, str(value)])
    result = CliRunner().invoke(cli, args)
    assert result.exit_code == (2 if kind == "held" else 0), result.output
    status = {"A": "removed", "B": "put-back", "missing": "nothing", "held": "refused"}[kind]
    assert result.output.startswith(status + ":")
    assert _tree(site.source) == before
    if kind == "held":
        assert "foreign" in result.stderr
        assert str(waiting) in result.stderr
    else:
        assert list(site.landing.iterdir()) == []


def test_intake_put_back_root_environment(adopt_site, monkeypatch):
    from tests.test_adoption_wrappers import wrapper

    site = adopt_site
    waiting = wrapper(site, moved=True)
    for variable, value in (
        ("SUTRA_RECEIVE_LANDING_ROOT", site.landing),
        ("SUTRA_SHARE_ROOT", site.share),
        ("SUTRA_RESTORED_ROOT", site.restored),
        ("SUTRADHARA_CACHE_ROOT", site.previews),
    ):
        monkeypatch.setenv(variable, str(value))
    result = CliRunner().invoke(cli, ["intake", "put-back", waiting.name])
    assert result.exit_code == 0, result.output
    assert site.source.is_dir()
    assert not waiting.exists()

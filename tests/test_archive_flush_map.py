"""Flush-time catalog map: render, the map-only rem route, failure loop, preflight.

Every test names the failure it guards.

Two of these tests exist specifically because ``LocalArchiveBuilder`` ignores
``map_path`` — a map defect cannot fail a LocalArchiveBuilder test, and two
verify rounds flagged the map route as the one that ships green and fails on
iron. ``test_group_flush_builds_by_map_through_rem_builder`` and
``test_map_route_argv_carries_map_source_root_slash_and_no_inputs_or_rules``
therefore execute ``RemArchiveBuilder``'s own code path, mocking only the
process boundary.
"""

from __future__ import annotations

import hashlib
import json
import os
import stat
import subprocess
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import Engine, select

from sutradhara.archive_bundle import enqueue_artifact
from sutradhara.archive_fanout import (
    ArchiveFanoutError,
    BuildArtifact,
    FlushPreflightShort,
    LocalArchiveBuilder,
    RemArchiveBuilder,
    SealKeyUnavailable,
    _member_input,
    _member_rows_for_flush,
    _render_flush_map,
    flush_bundle,
    preflight_seal_keys,
)
from sutradhara.artifactclass_policy import (
    ArtifactClassPolicy,
    BundlingPolicy,
    DurabilityPolicy,
    PlacementPolicy,
    apply_artifactclass_policy,
    get_artifactclass_policy,
)
from sutradhara.backend.port import (
    BackendLocator,
    ByteRange,
    CopyRecord,
    StreamKind,
    VerifyObserver,
    VerifyResult,
)
from sutradhara.catalog.models import (
    Arrangement,
    Backend,
    Bundle,
    BundleMember,
    Copy,
    IngestItem,
    Intake,
    LogicalAsset,
    Pool,
    StagingTransform,
    Submission,
    SubmissionMember,
)
from sutradhara.catalog.session import create_all, make_engine, session_scope
from sutradhara.catalog.types import (
    BackendKind,
    BackendTier,
    IntakeSourceKind,
    IntakeStatus,
    content_hash,
)
from sutradhara.occurrence import obligated_member_name
from sutradhara.rem_archive_cli import RemArchiveBuildResult
from sutradhara.replication import PoolTarget
from sutradhara.resource_control import ResourceControlUnavailable
from sutradhara.sealing.port import Representation
from sutradhara.sealing.rem_object import REM_OBJECT_CHUNK_SIZE
from tests.bundle_group_helpers import bundle_kwargs
from tests.key_helpers import make_test_key_registry, registry_with_recovery

MAP_HEADER = "archive_path\tsource_path\tsha256\tsize\tingest_item_id"


class _SealProcessReached(Exception):
    """Stop a valid sealing leg exactly at the process boundary."""


@pytest.mark.parametrize(
    "case", ["missing", "recovery", "unknown", "retired", "no-recovery", "good"]
)
def test_sealed_flush_checks_keys_before_claim(
    engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    """T1: key faults leave the live transaction unclaimed; valid keys reach rem."""
    if case == "no-recovery":
        registry = make_test_key_registry(tmp_path / "keys")
        recovery_id = None
    else:
        registry, recovery = registry_with_recovery(tmp_path / "keys")
        recovery_id = recovery.key_id
    hot = registry.create_epoch("archive")
    epoch = hot.key_id
    if case == "missing":
        epoch = None
    elif case == "recovery":
        epoch = recovery_id
    elif case == "unknown":
        epoch = "archive-" + "f" * 32
    elif case == "retired":
        registry.retire_epoch(hot.key_id)
    calls: list[dict[str, Any]] = []

    def process(**kwargs: Any) -> Any:
        calls.append(kwargs)
        raise _SealProcessReached

    monkeypatch.setattr("sutradhara.archive_fanout.run_rem_archive_build", process)
    source = tmp_path / "sealed.bin"
    source.write_bytes(b"sealed member")
    backend = _WriteBackend()
    with session_scope(engine) as session:
        _install_class(
            session, "sealed", pools=(("sealed-pool", Representation.REM_ENCRYPT_V1.value),)
        )
        bundle_id = _enqueue(
            session, artifactclass="sealed", source=source, member_path=source.name
        ).id

    with session_scope(engine) as session:
        kwargs = dict(
            bundle_id=bundle_id,
            backends=_backends_for(session, backend),
            builder=RemArchiveBuilder(keys=registry),
            key_epoch=epoch,
        )
        if case == "good":
            with pytest.raises(_SealProcessReached):
                flush_bundle(session, **kwargs)
            assert calls
            return
        with pytest.raises(SealKeyUnavailable) as caught:
            flush_bundle(session, **kwargs)
        # These assertions precede session exit/rollback: the build also checks keys.
        bundle = session.get(Bundle, bundle_id)
        assert bundle is not None
        assert bundle.claimed_by is None, "no claim before key validation"
        assert bundle.status == "open"
        assert bundle.archive_id is None
        assert calls == []
        assert caught.value.reason == (
            "key-epoch-missing" if case == "missing" else "key-epoch-unusable"
        )
        assert "sealed-pool" in str(caught.value)
        assert "sutra archive bundle flush" in str(caught.value)
        assert "sutra archive bundle sweep" in str(caught.value)
        assert "--key-epoch" in str(caught.value)
        assert "-p key_epoch=" in str(caught.value)


def test_sealed_build_rejects_unknown_epoch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """T3: a real registry refuses an unknown epoch before invoking rem."""
    registry, _ = registry_with_recovery(tmp_path / "keys")
    calls: list[object] = []
    monkeypatch.setattr(
        "sutradhara.archive_fanout.run_rem_archive_build", lambda **kw: calls.append(kw)
    )
    with pytest.raises(SealKeyUnavailable) as caught:
        RemArchiveBuilder(keys=registry).build(
            bundle=Bundle(id="sealed-build", **bundle_kwargs(seed="sealed-build")),
            members=(),
            representation=Representation.REM_ENCRYPT_V1,
            ruleset="",
            key_epoch="archive-" + "f" * 32,
            work_dir=tmp_path,
            map_path=tmp_path / "map",
            source_root=tmp_path,
        )
    assert calls == []
    assert caught.value.reason == "key-epoch-unusable"
    assert "unknown key epoch" in str(caught.value)


@pytest.mark.parametrize("phase", ["recipients", "public-path"])
@pytest.mark.parametrize(
    "fault",
    [
        KeyError("unknown epoch"),
        ValueError("malformed state"),
        RuntimeError("invalid material"),
        UnicodeDecodeError("utf-8", b"\xff", 0, 1, "invalid registry text"),
        OSError("unreadable registry"),
        ResourceControlUnavailable("scope unavailable"),
    ],
    ids=["unknown", "malformed", "invalid", "unicode", "os", "scope"],
)
def test_sealed_build_translates_key_faults_only(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, phase: str, fault: Exception
) -> None:
    """T3: build recipient and public-path faults share the preflight taxonomy."""
    registry, _ = registry_with_recovery(tmp_path / "keys")
    epoch = registry.create_epoch("archive")
    calls: list[object] = []

    def fail(*_args: Any, **_kwargs: Any) -> Any:
        raise fault

    monkeypatch.setattr(
        registry, "recipients_for_seal" if phase == "recipients" else "public_key_path", fail
    )
    monkeypatch.setattr(
        "sutradhara.archive_fanout.run_rem_archive_build", lambda **kw: calls.append(kw)
    )
    expected = (
        type(fault)
        if isinstance(fault, (OSError, ResourceControlUnavailable))
        else SealKeyUnavailable
    )
    with pytest.raises(expected) as caught:
        RemArchiveBuilder(keys=registry).build(
            bundle=Bundle(id="sealed-build", **bundle_kwargs(seed="sealed-build")),
            members=(),
            representation=Representation.REM_ENCRYPT_V1,
            ruleset="",
            key_epoch=epoch.key_id,
            work_dir=tmp_path,
            map_path=tmp_path / "map",
            source_root=tmp_path,
        )
    assert calls == []
    if isinstance(caught.value, SealKeyUnavailable):
        assert caught.value.reason == "key-epoch-unusable"
        assert str(fault) in str(caught.value)
    else:
        assert caught.value is fault


def test_seal_preflight_checks_each_epoch_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Multiple sealed pools sharing an epoch perform one registry selection."""
    registry = make_test_key_registry(tmp_path / "keys")
    builder = RemArchiveBuilder(keys=registry)
    calls: list[str] = []
    monkeypatch.setattr(builder, "seal_recipients", lambda epoch: calls.append(epoch))
    backend = _WriteBackend()
    epochs = ["archive-" + char * 32 for char in ("1", "1", "2")]
    targets = [
        (
            backend,
            PoolTarget(
                pool_id=f"p{i}",
                artifactclass="sealed",
                backend_id=1,
                backend_name="rem",
                representation=Representation.REM_ENCRYPT_V1.value,
                key_epoch=epoch,
            ),
        )
        for i, epoch in enumerate(epochs)
    ]
    preflight_seal_keys(targets, builder)
    assert calls == [epochs[0], epochs[2]]


@pytest.fixture
def engine() -> Iterator[Engine]:
    eng = make_engine("sqlite:///:memory:")
    create_all(eng)
    yield eng
    eng.dispose()


def test_c2_changed_source_refused_at_build(engine, tmp_path, monkeypatch):
    """Real REM refuses changed catalogue bytes before any backend append (BASE-green)."""
    from click.testing import CliRunner

    from sutradhara.catalog.models import AssetLocator
    from sutradhara.cli.main import cli
    from sutradhara.rem_archive_cli import resolve_rem_bin

    source = tmp_path / "member.bin"
    source.write_bytes(b"original")
    digest = hashlib.sha256(b"original").digest()
    with session_scope(engine) as session:
        _install_class(
            session, "changed", pools=(("rem-pool", "rem-object-v1"),), target_gb=0.000000001
        )
        session.add(LogicalAsset(content_sha256=digest, size_bytes=8))
        session.flush()
        bundle, _, _ = enqueue_artifact(
            session,
            artifactclass="changed",
            policy=get_artifactclass_policy(session, "changed"),
            logical_asset_hash=digest,
            source_path=source,
            member_path="member.bin",
        )
        bundle_id = bundle.id
    source.write_bytes(b"modified")
    writes = []

    class SpyBackend(_WriteBackend):
        def write_object_to_pool(self, *args, **kwargs):
            writes.append((args, kwargs))
            return super().write_object_to_pool(*args, **kwargs)

    backend = SpyBackend()
    monkeypatch.setattr("sutradhara.cli.archive.make_engine", lambda: engine)
    monkeypatch.setattr("sutradhara.backend.factory.backend_from_row", lambda row: backend)
    monkeypatch.setattr(
        "sutradhara.archive_fanout.probe_share", lambda *args, **kwargs: True, raising=False
    )
    result = CliRunner().invoke(cli, ["archive", "bundle", "sweep", "--rem-bin", resolve_rem_bin()])
    assert writes == []
    assert result.exit_code != 0
    with session_scope(engine) as session:
        assert list(session.scalars(select(AssetLocator))) == []
        assert list(session.scalars(select(Copy))) == []
        member = session.scalar(select(BundleMember))
        assert member.bundle_id != bundle_id
        assert session.get(Bundle, member.bundle_id).status == "held"


@pytest.mark.parametrize(
    "fault",
    [
        "preclaim",
        "long-stderr",
        "second-probe",
        "cause",
        "context",
        "oserror",
        "revalidate",
        "claim-revalidate",
    ],
)
def test_c2_share_failure_worker(tmp_path, monkeypatch, fault, request):
    """A failed share is retryable, including attribution hidden by bounded stderr."""
    import datetime as dt
    import errno
    import shlex
    import sqlite3

    import sutradhara.archive_fanout as fanout
    import sutradhara.rem_archive_cli as wrapper
    from sutradhara.catalog.models import ExclusionRecord, ReviewDecision
    from sutradhara.jobs.config import WorkerConfig
    from sutradhara.jobs.engine import submit
    from sutradhara.jobs.models import JobAttempt
    from sutradhara.jobs.worker import JobWorker
    from sutradhara.share_probe import ShareTransientError

    def verdicts(session):
        return (
            session.execute(
                select(LogicalAsset.content_sha256, LogicalAsset.validity).order_by(
                    LogicalAsset.content_sha256
                )
            ).all(),
            session.execute(
                select(*ExclusionRecord.__table__.c).order_by(ExclusionRecord.id)
            ).all(),
            session.execute(select(*ReviewDecision.__table__.c).order_by(ReviewDecision.id)).all(),
        )

    engine = make_engine(f"sqlite:///{tmp_path / 'share.db'}")
    create_all(engine)
    request.addfinalizer(engine.dispose)
    bundle_id, backend = _two_member_bundle(engine, tmp_path)
    with session_scope(engine) as session:
        bundle = session.get(Bundle, bundle_id)
        bundle.opened_at = dt.datetime.now(dt.UTC) - dt.timedelta(days=2)
        bundle.archive_id = f"archive-{bundle_id}"
        before = [(row.id, row.bundle_id) for row in session.scalars(select(BundleMember))]
        before_verdicts = verdicts(session)
    claims, probes, errors, commands = [], [], [], []
    actual_claim = fanout.claim_bundle_for_flush
    actual_build = wrapper.run_rem_archive_build
    stderr = (
        "error: source map line 2 canonicalize source_path /"
        + "long-path/" * 70
        + "member: Input/output error (os error 5)"
    )
    if fault in {"second-probe", "claim-revalidate"}:
        stderr = (
            "error: source map line 2 canonicalize source_path /stage/member: "
            "No such file or directory (os error 2)"
        )

    def probe(paths, timeout_s=20):
        assert tuple(map(str, paths)) == ("/sentinel-one", "/sentinel-two")
        assert timeout_s == 0.5
        with sqlite3.connect(engine.url.database, timeout=0) as other:
            other.execute("BEGIN IMMEDIATE")
            if fault == "revalidate" and not probes:
                other.execute("UPDATE bundle SET status='held' WHERE id=?", (bundle_id,))
            if fault == "claim-revalidate" and len(probes) == 1:
                other.execute(
                    "UPDATE bundle SET claim_job_attempt=claim_job_attempt+1 WHERE id=?",
                    (bundle_id,),
                )
        probes.append(True)
        return not (fault == "preclaim" or (fault == "second-probe" and len(probes) == 2))

    def claim(session, bundle):
        claims.append(bundle.id)
        return actual_claim(session, bundle)

    def managed(cmd, **kwargs):
        commands.append(cmd)
        if len(commands) == 1:
            if fault == "oserror":
                raise OSError(errno.EIO, "share read")
            if fault in {"cause", "context"}:
                try:
                    raise OSError(errno.EIO, "share read")
                except OSError as exc:
                    if fault == "cause":
                        raise RuntimeError("source map line 2: wrapped") from exc
                    raise RuntimeError("source map line 2: wrapped")  # noqa: B904 -- test implicit context
            return subprocess.CompletedProcess(cmd, 1, stdout="", stderr=stderr)
        report = _fake_rem_object_build(
            {
                "map_path": Path(cmd[cmd.index("--map") + 1]),
                "object_id": cmd[cmd.index("--object-id") + 1],
                "caller_object_id": cmd[cmd.index("--caller-object-id") + 1],
                "map_sha256": cmd[cmd.index("--map-sha256") + 1],
                "output_path": Path(cmd[cmd.index("--out") + 1]),
                "manifest_path": Path(cmd[cmd.index("--manifest-out") + 1]),
            }
        )
        return subprocess.CompletedProcess(
            cmd, 0, stdout=json.dumps(report.stdout_report), stderr=""
        )

    def capture(**kwargs):
        try:
            return actual_build(**kwargs)
        except Exception as exc:
            errors.append(exc)
            raise

    monkeypatch.setenv("SUTRA_SHARE_SENTINELS", '["/sentinel-one", "/sentinel-two"]')
    monkeypatch.setenv("SUTRA_SHARE_PROBE_TIMEOUT_SECONDS", "0.5")
    monkeypatch.setattr(fanout, "probe_share", probe, raising=False)
    monkeypatch.setattr(fanout, "claim_bundle_for_flush", claim)
    monkeypatch.setattr(wrapper, "run_managed", managed)
    monkeypatch.setattr(fanout, "run_rem_archive_build", capture)
    monkeypatch.setattr("sutradhara.backend.factory.backend_from_row", lambda row: backend)
    monkeypatch.setattr(
        "sutradhara.jobs.handlers.bundle_sweep.make_archive_builder",
        lambda **kw: RemArchiveBuilder(),
    )
    with session_scope(engine) as session:
        job_id = submit(session, "bundle-sweep").id
    result = JobWorker(engine, config=WorkerConfig(executor_workers=1)).drain()[0].result
    if fault in {"preclaim", "revalidate"}:
        assert claims == []
    with session_scope(engine) as session:
        assert [(row.id, row.bundle_id) for row in session.scalars(select(BundleMember))] == before
        assert verdicts(session) == before_verdicts
        current = session.get(Bundle, bundle_id)
        assert current.archive_id == f"archive-{bundle_id}"
        if fault not in {"revalidate", "claim-revalidate"}:
            assert current.status == "open"
            assert (current.claimed_by, current.claim_job_id, current.claim_job_attempt) == (
                None,
                None,
                None,
            )
        elif fault == "revalidate":
            assert current.status == "held"
        if fault == "claim-revalidate":
            row = session.get(Bundle, bundle_id)
            assert row.claim_job_attempt == 2
            assert row.claim_job_id == job_id
            assert row.status == "flushing"
        assert list(session.scalars(select(Copy))) == []
        assert all(row.review_summary is None for row in session.scalars(select(Bundle)))
        attempt = session.scalar(select(JobAttempt).where(JobAttempt.job_id == job_id))
        observation = attempt.detail["observations"][-1]
        assert observation["failed"] == [bundle_id]
        assert observation["flushed"] == []
    assert backend._counter == 0
    assert result.ok, result.detail
    if fault == "long-stderr":
        assert type(errors[0]) is RuntimeError
        assert str(errors[0]) == (
            f"rem archive build failed (exit 1): command={shlex.join(commands[0])!r} "
            f"stdout={''!r} stderr={stderr.strip()[:500]!r}"
        )
        assert isinstance(errors[0].__cause__, ShareTransientError)
        assert str(errors[0].__cause__) == stderr
    if fault not in {"preclaim", "revalidate"}:
        assert len(probes) == 2
    if fault in {"revalidate", "claim-revalidate"}:
        return
    # Retry the same rows through a new submitted pass, now with healthy media.
    monkeypatch.setattr(fanout, "probe_share", lambda *a, **kw: True, raising=False)
    if not commands:
        commands.append([])
    with session_scope(engine) as session:
        retry_id = submit(session, "bundle-sweep").id
    retried = JobWorker(engine, config=WorkerConfig(executor_workers=1)).drain()[0].result
    assert retried.ok, retried.detail
    with session_scope(engine) as session:
        attempt = session.scalar(select(JobAttempt).where(JobAttempt.job_id == retry_id))
        assert attempt.detail["observations"][-1]["flushed"] == [bundle_id]
    assert backend._counter == 1


def _c2_lineage_run(tmp_path, monkeypatch, request, *, source, deliveries, repair_lineage=None):
    """Drive occurrence lineage through CLI enqueue, worker flush, and worker repair."""
    import datetime as dt

    from click.testing import CliRunner

    from sutradhara.catalog.types import CopyHealth
    from sutradhara.cli.main import cli
    from sutradhara.jobs.config import WorkerConfig
    from sutradhara.jobs.engine import submit
    from sutradhara.jobs.models import Job
    from sutradhara.jobs.worker import JobWorker
    from sutradhara_receive import bag_info_metadata, write_bagit_files

    engine = make_engine(f"sqlite:///{tmp_path / 'lineage.db'}")
    create_all(engine)
    request.addfinalizer(engine.dispose)
    payload = b"identical originals"
    digest = _digest(payload)
    originals = {}
    with session_scope(engine) as session:
        _install_class(session, "lineage", pools=(("p1", "rem-object-v1"), ("p2", "rem-object-v1")))
        session.add(LogicalAsset(content_sha256=digest, size_bytes=len(payload)))
        for index in range(deliveries):
            identifier = f"delivery-{index}"
            root = tmp_path / identifier
            data = root / "data"
            data.mkdir(parents=True)
            path = data / "shared.bin"
            path.write_bytes(payload)
            manifest = root / "manifest-sha256.txt"
            # Real tag files: the enqueue archives them beside the original.
            write_bagit_files(
                root,
                entries={"shared.bin": digest.hex()},
                metadata=bag_info_metadata(
                    intake_id=identifier,
                    source_kind="card",
                    operator="C2",
                    source_ref=None,
                    artifactclass="lineage",
                    label=identifier,
                    started_at=dt.datetime(2026, 11, 24, tzinfo=dt.UTC),
                    file_count=1,
                    total_bytes=len(payload),
                    skipped_count=0,
                ),
            )
            session.add(
                Intake(
                    intake_id=identifier,
                    operator="C2",
                    source_kind=IntakeSourceKind.CARD,
                    artifactclass="lineage",
                    status=IntakeStatus.REGISTERED,
                    manifest_path=str(manifest),
                    manifest_digest=hashlib.sha256(manifest.read_bytes()).hexdigest(),
                    handover_team_root="/team",
                )
            )
            session.flush()
            item = IngestItem(
                intake_id=identifier,
                artifactclass="lineage",
                logical_asset_hash=digest,
                as_received_path="shared.bin",
                virtual_path="shared.bin",
                size_bytes=len(payload),
                item_metadata={
                    "source_path": str(path),
                    "payload_root": str(data),
                    "stored_member_path": "shared.bin",
                },
            )
            session.add(item)
            session.flush()
            originals[str(path)] = item.id
    monkeypatch.setattr("sutradhara.cli.archive.make_engine", lambda: engine)
    monkeypatch.setattr(
        "sutradhara.archive_enqueue.run_rem_archive_scan",
        lambda **kw: {"clusters": [], "exclusions": []},
    )
    for index in range(deliveries):
        result = CliRunner().invoke(
            cli, ["archive", "bundle", "enqueue-intake", f"delivery-{index}"]
        )
        assert result.exit_code == 0, result.output or repr(result.exception)
    with session_scope(engine) as session:
        bundle = session.scalars(select(Bundle)).one()
        bundle_id = bundle.id
        bundle.opened_at = dt.datetime.now(dt.UTC) - dt.timedelta(days=2)
        # The originals' lineage; each delivery's tag members (no /data/ in the name) carry none.
        expected = {
            row.member_path: str(originals[row.source_path])
            for row in bundle.members
            if "/data/" in row.member_path
        }
        assert list(session.scalars(select(SubmissionMember))) == []

    class BackendWithRefusal(_WriteBackend):
        def write_object_to_pool(self, path, pool, **kwargs):
            if pool in refused:
                raise OSError("pool unavailable for initial seal")
            return super().write_object_to_pool(path, pool, **kwargs)

    refused = {"p1", "p2"} if source == "staging" else {"p2"} if source == "copy" else set()
    backend = BackendWithRefusal()
    maps = []

    def build(**kwargs):
        text = Path(kwargs["map_path"]).read_text()
        maps.append(text)
        return _fake_rem_object_build(kwargs)

    monkeypatch.setattr("sutradhara.archive_fanout.run_rem_archive_build", build)
    monkeypatch.setattr("sutradhara.backend.factory.backend_from_row", lambda row: backend)
    monkeypatch.setattr(
        "sutradhara.jobs.handlers.bundle_sweep.make_archive_builder",
        lambda **kw: RemArchiveBuilder(),
    )
    monkeypatch.setattr(
        "sutradhara.jobs.handlers.bundle_repair.make_archive_builder",
        lambda **kw: RemArchiveBuilder(),
    )
    keys = make_test_key_registry(tmp_path / "keys")
    monkeypatch.setattr("sutradhara.jobs.handlers.bundle_repair.make_key_registry", lambda: keys)
    with session_scope(engine) as session:
        submit(session, "bundle-sweep")
    outcomes = JobWorker(engine, config=WorkerConfig(executor_workers=1)).drain()
    assert outcomes[0].result.ok, outcomes[0].result.detail
    with session_scope(engine) as session:
        assert session.get(Bundle, bundle_id).status == "sealed"
        copies = list(session.scalars(select(Copy)))
        assert len(copies) == (0 if source == "staging" else 1 if source == "copy" else 2)
        assert all(copy.health == CopyHealth.OK for copy in copies)
    if source != "flush":
        if source == "copy":
            for path in originals:
                Path(path).unlink()
        refused.clear()
        maps.clear()
        if repair_lineage in {"conflict", "fallback"}:
            from sutradhara.archive_bundle import submission_link_metadata

            with session_scope(engine) as session:
                row = session.scalars(
                    select(BundleMember).where(
                        BundleMember.bundle_id == bundle_id,
                        BundleMember.member_path
                        == obligated_member_name("delivery-0", "shared.bin"),
                    )
                ).one()
                linked_id = _add_submission_lineage(
                    session,
                    artifactclass="lineage",
                    archive_path=row.member_path,
                    source_path=row.source_path,
                    data=payload,
                )
                linked = session.scalars(select(SubmissionMember)).one()
                if repair_lineage == "fallback":
                    linked.archive_path = "different-linked-archive-name.bin"
                links = submission_link_metadata(linked.submission_id, linked.id)
                row.source_metadata = (
                    {**row.source_metadata, **links} if repair_lineage == "conflict" else links
                )
                if repair_lineage == "fallback":
                    expected[row.member_path] = str(linked_id)
        if repair_lineage == "staging-escape":
            outside = tmp_path / "outside-repair.bin"
            outside.write_bytes(payload)
            with session_scope(engine) as session:
                row = session.scalars(
                    select(BundleMember).where(
                        BundleMember.bundle_id == bundle_id,
                        BundleMember.member_path
                        == obligated_member_name("delivery-0", "shared.bin"),
                    )
                ).one()
                row.source_path = str(outside)
        writes_before_repair = backend._counter
        with session_scope(engine) as session:
            job_id = submit(session, "bundle-repair", {"bundle_id": bundle_id}).id
        result = JobWorker(engine, config=WorkerConfig(executor_workers=1)).drain()[0].result
        if repair_lineage == "staging-escape":
            assert backend._counter == writes_before_repair
            assert not result.ok
            assert "escapes its recorded payload root" in result.detail
            assert maps == []
            with session_scope(engine) as session:
                assert list(session.scalars(select(Copy))) == []
            return engine, bundle_id
        if repair_lineage == "conflict":
            assert backend._counter == writes_before_repair
            assert not result.ok
            assert "conflicting explicit lineage" in result.detail
            assert maps == []
            with session_scope(engine) as session:
                assert len(list(session.scalars(select(Copy)))) == 1
            return engine, bundle_id
        assert result.ok, result.detail
        with session_scope(engine) as session:
            state = session.get(Job, job_id).step_state["bundle_repair"]
            assert state["source"] == source
            assert (state["source_copy_id"] is None) == (source == "staging")
    assert maps
    for text in maps:
        lines = [line.split("\t") for line in text.rstrip("\n").split("\n")[1:]]
        assert all(len(row) == 5 for row in lines)
        # The originals' rows; the tag rows are named without /data/.
        rows = [row for row in lines if "/data/" in row[0]]
        # BASE's single occurrence reaches this assertion with a blank fifth column.
        assert {row[0]: row[4] for row in rows} == expected
        assert text.splitlines()[0] == MAP_HEADER
        assert all(len(row) == 5 for row in rows)
        assert {row[2] for row in rows} == {digest.hex()}
        assert {row[3] for row in rows} == {str(len(payload))}
        assert all(Path(row[1]).is_absolute() for row in rows)
    assert len(expected) == deliveries
    assert set(expected) == {
        obligated_member_name(f"delivery-{index}", "shared.bin") for index in range(deliveries)
    }
    return engine, bundle_id


@pytest.mark.parametrize("deliveries", [1, 2])
def test_c2_flush_lineage_map(tmp_path, monkeypatch, request, deliveries):
    from sutradhara.archive_bundle import submission_link_metadata
    from sutradhara.archive_fanout import ArchiveFanoutError, _member_inputs_for_flush

    engine, bundle_id = _c2_lineage_run(
        tmp_path, monkeypatch, request, source="flush", deliveries=deliveries
    )
    with session_scope(engine) as session:
        row = session.scalars(
            select(BundleMember).where(BundleMember.bundle_id == bundle_id)
        ).first()
        original = dict(row.source_metadata)
        for invalid in (True, False, "1", None):
            row.source_metadata = {**original, "ingest_item_id": invalid}
            assert _member_inputs_for_flush(session, [row])[0].ingest_item_id is None
        linked_id = _add_submission_lineage(
            session,
            artifactclass="lineage",
            archive_path=row.member_path,
            source_path=row.source_path,
            data=b"identical originals",
        )
        linked = session.scalars(select(SubmissionMember)).one()
        row.source_metadata = {
            **original,
            **submission_link_metadata(linked.submission_id, linked.id),
        }
        with pytest.raises(ArchiveFanoutError, match="conflicting explicit lineage"):
            _member_inputs_for_flush(session, [row])
        row.source_metadata = submission_link_metadata(linked.submission_id, linked.id)
        assert _member_inputs_for_flush(session, [row])[0].ingest_item_id == linked_id


def _digest(data: bytes) -> bytes:
    return hashlib.sha256(data).digest()


class _WriteBackend:
    """Minimal writable backend: keeps objects in memory, serves ranged reads."""

    reissue_after_absent = True
    holds_names = False

    def lookup_pool_object(self, pool, object_name, *, candidate_digests):
        return None

    def __init__(self, name: str = "rem") -> None:
        self._name = name
        self._objects: dict[str, bytes] = {}
        self._counter = 0

    @property
    def name(self) -> str:
        return self._name

    @property
    def stream_kind(self) -> StreamKind:
        return StreamKind.native_stream

    def write_object_to_pool(
        self,
        source: Path | str,
        pool: str,
        *,
        caller_object_id: str | None = None,
        content_sha256: bytes | None = None,
    ) -> CopyRecord:
        data = Path(source).read_bytes()
        digest = content_hash(hashlib.sha256(data).digest())
        self._counter += 1
        object_id = f"{self._name}-{self._counter}"
        self._objects[object_id] = data
        return CopyRecord(
            logical_id=digest,
            native_locator={
                "pool_id": pool,
                "object_id": object_id,
                "content_sha256": digest.hex(),
                "tape_uuid": f"{self._counter:032x}",
                "tape_file_number": self._counter,
            },
            integrity_hash=digest,
            size_bytes=len(data),
        )

    def enumerate(self) -> Iterator[CopyRecord]:
        return iter(())

    def read_range(self, locator: BackendLocator, byte_range: ByteRange) -> bytes:
        data = self._objects[str(locator["object_id"])]
        if byte_range.is_whole_object:
            return data
        return data[byte_range.start : byte_range.end]

    @contextmanager
    def open_range_chunks(
        self,
        locator: BackendLocator,
        byte_range: ByteRange,
        *,
        chunk_bytes: int,
    ) -> Iterator[Iterator[bytes]]:
        data = self._objects[str(locator["object_id"])]
        end = len(data) if byte_range.is_whole_object else byte_range.end

        def chunks() -> Iterator[bytes]:
            for cursor in range(byte_range.start, end, chunk_bytes):
                yield data[cursor : min(cursor + chunk_bytes, end)]

        yield chunks()

    def verify(
        self, locator: BackendLocator, *, observe: VerifyObserver | None = None
    ) -> VerifyResult:
        data = self.read_range(locator, ByteRange(0, 0))
        if observe is not None:
            observe(0, data)
        actual = content_hash(hashlib.sha256(data).digest())
        expected = content_hash(bytes.fromhex(str(locator["content_sha256"])))
        return VerifyResult(ok=actual == expected, measured=True, actual_hash=actual)


def _install_class(
    session: Any,
    artifactclass: str,
    *,
    pools: tuple[tuple[str, str], ...],
    target_gb: float = 0.000001,
) -> None:
    """Register backends/pools once, then apply one class policy over them."""
    for pool_id, representation in pools:
        if session.get(Pool, pool_id) is not None:
            continue
        kind = (
            BackendKind.D2_TAPE
            if representation == Representation.D2TAR_RAW.value
            else BackendKind.REM_TAPE
        )
        backend = session.scalars(select(Backend).where(Backend.name == pool_id)).first()
        if backend is None:
            backend = Backend(name=pool_id, kind=kind, tier=BackendTier.SELF_DESCRIBING)
            session.add(backend)
            session.flush()
        session.add(Pool(id=pool_id, backend_id=backend.id, representation=representation))
    session.flush()
    apply_artifactclass_policy(
        session,
        artifactclass,
        ArtifactClassPolicy(
            ruleset=f"rem-object.{artifactclass}.v1",
            placements=tuple(
                PlacementPolicy(pool_id, role="primary" if index == 0 else "shelf")
                for index, (pool_id, _) in enumerate(pools)
            ),
            bundling=BundlingPolicy(target_gb=target_gb, max_age_seconds=60),
            restore_preference=tuple(pool_id for pool_id, _ in pools),
            expect="messy",
            durability=DurabilityPolicy(min_copies=1, min_impl_families=1),
        ),
    )


def _backends_for(session: Any, backend: _WriteBackend) -> dict[int, _WriteBackend]:
    return {row.id: backend for row in session.scalars(select(Backend))}


def _enqueue(
    session: Any,
    *,
    artifactclass: str,
    source: Path,
    member_path: str,
) -> Bundle:
    data = source.read_bytes()
    asset_hash = _digest(data)
    if session.get(LogicalAsset, asset_hash) is None:
        session.add(LogicalAsset(content_sha256=asset_hash, size_bytes=len(data)))
        session.flush()
    policy = get_artifactclass_policy(session, artifactclass)
    bundle, _, _ = enqueue_artifact(
        session,
        artifactclass=artifactclass,
        policy=policy,
        logical_asset_hash=asset_hash,
        source_path=source,
        member_path=member_path,
    )
    return bundle


# --- map render ------------------------------------------------------------


def test_flush_map_render_is_sorted_tabbed_and_leaves_absent_lineage_empty(
    engine: Engine,
    tmp_path: Path,
) -> None:
    """Golden map for a mixed-class bundle. Guards four separable defects:
    rows emitted in catalog/insertion order instead of sorted by archive path;
    a separator other than a single tab; a catalog-tagged member name being
    re-derived instead of copied verbatim; and a member with no submission
    lineage rendering the literal string "None" (the pre-change
    ``render_source_map`` did exactly that) instead of an empty column."""
    sources = {}
    for name, data in (
        ("photo.tif", b"photo bytes"),
        ("photo~1.tif", b"tagged photo bytes"),
        ("take.wav", b"audio bytes"),
    ):
        path = tmp_path / name
        path.write_bytes(data)
        sources[name] = path

    with session_scope(engine) as s:
        s.add(
            Bundle(
                id="bundle-map",
                **bundle_kwargs(seed="mixed"),
                status="open",
            )
        )
        # Deliberately inserted OUT of archive-path order: the renderer sorts.
        rows = [
            ("photos", "shoot/photo~1.tif", sources["photo~1.tif"]),
            ("audio", "audio/take.wav", sources["take.wav"]),
            ("photos", "shoot/photo.tif", sources["photo.tif"]),
        ]
        for artifactclass, member_path, source in rows:
            data = source.read_bytes()
            s.add(LogicalAsset(content_sha256=_digest(data), size_bytes=len(data)))
            s.flush()
            s.add(
                BundleMember(
                    bundle_id="bundle-map",
                    logical_asset_hash=_digest(data),
                    artifactclass=artifactclass,
                    member_path=member_path,
                    source_path=str(source),
                    size_bytes=len(data),
                    file_sha256=_digest(data),
                )
            )
        s.flush()

        # One member carries submission lineage; the other two do not.
        ingest_item_id = _add_submission_lineage(
            s,
            artifactclass="audio",
            archive_path="audio/take.wav",
            source_path=str(sources["take.wav"]),
            data=sources["take.wav"].read_bytes(),
        )

        bundle = s.get(Bundle, "bundle-map")
        assert bundle is not None
        members = [_member_input(row) for row in _member_rows_for_flush(s, bundle)]
        rendered = _render_flush_map(s, members)

    audio = sources["take.wav"].read_bytes()
    photo = sources["photo.tif"].read_bytes()
    tagged = sources["photo~1.tif"].read_bytes()
    assert rendered == (
        MAP_HEADER
        + "\n"
        + "\t".join(
            (
                "audio/take.wav",
                str(sources["take.wav"]),
                _digest(audio).hex(),
                str(len(audio)),
                str(ingest_item_id),
            )
        )
        + "\n"
        + "\t".join(
            (
                "shoot/photo.tif",
                str(sources["photo.tif"]),
                _digest(photo).hex(),
                str(len(photo)),
                "",
            )
        )
        + "\n"
        + "\t".join(
            (
                "shoot/photo~1.tif",
                str(sources["photo~1.tif"]),
                _digest(tagged).hex(),
                str(len(tagged)),
                "",
            )
        )
        + "\n"
    )
    assert "None" not in rendered
    assert rendered.endswith("\n")
    assert "\r" not in rendered


def _add_submission_lineage(
    session: Any,
    *,
    artifactclass: str,
    archive_path: str,
    source_path: str,
    data: bytes,
) -> int:
    """Create the intake→arrangement→submission chain for one member row."""
    session.add(
        Intake(
            intake_id="intake-lineage",
            operator="op",
            source_kind=IntakeSourceKind.CARD,
            artifactclass=artifactclass,
            status=IntakeStatus.REGISTERED,
        )
    )
    session.flush()
    item = IngestItem(
        intake_id="intake-lineage",
        logical_asset_hash=_digest(data),
        as_received_path=archive_path,
        virtual_path=archive_path,
        size_bytes=len(data),
        artifactclass=artifactclass,
    )
    session.add(item)
    arrangement = Arrangement(
        label="lineage",
        intake_id="intake-lineage",
        artifactclass=artifactclass,
        status="submitted",
    )
    session.add(arrangement)
    session.flush()
    session.add(
        Submission(
            id="submission-lineage",
            arrangement_id=arrangement.id,
            artifactclass=artifactclass,
            source_map_path="/tmp/lineage-source-map.tsv",
            manifest_digest="0" * 64,
            member_count=1,
            submitted_by="op",
        )
    )
    session.flush()
    session.add(
        SubmissionMember(
            submission_id="submission-lineage",
            ingest_item_id=item.id,
            archive_path=archive_path,
            source_path=source_path,
            sha256=_digest(data),
            size_bytes=len(data),
            ord=0,
        )
    )
    session.flush()
    return item.id


def test_flush_map_sha256_is_the_staged_digest_not_the_logical_hash(
    engine: Engine,
    tmp_path: Path,
) -> None:
    """A transformed member's staged bytes differ from its logical asset. The
    map's digest column IS the pre-write content check rem's writer verifies
    against the streamed payload, so it must carry ``file_sha256`` (the staged
    digest). Emitting ``logical_asset_hash`` here would make every transformed
    member fail the build — or, worse on a lenient writer, ship unchecked."""
    original = b"original camera bytes"
    staged_bytes = b"transcoded bytes"
    staged = tmp_path / "clip.staged.mov"
    staged.write_bytes(staged_bytes)

    with session_scope(engine) as s:
        s.add(Bundle(id="bundle-xform", **bundle_kwargs(seed="video"), status="open"))
        s.add(LogicalAsset(content_sha256=_digest(original), size_bytes=len(original)))
        s.flush()
        s.add(
            BundleMember(
                bundle_id="bundle-xform",
                logical_asset_hash=_digest(original),
                artifactclass="video",
                member_path="clip.mov",
                source_path=str(staged),
                size_bytes=len(staged_bytes),
                file_sha256=_digest(staged_bytes),
            )
        )
        s.flush()
        bundle = s.get(Bundle, "bundle-xform")
        assert bundle is not None
        members = [_member_input(row) for row in _member_rows_for_flush(s, bundle)]
        rendered = _render_flush_map(s, members)

    [_, row] = rendered.strip("\n").split("\n")
    columns = row.split("\t")
    assert columns[2] == _digest(staged_bytes).hex()
    assert columns[2] != _digest(original).hex()
    assert columns[3] == str(len(staged_bytes))


def test_non_utf8_source_path_is_quarantined_and_the_rest_of_the_bundle_builds(
    engine: Engine,
    tmp_path: Path,
) -> None:
    """A member whose source path is not valid UTF-8 carries its raw bytes in
    ``source_metadata['source_path_bytes_hex']`` (written by
    ``archive_bundle`` whenever the path is not encodable, and by
    ``archive_submission`` for every submission member), and
    ``_member_source_path`` surrogate-decodes them back.

    rem parses the map with ``std::str::from_utf8`` over the WHOLE file
    (``remanence-cli/src/archive_map.rs``), so one such row rejects every row,
    and that rejection names neither a map line nor an archive path —
    ``_identify_member_failure`` returns None and the failure propagates,
    letting one odd filename kill a whole multi-class bundle. Guards exactly
    that: the unmappable member must be quarantined by the ordinary hold
    split, the map rem actually receives must be strict UTF-8 and must not
    mention it, and its co-residents must reach media."""
    raw_name = b"caf\xe9.mov"  # latin-1 bytes, not valid UTF-8
    odd = tmp_path / os.fsdecode(raw_name)
    odd_data = b"movie bytes"
    odd.write_bytes(odd_data)

    bundle_id, backend = _two_member_bundle(engine, tmp_path)
    with session_scope(engine) as s:
        s.add(LogicalAsset(content_sha256=_digest(odd_data), size_bytes=len(odd_data)))
        s.flush()
        s.add(
            BundleMember(
                bundle_id=bundle_id,
                logical_asset_hash=_digest(odd_data),
                artifactclass="o-archive",
                member_path="cafe.mov",
                source_path=None,
                source_metadata={"source_path_bytes_hex": os.fsencode(odd).hex()},
                size_bytes=len(odd_data),
                file_sha256=_digest(odd_data),
            )
        )
        accumulator = s.get(Bundle, bundle_id)
        assert accumulator is not None
        accumulator.member_count += 1
        accumulator.total_bytes += len(odd_data)
        s.flush()

    builder = _FailingBuilder([])
    with session_scope(engine) as s:
        result = flush_bundle(
            s,
            bundle_id=bundle_id,
            backends=_backends_for(s, backend),
            builder=builder,
        )
        assert len(result.copy_ids) == 1

    # Attempt 1 never reached the builder (the render refused first); the
    # retry's map carries the two clean members and is plain UTF-8.
    assert len(builder.maps) == 1
    assert _map_archive_paths(builder.maps[0]) == ["a.bin", "nested/b.bin"]
    assert "cafe.mov" not in builder.maps[0]
    builder.maps[0].encode("utf-8")  # strict: no surrogates survived

    with session_scope(engine) as s:
        sealed = s.get(Bundle, bundle_id)
        assert sealed is not None
        assert sealed.status == "sealed"
        assert [row.member_path for row in _member_rows_for_flush(s, sealed)] == [
            "a.bin",
            "nested/b.bin",
        ]
        [quarantine] = list(s.scalars(select(Bundle).where(Bundle.status == "held")))
        assert [row.member_path for row in _member_rows_for_flush(s, quarantine)] == ["cafe.mov"]
        reason = quarantine.review_summary["quarantined_members"][0]["reason"]
        assert "not UTF-8" in reason


def test_repair_path_names_the_unmappable_member_instead_of_failing_opaquely(
    engine: Engine,
    tmp_path: Path,
) -> None:
    """The bundle-repair rebuild renders its own map and has no quarantine loop
    to fall back on (finding 7 leaves its work dirs to a later prompt). It must
    still refuse by NAME rather than hand rem a map that cannot load and let
    the operator read ``source map ... is not UTF-8`` with nothing to act on."""
    odd = tmp_path / os.fsdecode(b"caf\xe9.mov")
    data = b"movie bytes"
    odd.write_bytes(data)

    with session_scope(engine) as s:
        s.add(Bundle(id="bundle-raw", **bundle_kwargs(seed="raw"), status="open"))
        s.add(LogicalAsset(content_sha256=_digest(data), size_bytes=len(data)))
        s.flush()
        s.add(
            BundleMember(
                bundle_id="bundle-raw",
                logical_asset_hash=_digest(data),
                artifactclass="video",
                member_path="cafe.mov",
                source_path=None,
                source_metadata={"source_path_bytes_hex": os.fsencode(odd).hex()},
                size_bytes=len(data),
                file_sha256=_digest(data),
            )
        )
        s.flush()
        bundle = s.get(Bundle, "bundle-raw")
        assert bundle is not None
        members = [_member_input(row) for row in _member_rows_for_flush(s, bundle)]
        with pytest.raises(ArchiveFanoutError, match="not UTF-8 encodable"):
            _render_flush_map(s, members)


# --- the map-only rem route ------------------------------------------------


def _fake_rem_object_build(
    kwargs: dict[str, Any],
) -> RemArchiveBuildResult:
    """Materialise a REM-OBJECT-plain-shaped object from the map the caller handed in.

    Member bytes land at ``first_chunk_lba * REM_OBJECT_CHUNK_SIZE`` so the flush's
    own ranged-read verification passes without a rem subprocess.
    """
    map_rows = [
        line.split("\t")
        for line in Path(kwargs["map_path"]).read_text(encoding="utf-8").strip("\n").split("\n")[1:]
    ]
    payload = bytearray()
    files: list[dict[str, Any]] = []
    for index, (archive_path, source_path, sha256, size, _ingest) in enumerate(map_rows):
        first_lba = index + 1
        start = first_lba * REM_OBJECT_CHUNK_SIZE
        data = Path(source_path).read_bytes()
        if len(payload) < start + len(data):
            payload.extend(b"\0" * (start + len(data) - len(payload)))
        payload[start : start + len(data)] = data
        files.append(
            {
                "path": archive_path,
                "size_bytes": int(size),
                "sha256": sha256,
                "first_chunk_lba": first_lba,
            }
        )
    output_path = Path(kwargs["output_path"])
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_bytes(bytes(payload))
    manifest_path = kwargs.get("manifest_path")
    if manifest_path is not None:
        Path(manifest_path).parent.mkdir(parents=True, exist_ok=True)
        Path(manifest_path).write_text(json.dumps({"files": files}), encoding="utf-8")
    return RemArchiveBuildResult(
        artifact_path=output_path,
        stored_digest=hashlib.sha256(bytes(payload)).digest(),
        stdout_report={
            "files": files,
            "chunk_size": REM_OBJECT_CHUNK_SIZE,
            "stored_digest": hashlib.sha256(bytes(payload)).hexdigest(),
            "stored_size_bytes": len(payload),
            "representation": "plaintext",
            "encryption": "none",
            "object_id": kwargs.get("object_id"),
            "caller_object_id": kwargs.get("caller_object_id"),
            "out": str(output_path),
            "map_sha256": kwargs.get("map_sha256"),
        },
        manifest_path=None if manifest_path is None else Path(manifest_path),
    )


def test_group_flush_builds_by_map_through_rem_builder(
    engine: Engine,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The ships-green hazard, pinned. LocalArchiveBuilder ignores map_path, so
    this test drives ``RemArchiveBuilder`` itself and mocks only the process
    boundary. It guards: a group flush falling back to the ``--inputs`` route
    (where rem derives member names from the filesystem and hard-errors on
    duplicate basenames); a ruleset leaking into a map build (``--map``
    conflicts with ``--rules``); a source_root other than ``/``; and the map
    digest handed to rem drifting from the map actually written."""
    calls: list[dict[str, Any]] = []

    def fake_build(**kwargs: Any) -> RemArchiveBuildResult:
        # The map lives in the flush's TemporaryDirectory; snapshot it here,
        # while it still exists.
        recorded = dict(kwargs)
        recorded["map_bytes"] = Path(kwargs["map_path"]).read_bytes()
        calls.append(recorded)
        return _fake_rem_object_build(kwargs)

    monkeypatch.setattr("sutradhara.archive_fanout.run_rem_archive_build", fake_build)

    a = tmp_path / "a.bin"
    a.write_bytes(b"alpha body")
    b = tmp_path / "b.bin"
    b.write_bytes(b"beta body")

    backend = _WriteBackend()
    with session_scope(engine) as s:
        # Two pools, one REM-OBJECT and one legacy D2TAR_RAW: the REM-OBJECT leg goes by map,
        # the D2 leg stays map-blind (_build_d2_tar), per design §4.
        _install_class(
            s,
            "o-archive",
            pools=(
                ("o-copy-1-pool", Representation.REM_OBJECT_V1.value),
                ("d2-shelf-pool", Representation.D2TAR_RAW.value),
            ),
        )
        bundle = _enqueue(s, artifactclass="o-archive", source=a, member_path="a.bin")
        _enqueue(s, artifactclass="o-archive", source=b, member_path="nested/b.bin")
        bundle_id = bundle.id

    with session_scope(engine) as s:
        result = flush_bundle(
            s,
            bundle_id=bundle_id,
            backends=_backends_for(s, backend),
            builder=RemArchiveBuilder(),
        )
        assert len(result.copy_ids) == 2
        flushed = s.get(Bundle, bundle_id)
        assert flushed is not None
        assert flushed.status == "sealed"
        map_digest = flushed.scan_summary["map_sha256"]

    # Exactly one rem build: the REM-OBJECT leg. The D2TAR_RAW leg never reaches rem.
    assert len(calls) == 1
    [call] = calls
    assert call["inputs"] is None
    assert call["ruleset"] is None
    assert call["map_path"] is not None
    assert call["source_root"] == Path("/")
    map_bytes = call["map_bytes"]
    assert call["map_sha256"] == hashlib.sha256(map_bytes).hexdigest()
    assert call["map_sha256"] == map_digest
    lines = map_bytes.decode("utf-8").strip("\n").split("\n")
    assert lines[0] == MAP_HEADER
    assert [line.split("\t")[0] for line in lines[1:]] == ["a.bin", "nested/b.bin"]


def test_map_route_argv_carries_map_source_root_slash_and_no_inputs_or_rules(
    engine: Engine,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The same route asserted at the true process boundary: the literal argv
    that would reach the rem binary. Guards an ``--inputs`` or ``--rules`` flag
    surviving on the map route (rem rejects the combination), a missing
    ``--source-root`` (``--map`` requires one), and a source root other
    than ``/``."""
    captured: list[list[str]] = []
    map_texts: list[str] = []

    rem_bin = tmp_path / "rem-stub"
    rem_bin.write_text("#!/bin/sh\nexit 0\n")
    rem_bin.chmod(rem_bin.stat().st_mode | stat.S_IXUSR)

    def fake_run(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        captured.append(cmd)
        # Snapshot the map before the flush's TemporaryDirectory disappears.
        map_texts.append(Path(cmd[cmd.index("--map") + 1]).read_text(encoding="utf-8"))
        out = Path(cmd[cmd.index("--out") + 1])
        manifest_out = Path(cmd[cmd.index("--manifest-out") + 1])
        result = _fake_rem_object_build(
            {
                "map_path": Path(cmd[cmd.index("--map") + 1]),
                "object_id": cmd[cmd.index("--object-id") + 1],
                "caller_object_id": cmd[cmd.index("--caller-object-id") + 1],
                "map_sha256": cmd[cmd.index("--map-sha256") + 1],
                "output_path": out,
                "manifest_path": manifest_out,
            }
        )
        return subprocess.CompletedProcess(
            cmd,
            0,
            stdout=json.dumps(result.stdout_report) + "\n",
            stderr="",
        )

    monkeypatch.setattr("sutradhara.rem_archive_cli.run_managed", fake_run)

    source = tmp_path / "only.bin"
    source.write_bytes(b"only body")
    backend = _WriteBackend()
    with session_scope(engine) as s:
        _install_class(
            s,
            "o-archive",
            pools=(("o-copy-1-pool", Representation.REM_OBJECT_V1.value),),
        )
        bundle_id = _enqueue(s, artifactclass="o-archive", source=source, member_path="only.bin").id

    with session_scope(engine) as s:
        flush_bundle(
            s,
            bundle_id=bundle_id,
            backends=_backends_for(s, backend),
            builder=RemArchiveBuilder(rem_bin=rem_bin),
        )

    [cmd] = captured
    [map_text] = map_texts
    assert cmd[:3] == [str(rem_bin), "archive", "build"]
    assert "--map" in cmd
    assert map_text.split("\n")[0] == MAP_HEADER
    assert "--source-root" in cmd
    assert cmd[cmd.index("--source-root") + 1] == "/"
    assert "--map-sha256" in cmd
    assert cmd[cmd.index("--map-sha256") + 1] == (
        hashlib.sha256(map_text.encode("utf-8")).hexdigest()
    )
    assert "--inputs" not in cmd
    assert "--rules" not in cmd
    assert "--scan-only" not in cmd


def test_rem_builder_refuses_the_retired_inputs_route(tmp_path: Path) -> None:
    """The segment-counting root derivation (``_rem_input_paths``) and its
    sibling-widening hazard are retired for group builds. A caller that still
    hands RemArchiveBuilder no map must fail loudly, not silently walk roots."""
    builder = RemArchiveBuilder()
    with pytest.raises(ArchiveFanoutError, match="map only"):
        builder.build(
            bundle=Bundle(id="bundle-x", **bundle_kwargs(seed="x"), status="open"),
            members=(),
            representation=Representation.REM_OBJECT_V1,
            ruleset="rem-object.x.v1",
            key_epoch=None,
            work_dir=tmp_path,
        )


# --- work-dir hygiene ------------------------------------------------------


def test_same_representation_targets_get_separate_work_dirs(
    engine: Engine,
    tmp_path: Path,
) -> None:
    """§8: two pool targets of the same representation used to collide on the
    work-dir artifact filename (``{bundle}-{representation}.rem-object``), so the
    second build overwrote the first target's artifact while its copy was
    still being verified. Each target must own a directory."""
    work_dirs: list[Path] = []

    class _RecordingBuilder(LocalArchiveBuilder):
        def build(self, **kwargs: Any) -> BuildArtifact:
            work_dirs.append(Path(kwargs["work_dir"]))
            return super().build(**kwargs)

    source = tmp_path / "only.bin"
    source.write_bytes(b"only body")
    backend = _WriteBackend()
    with session_scope(engine) as s:
        _install_class(
            s,
            "o-archive",
            pools=(
                ("rem-object-pool-a", Representation.REM_OBJECT_V1.value),
                ("rem-object-pool-b", Representation.REM_OBJECT_V1.value),
            ),
        )
        bundle_id = _enqueue(s, artifactclass="o-archive", source=source, member_path="only.bin").id

    with session_scope(engine) as s:
        result = flush_bundle(
            s,
            bundle_id=bundle_id,
            backends=_backends_for(s, backend),
            builder=_RecordingBuilder(),
        )
        assert len(result.copy_ids) == 2

    assert len(work_dirs) == 2
    assert work_dirs[0] != work_dirs[1]
    assert {path.name for path in work_dirs} == {
        "target-00-rem-object-pool-a",
        "target-01-rem-object-pool-b",
    }


# --- failure loop ----------------------------------------------------------


def _map_archive_paths(map_text: str) -> list[str]:
    """The archive_path column of a rendered map, header dropped."""
    rows = map_text.strip("\n").split("\n")
    assert rows[0] == MAP_HEADER
    return [row.split("\t")[0] for row in rows[1:]]


class _FailingBuilder(LocalArchiveBuilder):
    """LocalArchiveBuilder that fails the first N builds with a rem-shaped
    message, recording the map it was handed on every attempt."""

    def __init__(self, messages: list[str]) -> None:
        self.messages = list(messages)
        self.maps: list[str] = []

    def build(self, **kwargs: Any) -> BuildArtifact:
        map_path = kwargs.get("map_path")
        assert map_path is not None, "every build goes by map"
        self.maps.append(Path(map_path).read_text(encoding="utf-8"))
        if self.messages:
            raise RuntimeError(self.messages.pop(0))
        return super().build(**kwargs)


def _two_member_bundle(engine: Engine, tmp_path: Path) -> tuple[str, _WriteBackend]:
    a = tmp_path / "a.bin"
    a.write_bytes(b"alpha body")
    b = tmp_path / "b.bin"
    b.write_bytes(b"beta body")
    backend = _WriteBackend()
    with session_scope(engine) as s:
        _install_class(
            s,
            "o-archive",
            pools=(("o-copy-1-pool", Representation.REM_OBJECT_V1.value),),
        )
        bundle = _enqueue(s, artifactclass="o-archive", source=a, member_path="a.bin")
        _enqueue(s, artifactclass="o-archive", source=b, member_path="nested/b.bin")
        return bundle.id, backend


def test_rba_post_window_manifest_and_exclusions_use_current_members(engine, tmp_path):
    """Supervisor decision: both projections see the survivor after quarantine/windows."""
    from dataclasses import replace

    from sutradhara.archive_fanout import BuiltExclusion, HmacManifestSigner
    from sutradhara.catalog.models import ExclusionRecord

    class ExcludingBuilder(_FailingBuilder):
        def build(self, **kwargs):
            artifact = super().build(**kwargs)
            return replace(
                artifact, exclusions=(BuiltExclusion(path="a.bin", reason="member-proof"),)
            )

    bundle_id, backend = _two_member_bundle(engine, tmp_path)
    builder = ExcludingBuilder(["source map line 3 missing source"])
    with session_scope(engine) as session:
        result = flush_bundle(
            session,
            bundle_id=bundle_id,
            backends=_backends_for(session, backend),
            builder=builder,
            deliverables_dir=tmp_path / "receipts",
            manifest_signer=HmacManifestSigner(b"proof-key", "test"),
        )
        receipt = json.loads(Path(result.manifest_path).read_text())
        assert receipt["member_classes"] == ["o-archive"]
        assert [entry["stored_member_name"] for entry in receipt["members"]] == ["a.bin"]
        rows = list(
            session.scalars(select(ExclusionRecord).where(ExclusionRecord.reason == "member-proof"))
        )
        assert len(rows) == 1
        assert rows[0].artifactclass == "o-archive"
        assert rows[0].logical_asset_hash == hashlib.sha256(b"alpha body").digest()
        assert rows[0].ruleset_name == get_artifactclass_policy(session, "o-archive").ruleset


def test_rba_all_quarantine_moves_commit_before_error(engine, tmp_path):
    """T23c: both member verdicts survive the direct caller's exception rollback."""
    bundle_id, backend = _two_member_bundle(engine, tmp_path)
    builder = _FailingBuilder(
        ["source map line 2 missing source", "source map line 2 missing source"]
    )
    with (
        pytest.raises(ArchiveFanoutError, match="no members left to flush"),
        session_scope(engine) as session,
    ):
        flush_bundle(
            session, bundle_id=bundle_id, backends=_backends_for(session, backend), builder=builder
        )
    with session_scope(engine) as session:
        bundle = session.get(Bundle, bundle_id)
        assert bundle.status == "open"
        assert bundle.claimed_by is None
        assert bundle.member_count == 0
        assert (
            list(session.scalars(select(BundleMember).where(BundleMember.bundle_id == bundle_id)))
            == []
        )
        held = session.scalars(select(Bundle).where(Bundle.status == "held")).one()
        assert held.member_count == 2
        assert {
            member.member_path
            for member in session.scalars(
                select(BundleMember).where(BundleMember.bundle_id == held.id)
            )
        } == {"a.bin", "nested/b.bin"}


def test_map_line_failure_quarantines_that_member_re_renders_and_retries(
    engine: Engine,
    tmp_path: Path,
) -> None:
    """rem names the map LINE for a missing source or a size drift. The flush
    must map line N back to sorted row N-2 (line 1 is the header), quarantine
    exactly that member, decrement the source bundle's counters, re-render the
    map without it, and retry inside the existing claim. An off-by-one here
    quarantines an innocent member and re-flushes the broken one forever."""
    bundle_id, backend = _two_member_bundle(engine, tmp_path)
    # Line 3 = second data row = sorted index 1 = "nested/b.bin".
    builder = _FailingBuilder(["rem archive build failed: source map line 3 missing source"])

    with session_scope(engine) as s:
        result = flush_bundle(
            s,
            bundle_id=bundle_id,
            backends=_backends_for(s, backend),
            builder=builder,
        )
        assert len(result.copy_ids) == 1

    with session_scope(engine) as s:
        sealed = s.get(Bundle, bundle_id)
        assert sealed is not None
        assert sealed.status == "sealed"
        assert sealed.member_count == 1
        assert sealed.total_bytes == len(b"alpha body")
        assert [row.member_path for row in _member_rows_for_flush(s, sealed)] == ["a.bin"]

        held = list(s.scalars(select(Bundle).where(Bundle.status == "held")))
        assert len(held) == 1
        [quarantine] = held
        # Funnel-style mint: archive_id at creation, so it never sits open
        # under the group fingerprint and cannot be adopted.
        assert quarantine.archive_id is not None
        assert quarantine.bundle_group == sealed.bundle_group
        assert quarantine.member_count == 1
        assert quarantine.total_bytes == len(b"beta body")
        assert [row.member_path for row in _member_rows_for_flush(s, quarantine)] == [
            "nested/b.bin"
        ]
        assert quarantine.review_summary["quarantined_members"][0]["member_path"] == (
            "nested/b.bin"
        )
        # Only the surviving member got a copy.
        copies = list(s.scalars(select(Copy)))
        assert [copy.bundle_id for copy in copies] == [bundle_id]

    # Attempt 1 carried both members; the retry's map dropped the bad one.
    assert len(builder.maps) == 2
    assert _map_archive_paths(builder.maps[0]) == ["a.bin", "nested/b.bin"]
    assert _map_archive_paths(builder.maps[1]) == ["a.bin"]


def test_writer_digest_failure_quarantines_by_archive_path(
    engine: Engine,
    tmp_path: Path,
) -> None:
    """The REM-OBJECT writer's streamed-digest refusal names the ARCHIVE PATH, not a
    map line (remanence-format writer.rs). Guards a flush that only understands
    the line form and therefore lets a content mismatch propagate as an
    unidentified failure, poisoning the whole multi-class bundle."""
    bundle_id, backend = _two_member_bundle(engine, tmp_path)
    builder = _FailingBuilder(
        ["rem archive build failed: streamed data hash for a.bin does not match spec"]
    )

    with session_scope(engine) as s:
        result = flush_bundle(
            s,
            bundle_id=bundle_id,
            backends=_backends_for(s, backend),
            builder=builder,
        )
        assert len(result.copy_ids) == 1

    with session_scope(engine) as s:
        sealed = s.get(Bundle, bundle_id)
        assert sealed is not None
        assert [row.member_path for row in _member_rows_for_flush(s, sealed)] == ["nested/b.bin"]
        [quarantine] = list(s.scalars(select(Bundle).where(Bundle.status == "held")))
        assert [row.member_path for row in _member_rows_for_flush(s, quarantine)] == ["a.bin"]
    assert _map_archive_paths(builder.maps[0]) == ["a.bin", "nested/b.bin"]
    assert _map_archive_paths(builder.maps[1]) == ["nested/b.bin"]


# The two rem-shaped stderr lines, in rem's own wire format: `rem` writes
# `error: {message}` (remanence-cli run_with_mode), the map-line form comes
# from archive_map.rs::parse_source_map_row and the archive-path form from
# remanence-format writer.rs via FormatError::InvalidInput's Display.
_REM_SHAPED_STDERR = {
    "map-line": (
        "error: source map line 3 size mismatch for /srv/stage/b.bin: "
        "map says 9, filesystem says 12",
        "nested/b.bin",
    ),
    "archive-path": (
        "error: invalid REM-OBJECT input: streamed data hash for a.bin does not match spec",
        "a.bin",
    ),
}


@pytest.mark.parametrize("form", sorted(_REM_SHAPED_STDERR))
def test_rem_shaped_stderr_through_the_cli_wrapper_quarantines_the_named_member(
    engine: Engine,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    form: str,
) -> None:
    """The failure loop parses ``str(exc)``, but in production that string is
    not rem's stderr — it is assembled by ``run_rem_archive_build``, which
    truncates stdout and stderr to 500 characters each and wraps them in
    ``repr()``. Every other failure test raises a hand-written RuntimeError and
    therefore never crosses that wrapper: the regexes could stop matching the
    real shape and the suite would stay green, which is the exact way this arc
    has shipped broken twice.

    This test lets a real non-zero ``rem`` process produce each of the two real
    stderr forms, so the string ``_identify_member_failure`` sees is the one
    production builds. It guards the quoting/truncation of the wrapper drifting
    away from the map-line or streamed-digest parser — after which
    every member failure becomes an unidentified one and poisons the bundle."""
    stderr_text, expected_quarantined = _REM_SHAPED_STDERR[form]
    rem_bin = tmp_path / "rem-stub"
    rem_bin.write_text(f"#!/bin/sh\nprintf '%s\\n' '{stderr_text}' >&2\nexit 1\n")
    rem_bin.chmod(rem_bin.stat().st_mode | stat.S_IXUSR)

    calls: list[list[str]] = []

    def dispatch(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        calls.append(cmd)
        if len(calls) == 1:
            # Really execute the fake rem: real exit code, real stderr bytes.
            return subprocess.run(cmd, capture_output=True, text=True, check=False)
        # The retry succeeds so the flush can finish and be asserted on.
        result = _fake_rem_object_build(
            {
                "map_path": Path(cmd[cmd.index("--map") + 1]),
                "object_id": cmd[cmd.index("--object-id") + 1],
                "caller_object_id": cmd[cmd.index("--caller-object-id") + 1],
                "map_sha256": cmd[cmd.index("--map-sha256") + 1],
                "output_path": Path(cmd[cmd.index("--out") + 1]),
                "manifest_path": Path(cmd[cmd.index("--manifest-out") + 1]),
            }
        )
        return subprocess.CompletedProcess(
            cmd,
            0,
            stdout=json.dumps(result.stdout_report) + "\n",
            stderr="",
        )

    monkeypatch.setattr("sutradhara.rem_archive_cli.run_managed", dispatch)

    bundle_id, backend = _two_member_bundle(engine, tmp_path)
    with session_scope(engine) as s:
        result = flush_bundle(
            s,
            bundle_id=bundle_id,
            backends=_backends_for(s, backend),
            builder=RemArchiveBuilder(rem_bin=rem_bin),
        )
        assert len(result.copy_ids) == 1

    assert len(calls) == 2
    with session_scope(engine) as s:
        sealed = s.get(Bundle, bundle_id)
        assert sealed is not None
        assert sealed.status == "sealed"
        [quarantine] = list(s.scalars(select(Bundle).where(Bundle.status == "held")))
        assert [row.member_path for row in _member_rows_for_flush(s, quarantine)] == [
            expected_quarantined
        ]
        assert [row.member_path for row in _member_rows_for_flush(s, sealed)] == [
            path for path in ("a.bin", "nested/b.bin") if path != expected_quarantined
        ]
        # The recorded reason is the wrapper's string, not rem's raw stderr:
        # proof the regex matched what production actually produces.
        reason = quarantine.review_summary["quarantined_members"][0]["reason"]
        assert reason.startswith("rem archive build failed (exit 1): command=")


def test_quarantine_moves_staging_transform_rows_with_the_member(
    engine: Engine,
    tmp_path: Path,
) -> None:
    """``staging_transform.bundle_id`` is denormalized under a
    ``(bundle_id, stored_member_path, step_order)`` unique constraint. A member
    move that leaves its transform rows behind orphans the transform lineage
    against a sealed bundle the member no longer belongs to."""
    bundle_id, backend = _two_member_bundle(engine, tmp_path)
    with session_scope(engine) as s:
        bundle = s.get(Bundle, bundle_id)
        assert bundle is not None
        [target] = [row for row in _member_rows_for_flush(s, bundle) if row.member_path == "a.bin"]
        s.add(
            StagingTransform(
                bundle_id=bundle_id,
                bundle_member_id=target.id,
                logical_asset_hash=target.logical_asset_hash,
                artifactclass="o-archive",
                step_order=0,
                kind="test-transform",
                reversible=True,
                original_member_path="a.bin",
                stored_member_path="a.bin",
                original_size_bytes=target.size_bytes,
                stored_size_bytes=target.size_bytes,
                original_sha256=target.logical_asset_hash,
                stored_sha256=target.file_sha256,
            )
        )
        s.flush()

    builder = _FailingBuilder(
        ["rem archive build failed: streamed data hash for a.bin does not match spec"]
    )
    with session_scope(engine) as s:
        flush_bundle(
            s,
            bundle_id=bundle_id,
            backends=_backends_for(s, backend),
            builder=builder,
        )

    with session_scope(engine) as s:
        [quarantine] = list(s.scalars(select(Bundle).where(Bundle.status == "held")))
        [transform] = list(s.scalars(select(StagingTransform)))
        assert transform.bundle_id == quarantine.id


def test_non_member_build_failure_propagates(
    engine: Engine,
    tmp_path: Path,
) -> None:
    """A rem failure that names no member (a broken binary, a full disk) is not
    a member verdict. Guards a quarantine loop that treats every failure as one
    bad member and silently strips a healthy bundle down to nothing."""
    bundle_id, backend = _two_member_bundle(engine, tmp_path)
    builder = _FailingBuilder(["rem archive build failed (exit 101): No space left on device"])

    with session_scope(engine) as s, pytest.raises(RuntimeError, match="No space left"):
        flush_bundle(
            s,
            bundle_id=bundle_id,
            backends=_backends_for(s, backend),
            builder=builder,
        )

    assert len(builder.maps) == 1
    with session_scope(engine) as s:
        assert list(s.scalars(select(Bundle).where(Bundle.status == "held"))) == []


def test_quarantine_loop_is_bounded_by_the_member_count(
    engine: Engine,
    tmp_path: Path,
) -> None:
    """Every retry must remove one member, so the loop terminates in at most
    member_count attempts. Guards an unbounded retry against a rem that always
    blames the first map line."""
    bundle_id, backend = _two_member_bundle(engine, tmp_path)
    builder = _FailingBuilder(["rem archive build failed: source map line 2 missing source"] * 8)

    with session_scope(engine) as s, pytest.raises(ArchiveFanoutError, match="no members left"):
        flush_bundle(
            s,
            bundle_id=bundle_id,
            backends=_backends_for(s, backend),
            builder=builder,
        )

    # Two members, two build attempts, then the empty remainder stops the loop.
    assert len(builder.maps) == 2


# --- work-dir preflight ----------------------------------------------------


def test_flush_preflight_skips_with_an_alarm_and_touches_nothing(
    engine: Engine,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """§8: the flush materialises the bundle once per pool target with no
    free-space check today. Guards a flush that starts, writes a partial copy,
    and dies mid-fan-out on ENOSPC — the preflight must refuse first, raise the
    alarm, and leave the bundle open and copy-less."""
    bundle_id, backend = _two_member_bundle(engine, tmp_path)
    events: list[tuple[str, dict[str, Any]]] = []
    monkeypatch.setattr(
        "sutradhara.archive_fanout.emit_structured_event",
        lambda name, **fields: events.append((name, fields)),
    )

    real_statvfs = os.statvfs

    class _Short:
        f_bavail = 1
        f_frsize = 1

    monkeypatch.setattr(os, "statvfs", lambda path: _Short())

    builder = _FailingBuilder([])
    with session_scope(engine) as s, pytest.raises(FlushPreflightShort):
        flush_bundle(
            s,
            bundle_id=bundle_id,
            backends=_backends_for(s, backend),
            builder=builder,
        )

    monkeypatch.setattr(os, "statvfs", real_statvfs)
    assert builder.maps == []
    assert [name for name, _ in events] == ["bundle_flush_preflight_short"]
    [(_, fields)] = events
    assert fields["bundle_id"] == bundle_id
    assert fields["target_count"] == 1
    assert fields["available_bytes"] == 1
    assert fields["required_bytes"] == len(b"alpha body") + len(b"beta body")

    with session_scope(engine) as s:
        bundle = s.get(Bundle, bundle_id)
        assert bundle is not None
        assert bundle.status == "open"
        assert bundle.archive_id is None
        assert bundle.flushed_at is None
        assert list(s.scalars(select(Copy))) == []


def test_encrypted_preflight_includes_one_readback_and_largest_member(
    engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """T6: the old build-only allowance cannot admit encrypted read-back's disk peak."""
    backend = _WriteBackend()
    payloads = (b"alpha body", b"beta body")
    with session_scope(engine) as session:
        _install_class(
            session,
            "encrypted-preflight",
            pools=(
                ("encrypted-a", Representation.REM_ENCRYPT_V1.value),
                ("encrypted-b", Representation.REM_ENCRYPT_V1.value),
            ),
        )
        for index, data in enumerate(payloads):
            source = tmp_path / f"{index}.bin"
            source.write_bytes(data)
            bundle = _enqueue(
                session,
                artifactclass="encrypted-preflight",
                source=source,
                member_path=source.name,
            )
        bundle_id = bundle.id
    total = sum(map(len, payloads))
    old_allowance = total * 2
    events: list[tuple[str, dict[str, Any]]] = []
    monkeypatch.setattr(
        "sutradhara.archive_fanout.emit_structured_event",
        lambda name, **fields: events.append((name, fields)),
    )

    class OldAllowance:
        f_bavail = old_allowance
        f_frsize = 1

    monkeypatch.setattr(os, "statvfs", lambda _: OldAllowance())
    builder = _FailingBuilder([])
    with session_scope(engine) as session, pytest.raises(FlushPreflightShort):
        flush_bundle(
            session,
            bundle_id=bundle_id,
            backends=_backends_for(session, backend),
            builder=builder,
            key_epoch="archive-" + "1" * 32,
        )
    assert builder.maps == []
    assert backend._objects == {}
    assert [name for name, _ in events] == ["bundle_flush_preflight_short"]
    [(_, fields)] = events
    assert fields["bundle_id"] == bundle_id
    assert fields["target_count"] == 2
    assert fields["available_bytes"] == old_allowance
    assert fields["required_bytes"] == (
        old_allowance
        + total
        + total // 100
        + (len(payloads) + 2) * REM_OBJECT_CHUNK_SIZE
        + max(map(len, payloads))
    )
    with session_scope(engine) as session:
        bundle = session.get(Bundle, bundle_id)
        assert bundle is not None
        assert bundle.status == "open"
        assert bundle.claimed_by is None
        assert bundle.archive_id is None
        assert bundle.flushed_at is None
        assert list(session.scalars(select(Copy))) == []


def _executable_rem_for_test():
    """Use normal binary discovery and report an unavailable executable proof explicitly."""
    from sutradhara.rem_archive_cli import resolve_rem_bin

    try:
        return resolve_rem_bin()
    except FileNotFoundError:
        pytest.skip("needs a Remanence 0.2.0 `rem`: set REM_BIN")


def test_empty_dd01_member_flushes_and_restores_through_real_rem(tmp_path, monkeypatch):
    """EMPTY-1/T1: a Sony marker with no first chunk seals beside both clip sizes."""
    from sutradhara.archive_enqueue import enqueue_intake_batch
    from sutradhara.archive_restore import restore_asset
    from sutradhara.catalog.models import AssetLocator
    from tests.test_archive_enqueue import _C2_TAG_FILES, _c2_cli_catalog, _c2_register_bag

    rem_bin = _executable_rem_for_test()
    # Follow test_fr1_confinement_compatibility's ledger case, retaining one bundle.
    engine = _c2_cli_catalog(tmp_path, monkeypatch, target=1 << 30)
    payloads = {
        "SONY/SONYCARD.IND": b"",
        "CLIP/A.MXF": b"A" * 1000,
        "CLIP/B.MXF": b"B" * (REM_OBJECT_CHUNK_SIZE + 17),
    }
    backend = _WriteBackend()
    monkeypatch.setattr("sutradhara.archive_fanout.probe_share", lambda *a, **kw: True)
    try:
        _c2_register_bag(engine, tmp_path / "dd01", payloads)
        with session_scope(engine) as session:
            enqueue_intake_batch(session, intake_id="dd01")
            bundle_id = session.scalars(
                select(BundleMember.bundle_id).where(
                    BundleMember.member_path == "dd01/data/SONY/SONYCARD.IND"
                )
            ).one()
            expected_paths = {f"dd01/data/{path}" for path in payloads} | {
                f"dd01/{path}" for path in _C2_TAG_FILES
            }
            assert {
                row.member_path
                for row in session.scalars(
                    select(BundleMember).where(BundleMember.bundle_id == bundle_id)
                )
            } == expected_paths

        with session_scope(engine) as session:
            result = flush_bundle(
                session,
                bundle_id=bundle_id,
                builder=RemArchiveBuilder(rem_bin=rem_bin),
                backends=_backends_for(session, backend),
            )
            assert not result.partial
            assert len(result.copy_ids) == 1
            assert session.get(Bundle, bundle_id).status == "sealed"
            [copy] = list(session.scalars(select(Copy)))
            assert copy.id == result.copy_ids[0]

        with session_scope(engine) as session:
            locators = {
                locator.member_path: locator
                for locator in session.scalars(
                    select(AssetLocator).where(AssetLocator.bundle_id == bundle_id)
                )
            }
            assert set(locators) == expected_paths
            assert {locator.copy_id for locator in locators.values()} == set(result.copy_ids)
            assert locators["dd01/data/SONY/SONYCARD.IND"].native_locator == {
                "member_path": "dd01/data/SONY/SONYCARD.IND",
                "first_chunk_lba": None,
                "size_bytes": 0,
            }
            for path, locator in locators.items():
                if path != "dd01/data/SONY/SONYCARD.IND":
                    lba = locator.native_locator["first_chunk_lba"]
                    assert isinstance(lba, int)
                    assert lba >= 1
            for path in ("SONY/SONYCARD.IND", "CLIP/A.MXF"):
                destination = tmp_path / "restored" / Path(path).name
                restored = restore_asset(
                    session,
                    asset_hash=_digest(payloads[path]),
                    artifactclass="photos",
                    destination=destination,
                    backends=_backends_for(session, backend),
                )
                assert restored.copy_id == result.copy_ids[0]
                assert restored.output_path == destination
                assert restored.output_path.read_bytes() == payloads[path]
    finally:
        engine.dispose()


def test_fr1_shrunk_compression_source_refused_by_rem(engine, tmp_path, monkeypatch):
    """No-read staging retains registered facts for REM's before-write verification."""
    import sutradhara.rem_archive_cli as wrapper
    from sutradhara.artifactclass_policy import CompressionStagingPolicy, StagingPolicy
    from sutradhara.staging import stage_and_enqueue_artifact

    rem_bin = _executable_rem_for_test()
    stderr = []
    real_run = wrapper.run_managed

    def capture(*args, **kwargs):
        completed = real_run(*args, **kwargs)
        stderr.append(completed.stderr)
        return completed

    monkeypatch.setattr(wrapper, "run_managed", capture)

    registered = b"R" * 40
    digest = hashlib.sha256(registered).digest()
    source = tmp_path / "shrunk.bin"
    source.write_bytes(b"changed")
    source_reads = []
    original_open = Path.open

    def counted(path, *args, **kwargs):
        if path == source:
            source_reads.append(path)
        return original_open(path, *args, **kwargs)

    monkeypatch.setattr(Path, "open", counted)
    with session_scope(engine) as session:
        _install_class(session, "shrunk", pools=(("rem-pool", "rem-object-v1"),))
        policy = get_artifactclass_policy(session, "shrunk")
        policy.staging_config = StagingPolicy(
            compression=CompressionStagingPolicy(codec="zstd", level=3, min_bytes=20)
        ).to_json()
        staged = stage_and_enqueue_artifact(
            session,
            artifactclass="shrunk",
            policy=policy,
            source_path=source,
            staging_root=tmp_path / "stage",
            registered_sha256=digest,
            registered_size_bytes=len(registered),
        )
        bundle_id = staged.bundle_id
    staging_reads = list(source_reads)
    backend = _WriteBackend()
    writes = []
    real_write = backend.write_object_to_pool

    def write(*args, **kwargs):
        writes.append((args, kwargs))
        return real_write(*args, **kwargs)

    monkeypatch.setattr(backend, "write_object_to_pool", write)
    monkeypatch.setattr("sutradhara.archive_fanout.probe_share", lambda *a, **kw: True)
    with session_scope(engine) as session:
        failure = None
        try:
            flush_bundle(
                session,
                bundle_id=bundle_id,
                backends=_backends_for(session, backend),
                builder=RemArchiveBuilder(rem_bin=rem_bin),
            )
        except ArchiveFanoutError as exc:
            failure = exc
        assert writes == []
        assert failure is not None
        assert list(session.scalars(select(Copy))) == []
    assert any(
        f"error: source map line 2 size mismatch for {source.resolve()}: "
        "map says 40, filesystem says 7" in diagnostic.split("\n")
        for diagnostic in stderr
    ), stderr
    assert staging_reads == []
    assert staged.transforms == ()
    assert staged.logical_sha256 == staged.staged_sha256 == digest
    assert staged.logical_size_bytes == staged.staged_size_bytes == len(registered)


@pytest.mark.parametrize("claim_change", [None, "held", "foreign"])
def test_fr1_confinement_lstat_eio(tmp_path, monkeypatch, claim_change):
    """Filesystem EIO escapes strict resolution into the share guard outside the writer."""
    import errno
    import sqlite3

    from sutradhara.archive_bundle import BundleClaimLost
    from sutradhara.archive_enqueue import enqueue_intake_batch
    from sutradhara.share_probe import ShareTransientError
    from tests.test_archive_enqueue import _c2_cli_catalog, _c2_register_bag

    engine = _c2_cli_catalog(tmp_path, monkeypatch, target=10000)
    _c2_register_bag(engine, tmp_path / "lstat", {"member.bin": b"member"})
    source = tmp_path / "lstat" / "data" / "member.bin"
    with session_scope(engine) as session:
        enqueue_intake_batch(session, intake_id="lstat")
        row = session.scalars(
            select(BundleMember).where(BundleMember.member_path == "lstat/data/member.bin")
        ).one()
        bundle_id, member_id = row.bundle_id, row.id
        session.get(Bundle, bundle_id).archive_id = f"archive-{bundle_id}"
    probes, io_calls, writer_free = [], [], []
    real_lstat = os.lstat

    def injected(path, *args, **kwargs):
        if os.fspath(path) == str(source):
            io_calls.append(path)
            try:
                with sqlite3.connect(engine.url.database, timeout=0) as other:
                    other.execute("BEGIN IMMEDIATE")
                writer_free.append(True)
            except sqlite3.OperationalError:
                writer_free.append(False)
            raise OSError(errno.EIO, "injected filesystem lstat EIO", str(source))
        return real_lstat(path, *args, **kwargs)

    def probe(*args, **kwargs):
        probes.append(True)
        with sqlite3.connect(engine.url.database, timeout=0) as other:
            other.execute("BEGIN IMMEDIATE")
            if len(probes) == 2 and claim_change == "held":
                other.execute("UPDATE bundle SET status='held' WHERE id=?", (bundle_id,))
            if len(probes) == 2 and claim_change == "foreign":
                other.execute("UPDATE bundle SET claimed_by='foreign' WHERE id=?", (bundle_id,))
        return True

    monkeypatch.setattr(os, "lstat", injected)
    monkeypatch.setattr("sutradhara.archive_fanout.probe_share", probe)
    backend = _WriteBackend()
    caught = None
    with session_scope(engine) as session:
        try:
            flush_bundle(
                session,
                bundle_id=bundle_id,
                backends=_backends_for(session, backend),
                builder=RemArchiveBuilder(),
            )
        except (ShareTransientError, BundleClaimLost) as exc:
            caught = exc
        assert len(probes) == 2
        assert io_calls
        assert all(writer_free)
        assert isinstance(caught, ShareTransientError if claim_change is None else BundleClaimLost)
        assert backend._counter == 0
        assert session.get(BundleMember, member_id).bundle_id == bundle_id
        assert session.scalar(select(Bundle.review_summary).where(Bundle.id == bundle_id)) is None
        assert list(session.scalars(select(Copy))) == []
        bundle = session.get(Bundle, bundle_id)
        assert bundle.archive_id == f"archive-{bundle_id}"
        if claim_change is None:
            assert bundle.status == "open"
            assert bundle.claimed_by is None
        elif claim_change == "held":
            assert bundle.status == "held"
        else:
            assert bundle.claimed_by == "foreign"
    engine.dispose()


@pytest.mark.parametrize("case", ["missing", "staging-escape", "ledger"])
def test_fr1_confinement_compatibility(tmp_path, monkeypatch, case):
    """Keep healthy missing-source quarantine, staging confinement and ledger-only recovery."""
    from types import SimpleNamespace

    from sutradhara.archive_enqueue import enqueue_intake_batch
    from sutradhara.jobs.handlers.bundle_repair import _staging_member_sources
    from tests.test_archive_enqueue import _c2_cli_catalog, _c2_register_bag

    engine = _c2_cli_catalog(tmp_path, monkeypatch, target=10000)
    _c2_register_bag(engine, tmp_path / "compatible", {"member.bin": b"member"})
    source = tmp_path / "compatible" / "data" / "member.bin"
    backend = _WriteBackend()
    builder = (
        RemArchiveBuilder(rem_bin=_executable_rem_for_test())
        if case == "ledger"
        else RemArchiveBuilder()
    )
    monkeypatch.setattr("sutradhara.archive_fanout.probe_share", lambda *a, **kw: True)
    with session_scope(engine) as session:
        enqueue_intake_batch(session, intake_id="compatible")
        row = session.scalars(
            select(BundleMember).where(BundleMember.member_path == "compatible/data/member.bin")
        ).one()
        bundle_id, member_id = row.bundle_id, row.id
    if case == "ledger":
        with session_scope(engine) as session:
            first = flush_bundle(
                session,
                bundle_id=bundle_id,
                builder=builder,
                backends=_backends_for(session, backend),
            )
            session.get(Bundle, bundle_id).status = "open"
        source.unlink()
        with session_scope(engine) as session:
            second = flush_bundle(
                session,
                bundle_id=bundle_id,
                builder=builder,
                backends=_backends_for(session, backend),
            )
            assert second.copy_ids == first.copy_ids
            assert backend._counter == 1
    elif case == "staging-escape":
        outside = tmp_path / "outside.bin"
        outside.write_bytes(b"member")
        with session_scope(engine) as session:
            session.get(BundleMember, member_id).source_path = str(outside)
            session.flush()
            members, errors, permanent = _staging_member_sources(
                SimpleNamespace(session=session), bundle_id
            )
            assert members is None
            assert permanent
            assert any("escapes its recorded payload root" in error for error in errors)
    else:
        source.unlink()
        with session_scope(engine) as session:
            # The original is quarantined; the batch seals with the delivery's four tag members.
            flush_bundle(
                session,
                bundle_id=bundle_id,
                builder=builder,
                backends=_backends_for(session, backend),
            )
            member = session.get(BundleMember, member_id)
            assert member.bundle_id != bundle_id
            assert session.get(Bundle, member.bundle_id).status == "held"
            assert session.get(Bundle, bundle_id).status == "sealed"
            assert {
                row.member_path
                for row in session.scalars(
                    select(BundleMember).where(BundleMember.bundle_id == bundle_id)
                )
            } == {
                "compatible/bag-info.txt",
                "compatible/bagit.txt",
                "compatible/manifest-sha256.txt",
                "compatible/tagmanifest-sha256.txt",
            }
            assert backend._counter == 1
    engine.dispose()


def test_fr2_submitted_staging_repair_escape(tmp_path, monkeypatch, request):
    """Submitted repair refuses matching bytes outside the root before any target write."""
    _c2_lineage_run(
        tmp_path,
        monkeypatch,
        request,
        source="staging",
        deliveries=1,
        repair_lineage="staging-escape",
    )


@pytest.mark.parametrize("ambiguous", [False, True])
def test_fr1_wrapper_raw_member_attribution(engine, tmp_path, monkeypatch, ambiguous):
    """Raw backslashes identify the actual member; conflicting diagnostics identify none."""
    import shlex

    import sutradhara.archive_fanout as fanout
    import sutradhara.rem_archive_cli as wrapper

    bundle_id, backend = _two_member_bundle(engine, tmp_path)
    actual, sibling = r"literal\\name.bin", r"literal\\\\name.bin"
    with session_scope(engine) as session:
        members = list(session.scalars(select(BundleMember).order_by(BundleMember.id)))
        members[0].member_path, members[1].member_path = actual, sibling
    stderr = f"error: invalid REM-OBJECT input: streamed data hash for {actual} does not match spec"
    if ambiguous:
        stderr += f"\nerror: streamed data hash for {sibling} does not match spec"
    commands, errors, probes = [], [], []
    real_build = wrapper.run_rem_archive_build

    def dispatch(cmd, **kwargs):
        commands.append(cmd)
        if len(commands) == 1:
            return subprocess.CompletedProcess(
                cmd, 1, stdout="wrapper stdout\n", stderr=stderr + "\n"
            )
        report = _fake_rem_object_build(
            {
                "map_path": Path(cmd[cmd.index("--map") + 1]),
                "object_id": cmd[cmd.index("--object-id") + 1],
                "caller_object_id": cmd[cmd.index("--caller-object-id") + 1],
                "map_sha256": cmd[cmd.index("--map-sha256") + 1],
                "output_path": Path(cmd[cmd.index("--out") + 1]),
                "manifest_path": Path(cmd[cmd.index("--manifest-out") + 1]),
            }
        )
        return subprocess.CompletedProcess(
            cmd, 0, stdout=json.dumps(report.stdout_report), stderr=""
        )

    def capture(**kwargs):
        try:
            return real_build(**kwargs)
        except RuntimeError as exc:
            errors.append(exc)
            raise

    def probe(*args, **kwargs):
        probes.append(True)
        return True

    monkeypatch.setattr(wrapper, "run_managed", dispatch)
    monkeypatch.setattr(fanout, "run_rem_archive_build", capture)
    monkeypatch.setattr(fanout, "probe_share", probe)
    failure = None
    with session_scope(engine) as session:
        try:
            flush_bundle(
                session,
                bundle_id=bundle_id,
                backends=_backends_for(session, backend),
                builder=RemArchiveBuilder(),
            )
        except RuntimeError as exc:
            failure = exc
        held = list(session.scalars(select(Bundle).where(Bundle.status == "held")))
        quarantined = {
            row.member_path for bundle in held for row in _member_rows_for_flush(session, bundle)
        }
        assert quarantined == (set() if ambiguous else {actual})
        expected_message = (
            f"rem archive build failed (exit 1): command={shlex.join(commands[0])!r} "
            f"stdout={'wrapper stdout'!r} stderr={stderr[:500]!r}"
        )
        assert type(errors[0]) is RuntimeError
        assert str(errors[0]) == expected_message
        assert errors[0].__cause__ is None
        assert len(probes) == 2
        if ambiguous:
            assert failure is errors[0]
            assert backend._counter == 0
            assert {row.member_path for row in session.scalars(select(BundleMember))} == {
                actual,
                sibling,
            }
        else:
            assert failure is None
            assert (
                held[0].review_summary["quarantined_members"][0]["reason"] == expected_message[:500]
            )
            assert {
                row.member_path
                for row in _member_rows_for_flush(session, session.get(Bundle, bundle_id))
            } == {sibling}
            assert backend._counter == 1


@pytest.mark.parametrize("diagnostic", ["plaintext", "encrypted", "open-map", "open-digest"])
def test_fr2_wrapper_diagnostic_line_grammar(engine, tmp_path, monkeypatch, diagnostic):
    """Path text cannot nominate a map row or impersonate a streamed-digest diagnostic."""
    import shlex
    import sys

    import sutradhara.archive_fanout as fanout
    import sutradhara.rem_archive_cli as wrapper

    bundle_id, backend = _two_member_bundle(engine, tmp_path)
    actual, sibling = "z-source map line 2 payload.bin", "a-innocent.bin"
    with session_scope(engine) as session:
        members = list(session.scalars(select(BundleMember).order_by(BundleMember.id)))
        members[0].member_path, members[1].member_path = sibling, actual
    if diagnostic in {"plaintext", "encrypted"}:
        stderr = (
            f"error: write {diagnostic} REM-OBJECT: invalid REM-OBJECT input: "
            f"streamed data hash for {actual} does not match spec"
        )
        expected = {actual}
    else:
        phrase = (
            "source map line 2 payload.bin"
            if diagnostic == "open-map"
            else f"streamed data hash for {sibling} does not match spec"
        )
        stderr = f"error: open input /staging/{phrase}: Permission denied (os error 13)"
        expected = set()
    commands, errors = [], []
    real_build = wrapper.run_rem_archive_build

    def dispatch(cmd, **kwargs):
        commands.append(cmd)
        if len(commands) == 1:
            return subprocess.CompletedProcess(
                cmd, 1, stdout="wrapper stdout\n", stderr=stderr + "\n"
            )
        report = _fake_rem_object_build(
            {
                "map_path": Path(cmd[cmd.index("--map") + 1]),
                "object_id": cmd[cmd.index("--object-id") + 1],
                "caller_object_id": cmd[cmd.index("--caller-object-id") + 1],
                "map_sha256": cmd[cmd.index("--map-sha256") + 1],
                "output_path": Path(cmd[cmd.index("--out") + 1]),
                "manifest_path": Path(cmd[cmd.index("--manifest-out") + 1]),
            }
        )
        return subprocess.CompletedProcess(
            cmd, 0, stdout=json.dumps(report.stdout_report), stderr=""
        )

    def capture(**kwargs):
        try:
            return real_build(**kwargs)
        except RuntimeError as exc:
            errors.append(exc)
            raise

    monkeypatch.setattr(wrapper, "run_managed", dispatch)
    monkeypatch.setattr(fanout, "run_rem_archive_build", capture)
    monkeypatch.setattr(fanout, "probe_share", lambda *a, **kw: True)
    failure = None
    with session_scope(engine) as session:
        try:
            flush_bundle(
                session,
                bundle_id=bundle_id,
                backends=_backends_for(session, backend),
                builder=RemArchiveBuilder(rem_bin=sys.executable),
            )
        except RuntimeError as exc:
            failure = exc
        held = list(session.scalars(select(Bundle).where(Bundle.status == "held")))
        quarantined = {
            row.member_path for bundle in held for row in _member_rows_for_flush(session, bundle)
        }
        assert quarantined == expected
        message = (
            f"rem archive build failed (exit 1): command={shlex.join(commands[0])!r} "
            f"stdout={'wrapper stdout'!r} stderr={stderr[:500]!r}"
        )
        assert type(errors[0]) is RuntimeError
        assert str(errors[0]) == message
        assert errors[0].__cause__ is None
        if expected:
            assert failure is None
            assert backend._counter == 1
            assert held[0].review_summary["quarantined_members"][0]["reason"] == message[:500]
        else:
            assert failure is errors[0]
            assert backend._counter == 0


def test_fr3_wrapper_path_continuation_is_unattributable(engine, tmp_path, monkeypatch):
    """A canonical symlink target's LF cannot turn an open failure into a sibling nomination."""
    import shlex
    import sys

    import sutradhara.archive_fanout as fanout
    import sutradhara.rem_archive_cli as wrapper

    bundle_id, backend = _two_member_bundle(engine, tmp_path)
    alias = tmp_path / "safe-source"
    target = tmp_path / "target\nerror: source map line 3 fake-member"
    with session_scope(engine) as session:
        rows = _member_rows_for_flush(session, session.get(Bundle, bundle_id))
        target.write_bytes(Path(rows[0].source_path).read_bytes())
        alias.symlink_to(target)
        rows[0].source_path = str(alias)
        before = [(row.id, row.bundle_id) for row in rows]
    stderr = f"error: open input {alias.resolve(strict=True)}: Permission denied (os error 13)\n"
    commands, errors, probes = [], [], []
    real_build = wrapper.run_rem_archive_build

    def dispatch(cmd, **kwargs):
        commands.append(cmd)
        map_text = Path(cmd[cmd.index("--map") + 1]).read_text()
        assert "\nerror:" not in map_text
        return subprocess.CompletedProcess(cmd, 1, stdout="", stderr=stderr)

    def capture(**kwargs):
        try:
            return real_build(**kwargs)
        except RuntimeError as exc:
            errors.append(exc)
            raise

    def probe(*args, **kwargs):
        probes.append(True)
        return True

    monkeypatch.setattr(wrapper, "run_managed", dispatch)
    monkeypatch.setattr(fanout, "run_rem_archive_build", capture)
    monkeypatch.setattr(fanout, "probe_share", probe)
    failure = None
    with session_scope(engine) as session:
        try:
            flush_bundle(
                session,
                bundle_id=bundle_id,
                backends=_backends_for(session, backend),
                builder=RemArchiveBuilder(rem_bin=sys.executable),
            )
        except RuntimeError as exc:
            failure = exc
        assert [
            (row.id, row.bundle_id)
            for row in session.scalars(select(BundleMember).order_by(BundleMember.id))
        ] == before
        assert backend._counter == 0
        assert failure is errors[0]
        assert type(failure) is RuntimeError
        assert failure.__cause__ is None
        assert str(failure) == (
            f"rem archive build failed (exit 1): command={shlex.join(commands[0])!r} "
            f"stdout={''!r} stderr={stderr.strip()[:500]!r}"
        )
        assert list(session.scalars(select(Bundle).where(Bundle.status == "held"))) == []
        assert list(session.scalars(select(Copy))) == []
        assert len(commands) == 1
        assert probes == [True, True]

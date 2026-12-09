"""TPUT-S1: validate the build report before trusting its whole-object digest.

Drive the real builder and CLI adapter, faking only the managed subprocess.
The persisted-digest and recovery tests also use the existing flush and repair
readers so that the report route retains the previous version's record meaning.
"""

from __future__ import annotations

import hashlib
import json
import subprocess
import sys
import uuid
from pathlib import Path

import pytest
from sqlalchemy import select
from sqlalchemy.orm import Session

from sutradhara.archive_fanout import (
    ArchiveFanoutError,
    MemberInput,
    RemArchiveBuilder,
    flush_bundle,
)
from sutradhara.artifactclass_policy import (
    ArtifactClassPolicy,
    BundlingPolicy,
    DurabilityPolicy,
    PlacementPolicy,
    apply_artifactclass_policy,
)
from sutradhara.bundle_copy_ledger import identity_attempts
from sutradhara.catalog.models import (
    Backend,
    Bundle,
    BundleCopyWriteAttempt,
    BundleCopyWriteResolution,
    BundleMember,
    Copy,
    Pool,
    VerifyReceipt,
)
from sutradhara.catalog.session import create_all, make_engine, session_scope
from sutradhara.catalog.types import BackendKind, BackendTier, CopyHealth
from sutradhara.jobs.config import WorkerConfig
from sutradhara.jobs.engine import submit
from sutradhara.jobs.models import Job, JobAttempt
from sutradhara.jobs.worker import JobWorker
from sutradhara.rem_archive_cli import run_rem_archive_build, sha256_file
from sutradhara.sealing.port import Representation
from sutradhara.sealing.rem_object import REM_OBJECT_CHUNK_SIZE
from sutradhara.share_probe import ShareTransientError
from tests.key_helpers import registry_with_recovery
from tests.test_archive_flush_map import (
    MAP_HEADER,
    _backends_for,
    _executable_rem_for_test,
    _two_member_bundle,
)
from tests.test_bundle_sweeper import _backends, _enqueue, _rba_repair, _RbaBackend, _source


class _RemBuild:
    """Produce map-addressable bytes and a truthful report at the process seam."""

    def __init__(self, change=None):
        self.change = change
        self.reports = []
        self.outputs = []
        self.maps = []
        self.returncode = 0
        self.recipient_epochs = []

    def __call__(self, cmd, **kwargs):
        assert cmd[1:3] == ["archive", "build"]
        if self.returncode:
            return subprocess.CompletedProcess(cmd, self.returncode, stdout="", stderr="")

        def arg(flag):
            return cmd[cmd.index(flag) + 1] if flag in cmd else None

        map_text = Path(arg("--map")).read_text(encoding="utf-8")
        self.maps.append(map_text)
        payload = bytearray()
        files = []
        for index, row in enumerate(map_text.strip("\n").split("\n")[1:]):
            archive_path, source_path, digest, size, ingest = row.split("\t")
            data = Path(source_path).read_bytes()
            first_lba = index + 1
            start = first_lba * REM_OBJECT_CHUNK_SIZE
            payload.extend(b"\0" * max(0, start + len(data) - len(payload)))
            payload[start : start + len(data)] = data
            files.append(
                {
                    "path": archive_path,
                    "size_bytes": int(size),
                    "sha256": digest,
                    "first_chunk_lba": first_lba if data else None,
                    "ingest_item_id": ingest,
                }
            )
        output = Path(arg("--out"))
        output.write_bytes(payload)
        report = {
            "stored_digest": hashlib.sha256(payload).hexdigest(),
            "stored_size_bytes": len(payload),
            "representation": "plaintext",
            "encryption": "none",
            "object_id": arg("--object-id"),
            "caller_object_id": arg("--caller-object-id"),
            "out": str(output),
            "map_sha256": arg("--map-sha256"),
            "files": files,
            "chunk_size": REM_OBJECT_CHUNK_SIZE,
        }
        if "--recipient" in cmd:
            report.update(
                representation="encrypted",
                encryption="REMO",
                format_version=2,
                recipient_epochs=self.recipient_epochs,
            )
        if self.change is not None:
            self.change(report, output)
        if arg("--manifest-out") is not None:
            Path(arg("--manifest-out")).write_text(json.dumps(report), encoding="utf-8")
        self.outputs.append(output)
        self.reports.append(report)
        return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(report), stderr="")


def _no_reread(path):
    raise AssertionError("whole-object sha256_file reread was called")


def _build_inputs(tmp_path):
    """Make the two-member map used by both fake and real-rem builder tests."""
    members = []
    rows = [MAP_HEADER]
    for name, data in (("first.bin", b"first payload"), ("second.bin", b"second payload")):
        source = tmp_path / name
        source.write_bytes(data)
        digest = hashlib.sha256(data).digest()
        members.append(MemberInput(digest, name, source, len(data), digest))
        rows.append(f"{name}\t{source}\t{digest.hex()}\t{len(data)}\t")
    map_path = tmp_path / "source.tsv"
    map_path.write_text("\n".join(rows) + "\n", encoding="utf-8")
    work_dir = tmp_path / "build"
    work_dir.mkdir()
    return dict(
        bundle=Bundle(id="report-digest"),
        members=members,
        representation=Representation.REM_OBJECT_V1,
        ruleset="unused.rules",
        key_epoch=None,
        work_dir=work_dir,
        map_path=map_path,
        source_root=Path("/"),
        map_sha256=hashlib.sha256(map_path.read_bytes()).hexdigest(),
    )


def test_plaintext_digest_comes_from_report(tmp_path, monkeypatch):
    """T1 / M-REREAD: the plaintext builder succeeds with whole-object rereads forbidden."""
    fake = _RemBuild()
    monkeypatch.setattr("sutradhara.rem_archive_cli.run_managed", fake)
    monkeypatch.setattr("sutradhara.rem_archive_cli.sha256_file", _no_reread)
    artifact = RemArchiveBuilder(sys.executable).build(**_build_inputs(tmp_path))
    assert artifact.stored_digest == bytes.fromhex(fake.reports[0]["stored_digest"])


_REFUSALS = [
    ("digest-absent", "stored_digest", None),
    ("digest-unused", "stored_digest", "unused"),
    ("digest-short", "stored_digest", "a" * 63),
    ("digest-uppercase", "stored_digest", "A" * 64),
    ("size-absent", "stored_size_bytes", None),
    ("size-bool", "stored_size_bytes", True),
    ("staged-truncated-refused", "stored_size_bytes", -1),
    ("staged-grown-refused", "stored_size_bytes", 1),
    ("representation", "representation", "encrypted"),
    ("encryption", "encryption", "REMO"),
    ("other-object-id", "object_id", str(uuid.uuid4())),
    ("invalid-object-id", "object_id", "not-a-uuid"),
    ("other-caller-object-id", "caller_object_id", "another-object"),
    ("other-out", "out", "another-output"),
    ("map-sha256", "map_sha256", "b" * 64),
    ("files-absent", "files", None),
    ("files-empty", "files", []),
    ("files-malformed", "files", [42]),
    ("files-mixed", "files", 42),
    ("files-empty-path", "files", [{"path": ""}]),
    ("files-missing-path", "files", [{"size_bytes": 1}]),
]


@pytest.mark.parametrize(("case", "key", "value"), _REFUSALS, ids=[row[0] for row in _REFUSALS])
def test_report_refused(tmp_path, monkeypatch, case, key, value):
    """T2: each malformed report fails at C2, before manifest normalization."""

    def change(report, output):
        if case.startswith("staged-"):
            data = output.read_bytes()
            output.write_bytes(data[:-1] if value == -1 else data + b"x")
        elif case == "files-mixed":
            report["files"].append(value)
        elif case.endswith("-absent"):
            del report[key]
        else:
            report[key] = value

    monkeypatch.setattr("sutradhara.rem_archive_cli.run_managed", _RemBuild(change))
    with pytest.raises(RuntimeError, match=f"^rem archive build report refused: {key}") as caught:
        RemArchiveBuilder(sys.executable).build(**_build_inputs(tmp_path))
    assert "_sutradhara_rem_stderr" not in vars(caught.value)
    assert not isinstance(caught.value.__cause__, ShareTransientError)
    assert len(str(caught.value).splitlines()) == 1


def _encrypted_build(tmp_path, fake):
    """Use epochs minted by the hermetic registry, including its random recovery ID."""
    registry, _ = registry_with_recovery(tmp_path / "keys")
    hot = registry.create_epoch("archive")
    fake.recipient_epochs = [
        {"label": epoch.key_id.split("-", 1)[0], "epoch_id": epoch.key_id.split("-", 1)[1]}
        for epoch in registry.recipients_for_seal(hot.key_id, domain="archive")
    ]
    inputs = _build_inputs(tmp_path)
    inputs.update(representation=Representation.REM_ENCRYPT_V1, key_epoch=hot.key_id)
    return RemArchiveBuilder(sys.executable, keys=registry), inputs


def test_encrypted_builder_keeps_reread_digest(tmp_path, monkeypatch):
    """T5 / M-ENC: encryption still hashes the object, ignoring the report digest."""
    fake = _RemBuild(lambda report, output: report.update(stored_digest="a" * 64))
    builder, inputs = _encrypted_build(tmp_path, fake)
    calls = []

    def checksum(path):
        calls.append(path)
        return sha256_file(path)

    monkeypatch.setattr("sutradhara.rem_archive_cli.run_managed", fake)
    monkeypatch.setattr("sutradhara.rem_archive_cli.sha256_file", checksum)
    artifact = builder.build(**inputs)
    assert calls == [artifact.artifact_path]
    assert artifact.stored_digest == sha256_file(artifact.artifact_path)
    assert artifact.stored_digest.hex() != fake.reports[0]["stored_digest"]


def _cli_inputs(tmp_path):
    inputs = _build_inputs(tmp_path)
    return dict(
        map_path=inputs["map_path"],
        source_root=inputs["source_root"],
        map_sha256=inputs["map_sha256"],
        object_id=str(uuid.uuid4()),
        caller_object_id="object.rem",
        output_path=inputs["work_dir"] / "object.rem",
        rem_bin=sys.executable,
    )


def test_default_cli_keeps_reread(tmp_path, monkeypatch):
    """T5: callers omitting the new opt-in retain the previous digest source."""
    fake = _RemBuild(lambda report, output: report.update(stored_digest="unused"))
    calls = []

    def checksum(path):
        calls.append(path)
        return sha256_file(path)

    monkeypatch.setattr("sutradhara.rem_archive_cli.run_managed", fake)
    monkeypatch.setattr("sutradhara.rem_archive_cli.sha256_file", checksum)
    result = run_rem_archive_build(**_cli_inputs(tmp_path))
    assert calls == [result.artifact_path]
    assert result.stored_digest == sha256_file(result.artifact_path)


@pytest.mark.parametrize(
    "case", ["recipients", "missing-object", "missing-caller", "invalid-object"]
)
def test_report_mode_arguments_refused_before_process(tmp_path, monkeypatch, case):
    """T5: report trust is restricted to the identified plaintext caller."""
    inputs = _cli_inputs(tmp_path)
    if case == "recipients":
        inputs["recipients"] = [tmp_path / "one.remr", tmp_path / "two.remr"]
    elif case == "missing-object":
        inputs["object_id"] = None
    elif case == "missing-caller":
        inputs["caller_object_id"] = None
    else:
        inputs["object_id"] = "not-a-uuid"
    calls = []

    def unexpected(*args, **kwargs):
        calls.append(args)
        raise AssertionError("process must not run")

    monkeypatch.setattr("sutradhara.rem_archive_cli.run_managed", unexpected)
    with pytest.raises(ValueError, match=r"report digest|UUID"):
        run_rem_archive_build(**inputs, use_report_digest=True)
    assert calls == []


def test_real_rem_report_digest_equals_object_bytes(tmp_path):
    """T7: a real two-member report gives the digest the previous version computed."""
    artifact = RemArchiveBuilder(_executable_rem_for_test()).build(**_build_inputs(tmp_path))
    assert artifact.stored_digest == sha256_file(artifact.artifact_path)


def _install_class(
    session: Session,
    artifactclass: str,
    *,
    pools: tuple[str, ...],
    target_bytes: int = 1_000_000,
    max_age_seconds: int = 3600,
) -> None:
    for pool_id in pools:
        if session.get(Pool, pool_id) is not None:
            continue
        backend = session.scalars(select(Backend).where(Backend.name == pool_id)).first()
        if backend is None:
            backend = Backend(
                name=pool_id,
                kind=BackendKind.MEMORY,
                tier=BackendTier.CATALOG_AUTHORITATIVE,
            )
            session.add(backend)
            session.flush()
        session.add(
            Pool(
                id=pool_id,
                backend_id=backend.id,
                representation=Representation.REM_OBJECT_V1.value,
            )
        )
    session.flush()
    apply_artifactclass_policy(
        session,
        artifactclass,
        ArtifactClassPolicy(
            ruleset=f"{artifactclass}.rules",
            placements=tuple(PlacementPolicy(pool_id) for pool_id in pools),
            bundling=BundlingPolicy(
                target_gb=target_bytes / 1_000_000_000,
                max_age_seconds=max_age_seconds,
            ),
            restore_preference=pools,
            expect="messy",
            durability=DurabilityPolicy(min_copies=1, min_impl_families=1),
        ),
    )


def _rba_seed(engine, tmp_path, *, pools=("p-a", "p-b")):
    """Create a due bundle with two members and independent pool destinations."""
    with session_scope(engine) as session:
        _install_class(session, "recovery", pools=pools, target_bytes=100)
        for name in ("rba-first.bin", "rba-second.bin"):
            bundle = _enqueue(
                session,
                artifactclass="recovery",
                source=_source(tmp_path, name, size=60),
                member_path=name,
            )
        return bundle.id


@pytest.fixture
def engine(tmp_path):
    """Use a file database so worker orphan recovery retains its normal lock scope."""
    engine = make_engine(f"sqlite:///{tmp_path / 'report.db'}")
    create_all(engine)
    yield engine
    engine.dispose()


def test_flush_refusal_matches_failed_build(tmp_path, monkeypatch):
    """T3 / M-ESCAPE: report text cannot quarantine a member or record a write."""
    states = []
    for mode in ("refused", "exit"):
        root = tmp_path / mode
        root.mkdir()
        engine = make_engine(f"sqlite:///{root / 'flush.db'}")
        create_all(engine)
        try:
            bundle_id, backend = _two_member_bundle(engine, root)
            fake = _RemBuild(
                lambda report, output: report.update(out="x\nerror: source map line 2 boom")
            )
            fake.returncode = 1 if mode == "exit" else 0
            monkeypatch.setattr("sutradhara.rem_archive_cli.run_managed", fake)
            monkeypatch.setattr("sutradhara.archive_fanout.probe_share", lambda *a, **kw: True)
            with session_scope(engine) as session:
                before = [
                    (row.id, row.bundle_id)
                    for row in session.scalars(select(BundleMember).order_by(BundleMember.id))
                ]
                failure = None
                try:
                    flush_bundle(
                        session,
                        bundle_id=bundle_id,
                        backends=_backends_for(session, backend),
                        builder=RemArchiveBuilder(sys.executable),
                    )
                except Exception as exc:
                    failure = exc
                # This ordering pins the mutation's failure at member attribution.
                assert [
                    (row.id, row.bundle_id)
                    for row in session.scalars(select(BundleMember).order_by(BundleMember.id))
                ] == before, "no member attributed or quarantined"
                assert list(session.scalars(select(Bundle).where(Bundle.status == "held"))) == []
                assert list(session.scalars(select(BundleCopyWriteAttempt))) == []
                assert list(session.scalars(select(Copy))) == []
                assert type(failure) is RuntimeError
                if mode == "refused":
                    assert "\\n" in str(failure)
                    assert len(str(failure).splitlines()) == 1
                states.append((session.get(Bundle, bundle_id).status, type(failure)))
                assert backend._counter == 0
        finally:
            engine.dispose()
    assert states[0] == states[1]


@pytest.mark.parametrize("mode", ["plaintext", "encrypted", "refused", "exit", "member-refused"])
def test_build_timing(tmp_path, monkeypatch, mode):
    """T6: only fully accepted artifacts emit one event, with separate checksum timing."""
    fake = _RemBuild()
    if mode == "encrypted":
        builder, inputs = _encrypted_build(tmp_path, fake)
    else:
        builder, inputs = RemArchiveBuilder(sys.executable), _build_inputs(tmp_path)
    if mode == "refused":
        fake.change = lambda report, output: report.update(stored_digest="unused")
    elif mode == "exit":
        fake.returncode = 1
    elif mode == "member-refused":
        fake.change = lambda report, output: report["files"][0].update(size_bytes=12345)
    events = []
    monkeypatch.setattr("sutradhara.rem_archive_cli.run_managed", fake)
    monkeypatch.setattr(
        "sutradhara.archive_fanout.emit_structured_event",
        lambda name, **kw: events.append((name, kw)),
    )
    if mode in {"refused", "exit", "member-refused"}:
        with pytest.raises(ArchiveFanoutError if mode == "member-refused" else RuntimeError):
            builder.build(**inputs)
        assert events == []
        return
    artifact = builder.build(**inputs)
    assert len(events) == 1
    name, fields = events[0]
    assert name == "bundle_build_timing"
    assert set(fields) == {
        "bundle_id",
        "representation",
        "target_dir",
        "digest_source",
        "build_seconds",
        "checksum_seconds",
        "stored_size_bytes",
    }
    assert fields["bundle_id"] == inputs["bundle"].id
    assert fields["representation"] == inputs["representation"].value
    assert fields["target_dir"] == inputs["work_dir"].name
    assert fields["stored_size_bytes"] == artifact.artifact_path.stat().st_size
    assert isinstance(fields["build_seconds"], float)
    assert fields["build_seconds"] >= 0
    if mode == "encrypted":
        assert fields["digest_source"] == "reread"
        assert isinstance(fields["checksum_seconds"], float)
        assert fields["checksum_seconds"] >= 0
    else:
        assert fields["digest_source"] == "report"
        assert fields["checksum_seconds"] is None


def _worker_builder(monkeypatch, backend):
    """Use the real map builder in both job handlers and memory storage for the pools."""
    monkeypatch.setattr("sutradhara.backend.factory.backend_from_row", lambda row: backend)
    for handler in ("bundle_sweep", "bundle_repair"):
        monkeypatch.setattr(
            f"sutradhara.jobs.handlers.{handler}.make_archive_builder",
            lambda **kw: RemArchiveBuilder(sys.executable),
        )


def test_sweep_observations_unchanged(engine, tmp_path, monkeypatch):
    """T6: build timing leaves the sweep's single job observation unchanged."""
    bundle_id = _rba_seed(engine, tmp_path)
    backend, fake, events = _RbaBackend(), _RemBuild(), []
    _worker_builder(monkeypatch, backend)
    monkeypatch.setattr("sutradhara.rem_archive_cli.run_managed", fake)
    monkeypatch.setattr(
        "sutradhara.archive_fanout.emit_structured_event",
        lambda name, **kw: events.append((name, kw)),
    )
    with session_scope(engine) as session:
        job_id = submit(session, "bundle-sweep").id
    outcomes = JobWorker(engine, config=WorkerConfig(executor_workers=1)).drain()
    assert len(outcomes) == 1
    assert outcomes[0].result.ok, outcomes[0].result.detail
    with session_scope(engine) as session:
        assert session.get(Bundle, bundle_id).status == "sealed"
        attempt = session.scalars(select(JobAttempt).where(JobAttempt.job_id == job_id)).one()
        assert attempt.detail["observations"] == [
            {
                "reaped": [],
                "voided": [],
                "drained": [],
                "flushed": [bundle_id],
                "failed": [],
                "selected": [bundle_id],
                "failures": [],
            }
        ]
        assert len(list(session.scalars(select(Copy)))) == 2
    timings = [fields for name, fields in events if name == "bundle_build_timing"]
    assert len(timings) == len(fake.reports) == 2
    assert all(fields["digest_source"] == "report" for fields in timings)


def test_step1_old_version_resolves_new_unresolved_attempt(engine, tmp_path, monkeypatch):
    """T8: a killed write is adopted through unchanged lookup, using the report digest."""

    class Killed(BaseException):
        pass

    class KillAfterWrite(_RbaBackend):
        kill = True

        def write_object_to_pool(self, source, pool, **kwargs):
            record = super().write_object_to_pool(source, pool, **kwargs)
            if self.kill:
                self.kill = False
                raise Killed()
            return record

    bundle_id = _rba_seed(engine, tmp_path)
    backend, fake = KillAfterWrite(), _RemBuild()
    _worker_builder(monkeypatch, backend)
    monkeypatch.setattr("sutradhara.rem_archive_cli.run_managed", fake)
    monkeypatch.setattr("sutradhara.rem_archive_cli.sha256_file", _no_reread)
    with session_scope(engine) as session:
        job_id = submit(session, "bundle-sweep").id
    config = WorkerConfig(executor_workers=1)
    with pytest.raises(Killed):
        JobWorker(engine, config=config).drain()
    digest = bytes.fromhex(fake.reports[0]["stored_digest"])
    with session_scope(engine) as session:
        assert session.get(Bundle, bundle_id).status == "flushing"
        attempt, outcome = identity_attempts(
            session, bundle_id=bundle_id, pool_id="p-a", generation=0
        )[0]
        assert outcome is None
        assert attempt.digest == digest
        assert list(session.scalars(select(Copy))) == []
        assert session.get(Job, job_id).attempts == 1
    outcomes = JobWorker(engine, config=config).drain()
    assert outcomes[0].result.ok, outcomes[0].result.detail
    assert backend.calls == {"p-a": 1, "p-b": 1}
    with session_scope(engine) as session:
        assert session.get(Bundle, bundle_id).status == "sealed"
        assert session.get(Job, job_id).attempts == 2
        attempt, outcome = identity_attempts(
            session, bundle_id=bundle_id, pool_id="p-a", generation=0
        )[0]
        assert outcome == "landed"
        resolution = session.scalars(
            select(BundleCopyWriteResolution).where(
                BundleCopyWriteResolution.attempt_id == attempt.id
            )
        ).one()
        assert resolution.learned_by == "lookup"
        copy = session.get(Copy, resolution.copy_id)
        assert copy.integrity_hash == digest
        assert hashlib.sha256(backend.objects[copy.native_locator["object_id"]]).digest() == digest


def test_step1_old_version_reads_back_new_copy(engine, tmp_path, monkeypatch):
    """T9: the unchanged repair reader measures and verifies the new copy's digest."""
    bundle_id = _rba_seed(engine, tmp_path)
    backend, fake = _RbaBackend(), _RemBuild()
    _worker_builder(monkeypatch, backend)
    monkeypatch.setattr("sutradhara.rem_archive_cli.run_managed", fake)
    monkeypatch.setattr("sutradhara.rem_archive_cli.sha256_file", _no_reread)
    with session_scope(engine) as session:
        flush_bundle(
            session,
            bundle_id=bundle_id,
            backends=_backends(session, backend),
            builder=RemArchiveBuilder(sys.executable),
        )
        copies = list(session.scalars(select(Copy).order_by(Copy.id)))
        assert len(copies) == 2
        expected = {copy.id: copy.integrity_hash for copy in copies}
        assert all(digest.hex() == fake.reports[0]["stored_digest"] for digest in expected.values())
        before = {receipt.event_id for receipt in session.scalars(select(VerifyReceipt))}
        # A healthy measured copy needs no repair. Request a fresh measurement
        # through the existing suspect-copy lane, retaining its expected digest.
        for copy in copies:
            copy.health = CopyHealth.SUSPECT
        submit(session, "bundle-repair", {"bundle_id": bundle_id})
    outcomes = JobWorker(engine, config=WorkerConfig(executor_workers=1)).drain()
    assert outcomes[0].result.ok, outcomes[0].result.detail
    assert backend.calls == {"p-a": 1, "p-b": 1}
    assert len(fake.reports) == 2
    with session_scope(engine) as session:
        receipts = [
            row for row in session.scalars(select(VerifyReceipt)) if row.event_id not in before
        ]
        assert {row.copy_id for row in receipts} == set(expected)
        assert len(receipts) == len(expected)
        assert all(row.backend_ok and row.source == "fanout" for row in receipts)
        assert all(
            row.measured_digest == row.expected_digest == expected[row.copy_id] for row in receipts
        )
        for copy in session.scalars(select(Copy)):
            assert copy.health == CopyHealth.OK
            assert copy.last_measured_digest == copy.integrity_hash == expected[copy.id]
            assert (
                hashlib.sha256(backend.objects[copy.native_locator["object_id"]]).digest()
                == expected[copy.id]
            )


def test_step1_crash_after_attempt_old_version_resumes(engine, tmp_path, monkeypatch):
    """T10: old-mode repair resolves absence, rereads a rebuild and lands without conflict."""
    bundle_id = _rba_seed(engine, tmp_path)
    backend, fake = _RbaBackend("d2-absent"), _RemBuild()
    monkeypatch.setattr("sutradhara.rem_archive_cli.run_managed", fake)
    monkeypatch.setattr("sutradhara.rem_archive_cli.sha256_file", _no_reread)
    with session_scope(engine) as session:
        result = flush_bundle(
            session,
            bundle_id=bundle_id,
            backends=_backends(session, backend),
            builder=RemArchiveBuilder(sys.executable),
        )
        assert session.get(Bundle, bundle_id).status == "sealed"
        assert [
            outcome
            for _, outcome in identity_attempts(
                session, bundle_id=bundle_id, pool_id="p-b", generation=0
            )
        ] == [None]
        assert len(result.copy_ids) == 1
        attempt = session.scalars(
            select(BundleCopyWriteAttempt).where(BundleCopyWriteAttempt.pool_id == "p-b")
        ).one()
        assert attempt.digest.hex() == fake.reports[1]["stored_digest"]
    backend.mode = "ok"
    backend.reissue_after_absent = True
    rereads = []

    def checksum(path):
        rereads.append(path)
        return sha256_file(path)

    def previous_version_build(**kwargs):
        kwargs["use_report_digest"] = False
        return run_rem_archive_build(**kwargs)

    monkeypatch.setattr("sutradhara.rem_archive_cli.sha256_file", checksum)
    monkeypatch.setattr("sutradhara.archive_fanout.run_rem_archive_build", previous_version_build)
    result = _rba_repair(
        engine, bundle_id, backend, monkeypatch, builder=RemArchiveBuilder(sys.executable)
    )
    assert result.ok, result.detail
    assert len(rereads) == 1
    assert len(fake.reports) == 3
    assert backend.calls == {"p-a": 1, "p-b": 2}
    with session_scope(engine) as session:
        attempts = identity_attempts(session, bundle_id=bundle_id, pool_id="p-b", generation=0)
        assert [outcome for _, outcome in attempts] == ["not-landed", "landed"]
        resolution = session.scalars(
            select(BundleCopyWriteResolution).where(
                BundleCopyWriteResolution.attempt_id == attempts[0][0].id
            )
        ).one()
        assert resolution.learned_by == "lookup"
        copy = session.scalars(select(Copy).where(Copy.pool_id == "p-b")).one()
        digest = hashlib.sha256(backend.objects[copy.native_locator["object_id"]]).digest()
        assert copy.integrity_hash == attempts[1][0].digest == digest
        assert not list(
            session.scalars(
                select(BundleCopyWriteResolution).where(
                    BundleCopyWriteResolution.outcome == "conflict"
                )
            )
        )


def test_staged_bitflip_refused(engine, tmp_path, monkeypatch):
    """T11: canonical admission receives the report digest, exposing same-size corruption."""
    from tests.test_archive_flush_map import _WriteBackend

    class CanonicalAdmission(_WriteBackend):
        def __init__(self):
            super().__init__()
            self.expected = []
            self.actual = []

        def write_canonical_object_to_pool(
            self, source, pool, *, object_id, caller_object_id, content_sha256
        ):
            self.expected.append(content_sha256)
            actual = hashlib.sha256(Path(source).read_bytes()).digest()
            self.actual.append(actual)
            if actual != content_sha256:
                raise RuntimeError("canonical admission digest mismatch")
            return super().write_object_to_pool(
                source, pool, caller_object_id=caller_object_id, content_sha256=content_sha256
            )

        def write_object_to_pool(self, *args, **kwargs):
            raise AssertionError("must use the canonical hand-over")

    bundle_id, _ = _two_member_bundle(engine, tmp_path)
    backend = CanonicalAdmission()

    def bitflip(report, output):
        data = bytearray(output.read_bytes())
        data[0] ^= 1
        output.write_bytes(data)

    fake = _RemBuild(bitflip)
    monkeypatch.setattr("sutradhara.rem_archive_cli.run_managed", fake)
    with session_scope(engine) as session:
        flush_bundle(
            session,
            bundle_id=bundle_id,
            backends=_backends_for(session, backend),
            builder=RemArchiveBuilder(sys.executable),
        )
        attempt = session.scalars(select(BundleCopyWriteAttempt)).one()
        digest = bytes.fromhex(fake.reports[0]["stored_digest"])
        assert attempt.digest == digest
        assert backend.expected == [digest]
        assert backend.actual[0] != digest
        assert list(session.scalars(select(Copy))) == []


def _repair_from_copy(tmp_path, monkeypatch, request, mode):
    """Drive occurrence lineage through CLI enqueue, worker flush, and worker repair."""
    import datetime as dt

    from click.testing import CliRunner

    from sutradhara.catalog.models import IngestItem, Intake, LogicalAsset, SubmissionMember
    from sutradhara.catalog.types import CopyHealth, IntakeSourceKind, IntakeStatus
    from sutradhara.cli.main import cli
    from sutradhara.jobs.config import WorkerConfig
    from sutradhara.jobs.engine import submit
    from sutradhara.jobs.models import Job
    from sutradhara.jobs.worker import JobWorker
    from sutradhara_receive import bag_info_metadata, write_bagit_files
    from tests.key_helpers import make_test_key_registry
    from tests.test_archive_flush_map import _digest, _WriteBackend
    from tests.test_archive_flush_map import _install_class as _install_lineage_class

    source, deliveries = "copy", 1
    engine = make_engine(f"sqlite:///{tmp_path / 'lineage.db'}")
    create_all(engine)
    request.addfinalizer(engine.dispose)
    payload = b"identical originals"
    digest = _digest(payload)
    originals = {}
    with session_scope(engine) as session:
        _install_lineage_class(
            session, "lineage", pools=(("p1", "rem-object-v1"), ("p2", "rem-object-v1"))
        )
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
    fake = _RemBuild()
    monkeypatch.setattr("sutradhara.rem_archive_cli.run_managed", fake)
    _worker_builder(monkeypatch, backend)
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
    for path in originals:
        Path(path).unlink()
    refused.clear()
    fake.maps.clear()
    fake.reports.clear()
    monkeypatch.setattr("sutradhara.rem_archive_cli.sha256_file", _no_reread)
    if mode == "refused":
        fake.change = lambda report, output: report.update(out="other-build")
    elif mode == "exit":
        fake.returncode = 1
    with session_scope(engine) as session:
        attempts_before = {
            row.id
            for row in session.scalars(
                select(BundleCopyWriteAttempt).where(BundleCopyWriteAttempt.pool_id == "p2")
            )
        }
        copies_before = {
            row.id for row in session.scalars(select(Copy).where(Copy.pool_id == "p2"))
        }
        job_id = submit(session, "bundle-repair", {"bundle_id": bundle_id}).id
    outcomes = JobWorker(engine, config=WorkerConfig(executor_workers=1)).drain()
    assert len(outcomes) == 1
    result = outcomes[0].result
    with session_scope(engine) as session:
        new_attempts = [
            row
            for row in session.scalars(
                select(BundleCopyWriteAttempt).where(BundleCopyWriteAttempt.pool_id == "p2")
            )
            if row.id not in attempts_before
        ]
        new_copies = [
            row
            for row in session.scalars(select(Copy).where(Copy.pool_id == "p2"))
            if row.id not in copies_before
        ]
        if mode == "success":
            assert result.ok, result.detail
            assert len(new_attempts) == len(new_copies) == 1
            assert len(fake.reports) == 1
            digest = bytes.fromhex(fake.reports[0]["stored_digest"])
            assert new_attempts[0].digest == new_copies[0].integrity_hash == digest
            # The payload is gone from staging; the map records the extracted source.
            rows = [line.split("\t") for line in fake.maps[0].splitlines()[1:]]
            for path, ingest_id in expected.items():
                row = next(row for row in rows if row[0] == path)
                assert row[1] not in originals
                assert row[4] == ingest_id
        else:
            assert not result.ok
            assert new_attempts == new_copies == []
            if mode == "refused":
                assert "report refused: out" in result.detail
            else:
                assert "failed (exit 1)" in result.detail
        return result.ok, session.get(Job, job_id).status


def test_repair_from_tape_extracted_source(tmp_path, monkeypatch, request):
    """T4: repair trusts its own validated report; refusal follows an empty-stderr failure."""
    outcomes = {}
    for mode in ("success", "refused", "exit"):
        root = tmp_path / mode
        root.mkdir()
        with monkeypatch.context() as patch:
            outcomes[mode] = _repair_from_copy(root, patch, request, mode)
    assert outcomes["success"][0]
    assert outcomes["refused"] == outcomes["exit"]

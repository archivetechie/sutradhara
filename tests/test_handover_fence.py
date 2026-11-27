"""Hand-over lifecycle guards and the staging purge fence, including BASE proofs."""

from __future__ import annotations

import datetime as dt
import hashlib
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner
from sqlalchemy import Engine, select
from sqlalchemy.orm import Session

from sutradhara import retention
from sutradhara.backend.port import WitnessResult
from sutradhara.catalog.models import (
    ArtifactClassPolicyRecord,
    AssetLocator,
    Bundle,
    BundleMember,
    Copy,
    IngestItem,
    Intake,
    VerifyReceipt,
)
from sutradhara.catalog.session import create_all, locator_key, make_engine
from sutradhara.catalog.types import (
    CopyHealth,
    CopySource,
    RetentionState,
)
from sutradhara.cli.main import cli
from sutradhara.jobs.models import Job
from sutradhara.occurrence import obligated_member_name
from tests.bundle_group_helpers import bundle_kwargs
from tests.test_retention import _add_intake_with_item, _add_pool, _DeleteBackend


@pytest.fixture
def engine() -> Iterator[Engine]:
    engine = make_engine("sqlite:///:memory:")
    create_all(engine)
    yield engine
    engine.dispose()


def _seed(
    session: Session,
    tmp_path: Path,
    identifier: str = "delivery",
    *,
    obligated: bool = True,
    artifactclass: str = "original",
) -> tuple[Intake, IngestItem]:
    item = _add_intake_with_item(
        session, tmp_path, identifier, artifactclass=artifactclass, data=identifier.encode()
    )
    intake = session.get(Intake, identifier)
    assert intake is not None
    intake.handover_team_root = "/team" if obligated else None
    intake.skipped_count = 0
    session.flush()
    return intake, item


def _cover(
    session: Session,
    item: IngestItem,
    pool: Any,
    *,
    suffix: str = "",
    name: str | None = None,
    at: dt.datetime | None = None,
) -> Copy:
    identifier = f"bundle-{item.id}-{suffix}"
    member_name = name or obligated_member_name(item.intake_id, item.as_received_path)
    session.add(Bundle(id=identifier, **bundle_kwargs(seed=identifier), status="sealed"))
    session.flush()
    session.add(
        BundleMember(
            bundle_id=identifier,
            logical_asset_hash=item.logical_asset_hash,
            artifactclass=item.artifactclass,
            member_path=member_name,
            size_bytes=item.size_bytes,
            file_sha256=item.logical_asset_hash,
        )
    )
    digest = hashlib.sha256(identifier.encode()).digest()
    locator = {"object": identifier}
    copy = Copy(
        bundle_id=identifier,
        pool_id=pool.id,
        backend_id=pool.backend_id,
        native_locator=locator,
        native_locator_key=locator_key(locator),
        integrity_hash=digest,
        last_measured_digest=digest,
        last_measured_at=at or dt.datetime.now(dt.UTC),
        health=CopyHealth.OK,
        source=CopySource.INGEST,
    )
    session.add(copy)
    session.flush()
    copy.native_locator = {"object": identifier, "copy_id": copy.id}
    session.add(
        AssetLocator(
            logical_asset_hash=item.logical_asset_hash,
            pool_id=pool.id,
            copy_id=copy.id,
            bundle_id=identifier,
            native_locator=locator,
            member_path=member_name,
            representation="raw-bytes",
        )
    )
    session.add(
        VerifyReceipt(
            copy_id=copy.id,
            backend_id=pool.backend_id,
            expected_digest=digest,
            measured_digest=digest,
            backend_ok=True,
            source="fanout",
            execution_id=identifier,
            producer_process="test",
            at=at or dt.datetime.now(dt.UTC),
        )
    )
    session.flush()
    return copy


def _witnesses(
    monkeypatch: pytest.MonkeyPatch, *, confirmed: bool = True, backend_id: int | None = None
) -> list[int]:
    calls: list[int] = []

    class Witness(_DeleteBackend):
        def witness_copy(self, locator: dict[str, Any], *, expected_hash: bytes) -> WitnessResult:
            calls.append(locator["copy_id"])
            return WitnessResult(confirmed)

    monkeypatch.setattr(
        retention.factory,
        "backend_declares_retention_witness",
        lambda row: backend_id is None or row.id == backend_id,
    )
    monkeypatch.setattr(retention.factory, "backend_from_row", lambda row: Witness())
    return calls


@pytest.mark.parametrize("state", [RetentionState.HANDED_OVER, RetentionState.HANDOVER_UNRESOLVED])
@pytest.mark.parametrize("check", ["create", "clone", "master", "cloud", "audit", "witness"])
def test_new_states_pass_the_guards(
    engine: Engine,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    state: RetentionState,
    check: str,
) -> None:
    import json

    import sutradhara.cli.archive as archive_cli
    from sutradhara import arrangement
    from sutradhara.catalog.models import LogicalAsset
    from sutradhara.jobs.handlers.cloud_blob import handle_cloud_blob
    from sutradhara.jobs.registry import JobContext

    calls = _witnesses(monkeypatch)
    with Session(engine) as session:
        pool = _add_pool(session, artifactclass="original", pool_id="a")
        intake, item = _seed(session, tmp_path)
        _cover(session, item, pool)
        original = arrangement.create_from_intake(session, intake.intake_id, label="original")
        intake.retention_state = state
        session.flush()
        if check == "create":
            with pytest.raises(arrangement.ArrangementError, match=str(state)):
                arrangement.create_from_intake(session, intake.intake_id, label="new")
        elif check == "clone":
            with pytest.raises(arrangement.ArrangementError, match=str(state)):
                arrangement.create_from_arrangement(session, original.id, label="new")
        elif check == "master":
            with pytest.raises(arrangement.ArrangementError, match=str(state)):
                arrangement._validate_live_master(session, item)
        elif check == "cloud":
            job = Job(kind="cloud-blob", params={"intake_id": intake.intake_id})
            session.add(job)
            session.flush()
            result = handle_cloud_blob(JobContext(session=session, job=job))
            assert result.step_state["cloud_blob"]["kind"] == "skipped-retention-state"
        elif check == "witness":
            retention.retention_status(session, intake)
            assert calls == []
        else:
            session.add(
                ArtifactClassPolicyRecord(
                    artifactclass="original",
                    ruleset="keep-all",
                    expect="messy",
                    target_bytes=1000,
                    max_age_seconds=3600,
                    restore_preference=[],
                    min_copies=1,
                    min_impl_families=1,
                )
            )
            digest = hashlib.sha256(b"missing").digest()
            session.add(LogicalAsset(content_sha256=digest, size_bytes=7))
            session.flush()
            session.add(
                IngestItem(
                    intake_id=intake.intake_id,
                    logical_asset_hash=digest,
                    as_received_path="missing",
                    virtual_path="missing",
                    artifactclass="original",
                    size_bytes=7,
                )
            )
            session.commit()
            monkeypatch.setattr(archive_cli, "make_read_only_engine", lambda: engine)
            # The CLI owns its engine; keep this fixture alive after that close.
            monkeypatch.setattr(engine, "dispose", lambda: None)
            output = tmp_path / "audit.json"
            result = CliRunner().invoke(
                cli, ["archive", "predicate-audit", "--output", str(output)]
            )
            assert result.exit_code == 0, result.output
            report = json.loads(output.read_text())
            assert [row["intake_id"] for row in report["affected_intakes"]] == ["delivery"]


def test_purge_fence(engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import json

    import sutradhara.cli.retention as retention_cli
    from sutradhara.catalog.models import ArtifactClassPool, RetentionEvent

    monkeypatch.setenv("SUTRADHARA_RETENTION_LANDING_ROOTS", str(tmp_path))
    monkeypatch.setenv("SUTRADHARA_RETENTION_TOMBSTONE_ROOT", str(tmp_path / ".tombstones"))
    calls = _witnesses(monkeypatch)
    with Session(engine) as session:
        pool = _add_pool(session, artifactclass="original", pool_id="a")
        intake, item = _seed(session, tmp_path)
        copy = _cover(session, item, pool)
        copy_id = copy.id
        intake.retention_state = RetentionState.RELEASED
        intake.released_at = dt.datetime.now(dt.UTC) - dt.timedelta(days=31)
        intake.release_policy_fingerprint = retention._policy_fingerprint(session, (item,))
        session.add(
            ArtifactClassPolicyRecord(
                artifactclass="original",
                ruleset="keep-all",
                expect="messy",
                target_bytes=1000,
                max_age_seconds=3600,
                restore_preference=[],
                min_copies=1,
                min_impl_families=1,
                handover_team_root="/team",
                handover_name_rule="label-or-id",
            )
        )
        root = Path(intake.manifest_path).parent
        session.commit()
        result = retention.sweep_staging(session, "delivery", actor="test")
        assert root.exists(), "direct sweep keeps staging"
        assert result.reason == "handover-obligation"
        assert (
            session.scalar(
                select(RetentionEvent.event_id).where(RetentionEvent.action == "purge_attempted")
            )
            is None
        )
    monkeypatch.setattr(retention_cli, "make_engine", lambda: engine)
    monkeypatch.setattr(retention_cli, "_export_after_mutation", lambda engine: None)
    runner = CliRunner()
    for args in ([], ["--intake", "delivery"]):
        result = runner.invoke(cli, ["retention", "sweep-staging", "--json", *args])
        assert result.exit_code == 2, result.output
        assert root.exists()
        payload = json.loads(result.output)
        if args:
            assert payload["candidate_count"] == 0
            assert payload["holds"] == [
                {"intake_id": "delivery", "reasons": ["handover-obligation"]}
            ]
    with Session(engine) as session:
        calls.clear()
        assert retention.purge_status(session, "delivery").status == "not-applicable"
        assert calls == []
    result = runner.invoke(cli, ["retention", "status", "--intake", "delivery", "--json"])
    assert result.exit_code == 0, result.output
    assert json.loads(result.output)["purge_status"]["status"] == "not-applicable"
    assert calls == [copy_id]
    monkeypatch.setenv("SUTRADHARA_RETENTION_JOURNAL_DIR", str(tmp_path / "journal"))
    result = runner.invoke(cli, ["retention", "sitrep"])
    assert result.exit_code == 0, result.output
    assert "delivery" not in result.output
    with Session(engine) as session:
        policy = session.get(ArtifactClassPolicyRecord, "original")
        policy.handover_team_root = policy.handover_name_rule = None
        session.scalar(select(ArtifactClassPool)).active = False
        session.commit()
        result = retention.sweep_staging(session, "delivery", actor="test")
        assert result.reason == "handover-obligation"
        assert root.exists()
        batch = retention.sweep_staging_batch(session, actor="test", intake_id="delivery")
        assert batch.candidate_count == 0
        assert batch.holds == (retention.BatchHold("delivery", ("handover-obligation",)),)
        assert (
            session.scalar(
                select(RetentionEvent.event_id).where(RetentionEvent.action == "purge_attempted")
            )
            is None
        )

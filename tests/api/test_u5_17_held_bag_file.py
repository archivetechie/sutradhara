"""Held bag files in the catalogue journey, including recovery through catch-up."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner
from fastapi.testclient import TestClient
from sqlalchemy import Engine, event, select
from sqlalchemy.orm import Session

from sutradhara.archive_enqueue import enqueue_intake_batch
from sutradhara.archive_fanout import flush_bundle
from sutradhara.catalog.models import (
    ArtifactClassPolicyRecord,
    Bundle,
    BundleMember,
    IngestItem,
    Intake,
    Pool,
)
from sutradhara.catalog.session import session_scope
from sutradhara.catalog.types import CopyHealth, RetentionState
from sutradhara.cli.main import cli
from sutradhara.delivery_bag import held_bag_files_for_intakes
from sutradhara.jobs.reconcilers.derivation import make_target_key
from tests.api.conftest import make_api_app
from tests.api.test_delivery_journey import JOURNEY_KEYS, TEXT, TIMES, _both, _event
from tests.api.test_u3_s4_journey_filter import _get, _ids
from tests.test_archive_enqueue import (
    _C2_TAG_FILES,
    _c2_cli_catalog,
    _c2_register_bag,
    _install_class,
)
from tests.test_archive_flush_map import _backends_for, _FailingBuilder, _WriteBackend
from tests.test_delivery_bag import _catch_up
from tests.test_occurrence_coverage import _copy, _member
from tests.test_retention import _add_condition

INFO = "bag-info.txt"
BAGIT = "bagit.txt"
VIDEO = "pre-archive-backup"
FILTER = "?journey_stage=needs_attention"


@dataclass
class _Page:
    engine: Engine
    root: Path
    client: TestClient
    backend: _WriteBackend = field(default_factory=_WriteBackend)
    holds: dict[str, str] = field(default_factory=dict)


@pytest.fixture
def page(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[_Page]:
    engine = _c2_cli_catalog(tmp_path, monkeypatch, target=10000)  # type: ignore[no-untyped-call]
    monkeypatch.setattr("sutradhara.archive_fanout.probe_share", lambda *a, **kw: True)
    with session_scope(engine) as session:
        policy = session.get(ArtifactClassPolicyRecord, "photos")
        assert policy is not None
        policy.min_copies = 1
    with TestClient(make_api_app(engine)) as client:
        yield _Page(engine, tmp_path, client)
    engine.dispose()


def _flush(page: _Page, bundle_id: str, failures: tuple[str, ...] = ()) -> None:
    builder = _FailingBuilder(
        [
            f"rem archive build failed: streamed data hash for {path} does not match spec"
            for path in failures
        ]
    )
    with session_scope(page.engine) as session:
        flush_bundle(
            session,
            bundle_id=bundle_id,
            backends=_backends_for(session, page.backend),
            builder=builder,
        )
    with session_scope(page.engine) as session:
        sealed = session.get(Bundle, bundle_id)
        assert sealed is not None
        assert sealed.status == "sealed"
        (copy,) = sealed.copies
        assert copy.health == CopyHealth.OK
        assert copy.deleted_at is None


def _split(page: _Page, identifier: str, *failures: str, video: bool = False) -> None:
    name = "done.mov" if video else "member.bin"
    data = b"v" * 2_000_000 if video else identifier.encode()
    _c2_register_bag(  # type: ignore[no-untyped-call]
        page.engine,
        page.root / identifier,
        {name: data},
        artifactclass=VIDEO if video else "photos",
    )
    with session_scope(page.engine) as session:
        enqueue_intake_batch(session, intake_id=identifier)
        bundle_id = session.scalars(select(Bundle.id).where(Bundle.status == "open")).one()
    paths = tuple(f"{identifier}/{file}" for file in failures)
    _flush(page, bundle_id, paths)
    with session_scope(page.engine) as session:
        held = session.scalars(
            select(Bundle).join(BundleMember).where(BundleMember.member_path == paths[0])
        ).one()
        assert held.status == "held"
        assert held.member_count == len(paths)
        page.holds[identifier] = held.id
        rows = list(
            session.scalars(
                select(BundleMember).where(BundleMember.bundle_id.in_((bundle_id, held.id)))
            )
        )
        assert {row.member_path for row in rows if row.bundle_id == held.id} == set(paths)
        expected = {f"{identifier}/{file}" for file in (*_C2_TAG_FILES, f"data/{name}")}
        assert {row.member_path for row in rows if row.bundle_id == bundle_id} == expected - set(
            paths
        )
        for row in rows:
            marker = (row.source_metadata or {}).get("delivery_tag")
            file = row.member_path.removeprefix(f"{identifier}/")
            assert marker == (
                None if file == f"data/{name}" else {"intake_id": identifier, "file": file}
            )


def _handover(session: Session, identifier: str) -> Intake:
    intake = session.get(Intake, identifier)
    assert intake is not None
    intake.retention_state = RetentionState.HANDED_OVER
    _event(session, intake, detail={"destination_path": f"/team/{identifier}", "outcome": "moved"})
    return intake


@pytest.fixture
def mixed(page: _Page) -> _Page:
    _split(page, "one", INFO)
    _split(page, "two", BAGIT, INFO)
    _split(page, "other", INFO)
    _split(page, "original", "data/member.bin")
    with session_scope(page.engine) as session:
        _handover(session, "one")
        _handover(session, "two")
        other = session.get(Intake, "other")
        assert other is not None
        other.retention_state = RetentionState.HANDOVER_UNRESOLVED
    return page


def _evidence(row: dict[str, Any], *, handed_over: bool = True) -> None:
    assert row["archived"] is True
    assert row["archive_state"] == "complete"
    assert row["source_release_safe"] is handed_over
    assert row["source_paths"] == []
    assert row["source_label"] is None
    assert row["tape_media_ids"]
    history = {event["kind"]: event["at"] for event in row["history"]}
    assert history["checked"] == row["registered_at"]
    assert history["batched"]
    for key in ("tape_written", "tape_checked"):
        assert row[f"{key}_at"]
        assert history[key] == row[f"{key}_at"]
    if handed_over:
        assert row["handed_over_at"] == history["handed_over"] == TIMES[5].isoformat()
        assert row["handover_path"] == f"team/{row['intake_id']}"
    else:
        assert "handed_over" not in history
        assert row["handed_over_at"] is row["handover_path"] is None


def _alert(row: dict[str, Any], *, handed_over: bool = True) -> None:
    names = [INFO, BAGIT] if row["intake_id"] == "two" else [INFO]
    reason = (
        "2 bag files of this delivery could not be written to tape: bag-info.txt, bagit.txt."
        if len(names) == 2
        else "1 bag file of this delivery could not be written to tape: bag-info.txt."
    )
    assert (row["journey_stage"], row["attention"]) == (
        "needs_attention",
        {
            "code": "bag_file_held",
            "holds": [],
            "bag_files": names,
            "reason": reason,
            "next_action": "Ask the archive administrator to write the delivery's bag files to tape again.",
        },
    )
    for key in ("stage_started_at", "stage_due_at", "stage_detail", "copy_index", "copy_count"):
        assert row[key] is None
    _evidence(row, handed_over=handed_over)


def _primary(row: dict[str, Any], code: str) -> None:
    reason, action = TEXT[code]
    assert row["journey_stage"] == "needs_attention"
    assert row["attention"] == {"code": code, "reason": reason, "next_action": action, "holds": []}


def _abort(page: _Page, identifier: str) -> None:
    bundle_id = page.holds[identifier]
    result = CliRunner().invoke(
        cli,
        [
            "archive",
            "review",
            bundle_id,
            "--action",
            "abort",
            "--who",
            "tester",
            "--why",
            "retry bag files separately",
        ],
    )
    assert result.exit_code == 0, result.output
    with session_scope(page.engine) as session:
        bundle = session.get(Bundle, bundle_id)
        assert bundle is not None
        assert bundle.status == "aborted"


def test_held_bag_files_for_intakes(mixed: _Page) -> None:
    with session_scope(mixed.engine) as session:

        def read(*ids: str) -> dict[str, list[str]]:
            session.flush()
            statements: list[str] = []

            def count(_conn: Any, _cursor: Any, statement: str, *_args: Any) -> None:
                statements.append(statement)

            event.listen(mixed.engine, "before_cursor_execute", count)
            try:
                result = held_bag_files_for_intakes(session, ids)
            finally:
                event.remove(mixed.engine, "before_cursor_execute", count)
            assert len(statements) == (1 if ids else 0)
            if ids:
                assert statements[0].startswith("SELECT")
            return result

        missing = {"one": [INFO], "two": [INFO, BAGIT]}
        assert read() == {}
        assert read("two") == {"two": [INFO, BAGIT]}
        assert read("one", "two", "original", "unknown") == missing
        assert read("other") == {"other": [INFO]}

        pool = session.scalars(select(Pool)).one()
        policy = session.scalars(select(ArtifactClassPolicyRecord)).one()
        policy.min_copies = 3
        item = session.scalars(select(IngestItem).where(IngestItem.intake_id == "two")).one()

        def tag(name: str, status: str) -> BundleMember:
            # Use a different digest from the held tag. Only the marked path matters.
            member = _member(session, item, name=f"two/{name}", status=status)
            member.source_metadata = {"delivery_tag": {"intake_id": "two", "file": name}}
            return member

        tag(INFO, "aborted")
        assert read("one", "two", "two") == missing
        unmarked = _member(session, item, name=f"two/{INFO}")
        _copy(session, unmarked, pool)
        assert read("one", "two") == missing
        replacement = tag(INFO, "sealed")
        assert read("one", "two") == missing
        copy = _copy(session, replacement, pool)
        copy.last_measured_digest = copy.last_measured_at = None
        copy.pool_id = None
        for status in ("open", "flushing", "void"):
            replacement.bundle.status = status
            assert read("one", "two") == missing
        replacement.bundle.status = "sealed"
        copy.health = CopyHealth.SUSPECT
        assert read("one", "two") == missing
        copy.health = CopyHealth.OK
        copy.deleted_at = TIMES[5]
        assert read("one", "two") == missing
        copy.deleted_at = None
        assert read("one", "two") == {"one": [INFO], "two": [BAGIT]}
        _copy(session, tag(BAGIT, "sealed"), pool)
        assert read("one", "two") == {"one": [INFO]}
        copy.health = CopyHealth.SUSPECT
        assert read("one", "two") == {"one": [INFO], "two": [INFO]}


def test_handed_over_bag_file(mixed: _Page) -> None:
    _alert(_both(mixed.client, "one", observe=True))


def test_attention_filter_and_total(mixed: _Page) -> None:
    body = _get(mixed.client, FILTER)
    assert (set(_ids(body)), body["total"]) == ({"one", "two", "other", "original"}, 4)
    assert body["truncated"] is False
    for row in body["intakes"]:
        identifier = row["intake_id"]
        full = _both(mixed.client, identifier)
        assert {key: row[key] for key in JOURNEY_KEYS} == {key: full[key] for key in JOURNEY_KEYS}
        if identifier in ("one", "two"):
            _alert(row)
    limited = _get(mixed.client, FILTER + "&limit=1")
    assert _ids(limited) == _ids(body)[:1]
    assert limited["total"] == 4
    assert limited["truncated"] is True


def test_aborted_bag_file(mixed: _Page) -> None:
    _abort(mixed, "one")
    _alert(_both(mixed.client, "one", observe=True))


def _recovered(page: _Page) -> None:
    for identifier in ("one", "two"):
        row = _both(page.client, identifier)
        assert (row["journey_stage"], row["attention"]) == ("done", None)
        _evidence(row)
    body = _get(page.client, FILTER)
    assert set(_ids(body)) == {"other", "original"}
    assert body["total"] == 2


def test_bag_catch_up_clears_on_seal(mixed: _Page, monkeypatch: pytest.MonkeyPatch) -> None:
    _abort(mixed, "one")
    with session_scope(mixed.engine) as session:
        before = set(session.scalars(select(Bundle.id)))
    for args in ((), ("--apply",)):
        result = _catch_up(mixed.root, monkeypatch, *args)  # type: ignore[no-untyped-call]
        assert result.exit_code == 0, result.output
        for identifier in ("one", "two"):
            assert f"{identifier} pool shared-pool: uncovered:" in result.output
        with session_scope(mixed.engine) as session:
            added = set(session.scalars(select(Bundle.id))) - before
            if not args:
                assert not added
    (batch,) = added
    with session_scope(mixed.engine) as session:
        assert session.scalars(select(Bundle.id).where(Bundle.status == "open")).one() == batch
    _alert(_both(mixed.client, "two", observe=True))
    _alert(_both(mixed.client, "one", observe=True))
    _flush(mixed, batch)
    with session_scope(mixed.engine) as session:
        hold = session.get(Bundle, mixed.holds["two"])
        assert hold is not None
        assert hold.status == "held"
    _recovered(mixed)
    _abort(mixed, "two")
    _recovered(mixed)


def test_existing_attention_wins(mixed: _Page) -> None:
    _primary(_both(mixed.client, "other"), "handover_unresolved")
    _alert(_both(mixed.client, "one", observe=True))


def test_held_original_stays_for_review(mixed: _Page) -> None:
    _primary(_both(mixed.client, "original"), "held_for_review")
    _alert(_both(mixed.client, "one", observe=True))


def test_two_bag_files(mixed: _Page) -> None:
    _alert(_both(mixed.client, "two", observe=True))


@pytest.fixture
def movie(page: _Page) -> _Page:
    with session_scope(page.engine) as session:
        policy = _install_class(session, VIDEO, ruleset="", target_bytes=10_000_000)
        policy.handover_team_root = "/team"
        policy.handover_name_rule = "label-or-id"
        policy.min_copies = 1
    _split(page, "movie", INFO, video=True)
    return page


def test_bag_file_beats_preview_overlay(movie: _Page) -> None:
    with session_scope(movie.engine) as session:
        intake = _handover(session, "movie")
        intake.requested_profile = "seg-preview"
        item_id = session.scalars(
            select(IngestItem.id).where(IngestItem.intake_id == "movie")
        ).one()
        _add_condition(session, make_target_key(item_id, "transcode"), "blocked")
    _alert(_both(movie.client, "movie", observe=True))


def test_bag_file_before_handover(movie: _Page) -> None:
    _alert(_both(movie.client, "movie", observe=True), handed_over=False)

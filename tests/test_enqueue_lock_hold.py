"""Held enqueue lock-boundary regressions on independent SQLite connections."""

from __future__ import annotations

import logging
import sqlite3

import pytest
from sqlalchemy import select
from sqlalchemy.orm import Session

from sutradhara import archive_enqueue as enqueue
from sutradhara.catalog.models import ArtifactClassPolicyRecord, BundleMember, IngestItem, Intake
from sutradhara.catalog.session import session_scope
from tests.test_archive_enqueue import (
    _c2_cli_catalog,
    _c2_register_bag,
    _c2_tag_names,
    _install_class,
    _ScanBoundary,
)


@pytest.fixture
def held(tmp_path, monkeypatch):
    engine = _c2_cli_catalog(tmp_path, monkeypatch, target=1 << 30)
    _c2_register_bag(engine, tmp_path / "delivery", {"a.bin": b"alpha", "b.bin": b"beta"})
    try:
        yield engine
    finally:
        engine.dispose()


def _write_during_scan(engine, sql, parameters):
    """Use a separate connection with no busy wait; a real commit is required."""
    with sqlite3.connect(engine.url.database, timeout=0) as writer:
        writer.execute(sql, parameters)


def _names(engine):
    with Session(engine) as session:
        return sorted(session.scalars(select(BundleMember.member_path)))


def test_t1_writer_commits_during_scan(held, monkeypatch):
    calls = []

    def scan(**kwargs):
        try:
            _write_during_scan(
                held, "UPDATE intake SET operator = ? WHERE intake_id = ?", ("T1", "delivery")
            )
        except sqlite3.OperationalError as exc:
            pytest.fail(f"second connection could not commit during scan: {exc}")
        calls.append(kwargs)
        return {"clusters": [], "exclusions": []}

    monkeypatch.setattr(enqueue, "run_rem_archive_scan", scan)
    with Session(held) as session:
        assert enqueue.enqueue_held_deliveries(session) == ["delivery"]
    assert len(calls) == 1
    with Session(held) as session:
        assert session.get(Intake, "delivery").operator == "T1"
    assert len(_names(held)) == 6


def test_t2_ruleset_change_repeats_scan(held, monkeypatch, caplog):
    caplog.set_level(logging.INFO, logger=enqueue.__name__)
    calls = []

    def scan(**kwargs):
        calls.append(kwargs["ruleset"])
        if len(calls) == 1:
            try:
                _write_during_scan(
                    held,
                    "UPDATE artifactclass_policy SET ruleset = ? WHERE artifactclass = ?",
                    ("changed", "photos"),
                )
            except sqlite3.OperationalError as exc:
                pytest.fail(f"ruleset writer could not commit during prepared scan: {exc}")
        return {"clusters": [], "exclusions": []}

    monkeypatch.setattr(enqueue, "run_rem_archive_scan", scan)
    with Session(held) as session:
        assert enqueue.enqueue_held_deliveries(session) == ["delivery"]
    assert calls == [None, "changed"]
    assert _names(held) == sorted(
        ["delivery/data/a.bin", "delivery/data/b.bin", *_c2_tag_names("delivery")]
    )
    visits = [r for r in caplog.records if "held enqueue fallback" in r.message]
    assert len(visits) == 1
    assert "ruleset" in visits[0].message
    assert any("held enqueue summary" in r.message and "1" in r.message for r in caplog.records)


def test_t2_retention_changes_skip_and_next_pass_visits(held, monkeypatch, caplog):
    caplog.set_level(logging.INFO, logger=enqueue.__name__)

    def scan(**_kwargs):
        _write_during_scan(
            held,
            "UPDATE intake SET retention_state = ? WHERE intake_id = ?",
            ("released", "delivery"),
        )
        # A speculative failure must not surface for an ineligible delivery.
        raise OSError("unused scan failure")

    monkeypatch.setattr(enqueue, "run_rem_archive_scan", scan)
    with Session(held) as session:
        assert enqueue.enqueue_held_deliveries(session) == []
        assert not session.connection().connection.driver_connection.in_transaction
        assert not any("held_enqueue" in str(key) for key in session.info)
    assert _names(held) == []
    visits = [r for r in caplog.records if "held enqueue fallback" in r.message]
    assert len(visits) == 1
    assert "ineligible" in visits[0].message
    assert "unconsumed" in visits[0].message
    _write_during_scan(
        held,
        "UPDATE intake SET retention_state = ? WHERE intake_id = ?",
        ("held", "delivery"),
    )
    monkeypatch.setattr(enqueue, "run_rem_archive_scan", _ScanBoundary())
    with Session(held) as session:
        assert enqueue.enqueue_held_deliveries(session) == ["delivery"]
    assert len(_names(held)) == 6


def test_t5_summary_counts_visits_on_exception(tmp_path, monkeypatch, caplog):
    caplog.set_level(logging.INFO, logger=enqueue.__name__)
    engine = _c2_cli_catalog(tmp_path, monkeypatch, target=1 << 30)
    for identifier in ("a-stale", "b-ineligible", "c-error"):
        _c2_register_bag(engine, tmp_path / identifier, {"a.bin": identifier.encode()})
    calls = []
    failure = OSError("scan failure, same object")

    def scan(**kwargs):
        identifier = kwargs["inputs"][0].parent.name
        calls.append((identifier, kwargs["ruleset"]))
        if identifier == "a-stale" and kwargs["ruleset"] is None:
            _write_during_scan(
                engine,
                "UPDATE artifactclass_policy SET ruleset = ? WHERE artifactclass = ?",
                ("changed", "photos"),
            )
        elif identifier == "b-ineligible":
            _write_during_scan(
                engine,
                "UPDATE intake SET retention_state = ? WHERE intake_id = ?",
                ("released", identifier),
            )
        elif identifier == "c-error":
            raise failure
        return {"clusters": [], "exclusions": []}

    monkeypatch.setattr(enqueue, "run_rem_archive_scan", scan)
    try:
        with Session(engine) as session:
            with pytest.raises(OSError, match="scan failure, same object") as caught:
                enqueue.enqueue_held_deliveries(session)
            assert caught.value is failure
            assert not any("held_enqueue" in str(key) for key in session.info)
        visits = [r for r in caplog.records if "held enqueue fallback" in r.message]
        # Count stale and unconsumed visits once each, including on an
        # exceptional exit. A consumed speculative exception is not fallback.
        assert len(visits) == 2
        assert "ruleset" in visits[0].message
        assert "ineligible" in visits[1].message
        summaries = [r.message for r in caplog.records if "held enqueue summary" in r.message]
        assert summaries == ["held enqueue summary fallback_visits=2"]
        assert calls == [
            ("a-stale", None),
            ("a-stale", "changed"),
            ("b-ineligible", "changed"),
            ("c-error", "changed"),
        ]
    finally:
        engine.dispose()


def test_t4_exact_mixed_policy_refusal(held, tmp_path, monkeypatch):
    from sutradhara.archive_bundle import BundleStateError

    with Session(held) as session:
        assert enqueue.enqueue_held_deliveries(session) == ["delivery"]
    with session_scope(held) as session:
        _install_class(session, "unpaired", ruleset="", target_bytes=1 << 30)
    _c2_register_bag(held, tmp_path / "mixed", {"c.bin": b"unpaired"}, artifactclass="unpaired")
    with Session(held) as session:
        with pytest.raises(BundleStateError) as caught:
            enqueue.enqueue_held_deliveries(session)
        assert (
            str(caught.value) == "hand-over bundle group contains a class without the policy pair"
        )
    assert not any(name.startswith("mixed/") for name in _names(held))


def test_cli_stdout_unchanged(held, tmp_path, monkeypatch):
    from click.testing import CliRunner

    from sutradhara.cli.main import cli

    monkeypatch.setenv("SUTRA_ENQUEUE_LOCK_PATH", str(tmp_path / "enqueue.lock"))
    result = CliRunner().invoke(cli, ["archive", "enqueue-held"])
    assert result.exit_code == 0, repr(result.exception)
    assert result.stdout == "delivery\n"


def test_direct_intake_does_not_prepare(held, monkeypatch):
    calls = []
    with Session(held) as session:

        def scan(**_kwargs):
            calls.append(session.connection().connection.driver_connection.in_transaction)
            return {"clusters": [], "exclusions": []}

        monkeypatch.setattr(enqueue, "run_rem_archive_scan", scan)
        enqueue.enqueue_intake_batch(session, intake_id="delivery")
        assert calls == [True]


def test_existing_driver_transaction_disables_preparation(held, monkeypatch, caplog):
    from sqlalchemy import update

    caplog.set_level(logging.INFO, logger=enqueue.__name__)
    with Session(held) as session:
        session.execute(update(Intake).values(operator="caller-owned"))
        calls = []

        def scan(**_kwargs):
            calls.append(session.connection().connection.driver_connection.in_transaction)
            return {"clusters": [], "exclusions": []}

        monkeypatch.setattr(enqueue, "run_rem_archive_scan", scan)
        assert enqueue.enqueue_held_deliveries(session) == ["delivery"]
        assert calls == [True]
    assert "driver transaction" in caplog.text


def test_preparation_does_not_replace_retained_policy(held, monkeypatch, caplog):
    caplog.set_level(logging.INFO, logger=enqueue.__name__)
    with Session(held) as session:
        retained = session.get(ArtifactClassPolicyRecord, "photos")
        _write_during_scan(
            held,
            "UPDATE artifactclass_policy SET ruleset = ? WHERE artifactclass = ?",
            ("fresh-column-value", "photos"),
        )
        calls = []

        def scan(**kwargs):
            calls.append(kwargs["ruleset"])
            if len(calls) == 1:
                assert retained.ruleset == ""
                assert list(session.identity_map.values()) == [retained]
            return {"clusters": [], "exclusions": []}

        monkeypatch.setattr(enqueue, "run_rem_archive_scan", scan)
        assert enqueue.enqueue_held_deliveries(session) == ["delivery"]
        assert calls == ["fresh-column-value", None]
    assert "ruleset differed" in caplog.text


def test_prepared_class_completed_by_second_writer(held, monkeypatch, caplog):
    caplog.set_level(logging.INFO, logger=enqueue.__name__)
    calls = []
    failure = OSError("speculative failure for completed class")

    def scan(**_kwargs):
        calls.append(True)
        if len(calls) == 1:
            with Session(held) as writer:
                enqueue.enqueue_intake_batch(writer, intake_id="delivery")
                writer.commit()
            raise failure
        return {"clusters": [], "exclusions": []}

    monkeypatch.setattr(enqueue, "run_rem_archive_scan", scan)
    with Session(held) as session:
        assert enqueue.enqueue_held_deliveries(session) == ["delivery"]
    assert len(calls) == 2
    assert len(_names(held)) == 6
    visits = [r for r in caplog.records if "held enqueue fallback" in r.message]
    assert len(visits) == 1
    assert "class complete" in visits[0].message


def test_t3_batch_query_counts_and_base_membership(tmp_path, monkeypatch):
    from tests.test_enqueue_lock_profile import _profile

    result = _profile(tmp_path / "small", monkeypatch, count=3, sizes=[1024], label="query-inputs")
    assert result["snapshot"] == [
        {
            "marked": False,
            "names": sorted(
                [f"delivery-0/data/{i:05d}.bin" for i in range(3)]
                + list(_c2_tag_names("delivery-0"))
            ),
        }
    ]
    counts = result["holds"][0]["queries"]
    assert (counts.get("group_policy", 0), counts.get("occupant", 0)) == (1, 0), counts


@pytest.mark.parametrize("retry", [False, True])
def test_missing_proof_spent_before_retry_or_repeated_use(held, monkeypatch, retry):
    from sqlalchemy import event
    from sqlalchemy.exc import IntegrityError

    from tests.test_enqueue_lock_profile import _query_kind

    actual_stage = enqueue.stage_and_enqueue_artifact
    counts = []
    members = []
    injected = []

    def before(_conn, _cursor, statement, _parameters, _context, _many):
        if members and _query_kind(statement) == "occupant":
            counts.append(members[-1])

    def stage(session, **kwargs):
        members.append(kwargs["member_path"])
        try:
            first = actual_stage(session, **kwargs)
            if not retry:
                again = actual_stage(session, **kwargs)
                assert again.bundle_id == first.bundle_id
                assert again.stored_member_path == first.stored_member_path
            return first
        finally:
            members.pop()

    event.listen(held, "before_cursor_execute", before)
    monkeypatch.setattr(enqueue, "stage_and_enqueue_artifact", stage)
    try:
        with Session(held) as session:
            actual_flush = session.flush

            def flush(*args, **kwargs):
                pending = next((row for row in session.new if isinstance(row, BundleMember)), None)
                if retry and pending is not None and not injected:
                    injected.append(pending.member_path)
                    raise IntegrityError("injected insertion failure", {}, sqlite3.IntegrityError())
                return actual_flush(*args, **kwargs)

            monkeypatch.setattr(session, "flush", flush)
            assert enqueue.enqueue_held_deliveries(session) == ["delivery"]
            assert not any("sutradhara.enqueue" in str(key) for key in session.info)
        if retry:
            assert injected == ["delivery/data/a.bin"]
            assert counts == ["delivery/data/a.bin"]
        else:
            assert counts == ["delivery/data/a.bin", "delivery/data/b.bin"]
        assert len(_names(held)) == 6
    finally:
        event.remove(held, "before_cursor_execute", before)


def test_batch_scope_ends_on_error_and_between_deliveries(held, tmp_path, monkeypatch):
    from sqlalchemy import event

    from tests.test_enqueue_lock_profile import _query_kind

    _c2_register_bag(held, tmp_path / "z-next", {"c.bin": b"next"})
    actual_stage = enqueue.stage_and_enqueue_artifact
    active = []
    checks = []

    def before(_conn, _cursor, statement, _parameters, _context, _many):
        if active and _query_kind(statement) == "group_policy":
            checks.append(active[-1])

    def stage(session, **kwargs):
        active.append(kwargs["member_path"])
        try:
            return actual_stage(session, **kwargs)
        finally:
            active.pop()

    event.listen(held, "before_cursor_execute", before)
    monkeypatch.setattr(enqueue, "stage_and_enqueue_artifact", stage)
    try:
        with Session(held) as session:
            assert enqueue.enqueue_held_deliveries(session) == ["delivery", "z-next"]
        assert checks == ["delivery/data/a.bin", "z-next/data/c.bin"]
        _c2_register_bag(held, tmp_path / "z-error", {"e.bin": b"error"})
        failure = RuntimeError("member failed")

        def fail(*_args, **_kwargs):
            raise failure

        monkeypatch.setattr(enqueue, "stage_and_enqueue_artifact", fail)
        with Session(held) as session:
            with pytest.raises(RuntimeError, match="member failed") as caught:
                enqueue.enqueue_held_deliveries(session)
            assert caught.value is failure
            assert not any("sutradhara.enqueue" in str(key) for key in session.info)
            monkeypatch.setattr(enqueue, "stage_and_enqueue_artifact", stage)
            assert enqueue.enqueue_held_deliveries(session) == ["z-error"]
        assert checks == ["delivery/data/a.bin", "z-next/data/c.bin", "z-error/data/e.bin"]
    finally:
        event.remove(held, "before_cursor_execute", before)


def test_t5_later_class_logged_once(held, monkeypatch, caplog):
    caplog.set_level(logging.INFO, logger=enqueue.__name__)
    with session_scope(held) as session:
        policy = _install_class(session, "z-other", ruleset="", target_bytes=1 << 30)
        policy.handover_team_root = "/team"
        policy.handover_name_rule = "label-or-id"
        item = session.scalar(select(IngestItem).where(IngestItem.as_received_path == "b.bin"))
        item.artifactclass = "z-other"
    calls = []

    def scan(**kwargs):
        calls.append(kwargs)
        return {"clusters": [], "exclusions": []}

    monkeypatch.setattr(enqueue, "run_rem_archive_scan", scan)
    with Session(held) as session:
        assert enqueue.enqueue_held_deliveries(session) == ["delivery"]
    assert len(calls) == 2
    visits = [r for r in caplog.records if "held enqueue fallback" in r.message]
    assert len(visits) == 1
    assert "later class" in visits[0].message
    assert any("held enqueue summary" in r.message and "1" in r.message for r in caplog.records)

"""Independent cell tables, witness permutations and precision boundaries.

Imports of the new classifier stay inside tests so the route plants can be
collected on an implementation base without the new production module.
"""

from __future__ import annotations

import datetime as dt
from dataclasses import replace
from itertools import product

import pytest

BASE = dt.datetime(2026, 12, 1, tzinfo=dt.UTC)
NOW = BASE + dt.timedelta(hours=10)


def test_cell_product_has_one_class_and_stage() -> None:
    """An independent table covers the complete single-bundle input product."""
    from sutradhara.api import delivery_stage as s

    combinations = product(
        ("absent", "open", "held", "flushing", "sealed", "aborted", "void", "unsupported"),
        ("absent", "foreground", "matching", "dead"),
        ("absent", "live", "ended-before", "ended-after"),
        ("absent", "unresolved", "not-landed", "conflict", "landed"),
        (
            "absent",
            "deleted",
            "suspect",
            "unmeasured",
            "covering-clean",
            "covering-no-receipt",
            "failed",
        ),
        (False, True),
        ("absent", "future", "past"),
    )
    count = 0
    for status, owner, repair, attempt, copy, quarantine, due in combinations:
        case = (status, owner, repair, attempt, copy, quarantine, due)
        claim = owner in {"foreground", "matching"}
        placed = status in {"sealed", "flushing"} and copy in {
            "unmeasured",
            "covering-clean",
            "covering-no-receipt",
        }
        # This oracle is a priority table over the independent input labels,
        # not a call to a classifier helper or a walk of its fact objects.
        if quarantine:
            expected = ("fault", "held_for_review")
        elif status in {"absent", "void"}:
            expected = ("unbatched", None)
        elif status == "aborted":
            expected = ("fault", "batch_aborted")
        elif status == "unsupported":
            expected = ("retry", None)
        elif status == "sealed" and copy == "covering-clean" and attempt != "conflict":
            expected = ("checked", None)
        elif attempt == "conflict":
            expected = ("fault", "tape_conflict")
        elif status in {"sealed", "flushing"} and copy in {"suspect", "failed"}:
            expected = ("fault", "tape_check_failed")
        elif status == "sealed" and repair == "ended-after" and not placed:
            expected = ("fault", "copy_overdue")
        elif placed:
            expected = ("written", None)
        elif (status == "flushing" and claim) or (
            status == "sealed" and repair == "live" and attempt == "unresolved"
        ):
            expected = ("writing", None)
        elif status == "held":
            expected = ("held_batch", "batch_held_other")
        elif status == "open":
            expected = ("in_batch", None)
        else:
            expected = ("retry", None)

        member = s.MemberFacts(
            1,
            "bundle",
            status,
            opened_at=NOW if due == "future" else BASE,
            added_at=BASE,
            held_at=BASE,
            flushed_at=BASE,
            sealed_at=BASE,
            max_age_seconds=0 if due == "absent" else 3600,
            claimed_by="fixture:1" if owner != "absent" else None,
            claim_job_id=11 if owner in {"matching", "dead"} else None,
            claim_job_attempt=1 if owner in {"matching", "dead"} else None,
            basis=(s.PoolFacts("a", 1),),
            deficiency=s.Bound(BASE + dt.timedelta(hours=1)),
        )
        members = () if status == "absent" else (member,)
        if quarantine:
            members += (s.MemberFacts(2, "review", "held", held_at=BASE, quarantined=True),)
        jobs = [
            s.JobFacts(
                99,
                "bundle-sweep",
                "succeeded",
                started_at=NOW - dt.timedelta(hours=1),
                finished_at=NOW,
            ),
        ]
        if owner in {"matching", "dead"}:
            jobs.append(
                s.JobFacts(
                    11,
                    "bundle-sweep",
                    "running" if owner == "matching" else "failed",
                    started_at=BASE,
                )
            )
        if repair != "absent":
            jobs.append(
                s.JobFacts(
                    22,
                    "bundle-repair",
                    "running" if repair == "live" else "failed",
                    started_at=BASE if repair != "ended-after" else NOW - dt.timedelta(hours=1),
                    finished_at=None if repair == "live" else NOW,
                    target_key="bundle",
                )
            )
        issue_job = (
            11 if status == "flushing" and owner == "matching" else 22 if repair == "live" else None
        )
        issues = (
            ()
            if attempt == "absent"
            else (
                s.IssueFacts(
                    1,
                    "bundle",
                    "a",
                    1,
                    BASE + dt.timedelta(hours=3),
                    job_id=issue_job,
                    job_attempt=1 if issue_job is not None else None,
                    outcome=None if attempt == "unresolved" else attempt,
                    resolution_id=1 if attempt != "unresolved" else None,
                    resolved_at=BASE + dt.timedelta(hours=4) if attempt != "unresolved" else None,
                ),
            )
        )
        receipts = (
            (
                s.ReceiptFacts(
                    1, BASE + dt.timedelta(hours=4), copy == "covering-clean", copy == "failed"
                ),
            )
            if copy in {"covering-clean", "failed"}
            else ()
        )
        placements = (
            ()
            if copy == "absent"
            else (
                s.PlacementFacts(
                    1,
                    "bundle",
                    "a",
                    1,
                    health="suspect" if copy == "suspect" else "ok",
                    deleted_at=BASE if copy == "deleted" else None,
                    first_observed_at=BASE,
                    covering=copy in {"covering-clean", "covering-no-receipt"},
                    receipts=receipts,
                ),
            )
        )
        facts = s.CellFacts(
            1,
            "a",
            1,
            registered_at=BASE,
            members=members,
            placements=placements,
            issues=issues,
            jobs=tuple(jobs),
            activation=s.Bound(BASE + dt.timedelta(hours=2)),
        )
        cell = s.classify_cell(facts, NOW)
        assert (cell.kind, cell.code) == expected, case
        assert s.aggregate((cell,), BASE, BASE).stage in {
            "needs_attention",
            "waiting_to_batch",
            "in_batch",
            "writing",
            "waiting_retry",
            "on_tape",
            "tape_checked",
        }, case
        count += 1
    assert count == 26_880


@pytest.mark.parametrize("status", ["open", "flushing"])
@pytest.mark.parametrize(("offset", "expected"), [(-1, "in_batch"), (0, "in_batch"), (1, "fault")])
def test_sweep_start_boundary(status: str, offset: int, expected: str) -> None:
    from sutradhara.api import delivery_stage as s

    bound = BASE + dt.timedelta(hours=1)
    member = s.MemberFacts(
        1,
        "b",
        status,
        opened_at=BASE,
        added_at=BASE,
        max_age_seconds=3600,
        flushed_at=bound,
        basis=(s.PoolFacts("a", 1),),
    )
    job = s.JobFacts(
        1,
        "bundle-sweep",
        "failed",
        started_at=bound + dt.timedelta(microseconds=offset),
        finished_at=NOW,
    )
    facts = s.CellFacts(1, "a", 1, members=(member,), jobs=(job,))
    cell = s.classify_cell(facts, NOW)
    expected_kind = "retry" if status == "flushing" and expected == "in_batch" else expected
    assert cell.kind == expected_kind
    assert cell.code == ("batch_overdue" if offset > 0 else None)
    assert cell.time == (NOW if offset > 0 else BASE if status == "open" else None)


@pytest.mark.parametrize(
    ("activation", "start", "expected"),
    [
        ("09:59:58.500000", "09:59:59", False),
        ("09:59:58.500000", "10:00:00", False),
        ("09:59:58.500000", "10:00:00.250000", False),
        ("09:59:58.500000", "10:00:01", True),
        ("10:00:01.500000", "10:00:01.250000", False),
        ("10:00:01.500000", "10:00:01.500000", False),
        ("10:00:01.500000", "10:00:01.500001", True),
    ],
)
def test_sealed_precision_boundaries(activation: str, start: str, expected: bool) -> None:
    from sutradhara.api import delivery_stage as s

    def at(value: str) -> dt.datetime:
        return dt.datetime.fromisoformat(f"2026-12-01T{value}+00:00")

    finish = at("11:00:00")
    member = s.MemberFacts(
        1,
        "b",
        "sealed",
        opened_at=BASE,
        sealed_at=BASE,
        deficiency=s.Bound(at("10:00:00"), whole_seconds=True),
    )
    job = s.JobFacts(
        1, "bundle-repair", "failed", target_key="b", started_at=at(start), finished_at=finish
    )
    facts = s.CellFacts(
        1, "a", 1, members=(member,), jobs=(job,), activation=s.Bound(at(activation))
    )
    cell = s.classify_cell(facts, finish)
    assert cell.kind == ("fault" if expected else "retry")
    assert cell.code == ("copy_overdue" if expected else None)
    assert cell.time == (finish if expected else None)


def test_full_precision_and_unknown_interval_controls() -> None:
    from sutradhara.api import delivery_stage as s

    bound = BASE + dt.timedelta(seconds=1, microseconds=500000)
    member = s.MemberFacts(1, "b", "sealed", deficiency=s.Bound(bound))
    job = s.JobFacts(
        1,
        "bundle-repair",
        "failed",
        param_bundle_id="b",
        started_at=bound + dt.timedelta(microseconds=1),
        finished_at=NOW,
    )
    facts = s.CellFacts(1, "a", 1, members=(member,), jobs=(job,), activation=s.Bound(bound))
    assert s.classify_cell(facts, NOW).code == "copy_overdue"
    assert s.classify_cell(replace(facts, activation=None), NOW).kind == "retry"
    assert (
        s.classify_cell(replace(facts, members=(replace(member, deficiency=None),)), NOW).kind
        == "retry"
    )


def test_idle_sealed_unchecked_bytes_are_written() -> None:
    """M3 observes the direct cell result, independently of delivery precedence."""
    from sutradhara.api import delivery_stage as s

    facts = s.CellFacts(
        1,
        "a",
        1,
        members=(s.MemberFacts(1, "b", "sealed"),),
        placements=(s.PlacementFacts(1, "b", "a", 1, first_observed_at=BASE),),
    )
    cell = s.classify_cell(facts, NOW)
    assert cell.kind == "written"
    assert cell.time == BASE
    assert s.aggregate((cell,), None, None).stage == "on_tape"


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("older_earlier", [False, True])
def test_two_repairs_choose_issue_before_membership(reverse: bool, older_earlier: bool) -> None:
    from sutradhara.api import delivery_stage as s

    members = (
        s.MemberFacts(1, "older", "sealed", opened_at=BASE),
        s.MemberFacts(2, "newer", "sealed", opened_at=BASE + dt.timedelta(hours=1)),
    )
    early, late = BASE + dt.timedelta(hours=3), BASE + dt.timedelta(hours=4)
    issues = (
        s.IssueFacts(
            101, "older", "a", 1, early if older_earlier else late, job_id=11, job_attempt=1
        ),
        s.IssueFacts(
            102, "newer", "a", 1, late if older_earlier else early, job_id=12, job_attempt=1
        ),
    )
    jobs = tuple(
        s.JobFacts(job_id, "bundle-repair", "running", started_at=BASE, target_key=bundle)
        for job_id, bundle in ((11, "older"), (12, "newer"))
    )
    facts = s.CellFacts(
        1,
        "a",
        1,
        members=tuple(reversed(members)) if reverse else members,
        issues=issues,
        jobs=jobs,
    )
    cell = s.classify_cell(facts, NOW)
    assert cell.kind == "writing"
    assert cell.issue_id == (101 if older_earlier else 102)
    assert cell.time == early
    assert cell.copy_index is cell.copy_count is None
    aggregate = s.aggregate((cell,), None, BASE)
    assert aggregate.stage == "writing"
    assert aggregate.time == early
    assert aggregate.copy_index is aggregate.copy_count is None


def test_aggregate_precedence_times_and_independent_due() -> None:
    from sutradhara.api import delivery_stage as s

    early, late = BASE + dt.timedelta(hours=1), BASE + dt.timedelta(hours=2)
    cells = (
        s.Cell("in_batch", 1, "a", time=early, due_at=late),
        s.Cell("in_batch", 2, "a", time=late, due_at=early),
        s.Cell("written", 3, "a", time=BASE),
    )
    for order in (cells, tuple(reversed(cells))):
        result = s.aggregate(order, None, BASE)
        assert (result.stage, result.time, result.due_at) == ("in_batch", early, early)
    held = s.Cell("held_batch", 4, "a", time=early, code="batch_held_other")
    unbatched = s.Cell("unbatched", 5, "a", time=BASE)
    assert s.aggregate((held, unbatched), None, BASE).fault == held
    ambiguous = s.Cell("writing", 1, "a")
    attributed = s.Cell(
        "writing", 2, "b", issue_id=12, witness_id=12, time=late, copy_index=2, copy_count=3
    )
    result = s.aggregate((ambiguous, attributed), None, BASE)
    assert (result.time, result.copy_index, result.copy_count) == (late, 2, 3)
    assert s.aggregate((), None, None).time is None
    assert s.aggregate((), None, BASE).time == BASE
    checked = s.Cell("checked", 1, "a", time=late)
    assert s.aggregate((checked,), None, BASE).fault.code == "no_tape_rule"
    assert s.aggregate((checked,), early, BASE).time == early
    assert s.aggregate((checked,), early, BASE).tape_safe


def test_targeted_cell_priorities_and_witness_ties() -> None:
    from sutradhara.api import delivery_stage as s

    blocked = s.MemberFacts(1, "old", "sealed", opened_at=BASE, blocked_id=11, blocked_at=BASE)
    newer = s.MemberFacts(2, "new", "open", opened_at=NOW, basis=(s.PoolFacts("a", 1),))
    facts = s.CellFacts(1, "a", 1, members=(blocked, newer))
    assert s.classify_cell(facts, NOW).code == "tape_blocked"
    quarantine = replace(newer, quarantined=True, held_at=NOW)
    assert (
        s.classify_cell(replace(facts, pool_id=None, members=(blocked, quarantine)), NOW).code
        == "held_for_review"
    )
    assert s.classify_cell(replace(facts, pool_id=None), NOW).code == "no_tape_rule"
    aborted = replace(blocked, status="aborted", aborted_at=BASE, abort_id=12)
    void = replace(newer, status="void")
    assert s.classify_cell(replace(facts, members=(void, aborted)), NOW).code == "batch_aborted"
    assert s.classify_cell(replace(facts, members=(void,)), NOW).kind == "unbatched"
    second = replace(
        blocked, id=2, bundle_id="second", opened_at=NOW, blocked_id=12, blocked_at=None
    )
    for order in ((blocked, second), (second, blocked)):
        assert s.classify_cell(replace(facts, members=order), NOW).witness_id == 11
    second = replace(second, blocked_at=BASE)
    assert s.classify_cell(replace(facts, members=(second, blocked)), NOW).witness_id == 12
    a = s.Cell("fault", 2, "a", witness_id=2, time=BASE, code="tape_blocked")
    b = replace(a, original_id=1, witness_id=3)
    undated = replace(a, original_id=0, time=None)
    for order in ((a, b, undated), (undated, b, a)):
        assert s.aggregate(order, None, None).fault == b


@pytest.mark.parametrize(
    "control", ["excluded", "cancelled", "other-kind", "zero-age", "live-flush", "never-fits"]
)
def test_sweep_qualifier_controls(control: str) -> None:
    from sutradhara.api import delivery_stage as s

    member = s.MemberFacts(
        1,
        "b",
        "open",
        opened_at=BASE,
        added_at=BASE,
        max_age_seconds=1,
        basis=(s.PoolFacts("a", 1),),
    )
    job = s.JobFacts(
        1, "bundle-sweep", "failed", started_at=BASE + dt.timedelta(seconds=2), finished_at=NOW
    )
    if control == "excluded":
        job = replace(job, excluded_bundle_ids=("b",))
    elif control == "cancelled":
        job = replace(job, status="cancelled")
    elif control == "other-kind":
        job = replace(job, kind="bundle-repair", target_key="other")
    elif control == "zero-age":
        member = replace(member, max_age_seconds=0)
    elif control == "live-flush":
        member = replace(member, status="flushing", flushed_at=BASE, claimed_by="foreground")
    elif control == "never-fits":
        job = replace(job, started_at=NOW, finished_at=NOW)
    cell = s.classify_cell(s.CellFacts(1, "a", 1, members=(member,), jobs=(job,)), NOW)
    assert cell.kind == (
        "fault" if control == "never-fits" else "writing" if control == "live-flush" else "in_batch"
    )
    if control == "never-fits":
        assert cell.code == "batch_overdue"
        assert cell.time == NOW


def test_fr1_unrepresentable_batch_due() -> None:
    """An overflowing due instant proves no overdue interval."""
    from sutradhara.api import delivery_stage as s

    member = s.MemberFacts(
        1, "b", "open", opened_at=BASE, max_age_seconds=10**12, basis=(s.PoolFacts("a", 1),)
    )
    job = s.JobFacts(
        1, "bundle-sweep", "succeeded", started_at=BASE + dt.timedelta(hours=1), finished_at=NOW
    )
    cell = s.classify_cell(s.CellFacts(1, "a", 1, members=(member,), jobs=(job,)), NOW)
    assert cell.kind == "in_batch"
    assert cell.due_at is None


@pytest.mark.parametrize("age", [3600, 10**12])
def test_mb_failed_unrepresentable_batch_due(age: int) -> None:
    """The failed/no-observation path still needs a representable due instant."""
    from sutradhara.api import delivery_stage as s

    member = s.MemberFacts(
        1, "b", "open", opened_at=BASE, max_age_seconds=age, basis=(s.PoolFacts("a", 1),)
    )
    job = s.JobFacts(
        1, "bundle-sweep", "failed", started_at=BASE + dt.timedelta(hours=2), finished_at=NOW
    )
    cell = s.classify_cell(s.CellFacts(1, "a", 1, members=(member,), jobs=(job,)), NOW)
    assert (cell.kind, cell.code) == (
        ("in_batch", None) if age == 10**12 else ("fault", "batch_overdue")
    )
    if age == 10**12:
        assert cell.due_at is None


@pytest.mark.parametrize(
    ("status", "opened", "age", "flushed", "claim", "expected_due"),
    [
        pytest.param("open", BASE, 3600, BASE, "none", BASE + dt.timedelta(hours=1), id="open-due"),
        pytest.param("open", BASE, 0, BASE, "none", None, id="open-ignores-flush"),
        pytest.param("open", None, 3600, None, "none", None, id="open-no-clock"),
        pytest.param("open", BASE, 10**12, None, "none", None, id="open-due-overflow"),
        pytest.param(
            "flushing",
            BASE,
            3600,
            BASE + dt.timedelta(hours=2),
            "none",
            BASE + dt.timedelta(hours=1),
            id="due-earlier",
        ),
        pytest.param(
            "flushing",
            BASE,
            7200,
            BASE + dt.timedelta(hours=1),
            "none",
            BASE + dt.timedelta(hours=1),
            id="flush-earlier",
        ),
        pytest.param(
            "flushing", BASE, 3600, None, "none", BASE + dt.timedelta(hours=1), id="due-only"
        ),
        pytest.param(
            "flushing", BASE, 0, BASE.replace(tzinfo=None), "none", BASE, id="flush-only-naive"
        ),
        pytest.param("flushing", None, 3600, None, "none", None, id="neither-clock"),
        pytest.param("flushing", BASE, 10**12, BASE, "none", BASE, id="due-overflow-flush-known"),
        pytest.param("open", BASE, 3600, None, "foreground", None, id="open-live-claim"),
        pytest.param("flushing", BASE, 3600, BASE, "foreground", None, id="flush-live-claim"),
        pytest.param("flushing", BASE, 3600, BASE, "dead", BASE, id="dead-claim"),
        pytest.param("sealed", BASE, 3600, BASE, "none", None, id="sealed-not-backstopped"),
        pytest.param(
            "open",
            dt.datetime.max.replace(tzinfo=dt.UTC) - dt.timedelta(hours=12),
            3600,
            None,
            "none",
            None,
            id="backstop-overflow",
        ),
    ],
)
def test_bs_due_and_claim_controls(
    status: str,
    opened: dt.datetime | None,
    age: int,
    flushed: dt.datetime | None,
    claim: str,
    expected_due: dt.datetime | None,
) -> None:
    """The age backstop uses only known clocks, with no live claim or job witness."""
    from sutradhara.api import delivery_stage as s

    member = s.MemberFacts(
        1,
        "b",
        status,
        opened_at=opened,
        max_age_seconds=age,
        flushed_at=flushed,
        claimed_by=None if claim == "none" else "fixture",
        claim_job_id=1 if claim == "dead" else None,
        claim_job_attempt=1 if claim == "dead" else None,
        basis=(s.PoolFacts("a", 1),),
    )
    now = (
        dt.datetime.max.replace(tzinfo=dt.UTC)
        if opened and opened.year == 9999
        else (BASE + dt.timedelta(days=3))
    )
    facts = s.CellFacts(1, "a", 1, members=(member,))
    cell = s.classify_cell(facts, now)
    if expected_due is None:
        assert cell.code != "batch_overdue"
    else:
        assert (cell.kind, cell.code) == ("fault", "batch_overdue")
        assert cell.time == expected_due + dt.timedelta(hours=24)
        assert cell.witness_id is None
        assert cell.due_at is None


def test_overdue_renderer_and_first_failed_issue() -> None:
    from sutradhara.api import delivery_journey as journey
    from sutradhara.api import delivery_stage as s

    member = s.MemberFacts(1, "b", "sealed", deficiency=s.Bound(BASE))
    job = s.JobFacts(
        1,
        "bundle-repair",
        "failed",
        started_at=BASE + dt.timedelta(hours=1),
        finished_at=NOW,
        target_key="b",
    )
    issue = s.IssueFacts(
        1, "b", "a", 1, BASE + dt.timedelta(hours=2), job_id=1, job_attempt=1, outcome="not-landed"
    )
    facts = s.CellFacts(
        1, "a", 1, members=(member,), jobs=(job,), issues=(issue,), activation=s.Bound(BASE)
    )
    cell = s.classify_cell(facts, NOW)
    assert cell.code == "copy_overdue"
    assert cell.time == NOW
    view = journey._render_stage(
        None,
        s.aggregate((cell,), None, BASE),
        journey._PreviewFacts(),
        reservation=None,
        hold=None,
        now=NOW,
    )
    assert view.attention == {
        "code": "copy_overdue",
        "reason": "A repair job ended while this batch still needed a tape copy.",
        "next_action": "Ask the archive administrator.",
        "holds": [],
    }
    for unknown in (
        replace(facts, activation=None),
        replace(facts, members=(replace(member, deficiency=None),)),
    ):
        assert s.classify_cell(unknown, NOW).kind == "retry"


def test_profile_reducer_null_deadline() -> None:
    from sutradhara.retention import _reduce_profile_holds

    answer = _reduce_profile_holds((("key", "transcode", True),), {}, now=NOW, deadline=None)
    assert answer.holds == ("derivation:transcode:missing-condition:1",)
    assert answer.conditions == ()

"""`sutra reconcile` — run one desired-state reconciliation pass."""

from __future__ import annotations

import getpass
import sys
from contextlib import nullcontext
from pathlib import Path
from typing import Any

import click
from sqlalchemy import select
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session

from sutradhara.catalog.session import make_engine, session_scope
from sutradhara.jobs.config import override_derivation_cache_root
from sutradhara.jobs.models import ConditionComponent, ReconciliationCondition
from sutradhara.jobs.reconcilers import bundle_copy as _bundle_copy_reconciler  # noqa: F401
from sutradhara.jobs.reconcilers import copy as _copy_reconciler  # noqa: F401 -- register copy
from sutradhara.jobs.reconcilers import derivation as _derivation_reconciler
from sutradhara.jobs.reconcilers import hdcache as _hdcache_reconciler  # noqa: F401
from sutradhara.jobs.reconcilers import log_pipeline as _log_pipeline_reconciler  # noqa: F401
from sutradhara.jobs.reconcilers import restore_open as _restore_open_reconciler  # noqa: F401
from sutradhara.jobs.reconcilers.conditions import CONDITION_BLOCKED, reopen_condition
from sutradhara.jobs.reconcilers.registry import ReconcilerNotRegistered
from sutradhara.jobs.reconcilers.spine import discover, process, reconcile, reopen_version_bumped


@click.command("reconcile")
@click.argument("domain")
@click.argument("component", required=False)
@click.option("--batch", type=int, default=1000, show_default=True, help="Discover batch size.")
@click.option("--cursor", type=int, default=None, help="Ingest-item id cursor for discovery.")
@click.option("--limit", type=int, default=100, show_default=True, help="Process work limit.")
@click.option(
    "--cache-root",
    type=click.Path(path_type=Path, file_okay=False),
    default=None,
    help="Override derivation cache root for this reconcile run.",
)
@click.option("--list-blocked", is_flag=True, help="List blocked conditions for DOMAIN.")
@click.option("--reopen-blocked", is_flag=True, help="Reopen blocked conditions for DOMAIN.")
@click.option("--reason", "reason_filter", default=None, help="Filter --reopen-blocked by reason.")
@click.option("--note", default=None, help="Operator note for record-fix.")
def reconcile_cmd(
    domain: str,
    component: str | None,
    batch: int,
    cursor: int | None,
    limit: int,
    cache_root: Path | None,
    list_blocked: bool,
    reopen_blocked: bool,
    reason_filter: str | None,
    note: str | None,
) -> None:
    """Run one bounded reconcile cycle, or record-fix COMPONENT."""

    if domain == "record-fix":
        if component is None:
            raise click.ClickException("record-fix requires COMPONENT")
        if note is None or not note.strip():
            raise click.ClickException("record-fix requires --note TEXT")
        if list_blocked or reopen_blocked or reason_filter is not None or cache_root is not None:
            raise click.ClickException(
                "record-fix does not accept domain reconcile filters or --cache-root"
            )
        if limit < 1 or limit > 1000:
            raise click.ClickException("record-fix --limit must be between 1 and 1000")
        engine = make_engine()
        with session_scope(engine) as session:
            count = _record_fix(session, component, note=note.strip(), limit=limit)
        click.echo(f"reopened {count} blocked condition(s) for component {component}")
        return

    if component is not None:
        raise click.ClickException("unexpected COMPONENT; use 'reconcile record-fix COMPONENT'")
    if note is not None:
        raise click.ClickException("--note may only be used with record-fix")

    if list_blocked and reopen_blocked:
        raise click.ClickException("--list-blocked and --reopen-blocked are mutually exclusive")
    if reason_filter is not None and not reopen_blocked:
        raise click.ClickException("--reason may only be used with --reopen-blocked")

    engine = make_engine()
    derivation = domain == _derivation_reconciler.DOMAIN
    if derivation and cursor is None and not list_blocked and not reopen_blocked:
        # Discovery runs to the end, a page to a transaction; each intake's
        # preview window is evaluated once for the whole run.
        with (
            override_derivation_cache_root(cache_root),
            _derivation_reconciler.intake_window_memo(),
        ):
            discovered, processed = _reconcile_derivation_to_the_end(
                engine, batch=batch, limit=limit
            )
        _echo_complete(domain, discovered, processed)
        return

    with (
        override_derivation_cache_root(cache_root),
        _derivation_reconciler.intake_window_memo() if derivation else nullcontext(),
        session_scope(engine) as session,
    ):
        if list_blocked:
            _list_blocked(session, domain)
            return
        if reopen_blocked:
            count = _reopen_blocked(session, domain, reason_filter=reason_filter)
            click.echo(f"reopened {count} blocked condition(s)")
            return
        try:
            discovered, processed = reconcile(
                session,
                domain,
                batch=batch,
                cursor=cursor,
                limit=limit,
            )
        except ReconcilerNotRegistered as exc:
            click.echo(f"error: {exc}", err=True)
            sys.exit(2)

    _echo_complete(domain, discovered, processed)


def _echo_complete(domain: str, discovered: int, processed: int) -> None:
    click.echo(
        f"reconcile domain={domain!r} complete: "
        f"observed {discovered} target(s), processed {processed} condition(s)"
    )


def _reconcile_derivation_to_the_end(engine: Engine, *, batch: int, limit: int) -> tuple[int, int]:
    """Discover every page of the derivation domain, then process one bounded worklist.

    Each page commits in its own transaction, so a failure in a later page
    keeps what the earlier pages observed. The cursor moves to the last item
    a page itself read, and the run ends at the items that existed when it
    began: later ones are the next run's.
    """

    domain = _derivation_reconciler.DOMAIN
    with session_scope(engine) as session:
        reopen_version_bumped(session, domain)
        upper = _derivation_reconciler.discovery_upper_bound(session)
    discovered = 0
    if upper is not None:
        cursor: int | None = None
        with _derivation_reconciler.discovery_run(upper) as run:
            while True:
                with session_scope(engine) as session:
                    discovered += discover(session, domain, batch=batch, cursor=cursor)
                # The page has committed; it read nothing, or the cursor follows it.
                if run.last_item_id is None:
                    break
                cursor = run.last_item_id
    with session_scope(engine) as session:
        processed = process(session, domain, limit=limit)
    return discovered, processed


def _blocked_query(domain: str) -> Any:
    return (
        select(ReconciliationCondition)
        .where(
            ReconciliationCondition.domain == domain,
            ReconciliationCondition.condition == CONDITION_BLOCKED,
        )
        .order_by(ReconciliationCondition.updated_at, ReconciliationCondition.id)
    )


def _list_blocked(session: Session, domain: str) -> None:
    for row in session.scalars(_blocked_query(domain)):
        click.echo(
            " ".join(
                [
                    f"target_key={row.target_key}",
                    f"reason={row.reason or ''}",
                    f"blocked_tool_name={row.blocked_tool_name or ''}",
                    f"blocked_tool_version={row.blocked_tool_version or ''}",
                    f"since={row.updated_at.isoformat()}",
                ]
            )
        )


def _reopen_blocked(session: Session, domain: str, *, reason_filter: str | None) -> int:
    rows = list(session.scalars(_blocked_query(domain)))
    count = 0
    actor = getpass.getuser()
    for row in rows:
        if reason_filter is not None and row.reason != reason_filter:
            continue
        reopen_condition(
            session,
            row,
            actor=actor,
            note="operator reopen",
        )
        count += 1
    return count


def _record_fix(session: Session, component: str, *, note: str, limit: int) -> int:
    """Reopen one bounded batch of blocked rows with an exact component match."""

    rows = list(
        session.scalars(
            select(ReconciliationCondition)
            .join(
                ConditionComponent,
                ConditionComponent.condition_id == ReconciliationCondition.id,
            )
            .where(
                ReconciliationCondition.condition == CONDITION_BLOCKED,
                ConditionComponent.component == component,
            )
            .order_by(ReconciliationCondition.updated_at, ReconciliationCondition.id)
            .limit(limit)
        )
    )
    actor = getpass.getuser()
    for row in rows:
        reopen_condition(session, row, actor=actor, note=note)
    return len(rows)

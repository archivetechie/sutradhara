"""Rename the class ``seg-original`` to ``pre-archive-backup``.

The owner named the pre-archive backup's class before go-live. This revision
changes data only: the class value in the fourteen ``artifactclass`` columns,
in two JSON documents that carry it, and in the hard-drive cache's group key.
It writes no pool, membership, policy or backend row, and it leaves every
record of what was sent, written or journaled under the old name as it is.

It refuses, changing nothing, when the rename would merge two classes or pass
under work in flight; the refusal names the rows and what to do about them.

Revision ID: a2c4e6f8b0d1
Revises: f9a1b3c5d7e0
Create Date: 2026-12-01
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

import sqlalchemy as sa
from alembic import op

revision: str = "a2c4e6f8b0d1"
down_revision: str | Sequence[str] | None = "f9a1b3c5d7e0"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_OLD = "seg-original"
_NEW = "pre-archive-backup"

_SHOWN_ROWS = 10


def _class_table(name: str, key: str, key_type: sa.types.TypeEngine[Any]) -> sa.TableClause:
    return sa.table(name, sa.column(key, key_type), sa.column("artifactclass", sa.String()))


# Every table with an ``artifactclass`` column, with the column that names a row.
_CLASS_TABLES = (
    _class_table("intake", "intake_id", sa.String()),
    _class_table("ingest_item", "id", sa.Integer()),
    _class_table("arrangement", "id", sa.Integer()),
    _class_table("submission", "id", sa.String()),
    _class_table("virtual_arrangement_member", "id", sa.Integer()),
    _class_table("virtual_arrangement_history", "id", sa.Integer()),
    _class_table("artifactclass_pool", "id", sa.Integer()),
    sa.table("artifactclass_policy", sa.column("artifactclass", sa.String())),
    _class_table("bundle_member", "id", sa.Integer()),
    _class_table("staging_transform", "id", sa.Integer()),
    _class_table("exclusion_record", "id", sa.Integer()),
    _class_table("grpc_intake", "intake_id", sa.String()),
    _class_table("cache_entry", "content_sha256", sa.LargeBinary()),
    _class_table("restore_request_item", "id", sa.Integer()),
)

_intake = sa.table(
    "intake",
    sa.column("intake_id", sa.String()),
    sa.column("artifactclass", sa.String()),
    sa.column("retention_state", sa.String()),
)
_ingest_item = sa.table(
    "ingest_item",
    sa.column("intake_id", sa.String()),
    sa.column("artifactclass", sa.String()),
)
_grpc_intake = sa.table(
    "grpc_intake",
    sa.column("intake_id", sa.String()),
    sa.column("artifactclass", sa.String()),
    sa.column("state", sa.String()),
)
_job = sa.table(
    "job",
    sa.column("id", sa.Integer()),
    sa.column("status", sa.String()),
    sa.column("params", sa.JSON()),
)
_exclusion_record = sa.table(
    "exclusion_record",
    sa.column("id", sa.Integer()),
    sa.column("detail", sa.JSON()),
)
_bundle = sa.table(
    "bundle",
    sa.column("id", sa.String()),
    sa.column("review_summary", sa.JSON()),
)
_cache_entry = sa.table(
    "cache_entry",
    sa.column("content_sha256", sa.LargeBinary()),
    sa.column("group_key", sa.String()),
)

# What an operator does about an intake whose release fingerprint hashes the
# class, by the state that still reads the fingerprint.
_FINGERPRINT_REMEDIES = {
    "released": (
        "run `sutra retention handover run`, or `sutra retention handover accept-skipped "
        "<id> --reason <text>` when skipped entries hold it"
    ),
    "handover_unresolved": (
        "after the team acts, run `sutra retention handover resolve <id> --moved-by-team "
        "--reason <text>`"
    ),
}
_LIVE_JOB_STATES = ("pending", "queued", "running")
_LIVE_RECEIVE_STATES = ("streaming", "committing")


def _key_column(table: sa.TableClause) -> sa.ColumnClause[Any]:
    return next(iter(table.c))


def _shown(values: Sequence[Any]) -> str:
    """Name rows by key: the first few, and how many there are."""

    names = [value.hex() if isinstance(value, bytes) else str(value) for value in values]
    listed = ", ".join(names[:_SHOWN_ROWS])
    if len(names) > _SHOWN_ROWS:
        listed += ", ..."
    return f"{listed} ({len(names)} row{'s' if len(names) != 1 else ''})"


def _has_group_prefix(name: str) -> sa.ColumnElement[bool]:
    """Match a group key that begins with exactly ``<name>:`` (case kept)."""

    prefix = f"{name}:"
    return sa.func.substr(_cache_entry.c.group_key, 1, len(prefix)) == prefix


def _refusals(bind: sa.Connection, source: str, target: str) -> list[str]:
    """Return every reason the rename from ``source`` to ``target`` must not run."""

    found: list[str] = []

    # (a) The target name is already in use: two classes are never merged.
    for table in _CLASS_TABLES:
        keys = bind.scalars(
            sa.select(_key_column(table)).where(table.c.artifactclass == target)
        ).all()
        if keys:
            found.append(
                f"{table.name}.artifactclass already holds {target!r} in {_shown(keys)}; "
                f"this rename never merges two classes: remove or rename those rows first"
            )
    keys = bind.scalars(
        sa.select(_cache_entry.c.content_sha256).where(_has_group_prefix(target))
    ).all()
    if keys:
        found.append(
            f"cache_entry.group_key already begins {target + ':'!r} in {_shown(keys)}; "
            f"this rename never merges two classes: remove those cache entries first"
        )

    # (b) A stored release fingerprint hashes the classes of the intake's items
    # and is still read in these two states.
    of_class = sa.or_(
        _intake.c.artifactclass == source,
        sa.exists().where(
            _ingest_item.c.intake_id == _intake.c.intake_id,
            _ingest_item.c.artifactclass == source,
        ),
    )
    for state, remedy in _FINGERPRINT_REMEDIES.items():
        keys = bind.scalars(
            sa.select(_intake.c.intake_id)
            .where(_intake.c.retention_state == state, of_class)
            .order_by(_intake.c.intake_id)
        ).all()
        if keys:
            found.append(
                f"intake of class {source!r} in retention state {state!r}: {_shown(keys)}; "
                f"its release fingerprint names the class: {remedy}, then run this again"
            )

    # (c) A job not yet finished carries the class, or a group key made from it.
    marker = f'"{source}'
    rows = bind.execute(
        sa.select(_job.c.id, sa.cast(_job.c.params, sa.Text()))
        .where(_job.c.status.in_(_LIVE_JOB_STATES))
        .order_by(_job.c.id)
    ).all()
    keys = [job_id for job_id, params in rows if params is not None and marker in params]
    if keys:
        found.append(
            f"job naming class {source!r} still pending, queued or running: {_shown(keys)}; "
            f"let each finish or cancel it, then run this again"
        )

    # (d) A receive in flight would be refused when it resumes under the new name.
    keys = bind.scalars(
        sa.select(_grpc_intake.c.intake_id)
        .where(
            _grpc_intake.c.artifactclass == source,
            _grpc_intake.c.state.in_(_LIVE_RECEIVE_STATES),
        )
        .order_by(_grpc_intake.c.intake_id)
    ).all()
    if keys:
        found.append(
            f"receive of class {source!r} still streaming or committing: {_shown(keys)}; "
            f"let each commit or abort it, then run this again"
        )
    return found


def _renamed_detail(document: Any, source: str, target: str) -> Any:
    """Rename the top-level ``artifactclass`` of an exclusion record's detail."""

    if isinstance(document, dict) and document.get("artifactclass") == source:
        return {**document, "artifactclass": target}
    return document


def _renamed_review_summary(document: Any, source: str, target: str) -> Any:
    """Rename the class of each quarantined member in a bundle's review summary."""

    if not isinstance(document, dict) or not isinstance(document.get("quarantined_members"), list):
        return document
    members = [
        {**member, "artifactclass": target}
        if isinstance(member, dict) and member.get("artifactclass") == source
        else member
        for member in document["quarantined_members"]
    ]
    if members == document["quarantined_members"]:
        return document
    return {**document, "quarantined_members": members}


def _rename(source: str, target: str) -> None:
    """Rename the class in one direction, or refuse before the first write."""

    bind = op.get_bind()
    refusals = _refusals(bind, source, target)
    if refusals:
        raise RuntimeError(
            f"class rename {source!r} -> {target!r} refused; nothing was changed:\n  "
            + "\n  ".join(refusals)
        )

    for table in _CLASS_TABLES:
        bind.execute(
            table.update().where(table.c.artifactclass == source).values(artifactclass=target)
        )

    for row_id, detail in bind.execute(
        sa.select(_exclusion_record.c.id, _exclusion_record.c.detail)
    ).all():
        renamed = _renamed_detail(detail, source, target)
        if renamed != detail:
            bind.execute(
                _exclusion_record.update()
                .where(_exclusion_record.c.id == row_id)
                .values(detail=renamed)
            )

    for bundle_id, summary in bind.execute(sa.select(_bundle.c.id, _bundle.c.review_summary)).all():
        renamed = _renamed_review_summary(summary, source, target)
        if renamed != summary:
            bind.execute(
                _bundle.update().where(_bundle.c.id == bundle_id).values(review_summary=renamed)
            )

    bind.execute(
        _cache_entry.update()
        .where(_has_group_prefix(source))
        .values(
            group_key=sa.literal(f"{target}:")
            + sa.func.substr(_cache_entry.c.group_key, len(source) + 2)
        )
    )


def upgrade() -> None:
    """Adopt ``pre-archive-backup`` as the class's name."""

    _rename(_OLD, _NEW)


def downgrade() -> None:
    """Restore the former class name under the mirrored refusals."""

    _rename(_NEW, _OLD)

"""Derivation-domain reconciler.

This domain turns a recorded intake prepare profile into desired derivative
facts. It reuses the generic reconciler spine: observations read catalog facts,
and reconciliation enqueues ordinary transcode/index jobs for missing facts.
"""

from __future__ import annotations

import datetime as dt
import logging
import os
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from functools import partial
from pathlib import Path
from typing import Any, TypeVar

from sqlalchemy import Select, and_, func, or_, select
from sqlalchemy.orm import Session, joinedload, lazyload

from sutradhara.catalog.facts import PREVIEW_INDEX_KIND, _preview_value, preview_fact
from sutradhara.catalog.models import AssetDerivation, IngestItem, Intake, RetentionEvent
from sutradhara.catalog.types import IngestDisposition, IntakeStatus, MediaKind, RetentionState
from sutradhara.intake import media_kind_for_path
from sutradhara.jobs.config import derivation_cache_root
from sutradhara.jobs.engine import submit
from sutradhara.jobs.reconcilers import profiles as _profiles
from sutradhara.jobs.reconcilers.camera_proxy import (
    _CameraProxyMatch,
    _matching_rules,
    _present_rules,
    load_camera_proxy_rules,
)
from sutradhara.jobs.reconcilers.conditions import OBSERVED_MISSING, OBSERVED_PRESENT
from sutradhara.jobs.reconcilers.profiles import DerivationEntry, entries_for
from sutradhara.jobs.reconcilers.registry import Reconciler, TargetObservation, register_reconciler
from sutradhara.occurrence import preview_deadline
from sutradhara.optional import pfr_core_available
from sutradhara.receive_novelty import work_suppression_safe

DOMAIN = "derivation"
TARGET_PREFIX = "derivation"
LOGGER = logging.getLogger(__name__)

# The preview rule's fixed figures (contract lines 120 and 128).
_PREVIEW_MIN_BYTES = 1_000_000
_PREVIEW_WINDOW_STATES = (RetentionState.HELD, RetentionState.RELEASED)
_PFR_INDEX_KIND = "pfr-index-v1"


@dataclass(frozen=True)
class _Occurrence:
    """The columns of one ingest item that the selection rule reads."""

    as_received_path: str
    size_bytes: int
    artifactclass: str
    logical_asset_hash: bytes


@dataclass
class _Window:
    """What one evaluation of an intake's preview window has read so far."""

    admits: bool  # held or released, and no hand-over attempt recorded
    deadline_read: bool = False
    deadline: dt.datetime | None = None


_WINDOW_MEMO: ContextVar[dict[str, _Window] | None] = ContextVar(
    "derivation_window_memo", default=None
)


@dataclass
class _DiscoveryRecord:
    """Where the latest page of one discovery run ended."""

    last_item_id: int | None = None


# The item id a run reads up to, and the record its pages write.
_DISCOVERY_RUN: ContextVar[tuple[int, _DiscoveryRecord] | None] = ContextVar(
    "derivation_discovery_run", default=None
)


def make_target_key(source_item_id: int, job_kind: str) -> str:
    """Return the opaque derivation target key for one source item/job kind."""

    if not job_kind:
        raise ValueError("derivation target job_kind must be non-empty")
    return f"{TARGET_PREFIX}:{source_item_id}:{job_kind}"


def parse_target_key(target_key: str) -> tuple[int, str]:
    """Parse ``derivation:{source_item_id}:{job_kind}`` target keys."""

    prefix, sep, rest = target_key.partition(":")
    if prefix != TARGET_PREFIX or not sep:
        raise ValueError(f"derivation target key must start with 'derivation:'; got {target_key!r}")
    item_id_raw, sep, job_kind = rest.partition(":")
    if not sep or not item_id_raw or not job_kind:
        raise ValueError(
            "derivation target key must be derivation:<source_item_id>:<job_kind>; "
            f"got {target_key!r}"
        )
    try:
        item_id = int(item_id_raw)
    except ValueError as exc:
        raise ValueError(f"derivation target key has invalid item id {item_id_raw!r}") from exc
    return item_id, job_kind


def enumerate_targets(
    session: Session,
    cursor: int | None,
    batch: int,
) -> list[TargetObservation]:
    """Enumerate desired derivative targets from a bounded live-ingest batch."""

    observations: list[TargetObservation] = []
    for item in _live_prepared_items(session, cursor=cursor, batch=batch):
        for entry in _matching_entries(session, item):
            observations.append(_observe_entry(session, item, entry))
    return observations


def observe(session: Session, target_key: str) -> TargetObservation:
    """Observe one concrete ``derivation:{item}:{job}`` target."""

    source_item_id, job_kind = parse_target_key(target_key)
    item = session.get(IngestItem, source_item_id, options=(joinedload(IngestItem.intake),))
    if item is None or item.intake is None:
        return TargetObservation(
            target_key=target_key,
            desired=False,
            observed_state=OBSERVED_MISSING,
        )
    entry = _matching_entry_for_job(session, item, job_kind)
    if entry is None:
        return TargetObservation(
            target_key=target_key,
            desired=False,
            observed_state=OBSERVED_MISSING,
        )
    return _observe_entry(session, item, entry)


def reconcile_target(session: Session, target_key: str) -> None:
    """Enqueue one derivation job for a missing profile entry."""

    source_item_id, job_kind = parse_target_key(target_key)
    item = session.get(IngestItem, source_item_id, options=(joinedload(IngestItem.intake),))
    if item is None:
        raise ValueError(f"no IngestItem with id={source_item_id}; cannot reconcile {target_key!r}")
    entry = _matching_entry_for_job(session, item, job_kind)
    if entry is None:
        raise ValueError(f"no matching derivation profile entry for {target_key!r}")

    params = {
        "ingest_item_id": source_item_id,
        "output_class": entry.output_class,
        "cache_root": str(derivation_cache_root()),
        **entry.params,
    }
    submit(
        session,
        entry.job_kind,
        params,
        required_resources=[dict(resource) for resource in entry.resources],
        priority=entry.priority,
        recon_domain=DOMAIN,
        recon_target_key=target_key,
        dedupe_key=f"{DOMAIN}:{target_key}",
    )


def discovery_upper_bound(session: Session) -> int | None:
    """Return the highest ingest-item id in the catalogue now, or None when there is no item."""

    upper: int | None = session.scalar(select(func.max(IngestItem.id)))
    return upper


@contextmanager
def discovery_run(upper: int) -> Iterator[_DiscoveryRecord]:
    """Bound every discovery page read inside the block and record where each one ended.

    A page reads no item whose id is above ``upper``, and sets the record's
    ``last_item_id`` to the id of the last item it read, or to ``None`` when
    it read none: a page's end is never computed apart from the read of the
    page. The run belongs to the calling context, may span several sessions,
    and holds nothing once the block exits.
    """

    record = _DiscoveryRecord()
    token = _DISCOVERY_RUN.set((upper, record))
    try:
        yield record
    finally:
        _DISCOVERY_RUN.reset(token)


def _live_prepared_statement(*, cursor: int | None, batch: int) -> Select[tuple[IngestItem]]:
    """One discovery page: items of registered, profiled intakes in id order."""

    query = (
        select(IngestItem)
        .join(Intake, IngestItem.intake_id == Intake.intake_id)
        .where(
            Intake.status == IntakeStatus.REGISTERED,
            Intake.requested_profile.is_not(None),
        )
        .order_by(IngestItem.id)
        .limit(batch)
    )
    preview_only = _preview_only_profile_names()
    if preview_only:
        # Such a profile wants nothing once the delivery has left the window's states.
        query = query.where(
            or_(
                Intake.requested_profile.not_in(preview_only),
                Intake.retention_state.in_(_PREVIEW_WINDOW_STATES),
            )
        )
    if cursor is not None:
        query = query.where(IngestItem.id > cursor)
    run = _DISCOVERY_RUN.get()
    if run is not None:
        query = query.where(IngestItem.id <= run[0])
    return query


def _live_prepared_items(
    session: Session,
    *,
    cursor: int | None,
    batch: int,
) -> list[IngestItem]:
    query = _live_prepared_statement(cursor=cursor, batch=batch).options(
        joinedload(IngestItem.intake),
        lazyload(IngestItem.derived_from_edges),
        lazyload(IngestItem.source_for_edges),
    )
    items = list(session.scalars(query))
    run = _DISCOVERY_RUN.get()
    if run is not None:
        run[1].last_item_id = items[-1].id if items else None
    return items


def _preview_only_profile_names() -> list[str]:
    """Profile names that have an entry and whose every entry, in every class, is preview-mode."""

    by_name: dict[str, list[DerivationEntry]] = {}
    for (_artifactclass, name), entries in _profiles.PROFILES.items():
        by_name.setdefault(name, []).extend(entries)
    return sorted(
        name
        for name, entries in by_name.items()
        if entries and all(_is_preview_mode(entry) for entry in entries)
    )


def _is_preview_mode(entry: DerivationEntry) -> bool:
    return entry.params.get("mode") == "preview"


@contextmanager
def intake_window_memo() -> Iterator[None]:
    """Evaluate each intake's preview window once for every selection made inside the block.

    The memo is keyed by intake id, so it may span several sessions, and it
    holds nothing once the block exits. It belongs to the calling context: a
    job handler on a worker thread never reads another thread's memo.
    """

    token = _WINDOW_MEMO.set({})
    try:
        yield
    finally:
        _WINDOW_MEMO.reset(token)


def camera_proxy_rule(session: Session, item: IngestItem) -> str | None:
    """Name the first matching rule with an original present, whatever the preview window."""
    rules = load_camera_proxy_rules(os.environ.get("SUTRADHARA_CAMERA_PROXY_RULES"))
    matches = _matching_rules(item.as_received_path, rules)
    if not matches:
        return None
    return _present_rules(
        session,
        item.intake_id,
        {item.id: (item.size_bytes, matches)},
        minimum_size=_PREVIEW_MIN_BYTES,
    ).get(item.id)


def derivation_entries_for_item(session: Session, item: IngestItem) -> tuple[DerivationEntry, ...]:
    """Select the prepared-profile entries wanted for one item, in their declared order."""
    intake = item.intake
    if intake is None or intake.status != IntakeStatus.REGISTERED:
        return ()
    return _select_entries(
        session,
        _ProfileEntries(intake.requested_profile),
        _Occurrence(
            as_received_path=item.as_received_path,
            size_bytes=item.size_bytes,
            artifactclass=item.artifactclass,
            logical_asset_hash=item.logical_asset_hash,
        ),
        suppression_safe=lambda: work_suppression_safe(session, item),
        is_original=lambda: _is_original(session, item.id),
        camera_proxy=lambda: camera_proxy_rule(session, item),
        window_open=lambda: _window_open(session, intake, now=_utcnow(), with_deadline=True),
    )


def derivation_entries_for_intake(
    session: Session,
    intake: Intake,
    *,
    now: dt.datetime | None = None,
    with_deadline: bool = True,
    with_window: bool = True,
    camera_proxy_skips: dict[int, str] | None = None,
) -> list[tuple[int, DerivationEntry]]:
    """Select the wanted entries of every original of one intake, as ``(item id, entry)``.

    The answer is ``derivation_entries_for_item``'s for each item no derivation
    edge names as its output, in item-id order then entry order, read as
    columns in one statement. ``with_deadline=False`` leaves out the clock, and
    only the clock, of the preview window: the caller then owes the comparison
    with ``preview_deadline`` for every preview-mode entry it is given.
    ``with_window=False`` leaves out the whole window (the intake's state, its
    hand-over attempt and the clock), so the answer is what the rule wants of
    the intake's originals whenever it is asked, as the morning report reads a
    delivery already handed over.
    ``camera_proxy_skips`` receives the rule name for each original whose
    preview-mode entry the camera rule drops, independently of the window.
    """

    profile_name = intake.requested_profile
    if intake.status != IntakeStatus.REGISTERED or profile_name is None:
        return []
    # Classes the profile gives nothing are not read; where every entry of a
    # class is preview-mode, neither are its rows below the size floor.
    whole: list[str] = []
    floored: list[str] = []
    for (artifactclass, name), entries in _profiles.PROFILES.items():
        if name != profile_name or not entries:
            continue
        preview_only = all(_is_preview_mode(entry) for entry in entries)
        (floored if preview_only else whole).append(artifactclass)
    wanted: list[Any] = []
    if whole:
        wanted.append(IngestItem.artifactclass.in_(whole))
    if floored:
        wanted.append(
            and_(
                IngestItem.artifactclass.in_(floored),
                IngestItem.size_bytes >= _PREVIEW_MIN_BYTES,
            )
        )
    if not wanted:
        return []
    rows = session.execute(
        select(
            IngestItem.id,
            IngestItem.as_received_path,
            IngestItem.size_bytes,
            IngestItem.artifactclass,
            IngestItem.disposition,
            IngestItem.logical_asset_hash,
        )
        .where(
            IngestItem.intake_id == intake.intake_id,
            or_(*wanted),
            ~select(AssetDerivation.id)
            .where(AssetDerivation.derived_item_id == IngestItem.id)
            .correlate(IngestItem)
            .exists(),
        )
        .order_by(IngestItem.id)
    ).all()
    if with_window:
        moment = now if now is not None else _utcnow()
    window_open: Callable[[], bool] = (
        _once(lambda: _window_open(session, intake, now=moment, with_deadline=with_deadline))
        if with_window
        else lambda: True
    )
    profile_entries = _ProfileEntries(profile_name)
    camera_answers: dict[int, str] | None = None

    def camera_rule_for_row(item_id: int) -> str | None:
        """On first demand, read presence for all eligible matching rows together."""
        nonlocal camera_answers
        if camera_answers is None:
            rules = load_camera_proxy_rules(os.environ.get("SUTRADHARA_CAMERA_PROXY_RULES"))
            matches: dict[int, tuple[int, tuple[_CameraProxyMatch, ...]]] = {}
            for candidate_id, path, size, artifactclass, _disposition, asset_hash in rows:
                occurrence = _Occurrence(path, size, artifactclass, asset_hash)
                if (
                    path.rsplit("/", 1)[-1].startswith("._")
                    or size < _PREVIEW_MIN_BYTES
                    or not any(_is_preview_mode(entry) for entry in profile_entries.of(occurrence))
                ):
                    continue
                matched = _matching_rules(path, rules)
                if matched:
                    matches[candidate_id] = (size, matched)
            camera_answers = _present_rules(
                session, intake.intake_id, matches, minimum_size=_PREVIEW_MIN_BYTES
            )
        rule = camera_answers.get(item_id)
        if rule is not None and camera_proxy_skips is not None:
            camera_proxy_skips[item_id] = rule
        return rule

    pairs: list[tuple[int, DerivationEntry]] = []
    for item_id, as_received_path, size_bytes, artifactclass, disposition, asset_hash in rows:
        entries = _select_entries(
            session,
            profile_entries,
            _Occurrence(as_received_path, size_bytes, artifactclass, asset_hash),
            suppression_safe=partial(_row_suppression_safe, session, item_id, disposition),
            # The statement above reads originals only.
            is_original=lambda: True,
            camera_proxy=partial(camera_rule_for_row, item_id),
            window_open=window_open,
        )
        pairs.extend((item_id, entry) for entry in entries)
    return pairs


def _select_entries(
    session: Session,
    profile_entries: _ProfileEntries,
    occurrence: _Occurrence,
    *,
    suppression_safe: Callable[[], bool],
    is_original: Callable[[], bool],
    camera_proxy: Callable[[], str | None],
    window_open: Callable[[], bool],
) -> tuple[DerivationEntry, ...]:
    """The selection rule, one body for the per-item and the grouped reader.

    An entry that is not preview-mode is kept unless work is safely suppressed
    for the item. A preview-mode entry is kept for an original (an item no
    derivation edge names as its output) of at least 1,000,000 bytes whose
    name does not start with ``._``, while the intake's window is open, unless
    the content is safely durable and already has a recorded preview. A paired
    camera proxy is excluded before the window is asked. Each callable is
    asked at most once, and for a preview-mode entry only after the name and
    the size.
    """

    candidates = profile_entries.of(occurrence)
    if not candidates:
        return ()
    safe = _once(suppression_safe)
    original = _once(is_original)
    camera = _once(camera_proxy)
    window = _once(window_open)
    kept: list[DerivationEntry] = []
    for entry in candidates:
        if not _is_preview_mode(entry):
            if not safe():
                kept.append(entry)
            continue
        if occurrence.as_received_path.rsplit("/", 1)[-1].startswith("._"):
            continue
        if occurrence.size_bytes < _PREVIEW_MIN_BYTES:
            continue
        if not original():
            continue
        if camera() is not None:
            continue
        if not window():
            continue
        if safe() and _content_has_preview(session, occurrence.logical_asset_hash):
            continue
        kept.append(entry)
    return tuple(kept)


class _ProfileEntries:
    """``entries_for`` under one profile name, asked once per class and media kind.

    The grouped reader shares one of these across an intake's rows; the
    per-item reader makes one for its item. Either way the entries are
    ``entries_for(class, profile, media_kind_for_path(path))``.
    """

    def __init__(self, profile_name: str | None) -> None:
        self._profile_name = profile_name
        self._kind_by_suffix: dict[str, MediaKind] = {}
        self._entries: dict[tuple[str, MediaKind], tuple[DerivationEntry, ...]] = {}

    def of(self, occurrence: _Occurrence) -> tuple[DerivationEntry, ...]:
        kind = self._media_kind(occurrence.as_received_path)
        key = (occurrence.artifactclass, kind)
        entries = self._entries.get(key)
        if entries is None:
            entries = self._entries[key] = entries_for(
                occurrence.artifactclass, self._profile_name, kind
            )
        return entries

    def _media_kind(self, path: str) -> MediaKind:
        # Cache the suffix only when the last dot has a non-dot before it
        # and a character after it. Ask the classifier directly for all
        # other names: pathlib's suffix for e.g. "..mov" varies by version.
        name = path.rpartition("/")[2]
        dot = name.rfind(".")
        if dot <= 0 or dot == len(name) - 1 or name.count(".", 0, dot) == dot:
            return media_kind_for_path(path)
        suffix = name[dot:]
        kind = self._kind_by_suffix.get(suffix)
        if kind is None:
            kind = self._kind_by_suffix[suffix] = media_kind_for_path(path)
        return kind


_ReadValue = TypeVar("_ReadValue")


def _once(read: Callable[[], _ReadValue]) -> Callable[[], _ReadValue]:
    """Return a callable that asks ``read`` on its first call and repeats the answer."""

    answers: list[_ReadValue] = []

    def cached() -> _ReadValue:
        if not answers:
            answers.append(read())
        return answers[0]

    return cached


def _row_suppression_safe(session: Session, item_id: int, disposition: str) -> bool:
    """``work_suppression_safe`` for a row read as columns; only a known-durable item is loaded."""

    if disposition != IngestDisposition.KNOWN_DURABLE:
        return False
    item = session.get(
        IngestItem,
        item_id,
        options=(
            lazyload(IngestItem.derived_from_edges),
            lazyload(IngestItem.source_for_edges),
        ),
    )
    return item is not None and work_suppression_safe(session, item)


def _is_original(session: Session, item_id: int) -> bool:
    """Whether no derivation edge names the item as its output, asked of the catalogue.

    The item's own edge collection is not read: once loaded it does not see an
    edge added by its column in the same session.
    """

    derived = session.scalar(
        select(
            select(AssetDerivation.id).where(AssetDerivation.derived_item_id == item_id).exists()
        )
    )
    return not derived


def _content_has_preview(session: Session, asset_hash: bytes) -> bool:
    """Whether any occurrence of this content, in any intake, has a valid preview fact."""

    candidates = session.scalars(
        select(IngestItem.item_metadata).where(
            IngestItem.logical_asset_hash == asset_hash,
            func.json_type(IngestItem.item_metadata, "$.preview_v1") == "object",
        )
    )
    return any(
        _preview_value((metadata or {}).get("preview_v1")) is not None for metadata in candidates
    )


def _window_open(
    session: Session,
    intake: Intake,
    *,
    now: dt.datetime,
    with_deadline: bool,
) -> bool:
    """Whether previews are still made for this intake: its state, then its events, then its clock."""

    memo = _WINDOW_MEMO.get()
    window = None if memo is None else memo.get(intake.intake_id)
    if window is None:
        window = _Window(admits=_window_admits(session, intake))
        if memo is not None:
            memo[intake.intake_id] = window
    if not window.admits:
        return False
    if not with_deadline or intake.handover_team_root is None:
        return True
    if not window.deadline_read:
        window.deadline = preview_deadline(session, intake)
        window.deadline_read = True
    return window.deadline is None or now < window.deadline


def _window_admits(session: Session, intake: Intake) -> bool:
    if intake.retention_state not in _PREVIEW_WINDOW_STATES:
        return False
    attempted = session.scalar(
        select(RetentionEvent.event_id)
        .where(
            RetentionEvent.intake_id == intake.intake_id,
            RetentionEvent.action == "handover_attempted",
        )
        .limit(1)
    )
    return attempted is None


def _utcnow() -> dt.datetime:
    return dt.datetime.now(dt.UTC)


def _matching_entries(session: Session, item: IngestItem) -> tuple[DerivationEntry, ...]:
    return derivation_entries_for_item(session, item)


def _matching_entry_for_job(
    session: Session, item: IngestItem, job_kind: str
) -> DerivationEntry | None:
    return next(
        (
            entry
            for entry in derivation_entries_for_item(session, item)
            if entry.job_kind == job_kind
        ),
        None,
    )


def _observe_entry(session: Session, item: IngestItem, entry: DerivationEntry) -> TargetObservation:
    return TargetObservation(
        target_key=make_target_key(item.id, entry.job_kind),
        desired=True,
        observed_state=(
            OBSERVED_PRESENT if _entry_facts_present(session, item, entry) else OBSERVED_MISSING
        ),
    )


def _entry_facts_present(session: Session, item: IngestItem, entry: DerivationEntry) -> bool:
    derivation_kinds = {fact.kind for fact in entry.produces if fact.fact_type == "derivation"}
    if derivation_kinds and not _source_has_derivations(session, item.id, derivation_kinds):
        return False

    index_kinds = {fact.kind for fact in entry.produces if fact.fact_type == "index"}
    if index_kinds == {PREVIEW_INDEX_KIND}:
        return preview_fact(item) is not None
    if index_kinds:
        if index_kinds != {_PFR_INDEX_KIND}:
            raise ValueError(
                "only pfr-index-v1 sidecar and preview-v1 fact observation is supported "
                f"before typed sidecars; got {sorted(index_kinds)!r}"
            )
        if not _has_pfr_sidecar(item):
            return False
    return True


def _source_has_derivations(session: Session, item_id: int, kinds: set[str]) -> bool:
    rows = session.scalars(
        select(AssetDerivation.kind).where(
            AssetDerivation.source_item_id == item_id,
            AssetDerivation.kind.in_(kinds),
        )
    ).all()
    return kinds.issubset(set(rows))


def _has_pfr_sidecar(item: IngestItem) -> bool:
    path = item.item_metadata.get("pfr_sidecar_path") if item.item_metadata else None
    if not isinstance(path, str) or not pfr_core_available():
        return False
    try:
        from sutradhara.pfr import pfr_sidecar_complete
    except (ImportError, AttributeError):
        LOGGER.warning(
            "optional format-anatomy installation is incompatible; ignoring PFR sidecar",
            exc_info=True,
        )
        return False

    return pfr_sidecar_complete(Path(path))


register_reconciler(DOMAIN)(
    Reconciler(
        enumerate_targets=enumerate_targets,
        observe=observe,
        reconcile_target=reconcile_target,
    )
)

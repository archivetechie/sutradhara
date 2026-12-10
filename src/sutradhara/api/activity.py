"""Read-model query for the operator-console activity view.

The activity API monitors durable gRPC receives and current share Receives.
Share rows are rebuilt from worker snapshots and landing files on every request;
catalogue ownership and validated markers resolve them without adding storage.
"""

from __future__ import annotations

import datetime as dt
import json
import logging
import stat
from pathlib import Path
from typing import Any

from sqlalchemy import Engine, select, union_all

from sutradhara import intake
from sutradhara.api.routes_devices import _receive_progress_payload
from sutradhara.api.routes_incoming import ADOPTION_FAILED_ATTENTION
from sutradhara.catalog.models import Intake
from sutradhara.catalog.session import make_session_factory
from sutradhara.grpc import store as grpc_store
from sutradhara.grpc.progress import ReceiveProgressRegistry
from sutradhara.grpc.status import intake_status
from sutradhara.intake_watch import TERMINAL_MARKERS
from sutradhara.verification_progress import VERIFICATION_PROGRESS_NAME, read_verification_progress
from sutradhara_receive import ReceiveError, read_bag_info

MAX_ACTIVITY_ROWS = 200
REFUSAL_QUERY_CHUNK_SIZE = 500
MIN_ACTIVITY_DAYS = 1
MAX_ACTIVITY_DAYS = 30
BAD_TERMINAL_STATUSES = {"quarantined", "discrepancy"}
TERMINAL_STATUSES = {"verified", "quarantined", "discrepancy", "aborted"}
_PATH_SEPARATORS = {"/", "\\"}
_PROGRESS_KEYS = (
    "bytesReceived",
    "bytesTotal",
    "verificationBytesVerified",
    "verificationBytesTotal",
)
logger = logging.getLogger(__name__)


def read_activity(
    engine: Engine,
    *,
    days: int = 7,
    now: dt.datetime | None = None,
    progress_registry: ReceiveProgressRegistry | None = None,
    share_receive: dict[str, Any] | None = None,
    landing_root: Path | None = None,
) -> dict[str, object]:
    """Return durable gRPC activity and this poll's current share observations."""

    if days < MIN_ACTIVITY_DAYS or days > MAX_ACTIVITY_DAYS:
        raise ValueError(f"days must be between {MIN_ACTIVITY_DAYS} and {MAX_ACTIVITY_DAYS}")

    local_now = _local_now(now)
    today_start = local_now.replace(hour=0, minute=0, second=0, microsecond=0)
    tomorrow_start = today_start + dt.timedelta(days=1)
    window_start = today_start - dt.timedelta(days=days - 1)

    rows = _grpc_intake_rows(engine)
    window_rows: list[tuple[grpc_store.GrpcIntake, dt.datetime]] = []
    today_rows: list[tuple[grpc_store.GrpcIntake, dt.datetime]] = []
    for row in rows:
        started_local = _aware(row.created_at).astimezone(local_now.tzinfo)
        if today_start <= started_local < tomorrow_start:
            today_rows.append((row, started_local))
        if window_start <= started_local < tomorrow_start:
            window_rows.append((row, started_local))

    ordered_window = sorted(
        window_rows,
        key=lambda item: (item[1], item[0].intake_id),
        reverse=True,
    )
    statuses = {row.intake_id: _status_for(row) for row, _started in ordered_window}
    refusals = _latest_refusals(
        engine,
        [
            row.intake_id
            for row, _started in ordered_window
            if statuses[row.intake_id][0] == "aborted"
        ],
    )
    modeled_rows = [
        _activity_row(row, refusals.get(row.intake_id), status_view=statuses[row.intake_id])
        for row, _started in ordered_window
    ]
    share_rows, memory_order = _share_activity_rows(engine, share_receive, landing_root)
    intakes = _merge_activity_rows(modeled_rows, share_rows, memory_order)
    grpc_by_id = {row.intake_id: row for row, _started in ordered_window}
    registry = progress_registry if progress_registry is not None else ReceiveProgressRegistry()
    # Use the status already observed for this row, and read progress only after
    # the cap. The existing helper owns all ledger/live/sidecar counter semantics.
    for item in intakes:
        identifier = str(item["intakeId"])
        if identifier not in grpc_by_id:
            continue
        row = grpc_by_id[identifier]
        status = str(item["status"])
        stage = (
            "copying_in"
            if status in {"streaming", "committing"}
            else "checking"
            if status == "verifying"
            else None
        )
        item["journeyStage"] = stage
        item["progress"] = None
        if stage is not None:
            progress = _receive_progress_payload(row, status, registry)
            item["progress"] = {key: progress[key] for key in _PROGRESS_KEYS}
    today_ids = {row.intake_id for row, _started in today_rows}
    verified_today = [
        row for row in modeled_rows if row["intakeId"] in today_ids and row["status"] == "verified"
    ]
    return {
        "summary": {
            "receivesToday": len(today_rows),
            "bytesVerifiedToday": _verified_bytes_today(verified_today),
            "openDiscrepancies": sum(
                1 for item in modeled_rows if item["status"] in BAD_TERMINAL_STATUSES
            ),
        },
        "intakes": intakes,
    }


def _grpc_intake_rows(engine: Engine) -> list[grpc_store.GrpcIntake]:
    factory = make_session_factory(engine)
    with factory() as session:
        rows = list(session.scalars(select(grpc_store.GrpcIntake)))
        for row in rows:
            session.expunge(row)
    return rows


def _latest_refusals(
    engine: Engine, intake_ids: list[str]
) -> dict[str, grpc_store.GrpcIntakeRefusal]:
    """Read displayed aborts in bounded batches, retaining the latest per receive."""
    if not intake_ids:
        return {}
    model = grpc_store.GrpcIntakeRefusal
    factory = make_session_factory(engine)
    latest: dict[str, grpc_store.GrpcIntakeRefusal] = {}
    with factory() as session:
        for start in range(0, len(intake_ids), REFUSAL_QUERY_CHUNK_SIZE):
            batch = intake_ids[start : start + REFUSAL_QUERY_CHUNK_SIZE]
            for refusal in session.scalars(
                select(model)
                .where(model.intake_id.in_(batch))
                .order_by(model.refused_at.desc(), model.id.desc())
            ):
                latest.setdefault(refusal.intake_id, refusal)
    return latest


def _refusal_attention(code: str, detail: str) -> dict[str, str] | None:
    """Format the last recorded refusal without publishing free commit diagnostics."""
    if code == "name_not_receivable":
        item = detail.split("\n", 1)[0]
        if item.startswith('cannot receive "'):
            item = item.removeprefix("cannot receive ")
        reason = (
            f"The archive cannot receive a name in this delivery: {item}"
            if item
            else "The archive cannot receive a name in this delivery."
        )
        next_action = (
            "Rename it on the source disk, then receive the delivery again. "
            "If the name looks right, ask the archive administrator."
        )
    elif code == "commit_refused":
        reason = "The archive refused this delivery when the station asked to finish it."
        next_action = "Keep the source disk and ask the archive administrator."
    else:
        return None
    return {"code": "receive_refused", "reason": reason, "next_action": next_action}


def _activity_row(
    row: grpc_store.GrpcIntake,
    refusal: grpc_store.GrpcIntakeRefusal | None = None,
    *,
    status_view: tuple[str, list[str]] | None = None,
) -> dict[str, object]:
    status, errors = _status_for(row) if status_view is None else status_view
    receipt_bytes = _receipt_bytes(row)
    started_at = _aware(row.created_at)
    return {
        "intakeId": row.intake_id,
        "batchLabel": row.label,
        "sourceLabel": _source_label(row),
        "deviceId": row.device_id or None,
        "operator": row.operator,
        "artifactclass": row.artifactclass,
        "status": status,
        "startedAt": _iso(started_at),
        "completedAt": _completed_at(row, status),
        "bytesTotal": receipt_bytes,
        "bytesReceived": receipt_bytes,
        "errors": errors,
        "checkPass": None,
        "attention": _refusal_attention(refusal.code, refusal.detail)
        if status == "aborted" and refusal is not None
        else None,
    }


def _status_for(row: grpc_store.GrpcIntake) -> tuple[str, list[str]]:
    view = intake_status(row)
    return view.status, view.errors


def _source_label(row: grpc_store.GrpcIntake) -> str:
    if row.card_id:
        return row.card_id
    if row.device_id and row.source_kind in {"card", "drive"}:
        return row.device_id
    if row.source_ref and not _looks_like_path(row.source_ref):
        return row.source_ref
    return row.source_kind or row.intake_id


def _looks_like_path(value: str) -> bool:
    return any(separator in value for separator in _PATH_SEPARATORS)


def _receipt_bytes(row: grpc_store.GrpcIntake) -> int | None:
    path = Path(row.landing_root) / row.intake_id / "receive-receipts.jsonl"
    if not path.exists():
        return None
    total = 0
    try:
        data = path.read_bytes()
        text = data[: data.rfind(b"\n") + 1].decode("utf-8")
        for line in text.splitlines():
            if not line:
                continue
            payload = json.loads(line)
            total += int(payload["bytes"])
    except Exception:
        logger.debug("failed to read receive receipt bytes from %s", path, exc_info=True)
        return None
    return total


def _verified_bytes_today(rows: list[dict[str, object]]) -> int | None:
    if not rows:
        return 0
    total = 0
    for row in rows:
        value = row["bytesTotal"]
        if value is None:
            return None
        total += int(value)
    return total


def _completed_at(row: grpc_store.GrpcIntake, status: str) -> str | None:
    if status not in TERMINAL_STATUSES:
        return None
    if status == "verified":
        marker_value = _marker_timestamp(row, "intake.verified.json", "registered_at")
        if marker_value is not None:
            return marker_value
    if status == "quarantined":
        marker_value = _marker_timestamp(row, "intake.quarantined.json", "quarantined_at")
        if marker_value is not None:
            return marker_value
    if status == "discrepancy":
        marker_value = _marker_timestamp(row, "intake.discrepancy.json", None)
        if marker_value is not None:
            return marker_value
    return _iso(_aware(row.updated_at))


def _marker_timestamp(
    row: grpc_store.GrpcIntake,
    marker_name: str,
    payload_key: str | None,
) -> str | None:
    marker = Path(row.landing_root) / row.intake_id / marker_name
    if not marker.exists():
        return None
    if payload_key is not None:
        try:
            payload = json.loads(marker.read_text(encoding="utf-8"))
        except Exception:
            logger.debug("failed to read activity marker %s", marker, exc_info=True)
            payload = None
        if isinstance(payload, dict):
            value = payload.get(payload_key)
            if isinstance(value, str) and value:
                try:
                    return _iso(_parse_datetime(value))
                except ValueError:
                    pass
    try:
        return _iso(dt.datetime.fromtimestamp(marker.stat().st_mtime, tz=dt.UTC))
    except OSError:
        return None


def _parse_datetime(value: str) -> dt.datetime:
    normalized = value[:-1] + "+00:00" if value.endswith("Z") else value
    return _aware(dt.datetime.fromisoformat(normalized))


def _local_now(now: dt.datetime | None) -> dt.datetime:
    if now is None:
        return dt.datetime.now().astimezone()
    if now.tzinfo is None:
        return now.replace(tzinfo=dt.datetime.now().astimezone().tzinfo)
    return now


def _aware(value: dt.datetime) -> dt.datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=dt.UTC)
    return value.astimezone(dt.UTC)


def _iso(value: dt.datetime) -> str:
    return _aware(value).isoformat()


def _directory_identity(path: Path) -> tuple[int, int] | None:
    """Observe a real directory, preserving lookup errors for the calling step."""
    found = path.lstat()
    if not stat.S_ISDIR(found.st_mode):
        return None
    return found.st_dev, found.st_ino


def _marker_observation(path: Path, identity: tuple[int, int]) -> str:
    """Validate positive markers against this step's opening directory identity.

    An error on one marker does not hide a later positive marker. Identity
    lookup errors propagate so disk and memory callers can apply their distinct
    dispositions without turning an indeterminate lookup into absence.
    """
    indeterminate = False
    for name in TERMINAL_MARKERS:
        try:
            (path / name).stat()
        except FileNotFoundError:
            continue
        except OSError:
            logger.debug("indeterminate share marker at %s", path / name, exc_info=True)
            indeterminate = True
        else:
            return "terminal" if _directory_identity(path) == identity else "replaced"
    return "indeterminate" if indeterminate else "absent"


def _share_start(path: Path) -> str | None:
    """Apply the catalogue's sentinel start rule; damage leaves an undated row."""
    try:
        if not stat.S_ISREG((path / "intake.json").stat().st_mode):
            return None
        start = intake._sentinel_receive_start(path.name, intake._read_json(path / "intake.json"))
        return _iso(start) if start is not None else None
    except Exception:
        logger.debug("failed to date share delivery at %s", path, exc_info=True)
        return None


def _share_row(
    identifier: str,
    *,
    label: str | None,
    operator: str | None,
    artifactclass: str | None,
    started_at: str | None,
    check_pass: int,
    bytes_done: int | None = None,
    bytes_total: int | None = None,
    failed: bool = False,
    failed_at: str | None = None,
) -> dict[str, Any]:
    """Build the fixed share wire shape for this request's observation."""
    return {
        "intakeId": identifier,
        "batchLabel": label,
        "sourceLabel": "share",
        "deviceId": None,
        "operator": operator,
        "artifactclass": artifactclass,
        "status": "receive_failed"
        if failed and check_pass == 1
        else "check_failed"
        if failed
        else "verifying",
        "startedAt": started_at,
        "completedAt": failed_at,
        "bytesTotal": bytes_total,
        "bytesReceived": None,
        "errors": [],
        "journeyStage": "needs_attention" if failed else "checking",
        "checkPass": check_pass,
        "progress": None
        if failed
        else {
            "bytesReceived": None,
            "bytesTotal": None,
            "verificationBytesVerified": bytes_done,
            "verificationBytesTotal": bytes_total,
        },
        "attention": (
            dict(ADOPTION_FAILED_ATTENTION)
            if check_pass == 1
            else {
                "code": "receive_check_failed",
                "reason": "The second check of this delivery failed; it is retried automatically.",
                "next_action": "If it keeps failing, ask the archive administrator.",
            }
        )
        if failed
        else None,
    }


def _owned_share_ids(engine: Engine, candidates: set[str]) -> set[str]:
    """Read both owner tables afresh with at most 500 total binds per statement."""
    if not candidates:
        return set()
    identifiers = sorted(candidates)
    owners = union_all(select(Intake.intake_id), select(grpc_store.GrpcIntake.intake_id)).subquery()
    owned: set[str] = set()
    with make_session_factory(engine)() as session:
        for offset in range(0, len(identifiers), 500):
            chunk = identifiers[offset : offset + 500]
            owned.update(
                session.scalars(select(owners.c.intake_id).where(owners.c.intake_id.in_(chunk)))
            )
    return owned


def _share_activity_rows(
    engine: Engine,
    share_receive: dict[str, Any] | None,
    landing_root: Path | None,
) -> tuple[dict[str, dict[str, Any]], list[str]]:
    """Rebuild share candidates in scan order, retaining nothing beyond this GET."""
    live = share_receive.get("live") if share_receive is not None else None
    failures = sorted(
        share_receive.get("failed", []) if share_receive is not None else [],
        key=lambda item: item["failed_at"],
        reverse=True,
    )
    memory_order = ([live["intake_id"]] if live is not None else []) + [
        entry["intake_id"] for entry in failures
    ]
    disk: dict[str, tuple[Path, tuple[int, int], dict[str, Any]]] = {}
    terminal: set[str] = set()
    children: list[Path] = []
    if landing_root is not None:
        try:
            children = list(landing_root.iterdir())
        except OSError:
            logger.debug("failed to list share landing root %s", landing_root, exc_info=True)
    for child in children:
        # (1)-(2): inspect the entry itself, never a symlink target.
        if child.name.startswith("."):
            continue
        try:
            identity = _directory_identity(child)
        except OSError:
            logger.debug("failed to identify share directory %s", child, exc_info=True)
            continue
        if identity is None:
            continue
        # (3)-(4): stationary nonregular inputs must never reach a reader.
        try:
            if not stat.S_ISREG((child / VERIFICATION_PROGRESS_NAME).stat().st_mode):
                continue
            progress = read_verification_progress(child)
            if progress is None or progress.state not in {"running", "failed"}:
                continue
            if not stat.S_ISREG((child / "bag-info.txt").stat().st_mode):
                continue
            labels = read_bag_info(child / "bag-info.txt")
            if labels.get("Source-Kind") != "share" or labels.get("Intake-Id") != child.name:
                continue
        except (OSError, ReceiveError, ValueError, OverflowError, RecursionError, TypeError):
            logger.debug("failed to read share candidate %s", child, exc_info=True)
            continue
        # (5): sentinel damage affects the date only.
        started = _share_start(child)
        # (6): only a marker with a matching identity is terminal evidence.
        try:
            observation = _marker_observation(child, identity)
        except OSError:
            logger.debug("failed share marker identity at %s", child, exc_info=True)
            continue
        if observation == "terminal":
            terminal.add(child.name)
        if observation != "absent":
            continue
        disk[child.name] = (
            child,
            identity,
            _share_row(
                child.name,
                label=labels.get("Label") or None,
                operator=labels.get("Operator") or None,
                artifactclass=labels.get("Artifact-Class") or None,
                started_at=started,
                check_pass=2,
                bytes_done=progress.bytes_verified,
                bytes_total=progress.bytes_total,
                failed=progress.state == "failed",
            ),
        )

    # (7): the fresh ownership read includes memory even after a failed listing.
    owned = _owned_share_ids(engine, set(disk) | set(memory_order))
    disk = {
        identifier: candidate for identifier, candidate in disk.items() if identifier not in owned
    }
    # (7a): recheck markers after the query, then close an all-absent observation.
    for identifier, (child, identity, _row) in list(disk.items()):
        try:
            observation = _marker_observation(child, identity)
            if observation == "terminal":
                terminal.add(identifier)
            if observation == "absent" and _directory_identity(child) == identity:
                continue
        except OSError:
            logger.debug("failed final share directory check at %s", child, exc_info=True)
        del disk[identifier]
    # (8): direct memory lookups do not depend on root enumeration or a sidecar.
    if landing_root is not None:
        for identifier in dict.fromkeys(memory_order):
            if identifier in owned:
                continue
            child = landing_root / identifier
            try:
                identity = _directory_identity(child)
                if identifier in disk and identity != disk[identifier][1]:
                    del disk[identifier]
                if identity is None:
                    continue
                observation = _marker_observation(child, identity)
                if observation == "terminal":
                    terminal.add(identifier)
                elif observation == "replaced":
                    disk.pop(identifier, None)
            except OSError:
                logger.debug("failed memory share directory check at %s", child, exc_info=True)
    winners: dict[str, dict[str, Any]] = {}
    if live is not None:
        winners[live["intake_id"]] = _share_row(
            live["intake_id"],
            label=live["name"],
            operator=live["operator"],
            artifactclass=live["artifactclass"],
            started_at=live["started_at"],
            check_pass=1,
            bytes_done=live["bytes_done"],
            bytes_total=live["bytes_total"],
        )
    for entry in reversed(failures):
        winners[entry["intake_id"]] = _share_row(
            entry["intake_id"],
            label=entry["name"],
            operator=entry["operator"],
            artifactclass=entry["artifactclass"],
            started_at=entry["started_at"],
            check_pass=1,
            failed=True,
            failed_at=entry["failed_at"],
        )
    winners.update({identifier: candidate[2] for identifier, candidate in disk.items()})
    excluded = owned | terminal
    return (
        {identifier: row for identifier, row in winners.items() if identifier not in excluded},
        memory_order,
    )


def _merge_activity_rows(
    grpc_rows: list[dict[str, object]],
    share_rows: dict[str, dict[str, Any]],
    memory_order: list[str],
) -> list[dict[str, object]]:
    """Reserve each eligible memory id's winner before filling and capping the page."""
    grpc_by_id = {str(row["intakeId"]): row for row in grpc_rows}
    order = dict.fromkeys(
        [
            identifier
            for identifier in memory_order
            if identifier in grpc_by_id or identifier in share_rows
        ]
        + sorted(share_rows)
        + list(grpc_by_id)
    )
    return [
        grpc_by_id[identifier] if identifier in grpc_by_id else share_rows[identifier]
        for identifier in list(order)[:MAX_ACTIVITY_ROWS]
    ]

"""`sutra archive` commands for REM-OBJECT artifactclass bundling and restore."""

from __future__ import annotations

import datetime as dt
import fcntl
import json
import math
import os
import re
import time
from pathlib import Path
from typing import IO, cast
from zoneinfo import ZoneInfo

import click
from sqlalchemy import select
from sqlalchemy.orm import Session

from sutradhara.archive_bundle import (
    MemberNamingError,
    bundle_artifactclasses,
    record_review_decision,
)
from sutradhara.archive_enqueue import (
    ArchiveEnqueueError,
    BatchScanHeld,
    EnqueueItem,
    enqueue_held_deliveries,
    enqueue_intake_batch,
    scan_enqueue_batch,
)
from sutradhara.archive_fanout import (
    FlushPreflightShort,
    HmacManifestSigner,
    ManifestSigningError,
    RemArchiveBuilder,
    flush_bundle,
)
from sutradhara.archive_predicate import build_archive_predicate_audit
from sutradhara.archive_report import render_report
from sutradhara.archive_restore import (
    ArchiveRestoreError,
    RemArchiveExtractor,
    RestoreNameError,
    resolve_member_asset_hash,
)
from sutradhara.archive_submission import ArchiveSubmissionError, archive_submission
from sutradhara.archive_sweeper import sweep_bundles
from sutradhara.archive_window import OPERATOR_SENTENCES, WindowConfig, next_deadline, run_window
from sutradhara.artifactclass_policy import (
    apply_artifactclass_policy_file,
    get_artifactclass_policy,
)
from sutradhara.backend.factory import backend_from_row
from sutradhara.backend.port import StorageBackend
from sutradhara.bundle_group import basis_pool_ids
from sutradhara.bundle_group_report import render_policy_apply_report
from sutradhara.catalog.models import ArtifactClassPool, Backend, Bundle, Pool, Submission
from sutradhara.catalog.session import make_engine, make_read_only_engine, session_scope
from sutradhara.durability import BundleTarget, durable_placements
from sutradhara.hdcache.manager import (
    PrivacyOverride,
    RestoreDenied,
    RestoreManagerError,
    restore_to_path,
)
from sutradhara.jobs.handlers.bundle_sweep import sweep_backends
from sutradhara.replication import WritableStorageBackend
from sutradhara.share_probe import probe_configuration
from sutradhara.staging import StagingHeld

# Site settings (what can differ between sites is configuration): each is an
# environment variable with the default the site kit relies on, read through
# ``_site_setting`` by the window, ``enqueue-held`` and the report alike.
_ENQUEUE_LOCK_SETTING = "SUTRA_ENQUEUE_LOCK_PATH"
_WINDOW_LOG_SETTING = "SUTRA_WINDOW_LOG_PATH"
_WINDOW_TIMEZONE_SETTING = "SUTRA_WINDOW_TIMEZONE"
_SITE_SETTING_DEFAULTS = {
    _ENQUEUE_LOCK_SETTING: "/run/sutradhara/enqueue-held.lock",
    _WINDOW_LOG_SETTING: "/var/lib/sutradhara/window.jsonl",
    _WINDOW_TIMEZONE_SETTING: "Asia/Kolkata",
}

# The window tries the enqueue lock every 5 s for up to 1,800 s (contract W4).
_WINDOW_LOCK_POLL_SECONDS = 5
_WINDOW_LOCK_WAIT_SECONDS = 1800
_UNTIL_PATTERN = re.compile(r"([01][0-9]|2[0-3]):([0-5][0-9])")


@click.group("archive")
def archive_group() -> None:
    """Archive artifactclass policy, bundles, review, and restore."""


@archive_group.group("artifactclass")
def artifactclass_group() -> None:
    """Manage artifactclass policy documents."""


@artifactclass_group.command("apply")
@click.argument("artifactclass")
@click.argument("policy_path", type=click.Path(exists=True, dir_okay=False))
def artifactclass_apply(artifactclass: str, policy_path: str) -> None:
    """Strict-validate and apply an artifactclass TOML policy."""
    engine = make_engine()
    with session_scope(engine) as session:
        policy, report = apply_artifactclass_policy_file(session, artifactclass, policy_path)
        # Rendered inside the session: the report is a value built from catalog
        # rows, but it is only meaningful next to the apply that produced it.
        rendered = render_policy_apply_report(report)
    click.echo(
        f"Applied {artifactclass!r}: ruleset={policy.ruleset!r}, pools={len(policy.placements)}"
    )
    # Bundle groups are derived, never declared — this is the operator's only
    # read-back of which classes now share a crate (§2).
    click.echo(rendered)


@archive_group.group("bundle")
def bundle_group() -> None:
    """Manage durable bundle accumulators."""


@archive_group.group("submission")
def submission_group() -> None:
    """Archive frozen arrangement submissions."""


@archive_group.command("predicate-audit")
@click.option(
    "--output",
    type=click.Path(dir_okay=False, path_type=Path),
    required=True,
    help="Write the reusable JSON audit artifact to this path.",
)
@click.option("--force", is_flag=True, help="Replace an existing output artifact.")
def predicate_audit(output: Path, force: bool) -> None:
    """Report retention-passed intakes with an incomplete archive state."""

    if output.exists() and not force:
        raise click.ClickException(f"output already exists: {output}; pass --force to replace it")
    engine = make_read_only_engine()
    try:
        with Session(engine) as session:
            report = build_archive_predicate_audit(session)
    finally:
        engine.dispose()
    output.parent.mkdir(parents=True, exist_ok=True)
    temporary = output.with_name(f".{output.name}.{os.getpid()}.tmp")
    try:
        temporary.write_text(
            json.dumps(report, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        temporary.replace(output)
    finally:
        temporary.unlink(missing_ok=True)
    summary = report["summary"]
    if not isinstance(summary, dict):
        raise click.ClickException("archive predicate audit returned an invalid summary")
    click.echo(
        f"wrote {output}: audited={summary['audited_intakes']} "
        f"affected={summary['affected_intakes']} clean={summary['clean']}"
    )


@submission_group.command("accumulate")
@click.argument("submission_id")
def submission_accumulate(submission_id: str) -> None:
    """Append one arrangement submission to its bundle group's accumulator.

    A submission no longer builds an object of its own. It converges on the
    group accumulator and the sweeper (`sutra archive bundle sweep`) seals that
    accumulator when it is full or overdue, so this command writes catalog rows
    and touches no backend. The submission reports `archived` only once every
    member sits in a sealed bundle with enough verified copies.
    """
    engine = make_engine()
    with session_scope(engine) as session:
        if session.get(Submission, submission_id) is None:
            raise click.ClickException(f"no submission {submission_id!r}")
        try:
            result = archive_submission(session, submission_id)
        except ArchiveSubmissionError as exc:
            raise click.ClickException(str(exc)) from exc
        lines = [
            f"{'already accumulated' if result.noop else 'accumulated'} "
            f"{result.submission_id}: archived={result.archived}"
        ]
        for bundle_id in result.bundle_ids:
            bundle = session.get(Bundle, bundle_id)
            status = "?" if bundle is None else bundle.status
            copies = list(result.copies_by_bundle.get(bundle_id, ()))
            lines.append(f"  bundle {bundle_id} status={status} copies={copies}")
    for line in lines:
        click.echo(line)


@bundle_group.command("enqueue")
@click.argument("artifactclass")
@click.argument("asset_hash_hex")
@click.argument("source_path", type=click.Path(exists=True, dir_okay=False))
@click.option(
    "--scan-root",
    type=click.Path(exists=True, file_okay=False, path_type=Path),
    required=True,
    help=(
        "Source tree root the class ruleset is written against. "
        "SOURCE_PATH must live under it; the member's rule-matched path is "
        "its path relative to this root."
    ),
)
@click.option(
    "--member-path",
    default=None,
    help="Override the name stored inside the archive (default: the scan-root-relative path).",
)
@click.option(
    "--staging-dir",
    type=click.Path(file_okay=False),
    default=None,
    help="Directory for copy-on-write staging transforms.",
)
@click.option("--rem-bin", default="rem", show_default=True, help="rem CLI binary.")
def bundle_enqueue(
    artifactclass: str,
    asset_hash_hex: str,
    source_path: str,
    scan_root: Path,
    member_path: str | None,
    staging_dir: str | None,
    rem_bin: str,
) -> None:
    """Stage and add an existing logical asset to an artifactclass open bundle.

    A wrapper over a one-member enqueue batch: the class ruleset scan runs at
    enqueue-batch grain against ``--scan-root``, and the reported bundle is the
    one the member actually landed in — an include-alone member routes to its
    own funnel bundle, not the group accumulator.

    ``--scan-root`` is required, deliberately. Rules match paths relative to
    the scan root, so deriving it from the file (its parent directory) would
    hand rem a root under which ``proxies/x.mov`` is just ``x.mov`` and a rule
    scoped ``proxies/**`` would never fire — the member would be silently
    enqueued and archived. Only the operator knows which tree the class's
    ruleset was written against, so the command asks instead of guessing.
    """
    expected_hash = bytes.fromhex(asset_hash_hex)
    source = Path(source_path).resolve()
    root = Path(scan_root).resolve()
    try:
        relative_path = source.relative_to(root)
    except ValueError as exc:
        raise click.ClickException(
            f"source {source} is not under --scan-root {root}; "
            "rules match paths relative to the scan root, so a source outside "
            "it has no path a path-scoped rule could match"
        ) from exc
    engine = make_engine()
    held_summary: dict[str, object] | None = None
    message: str | None = None
    with session_scope(engine) as session:
        policy = get_artifactclass_policy(session, artifactclass)
        item = EnqueueItem(
            logical_asset_hash=expected_hash,
            source_path=source,
            member_path=relative_path.as_posix(),
            archive_path=member_path,
        )
        try:
            result = scan_enqueue_batch(
                session,
                artifactclass=artifactclass,
                policy=policy,
                scan_root=root,
                items=[item],
                staging_root=_staging_root(source_path, staging_dir),
                rem_bin=rem_bin,
            )
        except StagingHeld as exc:
            held_summary = exc.summary
            result = None
        except (ArchiveEnqueueError, MemberNamingError) as exc:
            raise click.ClickException(_enqueue_error_text(exc)) from exc
        if result is not None:
            if result.enqueued:
                # Member grain (§5, P1 residue F6): report the bundle this
                # member actually landed in — `EnqueuedMember.bundle_id` is
                # copied straight off the member's own catalog row, never a
                # group-wide accumulator lookup, which would misreport an
                # include-alone funnel routing.
                member = result.enqueued[0]
                message = f"enqueued {member.member_path!r} in bundle {member.bundle_id}"
            else:
                message = (
                    f"not enqueued: {item.member_path!r} matched scan verdicts "
                    f"(excluded={list(result.excluded_prefixes)} "
                    f"blob={list(result.blob_prefixes)})"
                )
    if held_summary is not None:
        raise click.ClickException(json.dumps(held_summary, indent=2, sort_keys=True))
    if message is not None:
        click.echo(message)


@bundle_group.command("enqueue-intake")
@click.argument("intake_id")
@click.option(
    "--staging-dir",
    type=click.Path(file_okay=False),
    default=None,
    help="Directory for copy-on-write staging transforms.",
)
@click.option("--rem-bin", default="rem", show_default=True, help="rem CLI binary.")
def bundle_enqueue_intake(
    intake_id: str,
    staging_dir: str | None,
    rem_bin: str,
) -> None:
    """Enqueue a registered intake's items, one ruleset scan per (class, tree root)."""
    engine = make_engine()
    lines: list[str] = []
    held_summary: dict[str, object] | None = None
    with session_scope(engine) as session:
        try:
            results = enqueue_intake_batch(
                session,
                intake_id=intake_id,
                staging_root=None if staging_dir is None else Path(staging_dir),
                rem_bin=rem_bin,
            )
        except StagingHeld as exc:
            # A hold must SURVIVE the failure that produced it: staging wrote
            # `held` on the bundle before raising, and raising from inside the
            # session scope would roll that write back with everything else —
            # the operator would then see a hold message with no held bundle to
            # review. The summary is carried out and raised after the commit.
            held_summary = exc.summary
            results = []
        except (ArchiveEnqueueError, MemberNamingError) as exc:
            raise click.ClickException(_enqueue_error_text(exc)) from exc
        for result in results:
            bundle_ids = sorted({member.bundle_id for member in result.enqueued})
            lines.append(
                f"{result.artifactclass}: enqueued={len(result.enqueued)} "
                f"bundles={bundle_ids} "
                f"excluded={list(result.excluded_prefixes)} "
                f"blob={list(result.blob_prefixes)}"
            )
    for line in lines:
        click.echo(line)
    if held_summary is not None:
        raise click.ClickException(json.dumps(held_summary, indent=2, sort_keys=True))


def _enqueue_error_text(exc: Exception) -> str:
    if isinstance(exc, BatchScanHeld):
        return json.dumps(exc.summary, indent=2, sort_keys=True)
    return str(exc)


def _site_setting(name: str) -> str:
    """Read one site setting, or its default; an invalid value is a configuration error."""
    value = os.environ.get(name)
    if value is None:
        value = _SITE_SETTING_DEFAULTS[name]
    if name == _WINDOW_TIMEZONE_SETTING:
        try:
            if not value:
                raise ValueError("empty")
            ZoneInfo(value)
        except (KeyError, ValueError, OSError) as exc:
            # An unknown name is ZoneInfoNotFoundError (a KeyError), a malformed
            # one ValueError, a directory's name OSError.
            raise click.ClickException(
                f"{name} must be an IANA time zone name; got {value!r}"
            ) from exc
    elif not os.path.isabs(value):
        raise click.ClickException(f"{name} must be an absolute path; got {value!r}")
    return value


@archive_group.command("enqueue-held")
def enqueue_held() -> None:
    """Enqueue held deliveries under the shared, whole-pass nonblocking lock."""
    lockfile = Path(_site_setting(_ENQUEUE_LOCK_SETTING))
    lockfile.parent.mkdir(parents=True, exist_ok=True)
    with lockfile.open("a+") as lock:
        try:
            fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            # The holder runs the same pass, so a skipped pass is not a failure
            # (a failed unit every 15 minutes of every night would bury real ones).
            click.echo("skipped: a window or another enqueue-held pass holds the lock")
            return
        try:
            with session_scope(make_engine()) as session:
                try:
                    visited = enqueue_held_deliveries(session)
                except (ArchiveEnqueueError, MemberNamingError, StagingHeld) as exc:
                    raise click.ClickException(_enqueue_error_text(exc)) from exc
            for intake_id in visited:
                click.echo(intake_id)
        finally:
            fcntl.flock(lock.fileno(), fcntl.LOCK_UN)


def _window_now() -> dt.datetime:
    return dt.datetime.now(dt.UTC)


def _window_sleep(seconds: float) -> None:
    time.sleep(seconds)


def _parse_until(ctx: click.Context, param: click.Parameter, value: str | None) -> dt.time | None:
    if value is None:
        return None
    match = _UNTIL_PATTERN.fullmatch(value)
    if match is None:
        raise click.BadParameter("expected a 24-hour wall time as HH:MM")
    return dt.time(int(match.group(1)), int(match.group(2)))


def _window_configuration() -> tuple[WindowConfig, str, str]:
    """Read the window's settings; each failure names its variable (exit 1)."""
    serial = os.environ.get("SUTRA_WINDOW_LIBRARY_SERIAL", "")
    if not serial.strip():
        raise click.ClickException(
            "SUTRA_WINDOW_LIBRARY_SERIAL must be set to the library's serial"
        )
    bay = os.environ.get("SUTRA_WINDOW_BAY", "")
    if not (bay.isascii() and bay.isdigit()):
        raise click.ClickException(
            f"SUTRA_WINDOW_BAY must be the drive bay as digits only; got {bay!r}"
        )
    raw_rate = os.environ.get("SUTRA_WINDOW_RATE_BYTES_PER_S", "")
    try:
        rate = float(raw_rate)
    except ValueError:
        rate = math.nan
    if not math.isfinite(rate) or rate <= 0:
        raise click.ClickException(
            "SUTRA_WINDOW_RATE_BYTES_PER_S must be a finite number greater than zero; "
            f"got {raw_rate!r}"
        )
    try:
        probe_paths, probe_timeout = probe_configuration()
    except ValueError as exc:
        raise click.ClickException(str(exc)) from exc
    lock_path = _site_setting(_ENQUEUE_LOCK_SETTING)
    log_path = _site_setting(_WINDOW_LOG_SETTING)
    zone = ZoneInfo(_site_setting(_WINDOW_TIMEZONE_SETTING))
    config = WindowConfig(
        library_serial=serial,
        bay=int(bay),
        rate_bytes_per_s=rate,
        probe_paths=probe_paths,
        probe_timeout_s=probe_timeout,
        timezone=zone,
    )
    return config, lock_path, log_path


def _take_window_lock(lock: IO[str]) -> None:
    """Take the enqueue lock, waiting for a pass that started at the same second."""

    def attempt() -> bool:
        try:
            fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return False
        return True

    if attempt():
        return
    started = _window_now()
    click.echo(
        "waiting for the enqueue lock (an enqueue-held pass or another window holds it), "
        f"up to {_WINDOW_LOCK_WAIT_SECONDS} s"
    )
    while True:
        _window_sleep(_WINDOW_LOCK_POLL_SECONDS)
        waited = int((_window_now() - started).total_seconds())
        if attempt():
            click.echo(f"enqueue lock taken after {waited} s")
            return
        if waited >= _WINDOW_LOCK_WAIT_SECONDS:
            raise click.ClickException("another window or enqueue-held pass holds the lock")


@archive_group.group("window", invoke_without_command=True)
@click.option(
    "--until",
    callback=_parse_until,
    default=None,
    metavar="HH:MM",
    help="Wall time in the site's zone at which the window ends (its next occurrence).",
)
@click.pass_context
def window_group(ctx: click.Context, until: dt.time | None) -> None:
    """Write waiting batches to tape until HH:MM; `report` prints the morning report.

    The window holds the enqueue lock from start to end and runs the held
    enqueue pass itself each cycle. It exits 0 at its deadline (or when the
    next batch cannot finish in the time left), 2 when someone must act, and 1
    on a configuration error, a lock it could not take or an exception.
    """
    if ctx.invoked_subcommand is not None:
        if until is not None:
            raise click.UsageError("--until belongs to the window itself, not to a subcommand")
        return
    if until is None:
        raise click.UsageError("--until HH:MM is required")
    started = _window_now()
    config, lock_path, log_path = _window_configuration()
    # The deadline is fixed at the start and still governs after a wait for the lock.
    deadline = next_deadline(started, until, config.timezone)
    lockfile = Path(lock_path)
    lockfile.parent.mkdir(parents=True, exist_ok=True)
    with lockfile.open("a+") as lock:
        _take_window_lock(lock)
        try:
            result = run_window(
                make_engine(),
                until=deadline,
                config=config,
                log_path=Path(log_path),
                now=_window_now,
                sleep=_window_sleep,
                notice=click.echo,
            )
        finally:
            fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
    click.echo(result.stop_reason)
    if result.exit_code != 0:
        click.echo(OPERATOR_SENTENCES[result.stop_reason])
    ctx.exit(result.exit_code)


@window_group.command("report")
def window_report() -> None:
    """Print the morning report: last night's window, what to do, what is waiting.

    Read-only: it opens the catalogue read-only and writes nothing anywhere.
    """
    log_path = Path(_site_setting(_WINDOW_LOG_SETTING))
    zone = ZoneInfo(_site_setting(_WINDOW_TIMEZONE_SETTING))
    engine = make_read_only_engine()
    try:
        with Session(engine) as session:
            text = render_report(session, log_path, zone=zone)
    finally:
        engine.dispose()
    click.echo(text)


@bundle_group.command("flush")
@click.argument("bundle_id")
@click.option(
    "--deliverables-dir",
    type=click.Path(file_okay=False),
    default=None,
    help="Directory for customer manifest receipts.",
)
@click.option("--rem-bin", default="rem", show_default=True, help="rem CLI binary.")
@click.option("--key-epoch", default=None, help="Key epoch for rem-encrypt-v1 pools.")
@click.option(
    "--manifest-signing-key-file",
    type=click.Path(exists=True, dir_okay=False),
    default=None,
    help="Raw HMAC key file for customer manifest receipts.",
)
def bundle_flush(
    bundle_id: str,
    deliverables_dir: str | None,
    rem_bin: str,
    key_epoch: str | None,
    manifest_signing_key_file: str | None,
) -> None:
    """Force-flush one open bundle to its bundle group's basis pools.

    Force-flush is **group grain**, not class grain: the bundle holds every
    class whose storage placement matches, so sealing it here seals other
    classes' material too, at whatever fill it has reached. The command reports
    that fill and those classes before it seals, because an operator sealing a
    12%-full accumulator to get one class's material onto tape is spending the
    whole group's tape efficiency to do it.
    """
    engine = make_engine()
    with session_scope(engine) as session:
        from sutradhara.jobs.commit_point import commit_point_for

        commit_point_for(session)
        bundle = session.get(Bundle, bundle_id)
        if bundle is None:
            raise click.ClickException(f"no bundle {bundle_id!r}")
        for line in _force_flush_fill_warning(session, bundle):
            click.echo(line, err=True)
        # Group grain (§5): the flush's backends come from the bundle's frozen
        # group_basis pool set, not from any member class's live policy.
        backends = _bundle_basis_backends(session, bundle)
        try:
            result = flush_bundle(
                session,
                bundle_id=bundle_id,
                backends=backends,
                builder=RemArchiveBuilder(rem_bin),
                key_epoch=key_epoch,
                deliverables_dir=None if deliverables_dir is None else Path(deliverables_dir),
                manifest_signer=_manifest_signer(manifest_signing_key_file),
            )
        # FlushPreflightShort is the §8 skip-and-alarm verdict: the work dir
        # cannot hold bundle x targets, nothing was mutated. That is an
        # operator message ("come back with more space"), not a traceback.
        except (ManifestSigningError, FlushPreflightShort) as exc:
            raise click.ClickException(str(exc)) from exc
        has_ok_copy = bool(
            durable_placements(
                session, BundleTarget(bundle_id), require_verified=False, artifactclass=None
            )
        )
    click.echo(
        f"sealed {result.bundle_id}: copies={list(result.copy_ids)} "
        f"manifest={result.manifest_path or '(none)'}"
    )
    if not has_ok_copy:
        message = "sealed with no copy"
        if result.condition_reason:
            message += f": {result.condition_reason}"
        if result.condition_message:
            message += f": {result.condition_message}"
        click.echo(f"failed {bundle_id}: {message}", err=True)
        raise SystemExit(1)


def _force_flush_fill_warning(session: Session, bundle: Bundle) -> list[str]:
    """The §4 force-flush disclosure: current fill and the classes it seals."""
    if bundle.status != "open":
        return []
    classes = bundle_artifactclasses(session, bundle)
    fill = (
        f"{100 * bundle.total_bytes / bundle.target_bytes:.1f}%"
        if bundle.target_bytes
        else "n/a (no target)"
    )
    return [
        f"force-flush is group grain: bundle {bundle.id} is the accumulator for "
        f"bundle group {bundle.bundle_group[:12]}…",
        f"  fill: {bundle.total_bytes} / {bundle.target_bytes} bytes ({fill}), "
        f"{bundle.member_count} member(s)",
        f"  member classes sealed by this flush: {classes}",
    ]


@bundle_group.command("sweep")
@click.option(
    "--max-flushes", type=click.IntRange(min=1), default=None, help="Maximum bundles to flush."
)
@click.option("--rem-bin", default="rem", show_default=True, help="rem CLI binary.")
@click.option("--key-epoch", default=None, help="Key epoch for rem-encrypt-v1 pools.")
@click.option(
    "--no-reap",
    is_flag=True,
    help="Skip the stuck-claim reaper (diagnosis only; the sweep still flushes).",
)
def bundle_sweep(
    rem_bin: str, key_epoch: str | None, no_reap: bool, max_flushes: int | None = None
) -> None:
    """Run one sweeper pass: reap, void-seal orphans, drain, flush what is due.

    The same pass the `bundle-sweep` job runs. This is the only caller of
    `bundle_due`'s age arm, so a quiet class's accumulator seals here or not at
    all.
    """
    engine = make_engine()
    with session_scope(engine) as session:
        from sutradhara.jobs.commit_point import commit_point_for

        commit_point_for(session)
        result = sweep_bundles(
            session,
            backends=sweep_backends(session),
            builder=RemArchiveBuilder(rem_bin),
            key_epoch=key_epoch,
            reap=not no_reap,
            max_flushes=max_flushes,
        )
    click.echo(
        f"sweep: reaped={list(result.reaped)} voided={list(result.voided)} "
        f"drained={list(result.drained)} flushed={list(result.flushed)}"
    )
    for bundle_id, reason in result.failed:
        click.echo(f"  failed {bundle_id}: {reason}", err=True)
    if result.failed:
        raise SystemExit(1)


@archive_group.command("review")
@click.argument("bundle_id")
@click.option(
    "--action",
    type=click.Choice(["wrap", "blob", "exclude", "fix-source-and-rescan", "abort"]),
    default=None,
    help="Record a review action. Omit to show the held summary.",
)
@click.option(
    "--scope",
    type=click.Choice(["just-this-ingest", "persist-rule"]),
    default="just-this-ingest",
    show_default=True,
)
@click.option("--subtree", default=None, help="Subtree/prefix this action covers.")
@click.option("--why", default=None, help="Reason for the review decision.")
@click.option("--who", default=None, help="Reviewer/operator name.")
def review_cmd(
    bundle_id: str,
    action: str | None,
    scope: str,
    subtree: str | None,
    why: str | None,
    who: str | None,
) -> None:
    """Show or record a held-bundle review decision."""
    engine = make_engine()
    with session_scope(engine) as session:
        bundle = session.get(Bundle, bundle_id)
        if bundle is None:
            raise click.ClickException(f"no bundle {bundle_id!r}")
        if action is None:
            click.echo(json.dumps(bundle.review_summary or {}, indent=2, sort_keys=True))
            return
        if bundle.status != "held":
            raise click.ClickException(
                f"bundle {bundle_id!r} is {bundle.status!r}; only held bundles can be reviewed"
            )
        if not who:
            raise click.ClickException("--who is required when recording a review decision")
        if not why:
            raise click.ClickException("--why is required when recording a review decision")
        decision = record_review_decision(
            session,
            bundle_id=bundle_id,
            action=action,
            scope=scope,
            subtree=subtree,
            reason=why,
            reviewer=who,
            persisted_rule=(
                {"action": action, "subtree": subtree} if scope == "persist-rule" else None
            ),
        )
        if action == "abort":
            bundle.status = "aborted"
        click.echo(f"recorded review decision {decision.id} for bundle {bundle_id}")


@archive_group.command("restore")
@click.argument("asset_hash_hex", required=False)
@click.option("--artifactclass", required=True, help="Artifactclass restore policy.")
@click.option("--dest", "destination", required=True, type=click.Path(dir_okay=False))
@click.option("--rem-bin", default="rem", show_default=True, help="rem CLI binary.")
@click.option("--member-name", default=None, help="Escaped customer manifest member name.")
@click.option(
    "--force",
    "force_suspect",
    is_flag=True,
    help="Restore even when the logical asset is flagged suspect.",
)
@click.option(
    "--force-rejected",
    is_flag=True,
    help="Restore even when the logical asset is rejected.",
)
@click.option(
    "--privacy-override",
    default=None,
    help="Trusted CLI reason for restoring private hdcache assets without API grants.",
)
def restore_cmd(
    asset_hash_hex: str | None,
    artifactclass: str,
    destination: str,
    rem_bin: str,
    member_name: str | None,
    force_suspect: bool,
    force_rejected: bool,
    privacy_override: str | None,
) -> None:
    """Restore one asset using artifactclass pool preference."""
    engine = make_engine()
    with session_scope(engine) as session:
        if (asset_hash_hex is None) == (member_name is None):
            raise click.ClickException("provide exactly one of ASSET_HASH_HEX or --member-name")
        asset_hash = (
            bytes.fromhex(asset_hash_hex)
            if asset_hash_hex is not None
            else _resolve_member_hash(
                session=session,
                artifactclass=artifactclass,
                member_name=member_name,
            )
        )
        policy = get_artifactclass_policy(session, artifactclass)
        backends = _restore_backends(session, artifactclass, policy.restore_preference)
        try:
            result = restore_to_path(
                session,
                asset_hash=asset_hash,
                artifactclass=artifactclass,
                destination=destination,
                identity_or_override=(
                    PrivacyOverride(privacy_override) if privacy_override is not None else None
                ),
                backends=backends,
                extractor=RemArchiveExtractor(rem_bin),
                force_suspect=force_suspect,
                force_rejected=force_rejected,
            )
        except RestoreDenied as exc:
            raise click.ClickException(exc.detail) from exc
        except (ArchiveRestoreError, RestoreManagerError) as exc:
            raise click.ClickException(str(exc)) from exc
    click.echo(f"restored {asset_hash.hex()} from {result.source} to {result.output_path}")


def _bundle_basis_backends(session: Session, bundle: Bundle) -> dict[int, WritableStorageBackend]:
    """Backends for the pools in a bundle's frozen group_basis (§5)."""
    pool_ids = basis_pool_ids(bundle.group_basis)
    if not pool_ids:
        raise click.ClickException(f"bundle {bundle.id!r} has an empty group_basis")
    rows = list(
        session.scalars(select(Backend).join(Backend.pools).where(Pool.id.in_(pool_ids)).distinct())
    )
    return {row.id: cast(WritableStorageBackend, backend_from_row(row)) for row in rows}


def _resolve_member_hash(session: Session, artifactclass: str, member_name: str | None) -> bytes:
    try:
        return resolve_member_asset_hash(
            session,
            artifactclass=artifactclass,
            member_name=member_name or "",
        )
    except RestoreNameError as exc:
        raise click.ClickException(str(exc)) from exc


def _staging_root(source_path: str, staging_dir: str | None) -> Path:
    if staging_dir is not None:
        return Path(staging_dir)
    return Path(source_path).resolve().parent / ".sutradhara-stage"


def _restore_backends(
    session: Session, artifactclass: str, pool_ids: list[str]
) -> dict[int, StorageBackend]:
    active_pool_ids = [
        row.pool_id
        for row in session.scalars(
            select(ArtifactClassPool)
            .where(
                ArtifactClassPool.artifactclass == artifactclass,
                ArtifactClassPool.active.is_(True),
            )
            .order_by(ArtifactClassPool.sort_order, ArtifactClassPool.pool_id)
        )
    ]
    wanted = [*pool_ids, *(pool_id for pool_id in active_pool_ids if pool_id not in pool_ids)]
    rows = list(session.scalars(select(Backend).join(Backend.pools).where(Pool.id.in_(wanted))))
    return {row.id: backend_from_row(row) for row in rows}


def _manifest_signer(path: str | None) -> HmacManifestSigner | None:
    if path is None:
        return None
    key_path = Path(path)
    return HmacManifestSigner(
        key=key_path.read_bytes().rstrip(b"\r\n"),
        key_id=key_path.name,
    )


@archive_group.command("bag-catch-up")
@click.option(
    "--apply",
    "apply_",
    is_flag=True,
    help="Write the planned batches. Without it the plan is printed and nothing is written.",
)
def bag_catch_up(apply_: bool) -> None:
    """Give deliveries already on tape the BagIt tag files they lack, once per pool."""
    from sutradhara.delivery_bag import _bag_catch_up

    lockfile = Path(_site_setting(_ENQUEUE_LOCK_SETTING))
    lockfile.parent.mkdir(parents=True, exist_ok=True)
    lines: list[str] = []
    left = 0
    try:
        with lockfile.open("a+") as lock:
            try:
                fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                click.echo("skipped: a window or an enqueue pass holds the lock")
                return
            try:
                with session_scope(make_engine()) as session:
                    left = _bag_catch_up(session, apply=apply_, lines=lines)
                    if not apply_:
                        session.rollback()
            finally:
                fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
    finally:
        # However the run ends, what it planned and what it committed is printed.
        for line in lines:
            click.echo(line)
    if left:
        raise click.exceptions.Exit(1)

"""`sutra worker` command for the lease-bounded job worker."""

from __future__ import annotations

import os
import signal
import threading
from types import FrameType

import click

from sutradhara.catalog.session import database_url, make_engine
from sutradhara.jobs.config import WorkerConfig, parse_pool_overrides
from sutradhara.jobs.worker import JobWorker
from sutradhara.jobs.worker_lock import WorkerAlreadyRunning, worker_lock
from sutradhara.resource_control import capability
from sutradhara.structured_logs import configure_structured_stdout_logging
from sutradhara.work_dirs import sweep_leftover_work_dirs


@click.command("worker")
@click.option("--once", is_flag=True, help="Drain currently eligible jobs and exit.")
@click.option(
    "--pools",
    multiple=True,
    help="Override counted pool capacity, e.g. --pools cpu=8 --pools io=2.",
)
def worker_cmd(once: bool, pools: tuple[str, ...]) -> None:
    """Run the single-node lease-aware job worker."""
    configure_structured_stdout_logging()
    try:
        config = WorkerConfig.defaults().with_pool_overrides(parse_pool_overrides(pools))
    except ValueError as exc:
        raise click.ClickException(str(exc)) from exc

    try:
        url = database_url()
        with worker_lock(url) as held:
            _echo_resource_control()
            engine = make_engine(url, pool_size=max(config.executor_workers or 1, 1) + 2)
            if engine.dialect.name == "sqlite":
                with engine.connect() as connection:
                    journal_mode = connection.exec_driver_sql("PRAGMA journal_mode").scalar_one()
                if str(journal_mode).lower() != "wal":
                    engine.dispose()
                    raise click.ClickException(
                        f"worker requires SQLite WAL journal mode; database reports {journal_mode}"
                    )
            worker = JobWorker(
                engine,
                config=config,
                previous_worker_stop_requested=held.previous_holder_stop_requested,
            )
            stop_delivered = False

            def handle_stop(signum: int, _frame: FrameType | None) -> None:
                """Record the first signal; let either second signal end the process."""
                nonlocal stop_delivered
                if stop_delivered:
                    signal.signal(signal.SIGTERM, signal.SIG_DFL)
                    signal.signal(signal.SIGINT, signal.SIG_DFL)
                    os.kill(os.getpid(), signum)
                    return
                # Latch before the append, including a signal re-entering that write.
                stop_delivered = True
                held.record_stop_request()
                worker.request_stop()

            previous_handlers = (
                {sig: signal.getsignal(sig) for sig in (signal.SIGTERM, signal.SIGINT)}
                if threading.current_thread() is threading.main_thread()
                else {}
            )
            try:
                for sig in previous_handlers:
                    signal.signal(sig, handle_stop)
                sweep_leftover_work_dirs()
                if once:
                    outcomes = worker.drain()
                    click.echo(f"worker drained {len(outcomes)} job(s)")
                    return
                recovered = worker.recover_orphans()
                click.echo("worker starting; press Ctrl-C to stop")
                if recovered.requeued_after_kill or recovered.requeued_after_stop:
                    kills = len(recovered.requeued_after_kill)
                    stops = len(recovered.requeued_after_stop)
                    click.echo(
                        f"recovered {kills + stops} orphaned running job(s): "
                        f"{kills} after a kill, {stops} after a requested stop"
                    )
                if recovered.ended_killed_repeatedly:
                    ended = recovered.ended_killed_repeatedly
                    click.echo(
                        f"ended {len(ended)} job(s) killed-repeatedly "
                        "(found running at a third worker start): "
                        + ", ".join(str(job_id) for job_id in ended)
                    )
                while not worker.stop_requested:
                    outcomes = worker.drain(recover_orphans=False)
                    if not outcomes:
                        import time

                        time.sleep(1)
                click.echo("worker stopped")
            finally:
                for sig, handler in previous_handlers.items():
                    signal.signal(sig, handler)
    except WorkerAlreadyRunning as exc:
        pid = "unknown" if exc.holder_pid is None else str(exc.holder_pid)
        raise click.ClickException(
            f"worker already running for this database; holder pid={pid}"
        ) from exc


def _echo_resource_control() -> None:
    cap = capability()
    if cap.mode == "systemd":
        click.echo(f"resource-control: systemd ({cap.manager})")
        return
    click.echo(f"resource-control: DEGRADED - {cap.reason or 'systemd scope unavailable'}")

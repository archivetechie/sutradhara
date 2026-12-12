"""Merged operator server command.

``sutra serve`` hosts the mTLS gRPC intake/control port and the Authentik-fronted
HTTP API in one process so the HTTP routes can command the live helper streams
held by ``DeviceService.Connect``.
"""

from __future__ import annotations

import logging
import os
import re
import socket
import sys
import threading
from pathlib import Path
from typing import TextIO

import click
import uvicorn
from sqlalchemy import Engine, select
from uvicorn.main import STARTUP_FAILURE

from sutradhara.api import store as api_store
from sutradhara.api.app import create_app
from sutradhara.api.receive_queue import ReceiveDispatcher, start_receive_dispatcher
from sutradhara.api.routes_incoming import _MAX_DEPTH, _WatchSettings, start_incoming_watch_loop
from sutradhara.catalog.session import create_all, make_engine, make_session_factory
from sutradhara.cli._server_shutdown import ServerShutdown
from sutradhara.cli.api import (
    DEFAULT_API_SOCKET,
    _bind_unix_socket,
    _parse_socket_mode,
    validate_tcp_host,
)
from sutradhara.grpc import ca, readback
from sutradhara.grpc import store as grpc_store
from sutradhara.grpc.progress import ReceiveProgressRegistry
from sutradhara.grpc.registry import ConnectedDeviceRegistry
from sutradhara.grpc.server import (
    DEFAULT_GRPC_PORT,
    DEFAULT_LANDING_ROOT,
    DEFAULT_MAX_RECEIVE_MESSAGE_BYTES,
    GrpcServerConfig,
    GrpcServerParts,
    make_server,
    start_registry_sweep_loop,
    start_sweep_loop,
)
from sutradhara.grpc.servicer import ReceiveActivity

LOG = logging.getLogger(__name__)
_INCOMING_WATCH_HANDLER_MARKER = "_sutradhara_incoming_watch_handler"


def _abort_stranded_commits(engine: Engine) -> int:
    """Only merged server startup can establish that no commit handler is live."""
    factory = make_session_factory(engine)
    moved: list[str] = []
    with factory.begin() as session:
        intake_ids = list(
            session.scalars(
                select(grpc_store.GrpcIntake.intake_id)
                .where(grpc_store.GrpcIntake.state == "committing")
                .order_by(grpc_store.GrpcIntake.intake_id)
            )
        )
        for intake_id in intake_ids:
            if grpc_store.compare_and_set_state(
                session, intake_id, expect="committing", update="aborted"
            ):
                api_store.transition_device_intent_terminal(
                    session, intake_id=intake_id, terminal_state="aborted"
                )
                moved.append(intake_id)
    for intake_id in moved:
        LOG.warning("aborted stranded grpc intake: intake_id=%s", intake_id)
    LOG.warning("stranded grpc intakes aborted: count=%d", len(moved))
    return len(moved)


class _IncomingWatchStderrHandler(logging.StreamHandler[TextIO]):
    """Follow the current stderr, including after a CLI capture context ends."""

    def __init__(self) -> None:
        logging.Handler.__init__(self)

    @property
    def stream(self) -> TextIO:  # type: ignore[override]
        # Like logging's last-resort handler, this stream is intentionally read-only.
        return sys.stderr


def _configure_incoming_watch_logging() -> None:
    """Keep one journal-visible handler on the watcher logger for this process."""
    logger = logging.getLogger("sutradhara.api.routes_incoming")
    logger.setLevel(logging.INFO)
    if any(getattr(handler, _INCOMING_WATCH_HANDLER_MARKER, False) for handler in logger.handlers):
        return
    handler = _IncomingWatchStderrHandler()
    handler.setFormatter(logging.Formatter("%(levelname)s %(name)s: %(message)s"))
    setattr(handler, _INCOMING_WATCH_HANDLER_MARKER, True)
    logger.addHandler(handler)


def _incoming_watch_settings() -> _WatchSettings:
    """Validate the optional watcher settings before acquiring server resources."""
    values = []
    for setting, default, minimum, maximum in (
        ("SUTRA_INCOMING_WATCH_DEPTH", 2, 1, _MAX_DEPTH),
        ("SUTRA_INCOMING_WATCH_PAUSE_SECONDS", 1, 0, 60),
        ("SUTRA_INCOMING_WATCH_INTERVAL_SECONDS", 60, 1, 3600),
    ):
        raw = os.environ.get(setting, str(default))
        try:
            if re.fullmatch(r"[0-9]+", raw) is None:
                raise ValueError("not an unsigned decimal integer")
            value = int(raw.lstrip("0") or "0")
            if not minimum <= value <= maximum:
                raise ValueError("out of range")
        except ValueError:
            raise click.UsageError(
                f"{setting} must be an unsigned decimal integer from {minimum} to {maximum}."
            ) from None
        values.append(value)
    return _WatchSettings(*values)


@click.command("serve")
@click.option("--grpc-bind", default="127.0.0.1", show_default=True)
@click.option("--grpc-port", default=DEFAULT_GRPC_PORT, show_default=True, type=int)
@click.option(
    "--landing-root",
    type=click.Path(path_type=Path, file_okay=False),
    default=DEFAULT_LANDING_ROOT,
    show_default=True,
)
@click.option(
    "--pki-dir",
    type=click.Path(path_type=Path, file_okay=False),
    default=ca.DEFAULT_PKI_DIR,
    show_default=True,
)
@click.option(
    "--api-socket",
    type=click.Path(path_type=Path),
    default=lambda: Path(os.environ.get("SUTRA_API_SOCKET", DEFAULT_API_SOCKET)),
    show_default="$SUTRA_API_SOCKET or /run/sutradhara/api.sock",
)
@click.option("--api-tcp", is_flag=True, default=False, help="Serve loopback TCP for local dev.")
@click.option("--api-host", default="127.0.0.1", show_default=True)
@click.option("--api-port", default=8770, show_default=True, type=int)
@click.option("--socket-mode", default="660", show_default=True)
@click.option(
    "--skip-artifactclass-validation",
    is_flag=True,
    default=False,
    help="Development/testing only: allow unknown artifactclasses.",
)
@click.option(
    "--grpc-max-receive-message-bytes",
    "max_receive_message_bytes",
    envvar="SUTRA_GRPC_MAX_RECEIVE_MESSAGE_BYTES",
    type=click.IntRange(min=4 * 1024 * 1024, max=2**31 - 1),
    default=DEFAULT_MAX_RECEIVE_MESSAGE_BYTES,
    show_default=True,
    help="Largest gRPC message the server accepts, in bytes. "
    "The commit message of a delivery lists every file in it.",
)
@click.option(
    "--readback-root",
    envvar="SUTRA_RECEIVE_READBACK_ROOT",
    type=click.Path(path_type=Path, file_okay=False),
    default=None,
    help="Read-only, uncached second mount of the landing root: received files are read back "
    "through it before they are receipted. Give it together with --readback-events.",
)
@click.option(
    "--readback-events",
    envvar="SUTRA_RECEIVE_READBACK_EVENTS",
    type=click.Path(path_type=Path, dir_okay=False),
    default=None,
    help="File that takes one line for each read-back difference; its folder must exist.",
)
def serve_cmd(
    grpc_bind: str,
    grpc_port: int,
    landing_root: Path,
    pki_dir: Path,
    api_socket: Path,
    api_tcp: bool,
    api_host: str,
    api_port: int,
    socket_mode: str,
    skip_artifactclass_validation: bool,
    max_receive_message_bytes: int,
    readback_root: Path | None,
    readback_events: Path | None,
) -> None:
    """Serve the operator HTTP API and mTLS gRPC relay in one process."""

    # Before anything is started. The read-back root itself is not looked at here.
    readback_problem = readback.options_error(readback_root, readback_events)
    if readback_problem is not None:
        raise click.UsageError(readback_problem)
    watch_settings = _incoming_watch_settings()
    _configure_incoming_watch_logging()

    parts: GrpcServerParts | None = None
    sweep_stop: threading.Event | None = None
    sweep_thread: threading.Thread | None = None
    registry_stop: threading.Event | None = None
    registry_thread: threading.Thread | None = None
    watch_stop: threading.Event | None = None
    watch_thread: threading.Thread | None = None
    sock: socket.socket | None = None
    gate = ServerShutdown()
    dispatcher: ReceiveDispatcher | None = None
    server: uvicorn.Server | None = None

    def run_body() -> None:
        nonlocal parts, sweep_stop, sweep_thread, registry_stop, registry_thread, sock
        nonlocal watch_stop, watch_thread, dispatcher, server
        engine = make_engine()
        create_all(engine)
        registry = ConnectedDeviceRegistry()
        progress_registry = ReceiveProgressRegistry()
        activity = ReceiveActivity()
        landing_root.mkdir(parents=True, exist_ok=True)
        if gate.check_pending():
            return

        parts = make_server(
            GrpcServerConfig(
                engine=engine,
                landing_root=landing_root,
                activity=activity,
                pki_dir=pki_dir,
                bind=grpc_bind,
                port=grpc_port,
                validate_artifactclass=not skip_artifactclass_validation,
                registry=registry,
                progress_registry=progress_registry,
                readback_root=readback_root,
                readback_events=readback_events,
                max_receive_message_bytes=max_receive_message_bytes,
            )
        )
        if gate.check_pending():
            return
        app = create_app(
            engine,
            ensure_schema=False,
            registry=registry,
            grpc_pki_dir=pki_dir,
            grpc_progress_registry=progress_registry,
        )
        if gate.check_pending():
            return
        _abort_stranded_commits(engine)
        if gate.check_pending():
            return
        dispatcher = start_receive_dispatcher(
            app,
            stop_requested=lambda: (
                gate.stop_requested or (server is not None and server.should_exit)
            ),
        )
        if gate.check_pending():
            return
        # The restore service must be started before any call can reach it (RSR D7).
        parts.restore_service.start()
        if gate.check_pending():
            return
        grpc_server = parts.server
        grpc_server.start()
        if gate.check_pending():
            return
        sweep_stop, sweep_thread = start_sweep_loop(landing_root, engine=engine, activity=activity)
        if gate.check_pending():
            return
        registry_stop, registry_thread = start_registry_sweep_loop(registry)
        if gate.check_pending():
            return
        watch_stop, watch_thread = start_incoming_watch_loop(app, watch_settings)
        if gate.check_pending():
            return
        click.echo(f"serving gRPC intake/control on {grpc_bind}:{grpc_port}")
        if api_tcp:
            validate_tcp_host(api_host)
            click.echo(f"serving HTTP API on {api_host}:{api_port}")
            if gate.check_pending():
                return
            config = uvicorn.Config(app, host=api_host, port=api_port, workers=1, reload=False)
        else:
            sock = _bind_unix_socket(api_socket, mode=_parse_socket_mode(socket_mode))
            if gate.check_pending():
                return
            click.echo(f"serving HTTP API on {api_socket}")
            if gate.check_pending():
                return
            config = uvicorn.Config(app, fd=sock.fileno(), workers=1, reload=False)
        config.load_app()
        server = uvicorn.Server(config=config)
        gate.attach(server)
        server.run()
        if not server.started:
            raise SystemExit(STARTUP_FAILURE)

    try:
        gate.install()
        try:
            run_body()
        finally:
            try:
                if dispatcher is not None:
                    dispatcher.stop()
            finally:
                try:
                    if sock is not None:
                        sock.close()
                finally:
                    try:
                        if sock is not None and api_socket.exists():
                            api_socket.unlink()
                    finally:
                        try:
                            # Wait for the server to stop before the restore service. The event fires
                            # once no call is in flight in gRPC's core, which can be before a handler's
                            # own clean-up has returned; an end that fails after that point is closed
                            # `lost` by the next instance's recovery.
                            if parts is not None:
                                parts.server.stop(grace=5).wait()
                        finally:
                            try:
                                if parts is not None:
                                    parts.restore_service.stop()
                            finally:
                                try:
                                    if sweep_stop is not None:
                                        sweep_stop.set()
                                finally:
                                    try:
                                        if registry_stop is not None:
                                            registry_stop.set()
                                    finally:
                                        try:
                                            if watch_stop is not None:
                                                watch_stop.set()
                                        finally:
                                            try:
                                                if sweep_thread is not None:
                                                    sweep_thread.join(timeout=5)
                                            finally:
                                                try:
                                                    if registry_thread is not None:
                                                        registry_thread.join(timeout=5)
                                                finally:
                                                    if watch_thread is not None:
                                                        watch_thread.join(timeout=5)
        click.echo("stopped: gRPC drained, restore service stopped")
    finally:
        gate.restore()

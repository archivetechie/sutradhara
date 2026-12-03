"""gRPC server lifecycle and bind-safety checks for streaming intake."""

from __future__ import annotations

import datetime as dt
import errno
import ipaddress
import os
import stat
import threading
from concurrent import futures
from dataclasses import dataclass
from pathlib import Path

import grpc
from sqlalchemy import Engine

from sutradhara._proto import device_pb2_grpc, intake_pb2_grpc, restore_pb2_grpc
from sutradhara.grpc.ca import load_server_credentials
from sutradhara.grpc.device_service import DeviceService, DeviceServiceConfig
from sutradhara.grpc.incoming import (
    clear_incoming,
    log_link,
    open_child_directory,
    open_incoming,
)
from sutradhara.grpc.progress import ReceiveProgressRegistry
from sutradhara.grpc.registry import ConnectedDeviceRegistry
from sutradhara.grpc.restore_service import RestoreService, RestoreServiceConfig
from sutradhara.grpc.servicer import GrpcIntakeConfig, IntakeServicer
from sutradhara_receive import sweep_orphans

DEFAULT_GRPC_PORT = 50051
DEFAULT_LANDING_ROOT = Path("/replica/landing")
DEFAULT_HEARTBEAT_TTL = dt.timedelta(seconds=60)
DEFAULT_REGISTRY_SWEEP_INTERVAL_SECONDS = 30.0
# This bounds the memory one device can make the server hold for one message.
# Several receives can commit at once. A commit lists every file in a delivery
# at about 80 bytes plus the path per file, so 256 MiB accommodates 200,000
# files whose paths average about 1,200 bytes.
DEFAULT_MAX_RECEIVE_MESSAGE_BYTES = 256 * 1024 * 1024


@dataclass(frozen=True)
class GrpcServerConfig:
    """Configuration for the shared intake, device, and restore mTLS server."""

    engine: Engine
    landing_root: Path
    pki_dir: Path
    bind: str = "127.0.0.1"
    port: int = DEFAULT_GRPC_PORT
    validate_artifactclass: bool = True
    registry: ConnectedDeviceRegistry | None = None
    progress_registry: ReceiveProgressRegistry | None = None
    restore: RestoreServiceConfig | None = None
    readback_root: Path | None = None
    readback_events: Path | None = None
    max_receive_message_bytes: int = DEFAULT_MAX_RECEIVE_MESSAGE_BYTES


@dataclass(frozen=True)
class GrpcServerParts:
    """What ``make_server`` builds: the server and the restore service it hosts.

    The caller starts ``restore_service`` before ``server`` and stops it after
    the server has stopped (design RSR, D7; D-RSRP-3). A ``RestoreService``
    refuses calls until it is started.
    """

    server: grpc.Server
    restore_service: RestoreService


def make_server(config: GrpcServerConfig) -> GrpcServerParts:
    """Create a configured mTLS gRPC server and the restore service it hosts."""

    validate_bind_address(config.bind)
    ca_cert, server_cert, server_key = load_server_credentials(config.pki_dir)
    registry = config.registry or ConnectedDeviceRegistry()
    progress_registry = config.progress_registry or ReceiveProgressRegistry()
    server = grpc.server(
        futures.ThreadPoolExecutor(max_workers=16),
        options=(
            ("grpc.keepalive_time_ms", 30_000),
            ("grpc.keepalive_timeout_ms", 20_000),
            ("grpc.http2.max_pings_without_data", 0),
            ("grpc.http2.initial_stream_window_size", 4 * 1024 * 1024),
            ("grpc.http2.initial_connection_window_size", 4 * 1024 * 1024),
            ("grpc.max_receive_message_length", config.max_receive_message_bytes),
        ),
    )
    intake_pb2_grpc.add_IntakeServiceServicer_to_server(  # type: ignore[no-untyped-call]
        IntakeServicer(
            GrpcIntakeConfig(
                engine=config.engine,
                landing_root=config.landing_root,
                validate_artifactclass=config.validate_artifactclass,
                progress_registry=progress_registry,
                readback_root=config.readback_root,
                readback_events=config.readback_events,
            )
        ),
        server,
    )
    device_pb2_grpc.add_DeviceServiceServicer_to_server(  # type: ignore[no-untyped-call]
        DeviceService(DeviceServiceConfig(engine=config.engine, registry=registry)),
        server,
    )
    restore_config = config.restore or RestoreServiceConfig(engine=config.engine)
    if restore_config.engine is not config.engine:
        raise ValueError("restore service must use the shared server database engine")
    restore_service = RestoreService(restore_config)
    restore_pb2_grpc.add_RestoreServiceServicer_to_server(  # type: ignore[no-untyped-call]
        restore_service,
        server,
    )
    creds = grpc.ssl_server_credentials(
        [(server_key, server_cert)],
        root_certificates=ca_cert,
        require_client_auth=True,
    )
    server.add_secure_port(f"{config.bind}:{config.port}", creds)
    return GrpcServerParts(server=server, restore_service=restore_service)


def validate_bind_address(bind: str) -> None:
    """Reject wildcard and public gRPC binds."""

    if bind == "localhost":
        return
    try:
        address = ipaddress.ip_address(bind)
    except ValueError as exc:
        raise ValueError(f"gRPC bind must be an IP address or localhost: {bind!r}") from exc
    tailscale = ipaddress.ip_network("100.64.0.0/10")
    if address.is_unspecified:
        raise ValueError("gRPC bind must not be a wildcard address")
    if address.is_loopback or address.is_private or address in tailscale:
        return
    raise ValueError(f"gRPC bind must be loopback, LAN, or Tailscale, got {bind!r}")


def sweep_landing_once(
    landing_root: Path,
    *,
    older_than: dt.timedelta = dt.timedelta(hours=24),
    now: dt.datetime | None = None,
) -> None:
    """Sweep stale gRPC receive filesystem state."""

    current = now or dt.datetime.now(dt.UTC)
    sweep_orphans(landing_root, older_than=older_than, now=current)
    if not landing_root.exists():
        return
    cutoff = current - older_than
    try:
        landing_fd = os.open(landing_root, os.O_RDONLY | os.O_DIRECTORY)
    except (FileNotFoundError, NotADirectoryError, PermissionError):
        return
    try:
        with os.scandir(landing_fd) as entries:
            for entry in entries:
                child = landing_root / entry.name
                try:
                    child_fd = open_child_directory(landing_fd, entry.name, child)
                except OSError as exc:
                    if exc.errno in {errno.ENOENT, errno.ENOTDIR, errno.ELOOP}:
                        continue
                    raise
                try:
                    incoming = child / ".incoming"
                    try:
                        st = os.stat(".incoming", dir_fd=child_fd, follow_symlinks=False)
                    except (FileNotFoundError, PermissionError):
                        continue
                    if stat.S_ISLNK(st.st_mode):
                        log_link(incoming)
                        continue
                    if not stat.S_ISDIR(st.st_mode):
                        continue
                    try:
                        incoming_fd = open_incoming(child_fd, incoming, log_entry=False)
                    except (FileNotFoundError, NotADirectoryError):
                        continue
                    try:
                        if not os.path.samestat(st, os.fstat(incoming_fd)):
                            log_link(incoming)
                            continue
                        clear_incoming(incoming_fd, incoming, cutoff=cutoff)
                    finally:
                        os.close(incoming_fd)
                finally:
                    os.close(child_fd)
    finally:
        os.close(landing_fd)


def start_sweep_loop(
    landing_root: Path,
    *,
    interval_seconds: float = 3600.0,
    older_than: dt.timedelta = dt.timedelta(hours=24),
) -> tuple[threading.Event, threading.Thread]:
    """Start a background stale-receive sweep loop for ``serve-grpc``."""

    stop = threading.Event()

    def run() -> None:
        while not stop.wait(interval_seconds):
            sweep_landing_once(landing_root, older_than=older_than)

    thread = threading.Thread(target=run, name="sutra-grpc-sweep", daemon=True)
    thread.start()
    return stop, thread


def sweep_registry_once(
    registry: ConnectedDeviceRegistry,
    *,
    heartbeat_ttl: dt.timedelta = DEFAULT_HEARTBEAT_TTL,
    now: dt.datetime | None = None,
) -> list[str]:
    """Evict helper streams that missed the heartbeat TTL."""

    current = now or dt.datetime.now(dt.UTC)
    return registry.evict_stale(ttl=heartbeat_ttl, now=current)


def start_registry_sweep_loop(
    registry: ConnectedDeviceRegistry,
    *,
    interval_seconds: float = DEFAULT_REGISTRY_SWEEP_INTERVAL_SECONDS,
    heartbeat_ttl: dt.timedelta = DEFAULT_HEARTBEAT_TTL,
) -> tuple[threading.Event, threading.Thread]:
    """Start a fast liveness sweep loop for connected helper streams."""

    stop = threading.Event()

    def run() -> None:
        while not stop.wait(interval_seconds):
            sweep_registry_once(registry, heartbeat_ttl=heartbeat_ttl)

    thread = threading.Thread(target=run, name="sutra-device-registry-sweep", daemon=True)
    thread.start()
    return stop, thread

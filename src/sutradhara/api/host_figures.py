"""Read Linux host figures for the console without involving scheduler pools.

The kernel roots and monotonic clock are looked up at call time. One network
reading per process is kept under a lock, so concurrent requests cannot reorder
samples. Site labels and interface selection are read from the environment on
every request; the paths below are Linux kernel interfaces.
"""

from __future__ import annotations

import datetime as dt
import logging
import os
import socket
import threading
from pathlib import Path
from time import monotonic
from typing import Any

PROC_ROOT = Path("/proc")
SYS_ROOT = Path("/sys")
LOG = logging.getLogger(__name__)
_lock = threading.Lock()
_previous_sample: tuple[float, dict[str, tuple[int, int]]] | None = None
_warned: set[tuple[str, str]] = set()


def _memory() -> dict[str, int] | None:
    """Read the kernel's total and available KiB figures as bytes."""
    try:
        values = {}
        for line in (PROC_ROOT / "meminfo").read_text().splitlines():
            key, _, raw = line.partition(":")
            if key not in {"MemTotal", "MemAvailable"}:
                continue
            amount, unit = raw.split()
            value = int(amount)
            if unit != "kB" or value < 0:
                return None
            values[key] = value * 1024
        return {"total_bytes": values["MemTotal"], "available_bytes": values["MemAvailable"]}
    except (OSError, ValueError, KeyError):
        return None


def _counters() -> dict[str, tuple[int, int]]:
    """Read byte counters, skipping individual names that cannot decode as UTF-8."""
    try:
        lines = (PROC_ROOT / "net" / "dev").read_bytes().splitlines()
    except OSError:
        return {}
    counters = {}
    for line in lines:
        name, separator, raw = line.rpartition(b":")
        fields = raw.split()
        if not separator or len(fields) < 16:
            continue
        try:
            interface = name.strip().decode("utf-8")
        except UnicodeDecodeError:
            _warn_once(
                ("undecodable", name.hex()),
                "Skipping console network interface with an undecodable name",
            )
            continue
        try:
            received, sent = int(fields[0]), int(fields[8])
        except ValueError:
            continue
        if received >= 0 and sent >= 0:
            counters[interface] = (received, sent)
    return counters


def _warn_once(key: tuple[str, str], message: str, *args: object) -> None:
    """Log a console network problem once while holding the sample lock."""
    if key not in _warned:
        _warned.add(key)
        LOG.warning(message, *args)


def _interfaces(counters: dict[str, tuple[int, int]]) -> list[tuple[str, str]]:
    """Keep configured order/labels, or discover sorted, up, device-backed non-loopback links."""
    raw = os.environ.get("SUTRA_CONSOLE_NETWORK")
    if raw is not None:
        configured = []
        for entry in raw.split(";"):
            interface, separator, label = entry.partition("=")
            interface = interface.strip()
            if not separator or not interface or not label.strip():
                _warn_once(
                    ("malformed", raw),
                    "Malformed SUTRA_CONSOLE_NETWORK; expected iface=Label;iface=Label",
                )
                return []
            configured.append((interface, label))
        selected = []
        for interface, label in configured:
            if interface in counters:
                selected.append((interface, label))
            else:
                _warn_once(
                    ("missing", interface),
                    "Configured console network interface %s is missing",
                    interface,
                )
        return selected
    selected = []
    for interface in sorted(counters):
        if interface == "lo":
            continue
        try:
            root = SYS_ROOT / "class" / "net" / interface
            if (root / "device").exists() and (root / "operstate").read_text().strip() == "up":
                selected.append((interface, interface))
        except OSError:
            continue
    return selected


def sample_host() -> dict[str, Any] | None:
    """Sample host memory and rates independently of the scheduler's resources."""
    global _previous_sample
    memory = _memory()
    if memory is None:
        return None
    with _lock:
        counters = _counters()
        stamp = monotonic()
        previous = _previous_sample
        interval = stamp - previous[0] if previous is not None else 0.0
        network = []
        for interface, label in _interfaces(counters):
            received_rate = sent_rate = None
            if previous is not None and 0 < interval <= 600 and interface in previous[1]:
                received, sent = counters[interface]
                old_received, old_sent = previous[1][interface]
                if received >= old_received and sent >= old_sent:
                    received_rate = (received - old_received) / interval
                    sent_rate = (sent - old_sent) / interval
            network.append(
                {
                    "interface": interface,
                    "label": label,
                    "received_bytes_per_second": received_rate,
                    "sent_bytes_per_second": sent_rate,
                }
            )
        _previous_sample = (stamp, counters)
    return {
        "name": os.environ.get("SUTRA_CONSOLE_HOST_NAME", socket.gethostname().split(".", 1)[0]),
        "as_of": dt.datetime.now(dt.UTC).isoformat(timespec="microseconds"),
        "memory": memory,
        "network": network,
    }

"""Serve routes incoming-watcher diagnostics to the current stderr for journald."""

import logging

import pytest
from click.testing import CliRunner

from sutradhara.api import routes_incoming
from sutradhara.cli import serve
from sutradhara.cli.main import cli

_HANDLER_MARKER = "_sutradhara_incoming_watch_handler"


@pytest.fixture(autouse=True)
def watch_logger(monkeypatch):
    """Keep process-lifetime logging configuration local to each test."""
    logger = routes_incoming.LOG
    original_level = logger.level

    def remove_handlers():
        for handler in list(logger.handlers):
            if getattr(handler, _HANDLER_MARKER, False):
                logger.removeHandler(handler)
                handler.close()

    remove_handlers()
    for setting in (
        "SUTRA_INCOMING_WATCH_DEPTH",
        "SUTRA_INCOMING_WATCH_PAUSE_SECONDS",
        "SUTRA_INCOMING_WATCH_INTERVAL_SECONDS",
    ):
        monkeypatch.delenv(setting, raising=False)
    try:
        yield logger
    finally:
        remove_handlers()
        logger.setLevel(original_level)


@pytest.fixture
def serve_before_engine(tmp_path, monkeypatch):
    """Invoke real CLI validation and logging without acquiring server resources."""
    sentinel = RuntimeError("reached engine acquisition")

    def engine():
        raise sentinel

    monkeypatch.setattr(serve, "make_engine", engine)
    monkeypatch.setattr(serve.ServerShutdown, "install", lambda self: None)
    monkeypatch.setattr(serve.ServerShutdown, "restore", lambda self: None)

    def invoke():
        return CliRunner().invoke(cli, ["serve", "--landing-root", str(tmp_path / "landing")])

    return invoke, sentinel


def test_pass_line_reaches_current_stderr(serve_before_engine, capfd):
    """L1: emit after CliRunner has restored stderr, without retaining its stream."""
    invoke, sentinel = serve_before_engine
    assert invoke().exception is sentinel

    routes_incoming.LOG.info("Incoming watch pass: end=complete …")

    assert capfd.readouterr().err.splitlines() == [
        "INFO sutradhara.api.routes_incoming: Incoming watch pass: end=complete …"
    ]


def test_repeated_serve_keeps_one_handler(serve_before_engine, watch_logger):
    """L2: repeated invocation is idempotent and preserves root capture."""
    invoke, sentinel = serve_before_engine
    assert invoke().exception is sentinel
    assert invoke().exception is sentinel

    handlers = [
        handler for handler in watch_logger.handlers if getattr(handler, _HANDLER_MARKER, False)
    ]
    assert len(handlers) == 1
    assert watch_logger.level == logging.INFO
    assert watch_logger.propagate is True


def test_refused_setting_adds_no_handler(serve_before_engine, watch_logger, monkeypatch):
    """L3: invalid watcher settings still refuse before logging is configured."""
    monkeypatch.setenv("SUTRA_INCOMING_WATCH_DEPTH", "9")
    original_level = watch_logger.level
    invoke, _sentinel = serve_before_engine

    result = invoke()

    assert result.exit_code == 2
    assert (
        "SUTRA_INCOMING_WATCH_DEPTH must be an unsigned decimal integer from 1 to 8."
        in result.output
    )
    assert not any(getattr(handler, _HANDLER_MARKER, False) for handler in watch_logger.handlers)
    assert watch_logger.level == original_level


def test_warning_reaches_stderr_once(serve_before_engine, capfd):
    """L4: the installed handler emits one prefixed warning line."""
    invoke, sentinel = serve_before_engine
    assert invoke().exception is sentinel

    routes_incoming.LOG.warning("Incoming watch level …")

    assert capfd.readouterr().err.splitlines() == [
        "WARNING sutradhara.api.routes_incoming: Incoming watch level …"
    ]

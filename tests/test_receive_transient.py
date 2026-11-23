"""Receive-layer share faults must classify without importing the application."""

import subprocess
import sys

import pytest

from sutradhara_receive.transient import (
    TRANSIENT_SHARE_ERRNOS,
    ShareTransientError,
    is_transient_share_error,
)


@pytest.mark.parametrize("number", [4, 5, 11, 100, 101, 103, 104, 107, 110, 112, 113, 116])
def test_transient_classification(number: int) -> None:
    assert (
        frozenset({4, 5, 11, 100, 101, 103, 104, 107, 110, 112, 113, 116}) == TRANSIENT_SHARE_ERRNOS
    )
    for fault in (OSError(number, "fault"), RuntimeError(f"wrapped (os error {number})")):
        assert is_transient_share_error(fault)
        cause = RuntimeError("cause wrapper")
        cause.__cause__ = fault
        context = RuntimeError("context wrapper")
        context.__context__ = fault
        both = RuntimeError("both links")
        both.__cause__ = ValueError("not transient")
        both.__context__ = context
        fault.__context__ = both  # The cause and context graph contains a cycle.
        assert is_transient_share_error(cause)
        assert is_transient_share_error(context)
        assert is_transient_share_error(both)
    assert is_transient_share_error(f"first (os error 13), next (os error {number})")
    assert is_transient_share_error(f"(os error 000{number})")
    assert is_transient_share_error(ShareTransientError())
    for value in (13, 16, 2, 28):
        assert not is_transient_share_error(OSError(value, "not transient"))
        assert not is_transient_share_error(f"(os error {value})")
    for message in (
        "Input/output error",
        "Connection timed out",
        "ESTALE",
        "os error 5",
        "(os error -5)",
        "(os error +5)",
        "(os error \uff15)",
        "(os error 5.0)",
        "(os error 5 )",
        "(OS error 5)",
        "(os error " + "9" * 5000 + ")",
    ):
        assert not is_transient_share_error(message)
    cycle = RuntimeError("cycle")
    cycle.__cause__ = cycle
    assert not is_transient_share_error(cycle)


def test_no_application_import() -> None:
    result = subprocess.run(
        [
            sys.executable,
            "-I",
            "-c",
            "import sys; import sutradhara_receive.transient; "
            "assert not any(k == 'sutradhara' or k.startswith('sutradhara.') for k in sys.modules)",
        ],
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert result.returncode == 0, result.stderr

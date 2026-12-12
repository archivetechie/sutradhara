import pytest

from sutradhara.api.console import sanitize_text


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("damage reading /mnt/Media Vault/private/cache/file.mov", "damage reading <path>"),
        (r"C:\Media Vault\private\f.mov failed", "<path> failed"),
        ("path '/x y/z'", "path '<path>'"),
        ("Loader / slot", "Loader / slot"),
        ("ran /usr/bin/x on disk a/b", "ran <path> on disk a/b"),
        ("/srv/a and /srv/b", "<path> and <path>"),
        ("10/12 done", "10/12 done"),
        ("Shoot /srv/private/catalog: AB/two.mov", "Shoot <path> AB/two.mov"),
        ("/mnt/Media Vault/f.mov: No such file", "<path> No such file"),
        ("/mnt/Media Vault/p q/r.mov: x/y", "<path> x/y"),
    ],
)
def test_sanitize_text(text: str, expected: str) -> None:
    assert sanitize_text(text) == expected

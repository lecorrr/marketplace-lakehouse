"""`make env`, for a new checkout and for one that has been there since an earlier version."""

from __future__ import annotations

import subprocess
from pathlib import Path

ROOT = Path(__file__).parents[2]
SCRIPT = ROOT / "scripts" / "add-missing-settings.sh"


def settings(text: str) -> dict[str, str]:
    lines = [line for line in text.splitlines() if line and not line.startswith("#")]
    return dict(line.split("=", 1) for line in lines)


def run(example: Path, target: Path) -> dict[str, str]:
    subprocess.run([str(SCRIPT), str(example), str(target)], check=True, capture_output=True)
    return settings(target.read_text("utf-8"))


def test_a_new_file_has_every_setting_and_only_its_owner_can_read_it(tmp_path: Path) -> None:
    wanted = settings((ROOT / ".env.example").read_text("utf-8"))

    written = run(ROOT / ".env.example", tmp_path / ".env")

    assert written.keys() == wanted.keys()
    assert len(set(written.values())) == len(written)
    assert all(len(value) == 48 for value in written.values())
    assert (tmp_path / ".env").stat().st_mode & 0o777 == 0o600


def test_what_is_there_stays_and_what_is_missing_is_added(tmp_path: Path) -> None:
    example, target = tmp_path / "example", tmp_path / ".env"
    example.write_text("# A comment = no setting\nMLH_A=\nMLH_S3_KEY=\nMLH_URL=http://x/?a=b\n")
    target.write_text("MLH_A=mine\nMLH_MY_OWN=1")  # no end of line

    first = run(example, target)
    second = run(example, target)

    assert first == second
    assert first.keys() == {"MLH_A", "MLH_MY_OWN", "MLH_S3_KEY", "MLH_URL"}
    assert (first["MLH_A"], first["MLH_MY_OWN"]) == ("mine", "1")
    assert first["MLH_URL"] == "http://x/?a=b"

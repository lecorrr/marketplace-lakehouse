"""The version is written down in a few places."""

from __future__ import annotations

import re
import tomllib
from pathlib import Path

import pytest

from marketplace_lakehouse import __version__

ROOT = Path(__file__).parents[2]


@pytest.mark.parametrize("project", ["warehouse", "orchestration"])
def test_every_environment_has_the_same_version(project: str) -> None:
    text = (ROOT / project / "pyproject.toml").read_text("utf-8")

    assert tomllib.loads(text)["project"]["version"] == __version__


def test_airflows_image_is_named_after_it() -> None:
    images = re.findall(
        r"image: marketplace-lakehouse/airflow:(\S+)", (ROOT / "compose.yaml").read_text()
    )

    assert images == [__version__]


def test_the_changelog_begins_with_it() -> None:
    changelog = (ROOT / "CHANGELOG.md").read_text("utf-8")

    assert re.findall(r"^## (\S+) \(\d{4}-\d\d-\d\d\)$", changelog, re.MULTILINE)[0] == __version__

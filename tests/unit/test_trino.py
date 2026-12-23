"""Trino, when it is not there."""

from __future__ import annotations

import pytest

from marketplace_lakehouse.config import Settings
from marketplace_lakehouse.errors import LakeError
from marketplace_lakehouse.lake.trino import Trino


def test_nobody_answers() -> None:
    settings = Settings.model_construct(trino_host="127.0.0.1", trino_port=9, warehouse="lake")

    with pytest.raises(LakeError, match=r"^Trino does not answer at 127\.0\.0\.1:9"):
        Trino(settings).query("SELECT 1")

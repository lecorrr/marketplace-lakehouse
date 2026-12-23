"""The `mlh` command as a task. It lives in an environment of its own, so nothing of the platform is
imported here."""

from __future__ import annotations

import json
import os
import shlex
import signal
from collections import deque
from pathlib import Path
from subprocess import PIPE, STDOUT, Popen
from typing import IO, TYPE_CHECKING, Any, cast

from airflow.sdk import BaseOperator
from airflow.sdk.exceptions import AirflowException

from lakehouse.first_steps import first_step

if TYPE_CHECKING:
    from airflow.sdk import Context

# How much of what the command said last goes into the error and the alert. The log has it all.
LINES_KEPT = 15

# For a task that must have the lake to itself: two runs of dbt could write the same rows twice.
POOL = "lake"
POOLS = json.loads(Path(__file__).parents[2].joinpath("pools.json").read_text("utf-8"))
ALL_SLOTS: int = POOLS[POOL]["slots"]


class Mlh(BaseOperator):
    """Runs `mlh` with these arguments. What it says goes into the log line by line."""

    template_fields = ("arguments",)
    ui_color = "#e8f1fa"

    def __init__(self, *, arguments: str, alone: bool = False, **kwargs: Any) -> None:
        """`arguments` can have templates, but not in the words that say which command it is."""
        super().__init__(
            doc_md=first_step(arguments),
            pool=POOL,
            pool_slots=ALL_SLOTS if alone else 1,
            **kwargs,
        )
        self.arguments = arguments
        self._process: Popen[str] | None = None

    def execute(self, context: Context) -> None:
        command = ["mlh", *shlex.split(self.arguments)]
        self.log.info("%s", shlex.join(command))
        # Not in a `with`: that would wait for the end of a command whose time is up.
        self._process = process = Popen(  # noqa: S603  # no shell, and `mlh` checks what it is given
            command,
            stdout=PIPE,
            stderr=STDOUT,
            encoding="utf-8",
            errors="replace",
            start_new_session=True,
        )
        last: deque[str] = deque(maxlen=LINES_KEPT)
        with cast("IO[str]", process.stdout) as output:
            for line in output:
                last.append(line.rstrip())
                self.log.info("%s", last[-1])
        if process.wait() != 0:
            raise AirflowException("\n".join(last) or f"it ended with {process.returncode}")

    def on_kill(self) -> None:
        """With everything it has started, such as dbt."""
        if self._process is not None and self._process.poll() is None:
            os.killpg(self._process.pid, signal.SIGTERM)

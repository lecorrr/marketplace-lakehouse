"""One `mlh` command as a task."""

from __future__ import annotations

import subprocess
import time
from pathlib import Path
from unittest.mock import Mock

import pytest
from airflow.sdk.exceptions import AirflowException
from conftest import Install
from lakehouse.command import ALL_SLOTS, Mlh


def run(arguments: str) -> None:
    Mlh(task_id="a_task", arguments=arguments).execute({})


def test_it_is_given_every_argument_and_its_output_is_logged(
    install: Install, monkeypatch: pytest.MonkeyPatch
) -> None:
    log = Mock()
    monkeypatch.setattr(Mlh, "log", log)
    install('for each in "$@"; do echo "<$each>"; done; echo "Ціна: 5" >&2')

    run("build --anew offers 'two words' '$HOME;'")

    assert [text % value for (text, value), _ in log.info.call_args_list] == [
        "mlh build --anew offers 'two words' '$HOME;'",
        *("<build>", "<--anew>", "<offers>", "<two words>", "<$HOME;>"),
        "Ціна: 5",
    ]


def test_an_error_has_what_was_said_last(install: Install) -> None:
    install("seq 1 100; echo 'mlh: nobody answers' >&2; exit 1")

    with pytest.raises(AirflowException) as raised:
        run("load shop")

    assert str(raised.value).splitlines() == [*map(str, range(87, 101)), "mlh: nobody answers"]


def test_who_dies_without_a_word_is_noticed(install: Install) -> None:
    install("kill -9 $$")

    with pytest.raises(AirflowException, match="ended with -9"):
        run("load shop")


def test_when_its_time_is_up_everything_that_it_has_started_ends(
    install: Install, tmp_path: Path
) -> None:
    install(f"sleep 300 & echo $! > {tmp_path}/child; wait")
    task = Mlh(task_id="a_task", arguments="dbt build")
    task._process = process = subprocess.Popen(["mlh"], start_new_session=True, text=True)
    while not (child := tmp_path / "child").exists() or not child.read_text():
        time.sleep(0.01)

    task.on_kill()

    assert process.wait(timeout=5) != 0
    looked = ["ps", "-o", "stat=", "-p", child.read_text()]
    state = subprocess.run(looked, capture_output=True, check=False)
    assert state.stdout.strip() in (b"", b"Z")
    # Again, when there is nothing left to end.
    task.on_kill()


def test_who_needs_the_lake_alone_takes_every_slot() -> None:
    assert Mlh(task_id="a", arguments="load shop").pool_slots == 1
    assert Mlh(task_id="b", arguments="dbt build", alone=True).pool_slots == ALL_SLOTS > 1

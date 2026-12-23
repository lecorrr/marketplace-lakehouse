"""Every midnight in Kyiv the day that has just ended goes into the lake, the history and the
warehouse, and is checked.

No run is told what to load: every table knows how far it has come and takes in what is new. So a
run that comes late takes in everything since the last one, one that is repeated changes nothing,
and after a stop the missed runs can come one after another or not at all.
"""

from __future__ import annotations

from datetime import timedelta
from typing import TYPE_CHECKING, Any

import pendulum
from airflow.sdk import DAG
from airflow.sdk.exceptions import AirflowSkipException
from lakehouse.alerts import leave_reason, tell, watch
from lakehouse.command import Mlh
from lakehouse.days import last_day

if TYPE_CHECKING:
    from airflow.sdk import Context

SOURCES = ("shop", "storefront", "carrier", "sellers")

# What starts again by itself is back within minutes. The rest needs a person.
WITH_PATIENCE: dict[str, Any] = {
    "retries": 3,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": 2,
}


def on_sundays(context: Context) -> None:
    """Skips a task on other days. A short circuit would skip everything after it too, and with it
    the one that watches whether anything has failed."""
    if last_day(context["dag_run"].run_after).isoweekday() != 7:
        raise AirflowSkipException("only on Sundays")


with DAG(
    dag_id="marketplace",
    description="Loads, builds and checks the day that has just ended",
    schedule="0 0 * * *",
    # The end of the shop's first day.
    start_date=pendulum.datetime(2026, 9, 24, tz="Europe/Kyiv"),
    catchup=True,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=4),
    default_args={
        "execution_timeout": timedelta(minutes=30),
        "on_failure_callback": leave_reason,
    },
    on_failure_callback=tell,
    user_defined_macros={"last_day": last_day},
    doc_md=__doc__,
) as dag:
    # Stands in for the shop. A real one lives by itself.
    play = Mlh(
        task_id="play_the_day",
        arguments="advance --to {{ last_day(dag_run.run_after) }}",
        **WITH_PATIENCE,
    )
    warehouse = Mlh(
        task_id="warehouse",
        arguments="dbt build",
        alone=True,
        # A source that is down does not keep the others out of the reports.
        trigger_rule="all_done_min_one_success",
        **WITH_PATIENCE,
    )
    for source in SOURCES:
        load = Mlh(task_id=f"load_{source}", arguments=f"load {source}", **WITH_PATIENCE)
        build = Mlh(task_id=f"build_{source}", arguments=f"build {source}", **WITH_PATIENCE)
        play >> load >> build >> warehouse

    for what in ("contracts", "rejected", "freshness", "volumes", "truth"):
        warehouse >> Mlh(task_id=f"check_{what}", arguments=f"check {what}")
    for what in ("source", "history"):
        warehouse >> Mlh(task_id=f"check_{what}", arguments=f"check {what}", pre_execute=on_sundays)
    warehouse >> Mlh(
        task_id="upkeep", arguments="upkeep", alone=True, pre_execute=on_sundays, **WITH_PATIENCE
    )
    watch(dag)

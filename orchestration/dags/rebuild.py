"""Makes the history and the warehouse again from everything that was loaded: after a change to the
rules by which they are made, or when they are wrong.

Nothing is asked of the sources. What was known at which moment is part of what was loaded, so a new
rule or a new number has its whole past at once.
"""

from __future__ import annotations

from datetime import timedelta

from airflow.sdk import DAG, Param
from lakehouse.alerts import leave_reason, tell, watch
from lakehouse.command import Mlh

with DAG(
    dag_id="rebuild",
    description="Makes the history and the warehouse again from everything that was loaded",
    schedule=None,
    # It runs only when somebody starts it, so there is nothing to switch on first.
    is_paused_upon_creation=False,
    max_active_runs=1,
    params={
        "tables": Param(
            [],
            type="array",
            items={"type": "string"},
            description="Of the history, such as offers. All of them when left empty",
        )
    },
    default_args={
        "execution_timeout": timedelta(hours=3),
        "on_failure_callback": leave_reason,
        "retries": 1,
    },
    on_failure_callback=tell,
    doc_md=__doc__,
) as dag:
    history = Mlh(
        task_id="history",
        arguments="build --anew {{ params.tables | join(' ') }}",
        alone=True,
    )
    warehouse = Mlh(task_id="warehouse", arguments="dbt build --full-refresh", alone=True)
    history >> warehouse
    for what in ("history", "truth"):
        warehouse >> Mlh(task_id=f"check_{what}", arguments=f"check {what}")
    watch(dag)

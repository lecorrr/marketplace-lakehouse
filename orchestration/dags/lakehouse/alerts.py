"""One message for every run that has failed, however many of its tasks have.

A task that fails leaves the reason behind. When the run is over, Airflow calls `tell`, which puts
together what has failed, why, and what to do first.
"""

from __future__ import annotations

import logging
import os
from typing import TYPE_CHECKING, Any

import apprise
from airflow.sdk import DAG, task
from airflow.sdk.configuration import conf
from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance
from airflow.sdk.execution_time.xcom import XCom

from lakehouse.days import KYIV

if TYPE_CHECKING:
    from airflow.sdk import Context

# Where to, such as tgram://<the bot's token>/<the chat's id>. https://appriseit.com has the others.
ADDRESS = "MLH_ALERT_URL"

_REASON = "reason"
_WATCHER = "nothing_has_failed"
_LOG = logging.getLogger(__name__)


def leave_reason(context: Context) -> None:
    """For every task: what its error says, where `tell` finds it."""
    context["ti"].xcom_push(key=_REASON, value=str(context["exception"]).strip())


def watch(dag: DAG) -> None:
    """Fails the run if any of its tasks has failed. Airflow goes by the last ones, and some of them
    run whatever has happened before."""

    @task(task_id=_WATCHER, trigger_rule="one_failed", retries=0, on_failure_callback=None)
    def fail() -> None:
        raise RuntimeError("a task of this run has failed")

    list(dag.tasks) >> fail()


def tell(context: Context) -> None:
    """For every run."""
    dag_id, run_id = context["dag"].dag_id, context["run_id"]
    page = f"{conf.get('api', 'base_url', fallback='').rstrip('/')}/dags/{dag_id}/runs/{run_id}"
    try:
        text = _what_has_failed(context)
    except Exception as error:  # noqa: BLE001  # whatever it is, somebody has to hear of the run
        text = f"What it was could not be found out: {error!r}"
    _send(f"{dag_id} has failed", f"{text}\n\n{page}")


def _send(title: str, text: str) -> None:
    address = os.environ.get(ADDRESS)
    if not address:
        _LOG.warning("%s is not set, so nobody hears this: %s\n\n%s", ADDRESS, title, text)
    elif not apprise.Apprise(services=address).notify(title=title, body=text):
        # Without the address: there is a password in it.
        _LOG.error("nobody could be told this: %s\n\n%s", title, text)


def _what_has_failed(context: Context) -> str:
    dag, run_id = context["dag"], context["run_id"]
    states = RuntimeTaskInstance.get_task_states(dag_id=dag.dag_id, run_ids=[run_id])[run_id]
    failed = [t for t in dag.tasks if states.get(t.task_id) == "failed" and t.task_id != _WATCHER]
    began = f"The run of {context['dag_run'].run_after.astimezone(KYIV):%Y-%m-%d %H:%M}"
    if not failed:
        return f"{began}: {context['reason']}"
    return "\n\n".join([f"{began}:", *(_about(each, run_id) for each in failed)])


def _about(failed: Any, run_id: str) -> str:
    """`failed` is a task."""
    reason = XCom.get_one(key=_REASON, dag_id=failed.dag_id, task_id=failed.task_id, run_id=run_id)
    said = str(reason or "It has not said why. Its log may know more.")
    return "\n".join(part for part in (failed.task_id, said, failed.doc_md) if part)

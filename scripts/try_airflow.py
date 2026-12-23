"""Lets the running Airflow do two nights and a rebuild, and says how they went. The pipeline does
this on a shop that has just opened."""

from __future__ import annotations

import sys
import time
from typing import Any

import httpx

NIGHTS = 2
PATIENCE_SECONDS = 20 * 60
PATIENCE_FOR_DAGS_SECONDS = 2 * 60


class Airflow:
    def __init__(self, address: str) -> None:
        self._client = httpx.Client(base_url=address, timeout=30)
        token = self._ask("GET", "/auth/token")["access_token"]
        self._client.headers["Authorization"] = f"Bearer {token}"

    def _ask(self, method: str, path: str, **more: Any) -> Any:
        answer = self._client.request(method, path, **more)
        answer.raise_for_status()
        return answer.json()

    def wait_for_dags(self, *dags: str) -> None:
        """Airflow is up a few seconds before it has read the files that the DAGs are in."""
        deadline = time.monotonic() + PATIENCE_FOR_DAGS_SECONDS
        while missing := set(dags) - self._known_dags():
            if time.monotonic() > deadline:
                names = " and ".join(sorted(missing))
                sys.exit(f"Airflow has not read {names} after {PATIENCE_FOR_DAGS_SECONDS} s")
            time.sleep(1)

    def _known_dags(self) -> set[str]:
        return {dag["dag_id"] for dag in self._ask("GET", "/api/v2/dags")["dags"]}

    def pause(self, dag: str, paused: bool) -> None:
        self._ask("PATCH", f"/api/v2/dags/{dag}", json={"is_paused": paused})

    def start(self, dag: str) -> None:
        self._ask("POST", f"/api/v2/dags/{dag}/dagRuns", json={"logical_date": None})

    def wait_for(self, dag: str, count: int) -> bool:
        """Until so many more runs are over. Whether all of them went well."""
        over = {"state": ["success", "failed"], "order_by": "-run_after", "limit": count}
        place = f"/api/v2/dags/{dag}/dagRuns"
        before = self._ask("GET", place, params=over)["total_entries"]
        deadline = time.monotonic() + PATIENCE_SECONDS
        while time.monotonic() < deadline:
            found = self._ask("GET", place, params=over)
            if found["total_entries"] >= before + count:
                return all([self._tell(dag, run) for run in reversed(found["dag_runs"])])
            time.sleep(3)
        sys.exit(f"{dag}: {count} more runs are not over after {PATIENCE_SECONDS} s")

    def wait_until_idle(self, dag: str) -> None:
        """A run that was switched off half way ends the tasks it has begun, and no more."""
        place = f"/api/v2/dags/{dag}/dagRuns/~/taskInstances"
        while self._ask("GET", place, params={"state": ["queued", "running"]})["total_entries"]:
            time.sleep(1)

    def _tell(self, dag: str, run: dict[str, Any]) -> bool:
        print(f"{dag}  {run['dag_run_id']}  {run['state']}  {run['duration']:.0f} s")
        place = f"/api/v2/dags/{dag}/dagRuns/{run['dag_run_id']}/taskInstances"
        for task in self._ask("GET", place)["task_instances"]:
            if task["state"] == "failed":
                print(f"  {task['task_id']} has failed")
                log = self._ask("GET", f"{place}/{task['task_id']}/logs/{task['try_number']}")
                for line in log["content"]:
                    print(f"    {line['event']}")
        return bool(run["state"] == "success")


def main() -> None:
    airflow = Airflow("http://127.0.0.1:58088")
    airflow.wait_for_dags("marketplace", "rebuild")
    airflow.pause("marketplace", False)
    well = airflow.wait_for("marketplace", NIGHTS)
    # Otherwise it goes on until it has caught up with the calendar. The next night has begun.
    airflow.pause("marketplace", True)
    airflow.wait_until_idle("marketplace")
    airflow.start("rebuild")
    well = airflow.wait_for("rebuild", 1) and well
    sys.exit(not well)


if __name__ == "__main__":
    main()

# 16. A night goes on without one source, and still fails

2026-12-23

There are four sources, and any of them can be down. If everything waits for the slowest repair,
the sellers get no statement because a delivery company's API is being updated. If nothing waits,
nobody notices that the parcels are missing.

**Decision.** Each source is loaded and built on its own. The warehouse is made as soon as all of
them are done and at least one has worked. What the others bring is in the reports in the morning,
and what is missing is as old as it was. dbt refuses by itself where a hole would do harm
([decision 12](0012-a-number-is-a-sum-of-entries.md)).

The run fails all the same. Airflow judges a run by its last tasks, and those have worked. So a
last task follows all the others and fails if any of them has. The first version of the DAG had
the Sunday's work behind a short circuit, which skips everything after it, that last task too: a
check that failed on a Wednesday would have left a green night. A test that plays whole nights
found it.

**One message for a run.** When the lake itself does not answer, all four loads fail, and a
message for each task would be four about one thing. So a failed task only leaves its reason
behind. When the run is over Airflow sends one text with all the reasons, what to do first about
each, and the address of the run. It goes wherever [Apprise](https://appriseit.com) can send it,
such as to a chat in Telegram.

**Patience.** A task tries again after 1, 2 and 4 minutes, which is enough for a service that is
restarted. After that it needs a person, and nothing is lost by waiting for one: the next night
takes in what is missing.

**Consequences.** A report can be complete for the orders and a day behind for the parcels. The
message says so, because the checks run on such a night too, and they name what is late.

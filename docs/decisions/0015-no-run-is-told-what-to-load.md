# 15. No run is told what to load

2026-12-23

Airflow gives every run an interval, and the usual task loads the rows of that interval. Then the
scheduler is the only one who knows what the lake has. A run that was skipped leaves a hole, one
that is repeated has to delete before it loads, a change that arrives after its day belongs to a
run that is over, and nobody can load anything without Airflow.

These tables know how far they have come ([decision 1](0001-the-position-is-in-the-data.md)), and
the history and the warehouse know it too.

**Decision.** A task starts one `mlh` command and nothing else. The command finds out from the
tables what is new and takes it in, whatever run it was started by. The only command that gets a
date plays the simulated shop's day, and a real shop would not need it.

**Consequences.** A run that comes three days late takes in three days. One that is repeated
changes nothing, so a failed task is simply cleared. After a stop Airflow starts the missed runs
one after another, and that is right as well: the first takes in everything and the others find
nothing new. Whatever Airflow does can be done by hand, and it could be replaced by a line in a
crontab with the same numbers at the end.

A backfill is not a matter of dates either. The rows that were loaded are all still there, with
the time they were loaded at. When a rule changes or a number is added, the DAG `rebuild` makes
the history and the warehouse again from them, and the new number can be asked for as of every
morning since the first.

The grid does not say which rows a run has loaded, only that it was up to date afterwards. And a
night that has failed stays red, although the next one has taken in what it could not.

**Airflow has an image and an environment of its own.** Airflow, the platform and dbt want
different versions of the same packages, so there are three environments in the image, and the
DAGs import nothing from the platform. The official image comes with some thirty providers and
none of this; ours is made from three lock files. Airflow's begins with the versions that Airflow
was tested with, those of its constraints file.

# 1. How far a table is loaded is read from the table

2026-12-22

A load has to know where the previous one stopped. The usual places for that are a control table,
a file, Airflow's variables or a Kafka consumer group. Each is written before or after the data,
never with it, so a crash in between leaves the two disagreeing: rows are lost or loaded twice,
and nothing shows it.

**Decision.** Every row carries its load's `_as_of` or its Kafka `_offset`. The next load starts
from the largest one, taken from the bounds Iceberg keeps for each file. There is no other record.

**Consequences.** Rows and position are one commit. Restoring a table to an older snapshot moves
its position back with it. Reading the position means reading the table's manifests, which grows
with the number of files; compaction will keep that small. PyIceberg's automatic retry of a
refused commit has to stay off (`commit.retry.num-retries=0`), because it would append rows that
another load has already added. `LakeTable` refuses a table without that setting.

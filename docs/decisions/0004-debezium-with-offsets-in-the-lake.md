# 4. Debezium and Kafka carry the changes, the lake decides what it has read

2026-12-22

Debezium can write to Iceberg without Kafka, and Kafka Connect has an Iceberg sink. Both keep
their own record of what has been delivered.

**Decision.** Debezium writes to Kafka and stops there. The project's own load reads the topics
and appends to Iceberg, by the rule in decision 1. Topics have one partition, so one number is the
position. Before reading, a load writes a mark to the shop's log and waits until Debezium has
confirmed it.

**Consequences.** After a crash of Debezium a change can be in the topic twice. Both copies are
loaded with their own offsets and the same `_lsn`, and the present state takes one of them. In a
drill that killed Debezium four times in twelve days of orders, 178 changes came twice and every
number still equalled the truth. Files are written when a load runs and not every few seconds,
which leaves fewer small files and makes the lake as fresh as its schedule. The same topics will
feed other readers later.

# 8. Events and files are known by where they came from

2026-12-22

Between a visitor's phone and Kafka everything promises to deliver at least once, so an event can
arrive twice. A seller sends a file again under the same name, sometimes with a correction in it
and sometimes without. Sorting that out while loading would mean searching everything that was
loaded before, for every load.

**Decision.** A load takes everything once by its place. For an event that is its partition and
offset, and each partition has a position of its own. The table is partitioned by it too, so a
file never has rows of two partitions and Iceberg's statistics are enough to find all positions.
For a file it is the name, the time it was uploaded and the checksum of its content. Which of two
copies counts is decided when the table is read: an event once by its `event_id`, and of a
seller's lists for a day the last one that has a line to use.

**Consequences.** The name and the checksum of a file would not be enough: a seller who sends list
A, then B, then A again would keep the prices of B. The store counts time in seconds, and within
one second the later name wins. A load reads the names of all files in the table. That takes a
tenth of a second for the 617,000 rows of three full-size days, and will need an index when there
are years of them.

Kafka keeps clicks for seven days. If no load ran for longer, the missing ones are named in a
warning and the load goes on: they are gone, and stopping would only lose more. A topic that was
created again is an error, as long as it is still shorter than the lake's position in it.

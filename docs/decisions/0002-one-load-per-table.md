# 2. Each table has the cheapest load that is right for it

2026-12-22

Change data capture sees everything, so it could load every table. It also needs a replication
slot that can fill the shop's disk, and a connector and a broker that someone has to watch.

**Decision.** A table's contract names one load. Small tables are read in full. Large tables whose
rows are never deleted are read by watermark. Capture is for tables where rows are deleted or pass
through states between two loads: `offers`, `orders`, `shipments`.

**Consequences.** `mlh compare` measures what each choice costs and misses, on the same data. If
the shop starts deleting rows of a table that is read by watermark, the lake will not notice by
itself: `mlh check source` will, as rows left over.

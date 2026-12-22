# 10. The history is made from what was loaded, and can be made again

2026-12-22

Versions could be written by the loads themselves. Then a mistake in the rules for them would be
in the only copy, and a load would have to know every table it changes.

**Decision.** Loads only add rows to `bronze`. `mlh build` makes `history` from bronze alone and
notes in its commit how far it has come. The rules are written so that it does not matter in how
many steps they are applied: a test takes a history that was built day by day, with a dozen builds
killed on the way, and compares it row by row with one made in one go. `mlh build --anew offers`
throws the table away and makes it again. What decision 8 left to whoever reads bronze is settled
by the build too: an event is there once, and of a seller's lists for a day the last one counts.

**A table of versions is partitioned by the day they ended.** Versions without an end are in one
partition of their own. Iceberg replaces files and not rows, so giving a version an end means
writing its file again. With this layout only the files of the open versions are written again,
and a file of ended ones never is. Partitioned by the day they began, every partition has some
version that ends, and every build writes everything.

`benchmarks/history_layout.py` makes the same 30 days of 500,000 offers with 44,000 changes a day
in each layout. This is what a day's build writes, how long the last one takes, and how long it
takes to get all offers as of the evening before and as of 29 days ago, on two cores and a local
disk:

| Partitioned by        |  Day 10 |  Day 20 |  Day 30 | Build | Yesterday | 29 days ago |
| --------------------- | ------: | ------: | ------: | ----: | --------: | ----------: |
| Day the version ended | 12.3 MB | 14.1 MB | 14.8 MB | 0.5 s |    0.08 s |      0.30 s |
| Day it began          | 22.8 MB | 40.3 MB | 58.1 MB | 1.7 s |    0.40 s |      0.08 s |
| Nothing               | 20.0 MB | 35.2 MB | 48.7 MB | 0.8 s |    0.13 s |      0.15 s |

**Consequences.** What a build writes hardly grows with the history, and the present and the
recent past are read without opening what ended long ago. A question about a moment long past
opens every partition since. That is the price, and the rarer question.

Everything is in the lake twice, and the history takes about as much room as bronze. Once bronze
gets too long to keep, the history can no longer be made again from the beginning. Until then it
can.

PyIceberg reads versions with an end and those without in two scans, because version 0.12 fails to
compare a partition's value with anything if it is null.

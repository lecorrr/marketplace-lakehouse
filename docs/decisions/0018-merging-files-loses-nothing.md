# 18. Files are merged and snapshots forgotten, and nothing is lost

2026-12-23

Every load, every build and every run of dbt adds files and a snapshot, and nothing ever goes
away.

But here the files and the snapshots carry more than rows. How far a load has come is in the
files' statistics ([decision 1](0001-the-position-is-in-the-data.md)), and how far a build has
come is a note in its commit. Whoever merges files and forgets snapshots can lose both, and the
next build would begin from the beginning or not at all.

**Decision.** `mlh upkeep` lets Trino do the work, once a week and one table after another: small
files are merged, snapshots older than seven days are forgotten, and files that no snapshot needs
are deleted.

- The largest time or offset of a table is the same however its rows are spread over files.
- Which commit a row came with is a column. As long as every file is from one commit the
  statistics tell the commits apart; where files were merged, that column is read.
- A build's notes are said again in an empty commit, before the commits that had them go.
- A table whose load has died in the middle is left alone, because its last commits say so.
- A file that belongs to no snapshot is deleted only after a day. It may be from a load that is
  about to commit it.

If a note is lost all the same, a build says so and stops, instead of taking everything in twice.

**Consequences.** A month of the small shop, loaded and built every night, without any upkeep and
right after the first one, on two cores:

|                                            |  Before |   After |
| ------------------------------------------ | ------: | ------: |
| Files that a query may have to open        |   1,799 |     471 |
| Their size                                 |  164 MB |  102 MB |
| Snapshots                                  |   1,557 |      45 |
| A run of dbt                               |  29.9 s |  16.8 s |
| A build of the history                     |   6.4 s |   4.1 s |
| One day's numbers on every morning since   |  0.19 s |  0.08 s |
| Everything in the store, one day later     |  228 MB |  116 MB |

The upkeep took 35 s. Every number and every row was the same afterwards.

What is left are mostly files of single days, because each day is a partition of its own. After a
few years the old days could be put together by month; Iceberg can change the partitions of a
table without writing it again.

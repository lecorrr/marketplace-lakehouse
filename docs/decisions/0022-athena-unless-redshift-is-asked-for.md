# 22. On AWS Athena runs the SQL, unless Redshift is asked for

2026-12-24

An account on AWS's Free plan has no Redshift, and from the Paid plan there is no way back. So
nobody could look at the lake on AWS without a step that cannot be undone.

**Decision.** `make aws-up` makes the lake with Amazon Athena, and `make aws-up ENGINE=redshift`
makes it with Redshift. The same command turns one into the other: the lake and its history stay,
and dbt makes the warehouse anew.

- **Athena has no server.** It finds the lake's tables in Glue and is paid for by what a query
  reads: $5 for a terabyte, and 10 MB at least. The week of the demo is one cent of that. What dbt
  makes with it are Iceberg tables in the lake, as with Trino here.
- **One engine at a time.** Each has a module in `infrastructure` with what only it needs, and the
  platform's role gets the rights for this one alone.

**Athena is made from Trino, but it is not the Trino that we have here.** The models are the same,
and the macros have a third version:

- It reads times with a zone and cannot write any. So its tables have times without one, in UTC,
  and a model says `stored(...)` where a moment goes into a table. Views have a stricter rule, so
  the two views are tables there.
- Its intervals have whole milliseconds. Midnight less a microsecond is midnight again, and what
  ended at that moment would have been counted for the wrong day. Trino has finer intervals only
  since version 484, of October 2026. Athena's macros work without any.
- It knows the time zone `Europe/Kiev` and not `Europe/Kyiv`.
- dbt's adapter cannot replace rows of an Iceberg table, only add some. So the statement that
  deletes what a run brings again comes first, by itself. If the run ends before the rest is done,
  the next one finds the table a moment behind and goes on from there. A test does that.

**It is tested on a real Trino.** The tests play Athena's own interface, and run every statement
that arrives there in the Trino from `compose.yaml`, with the imitated Glue and S3 as its catalog
and with the rights of the platform's role. What Athena is known to refuse is refused before. All
21 tables have to be the same, row for row, as those of the lake here.

**Consequences.** Athena writes every answer into the lake's bucket, where a rule deletes it after
a day. There is no limit for a day, as Redshift has one. Each query is stopped after a gigabyte,
which is half a cent.

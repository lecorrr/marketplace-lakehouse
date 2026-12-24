# 14. dbt runs on Trino here, and will run on Redshift

2026-12-23

The warehouse is meant for Amazon Redshift, which exists only at AWS and costs money by the hour.
Models have to be written, changed and tested every day, on a desktop and in CI.

**Decision.** The models run on Trino, which reads and writes the lake's own Iceberg tables. They
are written for both engines. What the two do not agree on is in macros with a version for each:
how to write a moment down, where a day begins, and which day a midnight belongs to.

**Redshift's version is tested without Redshift.** In a test dbt builds the whole warehouse a
second time through its real adapter for Redshift. The other end is a stand-in, which translates
every statement with sqlglot, runs it in DuckDB on the same history, and refuses what Redshift is
known to refuse. Every row of all 21 tables has to be the same as Trino's. DuckDB is not Redshift,
and the first run there may still find something. But the test has earned its place already:

- `turnover * percent / 100` is exact in Trino and was not in DuckDB, which made 67.42 out of
  67.425. Now it is `* 0.01`, which is exact everywhere.
- AWS's documentation says in one place that Redshift shows the times of an Iceberg table with
  their zone, and in another that it shows them without it. `at time zone` means the opposite in
  the two cases. The models now give the same rows either way, and the test tries both.
- A view of the lake's tables is refused by Redshift, unless it says that it is not bound to them.

**dbt Core 1, not 2.** The second version is a new engine, and it has an adapter for Redshift but
none for Trino.

**dbt has an environment of its own.** It wants older versions of some packages than the platform.
`warehouse/pyproject.toml` and its lock file keep the two apart, and `make install` installs both.

**Consequences.** Nobody needs an account at AWS to work on a model. A function that only one
engine has can be used only inside a macro. A test fails when a model uses a function that nobody
has looked up in Redshift's documentation, or something that this documentation rules out.

**Since 0.7.0** there is a third engine, Amazon Athena, and it is the first choice on AWS:
[decision 22](0022-athena-unless-redshift-is-asked-for.md).

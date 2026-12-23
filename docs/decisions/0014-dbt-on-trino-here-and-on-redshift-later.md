# 14. dbt runs on Trino here, and will run on Redshift

2026-12-23

The warehouse is meant for Amazon Redshift, which exists only at AWS and costs money by the hour.
Models have to be written, changed and tested every day, on a desktop and in CI.

**Decision.** The models run on Trino, which reads and writes the lake's own Iceberg tables. They
are written for both engines. What the two do not agree on is in macros with a version for each:
how to write a moment down, where a day begins, and which day a midnight belongs to.

**Redshift's version is tested without Redshift.** A test lets dbt write down what it would tell
Redshift, translates it with sqlglot, runs it in DuckDB on the same history, and compares every
row of all 21 models with Trino's. DuckDB is not Redshift, and the first run there may still find
something. But it looks at time zones the way Redshift does, and it has earned its place already:
`turnover * percent / 100` is exact in Trino and was not in DuckDB, which made 67.42 out of
67.425. Now it is `* 0.01`, which is exact everywhere.

**dbt Core 1, not 2.** The second version is a new engine, and it has an adapter for Redshift but
none for Trino.

**dbt has an environment of its own.** It wants older versions of some packages than the platform.
`warehouse/pyproject.toml` and its lock file keep the two apart, and `make install` installs both.

**Consequences.** Nobody needs an account at AWS to work on a model. A function that only one
engine has can be used only inside a macro, and a test fails if Redshift would be told something
that sqlglot does not know as Redshift's.

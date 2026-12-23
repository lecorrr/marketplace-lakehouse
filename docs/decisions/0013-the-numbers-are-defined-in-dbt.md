# 13. The numbers are defined in dbt and nowhere else

2026-12-23

Version 0.3.0 had the daily numbers as a query in Python, run by DuckDB on the history. It was
right, and `mlh check truth` proved it. The warehouse needs the same numbers as tables, for people
who do not run `mlh`.

Two definitions agree until somebody changes one of them. Then a report and a check say different
things, and the check is about a query that nobody uses.

**Decision.** The models in `warehouse` are the only definition. `mlh numbers` reads
`daily_numbers_as_known`, and `mlh check truth` compares the same table with the simulator. The
query in Python is gone. DuckDB still answers `mlh at`, which is a question about the rows of the
history at some moment and not about a day's numbers.

**Consequences.** What the check proves is what analysts read. It needs a run of dbt first, and
says so when the warehouse is behind.

The judge has to stay independent. The simulator counts with its own arrays, and a second
bookkeeper in the tests goes through its rows one by one. Neither shares a line with the models.

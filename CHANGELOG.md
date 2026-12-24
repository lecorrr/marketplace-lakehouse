# Changelog

## 0.7.0 (2026-12-24)

The lake on AWS with Amazon Athena, which works on an account with the Free plan.

- `make aws-up` now makes the lake with Athena: a bucket, four databases in Glue, a workgroup and
  a role. The week of the demo costs about 3 cents, and nothing costs anything by the hour.
  `make aws-up ENGINE=redshift` makes it with Redshift as before, and turns one into the other. A
  lake that is there keeps its engine.
- The dbt models run on Athena too. Its tables are Iceberg tables in the lake, and a run adds to
  them what has become known since the last one, as on the other engines.
- `mlh --aws status` and the demo say what the engine has cost in the last seven days, Athena or
  Redshift.
- `make aws-up` ends by asking the engine something in the platform's role, so a right that is
  missing shows at once. `make aws-check` no longer turns away an account on the Free plan, unless
  it is for Redshift.
- A table that dbt has left without its files, because it was stopped while deleting it, no longer
  keeps `mlh --aws reset` and the demo from emptying the lake.
- On GitHub the demo and the comparison of loads have a job of their own.
- All of this has met only imitations of AWS so far.

`.env.aws` from 0.6.0 still works, and `make install` installs dbt's adapter for Athena.

## 0.6.0 (2026-12-23)

The lake on AWS: S3, Glue and Amazon Redshift, made and deleted by a command.

- `make aws-up` makes a bucket, two databases in Glue, two roles and Redshift Serverless with
  Terraform, `make aws-down` deletes them and looks whether anything is left, and `make aws-check`
  says whether an account is ready. Redshift lets in one address, and stops at 8 RPU-hours a day
  ($2.99) and 20 a month. [docs/aws.md](docs/aws.md) has the steps and the prices.
- `mlh --aws` before a command means the lake over there: `load`, `build`, `dbt`, `check`,
  `numbers`, `demo` and the others work as they do here. `status` and the demo say what Redshift
  has charged.
- The platform works with a role that may touch the lake and nothing else.
- A commit to Glue is sent once. PyIceberg alone would delete a table's files if the answer to a
  commit got lost on the way.
- The dbt models give the same rows on both engines, whether Redshift shows the lake's times with
  a zone or without. `commission_rates_by_day` calls its rate `commission_percent`, because
  `percent` is a reserved word there.
- All of this has met only imitations of AWS so far.

A shop opened by 0.5.0 or 0.5.1 can stay open. `make install` installs what is new for AWS.

## 0.5.1 (2026-12-23)

Only the checks have changed, and nothing in the platform.

- The job on GitHub that runs two nights with Airflow installs dbt too. Without it the job failed
  after the nights, which had gone well.
- `make nights` waits until Airflow has read the DAGs. On a slow machine it could begin a moment
  too early and find none.
- Dependabot leaves the project's own package and images alone. It looked for them in public
  registries and failed there.

## 0.5.0 (2026-12-23)

Every night: Airflow runs it all, says when a night has failed, and the lake is kept in shape.

- `make airflow` starts Airflow 3.4 with the DAG `marketplace`. At midnight in Kyiv the four
  sources are loaded and built side by side, dbt brings the warehouse up to date, and the result
  is checked. First it catches up with the calendar, one run for every day since the shop opened.
- A source that is down does not keep the others out of the reports. The night fails all the same,
  and one message says what has failed, why, and what to do first. `MLH_ALERT_URL` says where the
  message goes, such as to a chat in Telegram.
- The DAG `rebuild` makes the history and the warehouse again from what was loaded, after a rule
  has changed. `mlh build --anew` without a name does that for the history of every table.
- `mlh check freshness` fails when the newest row of a table is older than its contract allows,
  and `mlh check volumes` when a day has less than half of what is usual.
- `mlh upkeep` merges small files, forgets snapshots older than a week and deletes what no
  snapshot needs. Airflow does it on Sundays.
- `mlh advance --to <day>` plays the shop until that day is over, and nothing if it is over.
- When the store or the catalog does not answer, every command says so in a line. A query gives up
  after a quarter of a minute without the store, and no longer after minutes.
- SeaweedFS is 4.58, and no longer needs some twenty free gigabytes before it takes files for a
  second bucket.

`.env` needs three more settings, which `make env` adds. A shop opened by 0.3.0 or 0.4.0 can stay
open, and Airflow goes on with it.

## 0.4.0 (2026-12-23)

The warehouse: dbt models on Trino, kept like a ledger.

- `mlh dbt build` makes it from the history: the numbers of every day as they are known now and as
  they were on every morning since, the items sold, the deliveries and the visits, the products,
  sellers and customers, and the offers in every state they have been in. dbt tests each table
  before it makes the next ones from it.
- `sales_ledger` has an entry for every time an item's money changed, and no entry is ever
  changed. `seller_statements` is what each seller is told and paid in the evening, and
  `mlh statements 20` shows it. What is cancelled or corrected later is in a later statement.
- The daily numbers are defined in the dbt models and nowhere else. `mlh numbers` and
  `mlh check truth` read them there and need `mlh dbt build` first.
- The commission is rounded to whole kopecks for each item, and no longer once for the day.
- Trino 484 is a new service and needs up to 3 GB of memory. dbt has an environment of its own in
  `warehouse`, which `make install` installs too.
- The models are written for Amazon Redshift as well. A test runs what Redshift would be told in
  DuckDB, and every row has to be the same as on Trino.
- `mlh numbers` has no `--live` any more. The warehouse says itself as of when its numbers are.

A shop opened by 0.3.0 can stay open: after the update `uv run mlh dbt build` makes its warehouse.

## 0.3.0 (2026-12-22)

The history: any number as of any moment, as it was and as we knew it.

- `mlh build` makes every version of every row from what was loaded, with two times: since when it
  was so in the shop, and since when the lake knew it. It can run after every load or once a week,
  and the history comes out the same. `mlh build --anew offers` makes a table again.
- `mlh numbers <day>` shows a day's numbers as they were known on every morning since,
  `mlh at <moment>` what there was in the shop at some moment, with `--known-at` as far as was
  known at another, and `mlh versions <table> <key>` the life of one row.
- Two numbers that go on changing after their day: the turnover without the cancelled orders, and
  the marketplace's commission at the rates in force on that day.
- `mlh check truth` asks about every day on every evening since, which makes 560 numbers in the
  demo where it was 108 before. `mlh check history` looks for versions that overlap or that a sale
  contradicts.
- The simulated shop has a clock, so that a load in December can be known on an evening in
  September.
- An emptied table (`TRUNCATE`) is loaded like any other change and no longer stops the load.
- All times that are printed are Kyiv's.
- The clients of Kafka no longer print that they try something again.

A shop opened by 0.2.0 has to start over: `uv run mlh reset --yes`, or `make demo`.

## 0.2.0 (2026-12-22)

What comes from outside the shop: clicks, parcels and price lists.

- Click events from a Kafka topic with six partitions. Each partition has a position of its own in
  the lake, an event that arrives twice counts once, and one that arrives days late counts on the
  day it happened.
- Parcels from a delivery company's API, a small service of its own in `services/carrier` that
  asks to slow down, fails now and then and hears of some updates hours late.
- The sellers' price lists from a bucket: CSV in two encodings and two dialects, and Excel. The
  last readable list of a seller for a day counts, whatever was sent before it.
- Contracts can have rules. A row from outside that does not fit is kept with the reason.
  `mlh check rejected` fails when there are too many, and `mlh rejected` says which file and line
  they are from.
- `mlh load` goes on when a source fails, names it and exits with 1. It can load one source alone.
- `mlh set-aside` lets the next load begin a table again and keeps what it had under another name.
- The simulator plays visitors, the delivery company and the sellers, and `mlh check truth`
  compares their numbers too: 108 in the demo instead of 38.
- `make env` adds missing settings to an existing `.env` instead of refusing.
- Reading a topic no longer waits half a second at the end of each partition.

A shop opened by 0.1.0 has to start over: `uv run mlh reset --yes`, or `make demo`.

## 0.1.0 (2026-12-22)

The marketplace, and its database in the lake.

- A shop in PostgreSQL 18: sellers, categories, commission rates, products, customers, offers,
  orders, order items, shipments and returns, with every rule of the domain as a constraint.
- A simulator that plays the shop a day at a time in three sizes, up to 500,000 offers and 5,000
  orders a day. The same profile, seed and date give the same shop, and it knows what really
  happened.
- Full, incremental and change data capture loads into Iceberg tables on S3 (SeaweedFS and
  Lakekeeper on a desktop), partitioned by day. A load that is killed, or races another one, loses
  nothing and doubles nothing.
- Contracts for every table. The database keeps names and phone numbers from the lake's roles.
- `mlh check` compares the lake with the contracts, with every row of the shop and with the truth;
  `mlh compare` loads the same offers in three ways and shows what each one misses.
- `mlh recapture` for a lost replication slot, an emptied table or a deleted topic, and a runbook.
- A Compose file for all services, and CI that runs the whole suite, the demo and the comparison.

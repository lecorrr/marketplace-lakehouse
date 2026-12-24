# marketplace-lakehouse

[![CI](https://github.com/lecorrr/marketplace-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/lecorrr/marketplace-lakehouse/actions/workflows/ci.yml)

Data platform for an online marketplace, where hundreds of sellers offer the same products at
prices that change several times a day. A simulator plays the shop in PostgreSQL and the world
around it. The shop's tables go to Apache Iceberg on S3, each in the way that suits it: read in
full, read by watermark, or captured change by change from the database's log with Debezium and
Kafka. So do the clicks on its site from Kafka, the parcels from a delivery company's API, and the
price lists its sellers send as CSV and Excel files.

From what was loaded the lake makes a history that can answer for any moment: what the offers cost
at five past two last Friday, or which commission a report said on Monday and which one is right.
From the history dbt makes the warehouse: the numbers of every day, a star schema, and the ledger
that the sellers are paid from. Airflow runs it all every night, and says so when a night fails.
The lake can also be on AWS, in S3 and Glue with Amazon Athena or Amazon Redshift for the
warehouse, and one command each makes that and deletes it again.

The simulator knows what really happened on every day, so the lake is not checked against itself.
Every row of the shop is compared with it, every click and every file is accounted for, and every
day's orders, commission, visitors, deliveries and prices have to equal the truth, on each evening
since.

All seven parts are built. The one on AWS has met only imitations of AWS so far, as the
[roadmap](#roadmap) says.

## What was the commission on 26 September?

That depends on the morning you ask:

| Asked on                               |       27 Sep |       28 Sep |       29 Sep |       30 Sep |
| -------------------------------------- | -----------: | -----------: | -----------: | -----------: |
| Turnover, without the cancelled orders | 3,291,653.84 | 3,166,059.88 | 3,166,059.88 | 3,166,059.88 |
| Commission                             |   217,554.08 |   210,513.60 |   208,649.84 |   208,649.84 |
| Cost of delivery                       |     9,548.00 |     9,603.00 |     9,603.00 |     9,614.73 |
| Visitors                               |        6,688 |        6,726 |        6,762 |        6,768 |

On the 27th seven of the day's customers cancelled, and the delivery company heard of a parcel it
had taken in the evening before. On the 28th somebody corrected a category's rate, with effect
from the 26th. On the 29th a parcel was weighed again. All the while phones that had been offline
sent in their visits. Every one of these numbers was right when it was asked for. A table that has
only the present can say the last column, and nobody can tell why last week's report said
something else.

So every version of every row has two times: since when it was so in the shop, and since when the
lake knew it. Textbooks call that a bitemporal table, and its first half a slowly changing
dimension of type 2. A question can be asked with either:

```sh
uv run mlh numbers 2026-09-26                                             # the table above
uv run mlh at '2026-09-26 14:05'                                          # what was on sale then
uv run mlh at '2026-09-26 14:05' --known-at '2026-09-27'                  # as far as we knew
uv run mlh versions offers 3182                                           # one offer's life
```

The simulator also knows what a perfect report would have said on each evening. `mlh check truth`
asks the warehouse about every day on every evening since, and in the demo 560 of 560 numbers are
right. `mlh check history` compares the lake with the receipts: each of the 3,632 items has to be
sold at the price that the history has for the offer at that second.

## What is a seller paid?

The sellers get a statement every evening, and their money. So when an order of last week is
cancelled today, last week's statement cannot be written again. These are three evenings of seller
20:

| Statement of | Sold that day | Earlier days corrected | Refunded | Commission |     To pay |
| ------------ | ------------: | ---------------------: | -------: | ---------: | ---------: |
| 27 Sep       |     61,373.48 |                -389.99 |     0.00 |   4,171.79 |  56,811.70 |
| 28 Sep       |    107,150.95 |                   0.00 |     0.00 |   6,441.54 | 100,709.41 |
| 29 Sep       |     60,851.99 |              -6,299.50 | 1,199.00 |   3,493.04 |  49,860.45 |

On the 27th somebody cancelled an order of the day before, and its commission went back with it.
The rate that was corrected on the 28th gave the seller back 24.68 for two sales of the 26th. On
the 29th an order was cancelled, and goods came back.

Each time an item's money changes, `sales_ledger` gets one more entry: sold, cancelled, commission
corrected, returned. No entry is ever changed, as in any bookkeeper's ledger. A statement is the
sum of what became known that day, so every kopeck is paid once. The entries up to some midnight
add up to what was known at that midnight, and that is where the table of the commission comes
from. If the ledger does not add up to the sales, dbt stops before it makes a statement.

```sh
uv run mlh statements 20                                                  # and every other evening
docker compose exec trino trino --catalog marketplace --schema marts      # anything else, in SQL
```

## What each way of loading misses

The same 500,000 offers of 300 sellers, loaded once a day for 30 days in three ways
(`mlh compare --profile full --days 30`):

|                                         |       Full | Incremental | Change capture |
| --------------------------------------- | ---------: | ----------: | -------------: |
| Offers in the lake, of 500,187          |    500,187 |     514,871 |        500,187 |
| Deleted in the shop, still in the lake  |          0 |      14,684 |              0 |
| Versions of an offer kept, of 1,659,011 |      98.3% |       98.3% |           100% |
| Rows loaded                             | 15,502,312 |   1,631,443 |      1,673,695 |
| Size in the lake                        |     366 MB |       43 MB |          55 MB |

An incremental load costs a tenth of a full one, but it never hears of a deleted offer: after a
month, 14,684 offers that no longer exist are still in the lake. Both see only the last of the
prices an offer had during a day. Change capture sees everything for about the price of an
incremental load, plus a replication slot, Debezium and Kafka to look after. So every table has
the cheapest load that is right for it:

| Load           | Tables                                            | Because                                       |
| -------------- | ------------------------------------------------- | --------------------------------------------- |
| Full           | `sellers`, `categories`, `commission_rates`       | a few hundred rows                            |
| Incremental    | `products`, `customers`, `order_items`, `returns` | large, rarely changed, never deleted          |
| Change capture | `offers`, `orders`, `shipments`                   | deleted, or pass through states between loads |

## What goes wrong outside the shop

The shop's database keeps its own rules. Nobody else does. The simulator sends what such sources
really send, and the lake has to end up with the right numbers anyway:

- **Clicks, from Kafka.** 1 in 100 arrives twice, some are two days late, and 1 message in 2,000
  is no usable event. The load reads each partition from its own position. An event is counted
  once by its id, on the day it happened.
- **Parcels, from a delivery company's API.** It asks to slow down, fails now and then, and hears
  of some updates hours after the time they carry. The load waits as told, asks for the last six
  hours again and leaves out what it has.
- **Price lists, as CSV and Excel files.** Old Windows encoding, decimal commas, "договірна" for a
  price, a wrong list and then the right one, half a file. The load knows a file by its name, time
  and checksum, and the last readable list of a seller for a day counts.

A row that does not fit its contract is not dropped, and it does not stop the others. It is kept
in the same table with the reason, and a check fails when there are too many of them:

```
Check: rejected
  clicks                   148 of 299,088 rows, 0.05% where 1% is allowed
                            88 not a JSON event
                            30 event_id is missing
                            30 product_id is not bigint
  parcels                    0 of 486 rows, 0.00% where 0% is allowed
  price_lists              415 of 40,616 rows, 1.02% where 5% is allowed
                           203 price is not numeric(12,2)
                           111 broken rule: the price is positive
                           100 price is missing
                             1 unreadable file: not an Excel file (File is not a zip file)
```

On the third day of a full-size shop 535,000 clicks loaded in 5.5 s, 198,000 price-list lines from
114 files in 6.9 s and 3,600 parcel updates in 0.5 s, on two cores of a cloud machine that also
ran all the services. The history took in such a day, 810,000 rows, in 8 s and 1.1 GB of memory,
and dbt brought the warehouse up to date in less than a minute. What the shop looked like at some
moment is known half a second after the question.

## Every night

```sh
make airflow      # http://127.0.0.1:58088, where the DAG `marketplace` waits to be switched on
```

![33 nights in Airflow, one column for each](docs/airflow.png)

Every column is a night. What is pink was skipped: three tasks have work only on Sundays, and the
last one only when something has failed. In the red night a source was down. After all of them
every table was equal to its source, and 11,060 of 11,060 numbers were right.

At midnight in Kyiv the four sources are loaded side by side, the history is built, dbt brings the
warehouse up to date, and the result is checked. The simulated shop opened in September, so
Airflow first catches up with the calendar, one run for every day. After that there is one a
night.

- **No run is told what to load.** Every table knows how far it has come. A run that is three days
  late takes in three days, one that is started twice changes nothing, and nobody has to know
  which nights were missed.
- **A backfill is a rebuild.** The DAG `rebuild` makes the history and the warehouse again from
  what was loaded, and asks nothing of the sources. When something was known is part of what was
  loaded, so a number that is invented today can be asked for as of any morning since September.
- **Silence is noticed.** A load that finds nothing new is no failure. So a check looks at how old
  the newest row of every busy table is, and another one compares the day with what is usual.
- **The lake is kept in shape.** On Sundays small files are merged and old snapshots forgotten.
  After a month without that a run of dbt took 30 s, and
  [17 s](docs/decisions/0018-merging-files-loses-nothing.md) right after it. The files also say
  how far each load has come, and a test makes sure that they still do.
- **One message for a night that has failed**, however many of its tasks have. It goes to the
  address in `MLH_ALERT_URL`, such as a chat in Telegram. On the last night of September the
  delivery company's API was down. The other sources were loaded, the reports were there in the
  morning, and this came:

```
marketplace has failed
The run of 2026-10-01 00:00:

load_carrier
mlh: carrier: the carrier's API at http://carrier:8000 still fails after 6 attempts: ConnectError
First: see who did not answer, and clear this task when it does again. Nothing is lost: the next
load goes on where the last one ended.

check_freshness
  parcels           newest from 2026-09-29 23:56,  24.1 h old, 24.0 h allowed  LATE
...
```

## On AWS

```sh
make aws-up               # Terraform makes a bucket, databases in Glue, and a workgroup in Athena
uv run mlh --aws demo     # the same week, with the lake and the warehouse over there
make aws-down             # deletes all of it, and looks whether anything is left
```

The loads, the history, the dbt models and the checks are the same, and so is what has to come
out: every number that the simulator knows. What changes is where the files are, who keeps the
catalog, and who runs the SQL.

- **With Athena it costs 3 cents**, and works on an account with AWS's Free plan. Athena has no
  server: it reads the lake's own Iceberg tables, and dbt's tables become Iceberg tables beside
  them. A query is stopped when it has read a gigabyte.
- **Or with Redshift.** `make aws-up ENGINE=redshift` makes Redshift Serverless instead, for the
  same history and the same models. It is $1.50 for an hour of computing and nothing while it
  waits. At 8 RPU-hours a day, which is $2.99, it answers nobody until tomorrow.
- **Nobody's own rights are used.** The platform takes on a role that may touch the lake and
  nothing else. The tests hold it to that role: they read the policies from the same files as
  Terraform.
- **A lost answer costs nothing.** If the answer to a commit gets lost on the way, AWS's client
  asks again, Glue refuses the second one, and PyIceberg then deletes the files of a commit that
  [stands](docs/decisions/0019-a-commit-to-glue-is-sent-once.md). Here a commit is sent once, and
  the next load asks the table how far it goes.

[docs/aws.md](docs/aws.md) has the steps, the prices, and what has been tested without AWS.

## How it works

```mermaid
flowchart LR
    simulator[Simulator] -- orders, prices, returns --> shop[(PostgreSQL: the shop)]
    shop -- 3 tables in full, 4 by watermark --> batch[Batch loads]
    shop -- the log of 3 tables --> debezium[Debezium] --> kafka[(Kafka)] --> changes[Change loads]
    simulator -- clicks --> kafka
    kafka --> events[Event loads]
    simulator -- parcels --> carrier[The delivery company's API] --> parcels[Parcel loads]
    simulator -- price lists --> inbox[(S3: the sellers' inbox)] --> files[File loads]
    batch & changes & events & parcels & files --> bronze[(Iceberg: every row that arrived)]
    bronze -- build --> history[(Iceberg: every version, with its two times)]
    history -- dbt on Trino --> marts[(Iceberg: ledger, statements, daily numbers, star schema)]
    marts --> answers([Any number as of any moment])
    history & marts --> checks{Checks}
    shop & kafka & carrier & inbox -- everything again --> checks
    simulator -- what really happened --> checks
```

- **Nothing lost, nothing doubled.** A load keeps no record of its progress. It asks the table how
  far it goes: the largest time or Kafka offset in the statistics Iceberg keeps for every file.
  Rows and position are one commit, so they cannot disagree. A test kills loads, builds and runs
  of dbt at more than two dozen random moments, and the next one always finishes the work.
- **Two loads at once are safe.** PyIceberg answers a refused commit by trying again, which would
  add the same rows twice. These tables are created with that turned off, and a test makes two
  loads race: one wins, the other says so.
- **The history can be made again.** It comes from the loaded rows and nothing else, and since
  when something is known is a matter of the load that brought it, not of the build. Whether it is
  built after every load or once from the beginning, every row comes out the same.
- **A build writes only what it must.** A table of versions is partitioned by the day they ended.
  Those that have no end yet are in one partition, which is written again; the others never are.
  After 30 days of 500,000 offers a build writes 15 MB that way, and
  [58 MB](docs/decisions/0010-the-history-is-made-from-what-was-loaded.md) if the versions are
  partitioned by the day they began.
- **A number is a sum.** What the lake knew from Monday to Wednesday is an entry of +1 on Monday
  and one of -1 on Wednesday. So the tables of the warehouse only grow, a run adds what has become
  known since the last one, and a morning's numbers never have to be kept as a copy of a report.
- **One definition of every number.** It is in the dbt models. The commands and the checks ask the
  warehouse and count nothing themselves.
- **Three engines.** The models are written for Trino, Amazon Athena and Amazon Redshift, and the
  few things they do not agree on are in macros. A test lets dbt build the warehouse with all
  three and compares every row. Athena and Redshift exist only at AWS, so in the test dbt's own
  adapters for them talk to stand-ins. Athena's statements run in Trino, which it is made from,
  and Redshift's are translated for DuckDB.
- **No late rows missed.** `updated_at` is when a transaction started, not when it was committed.
  An incremental load therefore reads only up to the start of the oldest transaction still open.
- **Personal data stays out.** Names and phone numbers are not in the contracts, so the database
  refuses them to the lake's roles and leaves them out of the captured changes. The loads leave
  out a visitor's address and the name on a parcel in the same way.
- **Contracts.** One TOML file per table names its columns, their types, its load and, for what
  comes from outside, its rules. The grants, the publication, the queries, the parsers and the
  Iceberg schemas all come from it. When the shop drops or changes a column the load stops; when
  it adds one, the check asks whether to share it.
- **One source down, the others go on.** The delivery company's API does not answer: the parcels
  wait for the next load, and everything else is loaded.

[ARCHITECTURE.md](ARCHITECTURE.md) has the modules, the tables' layout and how to add a table or a
source, [docs/decisions](docs/decisions) why it is built this way, and
[docs/runbook.md](docs/runbook.md) what to do when something fails.

## Quick start

Needs Docker 25 with Compose 2.24 or newer ones, [uv](https://docs.astral.sh/uv/), and about 6 GB
of free memory, or 9 GB with Airflow.

```sh
make install
make env          # .env with generated passwords
make up           # PostgreSQL, the object store, the catalog, Kafka, Debezium, the API, Trino
make demo         # a week of a small shop, loaded and built day by day and checked
make compare      # its offers loaded in three ways
make airflow      # the same services and Airflow, which goes on from there
```

The demo ends with the checks, and with one day's numbers as they were known on the mornings after
it:

```
Check: source
  offers                12,011 rows at the source     12,011 in the lake  equal
  orders                 2,746 rows at the source      2,746 in the lake  equal
  ...
  clicks               299,088 rows at the source    299,088 in the lake  equal
  parcels                  919 rows at the source        919 in the lake  equal
  price_lists              106 files at the source        106 in the lake  equal
Check: history
  53,649 versions of rows, none overlap
  3,632 of 3,632 items were sold at the price that the offer had at that moment
...
Check: truth
  560 of 560 numbers are right, asked at each of 7 midnights about every day before
```

Or a step at a time:

```sh
uv run mlh reset --yes
uv run mlh open --profile small
uv run mlh advance --days 2
uv run mlh load       # what is new at the sources, into bronze
uv run mlh build      # what is new in bronze, into the history
uv run mlh dbt build  # what is new in the history, into the warehouse, and its tests
uv run mlh check
uv run mlh status
```

The profiles are `tiny` (240 offers), `small` (12,000) and `full` (500,000 offers, 5,000 orders
and half a million clicks a day). The same profile, seed and start date give the same shop row for
row, the clicks and the sellers' files included.

## Tests

- `make check`: formatting, lint, import rules, strict types and the unit tests. Needs no
  services.
- `make integration`: every test, against the running services. Loads and builds are killed and
  raced, transactions held open, tables emptied, the replication slot dropped, the topics deleted
  and files replaced while they are read. A warehouse that was made day by day has to be the same,
  row for row, as one that was made at once.
- The DAGs have tests of their own in `make check`. They play whole nights with everything of
  Airflow's but the scheduler: a good one, a Sunday, one without a source, one without any.
- `mlh dbt build` runs 38 tests on the data, each before anything else is made from it. Another 13
  give the models a few rows written by hand: a rate announced and taken back, an offer that ends
  at midnight, the day in October that has 25 hours.
- The lake on AWS is tested without an account: S3, Glue, Athena's interface and the roles are
  imitated, and refuse whatever the platform's role may not do. `make aws-test` checks the
  Terraform code.

A second bookkeeper in plain Python goes through everything the simulator sends, row by row, and
has to arrive at the same truth. Hypothesis sends the parsers whatever it can think of, and leads
rows through random lives of changes, deletions, stopped captures and repeated messages: at every
moment, as known at any other, the history has to say what a plain list of events says.

CI runs all of it with the same Compose file. Next to that it plays the demo and the comparison,
and starts Airflow on a shop that has just opened, for two nights and a rebuild (`make nights`).

## Roadmap

| Part                                                                              | Status |
| --------------------------------------------------------------------------------- | ------ |
| 1. The marketplace: its database and a simulator that knows the truth             | 0.1.0  |
| 2. Ingestion: full, incremental and change data capture from the database         | 0.1.0  |
| Click events, a delivery company's API, the sellers' price files                  | 0.2.0  |
| 3. Storage: Iceberg on S3, partitioned by day                                     | 0.1.0  |
| The history's partitions, chosen by measurement                                   | 0.3.0  |
| Compaction, and old snapshots expired                                             | 0.5.0  |
| 4. History: any number as of any moment, "as we knew it then" against "as it was" | 0.3.0  |
| 5. Warehouse: dbt models on Trino                                                 | 0.4.0  |
| The same models on Amazon Redshift                                                | 0.6.0* |
| The same models on Amazon Athena                                                  | 0.7.0* |
| 6. Operations: Airflow, backfills, freshness and completeness checks, alerts      | 0.5.0  |
| 7. AWS with Terraform: S3, Glue and Redshift, created and destroyed by a command  | 0.6.0* |
| The same with Athena, on an account with the Free plan                            | 0.7.0* |

\* Built, and tested against imitations of AWS. The first run on AWS itself is still to come.

## Limits

- The shop and its data are invented. Volumes, prices and habits are plausible, not measured.
- It is a lab on one machine: one Kafka broker, one database, no replicas, no TLS between
  services. On AWS there is only the lake.
- Airflow runs its tasks in the container of its scheduler. That is one machine again, and a task
  that needs more memory than it has would need another executor.
- The states that sales have been in are made anew by every run of dbt, not added to. After five
  days of the full-size shop that is 62,000 rows and 4 s, and it grows with every day.
- The history has what the loads have seen. A row that is read by watermark twice a day has at
  most two versions a day, whatever happened in between.

## License

[MIT](LICENSE)

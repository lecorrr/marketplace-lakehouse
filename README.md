# marketplace-lakehouse

[![CI](https://github.com/lecorrr/marketplace-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/lecorrr/marketplace-lakehouse/actions/workflows/ci.yml)

Data platform for an online marketplace, where hundreds of sellers offer the same products at
prices that change several times a day. A simulator plays the shop in PostgreSQL and the world
around it. The shop's tables go to Apache Iceberg on S3, each in the way that suits it: read in
full, read by watermark, or captured change by change from the database's log with Debezium and
Kafka. So do the clicks on its site from Kafka, the parcels from a delivery company's API, and the
price lists its sellers send as CSV and Excel files.

The simulator knows what really happened on every day, so the lake is not checked against itself.
Every row of the shop is compared with it, every click and every file is accounted for, and every
day's orders, turnover, visitors, deliveries and prices have to equal the truth.

Two of the seven parts are complete. The [roadmap](#roadmap) has all of them.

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
ran all the services.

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
    batch & changes & events & parcels & files --> lake[(Iceberg tables on S3)]
    lake --> checks{Checks}
    shop & kafka & carrier & inbox -- everything again --> checks
    simulator -- what really happened --> checks
```

- **Nothing lost, nothing doubled.** A load keeps no record of its progress. It asks the table how
  far it goes: the largest time or Kafka offset in the statistics Iceberg keeps for every file.
  Rows and position are one commit, so they cannot disagree. A test kills a load at twelve random
  moments, and the next one always finishes the work.
- **Two loads at once are safe.** PyIceberg answers a refused commit by trying again, which would
  add the same rows twice. These tables are created with that turned off, and a test makes two
  loads race: one wins, the other says so.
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

Needs Docker with Compose 2.24 or newer, [uv](https://docs.astral.sh/uv/) and about 4 GB of free
memory.

```sh
make install
make env          # .env with generated passwords
make up           # PostgreSQL, the object store, the catalog, Kafka, Debezium, the API
make demo         # a week of a small shop, loaded day by day and checked
make compare      # its offers loaded in three ways
```

The demo ends with the checks:

```
Check: source
  offers                12,011 rows at the source     12,011 in the lake  equal
  orders                 2,746 rows at the source      2,746 in the lake  equal
  ...
  clicks               299,088 rows at the source    299,088 in the lake  equal
  parcels                  919 rows at the source        919 in the lake  equal
  price_lists              106 files at the source        106 in the lake  equal
...
Check: truth
  108 of 108 numbers equal what really happened
```

Or a step at a time:

```sh
uv run mlh reset --yes
uv run mlh open --profile small
uv run mlh advance --days 2
uv run mlh load
uv run mlh check
uv run mlh status
```

The profiles are `tiny` (240 offers), `small` (12,000) and `full` (500,000 offers, 5,000 orders
and half a million clicks a day). The same profile, seed and start date give the same shop row for
row, the clicks and the sellers' files included.

## Tests

- `make check`: formatting, lint, import rules, strict types and the unit tests. Needs no
  services.
- `make integration`: every test, against the running services. Loads are killed and raced,
  transactions held open, tables emptied, the replication slot dropped, the topics deleted and
  files replaced while they are read.

A second bookkeeper in plain Python goes through everything the simulator sends, row by row, and
has to arrive at the same truth. Hypothesis sends the parsers whatever it can think of.

CI runs both, with the same Compose file, then the demo and the comparison.

## Roadmap

| Part                                                                              | Status  |
| --------------------------------------------------------------------------------- | ------- |
| 1. The marketplace: its database and a simulator that knows the truth             | 0.1.0   |
| 2. Ingestion: full, incremental and change data capture from the database         | 0.1.0   |
| Click events, a delivery company's API, the sellers' price files                  | 0.2.0   |
| 3. Storage: Iceberg on S3, partitioned by day                                     | 0.1.0   |
| Compaction, and partitioning chosen by measurement                                | planned |
| 4. History: any number as of any moment, "as we knew it then" against "as it was" | next    |
| 5. Warehouse: dbt models on Amazon Redshift, and the same models on Trino         | planned |
| 6. Operations: Airflow, backfills, freshness and completeness checks, alerts      | planned |
| 7. AWS with Terraform: S3, Glue and Redshift, created and destroyed by a command  | planned |

## Limits

- The shop and its data are invented. Volumes, prices and habits are plausible, not measured.
- It is a lab on one machine: one Kafka broker, one database, no replicas, no TLS between
  services.
- Every load adds files and nothing merges them yet.

## License

[MIT](LICENSE)

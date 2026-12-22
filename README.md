# marketplace-lakehouse

[![CI](https://github.com/lecorrr/marketplace-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/lecorrr/marketplace-lakehouse/actions/workflows/ci.yml)

Data platform for an online marketplace, where hundreds of sellers offer the same products at
prices that change several times a day. A simulator plays the shop in PostgreSQL. Its tables go to
Apache Iceberg on S3, each in the way that suits it: read in full, read by watermark, or captured
change by change from the database's log with Debezium and Kafka.

The simulator knows what really happened on every day, so the lake is not checked against itself:
every row is compared with the shop, and every day's orders, turnover and refunds with the truth.

This is the first release. The [roadmap](#roadmap) has the seven parts and where each one is.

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

| Load           | Tables                                             | Because                                         |
| -------------- | -------------------------------------------------- | ----------------------------------------------- |
| Full           | `sellers`, `categories`, `commission_rates`        | a few hundred rows                              |
| Incremental    | `products`, `customers`, `order_items`, `returns`  | large, rarely changed, never deleted            |
| Change capture | `offers`, `orders`, `shipments`                    | deleted, or pass through states between loads   |

## How it works

```mermaid
flowchart LR
    simulator[Simulator] -- a day's orders, prices, returns --> shop[(PostgreSQL: the shop)]
    simulator -- what really happened --> checks{Checks}
    shop -- 3 tables in full, 4 by watermark --> batch[Batch loads]
    shop -- the log of 3 tables --> debezium[Debezium] --> kafka[(Kafka)] --> changes[Change loads]
    batch --> lake[(Iceberg tables on S3)]
    changes --> lake
    shop -- every row --> checks
    lake --> checks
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
- **Personal data stays in the shop.** Names and phone numbers are not in the contracts, so the
  database refuses them to the lake's roles and leaves them out of the captured changes.
- **Contracts.** One TOML file per table names its columns, their types and its load. The grants,
  the publication, the queries and the Iceberg schemas all come from it. When the shop drops or
  changes a column the load stops; when it adds one, the check asks whether to share it.

[ARCHITECTURE.md](ARCHITECTURE.md) has the modules, the tables' layout and how to add a table,
[docs/decisions](docs/decisions) why it is built this way, and [docs/runbook.md](docs/runbook.md)
what to do when something fails.

## Quick start

Needs Docker with Compose 2.24 or newer, [uv](https://docs.astral.sh/uv/) and about 4 GB of free
memory.

```sh
make install
make env          # .env with generated passwords
make up           # PostgreSQL, the object store, the catalog, Kafka, Debezium
make demo         # a week of a small shop, loaded day by day and checked
make compare      # its offers loaded in three ways
```

The demo ends with the checks:

```
Check: source
  offers                12,011 in the shop     12,011 in the lake  equal
  orders                 2,746 in the shop      2,746 in the lake  equal
  ...
Check: truth
  38 of 38 numbers equal what really happened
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

The profiles are `tiny` (240 offers), `small` (12,000) and `full` (500,000 offers, 5,000 orders a
day). The same profile, seed and start date give the same shop row for row.

## Tests

- `make check`: formatting, lint, import rules, strict types and the unit tests. Needs no
  services.
- `make integration`: every test, against the running services. Loads are killed and raced,
  transactions held open, tables emptied, the replication slot dropped and the topics deleted.

CI runs both, with the same Compose file, then the demo and the comparison.

## Roadmap

| Part                                                                              | Status                 |
| --------------------------------------------------------------------------------- | ---------------------- |
| 1. The marketplace: its database and a simulator that knows the truth             | 0.1.0                  |
| 2. Ingestion: full, incremental and change data capture from the database         | 0.1.0                  |
|    Click events, a delivery company's API, the sellers' price files               | next                   |
| 3. Storage: Iceberg on S3, partitioned by day                                     | 0.1.0                  |
|    Compaction, and partitioning chosen by measurement                             | planned                |
| 4. History: any number as of any moment, "as we knew it then" against "as it was" | planned                |
| 5. Warehouse: dbt models on Amazon Redshift, and the same models on Trino         | planned                |
| 6. Operations: Airflow, backfills, freshness and completeness checks, alerts      | planned                |
| 7. AWS with Terraform: S3, Glue and Redshift, created and destroyed by a command  | planned                |

## Limits

- The shop and its data are invented. Volumes, prices and habits are plausible, not measured.
- It is a lab on one machine: one Kafka broker, one database, no replicas, no TLS between
  services.
- Every load adds files and nothing merges them yet.

## License

[MIT](LICENSE)

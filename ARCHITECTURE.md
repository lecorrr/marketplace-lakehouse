# Architecture

## Modules

Everything is in `src/marketplace_lakehouse`. A module may import only from the rows below it, and
the lint-imports step of `make check` enforces that.

| Module       | What it owns                                                                          |
| ------------ | ------------------------------------------------------------------------------------- |
| `cli`        | the `mlh` command: parses arguments, prints results                                   |
| `compare`    | one table loaded in three ways, in a shop and a warehouse of its own                  |
| `lab`        | wires the shop, change capture and the lake together from the settings                |
| `loads`      | what is loaded, from where to where, and in which order                               |
| `checks`     | the lake against the contracts, the shop and the truth                                |
| `shop`       | the marketplace: its schema and roles, and the simulator that plays it                |
| `sources`    | reading: PostgreSQL snapshots, Kafka topics, Debezium's messages, Kafka Connect       |
| `lake`       | Iceberg: the catalog and the warehouse, tables that know how far they are loaded      |
| `config`     | settings from the environment and `.env`                                              |
| `contracts`  | what the shop shares: one TOML file per table, and the types that follow from it      |
| `errors`     | the exceptions the CLI turns into a message                                           |

`loads`, `checks` and `shop` do not know each other. A load would work the same against a real
shop: only `lab` knows that this one is simulated.

## A table in the lake

Each table has its contract's columns, and columns that say where a row came from. Rows are only
added. Tables are partitioned by day, in Parquet files compressed with zstd.

Read in full or by watermark, partitioned by `_as_of`:

| Column       | Meaning                                                                  |
| ------------ | ------------------------------------------------------------------------ |
| `_mode`      | `full` or `incremental`                                                  |
| `_as_of`     | the load has every change made in the shop before this moment            |
| `_loaded_at` | when the load ran                                                        |

Under change capture, partitioned by `_committed_at`:

| Column          | Meaning                                                                      |
| --------------- | ---------------------------------------------------------------------------- |
| `_op`           | `r` was there when capture started, `c` inserted, `u` updated, `d` deleted   |
| `_lsn`          | the change's place in the shop's log                                         |
| `_committed_at` | when the shop committed it                                                   |
| `_offset`       | the message's place in the Kafka topic                                       |
| `_loaded_at`    | when the load ran                                                            |

`checks/state.py` works out the shop's present state from these rows: the newest copy of a full
table, the newest version per key of an incremental one, and for captured changes the newest per
key that is not a deletion.

## What a load promises

**Every row once.** A load opens the table, asks for the largest `_as_of` or `_offset`, reads what
comes after it and appends it in one commit.

- It dies before the commit: the table is as it was, and the next load reads the same again.
- It dies after the commit: the next load starts after the new rows.
- Another load commits in between: the catalog refuses the commit, because it names the snapshot
  it was based on. The load fails with a message and nothing is written.

The largest value comes from the bounds Iceberg keeps for every data file, so no file is opened.
There is no table of positions, no offset in Kafka's consumer groups and no file on a disk that
could say something else than the rows.

**No change missed by the watermark.** An incremental load reads `start <= updated_at < end`.
`end` is the earliest of two moments: the start of the oldest transaction still open, and a few
seconds ago, because a transaction takes its time shortly before other sessions can see it.
Nothing committed later can carry an earlier `updated_at`. A trigger in the shop moves
`updated_at` on every update and refuses to move it back.

**No change missed by capture.** Debezium confirms a place in the shop's log only after Kafka has
everything before it. A load writes a mark of its own to the log, waits until the replication slot
has confirmed it, and then reads the topics to their end. So a load that starts at noon has every
change committed before noon.

**One moment for all tables.** Full and incremental loads of one run read from one snapshot of the
database, however long they take.

## Change capture

- One topic per table with one partition, so the topic's order is the order of the commits. That
  is enough for one shop; a busier table would need the key's order only, and more partitions.
- The first start copies the tables, then the log is followed. If capture ever starts anew, it
  copies them again, and a row that has not been heard of since that copy counts as deleted.
- Debezium fills the columns of a deleted row that PostgreSQL did not log with zeros and the year
  1970. The lake keeps only the key of a deleted row.
- After a crash Debezium may send a change again. The copies have the same `_lsn` and count as
  one.
- The shop keeps at most 4 GB of its log for a capture that has stopped. After that the slot is
  lost and the tables have to be copied again: losing the lake's place is better than filling the
  shop's disk.

## Who may do what

| Role          | May                                                                                   |
| ------------- | ------------------------------------------------------------------------------------- |
| `shop_owner`  | owns the schema, runs the migrations                                                  |
| `shop_app`    | reads and writes rows; the simulator uses it                                          |
| `lake_reader` | reads the contracts' columns, in read-only transactions, for 30 minutes at most       |
| `lake_cdc`    | reads the same columns and follows the log                                            |

Passwords are generated by `make env`, never have defaults, and reach Debezium through its
environment instead of the connector's configuration. All ports are published on 127.0.0.1.

## Adding a table

1. Write a migration in `shop/migrations/versions`. The table needs a key and an `updated_at` that
   a trigger moves.
2. Add `contracts/shop/<table>.toml`: the columns, their types and the load. Columns that must
   stay in the shop go under `not_shared` with the reason.
3. Run `uv run mlh prepare` for the grants and the publication. For a table under change capture
   run `uv run mlh recapture` too, which adds it to the connector.
4. `uv run mlh load` creates the Iceberg table. `uv run mlh check` compares it with the shop.

A column added to a contract is added to the Iceberg table by the next load, empty in the rows
that were loaded before.

# Architecture

## Modules

The platform is in `src/marketplace_lakehouse`. A module may import only from the rows below it,
and the lint-imports step of `make check` enforces that.

| Module      | What it owns                                                                                                           |
| ----------- | ---------------------------------------------------------------------------------------------------------------------- |
| `cli`       | the `mlh` command: parses arguments, prints results                                                                    |
| `compare`   | one table loaded in three ways, in a shop and a warehouse of its own                                                   |
| `lab`       | wires the sources and the lake together from the settings                                                              |
| `loads`     | what is loaded, from where to where, and in which order                                                                |
| `checks`    | the lake against the contracts, the sources and the truth                                                              |
| `shop`      | the marketplace: its schema and roles, and the simulator that plays it and the world around it                         |
| `sources`   | reading: PostgreSQL, Kafka, Kafka Connect, the delivery company's API, the inbox; and turning what they give into rows |
| `lake`      | Iceberg: the catalog and the warehouse, tables that know how far they are loaded                                       |
| `config`    | settings from the environment and `.env`                                                                               |
| `contracts` | what each source shares: one TOML file per table, and the types and rules that follow from it                          |
| `errors`    | the exceptions the CLI turns into a message                                                                            |

`loads`, `checks` and `shop` do not know each other. A load would work the same against a real
shop: only `lab` knows that this one is simulated.

`services/carrier` is the delivery company's API, standing in for a partner's service. It has its
own package and image, and the platform and it share nothing but HTTP. Its records are in a schema
of the shop's database that the lake's roles cannot look into, because that makes a simulated day
one transaction.

## A table in the lake

Each table has its contract's columns, and columns that say where a row came from. Rows are only
added. Tables are partitioned by day, in Parquet files compressed with zstd.

Read in full or by watermark, partitioned by `_as_of`:

| Column       | Meaning                                                       |
| ------------ | ------------------------------------------------------------- |
| `_mode`      | `full` or `incremental`                                       |
| `_as_of`     | the load has every change made in the shop before this moment |
| `_loaded_at` | when the load ran                                             |

Under change capture, partitioned by `_committed_at`:

| Column          | Meaning                                                                    |
| --------------- | -------------------------------------------------------------------------- |
| `_op`           | `r` was there when capture started, `c` inserted, `u` updated, `d` deleted |
| `_lsn`          | the change's place in the shop's log                                       |
| `_committed_at` | when the shop committed it                                                 |
| `_offset`       | the message's place in the Kafka topic                                     |
| `_loaded_at`    | when the load ran                                                          |

Events from a Kafka topic, partitioned by `_arrived_at` and by `_partition`:

| Column        | Meaning                                                  |
| ------------- | -------------------------------------------------------- |
| `_partition`  | the partition of the topic                               |
| `_offset`     | the message's place in that partition                    |
| `_arrived_at` | when Kafka got it                                        |
| `_loaded_at`  | when the load ran                                        |
| `_rejected`   | why the row does not fit its contract; null when it does |

Files from the inbox, one row per line, partitioned by `_uploaded_at`:

| Column         | Meaning                                                   |
| -------------- | --------------------------------------------------------- |
| `_file`        | the file's name in the inbox                              |
| `_uploaded_at` | when it was put there                                     |
| `_etag`        | the store's checksum of its content                       |
| `_line`        | the line, or 0 when the file as a whole could not be read |
| `_loaded_at`   | when the load ran                                         |
| `_rejected`    | as above                                                  |

The parcels have the columns of a table read by watermark, and `_rejected`.

`checks/state.py` works out a source's present state from these rows: the newest copy of a full
table, the newest version per key of an incremental one, for captured changes the newest per key
that is not a deletion, each event once, and the last usable list of each seller for each day.
Rejected rows count for nothing there.

## What a load promises

**Every row once.** A load opens the table, asks how far it goes, reads what comes after that and
appends it in one commit. How far it goes is the largest `_as_of` or `_offset`, for events the
largest `_offset` of each partition, and for files the names, times and checksums that are there.

- It dies before the commit: the table is as it was, and the next load reads the same again.
- It dies after the commit: the next load starts after the new rows.
- Another load commits in between: the catalog refuses the commit, because it names the snapshot
  it was based on. The load fails with a message and nothing is written.

A largest value comes from the bounds Iceberg keeps for every data file, so no file is opened.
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

**No late update missed.** The delivery company can say today that a parcel was scanned yesterday,
and nobody can ask it what is still on its way. It promises an update within six hours, which is
`late_by_hours` in the contract. So a load asks again for the six hours before the end of the last
one, and leaves out the versions it has.

**One wrong row costs one row.** What comes from outside is read as text first. A value that does
not look like its type, one that is missing, or a rule of the contract that does not hold puts the
reason into `_rejected`. The row stays, with the values that fit. The shop's own tables are never
treated like that: its database enforces its types, so a surprise there means the contract is
wrong and the load stops.

**A source that is down stops only itself.** `mlh load` goes through all of them, names the ones
that failed and exits with 1. The next load starts where the last good one ended.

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

| Role          | May                                                                             |
| ------------- | ------------------------------------------------------------------------------- |
| `shop_owner`  | owns the schema, runs the migrations                                            |
| `shop_app`    | reads and writes rows; the simulator uses it                                    |
| `lake_reader` | reads the contracts' columns, in read-only transactions, for 30 minutes at most |
| `lake_cdc`    | reads the same columns and follows the log                                      |
| `carrier_api` | reads the delivery company's own records; the company's API uses it             |

The API wants a key. Passwords and keys are generated by `make env`, never have defaults, and
reach Debezium through its environment instead of the connector's configuration. All ports are
published on 127.0.0.1.

The clicks carry an address and a browser's name, the parcels the name and the phone number of
whoever gets them. The contracts list them under `not_shared` and they are never put into a row.
Of a message that is no JSON only the reason is kept, because nobody can say what is in it.

## The world around the shop

`shop/clicks.py`, `shop/parcels.py` and `shop/price_lists.py` play the visitors, the delivery
company and the sellers. They follow the shop: every order has the visit that led to it, every
parcel of the company called "Лелека" its way to the customer, and a price list has the prices the
offers have that evening. They have random numbers of their own, so the shop is the same row for
row without them, and `mlh compare` plays it that way.

Clicks and files are sent before the day is committed to the shop's database. A day that fails
half way is played again and sends them again, which the loads have to cope with anyway.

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

## Adding a source

1. Add its name to `Source` in `contracts/model.py` with the kinds of load it can have, and a
   folder with a contract. Say what a row must fulfil under `[rules]`, and how large a share may
   be rejected.
2. Write what reads it in `sources`, and use `from_records` or `to_contract` from
   `sources/outside.py` to turn text into rows.
3. Write the load in `loads`. It must find out from the table alone what is left to load.
4. Wire it into `Lab.load` and `Lab.compare_with_sources`.

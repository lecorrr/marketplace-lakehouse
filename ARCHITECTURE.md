# Architecture

## Modules

The platform is in `src/marketplace_lakehouse`. A module may import only from the rows below it,
and the lint-imports step of `make check` enforces that.

| Module      | What it owns                                                                                                           |
| ----------- | ---------------------------------------------------------------------------------------------------------------------- |
| `cli`       | the `mlh` command: parses arguments, runs what they ask for                                                            |
| `report`    | what the commands print                                                                                                |
| `compare`   | one table loaded in three ways, in a shop and a warehouse of its own                                                   |
| `lab`       | wires the sources and the lake together from the settings                                                              |
| `loads`     | what is loaded, from where to where, and in which order                                                                |
| `checks`    | the lake against the contracts, the sources, the truth, the clock and what is usual                                    |
| `shop`      | the marketplace: its schema and roles, and the simulator that plays it and the world around it                         |
| `history`   | every version of every row, made from what was loaded, and the shop as of any moment                                   |
| `marts`     | asks the warehouse for the daily numbers                                                                               |
| `sources`   | reading: PostgreSQL, Kafka, Kafka Connect, the delivery company's API, the inbox; and turning what they give into rows |
| `lake`      | Iceberg: the catalog, here or on AWS, tables that know how far they are loaded, their upkeep, and the engine for SQL   |
| `dbt`       | runs dbt with the platform's settings                                                                                  |
| `config`    | settings from the environment and `.env`                                                                               |
| `clock`     | what time it was in the shop when something happened here                                                              |
| `contracts` | what each source shares: one TOML file per table, and the types and rules that follow from it                          |
| `errors`    | the exceptions the CLI turns into a message                                                                            |

`loads`, `checks` and `shop` do not know each other. A load would work the same against a real
shop: only `lab` knows that this one is simulated. `loads` and `shop` do not know that there is a
history or a warehouse, and `history` knows no source: it reads what was loaded and nothing else.
Whether the lake is here or on AWS only `lab` knows.

`warehouse` is the dbt project, with an environment of its own. What a number means is written
there and nowhere in the Python code.

`orchestration` has the DAGs for Airflow, with an environment and an image of their own. They
start `mlh` commands and import nothing from the platform.

`infrastructure` has the lake on AWS as Terraform code, see [below](#the-lake-on-aws).

`services/carrier` is the delivery company's API, standing in for a partner's service. It has its
own package and image, and the platform and it share nothing but HTTP. Its records are in a schema
of the shop's database that the lake's roles cannot look into, because that makes a simulated day
one transaction.

The lake has three layers. `bronze` has every row that arrived. `history` has every version of
every row, cleaned and in one form, which others call silver. `prep` and `marts` are the
warehouse, or gold. Bronze and history are partitioned by day, and all of it is Parquet files
compressed with zstd.

## Bronze: every row that arrived

Each table has its contract's columns, and columns that say where a row came from. Rows are only
added. `_loaded_at` is the same for all rows of a commit and later than in any commit before it.

Read in full or by watermark, partitioned by `_as_of`:

| Column       | Meaning                                                       |
| ------------ | ------------------------------------------------------------- |
| `_mode`      | `full` or `incremental`                                       |
| `_as_of`     | the load has every change made in the shop before this moment |
| `_loaded_at` | when the load committed it                                    |

Under change capture, partitioned by `_committed_at`:

| Column          | Meaning                                                                                                 |
| --------------- | ------------------------------------------------------------------------------------------------------- |
| `_op`           | `r` was there when capture started, `c` inserted, `u` updated, `d` deleted, `t` the whole table emptied |
| `_lsn`          | the change's place in the shop's log                                                                    |
| `_committed_at` | when the shop committed it                                                                              |
| `_offset`       | the message's place in the Kafka topic                                                                  |
| `_loaded_at`    | as above                                                                                                |

Events from a Kafka topic, partitioned by `_arrived_at` and by `_partition`:

| Column        | Meaning                                                  |
| ------------- | -------------------------------------------------------- |
| `_partition`  | the partition of the topic                               |
| `_offset`     | the message's place in that partition                    |
| `_arrived_at` | when Kafka got it                                        |
| `_loaded_at`  | as above                                                 |
| `_rejected`   | why the row does not fit its contract; null when it does |

Files from the inbox, one row per line, partitioned by `_uploaded_at`:

| Column         | Meaning                                                   |
| -------------- | --------------------------------------------------------- |
| `_file`        | the file's name in the inbox                              |
| `_uploaded_at` | when it was put there                                     |
| `_etag`        | the store's checksum of its content                       |
| `_line`        | the line, or 0 when the file as a whole could not be read |
| `_loaded_at`   | as above                                                  |
| `_rejected`    | as above                                                  |

The parcels have the columns of a table read by watermark, and `_rejected`.

## History: every version

The same tables again, without the rejected rows. What describes something that changes has a row
for each version of it, partitioned by the day of `_valid_to`:

| Column            | Meaning                                                             |
| ----------------- | ------------------------------------------------------------------- |
| `_valid_from`     | the row was like this in the shop from here on                      |
| `_valid_to`       | until just before here; null while it still is                      |
| `_known_from`     | the lake has known the version since here                           |
| `_end_known_from` | and since here that it has ended; until then it was the present one |

So the rows of a table at the moment `V`, as they were known at the moment `K`, are those with

```sql
_valid_from <= V AND _known_from <= K
AND (_valid_to IS NULL OR _valid_to > V OR _end_known_from > K)
```

An event happens and does not change. `history.clicks` has each once, however often it was
delivered, with `_known_from`, partitioned by the day it happened. `history.price_lists` has the
lines of every list with the file they are from, and `_known_from` and `_known_to`: a seller's
list counts until another one for the same day takes its place.

**From rows to versions.** What a load brought is first put into one form, whatever kind of load
it was: a sequence of entries that say how a row was from a moment on, or that it was gone. An
update begins at the row's `updated_at`, a deletion at its commit. A complete copy of a table says
of every row it does not have that it was gone by then; so do a full load, the copy at the start
of a capture and an emptied table, but not an incremental load. Entries that change nothing are
dropped, and each version ends where the next entry begins. Nothing can begin before what was
there before it, so if a time runs backwards, the later version begins where the earlier one did.

**How far a build has come** is noted in its own commit: the last bronze commit it has seen, and
for a captured table the last place in the shop's log. A build takes all bronze commits since
then, also those of tables that were set aside, and commits what they change in one step. If two
builds run at once, the catalog refuses the second. A load that needs several commits notes on all
but the last that more is to come, and the history is not built from half a load.

## Warehouse: what the numbers are

`mlh dbt build` makes it from the history. Analysts and reports use `marts`:

| Table                                          | One row for                                                                      |
| ---------------------------------------------- | -------------------------------------------------------------------------------- |
| `daily_numbers`                                | every day, with its 20 numbers as they are known now                             |
| `daily_numbers_as_known`                       | every day on every morning since: what a report would have said then             |
| `sales_ledger`                                 | every time an item's money changed                                               |
| `seller_statements`                            | every seller and day: what is paid that evening, and why                         |
| `fct_sales`                                    | every item sold, as it is known now                                              |
| `fct_deliveries`                               | every parcel                                                                     |
| `fct_sessions`                                 | every visit; half an hour without an event ends it, and so does midnight         |
| `dim_offers`                                   | every offer in every state it has been in, a slowly changing dimension of type 2 |
| `dim_products`, `dim_sellers`, `dim_customers` | every product, seller and customer, as they are now                              |
| `dim_dates`                                    | every day of the calendar                                                        |

`prep` has what these are made from:

```mermaid
flowchart LR
    history[(history)] --> rates[commission_rates_by_day] & states[sales_states] & steps[orders, offers, parcels, price lists and clicks by day] & sessions[fct_sessions] & dims[dim_*]
    rates --> states --> ledger[sales_ledger] --> statements[seller_statements]
    states --> sales[fct_sales]
    ledger --> salesday[sales_by_day]
    salesday & steps --> mornings --> numbers[daily_numbers, daily_numbers_as_known]
```

**A number is a sum of steps.** The lake took each version of a row for the present one from
`_known_from` until `_end_known_from`. That makes two steps, +1 at the first moment and -1 at the
second, for each measure that the version adds to: an order, its turnover, its cost. The steps of
a day up to some moment add up to what was known of that day at that moment. What there is at the
end of a day, such as the offers, also adds up over the days before it. The macro `steps` writes
this for most models. Offers, clicks and commission rates have a rule of their own, which their
files explain.

**A run adds what has become known since the last one.** What was known at some moment never
changes, so the tables of steps, the ledger and the mornings only grow. A run asks its own table
for the last moment in it, takes that moment again as a whole, because another source may have
been loaded in it, and adds everything after it. If it dies between deleting and adding, the next
one starts a little earlier. `fct_sessions` is made anew for the days that something new is known
about. `sales_states` and the tables that say how things are now are made anew every time.

That rests on one thing: nothing may become known afterwards at a moment that has been taken
already. A load that reaches the history only after a later load of another table would be such a
thing, so `mlh dbt` refuses to build before `mlh build` has taken it in.

**Nothing is made from what does not add up.** dbt tests a table before it makes the next ones
from it. The ledger has to add up to the sales as they are known now, or there are no statements.
The tables by day have to add up to the history, or there are no daily numbers.

**Money is in whole kopecks.** The commission is rounded for each item, because it is charged for
each item. So all statements together add up to the commission of all days, to the kopeck.

A day is a day in Kyiv, and everything is stored in UTC. Only the macros in `macros/time.sql` know
how to get from one to the other, and there every engine gets SQL of its own. On Trino a moment
has a zone. On Redshift it is a `TIMESTAMP` in UTC, which is how Redshift shows the times of an
Iceberg table; whatever is made there is kept in the same way. Athena finds moments with a zone in
the history and can write only such without one, so a model says `stored(...)` where a moment goes
into a table.

**Trino** has a catalog for every warehouse, with the same name. `mlh prepare` and `mlh dbt`
create it when it is not there, because Trino keeps its catalogs in its container.

## The lake on AWS

`--aws` changes two things and nothing else, and both are in `lake/place.py` as protocols:

| What                             | Here (`lake/here.py`)              | On AWS (`lake/aws.py`)                                      |
| -------------------------------- | ---------------------------------- | ----------------------------------------------------------- |
| The catalog, as PyIceberg's      | Lakekeeper, over its REST protocol | Glue, with the files in S3                                  |
| The engine for dbt and questions | Trino, which has a catalog of it   | Athena, on Glue; or Redshift Serverless, by external schema |
| Who keeps `prep` and `marts`     | the lake, as Iceberg tables        | with Athena the lake too; Redshift in its own storage       |
| Who makes the place              | `mlh prepare`                      | Terraform; `mlh` only makes what is in it                   |

Loads, builds and checks get the catalog and the engine from `lab` and cannot tell them apart. How
far each table is loaded is in the table, so both lakes can be filled from one shop, each at its
own pace.

`GlueLake` is PyIceberg's own catalog for Glue with four differences: every table is opened with
the keys of the moment, because a role's keys end after an hour; a commit is sent once
([decision 19](docs/decisions/0019-a-commit-to-glue-is-sent-once.md)); a table gets a folder that
no other table ever had, and is deleted with it; and it makes no database, because those are
Terraform's.

The settings are in `.env.aws`, which `make aws-up` writes from what Terraform has made. They say
which of the two engines there is. There is no secret in them. [docs/aws.md](docs/aws.md) has the
steps, the prices and who may do what, and three decisions have the reasons: why the platform has
[a role of its own](docs/decisions/0020-the-platform-has-a-role-of-its-own.md), how
[Redshift](docs/decisions/0021-redshift-is-there-only-while-it-is-needed.md) is kept cheap, and
why [Athena](docs/decisions/0022-athena-unless-redshift-is-asked-for.md) comes first.

## Nights: what Airflow does

```mermaid
flowchart LR
    play[play_the_day] --> l1[load_shop] --> b1[build_shop] --> warehouse[warehouse: dbt build]
    play --> l2[load_storefront] --> b2[build_storefront] --> warehouse
    play --> l3[load_carrier] --> b3[build_carrier] --> warehouse
    play --> l4[load_sellers] --> b4[build_sellers] --> warehouse
    warehouse --> checks[check_contracts, _rejected, _freshness, _volumes, _truth]
    warehouse --> sundays[on Sundays: check_source, check_history, upkeep]
    checks & sundays --> watcher[nothing_has_failed]
```

`marketplace` has a run at every midnight in Kyiv since the end of the shop's first day, and never
two at once. `play_the_day` stands in for the shop, which in real life lives by itself. Every
other task takes in whatever is new, so a run means "now" and not "that day"
([decision 15](docs/decisions/0015-no-run-is-told-what-to-load.md)).

- `warehouse` begins when all sources are done and at least one of them has worked. Everything
  else waits for all that comes before it.
- `nothing_has_failed` follows every task and fails the run if any of them has. When a run has
  failed, one message says what, why and what to do first. The first steps are in
  `first_steps.py`, and Airflow shows them with each task.
- A command tries again after 1, 2 and 4 minutes. A check does not, because it would say the same.
- The pool `lake` has four slots, and a task takes one of them. dbt, the upkeep and the rebuild
  take all four: two runs of dbt at once could write the same rows twice.
- `rebuild` is started by hand, with the names of some tables or none for all. It makes their
  history and then the whole warehouse again.

`make airflow` starts Airflow's API server, scheduler and DAG processor with a database of their
own. The tasks run in the scheduler's container, which has the image with the three environments,
the DAGs and the platform. The first start opens a small shop if there is none.

## Upkeep

`mlh upkeep` goes through every table of every layer: Trino merges the small files of a partition,
forgets snapshots older than seven days and deletes files that nothing refers to and that are
older than a day. In between, the notes that tell how far a build has come are said again in a
commit of their own. A bronze table whose last load has not come to its end is left alone.
[Decision 18](docs/decisions/0018-merging-files-loses-nothing.md) says why nothing depends on how
the rows are spread over files.

## Two clocks

The simulator plays a day in a few seconds and dates its rows with the day it plays. A commit, a
load and an event's arrival have the real time. "On the evening of the 26th we did not know yet"
needs both on one scale, so the simulator writes down when it moved its clock
(`simulation.clock`), and `clock.py` translates. That happens in one place, when a build reads
bronze: bronze has the times as they were, the history has the shop's. With `--live` nothing is
translated.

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
  copies them again, and a row that is not in the copy is gone.
- Debezium fills the columns of a deleted row that PostgreSQL did not log with zeros and the year
  1970. The lake keeps only the key of a deleted row.
- After a crash Debezium may send a change again. The copies have the same `_lsn` and count as
  one.
- A `TRUNCATE` is one entry in the log. It is loaded as one row, and ends the last version of
  every row of the table.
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
published on 127.0.0.1, Airflow's too, and for that reason it asks nobody to sign in.

Airflow's container has all of `.env`, because it also prepares the simulated shop and plays it.
For a real shop it would have the passwords of `lake_reader` and `lake_cdc`, the store's keys and
the API's, and nothing that can write to the shop.

On AWS there are other roles, which [docs/aws.md](docs/aws.md#who-may-do-what-there) describes.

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
4. `uv run mlh load` and `uv run mlh build` create the Iceberg tables. `uv run mlh check` compares
   them with the shop.

A column added to a contract is added to the Iceberg tables by the next load and the next build,
empty in the rows and versions from before.

## Adding a number

1. Write its steps in one of the models by day in `warehouse/models/prep`, or in a new one, and
   say in `the_steps_add_up_to_what_is_known_now.sql` what they have to add up to.
2. Name it in `numbers_by_table` in `macros/numbers.sql`. Both tables of daily numbers have it
   then. Describe it in `marts.yml`.
3. Let the simulator say what is right: a field of `Truth` in `shop/day.py`, and the second
   bookkeeper in `tests/support`.
4. `uv run mlh dbt build --full-refresh`, since a number of the past is new as well, and
   `uv run mlh check truth`.

## Adding a source

1. Add its name to `Source` in `contracts/model.py` with the kinds of load it can have, and a
   folder with a contract. Say what a row must fulfil under `[rules]`, and how large a share may
   be rejected.
2. Write what reads it in `sources`, and use `from_records` or `to_contract` from
   `sources/outside.py` to turn text into rows.
3. Write the load in `loads`. It must find out from the table alone what is left to load.
4. Wire it into `Lab.load` and `Lab.compare_with_sources`. The history needs nothing, unless it is
   a new kind of load.
5. Add its name to `SOURCES` in `orchestration/dags/marketplace.py`. If something comes from it
   all the time, say in the contract how old the newest row may be (`fresh_within_hours`).

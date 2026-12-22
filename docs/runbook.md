# Runbook

Every command exits with 1 when something is wrong, and says what. `uv run mlh status` shows how
far each table is loaded, what the connector is doing and how much of its log the shop keeps for
it. `docker compose logs connect` has Debezium's own words, `docker compose logs carrier` those of
the delivery company's API.

A load that could not read one source has loaded the others. `uv run mlh load carrier` tries a
single one again; the names are `shop`, `storefront`, `carrier` and `sellers`.

## `the shop no longer has the changes after the last capture`

Or `change capture failed: ... no longer available`. The replication slot is lost or was dropped.
The shop keeps 4 GB of its log for a capture that has stopped (`max_slot_wal_keep_size`), so
capture was down for long, or the shop was very busy.

```sh
uv run mlh recapture
uv run mlh load
uv run mlh check
```

The tables are copied again. The lake keeps what it had, and rows deleted in the meantime count as
deleted. What a row looked like in between is gone.

## `nothing is being captured: the connector is STOPPED` (or `PAUSED`, `MISSING`)

Somebody stopped it, or Kafka Connect has lost its topics. A connector that was only stopped goes
on from where it was:

```sh
curl -X PUT http://127.0.0.1:58083/connectors/shop/resume
```

If it is `MISSING`, use `mlh recapture` as above.

## `changes up to ... are not in Kafka after 300 s`

Debezium is running and gets nowhere. It takes most errors for passing ones and tries again
without end, a missing permission too. Its log has the reason:

```sh
docker compose logs connect | grep -E "ERROR|Caused by" | tail
```

The first copy of a very large table can also take longer than that. Then the next load waits for
the rest.

## `the shop emptied the table`

A `TRUNCATE` is one entry in the log that does not say which rows went. Loading on would leave
them all in the lake, so the load stops at that entry.

```sh
uv run mlh recapture --anew offers
uv run mlh load
```

The table begins again with an empty topic. What the lake had stays under the name the command
prints, for example `bronze.offers_until_20261222_131500`, and is still a normal Iceberg table.

## `the topic was created again` and `the changes in between are gone`

The lake is further than the topic, or the topic starts after the place the lake has reached:
someone deleted it, or no load ran for the seven days Kafka keeps changes. Nothing can fill the
gap from Kafka, so the tables begin again as above:

```sh
uv run mlh recapture --anew offers orders shipments
uv run mlh load
```

The clicks have no copy to begin from. What the lake has of them is kept under another name, and
the table begins again with what the new topic has:

```sh
uv run mlh set-aside clicks
uv run mlh load storefront
```

## `events ... of partition ... are gone, Kafka kept them for too short`

A warning: the load went on. No load ran for longer than Kafka keeps the clicks, which is seven
days. They cannot be brought back. The offsets in the message say how many there were.

## `the carrier's API ... still fails after 6 attempts`

The parcels wait. A load after the API is back asks for everything since the last good one, so
nothing has to be repeated by hand. `refused GET /v1/parcels: 401` is different: the key is wrong.
Compose gives the API the key from `.env` when it starts, so after a change run `make up`.

## `TOO MANY` in `mlh check rejected`

A larger share of the rows than the contract allows does not fit it. The rows are in the lake with
the reason, and nobody's numbers have them. The most frequent reasons are below the line. This
shows where the newest ones came from, down to the line of a seller's file:

```sh
uv run mlh rejected price_lists --limit 50
```

If the source is wrong, tell whoever sends it. A seller sends the file again, and the next load
takes it. If the contract is wrong, correct it, and begin the table again with everything the
source still has:

```sh
uv run mlh set-aside price_lists
uv run mlh load sellers
```

For the clicks that is what Kafka has of the last seven days. The older ones stay in the table
that was set aside.

## `another load committed first, nothing was written`

Two loads ran at the same time and this one lost. Nothing is wrong with the data. Run it again,
and find out what started the second one.

## `BROKEN` or `UNDECIDED` in `mlh check contracts`

`BROKEN`: the shop dropped, renamed or changed a column the contract names. Loads of tables read
in full or by watermark stop before reading anything. Agree on the change with the shop's owners,
then change the contract. A column that changed its type also needs a decision about the rows
already in the lake: the load refuses to mix types.

`UNDECIDED`: the shop has a new column. Loads go on without it. Add it to the contract's `columns`
to load it, or to `not_shared` with the reason to leave it. Then run `uv run mlh prepare`.

A table under change capture needs one step more, because the changes Kafka holds were captured
without the new column: `uv run mlh recapture --anew <table>`.

## The shop's disk is filling up

A stopped capture makes the shop keep its log, up to 4 GB. `uv run mlh status` says how much it
is.

Start capture again. If the lake can do without it for longer, drop the slot
(`SELECT pg_drop_replication_slot('shop_lake')`) and run `uv run mlh recapture` when it is needed.

## Starting from nothing

`uv run mlh reset --yes` empties the shop, its topics, the sellers' files and the lake.
`make clean` also deletes the services' data; after it, run `make up`.

`the shop was opened by simulator 1 and this is 2`: a newer version plays the same days in another
way, so the shop has to start over with the command above.

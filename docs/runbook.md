# Runbook

Every command exits with 1 when something is wrong, and says what. `uv run mlh status` shows how
far each table is loaded, what the connector is doing and how much of its log the shop keeps for
it. `docker compose logs connect` has Debezium's own words, `docker compose logs carrier` those of
the delivery company's API.

A load that could not read one source has loaded the others. `uv run mlh load carrier` tries a
single one again; the names are `shop`, `storefront`, `carrier` and `sellers`.

## A message says that `marketplace has failed`

It names the tasks that have failed, what each of them said, and what to do first. The address at
the end opens the night in Airflow, where every red square has the whole log.

When the cause is gone, clear the failed tasks there together with what comes after them, and the
night goes on. No command does its work twice, so that is safe at any time. It is also safe to do
nothing: the next night takes in what this one could not, and only the red square stays. Without
Airflow the same commands do the same work:

```sh
uv run mlh load
uv run mlh build
uv run mlh dbt build
uv run mlh check
```

Switch the DAG off while you work by hand. Two runs of dbt at once could write the same rows
twice, and only inside Airflow does one wait for the other.

## Nothing was loaded and no message has come

Then Airflow itself is down, or the DAG is switched off. The first command shows what is running,
the second one what Airflow says about its parts:

```sh
docker compose --profile airflow ps
curl http://127.0.0.1:58088/api/v2/monitor/health
```

Whoever is down cannot say so. On a server something outside of it should ask that address every
few minutes.

If the messages do not arrive, `MLH_ALERT_URL` in `.env` is missing or wrong. For Telegram it is
`tgram://<bot token>/<chat id>`: @BotFather makes a bot and gives its token, and after a first
message to the bot `https://api.telegram.org/bot<bot token>/getUpdates` shows the chat's id. Every
other address that Apprise knows will do as well. After a change run `make airflow`. This sends a
message without waiting for a failure:

```sh
docker compose exec airflow-scheduler sh -c 'apprise --title Test --body "It works" "$MLH_ALERT_URL"'
```

## `LATE` in `mlh check freshness`

The newest row of a table is older than its contract allows, and no load has failed: the source
has nothing newer. Ask whoever runs it. For the clicks that may be the site itself, for the price
lists the sellers' uploads, and `daily_numbers` is late when dbt has not run. If the source is
right and quieter than expected, `fresh_within_hours` in the contract is wrong.

## `TOO FEW` in `mlh check volumes`

The last day has less than half of what is usual. `uv run mlh check source` compares the lake with
the sources, row by row. If both have the same, the day was like that, and those who read the
reports should know why. If the lake has less, the check names the table, and `left over` below
says how to load each kind again.

## `the shop no longer has the changes after the last capture`

Or `change capture failed: ... no longer available`. The replication slot is lost or was dropped.
The shop keeps 4 GB of its log for a capture that has stopped (`max_slot_wal_keep_size`), so
capture was down for long, or the shop was very busy.

```sh
uv run mlh recapture
uv run mlh load
uv run mlh build
uv run mlh check
```

The tables are copied again. The lake keeps what it had, and rows deleted in the meantime have
their end at the time of the copy. What a row looked like in between is gone.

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

## `the topic was created again` and `the changes in between are gone`

The lake is further than the topic, or the topic starts after the place the lake has reached:
someone deleted it, or no load ran for the seven days Kafka keeps changes. Nothing can fill the
gap from Kafka, so the tables begin again:

```sh
uv run mlh recapture --anew offers orders shipments
uv run mlh load
uv run mlh build
```

They begin with empty topics and a new copy. What the lake had stays under the name the command
prints, for example `bronze.offers_until_20261222_131500`. It is still a normal Iceberg table, and
the history goes on across both.

The clicks have no copy to begin from. What the lake has of them is kept under another name, and
the table begins again with what the new topic has:

```sh
uv run mlh set-aside clicks
uv run mlh load storefront
uv run mlh build storefront
```

## `events ... of partition ... are gone, Kafka kept them for too short`

A warning: the load went on. No load ran for longer than Kafka keeps the clicks, which is seven
days. They cannot be brought back. The offsets in the message say how many there were.

## `the carrier's API ... still fails after 6 attempts`

The parcels wait. A load after the API is back asks for everything since the last good one, so
nothing has to be repeated by hand. `refused GET /v1/parcels: 401` is different: the key is wrong.
Compose gives the API the key from `.env` when it starts, so after a change run `make up`.

## `BEHIND` in `mlh check history`

Something was loaded that is not in the history yet. `uv run mlh build` takes it in. It does not
matter how much there is or how late it runs: since when something was known goes by its load.

`the last load is still running or was interrupted`: a build does not start from half a load. Wait
for it, or finish it with `uv run mlh load`, and build again.

## `has rows and no note of how far it was built`

Something other than `mlh upkeep` has merged or expired the table's snapshots, and the note went
with them. The build does not guess. It makes the table again from everything that was loaded:

```sh
uv run mlh build --anew offers
```

## A rule has changed, or a number is new

The rows that were loaded stay as they are, and the history and the warehouse are made from them
again, with every morning since the first. In Airflow that is the DAG `rebuild`, which waits until
it has the lake for itself. By hand:

```sh
uv run mlh build --anew                   # or only some: --anew offers orders
uv run mlh dbt build --full-refresh
uv run mlh check truth
```

## The lake grows, or queries take longer every week

Every load adds files and snapshots. On Sundays Airflow merges and expires them. This does it now,
and prints what there was before and after:

```sh
uv run mlh upkeep
```

It keeps the snapshots of the last seven days, so the files they need go a week later. A table
that is missing in the list has a load that was interrupted; finish it with `uv run mlh load`.

## `the warehouse is behind the lake`

The history has more than the warehouse. This takes in what is new and tests it:

```sh
uv run mlh dbt build
```

## `the history lacks a load of ..., and has later ones of other tables`

`mlh dbt build` does not begin, because it would write down the numbers of a moment without
everything that was known then. A build of the history has failed for some tables and worked for
others. `uv run mlh build` says why, or takes in what is missing. Then run dbt again.

## A test fails in `mlh dbt build`

dbt names the test, and skips what would have been made from the tables that failed it. What was
there before stays. This shows the rows that a test has found:

```sh
uv run mlh dbt show --select the_ledger_adds_up_to_the_sales
```

If it is that one or `the_steps_add_up_to_what_is_known_now`, a table that only grows has missed
something, or somebody has changed it. Everything it needs is still in the history, so make the
warehouse again. It gives the same numbers for every morning:

```sh
uv run mlh dbt build --full-refresh
```

`no_product_changes_its_category` means that the shop does something the models do not expect, and
says what to change in them. `one_row_per` and `unique` have found two rows where there should be
one. If they still do after a full refresh, look for them in the history with
`uv run mlh check history`.

## `Trino does not answer`

`docker compose ps trino` says whether it runs, `docker compose logs trino` why not. It starts in
20 to 40 seconds and needs up to 3 GB of memory; if it was killed, the machine had less. Its own
page at <http://127.0.0.1:58080> shows every query and how long it took. Any name will do as the
user.

## `left over` or `BROKEN` after a build

`mlh check source` compares every row with its source. While the shop is busy, rows that changed
since the load differ; load, build and check again. If the same rows still differ:

- `left over` in a table that is read by watermark: the shop has deleted rows, which such a load
  never hears of. The table needs another load (see
  [decision 2](decisions/0002-one-load-per-table.md)). Until then `uv run mlh set-aside products`
  and a new load bring a full copy, and the rows that are not in it get their end.
- `left over` in a captured table: it was emptied while nothing was being captured, so the new
  copy was empty too and nobody told the lake. `TRUNCATE` it once more, now that it is captured.
- Anything else, and `BROKEN` in `mlh check history`, is a mistake in the history. Make it again
  from what was loaded, and if that does not help, look at the row's life:

```sh
uv run mlh build --anew offers
uv run mlh versions offers 3182
```

## A number is not what it was in last week's report

That is as it should be: orders are cancelled and rates corrected after a report. This shows on
which morning the number changed, and to what:

```sh
uv run mlh numbers 2026-09-26
uv run mlh versions orders 1537
uv run mlh versions commission_rates 10
```

`known since` in the versions says when the lake heard of it. If a number was wrong on the very
morning, and what it lacked had long happened, look for a load that ran late or failed.

For money the ledger has every change with its reason. This is what became known about the 26th
after its own evening:

```sh
uv run mlh dbt show --limit 100 --inline "
  select {{ day_until('known_at') }} as known_on, reason, seller_id, item_id, turnover_kept, commission
  from {{ ref('sales_ledger') }} where day = date '2026-09-26' and reason <> 'sold' order by 1, 2"
```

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
uv run mlh build sellers
```

For the clicks that is what Kafka has of the last seven days. The older ones stay in the table
that was set aside, and in the history. Rows that were rejected before are known since now.

## `another load committed first, nothing was written`

Two loads or two builds ran at the same time and this one lost. Nothing is wrong with the data.
Run it again, and find out what started the second one.

## `BROKEN` or `UNDECIDED` in `mlh check contracts`

`BROKEN`: the shop dropped, renamed or changed a column the contract names. Loads of tables read
in full or by watermark stop before reading anything. Agree on the change with the shop's owners,
then change the contract. A column that changed its type also needs a decision about the rows
already in the lake, because the load refuses to mix types. If the new type can hold the old
values, begin the table again (`mlh recapture --anew` for a captured one, `mlh set-aside` for any
other), load it, and make its history again with `uv run mlh build --anew <table>`.

`UNDECIDED`: the shop has a new column. Loads go on without it. Add it to the contract's `columns`
to load it, or to `not_shared` with the reason to leave it. Then run `uv run mlh prepare`.

A table under change capture needs one step more, because the changes Kafka holds were captured
without the new column: `uv run mlh recapture --anew <table>`.

## The shop's disk is filling up

A stopped capture makes the shop keep its log, up to 4 GB. `uv run mlh status` says how much it
is.

Start capture again. If the lake can do without it for longer, drop the slot
(`SELECT pg_drop_replication_slot('shop_lake')`) and run `uv run mlh recapture` when it is needed.

## `cannot take on the role ...`

With `--aws` the platform works with a role of its own, and AWS has refused it. `make aws-check`
says who is signed in:

- Nobody, or the keys have expired after twelve hours: `aws login`.
- `...:root`: root may not take on a role. Sign in as a user, see
  [docs/aws.md](aws.md#before-the-first-time).
- Somebody of another account than the one in `.env.aws`: `aws sts get-caller-identity` shows the
  account's number.

## `The lake is there, and its engine cannot be asked: ...`

`make aws-up` has made everything, and for two minutes the platform's role could not get an
answer. What AWS has said is at the end of the line. If it is about rights that are missing, run
`uv run python scripts/aws_account.py ready` after some minutes: new rights take a while to
arrive. If it stays like this, the role lacks a right that only the real AWS asks for. The
policies are in `infrastructure`, as `platform.json.tftpl`.

## `Athena: ... Bytes scanned limit was exceeded`

A query is stopped when it has read a gigabyte. The demo's largest reads 25 MB, so look at the
query first. For a larger shop raise `bytes_scanned_cutoff_per_query` in
`infrastructure/athena/warehouse.tf` and run `make aws-up`. A gigabyte costs half a cent.

## `Redshift does not answer at ...`

It lets in one address, the one this machine had at `make aws-up`. After a change of the line, or
with a VPN on or off, `make aws-up` again lets in the new one, and changes nothing else.

If the address is the same, look for the workgroup in the console: Redshift, Serverless dashboard.
When a limit is reached, it says so there.

## Redshift has reached its limit

It answers nobody until the next day (8 RPU-hours) or the next month (20), not even when it is
asked what has taken so much. The console shows that, under Redshift, Serverless dashboard. The
demo needs about one RPU-hour.

If it was real work, raise the limit in `infrastructure/redshift/variables.tf` and run
`make aws-up`. An RPU-hour is $0.374. After that `uv run mlh --aws status` says what the last
seven days have cost.

## `Still on the account: ...` after `make aws-down`

Something was not deleted, and it may cost money. Run `make aws-down` again. If Terraform says
that there is nothing to delete, it has lost its list, `infrastructure/terraform.tfstate`. Then
delete the things by their names in the console: first the workgroup, then a namespace of
Redshift, and a network last. `uv run python scripts/aws_account.py left` looks again.

## Starting from nothing

`uv run mlh reset --yes` empties the shop, its topics, the sellers' files and the lake.
`make clean` also deletes the services' data; after it, run `make up`.

`the shop was opened by simulator 2 and this is 3`: a newer version plays the same days in another
way, so the shop has to start over with the command above.

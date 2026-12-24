# The lake on AWS

With `--aws` the same commands work on another lake: its files are in S3, Glue is the catalog, and
Amazon Athena or Amazon Redshift does what Trino does here. The shop and the world around it stay
on this machine.

```mermaid
flowchart LR
    subgraph here [This machine]
        sources[(The shop, Kafka, the API, the inbox)] --> mlh[mlh --aws]
    end
    subgraph aws [AWS, in Stockholm]
        s3[(S3: the tables' files)]
        glue[Glue: which files a table has]
        athena[Athena: runs the SQL, and keeps prep and marts in the lake]
        redshift[(or Redshift Serverless: keeps prep and marts itself)]
    end
    mlh -- with a role that may touch the lake --> s3 & glue
    mlh -- dbt and questions --> athena
    mlh -. dbt and questions, from one address .-> redshift
    athena -- with the same role --> s3 & glue
    redshift -. with a role that may read the history .-> s3 & glue
```

[infrastructure](../infrastructure) has all of it as Terraform code. One command makes it, another
one deletes it.

|                         | Athena                            | Redshift                            |
| ----------------------- | --------------------------------- | ----------------------------------- |
| Made by                 | `make aws-up`                     | `make aws-up ENGINE=redshift`       |
| The account's plan      | Free or Paid                      | Paid only                           |
| What it costs           | what each query reads             | every second in which it computes   |
| Where dbt's tables are  | in the lake, as Iceberg tables    | in its own storage                  |
| Who can reach it        | whoever has the platform's role   | the same, and only from one address |
| When it stops by itself | a query, after reading a gigabyte | all of it, at 8 RPU-hours a day     |

`make aws-up` with the other engine turns one into the other. The lake stays, and
`uv run mlh --aws dbt build` makes the warehouse there from its history.

**It has met only imitations of AWS so far.** What they are is [below](#how-it-is-tested), and so
is what only AWS itself can show.

## What it costs

In Stockholm, by the prices of December 2026. The demo is a week of the small shop, and its
requests and queries were counted on the imitation.

|                              | Price                                            | The demo, in cents |
| ---------------------------- | ------------------------------------------------ | -----------------: |
| S3                           | $0.005 for 1,000 files written                   |                  2 |
| Glue                         | free for the first million calls of a month      |                  0 |
| Athena                       | $5 for a terabyte, and 10 MB at least each time  |                  1 |
| Redshift, while it computes  | $0.374 per RPU-hour, so $1.50 an hour for 4 RPUs |           25 to 40 |
| Its three public addresses   | $0.005 an hour for each                          |            about 1 |
| The secret with its password | $0.40 a month                                    |        less than 1 |

With **Athena** nothing is left that costs anything by the hour. A forgotten lake costs what S3
takes for 40 MB, which is a tenth of a cent a month. AWS cannot stop Athena at a sum for a day, so
each query is stopped when it has read a gigabyte, which is half a cent.

With **Redshift**:

- It costs nothing while it waits. It counts at least a minute every time it wakes up.
- If 4 RPUs are not enough for it, it takes more by itself and does not go back to 4. An hour
  costs more then, and the limits below count that too.
- It stops at 8 RPU-hours a day and 20 a month, which is $2.99 and $7.48. Then it answers nobody
  until the next day or month. Both limits are in `infrastructure/redshift/variables.tf`.
- All of it, forgotten for a month without a single question, is $11.35. So run `make aws-down`
  when you are done.
- Whoever has never used Redshift Serverless gets $300 for it from AWS, for 90 days.

Credits of a new account pay for all of this. `mlh --aws status` and the demo say at the end what
the engine has cost in the last seven days. The bill itself follows a day later in the console,
under Billing and Cost Management. A user sees it there only after root has allowed that once, in
the settings of the account. A budget that sends a mail is worth having for every account.

## Before the first time

1. **An account.** With Athena the Free plan is enough: AWS
   [lists](https://docs.aws.amazon.com/accounts/latest/reference/supported-services-sign-up-new.html)
   Athena, Glue and S3 for it, and Redshift only for the Paid plan. For root the console has
   [Upgrade plan](https://console.aws.amazon.com/billing/home?#/freetier/upgrade) under Billing
   and Cost Management, and there is no way back. What is left of the credits still pays the bills
   until they expire. After that a card does, for everything that runs in the account.
2. **A user that is not root.** Root may not take on a role. In the console, under IAM, make a
   user with the policy `AdministratorAccess` and a second factor.
3. **The AWS CLI, 2.32 or newer, and `aws login`.** It opens the browser, and nothing has to be
   copied. The keys last for minutes and are renewed for up to twelve hours.
4. **Terraform, 1.11 or newer.**

`make aws-check` says who is signed in, on which plan the account is, whether the engine answers,
and whether anything of this project is there already.

Everything is in Stockholm. Redshift costs least there, and an account that was made in Europe
with AWS's new sign-up
[has no other region](https://docs.aws.amazon.com/accounts/latest/reference/project-regions.html).

## There and back

```sh
make up                             # the shop and the rest of this machine's services
make aws-up                         # shows what it will make, and waits for a yes
uv run mlh --aws demo               # a week, loaded and built day by day and checked
uv run mlh --aws numbers 2026-09-26
uv run mlh --aws status
make aws-down                       # deletes all of it, and looks whether anything is left
```

`make aws-up` takes a minute with Athena and some five with Redshift. It writes `.env.aws`, which
tells `mlh` where everything is, and at last asks the engine something in the platform's role:
rights that have just been given take a while to arrive everywhere at AWS. Run it again whenever
you want: it keeps the engine that is there.

The demo should take a quarter to half an hour, because every file and every commit goes over the
network. It starts the shop over, and empties the lake here as well: it was filled from the same
shop.

Terraform keeps what it has made in `infrastructure/terraform.tfstate`. Without that file it
cannot delete anything. `make aws-check` finds what is there without it, by name.

The first `terraform init` on a machine adds a line to `infrastructure/.terraform.lock.hcl`: the
checksum of the provider for this kind of machine. Commit it.

## Who may do what there

| Who                              | May                                                                                           |
| -------------------------------- | --------------------------------------------------------------------------------------------- |
| You, with `aws login`            | everything; Terraform uses it, and `mlh` only to take on the next role                        |
| `marketplace-lakehouse-platform` | read and write the lake: some folders of one bucket, and the tables of some databases in Glue |
| ... with Athena                  | ask in one workgroup, and write the answers and dbt's tables into the lake                    |
| ... with Redshift                | read one password                                                                             |
| `marketplace-lakehouse-redshift` | read the history: its folder and its tables in Glue                                           |
| One address on the internet      | knock at Redshift's port, with TLS and the password                                           |

Athena has no rights of its own. It reads the lake, and writes into it, with those of whoever
asks. Its statements that rename a table may look for a database called `default` and make it when
there is none, so the platform may do that too. It would be empty, cost nothing, and stay there
after `make aws-down`.

Redshift makes its own password up and keeps it in Secrets Manager. It is in no file, neither here
nor in Terraform's state. When your address changes, `make aws-up` lets in the new one and shuts
out the old one.

## What is different there

- `mlh upkeep` is for the lake here: Trino merges the files. A lake that stays on AWS would leave
  that to Glue, which can do it for a price.
- Airflow works on the lake here.
- `mlh open`, `advance`, `recapture` and `compare` are about the shop and take no `--aws`.

## How it is tested

`make check` and `make integration` need no account:

- **S3, Glue, roles and secrets** are played by [moto](https://github.com/getmoto/moto). It lets
  everybody do everything, so the tests put the role's own policy in front of it, from the files
  that Terraform uses. It also gets two habits of the real Glue: it refuses a commit to a version
  of a table that is no longer the present one, and it can lose an answer.
- **Athena** is made from Trino. dbt talks to a stand-in through its real adapter for Athena, and
  the stand-in runs every statement in the Trino from `compose.yaml`, with the imitated Glue and
  S3 as its catalog. It refuses what Athena is known to refuse, which this Trino would do.
- **Redshift** has no edition for a desktop. dbt talks to another stand-in through its real
  adapter for Redshift. This one translates every statement and runs it in DuckDB, and refuses
  what Redshift is known to refuse.
- **Every row of every table** has to be the same with all three engines.
- **The Terraform code** is checked by `make aws-test`, with a provider that only pretends. All of
  it has also been made and deleted again by the real provider, on moto, with either engine.

What only AWS can show: how long it takes and what it costs, whether the role lacks a right that
Athena asks for behind the scenes, whether Redshift reads the lake's tables as its documentation
says, and whether both take every statement that sqlglot, sqlfluff and the documentation call
right.

# The lake on AWS

With `--aws` the same commands work on another lake: its files are in S3, Glue is the catalog, and
Amazon Redshift does what Trino does here. The shop and the world around it stay on this machine.

```mermaid
flowchart LR
    subgraph here [This machine]
        sources[(The shop, Kafka, the API, the inbox)] --> mlh[mlh --aws]
    end
    subgraph aws [AWS, in Stockholm]
        s3[(S3: the tables' files)]
        glue[Glue: which files a table has]
        redshift[(Redshift Serverless: prep and marts)]
    end
    mlh -- with a role that may touch the lake --> s3 & glue
    mlh -- dbt and questions, from one address --> redshift
    redshift -- with a role that may read the history --> s3 & glue
```

[infrastructure](../infrastructure) has all of it as Terraform code. One command makes it, another
one deletes it.

**It has met only imitations of AWS so far.** What they are is [below](#how-it-is-tested), and so
is what only AWS itself can show.

## What it costs

In Stockholm, by the prices of December 2026. What the demo needs of Redshift is an estimate.

|                              | Price                                            | The demo, in cents |
| ---------------------------- | ------------------------------------------------ | -----------------: |
| Redshift, while it computes  | $0.374 per RPU-hour, so $1.50 an hour for 4 RPUs |           25 to 40 |
| Three public addresses       | $0.005 an hour for each                          |            about 1 |
| The secret with its password | $0.40 a month                                    |        less than 1 |
| S3                           | $0.005 for 1,000 files written                   |             2 or 3 |
| Glue                         | free for the first million calls of a month      |                  0 |

- Redshift costs nothing while it waits. It counts at least a minute every time it wakes up.
- If 4 RPUs are not enough for it, it takes more by itself and does not go back to 4. An hour
  costs more then, and the limits below count that too.
- It stops at 8 RPU-hours a day and 20 a month, which is $2.99 and $7.48. Then it answers nobody
  until the next day or month. Both limits are in `infrastructure/variables.tf`.
- All of it, forgotten for a month without a single question, is $11.35. So run `make aws-down`
  when you are done.
- Whoever has never used Redshift Serverless gets $300 for it from AWS, for 90 days. Credits of a
  new account pay for it too.

`mlh --aws status` and the demo say at the end what Redshift has charged in the last seven days,
which is as long as it remembers. The bill itself follows a day later in the console, under
Billing and Cost Management. A user sees it there only after root has allowed that once, in the
settings of the account. A budget that sends a mail is worth having for every account.

## Before the first time

1. **An account on the Paid plan.** The Free plan has no Redshift. For root the console has
   [Upgrade plan](https://console.aws.amazon.com/billing/home?#/freetier/upgrade) under Billing
   and Cost Management, and there is no way back. What is left of the credits still pays the bills
   until they expire. After that a card does, for everything that runs in the account.
2. **A user that is not root.** Root may not take on a role. In the console, under IAM, make a
   user with the policy `AdministratorAccess` and a second factor.
3. **The AWS CLI, 2.32 or newer, and `aws login`.** It opens the browser, and nothing has to be
   copied. The keys last for minutes and are renewed for up to twelve hours.
4. **Terraform, 1.11 or newer.**

`make aws-check` says who is signed in, on which plan the account is, whether Redshift answers,
and whether anything of this project is there already.

## There and back

```sh
make up                             # the shop and the rest of this machine's services
make aws-up                         # shows what it will make, and waits for a yes
uv run mlh --aws demo               # a week, loaded and built day by day and checked
uv run mlh --aws numbers 2026-09-26
uv run mlh --aws status
make aws-down                       # deletes all of it, and looks whether anything is left
```

`make aws-up` takes some five minutes, most of them for Redshift, and writes `.env.aws`, which
tells `mlh` where everything is. The demo should take a quarter to half an hour, because every
file and every commit goes over the network. It starts the shop over, and empties the lake here as
well: it was filled from the same shop.

Terraform keeps what it has made in `infrastructure/terraform.tfstate`. Without that file it
cannot delete anything. `make aws-check` finds what is there without it, by name.

The first `terraform init` on a machine adds a line to `infrastructure/.terraform.lock.hcl`: the
checksum of the provider for this kind of machine. Commit it.

## Who may do what there

| Who                              | May                                                                                                  |
| -------------------------------- | ---------------------------------------------------------------------------------------------------- |
| You, with `aws login`            | everything; Terraform uses it, and `mlh` only to take on the next role                               |
| `marketplace-lakehouse-platform` | read and write two folders of one bucket, the tables of two databases in Glue, and read one password |
| `marketplace-lakehouse-redshift` | read the history: its folder and its tables in Glue                                                  |
| One address on the internet      | knock at Redshift's port, with TLS and the password                                                  |

Redshift makes its own password up and keeps it in Secrets Manager. It is in no file, neither here
nor in Terraform's state. When your address changes, `make aws-up` lets in the new one and shuts
out the old one.

## What is different there

- `mlh upkeep` is for the lake here. Trino merges files, and Redshift cannot. A lake that stays on
  AWS would leave it to Glue, which can do that for a price.
- Airflow works on the lake here.
- `mlh open`, `advance`, `recapture` and `compare` are about the shop and take no `--aws`.

## How it is tested

`make check` and `make integration` need no account:

- **S3, Glue, roles and secrets** are played by [moto](https://github.com/getmoto/moto). It lets
  everybody do everything, so the tests put the role's own policy in front of it, from the file
  that Terraform uses. It also gets two habits of the real Glue: it refuses a commit to a version
  of a table that is no longer the present one, and it can lose an answer.
- **Redshift** has no edition for a desktop. dbt talks to a stand-in through its real adapter for
  Redshift. The stand-in translates every statement and runs it in DuckDB, and refuses what
  Redshift is known to refuse. Every row of every table has to be the same as Trino's.
- **The Terraform code** is checked by `make aws-test`, with a provider that only pretends. All of
  it has also been made and deleted again by the real provider, on moto.

What only AWS can show: how long it takes and what it costs, whether Redshift reads the lake's
tables as its documentation says, and whether it takes every statement that sqlglot, sqlfluff and
the documentation call right.

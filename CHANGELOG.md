# Changelog

## 0.1.0 (2026-12-22)

The marketplace, and its database in the lake.

- A shop in PostgreSQL 18: sellers, categories, commission rates, products, customers, offers,
  orders, order items, shipments and returns, with every rule of the domain as a constraint.
- A simulator that plays the shop a day at a time in three sizes, up to 500,000 offers and 5,000
  orders a day. The same profile, seed and date give the same shop, and it knows what really
  happened.
- Full, incremental and change data capture loads into Iceberg tables on S3 (SeaweedFS and
  Lakekeeper on a desktop), partitioned by day. A load that is killed, or races another one, loses
  nothing and doubles nothing.
- Contracts for every table. The database keeps names and phone numbers from the lake's roles.
- `mlh check` compares the lake with the contracts, with every row of the shop and with the truth;
  `mlh compare` loads the same offers in three ways and shows what each one misses.
- `mlh recapture` for a lost replication slot, an emptied table or a deleted topic, and a runbook.
- A Compose file for all services, and CI that runs the whole suite, the demo and the comparison.

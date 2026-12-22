# 3. The shop's database enforces the contracts

2026-12-22

The lake must not hold names and phone numbers. A list of columns in the loading code would keep
them out until someone writes `SELECT *` or captures a new table.

**Decision.** The contracts' columns become column privileges of the lake's roles and column lists
of the publication. Columns that stay in the shop are listed with the reason, so that a new column
is noticed and decided on, not loaded or skipped in silence.

**Consequences.** A mistake in the lake's code fails with `permission denied` instead of leaking.
The shop's owners can read in one place what leaves their database. A change to a contract needs
`mlh prepare` before it takes effect.

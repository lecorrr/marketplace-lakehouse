# 6. A row that does not fit its contract is kept, with the reason

2026-12-22

The shop's database enforces its types and rules, so a value that does not fit means that the
contract is wrong, and the load stops. A visitor's phone, a partner's API and a seller's Excel
sheet promise nothing. Stopping at the first wrong value would let one seller hold up everybody's
prices. Dropping the row would lose it without a trace. A second table for wrong rows would be a
second commit, and decision 1 is about not having those.

**Decision.** Every row from outside goes into the same table in the same commit. A value that
does not look like its type, one that is missing or a broken rule puts the reason into
`_rejected`, and the values that fit are kept. The contract says how large a share may be
rejected, and `mlh check rejected` fails above it. It looks at the last day that has rows, because
a good year would hide a bad morning.

**Consequences.** Every offset of the topic and every file is in the table, which keeps the
position simple and lets a check count them. Whoever reads the table has to leave out the rejected
rows. Correcting a contract does not change rows that are loaded already: `mlh set-aside` begins
the table again with what its source still has, which is everything for files and parcels and
seven days for clicks.

Values are compared with a pattern before they are cast. A cast alone would take 12.5 for product
13 and a time without a zone for UTC.

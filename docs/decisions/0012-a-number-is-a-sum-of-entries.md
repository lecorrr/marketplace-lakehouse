# 12. A number is a sum of entries, and entries are never changed

2026-12-23

Some numbers of a day go on changing for days: an order is cancelled, a rate corrected, a phone
reports late. A warehouse that keeps the present forgets what Monday's report said. One that
copies the report every morning remembers it, and cannot say why two mornings differ. And a seller
who was paid on Monday has to see on Tuesday's statement why he gets less, not another version of
Monday's.

The history can answer all that, but it has versions, and every question about them has to get
four times right.

**Decision.** The warehouse is kept like a ledger. A version that the lake took for the present
one from one moment to another is two entries: what it adds, at the first moment, and the same
taken away again, at the second. An entry is never changed. The entries of a day up to some moment
add up to what was known of it at that moment.

`sales_ledger` has the money of every item that way, with the reason. A seller's statement is the
sum of the entries of one evening, whatever days they are about, and it is never written again.

An entry is money, so it is in whole kopecks. The commission is rounded for each item and not once
for the day. In the demo that makes 208,649.84 of 26 September where it was 208,649.55 before, and
the statements add up to it.

**Consequences.** A run of dbt adds what has become known since the last one, and the numbers of
all mornings come from the same few tables. Sums can be checked against sums: everything that was
ever paid to a seller has to be what is owed to him now, and it is, in a test that dbt runs every
time.

What does not add up needs care. The visitors of a week are not the sum of its days, because the
same person comes twice. The offers at the end of a day are a sum over all days before it, and
`adds_up_over_days` says so in one place.

Whatever becomes known at a moment has to be in the history before the warehouse has gone past
that moment. A load that is taken in late leaves a hole, so `mlh dbt` refuses to build when the
history has one, and the tables by day are compared with the history after every run.
`--full-refresh` makes them again from the beginning, and gives the same rows: a test compares a
warehouse made in three runs with one made in one.

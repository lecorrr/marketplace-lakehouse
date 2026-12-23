# 9. Every version has two times: since when it was so, and since when we knew

2026-12-22

A report says on Sunday that Saturday's commission was 217,554.08, and on Tuesday that it was
208,649.84. Both are right: customers have cancelled since, and a rate was corrected with effect
from Saturday. A table that keeps the present can only say the second. One that keeps versions by
the source's own times (`updated_at`, `valid_from`) can say what the prices were on Saturday, but
not what the report could have known, because the corrected rate says of itself that it began on
Saturday.

**Decision.** A version in the history has the time it was so in the shop (`_valid_from`,
`_valid_to`) and the time the lake heard of it (`_known_from`), and of its end
(`_end_known_from`). Every question can be asked about a moment, as known at a moment. The present
is the case where both are now.

The end needs a time of its own. A deletion on the 26th that was loaded on the 27th must not
change what the lake would have said on the evening of the 26th, when the offer was still there as
far as anybody knew.

What was known goes by the load and not by the build. A build that runs a week late still says
that the lake knew on Monday what it loaded on Monday.

**Consequences.** Four columns more in every table, and filters that are easy to get wrong, which
is why they are written once: `rows_at` for the tables, and the macros in
`warehouse/macros/known.sql` for the numbers. The simulator is the judge. It knows what a perfect
report would have said on each evening, and `mlh check truth` compares every day on every evening
since.

Between two loads nothing new was known. "As known at 14:05" means what had been loaded by then,
so an hourly schedule answers by the hour.

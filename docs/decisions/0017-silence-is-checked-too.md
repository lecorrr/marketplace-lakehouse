# 17. Silence is checked too

2026-12-23

A load that finds nothing new has done its job. So when a source stops sending, or sends half of
what it has, every task is green and the numbers are wrong. Somebody finds out in a meeting.

**Decision.** Two checks run after every load that has worked.

*Freshness.* A contract says how old the newest row of its table may be: six hours for the clicks,
a day for the parcels. `mlh check freshness` compares that with the largest `changed_at` in the
lake, which the files' statistics know. It does not look at when the last load ran, because that
says nothing about the source. Tables that can be quiet for a week, such as the commission rates,
promise nothing. The warehouse's own numbers have to be from the last midnight.

*Volumes.* `mlh check volumes` takes the last day's orders, offers, visitors, searches, parcels
and price-list lines, and compares each with the middle one of the seven days before. Less than
half of it is too few. The middle one does not move when there was a sale the day before, and half
is far enough from what a weekend does.

**Consequences.** Two rules that everybody can work out in his head. They will not notice that a
tenth of the clicks is missing; the comparison with the sources on Sundays does that, row by row.
A shop with real seasons would need more than seven days to know what is usual. Where fewer than
thirty of something are usual nothing is said, since chance alone can halve that.

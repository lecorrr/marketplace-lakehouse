# 7. The parcels are asked for again for as long as the company may be late

2026-12-22

The shop's database can be asked which transactions are still open, so an incremental load knows
where it is safe to stop. A partner's API cannot. A scanner without a connection sends its scans
hours later, with the time they were made at, and by then the load has passed that time.

**Decision.** The contract has the company's promise: an update can be asked for at most six hours
after the time it carries. A load asks for everything from six hours before the end of the last
one, and leaves out the versions that the lake already has.

**Consequences.** In a month of the small shop 56 of 13,333 updates came that late. Without going
back, 38 parcels would have stayed on their way for ever although they were delivered. Going back
asks for 13% more parcels, and loads none of them twice. If the company breaks its promise the
lake will not notice by itself: `mlh check source` asks for everything again and compares.

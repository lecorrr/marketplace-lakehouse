# 11. The simulated shop has a clock, and one place translates it

2026-12-22

The simulator plays 26 September in a few seconds on a day in December. Rows carry the time that
is played. A commit in the shop's log, a load and the arrival of an event carry the time it really
is. As long as nobody compared the two that did no harm. A history has to: a deletion has no time
but that of its commit, and "known on the evening of the 26th" is a load in December.

The loads could be told the shop's time and write that down. But the shop's clock stands still
between two days, however many loads run, and a build tells the commits it has seen from the new
ones by the time in them.

**Decision.** Bronze keeps every time as it was. The simulator writes into `simulation.clock` when
it moved its clock and to what, as the last thing in the transaction of a day, and
`Clock.shop_time` translates when a build reads bronze. The loads do not know of it. For a real
shop, or with `--live`, it changes nothing.

**Consequences.** The same code makes the history of a simulated shop and of a real one. All
commits of a simulated day have one time, the midnight at its end, so a deletion is dated then and
not at the minute it would have in a real shop. A shop that was opened by an older version has no
clock and has to start over.

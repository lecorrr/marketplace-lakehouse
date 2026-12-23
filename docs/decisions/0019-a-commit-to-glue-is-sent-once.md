# 19. A commit to Glue is sent once

2026-12-23

A commit to an Iceberg table in Glue is one call: change the table from version 7 to what is new.
If somebody else was faster, the table is no longer at version 7 and Glue refuses. That is what
keeps two loads apart.

The call can also work while its answer gets lost on the way. AWS's client for Python asks again
by itself, as it does with every call. Glue refuses the second one, because by then the table is
at version 8, which it is thanks to the first one. PyIceberg takes the refusal for a commit that
has failed, and deletes the files it had written for it. They are the files that the table now
consists of. Nobody can read it any more, and the load reports that another one was faster.

**Decision.** A commit is sent once. `GlueLake` gives PyIceberg a client without second tries for
this one call, and leaves it the patient one for all others. When the answer is lost, the outcome
is unknown, PyIceberg deletes nothing, and the load fails.

The next load asks the table how far it goes ([decision 1](0001-the-position-is-in-the-data.md)).
If the commit has worked, it goes on after it; if not, it loads the same rows again.

**Consequences.** A line that breaks at that moment costs one failed load instead of a table. A
test loses an answer on purpose. Without this decision it ends with
`another load committed first, nothing was written` and a table without its files.

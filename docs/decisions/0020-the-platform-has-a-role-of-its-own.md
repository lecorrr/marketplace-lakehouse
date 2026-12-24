# 20. On AWS the platform has a role of its own

2026-12-23

Whoever runs `mlh --aws` on a desktop is signed in as somebody who may do anything in the account,
because Terraform needs that. A mistake in a load would have the same rights.

**Decision.** `mlh` takes on a role that may read and write some folders of one bucket and the
tables of some databases in Glue, and use the one engine that there is. Redshift has a role of its
own, which may read the history. Athena needs none: it works with the rights of whoever asks. The
policies are files in `infrastructure`, those of an engine in its module.

- **The keys of a role end after an hour.** AWS's own client renews them. PyArrow, which reads and
  writes the files, cannot, so every table is opened with the keys of that moment.
- **The tests run with the same rights.** The imitated AWS lets everybody do everything. In front
  of it stands a check that knows the platform's policy and refuses the rest. It has read the
  files that Terraform reads, so a permission that is missing there fails a test, and not the
  first run on AWS.
- **A table is deleted with its folder.** PyIceberg would look every file up and delete it by
  itself. Every table gets a folder that no other table ever had, so the folder is all that has to
  go.

**Consequences.** Nobody can work as root, who may not take on roles. The databases in Glue are
Terraform's: the platform refuses to make one, and says which command does.

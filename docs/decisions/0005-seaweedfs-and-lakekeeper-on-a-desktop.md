# 5. SeaweedFS and Lakekeeper stand in for S3 and Glue

2026-12-22

The platform is meant for S3 and AWS Glue, and most of the work happens on a desktop and in CI.
MinIO was the usual stand-in for S3, but its community repository was archived in April 2026.

**Decision.** SeaweedFS is the object store and Lakekeeper the Iceberg REST catalog. The code
speaks to them through the S3 API and the Iceberg REST protocol, which Glue also offers.

**Consequences.** Moving to AWS changes settings, not loads. SeaweedFS answers a write before it
is on the disk unless told otherwise, so Compose turns `fsync` on for the buckets. Inside Compose
and on the host the store has different addresses, and the catalog knows only one: `LakeCatalog`
puts the host's own in its place.

# Lost acknowledgement: partition-specific duplicate probes

`history_standalone_lost_ack_partitions` extends the lost-ack case without replacing its public second-worker check. Capture both SQL keys before pickup. Pinned `task_util.go` encodes namespace UUID, physical name, activity type and optionally a high-bit flag and subqueue varint. The unversioned physical name is the partition RPC name. Validate the queue family, deduplicate coincident partitions and retain the names even if rows later disappear.

While started and again after verified completion, issue one direct Matching activity poll per captured partition with distinct worker and poll IDs and the existing three-second bound. Reject nonempty successful responses and unexpected errors. Log empty versus DeadlineExceeded separately. Recheck the committed attempt sequence after these probes. No existing deadline changes.

These probes target the observed partition entry points, not individual SQL rows. Matching may forward polls. A deadline is not evidence of physical deletion or successful draining. No claim about future deliveries, unobserved partitions or other interleavings. Paired Actions evidence pending; the parent comparison is independent.

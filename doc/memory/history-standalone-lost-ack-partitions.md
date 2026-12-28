# Lost acknowledgement: partition-specific duplicate probes

`history_standalone_lost_ack_partitions` extends the lost-ack case without replacing its public second-worker check. Capture both SQL keys before pickup. Pinned `task_util.go` encodes namespace UUID, physical name, activity type and optionally a high-bit flag and subqueue varint. The unversioned physical name is the partition RPC name. Validate the queue family, deduplicate coincident partitions and retain the names even if rows later disappear.

While started and again after verified completion, issue one direct Matching activity poll per captured partition with distinct worker and poll IDs and the existing three-second bound. Reject nonempty successful responses and unexpected errors. Log empty versus DeadlineExceeded separately. Recheck the committed attempt sequence after these probes. No existing deadline changes.

These probes target the observed partition entry points, not individual SQL rows. Matching may forward polls. A deadline is not evidence of physical deletion or successful draining. No claim about future deliveries, unobserved partitions or other interleavings.

Paired Actions run 52124543569 passed at 76919d66e2ae60e686b28b800bd85d31be07494e. Across three Go restarts and Rust restart, Rust to Go and Go to Rust, no nonempty response was observed in the targeted probes while started or after completion. The final audit still required one committed start and completion. This does not imply that the two rows landed on distinct partitions. For M2 pick 76919d66e after the verified lost-ack base f8c236d5d. Cancellation is separate.

## Integrated verification

Actions `52188974243` passed at `4a8f9b13c45550696d653fccceb48b8751d74b67`.
Artifact `18008231304` contains three cases per trace. All six recorded one
start, one completion and no duplicate. Five cases had two distinct persisted
partitions and one had one. The three-second polls while started and after
completion returned no delivery in all 22 observations (12 Go and 10 Rust).
This bounds the observation window and does not establish physical queue
cleanup or indefinite suppression.

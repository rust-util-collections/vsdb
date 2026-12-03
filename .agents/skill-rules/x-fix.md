# Repair a VSDB storage defect

Follow an affected MMDB adapter operation through its raw and typed callers.
For a staged collection mutation, check sibling paths that publish the same
state. Use a storage-error test double or isolated restart fixture to exercise
a failed write or reopen. Keep the relevant migration guidance and audit
disposition with the fix. The release commit owns the CHANGELOG entry.

For a failed staged mutation check both the rows and the allocator state
that survive. Follow the [operation map](../../docs/ai/review-core.md#subsystem-map)
to identify sibling callers, and recheck it against the aggregate repair
diff before the final gate.

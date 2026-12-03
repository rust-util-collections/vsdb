# Repair a VSDB storage defect

Follow an affected MMDB adapter operation through its raw and typed callers.
For a staged collection mutation, check sibling paths that publish the same
state. Use a storage-error test double or isolated restart fixture to exercise
a failed write or reopen. Keep the relevant migration guidance and audit
disposition with the fix. The release commit owns the CHANGELOG entry.

# Validate VSDB commit candidates

Use the [operation map](../../docs/ai/review-core.md#subsystem-map) for the
selected hunks. An adapter change can affect raw and typed callers. Check
both and their persisted-format contract before committing. Keep a unit
with an unaccepted break pending. Pathspecs limit candidate units. Check any
already owed release or missing local tag against the whole repository using
the [release protocol](../../docs/ai/commit-protocol.md#lockstep-version-and-tag),
even when the selection contains no changes.

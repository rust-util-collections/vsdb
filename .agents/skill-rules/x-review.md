# Review VSDB operations

Use the [subsystem map](../../docs/ai/review-core.md#subsystem-map) to trace each
affected operation from its collection through the MMDB adapter. For example,
follow a VerMap edit through root publication, a DagMap child update through
its two-prefix batch, and a VecDex adjacency update through chunk commit.
Check the applicable concurrency, interrupted-write and reopen contracts.
Use the [false-positive guide](../../docs/ai/false-positive-guide.md) to
distinguish documented caller obligations from reachable defects. For a full
audit, account for the [tracked-file coverage](../../docs/ai/review-core.md#full-repository-coverage).

# VSDB maintenance

Apply the [workflow policy](../../docs/ai/workflow-policy.md) for ownership,
scope and registry dispositions. Use the [compatibility policy](../../docs/ai/compatibility-policy.md)
for toolchain, public API and persisted-format decisions.

Before running a Cargo test, create a scratch directory in the parent shell
and set `VSDB_BASE_DIR` for the test process. Use the
[commit protocol](../../docs/ai/commit-protocol.md#per-unit-validate-and-commit)
for the exact invocation and cleanup. The same isolation applies when testing
a selected snapshot for a read-only review.

For a commit-producing workflow, check the [invocation ledger](../../docs/ai/commit-protocol.md#invocation-ledger)
at preflight and the [lockstep version and tag rules](../../docs/ai/commit-protocol.md#lockstep-version-and-tag)
at finalization, including when only a release tag is pending.

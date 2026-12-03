# Overhaul a VSDB checkout

For a staged overhaul, stop before editing if a selected path also has
unstaged hunks. For an empty staged or worktree selection, check for an owed release step before returning.

Match audit entries by their recorded paths or subsystem. Queue intersecting
Open entries and recheck intersecting Won't Fix entries against their current
assumptions. A full audit covers both sections. Include storage failure or restart evidence
when a repair affects recovery. Record any unverified boundary in the report.

Choose the [final workspace gate](../../docs/ai/commit-protocol.md#final-workspace-gate)
for a full audit, a release, or a change to Rust code, manifests or toolchain
configuration. For a documentation-only selection with no release due, check
the diff, links, anchors and changed metadata. Before releasing, repeat the
[lockstep version and tag check](../../docs/ai/commit-protocol.md#lockstep-version-and-tag).
If the release commit already exists, verify it and complete its missing local
tag. Report a conflicting tag or unowned release-file edits and preserve them.

For `all`, keep the coverage ledger outside the checkout. Update it after
each commit with reviewed paths, validation and outstanding blockers. If a
bump is the only remaining work in an empty staged or worktree selection,
check the Open registry for blockers. Distinguish this from resuming the tag
of an already verified release. If an earlier commit changes a queued
finding, recheck its cause at the new HEAD before editing. Record the tested
`rustc -V`, the database isolation used, and any remaining release blocker.

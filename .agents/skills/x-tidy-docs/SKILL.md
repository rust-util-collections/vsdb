---
name: x-tidy-docs
description: Reconcile VSDB guides, examples and project skill instructions when consolidating duplicate material or correcting stale claims and links. Use only when the user explicitly invokes $x-tidy-docs.
---

# Tidy VSDB documentation

Use `$x-tidy-docs [path ...]`. With no paths, inventory tracked guides, crate documentation, project skills and their UI metadata. Include intended new documents. With paths, follow those topics and their incoming references. Record the [worktree baseline](../../../docs/ai/workflow-policy.md#1-preflight) before editing. Standalone cleanup leaves edits in the working tree.

1. Start with the [documentation index](../../../docs/README.md). Keep raw storage contracts in the [core API guide](../../../core/docs/api.md), typed collection semantics with the [strata guides](../../../strata/README.md), and deployment and upgrade instructions in the [operations guides](../../../docs/README.md#operate-a-database). Preserve the measured revision, configuration and limits of [historical evaluations](../../../docs/evaluations/README.md).
2. Trace a claim through the relevant crate, examples and tests. For a collection handle or persisted-format change, check the documented [compatibility rules](../../../docs/ai/compatibility-policy.md) and the decoder or fixture. Distinguish the visibility of a batch from its durability after reopen. If the implementation contradicts an intended guarantee, report the discrepancy for review before changing the guarantee.
3. Keep each explanation with the guide that owns the topic. Replace duplicate instructions with links. Check references in Markdown, rustdoc includes, manifests, scripts and skill prompts before moving or removing a page. Preserve runnable examples, fixtures and reproduction steps. Keep shared contributor rules in `docs/ai/` and invocation-specific steps in their skill.
4. Verify changed relative links and heading anchors, check affected examples against their source, and parse changed skill metadata. Report what moved or changed and any unresolved claim.

During an overhaul, use its frozen snapshot, ownership and validation rules. Record documentation repairs in its existing ledger for the fix phase.

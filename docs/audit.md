# Audit Findings

> Maintained by `$x-review`, `$x-fix`, `$x-commit` and `$x-overhaul`.
> Registry edits are not code writes.
>
> **Won't Fix is not permanent.** Re-evaluate an entry when a review touches
> its code, callers, assumptions, or subsystem; a full audit checks every entry.
>
> Resolved history belongs in Git and CHANGELOG.

## Open

### [HIGH] vecdex: batch deduplication retains every encoded key before chunking
- **Where**: `strata/src/vecdex/mod.rs` (`VecDex::insert_batch`)
- **What**: The reverse deduplication pass keeps one encoded copy of every distinct key in `seen` and another in `dedup` before processing the first 64-key chunk. Its memory grows with the entire input's encoded keys, not the chunk size.
- **Why**: Large batches can exhaust memory and abort before publishing any chunk, even when the input slice itself fits. In an isolated allocation test, 32,768 distinct 1 KiB keys caused 70,055,952 bytes of additional peak allocations for 33,554,432 bytes of input keys; an injected encoding error stopped the test immediately before the first chunk. Exhaustion at larger sizes is traced, not reproduced.
- **Suggested fix**: Bound preprocessing memory while preserving last-occurrence semantics and existing error ordering, or provide an explicitly bounded alternative. Add allocation and cross-chunk duplicate-key regression tests.

---

### [MEDIUM] slotdex: reopen skips a count key truncated to its tag
- **Where**: `strata/src/slotdex/mod.rs` (`load_cached_state`, `load_levels`)
- **What**: The level-0 scan starts at `[0x01, 0x00]` and the upper-tier scan starts at `[0x01, 0x01]`. A count key truncated to `[0x01]` sorts before both scans, so it never reaches `checked_level_row`.
- **Why**: In an index containing only `(7, 42)`, replacing slot 7's level-0 key with `[0x01]` while retaining its count let `SlotDex64::from_meta` succeed. The reopened index reported `total() == 1` and `count(7..=7) == 0`, while ascending iteration over the same slot returned `[42]`. [The reopen contract](../strata/docs/slotdex.md#batch-writes-and-restored-handles) requires `VsdbError::Corrupt` for malformed row widths. The reproduction required an already malformed stored key.
- **Suggested fix**: Start the level-0 validation scan at `[TAG_LEVEL]`, keeping `level_prefix(1)` as its exclusive upper bound. Extend `restore_rejects_invalid_tier_rows_without_mutating_storage` with the one-byte key and assert that reopen rejects it without rewriting it. Valid persisted rows need no migration.

---

## Won't Fix

### [MEDIUM] dagmap: an unmarked fold left by earlier releases without children is undetectable
- **Where**: `strata/src/dagmap/raw/mod.rs` (`prune`, `inspect_below_head`)
- **What**: Releases before the single-batch prune publication could stop after folding a line into the root and before writing any clearing marker. If the head had no live children to reparent, nothing on disk records that fold. A later prune entering at an ancestor treats the line as unfolded and folds that ancestor's rows over the root, so keys the head had overridden revert to the ancestor's values.
- **Reason**: The state leaves no evidence to detect it, and new prunes publish their markers together with the fold, so they cannot create it. Retrying the original head, the documented recovery, folds the full line again. Detecting old cases would need a migration that compares every root with its lines, which is disproportionate for a crash window in earlier releases.

---

### [MEDIUM] platform support: memory-sizing constants overflow on 32-bit targets

- **Where**: `core/src/common/engine/mmdb.rs` (`effective_mem_budget_semantics`) and `tools/dev/legacy_budget.rs` (`parse_cgroup_limit`).
- **What**: The budget test expects `64 * G` bytes in a `usize`. The shared benchmark helper uses `1usize << 60` when interpreting a cgroup limit. These expressions overflow on 32-bit targets.
- **Reason**: Both expressions fit on the supported `x86_64` and `aarch64` targets. See the [platform policy](ai/compatibility-policy.md#supported-architectures).

---

### [LOW] engine: lazy-delete auto-sweep threshold stays disabled
- **Where**: `core/src/common/engine/mmdb.rs` (`mmdb_open`), mmdb `DbOptions::lazy_delete_compaction_threshold`
- **What**: The default threshold is zero. `Namespace::flush()` flushes memtables and can drain a full L0, but VSDB never requests a dead-key sweep. Registered keys are reclaimed during organic level compaction while the process remains open; a restart loses registrations for rows that compaction has yet to rewrite.
- **Reason**: Enabling automatic sweeps rewrites populated levels and consumes I/O even on a store with no organic compaction debt. MMDB releases the DB mutex while building SSTs. Unreachable B+ tree pages do not affect reads and are dropped as subsequent writes trigger normal compaction. [MMDB 6.0.1 sweep semantics](https://github.com/rust-util-collections/mmdb/blob/80b635a8926ec75fcfb1c9e734940688de30ad2a/src/db.rs#L2812-L2826)

---

### [LOW] engine: budget decisions are not logged at startup
- **Where**: `core/src/common/engine/mmdb.rs` (`MEM_BUDGET`)
- **What**: Startup does not report which configuration source selected the budget. Public callers can inspect the derived cache capacities and per-shard write-buffer sizes via `Namespace::memory_usage()`.
- **Reason**: `vsdb_core` has no logging facade and is a library; unconditional stderr output from a storage engine is worse than silence. Revisit if a workspace-wide logging facade is adopted.

---

### [LOW] benches: fixtures and persisted state are not isolated from measured work
- **Where**: `core/benches/units/batch_write.rs` (`single_inserts`), `strata/benches/versioned.rs` (`single_branch_crud` remove bench, `gc_bench`), `strata/benches/units/concurrent.rs`, `strata/benches/slotdex.rs` (`slot_write`, `slot_growth_checks`), `strata/benches/trie_bench.rs`, `strata/benches/vecdex.rs` (`bench_insert`, `bench_insert_batch`)
- **What**: Measured routines mix fixture work and cleanup with the operation
  under test. `strata/benches/vecdex.rs` times `clear()` inside both insert
  benches, and `bench_insert` also generates each vector in the measured
  routine. `strata/benches/slotdex.rs` clears after the timed loops in
  `slot_write`, but `slot_growth_checks` times `clear()` inside its
  `batch_10000_and_clear` iteration. `strata/benches/versioned.rs` restores
  its remove fixture with `discard` inside the per-sample batch loop before
  timing, while `gc_bench` times an already-cleaned graph after warmup.
  `core/benches/units/batch_write.rs` creates a fresh map per iteration and
  drops it without wiping its rows. The concurrent write benches drop worker
  fixtures after timing. `concurrent_independent_writes` and
  `concurrent_mixed_read_write` reuse maps across thread-count runs;
  `concurrent_cloned_map_writes` and `concurrent_shadow_hotspot_writes` leave
  populated prefixes behind after each sample. Trie benches rebuild fixtures
  inside some timed calls.
- **Reason**: These affect benchmark interpretation and disk usage. `make bench` removes its scratch directory when the run ends, but later samples still run against the accumulated state. Changing fixture setup and reset would change the workloads and requires separate benchmark validation.

---

### [LOW] evaluations: the stock geometry probe prints shared-cache capacities without asserting them

- **Where**: `docs/evaluations/v18-tree-v5/stock/geometry.rs` (`main`)
- **What**: The stock tree report says the probe confirmed 16 shards, a 16 MiB shard write buffer, four immutable generations and 268,435,456 bytes for each shared cache store. The probe asserts only the first three; the segmented and overflow capacities are printed, so a capacity change still exits successfully.
- **Reason**: The probe's printed geometry is recorded in `stock/host.json` under `final_observed_geometry`, and that receipt carries the probe's SHA-256. Adding assertions would change the recorded probe identity and invalidate the historical evidence it documents. The probe is a reproduction aid for a named revision, not a live workspace gate.

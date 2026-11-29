# Proposal to reduce duplicated storage logic in VSDB

**Implemented.** Consolidates raw-map write-back guard construction in `vsdb_core`, checked metadata restoration, B+ tree branch-head caching, B+ tree page recounts, and VecDex search forwarding in `vsdb`, and shared benchmark and read-only test helpers under `tools/dev/`. The B+ tree branch-head cache and page-recount changes land in separate commits because reference counts govern page reclamation.

The baseline was `dd0a9ab97f77`. The inventory covered 154 tracked Rust files across both crates and the evaluation drivers: 85 library-source files, 39 integration-test files, 21 benchmark files, and nine evaluation files. Matching runs of code after whitespace and line-comment removal supplied candidates, which were then checked against callers, tests, and documentation. All changes preserve public signatures and on-disk formats.

## 1. Construct raw-map write-back guards in one place

`MapxIterMut::next` and `next_back` previously assembled `ValueIterMut` fields inline, while `Mapx::value_slot_with_prefix` initialized the same struct with a caller-supplied dirty bit. `ValueIterMut` is already a type alias for `ValueMut`. [Point-edit construction](../../core/src/common/engine/mod.rs#L378) · [Forward and reverse iteration](../../core/src/common/engine/mod.rs#L835) · [Guard constructor and write-back](../../core/src/common/engine/mod.rs#L911)

Field initialization now lives in `ValueMut::new`, accepting the namespace, prefix, owned key and value, and initial dirty bit. `MapxIterMut::guard` converts an owned row into `(RawKey, ValueIterMut<'a>)` while preserving the `'a` map borrow lifetime so callers can hold multiple guards across iterator steps. Point-edit callers continue to control whether a newly created guard starts dirty.

**Verification.** Hold a forward and a reverse guard simultaneously, edit different keys, and verify both updates after drop. Verify in an isolated namespace that reading clean point, iterator, and vacant-slot guards writes zero memtable bytes. Verify that forward and reverse iterator edits interrupted by a panic are discarded, while point and reverse-iterator guards created inside an unwinding destructor still commit. [Drop and dirty-bit handling](../../core/src/common/engine/mod.rs#L886) · [Guard and unwind tests](../../core/src/basic/mapx_raw/test.rs#L483)

## 2. Reuse the checked metadata loader for SlotDex and Orphan

`SlotDex::from_meta` and `Orphan::from_meta` previously normalized an instance ID, decoded metadata into an intermediate `Vec<u8>`, and parsed the prefix frame manually. Other collections call `load_instance_meta_checked`, which reads the metadata file, decodes the frame from a borrowed slice, rejects trailing bytes, validates the requested identity before opening the frame, and verifies the resulting handle's identity. [SlotDex restore](../../strata/src/slotdex/mod.rs#L549) · [Orphan restore](../../strata/src/basic/orphan/mod.rs#L223) · [Checked loader](../../strata/src/common/mod.rs#L145) · [VecDex caller](../../strata/src/vecdex/mod.rs#L850)

`SlotDex::from_meta` now delegates to `load_instance_meta_checked` with its existing `open_frame`. `Orphan` extracts its empty-key presence check into `Orphan::open_frame` inside an unconstrained `impl<T>`, sharing it between `Deserialize` and `from_meta` without tightening `Deserialize` trait bounds. Both collections retain their row-level corruption checks. [SlotDex frame opener](../../strata/src/slotdex/mod.rs#L381) · [Orphan frame opener and deserialization](../../strata/src/basic/orphan/mod.rs#L59)

**Verification.** Restore metadata in both the default and a named namespace. Exercise wrong value or key types, a valid metadata file copied to another instance ID, and trailing bytes. Remove Orphan's empty-key row and SlotDex's total row and verify that `from_meta` returns `VsdbError::Corrupt`. [Orphan restore tests](../../strata/src/basic/orphan/test.rs#L85) · [SlotDex restore tests](../../strata/src/slotdex/test.rs#L902) · [Typed restore error checks](../../strata/tests/typed_handle_identity_test.rs#L206)

## 3. Give the B+ tree one branch-head cache policy

`resolve_branch_raw` and `resolve_branch_reader` enforce the same cache policy: return a cached `BranchHead` immediately when `RefState` is healthy and no synchronous history publication is in flight, otherwise load and decode the `HEAD` row, return `BranchNotFound` when absent, and populate `RefState.heads` only when unpoisoned and outside an active history publication. Only the backing reader (`MapxRaw` vs `MapxRawReader`) differs. [Branch-head lookup](../../strata/src/basic/persistent_btree/mod.rs#L393) · [Versioned reader caller](../../strata/src/versioned/read.rs#L225)

`RefState::resolve_branch_with` now owns the cache lookup, lazy row load, missing-branch error, and conditional cache fill. `resolve_branch_raw` and `resolve_branch_reader` are thin adapters over `try_get_with(..., BranchHead::decode)`. When poisoned or while `history_sequence` is odd, every call bypasses the cache, consults storage, and leaves `heads` unchanged.

**Verification.** Exercise `resolve_branch_with` and both adapters on cold misses, warm hits (with loader call counting and mutated backing bytes to distinguish cache hits from reloads), active synchronous history publications, missing branches, malformed `HEAD` rows, and poisoned state. [Cache invalidation](../../strata/src/basic/persistent_btree/mod.rs#L375) · [Branch-cache policy test](../../strata/src/basic/persistent_btree/test.rs#L2006) · [Missing-branch test](../../strata/src/versioned/test.rs#L4000)

## 4. Share the page recount while preserving snapshot and lock boundaries

`PersistentBTree::count_nodes` and `count_nodes_in_view` both walk weighted roots, skip `EMPTY_ROOT`, accumulate `ref_count` with checked addition for already-visited nodes, and expand each reachable node's children at most once while reporting missing pages as `VsdbError::Corrupt`. Their read sources and lock boundaries differ: `count_nodes` reads the live raw map, while `count_nodes_in_view` reads a captured `MapxRawReadView` before acquiring the reference lock and runs a second pass for `refs.pins` after verifying `refs.epoch`. [Live-map adapter](../../strata/src/basic/persistent_btree/mod.rs#L1849) · [Captured-view adapter](../../strata/src/basic/persistent_btree/persist.rs#L748) · [Epoch check and pinned roots](../../strata/src/basic/persistent_btree/persist.rs#L688) · [Shared traversal](../../strata/src/basic/persistent_btree/mod.rs#L2083)

`count_nodes_with` extracts the stack traversal over `&mut HashMap<NodeId, NodeRef>`, weighted roots, and a child-loading closure, skipping both `EMPTY_ROOT` and zero-weight entries (`owners == 0`). Root collection, view capture, epoch checks, and installation remain at the existing call sites, and both adapters validate pages via `PersistentBTree::checked_edges`. Shared pages reached from multiple roots accumulate incoming references while expanding descendants once. [Page validation](../../strata/src/basic/persistent_btree/mod.rs#L1840) · [Live snapshot pins during recount](../../strata/src/basic/persistent_btree/mod.rs#L1860)

**Verification.** Exercise a DAG with two roots sharing an internal page and a multi-owner pinned root, asserting exact reference counts on shared and descendant nodes and verifying each reachable page is loaded once. Exercise missing reachable pages, `u32::MAX` reference-count overflow, and zero-weight/empty roots separately, alongside the late-reader and snapshot-lease concurrency tests. [Shared-subtree and overflow tests](../../strata/src/basic/persistent_btree/test.rs#L2127) · [Late-reader recount](../../strata/src/basic/persistent_btree/test.rs#L1953) · [Snapshot leases across recounts](../../strata/src/versioned/test.rs#L4649)

## 5. Delegate VecDex search options to the captured view

`VecDex` and `VecDexReadView` expose six matching search entry points. Previously both types mapped public arguments into `Option<usize>` beam widths and `Option<Filter<'_, K>>` predicates before `VecDex::search_internal` created a read view and forwarded to `VecDexReadView::search_internal`. [Live-index methods](../../strata/src/vecdex/mod.rs#L1171) · [Captured-view methods](../../strata/src/vecdex/reader.rs#L81)

Each `VecDex` search method now calls its namesake on `self.read_view()` directly, removing `VecDex::search_internal` and keeping `VecDexReadView::search_internal` and `Filter` private to their modules while preserving all public signatures and documentation.

**Verification.** Compare ordered keys and distance bits across all six search methods on a live index and a captured `VecDexReadView`, then mutate the live index and confirm the earlier view still returns the captured snapshot results while preserving filter visit caps and raw-filter key-decode avoidance. [Visit-bound test](../../strata/src/vecdex/test.rs#L410) · [Snapshot behavior](../../strata/src/vecdex/test.rs#L2140) · [Raw-filter decode counts](../../strata/src/vecdex/test.rs#L2247) · [Six-variant live/view parity](../../strata/src/vecdex/test.rs#L3018)

## Test and benchmark support

| Area | Implemented change | Behavior verified |
| --- | --- | --- |
| Benchmark memory budgets | Replaced the duplicate `benches/units/legacy_budget.rs` files and the unused `units` re-exports with one shared [`tools/dev/legacy_budget.rs`](../../tools/dev/legacy_budget.rs) module included directly by all seven budget-configured benchmark roots (`core/benches/basic.rs` and `strata/benches/{basic,slotdex,slotdex_batch,trie_bench,vecdex,versioned}.rs`), and updated [`docs/audit.md`](../audit.md) accordingly. | Wired [`tools/dev/legacy_budget.rs`](../../tools/dev/legacy_budget.rs) into [`core/tests/configure_test.rs`](../../core/tests/configure_test.rs) to test the `VSDB_MEM_BUDGET_MB` child-process override, `/proc/meminfo` and hierarchical v1/v2 cgroup parsing, ¾-cgroup derating, and `1 MiB` rounding floor, plus `cargo check --workspace --benches`. |
| Read-only integration tests | Consolidated `helper_base`, `run_helper`, `tree_contents`, and permission toggling into [`tools/dev/read_only.rs`](../../tools/dev/read_only.rs), parameterized by each suite's helper environment variable. Replaced `strata`'s post-order `set_tree_mode` with a shared `ReadOnlyTreeGuard` that tightens permissions post-order (`0o555`/`0o444`) and restores permissions pre-order (`0o755`/`0o644`), including on unwind. | Kept core and typed read-only assertions in [`core/tests/read_only_test.rs`](../../core/tests/read_only_test.rs) and [`strata/tests/read_only_test.rs`](../../strata/tests/read_only_test.rs), comparing relative paths and file bytes before and after read-only open. |

## Implementation and validation

Each numbered change lands in its own atomic commit, with branch-head caching separated from page recounting. Run every `cargo test` command with an isolated `VSDB_BASE_DIR` scratch directory as required by the [build and test policy](../../AGENTS.md#build--test).

| Change | Focused commands from the workspace root |
| --- | --- |
| 1. Raw guards | `cargo test -p vsdb_core --lib guards_` and `cargo test -p vsdb_core --lib guard_created_while_unwinding_still_writes` |
| 2. Metadata restore | `cargo test -p vsdb --lib from_meta`, `cargo test -p vsdb --lib restore_rejects_missing_value_row`, `cargo test -p vsdb --lib test_meta_restore_with_data`, and `cargo test -p vsdb --test typed_handle_identity_test` |
| 3. Branch-head cache | `cargo test -p vsdb --lib branch_head_cache_policy` and `cargo test -p vsdb --lib error_branch_not_found` |
| 4. Page recount | `cargo test -p vsdb --lib recount` and `cargo test -p vsdb --lib count_nodes_with_` |
| 5. VecDex queries | `cargo test -p vsdb --lib vecdex::` |
| 6. Test and benchmark support | `cargo test -p vsdb_core --test configure_test legacy_budget`, `cargo test -p vsdb_core --test read_only_test`, `cargo test -p vsdb --test read_only_test`, and `cargo check --workspace --benches` |

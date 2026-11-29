# Proposal to reduce duplicated storage logic in VSDB

**Draft for review.** Start by reusing the existing write-back guard type in `vsdb_core` and the checked metadata loader in `vsdb`. The most consequential duplication is the B+ tree page recount. Give that change its own review because the counts determine when a page can be reclaimed.

The baseline is `dd0a9ab97f77`. The inventory covered 154 tracked Rust files across both crates and the evaluation drivers. These comprise 85 library-source files, 39 integration-test files, 21 benchmark files, and nine evaluation files. Matching runs of code after whitespace and line-comment removal supplied candidates. The findings below come from inspecting the implementations, callers, and tests. The proposals concern internal code organization. No performance measurements were taken.

## 1. Construct raw-map write-back guards in one place

`MapxIterMut::next` and `next_back` independently assemble the same `ValueIterMut`. Both clone the namespace, capture the map prefix, clone the returned key for the guard, move the value, set the initial dirty bit to false, and record the current unwind state. A third constructor in `Mapx::value_slot_with_prefix` assembles the same fields for point edits, with a caller-supplied dirty bit. `ValueIterMut` is already a type alias for `ValueMut`. [Point-edit construction](../../core/src/common/engine/mod.rs#L378) · [Forward and reverse iteration](../../core/src/common/engine/mod.rs#L843) · [Type alias and write-back](../../core/src/common/engine/mod.rs#L930)

Put field initialization in a private `ValueMut` constructor. Give it the namespace, prefix, owned key and value, and initial dirty bit. The iterator can then share the small step that turns an owned row into a key and guard. Preserve the iterator item's existing lifetime so callers can retain a guard across subsequent steps. Point-edit callers must still control whether a newly created guard starts dirty.

**Verification.** Hold a forward and a reverse guard at the same time, edit different keys, then check the values after both guards drop. Reading a clean guard should perform no write. An edit interrupted by a panic must be discarded, while a guard created during unwinding can still commit a subsequent edit. Existing panic coverage exercises forward iteration. Add the reverse case if the refactor touches it. [Drop and dirty-bit handling](../../core/src/common/engine/mod.rs#L905) · [Unwind tests](../../core/src/basic/mapx_raw/test.rs#L407)

## 2. Reuse the checked metadata loader for SlotDex and Orphan

`SlotDex::from_meta` and `Orphan::from_meta` both normalize an instance ID, read the metadata as a `Vec<u8>`, and parse a typed prefix frame against that ID. Other collections already call `load_instance_meta_checked`, which reads the file, decodes the frame from a borrowed slice, rejects trailing bytes, validates the requested identity before opening the frame, and checks the resulting handle's identity. VecDex shows how a collection supplies its own opener. [SlotDex restore](../../strata/src/slotdex/mod.rs#L549) · [Orphan restore](../../strata/src/basic/orphan/mod.rs#L216) · [Checked loader](../../strata/src/common/mod.rs#L145) · [VecDex caller](../../strata/src/vecdex/mod.rs#L850)

Route SlotDex through the checked loader with its existing `open_frame`. For Orphan, extract the empty-key row check into a private frame opener shared by `Deserialize` and `from_meta`. Put it in an unconstrained `impl<T>` so deserialization keeps its existing type bounds. Both collections retain their own checks on the underlying rows. [SlotDex frame opener](../../strata/src/slotdex/mod.rs#L381) · [Orphan deserialization](../../strata/src/basic/orphan/mod.rs#L59)

**Verification.** Restore existing metadata in the default and a named namespace. Exercise a wrong type, a valid frame copied to the wrong instance ID, and a trailing byte. For Orphan, remove the empty-key value and check that `from_meta` returns `VsdbError::Corrupt`. For SlotDex, verify the restored rows and total. Keep the serialized frame and the public error classifications compatible. [Orphan restore tests](../../strata/src/basic/orphan/test.rs#L85) · [SlotDex restore tests](../../strata/src/slotdex/test.rs#L902) · [Typed restore error checks](../../strata/tests/typed_handle_identity_test.rs#L206)

## 3. Give the B+ tree one branch-head cache policy

`resolve_branch_raw` and `resolve_branch_reader` have the same cache policy. If the reference state is healthy, a cached head returns immediately. Otherwise they read the branch's HEAD row, decode it, and report `BranchNotFound` when absent. They cache a successful read only while the state is healthy. The difference is the source of the row, either a `MapxRaw` or a `MapxRawReader`. [Raw-map lookup](../../strata/src/basic/persistent_btree/mod.rs#L393) · [Reader lookup](../../strata/src/basic/persistent_btree/mod.rs#L412) · [Versioned reader caller](../../strata/src/versioned/read.rs#L220)

Move the cache lookup, missing-branch error, and cache fill into one private method that accepts a lazy row-loading closure. Keep the two adapters short and let each capture its existing read handle. The loader should run only after the cache decision. In the poisoned state it must always consult storage and leave the cache empty.

**Verification.** Exercise both adapters on a warm hit, a missing branch, and a poisoned cache. Count loader calls in a focused test to distinguish a warm hit from a reload returning the same head. Preserve storage and decode errors, as well as the branch ID in the missing-branch error. [Cache invalidation](../../strata/src/basic/persistent_btree/mod.rs#L374) · [Missing-branch test](../../strata/src/versioned/test.rs#L4000)

## 4. Share the page recount while preserving snapshot and lock boundaries

`PersistentBTree::count_nodes` and `count_nodes_in_view` each walk a stack of page IDs and owner counts. Both skip `EMPTY_ROOT`, add owners with checked arithmetic for an already-seen page, and decode a newly seen page's children once. Both report a missing reachable page as corruption. Their storage reads differ. The first reads from the tree's raw map. The second reads every page from a captured view and can make a second pass for pinned roots after verifying the runtime epoch. [Live-map walker](../../strata/src/basic/persistent_btree/mod.rs#L1770) · [Captured-view walker](../../strata/src/basic/persistent_btree/persist.rs#L723) · [Epoch check and pinned roots](../../strata/src/basic/persistent_btree/persist.rs#L663)

Extract a private traversal that accepts the existing counts map, weighted roots, and a closure to load the children of one page. Keep root selection, view creation, epoch checks, and installation of counts at the current call sites. Reuse `checked_edges` in the adapters. In particular, if two roots reach one shared page, the page receives two incoming references but its children are expanded once. Expanding it twice would overcount its descendants. [Page validation](../../strata/src/basic/persistent_btree/mod.rs#L1760) · [Live snapshot pins during recount](../../strata/src/basic/persistent_btree/mod.rs#L1804)

**Verification.** Use a small graph with two roots sharing an internal page and a pinned root with multiple owners. Assert the page and descendant counts independently and count how often the loader reads each page. Check missing pages and overflow separately. Run the existing late-reader and snapshot-lease tests to verify that a recount started before a writer update cannot replace the newer runtime state or reclaim a pinned page. [Late-reader recount](../../strata/src/basic/persistent_btree/test.rs#L1922) · [Snapshot leases across recounts](../../strata/src/versioned/test.rs#L4649)

## 5. Delegate VecDex search options to the captured view

Six search entry points on `VecDex` and six on `VecDexReadView` translate the same public arguments into an optional beam width and either a typed or raw filter. The graph search itself is already shared. The live index's private `search_internal` creates one read view and immediately delegates to it. [Live-index methods](../../strata/src/vecdex/mod.rs#L1171) · [Live-index delegation](../../strata/src/vecdex/mod.rs#L1271) · [Captured-view methods](../../strata/src/vecdex/reader.rs#L81)

Have each live-index method call its namesake on `self.read_view()`. For example, `search_ef_with_raw_filter` forwards the query, result count, beam width, and predicate directly. Only the view then needs to know how these arguments map to the internal search. This removes the live index's private forwarding method and preserves the documentation and signatures on both public types.

**Verification.** For all six variants, compare ordered keys and distances from a live index and a view captured at the same state. After a write, the earlier view must still search the captured state. Preserve the existing limit on predicate visits and the raw-filter behavior that avoids decoding rejected keys. [Visit-bound test](../../strata/src/vecdex/test.rs#L410) · [Snapshot behavior](../../strata/src/vecdex/test.rs#L2140) · [Raw-filter decode counts](../../strata/src/vecdex/test.rs#L2247)

## Test and benchmark support

| Candidate | Proposed change | Behavior to verify |
| --- | --- | --- |
| Benchmark memory budgets | The two crates carry byte-identical, 147-line copies of `legacy_budget.rs`. Keep one workspace benchmark-support module and point both crates' benchmark targets to it, including the targets that currently include the file directly. | Preserve the explicit `VSDB_MEM_BUDGET_MB` override, platform fallbacks, cgroup adjustment, and integer rounding. Compile all benchmark targets. [Core copy](../../core/benches/units/legacy_budget.rs) · [Strata copy](../../strata/benches/units/legacy_budget.rs) · [Direct inclusion by SlotDex](../../strata/benches/slotdex.rs#L182) |
| Read-only integration tests | Share the subprocess launcher and directory-content snapshot helper. Pass the helper environment-variable name from each binary so child processes still select their own fixtures. | Keep core and typed assertions in their suites. Check that both suites compare relative filenames and file contents before and after opening a read-only store. Leave permission traversal local because the suites restore directory permissions in different orders. [Core harness](../../core/tests/read_only_test.rs#L16) · [Strata harness](../../strata/tests/read_only_test.rs#L36) |

## Implementation and validation

Land each numbered change independently. Start with guard construction and metadata loading. Review the branch-cache change separately from the recount so any difference in page reachability can be traced to the traversal change. The VecDex and development-tool changes can proceed independently. Use an isolated `VSDB_BASE_DIR` for each test run as described in the repository instructions. [Test setup](../../AGENTS.md#build--test)

| Change | Focused commands from the workspace root |
| --- | --- |
| Raw guards | `cargo test -p vsdb_core --lib guards_discard_edits_interrupted_by_panic` and `cargo test -p vsdb_core --lib guard_created_while_unwinding_still_writes` |
| Metadata restore | `cargo test -p vsdb --lib from_meta`, `cargo test -p vsdb --lib test_meta_restore_with_data`, and `cargo test -p vsdb --test typed_handle_identity_test` |
| Branch-head lookup and recount | `cargo test -p vsdb --lib error_branch_not_found`, `cargo test -p vsdb --lib recount`, and the focused loader and shared-page tests described above |
| VecDex queries | `cargo test -p vsdb --lib vecdex::` |
| Development support | `cargo test -p vsdb_core --test read_only_test`, `cargo test -p vsdb --test read_only_test`, and `cargo check --workspace --benches` |

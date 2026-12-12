# B+ Tree Review Patterns

[B+ tree implementation](../../../strata/src/basic/persistent_btree)

**Arch:** `#![forbid(unsafe_code)]`; `B = 16` (`MAX_KEYS = 32`); slotted `NodeView` (`0x18` leaf, `0x19` internal); 2-bit `CLASS_MASK` (`0` internal, `LEAF`, `BLOB_LEAF`, `BLOB`). `[0x10 | id_be]` stores slotted pages and `[0x12 | id_be]` stores separated `> 1024 B` blobs; standalone ceiling at `[9]` (checked by scanning the unallocated serial range in each of the four classes). `pending` write buffer: public mutators flush before return; `bulk_load` and large `VerMap` builds flush intermediate chunks (`[0x06]` `STAGE` in `VerMap`) — root never escapes while referenced nodes are buffered.

## Invariants

**BT1 COW** — every mutate path allocates a new `NodeId` up to root; no write to an existing ID.

**BT2 Order** — in-node strictly increasing; parent-child `child[i] < key[i] ≤ child[i+1]`.

**BT3 Occupancy** — non-root `B..=2B` keys; internal children = `keys + 1`; root min exempt (`len == 0` allowed only on transient pre-`shrink_root` pending nodes, rejected by `verify_pages`).

**BT4 Sharing & `BLOB_LEAF` edges** — versions share unchanged subtrees and `[0x12]` `BLOB` objects (`BLOB_LEAF` outgoing `BLOB` IDs are tracked in `RefState.edges` alongside `Internal` children; avoid re-allocating unchanged sibling blobs on leaf COW or materializing sibling blobs just to read `NodeView::len`).

**BT5 Reclaim & recount** — `release_node` ref-0 cascade lazy-deletes (standalone) or batches removal (`VerMap`); `finish_ref_counts` propagates `Err(VsdbError::Corrupt)` via `?` (never `.expect`) on corrupt pinned/ancillary pages; live set = **all** commit roots + branch `dirty_root`s + runtime snapshot leases (`refs.pins`).

**BT6 pending** — empty between ops; `object()` prefers `pending`; `discard_node` acts on ref-0 only and must drop outgoing pending `[0x12]` `BLOB` children even on cold (`!refs.ready`) restored standalone trees (`pending_bytes` kept exact).

**BT7 Diff** — skip a front pair only when both are the **same NodeId** (identical key
set); otherwise expand the taller side (height hints affect speed only); entries compare
key-wise. Shared NodeIds enable pruning; independently built equal-content
trees may require a full walk. Delta-sized cost depends on structural sharing;
results must equal a full-scan diff.

**BT8 Merge replay** — apply the union of the source deltas to the target.
Each step acquires the new root and releases the previous intermediate. The
caller retains the target. A newly built result root is unowned. On cold standalone
trees, reclaim superseded pages allocated by the merge, including pages flushed
in earlier chunks. Preserve shared subtrees and every pre-merge root.

**BT9 Retired roots** — a shared version store writes retirement markers before releasing its prior owners. Last-pin release queues object keys and marker removal for the next batch. Standalone pools retain their lazy-delete behavior.

**BT10 Reader ownership** — capture the published root and acquire its pin under the
shared ref lock; the snapshot and derived iterators share one owned lease. Last drop
cascades through the same deferred queue. Recount holds the lock through pin seeding,
sweep and count replacement; each independent lease adds one root reference.
A recount of poisoned state counts its view outside the lock and installs only
if no other installation or poisoning happened since it began. Deep
copies exclude source leases; VerMap then recounts its copied persistent roots.

**BT11 Internal page cache** — `TreeRuntime` shares a byte-bounded, eight-shard clock
cache across handles to one tree. Pending pages take precedence. Cache only
committed internal pages that have at least one key and whose class and
descending child serials validate. Before a structural edit consumes a page,
every child or blob edge must also exist in the tracked reference map; a
published edge outside that map is corruption and must not be used for an
edit. Check eviction on reclamation and isolation across trees with
overlapping node IDs.

**BT12 Fallible leased reads** — Trace `WorkingEdit::get` on an overlay
miss through `RootLease::try_get_with`. `EMPTY_ROOT` or an absent user key
yields `None`. A referenced page must exist, have at least one slot, and
match the class derived by `NodeView::validated_class`. Check inline
versus external-blob leaves, slot bounds, missing blobs and descending
child serials. A corrupt row must return an error from the edit callback
without publishing edits already staged. Test the panic-based standalone
API against its own contract. [Tree lookup](../../../strata/src/basic/persistent_btree/mod.rs) · [Working-root corruption fixtures](../../../strata/src/versioned/test.rs)

## Boundary cases

- Round-trip page encodings and exercise empty and single-entry trees.
- At a leaf split, the right leaf keeps its first key and the parent copies
  it as a separator. At an internal split, the promoted separator belongs to
  the parent. After deletion, the separator may be smaller than the right
  subtree's minimum.
- After a sequence of removals, exercise borrowing from each side and merging
  when neither sibling can lend a key. Check order and occupancy afterward.
- Compare diffs and merges with a full-scan reference and compare reference
  counts with a recount. Verify the publication fence before a deferred
  owner can be reclaimed.

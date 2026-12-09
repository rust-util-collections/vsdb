# DagMap parent overlays

Each `DagMap<K, V>` node has at most one parent. Reads walk from the node
to its ancestors and return the first local override, reading the whole
lineage from one committed engine snapshot. Removing a key in a
child masks the inherited value. A parent keeps its own value until a prune
folds changes back into it. `DagMapRawKey<V>` uses byte keys, and `DagMapRaw`
uses bytes for both keys and values. Empty byte strings and unit values
round-trip.

## Override an inherited value

```rust
use vsdb::DagMap;

let mut prices = DagMap::<u32, u64>::new(None);
prices.insert(&1, &10);
let mut sale = DagMap::new(Some(&mut prices));
assert_eq!(sale.get(&1), Some(10));

sale.insert(&1, &8);
assert_eq!(prices.get(&1), Some(10));
let root = sale.prune().unwrap();
assert_eq!(root.get(&1), Some(8));
```

## Pruning and recovery

Serialize structural changes to each connected graph. Each node owns a raw
map on the root's shard. Creating a child publishes its owner record and the
parent's edge and next edge ID in one batch.

`is_dead()` reports whether a node has no parent, children or live local
entries. It reads `NodeMeta`, the child-edge rows, the local value rows and
the owner registry edge from one committed snapshot, so concurrent
structural and value writes cannot combine states that never existed
together. A `Clearing` node is not dead while the authenticated owner registry
edge still links it, whichever state the owner is in.

`prune()` consumes the selected node (the head) and returns the surviving
root. It removes ancestor side branches, folds the path from root to head,
reparents the head's surviving children and clears consumed nodes. One batch
publishes the fold, the reparented children and the clearing markers.
A successful prune fences the shard's WAL.

Save or serialize the head before pruning if the application needs to retry.
After an interruption, restore that head and call `prune()` again to finish
cleanup. Exclude every concurrent writer through aliases of the graph for the
duration of a copy, including ordinary value writes: the clone's discovery
walk and per-node row capture happen at different times. To make an
independent copy of the connected graph, use `clone()`, or use
`clone_in(&namespace)` for another namespace. The copy preserves each
parent's child tokens.
[Co-located writes](../../docs/storage.md#batch-visibility-and-durability)

## Saved handle views

One node can be saved through several views: `DagMapRaw`, `DagMapRawKey<V>` and
`DagMap<K, V>`. Each view has a distinct typed-handle envelope. The first save
for a node keeps the primary metadata path; a later view of the same node
writes a type-tagged sidecar, so all saved views remain restorable by the same
instance ID. Restoring a view prefers its sidecar and falls back to the primary
file when that sidecar is absent, which keeps earlier primary-only metadata
readable. Once a view has a sidecar, saving that view again rewrites the
sidecar rather than the primary, so repeating a save repairs the file that
restoring the view selects. The requested type, strict end-of-file, namespace
and map ID are all checked before the node is opened; a damaged or mismatched
sidecar is an error, not a silent fallback to another view.

`DagMap<K, V>::update` checks write capability before it encodes the key or
runs the edit callback. A read-only handle therefore returns
`VsdbError::ReadOnly` without invoking either.

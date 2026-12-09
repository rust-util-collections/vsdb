# VecDex vector search

VecDex stores vectors, their keys and a hierarchical navigable small world
(HNSW) search graph in one shard. Search returns up to `k` key-distance
pairs, ordered by increasing distance. Choose `VecDex<K, D, S>` for a
compile-time metric or `VecDexDyn<K, S>` for a runtime-selected metric.
The scalar type `S` defaults to `f32`.

## Quick start

```rust
use vsdb::{HnswConfig, VecDexCosine};

fn main() -> vsdb::Result<()> {
    let config = HnswConfig { dim: 2, ..Default::default() };
    let mut directions = VecDexCosine::<String>::new(config)?;
    directions.insert(&"east".into(), &[1.0, 0.0])?;
    directions.insert(&"north".into(), &[0.0, 1.0])?;

    let nearest = directions.search(&[0.9, 0.1], 1)?;
    assert_eq!(nearest[0].0, "east");
    Ok(())
}
```

## API reference

| Task | Methods |
| --- | --- |
| Create an index | `new(config)` uses the ambient namespace. `new_in(ns, config)` selects a namespace. Use `new_with_metric` or `new_with_metric_in` to supply a metric value. |
| Modify vectors | `insert` adds or replaces a key, `insert_batch` groups writes, and `remove` returns whether it removed a key. `clear` empties the index. |
| Look up or count | `get` returns an optional vector and panics on a corrupt mapping; `try_get` returns `Ok(None)` only for an absent key and `VsdbError::Corrupt` when a live mapping lacks a valid vector. Use `contains_key`, `keys`, `iter`, `len` and `is_empty` for membership, scans and counts. |
| Search | `search(query, k)` uses the stored beam width. `search_ef(query, k, ef)` overrides it for one call. Both have typed and raw-key filter variants. |
| Capture a read sequence | `reader()` shares the graph. Call `read_view()` on the index or a reader to reuse one snapshot across queries. |
| Retain or copy the graph | `save_meta` saves the handle and returns its `InstanceId`. `from_meta` reopens it in the owning namespace. `clone_in` deep-copies it into a selected namespace. |
| Tune or rebuild | `set_ef_search` persists the default search width. `compact` rebuilds the graph from live vectors. |

### Batch writes and recovery

Vectors and queries must have the configured dimension and contain only
finite components. `K` uses the explicit `KeyEnDe` codec; application key
types opt in with `vsdb::impl_canonical_key!(K)`.
`insert_batch` validates all input vectors and key encodings first, keeps
the last occurrence of each equal key without retaining encoded keys across
chunks, and publishes up to 64 surviving keys per shard batch. Distinct keys
whose encodings are identical are rejected during preflight, before the first
chunk commits, instead of collapsing to one row. If a later chunk fails,
earlier successful chunks remain committed. For power-loss durability after successful writes, call
`index.namespace().try_sync_wal()`. [WAL fences and error outcomes](../../docs/storage.md#batch-visibility-and-durability)

If a stored adjacency row contains a truncated ID or an ID beyond the
previously allocated range, the mutation returns an error before publishing
that chunk. New edges in the chunk may refer to its newly allocated nodes.
Before replacing a graph, `compact()` validates the vectors, live count and
both key mappings. A missing reverse mapping returns `VsdbError::Corrupt`
and preserves the previously readable vectors.

## Configuration

| Field | Default | Meaning and limits |
| --- | ---: | --- |
| `dim` | 0 | Set to the vector length before creating the index. Creation accepts 1 through the largest dimension whose encoded row fits one storage entry: `dim × size_of::<S>() + prefix + 9` bytes must not exceed `vsdb_core::MAX_WRITE_ENTRY_SIZE`. For `f32` that is 16,777,193 and for `f64` 8,388,596. |
| `m` | 16 | Maximum neighbors per node on upper layers. Must be at least 2. |
| `m_max0` | 32 | Maximum neighbors at the base layer. Must be at least `m`. |
| `ef_construction` | 200 | Beam width when adding a node. Must be positive. |
| `ef_search` | 50 | Default query beam width. A search uses at least `k` slots in the beam. |

### Tuning guide

Measure recall against an exact search on representative vectors. A wider
search beam can improve recall at the cost of more distance evaluations.
Larger neighbor limits can increase graph size, and a wider construction
beam increases build work.

If traversal exhausts a component before filling the beam, search resumes
from unvisited live nodes. An unfiltered beam at least as large as `len()`
visits every vector, including in disconnected graphs written by earlier
versions. Smaller beams can return approximate results.

## Distance metrics

| Metric | Formula | When to use |
|--------|---------|-------------|
| `L2` | `sum((a-b)^2)` | Squared Euclidean distance |
| `Cosine` | `1 - cos(a,b)` | Angular similarity (a zero vector has distance 1) |
| `InnerProduct` | `-(a . b)` | Maximum inner product search |

### Type aliases

The crate exports `VecDexL2<K>` and `VecDexCosine<K>` for `f32` vectors.
`VecDexL2F64<K>` and `VecDexCosineF64<K>` select `f64`. Implement
`DistanceMetric<S>` to supply a custom metric.

`new_in` validates the configuration and checks process writability before
evaluating the metric's `Default`, then evaluates it inside the selected
namespace. Both `new_in` and `new_with_metric_in` serialize the metric schema
inside that same scope. A custom metric that creates collections or calls
`Namespace::current()` while defaulting or serializing therefore observes the
index's namespace. `new` performs the same configuration and writability
checks before resolving the ambient namespace and evaluating `Default`.
The serialized metric schema and its 9-byte binding are immutable after
creation. Handle serialization (`save_meta`, postcard and `Clone`) and
`clone_in` reuse that binding and never re-run the metric serializer, so they
do not depend on the ambient scope. Restoring (`from_meta`, postcard)
deserializes the persisted metric parameters inside the restored handle's
owning namespace. `clone_in` preserves the source metric parameters even when
the destination namespace differs; a subsequent clone of that copy continues
to carry them.

A cross-namespace copy is restorable only when its metric parameters can be
decoded in the destination namespace. `clone_in` succeeds without decoding
them, so a namespace-scoped custom metric (one whose deserializer rejects
other namespaces) copies and serves reads but fails to reopen with
`VsdbError::Encoding`. Use a metric whose parameter encoding is portable when
the copy must be saved and reopened elsewhere.

Creation-time row-size validation applies only to new indexes. A historical
schema with an oversized dimension still restores as an empty index with its
original `InstanceId`; inserting vectors into it remains impossible because a
row cannot fit, and no data at that size can have been written.

### Runtime metric selection

```rust
use vsdb::{HnswConfig, MetricKind, VecDexDyn};

fn create_index(metric: MetricKind) -> vsdb::Result<VecDexDyn<u64>> {
    let config = HnswConfig { dim: 2, ..Default::default() };
    VecDexDyn::new_with_metric(metric, config)
}

let index = create_index(MetricKind::Cosine).unwrap();
assert_eq!(index.metric(), MetricKind::Cosine);
```

`VecDexDyn<K, S>` is an alias for `VecDex<K, MetricKind, S>`. Search dispatches
once on the stored metric and uses one reusable vector buffer across visited
nodes. Custom parameterized metrics implement `distance(&self, a, b)` and
provide a deterministic serde encoding for their parameters.

### Migration settings

A migration export records the index's dimension, distance metric and metric
parameters, and the HNSW configuration including the live `ef_search`, even
when the index is empty. `VecDex::config()` returns the construction settings
with the current search beam (including updates made through
`set_ef_search`), and `VecDex::metric()` returns the metric value. Construct
the destination with the exported settings instead of defaults, then insert
the exported vectors; an empty destination still needs the exported dimension
and settings to keep its identity.

## Filtered search

`search_with_filter` evaluates the predicate during traversal. Nodes whose
keys fail the predicate can lead to other nodes. Only matching keys enter
the result set. Each search uses one snapshot. If a stored row or engine
read fails, search returns an error. A predicate with side effects may
already have run on some candidates.

```rust
use vsdb::{HnswConfig, VecDexCosine};

fn main() -> vsdb::Result<()> {
    let config = HnswConfig { dim: 2, ..Default::default() };
    let mut index = VecDexCosine::<String>::new(config)?;
    index.insert(&"draft/map".into(), &[1.0, 0.0])?;
    index.insert(&"public/map".into(), &[0.9, 0.1])?;

    let hits = index.search_with_filter(&[1.0, 0.0], 1, |key| {
        key.starts_with("public/")
    })?;
    assert_eq!(hits[0].0, "public/map");
    Ok(())
}
```

The search keeps expanding until it holds `max(ef, k)` passing candidates
and every remaining frontier node is farther than the worst of them, so a
selective predicate can require visiting more nodes. An exhausted component
resumes from unvisited live nodes, with restart candidates counting toward
the same visit cap. The filtered base-layer traversal visits at most
`max(64 × max(ef, k), 4096)` distinct node IDs. The unfiltered descent
through upper layers happens first. The search can return fewer than
`k` matches even if more matching keys exist. Use an exact scan when every
matching vector must be considered.

For predicates over the stored representation, `search_with_raw_filter` and
`search_ef_with_raw_filter` receive the bytes produced by `K::encode_key`.
Only the winning keys need decoding. With postcard, a string's length comes
before its contents and integers use varints. For a string prefix such as
`"public/"`, the typed predicate above compares the decoded text directly.

## Storage architecture

The graph and its configuration occupy one `MapxRaw` prefix. The first byte
of each local key identifies the row type.

```text
VecDex<K, D, S = f32>
  [0x00 | node_id BE]          -> IEEE-754 f32/f64 components, little endian
  [0x01 | layer | node_id BE]  -> neighbor ids (packed u64 LE)
  [0x02 | key bytes]           -> node_id (u64 LE)
  [0x03 | node_id BE]          -> user key bytes
  [0x04 | node_id BE]          -> node max layer
  [0x05]                       -> 34-byte graph state
  [0x06]                       -> immutable creation config, scalar and metric
```

A `VSTYPE04` handle carries a nine-byte extension containing layout version 2
and the first eight bytes of Keccak256 of the schema row. Opening the handle
checks this binding, then decodes the dimension, construction settings, scalar
type and metric parameters from the stored schema.

Each mutation or bulk-insert chunk stages related rows in one atomic batch.
Node IDs increase across clear, compaction and key replacement. A point
lookup reads the key mapping and immutable vector from one committed
snapshot. An absent mapping returns `None`; a live mapping whose vector row
is missing or has the wrong width is reported as `VsdbError::Corrupt` by
`try_get` (and panics in `get`). Traversals capture the graph at one engine
sequence number.
Construction caches at most 32 MiB of decoded vectors per transaction.
Compaction still stages the full replacement graph in memory.

## Thread safety

A `VecDex` is `Send + Sync` when its generic parameters permit it. To keep
writing while a snapshot is in use, capture the view through an independent
`reader()`. Serialize writes through all handles to the same index, including
separately restored handles. Each mutation or batch chunk reloads the committed
graph state. Cloning a mutable index deep-copies the graph to a fresh prefix.

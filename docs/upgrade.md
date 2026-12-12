# Upgrade an existing universe

This page covers the v18 → v19 in-place upgrade and the v19 → v20 codec
migration. A universe consists of the base directory and all registered
namespace roots. For an upgrade, also keep the application records that
identify collections, such as saved `InstanceId` values and serialized
handles.

## Upgrade from v18 to v19

A v19 binary opens a native v18 universe in place. The v19 → v20 section
below requires a fresh-store export and import instead.

| Existing data | Path to v19 |
| --- | --- |
| Native v18 collections on MMDB format 5 | Open in place using the procedure below. |
| v18 development collections on MMDB v4 shards | Stage the shards in v5 format using the v18 converter. Verify the existing handles against the converted data, then open it with v19. |
| v17 collections on MMDB v4 shards | Use the v18 converter to stage the shards **and** convert the affected collection layouts and application handles. Verify the resulting v18 universe before opening it with v19. |

Both conversion paths use the converter on the v18 maintenance branch.
[v18 offline migration guide](https://github.com/rust-util-collections/vsdb/blob/v18/migration/README.md)

## Open a native v18 universe in place

1. Stop the processes using the universe. Back up the base, every explicit
   namespace root and the matching application records from the same stopped
   dataset. Derived namespace roots are already inside the base.
2. Update the application to v19. Configure the same base directory before
   opening a collection. Explicit namespace paths in the registry must still
   resolve to their data. [Process configuration](../core/docs/api.md#configure-the-universe) · [Namespace paths](namespaces.md#directory-layout-and-recovery)
3. Restore collections with their original types and saved IDs or serialized
   handles. Check representative application queries before resuming writes.
   The universe identity, shard counts, collection prefixes and handle
   encodings carry over.

To roll back, restore all backed-up directories and
application records together. Writes accepted after the backup need to be
reconciled separately.

### VecDex dimensions

`VecDex::new*` rejects a dimension whose encoded vector row exceeds
`MAX_WRITE_ENTRY_SIZE`; for `f32` the limit is 16,777,193 and for `f64`
8,388,596. The check applies to creation only. `VecDex::from_meta` still
restores a historical empty index whose dimension exceeds the bound and keeps
its original `InstanceId`, so existing handles remain valid. Reading such an
index works, but adding a vector whose row does not fit fails. Rejecting those
handles on restore would require an explicit compatibility decision.

## Upgrade from v19 to v20

Version 20 replaces the blanket serde codecs. It is a **public-API and
on-disk compatibility break** for application-defined types and for the bare
`SocketAddr` and `PathBuf` codecs. v20 hard-rejects incompatible saved
metadata and serialized handles; it does not reinterpret them. There is no
automatic migration: export with the v19 binary and import into a fresh v20
root.

### What changed

| Data or type | v20 behavior |
| --- | --- |
| Supported scalars, `String`, byte buffers, fixed arrays (0–32), `Option`, `Vec`, `RefCell`, collection handles | Bytes and handles are unchanged; existing rows remain readable. |
| `SocketAddr` / `SocketAddrV6` keys or values | Bare forms are excluded. Use `vsdb::SocketAddrKey` and `vsdb::SocketAddrValue`, which encode the complete IPv4 or IPv6 address including `flowinfo` and `scope_id`. Bare `SocketAddrV4` has no scoped fields and keeps its v19 bytes in both roles. |
| `PathBuf` keys | Bare form is excluded. Use `vsdb::CanonicalPath`; equal spellings such as `a/b` and `a//b` produce the same bytes, and non-UTF-8 paths are rejected. |
| `PathBuf` values | Bare form is excluded. A value must preserve its original spelling; store the spelling as `String`/`Vec<u8>` in an application type instead. |
| `SocketAddrKey`, `SocketAddrValue`, `CanonicalPath` in containers | `Vec`, `Option`, `Box`, fixed arrays (0–32) and opt-in application structs accept the newtypes; the container adds its usual postcard framing around a deterministic element encoding. Bare excluded forms stay excluded through nesting. |
| `RangeInclusive` | Excluded from both roles. An exhausted range loses its empty state in serde (`255..=255` exhausted and fresh `0..=255` share `[0, 255]`). Replace ranges with an application type that encodes both bounds and the state you need. |
| `serde_json::Value` | Excluded from both roles. `Bool(false)` and numeric zero share `[0]`, and postcard cannot decode a self-describing JSON value. Store a typed application struct, or a serialized document as `String`/`Vec<u8>`. |
| Application serde types | A serde derive alone is not a codec. Opt keys in with `vsdb::impl_canonical_key!(T)` and values in with `vsdb::impl_lossless_value!(T)`. |

Saved handles remain type-tagged and namespace-aware. The tag hashes the
module-qualified Rust type name, so a v19 handle for a bare `SocketAddrV6` or
`PathBuf` key/value cannot open as the v20 newtype (and the v19 reader cannot
open the v20 handle). Keep persisted schemas under distinct, stable
module-qualified names.

### Application opt-ins

```rust
#[derive(serde::Serialize, serde::Deserialize, PartialEq, Eq, Hash)]
struct TenantId(u64);
// Canonical keys: equal keys must encode identically, distinct keys must not
// collide, and decode must recover the key exactly.
vsdb::impl_canonical_key!(TenantId);

#[derive(serde::Serialize, serde::Deserialize)]
struct Account {
    balance: u64,
    note: String,
}
// Lossless values: encoding and decoding must round-trip the exact value.
vsdb::impl_lossless_value!(Account);
```

Both macros use postcard and strict end-of-file decoding. An application that
changes the schema of an opted-in type must give it a new, stable
module-qualified name; the tag is an identity check, not a schema
fingerprint.

## Migrate a v19 universe to a fresh v20 root

The safe path is a full export and import. Retain the v19 export and the
backup until the v20 universe has passed verification.

### 1. Stop writers and back up

1. Stop every process writing the universe. Do not restart a v19 writer after
   the export begins.
2. Back up the base directory, every explicit namespace root recorded by the
   application, and the matching application records from the same stopped
   images: saved `InstanceId` values, serialized handles, branch names and
   IDs, and retained commit IDs.

   ```sh
   # Derived namespace roots already live inside the base. Copy each explicit
   # root named by the application registry as well.
   cp -a --reflink=auto "$VSDB_BASE_DIR" /backup/v19-base
   cp -a --reflink=auto /path/to/explicit-ns-root /backup/v19-ns-root
   # Application records: saved IDs, serialized handles, branch/commit IDs.
   cp -a --reflink=auto /path/to/app-records /backup/v19-app-records
   ```

3. Verify the backups open with the v19 binary before continuing. Explicit
   namespace roots are recorded with their original absolute paths, so
   opening a copied base can still read the originals. Verify and export in an
   isolated filesystem (container, chroot or bind mounts) where every
   registered root resolves to its backed-up copy.

### 2. Export with v19

Run the export with the v19 binary against a copy or read-only open of the
backup. Export, per collection, the logical key bytes and value bytes (or a
documented application encoding) plus the collection's identity and
namespace:

```text
export = {
  namespace, collection_kind, collection_id,
  entries: [ { key_bytes, value_bytes, source_spelling? } ],
  nested: [ { parent_row, child_collection_id } ],
  vecdex?: {
    dim, metric, metric_parameters,
    hnsw: { m, m_max0, ef_construction, ef_search },
    vectors: [ { key_bytes, components } ],
  },
}
```

A `VecDex` export always records the dimension, the distance metric with its
parameters, and the HNSW configuration including the live `ef_search`, even
when the index is empty. The creation settings come from the application
journal or the collection's creation record; keep them with the export. (v20
also exposes `VecDex::config()` and `VecDex::metric()`, so a v20 read helper
can read the settings back, but the v19 exporter relies on its own record.)

Use the v19 public API for this step (`MapxRaw` iteration, typed map
iteration, `VerMap::list_branches`/`get_commit`, and the v19
`ValueEnDe`/`KeyEnDe` implementations). `DagMapRaw::child_ids` returns opaque
edge tokens, not child `InstanceId` values, so it cannot enumerate child
stores; walk each node's prefix-1 edges and prefix-2 rows instead (step 5).
The [compatibility harness](../strata/tests/fixtures/codec-compatibility.md)
includes representative v19 bytes and a two-process export and import
rehearsal. Its example handles one DAG root with one child and a VerMap
with two branches. Inventory the full topology of your application separately.

```rust
// Run with the v19 binary against the backup. The record type and its JSON
// encoding are application code.
vsdb::vsdb_configure(vsdb::VsdbOptions::read_only("/backup/v19-base"))?;
// `MapxRaw::from_meta` accepts only a raw-map (`VSMAPX02`) handle. A typed
// `save_meta` writes a `VSTYPE04` frame and is rejected here with
// `invalid raw map handle`. Keep the `InstanceId` that `save_meta` returned
// in the application records, or read `map_id` and `ns` from the typed
// handle payload (after its 8-byte `VSTYPE04` magic and 8-byte type tag),
// then build the 24-byte raw frame that `from_prefix_meta` expects:
// `b"VSMAPX02"`, `map_id` little-endian, `ns` little-endian. This keeps
// values the typed iterator cannot decode (for example `serde_json::Value`)
// as original row bytes.
let id = instance_id_from_application_records();
let mut frame = [0u8; 24];
frame[..8].copy_from_slice(b"VSMAPX02");
frame[8..16].copy_from_slice(&id.map_id.to_le_bytes());
frame[16..24].copy_from_slice(&id.ns.unwrap_or_default().to_le_bytes());
let map = vsdb::MapxRaw::from_prefix_meta(&frame)?;
for (key, value) in map.iter() {
    export.push(Record { key: key.to_vec(), value: value.to_vec() });
}
std::fs::write("/backup/export.json", serde_json::to_vec(&export)?)?;
```

### 3. Validate and resolve conflicts before any write

1. Decode every exported record with its **v19 source codec** while the
   destination is still empty, then encode the recovered logical key with the
   v20 codec. Do not decode v19 bytes directly with the v20 codec: v19 stored
   paths as length-prefixed postcard bytes, and `CanonicalPath::decode_key`
   can accept those bytes as a different (non-empty) path. Stop on any record
   that does not decode with its source codec.
2. Group rows by destination collection and **canonical key bytes** produced
   by the v20 encoder. For `CanonicalPath`, normalize the recovered logical
   spellings first; several v19 rows can map to one destination key. Keep
   every source spelling and payload for the operator.
3. Resolve each collision explicitly: keep one payload, merge under an
   application rule, or reject the import. Do not write until the resolution
   is recorded.
4. For `DagMap`, preflight the **visible** value of every affected destination
   node, not only its local rows. A child can inherit a parent row that its own
   canonical key then masks: in v19, parent `a/b → 10` plus a child mask on
   `a//b` leaves `a/b` visible from the parent and only `a//b` absent at the
   child. Both spellings collapse to one canonical key in v20, so grouping
   local records per node reports no collision even though the value visible
   at the child disappears. Walk the parent chain with the v19 lookup
   semantics for each affected canonical key and report the node, inherited
   source, local override or mask, and resulting value before writing.
5. Keep raw evidence for values a typed JSON iterator cannot decode. A v19
   `serde_json::Value` row may need the original bytes written to a sidecar
   and handled as opaque application data.

### 4. Import into a fresh v20 root

1. Create a new base directory. Do not point v20 at the v19 base.
2. Configure v20, create each destination collection, and insert the resolved
   records with public operations. Where a parent row stores a collection
   handle (for example `Mapx<u32, Mapx<u32, u32>>`), insert the rebuilt child
   handle itself: its value codec writes the `VSTYPE04` frame, so recording an
   `InstanceId` alone cannot reconstruct the row. Keep the old-to-new ID
   mapping in the application records, and rebuild any application indexes.
3. Recreate each `VecDex` from the exported settings rather than from a
   default configuration: construct it with the exported `dim`, metric (and
   metric parameters) and the exported `m`, `m_max0`, `ef_construction` and
   `ef_search`, then insert the exported vectors. An empty index is recreated
   the same way so its dimension and settings survive with no entries.
4. Record the replacement handles/`InstanceId` values for application
   records.
5. Reopen the fresh universe and compare counts, individual payloads and
   ordered ranges with the export. Compare every keyed VecDex vector, its
   dimension, metric and parameters, and every HNSW setting including
   `ef_search` exactly. Run the exported query and check each returned distance
   against its vector and the exported metric. A bounded approximate search
   can return different neighbors at unequal distances after a valid rebuild;
   check the metric-sensitive nearest neighbor separately with an exhaustive
   distance calculation.

### 5. Rehearse the import before cutover

Rehearse on disposable copies first:

- **Maps:** seed two v19 path rows that canonicalize to one destination key.
  Confirm preflight reports both source records before any destination write,
  then resolve the conflict and verify the reopened count and payload.
- **DagMap:** export the topology and each node's local changes. On the
  backup, a version-pinned read-only helper can enumerate each node's store,
  its prefix-1 edge rows (`[1, edge-big-endian-u64] → child map_id
  little-endian-u64`) to discover child stores and its prefix-2 data rows,
  decoding `[1, payload…]` as a local override and `[0]` as a local deletion
  mask. `child_ids` returns only opaque edge tokens; use the edge rows for
  traversal. Validate node and edge identities, stop if any node, key,
  payload or mask cannot be recovered, recreate parent-child links, then
  replay every override and removal on its original logical node. Rehearse a
  child override and a child deletion mask for a key absent from the parent;
  after reopening, insert the masked key into the parent and confirm the
  parent returns the new value while the child still reports absence.
- **VerMap:** inventory all retained commits, parent relationships, branch
  names and heads, pending edits, and application-held `CommitId`/`BranchId`
  references. Use `list_branches`, `get_commit`, `at(commit)`,
  `snapshot(branch)`, `has_uncommitted` and `diff_uncommitted`. Preflight a
  replay that preserves each retained view and maps every required old ID to
  its new ID; restore committed history before replaying pending writes and
  removals. Stop if the available records cannot establish a view. Rehearse a
  branch whose pending value differs from the retained commit value for the
  same key, and confirm after reopening that the historical value survives
  and the branch edit remains pending. Arrange the destination allocations so
  the imported commit and branch receive IDs different from their source IDs,
  and rewrite persisted application references through those mappings.
- **VecDex:** export the dimension, metric and metric parameters, the HNSW
  configuration including `ef_search`, and every vector; construct the
  destination from those settings. Rehearse a populated index whose exported
  query has a different exhaustive nearest neighbor under a second metric. After
  reopening, compare the dimension, metric, parameters, all HNSW settings
  including `ef_search`, and every keyed vector exactly. A bounded approximate
  search can return different neighbors at unequal distances after a valid
  rebuild. Check each returned distance against its vector and the exported
  metric, and check the metric-sensitive nearest neighbor separately using
  exhaustive distance calculation. For example, the `ef_search = 1` rehearsal
  accepts different neighbors at distances 53.540993 and 11.441009 when those
  settings, vectors, and distance calculations agree. Migrate an empty index
  as well and confirm its dimension and settings after reopen.

### 6. Unrecoverable data

These limitations require external evidence; the database alone cannot
restore them:

- `SocketAddrV6` fields discarded by v19 (`flowinfo`, `scope_id`).
- Exhausted vs. fresh `RangeInclusive` state that v19 encoded identically.
- Rows already overwritten by v19 socket or JSON key collisions.
- JSON values that v19 encoded but postcard could not decode.

Path spellings that collided in v19 may have produced two rows; the export
preserves both until you resolve them. Formerly distinct rows that v19
already merged cannot be recovered without application logs or other
evidence.

### 7. Rollback

Restore the v19 binary, the base directory, every explicit namespace root and
the matching application records **together**. Do not mix v20 data
directories with v19 application records. Writes accepted after the backup
were not exported. In particular, writes accepted by v20 after cutover exist
only in the v20 root: the v19 backup and export cannot recover them, so
export and replay them into the restored v19 universe, or accept their loss,
before resuming v19.

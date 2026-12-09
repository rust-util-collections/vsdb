# Upgrade an existing universe to VSDB v19

A universe consists of the base directory and all registered namespace roots.
For an upgrade, also keep the application records that identify collections,
such as saved `InstanceId` values and serialized handles.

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

## Blanket serde codec limitations

> Status: **open, not migrated**. The blanket `KeyEnDe` and `ValueEnDe`
> implementations for any serde type remain in this release. Replacing them
> is a public-API and wire-format break that requires explicit acceptance;
> until then, keep the current release and apply the checks below.

The blanket codecs assume every serde representation is canonical, injective
and decodable. Known counterexamples:

- `SocketAddrV6` serialization omits `flowinfo` and `scope_id`: distinct
  addresses can share one key row and stored values lose those fields.
- Equal `PathBuf` spellings such as `"a/b"` and `"a//b"` encode differently
  and occupy separate rows.
- An exhausted range `255u8..=255u8` and a fresh `0u8..=255u8` both encode
  as `[0, 255]`; the exhausted value decodes as nonempty.
- `serde_json::Value::Bool(false)` and numeric zero both encode as `[0]`, and
  a postcard reader cannot decode a successfully encoded JSON number.
- VecDex batch insertion can collapse distinct keys whose encodings collide.

These produce overwritten or unreachable rows plus unreadable or altered
values. The affected stores and exports are those written by releases that
used the blanket serde codecs; postcard was introduced in v12, so v12 through
v19 data needs inspection. A store is not automatically corrupt, but every
such store must be checked before relying on the invariants below.

Recovery differs by case:

- Overwritten rows (socket addresses, range or boolean aliases) already lost
  the earlier value. A raw export preserves only the surviving bytes; recover
  the overwritten value from an independent source before import.
- `serde_json::Value` numbers written by the old version cannot be decoded by
  its own typed reader. Export them raw to preserve the bytes, then
  reconstruct the original values from the system that produced them.
- Equal `PathBuf` spellings that normalize to one key must keep both original
  spellings during export. Detect and resolve the conflict before rewriting
  either key; do not normalize keys before the export is complete.
- Collection handles nested in a value remain valid only while the
  application value keeps the same Rust type name and encoding. A serialized
  handle stores the source map ID and namespace ID. Importing an outer value
  verbatim into a fresh root keeps those source IDs, so it reopens the
  original collection or, if the destination reuses that prefix, an unrelated
  one. Recreate nested collections in the destination, re-encode their
  handles inside the outer values, and remap saved application `InstanceId`
  values to the imported collections; do not copy embedded handles across
  roots.

An old-version typed export can panic while decoding these rows, so export
raw wherever a typed read fails, and treat `SocketAddrV6`, ranges,
`serde_json::Value` and non-canonical `PathBuf` as requiring explicit
reconstruction rather than automatic conversion.

The proposed migration replaces automatic serde eligibility with explicit
canonical codecs for supported types and an application opt-in wrapper with
separate canonical-key and lossless-value obligations. It requires a major
release. Back up the universe and application records, export raw through the
old version, reconstruct the irrecoverable values above, remap or recreate
nested collection handles and saved application IDs, resolve key collisions,
and import into a fresh root. That release must write a format marker that
the old reader rejects, while the new reader rejects incompatible historical
data and accepts its own format, so an old process cannot open the new root
and a new process can reopen the migrated one. Verify representative queries,
and keep the old export for rollback. Applications must also confirm that a
persisted value type does not change a nested field's encoding while keeping
its Rust type name, because the current handle check still accepts the same
type tag. The `docs/audit.md` critical entry stays open until that change is
accepted and implemented.

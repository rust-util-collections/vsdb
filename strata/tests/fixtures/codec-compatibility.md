# v19 codec compatibility and migration harness

`v19-codecs.postcard` is a postcard-encoded `Vec<(String, Vec<u8>)>` of
payload bytes produced with the sealed v19.0.9 sources, before the v20 codec
rewrite. [`v19-driver.rs`](v19-driver.rs) is the reproducible two-process
harness: one build against the sealed v19.0.9 sources and one build against the
v20 candidate. The test `strata/tests/codec_compatibility_test.rs` decodes the
fixture and checks that compatible v20 codecs reproduce and decode the pinned
bytes while incompatible v20 identities are rejected.

## Provenance

- The sealed v19.0.9 baseline at revision
  `3ae82d5c2b4795d70dbfc314cebd5de62461e256` produced the original fixture.
  If that revision is absent from a checkout, use the v19.0.9 sources at
  `20e05746878d114d5b0134f01cdc898468a09f78` for a local rehearsal.
  Only `docs/audit.md` changed from the v19.0.9 bump at `b5d7ae4` to that
  revision. Record which revision you used and compare the fixture bytes.
- Writer: [`v19-driver.rs`](v19-driver.rs) in this directory, built against
  that sealed source. Its `write-fixture` mode calls the public v19
  `KeyEnDe::encode_key` / `ValueEnDe::encode_value` implementations for the
  inputs in the table and writes `postcard::to_allocvec(&rows)`. It reproduces
  the checked-in file byte for byte. `serde_json` is a dev-dependency of the
  v20 test that decodes the rows.
- The rows are independently reproducible from the pinned serde
  representations: `fixture_is_reproducible_from_the_pinned_serde_representations`
  rebuilds every row and compares the whole encoded `Vec<(String, Vec<u8>)>`
  with the checked-in file.
- v20 reader: the tests in `codec_compatibility_test.rs`, built with the host
  toolchain through plain `cargo`.
- v19 reader: the harness built against the sealed v19.0.9 sources. It opens
  v20-written stores and saved handles, and rejects v20 handles for removed
  codecs.

## Build the harness twice

Copy [`v19-driver.rs`](v19-driver.rs) into each scratch crate's `src/main.rs`.
`to_allocvec` requires postcard's `alloc` feature; the driver also derives
serde records and writes JSON export files.

```toml
[package]
name = "compat_driver"
version = "0.0.0"
edition = "2024"

[features]
v20 = []

[dependencies]
# Point this at the sealed v19.0.9 tree for the v19 build and at the candidate
# workspace for the v20 build.
vsdb = { path = "/path/to/tree/strata" }
postcard = { version = "1", features = ["alloc"] }
serde = { version = "1", features = ["derive"] }
serde_json = "1"
```

The `v20` feature selects the new `CanonicalPath` key where the v19 build uses
`PathBuf`. Everything else is one source file, so both directions run the same
operations.

```sh
cargo build                                    # v19.0.9 driver
cargo build --features v20                     # v20 candidate driver
```

Run `cargo test` in the v19 scratch crate and `cargo test --features v20`
in the v20 crate, each with its own [temporary database directory](../../../docs/ai/commit-protocol.md#per-unit-validate-and-commit).
The framing test checks that the driver rejects truncated handles, unexpected
payload lengths and trailing bytes before treating a refused open as evidence
of a schema mismatch.

## Compatible cross-version round trip

For each writer version, `populate` batch-inserts compatible rows, saves
genuine handles and metadata, and records an inventory. The other version
opens both views, fetches the expected rows, updates the map, DAG node and
vector index, and flushes. The original writer then reopens and verifies the
update. Run the following commands from the v20 repository root on
disposable store copies.

```sh
V19=/path/to/v19/compat_driver
V20=/path/to/v20/compat_driver
SCRATCH=$(mktemp -d /tmp/vsdb-compat.XXXXXX)
trap 'rm -rf -- "$SCRATCH"' EXIT

"$V19" write-fixture "$SCRATCH/v19-codecs.postcard"
cmp "$SCRATCH/v19-codecs.postcard" strata/tests/fixtures/v19-codecs.postcard

# Order A: v20 writes, v19 reads and updates, v20 verifies.
"$V20" populate      "$SCRATCH"/case-a/store "$SCRATCH"/case-a/records
"$V19" open-update   "$SCRATCH"/case-a/store "$SCRATCH"/case-a/records
"$V20" verify-update "$SCRATCH"/case-a/store "$SCRATCH"/case-a/records

# Order B: v19 writes, v20 reads and updates, v19 verifies.
"$V19" populate      "$SCRATCH"/case-b/store "$SCRATCH"/case-b/records
"$V20" open-update   "$SCRATCH"/case-b/store "$SCRATCH"/case-b/records
"$V19" verify-update "$SCRATCH"/case-b/store "$SCRATCH"/case-b/records
```

Each `populate` also writes genuinely incompatible stores into the same base:
an incompatible key schema and value schema, a nested `Mapx` handle, a
`DagMap` typed metadata view, and a `VecDex` metric schema. `reject` requires a same-store
positive control: it first opens a compatible handle and its saved metadata
and fetches their rows, then requires every incompatible handle *and* its
saved metadata to be refused. `check-inventory` reopens with the original
writer and compares every compatible row, the rows of each rejected
collection (key, value, nested inner map, DAG and vector), the saved-handle
bytes and every saved metadata file with the pre-rejection inventory.

```sh
# Reuse $SCRATCH from above, or recreate it with `mktemp -d` in a new shell.

# Order C: v20 writes, v19 rejects, v20 checks the store is untouched.
"$V20" populate        "$SCRATCH"/case-c/store "$SCRATCH"/case-c/records
"$V19" reject          "$SCRATCH"/case-c/store "$SCRATCH"/case-c/records
"$V20" check-inventory "$SCRATCH"/case-c/store "$SCRATCH"/case-c/records

# Order D: v19 writes, v20 rejects, v19 checks the store is untouched.
"$V19" populate        "$SCRATCH"/case-d/store "$SCRATCH"/case-d/records
"$V20" reject          "$SCRATCH"/case-d/store "$SCRATCH"/case-d/records
"$V19" check-inventory "$SCRATCH"/case-d/store "$SCRATCH"/case-d/records
```

The nested-type case is an outer `Mapx<u64, Mapx<PathKey, u32>>` whose inner
handle is stored as a value. The `DagMap` case uses the typed metadata view.
The `VecDex` case persists a different metric type and also tampers only the
handle's schema-binding digest, which must be refused by the matching type.

## Reverse reader: frame and store validation

`write-bad-key-handle` (v20) saves a genuine `Mapx<CanonicalPath, u32>` handle
and records its type tag and exact `(map ID, namespace)`. `reverse-reader`
(v19) accepts the rejection only after it:

1. validates the postcard `bytes` frame, the `VSTYPE04` magic, and the payload
   length;
2. confirms the frame's `(map ID, namespace)` equals the identity recorded by
   the v20 writer, so a changed ID or namespace cannot borrow another store's
   metadata;
3. confirms the frame's type tag equals both the recorded tag and the independently established v20 schema;
4. reads the default namespace metadata and compares its complete bytes with the candidate frame;
5. opens a genuine compatible v19 handle from the same store and fetches its
   expected row; and
6. sees the v19 codec refuse the candidate handle.

```sh
# Reuse $SCRATCH from above (or recreate it with `mktemp -d`), then define the
# disposable store and records paths this section uses.
S="$SCRATCH"/reverse/store
R="$SCRATCH"/reverse/records

"$V19" populate              "$S" "$R"
"$V20" write-bad-key-handle  "$S" "$R/bad_key.handle" "$R/bad_key.tag"
"$V19" reverse-reader        "$R/bad_key.handle" "$S" "$R/control_map.handle"
```

Exit zero means the intended schema mismatch was observed with a passing
control. These cases must exit nonzero:

- a compatible v19 handle submitted as the rejection case;
- a missing store directory;
- an empty candidate file;
- a malformed frame;
- missing, empty, truncated, or mismatched candidate metadata, even with intact
  handle and sidecars and a working control.

To reproduce the metadata checks, run each case on a separate copy of the
reverse store. The commands below preserve the handle, sidecars and control;
each `reverse-reader` invocation must exit nonzero.

```sh
for kind in missing empty truncated mismatched; do
  cp -a "$S" "$SCRATCH/reverse-$kind"
  python3 - "$R/bad_key.id" "$R/bad_key.tag" "$SCRATCH/reverse-$kind" "$kind" <<'PYCODE'
import pathlib, sys
map_id = int(pathlib.Path(sys.argv[1]).read_text().split()[0])
tag = int(pathlib.Path(sys.argv[2]).read_text().strip())
primary = pathlib.Path(sys.argv[3]) / '__SYSTEM__' / '__instance_meta__' / f'{map_id:016x}'
sidecar = primary.with_suffix(f'.view-{tag:016x}')
selected = sidecar if sidecar.exists() else primary
kind = sys.argv[4]
if kind == 'missing':
    selected.unlink()
    if selected != primary and primary.exists(): primary.unlink()
elif kind == 'empty': selected.write_bytes(b'')
elif kind == 'truncated': selected.write_bytes(selected.read_bytes()[:-1])
else: selected.write_bytes(b'mismatched')
PYCODE
  if "$V19" reverse-reader "$R/bad_key.handle" "$SCRATCH/reverse-$kind" "$R/control_map.handle"; then
    echo "unexpected metadata acceptance: $kind" >&2; exit 1
  fi
done
```

On a separate post-rejection copy, confirm the complete control DAG inventory
catches an added row while preserving key 5:

```sh
cp -a "$SCRATCH/case-d/store" "$SCRATCH/dag-mutated"
"$V19" mutate-control-dag "$SCRATCH/dag-mutated" "$SCRATCH/case-d/records"
if "$V19" check-inventory "$SCRATCH/dag-mutated" "$SCRATCH/case-d/records"; then
  echo "unexpected mutated inventory acceptance" >&2; exit 1
fi
```

## Pinned rows

| Name | Input | v19 bytes | v20 result |
| --- | --- | --- | --- |
| `u8_7` | `7u8` | `[7]` | same bytes; `decode_key` = 7 |
| `u32_1` | `1u32` | `[1]` | same bytes |
| `u32_300` | `300u32` | `[172, 2]` | same bytes |
| `u64_1` | `1u64` | `[1]` | same bytes |
| `i32_neg1` | `-1i32` | `[1]` | same bytes |
| `bool_false` | `false` | `[0]` | same bytes |
| `bool_true` | `true` | `[1]` | same bytes |
| `string_a_b` | `"a/b".to_string()` | `[3, 97, 47, 98]` | same bytes |
| `bytes_0_255` | `vec![0u8, 255]` | `[2, 0, 255]` | same bytes |
| `array_1_2_3` | `[1u8, 2, 3]` | `[1, 2, 3]` | same bytes |
| `socket_v4` | `SocketAddrV4(127.0.0.1:80)` | `[127, 0, 0, 1, 80]` | bare `SocketAddrV4` keeps these bytes; the newtype uses `[4, 127, 0, 0, 1, 0, 80]` |
| `socket_v6` | `fe80::1:8080`, flowinfo 7, scope_id 42 | `[254, 128, 0, …, 1, 144, 63]` (18 bytes; no flowinfo/scope_id) | v20 uses 27 bytes with both fields |
| `path_single` | `PathBuf("a/b")` | `[3, 97, 47, 98]` | `CanonicalPath` = `[97, 47, 98]` |
| `path_double` | `PathBuf("a//b")` | `[4, 97, 47, 47, 98]` | `CanonicalPath` = `[97, 47, 98]` |
| `range_exhausted` | `255u8..=255u8` after exhaustion | `[0, 255]` | excluded |
| `range_fresh_wide` | `0u8..=255u8` | `[0, 255]` | excluded |
| `json_false` | `serde_json::Value::Bool(false)` | `[0]` | excluded |
| `json_zero` | `serde_json::Value::Number(0)` | `[0]` | excluded |

Nested socket newtypes use an explicit tag (0 for IPv4, 1 for IPv6) followed
by the full payload; the standalone codec keeps tags 4 and 6. The v20 tests
pin both forms to fixed literals.

## Observed legacy failures

- Socket: `flowinfo` and `scope_id` are absent from the v19 bytes. Distinct
  v19 addresses that differ only in those fields encode identically, and a
  decoded value reports both as zero.
- Path: two spellings that compare equal produce different v19 bytes, so they
  occupy separate rows.
- Range: the exhausted `255..=255` and the fresh `0..=255` share `[0, 255]`,
  so the empty state is not represented.
- JSON: `Bool(false)` and numeric zero share `[0]`, and postcard returns
  `WontImplement` when asked to decode a self-describing JSON value.

## Cross-version handle rejection

The saved-handle envelope is
`[postcard length][VSTYPE04][type tag][map id][ns][extra length][extra]`.
The extra length is a four-byte little-endian integer, even when the payload has no extra bytes.
The type tag is FNV-1a over the module-qualified Rust type name. v20's
`Mapx<CanonicalPath, _>` name differs from v19's `Mapx<PathBuf, _>` name, so
each reader rejects the other's saved metadata and serialized handles before
serving rows or accepting writes.

`incompatible_handle_tags_are_rejected_by_v20` runs the v20 side in-process.
The reverse direction runs as a separate process against the sealed v19.0.9
sources (`reverse-reader` above).

The repository's automated tests exercise the v20 reader only, because the
sealed v19 source is not a workspace dependency. The v19 writer and reader
commands above are the reproducible external check; run them against the
sealed revision before publishing a release. The committed fixture is the
recorded output of the v19 writer.

## v19 export and v20 fresh-store import

`seed-export` populates a v19 store with two path spellings, a DAG root with a
parent row plus a child override and deletion mask, a retained commit with a
pending edit on main and a diverging pending branch edit, and a populated plus
an empty vector index. The exporter checks the persisted edge and the
child's owner, rejects additional children or grandchildren,
and records the names and pending edits of both branches. Export and import
require exactly `main` and the named feature branch. Verification checks each
branch's head, working view and pending diff, even when that diff is empty.
`export` reads those collections back by public v19 operations:
`Mapx` iteration for paths, each DAG node's prefix-2 raw rows
(`[1, payload…]` overrides, `[0]` deletion masks), `list_branches`,
`get_commit`, `at`, `snapshot` and `diff_uncommitted` for the versioned map,
and the vector iterator plus its recorded settings.

```sh
# Reuse $SCRATCH from above, or recreate it with `mktemp -d` in a new shell.
V19_BASE="$SCRATCH"/v19base
mkdir -p "$SCRATCH"/records
"$V19" seed-export "$V19_BASE" "$SCRATCH"/records/seed.json
"$V19" export      "$V19_BASE" "$SCRATCH"/records/seed.json "$SCRATCH"/records/export.json

# A rejected collision must leave the destination available for a retry.
if "$V20" import "$SCRATCH"/records/export.json "$SCRATCH"/fresh; then
  echo "expected the unresolved path collision to be rejected" >&2
  exit 1
fi
test ! -e "$SCRATCH"/fresh || exit 1

# Explicit conflict resolution, then verification.
"$V20" import        "$SCRATCH"/records/export.json "$SCRATCH"/fresh --resolve-last
cp -a "$SCRATCH"/fresh "$SCRATCH"/before-verification
"$V20" verify-import "$SCRATCH"/records/export.json "$SCRATCH"/fresh
diff -qr "$SCRATCH"/before-verification "$SCRATCH"/fresh
```

The rehearsal represents one root, one child and two branches. An extra
node or branch must stop the import before publication, even when path
collisions are resolved. A clean feature branch should round-trip.

```sh
python3 - "$SCRATCH" <<'PY'
import json, pathlib, sys
root = pathlib.Path(sys.argv[1])
doc = json.loads((root / "records/export.json").read_text())
doc["dag_nodes"].append(dict(doc["dag_nodes"][1], overrides=[[21, 55]]))
(root / "extra-child.json").write_text(json.dumps(doc))
doc["dag_nodes"].pop()
history = doc["versioned"]
history["branch_names"].append("third")
(root / "extra-branch.json").write_text(json.dumps(doc))
history["branch_names"].pop()
pending = history["pending_main_added"]
history["pending_main_added"] = []
(root / "inconsistent.json").write_text(json.dumps(doc))
history["pending_main_added"] = pending
history.update(feature_snapshot=history["main_entries"], pending_added=[], pending_removed=[])
(root / "clean.json").write_text(json.dumps(doc))
PY
for case in extra-child extra-branch inconsistent; do
  if "$V20" import "$SCRATCH/$case.json" "$SCRATCH/incomplete" --resolve-last; then
    echo "unexpected import of $case" >&2
    exit 1
  fi
  test ! -e "$SCRATCH/incomplete" || exit 1
done
"$V20" import "$SCRATCH/clean.json" "$SCRATCH/clean" --resolve-last
"$V20" verify-import "$SCRATCH/clean.json" "$SCRATCH/clean"
```

The export record includes the source commit and branch IDs, the vector
dimension, distance metric and its parameters, and the HNSW configuration
including the live `ef_search` read from persisted state (the seeded index is
created with `ef_search` 32 and updated to 77 before export), even for an
empty index. `import` validates path collisions, both DAG roles, every vector
dimension and every metric before it opens the destination, so a rejected
export leaves the destination absent. It allocates destination-only history on
a reserved scratch branch (never the exported branch name) so the imported
commit and branch differ from their source IDs while the imported commit keeps
the source parent list, then removes that branch so the inventory matches. It
rewrites the persisted application references through those mappings, and it
replays the pending edits on main. `verify-import` reopens the destination
read-only and compares the branch inventory, resolved path payloads, DAG
inherited values and both nodes' full local override and mask rows, the retained
commit, the main-branch view including its pending edit, and the pending
feature view through the rewritten references, plus vector counts, entries,
metric, settings and the metric-sensitive nearest neighbor. The harness
exercises the built-in
`MetricKind` metrics; a custom metric type must carry its own explicit
parameter record through the application's export format.

The directory comparison should produce no output. The separate
[`dagmap_child_override_and_deletion_mask_survive_reopen` test](../codec_compatibility_test.rs)
inserts a masked key into a disposable parent after reopening to exercise
the effect of a future write.

The destination must be an absent fresh root. After the staged writer exits,
`import` runs `verify-import` in a fresh process before renaming the directory.
An inconsistent export, such as the missing pending edit above, must fail
verification and leave the destination absent. The rename refuses to replace
an existing path.
The import result and head ID mapping are published inside that root as
`vsdb-import-result.json`. Export rejects histories with intermediate main
commits or parent relationships that this rehearsal cannot represent. A rejected
collision import leaves the destination absent. Atomic publication in this
harness requires Linux or macOS.

## Recorded verification

The harness was executed against the sealed revision before this document was
committed. The recorded outcomes are:

- `write-fixture` produced a file byte-identical to `v19-codecs.postcard`.
- Orders A and B (each writer version, the other version fetches and updates,
  the original writer verifies) completed successfully.
- Orders C and D rejected every incompatible key, value, nested, DAG and
  vector schema through both handles and saved metadata, with the same-store
  positive control passing; `check-inventory` then reported every compatible
  row, every rejected collection's rows, the saved-handle bytes and every
  saved metadata file unchanged.
- `reverse-reader` exited zero for the genuine incompatible v20 handle and
  nonzero for a compatible v19 handle, a missing store, an empty file and a
  malformed frame. The positive case also matched the writer's recorded
  `(map ID, namespace)` and type tag and matched the referenced metadata bytes.
  Missing, empty, truncated, mismatched, and unreadable sidecar metadata each
  produced nonzero exits on disposable copies.
- The untouched post-rejection control DAG inventory matched; adding and
  flushing `8 → 88` on a separate copy made `check-inventory` exit nonzero.
- The unresolved path-collision import exited nonzero and left the fresh
  destination absent; a malformed export (missing DAG role, unknown metric,
  wrong vector dimension) also failed before any destination write. The
  resolved import and `verify-import` passed, comparing the branch inventory,
  path payloads, DAG inherited values and masks, the retained commit, the
  main-branch view including its pending edit, and the pending feature view
  through references rewritten to destination IDs that differ from the
  exported source IDs, plus populated and empty vector indexes with their
  settings (including the live `ef_search` of 77) and metric-sensitive search
  result.

The repository's automated tests exercise the v20 side of the same
rehearsals. The v19 side remains the reproducible external check above; rerun
it against the sealed revision before publishing a release.

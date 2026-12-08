# Audit Findings

> Maintained by `$x-review`, `$x-fix`, `$x-commit` and `$x-overhaul`.
> Registry edits are not code writes.
>
> **Won't Fix is not permanent.** Re-evaluate an entry when a review touches
> its code, callers, assumptions, or subsystem; a full audit checks every entry.
>
> Resolved history belongs in Git and CHANGELOG.

## Open

### [CRITICAL] maps: the blanket serde codec loses fields, aliases distinct keys, and splits equal keys
- **Where**: `strata/src/common/ende.rs:17-18,50-68,92-115` (`KeyEnDe`, `ValueEnDe`, blanket codecs); `strata/src/basic/mapx/mod.rs:64-70,99-111,244-252`; `strata/src/dagmap/typed.rs:59-60,80-81`; `strata/src/vecdex/mod.rs:1243,1260-1270`; `strata/docs/maps.md:34-36`.
- **What**: The blanket codecs assume serde representations are canonical, injective and decodable. `SocketAddrV6` serialization omits `flowinfo` and `scope_id`, so distinct addresses can overwrite one key and values lose those fields. Equal `PathBuf` values `"a/b"` and `"a//b"` encode differently and can occupy separate rows. An exhausted `255u8..=255u8` and a fresh `0u8..=255u8` both encode as `[0, 255]`, and the exhausted value decodes as nonempty. `serde_json::Value::Bool(false)` and numeric zero both encode as `[0]`; a successfully encoded JSON number cannot be decoded by postcard because its deserializer needs `deserialize_any`. The socket, path, range and JSON cases were reproduced. VecDex batch key collapse is source-traced.
- **Why**: `KeyEnDe` requires equal keys to encode identically and distinct keys differently; `ValueEnDe` requires a lossless round trip. Automatically accepted types violate those contracts, allowing overwritten or unreachable rows and unreadable or altered values.
- **Suggested fix**: Replace blanket implementations with explicit canonical codecs for supported types and an opt-in wrapper for arbitrary serde types. Encode all socket fields, canonicalize paths, represent exhausted ranges distinctly or exclude them, and reject or support self-describing JSON values. Regression: test each collision and round trip, including JSON false versus zero and JSON value decoding, plus VecDex batch retention. This is a public API and wire-format change requiring a major-release migration plan. Previously discarded socket fields and old exhausted-range state cannot be recovered. Detect conflicts before rewriting path keys because formerly separate rows may normalize to one key.

---

### [HIGH] trie: proof transport decodes unbounded node and sibling vectors before verification
- **Where**: `strata/src/trie/transport.rs:14-21,48-55,82-103` (`MptWire.nodes`, `SmtWire.siblings`, `decode`); `strata/src/trie/smt/proof.rs:167`; `core/src/common/error.rs:99`.
- **What**: `MptProof::from_bytes` and `SmtProof::from_bytes` deserialize vectors before verification. The SMT depth limit of 256 is checked after allocation; MPT decoding has no node-count bound. A crafted MPT frame of N empty nodes uses about N input bytes but about 24×N bytes of vector-element storage on 64-bit systems before verification. This is source-traced.
- **Why**: Proof transport accepts untrusted bytes, allowing disproportionate memory exhaustion before verification.
- **Suggested fix**: Bound deserialization, including direct serde callers, to 2,049 MPT nodes and 256 SMT siblings. Do not apply the insertion key-length limit to proof query keys: valid version-1 absence proofs can query keys longer than 1,024 bytes. Regression: reject 2,050-node and 257-sibling frames before materialization, accept boundary and existing proofs, and round-trip and verify a 1,025-byte absence proof as in `strata/src/trie/test.rs:1703-1705,1728-1730`. Valid proof bytes remain compatible.

---

### [MEDIUM] handles: distinct local types can share a persisted type tag
- **Where**: `strata/src/common/mod.rs:179-181` (`type_tag`); `strata/src/common/frame.rs:44` (tag validation).
- **What**: Rust can give distinct types declared in sibling blocks the same `type_name`. A public-API reproduction used two such `Row` types wrapping `i8` and `u8`; restoring a `Mapx<u8, Row>` written with `-1` as the second type succeeded and returned `255`. The tag comparison cannot distinguish them.
- **Why**: The type tag is intended to reject restoring a handle as the wrong type, but this reachable name collision silently reinterprets compatible bytes.
- **Suggested fix**: Document the identity limitation and require distinct module-qualified names with the existing format; investigate explicit stable schema identifiers for a future format. Regression: use sibling-block types with identical reported names and verify the documented behavior or rejection under a revised scheme. Changing existing tags requires a compatibility and migration plan.

---

### [MEDIUM] dagmap: `is_dead` combines different committed states
- **Where**: `strata/src/dagmap/raw/mod.rs:386-396` (`is_dead`, `no_children`).
- **What**: The method reads metadata, children and local values separately. A writer can attach a child after the reader sees no children, then remove the last local value before the value scan. The reader can return `true` even though every committed state had a child or a live value. This interleaving is source-traced and was reproduced with restored readers.
- **Why**: The result claims that the node has no parent, children or live local entries, although no such committed state existed.
- **Suggested fix**: Read metadata, edge rows and value rows from one committed `read_view`. Regression: pause after the empty-edge read, attach a child and remove the value, and assert the result remains false. No wire-format migration is needed.

---

### [MEDIUM] vecdex: configuration accepts dimensions that cannot fit a vector row
- **Where**: `strata/src/vecdex/mod.rs:127-131,256-269` (`HnswConfig::validate`, `validate_vector`); `core/src/lib.rs:78` (`MAX_WRITE_ENTRY_SIZE`); `strata/docs/vecdex.md:59`.
- **What**: Configuration permits dimensions through `u32::MAX` without accounting for scalar width and the physical prefix and node key. A reproduction created an `f32` index with dimension `16_777_194`; an otherwise valid vector insert failed with `StorageErrorKind::InvalidArgument` because its row was one byte over MMDB 6.0.11's entry limit.
- **Why**: A configuration described as valid can create an index into which no vector can be inserted.
- **Suggested fix**: At index creation and restoration, check scalar-specific vector-row size with checked arithmetic against `MAX_WRITE_ENTRY_SIZE`, and document the effective bound. Regression: test the largest fitting and first non-fitting dimension without requiring a large permanent fixture. Existing stores with impossible dimensions need an explicit compatibility policy; no existing vector data can have been written at an impossible size.

---

### [MEDIUM] vecdex: a live forward mapping with a missing vector is reported as absent
- **Where**: `strata/src/vecdex/mod.rs:1096-1110` (`get`, `contains_key`); `strata/src/vecdex/reader.rs:65-70,158-172` (`VecDexReadView::get`, `decode_pair`); `docs/ai/patterns/vecdex.md:20-25`.
- **What**: If a live forward mapping exists but its vector row is missing, `get` and read-view `get` return `None`; `contains_key` returns `true`, while iteration and fallible graph operations surface corruption. This is source-traced from a deliberately damaged store.
- **Why**: The key-to-node-to-vector invariant is broken, but the point read silently presents the live key as absent.
- **Suggested fix**: Surface a missing vector consistently, for example with a fallible `try_get` returning `Corrupt` and a documented panic in the infallible method. Regression: delete a live node's vector row and assert the point read reports corruption rather than absence. No wire-format migration is needed.

---

### [MEDIUM] versioned: read-only `verify_and_gc` reports removed commits it cannot remove
- **Where**: `strata/src/versioned/repair.rs:194,211-217,282-295` (`recover`, `removed_commits`, publication gate); `strata/src/versioned/map.rs:109`; `docs/read-only.md:103-104`.
- **What**: For a read-only VerMap containing a consistent unreachable commit row, `verify_and_gc()` counts a staged deletion but skips publication. It repeatedly reports a positive removal count while the row remains. The fixture at `strata/src/versioned/test.rs:5134-5137` shows how to construct the state. This is source-traced.
- **Why**: Read-only verification occurs in memory, while `removed_commits` describes commits actually removed.
- **Suggested fix**: Count only published removals or return zero when publication is skipped. Regression: reopen the fixture read-only and check repeated zero counts and retained data, while retaining the writable removal test. No migration is needed.

---

### [MEDIUM] namespace: `ensure_root_adoptable` discards `readdir` errors
- **Where**: `core/src/common/namespace.rs:737-753` (`ensure_root_adoptable`), called at `:1097,1117`.
- **What**: `ReadDir::next()` returns `Option<io::Result<DirEntry>>`; `is_some()` drops a first-iteration I/O error and returns an adoption-refusal `VsdbError::Namespace`. This is source-traced.
- **Why**: A transient I/O failure loses its classification and source chain. Sibling checks use `transpose()`.
- **Suggested fix**: Use `entries.next().transpose()?.is_some()`. Regression: inject a first-iteration error and assert `VsdbError::Io` retains the OS error. No migration is needed.

---

### [MEDIUM] namespace: the unset-`HOME` fallback can reuse and expose data
- **Where**: `core/src/common/mod.rs:105-123,283-297` (`create_dir_all_durable`, `gen_data_dir`); `core/docs/api.md:17`.
- **What**: With `VSDB_BASE_DIR` and `HOME` unset, the fallback is `$TMPDIR/.vsdb_<pid>`, although the warning says data will not persist across restarts. An `exec` restart keeps the PID and can reopen the prior universe. Creation is not exclusive and follows a pre-created symlink. With a `1777` temporary directory and `022` umask, the fallback is typically `0755` with `0644` files. The restart and symlink paths are source-traced.
- **Why**: The fallback can expose data to local users and contradicts the non-persistence assurance.
- **Suggested fix**: Allocate an exclusively created unique fallback directory with mode `0700`, reject symlink traversal, and clean it up on orderly close when possible. Regression: use an exec helper to check a different base and empty namespace list, restrictive permissions, and rejection of a pre-created symlink or directory. Configured paths and existing wire formats need no migration.

---

### [MEDIUM] maps: infallible key/value entry points panic on serde serialization failure
- **Where**: `strata/src/common/ende.rs:50-68,92-115` (`ValueEnDe::encode_value`, `postcard_key`, blanket codecs); `strata/src/basic/mapx/mod.rs:64-70,99-111`; `strata/src/basic/mapx_ord_rawkey/mod.rs:104-105`; `strata/src/dagmap/typed.rs:59-60,80-81`.
- **What**: A non-UTF-8 `PathBuf` and a pre-epoch `SystemTime` satisfy the blanket bounds but can fail serialization. Inserting either as a key panics at `ende.rs:66`; value encoding can panic at `:52-53`. The key panic was reproduced; the value path is source-traced. The infallible entry points and codec contract lack a `# Panics` section for this failure.
- **Why**: Public infallible APIs have an undocumented unwinding panic for accepted types. Under default unwinding profiles it can be caught with `catch_unwind`.
- **Suggested fix**: Document the panic and/or expose fallible operations using the fallible codec methods. Regression: exercise failing key and value serializers and assert the documented panic or `VsdbError::Encoding`. No migration is needed.

---

### [LOW] maps: copying an outer map preserves nested collection handles
- **Where**: `strata/src/common/macros.rs:129` (`clone_in` documentation); `core/src/common/engine/mod.rs:661` (copied value bytes).
- **What**: `clone_in` copies each outer entry's encoded value. For a nested mutable map, those bytes encode the original child handle, so the copied outer entry still refers to the source child. A cross-namespace reproduction wrote through the copied child and observed the change through the source child.
- **Why**: The generated documentation says every entry is deep-copied without explaining that nested handle values remain aliases.
- **Suggested fix**: Document the copy boundary and advise applications needing recursive independence to copy nested collections explicitly. Regression: copy an outer map across namespaces and assert the nested handle identity and documented shared behavior. No wire-format migration is needed.

---

### [LOW] maps: fixed-array key documentation omits the serde length bound
- **Where**: `strata/docs/maps.md:21`; `strata/src/basic/mapx/mod.rs:60`; `strata/src/common/ende.rs:92,180`.
- **What**: The documentation advertises `[u8; N]` keys, but `Mapx` requires the array to satisfy the blanket serde codec. A downstream compile check passed for `[u8; 32]` and failed for `Mapx<[u8; 33], u8>` because that array lacks the required serde implementations.
- **Why**: The unqualified documentation implies support beyond the implementation's current boundary.
- **Suggested fix**: Qualify the `Mapx` documentation with the serde-supported length, or add an explicit codec supporting larger arrays. Regression: compile-check the boundary and any newly supported case. An added codec must preserve existing encodings or specify migration.

---

### [LOW] vecdex: a cross-namespace `clone_in` of a namespace-scoped metric cannot be reopened
- **Where**: `strata/src/vecdex/mod.rs:923-935,979-1003,1010-1025`; `strata/docs/vecdex.md:98-105`; `docs/ai/patterns/vecdex.md:40`.
- **What**: `clone_in` preserves source metric schema bytes and succeeds without decoding them. On restoration, `validate_store` decodes the metric in the destination namespace. A metric rejecting foreign namespaces, such as `ScopedCodecMetric` at `strata/src/vecdex/test.rs:3928-3942`, returns `VsdbError::Encoding(SerdeDeCustom)`. This is source-traced.
- **Why**: The documentation describes metric preservation and destination decoding separately without explaining that their combination can make the copy unrestorable.
- **Suggested fix**: Document the cross-namespace limitation for namespace-scoped custom metrics. Regression: extend the scoped-metric test to copy successfully and assert restoration fails with `VsdbError::Encoding`. No migration is needed.

---

### [LOW] trie: absence proofs transport other stored values
- **Where**: `strata/src/trie/smt/proof.rs:43-48,56-61,98-102`; `strata/src/trie/mpt/proof.rs:51-53,69-78`; `strata/src/trie/mpt/query.rs:5-37`; `strata/src/trie/node/codec.rs:32-37,45-52`; `strata/src/trie/transport.rs:14-21,53`; `strata/docs/proofs.md:24-28,54-61`.
- **What**: An absence proof may carry a conflicting leaf's value; an MPT proof may also carry a visited branch's stored value. Its `value()` accessor still returns `None` for the absent query. This is source-traced.
- **Why**: A proof recipient can receive other stored values, a disclosure property absent from the transport guide.
- **Suggested fix**: Document the disclosure for both backends and advise sending proofs only to recipients permitted to see those values. Regression: serialize and decode SMT and MPT absence proofs and an MPT branch-value case. Keep the wire format.

---

### [LOW] build: private-items rustdoc fails on a redundant explicit intra-doc link
- **Where**: `strata/src/vecdex/mod.rs:543`; `strata/src/lib.rs:36`.
- **What**: `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --document-private-items` exits 101 on `rustdoc::redundant_explicit_links`. Public documentation builds successfully.
- **Why**: The crate's lint policy makes the private-items documentation build fail.
- **Suggested fix**: Remove the redundant target and add a private-items documentation check. Regression: the command exits zero. No migration is needed.

---

### [LOW] build: test and bench recipes can silently keep a low fd soft limit
- **Where**: `Makefile:12,63,75` (`FD_LIMIT`, `ulimit -n`); `CHANGELOG.md:17`.
- **What**: If the inherited hard limit is below 20,000, `ulimit -n 20000` fails and `|| true` leaves the soft limit unchanged. If `FD_LIMIT` is below the inherited hard limit, `ulimit -n` also lowers the hard limit. The current changelog says the recipes raise the soft limit. This behavior is source-traced; with limits `(4096, 4096)`, the attempted increase failed.
- **Why**: A host with `(soft, hard) = (256, 4096)` can encounter `EMFILE` despite the attempted increase, and the changelog overstates the behavior.
- **Suggested fix**: Raise only the soft limit to the lesser of `FD_LIMIT` and the hard limit, and align the changelog. Regression: run under `(256, 4096)` and `(4096, 4096)` and assert the resulting soft limit and unchanged hard limit. No migration is needed.

---

### [LOW] compatibility: persisted enums rely on declaration-order discriminants
- **Where**: `strata/src/dagmap/raw/mod.rs:41-48,91-93` (`State`); `core/src/common/namespace.rs:250-274,1775-1785` (`NsLifecycleState`); `strata/src/vecdex/distance.rs:162-171` and `strata/src/vecdex/mod.rs:904-916,952-958` (`MetricKind`); `docs/ai/compatibility-policy.md:13`.
- **What**: These serde-derived persisted enums use postcard declaration-order variant indices. Reordering or inserting variants before existing ones would silently alter persisted discriminants. VecDex's `dyn_wire_tags_are_frozen` test pins its current bytes.
- **Why**: Current data is self-consistent, but the representation leaves a latent compatibility hazard under the policy requiring stable on-disk tags.
- **Suggested fix**: Use explicit wire tags preserving current bytes. Regression: pin each encoded variant and round-trip a full `NodeMeta`, registry file and VecDex schema. Preserving current bytes needs no migration.

---

### [LOW] tests: subprocess helpers assume UTF-8 environment paths
- **Where**: `core/tests/sync_batch_test.rs:36,87-93`; `core/tests/allocator_legacy_ceiling_test.rs:36,45,67,70,133,145,155,211,299,429`.
- **What**: A Unix `TMPDIR` containing byte `0xff` is a valid non-UTF-8 path. Child helpers use `env::var`, causing failures before their expected acknowledgments. Both test binaries exited 101 under this condition.
- **Why**: Valid filesystem paths cause test failures because the path handoff assumes Unicode.
- **Suggested fix**: Use `var_os` and preserve `OsString` paths through every handoff. Regression: run both binaries with a non-UTF-8 `TMPDIR`, each with an isolated `VSDB_BASE_DIR`. No migration is needed.

---

### [LOW] tests: durability parents can wait forever for acknowledgments
- **Where**: `core/tests/sync_batch_test.rs:69-73` (`child` acknowledgment output and infinite sleep), `:87-91` (`acknowledged_batch_survives_process_kill` parent unbounded acknowledgment read), `:92-93` (kill and reap); `core/tests/v5_adapter_test.rs:190-195,249-259`.
- **What**: Both parents look for an acknowledgment only at the start of a stdout line and then kill and reap the child. With `RUST_TEST_THREADS=1`, the test harness can prefix the child's acknowledgment with its test name; the parent skips the line while the child sleeps or parks indefinitely. Both parents timed out after observing prefixed acknowledgments. Earlier child failure can also bypass cleanup.
- **Why**: A supported test execution mode can hang the suite indefinitely and leave a child unreaped on failure.
- **Suggested fix**: Send acknowledgments on an unambiguous line or dedicated channel, impose a bounded wait, and kill and reap the child on all failure paths. Regression: run both parent tests with `RUST_TEST_THREADS=1` and cover a child that never acknowledges. No migration is needed.

---

### [LOW] build: published crate archives omit the MIT license notice
- **Where**: `LICENSE:12-13`; `core/Cargo.toml:11-12`; `strata/Cargo.toml:11-12`; root `Cargo.toml:8-9`.
- **What**: `cargo package --offline --list -p vsdb_core` and `cargo package --offline --list -p vsdb` omit `LICENSE`. The MIT notice requires inclusion of the copyright and permission notices in copies or substantial portions.
- **Why**: The crate archives omit the license notice.
- **Suggested fix**: Copy `LICENSE` into both crate directories and add `"/LICENSE"` to `[workspace.package].include`, or configure `license-file` so Cargo bundles the notice. Verify both package listings. No runtime or wire-format migration is needed.

---

### [LOW] build: CI installs toolchain components instead of using the installed toolchain as-is
- **Where**: `.github/workflows/rust.yml:19,22`; `AGENTS.md:31`; `docs/ai/compatibility-policy.md#rust-toolchain`.
- **What**: The formatting and lint steps run `rustup component add` before Cargo. This mutates the installed toolchain and can require network access; the semicolon means installation failure alone does not necessarily fail the step.
- **Why**: The project policy says to use the host's installed toolchain as-is for CI.
- **Suggested fix**: Remove the installation prefixes and provide the required components in the CI image, or explicitly revise the policy. Regression: run formatting and lint offline with components preinstalled. No migration is needed.

---

## Won't Fix

### [MEDIUM] dagmap: an unmarked fold left by earlier releases without children is undetectable
- **Where**: `strata/src/dagmap/raw/mod.rs` (`prune`, `inspect_below_head`)
- **What**: Releases before the single-batch prune publication could stop after folding a line into the root and before writing any clearing marker. If the head had no live children to reparent, nothing on disk records that fold. A later prune entering at an ancestor treats the line as unfolded and folds that ancestor's rows over the root, so keys the head had overridden revert to the ancestor's values.
- **Reason**: The state leaves no evidence to detect it, and new prunes publish their markers together with the fold, so they cannot create it. Retrying the original head, the documented recovery, folds the full line again. Detecting old cases would need a migration that compares every root with its lines, which is disproportionate for a crash window in earlier releases.

---

### [MEDIUM] platform support: memory-sizing constants overflow on 32-bit targets
- **Where**: `core/src/common/engine/mmdb.rs:1951` (`effective_mem_budget_semantics`); `tools/dev/legacy_budget.rs:99,175-182,202-205` (`parse_cgroup_limit` and tests).
- **What**: The budget test expects 64 GiB in `usize`, the helper uses `1usize << 60`, and its live test evaluates 4, 8 and 16 GiB as `usize`. These overflow on 32-bit targets such as `i686-unknown-linux-gnu`.
- **Reason**: These expressions fit on the supported `x86_64` and `aarch64` architectures. See the [platform policy](ai/compatibility-policy.md#supported-architectures).

---

### [LOW] engine: lazy-delete auto-sweep threshold stays disabled
- **Where**: `core/src/common/engine/mmdb.rs` (`mmdb_open`); MMDB `DbOptions::lazy_delete_compaction_threshold`.
- **What**: The caret requirement `mmdb = "6.0.7"` resolved to MMDB 6.0.11, whose default threshold is zero; `mmdb_open` does not override it. Organic compaction reclaims registered keys while open, but restart loses registrations for rows not yet rewritten.
- **Reason**: Automatic sweeps rewrite populated levels and consume I/O even without organic compaction debt. Unreachable B+ tree pages do not affect reads. Compaction can reclaim registered keys before restart; registrations lost on restart are not automatically recovered.

---

### [LOW] engine: budget decisions are not logged at startup
- **Where**: `core/src/common/engine/mmdb.rs:1636` (`MEM_BUDGET`); `core/src/common/mod.rs:290`.
- **What**: Startup silently selects the memory budget. The separate missing-base warning concerns a configuration that changes the data location. Callers can inspect derived capacities through `Namespace::memory_usage()` at `core/src/common/namespace.rs:1438`.
- **Reason**: `vsdb_core` is a library without a logging facade. Unconditional stderr output for normal budget selection would be noise; revisit if a workspace-wide facade is adopted.

---

### [LOW] benches: fixtures and persisted state are not isolated from measured work
- **Where**: `core/benches/units/batch_write.rs`, `basic_mapx_raw.rs`; `strata/benches/units/basic_mapx.rs`, `basic_mapx_ord.rs`, `batch_vs_normal.rs`, `concurrent.rs`; `strata/benches/versioned.rs`, `slotdex.rs`, `trie_bench.rs`, `vecdex.rs`.
- **What**: Some measured routines include fixture construction or cleanup, and several reuse maps while accumulating rows. The core batch-write benchmark creates a fresh map per timed iteration and drops it without wiping rows. Some concurrent benches reuse maps across thread counts; others leave populated prefixes after samples. VecDex insert benches time `clear()` and one generates vectors; SlotDex batch timing includes cleanup and `slot_write` accumulates entries. Trie remove benches construct fixtures inside timed closures. Versioned GC repeatedly verifies a graph already cleaned before timing; its separate remove fixture is restored before timing.
- **Reason**: These choices affect interpretation and disk usage. `make bench` removes its scratch directory afterward, but samples can still see accumulated state. Changing the workloads requires separate benchmark validation.

---

### [LOW] evaluations: the stock geometry probe prints shared-cache capacities without asserting them
- **Where**: `docs/evaluations/v18-tree-v5/stock/geometry.rs` (`main`)
- **What**: The stock tree report says the probe confirmed 16 shards, a 16 MiB shard write buffer, four immutable generations and 268,435,456 bytes for each shared cache store. The probe asserts only the first three; the segmented and overflow capacities are printed, so a capacity change still exits successfully.
- **Reason**: The probe's printed geometry is recorded in `stock/host.json` under `final_observed_geometry`, and that receipt carries the probe's SHA-256. Adding assertions would change the recorded probe identity and invalidate the historical evidence it documents. The probe is a reproduction aid for a named revision, not a live workspace gate.

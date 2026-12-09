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
- **Where**: `strata/src/common/ende.rs` (`KeyEnDe`, `ValueEnDe` blanket impls, `postcard_key`, `try_postcard_key`); `strata/src/basic/mapx/mod.rs` (`Mapx` lookups and `MapxBatch`); `strata/src/dagmap/typed.rs` (`get`, `insert`, `remove`); `strata/src/vecdex/mod.rs` (user-key encoding and batch insertion); `strata/docs/maps.md#blanket-serde-codec-limits`.
- **Status**: Open pending explicit acceptance of the public-API and
  storage-format break. The blanket `KeyEnDe` and `ValueEnDe` implementations
  remain in this release, all package versions stay at 19.0.9, and the
  compatible documentation and migration plan are delivered. Only the user
  can accept the replacement and major-release migration.
- **What**: The blanket codecs assume serde representations are canonical, injective and decodable. `SocketAddrV6` serialization omits `flowinfo` and `scope_id`, so distinct addresses can overwrite one key and values lose those fields. Equal `PathBuf` values `"a/b"` and `"a//b"` encode differently and can occupy separate rows. An exhausted `255u8..=255u8` and a fresh `0u8..=255u8` both encode as `[0, 255]`, and the exhausted value decodes as nonempty. `serde_json::Value::Bool(false)` and numeric zero both encode as `[0]`; a successfully encoded JSON number cannot be decoded by postcard because its deserializer needs `deserialize_any`. The socket, path, range and JSON cases were reproduced. VecDex batch key collapse is source-traced.
- **Why**: `KeyEnDe` requires equal keys to encode identically and distinct keys differently; `ValueEnDe` requires a lossless round trip. Automatically accepted types violate those contracts, allowing overwritten or unreachable rows and unreadable or altered values.
- **Suggested fix**: Replace blanket implementations with explicit canonical codecs for supported types and an opt-in wrapper for arbitrary serde types. Encode all socket fields, canonicalize paths, represent exhausted ranges distinctly or exclude them, and reject or support self-describing JSON values. Regression: test each collision and round trip, including JSON false versus zero and JSON value decoding, plus VecDex batch retention. This is a public API and wire-format change requiring a major-release migration plan. Previously discarded socket fields and old exhausted-range state cannot be recovered. Detect conflicts before rewriting path keys because formerly separate rows may normalize to one key. The delivered [`docs/upgrade.md`](upgrade.md#blanket-serde-codec-limitations) and [`strata/docs/maps.md`](../strata/docs/maps.md#blanket-serde-codec-limits) describe the affected types, data loss, and the required backup/export/import/rollback steps.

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

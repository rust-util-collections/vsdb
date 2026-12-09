# Map keys, aliases and value guards

## Aliases and write-back

- Check the write exclusion required by `shadow()`. Disjoint keys may be
  written through aliases of a plain map. Writes to the same key and
  structural edits spanning multiple keys require the documented exclusion.
- Both occupied and vacant `Entry` variants retain an exclusive map borrow.
  A `ValueGuard` writes back a vacant insertion or a value accessed through
  `DerefMut`. Debug builds diagnose interior mutations through a shared
  dereference.
- Trace `UnwindMark::interrupted()` when a guard drops. A panic that began
  after the guard was created and is still unwinding at its drop discards
  the edit. A guard created inside an already-unwinding destructor retains
  its normal write-back behavior, and a panic the caller caught while the
  guard lived cannot be observed, so its later drop writes back.
  [Guard implementation](../../../strata/src/common/guard.rs)

## Key and value encoding

- Check that postcard key bytes are canonical. Codecs are explicit: a serde
  derive alone confers neither `KeyEnDe` nor `ValueEnDe`. Application types
  opt in with `impl_canonical_key!` (canonical, injective, exact decode) or
  `impl_lossless_value!` (exact round trip). The key trait requires `Eq`;
  floats and unordered maps and sets are not supported keys. Ordered keys
  use `KeyEnDeOrdered` with explicit integer widths. The ordered integer
  encodings exclude `usize` and `isize`.
- Excluded codecs must not creep back in through containers. `Vec<T>`,
  `Option<T>`, `Box<T>` and fixed arrays require the element codec and its
  postcard marker, so `Vec<serde_json::Value>` and arrays of excluded forms
  stay invalid. Scoped socket keys/values need
  `SocketAddrKey`/`SocketAddrValue`, path keys need `CanonicalPath` (the
  newtypes compose in those containers and in opt-in application structs),
  bare `SocketAddrV4` stays supported, and inclusive ranges and JSON values
  are excluded.
- Check borrowed lookups against their owning `KeyLookup<Q>` or
  `OrderedKeyLookup<Q>` implementation. Postcard arrays omit the length
  prefix encoded for byte vectors. A wrong-length slice must miss an exact
  fixed-array key on both reads and writes.
- Exercise `postcard_key` when the fixed stack buffer fills.
  `postcard::to_slice` can return `CollectStrError` from `collect_str`
  as well as `SerializeBufferFull`. Both take the heap fallback.
- VecDex batch preflight rejects unequal keys whose encoded bytes are equal
  instead of collapsing them. Keep equal keys encoding identically, and
  check the error occurs before the first chunk commits.
- Typed equality compares decoded values, including values with more than
  one byte representation. For hand-coded nodes, check field order in both
  directions and exercise round trips. Use frozen fixtures for changes to
  persistent layouts. [Key codecs](../../../strata/src/common/ende.rs) · [Type tags and strict decoding](../compatibility-policy.md#typed-handle-tags-and-wire-decoders)

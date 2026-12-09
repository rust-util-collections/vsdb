# Maps and values

Use `Mapx` for exact lookups, `MapxOrd` for ordered ranges,
`MapxOrdRawKey` for byte keys and `Orphan` for a single value. Each handle
opens a persistent collection in one namespace. [Placement and handle restoration](../../docs/namespaces.md#create-capture-and-restore)

## Mapx

`Mapx<K, V>` looks up keys by their encoded bytes. Its iterator visits
encoded-key order, which can differ from the Rust key type's sort order.

```rust
use vsdb::Mapx;

let mut counts = Mapx::<String, u64>::new();
counts.insert(&"pears".into(), &3);
assert_eq!(counts.get("pears"), Some(3));
```

Borrowed lookups use the stored key type's encoding. `String` accepts `str`.
Byte keys (`Vec<u8>`, `Box<[u8]>`) accept byte slices for `get`, `get_mut`,
`contains_key`, and `remove`. Fixed arrays `[u8; N]` also accept byte slices,
but `Mapx`'s blanket codec is serde, which implements arrays only through
length 32: `Mapx<[u8; 32], V>` works, while `Mapx<[u8; 33], V>` does not
compile. Use `MapxOrd<[u8; N], V>`, whose ordered key codec supports every
`N`, when a longer fixed-width key is required. An array key matches only a
slice of the same length with the same contents, and it is stored as exactly
those `N` bytes.

```rust
use vsdb::Mapx;

let mut scores = Mapx::<[u8; 2], u64>::new();
scores.insert(b"GB", &7);
assert_eq!(scores.get(b"GB".as_slice()), Some(7));
assert_eq!(scores.get(b"G".as_slice()), None);
```

Implement `KeyLookup<Q>` or `OrderedKeyLookup<Q>` on the owning key type to
add a borrowed exact-match form. Equal keys must have a canonical encoding. The
blanket implementation for serde-encoded equality keys requires `Eq + Hash`.

`Clone` and `clone_in` copy every outer row. A value that is itself a nested
collection is stored as its encoded handle, so the copy still refers to the
source child rather than a new one. Copy nested collections explicitly when
the destination needs independent storage.

## MapxOrd

`MapxOrd<K, V>` uses an order-preserving key encoding. Iteration, ranges,
`first()` and `last()` follow that order. Maps with `String` keys also
accept string-slice bounds such as `map.range("a".."z")`.

```rust
use vsdb::MapxOrd;

let mut counts = MapxOrd::<i32, u64>::new();
counts.insert(&3, &30);
counts.insert(&1, &10);
counts.insert(&2, &20);

assert_eq!(counts.range(1..3).collect::<Vec<_>>(), [(1, 10), (2, 20)]);
assert_eq!(counts.last(), Some((3, 30)));
```

Unlike `Mapx`, `MapxOrd` uses an explicit order-preserving `[u8; N]` codec,
so any array length is supported and each array is stored as its `N` raw
bytes. A borrowed `&[u8]` query must have exactly that length.

## Single values and byte keys

Use `Orphan<T>` for a standalone value and `MapxOrdRawKey<V>` for a typed
value indexed by ordered application-defined bytes.

```rust
use vsdb::{MapxOrdRawKey, Orphan};

let mut visits = Orphan::new(0_u64);
visits.update(|count| *count += 1).unwrap();
assert_eq!(visits.get_value(), 1);

let mut status = MapxOrdRawKey::new();
status.insert(b"/index", &200_u16);
assert_eq!(status.get(b"/index"), Some(200));
```

`Orphan::new_in(&ns, value)` places the value map in `ns` and encodes the
initial value inside that namespace's scope, so a codec that creates nested
collections keeps them in the same namespace.

## Basic collection read views

Use `map.reader()` to share access while the original handle keeps writing.
The reader retains the namespace. Each call to `read_view()` captures one
committed state for lookups and iteration. Ordered views also support
ranges. An `OrphanReader` reads the current value on each `get()`.

```rust
use vsdb::Mapx;

let mut balances = Mapx::<u32, u64>::new();
balances.insert(&1, &5);
let reader = balances.reader();
let before = reader.read_view();

balances.update(&1, |balance| *balance += 2).unwrap();
assert_eq!(before.get(&1), Some(5));
assert_eq!(reader.read_view().get(&1), Some(7));
```

## Edit a value

Mutable value guards write back after a mutable dereference or a vacant
insertion. Use `update` or `guard.commit()` to receive encoding and storage
errors. Mutate a `RefCell` via the guard's mutable dereference. Debug builds
diagnose interior changes made through a shared dereference.

Infallible insertion points (`insert` on the maps and their batches, DAG
insertion, `Orphan::new` and `Orphan::set_value`) encode eagerly and panic if
the key or value codec fails. Call `KeyEnDe::try_with_encoded_key` or
`ValueEnDe::encode_value_into` first to observe that failure. Dropping a
dirty or vacant guard without calling `commit()` also panics when write-back
fails; `update` and `guard.commit()` report the error instead. An encoding
failure occurs before publication and leaves the previous bytes unchanged; a
persistence failure after WAL append begins has an ambiguous recovery
outcome.

## Blanket serde codec limits

Application keys in `Mapx`, `MapxBatch`, `DagMap` and `VecDex`, and all typed
values, use the blanket serde codecs by default. `Orphan<T>` has no
application key: it stores one typed value at the fixed raw key `[]`, and only
that value is encoded. The blanket implementations cover every type that
implements `Serialize + DeserializeOwned` (and `Eq + Hash` for keys), so
Rust's coherence rules reject an explicit `KeyEnDe` or `ValueEnDe`
implementation for any such type with `E0119`. An application can supply an
explicit codec for a wrapper or domain type that does not implement the
corresponding serde traits, or does not implement `Hash` for a key; that
explicit implementation determines its own encoding.

For applications that keep the blanket implementations, those codecs require
a canonical, injective key encoding and a lossless value round trip, which not
every serde type satisfies. Known cases include
`SocketAddrV6` (drops `flowinfo` and `scope_id`), non-canonical `PathBuf`
spellings, exhausted ranges that alias fresh ranges, and self-describing
JSON values. Distinct keys can therefore overwrite each other, and values can
lose fields or fail to decode. Keep persisted application types within the
canonical, lossless subset described in the migration guide.
[Codec limitations and migration](../../docs/upgrade.md#blanket-serde-codec-limitations)

## Durability fences

Use `commit_sync()` for a durable batch. On `Mapx`, `MapxOrd`,
`MapxOrdRawKey` and `Orphan`, `try_sync_wal()` fences earlier writes on
the collection's shard. [Empty batches, admission and recovery](../../docs/storage.md#batch-visibility-and-durability)

```rust
use vsdb::Orphan;

let mut last_event = Orphan::new(0_u64);
last_event.set_value(&42);
last_event.try_sync_wal().unwrap();
```

Use `collection.namespace().try_sync_wal()?` to fence all shards of a
namespace, including the shard used by a composite index such as `SlotDex`.
The basic collections' `sync_wal()` convenience method panics on errors.

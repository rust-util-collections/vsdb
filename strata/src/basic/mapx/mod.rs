//! Persistent maps for exact lookups. Iteration follows encoded key order.
//!
//! # Examples
//!
//! ```
//! use vsdb::Mapx;
//! # let dir = std::env::temp_dir().join(format!("vsdb-doc-{}", rand::random::<u128>()));
//! # std::fs::create_dir(&dir)?;
//! # vsdb::vsdb_configure(vsdb::VsdbOptions::new(&dir))?;
//!
//! let mut stock = Mapx::<String, u64>::new();
//! stock.insert(&"apples".into(), &3);
//! assert_eq!(stock.get("apples"), Some(3));
//! # std::fs::remove_dir_all(dir)?;
//! # Ok::<(), vsdb::VsdbError>(())
//! ```
//!
//! # Fixed-array keys
//!
//! `Mapx`'s fixed-array key codec composes through the element codec and the
//! serde representation, which implements arrays only through length 32. Use
//! [`MapxOrd`](crate::MapxOrd) for longer fixed-width byte keys; its
//! order-preserving codec supports every `[u8; N]`.
//!
//! ```compile_fail
//! // `[u8; 33]` has no serde array implementation.
//! vsdb::Mapx::<[u8; 33], u8>::new();
//! ```
//!
//! Application-defined serde types are not codecs automatically. Opt keys in
//! with [`impl_canonical_key!`](crate::impl_canonical_key) and values in with
//! [`impl_lossless_value!`](crate::impl_lossless_value).

#[cfg(test)]
mod test;

use crate::{
    basic::{
        mapx_ord::{MapxOrdValues, MapxOrdValuesMut},
        mapx_ord_rawkey::{
            MapxOrdRawKey, MapxOrdRawKeyBatch, MapxOrdRawKeyIter, MapxOrdRawKeyIterMut,
            ValueMut,
        },
    },
    common::{
        ende::{KeyEnDe, KeyLookup, ValueEnDe},
        error::Result,
        macros::define_map_wrapper,
    },
};
use std::marker::PhantomData;

define_map_wrapper! {
    #[doc = "A persistent map for exact key lookups."]
    #[doc = ""]
    #[doc = "# Key determinism"]
    #[doc = ""]
    #[doc = "`K` must encode deterministically. Do not use `HashMap`, `HashSet`,"]
    #[doc = "or wrappers containing them as keys; their randomized iteration order"]
    #[doc = "can produce different storage bytes for logically equal keys."]
    #[doc = ""]
    #[doc = "# Fixed-array keys"]
    #[doc = ""]
    #[doc = "The blanket serde codec supports `[u8; N]` keys only for `N <= 32`."]
    #[doc = "Use [`MapxOrd`](crate::MapxOrd) for longer arrays."]
    pub struct Mapx<K, V> {
        inner: MapxOrdRawKey<V>,
        _p: PhantomData<K>,
    }
    where K: KeyEnDe, V: ValueEnDe
}

impl<K, V> Mapx<K, V>
where
    K: KeyEnDe,
    V: ValueEnDe,
{
    /// Retrieves a value from the map for a given key.
    ///
    /// Supports `&str` for `String` keys and `&[u8]` for `Vec<u8>`,
    /// `Box<[u8]>`, or `[u8; N]` keys. Array queries must have length `N`;
    /// other lengths miss. Other borrowed forms must satisfy [`KeyLookup`]'s
    /// encoding contract.
    ///
    /// # Panics
    ///
    /// Panics if the key cannot be serialized. Fixed-array keys are bounded
    /// by serde's `0..=32` length support; `&[u8]` queries must have the
    /// array's length to match.
    #[inline(always)]
    pub fn get<Q>(&self, key: &Q) -> Option<V>
    where
        K: KeyLookup<Q>,
        Q: ?Sized,
    {
        K::with_lookup(key, |bytes| self.inner.get(bytes)).flatten()
    }

    /// Retrieves a mutable reference to a value in the map (borrowed key
    /// forms as in [`get`](Self::get)).
    ///
    /// # Panics
    ///
    /// Panics if the key cannot be serialized.
    #[inline(always)]
    pub fn get_mut<Q>(&mut self, key: &Q) -> Option<ValueMut<'_, V>>
    where
        K: KeyLookup<Q>,
        Q: ?Sized,
    {
        K::with_lookup(key, |bytes| self.inner.get_mut(bytes)).flatten()
    }

    /// Edits a present value and returns any encoding or storage error.
    pub fn update<Q: ?Sized, R>(
        &mut self,
        key: &Q,
        f: impl FnOnce(&mut V) -> R,
    ) -> Result<Option<R>>
    where
        K: KeyLookup<Q>,
    {
        crate::common::ensure_writable(&self.namespace(), "value update")?;
        Ok(K::try_with_lookup(key, |bytes| self.inner.update(bytes, f))?.flatten())
    }

    /// Checks if the map contains a value for the specified key (borrowed
    /// key forms as in [`get`](Self::get)).
    ///
    /// # Panics
    ///
    /// Panics if the key cannot be serialized.
    #[inline(always)]
    pub fn contains_key<Q>(&self, key: &Q) -> bool
    where
        K: KeyLookup<Q>,
        Q: ?Sized,
    {
        K::with_lookup(key, |bytes| self.inner.contains_key(bytes)).unwrap_or(false)
    }

    /// Inserts a key-value pair into the map.
    ///
    /// # Panics
    ///
    /// Panics if the key or value cannot be serialized, if the map is in
    /// read-only mode, or if the engine rejects the write. Use
    /// [`KeyEnDe::try_with_encoded_key`] or [`ValueEnDe::encode_value_into`]
    /// to observe a serialization failure before choosing a fallible
    /// collection operation.
    #[inline(always)]
    pub fn insert(&mut self, key: &K, value: &V) {
        key.with_encoded_key(|k| self.inner.insert(k, value))
    }

    /// Gets an entry for a given key, allowing for in-place modification.
    ///
    /// # Panics
    ///
    /// Panics if the key cannot be serialized, or if a slice addresses a
    /// fixed-array key and does not have the array's exact length.
    #[inline(always)]
    pub fn entry<Q: ?Sized>(&mut self, key: &Q) -> Entry<'_, V>
    where
        K: KeyLookup<Q>,
    {
        K::with_lookup(key, |bytes| self.inner.entry(bytes)).expect("invalid key length")
    }

    /// Returns an iterator over the map's entries.
    #[inline(always)]
    pub fn iter(&self) -> MapxIter<'_, K, V> {
        MapxIter {
            iter: self.inner.iter(),
            _p: PhantomData,
        }
    }

    /// Returns a mutable iterator over the map's entries.
    #[inline(always)]
    pub fn iter_mut(&mut self) -> MapxIterMut<'_, K, V> {
        MapxIterMut {
            inner: self.inner.iter_mut(),
            _p: PhantomData,
        }
    }

    /// Returns an iterator over the map's values.
    #[inline(always)]
    pub fn values(&self) -> MapxValues<'_, V> {
        MapxValues {
            inner: self.inner.iter(),
        }
    }

    /// Returns a mutable iterator over the map's values.
    #[inline(always)]
    pub fn values_mut(&mut self) -> MapxValuesMut<'_, V> {
        MapxValuesMut {
            inner: self.inner.iter_mut(),
            _p: PhantomData,
        }
    }

    /// Removes a key from the map (borrowed key forms as in
    /// [`get`](Self::get)).
    ///
    /// # Panics
    ///
    /// Panics if the key cannot be serialized.
    #[inline(always)]
    pub fn remove<Q>(&mut self, key: &Q)
    where
        K: KeyLookup<Q>,
        Q: ?Sized,
    {
        K::with_lookup(key, |bytes| self.inner.remove(bytes));
    }

    /// Stages inserts and removals for one atomic commit.
    ///
    /// A failed [`commit`](MapxBatch::commit) consumes
    /// the buffered operations. Preflight rejections leave them unapplied;
    /// persistence errors can be ambiguous after recovery and must not be
    /// retried automatically.
    ///
    /// # Examples
    ///
    /// ```
    /// use vsdb::Mapx;
    /// # let dir = std::env::temp_dir().join(format!("vsdb-doc-{}", rand::random::<u128>()));
    /// # std::fs::create_dir(&dir)?;
    /// # vsdb::vsdb_configure(vsdb::VsdbOptions::new(&dir))?;
    ///
    /// let mut stock = Mapx::new();
    /// let mut batch = stock.batch();
    /// batch.insert(&1, &3);
    /// batch.insert(&2, &5);
    /// batch.commit()?;
    ///
    /// assert_eq!(stock.get(&1), Some(3));
    /// assert_eq!(stock.get(&2), Some(5));
    /// # std::fs::remove_dir_all(dir)?;
    /// # Ok::<(), vsdb::VsdbError>(())
    /// ```
    #[inline(always)]
    pub fn batch(&mut self) -> MapxBatch<'_, K, V> {
        MapxBatch {
            inner: self.inner.batch(),
            _marker: PhantomData,
        }
    }

    /// Returns an iterator over the map's keys.
    ///
    /// Decodes only `K` — unlike `iter().map(|(k, _)| k)`, the value
    /// bytes are never decoded and discarded (see
    /// `MapxOrdRawKey::keys`'s doc comment for why this matters for
    /// nested-VSDB-collection value types).
    #[inline(always)]
    pub fn keys(&self) -> impl DoubleEndedIterator<Item = K> + '_ {
        self.inner.keys().map(|k| K::decode_key(&k).unwrap())
    }
}

impl<'a, K, V> IntoIterator for &'a Mapx<K, V>
where
    K: KeyEnDe,
    V: ValueEnDe,
{
    type Item = (K, V);
    type IntoIter = MapxIter<'a, K, V>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

////////////////////////////////////////////////////////////////////
////////////////////////////////////////////////////////////////////

// Hand-written rather than `#[derive(PartialEq, Eq)]`: a derive would
// compare the *encoded* bytes of both `K` and `V` (postcard encoding is
// not injective on decoded value in general — e.g. `0.0_f64` and
// `-0.0_f64` encode to different bytes despite comparing equal, while
// distinct NaN bit patterns can compare unequal despite identical
// bytes), silently diverging from `K`/`V`'s own logical `PartialEq`.
// Comparing through `self.inner` (raw key bytes + *decoded* `V`)
// side-steps needing `K: PartialEq` at all — `K`'s encoding is already
// required to be deterministic and injective for the map's basic
// correctness, so byte-identical keys are logically identical keys —
// while still fixing the decoded-value comparison for `V`.
impl<K, V> PartialEq for Mapx<K, V>
where
    K: KeyEnDe,
    V: ValueEnDe + PartialEq,
{
    fn eq(&self, other: &Self) -> bool {
        self.inner.iter().eq(other.inner.iter())
    }
}

impl<K, V> Eq for Mapx<K, V>
where
    K: KeyEnDe,
    V: ValueEnDe + Eq,
{
}

////////////////////////////////////////////////////////////////////
////////////////////////////////////////////////////////////////////

impl<'a, K, V> IntoIterator for &'a mut Mapx<K, V>
where
    K: KeyEnDe,
    V: ValueEnDe,
{
    type Item = (K, ValueIterMut<'a, V>);
    type IntoIter = MapxIterMut<'a, K, V>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter_mut()
    }
}

/// A batch entry for `Mapx`.
pub struct MapxBatch<'a, K, V>
where
    K: KeyEnDe,
    V: ValueEnDe,
{
    inner: MapxOrdRawKeyBatch<'a, V>,
    _marker: PhantomData<K>,
}

impl<'a, K, V> MapxBatch<'a, K, V>
where
    K: KeyEnDe,
    V: ValueEnDe,
{
    /// Insert a key-value pair into the batch.
    ///
    /// # Panics
    ///
    /// Panics if the key or value cannot be serialized. The batch is built
    /// eagerly, so encode with [`KeyEnDe::try_with_encoded_key`] or
    /// [`ValueEnDe::encode_value_into`] first when a serialization failure
    /// must be reported instead of unwinding.
    pub fn insert(&mut self, key: &K, value: &V) {
        key.with_encoded_key(|k| self.inner.insert(k, value));
    }

    /// Remove a key in the batch.
    ///
    /// # Panics
    ///
    /// Panics if the key cannot be serialized. The batch is built eagerly, so
    /// encode with [`KeyEnDe::try_with_encoded_key`] first when a
    /// serialization failure must be reported instead of unwinding.
    pub fn remove(&mut self, key: &K) {
        key.with_encoded_key(|k| self.inner.remove(k));
    }

    /// Commit the batch.
    pub fn commit(self) -> Result<()> {
        self.inner.commit()
    }

    /// Atomically publishes the batch after synchronizing its shard WAL.
    /// An empty batch does not fence earlier writes. Persistence failures can
    /// be ambiguous after recovery; they must not be retried automatically.
    pub fn commit_sync(self) -> Result<()> {
        self.inner.commit_sync()
    }
}

/////////////////////////////////////////////////////////////////////////////
/////////////////////////////////////////////////////////////////////////////

/// An iterator over the entries of a `Mapx`.
pub struct MapxIter<'a, K, V>
where
    K: KeyEnDe,
    V: ValueEnDe,
{
    iter: MapxOrdRawKeyIter<'a, V>,
    _p: PhantomData<K>,
}

impl<K, V> Iterator for MapxIter<'_, K, V>
where
    K: KeyEnDe,
    V: ValueEnDe,
{
    type Item = (K, V);
    fn next(&mut self) -> Option<Self::Item> {
        self.iter
            .next()
            .map(|(k, v)| (<K as KeyEnDe>::decode_key(&k).unwrap(), v))
    }
}

impl<K, V> DoubleEndedIterator for MapxIter<'_, K, V>
where
    K: KeyEnDe,
    V: ValueEnDe,
{
    fn next_back(&mut self) -> Option<Self::Item> {
        self.iter
            .next_back()
            .map(|(k, v)| (<K as KeyEnDe>::decode_key(&k).unwrap(), v))
    }
}

/////////////////////////////////////////////////////////////////////////////
/////////////////////////////////////////////////////////////////////////////

/// A mutable iterator over the entries of a `Mapx`.
pub struct MapxIterMut<'a, K, V>
where
    K: KeyEnDe,
    V: ValueEnDe,
{
    inner: MapxOrdRawKeyIterMut<'a, V>,
    _p: PhantomData<K>,
}

impl<'a, K, V> Iterator for MapxIterMut<'a, K, V>
where
    K: KeyEnDe,
    V: ValueEnDe,
{
    type Item = (K, ValueIterMut<'a, V>);
    fn next(&mut self) -> Option<Self::Item> {
        self.inner
            .next()
            .map(|(k, v)| (<K as KeyEnDe>::decode_key(&k).unwrap(), v))
    }
}

impl<K, V> DoubleEndedIterator for MapxIterMut<'_, K, V>
where
    K: KeyEnDe,
    V: ValueEnDe,
{
    fn next_back(&mut self) -> Option<Self::Item> {
        self.inner
            .next_back()
            .map(|(k, v)| (<K as KeyEnDe>::decode_key(&k).unwrap(), v))
    }
}

/////////////////////////////////////////////////////////////////////////////
/////////////////////////////////////////////////////////////////////////////

type MapxValues<'a, V> = MapxOrdValues<'a, V>;
type MapxValuesMut<'a, V> = MapxOrdValuesMut<'a, V>;

pub use super::mapx_ord_rawkey::{Entry, OccupiedEntry, VacantEntry, ValueIterMut};

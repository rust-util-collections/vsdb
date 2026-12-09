//! A single persistent value.
//!
//! # Examples
//!
//! ```
//! use vsdb::Orphan;
//! # let dir = std::env::temp_dir().join(format!("vsdb-doc-{}", rand::random::<u128>()));
//! # std::fs::create_dir(&dir)?;
//! # vsdb::vsdb_configure(vsdb::VsdbOptions::new(&dir))?;
//!
//! let mut visits = Orphan::new(0_u64);
//! visits.update(|count| *count += 1)?;
//! assert_eq!(visits.get_value(), 1);
//! # std::fs::remove_dir_all(dir)?;
//! # Ok::<(), vsdb::VsdbError>(())
//! ```

#[cfg(test)]
mod test;

use crate::{
    ValueEnDe,
    basic::mapx_ord_rawkey::{self, MapxOrdRawKey},
    common::{InstanceId, Namespace, SingleMap, error::Result},
};
use serde::{Deserialize, Serialize};
use std::{
    cmp::Ordering,
    ops::{
        Add, AddAssign, BitAnd, BitAndAssign, BitOr, BitOrAssign, BitXor, BitXorAssign,
        Deref, DerefMut, Div, DivAssign, Mul, MulAssign, Neg, Not, Rem, RemAssign, Shl,
        ShlAssign, Shr, ShrAssign, Sub, SubAssign,
    },
};
use vsdb_core::MapxRaw;

////////////////////////////////////////////////////////////////////
////////////////////////////////////////////////////////////////////

/// Stores one typed value in its own persistent map.
#[derive(Debug)]
pub struct Orphan<T> {
    inner: MapxOrdRawKey<T>,
}

impl<T: ValueEnDe> Serialize for Orphan<T> {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        crate::common::serialize_prefix_handle::<Self, S>(
            crate::common::SingleMap::raw(&self.inner),
            &[],
            serializer,
        )
    }
}

impl<T> Orphan<T> {
    fn open_frame(frame: crate::common::PrefixFrame<'_>) -> Result<Self> {
        let inner: MapxOrdRawKey<T> = crate::common::basic_inner(frame)?;
        if !SingleMap::raw(&inner).try_contains_key([])? {
            return Err(crate::VsdbError::Corrupt {
                detail: "missing orphan value".into(),
            });
        }
        Ok(Self { inner })
    }
}

impl<'de, T: ValueEnDe> Deserialize<'de> for Orphan<T> {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        crate::common::deserialize_prefix_handle::<Self, _, _>(
            deserializer,
            Self::open_frame,
        )
    }
}

////////////////////////////////////////////////////////////////////
////////////////////////////////////////////////////////////////////

impl<T> Orphan<T>
where
    T: ValueEnDe,
{
    /// [`new`](Self::new) placed in `ns`.
    ///
    /// The initial value is encoded inside `ns`'s scope so a codec that
    /// creates nested collections observes the requested placement.
    ///
    /// # Panics
    ///
    /// Panics if the value cannot be serialized, if the map is in read-only
    /// mode, or if the engine rejects the write.
    pub fn new_in(ns: &Namespace, v: T) -> Self {
        ns.scope(|| Self::new_with_inner(MapxOrdRawKey::new_in(ns), v))
    }

    /// The namespace this value lives in.
    pub fn namespace(&self) -> Namespace {
        self.inner.namespace()
    }

    /// Makes prior successful writes to this value's shard durable without
    /// forcing a memtable flush. Other maps on that shard are synchronized too;
    /// other shards are unaffected. A read-only handle is a no-op.
    ///
    /// # Panics
    ///
    /// Panics on engine synchronization errors. Use
    /// [`try_sync_wal`](Self::try_sync_wal) to handle them.
    pub fn sync_wal(&self) {
        self.inner.sync_wal();
    }

    /// Fallible form of [`sync_wal`](Self::sync_wal).
    pub fn try_sync_wal(&self) -> Result<()> {
        self.inner.try_sync_wal()
    }

    /// Deep-copies this value into a brand-new instance placed in `ns`
    /// — the cross-namespace form of `Clone` (mirroring
    /// [`new`](Self::new) vs [`new_in`](Self::new_in)).
    ///
    /// If the stored value is itself a serialized collection handle, the copy
    /// preserves its bytes, so the copied value still names the source child.
    /// Copy that nested collection explicitly for independent storage.
    ///
    /// # Errors
    ///
    /// If an engine-level write fails.
    pub fn clone_in(&self, ns: &Namespace) -> Result<Self> {
        if !self.raw().try_contains_key([])? {
            return Err(crate::VsdbError::Corrupt {
                detail: "missing orphan value".into(),
            });
        }
        Ok(Self {
            inner: self.inner.clone_in(ns)?,
        })
    }

    /// Creates a new `Orphan` with an initial value.
    ///
    /// # Panics
    ///
    /// Panics if the value cannot be serialized, if the map is in read-only
    /// mode, or if the engine rejects the write.
    pub fn new(v: T) -> Self {
        Self::new_with_inner(MapxOrdRawKey::new(), v)
    }

    fn new_with_inner(mut inner: MapxOrdRawKey<T>, v: T) -> Self {
        inner.insert([], &v);
        Self { inner }
    }

    pub(crate) fn raw(&self) -> &MapxRaw {
        SingleMap::raw(&self.inner)
    }

    /// Reads and decodes the stored value.
    pub fn get_value(&self) -> T {
        self.inner.get([]).unwrap()
    }

    /// Sets the inner value.
    ///
    /// # Panics
    ///
    /// Panics if the value cannot be serialized, if the map is in read-only
    /// mode, or if the engine rejects the write.
    pub fn set_value(&mut self, v: &T) {
        self.inner.insert([], v);
    }

    pub fn update<R>(&mut self, f: impl FnOnce(&mut T) -> R) -> Result<R> {
        crate::common::ensure_writable(&self.namespace(), "value update")?;
        let inner =
            self.inner
                .try_get_mut(&[])?
                .ok_or_else(|| crate::VsdbError::Corrupt {
                    detail: "missing orphan value".into(),
                })?;
        let mut guard = ValueMut { inner };
        let result = f(&mut guard);
        guard.commit()?;
        Ok(result)
    }

    /// Returns a write-back guard with the same rules as [`MapxOrdRawKey::get_mut`].
    /// An untouched guard preserves the stored bytes.
    ///
    /// # Example
    ///
    /// ```
    /// use vsdb::Orphan;
    /// # let dir = std::env::temp_dir().join(format!("vsdb-doc-{}", rand::random::<u128>()));
    /// # std::fs::create_dir(&dir)?;
    /// # vsdb::vsdb_configure(vsdb::VsdbOptions::new(&dir))?;
    ///
    /// let mut visits = Orphan::new(10_u64);
    /// *visits.get_mut() += 1;
    /// assert_eq!(visits.get_value(), 11);
    /// # std::fs::remove_dir_all(dir)?;
    /// # Ok::<(), vsdb::VsdbError>(())
    /// ```
    pub fn get_mut(&mut self) -> ValueMut<'_, T> {
        ValueMut {
            inner: self.inner.get_mut([]).unwrap(),
        }
    }

    /// Checks if this `Orphan` instance is the same as another.
    #[inline(always)]
    pub fn is_the_same_instance(&self, other_hdr: &Self) -> bool {
        self.inner.is_the_same_instance(&other_hdr.inner)
    }

    /// Returns the unique instance ID of this `Orphan`.
    #[inline(always)]
    pub fn instance_id(&self) -> InstanceId {
        self.inner.instance_id()
    }

    /// Persists this instance's metadata to disk so that it can be
    /// recovered later via [`from_meta`](Self::from_meta).
    ///
    /// Returns the `instance_id` that should be passed to `from_meta`.
    pub fn save_meta(&self) -> Result<InstanceId> {
        let id = self.raw().try_instance_id()?;
        crate::common::save_instance_meta(id, self)?;
        Ok(id)
    }

    /// Recovers an `Orphan` instance from previously saved metadata.
    ///
    /// The caller must ensure that the underlying VSDB database still
    /// contains the data referenced by this instance ID.
    ///
    /// The recovered handle addresses the same value slot. Serialize writes
    /// across all restored handles, or use [`reader`](Self::reader) for an
    /// independently owned immutable handle.
    pub fn from_meta(instance_id: impl Into<InstanceId>) -> Result<Self> {
        let id = instance_id.into();
        crate::common::load_instance_meta_checked(
            id,
            Self::open_frame,
            Self::instance_id,
        )
    }
}

// Nested handles are values in their own right. The codec reuses the handle's
// v19 serialization and namespace-aware restoration.
impl<T: ValueEnDe> crate::common::ende::PostcardValueSerde for Orphan<T> {}
impl<T: ValueEnDe> ValueEnDe for Orphan<T> {
    fn encode_value_into(&self, dst: &mut Vec<u8>) -> Result<()> {
        crate::common::ende::encode_postcard_value_into(self, dst)
    }
    fn decode_value(bytes: &[u8]) -> Result<Self> {
        crate::common::ende::decode_postcard_exact(bytes)
    }
}

impl<T> Clone for Orphan<T> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl<T: Default + ValueEnDe> Default for Orphan<T> {
    /// Creates an orphan holding `T::default()`.
    ///
    /// # Panics
    ///
    /// Panics if the default value cannot be serialized, if the map is in
    /// read-only mode, or if the engine rejects the write.
    fn default() -> Self {
        let mut hdr = MapxOrdRawKey::new();
        hdr.insert([], &T::default());
        Self { inner: hdr }
    }
}

////////////////////////////////////////////////////////////////////
////////////////////////////////////////////////////////////////////

impl<T> Eq for Orphan<T> where T: ValueEnDe + Eq {}

impl<T> PartialEq for Orphan<T>
where
    T: ValueEnDe + PartialEq,
{
    fn eq(&self, other: &Self) -> bool {
        self.get_value() == other.get_value()
    }
}

impl<T> PartialEq<T> for Orphan<T>
where
    T: ValueEnDe + PartialEq,
{
    fn eq(&self, other: &T) -> bool {
        self.get_value() == *other
    }
}

////////////////////////////////////////////////////////////////////
////////////////////////////////////////////////////////////////////

impl<T> Ord for Orphan<T>
where
    T: ValueEnDe + Ord,
{
    fn cmp(&self, other: &Self) -> Ordering {
        self.get_value().cmp(&other.get_value())
    }
}

impl<T> PartialOrd for Orphan<T>
where
    T: ValueEnDe + Ord,
{
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl<T> PartialOrd<T> for Orphan<T>
where
    T: ValueEnDe + Ord,
{
    fn partial_cmp(&self, other: &T) -> Option<Ordering> {
        self.get_value().partial_cmp(other)
    }
}

////////////////////////////////////////////////////////////////////
////////////////////////////////////////////////////////////////////

// Arithmetic / bit / negation operators only need `ValueEnDe` plus the
// corresponding `std::ops` trait on `T` — requiring `Ord + Eq` here
// would rule out types like `f64` (only `PartialOrd`/`PartialEq`) even
// though the operations themselves are well-defined.  The comparison
// impls above keep their own tighter bounds.
macro_rules! impl_ops {
    ($ops: tt, $fn: tt, $op: tt) => {
        impl<T> $ops for Orphan<T>
        where
            T: ValueEnDe + $ops<Output = T>,
        {
            type Output = T;
            fn $fn(self, other: Self) -> Self::Output {
                self.get_value() $op other.get_value()
            }
        }

        impl<T> $ops<T> for Orphan<T>
        where
            T: ValueEnDe + $ops<Output = T>,
        {
            type Output = T;
            fn $fn(self, other: T) -> Self::Output {
                self.get_value() $op other
            }
        }
    };
    ($ops: tt, $fn: tt, $op: tt, $ops_assign: tt, $fn_assign: tt, $op_assign: tt) => {
        impl_ops!($ops, $fn, $op);

        impl<T> $ops_assign for Orphan<T>
        where
            T: ValueEnDe + $ops_assign,
        {
            fn $fn_assign(&mut self, other: Self) {
                *self.get_mut() $op_assign other.get_value();
            }
        }

        impl<T> $ops_assign<T> for Orphan<T>
        where
            T: ValueEnDe + $ops_assign,
        {
            fn $fn_assign(&mut self, other: T) {
                *self.get_mut() $op_assign other;
            }
        }
    };
    (@$ops: tt, $fn: tt, $op: tt) => {
        impl<T> $ops for Orphan<T>
        where
            T: ValueEnDe + $ops<Output = T>,
        {
            type Output = T;
            fn $fn(self) -> Self::Output {
                $op self.get_value()
            }
        }
    };
}

impl_ops!(Add, add, +, AddAssign, add_assign, +=);
impl_ops!(Sub, sub, -, SubAssign, sub_assign, -=);
impl_ops!(Mul, mul, *, MulAssign, mul_assign, *=);
impl_ops!(Div, div, /, DivAssign, div_assign, /=);
impl_ops!(Rem, rem, %, RemAssign, rem_assign, %=);

impl_ops!(BitAnd, bitand, &, BitAndAssign, bitand_assign, &=);
impl_ops!(BitOr, bitor, |, BitOrAssign, bitor_assign, |=);
impl_ops!(BitXor, bitxor, ^, BitXorAssign, bitxor_assign, ^=);
impl_ops!(Shl, shl, <<, ShlAssign, shl_assign, <<=);
impl_ops!(Shr, shr, >>, ShrAssign, shr_assign, >>=);

impl_ops!(@Not, not, !);
impl_ops!(@Neg, neg, -);

////////////////////////////////////////////////////////////////////
////////////////////////////////////////////////////////////////////

/// A mutable reference to the value of an `Orphan`.
///
/// This struct is returned by `get_mut()` and writes edits made through its
/// mutable dereference back to disk when it is dropped. A panic that began
/// after the guard was created and is still unwinding at its drop discards
/// the edit instead. A guard created during an unwind — for example inside a
/// destructor — writes back normally, and a panic the caller catches while
/// the guard remains alive cannot be observed, so its later drop writes the
/// edit back.
///
/// # Panics
///
/// Dropping a changed guard writes back and panics if the value cannot be
/// encoded or the write fails. Call [`commit`](Self::commit) to receive
/// those errors instead.
pub struct ValueMut<'a, T>
where
    T: ValueEnDe,
{
    inner: mapx_ord_rawkey::ValueMut<'a, T>,
}

impl<T: ValueEnDe> ValueMut<'_, T> {
    /// Writes the buffered edit back, reporting any encoding or storage
    /// error instead of panicking.
    pub fn commit(self) -> Result<()> {
        self.inner.commit()
    }
}

impl<T> Deref for ValueMut<'_, T>
where
    T: ValueEnDe,
{
    type Target = T;
    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl<T> DerefMut for ValueMut<'_, T>
where
    T: ValueEnDe,
{
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.inner
    }
}

////////////////////////////////////////////////////////////////////
////////////////////////////////////////////////////////////////////

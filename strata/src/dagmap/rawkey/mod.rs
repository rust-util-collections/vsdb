//! Parent overlays with byte keys and typed values. A child inherits entries
//! until it overrides or removes them.
//!
//! # Examples
//!
//! ```
//! use vsdb::DagMapRawKey;
//! # let dir = std::env::temp_dir().join(format!("vsdb-doc-{}", rand::random::<u128>()));
//! # std::fs::create_dir(&dir)?;
//! # vsdb::vsdb_configure(vsdb::VsdbOptions::new(&dir))?;
//!
//! let mut prices = DagMapRawKey::new(None);
//! prices.insert(b"apples", &10);
//! let mut sale = DagMapRawKey::new(Some(&mut prices));
//! assert_eq!(sale.get(b"apples"), Some(10));
//!
//! sale.insert(b"apples", &8);
//! assert_eq!(sale.get(b"apples"), Some(8));
//! assert_eq!(prices.get(b"apples"), Some(10));
//! # std::fs::remove_dir_all(dir)?;
//! # Ok::<(), vsdb::VsdbError>(())
//! ```

#[cfg(test)]
mod test;

use crate::{
    DagMapId, DagMapRaw, ValueEnDe,
    common::{InstanceId, error::Result},
    dagmap::raw,
};
use serde::{Deserialize, Serialize};
use std::marker::PhantomData;
use vsdb_core::common::RawBytes;

type DagHead<V> = DagMapRawKey<V>;

/// A persistent overlay map with byte keys and typed values.
/// Create nodes explicitly with [`Self::new`], which writes to disk.
/// Cloning copies the complete connected graph independently. See [`DagMapRaw`].
#[derive(Debug)]
pub struct DagMapRawKey<V> {
    pub(super) inner: DagMapRaw,
    pub(super) _p: PhantomData<V>,
}

impl<V> Clone for DagMapRawKey<V> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            _p: PhantomData,
        }
    }
}

// A nested keyed DAG node is a value in its own right. The codec reuses the
// handle's v19 serialization and namespace-aware restoration.
impl<V: ValueEnDe> crate::common::ende::PostcardValueSerde for DagMapRawKey<V> {}
impl<V: ValueEnDe> ValueEnDe for DagMapRawKey<V> {
    fn encode_value_into(&self, dst: &mut Vec<u8>) -> Result<()> {
        crate::common::ende::encode_postcard_value_into(self, dst)
    }
    fn decode_value(bytes: &[u8]) -> Result<Self> {
        crate::common::ende::decode_postcard_exact(bytes)
    }
}

impl<V: ValueEnDe> Serialize for DagMapRawKey<V> {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        // `V` is phantom-only, so the typed-handle envelope (tagged with
        // `DagMapRawKey<V>`) is the only guard against restoring the map
        // under a different value type.
        self.inner.serialize_as::<Self, _>(serializer)
    }
}

impl<'de, V: ValueEnDe> Deserialize<'de> for DagMapRawKey<V> {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        crate::common::deserialize_prefix_handle::<Self, _, _>(deserializer, |frame| {
            Ok(Self {
                inner: DagMapRaw::from_frame(frame)?,
                _p: PhantomData,
            })
        })
    }
}

impl<V> DagMapRawKey<V>
where
    V: ValueEnDe,
{
    /// Places a root in `ns`. A child inherits its parent's namespace and shard.
    pub fn new_in(ns: &crate::common::Namespace, parent: Option<&mut Self>) -> Self {
        Self {
            inner: DagMapRaw::new_in(ns, parent.map(|p| &mut p.inner)),
            _p: PhantomData,
        }
    }

    /// The namespace this structure lives in.
    pub fn namespace(&self) -> crate::common::Namespace {
        self.inner.namespace()
    }

    /// Creates a new `DagMapRawKey`, optionally attached under `parent`.
    ///
    /// See [`DagMapRaw::new`] for the parent-linking semantics
    /// (parented construction inherits the parent's namespace).
    #[inline(always)]
    pub fn new(parent: Option<&mut Self>) -> Self {
        Self {
            inner: DagMapRaw::new(parent.map(|p| &mut p.inner)),
            _p: PhantomData,
        }
    }

    /// Consumes the `DagMapRawKey` and returns the inner `DagMapRaw`.
    #[inline(always)]
    pub fn into_inner(self) -> DagMapRaw {
        self.inner
    }

    /// Deep-copies the connected graph into the target namespace.
    ///
    /// Exclude every concurrent writer through aliases of the graph for the
    /// duration of the copy (see [`DagMapRaw::clone_in`]).
    pub fn clone_in(&self, ns: &crate::Namespace) -> Result<Self> {
        Ok(Self {
            inner: self.inner.clone_in(ns)?,
            _p: PhantomData,
        })
    }

    /// Returns the unique instance ID of this `DagMapRawKey`.
    #[inline(always)]
    pub fn instance_id(&self) -> InstanceId {
        self.inner.instance_id()
    }

    /// Persists this instance's metadata to disk so that it can be
    /// recovered later via [`from_meta`](Self::from_meta).
    ///
    /// One node can be saved through several handle views. The first save
    /// for a node keeps the primary metadata path; a later view writes a
    /// type-tagged sidecar, and once this view has a sidecar every later
    /// save of it rewrites that sidecar so a repeat save repairs the file
    /// that restoring the view selects.
    ///
    /// Returns the `instance_id` that should be passed to `from_meta`.
    pub fn save_meta(&self) -> Result<InstanceId> {
        let id = self.instance_id();
        crate::common::save_typed_instance_meta(id, self)?;
        Ok(id)
    }

    /// Recovers a `DagMapRawKey` instance from previously saved metadata.
    ///
    /// The caller must ensure that the underlying VSDB database still
    /// contains the data referenced by this instance ID.
    pub fn from_meta(instance_id: impl Into<InstanceId>) -> Result<Self> {
        let id = instance_id.into();
        crate::common::load_typed_instance_meta_checked(
            id,
            |frame| {
                Ok(Self {
                    inner: DagMapRaw::from_frame(frame)?,
                    _p: PhantomData,
                })
            },
            Self::instance_id,
        )
    }

    /// Checks if the DAG map is dead.
    #[inline(always)]
    pub fn is_dead(&self) -> bool {
        self.inner.is_dead()
    }

    /// Checks if the DAG map has no children.
    #[inline(always)]
    pub fn no_children(&self) -> bool {
        self.inner.no_children()
    }

    /// Returns the registry IDs accepted by the selective child-prune APIs.
    pub fn child_ids(&self) -> Vec<RawBytes> {
        self.inner.child_ids()
    }

    /// Returns this parent's registry ID for `child`, if present.
    pub fn child_id(&self, child: &Self) -> Option<RawBytes> {
        self.inner.child_id(&child.inner)
    }

    /// Retrieves a value from the DAG map.
    ///
    /// # Panics
    ///
    /// Panics on a storage read failure, metadata that does not decode, or a
    /// value that cannot be decoded (see [`DagMapRaw::get`]).
    #[inline(always)]
    pub fn get(&self, key: impl AsRef<[u8]>) -> Option<V> {
        self.inner.get(key).map(|v| V::decode_value(&v).unwrap())
    }

    /// Retrieves a mutable reference to a value in the DAG map.
    ///
    /// Tombstones are excluded. Empty encodings are valid values.
    /// Mutable dereferences mark the value for write-back.
    pub fn get_mut(&mut self, key: impl AsRef<[u8]>) -> Option<ValueMut<'_, V>> {
        self.inner.get_mut(key).map(ValueMut::occupied)
    }
    /// Edits a present local override and reports encoding or storage errors.
    pub fn update<R>(
        &mut self,
        key: impl AsRef<[u8]>,
        edit: impl FnOnce(&mut V) -> R,
    ) -> Result<Option<R>> {
        crate::common::ensure_writable(&self.namespace(), "value update")?;
        let Some(mut guard) = self
            .inner
            .try_get_mut(key.as_ref())?
            .map(ValueMut::try_occupied)
            .transpose()?
        else {
            return Ok(None);
        };
        let result = edit(&mut guard);
        guard.commit()?;
        Ok(Some(result))
    }

    /// Sets the local value for `key`.
    ///
    /// # Panics
    ///
    /// Panics if the value cannot be serialized, if the node is in read-only
    /// mode, or if the engine rejects the write. Use
    /// [`ValueEnDe::encode_value_into`] to observe a serialization failure.
    #[inline(always)]
    pub fn insert(&mut self, key: impl AsRef<[u8]>, value: &V) {
        self.inner.insert(key, value.encode_value())
    }

    /// Removes the local value and masks any inherited value for `key`.
    #[inline(always)]
    pub fn remove(&mut self, key: impl AsRef<[u8]>) {
        self.inner.remove(key)
    }

    /// Prunes the DAG, merging all nodes in the mainline into the genesis node.
    ///
    /// All phases share one shard WAL. See [`DagMapRaw::prune`] for
    /// the full contract.
    #[inline(always)]
    pub fn prune(self) -> Result<DagHead<V>> {
        self.inner.prune().map(|inner| Self {
            inner,
            _p: PhantomData,
        })
    }

    /// Prunes children that are in the `include_targets` list.
    #[inline(always)]
    pub fn prune_children_include(&mut self, include_targets: &[impl AsRef<DagMapId>]) {
        self.inner.prune_children_include(include_targets);
    }

    /// Prunes children that are not in the `exclude_targets` list.
    #[inline(always)]
    pub fn prune_children_exclude(&mut self, exclude_targets: &[impl AsRef<DagMapId>]) {
        self.inner.prune_children_exclude(exclude_targets);
    }

    /// Destroys the DAG map and all its children, unlinking it from its parent.
    ///
    /// Restored handles observe the persisted unlink. See
    /// [`DagMapRaw::destroy`] for the full semantics.
    #[inline(always)]
    pub fn destroy(&mut self) {
        self.inner.destroy();
    }

    /// Checks if this `DagMapRawKey` instance is the same as another.
    #[inline(always)]
    pub fn is_the_same_instance(&self, other_hdr: &Self) -> bool {
        self.inner.is_the_same_instance(&other_hdr.inner)
    }
}

/////////////////////////////////////////////////////////////////////////////
/////////////////////////////////////////////////////////////////////////////

/// A mutable reference to a value in a `DagMapRawKey`.
pub type ValueMut<'a, V> = crate::common::guard::ValueGuard<V, raw::ValueMut<'a>>;

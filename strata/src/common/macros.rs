//! Internal helper macros for the typed collection wrappers.
//!
//! None of these are part of the public API — they are `pub(crate)`
//! re-exports usable only inside the `vsdb` crate.

macro_rules! define_map_wrapper {
    (
        $(#[$struct_doc:meta])*
        $vis:vis struct $wrapper_name:ident <$($wrapper_generics:tt),*> {
            $inner_vis:vis inner: $inner_type:ty,
            $phantom_field:ident: $phantom_type:ty,
        }
        where $($trait_bounds:tt)+
    ) => {
        $(#[$struct_doc])*
        #[derive(Debug)]
        $vis struct $wrapper_name<$($wrapper_generics),*> {
            $inner_vis inner: $inner_type,
            $phantom_field: $phantom_type,
        }

        // The codec bounds keep an excluded key or value type from naming a
        // serialized handle at all: a v19 handle for such a schema cannot be
        // presented to the v20 reader, even though the type name would still
        // hash to the same tag.
        impl<$($wrapper_generics),*> serde::Serialize for $wrapper_name<$($wrapper_generics),*>
        where
            $($trait_bounds)+
        {
            fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
            where
                S: serde::Serializer,
            {
                let raw = $crate::common::SingleMap::raw(self);
                $crate::common::serialize_prefix_handle::<Self, S>(raw, &[], serializer)
            }
        }

        impl<'de, $($wrapper_generics),*> serde::Deserialize<'de> for $wrapper_name<$($wrapper_generics),*>
        where
            $($trait_bounds)+
        {
            fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
            where
                D: serde::Deserializer<'de>,
            {
                $crate::common::deserialize_prefix_handle(deserializer, |frame| {
                    Ok(Self {
                        inner: $crate::common::basic_inner(frame)?,
                        $phantom_field: std::marker::PhantomData,
                    })
                })
            }
        }

        // Stored collection handles are values in their own right. The codec
        // reuses the handle's established serialization (including its
        // namespace-aware restoration) and keeps the v19 byte layout.
        impl<$($wrapper_generics),*> $crate::common::ende::PostcardValueSerde
            for $wrapper_name<$($wrapper_generics),*>
        where
            $($trait_bounds)+
        {
        }

        impl<$($wrapper_generics),*> $crate::ValueEnDe for $wrapper_name<$($wrapper_generics),*>
        where
            $($trait_bounds)+
        {
            fn encode_value_into(
                &self,
                dst: &mut Vec<u8>,
            ) -> $crate::common::error::Result<()> {
                $crate::common::ende::encode_postcard_value_into(self, dst)
            }
            fn decode_value(bytes: &[u8]) -> $crate::common::error::Result<Self> {
                $crate::common::ende::decode_postcard_exact(bytes)
            }
        }

        impl<$($wrapper_generics),*> $wrapper_name<$($wrapper_generics),*>
        where
            $($trait_bounds)+
        {
            /// Creates another writable handle to the same stored rows.
            ///
            /// # Safety
            ///
            /// Exclude concurrent writes to the same key through all handles,
            /// including mutable iterators. Writers may operate on disjoint keys.
            /// Immutable reads may overlap writes. Each immutable iterator keeps
            /// its creation-time view across later writes, clears and flushes.
            #[inline(always)]
            pub unsafe fn shadow(&self) -> Self {
                Self {
                    // SAFETY: forwards this fn's `unsafe` contract — the
                    // caller guarantees no concurrent writes to the same
                    // key through any handle.
                    inner: unsafe { self.inner.shadow() },
                    $phantom_field: std::marker::PhantomData,
                }
            }

            /// Creates a new instance in the current ambient namespace
            /// ([`Namespace::current`](vsdb_core::Namespace::current)).
            ///
            /// # Panics
            ///
            /// Panics in read-only mode. Restore an existing handle with
            /// [`from_meta`](Self::from_meta) instead.
            #[inline(always)]
            pub fn new() -> Self {
                Self {
                    inner: <$inner_type>::new(),
                    $phantom_field: std::marker::PhantomData,
                }
            }

            /// Creates a new instance placed in `ns` — the explicit form
            /// of the ambient-scope placement performed by
            /// [`new`](Self::new).
            ///
            /// # Panics
            ///
            /// Panics if `ns` is read-only.
            #[inline(always)]
            pub fn new_in(ns: &$crate::common::Namespace) -> Self {
                Self {
                    inner: <$inner_type>::new_in(ns),
                    $phantom_field: std::marker::PhantomData,
                }
            }

            /// The namespace (engine placement group) this structure lives in:
            /// `new_in(&existing.namespace())` places new data in the same
            /// namespace as `existing`.
            #[inline(always)]
            pub fn namespace(&self) -> $crate::common::Namespace {
                self.inner.namespace()
            }

            /// Makes prior successful writes on this map's shard durable
            /// without forcing a memtable flush. Other maps on that shard
            /// are synchronized too; other shards are unaffected.
            ///
            /// A read-only handle is a no-op. This is not a transaction
            /// across collections. Prefer [`try_sync_wal`](Self::try_sync_wal)
            /// to handle synchronization errors.
            ///
            /// # Panics
            ///
            /// Panics if the engine cannot synchronize its WAL.
            pub fn sync_wal(&self) {
                self.inner.sync_wal();
            }

            /// Fallible form of [`sync_wal`](Self::sync_wal), returning engine
            /// synchronization errors without forcing a memtable flush.
            /// A read-only handle is a no-op.
            pub fn try_sync_wal(&self) -> $crate::common::error::Result<()> {
                self.inner.try_sync_wal()
            }

            /// Deep-copies every entry into a brand-new instance placed
            /// in `ns` — the cross-namespace form of `Clone` (`clone()`
            /// copies into the *source's* namespace; `clone_in` chooses
            /// the target instead, mirroring [`new`](Self::new) vs
            /// [`new_in`](Self::new_in)).
            ///
            /// The copy runs in bounded chunks (never buffering the
            /// whole map in memory).
            ///
            /// Copying an outer row copies its encoded value. When that value
            /// is itself a serialized collection handle, the copied row still
            /// names the source child: nested collections are aliases, not
            /// recursive copies. Copy each nested collection explicitly with
            /// its own `clone_in` when the destination must be storage-
            /// independent.
            ///
            /// # Errors
            ///
            /// Returns [`VsdbError::ReadOnly`](vsdb_core::VsdbError::ReadOnly)
            /// if `ns` is read-only, or an engine-level write error. The
            /// partially-written target is reclaimed with a best-effort O(1) wipe; only
            /// if that wipe also fails is it abandoned as unreferenced,
            /// invisible garbage (the same residue a mid-`clone()`
            /// panic leaves behind).
            pub fn clone_in(
                &self,
                ns: &$crate::common::Namespace,
            ) -> $crate::common::error::Result<Self> {
                Ok(Self {
                    inner: self.inner.clone_in(ns)?,
                    $phantom_field: std::marker::PhantomData,
                })
            }

            /// # Panics
            ///
            /// Panics in read-only mode or if the engine rejects the batch.
            #[inline(always)]
            pub fn clear(&mut self) {
                self.inner.clear();
            }

            #[inline(always)]
            pub fn is_the_same_instance(&self, other_hdr: &Self) -> bool {
                self.inner.is_the_same_instance(&other_hdr.inner)
            }

            /// Returns the complete public identity of this instance:
            /// `{ map_id, ns }` (`ns: None` ⇔ default namespace). A
            /// pre-v16 bare `u64` id equals `InstanceId::from(u64)`.
            #[inline(always)]
            pub fn instance_id(&self) -> $crate::common::InstanceId {
                self.inner.instance_id()
            }

            /// Saves the handle in its namespace and returns the
            /// [`InstanceId`](vsdb_core::InstanceId) used by [`from_meta`](Self::from_meta).
            ///
            /// # Errors
            ///
            /// Returns [`VsdbError::ReadOnly`](vsdb_core::VsdbError::ReadOnly)
            /// in read-only mode, or an I/O/encoding error if the metadata
            /// cannot be written.
            pub fn save_meta(&self) -> $crate::common::error::Result<$crate::common::InstanceId> {
                let id = $crate::common::SingleMap::raw(self).try_instance_id()?;
                $crate::common::save_instance_meta(id, self)?;
                Ok(id)
            }

            /// Reopens the map named by a saved ID in its original universe.
            /// The metadata and referenced data must still exist.
            ///
            /// # Aliasing
            ///
            /// Restored handles share the same stored rows. Exclude concurrent
            /// writes to the same key across all live handles, as required by
            /// [`shadow`](Self::shadow).
            pub fn from_meta(
                instance_id: impl Into<$crate::common::InstanceId>,
            ) -> $crate::common::error::Result<Self> {
                let id = instance_id.into();
                $crate::common::load_instance_meta_checked(
                    id,
                    |frame| {
                        Ok(Self {
                            inner: $crate::common::basic_inner(frame)?,
                            $phantom_field: std::marker::PhantomData,
                        })
                    },
                    Self::instance_id,
                )
            }
        }

        impl<$($wrapper_generics),*> $crate::common::SingleMap for $wrapper_name<$($wrapper_generics),*>
        {
            fn from_raw(raw: vsdb_core::MapxRaw) -> Self {
                Self {
                    inner: $crate::common::SingleMap::from_raw(raw),
                    $phantom_field: std::marker::PhantomData,
                }
            }

            #[inline(always)]
            fn raw(&self) -> &vsdb_core::MapxRaw {
                $crate::common::SingleMap::raw(&self.inner)
            }

        }

        impl<$($wrapper_generics),*> Clone for $wrapper_name<$($wrapper_generics),*>
        {
            /// Deep-copies this map's rows into its own namespace. A nested
            /// collection stored as a value is copied as its encoded handle,
            /// so it still refers to the source child; see
            /// [`clone_in`](Self::clone_in) for explicit child copies.
            fn clone(&self) -> Self {
                Self {
                    inner: self.inner.clone(),
                    $phantom_field: std::marker::PhantomData,
                }
            }
        }

        impl<$($wrapper_generics),*> Default for $wrapper_name<$($wrapper_generics),*>
        where
            $($trait_bounds)+
        {
            fn default() -> Self {
                Self::new()
            }
        }
    };
}
pub(crate) use define_map_wrapper;

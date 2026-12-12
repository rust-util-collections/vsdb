//! Key and value codecs used by the persistent collections.
//!
//! # Explicit codecs
//!
//! `KeyEnDe` and `ValueEnDe` are implemented explicitly for the supported
//! standard types listed in this module. A serde `Serialize` or `Deserialize`
//! derive alone does **not** provide either codec: an application opts a type
//! into the canonical-key or lossless-value contract with
//! [`impl_canonical_key!`](crate::impl_canonical_key) or
//! [`impl_lossless_value!`](crate::impl_lossless_value). Types whose serde
//! representation is lossy, non-canonical or not decodable by a
//! non-self-describing format are intentionally excluded. Use
//! [`CanonicalPath`](crate::common::ende::CanonicalPath) for path keys instead
//! of bare [`PathBuf`],
//! [`SocketAddrKey`](crate::common::ende::SocketAddrKey) and
//! [`SocketAddrValue`](crate::common::ende::SocketAddrValue) for IPv6-capable
//! sockets instead of bare [`std::net::SocketAddr`] or
//! [`std::net::SocketAddrV6`]; bare [`std::net::SocketAddrV4`] is lossless and
//! remains supported. Convert `RangeInclusive` or `serde_json::Value` into an
//! application-defined type with an explicit contract. The newtypes compose
//! in `Vec`, `Option`, `Box`, fixed arrays and opt-in application structs.

use super::{
    RawBytes,
    error::{Result, VsdbError},
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{
    cell::RefCell,
    ffi::OsStr,
    fmt,
    net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6},
    ops::{
        Bound, Range, RangeBounds, RangeFrom, RangeFull, RangeInclusive, RangeTo,
        RangeToInclusive,
    },
    path::{Component, Path, PathBuf, Prefix, PrefixComponent},
};

/// Equal keys must have identical encodings, and distinct keys must encode
/// differently. Implementations are explicit; a serde derive alone does not
/// provide this codec.
///
/// Each example asserts the trait bound directly so a passing doctest proves
/// the missing `KeyEnDe` bound, not some unrelated error.
///
/// ```compile_fail,E0277
/// fn needs_key<T: vsdb::KeyEnDe>() {}
/// needs_key::<f64>(); // NaN prevents f64 from implementing Eq.
/// ```
/// ```compile_fail,E0277
/// fn needs_key<T: vsdb::KeyEnDe>() {}
/// needs_key::<std::collections::HashMap<u32, u32>>(); // No canonical iteration order.
/// ```
/// ```compile_fail,E0277
/// // Self-describing JSON has no canonical, injective byte identity.
/// fn needs_key<T: vsdb::KeyEnDe>() {}
/// needs_key::<serde_json::Value>();
/// ```
/// ```compile_fail,E0277
/// // Distinct scoped IPv6 sockets alias in the bare std codec.
/// fn needs_key<T: vsdb::KeyEnDe>() {}
/// needs_key::<std::net::SocketAddrV6>();
/// ```
/// ```compile_fail,E0277
/// // Equal path spellings use different bare std encodings.
/// fn needs_key<T: vsdb::KeyEnDe>() {}
/// needs_key::<std::path::PathBuf>();
/// ```
/// ```compile_fail,E0277
/// // Exhausted and fresh inclusive ranges can alias.
/// fn needs_key<T: vsdb::KeyEnDe>() {}
/// needs_key::<std::ops::RangeInclusive<u8>>();
/// ```
/// ```compile_fail,E0277
/// // The exclusion holds through supported containers.
/// fn needs_key<T: vsdb::KeyEnDe>() {}
/// needs_key::<Vec<serde_json::Value>>();
/// ```
/// ```compile_fail,E0277
/// fn needs_key<T: vsdb::KeyEnDe>() {}
/// needs_key::<[std::ops::RangeInclusive<u8>; 2]>();
/// ```
/// ```compile_fail,E0277
/// // A manual codec that did not opt into the container marker is not
/// // silently wrapped and serialized through serde instead.
/// use serde::{Deserialize, Serialize};
/// #[derive(Serialize, Deserialize, PartialEq, Eq)]
/// struct ManualKey(u64);
/// impl vsdb::KeyEnDe for ManualKey {
///     fn encode_key_into(&self, dst: &mut Vec<u8>) -> vsdb::Result<()> {
///         dst.extend_from_slice(&self.0.to_be_bytes());
///         Ok(())
///     }
///     fn decode_key(bytes: &[u8]) -> vsdb::Result<Self> {
///         <u64 as vsdb::KeyEnDeOrdered>::from_slice(bytes).map(Self)
///     }
/// }
/// fn needs_key<T: vsdb::KeyEnDe>() {}
/// needs_key::<Vec<ManualKey>>();
/// ```
pub trait KeyEnDe: Eq + Sized {
    /// Appends the key encoding to a reusable destination.
    fn encode_key_into(&self, dst: &mut Vec<u8>) -> Result<()>;
    /// Encodes this key, panicking if the codec fails.
    ///
    /// # Panics
    ///
    /// Panics when [`encode_key_into`](Self::encode_key_into) returns an
    /// error, for example when a [`CanonicalPath`] contains a non-UTF-8
    /// component. Use
    /// [`try_with_encoded_key`](Self::try_with_encoded_key) to observe the
    /// failure.
    fn encode_key(&self) -> RawBytes {
        let mut dst = Vec::new();
        self.encode_key_into(&mut dst).expect("vsdb: encode key");
        dst
    }
    /// Invokes `f` on the encoded key bytes, panicking if encoding fails.
    ///
    /// # Panics
    ///
    /// Panics when the key cannot be serialized (see
    /// [`encode_key`](Self::encode_key)). Use
    /// [`try_with_encoded_key`](Self::try_with_encoded_key) for the fallible
    /// form.
    fn with_encoded_key<R>(&self, f: impl FnOnce(&[u8]) -> R) -> R {
        f(&self.encode_key())
    }
    /// Invokes `f` on the encoded key bytes, propagating any key-encoding error.
    fn try_with_encoded_key<R>(&self, f: impl FnOnce(&[u8]) -> Result<R>) -> Result<R> {
        let mut dst = Vec::new();
        self.encode_key_into(&mut dst)?;
        f(&dst)
    }
    fn decode_key(bytes: &[u8]) -> Result<Self>;
}

/// Codec for persisted values. Encoding into a caller-supplied buffer is fallible.
///
/// Values must round-trip exactly. Implementations are explicit; a serde
/// derive alone does not provide this codec.
///
/// Each example asserts the trait bound directly so a passing doctest proves
/// the missing `ValueEnDe` bound, not some unrelated error.
///
/// ```compile_fail,E0277
/// // postcard cannot decode a self-describing JSON value.
/// fn needs_value<T: vsdb::ValueEnDe>() {}
/// needs_value::<serde_json::Value>();
/// ```
/// ```compile_fail,E0277
/// // The exclusion also holds through supported containers.
/// fn needs_value<T: vsdb::ValueEnDe>() {}
/// needs_value::<Vec<serde_json::Value>>();
/// ```
/// ```compile_fail,E0277
/// // An exhausted range loses its empty state.
/// fn needs_value<T: vsdb::ValueEnDe>() {}
/// needs_value::<std::ops::RangeInclusive<u8>>();
/// ```
/// ```compile_fail,E0277
/// // The exclusion holds through supported containers.
/// fn needs_value<T: vsdb::ValueEnDe>() {}
/// needs_value::<[std::ops::RangeInclusive<u8>; 2]>();
/// ```
pub trait ValueEnDe: Sized {
    fn encode_value_into(&self, dst: &mut Vec<u8>) -> Result<()>;
    /// Encodes this value, panicking if the codec fails.
    ///
    /// # Panics
    ///
    /// Panics when [`encode_value_into`](Self::encode_value_into) returns an
    /// error. Use [`encode_value_into`](Self::encode_value_into) to observe
    /// the failure instead.
    fn encode_value(&self) -> RawBytes {
        let mut dst = Vec::new();
        self.encode_value_into(&mut dst)
            .expect("vsdb: encode value");
        dst
    }
    fn decode_value(bytes: &[u8]) -> Result<Self>;
}

fn postcard_key<T: Serialize + ?Sized, R>(key: &T, f: impl FnOnce(&[u8]) -> R) -> R {
    let mut buf = [0; 128];
    match postcard::to_slice(key, &mut buf) {
        Ok(bytes) => f(bytes),
        Err(postcard::Error::SerializeBufferFull | postcard::Error::CollectStrError) => {
            f(&postcard::to_allocvec(key).expect("vsdb: encode key"))
        }
        Err(e) => panic!("vsdb: encode key: {e}"),
    }
}
fn try_postcard_key<T: Serialize + ?Sized, R>(
    key: &T,
    f: impl FnOnce(&[u8]) -> Result<R>,
) -> Result<R> {
    let mut buf = [0; 128];
    match postcard::to_slice(key, &mut buf) {
        Ok(bytes) => f(bytes),
        Err(postcard::Error::SerializeBufferFull | postcard::Error::CollectStrError) => {
            f(&postcard::to_allocvec(key)?)
        }
        Err(e) => Err(e.into()),
    }
}
fn decode_exact<T: DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    let (value, rest) = postcard::take_from_bytes(bytes)?;
    if !rest.is_empty() {
        return Err(VsdbError::Decode {
            detail: "trailing bytes in postcard payload".into(),
        });
    }
    Ok(value)
}

/// Appends the postcard encoding of the key to `dst`.
///
/// Public only so the opt-in macros can share this implementation; it is not
/// part of the stable API surface.
#[doc(hidden)]
pub fn encode_postcard_key_into<T: Serialize + ?Sized>(
    key: &T,
    dst: &mut Vec<u8>,
) -> Result<()> {
    postcard::to_io(key, dst)?;
    Ok(())
}

/// Invokes `f` on the postcard key encoding, using the fixed stack buffer
/// with a heap fallback. Public only for the opt-in macros.
#[doc(hidden)]
pub fn with_postcard_key<T: Serialize + ?Sized, R>(
    key: &T,
    f: impl FnOnce(&[u8]) -> R,
) -> R {
    postcard_key(key, f)
}

/// Fallible form of [`with_postcard_key`]. Public only for the opt-in macros.
#[doc(hidden)]
pub fn try_with_postcard_key<T: Serialize + ?Sized, R>(
    key: &T,
    f: impl FnOnce(&[u8]) -> Result<R>,
) -> Result<R> {
    try_postcard_key(key, f)
}

/// Appends the postcard encoding of the value to `dst`.
///
/// Public only so the opt-in macros can share this implementation.
#[doc(hidden)]
pub fn encode_postcard_value_into<T: Serialize + ?Sized>(
    value: &T,
    dst: &mut Vec<u8>,
) -> Result<()> {
    postcard::to_io(value, dst)?;
    Ok(())
}

/// Decodes one postcard value and rejects trailing bytes.
///
/// Public only so the opt-in macros can share this implementation.
#[doc(hidden)]
pub fn decode_postcard_exact<T: DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    decode_exact(bytes)
}

/// Key element types with a deterministic, injective postcard serde
/// representation, so container codecs may serialize them through serde.
///
/// Container codecs (`Vec<T>`, `Option<T>`, `Box<T>` and fixed arrays) keep
/// the v19 postcard framing by serializing through serde. Requiring this
/// marker keeps that composition honest: a manual [`KeyEnDe`] whose serde
/// form is not the stored form cannot be wrapped and silently bypassed, and
/// excluded serde types stay excluded through nesting. The supported standard
/// types serialize exactly like their explicit codec; the v20 socket and path
/// newtypes have their own deterministic element framing. Application code
/// must not implement it directly.
#[doc(hidden)]
pub trait PostcardKeySerde: Serialize + DeserializeOwned {}

/// Value element types with a deterministic, injective postcard serde
/// representation. See [`PostcardKeySerde`].
#[doc(hidden)]
pub trait PostcardValueSerde: Serialize + DeserializeOwned {}

/// Implements [`KeyEnDe`] for an application-defined serde type.
///
/// The application opts in explicitly and owns the contract: equal keys must
/// produce identical canonical bytes in both directions, distinct keys must
/// produce distinct bytes, and [`KeyEnDe::decode_key`] must recover the exact
/// key. The persisted type identity is the module-qualified Rust type name, so
/// an incompatible schema needs a distinct, stable name. Serde derives alone
/// do not provide this codec.
///
/// ```ignore
/// vsdb::impl_canonical_key!(my_crate::TenantId);
/// ```
#[macro_export]
macro_rules! impl_canonical_key {
    ($ty:ty) => {
        impl $crate::common::ende::PostcardKeySerde for $ty {}
        impl $crate::KeyEnDe for $ty {
            fn encode_key_into(
                &self,
                dst: &mut ::std::vec::Vec<u8>,
            ) -> $crate::Result<()> {
                $crate::common::ende::encode_postcard_key_into(self, dst)
            }
            fn with_encoded_key<R>(&self, f: impl FnOnce(&[u8]) -> R) -> R {
                $crate::common::ende::with_postcard_key(self, f)
            }
            fn try_with_encoded_key<R>(
                &self,
                f: impl FnOnce(&[u8]) -> $crate::Result<R>,
            ) -> $crate::Result<R> {
                $crate::common::ende::try_with_postcard_key(self, f)
            }
            fn decode_key(bytes: &[u8]) -> $crate::Result<Self> {
                $crate::common::ende::decode_postcard_exact(bytes)
            }
        }
    };
}

/// Implements [`ValueEnDe`] for an application-defined serde type.
///
/// The application opts in explicitly and owns the contract: encoding and
/// decoding must round-trip the exact value. Serde derives alone do not
/// provide this codec.
///
/// ```ignore
/// vsdb::impl_lossless_value!(my_crate::Account);
/// ```
#[macro_export]
macro_rules! impl_lossless_value {
    ($ty:ty) => {
        impl $crate::common::ende::PostcardValueSerde for $ty {}
        impl $crate::ValueEnDe for $ty {
            fn encode_value_into(
                &self,
                dst: &mut ::std::vec::Vec<u8>,
            ) -> $crate::Result<()> {
                $crate::common::ende::encode_postcard_value_into(self, dst)
            }
            fn decode_value(bytes: &[u8]) -> $crate::Result<Self> {
                $crate::common::ende::decode_postcard_exact(bytes)
            }
        }
    };
}

// Explicit codecs for the supported scalar and byte-string types. The
// postcard framing is preserved from v19, so previously stored rows stay
// readable.
macro_rules! serde_key_value_codecs {
    ($($ty:ty),+ $(,)?) => {$(
        impl PostcardKeySerde for $ty {}
        impl PostcardValueSerde for $ty {}
        impl KeyEnDe for $ty {
            fn encode_key_into(&self, dst: &mut Vec<u8>) -> Result<()> {
                encode_postcard_key_into(self, dst)
            }
            fn with_encoded_key<R>(&self, f: impl FnOnce(&[u8]) -> R) -> R {
                with_postcard_key(self, f)
            }
            fn try_with_encoded_key<R>(
                &self,
                f: impl FnOnce(&[u8]) -> Result<R>,
            ) -> Result<R> {
                try_with_postcard_key(self, f)
            }
            fn decode_key(bytes: &[u8]) -> Result<Self> {
                decode_postcard_exact(bytes)
            }
        }
        impl ValueEnDe for $ty {
            fn encode_value_into(&self, dst: &mut Vec<u8>) -> Result<()> {
                encode_postcard_value_into(self, dst)
            }
            fn decode_value(bytes: &[u8]) -> Result<Self> {
                decode_postcard_exact(bytes)
            }
        }
    )+};
}
serde_key_value_codecs!(
    (),
    bool,
    char,
    u8,
    u16,
    u32,
    u64,
    u128,
    usize,
    i8,
    i16,
    i32,
    i64,
    i128,
    isize,
    String,
    Box<str>,
    Box<[u8]>,
    // IPv4 sockets have no scoped fields, so their serde representation is
    // lossless and canonical. Keeping the explicit codec preserves v19 bytes.
    SocketAddrV4
);

macro_rules! serde_value_codecs {
    ($($ty:ty),+ $(,)?) => {$(
        impl PostcardValueSerde for $ty {}
        impl ValueEnDe for $ty {
            fn encode_value_into(&self, dst: &mut Vec<u8>) -> Result<()> {
                encode_postcard_value_into(self, dst)
            }
            fn decode_value(bytes: &[u8]) -> Result<Self> {
                decode_postcard_exact(bytes)
            }
        }
    )+};
}
serde_value_codecs!(f32, f64);

// Containers keep the v19 postcard framing and reuse the element codec's
// postcard-serde identity. The `Postcard*Serde` marker keeps that composition
// honest: a manual codec whose bytes differ from serde cannot be wrapped and
// silently bypassed, and excluded types (for example `serde_json::Value`)
// stay excluded through nesting.
macro_rules! key_container_codec {
    ($container:ty) => {
        impl<T: KeyEnDe + PostcardKeySerde> KeyEnDe for $container {
            fn encode_key_into(&self, dst: &mut Vec<u8>) -> Result<()> {
                encode_postcard_key_into(self, dst)
            }
            fn with_encoded_key<R>(&self, f: impl FnOnce(&[u8]) -> R) -> R {
                with_postcard_key(self, f)
            }
            fn try_with_encoded_key<R>(
                &self,
                f: impl FnOnce(&[u8]) -> Result<R>,
            ) -> Result<R> {
                try_with_postcard_key(self, f)
            }
            fn decode_key(bytes: &[u8]) -> Result<Self> {
                decode_postcard_exact(bytes)
            }
        }
    };
}
macro_rules! value_container_codec {
    ($container:ty) => {
        impl<T: ValueEnDe + PostcardValueSerde> ValueEnDe for $container {
            fn encode_value_into(&self, dst: &mut Vec<u8>) -> Result<()> {
                encode_postcard_value_into(self, dst)
            }
            fn decode_value(bytes: &[u8]) -> Result<Self> {
                decode_postcard_exact(bytes)
            }
        }
    };
}
key_container_codec!(Vec<T>);
key_container_codec!(Option<T>);
key_container_codec!(Box<T>);
value_container_codec!(Vec<T>);
value_container_codec!(Option<T>);
value_container_codec!(Box<T>);

// The containers are valid elements of the same role recursively.
impl<T: PostcardKeySerde> PostcardKeySerde for Vec<T> {}
impl<T: PostcardKeySerde> PostcardKeySerde for Option<T> {}
impl<T: PostcardKeySerde> PostcardKeySerde for Box<T> {}
impl<T: PostcardValueSerde> PostcardValueSerde for Vec<T> {}
impl<T: PostcardValueSerde> PostcardValueSerde for Option<T> {}
impl<T: PostcardValueSerde> PostcardValueSerde for Box<T> {}

// Fixed arrays compose through their element codec. Postcard encodes a serde
// array as a length-free tuple, so `[u8; N]` is exactly `N` raw bytes. Serde
// implements arrays for concrete lengths only, so these impls cover 0–32,
// matching the v19 bound.
macro_rules! array_codecs {
    ($($len:literal),+ $(,)?) => {$(
        key_container_codec!([T; $len]);
        value_container_codec!([T; $len]);
        impl<T: PostcardKeySerde> PostcardKeySerde for [T; $len] {}
        impl<T: PostcardValueSerde> PostcardValueSerde for [T; $len] {}
    )+};
}
array_codecs!(
    0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22,
    23, 24, 25, 26, 27, 28, 29, 30, 31, 32
);

// Interior mutability does not change the stored representation.
impl<T: ValueEnDe> ValueEnDe for RefCell<T> {
    fn encode_value_into(&self, dst: &mut Vec<u8>) -> Result<()> {
        // The fallible entry point must report an active mutable borrow, not
        // panic. Serde's `RefCell` implementation used `try_borrow` in v19.
        self.try_borrow()
            .map_err(|_| VsdbError::Encoding(postcard::Error::SerdeSerCustom))?
            .encode_value_into(dst)
    }
    fn decode_value(bytes: &[u8]) -> Result<Self> {
        T::decode_value(bytes).map(RefCell::new)
    }
}
impl<T: PostcardValueSerde> PostcardValueSerde for RefCell<T> {}

// A raw map handle is a value in its own right, reusing its v19 serialization.
impl PostcardValueSerde for vsdb_core::MapxRaw {}
impl ValueEnDe for vsdb_core::MapxRaw {
    fn encode_value_into(&self, dst: &mut Vec<u8>) -> Result<()> {
        encode_postcard_value_into(self, dst)
    }
    fn decode_value(bytes: &[u8]) -> Result<Self> {
        decode_postcard_exact(bytes)
    }
}

/// Resolves an exact query using its owning key's encoding. An invalid
/// fixed-array length returns `None` before calling the storage operation.
pub trait KeyLookup<Q: ?Sized>: KeyEnDe {
    fn with_lookup<R>(query: &Q, f: impl FnOnce(&[u8]) -> R) -> Option<R>;
    fn try_with_lookup<R>(
        query: &Q,
        f: impl FnOnce(&[u8]) -> Result<R>,
    ) -> Result<Option<R>> {
        Self::with_lookup(query, f).transpose()
    }
}
pub trait OrderedKeyLookup<Q: ?Sized>: KeyEnDeOrdered {
    fn with_ordered_lookup<R>(query: &Q, f: impl FnOnce(&[u8]) -> R) -> Option<R>;
}
impl<K: KeyEnDe> KeyLookup<K> for K {
    fn with_lookup<R>(query: &K, f: impl FnOnce(&[u8]) -> R) -> Option<R> {
        Some(query.with_encoded_key(f))
    }
    fn try_with_lookup<R>(
        query: &K,
        f: impl FnOnce(&[u8]) -> Result<R>,
    ) -> Result<Option<R>> {
        query.try_with_encoded_key(f).map(Some)
    }
}
impl<K: KeyEnDeOrdered> OrderedKeyLookup<K> for K {
    fn with_ordered_lookup<R>(query: &K, f: impl FnOnce(&[u8]) -> R) -> Option<R> {
        Some(query.with_ordered_bytes(f))
    }
}
macro_rules! borrowed_keys {
    ($owner:ty, $query:ty) => {
        impl KeyLookup<$query> for $owner {
            fn with_lookup<R>(query: &$query, f: impl FnOnce(&[u8]) -> R) -> Option<R> {
                Some(postcard_key(query, f))
            }
            fn try_with_lookup<R>(
                query: &$query,
                f: impl FnOnce(&[u8]) -> Result<R>,
            ) -> Result<Option<R>> {
                try_postcard_key(query, f).map(Some)
            }
        }
        impl OrderedKeyLookup<$query> for $owner {
            fn with_ordered_lookup<R>(
                query: &$query,
                f: impl FnOnce(&[u8]) -> R,
            ) -> Option<R> {
                Some(f(query.as_ref()))
            }
        }
        impl OrderedBoundEndpoint<&$query> for $owner {
            fn with_endpoint<R>(e: &&$query, f: impl FnOnce(&[u8]) -> R) -> R {
                f(e.as_ref())
            }
        }
    };
}
borrowed_keys!(String, str);
borrowed_keys!(Box<str>, str);
borrowed_keys!(Vec<u8>, [u8]);
borrowed_keys!(Box<[u8]>, [u8]);

/// Borrowed slice lookups for fixed-array keys.
///
/// The explicit array codecs implement [`KeyEnDe`] for `N <= 32`.
/// [`KeyEnDeOrdered`] supports `[u8; N]` for every length.
impl<const N: usize> KeyLookup<[u8]> for [u8; N]
where
    Self: KeyEnDe,
{
    fn with_lookup<R>(q: &[u8], f: impl FnOnce(&[u8]) -> R) -> Option<R> {
        (q.len() == N).then(|| f(q))
    }
}
impl<const N: usize> OrderedKeyLookup<[u8]> for [u8; N] {
    fn with_ordered_lookup<R>(q: &[u8], f: impl FnOnce(&[u8]) -> R) -> Option<R> {
        (q.len() == N).then(|| f(q))
    }
}

/// Ordered key bytes compare lexicographically in the same order as the keys.
/// Persist integers with explicit widths.
///
/// ```compile_fail,E0277
/// fn needs_ordered_key<T: vsdb::KeyEnDeOrdered>() {}
/// needs_ordered_key::<usize>();
/// ```
/// ```compile_fail,E0277
/// fn needs_ordered_key<T: vsdb::KeyEnDeOrdered>() {}
/// needs_ordered_key::<Vec<isize>>();
/// ```
pub trait KeyEnDeOrdered: Clone + Eq + Ord + fmt::Debug {
    fn with_ordered_bytes<R>(&self, f: impl FnOnce(&[u8]) -> R) -> R;
    fn encode_ordered_into(&self, dst: &mut Vec<u8>) {
        self.with_ordered_bytes(|bytes| dst.extend_from_slice(bytes))
    }
    fn to_bytes(&self) -> RawBytes {
        let mut bytes = Vec::new();
        self.encode_ordered_into(&mut bytes);
        bytes
    }
    fn into_bytes(self) -> RawBytes {
        self.to_bytes()
    }
    fn from_slice(b: &[u8]) -> Result<Self>;
    fn from_bytes(b: RawBytes) -> Result<Self> {
        Self::from_slice(&b)
    }
}

macro_rules! contiguous_key {
    ($ty:ty, $decode:expr, $take:expr) => {
        impl KeyEnDeOrdered for $ty {
            fn with_ordered_bytes<R>(&self, f: impl FnOnce(&[u8]) -> R) -> R {
                f(self.as_ref())
            }
            fn from_slice(b: &[u8]) -> Result<Self> {
                Self::from_bytes(b.to_vec())
            }
            fn from_bytes(b: RawBytes) -> Result<Self> {
                $decode(b)
            }
            fn into_bytes(self) -> RawBytes {
                $take(self)
            }
        }
    };
}
contiguous_key!(Vec<u8>, Ok, std::convert::identity);
contiguous_key!(Box<[u8]>, |v: Vec<u8>| Ok(v.into_boxed_slice()), Vec::from);
fn text(bytes: Vec<u8>) -> Result<String> {
    String::from_utf8(bytes).map_err(|e| VsdbError::Decode {
        detail: e.to_string(),
    })
}
contiguous_key!(String, text, String::into_bytes);
impl KeyEnDeOrdered for Box<str> {
    fn with_ordered_bytes<R>(&self, f: impl FnOnce(&[u8]) -> R) -> R {
        f(self.as_bytes())
    }
    fn from_slice(bytes: &[u8]) -> Result<Self> {
        Self::from_bytes(bytes.to_vec())
    }
    fn from_bytes(bytes: Vec<u8>) -> Result<Self> {
        text(bytes).map(String::into_boxed_str)
    }
    fn into_bytes(self) -> Vec<u8> {
        String::from(self).into_bytes()
    }
}
impl<const N: usize> KeyEnDeOrdered for [u8; N] {
    fn with_ordered_bytes<R>(&self, f: impl FnOnce(&[u8]) -> R) -> R {
        f(self)
    }
    fn from_slice(bytes: &[u8]) -> Result<Self> {
        bytes.try_into().map_err(|_| bad_len())
    }
}
fn bad_len() -> VsdbError {
    VsdbError::Decode {
        detail: "invalid ordered key width".into(),
    }
}

macro_rules! scalar_keys {
    ($($int:ty),+) => {$(
        impl KeyEnDeOrdered for $int {
            fn with_ordered_bytes<R>(&self, f: impl FnOnce(&[u8]) -> R) -> R {
                f(&self.wrapping_sub(Self::MIN).to_be_bytes())
            }
            fn from_slice(bytes: &[u8]) -> Result<Self> {
                let raw = bytes.try_into().map_err(|_| bad_len())?;
                Ok(Self::from_be_bytes(raw).wrapping_add(Self::MIN))
            }
        }
    )+};
}
scalar_keys!(u8, u16, u32, u64, u128, i8, i16, i32, i64, i128);

fn append_items<I: KeyEnDeOrdered>(items: &[I], dst: &mut Vec<u8>) {
    dst.reserve(std::mem::size_of_val(items));
    for item in items {
        item.encode_ordered_into(dst);
    }
}
fn decode_items<I: KeyEnDeOrdered>(bytes: &[u8]) -> Result<Vec<I>> {
    let chunks = bytes.chunks_exact(size_of::<I>());
    if !chunks.remainder().is_empty() {
        return Err(bad_len());
    }
    chunks.map(I::from_slice).collect()
}
// Scalar implementations above emit exactly size_of::<I>() ordered bytes.
fn with_integer_bytes<I: KeyEnDeOrdered, R>(
    items: &[I],
    f: impl FnOnce(&[u8]) -> R,
) -> R {
    let mut stack = [0u8; 128];
    let len = std::mem::size_of_val(items);
    if len > stack.len() {
        let mut bytes = Vec::with_capacity(len);
        append_items(items, &mut bytes);
        return f(&bytes);
    }
    for (item, out) in items
        .iter()
        .zip(stack[..len].chunks_exact_mut(size_of::<I>()))
    {
        item.with_ordered_bytes(|bytes| out.copy_from_slice(bytes));
    }
    f(&stack[..len])
}
macro_rules! sequence_methods {
    () => {
        fn with_ordered_bytes<R>(&self, f: impl FnOnce(&[u8]) -> R) -> R {
            with_integer_bytes(self, f)
        }
        fn encode_ordered_into(&self, dst: &mut Vec<u8>) {
            append_items(self, dst)
        }
    };
}
macro_rules! integer_sequences {
    ($($int:ty),+) => {$(
        impl KeyEnDeOrdered for Vec<$int> {
            sequence_methods!();
            fn from_slice(bytes: &[u8]) -> Result<Self> {
                decode_items(bytes)
            }
        }
        impl KeyEnDeOrdered for Box<[$int]> {
            sequence_methods!();
            fn from_slice(bytes: &[u8]) -> Result<Self> {
                Ok(decode_items(bytes)?.into_boxed_slice())
            }
        }
        impl<const N: usize> KeyEnDeOrdered for [$int; N] {
            sequence_methods!();
            fn from_slice(bytes: &[u8]) -> Result<Self> {
                if bytes.len() != size_of::<Self>() {
                    return Err(bad_len());
                }
                let mut out = [0; N];
                for (value, bytes) in out.iter_mut().zip(bytes.chunks_exact(size_of::<$int>())) {
                    *value = <$int>::from_slice(bytes)?;
                }
                Ok(out)
            }
        }
    )+};
}
integer_sequences!(u16, u32, u64, u128, i8, i16, i32, i64, i128);

/// Encoding of a valid boundary for an ordered key.
pub trait OrderedBoundEndpoint<E>: KeyEnDeOrdered {
    fn with_endpoint<R>(e: &E, f: impl FnOnce(&[u8]) -> R) -> R;
}
impl<K: KeyEnDeOrdered> OrderedBoundEndpoint<K> for K {
    fn with_endpoint<R>(e: &K, f: impl FnOnce(&[u8]) -> R) -> R {
        e.with_ordered_bytes(f)
    }
}
impl<K: KeyEnDeOrdered> OrderedBoundEndpoint<&K> for K {
    fn with_endpoint<R>(e: &&K, f: impl FnOnce(&[u8]) -> R) -> R {
        e.with_ordered_bytes(f)
    }
}
pub trait OrderedRangeBounds<K> {
    fn ordered_bounds(&self) -> (Bound<Vec<u8>>, Bound<Vec<u8>>);
}
impl<K> OrderedRangeBounds<K> for RangeFull {
    fn ordered_bounds(&self) -> (Bound<Vec<u8>>, Bound<Vec<u8>>) {
        (Bound::Unbounded, Bound::Unbounded)
    }
}
macro_rules! ordered_ranges {
    ($($range:ty),+) => {$(
        impl<E, K: OrderedBoundEndpoint<E>> OrderedRangeBounds<K> for $range {
            fn ordered_bounds(&self) -> (Bound<Vec<u8>>, Bound<Vec<u8>>) {
                let encode = |endpoint: &E| K::with_endpoint(endpoint, <[u8]>::to_vec);
                let lo = RangeBounds::<E>::start_bound(self).map(encode);
                let hi = RangeBounds::<E>::end_bound(self).map(encode);
                (lo, hi)
            }
        }
    )+};
}
ordered_ranges!(
    Range<E>,
    RangeInclusive<E>,
    RangeFrom<E>,
    RangeTo<E>,
    RangeToInclusive<E>,
    (Bound<E>, Bound<E>)
);

/// The leading byte of a lossless socket encoding: IPv4.
const SOCKET_TAG_V4: u8 = 4;
/// The leading byte of a lossless socket encoding: IPv6.
const SOCKET_TAG_V6: u8 = 6;

/// Size of an encoded IPv6 address: tag, IP, port, flowinfo, scope ID.
const SOCKET_ENCODED_MAX: usize = 27;

/// Writes the lossless encoding into `dst` and returns the number of bytes
/// written. The caller always provides a buffer of [`SOCKET_ENCODED_MAX`].
fn encode_socket_addr_into(
    addr: &SocketAddr,
    dst: &mut [u8; SOCKET_ENCODED_MAX],
) -> usize {
    match addr {
        SocketAddr::V4(v4) => {
            dst[0] = SOCKET_TAG_V4;
            dst[1..5].copy_from_slice(&v4.ip().octets());
            dst[5..7].copy_from_slice(&v4.port().to_be_bytes());
            7
        }
        SocketAddr::V6(v6) => {
            dst[0] = SOCKET_TAG_V6;
            dst[1..17].copy_from_slice(&v6.ip().octets());
            dst[17..19].copy_from_slice(&v6.port().to_be_bytes());
            dst[19..23].copy_from_slice(&v6.flowinfo().to_be_bytes());
            dst[23..27].copy_from_slice(&v6.scope_id().to_be_bytes());
            SOCKET_ENCODED_MAX
        }
    }
}

fn encode_socket_addr(addr: &SocketAddr, dst: &mut Vec<u8>) {
    let mut buf = [0u8; SOCKET_ENCODED_MAX];
    let len = encode_socket_addr_into(addr, &mut buf);
    dst.extend_from_slice(&buf[..len]);
}

fn decode_socket_addr(bytes: &[u8]) -> Result<SocketAddr> {
    let bad = || VsdbError::Decode {
        detail: format!(
            "invalid socket address encoding: len {}, tag {:?}",
            bytes.len(),
            bytes.first()
        ),
    };
    match bytes.split_first() {
        Some((&SOCKET_TAG_V4, rest)) if rest.len() == 6 => {
            let ip = Ipv4Addr::from(<[u8; 4]>::try_from(&rest[..4]).map_err(|_| bad())?);
            let port = u16::from_be_bytes(rest[4..6].try_into().map_err(|_| bad())?);
            Ok(SocketAddrV4::new(ip, port).into())
        }
        Some((&SOCKET_TAG_V6, rest)) if rest.len() == 26 => {
            let ip =
                Ipv6Addr::from(<[u8; 16]>::try_from(&rest[..16]).map_err(|_| bad())?);
            let port = u16::from_be_bytes(rest[16..18].try_into().map_err(|_| bad())?);
            let flowinfo =
                u32::from_be_bytes(rest[18..22].try_into().map_err(|_| bad())?);
            let scope_id =
                u32::from_be_bytes(rest[22..26].try_into().map_err(|_| bad())?);
            Ok(SocketAddrV6::new(ip, port, flowinfo, scope_id).into())
        }
        _ => Err(bad()),
    }
}

/// Nested wire tag for an IPv4 socket. These tags are a persisted contract:
/// they are written explicitly rather than derived from declaration order, so
/// adding or reordering a variant cannot silently change existing bytes.
const SOCKET_WIRE_TAG_V4: u32 = 0;
/// Nested wire tag for an IPv6 socket.
const SOCKET_WIRE_TAG_V6: u32 = 1;

// Serde form used when a socket newtype is nested inside a supported
// container. It keeps every scoped field and is deterministic and injective;
// the container adds its own framing around it. The standalone codec above is
// the fixed 7/27-byte form.
enum SocketAddrWire {
    V4([u8; 4], u16),
    V6([u8; 16], u16, u32, u32),
}

// The tags and payload order below are pinned independently of the variant
// declaration order. `serialize_tuple_variant` writes the tag as the postcard
// enum discriminant followed by the v20 nested socket payload: tag 0 for V4,
// tag 1 for V6, with flowinfo and scope_id in the V6 payload.
impl Serialize for SocketAddrWire {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        use serde::ser::SerializeTupleVariant;
        match self {
            SocketAddrWire::V4(ip, port) => {
                let mut variant = serializer.serialize_tuple_variant(
                    "SocketAddrWire",
                    SOCKET_WIRE_TAG_V4,
                    "V4",
                    2,
                )?;
                variant.serialize_field(ip)?;
                variant.serialize_field(port)?;
                variant.end()
            }
            SocketAddrWire::V6(ip, port, flowinfo, scope_id) => {
                let mut variant = serializer.serialize_tuple_variant(
                    "SocketAddrWire",
                    SOCKET_WIRE_TAG_V6,
                    "V6",
                    4,
                )?;
                variant.serialize_field(ip)?;
                variant.serialize_field(port)?;
                variant.serialize_field(flowinfo)?;
                variant.serialize_field(scope_id)?;
                variant.end()
            }
        }
    }
}

const SOCKET_WIRE_VARIANTS: &[&str] = &["V4", "V6"];

impl<'de> Deserialize<'de> for SocketAddrWire {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        deserializer.deserialize_enum(
            "SocketAddrWire",
            SOCKET_WIRE_VARIANTS,
            SocketWireVisitor,
        )
    }
}

struct SocketWireVisitor;

impl<'de> serde::de::Visitor<'de> for SocketWireVisitor {
    type Value = SocketAddrWire;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a socket address wire enum")
    }

    fn visit_enum<A: serde::de::EnumAccess<'de>>(
        self,
        data: A,
    ) -> std::result::Result<Self::Value, A::Error> {
        use serde::de::VariantAccess;
        let (tag, variant): (u32, A::Variant) = data.variant_seed(SocketWireTagSeed)?;
        match tag {
            SOCKET_WIRE_TAG_V4 => {
                let (ip, port) = variant.tuple_variant(2, SocketWireV4Visitor)?;
                Ok(SocketAddrWire::V4(ip, port))
            }
            SOCKET_WIRE_TAG_V6 => {
                let (ip, port, flowinfo, scope_id) =
                    variant.tuple_variant(4, SocketWireV6Visitor)?;
                Ok(SocketAddrWire::V6(ip, port, flowinfo, scope_id))
            }
            other => Err(serde::de::Error::custom(format_args!(
                "unknown socket wire tag {other}"
            ))),
        }
    }
}

struct SocketWireTagSeed;

impl<'de> serde::de::DeserializeSeed<'de> for SocketWireTagSeed {
    type Value = u32;

    fn deserialize<D: serde::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> std::result::Result<Self::Value, D::Error> {
        deserializer.deserialize_identifier(SocketWireTagVisitor)
    }
}

struct SocketWireTagVisitor;

impl<'de> serde::de::Visitor<'de> for SocketWireTagVisitor {
    type Value = u32;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a socket wire tag")
    }

    fn visit_u32<E: serde::de::Error>(
        self,
        value: u32,
    ) -> std::result::Result<Self::Value, E> {
        Ok(value)
    }

    fn visit_u64<E: serde::de::Error>(
        self,
        value: u64,
    ) -> std::result::Result<Self::Value, E> {
        u32::try_from(value).map_err(|_| E::custom("socket wire tag out of range"))
    }

    // Self-describing formats pass the variant name emitted by
    // `serialize_tuple_variant` instead of the numeric tag, so accept the
    // names too. The numeric tags stay pinned for postcard.
    fn visit_str<E: serde::de::Error>(
        self,
        value: &str,
    ) -> std::result::Result<Self::Value, E> {
        match value {
            "V4" => Ok(SOCKET_WIRE_TAG_V4),
            "V6" => Ok(SOCKET_WIRE_TAG_V6),
            other => Err(E::unknown_variant(other, SOCKET_WIRE_VARIANTS)),
        }
    }

    fn visit_bytes<E: serde::de::Error>(
        self,
        value: &[u8],
    ) -> std::result::Result<Self::Value, E> {
        let text = std::str::from_utf8(value).map_err(E::custom)?;
        self.visit_str(text)
    }
}

struct SocketWireV4Visitor;

impl<'de> serde::de::Visitor<'de> for SocketWireV4Visitor {
    type Value = ([u8; 4], u16);

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("an IPv4 socket wire tuple")
    }

    fn visit_seq<A: serde::de::SeqAccess<'de>>(
        self,
        mut seq: A,
    ) -> std::result::Result<Self::Value, A::Error> {
        let ip = seq
            .next_element()?
            .ok_or_else(|| serde::de::Error::invalid_length(0, &self))?;
        let port = seq
            .next_element()?
            .ok_or_else(|| serde::de::Error::invalid_length(1, &self))?;
        Ok((ip, port))
    }
}

struct SocketWireV6Visitor;

impl<'de> serde::de::Visitor<'de> for SocketWireV6Visitor {
    type Value = ([u8; 16], u16, u32, u32);

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("an IPv6 socket wire tuple")
    }

    fn visit_seq<A: serde::de::SeqAccess<'de>>(
        self,
        mut seq: A,
    ) -> std::result::Result<Self::Value, A::Error> {
        let ip = seq
            .next_element()?
            .ok_or_else(|| serde::de::Error::invalid_length(0, &self))?;
        let port = seq
            .next_element()?
            .ok_or_else(|| serde::de::Error::invalid_length(1, &self))?;
        let flowinfo = seq
            .next_element()?
            .ok_or_else(|| serde::de::Error::invalid_length(2, &self))?;
        let scope_id = seq
            .next_element()?
            .ok_or_else(|| serde::de::Error::invalid_length(3, &self))?;
        Ok((ip, port, flowinfo, scope_id))
    }
}

fn serialize_socket_wire<S: serde::Serializer>(
    addr: &SocketAddr,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    match addr {
        SocketAddr::V4(v4) => {
            SocketAddrWire::V4(v4.ip().octets(), v4.port()).serialize(serializer)
        }
        SocketAddr::V6(v6) => {
            SocketAddrWire::V6(v6.ip().octets(), v6.port(), v6.flowinfo(), v6.scope_id())
                .serialize(serializer)
        }
    }
}

fn deserialize_socket_wire<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<SocketAddr, D::Error> {
    Ok(match SocketAddrWire::deserialize(deserializer)? {
        SocketAddrWire::V4(ip, port) => {
            SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::from(ip), port))
        }
        SocketAddrWire::V6(ip, port, flowinfo, scope_id) => SocketAddr::V6(
            SocketAddrV6::new(Ipv6Addr::from(ip), port, flowinfo, scope_id),
        ),
    })
}

/// A lossless [`SocketAddr`] key codec that preserves `flowinfo` and
/// `scope_id` for IPv6 addresses.
///
/// The bare std types are excluded because their serde representation drops
/// those IPv6 fields, which lets distinct keys alias. Bare [`SocketAddrV4`]
/// remains supported because it has no scoped fields.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SocketAddrKey(pub SocketAddr);

impl From<SocketAddr> for SocketAddrKey {
    fn from(value: SocketAddr) -> Self {
        Self(value)
    }
}

impl From<SocketAddrKey> for SocketAddr {
    fn from(value: SocketAddrKey) -> Self {
        value.0
    }
}

impl KeyEnDe for SocketAddrKey {
    fn encode_key_into(&self, dst: &mut Vec<u8>) -> Result<()> {
        encode_socket_addr(&self.0, dst);
        Ok(())
    }
    fn with_encoded_key<R>(&self, f: impl FnOnce(&[u8]) -> R) -> R {
        let mut buf = [0u8; SOCKET_ENCODED_MAX];
        let len = encode_socket_addr_into(&self.0, &mut buf);
        f(&buf[..len])
    }
    fn try_with_encoded_key<R>(&self, f: impl FnOnce(&[u8]) -> Result<R>) -> Result<R> {
        self.with_encoded_key(f)
    }
    fn decode_key(bytes: &[u8]) -> Result<Self> {
        decode_socket_addr(bytes).map(Self)
    }
}

// A deterministic, injective serde form lets `Vec`, `Option`, `Box`, fixed
// arrays and derived application types carry the key newtype. Excluded bare
// sockets cannot reach a container this way.
impl Serialize for SocketAddrKey {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        serialize_socket_wire(&self.0, serializer)
    }
}
impl<'de> Deserialize<'de> for SocketAddrKey {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        deserialize_socket_wire(deserializer).map(Self)
    }
}
impl PostcardKeySerde for SocketAddrKey {}

/// A lossless [`SocketAddr`] value codec that preserves `flowinfo` and
/// `scope_id` for IPv6 addresses.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SocketAddrValue(pub SocketAddr);

impl From<SocketAddr> for SocketAddrValue {
    fn from(value: SocketAddr) -> Self {
        Self(value)
    }
}

impl From<SocketAddrValue> for SocketAddr {
    fn from(value: SocketAddrValue) -> Self {
        value.0
    }
}

impl ValueEnDe for SocketAddrValue {
    fn encode_value_into(&self, dst: &mut Vec<u8>) -> Result<()> {
        encode_socket_addr(&self.0, dst);
        Ok(())
    }
    fn decode_value(bytes: &[u8]) -> Result<Self> {
        decode_socket_addr(bytes).map(Self)
    }
}
impl Serialize for SocketAddrValue {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        serialize_socket_wire(&self.0, serializer)
    }
}
impl<'de> Deserialize<'de> for SocketAddrValue {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        deserialize_socket_wire(deserializer).map(Self)
    }
}
impl PostcardValueSerde for SocketAddrValue {}

/// Renders a Windows prefix canonically and reports whether it is verbatim.
///
/// Std compares drive prefixes case-insensitively while the raw prefix bytes
/// keep the original case, so the platform parser's uppercased drive is used.
/// Verbatim prefixes take `\` as their only separator; the other forms accept
/// `/` and use it for the component join.
///
/// A UNC prefix whose server is `?` gets the forward-slash spelling
/// (`//?/share`). The usual backslash spelling (`\\?\share`) is parsed as a
/// verbatim prefix instead, so the two distinct paths would otherwise share
/// bytes. Std's verbatim detection rejects a `/` inside the first four bytes,
/// which keeps `//?/share` a UNC prefix and round-trippable. Every other
/// prefix keeps its established canonical bytes.
///
/// `VerbatimUNC` allows an empty share (`\\?\UNC\server` parses to
/// `VerbatimUNC("server", "")`). The `\` before the share is part of the
/// canonical spelling only when a share or a trailing component follows it;
/// otherwise the prefix ends at the server so the bytes re-parse to the same
/// path.
fn encode_path_prefix(kind: Prefix<'_>, parts_empty: bool) -> Result<(String, bool)> {
    let bad = || VsdbError::Other {
        detail: "path key is not valid UTF-8".into(),
    };
    let text = |value: &OsStr| -> Result<String> {
        value.to_str().map(str::to_owned).ok_or_else(bad)
    };
    Ok(match kind {
        Prefix::Disk(drive) => (format!("{}:", char::from(drive)), false),
        Prefix::VerbatimDisk(drive) => (format!(r"\\?\{}:", char::from(drive)), true),
        Prefix::UNC(server, share) => {
            let (server, share) = (text(server)?, text(share)?);
            if server == "?" {
                (format!("//?/{share}"), false)
            } else {
                (format!(r"\\{}\{}", server, share), false)
            }
        }
        Prefix::VerbatimUNC(server, share) => {
            let (server, share) = (text(server)?, text(share)?);
            if share.is_empty() && parts_empty {
                (format!(r"\\?\UNC\{}", server), true)
            } else {
                (format!(r"\\?\UNC\{}\{}", server, share), true)
            }
        }
        Prefix::Verbatim(name) => (format!(r"\\?\{}", text(name)?), true),
        Prefix::DeviceNS(name) => (format!(r"\\.\{}", text(name)?), false),
    })
}

fn encode_canonical_path(path: &Path, dst: &mut Vec<u8>) -> Result<()> {
    let bad = || VsdbError::Other {
        detail: "path key is not valid UTF-8".into(),
    };
    let mut prefix: Option<PrefixComponent<'_>> = None;
    let mut rooted = false;
    let mut parts: Vec<&str> = Vec::new();
    for component in path.components() {
        match component {
            Component::Prefix(part) => prefix = Some(part),
            // A root after a drive or UNC prefix is a distinct key from the
            // drive-relative form (`C:\a` != `C:a`), so it is kept.
            Component::RootDir => rooted = true,
            // The component iterator drops redundant `.` components for
            // non-verbatim paths but keeps every `.` in a verbatim path,
            // where `.` is significant. Keeping every yielded component
            // therefore stays injective and collapses nothing that compares
            // distinct.
            Component::CurDir => parts.push("."),
            Component::ParentDir => parts.push(".."),
            Component::Normal(part) => parts.push(part.to_str().ok_or_else(bad)?),
        }
    }
    let (rendered, verbatim) = match prefix {
        Some(part) => {
            let (rendered, verbatim) =
                encode_path_prefix(part.kind(), parts.is_empty())?;
            (Some(rendered), verbatim)
        }
        None => (None, false),
    };
    let separator = if verbatim { r"\" } else { "/" };
    let mut text = String::new();
    if let Some(rendered) = &rendered {
        text.push_str(rendered);
        if rooted {
            text.push_str(separator);
        }
    } else if rooted {
        text.push('/');
    }
    text.push_str(&parts.join(separator));
    dst.extend_from_slice(text.as_bytes());
    Ok(())
}

fn decode_canonical_path(bytes: &[u8]) -> Result<PathBuf> {
    let text = std::str::from_utf8(bytes).map_err(|_| VsdbError::Decode {
        detail: "path key bytes are not valid UTF-8".into(),
    })?;
    let path = PathBuf::from(text);
    let mut canonical = Vec::new();
    encode_canonical_path(&path, &mut canonical)?;
    if canonical != bytes {
        return Err(VsdbError::Decode {
            detail: "path key bytes are not in canonical form".into(),
        });
    }
    Ok(path)
}

/// A canonical [`PathBuf`] key codec.
///
/// Equal path spellings such as `a/b` and `a//b` produce identical bytes, so
/// they address one row, while distinct paths stay distinct: the empty path
/// encodes as no bytes and `.` encodes as `.`, and on Windows a drive-rooted
/// path (`C:\a`) is kept distinct from its drive-relative form (`C:a`). Windows
/// prefixes are normalized so equal paths encode identically: drive letters
/// are uppercased (`c:\a` and `C:\a` share bytes) and verbatim paths keep
/// their significant `.` components and `\` separators, so `\\?\C:\a\.\b`
/// stays distinct from `\\?\C:\a\b`. The encoding is the UTF-8 canonical
/// component form. Non-UTF-8 paths are
/// rejected explicitly by the fallible methods ([`KeyEnDe::encode_key_into`],
/// [`KeyEnDe::try_with_encoded_key`]); the infallible convenience methods
/// ([`KeyEnDe::encode_key`], [`KeyEnDe::with_encoded_key`] and the map
/// operations built on them) panic on such a path. Bare [`PathBuf`] is
/// excluded as a codec.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct CanonicalPath(pub PathBuf);

impl From<PathBuf> for CanonicalPath {
    fn from(value: PathBuf) -> Self {
        Self(value)
    }
}

impl From<CanonicalPath> for PathBuf {
    fn from(value: CanonicalPath) -> Self {
        value.0
    }
}

impl KeyEnDe for CanonicalPath {
    fn encode_key_into(&self, dst: &mut Vec<u8>) -> Result<()> {
        encode_canonical_path(&self.0, dst)
    }
    fn with_encoded_key<R>(&self, f: impl FnOnce(&[u8]) -> R) -> R {
        let mut bytes = Vec::new();
        encode_canonical_path(&self.0, &mut bytes).expect("vsdb: encode path key");
        f(&bytes)
    }
    fn try_with_encoded_key<R>(&self, f: impl FnOnce(&[u8]) -> Result<R>) -> Result<R> {
        let mut bytes = Vec::new();
        encode_canonical_path(&self.0, &mut bytes)?;
        f(&bytes)
    }
    fn decode_key(bytes: &[u8]) -> Result<Self> {
        decode_canonical_path(bytes).map(Self)
    }
}

// Container elements serialize the canonical UTF-8 spelling. Postcard frames
// the element, but the text itself is deterministic and injective, so
// `Vec<CanonicalPath>`, `Option<CanonicalPath>` and arrays keep equal keys
// identical and distinct keys distinct. Decoding re-validates the spelling.
impl Serialize for CanonicalPath {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        let mut bytes = Vec::new();
        encode_canonical_path(&self.0, &mut bytes).map_err(serde::ser::Error::custom)?;
        let text = std::str::from_utf8(&bytes).map_err(serde::ser::Error::custom)?;
        serializer.serialize_str(text)
    }
}
impl<'de> Deserialize<'de> for CanonicalPath {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        let path = PathBuf::from(&text);
        let mut canonical = Vec::new();
        encode_canonical_path(&path, &mut canonical)
            .map_err(serde::de::Error::custom)?;
        if canonical != text.as_bytes() {
            return Err(serde::de::Error::custom(
                "path key bytes are not in canonical form",
            ));
        }
        Ok(Self(path))
    }
}
impl PostcardKeySerde for CanonicalPath {}

#[cfg(test)]
mod test {
    use super::*;
    use crate::Mapx;

    #[derive(Clone, Debug, PartialEq, Eq, Hash, serde::Deserialize)]
    struct CollectStrKey(String);

    impl Serialize for CollectStrKey {
        fn serialize<S: serde::Serializer>(
            &self,
            serializer: S,
        ) -> std::result::Result<S::Ok, S::Error> {
            serializer.collect_str(&format_args!("{}", self.0))
        }
    }

    crate::impl_canonical_key!(CollectStrKey);

    #[test]
    fn collect_str_key_over_128_bytes_falls_back_to_heap() {
        let key = CollectStrKey("x".repeat(200));
        let mut map = Mapx::<CollectStrKey, u64>::new();
        map.insert(&key, &42);
        assert_eq!(map.get(&key), Some(42));
        assert!(map.contains_key(&key));
        map.remove(&key);
        assert_eq!(map.get(&key), None);
    }

    #[test]
    fn decoders_reject_trailing_bytes() {
        let mut key_bytes = 1u32.encode_key();
        assert_eq!(u32::decode_key(&key_bytes).unwrap(), 1);
        key_bytes.push(0xff);
        assert!(matches!(
            u32::decode_key(&key_bytes),
            Err(VsdbError::Decode { .. })
        ));

        let mut val_bytes = "ok".to_string().encode_value();
        assert_eq!(String::decode_value(&val_bytes).unwrap(), "ok");
        val_bytes.push(0x01);
        assert!(matches!(
            String::decode_value(&val_bytes),
            Err(VsdbError::Decode { .. })
        ));

        let map = Mapx::<u64, u64>::new();
        let id = map.save_meta().unwrap();
        let path = map.namespace().meta_path(id.map_id);
        let mut meta = std::fs::read(&path).unwrap();
        meta.push(0xaa);
        std::fs::write(&path, &meta).unwrap();
        assert!(matches!(
            Mapx::<u64, u64>::from_meta(id),
            Err(VsdbError::Decode { .. })
        ));
    }

    #[test]
    fn supported_types_keep_their_v19_bytes() {
        assert_eq!(7u8.encode_key(), [7]);
        assert_eq!(1u32.encode_key(), [1]);
        assert_eq!(300u32.encode_key(), [172, 2]);
        assert_eq!(1u64.encode_key(), [1]);
        assert_eq!((-1i32).encode_key(), [1]);
        assert_eq!(false.encode_value(), [0]);
        assert_eq!(true.encode_value(), [1]);
        assert_eq!("a/b".to_string().encode_value(), b"\x03a/b");
        assert_eq!(vec![0u8, 255].encode_value(), [2, 0, 255]);
        assert_eq!([1u8, 2, 3].encode_key(), [1, 2, 3]);

        assert_eq!(u32::decode_key(&[172, 2]).unwrap(), 300);
        assert_eq!(String::decode_value(b"\x03a/b").unwrap(), "a/b");
        assert_eq!(Vec::<u8>::decode_value(&[2, 0, 255]).unwrap(), [0, 255]);
        assert_eq!(<[u8; 3]>::decode_key(&[1, 2, 3]).unwrap(), [1, 2, 3]);
    }

    #[test]
    fn encoders_append_to_a_reused_buffer() {
        let mut dst = vec![0xAA];
        7u32.encode_key_into(&mut dst).unwrap();
        assert_eq!(dst, vec![0xAA, 7]);
        let mut dst = vec![0xBB];
        "x".to_string().encode_value_into(&mut dst).unwrap();
        assert_eq!(dst, vec![0xBB, 1, b'x']);
    }

    #[test]
    fn socket_codecs_preserve_every_ipv6_field() {
        let v6 =
            SocketAddrV6::new(Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, 1), 8080, 7, 42);
        let mut expected = vec![6];
        expected.extend_from_slice(&v6.ip().octets());
        expected.extend_from_slice(&8080u16.to_be_bytes());
        expected.extend_from_slice(&7u32.to_be_bytes());
        expected.extend_from_slice(&42u32.to_be_bytes());

        let key = SocketAddrKey(v6.into());
        assert_eq!(key.encode_key(), expected);
        assert_eq!(SocketAddrKey::decode_key(&expected).unwrap(), key);
        assert_eq!(SocketAddrValue(SocketAddr::V6(v6)).encode_value(), expected);
        assert_eq!(
            SocketAddrValue::decode_value(&expected).unwrap().0,
            SocketAddr::V6(v6)
        );

        // Each address field independently changes the encoding.
        let no_scope = SocketAddrV6::new(*v6.ip(), 8080, 7, 0);
        let no_flow = SocketAddrV6::new(*v6.ip(), 8080, 0, 42);
        let other_port = SocketAddrV6::new(*v6.ip(), 8081, 7, 42);
        let other_ip = SocketAddrV6::new(Ipv6Addr::LOCALHOST, 8080, 7, 42);
        for varied in [no_scope, no_flow, other_port, other_ip] {
            assert_ne!(SocketAddrKey(varied.into()).encode_key(), expected);
        }

        let v4 = SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 80);
        let v4_bytes = SocketAddrKey(v4.into()).encode_key();
        assert_eq!(v4_bytes, [4, 127, 0, 0, 1, 0, 80]);
        assert_eq!(
            SocketAddrKey::decode_key(&v4_bytes).unwrap().0,
            SocketAddr::V4(v4)
        );

        // The bare std codec drops the IPv6-only fields, so distinct scoped
        // addresses alias. This is why the newtypes above are required.
        let lossy = postcard::to_allocvec(&v6).unwrap();
        let restored: SocketAddrV6 = postcard::from_bytes(&lossy).unwrap();
        assert_eq!(restored.flowinfo(), 0);
        assert_eq!(restored.scope_id(), 0);
    }

    #[test]
    fn canonical_path_keys_collapse_equal_spellings() {
        let single = CanonicalPath(PathBuf::from("a/b"));
        let double = CanonicalPath(PathBuf::from("a//b"));
        assert_eq!(single.encode_key(), b"a/b");
        assert_eq!(double.encode_key(), b"a/b");
        assert_eq!(CanonicalPath::decode_key(b"a/b").unwrap(), single);
        assert_eq!(
            CanonicalPath::decode_key(b"a/b").unwrap().0.to_str(),
            Some("a/b"),
            "decoding keeps the canonical spelling"
        );

        assert_eq!(CanonicalPath(PathBuf::from("/a/b")).encode_key(), b"/a/b");
        assert_eq!(CanonicalPath(PathBuf::from(".")).encode_key(), b".");
        assert_eq!(
            CanonicalPath::decode_key(b"/a/b").unwrap(),
            CanonicalPath(PathBuf::from("/a/b"))
        );

        // The empty path and `.` are distinct keys (Path equality compares
        // components), so they must not share an encoding or a row.
        let empty = CanonicalPath(PathBuf::from(""));
        let cur = CanonicalPath(PathBuf::from("."));
        assert_ne!(empty, cur);
        assert_eq!(empty.encode_key(), b"");
        assert_ne!(empty.encode_key(), cur.encode_key());
        assert_eq!(CanonicalPath::decode_key(b"").unwrap(), empty);

        let mut map = Mapx::<CanonicalPath, u32>::new();
        map.insert(&empty, &11);
        map.insert(&cur, &22);
        assert_eq!(map.get(&empty), Some(11));
        assert_eq!(map.get(&cur), Some(22));
        assert_eq!(map.iter().count(), 2);

        // Non-canonical spellings are not accepted on decode.
        assert!(matches!(
            CanonicalPath::decode_key(b"a//b"),
            Err(VsdbError::Decode { .. })
        ));
    }

    #[cfg(windows)]
    #[test]
    fn canonical_path_keeps_drive_root_and_relative_forms_distinct() {
        let rooted = CanonicalPath(PathBuf::from(r"C:\a"));
        let relative = CanonicalPath(PathBuf::from("C:a"));
        assert_ne!(rooted, relative);
        assert_eq!(rooted.encode_key(), b"C:/a");
        assert_eq!(relative.encode_key(), b"C:a");
        assert_eq!(CanonicalPath::decode_key(b"C:/a").unwrap(), rooted);
        assert_eq!(CanonicalPath::decode_key(b"C:a").unwrap(), relative);
    }

    #[cfg(windows)]
    #[test]
    fn canonical_path_normalizes_windows_prefixes() {
        // Drive-letter equality is case-insensitive; the encoding follows it.
        let upper = CanonicalPath(PathBuf::from(r"C:\a"));
        let lower = CanonicalPath(PathBuf::from(r"c:\a"));
        assert_eq!(upper, lower);
        assert_eq!(upper.encode_key(), lower.encode_key());
        assert_eq!(upper.encode_key(), b"C:/a");
        assert_eq!(CanonicalPath::decode_key(b"C:/a").unwrap(), upper);

        // Verbatim paths keep `.` as a significant component and use `\` as
        // their only separator, so these remain distinct keys.
        let dotted = CanonicalPath(PathBuf::from(r"\\?\C:\a\.\b"));
        let plain = CanonicalPath(PathBuf::from(r"\\?\C:\a\b"));
        assert_ne!(dotted, plain);
        assert_ne!(dotted.encode_key(), plain.encode_key());
        assert_eq!(dotted.encode_key(), r"\\?\C:\a\.\b".as_bytes());
        assert_eq!(
            CanonicalPath::decode_key(r"\\?\C:\a\.\b".as_bytes()).unwrap(),
            dotted
        );
        assert_eq!(
            CanonicalPath::decode_key(r"\\?\C:\a\b".as_bytes()).unwrap(),
            plain
        );

        // The drive letter is normalized inside a verbatim prefix too.
        assert_eq!(
            CanonicalPath(PathBuf::from(r"\\?\c:\a")).encode_key(),
            CanonicalPath(PathBuf::from(r"\\?\C:\a")).encode_key()
        );
    }

    #[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq, Eq, Hash)]
    struct DerivedKey {
        path: CanonicalPath,
        socket: SocketAddrKey,
    }
    crate::impl_canonical_key!(DerivedKey);

    #[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq, Eq)]
    struct DerivedValue {
        socket: SocketAddrValue,
    }
    crate::impl_lossless_value!(DerivedValue);

    #[test]
    fn socket_and_path_newtypes_compose_in_containers_and_derives() {
        let v6 = SocketAddrV6::new(Ipv6Addr::LOCALHOST, 7, 11, 13);
        let v4 = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 9);
        let keys = vec![SocketAddrKey(v6.into()), SocketAddrKey(v4.into())];
        let bytes = keys.encode_key();
        assert_eq!(Vec::<SocketAddrKey>::decode_key(&bytes).unwrap(), keys);

        let values = vec![SocketAddrValue(v6.into()), SocketAddrValue(v4.into())];
        let bytes = values.encode_value();
        assert_eq!(
            Vec::<SocketAddrValue>::decode_value(&bytes).unwrap(),
            values
        );

        let array = [SocketAddrKey(v6.into()), SocketAddrKey(v4.into())];
        let bytes = array.encode_key();
        assert_eq!(<[SocketAddrKey; 2]>::decode_key(&bytes).unwrap(), array);

        let path = Some(CanonicalPath(PathBuf::from("a//b")));
        let bytes = path.encode_key();
        assert_eq!(Option::<CanonicalPath>::decode_key(&bytes).unwrap(), path);

        let derived = DerivedKey {
            path: CanonicalPath(PathBuf::from("a/b")),
            socket: SocketAddrKey(v6.into()),
        };
        let bytes = derived.encode_key();
        assert_eq!(DerivedKey::decode_key(&bytes).unwrap(), derived);

        let value = DerivedValue {
            socket: SocketAddrValue(v6.into()),
        };
        let bytes = value.encode_value();
        assert_eq!(DerivedValue::decode_value(&bytes).unwrap(), value);

        // Public operations accept the nested forms.
        let mut values = Mapx::<u32, Option<SocketAddrValue>>::new();
        values.insert(&1, &Some(SocketAddrValue(v6.into())));
        assert_eq!(values.get(&1), Some(Some(SocketAddrValue(v6.into()))));

        let mut paths = Mapx::<Option<CanonicalPath>, u32>::new();
        let key = Some(CanonicalPath(PathBuf::from("a//b")));
        paths.insert(&key, &3);
        assert_eq!(
            paths.get(&Some(CanonicalPath(PathBuf::from("a/b")))),
            Some(3)
        );

        let mut derived_map = Mapx::<DerivedKey, DerivedValue>::new();
        derived_map.insert(&derived, &value);
        assert_eq!(derived_map.get(&derived), Some(value));

        derived_map.remove(&derived);
        assert_eq!(derived_map.get(&derived), None);
    }

    #[cfg(unix)]
    #[test]
    fn canonical_path_rejects_non_utf8() {
        use std::{ffi::OsStr, os::unix::ffi::OsStrExt};

        let path = PathBuf::from(OsStr::from_bytes(b"a/\xff"));
        assert!(
            CanonicalPath(path)
                .encode_key_into(&mut Vec::new())
                .is_err()
        );
    }

    #[test]
    fn excluded_forms_are_not_lossless() {
        let json_false = serde_json::Value::Bool(false);
        let json_zero = serde_json::Value::Number(0u64.into());
        let false_bytes = postcard::to_allocvec(&json_false).unwrap();
        let zero_bytes = postcard::to_allocvec(&json_zero).unwrap();
        assert_eq!(false_bytes, zero_bytes);
        assert!(postcard::from_bytes::<serde_json::Value>(&zero_bytes).is_err());

        // An exhausted 255..=255 serializes as [0, 255], the same bytes as a
        // fresh 0..=255, so the empty state is lost.
        let mut exhausted = 255u8..=255u8;
        for _ in exhausted.by_ref() {}
        assert!(exhausted.is_empty());
        let fresh_wide = 0u8..=255u8;
        assert!(!fresh_wide.is_empty());
        assert_eq!(
            postcard::to_allocvec(&exhausted).unwrap(),
            postcard::to_allocvec(&fresh_wide).unwrap()
        );

        // The fresh 255..=255 range is a distinct state with different bytes.
        let fresh_last = 255u8..=255u8;
        assert_ne!(
            postcard::to_allocvec(&exhausted).unwrap(),
            postcard::to_allocvec(&fresh_last).unwrap()
        );
    }

    #[test]
    fn refcell_value_delegates_to_the_inner_codec() {
        let cell = RefCell::new(300u32);
        let bytes = cell.encode_value();
        assert_eq!(bytes, 300u32.encode_value());
        assert_eq!(
            RefCell::<u32>::decode_value(&bytes).unwrap().into_inner(),
            300
        );
    }

    #[test]
    fn refcell_encoding_reports_an_active_mutable_borrow() {
        let cell = RefCell::new(1u32);
        let guard = cell.borrow_mut();
        let mut dst = Vec::new();
        assert!(matches!(
            cell.encode_value_into(&mut dst),
            Err(VsdbError::Encoding(_))
        ));
        drop(guard);
        assert!(cell.encode_value_into(&mut dst).is_ok());
    }

    #[test]
    fn nested_socket_wire_tags_and_payloads_are_pinned() {
        let v4 = SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 80);
        let v6 =
            SocketAddrV6::new(Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, 1), 8080, 7, 42);
        let v4_key = SocketAddrKey(v4.into());
        let v6_key = SocketAddrKey(v6.into());
        let v4_value = SocketAddrValue(SocketAddr::V4(v4));
        let v6_value = SocketAddrValue(SocketAddr::V6(v6));

        // Nested wire form: explicit tag 0 for IPv4, 1 for IPv6, then the
        // payload in field order. Postcard writes the tag and the u16/u32
        // fields as varints and the fixed byte arrays verbatim.
        let wire_v4: &[u8] = &[0, 127, 0, 0, 1, 80];
        let wire_v6: &[u8] = &[
            1, 0xfe, 0x80, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0x90, 0x3f, 0x07,
            0x2a,
        ];

        assert_eq!(postcard::to_allocvec(&v4_key).unwrap(), wire_v4);
        assert_eq!(postcard::to_allocvec(&v6_key).unwrap(), wire_v6);
        assert_eq!(postcard::to_allocvec(&v6_value).unwrap(), wire_v6);

        // The standalone codec keeps tags 4 and 6 and its fixed widths.
        assert_eq!(v4_key.encode_key(), [4, 127, 0, 0, 1, 0, 80]);
        assert_eq!(v6_key.encode_key().len(), 27);
        assert_eq!(v6_key.encode_key()[0], 6);

        // Vectors, options, arrays and application structs carry the same
        // framed tag and payload.
        let vector = vec![v6_key, v4_key];
        let mut expected_vector = vec![2u8];
        expected_vector.extend_from_slice(wire_v6);
        expected_vector.extend_from_slice(wire_v4);
        assert_eq!(postcard::to_allocvec(&vector).unwrap(), expected_vector);
        assert_eq!(
            Vec::<SocketAddrKey>::decode_key(&expected_vector).unwrap(),
            vector
        );

        let some = Some(v6_value);
        let mut expected_option = vec![1u8];
        expected_option.extend_from_slice(wire_v6);
        assert_eq!(postcard::to_allocvec(&some).unwrap(), expected_option);
        assert_eq!(
            Option::<SocketAddrValue>::decode_value(&expected_option).unwrap(),
            some
        );

        let some_v4 = Some(v4_value);
        let mut expected_option_v4 = vec![1u8];
        expected_option_v4.extend_from_slice(wire_v4);
        assert_eq!(postcard::to_allocvec(&some_v4).unwrap(), expected_option_v4);
        assert_eq!(
            Option::<SocketAddrValue>::decode_value(&expected_option_v4).unwrap(),
            some_v4
        );

        let array = [v4_key, v6_key];
        let mut expected_array = wire_v4.to_vec();
        expected_array.extend_from_slice(wire_v6);
        assert_eq!(postcard::to_allocvec(&array).unwrap(), expected_array);
        assert_eq!(
            <[SocketAddrKey; 2]>::decode_key(&expected_array).unwrap(),
            array
        );

        let derived = DerivedValue {
            socket: SocketAddrValue(SocketAddr::V6(v6)),
        };
        assert_eq!(postcard::to_allocvec(&derived).unwrap(), wire_v6);
        assert_eq!(DerivedValue::decode_value(wire_v6).unwrap(), derived);

        let derived_v4 = DerivedValue { socket: v4_value };
        assert_eq!(postcard::to_allocvec(&derived_v4).unwrap(), wire_v4);
        assert_eq!(DerivedValue::decode_value(wire_v4).unwrap(), derived_v4);

        // Every IPv6 field survives the fixture round trip.
        match SocketAddrKey::decode_key(&v6_key.encode_key()).unwrap().0 {
            SocketAddr::V6(decoded) => {
                assert_eq!(decoded.ip(), v6.ip());
                assert_eq!(decoded.port(), v6.port());
                assert_eq!(decoded.flowinfo(), 7);
                assert_eq!(decoded.scope_id(), 42);
            }
            SocketAddr::V4(_) => panic!("expected an IPv6 socket"),
        }
        assert_eq!(
            postcard::from_bytes::<SocketAddrKey>(wire_v4).unwrap(),
            v4_key
        );
        assert_eq!(
            postcard::from_bytes::<SocketAddrValue>(wire_v6).unwrap().0,
            SocketAddr::V6(v6)
        );

        // An unassigned nested tag is rejected rather than reinterpreted.
        assert!(postcard::from_bytes::<SocketAddrKey>(&[2, 0, 0, 0, 0, 0, 0]).is_err());
    }

    #[test]
    fn socket_newtypes_round_trip_through_self_describing_serde() {
        // The wire form is name-tagged in self-describing formats, so the
        // deserializer must accept the same names the serializer emits.
        let v4 =
            SocketAddrKey(SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 80).into());
        let json = serde_json::to_string(&v4).unwrap();
        assert_eq!(serde_json::from_str::<SocketAddrKey>(&json).unwrap(), v4);

        let v6 =
            SocketAddrV6::new(Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, 1), 8080, 7, 42);
        let value = SocketAddrValue(SocketAddr::V6(v6));
        let json = serde_json::to_string(&value).unwrap();
        assert_eq!(
            serde_json::from_str::<SocketAddrValue>(&json).unwrap(),
            value
        );
    }

    #[cfg(windows)]
    #[test]
    fn canonical_path_keeps_unc_and_verbatim_prefixes_distinct() {
        // `//?/share/file` parses as the UNC prefix `("?", "share")`, while
        // `\\?\share/file` parses as a verbatim prefix. The paths differ, so
        // their encodings must differ too.
        let unc = CanonicalPath(PathBuf::from("//?/share/file"));
        let verbatim = CanonicalPath(PathBuf::from(r"\\?\share/file"));
        assert_ne!(unc, verbatim);
        assert_eq!(unc.encode_key(), b"//?/share/file");
        assert_eq!(verbatim.encode_key(), b"\\\\?\\share/file");
        assert_ne!(unc.encode_key(), verbatim.encode_key());

        assert_eq!(CanonicalPath::decode_key(b"//?/share/file").unwrap(), unc);
        assert_eq!(
            CanonicalPath::decode_key(b"\\\\?\\share/file").unwrap(),
            verbatim
        );

        // Equal spellings of the UNC prefix still canonicalize together.
        let spelled = CanonicalPath(PathBuf::from(r"\\?/share/file"));
        assert_eq!(spelled, unc);
        assert_eq!(spelled.encode_key(), unc.encode_key());

        // Distinct values for the two keys survive a reopen.
        let mut map = Mapx::<CanonicalPath, u32>::new();
        map.insert(&unc, &11);
        map.insert(&verbatim, &22);
        assert_eq!(map.get(&unc), Some(11));
        assert_eq!(map.get(&verbatim), Some(22));
        assert_eq!(map.iter().count(), 2);

        let id = map.save_meta().unwrap();
        drop(map);
        let reopened = Mapx::<CanonicalPath, u32>::from_meta(id).unwrap();
        assert_eq!(
            reopened.get(&CanonicalPath(PathBuf::from("//?/share/file"))),
            Some(11)
        );
        assert_eq!(
            reopened.get(&CanonicalPath(PathBuf::from(r"\\?\share/file"))),
            Some(22)
        );
        assert_eq!(reopened.iter().count(), 2);
    }

    #[test]
    fn empty_verbatim_unc_share_keeps_the_separator_only_before_a_component() {
        let server = OsStr::new("server");
        let empty = OsStr::new("");
        let share = OsStr::new("share");

        // With no following component the prefix ends at the server; a rooted
        // path reuses that form and the caller appends the root separator.
        assert_eq!(
            encode_path_prefix(Prefix::VerbatimUNC(server, empty), true)
                .unwrap()
                .0,
            r"\\?\UNC\server"
        );
        // A following component keeps the share separator so
        // `VerbatimUNC("server", "")` plus `file` cannot collide with
        // `VerbatimUNC("server", "file")`.
        assert_eq!(
            encode_path_prefix(Prefix::VerbatimUNC(server, empty), false)
                .unwrap()
                .0,
            r"\\?\UNC\server\"
        );
        // Non-empty shares are unchanged.
        assert_eq!(
            encode_path_prefix(Prefix::VerbatimUNC(server, share), false)
                .unwrap()
                .0,
            r"\\?\UNC\server\share"
        );
    }

    #[cfg(windows)]
    #[test]
    fn canonical_path_round_trips_empty_verbatim_unc_share() {
        // `VerbatimUNC` allows an empty share, so std parses
        // `\\?\UNC\server` as `VerbatimUNC("server", "")` with no root. The
        // encoded bytes must re-parse to that same path instead of gaining a
        // trailing root separator.
        let spellings = [
            r"\\?\UNC\server",
            r"\\?\UNC\server\",
            r"\\?\UNC\server\\file",
            r"\\?\UNC\",
            r"\\?\UNC\\",
            r"\\?\UNC\\share",
        ];
        for spelling in spellings {
            let path = CanonicalPath(PathBuf::from(spelling));
            let bytes = path.encode_key();
            let decoded = CanonicalPath::decode_key(&bytes)
                .unwrap_or_else(|err| panic!("{spelling:?} -> {bytes:?}: {err}"));
            assert_eq!(decoded, path, "{spelling:?}");
            assert_eq!(decoded.encode_key(), bytes, "{spelling:?}");
        }

        // A bare server stays distinct from its rooted form, and an
        // empty-share child stays distinct from a non-empty share.
        let bare = CanonicalPath(PathBuf::from(r"\\?\UNC\server"));
        let rooted = CanonicalPath(PathBuf::from(r"\\?\UNC\server\"));
        let shared_file = CanonicalPath(PathBuf::from(r"\\?\UNC\server\file"));
        let empty_share_file = CanonicalPath(PathBuf::from(r"\\?\UNC\server\\file"));
        assert_ne!(bare.encode_key(), rooted.encode_key());
        assert_ne!(shared_file.encode_key(), empty_share_file.encode_key());

        let mut map = Mapx::<CanonicalPath, u32>::new();
        map.insert(&bare, &1);
        map.insert(&rooted, &2);
        map.insert(&shared_file, &3);
        map.insert(&empty_share_file, &4);
        assert_eq!(map.iter().count(), 4);

        let id = map.save_meta().unwrap();
        drop(map);
        let reopened = Mapx::<CanonicalPath, u32>::from_meta(id).unwrap();
        assert_eq!(
            reopened.get(&CanonicalPath(PathBuf::from(r"\\?\UNC\server"))),
            Some(1)
        );
        assert_eq!(
            reopened.get(&CanonicalPath(PathBuf::from(r"\\?\UNC\server\"))),
            Some(2)
        );
        assert_eq!(
            reopened.get(&CanonicalPath(PathBuf::from(r"\\?\UNC\server\file"))),
            Some(3)
        );
        assert_eq!(
            reopened.get(&CanonicalPath(PathBuf::from(r"\\?\UNC\server\\file"))),
            Some(4)
        );
    }
}

//! Versioned, self-contained proof transport; independent of trie cache files.

use super::{MptProof, SmtProof};
use crate::{Result, VsdbError};
use serde::{
    Deserialize, Deserializer, Serialize, Serializer, de,
    de::{SeqAccess, Visitor},
    ser::SerializeStruct,
};
use std::{fmt, marker::PhantomData, result::Result as StdResult};

// These tags and field orders are wire contracts. A new layout needs a new tag.
const MPT_FORMAT: [u8; 8] = *b"VSMPTP01";
const SMT_FORMAT: [u8; 8] = *b"VSSMTP01";

/// One MPT proof node per nibble of the longest supported key, plus the root.
/// Proof query keys may exceed the insertion key-length limit, so this bound
/// follows the verification nibble budget rather than `MAX_MPT_KEY_LEN`.
const MAX_MPT_NODES: usize = 2 * super::MAX_MPT_KEY_LEN + 1;
/// The SMT path has one sibling per bit of the key hash, matching the
/// verifier's own bound.
const MAX_SMT_SIBLINGS: usize = super::smt::TREE_DEPTH;

/// Deserializes a proof vector only after checking its declared length and
/// while enforcing the limit on element counts it can observe.
///
/// A count above the limit reported by the size hint is rejected before the
/// vector is allocated. Without a usable size hint the decoder materializes
/// up to `MAX` elements and rejects the sequence when it detects an
/// additional element; that extra element is consumed only as `IgnoredAny`,
/// so a crafted frame cannot force storage disproportionate to its own
/// length.
fn bounded_seq<'de, D, T, const MAX: usize>(
    deserializer: D,
) -> StdResult<Vec<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    struct Bounded<T, const MAX: usize>(PhantomData<T>);
    impl<'de, T: Deserialize<'de>, const MAX: usize> Visitor<'de> for Bounded<T, MAX> {
        type Value = Vec<T>;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(formatter, "at most {MAX} proof elements")
        }

        fn visit_seq<A: SeqAccess<'de>>(
            self,
            mut seq: A,
        ) -> StdResult<Self::Value, A::Error> {
            let hint = seq.size_hint();
            if let Some(size) = hint
                && size > MAX
            {
                return Err(de::Error::custom(format!(
                    "proof element count {size} exceeds the limit {MAX}"
                )));
            }
            let mut out = Vec::with_capacity(hint.unwrap_or(0).min(MAX));
            loop {
                // Check the bound before asking for another element. A decoder
                // with no size hint must not materialize an element past the
                // limit; `IgnoredAny` only consumes the extra element when the
                // sequence exceeds the bound.
                if out.len() == MAX {
                    if seq.next_element::<de::IgnoredAny>()?.is_some() {
                        return Err(de::Error::custom(format!(
                            "proof element count exceeds the limit {MAX}"
                        )));
                    }
                    return Ok(out);
                }
                match seq.next_element()? {
                    Some(value) => out.push(value),
                    None => return Ok(out),
                }
            }
        }
    }
    deserializer.deserialize_seq(Bounded::<T, MAX>(PhantomData))
}

fn bounded_nodes<'de, D>(deserializer: D) -> StdResult<Vec<Vec<u8>>, D::Error>
where
    D: Deserializer<'de>,
{
    bounded_seq::<D, Vec<u8>, MAX_MPT_NODES>(deserializer)
}

fn bounded_siblings<'de, D>(deserializer: D) -> StdResult<Vec<[u8; 32]>, D::Error>
where
    D: Deserializer<'de>,
{
    bounded_seq::<D, [u8; 32], MAX_SMT_SIBLINGS>(deserializer)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MptWire {
    format: [u8; 8],
    key: Vec<u8>,
    value: Option<Vec<u8>>,
    #[serde(deserialize_with = "bounded_nodes")]
    nodes: Vec<Vec<u8>>,
}

impl Serialize for MptProof {
    fn serialize<S: Serializer>(&self, serializer: S) -> StdResult<S::Ok, S::Error> {
        let mut wire = serializer.serialize_struct("MptProof", 4)?;
        wire.serialize_field("format", &MPT_FORMAT)?;
        wire.serialize_field("key", &self.key)?;
        wire.serialize_field("value", &self.value)?;
        wire.serialize_field("nodes", &self.nodes)?;
        wire.end()
    }
}

impl<'de> Deserialize<'de> for MptProof {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> StdResult<Self, D::Error> {
        let wire = MptWire::deserialize(deserializer)?;
        if wire.format != MPT_FORMAT {
            return Err(de::Error::custom("unsupported MPT proof format"));
        }
        Ok(Self {
            key: wire.key,
            value: wire.value,
            nodes: wire.nodes,
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SmtWire {
    format: [u8; 8],
    key_hash: [u8; 32],
    leaf: Option<([u8; 32], Vec<u8>)>,
    #[serde(deserialize_with = "bounded_siblings")]
    siblings: Vec<[u8; 32]>,
}

impl Serialize for SmtProof {
    fn serialize<S: Serializer>(&self, serializer: S) -> StdResult<S::Ok, S::Error> {
        let mut wire = serializer.serialize_struct("SmtProof", 4)?;
        wire.serialize_field("format", &SMT_FORMAT)?;
        wire.serialize_field("key_hash", &self.key_hash)?;
        wire.serialize_field("leaf", &self.leaf)?;
        wire.serialize_field("siblings", &self.siblings)?;
        wire.end()
    }
}

impl<'de> Deserialize<'de> for SmtProof {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> StdResult<Self, D::Error> {
        let wire = SmtWire::deserialize(deserializer)?;
        if wire.format != SMT_FORMAT {
            return Err(de::Error::custom("unsupported SMT proof format"));
        }
        Ok(Self {
            key_hash: wire.key_hash,
            leaf: wire.leaf,
            siblings: wire.siblings,
        })
    }
}

fn decode<T: de::DeserializeOwned>(bytes: &[u8], expected: &[u8; 8]) -> Result<T> {
    let tag = bytes
        .get(..expected.len())
        .ok_or_else(|| VsdbError::Decode {
            detail: "incomplete proof format header".into(),
        })?;
    if tag != expected {
        return Err(VsdbError::Decode {
            detail: format!(
                "unsupported proof format {tag:?}; expected {}",
                String::from_utf8_lossy(expected),
            ),
        });
    }
    let (proof, remaining) = postcard::take_from_bytes(bytes)?;
    if !remaining.is_empty() {
        return Err(VsdbError::Decode {
            detail: "trailing bytes after proof".into(),
        });
    }
    Ok(proof)
}

impl MptProof {
    /// Encodes this proof as the version-1 postcard representation.
    ///
    /// Fields, in order: the eight-byte `VSMPTP01` tag, key, optional value,
    /// and encoded nodes. This is also the representation used by serde.
    pub fn to_bytes(&self) -> Result<Vec<u8>> {
        Ok(postcard::to_allocvec(self)?)
    }

    /// Decodes exactly one versioned proof, rejecting trailing bytes.
    ///
    /// Checks the transport format, not whether the proof matches a root.
    /// Call [`MptCalc::verify_proof`](super::MptCalc::verify_proof) with the
    /// expected root and key before relying on the decoded value.
    ///
    /// # Errors
    ///
    /// Returns [`VsdbError::Decode`] for an incomplete or unsupported format
    /// header, or for trailing bytes after the proof. Returns
    /// [`VsdbError::Encoding`] when postcard decoding fails, including a node
    /// count above the transport limit of 2,049 nodes. The limit is enforced
    /// before a vector whose size hint reports an oversized count is allocated.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        decode(bytes, &MPT_FORMAT)
    }
}

impl SmtProof {
    /// Encodes this proof as the version-1 postcard representation.
    ///
    /// Fields, in order: the eight-byte `VSSMTP01` tag, key hash, optional
    /// terminal leaf, and sibling hashes. Serde uses the same representation.
    pub fn to_bytes(&self) -> Result<Vec<u8>> {
        Ok(postcard::to_allocvec(self)?)
    }

    /// Decodes exactly one versioned proof, rejecting trailing bytes.
    ///
    /// Checks the transport format, not whether the proof matches a root.
    /// Call [`SmtCalc::verify_proof`](super::SmtCalc::verify_proof) with the
    /// expected root and key before relying on the decoded value.
    ///
    /// # Errors
    ///
    /// Returns [`VsdbError::Decode`] for an incomplete or unsupported format
    /// header, or for trailing bytes after the proof. Returns
    /// [`VsdbError::Encoding`] when postcard decoding fails, including a
    /// sibling count above the tree depth of 256. The limit is enforced
    /// before a vector whose size hint reports an oversized count is allocated.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        decode(bytes, &SMT_FORMAT)
    }
}

#[cfg(test)]
mod tests {
    use super::bounded_seq;
    use serde::{
        Deserialize, Deserializer,
        de::{self, DeserializeSeed, SeqAccess, Visitor},
    };
    use std::{
        result::Result,
        sync::atomic::{AtomicUsize, Ordering},
    };

    static MATERIALIZED: AtomicUsize = AtomicUsize::new(0);

    struct Element;
    impl<'de> Deserialize<'de> for Element {
        fn deserialize<D: Deserializer<'de>>(
            _deserializer: D,
        ) -> Result<Self, D::Error> {
            MATERIALIZED.fetch_add(1, Ordering::Relaxed);
            Ok(Element)
        }
    }

    /// A sequence decoder that reports no size hint, like a format that does
    /// not know its element count before reading them.
    struct NoHintSeq {
        remaining: usize,
    }
    impl<'de> Deserializer<'de> for NoHintSeq {
        type Error = de::value::Error;
        fn deserialize_any<V: Visitor<'de>>(
            self,
            _visitor: V,
        ) -> Result<V::Value, Self::Error> {
            Err(de::Error::custom("deserialize_any unsupported"))
        }
        fn deserialize_seq<V: Visitor<'de>>(
            self,
            visitor: V,
        ) -> Result<V::Value, Self::Error> {
            visitor.visit_seq(NoHintAccess {
                remaining: self.remaining,
            })
        }
        serde::forward_to_deserialize_any! {
            bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str
            string bytes byte_buf option unit unit_struct newtype_struct tuple
            tuple_struct map struct enum identifier ignored_any
        }
    }
    struct NoHintAccess {
        remaining: usize,
    }
    impl<'de> SeqAccess<'de> for NoHintAccess {
        type Error = de::value::Error;
        fn next_element_seed<T: DeserializeSeed<'de>>(
            &mut self,
            seed: T,
        ) -> Result<Option<T::Value>, Self::Error> {
            if self.remaining == 0 {
                return Ok(None);
            }
            self.remaining -= 1;
            seed.deserialize(de::value::UnitDeserializer::new())
                .map(Some)
        }
        fn size_hint(&self) -> Option<usize> {
            None
        }
    }

    #[test]
    fn unknown_count_sequence_stops_before_materializing_past_the_limit() {
        const MAX: usize = 4;
        for count in [0, MAX, MAX + 1, MAX + 3] {
            MATERIALIZED.store(0, Ordering::Relaxed);
            let decoded =
                bounded_seq::<NoHintSeq, Element, MAX>(NoHintSeq { remaining: count });
            if count > MAX {
                assert!(decoded.is_err(), "count {count} must exceed the limit");
            } else {
                assert_eq!(decoded.unwrap().len(), count);
            }
            assert_eq!(
                MATERIALIZED.load(Ordering::Relaxed),
                count.min(MAX),
                "count {count} materialized an element past the limit"
            );
        }
    }
}

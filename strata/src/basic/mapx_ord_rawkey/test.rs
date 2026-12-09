use super::*;
use std::cell::RefCell;

// A deliberately non-canonical value encoding: value codecs only need a
// lossless round trip, and this exercises write-back that must not rewrite it.
crate::impl_lossless_value!(std::collections::HashMap<u32, u32>);

#[test]
fn test_insert() {
    let mut hdr: MapxOrdRawKey<usize> = MapxOrdRawKey::new();
    let max = 100;
    (0..max)
        .map(|i: usize| (i.to_be_bytes(), (max + i)))
        .for_each(|(key, value)| {
            let key = key.to_vec();
            assert!(hdr.get(&key).is_none());
            hdr.entry(&key[..]).or_insert(value);
            hdr.insert(&key[..], &value);
            assert!(hdr.contains_key(&key[..]));
            assert_eq!(hdr.get(&key[..]).unwrap(), value);
            hdr.remove(&key[..]);
            assert!(hdr.get(&key[..]).is_none());
            hdr.insert(&key[..], &value);
        });
    hdr.clear();
    (0..max).map(|i: usize| i.to_be_bytes()).for_each(|key| {
        assert!(hdr.get(key).is_none());
    });
}

#[test]
fn test_valueende() {
    let cnt = 100;
    let dehdr = {
        let mut hdr: MapxOrdRawKey<usize> = MapxOrdRawKey::new();
        (0..cnt)
            .map(|i: usize| (i.to_be_bytes(), i))
            .for_each(|(key, value)| {
                hdr.insert(&key[..], &value);
            });
        <MapxOrdRawKey<usize> as ValueEnDe>::encode_value(&hdr)
    };
    let reloaded = <MapxOrdRawKey<usize> as ValueEnDe>::decode_value(&dehdr).unwrap();
    (0..cnt).map(|i: usize| i).for_each(|i| {
        assert_eq!(i, reloaded.get(i.to_be_bytes()).unwrap());
    });
}

#[test]
fn test_iter() {
    let mut hdr: MapxOrdRawKey<usize> = MapxOrdRawKey::new();
    let max = 100;
    (0..max)
        .map(|i: usize| (i.to_be_bytes(), i))
        .for_each(|(key, value)| {
            hdr.insert(&key[..], &value);
        });
    for (key, _) in hdr.iter().collect::<Vec<_>>().into_iter() {
        hdr.remove(&key);
    }
}

#[test]
fn test_keys() {
    let mut hdr: MapxOrdRawKey<usize> = MapxOrdRawKey::new();
    hdr.insert([3], &3);
    hdr.insert([1], &1);
    hdr.insert([2], &2);
    // Raw keys in ascending byte order.
    let keys: Vec<Vec<u8>> = hdr.keys().collect();
    assert_eq!(keys, vec![vec![1u8], vec![2u8], vec![3u8]]);
    assert_eq!(hdr.keys().next_back(), Some(vec![3u8]));
    assert_eq!(hdr.keys().count(), hdr.iter().count());
}

#[test]
fn test_first_last() {
    let mut hdr: MapxOrdRawKey<usize> = MapxOrdRawKey::new();
    let max = 100;
    (0..max)
        .map(|i: usize| (i.to_be_bytes(), i))
        .for_each(|(key, value)| {
            hdr.insert(&key[..], &value);
        });
    let (_, value) = hdr.first().unwrap();
    assert_eq!(0, value);

    let (_, value) = hdr.last().unwrap();
    assert_eq!(max - 1, value);
}

#[test]
fn test_values() {
    let mut hdr: MapxOrdRawKey<usize> = MapxOrdRawKey::new();
    let max = 100;
    (0..max)
        .map(|i: usize| (i.to_be_bytes(), i))
        .for_each(|(key, value)| {
            hdr.insert(&key[..], &value);
        });
    for (i, (_, it)) in hdr.iter().enumerate() {
        assert_eq!(i, it);
    }
}

#[test]
fn test_values_first_last() {
    let mut hdr: MapxOrdRawKey<usize> = MapxOrdRawKey::new();
    let max = 100;
    (0..max)
        .map(|i: usize| (i.to_be_bytes(), i))
        .for_each(|(key, value)| {
            hdr.insert(&key[..], &value);
        });
    let (_, value) = hdr.iter().next().unwrap();
    assert_eq!(0, value);

    let (_, value) = hdr.iter().next_back().unwrap();
    assert_eq!(max - 1, value);
}

#[test]
fn test_save_and_from_meta() {
    let mut hdr: MapxOrdRawKey<String> = MapxOrdRawKey::new();
    hdr.insert([1u8], &"hello".to_string());
    hdr.insert([2u8], &"world".to_string());

    let id = hdr.save_meta().unwrap();
    assert_eq!(id, hdr.instance_id());

    let restored: MapxOrdRawKey<String> = MapxOrdRawKey::from_meta(id).unwrap();
    assert_eq!(restored.get([1u8]), Some("hello".to_string()));
    assert_eq!(restored.get([2u8]), Some("world".to_string()));
    assert!(restored.is_the_same_instance(&hdr));
}

/// Postcard serde roundtrip for MapxOrdRawKey.
#[test]
fn test_serde_roundtrip() {
    let mut hdr: MapxOrdRawKey<Vec<u8>> = MapxOrdRawKey::new();
    hdr.insert(b"key1", &vec![1, 2, 3]);
    hdr.insert(b"key2", &vec![4, 5, 6]);

    let bytes = postcard::to_allocvec(&hdr).unwrap();
    let restored: MapxOrdRawKey<Vec<u8>> = postcard::from_bytes(&bytes).unwrap();

    assert!(restored.is_the_same_instance(&hdr));
    assert_eq!(restored.get(b"key1"), Some(vec![1, 2, 3]));
    assert_eq!(restored.get(b"key2"), Some(vec![4, 5, 6]));
}

/// from_meta nonexistent.
#[test]
fn test_from_meta_nonexistent() {
    assert!(MapxOrdRawKey::<String>::from_meta(u64::MAX).is_err());
}

/// Restore from meta and mutate.
#[test]
fn test_meta_restore_then_mutate() {
    let mut hdr: MapxOrdRawKey<u64> = MapxOrdRawKey::new();
    hdr.insert([1u8], &100);

    let id = hdr.save_meta().unwrap();
    let mut restored: MapxOrdRawKey<u64> = MapxOrdRawKey::from_meta(id).unwrap();
    restored.insert([2u8], &200);

    assert_eq!(hdr.get([2u8]), Some(200));
}

#[test]
fn test_update_persists_interior_mutable_value() {
    let mut hdr: MapxOrdRawKey<RefCell<u32>> = MapxOrdRawKey::new();
    hdr.insert([1u8], &RefCell::new(10));

    hdr.update([1u8], |value| *value.get_mut() = 20).unwrap();

    assert_eq!(*hdr.get([1u8]).unwrap().borrow(), 20);
}

// =====================================================================
// PartialEq (regression: must compare *decoded* values, not raw bytes)
// =====================================================================

/// `0.0_f64 == -0.0_f64` decodes equal despite encoding to different
/// bytes — `MapxOrdRawKey`'s `PartialEq` must agree with `f64`'s own,
/// not a byte-level comparison.
#[test]
fn test_partial_eq_decodes_values_not_bytes() {
    let mut m1: MapxOrdRawKey<f64> = MapxOrdRawKey::new();
    m1.insert([1u8], &0.0_f64);

    let mut m2: MapxOrdRawKey<f64> = MapxOrdRawKey::new();
    m2.insert([1u8], &-0.0_f64);

    assert_eq!(
        m1, m2,
        "maps holding decode-equal values must compare equal"
    );
}

/// Conversely, two bit-identical NaNs decode as *unequal* per IEEE-754
/// (`NaN != NaN`) — a byte-derived `PartialEq` would wrongly call them
/// equal.
#[test]
fn test_partial_eq_nan_values_are_never_equal() {
    let mut m1: MapxOrdRawKey<f64> = MapxOrdRawKey::new();
    m1.insert([1u8], &f64::NAN);

    let mut m2: MapxOrdRawKey<f64> = MapxOrdRawKey::new();
    m2.insert([1u8], &f64::NAN);

    assert_ne!(m1, m2, "NaN must never compare equal, even to itself");
}

// =====================================================================
// get_mut write-back (unstable encodings must not look like edits)
// =====================================================================

struct Drift(u32);

impl crate::common::ende::ValueEnDe for Drift {
    fn encode_value_into(&self, dst: &mut Vec<u8>) -> crate::common::error::Result<()> {
        static TAG: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(1);
        let tag = TAG.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        postcard::to_io(&(self.0, tag), dst)?;
        Ok(())
    }

    fn decode_value(bytes: &[u8]) -> crate::common::error::Result<Self> {
        let (n, _tag): (u32, u32) = postcard::from_bytes(bytes)?;
        Ok(Drift(n))
    }
}

#[test]
fn get_mut_does_not_rewrite_non_idempotent_encoding() {
    let mut map: MapxOrdRawKey<Drift> = MapxOrdRawKey::new();
    map.insert([1], &Drift(7));
    let before = map.inner.get([1]).unwrap();

    {
        let guard = map.get_mut([1]).unwrap();
        assert_eq!(guard.0, 7);
    }
    assert_eq!(
        map.inner.get([1]).unwrap(),
        before,
        "non-mutating get_mut must not rewrite an unstable encoding"
    );

    {
        let mut guard = map.get_mut([1]).unwrap();
        guard.0 = 8;
    }
    assert_eq!(map.get([1]).unwrap().0, 8);

    let before = map.inner.get([1]).unwrap();
    for (_k, v) in map.iter_mut() {
        assert_eq!(v.0, 8);
    }
    assert_eq!(map.inner.get([1]).unwrap(), before);
}

#[test]
fn get_mut_does_not_rewrite_hashmap_encoding() {
    use std::collections::HashMap;

    let mut map: MapxOrdRawKey<HashMap<u32, u32>> = MapxOrdRawKey::new();
    let mut saw_unstable = false;
    for seed in 0..32u32 {
        let mut value = HashMap::new();
        value.insert(seed, 1);
        value.insert(seed.wrapping_add(10), 2);
        value.insert(seed.wrapping_add(20), 3);
        let key = seed.to_be_bytes();
        map.insert(key, &value);
        let before = map.inner.get(key).unwrap();
        let round_trip = <HashMap<u32, u32> as ValueEnDe>::decode_value(&before)
            .unwrap()
            .encode_value();
        if round_trip != before {
            saw_unstable = true;
        }
        {
            let guard = map.get_mut(key).unwrap();
            assert_eq!(guard.get(&seed), Some(&1));
        }
        assert_eq!(map.inner.get(key).unwrap(), before);
    }
    assert!(
        saw_unstable,
        "HashMap postcard encoding did not drift; the regression would not fire"
    );
}

#[test]
fn guards_discard_edits_interrupted_by_panic() {
    use std::panic::{AssertUnwindSafe, catch_unwind};

    #[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
    struct Acct {
        a: u64,
        b: u64,
    }
    crate::impl_lossless_value!(Acct);

    let mut map: MapxOrdRawKey<Acct> = MapxOrdRawKey::new();
    map.insert([1], &Acct { a: 1, b: 1 });

    // A half-finished two-field update must not become durable.
    let r = catch_unwind(AssertUnwindSafe(|| {
        let mut g = map.get_mut([1]).unwrap();
        g.a = 100;
        panic!("interrupted before b was updated");
    }));
    assert!(r.is_err());
    assert_eq!(map.get([1]), Some(Acct { a: 1, b: 1 }));

    let r = catch_unwind(AssertUnwindSafe(|| {
        let mut it = map.iter_mut();
        let (_, mut v) = it.next().unwrap();
        v.a = 100;
        panic!("interrupted iteration");
    }));
    assert!(r.is_err());
    assert_eq!(map.get([1]), Some(Acct { a: 1, b: 1 }));

    let r = catch_unwind(AssertUnwindSafe(|| {
        let _g = map.entry(&[2][..]).or_insert(Acct { a: 2, b: 2 });
        panic!("interrupted insert");
    }));
    assert!(r.is_err());
    assert!(map.get([2]).is_none());

    // Completed edits still persist.
    map.get_mut([1]).unwrap().a = 7;
    assert_eq!(map.get([1]), Some(Acct { a: 7, b: 1 }));
}

#[test]
fn try_get_propagates_decode_errors_and_preserves_empty_values() {
    let mut map = MapxOrdRawKey::<Vec<u8>>::new();
    map.insert(b"empty", &Vec::new());
    map.inner.insert(b"bad", [0xff]);
    assert_eq!(map.try_get(b"empty").unwrap(), Some(Vec::new()));
    assert_eq!(map.try_get(b"missing").unwrap(), None);
    assert!(map.try_get(b"bad").is_err());
    let view = map.read_view();
    assert_eq!(view.get(b"empty"), Some(Vec::new()));
}

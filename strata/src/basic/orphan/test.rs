use super::*;
use std::cell::RefCell;

#[derive(
    Default, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Deserialize, Serialize,
)]
struct Foo {
    a: i32,
    b: String,
    c: bool,
}
crate::impl_lossless_value!(Foo);

#[test]
fn test_compare() {
    assert_eq!(Orphan::new(0), 0);
    assert!(Orphan::new(111) > 0);
    assert!(Orphan::new(111) >= 0);
    assert!(Orphan::new(0) < 111);
    assert!(Orphan::new(0) <= 111);
}

#[test]
fn test_calc() {
    assert_eq!(Orphan::new(111) + 111, 222);
    assert_eq!(Orphan::new(111) - 111, 0);
    assert_eq!(Orphan::new(111) * 111, 111 * 111);
    assert_eq!(Orphan::new(111) / 2, 55);
    assert_eq!(Orphan::new(111) % 2, 1);

    assert_eq!(-Orphan::new(111), -111);
    assert_eq!(!Orphan::new(111), !111);

    assert_eq!(Orphan::new(111) >> 2, 111 >> 2);
    assert_eq!(Orphan::new(111) << 2, 111 << 2);

    assert_eq!(Orphan::new(111) | 2, 111 | 2);
    assert_eq!(Orphan::new(111) & 2, 111 & 2);
    assert_eq!(Orphan::new(111) ^ 2, 111 ^ 2);
}
#[test]
fn test_mut() {
    let mut v = Orphan::new(1);
    v += 1;
    assert_eq!(v, 2);
    v *= 100;
    assert_eq!(v, 200);
    v -= 1;
    assert_eq!(v, 199);
    v /= 10;
    assert_eq!(v, 19);
    v %= 10;
    assert_eq!(v, 9);

    *v.get_mut() = -v.get_value();
    assert_eq!(v, -9);
}

#[test]
fn custom_types() {
    assert_eq!(Orphan::new(Foo::default()), Foo::default());
    assert_eq!(Orphan::new(Foo::default()), Orphan::new(Foo::default()));

    assert!(
        Orphan::new(Foo::default())
            < Foo {
                a: 1,
                b: "".to_string(),
                c: true
            }
    );
    assert!(
        Orphan::new(Foo::default())
            <= Foo {
                a: 1,
                b: "".to_string(),
                c: true
            }
    );

    assert!(Orphan::new(Foo::default()) >= Foo::default());
    assert!(Orphan::new(Foo::default()) >= Orphan::new(Foo::default()));
}

#[test]
fn test_save_and_from_meta() {
    let o = Orphan::new(42i64);

    let id = o.save_meta().unwrap();
    assert_eq!(id, o.instance_id());

    let restored: Orphan<i64> = Orphan::from_meta(id).unwrap();
    assert_eq!(restored.get_value(), 42);
    assert!(restored.is_the_same_instance(&o));
}

#[test]
fn test_from_meta_rejects_wrong_value_type() {
    let o = Orphan::new(42u64);
    let id = o.save_meta().unwrap();
    assert!(Orphan::<u32>::from_meta(id).is_err());
}

/// Postcard serde roundtrip for Orphan.
#[test]
fn test_serde_roundtrip() {
    let o = Orphan::new(999u64);
    let bytes = postcard::to_allocvec(&o).unwrap();
    let restored: Orphan<u64> = postcard::from_bytes(&bytes).unwrap();
    assert!(restored.is_the_same_instance(&o));
    assert_eq!(restored.get_value(), 999);
}

/// Serialized size should be minimal.
#[test]
fn test_serde_size() {
    let o = Orphan::new(0u32);
    let bytes = postcard::to_allocvec(&o).unwrap();
    assert!(bytes.len() <= 64, "expected ≤64 bytes, got {}", bytes.len());
}

/// from_meta with nonexistent ID.
#[test]
fn test_from_meta_nonexistent() {
    assert!(Orphan::<u64>::from_meta(u64::MAX).is_err());
}

/// Mutate after meta restore.
#[test]
fn test_meta_restore_then_mutate() {
    let o = Orphan::new(10i32);
    let id = o.save_meta().unwrap();

    let mut restored: Orphan<i32> = Orphan::from_meta(id).unwrap();
    *restored.get_mut() = 42;

    assert_eq!(o.get_value(), 42);
}

#[test]
fn test_update_persists_interior_mutable_value() {
    let mut o = Orphan::new(RefCell::new(10u32));

    o.update(|value| *value.get_mut() = 20).unwrap();

    assert_eq!(*o.get_value().borrow(), 20);
}

/// ValueEnDe roundtrip for Orphan.
#[test]
fn test_valueende_roundtrip() {
    let o = Orphan::new("hello".to_string());
    let encoded = o.encode_value();
    let decoded: Orphan<String> = Orphan::decode_value(&encoded).unwrap();
    assert!(decoded.is_the_same_instance(&o));
    assert_eq!(decoded.get_value(), "hello".to_string());
}

/// Orphan holding a complex type (Mapx inside).
#[test]
fn test_orphan_of_mapx_serde_roundtrip() {
    use crate::basic::mapx::Mapx;
    let mut m: Mapx<u32, String> = Mapx::new();
    m.insert(&1, &"one".into());
    m.insert(&2, &"two".into());

    let o: Orphan<Mapx<u32, String>> = Orphan::new(m);
    let bytes = postcard::to_allocvec(&o).unwrap();
    let restored: Orphan<Mapx<u32, String>> = postcard::from_bytes(&bytes).unwrap();

    let inner = restored.get_value();
    assert_eq!(inner.get(&1), Some("one".into()));
    assert_eq!(inner.get(&2), Some("two".into()));
}

#[test]
fn get_mut_discards_edit_interrupted_by_panic() {
    use std::panic::{AssertUnwindSafe, catch_unwind};

    let mut o = Orphan::new(vec![1u8, 2, 3]);
    let r = catch_unwind(AssertUnwindSafe(|| {
        let mut g = o.get_mut();
        g.push(4);
        panic!("interrupted edit");
    }));
    assert!(r.is_err());
    assert_eq!(o.get_value(), vec![1, 2, 3]);

    o.get_mut().push(4);
    assert_eq!(o.get_value(), vec![1, 2, 3, 4]);
}

#[test]
fn get_mut_outliving_caught_panic_writes_back() {
    use std::panic::{AssertUnwindSafe, catch_unwind};

    let mut o = Orphan::new(vec![1u8, 2, 3]);
    let mut g = o.get_mut();
    g.push(4);
    let r = catch_unwind(AssertUnwindSafe(|| panic!("caught before guard drop")));
    assert!(r.is_err());
    // The unwind finished before the guard dropped, so the guard cannot
    // observe the caught panic and keeps the edit.
    drop(g);
    assert_eq!(o.get_value(), vec![1, 2, 3, 4]);
}

#[test]
fn get_mut_created_while_unwinding_still_writes() {
    use std::panic::{AssertUnwindSafe, catch_unwind};

    struct EditOnDrop<'a>(&'a mut Orphan<Vec<u8>>);
    impl Drop for EditOnDrop<'_> {
        fn drop(&mut self) {
            self.0.get_mut().push(4);
        }
    }

    let mut o = Orphan::new(vec![1u8, 2, 3]);
    let r = catch_unwind(AssertUnwindSafe(|| {
        let _cleanup = EditOnDrop(&mut o);
        panic!("unwind through a cleanup guard");
    }));
    assert!(r.is_err());
    assert_eq!(o.get_value(), vec![1, 2, 3, 4]);
}

#[test]
fn unchanged_guard_preserves_non_idempotent_encoding() {
    use std::sync::atomic::{AtomicU32, Ordering};

    struct Drift(u32);
    impl ValueEnDe for Drift {
        fn encode_value_into(&self, dst: &mut Vec<u8>) -> Result<()> {
            static TAG: AtomicU32 = AtomicU32::new(0);
            postcard::to_io(&(self.0, TAG.fetch_add(1, Ordering::Relaxed)), dst)?;
            Ok(())
        }
        fn decode_value(bytes: &[u8]) -> Result<Self> {
            let (value, _tag): (u32, u32) = postcard::from_bytes(bytes)?;
            Ok(Self(value))
        }
    }

    let mut value = Orphan::new(Drift(7));
    let before = value.raw().get([]).unwrap();
    {
        let guard = value.get_mut();
        assert_eq!(guard.0, 7);
    }
    assert_eq!(value.raw().get([]).unwrap(), before);
    value.get_mut().0 = 8;
    assert_eq!(value.get_value().0, 8);
}

#[test]
fn restore_rejects_missing_value_row() {
    let mut o = Orphan::new(42u64);
    let id = o.save_meta().unwrap();
    let encoded = postcard::to_allocvec(&o).unwrap();
    o.inner.remove([]);

    assert!(matches!(
        Orphan::<u64>::from_meta(id),
        Err(crate::VsdbError::Corrupt { .. })
    ));
    assert!(matches!(
        o.update(|v| *v += 1),
        Err(crate::VsdbError::Corrupt { .. })
    ));
    assert!(matches!(
        o.clone_in(&o.namespace()),
        Err(crate::VsdbError::Corrupt { .. })
    ));
    assert!(postcard::from_bytes::<Orphan<u64>>(&encoded).is_err());
}

#[test]
fn from_meta_checks_namespace_identity_and_trailing_bytes() {
    use std::fs;

    let ns = Namespace::create().unwrap();
    let named = Orphan::new_in(&ns, 77u64);
    let named_id = named.save_meta().unwrap();
    let restored = Orphan::<u64>::from_meta(named_id).unwrap();
    assert_eq!(restored.get_value(), 77);
    assert_eq!(restored.instance_id(), named_id);

    let other = Orphan::new_in(&ns, 88u64);
    let other_id = other.save_meta().unwrap();
    fs::copy(ns.meta_path(named_id.map_id), ns.meta_path(other_id.map_id)).unwrap();
    assert!(matches!(
        Orphan::<u64>::from_meta(other_id),
        Err(crate::VsdbError::Decode { .. })
    ));

    let mut trailing = fs::read(ns.meta_path(named_id.map_id)).unwrap();
    trailing.push(0);
    fs::write(ns.meta_path(named_id.map_id), trailing).unwrap();
    assert!(matches!(
        Orphan::<u64>::from_meta(named_id),
        Err(crate::VsdbError::Decode { .. })
    ));
}

/// Serializes a nested map created under the ambient namespace and records
/// that namespace, proving the initial-value encoder ran inside the scope.
struct AmbientNestedMap {
    seen: std::sync::Arc<std::sync::atomic::AtomicU64>,
}

crate::impl_lossless_value!(AmbientNestedMap);

impl serde::Serialize for AmbientNestedMap {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use std::sync::atomic::Ordering;
        use vsdb_core::MapxRaw;

        let nested = MapxRaw::new();
        self.seen.store(nested.namespace().id(), Ordering::SeqCst);
        serde::Serialize::serialize(&nested, serializer)
    }
}

impl<'de> serde::Deserialize<'de> for AmbientNestedMap {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        use std::sync::{Arc, atomic::AtomicU64};
        use vsdb_core::MapxRaw;

        let _nested = MapxRaw::deserialize(deserializer)?;
        Ok(Self {
            seen: Arc::new(AtomicU64::new(u64::MAX)),
        })
    }
}

#[test]
fn new_in_encodes_the_initial_value_inside_the_requested_namespace() {
    use std::sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    };

    let ns = Namespace::create().unwrap();
    let id = ns.id();
    let seen = Arc::new(AtomicU64::new(u64::MAX));
    let value = Orphan::new_in(
        &ns,
        AmbientNestedMap {
            seen: Arc::clone(&seen),
        },
    );
    assert_eq!(seen.load(Ordering::SeqCst), id);
    assert_eq!(value.namespace().id(), id);
    drop(value);
    ns.close().unwrap();
    Namespace::destroy(id).unwrap();
}

#[test]
fn new_in_keeps_the_initial_value_encoder_namespace_during_tls_teardown() {
    use std::sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    };

    struct Finalizer {
        ns: Namespace,
        seen: Arc<AtomicU64>,
    }
    impl Drop for Finalizer {
        fn drop(&mut self) {
            let _ = Orphan::new_in(
                &self.ns,
                AmbientNestedMap {
                    seen: Arc::clone(&self.seen),
                },
            );
        }
    }

    thread_local! {
        static FINALIZER: RefCell<Option<Finalizer>> = const { RefCell::new(None) };
    }

    let ns = Namespace::create().unwrap();
    let id = ns.id();
    let seen = Arc::new(AtomicU64::new(u64::MAX));
    let child_ns = ns.clone();
    let child_seen = Arc::clone(&seen);
    std::thread::spawn(move || {
        // Register the finalizer before the ambient stack so teardown
        // destroys the stack first and the finalizer runs without it.
        FINALIZER.with(|slot| {
            slot.replace(Some(Finalizer {
                ns: child_ns,
                seen: child_seen,
            }));
        });
        let _ = Namespace::current();
    })
    .join()
    .unwrap();

    assert_eq!(seen.load(Ordering::SeqCst), id);
    drop(ns);
    Namespace::close_by_id(id).unwrap();
    Namespace::destroy(id).unwrap();
}

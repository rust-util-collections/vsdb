use super::*;
use std::{env, fs, mem::size_of};

#[test]
fn wal_sync_preserves_empty_keys_and_prefix_isolation() {
    let mut map = MapxRaw::new();
    let mut other = MapxRaw::new_in(&map.namespace());
    map.insert([], b"empty-key-value");
    map.insert([1], b"one-byte-user-key");
    other.insert([], b"other-prefix");
    map.sync_wal();
    map.sync_wal();
    assert_eq!(map.iter().count(), 2);
    assert_eq!(map.get([]).as_deref(), Some(b"empty-key-value".as_slice()));
    assert_eq!(
        map.get([1]).as_deref(),
        Some(b"one-byte-user-key".as_slice())
    );
    assert_eq!(other.get([]).as_deref(), Some(b"other-prefix".as_slice()));
}

#[test]
fn test_insert() {
    let mut hdr = MapxRaw::new();
    let max = 100;
    (0..max)
        .map(|i: u64| (to_bytes(i), to_bytes(max + i)))
        .for_each(|(key, value)| {
            assert!(hdr.get(key).is_none());
            hdr.entry(&key).or_insert(&value);

            // After inserting, should exist
            assert!(hdr.contains_key(key));
            assert_eq!(&hdr.get(key).unwrap()[..], &value[..]);

            // Remove it
            hdr.remove(key);
            assert!(hdr.get(key).is_none());

            // Insert again
            hdr.insert(key, value);
            assert!(hdr.contains_key(key));
        });

    hdr.clear();
    (0..max).map(|i: u64| to_bytes(i)).for_each(|key| {
        assert!(hdr.get(key).is_none());
    });
}

#[test]
fn test_iter() {
    let mut hdr = MapxRaw::new();
    let max = 100;
    (0..max)
        .map(|i: u64| (to_bytes(i), to_bytes(i)))
        .for_each(|(key, value)| {
            hdr.insert(key, value);
        });

    hdr.iter_mut().for_each(|(_k, mut v)| {
        *v = to_bytes(to_u64(&v) + 1).to_vec();
    });

    for (idx, (_key, value)) in hdr.iter().enumerate() {
        assert_eq!(idx as u64 + 1, to_u64(&value));
    }
}

#[test]
fn test_first_last() {
    let mut hdr = MapxRaw::new();
    let max = 100;
    (0..max)
        .map(|i: u64| (to_bytes(i), to_bytes(i)))
        .for_each(|(key, value)| {
            hdr.insert(key, value);
        });

    let (_, value) = hdr.iter().next().unwrap();
    let val = to_u64(&value);
    assert_eq!(0, val);

    let (_, value) = hdr.iter().next_back().unwrap();
    let val = to_u64(&value);
    assert_eq!(max - 1, val);
}

#[test]
fn test_batch() {
    let mut hdr = MapxRaw::new();
    let max = 100u64;

    {
        let mut batch = hdr.batch();
        for i in 0..max {
            let key = to_bytes(i);
            let value = to_bytes(max + i);
            batch.insert(key, value);
        }
        batch.commit().unwrap();
    }

    for i in 0..max {
        let key = to_bytes(i);
        let value = to_bytes(max + i);
        assert_eq!(&hdr.get(key).unwrap()[..], &value[..]);
    }

    {
        let mut batch = hdr.batch();
        for i in 0..max {
            let key = to_bytes(i);
            batch.remove(key);
        }
        batch.commit().unwrap();
    }

    for i in 0..max {
        let key = to_bytes(i);
        assert!(hdr.get(key).is_none());
    }
}

#[test]
fn test_batch_wiped() {
    let mut hdr = MapxRaw::new();
    let max = 100u64;

    for i in 0..max {
        hdr.insert(to_bytes(i), to_bytes(i));
    }

    // The wipe and the new rows commit in one atomic batch: pre-existing
    // keys vanish, keys staged after the wipe survive it.
    {
        let mut batch = hdr.batch_wiped();
        batch.insert(to_bytes(7), to_bytes(70));
        batch.insert(to_bytes(max + 1), to_bytes(71));
        batch.commit().unwrap();
    }

    assert_eq!(hdr.iter().count(), 2);
    assert_eq!(&hdr.get(to_bytes(7)).unwrap()[..], &to_bytes(70)[..]);
    assert_eq!(&hdr.get(to_bytes(max + 1)).unwrap()[..], &to_bytes(71)[..]);
    for i in (0..max).filter(|&i| i != 7) {
        assert!(hdr.get(to_bytes(i)).is_none());
    }

    // A bare wiped batch behaves like clear().
    hdr.batch_wiped().commit().unwrap();
    assert_eq!(hdr.iter().count(), 0);

    // The map remains fully usable afterwards.
    hdr.insert(to_bytes(1), to_bytes(2));
    assert_eq!(&hdr.get(to_bytes(1)).unwrap()[..], &to_bytes(2)[..]);
}

#[test]
fn test_clear_large() {
    let mut hdr = MapxRaw::new();
    // Well above the old 4096-key chunk size: the whole wipe must land
    // in one atomic batch (a single range tombstone).
    let max = 5000u64;
    for i in 0..max {
        hdr.insert(to_bytes(i), to_bytes(i));
    }

    hdr.clear();
    assert_eq!(hdr.iter().count(), 0);
    assert!(hdr.get(to_bytes(0)).is_none());
    assert!(hdr.get(to_bytes(max - 1)).is_none());

    // Writes after the clear are visible (they carry higher seqnums
    // than the tombstone).
    hdr.insert(to_bytes(3), to_bytes(4));
    assert_eq!(hdr.iter().count(), 1);
    assert_eq!(&hdr.get(to_bytes(3)).unwrap()[..], &to_bytes(4)[..]);
}

fn to_u64(bytes: &[u8]) -> u64 {
    u64::from_be_bytes(<[u8; size_of::<u64>()]>::try_from(bytes).unwrap())
}

fn to_bytes(i: u64) -> [u8; size_of::<u64>()] {
    i.to_be_bytes()
}

#[test]
fn test_save_and_from_meta() {
    let mut hdr = MapxRaw::new();
    hdr.insert([1], [10]);
    hdr.insert([2], [20]);

    let id = hdr.save_meta().unwrap();
    assert_eq!(id, hdr.instance_id());

    let restored = MapxRaw::from_meta(id).unwrap();
    assert_eq!(restored.get([1]), Some(vec![10]));
    assert_eq!(restored.get([2]), Some(vec![20]));
    assert!(restored.is_the_same_instance(&hdr));
}

#[test]
fn test_from_meta_rejects_misaddressed_payload() {
    let a = MapxRaw::new();
    let b = MapxRaw::new();
    let a_id = a.save_meta().unwrap();
    let b_id = b.save_meta().unwrap();
    let ns = a.namespace();
    let b_meta = fs::read(ns.meta_path(b_id.map_id)).unwrap();
    fs::write(ns.meta_path(a_id.map_id), b_meta).unwrap();

    assert!(MapxRaw::from_meta(a_id).is_err());
}

#[test]
fn test_from_meta_canonicalizes_default_namespace_id() {
    let map = MapxRaw::new();
    let id = map.save_meta().unwrap();
    let noncanonical = InstanceId {
        map_id: id.map_id,
        ns: Some(DEFAULT_NS_ID),
    };

    assert!(
        MapxRaw::from_meta(noncanonical)
            .unwrap()
            .is_the_same_instance(&map)
    );
}

#[test]
fn test_from_meta_rejects_legacy_prefix_metadata() {
    // Pre-v13.4 meta files stored a bare 8-byte prefix; v14 removed the
    // legacy acceptance path, so such a file must be rejected.
    let mut hdr = MapxRaw::new();
    hdr.insert([1], [10]);

    let id = hdr.instance_id();
    let path = crate::common::Namespace::default_ns().meta_path(id.map_id);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, hdr.instance_id().map_id.to_le_bytes()).unwrap();

    assert!(MapxRaw::from_meta(id).is_err());

    // Re-saving under the current (magic-tagged) format restores access.
    let id = hdr.save_meta().unwrap();
    let restored = MapxRaw::from_meta(id).unwrap();
    assert_eq!(restored.get([1]), Some(vec![10]));
    assert!(restored.is_the_same_instance(&hdr));
}

#[test]
fn test_from_meta_nonexistent() {
    assert!(MapxRaw::from_meta(u64::MAX).is_err());
}

/// Verify postcard serde roundtrip produces a valid, usable MapxRaw.
#[test]
fn test_serde_roundtrip() {
    let mut hdr = MapxRaw::new();
    for i in 0u64..50 {
        hdr.insert(i.to_be_bytes(), (i * 10).to_be_bytes());
    }

    let bytes = postcard::to_allocvec(&hdr).unwrap();
    let restored: MapxRaw = postcard::from_bytes(&bytes).unwrap();

    assert!(restored.is_the_same_instance(&hdr));
    for i in 0u64..50 {
        assert_eq!(
            &restored.get(i.to_be_bytes()).unwrap()[..],
            &(i * 10).to_be_bytes()
        );
    }
}

/// Verify the serialized size stays compact while carrying a metadata magic.
#[test]
fn test_serde_size() {
    let hdr = MapxRaw::new();
    let bytes = postcard::to_allocvec(&hdr).unwrap();
    // engine::Mapx hand-written serde: magic + 8-byte prefix as a byte string.
    assert_eq!(bytes.len(), 25);
    assert_eq!(&bytes[1..9], b"VSMAPX02");
}

#[test]
fn test_serde_rejects_raw_prefix_bytes() {
    let hdr = MapxRaw::new();
    assert!(
        postcard::from_bytes::<MapxRaw>(&hdr.instance_id().map_id.to_le_bytes())
            .is_err()
    );
}

#[test]
fn test_serde_rejects_legacy_prefix_payload() {
    let hdr = MapxRaw::new();
    // A pre-magic (v13 legacy) payload is a bare 8-byte prefix; it must
    // be rejected unconditionally — the legacy acceptance path was
    // removed in v14.
    let legacy_payload =
        postcard::to_allocvec(&hdr.instance_id().map_id.to_le_bytes().as_slice())
            .unwrap();
    assert!(postcard::from_bytes::<MapxRaw>(&legacy_payload).is_err());
}

#[test]
fn test_serde_rejects_allocator_future_prefix() {
    let mut meta = Vec::new();
    meta.extend_from_slice(b"VSMAPX02");
    meta.extend_from_slice(&u64::MAX.to_le_bytes());
    meta.extend_from_slice(&0u64.to_le_bytes());

    let payload = postcard::to_allocvec(meta.as_slice()).unwrap();
    assert!(postcard::from_bytes::<MapxRaw>(&payload).is_err());
}

#[test]
fn test_serde_reserves_recovered_future_prefix() {
    // Run on a fresh thread so `hdr` starts at index 0 of an 8,192-ID window
    // and `hdr + 1` is guaranteed to lie below `NEXT_BATCH` in our own batch.
    std::thread::spawn(|| {
        let hdr = MapxRaw::new();
        let future = hdr.instance_id().map_id + 1;

        let mut meta = Vec::new();
        meta.extend_from_slice(b"VSMAPX02");
        meta.extend_from_slice(&future.to_le_bytes());
        meta.extend_from_slice(&0u64.to_le_bytes());
        let payload = postcard::to_allocvec(meta.as_slice()).unwrap();

        let mut recovered: MapxRaw = postcard::from_bytes(&payload).unwrap();
        recovered.insert(b"k", b"recovered");

        let mut next = MapxRaw::new();
        next.insert(b"k", b"next");

        assert_ne!(next.instance_id().map_id, future);
        assert_eq!(&recovered.get(b"k").unwrap()[..], b"recovered");
        assert_eq!(&next.get(b"k").unwrap()[..], b"next");
    })
    .join()
    .unwrap();
}

/// Mutate after restoring from meta — ensures the restored handle is fully live.
#[test]
fn test_meta_restore_then_mutate() {
    let mut hdr = MapxRaw::new();
    hdr.insert(b"k1", b"v1");

    let id = hdr.save_meta().unwrap();
    let mut restored = MapxRaw::from_meta(id).unwrap();

    // Mutate through the restored handle
    restored.insert(b"k2", b"v2");
    restored.remove(b"k1");

    assert!(restored.get(b"k1").is_none());
    assert_eq!(&restored.get(b"k2").unwrap()[..], b"v2");

    // Original handle sees the same data (same underlying storage)
    assert!(hdr.get(b"k1").is_none());
    assert_eq!(&hdr.get(b"k2").unwrap()[..], b"v2");
}

/// INV-E3 (prefix scoping): two independently created instances must be
/// fully isolated — no operation through one handle may ever observe or
/// affect the other's data, even for identical keys.
#[test]
fn test_prefix_isolation_between_instances() {
    let mut a = MapxRaw::new();
    let mut b = MapxRaw::new();
    assert!(!a.is_the_same_instance(&b));

    // Same keys, different values, interleaved writes.
    for i in 0u64..100 {
        a.insert(to_bytes(i), to_bytes(i));
        b.insert(to_bytes(i), to_bytes(i + 1000));
    }
    for i in 0u64..100 {
        assert_eq!(to_u64(&a.get(to_bytes(i)).unwrap()), i);
        assert_eq!(to_u64(&b.get(to_bytes(i)).unwrap()), i + 1000);
    }

    // A key present in only one instance is invisible to the other.
    a.insert(to_bytes(500), to_bytes(500));
    assert!(b.get(to_bytes(500)).is_none());

    // Removal through one handle never affects the other.
    a.remove(to_bytes(0));
    assert!(a.get(to_bytes(0)).is_none());
    assert_eq!(to_u64(&b.get(to_bytes(0)).unwrap()), 1000);

    // Iteration is scoped: each handle sees exactly its own entries.
    assert_eq!(a.iter().count(), 100); // 1..=99 plus key 500
    assert_eq!(b.iter().count(), 100);
    for (_, v) in b.iter() {
        assert!(to_u64(&v) >= 1000);
    }

    // clear() is scoped to the instance.
    b.clear();
    assert!(b.iter().next().is_none());
    assert_eq!(a.iter().count(), 100);
    assert_eq!(to_u64(&a.get(to_bytes(1)).unwrap()), 1);
}

#[test]
fn guards_discard_edits_interrupted_by_panic() {
    use std::panic::{AssertUnwindSafe, catch_unwind};

    let mut map = MapxRaw::new();
    map.insert([1], b"one");
    map.insert([2], b"two");

    let r = catch_unwind(AssertUnwindSafe(|| {
        let mut g = map.get_mut([1]).unwrap();
        *g = b"half-done".to_vec();
        panic!("interrupted edit");
    }));
    assert!(r.is_err());
    assert_eq!(map.get([1]).as_deref(), Some(b"one".as_slice()));

    let r = catch_unwind(AssertUnwindSafe(|| {
        let mut it = map.iter_mut();
        let (_, mut v) = it.next().unwrap();
        *v = b"half-done".to_vec();
        panic!("interrupted iteration");
    }));
    assert!(r.is_err());
    assert_eq!(map.get([1]).as_deref(), Some(b"one".as_slice()));

    let r = catch_unwind(AssertUnwindSafe(|| {
        let mut it = map.iter_mut();
        let (_, mut v) = it.next_back().unwrap();
        *v = b"half-done".to_vec();
        panic!("interrupted reverse iteration");
    }));
    assert!(r.is_err());
    assert_eq!(map.get([2]).as_deref(), Some(b"two".as_slice()));

    let r = catch_unwind(AssertUnwindSafe(|| {
        let _g = map.entry(&[3]).or_insert(b"three");
        panic!("interrupted insert");
    }));
    assert!(r.is_err());
    assert!(map.get([3]).is_none());
}

#[test]
fn guard_created_while_unwinding_still_writes() {
    use std::panic::{AssertUnwindSafe, catch_unwind};

    struct EditOnDrop<'a>(&'a mut MapxRaw);
    impl Drop for EditOnDrop<'_> {
        fn drop(&mut self) {
            {
                let mut g = self.0.get_mut([1]).unwrap();
                *g = b"cleanup".to_vec();
            }
            let (_, mut back) = self.0.iter_mut().next_back().unwrap();
            *back = b"cleanup-back".to_vec();
        }
    }

    let mut map = MapxRaw::new();
    map.insert([1], b"one");
    map.insert([2], b"two");
    let r = catch_unwind(AssertUnwindSafe(|| {
        let _cleanup = EditOnDrop(&mut map);
        panic!("unwind through a cleanup guard");
    }));
    assert!(r.is_err());
    assert_eq!(map.get([1]).as_deref(), Some(b"cleanup".as_slice()));
    assert_eq!(map.get([2]).as_deref(), Some(b"cleanup-back".as_slice()));
}

#[test]
fn guard_outliving_caught_panic_writes_back() {
    use std::panic::{AssertUnwindSafe, catch_unwind};

    let mut map = MapxRaw::new();
    map.insert([1], b"one");

    let mut guard = map.get_mut([1]).unwrap();
    *guard = b"after-catch".to_vec();
    let r = catch_unwind(AssertUnwindSafe(|| panic!("caught before guard drop")));
    assert!(r.is_err());
    // The unwind finished before the guard dropped, so the guard cannot
    // observe the caught panic and keeps the edit.
    drop(guard);
    assert_eq!(map.get([1]).as_deref(), Some(b"after-catch".as_slice()));
}

#[test]
fn guards_retain_iterator_lifetime_and_skip_clean_writes() {
    use crate::basic::mapx_raw::Entry;

    let ns = crate::Namespace::create().unwrap();
    let mut map = MapxRaw::new_in(&ns);
    map.insert([1], b"one");
    map.insert([2], b"two");
    map.insert([3], b"three");
    ns.flush();

    let memtable_bytes = || -> usize {
        ns.memory_usage()
            .shards
            .iter()
            .map(|s| s.active_memtable_bytes + s.immutable_memtable_bytes)
            .sum()
    };
    let baseline = memtable_bytes();

    {
        let g = map.get_mut([2]).unwrap();
        assert_eq!(&*g, b"two");
    }
    {
        let mut it = map.iter_mut();
        let (_, front) = it.next().unwrap();
        let (_, back) = it.next_back().unwrap();
        assert_eq!(&*front, b"one");
        assert_eq!(&*back, b"three");
    }
    if let Entry::Vacant(vacant) = map.entry(&[4]) {
        let slot = vacant.into_slot();
        assert!(slot.is_empty());
    }
    assert_eq!(memtable_bytes(), baseline);
    assert!(map.get([4]).is_none());

    {
        let mut it = map.iter_mut();
        let (front_key, mut front) = it.next().unwrap();
        let (back_key, mut back) = it.next_back().unwrap();
        drop(it);
        assert_eq!(front_key, [1]);
        assert_eq!(back_key, [3]);
        *front = b"ONE".to_vec();
        *back = b"THREE".to_vec();
    }
    assert_eq!(map.get([1]).as_deref(), Some(b"ONE".as_slice()));
    assert_eq!(map.get([2]).as_deref(), Some(b"two".as_slice()));
    assert_eq!(map.get([3]).as_deref(), Some(b"THREE".as_slice()));
}

#[test]
fn atomic_write_file_replaces_without_leftovers() {
    let dir =
        env::temp_dir().join(format!("vsdb_atomic_write_{}", rand::random::<u64>()));
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("meta.bin");
    crate::common::atomic_write_file(&path, b"first").unwrap();
    crate::common::atomic_write_file(&path, b"second").unwrap();
    assert_eq!(fs::read(&path).unwrap(), b"second");
    assert_eq!(fs::read_dir(&dir).unwrap().count(), 1);
    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn concurrent_atomic_write_file_never_fails_or_trims_target() {
    let dir = env::temp_dir()
        .join(format!("vsdb_atomic_write_race_{}", rand::random::<u64>()));
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("meta.bin");
    let payloads: Vec<_> = (1..=8).map(|i| vec![i; usize::from(i) * 4096]).collect();
    crate::common::atomic_write_file(&path, &payloads[0]).unwrap();
    let start = std::sync::Barrier::new(payloads.len());
    std::thread::scope(|s| {
        for payload in &payloads {
            s.spawn(|| {
                start.wait();
                for _ in 0..100 {
                    crate::common::atomic_write_file(&path, payload).unwrap();
                    let observed = fs::read(&path).unwrap();
                    assert!(
                        payloads.contains(&observed),
                        "partial replacement observed"
                    );
                }
            });
        }
    });
    assert!(payloads.contains(&fs::read(&path).unwrap()));
    assert_eq!(fs::read_dir(&dir).unwrap().count(), 1);
    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn atomic_write_file_removes_staging_file_after_rename_failure() {
    let dir = env::temp_dir().join(format!(
        "vsdb_atomic_write_failure_{}",
        rand::random::<u64>()
    ));
    let path = dir.join("meta.bin");
    fs::create_dir_all(&path).unwrap();
    assert!(crate::common::atomic_write_file(&path, b"replacement").is_err());
    assert!(path.is_dir());
    assert_eq!(fs::read_dir(&dir).unwrap().count(), 1);
    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn batch_range_delete_respects_endpoints_and_order() {
    let mut map = MapxRaw::new();
    for key in [b"a".as_slice(), b"a\0", b"b", b"c"] {
        map.insert(key, key);
    }
    let r = map.reader();
    let before = r.read_view();
    let mut batch = map.batch();
    batch.delete_range(b"a", b"c");
    batch.insert(b"b", b"x");
    batch.delete_range(b"z", b"c");
    batch.commit().unwrap();
    assert_eq!(
        map.range(b"a"..b"c").collect::<Vec<_>>(),
        [(b"b".to_vec(), b"x".to_vec())]
    );
    assert_eq!(before.range(b"a"..b"c").count(), 3);
    assert_eq!(map.last().unwrap().0, b"c");
}

#[test]
fn concurrent_first_access_observes_one_map_identity() {
    let map = MapxRaw::new();
    let start = std::sync::Barrier::new(8);
    std::thread::scope(|s| {
        let handles = (0..8)
            .map(|_| {
                s.spawn(|| {
                    start.wait();
                    map.try_instance_id().unwrap()
                })
            })
            .collect::<Vec<_>>();
        for handle in handles {
            assert_eq!(handle.join().unwrap(), map.instance_id());
        }
    });
}

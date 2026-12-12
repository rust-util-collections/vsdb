use super::*;

// =====================================================================
// Basic operations
// =====================================================================

#[test]
fn tip_cache_bounds_admission_and_keeps_collisions_epoch_scoped() {
    let mut cache = TipCache::default();
    let capacity = TipCache::SLOTS as u64;
    let zero = CommitId::from_raw(0);
    let original = Commit {
        id: CommitId::from_raw(1),
        root: EMPTY_ROOT,
        parents: Default::default(),
        timestamp_us: 0,
        ref_count: 1,
    };
    let mut collision = original.clone();
    collision.id = CommitId::from_raw(original.id.raw() + capacity);
    let mut admit = false;
    assert!(cache.probe(zero, 2, &mut admit).is_none());
    assert!(cache.slots.is_empty());

    // A scan larger than the table never admits a one-off lookup.
    for _ in 0..3 {
        for id in capacity + 1..=capacity * 3 {
            assert!(cache.probe(CommitId::from_raw(id), 2, &mut admit).is_none());
            assert!(!admit);
        }
    }
    assert_eq!(cache.slots.len(), TipCache::SLOTS);
    assert!(cache.slots.iter().all(|slot| slot.saved.is_none()));
    assert!(cache.probe(original.id, 2, &mut admit).is_none());
    assert!(!admit);
    assert!(cache.probe(original.id, 2, &mut admit).is_none());
    assert!(admit);
    cache.remember(2, &original);
    assert!(cache.probe(collision.id, 2, &mut admit).is_none());
    assert!(!admit);
    assert_eq!(
        cache.probe(original.id, 2, &mut admit).unwrap().id(),
        original.id()
    );

    assert!(cache.probe(collision.id, 2, &mut admit).is_none());
    assert!(!admit);
    assert!(cache.probe(collision.id, 2, &mut admit).is_none());
    assert!(admit);
    cache.remember(2, &collision);
    // A delayed fill for the evicted ID cannot overwrite the new occupant.
    cache.remember(2, &original);
    assert!(cache.probe(collision.id, 3, &mut admit).is_some());
    assert!(cache.probe(original.id, 2, &mut admit).is_none());
    // A new publication can change the reference count on the same commit.
    assert!(cache.probe(collision.id, 4, &mut admit).is_none());
}

#[test]
fn empty_tree() {
    let tree = PersistentBTree::new();
    assert!(tree.get(EMPTY_ROOT, b"x").is_none());
    assert!(!tree.contains_key(EMPTY_ROOT, b"x"));
    assert_eq!(tree.iter(EMPTY_ROOT).count(), 0);
}

#[test]
fn insert_and_get() {
    let mut tree = PersistentBTree::new();
    let r = tree.insert(EMPTY_ROOT, b"key1", b"val1");
    assert_eq!(tree.get(r, b"key1").unwrap(), b"val1");
    assert!(tree.get(r, b"key2").is_none());
}

#[test]
fn insert_overwrite() {
    let mut tree = PersistentBTree::new();
    let r1 = tree.insert(EMPTY_ROOT, b"k", b"v1");
    let r2 = tree.insert(r1, b"k", b"v2");
    assert_eq!(tree.get(r1, b"k").unwrap(), b"v1");
    assert_eq!(tree.get(r2, b"k").unwrap(), b"v2");
}

#[test]
fn insert_multiple_keys() {
    let mut tree = PersistentBTree::new();
    let mut r = EMPTY_ROOT;
    r = tree.insert(r, b"charlie", b"3");
    r = tree.insert(r, b"alice", b"1");
    r = tree.insert(r, b"bob", b"2");

    assert_eq!(tree.get(r, b"alice").unwrap(), b"1");
    assert_eq!(tree.get(r, b"bob").unwrap(), b"2");
    assert_eq!(tree.get(r, b"charlie").unwrap(), b"3");
    assert_eq!(tree.iter(r).count(), 3);
}

#[test]
fn insert_overwrite_preserves_other_keys() {
    let mut tree = PersistentBTree::new();
    let mut r = EMPTY_ROOT;
    r = tree.insert(r, b"a", b"1");
    r = tree.insert(r, b"b", b"2");
    r = tree.insert(r, b"c", b"3");

    // Overwrite middle key.
    let r2 = tree.insert(r, b"b", b"99");
    assert_eq!(tree.get(r2, b"a").unwrap(), b"1");
    assert_eq!(tree.get(r2, b"b").unwrap(), b"99");
    assert_eq!(tree.get(r2, b"c").unwrap(), b"3");
    assert_eq!(tree.iter(r2).count(), 3);

    // Original untouched.
    assert_eq!(tree.get(r, b"b").unwrap(), b"2");
}

#[test]
fn insert_same_key_many_times() {
    let mut tree = PersistentBTree::new();
    let mut r = EMPTY_ROOT;
    let mut versions = Vec::new();
    for i in 0u32..100 {
        r = tree.insert(r, b"key", &i.to_be_bytes());
        versions.push(r);
    }
    // Each version has exactly one key with the correct value.
    for (i, &v) in versions.iter().enumerate() {
        assert_eq!(tree.get(v, b"key").unwrap(), (i as u32).to_be_bytes());
        assert_eq!(tree.iter(v).count(), 1);
    }
}

#[test]
fn remove_basic() {
    let mut tree = PersistentBTree::new();
    let r = tree.insert(EMPTY_ROOT, b"a", b"1");
    let r = tree.insert(r, b"b", b"2");

    let r2 = tree.remove(r, b"a");
    assert!(tree.get(r2, b"a").is_none());
    assert_eq!(tree.get(r2, b"b").unwrap(), b"2");
    // Old version untouched.
    assert_eq!(tree.get(r, b"a").unwrap(), b"1");
}

#[test]
fn remove_nonexistent_key() {
    let mut tree = PersistentBTree::new();
    let r = tree.insert(EMPTY_ROOT, b"a", b"1");
    let r2 = tree.remove(r, b"zzz");
    assert_eq!(r, r2); // no change
}

#[test]
fn remove_from_empty_tree() {
    let mut tree = PersistentBTree::new();
    let r = tree.remove(EMPTY_ROOT, b"anything");
    assert_eq!(r, EMPTY_ROOT);
}

#[test]
fn remove_until_empty() {
    let mut tree = PersistentBTree::new();
    let r = tree.insert(EMPTY_ROOT, b"a", b"1");
    let r = tree.remove(r, b"a");
    assert_eq!(r, EMPTY_ROOT);
}

#[test]
fn remove_multiple_until_empty() {
    let mut tree = PersistentBTree::new();
    let mut r = EMPTY_ROOT;
    r = tree.insert(r, b"a", b"1");
    r = tree.insert(r, b"b", b"2");
    r = tree.insert(r, b"c", b"3");

    r = tree.remove(r, b"b");
    assert_eq!(tree.iter(r).count(), 2);
    r = tree.remove(r, b"a");
    assert_eq!(tree.iter(r).count(), 1);
    r = tree.remove(r, b"c");
    assert_eq!(r, EMPTY_ROOT);
}

#[test]
fn remove_first_key() {
    let mut tree = PersistentBTree::new();
    let mut r = EMPTY_ROOT;
    for i in 0u32..100 {
        r = tree.insert(r, &i.to_be_bytes(), &i.to_be_bytes());
    }
    // Remove the smallest key.
    r = tree.remove(r, &0u32.to_be_bytes());
    assert!(!tree.contains_key(r, &0u32.to_be_bytes()));
    assert!(tree.contains_key(r, &1u32.to_be_bytes()));
    assert_eq!(tree.iter(r).count(), 99);
}

#[test]
fn remove_last_key() {
    let mut tree = PersistentBTree::new();
    let mut r = EMPTY_ROOT;
    for i in 0u32..100 {
        r = tree.insert(r, &i.to_be_bytes(), &i.to_be_bytes());
    }
    // Remove the largest key.
    r = tree.remove(r, &99u32.to_be_bytes());
    assert!(!tree.contains_key(r, &99u32.to_be_bytes()));
    assert!(tree.contains_key(r, &98u32.to_be_bytes()));
    assert_eq!(tree.iter(r).count(), 99);
}

#[test]
fn remove_in_reverse_order() {
    let mut tree = PersistentBTree::new();
    let n = 500u32;
    let mut r = EMPTY_ROOT;
    for i in 0..n {
        r = tree.insert(r, &i.to_be_bytes(), &i.to_be_bytes());
    }
    // Remove from largest to smallest — exercises different rebalancing paths.
    for i in (0..n).rev() {
        r = tree.remove(r, &i.to_be_bytes());
    }
    assert_eq!(r, EMPTY_ROOT);
}

#[test]
fn remove_in_random_order() {
    let mut tree = PersistentBTree::new();
    let n = 300u32;
    let mut r = EMPTY_ROOT;
    for i in 0..n {
        r = tree.insert(r, &i.to_be_bytes(), &i.to_be_bytes());
    }

    // Pseudo-random removal order using a simple LCG.
    let mut order: Vec<u32> = (0..n).collect();
    let mut seed: u64 = 42;
    for i in (1..order.len()).rev() {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        let j = (seed >> 33) as usize % (i + 1);
        order.swap(i, j);
    }

    for key in &order {
        r = tree.remove(r, &key.to_be_bytes());
    }
    assert_eq!(r, EMPTY_ROOT);
}

#[test]
fn interleaved_insert_remove() {
    let mut tree = PersistentBTree::new();
    let mut r = EMPTY_ROOT;

    // Insert 0..100
    for i in 0u32..100 {
        r = tree.insert(r, &i.to_be_bytes(), &i.to_be_bytes());
    }
    // Remove 0..50, insert 100..150
    for i in 0u32..50 {
        r = tree.remove(r, &i.to_be_bytes());
        r = tree.insert(r, &(i + 100).to_be_bytes(), &(i + 100).to_be_bytes());
    }

    assert_eq!(tree.iter(r).count(), 100);
    for i in 0u32..50 {
        assert!(!tree.contains_key(r, &i.to_be_bytes()));
    }
    for i in 50u32..150 {
        assert!(tree.contains_key(r, &i.to_be_bytes()));
    }
}

// =====================================================================
// Structural sharing (version isolation)
// =====================================================================

#[test]
fn fork_versions() {
    let mut tree = PersistentBTree::new();
    let base = tree.insert(EMPTY_ROOT, b"x", b"0");

    let v1 = tree.insert(base, b"x", b"1");
    let v2 = tree.insert(base, b"x", b"2");

    assert_eq!(tree.get(base, b"x").unwrap(), b"0");
    assert_eq!(tree.get(v1, b"x").unwrap(), b"1");
    assert_eq!(tree.get(v2, b"x").unwrap(), b"2");
}

#[test]
fn fork_many_versions() {
    let mut tree = PersistentBTree::new();
    let mut base = EMPTY_ROOT;
    for i in 0u32..50 {
        base = tree.insert(base, &i.to_be_bytes(), &i.to_be_bytes());
    }

    // Fork 10 versions from the same base.
    let mut forks = Vec::new();
    for f in 0u32..10 {
        let v = tree.insert(base, &0u32.to_be_bytes(), &(f * 1000).to_be_bytes());
        forks.push(v);
    }

    // Base is untouched.
    assert_eq!(
        tree.get(base, &0u32.to_be_bytes()).unwrap(),
        0u32.to_be_bytes()
    );
    // Each fork has its own value for key 0.
    for (f, &v) in forks.iter().enumerate() {
        assert_eq!(
            tree.get(v, &0u32.to_be_bytes()).unwrap(),
            ((f as u32) * 1000).to_be_bytes()
        );
        // Other keys untouched.
        assert_eq!(
            tree.get(v, &49u32.to_be_bytes()).unwrap(),
            49u32.to_be_bytes()
        );
    }
}

#[test]
fn deep_version_chain() {
    let mut tree = PersistentBTree::new();
    let mut versions = vec![EMPTY_ROOT];

    // Build a chain of 100 versions, each adding one key.
    for i in 0u32..100 {
        let prev = *versions.last().unwrap();
        let next = tree.insert(prev, &i.to_be_bytes(), &i.to_be_bytes());
        versions.push(next);
    }

    // Version k should have exactly k keys (0..k-1).
    for (k, ver) in versions.iter().enumerate() {
        assert_eq!(tree.iter(*ver).count(), k);
    }
}

// =====================================================================
// Large keys and values
// =====================================================================

#[test]
fn large_keys_and_values() {
    let mut tree = PersistentBTree::new();
    let mut r = EMPTY_ROOT;

    // Insert entries with large keys (256 bytes) and large values (1KB).
    for i in 0u32..50 {
        let mut key = vec![0u8; 256];
        key[..4].copy_from_slice(&i.to_be_bytes());
        let value = vec![i as u8; 1024];
        r = tree.insert(r, &key, &value);
    }

    assert_eq!(tree.iter(r).count(), 50);

    for i in 0u32..50 {
        let mut key = vec![0u8; 256];
        key[..4].copy_from_slice(&i.to_be_bytes());
        let val = tree.get(r, &key).unwrap();
        assert_eq!(val.len(), 1024);
        assert!(val.iter().all(|&b| b == i as u8));
    }
}

#[test]
fn empty_key_and_value() {
    let mut tree = PersistentBTree::new();
    let r = tree.insert(EMPTY_ROOT, b"", b"");
    assert_eq!(tree.get(r, b"").unwrap(), b"");
    assert_eq!(tree.iter(r).count(), 1);
}

#[test]
fn single_byte_keys_full_range() {
    let mut tree = PersistentBTree::new();
    let mut r = EMPTY_ROOT;
    // Insert all 256 possible single-byte keys.
    for b in 0u8..=255 {
        r = tree.insert(r, &[b], &[b]);
    }
    assert_eq!(tree.iter(r).count(), 256);
    // Should be sorted by byte value.
    let items: Vec<_> = tree.iter(r).collect();
    for (i, item) in items.iter().enumerate().take(256) {
        assert_eq!(item.0, vec![i as u8]);
    }
}

// =====================================================================
// Iteration
// =====================================================================

#[test]
fn iter_order() {
    let mut tree = PersistentBTree::new();
    let mut r = EMPTY_ROOT;
    // Insert in reverse order to exercise sorting.
    for i in (0u32..100).rev() {
        r = tree.insert(r, &i.to_be_bytes(), &(i * 10).to_be_bytes());
    }
    let items: Vec<_> = tree.iter(r).collect();
    assert_eq!(items.len(), 100);
    for (idx, (k, v)) in items.iter().enumerate() {
        let expected_key = (idx as u32).to_be_bytes();
        let expected_val = (idx as u32 * 10).to_be_bytes();
        assert_eq!(k.as_slice(), &expected_key);
        assert_eq!(v.as_slice(), &expected_val);
    }
}

#[test]
fn iter_single_element() {
    let mut tree = PersistentBTree::new();
    let r = tree.insert(EMPTY_ROOT, b"only", b"one");
    let items: Vec<_> = tree.iter(r).collect();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0], (b"only".to_vec(), b"one".to_vec()));
}

#[test]
fn iter_after_removes() {
    let mut tree = PersistentBTree::new();
    let mut r = EMPTY_ROOT;
    for i in 0u32..10 {
        r = tree.insert(r, &i.to_be_bytes(), &i.to_be_bytes());
    }
    // Remove even keys.
    for i in (0u32..10).filter(|i| i % 2 == 0) {
        r = tree.remove(r, &i.to_be_bytes());
    }
    let items: Vec<_> = tree.iter(r).collect();
    assert_eq!(items.len(), 5);
    for (idx, (k, _)) in items.iter().enumerate() {
        let expected = (idx as u32 * 2 + 1).to_be_bytes();
        assert_eq!(k.as_slice(), &expected);
    }
}

// =====================================================================
// Range iteration — edge cases
// =====================================================================

#[test]
fn range_iteration() {
    let mut tree = PersistentBTree::new();
    let mut r = EMPTY_ROOT;
    for i in 0u32..50 {
        r = tree.insert(r, &i.to_be_bytes(), &i.to_be_bytes());
    }

    let lo = 10u32.to_be_bytes();
    let hi = 20u32.to_be_bytes();
    let items: Vec<_> = tree
        .range(r, Bound::Included(&lo), Bound::Excluded(&hi))
        .collect();
    assert_eq!(items.len(), 10);
    assert_eq!(items[0].0, 10u32.to_be_bytes());
    assert_eq!(items[9].0, 19u32.to_be_bytes());
}

#[test]
fn bounded_iteration_moves_large_values_without_changing_the_tree() {
    let mut tree = PersistentBTree::new();
    let entries: Vec<_> = (0u32..96)
        .map(|i| {
            let value = if i % 7 == 0 {
                Vec::new()
            } else {
                vec![i as u8; 4096]
            };
            (i.to_be_bytes().to_vec(), value)
        })
        .collect();
    let root = tree.bulk_load(entries.clone());
    let lo_key = 31u32.to_be_bytes();
    let hi_key = 65u32.to_be_bytes();
    for lo in [Bound::Included(&lo_key[..]), Bound::Excluded(&lo_key[..])] {
        for hi in [Bound::Included(&hi_key[..]), Bound::Excluded(&hi_key[..])] {
            let start = if matches!(lo, Bound::Included(_)) {
                31
            } else {
                32
            };
            let end = if matches!(hi, Bound::Included(_)) {
                66
            } else {
                65
            };
            let mut iter = tree.range(root, lo, hi);
            for expected in &entries[start..end] {
                assert_eq!(iter.next().as_ref(), Some(expected));
            }
            assert!(iter.next().is_none());
            assert!(iter.next().is_none());
        }
    }
    // Independent iterators retain their own buffers, and consuming a
    // bounded iterator must not change a later scan or point lookup.
    assert_eq!(tree.iter(root).collect::<Vec<_>>(), entries);
    assert_eq!(tree.get(root, &hi_key).unwrap(), entries[65].1);
}

#[test]
fn range_included_both() {
    let mut tree = PersistentBTree::new();
    let mut r = EMPTY_ROOT;
    for i in 0u32..50 {
        r = tree.insert(r, &i.to_be_bytes(), &i.to_be_bytes());
    }
    let lo = 10u32.to_be_bytes();
    let hi = 20u32.to_be_bytes();
    let items: Vec<_> = tree
        .range(r, Bound::Included(&lo), Bound::Included(&hi))
        .collect();
    assert_eq!(items.len(), 11); // 10..=20
}

#[test]
fn range_excluded_both() {
    let mut tree = PersistentBTree::new();
    let mut r = EMPTY_ROOT;
    for i in 0u32..50 {
        r = tree.insert(r, &i.to_be_bytes(), &i.to_be_bytes());
    }
    let lo = 10u32.to_be_bytes();
    let hi = 20u32.to_be_bytes();
    let items: Vec<_> = tree
        .range(r, Bound::Excluded(&lo), Bound::Excluded(&hi))
        .collect();
    assert_eq!(items.len(), 9); // 11..20
}

#[test]
fn range_unbounded_lo() {
    let mut tree = PersistentBTree::new();
    let mut r = EMPTY_ROOT;
    for i in 0u32..50 {
        r = tree.insert(r, &i.to_be_bytes(), &i.to_be_bytes());
    }
    let hi = 5u32.to_be_bytes();
    let items: Vec<_> = tree
        .range(r, Bound::Unbounded, Bound::Excluded(&hi))
        .collect();
    assert_eq!(items.len(), 5); // 0..5
}

#[test]
fn range_unbounded_hi() {
    let mut tree = PersistentBTree::new();
    let mut r = EMPTY_ROOT;
    for i in 0u32..50 {
        r = tree.insert(r, &i.to_be_bytes(), &i.to_be_bytes());
    }
    let lo = 45u32.to_be_bytes();
    let items: Vec<_> = tree
        .range(r, Bound::Included(&lo), Bound::Unbounded)
        .collect();
    assert_eq!(items.len(), 5); // 45..50
}

#[test]
fn range_empty_result() {
    let mut tree = PersistentBTree::new();
    let mut r = EMPTY_ROOT;
    for i in 0u32..10 {
        r = tree.insert(r, &i.to_be_bytes(), &i.to_be_bytes());
    }
    // Range beyond all keys.
    let lo = 100u32.to_be_bytes();
    let hi = 200u32.to_be_bytes();
    let items: Vec<_> = tree
        .range(r, Bound::Included(&lo), Bound::Included(&hi))
        .collect();
    assert_eq!(items.len(), 0);
}

#[test]
fn range_single_key_match() {
    let mut tree = PersistentBTree::new();
    let mut r = EMPTY_ROOT;
    for i in 0u32..50 {
        r = tree.insert(r, &i.to_be_bytes(), &i.to_be_bytes());
    }
    let k = 25u32.to_be_bytes();
    let items: Vec<_> = tree
        .range(r, Bound::Included(&k), Bound::Included(&k))
        .collect();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].0, k.to_vec());
}

#[test]
fn range_on_empty_tree() {
    let tree = PersistentBTree::new();
    let items: Vec<_> = tree
        .range(EMPTY_ROOT, Bound::Unbounded, Bound::Unbounded)
        .collect();
    assert_eq!(items.len(), 0);
}

#[test]
fn range_full_unbounded() {
    let mut tree = PersistentBTree::new();
    let mut r = EMPTY_ROOT;
    for i in 0u32..100 {
        r = tree.insert(r, &i.to_be_bytes(), &i.to_be_bytes());
    }
    let items: Vec<_> = tree.range(r, Bound::Unbounded, Bound::Unbounded).collect();
    assert_eq!(items.len(), 100);
}

// =====================================================================
// Split triggers — exact boundary testing
// =====================================================================

#[test]
fn insert_triggers_leaf_split() {
    let mut tree = PersistentBTree::new();
    let mut r = EMPTY_ROOT;
    // Insert exactly MAX_KEYS + 1 to trigger a split.
    for i in 0u32..=(MAX_KEYS as u32) {
        r = tree.insert(r, &i.to_be_bytes(), &i.to_be_bytes());
    }
    // All keys must still be present and correctly ordered.
    let items: Vec<_> = tree.iter(r).collect();
    assert_eq!(items.len(), MAX_KEYS + 1);
    for (idx, (k, _)) in items.iter().enumerate() {
        assert_eq!(k.as_slice(), &(idx as u32).to_be_bytes());
    }
}

#[test]
fn insert_triggers_multi_level_splits() {
    let mut tree = PersistentBTree::new();
    let mut r = EMPTY_ROOT;
    // Enough entries to force at least 3 levels.
    let n = (MAX_KEYS * MAX_KEYS + 1) as u32;
    for i in 0..n {
        r = tree.insert(r, &i.to_be_bytes(), &i.to_be_bytes());
    }
    assert_eq!(tree.iter(r).count(), n as usize);
    // Spot-check first, middle, last.
    assert_eq!(
        tree.get(r, &0u32.to_be_bytes()).unwrap(),
        0u32.to_be_bytes()
    );
    assert_eq!(
        tree.get(r, &(n / 2).to_be_bytes()).unwrap(),
        (n / 2).to_be_bytes()
    );
    assert_eq!(
        tree.get(r, &(n - 1).to_be_bytes()).unwrap(),
        (n - 1).to_be_bytes()
    );
}

// =====================================================================
// Splits & rebalancing (force many entries through the tree)
// =====================================================================

#[test]
fn many_inserts_and_removes() {
    let mut tree = PersistentBTree::new();
    let n = 2000u32;
    let mut root = EMPTY_ROOT;

    // Insert 0..n
    for i in 0..n {
        root = tree.insert(root, &i.to_be_bytes(), &i.to_be_bytes());
    }

    // Verify all present.
    for i in 0..n {
        assert!(
            tree.contains_key(root, &i.to_be_bytes()),
            "missing key {i} after insert"
        );
    }
    assert_eq!(tree.iter(root).count(), n as usize);

    // Remove even keys.
    for i in (0..n).filter(|i| i % 2 == 0) {
        root = tree.remove(root, &i.to_be_bytes());
    }

    // Verify.
    for i in 0..n {
        let present = tree.contains_key(root, &i.to_be_bytes());
        if i % 2 == 0 {
            assert!(!present, "key {i} should have been removed");
        } else {
            assert!(present, "key {i} should still be present");
        }
    }
    assert_eq!(tree.iter(root).count(), (n / 2) as usize);

    // Remove odd keys.
    for i in (0..n).filter(|i| i % 2 != 0) {
        root = tree.remove(root, &i.to_be_bytes());
    }
    assert_eq!(root, EMPTY_ROOT);
}

// =====================================================================
// Bulk load
// =====================================================================

#[test]
fn bulk_load_and_query() {
    let mut tree = PersistentBTree::new();
    let entries: Vec<_> = (0u32..1000)
        .map(|i| (i.to_be_bytes().to_vec(), (i * 3).to_be_bytes().to_vec()))
        .collect();
    let root = tree.bulk_load(entries.clone());

    for (k, v) in &entries {
        assert_eq!(tree.get(root, k).unwrap(), *v);
    }
    assert_eq!(tree.iter(root).count(), 1000);
}

/// Every non-root node produced by bulk_load must meet minimum occupancy
/// (INV-BT3): leaves >= MIN_KEYS keys, internals >= MIN_KEYS + 1 children.
/// Sweeps sizes around every chunk boundary of the first three tree levels,
/// which previously produced undersized trailing nodes.
#[test]
fn bulk_load_meets_minimum_occupancy() {
    fn assert_occupancy(tree: &PersistentBTree, id: NodeId, is_root: bool, n: usize) {
        match tree.node(id) {
            Node::Leaf { keys, .. } => {
                assert!(
                    is_root || keys.len() >= MIN_KEYS,
                    "undersized leaf ({} keys) for n={n}",
                    keys.len()
                );
                assert!(keys.len() <= MAX_KEYS);
            }
            Node::Internal { keys, children } => {
                assert!(
                    is_root || children.len() > MIN_KEYS,
                    "undersized internal ({} children) for n={n}",
                    children.len()
                );
                assert!(children.len() <= MAX_KEYS + 1);
                assert_eq!(keys.len() + 1, children.len());
                for &c in &children {
                    assert_occupancy(tree, c, false, n);
                }
            }
        }
    }

    let boundaries = [
        MAX_KEYS,
        MAX_KEYS * (MAX_KEYS + 1),
        MAX_KEYS * (MAX_KEYS + 1) * (MAX_KEYS + 1),
    ];
    let mut sizes = vec![1, 2];
    for b in boundaries {
        for d in [-2i64, -1, 0, 1, 2] {
            let s = b as i64 + d;
            if s > 0 {
                sizes.push(s as usize);
            }
        }
    }

    for n in sizes {
        let mut tree = PersistentBTree::new();
        let entries: Vec<_> = (0u64..n as u64)
            .map(|i| (i.to_be_bytes().to_vec(), i.to_le_bytes().to_vec()))
            .collect();
        let root = tree.bulk_load(entries.clone());
        assert_occupancy(&tree, root, true, n);
        assert_eq!(tree.iter(root).count(), n, "iteration count for n={n}");
        // Spot-check lookups at the extremes and the middle.
        for i in [0, n as u64 / 2, n as u64 - 1] {
            assert_eq!(
                tree.get(root, &i.to_be_bytes()).unwrap(),
                i.to_le_bytes().to_vec(),
                "lookup {i} for n={n}"
            );
        }
    }
}

#[test]
fn bulk_load_empty() {
    let mut tree = PersistentBTree::new();
    let root = tree.bulk_load(Vec::<(Vec<u8>, Vec<u8>)>::new());
    assert_eq!(root, EMPTY_ROOT);
}

#[test]
fn bulk_load_single_entry() {
    let mut tree = PersistentBTree::new();
    let root = tree.bulk_load(vec![(b"only".to_vec(), b"one".to_vec())]);
    assert_eq!(tree.get(root, b"only").unwrap(), b"one");
    assert_eq!(tree.iter(root).count(), 1);
}

#[test]
fn bulk_load_coalesces_duplicate_keys() {
    let mut tree = PersistentBTree::new();
    let root = tree.bulk_load(vec![
        (b"a".to_vec(), b"old".to_vec()),
        (b"a".to_vec(), b"new".to_vec()),
        (b"b".to_vec(), b"bee".to_vec()),
    ]);

    assert_eq!(tree.get(root, b"a").unwrap(), b"new");
    assert_eq!(tree.iter(root).collect::<Vec<_>>().len(), 2);

    let root = tree.remove(root, b"a");
    assert!(tree.get(root, b"a").is_none());
    assert_eq!(tree.iter(root).collect::<Vec<_>>().len(), 1);
}

#[test]
fn bulk_load_keeps_last_duplicate_at_leaf_flush_boundaries() {
    let mut tree = PersistentBTree::new();
    let rows = (0..160u16).flat_map(|key| {
        [0, 1, 2].map(move |value| (key.to_be_bytes().to_vec(), vec![value]))
    });
    let root = tree.bulk_load(rows);
    let expected = (0..160u16).map(|key| (key.to_be_bytes().to_vec(), vec![2]));
    assert!(tree.iter(root).eq(expected));
}

#[test]
#[should_panic(expected = "PersistentBTree::bulk_load entries must be sorted by key")]
fn bulk_load_rejects_unsorted_keys() {
    let mut tree = PersistentBTree::new();
    let _ = tree.bulk_load(vec![
        (b"b".to_vec(), b"bee".to_vec()),
        (b"a".to_vec(), b"aye".to_vec()),
    ]);
}

#[test]
fn bulk_load_then_modify() {
    let mut tree = PersistentBTree::new();
    let entries: Vec<_> = (0u32..500)
        .map(|i| (i.to_be_bytes().to_vec(), i.to_be_bytes().to_vec()))
        .collect();
    let r1 = tree.bulk_load(entries);

    // Insert new keys into the bulk-loaded tree.
    let mut r2 = r1;
    for i in 500u32..600 {
        r2 = tree.insert(r2, &i.to_be_bytes(), &i.to_be_bytes());
    }
    assert_eq!(tree.iter(r2).count(), 600);
    assert_eq!(tree.iter(r1).count(), 500); // Original untouched.

    // Remove keys from the bulk-loaded tree.
    let mut r3 = r1;
    for i in 0u32..100 {
        r3 = tree.remove(r3, &i.to_be_bytes());
    }
    assert_eq!(tree.iter(r3).count(), 400);
    assert_eq!(tree.iter(r1).count(), 500); // Original untouched.
}

#[test]
fn bulk_load_matches_sequential_insert() {
    let mut tree = PersistentBTree::new();
    let entries: Vec<_> = (0u32..200)
        .map(|i| (i.to_be_bytes().to_vec(), (i * 7).to_be_bytes().to_vec()))
        .collect();

    // Bulk load.
    let bulk_root = tree.bulk_load(entries.clone());

    // Sequential insert.
    let mut seq_root = EMPTY_ROOT;
    for (k, v) in &entries {
        seq_root = tree.insert(seq_root, k, v);
    }

    // Both should yield identical iteration results.
    let bulk_items: Vec<_> = tree.iter(bulk_root).collect();
    let seq_items: Vec<_> = tree.iter(seq_root).collect();
    assert_eq!(bulk_items, seq_items);
}

#[test]
fn bulk_load_exactly_max_keys() {
    let mut tree = PersistentBTree::new();
    let entries: Vec<_> = (0..MAX_KEYS)
        .map(|i| ((i as u32).to_be_bytes().to_vec(), vec![i as u8]))
        .collect();
    let root = tree.bulk_load(entries);
    assert_eq!(tree.iter(root).count(), MAX_KEYS);
}

#[test]
fn bulk_load_lone_trailing_child_then_remove() {
    // Regression: a leaf count ≡ 1 (mod MAX_KEYS+1) once promoted a lone
    // trailing child verbatim, yielding a mixed-height tree whose remove()
    // panicked in borrow/merge. 1057 entries → 34 leaves triggers it.
    let mut tree = PersistentBTree::new();
    let n = 1057u32;
    let entries: Vec<_> = (0..n)
        .map(|i| (i.to_be_bytes().to_vec(), (i * 3).to_be_bytes().to_vec()))
        .collect();
    let mut root = tree.bulk_load(entries);
    assert_eq!(tree.iter(root).count(), n as usize);

    // Remove boundary keys (last, first, middle) — must not panic and must
    // keep the remaining data intact.
    let victims: Vec<u32> = vec![n - 1, 0, n / 2, n - 2, 1];
    for &k in &victims {
        root = tree.remove(root, &k.to_be_bytes());
        assert!(tree.get(root, &k.to_be_bytes()).is_none());
    }
    assert_eq!(tree.iter(root).count(), n as usize - victims.len());
    for i in 0..n {
        if victims.contains(&i) {
            assert!(tree.get(root, &i.to_be_bytes()).is_none());
        } else {
            assert_eq!(
                tree.get(root, &i.to_be_bytes()).unwrap(),
                (i * 3).to_be_bytes()
            );
        }
    }
}

// =====================================================================
// GC
// =====================================================================

#[test]
fn gc_removes_unreachable() {
    let mut tree = PersistentBTree::new();
    let r1 = tree.insert(EMPTY_ROOT, b"a", b"1");
    let _r2 = tree.insert(r1, b"b", b"2");
    let r3 = tree.insert(r1, b"c", b"3");

    // Keep only r3 alive.
    tree.gc(&[r3]);

    // r3's data must still be accessible.
    assert_eq!(tree.get(r3, b"a").unwrap(), b"1");
    assert_eq!(tree.get(r3, b"c").unwrap(), b"3");
}

#[test]
fn gc_multiple_live_roots() {
    let mut tree = PersistentBTree::new();
    let base = tree.insert(EMPTY_ROOT, b"shared", b"data");
    let v1 = tree.insert(base, b"v1", b"yes");
    let v2 = tree.insert(base, b"v2", b"yes");
    let _dead = tree.insert(base, b"dead", b"gone");

    // Keep v1 and v2 alive, discard _dead.
    tree.gc(&[v1, v2]);

    assert_eq!(tree.get(v1, b"shared").unwrap(), b"data");
    assert_eq!(tree.get(v1, b"v1").unwrap(), b"yes");
    assert_eq!(tree.get(v2, b"shared").unwrap(), b"data");
    assert_eq!(tree.get(v2, b"v2").unwrap(), b"yes");
}

#[test]
fn gc_with_empty_root_in_live_set() {
    let mut tree = PersistentBTree::new();
    let r = tree.insert(EMPTY_ROOT, b"a", b"1");
    // EMPTY_ROOT in the live set should be harmless.
    tree.gc(&[EMPTY_ROOT, r]);
    assert_eq!(tree.get(r, b"a").unwrap(), b"1");
}

#[test]
fn gc_large_tree_with_diverged_versions() {
    let mut tree = PersistentBTree::new();

    // Build a base tree with many entries (forces multi-level structure).
    let mut base = EMPTY_ROOT;
    for i in 0u32..500 {
        base = tree.insert(base, &i.to_be_bytes(), &i.to_be_bytes());
    }

    // Fork two versions.
    let v1 = tree.insert(base, &0u32.to_be_bytes(), b"version1");
    let v2 = tree.insert(base, &0u32.to_be_bytes(), b"version2");

    // GC keeping only v1 — shared subtrees for keys 1..500 must survive.
    tree.gc(&[v1]);
    assert_eq!(tree.get(v1, &0u32.to_be_bytes()).unwrap(), b"version1");
    assert_eq!(
        tree.get(v1, &499u32.to_be_bytes()).unwrap(),
        499u32.to_be_bytes()
    );

    // v2 was NOT in the live set, so its unique nodes may have been collected.
    // We only verify v1 is intact. Do not access v2.
    let _ = v2;
}

// =====================================================================
// Node encode/decode roundtrip
// =====================================================================

#[test]
fn node_leaf_encode_decode_roundtrip() {
    let node = Node::Leaf {
        keys: vec![b"hello".to_vec(), b"world".to_vec()],
        values: vec![
            LeafVal::Bytes(b"val1".to_vec()),
            LeafVal::Bytes(b"val2".to_vec()),
        ],
    };
    let encoded = node.encode();
    let decoded = Node::decode(&encoded);
    match decoded {
        Node::Leaf { keys, values } => {
            assert_eq!(keys, vec![b"hello".to_vec(), b"world".to_vec()]);
            assert_eq!(
                values,
                vec![
                    LeafVal::Bytes(b"val1".to_vec()),
                    LeafVal::Bytes(b"val2".to_vec()),
                ]
            );
        }
        _ => panic!("expected Leaf"),
    }
}

#[test]
fn node_internal_encode_decode_roundtrip() {
    let node = Node::Internal {
        keys: vec![b"mid".to_vec()],
        children: vec![1, 2],
    };
    let encoded = node.encode();
    let decoded = Node::decode(&encoded);
    match decoded {
        Node::Internal { keys, children } => {
            assert_eq!(keys, vec![b"mid".to_vec()]);
            assert_eq!(children, vec![1, 2]);
        }
        _ => panic!("expected Internal"),
    }
}

#[test]
fn node_empty_leaf_encode_decode() {
    let node = Node::Leaf {
        keys: vec![],
        values: vec![],
    };
    let encoded = node.encode();
    let decoded = Node::decode(&encoded);
    assert_eq!(decoded.key_count(), 0);
}

#[test]
fn node_large_encode_decode() {
    let keys: Vec<Vec<u8>> = (0u32..MAX_KEYS as u32)
        .map(|i| i.to_be_bytes().to_vec())
        .collect();
    let values: Vec<LeafVal> = (0..MAX_KEYS)
        .map(|i| LeafVal::Bytes(vec![i as u8; 100]))
        .collect();
    let node = Node::Leaf {
        keys: keys.clone(),
        values: values.clone(),
    };
    let encoded = node.encode();
    let decoded = Node::decode(&encoded);
    match decoded {
        Node::Leaf {
            keys: dk,
            values: dv,
        } => {
            assert_eq!(dk, keys);
            assert_eq!(dv, values);
        }
        _ => panic!("expected Leaf"),
    }
}

#[test]
fn node_children_decode_keeps_full_structural_validation() {
    use std::panic::catch_unwind;

    let fixtures = [
        Node::Leaf {
            keys: vec![Vec::new(), b"longer-key".to_vec()],
            values: vec![LeafVal::Bytes(Vec::new()), LeafVal::Bytes(vec![42; 127])],
        },
        Node::Internal {
            keys: vec![b"mid".to_vec(), b"right".to_vec()],
            children: vec![11, 22, 33],
        },
        Node::Leaf {
            keys: vec![],
            values: vec![],
        },
        Node::Internal {
            keys: vec![],
            children: vec![44],
        },
    ];
    for node in fixtures {
        let encoded = node.encode();
        let expected = match node {
            Node::Internal { children, .. } => children,
            Node::Leaf { .. } => Vec::new(),
        };
        assert_eq!(Node::decode_children(&encoded), expected);
        for end in 0..encoded.len() {
            let truncated = &encoded[..end];
            assert!(catch_unwind(|| Node::decode(truncated)).is_err());
            assert!(catch_unwind(|| Node::decode_children(truncated)).is_err());
        }
    }
    let bad_tag = [2, 0, 0, 0, 0];
    assert!(catch_unwind(|| Node::decode(&bad_tag)).is_err());
    assert!(catch_unwind(|| Node::decode_children(&bad_tag)).is_err());
}

// =====================================================================
// Default trait
// =====================================================================

#[test]
fn default_creates_empty_tree() {
    let tree = PersistentBTree::default();
    assert!(tree.get(EMPTY_ROOT, b"anything").is_none());
}

// =====================================================================
// Stress: sequential insert order then random-ish access
// =====================================================================

#[test]
fn stress_sequential_insert_random_access() {
    let mut tree = PersistentBTree::new();
    let n = 5000u32;
    let mut root = EMPTY_ROOT;
    for i in 0..n {
        root = tree.insert(root, &i.to_be_bytes(), &(i * 2).to_be_bytes());
    }

    // Access in a scattered pattern.
    for i in (0..n).step_by(7) {
        assert_eq!(
            tree.get(root, &i.to_be_bytes()).unwrap(),
            (i * 2).to_be_bytes()
        );
    }
    assert_eq!(tree.iter(root).count(), n as usize);
}

#[test]
fn stress_reverse_insert_order() {
    let mut tree = PersistentBTree::new();
    let n = 3000u32;
    let mut root = EMPTY_ROOT;
    for i in (0..n).rev() {
        root = tree.insert(root, &i.to_be_bytes(), &i.to_be_bytes());
    }
    // Should still iterate in ascending order.
    let items: Vec<_> = tree.iter(root).collect();
    assert_eq!(items.len(), n as usize);
    for (idx, (k, _)) in items.iter().enumerate() {
        assert_eq!(k.as_slice(), &(idx as u32).to_be_bytes());
    }
}

// =====================================================================
// Contains_key edge cases
// =====================================================================

#[test]
fn contains_key_empty_tree() {
    let tree = PersistentBTree::new();
    assert!(!tree.contains_key(EMPTY_ROOT, b"anything"));
}

#[test]
fn contains_key_after_insert_and_remove() {
    let mut tree = PersistentBTree::new();
    let r1 = tree.insert(EMPTY_ROOT, b"key", b"val");
    assert!(tree.contains_key(r1, b"key"));
    let r2 = tree.remove(r1, b"key");
    assert!(!tree.contains_key(r2, b"key"));
    // r1 still has the key.
    assert!(tree.contains_key(r1, b"key"));
}

#[test]
fn test_save_and_from_meta() {
    let mut tree = PersistentBTree::new();
    let r = tree.insert(EMPTY_ROOT, b"alice", b"100");
    let r = tree.insert(r, b"bob", b"200");

    let id = tree.save_meta().unwrap();
    assert_eq!(id, tree.instance_id());

    let restored = PersistentBTree::from_meta(id).unwrap();
    assert_eq!(restored.get(r, b"alice").unwrap(), b"100");
    assert_eq!(restored.get(r, b"bob").unwrap(), b"200");
}

/// A restored tree has no ref-count map yet. Merge must still drop
/// superseded intermediates before flush, the same as a live tree.
#[test]
fn restored_merge_drops_dead_intermediates() {
    fn build() -> (PersistentBTree, NodeId, NodeId, NodeId) {
        let mut tree = PersistentBTree::new();
        let mut base = EMPTY_ROOT;
        for i in 0u8..8 {
            base = tree.insert(base, &[i], &[1]);
        }
        let src = {
            let once = tree.insert(base, &[0], &[2]);
            tree.insert(once, &[1], &[2])
        };
        let tgt = tree.insert(base, &[2], &[3]);
        (tree, base, src, tgt)
    }

    let (mut hot, base, src, tgt) = build();
    let (origin, base2, src2, tgt2) = build();
    assert_eq!((base, src, tgt), (base2, src2, tgt2));
    let bytes = postcard::to_allocvec(&origin).unwrap();
    drop(origin);
    let mut cold: PersistentBTree = postcard::from_bytes(&bytes).unwrap();
    assert!(!cold.runtime.refs.lock().ready);

    let hot_before = hot.nodes.iter().count();
    let cold_before = cold.nodes.iter().count();
    assert_eq!(hot_before, cold_before);

    let hot_root = hot.merge(&[base], src, tgt);
    let cold_root = cold.merge(&[base2], src2, tgt2);
    assert_eq!(
        hot.iter(hot_root).collect::<Vec<_>>(),
        cold.iter(cold_root).collect::<Vec<_>>()
    );

    let hot_written = hot.nodes.iter().count() - hot_before;
    let cold_written = cold.nodes.iter().count() - cold_before;
    assert_eq!(
        cold_written, hot_written,
        "restored merge persisted {cold_written} nodes, live merge persisted {hot_written}"
    );
}

#[test]
fn cold_merge_reclaims_private_pages_across_chunk_flushes() {
    for count in [96u32, 2048] {
        let mut tree = PersistentBTree::new();
        let base =
            tree.bulk_load((0..count).map(|i| (i.to_be_bytes().to_vec(), vec![0])));
        let source =
            tree.bulk_load((0..count).filter(|i| *i < count / 2 || i % 3 == 0).map(
                |i| {
                    // Cross the byte threshold in one leaf, or the object threshold
                    // across many leaves. Later removals also rebalance siblings.
                    let len = if count == 96 && i < 32 {
                        512 << 10
                    } else {
                        1025
                    };
                    (i.to_be_bytes().to_vec(), vec![1; len])
                },
            ));
        let target = tree.insert(base, &count.to_be_bytes(), b"target");
        let other = tree.insert(target, b"other", b"outside merge");
        let id = tree.save_meta().unwrap();
        let bytes = postcard::to_allocvec(&tree).unwrap();
        drop(tree);
        let mut restored: PersistentBTree = if count == 96 {
            PersistentBTree::from_meta(id).unwrap()
        } else {
            postcard::from_bytes(&bytes).unwrap()
        };
        assert!(!restored.runtime.refs.lock().ready);
        let first_private = restored.next_id();
        let merged = restored.merge(&[base], source, target);
        let expected = restored.iter(source).chain(std::iter::once((
            count.to_be_bytes().to_vec(),
            b"target".to_vec(),
        )));
        assert!(restored.iter(merged).eq(expected));
        assert_eq!(restored.get(other, b"other").unwrap(), b"outside merge");
        let live = restored
            .required_node_refs(&[merged, base, source, target, other])
            .unwrap();
        for (key, _) in restored.nodes.iter() {
            if let Some(id) = object_id(&key)
                && id & !CLASS_MASK >= first_private
            {
                assert!(live.contains_key(&id), "unreachable merge object {id}");
            }
        }
    }
}

/// Postcard serde roundtrip for PersistentBTree (hand-written tuple serde).
#[test]
fn test_serde_roundtrip() {
    let mut tree = PersistentBTree::new();
    let mut root = EMPTY_ROOT;
    for i in 0u32..100 {
        root = tree.insert(root, &i.to_be_bytes(), &(i * 10).to_be_bytes());
    }

    let bytes = postcard::to_allocvec(&tree).unwrap();
    let restored: PersistentBTree = postcard::from_bytes(&bytes).unwrap();

    for i in 0u32..100 {
        assert_eq!(
            restored.get(root, &i.to_be_bytes()).unwrap(),
            &(i * 10).to_be_bytes()
        );
    }
}

/// Serialized size: nodes handle metadata + next_id (varint) should stay small.
#[test]
fn test_serde_size() {
    let tree = PersistentBTree::new();
    let bytes = postcard::to_allocvec(&tree).unwrap();
    assert_eq!(bytes.len(), 37);
    assert_eq!(&bytes[1..9], b"VSTYPE04");
}

/// from_meta nonexistent.
#[test]
fn test_from_meta_nonexistent() {
    assert!(PersistentBTree::from_meta(u64::MAX).is_err());
}

#[test]
fn malformed_tail_cannot_hide_a_stale_standalone_ceiling() {
    let ns = crate::Namespace::create().unwrap();
    let ns_id = ns.id();
    let mut tree = PersistentBTree::new_in(&ns);
    let root = tree.insert(EMPTY_ROOT, b"original", b"value");
    let id = tree.save_meta().unwrap();
    let mut batch = tree.nodes.batch();
    batch.insert(STANDALONE_ALLOCATOR, (root & !CLASS_MASK).to_le_bytes());
    // A truncated key sorts after the live leaf in the same class.
    batch.insert([0x10, 0x41], []);
    batch.commit_sync().unwrap();
    drop(tree);
    ns.close().unwrap();

    let result = PersistentBTree::from_meta(id);
    assert!(matches!(result, Err(VsdbError::Corrupt { .. })));
    let mut raw = crate::common::open_raw(id).unwrap();
    raw.insert(
        STANDALONE_ALLOCATOR,
        ((root & !CLASS_MASK) + 1).to_le_bytes(),
    );
    let restored = PersistentBTree::from_meta(id).unwrap();
    assert_eq!(restored.get(root, b"original").unwrap(), b"value");
    drop((restored, raw));
    crate::Namespace::close_by_id(ns_id).unwrap();
    crate::Namespace::destroy(ns_id).unwrap();
}

/// Restore from meta, insert more data, verify old roots still work.
#[test]
fn test_meta_restore_then_mutate() {
    let mut tree = PersistentBTree::new();
    let r1 = tree.insert(EMPTY_ROOT, b"k1", b"v1");

    let id = tree.save_meta().unwrap();
    let mut restored = PersistentBTree::from_meta(id).unwrap();

    let r2 = restored.insert(r1, b"k2", b"v2");

    // Old root still accessible via original handle
    assert_eq!(tree.get(r1, b"k1").unwrap(), b"v1");
    assert!(tree.get(r1, b"k2").is_none());

    // New root accessible via restored handle
    assert_eq!(restored.get(r2, b"k1").unwrap(), b"v1");
    assert_eq!(restored.get(r2, b"k2").unwrap(), b"v2");
}

#[test]
fn restored_aliases_share_runtime_state() {
    let mut tree = PersistentBTree::new();
    let base = tree.insert(EMPTY_ROOT, b"base", b"v0");
    let bytes = postcard::to_allocvec(&tree).unwrap();

    let mut a: PersistentBTree = postcard::from_bytes(&bytes).unwrap();
    let mut b: PersistentBTree = postcard::from_bytes(&bytes).unwrap();

    let a_root = a.insert(base, b"a", b"va");
    let b_root = b.insert(base, b"b", b"vb");

    assert_eq!(a.get(a_root, b"base"), Some(b"v0".to_vec()));
    assert_eq!(a.get(a_root, b"a"), Some(b"va".to_vec()));
    assert_eq!(a.get(a_root, b"b"), None);
    assert_eq!(b.get(b_root, b"base"), Some(b"v0".to_vec()));
    assert_eq!(b.get(b_root, b"a"), None);
    assert_eq!(b.get(b_root, b"b"), Some(b"vb".to_vec()));
}

#[test]
fn restored_delete_does_not_flush_discarded_pending_nodes() {
    let mut tree = PersistentBTree::new();
    let root = tree.insert(EMPTY_ROOT, b"k", b"v");
    let bytes = postcard::to_allocvec(&tree).unwrap();
    drop(tree);

    let mut restored: PersistentBTree = postcard::from_bytes(&bytes).unwrap();
    let stored_before = restored.nodes.iter().count();
    assert_eq!(restored.remove(root, b"k"), EMPTY_ROOT);
    assert_eq!(restored.nodes.iter().count(), stored_before);
}

#[test]
fn restored_blob_leaf_underflow_drops_discarded_pending_blobs() {
    fn build(ns: &crate::Namespace) -> (PersistentBTree, NodeId) {
        let mut tree = ns.scope(PersistentBTree::new);
        let mut root = EMPTY_ROOT;
        // 33 entries split into a 16-key left BLOB_LEAF and a 17-key right BLOB_LEAF.
        for i in 0u32..33 {
            let next = tree.insert(root, &i.to_be_bytes(), &vec![i as u8; 1500]);
            tree.acquire_node(next);
            if root != EMPTY_ROOT {
                tree.release_node(root);
            }
            root = next;
        }
        (tree, root)
    }

    let hot_ns = crate::Namespace::create().unwrap();
    let hot_ns_id = hot_ns.id();
    let cold_ns = crate::Namespace::create().unwrap();
    let cold_ns_id = cold_ns.id();

    let (mut hot, hot_root) = build(&hot_ns);
    hot.assert_refs_match_recount(&[hot_root]);
    let (origin, cold_root) = build(&cold_ns);
    let bytes = postcard::to_allocvec(&origin).unwrap();
    drop(origin);
    let mut cold: PersistentBTree = postcard::from_bytes(&bytes).unwrap();
    assert!(!cold.runtime.refs.lock().ready);

    // Removing key 0 underflows the 16-key left BLOB_LEAF -> 15 keys, triggering
    // borrow_right from the 17-key right BLOB_LEAF and discarding the 15-key
    // intermediate BLOB_LEAF in pending.
    let hot_before = hot.nodes.iter().count();
    let cold_before = cold.nodes.iter().count();
    let hot_next = hot.remove(hot_root, &0u32.to_be_bytes());
    hot.acquire_node(hot_next);
    hot.assert_refs_match_recount(&[hot_root, hot_next]);
    let cold_next = cold.remove(cold_root, &0u32.to_be_bytes());
    assert_eq!(
        hot.iter(hot_next).collect::<Vec<_>>(),
        cold.iter(cold_next).collect::<Vec<_>>()
    );
    assert_eq!(
        cold.nodes.iter().count() - cold_before,
        hot.nodes.iter().count() - hot_before
    );

    drop((hot, cold, hot_ns, cold_ns));
    crate::Namespace::close_by_id(hot_ns_id).unwrap();
    crate::Namespace::destroy(hot_ns_id).unwrap();
    crate::Namespace::close_by_id(cold_ns_id).unwrap();
    crate::Namespace::destroy(cold_ns_id).unwrap();
}

/// Serde roundtrip preserves multi-version data:
/// serialize a tree with diverged versions, deserialize, check both.
#[test]
fn test_serde_roundtrip_multi_version() {
    let mut tree = PersistentBTree::new();
    let base = tree.insert(EMPTY_ROOT, b"shared", b"base");

    let fork_a = tree.insert(base, b"a_only", b"1");
    let fork_b = tree.insert(base, b"b_only", b"2");

    let bytes = postcard::to_allocvec(&tree).unwrap();
    let restored: PersistentBTree = postcard::from_bytes(&bytes).unwrap();

    assert_eq!(restored.get(fork_a, b"shared").unwrap(), b"base");
    assert_eq!(restored.get(fork_a, b"a_only").unwrap(), b"1");
    assert!(restored.get(fork_a, b"b_only").is_none());

    assert_eq!(restored.get(fork_b, b"shared").unwrap(), b"base");
    assert_eq!(restored.get(fork_b, b"b_only").unwrap(), b"2");
    assert!(restored.get(fork_b, b"a_only").is_none());
}

// =====================================================================
// Write-buffer (per-operation batch flush) paths
// =====================================================================

/// Underflow repair reads back nodes allocated earlier in the same
/// remove operation (through the write buffer), and discards
/// intra-operation churn from the buffer before it ever reaches the
/// engine.  Drive borrow-left/borrow-right/merge chains hard and verify
/// the surviving version is complete while a pre-existing version stays
/// byte-identical (COW through the buffered path, INV-BT1).
#[test]
fn write_buffer_underflow_readback_and_cow() {
    let mut tree = PersistentBTree::new();

    // Deep enough for multi-level underflow cascades.
    let n = 4000u32;
    let mut root = EMPTY_ROOT;
    for i in 0..n {
        root = tree.insert(root, &i.to_be_bytes(), &(i * 7).to_be_bytes());
    }
    let snapshot = root;

    // Remove three quarters of the keys in an order that exercises
    // borrow-left, borrow-right, and merge (front, back, interleaved).
    let mut cur = root;
    for i in 0..n {
        if i % 4 != 0 {
            cur = tree.remove(cur, &i.to_be_bytes());
        }
    }

    // Survivors are exact; removed keys are gone.
    for i in 0..n {
        let got = tree.get(cur, &i.to_be_bytes());
        if i % 4 == 0 {
            assert_eq!(got.unwrap(), (i * 7).to_be_bytes());
        } else {
            assert!(got.is_none(), "key {i} should be removed");
        }
    }
    assert_eq!(tree.iter(cur).count(), (n as usize).div_ceil(4));

    // The pre-removal snapshot is untouched.
    assert_eq!(tree.iter(snapshot).count(), n as usize);
    for i in (0..n).step_by(97) {
        assert_eq!(
            tree.get(snapshot, &i.to_be_bytes()).unwrap(),
            (i * 7).to_be_bytes()
        );
    }
}

/// bulk_load buffers node writes and flushes in bounded chunks; a load
/// large enough to cross the flush threshold several times must produce
/// a tree whose separator keys (computed via first_key read-back across
/// flushed and still-buffered nodes) route every lookup correctly.
#[test]
fn write_buffer_bulk_load_across_flush_chunks() {
    let mut tree = PersistentBTree::new();

    // > 1250 leaves at MAX_KEYS=32/leaf — crosses the 1024-node flush
    // threshold within the leaf loop and again in the internal levels.
    let n = 40_000u32;
    let entries: Vec<_> = (0..n)
        .map(|i| (i.to_be_bytes().to_vec(), i.to_le_bytes().to_vec()))
        .collect();
    let root = tree.bulk_load(entries);

    assert_eq!(tree.iter(root).count(), n as usize);
    // Spot-check routing through every region, including chunk edges.
    for i in (0..n).step_by(509).chain([0, 1, n - 2, n - 1]) {
        assert_eq!(tree.get(root, &i.to_be_bytes()).unwrap(), i.to_le_bytes());
    }
    // Iteration is ordered and gap-free.
    let mut prev = None;
    for (k, _) in tree.iter(root) {
        assert!(prev.as_ref() < Some(&k), "iteration order violated");
        prev = Some(k);
    }
}

// =====================================================================
// Structural diff and merge replay
// =====================================================================

mod diff_merge {
    use super::*;
    use std::collections::BTreeMap;

    /// Deterministic xorshift64, so failures reproduce from the seed.
    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }
        fn below(&mut self, n: u64) -> u64 {
            self.next() % n
        }
    }

    fn key(i: u64) -> Vec<u8> {
        (i as u32).to_be_bytes().to_vec()
    }

    /// Applies `ops` random inserts/removes (key space `0..space`) on top
    /// of `base` and returns the new version holding one owned reference.
    fn derive(
        tree: &mut PersistentBTree,
        base: NodeId,
        ops: u64,
        space: u64,
        rng: &mut Rng,
    ) -> NodeId {
        let mut cur = base;
        for _ in 0..ops {
            let k = key(rng.below(space));
            let next = if rng.below(4) == 0 {
                tree.remove(cur, &k)
            } else {
                tree.insert(cur, &k, &rng.next().to_le_bytes())
            };
            if next != cur {
                tree.acquire_node(next);
                if cur != base {
                    tree.release_node(cur);
                }
                cur = next;
            }
        }
        if cur == base {
            tree.acquire_node(cur);
        }
        cur
    }

    fn contents(tree: &PersistentBTree, root: NodeId) -> BTreeMap<Vec<u8>, Vec<u8>> {
        tree.iter(root).collect()
    }

    fn naive_diff(tree: &PersistentBTree, old: NodeId, new: NodeId) -> Vec<TreeDiff> {
        let (a, b) = (contents(tree, old), contents(tree, new));
        let mut keys: Vec<&Vec<u8>> = a.keys().chain(b.keys()).collect();
        keys.sort();
        keys.dedup();
        keys.into_iter()
            .filter_map(|k| match (a.get(k), b.get(k)) {
                (Some(v), None) => Some(TreeDiff::Removed {
                    key: k.clone(),
                    value: v.clone(),
                }),
                (None, Some(v)) => Some(TreeDiff::Added {
                    key: k.clone(),
                    value: v.clone(),
                }),
                (Some(o), Some(n)) if o != n => Some(TreeDiff::Modified {
                    key: k.clone(),
                    old_value: o.clone(),
                    new_value: n.clone(),
                }),
                _ => None,
            })
            .collect()
    }

    /// Per-key source-wins reference (the documented decision matrix).
    fn reference_merge(
        tree: &PersistentBTree,
        bases: &[NodeId],
        source: NodeId,
        target: NodeId,
    ) -> BTreeMap<Vec<u8>, Vec<u8>> {
        let bs: Vec<_> = bases.iter().map(|&b| contents(tree, b)).collect();
        let (s, t) = (contents(tree, source), contents(tree, target));
        let mut keys: Vec<Vec<u8>> = bs
            .iter()
            .flat_map(|b| b.keys().cloned())
            .chain(s.keys().cloned())
            .chain(t.keys().cloned())
            .collect();
        keys.sort();
        keys.dedup();
        keys.into_iter()
            .filter_map(|k| {
                let sv = s.get(&k);
                let agree = bs.windows(2).all(|w| w[0].get(&k) == w[1].get(&k));
                let base = bs.first().and_then(|b| b.get(&k));
                let v = if agree && sv == base { t.get(&k) } else { sv };
                v.map(|v| (k, v.clone()))
            })
            .collect()
    }

    #[test]
    fn diff_matches_full_scan() {
        for seed in 1..=12u64 {
            let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15));
            let mut tree = PersistentBTree::new();
            let space = [40, 600, 3000][(seed % 3) as usize];
            let base = derive(&mut tree, EMPTY_ROOT, space, space, &mut rng);
            // Small and large deltas, including root splits/collapses.
            let a = derive(&mut tree, base, 1 + rng.below(8), space, &mut rng);
            let b = derive(&mut tree, base, space / 2, space, &mut rng);
            let c = derive(&mut tree, b, space * 2, space, &mut rng);
            for (x, y) in [
                (base, a),
                (a, base),
                (a, b),
                (b, c),
                (c, base),
                (EMPTY_ROOT, a),
                (a, EMPTY_ROOT),
                (a, a),
            ] {
                assert_eq!(tree.diff(x, y), naive_diff(&tree, x, y), "seed {seed}");
            }
        }
    }

    #[test]
    fn diff_skips_shared_subtrees() {
        let mut rng = Rng(7);
        let mut tree = PersistentBTree::new();
        let base = derive(&mut tree, EMPTY_ROOT, 20_000, 1 << 30, &mut rng);
        assert!(tree.height(base).unwrap() >= 2);
        let changed = tree.insert(base, &key(12_345), b"new");
        tree.acquire_node(changed);

        NODE_READS.with(|c| c.set(0));
        let d = tree.diff(base, changed);
        let reads = NODE_READS.with(|c| c.get());
        assert_eq!(d.len(), 1);
        // Two root-to-leaf paths plus the height probes — not a full scan
        // of the ~1000 leaves.
        assert!(
            reads <= 4 * (tree.height(base).unwrap() as u64 + 2),
            "read {reads} nodes"
        );
    }

    #[test]
    fn merge_matches_decision_matrix_and_keeps_refs_exact() {
        for seed in 1..=12u64 {
            let mut rng = Rng(seed.wrapping_mul(0xD1B5_4A32_D192_ED03));
            let mut tree = PersistentBTree::new();
            let space = [30, 500, 2500][(seed % 3) as usize];
            let base = derive(&mut tree, EMPTY_ROOT, space, space, &mut rng);
            let src = derive(&mut tree, base, 1 + rng.below(space), space, &mut rng);
            let tgt = derive(&mut tree, base, 1 + rng.below(space), space, &mut rng);

            let expected = reference_merge(&tree, &[base], src, tgt);
            let merged = tree.merge(&[base], src, tgt);
            tree.acquire_node(merged);
            assert_eq!(contents(&tree, merged), expected, "seed {seed}");
            tree.assert_refs_match_recount(&[base, src, tgt, merged]);

            // Criss-cross: two disagreeing bases.
            let b2 = derive(&mut tree, base, 1 + rng.below(space), space, &mut rng);
            let expected = reference_merge(&tree, &[base, b2], src, tgt);
            let merged2 = tree.merge(&[base, b2], src, tgt);
            tree.acquire_node(merged2);
            assert_eq!(
                contents(&tree, merged2),
                expected,
                "seed {seed} (many bases)"
            );
            tree.assert_refs_match_recount(&[base, src, tgt, merged, b2, merged2]);

            // Releasing every version reclaims every node.
            for r in [merged2, b2, merged, tgt, src, base] {
                tree.release_node(r);
            }
            tree.assert_refs_match_recount(&[]);
        }
    }

    #[test]
    fn merge_shares_untouched_target_subtrees() {
        let mut rng = Rng(11);
        let mut tree = PersistentBTree::new();
        let base = derive(&mut tree, EMPTY_ROOT, 5_000, 1 << 30, &mut rng);
        let src = tree.insert(base, &key(1), b"s");
        tree.acquire_node(src);
        let tgt = tree.insert(base, &key(u32::MAX as u64), b"t");
        tree.acquire_node(tgt);

        // Physical row counts can shrink during background compaction.
        // This tree's monotonic allocator counts only newly allocated nodes.
        let before = tree.runtime.next_id.load(Ordering::Acquire);
        let merged = tree.merge(&[base], src, tgt);
        tree.acquire_node(merged);
        let written = tree.runtime.next_id.load(Ordering::Acquire) - before;
        assert_eq!(tree.get(merged, &key(1)).unwrap(), b"s");
        assert_eq!(tree.get(merged, &key(u32::MAX as u64)).unwrap(), b"t");
        // One path copy, not a rebuilt tree.
        assert!(
            written <= u64::from(tree.height(merged).unwrap()) + 1,
            "wrote {written} nodes"
        );
        tree.assert_refs_match_recount(&[base, src, tgt, merged]);
    }

    #[test]
    fn blob_leaf_cow_reuses_untouched_blobs_and_prunes_diff() {
        let mut tree = PersistentBTree::new();
        let entries: Vec<_> = (0u32..1200)
            .map(|i| (i.to_be_bytes().to_vec(), vec![(i & 0xff) as u8; 2048]))
            .collect();
        let base = tree.bulk_load(entries);
        tree.acquire_node(base);
        let h = tree.height(base).unwrap();
        assert!(h >= 2);

        // Overwriting 1 key in a 32-key BLOB_LEAF must allocate only 1 new BLOB
        // plus (h + 1) path pages — never 32 duplicate sibling blobs.
        let before_id = tree.runtime.next_id.load(Ordering::Acquire);
        NODE_READS.with(|c| c.set(0));
        let updated = tree.insert(base, &500u32.to_be_bytes(), &vec![0xfe; 2048]);
        let insert_reads = NODE_READS.with(|c| c.get());
        let allocated = tree.runtime.next_id.load(Ordering::Acquire) - before_id;
        tree.acquire_node(updated);
        assert_eq!(allocated, u64::from(h) + 2, "allocated {allocated} objects");
        // Descent reads (h + 1) pages plus 1 overwritten blob for equality check.
        assert_eq!(insert_reads, u64::from(h) + 2, "insert read {insert_reads}");
        tree.assert_refs_match_recount(&[base, updated]);

        // Diffing base -> updated skips all 31 shared sibling Blob(NodeId) slots
        // with zero [0x12] reads, reading only the 2 changed blobs + path/height pages.
        NODE_READS.with(|c| c.set(0));
        let diffs = tree.diff(base, updated);
        let diff_reads = NODE_READS.with(|c| c.get());
        assert_eq!(diffs.len(), 1);
        assert!(
            diff_reads <= 4 * (u64::from(h) + 2),
            "diff read {diff_reads} objects"
        );

        // Reverting key 500 to identical >1 KiB bytes allocates a distinct Blob
        // NodeId, and diff must still compare bytes and emit zero changes.
        let reverted = tree.insert(
            updated,
            &500u32.to_be_bytes(),
            &vec![(500 & 0xff) as u8; 2048],
        );
        tree.acquire_node(reverted);
        assert_ne!(reverted, base);
        assert!(tree.diff(base, reverted).is_empty());
        assert!(!tree.differs(base, reverted).unwrap());
        tree.assert_refs_match_recount(&[base, updated, reverted]);
    }

    #[test]
    fn internal_page_cache_serves_hits_respects_byte_cap_and_evicts_released_pages() {
        use super::PAGE_CACHE_HITS;

        let mut tree = PersistentBTree::new();
        // Override with a tight 8 KiB total cap (1 KiB per shard) to exercise clock eviction.
        let entries: Vec<_> = (0u32..1600)
            .map(|i| (i.to_be_bytes().to_vec(), i.to_be_bytes().to_vec()))
            .collect();
        let root = tree.bulk_load(entries);
        tree.acquire_node(root);

        // Cold point lookup populates InternalPageCache; subsequent lookups hit in RAM.
        PAGE_CACHE_HITS.with(|c| c.set(0));
        assert_eq!(
            tree.try_get_committed_with(root, &42u32.to_be_bytes(), |v| Ok(v.to_vec()))
                .unwrap(),
            Some(42u32.to_be_bytes().to_vec())
        );
        let first_hits = PAGE_CACHE_HITS.with(|c| c.get());
        assert_eq!(first_hits, 0);

        PAGE_CACHE_HITS.with(|c| c.set(0));
        assert_eq!(
            tree.try_get_committed_with(root, &43u32.to_be_bytes(), |v| Ok(v.to_vec()))
                .unwrap(),
            Some(43u32.to_be_bytes().to_vec())
        );
        let second_hits = PAGE_CACHE_HITS.with(|c| c.get());
        let h = tree.height(root).unwrap();
        assert!(h >= 2);
        assert_eq!(second_hits, u64::from(h));

        // Invalid or cyclic internal pages are rejected before entering the cache
        // and evicted if an unvalidated entry was already present.
        let bad_id = 1u64 << 40;
        let mut cyclic = vec![0x19, 0];
        cyclic.extend_from_slice(&bad_id.to_le_bytes());
        tree.nodes.insert(object_key(bad_id), &cyclic);
        assert!(matches!(
            tree.try_get_committed_with(
                bad_id,
                &42u32.to_be_bytes(),
                |v| Ok(v.to_vec())
            ),
            Err(VsdbError::Corrupt { .. })
        ));
        assert!(tree.runtime.page_cache.get(bad_id).is_none());
        tree.runtime
            .page_cache
            .insert(bad_id, cyclic.clone().into());
        assert!(matches!(
            tree.try_get_committed_with(
                bad_id,
                &42u32.to_be_bytes(),
                |v| Ok(v.to_vec())
            ),
            Err(VsdbError::Corrupt { .. })
        ));
        assert!(tree.runtime.page_cache.get(bad_id).is_none());
        tree.nodes.remove(object_key(bad_id));

        // Releasing the last owner of `root` evicts its dead internal pages from cache.
        assert!(tree.runtime.page_cache.used_bytes() > 0);
        tree.release_node(root);
        assert_eq!(tree.runtime.page_cache.used_bytes(), 0);

        // Directly verify hard per-shard byte cap under synthetic clock churn.
        let small = super::InternalPageCache::with_budget_bytes(64 * 1024); // 64 KiB cap (8 KiB/shard)
        for id in 1u64..400 {
            let payload: std::sync::Arc<[u8]> = vec![0x19u8; 1024].into();
            small.insert(id, payload);
            if id % 3 == 0 {
                let _ = small.get(id - 1);
            }
        }
        assert!(small.used_bytes() <= 64 * 1024);
    }

    #[test]
    fn finish_ref_counts_and_abandon_staged_evict_dead_internal_pages() {
        let mut tree = PersistentBTree::new();
        let entries: Vec<_> = (0u32..400)
            .map(|i| (i.to_be_bytes().to_vec(), i.to_be_bytes().to_vec()))
            .collect();
        let root = tree.bulk_load(entries);
        assert_eq!(root & super::CLASS_MASK, 0);
        assert_eq!(
            tree.get(root, &7u32.to_be_bytes()),
            Some(7u32.to_be_bytes().to_vec())
        );
        assert!(tree.runtime.page_cache.get(root).is_some());
        assert!(tree.runtime.page_cache.used_bytes() > 0);

        // Sweeping with no live roots must evict dead internal pages from RAM.
        tree.gc(&[]);
        assert!(tree.runtime.page_cache.get(root).is_none());
        assert_eq!(tree.runtime.page_cache.used_bytes(), 0);
    }
}

type RecountGate = (
    std::sync::mpsc::SyncSender<()>,
    std::sync::mpsc::Receiver<()>,
);

thread_local! {
    static RECOUNT_GATE: std::cell::RefCell<Option<RecountGate>> =
        const { std::cell::RefCell::new(None) };
}

/// Pauses this thread's next recount after it counts its view and before
/// it takes the reference lock to install the result.
pub(super) fn before_recount_install() {
    if let Some((entered, release)) = RECOUNT_GATE.take() {
        entered.send(()).unwrap();
        release.recv().unwrap();
    }
}

#[test]
fn late_reader_recount_keeps_the_writer_state_installed_after_it() {
    use crate::{VerMap, VsdbError};
    use std::{sync::mpsc, thread};

    let mut map = VerMap::<u32, u32>::new();
    let main = map.main_branch();
    map.bulk_load(main, (0..4096u32).map(|k| (k, k))).unwrap();
    let reader = map.reader();

    let (writer_entered, writer_waits) = mpsc::sync_channel(0);
    let (release_writer, writer_release) = mpsc::sync_channel(0);
    let (inserted, writer_inserted) = mpsc::sync_channel(0);
    let (resume_writer, writer_resume) = mpsc::sync_channel(0);
    let writer = thread::spawn(move || {
        RECOUNT_GATE.set(Some((writer_entered, writer_release)));
        // Unsorted input fails inside the build and poisons the shared state.
        assert!(matches!(
            map.bulk_load(main, [(2u32, 2u32), (1, 1)]),
            Err(VsdbError::InvalidConfig { .. })
        ));
        map.insert(main, &5_000, &1).unwrap();
        inserted.send(()).unwrap();
        writer_resume.recv().unwrap();
        let read = map.get(main, &17);
        map.insert(main, &6_000, &2).unwrap();
        map.commit(main).unwrap();
        (read, map.verify_and_gc().map(|_| ()), map)
    });

    // The writer has counted its view and waits before installing it.
    writer_waits.recv().unwrap();
    let (reader_entered, reader_waits) = mpsc::sync_channel(0);
    let (release_reader, reader_release) = mpsc::sync_channel(0);
    let snapshot = thread::spawn(move || {
        RECOUNT_GATE.set(Some((reader_entered, reader_release)));
        reader.snapshot(main).map(|s| (s.get(&17), s.get(&5_000)))
    });
    // The reader saw the poisoned state and counted the old head.
    reader_waits.recv().unwrap();
    release_writer.send(()).unwrap();
    // The writer installed its recount and published a new working root.
    writer_inserted.recv().unwrap();
    release_reader.send(()).unwrap();
    assert_eq!(snapshot.join().unwrap().unwrap(), (Some(17), Some(1)));
    resume_writer.send(()).unwrap();

    let (read, verified, map) = writer.join().unwrap();
    assert_eq!(read.unwrap(), Some(17));
    verified.unwrap();
    assert_eq!(map.get(main, &6_000).unwrap(), Some(2));
}

#[test]
fn branch_head_cache_policy_covers_warm_missing_decode_and_poisoned_states() {
    use crate::versioned::{
        BranchId, CommitId,
        store::{BranchHead, HEAD, row},
    };
    use std::cell::Cell;

    let tree = PersistentBTree::new();
    let mut nodes = MapxRaw::new();
    let reader = nodes.reader();
    let mut refs = tree.runtime.refs.lock();

    let b1 = BranchId::from_raw(7);
    let missing = BranchId::from_raw(99);
    let corrupt_branch = BranchId::from_raw(100);
    let initial = BranchHead {
        head: CommitId::from_raw(3),
        dirty_root: 11,
    };
    let updated = BranchHead {
        head: CommitId::from_raw(4),
        dirty_root: 22,
    };

    let loads = Cell::new(0usize);
    assert_eq!(
        refs.resolve_branch_with(b1, false, |key| {
            assert_eq!(key, row(HEAD, b1.raw()));
            loads.set(loads.get() + 1);
            Ok(Some(initial))
        })
        .unwrap(),
        initial
    );
    assert_eq!(loads.get(), 1);
    assert_eq!(
        refs.resolve_branch_with(b1, false, |_| {
            loads.set(loads.get() + 1);
            panic!("warm cache hit must not invoke loader");
        })
        .unwrap(),
        initial
    );
    assert_eq!(loads.get(), 1);

    // An active synchronous history publication bypasses the warm cache without
    // overwriting or admitting entries into `refs.heads`.
    assert_eq!(
        refs.resolve_branch_with(b1, true, |_| {
            loads.set(loads.get() + 1);
            Ok(Some(updated))
        })
        .unwrap(),
        updated
    );
    assert_eq!(loads.get(), 2);
    assert_eq!(refs.heads.get(&b1), Some(&initial));

    refs.set_head(b1, None);
    nodes.insert(row(HEAD, b1.raw()), initial.bytes());
    nodes.insert(row(HEAD, corrupt_branch.raw()), [1, 2, 3]);

    assert_eq!(refs.resolve_branch_raw(&nodes, b1, false).unwrap(), initial);
    nodes.insert(row(HEAD, b1.raw()), updated.bytes());
    // Both adapters hit the warm cache until invalidated, unless `publishing` is set.
    assert_eq!(refs.resolve_branch_raw(&nodes, b1, false).unwrap(), initial);
    assert_eq!(
        refs.resolve_branch_reader(&reader, b1, false).unwrap(),
        initial
    );
    assert_eq!(refs.resolve_branch_raw(&nodes, b1, true).unwrap(), updated);
    assert_eq!(
        refs.resolve_branch_reader(&reader, b1, true).unwrap(),
        updated
    );
    assert_eq!(refs.heads.get(&b1), Some(&initial));

    assert!(matches!(
        refs.resolve_branch_raw(&nodes, missing, false),
        Err(VsdbError::BranchNotFound { branch_id }) if branch_id == missing
    ));
    assert!(matches!(
        refs.resolve_branch_reader(&reader, missing, false),
        Err(VsdbError::BranchNotFound { branch_id }) if branch_id == missing
    ));
    assert!(!refs.heads.contains_key(&missing));

    assert!(matches!(
        refs.resolve_branch_raw(&nodes, corrupt_branch, false),
        Err(VsdbError::Corrupt { .. })
    ));
    assert!(matches!(
        refs.resolve_branch_reader(&reader, corrupt_branch, false),
        Err(VsdbError::Corrupt { .. })
    ));
    assert!(!refs.heads.contains_key(&corrupt_branch));

    refs.poison();
    assert!(refs.heads.is_empty());
    let poisoned_loads = Cell::new(0usize);
    for _ in 0..2 {
        assert_eq!(
            refs.resolve_branch_with(b1, false, |_| {
                poisoned_loads.set(poisoned_loads.get() + 1);
                Ok(Some(updated))
            })
            .unwrap(),
            updated
        );
    }
    assert_eq!(poisoned_loads.get(), 2);
    assert!(refs.heads.is_empty());
    assert_eq!(refs.resolve_branch_raw(&nodes, b1, false).unwrap(), updated);
    assert_eq!(
        refs.resolve_branch_reader(&reader, b1, false).unwrap(),
        updated
    );
    assert!(refs.heads.is_empty());
}

#[test]
fn count_nodes_with_expands_shared_subtrees_once_and_accumulates_pins() {
    let graph: HashMap<NodeId, Vec<NodeId>> = HashMap::from([
        (10, vec![4, 5]),
        (11, vec![5, 6]),
        (5, vec![2, 3]),
        (2, vec![]),
        (3, vec![]),
        (4, vec![]),
        (6, vec![]),
    ]);
    let mut reads: HashMap<NodeId, usize> = HashMap::new();
    let mut counts = HashMap::new();

    super::count_nodes_with(
        &mut counts,
        [(EMPTY_ROOT, 2), (99, 0), (10, 1), (11, 1)].into_iter(),
        |id| {
            *reads.entry(id).or_default() += 1;
            Ok(graph.get(&id).cloned())
        },
    )
    .unwrap();
    super::count_nodes_with(&mut counts, [(5, 3), (EMPTY_ROOT, 1)].into_iter(), |id| {
        *reads.entry(id).or_default() += 1;
        Ok(graph.get(&id).cloned())
    })
    .unwrap();

    assert_eq!(counts.len(), 7);
    assert!(!counts.contains_key(&EMPTY_ROOT));
    assert!(!counts.contains_key(&99));
    assert_eq!(counts[&10].ref_count, 1);
    assert_eq!(counts[&11].ref_count, 1);
    assert_eq!(counts[&5].ref_count, 5);
    for leaf in [2, 3, 4, 6] {
        assert_eq!(counts[&leaf].ref_count, 1);
    }
    for id in [2, 3, 4, 5, 6, 10, 11] {
        assert_eq!(
            reads.get(&id),
            Some(&1),
            "node {id} expanded more than once"
        );
    }

    let mut tree = PersistentBTree::new();
    let mut r1 = EMPTY_ROOT;
    for k in 0..256u32 {
        r1 = tree.insert(r1, &k.to_be_bytes(), &k.to_le_bytes());
    }
    let r2 = tree.insert(r1, &0u32.to_be_bytes(), &999u32.to_le_bytes());
    let live_counts = tree.required_node_refs(&[r1, r2]).unwrap();
    let view = tree.nodes.read_view();
    let mut view_counts = HashMap::new();
    super::persist::count_nodes_in_view(
        &view,
        &mut view_counts,
        [(r1, 1), (r2, 1)].into_iter(),
    )
    .unwrap();
    assert_eq!(live_counts.len(), view_counts.len());
    for (id, node) in &live_counts {
        assert_eq!(view_counts[id].ref_count, node.ref_count);
        assert_eq!(view_counts[id].children, node.children);
    }
    assert!(
        live_counts.values().any(|n| n.ref_count == 2),
        "COW roots must share internal or leaf nodes"
    );
}

#[test]
fn count_nodes_with_reports_missing_nodes_and_overflow() {
    let mut counts = HashMap::new();
    let err = super::count_nodes_with(&mut counts, [(7, 1)].into_iter(), |id| {
        Ok(if id == 7 { Some(vec![3]) } else { None })
    })
    .unwrap_err();
    assert!(matches!(err, VsdbError::Corrupt { ref detail } if detail.contains('3')));

    let mut overflow = HashMap::new();
    super::count_nodes_with(&mut overflow, [(4, u32::MAX)].into_iter(), |_| {
        Ok(Some(Vec::new()))
    })
    .unwrap();
    let err = super::count_nodes_with(&mut overflow, [(4, 1)].into_iter(), |_| {
        panic!("already-counted node must not reload children")
    })
    .unwrap_err();
    assert!(matches!(err, VsdbError::Corrupt { .. }));
}

#[test]
fn clone_registers_released_objects_for_compaction_and_keeps_unacquired_roots() {
    let ns = crate::Namespace::create_with(crate::NamespaceOpts {
        shards: 1,
        mem_budget_mb: Some(8),
        ..Default::default()
    })
    .unwrap();
    let ns_id = ns.id();

    let mut tree = PersistentBTree::new_in(&ns);
    let r1 = tree.insert(EMPTY_ROOT, b"dead", &vec![0xaa; 2048]);
    let blob1 = Node::decode_children(&tree.nodes.get(object_key(r1)).unwrap())[0];
    tree.acquire_node(r1);

    let r2 = tree.insert(EMPTY_ROOT, b"live", &vec![0xbb; 2048]);
    tree.acquire_node(r2);
    tree.release_node(r1);

    let r_unacq = tree.insert(EMPTY_ROOT, b"unacq", &vec![0xcc; 2048]);

    let mut cloned = tree.clone();
    let cloned_id = cloned.save_meta().unwrap();
    for round in 0..6u32 {
        let scratch = cloned.insert(EMPTY_ROOT, &round.to_be_bytes(), b"pad");
        cloned.acquire_node(scratch);
        cloned.release_node(scratch);
        ns.flush();
    }

    drop(tree);
    drop(cloned);
    drop(ns);
    crate::Namespace::close_by_id(ns_id).unwrap();

    let reopened = PersistentBTree::from_meta(cloned_id).unwrap();
    assert!(reopened.nodes.get(object_key(r1)).is_none());
    assert!(reopened.nodes.get(object_key(blob1)).is_none());
    assert_eq!(reopened.get(r2, b"live"), Some(vec![0xbb; 2048]));
    assert_eq!(reopened.get(r_unacq, b"unacq"), Some(vec![0xcc; 2048]));
    drop(reopened);
    crate::Namespace::close_by_id(ns_id).unwrap();
    crate::Namespace::destroy(ns_id).unwrap();
}

#[test]
fn committed_page_checks_reject_zero_slot_pages_and_evict_bad_cache_entries() {
    let mut tree = PersistentBTree::new();
    let entries: Vec<_> = (0u32..400)
        .map(|i| (i.to_be_bytes().to_vec(), i.to_be_bytes().to_vec()))
        .collect();
    let root = tree.bulk_load(entries);
    assert_eq!(root & super::CLASS_MASK, 0);
    let Node::Internal { children, .. } = tree.node(root) else {
        panic!("expected internal root");
    };
    let child_leaf = children[0];
    assert_eq!(child_leaf & super::CLASS_MASK, super::LEAF);

    // 1. A 0-slot internal page `[0x19, 0, child_le]` has a valid lower child
    //    serial, yet must be rejected by both `validate_cached_internal` and
    //    `checked_edges` (and never admitted into `InternalPageCache`).
    let mut zero_internal = vec![0x19, 0];
    zero_internal.extend_from_slice(&child_leaf.to_le_bytes());
    assert!(matches!(
        super::validate_cached_internal(root, &zero_internal),
        Err(VsdbError::Corrupt { .. })
    ));
    assert!(matches!(
        PersistentBTree::checked_edges(root, &zero_internal),
        Err(VsdbError::Corrupt { .. })
    ));

    // 2. A 0-slot committed leaf `[0x18, 0]` must be rejected by `checked_edges`.
    assert!(matches!(
        PersistentBTree::checked_edges(child_leaf, &[0x18, 0]),
        Err(VsdbError::Corrupt { .. })
    ));

    // 3. `try_read_cached_reader_arc` must reject a 0-slot internal page on disk
    //    without admitting it into `InternalPageCache`.
    let cold = tree.clone();
    let mut cold_nodes = cold.nodes.clone();
    cold_nodes.insert(object_key(root), &zero_internal);
    let cold_reader = cold_nodes.reader();
    assert!(matches!(
        super::try_read_cached_reader_arc(&cold.runtime, &cold_reader, root),
        Err(VsdbError::Corrupt { .. })
    ));
    assert!(cold.runtime.page_cache.get(root).is_none());

    // 4. Synthetically injected invalid cached entries must return Corrupt
    //    without panicking and be evicted on cache hit.
    let key = 7u32.to_be_bytes();
    // 4a. 0-slot internal cached entry
    cold.runtime
        .page_cache
        .insert(root, zero_internal.clone().into());
    assert!(matches!(
        cold.try_get_committed_with(root, &key, |v| Ok(v.to_vec())),
        Err(VsdbError::Corrupt { .. })
    ));
    assert!(cold.runtime.page_cache.get(root).is_none());

    // 4b. Leaf page cached under an internal ID
    let leaf_bytes = tree.nodes.get(object_key(child_leaf)).unwrap();
    cold.runtime.page_cache.insert(root, leaf_bytes.into());
    assert!(matches!(
        cold.try_get_committed_with(root, &key, |v| Ok(v.to_vec())),
        Err(VsdbError::Corrupt { .. })
    ));
    assert!(cold.runtime.page_cache.get(root).is_none());

    // 4c. Out-of-bounds key_end offset in cached internal page (must not panic)
    let mut bad_offset = vec![0x19, 1];
    bad_offset.extend_from_slice(&9999u32.to_le_bytes());
    bad_offset.extend_from_slice(&child_leaf.to_le_bytes());
    bad_offset.extend_from_slice(&child_leaf.to_le_bytes());
    cold.runtime.page_cache.insert(root, bad_offset.into());
    assert!(matches!(
        cold.try_get_committed_with(root, &key, |v| Ok(v.to_vec())),
        Err(VsdbError::Corrupt { .. })
    ));
    assert!(cold.runtime.page_cache.get(root).is_none());

    // 4d. BLOB child in routed slot of cached internal page
    let blob_child = super::BLOB | 1;
    let mut blob_in_internal = vec![0x19, 1];
    blob_in_internal.extend_from_slice(&(22u32).to_le_bytes()); // payload_start=22, empty key
    blob_in_internal.extend_from_slice(&blob_child.to_le_bytes());
    blob_in_internal.extend_from_slice(&blob_child.to_le_bytes());
    cold.runtime
        .page_cache
        .insert(root, blob_in_internal.into());
    assert!(matches!(
        cold.try_get_committed_with(root, &key, |v| Ok(v.to_vec())),
        Err(VsdbError::Corrupt { .. })
    ));
    assert!(cold.runtime.page_cache.get(root).is_none());
}

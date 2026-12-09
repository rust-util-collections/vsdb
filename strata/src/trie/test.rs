#[cfg(test)]
pub(super) fn scratch_cache_dir() -> ScratchDir {
    let path = std::env::temp_dir().join(format!(
        "vsdb_trie_cache_{}_{}",
        std::process::id(),
        rand::random::<u128>()
    ));
    std::fs::create_dir_all(&path).unwrap();
    ScratchDir(path)
}

#[cfg(test)]
pub(super) struct ScratchDir(std::path::PathBuf);

#[cfg(test)]
impl std::ops::Deref for ScratchDir {
    type Target = std::path::Path;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

#[cfg(test)]
impl Drop for ScratchDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[cfg(test)]
mod replacement_tests {
    use crate::{
        Namespace, VerMap,
        trie::{MptCalc, SmtCalc, TrieCalc, VerMapWithProof},
    };

    fn committed_map(ns: &Namespace, key: u32) -> VerMap<u32, u32> {
        let mut map = VerMap::new_in(ns);
        let branch = map.main_branch();
        map.insert(branch, &key, &(key * 10)).unwrap();
        map.commit(branch).unwrap();
        map
    }

    fn replacement_roots<T: TrieCalc>() {
        let ns = Namespace::default_ns();
        for historical in [false, true] {
            for dirty in [false, true] {
                let mut proof =
                    VerMapWithProof::<_, _, T>::from_map(committed_map(&ns, 1));
                let branch = proof.map().main_branch();
                let old_root = proof.merkle_root(branch).unwrap();
                if dirty {
                    proof.map_mut().insert(branch, &3, &30).unwrap();
                    proof.merkle_root(branch).unwrap();
                }

                let mut replacement = committed_map(&ns, 2);
                let target = replacement.head_commit(branch).unwrap().unwrap().id;
                assert_eq!(target, proof.map().head_commit(branch).unwrap().unwrap().id);
                if dirty {
                    replacement.insert(branch, &4, &40).unwrap();
                }
                let expected = {
                    let snapshot = if historical {
                        replacement.at(target).unwrap()
                    } else {
                        replacement.snapshot(branch).unwrap()
                    };
                    T::from_entries(snapshot.raw_iter()).unwrap().root_hash()
                };
                assert_ne!(expected, old_root);
                *proof.map_mut() = replacement;
                let actual = if historical {
                    proof.merkle_root_at_commit(target).unwrap()
                } else {
                    proof.merkle_root(branch).unwrap()
                };
                assert_eq!(actual, expected, "historical={historical}, dirty={dirty}");
                assert_eq!(
                    proof.merkle_root(branch).unwrap(),
                    T::from_entries(proof.map().snapshot(branch).unwrap().raw_iter())
                        .unwrap()
                        .root_hash()
                );
            }
        }
    }

    #[test]
    fn map_replacement_resynchronizes_roots_and_dirty_overlays() {
        replacement_roots::<MptCalc>();
        replacement_roots::<SmtCalc>();
    }

    fn replacement_cache<T: TrieCalc>(kind: &str, resync: bool) {
        let ns = Namespace::create().unwrap();
        let ns_id = ns.id();
        let mut proof = VerMapWithProof::<_, _, T>::from_map(committed_map(
            &Namespace::default_ns(),
            1,
        ));
        let old_id = proof.map().instance_id();
        let old_path = proof
            .map()
            .namespace()
            .system_dir()
            .join(format!("{kind}_cache_{}.bin", old_id.map_id));
        // A failed explicit save must not leave a destructor retry.
        std::fs::create_dir(&old_path).unwrap();
        let branch = proof.map().main_branch();
        let commit = proof.map().head_commit(branch).unwrap().unwrap().id();
        proof.merkle_root(branch).unwrap();
        assert!(proof.save_cache(commit).is_err());
        std::fs::remove_dir(&old_path).unwrap();

        let replacement = committed_map(&ns, 2);
        let new_id = replacement.instance_id();
        let branch = replacement.main_branch();
        let expected = T::from_entries(replacement.snapshot(branch).unwrap().raw_iter())
            .unwrap()
            .root_hash();
        *proof.map_mut() = replacement;
        if resync {
            assert_eq!(proof.merkle_root(branch).unwrap(), expected);
            let commit = proof.map().head_commit(branch).unwrap().unwrap().id();
            proof.save_cache(commit).unwrap();
            let (_, _, saved) = T::load_cache(&ns.system_dir(), new_id.map_id).unwrap();
            assert_eq!(saved, expected);
        }
        drop(proof);
        assert!(
            !old_path.exists(),
            "replacement must not retry the old cache save"
        );
        assert!(
            !ns.system_dir()
                .join(format!("{kind}_cache_{}.bin", old_id.map_id))
                .exists(),
            "old trie must not be saved under the replacement namespace"
        );
        drop(ns);
        Namespace::close_by_id(ns_id).unwrap();
        Namespace::destroy(ns_id).unwrap();
    }

    #[test]
    fn map_replacement_rebinds_cache_and_skips_stale_drop_saves() {
        for resync in [false, true] {
            replacement_cache::<MptCalc>("mpt", resync);
            replacement_cache::<SmtCalc>("smt", resync);
        }
    }
}

#[test]
fn oversized_checkpoint_preserves_the_last_loadable_file() {
    use super::{Checkpoint, MptCalc, cache};
    let dir = scratch_cache_dir();
    let path = dir.join("mpt_cache_1.bin");
    let calc = MptCalc::from_entries([(b"a", b"b")]).unwrap();
    let save = |tag, limit| {
        cache::save(&path, &calc.root, Checkpoint::standalone(1, tag), limit)
    };
    save(1, u64::MAX).unwrap();
    let size = std::fs::metadata(&path).unwrap().len();
    save(2, size).unwrap();
    let bytes = std::fs::read(&path).unwrap();
    assert!(save(3, size - 1).is_err());
    assert_eq!(std::fs::read(&path).unwrap(), bytes);
    assert_eq!(MptCalc::load_cache(&dir, 1).unwrap().1, 2);
}

#[cfg(test)]
mod tests {
    use crate::trie::MptCalc;
    use std::fs;

    #[test]
    fn test_simple_insert_get() {
        let mut trie = MptCalc::new();

        trie.insert(b"hello", b"world").unwrap();
        assert_eq!(trie.get(b"hello").unwrap(), Some(b"world".to_vec()));
        assert_eq!(trie.get(b"hell").unwrap(), None);

        trie.insert(b"foo", b"bar").unwrap();
        assert_eq!(trie.get(b"foo").unwrap(), Some(b"bar".to_vec()));

        trie.remove(b"hello").unwrap();
        assert_eq!(trie.get(b"hello").unwrap(), None);
        assert_eq!(trie.get(b"foo").unwrap(), Some(b"bar".to_vec()));
    }

    #[test]
    fn test_branch_split() {
        let mut trie = MptCalc::new();

        // "do", "dog" -> Split leaf into Branch
        trie.insert(b"dog", b"puppy").unwrap();
        trie.insert(b"do", b"verb").unwrap();

        assert_eq!(trie.get(b"dog").unwrap(), Some(b"puppy".to_vec()));
        assert_eq!(trie.get(b"do").unwrap(), Some(b"verb".to_vec()));
    }

    #[test]
    fn test_extension_split() {
        let mut trie = MptCalc::new();

        // "abc", "abd" -> Extension "ab", Branch at 'c'/'d'
        trie.insert(b"abc", b"1").unwrap();
        trie.insert(b"abd", b"2").unwrap();

        assert_eq!(trie.get(b"abc").unwrap(), Some(b"1".to_vec()));
        assert_eq!(trie.get(b"abd").unwrap(), Some(b"2".to_vec()));
    }

    #[test]
    fn test_clone_preserves_state() {
        let mut trie = MptCalc::new();
        trie.insert(b"key1", b"val1").unwrap();
        trie.insert(b"key2", b"val2").unwrap();
        trie.insert(b"key3", b"val3").unwrap();

        // Clone preserves the full in-memory trie.
        let trie2 = trie.clone();
        assert_eq!(trie2.get(b"key1").unwrap(), Some(b"val1".to_vec()));
        assert_eq!(trie2.get(b"key2").unwrap(), Some(b"val2".to_vec()));
        assert_eq!(trie2.get(b"key3").unwrap(), Some(b"val3".to_vec()));
        assert_eq!(trie2.get(b"key4").unwrap(), None);
    }

    #[test]
    fn test_overwrite_value() {
        let mut trie = MptCalc::new();

        trie.insert(b"key", b"val1").unwrap();
        assert_eq!(trie.get(b"key").unwrap(), Some(b"val1".to_vec()));

        trie.insert(b"key", b"val2").unwrap();
        assert_eq!(trie.get(b"key").unwrap(), Some(b"val2".to_vec()));
    }

    #[test]
    fn test_remove_all_keys() {
        let mut trie = MptCalc::new();

        trie.insert(b"a", b"1").unwrap();
        trie.insert(b"b", b"2").unwrap();

        trie.remove(b"a").unwrap();
        trie.remove(b"b").unwrap();

        assert_eq!(trie.get(b"a").unwrap(), None);
        assert_eq!(trie.get(b"b").unwrap(), None);

        // Root should be the empty root
        assert_eq!(trie.root_hash(), [0u8; 32]);
    }

    #[test]
    fn test_remove_nonexistent_key() {
        let mut trie = MptCalc::new();

        trie.insert(b"exists", b"yes").unwrap();
        let root_before = trie.root_hash();

        trie.remove(b"does_not_exist").unwrap();
        let root_after = trie.root_hash();

        // Root should not change
        assert_eq!(root_before, root_after);
        assert_eq!(trie.get(b"exists").unwrap(), Some(b"yes".to_vec()));
    }

    #[test]
    fn test_remove_nonexistent_preserves_cached_root() {
        // After root_hash() the internal nodes are Cached. Removing keys that
        // don't exist walks Branch/Extension/Leaf no-change paths, which must
        // re-wrap nodes while preserving their precomputed hashes. A wrong
        // preserved hash would corrupt the committed root.
        let mut trie = MptCalc::new();
        for i in 0u32..200 {
            trie.insert(&i.to_be_bytes(), &(i * 11).to_be_bytes())
                .unwrap();
        }
        let root = trie.root_hash(); // commit → Cached nodes

        for k in [
            b"missing".as_slice(),
            &1000u32.to_be_bytes(),
            &54321u32.to_be_bytes(),
        ] {
            trie.remove(k).unwrap();
        }

        // Root must be unchanged and equal a fresh rebuild of the same data.
        assert_eq!(trie.root_hash(), root);
        let mut fresh = MptCalc::new();
        for i in 0u32..200 {
            fresh
                .insert(&i.to_be_bytes(), &(i * 11).to_be_bytes())
                .unwrap();
        }
        assert_eq!(fresh.root_hash(), root);

        // All original entries must still be present.
        for i in 0u32..200 {
            assert_eq!(
                trie.get(&i.to_be_bytes()).unwrap(),
                Some((i * 11).to_be_bytes().to_vec())
            );
        }
    }

    #[test]
    fn test_batch_update() {
        let mut trie = MptCalc::new();

        trie.batch_update(&[
            (b"k1".as_slice(), Some(b"v1".as_slice())),
            (b"k2".as_slice(), Some(b"v2".as_slice())),
            (b"k3".as_slice(), Some(b"v3".as_slice())),
        ])
        .unwrap();

        assert_eq!(trie.get(b"k1").unwrap(), Some(b"v1".to_vec()));
        assert_eq!(trie.get(b"k2").unwrap(), Some(b"v2".to_vec()));
        assert_eq!(trie.get(b"k3").unwrap(), Some(b"v3".to_vec()));

        // Batch with mixed insert/remove
        trie.batch_update(&[
            (b"k1".as_slice(), None),
            (b"k4".as_slice(), Some(b"v4".as_slice())),
        ])
        .unwrap();

        assert_eq!(trie.get(b"k1").unwrap(), None);
        assert_eq!(trie.get(b"k4").unwrap(), Some(b"v4".to_vec()));
    }

    #[test]
    fn test_deterministic_root() {
        let mut trie_a = MptCalc::new();
        trie_a.insert(b"x", b"1").unwrap();
        trie_a.insert(b"y", b"2").unwrap();
        trie_a.insert(b"z", b"3").unwrap();

        // Insert in different order, same data
        let mut trie_b = MptCalc::new();
        trie_b.insert(b"z", b"3").unwrap();
        trie_b.insert(b"x", b"1").unwrap();
        trie_b.insert(b"y", b"2").unwrap();

        assert_eq!(trie_a.root_hash(), trie_b.root_hash());
    }

    #[test]
    fn test_empty_key_and_value() {
        let mut trie = MptCalc::new();

        trie.insert(b"", b"empty_key").unwrap();
        assert_eq!(trie.get(b"").unwrap(), Some(b"empty_key".to_vec()));

        trie.insert(b"nonempty", b"").unwrap();
        assert_eq!(trie.get(b"nonempty").unwrap(), Some(b"".to_vec()));
    }

    #[test]
    fn test_many_keys() {
        let mut trie = MptCalc::new();

        for i in 0u32..100 {
            let key = i.to_be_bytes();
            let val = (i * 2).to_be_bytes();
            trie.insert(&key, &val).unwrap();
        }

        for i in 0u32..100 {
            let key = i.to_be_bytes();
            let val = (i * 2).to_be_bytes();
            assert_eq!(trie.get(&key).unwrap(), Some(val.to_vec()));
        }

        // Remove half
        for i in (0u32..100).step_by(2) {
            let key = i.to_be_bytes();
            trie.remove(&key).unwrap();
        }

        for i in 0u32..100 {
            let key = i.to_be_bytes();
            if i % 2 == 0 {
                assert_eq!(trie.get(&key).unwrap(), None);
            } else {
                let val = (i * 2).to_be_bytes();
                assert_eq!(trie.get(&key).unwrap(), Some(val.to_vec()));
            }
        }
    }

    #[test]
    fn test_from_entries() {
        let entries = vec![
            (b"a".to_vec(), b"1".to_vec()),
            (b"b".to_vec(), b"2".to_vec()),
            (b"c".to_vec(), b"3".to_vec()),
        ];

        let trie = MptCalc::from_entries(entries).unwrap();
        assert_eq!(trie.get(b"a").unwrap(), Some(b"1".to_vec()));
        assert_eq!(trie.get(b"b").unwrap(), Some(b"2".to_vec()));
        assert_eq!(trie.get(b"c").unwrap(), Some(b"3".to_vec()));
    }

    #[test]
    fn test_from_entries_matches_incremental() {
        let entries = vec![
            (b"x".to_vec(), b"1".to_vec()),
            (b"y".to_vec(), b"2".to_vec()),
            (b"z".to_vec(), b"3".to_vec()),
        ];
        let from_entries = MptCalc::from_entries(entries).unwrap();

        let mut incremental = MptCalc::new();
        incremental.insert(b"x", b"1").unwrap();
        incremental.insert(b"y", b"2").unwrap();
        incremental.insert(b"z", b"3").unwrap();

        assert_eq!(from_entries.root_hash(), incremental.root_hash());
    }

    #[test]
    fn test_cache_save_load_roundtrip() {
        let dir = super::scratch_cache_dir();
        let cache_id = 1001;

        let mut trie = MptCalc::new();
        trie.insert(b"hello", b"world").unwrap();
        trie.insert(b"foo", b"bar").unwrap();
        trie.insert(b"key", b"value").unwrap();
        let root = trie.root_hash();

        trie.save_cache(&dir, cache_id, 42).unwrap();

        let (loaded, sync_tag, loaded_root) =
            MptCalc::load_cache(&dir, cache_id).unwrap();
        assert_eq!(sync_tag, 42);
        assert_eq!(loaded_root, root);
        assert_eq!(loaded.get(b"hello").unwrap(), Some(b"world".to_vec()));
        assert_eq!(loaded.get(b"foo").unwrap(), Some(b"bar".to_vec()));
        assert_eq!(loaded.get(b"key").unwrap(), Some(b"value".to_vec()));
        assert_eq!(loaded.get(b"missing").unwrap(), None);
    }

    #[test]
    fn test_cache_incremental_after_load() {
        let dir = super::scratch_cache_dir();
        let cache_id = 1002;

        let mut trie = MptCalc::new();
        trie.insert(b"a", b"1").unwrap();
        trie.insert(b"b", b"2").unwrap();
        trie.save_cache(&dir, cache_id, 1).unwrap();

        // Load and apply incremental changes.
        let (mut loaded, _, _) = MptCalc::load_cache(&dir, cache_id).unwrap();
        loaded.insert(b"c", b"3").unwrap();
        loaded.remove(b"a").unwrap();

        assert_eq!(loaded.get(b"a").unwrap(), None);
        assert_eq!(loaded.get(b"b").unwrap(), Some(b"2".to_vec()));
        assert_eq!(loaded.get(b"c").unwrap(), Some(b"3".to_vec()));

        // Root hash should match a fresh build with the same data.
        let mut fresh = MptCalc::new();
        fresh.insert(b"b", b"2").unwrap();
        fresh.insert(b"c", b"3").unwrap();
        assert_eq!(loaded.root_hash(), fresh.root_hash());
    }

    #[test]
    fn test_cache_empty_trie() {
        let dir = super::scratch_cache_dir();
        let cache_id = 1003;

        let trie = MptCalc::new();
        trie.save_cache(&dir, cache_id, 0).unwrap();

        let (loaded, sync_tag, root_hash) = MptCalc::load_cache(&dir, cache_id).unwrap();
        assert_eq!(sync_tag, 0);
        assert_eq!(root_hash, [0u8; 32]);
        assert_eq!(loaded.get(b"anything").unwrap(), None);
    }

    #[test]
    fn test_cache_many_keys() {
        let dir = super::scratch_cache_dir();
        let cache_id = 1004;

        let mut trie = MptCalc::new();
        for i in 0u32..200 {
            trie.insert(&i.to_be_bytes(), &(i * 3).to_be_bytes())
                .unwrap();
        }
        let root = trie.root_hash();
        trie.save_cache(&dir, cache_id, 99).unwrap();

        let (loaded, _, loaded_root) = MptCalc::load_cache(&dir, cache_id).unwrap();
        assert_eq!(loaded_root, root);

        for i in 0u32..200 {
            assert_eq!(
                loaded.get(&i.to_be_bytes()).unwrap(),
                Some((i * 3).to_be_bytes().to_vec())
            );
        }
        assert_eq!(loaded.root_hash(), root);
    }

    #[test]
    fn test_cache_corrupted_data() {
        let dir = super::scratch_cache_dir();
        let cache_id = 1005;
        let cache_path = dir.join(format!("mpt_cache_{cache_id}.bin"));

        let mut trie = MptCalc::new();
        trie.insert(b"hello", b"world").unwrap();
        trie.save_cache(&dir, cache_id, 1).unwrap();

        // Corrupt a byte in the middle of the file.
        let mut data = fs::read(&cache_path).unwrap();
        let mid = data.len() / 2;
        data[mid] ^= 0xFF;
        fs::write(&cache_path, &data).unwrap();

        assert!(MptCalc::load_cache(&dir, cache_id).is_err());
    }

    #[test]
    fn test_cache_truncated_file() {
        let dir = super::scratch_cache_dir();
        let cache_id = 1006;
        let cache_path = dir.join(format!("mpt_cache_{cache_id}.bin"));

        let mut trie = MptCalc::new();
        trie.insert(b"key", b"val").unwrap();
        trie.save_cache(&dir, cache_id, 1).unwrap();

        // Truncate the file.
        let data = fs::read(&cache_path).unwrap();
        fs::write(&cache_path, &data[..data.len() / 2]).unwrap();

        assert!(MptCalc::load_cache(&dir, cache_id).is_err());
    }

    #[test]
    fn test_root_hash_idempotent() {
        let mut trie = MptCalc::new();
        trie.insert(b"a", b"1").unwrap();
        trie.insert(b"b", b"2").unwrap();

        let h1 = trie.root_hash();
        let h2 = trie.root_hash();
        let h3 = trie.root_hash();
        assert_eq!(h1, h2);
        assert_eq!(h2, h3);
    }

    #[test]
    fn test_insert_after_commit() {
        let mut trie = MptCalc::new();
        trie.insert(b"a", b"1").unwrap();
        let h1 = trie.root_hash();

        // Insert after hashing should still work and produce a different root.
        trie.insert(b"b", b"2").unwrap();
        let h2 = trie.root_hash();
        assert_ne!(h1, h2);

        // Data should be intact.
        assert_eq!(trie.get(b"a").unwrap(), Some(b"1".to_vec()));
        assert_eq!(trie.get(b"b").unwrap(), Some(b"2".to_vec()));
    }

    #[test]
    fn test_remove_after_commit() {
        let mut trie = MptCalc::new();
        trie.insert(b"a", b"1").unwrap();
        trie.insert(b"b", b"2").unwrap();
        let _h1 = trie.root_hash();

        trie.remove(b"a").unwrap();
        assert_eq!(trie.get(b"a").unwrap(), None);
        assert_eq!(trie.get(b"b").unwrap(), Some(b"2".to_vec()));
    }

    #[test]
    fn test_batch_update_deterministic() {
        let mut trie_a = MptCalc::new();
        trie_a.insert(b"x", b"1").unwrap();
        trie_a.insert(b"y", b"2").unwrap();
        trie_a.insert(b"z", b"3").unwrap();

        let mut trie_b = MptCalc::new();
        trie_b
            .batch_update(&[
                (b"z".as_slice(), Some(b"3".as_slice())),
                (b"x".as_slice(), Some(b"1".as_slice())),
                (b"y".as_slice(), Some(b"2".as_slice())),
            ])
            .unwrap();

        assert_eq!(trie_a.root_hash(), trie_b.root_hash());
    }

    #[test]
    fn test_single_key_operations() {
        let mut trie = MptCalc::new();

        // Single insert + hash.
        trie.insert(b"only", b"one").unwrap();
        let h = trie.root_hash();
        assert_ne!(h, [0u8; 32]);

        // Remove the only key.
        trie.remove(b"only").unwrap();
        assert_eq!(trie.root_hash(), [0u8; 32]);
    }

    #[test]
    fn test_long_keys_and_values() {
        let mut trie = MptCalc::new();

        let long_key = vec![0xAB; 256];
        let long_val = vec![0xCD; 1024];
        trie.insert(&long_key, &long_val).unwrap();
        assert_eq!(trie.get(&long_key).unwrap(), Some(long_val.clone()));

        let h = trie.root_hash();
        assert_eq!(h.len(), 32);

        trie.remove(&long_key).unwrap();
        assert_eq!(trie.get(&long_key).unwrap(), None);
    }

    #[test]
    fn test_prefix_keys() {
        let mut trie = MptCalc::new();

        // Keys where one is a prefix of another.
        trie.insert(b"ab", b"1").unwrap();
        trie.insert(b"abc", b"2").unwrap();
        trie.insert(b"abcd", b"3").unwrap();

        assert_eq!(trie.get(b"ab").unwrap(), Some(b"1".to_vec()));
        assert_eq!(trie.get(b"abc").unwrap(), Some(b"2".to_vec()));
        assert_eq!(trie.get(b"abcd").unwrap(), Some(b"3".to_vec()));

        // Remove middle key.
        trie.remove(b"abc").unwrap();
        assert_eq!(trie.get(b"ab").unwrap(), Some(b"1".to_vec()));
        assert_eq!(trie.get(b"abc").unwrap(), None);
        assert_eq!(trie.get(b"abcd").unwrap(), Some(b"3".to_vec()));
    }

    #[test]
    fn test_cache_save_load_preserves_hash_after_mutation() {
        let dir = super::scratch_cache_dir();
        let cache_id = 1007;

        let mut trie = MptCalc::new();
        trie.insert(b"a", b"1").unwrap();
        trie.insert(b"b", b"2").unwrap();
        trie.save_cache(&dir, cache_id, 10).unwrap();

        let (mut loaded, _, _) = MptCalc::load_cache(&dir, cache_id).unwrap();

        // Mutate, then save again.
        loaded.insert(b"c", b"3").unwrap();
        loaded.remove(b"a").unwrap();
        let h_mutated = loaded.root_hash();
        loaded.save_cache(&dir, cache_id, 20).unwrap();

        // Reload and verify.
        let (reloaded, tag, _) = MptCalc::load_cache(&dir, cache_id).unwrap();
        assert_eq!(tag, 20);
        assert_eq!(reloaded.root_hash(), h_mutated);
        assert_eq!(reloaded.get(b"a").unwrap(), None);
        assert_eq!(reloaded.get(b"b").unwrap(), Some(b"2".to_vec()));
        assert_eq!(reloaded.get(b"c").unwrap(), Some(b"3".to_vec()));
    }

    #[test]
    fn test_rejected_insert_preserves_existing_data() {
        use crate::trie::MAX_MPT_KEY_LEN;

        let mut trie = MptCalc::new();
        trie.insert(b"short", b"v").unwrap();
        let root_before = trie.root_hash();

        // A key over MAX_MPT_KEY_LEN is rejected; the trie must be
        // completely unaffected — not silently emptied.
        let oversized_key = vec![0u8; MAX_MPT_KEY_LEN + 1];
        assert!(trie.insert(&oversized_key, b"x").is_err());

        assert_eq!(trie.get(b"short").unwrap(), Some(b"v".to_vec()));
        assert_eq!(trie.root_hash(), root_before);
    }

    #[test]
    fn test_rejected_batch_update_preserves_existing_data() {
        use crate::trie::MAX_MPT_KEY_LEN;

        let mut trie = MptCalc::new();
        trie.insert(b"short", b"v").unwrap();
        let root_before = trie.root_hash();

        // A rejected suffix also rolls back earlier edits in the batch.
        let oversized_key = vec![0u8; MAX_MPT_KEY_LEN + 1];
        let ops: Vec<(&[u8], Option<&[u8]>)> =
            vec![(b"another", Some(b"w")), (&oversized_key, Some(b"x"))];
        assert!(trie.batch_update(&ops).is_err());

        assert_eq!(trie.get(b"short").unwrap(), Some(b"v".to_vec()));
        assert_eq!(trie.get(b"another").unwrap(), None);
        assert_eq!(trie.root_hash(), root_before);
    }

    #[test]
    fn test_trie_calc_errors_use_vsdb_error_not_trie_error() {
        use crate::VsdbError;
        use crate::trie::MAX_MPT_KEY_LEN;

        // `TrieCalc`/`MptCalc`/`SmtCalc` must surface the crate-wide
        // `VsdbError` in their public API (not the internal `TrieError`),
        // per the "single error type" invariant. This is primarily a
        // type-level guarantee (this test wouldn't compile otherwise),
        // but also checks the actual variant produced end-to-end.
        let mut trie = MptCalc::new();
        let oversized_key = vec![0u8; MAX_MPT_KEY_LEN + 1];
        let err: VsdbError = trie.insert(&oversized_key, b"x").unwrap_err();
        assert!(matches!(err, VsdbError::Trie { .. }));
    }
}

// =====================================================================
// SMT tests
// =====================================================================

#[cfg(test)]
mod smt_tests {
    use crate::trie::SmtCalc;
    use std::fs;

    #[test]
    fn test_smt_insert_get() {
        let mut smt = SmtCalc::new();
        smt.insert(b"hello", b"world").unwrap();
        assert_eq!(smt.get(b"hello").unwrap(), Some(b"world".to_vec()));
        assert_eq!(smt.get(b"nonexistent").unwrap(), None);
    }

    #[test]
    fn test_smt_overwrite() {
        let mut smt = SmtCalc::new();
        smt.insert(b"key", b"value1").unwrap();
        smt.insert(b"key", b"value2").unwrap();
        assert_eq!(smt.get(b"key").unwrap(), Some(b"value2".to_vec()));
    }

    #[test]
    fn test_smt_remove() {
        let mut smt = SmtCalc::new();
        smt.insert(b"a", b"1").unwrap();
        smt.insert(b"b", b"2").unwrap();
        smt.remove(b"a").unwrap();
        assert_eq!(smt.get(b"a").unwrap(), None);
        assert_eq!(smt.get(b"b").unwrap(), Some(b"2".to_vec()));
    }

    #[test]
    fn test_smt_remove_nonexistent() {
        let mut smt = SmtCalc::new();
        smt.insert(b"a", b"1").unwrap();
        smt.remove(b"zzz").unwrap();
        assert_eq!(smt.get(b"a").unwrap(), Some(b"1".to_vec()));
    }

    #[test]
    fn test_smt_remove_nonexistent_preserves_cached_root() {
        // After root_hash() the internal nodes are Cached. Removing keys
        // that don't exist must walk the Internal no-change path (fast-path
        // peek didn't catch it because the path prefix matched even
        // though the leaf key didn't), which has to re-wrap nodes while
        // preserving their precomputed hashes rather than unconditionally
        // rebuilding via `compact` — a correctness bug would corrupt the
        // committed root; a preserved-hash regression would just force
        // wasteful re-hashing (checked below via the internal `root`
        // field, since both would compute the same *value*).
        let mut smt = SmtCalc::new();
        for i in 0u32..200 {
            smt.insert(&i.to_be_bytes(), &(i * 11).to_be_bytes())
                .unwrap();
        }
        let root = smt.root_hash(); // commit → Cached nodes

        for k in [
            b"missing".as_slice(),
            &1000u32.to_be_bytes(),
            &54321u32.to_be_bytes(),
        ] {
            smt.remove(k).unwrap();
        }

        // Root must be unchanged and equal a fresh rebuild of the same data.
        assert_eq!(smt.root_hash(), root);
        let mut fresh = SmtCalc::new();
        for i in 0u32..200 {
            fresh
                .insert(&i.to_be_bytes(), &(i * 11).to_be_bytes())
                .unwrap();
        }
        assert_eq!(fresh.root_hash(), root);

        // All original entries must still be present.
        for i in 0u32..200 {
            assert_eq!(
                smt.get(&i.to_be_bytes()).unwrap(),
                Some((i * 11).to_be_bytes().to_vec())
            );
        }

        // White-box: the no-op removes must not have discarded the
        // Cached status of the (already-committed) root — a no-op
        // remove that unconditionally reconstructs via `compact` would
        // leave the root `InMemory` again, forcing a full ancestor
        // re-hash on the next `root_hash()` call.
        assert!(smt.root.hash().is_some());
    }

    #[test]
    fn test_smt_root_hash_empty() {
        let smt = SmtCalc::new();
        let h = smt.root_hash();
        assert_eq!(h, [0u8; 32]); // EMPTY_HASH
    }

    #[test]
    fn test_smt_root_hash_deterministic() {
        let mut a = SmtCalc::new();
        a.insert(b"x", b"1").unwrap();
        a.insert(b"y", b"2").unwrap();

        let mut b = SmtCalc::new();
        b.insert(b"y", b"2").unwrap();
        b.insert(b"x", b"1").unwrap();

        assert_eq!(a.root_hash(), b.root_hash());
    }

    #[test]
    fn test_smt_root_hash_idempotent() {
        let mut smt = SmtCalc::new();
        smt.insert(b"k", b"v").unwrap();
        let h1 = smt.root_hash();
        let h2 = smt.root_hash();
        assert_eq!(h1, h2);
    }

    #[test]
    fn test_smt_insert_after_commit() {
        let mut smt = SmtCalc::new();
        smt.insert(b"a", b"1").unwrap();
        let h1 = smt.root_hash();

        smt.insert(b"b", b"2").unwrap();
        let h2 = smt.root_hash();
        assert_ne!(h1, h2);

        assert_eq!(smt.get(b"a").unwrap(), Some(b"1".to_vec()));
        assert_eq!(smt.get(b"b").unwrap(), Some(b"2".to_vec()));
    }

    #[test]
    fn test_smt_remove_after_commit() {
        let mut smt = SmtCalc::new();
        smt.insert(b"a", b"1").unwrap();
        smt.insert(b"b", b"2").unwrap();
        let _ = smt.root_hash();

        smt.remove(b"a").unwrap();
        assert_eq!(smt.get(b"a").unwrap(), None);
        assert_eq!(smt.get(b"b").unwrap(), Some(b"2".to_vec()));
    }

    #[test]
    fn test_smt_batch_update() {
        let mut smt = SmtCalc::new();
        smt.batch_update(&[
            (b"a".as_ref(), Some(b"1".as_ref())),
            (b"b".as_ref(), Some(b"2".as_ref())),
            (b"c".as_ref(), Some(b"3".as_ref())),
        ])
        .unwrap();

        assert_eq!(smt.get(b"a").unwrap(), Some(b"1".to_vec()));
        assert_eq!(smt.get(b"b").unwrap(), Some(b"2".to_vec()));
        assert_eq!(smt.get(b"c").unwrap(), Some(b"3".to_vec()));

        smt.batch_update(&[(b"a".as_ref(), None), (b"d".as_ref(), Some(b"4".as_ref()))])
            .unwrap();

        assert_eq!(smt.get(b"a").unwrap(), None);
        assert_eq!(smt.get(b"d").unwrap(), Some(b"4".to_vec()));
    }

    #[test]
    fn test_smt_many_keys() {
        let mut smt = SmtCalc::new();
        for i in 0u32..200 {
            smt.insert(&i.to_be_bytes(), &i.to_be_bytes()).unwrap();
        }
        for i in 0u32..200 {
            assert_eq!(
                smt.get(&i.to_be_bytes()).unwrap(),
                Some(i.to_be_bytes().to_vec()),
                "key {} missing",
                i
            );
        }
        let h1 = smt.root_hash();

        // Remove half.
        for i in 0u32..100 {
            smt.remove(&i.to_be_bytes()).unwrap();
        }
        for i in 0u32..100 {
            assert_eq!(smt.get(&i.to_be_bytes()).unwrap(), None);
        }
        for i in 100u32..200 {
            assert_eq!(
                smt.get(&i.to_be_bytes()).unwrap(),
                Some(i.to_be_bytes().to_vec())
            );
        }
        let h2 = smt.root_hash();
        assert_ne!(h1, h2);
    }

    #[test]
    fn test_smt_from_entries() {
        let entries: Vec<(Vec<u8>, Vec<u8>)> = (0u32..50)
            .map(|i| (i.to_be_bytes().to_vec(), i.to_be_bytes().to_vec()))
            .collect();
        let smt = SmtCalc::from_entries(entries.iter().map(|(k, v)| (k, v))).unwrap();
        for (k, v) in &entries {
            assert_eq!(smt.get(k).unwrap(), Some(v.clone()));
        }
        let h = smt.root_hash();
        assert_ne!(h, [0u8; 32]);
    }

    // =================================================================
    // Proof tests
    // =================================================================

    #[test]
    fn test_smt_proof_membership() {
        let mut smt = SmtCalc::new();
        smt.insert(b"alpha", b"A").unwrap();
        smt.insert(b"beta", b"B").unwrap();
        let root32 = smt.root_hash();

        // Membership proof for "alpha".
        let proof = smt.prove(b"alpha").unwrap();
        assert_eq!(proof.value(), Some(b"A".as_ref()));
        assert!(SmtCalc::verify_proof(&root32, b"alpha", &proof).unwrap());
        assert!(!SmtCalc::verify_proof(&root32, b"beta", &proof).unwrap());

        // Membership proof for "beta".
        let proof = smt.prove(b"beta").unwrap();
        assert_eq!(proof.value(), Some(b"B".as_ref()));
        assert!(SmtCalc::verify_proof(&root32, b"beta", &proof).unwrap());
    }

    #[test]
    fn test_smt_proof_nonmembership_empty() {
        let mut smt = SmtCalc::new();
        smt.insert(b"alpha", b"A").unwrap();
        let root32 = smt.root_hash();

        // Non-membership proof for a key that doesn't exist.
        let proof = smt.prove(b"missing").unwrap();
        assert_eq!(proof.value(), None);
        assert!(SmtCalc::verify_proof(&root32, b"missing", &proof).unwrap());
    }

    #[test]
    fn test_smt_proof_nonmembership_divergent() {
        // Insert many keys so we get internal nodes with compressed paths,
        // then prove non-membership of a key that diverges within a
        // compressed prefix.
        let mut smt = SmtCalc::new();
        for i in 0u32..20 {
            smt.insert(&i.to_be_bytes(), &i.to_be_bytes()).unwrap();
        }
        let root32 = smt.root_hash();

        let proof = smt.prove(b"nonexistent_key").unwrap();
        assert_eq!(proof.value(), None);
        assert!(SmtCalc::verify_proof(&root32, b"nonexistent_key", &proof).unwrap());
    }

    #[test]
    fn test_smt_proof_wrong_root_fails() {
        let mut smt = SmtCalc::new();
        smt.insert(b"key", b"val").unwrap();
        let _ = smt.root_hash();
        let proof = smt.prove(b"key").unwrap();

        let wrong_root = [0xFFu8; 32];
        assert!(!SmtCalc::verify_proof(&wrong_root, b"key", &proof).unwrap());
    }

    #[test]
    fn test_smt_proof_tampered_value_fails() {
        let mut smt = SmtCalc::new();
        smt.insert(b"key", b"val").unwrap();
        let root32 = smt.root_hash();

        let mut proof = smt.prove(b"key").unwrap();
        let (kh, _) = proof.leaf.take().unwrap();
        proof.leaf = Some((kh, b"tampered".to_vec()));
        assert!(!SmtCalc::verify_proof(&root32, b"key", &proof).unwrap());
    }

    /// Appending an extra EMPTY sibling relocates the leaf one level
    /// deeper — depth is bound by the sibling fold, so this must fail.
    #[test]
    fn test_smt_proof_depth_extension_fails() {
        let mut smt = SmtCalc::new();
        smt.insert(b"alpha", b"A").unwrap();
        smt.insert(b"beta", b"B").unwrap();
        let root32 = smt.root_hash();

        let mut proof = smt.prove(b"alpha").unwrap();
        assert!(SmtCalc::verify_proof(&root32, b"alpha", &proof).unwrap());

        proof.siblings.push([0u8; 32]);
        assert!(!SmtCalc::verify_proof(&root32, b"alpha", &proof).unwrap());
    }

    /// Truncating the sibling list (claiming a shallower position)
    /// must fail for the same reason.
    #[test]
    fn test_smt_proof_sibling_truncation_fails() {
        let mut smt = SmtCalc::new();
        for i in 0u32..20 {
            smt.insert(&i.to_be_bytes(), &i.to_be_bytes()).unwrap();
        }
        let root32 = smt.root_hash();

        let mut proof = smt.prove(&3u32.to_be_bytes()).unwrap();
        assert!(!proof.siblings.is_empty());
        assert!(SmtCalc::verify_proof(&root32, &3u32.to_be_bytes(), &proof).unwrap());

        proof.siblings.pop();
        assert!(!SmtCalc::verify_proof(&root32, &3u32.to_be_bytes(), &proof).unwrap());
    }

    /// A conflicting-leaf non-membership proof must carry a leaf whose
    /// key hash shares every path bit above the terminal subtree with
    /// the queried key; substituting an unrelated leaf must fail fast.
    #[test]
    fn test_smt_proof_conflicting_leaf_prefix_check() {
        let mut smt = SmtCalc::new();
        smt.insert(b"alpha", b"A").unwrap();
        smt.insert(b"beta", b"B").unwrap();
        smt.insert(b"gamma", b"C").unwrap();
        let root32 = smt.root_hash();

        // Find an absent key whose proof terminates at a conflicting
        // leaf (leaf present but different key hash).
        let mut conflict_proof = None;
        for i in 0u32..1000 {
            let key = i.to_be_bytes();
            let proof = smt.prove(&key).unwrap();
            if let Some((kh, _)) = &proof.leaf
                && *kh != proof.key_hash
            {
                conflict_proof = Some((key, proof));
                break;
            }
        }
        let (key, mut proof) =
            conflict_proof.expect("no conflicting-leaf proof found in 1000 probes");
        assert_eq!(proof.value(), None);
        assert!(SmtCalc::verify_proof(&root32, &key, &proof).unwrap());

        // Replace the conflicting leaf with one whose key hash does not
        // share the required prefix: the verifier must reject it before
        // any hashing (prefix consistency check).
        let (_, val) = proof.leaf.take().unwrap();
        let mut foreign_kh = proof.key_hash;
        foreign_kh[0] ^= 0x80; // diverges at bit 0
        proof.leaf = Some((foreign_kh, val));
        if !proof.siblings.is_empty() {
            assert!(!SmtCalc::verify_proof(&root32, &key, &proof).unwrap());
        }
    }

    /// Proofs must be compact — O(log N) siblings, not 256.
    #[test]
    fn test_smt_proof_is_compact() {
        let mut smt = SmtCalc::new();
        for i in 0u32..100 {
            smt.insert(&i.to_be_bytes(), &i.to_be_bytes()).unwrap();
        }
        let _ = smt.root_hash();

        for i in 0u32..100 {
            let proof = smt.prove(&i.to_be_bytes()).unwrap();
            assert!(
                proof.siblings.len() <= 64,
                "proof for key {} has {} siblings — expected O(log N)",
                i,
                proof.siblings.len()
            );
        }
    }

    #[test]
    fn test_smt_proof_single_key() {
        let mut smt = SmtCalc::new();
        smt.insert(b"only", b"one").unwrap();
        let root32 = smt.root_hash();

        let proof = smt.prove(b"only").unwrap();
        assert!(SmtCalc::verify_proof(&root32, b"only", &proof).unwrap());

        let proof = smt.prove(b"other").unwrap();
        assert_eq!(proof.value(), None);
        assert!(SmtCalc::verify_proof(&root32, b"other", &proof).unwrap());
    }

    #[test]
    fn test_smt_proof_many_keys() {
        let mut smt = SmtCalc::new();
        let n = 50u32;
        for i in 0..n {
            smt.insert(&i.to_be_bytes(), &i.to_be_bytes()).unwrap();
        }
        let root32 = smt.root_hash();

        // Verify membership for all inserted keys.
        for i in 0..n {
            let proof = smt.prove(&i.to_be_bytes()).unwrap();
            assert_eq!(proof.value(), Some(i.to_be_bytes().as_ref()));
            assert!(
                SmtCalc::verify_proof(&root32, &i.to_be_bytes(), &proof).unwrap(),
                "membership proof failed for key {}",
                i
            );
        }

        // Verify non-membership for keys not inserted.
        for i in n..n + 20 {
            let proof = smt.prove(&i.to_be_bytes()).unwrap();
            assert_eq!(proof.value(), None);
            assert!(
                SmtCalc::verify_proof(&root32, &i.to_be_bytes(), &proof).unwrap(),
                "non-membership proof failed for key {}",
                i
            );
        }
    }

    #[test]
    fn test_smt_proof_after_remove() {
        let mut smt = SmtCalc::new();
        smt.insert(b"a", b"1").unwrap();
        smt.insert(b"b", b"2").unwrap();
        smt.remove(b"a").unwrap();

        let root32 = smt.root_hash();

        let proof_a = smt.prove(b"a").unwrap();
        assert_eq!(proof_a.value(), None);
        assert!(SmtCalc::verify_proof(&root32, b"a", &proof_a).unwrap());

        let proof_b = smt.prove(b"b").unwrap();
        assert_eq!(proof_b.value(), Some(b"2".as_ref()));
        assert!(SmtCalc::verify_proof(&root32, b"b", &proof_b).unwrap());
    }

    #[test]
    fn test_smt_proof_empty_tree() {
        let smt = SmtCalc::new();
        let root32 = smt.root_hash();

        let proof = smt.prove(b"anything").unwrap();
        assert_eq!(proof.value(), None);
        assert!(SmtCalc::verify_proof(&root32, b"anything", &proof).unwrap());
    }

    // =================================================================
    // Cache tests
    // =================================================================

    #[test]
    fn test_smt_cache_roundtrip() {
        let dir = super::scratch_cache_dir();
        let cache_id = 1008;

        let mut smt = SmtCalc::new();
        for i in 0u32..30 {
            smt.insert(&i.to_be_bytes(), &i.to_be_bytes()).unwrap();
        }
        let h1 = smt.root_hash();
        smt.save_cache(&dir, cache_id, 42).unwrap();

        let (loaded, tag, h2) = SmtCalc::load_cache(&dir, cache_id).unwrap();
        assert_eq!(tag, 42);
        assert_eq!(h1, h2);

        for i in 0u32..30 {
            assert_eq!(
                loaded.get(&i.to_be_bytes()).unwrap(),
                Some(i.to_be_bytes().to_vec())
            );
        }
        let h3 = loaded.root_hash();
        assert_eq!(h1, h3);
    }

    #[test]
    fn test_smt_cache_corrupted() {
        let dir = super::scratch_cache_dir();
        let cache_id = 1009;
        let path = dir.join(format!("smt_cache_{cache_id}.bin"));

        let mut smt = SmtCalc::new();
        smt.insert(b"k", b"v").unwrap();
        smt.save_cache(&dir, cache_id, 1).unwrap();

        // Corrupt a byte in the middle.
        let mut data = fs::read(&path).unwrap();
        if data.len() > 10 {
            data[10] ^= 0xFF;
        }
        fs::write(&path, &data).unwrap();

        assert!(SmtCalc::load_cache(&dir, cache_id).is_err());
    }

    #[test]
    fn test_smt_cache_incremental() {
        let dir = super::scratch_cache_dir();
        let cache_id = 1010;

        let mut smt = SmtCalc::new();
        smt.insert(b"a", b"1").unwrap();
        smt.insert(b"b", b"2").unwrap();
        smt.save_cache(&dir, cache_id, 10).unwrap();

        let (mut loaded, _, _) = SmtCalc::load_cache(&dir, cache_id).unwrap();
        loaded.insert(b"c", b"3").unwrap();
        let h = loaded.root_hash();

        // Build the same from scratch.
        let mut fresh = SmtCalc::new();
        fresh.insert(b"a", b"1").unwrap();
        fresh.insert(b"b", b"2").unwrap();
        fresh.insert(b"c", b"3").unwrap();
        assert_eq!(fresh.root_hash(), h);
    }
}

// =========================================================================
// MPT proof tests
// =========================================================================

#[cfg(test)]
mod mpt_proof_tests {
    use crate::trie::MptCalc;

    #[test]
    fn test_mpt_proof_membership_single() {
        let mut trie = MptCalc::new();
        trie.insert(b"hello", b"world").unwrap();
        let root_hash = trie.root_hash();

        let proof = trie.prove(b"hello").unwrap();
        assert_eq!(proof.value, Some(b"world".to_vec()));
        assert!(MptCalc::verify_proof(&root_hash, b"hello", &proof).unwrap());
    }

    #[test]
    fn test_mpt_proof_membership_multiple() {
        let mut trie = MptCalc::new();
        trie.insert(b"alpha", b"1").unwrap();
        trie.insert(b"beta", b"2").unwrap();
        trie.insert(b"gamma", b"3").unwrap();
        let root_hash = trie.root_hash();

        for (key, val) in [
            (&b"alpha"[..], &b"1"[..]),
            (&b"beta"[..], &b"2"[..]),
            (&b"gamma"[..], &b"3"[..]),
        ] {
            let proof = trie.prove(key).unwrap();
            assert_eq!(proof.value.as_deref(), Some(val));
            assert!(MptCalc::verify_proof(&root_hash, key, &proof).unwrap());
        }
    }

    #[test]
    fn test_mpt_proof_prefix_keys() {
        let mut trie = MptCalc::new();
        trie.insert(b"ab", b"v1").unwrap();
        trie.insert(b"abc", b"v2").unwrap();
        trie.insert(b"abcd", b"v3").unwrap();
        let root_hash = trie.root_hash();

        for (key, val) in [
            (&b"ab"[..], &b"v1"[..]),
            (&b"abc"[..], &b"v2"[..]),
            (&b"abcd"[..], &b"v3"[..]),
        ] {
            let proof = trie.prove(key).unwrap();
            assert_eq!(proof.value.as_deref(), Some(val));
            assert!(MptCalc::verify_proof(&root_hash, key, &proof).unwrap());
        }
    }

    /// Non-membership where the queried key's nibble path diverges in the
    /// MIDDLE of an Extension node's compressed path (not at a Branch).
    ///
    /// `0x1234` / `0x1235` share nibbles `[1,2,3]` → Extension([1,2,3]) →
    /// Branch{4,5}. The absent key `0x1934` departs at the Extension's
    /// second nibble.
    #[test]
    fn test_mpt_proof_nonmembership_diverges_inside_extension() {
        let mut trie = MptCalc::new();
        trie.insert(&[0x12, 0x34], b"a").unwrap();
        trie.insert(&[0x12, 0x35], b"b").unwrap();
        let root_hash = trie.root_hash();

        for absent in [
            &[0x19u8, 0x34][..],       // diverges at the Extension's 2nd nibble
            &[0x12u8, 0x44][..],       // diverges at the Extension's last nibble
            &[0x12u8, 0x34, 0x56][..], // walks past a leaf
        ] {
            let proof = trie.prove(absent).unwrap();
            assert_eq!(proof.value, None, "key {absent:02x?} must be absent");
            assert!(
                MptCalc::verify_proof(&root_hash, absent, &proof).unwrap(),
                "non-membership proof for {absent:02x?} must verify"
            );
        }

        // Present keys still prove correctly against the same root.
        for (key, val) in [(&[0x12u8, 0x34][..], &b"a"[..]), (&[0x12, 0x35], b"b")] {
            let proof = trie.prove(key).unwrap();
            assert_eq!(proof.value.as_deref(), Some(val));
            assert!(MptCalc::verify_proof(&root_hash, key, &proof).unwrap());
        }
    }

    /// Proof path traversing an Extension→Branch→Extension→Branch chain.
    ///
    /// Keys `0x11111111` / `0x11111122` / `0x11221111` share nibbles
    /// `[1,1]` (outer Extension), split at a Branch (1 vs 2), and the
    /// first two then share `[1,1,1]` again (inner Extension) before a
    /// second Branch splits them.
    #[test]
    fn test_mpt_proof_extension_branch_extension_chain() {
        let mut trie = MptCalc::new();
        let keys: [&[u8]; 3] = [
            &[0x11, 0x11, 0x11, 0x11],
            &[0x11, 0x11, 0x11, 0x22],
            &[0x11, 0x22, 0x11, 0x11],
        ];
        for (i, key) in keys.iter().enumerate() {
            trie.insert(key, &[i as u8]).unwrap();
        }
        let root_hash = trie.root_hash();

        // Membership through the full chain.
        for (i, key) in keys.iter().enumerate() {
            let proof = trie.prove(key).unwrap();
            assert_eq!(proof.value, Some(vec![i as u8]));
            assert!(MptCalc::verify_proof(&root_hash, key, &proof).unwrap());
        }

        // Non-membership diverging inside the INNER extension: shares
        // [1,1] + branch slot 1 + inner nibbles [1,1] then departs (9).
        let absent: &[u8] = &[0x11, 0x11, 0x19, 0x11];
        let proof = trie.prove(absent).unwrap();
        assert_eq!(proof.value, None);
        assert!(MptCalc::verify_proof(&root_hash, absent, &proof).unwrap());

        // A tampered value must not verify anywhere along the chain.
        let mut bad = trie.prove(keys[0]).unwrap();
        bad.value = Some(vec![0xFF]);
        assert!(!MptCalc::verify_proof(&root_hash, keys[0], &bad).unwrap_or(false));
    }

    #[test]
    fn test_mpt_proof_nonmembership_empty_trie() {
        let trie = MptCalc::new();
        let proof = trie.prove(b"anything").unwrap();
        assert_eq!(proof.value, None);
        let root_hash = [0u8; 32];
        assert!(MptCalc::verify_proof(&root_hash, b"anything", &proof).unwrap());
    }

    #[test]
    fn test_mpt_proof_nonmembership_missing_key() {
        let mut trie = MptCalc::new();
        trie.insert(b"present", b"yes").unwrap();
        let root_hash = trie.root_hash();

        let proof = trie.prove(b"absent").unwrap();
        assert_eq!(proof.value, None);
        assert!(MptCalc::verify_proof(&root_hash, b"absent", &proof).unwrap());
    }

    #[test]
    fn test_mpt_proof_wrong_root_fails() {
        let mut trie = MptCalc::new();
        trie.insert(b"key", b"value").unwrap();
        let _root = trie.root_hash();

        let proof = trie.prove(b"key").unwrap();
        let wrong_root = [0xFFu8; 32];
        assert!(!MptCalc::verify_proof(&wrong_root, b"key", &proof).unwrap());
    }

    #[test]
    fn test_mpt_proof_tampered_value_fails() {
        let mut trie = MptCalc::new();
        trie.insert(b"key", b"value").unwrap();
        let root_hash = trie.root_hash();

        let mut proof = trie.prove(b"key").unwrap();
        // Tamper with the claimed value
        proof.value = Some(b"tampered".to_vec());
        assert!(!MptCalc::verify_proof(&root_hash, b"key", &proof).unwrap());
    }

    #[test]
    fn test_mpt_proof_tampered_node_fails() {
        let mut trie = MptCalc::new();
        trie.insert(b"key", b"value").unwrap();
        let root_hash = trie.root_hash();

        let mut proof = trie.prove(b"key").unwrap();
        // Corrupt a byte in the first node
        if let Some(first) = proof.nodes.first_mut()
            && let Some(last) = first.last_mut()
        {
            *last ^= 0xFF;
        }
        assert!(!MptCalc::verify_proof(&root_hash, b"key", &proof).unwrap());
    }

    #[test]
    fn test_mpt_proof_after_remove() {
        let mut trie = MptCalc::new();
        trie.insert(b"a", b"1").unwrap();
        trie.insert(b"b", b"2").unwrap();
        trie.remove(b"a").unwrap();
        let root_hash = trie.root_hash();

        // "a" should be non-membership
        let proof_a = trie.prove(b"a").unwrap();
        assert_eq!(proof_a.value, None);
        assert!(MptCalc::verify_proof(&root_hash, b"a", &proof_a).unwrap());

        // "b" should be membership
        let proof_b = trie.prove(b"b").unwrap();
        assert_eq!(proof_b.value, Some(b"2".to_vec()));
        assert!(MptCalc::verify_proof(&root_hash, b"b", &proof_b).unwrap());
    }

    #[test]
    fn test_mpt_proof_after_update() {
        let mut trie = MptCalc::new();
        trie.insert(b"key", b"v1").unwrap();
        trie.insert(b"key", b"v2").unwrap();
        let root_hash = trie.root_hash();

        let proof = trie.prove(b"key").unwrap();
        assert_eq!(proof.value, Some(b"v2".to_vec()));
        assert!(MptCalc::verify_proof(&root_hash, b"key", &proof).unwrap());
    }

    #[test]
    fn test_mpt_proof_many_keys() {
        let mut trie = MptCalc::new();
        let keys: Vec<Vec<u8>> = (0u32..50).map(|i| i.to_be_bytes().to_vec()).collect();
        for (i, key) in keys.iter().enumerate() {
            trie.insert(key, format!("val{i}").as_bytes()).unwrap();
        }
        let root_hash = trie.root_hash();

        // Verify membership for all inserted keys
        for (i, key) in keys.iter().enumerate() {
            let proof = trie.prove(key).unwrap();
            assert_eq!(
                proof.value.as_deref(),
                Some(format!("val{i}").as_bytes()),
                "membership failed for key {i}"
            );
            assert!(
                MptCalc::verify_proof(&root_hash, key, &proof).unwrap(),
                "verification failed for key {i}"
            );
        }

        // Verify non-membership for keys not inserted
        for i in 50u32..55 {
            let key = i.to_be_bytes();
            let proof = trie.prove(&key).unwrap();
            assert_eq!(proof.value, None, "should be non-member for key {i}");
            assert!(
                MptCalc::verify_proof(&root_hash, &key, &proof).unwrap(),
                "non-membership verification failed for key {i}"
            );
        }
    }

    #[test]
    fn test_mpt_proof_wrong_key_fails() {
        let mut trie = MptCalc::new();
        trie.insert(b"real_key", b"value").unwrap();
        let root_hash = trie.root_hash();

        let proof = trie.prove(b"real_key").unwrap();
        // Proof is valid for "real_key" but must fail for a different key
        assert!(MptCalc::verify_proof(&root_hash, b"real_key", &proof).unwrap());
        assert!(!MptCalc::verify_proof(&root_hash, b"wrong_key", &proof).unwrap());
    }

    #[test]
    fn test_mpt_proof_rejects_unconsumed_trailing_nodes() {
        let empty = MptCalc::new();
        let mut empty_proof = empty.prove(b"missing").unwrap();
        empty_proof.nodes.push(b"extra-unauthenticated".to_vec());
        assert!(!MptCalc::verify_proof(&[0u8; 32], b"missing", &empty_proof).unwrap());

        let mut trie = MptCalc::new();
        trie.insert(&[0x12, 0x34], b"a").unwrap();
        trie.insert(&[0x12, 0x35], b"b").unwrap();
        trie.insert(&[0x12], b"branch_val").unwrap();
        let root_hash: [u8; 32] = trie.root_hash();

        for key in [
            &[0x12u8, 0x34][..],       // Leaf membership
            &[0x12u8, 0x34, 0x99][..], // Leaf mismatch non-membership
            &[0x19u8, 0x34][..],       // Extension divergence non-membership
            &[0x12u8][..],             // Branch value membership
            &[0x12u8, 0x99][..],       // Branch empty-slot non-membership
        ] {
            let mut proof = trie.prove(key).unwrap();
            assert!(MptCalc::verify_proof(&root_hash, key, &proof).unwrap());
            proof.nodes.push(b"trailing-garbage".to_vec());
            assert!(
                !MptCalc::verify_proof(&root_hash, key, &proof).unwrap(),
                "trailing proof nodes must be rejected for key {key:02x?}"
            );
        }
    }

    #[test]
    fn test_mpt_proof_rejects_noncanonical_encodings_and_shapes() {
        use crate::trie::{
            MAX_MPT_KEY_LEN, MptProof,
            nibbles::Nibbles,
            node::{Node, NodeCodec, NodeHandle},
        };
        use sha3::{Digest, Keccak256};

        let hash_of = |bytes: &[u8]| -> [u8; 32] { Keccak256::digest(bytes).into() };

        // 1. Hashed Null root (`Keccak256([0x00])`) is never a valid MPT root.
        let null_bytes = vec![0x00];
        let null_root = hash_of(&null_bytes);
        let null_proof = MptProof {
            key: b"k".to_vec(),
            value: None,
            nodes: vec![null_bytes],
        };
        assert!(MptCalc::verify_proof(&null_root, b"k", &null_proof).is_err());

        // 2. 10-byte overflowing varint (2^64 + 2 nibbles) and overlong varint.
        let overflowing = vec![
            0x01, 0x82, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x02, 0x12,
            0x01, b'v',
        ];
        let over_root = hash_of(&overflowing);
        let over_proof = MptProof {
            key: vec![0x12],
            value: Some(b"v".to_vec()),
            nodes: vec![overflowing],
        };
        assert!(MptCalc::verify_proof(&over_root, &[0x12], &over_proof).is_err());

        let overlong = vec![0x01, 0x80, 0x00, 0x00];
        let overlong_root = hash_of(&overlong);
        let overlong_proof = MptProof {
            key: vec![],
            value: Some(vec![]),
            nodes: vec![overlong],
        };
        assert!(MptCalc::verify_proof(&overlong_root, b"", &overlong_proof).is_err());

        // 3. Odd-nibble path with non-zero low-nibble padding.
        let bad_pad = vec![0x01, 0x01, 0x1F, 0x01, b'v'];
        let bad_pad_root = hash_of(&bad_pad);
        let bad_pad_proof = MptProof {
            key: b"x".to_vec(),
            value: None,
            nodes: vec![bad_pad],
        };
        assert!(MptCalc::verify_proof(&bad_pad_root, b"x", &bad_pad_proof).is_err());

        // 4. Trailing intra-node bytes (Leaf and Extension).
        let mut leaf_trailing = NodeCodec::encode(&Node::Leaf {
            path: Nibbles::from_raw(b"k"),
            value: b"v".to_vec(),
        });
        leaf_trailing.push(0xAA);
        let lt_root = hash_of(&leaf_trailing);
        let lt_proof = MptProof {
            key: b"k".to_vec(),
            value: Some(b"v".to_vec()),
            nodes: vec![leaf_trailing],
        };
        assert!(MptCalc::verify_proof(&lt_root, b"k", &lt_proof).is_err());

        // 5. Invalid branch value flag (`2`) and degenerate 1-child valueless branch.
        let child_leaf = NodeCodec::encode(&Node::Leaf {
            path: Nibbles::default(),
            value: b"v".to_vec(),
        });
        let child_hash = hash_of(&child_leaf);
        let mut bad_flag = vec![0x03, 0x03, 0x00, 0x02];
        bad_flag.extend_from_slice(&child_hash);
        bad_flag.extend_from_slice(&child_hash);
        let bf_root = hash_of(&bad_flag);
        let bf_proof = MptProof {
            key: vec![0x90],
            value: None,
            nodes: vec![bad_flag],
        };
        assert!(MptCalc::verify_proof(&bf_root, &[0x90], &bf_proof).is_err());

        let mut one_child_branch = vec![0x03, 0x01, 0x00, 0x00];
        one_child_branch.extend_from_slice(&child_hash);
        let ocb_root = hash_of(&one_child_branch);
        let ocb_proof = MptProof {
            key: vec![0x90],
            value: None,
            nodes: vec![one_child_branch],
        };
        assert!(MptCalc::verify_proof(&ocb_root, &[0x90], &ocb_proof).is_err());

        // 6. Empty-path Extension and Extension -> Leaf (non-Branch child).
        let mut empty_ext = vec![0x02, 0x00];
        empty_ext.extend_from_slice(&child_hash);
        let ee_root = hash_of(&empty_ext);
        let ee_proof = MptProof {
            key: b"".to_vec(),
            value: Some(b"v".to_vec()),
            nodes: vec![empty_ext, child_leaf.clone()],
        };
        assert!(MptCalc::verify_proof(&ee_root, b"", &ee_proof).is_err());

        let ext_to_leaf = NodeCodec::encode(&Node::Extension {
            path: Nibbles::from_raw(b"k"),
            child: {
                let leaf = NodeHandle::new(Node::Leaf {
                    path: Nibbles::default(),
                    value: b"v".to_vec(),
                });
                leaf.root_hash();
                leaf
            },
        });
        let etl_root = hash_of(&ext_to_leaf);
        let etl_proof = MptProof {
            key: b"k".to_vec(),
            value: Some(b"v".to_vec()),
            nodes: vec![ext_to_leaf, child_leaf],
        };
        assert!(MptCalc::verify_proof(&etl_root, b"k", &etl_proof).is_err());

        // 7. Oversized path (> 2 * MAX_MPT_KEY_LEN nibbles) rejected, while
        // max-length keys (1024 bytes) and absent keys > 1024 bytes verify.
        let over_key = vec![0xAB; MAX_MPT_KEY_LEN + 1];
        let over_leaf = NodeCodec::encode(&Node::Leaf {
            path: Nibbles::from_raw(&over_key),
            value: b"v".to_vec(),
        });
        let ol_root = hash_of(&over_leaf);
        let ol_proof = MptProof {
            key: over_key.clone(),
            value: Some(b"v".to_vec()),
            nodes: vec![over_leaf],
        };
        assert!(MptCalc::verify_proof(&ol_root, &over_key, &ol_proof).is_err());

        let mut max_trie = MptCalc::new();
        let mut k1 = vec![0xAA; MAX_MPT_KEY_LEN];
        let mut k2 = vec![0xAA; MAX_MPT_KEY_LEN];
        k1[MAX_MPT_KEY_LEN - 1] = 0xA0;
        k2[MAX_MPT_KEY_LEN - 1] = 0xA1;
        max_trie.insert(&k1, b"v1").unwrap();
        max_trie.insert(&k2, b"v2").unwrap();
        let max_root: [u8; 32] = max_trie.root_hash();
        let p_k1 = max_trie.prove(&k1).unwrap();
        assert!(MptCalc::verify_proof(&max_root, &k1, &p_k1).unwrap());
        let p_absent_long = max_trie.prove(&over_key).unwrap();
        assert_eq!(p_absent_long.value(), None);
        assert!(MptCalc::verify_proof(&max_root, &over_key, &p_absent_long).unwrap());
    }
}

mod absence_proof_disclosure {
    use crate::trie::{MptCalc, MptProof, SmtCalc, SmtProof};

    #[test]
    fn smt_conflicting_leaf_discloses_its_value() {
        let mut smt = SmtCalc::new();
        smt.insert(b"alpha", b"SECRET-A").unwrap();
        smt.insert(b"beta", b"SECRET-B").unwrap();
        let root = smt.root_hash();

        let mut conflict = None;
        for i in 0u32..1000 {
            let key = i.to_be_bytes();
            let proof = smt.prove(&key).unwrap();
            if let Some((kh, _)) = &proof.leaf
                && *kh != proof.key_hash
            {
                conflict = Some((key, proof));
                break;
            }
        }
        let (key, proof) = conflict.expect("no conflicting-leaf proof found");
        assert_eq!(proof.value(), None);
        let (_, disclosed) = proof.leaf.clone().unwrap();
        assert!(
            [b"SECRET-A".as_slice(), b"SECRET-B"].contains(&disclosed.as_slice()),
            "the conflict leaf carries another stored value"
        );

        let decoded = SmtProof::from_bytes(&proof.to_bytes().unwrap()).unwrap();
        assert_eq!(decoded.value(), None);
        assert_eq!(
            decoded.leaf.as_ref().map(|(_, value)| value.as_slice()),
            Some(disclosed.as_slice())
        );
        assert!(SmtCalc::verify_proof(&root, &key, &decoded).unwrap());
    }

    #[test]
    fn mpt_conflicting_leaf_discloses_its_value() {
        let mut trie = MptCalc::new();
        trie.insert(b"abcd", b"SECRET-ABCD").unwrap();
        let root = trie.root_hash();

        let absent = b"abce";
        let proof = trie.prove(absent).unwrap();
        assert_eq!(proof.value(), None);
        assert!(
            proof.nodes().iter().any(|node| node
                .windows(b"SECRET-ABCD".len())
                .any(|window| window == b"SECRET-ABCD")),
            "the conflict leaf carries its stored value"
        );

        let decoded = MptProof::from_bytes(&proof.to_bytes().unwrap()).unwrap();
        assert_eq!(decoded.value(), None);
        assert!(MptCalc::verify_proof(&root, absent, &decoded).unwrap());
    }

    #[test]
    fn mpt_branch_on_a_visited_path_discloses_its_value() {
        let mut trie = MptCalc::new();
        trie.insert(b"ab", b"SECRET-AB").unwrap();
        trie.insert(b"abcd", b"SECRET-ABCD").unwrap();
        let root = trie.root_hash();

        let absent = b"abzz";
        let proof = trie.prove(absent).unwrap();
        assert_eq!(proof.value(), None);
        assert!(
            proof.nodes().iter().any(|node| node
                .windows(b"SECRET-AB".len())
                .any(|window| window == b"SECRET-AB")),
            "a visited branch carries the shorter key's stored value"
        );

        let decoded = MptProof::from_bytes(&proof.to_bytes().unwrap()).unwrap();
        assert_eq!(decoded.value(), None);
        assert!(MptCalc::verify_proof(&root, absent, &decoded).unwrap());
    }
}

mod proof_transport_bounds {
    use crate::{
        VsdbError,
        trie::{MAX_MPT_KEY_LEN, MptCalc, MptProof, SmtProof},
    };

    const MAX_MPT_NODES: usize = 2 * MAX_MPT_KEY_LEN + 1;
    const MAX_SMT_SIBLINGS: usize = 256;

    fn mpt_with_nodes(count: usize) -> MptProof {
        MptProof {
            key: b"key".to_vec(),
            value: None,
            nodes: vec![Vec::new(); count],
        }
    }

    fn smt_with_siblings(count: usize) -> SmtProof {
        SmtProof {
            key_hash: [0; 32],
            leaf: None,
            siblings: vec![[0; 32]; count],
        }
    }

    #[test]
    fn mpt_node_count_is_bounded_through_both_decoders() {
        let at_limit = mpt_with_nodes(MAX_MPT_NODES).to_bytes().unwrap();
        assert_eq!(
            MptProof::from_bytes(&at_limit).unwrap().nodes().len(),
            MAX_MPT_NODES
        );
        assert_eq!(
            postcard::from_bytes::<MptProof>(&at_limit)
                .unwrap()
                .nodes()
                .len(),
            MAX_MPT_NODES
        );

        let over = mpt_with_nodes(MAX_MPT_NODES + 1).to_bytes().unwrap();
        assert!(matches!(
            MptProof::from_bytes(&over),
            Err(VsdbError::Encoding(_))
        ));
        assert!(postcard::from_bytes::<MptProof>(&over).is_err());
    }

    #[test]
    fn smt_sibling_count_is_bounded_through_both_decoders() {
        let at_limit = smt_with_siblings(MAX_SMT_SIBLINGS).to_bytes().unwrap();
        assert_eq!(
            SmtProof::from_bytes(&at_limit).unwrap().siblings.len(),
            MAX_SMT_SIBLINGS
        );
        assert_eq!(
            postcard::from_bytes::<SmtProof>(&at_limit)
                .unwrap()
                .siblings
                .len(),
            MAX_SMT_SIBLINGS
        );

        let over = smt_with_siblings(MAX_SMT_SIBLINGS + 1).to_bytes().unwrap();
        assert!(matches!(
            SmtProof::from_bytes(&over),
            Err(VsdbError::Encoding(_))
        ));
        assert!(postcard::from_bytes::<SmtProof>(&over).is_err());
    }

    #[test]
    fn mpt_absence_proof_for_an_over_limit_key_round_trips() {
        let mut trie = MptCalc::new();
        let mut k1 = vec![0xAA; MAX_MPT_KEY_LEN];
        let mut k2 = vec![0xAA; MAX_MPT_KEY_LEN];
        k1[MAX_MPT_KEY_LEN - 1] = 0xA0;
        k2[MAX_MPT_KEY_LEN - 1] = 0xA1;
        trie.insert(&k1, b"v1").unwrap();
        trie.insert(&k2, b"v2").unwrap();
        let root = trie.root_hash();

        let absent = vec![0xAB; MAX_MPT_KEY_LEN + 1];
        assert_eq!(absent.len(), 1_025);
        let proof = trie.prove(&absent).unwrap();
        assert_eq!(proof.value(), None);
        let decoded = MptProof::from_bytes(&proof.to_bytes().unwrap()).unwrap();
        assert_eq!(decoded.key(), absent.as_slice());
        assert!(MptCalc::verify_proof(&root, &absent, &decoded).unwrap());
    }
}

mod mpt_stack_tests {
    use crate::trie::{MAX_MPT_KEY_LEN, MptCalc};
    use std::thread;

    #[test]
    fn mpt_full_key_depth_lifecycle_on_worker_stack() {
        thread::Builder::new()
            .stack_size(2 * 1024 * 1024)
            .spawn(|| {
                let mut trie = MptCalc::new();
                for n in 1..=MAX_MPT_KEY_LEN {
                    trie.insert(&vec![0; n], b"x").unwrap();
                }
                // Clone both unhashed and hashed trees at the full supported depth.
                let copy = trie.clone();
                let root = trie.root_hash();
                // The full-depth root was independently reproduced with v18.0.3.
                assert_eq!(root, ROOT_FIXTURE);
                assert_eq!(copy.root_hash(), root);
                drop(copy);
                drop(trie.clone());

                let key = vec![0; MAX_MPT_KEY_LEN];
                assert_eq!(trie.get(&key).unwrap().as_deref(), Some(b"x".as_slice()));
                let proof = trie.prove(&key).unwrap();
                let root_array = &root;
                assert!(MptCalc::verify_proof(root_array, &key, &proof).unwrap());
                let mut absent = key.clone();
                *absent.last_mut().unwrap() = 1;
                let proof = trie.prove(&absent).unwrap();
                assert_eq!(proof.value(), None);
                assert!(MptCalc::verify_proof(root_array, &absent, &proof).unwrap());
                trie.remove(&absent).unwrap();
                // A no-op removal keeps cached hashes ready for proof generation.
                assert!(trie.prove(&key).is_ok());
                assert_eq!(trie.root_hash(), root);

                let dir = super::scratch_cache_dir();
                trie.save_cache(&dir, 1, 7).unwrap();
                let (mut loaded, tag, hash) = MptCalc::load_cache(&dir, 1).unwrap();
                assert_eq!(tag, 7);
                assert_eq!(hash, root);
                let path = dir.join("mpt_cache_1.bin");
                let file = std::fs::OpenOptions::new().write(true).open(path).unwrap();
                file.set_len(file.metadata().unwrap().len() - 34).unwrap();
                assert!(MptCalc::load_cache(&dir, 1).is_err());
                loaded.insert(&key, b"changed").unwrap();
                loaded.remove(&vec![0; MAX_MPT_KEY_LEN / 2]).unwrap();
                let reference = MptCalc::from_entries(
                    (1..=MAX_MPT_KEY_LEN)
                        .filter(|&n| n != MAX_MPT_KEY_LEN / 2)
                        .map(|n| {
                            (
                                vec![0; n],
                                if n == MAX_MPT_KEY_LEN {
                                    b"changed".as_slice()
                                } else {
                                    b"x".as_slice()
                                },
                            )
                        }),
                )
                .unwrap();
                assert_eq!(loaded.root_hash(), reference.root_hash());
                for n in (1..=MAX_MPT_KEY_LEN).rev() {
                    loaded.remove(&vec![0; n]).unwrap();
                }
                assert_eq!(loaded.root_hash(), [0; 32]);
                assert_eq!(loaded.get(&key).unwrap(), None);
            })
            .unwrap()
            .join()
            .unwrap();
    }

    const ROOT_FIXTURE: [u8; 32] = [
        130, 151, 203, 199, 90, 252, 122, 210, 142, 178, 103, 81, 50, 196, 96, 44, 80,
        161, 82, 79, 186, 168, 188, 218, 238, 156, 42, 95, 195, 88, 239, 235,
    ];
}

mod dirty_sync_tests {
    use crate::{
        trie::{MptCalc, SmtCalc, VerMapWithProof},
        versioned::store::RETIRED,
    };

    #[test]
    fn repeated_dirty_roots_do_not_clone_the_trie() {
        let mut proof: VerMapWithProof<u64, Vec<u8>, MptCalc> = VerMapWithProof::new();
        let main = proof.map().main_branch();
        proof.map_mut().insert(main, &1, &vec![0u8; 32]).unwrap();

        // First dirty synchronization applies the overlay.
        proof.merkle_root(main).unwrap();

        let first = proof.merkle_root(main).unwrap();
        let second = proof.merkle_root(main).unwrap();
        assert_eq!(first, second);
        // A new dirty write still resynchronizes correctly.
        proof.map_mut().insert(main, &2, &vec![1u8; 32]).unwrap();
        let third = proof.merkle_root(main).unwrap();
        assert_ne!(first, third);
    }

    #[test]
    fn incremental_working_cursor_adaptive_rebuild_and_clean_flush() {
        let mut proof: VerMapWithProof<u32, Vec<u8>, MptCalc> = VerMapWithProof::new();
        let main = proof.map().main_branch();

        // Seed 1,200 committed keys.
        proof
            .map_mut()
            .bulk_load(main, (0u32..1200).map(|i| (i, vec![(i & 0xff) as u8; 24])))
            .unwrap();
        let c1 = proof.map_mut().commit(main).unwrap();
        let r_c1 = proof.merkle_root(main).unwrap();

        // Sequential uncommitted working edits advance incrementally via working_lease.
        let mut last = r_c1;
        for step in 0u32..40 {
            let k = 10_000 + step;
            proof.map_mut().insert(main, &k, &vec![0x5a; 24]).unwrap();
            let r = proof.merkle_root(main).unwrap();
            assert_ne!(r, last);
            last = r;
        }

        // Verify parity against a fresh rebuild over the current working snapshot.
        let fresh_working =
            MptCalc::from_entries(proof.map().snapshot(main).unwrap().raw_iter())
                .unwrap()
                .root_hash();
        assert_eq!(last, fresh_working);

        // Reverting one key and discarding uncommitted edits return to r_c1.
        proof.map_mut().remove(main, &10_039).unwrap();
        let after_remove = proof.merkle_root(main).unwrap();
        assert_ne!(after_remove, last);
        proof.map_mut().discard(main).unwrap();
        assert_eq!(proof.merkle_root(main).unwrap(), r_c1);

        // Re-dirty main across multiple working steps (creating deferred [0x05]
        // RETIRED markers under the pinned working_lease), then verify flush()/close()
        // drains every RETIRED marker so [0x07] REFS loads cleanly on reopen.
        proof.map_mut().insert(main, &1, &vec![0xaa; 24]).unwrap();
        proof.merkle_root(main).unwrap();
        proof.map_mut().insert(main, &2, &vec![0xbb; 24]).unwrap();
        let dirty_root = proof.merkle_root(main).unwrap();
        proof.map_mut().insert(main, &3, &vec![0xcc; 24]).unwrap();

        // High-churn branch (>50% modified keys) exercises adaptive from_entries fallback.
        let feat = proof.map_mut().create_branch("feat", main).unwrap();
        proof
            .map_mut()
            .bulk_load(
                feat,
                (0u32..1200).map(|i| (i, vec![((i + 7) & 0xff) as u8; 24])),
            )
            .unwrap();
        let c_feat = proof.map_mut().commit(feat).unwrap();
        let r_feat = proof.merkle_root_at_commit(c_feat).unwrap();
        let expected_feat =
            MptCalc::from_entries(proof.map().at(c_feat).unwrap().raw_iter())
                .unwrap()
                .root_hash();
        assert_eq!(r_feat, expected_feat);

        // Re-sync main's dirty state (1, 2, 3), flush, and assert zero [0x05] RETIRED rows!
        let r_main_dirty = proof.merkle_root(main).unwrap();
        assert_ne!(r_main_dirty, dirty_root);
        proof.flush().unwrap();
        assert_eq!(
            proof
                .map()
                .tree
                .nodes
                .range([RETIRED].as_slice()..[RETIRED + 1].as_slice())
                .count(),
            0,
            "flush() must release working_lease and drain [0x05] RETIRED markers"
        );

        let id = proof.save_meta().unwrap();
        proof.close().unwrap();
        let mut reopened: VerMapWithProof<u32, Vec<u8>, MptCalc> =
            VerMapWithProof::from_meta(id).unwrap();
        assert_eq!(reopened.merkle_root_at_commit(c1).unwrap(), r_c1);
        assert_eq!(reopened.merkle_root(main).unwrap(), r_main_dirty);

        // Also check SMT parity over chunked (>4096) streaming diff.
        let mut smt_proof: VerMapWithProof<u32, u32, SmtCalc> = VerMapWithProof::new();
        let sm = smt_proof.map().main_branch();
        smt_proof
            .map_mut()
            .bulk_load(sm, (0u32..12_000).map(|i| (i, i)))
            .unwrap();
        let sc1 = smt_proof.map_mut().commit(sm).unwrap();
        smt_proof.merkle_root_at_commit(sc1).unwrap();
        // Modify 5,000 keys (< 6,000 threshold, > 4,096 chunk size -> 2 streamed chunks).
        smt_proof
            .map_mut()
            .write_batch(sm, (0u32..5_000).map(|i| (i, Some(i + 1_000_000))))
            .unwrap();
        let sc2 = smt_proof.map_mut().commit(sm).unwrap();
        let got_smt = smt_proof.merkle_root_at_commit(sc2).unwrap();
        let want_smt =
            SmtCalc::from_entries(smt_proof.map().at(sc2).unwrap().raw_iter())
                .unwrap()
                .root_hash();
        assert_eq!(got_smt, want_smt);
    }
}

#[test]
fn corrupt_commit_row_does_not_panic_when_a_checkpoint_is_ignored() {
    use super::{Checkpoint, MptCalc, TrieCalc, VerMapWithProof};
    use crate::versioned::store::{COMMIT, row};

    let mut map = crate::VerMap::<u32, u32>::new();
    let branch = map.main_branch();
    map.insert(branch, &1, &10).unwrap();
    let commit = map.commit(branch).unwrap();
    let root = map.get_commit(commit).unwrap().root;
    let trie = MptCalc::from_entries(map.snapshot(branch).unwrap().raw_iter()).unwrap();
    trie.save_checkpoint(
        &map.namespace().system_dir(),
        Checkpoint {
            universe: map.namespace().universe_id(),
            map: map.instance_id(),
            commit: commit.raw(),
            tree_root: root,
        },
    )
    .unwrap();

    // The row stays present so a cache-binding check reaches it, but it can
    // no longer be parsed as the commit the checkpoint names.
    let mut batch = map.tree.nodes.batch();
    batch.insert(row(COMMIT, commit.raw()), b"broken");
    batch.commit().unwrap();

    let mut wrapper = VerMapWithProof::<u32, u32, MptCalc>::from_map(map);
    assert!(wrapper.merkle_root(branch).is_err());
}

#[test]
fn foreign_checkpoint_is_ignored_even_when_commit_numbers_match() {
    use super::{MptCalc, VerMapWithProof};
    let mut a = VerMapWithProof::<u32, u32, MptCalc>::new();
    let mut b = VerMapWithProof::<u32, u32, MptCalc>::new();
    let ab = a.map().main_branch();
    let bb = b.map().main_branch();
    a.map_mut().insert(ab, &1, &10).unwrap();
    b.map_mut().insert(bb, &1, &11).unwrap();
    let ac = a.map_mut().commit(ab).unwrap();
    let bc = b.map_mut().commit(bb).unwrap();
    assert_eq!(ac, bc);
    a.save_cache(ac).unwrap();
    let expected = b.merkle_root_at_commit(bc).unwrap();
    let bid = b.save_meta().unwrap();
    assert!(VerMapWithProof::<u32, u32, super::SmtCalc>::from_meta(bid).is_err());
    let bytes = postcard::to_allocvec(&b).unwrap();
    assert!(bytes.windows(8).any(|w| w == b"VSTYPE04"));
    let from_wire: VerMapWithProof<u32, u32, MptCalc> =
        postcard::from_bytes(&bytes).unwrap();
    assert_eq!(from_wire.instance_id(), bid);
    assert_ne!(from_wire.clone().instance_id(), bid);
    let dir = b.namespace().system_dir();
    std::fs::copy(
        dir.join(format!("mpt_cache_{}.bin", a.instance_id().map_id)),
        dir.join(format!("mpt_cache_{}.bin", bid.map_id)),
    )
    .unwrap();
    let mut reopened = VerMapWithProof::<u32, u32, MptCalc>::from_meta(bid).unwrap();
    assert_eq!(reopened.merkle_root_at_commit(bc).unwrap(), expected);
}

#[test]
fn proof_and_map_handle_saves_preserve_each_type_and_legacy_metadata() {
    use crate::{MptCalc, SmtCalc, VerMap, VerMapWithProof};
    type Proof = VerMapWithProof<u32, u32, MptCalc>;
    type Other = VerMapWithProof<u32, u32, SmtCalc>;

    for legacy_wrapper in [Some(false), Some(true), None] {
        let mut proof = Proof::new();
        let branch = proof.map().main_branch();
        proof.map_mut().insert(branch, &1, &7).unwrap();
        let id = proof.instance_id();
        let path = proof.namespace().meta_path(id.map_id);
        // The original v18 implementation used the primary path for both types.
        let legacy = legacy_wrapper.map(|wrapper| {
            if wrapper {
                crate::common::save_instance_meta(id, &proof).unwrap();
            } else {
                crate::common::save_instance_meta(id, proof.map()).unwrap();
            }
            std::fs::read(&path).unwrap()
        });
        let root = proof.merkle_root(branch).unwrap();
        let start = std::sync::Barrier::new(2);
        std::thread::scope(|s| {
            s.spawn(|| {
                start.wait();
                proof.save_meta().unwrap();
            });
            start.wait();
            proof.map().save_meta().unwrap();
        });
        if let Some(legacy) = legacy {
            assert_eq!(std::fs::read(path).unwrap(), legacy);
        }
        assert!(Other::from_meta(id).is_err());
        assert!(VerMap::<u64, u32>::from_meta(id).is_err());
        drop(proof);
        let map = VerMap::<u32, u32>::from_meta_verified(id).unwrap();
        assert_eq!(map.get(branch, &1).unwrap(), Some(7));
        assert_eq!(
            Proof::from_meta(id).unwrap().merkle_root(branch).unwrap(),
            root
        );

        // A second backend can save and reopen its own typed view as well.
        let mut other = Other::from_map(map);
        let other_root = other.merkle_root(branch).unwrap();
        other.save_meta().unwrap();
        assert_eq!(
            Other::from_meta(id).unwrap().merkle_root(branch).unwrap(),
            other_root
        );
        assert_eq!(
            Proof::from_meta(id).unwrap().merkle_root(branch).unwrap(),
            root
        );
    }
}

fn orphan_commit_cache_ignored<T: super::TrieCalc>() {
    use super::Checkpoint;
    use crate::{
        CommitId, VerMap, VerMapWithProof,
        basic::persistent_btree::object_key,
        versioned::store::{COMMIT, HEAD, row},
    };

    // Case A: an unreachable orphan commit with invalid parents (which
    // read-only VerMap::open intentionally tolerates) must not cause
    // VerMapWithProof::from_map to panic when a stale checkpoint names it.
    let mut map = VerMap::<u32, u32>::new();
    let main = map.main_branch();
    map.insert(main, &1, &10).unwrap();
    let live = map.commit(main).unwrap();
    let expected_live = T::from_entries(map.at(live).unwrap().raw_iter())
        .unwrap()
        .root_hash();
    let id = map.instance_id();
    let sys_dir = map.namespace().system_dir();
    let universe = map.namespace().universe_id();

    let mut raw_hdr = map.tree.nodes.get([0]).unwrap();
    let next_commit = u64::from_le_bytes(raw_hdr[9..17].try_into().unwrap());
    let stale_orphan = CommitId::from_raw(next_commit);
    raw_hdr[9..17].copy_from_slice(&(next_commit + 1).to_le_bytes());
    let mut bad_commit = Vec::new();
    bad_commit.extend_from_slice(&0u64.to_le_bytes()); // root = EMPTY_ROOT
    bad_commit.extend_from_slice(&0u64.to_le_bytes()); // timestamp_us
    bad_commit.extend_from_slice(&0u32.to_le_bytes()); // ref_count
    bad_commit.extend_from_slice(&stale_orphan.raw().to_le_bytes()); // invalid self-parent
    let mut batch = map.tree.nodes.batch();
    batch.insert([0], raw_hdr);
    batch.insert(row(COMMIT, stale_orphan.raw()), bad_commit);
    batch.commit_sync().unwrap();

    let mut fake = T::default();
    fake.insert(&2u32.to_be_bytes(), &postcard::to_allocvec(&20u32).unwrap())
        .unwrap();
    fake.save_checkpoint(
        &sys_dir,
        Checkpoint {
            universe,
            map: id,
            commit: stale_orphan.raw(),
            tree_root: 0,
        },
    )
    .unwrap();

    let mut reopened = VerMapWithProof::<u32, u32, T>::from_map(map);
    assert_eq!(reopened.merkle_root(main).unwrap(), expected_live);
    assert_eq!(reopened.merkle_root_at_commit(live).unwrap(), expected_live);

    // Case B: a legacy missing-page orphan commit (whose parents are valid,
    // also tolerated by read-only VerMap::open) must not be restored from a
    // disposable cache, serve orphaned keys, or break live branch queries.
    let mut proof = VerMapWithProof::<u32, u32, T>::new();
    let main = proof.map().main_branch();
    proof.map_mut().insert(main, &1, &10).unwrap();
    let live = proof.map_mut().commit(main).unwrap();
    let expected_live = T::from_entries(proof.map().at(live).unwrap().raw_iter())
        .unwrap()
        .root_hash();
    let side = proof.map_mut().create_branch("side", main).unwrap();
    proof.map_mut().insert(side, &2, &20).unwrap();
    let orphan = proof.map_mut().commit(side).unwrap();
    let orphan_root = proof.map().get_commit(orphan).unwrap().root;
    proof.save_cache(orphan).unwrap();

    let mut map = proof.map_mut().clone();
    std::mem::swap(&mut map, proof.map_mut());
    drop(proof);
    let mut batch = map.tree.nodes.batch();
    batch.remove(row(HEAD, side.raw()));
    batch.remove(object_key(orphan_root));
    batch.commit_sync().unwrap();

    let mut reopened = VerMapWithProof::<u32, u32, T>::from_map(map);
    let empty_root = T::default().root_hash();
    let proof_before_sync = reopened.prove_key(&2).unwrap();
    assert!(
        VerMapWithProof::<u32, u32, T>::verify_key_proof(
            &empty_root,
            &2,
            &proof_before_sync
        )
        .unwrap()
    );
    assert_eq!(reopened.merkle_root(main).unwrap(), expected_live);
    assert_eq!(reopened.merkle_root_at_commit(live).unwrap(), expected_live);
}

#[test]
fn from_map_ignores_disposable_cache_for_unreachable_orphan_commits() {
    orphan_commit_cache_ignored::<super::MptCalc>();
    orphan_commit_cache_ignored::<super::SmtCalc>();
}

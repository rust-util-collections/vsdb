use super::store::{COMMIT, HEAD, HEADER, Header, NAME, by_name, row};
use super::{BranchId, CommitId, DiffEntry, NO_COMMIT, map::VerMap};
use crate::common::error::VsdbError;
use std::ops::Bound;

#[test]
fn commit_serde_preserves_parent_sequence_bytes() {
    use super::Commit;

    // Prior postcard layout: id=300, root=9, Vec<CommitId>, time=16384, refs=130.
    for (parents, encoded) in [
        (&[][..], &[0][..]),
        (&[128][..], &[1, 0x80, 1][..]),
        (&[127, 256][..], &[2, 127, 0x80, 2][..]),
        // External serde values can have more parents than a durable DAG row.
        (&[1, 2, 127, 256][..], &[4, 1, 2, 127, 0x80, 2][..]),
    ] {
        let mut wire = vec![0xac, 2, 9];
        wire.extend_from_slice(encoded);
        wire.extend_from_slice(&[0x80, 0x80, 1, 0x82, 1]);
        let (commit, tail): (Commit, _) = postcard::take_from_bytes(&wire).unwrap();
        assert!(tail.is_empty());
        assert_eq!(commit.id().raw(), 300);
        assert_eq!(commit.root, 9);
        let ids: &[CommitId] = commit.parents();
        assert!(ids.iter().map(|id| id.raw()).eq(parents.iter().copied()));
        assert_eq!(commit.timestamp_us(), 16_384);
        assert_eq!(commit.ref_count, 130);
        assert_eq!(postcard::to_allocvec(&commit).unwrap(), wire);
    }
}

#[test]
fn versioning_ids_are_ordered_keys() {
    use crate::KeyEnDeOrdered;

    fn check<K: KeyEnDeOrdered>(id: fn(u64) -> K) {
        let mut map = VerMap::<K, u64>::new();
        let main = map.main_branch();
        for raw in [u64::MAX, 256, 1, 255, 0] {
            map.insert(main, &id(raw), &raw).unwrap();
        }
        let commit = map.commit(main).unwrap();
        let meta = map.save_meta().unwrap();
        drop(map);

        let mut restored = VerMap::<K, u64>::from_meta(meta).unwrap();
        let snapshot = restored.at(commit).unwrap();
        let ordered = [0, 1, 255, 256, u64::MAX];
        assert_eq!(
            snapshot.iter().collect::<Vec<_>>(),
            ordered.map(|raw| (id(raw), raw))
        );
        assert_eq!(
            snapshot.range(id(255)..=id(256)).collect::<Vec<_>>(),
            vec![(id(255), 255), (id(256), 256)]
        );
        assert_eq!(
            snapshot.raw_iter().map(|(key, _)| key).collect::<Vec<_>>(),
            ordered.map(|raw| raw.to_be_bytes().to_vec())
        );
        drop(snapshot);
        restored.remove(main, &id(255)).unwrap();
        assert_eq!(restored.get(main, &id(255)).unwrap(), None);
        assert_eq!(restored.at(commit).unwrap().get(&id(255)), Some(255));

        for invalid in [&[][..], &[0; 7][..], &[0; 9][..]] {
            assert!(K::from_slice(invalid).is_err());
        }
    }

    check(BranchId::from_raw);
    check(CommitId::from_raw);
}

// =====================================================================
// Basic CRUD
// =====================================================================

#[test]
fn basic_insert_get() {
    let mut m: VerMap<u32, String> = VerMap::new();
    let main = m.main_branch();
    m.insert(main, &1, &"hello".into()).unwrap();
    assert_eq!(m.get(main, &1).unwrap(), Some("hello".to_string()));
    assert_eq!(m.get(main, &2).unwrap(), None);
}

#[test]
fn basic_remove() {
    let mut m: VerMap<u32, String> = VerMap::new();
    let main = m.main_branch();
    m.insert(main, &1, &"hello".into()).unwrap();
    m.remove(main, &1).unwrap();
    assert_eq!(m.get(main, &1).unwrap(), None);
}

#[test]
fn contains_key() {
    let mut m: VerMap<u32, u64> = VerMap::new();
    let main = m.main_branch();
    m.insert(main, &42, &999).unwrap();
    assert!(m.contains_key(main, &42).unwrap());
    assert!(!m.contains_key(main, &43).unwrap());
}

#[test]
fn insert_overwrite() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    m.insert(main, &1, &100).unwrap();
    m.insert(main, &1, &200).unwrap();
    assert_eq!(m.get(main, &1).unwrap(), Some(200));
}

#[test]
fn remove_nonexistent_key() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    m.insert(main, &1, &100).unwrap();
    // Removing a non-existent key should not error.
    m.remove(main, &999).unwrap();
    // Original key unaffected.
    assert_eq!(m.get(main, &1).unwrap(), Some(100));
}

#[test]
fn get_on_empty_map() {
    let m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    assert_eq!(m.get(main, &1).unwrap(), None);
}

#[test]
fn contains_key_on_empty_map() {
    let m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    assert!(!m.contains_key(main, &1).unwrap());
}

#[test]
fn get_on_invalid_branch() {
    let m: VerMap<u32, u32> = VerMap::new();
    let _main = m.main_branch();
    assert!(m.get(BranchId::from_raw(999), &1).is_err());
}

#[test]
fn insert_on_invalid_branch() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let _main = m.main_branch();
    assert!(m.insert(BranchId::from_raw(999), &1, &1).is_err());
}

#[test]
fn many_keys_crud() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    for i in 0..200u32 {
        m.insert(main, &i, &(i * 10)).unwrap();
    }
    for i in 0..200u32 {
        assert_eq!(m.get(main, &i).unwrap(), Some(i * 10));
    }
    // Remove half.
    for i in (0..200u32).filter(|i| i % 2 == 0) {
        m.remove(main, &i).unwrap();
    }
    for i in 0..200u32 {
        if i % 2 == 0 {
            assert_eq!(m.get(main, &i).unwrap(), None);
        } else {
            assert_eq!(m.get(main, &i).unwrap(), Some(i * 10));
        }
    }
}

// =====================================================================
// Commit / Rollback
// =====================================================================

#[test]
fn commit_and_rollback() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &100).unwrap();
    let c1 = m.commit(main).unwrap();

    m.insert(main, &1, &200).unwrap();
    let _c2 = m.commit(main).unwrap();

    assert_eq!(m.get(main, &1).unwrap(), Some(200));

    // Rollback to c1.
    m.rollback_to(main, c1).unwrap();
    assert_eq!(m.get(main, &1).unwrap(), Some(100));
}

#[test]
fn discard_uncommitted() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &100).unwrap();
    m.commit(main).unwrap();

    m.insert(main, &1, &999).unwrap();
    assert_eq!(m.get(main, &1).unwrap(), Some(999));

    m.discard(main).unwrap();
    assert_eq!(m.get(main, &1).unwrap(), Some(100));
}

#[test]
fn discard_on_fresh_branch_no_commits() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    // Insert without commit.
    m.insert(main, &1, &42).unwrap();
    assert_eq!(m.get(main, &1).unwrap(), Some(42));

    // Discard should reset to empty (no commits exist).
    m.discard(main).unwrap();
    assert_eq!(m.get(main, &1).unwrap(), None);
}

#[test]
fn read_historical_commit() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &10).unwrap();
    let c1 = m.commit(main).unwrap();

    m.insert(main, &1, &20).unwrap();
    let c2 = m.commit(main).unwrap();

    assert_eq!(m.at(c1).map(|s| s.get(&1)).unwrap(), Some(10));
    assert_eq!(m.at(c2).map(|s| s.get(&1)).unwrap(), Some(20));
}

#[test]
fn get_at_commit_invalid_id() {
    let m: VerMap<u32, u32> = VerMap::new();
    let _main = m.main_branch();
    assert!(m.at(CommitId::from_raw(999)).map(|s| s.get(&1)).is_err());
}

#[test]
fn rollback_then_continue_committing() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &10).unwrap();
    let c1 = m.commit(main).unwrap();

    m.insert(main, &1, &20).unwrap();
    m.commit(main).unwrap();

    m.insert(main, &1, &30).unwrap();
    m.commit(main).unwrap();

    // Rollback to c1.
    m.rollback_to(main, c1).unwrap();
    assert_eq!(m.get(main, &1).unwrap(), Some(10));

    // Continue with new changes on top of c1.
    m.insert(main, &1, &999).unwrap();
    let c_new = m.commit(main).unwrap();

    assert_eq!(m.get(main, &1).unwrap(), Some(999));
    assert_eq!(m.at(c_new).map(|s| s.get(&1)).unwrap(), Some(999));
}

#[test]
fn rollback_to_first_commit() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &1).unwrap();
    let c1 = m.commit(main).unwrap();

    for i in 2..10u32 {
        m.insert(main, &1, &i).unwrap();
        m.commit(main).unwrap();
    }

    m.rollback_to(main, c1).unwrap();
    assert_eq!(m.get(main, &1).unwrap(), Some(1));
}

#[test]
fn multiple_rollbacks() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &10).unwrap();
    let c1 = m.commit(main).unwrap();

    m.insert(main, &1, &20).unwrap();
    let c2 = m.commit(main).unwrap();

    m.insert(main, &1, &30).unwrap();
    m.commit(main).unwrap();

    m.rollback_to(main, c2).unwrap();
    assert_eq!(m.get(main, &1).unwrap(), Some(20));

    m.rollback_to(main, c1).unwrap();
    assert_eq!(m.get(main, &1).unwrap(), Some(10));
}

#[test]
fn empty_commit_no_changes() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &10).unwrap();
    let c1 = m.commit(main).unwrap();

    // Commit again without any changes.
    let c2 = m.commit(main).unwrap();

    assert_ne!(c1, c2);
    assert_eq!(m.at(c1).map(|s| s.get(&1)).unwrap(), Some(10));
    assert_eq!(m.at(c2).map(|s| s.get(&1)).unwrap(), Some(10));
}

#[test]
fn head_commit_returns_latest() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    assert!(m.head_commit(main).unwrap().is_none());

    m.insert(main, &1, &1).unwrap();
    let c1 = m.commit(main).unwrap();
    assert_eq!(m.head_commit(main).unwrap().unwrap().id, c1);

    m.insert(main, &2, &2).unwrap();
    let c2 = m.commit(main).unwrap();
    assert_eq!(m.head_commit(main).unwrap().unwrap().id, c2);
}

#[test]
fn head_commit_invalid_branch() {
    let m: VerMap<u32, u32> = VerMap::new();
    let _main = m.main_branch();
    assert!(m.head_commit(BranchId::from_raw(999)).is_err());
}

// =====================================================================
// Branching
// =====================================================================

#[test]
fn branch_isolation() {
    let mut m: VerMap<u32, String> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &"base".into()).unwrap();
    m.commit(main).unwrap();

    let feat = m.create_branch("feature", main).unwrap();

    // Modify on feature.
    m.insert(feat, &1, &"feature_val".into()).unwrap();
    m.commit(feat).unwrap();

    // Main is unchanged.
    assert_eq!(m.get(main, &1).unwrap(), Some("base".to_string()));
    assert_eq!(m.get(feat, &1).unwrap(), Some("feature_val".to_string()));
}

#[test]
fn branch_inherits_uncommitted_state() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &10).unwrap();
    m.commit(main).unwrap();

    // Make uncommitted changes on main.
    m.insert(main, &1, &99).unwrap();

    // Branch from main — should see dirty state (99).
    let feat = m.create_branch("feat", main).unwrap();
    assert_eq!(m.get(feat, &1).unwrap(), Some(99));
}

#[test]
fn branch_from_branch() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &10).unwrap();
    m.commit(main).unwrap();

    let b1 = m.create_branch("b1", main).unwrap();
    m.insert(b1, &2, &20).unwrap();
    m.commit(b1).unwrap();

    // Create b2 from b1 (not from main).
    let b2 = m.create_branch("b2", b1).unwrap();
    assert_eq!(m.get(b2, &1).unwrap(), Some(10));
    assert_eq!(m.get(b2, &2).unwrap(), Some(20));

    // Modify b2 — b1 unaffected.
    m.insert(b2, &3, &30).unwrap();
    m.commit(b2).unwrap();
    assert_eq!(m.get(b1, &3).unwrap(), None);
    assert_eq!(m.get(b2, &3).unwrap(), Some(30));
}

#[test]
fn multiple_branches_from_same_point() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &10).unwrap();
    m.commit(main).unwrap();

    let b1 = m.create_branch("b1", main).unwrap();
    let b2 = m.create_branch("b2", main).unwrap();
    let b3 = m.create_branch("b3", main).unwrap();

    m.insert(b1, &1, &100).unwrap();
    m.insert(b2, &1, &200).unwrap();
    m.insert(b3, &1, &300).unwrap();

    assert_eq!(m.get(main, &1).unwrap(), Some(10));
    assert_eq!(m.get(b1, &1).unwrap(), Some(100));
    assert_eq!(m.get(b2, &1).unwrap(), Some(200));
    assert_eq!(m.get(b3, &1).unwrap(), Some(300));
}

#[test]
fn delete_branch() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    let b = m.create_branch("temp", main).unwrap();
    m.delete_branch(b).unwrap();
    assert!(m.get(b, &1).is_err());
}

#[test]
fn cannot_delete_main() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    assert!(m.delete_branch(main).is_err());
}

#[test]
fn duplicate_branch_name_fails() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    m.create_branch("feat", main).unwrap();
    assert!(m.create_branch("feat", main).is_err());
}

#[test]
fn delete_branch_then_reuse_name() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    let b1 = m.create_branch("reuse", main).unwrap();
    m.insert(b1, &1, &100).unwrap();
    m.commit(b1).unwrap();
    m.delete_branch(b1).unwrap();

    // Should be able to create a new branch with the same name.
    let b2 = m.create_branch("reuse", main).unwrap();
    assert_ne!(b1, b2);
    // New branch doesn't have old data.
    assert_eq!(m.get(b2, &1).unwrap(), None);
}

#[test]
fn create_branch_from_invalid_source() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let _main = m.main_branch();
    assert!(m.create_branch("bad", BranchId::from_raw(999)).is_err());
}

#[test]
fn list_branches() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    m.create_branch("dev", main).unwrap();
    let branches = m.list_branches();
    assert_eq!(branches.len(), 2);
}

#[test]
fn list_branches_after_delete() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    let b = m.create_branch("temp", main).unwrap();
    m.create_branch("keep", main).unwrap();
    m.delete_branch(b).unwrap();
    let branches = m.list_branches();
    assert_eq!(branches.len(), 2); // main + keep
}

#[test]
fn list_many_branches() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    for i in 0..20 {
        m.create_branch(&format!("branch_{i}"), main).unwrap();
    }
    assert_eq!(m.list_branches().len(), 21); // 20 + main
}

// =====================================================================
// Merge
// =====================================================================

#[test]
fn merge_fast_forward() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &10).unwrap();
    m.commit(main).unwrap();

    let feat = m.create_branch("feat", main).unwrap();
    m.insert(feat, &2, &20).unwrap();
    m.commit(feat).unwrap();

    m.merge(feat, main).unwrap();
    assert_eq!(m.get(main, &1).unwrap(), Some(10));
    assert_eq!(m.get(main, &2).unwrap(), Some(20));
}

#[test]
fn merge_diverged() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    // Common ancestor: key 1 = 10
    m.insert(main, &1, &10).unwrap();
    m.insert(main, &2, &20).unwrap();
    m.commit(main).unwrap();

    let feat = m.create_branch("feat", main).unwrap();

    // Feature: change key 1, add key 3.
    m.insert(feat, &1, &11).unwrap();
    m.insert(feat, &3, &30).unwrap();
    m.commit(feat).unwrap();

    // Main: change key 2, add key 4.
    m.insert(main, &2, &22).unwrap();
    m.insert(main, &4, &40).unwrap();
    m.commit(main).unwrap();

    m.merge(feat, main).unwrap();

    // key 1: changed only in feat → 11
    assert_eq!(m.get(main, &1).unwrap(), Some(11));
    // key 2: changed only in main → 22
    assert_eq!(m.get(main, &2).unwrap(), Some(22));
    // key 3: added only in feat → 30
    assert_eq!(m.get(main, &3).unwrap(), Some(30));
    // key 4: added only in main → 40
    assert_eq!(m.get(main, &4).unwrap(), Some(40));
}

#[test]
fn merge_conflict_source_wins() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &10).unwrap();
    m.commit(main).unwrap();

    let feat = m.create_branch("feat", main).unwrap();

    m.insert(feat, &1, &99).unwrap();
    m.commit(feat).unwrap();

    m.insert(main, &1, &77).unwrap();
    m.commit(main).unwrap();

    // Both changed key 1 → source (feat=99) wins.
    m.merge(feat, main).unwrap();
    assert_eq!(m.get(main, &1).unwrap(), Some(99));
}

#[test]
fn merge_both_changed_to_same_value() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &10).unwrap();
    m.commit(main).unwrap();

    let feat = m.create_branch("feat", main).unwrap();

    m.insert(feat, &1, &42).unwrap();
    m.commit(feat).unwrap();

    m.insert(main, &1, &42).unwrap();
    m.commit(main).unwrap();

    // Both changed to same value → keep it.
    m.merge(feat, main).unwrap();
    assert_eq!(m.get(main, &1).unwrap(), Some(42));
}

#[test]
fn merge_criss_cross_uses_lowest_common_ancestor() {
    // Regression: find_common_ancestor must return the LOWEST common
    // ancestor, not the first BFS intersection. A criss-cross DAG (two
    // merges whose second parent is an older commit) creates shortcut
    // edges that surface a higher ancestor first. Using that too-old base
    // misclassifies a single-sided change as a conflict and drops it.
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    // g: key1 = 10 (genesis).
    m.insert(main, &1, &10).unwrap();
    m.commit(main).unwrap();

    // Branch that stays at g; used as the (old) merge source so the
    // resulting merge commits get g as their second parent.
    let src_old = m.create_branch("src_old", main).unwrap();

    // z: key1 = 20 (child of g) — the true lowest common ancestor.
    m.insert(main, &1, &20).unwrap();
    m.commit(main).unwrap();

    // feat forks at z.
    let feat = m.create_branch("feat", main).unwrap();

    // p: child of z on main (unrelated change; key1 stays 20).
    m.insert(main, &2, &1).unwrap();
    m.commit(main).unwrap();

    // r: child of z on feat — changes key1 to 30 (target-only vs. z).
    m.insert(feat, &1, &30).unwrap();
    m.commit(feat).unwrap();

    // Criss-cross merges: each records the old commit g as a second parent.
    m.merge(src_old, main).unwrap(); // main head: merge(parents = [p, g])
    m.merge(src_old, feat).unwrap(); // feat head: merge(parents = [r, g])

    // Final merge. The true LCA is z (key1 = 20), not g (key1 = 10).
    // Relative to z, key1 changed only on the target side (20 -> 30) and
    // must be preserved. A too-old base (g) would treat it as a conflict
    // and let the source overwrite it with 20.
    m.merge(main, feat).unwrap();
    assert_eq!(m.get(feat, &1).unwrap(), Some(30));
}

#[test]
fn merge_criss_cross_multiple_bases_keeps_source_wins() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &0).unwrap();
    m.commit(main).unwrap();

    let a = m.create_branch("a", main).unwrap();
    let b = m.create_branch("b", main).unwrap();

    m.insert(a, &1, &1).unwrap();
    m.commit(a).unwrap();
    let a_base = m.create_branch("a_base", a).unwrap();

    m.insert(b, &1, &2).unwrap();
    m.commit(b).unwrap();
    let b_base = m.create_branch("b_base", b).unwrap();

    m.merge(b_base, a).unwrap();
    assert_eq!(m.get(a, &1).unwrap(), Some(2));

    m.merge(a_base, b).unwrap();
    assert_eq!(m.get(b, &1).unwrap(), Some(1));

    m.merge(a, b).unwrap();
    assert_eq!(m.get(b, &1).unwrap(), Some(2));
}

#[test]
fn merge_delete_in_source_unchanged_in_target() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &10).unwrap();
    m.insert(main, &2, &20).unwrap();
    m.commit(main).unwrap();

    let feat = m.create_branch("feat", main).unwrap();

    // Source deletes key 1; target doesn't touch it.
    m.remove(feat, &1).unwrap();
    m.commit(feat).unwrap();

    m.merge(feat, main).unwrap();
    // Key 1 was deleted in source, unchanged in target → delete.
    assert_eq!(m.get(main, &1).unwrap(), None);
    assert_eq!(m.get(main, &2).unwrap(), Some(20));
}

#[test]
fn merge_delete_in_target_unchanged_in_source() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &10).unwrap();
    m.insert(main, &2, &20).unwrap();
    m.commit(main).unwrap();

    let feat = m.create_branch("feat", main).unwrap();

    // Target deletes key 1; source doesn't touch it.
    m.remove(main, &1).unwrap();
    m.commit(main).unwrap();

    m.merge(feat, main).unwrap();
    // Key 1 was deleted in target, unchanged in source → delete.
    assert_eq!(m.get(main, &1).unwrap(), None);
    assert_eq!(m.get(main, &2).unwrap(), Some(20));
}

#[test]
fn merge_delete_in_both() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &10).unwrap();
    m.insert(main, &2, &20).unwrap();
    m.commit(main).unwrap();

    let feat = m.create_branch("feat", main).unwrap();

    m.remove(feat, &1).unwrap();
    m.commit(feat).unwrap();

    m.remove(main, &1).unwrap();
    m.commit(main).unwrap();

    m.merge(feat, main).unwrap();
    assert_eq!(m.get(main, &1).unwrap(), None);
    assert_eq!(m.get(main, &2).unwrap(), Some(20));
}

#[test]
fn merge_delete_source_changed_target() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &10).unwrap();
    m.commit(main).unwrap();

    let feat = m.create_branch("feat", main).unwrap();

    // Source deletes, target changes.
    m.remove(feat, &1).unwrap();
    m.commit(feat).unwrap();

    m.insert(main, &1, &99).unwrap();
    m.commit(main).unwrap();

    // Source deletes, target changes → source wins (delete).
    m.merge(feat, main).unwrap();
    assert_eq!(m.get(main, &1).unwrap(), None);
}

#[test]
fn merge_changed_source_delete_target() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &10).unwrap();
    m.commit(main).unwrap();

    let feat = m.create_branch("feat", main).unwrap();

    // Source changes, target deletes.
    m.insert(feat, &1, &99).unwrap();
    m.commit(feat).unwrap();

    m.remove(main, &1).unwrap();
    m.commit(main).unwrap();

    // Source changed, target deleted → source wins (keep source's value).
    m.merge(feat, main).unwrap();
    assert_eq!(m.get(main, &1).unwrap(), Some(99));
}

#[test]
fn merge_add_in_both_same_value() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &10).unwrap();
    m.commit(main).unwrap();

    let feat = m.create_branch("feat", main).unwrap();

    // Both add the same new key with the same value.
    m.insert(feat, &2, &20).unwrap();
    m.commit(feat).unwrap();

    m.insert(main, &2, &20).unwrap();
    m.commit(main).unwrap();

    m.merge(feat, main).unwrap();
    assert_eq!(m.get(main, &2).unwrap(), Some(20));
}

#[test]
fn merge_add_in_both_different_values() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &10).unwrap();
    m.commit(main).unwrap();

    let feat = m.create_branch("feat", main).unwrap();

    // Both add the same new key with different values.
    m.insert(feat, &2, &42).unwrap();
    m.commit(feat).unwrap();

    m.insert(main, &2, &99).unwrap();
    m.commit(main).unwrap();

    // Source (feat) wins.
    m.merge(feat, main).unwrap();
    assert_eq!(m.get(main, &2).unwrap(), Some(42));
}

#[test]
fn merge_into_empty_target() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    let feat = m.create_branch("feat", main).unwrap();
    m.insert(feat, &1, &10).unwrap();
    m.commit(feat).unwrap();

    // Target (main) has no commits.
    m.merge(feat, main).unwrap();
    assert_eq!(m.get(main, &1).unwrap(), Some(10));
}

#[test]
fn merge_empty_source_fails() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &10).unwrap();
    m.commit(main).unwrap();

    let feat = m.create_branch("feat", main).unwrap();
    // feat has a commit (inherited from main), so merge should work.
    // But a truly empty source (no commits at all) should fail.
    let empty = m.create_branch("empty_src", main).unwrap();
    // empty inherits main's head, which is a real commit, so it works.

    // To test truly no commit, we need a branch created before any commits.
    let mut m2: VerMap<u32, u32> = VerMap::new();
    let main2 = m2.main_branch();
    let b = m2.create_branch("empty", main2).unwrap();
    assert!(m2.merge(b, main2).is_err());

    // Also test: feat -> main should work normally.
    m.merge(feat, main).unwrap();
    let _ = empty;
}

#[test]
fn merge_into_non_main_branch() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &10).unwrap();
    m.commit(main).unwrap();

    let b1 = m.create_branch("b1", main).unwrap();
    let b2 = m.create_branch("b2", main).unwrap();

    m.insert(b1, &2, &20).unwrap();
    m.commit(b1).unwrap();

    // Merge b1 into b2 (not into main).
    m.merge(b1, b2).unwrap();
    assert_eq!(m.get(b2, &1).unwrap(), Some(10));
    assert_eq!(m.get(b2, &2).unwrap(), Some(20));
    // Main unaffected.
    assert_eq!(m.get(main, &2).unwrap(), None);
}

#[test]
fn merge_creates_merge_commit_with_two_parents() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &10).unwrap();
    m.commit(main).unwrap();

    let feat = m.create_branch("feat", main).unwrap();
    m.insert(feat, &2, &20).unwrap();
    m.commit(feat).unwrap();

    m.insert(main, &3, &30).unwrap();
    m.commit(main).unwrap();

    let merge_id = m.merge(feat, main).unwrap();
    let commit = m.head_commit(main).unwrap().unwrap();
    assert_eq!(commit.id, merge_id);
    assert_eq!(commit.parents.len(), 2);
}

#[test]
fn sequential_merges() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &10).unwrap();
    m.commit(main).unwrap();

    // First merge.
    let f1 = m.create_branch("f1", main).unwrap();
    m.insert(f1, &2, &20).unwrap();
    m.commit(f1).unwrap();
    m.merge(f1, main).unwrap();

    // Second merge.
    let f2 = m.create_branch("f2", main).unwrap();
    m.insert(f2, &3, &30).unwrap();
    m.commit(f2).unwrap();
    m.merge(f2, main).unwrap();

    assert_eq!(m.get(main, &1).unwrap(), Some(10));
    assert_eq!(m.get(main, &2).unwrap(), Some(20));
    assert_eq!(m.get(main, &3).unwrap(), Some(30));
}

#[test]
fn merge_large_diverged() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    // Common ancestor: 100 keys.
    for i in 0..100u32 {
        m.insert(main, &i, &i).unwrap();
    }
    m.commit(main).unwrap();

    let feat = m.create_branch("feat", main).unwrap();

    // Feature modifies even keys.
    for i in (0..100u32).filter(|i| i % 2 == 0) {
        m.insert(feat, &i, &(i + 1000)).unwrap();
    }
    m.commit(feat).unwrap();

    // Main modifies odd keys.
    for i in (0..100u32).filter(|i| i % 2 != 0) {
        m.insert(main, &i, &(i + 2000)).unwrap();
    }
    m.commit(main).unwrap();

    m.merge(feat, main).unwrap();

    for i in 0..100u32 {
        if i % 2 == 0 {
            assert_eq!(m.get(main, &i).unwrap(), Some(i + 1000));
        } else {
            assert_eq!(m.get(main, &i).unwrap(), Some(i + 2000));
        }
    }
}

#[test]
fn merge_with_mixed_add_delete_change() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    // Ancestor: keys 1..=5
    for i in 1..=5u32 {
        m.insert(main, &i, &(i * 10)).unwrap();
    }
    m.commit(main).unwrap();

    let feat = m.create_branch("feat", main).unwrap();

    // Feature: delete key 1, change key 2, add key 6.
    m.remove(feat, &1).unwrap();
    m.insert(feat, &2, &99).unwrap();
    m.insert(feat, &6, &60).unwrap();
    m.commit(feat).unwrap();

    // Main: delete key 3, change key 4, add key 7.
    m.remove(main, &3).unwrap();
    m.insert(main, &4, &88).unwrap();
    m.insert(main, &7, &70).unwrap();
    m.commit(main).unwrap();

    m.merge(feat, main).unwrap();

    assert_eq!(m.get(main, &1).unwrap(), None); // deleted in feat, unchanged in main → delete
    assert_eq!(m.get(main, &2).unwrap(), Some(99)); // changed in feat → take feat
    assert_eq!(m.get(main, &3).unwrap(), None); // deleted in main, unchanged in feat → delete
    assert_eq!(m.get(main, &4).unwrap(), Some(88)); // changed in main → take main
    assert_eq!(m.get(main, &5).unwrap(), Some(50)); // unchanged both → keep
    assert_eq!(m.get(main, &6).unwrap(), Some(60)); // added in feat → take
    assert_eq!(m.get(main, &7).unwrap(), Some(70)); // added in main → take
}

// =====================================================================
// Iteration
// =====================================================================

#[test]
fn iter_ordered() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    for i in (0u32..50).rev() {
        m.insert(main, &i, &(i * 10)).unwrap();
    }
    let items: Vec<(u32, u32)> = m.iter(main).unwrap().collect();
    assert_eq!(items.len(), 50);
    for (idx, (k, v)) in items.iter().enumerate() {
        assert_eq!(*k, idx as u32);
        assert_eq!(*v, (idx as u32) * 10);
    }
}

#[test]
fn iter_empty_map() {
    let m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    let items: Vec<(u32, u32)> = m.iter(main).unwrap().collect();
    assert!(items.is_empty());
}

#[test]
fn iter_after_commit() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    m.insert(main, &1, &10).unwrap();
    m.insert(main, &2, &20).unwrap();
    m.commit(main).unwrap();

    let items: Vec<(u32, u32)> = m.iter(main).unwrap().collect();
    assert_eq!(items, vec![(1, 10), (2, 20)]);
}

#[test]
fn iter_on_branch() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &10).unwrap();
    m.commit(main).unwrap();

    let feat = m.create_branch("feat", main).unwrap();
    m.insert(feat, &2, &20).unwrap();
    m.insert(feat, &3, &30).unwrap();

    let items: Vec<(u32, u32)> = m.iter(feat).unwrap().collect();
    assert_eq!(items, vec![(1, 10), (2, 20), (3, 30)]);

    // Main should only have key 1.
    let main_items: Vec<(u32, u32)> = m.iter(main).unwrap().collect();
    assert_eq!(main_items, vec![(1, 10)]);
}

#[test]
fn iter_invalid_branch() {
    let m: VerMap<u32, u32> = VerMap::new();
    let _main = m.main_branch();
    assert!(m.iter(BranchId::from_raw(999)).is_err());
}

// =====================================================================
// Log
// =====================================================================

#[test]
fn commit_log() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    m.insert(main, &1, &1).unwrap();
    m.commit(main).unwrap();
    m.insert(main, &2, &2).unwrap();
    m.commit(main).unwrap();
    m.insert(main, &3, &3).unwrap();
    m.commit(main).unwrap();

    let log = m.log(main).unwrap();
    assert_eq!(log.len(), 3);
    // Most recent first.
    assert!(log[0].id > log[1].id);
    assert!(log[1].id > log[2].id);
}

#[test]
fn log_empty_branch() {
    let m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    let log = m.log(main).unwrap();
    assert!(log.is_empty());
}

#[test]
fn log_invalid_branch() {
    let m: VerMap<u32, u32> = VerMap::new();
    let _main = m.main_branch();
    assert!(m.log(BranchId::from_raw(999)).is_err());
}

#[test]
fn log_single_commit() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    m.insert(main, &1, &1).unwrap();
    let c = m.commit(main).unwrap();
    let log = m.log(main).unwrap();
    assert_eq!(log.len(), 1);
    assert_eq!(log[0].id, c);
    assert!(log[0].parents.is_empty());
}

#[test]
fn log_branch_has_own_history() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &1).unwrap();
    m.commit(main).unwrap();

    let feat = m.create_branch("feat", main).unwrap();
    m.insert(feat, &2, &2).unwrap();
    m.commit(feat).unwrap();
    m.insert(feat, &3, &3).unwrap();
    m.commit(feat).unwrap();

    let feat_log = m.log(feat).unwrap();
    let main_log = m.log(main).unwrap();

    // Feature has 3 entries (2 own + 1 inherited from main).
    assert_eq!(feat_log.len(), 3);
    // Main has 1.
    assert_eq!(main_log.len(), 1);
}

#[test]
fn log_after_merge_follows_first_parent() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &10).unwrap();
    let c1 = m.commit(main).unwrap();

    let feat = m.create_branch("feat", main).unwrap();
    m.insert(feat, &2, &20).unwrap();
    m.commit(feat).unwrap();

    m.insert(main, &3, &30).unwrap();
    let c2 = m.commit(main).unwrap();

    let merge_id = m.merge(feat, main).unwrap();

    let log = m.log(main).unwrap();
    // log follows first parent chain: merge -> c2 -> c1
    assert_eq!(log.len(), 3);
    assert_eq!(log[0].id, merge_id);
    assert_eq!(log[1].id, c2);
    assert_eq!(log[2].id, c1);
}

// =====================================================================
// GC
// =====================================================================

#[test]
fn gc_reclaims_deleted_branch() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    m.insert(main, &1, &1).unwrap();
    m.commit(main).unwrap();

    let feat = m.create_branch("feat", main).unwrap();
    m.insert(feat, &2, &2).unwrap();
    m.commit(feat).unwrap();
    m.delete_branch(feat).unwrap();

    m.gc().unwrap();

    // Main data unaffected.
    assert_eq!(m.get(main, &1).unwrap(), Some(1));
}

#[test]
fn gc_preserves_shared_ancestor_commits() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &10).unwrap();
    let c1 = m.commit(main).unwrap();

    let feat = m.create_branch("feat", main).unwrap();
    m.insert(feat, &2, &20).unwrap();
    m.commit(feat).unwrap();

    m.insert(main, &3, &30).unwrap();
    m.commit(main).unwrap();

    m.gc().unwrap();

    // Both branches' data intact.
    assert_eq!(m.get(main, &1).unwrap(), Some(10));
    assert_eq!(m.get(main, &3).unwrap(), Some(30));
    assert_eq!(m.get(feat, &1).unwrap(), Some(10));
    assert_eq!(m.get(feat, &2).unwrap(), Some(20));
    // Shared ancestor commit survives.
    assert_eq!(m.at(c1).map(|s| s.get(&1)).unwrap(), Some(10));
}

#[test]
fn gc_with_uncommitted_dirty_state() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &10).unwrap();
    m.commit(main).unwrap();

    // Uncommitted changes.
    m.insert(main, &2, &20).unwrap();

    // GC should preserve dirty root.
    m.gc().unwrap();

    assert_eq!(m.get(main, &1).unwrap(), Some(10));
    assert_eq!(m.get(main, &2).unwrap(), Some(20));
}

#[test]
fn gc_multiple_times_is_idempotent() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &10).unwrap();
    m.commit(main).unwrap();

    let feat = m.create_branch("feat", main).unwrap();
    m.insert(feat, &2, &20).unwrap();
    m.commit(feat).unwrap();
    m.delete_branch(feat).unwrap();

    m.gc().unwrap();
    m.gc().unwrap();
    m.gc().unwrap();

    assert_eq!(m.get(main, &1).unwrap(), Some(10));
}

// =====================================================================
// Ref-count GC
// =====================================================================

#[test]
fn delete_branch_refcount_cleanup() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &10).unwrap();
    m.commit(main).unwrap();

    let feat = m.create_branch("feat", main).unwrap();
    m.insert(feat, &2, &20).unwrap();
    let fc = m.commit(feat).unwrap();

    // delete_branch cascades ref-count to zero → commit removed.
    m.delete_branch(feat).unwrap();
    assert!(m.get_commit(fc).is_none());

    // Main data unaffected.
    assert_eq!(m.get(main, &1).unwrap(), Some(10));
}

#[test]
fn delete_branch_preserves_shared_ancestors() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &10).unwrap();
    let c1 = m.commit(main).unwrap();

    let feat = m.create_branch("feat", main).unwrap();
    m.insert(feat, &2, &20).unwrap();
    m.commit(feat).unwrap();

    m.insert(main, &3, &30).unwrap();
    m.commit(main).unwrap();

    // Delete feat — shared ancestor c1 must survive.
    m.delete_branch(feat).unwrap();

    assert_eq!(m.get(main, &1).unwrap(), Some(10));
    assert_eq!(m.get(main, &3).unwrap(), Some(30));
    assert_eq!(m.at(c1).map(|s| s.get(&1)).unwrap(), Some(10));
}

#[test]
fn delete_branch_multiple_branches_cleanup() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &10).unwrap();
    m.commit(main).unwrap();

    for i in 0u32..20 {
        let name = format!("feat_{}", i);
        let br = m.create_branch(&name, main).unwrap();
        m.insert(br, &(100 + i), &i).unwrap();
        m.commit(br).unwrap();
        m.delete_branch(br).unwrap();
    }

    assert_eq!(m.get(main, &1).unwrap(), Some(10));
}

#[test]
fn gc_idempotent() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &10).unwrap();
    m.commit(main).unwrap();

    let feat = m.create_branch("feat", main).unwrap();
    m.insert(feat, &2, &20).unwrap();
    m.commit(feat).unwrap();
    m.delete_branch(feat).unwrap();

    m.gc().unwrap();
    m.gc().unwrap();

    assert_eq!(m.get(main, &1).unwrap(), Some(10));
}

#[test]
fn refcount_after_create_branch() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &10).unwrap();
    let c1 = m.commit(main).unwrap();
    // c1: ref_count = 1 (main HEAD)
    assert_eq!(m.get_commit(c1).unwrap().ref_count, 1);

    let _feat = m.create_branch("feat", main).unwrap();
    // c1: ref_count = 2 (main HEAD + feat HEAD)
    assert_eq!(m.get_commit(c1).unwrap().ref_count, 2);
}

#[test]
fn refcount_after_commit() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &10).unwrap();
    let c1 = m.commit(main).unwrap();
    // c1 is the branch HEAD → ref_count = 1
    assert_eq!(m.get_commit(c1).unwrap().ref_count, 1);

    m.insert(main, &2, &20).unwrap();
    let c2 = m.commit(main).unwrap();
    // c2: ref_count = 1 (branch HEAD)
    // c1: still ref_count = 1 (lost branch-HEAD, gained parent-link from c2)
    assert_eq!(m.get_commit(c2).unwrap().ref_count, 1);
    assert_eq!(m.get_commit(c1).unwrap().ref_count, 1);
}

#[test]
fn refcount_cascade_long_chain() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    let feat = m.create_branch("feat", main).unwrap();
    let mut ids = Vec::new();
    for i in 0u32..1000 {
        m.insert(feat, &i, &i).unwrap();
        ids.push(m.commit(feat).unwrap());
    }

    // Delete the branch → entire 1000-commit chain should cascade.
    m.delete_branch(feat).unwrap();

    // All commits should be gone.
    for id in &ids {
        assert!(m.get_commit(*id).is_none());
    }
}

#[test]
fn rollback_decrements_abandoned_commits() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &10).unwrap();
    let c1 = m.commit(main).unwrap();
    m.insert(main, &2, &20).unwrap();
    let c2 = m.commit(main).unwrap();
    m.insert(main, &3, &30).unwrap();
    let c3 = m.commit(main).unwrap();

    // Rollback to c1 — c2 and c3 become orphaned.
    m.rollback_to(main, c1).unwrap();

    // c1 survives (branch HEAD).
    assert!(m.get_commit(c1).is_some());
    // c2 and c3 were exclusively on this branch → deleted.
    assert!(m.get_commit(c2).is_none());
    assert!(m.get_commit(c3).is_none());
}

/// INV-V4 (rollback isolation): rolling back one branch must not touch
/// another branch's data or commit chain — including when both branches
/// point at the very same commit.
#[test]
fn rollback_preserves_other_branch_data() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &10).unwrap();
    let c1 = m.commit(main).unwrap();
    m.insert(main, &2, &20).unwrap();
    let c2 = m.commit(main).unwrap();

    // Fork after c2, then advance the fork.
    let feat = m.create_branch("feat", main).unwrap();
    m.insert(feat, &3, &30).unwrap();
    let c3 = m.commit(feat).unwrap();

    // Roll main back past c2.  feat's chain still references c2, so it
    // must survive the ref-count cascade.
    m.rollback_to(main, c1).unwrap();

    // Main observes exactly the c1 state.
    assert_eq!(m.get(main, &1).unwrap(), Some(10));
    assert_eq!(m.get(main, &2).unwrap(), None);

    // feat's data, historical snapshots, and commit chain are untouched.
    assert_eq!(m.get(feat, &1).unwrap(), Some(10));
    assert_eq!(m.get(feat, &2).unwrap(), Some(20));
    assert_eq!(m.get(feat, &3).unwrap(), Some(30));
    assert!(m.get_commit(c2).is_some());
    assert_eq!(m.at(c2).map(|s| s.get(&2)).unwrap(), Some(20));
    let chain: Vec<_> = m.log(feat).unwrap().iter().map(|c| c.id).collect();
    assert_eq!(chain, vec![c3, c2, c1]);

    // Two branches pointing at the SAME commit: roll one back, the
    // other keeps its head commit and data.
    let twin = m.create_branch("twin", feat).unwrap(); // twin head == c3
    m.rollback_to(feat, c1).unwrap();
    assert!(m.get_commit(c3).is_some());
    assert_eq!(m.get(twin, &3).unwrap(), Some(30));
    assert_eq!(m.at(c3).map(|s| s.get(&3)).unwrap(), Some(30));
    // feat itself is back at c1.
    assert_eq!(m.get(feat, &2).unwrap(), None);
    assert_eq!(m.get(feat, &3).unwrap(), None);
}

/// INV-V1 (ref-count balance): after arbitrary commit / branch / merge /
/// rollback / delete sequences, every stored `ref_count` must equal a
/// from-scratch recount of its references (branch HEADs + parent links)
/// — the same ground truth crash recovery's `rebuild_ref_counts`
/// recomputes.  This mechanically pins the implicit net-zero convention
/// `commit()` relies on for the old HEAD (it loses a branch-HEAD but
/// gains a parent-link, so its stored count is never touched).
#[test]
fn ref_counts_match_ground_truth_recount() {
    fn assert_ref_counts_consistent(m: &VerMap<u32, u32>) {
        use std::collections::HashMap;

        let mut expected: HashMap<u64, u32> = HashMap::new();
        for (id, _) in m.list_branches() {
            let s = m.get_branch(id).unwrap();
            if s.head != NO_COMMIT {
                *expected.entry(s.head.raw()).or_insert(0) += 1;
            }
        }
        for (_, c) in m.commit_rows().map(Result::unwrap) {
            for &p in &c.parents {
                if p != NO_COMMIT {
                    *expected.entry(p.raw()).or_insert(0) += 1;
                }
            }
        }

        for (id, c) in m.commit_rows().map(Result::unwrap) {
            assert_eq!(
                c.ref_count,
                *expected.get(&id.raw()).unwrap_or(&0),
                "commit {id}: stored ref_count diverges from recount"
            );
        }
        // Every referenced commit must still exist (no dangling refs).
        for (id, n) in expected {
            assert!(
                n == 0 || m.get_commit(CommitId::from_raw(id)).is_some(),
                "dangling reference to deleted commit {id}"
            );
        }
    }

    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    // Plain commit chain (exercises the old-HEAD net-zero convention).
    m.insert(main, &1, &10).unwrap();
    m.commit(main).unwrap();
    m.insert(main, &2, &20).unwrap();
    let c2 = m.commit(main).unwrap();
    assert_ref_counts_consistent(&m);

    // Branch + divergence on both sides.
    let feat = m.create_branch("feat", main).unwrap();
    m.insert(feat, &3, &30).unwrap();
    m.commit(feat).unwrap();
    m.insert(main, &4, &40).unwrap();
    m.commit(main).unwrap();
    assert_ref_counts_consistent(&m);

    // Merge (two-parent commit).
    m.merge(feat, main).unwrap();
    assert_ref_counts_consistent(&m);

    // Rollback (cascading deletion of exclusively-owned commits).
    m.rollback_to(feat, c2).unwrap();
    assert_ref_counts_consistent(&m);

    // Branch deletion.
    m.delete_branch(feat).unwrap();
    assert_ref_counts_consistent(&m);
}

#[test]
fn gc_after_serialize_roundtrip() {
    // After serialize→deserialize, commit ref_counts are preserved and gc()
    // is idempotent. The restored B+ tree runtime rebuilds its node refs.
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &10).unwrap();
    let c1 = m.commit(main).unwrap();

    let feat = m.create_branch("feat", main).unwrap();
    m.insert(feat, &2, &20).unwrap();
    let c2 = m.commit(feat).unwrap();

    let bytes = postcard::to_allocvec(&m).unwrap();
    let mut m2: VerMap<u32, u32> = postcard::from_bytes(&bytes).unwrap();

    // gc() rebuilds the in-memory node ref counts and leaves data intact.
    m2.gc().unwrap();

    assert_eq!(m2.get(main, &1).unwrap(), Some(10));
    assert_eq!(m2.get(feat, &2).unwrap(), Some(20));

    // c1: ref_count=2 (main HEAD + feat's parent-link through c1)
    assert_eq!(m2.get_commit(c1).unwrap().ref_count, 2);
    // c2: ref_count=1 (feat HEAD)
    assert_eq!(m2.get_commit(c2).unwrap().ref_count, 1);

    // delete_branch on the deserialized map works correctly.
    m2.delete_branch(feat).unwrap();
    assert!(m2.get_commit(c2).is_none());
    assert_eq!(m2.get_commit(c1).unwrap().ref_count, 1);
    assert_eq!(m2.get(main, &1).unwrap(), Some(10));
}

// =====================================================================
// Many entries (stress test for splits/rebalancing through versioning)
// =====================================================================

#[test]
fn stress_versioned() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    let n = 500u32;

    for i in 0..n {
        m.insert(main, &i, &i).unwrap();
    }
    let c1 = m.commit(main).unwrap();

    let feat = m.create_branch("feat", main).unwrap();
    for i in 0..n {
        m.insert(feat, &i, &(i + 1000)).unwrap();
    }
    m.commit(feat).unwrap();

    // Main still has original values.
    for i in 0..n {
        assert_eq!(m.at(c1).map(|s| s.get(&i)).unwrap(), Some(i));
    }
    // Feature has updated values.
    for i in 0..n {
        assert_eq!(m.get(feat, &i).unwrap(), Some(i + 1000));
    }
}

#[test]
fn stress_many_commits() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    let mut commits = Vec::new();

    for i in 0..100u32 {
        m.insert(main, &i, &i).unwrap();
        commits.push(m.commit(main).unwrap());
    }

    // Each commit i should have keys 0..=i.
    for (i, &cid) in commits.iter().enumerate() {
        for j in 0..=(i as u32) {
            assert_eq!(m.at(cid).map(|s| s.get(&j)).unwrap(), Some(j));
        }
        // Key i+1 should not exist at this commit.
        assert_eq!(m.at(cid).map(|s| s.get(&(i as u32 + 1))).unwrap(), None);
    }
}

#[test]
fn stress_many_branches_and_gc() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &0, &0).unwrap();
    m.commit(main).unwrap();

    // Create and delete many branches.
    for i in 0..50u32 {
        let b = m.create_branch(&format!("b{i}"), main).unwrap();
        let key = i + 1;
        m.insert(b, &key, &key).unwrap();
        m.commit(b).unwrap();
        m.delete_branch(b).unwrap();
    }

    m.gc().unwrap();

    // Main unaffected.
    assert_eq!(m.get(main, &0).unwrap(), Some(0));
    // Branch-only keys are gone from main.
    for i in 1..=50u32 {
        assert_eq!(m.get(main, &i).unwrap(), None);
    }
}

// =====================================================================
// Edge cases: type variety
// =====================================================================

// =====================================================================
// New convenience APIs: branch_id, branch_name, has_uncommitted,
//                       range, iter_at_commit, get_commit
// =====================================================================

// --- branch_id ---

#[test]
fn branch_id_main() {
    let m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    assert_eq!(m.branch_id("main"), Some(main));
}

#[test]
fn branch_id_custom_branch() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    let feat = m.create_branch("feature", main).unwrap();
    assert_eq!(m.branch_id("feature"), Some(feat));
}

#[test]
fn branch_id_nonexistent() {
    let m: VerMap<u32, u32> = VerMap::new();
    let _main = m.main_branch();
    assert_eq!(m.branch_id("no_such_branch"), None);
}

#[test]
fn branch_id_after_delete() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    let b = m.create_branch("temp", main).unwrap();
    assert_eq!(m.branch_id("temp"), Some(b));
    m.delete_branch(b).unwrap();
    assert_eq!(m.branch_id("temp"), None);
}

#[test]
fn branch_id_reused_name() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    let b1 = m.create_branch("reuse", main).unwrap();
    m.delete_branch(b1).unwrap();
    let b2 = m.create_branch("reuse", main).unwrap();
    assert_eq!(m.branch_id("reuse"), Some(b2));
    assert_ne!(b1, b2);
}

// --- branch_name ---

#[test]
fn branch_name_main() {
    let m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    assert_eq!(m.branch_name(main), Some("main".to_string()));
}

#[test]
fn branch_name_custom() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    let feat = m.create_branch("my-feature", main).unwrap();
    assert_eq!(m.branch_name(feat), Some("my-feature".to_string()));
}

#[test]
fn branch_name_nonexistent() {
    let m: VerMap<u32, u32> = VerMap::new();
    let _main = m.main_branch();
    assert_eq!(m.branch_name(BranchId::from_raw(999)), None);
}

#[test]
fn branch_name_after_delete() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    let b = m.create_branch("ephemeral", main).unwrap();
    assert_eq!(m.branch_name(b), Some("ephemeral".to_string()));
    m.delete_branch(b).unwrap();
    assert_eq!(m.branch_name(b), None);
}

#[test]
fn branch_id_and_name_roundtrip() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    let names = ["alpha", "beta", "gamma"];
    for name in &names {
        m.create_branch(name, main).unwrap();
    }
    for name in &names {
        let id = m.branch_id(name).unwrap();
        assert_eq!(m.branch_name(id).unwrap(), *name);
    }
}

// --- has_uncommitted ---

#[test]
fn has_uncommitted_fresh_map() {
    let m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    // No commits and no inserts → no uncommitted changes.
    assert!(!m.has_uncommitted(main).unwrap());
}

#[test]
fn has_uncommitted_after_insert() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    m.insert(main, &1, &10).unwrap();
    assert!(m.has_uncommitted(main).unwrap());
}

#[test]
fn has_uncommitted_after_commit() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    m.insert(main, &1, &10).unwrap();
    m.commit(main).unwrap();
    assert!(!m.has_uncommitted(main).unwrap());
}

#[test]
fn has_uncommitted_after_commit_then_modify() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    m.insert(main, &1, &10).unwrap();
    m.commit(main).unwrap();
    m.insert(main, &2, &20).unwrap();
    assert!(m.has_uncommitted(main).unwrap());
}

#[test]
fn reverted_working_edits_allow_merge_and_rollback() {
    let mut m = VerMap::<u32, u32>::new();
    let main = m.main_branch();
    m.insert(main, &1, &10).unwrap();
    let head = m.commit(main).unwrap();
    let fork = m.create_branch("fork", main).unwrap();
    m.insert(main, &1, &20).unwrap();
    m.insert(main, &1, &10).unwrap();
    m.insert(fork, &1, &10).unwrap();
    assert!(m.raw_diff_uncommitted(main).unwrap().is_empty());
    assert!(!m.has_uncommitted(main).unwrap());
    assert_eq!(m.merge(fork, main).unwrap(), head);
    m.rollback_to(main, head).unwrap();
}

#[test]
fn has_uncommitted_after_discard() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    m.insert(main, &1, &10).unwrap();
    m.commit(main).unwrap();
    m.insert(main, &2, &20).unwrap();
    assert!(m.has_uncommitted(main).unwrap());
    m.discard(main).unwrap();
    assert!(!m.has_uncommitted(main).unwrap());
}

#[test]
fn has_uncommitted_on_new_branch() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    m.insert(main, &1, &10).unwrap();
    m.commit(main).unwrap();
    let feat = m.create_branch("feat", main).unwrap();
    // New branch starts clean (same root as parent head).
    assert!(!m.has_uncommitted(feat).unwrap());
    m.insert(feat, &2, &20).unwrap();
    assert!(m.has_uncommitted(feat).unwrap());
}

#[test]
fn has_uncommitted_invalid_branch() {
    let m: VerMap<u32, u32> = VerMap::new();
    let _main = m.main_branch();
    assert!(m.has_uncommitted(BranchId::from_raw(999)).is_err());
}

#[test]
fn has_uncommitted_reports_a_missing_working_root_page() {
    use crate::basic::persistent_btree::object_key;

    let mut map = VerMap::<u64, u64>::new();
    let branch = map.main_branch();
    map.insert(branch, &1, &7).unwrap();
    let head = map.get_branch(branch).unwrap();
    map.tree.nodes.remove(object_key(head.dirty_root));

    let error = map.has_uncommitted(branch).unwrap_err();
    assert!(matches!(error, VsdbError::Corrupt { .. }), "{error:?}");
}

#[test]
fn has_uncommitted_reports_a_missing_shared_root_page() {
    use crate::basic::persistent_btree::object_key;

    let mut map = VerMap::<u64, u64>::new();
    let branch = map.main_branch();
    map.insert(branch, &1, &7).unwrap();
    map.commit(branch).unwrap();
    let head = map.get_branch(branch).unwrap();
    let committed = map.get_commit(head.head).unwrap();
    assert_eq!(head.dirty_root, committed.root);
    map.tree.nodes.remove(object_key(head.dirty_root));

    let error = map.has_uncommitted(branch).unwrap_err();
    assert!(matches!(error, VsdbError::Corrupt { .. }), "{error:?}");
}

// --- range ---

#[test]
fn range_full_unbounded() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    for i in 1..=5u32 {
        m.insert(main, &i, &(i * 10)).unwrap();
    }
    let items: Vec<_> = m.range(main, ..).unwrap().collect();
    assert_eq!(items.len(), 5);
    assert_eq!(items[0], (1, 10));
    assert_eq!(items[4], (5, 50));
}

#[test]
fn range_included_both() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    for i in 1..=10u32 {
        m.insert(main, &i, &(i * 10)).unwrap();
    }
    let items: Vec<_> = m
        .range(main, (Bound::Included(&3), Bound::Included(&7)))
        .unwrap()
        .collect();
    assert_eq!(items.len(), 5);
    assert_eq!(items[0].0, 3);
    assert_eq!(items[4].0, 7);
}

#[test]
fn range_excluded_both() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    for i in 1..=10u32 {
        m.insert(main, &i, &(i * 10)).unwrap();
    }
    let items: Vec<_> = m
        .range(main, (Bound::Excluded(&3), Bound::Excluded(&7)))
        .unwrap()
        .collect();
    assert_eq!(items.len(), 3); // 4, 5, 6
    assert_eq!(items[0].0, 4);
    assert_eq!(items[2].0, 6);
}

#[test]
fn range_included_lo_excluded_hi() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    for i in 1..=10u32 {
        m.insert(main, &i, &(i * 10)).unwrap();
    }
    // [3, 7) → 3, 4, 5, 6
    let items: Vec<_> = m
        .range(main, (Bound::Included(&3), Bound::Excluded(&7)))
        .unwrap()
        .collect();
    assert_eq!(items.len(), 4);
    assert_eq!(items[0].0, 3);
    assert_eq!(items[3].0, 6);
}

#[test]
fn range_excluded_lo_included_hi() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    for i in 1..=10u32 {
        m.insert(main, &i, &(i * 10)).unwrap();
    }
    // (3, 7] → 4, 5, 6, 7
    let items: Vec<_> = m
        .range(main, (Bound::Excluded(&3), Bound::Included(&7)))
        .unwrap()
        .collect();
    assert_eq!(items.len(), 4);
    assert_eq!(items[0].0, 4);
    assert_eq!(items[3].0, 7);
}

#[test]
fn range_unbounded_lo() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    for i in 1..=10u32 {
        m.insert(main, &i, &(i * 10)).unwrap();
    }
    // [.., 5] → 1, 2, 3, 4, 5
    let items: Vec<_> = m
        .range(main, (Bound::Unbounded, Bound::Included(&5)))
        .unwrap()
        .collect();
    assert_eq!(items.len(), 5);
    assert_eq!(items[0].0, 1);
    assert_eq!(items[4].0, 5);
}

#[test]
fn range_unbounded_hi() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    for i in 1..=10u32 {
        m.insert(main, &i, &(i * 10)).unwrap();
    }
    // [6, ..] → 6, 7, 8, 9, 10
    let items: Vec<_> = m
        .range(main, (Bound::Included(&6), Bound::Unbounded))
        .unwrap()
        .collect();
    assert_eq!(items.len(), 5);
    assert_eq!(items[0].0, 6);
    assert_eq!(items[4].0, 10);
}

#[test]
fn range_empty_result() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    for i in 1..=5u32 {
        m.insert(main, &i, &(i * 10)).unwrap();
    }
    // Range with no matching keys.
    let items: Vec<_> = m
        .range(main, (Bound::Included(&100), Bound::Included(&200)))
        .unwrap()
        .collect();
    assert!(items.is_empty());
}

#[test]
fn range_empty_map() {
    let m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    let items: Vec<_> = m.range(main, ..).unwrap().collect();
    assert!(items.is_empty());
}

#[test]
fn range_on_branch() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    for i in 1..=10u32 {
        m.insert(main, &i, &(i * 10)).unwrap();
    }
    m.commit(main).unwrap();

    let feat = m.create_branch("feat", main).unwrap();
    m.insert(feat, &11, &110).unwrap();
    m.insert(feat, &12, &120).unwrap();

    // Range on feat should see all 12 keys.
    let items: Vec<_> = m
        .range(feat, (Bound::Included(&9), Bound::Unbounded))
        .unwrap()
        .collect();
    assert_eq!(items.len(), 4); // 9, 10, 11, 12
    assert_eq!(items[0].0, 9);
    assert_eq!(items[3].0, 12);

    // Range on main should only see 10 keys.
    let main_items: Vec<_> = m
        .range(main, (Bound::Included(&9), Bound::Unbounded))
        .unwrap()
        .collect();
    assert_eq!(main_items.len(), 2); // 9, 10
}

#[test]
fn range_invalid_branch() {
    let m: VerMap<u32, u32> = VerMap::new();
    let _main = m.main_branch();
    assert!(m.range(BranchId::from_raw(999), ..).is_err());
}

#[test]
fn range_single_key() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    for i in 1..=10u32 {
        m.insert(main, &i, &(i * 10)).unwrap();
    }
    // Exact single key: [5, 5]
    let items: Vec<_> = m
        .range(main, (Bound::Included(&5), Bound::Included(&5)))
        .unwrap()
        .collect();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0], (5, 50));
}

// --- iter_at_commit ---

#[test]
fn iter_at_commit_basic() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    m.insert(main, &1, &10).unwrap();
    m.insert(main, &2, &20).unwrap();
    let c1 = m.commit(main).unwrap();

    m.insert(main, &3, &30).unwrap();
    let c2 = m.commit(main).unwrap();

    // c1 should have 2 entries.
    let items1: Vec<_> = m.at(c1).map(|s| s.iter()).unwrap().collect();
    assert_eq!(items1.len(), 2);
    assert_eq!(items1, vec![(1, 10), (2, 20)]);

    // c2 should have 3 entries.
    let items2: Vec<_> = m.at(c2).map(|s| s.iter()).unwrap().collect();
    assert_eq!(items2.len(), 3);
    assert_eq!(items2, vec![(1, 10), (2, 20), (3, 30)]);
}

#[test]
fn iter_at_commit_after_remove() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    m.insert(main, &1, &10).unwrap();
    m.insert(main, &2, &20).unwrap();
    let c1 = m.commit(main).unwrap();

    m.remove(main, &1).unwrap();
    let c2 = m.commit(main).unwrap();

    let items1: Vec<_> = m.at(c1).map(|s| s.iter()).unwrap().collect();
    assert_eq!(items1.len(), 2);

    let items2: Vec<_> = m.at(c2).map(|s| s.iter()).unwrap().collect();
    assert_eq!(items2.len(), 1);
    assert_eq!(items2[0], (2, 20));
}

#[test]
fn iter_at_commit_on_branch_commit() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    m.insert(main, &1, &10).unwrap();
    m.commit(main).unwrap();

    let feat = m.create_branch("feat", main).unwrap();
    m.insert(feat, &2, &20).unwrap();
    let fc = m.commit(feat).unwrap();

    // iter_at_commit works with any commit, regardless of branch.
    let items: Vec<_> = m.at(fc).map(|s| s.iter()).unwrap().collect();
    assert_eq!(items, vec![(1, 10), (2, 20)]);
}

#[test]
fn iter_at_commit_invalid() {
    let m: VerMap<u32, u32> = VerMap::new();
    let _main = m.main_branch();
    assert!(m.at(CommitId::from_raw(999)).map(|s| s.iter()).is_err());
}

#[test]
fn iter_at_commit_ordered() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    // Insert in reverse order.
    for i in (1..=50u32).rev() {
        m.insert(main, &i, &(i * 10)).unwrap();
    }
    let c = m.commit(main).unwrap();

    let items: Vec<_> = m.at(c).map(|s| s.iter()).unwrap().collect();
    assert_eq!(items.len(), 50);
    for (idx, (k, v)) in items.iter().enumerate() {
        let expected_key = (idx + 1) as u32;
        assert_eq!(*k, expected_key);
        assert_eq!(*v, expected_key * 10);
    }
}

#[test]
fn iter_at_commit_empty_tree() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    // Commit with nothing in it (empty tree).
    // First add and remove so we have a commit with empty state.
    m.insert(main, &1, &10).unwrap();
    m.remove(main, &1).unwrap();
    let c = m.commit(main).unwrap();

    let items: Vec<_> = m.at(c).map(|s| s.iter()).unwrap().collect();
    assert!(items.is_empty());
}

// --- range_at_commit ---

#[test]
fn range_at_commit_basic() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    for i in 0..10u32 {
        m.insert(main, &i, &(i * 10)).unwrap();
    }
    let c1 = m.commit(main).unwrap();

    // Mutate after c1.
    m.insert(main, &5, &999).unwrap();
    m.insert(main, &10, &100).unwrap();
    m.commit(main).unwrap();

    // range_at_commit sees c1's state, not the latest.
    let items: Vec<(u32, u32)> = m
        .at(c1)
        .map(|s| s.range((Bound::Included(&3), Bound::Excluded(&7))))
        .unwrap()
        .collect();
    assert_eq!(items, vec![(3, 30), (4, 40), (5, 50), (6, 60)]);
}

#[test]
fn range_at_commit_empty_range() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &10).unwrap();
    let c = m.commit(main).unwrap();

    let items: Vec<(u32, u32)> = m
        .at(c)
        .map(|s| s.range((Bound::Included(&100), Bound::Excluded(&200))))
        .unwrap()
        .collect();
    assert!(items.is_empty());
}

#[test]
fn range_at_commit_unbounded() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    for i in 1..=5u32 {
        m.insert(main, &i, &i).unwrap();
    }
    let c = m.commit(main).unwrap();

    // Unbounded on both sides = full scan (same as iter_at_commit).
    let items: Vec<(u32, u32)> = m.at(c).map(|s| s.range(..)).unwrap().collect();
    assert_eq!(items.len(), 5);

    // Lower-bounded only.
    let items: Vec<(u32, u32)> = m
        .at(c)
        .map(|s| s.range((Bound::Excluded(&3), Bound::Unbounded)))
        .unwrap()
        .collect();
    assert_eq!(items, vec![(4, 4), (5, 5)]);
}

#[test]
fn range_at_commit_invalid_commit() {
    let m: VerMap<u32, u32> = VerMap::new();
    let _main = m.main_branch();
    assert!(m.at(CommitId::from_raw(999)).map(|s| s.range(..)).is_err());
}

#[test]
fn range_at_commit_on_branch() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &10).unwrap();
    m.insert(main, &2, &20).unwrap();
    m.commit(main).unwrap();

    let fork = m.create_branch("fork", main).unwrap();
    m.insert(fork, &3, &30).unwrap();
    m.insert(fork, &4, &40).unwrap();
    let fc = m.commit(fork).unwrap();

    let items: Vec<(u32, u32)> = m
        .at(fc)
        .map(|s| s.range((Bound::Included(&2), Bound::Included(&4))))
        .unwrap()
        .collect();
    assert_eq!(items, vec![(2, 20), (3, 30), (4, 40)]);
}

// --- contains_key_at_commit ---

#[test]
fn contains_key_at_commit_basic() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &10).unwrap();
    let c1 = m.commit(main).unwrap();

    m.insert(main, &2, &20).unwrap();
    m.remove(main, &1).unwrap();
    let c2 = m.commit(main).unwrap();

    // At c1: key 1 exists, key 2 does not.
    assert!(m.at(c1).map(|s| s.contains_key(&1)).unwrap());
    assert!(!m.at(c1).map(|s| s.contains_key(&2)).unwrap());

    // At c2: key 1 was removed, key 2 was added.
    assert!(!m.at(c2).map(|s| s.contains_key(&1)).unwrap());
    assert!(m.at(c2).map(|s| s.contains_key(&2)).unwrap());
}

#[test]
fn contains_key_at_commit_nonexistent_key() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &1).unwrap();
    let c = m.commit(main).unwrap();

    assert!(!m.at(c).map(|s| s.contains_key(&999)).unwrap());
}

#[test]
fn contains_key_at_commit_invalid_commit() {
    let m: VerMap<u32, u32> = VerMap::new();
    let _main = m.main_branch();
    assert!(
        m.at(CommitId::from_raw(999))
            .map(|s| s.contains_key(&1))
            .is_err()
    );
}

#[test]
fn contains_key_at_commit_on_branch() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &10).unwrap();
    m.commit(main).unwrap();

    let fork = m.create_branch("fork", main).unwrap();
    m.insert(fork, &2, &20).unwrap();
    let fc = m.commit(fork).unwrap();

    // Fork commit has both keys.
    assert!(m.at(fc).map(|s| s.contains_key(&1)).unwrap());
    assert!(m.at(fc).map(|s| s.contains_key(&2)).unwrap());

    // Main's latest commit does not have key 2.
    let mc = m.head_commit(main).unwrap().unwrap().id;
    assert!(m.at(mc).map(|s| s.contains_key(&1)).unwrap());
    assert!(!m.at(mc).map(|s| s.contains_key(&2)).unwrap());
}

#[test]
fn get_commit_basic() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    m.insert(main, &1, &10).unwrap();
    let c = m.commit(main).unwrap();

    let commit = m.get_commit(c).unwrap();
    assert_eq!(commit.id, c);
    assert!(commit.parents.is_empty()); // First commit has no parents.
    assert!(commit.timestamp_us > 0);
}

#[test]
fn get_commit_nonexistent() {
    let m: VerMap<u32, u32> = VerMap::new();
    let _main = m.main_branch();
    assert!(m.get_commit(CommitId::from_raw(999)).is_none());
}

#[test]
fn get_commit_with_parent() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    m.insert(main, &1, &10).unwrap();
    let c1 = m.commit(main).unwrap();

    m.insert(main, &2, &20).unwrap();
    let c2 = m.commit(main).unwrap();

    let commit2 = m.get_commit(c2).unwrap();
    assert_eq!(commit2.id, c2);
    assert_eq!(commit2.parents(), [c1]);
}

#[test]
fn first_commit_parents_follow_the_branch_head() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    // Forked before any commit, so this branch has no head.
    let headless = m.create_branch("headless", main).unwrap();
    m.insert(main, &1, &10).unwrap();
    let c1 = m.commit(main).unwrap();
    assert!(m.get_commit(c1).unwrap().parents().is_empty());

    let fork = m.create_branch("fork", main).unwrap();
    m.insert(fork, &2, &20).unwrap();
    let c2 = m.commit(fork).unwrap();
    assert_eq!(m.get_commit(c2).unwrap().parents(), [c1]);

    m.insert(headless, &3, &30).unwrap();
    let c3 = m.commit(headless).unwrap();
    assert!(m.get_commit(c3).unwrap().parents().is_empty());
}

#[test]
fn get_commit_merge_commit() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &10).unwrap();
    m.commit(main).unwrap();

    let feat = m.create_branch("feat", main).unwrap();
    m.insert(feat, &2, &20).unwrap();
    m.commit(feat).unwrap();

    m.insert(main, &3, &30).unwrap();
    m.commit(main).unwrap();

    let merge_id = m.merge(feat, main).unwrap();
    let merge_commit = m.get_commit(merge_id).unwrap();
    assert_eq!(merge_commit.id, merge_id);
    assert_eq!(merge_commit.parents.len(), 2);
}

#[test]
fn get_commit_timestamp_uss_increase() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    m.insert(main, &1, &1).unwrap();
    let c1 = m.commit(main).unwrap();
    m.insert(main, &2, &2).unwrap();
    let c2 = m.commit(main).unwrap();

    let t1 = m.get_commit(c1).unwrap().timestamp_us;
    let t2 = m.get_commit(c2).unwrap().timestamp_us;
    assert!(t2 >= t1);
}

#[test]
fn get_commit_matches_head_commit() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    m.insert(main, &1, &10).unwrap();
    let c = m.commit(main).unwrap();

    let via_get = m.get_commit(c).unwrap();
    let via_head = m.head_commit(main).unwrap().unwrap();
    assert_eq!(via_get.id, via_head.id);
    assert_eq!(via_get.parents, via_head.parents);
    assert_eq!(via_get.timestamp_us, via_head.timestamp_us);
}

// =====================================================================
// Edge cases: type variety
// =====================================================================

#[test]
fn string_keys_and_values() {
    let mut m: VerMap<String, String> = VerMap::new();
    let main = m.main_branch();
    m.insert(main, &"hello".to_string(), &"world".to_string())
        .unwrap();
    m.commit(main).unwrap();
    assert_eq!(
        m.get(main, &"hello".to_string()).unwrap(),
        Some("world".to_string())
    );
}

#[test]
fn u64_keys() {
    let mut m: VerMap<u64, u64> = VerMap::new();
    let main = m.main_branch();
    let max = u64::MAX;
    let mid = u64::MAX / 2;
    m.insert(main, &max, &42).unwrap();
    m.insert(main, &0, &0).unwrap();
    m.insert(main, &mid, &21).unwrap();
    m.commit(main).unwrap();

    assert_eq!(m.get(main, &max).unwrap(), Some(42));
    assert_eq!(m.get(main, &0).unwrap(), Some(0));

    // Iteration should be in ascending order.
    let items: Vec<(u64, u64)> = m.iter(main).unwrap().collect();
    assert_eq!(items.len(), 3);
    assert!(items[0].0 < items[1].0);
    assert!(items[1].0 < items[2].0);
}

// =====================================================================
// main_branch, new_with_main, set_main_branch
// =====================================================================

#[test]
fn main_branch_default_is_one() {
    let m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    assert_eq!(main, BranchId::from_raw(1));
}

#[test]
fn new_with_main_custom_name() {
    let mut m: VerMap<u32, u32> = VerMap::new_with_main("genesis");
    let main = m.main_branch();

    // The initial branch works normally.
    m.insert(main, &1, &100).unwrap();
    m.commit(main).unwrap();
    assert_eq!(m.get(main, &1).unwrap(), Some(100));

    // Listed branch has the custom name.
    let branches = m.list_branches();
    assert_eq!(branches.len(), 1);
    assert_eq!(branches[0].1, "genesis");
}

#[test]
fn new_with_main_cannot_delete_initial() {
    let m: VerMap<u32, u32> = VerMap::new_with_main("canonical");
    let main = m.main_branch();
    // Cannot remove the initial main, regardless of name.
    assert!(m.clone().delete_branch(main).is_err());
}

#[test]
fn set_main_branch_switches_protection() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    let old_main = main;

    // Create a fork.
    m.insert(main, &1, &1).unwrap();
    m.commit(main).unwrap();
    let fork = m.create_branch("fork", main).unwrap();

    // Promote fork to main.
    m.set_main_branch(fork).unwrap();
    assert_eq!(m.main_branch(), fork);

    // Old main is now deletable.
    m.delete_branch(old_main).unwrap();

    // New main is protected.
    assert!(m.delete_branch(fork).is_err());
}

#[test]
fn set_main_branch_nonexistent_fails() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let _main = m.main_branch();
    assert!(m.set_main_branch(BranchId::from_raw(999)).is_err());
}

#[test]
fn set_main_branch_idempotent() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    // Setting main to itself is a no-op.
    m.set_main_branch(main).unwrap();
    assert_eq!(m.main_branch(), main);
}

#[test]
fn set_main_branch_persists_across_operations() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &10).unwrap();
    m.commit(main).unwrap();

    let fork = m.create_branch("fork", main).unwrap();
    m.insert(fork, &2, &20).unwrap();
    m.commit(fork).unwrap();

    m.set_main_branch(fork).unwrap();

    // Subsequent operations respect the new main.
    let another = m.create_branch("another", fork).unwrap();
    m.insert(another, &3, &30).unwrap();
    m.commit(another).unwrap();

    // Can delete old main and non-main branches.
    m.delete_branch(main).unwrap();
    m.delete_branch(another).unwrap();

    // Cannot delete the new main.
    assert!(m.delete_branch(fork).is_err());
    assert_eq!(m.main_branch(), fork);
}

#[test]
fn set_main_branch_divergent_switch() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    // Build primary branch: b0 -> b1 -> b2
    m.insert(main, &0, &0).unwrap();
    let b0 = m.commit(main).unwrap();
    m.insert(main, &1, &1).unwrap();
    m.commit(main).unwrap();
    m.insert(main, &2, &2).unwrap();
    let b2 = m.commit(main).unwrap();

    // Competing fork from b0, longer: b0 -> f1 -> f2 -> f3
    let fork = m.create_branch("fork", main).unwrap();
    m.rollback_to(fork, b0).unwrap();
    for i in 10..13u32 {
        m.insert(fork, &i, &i).unwrap();
        m.commit(fork).unwrap();
    }
    let fork_tip = m.head_commit(fork).unwrap().unwrap().id;

    // Fork is longer — switch primary branch.
    let lca = m.fork_point(b2, fork_tip).unwrap();
    let main_len = m.commit_distance(b2, lca).unwrap();
    let fork_len = m.commit_distance(fork_tip, lca).unwrap();
    assert!(fork_len > main_len);

    // Switch primary branch.
    m.set_main_branch(fork).unwrap();
    assert_eq!(m.main_branch(), fork);

    // Old branch is now deletable.
    m.delete_branch(main).unwrap();
}

// =====================================================================
// fork_point & commit_distance
// =====================================================================

#[test]
fn fork_point_basic_diverge() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    // Main: c1 -> c2 -> c3
    m.insert(main, &1, &10).unwrap();
    let _c1 = m.commit(main).unwrap();
    m.insert(main, &2, &20).unwrap();
    let c2 = m.commit(main).unwrap();
    m.insert(main, &3, &30).unwrap();
    let c3 = m.commit(main).unwrap();

    // Fork at c2: c2 -> f1 -> f2 -> f3 -> f4
    let fork = m.create_branch("fork", main).unwrap();
    m.rollback_to(fork, c2).unwrap();
    m.insert(fork, &10, &100).unwrap();
    let _f1 = m.commit(fork).unwrap();
    m.insert(fork, &11, &110).unwrap();
    let _f2 = m.commit(fork).unwrap();
    m.insert(fork, &12, &120).unwrap();
    let _f3 = m.commit(fork).unwrap();
    m.insert(fork, &13, &130).unwrap();
    let f4 = m.commit(fork).unwrap();

    let lca = m.fork_point(c3, f4).unwrap();
    assert_eq!(lca, c2);

    // main ahead by 1, fork ahead by 4
    assert_eq!(m.commit_distance(c3, c2), Some(1));
    assert_eq!(m.commit_distance(f4, c2), Some(4));
}

#[test]
fn fork_point_same_commit() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &10).unwrap();
    let c1 = m.commit(main).unwrap();

    // fork_point of a commit with itself should be itself
    assert_eq!(m.fork_point(c1, c1), Some(c1));
}

#[test]
fn fork_point_linear_ancestor() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    // c1 -> c2 -> c3, all on main, no branching
    m.insert(main, &1, &1).unwrap();
    let c1 = m.commit(main).unwrap();
    m.insert(main, &2, &2).unwrap();
    let c2 = m.commit(main).unwrap();
    m.insert(main, &3, &3).unwrap();
    let c3 = m.commit(main).unwrap();

    // LCA of c3 and c1 in a linear chain should be c1
    assert_eq!(m.fork_point(c3, c1), Some(c1));
    assert_eq!(m.fork_point(c1, c3), Some(c1));

    // LCA of c3 and c2 should be c2
    assert_eq!(m.fork_point(c3, c2), Some(c2));
}

#[test]
fn fork_point_after_merge() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    // Main: c1 -> c2
    m.insert(main, &1, &10).unwrap();
    let c1 = m.commit(main).unwrap();
    m.insert(main, &2, &20).unwrap();
    let _c2 = m.commit(main).unwrap();

    // Fork at c1, add one commit
    let fork = m.create_branch("fork", main).unwrap();
    m.rollback_to(fork, c1).unwrap();
    m.insert(fork, &3, &30).unwrap();
    m.commit(fork).unwrap();

    // Merge fork into main -> creates merge commit
    let merge_id = m.merge(fork, main).unwrap();

    // Continue on main after merge
    m.insert(main, &4, &40).unwrap();
    let c_post = m.commit(main).unwrap();

    // fork_point between post-merge commit and merge commit itself
    assert_eq!(m.fork_point(c_post, merge_id), Some(merge_id));
    assert_eq!(m.commit_distance(c_post, merge_id), Some(1));
}

#[test]
fn fork_point_multiple_forks() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    // Main: c1 -> c2 -> c3
    m.insert(main, &1, &1).unwrap();
    let c1 = m.commit(main).unwrap();
    m.insert(main, &2, &2).unwrap();
    let c2 = m.commit(main).unwrap();
    m.insert(main, &3, &3).unwrap();
    let c3 = m.commit(main).unwrap();

    // Fork A from c1: c1 -> a1 -> a2
    let fa = m.create_branch("fa", main).unwrap();
    m.rollback_to(fa, c1).unwrap();
    m.insert(fa, &10, &10).unwrap();
    m.commit(fa).unwrap();
    m.insert(fa, &11, &11).unwrap();
    let a2 = m.commit(fa).unwrap();

    // Fork B from c2: c2 -> b1 -> b2 -> b3
    let fb = m.create_branch("fb", main).unwrap();
    m.rollback_to(fb, c2).unwrap();
    m.insert(fb, &20, &20).unwrap();
    m.commit(fb).unwrap();
    m.insert(fb, &21, &21).unwrap();
    m.commit(fb).unwrap();
    m.insert(fb, &22, &22).unwrap();
    let b3 = m.commit(fb).unwrap();

    // fork_point(a2, b3) should be c1 (deepest common ancestor)
    assert_eq!(m.fork_point(a2, b3), Some(c1));

    // fork_point(c3, a2) should be c1
    assert_eq!(m.fork_point(c3, a2), Some(c1));

    // fork_point(c3, b3) should be c2
    assert_eq!(m.fork_point(c3, b3), Some(c2));

    // Compare fork lengths vs main
    let lca_a = m.fork_point(c3, a2).unwrap();
    let lca_b = m.fork_point(c3, b3).unwrap();
    // Main is 2 ahead of c1, fork A is 2 ahead of c1
    assert_eq!(m.commit_distance(c3, lca_a), Some(2));
    assert_eq!(m.commit_distance(a2, lca_a), Some(2));
    // Main is 1 ahead of c2, fork B is 3 ahead of c2
    assert_eq!(m.commit_distance(c3, lca_b), Some(1));
    assert_eq!(m.commit_distance(b3, lca_b), Some(3));
}

#[test]
fn fork_point_symmetric() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &1).unwrap();
    let c1 = m.commit(main).unwrap();

    let fork = m.create_branch("fork", main).unwrap();
    m.insert(fork, &2, &2).unwrap();
    let f1 = m.commit(fork).unwrap();

    m.insert(main, &3, &3).unwrap();
    let c2 = m.commit(main).unwrap();

    // fork_point should be symmetric
    assert_eq!(m.fork_point(c2, f1), m.fork_point(f1, c2));
    assert_eq!(m.fork_point(c2, f1), Some(c1));
}

#[test]
fn fork_point_nonexistent_commit() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &1).unwrap();
    let c1 = m.commit(main).unwrap();

    // Nonexistent commit ID should yield None
    assert_eq!(m.fork_point(c1, CommitId::from_raw(99999)), None);
    assert_eq!(m.fork_point(CommitId::from_raw(99999), c1), None);

    // Two identical nonexistent IDs must not be reported as their own
    // fork point.
    assert_eq!(
        m.fork_point(CommitId::from_raw(99999), CommitId::from_raw(99999)),
        None
    );
}

#[test]
fn commit_distance_self_is_zero() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &1).unwrap();
    let c1 = m.commit(main).unwrap();
    m.insert(main, &2, &2).unwrap();
    let c2 = m.commit(main).unwrap();

    assert_eq!(m.commit_distance(c1, c1), Some(0));
    assert_eq!(m.commit_distance(c2, c2), Some(0));
}

#[test]
fn commit_distance_linear_chain() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &1).unwrap();
    let c1 = m.commit(main).unwrap();
    m.insert(main, &2, &2).unwrap();
    let c2 = m.commit(main).unwrap();
    m.insert(main, &3, &3).unwrap();
    let c3 = m.commit(main).unwrap();
    m.insert(main, &4, &4).unwrap();
    let c4 = m.commit(main).unwrap();
    m.insert(main, &5, &5).unwrap();
    let c5 = m.commit(main).unwrap();

    assert_eq!(m.commit_distance(c5, c1), Some(4));
    assert_eq!(m.commit_distance(c5, c2), Some(3));
    assert_eq!(m.commit_distance(c5, c3), Some(2));
    assert_eq!(m.commit_distance(c5, c4), Some(1));
    assert_eq!(m.commit_distance(c5, c5), Some(0));
    assert_eq!(m.commit_distance(c3, c1), Some(2));
    assert_eq!(m.commit_distance(c2, c1), Some(1));
}

#[test]
fn commit_distance_not_ancestor_returns_none() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    // c1 -> c2 on main
    m.insert(main, &1, &1).unwrap();
    let c1 = m.commit(main).unwrap();
    m.insert(main, &2, &2).unwrap();
    let c2 = m.commit(main).unwrap();

    // Fork at c1: f1
    let fork = m.create_branch("fork", main).unwrap();
    m.rollback_to(fork, c1).unwrap();
    m.insert(fork, &10, &10).unwrap();
    let f1 = m.commit(fork).unwrap();

    // c2 and f1 are siblings, neither is ancestor of the other
    assert_eq!(m.commit_distance(c2, f1), None);
    assert_eq!(m.commit_distance(f1, c2), None);

    // reversed direction: ancestor -> descendant returns None
    assert_eq!(m.commit_distance(c1, c2), None);
}

#[test]
fn commit_distance_nonexistent_commit() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &1).unwrap();
    let c1 = m.commit(main).unwrap();

    // from is nonexistent
    assert_eq!(m.commit_distance(CommitId::from_raw(99999), c1), None);

    // ancestor is nonexistent (can never be reached)
    assert_eq!(m.commit_distance(c1, CommitId::from_raw(99999)), None);

    // Two identical nonexistent IDs must not report distance 0.
    assert_eq!(
        m.commit_distance(CommitId::from_raw(99999), CommitId::from_raw(99999)),
        None
    );

    // NO_COMMIT sentinels are not commits either.
    assert_eq!(m.commit_distance(NO_COMMIT, NO_COMMIT), None);
}

#[test]
fn commit_distance_after_merge_follows_first_parent() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    // Main: c1 -> c2 -> c3
    m.insert(main, &1, &1).unwrap();
    let c1 = m.commit(main).unwrap();
    m.insert(main, &2, &2).unwrap();
    let c2 = m.commit(main).unwrap();
    m.insert(main, &3, &3).unwrap();
    let c3 = m.commit(main).unwrap();

    // Fork from c1: f1 -> f2
    let fork = m.create_branch("fork", main).unwrap();
    m.rollback_to(fork, c1).unwrap();
    m.insert(fork, &10, &10).unwrap();
    let _f1 = m.commit(fork).unwrap();
    m.insert(fork, &11, &11).unwrap();
    let _f2 = m.commit(fork).unwrap();

    // Merge fork into main -> merge commit M
    // M.parents = [c3 (target/first-parent), f2 (source)]
    let merge = m.merge(fork, main).unwrap();

    // commit_distance follows first-parent, so M -> c3 -> c2 -> c1
    assert_eq!(m.commit_distance(merge, c3), Some(1));
    assert_eq!(m.commit_distance(merge, c2), Some(2));
    assert_eq!(m.commit_distance(merge, c1), Some(3));

    // The merge parent (f2) is NOT on the first-parent chain
    assert_eq!(m.commit_distance(merge, _f2), None);
}

#[test]
fn longest_branch_scenario() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    // Main branch (primary): b0 -> b1 -> b2 -> b3 -> b4
    m.insert(main, &0, &0).unwrap();
    let b0 = m.commit(main).unwrap();
    m.insert(main, &1, &1).unwrap();
    let b1 = m.commit(main).unwrap();
    m.insert(main, &2, &2).unwrap();
    let _b2 = m.commit(main).unwrap();
    m.insert(main, &3, &3).unwrap();
    let _b3 = m.commit(main).unwrap();
    m.insert(main, &4, &4).unwrap();
    let b4 = m.commit(main).unwrap();

    // Fork A diverges at b1: b1 -> a1 -> a2  (2 commits)
    let chain_a = m.create_branch("chain_a", main).unwrap();
    m.rollback_to(chain_a, b1).unwrap();
    m.insert(chain_a, &100, &100).unwrap();
    m.commit(chain_a).unwrap();
    m.insert(chain_a, &101, &101).unwrap();
    let a_tip = m.commit(chain_a).unwrap();

    // Fork B diverges at b0: b0 -> x1 -> x2 -> x3 -> x4 -> x5 -> x6  (6 commits)
    let chain_b = m.create_branch("chain_b", main).unwrap();
    m.rollback_to(chain_b, b0).unwrap();
    for i in 200..206 {
        m.insert(chain_b, &i, &i).unwrap();
        m.commit(chain_b).unwrap();
    }
    let b_tip = m.head_commit(chain_b).unwrap().unwrap().id;

    // Determine which fork is longest (most commits ahead)
    let lca_a = m.fork_point(b4, a_tip).unwrap();
    let lca_b = m.fork_point(b4, b_tip).unwrap();
    assert_eq!(lca_a, b1); // forked at b1
    assert_eq!(lca_b, b0); // forked at b0

    let main_ahead_of_a = m.commit_distance(b4, lca_a).unwrap(); // 3
    let fork_a_ahead = m.commit_distance(a_tip, lca_a).unwrap(); // 2
    let main_ahead_of_b = m.commit_distance(b4, lca_b).unwrap(); // 4
    let fork_b_ahead = m.commit_distance(b_tip, lca_b).unwrap(); // 6

    assert_eq!(main_ahead_of_a, 3);
    assert_eq!(fork_a_ahead, 2);
    assert_eq!(main_ahead_of_b, 4);
    assert_eq!(fork_b_ahead, 6);

    // Main beats fork A (3 > 2), but fork B beats main (6 > 4)
    assert!(main_ahead_of_a > fork_a_ahead);
    assert!(fork_b_ahead > main_ahead_of_b);
}

#[test]
fn fork_point_deep_chain() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    // Build a chain of 50 commits on main
    let mut commits = Vec::new();
    for i in 0..50u32 {
        m.insert(main, &i, &i).unwrap();
        commits.push(m.commit(main).unwrap());
    }

    // Fork at commit 10, add 30 commits
    let fork = m.create_branch("fork", main).unwrap();
    m.rollback_to(fork, commits[10]).unwrap();
    for i in 100..130u32 {
        m.insert(fork, &i, &i).unwrap();
        m.commit(fork).unwrap();
    }
    let fork_tip = m.head_commit(fork).unwrap().unwrap().id;
    let main_tip = *commits.last().unwrap();

    let lca = m.fork_point(main_tip, fork_tip).unwrap();
    assert_eq!(lca, commits[10]);

    // main: 39 commits ahead (index 11..49)
    assert_eq!(m.commit_distance(main_tip, lca), Some(39));
    // fork: 30 commits ahead
    assert_eq!(m.commit_distance(fork_tip, lca), Some(30));
}

// =====================================================================
// Diff
// =====================================================================

#[test]
fn diff_commits_basic() {
    let mut m: VerMap<u32, String> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &"a".into()).unwrap();
    m.insert(main, &2, &"b".into()).unwrap();
    let c1 = m.commit(main).unwrap();

    m.insert(main, &2, &"B".into()).unwrap(); // modify
    m.insert(main, &3, &"c".into()).unwrap(); // add
    m.remove(main, &1).unwrap(); // remove
    let c2 = m.commit(main).unwrap();

    let diff = m.diff_commits(c1, c2).unwrap();
    assert_eq!(diff.len(), 3);

    use super::diff::DiffEntry;
    // Diff is in ascending key order.
    assert!(matches!(&diff[0], DiffEntry::Removed { key, .. } if *key == 1));
    assert!(matches!(&diff[1], DiffEntry::Modified { key, .. } if *key == 2));
    assert!(matches!(&diff[2], DiffEntry::Added { key, .. } if *key == 3));
}

#[test]
fn diff_commits_identical() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &10).unwrap();
    let c1 = m.commit(main).unwrap();

    let diff = m.diff_commits(c1, c1).unwrap();
    assert!(diff.is_empty());
}

#[test]
fn diff_uncommitted_changes() {
    let mut m: VerMap<u32, String> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &"a".into()).unwrap();
    m.insert(main, &2, &"b".into()).unwrap();
    let _c1 = m.commit(main).unwrap();

    // Make uncommitted changes.
    m.insert(main, &3, &"c".into()).unwrap();
    m.remove(main, &1).unwrap();

    let diff = m.diff_uncommitted(main).unwrap();
    assert_eq!(diff.len(), 2);

    use super::diff::DiffEntry;
    assert!(matches!(&diff[0], DiffEntry::Removed { key, .. } if *key == 1));
    assert!(matches!(&diff[1], DiffEntry::Added { key, .. } if *key == 3));
}

#[test]
fn diff_uncommitted_no_changes() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &10).unwrap();
    let _c1 = m.commit(main).unwrap();

    let diff = m.diff_uncommitted(main).unwrap();
    assert!(diff.is_empty());
}

#[test]
fn diff_from_empty() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    // First commit with some data.
    m.insert(main, &1, &10).unwrap();
    m.insert(main, &2, &20).unwrap();

    // Diff of uncommitted from empty HEAD.
    let diff = m.diff_uncommitted(main).unwrap();
    assert_eq!(diff.len(), 2);

    use super::diff::DiffEntry;
    assert!(matches!(&diff[0], DiffEntry::Added { .. }));
    assert!(matches!(&diff[1], DiffEntry::Added { .. }));
}

#[test]
fn diff_across_branches() {
    let mut m: VerMap<u32, String> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &"a".into()).unwrap();
    m.insert(main, &2, &"b".into()).unwrap();
    let c1 = m.commit(main).unwrap();

    // Fork and diverge.
    let feat = m.create_branch("feat", main).unwrap();
    m.insert(feat, &1, &"A".into()).unwrap();
    m.insert(feat, &3, &"c".into()).unwrap();
    let c2 = m.commit(feat).unwrap();

    // Diff between the two branch heads.
    let diff = m.diff_commits(c1, c2).unwrap();
    assert_eq!(diff.len(), 2);

    use super::diff::DiffEntry;
    assert!(matches!(&diff[0], DiffEntry::Modified { key, .. } if *key == 1));
    assert!(matches!(&diff[1], DiffEntry::Added { key, .. } if *key == 3));
}

#[test]
fn diff_large_dataset() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    // Commit 100 entries.
    for i in 0..100u32 {
        m.insert(main, &i, &(i * 10)).unwrap();
    }
    let c1 = m.commit(main).unwrap();

    // Modify some, add some, remove some.
    for i in 0..10u32 {
        m.remove(main, &i).unwrap();
    }
    for i in 50..60u32 {
        m.insert(main, &i, &(i * 100)).unwrap();
    }
    for i in 100..110u32 {
        m.insert(main, &i, &(i * 10)).unwrap();
    }
    let c2 = m.commit(main).unwrap();

    let diff = m.diff_commits(c1, c2).unwrap();

    use super::diff::DiffEntry;
    let removed: Vec<_> = diff
        .iter()
        .filter(|d| matches!(d, DiffEntry::Removed { .. }))
        .collect();
    let modified: Vec<_> = diff
        .iter()
        .filter(|d| matches!(d, DiffEntry::Modified { .. }))
        .collect();
    let added: Vec<_> = diff
        .iter()
        .filter(|d| matches!(d, DiffEntry::Added { .. }))
        .collect();

    assert_eq!(removed.len(), 10);
    assert_eq!(modified.len(), 10);
    assert_eq!(added.len(), 10);
}

#[test]
fn diff_all_removed() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &10).unwrap();
    m.insert(main, &2, &20).unwrap();
    m.insert(main, &3, &30).unwrap();
    let c1 = m.commit(main).unwrap();

    m.remove(main, &1).unwrap();
    m.remove(main, &2).unwrap();
    m.remove(main, &3).unwrap();
    let c2 = m.commit(main).unwrap();

    let diff = m.diff_commits(c1, c2).unwrap();
    assert_eq!(diff.len(), 3);

    use super::diff::DiffEntry;
    assert!(diff.iter().all(|d| matches!(d, DiffEntry::Removed { .. })));
}

#[test]
fn diff_reverse_direction() {
    let mut m: VerMap<u32, String> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &"a".into()).unwrap();
    let c1 = m.commit(main).unwrap();

    m.insert(main, &2, &"b".into()).unwrap();
    let c2 = m.commit(main).unwrap();

    // Forward: key 2 was added.
    let fwd = m.diff_commits(c1, c2).unwrap();
    // Reverse: key 2 was removed.
    let rev = m.diff_commits(c2, c1).unwrap();

    use super::diff::DiffEntry;
    assert!(matches!(&fwd[0], DiffEntry::Added { .. }));
    assert!(matches!(&rev[0], DiffEntry::Removed { .. }));
}

// =========================================================================
// VerMapWithProof tests (feature = "merkle")
// =========================================================================

mod proof_tests {
    use crate::trie::{MptCalc, VerMapWithProof};
    use crate::versioned::map::VerMap;

    type Vm = VerMap<u32, String>;
    type Vp = VerMapWithProof<u32, String, MptCalc>;

    fn new_proof() -> Vp {
        Vp::new()
    }

    #[test]
    fn test_basic_merkle_root() {
        let mut vp = new_proof();
        let main = vp.map().main_branch();

        vp.map_mut().insert(main, &1, &"hello".into()).unwrap();
        vp.map_mut().insert(main, &2, &"world".into()).unwrap();
        let _c1 = vp.map_mut().commit(main).unwrap();

        let hash = vp.merkle_root(main).unwrap();
        assert_eq!(hash.len(), 32);
    }

    #[test]
    fn test_merkle_root_deterministic() {
        let mut vp1 = new_proof();
        let main1 = vp1.map().main_branch();
        vp1.map_mut().insert(main1, &1, &"a".into()).unwrap();
        vp1.map_mut().insert(main1, &2, &"b".into()).unwrap();
        let _c1 = vp1.map_mut().commit(main1).unwrap();
        let hash1 = vp1.merkle_root(main1).unwrap();

        let mut vp2 = new_proof();
        let main2 = vp2.map().main_branch();
        vp2.map_mut().insert(main2, &1, &"a".into()).unwrap();
        vp2.map_mut().insert(main2, &2, &"b".into()).unwrap();
        let _c2 = vp2.map_mut().commit(main2).unwrap();
        let hash2 = vp2.merkle_root(main2).unwrap();

        assert_eq!(hash1, hash2);
    }

    #[test]
    fn test_incremental_update() {
        let mut vp = new_proof();
        let main = vp.map().main_branch();

        vp.map_mut().insert(main, &1, &"a".into()).unwrap();
        vp.map_mut().insert(main, &2, &"b".into()).unwrap();
        let _c1 = vp.map_mut().commit(main).unwrap();
        let hash1 = vp.merkle_root(main).unwrap();

        vp.map_mut().insert(main, &2, &"B".into()).unwrap();
        let _c2 = vp.map_mut().commit(main).unwrap();
        let hash2 = vp.merkle_root(main).unwrap();

        assert_ne!(hash1, hash2);
    }

    #[test]
    fn test_merkle_root_at_commit() {
        let mut vp = new_proof();
        let main = vp.map().main_branch();

        vp.map_mut().insert(main, &1, &"a".into()).unwrap();
        let c1 = vp.map_mut().commit(main).unwrap();

        vp.map_mut().insert(main, &2, &"b".into()).unwrap();
        let c2 = vp.map_mut().commit(main).unwrap();

        let h1 = vp.merkle_root_at_commit(c1).unwrap();
        let h2 = vp.merkle_root_at_commit(c2).unwrap();
        assert_ne!(h1, h2);

        let h1_again = vp.merkle_root_at_commit(c1).unwrap();
        assert_eq!(h1, h1_again);
    }

    #[test]
    fn test_branch_isolation() {
        let mut vp = new_proof();
        let main = vp.map().main_branch();

        vp.map_mut().insert(main, &1, &"a".into()).unwrap();
        vp.map_mut().insert(main, &2, &"b".into()).unwrap();
        let _c1 = vp.map_mut().commit(main).unwrap();

        let feat = vp.map_mut().create_branch("feat", main).unwrap();
        vp.map_mut().insert(feat, &3, &"c".into()).unwrap();
        let _c2 = vp.map_mut().commit(feat).unwrap();

        let hash_main = vp.merkle_root(main).unwrap();
        let hash_feat = vp.merkle_root(feat).unwrap();
        assert_ne!(hash_main, hash_feat);
    }

    #[test]
    fn test_uncommitted_changes() {
        let mut vp = new_proof();
        let main = vp.map().main_branch();

        vp.map_mut().insert(main, &1, &"a".into()).unwrap();
        let _c1 = vp.map_mut().commit(main).unwrap();
        let hash_committed = vp.merkle_root(main).unwrap();

        vp.map_mut().insert(main, &2, &"b".into()).unwrap();
        let hash_dirty = vp.merkle_root(main).unwrap();
        assert_ne!(hash_committed, hash_dirty);
    }

    #[test]
    fn test_from_existing_map() {
        let mut m: Vm = VerMap::new();
        let main = m.main_branch();
        m.insert(main, &1, &"hello".into()).unwrap();
        m.insert(main, &2, &"world".into()).unwrap();
        let _c1 = m.commit(main).unwrap();

        let mut vp = Vp::from_map(m);
        let hash = vp.merkle_root(main).unwrap();
        assert_eq!(hash.len(), 32);
    }

    #[test]
    fn test_explicit_cache_save_load() {
        let map_bytes;
        let hash1;

        {
            let mut vp = new_proof();
            let main = vp.map().main_branch();
            vp.map_mut().insert(main, &1, &"a".into()).unwrap();
            vp.map_mut().insert(main, &2, &"b".into()).unwrap();
            let _c1 = vp.map_mut().commit(main).unwrap();
            hash1 = vp.merkle_root(main).unwrap();

            // Serialize the VerMap metadata so we can recreate a handle
            // to the same persistent data (simulates process restart).
            map_bytes = postcard::to_allocvec(vp.map()).unwrap();

            vp.save_cache(_c1).unwrap();
        }

        {
            // Deserialize recreates a handle with the same instance_id,
            // pointing to the same persistent data.
            let map: Vm = postcard::from_bytes(&map_bytes).unwrap();
            let br = map.main_branch();

            // from_map auto-loads the cache saved at the explicit checkpoint.
            let mut vp = Vp::from_map(map);

            // merkle_root should produce the same hash — from cache, not
            // a full rebuild.
            let hash_restored = vp.merkle_root(br).unwrap();
            assert_eq!(hash1, hash_restored);
        }
    }

    #[test]
    fn test_loaded_cache_root_is_unchanged() {
        // Loading a checkpoint and querying it preserves its root.
        let map_bytes;
        let hash1;

        {
            let mut vp = new_proof();
            let main = vp.map().main_branch();
            vp.map_mut().insert(main, &1, &"x".into()).unwrap();
            let _c1 = vp.map_mut().commit(main).unwrap();
            hash1 = vp.merkle_root(main).unwrap();
            map_bytes = postcard::to_allocvec(vp.map()).unwrap();
            vp.save_cache(_c1).unwrap();
        }

        {
            let map: Vm = postcard::from_bytes(&map_bytes).unwrap();
            let br = map.main_branch();
            let mut vp = Vp::from_map(map);

            // Trie was loaded from cache.  Calling merkle_root on the
            // same commit should be a cache hit.
            let h = vp.merkle_root(br).unwrap();
            assert_eq!(hash1, h);

            // No implicit save on Drop.
        }
    }

    #[test]
    fn test_auto_cache_incremental_catchup() {
        // After loading a stale cache, the trie catches up via diff.
        let map_bytes;
        let hash1;

        {
            let mut vp = new_proof();
            let main = vp.map().main_branch();
            vp.map_mut().insert(main, &1, &"a".into()).unwrap();
            let _c1 = vp.map_mut().commit(main).unwrap();
            hash1 = vp.merkle_root(main).unwrap();
            map_bytes = postcard::to_allocvec(vp.map()).unwrap();
            vp.save_cache(_c1).unwrap();
        }

        // Mutate the map WITHOUT a VerMapWithProof wrapper (simulates
        // external writes between process restarts).
        let map_bytes2;
        let hash2;
        {
            let mut map: Vm = postcard::from_bytes(&map_bytes).unwrap();
            let br = map.main_branch();
            map.insert(br, &3, &"c".into()).unwrap();
            let _c2 = map.commit(br).unwrap();
            map_bytes2 = postcard::to_allocvec(&map).unwrap();

            // Compute expected hash via a fresh (no-cache) VerMapWithProof.
            let mut vp_fresh = Vp::from_map(map);
            hash2 = vp_fresh.merkle_root(br).unwrap();
            assert_ne!(hash1, hash2);
        }

        {
            // Reload map; from_map auto-loads stale cache at c1.
            let map: Vm = postcard::from_bytes(&map_bytes2).unwrap();
            let br = map.main_branch();
            let mut vp = Vp::from_map(map);

            // merkle_root catches up via incremental diff (c1 → c2).
            let h = vp.merkle_root(br).unwrap();
            assert_eq!(hash2, h);
        }
    }

    #[test]
    fn test_merge_determinism() {
        let mut vp = new_proof();
        let main = vp.map().main_branch();

        vp.map_mut().insert(main, &1, &"a".into()).unwrap();
        vp.map_mut().insert(main, &2, &"b".into()).unwrap();
        let _c1 = vp.map_mut().commit(main).unwrap();

        let feat = vp.map_mut().create_branch("feat", main).unwrap();
        vp.map_mut().insert(feat, &3, &"c".into()).unwrap();
        let _c2 = vp.map_mut().commit(feat).unwrap();

        let _merge_commit = vp.map_mut().merge(feat, main).unwrap();

        let hash_main = vp.merkle_root(main).unwrap();
        let hash_feat = vp.merkle_root(feat).unwrap();
        assert_eq!(hash_main, hash_feat);
    }

    #[test]
    fn test_empty_map_merkle_root() {
        let mut vp = new_proof();
        let main = vp.map().main_branch();

        vp.map_mut().commit(main).unwrap();
        let hash = vp.merkle_root(main).unwrap();
        assert_eq!(hash.len(), 32);
    }

    /// Regression test: calling `merkle_root` twice with the same dirty
    /// state must return the same hash (no double-apply of dirty diff).
    #[test]
    fn test_merkle_root_idempotent_with_dirty() {
        let mut vp = new_proof();
        let main = vp.map().main_branch();

        vp.map_mut().insert(main, &1, &"a".into()).unwrap();
        let _c1 = vp.map_mut().commit(main).unwrap();

        // Add uncommitted changes.
        vp.map_mut().insert(main, &2, &"b".into()).unwrap();

        let h1 = vp.merkle_root(main).unwrap();
        let h2 = vp.merkle_root(main).unwrap();
        let h3 = vp.merkle_root(main).unwrap();
        assert_eq!(h1, h2);
        assert_eq!(h2, h3);
    }

    /// After computing merkle_root with dirty changes, committing,
    /// then computing again should reflect the committed state.
    #[test]
    fn test_merkle_root_dirty_then_commit() {
        let mut vp = new_proof();
        let main = vp.map().main_branch();

        vp.map_mut().insert(main, &1, &"a".into()).unwrap();
        let _c1 = vp.map_mut().commit(main).unwrap();

        // Dirty changes.
        vp.map_mut().insert(main, &2, &"b".into()).unwrap();
        let hash_dirty = vp.merkle_root(main).unwrap();

        // Commit the dirty changes.
        let _c2 = vp.map_mut().commit(main).unwrap();
        let hash_committed = vp.merkle_root(main).unwrap();

        // Should be the same: the committed state is what was dirty.
        assert_eq!(hash_dirty, hash_committed);
    }

    /// Dirty changes that are then reverted (discard) should restore
    /// the original hash.
    #[test]
    fn test_merkle_root_dirty_discard() {
        let mut vp = new_proof();
        let main = vp.map().main_branch();

        vp.map_mut().insert(main, &1, &"a".into()).unwrap();
        vp.map_mut().insert(main, &2, &"b".into()).unwrap();
        let _c1 = vp.map_mut().commit(main).unwrap();
        let hash_clean = vp.merkle_root(main).unwrap();

        // Make dirty changes.
        vp.map_mut().insert(main, &3, &"c".into()).unwrap();
        let hash_dirty = vp.merkle_root(main).unwrap();
        assert_ne!(hash_clean, hash_dirty);

        // Discard uncommitted changes.
        vp.map_mut().discard(main).unwrap();
        let hash_after_discard = vp.merkle_root(main).unwrap();
        assert_eq!(hash_clean, hash_after_discard);
    }

    /// Switching between branches should produce correct hashes.
    #[test]
    fn test_merkle_root_branch_switching() {
        let mut vp = new_proof();
        let main = vp.map().main_branch();

        vp.map_mut().insert(main, &1, &"a".into()).unwrap();
        vp.map_mut().insert(main, &2, &"b".into()).unwrap();
        let _c1 = vp.map_mut().commit(main).unwrap();
        let hash_main = vp.merkle_root(main).unwrap();

        let feat = vp.map_mut().create_branch("feat", main).unwrap();
        vp.map_mut().insert(feat, &3, &"c".into()).unwrap();
        let _c2 = vp.map_mut().commit(feat).unwrap();
        let hash_feat = vp.merkle_root(feat).unwrap();

        // Switch back to main — should get the same hash.
        let hash_main_again = vp.merkle_root(main).unwrap();
        assert_eq!(hash_main, hash_main_again);

        // Switch back to feat — should get the same hash.
        let hash_feat_again = vp.merkle_root(feat).unwrap();
        assert_eq!(hash_feat, hash_feat_again);
    }

    /// Multiple commits with incremental merkle root computation.
    #[test]
    fn test_merkle_root_multi_commit_incremental() {
        let mut vp = new_proof();
        let main = vp.map().main_branch();

        vp.map_mut().insert(main, &1, &"a".into()).unwrap();
        let _c1 = vp.map_mut().commit(main).unwrap();
        let h1 = vp.merkle_root(main).unwrap();

        vp.map_mut().insert(main, &2, &"b".into()).unwrap();
        let _c2 = vp.map_mut().commit(main).unwrap();
        let h2 = vp.merkle_root(main).unwrap();

        vp.map_mut().insert(main, &3, &"c".into()).unwrap();
        let _c3 = vp.map_mut().commit(main).unwrap();
        let h3 = vp.merkle_root(main).unwrap();

        // All different.
        assert_ne!(h1, h2);
        assert_ne!(h2, h3);
        assert_ne!(h1, h3);

        // Verify historical hashes are stable.
        let h1_check = vp.merkle_root_at_commit(_c1).unwrap();
        assert_eq!(h1, h1_check);
    }

    /// Full rebuild path: merkle_root_at_commit with no prior sync.
    #[test]
    fn test_merkle_root_at_commit_cold_start() {
        let mut vp = new_proof();
        let main = vp.map().main_branch();

        vp.map_mut().insert(main, &1, &"a".into()).unwrap();
        vp.map_mut().insert(main, &2, &"b".into()).unwrap();
        let c1 = vp.map_mut().commit(main).unwrap();

        // No prior merkle_root call — cold start.
        let mut vp2 = Vp::from_map(vp.map().clone());
        let h = vp2.merkle_root_at_commit(c1).unwrap();
        assert_eq!(h.len(), 32);

        // Compare with the original.
        let h_orig = vp.merkle_root_at_commit(c1).unwrap();
        assert_eq!(h, h_orig);
    }

    // ---- SMT-backed VerMapWithProof with prove/verify ----

    #[test]
    fn test_smt_backed_prove_verify() {
        use crate::trie::SmtCalc;

        type VpSmt = VerMapWithProof<u32, String, SmtCalc>;

        let mut vp = VpSmt::new();
        let main = vp.map().main_branch();

        vp.map_mut().insert(main, &1, &"alice".into()).unwrap();
        vp.map_mut().insert(main, &2, &"bob".into()).unwrap();
        let _c1 = vp.map_mut().commit(main).unwrap();

        let root = vp.merkle_root(main).unwrap();
        assert_eq!(root.len(), 32);

        // Prove membership for key 1
        let proof = vp.prove_key(&1).unwrap();
        assert!(proof.value().is_some());

        let root_arr = root;
        let ok = VpSmt::verify_key_proof(&root_arr, &1, &proof).unwrap();
        assert!(ok);

        // Prove non-membership for absent key
        let proof_absent = vp.prove_key(&999).unwrap();
        assert!(proof_absent.value().is_none());
        let ok2 = VpSmt::verify_key_proof(&root_arr, &999, &proof_absent).unwrap();
        assert!(ok2);
    }

    #[test]
    fn test_smt_typed_proof_uses_ordered_signed_encoding() {
        use crate::trie::SmtCalc;

        type VpSmt = VerMapWithProof<i32, String, SmtCalc>;

        let mut vp = VpSmt::new();
        let main = vp.map().main_branch();
        vp.map_mut().insert(main, &-1, &"negative".into()).unwrap();
        vp.map_mut().commit(main).unwrap();

        let root: [u8; 32] = vp.merkle_root(main).unwrap();
        let proof = vp.prove_key(&-1).unwrap();
        assert!(proof.value().is_some());
        assert!(VpSmt::verify_key_proof(&root, &-1, &proof).unwrap());
    }

    /// A failed incremental sync (rejected op mid-diff) must not leave
    /// the sync bookkeeping claiming the trie still matches the
    /// previously synced commit: `batch_update` is not atomic, so the
    /// trie holds a partially applied diff at that point.  Historical
    /// roots must remain exact afterwards (regression: the poisoned
    /// state previously short-circuited in `sync_to_commit` and
    /// silently served a wrong root for C1).
    #[test]
    fn test_failed_incremental_sync_preserves_historical_roots() {
        type VpRaw = VerMapWithProof<Vec<u8>, String, MptCalc>;
        let mut vp = VpRaw::new();
        let main = vp.map().main_branch();

        vp.map_mut().insert(main, &vec![1u8], &"a".into()).unwrap();
        vp.map_mut().insert(main, &vec![2u8], &"b".into()).unwrap();
        let c1 = vp.map_mut().commit(main).unwrap();
        let root_c1 = vp.merkle_root(main).unwrap();

        // C2: a normal key (applies fine) plus a key over
        // MAX_MPT_KEY_LEN (rejected by the MPT, but accepted by the
        // VerMap layer, which imposes no key-length limit).
        vp.map_mut().insert(main, &vec![0u8], &"z".into()).unwrap();
        let oversized = vec![3u8; crate::trie::MAX_MPT_KEY_LEN + 1];
        vp.map_mut()
            .insert(main, &oversized, &"big".into())
            .unwrap();
        let _c2 = vp.map_mut().commit(main).unwrap();

        // The C1→C2 incremental sync must surface the rejection.
        assert!(vp.merkle_root(main).is_err());

        // The root for C1 must still be exact — not a hash over
        // C1-plus-partially-applied-C2-diff.
        assert_eq!(vp.merkle_root_at_commit(c1).unwrap(), root_c1);
    }

    /// Same desync through the uncommitted-changes path: a failed
    /// dirty-overlay application must restore the clean HEAD snapshot,
    /// so the root reported for the HEAD commit stays exact.
    #[test]
    fn test_failed_dirty_sync_preserves_committed_root() {
        type VpRaw = VerMapWithProof<Vec<u8>, String, MptCalc>;
        let mut vp = VpRaw::new();
        let main = vp.map().main_branch();

        vp.map_mut().insert(main, &vec![1u8], &"a".into()).unwrap();
        let c1 = vp.map_mut().commit(main).unwrap();
        let root_c1 = vp.merkle_root(main).unwrap();

        // Uncommitted: a normal key plus an oversized key.
        vp.map_mut().insert(main, &vec![0u8], &"z".into()).unwrap();
        let oversized = vec![3u8; crate::trie::MAX_MPT_KEY_LEN + 1];
        vp.map_mut()
            .insert(main, &oversized, &"big".into())
            .unwrap();

        assert!(vp.merkle_root(main).is_err());

        // Root at the committed HEAD must be unaffected by the
        // partially applied (then rolled back) dirty overlay.
        assert_eq!(vp.merkle_root_at_commit(c1).unwrap(), root_c1);

        // Dropping the oversized key from the dirty set makes the
        // overlay applicable again; the dirty root must now reflect
        // exactly C1 + {[0]:"z"}, i.e. re-syncing works after failure.
        vp.map_mut().remove(main, &oversized).unwrap();
        let dirty_root = vp.merkle_root(main).unwrap();
        let mut reference = MptCalc::new();
        // Keys are KeyEnDeOrdered-encoded (raw bytes for Vec<u8>);
        // values are ValueEnDe-encoded (postcard) — mirror the map's
        // trie encoding exactly.
        use crate::common::ende::ValueEnDe;
        reference
            .insert(&[1u8], &String::from("a").encode_value())
            .unwrap();
        reference
            .insert(&[0u8], &String::from("z").encode_value())
            .unwrap();
        assert_eq!(dirty_root, reference.root_hash());
    }
}

// =====================================================================
// Meta persistence
// =====================================================================

#[test]
fn test_save_and_from_meta() {
    let mut m: VerMap<u32, String> = VerMap::new();
    let main = m.main_branch();
    m.insert(main, &1, &"hello".into()).unwrap();
    m.insert(main, &2, &"world".into()).unwrap();
    m.commit(main).unwrap();

    let id = m.save_meta().unwrap();
    assert_eq!(id, m.instance_id());

    let restored: VerMap<u32, String> = VerMap::from_meta(id).unwrap();
    let main_r = restored.main_branch();
    assert_eq!(restored.get(main_r, &1).unwrap(), Some("hello".to_string()));
    assert_eq!(restored.get(main_r, &2).unwrap(), Some("world".to_string()));
}

/// K/V do not occur in any field type, so this exercises the typed-handle
/// envelope: restoring under different type parameters must fail loudly.
#[test]
fn test_from_meta_rejects_wrong_key_value_types() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    m.insert(main, &1, &10).unwrap();
    m.commit(main).unwrap();

    let id = m.save_meta().unwrap();
    assert!(VerMap::<String, u32>::from_meta(id).is_err());
    assert!(VerMap::<u32, String>::from_meta(id).is_err());
}

/// Multi-branch VerMap: save meta once, restore, verify all branches
/// and commit history survive — this exercises the full composite
/// internal structure (PersistentBTree + multiple MapxOrd + Orphan).
#[test]
fn test_save_and_from_meta_with_branches() {
    let mut m: VerMap<u32, String> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &"v1".into()).unwrap();
    m.insert(main, &2, &"v2".into()).unwrap();
    let c1 = m.commit(main).unwrap();

    // Fork a feature branch
    let feat = m.create_branch("feature", main).unwrap();
    m.insert(feat, &1, &"v1-feat".into()).unwrap();
    m.insert(feat, &3, &"v3-feat".into()).unwrap();
    let c2 = m.commit(feat).unwrap();

    // Continue on main
    m.insert(main, &1, &"v1-main".into()).unwrap();
    m.commit(main).unwrap();

    // Save + restore
    let id = m.save_meta().unwrap();
    let restored: VerMap<u32, String> = VerMap::from_meta(id).unwrap();

    let main_r = restored.main_branch();
    let feat_r = restored.branch_id("feature").unwrap();

    // main should have latest values
    assert_eq!(restored.get(main_r, &1).unwrap(), Some("v1-main".into()));
    assert_eq!(restored.get(main_r, &2).unwrap(), Some("v2".into()));
    assert_eq!(restored.get(main_r, &3).unwrap(), None);

    // feature branch is isolated
    assert_eq!(restored.get(feat_r, &1).unwrap(), Some("v1-feat".into()));
    assert_eq!(restored.get(feat_r, &2).unwrap(), Some("v2".into()));
    assert_eq!(restored.get(feat_r, &3).unwrap(), Some("v3-feat".into()));

    // Historical snapshot at c1
    assert_eq!(
        restored.at(c1).map(|s| s.get(&1)).unwrap(),
        Some("v1".into())
    );
    assert_eq!(
        restored.at(c2).map(|s| s.get(&1)).unwrap(),
        Some("v1-feat".into())
    );
}

#[test]
fn serde_rebuilds_branch_name_index() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    let feat = m.create_branch("feature", main).unwrap();

    m.tree.nodes.remove(by_name("feature"));
    assert_eq!(m.branch_id("feature"), None);
    m.tree
        .nodes
        .insert(by_name("main"), feat.raw().to_le_bytes());
    m.tree
        .nodes
        .insert(by_name("stale"), feat.raw().to_le_bytes());

    let bytes = postcard::to_allocvec(&m).unwrap();
    let mut restored: VerMap<u32, u32> = postcard::from_bytes(&bytes).unwrap();
    assert_eq!(restored.branch_id("feature"), Some(feat));
    assert_eq!(restored.branch_id("main"), Some(main));
    assert_eq!(restored.branch_id("stale"), None);
    assert!(matches!(
        restored.create_branch("feature", main),
        Err(VsdbError::BranchAlreadyExists { .. })
    ));
}

#[test]
fn restoring_alias_preserves_concurrent_branch_lookups() {
    use std::{sync::Barrier, thread};

    let mut map: VerMap<u32, u32> = VerMap::new();
    let main = map.main_branch();
    let mut branches = vec![("main".to_string(), main)];
    for i in 0..32 {
        let name = format!("branch_{i}");
        let id = map.create_branch(&name, main).unwrap();
        branches.push((name, id));
    }
    let bytes = postcard::to_allocvec(&map).unwrap();
    let start = Barrier::new(2);

    thread::scope(|scope| {
        let reader = scope.spawn(|| {
            start.wait();
            for _ in 0..512 {
                for (name, id) in &branches {
                    assert_eq!(map.branch_id(name), Some(*id), "missing {name}");
                }
            }
        });
        start.wait();
        // Restoring aliases is the sole structural writer. The original
        // handle only reads branches whose authoritative rows stay fixed.
        for _ in 0..8 {
            let restored: VerMap<u32, u32> = postcard::from_bytes(&bytes).unwrap();
            assert_eq!(restored.branch_id("main"), Some(main));
        }
        reader.join().unwrap();
    });
}

/// Postcard serde roundtrip: VerMap with data, branches, commits.
/// This validates the hand-written 8-tuple Serialize/Deserialize impl.
#[test]
fn test_serde_roundtrip_full() {
    let mut m: VerMap<u64, String> = VerMap::new();
    let main = m.main_branch();

    for i in 0..20 {
        m.insert(main, &i, &format!("val_{i}")).unwrap();
    }
    let _c1 = m.commit(main).unwrap();

    let feat = m.create_branch("feat", main).unwrap();
    m.insert(feat, &100, &"feat_val".into()).unwrap();
    m.commit(feat).unwrap();

    let bytes = postcard::to_allocvec(&m).unwrap();
    let restored: VerMap<u64, String> = postcard::from_bytes(&bytes).unwrap();

    // Verify main data
    for i in 0..20 {
        assert_eq!(restored.get(main, &i).unwrap(), Some(format!("val_{i}")));
    }

    // Verify branch isolation
    let feat_r = restored.branch_id("feat").unwrap();
    assert_eq!(restored.get(feat_r, &100).unwrap(), Some("feat_val".into()));
    assert!(restored.get(main, &100).unwrap().is_none());

    // Verify iteration order
    let keys: Vec<u64> = restored.iter(main).unwrap().map(|(k, _)| k).collect();
    assert_eq!(keys, (0..20).collect::<Vec<u64>>());
}

#[test]
fn restored_aliases_preserve_committed_snapshots() {
    let mut original: VerMap<u32, u32> = VerMap::new();
    let main = original.main_branch();
    original.insert(main, &0, &10).unwrap();
    original.commit(main).unwrap();
    let bytes = postcard::to_allocvec(&original).unwrap();

    let mut a: VerMap<u32, u32> = postcard::from_bytes(&bytes).unwrap();
    let mut b: VerMap<u32, u32> = postcard::from_bytes(&bytes).unwrap();

    a.insert(main, &1, &11).unwrap();
    let a_commit = a.commit(main).unwrap();
    b.insert(main, &2, &12).unwrap();
    b.commit(main).unwrap();

    assert_eq!(a.at(a_commit).map(|s| s.get(&0)).unwrap(), Some(10));
    assert_eq!(a.at(a_commit).map(|s| s.get(&1)).unwrap(), Some(11));
    assert_eq!(a.at(a_commit).map(|s| s.get(&2)).unwrap(), None);
    b.gc().unwrap();
    assert_eq!(b.at(a_commit).map(|s| s.get(&0)).unwrap(), Some(10));
    assert_eq!(b.at(a_commit).map(|s| s.get(&1)).unwrap(), Some(11));
}

/// Serialized size should remain compact enough for metadata persistence.
#[test]
fn test_serde_size() {
    let m: VerMap<u32, u32> = VerMap::new();
    let bytes = postcard::to_allocvec(&m).unwrap();
    assert!(
        bytes.len() <= 768,
        "expected ≤768 bytes, got {}",
        bytes.len()
    );
}

/// from_meta nonexistent.
#[test]
fn test_from_meta_nonexistent() {
    assert!(VerMap::<u32, u32>::from_meta(u64::MAX).is_err());
}

/// Restore from meta, continue committing and branching.
#[test]
fn test_meta_restore_then_continue() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    m.insert(main, &1, &10).unwrap();
    m.commit(main).unwrap();

    let id = m.save_meta().unwrap();
    let mut restored: VerMap<u32, u32> = VerMap::from_meta(id).unwrap();

    // Continue working on the restored handle
    restored.insert(main, &2, &20).unwrap();
    let _c2 = restored.commit(main).unwrap();

    let dev = restored.create_branch("dev", main).unwrap();
    restored.insert(dev, &3, &30).unwrap();
    restored.commit(dev).unwrap();

    // Verify full state
    assert_eq!(restored.get(main, &1).unwrap(), Some(10));
    assert_eq!(restored.get(main, &2).unwrap(), Some(20));
    assert!(restored.get(main, &3).unwrap().is_none());
    assert_eq!(restored.get(dev, &3).unwrap(), Some(30));

    // GC on restored handle
    restored.delete_branch(dev).unwrap();
    restored.gc().unwrap();
    assert_eq!(restored.get(main, &1).unwrap(), Some(10));
    assert_eq!(restored.get(main, &2).unwrap(), Some(20));
}

/// Double save-restore: save, restore, mutate, save again, restore again.
#[test]
fn test_double_save_restore() {
    let mut m: VerMap<u32, String> = VerMap::new();
    let main = m.main_branch();
    m.insert(main, &1, &"first".into()).unwrap();
    m.commit(main).unwrap();

    let id1 = m.save_meta().unwrap();
    let mut m2: VerMap<u32, String> = VerMap::from_meta(id1).unwrap();

    m2.insert(main, &2, &"second".into()).unwrap();
    m2.commit(main).unwrap();

    let id2 = m2.save_meta().unwrap();
    assert_eq!(id1, id2); // Same instance, same id

    let m3: VerMap<u32, String> = VerMap::from_meta(id2).unwrap();
    assert_eq!(m3.get(main, &1).unwrap(), Some("first".into()));
    assert_eq!(m3.get(main, &2).unwrap(), Some("second".into()));
}

// =====================================================================
// VsdbError — verify structured error variants
// =====================================================================

#[test]
fn error_branch_not_found() {
    let m: VerMap<u32, u32> = VerMap::new();
    let err = m.get(BranchId::from_raw(9999), &1).unwrap_err();
    assert!(
        matches!(err, VsdbError::BranchNotFound { branch_id } if branch_id.raw()==9999),
        "expected BranchNotFound, got: {err:?}"
    );
}

#[test]
fn error_commit_not_found() {
    let m: VerMap<u32, u32> = VerMap::new();
    let err = m
        .at(CommitId::from_raw(9999))
        .map(|s| s.get(&1))
        .unwrap_err();
    assert!(
        matches!(err, VsdbError::CommitNotFound { commit_id } if commit_id.raw()==9999),
        "expected CommitNotFound, got: {err:?}"
    );
}

#[test]
fn error_branch_already_exists() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    let err = m.create_branch("main", main).unwrap_err();
    assert!(
        matches!(err, VsdbError::BranchAlreadyExists { .. }),
        "expected BranchAlreadyExists, got: {err:?}"
    );
}

#[test]
fn error_cannot_delete_main() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    let err = m.delete_branch(main).unwrap_err();
    assert!(
        matches!(err, VsdbError::CannotDeleteMainBranch),
        "expected CannotDeleteMainBranch, got: {err:?}"
    );
}

#[test]
fn error_uncommitted_changes_on_merge() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    m.insert(main, &1, &10).unwrap();
    m.commit(main).unwrap();
    let feat = m.create_branch("feat", main).unwrap();
    m.insert(feat, &2, &20).unwrap();
    m.commit(feat).unwrap();
    // Dirty main before merge
    m.insert(main, &3, &30).unwrap();
    let err = m.merge(feat, main).unwrap_err();
    assert!(
        matches!(err, VsdbError::UncommittedChanges { .. }),
        "expected UncommittedChanges, got: {err:?}"
    );
}

/// Regression: `rollback_to` must reject uncommitted changes even when
/// `target` is a strict ancestor of the current head, not just when
/// `target == head`. Before the fix, only the `target == head` arm
/// checked `has_uncommitted`, so rolling back to an older commit
/// silently discarded any uncommitted work.
#[test]
fn error_uncommitted_changes_on_rollback_to_ancestor() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();

    m.insert(main, &1, &10).unwrap();
    let c1 = m.commit(main).unwrap();

    m.insert(main, &1, &20).unwrap();
    m.commit(main).unwrap();

    // Uncommitted edit on top of the current (second) commit.
    m.insert(main, &1, &999).unwrap();

    let err = m.rollback_to(main, c1).unwrap_err();
    assert!(
        matches!(err, VsdbError::UncommittedChanges { .. }),
        "expected UncommittedChanges, got: {err:?}"
    );
    // The uncommitted value must survive the rejected rollback.
    assert_eq!(m.get(main, &1).unwrap(), Some(999));
}

#[test]
fn error_display_preserves_context() {
    let m: VerMap<u32, u32> = VerMap::new();
    let err = m.get(BranchId::from_raw(9999), &1).unwrap_err();
    let msg = err.to_string();
    assert!(
        msg.contains("9999"),
        "Display should contain branch id: {msg}"
    );
}

// =====================================================================
// Snapshot views
// =====================================================================

#[test]
fn snapshot_views_are_immutable_states() {
    let mut m: VerMap<u32, String> = VerMap::new();
    let main = m.main_branch();
    for i in 0..10u32 {
        m.insert(main, &i, &format!("v{i}")).unwrap();
    }
    let c1 = m.commit(main).unwrap();
    m.insert(main, &3, &"changed".into()).unwrap();
    m.remove(main, &4).unwrap();

    let at_c1 = m.at(c1).unwrap();
    assert_eq!(at_c1.get(&3), Some("v3".into()));
    assert!(at_c1.contains_key(&4));
    assert_eq!(at_c1.iter().count(), 10);
    let keys: Vec<u32> = at_c1.range(2..5).map(|(k, _)| k).collect();
    assert_eq!(keys, vec![2, 3, 4]);
    let keys: Vec<u32> = at_c1.range(..=1).map(|(k, _)| k).collect();
    assert_eq!(keys, vec![0, 1]);

    let working = m.snapshot(main).unwrap();
    assert_eq!(working.get(&3), Some("changed".into()));
    assert!(!working.contains_key(&4));
    assert_eq!(m.range(main, 3..).unwrap().count(), 6);
}

#[test]
fn views_of_missing_ids_are_typed_errors() {
    let m: VerMap<u32, u32> = VerMap::new();
    assert!(matches!(
        m.at(CommitId::from_raw(42)),
        Err(VsdbError::CommitNotFound { commit_id }) if commit_id.raw()==42
    ));
    assert!(matches!(
        m.snapshot(BranchId::from_raw(42)),
        Err(VsdbError::BranchNotFound { branch_id }) if branch_id.raw()==42
    ));
}

#[test]
fn typed_diff_decodes_keys_and_values() {
    let mut m: VerMap<u32, String> = VerMap::new();
    let main = m.main_branch();
    m.insert(main, &1, &"a".into()).unwrap();
    m.insert(main, &2, &"b".into()).unwrap();
    let c1 = m.commit(main).unwrap();
    m.insert(main, &2, &"B".into()).unwrap();
    m.remove(main, &1).unwrap();
    m.insert(main, &3, &"c".into()).unwrap();
    assert_eq!(
        m.diff_uncommitted(main).unwrap(),
        vec![
            DiffEntry::Removed {
                key: 1,
                value: "a".into()
            },
            DiffEntry::Modified {
                key: 2,
                old_value: "b".into(),
                new_value: "B".into()
            },
            DiffEntry::Added {
                key: 3,
                value: "c".into()
            },
        ]
    );
    let c2 = m.commit(main).unwrap();
    assert_eq!(m.diff_commits(c1, c2).unwrap().len(), 3);
}

#[test]
fn missing_head_recovery_preserves_durable_history() {
    {
        let mut m: VerMap<u32, u32> = VerMap::new();
        let main = m.main_branch();
        m.insert(main, &1, &10).unwrap();
        let c1 = m.commit(main).unwrap();
        m.namespace().flush();

        let missing = CommitId::from_raw(c1.raw() + 10_000);
        let mut state = m.get_branch(main).unwrap();
        state.head = missing;
        m.tree.nodes.insert(row(HEAD, main.raw()), state.bytes());
        let bytes = postcard::to_allocvec(&m).unwrap();

        assert!(matches!(
            m.validate_commit_graph(),
            Err(VsdbError::CommitNotFound { commit_id }) if commit_id == missing
        ));
        assert!(postcard::from_bytes::<VerMap<u32, u32>>(&bytes).is_err());
        assert_eq!(m.at(c1).map(|s| s.get(&1)).unwrap(), Some(10));

        assert!(matches!(m.gc(), Err(VsdbError::Corrupt { .. })));
        assert_eq!(m.at(c1).map(|s| s.get(&1)).unwrap(), Some(10));
    }
}

/// A missing interior parent must not make the durable tail of a branch
/// look like orphaned history when restoration or explicit GC walks it.
#[test]
fn missing_parent_recovery_preserves_durable_history() {
    {
        let mut m: VerMap<u32, u32> = VerMap::new();
        let main = m.main_branch();
        m.insert(main, &1, &10).unwrap();
        let c1 = m.commit(main).unwrap();
        m.insert(main, &2, &20).unwrap();
        let c2 = m.commit(main).unwrap();
        m.insert(main, &3, &30).unwrap();
        let c3 = m.commit(main).unwrap();
        m.namespace().flush();

        // Model a recovered shard with the reachable c2 record absent.
        m.tree.nodes.remove(row(COMMIT, c2.raw()));
        let bytes = postcard::to_allocvec(&m).unwrap();

        assert!(matches!(
            m.validate_commit_graph(),
            Err(VsdbError::CommitNotFound { commit_id }) if commit_id == c2
        ));
        assert!(postcard::from_bytes::<VerMap<u32, u32>>(&bytes).is_err());
        assert_eq!(m.at(c1).map(|s| s.get(&1)).unwrap(), Some(10));
        assert_eq!(m.at(c3).map(|s| s.get(&3)).unwrap(), Some(30));

        assert!(matches!(m.gc(), Err(VsdbError::Corrupt { .. })));
        assert_eq!(m.at(c1).map(|s| s.get(&1)).unwrap(), Some(10));
        assert_eq!(m.at(c3).map(|s| s.get(&3)).unwrap(), Some(30));
    }
}

#[test]
fn recovery_checks_missing_tree_nodes_before_removing_orphans() {
    use crate::basic::persistent_btree::Node;
    let mut m = VerMap::<u32, u32>::new();
    let main = m.main_branch();
    for key in 0..64 {
        m.insert(main, &key, &key).unwrap();
    }
    let id = m.commit(main).unwrap();
    let mut orphan = m.get_commit(id).unwrap();
    let Node::Internal { children, .. } = m.tree.node(orphan.root) else {
        panic!("expected an internal root");
    };
    let missing = children[0];
    let key = crate::basic::persistent_btree::object_key(missing);
    let saved = m.tree.nodes.get(key).unwrap();
    orphan.id = CommitId::from_raw(id.raw() + 1);
    orphan.ref_count = 0;
    orphan.root = u64::MAX - 1;
    m.tree
        .nodes
        .insert(row(COMMIT, orphan.id.raw()), orphan.bytes());
    let mut hdr = Header::get(&m.tree.nodes).unwrap();
    hdr.next_commit = orphan.id.raw() + 1;
    m.tree.nodes.insert(HEADER, hdr.bytes());
    m.tree.nodes.remove(key);
    let bytes = postcard::to_allocvec(&m).unwrap();
    assert!(postcard::from_bytes::<VerMap<u32, u32>>(&bytes).is_err());
    assert!(matches!(m.gc(), Err(VsdbError::Corrupt { .. })));
    assert!(m.get_commit(orphan.id).is_some());

    // The orphan's absent root is immaterial once all live nodes exist.
    m.tree.nodes.insert(key, saved);
    m.gc().unwrap();
    assert!(m.get_commit(orphan.id).is_none());
    assert_eq!(m.get(main, &0).unwrap(), Some(0));
}

#[test]
fn zero_count_restore_repairs_branch_references() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    m.insert(main, &1, &10).unwrap();
    let commit = m.commit(main).unwrap();
    let fork = m.create_branch("fork", main).unwrap();
    let mut row = m.get_commit(commit).unwrap();
    row.ref_count = 0;
    m.tree
        .nodes
        .insert(super::store::row(COMMIT, commit.raw()), row.bytes());

    let bytes = postcard::to_allocvec(&m).unwrap();
    let restored: VerMap<u32, u32> = postcard::from_bytes(&bytes).unwrap();
    assert_eq!(restored.get_commit(commit).unwrap().ref_count, 2);
    assert_eq!(restored.get(main, &1).unwrap(), Some(10));
    assert_eq!(restored.get(fork, &1).unwrap(), Some(10));
}

#[test]
fn deep_clone_preserves_independent_history_and_branch_lifecycle() {
    let mut original: VerMap<u32, u32> = VerMap::new();
    let main = original.main_branch();
    original.insert(main, &1, &10).unwrap();
    let c1 = original.commit(main).unwrap();
    let fork = original.create_branch("fork", main).unwrap();
    original.insert(fork, &2, &20).unwrap();
    let c2 = original.commit(fork).unwrap();

    let mut cloned = original.clone();
    assert_ne!(cloned.instance_id(), original.instance_id());
    cloned.set_main_branch(fork).unwrap();
    cloned.delete_branch(main).unwrap();
    cloned.insert(fork, &3, &30).unwrap();
    let c3 = cloned.commit(fork).unwrap();
    let next_branch = cloned.create_branch("next", fork).unwrap();
    assert!(c3 > c2);
    assert!(next_branch > fork);

    let id = cloned.save_meta().unwrap();
    drop(cloned);
    let restored: VerMap<u32, u32> = VerMap::from_meta(id).unwrap();
    assert_eq!(restored.main_branch(), fork);
    assert_eq!(restored.branch_id("main"), None);
    assert_eq!(restored.at(c1).map(|s| s.get(&1)).unwrap(), Some(10));
    assert_eq!(restored.get_commit(c3).unwrap().parents(), [c2]);
    assert_eq!(restored.get(next_branch, &3).unwrap(), Some(30));

    assert_eq!(original.main_branch(), main);
    assert!(original.get_commit(c3).is_none());
    assert_eq!(original.branch_id("next"), None);
    assert_eq!(original.get(fork, &3).unwrap(), None);
}

// =====================================================================
// Co-located layout (one WAL for every component)
// =====================================================================

#[test]
fn working_edits_publish_slotted_objects_and_reclaim_old_root() {
    use crate::basic::persistent_btree::object_key;
    let mut map = VerMap::<u64, Vec<u8>>::new();
    let main = map.main_branch();
    map.insert(main, &1, &vec![1; 8192]).unwrap();
    let old = map.get_branch(main).unwrap().dirty_root;
    map.write_batch(main, [(1, Some(vec![])), (9, Some(vec![2])), (9, None)])
        .unwrap();
    assert!(map.tree.nodes.get(object_key(old)).is_none());
    assert_eq!(map.get(main, &1).unwrap(), Some(vec![]));
    assert_eq!(map.get(main, &9).unwrap(), None);
    map.commit(main).unwrap();
    let bytes = postcard::to_allocvec(&map).unwrap();
    assert!(bytes.windows(8).any(|window| window == b"VSTYPE04"));
    let reopened: VerMap<u64, Vec<u8>> = postcard::from_bytes(&bytes).unwrap();
    assert_eq!(reopened.get(main, &1).unwrap(), Some(vec![]));
}

#[test]
fn history_errors_are_matchable() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    let feat = m.create_branch("feat", main).unwrap();
    // Neither branch has a commit yet.
    assert!(matches!(
        m.merge(feat, main),
        Err(VsdbError::NoCommits { branch_id }) if branch_id == feat
    ));
    assert!(matches!(
        m.merge(main, main),
        Err(VsdbError::SelfMerge { branch_id }) if branch_id == main
    ));
    m.insert(feat, &1, &1).unwrap();
    let on_feat = m.commit(feat).unwrap();
    m.insert(main, &2, &2).unwrap();
    m.commit(main).unwrap();
    assert!(matches!(
        m.rollback_to(main, on_feat),
        Err(VsdbError::NotAncestor { commit_id, branch_id })
            if commit_id == on_feat && branch_id == main
    ));
}

#[test]
fn raw_iter_yields_the_stored_encodings() {
    use crate::common::ende::{KeyEnDeOrdered, ValueEnDe};
    let mut m: VerMap<u32, String> = VerMap::new();
    let main = m.main_branch();
    m.insert(main, &2, &"b".into()).unwrap();
    m.insert(main, &1, &"a".into()).unwrap();
    let c = m.commit(main).unwrap();
    let raw: Vec<_> = m.at(c).unwrap().raw_iter().collect();
    assert_eq!(
        raw,
        vec![
            (1u32.to_bytes(), "a".to_string().encode_value()),
            (2u32.to_bytes(), "b".to_string().encode_value()),
        ]
    );
    assert_eq!(m.snapshot(main).unwrap().raw_iter().count(), 2);

    m.insert(main, &3, &"c".into()).unwrap();
    assert_eq!(
        m.raw_diff_uncommitted(main).unwrap(),
        vec![crate::basic::persistent_btree::TreeDiff::Added {
            key: 3u32.to_bytes(),
            value: "c".to_string().encode_value()
        }]
    );
    let c2 = m.commit(main).unwrap();
    assert_eq!(m.raw_diff_commits(c, c2).unwrap().len(), 1);
}

#[test]
fn standalone_tree_diff_and_merge_are_public() {
    use crate::basic::persistent_btree::{EMPTY_ROOT, PersistentBTree, TreeDiff};
    let mut t = PersistentBTree::new();
    let base = t.insert(EMPTY_ROOT, b"k", b"0");
    t.acquire_node(base);
    let src = t.insert(base, b"s", b"1");
    t.acquire_node(src);
    let tgt = t.insert(base, b"t", b"2");
    t.acquire_node(tgt);
    assert_eq!(
        t.diff(base, src),
        vec![TreeDiff::Added {
            key: b"s".to_vec(),
            value: b"1".to_vec()
        }]
    );
    let merged = t.merge(&[base], src, tgt);
    t.acquire_node(merged);
    let all: Vec<_> = t.iter(merged).map(|(k, _)| k).collect();
    assert_eq!(all, vec![b"k".to_vec(), b"s".to_vec(), b"t".to_vec()]);
}

// Snapshot roots are runtime owners, including readers restored as aliases.
fn assert_tree_owners(m: &VerMap<u32, u32>, leased_roots: &[u64]) {
    let mut roots: Vec<_> = m
        .commit_rows()
        .map(Result::unwrap)
        .map(|(_, c)| c.root)
        .collect();
    roots.extend(
        m.list_branches()
            .into_iter()
            .map(|(id, _)| m.get_branch(id).unwrap().dirty_root),
    );
    roots.extend_from_slice(leased_roots);
    m.tree.assert_refs_match_recount(&roots);
}

thread_local! {
    static BEFORE_READ_TRAVERSAL: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
    static BEFORE_ANCESTRY_WALK: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

pub(super) fn before_read_traversal() {
    let hook = BEFORE_READ_TRAVERSAL.with(|slot| slot.borrow_mut().take());
    if let Some(hook) = hook {
        hook();
    }
}

pub(super) fn before_ancestry_walk() {
    let hook = BEFORE_ANCESTRY_WALK.with(|slot| slot.borrow_mut().take());
    if let Some(hook) = hook {
        hook();
    }
}

#[test]
fn cached_history_tip_tracks_alias_refcounts_and_branch_identity() {
    let mut writer = VerMap::<u64, u64>::new();
    let main = writer.main_branch();
    let base = writer.commit(main).unwrap();
    let reader = VerMap::<u64, u64>::from_meta(writer.save_meta().unwrap()).unwrap();
    let prior = reader.head_commit(main).unwrap().unwrap().ref_count;
    // Prime the cached record, then change only its ownership through a fork.
    assert_eq!(reader.head_commit(main).unwrap().unwrap().ref_count, prior);
    let side = writer.create_branch("side", main).unwrap();
    assert_eq!(
        reader.head_commit(main).unwrap().unwrap().ref_count,
        prior + 1
    );
    let shared = reader.head_commit(side).unwrap().unwrap();
    assert_eq!(shared.id(), base);
    assert_eq!(shared.ref_count, prior + 1);
    writer.insert(side, &1, &2).unwrap();
    let tip = writer.commit(side).unwrap();
    assert_eq!(reader.head_commit(side).unwrap().unwrap().id(), tip);
    assert_eq!(reader.log(main).unwrap()[0].id(), base);
    writer.delete_branch(side).unwrap();
    assert_eq!(reader.log(main).unwrap()[0].ref_count, prior);
    assert!(matches!(
        reader.head_commit(side),
        Err(VsdbError::BranchNotFound { .. })
    ));
}

#[test]
fn history_read_during_publication_retries_a_retired_head() {
    use std::{sync::mpsc, thread, time::Duration};
    let mut writer = VerMap::<u64, u64>::new();
    let branch = writer.main_branch();
    let base = writer.commit(branch).unwrap();
    writer.insert(branch, &1, &2).unwrap();
    writer.commit(branch).unwrap();
    let reader = VerMap::<u64, u64>::from_meta(writer.save_meta().unwrap()).unwrap();
    let (entered, ready) = mpsc::sync_channel(0);
    let (release, resume) = mpsc::sync_channel(0);
    let write = thread::spawn(move || {
        PUBLICATION_HOOK.set(Some(Box::new(move || {
            entered.send(()).unwrap();
            resume.recv_timeout(Duration::from_secs(10)).unwrap();
            Ok(())
        })));
        writer.rollback_to(branch, base).unwrap();
    });
    ready.recv_timeout(Duration::from_secs(10)).unwrap();
    BEFORE_READ_TRAVERSAL.with(|slot| {
        *slot.borrow_mut() = Some(Box::new(move || {
            release.send(()).unwrap();
            write.join().unwrap();
        }));
    });
    let log: Vec<_> = reader.log(branch).unwrap().iter().map(|c| c.id()).collect();
    assert_eq!(log, [base]);
}

#[test]
fn history_reads_retain_head_and_parents_across_rollback() {
    let mut map = VerMap::<u32, u32>::new();
    let branch = map.main_branch();
    let base = map.commit(branch).unwrap();
    for read_log in [false, true] {
        map.insert(branch, &0, &1).unwrap();
        let tip = map.commit(branch).unwrap();
        let bytes = postcard::to_allocvec(&map).unwrap();
        BEFORE_READ_TRAVERSAL.with(|slot| {
            *slot.borrow_mut() = Some(Box::new(move || {
                // This alias is created and dropped during the read.
                let mut writer: VerMap<u32, u32> = postcard::from_bytes(&bytes).unwrap();
                writer.rollback_to(branch, base).unwrap();
            }));
        });
        if read_log {
            let commits: Vec<_> =
                map.log(branch).unwrap().iter().map(|c| c.id()).collect();
            assert!(commits == [tip, base] || commits == [base]);
        } else {
            assert!(
                [tip, base].contains(&map.head_commit(branch).unwrap().unwrap().id())
            );
        }
        assert!(map.get_commit(tip).is_none());
    }
}

#[test]
fn merkle_root_uses_one_branch_state_during_alias_writes() {
    use crate::{MptCalc, VerMapWithProof};
    let mut reader = VerMapWithProof::<u32, u32, MptCalc>::new();
    let main = reader.map().main_branch();
    let base = reader.map_mut().commit(main).unwrap();
    reader.merkle_root_at_commit(base).unwrap();
    reader.map_mut().insert(main, &1, &10).unwrap();
    let head = reader.map_mut().commit(main).unwrap();
    let expected = MptCalc::from_entries(reader.map().at(head).unwrap().raw_iter())
        .unwrap()
        .root_hash();
    let mut writer: VerMap<u32, u32> =
        postcard::from_bytes(&postcard::to_allocvec(reader.map()).unwrap()).unwrap();
    BEFORE_READ_TRAVERSAL.with(|slot| {
        *slot.borrow_mut() = Some(Box::new(move || {
            writer.insert(main, &2, &20).unwrap();
            writer.commit(main).unwrap();
            writer.insert(main, &3, &30).unwrap();
        }));
    });
    assert_eq!(reader.merkle_root(main).unwrap(), expected);
    let latest = MptCalc::from_entries(reader.map().snapshot(main).unwrap().raw_iter())
        .unwrap()
        .root_hash();
    assert_ne!(latest, expected);
    assert_eq!(reader.merkle_root(main).unwrap(), latest);
}

#[test]
fn raw_uncommitted_diff_pins_roots_during_alias_reclamation() {
    use crate::basic::persistent_btree::TreeDiff;

    let mut reader = VerMap::<u32, u32>::new();
    let main = reader.main_branch();
    reader.insert(main, &1, &10).unwrap();
    let root = reader.get_branch(main).unwrap().dirty_root;
    let mut writer: VerMap<u32, u32> =
        postcard::from_bytes(&postcard::to_allocvec(&reader).unwrap()).unwrap();
    BEFORE_READ_TRAVERSAL.with(|slot| {
        *slot.borrow_mut() = Some(Box::new(move || {
            writer.discard(main).unwrap();
            writer.commit(main).unwrap();
            // The captured state has no persistent owners now. The live
            // diff must retain it before compaction can retire its nodes.
            assert_tree_owners(&writer, &[root]);
            writer.gc().unwrap();
            assert_tree_owners(&writer, &[root]);
        }));
    });
    assert_eq!(
        reader.raw_diff_uncommitted(main).unwrap(),
        vec![TreeDiff::Added {
            key: 1u32.to_be_bytes().to_vec(),
            value: vec![10],
        }]
    );
    assert_tree_owners(&reader, &[]);
}

#[test]
fn raw_commit_diffs_pin_both_roots_during_alias_reclamation() {
    use crate::basic::persistent_btree::TreeDiff;

    for same_commit in [false, true] {
        let mut reader = VerMap::<u32, u32>::new();
        let feature = reader.create_branch("diff", reader.main_branch()).unwrap();
        reader.insert(feature, &1, &10).unwrap();
        let from = reader.commit(feature).unwrap();
        reader.insert(feature, &2, &20).unwrap();
        let to = if same_commit {
            from
        } else {
            reader.commit(feature).unwrap()
        };
        let roots = [
            reader.get_commit_inner(from).unwrap().root,
            reader.get_commit_inner(to).unwrap().root,
        ];
        let mut writer: VerMap<u32, u32> =
            postcard::from_bytes(&postcard::to_allocvec(&reader).unwrap()).unwrap();
        BEFORE_READ_TRAVERSAL.with(|slot| {
            *slot.borrow_mut() = Some(Box::new(move || {
                writer.delete_branch(feature).unwrap();
                assert_tree_owners(&writer, &roots);
                writer.gc().unwrap();
                assert_tree_owners(&writer, &roots);
            }));
        });
        let expected = if same_commit {
            vec![]
        } else {
            vec![TreeDiff::Added {
                key: 2u32.to_be_bytes().to_vec(),
                value: vec![20],
            }]
        };
        assert_eq!(reader.raw_diff_commits(from, to).unwrap(), expected);
        assert_tree_owners(&reader, &[]);
    }
}

#[test]
fn snapshot_leases_survive_alias_mutation_and_recounts() {
    let mut original: VerMap<u32, u32> = VerMap::new();
    let main = original.main_branch();
    for key in 0..128 {
        original.insert(main, &key, &(key + 1)).unwrap();
    }
    let root = original.get_branch(main).unwrap().dirty_root;
    let bytes = postcard::to_allocvec(&original).unwrap();
    let mut alias: VerMap<u32, u32> = postcard::from_bytes(&bytes).unwrap();
    let view = original.snapshot(main).unwrap();

    alias.insert(main, &64, &9999).unwrap();
    alias.commit(main).unwrap();
    // The old working root has no persistent owner. Without a lease its
    // count vanishes here, allowing compaction to remove the captured state.
    assert_tree_owners(&alias, &[root]);
    alias.gc().unwrap();
    assert_tree_owners(&alias, &[root]);
    let restored: VerMap<u32, u32> = postcard::from_bytes(&bytes).unwrap();
    assert_tree_owners(&restored, &[root]);
    assert_eq!(view.get(&64), Some(65));
    assert_eq!(
        view.iter().collect::<Vec<_>>(),
        (0..128).map(|k| (k, k + 1)).collect::<Vec<_>>()
    );
    drop(view);
    assert_tree_owners(&alias, &[]);
}

#[test]
fn snapshot_iterators_keep_the_shared_lease_after_view_drop() {
    let mut original: VerMap<u32, u32> = VerMap::new();
    let main = original.main_branch();
    for key in 0..128 {
        original.insert(main, &key, &(key + 1)).unwrap();
    }
    let root = original.get_branch(main).unwrap().dirty_root;
    let bytes = postcard::to_allocvec(&original).unwrap();
    let mut alias: VerMap<u32, u32> = postcard::from_bytes(&bytes).unwrap();
    let view = original.snapshot(main).unwrap();
    let mut typed = view.iter();
    let raw = view.raw_iter();
    let range = view.range(20..40);
    assert_eq!(typed.next(), Some((0, 1)));
    drop(view);

    alias.insert(main, &64, &9999).unwrap();
    alias.commit(main).unwrap();
    alias.gc().unwrap();
    // All three iterators share one lease, even though the view is gone.
    assert_tree_owners(&alias, &[root]);
    assert_eq!(
        typed.collect::<Vec<_>>(),
        (1..128).map(|k| (k, k + 1)).collect::<Vec<_>>()
    );
    assert_eq!(raw.count(), 128);
    assert_eq!(
        range.collect::<Vec<_>>(),
        (20..40).map(|k| (k, k + 1)).collect::<Vec<_>>()
    );
    assert_tree_owners(&alias, &[]);
}

#[test]
fn historical_snapshot_retains_deleted_branch_state() {
    let mut original: VerMap<u32, u32> = VerMap::new();
    let main = original.main_branch();
    let fork = original.create_branch("fork", main).unwrap();
    original.insert(fork, &1, &10).unwrap();
    let commit = original.commit(fork).unwrap();
    let root = original.get_commit(commit).unwrap().root;
    let bytes = postcard::to_allocvec(&original).unwrap();
    let mut alias: VerMap<u32, u32> = postcard::from_bytes(&bytes).unwrap();
    let view = original.at(commit).unwrap();
    alias.delete_branch(fork).unwrap();
    alias.gc().unwrap();
    assert!(alias.get_commit(commit).is_none());
    assert_tree_owners(&alias, &[root]);
    assert_eq!(view.get(&1), Some(10));
    drop(view);
    assert_tree_owners(&alias, &[]);
}

#[test]
fn snapshot_releases_use_the_alias_shared_deferred_queue() {
    for settle_before_drop in [false, true] {
        let mut original: VerMap<u32, u32> = VerMap::new();
        let main = original.main_branch();
        original.insert(main, &1, &10).unwrap();
        let bytes = postcard::to_allocvec(&original).unwrap();
        let mut alias: VerMap<u32, u32> = postcard::from_bytes(&bytes).unwrap();
        let view = original.snapshot(main).unwrap();
        alias.remove(main, &1).unwrap();
        assert_eq!(view.get(&1), Some(10));
        if settle_before_drop {
            alias.flush().unwrap();
        }
        drop(view);
        assert_tree_owners(&alias, &[]);
        assert!(original.tree.deferred_reclaims() >= 1);
        assert!(alias.tree.deferred_reclaims() >= 1);
        alias.flush().unwrap();
        assert_eq!(original.tree.deferred_reclaims(), 0);
    }
}

#[test]
fn snapshot_last_use_preserves_existing_borrowing() {
    let mut map: VerMap<u32, u32> = VerMap::new();
    let main = map.main_branch();
    map.insert(main, &1, &10).unwrap();
    let commit = map.commit(main).unwrap();
    let view = map.snapshot(main).unwrap();
    assert_eq!(view.get(&1), Some(10));
    // These mutations must compile without explicit drops of Snapshot views.
    map.insert(main, &1, &20).unwrap();
    let mut entries = map.iter(main).unwrap();
    assert_eq!(entries.next(), Some((1, 20)));
    drop(entries);
    map.insert(main, &1, &30).unwrap();
    let historical = map.at(commit).unwrap();
    assert_eq!(historical.get(&1), Some(10));
    map.remove(main, &1).unwrap();
}

#[test]
fn deep_clone_excludes_original_snapshot_leases() {
    let mut original: VerMap<u32, u32> = VerMap::new();
    let main = original.main_branch();
    original.insert(main, &1, &10).unwrap();
    let root = original.get_branch(main).unwrap().dirty_root;
    let view = original.snapshot(main).unwrap();
    assert_eq!(view.get(&1), Some(10));
    original.insert(main, &1, &20).unwrap();
    original.commit(main).unwrap();
    // A reader's last-use borrow may end before its lifetime-free lease
    // drops. The copy must own only its own committed and working roots.
    let copy = original.clone();
    assert_tree_owners(&copy, &[]);
    assert_eq!(copy.get(main, &1).unwrap(), Some(20));
    // Last use ended the borrow, but lexical destruction retains the lease.
    assert_tree_owners(&original, &[root]);
}

#[test]
fn snapshot_leases_survive_rollback_and_discard() {
    let mut original: VerMap<u32, u32> = VerMap::new();
    let main = original.main_branch();
    original.insert(main, &1, &10).unwrap();
    let base = original.commit(main).unwrap();
    original.insert(main, &1, &20).unwrap();
    let tail = original.commit(main).unwrap();
    let tail_root = original.get_commit(tail).unwrap().root;
    let bytes = postcard::to_allocvec(&original).unwrap();
    let mut alias: VerMap<u32, u32> = postcard::from_bytes(&bytes).unwrap();
    let historical = original.at(tail).unwrap();

    alias.rollback_to(main, base).unwrap();
    assert!(alias.get_commit(tail).is_none());
    alias.insert(main, &1, &30).unwrap();
    let working_root = alias.get_branch(main).unwrap().dirty_root;
    let working = original.snapshot(main).unwrap();
    alias.discard(main).unwrap();
    alias.gc().unwrap();
    assert_tree_owners(&alias, &[tail_root, working_root]);
    assert_eq!(historical.get(&1), Some(20));
    assert_eq!(working.get(&1), Some(30));
    assert_eq!(alias.get(main, &1).unwrap(), Some(10));
    drop((historical, working));
    assert_tree_owners(&alias, &[]);
}

#[test]
fn snapshot_lease_drop_can_race_recount_and_settle() {
    for keep_second_view in [false, true] {
        let mut original: VerMap<u32, u32> = VerMap::new();
        let main = original.main_branch();
        for key in 0..128 {
            original.insert(main, &key, &key).unwrap();
        }
        let root = original.get_branch(main).unwrap().dirty_root;
        let bytes = postcard::to_allocvec(&original).unwrap();
        let mut alias: VerMap<u32, u32> = postcard::from_bytes(&bytes).unwrap();
        let first = original.snapshot(main).unwrap();
        let second = keep_second_view.then(|| original.snapshot(main).unwrap());
        alias.discard(main).unwrap();
        alias.gc().unwrap();
        let roots = if keep_second_view {
            vec![root, root]
        } else {
            vec![root]
        };
        assert_tree_owners(&alias, &roots);

        let start = std::sync::Barrier::new(2);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                start.wait();
                drop(first);
            });
            start.wait();
            alias.gc().unwrap();
            alias.flush().unwrap();
        });
        if let Some(second) = second {
            assert_tree_owners(&alias, &[root]);
            assert_eq!(second.iter().count(), 128);
            drop(second);
            assert!(alias.tree.deferred_reclaims() > 0);
        }
        assert_tree_owners(&alias, &[]);
        alias.flush().unwrap();
        assert_eq!(alias.tree.deferred_reclaims(), 0);
    }
}

#[test]
fn malformed_tail_cannot_hide_a_stale_versioned_ceiling() {
    use crate::basic::persistent_btree::{BLOB, BLOB_LEAF, LEAF, object_key};

    for class in [0, LEAF, BLOB_LEAF, BLOB] {
        let mut map = VerMap::<u32, u32>::new();
        let id = map.save_meta().unwrap();
        let next = Header::get(&map.tree.nodes).unwrap().next_id;
        let object = object_key(class | next);
        let truncated = &object_key(class | (1 << 56))[..2];
        let mut batch = map.tree.nodes.batch();
        batch.insert(object, b"unaccounted");
        batch.insert(truncated, []);
        batch.commit_sync().unwrap();
        drop(map);

        assert!(matches!(
            VerMap::<u32, u32>::from_meta(id),
            Err(VsdbError::Corrupt { .. })
        ));
        let raw = crate::common::open_raw(id).unwrap();
        assert_eq!(raw.get(object).unwrap(), b"unaccounted");
        assert_eq!(Header::get(&raw).unwrap().next_id, next);
    }
}

#[test]
fn restore_rejects_stale_allocator_ceiling() {
    for field in [0, 1, 2] {
        let mut m = VerMap::<u32, u32>::new();
        let br = m.main_branch();
        m.insert(br, &7, &9).unwrap();
        let commit = m.commit(br).unwrap();
        let side = m.create_branch("feature", br).unwrap();
        let id = m.save_meta().unwrap();
        let mut hdr = Header::get(&m.tree.nodes).unwrap();
        match field {
            0 => hdr.next_id = 1,
            1 => hdr.next_commit = commit.raw(),
            _ => hdr.next_branch = side.raw(),
        }
        m.tree.nodes.insert(HEADER, hdr.bytes());
        assert!(matches!(
            VerMap::<u32, u32>::from_meta(id),
            Err(VsdbError::Corrupt { .. })
        ));
        assert_eq!(m.get(br, &7).unwrap(), Some(9));
    }
}

#[test]
fn verify_pages_detects_corrupted_cached_internal_page() {
    use crate::basic::persistent_btree::{Node, object_key};

    let mut map = VerMap::<u32, u32>::new();
    let main = map.main_branch();
    for k in 0u32..40 {
        map.insert(main, &k, &(k * 10)).unwrap();
    }
    let commit = map.commit(main).unwrap();
    let id = map.save_meta().unwrap();
    // Warm the shared InternalPageCache with the internal root page.
    assert_eq!(map.get(main, &5).unwrap(), Some(50));

    let root = map.get_commit_inner(commit).unwrap().root;
    let raw = map.tree.nodes.get(object_key(root)).unwrap();
    let children = match Node::decode(&raw) {
        Node::Internal { children, .. } => children,
        Node::Leaf { .. } => panic!("expected multi-level internal root"),
    };
    let corrupted = Node::Internal {
        keys: vec![u32::MAX.to_be_bytes().to_vec()],
        children,
    };
    map.tree.nodes.insert(object_key(root), corrupted.encode());

    assert!(matches!(
        VerMap::<u32, u32>::from_meta_verified(id),
        Err(VsdbError::Corrupt { .. })
    ));
    assert!(matches!(
        map.verify_and_gc(),
        Err(VsdbError::Corrupt { .. })
    ));
    assert!(matches!(map.gc(), Err(VsdbError::Corrupt { .. })));
}

#[test]
fn mutation_rejects_a_committed_page_referencing_an_untracked_child() {
    use crate::basic::persistent_btree::{LEAF, LeafVal, Node, object_key};

    let mut map = VerMap::<u32, u32>::new();
    let main = map.main_branch();
    for k in (0u32..80).step_by(2) {
        map.insert(main, &k, &(k * 10)).unwrap();
    }
    let _ = map.commit(main).unwrap();
    map.flush().unwrap();
    let id = map.save_meta().unwrap();
    let root = map.get_branch(main).unwrap().dirty_root;
    let raw = map.tree.nodes.get(object_key(root)).unwrap();
    let Node::Internal { keys, mut children } = Node::decode(&raw) else {
        panic!("expected an internal working root");
    };
    assert!(children.len() >= 2);
    // Serial 1 was allocated to the first leaf, so `LEAF | 1` is a valid
    // child id. The internal class at serial 2 was never allocated: the
    // checkpoint does not track it, and rebuilding the root would panic
    // while walking its children.
    let stray_leaf = LEAF | 1;
    let untracked = 2u64;
    assert_ne!(children[1], untracked);
    map.tree.nodes.insert(
        object_key(stray_leaf),
        Node::Leaf {
            keys: vec![b"stray".to_vec()],
            values: vec![LeafVal::Bytes(b"v".to_vec())],
        }
        .encode(),
    );
    map.tree.nodes.insert(
        object_key(untracked),
        Node::Internal {
            keys: vec![b"stray".to_vec()],
            children: vec![stray_leaf, stray_leaf],
        }
        .encode(),
    );
    children[1] = untracked;
    map.tree
        .nodes
        .insert(object_key(root), Node::Internal { keys, children }.encode());
    map.tree.nodes.try_sync_wal().unwrap();
    drop(map);

    let mut map = VerMap::<u32, u32>::from_meta(id).unwrap();
    let before = map.get_branch(main).unwrap().dirty_root;
    let result = map.insert(main, &1, &7);
    assert!(matches!(result, Err(VsdbError::Corrupt { .. })));
    assert_eq!(map.get_branch(main).unwrap().dirty_root, before);
    assert_eq!(map.get(main, &4).unwrap(), Some(40));
}

#[test]
fn validate_commit_graph_rejects_a_self_parent() {
    let mut m: VerMap<u32, u32> = VerMap::new();
    let main = m.main_branch();
    m.insert(main, &1, &10).unwrap();
    let commit = m.commit(main).unwrap();

    let mut row = m.get_commit(commit).unwrap();
    row.parents = smallvec::smallvec![commit];
    m.tree
        .nodes
        .insert(super::store::row(COMMIT, commit.raw()), row.bytes());

    assert!(matches!(
        m.validate_commit_graph(),
        Err(VsdbError::Corrupt { .. })
    ));
}

type PublicationHook = Box<dyn FnOnce() -> crate::Result<()>>;
thread_local! {
    static PUBLICATION_HOOK: std::cell::RefCell<Option<PublicationHook>>=const{std::cell::RefCell::new(None)};
    static AFTER_PUBLICATION_HOOK: std::cell::RefCell<Option<PublicationHook>>=const{std::cell::RefCell::new(None)};
    static AFTER_SWEEP_CHUNK_HOOK: std::cell::RefCell<Option<PublicationHook>>=const{std::cell::RefCell::new(None)};
    static BEFORE_ANCHOR_SWEEP_HOOK: std::cell::RefCell<Option<PublicationHook>>=const{std::cell::RefCell::new(None)};
}
pub(crate) fn before_tree_publication() -> crate::Result<()> {
    PUBLICATION_HOOK.take().map_or(Ok(()), |hook| hook())
}
pub(crate) fn after_tree_publication() -> crate::Result<()> {
    AFTER_PUBLICATION_HOOK.take().map_or(Ok(()), |hook| hook())
}
pub(crate) fn after_sweep_chunk() -> crate::Result<()> {
    AFTER_SWEEP_CHUNK_HOOK.take().map_or(Ok(()), |hook| hook())
}
pub(crate) fn before_anchor_sweep() -> crate::Result<()> {
    BEFORE_ANCHOR_SWEEP_HOOK
        .take()
        .map_or(Ok(()), |hook| hook())
}
thread_local! {
    static STAGED_CLEANUP_FAILURE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}
/// Makes the next abandoned-build cleanup batch fail before it applies.
fn fail_next_staged_cleanup() {
    STAGED_CLEANUP_FAILURE.with(|flag| flag.set(true));
}
pub(crate) fn take_staged_cleanup_failure() -> bool {
    STAGED_CLEANUP_FAILURE.with(|flag| flag.replace(false))
}

fn map_with_unreachable_commit() -> (VerMap<u32, u32>, CommitId, CommitId) {
    let mut map = VerMap::<u32, u32>::new();
    let main = map.main_branch();
    map.insert(main, &1, &10).unwrap();
    let live = map.commit(main).unwrap();
    let side = map.create_branch("side", main).unwrap();
    map.insert(side, &2, &20).unwrap();
    let orphan = map.commit(side).unwrap();
    let live_root = map.get_commit(live).unwrap().root;
    let orphan_root = map.get_commit(orphan).unwrap().root;
    assert_ne!(orphan_root, live_root);
    // A branch head removed without its commit row is the recovery input:
    // the commit is still readable, and no live branch names its root.
    map.tree.nodes.remove(row(HEAD, side.raw()));
    map.tree.nodes.try_sync_wal().unwrap();
    assert_eq!(map.at(orphan).unwrap().get(&2), Some(20));
    (map, live, orphan)
}

/// Like [`map_with_unreachable_commit`], but the branch index is consistent:
/// the side branch's head, name and by-name rows are all removed. Read-only
/// recovery accepts this fixture instead of demanding writable index repair.
fn map_with_consistent_unreachable_commit() -> (VerMap<u32, u32>, CommitId, CommitId) {
    let mut map = VerMap::<u32, u32>::new();
    let main = map.main_branch();
    map.insert(main, &1, &10).unwrap();
    let live = map.commit(main).unwrap();
    let side = map.create_branch("side", main).unwrap();
    map.insert(side, &2, &20).unwrap();
    let orphan = map.commit(side).unwrap();
    map.tree.nodes.remove(row(HEAD, side.raw()));
    map.tree.nodes.remove(row(NAME, side.raw()));
    map.tree.nodes.remove(by_name("side"));
    map.tree.nodes.try_sync_wal().unwrap();
    assert_eq!(map.at(orphan).unwrap().get(&2), Some(20));
    (map, live, orphan)
}

#[test]
fn interrupted_repair_leaves_only_unreachable_pages() {
    use crate::basic::persistent_btree::object_key;
    let (mut map, live, orphan) = map_with_unreachable_commit();
    let id = map.save_meta().unwrap();
    let main = map.main_branch();
    let orphan_page = object_key(map.get_commit(orphan).unwrap().root);
    AFTER_PUBLICATION_HOOK.set(Some(Box::new(|| {
        Err(VsdbError::Io(std::io::Error::other(
            "interrupted after the synchronous repair batch",
        )))
    })));
    assert!(matches!(map.verify_and_gc(), Err(VsdbError::Io(_))));
    assert!(map.get_commit(orphan).is_none());
    assert!(map.tree.nodes.contains_key(orphan_page));
    assert!(matches!(
        map.at(orphan),
        Err(VsdbError::CommitNotFound { .. })
    ));
    assert_eq!(map.get(main, &1).unwrap(), Some(10));
    assert_eq!(map.at(live).unwrap().get(&1), Some(10));

    drop(map);
    let mut map = VerMap::<u32, u32>::from_meta(id).unwrap();
    assert!(!map.tree.nodes.contains_key(orphan_page));
    assert_eq!(map.verify_and_gc().unwrap().removed_commits, 0);
    assert_eq!(map.get(main, &1).unwrap(), Some(10));
    assert_eq!(map.at(live).unwrap().get(&1), Some(10));
}

#[test]
fn writable_reopen_sweeps_orphans_outside_a_valid_checkpoint() {
    use crate::basic::persistent_btree::object_key;
    let (mut map, live, orphan) = map_with_unreachable_commit();
    let orphan_commit = map.get_commit(orphan).unwrap();
    let key = object_key(orphan_commit.root);
    let page = map.tree.nodes.get(key).unwrap();
    let id = map.save_meta().unwrap();
    map.verify_and_gc().unwrap();
    map.flush().unwrap();
    // The checkpoint covers every live root. It cannot describe orphaned
    // objects left alongside that graph, so writable repair must sweep them.
    let mut batch = map.tree.nodes.batch();
    batch.insert(row(COMMIT, orphan.raw()), orphan_commit.bytes());
    batch.insert(key, page);
    batch.commit_sync().unwrap();
    drop(map);

    let reopened = VerMap::<u32, u32>::from_meta(id).unwrap();
    assert!(reopened.get_commit(orphan).is_none());
    assert!(!reopened.tree.nodes.contains_key(key));
    assert_eq!(reopened.at(live).unwrap().get(&1), Some(10));
}

#[test]
fn writable_recovery_counts_published_commit_removals_once() {
    let (mut map, _live, orphan) = map_with_unreachable_commit();
    assert_eq!(map.verify_and_gc().unwrap().removed_commits, 1);
    assert!(map.get_commit(orphan).is_none());
    assert_eq!(map.verify_and_gc().unwrap().removed_commits, 0);
}

#[test]
fn read_only_verify_and_gc_reports_only_retained_state() {
    use std::{env, fs, path::PathBuf, process::Command};

    const PROBE: &str = "VSDB_READ_ONLY_GC_COUNT_TEST";
    if let Some(mode) = env::var_os(PROBE) {
        let root = PathBuf::from(env::var_os("VSDB_BASE_DIR").unwrap());
        let token = root.join("token");
        if mode == "write" {
            crate::vsdb_configure(crate::VsdbOptions::new(&root)).unwrap();
            let (map, _live, orphan) = map_with_consistent_unreachable_commit();
            let id = map.save_meta().unwrap();
            fs::write(token, format!("{id} {orphan}")).unwrap();
            return;
        }
        crate::vsdb_configure(crate::VsdbOptions::read_only(&root)).unwrap();
        let saved = fs::read_to_string(token).unwrap();
        let (id, orphan) = saved.split_once(' ').unwrap();
        let id: crate::InstanceId = id.parse().unwrap();
        let orphan = CommitId::from_raw(orphan.parse::<u64>().unwrap());
        let mut map = VerMap::<u32, u32>::from_meta(id).unwrap();
        assert!(map.get_commit(orphan).is_some());
        for _ in 0..2 {
            let stats = map.verify_and_gc().unwrap();
            assert_eq!(stats.removed_commits, 0);
        }
        // The commit row and its data remain; read-only verification only
        // rebuilt the in-memory reference counts.
        assert!(map.get_commit(orphan).is_some());
        return;
    }

    let root =
        env::temp_dir().join(format!("vsdb-readonly-gc-{}", rand::random::<u128>()));
    for mode in ["write", "read"] {
        let out = Command::new(env::current_exe().unwrap())
            .args([
                "--exact",
                "versioned::test::read_only_verify_and_gc_reports_only_retained_state",
            ])
            .env(PROBE, mode)
            .env("VSDB_BASE_DIR", &root)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stdout)
        );
    }
    fs::remove_dir_all(root).unwrap();
}

fn repair_legacy_orphan_after(fail: impl FnOnce(&mut VerMap<u32, u32>)) {
    use crate::basic::persistent_btree::object_key;
    let (mut map, live, orphan) = map_with_unreachable_commit();
    // Older recovery could delete this page and leave the orphan commit row.
    let page = object_key(map.get_commit(orphan).unwrap().root);
    map.tree.nodes.remove(page);
    map.tree.nodes.try_sync_wal().unwrap();
    fail(&mut map);
    assert!(map.get_commit(orphan).is_some());
    assert_eq!(map.verify_and_gc().unwrap().removed_commits, 1);
    assert!(matches!(
        map.at(orphan),
        Err(VsdbError::CommitNotFound { commit_id }) if commit_id == orphan
    ));
    let main = map.main_branch();
    map.insert(main, &1, &11).unwrap();
    assert_eq!(map.get(main, &1).unwrap(), Some(11));
    assert_eq!(map.at(live).unwrap().get(&1), Some(10));
}

#[test]
fn repair_legacy_orphan_retries_a_failed_publication() {
    repair_legacy_orphan_after(|map| {
        PUBLICATION_HOOK.set(Some(Box::new(|| {
            Err(VsdbError::Io(std::io::Error::other(
                "one-time repair failure",
            )))
        })));
        assert!(matches!(map.verify_and_gc(), Err(VsdbError::Io(_))));
    });
}

#[test]
fn repair_legacy_orphan_after_rejected_bulk_load() {
    repair_legacy_orphan_after(|map| {
        assert!(matches!(
            map.bulk_load(map.main_branch(), [(2, 20), (1, 10)]),
            Err(VsdbError::InvalidConfig { .. })
        ));
    });
}

#[test]
fn repair_preserves_a_snapshot_acquired_during_publication() {
    use super::store::RETIRED;
    use crate::basic::persistent_btree::object_key;
    let (mut map, _, orphan) = map_with_unreachable_commit();
    let page = object_key(map.get_commit(orphan).unwrap().root);
    let reader = map.reader();
    let (send, receive) = std::sync::mpsc::channel();
    PUBLICATION_HOOK.set(Some(Box::new(move || {
        send.send(reader.at(orphan)?).unwrap();
        Ok(())
    })));
    assert_eq!(map.verify_and_gc().unwrap().removed_commits, 1);
    let snapshot = receive.try_recv().unwrap();
    assert!(map.get_commit(orphan).is_none());
    assert_eq!(snapshot.get(&2), Some(20));
    drop(snapshot);
    map.verify_and_gc().unwrap();
    assert!(!map.tree.nodes.contains_key(page));

    // When a snapshot of a removed orphan commit (acquired before or during
    // repair publication) outlives `close()`, `[0x05]` RETIRED must remain on
    // disk so the next writable reopen skips the `[0x07]` REFS checkpoint and
    // sweeps the orphaned pages.
    for during_publish in [false, true] {
        let (mut map, live, orphan) = map_with_unreachable_commit();
        let id = map.save_meta().unwrap();
        let orphan_root = map.get_commit(orphan).unwrap().root;
        let page = object_key(orphan_root);
        let retired = row(RETIRED, orphan_root);
        let snapshot = if during_publish {
            let reader = map.reader();
            let (tx, rx) = std::sync::mpsc::channel();
            PUBLICATION_HOOK.set(Some(Box::new(move || {
                tx.send(reader.at(orphan)?).unwrap();
                Ok(())
            })));
            assert_eq!(map.verify_and_gc().unwrap().removed_commits, 1);
            rx.try_recv().unwrap()
        } else {
            let snap = map.at(orphan).unwrap();
            assert_eq!(map.verify_and_gc().unwrap().removed_commits, 1);
            snap
        };
        assert_eq!(snapshot.get(&2), Some(20));
        map.close().unwrap();
        assert_eq!(snapshot.get(&2), Some(20));
        drop(snapshot);

        let reopened = VerMap::<u32, u32>::from_meta(id).unwrap();
        assert!(!reopened.tree.nodes.contains_key(page));
        assert!(!reopened.tree.nodes.contains_key(retired));
        assert_eq!(reopened.at(live).unwrap().get(&1), Some(10));
    }

    // If the snapshot drops *before* `close()`, `close()` drains both the
    // orphaned pages and the `[0x05]` RETIRED marker so no anchor remains.
    let (mut map, _, orphan) = map_with_unreachable_commit();
    let id = map.save_meta().unwrap();
    let orphan_root = map.get_commit(orphan).unwrap().root;
    let page = object_key(orphan_root);
    let retired = row(RETIRED, orphan_root);
    let snapshot = map.at(orphan).unwrap();
    assert_eq!(map.verify_and_gc().unwrap().removed_commits, 1);
    drop(snapshot);
    map.close().unwrap();
    let raw = VerMap::<u32, u32>::from_meta(id).unwrap();
    assert!(!raw.tree.nodes.contains_key(page));
    assert!(!raw.tree.nodes.contains_key(retired));
}

#[test]
fn readers_can_pin_old_roots_during_a_failing_wal_sync() {
    use std::{sync::mpsc, thread, time::Duration};
    let mut map = VerMap::<u64, u64>::new();
    let main = map.main_branch();
    map.insert(main, &1, &10).unwrap();
    let old = map.commit(main).unwrap();
    let feature = map.create_branch("feature", main).unwrap();
    map.insert(feature, &1, &20).unwrap();
    let tip = map.commit(feature).unwrap();
    let history = VerMap::<u64, u64>::from_meta(map.save_meta().unwrap()).unwrap();
    let reader = map.reader();
    let (entered, entered_rx) = mpsc::sync_channel(0);
    let (release, release_rx) = mpsc::sync_channel(0);
    let writer = thread::spawn(move || {
        PUBLICATION_HOOK.set(Some(Box::new(move || {
            entered.send(()).unwrap();
            release_rx.recv_timeout(Duration::from_secs(10)).unwrap();
            Err(VsdbError::Io(std::io::Error::other(
                "injected WAL sync failure",
            )))
        })));
        assert!(matches!(
            map.rollback_to(feature, old),
            Err(VsdbError::Io(_))
        ));
        map
    });
    entered_rx.recv_timeout(Duration::from_secs(10)).unwrap();
    assert_eq!(history.head_commit(feature).unwrap().unwrap().id(), tip);
    assert_eq!(history.log(feature).unwrap().len(), 2);
    let snapshot = reader.snapshot(feature).unwrap();
    assert_eq!(snapshot.get(&1), Some(20));
    release.send(()).unwrap();
    let mut map = writer.join().unwrap();
    assert_eq!(map.get(feature, &1).unwrap(), Some(20));
    map.rollback_to(feature, old).unwrap();
    assert_eq!(history.head_commit(feature).unwrap().unwrap().id(), old);
    assert_eq!(history.log(feature).unwrap().len(), 1);
    assert_eq!(reader.snapshot(feature).unwrap().get(&1), Some(10));
    assert_eq!(map.records(super::store::RETIRED).count(), 1);
    map.flush().unwrap();
    drop(map);
    drop(reader);
    assert_eq!(snapshot.clone().get(&1), Some(20));
}

#[test]
fn bulk_writes_return_codec_errors_and_clean_up_staged_rows() {
    use crate::{Result, ValueEnDe};
    struct Value(Vec<u8>);
    impl ValueEnDe for Value {
        fn encode_value_into(&self, dst: &mut Vec<u8>) -> Result<()> {
            if self.0.is_empty() {
                return Err(VsdbError::InvalidConfig {
                    detail: "empty value".into(),
                });
            }
            dst.extend_from_slice(&self.0);
            Ok(())
        }
        fn decode_value(bytes: &[u8]) -> Result<Self> {
            Ok(Self(bytes.to_vec()))
        }
    }
    let mut map = VerMap::<u32, Value>::new();
    let branch = map.main_branch();
    map.insert(branch, &0, &Value(vec![7])).unwrap();
    let id = map.save_meta().unwrap();
    let edits = [
        (0, None),
        (1, Some(Value(vec![8]))),
        (2, Some(Value(vec![]))),
    ];
    assert!(matches!(
        map.write_batch(branch, edits),
        Err(VsdbError::InvalidConfig { .. })
    ));
    // Trigger a staging flush before the last item fails to encode.
    let entries = (1..=1_100)
        .map(|k| (k, Value(vec![5; 16_384])))
        .chain([(1_101, Value(vec![]))]);
    assert!(matches!(
        map.bulk_load(branch, entries),
        Err(VsdbError::InvalidConfig { .. })
    ));
    assert_eq!(map.records(super::store::STAGE).count(), 0);
    assert_eq!(map.records(0x12).count(), 0);
    assert_eq!(map.records(0x10).count(), 1);
    map.close().unwrap();
    let mut map = VerMap::<u32, Value>::from_meta_verified(id).unwrap();
    assert_eq!(map.get(branch, &0).unwrap().unwrap().0, [7]);
    assert!(map.get(branch, &1).unwrap().is_none());
    map.commit(branch).unwrap();
}

#[test]
fn invalid_late_bulk_entry_preserves_working_root_and_recovers_staged_pages() {
    let mut map = VerMap::<u32, Vec<u8>>::new();
    let main = map.main_branch();
    map.insert(main, &1, &vec![10]).unwrap();
    let id = map.save_meta().unwrap();
    let input = (0..1100)
        .map(|i| (i, vec![i as u8; 16384]))
        .chain([(0, vec![99])]);
    assert!(matches!(
        map.bulk_load(main, input),
        Err(VsdbError::InvalidConfig { .. })
    ));
    // In-process abort immediately removes flushed >16 MiB STAGE anchors and
    // private chunks so close() + from_meta() preserves the [0x07] REFS fast path.
    assert_eq!(map.records(super::store::STAGE).count(), 0);
    assert_eq!(map.records(0x10).count(), 1);
    assert_eq!(map.records(0x12).count(), 0);
    assert_eq!(
        map.snapshot(main).unwrap().iter().collect::<Vec<_>>(),
        vec![(1, vec![10])]
    );
    map.close().unwrap();

    let mut reopened = VerMap::<u32, Vec<u8>>::from_meta(id).unwrap();
    assert!(reopened.tree.nodes.get(super::store::REFS).is_some());
    assert_eq!(
        reopened.snapshot(main).unwrap().iter().collect::<Vec<_>>(),
        vec![(1, vec![10])]
    );

    // Also verify crash-recovery when a hard process exit leaves STAGE + page rows.
    let mut hdr = Header::get(&reopened.tree.nodes).unwrap();
    let orphan_id = crate::basic::persistent_btree::LEAF | hdr.next_id;
    hdr.next_id += 1;
    let orphan_page = crate::basic::persistent_btree::Node::Leaf {
        keys: vec![b"orphan".to_vec()],
        values: vec![crate::basic::persistent_btree::LeafVal::Bytes(
            b"v".to_vec(),
        )],
    }
    .encode();
    reopened.tree.nodes.insert([0], hdr.bytes());
    reopened.tree.nodes.insert(
        crate::basic::persistent_btree::object_key(orphan_id),
        orphan_page,
    );
    reopened
        .tree
        .nodes
        .insert(super::store::row(super::store::STAGE, orphan_id), []);
    drop(reopened);

    let mut recovered = VerMap::<u32, Vec<u8>>::from_meta(id).unwrap();
    assert_eq!(recovered.records(super::store::STAGE).count(), 0);
    let stats = recovered.verify_and_gc().unwrap();
    assert_eq!(stats.live_objects, 1);
    assert_eq!(recovered.records(0x10).count(), 1);
    assert_eq!(recovered.records(0x12).count(), 0);
}

#[test]
fn reference_checkpoint_falls_back_to_verified_recount_on_checksum_or_generation_mismatch()
 {
    let mut map = VerMap::<u32, u32>::new();
    let main = map.main_branch();
    map.bulk_load(main, (0..1024).map(|x| (x, x))).unwrap();
    map.commit(main).unwrap();
    map.flush().unwrap();
    let id = map.save_meta().unwrap();
    let good = map.tree.nodes.get(super::store::REFS).unwrap();
    let mut bad = good.clone();
    *bad.last_mut().unwrap() ^= 1;
    map.tree.nodes.insert(super::store::REFS, bad);
    drop(map);
    let mut map = VerMap::<u32, u32>::from_meta(id).unwrap();
    map.insert(main, &0, &999).unwrap();
    map.tree.nodes.insert(super::store::REFS, good);
    drop(map);
    let mut map = VerMap::<u32, u32>::from_meta(id).unwrap();
    assert_eq!(map.get(main, &0).unwrap(), Some(999));
    map.flush().unwrap();
    let header = Header::get(&map.tree.nodes).unwrap();
    let bytes = map.tree.nodes.get(super::store::REFS).unwrap();
    assert_eq!(
        u64::from_le_bytes(bytes[..8].try_into().unwrap()),
        header.generation
    );
}

#[test]
fn missing_pinned_leaf_aborts_gc_before_sweeping_its_blobs() {
    let mut map = VerMap::<u32, Vec<u8>>::new();
    let fork = map.create_branch("fork", map.main_branch()).unwrap();
    map.bulk_load(fork, (0..10).map(|i| (i, vec![i as u8; 2048])))
        .unwrap();
    let root = map.get_branch(fork).unwrap().dirty_root;
    let snap = map.snapshot(fork).unwrap();
    map.delete_branch(fork).unwrap();
    map.tree
        .nodes
        .remove(crate::basic::persistent_btree::object_key(root));
    assert_eq!(map.records(0x12).count(), 10);
    assert!(matches!(
        map.verify_and_gc(),
        Err(VsdbError::Corrupt { .. })
    ));
    assert_eq!(map.records(0x12).count(), 10);
    drop(snap);
}

#[test]
fn gc_returns_corrupt_on_damaged_pinned_snapshot_child_page() {
    let mut map = VerMap::<u32, u32>::new();
    let main = map.main_branch();
    let fork = map.create_branch("fork", main).unwrap();
    for i in 0..80 {
        map.insert(fork, &i, &i).unwrap();
    }
    let commit = map.commit(fork).unwrap();
    let root = map.get_commit(commit).unwrap().root;
    let snap = map.at(commit).unwrap();
    map.delete_branch(fork).unwrap();
    let root_bytes = map
        .tree
        .nodes
        .get(crate::basic::persistent_btree::object_key(root))
        .unwrap();
    let children = crate::basic::persistent_btree::Node::decode_children(&root_bytes);
    let child_key = crate::basic::persistent_btree::object_key(children[0]);
    map.tree.nodes.insert(child_key, vec![0xff, 0xff]);
    assert!(matches!(map.gc(), Err(VsdbError::Corrupt { .. })));
    drop(snap);
}

#[test]
fn vermap_blob_leaf_shares_blobs_across_commits_reopen_and_revert() {
    let mut map = VerMap::<u32, Vec<u8>>::new();
    let main = map.main_branch();
    map.bulk_load(main, (0..64).map(|k| (k, vec![k as u8; 2048])))
        .unwrap();
    let c1 = map.commit(main).unwrap();
    let blobs_c1 = map.records(0x12).count();
    assert_eq!(blobs_c1, 64);

    // Updating 1 key in a 32-key BLOB_LEAF adds only 1 new [0x12] blob while
    // retaining c1's blob, sharing the other 31 sibling blobs across c1 and c2.
    map.insert(main, &5, &vec![0xaa; 2048]).unwrap();
    assert!(map.has_uncommitted(main).unwrap());
    let c2 = map.commit(main).unwrap();
    assert_eq!(map.records(0x12).count(), 65);

    // Reverting back to c2's bytes on working state leaves the branch clean.
    map.insert(main, &5, &vec![0xbb; 2048]).unwrap();
    assert!(map.has_uncommitted(main).unwrap());
    map.insert(main, &5, &vec![0xaa; 2048]).unwrap();
    assert!(!map.has_uncommitted(main).unwrap());

    // [0x07] REFS checkpoint + reopen + verify_and_gc preserve shared blobs.
    let id = map.save_meta().unwrap();
    map.close().unwrap();
    let mut reopened = VerMap::<u32, Vec<u8>>::from_meta(id).unwrap();
    assert_eq!(reopened.at(c1).unwrap().get(&5), Some(vec![5; 2048]));
    assert_eq!(reopened.at(c2).unwrap().get(&5), Some(vec![0xaa; 2048]));
    assert_eq!(reopened.at(c1).unwrap().get(&6), Some(vec![6; 2048]));
    assert_eq!(reopened.at(c2).unwrap().get(&6), Some(vec![6; 2048]));
    let stats = reopened.verify_and_gc().unwrap();
    assert!(stats.live_objects >= 66);
    assert_eq!(reopened.records(0x12).count(), 66);
    reopened.discard(main).unwrap();
    assert_eq!(reopened.records(0x12).count(), 65);
}

#[test]
fn concurrent_readers_and_failed_publish_keep_cached_heads_linearizable() {
    use std::{
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
        thread,
    };

    let mut writer: VerMap<u32, u32> = VerMap::new();
    let main = writer.main_branch();
    for k in 0u32..64 {
        writer.insert(main, &k, &0).unwrap();
    }
    writer.commit(main).unwrap();

    // Prime RefState.heads and verify a simulated publish failure clears the cache
    // without exposing uncommitted heads.
    assert_eq!(writer.get(main, &0).unwrap(), Some(0));
    PUBLICATION_HOOK.set(Some(Box::new(|| {
        Err(VsdbError::Io(std::io::Error::other(
            "injected publish failure",
        )))
    })));
    assert!(writer.insert(main, &0, &999).is_err());
    assert_eq!(writer.get(main, &0).unwrap(), Some(0));

    let reader = writer.reader();
    let alias: Arc<VerMap<u32, u32>> = Arc::new(
        postcard::from_bytes(&postcard::to_allocvec(&writer).unwrap()).unwrap(),
    );
    let stop = Arc::new(AtomicBool::new(false));

    let mut handles = Vec::new();
    for tid in 0..4u32 {
        let r = reader.clone();
        let a = Arc::clone(&alias);
        let stop_flag = Arc::clone(&stop);
        handles.push(thread::spawn(move || {
            let mut checks = 0u64;
            while !stop_flag.load(Ordering::Acquire) || checks < 64 {
                let snap = r.snapshot(main).unwrap();
                let v0 = snap.get(&0).unwrap();
                // Every key in a batch write is updated atomically to the same epoch.
                assert_eq!(snap.get(&63), Some(v0));
                let direct = a.get(main, &(tid * 13)).unwrap().unwrap();
                assert!(direct <= 60);
                assert!(a.contains_key(main, &(tid * 13)).unwrap());
                assert!(!a.contains_key(main, &10_000).unwrap());
                checks += 1;
            }
        }));
    }

    for epoch in 1u32..=60 {
        writer
            .write_batch(main, (0u32..64).map(|k| (k, Some(epoch))))
            .unwrap();
        if epoch % 10 == 0 {
            writer.commit(main).unwrap();
        }
    }
    stop.store(true, Ordering::Release);
    for h in handles {
        h.join().unwrap();
    }
    assert_eq!(alias.get(main, &0).unwrap(), Some(60));
}

#[test]
fn read_only_restore_rejects_inconsistent_name_rows() {
    use std::{env, fs, path::PathBuf, process::Command};

    const PROBE: &str = "VSDB_READ_ONLY_BRANCH_INDEX_TEST";
    if let Some(mode) = env::var_os(PROBE) {
        let root = PathBuf::from(env::var_os("VSDB_BASE_DIR").unwrap());
        let token = root.join("token");
        if mode == "write" {
            crate::vsdb_configure(crate::VsdbOptions::new(&root)).unwrap();
            let mut map = VerMap::<u32, u32>::new();
            let branch = map.create_branch("side", map.main_branch()).unwrap();
            let id = map.save_meta().unwrap();
            map.tree
                .nodes
                .insert(by_name("main"), branch.raw().to_le_bytes());
            map.tree.nodes.remove(by_name("side"));
            map.tree.nodes.try_sync_wal().unwrap();
            fs::write(token, id.to_string()).unwrap();
        } else {
            crate::vsdb_configure(crate::VsdbOptions::read_only(&root)).unwrap();
            let id: crate::InstanceId =
                fs::read_to_string(token).unwrap().parse().unwrap();
            assert!(matches!(
                VerMap::<u32, u32>::from_meta(id),
                Err(VsdbError::Corrupt { .. })
            ));
        }
        return;
    }
    let root =
        env::temp_dir().join(format!("vsdb-readonly-names-{}", rand::random::<u128>()));
    for mode in ["write", "read"] {
        let out = Command::new(env::current_exe().unwrap())
            .args([
                "--exact",
                "versioned::test::read_only_restore_rejects_inconsistent_name_rows",
            ])
            .env(PROBE, mode)
            .env("VSDB_BASE_DIR", &root)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stdout)
        );
    }
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn dependent_working_edits_publish_once_and_abort_cleanly() {
    let mut map = VerMap::<u64, u64>::new();
    let branch = map.main_branch();
    map.insert(branch, &1, &10).unwrap();
    let committed = map.commit(branch).unwrap();
    let old = map.snapshot(branch).unwrap();
    let generation = || {
        super::store::Header::get(&map.tree.nodes)
            .unwrap()
            .generation
    };
    let before = generation();
    map.edit_working(branch, 512, |edit| {
        let current = edit.get(&1)?.unwrap();
        edit.insert(&1, &(current + 3))?;
        edit.insert(&2, &(edit.get(&1)?.unwrap() * 2))?;
        edit.remove(&1)?;
        assert_eq!(edit.get(&1)?, None);
        edit.insert(&1, &7)
    })
    .unwrap();
    assert_eq!(
        super::store::Header::get(&map.tree.nodes)
            .unwrap()
            .generation,
        before + 1
    );
    assert_eq!(old.get(&1), Some(10));
    assert_eq!(map.get(branch, &1).unwrap(), Some(7));
    assert_eq!(map.get(branch, &2).unwrap(), Some(26));
    assert_eq!(map.head_commit(branch).unwrap().unwrap().id(), committed);
    let original = super::store::Header::get(&map.tree.nodes)
        .unwrap()
        .generation;
    map.edit_working(branch, 0, |edit| {
        assert_eq!(edit.get(&1)?, Some(7));
        Ok(())
    })
    .unwrap();
    let abort = |edit: &mut super::map::WorkingEdit<'_, u64, u64>| {
        edit.insert(&1, &50)?;
        Err::<(), _>(std::io::Error::other("abort test edit").into())
    };
    assert!(map.edit_working(branch, 512, abort).is_err());
    assert!(
        map.edit_working(branch, 80, |edit| {
            edit.insert(&1, &42)?;
            edit.remove(&2)
        })
        .is_err()
    );
    assert_eq!(map.get(branch, &1).unwrap(), Some(7));
    assert_eq!(
        super::store::Header::get(&map.tree.nodes)
            .unwrap()
            .generation,
        original
    );
    let id = map.save_meta().unwrap();
    let restored = VerMap::<u64, u64>::from_meta(id).unwrap();
    assert_eq!(restored.get(branch, &2).unwrap(), Some(26));
}

#[test]
fn working_overlay_reuses_its_charge_and_rejects_a_changed_root() {
    let mut map = VerMap::<u64, u64>::new();
    let branch = map.main_branch();
    // Eight encoded key bytes, one postcard value byte, and one entry.
    map.edit_working(branch, 73, |edit| {
        edit.insert(&1, &3)?;
        edit.insert(&1, &4)?;
        edit.remove(&1)?;
        edit.insert(&1, &5)
    })
    .unwrap();
    let saved = map.save_meta().unwrap();
    let mut alias = VerMap::<u64, u64>::from_meta(saved).unwrap();
    let error = map
        .edit_working(branch, 512, |edit| {
            edit.insert(&1, &100)?;
            alias.insert(branch, &1, &11)?;
            assert_eq!(edit.get(&1)?, Some(100));
            Ok(())
        })
        .unwrap_err();
    assert!(
        matches!(error, crate::VsdbError::WorkingRootChanged { branch_id } if branch_id == branch)
    );
    assert_eq!(map.get(branch, &1).unwrap(), Some(11));
}

#[test]
fn working_edit_releases_its_temporary_read_lease_before_root_publication() {
    let mut map = VerMap::<u64, u64>::new();
    let branch = map.main_branch();
    map.insert(branch, &1, &7).unwrap();
    map.edit_working(branch, 256, |edit| edit.insert(&1, &8))
        .unwrap();
    assert_eq!(map.records(super::store::RETIRED).count(), 0);
    let pinned = map.snapshot(branch).unwrap();
    map.edit_working(branch, 256, |edit| edit.insert(&1, &9))
        .unwrap();
    assert_eq!(pinned.get(&1), Some(8));
    assert_eq!(map.get(branch, &1).unwrap(), Some(9));
}

#[test]
fn failed_read_from_leased_root_does_not_publish_staged_edits() {
    use crate::basic::persistent_btree::object_key;
    let mut map = VerMap::<u64, u64>::new();
    let branch = map.main_branch();
    map.insert(branch, &1, &7).unwrap();
    let saved = map.save_meta().unwrap();
    drop(map);
    let mut restored = VerMap::<u64, u64>::from_meta(saved).unwrap();
    let generation = super::store::Header::get(&restored.tree.nodes)
        .unwrap()
        .generation;
    let head = restored.get_branch(branch).unwrap();
    restored.tree.nodes.remove(object_key(head.dirty_root));
    let err = restored
        .edit_working(branch, 512, |edit| {
            edit.insert(&2, &12)?;
            edit.get(&1)
        })
        .unwrap_err();
    assert!(matches!(err, crate::VsdbError::Corrupt { .. }));
    assert_eq!(restored.get_branch(branch).unwrap(), head);
    assert_eq!(
        super::store::Header::get(&restored.tree.nodes)
            .unwrap()
            .generation,
        generation
    );
}

#[test]
fn working_edit_checks_leaf_bounds_and_reads_overflow_at_the_captured_root() {
    use crate::basic::persistent_btree::object_key;
    let mut map = VerMap::<u64, Vec<u8>>::new();
    let branch = map.main_branch();
    let payload = vec![0x52; 4096];
    map.write_batch(branch, (0..80).map(|key| (key, Some(payload.clone()))))
        .unwrap();
    map.edit_working(branch, 0, |edit| {
        assert_eq!(edit.get(&42)?, Some(payload.clone()));
        assert_eq!(edit.get(&81)?, None);
        Ok(())
    })
    .unwrap();
    let head = map.get_branch(branch).unwrap();
    map.tree
        .nodes
        .insert(object_key(head.dirty_root), [0x19, 255, 0, 0]);
    let err = map
        .edit_working(branch, 128, |edit| {
            edit.remove(&12)?;
            edit.get(&42)
        })
        .unwrap_err();
    assert!(matches!(err, crate::VsdbError::Corrupt { .. }));
    assert_eq!(map.get_branch(branch).unwrap(), head);
}

#[test]
fn working_read_detects_wrong_leaf_class_and_an_out_of_bounds_slot() {
    use crate::basic::persistent_btree::{
        BLOB, CLASS_MASK, LEAF, LeafVal, Node, NodeView, object_key,
    };
    let mut map = VerMap::<u64, Vec<u8>>::new();
    let branch = map.main_branch();
    map.insert(branch, &1, &vec![0x68; 4096]).unwrap();
    map.commit(branch).unwrap();
    let old = map.get_branch(branch).unwrap().dirty_root;
    let raw = map.tree.nodes.get(object_key(old)).unwrap();
    let blob = NodeView::open(&raw).unwrap().edges()[0];
    assert_eq!(blob & CLASS_MASK, BLOB);
    map.insert(branch, &1, &vec![9]).unwrap();
    let head = map.get_branch(branch).unwrap();
    assert_eq!(head.dirty_root & CLASS_MASK, LEAF);
    let key = object_key(head.dirty_root);
    let mut invalid_slot = map.tree.nodes.get(key).unwrap();
    invalid_slot[2..6].copy_from_slice(&u32::MAX.to_le_bytes());
    let contradictory = Node::Leaf {
        keys: vec![1u64.to_be_bytes().to_vec()],
        values: vec![LeafVal::Blob(blob)],
    }
    .encode();
    for damaged in [vec![0x18, 0], invalid_slot, contradictory] {
        map.tree.nodes.insert(key, damaged);
        let result = map.edit_working(branch, 512, |edit| {
            edit.insert(&20, &vec![0])?;
            edit.get(&1)
        });
        assert!(matches!(result, Err(crate::VsdbError::Corrupt { .. })));
        assert_eq!(map.get_branch(branch).unwrap(), head);
    }
}

#[test]
fn failed_clone_in_wipes_copied_destination_prefix() {
    use crate::basic::persistent_btree::object_key;
    use serde::{
        Deserialize,
        de::value::{BytesDeserializer, Error as ValueError},
    };

    let dst = crate::Namespace::create().unwrap();
    let dst_id = dst.id();
    let open_prefix = |map_id: u64| -> crate::MapxRaw {
        let frame = [
            b"VSMAPX02".as_slice(),
            &map_id.to_le_bytes(),
            &dst_id.to_le_bytes(),
        ]
        .concat();
        crate::MapxRaw::deserialize(BytesDeserializer::<ValueError>::new(&frame))
            .unwrap()
    };

    // Case 1: corrupt HEADER fails before PersistentBTree construction.
    let mut bad_hdr = VerMap::<u64, u64>::new();
    let main = bad_hdr.main_branch();
    bad_hdr.insert(main, &1, &10).unwrap();
    bad_hdr.tree.nodes.insert(super::store::HEADER, [0xff; 4]);
    let allocated = loop {
        let base = crate::MapxRaw::new_in(&dst).instance_id().map_id;
        assert!(matches!(
            bad_hdr.clone_in(&dst),
            Err(crate::VsdbError::Corrupt { .. })
        ));
        if crate::MapxRaw::new_in(&dst).instance_id().map_id == base + 2 {
            break base + 1;
        }
    };
    assert_eq!(open_prefix(allocated).iter().count(), 0);

    // Case 2: corrupt reachable page fails deep verification in recover(true).
    let mut bad_page = VerMap::<u64, u64>::new();
    let main = bad_page.main_branch();
    bad_page
        .bulk_load(main, (0..128u64).map(|k| (k, k * 3)))
        .unwrap();
    bad_page.commit(main).unwrap();
    let root = bad_page.get_branch(main).unwrap().dirty_root;
    bad_page.tree.nodes.insert(object_key(root), [0x18, 0]);
    for _ in 0..2 {
        let allocated = loop {
            let base = crate::MapxRaw::new_in(&dst).instance_id().map_id;
            assert!(matches!(
                bad_page.clone_in(&dst),
                Err(crate::VsdbError::Corrupt { .. })
            ));
            if crate::MapxRaw::new_in(&dst).instance_id().map_id == base + 2 {
                break base + 1;
            }
        };
        assert_eq!(open_prefix(allocated).iter().count(), 0);
    }

    drop(dst);
    crate::Namespace::close_by_id(dst_id).unwrap();
    crate::Namespace::destroy(dst_id).unwrap();
}

#[test]
fn rejected_final_publication_reclaims_spilled_stage_markers_and_blobs() {
    let mut map = VerMap::<u32, Vec<u8>>::new();
    let main = map.main_branch();
    map.insert(main, &0, &vec![7]).unwrap();
    let id = map.save_meta().unwrap();

    // Case 1: final publication fails after >16 MiB of staged pages and blobs
    // have already been flushed with [0x06] STAGE anchors.
    PUBLICATION_HOOK.set(Some(Box::new(|| {
        Err(VsdbError::Io(std::io::Error::other(
            "injected final publish rejection",
        )))
    })));
    assert!(matches!(
        map.bulk_load(main, (1..=1_100).map(|k| (k, vec![5u8; 16_384]))),
        Err(VsdbError::Io(_))
    ));
    assert_eq!(map.records(super::store::STAGE).count(), 0);
    assert_eq!(map.records(0x12).count(), 0);
    assert_eq!(map.records(0x10).count(), 1);
    assert_eq!(map.get(main, &0).unwrap(), Some(vec![7]));

    // Subsequent edit + flush() must neither strand objects nor leave anchors.
    map.insert(main, &9_999, &vec![9]).unwrap();
    map.flush().unwrap();
    assert_eq!(map.records(super::store::STAGE).count(), 0);
    assert_eq!(map.records(0x12).count(), 0);

    // Case 2: generation overflow in VerMap::publish after staging spill.
    let mut hdr = super::store::Header::get(&map.tree.nodes).unwrap();
    let saved_gen = hdr.generation;
    hdr.generation = u64::MAX;
    map.tree.nodes.insert(super::store::HEADER, hdr.bytes());
    assert!(matches!(
        map.bulk_load(main, (1..=1_100).map(|k| (k, vec![6u8; 16_384]))),
        Err(VsdbError::Corrupt { .. })
    ));
    assert_eq!(map.records(super::store::STAGE).count(), 0);
    assert_eq!(map.records(0x12).count(), 0);
    hdr.generation = saved_gen;
    hdr.next_id = map.tree.next_id();
    map.tree.nodes.insert(super::store::HEADER, hdr.bytes());

    // Case 3: ambiguous WAL I/O queuing defers unowned staged objects and
    // STAGE markers until the next successful publication + flush().
    let ambig_start = map.tree.next_id();
    let blob_id = crate::basic::persistent_btree::BLOB | ambig_start;
    let leaf_id = crate::basic::persistent_btree::BLOB_LEAF | (ambig_start + 1);
    let mut hdr = super::store::Header::get(&map.tree.nodes).unwrap();
    hdr.next_id = ambig_start + 2;
    map.tree.nodes.insert(super::store::HEADER, hdr.bytes());
    map.tree.nodes.insert(
        crate::basic::persistent_btree::object_key(blob_id),
        vec![0xab; 2048],
    );
    map.tree
        .nodes
        .insert(super::store::row(super::store::STAGE, leaf_id), []);
    map.tree
        .defer_ambiguous_staged(vec![leaf_id], ambig_start, ambig_start + 2);
    assert_eq!(map.records(super::store::STAGE).count(), 1);
    assert_eq!(map.records(0x12).count(), 1);
    map.insert(main, &10_000, &vec![11]).unwrap();
    map.flush().unwrap();
    assert_eq!(map.records(super::store::STAGE).count(), 0);
    assert_eq!(map.records(0x12).count(), 0);

    map.close().unwrap();
    let mut reopened = VerMap::<u32, Vec<u8>>::from_meta_verified(id).unwrap();
    assert_eq!(reopened.get(main, &0).unwrap(), Some(vec![7]));
    assert_eq!(reopened.get(main, &9_999).unwrap(), Some(vec![9]));
    assert_eq!(reopened.get(main, &10_000).unwrap(), Some(vec![11]));
    let stats = reopened.verify_and_gc().unwrap();
    assert_eq!(stats.live_objects, 1);
}

#[test]
fn failed_staged_cleanup_reclaims_abandoned_chunks_after_recount() {
    let mut map = VerMap::<u32, Vec<u8>>::new();
    let main = map.main_branch();
    map.insert(main, &0, &vec![7]).unwrap();
    let id = map.save_meta().unwrap();

    // The rejected bulk load spills more than 16 MiB into staged chunks.
    // Its cleanup batch then fails before applying, so the abandoned pages
    // and blobs stay durable while the in-memory counts still name them as
    // build-local nodes. Cleanup must follow ownership by the published
    // roots, not the stale count map.
    fail_next_staged_cleanup();
    let input = (0..1_100)
        .map(|i| (i, vec![i as u8; 16_384]))
        .chain([(0, vec![99])]);
    assert!(matches!(
        map.bulk_load(main, input),
        Err(VsdbError::InvalidConfig { .. })
    ));

    // The next publication drains the deferred removals, and the checkpoint
    // written afterwards must not hide the abandoned objects.
    map.insert(main, &9_999, &vec![9]).unwrap();
    map.flush().unwrap();
    assert_eq!(map.records(super::store::STAGE).count(), 0);
    assert_eq!(map.records(0x12).count(), 0);
    assert_eq!(map.records(0x10).count(), 1);
    assert_eq!(map.get(main, &0).unwrap(), Some(vec![7]));
    assert_eq!(map.get(main, &9_999).unwrap(), Some(vec![9]));

    map.close().unwrap();
    let mut reopened = VerMap::<u32, Vec<u8>>::from_meta_verified(id).unwrap();
    assert_eq!(reopened.verify_and_gc().unwrap().live_objects, 1);
}

#[test]
fn failed_sibling_read_discards_the_replacement_leaf_and_allows_retry() {
    use crate::basic::persistent_btree::{LEAF, MAX_KEYS, MIN_KEYS, Node, object_key};

    let mut map = VerMap::<u32, u32>::new();
    let branch = map.main_branch();
    for k in 0..=MAX_KEYS as u32 {
        map.insert(branch, &k, &k).unwrap();
    }
    let commit = map.commit(branch).unwrap();
    let head = map.get_branch(branch).unwrap();
    let Node::Internal { children, .. } = map.tree.node(head.dirty_root) else {
        panic!("expected two leaves");
    };
    assert_eq!(children.len(), 2);
    assert_eq!(map.tree.node(children[0]).key_count(), MIN_KEYS);
    let sibling = object_key(children[1]);
    let saved = map.tree.nodes.get(sibling).unwrap();
    let serial = map.tree.next_id();
    map.tree.nodes.remove(sibling);
    assert!(matches!(
        map.remove(branch, &0),
        Err(VsdbError::Corrupt { .. })
    ));
    assert!(map.tree.next_id() > serial);
    assert_eq!(map.get_branch(branch).unwrap(), head);
    assert!(map.tree.nodes.get(object_key(LEAF | serial)).is_none());

    map.tree.nodes.insert(sibling, saved);
    assert_eq!(map.at(commit).unwrap().get(&0), Some(0));
    map.remove(branch, &0).unwrap();
    map.commit(branch).unwrap();
    assert_eq!(map.get(branch, &0).unwrap(), None);
    assert_eq!(map.at(commit).unwrap().get(&0), Some(0));
    assert!(map.tree.nodes.get(object_key(LEAF | serial)).is_none());
    map.verify_and_gc().unwrap();
}

#[test]
fn verify_and_gc_propagates_sst_corruption_without_panicking() {
    use std::fs;

    fn payload(id: u64) -> Vec<u8> {
        let mut bytes = vec![0u8; 256];
        for (j, out) in bytes.as_chunks_mut::<8>().0.iter_mut().enumerate() {
            let n = id * 32 + j as u64;
            let mixed = n.wrapping_add(0x9e3779b97f4a7c15);
            let mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
            let mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d049bb133111eb);
            out.copy_from_slice(&(mixed ^ (mixed >> 31)).to_le_bytes());
        }
        bytes
    }

    let ns = crate::Namespace::create_with(crate::NamespaceOpts {
        shards: 1,
        mem_budget_mb: Some(128),
        ..Default::default()
    })
    .unwrap();
    let ns_id = ns.id();
    let mut map = VerMap::<u64, Vec<u8>>::new_in(&ns);
    let main = map.main_branch();
    map.bulk_load(main, (0..5_000u64).map(|k| (k, payload(k))))
        .unwrap();
    map.commit(main).unwrap();
    let id = map.save_meta().unwrap();
    ns.flush();

    let files: Vec<_> = fs::read_dir(ns.path().join("mmdb/shard_00"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|ext| ext == "sst"))
        .collect();
    assert_eq!(files.len(), 1);
    let mut contents = fs::read(&files[0]).unwrap();
    let needle = payload(2_500);
    let offset = contents
        .windows(32)
        .position(|w| w == &needle[..32])
        .unwrap();
    contents[offset + 16] ^= 1;
    fs::write(&files[0], contents).unwrap();

    for result in [
        map.get(main, &2_500).map(|_| ()),
        map.contains_key(main, &2_500).map(|_| ()),
        map.remove(main, &2_500),
        map.verify_and_gc().map(|_| ()),
        VerMap::<u64, Vec<u8>>::from_meta_verified(id).map(|_| ()),
    ] {
        assert!(matches!(
            result,
            Err(VsdbError::Storage {
                kind: crate::StorageErrorKind::Corruption,
                ..
            })
        ));
    }

    drop(map);
    drop(ns);
    crate::Namespace::close_by_id(ns_id).unwrap();
    crate::Namespace::destroy(ns_id).unwrap();
}

#[test]
fn commit_ancestry_propagates_corrupt_or_missing_parent_instead_of_mismerging() {
    let mut map = VerMap::<u32, u32>::new();
    let main = map.main_branch();
    map.insert(main, &1, &10).unwrap();
    map.insert(main, &2, &20).unwrap();
    let c1 = map.commit(main).unwrap();

    let feat = map.create_branch("feat", main).unwrap();
    map.insert(feat, &3, &30).unwrap();
    let _f1 = map.commit(feat).unwrap();

    // Advance main twice (c1 -> c2 -> c3) so c2 is a strict intermediate
    // parent between main's tip c3 and the common ancestor c1.
    map.insert(main, &1, &99).unwrap();
    map.remove(main, &2).unwrap();
    let c2 = map.commit(main).unwrap();
    map.insert(main, &4, &40).unwrap();
    let c3 = map.commit(main).unwrap();
    let c3_head = map.get_branch(main).unwrap();

    let c2_key = super::store::row(COMMIT, c2.raw());
    let saved_c2 = map.tree.nodes.get(c2_key).unwrap();

    // Case 1: malformed intermediate commit row c2 must abort merge and
    // rollback_to(main, c1) with VsdbError::Corrupt rather than dropping the
    // common ancestor c1 and replaying feat from EMPTY_ROOT.
    map.tree.nodes.insert(c2_key, [0xff; 7]);
    assert!(matches!(
        map.merge(feat, main),
        Err(VsdbError::Corrupt { .. })
    ));
    assert!(matches!(
        map.rollback_to(main, c1),
        Err(VsdbError::Corrupt { .. })
    ));
    assert_eq!(map.get_branch(main).unwrap(), c3_head);
    assert_eq!(map.get(main, &1).unwrap(), Some(99));
    assert_eq!(map.get(main, &2).unwrap(), None);

    // Case 2: missing intermediate parent row c2 (broken parent link) must
    // also report VsdbError::Corrupt on merge, rollback_to, and log.
    map.tree.nodes.remove(c2_key);
    assert!(matches!(
        map.merge(feat, main),
        Err(VsdbError::Corrupt { .. })
    ));
    assert!(matches!(
        map.rollback_to(main, c1),
        Err(VsdbError::Corrupt { .. })
    ));
    assert!(matches!(map.log(main), Err(VsdbError::Corrupt { .. })));
    assert_eq!(map.get_branch(main).unwrap(), c3_head);

    // Restore c2; normal merge must preserve target's key 1 update, key 2
    // deletion, and key 4 insertion alongside feat's key 3 insertion.
    map.tree.nodes.insert(c2_key, saved_c2);
    let merged = map.merge(feat, main).unwrap();
    assert_ne!(merged, c3);
    assert_eq!(map.get(main, &1).unwrap(), Some(99));
    assert_eq!(map.get(main, &2).unwrap(), None);
    assert_eq!(map.get(main, &3).unwrap(), Some(30));
    assert_eq!(map.get(main, &4).unwrap(), Some(40));
}

#[test]
fn convenience_commit_queries_panic_on_corrupt_or_missing_parent_commits() {
    use std::panic::{AssertUnwindSafe, catch_unwind};

    let mut map = VerMap::<u32, u32>::new();
    let main = map.main_branch();
    map.insert(main, &1, &10).unwrap();
    let c1 = map.commit(main).unwrap();
    map.insert(main, &2, &20).unwrap();
    let c2 = map.commit(main).unwrap();
    map.insert(main, &3, &30).unwrap();
    let c3 = map.commit(main).unwrap();

    let c2_key = super::store::row(COMMIT, c2.raw());
    map.tree.nodes.insert(c2_key, [0xff; 5]);

    assert!(catch_unwind(AssertUnwindSafe(|| map.get_commit(c2))).is_err());
    assert!(catch_unwind(AssertUnwindSafe(|| map.fork_point(c3, c1))).is_err());
    assert!(catch_unwind(AssertUnwindSafe(|| map.commit_distance(c3, c1))).is_err());

    map.tree.nodes.remove(c2_key);
    assert!(catch_unwind(AssertUnwindSafe(|| map.fork_point(c3, c1))).is_err());
    assert!(catch_unwind(AssertUnwindSafe(|| map.commit_distance(c3, c1))).is_err());
}

#[test]
fn failed_publish_with_failing_ref_restore_preserves_live_staged_data_and_heals() {
    let mut map = VerMap::<u32, Vec<u8>>::new();
    let main = map.main_branch();
    map.insert(main, &0, &vec![7; 32]).unwrap();
    let c0 = map.commit(main).unwrap();

    // Part 1: ambiguous post-WAL sync failure after >16 MiB staged spill has
    // committed to the engine, while restore_visible_refs() also fails.
    let bad_commit_key = super::store::row(COMMIT, 999_999);
    let raw_handle = postcard::to_allocvec(&map.tree.nodes).unwrap();
    let tree_nodes: crate::MapxRaw = postcard::from_bytes(&raw_handle).unwrap();
    AFTER_PUBLICATION_HOOK.set(Some(Box::new(move || {
        let mut nodes = tree_nodes;
        nodes.insert(bad_commit_key, [0xff; 3]);
        Err(VsdbError::Io(std::io::Error::other(
            "injected post-commit WAL sync I/O failure",
        )))
    })));
    assert!(matches!(
        map.bulk_load(main, (1..=1_100).map(|k| (k, vec![5u8; 16_384]))),
        Err(VsdbError::Io(_))
    ));

    // Clear the transient fault; all 1,100 durably committed entries must
    // survive subsequent reads, writes, and checkpoints without deletion.
    map.tree.nodes.remove(bad_commit_key);
    assert_eq!(map.get(main, &1).unwrap(), Some(vec![5u8; 16_384]));
    assert_eq!(map.get(main, &1_100).unwrap(), Some(vec![5u8; 16_384]));
    map.insert(main, &2_000, &vec![9u8; 64]).unwrap();
    map.flush().unwrap();
    assert_eq!(map.get(main, &1).unwrap(), Some(vec![5u8; 16_384]));
    assert_eq!(map.get(main, &1_100).unwrap(), Some(vec![5u8; 16_384]));
    assert_eq!(map.get(main, &2_000).unwrap(), Some(vec![9u8; 64]));
    assert_eq!(map.at(c0).unwrap().get(&0), Some(vec![7; 32]));

    // Part 2: pre-commit publication failure releases dirty_root in memory
    // when runtime is unique; if restore_visible_refs() also fails, RefState
    // must poison and heal once the fault clears instead of reporting a bogus
    // untracked branch root.
    let tree_nodes: crate::MapxRaw = postcard::from_bytes(&raw_handle).unwrap();
    PUBLICATION_HOOK.set(Some(Box::new(move || {
        let mut nodes = tree_nodes;
        nodes.insert(bad_commit_key, [0xff; 3]);
        Err(VsdbError::Io(std::io::Error::other(
            "injected pre-commit failure",
        )))
    })));
    assert!(matches!(
        map.insert(main, &3_000, &vec![11u8; 64]),
        Err(VsdbError::Io(_))
    ));
    assert!(matches!(
        map.get(main, &2_000),
        Err(VsdbError::Corrupt { .. })
    ));

    map.tree.nodes.remove(bad_commit_key);
    assert_eq!(map.get(main, &2_000).unwrap(), Some(vec![9u8; 64]));
    assert_eq!(map.get(main, &3_000).unwrap(), None);
    map.insert(main, &3_000, &vec![11u8; 64]).unwrap();
    assert_eq!(map.get(main, &3_000).unwrap(), Some(vec![11u8; 64]));
    map.verify_and_gc().unwrap();
}

#[test]
fn fallible_branch_and_reader_operations_propagate_corrupt_rows() {
    let mut map = VerMap::<u32, u32>::new();
    let main = map.main_branch();
    map.insert(main, &1, &10).unwrap();
    let c1 = map.commit(main).unwrap();
    let feat = map.create_branch("feat", main).unwrap();

    // Malformed BY_NAME row returns Corrupt on create_branch instead of panicking.
    let by_name_key = super::store::by_name("broken");
    map.tree.nodes.insert(&by_name_key, [0xff; 3]);
    assert!(matches!(
        map.create_branch("broken", main),
        Err(VsdbError::Corrupt { .. })
    ));
    map.tree.nodes.remove(&by_name_key);

    // Invalid UTF-8 in NAME row returns Corrupt on delete_branch instead of panicking.
    let feat_name_key = super::store::row(super::store::NAME, feat.raw());
    let saved_name = map.tree.nodes.get(feat_name_key).unwrap();
    map.tree.nodes.insert(feat_name_key, [0xff, 0xfe]);
    assert!(matches!(
        map.delete_branch(feat),
        Err(VsdbError::Corrupt { .. })
    ));
    map.tree.nodes.insert(feat_name_key, saved_name);

    // VerMapReader::at propagates Corrupt on malformed commit row.
    let reader = map.reader();
    let c1_key = super::store::row(COMMIT, c1.raw());
    let saved_c1 = map.tree.nodes.get(c1_key).unwrap();
    map.tree.nodes.insert(c1_key, [0xff; 4]);
    assert!(matches!(reader.at(c1), Err(VsdbError::Corrupt { .. })));
    map.tree.nodes.insert(c1_key, saved_c1);
    assert_eq!(reader.at(c1).unwrap().get(&1), Some(10));
}

#[test]
fn insert_propagates_working_page_and_blob_read_errors() {
    use crate::basic::persistent_btree::{LeafVal, Node, object_key};

    let mut map = VerMap::<u32, Vec<u8>>::new();
    let branch = map.main_branch();
    let value = vec![7; 2048];
    map.insert(branch, &1, &value).unwrap();
    let head = map.get_branch(branch).unwrap();
    let leaf_key = object_key(head.dirty_root);
    let leaf = map.tree.nodes.get(leaf_key).unwrap();
    let Node::Leaf { values, .. } = map.tree.node(head.dirty_root) else {
        panic!("expected one leaf");
    };
    let LeafVal::Blob(blob) = values[0] else {
        panic!("expected a stored blob");
    };

    map.tree.nodes.remove(leaf_key);
    assert!(matches!(
        map.insert(branch, &2, &value),
        Err(VsdbError::Corrupt { .. })
    ));
    assert_eq!(map.get_branch(branch).unwrap(), head);

    // A failed build leaves the reference state for a recount. Heal it from
    // intact pages before each fault so the insertion path reads the page.
    map.tree.nodes.insert(leaf_key, &leaf);
    map.tree.ensure_healthy_refs().unwrap();
    map.tree.nodes.insert(leaf_key, [0x18, 0]);
    assert!(matches!(
        map.insert(branch, &2, &value),
        Err(VsdbError::Corrupt { .. })
    ));
    assert_eq!(map.get_branch(branch).unwrap(), head);

    map.tree.nodes.insert(leaf_key, &leaf);
    map.tree.ensure_healthy_refs().unwrap();
    let blob_key = object_key(blob);
    let saved = map.tree.nodes.get(blob_key).unwrap();
    map.tree.nodes.remove(blob_key);
    assert!(matches!(
        map.insert(branch, &1, &value),
        Err(VsdbError::Corrupt { .. })
    ));
    assert_eq!(map.get_branch(branch).unwrap(), head);

    map.tree.nodes.insert(blob_key, saved);
    map.insert(branch, &2, &value).unwrap();
    assert_eq!(map.get(branch, &2).unwrap(), Some(value));
}

#[test]
fn history_and_diff_operations_return_errors_for_unreadable_tree_pages() {
    use crate::basic::persistent_btree::object_key;

    // A missing source root fails the merge before anything is published.
    let mut map = VerMap::<u32, u32>::new();
    let main = map.main_branch();
    map.insert(main, &1, &10).unwrap();
    map.commit(main).unwrap();
    let feat = map.create_branch("feat", main).unwrap();
    map.insert(feat, &2, &20).unwrap();
    let tip = map.commit(feat).unwrap();
    map.insert(main, &3, &30).unwrap();
    map.commit(main).unwrap();
    let head = map.get_branch(main).unwrap();
    let page = object_key(map.get_commit(tip).unwrap().root);
    let saved = map.tree.nodes.get(page).unwrap();
    map.tree.nodes.remove(page);
    assert!(matches!(
        map.merge(feat, main),
        Err(VsdbError::Corrupt { .. })
    ));
    assert_eq!(map.get_branch(main).unwrap(), head);
    map.tree.nodes.insert(page, &saved);
    let merged = map.merge(feat, main).unwrap();
    assert_eq!(map.at(merged).unwrap().get(&2), Some(20));

    // A clean branch whose working root is not its head root compares pages.
    let mut map = VerMap::<u32, u32>::new();
    let main = map.main_branch();
    map.insert(main, &1, &10).unwrap();
    let base = map.commit(main).unwrap();
    map.insert(main, &2, &20).unwrap();
    let tip = map.commit(main).unwrap();
    map.insert(main, &2, &21).unwrap();
    map.insert(main, &2, &20).unwrap();
    map.tree
        .nodes
        .remove(object_key(map.get_commit(tip).unwrap().root));
    assert!(matches!(
        map.has_uncommitted(main),
        Err(VsdbError::Corrupt { .. })
    ));
    assert!(matches!(
        map.rollback_to(main, base),
        Err(VsdbError::Corrupt { .. })
    ));
    assert!(matches!(
        map.raw_diff_commits(base, tip),
        Err(VsdbError::Corrupt { .. })
    ));
    assert!(matches!(
        map.raw_diff_uncommitted(main),
        Err(VsdbError::Corrupt { .. })
    ));
    assert!(matches!(
        map.diff_commits(base, tip),
        Err(VsdbError::Corrupt { .. })
    ));
    assert_eq!(map.get_branch(main).unwrap().head, tip);
}

#[test]
fn merge_stops_at_an_unreadable_source_page_without_publishing() {
    use crate::basic::persistent_btree::{Node, object_key};

    let mut map = VerMap::<u32, u32>::new();
    let main = map.main_branch();
    map.bulk_load(main, (0..2000u32).map(|k| (k, k))).unwrap();
    map.commit(main).unwrap();
    let feat = map.create_branch("feat", main).unwrap();
    for k in [0u32, 1000, 1999] {
        map.insert(feat, &k, &(k + 1)).unwrap();
    }
    let tip = map.commit(feat).unwrap();
    map.insert(main, &5000, &5000).unwrap();
    map.commit(main).unwrap();
    let head = map.get_branch(main).unwrap();

    // The source diff yields the change to key 0 before it reaches the
    // missing leaf that holds key 1000.
    let key = 1000u32.to_be_bytes();
    let mut id = map.get_commit(tip).unwrap().root;
    while let Node::Internal { keys, children } = map.tree.node(id) {
        id = children[keys.partition_point(|k| k.as_slice() <= key.as_slice())];
    }
    let page = object_key(id);
    let saved = map.tree.nodes.get(page).unwrap();
    map.tree.nodes.remove(page);
    assert!(matches!(
        map.merge(feat, main),
        Err(VsdbError::Corrupt { .. })
    ));
    assert_eq!(map.get_branch(main).unwrap(), head);

    map.tree.nodes.insert(page, &saved);
    let merged = map.merge(feat, main).unwrap();
    let view = map.at(merged).unwrap();
    for k in [0u32, 1000, 1999] {
        assert_eq!(view.get(&k), Some(k + 1));
    }
    assert_eq!(view.get(&5000), Some(5000));
    map.verify_and_gc().unwrap();
}

#[test]
fn merkle_root_returns_an_error_for_an_unreadable_changed_page() {
    use crate::{
        basic::persistent_btree::{Node, object_key},
        trie::{MptCalc, VerMapWithProof},
    };

    let mut vp = VerMapWithProof::<u32, u32, MptCalc>::new();
    let main = vp.map().main_branch();
    vp.map_mut()
        .bulk_load(main, (0..2000u32).map(|k| (k, k)))
        .unwrap();
    vp.map_mut().commit(main).unwrap();
    vp.map_mut().insert(main, &1999, &1).unwrap();
    let before = vp.merkle_root(main).unwrap();

    // The incremental update diffs the previous working root against a new
    // one whose changed rightmost leaf is missing.
    vp.map_mut().insert(main, &1998, &2).unwrap();
    let mut id = vp.map().get_branch(main).unwrap().dirty_root;
    while let Node::Internal { children, .. } = vp.map().tree.node(id) {
        id = *children.last().unwrap();
    }
    let page = object_key(id);
    let saved = vp.map().tree.nodes.get(page).unwrap();
    vp.map_mut().tree.nodes.remove(page);
    assert!(matches!(
        vp.merkle_root(main),
        Err(VsdbError::Corrupt { .. })
    ));
    vp.map_mut().tree.nodes.insert(page, &saved);
    assert_ne!(vp.merkle_root(main).unwrap(), before);

    // Corrupting or removing a page on the leftmost spine must also return a
    // typed error instead of panicking inside `estimate_entries`.
    vp.map_mut().insert(main, &0, &9).unwrap();
    let mut left_id = vp.map().get_branch(main).unwrap().dirty_root;
    while let Node::Internal { children, .. } = vp.map().tree.node(left_id) {
        left_id = *children.first().unwrap();
    }
    let left_page = object_key(left_id);
    let saved_left = vp.map().tree.nodes.get(left_page).unwrap();
    vp.map_mut().tree.nodes.remove(left_page);
    assert!(matches!(
        vp.merkle_root(main),
        Err(VsdbError::Corrupt { .. })
    ));

    // A damaged empty leaf `[0x18, 0]` on a cold or full rebuild must return
    // `Corrupt` rather than silently omitting keys and forging an absence proof.
    // Open the cold `VerMapWithProof` while the leaf is intact, then corrupt
    // `left_page` to `[0x18, 0]` so both deep verification and cold Merkle
    // rebuilds catch the damaged non-root leaf.
    vp.map_mut().tree.nodes.insert(left_page, &saved_left);
    let bad_commit = vp.map_mut().commit(main).unwrap();
    let saved_id = vp.map().save_meta().unwrap();
    let mut cold = VerMapWithProof::<u32, u32, MptCalc>::from_map(
        VerMap::from_meta(saved_id).unwrap(),
    );
    vp.map_mut().tree.nodes.insert(left_page, [0x18, 0]);
    assert!(matches!(
        VerMap::<u32, u32>::from_meta_verified(saved_id),
        Err(VsdbError::Corrupt { .. })
    ));
    assert!(matches!(
        cold.prove_at_commit(bad_commit, &0),
        Err(VsdbError::Corrupt { .. })
    ));
    assert!(matches!(
        cold.merkle_root(main),
        Err(VsdbError::Corrupt { .. })
    ));
    vp.map_mut().tree.nodes.insert(left_page, &saved_left);
}

#[test]
fn branch_point_lookups_reject_corrupt_pages_blobs_and_cycles_without_caching() {
    use crate::basic::persistent_btree::{BLOB, CLASS_MASK, Node, object_key};

    let mut map = VerMap::<u32, Vec<u8>>::new();
    let main = map.main_branch();
    for k in 0..400u32 {
        let v = if k == 7 {
            vec![0xab; 2048]
        } else {
            vec![k as u8; 16]
        };
        map.insert(main, &k, &v).unwrap();
    }
    let root = map.get_branch(main).unwrap().dirty_root;
    assert_eq!(root & CLASS_MASK, 0);

    // Locate the leaf and external blob backing key 7.
    let target_key = 7u32.to_be_bytes();
    let mut leaf_id = root;
    while let Node::Internal { keys, children } = map.tree.node(leaf_id) {
        let idx = keys.partition_point(|sep| sep.as_slice() <= target_key.as_slice());
        leaf_id = children[idx];
    }
    let blob_id =
        Node::decode_children(&map.tree.nodes.get(object_key(leaf_id)).unwrap())
            .into_iter()
            .find(|&id| id & CLASS_MASK == BLOB)
            .expect("2 KiB value must allocate an external blob");

    // 1. Missing external blob returns Corrupt on both `get` and `contains_key`.
    let blob_key = object_key(blob_id);
    let saved_blob = map.tree.nodes.get(blob_key).unwrap();
    map.tree.nodes.remove(blob_key);
    assert!(matches!(map.get(main, &7), Err(VsdbError::Corrupt { .. })));
    assert!(matches!(
        map.contains_key(main, &7),
        Err(VsdbError::Corrupt { .. })
    ));
    map.tree.nodes.insert(blob_key, &saved_blob);
    assert_eq!(map.get(main, &7).unwrap().unwrap().len(), 2048);
    assert!(map.contains_key(main, &7).unwrap());

    // 2. Truncated/out-of-bounds slot offset or missing leaf returns Corrupt.
    let leaf_key = object_key(leaf_id);
    let saved_leaf = map.tree.nodes.get(leaf_key).unwrap();
    let mut bad_offset = vec![0x18, 1];
    bad_offset.extend_from_slice(&9999u32.to_le_bytes());
    bad_offset.extend_from_slice(&9999u64.to_le_bytes());
    map.tree.nodes.insert(leaf_key, &bad_offset);
    assert!(matches!(map.get(main, &7), Err(VsdbError::Corrupt { .. })));
    assert!(matches!(
        map.contains_key(main, &7),
        Err(VsdbError::Corrupt { .. })
    ));
    map.tree.nodes.remove(leaf_key);
    assert!(matches!(map.get(main, &7), Err(VsdbError::Corrupt { .. })));
    assert!(matches!(
        map.contains_key(main, &7),
        Err(VsdbError::Corrupt { .. })
    ));
    map.tree.nodes.insert(leaf_key, &saved_leaf);

    // 3. On a cold cache (`clone()`), a cyclic internal root `[0x19, 0x00, <root_le>]`
    //    fails immediately with Corrupt and never enters `InternalPageCache`, so
    //    restoring the underlying row recovers lookups immediately.
    let cold = map.clone();
    let cold_root = cold.get_branch(main).unwrap().dirty_root;
    let root_key = object_key(cold_root);
    let saved_root = cold.tree.nodes.get(root_key).unwrap();
    let mut cyclic = vec![0x19, 0];
    cyclic.extend_from_slice(&cold_root.to_le_bytes());
    let mut cold = cold;
    cold.tree.nodes.insert(root_key, &cyclic);
    assert!(matches!(cold.get(main, &7), Err(VsdbError::Corrupt { .. })));
    assert!(matches!(
        cold.contains_key(main, &7),
        Err(VsdbError::Corrupt { .. })
    ));
    cold.tree.nodes.insert(root_key, &saved_root);
    assert!(cold.contains_key(main, &7).unwrap());
    assert_eq!(cold.get(main, &7).unwrap().unwrap().len(), 2048);
}

#[test]
fn fallible_lookups_validate_internal_pages_admitted_by_infallible_reads() {
    use crate::basic::persistent_btree::{Node, object_key};
    use std::panic::{AssertUnwindSafe, catch_unwind};

    let mut map = VerMap::<u32, u32>::new();
    let main = map.main_branch();
    for k in 0..400u32 {
        map.insert(main, &k, &k).unwrap();
    }
    let root = map.get_branch(main).unwrap().dirty_root;
    let Node::Internal { keys, mut children } = map.tree.node(root) else {
        panic!("expected an internal root");
    };
    // Corrupt a child the lookup for key 7 never routes through: a child
    // serial must be smaller than its parent, but this one names the root.
    *children.last_mut().expect("internal root has children") = root;
    let corrupt = Node::Internal { keys, children }.encode();
    let key = object_key(root);

    let mut cold = map.clone();
    cold.tree.nodes.insert(key, corrupt.clone());
    assert!(matches!(cold.get(main, &7), Err(VsdbError::Corrupt { .. })));

    let mut primed = map.clone();
    primed.tree.nodes.insert(key, corrupt);
    // An infallible snapshot read must not admit an unvalidated page into
    // the shared cache used by fallible branch lookups.
    let _ = catch_unwind(AssertUnwindSafe(|| {
        let snapshot = primed.snapshot(main).unwrap();
        let _ = snapshot.get(&7);
    }));
    assert!(
        matches!(primed.get(main, &7), Err(VsdbError::Corrupt { .. })),
        "fallible lookup accepted a page admitted by an infallible read"
    );
}

#[test]
fn active_history_publication_bypasses_stale_cached_branch_heads() {
    let mut writer = VerMap::<u32, u32>::new();
    let main = writer.main_branch();
    writer.insert(main, &1, &10).unwrap();
    writer.commit(main).unwrap();

    let feat = writer.create_branch("feat", main).unwrap();
    writer.insert(feat, &2, &20).unwrap();
    writer.commit(feat).unwrap();

    writer.insert(main, &3, &30).unwrap();
    let before_merge = writer.commit(main).unwrap();

    let id = writer.save_meta().unwrap();
    let alias = VerMap::<u32, u32>::from_meta(id).unwrap();
    let reader = writer.reader();

    // Warm `RefState.heads` for `main` prior to the synchronous merge publication.
    assert_eq!(alias.get(main, &2).unwrap(), None);
    assert_eq!(reader.snapshot(main).unwrap().get(&2), None);

    let hook_alias = VerMap::<u32, u32>::from_meta(id).unwrap();
    let hook_reader = reader.clone();
    AFTER_PUBLICATION_HOOK.set(Some(Box::new(move || {
        let tip = hook_alias.head_commit(main).unwrap().unwrap();
        assert_ne!(tip.id(), before_merge);
        assert_eq!(hook_alias.at(tip.id()).unwrap().get(&2), Some(20));
        assert_eq!(hook_alias.get(main, &2).unwrap(), Some(20));
        assert!(hook_alias.contains_key(main, &2).unwrap());
        assert_eq!(hook_alias.snapshot(main).unwrap().get(&2), Some(20));
        assert_eq!(hook_reader.snapshot(main).unwrap().get(&2), Some(20));
        Ok(())
    })));

    let merged = writer.merge(feat, main).unwrap();
    assert_eq!(alias.head_commit(main).unwrap().unwrap().id(), merged);
    assert_eq!(alias.get(main, &2).unwrap(), Some(20));
    assert_eq!(reader.snapshot(main).unwrap().get(&2), Some(20));
}

#[test]
fn recover_rejects_corrupt_live_roots_even_with_valid_refs_checkpoint() {
    use crate::basic::persistent_btree::{
        BLOB, BLOB_LEAF, CLASS_MASK, LEAF, Node, object_key,
    };

    // Case A: leaf root (inline) + BLOB_LEAF commit root under a valid REFS checkpoint.
    let mut map = VerMap::<u32, Vec<u8>>::new();
    let main = map.main_branch();
    map.insert(main, &1, &vec![1u8; 8]).unwrap();
    map.insert(main, &2, &vec![2u8; 8]).unwrap();
    let inline_commit = map.commit(main).unwrap();
    let inline_root = map.get_commit(inline_commit).unwrap().root;
    assert_eq!(inline_root & CLASS_MASK, LEAF);

    map.insert(main, &3, &vec![3u8; 2048]).unwrap();
    let blob_commit = map.commit(main).unwrap();
    let blob_root = map.get_commit(blob_commit).unwrap().root;
    assert_eq!(blob_root & CLASS_MASK, BLOB_LEAF);

    map.flush().unwrap();
    let id = map.save_meta().unwrap();
    let inline_key = object_key(inline_root);
    let saved_inline = map.tree.nodes.get(inline_key).unwrap();
    let blob_key = object_key(blob_root);
    let saved_blob = map.tree.nodes.get(blob_key).unwrap();

    // A1: 0-slot leaf root `[0x18, 0]`
    map.tree.nodes.insert(inline_key, [0x18, 0]);
    assert!(
        matches!(
            VerMap::<u32, Vec<u8>>::from_meta(id),
            Err(VsdbError::Corrupt { .. })
        ),
        "REFS fast path accepted 0-slot leaf root"
    );

    // A2: out-of-bounds slot offset on leaf root
    let mut bad_offset = vec![0x18, 1];
    bad_offset.extend_from_slice(&9999u32.to_le_bytes());
    bad_offset.extend_from_slice(&9999u64.to_le_bytes());
    map.tree.nodes.insert(inline_key, &bad_offset);
    assert!(
        matches!(
            VerMap::<u32, Vec<u8>>::from_meta(id),
            Err(VsdbError::Corrupt { .. })
        ),
        "REFS fast path accepted out-of-bounds leaf slot offset"
    );

    // A3: unsorted keys on leaf root
    let mut unsorted = saved_inline.clone();
    // Swap the two 4-byte BE keys (1 and 2) in-place while keeping lengths equal.
    let p1 = unsorted
        .windows(4)
        .position(|w| w == 1u32.to_be_bytes())
        .unwrap();
    let p2 = unsorted
        .windows(4)
        .position(|w| w == 2u32.to_be_bytes())
        .unwrap();
    unsorted[p1..p1 + 4].copy_from_slice(&2u32.to_be_bytes());
    unsorted[p2..p2 + 4].copy_from_slice(&1u32.to_be_bytes());
    map.tree.nodes.insert(inline_key, &unsorted);
    assert!(
        matches!(
            VerMap::<u32, Vec<u8>>::from_meta(id),
            Err(VsdbError::Corrupt { .. })
        ),
        "REFS fast path accepted unsorted keys on leaf root"
    );

    // A4: wrong class (BLOB_LEAF bytes stored under LEAF root ID)
    map.tree.nodes.insert(inline_key, &saved_blob);
    assert!(
        matches!(
            VerMap::<u32, Vec<u8>>::from_meta(id),
            Err(VsdbError::Corrupt { .. })
        ),
        "REFS fast path accepted BLOB_LEAF payload under LEAF root ID"
    );
    map.tree.nodes.insert(inline_key, &saved_inline);

    // A5: wrong class (inline LEAF bytes stored under BLOB_LEAF root ID)
    map.tree.nodes.insert(blob_key, &saved_inline);
    assert!(
        matches!(
            VerMap::<u32, Vec<u8>>::from_meta(id),
            Err(VsdbError::Corrupt { .. })
        ),
        "REFS fast path accepted inline LEAF payload under BLOB_LEAF root ID"
    );
    map.tree.nodes.insert(blob_key, &saved_blob);
    drop(map);
    assert!(VerMap::<u32, Vec<u8>>::from_meta(id).is_ok());

    // Case B: internal root under a valid REFS checkpoint.
    let mut big = VerMap::<u32, u32>::new();
    let big_main = big.main_branch();
    big.bulk_load(big_main, (0..400u32).map(|k| (k, k)))
        .unwrap();
    let big_commit = big.commit(big_main).unwrap();
    let big_root = big.get_commit(big_commit).unwrap().root;
    assert_eq!(big_root & CLASS_MASK, 0);
    big.flush().unwrap();
    let big_id = big.save_meta().unwrap();
    let big_key = object_key(big_root);
    let saved_big = big.tree.nodes.get(big_key).unwrap();
    let Node::Internal { keys, children } = big.tree.node(big_root) else {
        panic!("expected internal root");
    };

    // B1: 0-slot internal root `[0x19, 0, valid_lower_child]`
    let mut zero_internal = vec![0x19, 0];
    zero_internal.extend_from_slice(&children[0].to_le_bytes());
    big.tree.nodes.insert(big_key, &zero_internal);
    assert!(
        matches!(
            VerMap::<u32, u32>::from_meta(big_id),
            Err(VsdbError::Corrupt { .. })
        ),
        "REFS fast path accepted 0-slot internal root"
    );

    // B2: bad child serial (cyclic child == big_root)
    let mut bad_children = children.clone();
    bad_children[1] = big_root;
    let cyclic = Node::Internal {
        keys: keys.clone(),
        children: bad_children,
    }
    .encode();
    big.tree.nodes.insert(big_key, &cyclic);
    assert!(
        matches!(
            VerMap::<u32, u32>::from_meta(big_id),
            Err(VsdbError::Corrupt { .. })
        ),
        "REFS fast path accepted cyclic child serial on internal root"
    );

    // B3: BLOB child inside internal root
    let mut blob_children = children;
    blob_children[0] = BLOB | 1;
    let with_blob_child = Node::Internal {
        keys,
        children: blob_children,
    }
    .encode();
    big.tree.nodes.insert(big_key, &with_blob_child);
    assert!(
        matches!(
            VerMap::<u32, u32>::from_meta(big_id),
            Err(VsdbError::Corrupt { .. })
        ),
        "REFS fast path accepted BLOB child on internal root"
    );

    big.tree.nodes.insert(big_key, &saved_big);
    drop(big);
    assert!(VerMap::<u32, u32>::from_meta(big_id).is_ok());
}

#[test]
fn tampered_refs_checkpoint_child_counts_fall_back_to_full_recount() {
    use crate::basic::persistent_btree::{
        BLOB, BLOB_LEAF, CLASS_MASK, MAX_KEYS, Node, object_key,
    };
    use sha3::{Digest, Keccak256};

    fn sign_refs(
        generation: u64,
        map_id: u64,
        entries: &[(u64, u32, &[u64])],
    ) -> Vec<u8> {
        let mut raw = Vec::new();
        raw.extend_from_slice(&generation.to_le_bytes());
        raw.extend_from_slice(&map_id.to_le_bytes());
        for &(id, rc, children) in entries {
            raw.extend_from_slice(&id.to_le_bytes());
            raw.extend_from_slice(&rc.to_le_bytes());
            if matches!(id & CLASS_MASK, 0 | BLOB_LEAF) {
                raw.push(u8::try_from(children.len()).unwrap());
                for &c in children {
                    raw.extend_from_slice(&c.to_le_bytes());
                }
            }
        }
        let sum = Keccak256::digest(&raw);
        raw.extend_from_slice(&sum);
        raw
    }

    // Case 1: internal page claiming n = 1 child (< 2) in REFS must be rejected
    // and fall back to full recount (sweeping an unanchored orphan blob).
    {
        let mut map = VerMap::<u32, u32>::new();
        let main = map.main_branch();
        map.bulk_load(main, (0..100u32).map(|k| (k, k))).unwrap();
        let c1 = map.commit(main).unwrap();
        let root = map.get_commit(c1).unwrap().root;
        assert_eq!(root & CLASS_MASK, 0);
        let Node::Internal { children, .. } = map.tree.node(root) else {
            panic!("expected internal root");
        };
        let child0 = children[0];
        map.flush().unwrap();
        let id = map.save_meta().unwrap();

        let hdr = super::store::Header::get(&map.tree.nodes).unwrap();
        let orphan_serial = hdr.next_id;
        let orphan_key = object_key(BLOB | orphan_serial);
        let mut bumped = hdr;
        bumped.next_id = orphan_serial + 1;

        // `root` is owned twice (HEAD.dirty_root + c1.root), claims only 1 child.
        let tampered = sign_refs(
            bumped.generation,
            map.instance_id().map_id,
            &[(root, 2, &[child0]), (child0, 1, &[])],
        );
        let mut batch = map.tree.nodes.batch();
        batch.insert(super::store::HEADER, bumped.bytes());
        batch.insert(orphan_key, [0xdeu8; 8]);
        batch.insert(super::store::REFS, tampered);
        batch.commit_sync().unwrap();
        drop(map);

        let reopened = VerMap::<u32, u32>::from_meta(id).unwrap();
        assert!(
            !reopened.tree.nodes.contains_key(orphan_key),
            "load_refs accepted internal page with 1 child instead of falling back to recount"
        );
        assert_eq!(reopened.get(main, &99).unwrap(), Some(99));
    }

    // Case 2: BLOB_LEAF claiming n = MAX_KEYS + 1 blob children in REFS must be
    // rejected and fall back to full recount (sweeping an unanchored orphan blob).
    {
        let mut map = VerMap::<u32, Vec<u8>>::new();
        let main = map.main_branch();
        map.insert(main, &1, &vec![0xabu8; 2048]).unwrap();
        let c1 = map.commit(main).unwrap();
        let root = map.get_commit(c1).unwrap().root;
        assert_eq!(root & CLASS_MASK, BLOB_LEAF);
        let blob_id =
            Node::decode_children(&map.tree.nodes.get(object_key(root)).unwrap())[0];
        map.flush().unwrap();
        let id = map.save_meta().unwrap();

        let hdr = super::store::Header::get(&map.tree.nodes).unwrap();
        let orphan_serial = hdr.next_id;
        let orphan_key = object_key(BLOB | orphan_serial);
        let mut bumped = hdr;
        bumped.next_id = orphan_serial + 1;

        let over_children = vec![blob_id; MAX_KEYS + 1];
        let tampered = sign_refs(
            bumped.generation,
            map.instance_id().map_id,
            &[
                (root, 2, &over_children),
                (blob_id, (MAX_KEYS + 1) as u32, &[]),
            ],
        );
        let mut batch = map.tree.nodes.batch();
        batch.insert(super::store::HEADER, bumped.bytes());
        batch.insert(orphan_key, [0xefu8; 8]);
        batch.insert(super::store::REFS, tampered);
        batch.commit_sync().unwrap();
        drop(map);

        let reopened = VerMap::<u32, Vec<u8>>::from_meta(id).unwrap();
        assert!(
            !reopened.tree.nodes.contains_key(orphan_key),
            "load_refs accepted BLOB_LEAF with MAX_KEYS + 1 children instead of falling back to recount"
        );
        assert_eq!(reopened.get(main, &1).unwrap(), Some(vec![0xabu8; 2048]));
    }
}

#[test]
fn stale_deferred_retired_key_does_not_delete_active_zombie_anchor() {
    use crate::basic::persistent_btree::object_key;
    use std::{io, sync::mpsc};

    // Trigger A (concurrent reader during publication, no I/O error):
    // snap1 unpins R1 during delete_branch publication (queueing RETIRED(R1)
    // in refs.deferred) and snap2 re-pins R1 before commit_sync finishes.
    // close() must keep RETIRED(R1) on disk so reopen sweeps R1 and its blob.
    {
        let mut map = VerMap::<u32, Vec<u8>>::new();
        let main = map.main_branch();
        let feat = map.create_branch("feat", main).unwrap();
        let blob1 = vec![0xaa; 2048];
        let blob2 = vec![0xbb; 2048];
        map.insert(feat, &1, &blob1).unwrap();
        let c1 = map.commit(feat).unwrap();
        let r1 = map.get_commit(c1).unwrap().root;
        let id = map.save_meta().unwrap();

        let reader = map.reader();
        let snap1 = reader.snapshot(feat).unwrap();
        map.insert(feat, &2, &blob2).unwrap();

        let hook_reader = reader.clone();
        let (tx, rx) = mpsc::channel();
        PUBLICATION_HOOK.set(Some(Box::new(move || {
            drop(snap1);
            tx.send(hook_reader.at(c1)?).unwrap();
            Ok(())
        })));
        map.delete_branch(feat).unwrap();
        let snap2 = rx.try_recv().unwrap();

        map.close().unwrap();
        assert_eq!(snap2.get(&1), Some(blob1));
        drop(snap2);
        drop(reader);

        let reopened = VerMap::<u32, Vec<u8>>::from_meta(id).unwrap();
        assert!(!reopened.tree.nodes.contains_key(object_key(r1)));
        assert_eq!(reopened.records(0x12).count(), 0);
    }

    // Trigger B (single-threaded ambiguous I/O error during delete_branch):
    // RETIRED(R1) was queued before snap2 pinned R1; publish restores it to
    // refs.deferred on error, and restore_visible_refs installs R1 in zombies.
    {
        let mut map = VerMap::<u32, Vec<u8>>::new();
        let main = map.main_branch();
        let feat = map.create_branch("feat", main).unwrap();
        let blob1 = vec![0xcc; 2048];
        let blob2 = vec![0xdd; 2048];
        map.insert(feat, &1, &blob1).unwrap();
        let c1 = map.commit(feat).unwrap();
        let r1 = map.get_commit(c1).unwrap().root;
        let id = map.save_meta().unwrap();

        let reader = map.reader();
        map.insert(feat, &2, &blob2).unwrap(); // queues RETIRED(R1)
        let snap = reader.at(c1).unwrap();

        AFTER_PUBLICATION_HOOK.set(Some(Box::new(|| {
            Err(VsdbError::Io(io::Error::other(
                "ambiguous sync error after retiring R1",
            )))
        })));
        assert!(matches!(map.delete_branch(feat), Err(VsdbError::Io(_))));

        map.close().unwrap();
        assert_eq!(snap.get(&1), Some(blob1));
        drop(snap);
        drop(reader);

        let reopened = VerMap::<u32, Vec<u8>>::from_meta(id).unwrap();
        assert!(!reopened.tree.nodes.contains_key(object_key(r1)));
        assert_eq!(reopened.records(0x12).count(), 0);
    }
}

#[test]
fn stale_deferred_retired_marker_is_not_deleted_while_re_pinned_after_recovery() {
    use crate::basic::persistent_btree::object_key;

    let mut map = VerMap::<u32, u32>::new();
    let main = map.main_branch();
    map.insert(main, &1, &10).unwrap();
    map.commit(main).unwrap();

    let side = map.create_branch("side", main).unwrap();
    map.insert(side, &2, &20).unwrap();
    let c_side = map.commit(side).unwrap();
    let root_r = map.get_commit(c_side).unwrap().root;
    let retired_r = row(super::store::RETIRED, root_r);
    let page_r = object_key(root_r);

    // Keep runtime shared so working-root retirement writes a RETIRED anchor.
    let reader = map.reader();
    let snap1 = map.snapshot(side).unwrap();
    map.insert(side, &3, &30).unwrap();
    // Dropping snap1 unpins root_r and queues row(RETIRED, root_r) in deferred,
    // while c_side still keeps root_r live.
    drop(snap1);

    // Re-pin root_r through c_side, then orphan c_side and run verify_and_gc.
    let snap2 = map.at(c_side).unwrap();
    let id = map.save_meta().unwrap();
    let raw_reader = map.tree.nodes.reader();
    map.tree.nodes.remove(row(HEAD, side.raw()));
    map.tree.nodes.try_sync_wal().unwrap();
    map.verify_and_gc().unwrap();

    // Closing while snap2 is alive flushes REFS and drains deferred; it must
    // keep row(RETIRED, root_r) durable because root_r is still a live zombie.
    map.close().unwrap();
    assert!(
        raw_reader.get(retired_r).is_some(),
        "close() deleted RETIRED anchor while snap2 still pinned root_r"
    );
    assert_eq!(snap2.get(&2), Some(20));

    drop(snap2);
    drop(reader);
    drop(raw_reader);

    let reopened = VerMap::<u32, u32>::from_meta(id).unwrap();
    assert!(
        !reopened.tree.nodes.contains_key(page_r),
        "root_r pages permanently leaked across close and reopen"
    );
    assert!(!reopened.tree.nodes.contains_key(retired_r));
    assert_eq!(reopened.get(main, &1).unwrap(), Some(10));
}

/// A RETIRED anchor whose removal was queued while its root was unpinned
/// must not be forgotten when a later lease pins that root: dropping the
/// lease has to requeue the removal so a checkpoint cannot strand the anchor.
#[test]
fn re_pinned_retired_anchor_is_reclaimed_after_snapshot_drop() {
    use std::{env, fs, path::PathBuf, process::Command};

    const PROBE: &str = "VSDB_RETIRED_REPIN_TEST";
    if let Some(mode) = env::var_os(PROBE) {
        let root = PathBuf::from(env::var_os("VSDB_BASE_DIR").unwrap());
        let token = root.join("token");
        match mode.to_str() {
            Some("write") => {
                crate::vsdb_configure(crate::VsdbOptions::new(&root)).unwrap();
                let mut map = VerMap::<u32, u32>::new();
                let main = map.main_branch();
                map.insert(main, &1, &10).unwrap();
                let c1 = map.commit(main).unwrap();
                let root_r = map.get_commit(c1).unwrap().root;
                let retired = row(super::store::RETIRED, root_r);

                // Keep the runtime shared so retiring `root_r` from the
                // working branch durably writes a `[0x05]` anchor and queues
                // its removal while the root is unpinned.
                let reader = map.reader();
                map.insert(main, &2, &20).unwrap();
                assert!(map.tree.nodes.contains_key(retired));

                // Lease the retired root through its commit. The publication
                // and checkpoint that follow must retain the anchor instead of
                // dropping its removal request without tracking the lease.
                let snap = map.at(c1).unwrap();
                assert_eq!(snap.get(&1), Some(10));
                map.insert(main, &3, &30).unwrap();
                map.flush().unwrap();

                // Dropping the lease requeues the anchor removal, so the
                // closing checkpoint drains it before becoming durable.
                drop(snap);
                let id = map.save_meta().unwrap();
                let raw_reader = map.tree.nodes.reader();
                map.close().unwrap();
                drop(reader);
                let view = raw_reader.read_view();
                let mut anchors = view
                    .try_range(
                        [super::store::RETIRED].as_slice()
                            ..[super::store::RETIRED + 1].as_slice(),
                    )
                    .unwrap();
                let mut remaining = 0;
                while anchors.try_step_next().unwrap().is_some() {
                    remaining += 1;
                }
                assert_eq!(
                    remaining, 0,
                    "close() stranded a RETIRED anchor after its lease dropped"
                );
                assert!(
                    raw_reader.get(super::store::REFS).is_some(),
                    "close() must write a REFS checkpoint"
                );
                fs::write(token, id.to_string()).unwrap();
            }
            Some("read") => {
                crate::vsdb_configure(crate::VsdbOptions::read_only(&root)).unwrap();
                let id: crate::InstanceId =
                    fs::read_to_string(token).unwrap().parse().unwrap();
                let reopened = VerMap::<u32, u32>::from_meta(id).unwrap();
                assert_eq!(
                    reopened.records(super::store::RETIRED).count(),
                    0,
                    "read-only reopen kept a stranded RETIRED anchor"
                );
                assert_eq!(reopened.get(reopened.main_branch(), &1).unwrap(), Some(10));
            }
            other => panic!("unexpected probe mode {other:?}"),
        }
        return;
    }

    let root =
        env::temp_dir().join(format!("vsdb-retired-repin-{}", rand::random::<u128>()));
    for mode in ["write", "read"] {
        let out = Command::new(env::current_exe().unwrap())
            .args([
                "--exact",
                "versioned::test::re_pinned_retired_anchor_is_reclaimed_after_snapshot_drop",
            ])
            .env(PROBE, mode)
            .env("VSDB_BASE_DIR", &root)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{mode} child failed:\n{}\n{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
    }
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn failed_recovery_preserves_stage_and_retired_anchors_until_sweep_commits() {
    use crate::basic::persistent_btree::object_key;

    for tag in [super::store::STAGE, super::store::RETIRED] {
        let mut map = VerMap::<u32, u32>::new();
        let main = map.main_branch();
        map.insert(main, &1, &10).unwrap();
        map.commit(main).unwrap();

        // Create a retired working root whose page bytes we will re-seed as an
        // unreachable orphan object guarded only by `tag`.
        map.insert(main, &9, &90).unwrap();
        let orphan_root = map.get_branch(main).unwrap().dirty_root;
        let orphan_key = object_key(orphan_root);
        let orphan_bytes = map.tree.nodes.get(orphan_key).unwrap();
        map.discard(main).unwrap();
        assert!(!map.tree.nodes.contains_key(orphan_key));

        // Pin a commit on a side branch, then delete the branch so its root
        // is reachable only through the live snapshot pin.
        let side = map.create_branch("side", main).unwrap();
        map.insert(side, &2, &20).unwrap();
        let side_commit = map.commit(side).unwrap();
        let pinned_root = map.get_commit(side_commit).unwrap().root;
        let snap = map.at(side_commit).unwrap();
        map.delete_branch(side).unwrap();
        let id = map.save_meta().unwrap();

        // Seed the orphan page + recovery anchor and remove the pinned root
        // page so `required_node_refs(&live_roots)` succeeds while
        // `finish_ref_counts` fails when walking `refs.pins`.
        let anchor_key = row(tag, orphan_root);
        let mut batch = map.tree.nodes.batch();
        batch.insert(orphan_key, &orphan_bytes);
        batch.insert(anchor_key, []);
        batch.remove(object_key(pinned_root));
        batch.commit_sync().unwrap();

        assert!(matches!(
            map.verify_and_gc(),
            Err(VsdbError::Corrupt { .. })
        ));
        assert!(
            map.tree.nodes.contains_key(anchor_key),
            "tag {tag}: recovery deleted anchor before dead-object sweep committed"
        );
        assert!(map.tree.nodes.contains_key(orphan_key));

        // Drop the broken snapshot, write a REFS checkpoint, and reopen.
        // Without the anchor, reopen takes the REFS fast path and leaks orphan_key.
        drop(snap);
        map.flush().unwrap();
        map.close().unwrap();

        let reopened = VerMap::<u32, u32>::from_meta(id).unwrap();
        assert!(
            !reopened.tree.nodes.contains_key(orphan_key),
            "tag {tag}: orphan page leaked across flush and reopen"
        );
        assert!(
            !reopened.tree.nodes.contains_key(anchor_key),
            "tag {tag}: recovery anchor remained after reopen sweep"
        );
        assert_eq!(reopened.get(main, &1).unwrap(), Some(10));
    }
}

#[test]
fn non_shared_interrupted_orphan_repair_keeps_retired_anchor_across_flush() {
    use crate::basic::persistent_btree::object_key;

    let (mut map, live, orphan) = map_with_unreachable_commit();
    let id = map.save_meta().unwrap();
    let main = map.main_branch();
    let orphan_root = map.get_commit(orphan).unwrap().root;
    let orphan_key = object_key(orphan_root);
    let retired_key = row(super::store::RETIRED, orphan_root);

    AFTER_PUBLICATION_HOOK.set(Some(Box::new(|| {
        Err(VsdbError::Io(std::io::Error::other(
            "interrupted after synchronous repair batch on unique runtime",
        )))
    })));
    assert!(matches!(map.verify_and_gc(), Err(VsdbError::Io(_))));
    assert!(map.get_commit(orphan).is_none());
    assert!(
        map.tree.nodes.contains_key(retired_key),
        "non-shared orphan repair omitted RETIRED anchor"
    );
    assert!(map.tree.nodes.contains_key(orphan_key));

    // Flush (writing REFS) and reopen: orphan_key must be reclaimed, not hidden
    // behind the checkpoint.
    map.flush().unwrap();
    map.close().unwrap();

    let reopened = VerMap::<u32, u32>::from_meta(id).unwrap();
    assert!(!reopened.tree.nodes.contains_key(orphan_key));
    assert!(!reopened.tree.nodes.contains_key(retired_key));
    assert_eq!(reopened.get(main, &1).unwrap(), Some(10));
    assert_eq!(reopened.at(live).unwrap().get(&1), Some(10));
}

#[test]
fn interrupted_repair_followed_by_close_still_reclaims_orphans_and_anchors() {
    use super::store::{RETIRED, STAGE};
    use crate::basic::persistent_btree::{BLOB, object_key};
    use std::io;

    // Case 1: unique-runtime orphan commit repair interrupted after the
    // synchronous catalog batch, followed by clean close() and reopen.
    {
        let (mut map, live, orphan) = map_with_unreachable_commit();
        let id = map.save_meta().unwrap();
        let orphan_root = map.get_commit(orphan).unwrap().root;
        let orphan_page = object_key(orphan_root);
        AFTER_PUBLICATION_HOOK.set(Some(Box::new(|| {
            Err(VsdbError::Io(io::Error::other(
                "interrupted after synchronous repair batch",
            )))
        })));
        assert!(matches!(map.verify_and_gc(), Err(VsdbError::Io(_))));
        assert!(map.get_commit(orphan).is_none());
        assert!(map.tree.nodes.contains_key(orphan_page));

        map.close().unwrap();

        let reopened = VerMap::<u32, u32>::from_meta(id).unwrap();
        assert!(!reopened.tree.nodes.contains_key(orphan_page));
        assert!(!reopened.tree.nodes.contains_key(row(RETIRED, orphan_root)));
        assert_eq!(reopened.at(live).unwrap().get(&1), Some(10));
    }

    // Case 2: unpinned [0x06] STAGE anchor with unreachable object interrupted
    // during repair, followed by clean close() and reopen.
    {
        let mut map = VerMap::<u32, Vec<u8>>::new();
        let main = map.main_branch();
        map.insert(main, &1, &vec![0xaa; 32]).unwrap();
        let live = map.commit(main).unwrap();
        let id = map.save_meta().unwrap();

        let orphan_blob = BLOB | map.tree.next_id();
        let mut hdr = Header::get(&map.tree.nodes).unwrap();
        hdr.next_id = map.tree.next_id() + 1;
        let mut batch = map.tree.nodes.batch();
        batch.insert(HEADER, hdr.bytes());
        batch.insert(object_key(orphan_blob), vec![0xee; 2048]);
        batch.insert(row(STAGE, orphan_blob), []);
        batch.commit_sync().unwrap();

        // Also plant an orphan commit so publish_repair_rows runs and can be
        // interrupted via AFTER_PUBLICATION_HOOK.
        let side = map.create_branch("side", main).unwrap();
        map.insert(side, &2, &vec![0xbb; 2048]).unwrap();
        let orphan = map.commit(side).unwrap();
        let orphan_root = map.get_commit(orphan).unwrap().root;
        map.tree.nodes.remove(row(HEAD, side.raw()));
        map.tree.nodes.try_sync_wal().unwrap();

        AFTER_PUBLICATION_HOOK.set(Some(Box::new(|| {
            Err(VsdbError::Io(io::Error::other(
                "interrupted before object sweep",
            )))
        })));
        assert!(matches!(map.verify_and_gc(), Err(VsdbError::Io(_))));

        map.close().unwrap();

        let reopened = VerMap::<u32, Vec<u8>>::from_meta(id).unwrap();
        assert!(!reopened.tree.nodes.contains_key(object_key(orphan_blob)));
        assert!(!reopened.tree.nodes.contains_key(object_key(orphan_root)));
        assert_eq!(reopened.records(STAGE).count(), 0);
        assert_eq!(reopened.records(RETIRED).count(), 0);
        assert_eq!(reopened.records(0x12).count(), 0);
        assert_eq!(reopened.at(live).unwrap().get(&1), Some(vec![0xaa; 32]));
    }
}

#[test]
fn finish_ref_counts_commits_all_dead_object_chunks_before_deleting_anchors() {
    use crate::basic::persistent_btree::{BLOB, object_key};

    let mut map = VerMap::<u32, u32>::new();
    let main = map.main_branch();
    map.insert(main, &1, &10).unwrap();
    map.commit(main).unwrap();
    let id = map.save_meta().unwrap();

    // Seed 8,200 unreachable blobs (> 1 chunk of 8,192) plus both STAGE and
    // unpinned RETIRED anchors and an ambiguous_staged range.
    let start = map.tree.next_id();
    let count = 8_200u64;
    let end = start + count;
    let stage_id = BLOB | start;
    let retired_id = BLOB | (start + 1);
    let stage_key = row(super::store::STAGE, stage_id);
    let retired_key = row(super::store::RETIRED, retired_id);
    let last_blob_key = object_key(BLOB | (end - 1));

    let mut hdr = super::store::Header::get(&map.tree.nodes).unwrap();
    hdr.next_id = end;
    {
        let mut batch = map.tree.nodes.batch();
        batch.insert(super::store::HEADER, hdr.bytes());
        batch.insert(stage_key, []);
        batch.insert(retired_key, []);
        for serial in start..end {
            batch.insert(object_key(BLOB | serial), [0x5au8; 8]);
        }
        batch.commit_sync().unwrap();
    }
    map.tree.defer_ambiguous_staged(vec![stage_id], start, end);

    // Interrupt right after the first 8,192-key dead-object chunk commits.
    // Both anchors must still exist on disk while chunk 2's objects remain,
    // and `ambiguous_staged` must remain intact.
    let reader = map.tree.nodes.reader();
    AFTER_SWEEP_CHUNK_HOOK.set(Some(Box::new(move || {
        let view = reader.read_view();
        assert!(
            view.contains_key(stage_key),
            "STAGE anchor was deleted before all dead object chunks committed"
        );
        assert!(
            view.contains_key(retired_key),
            "RETIRED anchor was deleted before all dead object chunks committed"
        );
        assert!(
            view.contains_key(last_blob_key),
            "expected remaining objects in second chunk"
        );
        Err(VsdbError::Io(std::io::Error::other(
            "interrupted between dead-object sweep chunks",
        )))
    })));
    assert!(matches!(map.verify_and_gc(), Err(VsdbError::Io(_))));
    assert!(map.tree.nodes.contains_key(stage_key));
    assert!(map.tree.nodes.contains_key(retired_key));
    assert!(map.tree.nodes.contains_key(last_blob_key));
    assert!(
        map.tree.has_ambiguous_staged(),
        "ambiguous_staged must not clear before dead-object chunks commit"
    );

    // Reopening sees the surviving anchors, finishes sweeping the remaining
    // objects, and only then removes both anchors.
    drop(map);
    let reopened = VerMap::<u32, u32>::from_meta(id).unwrap();
    assert!(!reopened.tree.has_ambiguous_staged());
    assert_eq!(reopened.records(0x12).count(), 0);
    assert_eq!(reopened.records(super::store::STAGE).count(), 0);
    assert_eq!(reopened.records(super::store::RETIRED).count(), 0);
    assert_eq!(reopened.get(main, &1).unwrap(), Some(10));
}

#[test]
fn interrupted_multi_chunk_sweep_keeps_retired_root_for_in_process_flush_recovery() {
    use crate::basic::persistent_btree::{CLASS_MASK, object_key};

    let mut map = VerMap::<u32, Vec<u8>>::new();
    let main = map.main_branch();
    map.insert(main, &1, &vec![1u8; 8]).unwrap();
    map.commit(main).unwrap();

    // Build an orphaned commit whose retired tree spans more than one 8,192-key
    // sweep chunk (internal root + BLOB_LEAF pages + 8,300 >1KiB value blobs).
    let side = map.create_branch("side", main).unwrap();
    let payload = vec![0x5au8; 1025];
    map.bulk_load(side, (0..8_300u32).map(|k| (k, payload.clone())))
        .unwrap();
    let c_side = map.commit(side).unwrap();
    let zroot = map.get_commit(c_side).unwrap().root;
    assert_eq!(zroot & CLASS_MASK, 0);
    let zroot_key = object_key(zroot);
    let retired_key = row(super::store::RETIRED, zroot);
    let id = map.save_meta().unwrap();

    // Orphan `c_side` with an empty `refs.deferred` queue so `verify_and_gc()`
    // publishes `row(RETIRED, zroot)` and sweeps `zroot`'s subtree in chunks.
    map.tree.nodes.remove(row(HEAD, side.raw()));
    map.tree.nodes.try_sync_wal().unwrap();

    AFTER_SWEEP_CHUNK_HOOK.set(Some(Box::new(|| {
        Err(VsdbError::Io(std::io::Error::other(
            "interrupted after first dead-object chunk",
        )))
    })));
    assert!(matches!(map.verify_and_gc(), Err(VsdbError::Io(_))));
    assert!(map.tree.nodes.contains_key(retired_key));
    assert!(
        map.tree.nodes.contains_key(zroot_key),
        "chunk 1 deleted retired root {zroot} before its descendants finished sweeping"
    );
    assert!(map.records(0x12).next().is_some());

    // Recovering in-process via close() -> flush() finishes the pending sweep,
    // deletes all remaining chunk-2 objects alongside the RETIRED anchor, and
    // leaves zero leaked blobs after reopen.
    map.close().unwrap();

    let reopened = VerMap::<u32, Vec<u8>>::from_meta(id).unwrap();
    assert_eq!(
        reopened.records(0x12).count(),
        0,
        "interrupted multi-chunk sweep leaked surviving blobs across in-process flush/close"
    );
    assert_eq!(reopened.records(super::store::RETIRED).count(), 0);
    assert_eq!(reopened.get(main, &1).unwrap(), Some(vec![1u8; 8]));
}

/// The `ambiguous_staged` request and `sweep_pending` state must survive a
/// failed dead-anchor sweep (even across an intervening working edit that
/// restores visible refs); otherwise `close()` writes a checkpoint over durable
/// `[0x06]` rows and forces later opens off the `[0x07]` REFS fast path.
#[test]
fn failed_anchor_sweep_preserves_ambiguous_staged_until_recovery() {
    let mut map = VerMap::<u32, Vec<u8>>::new();
    let main = map.main_branch();
    map.insert(main, &0, &vec![7]).unwrap();
    let c0 = map.commit(main).unwrap();
    let id = map.save_meta().unwrap();

    // Make the restore that follows the failed staged cleanup abort, so the
    // `ambiguous_staged` request and the durable `[0x06]` anchors survive the
    // abandoned bulk load.
    let bad_commit = super::store::row(COMMIT, 999_999);
    map.tree.nodes.insert(bad_commit, [0xff; 3]);
    fail_next_staged_cleanup();
    let input = (0..1_100)
        .map(|i| (i, vec![i as u8; 16_384]))
        .chain([(0, vec![99])]);
    assert!(matches!(
        map.bulk_load(main, input),
        Err(VsdbError::InvalidConfig { .. })
    ));
    map.tree.nodes.remove(bad_commit);
    assert!(map.records(super::store::STAGE).next().is_some());
    assert!(map.tree.has_ambiguous_staged());

    // Interrupt the dead-anchor commit that follows the dead-object chunks.
    BEFORE_ANCHOR_SWEEP_HOOK.set(Some(Box::new(|| {
        Err(VsdbError::Io(std::io::Error::other(
            "interrupted before the dead-anchor sweep",
        )))
    })));
    assert!(matches!(map.verify_and_gc(), Err(VsdbError::Io(_))));
    assert!(
        map.tree.has_ambiguous_staged(),
        "ambiguous_staged was cleared before the STAGE anchors were swept"
    );
    assert!(map.tree.has_pending_sweep());
    assert!(map.records(super::store::STAGE).next().is_some());

    // An intervening working edit triggers `restore_visible_refs()`, which must
    // preserve `sweep_pending` and `ambiguous_staged` until `close()` finishes
    // the full recovery sweep and writes a clean checkpoint.
    map.insert(main, &1, &vec![8]).unwrap();
    assert!(map.tree.has_ambiguous_staged());
    assert!(map.tree.has_pending_sweep());

    let raw_reader = map.tree.nodes.reader();
    map.close().unwrap();
    let view = raw_reader.read_view();
    let mut stages = view
        .try_range(
            [super::store::STAGE].as_slice()..[super::store::STAGE + 1].as_slice(),
        )
        .unwrap();
    let mut remaining = 0;
    while stages.try_step_next().unwrap().is_some() {
        remaining += 1;
    }
    assert_eq!(
        remaining, 0,
        "close() wrote a checkpoint while STAGE anchors remained on disk"
    );
    let checkpoint = raw_reader
        .get(super::store::REFS)
        .expect("close() must write a REFS checkpoint");
    let header = raw_reader.get(super::store::HEADER).unwrap();
    let generation = u64::from_le_bytes(header[33..41].try_into().unwrap());
    assert_eq!(
        u64::from_le_bytes(checkpoint[..8].try_into().unwrap()),
        generation,
        "checkpoint generation must match the header"
    );

    let reopened = VerMap::<u32, Vec<u8>>::from_meta(id).unwrap();
    assert_eq!(reopened.records(super::store::STAGE).count(), 0);
    assert_eq!(reopened.records(super::store::RETIRED).count(), 0);
    assert_eq!(reopened.get(main, &0).unwrap(), Some(vec![7]));
    assert_eq!(reopened.get(main, &1).unwrap(), Some(vec![8]));
    assert_eq!(reopened.at(c0).unwrap().get(&0), Some(vec![7]));
}

#[test]
fn flush_with_pending_sweep_bypasses_matching_refs_checkpoint() {
    use crate::basic::persistent_btree::{BLOB, object_key};

    let mut map = VerMap::<u32, Vec<u8>>::new();
    let main = map.main_branch();
    map.insert(main, &1, &vec![0xaa; 32]).unwrap();
    map.commit(main).unwrap();
    let id = map.save_meta().unwrap();
    map.flush().unwrap();

    // Plant an unanchored unreachable blob while `[0x07] REFS` still matches
    // `hdr.generation`, and mark a pending sweep (as left by an interrupted
    // `finish_ref_counts` with no remaining anchors).
    let orphan_blob = BLOB | map.tree.next_id();
    let mut hdr = Header::get(&map.tree.nodes).unwrap();
    hdr.next_id = map.tree.next_id() + 1;
    let mut batch = map.tree.nodes.batch();
    batch.insert(HEADER, hdr.bytes());
    batch.insert(object_key(orphan_blob), vec![0xee; 2048]);
    batch.commit_sync().unwrap();
    map.tree.mark_sweep_pending();

    map.flush().unwrap();
    assert!(!map.tree.has_pending_sweep());
    assert!(!map.tree.nodes.contains_key(object_key(orphan_blob)));

    map.close().unwrap();
    let reopened = VerMap::<u32, Vec<u8>>::from_meta(id).unwrap();
    assert!(!reopened.tree.nodes.contains_key(object_key(orphan_blob)));
    assert_eq!(reopened.get(main, &1).unwrap(), Some(vec![0xaa; 32]));
}

/// A parent fetch must stay on the snapshot selected for the endpoint
/// checks. The rollback below deletes C2 and C3 while the reader waits
/// between capturing its view and walking its parents. A view-per-read
/// implementation would observe the deletion (or a torn pair of reads) and
/// report a missing history instead of the retained distance of 2.
#[test]
fn ancestry_reads_use_one_committed_snapshot_across_a_concurrent_rollback() {
    use std::{sync::mpsc, thread, time::Duration};

    // Both ancestry entry points capture one view. Run each against its own
    // store so a rollback can land between the view selection and the walk.
    struct Fixture {
        main: crate::BranchId,
        c1: CommitId,
        c3: CommitId,
        reader: VerMap<u64, u64>,
    }

    fn fixture() -> Fixture {
        let mut writer = VerMap::<u64, u64>::new();
        let main = writer.main_branch();
        writer.insert(main, &1, &10).unwrap();
        let c1 = writer.commit(main).unwrap();
        writer.insert(main, &1, &20).unwrap();
        writer.commit(main).unwrap();
        writer.insert(main, &1, &30).unwrap();
        let c3 = writer.commit(main).unwrap();
        let id = writer.save_meta().unwrap();
        let reader = VerMap::<u64, u64>::from_meta(id).unwrap();
        // The writer is dropped after its metadata is saved; a second
        // restored handle owns the rollback below.
        Fixture {
            main,
            c1,
            c3,
            reader,
        }
    }

    // Drive a rollback to C1 while the hook runs after the ancestry view has
    // been captured. The hook returns only once the rollback is durable, so
    // a fresh read can no longer resolve C3 or its intermediate parent C2.
    fn roll_back_during<T>(
        f: &mut Fixture,
        walk: impl FnOnce(&VerMap<u64, u64>) -> Option<T>,
    ) -> Option<T> {
        let id = f.reader.instance_id();
        let (rollback_go, rollback_start) = mpsc::sync_channel(0);
        let (rollback_done_tx, rollback_done) = mpsc::sync_channel(0);
        let mut writer = VerMap::<u64, u64>::from_meta(id).unwrap();
        let (main, c1) = (f.main, f.c1);
        let rollback = thread::spawn(move || {
            rollback_start
                .recv_timeout(Duration::from_secs(10))
                .unwrap();
            writer.rollback_to(main, c1).unwrap();
            rollback_done_tx.send(()).unwrap();
        });
        BEFORE_ANCESTRY_WALK.with(|slot| {
            *slot.borrow_mut() = Some(Box::new(move || {
                rollback_go.send(()).unwrap();
                rollback_done.recv_timeout(Duration::from_secs(10)).unwrap();
            }));
        });
        let retained = walk(&f.reader);
        rollback.join().unwrap();
        // A fresh capture no longer sees the deleted endpoint or its parent.
        assert_eq!(f.reader.commit_distance(f.c3, f.c1), None);
        assert_eq!(f.reader.fork_point(f.c3, f.c1), None);
        retained
    }

    let mut distance = fixture();
    let (c1, c3) = (distance.c1, distance.c3);
    let retained =
        roll_back_during(&mut distance, |reader| reader.commit_distance(c3, c1));
    assert_eq!(
        retained.expect("retained view must walk through the deleted parent"),
        2
    );

    let mut fork = fixture();
    let (c1, c3) = (fork.c1, fork.c3);
    let retained = roll_back_during(&mut fork, |reader| reader.fork_point(c3, c1));
    assert_eq!(
        retained.expect("retained view must still resolve the fork point"),
        c1
    );
}

/// A corrupt parent row reached through the retained snapshot still panics
/// with the documented history diagnostic instead of being treated as an
/// absent (and therefore unmergeable) commit.
#[test]
fn ancestry_walk_surfaces_a_damaged_retained_parent() {
    use std::panic::{AssertUnwindSafe, catch_unwind};

    fn panic_text(payload: Box<dyn std::any::Any + Send>) -> String {
        payload
            .downcast_ref::<String>()
            .cloned()
            .or_else(|| payload.downcast_ref::<&str>().map(|s| s.to_string()))
            .unwrap_or_default()
    }
    fn assert_corruption_panic<T: std::fmt::Debug>(
        outcome: std::result::Result<Option<T>, Box<dyn std::any::Any + Send>>,
        what: &str,
    ) {
        let text = panic_text(outcome.expect_err(what));
        assert!(
            text.contains("read failed") && text.to_lowercase().contains("corrupt"),
            "{what}: unexpected panic message: {text}"
        );
    }

    let mut map = VerMap::<u64, u64>::new();
    let main = map.main_branch();
    map.insert(main, &1, &10).unwrap();
    let c1 = map.commit(main).unwrap();
    map.insert(main, &1, &20).unwrap();
    let c2 = map.commit(main).unwrap();

    // Capture a view whose C1 row is malformed. The row is damaged after the
    // handle is open, so ordinary recovery never runs against it.
    let c1_row = map.tree.nodes.get(row(COMMIT, c1.raw())).unwrap();
    map.tree.nodes.insert(row(COMMIT, c1.raw()), vec![0xff; 5]);
    assert_corruption_panic(
        catch_unwind(AssertUnwindSafe(|| map.commit_distance(c2, c1))),
        "damaged endpoint distance",
    );
    assert_corruption_panic(
        catch_unwind(AssertUnwindSafe(|| map.fork_point(c2, c1))),
        "damaged endpoint fork",
    );

    // Restore C1 and add C3 so the endpoints stay intact while the
    // intermediate parent C2 is damaged. Both walks must read C2 through the
    // checked history path and panic there, not shortcut at an endpoint.
    map.tree.nodes.insert(row(COMMIT, c1.raw()), c1_row);
    map.insert(main, &1, &30).unwrap();
    let c3 = map.commit(main).unwrap();
    map.tree.nodes.insert(row(COMMIT, c2.raw()), vec![0xff; 5]);
    assert_corruption_panic(
        catch_unwind(AssertUnwindSafe(|| map.commit_distance(c3, c1))),
        "damaged walked parent distance",
    );
    assert_corruption_panic(
        catch_unwind(AssertUnwindSafe(|| map.fork_point(c3, c1))),
        "damaged walked parent fork",
    );
}

/// A commit must not publish a child of a head commit that is no longer
/// present. Rejecting before publication keeps the branch, header,
/// allocator and untouched rows exactly as they were.
#[test]
fn commit_rejects_a_missing_head_commit_before_publishing_its_child() {
    let mut map = VerMap::<u32, u32>::new();
    let main = map.main_branch();
    map.insert(main, &1, &10).unwrap();
    let c1 = map.commit(main).unwrap();
    map.insert(main, &2, &20).unwrap();
    // An independent commit row on a side branch must survive untouched.
    let side = map.create_branch("side", main).unwrap();
    map.insert(side, &3, &30).unwrap();
    let side_commit = map.commit(side).unwrap();
    let side_row = map.tree.nodes.get(row(COMMIT, side_commit.raw())).unwrap();
    let dirty = map.get_branch(main).unwrap().dirty_root;
    let hdr_before = Header::get(&map.tree.nodes).unwrap();
    let c1_row = map.tree.nodes.get(row(COMMIT, c1.raw())).unwrap();

    map.tree.nodes.remove(row(COMMIT, c1.raw()));
    assert!(matches!(map.commit(main), Err(VsdbError::Corrupt { .. })));

    let hdr_after = Header::get(&map.tree.nodes).unwrap();
    assert_eq!(hdr_after.next_commit, hdr_before.next_commit);
    assert_eq!(hdr_after.next_id, hdr_before.next_id);
    assert_eq!(hdr_after.next_branch, hdr_before.next_branch);
    assert_eq!(hdr_after.main_branch, hdr_before.main_branch);
    assert_eq!(hdr_after.generation, hdr_before.generation);
    let head_after = map.get_branch(main).unwrap();
    assert_eq!(head_after.head, c1);
    assert_eq!(head_after.dirty_root, dirty);
    assert!(
        map.tree
            .nodes
            .get(row(COMMIT, hdr_before.next_commit))
            .is_none(),
        "no child commit row may be published"
    );
    assert_eq!(
        map.tree.nodes.get(row(COMMIT, side_commit.raw())).unwrap(),
        side_row,
        "an independent surviving commit row must be preserved"
    );

    // The dirty working root and its rows survive the rejected commit.
    map.tree.nodes.insert(row(COMMIT, c1.raw()), c1_row);
    assert_eq!(map.get(main, &1).unwrap(), Some(10));
    assert_eq!(map.get(main, &2).unwrap(), Some(20));
}

/// Object-ID exhaustion must surface as an error from fallible writes instead
/// of panicking deep inside page encoding. Both failure points leave the
/// published tree and header untouched.
#[test]
fn fallible_write_reports_object_id_exhaustion_before_publishing() {
    use crate::basic::persistent_btree::{BLOB, LEAF, object_key};

    // A persisted header at the exclusive ceiling cannot allocate a leaf.
    let mut map = VerMap::<u32, Vec<u8>>::new();
    let main = map.main_branch();
    let id = map.save_meta().unwrap();
    let mut hdr = Header::get(&map.tree.nodes).unwrap();
    hdr.next_id = LEAF;
    map.tree.nodes.insert(super::store::HEADER, hdr.bytes());
    drop(map);

    let mut map = VerMap::<u32, Vec<u8>>::from_meta(id).unwrap();
    let head_before = map.get_branch(main).unwrap();
    let hdr_before = Header::get(&map.tree.nodes).unwrap();
    assert!(matches!(
        map.insert(main, &1, &vec![0xaa; 8]),
        Err(VsdbError::Other { .. })
    ));
    assert_eq!(map.get_branch(main).unwrap(), head_before);
    assert_eq!(
        Header::get(&map.tree.nodes).unwrap().bytes(),
        hdr_before.bytes()
    );
    assert!(!map.tree.nodes.contains_key(object_key(LEAF)));
    assert!(map.get(main, &1).unwrap().is_none());

    // At ceiling - 1 a large value consumes the last serial for its blob,
    // so the subsequent page allocation is the one that reports exhaustion.
    let mut map = VerMap::<u32, Vec<u8>>::new();
    let main = map.main_branch();
    let id = map.save_meta().unwrap();
    let mut hdr = Header::get(&map.tree.nodes).unwrap();
    hdr.next_id = LEAF - 1;
    map.tree.nodes.insert(super::store::HEADER, hdr.bytes());
    drop(map);

    let mut map = VerMap::<u32, Vec<u8>>::from_meta(id).unwrap();
    let head_before = map.get_branch(main).unwrap();
    let hdr_before = Header::get(&map.tree.nodes).unwrap();
    assert!(matches!(
        map.insert(main, &1, &vec![0xbb; 4096]),
        Err(VsdbError::Other { .. })
    ));
    assert_eq!(map.get_branch(main).unwrap(), head_before);
    assert_eq!(
        Header::get(&map.tree.nodes).unwrap().bytes(),
        hdr_before.bytes()
    );
    assert!(!map.tree.nodes.contains_key(object_key(BLOB | (LEAF - 1))));
    assert!(map.get(main, &1).unwrap().is_none());
    assert_eq!(map.records(0x10).count(), 0);
    assert_eq!(map.records(0x12).count(), 0);

    // The failed allocation is not durable state: a cold reopen still sees
    // the ceiling and the empty working tree.
    map.close().unwrap();
    let mut reopened = VerMap::<u32, Vec<u8>>::from_meta(id).unwrap();
    assert_eq!(Header::get(&reopened.tree.nodes).unwrap().next_id, LEAF - 1);
    assert!(reopened.get(main, &1).unwrap().is_none());
    assert!(matches!(
        reopened.insert(main, &1, &vec![0xcc; 4096]),
        Err(VsdbError::Other { .. })
    ));

    // Exhaustion must also leave an existing committed history intact: the
    // committed root, its reachable objects and the branch head survive a
    // rejected write, and a full recount still accounts for them.
    let mut map = VerMap::<u32, Vec<u8>>::new();
    let main = map.main_branch();
    map.insert(main, &9, &vec![9u8; 64]).unwrap();
    let committed = map.commit(main).unwrap();
    let id = map.save_meta().unwrap();
    let mut hdr = Header::get(&map.tree.nodes).unwrap();
    hdr.next_id = LEAF;
    map.tree.nodes.insert(super::store::HEADER, hdr.bytes());
    drop(map);

    let mut map = VerMap::<u32, Vec<u8>>::from_meta(id).unwrap();
    let head_before = map.get_branch(main).unwrap();
    let hdr_before = Header::get(&map.tree.nodes).unwrap();
    assert!(matches!(
        map.insert(main, &10, &vec![0xdd; 8]),
        Err(VsdbError::Other { .. })
    ));
    assert_eq!(map.get_branch(main).unwrap(), head_before);
    assert_eq!(
        Header::get(&map.tree.nodes).unwrap().bytes(),
        hdr_before.bytes()
    );
    assert!(map.get_commit(committed).is_some());
    assert_eq!(map.get(main, &9).unwrap(), Some(vec![9u8; 64]));
    assert!(map.get(main, &10).unwrap().is_none());
    let stats = map.verify_and_gc().unwrap();
    assert!(stats.live_objects >= 1);
    assert_eq!(map.get(main, &9).unwrap(), Some(vec![9u8; 64]));
    assert!(map.get(main, &10).unwrap().is_none());

    // The committed history and the allocator ceiling also survive the
    // rejected write across a consuming close and cold reopen.
    map.close().unwrap();
    let mut reopened = VerMap::<u32, Vec<u8>>::from_meta(id).unwrap();
    assert_eq!(Header::get(&reopened.tree.nodes).unwrap().next_id, LEAF);
    assert!(reopened.get_commit(committed).is_some());
    assert_eq!(reopened.get(main, &9).unwrap(), Some(vec![9u8; 64]));
    assert!(reopened.get(main, &10).unwrap().is_none());
    let stats = reopened.verify_and_gc().unwrap();
    assert!(stats.live_objects >= 1);
}

/// Exercise chunk loading and recovery after the writing engine has exited.
#[test]
fn chunked_reference_checkpoint_survives_process_restart() {
    use crate::basic::persistent_btree::{BLOB, object_key, set_refs_chunk_limit};
    use crate::versioned::store::{REFS_CHUNK, ref_chunk_key};
    use std::{env, fs, path::PathBuf, process::Command};

    const PROBE: &str = "VSDB_CHUNK_RESTART_TEST";
    if let Some(mode) = env::var_os(PROBE) {
        let root = PathBuf::from(env::var_os("VSDB_BASE_DIR").unwrap());
        crate::vsdb_configure(crate::VsdbOptions::new(&root)).unwrap();
        let token = root.join("token");
        match mode.to_str() {
            Some("write") | Some("damage") => {
                set_refs_chunk_limit(Some(64));
                let mut map = VerMap::<u32, Vec<u8>>::new();
                let main = map.main_branch();
                map.bulk_load(main, (0..8u32).map(|i| (i, vec![i as u8; 2048])))
                    .unwrap();
                map.commit(main).unwrap();
                map.flush().unwrap();
                assert!(map.records(REFS_CHUNK).count() >= 2);
                let mut hdr = Header::get(&map.tree.nodes).unwrap();
                let orphan = object_key(BLOB | hdr.next_id);
                hdr.next_id += 1;
                let damaged = (mode == "damage")
                    .then(|| map.tree.nodes.get(ref_chunk_key(1)).unwrap());
                let mut batch = map.tree.nodes.batch();
                batch.insert(HEADER, hdr.bytes());
                batch.insert(orphan, vec![0xdeu8; 64]);
                if let Some(chunk) = damaged {
                    batch.insert(ref_chunk_key(1), &chunk[..chunk.len() / 2]);
                }
                batch.commit_sync().unwrap();
                fs::write(token, map.save_meta().unwrap().to_string()).unwrap();
                drop(map);
            }
            Some("read-intact") | Some("read-damaged") => {
                let id: crate::InstanceId =
                    fs::read_to_string(token).unwrap().parse().unwrap();
                let mut map = VerMap::<u32, Vec<u8>>::from_meta(id).unwrap();
                let hdr = Header::get(&map.tree.nodes).unwrap();
                let orphan = object_key(BLOB | (hdr.next_id - 1));
                assert_eq!(
                    map.tree.nodes.contains_key(orphan),
                    mode == "read-intact",
                    "intact chunks must load directly; damaged chunks must recount"
                );
                let main = map.main_branch();
                assert_eq!(map.get(main, &3).unwrap(), Some(vec![3; 2048]));
                assert!(map.verify_and_gc().unwrap().live_objects >= 9);
                assert!(!map.tree.nodes.contains_key(orphan));
                assert_eq!(map.get(main, &7).unwrap(), Some(vec![7; 2048]));
            }
            other => panic!("unexpected probe mode {other:?}"),
        }
        return;
    }

    for (write, read) in [("write", "read-intact"), ("damage", "read-damaged")] {
        let root = env::temp_dir()
            .join(format!("vsdb-chunk-restart-{}", rand::random::<u128>()));
        for mode in [write, read] {
            let output = Command::new(env::current_exe().unwrap())
                .args([
                    "--exact",
                    "versioned::test::chunked_reference_checkpoint_survives_process_restart",
                ])
                .env(PROBE, mode)
                .env("VSDB_BASE_DIR", &root)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{mode} child failed:\n{}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
        }
        fs::remove_dir_all(root).unwrap();
    }
}

/// Large reference checkpoints are split into bounded rows. A cold reopen
/// that accepts the chunks must not recount (which would sweep an unanchored
/// orphan); a truncated chunk must force the recount that does sweep it.
#[test]
fn chunked_reference_checkpoint_round_trips_and_recounts_damaged_chunks() {
    use crate::basic::persistent_btree::{
        BLOB, REFS_CHUNK_MAX, object_key, set_refs_chunk_limit,
    };
    use crate::versioned::store::{
        REFS, REFS_CHUNK, REFS_DESC_LEN, RefDescriptor, ref_chunk_key,
    };
    use vsdb_core::{MAX_WRITE_ENTRY_SIZE, common::PREFIX_SIZE};

    // Compile-time bounds: a chunk row (physical prefix + five-byte user key
    // + REFS_CHUNK_MAX payload) must fit one engine point entry, and the
    // short descriptor must stay below the legacy 32-byte digest suffix an
    // older reader expects (so that reader rejects it and recounts).
    const _: () = assert!(PREFIX_SIZE + 5 + REFS_CHUNK_MAX <= MAX_WRITE_ENTRY_SIZE);
    const _: () = assert!(REFS_DESC_LEN < 32);
    assert_eq!(ref_chunk_key(0).len(), 5);

    const LIMIT: usize = 64;

    // Build a multi-chunk checkpoint, then plant an unanchored orphan blob
    // below the header ceiling without changing the checkpoint generation.
    fn plant(
        limit: usize,
    ) -> (VerMap<u32, Vec<u8>>, crate::common::InstanceId, [u8; 9]) {
        set_refs_chunk_limit(Some(limit));
        let mut map = VerMap::<u32, Vec<u8>>::new();
        let main = map.main_branch();
        map.bulk_load(main, (0..8u32).map(|i| (i, vec![i as u8; 2048])))
            .unwrap();
        map.commit(main).unwrap();
        map.flush().unwrap();

        let hdr = Header::get(&map.tree.nodes).unwrap();
        let orphan_id = hdr.next_id;
        let orphan_key = object_key(BLOB | orphan_id);
        let mut bumped = hdr;
        bumped.next_id = orphan_id + 1;
        let mut batch = map.tree.nodes.batch();
        batch.insert(HEADER, bumped.bytes());
        batch.insert(orphan_key, vec![0xdeu8; 64]);
        batch.commit_sync().unwrap();
        let id = map.save_meta().unwrap();
        (map, id, orphan_key)
    }

    // Intact chunks: the cold reopen loads the checkpoint directly and the
    // orphan survives until an explicit GC.
    let (mut map, id, orphan_key) = plant(LIMIT);
    let chunks_before = map.records(REFS_CHUNK).count();
    assert!(chunks_before >= 2, "fixture must emit multiple chunks");
    let descriptor = map.tree.nodes.get(REFS).unwrap();
    assert!(RefDescriptor::parse(&descriptor).is_some());
    assert!(descriptor.len() < 32);
    // The unchanged single-row reader is what earlier releases ship. It
    // requires a 32-byte digest suffix, so it must reject the short
    // descriptor and recount instead of trusting a partial graph.
    let hdr = Header::get(&map.tree.nodes).unwrap();
    assert!(
        map.tree
            .load_refs(&descriptor, hdr.generation, hdr.next_id, &[])
            .is_none(),
        "the legacy single-row reader must reject the chunk descriptor"
    );
    drop(map);

    let mut reopened = VerMap::<u32, Vec<u8>>::from_meta(id).unwrap();
    assert!(
        reopened.tree.nodes.contains_key(orphan_key),
        "intact chunked checkpoint must load directly instead of recounting"
    );
    assert_eq!(
        reopened.get(reopened.main_branch(), &3).unwrap(),
        Some(vec![3; 2048])
    );
    let stats = reopened.verify_and_gc().unwrap();
    assert!(stats.live_objects >= 9);
    assert!(!reopened.tree.nodes.contains_key(orphan_key));
    assert_eq!(
        reopened.get(reopened.main_branch(), &7).unwrap(),
        Some(vec![7; 2048])
    );

    // Repeated flush and shrink: rolling back to the one-key commit removes
    // the larger tree, so the replacement checkpoint needs fewer chunks and
    // the stale higher-index rows are deleted.
    set_refs_chunk_limit(Some(LIMIT));
    let mut shrinking = VerMap::<u32, Vec<u8>>::new();
    let main = shrinking.main_branch();
    shrinking.insert(main, &0u32, &vec![0u8; 2048]).unwrap();
    let base = shrinking.commit(main).unwrap();
    shrinking
        .bulk_load(main, (1..8u32).map(|i| (i, vec![i as u8; 2048])))
        .unwrap();
    shrinking.commit(main).unwrap();
    shrinking.flush().unwrap();
    let id = shrinking.save_meta().unwrap();
    let chunks_before = shrinking.records(REFS_CHUNK).count();
    assert!(chunks_before >= 2, "fixture must emit multiple chunks");

    shrinking.rollback_to(main, base).unwrap();
    shrinking.flush().unwrap();
    let chunks_after = shrinking.records(REFS_CHUNK).count();
    assert!(
        chunks_after < chunks_before,
        "a smaller graph must replace the chunk set instead of extending it"
    );
    let shrunk = RefDescriptor::parse(&shrinking.tree.nodes.get(REFS).unwrap()).unwrap();
    assert_eq!(
        chunks_after, shrunk.chunks as usize,
        "stale higher-index chunk rows must be deleted"
    );
    shrinking.close().unwrap();
    let mut reloaded = VerMap::<u32, Vec<u8>>::from_meta(id).unwrap();
    assert_eq!(reloaded.get(main, &0).unwrap(), Some(vec![0; 2048]));
    assert!(reloaded.get(main, &5).unwrap().is_none());

    // Raising the chunk limit shrinks the same checkpoint back to the legacy
    // single row and deletes every chunk.
    set_refs_chunk_limit(None);
    reloaded.flush().unwrap();
    assert_eq!(reloaded.records(REFS_CHUNK).count(), 0);
    assert!(RefDescriptor::parse(&reloaded.tree.nodes.get(REFS).unwrap()).is_none());

    // A truncated chunk cannot match the declared length; the reopen must
    // recount and sweep the orphan.
    let (mut map, id, orphan_key) = plant(LIMIT);
    let chunk = map.tree.nodes.get(ref_chunk_key(1)).unwrap();
    map.tree
        .nodes
        .insert(ref_chunk_key(1), &chunk[..chunk.len() / 2]);
    drop(map);

    let mut reopened = VerMap::<u32, Vec<u8>>::from_meta(id).unwrap();
    assert!(
        !reopened.tree.nodes.contains_key(orphan_key),
        "a truncated chunk must force a recount that sweeps the orphan"
    );
    let stats = reopened.verify_and_gc().unwrap();
    assert!(stats.live_objects >= 9);
    assert_eq!(
        reopened.get(reopened.main_branch(), &5).unwrap(),
        Some(vec![5; 2048])
    );

    // A missing chunk is equally unsafe to trust.
    let (mut map, id, orphan_key) = plant(LIMIT);
    map.tree.nodes.remove(ref_chunk_key(1));
    drop(map);
    let mut reopened = VerMap::<u32, Vec<u8>>::from_meta(id).unwrap();
    assert!(
        !reopened.tree.nodes.contains_key(orphan_key),
        "a missing chunk must force a recount that sweeps the orphan"
    );
    assert_eq!(
        reopened.get(reopened.main_branch(), &2).unwrap(),
        Some(vec![2; 2048])
    );
    reopened.verify_and_gc().unwrap();
    set_refs_chunk_limit(None);

    // A damaged descriptor must not be trusted for an eager allocation: a
    // corrupt 18-byte row naming petabytes has to fall back to a recount
    // instead of reserving (and aborting on) the declared size.
    let (mut map, id, orphan_key) = plant(LIMIT);
    let bogus = RefDescriptor {
        chunks: u32::MAX,
        total_len: u64::from(u32::MAX) * REFS_CHUNK_MAX as u64,
    };
    map.tree.nodes.insert(REFS, bogus.bytes());
    drop(map);

    let mut reopened = VerMap::<u32, Vec<u8>>::from_meta(id).unwrap();
    assert!(
        !reopened.tree.nodes.contains_key(orphan_key),
        "a damaged descriptor must force a recount that sweeps the orphan"
    );
    assert_eq!(
        reopened.get(reopened.main_branch(), &6).unwrap(),
        Some(vec![6; 2048])
    );
    reopened.verify_and_gc().unwrap();
    set_refs_chunk_limit(None);
}

/// A chunk row is written as a real point entry: physical map prefix plus the
/// five-byte chunk key plus the payload. The installed engine accepts an
/// entry whose key and value total exactly its point-entry limit and rejects
/// one byte more. Verify that exact boundary on a real engine rather than
/// relying on the production 8 MiB chunk size's headroom.
#[test]
fn chunk_row_payload_fits_the_installed_engine_entry_limit() {
    use crate::basic::persistent_btree::REFS_CHUNK_MAX;
    use crate::versioned::store::ref_chunk_key;
    use vsdb_core::{
        MAX_WRITE_ENTRY_SIZE, MapxRaw, StorageErrorKind, common::PREFIX_SIZE,
    };

    // Compile-time headroom for the production chunk size: the physical
    // prefix, the chunk key and `REFS_CHUNK_MAX` must fit one point entry.
    const _: () = assert!(PREFIX_SIZE + 5 + REFS_CHUNK_MAX <= MAX_WRITE_ENTRY_SIZE);

    let key = ref_chunk_key(0);
    let max_val = MAX_WRITE_ENTRY_SIZE - PREFIX_SIZE - key.len();

    let mut map = MapxRaw::new();

    // Exactly at the limit: prefix + key + value == MAX_WRITE_ENTRY_SIZE.
    let mut fitting = vec![0x5au8; max_val];
    let mut batch = map.batch();
    batch.insert(key, &fitting);
    batch.commit_sync().unwrap();
    let saved = map.get(key).expect("the exact-limit entry must be stored");
    assert_eq!(saved.len(), max_val);
    assert!(saved.iter().all(|&byte| byte == 0x5a));

    // One byte over the limit is rejected by the installed engine.
    fitting.push(0);
    let mut batch = map.batch();
    batch.insert(key, &fitting);
    let err = batch
        .commit_sync()
        .expect_err("one byte over the engine point-entry limit must be rejected");
    assert!(
        matches!(
            err,
            VsdbError::Storage {
                kind: StorageErrorKind::InvalidArgument,
                ..
            }
        ),
        "unexpected rejection classification: {err:?}"
    );
    // The rejected batch left the accepted row intact.
    assert_eq!(map.get(key).unwrap().len(), max_val);
}

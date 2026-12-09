use super::*;
use crate::{Namespace, NamespaceOpts, VsdbOptions, vsdb_configure};
use std::{
    env, fs,
    path::{Path, PathBuf},
    process::{self, Command},
};

#[test]
fn child_registration_and_parent_slot_share_a_wal() {
    let mut root = DagMapRaw::new(None);
    root.insert(b"ancestor", b"value");
    let mut parent = DagMapRaw::new(Some(&mut root));
    let child = DagMapRaw::new(Some(&mut parent));
    for (owner, descendant) in [(&root, &parent), (&parent, &child)] {
        assert!(owner.store.is_colocated_with(&descendant.store));
        let (e, id) = owner.links().next().unwrap();
        let registered = owner.owned(e, id).unwrap();
        assert_eq!(registered.instance_id(), descendant.instance_id());
        assert_eq!(
            registered.get(b"ancestor").as_deref(),
            Some(b"value".as_slice())
        );
    }
}

#[test]
fn dagmapraw_functions() {
    let mut i0 = DagMapRaw::new(None);
    i0.insert("k0", "v0");
    assert_eq!(i0.get("k0").unwrap().as_slice(), "v0".as_bytes());
    assert!(i0.get("k1").is_none());

    let mut i1 = DagMapRaw::new(Some(&mut i0));
    i1.insert("k1", "v1");
    assert_eq!(i1.get("k1").unwrap().as_slice(), "v1".as_bytes());
    assert_eq!(i1.get("k0").unwrap().as_slice(), "v0".as_bytes());

    let mut i2 = DagMapRaw::new(Some(&mut i1));
    i2.insert("k2", "v2");
    assert_eq!(i2.get("k2").unwrap().as_slice(), "v2".as_bytes());
    assert_eq!(i2.get("k1").unwrap().as_slice(), "v1".as_bytes());
    assert_eq!(i2.get("k0").unwrap().as_slice(), "v0".as_bytes());
    i2.insert("k2", "v2x");
    assert_eq!(i2.get("k2").unwrap().as_slice(), "v2x".as_bytes());
    assert_eq!(i2.get("k1").unwrap().as_slice(), "v1".as_bytes());
    assert_eq!(i2.get("k0").unwrap().as_slice(), "v0".as_bytes());
    i2.insert("k1", "v1x");
    assert_eq!(i2.get("k2").unwrap().as_slice(), "v2x".as_bytes());
    assert_eq!(i2.get("k1").unwrap().as_slice(), "v1x".as_bytes());
    assert_eq!(i2.get("k0").unwrap().as_slice(), "v0".as_bytes());
    i2.insert("k0", "v0x");
    assert_eq!(i2.get("k2").unwrap().as_slice(), "v2x".as_bytes());
    assert_eq!(i2.get("k1").unwrap().as_slice(), "v1x".as_bytes());
    assert_eq!(i2.get("k0").unwrap().as_slice(), "v0x".as_bytes());

    // Overlay isolation: parents never see descendant writes.
    assert!(i1.get("k2").is_none());
    assert_eq!(i1.get("k1").unwrap().as_slice(), "v1".as_bytes());
    assert_eq!(i1.get("k0").unwrap().as_slice(), "v0".as_bytes());

    assert!(i0.get("k2").is_none());
    assert!(i0.get("k1").is_none());
    assert_eq!(i0.get("k0").unwrap().as_slice(), "v0".as_bytes());

    // The original owned handles alias the same storage and observe the
    // post-prune state (`Clone` would deep-copy instead).
    let mut head = i2.prune().unwrap();

    assert_eq!(head.get("k2").unwrap().as_slice(), "v2x".as_bytes());
    assert_eq!(head.get("k1").unwrap().as_slice(), "v1x".as_bytes());
    assert_eq!(head.get("k0").unwrap().as_slice(), "v0x".as_bytes());

    // The intermediate mainline node was merged into genesis and cleared.
    assert!(i1.is_dead());
    // The genesis handle sees the merged result (same storage as `head`).
    assert_eq!(i0.get("k2").unwrap().as_slice(), "v2x".as_bytes());

    // prune with deep stack
    for i in 10u8..=255 {
        head.insert(i.to_be_bytes(), i.to_be_bytes());
        head = DagMapRaw::new(Some(&mut head));
    }

    let mut head = head.prune().unwrap();
    assert!(head.meta().unwrap().state == State::Root);
    assert!(head.no_children());

    for i in 10u8..=255 {
        assert_eq!(
            head.get(i.to_be_bytes()).unwrap().as_slice(),
            i.to_be_bytes()
        );
    }

    for i in 0u8..=254 {
        head.remove(i.to_be_bytes());
        assert!(head.get(i.to_be_bytes()).is_none());
    }

    *(head.get_mut(255u8.to_be_bytes()).unwrap()) = 0u8.to_be_bytes().to_vec();
    assert_eq!(
        head.get(255u8.to_be_bytes()).unwrap().as_slice(),
        0u8.to_be_bytes()
    );
}

#[test]
fn test_save_and_from_meta() {
    let mut dag = DagMapRaw::new(None);
    dag.insert("k1", "v1");
    dag.insert("k2", "v2");

    let id = dag.save_meta().unwrap();
    assert_eq!(id, dag.instance_id());

    let restored = DagMapRaw::from_meta(id).unwrap();
    assert_eq!(restored.get("k1").unwrap().as_slice(), "v1".as_bytes());
    assert_eq!(restored.get("k2").unwrap().as_slice(), "v2".as_bytes());
}

/// Postcard serde roundtrip for DagMapRaw (hand-written tuple serde, 3 fields).
#[test]
fn test_serde_roundtrip() {
    let mut dag = DagMapRaw::new(None);
    dag.insert("alpha", "A");
    dag.insert("beta", "B");

    let bytes = postcard::to_allocvec(&dag).unwrap();
    let restored: DagMapRaw = postcard::from_bytes(&bytes).unwrap();

    assert_eq!(restored.get("alpha").unwrap().as_slice(), b"A");
    assert_eq!(restored.get("beta").unwrap().as_slice(), b"B");
}

/// from_meta nonexistent.
#[test]
fn test_from_meta_nonexistent() {
    assert!(DagMapRaw::from_meta(u64::MAX).is_err());
}

/// Restore from meta, mutate, verify shared storage.
#[test]
fn test_meta_restore_then_mutate() {
    let mut dag = DagMapRaw::new(None);
    dag.insert("k1", "v1");

    let id = dag.save_meta().unwrap();
    let mut restored = DagMapRaw::from_meta(id).unwrap();

    restored.insert("k2", "v2");
    assert_eq!(dag.get("k2").unwrap().as_slice(), b"v2");
}

#[test]
fn serde_rejects_mixed_namespace_components() {
    let ns = crate::Namespace::create().unwrap();
    let data = MapxRaw::new();
    use crate::{MapxOrdRawKey, Orphan};
    let parent: Orphan<Option<DagMapRaw>> = Orphan::new_in(&ns, None);
    let children: MapxOrdRawKey<DagMapRaw> = MapxOrdRawKey::new();
    let bytes = postcard::to_allocvec(&(data, parent, children)).unwrap();

    assert!(postcard::from_bytes::<DagMapRaw>(&bytes).is_err());
}

#[test]
fn empty_value_roundtrip() {
    let mut dag = DagMapRaw::new(None);
    dag.insert("empty", []);
    assert_eq!(dag.get("empty"), Some(Vec::new()));
}

#[test]
fn destroy_unlinks_from_parent() {
    let mut parent = DagMapRaw::new(None);
    let mut child = DagMapRaw::new(Some(&mut parent));

    assert!(!parent.no_children());
    child.destroy();
    assert!(parent.no_children());
}

#[test]
fn destroy_retry_unlinks_and_reclaims_descendants() {
    for mode in ["self", "prune_children", "prune_head"] {
        let mut root = DagMapRaw::new(None);
        let mut parent = if mode == "prune_head" {
            DagMapRaw::new(Some(&mut root))
        } else {
            DagMapRaw::new(None)
        };
        let mut child = DagMapRaw::new(Some(&mut parent));
        let mut grandchild = DagMapRaw::new(Some(&mut child));
        grandchild.insert("key", "value");
        let mut meta = child.meta().unwrap();
        meta.state = State::Destroying(meta.state.owner());
        child.set_meta(meta).unwrap();
        match mode {
            "self" => {
                child.destroy();
                assert!(parent.no_children());
            }
            "prune_children" => {
                parent.prune_children_exclude(&[] as &[Vec<u8>]);
                assert!(parent.no_children());
            }
            "prune_head" => {
                let pruned = parent.prune().unwrap();
                assert!(pruned.no_children());
            }
            _ => unreachable!(),
        }
        assert!(grandchild.is_dead());
        assert!(child.is_dead());
        assert_eq!(grandchild.store.range(DATA..END).count(), 0);
    }
}

/// Regression: `prune()`'s WAL fence must be scoped to the DAG's own
/// namespace, not the whole process (the previous `vsdb_flush()` calls
/// flushed the default namespace plus every other open namespace, so a
/// flush failure in any unrelated namespace could panic a `prune()` on a
/// perfectly healthy one). The pruned head has a parent, so the fold,
/// the reparenting and the fence all run in an explicit non-default
/// namespace.
#[test]
fn prune_works_in_a_non_default_namespace() {
    let ns = crate::common::Namespace::create().unwrap();
    let mut root = DagMapRaw::new_in(&ns, None);
    root.insert("root", "value");
    root.insert("shadowed", "root");

    let mut head = DagMapRaw::new_in(&ns, Some(&mut root));
    head.insert("leaf", "hv");
    head.insert("shadowed", "head");
    let mut survivor = DagMapRaw::new_in(&ns, Some(&mut head));
    survivor.insert("own", "sv");
    let consumed = head.open(head.id()).unwrap();

    let merged = head.prune().unwrap();
    assert_eq!(merged.id(), root.id());
    assert_eq!(merged.namespace().id(), ns.id());
    assert_eq!(merged.get("root").unwrap().as_slice(), b"value");
    assert_eq!(merged.get("leaf").unwrap().as_slice(), b"hv");
    assert_eq!(merged.get("shadowed").unwrap().as_slice(), b"head");
    assert!(consumed.is_dead());
    assert!(merged.child_id(&survivor).is_some());
    assert_eq!(survivor.get("leaf").unwrap().as_slice(), b"hv");
    assert_eq!(survivor.get("own").unwrap().as_slice(), b"sv");
}

#[test]
fn deep_acyclic_chain_remains_readable_and_prunable() {
    let mut head = DagMapRaw::new(None);
    head.insert("root", "value");

    for _ in 0..1030 {
        head = DagMapRaw::new(Some(&mut head));
    }

    assert_eq!(head.get("root").unwrap().as_slice(), b"value");
    let pruned = head.prune().unwrap();
    assert_eq!(pruned.get("root").unwrap().as_slice(), b"value");
}

#[test]
fn prune_walks_a_deep_descendant_chain_without_recursion() {
    // A recursive walk needs far more than 1 MiB for this chain in both
    // debug and release builds.
    std::thread::Builder::new()
        .stack_size(1 << 20)
        .spawn(|| {
            let mut root = DagMapRaw::new(None);
            root.insert("root", "value");
            let mut head = DagMapRaw::new(Some(&mut root));
            head.insert("head", "value");
            let mut tip = head.open(head.id()).unwrap();
            for _ in 0..10_000 {
                tip = DagMapRaw::new(Some(&mut tip));
            }
            let merged = head.prune().unwrap();
            assert_eq!(merged.id(), root.id());
            assert_eq!(merged.child_ids().len(), 1);
            assert_eq!(tip.get("head").as_deref(), Some(b"value".as_slice()));
            assert_eq!(tip.get("root").as_deref(), Some(b"value".as_slice()));
        })
        .unwrap()
        .join()
        .unwrap();
}

/// Save meta of a DagMapRaw with parent-child relationship,
/// restore, and verify the lineage is intact.
#[test]
fn test_meta_with_parent_child() {
    let mut i0 = DagMapRaw::new(None);
    i0.insert("base", "v0");

    let mut i1 = DagMapRaw::new(Some(&mut i0));
    i1.insert("child", "v1");

    let id = i1.save_meta().unwrap();
    let restored = DagMapRaw::from_meta(id).unwrap();

    // Child data
    assert_eq!(restored.get("child").unwrap().as_slice(), b"v1");
    // Inherited from parent
    assert_eq!(restored.get("base").unwrap().as_slice(), b"v0");
}

#[test]
fn test_prune_with_side_branches() {
    let mut i0 = DagMapRaw::new(None);
    i0.insert("k0", "v0");

    let mut mid = DagMapRaw::new(Some(&mut i0));

    // Side-branch child of mid
    let mut side = DagMapRaw::new(Some(&mut mid));
    side.insert("k_side", "v_side");

    // Another side-branch child of mid
    let mut side2 = DagMapRaw::new(Some(&mut mid));
    side2.insert("k_side2", "v_side2");

    // Head node on mainline
    let mut head = DagMapRaw::new(Some(&mut mid));
    head.insert("k_head", "v_head");

    // Prune
    let pruned = head.prune().unwrap();

    assert_eq!(pruned.get("k0").unwrap().as_slice(), b"v0");
    assert_eq!(pruned.get("k_head").unwrap().as_slice(), b"v_head");

    // Side branches of intermediate nodes should be destroyed
    assert!(side.get("k_side").is_none());
    assert!(side2.get("k_side2").is_none());
}

#[test]
fn destroy_sibling_preserves_other_siblings_and_parent() {
    // Destroying one child must leave the parent and the other children
    // intact — each node owns its parent slot, so the unlink is local.
    let mut p = DagMapRaw::new(None);
    p.insert("shared", "pval");

    let mut c1 = DagMapRaw::new(Some(&mut p));
    c1.insert("c1", "v1");
    let c2 = DagMapRaw::new(Some(&mut p));

    assert_eq!(c1.get("shared").unwrap().as_slice(), b"pval");
    assert_eq!(c2.get("shared").unwrap().as_slice(), b"pval");

    c1.destroy();
    assert!(c1.get("c1").is_none());

    // Parent must be untouched.
    assert_eq!(p.get("shared").unwrap().as_slice(), b"pval");
    // Surviving sibling must still reach the inherited parent data.
    assert_eq!(c2.get("shared").unwrap().as_slice(), b"pval");
}

#[test]
fn selective_prune_ids_are_publicly_discoverable() {
    let mut parent = DagMapRaw::new(None);
    let child1 = DagMapRaw::new(Some(&mut parent));
    let child2 = DagMapRaw::new(Some(&mut parent));

    let id1 = parent.child_id(&child1).unwrap();
    let id2 = parent.child_id(&child2).unwrap();
    assert_ne!(id1, id2);
    assert_eq!(parent.child_ids().len(), 2);

    parent.prune_children_include(&[id1]);
    assert!(child1.is_dead());
    assert!(!child2.is_dead());
    assert_eq!(parent.child_ids(), vec![id2]);
}

#[test]
fn destroyed_node_does_not_serve_inherited_reads() {
    // After destroy(), no handle of the node may fall through to the
    // parent and return inherited data — the unlink is persisted in the
    // node's own parent slot, so clones and restored handles see it too.
    let mut parent = DagMapRaw::new(None);
    parent.insert("k", "v");

    let mut child = DagMapRaw::new(Some(&mut parent));
    // Before destroy the child inherits the parent's value.
    assert_eq!(child.get("k").unwrap().as_slice(), b"v");

    // A shadow (aliasing handle) taken BEFORE the destroy call.
    // used strictly after the destroy completes; accesses are
    // sequential on one thread, satisfying SWMR.
    let stale_alias = child.open(child.id()).unwrap();

    child.destroy();
    // Neither the destroying handle nor the stale alias serves
    // inherited reads afterwards — the parent unlink is persisted in
    // the node's own parent slot.
    assert!(child.get("k").is_none());
    assert!(stale_alias.get("k").is_none());

    // The parent itself is untouched.
    assert_eq!(parent.get("k").unwrap().as_slice(), b"v");
}

#[test]
fn destroy_is_visible_to_meta_restored_handles() {
    // A handle restored via from_meta AFTER the node was destroyed must
    // observe the destroyed state (cleared data + nulled parent link).
    let mut parent = DagMapRaw::new(None);
    parent.insert("k", "v");

    let mut child = DagMapRaw::new(Some(&mut parent));
    let id = child.save_meta().unwrap();

    child.destroy();

    let restored = DagMapRaw::from_meta(id).unwrap();
    assert!(restored.get("k").is_none());
    assert!(restored.is_dead());
}

#[test]
fn destroy_deep_child_chain_does_not_overflow_stack() {
    // Regression: destroy() recursed once per descendant generation and
    // overflowed the stack on deep DAGs. Build a deep child chain rooted
    // at `genesis` and destroy it iteratively.
    let mut genesis = DagMapRaw::new(None);
    genesis.insert("root", "value");

    // the shadow is only used as an attachment cursor while
    // building the chain; all accesses are sequential on one thread,
    // satisfying SWMR.
    let mut cur = genesis.open(genesis.id()).unwrap();
    for _ in 0..5000 {
        cur = DagMapRaw::new(Some(&mut cur));
    }

    // `genesis` owns the full descendant chain through its children map.
    // Destroying it must not overflow the stack.
    genesis.destroy();
    assert!(genesis.get("root").is_none());
}

// ---------------------------------------------------------------------------
// Crash-safety tests for prune_mainline.
//
// The prune is phased (collect → destroy branches → merge → re-parent →
// clear); a crash can stop it between any two writes.  These tests drive
// the private phase methods directly to freeze the on-disk state at each
// phase boundary and assert the canonical views (head / genesis meta /
// surviving children) stay value-exact — the contract documented on
// `prune`.
// ---------------------------------------------------------------------------

/// Chain: genesis(k0,kg) → i1(k1, kill kg) → head(k2, k1 override).
/// Returns (genesis, i1, head).
fn build_prune_fixture() -> (DagMapRaw, DagMapRaw, DagMapRaw) {
    let mut genesis = DagMapRaw::new(None);
    genesis.insert("k0", "v0");
    genesis.insert("kg", "doomed");

    let mut i1 = DagMapRaw::new(Some(&mut genesis));
    i1.insert("k1", "v1");
    i1.remove("kg"); // tombstone over a genesis key

    let mut head = DagMapRaw::new(Some(&mut i1));
    head.insert("k2", "v2");
    head.insert("k1", "v1x"); // overrides i1

    (genesis, i1, head)
}

/// Asserts the full merged (post-prune) view on a handle.
fn assert_merged_view(h: &DagMapRaw) {
    assert_eq!(h.get("k0").unwrap().as_slice(), b"v0");
    assert_eq!(h.get("k1").unwrap().as_slice(), b"v1x");
    assert_eq!(h.get("k2").unwrap().as_slice(), b"v2");
    assert!(h.get("kg").is_none());
}

fn prepare_marked_clear(head: &mut DagMapRaw) {
    let (mut line, mut root) = head.open(head.id()).unwrap().mainline().unwrap();
    DagMapRaw::fold(&line, &mut root).unwrap();
    line[0].reparent(&mut root).unwrap();
    DagMapRaw::mark(&mut line, root.id()).unwrap();
}

#[test]
fn prune_partial_reparent_and_markers_converge() {
    for cut in 0..4 {
        let (root, mid, mut head) = build_prune_fixture();
        let mut children = [
            DagMapRaw::new(Some(&mut head)),
            DagMapRaw::new(Some(&mut head)),
        ];
        let (mut line, mut genesis) = head.open(head.id()).unwrap().mainline().unwrap();
        DagMapRaw::fold(&line, &mut genesis).unwrap();
        let id = children[0].id();
        let edge = genesis.register(genesis.meta().unwrap(), id).unwrap();
        if cut > 0 {
            let mut m = children[0].meta().unwrap();
            m.state = State::Child(Parent {
                map: genesis.id(),
                edge,
            });
            children[0].set_meta(m).unwrap();
        }
        if cut > 1 {
            head.reparent(&mut genesis).unwrap();
            DagMapRaw::mark(&mut line[..cut - 1], root.id()).unwrap();
        }
        for c in &children {
            assert_merged_view(c);
        }
        let recovered = head.prune().unwrap();
        assert_eq!(recovered.id(), root.id());
        assert!(mid.is_dead());
        assert_eq!(recovered.child_ids().len(), 2);
        for c in &children {
            assert_merged_view(c);
            assert!(recovered.child_id(c).is_some());
        }
    }
}

thread_local! {
    static CLEAR_STEPS_LEFT: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
}

pub(super) fn after_clear_step() {
    CLEAR_STEPS_LEFT.with(|steps| {
        if let Some(left) = steps.get() {
            steps.set(left.checked_sub(1));
            assert!(left > 0, "interrupted consumed-node cleanup");
        }
    });
}

#[test]
fn prune_cleanup_survives_repeated_interruptions() {
    use std::panic::{AssertUnwindSafe, catch_unwind};

    for already_marked in [false, true] {
        for cut in 0..8 {
            let mut ancestors = vec![DagMapRaw::new(None)];
            for i in 1..5u8 {
                let mut node = DagMapRaw::new(ancestors.last_mut());
                node.insert([i], [i]);
                ancestors.push(node);
            }
            let mut head = ancestors.pop().unwrap();
            let mut survivor = DagMapRaw::new(Some(&mut head));
            survivor.insert("survivor", "value");
            if already_marked {
                prepare_marked_clear(&mut head);
            }
            let head_id = head.save_meta().unwrap();
            head.namespace().try_sync_wal().unwrap();

            // Interrupt normal cleanup or its retry after each data or
            // registry clear, then restore the consumed head.
            CLEAR_STEPS_LEFT.with(|steps| steps.set(Some(cut)));
            let interrupted = catch_unwind(AssertUnwindSafe(|| head.prune()));
            CLEAR_STEPS_LEFT.with(|steps| steps.set(None));
            assert!(interrupted.is_err(), "cleanup cut {cut} was not reached");
            ancestors[0].namespace().try_sync_wal().unwrap();

            if cut < 4 {
                // No discovery edge may disappear during the data pass.
                for node in &ancestors {
                    assert!(!node.no_children());
                }
            } else {
                // Once registry removal starts, even a different shard's
                // early unlink cannot strand any user data.
                for node in &ancestors[1..] {
                    assert!(node.store.range(DATA..END).next().is_none());
                    assert!(matches!(
                        node.meta().unwrap().state,
                        State::Clearing { .. }
                    ));
                }
            }

            let recovered = DagMapRaw::from_meta(head_id).unwrap().prune().unwrap();
            assert_eq!(recovered.instance_id(), ancestors[0].instance_id());
            for i in 1..5u8 {
                assert_eq!(recovered.get([i]), Some(vec![i]));
                assert_eq!(survivor.get([i]), Some(vec![i]));
            }
            assert_eq!(
                survivor.get("survivor").as_deref(),
                Some(b"value".as_slice())
            );
            for node in &ancestors[1..] {
                assert!(node.is_dead(), "cut {cut} stranded an intermediate node");
                assert!(node.no_children());
            }
            let head = DagMapRaw::from_meta(head_id).unwrap();
            assert!(head.is_dead());
            assert!(head.no_children());
            assert_eq!(recovered.child_ids().len(), 1);
        }
    }
}

#[test]
fn registry_entries_cannot_destroy_foreign_nodes_or_live_roots() {
    let mut root = DagMapRaw::new(None);
    root.insert("root", "v");
    let mut a = DagMapRaw::new(Some(&mut root));
    let b = DagMapRaw::new(Some(&mut root));
    let mut foreign = DagMapRaw::new(None);
    foreign.insert("foreign", "v");
    for (id, e) in [(root.id(), 11), (b.id(), 12), (foreign.id(), 13)] {
        a.store.insert(edge_key(e), id.to_le_bytes());
    }
    a.destroy();
    assert_eq!(root.get("root"), Some(b"v".to_vec()));
    assert_eq!(foreign.get("foreign"), Some(b"v".to_vec()));
    assert_eq!(b.get("root"), Some(b"v".to_vec()));
}

#[test]
fn is_dead_recognizes_tombstoned_entries() {
    // `remove()` writes an empty-value tombstone rather than physically
    // deleting the entry (see `insert`'s doc comment on the tombstone
    // convention), so `is_dead()` must not be fooled by a backing store
    // that still has iterable (but empty) entries.
    let mut node = DagMapRaw::new(None);
    assert!(node.is_dead());

    node.insert("only", "v");
    assert!(!node.is_dead());
    assert_eq!(node.get("only").unwrap().as_slice(), b"v");

    node.remove("only");
    assert!(node.get("only").is_none());
    // The tombstone left `node.data` non-empty (one empty-value entry),
    // but the node has no live data, parent, or children.
    assert!(node.is_dead());

    // Multiple keys, only some removed: still not dead.
    node.insert("a", "va");
    node.insert("b", "vb");
    node.remove("a");
    assert!(!node.is_dead());
    node.remove("b");
    assert!(node.is_dead());
}

#[test]
fn is_dead_reads_one_committed_snapshot() {
    use std::sync::mpsc;

    let mut writer = DagMapRaw::new(None);
    writer.insert(b"only", b"value");
    let reader = DagMapRaw::from_meta(writer.save_meta().unwrap()).unwrap();
    assert!(!reader.is_dead());

    let (entered_tx, entered_rx) = mpsc::channel();
    let (resume_tx, resume_rx) = mpsc::channel();
    let handle = std::thread::spawn(move || {
        AFTER_CHILDREN_CHECK.with(|slot| {
            *slot.borrow_mut() = Some(Box::new(move || {
                entered_tx.send(()).unwrap();
                resume_rx.recv().unwrap();
            }));
        });
        let dead = reader.is_dead();
        AFTER_CHILDREN_CHECK.with(|slot| slot.borrow_mut().take());
        dead
    });
    entered_rx.recv().unwrap();
    // Every committed state the reader's snapshot can describe has either a
    // live value or a child; the writer's interleaving is invisible to it.
    let mut child = DagMapRaw::new(Some(&mut writer));
    child.insert(b"child", b"value");
    writer.remove(b"only");
    resume_tx.send(()).unwrap();
    assert!(!handle.join().unwrap());

    let mut dead = DagMapRaw::new(None);
    assert!(dead.is_dead());
    dead.insert(b"gone", b"value");
    assert!(!dead.is_dead());
    dead.remove(b"gone");
    assert!(dead.is_dead());
}

#[test]
fn is_dead_checks_the_owner_edge_of_a_clearing_node() {
    let mut root = DagMapRaw::new(None);
    let mut mid = DagMapRaw::new(Some(&mut root));
    let mut head = DagMapRaw::new(Some(&mut mid));
    let mid_owner = mid.meta().unwrap().state.owner().unwrap();
    let head_owner = head.meta().unwrap().state.owner().unwrap();

    // Both nodes are clearing. `mid` still owns its discovery edge to `head`
    // until `mid` wipes its edges, so `head` is not dead even though it has
    // no local values or children of its own.
    let mut mid_meta = mid.meta().unwrap();
    mid_meta.state = State::Clearing {
        owner: Some(mid_owner),
        genesis: root.id(),
    };
    mid.set_meta(mid_meta).unwrap();
    let mut head_meta = head.meta().unwrap();
    head_meta.state = State::Clearing {
        owner: Some(head_owner),
        genesis: root.id(),
    };
    head.set_meta(head_meta).unwrap();
    assert!(mid.child_id(&head).is_some());
    assert!(
        !head.is_dead(),
        "a clearing node linked from a clearing owner is not dead"
    );

    let original_meta = mid.store.get(META).unwrap();
    let original_edge = mid.store.get(edge_key(head_owner.edge)).unwrap();
    mid.store.remove(META);
    assert!(
        head.is_dead(),
        "a missing owner header must not authenticate the edge"
    );
    mid.store.insert(edge_key(head_owner.edge), [0xff]);
    assert!(
        head.is_dead(),
        "an unauthenticated edge must not be decoded"
    );
    mid.store.insert(edge_key(head_owner.edge), &original_edge);
    mid.store.insert(META, &original_meta);
    let mut foreign = mid.meta().unwrap();
    foreign.magic = [0; 8];
    mid.store
        .insert(META, postcard::to_allocvec(&foreign).unwrap());
    assert!(
        head.is_dead(),
        "foreign owner magic must not authenticate the edge"
    );
    foreign = postcard::from_bytes(&original_meta).unwrap();
    foreign.dag_id = head.dag_id.wrapping_add(1);
    mid.store
        .insert(META, postcard::to_allocvec(&foreign).unwrap());
    assert!(
        head.is_dead(),
        "foreign DAG ID must not authenticate the edge"
    );
    mid.store.insert(edge_key(head_owner.edge), [0xff]);
    assert!(head.is_dead(), "a foreign owner edge must not be decoded");
    mid.store.insert(edge_key(head_owner.edge), &original_edge);
    mid.store.insert(META, [0xff]);
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| head.is_dead()))
            .is_err()
    );
    mid.store.insert(META, &original_meta);

    // While `mid` is destroying, its remaining edge still links `head` and
    // recovery follows it, so `head` stays live until that edge is gone.
    let mut mid_meta = mid.meta().unwrap();
    mid_meta.state = State::Destroying(Some(mid_owner));
    mid.set_meta(mid_meta).unwrap();
    assert!(mid.child_id(&head).is_some());
    assert!(
        !head.is_dead(),
        "a clearing node linked from a destroying owner is not dead"
    );

    // Finishing the destroy removes the edge; then `head` is dead.
    mid.destroy();
    assert!(mid.child_id(&head).is_none());
    assert!(head.is_dead(), "an unlinked clearing node is dead");
}

#[test]
fn get_mut_tombstone_edit_during_panic_does_not_abort() {
    use std::panic::{AssertUnwindSafe, catch_unwind};

    let mut d = DagMapRaw::new(None);
    d.insert("k", "v");
    // Before the fix, the guard's tombstone assert fired while unwinding:
    // a second panic, i.e. a process abort.
    let r = catch_unwind(AssertUnwindSafe(|| {
        let mut g = d.get_mut("k").unwrap();
        g.clear();
        panic!("interrupted edit");
    }));
    assert!(r.is_err());
    assert_eq!(d.get("k").unwrap().as_slice(), b"v");
}
#[test]
fn clone_prune_preserves_original_graph() {
    let mut root = DagMapRaw::new(None);
    root.insert(b"inherited", b"root");
    let mut head = DagMapRaw::new(Some(&mut root));
    head.insert(b"head", b"value");
    let mut child = DagMapRaw::new(Some(&mut head));
    child.insert(b"child", b"value");
    let child_id = head.child_id(&child).unwrap();

    let copy = head.clone();
    assert_ne!(copy.instance_id(), head.instance_id());
    assert_eq!(copy.namespace().id(), head.namespace().id());
    assert_eq!(copy.get(b"inherited"), Some(b"root".to_vec()));
    assert_eq!(copy.child_ids(), vec![child_id.clone()]);
    let (e, id) = copy.links().next().unwrap();
    let copied_child = copy.owned(e, id).unwrap();
    assert_ne!(copied_child.instance_id(), child.instance_id());

    let mut copied_root = copy.prune().unwrap();
    assert_ne!(copied_root.instance_id(), root.instance_id());
    assert_eq!(copied_child.get(b"head"), Some(b"value".to_vec()));
    assert_eq!(copied_child.get(b"child"), Some(b"value".to_vec()));
    assert_eq!(head.get(b"head"), Some(b"value".to_vec()));
    assert_eq!(child.get(b"child"), Some(b"value".to_vec()));
    assert!(root.child_id(&head).is_some());

    copied_root.destroy();
    assert!(copied_child.is_dead());
    assert_eq!(child.get(b"child"), Some(b"value".to_vec()));
    assert_eq!(child.get(b"inherited"), Some(b"root".to_vec()));
}

#[test]
fn clone_remaps_prune_recovery_markers() {
    let mut root = DagMapRaw::new(None);
    let mut head = DagMapRaw::new(Some(&mut root));
    head.insert(b"key", b"value");
    let bytes = postcard::to_allocvec(&head).unwrap();
    let original_root = head.prune().unwrap();
    let consumed: DagMapRaw = postcard::from_bytes(&bytes).unwrap();

    let copied_root = consumed.clone().prune().unwrap();
    assert_ne!(copied_root.instance_id(), original_root.instance_id());
    assert_eq!(copied_root.get(b"key"), Some(b"value".to_vec()));
    assert_eq!(original_root.get(b"key"), Some(b"value".to_vec()));
}

fn dag_wal_phase(dir: &Path, stage: &str, action: &str) {
    vsdb_configure(VsdbOptions::new(dir)).unwrap();
    if stage == "register" {
        let handles = dir.join("registered-child");
        if action == "seed" {
            let mut parent = DagMapRaw::new(None);
            let sequence = parent.meta().unwrap().next_edge_id;
            let reader = parent.store.reader();
            let before = reader.read_view();
            let child = DagMapRaw::new(Some(&mut parent));
            let previous: NodeMeta =
                postcard::from_bytes(&before.get(META).unwrap()).unwrap();
            assert_eq!(previous.next_edge_id, sequence);
            assert!(!before.contains_key(edge_key(sequence)));
            assert_eq!(parent.meta().unwrap().next_edge_id, sequence + 1);
            assert_eq!(parent.edge_target(sequence), Some(child.id()));
            assert_eq!(
                child.meta().unwrap().state.owner(),
                Some(Parent {
                    map: parent.id(),
                    edge: sequence
                })
            );
            let saved = (
                parent.save_meta().unwrap(),
                child.save_meta().unwrap(),
                sequence,
            );
            fs::write(handles, postcard::to_allocvec(&saved).unwrap()).unwrap();
            parent.namespace().try_sync_wal().unwrap();
            process::exit(0);
        }
        let (parent, child, edge): (InstanceId, InstanceId, u64) =
            postcard::from_bytes(&fs::read(handles).unwrap()).unwrap();
        let mut parent = DagMapRaw::from_meta(parent).unwrap();
        let child = DagMapRaw::from_meta(child).unwrap();
        assert_eq!(parent.child_id(&child), Some(token(edge)));
        assert_eq!(parent.meta().unwrap().next_edge_id, edge + 1);
        let next = DagMapRaw::new(Some(&mut parent));
        assert_eq!(parent.child_id(&next), Some(token(edge + 1)));
        assert_eq!(parent.child_id(&child), Some(token(edge)));
        return;
    }
    let handles_path = dir.join("dag-wal-handles");
    if action == "seed" {
        let ns = Namespace::create_with(NamespaceOpts {
            path: None,
            shards: 4,
            mem_budget_mb: Some(64),
        })
        .unwrap();
        let (genesis, intermediate, mut head) = ns.scope(build_prune_fixture);
        let mut survivor = DagMapRaw::new(Some(&mut head));
        survivor.insert("survivor", "value");
        let mut unrelated = MapxRaw::new_in(&ns);
        unrelated.insert(b"unrelated", b"preserved");
        let ids = [
            genesis.save_meta().unwrap(),
            intermediate.save_meta().unwrap(),
            head.save_meta().unwrap(),
            survivor.save_meta().unwrap(),
            unrelated.save_meta().unwrap(),
        ];
        fs::write(&handles_path, postcard::to_allocvec(&ids).unwrap()).unwrap();
        ns.try_sync_wal().unwrap();
        let before = ns.shard_properties("stats.flushes_completed");
        assert!(before.iter().all(Option::is_some));

        if stage == "destroy" {
            // Exercise the production prune and destroy paths, including
            // durable range tombstones, without flushing unrelated data.
            let mut merged = head.prune().unwrap();
            merged.destroy();
            ns.try_sync_wal().unwrap();
        } else {
            let (mut line, mut root) = head.mainline().unwrap();
            DagMapRaw::fold(&line, &mut root).unwrap();
            if stage != "merge" {
                line[0].reparent(&mut root).unwrap();
            }
            if matches!(stage, "marker" | "clear") {
                DagMapRaw::mark(&mut line, root.id()).unwrap();
            }
            if stage == "clear" {
                DagMapRaw::clear_line(&mut line, &mut root).unwrap();
            }
            root.store.try_sync_wal().unwrap();
        }
        assert_eq!(ns.shard_properties("stats.flushes_completed"), before);
        // Deliberately skip destructors and their engine flushes. This
        // tests process-exit recovery after fences, not physical power loss.
        process::exit(0);
    }

    let ids: [InstanceId; 5] =
        postcard::from_bytes(&fs::read(handles_path).unwrap()).unwrap();
    let genesis = DagMapRaw::from_meta(ids[0]).unwrap();
    let intermediate = DagMapRaw::from_meta(ids[1]).unwrap();
    let head = DagMapRaw::from_meta(ids[2]).unwrap();
    let survivor = DagMapRaw::from_meta(ids[3]).unwrap();
    let unrelated = MapxRaw::from_meta(ids[4]).unwrap();
    let ns = genesis.namespace();
    let before = ns.shard_properties("stats.flushes_completed");
    assert_eq!(unrelated.get(b"unrelated").unwrap(), b"preserved");
    if stage == "destroy" {
        for node in [&genesis, &intermediate, &head, &survivor] {
            assert!(node.is_dead());
            assert!(node.get("k0").is_none());
            assert!(node.get("survivor").is_none());
        }
    } else {
        assert_merged_view(&genesis);
        assert_merged_view(&survivor);
        assert_eq!(survivor.get("survivor").unwrap(), b"value");
        let recovered = head.prune().unwrap();
        assert_eq!(recovered.instance_id(), genesis.instance_id());
        assert_merged_view(&recovered);
        assert_merged_view(&survivor);
        assert!(intermediate.is_dead());
        assert!(DagMapRaw::from_meta(ids[2]).unwrap().is_dead());
        assert_eq!(recovered.child_ids().len(), 1);
    }
    assert_eq!(ns.shard_properties("stats.flushes_completed"), before);
}

#[test]
fn dag_wal_barriers_survive_process_exit_without_table_flush() {
    if let Ok(action) = env::var("VSDB_DAG_WAL_PHASE") {
        dag_wal_phase(
            Path::new(&env::var_os("VSDB_DAG_WAL_DIR").unwrap()),
            &env::var("VSDB_DAG_WAL_STAGE").unwrap(),
            &action,
        );
        return;
    }
    for stage in [
        "register", "merge", "reparent", "marker", "clear", "destroy",
    ] {
        let dir =
            env::temp_dir().join(format!("vsdb-dag-wal-{}", rand::random::<u128>()));
        for action in ["seed", "recover"] {
            let result = Command::new(env::current_exe().unwrap())
                .args([
                    "--exact",
                    "dagmap::raw::test::dag_wal_barriers_survive_process_exit_without_table_flush",
                    "--nocapture",
                ])
                .env("VSDB_BASE_DIR", &dir)
                .env("VSDB_DAG_WAL_PHASE", action)
                .env("VSDB_DAG_WAL_STAGE", stage)
                .env("VSDB_DAG_WAL_DIR", &dir)
                .output()
                .unwrap();
            assert!(result.status.success(), "{stage}/{action}: {result:?}");
        }
        fs::remove_dir_all(dir).unwrap();
    }
}

#[test]
fn typed_graph_copy_is_independent_across_namespaces() {
    let mut root = crate::DagMap::<String, ()>::new(None);
    let key = "key".to_string();
    root.insert(&key, &());
    let mut child = crate::DagMap::new(Some(&mut root));
    assert_eq!(child.get(&key), Some(()));
    child.remove(&key);
    let ns = crate::Namespace::create().unwrap();
    let mut copy = root.clone_in(&ns).unwrap();
    assert_eq!(copy.namespace().id(), ns.id());
    assert_eq!(copy.child_ids(), root.child_ids());
    copy.destroy();
    assert_eq!(root.get(&key), Some(()));
    assert_eq!(child.get(&key), None);
    let restored =
        crate::DagMap::<String, ()>::from_meta(root.save_meta().unwrap()).unwrap();
    assert!(restored.is_the_same_instance(&root));
    assert!(crate::DagMap::<u64, ()>::from_meta(root.instance_id()).is_err());
}

#[test]
fn clearing_retry_removes_duplicate_discovery_edges() {
    let (mut root, mid, mut head) = build_prune_fixture();
    let survivor = DagMapRaw::new(Some(&mut head));
    prepare_marked_clear(&mut head);
    root.store.insert(edge_key(987), mid.id().to_le_bytes());
    let recovered = head.prune().unwrap();
    assert!(mid.is_dead());
    assert_eq!(
        recovered.child_ids(),
        [recovered.child_id(&survivor).unwrap()]
    );
}

#[test]
fn intermediate_marker_reclaims_marked_descendants_and_preserves_retry_target() {
    let (root, mut mid, mut head) = build_prune_fixture();
    let survivor = DagMapRaw::new(Some(&mut head));
    prepare_marked_clear(&mut head);
    assert_eq!(mid.open(mid.id()).unwrap().prune().unwrap().id(), root.id());
    assert!(head.is_dead());
    assert_merged_view(&survivor);
    mid.destroy();
    assert_eq!(head.prune().unwrap().id(), root.id());
}

#[test]
fn get_mut_and_update_reject_consumed_clearing_nodes() {
    let (_root, _mid, mut head) = build_prune_fixture();
    prepare_marked_clear(&mut head);
    let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = head.get_mut("head_only");
    }));
    assert!(res.is_err());

    let mut typed_root = crate::DagMap::<String, u64>::new(None);
    let mut typed_head = crate::DagMap::new(Some(&mut typed_root));
    let key = "k".to_string();
    typed_head.insert(&key, &1);
    let frame: Vec<u8> =
        crate::common::load_instance_meta(typed_head.save_meta().unwrap()).unwrap();
    let mut raw_head = DagMapRaw::from_frame(
        crate::common::parse_prefix_handle::<crate::DagMap<String, u64>>(&frame)
            .unwrap(),
    )
    .unwrap();
    let mut meta = raw_head.meta().unwrap();
    meta.state = State::Clearing {
        owner: meta.state.owner(),
        genesis: typed_root.instance_id().map_id,
    };
    raw_head.set_meta(meta).unwrap();
    let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = typed_head.update(&key, |v| *v = 2);
    }));
    assert!(res.is_err());
}

thread_local! {
    static FAIL_PRUNE_PUBLICATION: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

pub(super) fn before_prune_publication() -> Result<()> {
    if FAIL_PRUNE_PUBLICATION.with(|flag| flag.replace(false)) {
        return Err(
            std::io::Error::other("injected DAG prune publication failure").into(),
        );
    }
    Ok(())
}

#[test]
fn prune_returns_publication_error_and_can_resume() {
    let mut root = DagMapRaw::new(None);
    let mut head = DagMapRaw::new(Some(&mut root));
    head.insert(b"edited", b"value");
    let saved = head.save_meta().unwrap();

    FAIL_PRUNE_PUBLICATION.with(|flag| flag.set(true));
    assert!(matches!(head.prune(), Err(VsdbError::Io(_))));
    let head = DagMapRaw::from_meta(saved).unwrap();
    assert!(root.child_id(&head).is_some());
    let merged = head.prune().unwrap();
    assert_eq!(merged.get(b"edited").as_deref(), Some(b"value".as_slice()));
    assert!(merged.child_ids().is_empty());
}

#[test]
fn failed_prune_publication_folds_nothing_and_keeps_the_line_live() {
    // Pruning an ancestor after the failure keeps the head's children.
    let (root, mut mid, mut head) = build_prune_fixture();
    let mut survivor = DagMapRaw::new(Some(&mut head));
    survivor.insert("survivor", "value");
    let saved = head.save_meta().unwrap();
    FAIL_PRUNE_PUBLICATION.with(|flag| flag.set(true));
    assert!(matches!(head.prune(), Err(VsdbError::Io(_))));
    assert_eq!(root.get("k1"), None);
    assert_eq!(root.get("k2"), None);
    let head = DagMapRaw::from_meta(saved).unwrap();
    assert!(head.child_id(&survivor).is_some());
    assert_merged_view(&survivor);
    mid.insert("late", "edit");
    let merged = mid.open(mid.id()).unwrap().prune().unwrap();
    assert_eq!(merged.id(), root.id());
    assert_eq!(merged.get("k1").as_deref(), Some(b"v1".as_slice()));
    assert_eq!(merged.get("late").as_deref(), Some(b"edit".as_slice()));
    assert!(merged.child_id(&head).is_some());
    assert_merged_view(&survivor);
    assert_eq!(survivor.get("late").as_deref(), Some(b"edit".as_slice()));
    assert_eq!(
        survivor.get("survivor").as_deref(),
        Some(b"value".as_slice())
    );

    // The documented retry folds edits made to the line after the failure.
    let (root, mut mid, mut head) = build_prune_fixture();
    let survivor = DagMapRaw::new(Some(&mut head));
    let saved = head.save_meta().unwrap();
    FAIL_PRUNE_PUBLICATION.with(|flag| flag.set(true));
    assert!(head.prune().is_err());
    mid.insert("late", "edit");
    let merged = DagMapRaw::from_meta(saved).unwrap().prune().unwrap();
    assert_eq!(merged.id(), root.id());
    assert_merged_view(&merged);
    assert_merged_view(&survivor);
    assert_eq!(merged.get("late").as_deref(), Some(b"edit".as_slice()));
    assert!(mid.is_dead());
}

#[test]
fn partial_markers_left_by_earlier_releases_keep_later_ancestor_edits() {
    for enter_at_head in [true, false] {
        let (root, mut mid, mut head) = build_prune_fixture();
        let survivor = DagMapRaw::new(Some(&mut head));
        {
            // Earlier releases published the fold, the reparented children
            // and each marker separately. This prune stopped after the head.
            let (mut line, mut genesis) =
                head.open(head.id()).unwrap().mainline().unwrap();
            DagMapRaw::fold(&line, &mut genesis).unwrap();
            line[0].reparent(&mut genesis).unwrap();
            DagMapRaw::mark(&mut line[..1], root.id()).unwrap();
        }
        mid.insert("late", "edit");
        let mut late = DagMapRaw::new(Some(&mut mid));
        late.insert("own", "value");
        let recovered = if enter_at_head {
            head.prune().unwrap()
        } else {
            mid.open(mid.id()).unwrap().prune().unwrap()
        };
        assert_eq!(recovered.id(), root.id());
        assert_merged_view(&recovered);
        assert_merged_view(&survivor);
        assert_eq!(recovered.get("late").as_deref(), Some(b"edit".as_slice()));
        assert!(recovered.child_id(&late).is_some());
        assert_eq!(late.get("own").as_deref(), Some(b"value".as_slice()));
        assert_eq!(late.get("k0").as_deref(), Some(b"v0".as_slice()));
        assert!(mid.is_dead());
    }

    // Entering at an intermediate marked node on a 3-node line (`n1` unmarked,
    // `n2` and `n3` marked) must finish from `n3` rather than clobbering `n3`
    // with stale `n1`/`n2` rows and wiping `n3`'s local data.
    let mut root = DagMapRaw::new(None);
    let mut n1 = DagMapRaw::new(Some(&mut root));
    n1.insert("k", "stale");
    n1.insert("gone", "zombie");
    let mut n2 = DagMapRaw::new(Some(&mut n1));
    let mut n3 = DagMapRaw::new(Some(&mut n2));
    n3.insert("k", "fresh");
    n3.remove("gone");
    let mut survivor = DagMapRaw::new(Some(&mut n3));
    survivor.insert("survivor", "ok");
    {
        let (mut line, mut genesis) = n3.open(n3.id()).unwrap().mainline().unwrap();
        DagMapRaw::fold(&line, &mut genesis).unwrap();
        line[0].reparent(&mut genesis).unwrap();
        DagMapRaw::mark(&mut line[..2], root.id()).unwrap();
    }
    n1.insert("late_n1", "kept");
    let merged = n2.open(n2.id()).unwrap().prune().unwrap();
    assert_eq!(merged.id(), root.id());
    assert_eq!(merged.get("k").as_deref(), Some(b"fresh".as_slice()));
    assert_eq!(merged.get("gone"), None);
    assert_eq!(merged.get("late_n1").as_deref(), Some(b"kept".as_slice()));
    assert_eq!(survivor.get("k").as_deref(), Some(b"fresh".as_slice()));
    assert_eq!(survivor.get("survivor").as_deref(), Some(b"ok".as_slice()));
    assert!(n1.is_dead() && n2.is_dead() && n3.is_dead());
}

#[test]
fn ancestor_prune_resumes_an_unmarked_prune_left_by_earlier_releases() {
    let (root, mid, mut head) = build_prune_fixture();
    let mut survivor = DagMapRaw::new(Some(&mut head));
    survivor.insert("survivor", "value");
    {
        // Earlier releases published the fold and each reparented child
        // before writing any clearing marker.
        let (line, mut genesis) = head.open(head.id()).unwrap().mainline().unwrap();
        DagMapRaw::fold(&line, &mut genesis).unwrap();
        line[0].reparent(&mut genesis).unwrap();
    }
    assert_merged_view(&survivor);
    let recovered = mid.open(mid.id()).unwrap().prune().unwrap();
    assert_eq!(recovered.id(), root.id());
    assert_merged_view(&recovered);
    assert_merged_view(&survivor);
    assert_eq!(
        survivor.get("survivor").as_deref(),
        Some(b"value".as_slice())
    );
    assert!(recovered.child_id(&survivor).is_some());
    assert!(mid.is_dead());
    assert!(head.is_dead());
}

#[test]
fn ancestor_prune_keeps_children_added_after_an_unmarked_interruption() {
    let (root, mut mid, mut head) = build_prune_fixture();
    let mut survivor = DagMapRaw::new(Some(&mut head));
    survivor.insert("survivor", "value");
    {
        // Earlier releases published the fold and each reparented child
        // before writing any clearing marker.
        let (line, mut genesis) = head.open(head.id()).unwrap().mainline().unwrap();
        DagMapRaw::fold(&line, &mut genesis).unwrap();
        line[0].reparent(&mut genesis).unwrap();
    }
    // The selected node is still live, so the application may add a child to
    // it before finishing the interrupted prune.
    let mut late = DagMapRaw::new(Some(&mut mid));
    late.insert(b"late", b"kept");

    let recovered = mid.open(mid.id()).unwrap().prune().unwrap();
    assert_eq!(recovered.id(), root.id());
    assert!(
        !late.is_dead(),
        "the selected head's live child was destroyed"
    );
    assert_eq!(late.get(b"late").as_deref(), Some(b"kept".as_slice()));
    assert!(recovered.child_id(&late).is_some());
    assert!(recovered.child_id(&survivor).is_some());
    assert_merged_view(&recovered);
}

#[test]
fn ancestor_prune_recovers_a_registered_child_with_its_old_owner() {
    let (root, mid, mut head) = build_prune_fixture();
    let survivor = DagMapRaw::new(Some(&mut head));
    let (line, mut genesis) = head.open(head.id()).unwrap().mainline().unwrap();
    // An earlier release folded the line and registered an edge on genesis
    // before updating the child's owner. Stop between those writes.
    DagMapRaw::fold(&line, &mut genesis).unwrap();
    let edge = genesis
        .register(genesis.meta().unwrap(), survivor.id())
        .unwrap();
    genesis.namespace().try_sync_wal().unwrap();
    assert!(genesis.child_id(&survivor).is_none());

    let recovered = mid.prune().unwrap();
    assert_eq!(recovered.id(), root.id());
    assert_merged_view(&recovered);
    assert_merged_view(&survivor);
    assert_eq!(recovered.child_id(&survivor), Some(token(edge)));
    assert!(head.is_dead());
}

#[test]
fn partial_markers_and_intermediate_destroy_preserve_merged_state_and_retry() {
    // Case 1: interrupted mark pass left `head` in State::Clearing while `mid`
    // remained State::Child. Calling `mid.prune()` must finish clearing `[mid, head]`
    // without destroying `survivor` or re-folding stale `mid` values over `root`.
    let (root, mid, mut head) = build_prune_fixture();
    let mut survivor = DagMapRaw::new(Some(&mut head));
    survivor.insert("survivor", "value");
    {
        let (mut line, mut genesis) = head.open(head.id()).unwrap().mainline().unwrap();
        DagMapRaw::fold(&line, &mut genesis).unwrap();
        line[0].reparent(&mut genesis).unwrap();
        DagMapRaw::mark(&mut line[..1], root.id()).unwrap();
    }
    let recovered = mid.open(mid.id()).unwrap().prune().unwrap();
    assert_eq!(recovered.id(), root.id());
    assert_merged_view(&recovered);
    assert_merged_view(&survivor);
    assert_eq!(
        survivor.get("survivor").as_deref(),
        Some(b"value".as_slice())
    );
    assert!(mid.is_dead());
    assert!(head.is_dead());
    assert_eq!(head.prune().unwrap().id(), root.id());

    // Case 2: `mid.destroy()` before `clear_line()` must wipe `mid` and `head`
    // data/edges without erasing `head`'s State::Clearing retry target.
    let (root2, mut mid2, mut head2) = build_prune_fixture();
    let survivor2 = DagMapRaw::new(Some(&mut head2));
    prepare_marked_clear(&mut head2);
    mid2.destroy();
    assert!(mid2.is_dead());
    assert!(head2.is_dead());
    let recovered2 = head2.prune().unwrap();
    assert_eq!(recovered2.id(), root2.id());
    assert_merged_view(&recovered2);
    assert_merged_view(&survivor2);

    // Case 3: `mid.destroy()` interrupted right after setting `State::Destroying`
    // (before `finish_destroy` wipes `mid`'s edge to `head`) must still allow a
    // `Clearing` `head` to recover `genesis` via `prune()`.
    let (root3, mut mid3, mut head3) = build_prune_fixture();
    let survivor3 = DagMapRaw::new(Some(&mut head3));
    prepare_marked_clear(&mut head3);
    let mut mid3_meta = mid3.meta().unwrap();
    mid3_meta.state = State::Destroying(mid3_meta.state.owner());
    mid3.set_meta(mid3_meta).unwrap();
    let recovered3 = head3.open(head3.id()).unwrap().prune().unwrap();
    assert_eq!(recovered3.id(), root3.id());
    assert_merged_view(&recovered3);
    assert_merged_view(&survivor3);
    // `mid3` is still destroying and its edge to `head3` remains, so
    // recovery can still follow it and `head3` is not dead yet.
    assert!(mid3.child_id(&head3).is_some());
    assert!(!head3.is_dead(), "a linked clearing node is not dead");
    mid3.destroy();
    assert!(mid3.child_id(&head3).is_none());
    assert!(head3.is_dead(), "an unlinked clearing node is dead");
}

#[test]
fn fallible_dagmap_operations_propagate_corrupt_rows_and_storage_errors() {
    let mut root = DagMapRaw::new(None);
    let mut head = DagMapRaw::new(Some(&mut root));
    let head_id = head.save_meta().unwrap();

    // A storage failure reading node metadata is returned as is and leaves
    // the DAG untouched.
    let dst = Namespace::create().unwrap();
    let dst_id = dst.id();
    let retry = DagMapRaw::from_meta(head_id).unwrap();
    FAIL_META_READ.with(|target| target.set(Some(head.id())));
    let cloned = head.clone_in(&dst);
    let pruned = retry.prune();
    FAIL_META_READ.with(|target| target.set(None));
    assert!(matches!(cloned, Err(VsdbError::Io(_))));
    assert!(matches!(pruned, Err(VsdbError::Io(_))));
    assert!(root.child_id(&head).is_some());

    // Malformed data row tag (neither [0] nor [1, ..]) returns Corrupt on prune.
    head.store.insert([2, b'k'], [9, b'v']);
    assert!(matches!(head.prune(), Err(VsdbError::Corrupt { .. })));

    // Malformed edge value width returns Corrupt on prune and clone_in.
    let mut head = DagMapRaw::from_meta(head_id).unwrap();
    head.store.remove([2, b'k']);
    head.store.insert(edge_key(77), [1, 2, 3]);
    assert!(matches!(
        head.clone_in(&dst),
        Err(VsdbError::Corrupt { .. })
    ));
    assert!(matches!(head.prune(), Err(VsdbError::Corrupt { .. })));
    drop(dst);
    Namespace::close_by_id(dst_id).unwrap();
    Namespace::destroy(dst_id).unwrap();
}

thread_local! {
    static FAIL_META_READ: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
    static AFTER_CHILD_LOOKUP: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
    static AFTER_CHILDREN_CHECK: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

pub(super) fn before_meta_read(id: u64) -> Result<()> {
    if FAIL_META_READ.with(|target| target.get() == Some(id)) {
        return Err(std::io::Error::other("injected DAG metadata read failure").into());
    }
    Ok(())
}

/// Pauses a read between its local child lookup and the next lineage read.
pub(super) fn after_child_lookup() {
    if let Some(hook) = AFTER_CHILD_LOOKUP.with(|slot| slot.borrow_mut().take()) {
        hook();
    }
}

/// Pauses `is_dead` after its child-edge check, before its value scan.
pub(super) fn after_children_check() {
    if let Some(hook) = AFTER_CHILDREN_CHECK.with(|slot| slot.borrow_mut().take()) {
        hook();
    }
}

#[test]
fn get_reads_the_lineage_from_one_snapshot() {
    use std::sync::mpsc;

    let mut root = DagMapRaw::new(None);
    root.insert(b"k", b"old");
    let mut child = DagMapRaw::new(Some(&mut root));
    let reader = DagMapRaw::from_meta(child.save_meta().unwrap()).unwrap();
    assert_eq!(reader.get(b"k").as_deref(), Some(b"old".as_slice()));

    let (entered_tx, entered_rx) = mpsc::channel();
    let (resume_tx, resume_rx) = mpsc::channel();
    let handle = std::thread::spawn(move || {
        AFTER_CHILD_LOOKUP.with(|slot| {
            *slot.borrow_mut() = Some(Box::new(move || {
                entered_tx.send(()).unwrap();
                resume_rx.recv().unwrap();
            }));
        });
        let result = reader.get(b"k");
        AFTER_CHILD_LOOKUP.with(|slot| slot.borrow_mut().take());
        result
    });

    entered_rx.recv().unwrap();
    // The child gains a local override while the inherited parent row is
    // tombstoned. The key is visible in every committed state, so a lookup
    // pinned before either commit must still return the inherited value.
    child.insert(b"k", b"new");
    root.remove(b"k");
    resume_tx.send(()).unwrap();

    assert_eq!(handle.join().unwrap().as_deref(), Some(b"old".as_slice()));
    assert_eq!(child.get(b"k").as_deref(), Some(b"new".as_slice()));
    assert_eq!(root.get(b"k"), None);
}

#[test]
fn get_ends_at_an_ancestor_prefix_outside_the_issued_range() {
    const ROLE: &str = "VSDB_DAG_REJECTED_ANCESTOR_ROLE";
    const DIR: &str = "VSDB_DAG_REJECTED_ANCESTOR_DIR";
    if let Some(role) = env::var_os(ROLE) {
        let dir = PathBuf::from(env::var_os(DIR).unwrap());
        vsdb_configure(VsdbOptions::new(&dir)).unwrap();
        if role == "seed" {
            let mut child = DagMapRaw::new(None);
            let child_id = child.id();
            // Place the root later in the same shard so the child's
            // ancestor read crosses prefixes on one snapshot.
            let mut root = loop {
                let candidate = DagMapRaw::new(None);
                if candidate.id() % 16 == child_id % 16 {
                    break candidate;
                }
            };
            root.insert(b"k", b"v");
            let mut meta = root.meta().unwrap();
            let edge = meta.next_edge_id;
            meta.next_edge_id += 1;
            root.set_meta(meta).unwrap();
            root.store.insert(edge_key(edge), child_id.to_le_bytes());
            child.dag_id = root.dag_id;
            child
                .set_meta(NodeMeta::new(
                    root.dag_id,
                    State::Child(Parent {
                        map: root.id(),
                        edge,
                    }),
                ))
                .unwrap();
            child.save_meta().unwrap();
            root.save_meta().unwrap();
            fs::write(
                dir.join("ids"),
                postcard::to_allocvec(&(child_id, root.id())).unwrap(),
            )
            .unwrap();
            child.namespace().try_sync_wal().unwrap();
            process::exit(0);
        }
        let (child_id, root_id): (u64, u64) =
            postcard::from_bytes(&fs::read(dir.join("ids")).unwrap()).unwrap();
        assert!(DagMapRaw::from_meta(root_id).is_err());
        let child = DagMapRaw::from_meta(child_id).unwrap();
        assert_eq!(child.get(b"k"), None);
        return;
    }

    let dir = env::temp_dir().join(format!(
        "vsdb-dag-rejected-ancestor-{}",
        rand::random::<u128>()
    ));
    fs::create_dir_all(&dir).unwrap();
    let run = |role: &str| {
        Command::new(env::current_exe().unwrap())
            .args([
                "--exact",
                "dagmap::raw::test::get_ends_at_an_ancestor_prefix_outside_the_issued_range",
                "--nocapture",
            ])
            .env(ROLE, role)
            .env(DIR, &dir)
            .output()
            .unwrap()
    };
    let seed = run("seed");
    assert!(
        seed.status.success(),
        "seed stdout:\n{}\nseed stderr:\n{}",
        String::from_utf8_lossy(&seed.stdout),
        String::from_utf8_lossy(&seed.stderr)
    );
    let (_, root_id): (u64, u64) =
        postcard::from_bytes(&fs::read(dir.join("ids")).unwrap()).unwrap();
    fs::write(
        dir.join("__SYSTEM__/__prefix_ceiling__"),
        root_id.to_le_bytes(),
    )
    .unwrap();
    let recovered = run("recover");
    assert!(
        recovered.status.success(),
        "recover stdout:\n{}\nrecover stderr:\n{}",
        String::from_utf8_lossy(&recovered.stdout),
        String::from_utf8_lossy(&recovered.stderr)
    );
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn stale_edges_to_a_foreign_header_or_unissued_prefix_can_be_removed() {
    let ns = Namespace::create_with(NamespaceOpts {
        shards: 1,
        ..Default::default()
    })
    .unwrap();
    let id = ns.id();
    {
        let mut root = DagMapRaw::new_in(&ns, None);
        let foreign = crate::VerMap::<u64, u64>::new_in(&ns);
        let branch = foreign.main_branch();
        for target in [foreign.instance_id().map_id, 0] {
            root.register(root.meta().unwrap(), target).unwrap();
        }
        assert!(root.clone_in(&ns).unwrap().no_children());
        root.prune_children_include(&root.child_ids());
        assert!(root.no_children());
        assert_eq!(foreign.main_branch(), branch);
    }
    ns.close().unwrap();
    Namespace::destroy(id).unwrap();
}

#[test]
fn damaged_metadata_is_not_treated_as_an_absent_node() {
    use std::panic::{AssertUnwindSafe, catch_unwind};

    let mut root = DagMapRaw::new(None);
    root.insert("k", "from-root");
    let mut child = DagMapRaw::new(Some(&mut root));
    child.insert("local", "from-child");
    let grandchild = DagMapRaw::new(Some(&mut child));
    let token = root.child_id(&child).expect("child is registered");
    assert_eq!(
        grandchild.get("k").as_deref(),
        Some(b"from-root".as_slice())
    );

    // A truncated metadata row is damage, not a foreign node.
    child.store.insert(META, [0xff]);
    assert!(
        catch_unwind(AssertUnwindSafe(|| grandchild.get("k"))).is_err(),
        "undecodable ancestor metadata hid an inherited value"
    );
    assert!(
        catch_unwind(AssertUnwindSafe(|| root.child_id(&child))).is_err(),
        "undecodable child metadata looked unowned"
    );
    let edges = root.try_links().unwrap();
    assert!(
        catch_unwind(AssertUnwindSafe(|| {
            root.prune_children_include(&[token]);
        }))
        .is_err(),
        "prune treated undecodable metadata as a stale edge"
    );
    assert_eq!(
        root.try_links().unwrap(),
        edges,
        "failed prune unlinked a child whose metadata did not decode"
    );

    // Identity mismatch still ends a fallback read. Extra trailing bytes do not.
    let mut root = DagMapRaw::new(None);
    root.insert("k", "from-root");
    let mut child = DagMapRaw::new(Some(&mut root));
    let grandchild = DagMapRaw::new(Some(&mut child));
    let original = child.meta().unwrap();
    let mut foreign = original;
    foreign.magic = *b"NOTDAG01";
    child.set_meta(foreign).unwrap();
    assert!(grandchild.get("k").is_none());

    let mut bytes = original.bytes();
    bytes.push(0);
    child.store.insert(META, bytes);
    assert!(
        catch_unwind(AssertUnwindSafe(|| grandchild.get("k"))).is_err(),
        "trailing metadata bytes were treated as failed authentication"
    );
}

#[test]
fn fallback_reads_treat_metadata_storage_failures_as_fatal() {
    use std::panic::{AssertUnwindSafe, catch_unwind};

    let mut root = DagMapRaw::new(None);
    root.insert("k", "v");
    let mut child = DagMapRaw::new(Some(&mut root));
    let grandchild = DagMapRaw::new(Some(&mut child));
    assert_eq!(grandchild.get("k").as_deref(), Some(b"v".as_slice()));

    FAIL_META_READ.with(|target| target.set(Some(root.id())));
    let read = catch_unwind(AssertUnwindSafe(|| grandchild.get("k")));
    FAIL_META_READ.with(|target| target.set(Some(child.id())));
    let token = catch_unwind(AssertUnwindSafe(|| root.child_id(&child)));
    FAIL_META_READ.with(|target| target.set(None));
    assert!(
        read.is_err(),
        "an unreadable ancestor was reported as absent"
    );
    assert!(
        token.is_err(),
        "an unreadable child was reported as unowned"
    );

    assert_eq!(grandchild.get("k").as_deref(), Some(b"v".as_slice()));
    assert!(root.child_id(&child).is_some());
}

#[test]
fn prune_above_destroying_child_does_not_skip_head_or_fail_on_legacy_descendant() {
    // Case A: partial legacy mark below an interrupted destroy on an intermediate node.
    // Once `n2.destroy()` has committed State::Destroying, `n1.prune()` must finish
    // destroying `n2`'s subtree and prune `n1` cleanly (matching a completed `n2.destroy()`
    // followed by `n1.prune()`), rather than skipping `n1` via `n3`.
    let mut root = DagMapRaw::new(None);
    let mut n1 = DagMapRaw::new(Some(&mut root));
    let mut n2 = DagMapRaw::new(Some(&mut n1));
    let mut n3 = DagMapRaw::new(Some(&mut n2));
    n3.insert("k", "v3");
    let survivor = DagMapRaw::new(Some(&mut n3));
    {
        let (mut line, mut genesis) = n3.open(n3.id()).unwrap().mainline().unwrap();
        DagMapRaw::fold(&line, &mut genesis).unwrap();
        line[0].reparent(&mut genesis).unwrap();
        DagMapRaw::mark(&mut line[..1], root.id()).unwrap();
    }
    n1.insert("late", "kept");
    let mut late_child = DagMapRaw::new(Some(&mut n1));
    late_child.insert("own", "ok");
    let mut n2_meta = n2.meta().unwrap();
    n2_meta.state = State::Destroying(n2_meta.state.owner());
    n2.set_meta(n2_meta).unwrap();

    let merged = n1.open(n1.id()).unwrap().prune().unwrap();
    assert_eq!(merged.get("late").as_deref(), Some(b"kept".as_slice()));
    assert_eq!(late_child.get("own").as_deref(), Some(b"ok".as_slice()));
    assert_eq!(late_child.get("late").as_deref(), Some(b"kept".as_slice()));
    assert!(merged.child_id(&late_child).is_some());
    assert!(n1.is_dead());
    assert!(n2.is_dead());
    assert!(n3.is_dead());
    assert!(survivor.is_dead());
    assert!(merged.child_id(&n1).is_none());

    // Case B: unmarked legacy fold+reparent below a Destroying child.
    // Without stopping at State::Destroying, `inspect_below_head` redirects to `n3`,
    // whose `mainline()` fails with `Corrupt("mainline does not reach a live root")`.
    let mut root = DagMapRaw::new(None);
    let mut n1 = DagMapRaw::new(Some(&mut root));
    let mut n2 = DagMapRaw::new(Some(&mut n1));
    let mut n3 = DagMapRaw::new(Some(&mut n2));
    n3.insert("k", "v3");
    let survivor = DagMapRaw::new(Some(&mut n3));
    {
        let (line, mut genesis) = n3.open(n3.id()).unwrap().mainline().unwrap();
        DagMapRaw::fold(&line, &mut genesis).unwrap();
        line[0].reparent(&mut genesis).unwrap();
    }
    n1.insert("late", "kept");
    let mut late_child = DagMapRaw::new(Some(&mut n1));
    late_child.insert("own", "ok");
    let mut n2_meta = n2.meta().unwrap();
    n2_meta.state = State::Destroying(n2_meta.state.owner());
    n2.set_meta(n2_meta).unwrap();

    let merged = n1.open(n1.id()).unwrap().prune().unwrap();
    assert_eq!(merged.get("late").as_deref(), Some(b"kept".as_slice()));
    assert_eq!(late_child.get("own").as_deref(), Some(b"ok".as_slice()));
    assert!(merged.child_id(&late_child).is_some());
    assert!(n1.is_dead());
    assert!(n2.is_dead());
    assert!(n3.is_dead());
    assert!(survivor.is_dead());
    assert!(merged.child_id(&n1).is_none());
}

thread_local! {
    static FAIL_DESTROY_FINALIZE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

pub(super) fn before_destroy_target_finalize() -> Result<()> {
    if FAIL_DESTROY_FINALIZE.with(|flag| flag.replace(false)) {
        return Err(
            std::io::Error::other("injected DAG destroy finalize failure").into(),
        );
    }
    Ok(())
}

#[test]
fn destroy_subtree_never_unlinks_parent_before_wiping_edges_and_marking_destroyed() {
    // Retry via parent and retry via target must both converge with zero
    // window where `parent` is unlinked while `target` still has edges or
    // remains in `State::Destroying`.
    for retry_via_parent in [true, false] {
        let mut root = DagMapRaw::new(None);
        root.insert("r", "0");
        let mut target = DagMapRaw::new(Some(&mut root));
        target.insert("t", "1");
        let mut leaf = DagMapRaw::new(Some(&mut target));
        leaf.insert("l", "2");
        let target_token = root.child_id(&target).expect("target linked to root");

        FAIL_DESTROY_FINALIZE.with(|flag| flag.set(true));
        assert!(matches!(target.destroy_subtree(), Err(VsdbError::Io(_))));

        // At the phase boundary before finalization:
        // - leaf is already Destroyed and childless;
        // - target's EDGE..DATA are already wiped (no_children());
        // - root STILL links to target so a retry from root can find it!
        assert!(leaf.is_dead() && leaf.no_children());
        assert!(
            target.no_children(),
            "target retained EDGE rows at destroy finalize boundary"
        );
        assert_eq!(
            root.child_id(&target),
            Some(target_token.clone()),
            "parent unlinked target before target transitioned atomically to State::Destroyed"
        );
        assert!(matches!(
            target.meta().unwrap().state,
            State::Destroying(Some(_))
        ));
        assert!(
            !target.is_dead(),
            "a destroying target is still linked from its parent"
        );

        if retry_via_parent {
            root.prune_children_include(&[target_token]);
        } else {
            target.destroy();
        }
        assert!(root.child_id(&target).is_none());
        assert!(root.no_children());
        assert_eq!(target.meta().unwrap().state, State::Destroyed);
        assert!(target.no_children());
        assert!(target.is_dead());
        assert_eq!(root.get("r").as_deref(), Some(b"0".as_slice()));
    }

    // Preserving `State::Clearing` across an interrupted destroy: wiping
    // edges and unlinking `parent` must never overwrite `Clearing` with
    // `Destroyed`, so a subsequent `prune()` still recovers `genesis`.
    let (root, mut mid, mut head) = build_prune_fixture();
    let survivor = DagMapRaw::new(Some(&mut head));
    prepare_marked_clear(&mut head);
    FAIL_DESTROY_FINALIZE.with(|flag| flag.set(true));
    assert!(matches!(mid.destroy_subtree(), Err(VsdbError::Io(_))));
    assert!(mid.no_children());
    assert!(root.child_id(&mid).is_some());
    assert!(matches!(mid.meta().unwrap().state, State::Clearing { .. }));
    assert!(
        !mid.is_dead(),
        "a clearing node still linked from its parent is not dead"
    );
    mid.destroy();
    assert!(root.child_id(&mid).is_none());
    assert!(matches!(mid.meta().unwrap().state, State::Clearing { .. }));
    assert!(mid.is_dead());
    assert!(head.is_dead());
    let recovered = head.prune().unwrap();
    assert_eq!(recovered.id(), root.id());
    assert_merged_view(&recovered);
    assert_merged_view(&survivor);

    // Unowned root and already-unlinked retry still transition cleanly to
    // `State::Destroyed`.
    let mut solo = DagMapRaw::new(None);
    solo.insert("k", "v");
    FAIL_DESTROY_FINALIZE.with(|flag| flag.set(true));
    assert!(matches!(solo.destroy_subtree(), Err(VsdbError::Io(_))));
    assert!(matches!(
        solo.meta().unwrap().state,
        State::Destroying(None)
    ));
    solo.destroy();
    assert_eq!(solo.meta().unwrap().state, State::Destroyed);
    assert!(solo.is_dead());

    let mut parent = DagMapRaw::new(None);
    let mut child = DagMapRaw::new(Some(&mut parent));
    let owner = child.meta().unwrap().state.owner().unwrap();
    parent.unlink(owner.edge).unwrap();
    child.destroy();
    assert_eq!(child.meta().unwrap().state, State::Destroyed);
    assert!(child.is_dead());
}

#[test]
fn intermediate_marked_resume_clears_edges_bottom_up_across_every_cut() {
    use std::panic::{AssertUnwindSafe, catch_unwind};

    for cut in 0..8 {
        let mut root = DagMapRaw::new(None);
        root.insert("k0", "v0");
        let mut n1 = DagMapRaw::new(Some(&mut root));
        n1.insert("k1", "v1");
        let mut n2 = DagMapRaw::new(Some(&mut n1));
        n2.insert("k2", "v2");
        let mut n3 = DagMapRaw::new(Some(&mut n2));
        n3.insert("k3", "v3");
        let mut n4 = DagMapRaw::new(Some(&mut n3));
        n4.insert("k4", "v4");
        let mut survivor = DagMapRaw::new(Some(&mut n4));
        survivor.insert("survivor", "ok");

        // Mark all 4 consumed nodes (n1..=n4) while keeping their DATA and
        // discovery EDGE rows intact, simulating a crash right after fold_and_mark.
        prepare_marked_clear(&mut n4);

        // Resume from intermediate marked node `n2`, cutting clear_line at `cut`.
        let n2_resume = n2.open(n2.id()).unwrap();
        CLEAR_STEPS_LEFT.with(|steps| steps.set(Some(cut)));
        let interrupted = catch_unwind(AssertUnwindSafe(|| n2_resume.prune()));
        CLEAR_STEPS_LEFT.with(|steps| steps.set(None));
        assert!(interrupted.is_err(), "cut {cut} was not reached");

        // Retry from `n2`: every consumed node (including deeper marked
        // descendants `n3` and `n4`) must converge to dead and childless.
        let recovered = n2.open(n2.id()).unwrap().prune().unwrap();
        assert_eq!(recovered.id(), root.id());
        for (label, node) in [("n1", &n1), ("n2", &n2), ("n3", &n3), ("n4", &n4)] {
            assert!(
                node.no_children(),
                "cut {cut}: {label} retained stale discovery edges after retry"
            );
            assert!(
                node.is_dead(),
                "cut {cut}: {label} was not dead after retry"
            );
            assert!(
                node.store.range(DATA..END).next().is_none(),
                "cut {cut}: {label} retained data rows after retry"
            );
        }
        assert_eq!(
            recovered.child_ids(),
            [recovered.child_id(&survivor).unwrap()]
        );
        for (k, v) in [
            ("k0", b"v0".as_slice()),
            ("k1", b"v1".as_slice()),
            ("k2", b"v2".as_slice()),
            ("k3", b"v3".as_slice()),
            ("k4", b"v4".as_slice()),
        ] {
            assert_eq!(recovered.get(k).as_deref(), Some(v));
            assert_eq!(survivor.get(k).as_deref(), Some(v));
        }
        assert_eq!(survivor.get("survivor").as_deref(), Some(b"ok".as_slice()));
    }
}

#[test]
fn intermediate_marked_resume_handles_deep_chain_without_stack_overflow() {
    let depth = 1_500usize;
    let mut nodes = Vec::with_capacity(depth + 1);
    nodes.push(DagMapRaw::new(None));
    nodes[0].insert("base", "0");
    for i in 1..=depth {
        let mut child = DagMapRaw::new(nodes.last_mut());
        if i % 500 == 0 {
            child.insert(format!("k{i}"), format!("v{i}"));
        }
        nodes.push(child);
    }
    let head = nodes.last_mut().unwrap();
    let survivor = DagMapRaw::new(Some(head));
    prepare_marked_clear(head);

    let mid = nodes[depth / 2].open(nodes[depth / 2].id()).unwrap();
    let recovered = mid.prune().unwrap();
    assert_eq!(recovered.id(), nodes[0].id());
    assert_eq!(
        recovered.child_ids(),
        [recovered.child_id(&survivor).unwrap()]
    );
    assert!(nodes[1].is_dead() && nodes[1].no_children());
    assert!(nodes[depth / 2].is_dead() && nodes[depth / 2].no_children());
    assert!(nodes[depth].is_dead() && nodes[depth].no_children());
    assert_eq!(recovered.get("k1500").as_deref(), Some(b"v1500".as_slice()));
}

#[test]
fn clone_in_propagates_os_randomness_failure_before_copying() {
    let mut root = DagMapRaw::new(None);
    root.insert(b"k", b"v");
    let ns = Namespace::create().unwrap();
    let id = ns.id();
    {
        let _fail = crate::common::inject_os_randomness_failure();
        assert!(matches!(root.clone_in(&ns), Err(VsdbError::Io(_))));
    }
    let copy = root.clone_in(&ns).unwrap();
    assert_eq!(copy.get(b"k").as_deref(), Some(b"v".as_slice()));
    drop(copy);
    ns.close().unwrap();
    Namespace::destroy(id).unwrap();
}

#[test]
fn persisted_state_tags_are_frozen() {
    let cases = [
        (State::Root, vec![0u8]),
        (State::Child(Parent { map: 7, edge: 9 }), vec![1, 7, 9]),
        (
            State::Clearing {
                owner: Some(Parent { map: 1, edge: 2 }),
                genesis: 3,
            },
            vec![2, 1, 1, 2, 3],
        ),
        (
            State::Clearing {
                owner: None,
                genesis: 0,
            },
            vec![2, 0, 0],
        ),
        (
            State::Destroying(Some(Parent { map: 4, edge: 5 })),
            vec![3, 1, 4, 5],
        ),
        (State::Destroying(None), vec![3, 0]),
        (State::Destroyed, vec![4]),
    ];
    for (state, bytes) in cases {
        assert_eq!(postcard::to_allocvec(&state).unwrap(), bytes);
        assert_eq!(postcard::from_bytes::<State>(&bytes).unwrap(), state);
    }
    assert!(postcard::from_bytes::<State>(&[5]).is_err());

    let frozen = [b"VSDAGN01".as_slice(), &[7, 3, 1, 1, 2]].concat();
    let meta: NodeMeta = postcard::from_bytes(&frozen).unwrap();
    assert_eq!(meta.magic, MAGIC);
    assert_eq!(meta.dag_id, 7);
    assert_eq!(meta.next_edge_id, 3);
    assert_eq!(meta.state, State::Child(Parent { map: 1, edge: 2 }));
    assert_eq!(postcard::to_allocvec(&meta).unwrap(), frozen);
}

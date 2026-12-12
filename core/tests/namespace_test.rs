//! Namespace lifecycle integration tests.
//!
//! One `#[test]` only: every test in this FILE would share the
//! process-global default engine, registry, and base-dir freeze, so
//! sub-scenarios run sequentially inside one body (same pattern as the
//! other integration tests).

#[path = "../../tools/dev/scratch.rs"]
mod scratch;

use std::{
    fs,
    path::{Path, PathBuf},
};
use vsdb_core::{
    DEFAULT_NS_ID, InstanceId, Namespace, NamespaceOpts, basic::mapx_raw::MapxRaw,
};

#[test]
fn namespace_lifecycle() {
    let dir = scratch::database_dir();
    vsdb_core::vsdb_configure(vsdb_core::VsdbOptions::new(&dir)).unwrap();

    // ---- default namespace: fixed id, zero ceremony ----
    let d = Namespace::default_ns();
    assert_eq!(d.id(), DEFAULT_NS_ID);
    let mut m0 = MapxRaw::new();
    m0.insert(b"k", b"default");
    assert_eq!(m0.namespace().id(), DEFAULT_NS_ID);
    assert_eq!(m0.instance_id().ns, None);

    // ---- anonymous placement group ----
    let ns = Namespace::create().unwrap();
    assert_ne!(ns.id(), DEFAULT_NS_ID);
    assert!(ns.path().starts_with(&dir));

    let mut m1 = MapxRaw::new_in(&ns);
    m1.insert(b"k", b"ns");
    assert_eq!(m1.namespace().id(), ns.id());
    assert_eq!(m1.instance_id().ns, Some(ns.id()));
    // Data paths are disjoint.
    assert_eq!(&m0.get(b"k").unwrap()[..], b"default");
    assert_eq!(&m1.get(b"k").unwrap()[..], b"ns");

    // Prefixes stay globally unique across namespaces.
    assert_ne!(m0.instance_id().map_id, m1.instance_id().map_id);

    // ---- scoped ambient placement (creation-time only) ----
    let (m2, m3_id) = ns.scope(|| {
        let mut a = MapxRaw::new(); // lands in `ns`
        a.insert(b"s", b"scoped");
        let b = MapxRaw::new_in(&Namespace::default_ns()); // explicit wins
        (a, b.namespace().id())
    });
    assert_eq!(m2.namespace().id(), ns.id());
    assert_eq!(m3_id, DEFAULT_NS_ID);
    // Outside the scope, new() reverts to the default namespace.
    assert_eq!(MapxRaw::new().namespace().id(), DEFAULT_NS_ID);
    // Nesting: innermost wins, unwound in order.
    let inner = Namespace::create().unwrap();
    ns.scope(|| {
        inner.scope(|| {
            assert_eq!(Namespace::current().id(), inner.id());
        });
        assert_eq!(Namespace::current().id(), ns.id());
    });

    // ---- co-location primitive ----
    let m4 = MapxRaw::new_in(&m2.namespace());
    assert_eq!(m4.namespace().id(), ns.id());

    // ---- serde round-trip carries the namespace ----
    let blob = postcard::to_allocvec(&m1).unwrap();
    let m1r: MapxRaw = postcard::from_bytes(&blob).unwrap();
    assert_eq!(m1r.namespace().id(), ns.id());
    assert_eq!(&m1r.get(b"k").unwrap()[..], b"ns");
    // The raw handle frame encodes namespace zero for the default namespace.
    let blob0 = postcard::to_allocvec(&m0).unwrap();
    let m0r: MapxRaw = postcard::from_bytes(&blob0).unwrap();
    assert_eq!(m0r.namespace().id(), DEFAULT_NS_ID);

    // ---- instance-meta round-trip, both address forms ----
    let id1 = m1.save_meta().unwrap();
    assert_eq!(id1, m1.instance_id());
    let m1m = MapxRaw::from_meta(id1).unwrap();
    assert_eq!(&m1m.get(b"k").unwrap()[..], b"ns");
    let id0 = m0.save_meta().unwrap();
    // A bare u64 is a complete default-ns address.
    let m0m = MapxRaw::from_meta(id0.map_id).unwrap();
    assert_eq!(&m0m.get(b"k").unwrap()[..], b"default");
    // InstanceId string round-trip.
    assert_eq!(id1.to_string().parse::<InstanceId>().unwrap(), id1);
    assert_eq!(id0.to_string().parse::<InstanceId>().unwrap(), id0);
    // "@0" is a non-canonical spelling of the default namespace: both
    // parsing and deserialization fold it to `ns: None`.
    let noncanon = format!("{}@0", id0.map_id).parse::<InstanceId>().unwrap();
    assert_eq!(noncanon, id0);
    assert_eq!(noncanon.ns, None);
    let wire = postcard::to_allocvec(&InstanceId {
        map_id: id0.map_id,
        ns: Some(DEFAULT_NS_ID),
    })
    .unwrap();
    let decoded: InstanceId = postcard::from_bytes(&wire).unwrap();
    assert_eq!(decoded, id0);

    // ---- cross-namespace deep copy (clone_in) ----
    // ns → default: the copy is a brand-new instance placed in the
    // target namespace, byte-identical in content, fully independent.
    let mut copy = m1.clone_in(&Namespace::default_ns()).unwrap();
    assert_eq!(copy.namespace().id(), DEFAULT_NS_ID);
    assert_eq!(copy.instance_id().ns, None);
    assert_eq!(&copy.get(b"k").unwrap()[..], b"ns");
    assert!(!copy.is_the_same_instance(&m1));
    copy.insert(b"copy-only", b"y");
    assert!(m1.get(b"copy-only").is_none()); // source untouched
    drop(copy);
    // Same-namespace clone_in ≡ Clone (co-located deep copy).
    let same = m1.clone_in(&m1.namespace()).unwrap();
    assert_eq!(same.namespace().id(), ns.id());
    assert_eq!(&same.get(b"k").unwrap()[..], b"ns");
    assert!(!same.is_the_same_instance(&m1));
    drop(same);
    // Crosses the 4096-pair chunk boundary (two batch commits).
    let mut big = MapxRaw::new_in(&ns);
    for i in 0..4100u16 {
        big.insert(i.to_be_bytes(), b"v");
    }
    let big_copy = big.clone_in(&Namespace::default_ns()).unwrap();
    assert_eq!(big_copy.iter().count(), 4100);
    assert_eq!(big_copy.namespace().id(), DEFAULT_NS_ID);
    drop((big, big_copy));
    // Crosses the 16 MiB per-chunk byte bound long before the 4096-pair
    // count bound (7 × 3 MiB values ⇒ two batch commits), so the clone
    // must flush by staged bytes and still copy every pair intact.
    let mut fat = MapxRaw::new_in(&ns);
    for i in 0..7u8 {
        fat.insert([i], vec![i; 3 * 1024 * 1024]);
    }
    let fat_copy = fat.clone_in(&Namespace::default_ns()).unwrap();
    assert_eq!(fat_copy.iter().count(), 7);
    for i in 0..7u8 {
        // Full-content check (not just length): a copy that preserved
        // sizes but corrupted bytes must fail here.
        assert!(
            fat_copy.get([i]).unwrap()[..] == vec![i; 3 * 1024 * 1024][..],
            "fat value {i} corrupted by clone_in"
        );
    }
    drop((fat, fat_copy));

    // ---- registry / admin tier ----
    let infos = Namespace::list().unwrap();
    assert!(infos.iter().any(|i| i.id == ns.id() && !i.pinned));
    // Ids are never reused and open() is idempotent.
    assert_eq!(Namespace::open(ns.id()).unwrap().id(), ns.id());
    assert_eq!(Namespace::open(DEFAULT_NS_ID).unwrap().id(), DEFAULT_NS_ID);
    assert!(Namespace::open(u64::MAX).is_err());

    // Open namespaces refuse destroy/relocate; unknown ids error.
    assert!(Namespace::destroy(ns.id()).is_err());
    assert!(Namespace::destroy(DEFAULT_NS_ID).is_err());
    assert!(Namespace::relocate(ns.id(), "/tmp/x").is_err());
    assert!(Namespace::destroy(u64::MAX).is_err());

    // Destroying a never-opened namespace reclaims its whole tree.
    // (Register one through a scope-free create in a helper process
    // model is overkill here: create, note the path, and destroy it
    // before ever writing through it — creation opens it, so simulate
    // the not-open state by using a fresh id from the registry.)
    let victim = Namespace::create_with(NamespaceOpts {
        shards: 1,
        ..Default::default()
    })
    .unwrap();
    let victim_id = victim.id();
    // Still open in this process ⇒ refused.
    assert!(Namespace::destroy(victim_id).is_err());

    // Explicit-path validation: overlapping the base dir is rejected.
    assert!(
        Namespace::create_with(NamespaceOpts {
            path: Some(dir.clone()),
            ..Default::default()
        })
        .is_err()
    );
    // Relative paths are rejected.
    assert!(
        Namespace::create_with(NamespaceOpts {
            path: Some(PathBuf::from("relative/dir")),
            ..Default::default()
        })
        .is_err()
    );

    // Failed-create, pre-registry path: a FILE at the root path fails
    // the adoptable check before anything is persisted.
    let blocker = dir.with_extension("blocker");
    fs::write(&blocker, b"x").unwrap();
    let before: Vec<_> = Namespace::list().unwrap().iter().map(|i| i.id).collect();
    assert!(
        Namespace::create_with(NamespaceOpts {
            path: Some(blocker.clone()),
            ..Default::default()
        })
        .is_err()
    );
    let after: Vec<_> = Namespace::list().unwrap().iter().map(|i| i.id).collect();
    assert_eq!(before, after);
    fs::remove_file(&blocker).ok();

    // Failed-create, POST-registry rollback path: the root passes
    // validation (absent, under a read-only parent) but the engine
    // open fails on create_dir_all — the just-persisted entry must be
    // rolled back, the root left clean, and the same path immediately
    // retryable once the obstacle is gone.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let ro_parent = dir.with_extension("ro_parent");
        fs::create_dir_all(&ro_parent).unwrap();
        fs::set_permissions(&ro_parent, fs::Permissions::from_mode(0o555)).unwrap();
        let target = ro_parent.join("ns_root");
        let before: Vec<_> = Namespace::list().unwrap().iter().map(|i| i.id).collect();
        let attempt = Namespace::create_with(NamespaceOpts {
            path: Some(target.clone()),
            shards: 1,
            ..Default::default()
        });
        if attempt.is_err() {
            // (Running as root would let the create succeed — only
            // assert the rollback contract when the failure occurred.)
            let after: Vec<_> =
                Namespace::list().unwrap().iter().map(|i| i.id).collect();
            assert_eq!(before, after, "failed create must roll back");
            assert!(!target.exists(), "root left clean");
            // Retry succeeds once the parent is writable again.
            fs::set_permissions(&ro_parent, fs::Permissions::from_mode(0o755)).unwrap();
            let retried = Namespace::create_with(NamespaceOpts {
                path: Some(target.clone()),
                shards: 1,
                ..Default::default()
            })
            .unwrap();
            assert_eq!(retried.path(), std::path::Path::new(&target));
        } else {
            fs::set_permissions(&ro_parent, fs::Permissions::from_mode(0o755)).unwrap();
        }
    }

    // Adopting an existing non-empty dir as an explicit root is refused
    // (foreign prefixes have unknown provenance; destroy would take the
    // dir's other contents with it).
    let occupied = dir.with_extension("occupied");
    fs::create_dir_all(occupied.join("stuff")).unwrap();
    assert!(
        Namespace::create_with(NamespaceOpts {
            path: Some(occupied.clone()),
            ..Default::default()
        })
        .is_err()
    );
    // An existing but EMPTY dir is fine (e.g. a fresh mount point).
    let empty_mnt = dir.with_extension("mnt");
    fs::create_dir_all(&empty_mnt).unwrap();
    let mnt_ns = Namespace::create_with(NamespaceOpts {
        path: Some(empty_mnt.clone()),
        shards: 1,
        ..Default::default()
    })
    .unwrap();
    assert_eq!(mnt_ns.path(), std::path::Path::new(&empty_mnt));
    // Paths containing `..` are rejected outright.
    assert!(
        Namespace::create_with(NamespaceOpts {
            path: Some(empty_mnt.join("../sneaky")),
            ..Default::default()
        })
        .is_err()
    );
    fs::remove_dir_all(&occupied).ok();

    // ---- cross-namespace handles coexist in one container ----
    let all: Vec<MapxRaw> = vec![m0, m1, m2, m4];
    let hits = all.iter().filter(|m| m.get(b"k").is_some()).count();
    assert_eq!(hits, 2);

    // ---- in-process close: the epoch-rotation loop ----
    // Two full epochs of create → fill → drop handles → close →
    // (reopen → close →) destroy, without a process restart.
    for epoch in 0..2u8 {
        let e = Namespace::create_with(NamespaceOpts {
            shards: 2,
            ..Default::default()
        })
        .unwrap();
        let eid = e.id();
        let epath = e.path().to_path_buf();
        let mut m = MapxRaw::new_in(&e);
        m.insert(b"epoch", [epoch]);
        let mid = m.save_meta().unwrap();

        // Refusal matrix: close never invalidates a live handle.
        assert!(Namespace::close_by_id(eid).is_err()); // `e` + `m` alive
        drop(m);
        assert!(Namespace::close_by_id(eid).is_err()); // `e` alive
        e.scope(|| {
            // The ambient-scope stack holds a clone too.
            assert!(Namespace::close_by_id(eid).is_err());
        });
        drop(e);

        // Every handle gone ⇒ full teardown (threads, fds, LOCKs).
        Namespace::close_by_id(eid).unwrap();
        assert!(Namespace::close_by_id(eid).is_err()); // not open anymore

        // LOCK files were released ⇒ in-process reopen works, and a
        // persisted InstanceId resolves exactly as after a restart.
        let m = MapxRaw::from_meta(mid).unwrap();
        assert_eq!(&m.get(b"epoch").unwrap()[..], [epoch]);
        drop(m);
        Namespace::close_by_id(eid).unwrap();

        // destroy composes with close: whole-directory reclaim, no restart.
        Namespace::destroy(eid).unwrap();
        assert!(!epath.exists());
        assert!(Namespace::open(eid).is_err()); // registry entry gone
    }
    // The default namespace is never closeable; unknown ids error.
    assert!(Namespace::close_by_id(DEFAULT_NS_ID).is_err());
    assert!(Namespace::close_by_id(u64::MAX).is_err());

    // ---- per-shard property passthrough + engine-level cache pool ----
    // A fresh namespace owns a private engine, so its telemetry is
    // fully isolated from every other test in this process.
    let t = Namespace::create_with(NamespaceOpts {
        shards: 2,
        ..Default::default()
    })
    .unwrap();
    let tid = t.id();
    let mut tm = MapxRaw::new_in(&t);
    // One map = one prefix = one shard; values sized so the shard's
    // SST spans many 16 KB blocks (only the first L0 block is pinned,
    // so cold reads of the rest must MISS, repeat reads must HIT).
    for i in 0..128u16 {
        tm.insert(i.to_be_bytes(), [7u8; 4096]);
    }
    // Push the rows into SSTs so reads exercise the block cache.
    t.flush();
    for _ in 0..2 {
        for i in 0..128u16 {
            assert!(tm.get(i.to_be_bytes()).is_some());
        }
    }
    // Shard-ordered readings, one per shard.
    let hits = t.shard_properties("stats.block_cache_hits");
    let misses = t.shard_properties("stats.block_cache_misses");
    assert_eq!(hits.len(), 2);
    assert_eq!(misses.len(), 2);
    let sum = |v: &[Option<String>]| -> u64 {
        v.iter()
            .map(|s| s.as_deref().unwrap().parse::<u64>().unwrap())
            .sum()
    };
    // First SST read misses, repeat reads hit — both counters moved.
    assert!(sum(&misses) >= 1, "expected at least one cache miss");
    assert!(sum(&hits) >= 1, "expected at least one cache hit");
    // The cache pool is engine-level: usage readings are pool totals
    // (plus per-shard pins) and must parse on every shard.
    let usage = t.shard_properties("block-cache-usage");
    assert!(
        usage
            .iter()
            .all(|s| s.as_deref().unwrap().parse::<u64>().is_ok())
    );
    // Unknown names yield None per shard, never a panic.
    assert_eq!(t.shard_properties("no-such-property"), vec![None, None]);
    drop(tm);
    drop(t);
    Namespace::close_by_id(tid).unwrap();
    Namespace::destroy(tid).unwrap();

    // ---- consuming close: Namespace::close(self) ----
    // Refusal returns the handle for continued use.
    let expect_refused = |r: std::result::Result<
        (),
        (Option<Namespace>, vsdb_core::VsdbError),
    >| match r {
        Err((Some(h), _)) => h,
        _ => panic!("close must be refused and hand the handle back"),
    };
    let c = Namespace::create_with(NamespaceOpts {
        shards: 1,
        ..Default::default()
    })
    .unwrap();
    let cid = c.id();
    // Another `Namespace` clone blocks the consuming form.
    let extra = c.clone();
    let c = expect_refused(c.close());
    assert_eq!(c.id(), cid);
    drop(extra);
    // A collection handle blocks it too — and the returned handle
    // stays fully usable.
    let mut cm = MapxRaw::new_in(&c);
    cm.insert(b"c", b"v");
    let c = expect_refused(c.close());
    assert_eq!(MapxRaw::new_in(&c).namespace().id(), cid);
    drop(cm);
    // Sole handle ⇒ consumed and fully closed; the id-addressed form
    // then sees a not-open namespace.
    c.close().unwrap();
    assert!(Namespace::close_by_id(cid).is_err());
    // Restart-equivalent reopen, then reclaim.
    let re = Namespace::open(cid).unwrap();
    re.close().unwrap();
    Namespace::destroy(cid).unwrap();
    // The default namespace refuses the consuming form, handle back.
    let d = expect_refused(Namespace::default_ns().close());
    assert_eq!(d.id(), DEFAULT_NS_ID);

    // Both destroyed namespaces left no registry entry behind.
    let registered: Vec<_> = Namespace::list()
        .unwrap()
        .into_iter()
        .map(|info| info.id)
        .collect();
    assert!(!registered.contains(&tid));
    assert!(!registered.contains(&cid));

    // ---- relocate refuses an unpopulated target ----
    // (write → close → relocate-to-empty-dir must FAIL: repointing the
    // registry at a dir without the dataset would silently orphan the
    // real data; after physically moving the tree, relocate succeeds
    // and the data is reachable at the new root.)
    let r = Namespace::create_with(NamespaceOpts {
        shards: 2,
        ..Default::default()
    })
    .unwrap();
    let rid = r.id();
    let old_root = r.path().to_path_buf();
    let mut rm = MapxRaw::new_in(&r);
    rm.insert(b"moved", b"yes");
    let rmid = rm.save_meta().unwrap();
    drop((rm, r));
    Namespace::close_by_id(rid).unwrap();

    let new_root = dir.with_extension("relocated");
    fs::create_dir_all(&new_root).unwrap();
    // Empty target: refused (the data has not been moved).
    assert!(Namespace::relocate(rid, &new_root).is_err());
    // Bare skeleton (marker + empty shard dirs, no engine anchors —
    // e.g. a provisioning script "prepared" the volume, or a copy was
    // interrupted before any shard content landed): still refused.
    fs::create_dir_all(new_root.join("__SYSTEM__")).unwrap();
    fs::write(new_root.join("__SYSTEM__/.shards_ready"), "18").unwrap();
    fs::create_dir_all(new_root.join("mmdb/shard_00")).unwrap();
    fs::create_dir_all(new_root.join("mmdb/shard_01")).unwrap();
    assert!(Namespace::relocate(rid, &new_root).is_err());
    // Move the tree for real, then relocate: accepted.
    fs::remove_dir_all(&new_root).unwrap();
    fs::rename(&old_root, &new_root).unwrap();
    // Crash-window simulation: the registry still points at the old path.
    // An established namespace must fail instead of recreating it empty.
    assert!(Namespace::open(rid).is_err());
    assert!(!old_root.exists());
    fs::create_dir_all(new_root.join("mmdb/shard_02")).unwrap();
    fs::write(new_root.join("mmdb/shard_02/CURRENT"), "MANIFEST-000001").unwrap();
    assert!(Namespace::relocate(rid, &new_root).is_err());
    fs::remove_dir_all(new_root.join("mmdb/shard_02")).unwrap();
    let header = new_root.join("__SYSTEM__/engine_header");
    let valid = fs::read(&header).unwrap();
    let mut wrong = valid.clone();
    wrong[24..32].copy_from_slice(&(rid + 1).to_le_bytes());
    fs::write(&header, wrong).unwrap();
    assert!(Namespace::relocate(rid, &new_root).is_err());
    fs::write(header, valid).unwrap();
    Namespace::relocate(rid, &new_root).unwrap();
    let rm = MapxRaw::from_meta(rmid).unwrap();
    assert_eq!(&rm.get(b"moved").unwrap()[..], b"yes");
    drop(rm);
    Namespace::close_by_id(rid).unwrap();
    Namespace::destroy(rid).unwrap();
    assert!(!new_root.exists());

    // Relocate verifies universe and namespace identity even for complete targets.
    let p = Namespace::create_with(NamespaceOpts {
        shards: 2,
        ..Default::default()
    })
    .unwrap();
    let pid = p.id();
    let p_old = p.path().to_path_buf();
    let mut pm = MapxRaw::new_in(&p);
    pm.insert(b"k", b"v");
    let pmid = pm.save_meta().unwrap();
    drop((pm, p));
    Namespace::close_by_id(pid).unwrap();

    let p_relocated = dir.with_extension("pending_relocated");
    let p_missing = dir.with_extension("pending_missing");
    fs::rename(&p_old, &p_relocated).unwrap();
    Namespace::relocate(pid, &p_relocated).unwrap();

    fs::rename(&p_relocated, &p_missing).unwrap();
    assert!(Namespace::open(pid).is_err());
    assert!(!p_relocated.exists());

    fs::rename(&p_missing, &p_relocated).unwrap();
    let pm = MapxRaw::from_meta(pmid).unwrap();
    assert_eq!(&pm.get(b"k").unwrap()[..], b"v");
    drop(pm);
    Namespace::close_by_id(pid).unwrap();
    Namespace::destroy(pid).unwrap();

    verify_retired_namespace_backup_preserved();
    #[cfg(unix)]
    verify_failed_create_on_uncreatable_root_clears_pending_record();

    fs::remove_dir_all(&dir).ok();
    // Sibling scratch dirs created by the sub-scenarios above.
    fs::remove_dir_all(dir.with_extension("mnt")).ok();
    fs::remove_dir_all(dir.with_extension("ro_parent")).ok();
}

fn copy_tree_snapshot(src: &Path, dst: &Path) -> Vec<(PathBuf, Vec<u8>)> {
    let mut files = Vec::new();
    let mut dirs = vec![PathBuf::new()];
    while let Some(rel) = dirs.pop() {
        fs::create_dir_all(dst.join(&rel)).unwrap();
        let mut entries: Vec<_> = fs::read_dir(src.join(&rel))
            .unwrap()
            .map(|e| e.unwrap())
            .collect();
        entries.sort_by_key(|e| e.file_name());
        for entry in entries {
            let child = rel.join(entry.file_name());
            if entry.file_type().unwrap().is_dir() {
                dirs.push(child);
            } else {
                let bytes = fs::read(entry.path()).unwrap();
                fs::write(dst.join(&child), &bytes).unwrap();
                files.push((child, bytes));
            }
        }
    }
    files.sort_by(|a, b| a.0.cmp(&b.0));
    files
}

fn snapshot_tree(root: &Path) -> Vec<(PathBuf, Vec<u8>)> {
    let mut files = Vec::new();
    let mut dirs = vec![PathBuf::new()];
    while let Some(rel) = dirs.pop() {
        for entry in fs::read_dir(root.join(&rel)).unwrap() {
            let entry = entry.unwrap();
            let child = rel.join(entry.file_name());
            if entry.file_type().unwrap().is_dir() {
                dirs.push(child);
            } else {
                files.push((child, fs::read(entry.path()).unwrap()));
            }
        }
    }
    files.sort_by(|a, b| a.0.cmp(&b.0));
    files
}

fn verify_retired_namespace_backup_preserved() {
    let scratch = std::env::temp_dir()
        .join(format!("vsdb_retired_backup_{}", rand::random::<u128>()));
    let explicit = scratch.join("origin");
    let backup = scratch.join("backup");
    let restored_origin = scratch.join("restored_origin");
    fs::create_dir_all(&scratch).unwrap();

    let ns = Namespace::create_with(NamespaceOpts {
        path: Some(explicit.clone()),
        shards: 2,
        mem_budget_mb: Some(16),
    })
    .unwrap();
    let id = ns.id();
    let mut map = MapxRaw::new_in(&ns);
    for i in 0..32u32 {
        map.insert(i.to_be_bytes(), [i as u8; 256]);
    }
    let _ = map.save_meta().unwrap();
    ns.flush();
    drop(map);
    ns.close().unwrap();

    fs::write(explicit.join("operator-backup-note.txt"), b"do-not-delete").unwrap();
    fs::write(
        explicit.join("mmdb/shard_00/sidecar.bin"),
        b"shard-sidecar-bytes",
    )
    .unwrap();

    let expected_backup = copy_tree_snapshot(&explicit, &backup);
    let expected_origin = copy_tree_snapshot(&explicit, &restored_origin);
    assert!(
        expected_backup
            .iter()
            .any(|(p, _)| p.extension().is_some_and(|e| e == "sst")),
        "expected flushed SST files in backup snapshot"
    );

    Namespace::destroy(id).unwrap();
    assert!(!explicit.exists());

    // Passing the backup directory as a new explicit root must fail and
    // preserve every shard file and application sidecar byte for byte.
    assert!(
        Namespace::create_with(NamespaceOpts {
            path: Some(backup.clone()),
            shards: 2,
            mem_budget_mb: Some(16),
        })
        .is_err()
    );
    assert_eq!(snapshot_tree(&backup), expected_backup);

    // Even if the backup is placed back at the retired namespace's original
    // explicit path, creation must reject it without deleting any file.
    fs::rename(&restored_origin, &explicit).unwrap();
    assert!(
        Namespace::create_with(NamespaceOpts {
            path: Some(explicit.clone()),
            shards: 2,
            mem_budget_mb: Some(16),
        })
        .is_err()
    );
    assert_eq!(snapshot_tree(&explicit), expected_origin);

    fs::remove_dir_all(&scratch).unwrap();
}

#[cfg(unix)]
fn verify_failed_create_on_uncreatable_root_clears_pending_record() {
    use std::os::unix::fs::PermissionsExt;

    // Makes the parent writable again even if an assertion fails.
    struct Writable(PathBuf);
    impl Drop for Writable {
        fn drop(&mut self) {
            let _ = fs::set_permissions(&self.0, fs::Permissions::from_mode(0o755));
        }
    }

    let scratch = std::env::temp_dir()
        .join(format!("vsdb_pending_tmp_{}", rand::random::<u128>()));
    let ro_parent = scratch.join("ro_parent");
    fs::create_dir_all(&ro_parent).unwrap();
    let contested = ro_parent.join("contested");
    fs::set_permissions(&ro_parent, fs::Permissions::from_mode(0o555)).unwrap();
    let restore = Writable(ro_parent.clone());

    // Skip when running with DAC bypass (e.g. root).
    if fs::create_dir(&contested).is_err() {
        assert!(
            Namespace::create_with(NamespaceOpts {
                path: Some(contested.clone()),
                shards: 1,
                mem_budget_mb: Some(16),
            })
            .is_err()
        );
        let pending =
            fs::read(vsdb_core::vsdb_get_system_dir().join("__pending_create__"))
                .unwrap();
        let path = contested.to_str().unwrap().as_bytes();
        assert!(
            !pending.windows(path.len()).any(|window| window == path),
            "failed explicit root creation leaked a PendingCreate record"
        );
    }

    drop(restore);
    fs::remove_dir_all(&scratch).unwrap();
}

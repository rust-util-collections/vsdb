#![cfg(unix)]

#[path = "../../tools/dev/read_only.rs"]
mod read_only;

use std::{
    env, fs,
    path::PathBuf,
    process::Command,
    sync::atomic::{AtomicU64, Ordering},
};
use vsdb::{
    DagMapRawKey, HnswConfig, InstanceId, Mapx, MapxRaw, MetricKind, MptCalc, Namespace,
    OpenMode, Orphan, SlotDex, SlotDex64, VecDex, VecDexDyn, VecDexL2, VerMap,
    VerMapWithProof, VsdbError, VsdbOptions,
    vecdex::distance::{DistanceMetric, L2},
    vsdb_configure, vsdb_flush, vsdb_get_base_dir, vsdb_open_mode,
};

const HELPER_BASE: &str = "VSDB_STRATA_READ_ONLY_HELPER_BASE";

// A value codec may include a fresh serialization tag without changing
// its logical value. Reading a guard must not turn that into a write.
struct TaggedValue(u32);

impl vsdb::ValueEnDe for TaggedValue {
    fn encode_value_into(&self, dst: &mut Vec<u8>) -> vsdb::Result<()> {
        use std::sync::atomic::{AtomicU32, Ordering};
        static TAG: AtomicU32 = AtomicU32::new(0);
        postcard::to_io(&(self.0, TAG.fetch_add(1, Ordering::Relaxed)), dst)?;
        Ok(())
    }

    fn decode_value(bytes: &[u8]) -> vsdb::Result<Self> {
        let (value, _tag): (u32, u32) = postcard::from_bytes(bytes)?;
        Ok(Self(value))
    }
}

static NESTED_DEFAULT_CALLS: AtomicU64 = AtomicU64::new(0);
static DAG_KEY_CODEC_CALLS: AtomicU64 = AtomicU64::new(0);

// A key whose fallible encoding observably fails. `DagMap::update` must
// reject a read-only handle before this codec runs.
#[derive(Clone, PartialEq, Eq)]
struct ObservableKey(u64);

impl vsdb::KeyEnDe for ObservableKey {
    fn encode_key_into(&self, dst: &mut Vec<u8>) -> vsdb::Result<()> {
        postcard::to_io(&self.0, dst)?;
        Ok(())
    }

    fn try_with_encoded_key<R>(
        &self,
        _f: impl FnOnce(&[u8]) -> vsdb::Result<R>,
    ) -> vsdb::Result<R> {
        DAG_KEY_CODEC_CALLS.fetch_add(1, Ordering::SeqCst);
        Err(VsdbError::Other {
            detail: "observable key encoding failure".into(),
        })
    }

    fn decode_key(bytes: &[u8]) -> vsdb::Result<Self> {
        Ok(Self(postcard::from_bytes(bytes)?))
    }
}

fn dag_typed_calls() -> u64 {
    DAG_KEY_CODEC_CALLS.load(Ordering::SeqCst)
}

fn reset_dag_typed_calls() {
    DAG_KEY_CODEC_CALLS.store(0, Ordering::SeqCst);
}

// Default deliberately creates a collection. A read-only constructor must
// reject the write capability before evaluating it, so this default never
// runs and never panics through the infallible collection constructor.
#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
struct NestedDefaultMetric;

impl Default for NestedDefaultMetric {
    fn default() -> Self {
        NESTED_DEFAULT_CALLS.fetch_add(1, Ordering::SeqCst);
        let _nested = MapxRaw::new();
        Self
    }
}

impl DistanceMetric for NestedDefaultMetric {
    fn distance(&self, a: &[f32], b: &[f32]) -> f32 {
        L2.distance(a, b)
    }
}

#[test]
fn typed_and_versioned_reads_leave_store_unchanged() {
    let base = env::temp_dir()
        .join(format!("vsdb_strata_read_only_{}", rand::random::<u128>()));
    read_only::run_helper(HELPER_BASE, "read_only_writer_helper", &base);
    read_only::assert_read_only_unchanged(HELPER_BASE, "read_only_reader_helper", &base);
    fs::remove_dir_all(base).unwrap();
}

#[test]
#[ignore]
fn read_only_writer_helper() {
    let Some(base) = read_only::helper_base(HELPER_BASE) else {
        return;
    };
    vsdb_configure(VsdbOptions::new(&base)).unwrap();

    let mut map = Mapx::<u64, String>::new();
    map.insert(&7, &"typed-value".to_owned());
    let map_id = map.save_meta().unwrap();
    let orphan_id = Orphan::new(TaggedValue(42)).save_meta().unwrap();
    let mut dag = DagMapRawKey::<TaggedValue>::new(None);
    dag.insert(b"key", &TaggedValue(42));
    let dag_id = dag.save_meta().unwrap();

    // A typed DagMap whose key codec fails. On a writable store the codec
    // error is observable; on a read-only store the capability check must
    // win before the codec or edit callback runs.
    let mut dag_typed = vsdb::DagMap::<ObservableKey, TaggedValue>::new(None);
    dag_typed.insert(&ObservableKey(1), &TaggedValue(7));
    let dag_typed_id = dag_typed.save_meta().unwrap();
    reset_dag_typed_calls();
    assert!(matches!(
        dag_typed.update(&ObservableKey(1), |_| panic!("edit callback must not run")),
        Err(VsdbError::Other { .. })
    ));
    assert_eq!(dag_typed_calls(), 1);

    let mut versioned = VerMap::<u64, String>::new();
    let main = versioned.main_branch();
    versioned
        .insert(main, &11, &"versioned-value".to_owned())
        .unwrap();
    versioned.commit(main).unwrap();
    let versioned_id = versioned.save_meta().unwrap();

    let expected_root = {
        let mut proof = VerMapWithProof::<u64, String, MptCalc>::from_map(versioned);
        proof.merkle_root(main).unwrap()
    };
    // Force the reader to rebuild the disposable trie cache. In read-only
    // mode the rebuild is in-memory only and must not recreate this file.
    let cache_path = vsdb_get_base_dir()
        .join("__SYSTEM__")
        .join(format!("mpt_cache_{}.bin", versioned_id.map_id));
    if cache_path.exists() {
        fs::remove_file(cache_path).unwrap();
    }

    let state = postcard::to_allocvec(&(
        map_id,
        orphan_id,
        dag_id,
        dag_typed_id,
        versioned_id,
        expected_root,
    ))
    .unwrap();
    fs::write(base.join("read-only-strata-state"), state).unwrap();
    vsdb_flush();
}

#[test]
#[ignore]
fn read_only_reader_helper() {
    let Some(base) = read_only::helper_base(HELPER_BASE) else {
        return;
    };
    vsdb_configure(VsdbOptions::read_only(&base)).unwrap();
    assert_eq!(OpenMode::ReadOnly, vsdb_open_mode());

    let state = fs::read(base.join("read-only-strata-state")).unwrap();
    let (map_id, orphan_id, dag_id, dag_typed_id, versioned_id, expected_root): (
        InstanceId,
        InstanceId,
        InstanceId,
        InstanceId,
        InstanceId,
        [u8; 32],
    ) = postcard::from_bytes(&state).unwrap();

    let mut map = Mapx::<u64, String>::from_meta(map_id).unwrap();
    assert!(map.namespace().is_read_only());
    assert_eq!(Some("typed-value".to_owned()), map.get(&7));
    map.try_sync_wal().unwrap();
    map.namespace().try_sync_wal().unwrap();
    assert!(matches!(map.save_meta(), Err(VsdbError::ReadOnly { .. })));
    assert!(matches!(
        map.update(&999, |_| panic!("callback must not run")),
        Err(VsdbError::ReadOnly { .. })
    ));
    assert!(matches!(
        map.update(&7, |_| panic!("callback must not run")),
        Err(VsdbError::ReadOnly { .. })
    ));

    let mut orphan = Orphan::<TaggedValue>::from_meta(orphan_id).unwrap();
    orphan.try_sync_wal().unwrap();
    assert!(matches!(
        orphan.update(|_| panic!("callback must not run")),
        Err(VsdbError::ReadOnly { .. })
    ));
    {
        let guard = orphan.get_mut();
        assert_eq!(guard.0, 42);
    }
    let mut dag = DagMapRawKey::<TaggedValue>::from_meta(dag_id).unwrap();
    assert!(matches!(
        dag.update(b"missing", |_| panic!("callback must not run")),
        Err(VsdbError::ReadOnly { .. })
    ));
    assert!(matches!(
        dag.update(b"key", |_| panic!("callback must not run")),
        Err(VsdbError::ReadOnly { .. })
    ));
    {
        let guard = dag.get_mut(b"key").unwrap();
        assert_eq!(guard.0, 42);
    }

    // The typed DagMap capability check wins before the key codec and the
    // edit callback; the failing codec is never invoked.
    let mut dag_typed =
        vsdb::DagMap::<ObservableKey, TaggedValue>::from_meta(dag_typed_id).unwrap();
    reset_dag_typed_calls();
    assert!(matches!(
        dag_typed.update(&ObservableKey(1), |_| panic!("edit callback must not run")),
        Err(VsdbError::ReadOnly { .. })
    ));
    assert_eq!(dag_typed_calls(), 0);
    assert_eq!(dag_typed.get(&ObservableKey(1)).map(|v| v.0), Some(7));

    // These constructors already return Result, so capability errors must
    // not fall through to the infallible raw collection's assertion.
    let ns = map.namespace();
    assert!(matches!(
        SlotDex::<u64, u64>::new(64, false),
        Err(VsdbError::ReadOnly { .. })
    ));
    assert!(matches!(
        SlotDex::<u64, u64>::new_in(&ns, 64, false),
        Err(VsdbError::ReadOnly { .. })
    ));
    let config = HnswConfig {
        dim: 4,
        ..Default::default()
    };
    assert!(matches!(
        VecDexL2::<u64>::new(config.clone()),
        Err(VsdbError::ReadOnly { .. })
    ));
    assert!(matches!(
        VecDexL2::<u64>::new_in(&ns, config.clone()),
        Err(VsdbError::ReadOnly { .. })
    ));
    for metric in [MetricKind::L2, MetricKind::Cosine, MetricKind::InnerProduct] {
        assert!(matches!(
            VecDexDyn::<u64>::new_with_metric(metric, config.clone()),
            Err(VsdbError::ReadOnly { .. })
        ));
        assert!(matches!(
            VecDexDyn::<u64>::new_with_metric_in(&ns, metric, config.clone()),
            Err(VsdbError::ReadOnly { .. })
        ));
    }

    let standalone_trie = MptCalc::new();
    assert!(matches!(
        standalone_trie.save_cache(&base, 1, 1),
        Err(VsdbError::ReadOnly { .. })
    ));

    let mut versioned = VerMap::<u64, String>::from_meta(versioned_id).unwrap();
    let main = versioned.branch_id("main").unwrap();
    assert_eq!(
        Some("versioned-value".to_owned()),
        versioned.get(main, &11).unwrap()
    );
    assert!(matches!(
        versioned.insert(main, &12, &"blocked".to_owned()),
        Err(VsdbError::ReadOnly { .. })
    ));

    let mut proof = VerMapWithProof::<u64, String, MptCalc>::from_map(versioned);
    assert_eq!(expected_root, proof.merkle_root(main).unwrap());
    let commit = proof.map().head_commit(main).unwrap().unwrap().id();
    assert!(matches!(
        proof.save_cache(commit),
        Err(VsdbError::ReadOnly { .. })
    ));
}

#[test]
fn invalid_composite_configs_do_not_freeze_base_dir() {
    const CHILD_CHOSEN: &str = "VSDB_INVALID_COMPOSITE_CONFIG_CHOSEN";

    if let Some(chosen) = env::var_os(CHILD_CHOSEN) {
        let chosen = PathBuf::from(chosen);
        assert!(matches!(
            SlotDex::<u64, u64>::new(1, false),
            Err(VsdbError::InvalidConfig { .. })
        ));
        assert!(matches!(
            VecDexL2::<u64>::new(HnswConfig {
                dim: 0,
                ..Default::default()
            }),
            Err(VsdbError::InvalidConfig { .. })
        ));
        vsdb_configure(VsdbOptions::new(&chosen)).unwrap();
        assert_eq!(vsdb_get_base_dir(), chosen);
        return;
    }

    let scratch = env::temp_dir().join(format!(
        "vsdb_composite_nofreeze_{}",
        rand::random::<u128>()
    ));
    let out = Command::new(env::current_exe().unwrap())
        .args([
            "--exact",
            "invalid_composite_configs_do_not_freeze_base_dir",
            "--nocapture",
        ])
        .env(CHILD_CHOSEN, scratch.join("chosen"))
        .env("VSDB_BASE_DIR", scratch.join("unused"))
        .output()
        .unwrap();
    let _ = fs::remove_dir_all(&scratch);
    assert!(
        out.status.success(),
        "child failed:\n{}\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr),
    );
}

#[test]
fn namespace_only_universe_rejects_writes_before_opening_the_default_engine() {
    let base = env::temp_dir().join(format!(
        "vsdb_strata_namespace_only_read_only_{}",
        rand::random::<u128>()
    ));
    read_only::run_helper(HELPER_BASE, "namespace_only_writer_helper", &base);
    read_only::assert_read_only_unchanged(
        HELPER_BASE,
        "namespace_only_reader_helper",
        &base,
    );
    fs::remove_dir_all(base).unwrap();
}

#[test]
#[ignore]
fn namespace_only_writer_helper() {
    let Some(base) = read_only::helper_base(HELPER_BASE) else {
        return;
    };
    vsdb_configure(VsdbOptions::new(&base)).unwrap();
    // Do not touch the default namespace: the saved universe must contain
    // only this non-default engine, so the default engine header is absent.
    let ns = Namespace::create().unwrap();
    let ns_id = ns.id();
    let mut map = MapxRaw::new_in(&ns);
    map.insert(b"key", b"value");
    let map_id = map.save_meta().unwrap();
    let state = postcard::to_allocvec(&(ns_id, map_id)).unwrap();
    fs::write(base.join("namespace-only-state"), state).unwrap();
    drop(map);
    ns.close().unwrap();
    vsdb_flush();
}

#[test]
#[ignore]
fn namespace_only_reader_helper() {
    let Some(base) = read_only::helper_base(HELPER_BASE) else {
        return;
    };
    vsdb_configure(VsdbOptions::read_only(&base)).unwrap();
    let state = fs::read(base.join("namespace-only-state")).unwrap();
    let (ns_id, map_id): (u64, InstanceId) = postcard::from_bytes(&state).unwrap();
    let ns = Namespace::open(ns_id).unwrap();
    assert_eq!(
        Some(b"value".to_vec()),
        MapxRaw::from_meta(map_id).unwrap().get(b"key")
    );

    let config = HnswConfig {
        dim: 4,
        ..Default::default()
    };
    assert!(matches!(
        SlotDex64::<u64>::new(64, false),
        Err(VsdbError::ReadOnly {
            operation: "slot index new"
        })
    ));
    assert!(matches!(
        VecDexL2::<u64>::new_with_metric(L2, config.clone()),
        Err(VsdbError::ReadOnly {
            operation: "vector index new"
        })
    ));
    assert!(matches!(
        VecDexL2::<u64>::new(config.clone()),
        Err(VsdbError::ReadOnly {
            operation: "vector index new"
        })
    ));

    // The metric default creates a nested collection. The constructor must
    // return ReadOnly before evaluating it, even though no ambient default
    // engine exists in this universe.
    NESTED_DEFAULT_CALLS.store(0, Ordering::SeqCst);
    assert!(matches!(
        VecDex::<u64, NestedDefaultMetric>::new_in(&ns, config.clone()),
        Err(VsdbError::ReadOnly {
            operation: "vector index new"
        })
    ));
    assert_eq!(NESTED_DEFAULT_CALLS.load(Ordering::SeqCst), 0);

    // An invalid configuration is rejected before any metric default runs.
    NESTED_DEFAULT_CALLS.store(0, Ordering::SeqCst);
    assert!(matches!(
        VecDex::<u64, NestedDefaultMetric>::new_in(&ns, HnswConfig { dim: 0, ..config }),
        Err(VsdbError::InvalidConfig { .. })
    ));
    assert_eq!(NESTED_DEFAULT_CALLS.load(Ordering::SeqCst), 0);
}

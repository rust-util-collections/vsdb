#![cfg(unix)]

#[path = "../../tools/dev/read_only.rs"]
mod read_only;

use std::{
    env, fs,
    panic::{AssertUnwindSafe, catch_unwind},
};
use vsdb_core::{
    InstanceId, MapxRaw, Namespace, OpenMode, VsdbError, VsdbOptions, vsdb_configure,
    vsdb_flush, vsdb_get_custom_dir, vsdb_open_mode,
};

const HELPER_BASE: &str = "VSDB_READ_ONLY_HELPER_BASE";

#[test]
fn read_only_universe_reads_without_changing_store() {
    let base =
        env::temp_dir().join(format!("vsdb_read_only_{}", rand::random::<u128>()));
    let missing = env::temp_dir()
        .join(format!("vsdb_read_only_missing_{}", rand::random::<u128>()));
    read_only::run_helper(HELPER_BASE, "read_only_missing_dataset_helper", &missing);
    assert!(!missing.exists());

    read_only::run_helper(HELPER_BASE, "read_only_writer_helper", &base);
    read_only::assert_read_only_unchanged(HELPER_BASE, "read_only_reader_helper", &base);
    fs::remove_dir_all(base).unwrap();
}

#[test]
fn read_only_completed_datasets_accept_stale_initialization_sentinels() {
    let base = env::temp_dir().join(format!(
        "vsdb_read_only_sentinel_{}",
        rand::random::<u128>()
    ));
    read_only::run_helper(HELPER_BASE, "read_only_writer_helper", &base);
    let markers: Vec<_> = read_only::tree_contents(&base)
        .into_keys()
        .filter(|path| path.ends_with("__SYSTEM__/.shards_ready"))
        .collect();
    assert_eq!(markers.len(), 2, "cover default and non-default roots");
    for marker in markers {
        fs::write(base.join(marker).with_file_name("__initializing__"), b"1").unwrap();
    }
    read_only::assert_read_only_unchanged(HELPER_BASE, "read_only_reader_helper", &base);
    fs::remove_dir_all(base).unwrap();
}

#[test]
#[ignore]
fn read_only_missing_dataset_helper() {
    let Some(base) = read_only::helper_base(HELPER_BASE) else {
        return;
    };
    assert!(vsdb_configure(VsdbOptions::read_only(&base)).is_err());
    assert!(!base.exists());

    let open = catch_unwind(Namespace::default_ns);
    assert!(open.is_err());
    assert!(!base.exists());
}

#[test]
#[ignore]
fn read_only_writer_helper() {
    let Some(base) = read_only::helper_base(HELPER_BASE) else {
        return;
    };
    vsdb_configure(VsdbOptions::new(&base)).unwrap();

    let mut default_map = MapxRaw::new();
    default_map.insert(b"default-key", b"default-value");
    let default_id = default_map.save_meta().unwrap();

    let ns = Namespace::create().unwrap();
    let mut namespaced_map = MapxRaw::new_in(&ns);
    namespaced_map.insert(b"namespace-key", b"namespace-value");
    let namespaced_id = namespaced_map.save_meta().unwrap();

    let state = postcard::to_allocvec(&(default_id, namespaced_id)).unwrap();
    fs::write(vsdb_get_custom_dir().join("read-only-test-state"), state).unwrap();
    vsdb_flush();
    // Leave a committed value only in the WAL. Read-only MMDB recovery must
    // expose it from memory without flushing an SST or rotating the WAL.
    default_map.insert(b"wal-key", b"wal-value");
}

#[test]
#[ignore]
fn read_only_reader_helper() {
    let Some(base) = read_only::helper_base(HELPER_BASE) else {
        return;
    };
    vsdb_configure(VsdbOptions::read_only(&base)).unwrap();
    assert_eq!(OpenMode::ReadOnly, vsdb_open_mode());
    assert!(matches!(
        vsdb_configure(VsdbOptions::new(base.join("other"))),
        Err(VsdbError::BaseDirFrozen)
    ));
    assert_eq!(OpenMode::ReadOnly, vsdb_open_mode());

    let state = fs::read(vsdb_get_custom_dir().join("read-only-test-state")).unwrap();
    let (default_id, namespaced_id): (InstanceId, InstanceId) =
        postcard::from_bytes(&state).unwrap();

    // Restore the non-default handle first: prefix validation must read the
    // global ceiling without forcing creation/opening of a writable default DB.
    let namespaced_map = MapxRaw::from_meta(namespaced_id).unwrap();
    assert!(namespaced_map.namespace().is_read_only());
    assert_eq!(
        Some(b"namespace-value".to_vec()),
        namespaced_map.get(b"namespace-key")
    );

    let mut default_map = MapxRaw::from_meta(default_id).unwrap();
    assert!(default_map.namespace().is_read_only());
    assert_eq!(
        Some(b"default-value".to_vec()),
        default_map.get(b"default-key")
    );
    assert_eq!(Some(b"wal-value".to_vec()), default_map.get(b"wal-key"));

    namespaced_map.lazy_delete(b"namespace-key");
    namespaced_map.sync_wal();
    default_map.sync_wal();
    vsdb_flush();

    assert!(matches!(
        default_map.save_meta(),
        Err(VsdbError::ReadOnly { .. })
    ));
    assert!(matches!(
        default_map.update(b"absent-key", |_| panic!("callback must not run")),
        Err(VsdbError::ReadOnly { .. })
    ));
    assert!(matches!(
        default_map.update(b"default-key", |_| panic!("callback must not run")),
        Err(VsdbError::ReadOnly { .. })
    ));
    assert!(matches!(
        Namespace::create(),
        Err(VsdbError::ReadOnly {
            operation: "namespace creation"
        })
    ));
    assert!(matches!(
        Namespace::destroy(namespaced_id.ns.unwrap()),
        Err(VsdbError::ReadOnly {
            operation: "namespace destruction"
        })
    ));
    assert!(matches!(
        Namespace::relocate(namespaced_id.ns.unwrap(), base.join("relocated")),
        Err(VsdbError::ReadOnly {
            operation: "namespace relocation"
        })
    ));
    assert!(matches!(
        default_map.clone_in(&default_map.namespace()),
        Err(VsdbError::ReadOnly { .. })
    ));

    {
        let mut batch = default_map.batch();
        batch.insert(b"blocked-batch-key", b"blocked-batch-value");
        assert!(matches!(batch.commit(), Err(VsdbError::ReadOnly { .. })));
    }
    assert_eq!(None, default_map.get(b"blocked-batch-key"));

    let insert = catch_unwind(AssertUnwindSafe(|| {
        default_map.insert(b"blocked-key", b"blocked-value");
    }));
    assert!(insert.is_err());
    assert_eq!(None, default_map.get(b"blocked-key"));

    let create_map = catch_unwind(MapxRaw::new);
    assert!(create_map.is_err());
}

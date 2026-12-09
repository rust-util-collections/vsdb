mod common;

use serde::{Deserialize, Serialize};
use std::fs;
use vsdb::{Mapx, MapxOrd};

mod accounting {
    #[derive(super::Serialize, super::Deserialize)]
    pub struct Record {
        pub amount: u64,
    }
    vsdb::impl_lossless_value!(Record);

    #[derive(super::Serialize, super::Deserialize, PartialEq, Eq, Hash)]
    pub struct Key(pub u64);
    vsdb::impl_canonical_key!(Key);
}

mod access {
    #[derive(super::Serialize, super::Deserialize)]
    pub struct Record {
        pub enabled: bool,
    }
    vsdb::impl_lossless_value!(Record);

    #[derive(super::Serialize, super::Deserialize, PartialEq, Eq, Hash)]
    pub struct Key(pub u64);
    vsdb::impl_canonical_key!(Key);
}

#[test]
fn same_named_value_cannot_restore_or_rewrite_another_schema() {
    common::setup();
    let mut original = MapxOrd::<u64, accounting::Record>::new();
    original.insert(&7, &accounting::Record { amount: 1 });
    let id = original.save_meta().unwrap();
    let bytes = postcard::to_allocvec(&original).unwrap();
    drop(original);

    // Postcard can interpret the value 1 as either u64 or bool. The handle
    // identity must reject this before a wrong typed writer can change it.
    assert!(MapxOrd::<u64, access::Record>::from_meta(id).is_err());
    assert!(postcard::from_bytes::<MapxOrd<u64, access::Record>>(&bytes).is_err());

    type RecordAlias = accounting::Record;
    let restored = MapxOrd::<u64, RecordAlias>::from_meta(id).unwrap();
    assert_eq!(restored.get(&7).unwrap().amount, 1);
}

#[test]
fn sibling_block_types_sharing_a_reported_name_share_a_type_tag() {
    common::setup();
    // Block-local items in sibling blocks of one function report the same
    // `type_name`. The tag is a name hash, so it cannot tell these distinct
    // schemas apart: restored bytes are reinterpreted with the second type.
    let id = {
        #[derive(Debug, PartialEq, Serialize, Deserialize)]
        struct Row(i8);
        vsdb::impl_lossless_value!(Row);
        let mut map = Mapx::<u32, Row>::new();
        map.insert(&7, &Row(-1));
        map.save_meta().unwrap()
    };
    {
        #[derive(Debug, PartialEq, Serialize, Deserialize)]
        struct Row(u8);
        vsdb::impl_lossless_value!(Row);
        let restored = Mapx::<u32, Row>::from_meta(id).unwrap();
        assert_eq!(restored.get(&7), Some(Row(255)));
    }
}

#[test]
fn same_named_keys_and_nested_values_keep_their_identity() {
    common::setup();
    let mut original = Mapx::<accounting::Key, Vec<Option<accounting::Record>>>::new();
    original.insert(
        &accounting::Key(7),
        &vec![Some(accounting::Record { amount: 1 })],
    );
    let bytes = postcard::to_allocvec(&original).unwrap();
    drop(original);

    assert!(
        postcard::from_bytes::<Mapx<access::Key, Vec<Option<accounting::Record>>>>(
            &bytes
        )
        .is_err()
    );
    assert!(
        postcard::from_bytes::<Mapx<accounting::Key, Vec<Option<access::Record>>>>(
            &bytes
        )
        .is_err()
    );
    let restored: Mapx<accounting::Key, Vec<Option<accounting::Record>>> =
        postcard::from_bytes(&bytes).unwrap();
    assert_eq!(
        restored.get(&accounting::Key(7)).unwrap()[0]
            .as_ref()
            .unwrap()
            .amount,
        1
    );
}

#[test]
fn handles_nested_inside_values_reject_the_wrong_type() {
    common::setup();
    let mut inner = MapxOrd::<u64, accounting::Record>::new();
    inner.insert(&7, &accounting::Record { amount: 1 });
    let mut outer = Mapx::<u64, MapxOrd<u64, accounting::Record>>::new();
    outer.insert(&1, &inner);
    drop(inner);
    let bytes = postcard::to_allocvec(&outer).unwrap();
    drop(outer);

    assert!(
        postcard::from_bytes::<Mapx<u64, MapxOrd<u64, access::Record>>>(&bytes).is_err()
    );
    let restored: Mapx<u64, MapxOrd<u64, accounting::Record>> =
        postcard::from_bytes(&bytes).unwrap();
    assert_eq!(restored.get(&1).unwrap().get(&7).unwrap().amount, 1);
}

#[test]
fn saving_an_empty_typed_map_propagates_prefix_io_errors() {
    use std::error::Error as _;

    const PROBE: &str = "VSDB_TYPED_PREFIX_IO_PROBE";
    const SEED_MAP: &str = "VSDB_TYPED_PREFIX_SEED_MAP";
    const SEED_SD: &str = "VSDB_TYPED_PREFIX_SEED_SD";
    const PROBE_MAP_ID: u64 = 1 << 30;
    const PROBE_SD_ID: u64 = (1 << 30) + 1;
    if let Some(path) = std::env::var_os(PROBE) {
        let base = std::path::Path::new(&path);
        vsdb::vsdb_configure(vsdb::VsdbOptions::new(base)).unwrap();
        let map = MapxOrd::<u64, u64>::new();
        let ns = map.namespace();
        fs::create_dir_all(ns.meta_path(PROBE_MAP_ID).parent().unwrap()).unwrap();
        fs::copy(
            std::env::var_os(SEED_MAP).unwrap(),
            ns.meta_path(PROBE_MAP_ID),
        )
        .unwrap();
        fs::copy(
            std::env::var_os(SEED_SD).unwrap(),
            ns.meta_path(PROBE_SD_ID),
        )
        .unwrap();

        let mut raw_batch_map = vsdb::vsdb_core::MapxRaw::new();
        let ceiling = base.join("__SYSTEM__/__prefix_ceiling__");
        let saved = fs::read(&ceiling).unwrap();
        fs::remove_file(&ceiling).unwrap();
        fs::create_dir(&ceiling).unwrap();
        // Untouched sync_wal is a no-op and must not force prefix allocation.
        vsdb::vsdb_core::MapxRaw::new().sync_wal();
        // Fallible batch and SlotDex construction propagate allocator I/O errors.
        let mut batch = raw_batch_map.batch();
        batch.insert(b"k", b"v");
        assert!(matches!(batch.commit(), Err(vsdb::VsdbError::Io(_))));
        assert!(matches!(
            vsdb::SlotDex::<u64, u64>::new(64, false),
            Err(vsdb::VsdbError::Io(_))
        ));
        assert!(matches!(map.save_meta(), Err(vsdb::VsdbError::Io(_))));
        assert!(postcard::to_allocvec(&map).is_err());

        // open_raw inside from_meta must preserve VsdbError::Io and its source.
        let map_err = MapxOrd::<u64, u64>::from_meta(PROBE_MAP_ID).unwrap_err();
        assert!(matches!(map_err, vsdb::VsdbError::Io(_)), "got {map_err:?}");
        assert!(map_err.source().is_some());
        let sd_err = vsdb::SlotDex::<u64, u64>::from_meta(PROBE_SD_ID).unwrap_err();
        assert!(matches!(sd_err, vsdb::VsdbError::Io(_)), "got {sd_err:?}");
        assert!(sd_err.source().is_some());

        fs::remove_dir(&ceiling).unwrap();
        fs::write(ceiling, saved).unwrap();
        let id = map.save_meta().unwrap();
        let restored = MapxOrd::<u64, u64>::from_meta(id).unwrap();
        assert_eq!(restored.instance_id(), id);
        return;
    }
    common::setup();
    let patch_frame = |encoded: Vec<u8>, dst_id: u64| {
        let (frame, rest): (&[u8], _) = postcard::take_from_bytes(&encoded).unwrap();
        assert!(rest.is_empty());
        let mut patched = frame.to_vec();
        patched[16..24].copy_from_slice(&dst_id.to_le_bytes());
        patched[24..32].copy_from_slice(&0u64.to_le_bytes());
        postcard::to_allocvec(&patched.as_slice()).unwrap()
    };
    let mut seed_m = MapxOrd::<u64, u64>::new();
    seed_m.insert(&1, &2);
    let seed_sd = vsdb::SlotDex::<u64, u64>::new(16, false).unwrap();

    let scratch = std::env::temp_dir()
        .join(format!("vsdb-typed-prefix-{}", rand::random::<u128>()));
    let seed_dir =
        std::env::temp_dir().join(format!("vsdb-typed-seed-{}", rand::random::<u128>()));
    fs::create_dir_all(&seed_dir).unwrap();
    let seed_map_path = seed_dir.join("map.meta");
    let seed_sd_path = seed_dir.join("sd.meta");
    fs::write(
        &seed_map_path,
        patch_frame(postcard::to_allocvec(&seed_m).unwrap(), PROBE_MAP_ID),
    )
    .unwrap();
    fs::write(
        &seed_sd_path,
        patch_frame(postcard::to_allocvec(&seed_sd).unwrap(), PROBE_SD_ID),
    )
    .unwrap();

    let out = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "saving_an_empty_typed_map_propagates_prefix_io_errors",
            "--nocapture",
        ])
        .env(PROBE, &scratch)
        .env(SEED_MAP, &seed_map_path)
        .env(SEED_SD, &seed_sd_path)
        .output()
        .unwrap();
    fs::remove_dir_all(scratch).unwrap();
    fs::remove_dir_all(seed_dir).unwrap();
    assert!(out.status.success(), "{out:?}");
}

#[test]
fn from_meta_preserves_corrupt_classifications() {
    use vsdb::{
        DagMap, DagMapRaw, DagMapRawKey, Orphan, SlotDex, VsdbError,
        basic::persistent_btree::PersistentBTree,
        vecdex::{HnswConfig, VecDex, distance::L2},
    };

    common::setup();
    let raw_prefix = |map_id: u64| {
        let frame = [
            b"VSMAPX02".as_slice(),
            &map_id.to_le_bytes(),
            &0u64.to_le_bytes(),
        ]
        .concat();
        vsdb::vsdb_core::MapxRaw::from_prefix_meta(&frame).unwrap()
    };

    // Corrupt collection headers/rows must surface as VsdbError::Corrupt
    // rather than VsdbError::Encoding(SerdeDeCustom).
    let bt = PersistentBTree::new();
    let bt_id = bt.save_meta().unwrap();
    raw_prefix(bt_id.map_id).remove([9]);
    assert!(matches!(
        PersistentBTree::from_meta(bt_id),
        Err(VsdbError::Corrupt { .. })
    ));

    let vd = VecDex::<u64, L2>::new(HnswConfig {
        dim: 2,
        ..Default::default()
    })
    .unwrap();
    let vd_id = vd.save_meta().unwrap();
    raw_prefix(vd_id.map_id).remove([0x06]);
    assert!(matches!(
        VecDex::<u64, L2>::from_meta(vd_id),
        Err(VsdbError::Corrupt { .. })
    ));

    let dag = DagMap::<u64, u64>::new(None);
    let dag_id = dag.save_meta().unwrap();
    raw_prefix(dag_id.map_id).remove([0]);
    assert!(matches!(
        DagMap::<u64, u64>::from_meta(dag_id),
        Err(VsdbError::Corrupt { .. })
    ));

    let dag_rk = DagMapRawKey::<u64>::new(None);
    let dag_rk_id = dag_rk.save_meta().unwrap();
    raw_prefix(dag_rk_id.map_id).remove([0]);
    assert!(matches!(
        DagMapRawKey::<u64>::from_meta(dag_rk_id),
        Err(VsdbError::Corrupt { .. })
    ));

    let dag_r = DagMapRaw::new(None);
    let dag_r_id = dag_r.save_meta().unwrap();
    raw_prefix(dag_r_id.map_id).remove([0]);
    assert!(matches!(
        DagMapRaw::from_meta(dag_r_id),
        Err(VsdbError::Corrupt { .. })
    ));

    let orphan = Orphan::new(7u64);
    let orphan_id = orphan.save_meta().unwrap();
    raw_prefix(orphan_id.map_id).remove([]);
    assert!(matches!(
        Orphan::<u64>::from_meta(orphan_id),
        Err(VsdbError::Corrupt { .. })
    ));

    let sd = SlotDex::<u64, u64>::new(16, false).unwrap();
    let sd_id = sd.save_meta().unwrap();
    raw_prefix(sd_id.map_id).remove([0x02]);
    assert!(matches!(
        SlotDex::<u64, u64>::from_meta(sd_id),
        Err(VsdbError::Corrupt { .. })
    ));
}

// A single DagMap node can be saved through several handle views. Each view
// keeps its own metadata file while the first save retains the primary path.
#[test]
fn dagmap_views_keep_independent_metadata_for_one_node() {
    use vsdb::{DagMap, DagMapRaw, DagMapRawKey};

    common::setup();

    // Save the byte-key view first (primary), then the raw view (sidecar),
    // for the same node.
    let mut keyed = DagMapRawKey::<u64>::new(None);
    keyed.insert(b"k", &7u64);
    let id = keyed.save_meta().unwrap();
    let raw = keyed.into_inner();
    assert_eq!(raw.save_meta().unwrap(), id);
    drop(raw);

    // Both views restore by the same node ID and see the same stored row.
    let keyed = DagMapRawKey::<u64>::from_meta(id).unwrap();
    assert_eq!(keyed.get(b"k"), Some(7));
    let raw = DagMapRaw::from_meta(id).unwrap();
    assert_eq!(raw.get(b"k"), Some(vec![7u8]));

    // Repeated saves keep both views restorable.
    let id2 = keyed.save_meta().unwrap();
    let id3 = raw.save_meta().unwrap();
    assert_eq!((id, id2, id3), (id, id, id));
    assert_eq!(
        DagMapRawKey::<u64>::from_meta(id).unwrap().get(b"k"),
        Some(7)
    );
    assert_eq!(DagMapRaw::from_meta(id).unwrap().get(b"k"), Some(vec![7u8]));

    // A typed view is independently restorable across repeated saves.
    let typed = DagMap::<u64, u64>::new(None);
    let typed_id = typed.save_meta().unwrap();
    assert_eq!(typed.save_meta().unwrap(), typed_id);
    let restored = DagMap::<u64, u64>::from_meta(typed_id).unwrap();
    assert_eq!(restored.instance_id(), typed_id);
}

#[test]
fn dagmap_metadata_fallbacks_and_rejections() {
    use std::fs;
    use vsdb::{DagMap, DagMapRaw, DagMapRawKey, VsdbError};

    common::setup();
    let ns = vsdb::Namespace::default_ns();

    // A legacy primary-only frame (no type-tagged sidecar) still restores.
    let legacy = DagMapRawKey::<u64>::new(None);
    let legacy_id = legacy.instance_id();
    let primary = ns.meta_path(legacy_id.map_id);
    fs::create_dir_all(primary.parent().unwrap()).unwrap();
    fs::write(&primary, postcard::to_allocvec(&legacy).unwrap()).unwrap();
    drop(legacy);
    assert_eq!(
        DagMapRawKey::<u64>::from_meta(legacy_id)
            .unwrap()
            .instance_id(),
        legacy_id
    );

    // Restoring that primary as a different handle type is rejected.
    assert!(matches!(
        DagMapRaw::from_meta(legacy_id),
        Err(VsdbError::Decode { .. })
    ));
    assert!(matches!(
        DagMap::<u64, u64>::from_meta(legacy_id),
        Err(VsdbError::Decode { .. })
    ));

    // A frame naming another node cannot be restored under this node's ID.
    let other = DagMapRawKey::<u64>::new(None);
    let keyed = DagMapRawKey::<u64>::new(None);
    let keyed_id = keyed.instance_id();
    let other_frame = postcard::to_allocvec(&other).unwrap();
    fs::write(ns.meta_path(keyed_id.map_id), other_frame).unwrap();
    assert!(matches!(
        DagMapRawKey::<u64>::from_meta(keyed_id),
        Err(VsdbError::Decode { .. })
    ));

    // A damaged type-tagged sidecar fails instead of silently falling back
    // to the primary view. Make the fallback discriminating: the primary is
    // a valid raw frame for this same node, so only the selected damaged
    // sidecar can explain the failure.
    let mut keyed = DagMapRawKey::<u64>::new(None);
    keyed.insert(b"k", &7u64);
    let id = keyed.save_meta().unwrap();
    let raw = keyed.into_inner();
    // The first save kept the keyed frame at the primary path; the raw view
    // then wrote its own type-tagged sidecar.
    raw.save_meta().unwrap();
    // Replace the primary with a valid same-ID raw frame through the generic
    // metadata API so a silent primary fallback would succeed and only the
    // sidecar distinguishes the two outcomes.
    vsdb::common::save_instance_meta(id, &raw).unwrap();

    let sidecar = {
        let prefix = format!("{:016x}.view-", id.map_id);
        let dir = ns.meta_path(id.map_id).parent().unwrap().to_path_buf();
        let mut found: Vec<std::path::PathBuf> = fs::read_dir(&dir)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| {
                path.file_name()
                    .is_some_and(|name| name.to_string_lossy().starts_with(&prefix))
            })
            .collect();
        assert_eq!(found.len(), 1, "fixture must have exactly one raw sidecar");
        found.pop().unwrap()
    };

    fs::write(&sidecar, b"not a handle").unwrap();
    // The damaged sidecar is selected, and the loader must not fall back to
    // the valid raw frame at the primary path.
    assert!(DagMapRaw::from_meta(id).is_err());

    // Saving the raw view writes the file the loader selects, repairing the
    // sidecar even though the primary already holds identical bytes.
    raw.save_meta().unwrap();
    assert_eq!(DagMapRaw::from_meta(id).unwrap().get(b"k"), Some(vec![7u8]));

    // Re-damaged sidecars fail again; the repair is not a one-time fallback.
    fs::write(&sidecar, b"not a handle").unwrap();
    assert!(DagMapRaw::from_meta(id).is_err());

    // Removing the sidecar restores the legacy primary fallback, which now
    // reads the identical valid raw frame.
    fs::remove_file(&sidecar).unwrap();
    assert_eq!(DagMapRaw::from_meta(id).unwrap().get(b"k"), Some(vec![7u8]));

    // A valid frame followed by one extra byte is rejected by the strict
    // end-of-file check that guards the selected sidecar.
    let mut trailing = postcard::to_allocvec(&raw).unwrap();
    trailing.push(0);
    fs::write(&sidecar, &trailing).unwrap();
    assert!(matches!(
        DagMapRaw::from_meta(id),
        Err(VsdbError::Decode { .. })
    ));
    drop(raw);
}

// Two first saves of different views of one unsaved node race for the shared
// primary metadata path. The save must serialize path selection through the
// write, so each view ends up in its own file and both restore by one ID.
#[test]
fn concurrent_first_saves_of_one_node_keep_every_view_restorable() {
    use std::{
        sync::{Arc, Barrier},
        thread,
    };
    use vsdb::{DagMapRaw, DagMapRawKey};

    common::setup();

    // Two live handles over the same node: the keyed view is serialized and
    // restored, while the raw view comes from consuming the original.
    let mut keyed = DagMapRawKey::<u64>::new(None);
    keyed.insert(b"k", &7u64);
    let id = keyed.instance_id();
    let keyed_bytes = postcard::to_allocvec(&keyed).unwrap();
    let raw = keyed.into_inner();
    let keyed: DagMapRawKey<u64> = postcard::from_bytes(&keyed_bytes).unwrap();
    assert_eq!(keyed.instance_id(), id);
    assert_eq!(raw.instance_id(), id);

    let barrier = Arc::new(Barrier::new(2));
    let save_keyed = {
        let barrier = Arc::clone(&barrier);
        thread::spawn(move || {
            barrier.wait();
            keyed.save_meta().unwrap();
        })
    };
    let save_raw = {
        let barrier = Arc::clone(&barrier);
        thread::spawn(move || {
            barrier.wait();
            raw.save_meta().unwrap();
        })
    };
    save_keyed.join().unwrap();
    save_raw.join().unwrap();

    // A lost selection overwrites one view's primary file; the loser then
    // fails its type check instead of restoring.
    assert_eq!(
        DagMapRawKey::<u64>::from_meta(id).unwrap().get(b"k"),
        Some(7)
    );
    assert_eq!(DagMapRaw::from_meta(id).unwrap().get(b"k"), Some(vec![7u8]));
}

// `VerMap` and `VerMapWithProof` share one node ID and the same primary /
// type-tagged sidecar scheme as DagMap. A repeated save must repair the file
// that restoring the view selects, even when the primary already holds
// identical bytes.
#[test]
fn versioned_handle_sidecars_are_repaired_by_repeated_saves() {
    use std::fs;
    use vsdb::{MptCalc, VerMap, VerMapWithProof};

    common::setup();
    let ns = vsdb::Namespace::default_ns();
    let sole_sidecar = |id: vsdb::InstanceId| {
        let dir = ns.meta_path(id.map_id).parent().unwrap().to_path_buf();
        let prefix = format!("{:016x}.view-", id.map_id);
        let mut found: Vec<std::path::PathBuf> = fs::read_dir(&dir)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| {
                path.file_name()
                    .is_some_and(|name| name.to_string_lossy().starts_with(&prefix))
            })
            .collect();
        assert_eq!(found.len(), 1, "fixture must have exactly one sidecar");
        found.pop().unwrap()
    };

    // Plain `VerMap` view: write a foreign frame to the primary so the save
    // selects a sidecar, then make the primary hold the identical plain
    // frame so only the sidecar distinguishes the two load outcomes.
    let plain = VerMap::<u64, u64>::new();
    let id = plain.save_meta().unwrap();
    fs::write(ns.meta_path(id.map_id), b"not a handle").unwrap();
    plain.save_meta().unwrap();
    vsdb::common::save_instance_meta(id, &plain).unwrap();

    let sidecar = sole_sidecar(id);
    fs::write(&sidecar, b"not a handle").unwrap();
    assert!(VerMap::<u64, u64>::from_meta(id).is_err());
    // The repeated save writes the sidecar the loader selects.
    plain.save_meta().unwrap();
    assert_eq!(VerMap::<u64, u64>::from_meta(id).unwrap().instance_id(), id);
    // The repair is not a one-time fallback: damaging the sidecar fails
    // again, and removing it restores from the identical primary frame.
    fs::write(&sidecar, b"not a handle").unwrap();
    assert!(VerMap::<u64, u64>::from_meta(id).is_err());
    fs::remove_file(&sidecar).unwrap();
    assert_eq!(VerMap::<u64, u64>::from_meta(id).unwrap().instance_id(), id);

    // Proof wrapper view: the wrapper's sidecar is created after the plain
    // frame owns the primary, then the primary is replaced with the identical
    // wrapper frame.
    let plain = VerMap::<u64, u64>::new();
    let id = plain.save_meta().unwrap();
    let proof = VerMapWithProof::<u64, u64, MptCalc>::from_map(plain);
    proof.save_meta().unwrap();
    vsdb::common::save_instance_meta(id, &proof).unwrap();

    let sidecar = sole_sidecar(id);
    fs::write(&sidecar, b"not a handle").unwrap();
    assert!(VerMapWithProof::<u64, u64, MptCalc>::from_meta(id).is_err());
    proof.save_meta().unwrap();
    assert_eq!(
        VerMapWithProof::<u64, u64, MptCalc>::from_meta(id)
            .unwrap()
            .instance_id(),
        id
    );
    fs::remove_file(&sidecar).unwrap();
    assert_eq!(
        VerMapWithProof::<u64, u64, MptCalc>::from_meta(id)
            .unwrap()
            .instance_id(),
        id
    );
}

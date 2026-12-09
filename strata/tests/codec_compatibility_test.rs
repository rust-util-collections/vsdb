//! Cross-version codec checks against the sealed v19.0.9 byte fixture.
//!
//! `tests/fixtures/v19-codecs.postcard` is a postcard-encoded
//! `Vec<(String, Vec<u8>)>` whose payloads were produced by the v19.0.9 public
//! `KeyEnDe`/`ValueEnDe` implementations and pinned before the v20 codec
//! rewrite. See `tests/fixtures/codec-compatibility.md` and
//! `tests/fixtures/v19-driver.rs` for the writer and reader reproduction
//! steps and the recorded source revision.

mod common;

use std::{
    net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6},
    path::PathBuf,
};
use vsdb::{
    BranchId, CanonicalPath, CommitId, DagMap, HnswConfig, KeyEnDe, Mapx, MetricKind,
    SocketAddrKey, SocketAddrValue, ValueEnDe, VecDexDyn, VerMap,
};

const FIXTURE: &[u8] = include_bytes!("fixtures/v19-codecs.postcard");

type FixtureRows = Vec<(String, Vec<u8>)>;

fn fixture() -> FixtureRows {
    postcard::from_bytes(FIXTURE).expect("v19 fixture decodes")
}

fn payload<'a>(rows: &'a FixtureRows, name: &str) -> &'a [u8] {
    &rows
        .iter()
        .find(|(row, _)| row == name)
        .unwrap_or_else(|| panic!("missing fixture row {name}"))
        .1
}

fn fnv1a64(bytes: &[u8]) -> u64 {
    const OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    const PRIME: u64 = 0x0100_0000_01b3;
    bytes.iter().fold(OFFSET, |hash, &byte| {
        (hash ^ u64::from(byte)).wrapping_mul(PRIME)
    })
}

#[test]
fn compatible_types_round_trip_the_v19_bytes() {
    let rows = fixture();

    assert_eq!(payload(&rows, "u8_7"), &[7]);
    assert_eq!(u8::decode_key(payload(&rows, "u8_7")).unwrap(), 7);

    assert_eq!(u32::decode_key(payload(&rows, "u32_1")).unwrap(), 1);
    assert_eq!(u32::decode_key(payload(&rows, "u32_300")).unwrap(), 300);
    assert_eq!(1u32.encode_key(), payload(&rows, "u32_1"));
    assert_eq!(300u32.encode_key(), payload(&rows, "u32_300"));

    assert_eq!(u64::decode_key(payload(&rows, "u64_1")).unwrap(), 1);
    assert_eq!(i32::decode_key(payload(&rows, "i32_neg1")).unwrap(), -1);

    assert!(!bool::decode_value(payload(&rows, "bool_false")).unwrap());
    assert!(bool::decode_value(payload(&rows, "bool_true")).unwrap());
    assert_eq!(false.encode_value(), payload(&rows, "bool_false"));
    assert_eq!(true.encode_value(), payload(&rows, "bool_true"));

    assert_eq!(
        String::decode_value(payload(&rows, "string_a_b")).unwrap(),
        "a/b"
    );
    assert_eq!(
        "a/b".to_string().encode_value(),
        payload(&rows, "string_a_b")
    );

    assert_eq!(
        Vec::<u8>::decode_value(payload(&rows, "bytes_0_255")).unwrap(),
        vec![0, 255]
    );
    assert_eq!(vec![0u8, 255].encode_value(), payload(&rows, "bytes_0_255"));

    assert_eq!(
        <[u8; 3]>::decode_key(payload(&rows, "array_1_2_3")).unwrap(),
        [1, 2, 3]
    );
    assert_eq!([1u8, 2, 3].encode_key(), payload(&rows, "array_1_2_3"));

    // The public map operation round-trips these compatible values.
    common::setup();
    let mut stock = Mapx::<u32, String>::new();
    stock.insert(&300, &"a/b".into());
    assert_eq!(stock.get(&300), Some("a/b".to_string()));
}

/// Rebuild the checked-in fixture from the pinned serde representations. The
/// v19 blanket codec was exactly `postcard::to_io(self, dst)` over the serde
/// form, so this reproduces the recorded bytes without the removed writer
/// example.
#[test]
fn fixture_is_reproducible_from_the_pinned_serde_representations() {
    let v6 = SocketAddrV6::new(Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, 1), 8080, 7, 42);
    let mut exhausted = 255u8..=255u8;
    for _ in exhausted.by_ref() {}
    let bytes = |name: &str| -> Vec<u8> {
        match name {
            "u8_7" => postcard::to_allocvec(&7u8).unwrap(),
            "u32_1" => postcard::to_allocvec(&1u32).unwrap(),
            "u32_300" => postcard::to_allocvec(&300u32).unwrap(),
            "u64_1" => postcard::to_allocvec(&1u64).unwrap(),
            "i32_neg1" => postcard::to_allocvec(&-1i32).unwrap(),
            "bool_false" => postcard::to_allocvec(&false).unwrap(),
            "bool_true" => postcard::to_allocvec(&true).unwrap(),
            "string_a_b" => postcard::to_allocvec(&"a/b".to_string()).unwrap(),
            "bytes_0_255" => postcard::to_allocvec(&vec![0u8, 255]).unwrap(),
            "array_1_2_3" => postcard::to_allocvec(&[1u8, 2, 3]).unwrap(),
            "socket_v4" => postcard::to_allocvec(&SocketAddrV4::new(
                Ipv4Addr::new(127, 0, 0, 1),
                80,
            ))
            .unwrap(),
            "socket_v6" => postcard::to_allocvec(&v6).unwrap(),
            "path_single" => postcard::to_allocvec(&PathBuf::from("a/b")).unwrap(),
            "path_double" => postcard::to_allocvec(&PathBuf::from("a//b")).unwrap(),
            "range_exhausted" => postcard::to_allocvec(&exhausted).unwrap(),
            "range_fresh_wide" => postcard::to_allocvec(&(0u8..=255u8)).unwrap(),
            "json_false" => {
                postcard::to_allocvec(&serde_json::Value::Bool(false)).unwrap()
            }
            "json_zero" => {
                postcard::to_allocvec(&serde_json::Value::Number(0u64.into())).unwrap()
            }
            other => panic!("unexpected fixture row {other}"),
        }
    };

    let rows = fixture();
    let rebuilt: FixtureRows = rows
        .iter()
        .map(|(name, pinned)| {
            let generated = bytes(name);
            assert_eq!(&generated, pinned, "fixture row {name}");
            (name.clone(), generated)
        })
        .collect();
    assert_eq!(postcard::to_allocvec(&rebuilt).unwrap(), FIXTURE);
}

#[test]
fn v20_socket_literals_are_pinned_and_lossless() {
    let rows = fixture();
    let v6 = SocketAddrV6::new(Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, 1), 8080, 7, 42);

    // v19 lost flowinfo and scope_id.
    let legacy = payload(&rows, "socket_v6");
    let legacy_restored: SocketAddrV6 = postcard::from_bytes(legacy).unwrap();
    assert_eq!(legacy_restored.flowinfo(), 0);
    assert_eq!(legacy_restored.scope_id(), 0);
    let legacy_v4 = payload(&rows, "socket_v4");
    let legacy_v4_restored: SocketAddrV4 = postcard::from_bytes(legacy_v4).unwrap();
    assert_eq!(
        legacy_v4_restored,
        SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 80)
    );

    // IPv4 sockets have no scoped fields, so the bare type remains supported
    // and keeps the v19 bytes in both roles.
    let v4 = SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 80);
    assert_eq!(v4.encode_key(), legacy_v4);
    assert_eq!(SocketAddrV4::decode_key(legacy_v4).unwrap(), v4);
    assert_eq!(v4.encode_value(), legacy_v4);
    assert_eq!(SocketAddrV4::decode_value(legacy_v4).unwrap(), v4);

    // v20 fixes the fields and pins an independent literal:
    // tag 6, 16 IP bytes, port BE, flowinfo BE, scope_id BE.
    let expected: Vec<u8> = [
        &[6u8][..],
        &[0xfe, 0x80, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1],
        &8080u16.to_be_bytes(),
        &7u32.to_be_bytes(),
        &42u32.to_be_bytes(),
    ]
    .concat();
    assert_eq!(SocketAddrKey(v6.into()).encode_key(), expected);
    assert_eq!(
        SocketAddrKey::decode_key(&expected).unwrap().0,
        SocketAddr::V6(v6)
    );
    assert_eq!(SocketAddrValue(SocketAddr::V6(v6)).encode_value(), expected);
    assert_eq!(
        SocketAddrValue::decode_value(&expected).unwrap().0,
        SocketAddr::V6(v6)
    );

    // v19 encoded distinct flowinfo/scope_id values identically.
    let without_scope = SocketAddrV6::new(*v6.ip(), 8080, 7, 0);
    assert_eq!(
        postcard::to_allocvec(&v6).unwrap(),
        postcard::to_allocvec(&without_scope).unwrap()
    );
    assert_ne!(SocketAddrKey(without_scope.into()).encode_key(), expected);

    assert_eq!(
        SocketAddrKey(SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 80).into())
            .encode_key(),
        [4, 127, 0, 0, 1, 0, 80]
    );
}

#[test]
fn v20_canonical_path_key_is_pinned() {
    let rows = fixture();
    assert_eq!(payload(&rows, "path_single"), b"\x03a/b");
    assert_eq!(payload(&rows, "path_double"), b"\x04a//b");

    let expected = b"a/b";
    assert_eq!(CanonicalPath(PathBuf::from("a/b")).encode_key(), expected);
    assert_eq!(CanonicalPath(PathBuf::from("a//b")).encode_key(), expected);
    let decoded = CanonicalPath::decode_key(expected).unwrap();
    assert_eq!(decoded.0.to_str(), Some("a/b"));
    assert_eq!(decoded, CanonicalPath(PathBuf::from("a/b")));
}

#[test]
fn excluded_types_explain_the_legacy_collisions() {
    let rows = fixture();

    // An exhausted 255..=255 and a fresh 0..=255 share v19 bytes.
    assert_eq!(
        payload(&rows, "range_exhausted"),
        payload(&rows, "range_fresh_wide")
    );
    assert_eq!(payload(&rows, "range_exhausted"), &[0, 255]);

    // Self-describing JSON aliases and cannot be decoded by postcard.
    assert_eq!(payload(&rows, "json_false"), payload(&rows, "json_zero"));
    assert!(matches!(
        postcard::from_bytes::<serde_json::Value>(payload(&rows, "json_zero")),
        Err(postcard::Error::WontImplement)
    ));
}

#[test]
fn incompatible_handle_tags_are_rejected_by_v20() {
    common::setup();

    // A v19 reader would store this type name for a map keyed by PathBuf.
    let legacy_tag = fnv1a64(b"vsdb::basic::mapx::Mapx<std::path::PathBuf, u32>");

    let map = Mapx::<CanonicalPath, u32>::new();
    let mut frame = postcard::to_allocvec(&map).unwrap();
    // postcard bytes encoding: [len][VSTYPE04][tag LE][map id LE][ns LE][extra len].
    assert_eq!(&frame[1..9], b"VSTYPE04");
    let v20_tag = u64::from_le_bytes(frame[9..17].try_into().unwrap());
    assert_ne!(v20_tag, legacy_tag);

    // Presenting a v19-typed frame to the v20 reader is rejected before any
    // row is served or written.
    frame[9..17].copy_from_slice(&legacy_tag.to_le_bytes());
    assert!(postcard::from_bytes::<Mapx<CanonicalPath, u32>>(&frame).is_err());
}

#[test]
fn v20_from_meta_rejects_v19_saved_metadata_without_touching_the_store() {
    common::setup();

    let legacy_tag = fnv1a64(b"vsdb::basic::mapx::Mapx<std::path::PathBuf, u32>");
    let mut map = Mapx::<CanonicalPath, u32>::new();
    map.insert(&CanonicalPath(PathBuf::from("a/b")), &7);
    let id = map.save_meta().unwrap();

    // Replace the saved metadata with the v19 envelope: same map id and
    // namespace, but the type tag a v19 `Mapx<PathBuf, u32>` would have
    // written.
    let meta_path = map.namespace().meta_path(id.map_id);
    let mut frame = postcard::to_allocvec(&map).unwrap();
    frame[9..17].copy_from_slice(&legacy_tag.to_le_bytes());
    std::fs::write(&meta_path, &frame).unwrap();
    let before = std::fs::read(&meta_path).unwrap();

    assert!(Mapx::<CanonicalPath, u32>::from_meta(id).is_err());
    assert_eq!(
        std::fs::read(&meta_path).unwrap(),
        before,
        "the rejected open leaves the metadata untouched"
    );
    assert_eq!(
        map.get(&CanonicalPath(PathBuf::from("a/b"))),
        Some(7),
        "the rejected open leaves stored rows readable"
    );
}

#[test]
fn path_collision_preflight_reports_both_sources_before_the_import_writes() {
    use std::collections::BTreeMap;

    let rows = fixture();
    let single: PathBuf = postcard::from_bytes(payload(&rows, "path_single")).unwrap();
    let double: PathBuf = postcard::from_bytes(payload(&rows, "path_double")).unwrap();
    // A third record that does not collide proves the import still carries
    // unaffected rows through the same batch.
    let sources = [
        (single, 11u32),
        (double, 22u32),
        (PathBuf::from("x/y"), 5u32),
    ];

    // Group by canonical destination key without writing anything. A real
    // importer runs this pass before creating the destination collection.
    let mut grouped: BTreeMap<Vec<u8>, Vec<(PathBuf, u32)>> = BTreeMap::new();
    for (spelling, payload) in sources {
        let key = CanonicalPath(spelling.clone()).encode_key();
        grouped.entry(key).or_default().push((spelling, payload));
    }
    assert_eq!(grouped.len(), 2);
    let collision = grouped.get(b"a/b".as_slice()).expect("collision group");
    assert_eq!(
        collision
            .iter()
            .map(|(spelling, _)| spelling.to_str().unwrap())
            .collect::<Vec<_>>(),
        ["a/b", "a//b"],
        "preflight reports both distinct source spellings"
    );
    assert_eq!(
        collision
            .iter()
            .map(|(_, payload)| *payload)
            .collect::<Vec<_>>(),
        [11, 22],
        "preflight keeps each source payload"
    );
    assert_eq!(grouped.get(b"x/y".as_slice()).unwrap().len(), 1);

    // Resolution is explicit: the larger payload wins for the collision. No
    // destination row exists until this point.
    common::setup();
    let destination_paths: Vec<(&[u8], u32)> = grouped
        .iter()
        .map(|(destination, records)| {
            let resolved = records.iter().map(|(_, payload)| *payload).max().unwrap();
            (destination.as_slice(), resolved)
        })
        .collect();

    let mut imported = Mapx::<CanonicalPath, u32>::new();
    {
        let mut batch = imported.batch();
        for (destination, resolved) in &destination_paths {
            let spelling = std::str::from_utf8(destination).unwrap();
            batch.insert(&CanonicalPath(PathBuf::from(spelling)), resolved);
        }
        batch.commit().unwrap();
    }
    let id = imported.save_meta().unwrap();
    assert_eq!(imported.iter().count(), 2);
    drop(imported);

    // Reopen the destination and compare the resolved payloads.
    let reopened = Mapx::<CanonicalPath, u32>::from_meta(id).unwrap();
    assert_eq!(reopened.iter().count(), 2);
    assert_eq!(
        reopened.get(&CanonicalPath(PathBuf::from("a//b"))),
        Some(22)
    );
    assert_eq!(reopened.get(&CanonicalPath(PathBuf::from("x/y"))), Some(5));
}

#[test]
fn dagmap_child_override_and_deletion_mask_survive_reopen() {
    common::setup();

    // Source node: key 1 is a local override, key 2 is written locally and
    // then removed (a local deletion mask, `[0]` in the node's prefix-2 rows),
    // and key 3 is inherited from the parent. The application journal records
    // both local operations and the inherited view.
    let mut source_root = DagMap::<u64, u32>::new(None);
    source_root.insert(&3, &30);
    let mut source_child = DagMap::new(Some(&mut source_root));
    source_child.insert(&1, &100);
    source_child.insert(&2, &200);
    source_child.remove(&2);
    let exported_override = source_child.get(&1);
    let exported_inherited = source_child.get(&3);
    let exported_masked_key = 2u64;
    assert_eq!(exported_override, Some(100));
    assert_eq!(exported_inherited, Some(30));
    assert_eq!(source_child.get(&exported_masked_key), None);

    // Fresh destination: recreate the topology, then replay each exported
    // local change on its original logical node.
    let mut root = DagMap::<u64, u32>::new(None);
    root.insert(&3, &exported_inherited.unwrap());
    let mut child = DagMap::new(Some(&mut root));
    child.insert(&1, &exported_override.unwrap());
    child.insert(&exported_masked_key, &200);
    child.remove(&exported_masked_key);
    assert_eq!(child.get(&1), Some(100));
    assert_eq!(child.get(&3), Some(30));
    assert_eq!(child.get(&exported_masked_key), None);

    let root_id = root.save_meta().unwrap();
    let child_id = child.save_meta().unwrap();
    drop(child);
    drop(root);

    let mut root = DagMap::<u64, u32>::from_meta(root_id).unwrap();
    let child = DagMap::<u64, u32>::from_meta(child_id).unwrap();
    assert_eq!(child.get(&1), Some(100), "the override survives reopen");
    assert_eq!(
        child.get(&3),
        Some(30),
        "the inherited parent value survives reopen"
    );
    assert_eq!(
        child.get(&exported_masked_key),
        None,
        "the deletion mask survives reopen"
    );

    // The masked key inserted into the parent stays hidden at the child.
    root.insert(&exported_masked_key, &7);
    assert_eq!(root.get(&exported_masked_key), Some(7));
    assert_eq!(child.get(&exported_masked_key), None);
}

#[test]
fn dagmap_typed_metadata_view_rejects_another_schema() {
    common::setup();
    let mut map = DagMap::<u64, u32>::new(None);
    map.insert(&1, &2);
    let id = map.save_meta().unwrap();

    assert!(DagMap::<u64, u16>::from_meta(id).is_err());
    assert_eq!(DagMap::<u64, u32>::from_meta(id).unwrap().get(&1), Some(2));
}

#[test]
fn dagmap_canonical_key_collapses_inherited_visibility() {
    common::setup();

    // The v19 source had parent `a/b -> 10` and a child mask on the distinct
    // spelling `a//b`; the parent value stayed visible through `a/b`. Both
    // spellings canonicalize to one v20 key, so the child mask now hides the
    // inherited value for either spelling. The migration preflight must
    // report this before writing (see docs/upgrade.md).
    let mut root = DagMap::<CanonicalPath, u32>::new(None);
    root.insert(&CanonicalPath(PathBuf::from("a/b")), &10);
    let mut child = DagMap::new(Some(&mut root));
    child.remove(&CanonicalPath(PathBuf::from("a//b")));

    assert_eq!(child.get(&CanonicalPath(PathBuf::from("a/b"))), None);
    assert_eq!(child.get(&CanonicalPath(PathBuf::from("a//b"))), None);
    assert_eq!(root.get(&CanonicalPath(PathBuf::from("a/b"))), Some(10));
}

#[test]
fn versioned_branch_pending_edit_survives_reopen() {
    common::setup();
    let mut map = VerMap::<u64, u32>::new();
    let main = map.main_branch();
    map.insert(main, &1, &10).unwrap();
    let committed = map.commit(main).unwrap();
    let feature = map.create_branch("feature", main).unwrap();

    // The branch's pending value differs from the retained commit value.
    map.insert(feature, &1, &99).unwrap();
    assert_eq!(map.at(committed).unwrap().get(&1), Some(10));
    assert_eq!(map.snapshot(feature).unwrap().get(&1), Some(99));
    assert!(map.has_uncommitted(feature).unwrap());
    assert_eq!(map.diff_uncommitted(feature).unwrap().len(), 1);

    let id = map.save_meta().unwrap();
    drop(map);

    // Reopen with the retained IDs and compare both views.
    let map = VerMap::<u64, u32>::from_meta(id).unwrap();
    assert_eq!(map.at(committed).unwrap().get(&1), Some(10));
    assert_eq!(map.snapshot(feature).unwrap().get(&1), Some(99));
    assert!(map.has_uncommitted(feature).unwrap());
    assert_eq!(map.diff_uncommitted(feature).unwrap().len(), 1);
}

#[test]
fn versioned_export_replays_into_a_fresh_store_with_remapped_ids() {
    use std::collections::BTreeMap;
    use vsdb::DiffEntry;

    common::setup();

    // Source: a committed value on main and a different pending value on a
    // branch forked from that commit.
    let mut source = VerMap::<u64, u32>::new();
    let source_main = source.main_branch();
    source.insert(source_main, &1, &10).unwrap();
    let source_commit = source.commit(source_main).unwrap();
    let source_feature = source.create_branch("feature", source_main).unwrap();
    source.insert(source_feature, &1, &99).unwrap();

    // Export every retained view and the parent relationships, not just the
    // final values.
    let source_branches = source.list_branches();
    assert_eq!(
        source_branches
            .iter()
            .map(|(_, name)| name.as_str())
            .collect::<Vec<_>>(),
        ["main", "feature"]
    );
    let exported_commit = source.at(source_commit).unwrap().get(&1);
    let exported_branch = source.snapshot(source_feature).unwrap().get(&1);
    let exported_pending = source.diff_uncommitted(source_feature).unwrap();
    assert_eq!(exported_commit, Some(10));
    assert_eq!(exported_branch, Some(99));
    assert_eq!(exported_pending.len(), 1);

    // Replay committed history first, then the pending edits, into a fresh
    // store. The application records each old-to-new ID mapping.
    let mut dest = VerMap::<u64, u32>::new();
    let dest_main = dest.main_branch();

    // Force distinct destination allocations: a fresh store starts its own
    // counters, so without these steps the imported commit and branch would
    // reuse the source IDs. Allocate them on a scratch branch so the imported
    // commit keeps the source's empty parent list.
    let scratch_branch = dest.create_branch("scratch", dest_main).unwrap();
    let allocation_commit = dest.commit(scratch_branch).unwrap();

    let source_commit_record = source.get_commit(source_commit).unwrap();
    assert!(source_commit_record.parents().is_empty());
    for (key, value) in source.at(source_commit).unwrap().iter() {
        dest.insert(dest_main, &key, &value).unwrap();
    }
    let dest_commit = dest.commit(dest_main).unwrap();

    let dest_feature = dest.create_branch("feature", dest_main).unwrap();
    for entry in &exported_pending {
        match entry {
            DiffEntry::Added { key, value }
            | DiffEntry::Modified {
                key,
                new_value: value,
                ..
            } => {
                dest.insert(dest_feature, key, value).unwrap();
            }
            DiffEntry::Removed { key, .. } => {
                dest.remove(dest_feature, key).unwrap();
            }
        }
    }

    let source_main_snapshot: BTreeMap<u64, u32> =
        source.snapshot(source_main).unwrap().iter().collect();
    let dest_main_snapshot: BTreeMap<u64, u32> =
        dest.snapshot(dest_main).unwrap().iter().collect();
    assert_eq!(dest_main_snapshot, source_main_snapshot);

    // Both destination allocations must differ from their source IDs.
    assert_ne!(source_commit, dest_commit, "retained commit id was reused");
    assert_ne!(source_feature, dest_feature, "feature branch id was reused");
    assert_ne!(source_commit.raw(), dest_commit.raw());
    assert_ne!(source_feature.raw(), dest_feature.raw());

    // Persist source application references before translating them.
    let mut source_refs = Mapx::<String, u64>::new();
    source_refs.insert(&"retained_commit".to_string(), &source_commit.raw());
    source_refs.insert(&"feature_branch".to_string(), &source_feature.raw());
    let source_refs_id = source_refs.save_meta().unwrap();
    drop(source_refs);
    let source_refs = Mapx::<String, u64>::from_meta(source_refs_id).unwrap();
    let mut commit_ids = BTreeMap::new();
    commit_ids.insert(source_commit, dest_commit);
    let mut branch_ids = BTreeMap::new();
    branch_ids.insert(source_feature, dest_feature);
    let source_commit_ref =
        CommitId::from_raw(source_refs.get("retained_commit").unwrap());
    let source_branch_ref =
        BranchId::from_raw(source_refs.get("feature_branch").unwrap());
    let mut refs = Mapx::<String, u64>::new();
    refs.insert(
        &"retained_commit".to_string(),
        &commit_ids[&source_commit_ref].raw(),
    );
    refs.insert(
        &"feature_branch".to_string(),
        &branch_ids[&source_branch_ref].raw(),
    );
    let refs_id = refs.save_meta().unwrap();
    dest.delete_branch(scratch_branch).unwrap();

    // Compare every retained view with the source values through the mapped
    // IDs.
    assert_eq!(
        dest.at(commit_ids[&source_commit]).unwrap().get(&1),
        exported_commit
    );
    assert_eq!(
        dest.snapshot(branch_ids[&source_feature]).unwrap().get(&1),
        exported_branch
    );
    assert!(dest.has_uncommitted(branch_ids[&source_feature]).unwrap());
    assert_eq!(
        dest.diff_uncommitted(branch_ids[&source_feature])
            .unwrap()
            .len(),
        1
    );

    // Reopen the destination from its saved metadata and read the rewritten
    // application references back.
    let dest_id = dest.save_meta().unwrap();
    drop(dest);
    let dest = VerMap::<u64, u32>::from_meta(dest_id).unwrap();
    let refs = Mapx::<String, u64>::from_meta(refs_id).unwrap();
    let mapped_commit = CommitId::from_raw(refs.get("retained_commit").unwrap());
    let mapped_branch = BranchId::from_raw(refs.get("feature_branch").unwrap());
    assert_eq!(mapped_commit, dest_commit);
    assert_eq!(mapped_branch, dest_feature);

    // The rewritten references retrieve the expected feature snapshot and
    // retained commit view.
    assert_eq!(dest.at(mapped_commit).unwrap().get(&1), exported_commit);
    assert_eq!(
        dest.snapshot(mapped_branch).unwrap().get(&1),
        exported_branch
    );
    assert!(dest.has_uncommitted(mapped_branch).unwrap());
    assert_eq!(dest.diff_uncommitted(mapped_branch).unwrap().len(), 1);

    // Independently compare the reopened main branch snapshot with the export.
    let reopened_main: BTreeMap<u64, u32> =
        dest.snapshot(dest.main_branch()).unwrap().iter().collect();
    assert_eq!(reopened_main, source_main_snapshot);

    let mut branches = dest.list_branches();
    branches.sort_by(|a, b| a.1.cmp(&b.1));
    assert_eq!(
        branches,
        vec![
            (dest_feature, "feature".to_string()),
            (dest_main, "main".to_string())
        ]
    );
    assert!(dest.get_commit(allocation_commit).is_none());
    for (source_branch, branch) in
        [(source_main, dest_main), (source_feature, mapped_branch)]
    {
        let commits: Vec<_> = dest
            .log(branch)
            .unwrap()
            .iter()
            .map(|commit| commit.id())
            .collect();
        let expected: Vec<_> = source
            .log(source_branch)
            .unwrap()
            .iter()
            .map(|commit| commit_ids[&commit.id()])
            .collect();
        assert_eq!(commits, expected);
    }

    // The destination-only allocation must not parent the imported commit.
    let imported_commit = dest.get_commit(mapped_commit).unwrap();
    assert!(imported_commit.parents().is_empty());
}

#[test]
fn vecdex_export_replays_into_a_fresh_store_and_reopens() {
    common::setup();
    let config = HnswConfig {
        dim: 2,
        m: 8,
        m_max0: 16,
        ef_construction: 64,
        ef_search: 41,
    };
    let query = vec![1.0f32, 0.0];

    let mut source =
        VecDexDyn::<u64>::new_with_metric(MetricKind::Cosine, config.clone()).unwrap();
    source.insert(&1, &[1.0, 0.1]).unwrap();
    source.insert(&2, &[10.0, 0.0]).unwrap();
    // A later beam update must be reflected by the export, not the creation
    // default.
    source.set_ef_search(137).unwrap();

    // The export record carries the dimension, metric and graph settings,
    // including the live search beam.
    let exported_config = source.config();
    let exported_metric = source.metric();
    let exported: Vec<(u64, Vec<f32>)> = source.iter().collect();
    assert_eq!(exported_config.dim, 2);
    assert_eq!(exported_config.m, 8);
    assert_eq!(exported_config.m_max0, 16);
    assert_eq!(exported_config.ef_construction, 64);
    assert_eq!(exported_config.ef_search, 137);
    assert_eq!(exported_metric, MetricKind::Cosine);

    let expected = source
        .search(&query, 1)
        .unwrap()
        .first()
        .map(|(key, _)| *key);
    assert_eq!(
        expected,
        Some(2),
        "cosine favors the vector with the same direction"
    );

    // Calculate the nearest neighbors directly over every exported vector.
    let exhaustive_cosine = exported
        .iter()
        .min_by(|(_, a), (_, b)| {
            let distance = |v: &[f32]| {
                let dot: f32 = v.iter().zip(&query).map(|(x, y)| x * y).sum();
                let norm = v.iter().map(|x| x * x).sum::<f32>().sqrt();
                1.0 - dot / norm
            };
            distance(a).total_cmp(&distance(b))
        })
        .unwrap()
        .0;
    let exhaustive_l2 = exported
        .iter()
        .min_by(|(_, a), (_, b)| {
            let distance = |v: &[f32]| {
                v.iter()
                    .zip(&query)
                    .map(|(x, y)| (x - y).powi(2))
                    .sum::<f32>()
            };
            distance(a).total_cmp(&distance(b))
        })
        .unwrap()
        .0;
    assert_eq!((exhaustive_cosine, exhaustive_l2), (2, 1));

    // The expected nearest neighbor differs under L2, so the migrated search
    // result really depends on the exported metric.
    let mut l2 =
        VecDexDyn::<u64>::new_with_metric(MetricKind::L2, exported_config.clone())
            .unwrap();
    for (key, vector) in &exported {
        l2.insert(key, vector).unwrap();
    }
    assert_eq!(
        l2.search(&query, 1).unwrap().first().map(|(key, _)| *key),
        Some(1),
        "L2 favors the geometrically closer vector"
    );

    // Construct the destination from the exported settings, then reopen it.
    let mut dest =
        VecDexDyn::<u64>::new_with_metric(exported_metric, exported_config.clone())
            .unwrap();
    for (key, vector) in &exported {
        dest.insert(key, vector).unwrap();
    }
    let dest_id = dest.save_meta().unwrap();
    drop(dest);

    let reopened = VecDexDyn::<u64>::from_meta(dest_id).unwrap();
    assert_eq!(reopened.len(), exported.len() as u64);
    for (key, vector) in &exported {
        assert_eq!(reopened.get(key), Some(vector.clone()));
    }
    assert_eq!(reopened.iter().count(), exported.len());
    let reopened_config = reopened.config();
    assert_eq!(reopened_config.dim, exported_config.dim);
    assert_eq!(reopened_config.m, exported_config.m);
    assert_eq!(reopened_config.m_max0, exported_config.m_max0);
    assert_eq!(
        reopened_config.ef_construction,
        exported_config.ef_construction
    );
    assert_eq!(reopened_config.ef_search, exported_config.ef_search);
    assert_eq!(reopened.metric(), exported_metric);
    assert_eq!(
        reopened
            .search(&query, 1)
            .unwrap()
            .first()
            .map(|(key, _)| *key),
        expected
    );

    // An empty index keeps its dimension and settings through the migration.
    let empty_config = HnswConfig {
        dim: 3,
        m: 4,
        m_max0: 8,
        ef_construction: 16,
        ef_search: 77,
    };
    let empty =
        VecDexDyn::<u64>::new_with_metric(MetricKind::L2, empty_config.clone()).unwrap();
    let exported_empty_config = empty.config();
    let exported_empty_metric = empty.metric();
    assert!(empty.is_empty());
    assert_eq!(exported_empty_config.dim, 3);
    assert_eq!(exported_empty_config.ef_search, 77);
    drop(empty);

    let empty_dest =
        VecDexDyn::<u64>::new_with_metric(exported_empty_metric, exported_empty_config)
            .unwrap();
    let empty_id = empty_dest.save_meta().unwrap();
    drop(empty_dest);

    let reopened_empty = VecDexDyn::<u64>::from_meta(empty_id).unwrap();
    assert_eq!(reopened_empty.len(), 0);
    let reopened_empty_config = reopened_empty.config();
    assert_eq!(reopened_empty_config.dim, 3);
    assert_eq!(reopened_empty_config.m, 4);
    assert_eq!(reopened_empty_config.m_max0, 8);
    assert_eq!(reopened_empty_config.ef_construction, 16);
    assert_eq!(reopened_empty_config.ef_search, 77);
    // An empty index has no query to reveal a substituted metric.
    assert_eq!(reopened_empty.metric(), exported_empty_metric);
}

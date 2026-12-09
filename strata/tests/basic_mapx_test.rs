mod common;

use serde::{Deserialize, Serialize};
use std::{
    net::{Ipv6Addr, SocketAddrV6},
    path::PathBuf,
};
use vsdb::{CanonicalPath, DagMap, Mapx, SocketAddrKey, SocketAddrValue, ValueEnDe};

#[derive(Serialize, Deserialize, Default, Debug, Eq, PartialEq, Clone)]
struct SampleBlock {
    idx: usize,
    data: Vec<usize>,
}
vsdb::impl_lossless_value!(SampleBlock);

fn gen_sample(idx: usize) -> SampleBlock {
    SampleBlock {
        idx,
        data: vec![idx],
    }
}

#[test]
fn basic_cases() {
    let cnt = 200;
    common::setup();

    let hdr = {
        let mut hdr_i = Mapx::new();

        (0..cnt).for_each(|i| {
            assert!(hdr_i.get(&i).is_none());
        });

        (0..cnt).map(|i| (i, gen_sample(i))).for_each(|(i, b)| {
            hdr_i.entry(&i).or_insert(b.clone());
            assert_eq!(hdr_i.get(&i).unwrap().idx, i);
            hdr_i.remove(&i);
            assert!(hdr_i.get(&i).is_none());
            hdr_i.insert(&i, &b);
            hdr_i.insert(&i, &b);
        });

        <Mapx<usize, SampleBlock> as ValueEnDe>::encode_value(&hdr_i)
    };

    let mut reloaded =
        <Mapx<usize, SampleBlock> as ValueEnDe>::decode_value(&hdr).unwrap();

    (0..cnt).for_each(|i| {
        assert_eq!(i, reloaded.get(&i).unwrap().idx);
    });

    (1..cnt).for_each(|i| {
        reloaded.get_mut(&i).unwrap().idx = 1 + i;
        assert_eq!(reloaded.get(&i).unwrap().idx, 1 + i);
        assert!(reloaded.contains_key(&i));
        reloaded.remove(&i);
        assert!(!reloaded.contains_key(&i));
    });

    reloaded.clear();
}

fn path(spelling: &str) -> CanonicalPath {
    CanonicalPath(PathBuf::from(spelling))
}

#[test]
fn scoped_sockets_keep_distinct_rows() {
    common::setup();
    let mut sockets = Mapx::<SocketAddrKey, u32>::new();
    let a = SocketAddrV6::new(Ipv6Addr::LOCALHOST, 443, 1, 10);
    let b = SocketAddrV6::new(Ipv6Addr::LOCALHOST, 443, 2, 10);
    let c = SocketAddrV6::new(Ipv6Addr::LOCALHOST, 443, 1, 11);

    // A single batch stores distinct scoped sockets with separate payloads.
    let mut batch = sockets.batch();
    batch.insert(&SocketAddrKey(a.into()), &1);
    batch.insert(&SocketAddrKey(b.into()), &2);
    batch.insert(&SocketAddrKey(c.into()), &3);
    batch.commit().unwrap();

    for (address, payload) in [(a, 1), (b, 2), (c, 3)] {
        assert_eq!(sockets.get(&SocketAddrKey(address.into())), Some(payload));
    }
    assert_eq!(sockets.iter().count(), 3);

    // Socket values round-trip through a fetched row, including the scope.
    let mut values = Mapx::<u32, SocketAddrValue>::new();
    values.insert(&1, &SocketAddrValue(b.into()));
    assert_eq!(values.get(&1), Some(SocketAddrValue(b.into())));
}

#[test]
fn canonical_path_spellings_share_one_row_and_batches_resolve_to_the_last_value() {
    common::setup();
    let mut paths = Mapx::<CanonicalPath, u32>::new();
    let mut batch = paths.batch();
    batch.insert(&path("a/b"), &1);
    batch.insert(&path("a//b"), &2);
    batch.commit().unwrap();

    assert_eq!(paths.iter().count(), 1);
    assert_eq!(paths.get(&path("a/b")), Some(2));
    assert_eq!(paths.get(&path("a//b")), Some(2));

    let mut root = DagMap::<CanonicalPath, u32>::new(None);
    root.insert(&path("a/b"), &10);
    let mut child = DagMap::new(Some(&mut root));
    child.insert(&path("a//b"), &20);
    assert_eq!(child.get(&path("a/b")), Some(20));
    assert_eq!(root.get(&path("a/b")), Some(10));
}

//! Reproducible two-process compatibility and migration harness.
//!
//! This file is a documentation artifact, not a workspace test target. Copy it
//! into a scratch crate and build it twice:
//!
//! * without the `v20` feature against the sealed v19.0.9 sources at revision
//!   `3ae82d5c2b4795d70dbfc314cebd5de62461e256` (the repository baseline);
//! * with `--features v20` against the v20 candidate workspace.
//!
//! The scratch `Cargo.toml` needs the `alloc` feature of `postcard` (for
//! `to_allocvec`), `serde` with `derive`, and `serde_json`:
//!
//! ```toml
//! [package]
//! name = "compat_driver"
//! version = "0.0.0"
//! edition = "2024"
//!
//! [features]
//! v20 = []
//!
//! [dependencies]
//! vsdb = { path = "/path/to/sealed-or-candidate/strata" }
//! postcard = { version = "1", features = ["alloc"] }
//! serde = { version = "1", features = ["derive"] }
//! serde_json = "1"
//! ```
//!
//! Set `VSDB_BASE_DIR` only through the base-directory arguments: every mode
//! configures the universe itself and must run in its own process. Use
//! disposable store copies; the harness never points at a live universe.
//! Allocate `SCRATCH=$(mktemp -d /tmp/vsdb-compat.XXXXXX)` and remove it when
//! done; every example below places its stores and records beneath it.
//!
//! # Two-process contract
//!
//! Both versions run the same binary shape. The `v20` feature selects the
//! new `CanonicalPath` key where the v19 build uses `PathBuf`, so the same
//! `populate` / `reject` pair writes one version and reads with the other.
//!
//! ```text
//! # Order A: v20 writes, v19 reads/updates, v20 verifies.
//! v20-driver populate        "$SCRATCH"/case-a/store "$SCRATCH"/case-a/records
//! v19-driver open-update     "$SCRATCH"/case-a/store "$SCRATCH"/case-a/records
//! v20-driver verify-update   "$SCRATCH"/case-a/store "$SCRATCH"/case-a/records
//!
//! # Order B: v19 writes, v20 reads/updates, v19 verifies.
//! v19-driver populate        "$SCRATCH"/case-b/store "$SCRATCH"/case-b/records
//! v20-driver open-update     "$SCRATCH"/case-b/store "$SCRATCH"/case-b/records
//! v19-driver verify-update   "$SCRATCH"/case-b/store "$SCRATCH"/case-b/records
//!
//! # Rejection with a same-store positive control, then an inventory check by
//! # the original writer.
//! v20-driver populate        "$SCRATCH"/case-c/store "$SCRATCH"/case-c/records
//! v19-driver reject          "$SCRATCH"/case-c/store "$SCRATCH"/case-c/records
//! v20-driver check-inventory "$SCRATCH"/case-c/store "$SCRATCH"/case-c/records
//! ```
//!
//! `reject` exits zero only when the genuine incompatible handles and saved
//! metadata are refused *and* the same-store compatible control still serves
//! its rows. `check-inventory` reopens with the original writer and compares
//! every stored row and metadata file with the pre-rejection inventory.
//!
//! # Reverse reader with frame and store validation
//!
//! `write-bad-key-handle` (v20) saves a genuine `Mapx<CanonicalPath, u32>`
//! handle and records its type tag. `reverse-reader` (v19) validates the frame,
//! checks that the referenced metadata exists in the store, opens a compatible
//! handle from the same store as a positive control, and only then accepts the
//! rejection.
//!
//! Define the disposable paths used by this section:
//!
//! ```text
//! S="$SCRATCH"/reverse/store
//! R="$SCRATCH"/reverse/records
//!
//! v19-driver populate            "$S" "$R"
//! v20-driver write-bad-key-handle "$S" "$R/bad_key.handle" "$R/bad_key.tag"
//! v19-driver reverse-reader       "$R/bad_key.handle" "$S" "$R/control_map.handle"
//! ```
//!
//! Negative cases that must exit nonzero: a compatible v19 handle submitted as
//! the rejection case, a missing store, an empty file, and a malformed frame.
//!
//! # v19 export and v20 fresh-store import
//!
//! ```text
//! v19-driver seed-export  "$V19" "$R/seed.json"
//! v19-driver export       "$V19" "$R/seed.json" "$R/export.json"
//! v20-driver import       "$R/export.json" "$FRESH"
//! # The unresolved path collision exits nonzero and writes nothing.
//! v20-driver import       "$R/export.json" "$FRESH" --resolve-last
//! v20-driver verify-import "$R/export.json" "$FRESH"
//! ```

use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{
    collections::BTreeMap,
    env,
    error::Error,
    fs,
    path::{Path, PathBuf},
};
#[cfg(not(feature = "v20"))]
use std::net::{Ipv4Addr, SocketAddrV4};
use std::net::{Ipv6Addr, SocketAddrV6};
#[cfg(feature = "v20")]
use std::net::SocketAddr;

use vsdb::{
    BranchId, CommitId, DagMap, DiffEntry, HnswConfig, InstanceId, KeyEnDe, Mapx, MapxRaw,
    MetricKind, ValueEnDe, VecDexCosine, VecDexDyn, VecDexL2, VerMap, VsdbOptions,
    vsdb_configure,
};

#[cfg(feature = "v20")]
use vsdb::{CanonicalPath, SocketAddrValue};

#[cfg(feature = "v20")]
type SocketValue = SocketAddrValue;
#[cfg(not(feature = "v20"))]
type SocketValue = SocketAddrV6;

fn socket_value() -> SocketValue {
    let addr = SocketAddrV6::new(Ipv6Addr::LOCALHOST, 8080, 42, 7);
    #[cfg(feature = "v20")]
    { SocketAddrValue(SocketAddr::V6(addr)) }
    #[cfg(not(feature = "v20"))]
    { addr }
}

/// The path-key type this build stores. v20 removed the blanket `PathBuf`
/// codec, so the candidate build uses the explicit newtype.
#[cfg(feature = "v20")]
type PathKey = CanonicalPath;
#[cfg(not(feature = "v20"))]
type PathKey = PathBuf;

fn socket_inventory(value: SocketValue) -> String {
    #[cfg(feature = "v20")]
    let value = match value.0 {
        SocketAddr::V6(addr) => addr,
        SocketAddr::V4(_) => return "unexpected IPv4 socket".into(),
    };
    format!("{:?}", (value.ip(), value.port(), value.flowinfo(), value.scope_id()))
}

fn path_key(spelling: &str) -> PathKey {
    #[cfg(feature = "v20")]
    {
        CanonicalPath(PathBuf::from(spelling))
    }
    #[cfg(not(feature = "v20"))]
    {
        PathBuf::from(spelling)
    }
}

fn path_key_text(path: &PathKey) -> String {
    #[cfg(feature = "v20")]
    {
        path.0.to_string_lossy().into_owned()
    }
    #[cfg(not(feature = "v20"))]
    {
        path.to_string_lossy().into_owned()
    }
}

fn version() -> &'static str {
    if cfg!(feature = "v20") {
        "v20"
    } else {
        "v19.0.9"
    }
}

fn fnv1a64(bytes: &[u8]) -> u64 {
    const OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    const PRIME: u64 = 0x0100_0000_01b3;
    bytes.iter().fold(OFFSET, |hash, &byte| {
        (hash ^ u64::from(byte)).wrapping_mul(PRIME)
    })
}

#[cfg(feature = "v20")]
fn type_tag<T: ?Sized>() -> u64 {
    fnv1a64(std::any::type_name::<T>().as_bytes())
}

fn read_bytes(path: &Path) -> Result<Vec<u8>, Box<dyn Error>> {
    Ok(fs::read(path)?)
}

fn write_bytes(path: &Path, bytes: &[u8]) -> Result<(), Box<dyn Error>> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(path, bytes)?;
    Ok(())
}

fn read_postcard<T: DeserializeOwned>(path: &Path) -> Result<T, Box<dyn Error>> {
    Ok(postcard::from_bytes(&read_bytes(path)?)?)
}

fn write_postcard<T: Serialize>(path: &Path, value: &T) -> Result<(), Box<dyn Error>> {
    write_bytes(path, &postcard::to_allocvec(value)?)
}

fn read_json<T: DeserializeOwned>(path: &Path) -> Result<T, Box<dyn Error>> {
    Ok(serde_json::from_slice(&read_bytes(path)?)?)
}

fn write_json<T: Serialize>(path: &Path, value: &T) -> Result<(), Box<dyn Error>> {
    write_bytes(path, &serde_json::to_vec_pretty(value)?)
}

fn config_writable(base: &Path) -> Result<(), Box<dyn Error>> {
    vsdb_configure(VsdbOptions::new(base))?;
    Ok(())
}

fn config_read_only(base: &Path) -> Result<(), Box<dyn Error>> {
    vsdb_configure(VsdbOptions::read_only(base))?;
    Ok(())
}

/// Opens the raw rows behind a typed store by its prefix identity. This is the
/// read-only helper the migration guide describes for a version-pinned
/// exporter; it never writes.
fn raw_at(id: InstanceId) -> Result<MapxRaw, Box<dyn Error>> {
    let mut frame = [0u8; 24];
    frame[..8].copy_from_slice(b"VSMAPX02");
    frame[8..16].copy_from_slice(&id.map_id.to_le_bytes());
    frame[16..24].copy_from_slice(&id.ns.unwrap_or_default().to_le_bytes());
    Ok(MapxRaw::from_prefix_meta(&frame)?)
}

////////////////////////////////////////////////////////////////////////////
// Per-version compatible and incompatible stores
////////////////////////////////////////////////////////////////////////////

#[derive(Default, Serialize, Deserialize)]
struct StoredIds {
    version: String,
    control_map: Option<InstanceId>,
    control_dag: Option<InstanceId>,
    control_vec: Option<InstanceId>,
    key_schema: Option<InstanceId>,
    value_schema: Option<InstanceId>,
    nested: Option<InstanceId>,
    dag_schema: Option<InstanceId>,
    vec_schema: Option<InstanceId>,
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct Inventory {
    control_map: Vec<(u64, String)>,
    control_dag: Vec<(u64, Option<u32>)>,
    control_vec: Vec<(u64, Vec<f32>)>,
    // The rejected collections are reopened with the original writer too, so a
    // rejected open that changed their rows cannot pass the check.
    key_schema: Vec<(String, u32)>,
    value_schema: Vec<(u64, String)>,
    nested: Vec<(u64, Vec<(String, u32)>)>,
    // Every local row of the rejected DagMap, so an added override or mask
    // cannot escape the post-rejection comparison.
    dag_schema: Vec<(String, Option<u32>)>,
    vec_schema: Vec<(u64, Vec<f32>)>,
    meta_hashes: BTreeMap<String, u64>,
    handle_hashes: BTreeMap<String, u64>,
}

fn small_vec_config(dim: usize) -> HnswConfig {
    HnswConfig {
        m: 8,
        m_max0: 16,
        ef_construction: 64,
        ef_search: 32,
        dim,
    }
}

fn populate(base: &Path, dir: &Path) -> Result<(), Box<dyn Error>> {
    config_writable(base)?;
    fs::create_dir_all(dir)?;
    let mut ids = StoredIds {
        version: version().into(),
        ..StoredIds::default()
    };

    // Compatible rows, batch-inserted through public operations.
    let mut map = Mapx::<u64, String>::new();
    {
        let mut batch = map.batch();
        batch.insert(&1, &"one".to_string());
        batch.insert(&2, &"two".to_string());
        batch.commit()?;
    }
    ids.control_map = Some(map.save_meta()?);
    write_postcard(&dir.join("control_map.handle"), &map)?;

    let mut dag = DagMap::<u64, u32>::new(None);
    dag.insert(&5, &50);
    ids.control_dag = Some(dag.save_meta()?);
    write_postcard(&dir.join("control_dag.handle"), &dag)?;

    let mut vectors = VecDexDyn::<u64>::new_with_metric(
        MetricKind::L2,
        small_vec_config(2),
    )?;
    vectors.insert_batch(&[(10, vec![1.0, 0.0]), (11, vec![0.0, 1.0])])?;
    ids.control_vec = Some(vectors.save_meta()?);
    write_postcard(&dir.join("control_vec.handle"), &vectors)?;

    // Incompatible key schema: the writer's path type, read by the other
    // version's path type.
    let mut keyed = Mapx::<PathKey, u32>::new();
    keyed.insert(&path_key("a/b"), &11);
    ids.key_schema = Some(keyed.save_meta()?);
    write_postcard(&dir.join("key_schema.handle"), &keyed)?;

    // The socket value codec changed in v20.
    let mut valued = Mapx::<u64, SocketValue>::new();
    valued.insert(&1, &socket_value());
    ids.value_schema = Some(valued.save_meta()?);
    write_postcard(&dir.join("value_schema.handle"), &valued)?;

    // Incompatible nested type: a typed handle stored as an outer value.
    let mut inner = Mapx::<PathKey, u32>::new();
    inner.insert(&path_key("a/b"), &7);
    inner.save_meta()?;
    let mut nested = Mapx::<u64, Mapx<PathKey, u32>>::new();
    nested.insert(&1, &inner);
    ids.nested = Some(nested.save_meta()?);
    write_postcard(&dir.join("nested.handle"), &nested)?;

    // Incompatible DagMap typed metadata view.
    let mut dag_schema = DagMap::<PathKey, u32>::new(None);
    dag_schema.insert(&path_key("a/b"), &1);
    ids.dag_schema = Some(dag_schema.save_meta()?);
    write_postcard(&dir.join("dag_schema.handle"), &dag_schema)?;

    // Incompatible VecDex schema: the metric is part of the persisted type.
    let mut vec_schema = VecDexL2::<u64>::new(small_vec_config(2))?;
    vec_schema.insert(&1, &[1.0, 0.0])?;
    ids.vec_schema = Some(vec_schema.save_meta()?);
    write_postcard(&dir.join("vec_schema.handle"), &vec_schema)?;

    // Force a durable image before the other process reads it.
    vsdb::vsdb_flush();
    drop((vectors, vec_schema, nested, inner, keyed, valued, dag_schema, dag, map));

    write_json(&dir.join("state.json"), &ids)?;
    write_json(&dir.join("inventory.json"), &capture_inventory(base, dir)?)?;
    println!("{} populated {}", version(), base.display());
    Ok(())
}

fn mutate_control_dag(base: &Path, dir: &Path) -> Result<(), Box<dyn Error>> {
    config_writable(base)?;
    let mut dag: DagMap<u64, u32> = read_postcard(&dir.join("control_dag.handle"))?;
    dag.insert(&8, &88);
    vsdb::vsdb_flush();
    Ok(())
}

fn capture_inventory(base: &Path, dir: &Path) -> Result<Inventory, Box<dyn Error>> {
    let mut inventory = Inventory {
        control_map: Vec::new(),
        control_dag: Vec::new(),
        control_vec: Vec::new(),
        key_schema: Vec::new(),
        value_schema: Vec::new(),
        nested: Vec::new(),
        dag_schema: Vec::new(),
        vec_schema: Vec::new(),
        meta_hashes: BTreeMap::new(),
        handle_hashes: BTreeMap::new(),
    };
    // Compatible rows the other version is allowed to touch.
    let map: Mapx<u64, String> = read_postcard(&dir.join("control_map.handle"))?;
    inventory.control_map = map.iter().collect();
    let dag: DagMap<u64, u32> = read_postcard(&dir.join("control_dag.handle"))?;
    inventory.control_dag = decode_raw_rows_with_masks(dag.instance_id())?;
    let vec_index: VecDexDyn<u64> =
        read_postcard(&dir.join("control_vec.handle"))?;
    inventory.control_vec = vec_index.iter().collect();

    // Reopen the rejected collections with the original writer. The other
    // version must not have changed any row even though it refused each open.
    let keyed: Mapx<PathKey, u32> = read_postcard(&dir.join("key_schema.handle"))?;
    inventory.key_schema = keyed
        .iter()
        .map(|(key, value)| (path_key_text(&key), value))
        .collect();
    let valued: Mapx<u64, SocketValue> = read_postcard(&dir.join("value_schema.handle"))?;
    inventory.value_schema = valued.iter().map(|(k, v)| (k, socket_inventory(v))).collect();
    let nested: Mapx<u64, Mapx<PathKey, u32>> =
        read_postcard(&dir.join("nested.handle"))?;
    inventory.nested = nested
        .iter()
        .map(|(id, inner)| {
            let rows = inner
                .iter()
                .map(|(key, value)| (path_key_text(&key), value))
                .collect();
            (id, rows)
        })
        .collect();
    let dag_schema: DagMap<PathKey, u32> =
        read_postcard(&dir.join("dag_schema.handle"))?;
    inventory.dag_schema = capture_dag_rows(dag_schema.instance_id())?;
    let vec_schema: VecDexL2<u64> =
        read_postcard(&dir.join("vec_schema.handle"))?;
    inventory.vec_schema = vec_schema.iter().collect();

    // Only saved metadata is compared. Opening a handle does not rewrite
    // these files, so a read-only reopen produces the same hashes.
    let meta_dir = base.join("__SYSTEM__").join("__instance_meta__");
    if meta_dir.is_dir() {
        collect_hashes(&meta_dir, base, &mut inventory.meta_hashes)?;
    }
    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        if path.extension().and_then(|ext| ext.to_str()) == Some("handle") {
            let name = path
                .file_name()
                .and_then(|name| name.to_str())
                .unwrap_or_default()
                .to_string();
            inventory
                .handle_hashes
                .insert(name, fnv1a64(&fs::read(&path)?));
        }
    }
    Ok(inventory)
}

/// Reads every local override and mask of a DagMap node from its raw store.
///
/// The typed view has no iterator, so the inventory enumerates the node's
/// prefix-2 rows directly. A row added after a rejected open changes this
/// list even though the node's visible lookup of a known key would not.
fn capture_dag_rows(
    id: InstanceId,
) -> Result<Vec<(String, Option<u32>)>, Box<dyn Error>> {
    let raw = raw_at(id)?;
    let mut rows = Vec::new();
    for (key, value) in raw.iter() {
        if key.first() != Some(&2) {
            continue;
        }
        let logical = key
            .get(1..)
            .filter(|bytes| !bytes.is_empty())
            .ok_or("DagMap prefix-2 row has no logical key")?;
        let path = PathKey::decode_key(logical)?;
        let decoded = if value == [0] {
            None
        } else if value.first() == Some(&1) {
            Some(u32::decode_value(&value[1..])?)
        } else {
            return Err(format!(
                "DagMap row for {logical:?} has an unrecognized value encoding {value:?}"
            )
            .into());
        };
        rows.push((path_key_text(&path), decoded));
    }
    rows.sort();
    Ok(rows)
}

fn collect_hashes(
    path: &Path,
    base: &Path,
    out: &mut BTreeMap<String, u64>,
) -> Result<(), Box<dyn Error>> {
    if path.is_dir() {
        for entry in fs::read_dir(path)? {
            collect_hashes(&entry?.path(), base, out)?;
        }
    } else {
        let relative = path.strip_prefix(base).unwrap_or(path);
        if let Some(name) = relative.to_str() {
            out.insert(name.to_string(), fnv1a64(&fs::read(path)?));
        }
    }
    Ok(())
}

fn open_update(base: &Path, dir: &Path) -> Result<(), Box<dyn Error>> {
    config_writable(base)?;
    let ids: StoredIds = read_json(&dir.join("state.json"))?;

    // Fetch through a saved handle and through saved metadata. Both views must
    // serve the expected rows.
    let map: Mapx<u64, String> = read_postcard(&dir.join("control_map.handle"))?;
    assert_eq!(map.get(&1), Some("one".to_string()));
    assert_eq!(map.get(&2), Some("two".to_string()));
    let id = ids.control_map.ok_or("missing control map id")?;
    let mut map_meta = Mapx::<u64, String>::from_meta(id)?;
    assert_eq!(map_meta.get(&1), Some("one".to_string()));

    let dag: DagMap<u64, u32> = read_postcard(&dir.join("control_dag.handle"))?;
    assert_eq!(dag.get(&5), Some(50));
    let dag_id = ids.control_dag.ok_or("missing control dag id")?;
    let mut dag_meta = DagMap::<u64, u32>::from_meta(dag_id)?;
    assert_eq!(dag_meta.get(&5), Some(50));

    let vectors: VecDexDyn<u64> =
        read_postcard(&dir.join("control_vec.handle"))?;
    assert_eq!(vectors.len(), 2);
    let vec_id = ids.control_vec.ok_or("missing control vec id")?;
    let mut vectors_meta = VecDexDyn::<u64>::from_meta(vec_id)?;
    assert_eq!(vectors_meta.len(), 2);

    // Update through the other version, then flush.
    map_meta.insert(&1, &"updated".to_string());
    dag_meta.insert(&5, &55);
    vectors_meta.insert(&12, &[0.5, 0.5])?;
    drop((map, dag, vectors));
    vsdb::vsdb_flush();
    drop((map_meta, dag_meta, vectors_meta));

    println!("{} fetched and updated {}", version(), base.display());
    Ok(())
}

fn verify_update(base: &Path, dir: &Path) -> Result<(), Box<dyn Error>> {
    config_read_only(base)?;
    let ids: StoredIds = read_json(&dir.join("state.json"))?;

    let map = Mapx::<u64, String>::from_meta(ids.control_map.ok_or("map id")?)?;
    assert_eq!(map.get(&1), Some("updated".to_string()));
    assert_eq!(map.get(&2), Some("two".to_string()));
    let dag = DagMap::<u64, u32>::from_meta(ids.control_dag.ok_or("dag id")?)?;
    assert_eq!(dag.get(&5), Some(55));
    let vectors = VecDexDyn::<u64>::from_meta(ids.control_vec.ok_or("vec id")?)?;
    assert_eq!(vectors.len(), 3);
    assert_eq!(vectors.get(&12), Some(vec![0.5, 0.5]));

    println!("{} verified the update in {}", version(), base.display());
    Ok(())
}

fn reject_incompatible(base: &Path, dir: &Path) -> Result<(), Box<dyn Error>> {
    config_read_only(base)?;
    let ids: StoredIds = read_json(&dir.join("state.json"))?;

    // Same-store positive control: a genuine compatible handle and its saved
    // metadata must keep working before any rejection is trusted.
    let control: Mapx<u64, String> =
        read_postcard(&dir.join("control_map.handle"))?;
    assert_eq!(control.get(&1), Some("one".to_string()));
    assert_eq!(control.get(&2), Some("two".to_string()));
    let control_meta =
        Mapx::<u64, String>::from_meta(ids.control_map.ok_or("map id")?)?;
    assert_eq!(control_meta.get(&1), Some("one".to_string()));

    let dag_control: DagMap<u64, u32> =
        read_postcard(&dir.join("control_dag.handle"))?;
    assert_eq!(dag_control.get(&5), Some(50));
    let dag_meta = DagMap::<u64, u32>::from_meta(ids.control_dag.ok_or("dag id")?)?;
    assert_eq!(dag_meta.get(&5), Some(50));

    let vec_control: VecDexDyn<u64> =
        read_postcard(&dir.join("control_vec.handle"))?;
    assert_eq!(vec_control.len(), 2);
    let vec_meta = VecDexDyn::<u64>::from_meta(ids.control_vec.ok_or("vec id")?)?;
    assert_eq!(vec_meta.len(), 2);

    // Incompatible key schema, through a handle and through saved metadata.
    let key_bytes = read_bytes(&dir.join("key_schema.handle"))?;
    assert!(
        postcard::from_bytes::<Mapx<PathKey, u32>>(&key_bytes).is_err(),
        "key schema handle was accepted"
    );
    assert!(
        Mapx::<PathKey, u32>::from_meta(ids.key_schema.ok_or("key id")?).is_err(),
        "key schema metadata was accepted"
    );

    // Incompatible value schema.
    let value_bytes = read_bytes(&dir.join("value_schema.handle"))?;
    assert!(
        postcard::from_bytes::<Mapx<u64, SocketValue>>(&value_bytes).is_err(),
        "value schema handle was accepted"
    );
    assert!(
        Mapx::<u64, SocketValue>::from_meta(ids.value_schema.ok_or("value id")?).is_err(),
        "value schema metadata was accepted"
    );

    // Incompatible nested handle.
    let nested_bytes = read_bytes(&dir.join("nested.handle"))?;
    assert!(
        postcard::from_bytes::<Mapx<u64, Mapx<PathKey, u32>>>(&nested_bytes)
            .is_err(),
        "nested handle was accepted"
    );
    assert!(
        Mapx::<u64, Mapx<PathKey, u32>>::from_meta(ids.nested.ok_or("nested id")?)
            .is_err(),
        "nested metadata was accepted"
    );

    // Incompatible DagMap typed metadata view.
    let dag_bytes = read_bytes(&dir.join("dag_schema.handle"))?;
    assert!(
        postcard::from_bytes::<DagMap<PathKey, u32>>(&dag_bytes).is_err(),
        "DagMap schema handle was accepted"
    );
    assert!(
        DagMap::<PathKey, u32>::from_meta(ids.dag_schema.ok_or("dag schema id")?)
            .is_err(),
        "DagMap schema metadata was accepted"
    );

    // Incompatible VecDex schema: the persisted metric is part of the type.
    let vec_bytes = read_bytes(&dir.join("vec_schema.handle"))?;
    assert!(
        postcard::from_bytes::<VecDexCosine<u64>>(&vec_bytes).is_err(),
        "VecDex Cosine reader accepted an L2 schema handle"
    );
    assert!(
        VecDexCosine::<u64>::from_meta(ids.vec_schema.ok_or("vec schema id")?)
            .is_err(),
        "VecDex Cosine reader accepted L2 saved metadata"
    );

    // Corrupting only the schema-binding digest must also be rejected by the
    // matching L2 type: the frame tag still passes, so this exercises the
    // binding check rather than the type tag.
    let mut tampered = vec_bytes.clone();
    let (payload, end) =
        read_postcard_bytes(&tampered).ok_or("bad vec frame")?;
    // The handle payload is a 36-byte header followed by the 9-byte binding:
    // one layout-version byte and eight digest bytes. Flip a digest byte so a
    // reader that checks only the version cannot pass.
    let binding_start = end - payload.len() + 36;
    tampered[binding_start + 1] ^= 0xff;
    assert!(
        postcard::from_bytes::<VecDexL2<u64>>(&tampered).is_err(),
        "tampered VecDex schema binding was accepted"
    );
    assert!(
        postcard::from_bytes::<VecDexL2<u64>>(&vec_bytes).is_ok(),
        "the untampered L2 handle must open before binding is trusted"
    );

    // The rejected opens must not change any compatible row.
    let after: Mapx<u64, String> = read_postcard(&dir.join("control_map.handle"))?;
    assert_eq!(after.get(&1), Some("one".to_string()));
    assert_eq!(after.get(&2), Some("two".to_string()));

    println!(
        "{} rejected every incompatible schema in {}",
        version(),
        base.display()
    );
    Ok(())
}

fn check_inventory(base: &Path, dir: &Path) -> Result<(), Box<dyn Error>> {
    config_read_only(base)?;
    let expected: Inventory = read_json(&dir.join("inventory.json"))?;
    let actual = capture_inventory(base, dir)?;
    assert_eq!(actual, expected, "store inventory changed after rejection");
    println!("{} inventory unchanged in {}", version(), base.display());
    Ok(())
}

////////////////////////////////////////////////////////////////////////////
// Reverse reader with frame and referenced-store validation
////////////////////////////////////////////////////////////////////////////

#[cfg(feature = "v20")]
fn write_bad_key_handle(
    base: &Path,
    handle_path: &Path,
    tag_path: &Path,
) -> Result<(), Box<dyn Error>> {
    config_writable(base)?;
    let map = Mapx::<CanonicalPath, u32>::new();
    let id = map.save_meta()?;
    write_postcard(handle_path, &map)?;
    write_bytes(tag_path, type_tag::<Mapx<CanonicalPath, u32>>().to_string().as_bytes())?;
    // Record the map id so the reader can cross-check the referenced meta file.
    let mut id_path = handle_path.to_path_buf();
    id_path.set_extension("id");
    write_bytes(
        &id_path,
        format!("{} {}", id.map_id, id.ns.unwrap_or_default()).as_bytes(),
    )?;
    println!("v20 wrote incompatible handle at {}", handle_path.display());
    Ok(())
}

#[cfg(not(feature = "v20"))]
fn write_bad_key_handle(
    _base: &Path,
    _handle_path: &Path,
    _tag_path: &Path,
) -> Result<(), Box<dyn Error>> {
    Err("write-bad-key-handle requires a v20 build".into())
}

/// Reads a postcard `bytes` field (varint length prefix + payload).
fn read_postcard_bytes(frame: &[u8]) -> Option<(&[u8], usize)> {
    let mut value = 0usize;
    let mut shift = 0;
    for (index, &byte) in frame.iter().enumerate() {
        value |= usize::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            let start = index + 1;
            let end = start.checked_add(value)?;
            return frame.get(start..end).map(|payload| (payload, end));
        }
        shift += 7;
        if shift > 28 {
            return None;
        }
    }
    None
}

#[cfg(not(feature = "v20"))]
fn find_meta_file(base: &Path, map_id: u64, tag: u64, frame: &[u8]) -> Result<(), Box<dyn Error>> {
    let dir = base.join("__SYSTEM__").join("__instance_meta__");
    let primary = dir.join(format!("{map_id:016x}"));
    let sidecar = primary.with_extension(format!("view-{tag:016x}"));
    let (selected, bytes) = match fs::read(&sidecar) {
        Ok(bytes) => (sidecar, bytes),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            let bytes = fs::read(&primary).map_err(|err| format!("metadata {}: {err}", primary.display()))?;
            (primary, bytes)
        }
        Err(err) => return Err(format!("metadata {}: {err}", sidecar.display()).into()),
    };
    if bytes != frame {
        return Err(format!("metadata {} does not match candidate frame ({} bytes, expected {})", selected.display(), bytes.len(), frame.len()).into());
    }
    Ok(())
}

#[cfg(not(feature = "v20"))]
fn reverse_reader(
    handle: &Path,
    base: &Path,
    control: &Path,
) -> Result<(), Box<dyn Error>> {
    // 1. Validate the inputs.
    if !base.is_dir() {
        return Err(format!("missing store {}", base.display()).into());
    }
    config_read_only(base)?;
    let frame = read_bytes(handle)?;
    if frame.is_empty() {
        return Err("empty candidate frame".into());
    }
    let (payload, consumed) = read_postcard_bytes(&frame)
        .ok_or("malformed candidate frame: bad length prefix")?;
    if consumed != frame.len() {
        return Err("malformed candidate frame: trailing bytes".into());
    }
    if payload.len() < 36 {
        return Err("malformed candidate frame: short header".into());
    }
    if &payload[..8] != b"VSTYPE04" {
        return Err("malformed candidate frame: wrong magic".into());
    }
    let tag = u64::from_le_bytes(payload[8..16].try_into().unwrap());
    let map_id = u64::from_le_bytes(payload[16..24].try_into().unwrap());
    let ns = u64::from_le_bytes(payload[24..32].try_into().unwrap());
    let extra_len = u32::from_le_bytes(payload[32..36].try_into().unwrap()) as usize;
    if payload.len() - 36 != extra_len {
        return Err("malformed candidate frame: payload length mismatch".into());
    }
    // A basic `Mapx` handle carries no collection-specific extra payload, so a
    // non-empty extra is a malformed frame rather than the intended schema
    // mismatch. Without this check a frame with appended bytes and adjusted
    // length fields would be reported as a successful rejection.
    if extra_len != 0 {
        return Err("malformed candidate frame: unexpected extra payload".into());
    }

    // 2. Cross-check the candidate's exact (map ID, namespace) identity with
    // the record the v20 writer saved next to the handle, so a changed ID or
    // namespace cannot borrow another store's metadata.
    let mut id_path = handle.to_path_buf();
    id_path.set_extension("id");
    let recorded_id = fs::read_to_string(&id_path)
        .map_err(|_| "missing recorded id; write it with write-bad-key-handle")?;
    let mut fields = recorded_id.split_whitespace();
    let recorded_map: u64 = fields
        .next()
        .ok_or("malformed recorded id: missing map id")?
        .parse()?;
    let recorded_ns: u64 = fields
        .next()
        .ok_or("malformed recorded id: missing namespace")?
        .parse()?;
    if fields.next().is_some() {
        return Err("malformed recorded id: trailing fields".into());
    }
    if (map_id, ns) != (recorded_map, recorded_ns) {
        return Err(format!(
            "candidate identity ({map_id:#x}, ns {ns}) does not match the \
             writer's recorded ({recorded_map:#x}, ns {recorded_ns})"
        )
        .into());
    }

    // 3. Validate that this is the intended incompatible v20 schema, not
    // arbitrary bytes. The tag is recorded by the v20 writer.
    let mut tag_path = handle.to_path_buf();
    tag_path.set_extension("tag");
    let expected_tag: u64 = fs::read_to_string(&tag_path)
        .map_err(|_| "missing expected tag; write it with write-bad-key-handle")?
        .trim()
        .parse()?;
    let schema_tag = fnv1a64(b"vsdb::basic::mapx::Mapx<vsdb::common::ende::CanonicalPath, u32>");
    if tag != expected_tag {
        return Err(format!(
            "candidate tag {tag:#x} does not match recorded tag {expected_tag:#x}"
        )
        .into());
    }

    if tag != schema_tag {
        return Err(format!("candidate tag {tag:#x} does not match v20 schema {schema_tag:#x}").into());
    }
    // This fixture writes only to the default namespace.
    if ns != 0 { return Err(format!("unsupported candidate namespace {ns}").into()); }
    find_meta_file(base, map_id, tag, &frame)?;

    // 5. Same-store positive control: a genuine compatible v19 handle.
    let control_bytes = read_bytes(control)?;
    let control_map: Mapx<u64, String> = postcard::from_bytes(&control_bytes)
        .map_err(|err| format!("positive control failed to open: {err}"))?;
    if control_map.get(&1).as_deref() != Some("one")
        || control_map.get(&2).as_deref() != Some("two")
    {
        return Err("positive control did not return its expected rows".into());
    }

    // 6. Only now accept the schema rejection.
    match postcard::from_bytes::<Mapx<PathBuf, u32>>(&frame) {
        Ok(_) => Err("v19 accepted the v20 handle".into()),
        Err(err) => {
            println!("v19 rejected the v20 handle: {err}");
            Ok(())
        }
    }
}

#[cfg(feature = "v20")]
fn reverse_reader(
    _handle: &Path,
    _base: &Path,
    _control: &Path,
) -> Result<(), Box<dyn Error>> {
    Err("reverse-reader must be built without the v20 feature".into())
}

////////////////////////////////////////////////////////////////////////////
// v19 export / v20 fresh-store import
////////////////////////////////////////////////////////////////////////////

#[cfg(not(feature = "v20"))]
#[derive(Serialize, Deserialize)]
struct SeedSettings {
    path_map: InstanceId,
    root: InstanceId,
    child: InstanceId,
    versioned: InstanceId,
    main_commit_raw: u64,
    feature_branch_raw: u64,
    populated_vec: InstanceId,
    populated_vec_settings: VecSettings,
    empty_vec: InstanceId,
    empty_vec_settings: VecSettings,
}

#[cfg(not(feature = "v20"))]
#[derive(Serialize, Deserialize, Clone)]
struct VecSettings {
    name: String,
    dim: usize,
    metric: String,
    m: usize,
    m_max0: usize,
    ef_construction: usize,
    ef_search: usize,
}

#[derive(Serialize, Deserialize)]
struct ExportDoc {
    source_version: String,
    paths: Vec<PathRow>,
    dag_nodes: Vec<DagNodeExport>,
    versioned: VersionedExport,
    vecdex: Vec<VecExport>,
}

#[derive(Serialize, Deserialize, Clone)]
struct PathRow {
    spelling: String,
    payload: String,
}

#[derive(Serialize, Deserialize, Clone)]
struct DagNodeExport {
    role: String,
    overrides: Vec<(u64, u32)>,
    masks: Vec<u64>,
    inherited_source: Vec<(u64, u32)>,
}

#[derive(Serialize, Deserialize, Clone)]
struct VersionedExport {
    branch_name: String,
    // Every branch name in the source, so the imported inventory can be
    // compared exactly.
    branch_names: Vec<String>,
    source_main_commit_raw: u64,
    source_main_head_raw: u64,
    source_feature_branch_raw: u64,
    main_entries: Vec<(u64, u32)>,
    main_head_entries: Vec<(u64, u32)>,
    main_working_snapshot: Vec<(u64, u32)>,
    commit_parents: usize,
    // Pending edits on the main branch, relative to its current head.
    pending_main_added: Vec<(u64, u32)>,
    pending_main_removed: Vec<u64>,
    feature_snapshot: Vec<(u64, u32)>,
    pending_added: Vec<(u64, u32)>,
    pending_removed: Vec<u64>,
}

#[derive(Serialize, Deserialize, Clone)]
struct VecExport {
    name: String,
    dim: usize,
    metric: String,
    m: usize,
    m_max0: usize,
    ef_construction: usize,
    ef_search: usize,
    vectors: Vec<(u64, Vec<f32>)>,
    query: Vec<f32>,
    expected_nearest: Option<u64>,
}

#[cfg(not(feature = "v20"))]
fn metric_name(metric: MetricKind) -> &'static str {
    match metric {
        MetricKind::L2 => "L2",
        MetricKind::Cosine => "Cosine",
        MetricKind::InnerProduct => "InnerProduct",
    }
}

#[cfg(feature = "v20")]
fn metric_from_name(name: &str) -> Result<MetricKind, Box<dyn Error>> {
    Ok(match name {
        "L2" => MetricKind::L2,
        "Cosine" => MetricKind::Cosine,
        "InnerProduct" => MetricKind::InnerProduct,
        other => return Err(format!("unknown metric {other}").into()),
    })
}

#[cfg(not(feature = "v20"))]
fn vec_settings(name: &str, config: &HnswConfig, metric: MetricKind) -> VecSettings {
    VecSettings {
        name: name.into(),
        dim: config.dim,
        metric: metric_name(metric).into(),
        m: config.m,
        m_max0: config.m_max0,
        ef_construction: config.ef_construction,
        ef_search: config.ef_search,
    }
}

#[cfg(not(feature = "v20"))]
fn seed_export(base: &Path, settings_path: &Path) -> Result<(), Box<dyn Error>> {
    config_writable(base)?;

    // Path rows: two spellings that compare equal on Windows and collide once
    // the v20 key is canonicalized.
    let mut paths = Mapx::<PathBuf, String>::new();
    paths.insert(&PathBuf::from("a/b"), &"eleven".to_string());
    paths.insert(&PathBuf::from("a//b"), &"twentytwo".to_string());

    // DagMap: a parent row, a child override, and a child deletion mask for a
    // key the parent never had.
    let mut root = DagMap::<u64, u32>::new(None);
    root.insert(&5, &50);
    let mut child = DagMap::new(Some(&mut root));
    child.insert(&6, &60);
    child.insert(&7, &70);
    child.remove(&7);

    // VerMap: a retained commit on main, a pending edit on main, and a
    // diverging pending edit on a feature branch forked from it.
    let mut versioned = VerMap::<u64, u32>::new();
    let main = versioned.main_branch();
    let allocation_branch = versioned.create_branch("source-allocation", main)?;
    versioned.commit(allocation_branch)?;
    versioned.delete_branch(allocation_branch)?;
    versioned.insert(main, &1, &10)?;
    let commit = versioned.commit(main)?;
    assert_eq!(commit.raw(), 2);
    let feature = versioned.create_branch("feature", main)?;
    versioned.insert(feature, &1, &99)?;
    // A pending main edit proves the export replays uncommitted work on main,
    // not only the rows of the retained commit.
    versioned.insert(main, &3, &30)?;
    versioned.commit(main)?;
    versioned.insert(main, &4, &40)?;

    // VecDex: a metric-sensitive populated index and an empty index with
    // non-default settings.
    let populated_config = HnswConfig {
        m: 8,
        m_max0: 16,
        ef_construction: 64,
        ef_search: 32,
        dim: 2,
    };
    let mut populated = VecDexDyn::<u64>::new_with_metric(
        MetricKind::Cosine,
        populated_config.clone(),
    )?;
    populated.insert(&1, &[1.0, 0.1])?;
    populated.insert(&2, &[10.0, 0.0])?;
    // A post-creation update must survive the export as the live search beam.
    populated.set_ef_search(77)?;
    let empty_config = HnswConfig {
        m: 4,
        m_max0: 8,
        ef_construction: 16,
        ef_search: 77,
        dim: 3,
    };
    let empty = VecDexDyn::<u64>::new_with_metric(MetricKind::L2, empty_config.clone())?;

    let path_map_id = paths.save_meta()?;
    let root_id = root.save_meta()?;
    let child_id = child.save_meta()?;
    let versioned_id = versioned.save_meta()?;
    let populated_id = populated.save_meta()?;
    let empty_id = empty.save_meta()?;
    vsdb::vsdb_flush();

    let settings = SeedSettings {
        path_map: path_map_id,
        root: root_id,
        child: child_id,
        versioned: versioned_id,
        main_commit_raw: commit.raw(),
        feature_branch_raw: feature.raw(),
        populated_vec: populated_id,
        populated_vec_settings: VecSettings {
            ef_search: live_ef_search(populated_id)?,
            ..vec_settings("populated", &populated_config, populated.metric())
        },
        empty_vec: empty_id,
        empty_vec_settings: vec_settings("empty", &empty_config, MetricKind::L2),
    };
    write_json(settings_path, &settings)?;
    println!("v19 seeded export source {}", base.display());
    Ok(())
}

#[cfg(feature = "v20")]
fn seed_export(_base: &Path, _settings_path: &Path) -> Result<(), Box<dyn Error>> {
    Err("seed-export must be built without the v20 feature".into())
}

/// Reads the persisted live `ef_search` from a VecDex state row. v19 has no
/// public live-config getter, so the exporter reads the documented 34-byte
/// state record instead of trusting the creation settings.
#[cfg(not(feature = "v20"))]
fn live_ef_search(id: InstanceId) -> Result<usize, Box<dyn Error>> {
    const STATE_TAG: u8 = 0x05;
    let raw = raw_at(id)?;
    let state = raw
        .iter()
        .find_map(|(key, value)| (key.as_slice() == [STATE_TAG]).then_some(value))
        .ok_or("missing VecDex state row")?;
    if state.len() != 34 {
        return Err("invalid VecDex state row".into());
    }
    let ef = u64::from_le_bytes(state[26..34].try_into()?);
    Ok(usize::try_from(ef).map_err(|_| "VecDex ef_search out of range")?)
}

fn decode_raw_rows(
    id: InstanceId,
) -> Result<(Vec<(u64, u32)>, Vec<u64>), Box<dyn Error>> {
    let raw = raw_at(id)?;
    let mut overrides = Vec::new();
    let mut masks = Vec::new();
    for (key, value) in raw.iter() {
        if key.first() != Some(&2) {
            continue;
        }
        let logical_bytes = key
            .get(1..)
            .filter(|bytes| !bytes.is_empty())
            .ok_or("DagMap prefix-2 row has no logical key")?;
        let logical = u64::decode_key(logical_bytes)?;
        if value == [0] {
            masks.push(logical);
        } else if value.first() == Some(&1) {
            overrides.push((logical, u32::decode_value(&value[1..])?));
        } else {
            // An unrecoverable local row must stop the export instead of
            // silently dropping the change.
            return Err(format!(
                "DagMap row for key {logical} has an unrecognized value encoding {value:?}"
            )
            .into());
        }
    }
    overrides.sort_unstable();
    masks.sort_unstable();
    Ok((overrides, masks))
}

/// Reads a DagMap node's registered child map IDs from its prefix-1 edge
/// rows (`[1, edge-big-endian] -> child map_id little-endian`).
fn decode_raw_edges(id: InstanceId) -> Result<Vec<u64>, Box<dyn Error>> {
    let raw = raw_at(id)?;
    let mut children = Vec::new();
    for (key, value) in raw.iter() {
        if key.first() != Some(&1) {
            continue;
        }
        if key.len() != 9 {
            return Err(format!("DagMap edge key {key:?} has the wrong length").into());
        }
        let value: [u8; 8] = value
            .as_slice()
            .try_into()
            .map_err(|_| format!("DagMap edge value {value:?} has the wrong length"))?;
        children.push(u64::from_le_bytes(value));
    }
    Ok(children)
}

fn check_dag_link(
    root: &DagMap<u64, u32>,
    child: &DagMap<u64, u32>,
) -> Result<(), Box<dyn Error>> {
    if decode_raw_edges(root.instance_id())? != [child.instance_id().map_id]
        || !decode_raw_edges(child.instance_id())?.is_empty()
        || root.child_id(child).is_none()
    {
        return Err("the rehearsal requires one root with one direct, childless child".into());
    }
    Ok(())
}

#[cfg(feature = "v20")]
fn dag_pair(nodes: &[DagNodeExport]) -> Result<(&DagNodeExport, &DagNodeExport), Box<dyn Error>> {
    match nodes {
        [root, child] if root.role == "root" && child.role == "child" => Ok((root, child)),
        [child, root] if root.role == "root" && child.role == "child" => Ok((root, child)),
        _ => Err("the rehearsal requires exactly one DAG root and one child".into()),
    }
}

fn decode_raw_rows_with_masks(id: InstanceId) -> Result<Vec<(u64, Option<u32>)>, Box<dyn Error>> {
    let raw = raw_at(id)?;
    let mut rows = Vec::new();
    for (key, value) in raw.iter() {
        if key.first() != Some(&2) { continue; }
        let logical = u64::decode_key(&key[1..])?;
        let decoded = if value == [0] { None } else if value.first() == Some(&1) {
            Some(u32::decode_value(&value[1..])?)
        } else { return Err("invalid DAG row".into()); };
        rows.push((logical, decoded));
    }
    Ok(rows)
}

fn check_branch_names(names: &[String], feature: &str) -> Result<(), Box<dyn Error>> {
    if feature == "main" || names.len() != 2
        || !names.iter().any(|name| name == "main")
        || !names.iter().any(|name| name == feature)
    {
        return Err("the rehearsal requires main and exactly one named feature branch".into());
    }
    Ok(())
}

/// Splits a branch's pending edits into additions/modifications and removals.
fn collect_pending(
    versioned: &VerMap<u64, u32>,
    branch: BranchId,
) -> Result<(Vec<(u64, u32)>, Vec<u64>), Box<dyn Error>> {
    let mut added = Vec::new();
    let mut removed = Vec::new();
    for entry in versioned.diff_uncommitted(branch)? {
        match entry {
            DiffEntry::Added { key, value }
            | DiffEntry::Modified {
                key,
                new_value: value,
                ..
            } => added.push((key, value)),
            DiffEntry::Removed { key, .. } => removed.push(key),
        }
    }
    Ok((added, removed))
}

#[cfg(not(feature = "v20"))]
fn export_store(
    base: &Path,
    settings_path: &Path,
    out_path: &Path,
) -> Result<(), Box<dyn Error>> {
    config_read_only(base)?;
    let settings: SeedSettings = read_json(settings_path)?;

    let root = DagMap::<u64, u32>::from_meta(settings.root)?;
    let child = DagMap::<u64, u32>::from_meta(settings.child)?;
    check_dag_link(&root, &child)?;

    let path_map = Mapx::<PathBuf, String>::from_meta(settings.path_map)?;
    let mut paths: Vec<PathRow> = path_map
        .iter()
        .map(|(spelling, payload)| PathRow {
            spelling: spelling.to_string_lossy().into_owned(),
            payload,
        })
        .collect();
    paths.sort_by(|left, right| left.spelling.cmp(&right.spelling));

    // Enumerate each node's local prefix-2 rows from the read-only raw store:
    // `[2, key...]` keys with `[1, payload...]` as a local override and `[0]`
    // as a local deletion mask.
    let (root_overrides, root_masks) = decode_raw_rows(settings.root)?;
    let (child_overrides, child_masks) = decode_raw_rows(settings.child)?;
    let mut inherited = Vec::new();
    for &(key, _) in &root_overrides {
        if child_overrides.iter().any(|(local, _)| *local == key)
            || child_masks.contains(&key)
        {
            continue;
        }
        if let Some(value) = child.get(&key) {
            inherited.push((key, value));
        }
    }
    let dag_nodes = vec![
        DagNodeExport {
            role: "root".into(),
            overrides: root_overrides,
            masks: root_masks,
            inherited_source: Vec::new(),
        },
        DagNodeExport {
            role: "child".into(),
            overrides: child_overrides,
            masks: child_masks,
            inherited_source: inherited,
        },
    ];

    let versioned = VerMap::<u64, u32>::from_meta(settings.versioned)?;
    let main = versioned.main_branch();
    let commit = CommitId::from_raw(settings.main_commit_raw);
    let feature = BranchId::from_raw(settings.feature_branch_raw);
    if versioned.head_commit(feature)?.map(|head| head.id()) != Some(commit) {
        return Err("export cannot represent feature branch ancestry".into());
    }
    let main_entries: Vec<(u64, u32)> = versioned.at(commit)?.iter().collect();
    let main_head = versioned.head_commit(main)?.ok_or("main has no head")?.id();
    let history = versioned.log(main)?;
    let retained_position = history.iter().position(|item| item.id() == commit)
        .ok_or("retained commit is not in main history")?;
    if retained_position > 1 {
        return Err("export cannot represent intermediate main commits".into());
    }
    if !versioned.get_commit(commit).ok_or("missing retained commit")?.parents().is_empty()
        || (main_head != commit && versioned.get_commit(main_head)
            .ok_or("missing main head")?.parents() != [commit]) {
        return Err("export cannot represent this commit ancestry".into());
    }
    let main_head_entries = versioned.at(main_head)?.iter().collect();
    let main_working_snapshot = versioned.snapshot(main)?.iter().collect();
    // Pending edits can exist on main as well as the feature branch; export
    // both so a migration cannot silently drop an uncommitted main row.
    let (pending_main_added, pending_main_removed) = collect_pending(&versioned, main)?;
    let feature_snapshot: Vec<(u64, u32)> = versioned.snapshot(feature)?.iter().collect();
    let (pending_added, pending_removed) = collect_pending(&versioned, feature)?;
    let mut branch_names: Vec<String> = versioned
        .list_branches()
        .into_iter()
        .map(|(_, name)| name)
        .collect();
    branch_names.sort();
    if versioned.branch_name(main).as_deref() != Some("main") {
        return Err("the rehearsal requires the main branch to be named main".into());
    }
    let branch_name = versioned.branch_name(feature)
        .ok_or("export source is missing the feature branch")?;
    check_branch_names(&branch_names, &branch_name)?;
    let commit_parents = versioned
        .get_commit(commit)
        .ok_or("export source is missing the retained commit")?
        .parents()
        .len();

    let mut vecdex = Vec::new();
    let populated = VecDexDyn::<u64>::from_meta(settings.populated_vec)?;
    // Read the live search beam so a runtime `set_ef_search` update is exported
    // too, not just the value recorded at creation.
    let query = vec![1.0f32, 0.0];
    let expected_nearest = populated.search(&query, 1)?.first().map(|(key, _)| *key);
    vecdex.push(VecExport {
        name: settings.populated_vec_settings.name.clone(),
        dim: settings.populated_vec_settings.dim,
        metric: metric_name(populated.metric()).into(),
        m: settings.populated_vec_settings.m,
        m_max0: settings.populated_vec_settings.m_max0,
        ef_construction: settings.populated_vec_settings.ef_construction,
        ef_search: live_ef_search(settings.populated_vec)?,
        vectors: populated.iter().collect(),
        query,
        expected_nearest,
    });
    let empty = VecDexDyn::<u64>::from_meta(settings.empty_vec)?;
    vecdex.push(VecExport {
        name: settings.empty_vec_settings.name.clone(),
        dim: settings.empty_vec_settings.dim,
        metric: metric_name(empty.metric()).into(),
        m: settings.empty_vec_settings.m,
        m_max0: settings.empty_vec_settings.m_max0,
        ef_construction: settings.empty_vec_settings.ef_construction,
        ef_search: live_ef_search(settings.empty_vec)?,
        vectors: empty.iter().collect(),
        query: vec![0.0; settings.empty_vec_settings.dim],
        expected_nearest: None,
    });

    let doc = ExportDoc {
        source_version: version().into(),
        paths,
        dag_nodes,
        versioned: VersionedExport {
            branch_name,
            branch_names,
            source_main_commit_raw: settings.main_commit_raw,
            source_main_head_raw: main_head.raw(),
            source_feature_branch_raw: settings.feature_branch_raw,
            main_entries,
            main_head_entries,
            main_working_snapshot,
            commit_parents,
            pending_main_added,
            pending_main_removed,
            feature_snapshot,
            pending_added,
            pending_removed,
        },
        vecdex,
    };
    write_json(out_path, &doc)?;
    println!(
        "v19 exported {} path rows, {} dag nodes and {} vecdex indexes to {}",
        doc.paths.len(),
        doc.dag_nodes.len(),
        doc.vecdex.len(),
        out_path.display()
    );
    Ok(())
}

#[cfg(feature = "v20")]
fn export_store(
    _base: &Path,
    _settings_path: &Path,
    _out_path: &Path,
) -> Result<(), Box<dyn Error>> {
    Err("export must be built without the v20 feature".into())
}

#[cfg(feature = "v20")]
#[derive(Serialize, Deserialize)]
struct ImportResult {
    path_map: InstanceId,
    root: InstanceId,
    child: InstanceId,
    versioned: InstanceId,
    refs: InstanceId,
    main_commit_raw: u64,
    source_main_head_raw: u64,
    main_head_raw: u64,
    feature_branch_raw: u64,
    vecdex: Vec<(String, InstanceId)>,
}

#[cfg(feature = "v20")]
fn import_result_path(fresh_base: &Path) -> PathBuf {
    fresh_base.join("vsdb-import-result.json")
}

#[cfg(feature = "v20")]
fn group_paths<'a>(rows: &'a [PathRow]) -> BTreeMap<Vec<u8>, Vec<&'a PathRow>> {
    let mut grouped: BTreeMap<Vec<u8>, Vec<&PathRow>> = BTreeMap::new();
    for row in rows {
        let key = CanonicalPath(PathBuf::from(&row.spelling)).encode_key();
        grouped.entry(key).or_default().push(row);
    }
    grouped
}

#[cfg(feature = "v20")]
fn import_stage(
    export_path: &Path,
    fresh_base: &Path,
    resolve: bool,
) -> Result<(), Box<dyn Error>> {
    if fs::read_dir(fresh_base)?.next().is_some() {
        return Err("staging directory must be empty".into());
    }
    let doc: ExportDoc = read_json(export_path)?;
    if doc.versioned.commit_parents != 0 {
        return Err("export cannot represent retained commit ancestry".into());
    }

    // Preflight every destination key before any write. A collision stops the
    // import and leaves the destination untouched.
    let grouped = group_paths(&doc.paths);
    let collisions: Vec<_> = grouped
        .values()
        .filter(|rows| rows.len() > 1)
        .collect();
    if !collisions.is_empty() && !resolve {
        for rows in &collisions {
            let key = CanonicalPath(PathBuf::from(&rows[0].spelling)).encode_key();
            eprintln!(
                "path collision for destination key {:?}:",
                String::from_utf8_lossy(&key)
            );
            for row in rows.iter() {
                eprintln!("  source spelling {:?} payload {:?}", row.spelling, row.payload);
            }
        }
        return Err(format!(
            "{} unresolved path collision(s); destination untouched",
            collisions.len()
        )
        .into());
    }

    // Preflight the remaining records before opening the destination, so a
    // malformed export cannot leave a half-written store behind.
    let (root_export, child_export) = dag_pair(&doc.dag_nodes)?;
    let mut vec_plans = Vec::with_capacity(doc.vecdex.len());
    for export in &doc.vecdex {
        let config = HnswConfig {
            m: export.m,
            m_max0: export.m_max0,
            ef_construction: export.ef_construction,
            ef_search: export.ef_search,
            dim: export.dim,
        };
        config.validate()?;
        let metric = metric_from_name(&export.metric)?;
        for (_, vector) in &export.vectors {
            if vector.len() != config.dim {
                return Err(format!(
                    "exported vector for index {:?} has dimension {}, expected {}",
                    export.name,
                    vector.len(),
                    config.dim
                )
                .into());
            }
        }
        vec_plans.push((export, config, metric));
    }

    check_branch_names(&doc.versioned.branch_names, &doc.versioned.branch_name)?;
    config_writable(fresh_base)?;

    // Path records: one row per canonical key. With explicit resolution the
    // last exported source record wins.
    let mut path_map = Mapx::<CanonicalPath, String>::new();
    for rows in grouped.values() {
        let chosen = rows.last().expect("non-empty group");
        path_map.insert(
            &CanonicalPath(PathBuf::from(&chosen.spelling)),
            &chosen.payload.clone(),
        );
    }
    let path_map_id = path_map.save_meta()?;

    // DagMap: recreate the topology, then replay local changes on their
    // original logical node.
    let mut root = DagMap::<u64, u32>::new(None);
    for (key, value) in &root_export.overrides {
        root.insert(key, value);
    }
    for key in &root_export.masks {
        root.remove(key);
    }
    let root_id = root.save_meta()?;
    let mut child = DagMap::<u64, u32>::new(Some(&mut root));
    for (key, value) in &child_export.overrides {
        child.insert(key, value);
    }
    for key in &child_export.masks {
        child.remove(key);
    }
    let child_id = child.save_meta()?;

    // VerMap: committed history first, then the pending branch edits. Allocate
    // destination-only history on a scratch branch so the imported commit and
    // branch get IDs that differ from the source while the imported commit
    // keeps the source's parent list.
    let versioned_export = &doc.versioned;
    let mut versioned = VerMap::<u64, u32>::new();
    let main = versioned.main_branch();
    // Reserve an allocation-only branch name that cannot equal the exported
    // branch, then drop it after the destination IDs are allocated so the
    // imported branch inventory matches the source.
    let mut scratch_name = String::from("__import_scratch__");
    while scratch_name == versioned_export.branch_name
        || format!("{scratch_name}_extra") == versioned_export.branch_name {
        scratch_name.push('_');
    }
    let scratch = versioned.create_branch(&scratch_name, main)?;
    let mut allocation_commit = versioned.commit(scratch)?;
    let source_ids = [versioned_export.source_main_commit_raw, versioned_export.source_main_head_raw];
    let has_new_head = source_ids[0] != source_ids[1];
    while source_ids.contains(&(allocation_commit.raw() + 1))
        || (has_new_head && source_ids.contains(&(allocation_commit.raw() + 2))) {
        allocation_commit = versioned.commit(scratch)?;
    }
    for (key, value) in &versioned_export.main_entries {
        versioned.insert(main, key, value)?;
    }
    let main_commit = versioned.commit(main)?;
    let extra_scratch = if scratch.raw() + 1 == versioned_export.source_feature_branch_raw {
        Some(versioned.create_branch(&format!("{scratch_name}_extra"), main)?)
    } else { None };
    let feature = versioned.create_branch(&versioned_export.branch_name, main)?;
    for (key, _) in &versioned_export.main_entries {
        if !versioned_export.main_head_entries.iter().any(|(head_key, _)| head_key == key) {
            versioned.remove(main, key)?;
        }
    }
    for (key, value) in &versioned_export.main_head_entries { versioned.insert(main, key, value)?; }
    let main_head = if has_new_head { versioned.commit(main)? } else { main_commit };
    for (key, value) in &versioned_export.pending_added {
        versioned.insert(feature, key, value)?;
    }
    for key in &versioned_export.pending_removed {
        versioned.remove(feature, key)?;
    }
    // Replay pending main edits after the retained commit, leaving them
    // uncommitted, so prior pending work is not silently dropped.
    for (key, value) in &versioned_export.pending_main_added {
        versioned.insert(main, key, value)?;
    }
    for key in &versioned_export.pending_main_removed {
        versioned.remove(main, key)?;
    }
    versioned.delete_branch(scratch)?;
    if let Some(branch) = extra_scratch { versioned.delete_branch(branch)?; }
    let versioned_id = versioned.save_meta()?;

    // Persisted application references are rewritten through the old-to-new
    // commit and branch mappings.
    let source_commit = CommitId::from_raw(versioned_export.source_main_commit_raw);
    let source_feature = BranchId::from_raw(versioned_export.source_feature_branch_raw);
    let mut commit_ids = BTreeMap::new();
    commit_ids.insert(source_commit, main_commit);
    let mut branch_ids = BTreeMap::new();
    branch_ids.insert(source_feature, feature);
    let mapped_commit = commit_ids
        .get(&source_commit)
        .ok_or("missing commit mapping")?;
    let mapped_branch = branch_ids
        .get(&source_feature)
        .ok_or("missing branch mapping")?;
    if mapped_commit.raw() == source_commit.raw()
        || mapped_branch.raw() == source_feature.raw()
    {
        return Err("destination reused a source versioned ID".into());
    }
    let mut refs = Mapx::<String, u64>::new();
    refs.insert(&"main_commit".to_string(), &mapped_commit.raw());
    refs.insert(&"feature_branch".to_string(), &mapped_branch.raw());
    let refs_id = refs.save_meta()?;

    // VecDex: construct every destination from the validated export settings.
    let mut vecdex = Vec::new();
    for (export, config, metric) in vec_plans {
        let mut index = VecDexDyn::<u64>::new_with_metric(metric, config)?;
        if !export.vectors.is_empty() {
            index.insert_batch(&export.vectors)?;
        }
        let id = index.save_meta()?;
        vecdex.push((export.name.clone(), id));
    }

    vsdb::vsdb_flush();
    drop((root, child, versioned, path_map, refs));

    let result = ImportResult {
        path_map: path_map_id,
        root: root_id,
        child: child_id,
        versioned: versioned_id,
        refs: refs_id,
        main_commit_raw: main_commit.raw(),
        source_main_head_raw: versioned_export.source_main_head_raw,
        main_head_raw: main_head.raw(),
        feature_branch_raw: feature.raw(),
        vecdex,
    };
    write_json(&import_result_path(fresh_base), &result)?;
    println!(
        "v20 staged {} path rows ({} collision groups resolved) in {}",
        doc.paths.len(),
        collisions.len(),
        fresh_base.display()
    );
    Ok(())
}

#[cfg(feature = "v20")]
fn import_export(export_path: &Path, fresh_base: &Path, resolve: bool) -> Result<(), Box<dyn Error>> {
    let parent = fresh_base.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or(Path::new("."));
    fs::create_dir_all(parent)?;
    match fs::symlink_metadata(fresh_base) {
        Ok(_) => return Err(format!("destination {} already exists", fresh_base.display()).into()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {},
        Err(err) => return Err(err.into()),
    }
    let staging = (0u32..).find_map(|seq| {
        let path = parent.join(format!(".vsdb-import-{}-{seq}", std::process::id()));
        let mut builder = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        match builder.create(&path) {
            Ok(()) => Some(Ok(path)),
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => None,
            Err(err) => Some(Err(err)),
        }
    }).ok_or("unable to allocate staging directory")??;
    let result = (|| -> Result<(), Box<dyn Error>> {
        let exe = std::env::current_exe()?;
        let mut command = std::process::Command::new(&exe);
        command.arg("import-stage").arg(export_path).arg(&staging);
        if resolve { command.arg("--resolve-last"); }
        if !command.status()?.success() { return Err("staged import failed".into()); }
        // Verify the persisted image in a fresh process. Both the writer and
        // reader must have released the staged universe before the rename.
        let verified = std::process::Command::new(exe)
            .arg("verify-import")
            .arg(export_path)
            .arg(&staging)
            .status()?;
        if !verified.success() {
            return Err("staged import verification failed".into());
        }
        publish_directory(&staging, fresh_base)?;
        Ok(())
    })();
    if result.is_err() { fs::remove_dir_all(&staging)?; }
    result
}

// Publish without replacing a destination created concurrently.
#[cfg(all(feature = "v20", target_os = "linux"))]
fn publish_directory(source: &Path, destination: &Path) -> Result<(), Box<dyn Error>> {
    use std::{ffi::{c_char, CString}, os::unix::ffi::OsStrExt};
    unsafe extern "C" { fn renameat2(olddirfd: i32, oldpath: *const c_char, newdirfd: i32, newpath: *const c_char, flags: u32) -> i32; }
    let source = CString::new(source.as_os_str().as_bytes())?;
    let destination = CString::new(destination.as_os_str().as_bytes())?;
    // Both C strings remain valid for the call; RENAME_NOREPLACE protects the destination.
    if unsafe { renameat2(-100, source.as_ptr(), -100, destination.as_ptr(), 1) } != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    Ok(())
}

#[cfg(all(feature = "v20", target_os = "macos"))]
fn publish_directory(source: &Path, destination: &Path) -> Result<(), Box<dyn Error>> {
    use std::{ffi::{c_char, CString}, os::unix::ffi::OsStrExt};
    unsafe extern "C" { fn renamex_np(from: *const c_char, to: *const c_char, flags: u32) -> i32; }
    let source = CString::new(source.as_os_str().as_bytes())?;
    let destination = CString::new(destination.as_os_str().as_bytes())?;
    // RENAME_EXCL prevents replacing a destination created concurrently.
    if unsafe { renamex_np(source.as_ptr(), destination.as_ptr(), 0x4) } != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    Ok(())
}

#[cfg(all(feature = "v20", not(any(target_os = "linux", target_os = "macos"))))]
fn publish_directory(_source: &Path, _destination: &Path) -> Result<(), Box<dyn Error>> {
    Err("atomic no-replace publication is unavailable on this platform".into())
}

#[cfg(not(feature = "v20"))]
fn import_export(
    _export_path: &Path,
    _fresh_base: &Path,
    _resolve: bool,
) -> Result<(), Box<dyn Error>> {
    Err("import must be built with the v20 feature".into())
}

#[cfg(feature = "v20")]
fn verify_import(
    export_path: &Path,
    fresh_base: &Path,
) -> Result<(), Box<dyn Error>> {
    let doc: ExportDoc = read_json(export_path)?;
    let result: ImportResult = read_json(&import_result_path(fresh_base))?;
    config_read_only(fresh_base)?;

    let grouped = group_paths(&doc.paths);
    let path_map = Mapx::<CanonicalPath, String>::from_meta(result.path_map)?;
    assert_eq!(path_map.iter().count(), grouped.len());
    for rows in grouped.values() {
        let chosen = rows.last().expect("non-empty group");
        assert_eq!(
            path_map.get(&CanonicalPath(PathBuf::from(&chosen.spelling))),
            Some(chosen.payload.clone())
        );
    }

    let root = DagMap::<u64, u32>::from_meta(result.root)?;
    let child = DagMap::<u64, u32>::from_meta(result.child)?;
    check_dag_link(&root, &child)?;
    let (root_export, child_export) = dag_pair(&doc.dag_nodes)?;
    // An absent value alone cannot distinguish a deletion mask from a
    // missing row. Compare local rows without writing a probe to the parent.
    for (id, node) in [(result.root, root_export), (result.child, child_export)] {
        let (mut overrides, mut masks) = (node.overrides.clone(), node.masks.clone());
        overrides.sort_unstable();
        masks.sort_unstable();
        assert_eq!(decode_raw_rows(id)?, (overrides, masks), "DAG local rows differ");
    }
    for (key, value) in &root_export.overrides {
        assert_eq!(root.get(key), Some(*value));
    }
    for (key, value) in &child_export.inherited_source {
        assert_eq!(child.get(key), Some(*value));
    }
    for (key, value) in &child_export.overrides {
        assert_eq!(child.get(key), Some(*value));
    }
    for key in &child_export.masks {
        assert_eq!(child.get(key), None);
    }

    let versioned = VerMap::<u64, u32>::from_meta(result.versioned)?;
    // The reopened branch inventory must equal the exported one; in
    // particular the allocation-only scratch branch must not survive.
    let mut branch_names: Vec<String> = versioned
        .list_branches()
        .into_iter()
        .map(|(_, name)| name)
        .collect();
    branch_names.sort();
    let mut expected_branches = doc.versioned.branch_names.clone();
    expected_branches.sort();
    assert_eq!(branch_names, expected_branches, "branch inventory mismatch");
    // The destination allocations must differ from the source IDs, and the
    // imported commit must preserve the source parent count.
    assert_ne!(result.main_commit_raw, doc.versioned.source_main_commit_raw);
    assert_ne!(
        result.feature_branch_raw,
        doc.versioned.source_feature_branch_raw
    );
    let imported_commit = versioned
        .get_commit(CommitId::from_raw(result.main_commit_raw))
        .ok_or("imported main commit is missing")?;
    assert_eq!(imported_commit.parents().len(), doc.versioned.commit_parents);
    let main_entries: Vec<(u64, u32)> = versioned
        .at(CommitId::from_raw(result.main_commit_raw))?
        .iter()
        .collect();
    assert_eq!(main_entries, doc.versioned.main_entries);
    // Independently compare the reopened main branch snapshot with the
    // committed rows plus the source's pending main edits.
    let expected_main = &doc.versioned.main_working_snapshot;
    let main_snapshot: Vec<(u64, u32)> = versioned
        .snapshot(versioned.main_branch())?
        .iter()
        .collect();
    assert_eq!(&main_snapshot, expected_main);
    let main_head = versioned.head_commit(versioned.main_branch())?.ok_or("main head missing")?;
    assert_eq!(result.source_main_head_raw, doc.versioned.source_main_head_raw);
    if doc.versioned.source_main_head_raw == doc.versioned.source_main_commit_raw {
        assert_eq!(main_head.id(), imported_commit.id());
    } else {
        assert_eq!(main_head.parents(), [imported_commit.id()]);
    }
    assert_eq!(main_head.id().raw(), result.main_head_raw);
    assert_ne!(result.main_head_raw, doc.versioned.source_main_head_raw);
    assert_eq!(versioned.at(main_head.id())?.iter().collect::<Vec<_>>(), doc.versioned.main_head_entries);
    let feature = BranchId::from_raw(result.feature_branch_raw);
    assert_eq!(versioned.branch_id(&doc.versioned.branch_name), Some(feature));
    assert_eq!(versioned.branch_id("main"), Some(versioned.main_branch()));
    assert_eq!(
        versioned.head_commit(feature)?.map(|head| head.id()),
        Some(imported_commit.id())
    );
    let feature_snapshot: Vec<_> = versioned.snapshot(feature)?.iter().collect();
    assert_eq!(feature_snapshot, doc.versioned.feature_snapshot);
    for (branch, added, removed) in [
        (versioned.main_branch(), &doc.versioned.pending_main_added, &doc.versioned.pending_main_removed),
        (feature, &doc.versioned.pending_added, &doc.versioned.pending_removed),
    ] {
        let (actual_added, actual_removed) = collect_pending(&versioned, branch)?;
        assert_eq!(&actual_added, added);
        assert_eq!(&actual_removed, removed);
        assert_eq!(versioned.has_uncommitted(branch)?, !added.is_empty() || !removed.is_empty());
    }

    // Application references were rewritten to the destination IDs.
    let refs = Mapx::<String, u64>::from_meta(result.refs)?;
    assert_eq!(refs.get("main_commit"), Some(result.main_commit_raw));
    assert_eq!(refs.get("feature_branch"), Some(result.feature_branch_raw));
    let feature = BranchId::from_raw(
        refs.get("feature_branch").ok_or("missing feature reference")?,
    );
    assert_eq!(
        versioned.snapshot(feature)?.iter().collect::<Vec<_>>(),
        doc.versioned.feature_snapshot
    );

    for export in &doc.vecdex {
        let (_, id) = result
            .vecdex
            .iter()
            .find(|(name, _)| name == &export.name)
            .ok_or("missing imported vecdex")?;
        let index = VecDexDyn::<u64>::from_meta(*id)?;
        assert_eq!(index.len() as usize, export.vectors.len());
        for (key, vector) in &export.vectors {
            assert_eq!(index.get(key), Some(vector.clone()));
        }
        // An empty index has no query to reveal a substituted metric.
        assert_eq!(index.metric(), metric_from_name(&export.metric)?);
        let config = index.config();
        assert_eq!(config.dim, export.dim);
        assert_eq!(config.m, export.m);
        assert_eq!(config.m_max0, export.m_max0);
        assert_eq!(config.ef_construction, export.ef_construction);
        assert_eq!(config.ef_search, export.ef_search);
        if export.expected_nearest.is_some() {
            use vsdb::DistanceMetric;
            let expected_key = export.expected_nearest.ok_or("missing source neighbor")?;
            export.vectors.iter().find(|(key, _)| *key == expected_key)
                .ok_or("source search returned an unknown key")?;
            let distance_for = |vector: &[f32]| match index.metric() {
                MetricKind::L2 => vsdb::L2.distance(&export.query, vector),
                MetricKind::Cosine => vsdb::Cosine.distance(&export.query, vector),
                MetricKind::InnerProduct => vsdb::InnerProduct.distance(&export.query, vector),
            };
            // Check the known metric-sensitive fixture by exhaustive distance,
            // independently of either approximate search result.
            if export.metric == "Cosine" && export.query == [1.0, 0.0]
                && export.vectors.len() == 2
                && export.vectors.contains(&(1, vec![1.0, 0.1]))
                && export.vectors.contains(&(2, vec![10.0, 0.0])) {
                let exact = export.vectors.iter().min_by(|a, b|
                    distance_for(&a.1).total_cmp(&distance_for(&b.1)))
                    .ok_or("empty metric fixture")?;
                assert_eq!(exact.0, 2);
            }
            let nearest = index.search(&export.query, 1)?;
            let (key, distance) = nearest.first().ok_or("populated index returned no neighbor")?;
            let vector = index.get(key).ok_or("search returned an unknown key")?;
            let calculated = match index.metric() {
                MetricKind::L2 => vsdb::L2.distance(&export.query, &vector),
                MetricKind::Cosine => vsdb::Cosine.distance(&export.query, &vector),
                MetricKind::InnerProduct => vsdb::InnerProduct.distance(&export.query, &vector),
            };
            assert!(*distance == calculated || (distance - calculated).abs() < 1e-5);
        }
    }

    println!("v20 verified the imported destination at {}", fresh_base.display());
    Ok(())
}

#[cfg(not(feature = "v20"))]
fn verify_import(
    _export_path: &Path,
    _fresh_base: &Path,
) -> Result<(), Box<dyn Error>> {
    Err("verify-import must be built with the v20 feature".into())
}

////////////////////////////////////////////////////////////////////////////
// v19 byte fixture
////////////////////////////////////////////////////////////////////////////

#[cfg(not(feature = "v20"))]
fn write_fixture(output: &Path) -> Result<(), Box<dyn Error>> {
    use std::ops::RangeInclusive;

    let mut exhausted: RangeInclusive<u8> = 255..=255;
    while exhausted.next().is_some() {}
    let v6 = SocketAddrV6::new(
        std::net::Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, 1),
        8080,
        7,
        42,
    );
    let rows: Vec<(String, Vec<u8>)> = vec![
        ("u8_7".into(), 7u8.encode_key()),
        ("u32_1".into(), 1u32.encode_key()),
        ("u32_300".into(), 300u32.encode_key()),
        ("u64_1".into(), 1u64.encode_key()),
        ("i32_neg1".into(), (-1i32).encode_key()),
        ("bool_false".into(), false.encode_value()),
        ("bool_true".into(), true.encode_value()),
        ("string_a_b".into(), "a/b".to_string().encode_value()),
        ("bytes_0_255".into(), vec![0u8, 255].encode_value()),
        ("array_1_2_3".into(), [1u8, 2, 3].encode_key()),
        ("socket_v6".into(), v6.encode_key()),
        (
            "socket_v4".into(),
            SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 80).encode_key(),
        ),
        ("path_single".into(), PathBuf::from("a/b").encode_key()),
        ("path_double".into(), PathBuf::from("a//b").encode_key()),
        ("range_exhausted".into(), exhausted.encode_value()),
        ("range_fresh_wide".into(), (0u8..=255u8).encode_value()),
        (
            "json_false".into(),
            serde_json::Value::Bool(false).encode_value(),
        ),
        (
            "json_zero".into(),
            serde_json::Value::Number(0u64.into()).encode_value(),
        ),
    ];
    write_bytes(output, &postcard::to_allocvec(&rows)?)?;
    println!("v19 wrote the byte fixture to {}", output.display());
    Ok(())
}

#[cfg(feature = "v20")]
fn write_fixture(_output: &Path) -> Result<(), Box<dyn Error>> {
    Err("write-fixture must be built without the v20 feature".into())
}

////////////////////////////////////////////////////////////////////////////
// Entry point
////////////////////////////////////////////////////////////////////////////

fn main() -> Result<(), Box<dyn Error>> {
    let mut args = env::args_os().skip(1);
    let mode = args.next().ok_or("usage: compat_driver <mode> <paths...>")?;
    let paths: Vec<_> = args.map(std::path::PathBuf::from).collect();
    match (mode.to_str(), paths.as_slice()) {
        (Some("write-fixture"), [out]) => write_fixture(out),
        (Some("populate"), [root, records]) => populate(root, records),
        (Some("open-update"), [root, records]) => open_update(root, records),
        (Some("verify-update"), [root, records]) => verify_update(root, records),
        (Some("reject"), [root, records]) => reject_incompatible(root, records),
        (Some("mutate-control-dag"), [root, records]) => mutate_control_dag(root, records),
        (Some("check-inventory"), [root, records]) => check_inventory(root, records),
        (Some("write-bad-key-handle"), [root, handle, tag]) => {
            write_bad_key_handle(root, handle, tag)
        },
        (Some("reverse-reader"), [handle, root, control]) => reverse_reader(handle, root, control),
        (Some("seed-export"), [root, records]) => seed_export(root, records),
        (Some("export"), [root, records, out]) => export_store(root, records, out),
        (Some("import"), [export, root]) => import_export(export, root, false),
        (Some("import"), [export, root, flag]) if flag == Path::new("--resolve-last") => {
            import_export(export, root, true)
        }
        #[cfg(feature = "v20")]
        (Some("import-stage"), [export, root]) => import_stage(export, root, false),
        #[cfg(feature = "v20")]
        (Some("import-stage"), [export, root, flag]) if flag == Path::new("--resolve-last") => {
            import_stage(export, root, true)
        }
        (Some("verify-import"), [export, root]) => verify_import(export, root),
        _ => Err(format!("invalid arguments for mode {mode:?}; see codec-compatibility.md").into()),
    }
}

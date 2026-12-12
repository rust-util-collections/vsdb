//! Key and value codecs, typed readers and shared [`vsdb_core::common`] types.

/// Key and value encoding traits.
pub mod ende;
mod frame;
pub(crate) mod guard;
mod reader;
#[cfg(test)]
pub(crate) use frame::parse_prefix_handle;
pub(crate) use frame::{
    PrefixFrame, basic_inner, deserialize_prefix_handle, open_raw,
    parse_prefix_handle_checked, serialize_prefix_handle,
};
pub use reader::*;
pub(crate) mod macros;
pub(crate) mod staged;

pub use vsdb_core::common::*;

use vsdb_core::MapxRaw;

use error::{Result, VsdbError};
use serde::{Serialize, de::DeserializeOwned};
use std::{
    any::type_name,
    fs,
    io::ErrorKind,
    path::{Path, PathBuf},
    thread,
};

/// Serializes the save path choice for typed handles. Two views of one node
/// share a primary metadata path, so choosing the path and publishing the
/// file must not interleave.
static META_SAVE_LOCK: parking_lot::Mutex<()> = parking_lot::Mutex::new(());

const PREFIX_FRAME_MAGIC: &[u8; 8] = b"VSTYPE04";

/// Whether the thread was already unwinding when a write-back guard was
/// created.
///
/// A guard whose drop runs while a panic that began after its creation is
/// still unwinding discards its buffered edit instead of persisting it
/// (which also avoids encoding user values, or a second panic, while
/// unwinding). A guard created during unwinding — e.g. inside a `Drop` —
/// writes normally. A panic the caller catches while the guard remains
/// alive cannot be observed by the guard, which writes back on its later
/// drop.
#[derive(Clone, Copy, Debug)]
pub(crate) struct UnwindMark(bool);

impl UnwindMark {
    #[inline(always)]
    pub(crate) fn new() -> Self {
        Self(thread::panicking())
    }

    /// True when the thread was not panicking when this mark was taken and a
    /// panic is still unwinding now. A panic caught by the caller stops
    /// counting once its unwind has finished, and a mark taken during
    /// unwinding never reports an interruption.
    #[inline(always)]
    pub(crate) fn interrupted(self) -> bool {
        !self.0 && thread::panicking()
    }
}

/// Typed wrappers backed by a single raw map.
pub(crate) trait SingleMap: Sized {
    fn from_raw(raw: MapxRaw) -> Self;
    fn raw(&self) -> &MapxRaw;
}
impl SingleMap for MapxRaw {
    fn from_raw(raw: MapxRaw) -> Self {
        raw
    }
    fn raw(&self) -> &MapxRaw {
        self
    }
}

/// Builds the [`VsdbError::Corrupt`] error for invalid persisted state.
pub(crate) fn corrupt(detail: impl Into<String>) -> VsdbError {
    VsdbError::Corrupt {
        detail: detail.into(),
    }
}

pub(crate) fn ensure_writable(ns: &Namespace, operation: &'static str) -> Result<()> {
    if ns.is_read_only() {
        Err(error::VsdbError::ReadOnly { operation })
    } else {
        Ok(())
    }
}

pub(crate) fn ensure_process_writable(operation: &'static str) -> Result<()> {
    if vsdb_open_mode() == OpenMode::ReadOnly {
        return Err(error::VsdbError::ReadOnly { operation });
    }
    #[cfg(test)]
    tests::pause_before_freeze();
    // Freeze configuration under `VSDB_BASE_DIR` before re-checking the mode so
    // a racing `vsdb_configure(VsdbOptions::read_only(..))` cannot flip the
    // process read-only between this guard and the caller's `MapxRaw::new()`.
    // The fallible getter reports a base root that cannot be anchored (for
    // example a relative `VSDB_BASE_DIR` after its working directory was
    // removed) instead of panicking.
    let _ = vsdb_try_get_base_dir()?;
    if vsdb_open_mode() == OpenMode::ReadOnly {
        return Err(error::VsdbError::ReadOnly { operation });
    }
    Ok(())
}

fn fnv1a64(bytes: &[u8]) -> u64 {
    const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    const FNV_PRIME: u64 = 0x0100_0000_01b3;
    bytes.iter().fold(FNV_OFFSET, |h, &b| {
        (h ^ u64::from(b)).wrapping_mul(FNV_PRIME)
    })
}

/// Fills `dst` from the operating system's random source.
///
/// Unlike `rand::random`, this does not touch thread-local generator state
/// and therefore stays available inside a TLS finalizer, where collection
/// constructors may run during thread teardown.
pub(crate) fn os_random_bytes(dst: &mut [u8]) {
    try_os_random_bytes(dst).expect("vsdb: OS randomness unavailable");
}

/// Fallible form of [`os_random_bytes`] for operations that report errors.
pub(crate) fn try_os_random_bytes(dst: &mut [u8]) -> Result<()> {
    #[cfg(test)]
    if tests::os_randomness_failure() {
        return Err(VsdbError::Io(std::io::Error::other(
            "injected OS randomness failure",
        )));
    }
    vsdb_os_random_bytes(dst)
}

/// Returns 8 bytes of operating-system randomness as a `u64`.
pub(crate) fn os_random_u64() -> u64 {
    let mut bytes = [0u8; 8];
    os_random_bytes(&mut bytes);
    u64::from_le_bytes(bytes)
}

/// Fallible form of [`os_random_u64`] for operations that report errors.
pub(crate) fn try_os_random_u64() -> Result<u64> {
    let mut bytes = [0u8; 8];
    try_os_random_bytes(&mut bytes)?;
    Ok(u64::from_le_bytes(bytes))
}

/// Returns an operating-system random value in `[0, 1)`.
///
/// Fallible form for operations that report randomness errors instead of
/// panicking.
pub(crate) fn try_os_random_f64() -> Result<f64> {
    // 53 random bits — the f64 mantissa precision — scaled to the unit
    // interval, matching the distribution of `rand::random::<f64>()`.
    Ok((try_os_random_u64()? >> 11) as f64 * (1.0 / (1u64 << 53) as f64))
}

/// Returns an operating-system random value below `bound`.
///
/// Uses the upper half of a 128-bit product, so the modulo bias is below
/// `2^-64` without a rejection loop. Fallible form for operations that
/// report randomness errors instead of panicking.
pub(crate) fn try_os_random_below(bound: u64) -> Result<u64> {
    debug_assert!(bound > 0);
    Ok(((try_os_random_u64()? as u128 * bound as u128) >> 64) as u64)
}

/// Type tag written by this version: the hash of the full Rust type name.
///
/// The tag exists to reject restoring a handle as the wrong type (a false
/// rejection is safer than silent type confusion). Module paths must stay:
/// unrelated same-named types can have different schemas whose encoded bytes
/// happen to overlap. Moving a persisted type therefore needs an explicit
/// migration. This is an identity check, not a schema fingerprint: changing
/// fields while retaining the same type name still requires schema versioning.
///
/// `type_name` is not a unique identifier: distinct types declared in sibling
/// blocks of one function can report the same path and therefore the same
/// tag. Persisted application schemas must use distinct, stable
/// module-qualified names; the format cannot detect such a collision.
pub(crate) fn type_tag<T: ?Sized>() -> u64 {
    fnv1a64(type_name::<T>().as_bytes())
}

/// Serializes `value` with `postcard` and writes it to the owning
/// namespace's instance-meta directory under `id.map_id`.
///
/// The write is atomic (tmp + fsync + rename), so a crash mid-save can
/// never leave a truncated meta file behind.
///
/// # Errors
///
/// Returns [`error::VsdbError::ReadOnly`] in read-only mode, or an
/// encoding/storage error.
pub fn save_instance_meta(id: InstanceId, value: &impl Serialize) -> Result<()> {
    let ns = Namespace::open(id.ns.unwrap_or(DEFAULT_NS_ID))?;
    ensure_writable(&ns, "metadata save")?;
    let path = ns.meta_path(id.map_id);
    create_dir_all_durable(path.parent().expect("has parent"))?;
    let bytes = postcard::to_allocvec(value)?;
    atomic_write_file(&path, &bytes)?;
    Ok(())
}

/// Type-tagged sidecar path for one saved handle type. The primary path
/// keeps the first saved view for compatibility with earlier releases.
pub(crate) fn typed_meta_path<T: ?Sized>(primary: &Path) -> PathBuf {
    primary.with_extension(format!("view-{:016x}", type_tag::<T>()))
}

/// Saves a typed handle while preserving one metadata file per saved view
/// type. The first save for a node keeps the primary path; a later save
/// whose encoding differs (another collection view of the same node) writes
/// a type-tagged sidecar instead of overwriting that view. Once a view's
/// sidecar exists, every later save of that view rewrites the sidecar —
/// never the primary — so a repeat save also repairs a sidecar that the
/// loader selects and a damaged one cannot leave the view unrestorable.
pub(crate) fn save_typed_instance_meta<T: Serialize>(
    id: InstanceId,
    value: &T,
) -> Result<()> {
    let ns = Namespace::open(id.ns.unwrap_or(DEFAULT_NS_ID))?;
    ensure_writable(&ns, "metadata save")?;
    let primary = ns.meta_path(id.map_id);
    let bytes = postcard::to_allocvec(value)?;
    // The guard covers the write as well as the read/compare/choose step:
    // two first saves of different views must not both observe a missing
    // primary, both pick it, and overwrite one another.
    let _guard = META_SAVE_LOCK.lock();
    let sidecar = typed_meta_path::<T>(&primary);
    let sidecar_exists = match fs::metadata(&sidecar) {
        Ok(_) => true,
        Err(err) if err.kind() == ErrorKind::NotFound => false,
        Err(err) => return Err(err.into()),
    };
    // An existing sidecar is the file the loader for this view selects, so
    // write there even when the primary already holds identical bytes.
    let path = if sidecar_exists {
        sidecar
    } else {
        match fs::read(&primary) {
            Ok(saved) if saved != bytes => sidecar,
            Ok(_) => primary,
            Err(err) if err.kind() == ErrorKind::NotFound => primary,
            Err(err) => return Err(err.into()),
        }
    };
    create_dir_all_durable(path.parent().expect("has parent"))?;
    atomic_write_file(&path, &bytes)?;
    Ok(())
}

/// Typed-handle counterpart of [`load_instance_meta_checked`]. A
/// type-tagged sidecar is preferred; when it is absent the primary file is
/// read, so first-save and legacy primary-only metadata still restores. The
/// requested handle type, strict EOF, namespace and map ID are all enforced
/// before the frame is opened.
pub(crate) fn load_typed_instance_meta_checked<T>(
    id: InstanceId,
    open: impl FnOnce(PrefixFrame<'_>) -> Result<T>,
    instance_id: impl FnOnce(&T) -> InstanceId,
) -> Result<T> {
    let id = InstanceId::new(id.map_id, id.ns.unwrap_or(DEFAULT_NS_ID));
    let ns = Namespace::open(id.ns.unwrap_or(DEFAULT_NS_ID))?;
    let primary = ns.meta_path(id.map_id);
    let typed = typed_meta_path::<T>(&primary);
    let bytes = match fs::read(&typed) {
        Ok(bytes) => bytes,
        Err(err) if err.kind() == ErrorKind::NotFound => fs::read(&primary)?,
        Err(err) => return Err(err.into()),
    };
    let (raw_frame, rest): (&[u8], _) = postcard::take_from_bytes(&bytes)?;
    if !rest.is_empty() {
        return Err(VsdbError::Decode {
            detail: "trailing bytes in instance metadata".into(),
        });
    }
    let frame = frame::parse_prefix_handle_checked::<T>(raw_frame, Some(id))?;
    let value = open(frame)?;
    let found = instance_id(&value);
    if found != id {
        return Err(error::VsdbError::Decode {
            detail: format!(
                "metadata identity mismatch: requested {id}, payload names {found}"
            ),
        });
    }
    Ok(value)
}

/// Reads the meta file for `id` and deserializes it as `T`.
///
/// Resolution is deterministic, never a search: `id.ns` names the meta
/// directory (`None` ⇒ the default namespace's). This function does not
/// itself require the typed-handle magic or type tag. Those gates run
/// when `T` is a collection handle (`from_meta` / `Deserialize`). A
/// non-handle payload written by [`save_instance_meta`] is returned as
/// postcard decodes it.
pub fn load_instance_meta<T: DeserializeOwned>(id: InstanceId) -> Result<T> {
    let ns = Namespace::open(id.ns.unwrap_or(DEFAULT_NS_ID))?;
    load_meta_file(&ns.meta_path(id.map_id))
}

pub(crate) fn load_meta_file<T: DeserializeOwned>(path: &Path) -> Result<T> {
    let bytes = fs::read(path)?;
    let (value, rest) = postcard::take_from_bytes(&bytes)?;
    if !rest.is_empty() {
        return Err(VsdbError::Decode {
            detail: "trailing bytes in instance metadata".into(),
        });
    }
    Ok(value)
}

pub(crate) fn load_instance_meta_checked<T>(
    id: InstanceId,
    open: impl FnOnce(PrefixFrame<'_>) -> Result<T>,
    instance_id: impl FnOnce(&T) -> InstanceId,
) -> Result<T> {
    let id = InstanceId::new(id.map_id, id.ns.unwrap_or(DEFAULT_NS_ID));
    let ns = Namespace::open(id.ns.unwrap_or(DEFAULT_NS_ID))?;
    let bytes = fs::read(ns.meta_path(id.map_id))?;
    let (raw_frame, rest): (&[u8], _) = postcard::take_from_bytes(&bytes)?;
    if !rest.is_empty() {
        return Err(VsdbError::Decode {
            detail: "trailing bytes in instance metadata".into(),
        });
    }
    let frame = frame::parse_prefix_handle_checked::<T>(raw_frame, Some(id))?;
    let value = open(frame)?;
    let found = instance_id(&value);
    if found != id {
        return Err(error::VsdbError::Decode {
            detail: format!(
                "metadata identity mismatch: requested {id}, payload names {found}"
            ),
        });
    }
    Ok(value)
}

#[cfg(test)]
mod type_tag_test {
    use super::*;

    mod a {
        #[derive(serde::Serialize, serde::Deserialize)]
        pub struct Row(pub u32);
    }
    mod b {
        #[derive(serde::Serialize, serde::Deserialize)]
        pub struct Row(pub u32);
    }

    #[test]
    fn tags_distinguish_qualified_types_and_parameters() {
        use crate::{Mapx, MapxOrd};
        // Same leaf name and shape are insufficient to establish identity.
        assert_ne!(
            type_tag::<Mapx<u32, a::Row>>(),
            type_tag::<Mapx<u32, b::Row>>()
        );
        // Different parameters and collection wrappers also differ.
        assert_ne!(
            type_tag::<Mapx<u32, a::Row>>(),
            type_tag::<Mapx<u64, a::Row>>()
        );
        assert_ne!(
            type_tag::<Mapx<u32, u32>>(),
            type_tag::<MapxOrd<u32, u32>>()
        );
    }

    #[test]
    fn basic_handles_are_flat() {
        use crate::Mapx;
        let mut m = Mapx::<u8, u8>::new();
        m.insert(&7, &11);
        let frame = postcard::to_allocvec(&m).unwrap();
        assert_eq!(frame.len(), 37);
        assert_eq!(&frame[1..9], PREFIX_FRAME_MAGIC);
        // Pin the persisted eight-byte type tag. A change to the hash or its
        // derivation would otherwise pass while making saved handles
        // unrestorable.
        assert_eq!(&frame[9..17], &[0, 77, 7, 159, 175, 138, 20, 199]);
        assert_eq!(&frame[17..25], &m.instance_id().map_id.to_le_bytes());
        let restored: Mapx<u8, u8> = postcard::from_bytes(&frame).unwrap();
        assert_eq!(restored.get(&7), Some(11));
        assert!(postcard::from_bytes::<Mapx<u8, u16>>(&frame).is_err());
    }
}

#[cfg(test)]
pub(crate) use tests::inject_os_randomness_failure;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{HnswConfig, L2, SlotDex, VecDexL2};
    use std::{
        cell::{Cell, RefCell},
        env,
        panic::catch_unwind,
        path::PathBuf,
        process::Command,
        sync::mpsc::{Receiver, SyncSender, sync_channel},
    };

    type FreezeRendezvous = (SyncSender<()>, Receiver<()>);

    thread_local! {
        static BEFORE_FREEZE_HOOK: RefCell<Option<FreezeRendezvous>> =
            const { RefCell::new(None) };
        static FAIL_OS_RANDOMNESS: Cell<bool> = const { Cell::new(false) };
    }

    pub(super) fn os_randomness_failure() -> bool {
        FAIL_OS_RANDOMNESS.with(Cell::get)
    }

    pub(crate) struct OsRandomFailureGuard;

    impl Drop for OsRandomFailureGuard {
        fn drop(&mut self) {
            FAIL_OS_RANDOMNESS.with(|flag| flag.set(false));
        }
    }

    pub(crate) fn inject_os_randomness_failure() -> OsRandomFailureGuard {
        let was_set = FAIL_OS_RANDOMNESS.with(|flag| flag.replace(true));
        assert!(!was_set, "OS randomness failure already injected");
        OsRandomFailureGuard
    }

    pub(super) fn pause_before_freeze() {
        if let Some((entered, resume)) =
            BEFORE_FREEZE_HOOK.with(|slot| slot.borrow_mut().take())
        {
            entered.send(()).expect("notify configure thread");
            resume.recv().expect("wait for configure thread");
        }
    }

    #[test]
    fn constructors_racing_read_only_configure_return_read_only_without_panic() {
        const CHILD_ROLE: &str = "VSDB_STRATA_RO_TOCTOU_ROLE";
        const CHILD_BASE: &str = "VSDB_STRATA_RO_TOCTOU_BASE";

        if let Some(role) = env::var_os(CHILD_ROLE) {
            let base = PathBuf::from(env::var_os(CHILD_BASE).unwrap());
            let role = role.to_str().unwrap();

            if role == "seed" {
                vsdb_configure(VsdbOptions::new(&base)).unwrap();
                let _ = Namespace::default_ns();
                vsdb_flush();
                return;
            }

            let (entered_tx, entered_rx) = sync_channel(0);
            let (resume_tx, resume_rx) = sync_channel(0);
            let role_owned = role.to_owned();

            let worker = thread::spawn(move || {
                BEFORE_FREEZE_HOOK
                    .with(|slot| slot.replace(Some((entered_tx, resume_rx))));
                catch_unwind(|| match role_owned.as_str() {
                    "slotdex" => SlotDex::<u64, u64>::new(8, false).map(|_| ()),
                    "vecdex" => VecDexL2::<u64>::new_with_metric(
                        L2,
                        HnswConfig {
                            dim: 4,
                            ..Default::default()
                        },
                    )
                    .map(|_| ()),
                    other => panic!("unexpected role {other}"),
                })
            });

            entered_rx.recv().expect("worker entered freeze window");
            vsdb_configure(VsdbOptions::read_only(&base)).unwrap();
            resume_tx.send(()).expect("resume worker");

            let outcome = worker
                .join()
                .unwrap()
                .expect("constructor must return Err(ReadOnly) instead of panicking");
            let expected_op = match role {
                "slotdex" => "slot index new",
                "vecdex" => "vector index new",
                _ => unreachable!(),
            };
            assert!(
                matches!(outcome, Err(VsdbError::ReadOnly { operation }) if operation == expected_op),
                "role {role}: expected Err(ReadOnly({expected_op:?})), got {outcome:?}"
            );
            return;
        }

        struct RemoveOnDrop(PathBuf);
        impl Drop for RemoveOnDrop {
            fn drop(&mut self) {
                let _ = fs::remove_dir_all(&self.0);
            }
        }

        let scratch = env::temp_dir()
            .join(format!("vsdb_strata_ro_toctou_{}", rand::random::<u128>()));
        fs::create_dir_all(&scratch).unwrap();
        let _cleanup = RemoveOnDrop(scratch.clone());
        let base = scratch.join("base");

        for role in ["seed", "slotdex", "vecdex"] {
            let output = Command::new(env::current_exe().unwrap())
                .args([
                    "--exact",
                    "common::tests::constructors_racing_read_only_configure_return_read_only_without_panic",
                    "--nocapture",
                ])
                .env(CHILD_ROLE, role)
                .env(CHILD_BASE, &base)
                .env("VSDB_BASE_DIR", &base)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "role {role} failed:\n{}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr),
            );
        }
    }
}

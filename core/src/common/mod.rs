//! Process configuration, namespaces, storage types and errors.

pub(crate) mod engine;
/// Structured error types for the VSDB public API.
pub mod error;
mod ids;
pub use ids::{BranchId, CommitId};
mod range;
pub use range::RawRangeBounds;
/// Namespaces: anonymous placement groups (independent engine instances).
pub mod namespace;
mod universe;

use error::{Result, VsdbError};
pub use namespace::{DEFAULT_NS_ID, InstanceId, Namespace, NamespaceOpts, NsId, NsInfo};
use parking_lot::Mutex;
use std::{
    env, fs, io,
    mem::size_of,
    path::{Path, PathBuf},
    sync::{
        OnceLock,
        atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering},
    },
};

/////////////////////////////////////////////////////////////////////////////
/////////////////////////////////////////////////////////////////////////////

/// Owned storage bytes.
pub type RawBytes = Vec<u8>;
/// An encoded key.
pub type RawKey = RawBytes;
/// An encoded value.
pub type RawValue = RawBytes;
/// One map's edits in a co-located write: `Some` stores a value and `None`
/// removes the key.
pub type ColocatedEdits<'a> = &'a [(&'a [u8], Option<&'a [u8]>)];

/// A numeric map prefix.
pub type Pre = u64;
/// The size of a prefix in bytes.
pub const PREFIX_SIZE: usize = size_of::<Pre>();
/// The stored bytes of a map prefix.
pub type PreBytes = [u8; PREFIX_SIZE];

pub(crate) const MMDB_SHARD_LEVELS: usize = 7;

/// Bytes in one KiB.
pub const KB: u64 = 1 << 10;
/// Bytes in one MiB.
pub const MB: u64 = 1 << 20;
/// Bytes in one GiB.
pub const GB: u64 = 1 << 30;

/// The first allocatable prefix: everything below this value is reserved
/// (never issued by the allocator). Doubles as the allocator's initial
/// persisted value.
const PREFIX_ALLOC_START: Pre = 4096_0000;
/// The biggest reserved ID.
pub const BIGGEST_RESERVED_ID: Pre = PREFIX_ALLOC_START - 1;

/////////////////////////////////////////////////////////////////////////////
/////////////////////////////////////////////////////////////////////////////

const BASE_DIR_VAR: &str = "VSDB_BASE_DIR";

static VSDB_BASE_DIR: Mutex<Option<PathBuf>> = Mutex::new(None);

static VSDB_SYSTEM_DIR: OnceLock<PathBuf> = OnceLock::new();
static VSDB_CUSTOM_DIR: OnceLock<PathBuf> = OnceLock::new();

// A failed initialization leaves the cell empty, so a later call retries
// instead of failing for the rest of the process.
fn derived_dir(cell: &'static OnceLock<PathBuf>, name: &str) -> &'static Path {
    cell.get_or_init(|| {
        // Materializing a derived directory pins it to the current base
        // dir forever; freeze the base dir so a later `vsdb_configure`
        // fails loudly instead of silently splitting the directory tree
        // across two bases.
        vsdb_freeze_base_dir();
        universe::active().expect("vsdb: universe initialization failed");
        let mut d = vsdb_get_base_dir();
        d.push(name);
        if !vsdb_is_read_only() {
            create_dir_all_durable(&d).unwrap();
        }
        d
    })
}

/// Per-process sequence for atomic-write staging files.
static TMP_WRITE_SEQ: AtomicU64 = AtomicU64::new(0);

/// Creates a directory tree and synchronizes its directory entries.
///
/// Used by metadata and engine initialization across the two VSDB crates.
/// Synchronize existing ancestors on the same filesystem too: another caller
/// or an earlier failed attempt may have created them without completing their
/// durability fence. Ancestors strictly above the deepest pre-existing
/// directory stop at mount boundaries, traverse-only (`0o111`/`0o711`)
/// parents, and read-only parent mounts. Read-only mode returns an error
/// before touching the filesystem.
#[doc(hidden)]
pub fn create_dir_all_durable(path: &Path) -> Result<()> {
    if vsdb_is_read_only() {
        return Err(VsdbError::ReadOnly {
            operation: "directory creation",
        });
    }
    fn normalize_dir(p: &Path) -> &Path {
        if p.as_os_str().is_empty() {
            Path::new(".")
        } else {
            p
        }
    }
    let target = normalize_dir(path);
    let first_existing = target
        .ancestors()
        .map(normalize_dir)
        .find(|ancestor| fs::metadata(ancestor).is_ok());
    fs::create_dir_all(path)?;
    #[cfg(unix)]
    let mut target_dev = None;
    let mut passed_first_existing = false;
    for raw_ancestor in target.ancestors() {
        let ancestor = normalize_dir(raw_ancestor);
        if !passed_first_existing {
            let dir = fs::File::open(ancestor)?;
            #[cfg(unix)]
            if target_dev.is_none() {
                use std::os::unix::fs::MetadataExt;
                target_dev = Some(dir.metadata()?.dev());
            }
            dir.sync_all()?;
            if Some(ancestor) == first_existing {
                passed_first_existing = true;
            }
            continue;
        }
        let dir = match fs::File::open(ancestor) {
            Ok(dir) => dir,
            Err(e) if e.kind() == io::ErrorKind::PermissionDenied => break,
            Err(e) => return Err(e.into()),
        };
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            if dir.metadata()?.dev() != target_dev.expect("target device initialized") {
                break;
            }
        }
        match dir.sync_all() {
            Ok(()) => {}
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::PermissionDenied
                        | io::ErrorKind::InvalidInput
                        | io::ErrorKind::ReadOnlyFilesystem
                ) =>
            {
                break;
            }
            Err(e) => return Err(e.into()),
        }
    }
    Ok(())
}

/// Atomically and durably replaces the file at `path` with `bytes`.
///
/// Exclusively creates a unique staging sibling, fsyncs it, renames it over the
/// target, then fsyncs the parent directory — a crash mid-write can never
/// leave a truncated file at `path` (POSIX `rename` is atomic within a
/// filesystem), and a returned `Ok` survives power loss (without the
/// directory fsync the rename itself could be lost, making a freshly saved
/// instance unreachable). Concurrent calls are supported; each uses its own
/// staging file and the last rename selects the complete replacement.
///
/// # Errors
///
/// Returns [`VsdbError::ReadOnly`] before touching the filesystem in
/// read-only mode, or a storage error if the replacement fails. A failed
/// replacement removes its staging file on a best-effort basis.
pub fn atomic_write_file(path: &Path, bytes: &[u8]) -> Result<()> {
    atomic_write_file_with(path, |file| Ok(io::Write::write_all(file, bytes)?))
}

/// Streams a replacement into a unique sibling file, then syncs, renames
/// and syncs the parent directory. A writer error preserves the old file.
pub fn atomic_write_file_with(
    path: &Path,
    write: impl FnOnce(&mut fs::File) -> Result<()>,
) -> Result<()> {
    if vsdb_is_read_only() {
        return Err(VsdbError::ReadOnly {
            operation: "atomic file write",
        });
    }
    let (tmp, mut f) = loop {
        let mut tmp = path.as_os_str().to_owned();
        tmp.push(format!(
            ".{}.{}.tmp",
            std::process::id(),
            TMP_WRITE_SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let tmp = PathBuf::from(tmp);
        match fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp)
        {
            Ok(f) => break (tmp, f),
            // A crashed process with a reused pid may have left this name.
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e.into()),
        }
    };
    struct StagingFile<'a> {
        path: &'a Path,
        armed: bool,
    }
    impl Drop for StagingFile<'_> {
        fn drop(&mut self) {
            if self.armed {
                let _ = fs::remove_file(self.path);
            }
        }
    }
    let mut staging = StagingFile {
        path: &tmp,
        armed: true,
    };
    let result: Result<()> = (|| {
        write(&mut f)?;
        f.sync_all()?;
        drop(f);
        fs::rename(&tmp, path)?;
        let parent = match path.parent() {
            Some(p) if !p.as_os_str().is_empty() => p,
            _ => Path::new("."),
        };
        fs::File::open(parent)?.sync_all()?;
        Ok(())
    })();
    if result.is_ok() {
        staging.armed = false;
    }
    result
}

/// Decodes a little-endian integer.
///
/// # Panics
///
/// Panics if the slice length differs from the integer width.
macro_rules! parse_int {
    ($bytes: expr, $ty: ty) => {{
        let array: [u8; std::mem::size_of::<$ty>()] = $bytes[..].try_into().unwrap();
        <$ty>::from_le_bytes(array)
    }};
}
pub(crate) use parse_int;

/// Decodes a little-endian map prefix.
///
/// # Panics
///
/// Panics if the slice length differs from [`PREFIX_SIZE`].
macro_rules! parse_prefix {
    ($bytes: expr) => {
        $crate::common::parse_int!($bytes, $crate::common::Pre)
    };
}
pub(crate) use parse_prefix;

/////////////////////////////////////////////////////////////////////////////
/////////////////////////////////////////////////////////////////////////////

#[inline(always)]
fn gen_data_dir() -> io::Result<PathBuf> {
    if let Some(base) = env::var_os(BASE_DIR_VAR) {
        return absolute_base_dir(Path::new(&base));
    }
    if let Some(home) = env::var_os("HOME") {
        return absolute_base_dir(&PathBuf::from(home).join(".vsdb"));
    }
    // Allocate the fallback exclusively and privately: a PID-only name could
    // be reused by an exec'd restart or pre-created (even as a symlink) by a
    // local user sharing the temporary directory. Resolve a possibly
    // relative temporary directory before creating the child so the cached
    // path names the directory that was created even if another thread
    // changes the working directory in between.
    let parent = absolute_base_dir(&env::temp_dir())?;
    let dir = create_private_fallback_dir(&parent)?;
    eprintln!(
        "vsdb: neither VSDB_BASE_DIR nor HOME is set; \
         using private temporary directory {} (it is not reused across \
         restarts and remains after exit unless removed)",
        dir.display()
    );
    absolute_base_dir(&dir)
}

/// Creates a new, uniquely named directory under `parent` with owner-only
/// permissions on Unix.
fn create_private_fallback_dir(parent: &Path) -> io::Result<PathBuf> {
    let pid = std::process::id();
    for _ in 0..64 {
        // Use OS randomness rather than the thread-local generator: base-dir
        // selection can run inside a TLS finalizer, where `rand::random`
        // may panic because its generator is already destroyed.
        let mut random = [0u8; 8];
        vsdb_os_random_bytes(&mut random).map_err(|error| match error {
            VsdbError::Io(error) => error,
            other => io::Error::other(other),
        })?;
        let candidate =
            parent.join(format!(".vsdb_{pid}_{:016x}", u64::from_le_bytes(random)));
        match create_private_dir(&candidate) {
            Ok(()) => return Ok(candidate),
            Err(err) if err.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(err) => return Err(err),
        }
    }
    Err(io::Error::new(
        io::ErrorKind::AlreadyExists,
        "vsdb: could not allocate a unique temporary base directory",
    ))
}

/// Exclusively creates `path` as a directory. An existing file, directory or
/// symlink causes `AlreadyExists`; nothing is followed or modified.
#[cfg(unix)]
fn create_private_dir(path: &Path) -> io::Result<()> {
    use std::os::unix::fs::DirBuilderExt;
    fs::DirBuilder::new().mode(0o700).create(path)
}

#[cfg(not(unix))]
fn create_private_dir(path: &Path) -> io::Result<()> {
    fs::DirBuilder::new().create(path)
}

fn absolute_base_dir(path: &Path) -> io::Result<PathBuf> {
    // An empty base historically placed the engine's relative paths in ".".
    std::path::absolute(if path.as_os_str().is_empty() {
        Path::new(".")
    } else {
        path
    })
}

/// Returns `{base_dir}/__CUSTOM__/` for application files shared across
/// the universe. Serialized handles stored here reopen their owning
/// namespaces. Include this directory and any explicit namespace roots
/// when backing up the database.
///
/// In read-only mode this returns the path without creating the directory.
///
/// # Panics
///
/// Panics if the universe cannot be opened or the directory cannot be
/// created. A later call tries again.
#[inline(always)]
pub fn vsdb_get_custom_dir() -> &'static Path {
    derived_dir(&VSDB_CUSTOM_DIR, "__CUSTOM__")
}

/// Returns the internal system directory path of the **default
/// namespace** (`{base_dir}/__SYSTEM__/`; each namespace has its own
/// `__SYSTEM__` under its root — see [`Namespace::system_dir`]). Also home
/// to the universe-wide state that deliberately stays global: the
/// namespace registry and the prefix allocator ceiling.
///
/// Reserved for VSDB internal use (universe/engine headers, instance
/// metadata, and disposable trie checkpoints). Unlike
/// `Namespace::default_ns().system_dir()`, this only resolves the path: it
/// never opens the default engine. In read-only mode it returns the path
/// without creating the directory.
///
/// # Panics
///
/// Panics if the universe cannot be opened or the directory cannot be
/// created. A later call tries again.
#[inline(always)]
pub fn vsdb_get_system_dir() -> &'static Path {
    derived_dir(&VSDB_SYSTEM_DIR, "__SYSTEM__")
}

/// Returns the directory selected by [`vsdb_configure`]. Without explicit
/// configuration, it uses `VSDB_BASE_DIR`, then `$HOME/.vsdb`, then a fresh
/// private `0700` directory under the system temporary directory. The
/// fallback is unique to the process, is not reused across restarts, and
/// remains on disk after exit unless the application removes it.
/// Calling it freezes configuration so a subsequent [`vsdb_configure`] call
/// returns [`VsdbError::BaseDirFrozen`].
///
/// # Panics
///
/// Panics when a relative base directory cannot be resolved against the
/// current working directory (for example after that directory was removed),
/// or when the temporary fallback directory cannot be created (missing
/// temporary directory, denied permissions, or exhausted name attempts).
/// Fallible constructors resolve the same configured root without panicking.
#[inline(always)]
pub fn vsdb_get_base_dir() -> PathBuf {
    vsdb_try_get_base_dir().expect("vsdb: cannot resolve the default base directory")
}

/// Fallible form of [`vsdb_get_base_dir`] for constructors that report
/// errors instead of panicking.
///
/// Resolves and freezes the configured base directory exactly like the
/// infallible getter. A relative root is anchored to the working directory
/// at selection time; when that directory is gone, the underlying I/O error
/// is returned instead of panicking.
#[doc(hidden)]
#[inline(always)]
pub fn vsdb_try_get_base_dir() -> Result<PathBuf> {
    let mut base_dir = VSDB_BASE_DIR.lock();
    vsdb_freeze_base_dir();
    if let Some(base) = base_dir.as_ref() {
        return Ok(base.clone());
    }
    let selected = gen_data_dir()?;
    *base_dir = Some(selected.clone());
    Ok(selected)
}

/// Whether the base directory has been frozen (set manually or locked in
/// by the first database initialization).
static BASE_DIR_FROZEN: AtomicBool = AtomicBool::new(false);

/// Access capability selected for the whole VSDB universe in this process.
///
/// VSDB handles persist namespace ids but not an open mode, so the mode is
/// deliberately process-wide: automatic namespace opens during deserialization
/// cannot accidentally regain write capability. The selection is one-shot;
/// separate reader and writer processes are required for different modes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
#[repr(u8)]
pub enum OpenMode {
    /// Normal read-write operation.
    #[default]
    ReadWrite = 0,
    /// Open existing data without modifying the store.
    ///
    /// Existing handles can be restored and queried, including data recovered
    /// from residual WAL records in memory. No directory, format marker,
    /// allocator state, metadata, WAL, SST, or trie cache is written.
    ReadOnly = 1,
}

/// One-shot process configuration for a VSDB universe.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct VsdbOptions {
    /// Root of the default namespace and universe-wide metadata.
    pub base_dir: PathBuf,
    /// Capability used by the default and every non-default namespace.
    pub open_mode: OpenMode,
    /// Memory sizing input of the **default** namespace's engine, in MiB.
    ///
    /// `None` or zero falls back to the `VSDB_MEM_BUDGET_MB` environment
    /// variable, then to the fixed 2 GiB default. Cache and write-buffer
    /// sizes derive from this input with floors and caps; it is not a hard
    /// RSS limit. Non-default namespaces use [`NamespaceOpts::mem_budget_mb`].
    pub mem_budget_mb: Option<usize>,
}

impl VsdbOptions {
    /// Configures a normal read-write universe at `base_dir`.
    pub fn new(base_dir: impl Into<PathBuf>) -> Self {
        Self {
            base_dir: base_dir.into(),
            open_mode: OpenMode::ReadWrite,
            mem_budget_mb: None,
        }
    }

    /// Configures an existing universe for read-only access.
    ///
    /// The database must already be complete. All namespaces opened by the
    /// process inherit this capability; per-namespace mixed modes are not
    /// supported.
    pub fn read_only(base_dir: impl Into<PathBuf>) -> Self {
        Self {
            open_mode: OpenMode::ReadOnly,
            ..Self::new(base_dir)
        }
    }

    /// Sets the default namespace's memory sizing input, in MiB (see
    /// [`mem_budget_mb`](Self::mem_budget_mb)).
    pub fn with_mem_budget_mb(mut self, mb: usize) -> Self {
        self.mem_budget_mb = Some(mb);
        self
    }
}

/// Budget selected through [`VsdbOptions::mem_budget_mb`] (0 = unset).
static CONFIGURED_MEM_BUDGET_MB: AtomicUsize = AtomicUsize::new(0);

/// The default namespace's configured budget, if [`vsdb_configure`] set one.
pub(crate) fn configured_mem_budget_mb() -> Option<usize> {
    match CONFIGURED_MEM_BUDGET_MB.load(Ordering::Acquire) {
        0 => None,
        mb => Some(mb),
    }
}

static OPEN_MODE: AtomicU8 = AtomicU8::new(OpenMode::ReadWrite as u8);

/// Returns the process-wide access mode.
///
/// The default is [`OpenMode::ReadWrite`] until [`vsdb_configure`] selects a
/// mode. Calling this getter does not freeze the configuration.
#[inline(always)]
pub fn vsdb_open_mode() -> OpenMode {
    if OPEN_MODE.load(Ordering::Acquire) == OpenMode::ReadOnly as u8 {
        OpenMode::ReadOnly
    } else {
        OpenMode::ReadWrite
    }
}

#[inline(always)]
pub(crate) fn vsdb_is_read_only() -> bool {
    vsdb_open_mode() == OpenMode::ReadOnly
}

/// Freezes the base directory without touching the process environment.
///
/// Called by the engine when the database is first opened so that any
/// later [`vsdb_configure`] call fails instead of silently diverging from
/// the directory already in use.
#[inline(always)]
pub(crate) fn vsdb_freeze_base_dir() {
    BASE_DIR_FROZEN.store(true, Ordering::Release);
}

/// Selects the base directory, access capability, and default-namespace
/// memory budget before first use.
///
/// The choice is one-shot and process-wide: it applies to the default
/// namespace and every non-default namespace opened through a restored
/// handle. Call it before any other VSDB API; without it the base directory
/// comes from the `VSDB_BASE_DIR` environment variable (read, never
/// written), then defaults to `$HOME/.vsdb`, then to a fresh private `0700`
/// directory under the system temporary directory that is not reused across
/// restarts and remains after exit. Relative roots are resolved against the
/// working directory when selected and stay anchored there.
///
/// Read-only mode opens only complete existing datasets. Reads and in-memory
/// WAL recovery are supported without filesystem changes. Fallible write
/// operations return [`VsdbError::ReadOnly`]; legacy infallible collection
/// mutations panic; maintenance-only flush and deferred-delete calls are
/// no-ops.
///
/// It never touches the process environment, so it is safe to call from
/// any thread.
///
/// # Errors
///
/// Returns [`VsdbError::BaseDirFrozen`] if configuration was already selected
/// or any API that materializes/freezes a VSDB path was used first.
///
/// Returns the error from opening the universe, such as [`VsdbError::Io`]
/// while another process holds its writer lock, or [`VsdbError::Corrupt`]
/// for an invalid root. The selection stays in effect after such an error:
/// calling `vsdb_configure` again returns [`VsdbError::BaseDirFrozen`], and
/// the next API that needs the universe retries opening it with the
/// selected options.
pub fn vsdb_configure(options: VsdbOptions) -> Result<()> {
    // Publish all options while holding the lock used by path readers.
    // A first use either freezes configuration before this swap, or waits
    // for the selected base directory and options to become visible.
    let mut base_dir = VSDB_BASE_DIR.lock();
    if BASE_DIR_FROZEN.load(Ordering::Acquire) {
        return Err(VsdbError::BaseDirFrozen);
    }
    let selected = absolute_base_dir(&options.base_dir)?;
    // First use can freeze the choice while the relative path is resolving.
    if BASE_DIR_FROZEN.swap(true, Ordering::AcqRel) {
        return Err(VsdbError::BaseDirFrozen);
    }

    OPEN_MODE.store(options.open_mode as u8, Ordering::Release);
    CONFIGURED_MEM_BUDGET_MB
        .store(options.mem_budget_mb.unwrap_or(0), Ordering::Release);
    *base_dir = Some(selected.clone());
    universe::initialize(&selected, options.open_mode)?;
    Ok(())
}

/// Flushes the default namespace and every open non-default namespace to disk.
/// In [`OpenMode::ReadOnly`] this is a no-op.
///
/// # Panics
///
/// Panics on the first engine that fails to flush (see
/// [`Namespace::flush`]). Namespaces after it are left unflushed.
#[inline(always)]
pub fn vsdb_flush() {
    if vsdb_is_read_only() {
        return;
    }
    namespace::flush_all_open();
}

/// Fills `dst` with operating-system randomness without touching any
/// thread-local generator state.
///
/// `rand::random` panics when its thread-local generator has already been
/// destroyed during TLS teardown. OS randomness keeps working inside a
/// finalizer, where collection constructors may legitimately run.
#[doc(hidden)]
pub fn vsdb_os_random_bytes(dst: &mut [u8]) -> Result<()> {
    #[cfg(test)]
    if tests::os_randomness_failure() {
        return Err(VsdbError::Io(io::Error::other(
            "injected OS randomness failure",
        )));
    }
    use rand::{TryRng, rngs::SysRng};
    SysRng
        .try_fill_bytes(dst)
        .map_err(|error| VsdbError::Io(io::Error::other(error)))
}

/// Returns 16 bytes of operating-system randomness as a `u128`.
///
/// Fallible form for callers that must report a randomness failure
/// instead of unwinding.
pub(crate) fn try_os_random_u128() -> Result<u128> {
    let mut bytes = [0u8; 16];
    vsdb_os_random_bytes(&mut bytes)?;
    Ok(u128::from_le_bytes(bytes))
}

#[cfg(test)]
pub(crate) use tests::inject_os_randomness_failure;

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        cell::Cell,
        io::Write,
        panic::{AssertUnwindSafe, catch_unwind},
    };

    thread_local! {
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

    #[test]
    fn private_fallback_dirs_are_unique_private_and_empty() {
        let parent =
            env::temp_dir().join(format!("vsdb-private-{}", rand::random::<u128>()));
        fs::create_dir_all(&parent).unwrap();
        let first = create_private_fallback_dir(&parent).unwrap();
        let second = create_private_fallback_dir(&parent).unwrap();
        assert_ne!(first, second);
        for dir in [&first, &second] {
            assert!(dir.starts_with(&parent));
            assert_eq!(fs::read_dir(dir).unwrap().count(), 0);
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let mode = fs::metadata(dir).unwrap().permissions().mode();
                assert_eq!(mode & 0o077, 0, "group/other bits set: {mode:o}");
            }
        }
        fs::remove_dir_all(&parent).unwrap();
    }

    #[test]
    fn private_dir_creation_leaves_existing_entries_untouched() {
        let parent =
            env::temp_dir().join(format!("vsdb-collision-{}", rand::random::<u128>()));
        fs::create_dir_all(&parent).unwrap();

        let file = parent.join("file");
        fs::write(&file, b"keep").unwrap();
        assert_eq!(
            create_private_dir(&file).unwrap_err().kind(),
            io::ErrorKind::AlreadyExists
        );
        assert_eq!(fs::read(&file).unwrap(), b"keep");

        let dir = parent.join("dir");
        fs::create_dir(&dir).unwrap();
        assert_eq!(
            create_private_dir(&dir).unwrap_err().kind(),
            io::ErrorKind::AlreadyExists
        );
        assert_eq!(fs::read_dir(&dir).unwrap().count(), 0);

        #[cfg(unix)]
        {
            use std::os::unix::fs::symlink;
            let target = parent.join("target");
            fs::create_dir(&target).unwrap();
            fs::write(target.join("data"), b"keep").unwrap();
            let link = parent.join("link");
            symlink(&target, &link).unwrap();
            assert_eq!(
                create_private_dir(&link).unwrap_err().kind(),
                io::ErrorKind::AlreadyExists
            );
            assert_eq!(fs::read_link(&link).unwrap(), target);
            assert_eq!(fs::read(target.join("data")).unwrap(), b"keep");
        }
        fs::remove_dir_all(&parent).unwrap();
    }

    #[test]
    fn fallback_selection_is_cached_and_process_scoped() {
        use std::process::Command;

        const PROBE: &str = "VSDB_FALLBACK_SELECTION_PROBE";
        if env::var_os(PROBE).is_some() {
            let first = vsdb_try_get_base_dir().unwrap();
            let second = vsdb_try_get_base_dir().unwrap();
            assert_eq!(first, second);
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let mode = fs::metadata(&first).unwrap().permissions().mode();
                assert_eq!(mode & 0o077, 0);
            }
            return;
        }

        // Resolve to an absolute path so it matches the child's absolute
        // fallback even when the inherited temporary directory is relative.
        let parent = std::path::absolute(
            env::temp_dir().join(format!("vsdb-fallback-{}", rand::random::<u128>())),
        )
        .unwrap();
        fs::create_dir_all(&parent).unwrap();
        // Identify each child's selected directory from the test-owned parent
        // instead of parsing child stdout: `display()` would lose non-UTF-8
        // bytes and libtest may prefix the reported line.
        let entries = || -> Vec<PathBuf> {
            fs::read_dir(&parent)
                .unwrap()
                .map(|entry| entry.unwrap().path())
                .collect()
        };
        let mut reported = Vec::new();
        for _ in 0..2 {
            let before = entries();
            let out = Command::new(env::current_exe().unwrap())
                .args([
                    "--exact",
                    "common::tests::fallback_selection_is_cached_and_process_scoped",
                    "--nocapture",
                ])
                .env_remove("VSDB_BASE_DIR")
                .env_remove("HOME")
                // `env::temp_dir` reads TMPDIR on Unix and TMP/TEMP on
                // Windows; set every variable so the child selects this
                // test-owned parent on each supported platform.
                .env("TMPDIR", &parent)
                .env("TMP", &parent)
                .env("TEMP", &parent)
                .env(PROBE, "1")
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "child failed\nstdout:\n{}\nstderr:\n{}",
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr),
            );
            let mut created: Vec<PathBuf> = entries()
                .into_iter()
                .filter(|path| !before.contains(path))
                .collect();
            assert_eq!(
                created.len(),
                1,
                "child must create exactly one fallback directory"
            );
            reported.push(created.pop().unwrap());
        }
        assert_ne!(reported[0], reported[1]);
        for dir in &reported {
            assert!(dir.starts_with(&parent));
            assert_eq!(fs::read_dir(dir).unwrap().count(), 0);
        }
        for dir in reported {
            fs::remove_dir_all(dir).unwrap();
        }
        fs::remove_dir_all(&parent).unwrap();
    }

    #[test]
    fn atomic_write_with_removes_staging_file_on_writer_panic() {
        let dir = env::temp_dir().join(format!(
            "vsdb-atomic-write-panic-{}",
            rand::random::<u128>()
        ));
        fs::create_dir_all(&dir).unwrap();
        let target = dir.join("target");
        fs::write(&target, b"old").unwrap();

        let result = catch_unwind(AssertUnwindSafe(|| {
            atomic_write_file_with(&target, |file| {
                file.write_all(b"partial")?;
                panic!("injected streaming-writer panic");
            })
        }));
        assert!(result.is_err());
        assert_eq!(fs::read(&target).unwrap(), b"old");
        let entries: Vec<_> = fs::read_dir(&dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(entries.len(), 1, "staging file leaked: {entries:?}");
        assert_eq!(entries[0], "target");
        fs::remove_dir_all(&dir).unwrap();
    }
}

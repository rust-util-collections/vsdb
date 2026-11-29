#![cfg(target_os = "linux")]

use std::{
    env, fs,
    path::{Path, PathBuf},
    process::Command,
    thread,
};
use vsdb_core::{
    DEFAULT_NS_ID, InstanceId, MapxRaw, Namespace, NamespaceOpts, VsdbError,
    VsdbOptions, vsdb_configure,
};

const EIO: i32 = 5;

fn engine_init_directory_sync_retries(root: &Path) {
    let sentinel = root.join("__SYSTEM__/__initializing__");
    let mmdb = root.join("mmdb");
    let arm = root.join("arm");
    fs::write(&arm, b"1").unwrap();
    for _ in 0..2 {
        assert!(
            matches!(Namespace::open(DEFAULT_NS_ID), Err(VsdbError::Io(e)) if e.raw_os_error() == Some(EIO))
        );
        assert!(sentinel.exists());
        assert!(!mmdb.exists());
    }
    fs::remove_file(arm).unwrap();
    Namespace::open(DEFAULT_NS_ID).unwrap();
    assert!(!sentinel.exists());
    assert!(mmdb.is_dir());
}

fn engine_ready_directory_sync_retries(root: &Path) {
    let sentinel = root.join("__SYSTEM__/__initializing__");
    let ready = root.join("__SYSTEM__/.shards_ready");
    let arm = root.join("arm");
    fs::write(&arm, b"1").unwrap();
    for _ in 0..2 {
        assert!(
            matches!(Namespace::open(DEFAULT_NS_ID), Err(VsdbError::Io(e)) if e.raw_os_error() == Some(EIO))
        );
        assert_eq!(fs::read(&ready).unwrap(), b"18");
        assert!(sentinel.exists());
    }
    fs::remove_file(arm).unwrap();
    Namespace::open(DEFAULT_NS_ID).unwrap();
    assert!(!sentinel.exists());
}

fn registry_directory_sync_retries(root: &Path) {
    let explicit = root.parent().unwrap().join("explicit_ns");
    fs::create_dir_all(&explicit).unwrap();
    let arm = root.join("arm");
    fs::write(&arm, b"1").unwrap();

    // Once the explicit engine finishes `.shards_ready`, the trigger activates
    // and both the Established commit and rollback save fail on directory fsync.
    // While the registry directory remains unsynced, the explicit root MUST stay
    // intact so a power loss cannot strand a recovered registry entry.
    assert!(matches!(
        Namespace::create_with(NamespaceOpts {
            path: Some(explicit.clone()),
            shards: 1,
            mem_budget_mb: Some(16),
        }),
        Err(VsdbError::Io(e)) if e.raw_os_error() == Some(EIO)
    ));
    assert!(explicit.join("__SYSTEM__/.shards_ready").exists());
    // Subsequent registry loads must still enforce the pending directory fence.
    assert!(
        matches!(Namespace::list(), Err(VsdbError::Io(e)) if e.raw_os_error() == Some(EIO))
    );
    fs::remove_file(&arm).unwrap();
    assert!(Namespace::list().unwrap().is_empty());
    let created = Namespace::create_with(NamespaceOpts {
        path: Some(explicit),
        shards: 1,
        mem_budget_mb: Some(16),
    })
    .unwrap();
    created.close().unwrap();
}

fn registry_pending_directory_sync_retries(root: &Path) {
    let arm = root.join("arm");
    fs::write(&arm, b"1").unwrap();
    assert!(
        matches!(Namespace::create(), Err(VsdbError::Io(e)) if e.raw_os_error() == Some(EIO))
    );
    assert!(
        matches!(Namespace::list(), Err(VsdbError::Io(e)) if e.raw_os_error() == Some(EIO))
    );
    fs::remove_file(&arm).unwrap();
    assert!(
        Namespace::list().unwrap().is_empty(),
        "failed Pending registry sync must not strand a phantom namespace"
    );
    let ns = Namespace::create().unwrap();
    let id = ns.id();
    ns.close().unwrap();
    Namespace::destroy(id).unwrap();
}

fn destroy_directory_sync(root: &Path, missing: bool) {
    let ns = Namespace::create().unwrap();
    let id = ns.id();
    let path = ns.path().to_path_buf();
    ns.close().unwrap();
    if missing {
        fs::remove_dir_all(&path).unwrap();
    }
    let arm = root.join("arm");
    fs::write(&arm, b"1").unwrap();
    assert!(matches!(
        Namespace::destroy(id),
        Err(VsdbError::Io(e)) if e.raw_os_error() == Some(EIO)
    ));
    fs::remove_file(&arm).unwrap();
    if missing {
        Namespace::destroy(id).expect("retry the absence fence before unregistering");
    }
    assert!(!Namespace::list().unwrap().iter().any(|ns| ns.id == id));
}

fn failed_root_cleanup_retries(root: &Path) {
    let explicit = root.parent().unwrap().join("cleanup_ns");
    fs::create_dir(&explicit).unwrap();
    let opts = NamespaceOpts {
        path: Some(explicit.clone()),
        shards: 1,
        mem_budget_mb: Some(16),
    };
    let pending = root.join("__SYSTEM__/__pending_create__");
    let marker = explicit.join("__SYSTEM__/__initializing__");
    let arm = root.join("arm");
    fs::write(&arm, b"1").unwrap();
    for _ in 0..2 {
        assert!(
            matches!(Namespace::create_with(opts.clone()), Err(VsdbError::Io(e)) if e.raw_os_error() == Some(EIO))
        );
        assert!(Namespace::list().unwrap().is_empty());
        assert!(marker.is_file());
        assert_ne!(fs::read(&pending).unwrap(), b"VSNPCR01\x00");
    }
    fs::remove_file(arm).unwrap();
    let ns = Namespace::create_with(opts).unwrap();
    assert_eq!(ns.path(), explicit);
    assert_eq!(fs::read(pending).unwrap(), b"VSNPCR01\x00");
    ns.close().unwrap();
}

fn prefix_directory_sync_retries(root: &Path) {
    let mut map = MapxRaw::new();
    let path = root.join("__SYSTEM__/__prefix_ceiling__");
    let ceiling = || u64::from_le_bytes(fs::read(&path).unwrap().try_into().unwrap());
    let arm = root.join("arm");
    let start = ceiling();
    fs::write(&arm, b"1").unwrap();
    let fails = |r: vsdb_core::Result<InstanceId>| {
        assert!(matches!(r, Err(VsdbError::Io(e)) if e.raw_os_error() == Some(EIO)));
    };
    let mut callbacks = 0usize;
    assert!(matches!(
        map.update(b"k", |_| callbacks += 1),
        Err(VsdbError::Io(e)) if e.raw_os_error() == Some(EIO)
    ));
    assert_eq!(callbacks, 0);
    let visible = ceiling();
    assert!(visible > start);
    fails(map.try_instance_id());
    assert_eq!(ceiling(), visible);
    fs::remove_file(&arm).unwrap();
    assert_eq!(map.update(b"k", |_| callbacks += 1).unwrap(), None);
    assert_eq!(callbacks, 0);
    assert_eq!(map.try_instance_id().unwrap().map_id, start);

    // Each new thread must claim a window. The first failed refill leaves
    // the renamed ceiling visible. Neither attempt may publish that window.
    fs::write(&arm, b"1").unwrap();
    let refill = || {
        thread::spawn(|| MapxRaw::new().try_instance_id())
            .join()
            .unwrap()
    };
    fails(refill());
    assert!(ceiling() > visible);
    fails(refill());
    fs::remove_file(arm).unwrap();
    assert_eq!(refill().unwrap().map_id, visible);
}

fn marker_directory_sync_retries(root: &Path) {
    let ns = Namespace::create().unwrap();
    let id = ns.id();
    let marker = ns.system_dir().join("format_version");
    ns.close().unwrap();
    fs::remove_file(&marker).unwrap();
    let arm = root.join("arm");
    fs::write(&arm, b"1").unwrap();
    for _ in 0..2 {
        assert!(
            matches!(Namespace::open(id), Err(VsdbError::Io(e)) if e.raw_os_error() == Some(EIO))
        );
        assert_eq!(fs::read(&marker).unwrap(), b"18");
    }
    fs::remove_file(arm).unwrap();
    Namespace::open(id).unwrap();
}

/// Exercise the real parent-directory fsync, rather than a simulated crash.
/// An EIO there must prevent success, including when retrying an existing
/// directory created by the failed attempt.
#[test]
fn directory_sync_failure_prevents_metadata_publication() {
    const CHILD_ROOT: &str = "VSDB_DIRECTORY_SYNC_CHILD";
    if let Some(root) = env::var_os(CHILD_ROOT) {
        let root = PathBuf::from(root);
        vsdb_configure(VsdbOptions::new(&root)).unwrap();
        match env::var("VSDB_DIRECTORY_SYNC_CASE").unwrap().as_str() {
            "prefix" => return prefix_directory_sync_retries(&root),
            "marker" => return marker_directory_sync_retries(&root),
            "engine_init" => return engine_init_directory_sync_retries(&root),
            "engine_ready" => return engine_ready_directory_sync_retries(&root),
            "registry" => return registry_directory_sync_retries(&root),
            "registry_pending" => return registry_pending_directory_sync_retries(&root),
            "cleanup" => return failed_root_cleanup_retries(&root),
            "destroy" | "destroy_held" => return destroy_directory_sync(&root, false),
            "destroy_missing" => return destroy_directory_sync(&root, true),
            "symlink_ancestor" => return,
            "metadata" => {}
            case => panic!("unknown directory sync case: {case}"),
        }
        let mut map = MapxRaw::new();
        map.insert(b"key", b"value");
        let id = map.instance_id();
        let path = map.namespace().meta_path(id.map_id);
        let arm = root.join("arm");
        fs::write(&arm, b"1").unwrap();
        assert!(
            map.save_meta().is_err(),
            "parent directory sync was skipped"
        );
        assert!(
            !path.exists(),
            "metadata published before its directory link"
        );
        // The directory now exists, but the failed parent fsync must still
        // be retried before a later call may publish metadata.
        assert!(
            map.save_meta().is_err(),
            "retry skipped directory synchronization"
        );
        fs::remove_file(arm).unwrap();
        assert_eq!(map.save_meta().unwrap(), id);
        assert_eq!(
            MapxRaw::from_meta(id).unwrap().get(b"key"),
            Some(b"value".to_vec())
        );
        return;
    }

    let root =
        env::temp_dir().join(format!("vsdb_directory_sync_{}", rand::random::<u128>()));
    fs::create_dir_all(&root).unwrap();
    let source = root.join("gate.c");
    let shim = root.join("gate.so");
    fs::write(
        &source,
        r#"
#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
int fsync(int fd) {
    int (*real_fsync)(int) = dlsym(RTLD_NEXT, "fsync");
    const char *target = getenv("VSDB_DIRECTORY_SYNC_TARGET");
    const char *arm = getenv("VSDB_DIRECTORY_SYNC_ARM");
    const char *trigger = getenv("VSDB_DIRECTORY_SYNC_TRIGGER");
    static int latched = 0;
    if (trigger && access(trigger, F_OK) == 0) {
        latched = 1;
    }
    if (target && arm && access(arm, F_OK) == 0 && (!trigger || latched)) {
        char link[64], path[4096];
        snprintf(link, sizeof(link), "/proc/self/fd/%d", fd);
        ssize_t len = readlink(link, path, sizeof(path) - 1);
        if (len >= 0) {
            path[len] = 0;
            if (strcmp(path, target) == 0) { errno = EIO; return -1; }
        }
    }
    return real_fsync(fd);
}
"#,
    )
    .unwrap();
    let compiled = Command::new("cc")
        .args(["-shared", "-fPIC"])
        .arg(&source)
        .arg("-o")
        .arg(&shim)
        .arg("-ldl")
        .output()
        .unwrap();
    assert!(
        compiled.status.success(),
        "failed to build fsync interposer: {}",
        String::from_utf8_lossy(&compiled.stderr),
    );
    for case in [
        "metadata",
        "prefix",
        "marker",
        "engine_init",
        "engine_ready",
        "registry",
        "registry_pending",
        "cleanup",
        "destroy",
        "destroy_missing",
        "destroy_held",
    ] {
        let data = root.join(case);
        let target = if case == "marker" {
            data.join("__NAMESPACES__/0000000000000001/__SYSTEM__")
        } else if case == "cleanup" {
            root.join("cleanup_ns/__SYSTEM__")
        } else if case == "destroy_held" {
            data.join("__NAMESPACES__/0000000000000001")
        } else if matches!(case, "destroy" | "destroy_missing") {
            data.join("__NAMESPACES__")
        } else {
            data.join("__SYSTEM__")
        };
        let mut cmd = Command::new(env::current_exe().unwrap());
        cmd.args([
            "--exact",
            "directory_sync_failure_prevents_metadata_publication",
            "--nocapture",
        ])
        .env(CHILD_ROOT, &data)
        .env("LD_PRELOAD", &shim)
        .env("VSDB_DIRECTORY_SYNC_TARGET", target)
        .env("VSDB_DIRECTORY_SYNC_ARM", data.join("arm"))
        .env("VSDB_DIRECTORY_SYNC_CASE", case);
        if case == "engine_init" {
            cmd.env(
                "VSDB_DIRECTORY_SYNC_TRIGGER",
                data.join("__SYSTEM__/__initializing__"),
            );
        } else if case == "engine_ready" {
            cmd.env(
                "VSDB_DIRECTORY_SYNC_TRIGGER",
                data.join("mmdb/__SYSTEM__/engine_header"),
            );
        } else if case == "registry" {
            cmd.env(
                "VSDB_DIRECTORY_SYNC_TRIGGER",
                root.join("explicit_ns/__SYSTEM__/.shards_ready"),
            );
        } else if case == "cleanup" {
            cmd.env(
                "VSDB_DIRECTORY_SYNC_TRIGGER",
                root.join("cleanup_ns/__SYSTEM__/__initializing__"),
            );
        }
        let output = cmd.output().unwrap();
        assert!(output.status.success(), "{case} failed: {output:?}");
    }

    // Verify that `create_dir_all_durable` follows symlinks before checking
    // `st_dev`: when `container_link` on another filesystem points to
    // `real_container` and `real_container/db_sub` already exists,
    // `vsdb_configure(&container_link.join("db_sub"))` must still fsync
    // `real_container`.
    {
        use std::os::unix::{fs::MetadataExt, fs::symlink};

        let real_container = fs::canonicalize(&root).unwrap().join("symlink_real");
        fs::create_dir_all(real_container.join("db_sub")).unwrap();
        let real_dev = fs::metadata(&real_container).unwrap().dev();

        let alt_bases = [
            PathBuf::from("/dev/shm"),
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../target"),
        ];
        let alt_parent = alt_bases
            .into_iter()
            .find(|p| {
                fs::metadata(p)
                    .map(|m| m.is_dir() && m.dev() != real_dev)
                    .unwrap_or(false)
            })
            .expect("expected an alternate mount with distinct st_dev");
        let link_holder =
            alt_parent.join(format!("vsdb_symlink_sync_{}", rand::random::<u128>()));
        fs::create_dir_all(&link_holder).unwrap();
        let container_link = link_holder.join("container_link");
        symlink(&real_container, &container_link).unwrap();
        assert_ne!(
            fs::symlink_metadata(&container_link).unwrap().dev(),
            real_dev,
            "symlink must reside on a different st_dev than real_container"
        );
        let db_root = container_link.join("db_sub");

        let arm = real_container.join("arm");
        fs::write(&arm, b"1").unwrap();
        let failing = Command::new(env::current_exe().unwrap())
            .args([
                "--exact",
                "directory_sync_failure_prevents_metadata_publication",
                "--nocapture",
            ])
            .env(CHILD_ROOT, &db_root)
            .env("LD_PRELOAD", &shim)
            .env("VSDB_DIRECTORY_SYNC_TARGET", &real_container)
            .env("VSDB_DIRECTORY_SYNC_ARM", &arm)
            .env("VSDB_DIRECTORY_SYNC_CASE", "symlink_ancestor")
            .output()
            .unwrap();
        assert!(
            !failing.status.success(),
            "expected vsdb_configure(&db_root) to fail when fsync(real_container) returns EIO"
        );

        fs::remove_file(&arm).unwrap();
        let ok = Command::new(env::current_exe().unwrap())
            .args([
                "--exact",
                "directory_sync_failure_prevents_metadata_publication",
                "--nocapture",
            ])
            .env(CHILD_ROOT, &db_root)
            .env("LD_PRELOAD", &shim)
            .env("VSDB_DIRECTORY_SYNC_TARGET", &real_container)
            .env("VSDB_DIRECTORY_SYNC_ARM", &arm)
            .env("VSDB_DIRECTORY_SYNC_CASE", "symlink_ancestor")
            .output()
            .unwrap();
        assert!(ok.status.success(), "symlink_ancestor retry failed: {ok:?}");
        fs::remove_dir_all(&link_holder).unwrap();
    }

    fs::remove_dir_all(root).unwrap();
}

//! Historical dynamic memory-budget detection for benchmarks.
//!
//! The library defaults the engine to a fixed 2 GiB budget. Benchmarks keep
//! the historical sizing — the host's available memory min-folded with a
//! ¾-derated cgroup limit — by computing it at startup and passing it through
//! `VsdbOptions::with_mem_budget_mb`, keeping runs comparable with releases
//! that auto-sized from the host. An explicit `VSDB_MEM_BUDGET_MB` wins.

use std::env;
#[cfg(target_os = "linux")]
use std::{fs, path::Path};

const G: usize = 1024 * 1024 * 1024;
const MIB: usize = 1024 * 1024;

/// The legacy dynamic budget in MB, or `None` when the operator already
/// set `VSDB_MEM_BUDGET_MB` (which the engine then reads itself).
pub fn budget_mb() -> Option<usize> {
    if env::var_os("VSDB_MEM_BUDGET_MB").is_some() {
        return None;
    }
    Some(select_budget_mb(
        host_avail_bytes(),
        cgroup_mem_limit_bytes(),
    ))
}

fn select_budget_mb(host: usize, cgroup: Option<usize>) -> usize {
    // A detected cgroup limit contributes `limit * 3/4` to a min-fold
    // with the host reading (memory.high is a throttle line, not a
    // quota; memory.max is the OOM-kill line itself).
    let budget = match cgroup
        .map(|limit| limit / 4 * 3)
        .filter(|&derated| derated < host)
    {
        Some(derated) => derated,
        None => host,
    };
    (budget / MIB).max(1)
}

#[cfg(target_os = "linux")]
fn parse_meminfo_avail_bytes(meminfo: &str) -> Option<usize> {
    meminfo
        .lines()
        .find(|l| l.contains("MemAvailable"))
        .and_then(|l| {
            l.replace(|ch: char| !ch.is_numeric(), "")
                .parse::<usize>()
                .ok()
        })
        .map(|kib| kib * 1024)
}

/// Available physical memory (platform-specific), in bytes.
fn host_avail_bytes() -> usize {
    #[cfg(target_os = "linux")]
    {
        fs::read_to_string("/proc/meminfo")
            .ok()
            .as_deref()
            .and_then(parse_meminfo_avail_bytes)
            .unwrap_or(G)
    }
    #[cfg(any(target_os = "freebsd", target_os = "macos"))]
    {
        // FreeBSD: hw.physmem, macOS: hw.memsize (both return bytes)
        let key = if cfg!(target_os = "freebsd") {
            "hw.physmem"
        } else {
            "hw.memsize"
        };
        std::process::Command::new("sysctl")
            .arg("-n")
            .arg(key)
            .output()
            .ok()
            .and_then(|o| String::from_utf8(o.stdout).ok())
            .and_then(|s| s.trim().parse::<usize>().ok())
            .unwrap_or(G)
    }
    #[cfg(not(any(target_os = "linux", target_os = "freebsd", target_os = "macos")))]
    {
        G
    }
}

#[cfg(target_os = "linux")]
fn parse_cgroup_limit(s: &str) -> Option<usize> {
    let t = s.trim();
    if t.is_empty() || t == "max" {
        return None;
    }
    // v1 reports "no limit" as a platform-dependent huge number
    // (PAGE_COUNTER_MAX); treat anything >= 2^60 as unlimited,
    // and a literal `0` as undetectable rather than as a limit.
    t.parse::<usize>()
        .ok()
        .filter(|&v| v > 0 && v < (1usize << 60))
}

#[cfg(target_os = "linux")]
fn cgroup_limit_from_proc(cg: &str, v2_mount: &Path, v1_mount: &Path) -> Option<usize> {
    let mut tightest: Option<usize> = None;
    let mut consider = |v: usize| {
        tightest = Some(tightest.map_or(v, |t| t.min(v)));
    };

    for line in cg.lines() {
        let mut parts = line.splitn(3, ':');
        let (Some(_), Some(controllers), Some(path)) =
            (parts.next(), parts.next(), parts.next())
        else {
            continue;
        };
        let (mount, files): (&Path, &[&str]) = if controllers.is_empty() {
            // v2 unified hierarchy: memory.max is the hard (OOM) line;
            // memory.high is the throttle line -- respect the tighter.
            (v2_mount, &["memory.max", "memory.high"])
        } else if controllers.split(',').any(|c| c == "memory") {
            (v1_mount, &["memory.limit_in_bytes"])
        } else {
            continue;
        };

        // Walk this cgroup and every ancestor up to the mount root.
        let mut rel = path.trim_start_matches('/');
        loop {
            let dir = if rel.is_empty() {
                mount.to_path_buf()
            } else {
                mount.join(rel)
            };
            for f in files {
                if let Some(v) = fs::read_to_string(dir.join(f))
                    .ok()
                    .as_deref()
                    .and_then(parse_cgroup_limit)
                {
                    consider(v);
                }
            }
            match rel.rfind('/') {
                Some(i) => rel = &rel[..i],
                None if !rel.is_empty() => rel = "",
                None => break,
            }
        }
    }
    tightest
}

/// The memory ceiling imposed on THIS process by its cgroup, if any:
/// the tightest limit found walking from this process's cgroup up to
/// the root (limits are hierarchical), or `None` when
/// unlimited/undetectable (non-Linux, no cgroup, or all-`max` paths).
#[cfg(target_os = "linux")]
fn cgroup_mem_limit_bytes() -> Option<usize> {
    let cg = fs::read_to_string("/proc/self/cgroup").ok()?;
    cgroup_limit_from_proc(
        &cg,
        Path::new("/sys/fs/cgroup"),
        Path::new("/sys/fs/cgroup/memory"),
    )
}

#[cfg(not(target_os = "linux"))]
fn cgroup_mem_limit_bytes() -> Option<usize> {
    None
}

#[cfg(test)]
mod tests {
    #[test]
    fn budget_math_derates_cgroup_and_clamps_to_one_mib() {
        use super::{G, MIB, select_budget_mb};

        assert_eq!(select_budget_mb(8 * G, None), 8192);
        // 4 GiB cgroup -> 3 GiB derated < 8 GiB host -> 3072 MiB.
        assert_eq!(select_budget_mb(8 * G, Some(4 * G)), 3072);
        // 16 GiB cgroup -> 12 GiB derated >= 8 GiB host -> host wins.
        assert_eq!(select_budget_mb(8 * G, Some(16 * G)), 8192);
        // Sub-MiB readings still produce a non-zero 1 MiB floor and truncate fractions.
        assert_eq!(select_budget_mb(512 * 1024, None), 1);
        assert_eq!(select_budget_mb(10 * MIB + 900 * 1024, None), 10);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn meminfo_and_cgroup_parsers_preserve_sentinels_and_hierarchy() {
        use super::{
            G, cgroup_limit_from_proc, parse_cgroup_limit, parse_meminfo_avail_bytes,
        };
        use std::{env, fs};
        let sample = "MemTotal:       16384000 kB\nMemAvailable:    2097152 kB\n";
        assert_eq!(parse_meminfo_avail_bytes(sample), Some(2 * G));
        assert_eq!(parse_meminfo_avail_bytes("MemTotal: 100 kB\n"), None);

        assert_eq!(parse_cgroup_limit("max\n"), None);
        assert_eq!(parse_cgroup_limit(""), None);
        assert_eq!(parse_cgroup_limit("0"), None);
        assert_eq!(parse_cgroup_limit(&(1usize << 60).to_string()), None);
        assert_eq!(
            parse_cgroup_limit(&((1usize << 60) - 1).to_string()),
            Some((1usize << 60) - 1)
        );

        let root = env::temp_dir()
            .join(format!("vsdb_cgroup_budget_{}", rand::random::<u128>()));
        let v2 = root.join("v2");
        let v1 = root.join("v1");
        fs::create_dir_all(v2.join("slice/leaf")).unwrap();
        fs::create_dir_all(v1.join("legacy")).unwrap();
        fs::write(v2.join("slice/memory.high"), (6 * G).to_string()).unwrap();
        fs::write(v2.join("slice/leaf/memory.max"), "max\n").unwrap();
        fs::write(v1.join("legacy/memory.limit_in_bytes"), (4 * G).to_string()).unwrap();

        let proc_cg = "0::/slice/leaf\n5:cpu,memory:/legacy\n";
        assert_eq!(cgroup_limit_from_proc(proc_cg, &v2, &v1), Some(4 * G));
        assert_eq!(
            cgroup_limit_from_proc("0::/slice/leaf\n", &v2, &v1),
            Some(6 * G)
        );
        fs::remove_dir_all(root).unwrap();
    }
}

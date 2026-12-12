#[path = "../../tools/dev/scratch.rs"]
mod scratch;

use criterion::{Criterion, criterion_group};
use std::{
    hint::black_box,
    sync::atomic::{AtomicUsize, Ordering},
    time::{Duration, Instant},
};
use vsdb::versioned::map::VerMap;

const READ_ENTRIES: u64 = 5_000;
const REMOVE_BATCH_SIZE: u64 = 1_024;

// =====================================================================
// Single-branch CRUD
// =====================================================================

fn single_branch_crud(c: &mut Criterion) {
    let mut group = c.benchmark_group("vsdb::versioned / single_branch");
    group
        .measurement_time(Duration::from_secs(3))
        .sample_size(10);
    let counter = AtomicUsize::new(0);
    let mut m: VerMap<u64, Vec<u8>> = VerMap::new();
    let main = m.main_branch();

    group.bench_function("insert", |b| {
        b.iter(|| {
            let n = counter.fetch_add(1, Ordering::SeqCst) as u64;
            m.insert(main, &n, &vec![0u8; 128]).unwrap();
        })
    });

    // Read fixtures are fixed even when Criterion skips the insert benchmark.
    let mut read_map: VerMap<u64, Vec<u8>> = VerMap::new();
    let read_main = read_map.main_branch();
    for n in 0..READ_ENTRIES {
        read_map.insert(read_main, &n, &vec![0u8; 128]).unwrap();
    }
    read_map.commit(read_main).unwrap();

    group.bench_function("get (hit)", |b| {
        let mut i = 0u64;
        b.iter(|| {
            i = (i + 1) % READ_ENTRIES;
            black_box(read_map.get(read_main, &i).unwrap());
        })
    });

    let read_snap = read_map.snapshot(read_main).unwrap();
    group.bench_function("snapshot_get (hit)", |b| {
        let mut i = 0u64;
        b.iter(|| {
            i = (i + 1) % READ_ENTRIES;
            black_box(read_snap.get(&i));
        })
    });

    group.bench_function("get (miss)", |b| {
        let mut i = 0u64;
        b.iter(|| {
            i = (i + 1) % READ_ENTRIES;
            black_box(read_map.get(read_main, &(READ_ENTRIES + i)).unwrap());
        })
    });

    group.bench_function("contains_key", |b| {
        let mut i = 0u64;
        b.iter(|| {
            i = (i + 1) % READ_ENTRIES;
            black_box(read_map.contains_key(read_main, &i).unwrap());
        })
    });

    group.bench_function("remove", |b| {
        let mut remove_map: VerMap<u64, Vec<u8>> = VerMap::new();
        let remove_main = remove_map.main_branch();
        for n in 0..REMOVE_BATCH_SIZE {
            remove_map.insert(remove_main, &n, &vec![0u8; 128]).unwrap();
        }
        remove_map.commit(remove_main).unwrap();
        b.iter_custom(|iters| {
            let mut elapsed = Duration::ZERO;
            let mut remaining = iters;
            while remaining > 0 {
                let count = remaining.min(REMOVE_BATCH_SIZE);
                // Restore the same committed fixture outside timing instead
                // of retaining another history snapshot for every batch.
                remove_map.discard(remove_main).unwrap();
                let start = Instant::now();
                for n in 0..count {
                    remove_map.remove(remove_main, black_box(&n)).unwrap();
                }
                elapsed += start.elapsed();
                remaining -= count;
            }
            elapsed
        })
    });

    group.finish();
}

// =====================================================================
// Commit / Rollback
// =====================================================================

fn commit_rollback(c: &mut Criterion) {
    let mut group = c.benchmark_group("vsdb::versioned / commit_rollback");
    group
        .measurement_time(Duration::from_secs(3))
        .sample_size(10);
    let mut m: VerMap<u64, Vec<u8>> = VerMap::new();
    let main = m.main_branch();
    let counter = AtomicUsize::new(0);

    group.bench_function("insert + commit (1 key)", |b| {
        b.iter(|| {
            let n = counter.fetch_add(1, Ordering::SeqCst) as u64;
            m.insert(main, &n, &vec![0u8; 64]).unwrap();
            m.commit(main).unwrap();
        })
    });

    group.bench_function("insert 10 + commit", |b| {
        b.iter(|| {
            for _ in 0..10 {
                let n = counter.fetch_add(1, Ordering::SeqCst) as u64;
                m.insert(main, &n, &vec![0u8; 64]).unwrap();
            }
            m.commit(main).unwrap();
        })
    });

    group.bench_function("rollback_to (1000 keys)", |b| {
        b.iter(|| {
            // Insert 1000 keys across 10 commits, then rollback to the first.
            let mut rm: VerMap<u64, Vec<u8>> = VerMap::new();
            let br = rm.main_branch();
            for c_idx in 0..10u64 {
                for j in 0..100u64 {
                    rm.insert(br, &(c_idx * 100 + j), &vec![0u8; 64]).unwrap();
                }
                rm.commit(br).unwrap();
            }
            let target = rm.commit(br).unwrap(); // empty commit as anchor
            for j in 0..100u64 {
                rm.insert(br, &(10_000 + j), &vec![0u8; 64]).unwrap();
            }
            rm.commit(br).unwrap();
            rm.rollback_to(br, target).unwrap();
        })
    });

    group.bench_function("discard", |b| {
        b.iter(|| {
            let mut dm: VerMap<u64, Vec<u8>> = VerMap::new();
            let br = dm.main_branch();
            for j in 0..1000u64 {
                dm.insert(br, &j, &vec![0u8; 64]).unwrap();
            }
            dm.discard(br).unwrap();
        })
    });

    group.finish();
}

// =====================================================================
// Branching
// =====================================================================

fn branching(c: &mut Criterion) {
    let mut group = c.benchmark_group("vsdb::versioned / branching");
    group
        .measurement_time(Duration::from_secs(3))
        .sample_size(10);
    let mut m: VerMap<u64, Vec<u8>> = VerMap::new();
    let main = m.main_branch();

    // Pre-populate with 1000 keys on main.
    for i in 0..1000u64 {
        m.insert(main, &i, &vec![0u8; 64]).unwrap();
    }
    m.commit(main).unwrap();

    let branch_counter = AtomicUsize::new(0);

    group.bench_function("create_branch (from 1k keys)", |b| {
        b.iter(|| {
            let n = branch_counter.fetch_add(1, Ordering::SeqCst);
            m.create_branch(&format!("b{n}"), main).unwrap();
        })
    });

    // Create a branch, insert on it, commit, then merge.
    group.bench_function("branch + insert 10 + commit + merge", |b| {
        b.iter(|| {
            let n = branch_counter.fetch_add(1, Ordering::SeqCst);
            let br = m.create_branch(&format!("m{n}"), main).unwrap();
            for j in 0..10u64 {
                let key = 100_000 + (n as u64) * 10 + j;
                m.insert(br, &key, &vec![0u8; 64]).unwrap();
            }
            m.commit(br).unwrap();
            m.merge(br, main).unwrap();
            m.delete_branch(br).unwrap();
        })
    });

    group.finish();
}

// =====================================================================
// Iteration & Range
// =====================================================================

fn iteration(c: &mut Criterion) {
    let mut group = c.benchmark_group("vsdb::versioned / iteration");
    group
        .measurement_time(Duration::from_secs(3))
        .sample_size(10);
    let mut m: VerMap<u64, Vec<u8>> = VerMap::new();
    let main = m.main_branch();

    // Populate 5000 keys.
    for i in 0..5000u64 {
        m.insert(main, &i, &vec![0u8; 64]).unwrap();
    }
    m.commit(main).unwrap();

    group.bench_function("iter full (5k keys)", |b| {
        b.iter(|| {
            let count = m.iter(main).unwrap().count();
            assert_eq!(count, 5000);
        })
    });

    group.bench_function("range [1000, 2000) (1k keys)", |b| {
        b.iter(|| {
            let count = m.range(main, 1000..2000).unwrap().count();
            assert_eq!(count, 1000);
        })
    });

    group.bench_function("range [0, 100) (100 keys)", |b| {
        b.iter(|| {
            let count = m.range(main, 0..100).unwrap().count();
            assert_eq!(count, 100);
        })
    });

    group.finish();
}

// =====================================================================
// Historical reads
// =====================================================================

fn historical(c: &mut Criterion) {
    let mut group = c.benchmark_group("vsdb::versioned / historical");
    group
        .measurement_time(Duration::from_secs(3))
        .sample_size(10);
    let mut m: VerMap<u64, Vec<u8>> = VerMap::new();
    let main = m.main_branch();

    // Create 20 commits, each adding 50 keys.
    let mut commits = Vec::new();
    for c_idx in 0..20u64 {
        for j in 0..50u64 {
            let key = c_idx * 50 + j;
            m.insert(main, &key, &vec![0u8; 64]).unwrap();
        }
        commits.push(m.commit(main).unwrap());
    }

    group.bench_function("get_at_commit", |b| {
        let mut i = 0usize;
        b.iter(|| {
            let c_idx = i % commits.len();
            let key = (c_idx as u64) * 50; // first key of that commit
            m.at(commits[c_idx]).unwrap().get(&key);
            i += 1;
        })
    });

    group.bench_function("iter_at_commit (oldest, 50 keys)", |b| {
        b.iter(|| {
            let count = m.at(commits[0]).unwrap().iter().count();
            assert_eq!(count, 50);
        })
    });

    group.bench_function("iter_at_commit (latest, 1000 keys)", |b| {
        b.iter(|| {
            let count = m.at(*commits.last().unwrap()).unwrap().iter().count();
            assert_eq!(count, 1000);
        })
    });

    group.finish();
}

// =====================================================================
// Three-way merge
// =====================================================================

fn merge_bench(c: &mut Criterion) {
    let mut group = c.benchmark_group("vsdb::versioned / merge");
    group
        .measurement_time(Duration::from_secs(5))
        .sample_size(10);
    let mut m: VerMap<u64, Vec<u8>> = VerMap::new();
    let main = m.main_branch();

    // Common ancestor: 1000 keys.
    for i in 0..1000u64 {
        m.insert(main, &i, &vec![0u8; 64]).unwrap();
    }
    m.commit(main).unwrap();

    let branch_counter = AtomicUsize::new(0);

    group.bench_function("merge (100 changed in each side)", |b| {
        b.iter(|| {
            let n = branch_counter.fetch_add(1, Ordering::SeqCst) as u64;
            let br = m.create_branch(&format!("mg{n}"), main).unwrap();
            // Alternate values so every sample changes both sides from
            // their common ancestor, including after the previous merge.
            let source_value = 1 + (n % 2) as u8;
            let target_value = 3 + (n % 2) as u8;

            // Feature changes keys 0..100.
            for i in 0..100u64 {
                m.insert(br, &i, &vec![source_value; 64]).unwrap();
            }
            m.commit(br).unwrap();

            // Main changes keys 100..200.
            for i in 100..200u64 {
                m.insert(main, &i, &vec![target_value; 64]).unwrap();
            }
            m.commit(main).unwrap();

            m.merge(br, main).unwrap();
            m.delete_branch(br).unwrap();
        })
    });

    group.finish();
}

// =====================================================================
// GC
// =====================================================================

fn gc_bench(c: &mut Criterion) {
    let mut group = c.benchmark_group("vsdb::versioned / gc");
    group
        .measurement_time(Duration::from_secs(5))
        .sample_size(10);
    let mut m: VerMap<u64, Vec<u8>> = VerMap::new();
    let main = m.main_branch();

    // Build up history: 50 commits on main, each with 20 inserts.
    for c_idx in 0..50u64 {
        for j in 0..20u64 {
            m.insert(main, &(c_idx * 20 + j), &vec![0u8; 64]).unwrap();
        }
        m.commit(main).unwrap();
    }

    // Create and delete 20 branches to leave orphan commits.
    for i in 0..20u64 {
        let br = m.create_branch(&format!("gc{i}"), main).unwrap();
        for j in 0..10u64 {
            let key = 10_000 + i * 10 + j;
            m.insert(br, &key, &vec![0u8; 64]).unwrap();
        }
        m.commit(br).unwrap();
        m.delete_branch(br).unwrap();
    }

    group.bench_function("gc (50 commits + 20 deleted branches)", |b| {
        b.iter(|| {
            m.gc().unwrap();
        })
    });

    group.finish();
}

/// Keep the same million-key tree and sixteen retained blocks throughout
/// the measurement. Rollback and fixture setup are outside the timed block.
fn retained_blocks(c: &mut Criterion) {
    fn edits(block: u64) -> impl Iterator<Item = (u64, Option<u64>)> {
        (0..1_000).map(move |j| {
            let key = ((1_000 * block + j) * 48_271) % 1_000_000;
            (key, Some(key + block))
        })
    }
    let mut fixture = None;
    let mut group = c.benchmark_group("vsdb::versioned / retained");
    group.sample_size(10);
    group.bench_function("1000-key block", |b| {
        let (map, branch, tip) = fixture.get_or_insert_with(|| {
            let mut map = VerMap::<u64, u64>::new();
            let branch = map.main_branch();
            map.bulk_load(branch, (0..1_000_000).map(|i| (i, i)))
                .unwrap();
            let mut tip = map.commit(branch).unwrap();
            for block in 1..=16 {
                map.write_batch(branch, edits(block)).unwrap();
                tip = map.commit(branch).unwrap();
            }
            (map, branch, tip)
        });
        b.iter_custom(|iters| {
            let mut total = Duration::ZERO;
            for _ in 0..iters {
                let start = Instant::now();
                map.write_batch(*branch, edits(17)).unwrap();
                black_box(map.commit(*branch).unwrap());
                total += start.elapsed();
                map.rollback_to(*branch, *tip).unwrap();
            }
            total
        });
    });
    group.finish();
}

criterion_group!(
    benches,
    single_branch_crud,
    commit_rollback,
    branching,
    iteration,
    historical,
    merge_bench,
    gc_bench,
    retained_blocks,
);

#[path = "../../tools/dev/legacy_budget.rs"]
mod legacy_budget;

// Custom main (instead of `criterion_main!`): the data dir and legacy
// dynamic budget must be configured before the first engine touch.
fn main() {
    // Isolate from $HOME/.vsdb before the first engine touch.
    let dir = scratch::database_dir();
    let mut opts = vsdb::VsdbOptions::new(&dir);
    if let Some(mb) = legacy_budget::budget_mb() {
        opts = opts.with_mem_budget_mb(mb);
    }
    vsdb::vsdb_configure(opts).unwrap();
    benches();
    Criterion::default().configure_from_args().final_summary();
}

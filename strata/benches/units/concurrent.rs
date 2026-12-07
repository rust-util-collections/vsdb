use criterion::{Criterion, criterion_group};
use std::panic::resume_unwind;
use vsdb::basic::mapx::Mapx;

mod timing;

#[inline(always)]
fn xorshift64(s: &mut u64) -> u64 {
    let mut x = *s;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    *s = x;
    x
}

/// Run one prepared set of workers through the shared timing helper and
/// return the measured interval to Criterion. A worker panic is re-raised
/// after the interval is recorded so a broken benchmark fails loudly.
fn measure(bodies: Vec<Box<dyn FnMut() + Send>>) -> std::time::Duration {
    let (run, panic) = timing::timed_workers(bodies);
    debug_assert!(run.spans.iter().all(|span| {
        run.start <= span.entry && span.entry <= span.finish && span.finish <= run.end
    }));
    if let Some(payload) = panic {
        resume_unwind(payload);
    }
    run.elapsed()
}

fn concurrent_independent_writes(c: &mut Criterion) {
    let mut group = c.benchmark_group("vsdb::concurrent / independent_writes");
    group.sample_size(10);

    // A single shared map, with per-thread disjoint keyspaces.
    // We use `shadow()` to obtain per-thread mutable handles while
    // upholding the "no concurrent writes to the same key" requirement.
    let db: Mapx<[u8; 8], Vec<u8>> = Mapx::new();

    let thread_counts = [2, 4, 8, 16];

    for &num_threads in &thread_counts {
        group.bench_function(format!("{} threads", num_threads), |b| {
            b.iter_custom(|iters| {
                // Each thread does `iters` operations. Criterion divides the
                // measured interval by iters, so the reported time is one
                // "round" of all threads doing one operation.
                let mut bodies: Vec<Box<dyn FnMut() + Send>> =
                    Vec::with_capacity(num_threads as usize);
                for tid in 0..num_threads {
                    // SAFETY: SWMR upheld — each thread writes only keys
                    // tagged with its own `tid` in the top 16 bits, so no
                    // two handles ever write the same key.
                    let mut db_shadow = unsafe { db.shadow() };
                    let value = vec![0u8; 64];
                    bodies.push(Box::new(move || {
                        // Disjoint key ranges by thread id.
                        for j in 0..iters {
                            let k = ((tid as u64) << 48) | j;
                            db_shadow.insert(&k.to_be_bytes(), &value);
                        }
                    }));
                }
                measure(bodies)
            })
        });
    }

    group.finish();
}

fn concurrent_cloned_map_writes(c: &mut Criterion) {
    let mut group = c.benchmark_group("vsdb::concurrent / cloned_map_writes");
    group.sample_size(10);

    let thread_counts = [2, 4, 8, 16];

    for &num_threads in &thread_counts {
        group.bench_function(format!("{} threads", num_threads), |b| {
            b.iter_custom(|iters| {
                // `Clone` deep-copies into a fresh prefix. This workload
                // intentionally measures concurrent writes to independent
                // maps that share only engine-level resources.
                let template: Mapx<[u8; 8], Vec<u8>> = Mapx::new();
                let mut bodies: Vec<Box<dyn FnMut() + Send>> =
                    Vec::with_capacity(num_threads as usize);
                for i in 0..num_threads {
                    let mut db = template.clone();
                    let value = vec![0u8; 64];
                    bodies.push(Box::new(move || {
                        for j in 0..iters {
                            let k = ((i as u64) << 48) | j;
                            db.insert(&k.to_be_bytes(), &value);
                        }
                    }));
                }
                measure(bodies)
            })
        });
    }

    group.finish();
}

fn concurrent_shadow_hotspot_writes(c: &mut Criterion) {
    let mut group = c.benchmark_group("vsdb::concurrent / shadow_hotspot_writes");
    group.sample_size(10);

    let thread_counts = [2, 4, 8, 16];

    for &num_threads in &thread_counts {
        group.bench_function(format!("{} threads", num_threads), |b| {
            b.iter_custom(|iters| {
                let db: Mapx<[u8; 8], Vec<u8>> = Mapx::new();
                let mut bodies: Vec<Box<dyn FnMut() + Send>> =
                    Vec::with_capacity(num_threads as usize);
                for i in 0..num_threads {
                    // SAFETY: SWMR upheld — each thread writes only keys
                    // tagged with its own `i` in the top 16 bits, so no
                    // two handles ever write the same key.
                    let mut db_shadow = unsafe { db.shadow() };
                    let value = vec![0u8; 64];
                    bodies.push(Box::new(move || {
                        for j in 0..iters {
                            let k = ((i as u64) << 48) | j;
                            db_shadow.insert(&k.to_be_bytes(), &value);
                        }
                    }));
                }
                measure(bodies)
            })
        });
    }

    group.finish();
}

fn concurrent_reads(c: &mut Criterion) {
    let mut group = c.benchmark_group("vsdb::concurrent / reads");
    group.sample_size(10);

    let mut db: Mapx<[u8; 8], Vec<u8>> = Mapx::new();
    let num_items: u64 = 100_000;

    // Build a larger steady-state dataset once (outside timing).
    let value = vec![0u8; 64];
    for i in 0..num_items {
        db.insert(&i.to_be_bytes(), &value);
    }

    let thread_counts = [2, 4, 8, 16];

    for &num_threads in &thread_counts {
        group.bench_function(format!("{} threads", num_threads), |b| {
            b.iter_custom(|iters| {
                let mut bodies: Vec<Box<dyn FnMut() + Send>> =
                    Vec::with_capacity(num_threads as usize);
                for tid in 0..num_threads {
                    // SAFETY: SWMR upheld — read-only handle; no thread
                    // writes through any handle during the benchmark.
                    let db_shadow = unsafe { db.shadow() };
                    let mut rng = 0x9E3779B97F4A7C15_u64 ^ (tid as u64);
                    bodies.push(Box::new(move || {
                        for _ in 0..iters {
                            let k = xorshift64(&mut rng) % num_items;
                            let _ = db_shadow.get(&k.to_be_bytes());
                        }
                    }));
                }
                measure(bodies)
            })
        });
    }

    group.finish();
}

fn concurrent_mixed_read_write(c: &mut Criterion) {
    let mut group = c.benchmark_group("vsdb::concurrent / mixed_read_write");
    group.sample_size(10);

    let mut db: Mapx<[u8; 8], Vec<u8>> = Mapx::new();
    let num_items: u64 = 100_000;

    let value = vec![0u8; 64];
    for i in 0..num_items {
        db.insert(&i.to_be_bytes(), &value);
    }

    let configs: &[(usize, usize)] = &[(1, 1), (2, 2), (4, 4), (8, 8)];

    for &(num_readers, num_writers) in configs {
        group.bench_function(
            format!("{} readers + {} writers", num_readers, num_writers),
            |b| {
                b.iter_custom(|iters| {
                    let mut bodies: Vec<Box<dyn FnMut() + Send>> =
                        Vec::with_capacity(num_readers + num_writers);

                    for tid in 0..num_readers {
                        // SAFETY: SWMR upheld — read-only handle; the
                        // engine provides snapshot isolation for reads
                        // running alongside the writer threads below.
                        let db_shadow = unsafe { db.shadow() };
                        let mut rng = 0xD1B54A32D192ED03_u64 ^ (tid as u64);
                        bodies.push(Box::new(move || {
                            for _ in 0..iters {
                                let k = xorshift64(&mut rng) % num_items;
                                let _ = db_shadow.get(&k.to_be_bytes());
                            }
                        }));
                    }

                    for wid in 0..num_writers {
                        // SAFETY: SWMR upheld — each writer's keys carry
                        // `wid + num_readers` (>= 1) in the top 16 bits:
                        // disjoint from every other writer and from the
                        // preloaded 0-prefixed keys the readers touch.
                        let mut db_shadow = unsafe { db.shadow() };
                        let value = vec![0u8; 64];
                        bodies.push(Box::new(move || {
                            for j in 0..iters {
                                let k = ((wid as u64 + num_readers as u64) << 48)
                                    | (j % (num_items * 4));
                                db_shadow.insert(&k.to_be_bytes(), &value);
                            }
                        }));
                    }

                    measure(bodies)
                })
            },
        );
    }

    group.finish();
}

criterion_group!(
    benches,
    concurrent_independent_writes,
    concurrent_cloned_map_writes,
    concurrent_shadow_hotspot_writes,
    concurrent_reads,
    concurrent_mixed_read_write,
);

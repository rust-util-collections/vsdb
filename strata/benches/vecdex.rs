#[path = "../tests/common/scratch.rs"]
mod scratch;

use criterion::{BenchmarkId, Criterion, criterion_group};
use rand::random;
use std::{hint::black_box, time::Duration};
use vsdb::{
    KeyEnDe,
    vecdex::{HnswConfig, VecDex, distance::L2},
};

const DIM: usize = 128;

fn random_vec() -> Vec<f32> {
    (0..DIM).map(|_| random::<f32>()).collect()
}

fn build_index(n: u64) -> VecDex<u64, L2> {
    let cfg = HnswConfig {
        dim: DIM,
        m: 16,
        m_max0: 32,
        ef_construction: 100,
        ef_search: 50,
    };
    let mut idx = VecDex::new(cfg).unwrap();
    for i in 0..n {
        idx.insert(&i, &random_vec()).unwrap();
    }
    idx
}

fn bench_insert(c: &mut Criterion) {
    let mut group = c.benchmark_group("vecdex/insert");
    group
        .measurement_time(Duration::from_secs(5))
        .sample_size(10);

    for &n in &[1_000u64, 5_000, 10_000] {
        group.bench_with_input(BenchmarkId::from_parameter(n), &n, |b, &n| {
            b.iter_with_setup(
                || {
                    let cfg = HnswConfig {
                        dim: DIM,
                        m: 16,
                        m_max0: 32,
                        ef_construction: 100,
                        ef_search: 50,
                    };
                    VecDex::<u64, L2>::new(cfg).unwrap()
                },
                |mut idx| {
                    for i in 0..n {
                        idx.insert(&i, &random_vec()).unwrap();
                    }
                    idx.clear().unwrap();
                },
            );
        });
    }

    group.finish();
}

fn bench_insert_batch(c: &mut Criterion) {
    let mut group = c.benchmark_group("vecdex/insert_batch");
    group
        .measurement_time(Duration::from_secs(5))
        .sample_size(10);

    for &n in &[1_000u64, 5_000] {
        let items: Vec<(u64, Vec<f32>)> = (0..n).map(|i| (i, random_vec())).collect();
        group.bench_with_input(BenchmarkId::from_parameter(n), &items, |b, items| {
            b.iter_with_setup(
                || {
                    let cfg = HnswConfig {
                        dim: DIM,
                        m: 16,
                        m_max0: 32,
                        ef_construction: 100,
                        ef_search: 50,
                    };
                    VecDex::<u64, L2>::new(cfg).unwrap()
                },
                |mut idx| {
                    idx.insert_batch(items).unwrap();
                    idx.clear().unwrap();
                },
            );
        });
    }

    group.finish();
}

fn bench_search(c: &mut Criterion) {
    let mut group = c.benchmark_group("vecdex/search");
    group
        .measurement_time(Duration::from_secs(5))
        .sample_size(20);

    for &n in &[1_000u64, 5_000, 10_000] {
        let idx = build_index(n);
        group.bench_with_input(BenchmarkId::new("k=10", n), &idx, |b, idx| {
            b.iter(|| {
                let q = random_vec();
                black_box(idx.search(&q, 10).unwrap());
            });
        });
        group.bench_with_input(BenchmarkId::new("k=10,ef=100", n), &idx, |b, idx| {
            b.iter(|| {
                let q = random_vec();
                black_box(idx.search_ef(&q, 10, 100).unwrap());
            });
        });
    }

    group.finish();
}

fn bench_filtered_search(c: &mut Criterion) {
    let mut group = c.benchmark_group("vecdex/filtered_search");
    group
        .measurement_time(Duration::from_secs(5))
        .sample_size(20);

    let idx = build_index(5_000);
    // 50% selectivity
    group.bench_function("n=5000,k=10,50%", |b| {
        b.iter(|| {
            let q = random_vec();
            black_box(
                idx.search_with_filter(&q, 10, |k: &u64| k.is_multiple_of(2))
                    .unwrap(),
            );
        });
    });
    // 10% selectivity
    group.bench_function("n=5000,k=10,10%", |b| {
        b.iter(|| {
            let q = random_vec();
            black_box(
                idx.search_with_filter(&q, 10, |k: &u64| k.is_multiple_of(10))
                    .unwrap(),
            );
        });
    });
    // 1% selectivity (read view + raw filter comparison)
    let view = idx.read_view();
    group.bench_function("n=5000,k=10,1%,view_typed", |b| {
        b.iter(|| {
            let q = random_vec();
            black_box(
                view.search_with_filter(&q, 10, |k: &u64| k.is_multiple_of(100))
                    .unwrap(),
            );
        });
    });
    group.bench_function("n=5000,k=10,1%,view_raw", |b| {
        b.iter(|| {
            let q = random_vec();
            black_box(
                view.search_with_raw_filter(&q, 10, |raw| {
                    u64::decode_key(raw)
                        .map(|k| k.is_multiple_of(100))
                        .unwrap_or(false)
                })
                .unwrap(),
            );
        });
    });

    group.finish();
}

criterion_group!(
    benches,
    bench_insert,
    bench_insert_batch,
    bench_search,
    bench_filtered_search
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

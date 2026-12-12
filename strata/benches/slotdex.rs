#[path = "../../tools/dev/scratch.rs"]
mod scratch;

use criterion::{BenchmarkId, Criterion, criterion_group};
use rand::random;
use std::{
    hint::black_box,
    time::{Duration, Instant},
};
use vsdb::{SlotDex64, slotdex::Order};

const DATA_SIZE: u32 = 100_000;
const REMOVE_BATCH_SIZE: u64 = 1_024;

type V = Vec<u8>;

fn slot_db_custom(mn: u32) -> SlotDex64<V> {
    let mut db = SlotDex64::new(mn, false).unwrap();

    (0..DATA_SIZE).for_each(|i| {
        db.insert(i as u64, i.to_be_bytes().to_vec()).unwrap();
    });

    db
}

fn query(db: &SlotDex64<V>, page_size: u16) {
    let page_number = random::<u32>() % (DATA_SIZE / (page_size as u32));
    db.page(.., page_size, page_number, Order::Asc);
}

fn query_reverse(db: &SlotDex64<V>, page_size: u16) {
    let page_number = random::<u32>() % (DATA_SIZE / (page_size as u32));
    db.page(.., page_size, page_number, Order::Desc);
}

fn slot_query(c: &mut Criterion, tier: u32) {
    let mut db = slot_db_custom(tier);
    let name = format!("vsdb::slotdex / tier_{tier}");
    let mut group = c.benchmark_group(&name);
    group
        .measurement_time(std::time::Duration::from_secs(3))
        .sample_size(10);

    for &ps in &[10u16, 20, 40, 80] {
        group.bench_function(format!("page size: {ps}"), |b| {
            b.iter(|| query(&db, black_box(ps)))
        });
    }

    for &ps in &[10u16, 40] {
        group.bench_function(format!("page size: {ps} (reverse)"), |b| {
            b.iter(|| query_reverse(&db, black_box(ps)))
        });
    }

    group.finish();
    db.clear().unwrap();
}

fn slot_4(c: &mut Criterion) {
    slot_query(c, 4);
}
fn slot_8(c: &mut Criterion) {
    slot_query(c, 8);
}
fn slot_16(c: &mut Criterion) {
    slot_query(c, 16);
}
fn slot_32(c: &mut Criterion) {
    slot_query(c, 32);
}
fn slot_64(c: &mut Criterion) {
    slot_query(c, 64);
}

fn slot_write(c: &mut Criterion) {
    let mut group = c.benchmark_group("vsdb::slotdex / write");
    group
        .measurement_time(std::time::Duration::from_secs(3))
        .sample_size(10);

    group.bench_function("insert", |b| {
        let mut db: SlotDex64<V> = SlotDex64::new(16, false).unwrap();
        let mut i = 0u64;
        b.iter(|| {
            db.insert(i, i.to_be_bytes().to_vec()).unwrap();
            i += 1;
        });
        db.clear().unwrap();
    });

    group.bench_function("remove", |b| {
        let mut db: SlotDex64<V> = SlotDex64::new(16, false).unwrap();
        b.iter_custom(|iters| {
            let mut elapsed = Duration::ZERO;
            let mut remaining = iters;
            while remaining > 0 {
                let count = remaining.min(REMOVE_BATCH_SIZE);
                let entries: Vec<_> =
                    (0..count).map(|i| (i, i.to_be_bytes().to_vec())).collect();
                for (i, value) in &entries {
                    db.insert(*i, value.clone()).unwrap();
                }
                let start = Instant::now();
                for (i, value) in &entries {
                    db.remove(black_box(*i), black_box(value)).unwrap();
                }
                elapsed += start.elapsed();
                remaining -= count;
            }
            elapsed
        });
        db.clear().unwrap();
    });

    group.finish();
}

fn slot_growth_checks(c: &mut Criterion) {
    let mut group = c.benchmark_group("vsdb::slotdex / growth_check");
    group
        .measurement_time(Duration::from_secs(3))
        .sample_size(10);

    for capacity in [16u32, 1024] {
        let mut db = SlotDex64::<u64>::new(capacity, false).unwrap();
        let capacity = u64::from(capacity);
        db.insert_batch((0..=capacity).map(|n| (n * capacity, n)))
            .unwrap();
        db.insert(0, capacity + 1).unwrap();
        // Leave a full top tier without triggering another promotion.
        db.remove(capacity * capacity, &capacity).unwrap();
        group.bench_function(BenchmarkId::new("hot_slot_insert", capacity), |b| {
            b.iter_custom(|iters| {
                let mut elapsed = Duration::ZERO;
                let mut remaining = iters;
                while remaining > 0 {
                    let count = remaining.min(1_024);
                    let keys = capacity + 2..capacity + 2 + count;
                    let start = Instant::now();
                    for key in keys.clone() {
                        db.insert(black_box(0), black_box(key)).unwrap();
                    }
                    elapsed += start.elapsed();
                    // Keep the live data bounded; cleanup is not measured.
                    for key in keys {
                        db.remove(0, &key).unwrap();
                    }
                    remaining -= count;
                }
                elapsed
            });
        });
        db.clear().unwrap();
    }

    for capacity in [16u32, 64] {
        let mut db = SlotDex64::<u64>::new(capacity, false).unwrap();
        group.bench_function(BenchmarkId::new("batch_10000_and_clear", capacity), |b| {
            b.iter(|| {
                db.insert_batch((0..10_000).map(|n| (n, n))).unwrap();
                black_box(db.total());
                db.clear().unwrap();
            });
        });
    }
    group.finish();
}

criterion_group!(
    benches,
    slot_64,
    slot_32,
    slot_16,
    slot_8,
    slot_4,
    slot_write,
    slot_growth_checks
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

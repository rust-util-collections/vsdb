#[path = "../../tools/dev/scratch.rs"]
mod scratch;

use criterion::{BenchmarkId, Criterion, criterion_group};
use std::hint::black_box;
use vsdb::trie::{MptCalc, SmtCalc, VerMapWithProof};

fn mpt_insert(c: &mut Criterion) {
    c.bench_function("mpt_insert_100", |b| {
        b.iter(|| {
            let mut mpt = MptCalc::new();
            for i in 0u32..100 {
                mpt.insert(&i.to_be_bytes(), &i.to_be_bytes()).unwrap();
            }
        });
    });

    c.bench_function("mpt_insert_1000", |b| {
        b.iter(|| {
            let mut mpt = MptCalc::new();
            for i in 0u32..1000 {
                mpt.insert(&i.to_be_bytes(), &i.to_be_bytes()).unwrap();
            }
        });
    });
}

fn mpt_root_hash(c: &mut Criterion) {
    let mut mpt = MptCalc::new();
    for i in 0u32..1000 {
        mpt.insert(&i.to_be_bytes(), &i.to_be_bytes()).unwrap();
    }

    c.bench_function("mpt_root_hash_1000_cold", |b| {
        // COW clones share OnceLock hashes, so rebuild an independent cold
        // tree outside the timed routine for every measured call.
        b.iter_batched_ref(
            || {
                MptCalc::from_entries(
                    (0u32..1000).map(|i| (i.to_be_bytes(), i.to_be_bytes())),
                )
                .unwrap()
            },
            |trie| trie.root_hash(),
            criterion::BatchSize::SmallInput,
        );
    });

    // Warm: after first hash, subsequent calls should be cheap.
    let warm = mpt.clone();
    warm.root_hash();
    c.bench_function("mpt_root_hash_1000_warm", |b| {
        b.iter(|| warm.root_hash());
    });
}

fn mpt_get(c: &mut Criterion) {
    let mut mpt = MptCalc::new();
    for i in 0u32..1000 {
        mpt.insert(&i.to_be_bytes(), &i.to_be_bytes()).unwrap();
    }

    c.bench_function("mpt_get_1000", |b| {
        b.iter(|| {
            for i in 0u32..1000 {
                mpt.get(&i.to_be_bytes()).unwrap();
            }
        });
    });
}

fn mpt_remove(c: &mut Criterion) {
    c.bench_function("mpt_remove_1000", |b| {
        b.iter(|| {
            let mut mpt = MptCalc::new();
            for i in 0u32..1000 {
                mpt.insert(&i.to_be_bytes(), &i.to_be_bytes()).unwrap();
            }
            for i in 0u32..1000 {
                mpt.remove(&i.to_be_bytes()).unwrap();
            }
        });
    });
}

fn mpt_prefix_reads(c: &mut Criterion) {
    let mut group = c.benchmark_group("mpt_prefix_reads");
    for depth in [32, 256, 1024] {
        let mut mpt = MptCalc::new();
        for n in 1..=depth {
            mpt.insert(&vec![0; n], b"x").unwrap();
        }
        let root: [u8; 32] = mpt.root_hash();
        let key = vec![0; depth];
        let proof = mpt.prove(&key).unwrap();

        group.bench_function(BenchmarkId::new("get", depth), |b| {
            b.iter(|| black_box(mpt.get(black_box(&key)).unwrap()));
        });
        group.bench_function(BenchmarkId::new("prove", depth), |b| {
            b.iter(|| black_box(mpt.prove(black_box(&key)).unwrap()));
        });
        group.bench_function(BenchmarkId::new("verify", depth), |b| {
            b.iter(|| {
                black_box(MptCalc::verify_proof(&root, black_box(&key), &proof).unwrap())
            });
        });
    }
    group.finish();
}

fn mpt_batch_update(c: &mut Criterion) {
    c.bench_function("mpt_batch_update_100", |b| {
        b.iter(|| {
            let mut mpt = MptCalc::new();
            let ops: Vec<(Vec<u8>, Option<Vec<u8>>)> = (0u32..100)
                .map(|i| (i.to_be_bytes().to_vec(), Some(i.to_be_bytes().to_vec())))
                .collect();
            let ops_ref: Vec<(&[u8], Option<&[u8]>)> = ops
                .iter()
                .map(|(k, v)| (k.as_slice(), v.as_deref()))
                .collect();
            mpt.batch_update(&ops_ref).unwrap();
        });
    });

    c.bench_function("mpt_batch_update_1000", |b| {
        b.iter(|| {
            let mut mpt = MptCalc::new();
            let ops: Vec<(Vec<u8>, Option<Vec<u8>>)> = (0u32..1000)
                .map(|i| (i.to_be_bytes().to_vec(), Some(i.to_be_bytes().to_vec())))
                .collect();
            let ops_ref: Vec<(&[u8], Option<&[u8]>)> = ops
                .iter()
                .map(|(k, v)| (k.as_slice(), v.as_deref()))
                .collect();
            mpt.batch_update(&ops_ref).unwrap();
        });
    });
}

fn smt_insert(c: &mut Criterion) {
    c.bench_function("smt_insert_100", |b| {
        b.iter(|| {
            let mut smt = SmtCalc::new();
            for i in 0u32..100 {
                smt.insert(&i.to_be_bytes(), &i.to_be_bytes()).unwrap();
            }
        });
    });

    c.bench_function("smt_insert_1000", |b| {
        b.iter(|| {
            let mut smt = SmtCalc::new();
            for i in 0u32..1000 {
                smt.insert(&i.to_be_bytes(), &i.to_be_bytes()).unwrap();
            }
        });
    });
}

fn smt_root_hash(c: &mut Criterion) {
    let mut smt = SmtCalc::new();
    for i in 0u32..1000 {
        smt.insert(&i.to_be_bytes(), &i.to_be_bytes()).unwrap();
    }

    c.bench_function("smt_root_hash_1000_cold", |b| {
        // COW clones share OnceLock hashes, so rebuild an independent cold
        // tree outside the timed routine for every measured call.
        b.iter_batched_ref(
            || {
                SmtCalc::from_entries(
                    (0u32..1000).map(|i| (i.to_be_bytes(), i.to_be_bytes())),
                )
                .unwrap()
            },
            |trie| trie.root_hash(),
            criterion::BatchSize::SmallInput,
        );
    });

    let warm = smt.clone();
    warm.root_hash();
    c.bench_function("smt_root_hash_1000_warm", |b| {
        b.iter(|| warm.root_hash());
    });
}

fn smt_get(c: &mut Criterion) {
    let mut smt = SmtCalc::new();
    for i in 0u32..1000 {
        smt.insert(&i.to_be_bytes(), &i.to_be_bytes()).unwrap();
    }

    c.bench_function("smt_get_1000", |b| {
        b.iter(|| {
            for i in 0u32..1000 {
                smt.get(&i.to_be_bytes()).unwrap();
            }
        });
    });
}

fn smt_remove(c: &mut Criterion) {
    c.bench_function("smt_remove_1000", |b| {
        b.iter(|| {
            let mut smt = SmtCalc::new();
            for i in 0u32..1000 {
                smt.insert(&i.to_be_bytes(), &i.to_be_bytes()).unwrap();
            }
            for i in 0u32..1000 {
                smt.remove(&i.to_be_bytes()).unwrap();
            }
        });
    });
}

fn smt_batch_update(c: &mut Criterion) {
    c.bench_function("smt_batch_update_100", |b| {
        b.iter(|| {
            let mut smt = SmtCalc::new();
            let ops: Vec<(Vec<u8>, Option<Vec<u8>>)> = (0u32..100)
                .map(|i| (i.to_be_bytes().to_vec(), Some(i.to_be_bytes().to_vec())))
                .collect();
            let ops_ref: Vec<(&[u8], Option<&[u8]>)> = ops
                .iter()
                .map(|(k, v)| (k.as_slice(), v.as_deref()))
                .collect();
            smt.batch_update(&ops_ref).unwrap();
        });
    });

    c.bench_function("smt_batch_update_1000", |b| {
        b.iter(|| {
            let mut smt = SmtCalc::new();
            let ops: Vec<(Vec<u8>, Option<Vec<u8>>)> = (0u32..1000)
                .map(|i| (i.to_be_bytes().to_vec(), Some(i.to_be_bytes().to_vec())))
                .collect();
            let ops_ref: Vec<(&[u8], Option<&[u8]>)> = ops
                .iter()
                .map(|(k, v)| (k.as_slice(), v.as_deref()))
                .collect();
            smt.batch_update(&ops_ref).unwrap();
        });
    });
}

fn mpt_prove_verify(c: &mut Criterion) {
    let mut mpt = MptCalc::new();
    for i in 0u32..100 {
        mpt.insert(&i.to_be_bytes(), &i.to_be_bytes()).unwrap();
    }
    let root = mpt.root_hash();
    let root32 = root;

    c.bench_function("mpt_prove_100", |b| {
        b.iter(|| {
            for i in 0u32..100 {
                black_box(mpt.prove(&i.to_be_bytes()).unwrap());
            }
        });
    });

    let proofs: Vec<_> = (0u32..100)
        .map(|i| (i.to_be_bytes(), mpt.prove(&i.to_be_bytes()).unwrap()))
        .collect();

    c.bench_function("mpt_verify_100", |b| {
        b.iter(|| {
            for (key, proof) in &proofs {
                black_box(MptCalc::verify_proof(&root32, key, proof).unwrap());
            }
        });
    });
}

fn smt_prove_verify(c: &mut Criterion) {
    let mut smt = SmtCalc::new();
    for i in 0u32..100 {
        smt.insert(&i.to_be_bytes(), &i.to_be_bytes()).unwrap();
    }
    let root = smt.root_hash();
    let root32 = root;

    c.bench_function("smt_prove_100", |b| {
        b.iter(|| {
            for i in 0u32..100 {
                black_box(smt.prove(&i.to_be_bytes()).unwrap());
            }
        });
    });

    let proofs: Vec<_> = (0u32..100)
        .map(|i| (i.to_be_bytes(), smt.prove(&i.to_be_bytes()).unwrap()))
        .collect();

    c.bench_function("smt_verify_100", |b| {
        b.iter(|| {
            for (key, proof) in &proofs {
                black_box(SmtCalc::verify_proof(&root32, key, proof).unwrap());
            }
        });
    });
}

fn vermap_proof_block_building(c: &mut Criterion) {
    let mut proof = VerMapWithProof::<u64, [u8; 32], MptCalc>::new();
    let main = proof.map().main_branch();
    proof
        .map_mut()
        .bulk_load(main, (0u64..10_000).map(|i| (i, [0x11; 32])))
        .unwrap();
    proof.map_mut().commit(main).unwrap();
    proof.merkle_root(main).unwrap();

    c.bench_function("vermap_proof_dirty_steps_64", |b| {
        b.iter(|| {
            for step in 0u64..64 {
                let k = 100_000 + step;
                proof.map_mut().insert(main, &k, &[0x22; 32]).unwrap();
                black_box(proof.merkle_root(main).unwrap());
            }
            proof.map_mut().discard(main).unwrap();
            black_box(proof.merkle_root(main).unwrap());
        });
    });
}

criterion_group!(
    benches,
    mpt_insert,
    mpt_root_hash,
    mpt_get,
    mpt_prefix_reads,
    mpt_remove,
    mpt_batch_update,
    mpt_prove_verify,
    smt_insert,
    smt_root_hash,
    smt_get,
    smt_remove,
    smt_batch_update,
    smt_prove_verify,
    vermap_proof_block_building,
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

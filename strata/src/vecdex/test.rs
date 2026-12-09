use super::*;
use distance::{Cosine, InnerProduct, L2, MetricKind};
use std::collections::{HashSet, VecDeque};

// SystemTime's serde encoder rejects pre-epoch values, which exercises the
// fallible key path in the mutation tests. The test suite opts in explicitly.
crate::impl_canonical_key!(std::time::SystemTime);

static COUNTING_KEY_DECODES: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize)]
struct CountingKey(u64);

impl<'de> Deserialize<'de> for CountingKey {
    fn deserialize<De: serde::Deserializer<'de>>(
        deserializer: De,
    ) -> std::result::Result<Self, De::Error> {
        COUNTING_KEY_DECODES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        u64::deserialize(deserializer).map(Self)
    }
}
crate::impl_canonical_key!(CountingKey);

#[test]
fn extreme_neighbor_caps_only_allocate_for_available_candidates() {
    for (m, m_max0) in [(2, usize::MAX), (usize::MAX, usize::MAX)] {
        let mut index = VecDexL2::<u64>::new(HnswConfig {
            dim: 1,
            m,
            m_max0,
            ef_construction: 8,
            ef_search: 8,
        })
        .unwrap();
        for key in 0..3 {
            index.insert(&key, &[key as f32]).unwrap();
        }
        assert_eq!(index.len(), 3);
        for key in 0..3 {
            assert_eq!(index.get(&key), Some(vec![key as f32]));
        }
        let found = index.search_ef(&[1.0], 3, 3).unwrap();
        assert_eq!(found.len(), 3);
        assert_eq!(found[0].0, 1);
    }
}
fn assert_bidirectional<K, D, S>(idx: &VecDex<K, D, S>)
where
    K: KeyEnDe,
    D: DistanceMetric<S>,
    S: Scalar,
{
    for (node, node_max) in idx.node_layers() {
        for layer in 0..=node_max {
            for neighbor in hnsw::get_neighbors(&idx.store, layer, node).unwrap() {
                let reverse = hnsw::get_neighbors(&idx.store, layer, neighbor).unwrap();
                assert!(
                    reverse.contains(&node),
                    "missing reverse edge layer {layer}: {neighbor} -> {node}"
                );
            }
        }
    }
}

#[test]
fn basic_insert_search_l2() {
    let cfg = HnswConfig {
        dim: 3,
        ..Default::default()
    };
    let mut idx: VecDex<String, L2> = VecDex::new(cfg).unwrap();

    idx.insert(&"a".into(), &[1.0, 0.0, 0.0]).unwrap();
    idx.insert(&"b".into(), &[0.0, 1.0, 0.0]).unwrap();
    idx.insert(&"c".into(), &[1.0, 0.1, 0.0]).unwrap();

    let results = idx.search(&[1.0, 0.0, 0.0], 2).unwrap();
    assert_eq!(results.len(), 2);
    // "a" should be closest (distance 0), then "c".
    assert_eq!(results[0].0, "a");
    assert!(results[0].1 < f32::EPSILON);
    assert_eq!(results[1].0, "c");
}

#[test]
fn basic_insert_search_cosine() {
    let cfg = HnswConfig {
        dim: 3,
        ..Default::default()
    };
    let mut idx: VecDex<String, Cosine> = VecDex::new(cfg).unwrap();

    idx.insert(&"a".into(), &[1.0, 0.0, 0.0]).unwrap();
    idx.insert(&"b".into(), &[0.0, 1.0, 0.0]).unwrap();
    idx.insert(&"c".into(), &[0.9, 0.1, 0.0]).unwrap();

    let results = idx.search(&[1.0, 0.0, 0.0], 1).unwrap();
    assert_eq!(results[0].0, "a");
}

#[test]
fn basic_insert_search_inner_product() {
    let cfg = HnswConfig {
        dim: 3,
        ..Default::default()
    };
    let mut idx: VecDex<String, InnerProduct> = VecDex::new(cfg).unwrap();

    idx.insert(&"a".into(), &[1.0, 0.0, 0.0]).unwrap();
    idx.insert(&"b".into(), &[0.0, 1.0, 0.0]).unwrap();
    idx.insert(&"c".into(), &[0.5, 0.5, 0.0]).unwrap();

    let results = idx.search(&[1.0, 0.0, 0.0], 1).unwrap();
    // "a" has max inner product of 1.0 with query.
    assert_eq!(results[0].0, "a");
}

#[test]
fn search_empty_index() {
    let cfg = HnswConfig {
        dim: 4,
        ..Default::default()
    };
    let idx: VecDex<u64, L2> = VecDex::new(cfg).unwrap();
    let results = idx.search(&[0.0; 4], 5).unwrap();
    assert!(results.is_empty());
}

#[test]
fn dimension_mismatch() {
    let cfg = HnswConfig {
        dim: 3,
        ..Default::default()
    };
    let mut idx: VecDex<u64, L2> = VecDex::new(cfg).unwrap();
    assert!(idx.insert(&1, &[0.0, 0.0]).is_err());
    idx.insert(&1, &[0.0, 0.0, 0.0]).unwrap();
    assert!(idx.search(&[0.0, 0.0], 1).is_err());
}

#[test]
fn remove_and_search() {
    let cfg = HnswConfig {
        dim: 2,
        ..Default::default()
    };
    let mut idx: VecDex<String, L2> = VecDex::new(cfg).unwrap();

    idx.insert(&"a".into(), &[0.0, 0.0]).unwrap();
    idx.insert(&"b".into(), &[1.0, 1.0]).unwrap();
    idx.insert(&"c".into(), &[2.0, 2.0]).unwrap();
    assert_eq!(idx.len(), 3);

    let removed = idx.remove(&"a".into()).unwrap();
    assert!(removed);
    assert_eq!(idx.len(), 2);

    let results = idx.search(&[0.0, 0.0], 3).unwrap();
    assert_eq!(results.len(), 2);
    // "a" should not appear.
    assert!(results.iter().all(|(k, _)| k != "a"));
}

#[test]
fn remove_nonexistent() {
    let cfg = HnswConfig {
        dim: 2,
        ..Default::default()
    };
    let mut idx: VecDex<String, L2> = VecDex::new(cfg).unwrap();
    let removed = idx.remove(&"nope".into()).unwrap();
    assert!(!removed);
}

#[test]
fn duplicate_key_update() {
    let cfg = HnswConfig {
        dim: 2,
        ..Default::default()
    };
    let mut idx: VecDex<String, L2> = VecDex::new(cfg).unwrap();

    idx.insert(&"a".into(), &[0.0, 0.0]).unwrap();
    idx.insert(&"b".into(), &[10.0, 10.0]).unwrap();

    // Update "a" to be near "b".
    idx.insert(&"a".into(), &[10.0, 10.0]).unwrap();
    assert_eq!(idx.len(), 2);

    let results = idx.search(&[10.0, 10.0], 1).unwrap();
    // Either "a" or "b" are at distance 0.
    assert!(results[0].1 < f32::EPSILON);
}

#[test]
fn replacement_is_staged_without_mutating_committed_state() {
    let cfg = HnswConfig {
        dim: 2,
        ..Default::default()
    };
    let mut idx: VecDex<u32, L2> = VecDex::new(cfg.clone()).unwrap();
    idx.insert(&7, &[1.0, 1.0]).unwrap();
    let old_node = decode_node_id(
        &idx.store
            .get(user_key(&KeyEnDe::encode_key(&7u32)))
            .expect("old key mapping"),
    )
    .unwrap();

    let mut txn = Txn::new(&idx.store, idx.state(), idx.config.dim);
    assert!(
        VecDex::<u32, L2>::stage_remove(&L2, &mut txn, &cfg, &7u32.encode_key())
            .unwrap()
    );
    VecDex::<u32, L2>::stage_insert(&L2, &mut txn, &cfg, 7u32.encode_key(), &[9.0, 9.0])
        .unwrap();

    assert_eq!(
        decode_node_id(
            &idx.store
                .get(user_key(&KeyEnDe::encode_key(&7u32)))
                .expect("committed mapping remains visible"),
        )
        .unwrap(),
        old_node
    );
    assert_eq!(idx.get(&7), Some(vec![1.0, 1.0]));

    let rows = txn.finish();
    rows.commit(&mut idx.store).unwrap();
    assert_eq!(idx.get(&7), Some(vec![9.0, 9.0]));
    assert_eq!(idx.len(), 1);
}

#[test]
fn save_meta_restore() {
    let cfg = HnswConfig {
        dim: 3,
        ..Default::default()
    };
    let mut idx: VecDex<String, L2> = VecDex::new(cfg).unwrap();
    idx.insert(&"a".into(), &[1.0, 2.0, 3.0]).unwrap();
    idx.insert(&"b".into(), &[4.0, 5.0, 6.0]).unwrap();

    let id = idx.save_meta().unwrap();

    let restored: VecDex<String, L2> = VecDex::from_meta(id).unwrap();
    assert_eq!(restored.len(), 2);

    let results = restored.search(&[1.0, 2.0, 3.0], 1).unwrap();
    assert_eq!(results[0].0, "a");
}

/// The distance metric occurs in no field type, so this exercises the
/// typed-handle envelope: restoring an L2-built graph as Cosine would
/// silently return wrong neighbors — it must fail loudly instead.
#[test]
fn from_meta_rejects_wrong_metric_or_key() {
    let cfg = HnswConfig {
        dim: 2,
        ..Default::default()
    };
    let mut idx: VecDex<u32, L2> = VecDex::new(cfg).unwrap();
    idx.insert(&1, &[1.0, 2.0]).unwrap();

    let id = idx.save_meta().unwrap();
    assert!(VecDex::<u32, Cosine>::from_meta(id).is_err());
    assert!(VecDex::<String, L2>::from_meta(id).is_err());
    assert!(VecDex::<u32, L2, f64>::from_meta(id).is_err());
}

#[test]
fn clear_resets_everything() {
    let cfg = HnswConfig {
        dim: 2,
        ..Default::default()
    };
    let mut idx: VecDex<u32, L2> = VecDex::new(cfg).unwrap();
    idx.insert(&1, &[0.0, 0.0]).unwrap();
    idx.insert(&2, &[1.0, 1.0]).unwrap();
    assert_eq!(idx.len(), 2);

    idx.clear().unwrap();
    assert_eq!(idx.len(), 0);
    assert!(idx.is_empty());
    assert!(idx.search(&[0.0, 0.0], 1).unwrap().is_empty());

    // Can re-use after clear.
    idx.insert(&3, &[0.0, 0.0]).unwrap();
    assert_eq!(idx.len(), 1);
}

#[test]
fn clear_preserves_ef_search_across_restore() {
    let cfg = HnswConfig {
        dim: 2,
        ..Default::default()
    };
    let mut idx: VecDex<u32, L2> = VecDex::new(cfg).unwrap();
    let id = idx.save_meta().unwrap();

    for i in 0..20u32 {
        idx.insert(&i, &[i as f32, 0.0]).unwrap();
    }
    idx.set_ef_search(123).unwrap();
    idx.clear().unwrap();
    assert!(idx.is_empty());
    assert_eq!(idx.state().ef_search, 123);
    drop(idx);

    // The cleared state row (including the live ef_search) is part of
    // the same atomic batch as the wipe, so a restore observes it.
    let mut restored: VecDex<u32, L2> = VecDex::from_meta(id).unwrap();
    assert!(restored.is_empty());
    assert_eq!(restored.state().ef_search, 123);
    assert!(restored.search(&[0.0, 0.0], 1).unwrap().is_empty());

    // Fully usable after clear + restore.
    restored.insert(&7, &[7.0, 0.0]).unwrap();
    assert_eq!(restored.len(), 1);
    assert_eq!(restored.search(&[7.0, 0.0], 1).unwrap()[0].0, 7);
}

#[test]
fn recall_random_vectors() {
    let cfg = HnswConfig {
        dim: 32,
        m: 16,
        m_max0: 32,
        ef_construction: 200,
        ef_search: 100,
    };
    let mut idx: VecDex<u64, L2> = VecDex::new(cfg).unwrap();

    let n = 200;
    let k = 5;
    let mut all_vecs: Vec<(u64, Vec<f32>)> = Vec::with_capacity(n);

    for i in 0..n as u64 {
        let v: Vec<f32> = (0..32).map(|_| rand::random::<f32>()).collect();
        idx.insert(&i, &v).unwrap();
        all_vecs.push((i, v));
    }

    // Pick a few random query points and check recall.
    let queries = 10;
    let mut total_recall = 0.0f64;
    for q in 0..queries {
        let query: Vec<f32> = (0..32).map(|_| rand::random::<f32>()).collect();

        // Brute-force ground truth.
        let mut dists: Vec<(f32, u64)> = all_vecs
            .iter()
            .map(|(id, v)| (L2.distance(&query, v), *id))
            .collect();
        dists.sort_by(|a, b| a.0.total_cmp(&b.0));
        let gt: HashSet<u64> = dists.iter().take(k).map(|&(_, id)| id).collect();

        // HNSW result.
        let results = idx.search(&query, k).unwrap();
        let found: HashSet<u64> = results.iter().map(|(key, _)| *key).collect();

        let hits = gt.intersection(&found).count();
        total_recall += hits as f64 / k as f64;

        // Verify results are sorted by distance.
        for w in results.windows(2) {
            assert!(
                w[0].1 <= w[1].1 + f32::EPSILON,
                "query {q}: results not sorted: {} > {}",
                w[0].1,
                w[1].1
            );
        }
    }

    let avg_recall = total_recall / queries as f64;
    assert!(
        avg_recall >= 0.7,
        "average recall@{k} = {avg_recall:.2}, expected >= 0.7"
    );
}

#[test]
fn filtered_search_basic() {
    let cfg = HnswConfig {
        dim: 2,
        ..Default::default()
    };
    let mut idx: VecDex<String, L2> = VecDex::new(cfg).unwrap();

    idx.insert(&"cat-a".into(), &[0.0, 0.0]).unwrap();
    idx.insert(&"cat-b".into(), &[0.1, 0.1]).unwrap();
    idx.insert(&"dog-a".into(), &[10.0, 10.0]).unwrap();
    idx.insert(&"dog-b".into(), &[10.1, 10.1]).unwrap();

    // Without filter: closest to origin is cat-a.
    let results = idx.search(&[0.0, 0.0], 1).unwrap();
    assert_eq!(results[0].0, "cat-a");

    // With filter: only "dog-*" keys — dog-a is closest in that subset.
    let results = idx
        .search_with_filter(&[0.0, 0.0], 1, |k: &String| k.starts_with("dog-"))
        .unwrap();
    assert_eq!(results.len(), 1);
    assert!(results[0].0.starts_with("dog-"));
}

#[test]
fn filtered_search_no_match() {
    let cfg = HnswConfig {
        dim: 2,
        ..Default::default()
    };
    let mut idx: VecDex<String, L2> = VecDex::new(cfg).unwrap();

    idx.insert(&"a".into(), &[0.0, 0.0]).unwrap();
    idx.insert(&"b".into(), &[1.0, 1.0]).unwrap();

    // Filter rejects everything.
    let results = idx
        .search_with_filter(&[0.0, 0.0], 5, |_: &String| false)
        .unwrap();
    assert!(results.is_empty());
}

#[test]
fn filtered_search_layer_caps_visits() {
    // A reject-all filter never fills the result set; the search must stop
    // at the visit cap instead of walking the whole (chain) graph.
    let cap = hnsw::filter_visit_cap(8);
    let len = cap as u64 + 100;
    let mut adjacency = MapxRaw::new();
    for node in 0..len - 1 {
        adjacency.insert(hnsw::adj_key(0, node), hnsw::encode_neighbors(&[node + 1]));
    }

    let vectors: Vec<Vec<f32>> = (0..len).map(|i| vec![i as f32]).collect();
    let get_vec = |id: u64| -> Option<std::rc::Rc<Vec<f32>>> {
        vectors.get(id as usize).cloned().map(std::rc::Rc::new)
    };
    let calls = std::cell::Cell::new(0usize);
    let reject_all = |_: u64| {
        calls.set(calls.get() + 1);
        false
    };

    let results = hnsw::search_scored_layer(
        |id| Ok(get_vec(id).map(|v| L2.distance(&[0.0], &v))),
        &[0],
        8,
        0,
        &adjacency,
        Some(&|id| Ok(reject_all(id))),
    )
    .unwrap();

    assert!(results.is_empty());
    assert!(calls.get() <= cap, "visited {} nodes", calls.get());
    assert!(calls.get() > 8, "stopped at the old ef-sized budget");
}

#[test]
fn filtered_search_respects_k() {
    let cfg = HnswConfig {
        dim: 2,
        ..Default::default()
    };
    let mut idx: VecDex<u32, L2> = VecDex::new(cfg).unwrap();

    // Even keys near origin, odd keys far away.
    for i in 0..20u32 {
        let v = if i % 2 == 0 {
            vec![i as f32 * 0.1, 0.0]
        } else {
            vec![100.0 + i as f32, 100.0]
        };
        idx.insert(&i, &v).unwrap();
    }

    // Search with filter for even keys only, k=3.
    let results = idx
        .search_with_filter(&[0.0, 0.0], 3, |k: &u32| k.is_multiple_of(2))
        .unwrap();
    assert_eq!(results.len(), 3);
    for (k, _) in &results {
        assert_eq!(k % 2, 0);
    }
}

#[test]
fn filtered_search_reuses_decoded_result_keys() {
    use std::{cell::Cell, sync::atomic::Ordering};

    let mut index = VecDex::<CountingKey, L2>::new(HnswConfig {
        dim: 1,
        ..Default::default()
    })
    .unwrap();
    for n in 0..32 {
        index.insert(&CountingKey(n), &[n as f32]).unwrap();
    }

    // An exhaustive beam also exercises disconnected-component restarts.
    // Every key is decoded once for the predicate, including rejected keys;
    // When every passing key fits in the cache, result emission must not
    // read it again. Smaller result limits may need uncached keys instead.
    for (k, divisor) in [(32, 1), (7, 2), (1, 32), (4, 100)] {
        COUNTING_KEY_DECODES.store(0, Ordering::Relaxed);
        let predicate_calls = Cell::new(0);
        let results = index
            .search_ef_with_filter(&[0.], k, 32, |key| {
                predicate_calls.set(predicate_calls.get() + 1);
                (key.0 + 1).is_multiple_of(divisor)
            })
            .unwrap();
        let expected: Vec<_> = (0u64..32)
            .filter(|n| (n + 1).is_multiple_of(divisor))
            .take(k)
            .collect();
        assert_eq!(
            results.iter().map(|(key, _)| key.0).collect::<Vec<_>>(),
            expected
        );
        assert_eq!(predicate_calls.get(), 32);
        let decodes = COUNTING_KEY_DECODES.load(Ordering::Relaxed);
        assert!((32..=32 + results.len()).contains(&decodes));
        if k == 32 || divisor >= 32 {
            assert_eq!(decodes, predicate_calls.get());
        }
    }

    COUNTING_KEY_DECODES.store(0, Ordering::Relaxed);
    let results = index.search_ef(&[0.], 7, 32).unwrap();
    assert_eq!(results.len(), 7);
    assert_eq!(COUNTING_KEY_DECODES.load(Ordering::Relaxed), results.len());

    // Only the first passing key fits at k=1. Start in the farthest isolated
    // component; the closest key discovered by fallback must be read on a
    // cache miss, without invoking its predicate again or losing the result.
    let node_ids: Vec<_> = index.node_layers().map(|(id, _)| id).collect();
    let mut state = index.state();
    state.entry_point = node_ids.iter().copied().max();
    state.max_layer = 0;
    index.store.insert(STATE_KEY, state.encode());
    for id in node_ids {
        index.store.remove(hnsw::adj_key(0, id));
    }
    COUNTING_KEY_DECODES.store(0, Ordering::Relaxed);
    let predicate_calls = Cell::new(0);
    let results = index
        .search_ef_with_filter(&[0.], 1, 32, |_| {
            predicate_calls.set(predicate_calls.get() + 1);
            true
        })
        .unwrap();
    assert_eq!(results[0].0, CountingKey(0));
    assert_eq!(predicate_calls.get(), 32);
    assert_eq!(COUNTING_KEY_DECODES.load(Ordering::Relaxed), 33);
}

#[test]
fn f64_basic() {
    let cfg = HnswConfig {
        dim: 3,
        ..Default::default()
    };
    let mut idx: VecDex<String, L2, f64> = VecDex::new(cfg).unwrap();

    idx.insert(&"a".into(), &[1.0_f64, 0.0, 0.0]).unwrap();
    idx.insert(&"b".into(), &[0.0_f64, 1.0, 0.0]).unwrap();
    idx.insert(&"c".into(), &[1.0_f64, 0.1, 0.0]).unwrap();

    let results = idx.search(&[1.0, 0.0, 0.0], 2).unwrap();
    assert_eq!(results[0].0, "a");
    assert!(results[0].1 < f64::EPSILON);
}

#[test]
fn compact_restores_search() {
    let cfg = HnswConfig {
        dim: 2,
        ..Default::default()
    };
    let mut idx: VecDex<u32, L2> = VecDex::new(cfg).unwrap();
    let id = idx.save_meta().unwrap();

    for i in 0..20u32 {
        idx.insert(&i, &[i as f32, 0.0]).unwrap();
    }

    // Delete half.
    for i in 0..10u32 {
        idx.remove(&i).unwrap();
    }
    assert_eq!(idx.len(), 10);

    // Compact rebuilds graph.
    idx.compact().unwrap();
    assert_eq!(idx.len(), 10);

    // Search still works correctly.
    let results = idx.search(&[15.0, 0.0], 1).unwrap();
    assert_eq!(results[0].0, 15);

    // The rebuilt graph maintains its invariants and survives a restore
    // through the create-time metadata (saved before the compact).
    assert_bidirectional(&idx);
    let expected: Vec<(u32, Vec<f32>)> = idx.iter().collect();
    drop(idx);

    let restored: VecDex<u32, L2> = VecDex::from_meta(id).unwrap();
    assert_eq!(restored.len(), 10);
    let got: Vec<(u32, Vec<f32>)> = restored.iter().collect();
    assert_eq!(got, expected);
    assert_bidirectional(&restored);
    assert_eq!(restored.search(&[15.0, 0.0], 1).unwrap()[0].0, 15);
}

#[test]
fn insert_batch_works() {
    let cfg = HnswConfig {
        dim: 2,
        ..Default::default()
    };
    let mut idx: VecDex<u32, L2> = VecDex::new(cfg).unwrap();

    let items: Vec<(u32, Vec<f32>)> =
        (0..10u32).map(|i| (i, vec![i as f32, 0.0])).collect();
    idx.insert_batch(&items).unwrap();
    assert_eq!(idx.len(), 10);

    let results = idx.search(&[5.0, 0.0], 1).unwrap();
    assert_eq!(results[0].0, 5);
}

#[test]
fn k_larger_than_index_size() {
    let cfg = HnswConfig {
        dim: 2,
        ..Default::default()
    };
    let mut idx: VecDex<u32, L2> = VecDex::new(cfg).unwrap();

    idx.insert(&1, &[0.0, 0.0]).unwrap();
    idx.insert(&2, &[1.0, 1.0]).unwrap();
    idx.insert(&3, &[2.0, 2.0]).unwrap();

    // Request k=100 but only 3 vectors exist.
    let results = idx.search(&[0.0, 0.0], 100).unwrap();
    assert_eq!(results.len(), 3);
    assert_eq!(results[0].0, 1);
}

#[test]
fn remove_entry_point_preserves_max_layer() {
    let cfg = HnswConfig {
        dim: 2,
        m: 4,
        m_max0: 8,
        ef_construction: 50,
        ef_search: 50,
    };
    let mut idx: VecDex<u32, L2> = VecDex::new(cfg).unwrap();

    // Insert enough nodes that some land on higher layers.
    for i in 0..50u32 {
        idx.insert(&i, &[i as f32, 0.0]).unwrap();
    }

    // Record the entry point and remove it.
    let meta_before = idx.state();
    let ep = meta_before.entry_point.unwrap();
    idx.remove(&(ep as u32)).unwrap();

    // After removal, max_layer should still reflect the true global max.
    let meta_after = idx.state();
    let actual_max = idx.node_layers().map(|(_, l)| l).max().unwrap_or(0);
    assert_eq!(
        meta_after.max_layer, actual_max,
        "max_layer should equal the true global maximum layer"
    );

    // Search should still work — all remaining vectors reachable.
    let results = idx.search(&[25.0, 0.0], 5).unwrap();
    assert_eq!(results.len(), 5);
}

/// Regression: entry-point re-election must choose a true-max-layer node
/// and reconnect it when legacy state left it isolated.
///
/// The graph below is constructed directly to model an index written by
/// the old pruning/re-election protocol.
#[test]
fn remove_entry_point_reconnects_isolated_true_max_node() {
    let cfg = HnswConfig {
        dim: 2,
        ..Default::default()
    };
    let mut idx: VecDex<u32, L2> = VecDex::new(cfg).unwrap();

    // node 0 "hi": true global max layer (4), but ISOLATED — no edges at
    // any layer.
    // node 1 "low": layer 1, linked to node 2 at layer 0.
    // node 2 "helper": layer 0, linked to node 1 at layer 0.
    // node 3 "ep": layer 5, current entry point (isolated; its own
    // connectivity doesn't matter since it's the one being removed).
    let mut txn: Txn<'_, f32> = Txn::new(&idx.store, idx.state(), idx.config.dim);
    for (node_id, key, layer, vec) in [
        (0u64, 0u32, 4u8, [0.0f32, 0.0]),
        (1, 1, 1, [1.0, 0.0]),
        (2, 2, 0, [2.0, 0.0]),
        (3, 3, 5, [3.0, 0.0]),
    ] {
        txn.put_vec(node_id, &vec);
        txn.rows
            .put(node_key(TAG_NODE2KEY, node_id).to_vec(), encode_value(&key));
        txn.rows
            .put(node_key(TAG_INFO, node_id).to_vec(), encode_value(&layer));
        txn.rows.put(
            user_key(&KeyEnDe::encode_key(&key)),
            node_id.to_le_bytes().to_vec(),
        );
    }
    // Bidirectional edge: low (1) <-> helper (2) at layer 0.
    txn.set_neighbors(0, 1, &[2]);
    txn.set_neighbors(0, 2, &[1]);

    txn.state.entry_point = Some(3);
    txn.state.max_layer = 5;
    txn.state.node_count = 4;
    txn.state.next_node_id = 4;

    let rows = txn.finish();
    rows.commit(&mut idx.store).unwrap();

    // Sanity: the constructed graph matches the intended shape before
    // removal.
    assert_eq!(idx.node_layers().map(|(_, l)| l).max(), Some(5));

    idx.remove(&3).unwrap();

    let true_max = idx.node_layers().map(|(_, l)| l).max().unwrap_or(0);
    assert_eq!(
        true_max, 4,
        "sanity: node 0 (\"hi\") must survive at layer 4"
    );
    assert_eq!(
        idx.state().max_layer,
        true_max,
        "max_layer must reflect the true global max"
    );
    assert_eq!(idx.state().entry_point, Some(0));
    assert!(!hnsw::get_neighbors(&idx.store, 0, 0).unwrap().is_empty());
    assert_bidirectional(&idx);
    assert_eq!(idx.search(&[1.0, 0.0], 3).unwrap().len(), 3);
}

#[test]
fn saturated_neighbor_pruning_keeps_new_entry_point_reachable() {
    let cfg = HnswConfig {
        dim: 2,
        m: 2,
        m_max0: 2,
        ef_construction: 20,
        ef_search: 20,
    };
    let mut idx: VecDex<u32, L2> = VecDex::new(cfg.clone()).unwrap();
    let mut txn: Txn<'_, f32> = Txn::new(&idx.store, idx.state(), idx.config.dim);

    for (node_id, value) in [(0, [0.0, 0.0]), (1, [0.1, 0.0]), (2, [0.2, 0.0])] {
        txn.put_vec(node_id, &value);
        txn.rows.put(
            node_key(TAG_NODE2KEY, node_id).to_vec(),
            encode_value(&(node_id as u32)),
        );
        txn.rows
            .put(node_key(TAG_INFO, node_id).to_vec(), encode_value(&0u8));
        txn.rows.put(
            user_key(&KeyEnDe::encode_key(&(node_id as u32))),
            node_id.to_le_bytes().to_vec(),
        );
    }
    txn.set_neighbors(0, 0, &[1, 2]);
    txn.set_neighbors(0, 1, &[0, 2]);
    txn.set_neighbors(0, 2, &[0, 1]);
    txn.state.entry_point = Some(0);
    txn.state.max_layer = 0;
    txn.state.node_count = 3;
    txn.state.next_node_id = 3;

    let new_id = 3;
    let new_key = 3u32;
    let new_vec = [100.0, 0.0];
    txn.put_vec(new_id, &new_vec);
    txn.rows.put(
        node_key(TAG_NODE2KEY, new_id).to_vec(),
        encode_value(&new_key),
    );
    txn.rows
        .put(node_key(TAG_INFO, new_id).to_vec(), encode_value(&1u8));
    txn.rows.put(
        user_key(&KeyEnDe::encode_key(&new_key)),
        new_id.to_le_bytes().to_vec(),
    );
    txn.state.node_count += 1;
    txn.state.next_node_id += 1;
    VecDex::<u32, L2>::link_node(&L2, &mut txn, &cfg, new_id, &new_vec, 1).unwrap();

    let rows = txn.finish();
    rows.commit(&mut idx.store).unwrap();

    assert_eq!(idx.state().entry_point, Some(new_id));
    assert_eq!(idx.state().max_layer, 1);
    assert!(
        !hnsw::get_neighbors(&idx.store, 0, new_id)
            .unwrap()
            .is_empty(),
        "the promoted node must retain a reciprocal base-layer edge"
    );
    assert_bidirectional(&idx);
    assert_eq!(idx.search(&[0.1, 0.0], 4).unwrap().len(), 4);
}

#[test]
fn rejects_nonfinite_vectors_before_mutating_index() {
    let mut idx: VecDex<u32, InnerProduct> = VecDex::new(HnswConfig {
        dim: 1,
        ef_search: 2,
        ..Default::default()
    })
    .unwrap();

    for value in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY] {
        assert!(matches!(
            idx.insert(&1, &[value]),
            Err(VsdbError::InvalidConfig { .. })
        ));
    }
    assert!(idx.is_empty());
    assert!(!idx.contains_key(&1));
    assert_eq!(idx.iter().count(), 0);

    idx.insert(&2, &[1.0]).unwrap();
    assert_eq!(idx.search(&[1.0], 1).unwrap()[0].0, 2);
    for value in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY] {
        assert!(matches!(
            idx.search(&[value], 1),
            Err(VsdbError::InvalidConfig { .. })
        ));
    }
    assert_eq!(idx.iter().count(), 1);

    assert!(matches!(
        idx.insert_batch(&[(2, vec![2.0]), (3, vec![f32::NAN])]),
        Err(VsdbError::InvalidConfig { .. })
    ));
    assert_eq!(idx.get(&2), Some(vec![1.0]));
    for result in [
        idx.search_ef(&[f32::NAN], 1, 2),
        idx.search_with_filter(&[f32::NAN], 1, |_| true),
        idx.search_ef_with_filter(&[f32::NAN], 1, 2, |_| true),
    ] {
        assert!(matches!(result, Err(VsdbError::InvalidConfig { .. })));
    }

    let mut dynamic: VecDexDyn<u32> =
        VecDexDyn::new_with_metric(MetricKind::InnerProduct, idx.config.clone())
            .unwrap();
    assert!(matches!(
        dynamic.insert(&1, &[f32::NAN]),
        Err(VsdbError::InvalidConfig { .. })
    ));
    dynamic.insert(&2, &[1.0]).unwrap();
    assert!(matches!(
        dynamic.search(&[f32::NAN], 1),
        Err(VsdbError::InvalidConfig { .. })
    ));
    assert_eq!(dynamic.search(&[1.0], 1).unwrap()[0].0, 2);

    let mut stored: VecDex<u32, InnerProduct> = VecDex::new(idx.config).unwrap();
    stored.insert(&7, &[1.0]).unwrap();
    let node = decode_node_id(&stored.store.get(user_key(&7u32.encode_key())).unwrap())
        .unwrap();
    stored
        .store
        .insert(node_key(TAG_VEC, node), f32::NAN.to_le_bytes());
    assert!(matches!(stored.compact(), Err(VsdbError::Corrupt { .. })));
    assert!(stored.get(&7).unwrap()[0].is_nan());
}

#[test]
fn nonfinite_validation_preserves_f64_numeric_behavior() {
    let mut idx: VecDex<u32, InnerProduct, f64> = VecDex::new(HnswConfig {
        dim: 1,
        ..Default::default()
    })
    .unwrap();
    for value in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        assert!(matches!(
            idx.insert(&1, &[value]),
            Err(VsdbError::InvalidConfig { .. })
        ));
    }
    assert_eq!(idx.iter().count(), 0);
    assert!(matches!(
        idx.insert(&1, &[2.0, 3.0]),
        Err(VsdbError::DimensionMismatch { .. })
    ));
    assert_eq!(idx.iter().count(), 0);
    idx.insert(&1, &[f64::MAX]).unwrap();
    assert_eq!(idx.get(&2), None);
    assert!(idx.insert(&1, &[f64::NAN]).is_err());
    assert_eq!(idx.get(&1), Some(vec![f64::MAX]));
    assert_eq!(idx.search(&[f64::MAX], 1).unwrap()[0].0, 1);
}

#[test]
fn non_entry_top_layer_remove_skips_entry_repair() {
    let cfg = HnswConfig {
        dim: 2,
        ..Default::default()
    };
    let mut idx: VecDex<u32, L2> = VecDex::new(cfg).unwrap();
    let mut txn: Txn<'_, f32> = Txn::new(&idx.store, idx.state(), idx.config.dim);

    // node 0 is the entry at layer 2; nodes 1 and 3 are other layer-2
    // nodes; node 2 is a layer-0 helper connected to all of them.
    for (node_id, key, layer, vector) in [
        (0u64, 0u32, 2u8, [0.0f32, 0.0]),
        (1, 1, 2, [1.0, 0.0]),
        (2, 2, 0, [2.0, 0.0]),
        (3, 3, 2, [3.0, 0.0]),
    ] {
        txn.put_vec(node_id, &vector);
        txn.rows
            .put(node_key(TAG_NODE2KEY, node_id).to_vec(), encode_value(&key));
        txn.rows
            .put(node_key(TAG_INFO, node_id).to_vec(), encode_value(&layer));
        txn.rows.put(
            user_key(&KeyEnDe::encode_key(&key)),
            node_id.to_le_bytes().to_vec(),
        );
    }
    txn.set_neighbors(0, 0, &[2]);
    txn.set_neighbors(0, 1, &[2]);
    txn.set_neighbors(0, 2, &[0, 1, 3]);
    txn.set_neighbors(0, 3, &[2]);
    txn.state.entry_point = Some(0);
    txn.state.max_layer = 2;
    txn.state.node_count = 4;
    txn.state.next_node_id = 4;

    let rows = txn.finish();
    rows.commit(&mut idx.store).unwrap();

    let before = entry_repair_count();
    idx.remove(&1).unwrap();
    assert_eq!(
        entry_repair_count(),
        before,
        "removing a non-entry top-layer node must not rescan the graph"
    );
    assert_eq!(idx.state().entry_point, Some(0));
    assert_eq!(idx.state().max_layer, 2);

    idx.remove(&0).unwrap();
    assert!(
        entry_repair_count() > before,
        "removing the entry point must repair it"
    );
    assert_eq!(idx.state().entry_point, Some(3));
    assert_eq!(idx.state().max_layer, 2);
}

// ---- T-1: Single-node duplicate-key update (regression for stale-metadata fix) ----

#[test]
fn single_node_duplicate_key_update() {
    let cfg = HnswConfig {
        dim: 2,
        ..Default::default()
    };
    let mut idx: VecDex<String, L2> = VecDex::new(cfg).unwrap();

    idx.insert(&"only".into(), &[0.0, 0.0]).unwrap();
    assert_eq!(idx.len(), 1);

    // Re-insert the only node with a different vector.
    idx.insert(&"only".into(), &[5.0, 5.0]).unwrap();
    assert_eq!(idx.len(), 1);

    let results = idx.search(&[5.0, 5.0], 1).unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].0, "only");
    assert!(results[0].1 < f32::EPSILON);
}

// ---- T-2: Update entry point's vector ----

#[test]
fn update_entry_point_vector() {
    let cfg = HnswConfig {
        dim: 2,
        ..Default::default()
    };
    let mut idx: VecDex<u32, L2> = VecDex::new(cfg).unwrap();

    for i in 0..10u32 {
        idx.insert(&i, &[i as f32, 0.0]).unwrap();
    }

    let ep = idx.state().entry_point.unwrap();
    // Re-insert the entry point with a far-away vector.
    idx.insert(&(ep as u32), &[100.0, 100.0]).unwrap();
    assert_eq!(idx.len(), 10);

    // All 10 nodes should still be searchable.
    let results = idx.search(&[5.0, 0.0], 10).unwrap();
    assert_eq!(results.len(), 10);
}

// ---- T-3: Consecutive entry point removals ----

#[test]
fn consecutive_entry_point_removals() {
    let cfg = HnswConfig {
        dim: 2,
        m: 4,
        m_max0: 8,
        ef_construction: 50,
        ef_search: 50,
    };
    let mut idx: VecDex<u32, L2> = VecDex::new(cfg).unwrap();

    for i in 0..20u32 {
        idx.insert(&i, &[i as f32, 0.0]).unwrap();
    }

    // Repeatedly remove the entry point.
    for _ in 0..10 {
        let meta = idx.state();
        if meta.entry_point.is_none() {
            break;
        }
        let ep = meta.entry_point.unwrap();
        idx.remove(&(ep as u32)).unwrap();

        let after = idx.state();
        let actual_max = idx.node_layers().map(|(_, l)| l).max().unwrap_or(0);
        assert_eq!(after.max_layer, actual_max);
    }
}

// ---- T-4: Remove all then re-insert ----

#[test]
fn remove_all_then_reinsert() {
    let cfg = HnswConfig {
        dim: 2,
        ..Default::default()
    };
    let mut idx: VecDex<u32, L2> = VecDex::new(cfg).unwrap();

    for i in 0..10u32 {
        idx.insert(&i, &[i as f32, 0.0]).unwrap();
    }

    for i in 0..10u32 {
        assert!(idx.remove(&i).unwrap());
    }
    assert_eq!(idx.len(), 0);
    assert!(idx.search(&[0.0, 0.0], 1).unwrap().is_empty());

    for i in 100..105u32 {
        idx.insert(&i, &[i as f32, 0.0]).unwrap();
    }
    assert_eq!(idx.len(), 5);
    let results = idx.search(&[102.0, 0.0], 1).unwrap();
    assert_eq!(results[0].0, 102);
}

// ---- T-5: Graph connectivity after deletions ----

#[test]
fn graph_connectivity_after_deletions() {
    let cfg = HnswConfig {
        dim: 2,
        m: 8,
        m_max0: 16,
        ef_construction: 100,
        ef_search: 50,
    };
    let mut idx: VecDex<u32, L2> = VecDex::new(cfg).unwrap();

    for i in 0..50u32 {
        idx.insert(&i, &[i as f32, (i as f32 * 0.3).sin()]).unwrap();
    }
    assert_bidirectional(&idx);

    // Remove 10 nodes that are NOT the entry point.
    let ep = idx.state().entry_point.unwrap();
    let mut removed = 0;
    for i in 0..50u32 {
        if i as u64 == ep {
            continue;
        }
        idx.remove(&i).unwrap();
        assert_bidirectional(&idx);
        removed += 1;
        if removed >= 10 {
            break;
        }
    }
    let remaining = idx.len() as usize;

    // BFS from entry point at layer 0.
    let ep = idx.state().entry_point.unwrap();
    let mut visited = HashSet::new();
    let mut queue = VecDeque::new();
    queue.push_back(ep);
    visited.insert(ep);
    while let Some(node) = queue.pop_front() {
        let neighbors = hnsw::get_neighbors(&idx.store, 0, node).unwrap();
        for n in neighbors {
            if visited.insert(n) {
                queue.push_back(n);
            }
        }
    }
    assert_eq!(
        visited.len(),
        remaining,
        "all {} remaining nodes must be reachable from EP, but only {} found",
        remaining,
        visited.len()
    );
}

// ---- T-6: Compact recall comparison ----

#[test]
fn compact_improves_or_maintains_recall() {
    let dim = 16;
    let cfg = HnswConfig {
        dim,
        m: 8,
        m_max0: 16,
        ef_construction: 100,
        ef_search: 100,
    };
    let mut idx: VecDex<u32, L2> = VecDex::new(cfg).unwrap();

    let mut vecs = Vec::new();
    for i in 0..100u32 {
        let v: Vec<f32> = (0..dim).map(|_| rand::random::<f32>()).collect();
        idx.insert(&i, &v).unwrap();
        vecs.push((i, v));
    }

    // Delete half.
    for i in 0..50u32 {
        idx.remove(&i).unwrap();
    }
    let live: Vec<_> = vecs.iter().filter(|(id, _)| *id >= 50).collect();

    let measure_recall = |index: &VecDex<u32, L2>| -> f64 {
        let queries = 10;
        let k = 5;
        let mut total = 0.0;
        for _q in 0..queries {
            let query: Vec<f32> = (0..dim).map(|_| rand::random::<f32>()).collect();
            let mut dists: Vec<(f32, u32)> = live
                .iter()
                .map(|(id, v)| (L2.distance(&query, v), *id))
                .collect();
            dists.sort_by(|a, b| a.0.total_cmp(&b.0));
            let gt: HashSet<u32> = dists.iter().take(k).map(|&(_, id)| id).collect();

            let results = index.search(&query, k).unwrap();
            let found: HashSet<u32> = results.iter().map(|(key, _)| *key).collect();
            total += gt.intersection(&found).count() as f64 / k as f64;
        }
        total / queries as f64
    };

    let recall_before = measure_recall(&idx);
    idx.compact().unwrap();
    let recall_after = measure_recall(&idx);

    assert!(
        recall_after >= recall_before - 0.1,
        "compact should maintain or improve recall: before={recall_before:.2}, after={recall_after:.2}"
    );
}

// ---- T-7: Large-scale recall ----

#[test]
fn recall_large_scale() {
    let dim = 32;
    let cfg = HnswConfig {
        dim,
        m: 16,
        m_max0: 32,
        ef_construction: 200,
        ef_search: 100,
    };
    let mut idx: VecDex<u64, L2> = VecDex::new(cfg).unwrap();

    let n = 500;
    let k = 10;
    let mut all_vecs: Vec<(u64, Vec<f32>)> = Vec::with_capacity(n);
    for i in 0..n as u64 {
        let v: Vec<f32> = (0..dim).map(|_| rand::random::<f32>()).collect();
        idx.insert(&i, &v).unwrap();
        all_vecs.push((i, v));
    }

    let queries = 20;
    let mut total_recall = 0.0f64;
    for _ in 0..queries {
        let query: Vec<f32> = (0..dim).map(|_| rand::random::<f32>()).collect();
        let mut dists: Vec<(f32, u64)> = all_vecs
            .iter()
            .map(|(id, v)| (L2.distance(&query, v), *id))
            .collect();
        dists.sort_by(|a, b| a.0.total_cmp(&b.0));
        let gt: HashSet<u64> = dists.iter().take(k).map(|&(_, id)| id).collect();

        let results = idx.search(&query, k).unwrap();
        let found: HashSet<u64> = results.iter().map(|(key, _)| *key).collect();
        total_recall += gt.intersection(&found).count() as f64 / k as f64;
    }

    let avg_recall = total_recall / queries as f64;
    assert!(
        avg_recall >= 0.8,
        "average recall@{k} = {avg_recall:.2}, expected >= 0.8"
    );
}

// ---- T-8: search_ef and search_ef_with_filter ----

#[test]
fn search_ef_variants() {
    let cfg = HnswConfig {
        dim: 2,
        ..Default::default()
    };
    let mut idx: VecDex<u32, L2> = VecDex::new(cfg).unwrap();

    for i in 0..20u32 {
        idx.insert(&i, &[i as f32, 0.0]).unwrap();
    }

    let results = idx.search_ef(&[5.0, 0.0], 3, 100).unwrap();
    assert_eq!(results.len(), 3);
    assert_eq!(results[0].0, 5);

    let results = idx
        .search_ef_with_filter(&[0.0, 0.0], 3, 100, |k: &u32| k.is_multiple_of(2))
        .unwrap();
    assert_eq!(results.len(), 3);
    for (k, _) in &results {
        assert_eq!(k % 2, 0);
    }
}

// ---- T-9: Cosine distance with zero vector ----

#[test]
fn cosine_zero_vector() {
    let cfg = HnswConfig {
        dim: 3,
        ..Default::default()
    };
    let mut idx: VecDex<String, Cosine> = VecDex::new(cfg).unwrap();

    idx.insert(&"zero".into(), &[0.0, 0.0, 0.0]).unwrap();
    idx.insert(&"one".into(), &[1.0, 0.0, 0.0]).unwrap();

    // Searching with a zero vector should not panic.
    let results = idx.search(&[0.0, 0.0, 0.0], 2).unwrap();
    assert_eq!(results.len(), 2);
}

#[test]
fn cosine_finite_extreme_scales_f32() {
    let assert_distance = |a: &[f32], b: &[f32], expected: f32| {
        let distance = Cosine.distance(a, b);
        assert!(
            distance.is_finite() && (distance - expected).abs() <= 1e-6,
            "cosine({a:?}, {b:?}) = {distance}, expected {expected}"
        );
    };
    let scales = [
        (1.0, 1.0),
        (1e20, 1e20),
        (1e-30, 1e-30),
        (1e20, 1e-30),
        (1e-30, 1e20),
        // Norm-square fast-path endpoints and their outer neighbors.
        (f32::EPSILON, 1.0),
        (f32::from_bits(f32::EPSILON.to_bits() - 1), 1.0),
        (1.0 / f32::EPSILON, 1.0),
        (f32::from_bits((1.0 / f32::EPSILON).to_bits() + 1), 1.0),
        (f32::MAX, f32::MAX),
        (f32::MIN_POSITIVE, f32::MIN_POSITIVE),
        (f32::from_bits(1), f32::from_bits(1)),
        (f32::MAX, f32::from_bits(1)),
    ];
    // Exercise the tail loop, the unrolled loop, and both together.
    for len in [2, 4, 5] {
        let zero = vec![0.0; len];
        for (scale_a, scale_b) in scales {
            let mut a = zero.clone();
            let mut b = zero.clone();
            a[0] = scale_a;
            b[0] = scale_b;
            assert_distance(&a, &b, 0.0);
            b[0] = -scale_b;
            assert_distance(&a, &b, 2.0);
            b[0] = 0.0;
            b[1] = scale_b;
            assert_distance(&a, &b, 1.0);
            assert_distance(&a, &zero, 1.0);
            assert_distance(&zero, &a, 1.0);
        }
        assert_distance(&zero, &zero, 1.0);
    }

    // A non-axis-aligned angle must also survive independently chosen
    // scales; using one shared scale would underflow the smaller vector.
    for (scale_a, scale_b) in [(1.0, 1.0), (1e20, 1e-30), (1e-30, 1e20)] {
        assert_distance(
            &[3.0 * scale_a, 4.0 * scale_a],
            &[4.0 * scale_b, 3.0 * scale_b],
            1.0 - 24.0 / 25.0,
        );
    }
    assert_distance(&[1e20, 1e-30], &[1e-30, 1e20], 1.0);
}

#[test]
fn cosine_finite_extreme_scales_f64() {
    let assert_distance = |a: &[f64], b: &[f64], expected: f64| {
        let distance = Cosine.distance(a, b);
        assert!(
            distance.is_finite() && (distance - expected).abs() <= 1e-12,
            "cosine({a:?}, {b:?}) = {distance}, expected {expected}"
        );
    };
    let scales = [
        (1.0, 1.0),
        (1e200, 1e200),
        (1e-200, 1e-200),
        (1e200, 1e-200),
        (1e-200, 1e200),
        // Norm-square fast-path endpoints and their outer neighbors.
        (f64::EPSILON, 1.0),
        (f64::from_bits(f64::EPSILON.to_bits() - 1), 1.0),
        (1.0 / f64::EPSILON, 1.0),
        (f64::from_bits((1.0 / f64::EPSILON).to_bits() + 1), 1.0),
        (f64::MAX, f64::MAX),
        (f64::MIN_POSITIVE, f64::MIN_POSITIVE),
        (f64::from_bits(1), f64::from_bits(1)),
        (f64::MAX, f64::from_bits(1)),
    ];
    // Exercise the tail loop, the unrolled loop, and both together.
    for len in [2, 4, 5] {
        let zero = vec![0.0; len];
        for (scale_a, scale_b) in scales {
            let mut a = zero.clone();
            let mut b = zero.clone();
            a[0] = scale_a;
            b[0] = scale_b;
            assert_distance(&a, &b, 0.0);
            b[0] = -scale_b;
            assert_distance(&a, &b, 2.0);
            b[0] = 0.0;
            b[1] = scale_b;
            assert_distance(&a, &b, 1.0);
            assert_distance(&a, &zero, 1.0);
            assert_distance(&zero, &a, 1.0);
        }
        assert_distance(&zero, &zero, 1.0);
    }

    // A non-axis-aligned angle must also survive independently chosen
    // scales; using one shared scale would underflow the smaller vector.
    for (scale_a, scale_b) in [(1.0, 1.0), (1e200, 1e-200), (1e-200, 1e200)] {
        assert_distance(
            &[3.0 * scale_a, 4.0 * scale_a],
            &[4.0 * scale_b, 3.0 * scale_b],
            1.0 - 24.0 / 25.0,
        );
    }
    assert_distance(&[1e200, 1e-200], &[1e-200, 1e200], 1.0);
}

// ---- T-10: Compact empty index ----

#[test]
fn compact_empty_noop() {
    let cfg = HnswConfig {
        dim: 3,
        ..Default::default()
    };
    let mut idx: VecDex<u32, L2> = VecDex::new(cfg).unwrap();
    idx.compact().unwrap();
    assert_eq!(idx.len(), 0);
}

// ---- T-11: Minimum m=2 ----

#[test]
fn minimum_m_config() {
    let cfg = HnswConfig {
        dim: 2,
        m: 2,
        m_max0: 4,
        ef_construction: 50,
        ef_search: 50,
    };
    let mut idx: VecDex<u32, L2> = VecDex::new(cfg).unwrap();

    for i in 0..10u32 {
        idx.insert(&i, &[i as f32, 0.0]).unwrap();
    }
    assert_eq!(idx.len(), 10);

    let results = idx.search(&[5.0, 0.0], 3).unwrap();
    assert_eq!(results.len(), 3);
}

// Replaces the schema row and returns the binding a handle for it carries.
fn rebind_schema<K, D, S>(idx: &mut VecDex<K, D, S>, schema: &[u8]) -> [u8; 9]
where
    K: KeyEnDe,
    D: DistanceMetric<S>,
    S: Scalar,
{
    idx.store.insert(META_KEY, schema);
    schema_binding(schema)
}

#[test]
fn point_reads_distinguish_absence_from_missing_or_invalid_rows() {
    let mut index = VecDexL2::<u64>::new(HnswConfig {
        dim: 2,
        ..Default::default()
    })
    .unwrap();
    index.insert(&1, &[1.0, 0.0]).unwrap();
    index.insert(&2, &[0.0, 1.0]).unwrap();

    assert_eq!(index.try_get(&1).unwrap(), Some(vec![1.0, 0.0]));
    let view = index.read_view();
    assert_eq!(view.try_get(&1).unwrap(), Some(vec![1.0, 0.0]));
    assert_eq!(view.try_get(&2).unwrap(), Some(vec![0.0, 1.0]));
    assert_eq!(view.try_get(&9).unwrap(), None);
    drop(view);
    assert_eq!(index.try_get(&9).unwrap(), None);
    assert_eq!(index.get(&9), None);

    // Remove key 1's vector row but retain its live forward mapping.
    let mapping = index.store.get(user_key(&1u64.encode_key())).unwrap();
    let node = decode_node_id(&mapping).unwrap();
    index.store.remove(node_key(TAG_VEC, node));
    assert!(index.store.contains_key(user_key(&1u64.encode_key())));
    assert!(matches!(index.try_get(&1), Err(VsdbError::Corrupt { .. })));
    assert!(matches!(
        index.read_view().try_get(&1),
        Err(VsdbError::Corrupt { .. })
    ));
    assert_eq!(index.try_get(&2).unwrap(), Some(vec![0.0, 1.0]));
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| index.get(&1)))
            .is_err()
    );
    let view = index.read_view();
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| view.get(&1))).is_err()
    );
    drop(view);

    // A forward mapping with an invalid width is corruption, not absence.
    index.store.insert(user_key(&3u64.encode_key()), [0u8; 3]);
    assert!(matches!(index.try_get(&3), Err(VsdbError::Corrupt { .. })));

    // A healthy mapping whose vector row has the wrong width is corruption.
    let mut other = VecDexL2::<u64>::new(HnswConfig {
        dim: 2,
        ..Default::default()
    })
    .unwrap();
    other.insert(&4, &[1.0, 1.0]).unwrap();
    let mapping = other.store.get(user_key(&4u64.encode_key())).unwrap();
    let node = decode_node_id(&mapping).unwrap();
    other.store.insert(node_key(TAG_VEC, node), [0u8; 3]);
    assert!(matches!(other.try_get(&4), Err(VsdbError::Corrupt { .. })));
    assert!(matches!(
        other.read_view().try_get(&4),
        Err(VsdbError::Corrupt { .. })
    ));
}

#[test]
fn vector_row_size_bound_is_enforced_at_creation() {
    let max_row = vsdb_core::MAX_WRITE_ENTRY_SIZE - crate::common::PREFIX_SIZE - 9;
    let cfg = |dim| HnswConfig {
        dim,
        ..Default::default()
    };

    let fit32 = max_row / size_of::<f32>();
    let over32 = fit32 + 1;
    let index = VecDexL2::<u64>::new(cfg(fit32)).unwrap();
    assert_eq!(index.config.dim, fit32);
    assert!(index.is_empty());
    for dim in [over32, u32::MAX as usize] {
        assert!(matches!(
            VecDexL2::<u64>::new(cfg(dim)),
            Err(VsdbError::InvalidConfig { .. })
        ));
    }

    // Every creation entry point enforces the bound and rejects before it
    // allocates a namespace prefix or evaluates the metric's `Default`.
    let ns = crate::Namespace::create().unwrap();
    for dim in [over32, u32::MAX as usize] {
        assert!(matches!(
            VecDexL2::<u64>::new_in(&ns, cfg(dim)),
            Err(VsdbError::InvalidConfig { .. })
        ));
        assert!(matches!(
            VecDexL2::<u64>::new_with_metric(L2, cfg(dim)),
            Err(VsdbError::InvalidConfig { .. })
        ));
        assert!(matches!(
            VecDexL2::<u64>::new_with_metric_in(&ns, L2, cfg(dim)),
            Err(VsdbError::InvalidConfig { .. })
        ));
    }

    let fit64 = max_row / size_of::<f64>();
    assert!(VecDexL2F64::<u64>::new(cfg(fit64)).is_ok());
    assert!(matches!(
        VecDexL2F64::<u64>::new(cfg(fit64 + 1)),
        Err(VsdbError::InvalidConfig { .. })
    ));
    assert!(matches!(
        VecDexL2F64::<u64>::new_in(&ns, cfg(fit64 + 1)),
        Err(VsdbError::InvalidConfig { .. })
    ));
}

#[test]
fn frozen_vecdex_schema_record_decodes_and_reencodes() {
    // Frozen `(SchemaHeader, MetricKind)` record for dim=3, default graph
    // parameters and the Cosine metric. Changing any field order, width or
    // tag breaks historical schemas even though the current writer and
    // reader would still agree with each other.
    const FROZEN: [u8; 18] = [
        2, 4, 193, 252, 250, 166, 138, 140, 252, 170, 104, 3, 16, 32, 200, 1, 50, 1,
    ];
    let config = HnswConfig {
        dim: 3,
        m: 16,
        m_max0: 32,
        ef_construction: 200,
        ef_search: 50,
    };
    assert_eq!(
        VecDexDyn::<u32>::schema_bytes(&config, &MetricKind::Cosine).unwrap(),
        FROZEN,
    );

    let (header, metric) = VecDexDyn::<u32>::decode_schema(&FROZEN).unwrap();
    assert_eq!(header.version, LAYOUT_VERSION);
    assert_eq!(header.scalar, size_of::<f32>() as u8);
    assert_eq!(header.dim, 3);
    assert_eq!(header.m, 16);
    assert_eq!(header.m_max0, 32);
    assert_eq!(header.ef_construction, 200);
    assert_eq!(header.ef_search, 50);
    assert_eq!(metric, MetricKind::Cosine);

    let reencoded = postcard::to_allocvec(&(header, metric)).unwrap();
    assert_eq!(
        reencoded, FROZEN,
        "decode and re-encode must be byte-identical"
    );
}

#[test]
fn historical_oversized_empty_index_restores_with_its_instance_id() {
    let max_row = vsdb_core::MAX_WRITE_ENTRY_SIZE - crate::common::PREFIX_SIZE - 9;
    let oversized = max_row / size_of::<f32>() + 1;
    let mut index = VecDexL2::<u64>::new(HnswConfig {
        dim: 2,
        ..Default::default()
    })
    .unwrap();
    // Simulate a schema written before the creation-time row check.
    let header = SchemaHeader {
        version: LAYOUT_VERSION,
        scalar: size_of::<f32>() as u8,
        type_tag: crate::common::type_tag::<VecDexL2<u64>>(),
        dim: oversized as u32,
        m: 16,
        m_max0: 32,
        ef_construction: 200,
        ef_search: 50,
    };
    let schema = postcard::to_allocvec(&(header, L2)).unwrap();
    index.binding = rebind_schema(&mut index, &schema);
    let id = index.save_meta().unwrap();
    drop(index);

    let restored = VecDexL2::<u64>::from_meta(id).unwrap();
    assert_eq!(restored.instance_id(), id);
    assert_eq!(restored.config.dim, oversized);
    assert!(restored.is_empty());
}

#[test]
fn invalid_configs_are_rejected() {
    let ok = HnswConfig {
        dim: 2,
        m: 2,
        m_max0: 2,
        ef_construction: 50,
        ef_search: 50,
    };
    let mut static_index = VecDexL2::<u32>::new(ok.clone()).unwrap();
    let mut dynamic_index =
        VecDexDyn::<u32>::new_with_metric(MetricKind::Cosine, ok.clone()).unwrap();
    for bad in [
        HnswConfig {
            dim: 0,
            ..ok.clone()
        },
        HnswConfig { m: 0, ..ok.clone() },
        HnswConfig { m: 1, ..ok.clone() },
        HnswConfig {
            m_max0: 1,
            ..ok.clone()
        },
        HnswConfig {
            ef_construction: 0,
            ..ok.clone()
        },
    ] {
        assert!(matches!(
            VecDex::<u32, L2>::new(bad.clone()),
            Err(VsdbError::InvalidConfig { .. })
        ));

        // Store each bad configuration under a matching binding, so restores
        // reach the stored-config validation.
        static_index.config = bad.clone();
        dynamic_index.config = bad;
        let schema = static_index.schema().unwrap();
        let binding = rebind_schema(&mut static_index, &schema);
        assert!(matches!(
            VecDexL2::<u32>::validate_store(&static_index.store, &binding),
            Err(VsdbError::InvalidConfig { .. })
        ));
        let schema = dynamic_index.schema().unwrap();
        let binding = rebind_schema(&mut dynamic_index, &schema);
        assert!(matches!(
            VecDexDyn::<u32>::validate_store(&dynamic_index.store, &binding),
            Err(VsdbError::InvalidConfig { .. })
        ));
        assert!(
            postcard::from_bytes::<VecDexL2<u32>>(
                &postcard::to_allocvec(&static_index).unwrap()
            )
            .is_err()
        );
        assert!(
            postcard::from_bytes::<VecDexDyn<u32>>(
                &postcard::to_allocvec(&dynamic_index).unwrap()
            )
            .is_err()
        );
    }
    let mut idx: VecDex<u32, L2> = VecDex::new(ok).unwrap();
    assert!(matches!(
        idx.insert(&1, &[1.0]),
        Err(VsdbError::DimensionMismatch {
            expected: 2,
            found: 1
        })
    ));
    assert!(matches!(
        idx.search(&[1.0, 2.0, 3.0], 1),
        Err(VsdbError::DimensionMismatch {
            expected: 2,
            found: 3
        })
    ));
}

// ---- T-12: Serde roundtrip ----

#[test]
fn serde_roundtrip() {
    let cfg = HnswConfig {
        dim: 3,
        ..Default::default()
    };
    let mut idx: VecDex<String, L2> = VecDex::new(cfg).unwrap();
    idx.insert(&"a".into(), &[1.0, 2.0, 3.0]).unwrap();
    idx.insert(&"b".into(), &[4.0, 5.0, 6.0]).unwrap();

    let bytes = postcard::to_allocvec(&idx).unwrap();
    let restored: VecDex<String, L2> = postcard::from_bytes(&bytes).unwrap();

    assert_eq!(restored.len(), 2);
    let results = restored.search(&[1.0, 2.0, 3.0], 1).unwrap();
    assert_eq!(results[0].0, "a");
}

// ---- New API tests ----

#[test]
fn get_and_contains_key() {
    let cfg = HnswConfig {
        dim: 3,
        ..Default::default()
    };
    let mut idx: VecDex<String, L2> = VecDex::new(cfg).unwrap();
    idx.insert(&"a".into(), &[1.0, 2.0, 3.0]).unwrap();

    assert!(idx.contains_key(&"a".into()));
    assert!(!idx.contains_key(&"b".into()));

    let v = idx.get(&"a".into()).unwrap();
    assert_eq!(v, vec![1.0, 2.0, 3.0]);
    assert!(idx.get(&"b".into()).is_none());
}

#[test]
fn keys_and_iter() {
    let cfg = HnswConfig {
        dim: 2,
        ..Default::default()
    };
    let mut idx: VecDex<u32, L2> = VecDex::new(cfg).unwrap();
    idx.insert(&1, &[1.0, 0.0]).unwrap();
    idx.insert(&2, &[0.0, 1.0]).unwrap();

    let mut keys: Vec<u32> = idx.keys().collect();
    keys.sort();
    assert_eq!(keys, vec![1, 2]);

    let mut pairs: Vec<(u32, Vec<f32>)> = idx.iter().collect();
    pairs.sort_by_key(|(k, _)| *k);
    assert_eq!(pairs.len(), 2);
    assert_eq!(pairs[0].1, vec![1.0, 0.0]);
}

#[test]
fn set_ef_search_works() {
    let cfg = HnswConfig {
        dim: 2,
        ef_search: 50,
        ..Default::default()
    };
    let mut idx: VecDex<u32, L2> = VecDex::new(cfg).unwrap();
    idx.insert(&1, &[0.0, 0.0]).unwrap();
    idx.set_ef_search(200).unwrap();

    let results = idx.search(&[0.0, 0.0], 1).unwrap();
    assert_eq!(results.len(), 1);
}
// ---- Restore consistency tests (atomic single-handle model) ----

#[test]
fn restore_after_save_meta() {
    let cfg = HnswConfig {
        dim: 2,
        ..Default::default()
    };
    let mut idx: VecDex<u32, L2> = VecDex::new(cfg).unwrap();
    for i in 0..5u32 {
        idx.insert(&i, &[i as f32, 0.0]).unwrap();
    }

    let id = idx.save_meta().unwrap();
    let restored: VecDex<u32, L2> = VecDex::from_meta(id).unwrap();
    assert_eq!(restored.len(), 5);
}

#[test]
fn restore_without_explicit_save_is_consistent() {
    let cfg = HnswConfig {
        dim: 2,
        ..Default::default()
    };
    let mut idx: VecDex<u32, L2> = VecDex::new(cfg).unwrap();
    for i in 0..7u32 {
        idx.insert(&i, &[i as f32, 0.0]).unwrap();
    }

    // No clean-shutdown protocol exists: persisting the (constant)
    // metadata at any point yields a fully consistent restore, because
    // every mutation was committed atomically.
    let id = idx.instance_id();
    crate::common::save_instance_meta(id, &idx).unwrap();

    let restored: VecDex<u32, L2> = VecDex::from_meta(id).unwrap();
    assert_eq!(restored.len(), 7);
    assert_eq!(restored.state().next_node_id, idx.state().next_node_id);
    assert_eq!(restored.state().entry_point, idx.state().entry_point);
    let results = restored.search(&[3.0, 0.0], 3).unwrap();
    assert_eq!(results.len(), 3);
    assert_eq!(results[0].0, 3);
}

#[test]
fn hdr_meta_is_create_time_constant() {
    let cfg = HnswConfig {
        dim: 4,
        ..Default::default()
    };
    let mut idx: VecDex<u32, L2> = VecDex::new(cfg).unwrap();
    let at_creation = postcard::to_allocvec(&idx).unwrap();

    for i in 0..64u32 {
        let v: Vec<f32> = (0..4).map(|d| (i * 4 + d) as f32).collect();
        idx.insert(&i, &v).unwrap();
    }
    assert_eq!(at_creation, postcard::to_allocvec(&idx).unwrap());

    for i in 0..32u32 {
        idx.remove(&i).unwrap();
    }
    assert_eq!(at_creation, postcard::to_allocvec(&idx).unwrap());

    idx.clear().unwrap();
    assert_eq!(at_creation, postcard::to_allocvec(&idx).unwrap());
}

#[test]
fn serde_roundtrip_preserves_graph_state() {
    let cfg = HnswConfig {
        dim: 2,
        ..Default::default()
    };
    let mut idx: VecDex<u32, L2> = VecDex::new(cfg).unwrap();
    for i in 0..12u32 {
        idx.insert(&i, &[i as f32, 1.0]).unwrap();
    }
    idx.remove(&3).unwrap();

    let bytes = postcard::to_allocvec(&idx).unwrap();
    let restored: VecDex<u32, L2> = postcard::from_bytes(&bytes).unwrap();

    assert_eq!(restored.len(), 11);
    assert_eq!(restored.state().entry_point, idx.state().entry_point);
    assert_eq!(restored.state().max_layer, idx.state().max_layer);
    assert_eq!(restored.state().next_node_id, idx.state().next_node_id);
    assert_bidirectional(&restored);
    let results = restored.search(&[7.0, 1.0], 2).unwrap();
    assert_eq!(results[0].0, 7);
}

#[test]
fn node_ids_are_never_reused_across_restores() {
    let cfg = HnswConfig {
        dim: 2,
        ..Default::default()
    };
    let mut idx: VecDex<u32, L2> = VecDex::new(cfg).unwrap();
    for i in 0..6u32 {
        idx.insert(&i, &[i as f32, 0.0]).unwrap();
    }
    let next_before = idx.state().next_node_id;
    idx.remove(&5).unwrap();

    let bytes = postcard::to_allocvec(&idx).unwrap();
    let mut restored: VecDex<u32, L2> = postcard::from_bytes(&bytes).unwrap();
    assert_eq!(restored.state().next_node_id, next_before);

    restored.insert(&100, &[100.0, 0.0]).unwrap();
    assert!(restored.state().next_node_id > next_before);
}

// =========================================================================
// VecDexDyn — runtime metric selection
// =========================================================================

#[test]
fn dyn_metric_semantics_match_static() {
    let cfg = || HnswConfig {
        dim: 3,
        ..Default::default()
    };

    // L2: nearest by squared euclidean distance.
    let mut idx = VecDexDyn::<String>::new_with_metric(MetricKind::L2, cfg()).unwrap();
    assert_eq!(idx.metric(), MetricKind::L2);
    idx.insert(&"near".into(), &[1.0, 0.0, 0.0]).unwrap();
    idx.insert(&"far".into(), &[3.0, 0.0, 0.0]).unwrap();
    let r = idx.search(&[0.0, 0.0, 0.0], 2).unwrap();
    assert_eq!(r[0].0, "near");
    assert_eq!(r[0].1, 1.0);
    assert_eq!(r[1].1, 9.0);

    // Cosine: alignment beats magnitude.
    let mut idx =
        VecDexDyn::<String>::new_with_metric(MetricKind::Cosine, cfg()).unwrap();
    assert_eq!(idx.metric(), MetricKind::Cosine);
    idx.insert(&"aligned".into(), &[5.0, 0.0, 0.0]).unwrap();
    idx.insert(&"orthogonal".into(), &[0.0, 1.0, 0.0]).unwrap();
    let r = idx.search(&[1.0, 0.0, 0.0], 2).unwrap();
    assert_eq!(r[0].0, "aligned");
    assert!(r[0].1.abs() < 1e-6);

    // InnerProduct: larger dot product ranks first.
    let mut idx =
        VecDexDyn::<String>::new_with_metric(MetricKind::InnerProduct, cfg()).unwrap();
    assert_eq!(idx.metric(), MetricKind::InnerProduct);
    idx.insert(&"big".into(), &[5.0, 0.0, 0.0]).unwrap();
    idx.insert(&"small".into(), &[1.0, 0.0, 0.0]).unwrap();
    let r = idx.search(&[1.0, 0.0, 0.0], 2).unwrap();
    assert_eq!(r[0].0, "big");
    assert_eq!(r[0].1, -5.0);
}

#[test]
fn dyn_full_api_delegation() {
    let cfg = HnswConfig {
        dim: 2,
        ..Default::default()
    };
    let mut idx: VecDexDyn<u32> =
        VecDexDyn::new_with_metric(MetricKind::L2, cfg).unwrap();
    assert!(idx.is_empty());

    idx.insert_batch(&[
        (1, vec![1.0, 0.0]),
        (2, vec![2.0, 0.0]),
        (3, vec![3.0, 0.0]),
    ])
    .unwrap();
    assert_eq!(idx.len(), 3);
    assert!(idx.contains_key(&2));
    assert_eq!(idx.get(&2).unwrap(), vec![2.0, 0.0]);
    assert_eq!(idx.keys().collect::<HashSet<_>>(), HashSet::from([1, 2, 3]));
    assert_eq!(idx.iter().count(), 3);

    // Dimension mismatch surfaces through the dispatch layer.
    assert!(idx.insert(&9, &[1.0]).is_err());
    assert!(idx.search(&[1.0], 1).is_err());

    idx.set_ef_search(64).unwrap();
    assert_eq!(idx.search_ef(&[1.0, 0.0], 1, 32).unwrap()[0].0, 1);
    let filtered = idx.search_with_filter(&[1.0, 0.0], 3, |k| *k != 1).unwrap();
    assert!(filtered.iter().all(|(k, _)| *k != 1));
    let filtered = idx
        .search_ef_with_filter(&[1.0, 0.0], 3, 32, |k| *k == 3)
        .unwrap();
    assert_eq!(filtered[0].0, 3);

    assert!(idx.remove(&3).unwrap());
    assert!(!idx.remove(&3).unwrap());
    assert_eq!(idx.len(), 2);

    idx.compact().unwrap();
    assert_eq!(idx.search(&[1.0, 0.0], 1).unwrap()[0].0, 1);

    idx.clear().unwrap();
    assert!(idx.is_empty());
    idx.insert(&7, &[7.0, 0.0]).unwrap();
    assert_eq!(idx.len(), 1);
}

#[test]
fn dyn_save_meta_restores_metric() {
    let cfg = HnswConfig {
        dim: 2,
        ..Default::default()
    };
    let mut idx: VecDexDyn<u32> =
        VecDexDyn::new_with_metric(MetricKind::InnerProduct, cfg).unwrap();
    idx.insert(&1, &[1.0, 2.0]).unwrap();
    idx.insert(&2, &[3.0, 4.0]).unwrap();
    let id = idx.save_meta().unwrap();
    drop(idx);

    // The metric survives the round-trip without being re-stated.
    let restored: VecDexDyn<u32> = VecDexDyn::from_meta(id).unwrap();
    assert_eq!(restored.metric(), MetricKind::InnerProduct);
    assert_eq!(restored.len(), 2);
    assert_eq!(restored.search(&[1.0, 1.0], 1).unwrap()[0].0, 2);

    // The formats are deliberately distinct: dyn metas do not load as
    // static handles (any metric), nor under another key type.
    assert!(VecDex::<u32, InnerProduct>::from_meta(id).is_err());
    assert!(VecDex::<u32, L2>::from_meta(id).is_err());
    assert!(VecDexDyn::<String>::from_meta(id).is_err());
}

#[test]
fn dyn_rejects_static_meta() {
    let cfg = HnswConfig {
        dim: 2,
        ..Default::default()
    };
    let mut idx: VecDex<u32, L2> = VecDex::new(cfg).unwrap();
    idx.insert(&1, &[1.0, 2.0]).unwrap();
    let id = idx.save_meta().unwrap();

    // A static VecDex meta must not silently load as VecDexDyn.
    assert!(VecDexDyn::<u32>::from_meta(id).is_err());
}

#[test]
fn dyn_wire_tags_are_frozen() {
    // The metric discriminator in the handle and schema is part of the wire format.
    let cfg = || HnswConfig {
        dim: 2,
        ..Default::default()
    };
    for (metric, tag) in [
        (MetricKind::L2, 0u8),
        (MetricKind::Cosine, 1),
        (MetricKind::InnerProduct, 2),
    ] {
        let idx = VecDexDyn::<u32>::new_with_metric(metric, cfg()).unwrap();
        let bytes = postcard::to_allocvec(&idx).unwrap();
        assert_eq!(postcard::to_allocvec(&metric).unwrap(), [tag]);
        let restored: VecDexDyn<u32> = postcard::from_bytes(&bytes).unwrap();
        assert_eq!(restored.metric(), metric);
    }
}

#[test]
fn metric_kind_rejects_unknown_wire_tags() {
    for (tag, metric) in [
        (0u8, MetricKind::L2),
        (1, MetricKind::Cosine),
        (2, MetricKind::InnerProduct),
    ] {
        assert_eq!(postcard::to_allocvec(&metric).unwrap(), [tag]);
        assert_eq!(postcard::from_bytes::<MetricKind>(&[tag]).unwrap(), metric);
    }
    for tag in [3u8, 0x7f, 0xff] {
        assert!(
            postcard::from_bytes::<MetricKind>(&[tag]).is_err(),
            "unknown metric tag {tag} must be rejected"
        );
    }
}

#[test]
fn metric_kind_round_trips_through_self_describing_formats() {
    // The serializer emits variant names, so a self-describing format must
    // accept those same names back; only postcard uses the numeric tags.
    for (metric, name) in [
        (MetricKind::L2, "\"L2\""),
        (MetricKind::Cosine, "\"Cosine\""),
        (MetricKind::InnerProduct, "\"InnerProduct\""),
    ] {
        let json = serde_json::to_string(&metric).unwrap();
        assert_eq!(json, name);
        assert_eq!(serde_json::from_str::<MetricKind>(&json).unwrap(), metric);
    }
}

#[test]
fn metric_kind_decodes_identifier_only_enum_access() {
    use serde::{
        Deserialize,
        de::{self, DeserializeSeed, Deserializer, EnumAccess, VariantAccess, Visitor},
    };

    // The crate's `Result` alias has one parameter; serde traits return
    // two-parameter results.
    type Result<T, E> = std::result::Result<T, E>;

    // Non-self-describing formats may supply only a variant identifier to
    // `EnumAccess::variant_seed` and reject `deserialize_any`. The derived
    // enum implementation calls `deserialize_identifier`, so accepting the
    // numeric tag must not depend on self-describing access.
    struct IdentifierOnly(u32);
    impl<'de> Deserializer<'de> for IdentifierOnly {
        type Error = de::value::Error;
        fn deserialize_any<V: Visitor<'de>>(
            self,
            _visitor: V,
        ) -> Result<V::Value, Self::Error> {
            Err(de::Error::custom("deserialize_any unsupported"))
        }
        fn deserialize_identifier<V: Visitor<'de>>(
            self,
            visitor: V,
        ) -> Result<V::Value, Self::Error> {
            visitor.visit_u32(self.0)
        }
        serde::forward_to_deserialize_any! {
            bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str
            string bytes byte_buf option unit unit_struct newtype_struct seq
            tuple tuple_struct map struct enum ignored_any
        }
    }
    struct UnitVariant;
    impl<'de> VariantAccess<'de> for UnitVariant {
        type Error = de::value::Error;
        fn unit_variant(self) -> Result<(), Self::Error> {
            Ok(())
        }
        fn newtype_variant_seed<T: DeserializeSeed<'de>>(
            self,
            _seed: T,
        ) -> Result<T::Value, Self::Error> {
            Err(de::Error::custom("unexpected metric payload"))
        }
        fn tuple_variant<V: Visitor<'de>>(
            self,
            _len: usize,
            _visitor: V,
        ) -> Result<V::Value, Self::Error> {
            Err(de::Error::custom("unexpected metric payload"))
        }
        fn struct_variant<V: Visitor<'de>>(
            self,
            _fields: &'static [&'static str],
            _visitor: V,
        ) -> Result<V::Value, Self::Error> {
            Err(de::Error::custom("unexpected metric payload"))
        }
    }
    struct EnumIdentifier(u32);
    impl<'de> EnumAccess<'de> for EnumIdentifier {
        type Error = de::value::Error;
        type Variant = UnitVariant;
        fn variant_seed<V: DeserializeSeed<'de>>(
            self,
            seed: V,
        ) -> Result<(V::Value, Self::Variant), Self::Error> {
            Ok((seed.deserialize(IdentifierOnly(self.0))?, UnitVariant))
        }
    }
    struct MetricKindDecoder(u32);
    impl<'de> Deserializer<'de> for MetricKindDecoder {
        type Error = de::value::Error;
        fn deserialize_any<V: Visitor<'de>>(
            self,
            _visitor: V,
        ) -> Result<V::Value, Self::Error> {
            Err(de::Error::custom("deserialize_any unsupported"))
        }
        fn deserialize_enum<V: Visitor<'de>>(
            self,
            _name: &'static str,
            _variants: &'static [&'static str],
            visitor: V,
        ) -> Result<V::Value, Self::Error> {
            visitor.visit_enum(EnumIdentifier(self.0))
        }
        serde::forward_to_deserialize_any! {
            bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str
            string bytes byte_buf option unit unit_struct newtype_struct seq
            tuple tuple_struct map struct identifier ignored_any
        }
    }

    for (tag, metric) in [
        (0, MetricKind::L2),
        (1, MetricKind::Cosine),
        (2, MetricKind::InnerProduct),
    ] {
        assert_eq!(
            MetricKind::deserialize(MetricKindDecoder(tag)).unwrap(),
            metric
        );
    }
    assert!(MetricKind::deserialize(MetricKindDecoder(3)).is_err());
}

#[test]
fn schema_rows_with_a_matching_binding_are_still_validated() {
    let cfg = HnswConfig {
        dim: 2,
        ..Default::default()
    };
    let mut idx = VecDexDyn::<u32>::new_with_metric(MetricKind::Cosine, cfg).unwrap();
    let schema = idx.schema().unwrap();
    // The metric parameters end the row; Cosine is the single tag byte 1.
    assert_eq!(schema.last(), Some(&1));
    let binding = rebind_schema(&mut idx, &schema);
    assert!(VecDexDyn::<u32>::validate_store(&idx.store, &binding).is_ok());

    // An out-of-range tag, e.g. from a newer version with more metrics, is
    // refused instead of being decoded as an existing variant.
    let mut unknown = schema.clone();
    *unknown.last_mut().unwrap() = 9;
    let binding = rebind_schema(&mut idx, &unknown);
    assert!(matches!(
        VecDexDyn::<u32>::validate_store(&idx.store, &binding),
        Err(VsdbError::Encoding(_))
    ));

    let mut trailing = schema;
    trailing.push(0);
    let binding = rebind_schema(&mut idx, &trailing);
    assert!(matches!(
        VecDexDyn::<u32>::validate_store(&idx.store, &binding),
        Err(VsdbError::Corrupt { detail }) if detail.contains("trailing")
    ));
}

#[test]
fn dyn_f64_end_to_end() {
    let cfg = HnswConfig {
        dim: 3,
        ..Default::default()
    };
    // Cosine on f64 exercises the norm computations through the
    // dispatch layer with the non-default scalar.
    let mut idx: VecDexDyn<String, f64> =
        VecDexDyn::new_with_metric(MetricKind::Cosine, cfg).unwrap();
    idx.insert(&"aligned".into(), &[10.0_f64, 0.0, 0.0])
        .unwrap();
    idx.insert(&"orthogonal".into(), &[0.0_f64, 3.0, 0.0])
        .unwrap();
    idx.insert(&"diagonal".into(), &[1.0_f64, 1.0, 0.0])
        .unwrap();

    let r = idx.search(&[1.0_f64, 0.0, 0.0], 3).unwrap();
    assert_eq!(r.len(), 3);
    assert_eq!(r[0].0, "aligned");
    assert!(r[0].1.abs() < 1e-12);

    let id = idx.save_meta().unwrap();
    drop(idx);

    let restored: VecDexDyn<String, f64> = VecDexDyn::from_meta(id).unwrap();
    assert_eq!(restored.metric(), MetricKind::Cosine);
    assert_eq!(restored.len(), 3);
    assert_eq!(
        restored.get(&"diagonal".into()).unwrap(),
        vec![1.0, 1.0, 0.0]
    );
    assert_eq!(
        restored.search(&[0.0_f64, 1.0, 0.0], 1).unwrap()[0].0,
        "orthogonal"
    );

    // The scalar width is part of the typed-handle tag: an f64 dyn
    // meta must not load under f32, nor as any static handle.
    assert!(VecDexDyn::<String>::from_meta(id).is_err());
    assert!(VecDex::<String, Cosine, f64>::from_meta(id).is_err());
}

#[test]
fn filtered_search_keeps_recall_under_selective_filters() {
    let dim = 8;
    let cfg = HnswConfig {
        dim,
        ..Default::default()
    };
    let mut idx: VecDex<u64, L2> = VecDex::new(cfg).unwrap();

    // 1% of keys pass the filter.
    let n = 1500u64;
    let vecs: Vec<(u64, Vec<f32>)> = (0..n)
        .map(|i| (i, (0..dim).map(|_| rand::random::<f32>()).collect()))
        .collect();
    idx.insert_batch(&vecs).unwrap();
    let passes = |k: &u64| k.is_multiple_of(100);

    let k = 10;
    let queries = 5;
    let mut total_recall = 0.0f64;
    for _ in 0..queries {
        let query: Vec<f32> = (0..dim).map(|_| rand::random::<f32>()).collect();
        let mut gt: Vec<(f32, u64)> = vecs
            .iter()
            .filter(|(key, _)| passes(key))
            .map(|(key, v)| (L2.distance(&query, v), *key))
            .collect();
        gt.sort_by(|a, b| a.0.total_cmp(&b.0));
        let gt: HashSet<u64> = gt.iter().take(k).map(|&(_, key)| key).collect();

        let results = idx.search_with_filter(&query, k, passes).unwrap();
        assert_eq!(
            results.len(),
            k,
            "selective filter truncated the result set"
        );
        assert!(results.iter().all(|(key, _)| passes(key)));
        let found: HashSet<u64> = results.iter().map(|(key, _)| *key).collect();
        total_recall += gt.intersection(&found).count() as f64 / k as f64;
    }
    let avg_recall = total_recall / queries as f64;
    assert!(
        avg_recall >= 0.8,
        "filtered recall@{k} = {avg_recall:.2}, expected >= 0.8"
    );
}

fn insert_at_layer<D: DistanceMetric<f32>>(
    idx: &mut VecDex<u64, D>,
    id: u64,
    vector: &[f32],
    layer: u8,
) {
    let mut txn: Txn<'_, f32> = Txn::new(&idx.store, idx.state(), idx.config.dim);
    txn.put_vec(id, vector);
    txn.rows.put(
        user_key(&KeyEnDe::encode_key(&id)),
        id.to_le_bytes().to_vec(),
    );
    txn.rows
        .put(node_key(TAG_NODE2KEY, id).to_vec(), encode_value(&id));
    txn.rows
        .put(node_key(TAG_INFO, id).to_vec(), encode_value(&layer));
    txn.state.next_node_id = id + 1;
    txn.state.node_count += 1;
    VecDex::<u64, D>::link_node(&idx.metric, &mut txn, &idx.config, id, vector, layer)
        .unwrap();
    let rows = txn.finish();
    rows.commit(&mut idx.store).unwrap();
}

#[test]
fn exhaustive_search_restarts_disconnected_components() {
    let cfg = HnswConfig {
        dim: 2,
        m: 2,
        m_max0: 2,
        ef_construction: 20,
        ef_search: 20,
    };
    let mut idx: VecDex<u64, L2> = VecDex::new(cfg).unwrap();
    for (id, vec) in [
        [80145., 73111.],
        [55528., 77346.],
        [80934., 2584.],
        [67147., 58415.],
    ]
    .iter()
    .enumerate()
    {
        insert_at_layer(&mut idx, id as u64, vec, 0);
    }
    let mut visited = HashSet::new();
    let mut todo = vec![idx.state().entry_point.unwrap()];
    while let Some(id) = todo.pop() {
        if visited.insert(id) {
            todo.extend(hnsw::get_neighbors(&idx.store, 0, id).unwrap());
        }
    }
    assert_eq!(
        visited.len(),
        3,
        "the stored base graph must reproduce the split"
    );
    assert_eq!(idx.search_ef(&[50000., 50000.], 4, 4).unwrap().len(), 4);
    assert_eq!(
        idx.search_ef_with_filter(&[50000., 50000.], 4, 4, |_| true)
            .unwrap()
            .len(),
        4
    );
    assert_eq!(
        idx.search_ef_with_filter(&[50000., 50000.], 1, 4, |key| *key == 2)
            .unwrap()[0]
            .0,
        2
    );
    assert_eq!(idx.search(&[50000., 50000.], 4).unwrap().len(), 4);
    // Finite inputs can overflow L2 arithmetic; tied infinite distances
    // must not stop exhaustive traversal before every node is reached.
    assert_eq!(idx.search_ef(&[f32::MAX; 2], 4, 4).unwrap().len(), 4);
}

#[test]
fn low_degree_search_reaches_all_live_nodes_after_mutations() {
    for seed in 0..8u64 {
        let cfg = HnswConfig {
            dim: 2,
            m: 2,
            m_max0: 2,
            ef_construction: 20,
            ef_search: 20,
        };
        let mut idx: VecDex<u64, L2> = VecDex::new(cfg).unwrap();
        let mut x = seed + 1;
        for id in 0..160u64 {
            x = x.wrapping_mul(6364136223846793005).wrapping_add(1);
            let v0 = (x >> 40) as f32;
            x = x.wrapping_mul(6364136223846793005).wrapping_add(1);
            let v1 = (x >> 40) as f32;
            insert_at_layer(&mut idx, id, &[v0, v1], (x.trailing_zeros() as u8).min(8));
        }
        let query = [5000000., 5000000.];
        assert_eq!(idx.search_ef(&query, 160, 160).unwrap().len(), 160);
        let bytes = postcard::to_allocvec(&idx).unwrap();
        drop(idx);
        let mut idx: VecDex<u64, L2> = postcard::from_bytes(&bytes).unwrap();
        for id in (0..160).step_by(3) {
            idx.remove(&id).unwrap();
        }
        let count = idx.len() as usize;
        assert_eq!(idx.search_ef(&query, count, count).unwrap().len(), count);
        idx.insert_batch(&[
            (1000, vec![1., 1.]),
            (1001, vec![2., 2.]),
            (1, vec![3., 3.]),
        ])
        .unwrap();
        let count = idx.len() as usize;
        assert_eq!(idx.search_ef(&query, count, count).unwrap().len(), count);
        let filtered = idx
            .search_ef_with_filter(&query, count, count, |k| k % 2 == 0)
            .unwrap();
        assert_eq!(filtered.len(), idx.keys().filter(|k| k % 2 == 0).count());
        idx.compact().unwrap();
        assert_eq!(idx.search_ef(&query, count, count).unwrap().len(), count);
    }
}

#[test]
fn component_restarts_respect_filtered_visit_cap() {
    let cfg = HnswConfig {
        dim: 1,
        m: 2,
        m_max0: 2,
        ef_construction: 20,
        ef_search: 8,
    };
    let mut idx: VecDex<u64, L2> = VecDex::new(cfg).unwrap();
    let mut txn: Txn<'_, f32> = Txn::new(&idx.store, idx.state(), idx.config.dim);
    let n = 4200u64;
    for id in 0..n {
        txn.put_vec(id, &[id as f32]);
        txn.rows.put(
            user_key(&KeyEnDe::encode_key(&id)),
            id.to_le_bytes().to_vec(),
        );
        txn.rows
            .put(node_key(TAG_NODE2KEY, id).to_vec(), encode_value(&id));
        txn.rows
            .put(node_key(TAG_INFO, id).to_vec(), encode_value(&0u8));
    }
    txn.state.next_node_id = n;
    txn.state.node_count = n;
    txn.state.entry_point = Some(0);
    txn.state.max_layer = 0;
    let rows = txn.finish();
    rows.commit(&mut idx.store).unwrap();
    let calls = std::cell::Cell::new(0);
    let found = idx
        .search_with_filter(&[0.], 8, |_| {
            calls.set(calls.get() + 1);
            false
        })
        .unwrap();
    assert!(found.is_empty());
    assert_eq!(calls.get(), hnsw::filter_visit_cap(8));
}

#[test]
fn shared_handles_keep_ids_and_snapshot_queries_coherent() {
    let mut index = VecDexL2::<u32>::new(HnswConfig {
        dim: 2,
        ..Default::default()
    })
    .unwrap();
    let mut alias = VecDexL2::<u32>::from_meta(index.save_meta().unwrap()).unwrap();
    index.insert(&1, &[1.0, 2.0]).unwrap();
    alias.insert(&2, &[3.0, 4.0]).unwrap();
    assert_eq!(index.len(), 2);
    let old_id =
        decode_node_id(&index.store.get(user_key(&1u32.encode_key())).unwrap()).unwrap();
    let reader = index.reader();
    let view = reader.read_view();
    let pairs = index.iter();
    alias.clear().unwrap();
    alias.insert(&3, &[9.0, 8.0]).unwrap();
    alias.compact().unwrap();
    assert_eq!(index.get(&1), None);
    assert!(index.store.get(node_key(TAG_VEC, old_id)).is_none());
    assert_eq!(pairs.count(), 2);
    assert_eq!(view.get(&1), Some(vec![1.0, 2.0]));
    assert_eq!(view.search(&[1.0, 2.0], 1).unwrap()[0], (1, 0.0));
    assert_eq!(index.search(&[9.0, 8.0], 1).unwrap(), vec![(3, 0.0)]);
    let clone = index.clone();
    alias.clear().unwrap();
    assert_ne!(index.instance_id(), clone.instance_id());
    assert_eq!(clone.get(&3), Some(vec![9.0, 8.0]));
}

#[test]
fn schema_checks_parameterized_metric_at_open() {
    #[derive(Clone, Default, Serialize, Deserialize)]
    struct Weighted(f32);
    impl DistanceMetric for Weighted {
        fn distance(&self, a: &[f32], b: &[f32]) -> f32 {
            self.0 * L2.distance(a, b)
        }
    }
    let mut index = VecDex::<u32, Weighted>::new_with_metric(
        Weighted(3.),
        HnswConfig {
            dim: 1,
            ..Default::default()
        },
    )
    .unwrap();
    index.insert(&1, &[2.]).unwrap();
    let bytes = postcard::to_allocvec(&index).unwrap();
    assert_eq!(
        postcard::from_bytes::<VecDex<u32, Weighted>>(&bytes)
            .unwrap()
            .search(&[1.], 1)
            .unwrap(),
        [(1, 3.)]
    );
    let frame: &[u8] = postcard::from_bytes(&bytes).unwrap();
    assert_eq!(&frame[..8], b"VSTYPE04");
    assert_eq!(frame.len(), 36 + 9);
    assert_eq!(frame[36], 2);
    // A handle whose binding reflects different metric parameters must be
    // rejected against the stored schema row at open.
    index.binding = schema_binding(
        &VecDex::<u32, Weighted>::schema_bytes(&index.config, &Weighted(2.)).unwrap(),
    );
    let wrong = postcard::to_allocvec(&index).unwrap();
    assert!(postcard::from_bytes::<VecDex<u32, Weighted>>(&wrong).is_err());
}

#[test]
fn insert_batch_cross_chunk_cache_evicts_overwrites_and_preserves_recall() {
    let dim = 8;
    let cfg = HnswConfig {
        dim,
        m: 8,
        m_max0: 16,
        ef_construction: 64,
        ef_search: 64,
    };
    let mut idx = VecDex::<u64, L2>::new(cfg).unwrap();

    // First batch spans >3 chunks (200 > 3 * 64) to exercise cross-chunk vec_cache handoff.
    let batch1: Vec<(u64, Vec<f32>)> = (0..200u64)
        .map(|i| {
            let v: Vec<f32> = (0..dim).map(|d| (i as f32) * 10.0 + d as f32).collect();
            (i, v)
        })
        .collect();
    idx.insert_batch(&batch1).unwrap();
    assert_bidirectional(&idx);

    // Second batch overwrites keys across multiple chunks and adds new keys across chunks.
    let mut batch2: Vec<(u64, Vec<f32>)> = (0..150u64)
        .map(|i| {
            let key = if i < 80 { i * 2 } else { 200 + i };
            let v: Vec<f32> =
                (0..dim).map(|d| -((key as f32) * 5.0 + d as f32)).collect();
            (key, v)
        })
        .collect();
    // Duplicate key across chunks: last occurrence must win.
    batch2.push((0, vec![9999.0; dim]));
    idx.insert_batch(&batch2).unwrap();

    assert_bidirectional(&idx);
    assert_eq!(idx.get(&0).unwrap(), vec![9999.0; dim]);
    let hit = idx.search(&vec![9999.0; dim], 1).unwrap();
    assert_eq!(hit[0].0, 0);
}

#[test]
fn raw_filter_and_read_view_filters_skip_rejected_key_decodes() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    static KEY_DECODES: AtomicUsize = AtomicUsize::new(0);

    #[derive(Clone, Debug, PartialEq, Eq)]
    struct TaggedKey {
        tenant: u8,
        id: u64,
    }

    impl KeyEnDe for TaggedKey {
        fn encode_key_into(&self, dst: &mut Vec<u8>) -> Result<()> {
            dst.push(self.tenant);
            dst.extend_from_slice(&self.id.to_be_bytes());
            Ok(())
        }

        fn decode_key(bytes: &[u8]) -> Result<Self> {
            KEY_DECODES.fetch_add(1, Ordering::Relaxed);
            if bytes.len() != 9 {
                return Err(VsdbError::Decode {
                    detail: "invalid TaggedKey length".into(),
                });
            }
            Ok(Self {
                tenant: bytes[0],
                id: u64::from_be_bytes(bytes[1..9].try_into().unwrap()),
            })
        }
    }

    let cfg = HnswConfig {
        dim: 4,
        m: 8,
        m_max0: 16,
        ef_construction: 64,
        ef_search: 32,
    };
    let mut idx = VecDex::<TaggedKey, L2>::new(cfg).unwrap();
    let items: Vec<(TaggedKey, Vec<f32>)> = (0..300u64)
        .map(|i| {
            let tenant = (i % 20) as u8;
            let key = TaggedKey { tenant, id: i };
            let v = vec![i as f32, (i % 7) as f32, (i % 13) as f32, 1.0];
            (key, v)
        })
        .collect();
    idx.insert_batch(&items).unwrap();

    let query = [120.0f32, 1.0, 3.0, 1.0];
    let k = 5;

    KEY_DECODES.store(0, Ordering::Relaxed);
    let typed = idx
        .search_with_filter(&query, k, |key| key.tenant == 3)
        .unwrap();
    let typed_decodes = KEY_DECODES.load(Ordering::Relaxed);
    assert_eq!(typed.len(), k);
    assert!(typed_decodes > k);

    KEY_DECODES.store(0, Ordering::Relaxed);
    let raw = idx
        .search_with_raw_filter(&query, k, |bytes| bytes.first() == Some(&3))
        .unwrap();
    let raw_decodes = KEY_DECODES.load(Ordering::Relaxed);
    assert_eq!(raw, typed);
    assert_eq!(raw_decodes, k);

    // Hold a detached reader's read view across a writer mutation and verify
    // both typed and raw view filters observe the frozen snapshot state.
    let reader = idx.reader();
    let view = reader.read_view();
    idx.remove(&typed[0].0).unwrap();

    assert_eq!(
        view.search_with_filter(&query, k, |key| key.tenant == 3)
            .unwrap(),
        typed
    );
    KEY_DECODES.store(0, Ordering::Relaxed);
    assert_eq!(
        view.search_with_raw_filter(&query, k, |bytes| bytes.first() == Some(&3))
            .unwrap(),
        typed
    );
    assert_eq!(KEY_DECODES.load(Ordering::Relaxed), k);
    assert_eq!(
        view.search_ef_with_filter(&query, k, 48, |key| key.tenant == 3)
            .unwrap(),
        view.search_ef_with_raw_filter(&query, k, 48, |bytes| bytes.first() == Some(&3))
            .unwrap()
    );
    assert_eq!(
        idx.search_ef_with_filter(&query, k, 48, |key| key.tenant == 3)
            .unwrap(),
        idx.search_ef_with_raw_filter(&query, k, 48, |bytes| bytes.first() == Some(&3))
            .unwrap()
    );
}

#[test]
fn compact_rejects_incomplete_mappings_without_wiping_data() {
    for damage in [
        "missing reverse",
        "extra forward",
        "swapped forward",
        "bad vector",
    ] {
        let mut index = VecDexL2::<u32>::new(HnswConfig {
            dim: 2,
            ..Default::default()
        })
        .unwrap();
        index.insert(&10, &[1., 2.]).unwrap();
        index.insert(&11, &[3., 4.]).unwrap();
        let key = user_key(&10u32.encode_key());
        let id = decode_node_id(&index.store.get(&key).unwrap()).unwrap();
        match damage {
            "missing reverse" => index.store.remove(node_key(TAG_NODE2KEY, id)),
            "extra forward" => index
                .store
                .insert(user_key(&12u32.encode_key()), id.to_le_bytes()),
            "swapped forward" => index
                .store
                .insert(user_key(&11u32.encode_key()), id.to_le_bytes()),
            _ => index.store.insert(node_key(TAG_VEC, id), [1]),
        }
        let before: Vec<_> = index.store.iter().collect();
        assert!(
            matches!(index.compact(), Err(VsdbError::Corrupt { .. })),
            "{damage}"
        );
        assert_eq!(index.store.iter().collect::<Vec<_>>(), before);
        if damage == "missing reverse" {
            assert_eq!(index.get(&10), Some(vec![1., 2.]));
        }
    }
}

#[test]
fn snapshot_scores_keep_filter_and_distance_order_and_skip_missing_rows() {
    thread_local! {
        static EVENTS: RefCell<Vec<(char, u64)>> = const { RefCell::new(Vec::new()) };
    }
    #[derive(Clone, Default, serde::Serialize, serde::Deserialize)]
    struct TraceDistance;
    impl DistanceMetric<f32> for TraceDistance {
        fn distance(&self, _: &[f32], vector: &[f32]) -> f32 {
            EVENTS.with_borrow_mut(|events| events.push(('d', vector[1] as u64)));
            vector[0]
        }
    }
    fn query(view: &MapxRawReadView<'_>) -> Vec<(u64, f32)> {
        let filter = |key: &u64| {
            EVENTS.with_borrow_mut(|events| events.push(('f', *key)));
            key.is_multiple_of(2)
        };
        Search {
            view,
            query: &[0., 0.],
            k: 12,
            ef: Some(60),
            filter: Some(Filter::Typed(&filter)),
        }
        .run(&TraceDistance)
        .unwrap()
    }

    let cfg = HnswConfig {
        dim: 2,
        m: 2,
        m_max0: 100,
        ef_search: 60,
        ef_construction: 8,
    };
    let mut idx: VecDex<u64, L2> = VecDex::new(cfg).unwrap();
    for id in 0..70 {
        insert_at_layer(&mut idx, id, &[(id % 8) as f32, id as f32], 0);
    }
    insert_at_layer(&mut idx, 70, &[0., 70.], 0);
    assert!(idx.remove(&70).unwrap());
    let mut txn = Txn::<f32>::new(&idx.store, idx.state(), idx.config.dim);
    let mut neighbors = vec![0, 70, 41];
    neighbors.extend((1..70).rev());
    txn.set_neighbors(0, 0, &neighbors);
    txn.state.entry_point = Some(0);
    txn.finish().commit(&mut idx.store).unwrap();

    let reader = idx.reader();
    let old = reader.read_view();
    let scalar = query(&old.raw);
    let reference = EVENTS.with_borrow_mut(std::mem::take);
    assert!(reference.contains(&('d', 69)));
    assert_eq!(reference.iter().filter(|e| **e == ('d', 41)).count(), 1);
    assert!(
        reference
            .windows(2)
            .any(|events| events[0].0 == 'f' && events[1].0 == 'd')
    );
    idx.remove(&4).unwrap();
    assert_eq!(query(&old.raw), scalar);
    assert_eq!(EVENTS.with_borrow_mut(std::mem::take), reference);
    let new = reader.read_view();
    assert!(query(&new.raw).iter().all(|(id, _)| *id != 4));
}

#[test]
fn search_reports_a_malformed_stored_vector() {
    let mut idx: VecDex<u64, L2> = VecDex::new(HnswConfig {
        dim: 2,
        ..Default::default()
    })
    .unwrap();
    insert_at_layer(&mut idx, 0, &[0., 0.], 0);
    insert_at_layer(&mut idx, 1, &[1., 1.], 0);
    idx.store.insert(node_key(TAG_VEC, 1), [0; 3]);
    assert!(matches!(
        idx.search(&[0., 0.], 2),
        Err(VsdbError::Corrupt { .. })
    ));
}

#[test]
fn mutations_reject_wrong_stored_dimensions_before_publication() {
    for raw in [vec![0; 7], vec![0; 4], vec![0; 12]] {
        let mut idx: VecDex<u64, L2> = VecDex::new(HnswConfig {
            dim: 2,
            ..Default::default()
        })
        .unwrap();
        insert_at_layer(&mut idx, 0, &[0., 0.], 0);
        idx.store.insert(node_key(TAG_VEC, 0), raw);
        let before = idx.store.iter().collect::<Vec<_>>();
        assert!(matches!(
            idx.insert(&1, &[1., 1.]),
            Err(VsdbError::Corrupt { .. })
        ));
        assert!(matches!(
            idx.insert_batch(&[(1, vec![1., 1.])]),
            Err(VsdbError::Corrupt { .. })
        ));
        assert!(matches!(idx.compact(), Err(VsdbError::Corrupt { .. })));
        assert_eq!(idx.store.iter().collect::<Vec<_>>(), before);
    }
}

#[test]
fn insert_rejects_a_missing_entry_point_vector_before_publication() {
    let mut idx: VecDex<u64, L2> = VecDex::new(HnswConfig {
        dim: 2,
        ..Default::default()
    })
    .unwrap();
    insert_at_layer(&mut idx, 0, &[0.0, 0.0], 0);
    assert_eq!(idx.state().entry_point, Some(0));

    // The state row still names node 0, but its vector row is gone. Linking
    // the next node through that entry cannot produce a usable graph.
    idx.store.remove(node_key(TAG_VEC, 0));
    let before = idx.store.iter().collect::<Vec<_>>();

    assert!(matches!(
        idx.insert(&1, &[1.0, 1.0]),
        Err(VsdbError::Corrupt { .. })
    ));
    assert_eq!(idx.store.iter().collect::<Vec<_>>(), before);
}

#[test]
fn pruning_and_entry_repair_propagate_stored_dimension_errors() {
    let mut idx: VecDex<u64, L2> = VecDex::new(HnswConfig {
        dim: 2,
        ..Default::default()
    })
    .unwrap();
    for id in 0..3 {
        insert_at_layer(&mut idx, id, &[id as f32, 0.], 0);
    }
    idx.store.insert(node_key(TAG_VEC, 1), [0; 12]);
    idx.store.insert(adj_key(0, 0), encode_neighbors(&[1, 2]));
    let mut txn = Txn::<f32>::new(&idx.store, idx.state(), idx.config.dim);
    assert!(matches!(
        txn.prune_and_detach(&L2, 0, 0, 1, None),
        Err(VsdbError::Corrupt { .. })
    ));
    for id in 0..3 {
        idx.store.remove(adj_key(0, id));
    }
    let before = idx.store.iter().collect::<Vec<_>>();
    assert!(matches!(idx.remove(&0), Err(VsdbError::Corrupt { .. })));
    assert_eq!(idx.store.iter().collect::<Vec<_>>(), before);
}

#[test]
fn searches_reject_corrupt_result_keys_adjacency_and_fallback_keys() {
    let mut idx: VecDex<u64, L2> = VecDex::new(HnswConfig {
        dim: 2,
        ..Default::default()
    })
    .unwrap();
    insert_at_layer(&mut idx, 0, &[0., 0.], 0);
    let assert_corrupt = |idx: &VecDex<u64, L2>, k: usize| {
        assert!(matches!(
            idx.search(&[0., 0.], k),
            Err(VsdbError::Corrupt { .. })
        ));
    };

    let mapping = node_key(TAG_NODE2KEY, 0);
    let original = idx.store.get(mapping).unwrap();
    idx.store.insert(mapping, [0x80]);
    assert_corrupt(&idx, 1);
    assert!(matches!(
        idx.search_with_filter(&[0., 0.], 1, |_| true),
        Err(VsdbError::Corrupt { .. })
    ));
    idx.store.insert(mapping, original);
    idx.store.insert(adj_key(0, 0), [1, 2, 3]);
    assert_corrupt(&idx, 1);
    idx.store.remove(adj_key(0, 0));
    idx.store.insert([TAG_INFO], [0]);
    assert_corrupt(&idx, 2);
}

#[test]
fn searches_reject_a_missing_entry_point_vector() {
    let mut idx: VecDex<u64, L2> = VecDex::new(HnswConfig {
        dim: 2,
        ..Default::default()
    })
    .unwrap();
    insert_at_layer(&mut idx, 0, &[0., 0.], 0);
    insert_at_layer(&mut idx, 1, &[1., 1.], 0);
    let entry = idx.state().entry_point.unwrap();
    idx.store.remove(node_key(TAG_VEC, entry));

    for result in [
        idx.search(&[0., 0.], 2),
        idx.search_with_filter(&[0., 0.], 2, |_| true),
        idx.search_with_raw_filter(&[0., 0.], 2, |_| true),
    ] {
        assert!(matches!(result, Err(VsdbError::Corrupt { .. })));
    }
    let reader = idx.reader();
    let view = reader.read_view();
    assert!(matches!(
        view.search(&[0., 0.], 2),
        Err(VsdbError::Corrupt { .. })
    ));
    assert!(matches!(
        view.search_ef(&[0., 0.], 2, 4),
        Err(VsdbError::Corrupt { .. })
    ));
    assert!(matches!(
        view.search_with_filter(&[0., 0.], 2, |_| true),
        Err(VsdbError::Corrupt { .. })
    ));
    assert!(matches!(
        view.search_ef_with_raw_filter(&[0., 0.], 2, 4, |_| true),
        Err(VsdbError::Corrupt { .. })
    ));
}

#[test]
fn single_node_search_rejects_a_missing_entry_point_vector() {
    let mut idx: VecDex<u64, L2> = VecDex::new(HnswConfig {
        dim: 2,
        ..Default::default()
    })
    .unwrap();
    insert_at_layer(&mut idx, 0, &[0., 0.], 0);
    assert_eq!(idx.state().entry_point, Some(0));
    // The only node is the entry point, so every search variant has to
    // reject the missing vector instead of returning an empty result.
    idx.store.remove(node_key(TAG_VEC, 0));

    for result in [
        idx.search(&[0., 0.], 1),
        idx.search_ef(&[0., 0.], 1, 4),
        idx.search_with_filter(&[0., 0.], 1, |_| true),
        idx.search_ef_with_filter(&[0., 0.], 1, 4, |_| true),
        idx.search_with_raw_filter(&[0., 0.], 1, |_| true),
        idx.search_ef_with_raw_filter(&[0., 0.], 1, 4, |_| true),
    ] {
        assert!(matches!(result, Err(VsdbError::Corrupt { .. })));
    }
    let reader = idx.reader();
    let view = reader.read_view();
    for result in [
        view.search(&[0., 0.], 1),
        view.search_ef(&[0., 0.], 1, 4),
        view.search_with_filter(&[0., 0.], 1, |_| true),
        view.search_ef_with_filter(&[0., 0.], 1, 4, |_| true),
        view.search_with_raw_filter(&[0., 0.], 1, |_| true),
        view.search_ef_with_raw_filter(&[0., 0.], 1, 4, |_| true),
    ] {
        assert!(matches!(result, Err(VsdbError::Corrupt { .. })));
    }
}

#[test]
fn searches_reject_missing_or_unissued_fallback_node_metadata() {
    fn disconnected_index() -> (VecDex<u64, L2>, u64) {
        let cfg = HnswConfig {
            dim: 2,
            m: 2,
            m_max0: 2,
            ef_construction: 20,
            ef_search: 20,
        };
        let mut idx: VecDex<u64, L2> = VecDex::new(cfg).unwrap();
        for (id, vec) in [
            [80145., 73111.],
            [55528., 77346.],
            [80934., 2584.],
            [67147., 58415.],
        ]
        .iter()
        .enumerate()
        {
            insert_at_layer(&mut idx, id as u64, vec, 0);
        }
        let mut visited = HashSet::new();
        let mut todo = vec![idx.state().entry_point.unwrap()];
        while let Some(id) = todo.pop() {
            if visited.insert(id) {
                todo.extend(hnsw::get_neighbors(&idx.store, 0, id).unwrap());
            }
        }
        assert_eq!(visited.len(), 3, "fixture must split the base graph");
        let unreachable = (0..4).find(|id| !visited.contains(id)).unwrap();
        (idx, unreachable)
    }

    // A live node-info row whose vector row is missing is corrupt, even
    // when the beam can only reach it through a component restart.
    let (mut idx, unreachable) = disconnected_index();
    idx.store.remove(node_key(TAG_VEC, unreachable));
    for result in [
        idx.search_ef(&[50000., 50000.], 4, 4),
        idx.search_ef_with_filter(&[50000., 50000.], 4, 4, |_| true),
    ] {
        assert!(matches!(result, Err(VsdbError::Corrupt { .. })));
    }
    let reader = idx.reader();
    let view = reader.read_view();
    assert!(matches!(
        view.search_ef(&[50000., 50000.], 4, 4),
        Err(VsdbError::Corrupt { .. })
    ));
    drop(view);
    drop(reader);

    // A node-info row above the issued ID range cannot become a result.
    let (mut idx, _) = disconnected_index();
    let ghost = 99u64;
    idx.store.insert(node_key(TAG_VEC, ghost), vec![0u8; 8]);
    idx.store
        .insert(node_key(TAG_NODE2KEY, ghost), encode_value(&ghost));
    idx.store
        .insert(node_key(TAG_INFO, ghost), encode_value(&0u8));
    assert!(matches!(
        idx.search_ef(&[50000., 50000.], 5, 5),
        Err(VsdbError::Corrupt { .. })
    ));
}

#[test]
fn filtered_visit_limit_skips_the_final_adjacency_read_and_bounds_initial_seeds() {
    use std::cell::Cell;
    struct CapRows {
        fallback: bool,
        expanded: Cell<usize>,
        cap: u64,
    }
    impl AdjRead for CapRows {
        fn neighbors_into(&self, _: u8, node: u64, out: &mut Vec<u64>) -> Result<()> {
            assert!(node < self.cap);
            self.expanded.set(self.expanded.get() + 1);
            if node + 1 == self.cap {
                return Err(corrupt("unneeded final adjacency"));
            }
            out.clear();
            if !self.fallback {
                out.push(node + 1);
            }
            Ok(())
        }
        fn fallback_nodes(&self) -> Result<Option<hnsw::NodeSeeds<'_>>> {
            Ok(self
                .fallback
                .then(|| Box::new((0..=self.cap).map(Ok)) as hnsw::NodeSeeds<'_>))
        }
    }
    let cap = hnsw::filter_visit_cap(1) as u64;
    for fallback in [false, true] {
        let graph = CapRows {
            fallback,
            expanded: Cell::new(0),
            cap,
        };
        let scores = Cell::new(0);
        let values = hnsw::search_scored_layer(
            |id| {
                scores.set(scores.get() + 1);
                Ok(Some(id as f32))
            },
            &[0],
            1,
            0,
            &graph,
            Some(&|_| Ok(false)),
        )
        .unwrap();
        assert!(values.is_empty());
        assert_eq!(scores.get(), cap);
        assert_eq!(graph.expanded.get(), cap as usize - 1);
    }
    let graph = CapRows {
        fallback: true,
        expanded: Cell::new(0),
        cap,
    };
    let mut visits = Vec::new();
    let values = hnsw::search_scored_layer(
        |id| {
            visits.push(id);
            Ok(Some(id as f32))
        },
        &[1, 0, 1, 2],
        2,
        0,
        &graph,
        None,
    )
    .unwrap();
    assert_eq!(visits, [1, 0, 2]);
    assert_eq!(values, [(0., 0), (1., 1)]);
}

#[test]
fn scored_vectors_require_their_reverse_key_for_results_and_filters() {
    let mut idx: VecDex<u64, L2> = VecDex::new(HnswConfig {
        dim: 2,
        ..Default::default()
    })
    .unwrap();
    insert_at_layer(&mut idx, 0, &[0., 0.], 0);
    idx.store.remove(node_key(TAG_NODE2KEY, 0));
    for result in [
        idx.search(&[0., 0.], 1),
        idx.search_with_filter(&[0., 0.], 1, |_| true),
        idx.search_with_raw_filter(&[0., 0.], 1, |_| true),
    ] {
        assert!(matches!(result, Err(VsdbError::Corrupt { .. })));
    }
}

#[test]
fn mutations_reject_corrupt_node_mappings_before_publication() {
    let mut idx: VecDex<u64, L2> = VecDex::new(HnswConfig {
        dim: 2,
        ..Default::default()
    })
    .unwrap();
    insert_at_layer(&mut idx, 0, &[0., 0.], 0);
    insert_at_layer(&mut idx, 1, &[1., 1.], 0);
    let forward = user_key(&0u64.encode_key());
    let mut long = 1u64.to_le_bytes().to_vec();
    long.push(0);
    for invalid in [vec![0; 7], long, 1u64.to_le_bytes().to_vec()] {
        idx.store.insert(&forward, invalid);
        let before = idx.store.iter().collect::<Vec<_>>();
        assert!(matches!(idx.remove(&0), Err(VsdbError::Corrupt { .. })));
        assert!(matches!(
            idx.insert(&0, &[2., 2.]),
            Err(VsdbError::Corrupt { .. })
        ));
        assert!(matches!(
            idx.insert_batch(&[(2, vec![2., 2.]), (0, vec![3., 3.])]),
            Err(VsdbError::Corrupt { .. })
        ));
        assert_eq!(idx.store.iter().collect::<Vec<_>>(), before);
    }
    idx.store.insert(forward, 0u64.to_le_bytes());
    let mut long = node_key(TAG_INFO, 1).to_vec();
    long.push(0);
    for key in [vec![TAG_INFO], long] {
        idx.store.insert(&key, [0]);
        let before = idx.store.iter().collect::<Vec<_>>();
        assert!(matches!(idx.remove(&0), Err(VsdbError::Corrupt { .. })));
        assert_eq!(idx.store.iter().collect::<Vec<_>>(), before);
        idx.store.remove(key);
    }
    idx.store.insert(node_key(TAG_INFO, 0), [33]);
    let before = idx.store.iter().collect::<Vec<_>>();
    assert!(matches!(idx.remove(&0), Err(VsdbError::Corrupt { .. })));
    assert_eq!(idx.store.iter().collect::<Vec<_>>(), before);
}

#[test]
fn corrupt_adjacency_aborts_staged_insert_before_publishing_rows() {
    let mut idx: VecDex<u64, L2> = VecDex::new(HnswConfig {
        dim: 2,
        ..Default::default()
    })
    .unwrap();
    insert_at_layer(&mut idx, 0, &[0., 0.], 0);
    idx.store.insert(adj_key(0, 0), [1, 2, 3]);
    let before = idx.store.iter().collect::<Vec<_>>();
    for result in [
        idx.insert(&50, &[0.5, 0.5]),
        idx.insert_batch(&[(50, vec![0.5, 0.5]), (51, vec![1., 1.])]),
    ] {
        assert!(matches!(result, Err(VsdbError::Corrupt { .. })));
    }
    assert!(matches!(idx.remove(&0), Err(VsdbError::Corrupt { .. })));
    assert!(matches!(
        idx.insert(&0, &[1., 1.]),
        Err(VsdbError::Corrupt { .. })
    ));
    assert_eq!(idx.len(), 1);
    assert!(idx.get(&50).is_none());
    assert!(idx.get(&51).is_none());
    assert_eq!(idx.store.iter().collect::<Vec<_>>(), before);
}

#[test]
fn mutations_reject_unissued_neighbor_ids_even_if_the_chunk_allocates_them() {
    for invalid in [1, 2, u64::MAX] {
        let mut idx: VecDex<u64, L2> = VecDex::new(HnswConfig {
            dim: 1,
            ..Default::default()
        })
        .unwrap();
        insert_at_layer(&mut idx, 0, &[0.], 0);
        assert_eq!(idx.state().next_node_id, 1);
        idx.store
            .insert(adj_key(0, 0), encode_neighbors(&[invalid]));
        let before = idx.store.iter().collect::<Vec<_>>();
        // The reciprocal fast path below saturation copies the existing
        // adjacency without expanding it first. It must check the same limit.
        let mut txn = Txn::<f32>::new(&idx.store, idx.state(), idx.config.dim);
        txn.state.next_node_id = 3;
        assert!(matches!(
            txn.append_neighbor_and_prune(&L2, 0, 2, 0, 32, None),
            Err(VsdbError::Corrupt { .. })
        ));
        assert!(matches!(
            idx.insert(&50, &[1.]),
            Err(VsdbError::Corrupt { .. })
        ));
        assert!(matches!(
            idx.insert_batch(&[(50, vec![1.]), (51, vec![2.])]),
            Err(VsdbError::Corrupt { .. })
        ));
        assert!(matches!(idx.remove(&0), Err(VsdbError::Corrupt { .. })));
        assert!(matches!(
            idx.insert(&0, &[1.]),
            Err(VsdbError::Corrupt { .. })
        ));
        assert_eq!(idx.store.iter().collect::<Vec<_>>(), before);
    }
}

#[test]
fn missing_issued_neighbors_and_ids_staged_in_the_current_chunk_remain_valid() {
    let mut idx: VecDex<u64, L2> = VecDex::new(HnswConfig {
        dim: 1,
        ..Default::default()
    })
    .unwrap();
    insert_at_layer(&mut idx, 0, &[0.], 0);
    insert_at_layer(&mut idx, 1, &[1.], 0);
    assert!(idx.remove(&1).unwrap());
    assert_eq!(idx.state().next_node_id, 2);
    // ID one was issued and removed. Leave a stale reference in a touched row.
    idx.store.insert(adj_key(0, 0), encode_neighbors(&[1]));
    idx.insert_batch(&[(2, vec![2.]), (3, vec![3.]), (4, vec![4.])])
        .unwrap();
    assert_eq!(idx.len(), 4);
    assert_eq!(idx.get(&1), None);
    let hits = idx.search_ef(&[3.], 4, 4).unwrap();
    assert_eq!(hits.len(), 4);
    assert_eq!(hits[0].0, 3);
}

#[test]
fn mutations_propagate_key_encoding_errors_without_publishing_rows() {
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    let valid = UNIX_EPOCH + Duration::from_secs(1);
    let pre_epoch = UNIX_EPOCH - Duration::from_secs(1);

    let mut idx = VecDex::<SystemTime, L2>::new(HnswConfig {
        dim: 2,
        ..Default::default()
    })
    .unwrap();
    idx.insert(&valid, &[1.0, 2.0]).unwrap();
    let before = idx.store.iter().collect::<Vec<_>>();

    assert!(matches!(
        idx.insert(&pre_epoch, &[3.0, 4.0]),
        Err(VsdbError::Encoding(_))
    ));
    assert!(matches!(
        idx.remove(&pre_epoch),
        Err(VsdbError::Encoding(_))
    ));

    // Span more than one 64-item chunk so preflight key encoding rejects the
    // batch before any earlier chunk commits.
    let mut batch: Vec<(SystemTime, Vec<f32>)> = (2..=72)
        .map(|s| (UNIX_EPOCH + Duration::from_secs(s), vec![s as f32, 0.0]))
        .collect();
    batch.insert(0, (pre_epoch, vec![9.0, 9.0]));
    assert!(matches!(
        idx.insert_batch(&batch),
        Err(VsdbError::Encoding(_))
    ));
    assert_eq!(idx.len(), 1);
    assert_eq!(idx.store.iter().collect::<Vec<_>>(), before);
}

#[test]
fn entry_point_repair_rejects_missing_or_unissued_node_info_before_commit() {
    let mut idx = VecDex::<u64, L2>::new(HnswConfig {
        dim: 2,
        ..Default::default()
    })
    .unwrap();
    insert_at_layer(&mut idx, 0, &[0.0, 0.0], 0);
    insert_at_layer(&mut idx, 1, &[1.0, 1.0], 0);
    let id = idx.save_meta().unwrap();
    assert_eq!(idx.state().entry_point, Some(0));

    // Corrupt by removing the surviving vector's node-info row while keeping
    // the two-vector graph searchable.
    idx.store.remove(node_key(TAG_INFO, 1));
    assert_eq!(idx.search(&[1.0, 1.0], 2).unwrap().len(), 2);
    let before = idx.store.iter().collect::<Vec<_>>();

    assert!(matches!(idx.remove(&0), Err(VsdbError::Corrupt { .. })));
    assert!(matches!(
        idx.insert(&0, &[2.0, 2.0]),
        Err(VsdbError::Corrupt { .. })
    ));
    assert_eq!(idx.store.iter().collect::<Vec<_>>(), before);
    assert_eq!(idx.search(&[1.0, 1.0], 2).unwrap().len(), 2);
    let reopened = VecDex::<u64, L2>::from_meta(id).unwrap();
    assert_eq!(reopened.len(), 2);
    assert_eq!(reopened.search(&[1.0, 1.0], 2).unwrap().len(), 2);

    // Restore node 1's info row and inject an unissued node-info ID.
    idx.store.insert(node_key(TAG_INFO, 1), encode_value(&0u8));
    idx.store.insert(node_key(TAG_INFO, 99), encode_value(&0u8));
    let before_unissued = idx.store.iter().collect::<Vec<_>>();
    assert!(matches!(idx.remove(&0), Err(VsdbError::Corrupt { .. })));
    assert_eq!(idx.store.iter().collect::<Vec<_>>(), before_unissued);
}

#[test]
fn failed_clone_in_wipes_copied_destination_prefix() {
    use serde::{
        Deserialize,
        de::value::{BytesDeserializer, Error as ValueError},
    };

    let mut idx = VecDex::<u64, L2>::new(HnswConfig {
        dim: 2,
        ..Default::default()
    })
    .unwrap();
    for k in 0..16u64 {
        idx.insert(&k, &[k as f32, 1.0]).unwrap();
    }
    // Corrupt STATE_KEY after creation so raw copy succeeds and post-copy
    // validation rejects the destination handle.
    idx.store.insert(STATE_KEY, [0xff; 5]);

    let dst = crate::Namespace::create().unwrap();
    let dst_id = dst.id();
    for _ in 0..2 {
        let allocated = loop {
            let base = MapxRaw::new_in(&dst).instance_id().map_id;
            assert!(matches!(idx.clone_in(&dst), Err(VsdbError::Corrupt { .. })));
            if MapxRaw::new_in(&dst).instance_id().map_id == base + 2 {
                break base + 1;
            }
        };
        let frame = [
            b"VSMAPX02".as_slice(),
            &allocated.to_le_bytes(),
            &dst_id.to_le_bytes(),
        ]
        .concat();
        let raw =
            MapxRaw::deserialize(BytesDeserializer::<ValueError>::new(&frame)).unwrap();
        assert_eq!(raw.iter().count(), 0);
    }
    drop(dst);
    crate::Namespace::close_by_id(dst_id).unwrap();
    crate::Namespace::destroy(dst_id).unwrap();
}

#[test]
fn remove_rejects_missing_node_rows_and_inconsistent_zero_count_entry_point() {
    let mut idx = VecDex::<u64, L2>::new(HnswConfig {
        dim: 2,
        ..Default::default()
    })
    .unwrap();
    idx.insert(&1, &[1.0, 0.0]).unwrap();
    idx.insert(&2, &[0.0, 1.0]).unwrap();

    // Case 1: missing TAG_INFO on target node must return Corrupt instead of
    // silently falling back to global max_layer and mutating STATE_KEY.
    let raw_id1 = idx.store.get(user_key(&1u64.encode_key())).unwrap();
    let id1 = decode_node_id(&raw_id1).unwrap();
    let info_key1 = node_key(TAG_INFO, id1);
    let saved_info1 = idx.store.get(info_key1).unwrap();
    idx.store.remove(info_key1);
    assert!(matches!(idx.remove(&1), Err(VsdbError::Corrupt { .. })));
    assert_eq!(idx.len(), 2);
    idx.store.insert(info_key1, saved_info1);

    // Case 2: missing or malformed TAG_VEC on target node must return Corrupt.
    let vec_key1 = node_key(TAG_VEC, id1);
    let saved_vec1 = idx.store.get(vec_key1).unwrap();
    idx.store.remove(vec_key1);
    assert!(matches!(idx.remove(&1), Err(VsdbError::Corrupt { .. })));
    assert_eq!(idx.len(), 2);
    idx.store.insert(vec_key1, saved_vec1);

    // Case 3: if STATE_KEY undercounted live nodes (node_count == 1 while both
    // nodes 1 and 2 exist and entry_point is node 2), removing node 1 drops
    // node_count to 0 while entry_point != removed; must detect corruption
    // before committing an illegal (node_count = 0, entry_point = Some) state.
    let raw_id2 = idx.store.get(user_key(&2u64.encode_key())).unwrap();
    let id2 = decode_node_id(&raw_id2).unwrap();
    let saved_state = idx.store.get(STATE_KEY).unwrap();
    let mut bad_state = GraphState::read(Some(saved_state.clone())).unwrap();
    bad_state.node_count = 1;
    bad_state.entry_point = Some(id2);
    idx.store.insert(STATE_KEY, bad_state.encode());
    assert!(matches!(idx.remove(&1), Err(VsdbError::Corrupt { .. })));
    // STATE_KEY was not overwritten with an unreadable (0, Some(id2)) row.
    assert!(GraphState::read(idx.store.get(STATE_KEY)).is_ok());

    idx.store.insert(STATE_KEY, saved_state);
    assert!(idx.remove(&1).unwrap());
    assert_eq!(idx.len(), 1);
}

#[test]
fn fallible_operations_propagate_sst_corruption_without_panicking() {
    use std::fs;

    fn pseudo_vec(seed: u64, dim: usize) -> Vec<f32> {
        (0..dim)
            .map(|i| {
                let n = seed * 64 + i as u64;
                let mixed = n
                    .wrapping_add(0x9e3779b97f4a7c15)
                    .wrapping_mul(0xbf58476d1ce4e5b9);
                ((mixed >> 40) as f32) * 0.000_1 + 1.0
            })
            .collect()
    }

    let ns = crate::Namespace::create_with(crate::NamespaceOpts {
        shards: 1,
        mem_budget_mb: Some(64),
        ..Default::default()
    })
    .unwrap();
    let ns_id = ns.id();
    let mut idx = VecDex::<Vec<u8>, L2>::new_in(
        &ns,
        HnswConfig {
            dim: 64,
            ..Default::default()
        },
    )
    .unwrap();
    let target_key: Vec<u8> = (0..128u64)
        .flat_map(|i| {
            i.wrapping_mul(0x94d049bb133111eb)
                .wrapping_add(0x123456789abcdef0)
                .to_le_bytes()
        })
        .collect();
    idx.insert(&target_key, &pseudo_vec(1, 64)).unwrap();
    for s in 2..40u64 {
        idx.insert(&s.to_le_bytes().to_vec(), &pseudo_vec(s, 64))
            .unwrap();
    }
    let id = idx.save_meta().unwrap();
    ns.flush();

    let sst = fs::read_dir(ns.path().join("mmdb/shard_00"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.extension().is_some_and(|ext| ext == "sst"))
        .unwrap();
    let mut bytes = fs::read(&sst).unwrap();
    let offset = bytes
        .windows(32)
        .position(|w| w == &target_key[..32])
        .unwrap();
    bytes[offset + 8] ^= 0x01;
    fs::write(&sst, bytes).unwrap();

    for res in [
        idx.remove(&target_key).map(|_| ()),
        idx.insert(&target_key, &pseudo_vec(99, 64)),
        idx.compact(),
    ] {
        assert!(matches!(
            res,
            Err(VsdbError::Storage {
                kind: crate::StorageErrorKind::Corruption,
                ..
            })
        ));
    }
    let _ = id;
    drop(idx);
    drop(ns);
    crate::Namespace::close_by_id(ns_id).unwrap();
    crate::Namespace::destroy(ns_id).unwrap();
}

#[test]
fn all_six_live_search_variants_match_captured_view_and_isolate_later_writes() {
    let mut idx = VecDex::<u32, L2>::new(HnswConfig {
        dim: 4,
        m: 8,
        m_max0: 16,
        ef_construction: 64,
        ef_search: 128,
    })
    .unwrap();
    let items: Vec<(u32, Vec<f32>)> = (0..128u32)
        .map(|k| (k, vec![k as f32, (k % 5) as f32, (k % 11) as f32, 1.0]))
        .collect();
    idx.insert_batch(&items).unwrap();

    // Fractional coordinates avoid zero-distance ties with integer fixtures
    // before `exact_key` is inserted at `query`.
    let query = [40.5f32, 0.25, 6.75, 1.0];
    let k = 6;
    let ef = 128;
    let typed_pred = |key: &u32| key.is_multiple_of(3);
    let allowed_raw: std::collections::HashSet<Vec<u8>> = (0..128u32)
        .filter(|key| key.is_multiple_of(3))
        .map(|key| key.encode_key())
        .collect();
    let raw_pred = |raw: &[u8]| allowed_raw.contains(raw);

    let assert_bits_eq = |left: &[(u32, f32)], right: &[(u32, f32)]| {
        let to_bits = |rows: &[(u32, f32)]| -> Vec<(u32, u32)> {
            rows.iter().map(|&(id, d)| (id, d.to_bits())).collect()
        };
        assert_eq!(to_bits(left), to_bits(right));
    };

    let reader = idx.reader();
    let view = reader.read_view();

    let s_base = idx.search(&query, k).unwrap();
    let s_ef = idx.search_ef(&query, k, ef).unwrap();
    let s_filt = idx.search_with_filter(&query, k, typed_pred).unwrap();
    let s_ef_filt = idx
        .search_ef_with_filter(&query, k, ef, typed_pred)
        .unwrap();
    let s_raw = idx.search_with_raw_filter(&query, k, raw_pred).unwrap();
    let s_ef_raw = idx
        .search_ef_with_raw_filter(&query, k, ef, raw_pred)
        .unwrap();

    assert_bits_eq(&s_base, &view.search(&query, k).unwrap());
    assert_bits_eq(&s_ef, &view.search_ef(&query, k, ef).unwrap());
    assert_bits_eq(
        &s_filt,
        &view.search_with_filter(&query, k, typed_pred).unwrap(),
    );
    assert_bits_eq(
        &s_ef_filt,
        &view
            .search_ef_with_filter(&query, k, ef, typed_pred)
            .unwrap(),
    );
    assert_bits_eq(
        &s_raw,
        &view.search_with_raw_filter(&query, k, raw_pred).unwrap(),
    );
    assert_bits_eq(
        &s_ef_raw,
        &view
            .search_ef_with_raw_filter(&query, k, ef, raw_pred)
            .unwrap(),
    );
    assert_bits_eq(&s_filt, &s_raw);
    assert_bits_eq(&s_ef_filt, &s_ef_raw);

    // Mutate the live index; the captured view must keep returning the snapshot state.
    let exact_key = 999u32;
    let exact_raw = exact_key.encode_key();
    idx.insert(&exact_key, &query).unwrap();
    assert_eq!(idx.search(&query, 1).unwrap()[0].0, exact_key);
    assert_eq!(
        idx.search_ef_with_raw_filter(&query, 1, ef, |raw| {
            raw == exact_raw.as_slice() || raw_pred(raw)
        })
        .unwrap()[0]
            .0,
        exact_key
    );

    assert_bits_eq(&s_base, &view.search(&query, k).unwrap());
    assert_bits_eq(&s_ef, &view.search_ef(&query, k, ef).unwrap());
    assert_bits_eq(
        &s_filt,
        &view.search_with_filter(&query, k, typed_pred).unwrap(),
    );
    assert_bits_eq(
        &s_ef_filt,
        &view
            .search_ef_with_filter(&query, k, ef, typed_pred)
            .unwrap(),
    );
    assert_bits_eq(
        &s_raw,
        &view.search_with_raw_filter(&query, k, raw_pred).unwrap(),
    );
    assert_bits_eq(
        &s_ef_raw,
        &view
            .search_ef_with_raw_filter(&query, k, ef, raw_pred)
            .unwrap(),
    );
}

#[test]
fn negative_nan_distances_rank_last_and_ord_s_matches_eq() {
    use std::{cmp::Ordering, rc::Rc};

    // OrdS must satisfy Eq/Ord consistency across signed zeros and both NaN signs.
    let neg_nan = f32::from_bits(0xffc0_0000);
    let pos_nan = f32::from_bits(0x7fc0_0000);
    assert!(neg_nan.is_nan() && neg_nan.is_sign_negative());
    assert!(pos_nan.is_nan() && pos_nan.is_sign_positive());

    assert!(hnsw::OrdS(neg_nan) == hnsw::OrdS(pos_nan));
    assert_eq!(
        hnsw::OrdS(neg_nan).cmp(&hnsw::OrdS(pos_nan)),
        Ordering::Equal
    );
    assert_eq!(
        hnsw::OrdS(neg_nan).cmp(&hnsw::OrdS(f32::INFINITY)),
        Ordering::Greater
    );
    assert_eq!(
        hnsw::OrdS(neg_nan).cmp(&hnsw::OrdS(f32::NEG_INFINITY)),
        Ordering::Greater
    );
    assert_eq!(hnsw::OrdS(-0.0f32).cmp(&hnsw::OrdS(0.0f32)), Ordering::Less);
    assert!(hnsw::OrdS(-0.0f32) != hnsw::OrdS(0.0f32));

    let neg_nan64 = f64::from_bits(0xfff8_0000_0000_0000);
    assert_eq!(
        hnsw::OrdS(neg_nan64).cmp(&hnsw::OrdS(f64::INFINITY)),
        Ordering::Greater
    );

    #[derive(Clone, Default, Debug, Serialize, Deserialize)]
    struct NegNanOnSentinel;

    impl DistanceMetric<f32> for NegNanOnSentinel {
        fn distance(&self, a: &[f32], b: &[f32]) -> f32 {
            if a[0] < 0.0 || b[0] < 0.0 {
                f32::from_bits(0xffc0_0000)
            } else {
                L2.distance(a, b)
            }
        }
    }

    // Search with ef = 1 when the entry point evaluates to negative NaN must still
    // explore neighbors and rank finite matches ahead of NaN.
    let cfg = HnswConfig {
        dim: 2,
        m: 2,
        m_max0: 4,
        ef_construction: 8,
        ef_search: 1,
    };
    let mut idx: VecDex<u64, NegNanOnSentinel, f32> = VecDex::new(cfg.clone()).unwrap();
    insert_at_layer(&mut idx, 0, &[-1.0, 0.0], 0);
    insert_at_layer(&mut idx, 1, &[1.0, 0.0], 0);
    insert_at_layer(&mut idx, 2, &[2.0, 0.0], 0);
    idx.store
        .insert(hnsw::adj_key(0, 0), hnsw::encode_neighbors(&[1]));
    idx.store
        .insert(hnsw::adj_key(0, 1), hnsw::encode_neighbors(&[0, 2]));
    idx.store
        .insert(hnsw::adj_key(0, 2), hnsw::encode_neighbors(&[1]));

    let best = idx.search_ef(&[1.0, 0.0], 1, 1).unwrap();
    assert_eq!(best.len(), 1);
    assert_eq!(best[0].0, 1);
    assert_eq!(best[0].1, 0.0);

    let all = idx.search_ef(&[1.0, 0.0], 3, 4).unwrap();
    assert_eq!(all[0].0, 1);
    assert_eq!(all[1].0, 2);
    assert_eq!(all[2].0, 0);
    assert!(all[2].1.is_nan());

    // Neighbor selection must not prefer negative NaN over finite candidates.
    let vecs: HashMap<u64, Rc<Vec<f32>>> = [
        (0, Rc::new(vec![-1.0, 0.0])),
        (1, Rc::new(vec![1.0, 0.0])),
        (2, Rc::new(vec![2.0, 0.0])),
    ]
    .into_iter()
    .collect();
    let selected = hnsw::select_neighbors_heuristic(
        &NegNanOnSentinel,
        &[(neg_nan, 0), (1.0, 2), (0.0, 1)],
        2,
        &|id| Ok(vecs.get(&id).cloned()),
    )
    .unwrap();
    assert_eq!(selected, vec![1, 2]);

    // Entry-point repair reconnecting an isolated entry point must prefer a finite
    // neighbor over a negative-NaN candidate.
    let mut repair_idx: VecDex<u64, NegNanOnSentinel, f32> = VecDex::new(cfg).unwrap();
    insert_at_layer(&mut repair_idx, 0, &[10.0, 0.0], 1);
    insert_at_layer(&mut repair_idx, 1, &[-1.0, 0.0], 0);
    insert_at_layer(&mut repair_idx, 2, &[1.0, 0.0], 0);
    insert_at_layer(&mut repair_idx, 3, &[1.5, 0.0], 1);
    // Isolate node 3 (the surviving max-layer candidate after removing node 0).
    repair_idx
        .store
        .insert(hnsw::adj_key(0, 0), hnsw::encode_neighbors(&[1, 2]));
    repair_idx.store.remove(hnsw::adj_key(0, 3));
    repair_idx.store.remove(hnsw::adj_key(1, 3));
    repair_idx.store.remove(hnsw::adj_key(1, 0));
    repair_idx
        .store
        .insert(hnsw::adj_key(0, 1), hnsw::encode_neighbors(&[0, 2]));
    repair_idx
        .store
        .insert(hnsw::adj_key(0, 2), hnsw::encode_neighbors(&[0, 1]));
    repair_idx.remove(&0).unwrap();
    let ep_neighbors = hnsw::get_neighbors(&repair_idx.store, 0, 3).unwrap();
    assert_eq!(ep_neighbors, vec![2]);

    // Built-in InnerProduct overflow produces NaN (negative NaN on aarch64); finite
    // matches must still sort ahead of NaN on every supported architecture.
    let mut ip: VecDex<u64, InnerProduct, f32> = VecDex::new(HnswConfig {
        dim: 2,
        ef_search: 1,
        ..Default::default()
    })
    .unwrap();
    ip.insert(&0, &[1e38, 1e38]).unwrap();
    ip.insert(&1, &[1.0, -1.0]).unwrap();
    let ip_hits = ip.search_ef(&[1e38, -1e38], 1, 2).unwrap();
    assert_eq!(ip_hits[0].0, 1);
}

#[test]
fn remove_ignores_stale_deleted_and_self_neighbors_during_reconnection() {
    let cfg = HnswConfig {
        dim: 1,
        m: 2,
        m_max0: 3,
        ef_construction: 20,
        ef_search: 20,
    };
    for stale in [vec![2, 3, 1], vec![2, 3, 1, 0]] {
        let mut idx: VecDex<u64, L2> = VecDex::new(cfg.clone()).unwrap();
        for id in 0..=5u64 {
            insert_at_layer(&mut idx, id, &[id as f32], 0);
        }
        assert!(idx.remove(&1).unwrap());

        // Node 0's adjacency contains live nodes 2 & 3 plus stale deleted ID 1
        // (and optionally a self-loop 0); nodes 2 & 3 are saturated at m_max0 = 3.
        idx.store
            .insert(hnsw::adj_key(0, 0), hnsw::encode_neighbors(&stale));
        idx.store
            .insert(hnsw::adj_key(0, 2), hnsw::encode_neighbors(&[0, 4, 5]));
        idx.store
            .insert(hnsw::adj_key(0, 3), hnsw::encode_neighbors(&[0, 4, 5]));
        idx.store
            .insert(hnsw::adj_key(0, 4), hnsw::encode_neighbors(&[2, 3]));
        idx.store
            .insert(hnsw::adj_key(0, 5), hnsw::encode_neighbors(&[2, 3]));

        assert!(idx.remove(&0).unwrap());

        // Neither deleted ID 1 nor removed ID 0 may have an adjacency row created,
        // neither may appear in any live neighbor's list, and live node 5 must
        // not be evicted in favor of a dead node.
        assert!(idx.store.get(hnsw::adj_key(0, 0)).is_none());
        assert!(idx.store.get(hnsw::adj_key(0, 1)).is_none());
        for live in [2u64, 3, 4, 5] {
            let neighbors = hnsw::get_neighbors(&idx.store, 0, live).unwrap();
            assert!(!neighbors.contains(&0));
            assert!(!neighbors.contains(&1));
        }
        assert!(!hnsw::get_neighbors(&idx.store, 0, 5).unwrap().is_empty());
        assert_bidirectional(&idx);
    }
}

#[test]
fn mutations_propagate_os_randomness_failure_without_publishing() {
    let mut index = VecDexL2::<u64>::new(HnswConfig {
        dim: 2,
        m: 4,
        m_max0: 8,
        ef_construction: 8,
        ef_search: 8,
    })
    .unwrap();
    {
        let _fail = crate::common::inject_os_randomness_failure();
        assert!(matches!(
            index.insert(&7, &[1.0, 2.0]),
            Err(VsdbError::Io(_))
        ));
    }
    assert_eq!(index.len(), 0);
    for key in 0..4 {
        index.insert(&key, &[key as f32, 0.0]).unwrap();
    }
    {
        let _fail = crate::common::inject_os_randomness_failure();
        assert!(matches!(index.compact(), Err(VsdbError::Io(_))));
    }
    assert_eq!(index.len(), 4);
    index.compact().unwrap();
    assert_eq!(index.len(), 4);
    for key in 0..4 {
        assert_eq!(index.get(&key), Some(vec![key as f32, 0.0]));
    }
}

#[test]
fn get_reads_the_forward_mapping_and_vector_from_one_snapshot() {
    use std::sync::mpsc;

    let mut index = VecDexL2::<u32>::new(HnswConfig {
        dim: 2,
        m: 4,
        m_max0: 8,
        ef_construction: 8,
        ef_search: 8,
    })
    .unwrap();
    index.insert(&7, &[0.0, 1.0]).unwrap();
    let alias = VecDexL2::<u32>::from_meta(index.save_meta().unwrap()).unwrap();

    let (entered_tx, entered_rx) = mpsc::channel();
    let (resume_tx, resume_rx) = mpsc::channel();
    let handle = std::thread::spawn(move || {
        set_after_forward_lookup(Some(Box::new(move || {
            entered_tx.send(()).unwrap();
            resume_rx.recv().unwrap();
        })));
        let value = alias.get(&7);
        set_after_forward_lookup(None);
        value
    });

    entered_rx.recv().unwrap();
    // The replacement deletes the old immutable vector in one atomic batch
    // after the reader captured its forward mapping. A two-read lookup would
    // observe the new mapping state only in its second read and return None.
    index.insert(&7, &[2.0, -2.0]).unwrap();
    resume_tx.send(()).unwrap();

    assert_eq!(handle.join().unwrap(), Some(vec![0.0, 1.0]));
    assert_eq!(index.get(&7), Some(vec![2.0, -2.0]));
}

thread_local! {
    static AFTER_FORWARD_LOOKUP: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

pub(super) fn after_forward_lookup() {
    if let Some(hook) = AFTER_FORWARD_LOOKUP.with(|slot| slot.borrow_mut().take()) {
        hook();
    }
}

pub(super) fn set_after_forward_lookup(hook: Option<Box<dyn FnOnce()>>) {
    AFTER_FORWARD_LOOKUP.with(|slot| *slot.borrow_mut() = hook);
}

#[test]
fn ambient_new_returns_error_when_default_namespace_lock_is_held() {
    const CHILD_ROLE: &str = "VSDB_VECDEX_NEW_CHILD";
    if std::env::var_os(CHILD_ROLE).is_some() {
        let config = HnswConfig {
            dim: 1,
            ..Default::default()
        };
        let error = VecDexL2::<u64>::new(config.clone()).unwrap_err();
        match error {
            VsdbError::Io(source) => {
                assert_eq!(source.kind(), std::io::ErrorKind::WouldBlock)
            }
            other => panic!("expected WouldBlock Io error from new, got {other:?}"),
        }
        let error = VecDexL2::<u64>::new_with_metric(L2, config.clone()).unwrap_err();
        match error {
            VsdbError::Io(source) => {
                assert_eq!(source.kind(), std::io::ErrorKind::WouldBlock)
            }
            other => panic!(
                "expected WouldBlock Io error from new_with_metric, got {other:?}"
            ),
        }
        // A metric whose `Default` consults the ambient namespace must see
        // the fallible open error, not panic before it.
        let error = VecDex::<u64, NamespaceMetric>::new(config).unwrap_err();
        match error {
            VsdbError::Io(source) => {
                assert_eq!(source.kind(), std::io::ErrorKind::WouldBlock)
            }
            other => panic!(
                "expected WouldBlock Io error from namespace-aware new, got {other:?}"
            ),
        }
        return;
    }

    let scratch =
        std::env::temp_dir().join(format!("vsdb-vecdex-new-{}", rand::random::<u128>()));
    let base = scratch.join("base");
    std::fs::create_dir_all(base.join("__SYSTEM__")).unwrap();
    let lock = std::fs::File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(base.join("__SYSTEM__/LOCK"))
        .unwrap();
    lock.try_lock().unwrap();
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "vecdex::test::ambient_new_returns_error_when_default_namespace_lock_is_held",
            "--nocapture",
        ])
        .env(CHILD_ROLE, "1")
        .env("VSDB_BASE_DIR", &base)
        .output()
        .unwrap();
    drop(lock);
    assert!(
        output.status.success(),
        "child stdout:\n{}\nchild stderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    std::fs::remove_dir_all(scratch).unwrap();
}

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
struct NamespaceMetric {
    namespace: u64,
}

impl Default for NamespaceMetric {
    fn default() -> Self {
        Self {
            namespace: crate::Namespace::current().id(),
        }
    }
}

impl DistanceMetric for NamespaceMetric {
    fn distance(&self, a: &[f32], b: &[f32]) -> f32 {
        L2.distance(a, b)
    }
}

#[test]
fn new_in_evaluates_the_metric_default_inside_the_requested_namespace() {
    let ns = crate::Namespace::create().unwrap();
    let id = ns.id();
    let config = HnswConfig {
        dim: 1,
        ..Default::default()
    };
    let index = VecDex::<u64, NamespaceMetric>::new_in(&ns, config.clone()).unwrap();
    assert_eq!(index.namespace().id(), id);
    assert_eq!(index.metric().namespace, id);

    let saved = index.save_meta().unwrap();
    drop(index);
    let restored = VecDex::<u64, NamespaceMetric>::from_meta(saved).unwrap();
    assert_eq!(restored.namespace().id(), id);
    assert_eq!(restored.metric().namespace, id);

    drop(restored);
    ns.close().unwrap();
    crate::Namespace::destroy(id).unwrap();
}

#[test]
fn new_in_keeps_the_metric_default_namespace_during_tls_teardown() {
    use std::sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    };

    struct Finalizer {
        ns: crate::Namespace,
        observed: Arc<AtomicU64>,
    }
    impl Drop for Finalizer {
        fn drop(&mut self) {
            let config = HnswConfig {
                dim: 1,
                ..Default::default()
            };
            let observed = match VecDex::<u64, NamespaceMetric>::new_in(&self.ns, config)
            {
                Ok(index) => index.metric().namespace,
                Err(_) => u64::MAX,
            };
            self.observed.store(observed, Ordering::SeqCst);
        }
    }

    thread_local! {
        static FINALIZER: std::cell::RefCell<Option<Finalizer>> =
            const { std::cell::RefCell::new(None) };
    }

    let ns = crate::Namespace::create().unwrap();
    let id = ns.id();
    let observed = Arc::new(AtomicU64::new(u64::MAX));
    let child_ns = ns.clone();
    let child_observed = Arc::clone(&observed);
    std::thread::spawn(move || {
        // Register the finalizer before the ambient stack so teardown
        // destroys the stack first and the finalizer runs without it.
        FINALIZER.with(|slot| {
            slot.replace(Some(Finalizer {
                ns: child_ns,
                observed: child_observed,
            }));
        });
        let _ = crate::Namespace::current();
    })
    .join()
    .unwrap();

    assert_eq!(observed.load(Ordering::SeqCst), id);
    drop(ns);
    crate::Namespace::close_by_id(id).unwrap();
    crate::Namespace::destroy(id).unwrap();
}

#[test]
fn new_in_keeps_explicit_namespace_during_tls_teardown() {
    use std::sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    };

    struct Finalizer {
        ns: crate::Namespace,
        observed: Arc<AtomicU64>,
    }
    impl Drop for Finalizer {
        fn drop(&mut self) {
            let config = HnswConfig {
                dim: 1,
                ..Default::default()
            };
            let id = match VecDexL2::<u64>::new_in(&self.ns, config) {
                Ok(index) => index.namespace().id(),
                Err(_) => u64::MAX,
            };
            self.observed.store(id, Ordering::SeqCst);
        }
    }

    thread_local! {
        static FINALIZER: std::cell::RefCell<Option<Finalizer>> =
            const { std::cell::RefCell::new(None) };
    }

    let ns = crate::Namespace::create().unwrap();
    let ns_id = ns.id();
    let observed = Arc::new(AtomicU64::new(u64::MAX));
    let child_ns = ns.clone();
    let child_observed = Arc::clone(&observed);
    std::thread::spawn(move || {
        // Register the finalizer before the scope stack so teardown
        // destroys the stack first and the finalizer runs without it.
        FINALIZER.with(|slot| {
            slot.replace(Some(Finalizer {
                ns: child_ns,
                observed: child_observed,
            }));
        });
        let _ = crate::Namespace::current();
    })
    .join()
    .unwrap();
    assert_eq!(observed.load(Ordering::SeqCst), ns_id);
    drop(ns);
    crate::Namespace::close_by_id(ns_id).unwrap();
    crate::Namespace::destroy(ns_id).unwrap();
}

/// Serializes the metric while checking that the ambient namespace is the
/// requested one, so a missing scope becomes a schema error.
#[derive(Clone, Debug)]
struct ScopedSerializerMetric {
    namespace: u64,
}

impl Default for ScopedSerializerMetric {
    fn default() -> Self {
        Self {
            namespace: crate::Namespace::current().id(),
        }
    }
}

impl serde::Serialize for ScopedSerializerMetric {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        let current = crate::Namespace::current().id();
        if current != self.namespace {
            return Err(serde::ser::Error::custom(format!(
                "metric serialized under namespace {current}, expected {}",
                self.namespace
            )));
        }
        serializer.serialize_u64(self.namespace)
    }
}

impl<'de> serde::Deserialize<'de> for ScopedSerializerMetric {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        Ok(Self {
            namespace: <u64 as serde::Deserialize>::deserialize(deserializer)?,
        })
    }
}

impl DistanceMetric for ScopedSerializerMetric {
    fn distance(&self, a: &[f32], b: &[f32]) -> f32 {
        L2.distance(a, b)
    }
}

#[test]
fn metric_serialization_runs_inside_the_requested_namespace() {
    let ns = crate::Namespace::create().unwrap();
    let id = ns.id();
    let config = HnswConfig {
        dim: 1,
        ..Default::default()
    };
    let index =
        VecDex::<u64, ScopedSerializerMetric>::new_in(&ns, config.clone()).unwrap();
    assert_eq!(index.namespace().id(), id);
    assert_eq!(index.metric().namespace, id);

    let explicit = VecDex::<u64, ScopedSerializerMetric>::new_with_metric_in(
        &ns,
        ScopedSerializerMetric { namespace: id },
        config,
    )
    .unwrap();
    assert_eq!(explicit.namespace().id(), id);
    assert_eq!(explicit.metric().namespace, id);

    // Handle operations run outside `ns.scope(...)` here. Reusing the
    // immutable creation-time binding avoids re-running the metric serializer
    // under the ambient namespace.
    let meta = index.save_meta().unwrap();
    let serialized = postcard::to_allocvec(&index).unwrap();

    let cloned = index.clone();
    assert_eq!(cloned.namespace().id(), id);
    assert_eq!(cloned.metric().namespace, id);

    let restored = VecDex::<u64, ScopedSerializerMetric>::from_meta(meta).unwrap();
    assert_eq!(restored.namespace().id(), id);
    assert_eq!(restored.metric().namespace, id);

    let decoded: VecDex<u64, ScopedSerializerMetric> =
        postcard::from_bytes(&serialized).unwrap();
    assert_eq!(decoded.namespace().id(), id);
    assert_eq!(decoded.metric().namespace, id);

    let destination = crate::Namespace::create().unwrap();
    let destination_id = destination.id();
    let copied = index.clone_in(&destination).unwrap();
    assert_eq!(copied.namespace().id(), destination_id);
    assert_eq!(copied.metric().namespace, id);

    drop(copied);
    drop(destination);
    crate::Namespace::close_by_id(destination_id).unwrap();
    crate::Namespace::destroy(destination_id).unwrap();

    drop(index);
    drop(explicit);
    drop(cloned);
    drop(restored);
    drop(decoded);
    ns.close().unwrap();
    crate::Namespace::destroy(id).unwrap();
}

/// Serializes and deserializes the metric only inside its owning namespace,
/// rejecting the default namespace during restore.
#[derive(Clone, Debug)]
struct ScopedCodecMetric {
    namespace: u64,
}

impl Default for ScopedCodecMetric {
    fn default() -> Self {
        Self {
            namespace: crate::Namespace::current().id(),
        }
    }
}

impl serde::Serialize for ScopedCodecMetric {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        let current = crate::Namespace::current().id();
        if current != self.namespace {
            return Err(serde::ser::Error::custom(format!(
                "metric serialized under namespace {current}, expected {}",
                self.namespace
            )));
        }
        serializer.serialize_u64(self.namespace)
    }
}

impl<'de> serde::Deserialize<'de> for ScopedCodecMetric {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let namespace = <u64 as serde::Deserialize>::deserialize(deserializer)?;
        let current = crate::Namespace::current().id();
        if current == crate::DEFAULT_NS_ID || current != namespace {
            return Err(serde::de::Error::custom(format!(
                "metric deserialized under namespace {current}, expected {namespace}"
            )));
        }
        Ok(Self { namespace })
    }
}

impl DistanceMetric for ScopedCodecMetric {
    fn distance(&self, a: &[f32], b: &[f32]) -> f32 {
        L2.distance(a, b)
    }
}

#[test]
fn copied_handles_serialize_after_the_source_namespace_scope_ends() {
    let ns = crate::Namespace::create().unwrap();
    let id = ns.id();
    let config = HnswConfig {
        dim: 1,
        ..Default::default()
    };
    let mut index =
        VecDex::<u64, ScopedSerializerMetric>::new_in(&ns, config.clone()).unwrap();
    index.insert(&1, &[1.0]).unwrap();

    let destination = crate::Namespace::create().unwrap();
    let destination_id = destination.id();
    let copied = index.clone_in(&destination).unwrap();
    assert_eq!(copied.namespace().id(), destination_id);
    assert_eq!(copied.metric().namespace, id);

    // No `ns.scope(...)` is active. Every handle operation below must reuse
    // the binding of the schema bytes written at creation.
    let meta = copied.save_meta().unwrap();
    let encoded = postcard::to_allocvec(&copied).unwrap();
    let cloned = copied.clone();
    assert_eq!(cloned.namespace().id(), destination_id);
    assert_eq!(cloned.metric().namespace, id);

    let third = crate::Namespace::create().unwrap();
    let third_id = third.id();
    let chained = copied.clone_in(&third).unwrap();
    assert_eq!(chained.namespace().id(), third_id);
    assert_eq!(chained.metric().namespace, id);

    let restored = VecDex::<u64, ScopedSerializerMetric>::from_meta(meta).unwrap();
    assert_eq!(restored.namespace().id(), destination_id);
    assert_eq!(restored.metric().namespace, id);
    let decoded: VecDex<u64, ScopedSerializerMetric> =
        postcard::from_bytes(&encoded).unwrap();
    assert_eq!(decoded.namespace().id(), destination_id);
    assert_eq!(decoded.metric().namespace, id);

    drop(chained);
    drop(cloned);
    drop(restored);
    drop(decoded);
    drop(copied);
    drop(index);
    drop(third);
    crate::Namespace::close_by_id(third_id).unwrap();
    crate::Namespace::destroy(third_id).unwrap();
    drop(destination);
    crate::Namespace::close_by_id(destination_id).unwrap();
    crate::Namespace::destroy(destination_id).unwrap();
    ns.close().unwrap();
    crate::Namespace::destroy(id).unwrap();
}

#[test]
fn restore_decodes_metric_parameters_inside_the_owning_namespace() {
    let ns = crate::Namespace::create().unwrap();
    let id = ns.id();
    let config = HnswConfig {
        dim: 1,
        ..Default::default()
    };
    let mut index =
        VecDex::<u64, ScopedCodecMetric>::new_in(&ns, config.clone()).unwrap();
    index.insert(&1, &[1.0]).unwrap();
    let meta = index.save_meta().unwrap();
    let encoded = postcard::to_allocvec(&index).unwrap();

    // Control: the same restore inside the owning scope also works.
    let in_scope =
        ns.scope(|| VecDex::<u64, ScopedCodecMetric>::from_meta(meta).unwrap());
    assert_eq!(in_scope.metric().namespace, id);

    // Both restore paths must enter the store's owning namespace even when
    // the caller has no ambient scope.
    let restored = VecDex::<u64, ScopedCodecMetric>::from_meta(meta).unwrap();
    assert_eq!(restored.namespace().id(), id);
    assert_eq!(restored.metric().namespace, id);
    let decoded: VecDex<u64, ScopedCodecMetric> =
        postcard::from_bytes(&encoded).unwrap();
    assert_eq!(decoded.namespace().id(), id);
    assert_eq!(decoded.metric().namespace, id);

    // A cross-namespace copy keeps the source metric value instead of
    // re-deserializing its parameters in the destination namespace.
    let destination = crate::Namespace::create().unwrap();
    let destination_id = destination.id();
    let copied = index.clone_in(&destination).unwrap();
    assert_eq!(copied.namespace().id(), destination_id);
    assert_eq!(copied.metric().namespace, id);
    let copied_clone = copied.clone();
    assert_eq!(copied_clone.namespace().id(), destination_id);
    assert_eq!(copied_clone.metric().namespace, id);

    // The copy is usable and saveable in the destination namespace.
    assert_eq!(copied.try_get(&1).unwrap(), Some(vec![1.0]));
    let copied_meta = copied.save_meta().unwrap();
    assert_eq!(copied.read_view().try_get(&1).unwrap(), Some(vec![1.0]));

    // Reopening it decodes the metric parameters in the destination
    // namespace, where the scoped metric rejects them. The copy is
    // therefore not restorable; a portable metric would reopen normally.
    assert!(matches!(
        VecDex::<u64, ScopedCodecMetric>::from_meta(copied_meta),
        Err(VsdbError::Encoding(_))
    ));
    let copied_encoded = postcard::to_allocvec(&copied).unwrap();
    assert!(
        postcard::from_bytes::<VecDex<u64, ScopedCodecMetric>>(&copied_encoded).is_err()
    );

    // A metric that serializes every namespace copies and reopens across
    // namespaces.
    let mut portable = VecDexL2::<u64>::new_in(&ns, config).unwrap();
    portable.insert(&5, &[0.5]).unwrap();
    let portable_copy = portable.clone_in(&destination).unwrap();
    let portable_meta = portable_copy.save_meta().unwrap();
    drop(portable_copy);
    let portable_restored = VecDexL2::<u64>::from_meta(portable_meta).unwrap();
    assert_eq!(portable_restored.namespace().id(), destination_id);
    assert_eq!(portable_restored.try_get(&5).unwrap(), Some(vec![0.5]));

    drop(in_scope);
    drop(copied_clone);
    drop(copied);
    drop(restored);
    drop(decoded);
    drop(portable_restored);
    drop(portable);
    drop(index);
    drop(destination);
    crate::Namespace::close_by_id(destination_id).unwrap();
    crate::Namespace::destroy(destination_id).unwrap();
    ns.close().unwrap();
    crate::Namespace::destroy(id).unwrap();
}

#[test]
fn insert_batch_deduplicates_across_chunks_and_matches_serial_state() {
    #[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
    struct NonHashKey(u64);

    impl KeyEnDe for NonHashKey {
        fn encode_key_into(&self, dst: &mut Vec<u8>) -> Result<()> {
            dst.extend_from_slice(&self.0.to_be_bytes());
            Ok(())
        }

        fn decode_key(bytes: &[u8]) -> Result<Self> {
            let raw: [u8; 8] = bytes.try_into().map_err(|_| VsdbError::Decode {
                detail: "invalid NonHashKey width".into(),
            })?;
            Ok(Self(u64::from_be_bytes(raw)))
        }
    }

    let cfg = HnswConfig {
        dim: 4,
        m: 6,
        m_max0: 12,
        ef_construction: 32,
        ef_search: 32,
    };
    let mut batch_idx = VecDex::<NonHashKey, L2>::new(cfg.clone()).unwrap();
    let mut serial_idx = VecDex::<NonHashKey, L2>::new(cfg.clone()).unwrap();

    // Pre-populate keys that will be overwritten multiple times across chunks.
    for k in [0u64, 10, 70, 140] {
        let v = vec![-(k as f32), 1.0, 2.0, 3.0];
        batch_idx.insert(&NonHashKey(k), &v).unwrap();
        serial_idx.insert(&NonHashKey(k), &v).unwrap();
    }

    // Build > 3 chunks (210 distinct surviving keys) with intra-chunk and
    // cross-chunk duplicates.
    let mut items: Vec<(NonHashKey, Vec<f32>)> = Vec::new();
    for i in 0..210u64 {
        items.push((NonHashKey(i), vec![i as f32, 0.0, 0.0, 1.0]));
        if i % 37 == 0 {
            items.push((NonHashKey(i), vec![i as f32, 10.0, 0.0, 1.0]));
        }
    }
    // Cross-chunk overrides placed after chunk 3.
    items.push((NonHashKey(0), vec![900.0, 1.0, 2.0, 3.0]));
    items.push((NonHashKey(10), vec![910.0, 1.0, 2.0, 3.0]));
    items.push((NonHashKey(63), vec![963.0, 1.0, 2.0, 3.0]));
    items.push((NonHashKey(64), vec![964.0, 1.0, 2.0, 3.0]));
    items.push((NonHashKey(128), vec![928.0, 1.0, 2.0, 3.0]));

    batch_idx.insert_batch(&items).unwrap();
    for (k, v) in &items {
        serial_idx.insert(k, v).unwrap();
    }

    assert_bidirectional(&batch_idx);
    assert_eq!(batch_idx.len(), serial_idx.len());
    let mut batch_pairs: Vec<_> = batch_idx.iter().collect();
    let mut serial_pairs: Vec<_> = serial_idx.iter().collect();
    batch_pairs.sort_by(|a, b| a.0.cmp(&b.0));
    serial_pairs.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(batch_pairs, serial_pairs);
    for (k, v) in &serial_pairs {
        assert_eq!(batch_idx.get(k).as_ref(), Some(v));
    }
    assert_eq!(
        batch_idx.search(&[900.0, 1.0, 2.0, 3.0], 1).unwrap()[0].0,
        NonHashKey(0)
    );

    // All-duplicate batch collapses to a single survivor.
    let mut single = VecDex::<NonHashKey, L2>::new(cfg).unwrap();
    let repeated: Vec<(NonHashKey, Vec<f32>)> = (0..150u64)
        .map(|i| (NonHashKey(42), vec![i as f32, 0.0, 0.0, 0.0]))
        .collect();
    single.insert_batch(&repeated).unwrap();
    assert_eq!(single.len(), 1);
    assert_eq!(
        single.get(&NonHashKey(42)),
        Some(vec![149.0, 0.0, 0.0, 0.0])
    );

    // Empty batch is a clean no-op.
    single.insert_batch(&[]).unwrap();
    assert_eq!(single.len(), 1);
}

#[test]
fn insert_batch_preserves_error_ordering_and_partial_chunk_dedup_semantics() {
    #[derive(Clone, Debug, PartialEq, Eq)]
    struct FallibleKey {
        id: u64,
        err_msg: Option<&'static str>,
    }

    impl KeyEnDe for FallibleKey {
        fn encode_key_into(&self, dst: &mut Vec<u8>) -> Result<()> {
            if let Some(msg) = self.err_msg {
                return Err(VsdbError::Other { detail: msg.into() });
            }
            dst.extend_from_slice(&self.id.to_be_bytes());
            Ok(())
        }

        fn decode_key(bytes: &[u8]) -> Result<Self> {
            let raw: [u8; 8] = bytes.try_into().map_err(|_| VsdbError::Decode {
                detail: "invalid FallibleKey width".into(),
            })?;
            Ok(Self {
                id: u64::from_be_bytes(raw),
                err_msg: None,
            })
        }
    }

    let cfg = HnswConfig {
        dim: 2,
        m: 4,
        m_max0: 8,
        ef_construction: 16,
        ef_search: 16,
    };
    let mut idx = VecDex::<FallibleKey, L2>::new(cfg.clone()).unwrap();

    // Vector validation runs before key encoding.
    let bad_vec_and_key = vec![
        (
            FallibleKey {
                id: 1,
                err_msg: Some("first key error"),
            },
            vec![1.0, 2.0],
        ),
        (
            FallibleKey {
                id: 2,
                err_msg: None,
            },
            vec![1.0],
        ),
    ];
    assert!(matches!(
        idx.insert_batch(&bad_vec_and_key),
        Err(VsdbError::DimensionMismatch {
            expected: 2,
            found: 1
        })
    ));
    assert!(idx.is_empty());

    // Reverse key-encoding preflight surfaces the last failing key's error
    // before any earlier chunk commits.
    let mut two_key_errors: Vec<(FallibleKey, Vec<f32>)> = (0..70u64)
        .map(|i| {
            (
                FallibleKey {
                    id: i,
                    err_msg: None,
                },
                vec![i as f32, 0.0],
            )
        })
        .collect();
    two_key_errors[0].0.err_msg = Some("earlier error");
    two_key_errors[68].0.err_msg = Some("later error");
    match idx.insert_batch(&two_key_errors) {
        Err(VsdbError::Other { detail }) => assert_eq!(detail, "later error"),
        other => panic!("expected later encoding error, got {other:?}"),
    }
    assert!(idx.is_empty());

    // Cross-chunk duplicate where chunk 2 fails: key 1 appears at index 0 and
    // again in chunk 2 alongside pre-existing key 999 whose forward mapping is
    // corrupted. Chunk 1 commits its 64 surviving keys (2..=65) and never
    // transiently publishes key 1's superseded early vector.
    let mut partial = VecDex::<u64, L2>::new(cfg).unwrap();
    partial.insert(&999, &[500.0, 500.0]).unwrap();
    partial
        .store
        .insert(user_key(&999u64.encode_key()), [1u8, 2, 3]);

    let mut batch: Vec<(u64, Vec<f32>)> = Vec::with_capacity(67);
    batch.push((1, vec![-1.0, -1.0]));
    for k in 2..=65u64 {
        batch.push((k, vec![k as f32, 0.0]));
    }
    batch.push((1, vec![100.0, 100.0]));
    batch.push((999, vec![600.0, 600.0]));

    assert!(matches!(
        partial.insert_batch(&batch),
        Err(VsdbError::Corrupt { .. })
    ));
    assert_eq!(partial.get(&1), None);
    for k in 2..=65u64 {
        assert_eq!(partial.get(&k), Some(vec![k as f32, 0.0]));
    }
}

// Two distinct logical keys that deliberately violate the canonical-key
// contract by encoding to the same bytes.
#[derive(Clone, Debug, PartialEq, Eq)]
struct CollidingKey(u64);

impl KeyEnDe for CollidingKey {
    fn encode_key_into(&self, dst: &mut Vec<u8>) -> Result<()> {
        if self.0 >= 1 && self.0 <= 2 {
            dst.push(0);
        } else {
            dst.extend_from_slice(&self.0.to_be_bytes());
        }
        Ok(())
    }

    fn decode_key(_bytes: &[u8]) -> Result<Self> {
        Ok(Self(0))
    }
}

#[test]
fn insert_batch_rejects_distinct_keys_with_identical_encodings_before_writing() {
    let mut idx = VecDex::<CollidingKey, L2>::new(HnswConfig {
        dim: 2,
        ..Default::default()
    })
    .unwrap();
    idx.insert(&CollidingKey(9), &[9.0, 9.0]).unwrap();
    let before = idx.store.iter().collect::<Vec<_>>();

    // 70 unique keys span more than one 64-item chunk. Keys 1 and 2 are
    // distinct but encode identically; preflight must reject the batch
    // before the first chunk commits.
    let mut batch: Vec<(CollidingKey, Vec<f32>)> = (10..80u64)
        .map(|n| (CollidingKey(n), vec![n as f32, 0.0]))
        .collect();
    batch.push((CollidingKey(1), vec![1.0, 0.0]));
    batch.push((CollidingKey(2), vec![2.0, 0.0]));

    let error = idx.insert_batch(&batch).unwrap_err();
    assert!(
        matches!(error, VsdbError::Encoding(_)),
        "collision must be classified as a codec error, got {error:?}"
    );

    assert_eq!(idx.len(), 1);
    assert_eq!(idx.store.iter().collect::<Vec<_>>(), before);
}

#[test]
fn equal_path_spellings_deduplicate_across_the_chunk_boundary() {
    use crate::CanonicalPath;
    use std::path::PathBuf;

    let mut idx = VecDex::<CanonicalPath, L2>::new(HnswConfig {
        dim: 2,
        ..Default::default()
    })
    .unwrap();
    let mut batch: Vec<(CanonicalPath, Vec<f32>)> = (0..70u64)
        .map(|n| {
            (
                CanonicalPath(PathBuf::from(format!("dir/{n}"))),
                vec![n as f32, 0.0],
            )
        })
        .collect();
    // The two equal spellings straddle the 64-item chunk boundary.
    batch[63] = (CanonicalPath(PathBuf::from("a/b")), vec![63.0, 0.0]);
    batch[64] = (CanonicalPath(PathBuf::from("a//b")), vec![64.0, 0.0]);

    idx.insert_batch(&batch).unwrap();

    assert_eq!(idx.len(), 69);
    assert_eq!(
        idx.get(&CanonicalPath(PathBuf::from("a//b"))),
        Some(vec![64.0, 0.0])
    );
    // Both spellings resolve through the fallible and infallible lookups, and
    // the surviving row appears once in iteration.
    assert_eq!(
        idx.try_get(&CanonicalPath(PathBuf::from("a/b"))).unwrap(),
        Some(vec![64.0, 0.0])
    );
    assert_eq!(
        idx.get(&CanonicalPath(PathBuf::from("a/b"))),
        Some(vec![64.0, 0.0])
    );
    assert_eq!(
        idx.iter()
            .filter(|(key, _)| key == &CanonicalPath(PathBuf::from("a/b")))
            .count(),
        1
    );
}

#[test]
fn scoped_socket_batch_keeps_both_vectors() {
    use crate::SocketAddrKey;
    use std::net::{Ipv6Addr, SocketAddrV6};

    let mut idx = VecDex::<SocketAddrKey, L2>::new(HnswConfig {
        dim: 2,
        ..Default::default()
    })
    .unwrap();
    let a = SocketAddrV6::new(Ipv6Addr::LOCALHOST, 443, 1, 10);
    let b = SocketAddrV6::new(Ipv6Addr::LOCALHOST, 443, 1, 11);
    idx.insert_batch(&[
        (SocketAddrKey(a.into()), vec![1.0, 0.0]),
        (SocketAddrKey(b.into()), vec![0.0, 2.0]),
    ])
    .unwrap();

    assert_eq!(idx.len(), 2);
    assert_eq!(
        idx.try_get(&SocketAddrKey(a.into())).unwrap(),
        Some(vec![1.0, 0.0])
    );
    assert_eq!(
        idx.try_get(&SocketAddrKey(b.into())).unwrap(),
        Some(vec![0.0, 2.0])
    );
    let mut rows: Vec<_> = idx.iter().collect();
    rows.sort_by_key(|(key, _)| *key);
    assert_eq!(
        rows,
        vec![
            (SocketAddrKey(a.into()), vec![1.0, 0.0]),
            (SocketAddrKey(b.into()), vec![0.0, 2.0]),
        ]
    );
}

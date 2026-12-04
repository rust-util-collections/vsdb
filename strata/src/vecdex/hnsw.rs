//! Core HNSW algorithm: layer assignment, graph search, neighbor selection.

use super::{
    Result, corrupt,
    distance::{DistanceMetric, Scalar},
};
use std::{
    cmp::{Ordering, Reverse},
    collections::{BinaryHeap, HashSet},
    rc::Rc,
};
use vsdb_core::basic::mapx_raw::MapxRaw;

// ---- Ordered scalar wrapper (for BinaryHeap) ----------------------------

/// Orders distances consistently across architectures, placing every `NaN`
/// (regardless of sign bit) after `+inf` while preserving IEEE-754 total order
/// for all non-`NaN` values.
#[inline]
pub(crate) fn cmp_distance<S: Scalar>(a: S, b: S) -> Ordering {
    let a_nan = S::zero().partial_cmp(&a).is_none();
    let b_nan = S::zero().partial_cmp(&b).is_none();
    match (a_nan, b_nan) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Greater,
        (false, true) => Ordering::Less,
        (false, false) => a.total_cmp(&b),
    }
}

#[derive(Clone, Copy)]
pub(crate) struct OrdS<S: Scalar>(pub S);

impl<S: Scalar> PartialEq for OrdS<S> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl<S: Scalar> Eq for OrdS<S> {}

impl<S: Scalar> PartialOrd for OrdS<S> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl<S: Scalar> Ord for OrdS<S> {
    fn cmp(&self, other: &Self) -> Ordering {
        cmp_distance(self.0, other.0)
    }
}

// ---- Layer assignment --------------------------------------------------

/// Assigns a random layer for a new node using exponential decay.
pub(crate) fn random_layer(m: usize) -> Result<u8> {
    let ml = 1.0 / (m as f64).ln();
    let r = crate::common::try_os_random_f64()?;
    let l = (-r.max(f64::MIN_POSITIVE).ln() * ml).floor() as u8;
    Ok(l.min(32))
}

// ---- Adjacency read abstraction ------------------------------------------

pub(super) type NodeSeeds<'a> = Box<dyn Iterator<Item = Result<u64>> + 'a>;

/// Read access to adjacency rows.  Implemented by the raw store (for
/// search paths) and by the staged transaction (for mutation paths,
/// where reads must observe the operation's own uncommitted writes).
pub(crate) trait AdjRead {
    fn neighbors_into(&self, layer: u8, id: u64, out: &mut Vec<u64>) -> Result<()>;

    /// Supplies live-node seeds for a read-only search that exhausts a component.
    /// Mutation searches retain the ordinary graph-only construction policy.
    fn fallback_nodes(&self) -> Result<Option<NodeSeeds<'_>>> {
        Ok(None)
    }
}

impl AdjRead for MapxRaw {
    fn neighbors_into(&self, layer: u8, id: u64, out: &mut Vec<u64>) -> Result<()> {
        out.clear();
        self.try_get_with(adj_key(layer, id), |raw| extend_neighbors(raw, out))?;
        Ok(())
    }
}

// ---- Adjacency key encoding --------------------------------------------

/// Compound key: `[TAG_ADJ][layer: u8][node_id: u64 BE]` = 10 bytes.
#[inline]
pub(crate) fn adj_key(layer: u8, node_id: u64) -> [u8; 10] {
    let mut buf = [0u8; 10];
    buf[0] = super::TAG_ADJ;
    buf[1] = layer;
    buf[2..10].copy_from_slice(&node_id.to_be_bytes());
    buf
}

/// Encode neighbor list as raw bytes (little-endian packed u64s).
pub(crate) fn encode_neighbors(neighbors: &[u64]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(neighbors.len() * 8);
    for &n in neighbors {
        buf.extend_from_slice(&n.to_le_bytes());
    }
    buf
}

/// Decode neighbor list from raw bytes.
pub(crate) fn decode_neighbors(bytes: &[u8]) -> Vec<u64> {
    bytes
        .as_chunks::<8>()
        .0
        .iter()
        .map(|chunk| u64::from_le_bytes(*chunk))
        .collect()
}

/// Get neighbors of a node at a given layer.
pub(crate) fn get_neighbors<A: AdjRead + ?Sized>(
    adj: &A,
    layer: u8,
    node_id: u64,
) -> Result<Vec<u64>> {
    let mut neighbors = Vec::new();
    adj.neighbors_into(layer, node_id, &mut neighbors)?;
    Ok(neighbors)
}

/// Appends complete little-endian neighbor IDs to reusable query scratch.
pub(super) fn extend_neighbors(row: &[u8], out: &mut Vec<u64>) -> Result<()> {
    let (chunks, tail) = row.as_chunks::<8>();
    if !tail.is_empty() {
        return Err(corrupt("invalid VecDex neighbor row width"));
    }
    out.extend(chunks.iter().map(|bytes| u64::from_le_bytes(*bytes)));
    Ok(())
}

// ---- Graph search ------------------------------------------------------

/// Upper bound on the nodes a filtered layer search evaluates.
///
/// A filtered search keeps expanding until it holds `ef` passing nodes, so a
/// predicate that (almost) nothing satisfies would otherwise walk the whole
/// connected graph. The cap bounds that worst case while leaving ordinary
/// selectivities untouched.
pub(crate) fn filter_visit_cap(ef: usize) -> usize {
    ef.saturating_mul(64).max(4096)
}

/// Greedy search within a single layer, returning the `ef` closest nodes.
///
/// When `filter` is `Some`, only nodes accepted by the predicate enter the
/// result set; rejected nodes still participate in graph traversal. The
/// frontier and termination rules are the standard ones evaluated against
/// the *passing* results, so the search keeps expanding (through rejected
/// bridge nodes) until it holds `ef` passing nodes and every remaining
/// candidate is farther than the worst of them — at most
/// [`filter_visit_cap`] evaluated nodes.
/// Public base-layer searches can supply lazy fallback seeds: an exhausted
/// component resumes from an unvisited node while the result set is underfull.
/// Restarts share the visited set and filter budget with ordinary traversal.
pub(super) fn search_scored_layer<S: Scalar, A: AdjRead + ?Sized>(
    mut distance_to: impl FnMut(u64) -> Result<Option<S>>,
    entry_points: &[u64],
    ef: usize,
    layer: u8,
    adj: &A,
    filter: Option<&dyn Fn(u64) -> Result<bool>>,
) -> Result<Vec<(S, u64)>> {
    let mut candidates: BinaryHeap<Reverse<(OrdS<S>, u64)>> = BinaryHeap::new();
    let mut result: BinaryHeap<(OrdS<S>, u64)> = BinaryHeap::new();
    let mut visited = HashSet::new();

    let passes = |id| filter.map_or(Ok(true), |f| f(id));
    let visit_cap = filter.map(|_| filter_visit_cap(ef));

    for &ep in entry_points {
        if visit_cap.is_some_and(|cap| visited.len() >= cap) {
            break;
        }
        if !visited.insert(ep) {
            continue;
        }
        if let Some(dist) = distance_to(ep)? {
            candidates.push(Reverse((OrdS(dist), ep)));
            if passes(ep)? {
                result.push((OrdS(dist), ep));
                if result.len() > ef {
                    result.pop();
                }
            }
        }
    }

    let mut neighbor_buf = Vec::new();
    // Most queries fill their beam through graph traversal. Only open the
    // ordered row scan if a component is exhausted before that happens.
    let mut fallback = None;
    let mut fallback_started = false;
    'search: loop {
        let next = match candidates.pop() {
            Some(next) => next,
            None => {
                if result.len() >= ef
                    || visit_cap.is_some_and(|cap| visited.len() >= cap)
                {
                    break;
                }
                if !fallback_started {
                    fallback = adj.fallback_nodes()?;
                    fallback_started = true;
                }
                let mut next = None;
                if let Some(nodes) = &mut fallback {
                    for item in nodes.by_ref() {
                        let id = item?;
                        if !visited.contains(&id) {
                            next = Some(id);
                            break;
                        }
                    }
                }
                let Some(id) = next else {
                    break;
                };
                visited.insert(id);
                let Some(dist) = distance_to(id)? else {
                    continue;
                };
                if passes(id)? {
                    result.push((OrdS(dist), id));
                }
                Reverse((OrdS(dist), id))
            }
        };
        let Reverse((OrdS(c_dist), c_id)) = next;
        // Stop when the nearest unexpanded candidate is farther than the
        // worst of `ef` results.
        if result.len() >= ef
            && let Some(&(OrdS(f_dist), _)) = result.peek()
            && cmp_distance(c_dist, f_dist) == Ordering::Greater
        {
            break;
        }

        if visit_cap.is_some_and(|cap| visited.len() >= cap) {
            break;
        }
        adj.neighbors_into(layer, c_id, &mut neighbor_buf)?;
        for &n_id in &neighbor_buf {
            if visit_cap.is_some_and(|cap| visited.len() >= cap) {
                break 'search;
            }
            if !visited.insert(n_id) {
                continue;
            }
            let Some(n_dist) = distance_to(n_id)? else {
                continue;
            };
            // Skip neighbors farther than the worst result once `ef`
            // results are held.
            let worse_than_worst = result.len() >= ef
                && result.peek().is_some_and(|&(OrdS(f), _)| {
                    cmp_distance(n_dist, f) != Ordering::Less
                });
            if worse_than_worst {
                continue;
            }

            candidates.push(Reverse((OrdS(n_dist), n_id)));
            if passes(n_id)? {
                result.push((OrdS(n_dist), n_id));
                if result.len() > ef {
                    result.pop();
                }
            }
        }
    }

    let mut out: Vec<(S, u64)> =
        result.into_iter().map(|(OrdS(d), id)| (d, id)).collect();
    out.sort_by(|a, b| cmp_distance(a.0, b.0));
    Ok(out)
}

// ---- Neighbor selection ------------------------------------------------

/// Select the M nearest neighbors from candidates (simple heuristic).
#[cfg(test)]
pub(crate) fn select_neighbors_simple<S: Scalar>(
    candidates: &[(S, u64)],
    m: usize,
) -> Vec<u64> {
    let mut sorted: Vec<_> = candidates.to_vec();
    sorted.sort_by(|a, b| cmp_distance(a.0, b.0));
    sorted.iter().take(m).map(|&(_, id)| id).collect()
}

/// Connectivity-aware neighbor selection (HNSW paper Algorithm 4).
///
/// Prefers neighbors that are diverse in direction rather than just closest.
/// For each candidate (in distance order), it is selected only if it is
/// closer to the query than to any already-selected neighbor.
pub(crate) fn select_neighbors_heuristic<S: Scalar, D: DistanceMetric<S>>(
    metric: &D,
    candidates: &[(S, u64)],
    m: usize,
    get_vector: &dyn Fn(u64) -> Result<Option<Rc<Vec<S>>>>,
) -> Result<Vec<u64>> {
    let mut sorted: Vec<_> = candidates.to_vec();
    sorted.sort_by(|a, b| cmp_distance(a.0, b.0));

    let capacity = m.min(candidates.len());
    let mut selected: Vec<(S, u64)> = Vec::with_capacity(capacity);
    let mut selected_vecs: Vec<Rc<Vec<S>>> = Vec::with_capacity(capacity);

    for &(dist_to_query, cand_id) in &sorted {
        if selected.len() >= m {
            break;
        }
        let Some(cand_vec) = get_vector(cand_id)? else {
            continue;
        };

        // Check: is this candidate closer to query than to any selected neighbor?
        let mut is_diverse = true;
        for sel_vec in &selected_vecs {
            let dist_to_sel = metric.distance(&cand_vec, sel_vec);
            if cmp_distance(dist_to_sel, dist_to_query) == Ordering::Less {
                is_diverse = false;
                break;
            }
        }

        if is_diverse {
            selected_vecs.push(cand_vec);
            selected.push((dist_to_query, cand_id));
        }
    }

    // If heuristic didn't fill m slots, pad with closest remaining.
    if selected.len() < m {
        let mut selected_ids: HashSet<u64> =
            selected.iter().map(|&(_, id)| id).collect();
        for &(_, cand_id) in &sorted {
            if selected.len() >= m {
                break;
            }
            if selected_ids.insert(cand_id) {
                selected.push((S::zero(), cand_id));
            }
        }
    }

    Ok(selected.iter().map(|&(_, id)| id).collect())
}

/// Prune a neighbor slice to at most `m_max` entries using the diversity
/// heuristic (Algorithm 4), matching the selection strategy used during
/// insert.
///
/// Pure computation: returns `None` when nothing needs pruning, else
/// `(pruned_list, evicted_ids)` for the caller to write back.
pub(crate) fn prune_neighbors<S: Scalar, D: DistanceMetric<S>>(
    metric: &D,
    node_id: u64,
    neighbors: &[u64],
    m_max: usize,
    get_vector: &dyn Fn(u64) -> Result<Option<Rc<Vec<S>>>>,
) -> Result<Option<(Vec<u64>, Vec<u64>)>> {
    if neighbors.len() <= m_max {
        return Ok(None);
    }
    let Some(node_vec) = get_vector(node_id)? else {
        return Ok(None);
    };
    let mut scored = Vec::with_capacity(neighbors.len());
    for &id in neighbors {
        if let Some(vector) = get_vector(id)? {
            scored.push((metric.distance(&node_vec, &vector), id));
        }
    }
    let pruned = select_neighbors_heuristic::<S, D>(metric, &scored, m_max, get_vector)?;
    let evicted = neighbors
        .iter()
        .copied()
        .filter(|n| !pruned.contains(n))
        .collect();
    Ok(Some((pruned, evicted)))
}

/// Fetches `(node_id, layer)` adjacency from `adj` and delegates to
/// [`prune_neighbors`].
pub(crate) fn prune_selection<S: Scalar, D: DistanceMetric<S>, A: AdjRead + ?Sized>(
    metric: &D,
    node_id: u64,
    layer: u8,
    m_max: usize,
    adj: &A,
    get_vector: &dyn Fn(u64) -> Result<Option<Rc<Vec<S>>>>,
) -> Result<Option<(Vec<u64>, Vec<u64>)>> {
    let neighbors = get_neighbors(adj, layer, node_id)?;
    prune_neighbors(metric, node_id, &neighbors, m_max, get_vector)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn adj_key_roundtrip() {
        let key = adj_key(3, 0xDEAD_BEEF_CAFE_BABE);
        assert_eq!(key[0], super::super::TAG_ADJ);
        assert_eq!(key[1], 3);
        let id = u64::from_be_bytes(key[2..10].try_into().unwrap());
        assert_eq!(id, 0xDEAD_BEEF_CAFE_BABE);
    }

    #[test]
    fn neighbor_encoding_roundtrip() {
        let neighbors = vec![1, 2, 3, u64::MAX, 0];
        let encoded = encode_neighbors(&neighbors);
        let decoded = decode_neighbors(&encoded);
        assert_eq!(neighbors, decoded);
    }

    #[test]
    fn select_neighbors_simple_picks_closest() {
        let candidates = vec![(0.5f32, 1), (0.1, 2), (0.9, 3), (0.3, 4)];
        let selected = select_neighbors_simple(&candidates, 2);
        assert_eq!(selected, vec![2, 4]);
    }

    #[test]
    fn random_layer_distribution() {
        let mut counts = [0u32; 33];
        for _ in 0..10000 {
            let l = random_layer(16).unwrap() as usize;
            counts[l] += 1;
        }
        assert!(counts[0] > counts[1]);
        assert!(counts[1] >= counts[2]);
    }
}

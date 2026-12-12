//! Version-store publication and verified reference checkpoints.

use super::*;
use crate::versioned::{
    BranchId, Commit, CommitId,
    store::{
        BranchHead, COMMIT, HEAD, Header, REFS, REFS_CHUNK_END, RETIRED, RefDescriptor,
        STAGE, record_id, ref_chunk_key, row,
    },
};
use std::collections::BTreeMap;
use vsdb_core::basic::mapx_raw::{MapxRawBatch, MapxRawReadView};

/// Structural writers are serialized by the version store's alias contract.
struct HistoryPublication<'a>(&'a TreeRuntime);

pub(crate) enum FailedPublish {
    Unpublished,
    AmbiguousStaged {
        staged: Vec<NodeId>,
        start: u64,
        end: u64,
    },
}

impl<'a> HistoryPublication<'a> {
    fn begin(runtime: &'a TreeRuntime, target_generation: u64) -> Self {
        // If a reader observes the next writer's target, it must also
        // observe the end of the preceding publication on its final check.
        runtime
            .history_target_generation
            .store(target_generation, Ordering::Release);
        runtime.history_sequence.fetch_add(1, Ordering::AcqRel);
        Self(runtime)
    }
}

impl Drop for HistoryPublication<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.0.refs.lock().heads.clear();
        }
        self.0.history_sequence.fetch_add(1, Ordering::Release);
    }
}

fn batch_with_rows(
    nodes: &mut MapxRaw,
    rows: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
) -> MapxRawBatch<'_> {
    let mut batch = nodes.batch();
    for (key, value) in rows {
        match value {
            Some(bytes) => batch.insert(key, bytes),
            None => batch.remove(key),
        }
    }
    batch
}

fn submit_publication(submit: impl FnOnce() -> Result<()>) -> Result<()> {
    #[cfg(test)]
    crate::versioned::test::before_tree_publication()?;
    submit()?;
    #[cfg(test)]
    crate::versioned::test::after_tree_publication()?;
    Ok(())
}

impl PersistentBTree {
    pub(crate) fn version_store(nodes: MapxRaw, next_id: u64) -> Self {
        let runtime = tree_runtime(
            nodes.instance_id(),
            next_id,
            nodes.namespace().mem_budget_bytes(),
            RefState {
                counts: HashMap::new(),
                edges: HashMap::new(),
                zombies: HashSet::new(),
                pins: HashMap::new(),
                heads: HashMap::new(),
                tip_cache: TipCache::default(),
                deferred: Some(Vec::new()),
                ready: true,
                poisoned: false,
                sweep_pending: false,
                epoch: 0,
                ambiguous_staged: Vec::new(),
            },
        );
        Self {
            nodes,
            runtime,
            pending: HashMap::new(),
            pending_bytes: 0,
            stage: Some(Vec::new()),
            staged_start: None,
        }
    }

    pub(crate) fn begin_staged_build(&mut self) {
        debug_assert!(self.pending.is_empty());
        debug_assert!(self.stage.as_ref().is_some_and(Vec::is_empty));
        self.staged_start = Some(self.next_id());
    }

    pub(crate) fn abandon_staged(&mut self) {
        self.pending.clear();
        self.pending_bytes = 0;
        let start = self.staged_start.take();
        let staged = std::mem::take(self.stage.as_mut().expect("version store"));
        if staged.is_empty() {
            return;
        }
        let start = start.expect("staged rows require a recorded build start");
        let end = self.next_id();
        let mut batch = self.nodes.batch();
        for &id in &staged {
            batch.remove(row(STAGE, id));
        }
        #[cfg(test)]
        let injected_failure = crate::versioned::test::take_staged_cleanup_failure();
        if start < end {
            self.runtime.page_cache.remove_serial_range(start, end);
            for (class, class_end) in [
                (0, [0x10u8, 0x40, 0, 0, 0, 0, 0, 0, 0].as_slice()),
                (LEAF, [0x10u8, 0x80, 0, 0, 0, 0, 0, 0, 0].as_slice()),
                (BLOB_LEAF, [0x10u8, 0xC0, 0, 0, 0, 0, 0, 0, 0].as_slice()),
                (BLOB, [0x13u8].as_slice()),
            ] {
                let lo = object_key(class | start);
                if end < LEAF {
                    let hi = object_key(class | end);
                    batch.delete_range(&lo, &hi);
                } else {
                    batch.delete_range(&lo, class_end);
                }
            }
        }
        #[cfg(test)]
        if injected_failure {
            // Simulate a cleanup batch that failed before applying: the
            // object and marker rows above remain durable.
            self.defer_ambiguous_staged(staged, start, end);
            return;
        }
        if batch.commit().is_err() {
            self.defer_ambiguous_staged(staged, start, end);
        }
    }

    pub(crate) fn mark_refs_poisoned(&self) {
        self.runtime.refs.lock().poison();
    }

    pub(crate) fn ensure_healthy_refs(&self) -> Result<()> {
        if self.runtime.refs.lock().poisoned {
            self.runtime.restore_visible_refs(&self.nodes.reader())?;
        }
        Ok(())
    }

    pub(crate) fn restore_visible_refs(&self) -> Result<()> {
        self.runtime.restore_visible_refs(&self.nodes.reader())
    }

    pub(crate) fn defer_ambiguous_staged(
        &self,
        staged: Vec<NodeId>,
        start: u64,
        end: u64,
    ) {
        // The count map still contains every object allocated by the
        // abandoned build (with a zero reference count, plus in-build child
        // edges), so it cannot distinguish live ownership from build-local
        // pages. Force the next recount to derive ownership from the
        // published roots before scheduling removals for this range.
        let mut refs = self.runtime.refs.lock();
        refs.poison();
        refs.ambiguous_staged.push((staged, start, end));
    }

    pub(crate) fn next_id(&self) -> u64 {
        self.runtime.next_id.load(Ordering::Acquire)
    }

    pub(crate) fn check_ceiling(&self, next: u64) -> Result<()> {
        check_nodes_ceiling(&self.nodes, next, |id| VsdbError::Corrupt {
            detail: format!("object ID {id} exceeds allocation ceiling {next}"),
        })
    }

    pub(super) fn flush_stage(&mut self) -> Result<()> {
        if self.pending.is_empty() {
            return Ok(());
        }
        let mut hdr = Header::get(&self.nodes)?;
        hdr.next_id = self.next_id();
        // Sort by allocation serial: every dependency precedes its page.
        // One unusually large blob occupies a chunk of its own.
        let mut pages: Vec<_> = self.pending.drain().collect();
        pages.sort_unstable_by_key(|(id, _)| id & !CLASS_MASK);
        let mut pages = pages.into_iter().peekable();
        while pages.peek().is_some() {
            let mut batch = self.nodes.batch();
            let mut roots = HashSet::new();
            let mut size = 0;
            while let Some((id, raw)) =
                pages.next_if(|(_, raw)| size == 0 || size + raw.len() + 9 <= 16 << 20)
            {
                size += raw.len() + 9;
                roots.insert(id);
                if id & CLASS_MASK != BLOB {
                    for child in Node::decode_children(&raw) {
                        roots.remove(&child);
                    }
                }
                batch.insert(object_key(id), raw);
            }
            batch.insert([0], hdr.bytes());
            for &id in &roots {
                batch.insert(row(STAGE, id), []);
            }
            self.stage
                .as_mut()
                .expect("missing stage tracker")
                .extend(roots);
            batch.commit()?;
        }
        self.pending_bytes = 0;
        Ok(())
    }

    /// Repair catalog rows without consulting a possibly poisoned reference
    /// graph or draining its queued page deletions. Recovery sweeps pages
    /// after the rows are durable and accounts for pins acquired during sync.
    pub(crate) fn publish_repair_rows(
        &mut self,
        rows: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
        generation: u64,
    ) -> Result<()> {
        let batch = batch_with_rows(&mut self.nodes, rows);
        let _publication = HistoryPublication::begin(&self.runtime, generation);
        submit_publication(|| batch.commit_sync())
            .inspect_err(|_| self.mark_refs_poisoned())
    }

    pub(crate) fn publish(
        &mut self,
        rows: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
        head_updates: &[(BranchId, Option<BranchHead>)],
        acquire: &[NodeId],
        retire: &[NodeId],
        sync_generation: Option<u64>,
    ) -> StdResult<(), (VsdbError, FailedPublish)> {
        let shared = Arc::strong_count(&self.runtime) > 1;
        for &id in acquire {
            self.acquire_node(id);
        }
        let mut dead = self.runtime.refs.lock().drain_deferred();
        let previously_dead = dead.len();
        let mut dead_internal = Vec::new();
        // With a unique runtime, no reader can capture the prior head, so
        // compute its cascade before issuing the single publication batch.
        if !shared {
            let mut refs = self.runtime.refs.lock();
            for &id in retire {
                for dead_id in refs.release(id) {
                    if dead_id & CLASS_MASK == 0 {
                        dead_internal.push(dead_id);
                    }
                    dead.push(object_key(dead_id).to_vec());
                }
            }
        }
        let mut batch = batch_with_rows(&mut self.nodes, rows);
        for (id, raw) in &self.pending {
            batch.insert(object_key(*id), raw);
        }
        for key in &dead {
            batch.remove(key);
        }
        for &id in self.stage.as_deref().unwrap_or_default() {
            batch.remove(row(STAGE, id));
        }
        if shared {
            for &id in retire.iter().filter(|&&id| id != EMPTY_ROOT) {
                batch.insert(row(RETIRED, id), []);
            }
        }
        // Only synchronous publications create, retire, or edit commit records.
        // Deferred removals in ordinary working batches are tree objects or
        // retired-root markers. Their branch's committed head remains the same.
        let _publication = sync_generation
            .map(|generation| HistoryPublication::begin(&self.runtime, generation));
        let mut submitted = false;
        let result = submit_publication(|| {
            submitted = true;
            if sync_generation.is_some() {
                batch.commit_sync()
            } else {
                batch.commit()
            }
        });
        if let Err(err) = result {
            {
                let mut refs = self.runtime.refs.lock();
                refs.poison();
                refs.restore_deferred(dead.into_iter().take(previously_dead));
            }
            drop(_publication);
            let ambiguous = submitted
                && matches!(
                    err,
                    VsdbError::Storage {
                        kind: vsdb_core::StorageErrorKind::Io,
                        ..
                    } | VsdbError::Io(_)
                );
            let cleanup = if ambiguous {
                self.pending.clear();
                self.pending_bytes = 0;
                let start = self.staged_start.take();
                let staged = std::mem::take(self.stage.as_mut().expect("version store"));
                match start {
                    Some(start) if !staged.is_empty() => {
                        FailedPublish::AmbiguousStaged {
                            staged,
                            start,
                            end: self.next_id(),
                        }
                    }
                    _ => FailedPublish::Unpublished,
                }
            } else {
                self.abandon_staged();
                FailedPublish::Unpublished
            };
            return Err((err, cleanup));
        }
        self.pending.clear();
        self.pending_bytes = 0;
        self.staged_start = None;
        self.stage.as_mut().unwrap().clear();

        if shared || !head_updates.is_empty() {
            let mut refs = self.runtime.refs.lock();
            for &(branch, head) in head_updates {
                refs.set_head(branch, head);
            }
            if shared {
                for &id in retire.iter().filter(|&&id| id != EMPTY_ROOT) {
                    let released = refs.release(id);
                    let deferred = refs.deferred.get_or_insert_with(Vec::new);
                    for dead_id in released {
                        if dead_id & CLASS_MASK == 0 {
                            dead_internal.push(dead_id);
                        }
                        deferred.push(object_key(dead_id).to_vec());
                    }
                    if refs.pins.contains_key(&id) {
                        refs.mark_zombie(id);
                    } else {
                        refs.deferred
                            .get_or_insert_with(Vec::new)
                            .push(row(RETIRED, id).to_vec());
                    }
                }
                refs.retain_unpinned_deferred();
            }
        }
        for id in dead_internal {
            self.runtime.page_cache.remove(id);
        }
        Ok(())
    }
}

impl PersistentBTree {
    pub(crate) fn ref_checkpoint(&self, generation: u64) -> Result<Vec<u8>> {
        use sha3::{Digest, Keccak256};
        let refs = self.runtime.refs.lock();
        let mut state = RefState {
            counts: refs.counts.clone(),
            edges: refs.edges.clone(),
            zombies: HashSet::new(),
            ready: true,
            poisoned: false,
            sweep_pending: false,
            epoch: 0,
            ambiguous_staged: Vec::new(),
            pins: HashMap::new(),
            heads: HashMap::new(),
            tip_cache: TipCache::default(),
            deferred: None,
        };
        // Pin-only roots must not become durable owners.
        for (&root, &pins) in &refs.pins {
            for _ in 0..pins {
                state.release(root);
            }
        }
        drop(refs);
        let mut raw = Vec::with_capacity(32 + 16 + state.counts.len() * 16);
        raw.extend_from_slice(&generation.to_le_bytes());
        raw.extend_from_slice(&self.instance_id().map_id.to_le_bytes());
        for (id, n) in state.counts {
            if n == 0 {
                continue;
            }
            raw.extend_from_slice(&id.to_le_bytes());
            raw.extend_from_slice(&n.to_le_bytes());
            if matches!(id & CLASS_MASK, 0 | BLOB_LEAF) {
                let edges = state.edges.remove(&id).unwrap_or_default();
                raw.push(u8::try_from(edges.len()).expect("B+ tree fanout overflow"));
                for c in edges {
                    raw.extend_from_slice(&c.to_le_bytes());
                }
            }
        }
        let sum = Keccak256::digest(&raw);
        raw.extend_from_slice(&sum);
        Ok(raw)
    }

    pub(crate) fn load_refs(
        &mut self,
        raw: &[u8],
        gen_num: u64,
        next_id: u64,
        roots: &[NodeId],
    ) -> Option<usize> {
        use sha3::{Digest, Keccak256};
        if !self.runtime.refs.lock().ambiguous_staged.is_empty() {
            return None;
        }
        let (mut data, sum) = raw.split_at_checked(raw.len().checked_sub(32)?)?;
        if Keccak256::digest(data).as_slice() != sum {
            return None;
        }
        let generation = u64::from_le_bytes(data.split_off(..8)?.try_into().ok()?);
        let map = u64::from_le_bytes(data.split_off(..8)?.try_into().ok()?);
        if gen_num != generation || map != self.instance_id().map_id {
            return None;
        }
        let ceiling = next_id.min(self.next_id());
        let mut counts = HashMap::new();
        while !data.is_empty() {
            let id = u64::from_le_bytes(data.split_off(..8)?.try_into().ok()?);
            let ref_count = u32::from_le_bytes(data.split_off(..4)?.try_into().ok()?);
            if id & !CLASS_MASK == 0 || id & !CLASS_MASK >= ceiling || ref_count == 0 {
                return None;
            }
            let mut children = Vec::new();
            if matches!(id & CLASS_MASK, 0 | BLOB_LEAF) {
                let &n = data.split_off_first()?;
                let valid_len = if id & CLASS_MASK == 0 {
                    (2..=MAX_KEYS + 1).contains(&(n as usize))
                } else {
                    (1..=MAX_KEYS).contains(&(n as usize))
                };
                if !valid_len {
                    return None;
                }
                for _ in 0..n {
                    let child =
                        u64::from_le_bytes(data.split_off(..8)?.try_into().ok()?);
                    if child & !CLASS_MASK == 0
                        || child & !CLASS_MASK >= id & !CLASS_MASK
                        || (id & CLASS_MASK == BLOB_LEAF) != (child & CLASS_MASK == BLOB)
                    {
                        return None;
                    }
                    children.push(child);
                }
            }
            if counts
                .insert(
                    id,
                    NodeRef {
                        ref_count,
                        children,
                    },
                )
                .is_some()
            {
                return None;
            }
        }
        let mut expected = HashMap::<NodeId, u32>::new();
        for id in roots
            .iter()
            .filter(|&&id| id != EMPTY_ROOT)
            .chain(counts.values().flat_map(|v| v.children.iter()))
        {
            let count = expected.entry(*id).or_default();
            *count = count.checked_add(1)?;
        }
        if expected.len() != counts.len()
            || counts
                .iter()
                .any(|(id, v)| expected.get(id) != Some(&v.ref_count))
        {
            return None;
        }
        let n = counts.len();
        let mut refs = self.runtime.refs.lock();
        self.count_nodes(&mut counts, refs.pins.iter().map(|(&id, &pins)| (id, pins)))
            .ok()?;
        refs.install(counts);
        Some(n)
    }
}

/// Largest reference-checkpoint payload written as one `REFS` row. It leaves
/// ample room for the 8-byte physical prefix and the five-byte chunk key
/// inside the storage engine's point-entry limit; larger graphs use ordered
/// chunks.
pub(crate) const REFS_CHUNK_MAX: usize = 8 * 1024 * 1024;

#[cfg(test)]
thread_local! {
    static REFS_CHUNK_LIMIT: std::cell::Cell<Option<usize>> =
        const { std::cell::Cell::new(None) };
}

/// Overrides the chunk boundary for a focused multi-chunk fixture. Tests run
/// on their own threads, and the writer and cold reopen stay on that thread.
#[cfg(test)]
pub(crate) fn set_refs_chunk_limit(limit: Option<usize>) {
    REFS_CHUNK_LIMIT.with(|slot| slot.set(limit));
}

fn refs_chunk_limit() -> usize {
    #[cfg(test)]
    if let Some(limit) = REFS_CHUNK_LIMIT.with(std::cell::Cell::get) {
        return limit.clamp(1, REFS_CHUNK_MAX);
    }
    REFS_CHUNK_MAX
}

impl PersistentBTree {
    /// Durably publishes the reference checkpoint. A small graph keeps the
    /// single-row encoding; a larger one is split into ordered chunks with a
    /// short descriptor at `REFS`. Chunk replacements, stale-chunk deletions
    /// and deferred removals share one synchronous batch, so a reopen either
    /// sees the whole checkpoint or rejects it and recounts.
    pub(crate) fn flush_refs(&mut self, bytes: Vec<u8>) -> Result<()> {
        let mut batch = self.nodes.batch();
        let limit = refs_chunk_limit();
        if bytes.len() <= limit {
            batch.insert(REFS, &bytes);
            batch.delete_range(&ref_chunk_key(0), &REFS_CHUNK_END);
        } else {
            let overflow = || VsdbError::Corrupt {
                detail: "version checkpoint chunk count overflow".into(),
            };
            let mut chunks = 0u32;
            for (i, chunk) in bytes.chunks(limit).enumerate() {
                let index = u32::try_from(i).map_err(|_| overflow())?;
                batch.insert(ref_chunk_key(index), chunk);
                chunks = index.checked_add(1).ok_or_else(overflow)?;
            }
            let descriptor = RefDescriptor {
                chunks,
                total_len: bytes.len() as u64,
            };
            batch.insert(REFS, descriptor.bytes());
            batch.delete_range(&ref_chunk_key(chunks), &REFS_CHUNK_END);
        }
        // Drain only after every fallible step above can no longer return
        // early: an uncommitted deferred row must stay queued, not be dropped.
        let dead = self.runtime.refs.lock().drain_deferred();
        for key in &dead {
            batch.remove(key);
        }
        if let Err(error) = batch.commit_sync() {
            self.runtime.refs.lock().restore_deferred(dead);
            return Err(error);
        }
        Ok(())
    }

    /// Reads the full checkpoint bytes, reassembling ordered chunks. Returns
    /// `None` when a chunk is missing, truncated or outside the declared
    /// bounds, so the caller recounts instead of trusting a partial graph.
    pub(crate) fn read_ref_checkpoint(&self) -> Result<Option<Vec<u8>>> {
        // One committed view covers the descriptor and every chunk, so a
        // concurrent flush cannot mix the two generations. A torn or damaged
        // checkpoint reports `None` and the caller recounts.
        let view = self.nodes.read_view();
        let Some(raw) = view.try_get_with(REFS, |raw| Ok(raw.to_vec()))? else {
            return Ok(None);
        };
        let Some(descriptor) = RefDescriptor::parse(&raw) else {
            return Ok(Some(raw));
        };
        // Bound the descriptor before trusting it: every chunk is at most
        // `REFS_CHUNK_MAX`, and the whole checkpoint must fit in memory as a
        // `usize`.
        let max_len = u64::from(descriptor.chunks).saturating_mul(REFS_CHUNK_MAX as u64);
        if descriptor.total_len == 0 || descriptor.total_len > max_len {
            return Ok(None);
        }
        let Ok(capacity) = usize::try_from(descriptor.total_len) else {
            return Ok(None);
        };
        // The descriptor is unauthenticated, so never reserve its declared
        // size up front: a corrupt 18-byte row can name petabytes and make a
        // plain allocation abort. Grow only as real chunks arrive, stop at
        // the declared size, and treat an allocation failure like any other
        // inconsistent checkpoint.
        let mut bytes = Vec::new();
        for index in 0..descriptor.chunks {
            let Some(chunk) =
                view.try_get_with(ref_chunk_key(index), |raw| Ok(raw.to_vec()))?
            else {
                return Ok(None);
            };
            if chunk.len() > REFS_CHUNK_MAX
                || chunk.len() > capacity.saturating_sub(bytes.len())
            {
                return Ok(None);
            }
            if bytes.try_reserve(chunk.len()).is_err() {
                return Ok(None);
            }
            bytes.extend_from_slice(&chunk);
        }
        if bytes.len() as u64 != descriptor.total_len {
            return Ok(None);
        }
        Ok(Some(bytes))
    }
}

impl PersistentBTree {
    pub(crate) fn verify_pages(&self, counts: &HashMap<NodeId, NodeRef>) -> Result<()> {
        struct Span {
            height: u32,
            first: Vec<u8>,
            last: Vec<u8>,
            len: usize,
        }
        let mut pages = HashMap::<NodeId, Span>::new();
        let mut ids: Vec<_> = counts
            .keys()
            .copied()
            .filter(|id| id & CLASS_MASK != BLOB)
            .collect();
        ids.sort_unstable_by_key(|id| id & !CLASS_MASK);
        for id in ids {
            let invalid = || VsdbError::Corrupt {
                detail: format!("invalid child ordering or occupancy at page {id}"),
            };
            let raw = self
                .nodes
                .try_get_with(object_key(id), |bytes| Ok(bytes.to_vec()))?
                .ok_or_else(invalid)?;
            let page = NodeView::open(&raw)?;
            if page.len == 0 {
                return Err(invalid());
            }
            let span = if page.leaf {
                Span {
                    height: 0,
                    first: page.key(0).to_vec(),
                    last: page.key(page.len - 1).to_vec(),
                    len: page.len,
                }
            } else {
                let first = pages.get(&page.child(0)).ok_or_else(invalid)?;
                let mut left = first;
                for i in 0..page.len {
                    let right = pages.get(&page.child(i + 1)).ok_or_else(invalid)?;
                    let sep = page.key(i);
                    if first.height != right.height
                        || left.len < MIN_KEYS
                        || right.len < MIN_KEYS
                        || left.last.as_slice() >= sep
                        || right.first.as_slice() < sep
                    {
                        return Err(invalid());
                    }
                    left = right;
                }
                Span {
                    height: first.height + 1,
                    first: first.first.clone(),
                    last: left.last.clone(),
                    len: page.len,
                }
            };
            pages.insert(id, span);
        }
        Ok(())
    }
}

pub(super) fn check_nodes_ceiling(
    nodes: &MapxRaw,
    next: u64,
    corrupt: impl Fn(u64) -> VsdbError,
) -> Result<()> {
    // The exclusive ceiling can be one past the last 62-bit serial.
    if next == LEAF {
        return Ok(());
    }
    for class in [0, LEAF, BLOB_LEAF, BLOB] {
        let first = object_key(class | next);
        let max = object_key(class | !CLASS_MASK);
        // Search only the unallocated interval. A truncated key at its end
        // must not hide a real object whose serial could be handed out again.
        let mut cursor = nodes.try_range(first..=max)?;
        while let Some((key, _)) = cursor.try_step_prev()? {
            if let Some(id) = object_id(key) {
                return Err(corrupt(id));
            }
        }
    }
    Ok(())
}

impl TreeRuntime {
    pub(crate) fn lock_healthy_refs(
        &self,
        nodes: &MapxRawReader,
    ) -> Result<parking_lot::MutexGuard<'_, RefState>> {
        loop {
            {
                let refs = self.refs.lock();
                if !refs.poisoned {
                    return Ok(refs);
                }
            }
            self.restore_visible_refs(nodes)?;
        }
    }

    pub(crate) fn restore_visible_refs(&self, nodes: &MapxRawReader) -> Result<()> {
        // The view is counted outside the lock. Another caller may install
        // first, after which the writer can allocate and publish; a later
        // failure can poison again. Only the state this recount started
        // from may be replaced.
        let epoch = {
            let refs = self.refs.lock();
            if !refs.poisoned {
                return Ok(());
            }
            refs.epoch
        };
        let view = nodes.read_view();
        let mut roots = Vec::new();
        let mut heads = view.try_range([HEAD].as_slice()..[HEAD + 1].as_slice())?;
        while let Some((k, v)) = heads.try_step_next()? {
            record_id(k)?;
            roots.push(BranchHead::decode(v)?.dirty_root);
        }
        drop(heads);

        let mut commits =
            view.try_range([COMMIT].as_slice()..[COMMIT + 1].as_slice())?;
        while let Some((k, v)) = commits.try_step_next()? {
            let id = CommitId::from_raw(record_id(k)?);
            // Only roots matter here. Recovery reclaims unreachable rows
            // whose parent links are stale.
            roots.push(Commit::decode_row(id, v)?.root);
        }
        drop(commits);

        let mut retired_on_disk = Vec::new();
        let mut retired =
            view.try_range([RETIRED].as_slice()..[RETIRED + 1].as_slice())?;
        while let Some((k, _)) = retired.try_step_next()? {
            retired_on_disk.push(record_id(k)?);
        }
        drop(retired);

        let mut counts = HashMap::new();
        count_nodes_in_view(&view, &mut counts, roots.into_iter().map(|id| (id, 1)))?;

        #[cfg(test)]
        super::test::before_recount_install();
        let mut refs = self.refs.lock();
        if refs.epoch != epoch {
            return Ok(());
        }
        count_nodes_in_view(
            &view,
            &mut counts,
            refs.pins.iter().map(|(&id, &pins)| (id, pins)),
        )?;

        let mut new_zombies = HashSet::new();
        let mut extra_deferred = Vec::new();
        let mut dead_internal = Vec::new();
        let mut visited_retired = HashSet::new();
        for zroot in retired_on_disk {
            if refs.pins.contains_key(&zroot) {
                new_zombies.insert(zroot);
            } else if !refs.sweep_pending {
                collect_unowned_subtree(
                    &view,
                    &counts,
                    zroot,
                    &mut visited_retired,
                    &mut extra_deferred,
                    &mut dead_internal,
                )?;
                extra_deferred.push(row(RETIRED, zroot).to_vec());
            }
        }

        if !refs.sweep_pending {
            let live_counts: HashMap<NodeId, u32> =
                counts.iter().map(|(&id, v)| (id, v.ref_count)).collect();
            for (staged, start, end) in &refs.ambiguous_staged {
                let (deferred, internal) =
                    collect_unowned_staged(&view, &live_counts, staged, *start, *end)?;
                extra_deferred.extend(deferred);
                dead_internal.extend(internal);
            }
            refs.ambiguous_staged.clear();
        }
        if !extra_deferred.is_empty() {
            refs.deferred
                .get_or_insert_with(Vec::new)
                .extend(extra_deferred);
        }
        refs.replace_zombies(new_zombies);
        refs.install(counts);
        drop(refs);
        for id in dead_internal {
            self.page_cache.remove(id);
        }
        Ok(())
    }
}

pub(super) fn count_nodes_in_view(
    view: &MapxRawReadView<'_>,
    counts: &mut HashMap<NodeId, NodeRef>,
    roots: impl Iterator<Item = (NodeId, u32)>,
) -> Result<()> {
    count_nodes_with(counts, roots, |id| {
        view.try_get_with(object_key(id), |raw| {
            PersistentBTree::checked_edges(id, raw)
        })
    })
}

fn collect_unowned_subtree(
    view: &MapxRawReadView<'_>,
    counts: &HashMap<NodeId, NodeRef>,
    root: NodeId,
    visited: &mut HashSet<NodeId>,
    deferred: &mut Vec<Vec<u8>>,
    dead_internal: &mut Vec<NodeId>,
) -> Result<()> {
    let mut stack = vec![root];
    while let Some(id) = stack.pop() {
        if id == EMPTY_ROOT || counts.contains_key(&id) || !visited.insert(id) {
            continue;
        }
        if let Some(children) = view.try_get_with(object_key(id), |raw| {
            PersistentBTree::checked_edges(id, raw)
        })? {
            if id & CLASS_MASK == 0 {
                dead_internal.push(id);
            }
            deferred.push(object_key(id).to_vec());
            stack.extend(children);
        }
    }
    Ok(())
}

fn collect_unowned_staged(
    view: &MapxRawReadView<'_>,
    counts: &HashMap<NodeId, u32>,
    staged: &[NodeId],
    start: u64,
    end: u64,
) -> Result<(Vec<Vec<u8>>, Vec<NodeId>)> {
    let mut deferred: Vec<Vec<u8>> =
        staged.iter().map(|&id| row(STAGE, id).to_vec()).collect();
    let mut dead_internal = Vec::new();
    if start < end {
        for class in [0, LEAF, BLOB_LEAF, BLOB] {
            let lo = object_key(class | start);
            let hi = object_key(class | end.saturating_sub(1).min(!CLASS_MASK));
            let mut cursor = view.try_range(lo.as_slice()..=hi.as_slice())?;
            while let Some((k, _)) = cursor.try_step_next()? {
                match object_id(k) {
                    Some(id) if counts.contains_key(&id) => {}
                    Some(id) => {
                        if id & CLASS_MASK == 0 {
                            dead_internal.push(id);
                        }
                        deferred.push(k.to_vec());
                    }
                    None => deferred.push(k.to_vec()),
                }
            }
        }
    }
    Ok((deferred, dead_internal))
}

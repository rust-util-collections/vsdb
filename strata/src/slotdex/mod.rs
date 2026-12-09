//! Paged queries and counts over ordered slot ranges.
//!
//! [`SlotDex`] indexes unique (slot, key) pairs. Per-slot counts and coarser
//! tier counts let `page` skip to an offset. `Order` controls slot order and
//! keys within each slot remain ascending.
//!
//! # Storage layout
//!
//! A leading tag byte separates three row types in one [`vsdb_core::MapxRaw`].
//!
//! ```text
//! [0x00 | slot_be | key_be]      -> []        one row per entry
//! [0x01 | level:u8 | floor_be]   -> u64 LE    bucket counts
//! [0x02]                         -> [total, generation] (two u64 LE)
//! ```
//!
//! Level `0` holds per-slot entry counts. Level `l >= 1` groups slots
//! in buckets of width `tier_capacity^l`. Each mutation,
//! including an entire `insert_batch` call, commits related rows in one
//! atomic engine batch.
//! Recovery hydrates runtime caches; it does not rebuild persistent counts.
//! Callers can split large imports across calls to bound temporary memory;
//! earlier calls remain committed if a later call fails. Atomicity does not
//! imply an fsync per call. Writers must be externally serialized.
//!
//! The `VSTYPE04` handle stores the identity, layout version, `tier_capacity`
//! and `swap_order`. A saved handle remains valid as tiers grow or shrink.

mod query;
mod slot_type;
use query::Query;
pub use query::SlotDexIter;
use slot_type::sealed::SlotBytes;

pub use slot_type::SlotType;

use crate::{
    KeyEnDeOrdered,
    common::{
        InstanceId, PrefixFrame, ensure_process_writable, ensure_writable,
        error::{Result, VsdbError},
        staged::{StagedRows, prefix_successor},
    },
};
use serde::{Deserialize, Serialize};
use std::{
    borrow::Cow,
    collections::BTreeMap,
    fmt,
    marker::PhantomData,
    ops::{Bound, RangeBounds},
    result::Result as StdResult,
};
use vsdb_core::basic::mapx_raw::{MapxRaw, MapxRawReadView};

pub(crate) type EntryCnt = u64;

type PageSize = u16;
type PageIndex = u32;

// Namespace tags (first key byte).
const TAG_ENTRY: u8 = 0x00;
const TAG_LEVEL: u8 = 0x01;
const TAG_TOTAL: u8 = 0x02;

/// Serialized-payload layout version. Guards against positionally
/// decoding metadata written by the pre-single-handle layout (which
/// began with a different field sequence).
const LAYOUT_VERSION: u8 = 3;

/// Indexes unique `(slot, key)` pairs. Tier counts let range queries skip
/// directly to a page. Fixed-width signed and unsigned integers implement
/// [`SlotType`]. Each mutation publishes its entries and counts atomically.
///
/// # Handle ownership
///
/// Reads through independently restored handles capture a consistent snapshot.
/// Serialize all mutations across aliases. An obsolete writer returns an error;
/// restore a fresh handle to resume writing. `Clone` makes a deep independent copy.
pub struct SlotDex<S, K>
where
    S: SlotType,
    K: KeyEnDeOrdered,
{
    store: MapxRaw,
    tier_capacity: u32,
    swap_order: bool,
    /// In-memory mirror of the persisted total row.
    total_cache: EntryCnt,
    generation: u64,
    /// In-memory caches of the tier levels (`levels[i]` = level `i + 1`).
    /// Hydrated from the store on open; level 0 (per-slot counts) is
    /// walked on disk and never cached.
    levels: Vec<Level<S>>,
    /// In-memory count of the committed level-0 rows (distinct populated
    /// slots). Consulted only by the "no tiers yet" growth gate, so it is
    /// kept exact whenever `levels` is empty and may go stale while tiers
    /// exist. Opening validates every level-0 row and seeds this count from
    /// that walk (exact when tierless, otherwise zero); the re-seed scan
    /// after tier truncation is bounded because a tier-less committed index
    /// never exceeds `tier_capacity + 1` slot rows.
    slot_rows: EntryCnt,
    _p: PhantomData<K>,
}

/// In-memory cache of one tier level (level index >= 1).
#[derive(Clone)]
struct Level<S> {
    floor_base: Option<S>,
    buckets: BTreeMap<S, EntryCnt>,
}

impl<S: SlotType> Level<S> {
    fn new(level: u8, tier_capacity: u32) -> Self {
        Self {
            floor_base: S::tier_stride(tier_capacity, level),
            buckets: BTreeMap::new(),
        }
    }
}

fn aligned<S: SlotType>(slot: S, stride: Option<S>) -> S {
    stride.map_or(S::MIN, |s| slot.floor_align(s))
}

// =========================================================================
// Key codecs
// =========================================================================

fn entry_key<S: SlotType, K: KeyEnDeOrdered>(slot: &S, k: &K) -> Vec<u8> {
    k.with_ordered_bytes(|bytes| {
        let mut key = Vec::with_capacity(1 + S::Bytes::LEN + bytes.len());
        key.push(TAG_ENTRY);
        key.extend_from_slice(slot.to_bytes().as_ref());
        key.extend_from_slice(bytes);
        key
    })
}

fn level_key<S: SlotType>(level: u8, floor: &S) -> Vec<u8> {
    let f = floor.to_bytes();
    let mut v = Vec::with_capacity(2 + S::Bytes::LEN);
    v.push(TAG_LEVEL);
    v.push(level);
    v.extend_from_slice(f.as_ref());
    v
}

fn level_prefix(level: u8) -> [u8; 2] {
    [TAG_LEVEL, level]
}

const TOTAL_KEY: [u8; 1] = [TAG_TOTAL];

fn encode_cnt(v: EntryCnt) -> [u8; 8] {
    v.to_le_bytes()
}

fn decode_cnt(raw: &[u8]) -> EntryCnt {
    EntryCnt::from_le_bytes(raw.try_into().expect("SlotDex: corrupt count width"))
}

/// Adds one to a persisted count before any row is published.
fn checked_increment(value: EntryCnt, what: &str) -> Result<EntryCnt> {
    value.checked_add(1).ok_or_else(|| VsdbError::Corrupt {
        detail: format!("SlotDex {what} overflow"),
    })
}

/// Subtracts one from a persisted count before any row is published.
fn checked_decrement(value: EntryCnt, what: &str) -> Result<EntryCnt> {
    value.checked_sub(1).ok_or_else(|| VsdbError::Corrupt {
        detail: format!("SlotDex {what} underflow"),
    })
}

fn decode_slot<S: SlotType>(raw: &[u8]) -> S {
    let mut bytes = S::Bytes::zeroed();
    bytes.as_mut().copy_from_slice(raw);
    S::from_bytes(bytes).expect("SlotDex: corrupt slot bytes")
}

fn checked_level_row<S: SlotType>(key: &[u8], value: &[u8]) -> Result<(S, EntryCnt)> {
    let mut bytes = S::Bytes::zeroed();
    if key.len() != 2 + S::Bytes::LEN {
        return Err(VsdbError::Corrupt {
            detail: "invalid SlotDex tier key width".into(),
        });
    }
    bytes.as_mut().copy_from_slice(&key[2..]);
    let slot = S::from_bytes(bytes)?;
    let count =
        u64::from_le_bytes(value.try_into().map_err(|_| VsdbError::Corrupt {
            detail: "invalid SlotDex tier count width".into(),
        })?);
    if count == 0 {
        return Err(VsdbError::Corrupt {
            detail: "empty SlotDex tier bucket".into(),
        });
    }
    Ok((slot, count))
}

fn decode_level_row<S: SlotType>(key: &[u8], value: &[u8]) -> (S, EntryCnt) {
    checked_level_row(key, value).expect("SlotDex: corrupt tier row")
}

fn slot_entry_cnt<S: SlotType>(
    slot: S,
    get: impl FnOnce(&[u8]) -> Option<Vec<u8>>,
) -> EntryCnt {
    let row = if S::Bytes::LEN <= 32 {
        let mut key = [0; 34];
        key[0] = TAG_LEVEL;
        key[2..2 + S::Bytes::LEN].copy_from_slice(slot.to_bytes().as_ref());
        get(&key[..2 + S::Bytes::LEN])
    } else {
        get(&level_key(0, &slot))
    };
    row.map_or(0, |v| decode_cnt(&v))
}

/// Reads one level-0 count row, distinguishing an absent row from a stored
/// count. A present row must be a nonzero `u64`; an empty bucket has no row.
fn try_slot_entry_cnt<S: SlotType>(
    store: &MapxRaw,
    slot: S,
) -> Result<Option<EntryCnt>> {
    let decode = |raw: &[u8]| {
        let count = raw.try_into().map(EntryCnt::from_le_bytes).map_err(|_| {
            VsdbError::Corrupt {
                detail: "invalid SlotDex tier count width".into(),
            }
        })?;
        if count == 0 {
            return Err(VsdbError::Corrupt {
                detail: "empty SlotDex level-0 bucket".into(),
            });
        }
        Ok(count)
    };
    if S::Bytes::LEN <= 32 {
        let mut key = [0; 34];
        key[0] = TAG_LEVEL;
        key[2..2 + S::Bytes::LEN].copy_from_slice(slot.to_bytes().as_ref());
        store.try_get_with(&key[..2 + S::Bytes::LEN], decode)
    } else {
        store.try_get_with(level_key(0, &slot), decode)
    }
}

fn total_record(total: u64, generation: u64) -> [u8; 16] {
    let mut record = [0; 16];
    record[..8].copy_from_slice(&total.to_le_bytes());
    record[8..].copy_from_slice(&generation.to_le_bytes());
    record
}

fn decode_total(raw: &[u8]) -> Result<(u64, u64)> {
    if raw.len() != 16 {
        return Err(VsdbError::Corrupt {
            detail: "SlotDex: invalid total row length".into(),
        });
    }
    Ok((decode_cnt(&raw[..8]), decode_cnt(&raw[8..])))
}

fn missing_total() -> VsdbError {
    VsdbError::Corrupt {
        detail: "SlotDex: missing total row".into(),
    }
}

fn read_total(row: Option<Vec<u8>>) -> Result<(u64, u64)> {
    match row.as_deref() {
        Some(raw) => decode_total(raw),
        None => Err(missing_total()),
    }
}

fn try_read_total(store: &MapxRaw) -> Result<(u64, u64)> {
    store
        .try_get_with(TOTAL_KEY, decode_total)?
        .ok_or_else(missing_total)
}

fn try_read_total_view(view: &MapxRawReadView<'_>) -> Result<(u64, u64)> {
    view.try_get_with(TOTAL_KEY, decode_total)?
        .ok_or_else(missing_total)
}

// =========================================================================
// Serde: typed handle metadata (create-time constant)
// =========================================================================

impl<S, K> Serialize for SlotDex<S, K>
where
    S: SlotType,
    K: KeyEnDeOrdered,
{
    fn serialize<Ser>(&self, serializer: Ser) -> StdResult<Ser::Ok, Ser::Error>
    where
        Ser: serde::Serializer,
    {
        let mut buffer = [0; 7];
        let extra = postcard::to_slice(
            &(LAYOUT_VERSION, self.tier_capacity, self.swap_order),
            &mut buffer,
        )
        .map_err(serde::ser::Error::custom)?;
        crate::common::serialize_prefix_handle::<Self, _>(&self.store, extra, serializer)
    }
}

// A nested slot index is a value in its own right. The codec reuses the
// handle's v19 serialization and namespace-aware restoration.
impl<S, K> crate::common::ende::PostcardValueSerde for SlotDex<S, K>
where
    S: SlotType,
    K: KeyEnDeOrdered,
{
}
impl<S, K> crate::ValueEnDe for SlotDex<S, K>
where
    S: SlotType,
    K: KeyEnDeOrdered,
{
    fn encode_value_into(&self, dst: &mut Vec<u8>) -> Result<()> {
        crate::common::ende::encode_postcard_value_into(self, dst)
    }
    fn decode_value(bytes: &[u8]) -> Result<Self> {
        crate::common::ende::decode_postcard_exact(bytes)
    }
}

impl<'de, S, K> Deserialize<'de> for SlotDex<S, K>
where
    S: SlotType,
    K: KeyEnDeOrdered,
{
    fn deserialize<D>(deserializer: D) -> StdResult<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        crate::common::deserialize_prefix_handle::<Self, _, _>(
            deserializer,
            Self::open_frame,
        )
    }
}

impl<S, K> fmt::Debug for SlotDex<S, K>
where
    S: SlotType,
    K: KeyEnDeOrdered,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SlotDex")
            .field("total", &self.total_cache)
            .field("levels", &self.levels.len())
            .field("tier_capacity", &self.tier_capacity)
            .field("swap_order", &self.swap_order)
            .finish()
    }
}

impl<S, K> SlotDex<S, K>
where
    S: SlotType,
    K: KeyEnDeOrdered,
{
    /// [`new`](Self::new) placed in `ns` — every internal component
    /// lands in the same namespace (a composite never spans namespaces).
    pub fn new_in(
        ns: &crate::common::Namespace,
        tier_capacity: u32,
        swap_order: bool,
    ) -> Result<Self> {
        Self::check_capacity(tier_capacity)?;
        ensure_process_writable("slot index new")?;
        let mut store = MapxRaw::new_in(ns);
        let mut batch = store.batch();
        batch.insert(TOTAL_KEY, total_record(0, 0));
        batch.commit()?;
        Ok(Self {
            store,
            tier_capacity,
            swap_order,
            total_cache: 0,
            generation: 0,
            levels: Vec::new(),
            slot_rows: 0,
            _p: PhantomData,
        })
    }

    /// The namespace this structure lives in.
    pub fn namespace(&self) -> crate::common::Namespace {
        self.store.namespace()
    }

    /// Creates an empty index. Each tier groups `tier_capacity` buckets from
    /// the level below. Set `swap_order` to store slots in descending order
    /// for predominantly newest-first queries.
    ///
    /// # Errors
    ///
    /// [`VsdbError::InvalidConfig`] if `tier_capacity < 2`,
    /// [`VsdbError::ReadOnly`] in read-only mode, or the error from opening
    /// the ambient namespace.
    pub fn new(tier_capacity: u32, swap_order: bool) -> Result<Self> {
        // Each level's floor_base is tier_capacity^level; growth only
        // terminates when every new level strictly coarsens the previous
        // one, which requires a capacity of at least 2.
        Self::check_capacity(tier_capacity)?;
        ensure_process_writable("slot index new")?;
        let ns = crate::common::Namespace::try_current()?;
        Self::new_in(&ns, tier_capacity, swap_order)
    }

    fn check_capacity(tier_capacity: u32) -> Result<()> {
        if tier_capacity < 2 {
            return Err(VsdbError::InvalidConfig {
                detail: "SlotDex tier_capacity must be >= 2".to_owned(),
            });
        }
        Ok(())
    }

    fn open_frame(PrefixFrame(store, extra): PrefixFrame<'_>) -> Result<Self> {
        let ((version, capacity, swap), tail) =
            postcard::take_from_bytes::<(u8, u32, bool)>(extra)?;
        if version != LAYOUT_VERSION || !tail.is_empty() {
            return Err(VsdbError::Decode {
                detail: format!("unsupported SlotDex layout {version}"),
            });
        }
        Self::check_capacity(capacity)?;
        Self::hydrate(store, capacity, swap)
    }
    fn hydrate(store: MapxRaw, tier_capacity: u32, swap_order: bool) -> Result<Self> {
        let (total_cache, generation, levels, slot_rows) =
            Self::load_cached_state(&store, tier_capacity)?;
        Ok(Self {
            store,
            tier_capacity,
            swap_order,
            total_cache,
            generation,
            levels,
            slot_rows,
            _p: PhantomData,
        })
    }

    fn load_cached_state(
        store: &MapxRaw,
        tier_capacity: u32,
    ) -> Result<(EntryCnt, u64, Vec<Level<S>>, EntryCnt)> {
        let view = store.read_view();
        let (total_cache, generation) = try_read_total_view(&view)?;
        let levels = Self::load_levels(&view, tier_capacity)?;
        // Validate every level-0 row on every reopen, whether or not upper
        // tiers exist. Starting at `[TAG_LEVEL]` also catches a count key
        // truncated to its one-byte tag before `[0x01, 0x00]`. Only a tierless
        // index needs the exact row count for its growth gate.
        let mut cursor =
            view.try_range([TAG_LEVEL].as_slice()..level_prefix(1).as_slice())?;
        let mut level0_rows = 0;
        while let Some((k, v)) = cursor.try_step_next()? {
            checked_level_row::<S>(k, v)?;
            level0_rows += 1;
        }
        let slot_rows = if levels.is_empty() { level0_rows } else { 0 };
        Ok((total_cache, generation, levels, slot_rows))
    }

    fn load_levels(
        view: &MapxRawReadView<'_>,
        tier_capacity: u32,
    ) -> Result<Vec<Level<S>>> {
        let mut cursor =
            view.try_range(level_prefix(1).as_slice()..TOTAL_KEY.as_slice())?;
        let mut levels = Vec::new();
        let mut pending = cursor
            .try_step_next()?
            .map(|(k, v)| (k.to_vec(), v.to_vec()));
        while let Some((first_key, first_val)) = pending.take() {
            let level = first_key[1];
            if usize::from(level) != levels.len() + 1 {
                return Err(VsdbError::Corrupt {
                    detail: "missing SlotDex tier".into(),
                });
            }
            let mut cache = Level::new(level, tier_capacity);
            let initial = (64 * 1024 / size_of::<(S, EntryCnt)>()).max(1);
            let mut initial_vec = Vec::new();
            initial_vec.push(checked_level_row::<S>(&first_key, &first_val)?);
            while let Some((key, value)) = cursor.try_step_next()? {
                if key[1] != level {
                    pending = Some((key.to_vec(), value.to_vec()));
                    break;
                }
                let entry = checked_level_row::<S>(key, value)?;
                if cache.buckets.is_empty() && initial_vec.len() < initial {
                    initial_vec.push(entry);
                } else {
                    if cache.buckets.is_empty() {
                        cache.buckets = initial_vec.drain(..).collect();
                    }
                    cache.buckets.insert(entry.0, entry.1);
                }
            }
            if cache.buckets.is_empty() {
                cache.buckets = initial_vec.into_iter().collect();
            }
            levels.push(cache);
        }
        Ok(levels)
    }

    /// Deep-copies the captured state into a fresh prefix in `ns`.
    pub fn clone_in(&self, ns: &crate::common::Namespace) -> Result<Self> {
        let mut store = self.store.clone_in(ns)?;
        let init = (|| -> Result<_> {
            let (total, _) = try_read_total(&store)?;
            let mut batch = store.batch();
            batch.insert(TOTAL_KEY, total_record(total, 0));
            batch.commit()?;
            Self::load_cached_state(&store, self.tier_capacity)
        })();
        match init {
            Ok((total_cache, generation, levels, slot_rows)) => Ok(Self {
                store,
                tier_capacity: self.tier_capacity,
                swap_order: self.swap_order,
                total_cache,
                generation,
                levels,
                slot_rows,
                _p: PhantomData,
            }),
            Err(err) => {
                let _ = store.batch_wiped().commit();
                Err(err)
            }
        }
    }

    /// Returns the storage slot of the first entry row at or after `floor`.
    ///
    /// Entry rows sort by tag byte and then by the lexicographically ordered
    /// slot bytes, so the first row in the entry-only range starting at
    /// `floor` belongs to the smallest occupied slot at or after `floor`.
    fn first_entry_slot_at_or_after(&self, floor: S) -> Result<Option<S>> {
        let mut start = Vec::with_capacity(1 + S::Bytes::LEN);
        start.push(TAG_ENTRY);
        start.extend_from_slice(floor.to_bytes().as_ref());
        let mut cursor = self
            .store
            .try_range(start.as_slice()..[TAG_LEVEL].as_slice())?;
        let Some((entry_key, _)) = cursor.try_step_next()? else {
            return Ok(None);
        };
        let slot_bytes =
            entry_key
                .get(1..1 + S::Bytes::LEN)
                .ok_or_else(|| VsdbError::Corrupt {
                    detail: "invalid SlotDex entry key width".into(),
                })?;
        let mut bytes = S::Bytes::zeroed();
        bytes.as_mut().copy_from_slice(slot_bytes);
        Ok(Some(S::from_bytes(bytes)?))
    }

    /// An absent level-0 row is only valid for an empty slot. A slot that
    /// still holds entries but lost its count row disagrees with itself.
    fn require_absent_row_for_empty_slot(&self, slot: S) -> Result<()> {
        if self.first_entry_slot_at_or_after(slot)? == Some(slot) {
            return Err(VsdbError::Corrupt {
                detail: "missing SlotDex level-0 count".into(),
            });
        }
        Ok(())
    }

    /// The starting count for a bucket missing from the cache: zero when the
    /// bucket is genuinely empty, `Corrupt` when entries already live in it.
    fn absent_bucket_base(&self, floor: S, stride: Option<S>) -> Result<EntryCnt> {
        match self.first_entry_slot_at_or_after(floor)? {
            Some(first) if aligned(first, stride) == floor => Err(VsdbError::Corrupt {
                detail: "missing SlotDex tier bucket".into(),
            }),
            _ => Ok(0),
        }
    }

    fn check_generation(&self) -> Result<()> {
        let (_, generation) = try_read_total(&self.store)?;
        if generation != self.generation {
            return Err(VsdbError::Other {
                detail: format!(
                    "stale SlotDex writer: cached generation {}, stored {generation}",
                    self.generation
                ),
            });
        }
        Ok(())
    }

    fn next_generation(&self) -> Result<u64> {
        self.generation
            .checked_add(1)
            .ok_or_else(|| VsdbError::Other {
                detail: "SlotDex generation exhausted".into(),
            })
    }

    /// Returns the unique instance ID of this `SlotDex`.
    #[inline(always)]
    pub fn instance_id(&self) -> InstanceId {
        self.store.instance_id()
    }

    /// Persists this instance's metadata to disk so that it can be
    /// recovered later via [`from_meta`](Self::from_meta).
    ///
    /// The metadata is create-time constant (single handle + two config
    /// values), so calling this once after creation is sufficient for
    /// the lifetime of the instance.
    ///
    /// Returns the `instance_id` that should be passed to `from_meta`.
    pub fn save_meta(&self) -> Result<InstanceId> {
        let id = self.instance_id();
        crate::common::save_instance_meta(id, self)?;
        Ok(id)
    }

    /// Recovers a `SlotDex` instance from previously saved metadata.
    ///
    /// Restores runtime caches from persisted rows and counts. Each mutation
    /// or whole [`insert_batch`](Self::insert_batch) call commits those rows
    /// together; recovery does not rebuild persistent counts.
    ///
    /// Restored aliases can read concurrently. Externally serialize writers;
    /// restoring a fresh handle gives it the latest writer generation.
    pub fn from_meta(instance_id: impl Into<InstanceId>) -> Result<Self> {
        let id = instance_id.into();
        crate::common::load_instance_meta_checked(
            id,
            Self::open_frame,
            Self::instance_id,
        )
    }

    // =====================================================================
    // Mutations
    // =====================================================================

    /// Inserts `(slot, k)` if absent. The entry, tier growth, bucket counts
    /// and total commit in one batch.
    ///
    /// # Errors
    ///
    /// Read-only and preflight rejection leave state unchanged. Caches
    /// update only after commit succeeds. A persistence error can leave
    /// recoverable WAL data and must not be retried automatically.
    pub fn insert(&mut self, slot: S, k: K) -> Result<()> {
        ensure_writable(&self.namespace(), "slot index insert")?;
        self.check_generation()?;
        let slot = self.to_storage_slot(slot);

        let ekey = entry_key(&slot, &k);
        if self.store.try_contains_key(&ekey)? {
            return Ok(());
        }

        let mut staged = StagedRows::new();
        let mut grown = self.stage_level_growth(&mut staged)?;

        staged.put(ekey, vec![]);
        let slot_cnt = match try_slot_entry_cnt(&self.store, slot)? {
            Some(cnt) => cnt,
            None => {
                self.require_absent_row_for_empty_slot(slot)?;
                0
            }
        };
        let next_slot_cnt = checked_increment(slot_cnt, "level-0 count")?;
        staged.put(level_key(0, &slot), encode_cnt(next_slot_cnt).to_vec());

        // Bucket increments for every level, including a just-staged one.
        // Each post-mutation count is computed once, before publication, and
        // then used for both the persisted row and the cache.
        let mut bumps: Vec<(usize, S, EntryCnt)> = Vec::with_capacity(self.levels.len());
        for (i, lv) in self.levels.iter().enumerate() {
            let floor = aligned(slot, lv.floor_base);
            let base = match lv.buckets.get(&floor) {
                Some(&cnt) => cnt,
                None => self.absent_bucket_base(floor, lv.floor_base)?,
            };
            let next = checked_increment(base, "tier bucket")?;
            staged.put(level_key(i as u8 + 1, &floor), encode_cnt(next).to_vec());
            bumps.push((i, floor, next));
        }
        let grown_bump = match grown.as_ref() {
            Some(grown) => {
                let floor = aligned(slot, grown.floor_base);
                let base = match grown.buckets.get(&floor) {
                    Some(&cnt) => cnt,
                    None => self.absent_bucket_base(floor, grown.floor_base)?,
                };
                let next = checked_increment(base, "tier bucket")?;
                staged.put(
                    level_key(self.levels.len() as u8 + 1, &floor),
                    encode_cnt(next).to_vec(),
                );
                Some((floor, next))
            }
            None => None,
        };

        let next_total = checked_increment(self.total_cache, "total")?;
        let next_slot_rows = if slot_cnt == 0 {
            Some(checked_increment(self.slot_rows, "level-0 row count")?)
        } else {
            None
        };
        let generation = self.next_generation()?;
        staged.put(
            TOTAL_KEY.to_vec(),
            total_record(next_total, generation).to_vec(),
        );
        staged.commit(&mut self.store)?;
        self.generation = generation;

        // Disk state is committed; now apply the same changes to the caches.
        if let (Some(mut grown), Some((floor, next))) = (grown.take(), grown_bump) {
            grown.buckets.insert(floor, next);
            self.levels.push(grown);
        }
        for (i, floor, v) in bumps {
            self.levels[i].buckets.insert(floor, v);
        }
        if let Some(slot_rows) = next_slot_rows {
            self.slot_rows = slot_rows;
        }
        self.total_cache = next_total;

        Ok(())
    }

    /// Inserts many `(slot, key)` pairs at once.
    ///
    /// Semantically identical to calling [`insert`](Self::insert) per
    /// pair, but all rows — entries, per-slot counts, tier buckets,
    /// growth rows, and the total — are committed through **one** atomic
    /// engine batch for the whole call.
    ///
    /// Intended for bulk loads (imports, index rebuilds) where the
    /// per-key commit cost of `insert` dominates.
    ///
    /// # Errors
    ///
    /// Read-only and preflight rejection leave state unchanged. Caches
    /// update only after commit succeeds. A persistence error can leave
    /// recoverable WAL data and must not be retried automatically.
    pub fn insert_batch<I>(&mut self, items: I) -> Result<()>
    where
        I: IntoIterator<Item = (S, K)>,
    {
        ensure_writable(&self.namespace(), "slot index batch insert")?;
        self.check_generation()?;
        let mut staged = StagedRows::new();
        // Levels staged for growth during this batch (appended to
        // `self.levels` only after the commit succeeds).
        let mut grown: Vec<Level<S>> = vec![];
        // Cache deltas: (level_idx, floor) -> new count, applied on success.
        let mut bumps: BTreeMap<(usize, S), EntryCnt> = BTreeMap::new();
        // Per-slot level-0 count deltas: flushed once before commit (and once
        // into `staged` if a tier-less index promotes 0 -> 1 mid-batch).
        let mut l0_bumps: BTreeMap<S, EntryCnt> = BTreeMap::new();
        // Number of floors introduced by `bumps` beyond each level's cache.
        // Updating this once per new floor keeps the per-key growth gate O(1).
        let mut pending_new_floors = vec![0usize; self.levels.len()];
        // Level-0 rows newly staged by earlier groups of this batch:
        // keeps the no-tiers growth gate in step with serial cadence.
        let mut pending_slot_rows: EntryCnt = 0;
        let mut total_added: EntryCnt = 0;

        for (slot, k) in items {
            let slot = self.to_storage_slot(slot);
            let ekey = entry_key(&slot, &k);
            if staged.try_contains_over(&self.store, &ekey)? {
                continue;
            }

            // Materialize pending level-0 updates before the one-shot 0 -> 1
            // promotion scan so earlier keys in this batch are included.
            let observed_slot_rows = self
                .slot_rows
                .checked_add(pending_slot_rows)
                .ok_or_else(|| VsdbError::Corrupt {
                    detail: "SlotDex row count overflow".into(),
                })?;
            if self.levels.is_empty()
                && grown.is_empty()
                && observed_slot_rows > u64::from(self.tier_capacity)
            {
                for (&s, &cnt) in &l0_bumps {
                    staged.put(level_key(0, &s), encode_cnt(cnt).to_vec());
                }
            }

            // Match serial `insert` exactly: each unique key observes the
            // tiers and bucket counts staged by every earlier key.
            if let Some(lv) = self.stage_level_growth_over(
                &mut staged,
                &grown,
                &bumps,
                &pending_new_floors,
                pending_slot_rows,
            )? {
                grown.push(lv);
                pending_new_floors.push(0);
            }

            staged.put(ekey, vec![]);
            let slot_cnt = match l0_bumps.entry(slot) {
                std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::btree_map::Entry::Vacant(entry) => {
                    let prev = match try_slot_entry_cnt(&self.store, slot)? {
                        Some(cnt) => cnt,
                        None => {
                            self.require_absent_row_for_empty_slot(slot)?;
                            0
                        }
                    };
                    if prev == 0 {
                        pending_slot_rows =
                            checked_increment(pending_slot_rows, "level-0 row count")?;
                    }
                    entry.insert(prev)
                }
            };
            *slot_cnt = checked_increment(*slot_cnt, "level-0 count")?;

            for (i, lv) in self
                .levels
                .iter()
                .map(|l| (&l.floor_base, &l.buckets))
                .chain(grown.iter().map(|l| (&l.floor_base, &l.buckets)))
                .enumerate()
            {
                let (floor_base, buckets) = lv;
                let floor = aligned(slot, *floor_base);
                let v = match bumps.entry((i, floor)) {
                    std::collections::btree_map::Entry::Occupied(entry) => {
                        entry.into_mut()
                    }
                    std::collections::btree_map::Entry::Vacant(entry) => {
                        let base = match buckets.get(&floor) {
                            Some(&cnt) => cnt,
                            None => {
                                self.absent_bucket_base(floor, *floor_base)?;
                                pending_new_floors[i] += 1;
                                0
                            }
                        };
                        entry.insert(base)
                    }
                };
                *v = checked_increment(*v, "tier bucket")?;
            }
            total_added = checked_increment(total_added, "total")?;
        }

        if 0 == total_added {
            return Ok(());
        }

        for (slot, cnt) in l0_bumps {
            staged.put(level_key(0, &slot), encode_cnt(cnt).to_vec());
        }
        for (&(i, floor), &cnt) in &bumps {
            staged.put(level_key(i as u8 + 1, &floor), encode_cnt(cnt).to_vec());
        }

        let next_total = self.total_cache.checked_add(total_added).ok_or_else(|| {
            VsdbError::Corrupt {
                detail: "SlotDex total overflow".into(),
            }
        })?;
        let next_slot_rows =
            self.slot_rows
                .checked_add(pending_slot_rows)
                .ok_or_else(|| VsdbError::Corrupt {
                    detail: "SlotDex row count overflow".into(),
                })?;
        let generation = self.next_generation()?;
        staged.put(
            TOTAL_KEY.to_vec(),
            total_record(next_total, generation).to_vec(),
        );
        staged.commit(&mut self.store)?;
        self.generation = generation;

        self.levels.extend(grown);
        for ((i, floor), v) in bumps {
            self.levels[i].buckets.insert(floor, v);
        }
        self.slot_rows = next_slot_rows;
        self.total_cache = next_total;

        Ok(())
    }

    /// Removes `(slot, k)` and updates its counts in one batch. An absent
    /// pair leaves the index unchanged.
    ///
    /// # Errors
    ///
    /// [`VsdbError::ReadOnly`] in read-only mode, or the batch commit
    /// error. Preflight rejection leaves state unchanged; caches update
    /// only after commit succeeds. A persistence error can leave recoverable
    /// WAL data and must not be retried automatically.
    pub fn remove(&mut self, slot: S, k: &K) -> Result<()> {
        ensure_writable(&self.namespace(), "slot index remove")?;
        self.check_generation()?;
        let slot = self.to_storage_slot(slot);

        let ekey = entry_key(&slot, k);
        if !self.store.try_contains_key(&ekey)? {
            return Ok(());
        }

        let mut staged = StagedRows::new();
        staged.del(ekey);

        // Shrink degenerate top levels (structural maintenance), based on
        // the pre-removal state.
        let mut kept = self.levels.len();
        while kept > 0 && self.levels[kept - 1].buckets.len() < 2 {
            // `self.levels[i]` is level `i + 1`, so the top being
            // dropped is level `kept`.
            for floor in self.levels[kept - 1].buckets.keys() {
                staged.del(level_key(kept as u8, floor));
            }
            kept -= 1;
        }

        // A live entry requires a positive level-0 count. An absent row here
        // means the entry and its counts disagree.
        let slot_cnt = try_slot_entry_cnt(&self.store, slot)?.ok_or_else(|| {
            VsdbError::Corrupt {
                detail: "missing SlotDex level-0 count".into(),
            }
        })?;
        if slot_cnt == 1 {
            staged.del(level_key(0, &slot));
        } else {
            staged.put(
                level_key(0, &slot),
                encode_cnt(checked_decrement(slot_cnt, "level-0 count")?).to_vec(),
            );
        }

        let mut decs: Vec<(usize, S, Option<EntryCnt>)> = Vec::with_capacity(kept);
        for (i, lv) in self.levels.iter().enumerate() {
            let floor = aligned(slot, lv.floor_base);
            // Every live entry has a bucket row at every tier, including a
            // degenerate top tier this removal is about to drop. A missing
            // one means the tiers disagree with the entries, so the removal
            // must not publish a count no row can hold even when the
            // shrink stage deletes the whole tier.
            let cnt =
                lv.buckets
                    .get(&floor)
                    .copied()
                    .ok_or_else(|| VsdbError::Corrupt {
                        detail: "missing SlotDex tier bucket".into(),
                    })?;
            if i >= kept {
                // The shrink stage already staged every row of this tier for
                // deletion; only the presence check above applies here.
                continue;
            }
            if cnt <= 1 {
                staged.del(level_key(i as u8 + 1, &floor));
                decs.push((i, floor, None));
            } else {
                let next = checked_decrement(cnt, "tier bucket")?;
                staged.put(level_key(i as u8 + 1, &floor), encode_cnt(next).to_vec());
                decs.push((i, floor, Some(next)));
            }
        }

        let had_tiers = !self.levels.is_empty();
        let reseeded_slot_rows = if kept == 0 && had_tiers {
            let mut scan = staged.try_scan_range(
                &self.store,
                &[TAG_LEVEL],
                Some(&level_prefix(1)),
            )?;
            let mut n: EntryCnt = 0;
            while let Some((rk, rv)) = scan.try_next()? {
                checked_level_row::<S>(&rk, &rv)?;
                n = checked_increment(n, "level-0 row count")?;
            }
            Some(n)
        } else {
            None
        };

        let next_total = checked_decrement(self.total_cache, "total")?;
        let generation = self.next_generation()?;
        staged.put(
            TOTAL_KEY.to_vec(),
            total_record(next_total, generation).to_vec(),
        );
        staged.commit(&mut self.store)?;
        self.generation = generation;

        self.levels.truncate(kept);
        for (i, floor, v) in decs {
            match v {
                Some(v) => {
                    self.levels[i].buckets.insert(floor, v);
                }
                None => {
                    self.levels[i].buckets.remove(&floor);
                }
            }
        }
        if let Some(slot_rows) = reseeded_slot_rows {
            self.slot_rows = slot_rows;
        } else if slot_cnt == 1 {
            // This remove deleted the slot's level-0 row.
            self.slot_rows = self.slot_rows.saturating_sub(1);
        }
        self.total_cache = next_total;
        Ok(())
    }

    /// Clears the `SlotDex`, removing all entries and tier levels.
    ///
    /// The wipe is a **single atomic engine write batch** (one
    /// engine-level range tombstone), so a crash can never expose a
    /// partially-cleared index; the in-memory caches are reset to match.
    ///
    /// # Errors
    ///
    /// [`VsdbError::ReadOnly`] in read-only mode, or the batch commit
    /// error. Preflight rejection leaves state unchanged; caches update
    /// only after commit succeeds. A persistence error can leave recoverable
    /// WAL data and must not be retried automatically.
    pub fn clear(&mut self) -> Result<()> {
        ensure_writable(&self.namespace(), "slot index clear")?;
        self.check_generation()?;
        let generation = self.next_generation()?;
        let mut batch = self.store.batch_wiped();
        batch.insert(TOTAL_KEY, total_record(0, generation));
        batch.commit()?;
        self.generation = generation;
        self.levels.clear();
        self.slot_rows = 0;
        self.total_cache = 0;
        Ok(())
    }

    // =====================================================================
    // Tier growth
    // =====================================================================

    /// If the top level (or level 0 when no tiers exist yet) exceeds
    /// `tier_capacity` buckets, build the next coarser level from it and
    /// stage its rows. Returns the new level's cache; the caller pushes
    /// it onto `self.levels` after the batch commits.
    fn stage_level_growth(&self, staged: &mut StagedRows) -> Result<Option<Level<S>>> {
        self.stage_level_growth_over(staged, &[], &BTreeMap::new(), &[], 0)
    }

    /// Growth check that also sees levels grown earlier in the same
    /// (not-yet-committed) bulk operation, plus pending bucket updates.
    /// `pending_new_floors` counts pending floors absent from each cache;
    /// updates to existing floors do not affect the growth threshold.
    /// `pending_slot_rows` is the number of level-0 rows staged earlier
    /// in the same operation (0 outside `insert_batch`), so a single
    /// bulk load promotes tiers mid-batch exactly like serial inserts.
    fn stage_level_growth_over(
        &self,
        staged: &mut StagedRows,
        grown: &[Level<S>],
        bumps: &BTreeMap<(usize, S), EntryCnt>,
        pending_new_floors: &[usize],
        pending_slot_rows: EntryCnt,
    ) -> Result<Option<Level<S>>> {
        let n = self.levels.len() + grown.len();
        let top = grown.last().or_else(|| self.levels.last());
        let overflow = || VsdbError::Corrupt {
            detail: "SlotDex tier row count overflow".into(),
        };
        let rows = if let Some(top) = top {
            (top.buckets.len() as u64)
                .checked_add(pending_new_floors.get(n - 1).copied().unwrap_or(0) as u64)
                .ok_or_else(overflow)?
        } else {
            self.slot_rows
                .checked_add(pending_slot_rows)
                .ok_or_else(overflow)?
        };
        if rows <= u64::from(self.tier_capacity) {
            return Ok(None);
        }

        let Some(new_level_no) = u8::try_from(n + 1).ok() else {
            return Ok(None);
        };
        let mut newtop = Level::new(new_level_no, self.tier_capacity);
        if let Some(top) = top {
            let top_idx = n - 1;
            let pending = bumps.range((top_idx, S::MIN)..=(top_idx, S::MAX));
            // Merged view of the top level: committed buckets overlaid
            // with this operation's pending updates.
            let mut view = top.buckets.clone();
            for ((_, floor), v) in pending {
                view.insert(*floor, *v);
            }
            for (slot, cnt) in view {
                let floor = aligned(slot, newtop.floor_base);
                let total = newtop.buckets.entry(floor).or_insert(0);
                *total = total.checked_add(cnt).ok_or_else(|| VsdbError::Corrupt {
                    detail: "SlotDex tier bucket overflow".into(),
                })?;
            }
        } else {
            // No tiers yet: build from the merged (committed ⊕ staged)
            // level-0 stream so earlier keys in this batch are included.
            let mut scan = staged.try_scan_range(
                &self.store,
                &[TAG_LEVEL],
                Some(&level_prefix(1)),
            )?;
            while let Some((rk, rv)) = scan.try_next()? {
                let (slot, cnt) = checked_level_row::<S>(&rk, &rv)?;
                let floor = aligned(slot, newtop.floor_base);
                let total = newtop.buckets.entry(floor).or_insert(0);
                *total = total.checked_add(cnt).ok_or_else(|| VsdbError::Corrupt {
                    detail: "SlotDex tier bucket overflow".into(),
                })?;
            }
        }

        for (floor, cnt) in &newtop.buckets {
            staged.put(level_key(new_level_no, floor), encode_cnt(*cnt).to_vec());
        }
        Ok(Some(newtop))
    }

    // =====================================================================
    // Disk walks (level 0 and entry rows)
    // =====================================================================

    fn query(&self) -> Query<'_, S> {
        let view = self.store.read_view();
        let (total, generation) =
            read_total(view.get(TOTAL_KEY)).expect("corrupt SlotDex total");
        let levels = if generation == self.generation {
            Cow::Borrowed(self.levels.as_slice())
        } else {
            Cow::Owned(
                Self::load_levels(&view, self.tier_capacity)
                    .expect("corrupt SlotDex tiers"),
            )
        };
        Query {
            view,
            total,
            levels,
            capacity: self.tier_capacity,
        }
    }

    /// Number of entries currently stored across all slots.
    pub fn total(&self) -> EntryCnt {
        read_total(self.store.get(TOTAL_KEY))
            .expect("corrupt SlotDex total")
            .0
    }

    /// Retrieves an offset-based page in slot order. Keys within each slot
    /// are always ascending. Each call captures one committed read view.
    pub fn page(
        &self,
        slots: impl RangeBounds<S>,
        page_size: PageSize,
        page_index: PageIndex,
        order: Order,
    ) -> Vec<K> {
        let iter = self.scan(slots, order, u64::from(page_size) * u64::from(page_index));
        iter.take(usize::from(page_size)).collect()
    }

    /// Streams keys from one snapshot. Physical descending traversal groups
    /// small adjacent slots and streams oversized slots individually.
    pub fn iter(
        &self,
        slots: impl RangeBounds<S>,
        order: Order,
    ) -> SlotDexIter<'_, S, K> {
        self.scan(slots, order, 0)
    }

    fn scan(
        &self,
        slots: impl RangeBounds<S>,
        order: Order,
        skip: u64,
    ) -> SlotDexIter<'_, S, K> {
        let bounds =
            inclusive_slots(&slots).map(|(lo, hi)| self.transform_range(lo, hi));
        SlotDexIter::new(
            self.query(),
            bounds,
            (order == Order::Desc) ^ self.swap_order,
            skip,
        )
    }

    /// Counts entries in a slot range at one committed sequence.
    pub fn count(&self, slots: impl RangeBounds<S>) -> EntryCnt {
        inclusive_slots(&slots).map_or(0, |(lo, hi)| {
            let (lo, hi) = self.transform_range(lo, hi);
            self.query().count(lo, hi)
        })
    }

    // --- Private Helper Methods ---

    // Convert a logical slot (user perspective) to a storage slot (internal key).
    #[inline(always)]
    fn to_storage_slot(&self, logical_slot: S) -> S {
        if self.swap_order {
            !logical_slot
        } else {
            logical_slot
        }
    }

    // Transform a logical range [min, max] into a storage range and direction flag.
    // Returns (storage_min, storage_max, storage_is_reversed_relative_to_logical)
    fn transform_range(&self, logical_min: Option<S>, logical_max: Option<S>) -> (S, S) {
        let min = logical_min.unwrap_or(S::MIN);
        let max = logical_max.unwrap_or(S::MAX);

        if self.swap_order {
            // If storage is reversed:
            // logical [10, 20] -> storage [!20, !10]
            // And the storage order is reversed relative to logical order.
            (!max, !min)
        } else {
            (min, max)
        }
    }
}

impl<S: SlotType, K: KeyEnDeOrdered> Clone for SlotDex<S, K> {
    fn clone(&self) -> Self {
        self.clone_in(&self.namespace())
            .expect("SlotDex deep copy failed")
    }
}

/// Convenience alias for `SlotDex<u32, K>`.
pub type SlotDex32<K> = SlotDex<u32, K>;
/// Convenience alias for `SlotDex<u64, K>`.
pub type SlotDex64<K> = SlotDex<u64, K>;

/// Slot order used by [`SlotDex::page`] and [`SlotDex::iter`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum Order {
    /// Smallest slot first.
    #[default]
    Asc,
    /// Largest slot first.
    Desc,
}

/// A slot range as inclusive `Option` bounds (`None` = open), or `None`
/// if the range is empty.
fn inclusive_slots<S: SlotType>(
    slots: &impl RangeBounds<S>,
) -> Option<(Option<S>, Option<S>)> {
    let lo = match slots.start_bound() {
        Bound::Included(s) => Some(*s),
        Bound::Excluded(s) => Some(s.checked_succ()?),
        Bound::Unbounded => None,
    };
    let hi = match slots.end_bound() {
        Bound::Included(s) => Some(*s),
        Bound::Excluded(s) => Some(s.checked_pred()?),
        Bound::Unbounded => None,
    };
    match (&lo, &hi) {
        (Some(l), Some(h)) if l > h => None,
        _ => Some((lo, hi)),
    }
}
/// Convenience alias for `SlotDex<u128, K>`.
pub type SlotDex128<K> = SlotDex<u128, K>;

// Compile-time proof that SlotDex is Send + Sync.
fn _assert_send_sync() {
    fn require<T: Send + Sync>() {}
    require::<SlotDex<u64, u64>>();
}

#[cfg(test)]
mod test;

use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
};
use vsdb::{HnswConfig, KeyEnDe, Result, VecDexL2, VsdbError};

mod common;

#[derive(Clone, Copy)]
struct AllocStats {
    enabled: bool,
    live: isize,
    peak: isize,
}

impl AllocStats {
    const fn new() -> Self {
        Self {
            enabled: false,
            live: 0,
            peak: 0,
        }
    }
}

thread_local! {
    static THREAD_ALLOC: Cell<AllocStats> = const { Cell::new(AllocStats::new()) };
}

struct CountingAlloc;

#[global_allocator]
static ALLOC: CountingAlloc = CountingAlloc;

fn record_alloc(size: usize) {
    let _ = THREAD_ALLOC.try_with(|cell| {
        let mut stats = cell.get();
        if !stats.enabled {
            return;
        }
        stats.live = stats.live.saturating_add_unsigned(size);
        if stats.live > stats.peak {
            stats.peak = stats.live;
        }
        cell.set(stats);
    });
}

fn record_dealloc(size: usize) {
    let _ = THREAD_ALLOC.try_with(|cell| {
        let mut stats = cell.get();
        if !stats.enabled {
            return;
        }
        stats.live = stats.live.saturating_sub_unsigned(size);
        cell.set(stats);
    });
}

fn record_realloc(old_size: usize, new_size: usize) {
    let _ = THREAD_ALLOC.try_with(|cell| {
        let mut stats = cell.get();
        if !stats.enabled {
            return;
        }
        stats.live = stats
            .live
            .saturating_sub_unsigned(old_size)
            .saturating_add_unsigned(new_size);
        if stats.live > stats.peak {
            stats.peak = stats.live;
        }
        cell.set(stats);
    });
}

// SAFETY: Every method forwards directly to `std::alloc::System` with the exact
// caller-supplied `Layout` and pointer, upholding all `GlobalAlloc` contracts.
// Tracking updates only a `Copy` `const`-initialized thread-local `Cell` via
// `try_with`, so the hook never allocates, re-enters, or panics.
unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: Caller upholds `GlobalAlloc::alloc` preconditions for `layout`.
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            record_alloc(layout.size());
        }
        ptr
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        // SAFETY: Caller upholds `GlobalAlloc::alloc_zeroed` preconditions for `layout`.
        let ptr = unsafe { System.alloc_zeroed(layout) };
        if !ptr.is_null() {
            record_alloc(layout.size());
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        record_dealloc(layout.size());
        // SAFETY: Caller upholds `GlobalAlloc::dealloc` preconditions for `ptr` and `layout`.
        unsafe { System.dealloc(ptr, layout) };
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        // SAFETY: Caller upholds `GlobalAlloc::realloc` preconditions for `ptr`, `layout`, and `new_size`.
        let new_ptr = unsafe { System.realloc(ptr, layout, new_size) };
        if !new_ptr.is_null() {
            record_realloc(layout.size(), new_size);
        }
        new_ptr
    }
}

fn measure_peak_alloc<R>(f: impl FnOnce() -> R) -> (R, usize) {
    struct ResetGuard;
    impl Drop for ResetGuard {
        fn drop(&mut self) {
            let _ = THREAD_ALLOC.try_with(|cell| {
                let mut stats = cell.get();
                stats.enabled = false;
                cell.set(stats);
            });
        }
    }

    THREAD_ALLOC.with(|cell| {
        cell.set(AllocStats {
            enabled: true,
            live: 0,
            peak: 0,
        });
    });
    let _guard = ResetGuard;
    let out = f();
    let peak = THREAD_ALLOC.with(|cell| {
        let mut stats = cell.get();
        stats.enabled = false;
        cell.set(stats);
        usize::try_from(stats.peak.max(0)).unwrap_or(0)
    });
    (out, peak)
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct SizedBatchKey {
    fail: bool,
    payload: Vec<u8>,
}

impl SizedBatchKey {
    fn distinct(id: u64, len: usize) -> Self {
        let mut payload = vec![0x5au8; len];
        payload[..8].copy_from_slice(&id.to_le_bytes());
        Self {
            fail: false,
            payload,
        }
    }

    fn failing(len: usize) -> Self {
        Self {
            fail: true,
            payload: vec![0xffu8; len],
        }
    }
}

impl KeyEnDe for SizedBatchKey {
    fn encode_key_into(&self, dst: &mut Vec<u8>) -> Result<()> {
        if self.fail {
            return Err(VsdbError::Encoding(postcard::Error::SerdeSerCustom));
        }
        dst.extend_from_slice(&self.payload);
        Ok(())
    }

    fn decode_key(bytes: &[u8]) -> Result<Self> {
        Ok(Self {
            fail: false,
            payload: bytes.to_vec(),
        })
    }
}

fn build_preflight_items(
    count: usize,
    key_len: usize,
) -> Vec<(SizedBatchKey, Vec<f32>)> {
    let mut items = Vec::with_capacity(count + 1);
    items.push((SizedBatchKey::failing(key_len), vec![0.0, 0.0]));
    for i in 0..count {
        items.push((
            SizedBatchKey::distinct(i as u64, key_len),
            vec![i as f32, 1.0],
        ));
    }
    items
}

#[test]
fn insert_batch_preprocessing_does_not_retain_encoded_keys() {
    common::setup();
    let cfg = HnswConfig {
        dim: 2,
        m: 4,
        m_max0: 8,
        ef_construction: 16,
        ef_search: 16,
    };
    let mut idx = VecDexL2::<SizedBatchKey>::new(cfg.clone()).unwrap();

    // Index 0 fails last during the reverse deduplication pass after all 32,768
    // distinct keys have been hashed and tracked, isolating preprocessing peak memory.
    let count = 32_768usize;
    let items_256 = build_preflight_items(count, 256);
    let (res_256, peak_256) = measure_peak_alloc(|| idx.insert_batch(&items_256));
    assert!(matches!(res_256, Err(VsdbError::Encoding(_))));
    assert!(idx.is_empty());

    let items_1024 = build_preflight_items(count, 1024);
    let (res_1024, peak_1024) = measure_peak_alloc(|| idx.insert_batch(&items_1024));
    assert!(matches!(res_1024, Err(VsdbError::Encoding(_))));
    assert!(idx.is_empty());

    // Pre-fix peak for 32,768 distinct 1 KiB keys was ~70 MiB (~2x total key bytes).
    // Without retaining encoded keys, peak stays under 4 MiB and does not scale
    // with the 4x increase in total encoded key bytes (8 MiB -> 32 MiB).
    assert!(
        peak_1024 < 4 * 1024 * 1024,
        "peak_1024={peak_1024} bytes exceeded 4 MiB bound"
    );
    assert!(
        peak_1024.saturating_sub(peak_256) <= 16 * 1024,
        "peak grew with key payload width: peak_256={peak_256}, peak_1024={peak_1024}"
    );

    // Full multi-chunk insert with large keys and cross-chunk duplicates succeeds
    // within bounded memory and preserves last-occurrence vectors.
    let mut live_items = Vec::with_capacity(204);
    let dup_a = SizedBatchKey::distinct(0, 4096);
    let dup_b = SizedBatchKey::distinct(5, 4096);
    live_items.push((dup_a.clone(), vec![-1.0, -1.0]));
    for i in 1..200u64 {
        live_items.push((SizedBatchKey::distinct(i, 4096), vec![i as f32, 0.0]));
    }
    live_items.push((dup_b.clone(), vec![555.0, 555.0]));
    live_items.push((dup_a.clone(), vec![999.0, 999.0]));

    let (res_live, peak_live) = measure_peak_alloc(|| idx.insert_batch(&live_items));
    res_live.unwrap();
    assert!(
        peak_live < 8 * 1024 * 1024,
        "multi-chunk insert peak_live={peak_live} bytes exceeded 8 MiB bound"
    );
    assert_eq!(idx.len(), 200);
    assert_eq!(idx.get(&dup_a), Some(vec![999.0, 999.0]));
    assert_eq!(idx.get(&dup_b), Some(vec![555.0, 555.0]));
    assert_eq!(
        idx.get(&SizedBatchKey::distinct(123, 4096)),
        Some(vec![123.0, 0.0])
    );
}

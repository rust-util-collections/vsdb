//! Shared timing and panic propagation for the concurrent benchmarks.
//!
//! This file is included by `benches/units/concurrent.rs` and by
//! `tests/concurrent_bench_timing_test.rs`, so it uses only `std`.

use std::{
    any::Any,
    panic::{self, AssertUnwindSafe},
    sync::{Arc, Barrier, mpsc},
    thread,
    time::{Duration, Instant},
};

/// One worker's entry and finish instants around its measured workload.
#[derive(Clone, Copy, Debug)]
pub struct WorkerSpan {
    pub entry: Instant,
    pub finish: Instant,
}

/// The measured interval plus every worker's span.
pub struct TimedRun {
    pub start: Instant,
    pub end: Instant,
    pub spans: Vec<WorkerSpan>,
}

impl TimedRun {
    /// Wall-clock interval handed back to Criterion.
    pub fn elapsed(&self) -> Duration {
        self.end - self.start
    }
}

/// Prepares every worker, then releases them together and measures from just
/// before the release until the last worker's workload finishes.
///
/// The first barrier waits until every spawned thread has reached the gate,
/// so OS thread startup and initial scheduling are excluded from the measured
/// interval. The second barrier releases the prepared workers. Workers only
/// signal completion through a channel, never by returning to a shared
/// barrier, so a panicking worker cannot strand its peers. Each worker's
/// closure is invoked through `&mut` and is handed back to the coordinator
/// instead of being dropped on the worker thread, so every captured fixture
/// (map handles, buffers and the closure allocation) survives until the whole
/// measured interval ends and its teardown is never timed. The coordinator
/// waits for completions without a deadline: a valid long Criterion sample
/// must never be aborted. Each panic is captured, every thread is joined, and
/// the first payload is returned for the caller to resume after the measured
/// interval is recorded.
pub fn timed_workers(
    bodies: Vec<Box<dyn FnMut() + Send + 'static>>,
) -> (TimedRun, Option<Box<dyn Any + Send + 'static>>) {
    let count = bodies.len();
    let ready_gate = Arc::new(Barrier::new(count + 1));
    let start_gate = Arc::new(Barrier::new(count + 1));
    let (completions, completed) =
        mpsc::channel::<(usize, WorkerSpan, Option<Box<dyn Any + Send>>)>();
    let mut handles = Vec::with_capacity(count);
    for (index, mut body) in bodies.into_iter().enumerate() {
        let ready = Arc::clone(&ready_gate);
        let gate = Arc::clone(&start_gate);
        let completions = completions.clone();
        handles.push(thread::spawn(move || {
            ready.wait();
            gate.wait();
            let entry = Instant::now();
            let panic = panic::catch_unwind(AssertUnwindSafe(&mut body)).err();
            let finish = Instant::now();
            let _ = completions.send((index, WorkerSpan { entry, finish }, panic));
            // Hand the captured fixtures back to the coordinator. Releasing
            // them here would overlap the measured work of a slower peer.
            body
        }));
    }
    drop(completions);

    ready_gate.wait();
    let start = Instant::now();
    start_gate.wait();

    let sentinel = WorkerSpan {
        entry: start,
        finish: start,
    };
    let mut spans = vec![sentinel; count];
    let mut first_panic = None;
    for _ in 0..count {
        let (index, span, panic) = completed
            .recv()
            .expect("concurrent benchmark worker exited without completing");
        spans[index] = span;
        if first_panic.is_none() {
            first_panic = panic;
        }
    }
    // The measured interval ends when the last workload finished, not at
    // whatever instant the coordinator happened to process its completion.
    let end = spans.iter().map(|span| span.finish).max().unwrap_or(start);

    let mut teardown = Vec::with_capacity(count);
    for handle in handles {
        match handle.join() {
            Ok(body) => teardown.push(body),
            Err(payload) => {
                first_panic.get_or_insert(payload);
            }
        }
    }
    // Every body is released after `end` is fixed, so no fixture teardown
    // falls inside the interval returned to Criterion.
    drop(teardown);
    (TimedRun { start, end, spans }, first_panic)
}

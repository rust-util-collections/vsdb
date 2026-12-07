//! Regression coverage for the synchronized timing used by the concurrent
//! Criterion workloads. The same helper is included by the benchmark.

#![cfg(unix)]

#[path = "../benches/units/concurrent/timing.rs"]
mod timing;

use std::{
    any::Any,
    env,
    process::{Command, Stdio},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

const CHILD_ENV: &str = "VSDB_CONCURRENT_BENCH_TIMING_CHILD";
const PANIC_PAYLOAD: &str = "distinctive-bench-panic";

fn payload_message(payload: &(dyn Any + Send)) -> String {
    payload
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| payload.downcast_ref::<&str>().map(|s| s.to_string()))
        .unwrap_or_else(|| "non-string panic payload".to_owned())
}

fn busy_work(seed: u64) {
    let mut total = seed;
    for j in 0..4096u64 {
        total = total.wrapping_mul(6364136223846793005).wrapping_add(j);
    }
    std::hint::black_box(total);
}

#[test]
fn timing_helper_orders_every_worker_inside_the_measured_interval() {
    let workers = 4usize;
    // Each workload records its own instants so the helper's interval is
    // checked against the real work, not only against the spans it reports.
    type Observed = Arc<Vec<parking_lot::Mutex<Option<(Instant, Instant)>>>>;
    let observed: Observed = Arc::new(
        (0..workers)
            .map(|_| parking_lot::Mutex::new(None))
            .collect(),
    );
    let mut bodies: Vec<Box<dyn FnMut() + Send>> = Vec::with_capacity(workers);
    for index in 0..workers {
        let observed = Arc::clone(&observed);
        bodies.push(Box::new(move || {
            let begun = Instant::now();
            busy_work(index as u64);
            let ended = Instant::now();
            *observed[index].lock() = Some((begun, ended));
        }));
    }
    let (run, panic) = timing::timed_workers(bodies);
    assert!(panic.is_none(), "unexpected worker panic");
    assert_eq!(run.spans.len(), workers);
    for (index, span) in run.spans.iter().enumerate() {
        assert!(
            run.start <= span.entry,
            "worker {index} entered before the measured interval started"
        );
        assert!(
            span.entry <= span.finish,
            "worker {index} finished before it entered"
        );
        assert!(
            span.finish <= run.end,
            "worker {index} finished after the measured interval ended"
        );
        assert!(
            span.finish > run.start,
            "worker {index} reported the coordinator's placeholder span"
        );
        let (begun, ended) = observed[index]
            .lock()
            .expect("each worker must record its own workload interval");
        assert!(
            run.start <= begun,
            "worker {index} began its workload before the measured interval"
        );
        assert!(
            begun <= ended,
            "worker {index} recorded an inverted workload interval"
        );
        assert!(
            ended <= run.end,
            "worker {index} ended its workload after the measured interval"
        );
    }
    assert!(run.elapsed() > Duration::ZERO);
}

/// The fixtures a worker closure owns (map handles, buffers and the closure
/// allocation itself) must survive until the whole measured interval ends, so
/// a fast worker's teardown cannot overlap a slower peer's measured workload.
/// Dropping the closure on the worker thread after its own `finish` would
/// still tear the fixtures down inside the interval.
#[test]
fn timing_helper_keeps_every_worker_fixture_until_the_interval_ends() {
    struct DropStamp(Arc<parking_lot::Mutex<Option<Instant>>>);

    impl Drop for DropStamp {
        fn drop(&mut self) {
            *self.0.lock() = Some(Instant::now());
        }
    }

    let stamps = [
        Arc::new(parking_lot::Mutex::new(None)),
        Arc::new(parking_lot::Mutex::new(None)),
    ];
    let (first_finished, wait_for_first) = mpsc::channel();
    let mut bodies: Vec<Box<dyn FnMut() + Send>> = Vec::new();
    bodies.push(Box::new({
        let first = DropStamp(Arc::clone(&stamps[0]));
        move || {
            // Keep the captured fixtures alive through the workload; their
            // `Drop` runs with the closure, after the interval ends.
            let _ = &first;
            busy_work(3);
            let _ = first_finished.send(());
        }
    }));
    bodies.push(Box::new({
        let second = DropStamp(Arc::clone(&stamps[1]));
        move || {
            let _ = &second;
            wait_for_first
                .recv_timeout(Duration::from_secs(30))
                .expect("the fixture worker must finish its workload");
            thread::sleep(Duration::from_millis(100));
        }
    }));

    let (run, panic) = timing::timed_workers(bodies);
    assert!(panic.is_none(), "unexpected worker panic");
    assert_eq!(run.spans.len(), 2);
    assert_eq!(
        run.end,
        run.spans.iter().map(|span| span.finish).max().unwrap()
    );
    for (index, stamp) in stamps.iter().enumerate() {
        let dropped = stamp
            .lock()
            .expect("captured fixture must be dropped when its worker exits");
        assert!(
            dropped >= run.end,
            "fixture {index} tore down before the measured interval ended"
        );
    }
}

#[test]
fn timing_helper_returns_the_panic_payload_after_a_peer_completes() {
    let peer_done = Arc::new(AtomicBool::new(false));
    let mut bodies: Vec<Box<dyn FnMut() + Send>> = Vec::new();
    bodies.push(Box::new(|| panic!("{PANIC_PAYLOAD}")));
    bodies.push(Box::new({
        let peer_done = Arc::clone(&peer_done);
        move || {
            busy_work(7);
            peer_done.store(true, Ordering::SeqCst);
        }
    }));
    // Drive the helper on its own thread so a regression that strands a peer
    // behind a panicking worker is reported as a timeout here instead of
    // hanging the whole workspace suite.
    let (done_tx, done_rx) = mpsc::channel();
    thread::spawn(move || {
        let outcome = timing::timed_workers(bodies);
        let _ = done_tx.send(outcome);
    });
    let (run, payload) = done_rx
        .recv_timeout(Duration::from_secs(30))
        .expect("timing helper stalled; a panicking worker must not block its peers");
    assert_eq!(run.spans.len(), 2);
    let payload = payload.expect("coordinator must observe the worker panic");
    assert_eq!(
        payload_message(payload.as_ref()),
        PANIC_PAYLOAD,
        "coordinator observed a different panic payload"
    );
    assert!(
        peer_done.load(Ordering::SeqCst),
        "the non-panicking peer must run to completion"
    );
}

fn child_coordinator() -> ! {
    let peer_done = Arc::new(AtomicBool::new(false));
    let mut bodies: Vec<Box<dyn FnMut() + Send>> = Vec::new();
    bodies.push(Box::new(|| panic!("{PANIC_PAYLOAD}")));
    bodies.push(Box::new({
        let peer_done = Arc::clone(&peer_done);
        move || {
            busy_work(11);
            peer_done.store(true, Ordering::SeqCst);
        }
    }));
    let (_run, payload) = timing::timed_workers(bodies);
    let payload = payload.expect("coordinator must observe the worker panic");
    let message = payload_message(payload.as_ref());
    println!("\nCOORDINATOR_SAW={message}");
    if message == PANIC_PAYLOAD && peer_done.load(Ordering::SeqCst) {
        std::process::exit(0);
    }
    std::process::exit(3);
}

#[test]
fn panicking_worker_is_observed_by_a_child_coordinator_within_a_deadline() {
    if env::var_os(CHILD_ENV).is_some() {
        child_coordinator();
    }

    let mut child = Command::new(env::current_exe().unwrap())
        .args([
            "--exact",
            "panicking_worker_is_observed_by_a_child_coordinator_within_a_deadline",
            "--nocapture",
        ])
        .env(CHILD_ENV, "1")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn timing child");

    let deadline = Instant::now() + Duration::from_secs(30);
    let status = loop {
        match child.try_wait().expect("poll timing child") {
            Some(status) => break status,
            None if Instant::now() >= deadline => {
                let _ = child.kill();
                let output = child.wait_with_output().expect("reap stalled child");
                panic!(
                    "timing child stalled past its deadline\nstdout:\n{}\nstderr:\n{}",
                    String::from_utf8_lossy(&output.stdout),
                    String::from_utf8_lossy(&output.stderr),
                );
            }
            None => thread::sleep(Duration::from_millis(20)),
        }
    };
    let output = child
        .wait_with_output()
        .expect("collect timing child output");
    assert!(
        status.success(),
        "timing child failed: {status}\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    let expected = format!("COORDINATOR_SAW={PANIC_PAYLOAD}");
    assert!(
        stdout.lines().any(|line| line == expected),
        "child did not report the exact observed panic payload\nstdout:\n{stdout}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stderr),
    );
}

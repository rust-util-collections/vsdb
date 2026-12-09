//! Registers the shared durability-helper self-test exactly once.
//!
//! The helper module is included by several integration binaries for its
//! `await_ack` function; its subprocess self-test lives here so it runs in a
//! single binary instead of once per includer.

#[path = "common/durability_child.rs"]
mod durability_child;

use std::{
    env,
    process::Command,
    thread,
    time::{Duration, Instant},
};

const MODE: &str = "VSDB_DURABILITY_HELPER_MODE";
const TEST: &str = "acknowledgement_waits_are_bounded";

fn run_child_mode() -> bool {
    let Ok(mode) = env::var(MODE) else {
        return false;
    };
    match mode.as_str() {
        "ack" => {
            durability_child::acknowledge("ok");
            thread::sleep(Duration::from_secs(60));
        }
        "ack-exit" => durability_child::acknowledge("ok"),
        "exit" => {}
        "exit-2" => std::process::exit(2),
        "silent" => thread::sleep(Duration::from_secs(60)),
        "garbled" => {
            // Publish a non-UTF-8 payload instead of a usable acknowledgment
            // and keep running; the parent must reject and reap the child.
            durability_child::acknowledge([0xff]);
            thread::sleep(Duration::from_secs(60));
        }
        other => panic!("unknown helper mode {other}"),
    }
    true
}

#[test]
fn acknowledgement_waits_are_bounded() {
    if run_child_mode() {
        return;
    }

    let exe = env::current_exe().unwrap();
    let command = |mode: &str| {
        let mut command = Command::new(&exe);
        command
            .args(["--exact", TEST, "--nocapture"])
            .env(MODE, mode);
        command
    };

    let (mut child, ack) =
        durability_child::await_ack(command("ack"), Duration::from_secs(20));
    assert_eq!(ack, "ok");
    assert!(child.try_wait().unwrap().is_none());
    let status = durability_child::kill_and_reap(child)
        .expect("an acknowledged running child must be forcibly terminated");
    assert!(!status.success(), "the child must not exit normally");

    {
        let mut child = command("exit-2").spawn().unwrap();
        let Some(status) =
            durability_child::wait_for_exit(&mut child, Duration::from_secs(10))
                .expect("inspect writer")
        else {
            let _ = durability_child::kill_and_reap(child);
            panic!("the writer must exit within the deadline");
        };
        assert_eq!(status.code(), Some(2));
        assert!(!durability_child::forced_termination(status));
        let error = durability_child::kill_and_reap(child)
            .expect_err("an independently exited writer must be rejected");
        assert_eq!(error.status().and_then(|status| status.code()), Some(2));
    }

    let started = Instant::now();
    let early = durability_child::try_await_ack(command("exit"), Duration::from_secs(5))
        .expect_err("an early exit must be reported");
    assert!(early.status().is_some(), "the exited child must be reaped");
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "an exited child must be reported promptly"
    );

    let started = Instant::now();
    let silent =
        durability_child::try_await_ack(command("silent"), Duration::from_millis(200))
            .expect_err("a missing acknowledgment must time out");
    assert!(
        silent.status().is_some(),
        "the killed child must be reaped after a timeout"
    );
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "the deadline must bound a silent child"
    );

    // A non-UTF-8 acknowledgment is unusable even though the child is alive.
    // The helper must reject it and kill and reap the child instead of
    // waiting for the process to exit.
    let started = Instant::now();
    let garbled =
        durability_child::try_await_ack(command("garbled"), Duration::from_secs(5))
            .expect_err("an unusable acknowledgment must be reported");
    assert!(
        garbled.status().is_some(),
        "the rejected child must be killed and reaped"
    );
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "an unusable acknowledgment must not block on the live child"
    );
}

#[test]
fn exited_writer_is_rejected_even_with_an_acknowledgment() {
    if run_child_mode() {
        return;
    }

    // A deterministic writer that publishes its acknowledgment and exits
    // successfully. The parent observes the exit before accepting the crash
    // handoff, so the acknowledgment must not make the writer a crash
    // candidate.
    let exe = env::current_exe().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let ack = dir.path().join("ack");
    let mut child = Command::new(&exe)
        .args(["--exact", TEST, "--nocapture"])
        .env(MODE, "ack-exit")
        .env(durability_child::ACK_FILE_ENV, &ack)
        .stdout(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let Some(status) =
        durability_child::wait_for_exit(&mut child, Duration::from_secs(10))
            .expect("inspect writer")
    else {
        let _ = durability_child::kill_and_reap(child);
        panic!("the acknowledgment writer did not exit within the deadline");
    };
    assert!(status.success(), "the writer must exit successfully");
    assert!(ack.exists(), "the writer must publish its acknowledgment");

    let error = durability_child::try_await_ack_of(child, ack, Duration::from_secs(1))
        .expect_err("an exited writer must be rejected even after acknowledging");
    assert!(
        error.status().is_some(),
        "the exited writer must still be reaped"
    );
}

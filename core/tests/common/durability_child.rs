//! Bounded acknowledgment handling shared by durability parent tests.
//!
//! A child signals a durability fence by writing a dedicated file chosen by
//! the parent. The parent polls only that file, never libtest's stdout, so
//! test-harness formatting or unrelated child output cannot affect the
//! handoff. The parent enforces a deadline and attempts to kill and reap the
//! child on every failure path, reporting whether it was reaped.

use std::{
    env, fs,
    io::ErrorKind,
    path::{Path, PathBuf},
    process::{Child, Command, ExitStatus, Stdio},
    thread,
    time::{Duration, Instant},
};

/// Environment variable carrying the parent-chosen acknowledgment file.
pub const ACK_FILE_ENV: &str = "VSDB_DURABILITY_ACK_FILE";

/// A failed acknowledgment wait. A status is available if the child was reaped.
#[derive(Debug)]
pub struct AckError {
    message: String,
    reaped: Option<ExitStatus>,
}

impl AckError {
    /// The reaped child's exit status, or `None` if the process could not be
    /// waited for.
    pub fn status(&self) -> Option<ExitStatus> {
        self.reaped
    }
}

impl std::fmt::Display for AckError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.status() {
            Some(status) => write!(formatter, "{} (child {status})", self.message),
            None => formatter.write_str(&self.message),
        }
    }
}

fn staging_path(path: &Path) -> PathBuf {
    path.with_extension("tmp")
}

fn remove_ack_files(path: &Path) {
    let _ = fs::remove_file(path);
    let _ = fs::remove_file(staging_path(path));
}

/// Writes `payload` to the acknowledgment file chosen by the parent.
///
/// A durability child calls this only after the fence the parent waits for.
/// The payload is written to a staging file and renamed into place, so the
/// parent never observes a partial acknowledgment.
pub fn acknowledge(payload: impl AsRef<[u8]>) {
    let path = PathBuf::from(
        env::var_os(ACK_FILE_ENV)
            .expect("durability child is missing the acknowledgment file"),
    );
    let staging = staging_path(&path);
    fs::write(&staging, payload.as_ref()).expect("write durability acknowledgment");
    fs::rename(&staging, &path).expect("publish durability acknowledgment");
}

/// Spawns `command` and waits up to `timeout` for its acknowledgment file.
///
/// Returns the still-running child and the trimmed text it acknowledged. The
/// child is killed and reaped if it exits before acknowledging, its
/// acknowledgment cannot be read, or the deadline passes. An exited writer is
/// rejected even when it left an acknowledgment file, because a
/// crash-durability test needs a process the parent can still kill. Call
/// [`kill_and_reap`] after using a successfully acknowledged child.
pub fn try_await_ack(
    mut command: Command,
    timeout: Duration,
) -> Result<(Child, String), AckError> {
    let directory = tempfile::Builder::new()
        .prefix("vsdb-durability-")
        .tempdir()
        .map_err(|error| AckError {
            message: format!("create private acknowledgment directory: {error}"),
            reaped: None,
        })?;
    let ack = directory.path().join("ack");
    command
        .env(ACK_FILE_ENV, &ack)
        // The handoff does not use stdout. Discarding it keeps unrelated
        // child output from filling a pipe that the parent never drains.
        .stdout(Stdio::null());
    let child = command.spawn().map_err(|error| AckError {
        message: format!("spawn durability child: {error}"),
        reaped: None,
    })?;
    try_await_ack_of(child, ack, timeout)
}

/// Waits for an already-spawned child's acknowledgment file.
///
/// `ack` must be the path the parent supplied through [`ACK_FILE_ENV`]. Tests
/// use this to decide a child that already exited, including one that left an
/// acknowledgment behind. See [`try_await_ack`] for the failure handling.
pub fn try_await_ack_of(
    mut child: Child,
    ack: PathBuf,
    timeout: Duration,
) -> Result<(Child, String), AckError> {
    let deadline = Instant::now() + timeout;
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                // An exited writer cannot be killed for the crash handoff,
                // even if it managed to publish an acknowledgment first.
                remove_ack_files(&ack);
                return Err(AckError {
                    message: "child exited before the crash handoff".into(),
                    reaped: Some(status),
                });
            }
            Ok(None) => {}
            Err(error) => {
                return Err(fail(
                    &mut child,
                    &ack,
                    &format!("failed to inspect durability child: {error}"),
                ));
            }
        }
        match fs::read(&ack) {
            Ok(bytes) => match child.try_wait() {
                // Confirm the writer is still running. A process that
                // acknowledged and then exited is not a crash candidate.
                Ok(None) => {
                    remove_ack_files(&ack);
                    return match String::from_utf8(bytes) {
                        Ok(payload) => Ok((child, payload.trim().to_owned())),
                        Err(_) => Err(fail(
                            &mut child,
                            &ack,
                            "acknowledgment is not valid UTF-8",
                        )),
                    };
                }
                Ok(Some(status)) => {
                    remove_ack_files(&ack);
                    return Err(AckError {
                        message: "child exited before the crash handoff".into(),
                        reaped: Some(status),
                    });
                }
                Err(error) => {
                    return Err(fail(
                        &mut child,
                        &ack,
                        &format!("failed to inspect durability child: {error}"),
                    ));
                }
            },
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => {
                return Err(fail(
                    &mut child,
                    &ack,
                    &format!("acknowledgment file is unreadable: {error}"),
                ));
            }
        }
        let now = Instant::now();
        if now >= deadline {
            return Err(fail(
                &mut child,
                &ack,
                &format!("child did not acknowledge within {timeout:?}"),
            ));
        }
        thread::sleep((deadline - now).min(Duration::from_millis(10)));
    }
}

/// Waits for `command`'s acknowledgment, panicking on failure.
///
/// See [`try_await_ack`] for the failure handling.
pub fn await_ack(command: Command, timeout: Duration) -> (Child, String) {
    match try_await_ack(command, timeout) {
        Ok(acknowledged) => acknowledged,
        Err(error) => panic!("{error}"),
    }
}

fn fail(child: &mut Child, ack: &Path, message: &str) -> AckError {
    let status = best_effort_reap(child);
    remove_ack_files(ack);
    AckError {
        message: message.to_owned(),
        reaped: status,
    }
}

/// How long a failed handoff waits for a killed child to exit.
const REAP_TIMEOUT: Duration = Duration::from_secs(5);

/// Kills a still-running child and reaps it, returning its termination status.
///
/// A crash-durability parent must confirm that the writer was still running
/// and died from the kill before it treats later recovery as crash recovery.
/// An already-exited writer is reported as a failure, even when it left an
/// acknowledgment file, as are a kill or wait error and a status that does
/// not match the termination requested by the harness.
pub fn kill_and_reap(mut child: Child) -> Result<ExitStatus, AckError> {
    match child.try_wait() {
        Ok(Some(status)) => {
            return Err(AckError {
                message: "child exited before the crash handoff".into(),
                reaped: Some(status),
            });
        }
        Ok(None) => {}
        Err(error) => {
            let reaped = best_effort_reap(&mut child);
            return Err(AckError {
                message: format!("failed to inspect durability child: {error}"),
                reaped,
            });
        }
    }
    if let Err(error) = force_kill(&mut child) {
        let reaped = best_effort_reap(&mut child);
        return Err(AckError {
            message: format!("failed to kill durability child: {error}"),
            reaped,
        });
    }
    let status = wait_for_exit(&mut child, REAP_TIMEOUT)
        .map_err(|error| AckError {
            message: format!("failed to reap durability child: {error}"),
            reaped: None,
        })?
        .ok_or_else(|| AckError {
            message: "timed out reaping durability child".into(),
            reaped: None,
        })?;
    if !forced_termination(status) {
        return Err(AckError {
            message: format!("durability child was not forcibly terminated ({status})"),
            reaped: Some(status),
        });
    }
    Ok(status)
}

/// Makes one more bounded kill-and-reap attempt after a handoff error,
/// returning the status when the child exits within [`REAP_TIMEOUT`].
fn best_effort_reap(child: &mut Child) -> Option<ExitStatus> {
    let _ = child.kill();
    wait_for_exit(child, REAP_TIMEOUT).ok().flatten()
}

pub fn wait_for_exit(
    child: &mut Child,
    timeout: Duration,
) -> std::io::Result<Option<ExitStatus>> {
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(status) = child.try_wait()? {
            return Ok(Some(status));
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Ok(None);
        }
        thread::sleep(remaining.min(Duration::from_millis(10)));
    }
}

/// The signal [`Child::kill`] sends on Unix.
#[cfg(unix)]
const SIGKILL: i32 = 9;

/// The exit code reserved by this harness for a Windows forced termination.
#[cfg(windows)]
const FORCED_EXIT_CODE: u32 = 0x5a17;

#[cfg(windows)]
fn force_kill(child: &mut Child) -> std::io::Result<()> {
    use std::os::windows::io::AsRawHandle;

    #[link(name = "kernel32")]
    // SAFETY: The system ABI and parameter types match HANDLE, UINT and BOOL.
    unsafe extern "system" {
        fn TerminateProcess(process: std::os::windows::io::RawHandle, code: u32) -> i32;
    }

    // SAFETY: The child owns a valid process handle for the duration of this call.
    if unsafe { TerminateProcess(child.as_raw_handle(), FORCED_EXIT_CODE) } == 0 {
        Err(std::io::Error::last_os_error())
    } else {
        Ok(())
    }
}

#[cfg(not(windows))]
fn force_kill(child: &mut Child) -> std::io::Result<()> {
    child.kill()
}

/// Whether the status matches the termination requested by this harness.
pub fn forced_termination(status: ExitStatus) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        status.signal() == Some(SIGKILL)
    }
    #[cfg(windows)]
    {
        status.code() == Some(FORCED_EXIT_CODE as i32)
    }
    #[cfg(not(any(unix, windows)))]
    {
        !status.success()
    }
}

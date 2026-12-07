use std::io::Read;
use std::path::PathBuf;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::thread;
use std::time::{Duration, Instant};
use tempfile::TempDir;

const STARTUP_TIMEOUT: Duration = Duration::from_secs(15);
const EXIT_TIMEOUT: Duration = Duration::from_secs(45);
const KILL_TIMEOUT: Duration = Duration::from_secs(5);
const POLL_INTERVAL: Duration = Duration::from_millis(10);

struct ChildGuard(Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if self.0.try_wait().ok().flatten().is_none() {
            let _ = kill_and_reap(&mut self.0);
        }
    }
}

fn kill_and_reap(child: &mut Child) -> Option<ExitStatus> {
    let _ = child.kill();
    let deadline = Instant::now() + KILL_TIMEOUT;
    loop {
        match child.try_wait() {
            Ok(Some(status)) => return Some(status),
            Ok(None) if Instant::now() < deadline => thread::sleep(POLL_INTERVAL),
            Ok(None) | Err(_) => return None,
        }
    }
}

struct IsolatedEnv {
    _root: TempDir,
    home: PathBuf,
    tmp: PathBuf,
}

impl IsolatedEnv {
    fn new() -> Self {
        let root = tempfile::tempdir().expect("create isolated process root");
        let home = root.path().join("home");
        let tmp = root.path().join("tmp");
        std::fs::create_dir_all(&home).expect("create child home directory");
        std::fs::create_dir_all(&tmp).expect("create child temporary directory");
        Self { _root: root, home, tmp }
    }

    fn command(&self) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_rcode-minimal"));
        command
            .env_clear()
            .env("HOME", &self.home)
            .env("USERPROFILE", &self.home)
            .env("TMPDIR", &self.tmp)
            .current_dir(&self.tmp);
        #[cfg(windows)]
        command.env("TEMP", &self.tmp).env("TMP", &self.tmp);
        #[cfg(windows)]
        for key in ["SystemRoot", "windir"] {
            if let Some(value) = std::env::var_os(key) {
                command.env(key, value);
            }
        }
        command
    }

    fn namespace(&self) -> PathBuf {
        self.home
            .join(".rcode")
            .join("local")
            .join("checkpoints")
            .join("minimal")
    }
}

fn generation(namespace: &PathBuf, id: &str) -> PathBuf {
    namespace.join("generations").join(id)
}
fn take_output(child: &mut Child) -> (String, String) {
    let mut stdout = String::new();
    if let Some(mut pipe) = child.stdout.take() {
        pipe.read_to_string(&mut stdout).expect("read child stdout");
    }
    let mut stderr = String::new();
    if let Some(mut pipe) = child.stderr.take() {
        pipe.read_to_string(&mut stderr).expect("read child stderr");
    }
    (stdout, stderr)
}

fn abort_child(child: &mut Child, reason: String) -> ! {
    let Some(status) = kill_and_reap(child) else {
        panic!("{reason}; child did not exit within {KILL_TIMEOUT:?} after kill");
    };
    let (stdout, stderr) = take_output(child);
    panic!("{reason} (killed with {status}): stdout={stdout}; stderr={stderr}");
}

fn wait_exit_with_output(child: &mut Child, timeout: Duration) -> (ExitStatus, String, String) {
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(status) = child.try_wait().expect("check child exit") {
            let (stdout, stderr) = take_output(child);
            return (status, stdout, stderr);
        }
        if Instant::now() >= deadline {
            abort_child(child, format!("child did not exit within {timeout:?}"));
        }
        thread::sleep(POLL_INTERVAL);
    }
}

#[cfg(unix)]
fn wait_for_engine_running(child: &mut Child, namespace: &PathBuf) {
    // The lock file survives a restart, but its exclusive OS lock does not. There is no
    // startup message to await, so poll the lock and process state with a bounded deadline.
    let lock_path = namespace.join("lock");
    let deadline = Instant::now() + STARTUP_TIMEOUT;
    loop {
        if let Some(status) = child.try_wait().expect("check minimal startup") {
            let (stdout, stderr) = take_output(child);
            panic!("minimal exited during startup ({status}): stdout={stdout}; stderr={stderr}");
        }
        match std::fs::OpenOptions::new().read(true).write(true).open(&lock_path) {
            Ok(file) => match file.try_lock() {
                Err(std::fs::TryLockError::WouldBlock) => return,
                Ok(()) => drop(file),
                Err(std::fs::TryLockError::Error(error)) => {
                    panic!("failed to probe {}: {error}", lock_path.display());
                }
                #[allow(unreachable_patterns)]
                Err(error) => panic!("failed to probe {}: {error:?}", lock_path.display()),
            },
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => panic!("failed to open {}: {error}", lock_path.display()),
        }
        if Instant::now() >= deadline {
            abort_child(child, format!("timed out waiting for {} to be locked", lock_path.display()));
        }
        thread::sleep(POLL_INTERVAL);
    }
}

#[cfg(unix)]
fn run_and_terminate(env: &IsolatedEnv) {
    let namespace = env.namespace();
    let mut child = ChildGuard(
        env.command()
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn minimal preset"),
    );
    wait_for_engine_running(&mut child.0, &namespace);
    let pid = child.0.id().to_string();
    let mut signal_process = ChildGuard(
        Command::new("/bin/kill")
            .env_clear()
            .args(["-TERM", &pid])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("send SIGTERM to minimal preset"),
    );
    let (signal_status, _, signal_stderr) = wait_exit_with_output(&mut signal_process.0, KILL_TIMEOUT);
    assert!(signal_status.success(), "kill -TERM failed for pid {pid}: {signal_stderr}");
    let (status, stdout, stderr) = wait_exit_with_output(&mut child.0, EXIT_TIMEOUT);
    assert_eq!(
        status.code(),
        Some(0),
        "clean SIGTERM exit failed ({status:?}): stdout={stdout}; stderr={stderr}"
    );
}

#[cfg(unix)]
#[test]
fn clean_starts_restore_and_commit_successive_generations() {
    let env = IsolatedEnv::new();
    let namespace = env.namespace();
    assert!(!namespace.exists(), "checkpoint namespace starts fresh");

    run_and_terminate(&env);
    assert!(generation(&namespace, "00000000000000000001").is_dir());

    run_and_terminate(&env);
    assert!(generation(&namespace, "00000000000000000002").is_dir());
}

#[test]
fn corrupt_newest_generation_fails_startup_before_clean_run() {
    let env = IsolatedEnv::new();
    let namespace = env.namespace();
    let newest = generation(&namespace, "00000000000000000001");
    std::fs::create_dir_all(newest.join("payloads"))
        .expect("create corrupt checkpoint generation layout");
    std::fs::write(newest.join("manifest.json"), b"{corrupt")
        .expect("corrupt newest checkpoint manifest");

    let mut failed = ChildGuard(
        env.command()
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("start with corrupt checkpoint"),
    );
    let (status, _stdout, stderr) = wait_exit_with_output(&mut failed.0, STARTUP_TIMEOUT);
    assert!(!status.success(), "corrupt checkpoint unexpectedly started cleanly");
    assert!(
        stderr.contains("checkpoint manifest is invalid"),
        "startup failure did not report the corrupt manifest: stderr={stderr}"
    );
    // Reaching the run path would commit generation 2 on shutdown.
    assert!(!generation(&namespace, "00000000000000000002").exists());
}

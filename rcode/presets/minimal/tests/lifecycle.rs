use std::path::PathBuf;
use std::process::{Command, Stdio};
use tempfile::TempDir;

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
        Self {
            _root: root,
            home,
            tmp,
        }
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
}

#[test]
fn clean_natural_exit_creates_no_global_lifecycle_state() {
    let env = IsolatedEnv::new();
    let output = env
        .command()
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .expect("run minimal preset");
    assert!(
        output.status.success(),
        "minimal preset did not exit cleanly ({:?}): stdout={}; stderr={}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        output.stdout.is_empty(),
        "minimal preset produced unexpected stdout: {}",
        String::from_utf8_lossy(&output.stdout)
    );
    assert!(
        output.stderr.is_empty(),
        "minimal preset produced unexpected stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        !env.home.join(".rcode").exists(),
        "minimal preset must not create global lifecycle or data-store state"
    );
}

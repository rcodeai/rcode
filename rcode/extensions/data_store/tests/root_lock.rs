//! `DST-ACC-06` lifetime root lock guard acceptance (`DST-API-05`, `PROTO-API-15`).

use rcode_core::{ConfigDocument, CoreError, Scope};
use rcode_data_store::{bootstrap_data_root, DataRoot, DataRootOwnership};
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use tempfile::TempDir;

const CHILD_ROOT_ENV: &str = "RCODE_DATA_STORE_ROOT_LOCK_CHILD";
const LOCK_FILE_NAME: &str = ".rcode-data-root.lock";

fn assert_send_sync<T: Send + Sync>() {}

fn assert_unavailable(error: CoreError) {
    match error {
        CoreError::External { extension, message } => {
            assert_eq!(extension, "data_store");
            assert_eq!(message, "data root ownership is unavailable");
        }
        other => panic!("expected value-free root ownership External error, got {other:?}"),
    }
}

fn root(path: &Path) -> DataRoot {
    DataRoot::new(path.to_path_buf()).expect("absolute test root")
}

fn acquire_err(path: &Path) -> CoreError {
    DataRootOwnership::acquire(&root(path))
        .err()
        .expect("expected root ownership acquisition to fail")
}

fn lock_inode(path: &Path) -> u64 {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        fs::metadata(path).expect("lock file metadata").ino()
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        0
    }
}

fn assert_only_lock_created(root_path: &Path) {
    assert!(
        !root_path.join("shared").exists(),
        "root lock must not create or touch shared config layout"
    );
    assert!(!root_path.join("local").exists());
    assert!(root_path.join(LOCK_FILE_NAME).is_file());
}

struct ReapOnDrop(Child);

impl Drop for ReapOnDrop {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn spawn_lock_child(root_path: &Path) -> ReapOnDrop {
    let executable = std::env::current_exe().expect("current test executable");
    let mut child = Command::new(executable)
        .args(["--exact", "child_root_lock_holder", "--nocapture"])
        .env(CHILD_ROOT_ENV, root_path)
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn lock child process");
    let stderr = child.stderr.take().expect("take child stderr");
    let child = ReapOnDrop(child);
    let mut reader = BufReader::new(stderr);
    let mut line = String::new();
    let read = reader
        .read_line(&mut line)
        .expect("read child ready line");
    assert_eq!(read, b"locked\n".len(), "child failed to acquire lock");
    assert_eq!(line, "locked\n");
    child
}

#[test]
fn guard_is_send_sync_and_does_not_require_clone() {
    assert_send_sync::<DataRootOwnership>();
}

#[test]
fn excludes_same_canonical_root_and_aliases_while_distinct_roots_coexist() {
    let temporary = TempDir::new().expect("temp dir");
    let parent = temporary.path().join("parent");
    let other = parent.join("other");
    fs::create_dir_all(&other).expect("create alias helper dir");
    let root_path = parent.join("root");

    let first = DataRootOwnership::acquire(&root(&root_path)).expect("first guard acquires");
    let dotdot_alias = other.join("..").join("root");
    assert_unavailable(acquire_err(&dotdot_alias));

    #[cfg(unix)]
    {
        let alias_parent = temporary.path().join("parent-link");
        std::os::unix::fs::symlink(&parent, &alias_parent).expect("create parent symlink");
        let symlink_alias = alias_parent.join("root");
        assert_unavailable(acquire_err(&symlink_alias));
    }

    let distinct_path = temporary.path().join("distinct-root");
    let distinct = DataRootOwnership::acquire(&root(&distinct_path))
        .expect("distinct roots lock concurrently");
    assert_only_lock_created(&root_path);
    assert_only_lock_created(&distinct_path);

    drop(distinct);
    drop(first);
    let reacquired = DataRootOwnership::acquire(&root(&root_path)).expect("released root reacquires");
    drop(reacquired);
}

#[test]
fn bootstrap_selector_validation_conflict_and_rootless_paths_do_no_io() {
    let temporary = TempDir::new().expect("temp dir");
    let home = temporary.path().join("home");
    fs::create_dir_all(&home).expect("create injected home");
    let scope = Scope::new_root(ConfigDocument::new());

    for invalid in [Path::new("relative-root"), Path::new("")] {
        let error = bootstrap_data_root(&scope, Some(invalid), None, Some(&home))
            .err()
            .expect("invalid explicit selector fails");
        assert!(matches!(error, CoreError::Config(_)));
        assert!(scope.service::<DataRoot>().is_none());
    }
    assert!(!home.join("relative-root").exists());
    assert!(!home.join(".rcode").exists());

    let rootless = bootstrap_data_root(&scope, None, None, None).expect("rootless bootstrap ok");
    assert!(rootless.is_none());
    assert!(fs::read_dir(&home).expect("read home").next().is_none());

    let injected_path = temporary.path().join("injected");
    let injected = Arc::new(root(&injected_path));
    scope
        .register_service::<DataRoot>(Arc::clone(&injected))
        .expect("pre-register injected DataRoot");

    let conflicting_root = temporary.path().join("conflicting-root");
    let conflict = bootstrap_data_root(
        &scope,
        Some(conflicting_root.as_path()),
        None,
        Some(&home),
    )
    .err()
    .expect("conflicting explicit selector fails");
    assert!(matches!(conflict, CoreError::Config(_)));
    assert!(!conflicting_root.exists());
    assert!(scope.service::<DataRoot>().is_some_and(|r| Arc::ptr_eq(&r, &injected)));

    let guard = bootstrap_data_root(&scope, None, None, Some(&home))
        .expect("injected bootstrap succeeds")
        .expect("guard returned");
    assert!(scope.service::<DataRoot>().is_some_and(|r| Arc::ptr_eq(&r, &injected)));
    assert!(guard_is_contended(&injected_path));
    drop(guard);
}

fn guard_is_contended(path: &Path) -> bool {
    DataRootOwnership::acquire(&root(path)).is_err()
}

#[test]
fn rejects_symlink_and_file_roots_and_unsafe_lock_targets() {
    let temporary = TempDir::new().expect("temp dir");

    let file_root = temporary.path().join("file-root");
    fs::write(&file_root, b"not a directory").expect("write file root");
    assert_unavailable(acquire_err(&file_root));

    #[cfg(unix)]
    {
        let real_dir = temporary.path().join("real-dir");
        fs::create_dir(&real_dir).expect("create real target dir");
        let symlink_root = temporary.path().join("symlink-root");
        std::os::unix::fs::symlink(&real_dir, &symlink_root).expect("create symlink root");
        assert_unavailable(acquire_err(&symlink_root));

        let target = temporary.path().join("target.lock");
        fs::write(&target, b"sentinel").expect("write lock target");
        let symlink_lock_root = temporary.path().join("symlink-lock-root");
        fs::create_dir(&symlink_lock_root).expect("create lock root");
        std::os::unix::fs::symlink(&target, symlink_lock_root.join(LOCK_FILE_NAME))
            .expect("create symlink lock file");
        assert_unavailable(acquire_err(&symlink_lock_root));
        assert_eq!(fs::read(&target).expect("read target"), b"sentinel");
    }

    let non_regular_root = temporary.path().join("non-regular-lock-root");
    fs::create_dir_all(non_regular_root.join(LOCK_FILE_NAME))
        .expect("create directory at lock path");
    assert_unavailable(acquire_err(&non_regular_root));
}

#[test]
fn guard_drop_releases_exclusion_with_surviving_scope_and_keeps_inode_across_failures() {
    let temporary = TempDir::new().expect("temp dir");
    let root_path = temporary.path().join("root");
    let scope = Scope::new_root(ConfigDocument::new());

    let guard = bootstrap_data_root(&scope, Some(root_path.as_path()), None, None)
        .expect("bootstrap ok")
        .expect("guard returned");
    let lock_path = root_path.join(LOCK_FILE_NAME);
    let inode = lock_inode(&lock_path);
    assert!(guard_is_contended(&root_path));
    assert_only_lock_created(&root_path);

    let scope_clone = scope.clone();
    let surviving = scope_clone.service::<DataRoot>().expect("root registered");
    drop(guard);
    assert!(!guard_is_contended(&root_path));

    let second = DataRootOwnership::acquire(&surviving).expect("reacquire after drop");
    assert_eq!(lock_inode(&lock_path), inode);
    assert!(scope_clone.service::<DataRoot>().is_some());
    drop(second);

    // Simulated host startup failure after bootstrap drops its guard and releases exclusion.
    let failed_startup = (|| -> Result<(), CoreError> {
        let _startup_guard = bootstrap_data_root(&scope, None, None, None)?
            .expect("startup guard");
        Err(CoreError::Config("simulated host startup failure".to_string()))
    })();
    assert!(failed_startup.is_err());
    assert_eq!(lock_inode(&lock_path), inode);
    let reacquired = DataRootOwnership::acquire(&root(&root_path)).expect("reacquire after failure");
    drop(reacquired);
    assert_eq!(lock_inode(&lock_path), inode);
}

#[test]
fn child_process_exclusion_clean_release_and_kill_keep_lock_file() {
    let temporary = TempDir::new().expect("temp dir");
    let root_path = temporary.path().join("root");
    fs::create_dir_all(root_path.join("sub")).expect("prepare alias subdir");
    let lock_path = root_path.join(LOCK_FILE_NAME);

    let mut child = spawn_lock_child(&root_path);
    let inode = lock_inode(&lock_path);
    assert_unavailable(acquire_err(&root_path));
    assert_only_lock_created(&root_path);

    {
        let mut stdin = child.0.stdin.take().expect("child stdin");
        stdin
            .write_all(b"release\n")
            .expect("signal child release");
    }
    let status = child.0.wait().expect("wait for child clean exit");
    assert!(status.success());

    let after_clean = DataRootOwnership::acquire(&root(&root_path)).expect("reacquire after clean exit");
    drop(after_clean);
    assert_eq!(lock_inode(&lock_path), inode);

    let mut killed_child = spawn_lock_child(&root_path);
    assert_unavailable(acquire_err(&root_path));
    killed_child.0.kill().expect("kill lock child");
    let _ = killed_child.0.wait();

    let after_kill = DataRootOwnership::acquire(&root(&root_path)).expect("reacquire after child kill");
    drop(after_kill);
    assert_eq!(lock_inode(&lock_path), inode);
    assert_only_lock_created(&root_path);
}

#[test]
fn child_root_lock_holder() {
    let Some(path) = std::env::var_os(CHILD_ROOT_ENV).map(PathBuf::from) else {
        return;
    };
    let guard = DataRootOwnership::acquire(&root(&path)).expect("child acquires root lock");
    {
        let mut stderr = std::io::stderr().lock();
        stderr.write_all(b"locked\n").expect("write child ready");
        stderr.flush().expect("flush child ready");
    }
    let mut line = String::new();
    let _ = std::io::stdin().lock().read_line(&mut line);
    drop(guard);
}

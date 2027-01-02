//! Durable cross-device session moves. All entry points require the workspace transaction gate.
use crate::{common::data_error, id};
use rcode_core::CoreResult;
use rcode_protocol::{SessionId, WorkspaceStorageEntry};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

const PREFIX: &str = ".session-move-";
static NEXT: AtomicU64 = AtomicU64::new(0);

#[cfg(test)]
thread_local! {
    static FAIL_AFTER: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
    static FAULT_FIRED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}
#[cfg(test)]
fn fault() -> CoreResult<()> {
    FAIL_AFTER.with(|counter| match counter.get() {
        Some(0) => {
            counter.set(None);
            FAULT_FIRED.with(|fired| fired.set(true));
            Err(data_error("injected move interruption"))
        }
        Some(n) => { counter.set(Some(n - 1)); Ok(()) }
        None => Ok(()),
    })
}


#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Journal {
    version: u8,
    source: String,
    target: String,
    session: String,
    transaction: String,
    phase: Phase,
}
#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Phase { Preparing, Verified, Retired }

fn invalid() -> rcode_core::CoreError { data_error("invalid or conflicting session move evidence") }
fn uuid(s: &str) -> bool {
    let b = s.as_bytes();
    b.len() == 36 && b.iter().enumerate().all(|(i, c)| match i {
        8 | 13 | 18 | 23 => *c == b'-',
        14 => *c == b'4',
        19 => matches!(*c, b'8' | b'9' | b'a' | b'b'),
        _ => c.is_ascii_digit() || (b'a'..=b'f').contains(c),
    })
}
fn real_dir(path: &Path) -> CoreResult<bool> {
    match fs::symlink_metadata(path) {
        Ok(m) if m.file_type().is_dir() => Ok(true),
        Ok(_) => Err(invalid()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e.into()),
    }
}
fn require_dir(path: &Path) -> CoreResult<()> { if real_dir(path)? { Ok(()) } else { Err(invalid()) } }
fn validate_entry(entry: &WorkspaceStorageEntry) -> CoreResult<()> {
    if !uuid(&entry.id) || entry.root.file_name().and_then(|v| v.to_str()) != Some(&entry.id) || !entry.root.is_absolute() { return Err(invalid()); }
    let mut p = PathBuf::new();
    for component in entry.root.components() { p.push(component); require_dir(&p)?; }
    Ok(())
}
fn sync_dir(path: &Path) -> CoreResult<()> {
    #[cfg(test)] fault()?;
    super::sync_append_transaction_parent_directory_sync(path)?;
    #[cfg(test)] fault()?;
    Ok(())
}
fn sync_chain(target: &WorkspaceStorageEntry, dst: &Path) -> CoreResult<()> {
    sync_tree(dst)?;
    sync_dir(&target.root.join("sessions"))?;
    sync_dir(&target.root)?;
    sync_dir(target.root.parent().ok_or_else(invalid)?)
}
fn inspect_tree(path: &Path) -> CoreResult<()> {
    require_dir(path)?;
    for entry in fs::read_dir(path)? {
        let entry = entry?;
        let ty = entry.file_type()?;
        if ty.is_dir() { inspect_tree(&entry.path())?; }
        else if !ty.is_file() { return Err(invalid()); }
    }
    Ok(())
}
fn copy_tree(source: &Path, target: &Path) -> CoreResult<()> {
    require_dir(source)?;
    #[cfg(test)] fault()?;
    fs::create_dir(target)?;
    #[cfg(test)] fault()?;
    for entry in fs::read_dir(source)? {
        let entry = entry?;
        let ty = entry.file_type()?;
        let dst = target.join(entry.file_name());
        if ty.is_dir() { copy_tree(&entry.path(), &dst)?; }
        else if ty.is_file() {
            let mut input = File::open(entry.path())?;
            #[cfg(test)] fault()?;
            let mut output = OpenOptions::new().write(true).create_new(true).open(dst)?;
            #[cfg(test)] fault()?;
            std::io::copy(&mut input, &mut output)?;
            #[cfg(test)] fault()?;
            output.sync_all()?;
            #[cfg(test)] fault()?;
        } else { return Err(invalid()); }
    }
    sync_dir(target)
}
fn same_tree(a: &Path, b: &Path) -> CoreResult<bool> {
    require_dir(a)?; require_dir(b)?;
    let mut left = fs::read_dir(a)?.map(|e| e.map(|e| e.file_name())).collect::<Result<Vec<_>, _>>()?;
    let mut right = fs::read_dir(b)?.map(|e| e.map(|e| e.file_name())).collect::<Result<Vec<_>, _>>()?;
    left.sort(); right.sort();
    if left != right { return Ok(false); }
    for name in left {
        let x = a.join(&name); let y = b.join(&name);
        let tx = fs::symlink_metadata(&x)?.file_type(); let ty = fs::symlink_metadata(&y)?.file_type();
        if tx.is_dir() && ty.is_dir() { if !same_tree(&x, &y)? { return Ok(false); } }
        else if tx.is_file() && ty.is_file() {
            let (mut x, mut y) = (File::open(x)?, File::open(y)?);
            let mut remaining = x.metadata()?.len();
            if remaining != y.metadata()?.len() { return Ok(false); }
            let (mut xb, mut yb) = ([0u8; 8192], [0u8; 8192]);
            while remaining != 0 {
                let n = remaining.min(xb.len() as u64) as usize;
                x.read_exact(&mut xb[..n])?; y.read_exact(&mut yb[..n])?;
                if xb[..n] != yb[..n] { return Ok(false); }
                remaining -= n as u64;
            }
        } else { return Err(invalid()); }
    }
    Ok(true)
}
fn sync_tree(path: &Path) -> CoreResult<()> {
    require_dir(path)?;
    for e in fs::read_dir(path)? {
        let e = e?; let ty = e.file_type()?;
        if ty.is_dir() { sync_tree(&e.path())?; }
        else if ty.is_file() {
            #[cfg(test)] fault()?;
            File::open(e.path())?.sync_all()?;
            #[cfg(test)] fault()?;
        } else { return Err(invalid()); }
    }
    sync_dir(path)
}
fn names(j: &Journal, source: &WorkspaceStorageEntry, target: &WorkspaceStorageEntry) -> (PathBuf, PathBuf, PathBuf, PathBuf, PathBuf) {
    let private = format!("{PREFIX}{}", j.transaction);
    (target.root.join(format!("{private}.json")), target.root.join(format!("{private}.stage")), source.root.join(format!("{private}.backup")), source.root.join("sessions").join(&j.session), target.root.join("sessions").join(&j.session))
}
fn scratch_name(transaction: &str, phase_update: bool) -> String {
    format!("{PREFIX}scratch-{transaction}{}", if phase_update { ".new" } else { ".tmp" })
}
fn valid_scratch(name: &str) -> bool {
    let Some(rest) = name.strip_prefix(&format!("{PREFIX}scratch-")) else { return false };
    if let Some(tx) = rest.strip_suffix(".new") {
        !tx.is_empty() && tx.bytes().all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
    } else if let Some(tx) = rest.strip_suffix(".tmp") {
        !tx.is_empty() && tx.bytes().all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
    } else { false }
}
fn persist(path: &Path, journal: &Journal, initial: bool) -> CoreResult<()> {
    let bytes = serde_json::to_vec(journal).map_err(|_| invalid())?;
    let scratch = path.parent().ok_or_else(invalid)?.join(scratch_name(&journal.transaction, !initial));
    #[cfg(test)] fault()?;
    let mut f = OpenOptions::new().write(true).create_new(true).open(&scratch)?;
    #[cfg(test)] fault()?;
    f.write_all(&bytes)?;
    #[cfg(test)] fault()?;
    f.sync_all()?;
    drop(f);
    #[cfg(test)] fault()?;
    // Initial publication is non-overwriting; a phase update atomically replaces only this
    // transaction's own canonical journal via rename of its synced scratch file.
    if initial {
        fs::hard_link(&scratch, path)?;
        sync_dir(path.parent().ok_or_else(invalid)?)?;
        fs::remove_file(&scratch)?;
    } else {
        fs::rename(&scratch, path)?;
    }
    sync_dir(path.parent().ok_or_else(invalid)?)
}
fn cleanup_tree(path: &Path) -> CoreResult<()> {
    inspect_tree(path)?;
    #[cfg(test)] fault()?;
    fs::remove_dir_all(path)?;
    #[cfg(test)] fault()?;
    sync_dir(path.parent().ok_or_else(invalid)?)
}
fn validate_recovery(j: &Journal, source: &WorkspaceStorageEntry, target: &WorkspaceStorageEntry) -> CoreResult<()> {
    let (_, stage, backup, src, dst) = names(j, source, target);
    require_dir(&source.root.join("sessions"))?;
    require_dir(&target.root.join("sessions"))?;
    let (staged, backed, original, published) = (real_dir(&stage)?, real_dir(&backup)?, real_dir(&src)?, real_dir(&dst)?);
    if staged { inspect_tree(&stage)?; }
    if backed { inspect_tree(&backup)?; }
    if original { inspect_tree(&src)?; }
    if published { inspect_tree(&dst)?; }
    match j.phase {
        Phase::Preparing if !backed && original && !published => Ok(()),
        Phase::Verified if !published && original && !backed => Ok(()),
        Phase::Verified if published && !staged && original && !backed && same_tree(&src, &dst)? => Ok(()),
        Phase::Verified if published && !staged && !original && backed => Ok(()),
        Phase::Retired if !staged && !original && published => Ok(()),
        _ => Err(invalid()),
    }
}
// Returns Ok(true) when durable retirement succeeded but cleanup still owes work (journal kept if present).
fn finish(j: &mut Journal, source: &WorkspaceStorageEntry, target: &WorkspaceStorageEntry) -> CoreResult<bool> {
    let (journal, stage, backup, src, dst) = names(j, source, target);
    require_dir(&source.root.join("sessions"))?; require_dir(&target.root.join("sessions"))?;
    let (has_stage, has_backup, has_src, has_dst) = (real_dir(&stage)?, real_dir(&backup)?, real_dir(&src)?, real_dir(&dst)?);
    match j.phase {
        Phase::Preparing => {
            if has_backup || !has_src || has_dst { return Err(invalid()); }
            inspect_tree(&src)?;
            if has_stage { cleanup_tree(&stage)?; }
        }
        Phase::Verified => {
            if has_stage && has_dst || has_backup && has_src { return Err(invalid()); }
            if !has_dst {
                if !has_src || has_backup { return Err(invalid()); }
                inspect_tree(&src)?;
                if has_stage { cleanup_tree(&stage)?; }
            } else {
                if has_stage || (!has_src && !has_backup) { return Err(invalid()); }
                if has_src {
                    if !same_tree(&src, &dst)? { return Err(invalid()); }
                } else if !same_tree(&backup, &dst)? { return Err(invalid()); }
                // Pre-retirement durability barrier: source stays untouched and journal kept on failure.
                sync_chain(target, &dst)?;
                // Barrier passed: every post-barrier failure reports deferred cleanup (Ok(true)), never Err.
                let post_barrier = (|| -> CoreResult<()> {
                    if has_src {
                        #[cfg(test)] fault()?;
                        fs::rename(&src, &backup)?;
                        #[cfg(test)] fault()?;
                        sync_dir(&source.root.join("sessions"))?;
                        sync_dir(&source.root)?;
                    } else {
                        sync_dir(&source.root.join("sessions"))?;
                        sync_dir(&source.root)?;
                    }
                    j.phase = Phase::Retired;
                    persist(&journal, j, false)?;
                    cleanup_tree(&backup)?;
                    #[cfg(test)] fault()?;
                    fs::remove_file(&journal)?;
                    #[cfg(test)] fault()?;
                    sync_dir(&target.root)?;
                    Ok(())
                })();
                return Ok(post_barrier.is_err());
            }
        }
        Phase::Retired => {
            if has_stage || has_src || !has_dst { return Err(invalid()); }
            sync_chain(target, &dst)?;
            let cleanup = (|| -> CoreResult<()> {
                if has_backup { cleanup_tree(&backup)?; }
                #[cfg(test)] fault()?;
                fs::remove_file(&journal)?;
                #[cfg(test)] fault()?;
                sync_dir(&target.root)?;
                Ok(())
            })();
            return Ok(cleanup.is_err());
        }
    }
    fs::remove_file(&journal)?;
    sync_dir(&target.root)?;
    Ok(false)
}

pub(super) fn transfer(
    source: &WorkspaceStorageEntry,
    target: &WorkspaceStorageEntry,
    session: &SessionId,
    close_handoff: &mut dyn FnMut() -> CoreResult<()>,
) -> CoreResult<bool> {
    validate_entry(source)?; validate_entry(target)?; id::validate_session_id(session)?;
    if source.id == target.id { return Err(invalid()); }
    let transaction = format!("{:x}{:x}", SystemTime::now().duration_since(UNIX_EPOCH).map_err(|_| invalid())?.as_nanos(), NEXT.fetch_add(1, Ordering::Relaxed));
    let mut j = Journal { version: 1, source: source.id.clone(), target: target.id.clone(), session: session.0.clone(), transaction, phase: Phase::Preparing };
    let (journal, stage, backup, src, dst) = names(&j, source, target);
    require_dir(&source.root.join("sessions"))?; require_dir(&target.root.join("sessions"))?;
    require_dir(&src)?; if real_dir(&dst)? || real_dir(&stage)? || real_dir(&backup)? { return Err(invalid()); }
    inspect_tree(&src)?; persist(&journal, &j, true)?;
    copy_tree(&src, &stage)?;
    if !same_tree(&src, &stage)? { return Err(invalid()); }
    sync_tree(&stage)?;
    j.phase = Phase::Verified;
    persist(&journal, &j, false)?;
    if real_dir(&dst)? { return Err(invalid()); }
    // Pre-publication destination chain sync: failure preserves source and returns an error.
    sync_dir(&target.root.join("sessions"))?;
    sync_dir(&target.root)?;
    sync_dir(target.root.parent().ok_or_else(invalid)?)?;
    // Handoff closes only at staged publication, never before copying.
    if close_handoff().is_err() {
        if cleanup_tree(&stage).is_ok() { sync_dir(&target.root)?; }
        let (path, _, _, _, _) = names(&j, source, target);
        fs::remove_file(&path)?;
        sync_dir(&target.root)?;
        return Ok(false);
    }
    #[cfg(test)] fault()?;
    fs::rename(&stage, &dst)?;
    // Publication is the logical commit: pre-retirement chain failure returns Err with source+journal kept.
    finish(&mut j, source, target)
}

pub(super) fn recover(entries: &[WorkspaceStorageEntry]) -> CoreResult<()> {
    let mut roots = HashMap::new();
    for entry in entries { validate_entry(entry)?; if roots.insert(entry.id.as_str(), entry).is_some() { return Err(invalid()); } }
    let mut pending = Vec::new();
    let mut artifacts = HashSet::new();
    let mut scratches: Vec<(PathBuf, &WorkspaceStorageEntry)> = Vec::new();
    for entry in entries {
        for item in fs::read_dir(&entry.root)? {
            let item = item?;
            let name = item.file_name();
            let Some(name) = name.to_str() else { continue };
            if !name.starts_with(PREFIX) { continue; }
            let ty = item.file_type()?;
            if ty.is_symlink() || !(ty.is_file() || ty.is_dir()) { return Err(invalid()); }
            if valid_scratch(name) {
                if !ty.is_file() { return Err(invalid()); }
                scratches.push((item.path(), entry));
                continue;
            }
            if name.ends_with(".json") {
                if !ty.is_file() { return Err(invalid()); }
                artifacts.insert((entry.id.clone(), name.to_owned()));
                let j: Journal = serde_json::from_reader(File::open(item.path())?).map_err(|_| invalid())?;
                if j.version != 1 || !uuid(&j.source) || !uuid(&j.target) || j.source == j.target || j.target != entry.id || j.transaction.is_empty() || !j.transaction.bytes().all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c)) || name != format!("{PREFIX}{}.json", j.transaction) { return Err(invalid()); }
                id::validate_session_id(&SessionId::new(&j.session))?;
                let source = *roots.get(j.source.as_str()).ok_or_else(invalid)?;
                if pending.iter().any(|(_, _, other): &(&WorkspaceStorageEntry, &WorkspaceStorageEntry, Journal)| other.session == j.session || other.transaction == j.transaction) { return Err(invalid()); }
                pending.push((source, entry, j));
            } else {
                // Stage and backup directories are claimed only by a validated committed journal below.
                artifacts.insert((entry.id.clone(), name.to_owned()));
            }
        }
    }
    // Every owned stage and backup artifact must belong to a validated committed journal and be a real directory.
    for (source, target, j) in &pending {
        let (journal, stage, backup, _, _) = names(j, source, target);
        for (entry, path) in [(*target, &journal), (*target, &stage), (*source, &backup)] {
            let name = path.file_name().and_then(|s| s.to_str()).ok_or_else(invalid)?;
            artifacts.remove(&(entry.id.clone(), name.to_owned()));
        }
        real_dir(&stage)?;
        real_dir(&backup)?;
    }
    if !artifacts.is_empty() { return Err(invalid()); }
    for (source, target, journal) in &pending { validate_recovery(journal, source, target)?; }
    // Unpublished scratch is never evidence, even when partial or empty.
    for (scratch, owner) in scratches {
        fs::remove_file(scratch)?;
        sync_dir(&owner.root)?;
    }
    for (source, target, mut journal) in pending {
        let (path, _, _, _, _) = names(&journal, source, target);
        File::open(&path)?.sync_all()?;
        sync_dir(&target.root)?;
        if matches!(journal.phase, Phase::Verified | Phase::Retired) && real_dir(&target.root.join("sessions").join(&journal.session))? {
            sync_chain(target, &target.root.join("sessions").join(&journal.session))?;
        }
        let _ = finish(&mut journal, source, target)?;
    }
    Ok(())
}

#[cfg(test)]
mod atomic_journal_tests {
    use super::*;

    fn setup() -> (tempfile::TempDir, WorkspaceStorageEntry, WorkspaceStorageEntry) {
        let temp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(temp.path()).unwrap();
        let make = |id: &str| {
            let path = root.join(id);
            fs::create_dir(&path).unwrap();
            fs::create_dir(path.join("sessions")).unwrap();
            WorkspaceStorageEntry { id: id.into(), directory: root.clone(), root: path }
        };
        let source = make("11111111-1111-4111-8111-111111111111");
        let target = make("22222222-2222-4222-8222-222222222222");
        let src = source.root.join("sessions/session");
        fs::create_dir(&src).unwrap();
        fs::create_dir(src.join("empty")).unwrap();
        fs::write(src.join("data"), b"durable session").unwrap();
        (temp, source, target)
    }

    #[test]
    fn ws02_partial_initial_and_new_scratch_are_cleaned_without_becoming_evidence() {
        let (_temp, source, target) = setup();
        let src = source.root.join("sessions/session");
        let initial = target.root.join(scratch_name("abc", false));
        let update = target.root.join(scratch_name("def", true));
        fs::write(&initial, b"{\"vers").unwrap();
        fs::write(&update, b"{\"version\":1,\"phas").unwrap();
        recover(&[source.clone(), target.clone()]).unwrap();
        assert!(!initial.exists() && !update.exists());
        assert!(src.join("data").exists());
        assert!(!target.root.join("sessions/session").exists());
    }

    #[test]
    fn ws02_malformed_committed_and_unsafe_scratch_preserve_evidence() {
        let (_temp, source, target) = setup();
        let committed = target.root.join(format!("{PREFIX}abc.json"));
        fs::write(&committed, b"{\"version\":").unwrap();
        assert!(recover(&[source.clone(), target.clone()]).is_err());
        assert_eq!(fs::read(&committed).unwrap(), b"{\"version\":");
        fs::remove_file(&committed).unwrap();
        let scratch = target.root.join(scratch_name("abc", true));
        fs::create_dir(&scratch).unwrap();
        assert!(recover(&[source, target]).is_err());
        assert!(scratch.exists());
    }

    #[test]
    fn ws02_unpublished_scratch_never_overwrites_committed_phase() {
        let (_temp, source, target) = setup();
        let src = source.root.join("sessions/session");
        let stage = target.root.join(format!("{PREFIX}abc.stage"));
        copy_tree(&src, &stage).unwrap();
        let mut j = Journal { version: 1, source: source.id.clone(), target: target.id.clone(), session: "session".into(), transaction: "abc".into(), phase: Phase::Preparing };
        persist(&target.root.join(format!("{PREFIX}abc.json")), &j, true).unwrap();
        j.phase = Phase::Verified;
        fs::write(target.root.join(scratch_name("abc", true)), serde_json::to_vec(&j).unwrap()).unwrap();
        recover(&[source.clone(), target.clone()]).unwrap();
        assert!(src.join("data").exists() && !target.root.join("sessions/session").exists());
    }

    #[test]
    fn ws02_transfer_honors_prepublication_cancellation_and_publishes_once() {
        let (_temp, source, target) = setup();
        let cancelled = transfer(&source, &target, &SessionId::new("session"), &mut || Err(invalid())).unwrap();
        assert!(!cancelled);
        recover(&[source.clone(), target.clone()]).unwrap();
        assert!(source.root.join("sessions/session/data").exists());
        assert!(!target.root.join("sessions/session").exists());
        let moved = transfer(&source, &target, &SessionId::new("session"), &mut || Ok(())).unwrap();
        assert!(!moved);
        assert!(!source.root.join("sessions/session").exists());
        assert_eq!(fs::read(target.root.join("sessions/session/data")).unwrap(), b"durable session");
    }

    #[test]
    fn ws02_owned_stage_and_backup_artifacts_resolve_across_workspaces() {
        let (_temp, source, target) = setup();
        let src = source.root.join("sessions/session");
        // Verified journal with fully staged copy (publication not yet done).
        let j1 = Journal { version: 1, source: source.id.clone(), target: target.id.clone(), session: "session".into(), transaction: "aa".into(), phase: Phase::Verified };
        let (path1, stage1, _, _, _) = names(&j1, &source, &target);
        persist(&path1, &j1, true).unwrap();
        copy_tree(&src, &stage1).unwrap();
        recover(&[source.clone(), target.clone()]).unwrap();
        assert!(!stage1.exists() && !path1.exists() && src.join("data").exists());

        // Verified journal published to target with source renamed to private backup.
        let dst = target.root.join("sessions/session");
        copy_tree(&src, &dst).unwrap();
        let (_, _, backup, _, _) = names(&j1, &source, &target);
        persist(&path1, &j1, true).unwrap();
        fs::rename(&src, &backup).unwrap();
        recover(&[source.clone(), target.clone()]).unwrap();
        assert!(!backup.exists() && !path1.exists() && dst.join("data").exists());
        assert!(target.root.join("sessions/session/empty").is_dir());
    }
}

#[cfg(test)]
mod phase_and_interruption_tests {
    use super::*;

    fn setup() -> (tempfile::TempDir, WorkspaceStorageEntry, WorkspaceStorageEntry, Journal) {
        let temp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(temp.path()).unwrap();
        let make = |id: &str| {
            let path = root.join(id);
            fs::create_dir(&path).unwrap();
            fs::create_dir(path.join("sessions")).unwrap();
            WorkspaceStorageEntry { id: id.into(), directory: root.clone(), root: path }
        };
        let source = make("11111111-1111-4111-8111-111111111111");
        let target = make("22222222-2222-4222-8222-222222222222");
        let j = Journal { version: 1, source: source.id.clone(), target: target.id.clone(), session: "session".into(), transaction: "123abc".into(), phase: Phase::Preparing };
        let (_, _, _, src, _) = names(&j, &source, &target);
        fs::create_dir(&src).unwrap();
        fs::create_dir(src.join("empty")).unwrap();
        fs::write(src.join("data"), b"contents").unwrap();
        (temp, source, target, j)
    }

    fn arm(index: usize) {
        FAULT_FIRED.with(|value| value.set(false));
        FAIL_AFTER.with(|value| value.set(Some(index)));
    }
    struct FaultGuard;
    impl Drop for FaultGuard {
        fn drop(&mut self) { FAIL_AFTER.with(|value| value.set(None)); }
    }
    fn arm_guard(index: usize) -> FaultGuard {
        arm(index);
        FaultGuard
    }

    #[test]
    fn ws02_transfer_preserves_exact_tree_and_recovery_is_empty() {
        let (_temp, source, target, _) = setup();
        assert!(!transfer(&source, &target, &SessionId::new("session"), &mut || Ok(())).unwrap());
        assert!(!source.root.join("sessions/session").exists());
        assert_eq!(fs::read(target.root.join("sessions/session/data")).unwrap(), b"contents");
        assert!(target.root.join("sessions/session/empty").is_dir());
        recover(&[source, target]).unwrap();
    }

    #[test]
    fn ws02_recovery_preserves_source_before_publication() {
        let (_temp, source, target, j) = setup();
        let (path, stage, _, _, _) = names(&j, &source, &target);
        persist(&path, &j, true).unwrap();
        copy_tree(&source.root.join("sessions/session"), &stage).unwrap();
        recover(&[source.clone(), target.clone()]).unwrap();
        assert!(source.root.join("sessions/session/data").exists());
        assert!(!stage.exists() && !path.exists() && !target.root.join("sessions/session").exists());
    }

    #[test]
    fn ws02_recovery_rejects_conflicting_published_copy() {
        let (_temp, source, target, mut j) = setup();
        j.phase = Phase::Verified;
        let (path, _, _, src, dst) = names(&j, &source, &target);
        fs::create_dir(&dst).unwrap();
        fs::write(dst.join("data"), b"other").unwrap();
        persist(&path, &j, true).unwrap();
        assert!(recover(&[source.clone(), target.clone()]).is_err());
        assert!(src.join("data").exists() && dst.join("data").exists() && path.exists());
        assert_eq!(fs::read(dst.join("data")).unwrap(), b"other");
    }

    #[test]
    fn ws02_recovery_each_durable_phase_and_cleanup_boundary() {
        for boundary in 0..8 {
            let (_temp, source, target, mut j) = setup();
            let (path, stage, backup, src, dst) = names(&j, &source, &target);
            if boundary >= 2 { j.phase = Phase::Verified; }
            if boundary >= 5 { j.phase = Phase::Retired; }
            persist(&path, &j, true).unwrap();
            if boundary == 1 {
                fs::create_dir(&stage).unwrap();
                fs::write(stage.join("partial"), b"partial").unwrap();
            }
            if boundary == 2 { copy_tree(&src, &stage).unwrap(); }
            if boundary >= 3 { copy_tree(&src, &dst).unwrap(); }
            if boundary >= 4 { fs::rename(&src, &backup).unwrap(); }
            if boundary == 6 { fs::remove_file(backup.join("data")).unwrap(); }
            if boundary == 7 { fs::remove_dir_all(&backup).unwrap(); }
            recover(&[source.clone(), target.clone()]).unwrap();
            assert!(!path.exists() && !stage.exists() && !backup.exists());
            if boundary < 3 {
                assert!(src.is_dir() && !dst.exists());
                assert_eq!(fs::read(src.join("data")).unwrap(), b"contents");
            } else {
                assert!(!src.exists() && dst.join("empty").is_dir());
                assert_eq!(fs::read(dst.join("data")).unwrap(), b"contents");
            }
        }
    }

    #[test]
    fn ws02_truncated_new_scratch_preserves_committed_phase_and_source() {
        for retired in [false, true] {
            let (_temp, source, target, mut j) = setup();
            let (path, stage, backup, src, dst) = names(&j, &source, &target);
            if retired {
                j.phase = Phase::Verified;
                copy_tree(&src, &dst).unwrap();
                fs::rename(&src, &backup).unwrap();
            } else {
                copy_tree(&src, &stage).unwrap();
            }
            persist(&path, &j, true).unwrap();
            j.phase = if retired { Phase::Retired } else { Phase::Verified };
            fs::write(path.parent().unwrap().join(scratch_name("123abc", true)), &serde_json::to_vec(&j).unwrap()[..12]).unwrap();
            recover(&[source.clone(), target.clone()]).unwrap();
            assert!(!path.parent().unwrap().join(scratch_name("123abc", true)).exists());
            if retired {
                assert!(!path.exists() && !backup.exists() && dst.join("data").exists());
            } else {
                // Committed phase remained Preparing: source preserved, unpublished stage cleaned.
                assert!(src.join("data").exists() && !stage.exists() && !path.exists() && !dst.exists());
            }
        }
    }

    #[test]
    fn ws02_recovery_rejects_orphan_artifacts_without_mutation() {
        let (_temp, source, target, j) = setup();
        let (path, _, _, src, _) = names(&j, &source, &target);
        persist(&path, &j, true).unwrap();
        let orphan = target.root.join(format!("{PREFIX}deadbeef.backup"));
        fs::create_dir(&orphan).unwrap();
        assert!(recover(&[source, target]).is_err());
        assert!(path.exists() && orphan.exists() && src.join("data").exists());
    }

    #[cfg(unix)]
    #[test]
    fn ws02_recovery_never_cleans_unsafe_backup() {
        use std::os::unix::fs::symlink;
        let (_temp, source, target, mut j) = setup();
        let (path, _, backup, src, dst) = names(&j, &source, &target);
        copy_tree(&src, &dst).unwrap();
        fs::rename(&src, &backup).unwrap();
        symlink(&dst, backup.join("unsafe")).unwrap();
        j.phase = Phase::Retired;
        persist(&path, &j, true).unwrap();
        assert!(recover(&[source, target]).is_err());
        assert!(path.exists() && backup.exists() && dst.join("data").exists());
    }

    #[test]
    fn ws02_duplicate_journals_preserve_all_evidence() {
        let (_temp, source, target, mut j) = setup();
        let (first, stage, _, _, _) = names(&j, &source, &target);
        persist(&first, &j, true).unwrap();
        fs::create_dir(&stage).unwrap();
        j.transaction = "2".into();
        let (second, _, _, _, _) = names(&j, &source, &target);
        persist(&second, &j, true).unwrap();
        assert!(recover(&[source, target]).is_err());
        assert!(first.exists() && second.exists() && stage.exists());
    }

    #[test]
    fn ws02_transfer_faults_at_each_transaction_boundary() {
        let mut failures = 0;
        let mut pre_publish_errs = 0;
        let mut post_publish_barrier_errs = 0;
        for index in 0..512 {
            let (_temp, source, target, _) = setup();
            let src = source.root.join("sessions/session");
            let dst = target.root.join("sessions/session");
            let guard = arm_guard(index);
            let result = transfer(&source, &target, &SessionId::new("session"), &mut || Ok(()));
            drop(guard);
            let fired = FAULT_FIRED.with(|value| value.get());
            FAIL_AFTER.with(|value| value.set(None));
            if !fired {
                assert!(matches!(result, Ok(false)), "expected unfaulted full success, got {result:?}");
                assert!(failures > 0 && pre_publish_errs > 0 && post_publish_barrier_errs > 0);
                return;
            }
            failures += 1;
            if result.is_err() {
                assert!(src.join("data").exists(), "source removed on error");
                if dst.exists() {
                    post_publish_barrier_errs += 1;
                    // Post-rename pre-retirement failure retains the committed recovery journal.
                    assert!(fs::read_dir(&target.root).unwrap().any(|e| {
                        let name = e.unwrap().file_name();
                        name.to_string_lossy().starts_with(PREFIX) && name.to_string_lossy().ends_with(".json")
                    }));
                } else { pre_publish_errs += 1; }
            } else {
                assert!(matches!(result, Ok(true)), "injected postcommit fault returned {result:?}");
                assert!(dst.join("data").exists());
            }
            // A single injected interruption must be recoverable once the fault clears.
            recover(&[source.clone(), target.clone()]).unwrap();
            assert_ne!(src.exists(), dst.exists());
            let surviving = if src.exists() { &src } else { &dst };
            assert_eq!(fs::read(surviving.join("data")).unwrap(), b"contents");
            assert!(surviving.join("empty").is_dir());
            assert!(recover(&[source, target]).is_ok());
        }
        panic!("fault loop did not reach a complete transfer");
    }

    #[test]
    fn ws02_recovery_faults_at_each_retirement_cleanup_boundary() {
        let mut failures = 0;
        for index in 0..256 {
            let (_temp, source, target, mut j) = setup();
            let (path, _, backup, src, dst) = names(&j, &source, &target);
            copy_tree(&src, &dst).unwrap();
            fs::rename(&src, &backup).unwrap();
            j.phase = Phase::Retired;
            persist(&path, &j, true).unwrap();
            let guard = arm_guard(index);
            let result = recover(&[source.clone(), target.clone()]);
            drop(guard);
            let fired = FAULT_FIRED.with(|value| value.get());
            FAIL_AFTER.with(|value| value.set(None));
            if !fired {
                assert!(result.is_ok());
                assert!(failures > 0);
                return;
            }
            failures += 1;
            // Pre-barrier sync faults return Err; post-barrier cleanup faults defer cleanup (Ok).
            // Neither outcome may lose destination bytes, and recovery converges once disarmed.
            assert!(dst.join("data").exists());
            assert_eq!(fs::read(dst.join("data")).unwrap(), b"contents");
            recover(&[source, target]).unwrap();
            assert!(!backup.exists() && !path.exists());
            assert_eq!(fs::read(dst.join("data")).unwrap(), b"contents");
            assert!(dst.join("empty").is_dir());
        }
        panic!("fault loop did not reach a complete recovery");
    }
}



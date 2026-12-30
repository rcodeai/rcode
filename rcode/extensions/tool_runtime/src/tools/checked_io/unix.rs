//! Unix checked disk primitives using handle-relative traversal (`rustix::fs`).
//!
//! Spec: TOOL-API-06, PROTO-API-04, PROTO-INV-05, PROTO-ACC-25, TOOL-ACC-17

use super::{
    conflict, error, io_failure, requested_roots, BoundedRead, CheckedRead, CheckedTarget,
    FileIdentity, PreimageExpectation,
};
use rcode_core::{CoreError, CoreResult};
use rustix::fd::OwnedFd;
use rustix::fs::{
    fstat, mkdirat, open, openat, renameat, statat, unlinkat, AtFlags, FileType, Mode, OFlags,
    Stat,
};
#[cfg(any(target_os = "linux", target_os = "macos"))]
use rustix::fs::{renameat_with, RenameFlags};
use rustix::io::dup;
use std::ffi::{OsStr, OsString};
use std::io::ErrorKind;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

#[derive(Debug)]
pub(super) struct Roots {
    paths: Vec<PathBuf>,
    handles: Vec<OwnedFd>,
}

struct ParentHandle {
    parent: OwnedFd,
}

fn stat_identity(stat: &Stat) -> FileIdentity {
    FileIdentity { device: stat.st_dev as u64, inode: stat.st_ino as u64 }
}

fn file_type(stat: &Stat) -> FileType {
    FileType::from_raw_mode(stat.st_mode)
}

trait CheckedExt<T> {
    fn checked(self, operation: &str) -> CoreResult<T>;
}

impl<T> CheckedExt<T> for Result<T, rustix::io::Errno> {
    fn checked(self, operation: &str) -> CoreResult<T> {
        self.map_err(|error| io_failure(operation, error.into()))
    }
}

impl<T> CheckedExt<T> for Result<T, std::io::Error> {
    fn checked(self, operation: &str) -> CoreResult<T> {
        self.map_err(|error| io_failure(operation, error))
    }
}

fn normalize_target(target: &Path) -> CoreResult<PathBuf> {
    if !target.is_absolute() {
        return Err(error("validate target", "target is not absolute"));
    }
    let mut normalized = PathBuf::new();
    let mut has_name = false;
    for component in target.components() {
        match component {
            Component::RootDir => normalized.push(Path::new("/")),
            Component::Normal(part) => {
                normalized.push(part);
                has_name = true;
            }
            Component::CurDir => {}
            Component::ParentDir => {
                return Err(error("validate target", "target contains parent traversal"));
            }
            Component::Prefix(_) => {
                return Err(error("validate target", "target has an unsupported prefix"));
            }
        }
    }
    if !has_name {
        return Err(error("validate target", "target has no file name"));
    }
    Ok(normalized)
}

fn relative_components(target: &Path, root: &Path) -> CoreResult<Vec<OsString>> {
    let relative = target.strip_prefix(root).map_err(|_| {
        error("validate containment", "target is outside a required containment root")
    })?;
    let mut parts = Vec::new();
    for component in relative.components() {
        match component {
            Component::Normal(part) => parts.push(part.to_os_string()),
            Component::CurDir => {}
            _ => {
                return Err(error("validate containment", "target has invalid path components"));
            }
        }
    }
    if parts.is_empty() {
        return Err(error("validate containment", "target has no file name"));
    }
    Ok(parts)
}

fn dir_flags() -> OFlags {
    OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC
}

fn open_dir_handle(root: &OwnedFd, parts: &[OsString]) -> Result<OwnedFd, std::io::Error> {
    let mut current: Option<OwnedFd> = None;
    for part in parts {
        let opened = match current.as_ref() {
            Some(dir) => openat(dir, part.as_os_str(), dir_flags(), Mode::empty()),
            None => openat(root, part.as_os_str(), dir_flags(), Mode::empty()),
        }
        .map_err(std::io::Error::from)?;
        current = Some(opened);
    }
    match current {
        Some(dir) => Ok(dir),
        None => dup(root).map_err(std::io::Error::from),
    }
}

fn open_dir_or_create(
    parent: &OwnedFd,
    name: &OsStr,
    create: bool,
) -> Result<OwnedFd, std::io::Error> {
    match openat(parent, name, dir_flags(), Mode::empty()) {
        Ok(fd) => Ok(fd),
        Err(error) => {
            let error = std::io::Error::from(error);
            if !create || error.kind() != ErrorKind::NotFound {
                return Err(error);
            }
            match mkdirat(parent, name, Mode::from_raw_mode(0o777)) {
                Ok(()) => {}
                Err(error) => {
                    let error = std::io::Error::from(error);
                    if error.kind() != ErrorKind::AlreadyExists {
                        return Err(error);
                    }
                }
            }
            openat(parent, name, dir_flags(), Mode::empty()).map_err(std::io::Error::from)
        }
    }
}

fn validate_existing_dir_prefix(
    root: &OwnedFd,
    parts: &[OsString],
) -> Result<(), std::io::Error> {
    let mut current = dup(root).map_err(std::io::Error::from)?;
    for part in parts {
        match openat(&current, part.as_os_str(), dir_flags(), Mode::empty()) {
            Ok(next) => current = next,
            Err(error) => {
                let error = std::io::Error::from(error);
                if error.kind() == ErrorKind::NotFound {
                    return Ok(());
                }
                return Err(error);
            }
        }
    }
    Ok(())
}

fn open_or_create_dir_handle(
    root: &OwnedFd,
    parts: &[OsString],
    create: bool,
) -> Result<OwnedFd, std::io::Error> {
    let mut current: Option<OwnedFd> = None;
    for part in parts {
        let opened = match current.as_ref() {
            Some(dir) => open_dir_or_create(dir, part.as_os_str(), create)?,
            None => open_dir_or_create(root, part.as_os_str(), create)?,
        };
        current = Some(opened);
    }
    match current {
        Some(dir) => Ok(dir),
        None => dup(root).map_err(std::io::Error::from),
    }
}

fn open_regular_from_root(
    root: &OwnedFd,
    parts: &[OsString],
) -> Result<OwnedFd, std::io::Error> {
    let (name, parent_parts) = parts
        .split_last()
        .ok_or_else(|| std::io::Error::new(ErrorKind::InvalidInput, "missing file name"))?;
    let parent = open_dir_handle(root, parent_parts)?;
    openat(
        &parent,
        name.as_os_str(),
        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK,
        Mode::empty(),
    )
    .map_err(std::io::Error::from)
}

fn read_up_to(fd: &OwnedFd, limit: usize) -> Result<Vec<u8>, std::io::Error> {
    let mut bytes = Vec::new();
    let mut buffer = [0_u8; 64 * 1024];
    while bytes.len() < limit {
        let want = (limit - bytes.len()).min(buffer.len());
        match rustix::io::read(fd, &mut buffer[..want]) {
            Ok(0) => break,
            Ok(read) => bytes.extend_from_slice(&buffer[..read]),
            Err(error) => {
                let error = std::io::Error::from(error);
                if error.kind() != ErrorKind::Interrupted {
                    return Err(error);
                }
            }
        }
    }
    Ok(bytes)
}

fn read_all(fd: &OwnedFd) -> Result<Vec<u8>, std::io::Error> {
    read_up_to(fd, usize::MAX)
}

fn read_up_to_cancellable(
    fd: &OwnedFd,
    limit: usize,
    cancelled: &dyn Fn() -> bool,
) -> CoreResult<Vec<u8>> {
    let mut bytes = Vec::new();
    let mut buffer = [0_u8; 64 * 1024];
    while bytes.len() < limit {
        if cancelled() {
            return Err(CoreError::Cancelled);
        }
        let want = (limit - bytes.len()).min(buffer.len());
        match rustix::io::read(fd, &mut buffer[..want]) {
            Ok(0) => break,
            Ok(read) => bytes.extend_from_slice(&buffer[..read]),
            Err(error) => {
                let error = std::io::Error::from(error);
                if error.kind() != ErrorKind::Interrupted {
                    return Err(io_failure("read file", error));
                }
            }
        }
    }
    Ok(bytes)
}

fn read_all_cancellable(
    fd: &OwnedFd,
    cancelled: &dyn Fn() -> bool,
) -> CoreResult<Vec<u8>> {
    read_up_to_cancellable(fd, usize::MAX, cancelled)
}

fn write_all(fd: &OwnedFd, mut contents: &[u8]) -> Result<(), std::io::Error> {
    while !contents.is_empty() {
        match rustix::io::write(fd, contents) {
            Ok(0) => {
                return Err(std::io::Error::new(
                    ErrorKind::WriteZero,
                    "write made no progress",
                ));
            }
            Ok(written) => contents = &contents[written..],
            Err(error) => {
                let error = std::io::Error::from(error);
                if error.kind() != ErrorKind::Interrupted {
                    return Err(error);
                }
            }
        }
    }
    Ok(())
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn rename_no_replace(
    old_dir: &OwnedFd,
    old_name: &OsStr,
    new_dir: &OwnedFd,
    new_name: &OsStr,
) -> Result<(), rustix::io::Errno> {
    renameat_with(old_dir, old_name, new_dir, new_name, RenameFlags::NOREPLACE)
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn rename_no_replace(
    old_dir: &OwnedFd,
    old_name: &OsStr,
    new_dir: &OwnedFd,
    new_name: &OsStr,
) -> Result<(), rustix::io::Errno> {
    renameat(old_dir, old_name, new_dir, new_name)
}

fn rename_entry(
    old_dir: &OwnedFd,
    old_name: &OsStr,
    new_dir: &OwnedFd,
    new_name: &OsStr,
    replace: bool,
) -> Result<(), std::io::Error> {
    let result = if replace {
        renameat(old_dir, old_name, new_dir, new_name)
    } else {
        rename_no_replace(old_dir, old_name, new_dir, new_name)
    };
    result.map_err(std::io::Error::from)
}

impl Roots {
    pub(super) fn new(
        within: Option<&[PathBuf]>,
        ceilings: &[PathBuf],
    ) -> CoreResult<Self> {
        let requested = requested_roots(within, ceilings)?;
        let mut paths: Vec<PathBuf> = Vec::new();
        let mut handles: Vec<OwnedFd> = Vec::new();
        for requested_root in requested {
            let canonical = std::fs::canonicalize(&requested_root)
                .checked("resolve containment root")?;
            if !canonical.is_absolute() {
                return Err(error("validate roots", "canonical containment root is not absolute"));
            }
            if paths.iter().any(|existing| existing == &canonical) {
                continue;
            }
            let handle = open(
                canonical.as_path(),
                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::empty(),
            )
            .checked("open containment root")?;
            let stat = fstat(&handle).checked("inspect containment root")?;
            if file_type(&stat) != FileType::Directory {
                return Err(error("validate roots", "containment root is not a directory"));
            }
            paths.push(canonical);
            handles.push(handle);
        }
        Ok(Self { paths, handles })
    }

    fn open_regular_verified(
        &self,
        normalized: &Path,
        expected: Option<&FileIdentity>,
    ) -> CoreResult<Option<(OwnedFd, FileIdentity)>> {
        let mut found: Option<(OwnedFd, FileIdentity)> = None;
        let mut missing = false;
        for (index, root) in self.paths.iter().enumerate() {
            let parts = relative_components(normalized, root)?;
            match open_regular_from_root(&self.handles[index], &parts) {
                Ok(handle) => {
                    let stat = fstat(&handle).checked("inspect regular file")?;
                    if file_type(&stat) != FileType::RegularFile {
                        return Err(error("read file", "target is not a regular file"));
                    }
                    if missing {
                        return Err(error(
                            "read file",
                            "target presence differs across containment roots",
                        ));
                    }
                    let current = stat_identity(&stat);
                    if let Some((_, existing)) = &found {
                        if existing != &current {
                            return Err(error(
                                "read file",
                                "target identity differs across containment roots",
                            ));
                        }
                    } else {
                        found = Some((handle, current));
                    }
                }
                Err(error) => {
                    let error = std::io::Error::from(error);
                    if error.kind() == ErrorKind::NotFound {
                        missing = true;
                    } else {
                        return Err(io_failure("open regular file", error));
                    }
                }
            }
        }
        if missing {
            if found.is_some() {
                return Err(error(
                    "read file",
                    "target presence differs across containment roots",
                ));
            }
            if expected.is_some() {
                return Err(conflict("read file", "target no longer exists"));
            }
            return Ok(None);
        }
        let Some((handle, identity)) = found else {
            return Err(error("read file", "no containment root is available"));
        };
        if let Some(expected) = expected {
            if &identity != expected {
                return Err(conflict(
                    "read file",
                    "target identity does not match authorized identity",
                ));
            }
        }
        Ok(Some((handle, identity)))
    }

    pub(super) fn identity(&self, target: &Path) -> CoreResult<Option<CheckedTarget>> {
        let normalized = normalize_target(target)?;
        let Some((handle, identity)) = self.open_regular_verified(&normalized, None)? else {
            return Ok(None);
        };
        drop(handle);
        Ok(Some(CheckedTarget { path: normalized, identity }))
    }

    pub(super) fn read_bounded_sync(
        &self,
        target: &Path,
        max_bytes: usize,
        expected: Option<&FileIdentity>,
        cancelled: &dyn Fn() -> bool,
    ) -> CoreResult<BoundedRead> {
        if cancelled() {
            return Err(CoreError::Cancelled);
        }
        let normalized = normalize_target(target)?;
        let Some((handle, identity)) = self.open_regular_verified(&normalized, expected)? else {
            return Err(io_failure(
                "open regular file",
                std::io::Error::new(ErrorKind::NotFound, "checked disk target was not found"),
            ));
        };
        if cancelled() {
            return Err(CoreError::Cancelled);
        }
        let limit = max_bytes.saturating_add(1);
        let mut bytes = read_up_to_cancellable(&handle, limit, cancelled)?;
        let exceeded = bytes.len() > max_bytes;
        if exceeded {
            bytes.truncate(max_bytes);
        }
        Ok(BoundedRead {
            target: CheckedTarget { path: normalized, identity },
            bytes,
            exceeded,
        })
    }

    pub(super) fn read_full_sync(
        &self,
        target: &Path,
        expected: Option<&FileIdentity>,
        cancelled: &dyn Fn() -> bool,
    ) -> CoreResult<CheckedRead> {
        if cancelled() {
            return Err(CoreError::Cancelled);
        }
        let normalized = normalize_target(target)?;
        let Some((handle, identity)) = self.open_regular_verified(&normalized, expected)? else {
            return Err(io_failure(
                "open regular file",
                std::io::Error::new(ErrorKind::NotFound, "checked disk target was not found"),
            ));
        };
        if cancelled() {
            return Err(CoreError::Cancelled);
        }
        let bytes = read_all_cancellable(&handle, cancelled)?;
        Ok(CheckedRead {
            target: CheckedTarget { path: normalized, identity },
            bytes,
        })
    }

    fn prepare_parents(
        &self,
        normalized: &Path,
        create_parents: bool,
    ) -> CoreResult<Vec<ParentHandle>> {
        let name = normalized
            .file_name()
            .ok_or_else(|| error("validate target", "target has no file name"))?;
        let mut root_parts: Vec<Vec<OsString>> = Vec::with_capacity(self.paths.len());
        for root in &self.paths {
            let parts = relative_components(normalized, root)?;
            let last = parts
                .last()
                .ok_or_else(|| error("validate target", "target has no file name"))?;
            if last.as_os_str() != name {
                return Err(error("validate target", "target file name is inconsistent"));
            }
            root_parts.push(parts);
        }
        // Every root and the target's lexical containment under all roots are validated before
        // any directory creation. Only the deepest pinned root creates missing components, then
        // every root's parent handle is opened and identity-bound before any entry mutation.
        let create_index = self
            .paths
            .iter()
            .enumerate()
            .max_by_key(|(_, root)| root.components().count())
            .map(|(index, _)| index)
            .unwrap_or(0);
        if create_parents {
            for (index, parts) in root_parts.iter().enumerate() {
                validate_existing_dir_prefix(
                    &self.handles[index],
                    &parts[..parts.len() - 1],
                )
                .checked("validate parent directory prefix")?;
            }
        }
        let mut created_parent: Option<OwnedFd> = if create_parents {
            let parts = &root_parts[create_index];
            Some(
                open_or_create_dir_handle(
                    &self.handles[create_index],
                    &parts[..parts.len() - 1],
                    true,
                )
                .checked("prepare parent directory")?,
            )
        } else {
            None
        };
        let mut parents: Vec<ParentHandle> = Vec::new();
        let mut expected_identity: Option<FileIdentity> = None;
        for index in 0..self.paths.len() {
            let parts = &root_parts[index];
            let parent = if create_parents && index == create_index {
                created_parent.take().ok_or_else(|| {
                    error("prepare parent directory", "created parent handle is unavailable")
                })?
            } else {
                open_dir_handle(&self.handles[index], &parts[..parts.len() - 1])
                    .checked("prepare parent directory")?
            };
            let stat = fstat(&parent).checked("inspect parent directory")?;
            if file_type(&stat) != FileType::Directory {
                return Err(error("prepare parent directory", "parent is not a directory"));
            }
            let current = stat_identity(&stat);
            if let Some(expected) = &expected_identity {
                if expected != &current {
                    return Err(error(
                        "prepare parent directory",
                        "parent identity differs across containment roots",
                    ));
                }
            } else {
                expected_identity = Some(current);
            }
            parents.push(ParentHandle { parent });
        }
        Ok(parents)
    }

    fn entry_name(normalized: &Path) -> CoreResult<OsString> {
        normalized
            .file_name()
            .map(OsStr::to_os_string)
            .ok_or_else(|| error("validate target", "target has no file name"))
    }

    fn verify_regular_under_parents(
        parents: &[ParentHandle],
        name: &OsStr,
    ) -> CoreResult<FileIdentity> {
        let mut identity: Option<FileIdentity> = None;
        for parent in parents {
            let handle = openat(
                &parent.parent,
                name,
                OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK,
                Mode::empty(),
            )
            .checked("open checked file")?;
            let stat = fstat(&handle).checked("inspect checked file")?;
            if file_type(&stat) != FileType::RegularFile {
                return Err(error("verify file", "target is not a regular file"));
            }
            let current = stat_identity(&stat);
            if let Some(expected) = &identity {
                if expected != &current {
                    return Err(error(
                        "verify file",
                        "target identity differs across containment roots",
                    ));
                }
            } else {
                identity = Some(current);
            }
        }
        identity.ok_or_else(|| error("verify file", "no containment root is available"))
    }

    fn verify_entry(
        parents: &[ParentHandle],
        name: &OsStr,
        expectation: &PreimageExpectation,
    ) -> CoreResult<Option<(OwnedFd, FileIdentity)>> {
        let mut found: Option<(OwnedFd, FileIdentity)> = None;
        let mut missing = false;
        for parent in parents {
            match openat(
                &parent.parent,
                name,
                OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK,
                Mode::empty(),
            ) {
                Ok(handle) => {
                    let stat = fstat(&handle).checked("inspect checked file")?;
                    if file_type(&stat) != FileType::RegularFile {
                        return Err(error("verify file", "target is not a regular file"));
                    }
                    if missing {
                        return Err(error(
                            "verify file",
                            "target presence differs across containment roots",
                        ));
                    }
                    let current = stat_identity(&stat);
                    if let Some((_, expected)) = &found {
                        if expected != &current {
                            return Err(error(
                                "verify file",
                                "target identity differs across containment roots",
                            ));
                        }
                    } else {
                        found = Some((handle, current));
                    }
                }
                Err(error) => {
                    let error = std::io::Error::from(error);
                    if error.kind() == ErrorKind::NotFound {
                        missing = true;
                    } else {
                        return Err(io_failure("open checked file", error));
                    }
                }
            }
        }
        if missing {
            if found.is_some() {
                return Err(error(
                    "verify file",
                    "target presence differs across containment roots",
                ));
            }
            return match expectation {
                PreimageExpectation::Any | PreimageExpectation::Missing => Ok(None),
                PreimageExpectation::Matches { .. } => {
                    Err(conflict("verify file", "target no longer exists"))
                }
            };
        }
        let Some((handle, identity)) = found else {
            return Err(error("verify file", "no containment root is available"));
        };
        match expectation {
            PreimageExpectation::Any => Ok(Some((handle, identity))),
            PreimageExpectation::Missing => {
                Err(conflict("verify file", "target appeared before commit"))
            }
            PreimageExpectation::Matches { identity: expected, bytes } => {
                if &identity != expected {
                    return Err(conflict("verify file", "target changed before commit"));
                }
                let current = read_all(&handle).checked("read preimage")?;
                if current.as_slice() != bytes.as_slice() {
                    return Err(conflict("verify file", "target content changed before commit"));
                }
                Ok(Some((handle, identity)))
            }
        }
    }

    fn recheck_entry(
        parent: &OwnedFd,
        name: &OsStr,
        expected: Option<&FileIdentity>,
    ) -> CoreResult<()> {
        match statat(parent, name, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(stat) => {
                if file_type(&stat) != FileType::RegularFile {
                    return Err(error("verify file", "target is not a regular file"));
                }
                match expected {
                    Some(identity) if &stat_identity(&stat) == identity => Ok(()),
                    Some(_) => Err(conflict("verify file", "target changed before commit")),
                    None => Err(conflict("verify file", "target appeared before commit")),
                }
            }
            Err(error) => {
                let error = std::io::Error::from(error);
                if error.kind() == ErrorKind::NotFound {
                    if expected.is_some() {
                        Err(conflict("verify file", "target no longer exists"))
                    } else {
                        Ok(())
                    }
                } else {
                    Err(io_failure("inspect checked target", error))
                }
            }
        }
    }

    fn create_temporary(parent: &OwnedFd) -> CoreResult<(OsString, OwnedFd, FileIdentity)> {
        for attempt in 0..32_u32 {
            let sequence = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
            let name = OsString::from(format!(
                ".rcode-checked-{}-{sequence}.tmp",
                std::process::id()
            ));
            match openat(
                parent,
                name.as_os_str(),
                OFlags::RDWR
                    | OFlags::CREATE
                    | OFlags::EXCL
                    | OFlags::NOFOLLOW
                    | OFlags::CLOEXEC,
                Mode::from_raw_mode(0o666),
            ) {
                Ok(handle) => {
                    let stat = match fstat(&handle) {
                        Ok(stat) => stat,
                        Err(error) => {
                            let _ = unlinkat(parent, name.as_os_str(), AtFlags::empty());
                            return Err(io_failure("inspect temporary file", error.into()));
                        }
                    };
                    if file_type(&stat) != FileType::RegularFile {
                        let _ = unlinkat(parent, name.as_os_str(), AtFlags::empty());
                        return Err(error("create temporary file", "temporary entry is not regular"));
                    }
                    return Ok((name, handle, stat_identity(&stat)));
                }
                Err(error) => {
                    let error = std::io::Error::from(error);
                    if error.kind() == ErrorKind::AlreadyExists && attempt < 31 {
                        continue;
                    }
                    return Err(io_failure("create temporary file", error));
                }
            }
        }
        Err(error("create temporary file", "temporary file attempts exhausted"))
    }

    pub(super) fn write(
        &self,
        target: &Path,
        contents: &[u8],
        create_parents: bool,
        expectation: PreimageExpectation,
    ) -> CoreResult<CheckedTarget> {
        let normalized = normalize_target(target)?;
        let parents = if create_parents && matches!(expectation, PreimageExpectation::Matches { .. })
        {
            match self.prepare_parents(&normalized, false) {
                Ok(parents) => parents,
                Err(error) if matches!(&error, rcode_core::CoreError::Io(io) if io.kind() == ErrorKind::NotFound) => {
                    return Err(conflict("write file", "target parent no longer exists"));
                }
                Err(error) => return Err(error),
            }
        } else {
            self.prepare_parents(&normalized, create_parents)?
        };
        let name = Self::entry_name(&normalized)?;
        let existing = Self::verify_entry(&parents, name.as_os_str(), &expectation)?;
        drop(existing);

        let parent = &parents[0].parent;
        let (temporary_name, temporary, temporary_identity) =
            Self::create_temporary(parent)?;
        if let Err(error) = write_all(&temporary, contents) {
            let _ = unlinkat(parent, temporary_name.as_os_str(), AtFlags::empty());
            return Err(io_failure("write temporary file", error));
        }
        let commit = Self::verify_entry(&parents, name.as_os_str(), &expectation);
        let commit_identity = match commit {
            Ok(existing) => {
                let identity = existing.as_ref().map(|(_, identity)| identity.clone());
                drop(existing);
                let recheck = Self::recheck_entry(
                    parent,
                    name.as_os_str(),
                    identity.as_ref(),
                );
                if let Err(error) = recheck {
                    let _ = unlinkat(parent, temporary_name.as_os_str(), AtFlags::empty());
                    return Err(error);
                }
                identity
            }
            Err(error) => {
                let _ = unlinkat(parent, temporary_name.as_os_str(), AtFlags::empty());
                return Err(error);
            }
        };
        let replace = commit_identity.is_some();
        if let Err(error) = rename_entry(
            parent,
            temporary_name.as_os_str(),
            parent,
            name.as_os_str(),
            replace,
        ) {
            let _ = unlinkat(parent, temporary_name.as_os_str(), AtFlags::empty());
            return Err(io_failure("replace target file", error));
        }
        let identity = Self::verify_regular_under_parents(&parents, name.as_os_str())?;
        if identity != temporary_identity {
            return Err(error(
                "write file",
                "written target identity changed during commit",
            ));
        }
        drop(temporary);
        Ok(CheckedTarget { path: normalized, identity })
    }

    pub(super) fn delete(
        &self,
        target: &Path,
        expectation: PreimageExpectation,
    ) -> CoreResult<()> {
        let normalized = normalize_target(target)?;
        let parents = self.prepare_parents(&normalized, false)?;
        let name = Self::entry_name(&normalized)?;
        if matches!(expectation, PreimageExpectation::Missing) {
            return Err(error("delete file", "delete requires an existing target"));
        }
        let Some((handle, identity)) =
            Self::verify_entry(&parents, name.as_os_str(), &expectation)?
        else {
            return Err(error("delete file", "target is missing"));
        };
        for parent in &parents {
            let stat = statat(
                &parent.parent,
                name.as_os_str(),
                AtFlags::SYMLINK_NOFOLLOW,
            )
            .checked("inspect delete target")?;
            if file_type(&stat) != FileType::RegularFile || stat_identity(&stat) != identity {
                return Err(error("delete file", "target changed before delete"));
            }
        }
        drop(handle);
        unlinkat(&parents[0].parent, name.as_os_str(), AtFlags::empty())
            .checked("delete file")?;
        Ok(())
    }
}

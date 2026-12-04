//! Doc-hidden synchronous filesystem seam with an injected Unix creation mode.
//!
//! Every call runs inside a tracked `spawn_blocking` transaction after lock acquisition
//! (`CSP-API-04`, `CSP-API-08`).

use std::fs::{self, File, OpenOptions};
use std::io;
use std::path::Path;

/// Kind of a filesystem entry as observed without following symlinks.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FsEntryKind {
    File,
    Directory,
    Symlink,
    Other,
}

/// Metadata returned by [`CheckpointFs::metadata`], always from a symlink-metadata query.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FsMetadata {
    pub kind: FsEntryKind,
    pub len: u64,
}

impl FsMetadata {
    pub fn is_file(&self) -> bool {
        self.kind == FsEntryKind::File
    }

    pub fn is_dir(&self) -> bool {
        self.kind == FsEntryKind::Directory
    }

    pub fn is_symlink(&self) -> bool {
        self.kind == FsEntryKind::Symlink
    }
}

/// One open file created with `create_new`; used for payloads and the manifest.
#[doc(hidden)]
pub trait CheckpointFile: Send {
    fn write_all(&mut self, bytes: &[u8]) -> io::Result<()>;
    fn sync_all(&mut self) -> io::Result<()>;
}

/// Doc-hidden test seam over the blocking filesystem operations used by the backend.
#[doc(hidden)]
pub trait CheckpointFs: Send + Sync {
    fn create_dir_all(&self, path: &Path, mode: u32) -> io::Result<()>;
    fn create_dir(&self, path: &Path, mode: u32) -> io::Result<()>;
    fn create_new(&self, path: &Path, mode: u32) -> io::Result<Box<dyn CheckpointFile>>;
    fn read(&self, path: &Path) -> io::Result<Vec<u8>>;
    fn metadata(&self, path: &Path) -> io::Result<FsMetadata>;
    fn read_dir(&self, path: &Path) -> io::Result<Vec<String>>;
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()>;
    fn sync_dir(&self, path: &Path) -> io::Result<()>;
    fn remove_dir_all(&self, path: &Path) -> io::Result<()>;
}

/// Production [`CheckpointFs`] backed by `std::fs` blocking calls.
#[doc(hidden)]
#[derive(Debug, Default, Clone, Copy)]
pub struct StdCheckpointFs;

struct StdFile {
    file: File,
}

impl CheckpointFile for StdFile {
    fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
        use std::io::Write;
        self.file.write_all(bytes)
    }

    fn sync_all(&mut self) -> io::Result<()> {
        self.file.sync_all()
    }
}

impl CheckpointFs for StdCheckpointFs {
    fn create_dir_all(&self, path: &Path, mode: u32) -> io::Result<()> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            fs::DirBuilder::new().recursive(true).mode(mode).create(path)
        }
        #[cfg(not(unix))]
        {
            let _ = mode;
            fs::create_dir_all(path)
        }
    }

    fn create_dir(&self, path: &Path, mode: u32) -> io::Result<()> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            fs::DirBuilder::new().recursive(false).mode(mode).create(path)
        }
        #[cfg(not(unix))]
        {
            let _ = mode;
            fs::create_dir(path)
        }
    }

    fn create_new(&self, path: &Path, mode: u32) -> io::Result<Box<dyn CheckpointFile>> {
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(mode);
        }
        #[cfg(not(unix))]
        {
            let _ = mode;
        }
        Ok(Box::new(StdFile { file: options.open(path)? }))
    }

    fn read(&self, path: &Path) -> io::Result<Vec<u8>> {
        fs::read(path)
    }

    fn metadata(&self, path: &Path) -> io::Result<FsMetadata> {
        let metadata = fs::symlink_metadata(path)?;
        let file_type = metadata.file_type();
        let kind = if file_type.is_symlink() {
            FsEntryKind::Symlink
        } else if file_type.is_dir() {
            FsEntryKind::Directory
        } else if file_type.is_file() {
            FsEntryKind::File
        } else {
            FsEntryKind::Other
        };
        Ok(FsMetadata { kind, len: metadata.len() })
    }

    fn read_dir(&self, path: &Path) -> io::Result<Vec<String>> {
        let mut names = Vec::new();
        for entry in fs::read_dir(path)? {
            let entry = entry?;
            let name = entry.file_name().into_string().map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "checkpoint directory entry is not valid UTF-8",
                )
            })?;
            names.push(name);
        }
        names.sort();
        Ok(names)
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        fs::rename(from, to)
    }

    fn sync_dir(&self, path: &Path) -> io::Result<()> {
        #[cfg(unix)]
        {
            File::open(path)?.sync_all()
        }
        #[cfg(not(unix))]
        {
            let _ = path;
            Ok(())
        }
    }

    fn remove_dir_all(&self, path: &Path) -> io::Result<()> {
        fs::remove_dir_all(path)
    }
}

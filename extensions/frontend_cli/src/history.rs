//! Bounded, file-backed interactive input history (`CLI-API-04`, `CLI-ACC-03`).

use std::ffi::OsString;
use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

/// Maximum number of remembered lines; older entries are dropped first.
const MAX_ENTRIES: usize = 2_000;

/// Process-local sequence making temporary save names unique even within one directory.
static TEMP_SEQUENCE: AtomicU64 = AtomicU64::new(1);

/// Input history persisted through the active configured history sink (`CLI-API-04`).
#[derive(Debug, Default)]
pub(crate) struct History {
    entries: Vec<String>,
}

impl History {
    /// Loads a history file; a missing file is empty, while any other I/O failure is reported
    /// to the caller so it can disable persistence without overwriting the destination.
    pub(crate) fn load(path: &Path) -> io::Result<Self> {
        let contents = match fs::read_to_string(path) {
            Ok(contents) => contents,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                return Ok(Self::default());
            }
            Err(error) => return Err(error),
        };
        let mut history = Self::default();
        for line in contents.lines() {
            history.push(line);
        }
        Ok(history)
    }

    /// Read-only view used by checkpoint capture without copying the entries (`CLI-API-05`).
    pub(crate) fn entries(&self) -> &[String] {
        &self.entries
    }

    /// Installs already-authenticated checkpoint entries verbatim (`CLI-API-05`).
    ///
    /// Entries were normalized when originally accepted, so restore must not trim, deduplicate,
    /// or otherwise rescan user text.
    pub(crate) fn from_entries(entries: Vec<String>) -> Self {
        Self { entries }
    }

    /// Records one trimmed, non-empty line, skipping consecutive duplicates.
    pub(crate) fn push(&mut self, line: &str) {
        let line = line.trim();
        if line.is_empty() || self.entries.last().is_some_and(|last| last == line) {
            return;
        }
        if self.entries.len() >= MAX_ENTRIES {
            self.entries.remove(0);
        }
        self.entries.push(line.to_string());
    }

    /// Atomically replaces `path` with the current history using a unique same-directory
    /// temporary file (`CLI-API-04`).
    ///
    /// An empty history writes nothing, so a frontend that never received input neither
    /// creates a stray file nor truncates an existing one. Any failure leaves the destination
    /// untouched and removes the temporary file before returning.
    pub(crate) fn save(&self, path: &Path) -> io::Result<()> {
        if self.entries.is_empty() {
            return Ok(());
        }
        let parent = match path.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => parent,
            _ => Path::new("."),
        };
        fs::create_dir_all(parent)?;
        let file_name = path.file_name().ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "history path has no file name")
        })?;

        let capacity = self.entries.iter().map(|entry| entry.len() + 1).sum();
        let mut contents = String::with_capacity(capacity);
        for entry in &self.entries {
            contents.push_str(entry);
            contents.push('\n');
        }

        let (temporary, mut file) = create_temporary(parent, file_name)?;
        // One write for the complete persisted form; checkpoint fingerprinting hashes this
        // same entry/newline encoding without building a second full-history buffer
        // (`CLI-API-05`).
        let written = file.write_all(contents.as_bytes());
        drop(file);
        if let Err(error) = written {
            let _ = fs::remove_file(&temporary);
            return Err(error);
        }
        if let Err(error) = fs::rename(&temporary, path) {
            let _ = fs::remove_file(&temporary);
            return Err(error);
        }
        Ok(())
    }
}

/// Creates a new uniquely named temporary file beside the destination (`CLI-API-04`).
fn create_temporary(
    parent: &Path,
    file_name: &std::ffi::OsStr,
) -> io::Result<(std::path::PathBuf, std::fs::File)> {
    for _ in 0..64 {
        let sequence = TEMP_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let mut name = OsString::from(".");
        name.push(file_name);
        name.push(format!(".tmp.{}.{}", std::process::id(), sequence));
        let candidate = parent.join(name);
        match OpenOptions::new().write(true).create_new(true).open(&candidate) {
            Ok(file) => return Ok((candidate, file)),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error),
        }
    }
    Err(io::Error::new(
        io::ErrorKind::AlreadyExists,
        "unable to create a unique history temporary file",
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    fn assert_no_temporary_files(directory: &Path) {
        let leftovers = std::fs::read_dir(directory)
            .expect("directory is readable")
            .map(|entry| {
                entry
                    .expect("directory entry")
                    .file_name()
                    .to_string_lossy()
                    .into_owned()
            })
            .filter(|name| name.contains(".tmp."))
            .collect::<Vec<_>>();
        assert!(
            leftovers.is_empty(),
            "temporary files remain: {leftovers:?}"
        );
    }

    #[test]
    fn history_skips_blank_lines_and_consecutive_duplicates() {
        let mut history = History::default();
        history.push("  first  ");
        history.push("first");
        history.push("");
        history.push("second");
        history.push("second");

        assert_eq!(
            history.entries,
            vec!["first".to_string(), "second".to_string()]
        );
    }

    #[test]
    fn history_round_trips_through_a_unique_temporary_directory() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let path = directory.path().join("nested").join("cli-history");
        let mut history = History::default();
        history.push("/help");
        history.push("hello world");
        history.save(&path).expect("history is writable");

        let contents = std::fs::read_to_string(&path).expect("history file exists");
        assert_eq!(contents, "/help\nhello world\n");

        let loaded = History::load(&path).expect("history loads");
        assert_eq!(
            loaded.entries,
            vec!["/help".to_string(), "hello world".to_string()]
        );
    }

    #[test]
    fn missing_history_is_empty_and_io_failures_are_reported() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let missing = directory.path().join("missing");
        assert!(
            History::load(&missing)
                .expect("a missing history file loads as empty")
                .entries
                .is_empty()
        );

        let unreadable = directory.path().join("history-directory");
        std::fs::create_dir(&unreadable).expect("temporary directory");
        assert!(History::load(&unreadable).is_err());
    }

    #[test]
    fn save_replaces_atomically_and_removes_temporary_files() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let path = directory.path().join("cli-history");
        std::fs::write(&path, "/old\n").expect("old history is writable");
        let mut history = History::default();
        history.push("/new");
        history.save(&path).expect("history is writable");

        assert_eq!(
            std::fs::read_to_string(&path).expect("history is readable"),
            "/new\n"
        );
        assert_no_temporary_files(directory.path());
    }

    #[test]
    fn failed_save_removes_temporary_file_and_leaves_destination_unchanged() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let destination = directory.path().join("history-directory");
        std::fs::create_dir(&destination).expect("temporary directory");
        let mut history = History::default();
        history.push("/new");
        assert!(history.save(&destination).is_err());
        assert!(destination.is_dir());
        assert_no_temporary_files(directory.path());
    }

    #[test]
    fn empty_history_neither_creates_nor_truncates_a_file() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let path = directory.path().join("cli-history");
        History::default().save(&path).expect("no-op save succeeds");
        assert!(!path.exists());

        std::fs::write(&path, "/old\n").expect("existing history is writable");
        History::default().save(&path).expect("empty save is a no-op");
        assert_eq!(
            std::fs::read_to_string(&path).expect("existing history remains readable"),
            "/old\n"
        );
    }
}

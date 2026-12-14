use std::error::Error;
use std::ffi::{OsStr, OsString};
use std::fmt;
use std::fs::{self, File};
#[cfg(windows)]
use std::fs::OpenOptions;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use toml_edit::{Decor, DocumentMut, InlineTable, Item, RawString, Table, Value};

static NEXT_TEMP_FILE_ID: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PersistenceError {
    InvalidToml,
    UnsupportedEdit,
    Unavailable,
    UnsafeTarget,
    Conflict,
    MetadataConflict,
    Io,
}

impl fmt::Display for PersistenceError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let message = match self {
            Self::InvalidToml => "The configuration document is invalid TOML.",
            Self::UnsupportedEdit => "The requested TOML edit is unsupported.",
            Self::Unavailable => "The active configuration file is unavailable.",
            Self::UnsafeTarget => "The active configuration file cannot be safely replaced.",
            Self::Conflict => "The active configuration file changed during save.",
            Self::MetadataConflict => {
                "The active configuration file metadata changed during save."
            }
            Self::Io => "The configuration file could not be saved.",
        };
        formatter.write_str(message)
    }
}

impl Error for PersistenceError {}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum PublishDocumentError<E> {
    Persistence(PersistenceError),
    Check(E),
}

impl<E> From<PersistenceError> for PublishDocumentError<E> {
    fn from(error: PersistenceError) -> Self {
        Self::Persistence(error)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct EditedDocument {
    pub(super) replacement: String,
    pub(super) formatting_loss: bool,
}

pub(super) fn edit_document<'a>(
    original: &str,
    edits: impl IntoIterator<Item = (&'a [String], &'a str)>,
) -> Result<EditedDocument, PersistenceError> {
    let mut edits = edits.into_iter();
    let Some(first_edit) = edits.next() else {
        return Ok(EditedDocument {
            replacement: original.to_owned(),
            formatting_loss: false,
        });
    };

    let mut document = original
        .parse::<DocumentMut>()
        .map_err(|_| PersistenceError::InvalidToml)?;
    let mut parsed_edits = Vec::new();

    for (path, raw_value) in std::iter::once(first_edit).chain(edits) {
        if path.is_empty()
            || (path.len() == 2 && path[0] == "config_loader" && path[1] == "path")
        {
            return Err(PersistenceError::UnsupportedEdit);
        }

        let replacement = raw_value
            .parse::<Value>()
            .map_err(|_| PersistenceError::InvalidToml)?;
        parsed_edits.push((path, replacement));
    }

    parsed_edits.sort_by(|(left, _), (right, _)| {
        left.len()
            .cmp(&right.len())
            .then_with(|| left.cmp(right))
    });
    if parsed_edits
        .windows(2)
        .any(|pair| pair[0].0 == pair[1].0)
    {
        return Err(PersistenceError::UnsupportedEdit);
    }

    let mut formatting_loss = false;
    for (path, replacement) in parsed_edits {
        formatting_loss |= apply_edit(&mut document, path, replacement)?;
    }

    let replacement = preserve_line_endings(original, document.to_string())?;
    replacement
        .parse::<DocumentMut>()
        .map_err(|_| PersistenceError::InvalidToml)?;
    Ok(EditedDocument {
        replacement,
        formatting_loss,
    })
}

fn apply_edit(
    document: &mut DocumentMut,
    path: &[String],
    mut replacement: Value,
) -> Result<bool, PersistenceError> {
    let Some((leaf, parent_path)) = path.split_last() else {
        return Err(PersistenceError::UnsupportedEdit);
    };
    let parent_item = table_at(document.as_item_mut(), parent_path)?;
    let materialize_parent = matches!(parent_item, Item::Table(table) if table.is_implicit());

    let formatting_loss = {
        let parent = parent_item
            .as_table_like_mut()
            .ok_or(PersistenceError::UnsupportedEdit)?;
        if let Some(existing) = parent.get_mut(leaf) {
            if existing.is_none() {
                *existing = Item::Value(replacement);
                false
            } else {
                let formatting_loss = match existing {
                    Item::Value(old_value) => {
                        let formatting_loss = value_has_inner_formatting_loss(old_value);
                        *replacement.decor_mut() = old_value.decor().clone();
                        formatting_loss
                    }
                    Item::Table(old_table) => table_has_inner_formatting_loss(old_table),
                    _ => return Err(PersistenceError::UnsupportedEdit),
                };
                *existing = Item::Value(replacement);
                formatting_loss
            }
        } else {
            parent.insert(leaf, Item::Value(replacement));
            false
        }
    };

    if materialize_parent {
        if let Item::Table(table) = parent_item {
            table.set_implicit(false);
        }
    }
    Ok(formatting_loss)
}

fn table_has_inner_formatting_loss(table: &Table) -> bool {
    decor_has_formatting_loss(table.decor())
        || table.iter().any(|(name, child)| {
            table
                .key(name)
                .is_some_and(|key| decor_has_formatting_loss(key.leaf_decor()))
                || item_has_inner_formatting_loss(child)
        })
}

fn item_has_inner_formatting_loss(item: &Item) -> bool {
    match item {
        Item::None => false,
        Item::Value(value) => {
            decor_has_formatting_loss(value.decor()) || value_has_inner_formatting_loss(value)
        }
        Item::Table(table) => table_has_inner_formatting_loss(table),
        Item::ArrayOfTables(tables) => tables.iter().any(table_has_inner_formatting_loss),
    }
}

fn table_at<'a>(
    item: &'a mut Item,
    path: &[String],
) -> Result<&'a mut Item, PersistenceError> {
    let Some((segment, rest)) = path.split_first() else {
        return if item.as_table_like().is_some() {
            Ok(item)
        } else {
            Err(PersistenceError::UnsupportedEdit)
        };
    };

    let inline_parent = matches!(item, Item::Value(Value::InlineTable(_)));
    let table = item
        .as_table_like_mut()
        .ok_or(PersistenceError::UnsupportedEdit)?;
    if table.get(segment).is_none() {
        let child = if inline_parent {
            Item::Value(Value::InlineTable(InlineTable::new()))
        } else {
            if table.is_dotted() {
                return Err(PersistenceError::UnsupportedEdit);
            }
            let mut child = Table::new();
            child.set_implicit(!rest.is_empty());
            Item::Table(child)
        };
        table.insert(segment, child);
    }

    let child = table
        .get_mut(segment)
        .ok_or(PersistenceError::UnsupportedEdit)?;
    table_at(child, rest)
}

fn value_has_inner_formatting_loss(value: &Value) -> bool {
    match value {
        Value::Array(array) => {
            array.trailing_comma()
                || raw_has_formatting_loss(array.trailing())
                || array.iter().any(|child| {
                    decor_has_formatting_loss(child.decor())
                        || value_has_inner_formatting_loss(child)
                })
        }
        Value::InlineTable(table) => {
            raw_has_nonempty_formatting(table.preamble())
                || table.iter().any(|(name, child)| {
                    table
                        .key(name)
                        .is_some_and(|key| decor_has_formatting_loss(key.leaf_decor()))
                        || decor_has_formatting_loss(child.decor())
                        || value_has_inner_formatting_loss(child)
                })
        }
        _ => false,
    }
}

fn decor_has_formatting_loss(decor: &Decor) -> bool {
    decor
        .prefix()
        .is_some_and(raw_has_formatting_loss)
        || decor
            .suffix()
            .is_some_and(raw_has_formatting_loss)
}

fn raw_has_formatting_loss(raw: &RawString) -> bool {
    raw.as_str().is_some_and(|text| {
        text.contains('#')
            || text.contains('\n')
            || text.contains('\r')
            || text.contains('\t')
            || text.contains("  ")
    })
}

fn raw_has_nonempty_formatting(raw: &RawString) -> bool {
    raw.as_str().is_some_and(|text| !text.is_empty())
}

fn preserve_line_endings(
    original: &str,
    rendered: String,
) -> Result<String, PersistenceError> {
    let bytes = original.as_bytes();
    let mut has_crlf = false;
    let mut has_lf = false;
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'\r' if bytes.get(index + 1) == Some(&b'\n') => {
                has_crlf = true;
                index += 2;
            }
            b'\r' => return Err(PersistenceError::UnsupportedEdit),
            b'\n' => {
                has_lf = true;
                index += 1;
            }
            _ => index += 1,
        }
    }
    if has_crlf && has_lf {
        return Err(PersistenceError::UnsupportedEdit);
    }

    let rendered =
        preserve_trailing_line_break_count(rendered, trailing_line_break_count(original));
    if !has_crlf {
        return Ok(rendered);
    }

    let mut replacement =
        String::with_capacity(rendered.len() + rendered.bytes().filter(|byte| *byte == b'\n').count());
    let mut characters = rendered.chars().peekable();
    while let Some(character) = characters.next() {
        match character {
            '\r' if characters.peek() == Some(&'\n') => {
                characters.next();
                replacement.push_str("\r\n");
            }
            '\n' => replacement.push_str("\r\n"),
            _ => replacement.push(character),
        }
    }
    Ok(replacement)
}

fn trailing_line_break_count(text: &str) -> usize {
    let bytes = text.as_bytes();
    let mut end = bytes.len();
    let mut count = 0;
    loop {
        if end >= 2 && &bytes[end - 2..end] == b"\r\n" {
            end -= 2;
            count += 1;
        } else if end > 0 && bytes[end - 1] == b'\n' {
            end -= 1;
            count += 1;
        } else {
            return count;
        }
    }
}

fn preserve_trailing_line_break_count(mut rendered: String, expected: usize) -> String {
    let mut actual = trailing_line_break_count(&rendered);
    while actual > expected {
        if rendered.ends_with("\r\n") {
            rendered.truncate(rendered.len() - 2);
        } else {
            rendered.pop();
        }
        actual -= 1;
    }
    while actual < expected {
        rendered.push('\n');
        actual += 1;
    }
    rendered
}
#[derive(Clone, PartialEq, Eq)]
enum EntryKind {
    Regular,
    Other(u32),
}

impl EntryKind {
    fn is_regular(&self) -> bool {
        matches!(self, Self::Regular)
    }
}

#[derive(Clone, PartialEq, Eq)]
struct FileMetadata {
    kind: EntryKind,
    #[cfg(unix)]
    device: u64,
    #[cfg(unix)]
    inode: u64,
    #[cfg(unix)]
    owner: u32,
    #[cfg(unix)]
    group: u32,
    #[cfg(unix)]
    mode: u32,
    #[cfg(windows)]
    volume_serial: u64,
    #[cfg(windows)]
    file_index: u64,
}

#[derive(Clone, PartialEq, Eq)]
struct DirectoryIdentity {
    #[cfg(unix)]
    device: u64,
    #[cfg(unix)]
    inode: u64,
    #[cfg(windows)]
    volume_serial: u64,
    #[cfg(windows)]
    file_index: u64,
}

#[derive(Clone, PartialEq, Eq)]
pub(super) struct FileObservation {
    metadata: FileMetadata,
    parent_identity: DirectoryIdentity,
    regular_bytes: Option<Vec<u8>>,
}
impl FileObservation {
    pub(super) fn regular_bytes(&self) -> Option<&[u8]> {
        self.regular_bytes.as_deref()
    }

    pub(super) fn contents(&self) -> Option<&str> {
        self.regular_bytes()
            .and_then(|bytes| std::str::from_utf8(bytes).ok())
    }

    pub(super) fn same_metadata(&self, other: &Self) -> bool {
        self.metadata == other.metadata && self.parent_identity == other.parent_identity
    }
}

pub(super) fn observe_document(path: &Path) -> Result<FileObservation, PersistenceError> {
    let (target, parent) = canonical_target(path)?;

    #[cfg(unix)]
    {
        let leaf = target.file_name().ok_or(PersistenceError::UnsafeTarget)?;
        let parent = open_unix_directory(&parent)?;
        let (observation, _) = inspect_unix_entry(&parent, leaf)?;
        verify_unix_parent_path(
            requested_parent(path),
            &parent,
            &observation.parent_identity,
        )?;
        Ok(observation)
    }
    #[cfg(windows)]
    {
        let (parent_handle, _) = open_windows_selected_directory(&parent)?;
        let parent_identity = windows_directory_identity(&parent_handle)?;
        let (observation, _) = inspect_windows_entry(&target, &parent_identity)?;
        verify_windows_parent_path(
            requested_parent(path),
            &parent_handle,
            &parent_identity,
        )?;
        Ok(observation)
    }
}

pub(super) fn publish_document_checked<E>(
    path: &Path,
    accepted_regular: &FileObservation,
    expected: &FileObservation,
    replacement: String,
    before_replace: impl FnOnce() -> Result<(), E>,
) -> Result<FileObservation, PublishDocumentError<E>> {
    validate_publish_plan(accepted_regular, expected)?;

    #[cfg(unix)]
    {
        publish_unix(
            path,
            accepted_regular,
            expected,
            replacement,
            before_replace,
        )
    }
    #[cfg(windows)]
    {
        publish_windows(
            path,
            accepted_regular,
            expected,
            replacement,
            before_replace,
        )
    }
}

fn validate_publish_plan(
    accepted_regular: &FileObservation,
    expected: &FileObservation,
) -> Result<(), PersistenceError> {
    let accepted_bytes = accepted_regular
        .regular_bytes
        .as_deref()
        .filter(|_| accepted_regular.metadata.kind.is_regular())
        .ok_or(PersistenceError::UnsafeTarget)?;

    if expected.metadata.kind.is_regular() {
        if expected.regular_bytes.as_deref() != Some(accepted_bytes) {
            return Err(PersistenceError::Conflict);
        }
    } else if expected.regular_bytes.is_some() {
        return Err(PersistenceError::UnsafeTarget);
    }
    Ok(())
}

fn ensure_same_observation(
    actual: &FileObservation,
    expected: &FileObservation,
) -> Result<(), PersistenceError> {
    if actual.metadata.kind.is_regular()
        && expected.metadata.kind.is_regular()
        && actual.regular_bytes != expected.regular_bytes
    {
        return Err(PersistenceError::Conflict);
    }
    if actual.metadata != expected.metadata || actual.parent_identity != expected.parent_identity
    {
        return Err(PersistenceError::MetadataConflict);
    }
    if actual.regular_bytes != expected.regular_bytes {
        return Err(PersistenceError::Conflict);
    }
    Ok(())
}

fn requested_parent(path: &Path) -> &Path {
    path.parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
}

fn canonical_target(path: &Path) -> Result<(PathBuf, PathBuf), PersistenceError> {
    let file_name = path.file_name().ok_or(PersistenceError::UnsafeTarget)?;
    let parent = fs::canonicalize(requested_parent(path)).map_err(map_io_error)?;
    if !fs::metadata(&parent).map_err(map_io_error)?.is_dir() {
        return Err(PersistenceError::UnsafeTarget);
    }
    Ok((parent.join(file_name), parent))
}

fn map_io_error(error: std::io::Error) -> PersistenceError {
    if error.kind() == std::io::ErrorKind::NotFound {
        PersistenceError::Unavailable
    } else {
        PersistenceError::Io
    }
}
fn map_stale_target_error(error: PersistenceError) -> PersistenceError {
    match error {
        PersistenceError::Unavailable | PersistenceError::UnsafeTarget => {
            PersistenceError::MetadataConflict
        }
        _ => error,
    }
}

#[cfg(unix)]
fn map_rustix_error(error: rustix::io::Errno) -> PersistenceError {
    map_io_error(std::io::Error::from(error))
}

#[cfg(unix)]
fn open_unix_directory(path: &Path) -> Result<File, PersistenceError> {
    use rustix::fs::{open, Mode, OFlags};

    let fd = open(
        path,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map_err(map_rustix_error)?;
    Ok(File::from(fd))
}

#[cfg(unix)]
fn unix_metadata(stat: &rustix::fs::Stat) -> FileMetadata {
    use rustix::fs::FileType;

    let file_type = FileType::from_raw_mode(stat.st_mode);
    FileMetadata {
        kind: if file_type.is_file() {
            EntryKind::Regular
        } else {
            EntryKind::Other(file_type.as_raw_mode() as u32)
        },
        device: stat.st_dev as u64,
        inode: stat.st_ino as u64,
        owner: stat.st_uid as u32,
        group: stat.st_gid as u32,
        mode: (stat.st_mode & 0o7777) as u32,
    }
}
#[cfg(unix)]
fn unix_directory_identity(parent: &File) -> Result<DirectoryIdentity, PersistenceError> {
    use rustix::fs::{fstat, FileType};

    let stat = fstat(parent).map_err(map_rustix_error)?;
    if !FileType::from_raw_mode(stat.st_mode).is_dir() {
        return Err(PersistenceError::UnsafeTarget);
    }
    Ok(DirectoryIdentity {
        device: stat.st_dev as u64,
        inode: stat.st_ino as u64,
    })
}

#[cfg(unix)]
type UnixWriteStamp = (i128, i128, i128, i128, i128);

#[cfg(unix)]
fn unix_write_stamp(stat: &rustix::fs::Stat) -> UnixWriteStamp {
    (
        stat.st_size as i128,
        stat.st_mtime as i128,
        stat.st_mtime_nsec as i128,
        stat.st_ctime as i128,
        stat.st_ctime_nsec as i128,
    )
}

#[cfg(unix)]
fn same_unix_identity(left: &FileMetadata, right: &FileMetadata) -> bool {
    left.kind == right.kind && left.device == right.device && left.inode == right.inode
}

#[cfg(unix)]
fn verify_unix_parent_path(
    path: &Path,
    pinned_parent: &File,
    expected_identity: &DirectoryIdentity,
) -> Result<(), PersistenceError> {
    let pinned_identity = unix_directory_identity(pinned_parent)?;
    let selected_parent =
        open_unix_directory(path).map_err(map_stale_target_error)?;
    let selected_identity = unix_directory_identity(&selected_parent)?;
    if pinned_identity != *expected_identity || selected_identity != *expected_identity {
        return Err(PersistenceError::MetadataConflict);
    }
    Ok(())
}

#[cfg(unix)]
fn read_unix_regular_file(
    parent: &File,
    leaf: &OsStr,
    file: &mut File,
    expected_metadata: &FileMetadata,
) -> Result<Vec<u8>, PersistenceError> {
    use rustix::fs::{fstat, statat, AtFlags};

    let before = fstat(&*file).map_err(map_rustix_error)?;
    let before_metadata = unix_metadata(&before);
    if before_metadata != *expected_metadata || !before_metadata.kind.is_regular() {
        return Err(PersistenceError::MetadataConflict);
    }
    let entry_before = unix_metadata(
        &statat(parent, leaf, AtFlags::SYMLINK_NOFOLLOW).map_err(map_rustix_error)?,
    );
    if entry_before != before_metadata {
        return Err(PersistenceError::MetadataConflict);
    }
    let stamp_before = unix_write_stamp(&before);

    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes).map_err(map_io_error)?;

    let after = fstat(&*file).map_err(map_rustix_error)?;
    let after_metadata = unix_metadata(&after);
    let entry_after = unix_metadata(
        &statat(parent, leaf, AtFlags::SYMLINK_NOFOLLOW).map_err(map_rustix_error)?,
    );
    if unix_write_stamp(&after) != stamp_before {
        return Err(PersistenceError::Conflict);
    }
    if after_metadata != before_metadata || entry_after != before_metadata {
        return Err(PersistenceError::MetadataConflict);
    }
    Ok(bytes)
}

#[cfg(unix)]
fn inspect_unix_entry(
    parent: &File,
    leaf: &OsStr,
) -> Result<(FileObservation, Option<File>), PersistenceError> {
    use rustix::fs::{fstat, openat, statat, AtFlags, Mode, OFlags};

    let parent_identity = unix_directory_identity(parent)?;
    let entry_before = statat(parent, leaf, AtFlags::SYMLINK_NOFOLLOW).map_err(map_rustix_error)?;
    let entry_metadata = unix_metadata(&entry_before);
    if !entry_metadata.kind.is_regular() {
        return Ok((
            FileObservation {
                metadata: entry_metadata,
                parent_identity,
                regular_bytes: None,
            },
            None,
        ));
    }

    let fd = openat(
        parent,
        leaf,
        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map_err(map_rustix_error)?;
    let mut file = File::from(fd);
    let opened_metadata = unix_metadata(&fstat(&file).map_err(map_rustix_error)?);
    if !opened_metadata.kind.is_regular() || opened_metadata != entry_metadata {
        return Err(PersistenceError::MetadataConflict);
    }

    let bytes = read_unix_regular_file(parent, leaf, &mut file, &opened_metadata)?;
    Ok((
        FileObservation {
            metadata: opened_metadata,
            parent_identity,
            regular_bytes: Some(bytes),
        },
        Some(file),
    ))
}

#[cfg(unix)]
fn set_unix_attributes(
    file: &File,
    expected: &FileMetadata,
) -> Result<FileMetadata, PersistenceError> {
    use rustix::fs::{fchmod, fchown, fstat, Gid, Mode, Uid};

    let current = unix_metadata(&fstat(file).map_err(map_rustix_error)?);
    if current.owner != expected.owner || current.group != expected.group {
        fchown(
            file,
            Some(Uid::from_raw(expected.owner as _)),
            Some(Gid::from_raw(expected.group as _)),
        )
        .map_err(map_rustix_error)?;
    }
    fchmod(file, Mode::from_bits_retain(expected.mode as _)).map_err(map_rustix_error)?;

    let updated = unix_metadata(&fstat(file).map_err(map_rustix_error)?);
    if updated.owner != expected.owner
        || updated.group != expected.group
        || updated.mode != expected.mode
        || !updated.kind.is_regular()
    {
        return Err(PersistenceError::Io);
    }
    Ok(updated)
}

#[cfg(unix)]
fn verify_unix_regular_target(
    parent: &File,
    leaf: &OsStr,
    file: &mut File,
    expected_metadata: &FileMetadata,
    expected_bytes: &[u8],
) -> Result<(), PersistenceError> {
    use rustix::fs::{fstat, statat, AtFlags};

    let before = fstat(&*file).map_err(map_rustix_error)?;
    let before_metadata = unix_metadata(&before);
    if !before_metadata.kind.is_regular() {
        return Err(PersistenceError::MetadataConflict);
    }
    let stamp_before = unix_write_stamp(&before);
    if !matches_file_bytes(&mut *file, expected_bytes)? {
        return Err(PersistenceError::Conflict);
    }
    if before_metadata != *expected_metadata {
        return Err(PersistenceError::MetadataConflict);
    }

    let entry_before = unix_metadata(
        &statat(parent, leaf, AtFlags::SYMLINK_NOFOLLOW).map_err(map_rustix_error)?,
    );
    if entry_before != before_metadata {
        return Err(PersistenceError::MetadataConflict);
    }

    let after = fstat(&*file).map_err(map_rustix_error)?;
    let after_metadata = unix_metadata(&after);
    let entry_after = unix_metadata(
        &statat(parent, leaf, AtFlags::SYMLINK_NOFOLLOW).map_err(map_rustix_error)?,
    );
    if unix_write_stamp(&after) != stamp_before {
        return Err(PersistenceError::Conflict);
    }
    if after_metadata != *expected_metadata || entry_after != *expected_metadata {
        return Err(PersistenceError::MetadataConflict);
    }
    Ok(())
}

#[cfg(unix)]
fn verify_unix_special_target(
    parent: &File,
    leaf: &OsStr,
    expected_metadata: &FileMetadata,
) -> Result<(), PersistenceError> {
    use rustix::fs::{statat, AtFlags};

    let current =
        unix_metadata(&statat(parent, leaf, AtFlags::SYMLINK_NOFOLLOW).map_err(map_rustix_error)?);
    if current != *expected_metadata || current.kind.is_regular() {
        return Err(PersistenceError::MetadataConflict);
    }
    Ok(())
}

#[cfg(unix)]
fn verify_unix_staged_entry(
    parent: &File,
    leaf: &OsStr,
    file: &mut File,
    expected_bytes: &[u8],
    expected_attributes: &FileMetadata,
) -> Result<(FileMetadata, UnixWriteStamp), PersistenceError> {
    use rustix::fs::{fstat, statat, AtFlags};

    let before = fstat(&*file).map_err(map_rustix_error)?;
    let before_metadata = unix_metadata(&before);
    if !before_metadata.kind.is_regular()
        || before_metadata.owner != expected_attributes.owner
        || before_metadata.group != expected_attributes.group
        || before_metadata.mode != expected_attributes.mode
    {
        return Err(PersistenceError::Conflict);
    }
    let entry_before = statat(parent, leaf, AtFlags::SYMLINK_NOFOLLOW).map_err(map_rustix_error)?;
    if unix_metadata(&entry_before) != before_metadata {
        return Err(PersistenceError::Conflict);
    }
    let stamp_before = unix_write_stamp(&before);
    if !matches_file_bytes(&mut *file, expected_bytes)? {
        return Err(PersistenceError::Conflict);
    }

    let after = fstat(&*file).map_err(map_rustix_error)?;
    let after_metadata = unix_metadata(&after);
    let entry_after = statat(parent, leaf, AtFlags::SYMLINK_NOFOLLOW).map_err(map_rustix_error)?;
    if after_metadata != before_metadata
        || unix_metadata(&entry_after) != before_metadata
        || unix_write_stamp(&after) != stamp_before
        || unix_write_stamp(&entry_after) != stamp_before
    {
        return Err(PersistenceError::Conflict);
    }
    Ok((before_metadata, stamp_before))
}

#[cfg(unix)]
fn verify_unix_staged_name(
    parent: &File,
    leaf: &OsStr,
    file: &File,
    expected_metadata: &FileMetadata,
    expected_stamp: &UnixWriteStamp,
    expected_attributes: &FileMetadata,
) -> Result<(), PersistenceError> {
    use rustix::fs::{fstat, statat, AtFlags};

    let handle_stat = fstat(file).map_err(map_rustix_error)?;
    let handle_metadata = unix_metadata(&handle_stat);
    let entry_stat = statat(parent, leaf, AtFlags::SYMLINK_NOFOLLOW).map_err(map_rustix_error)?;
    let entry_metadata = unix_metadata(&entry_stat);
    if handle_metadata != *expected_metadata
        || entry_metadata != *expected_metadata
        || handle_metadata.owner != expected_attributes.owner
        || handle_metadata.group != expected_attributes.group
        || handle_metadata.mode != expected_attributes.mode
        || unix_write_stamp(&handle_stat) != *expected_stamp
        || unix_write_stamp(&entry_stat) != *expected_stamp
    {
        return Err(PersistenceError::Conflict);
    }
    Ok(())
}

#[cfg(unix)]
fn publish_unix<E>(
    path: &Path,
    accepted_regular: &FileObservation,
    expected: &FileObservation,
    replacement: String,
    before_replace: impl FnOnce() -> Result<(), E>,
) -> Result<FileObservation, PublishDocumentError<E>> {
    use rustix::fs::renameat;

    let selected_parent_path = requested_parent(path);
    let (target, parent_path) = canonical_target(path).map_err(map_stale_target_error)?;
    let leaf = target.file_name().ok_or(PersistenceError::UnsafeTarget)?;
    let parent = open_unix_directory(&parent_path).map_err(map_stale_target_error)?;
    let parent_identity = unix_directory_identity(&parent)?;
    if parent_identity != expected.parent_identity {
        return Err(PersistenceError::MetadataConflict.into());
    }
    let (current, mut target_file) = inspect_unix_entry(&parent, leaf)?;
    ensure_same_observation(&current, expected)?;

    let attributes = if current.metadata.kind.is_regular() {
        &current.metadata
    } else {
        &accepted_regular.metadata
    };
    let mut temporary = TemporaryFile::create_unix(&parent)?;
    let replacement_bytes = replacement.into_bytes();
    {
        let file = temporary.file.as_mut().ok_or(PersistenceError::Io)?;
        file.write_all(&replacement_bytes)
            .map_err(|_| PersistenceError::Io)?;
        file.flush().map_err(|_| PersistenceError::Io)?;
        file.sync_all().map_err(|_| PersistenceError::Io)?;
        set_unix_attributes(file, attributes)?;
        file.sync_all().map_err(|_| PersistenceError::Io)?;
    }

    let stage_name = temporary.name.clone();
    let (staged_metadata, staged_stamp) = verify_unix_staged_entry(
        &parent,
        stage_name.as_os_str(),
        temporary.file.as_mut().ok_or(PersistenceError::Io)?,
        &replacement_bytes,
        attributes,
    )?;
    let accepted_bytes = accepted_regular
        .regular_bytes
        .as_deref()
        .ok_or(PersistenceError::UnsafeTarget)?;
    if expected.metadata.kind.is_regular() {
        verify_unix_regular_target(
            &parent,
            leaf,
            target_file.as_mut().ok_or(PersistenceError::Conflict)?,
            &expected.metadata,
            accepted_bytes,
        )
        .map_err(map_stale_target_error)?;
    } else {
        verify_unix_special_target(&parent, leaf, &expected.metadata)
            .map_err(map_stale_target_error)?;
    }
    verify_unix_parent_path(
        selected_parent_path,
        &parent,
        &expected.parent_identity,
    )?;
    verify_unix_staged_name(
        &parent,
        stage_name.as_os_str(),
        temporary.file.as_ref().ok_or(PersistenceError::Io)?,
        &staged_metadata,
        &staged_stamp,
        attributes,
    )?;

    before_replace().map_err(PublishDocumentError::Check)?;
    renameat(&parent, &temporary.name, &parent, leaf).map_err(map_rustix_error)?;
    temporary.published = true;

    Ok(FileObservation {
        metadata: staged_metadata,
        parent_identity,
        regular_bytes: Some(replacement_bytes),
    })
}

#[cfg(windows)]
const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
#[cfg(windows)]
const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
#[cfg(windows)]
const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;
#[cfg(windows)]
const FILE_SHARE_READ: u32 = 0x0000_0001;
#[cfg(windows)]
const FILE_SHARE_DELETE: u32 = 0x0000_0004;

#[cfg(windows)]
fn windows_kind(metadata: &fs::Metadata) -> EntryKind {
    use std::os::windows::fs::MetadataExt;

    let file_type = metadata.file_type();
    if metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 || file_type.is_symlink() {
        EntryKind::Other(2)
    } else if file_type.is_dir() {
        EntryKind::Other(1)
    } else if file_type.is_file() {
        EntryKind::Regular
    } else {
        EntryKind::Other(0)
    }
}

#[cfg(windows)]
fn windows_handle_metadata(file: &File) -> Result<FileMetadata, PersistenceError> {
    let file_type = winapi_util::file::typ(file).map_err(map_io_error)?;
    if !file_type.is_disk() {
        return Err(PersistenceError::UnsafeTarget);
    }
    let metadata = file.metadata().map_err(map_io_error)?;
    let information = winapi_util::file::information(file).map_err(map_io_error)?;
    Ok(FileMetadata {
        kind: windows_kind(&metadata),
        volume_serial: information.volume_serial_number(),
        file_index: information.file_index(),
    })
}
#[cfg(windows)]
fn windows_directory_identity(parent: &File) -> Result<DirectoryIdentity, PersistenceError> {
    let metadata = windows_handle_metadata(parent)?;
    if metadata.kind != EntryKind::Other(1) {
        return Err(PersistenceError::UnsafeTarget);
    }
    Ok(DirectoryIdentity {
        volume_serial: metadata.volume_serial,
        file_index: metadata.file_index,
    })
}

#[cfg(windows)]
fn windows_file_attributes(file: &File) -> Result<u32, PersistenceError> {
    use std::os::windows::fs::MetadataExt;

    Ok(file.metadata().map_err(map_io_error)?.file_attributes())
}

#[cfg(windows)]
fn windows_write_stamp(file: &File) -> Result<(u64, u64), PersistenceError> {
    let information = winapi_util::file::information(file).map_err(map_io_error)?;
    let last_write_time = information.last_write_time().ok_or(PersistenceError::Io)?;
    Ok((last_write_time, information.file_size()))
}

#[cfg(windows)]
fn open_windows_entry(path: &Path) -> Result<(File, FileMetadata), PersistenceError> {
    use std::os::windows::fs::OpenOptionsExt;

    let entry_metadata = fs::symlink_metadata(path).map_err(map_io_error)?;
    let entry_kind = windows_kind(&entry_metadata);
    let mut options = OpenOptions::new();
    options
        .read(true)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT | FILE_FLAG_BACKUP_SEMANTICS);
    if entry_kind.is_regular() {
        options.share_mode(FILE_SHARE_READ | FILE_SHARE_DELETE);
    }
    let file = options.open(path).map_err(map_io_error)?;
    let handle_metadata = windows_handle_metadata(&file)?;
    if handle_metadata.kind != entry_kind {
        return Err(PersistenceError::MetadataConflict);
    }
    Ok((file, handle_metadata))
}

#[cfg(windows)]
fn open_windows_selected_directory(
    path: &Path,
) -> Result<(File, FileMetadata), PersistenceError> {
    use std::os::windows::fs::OpenOptionsExt;

    let mut options = OpenOptions::new();
    options.read(true).custom_flags(FILE_FLAG_BACKUP_SEMANTICS);
    let file = options.open(path).map_err(map_io_error)?;
    let metadata = windows_handle_metadata(&file)?;
    if metadata.kind != EntryKind::Other(1) {
        return Err(PersistenceError::UnsafeTarget);
    }
    Ok((file, metadata))
}

#[cfg(windows)]
fn verify_windows_parent_path(
    path: &Path,
    pinned_parent: &File,
    expected_identity: &DirectoryIdentity,
) -> Result<(), PersistenceError> {
    let pinned_identity = windows_directory_identity(pinned_parent)?;
    let (selected_parent, _) =
        open_windows_selected_directory(path).map_err(map_stale_target_error)?;
    let selected_identity = windows_directory_identity(&selected_parent)?;
    if pinned_identity != *expected_identity || selected_identity != *expected_identity {
        return Err(PersistenceError::MetadataConflict);
    }
    drop(selected_parent);
    Ok(())
}

#[cfg(windows)]
fn inspect_windows_entry(
    path: &Path,
    parent_identity: &DirectoryIdentity,
) -> Result<(FileObservation, File), PersistenceError> {
    let (mut file, metadata) = open_windows_entry(path)?;
    let (entry_before_file, entry_before) = open_windows_entry(path)?;
    drop(entry_before_file);
    if entry_before != metadata {
        return Err(PersistenceError::MetadataConflict);
    }

    let regular_bytes = if metadata.kind.is_regular() {
        let stamp_before = windows_write_stamp(&file)?;
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes).map_err(map_io_error)?;
        let after_metadata = windows_handle_metadata(&file)?;
        let stamp_after = windows_write_stamp(&file)?;
        let (entry_after_file, entry_after) = open_windows_entry(path)?;
        drop(entry_after_file);
        if stamp_after != stamp_before {
            return Err(PersistenceError::Conflict);
        }
        if after_metadata != metadata || entry_after != metadata {
            return Err(PersistenceError::MetadataConflict);
        }
        Some(bytes)
    } else {
        let (entry_after_file, entry_after) = open_windows_entry(path)?;
        drop(entry_after_file);
        if entry_after != metadata {
            return Err(PersistenceError::MetadataConflict);
        }
        None
    };

    Ok((
        FileObservation {
            metadata,
            parent_identity: parent_identity.clone(),
            regular_bytes,
        },
        file,
    ))
}
#[cfg(windows)]
fn verify_windows_regular_file(
    path: &Path,
    file: &mut File,
    expected_metadata: &FileMetadata,
    expected_attributes: Option<u32>,
    expected_bytes: &[u8],
) -> Result<(), PersistenceError> {
    let before_metadata = windows_handle_metadata(file)?;
    if !before_metadata.kind.is_regular() {
        return Err(PersistenceError::MetadataConflict);
    }
    let before_attributes = windows_file_attributes(file)?;
    let stamp_before = windows_write_stamp(file)?;
    if !matches_file_bytes(&mut *file, expected_bytes)? {
        return Err(PersistenceError::Conflict);
    }
    if before_metadata != *expected_metadata
        || expected_attributes.is_some_and(|attributes| attributes != before_attributes)
    {
        return Err(PersistenceError::MetadataConflict);
    }
    let (entry_before_file, entry_before) =
        open_windows_entry(path).map_err(map_stale_target_error)?;
    let entry_before_attributes = windows_file_attributes(&entry_before_file)?;
    drop(entry_before_file);
    if entry_before != before_metadata
        || expected_attributes.is_some_and(|attributes| attributes != entry_before_attributes)
    {
        return Err(PersistenceError::MetadataConflict);
    }

    let after_metadata = windows_handle_metadata(file)?;
    let after_attributes = windows_file_attributes(file)?;
    let stamp_after = windows_write_stamp(file)?;
    let (entry_after_file, entry_after) =
        open_windows_entry(path).map_err(map_stale_target_error)?;
    let entry_after_attributes = windows_file_attributes(&entry_after_file)?;
    drop(entry_after_file);
    if stamp_after != stamp_before {
        return Err(PersistenceError::Conflict);
    }
    if after_metadata != *expected_metadata
        || entry_after != *expected_metadata
        || expected_attributes.is_some_and(|attributes| {
            attributes != after_attributes || attributes != entry_after_attributes
        })
    {
        return Err(PersistenceError::MetadataConflict);
    }
    Ok(())
}
#[cfg(windows)]
fn verify_windows_special_target(
    path: &Path,
    file: &File,
    expected_metadata: &FileMetadata,
) -> Result<(), PersistenceError> {
    let handle_metadata = windows_handle_metadata(file)?;
    let (entry_file, entry_metadata) =
        open_windows_entry(path).map_err(map_stale_target_error)?;
    drop(entry_file);
    if handle_metadata != *expected_metadata
        || entry_metadata != *expected_metadata
        || expected_metadata.kind.is_regular()
    {
        return Err(PersistenceError::MetadataConflict);
    }
    Ok(())
}

#[cfg(windows)]
fn verify_windows_staged_path(
    path: &Path,
    expected_metadata: &FileMetadata,
    expected_attributes: u32,
    expected_bytes: &[u8],
) -> Result<(File, (u64, u64)), PersistenceError> {
    let (mut file, metadata) = open_windows_entry(path)?;
    if metadata != *expected_metadata {
        return Err(PersistenceError::Conflict);
    }
    verify_windows_regular_file(
        path,
        &mut file,
        expected_metadata,
        Some(expected_attributes),
        expected_bytes,
    )?;
    let write_stamp = windows_write_stamp(&file)?;
    Ok((file, write_stamp))
}
#[cfg(windows)]
fn verify_windows_staged_name(
    path: &Path,
    file: &File,
    expected_metadata: &FileMetadata,
    expected_attributes: u32,
    expected_write_stamp: (u64, u64),
) -> Result<(), PersistenceError> {
    let handle_metadata = windows_handle_metadata(file)?;
    let handle_attributes = windows_file_attributes(file)?;
    let handle_write_stamp = windows_write_stamp(file)?;
    let (entry_file, entry_metadata) = open_windows_entry(path)?;
    let entry_attributes = windows_file_attributes(&entry_file)?;
    let entry_write_stamp = windows_write_stamp(&entry_file)?;
    drop(entry_file);
    if handle_metadata != *expected_metadata
        || entry_metadata != *expected_metadata
        || handle_attributes != expected_attributes
        || entry_attributes != expected_attributes
        || handle_write_stamp != expected_write_stamp
        || entry_write_stamp != expected_write_stamp
    {
        return Err(PersistenceError::Conflict);
    }
    Ok(())
}

#[cfg(windows)]
fn publish_windows<E>(
    path: &Path,
    accepted_regular: &FileObservation,
    expected: &FileObservation,
    replacement: String,
    before_replace: impl FnOnce() -> Result<(), E>,
) -> Result<FileObservation, PublishDocumentError<E>> {
    let selected_parent_path = requested_parent(path);
    let (target, parent) = canonical_target(path).map_err(map_stale_target_error)?;
    let (pinned_parent, _) =
        open_windows_selected_directory(&parent).map_err(map_stale_target_error)?;
    let parent_identity = windows_directory_identity(&pinned_parent)?;
    if parent_identity != expected.parent_identity {
        return Err(PersistenceError::MetadataConflict.into());
    }
    let (current, mut target_file) = inspect_windows_entry(&target, &parent_identity)?;
    ensure_same_observation(&current, expected)?;

    let mut temporary = TemporaryFile::create_windows(&parent)?;
    let replacement_bytes = replacement.into_bytes();
    let (staged_metadata, staged_attributes) = {
        let file = temporary.file.as_mut().ok_or(PersistenceError::Io)?;
        file.write_all(&replacement_bytes)
            .map_err(|_| PersistenceError::Io)?;
        file.flush().map_err(|_| PersistenceError::Io)?;
        file.sync_all().map_err(|_| PersistenceError::Io)?;
        (
            windows_handle_metadata(file)?,
            windows_file_attributes(file)?,
        )
    };
    if !staged_metadata.kind.is_regular() {
        return Err(PersistenceError::Io.into());
    }
    temporary.owned_metadata = Some(staged_metadata.clone());
    drop(temporary.file.take().ok_or(PersistenceError::Io)?);
    let (stage_file, staged_write_stamp) = verify_windows_staged_path(
        &temporary.path,
        &staged_metadata,
        staged_attributes,
        &replacement_bytes,
    )?;

    if expected.metadata.kind.is_regular() {
        verify_windows_regular_file(
            &target,
            &mut target_file,
            &expected.metadata,
            None,
            accepted_regular
                .regular_bytes
                .as_deref()
                .ok_or(PersistenceError::UnsafeTarget)?,
        )
        .map_err(map_stale_target_error)?;
    } else {
        verify_windows_special_target(&target, &target_file, &expected.metadata)
            .map_err(map_stale_target_error)?;
    }
    verify_windows_parent_path(
        selected_parent_path,
        &pinned_parent,
        &expected.parent_identity,
    )?;
    verify_windows_staged_name(
        &temporary.path,
        &stage_file,
        &staged_metadata,
        staged_attributes,
        staged_write_stamp,
    )?;
    drop(stage_file);
    drop(target_file);
    before_replace().map_err(PublishDocumentError::Check)?;
    fs::rename(&temporary.path, &target).map_err(map_io_error)?;
    temporary.published = true;
    drop(pinned_parent);

    Ok(FileObservation {
        metadata: staged_metadata,
        parent_identity,
        regular_bytes: Some(replacement_bytes),
    })
}

fn matches_file_bytes(file: &mut File, expected: &[u8]) -> Result<bool, PersistenceError> {
    file.seek(SeekFrom::Start(0)).map_err(map_io_error)?;
    let mut offset = 0;
    let mut buffer = [0; 8192];
    loop {
        let read = file.read(&mut buffer).map_err(map_io_error)?;
        if read == 0 {
            return Ok(offset == expected.len());
        }
        if expected.get(offset..offset.saturating_add(read)) != Some(&buffer[..read]) {
            return Ok(false);
        }
        offset += read;
    }
}

struct TemporaryFile {
    #[cfg(unix)]
    name: OsString,
    #[cfg(unix)]
    parent: File,
    #[cfg(windows)]
    path: PathBuf,
    #[cfg(windows)]
    owned_metadata: Option<FileMetadata>,
    file: Option<File>,
    published: bool,
}

fn temporary_file_name() -> OsString {
    let id = NEXT_TEMP_FILE_ID.fetch_add(1, Ordering::Relaxed);
    let mut name = OsString::from(".rcode-config-save-");
    name.push(std::process::id().to_string());
    name.push("-");
    name.push(id.to_string());
    name.push(".tmp");
    name
}

impl TemporaryFile {
    #[cfg(unix)]
    fn create_unix(parent: &File) -> Result<Self, PersistenceError> {
        use rustix::fs::{openat, Mode, OFlags};

        let cleanup_parent = parent.try_clone().map_err(map_io_error)?;
        for _ in 0..128 {
            let name = temporary_file_name();
            let fd = match openat(
                parent,
                name.as_os_str(),
                OFlags::RDWR | OFlags::CREATE | OFlags::EXCL | OFlags::CLOEXEC,
                Mode::from_bits_retain(0o600),
            ) {
                Ok(fd) => fd,
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(error) => return Err(map_rustix_error(error)),
            };
            return Ok(Self {
                name,
                parent: cleanup_parent,
                file: Some(File::from(fd)),
                published: false,
            });
        }
        Err(PersistenceError::Io)
    }

    #[cfg(windows)]
    fn create_windows(parent: &Path) -> Result<Self, PersistenceError> {
        for _ in 0..128 {
            let path = parent.join(temporary_file_name());
            let mut options = OpenOptions::new();
            options.read(true).write(true).create_new(true);
            match options.open(&path) {
                Ok(file) => {
                    return Ok(Self {
                        path,
                        owned_metadata: None,
                        file: Some(file),
                        published: false,
                    });
                }
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(error) => return Err(map_io_error(error)),
            }
        }
        Err(PersistenceError::Io)
    }
}

impl Drop for TemporaryFile {
    fn drop(&mut self) {
        if !self.published {
            #[cfg(unix)]
            {
                let owned_name_matches = self.file.as_ref().is_some_and(|file| {
                    let Ok(handle) = rustix::fs::fstat(file) else {
                        return false;
                    };
                    let Ok(entry) = rustix::fs::statat(
                        &self.parent,
                        self.name.as_os_str(),
                        rustix::fs::AtFlags::SYMLINK_NOFOLLOW,
                    ) else {
                        return false;
                    };
                    same_unix_identity(&unix_metadata(&handle), &unix_metadata(&entry))
                });
                if owned_name_matches {
                    let _ = rustix::fs::unlinkat(
                        &self.parent,
                        self.name.as_os_str(),
                        rustix::fs::AtFlags::empty(),
                    );
                }
            }
            #[cfg(windows)]
            {
                let owned_metadata = self
                    .file
                    .as_ref()
                    .and_then(|file| windows_handle_metadata(file).ok())
                    .or_else(|| self.owned_metadata.clone());
                if let Some(owned_metadata) = owned_metadata {
                    if let Ok((entry_file, entry_metadata)) = open_windows_entry(&self.path) {
                        if entry_metadata == owned_metadata {
                            drop(entry_file);
                            let _ = fs::remove_file(&self.path);
                        }
                    }
                }
            }
        }
        self.file.take();
    }
}

#[cfg(test)]
mod tests {
    use super::{edit_document, observe_document, PersistenceError};
    use std::fs;
    use std::path::Path;

    fn publish_document(
        path: &Path,
        accepted: &super::FileObservation,
        expected: &super::FileObservation,
        replacement: String,
    ) -> Result<super::FileObservation, PersistenceError> {
        match super::publish_document_checked(
            path,
            accepted,
            expected,
            replacement,
            || Ok::<(), std::convert::Infallible>(()),
        ) {
            Ok(published) => Ok(published),
            Err(super::PublishDocumentError::Persistence(error)) => Err(error),
            Err(super::PublishDocumentError::Check(never)) => match never {},
        }
    }

    #[test]
    fn edits_preserve_comments_and_update_quoted_dotted_and_inline_paths() {
        let original = "# document header\nlayout.font.family = 'old-font'\n[app]\nlabel = 'old label'   # leaf note\nitems = ['one', 2] # array note\nsettings = { display = 'old', retries = 2 }\nenabled = true\n[app.\"plugin.name\"]\n\"key.with.dots\" = 'before' # quoted leaf\n\n# document tail\n";
        let edits = [
            (&["app".to_owned(), "new_setting".to_owned()][..], "42"),
            (&["layout".to_owned(), "font".to_owned(), "family".to_owned()][..], "'serif'"),
            (&["app".to_owned(), "label".to_owned()][..], "'new label'"),
            (&["app".to_owned(), "items".to_owned()][..], "['literal', 3]"),
            (
                &[
                    "app".to_owned(),
                    "settings".to_owned(),
                    "font.family".to_owned(),
                ][..],
                "'monospace'",
            ),
            (
                &["app".to_owned(), "plugin.name".to_owned(), "key.with.dots".to_owned()][..],
                "'after'",
            ),
            (&["app".to_owned(), "enabled".to_owned()][..], "false"),
        ];

        let output = edit_document(&original, edits)
            .expect("supported leaf edits should succeed")
            .replacement;

        assert!(output.contains("label = 'new label'   # leaf note"));
        assert!(output.contains("items = ['literal', 3] # array note"));
        assert!(output.contains("\"font.family\" = 'monospace'"));
        assert!(output.contains("\"key.with.dots\" = 'after' # quoted leaf"));
        assert!(output.contains("enabled = false"));
        assert!(output.contains("layout.font.family = 'serif'"));
        assert!(output.contains("new_setting = 42"));
        assert!(output.starts_with("# document header\n"));
        assert!(output.ends_with("# document tail\n"));
        assert!(output.contains("retries = 2"));
    }

    #[test]
    fn preserves_exact_unrelated_content_and_leaf_decoration() {
        let original =
            "# heading\n[settings]\nvalue = 'old'    # leaf note\nkeep = [\n  1,\n  2,\n]\n\n# footer\n";
        let expected =
            "# heading\n[settings]\nvalue = 'new'    # leaf note\nkeep = [\n  1,\n  2,\n]\n\n# footer\n";
        let path = ["settings".to_owned(), "value".to_owned()];

        let edited = edit_document(original, [(&path[..], "'new'")])
            .expect("a leaf replacement should succeed");

        assert_eq!(edited.replacement, expected);
        assert!(!edited.formatting_loss);
    }
    #[test]
    fn preserves_crlf_in_untouched_document_text() {
        let original =
            "# heading\r\n[settings]\r\nvalue = 'old'\r\nkeep = [\r\n  1,\r\n  2,\r\n]\r\n";
        let expected =
            "# heading\r\n[settings]\r\nvalue = 'new'\r\nkeep = [\r\n  1,\r\n  2,\r\n]\r\n";
        let path = ["settings".to_owned(), "value".to_owned()];

        let edited = edit_document(original, [(&path[..], "'new'")])
            .expect("CRLF documents should retain their exact line endings");

        assert_eq!(edited.replacement, expected);
        assert_eq!(
            edit_document(
                "# heading\r\n[settings]\nvalue = 'old'\r\n",
                [(&path[..], "'new'")],
            ),
            Err(PersistenceError::UnsupportedEdit)
        );
    }

    #[test]
    fn supports_nested_inline_tables_and_arrays_of_inline_tables() {
        let display_path = [
            "app".to_owned(),
            "settings".to_owned(),
            "display".to_owned(),
        ];
        let appearance_path = [
            "app".to_owned(),
            "settings".to_owned(),
            "appearance".to_owned(),
        ];
        let servers_path = ["app".to_owned(), "servers".to_owned()];
        let edited = edit_document(
            "[app]\nsettings = { display = 'old', retries = 2 }\n",
            [
                (&display_path[..], "'new'"),
                (&appearance_path[..], "{ font = { family = 'mono' } }"),
                (
                    &servers_path[..],
                    "[{ name = 'primary', settings = { tls = true } }, { name = 'backup', settings = { tls = false } }]",
                ),
            ],
        )
        .expect("inline tables and arrays of inline tables are supported");
        let parsed: toml_edit::DocumentMut = edited
            .replacement
            .parse()
            .expect("the edited document should remain valid TOML");

        assert_eq!(
            parsed["app"]["settings"]["display"].as_str(),
            Some("new")
        );
        assert_eq!(
            parsed["app"]["settings"]["appearance"]["font"]["family"].as_str(),
            Some("mono")
        );
        assert_eq!(
            parsed["app"]["settings"]["retries"].as_integer(),
            Some(2)
        );
        let servers = parsed["app"]["servers"]
            .as_array()
            .expect("servers should remain an array");
        assert_eq!(servers.len(), 2);
        let first_server = servers
            .get(0)
            .and_then(|server| server.as_inline_table())
            .expect("first server should remain an inline table");
        assert_eq!(
            first_server
                .get("settings")
                .and_then(|settings| settings.as_inline_table())
                .and_then(|settings| settings.get("tls"))
                .and_then(|tls| tls.as_bool()),
            Some(true)
        );
        assert!(!edited.formatting_loss);
    }
    #[test]
    fn replaces_explicit_table_subtrees_without_disturbing_siblings_or_crlf() {
        let original = "# document header\r\n[demo]\r\nlabel = 'keep' # sibling note\r\n# replaced subtree header comment\r\n[demo.settings]\r\nobsolete = true # replaced subtree value comment\r\n[demo.settings.nested]\r\nleaf = 1\r\n[demo.other]\r\nvalue = 'untouched' # sibling table note\r\n# document tail\r\n";
        let path = ["demo".to_owned(), "settings".to_owned()];
        let edited = edit_document(
            original,
            [(&path[..], "{ enabled = true, nested = { leaf = 2 } }")],
        )
        .expect("an explicit table can be replaced by a literal table value");
        let parsed: toml_edit::DocumentMut = edited
            .replacement
            .parse()
            .expect("the edited document should remain valid TOML");

        assert_eq!(parsed["demo"]["settings"]["enabled"].as_bool(), Some(true));
        assert_eq!(
            parsed["demo"]["settings"]["nested"]["leaf"].as_integer(),
            Some(2)
        );
        let settings = parsed["demo"]["settings"]
            .as_inline_table()
            .expect("the replacement should remain an inline table");
        assert!(settings.get("obsolete").is_none());
        assert_eq!(parsed["demo"]["label"].as_str(), Some("keep"));
        assert_eq!(
            parsed["demo"]["other"]["value"].as_str(),
            Some("untouched")
        );
        assert!(edited.formatting_loss);
        assert!(edited
            .replacement
            .contains("label = 'keep' # sibling note\r\n"));
        assert!(edited
            .replacement
            .contains("[demo.other]\r\nvalue = 'untouched' # sibling table note\r\n"));
        assert!(edited.replacement.contains("# document header\r\n"));
        assert!(edited.replacement.contains("# document tail\r\n"));
        assert!(!edited
            .replacement
            .contains("# replaced subtree header comment"));
        assert!(!edited
            .replacement
            .contains("# replaced subtree value comment"));
        assert_eq!(
            edited.replacement.matches('\n').count(),
            edited.replacement.matches("\r\n").count()
        );
    }

    #[test]
    fn replaces_table_below_implicit_parent_without_dropping_siblings_or_blank_lines() {
        let original = "# document header\r\n[demo.settings]\r\nobsolete = true # replaced comment\r\n\r\n[demo.other]\r\nvalue = 'sibling' # retained note\r\n\r\n# document tail\r\n";
        let path = ["demo".to_owned(), "settings".to_owned()];
        let edited = edit_document(original, [(&path[..], "{ enabled = true }")])
            .expect("a table below an implicit parent can be replaced");
        let parsed: toml_edit::DocumentMut = edited
            .replacement
            .parse()
            .expect("the edited document should remain valid TOML");

        assert_eq!(parsed["demo"]["settings"]["enabled"].as_bool(), Some(true));
        assert_eq!(
            parsed["demo"]["other"]["value"].as_str(),
            Some("sibling")
        );
        assert!(edited.formatting_loss);
        assert!(parsed["demo"].as_table().is_some());
        assert!(edited
            .replacement
            .contains("\r\n\r\n[demo.other]\r\nvalue = 'sibling' # retained note\r\n"));
        assert!(edited.replacement.ends_with("\r\n\r\n# document tail\r\n"));
        assert_eq!(
            edited.replacement.matches('\n').count(),
            edited.replacement.matches("\r\n").count()
        );
    }

    #[test]
    fn applies_overlapping_paths_parent_first_and_rejects_ambiguous_or_impossible_edits() {
        let parent = ["app".to_owned(), "settings".to_owned()];
        let child = [
            "app".to_owned(),
            "settings".to_owned(),
            "font".to_owned(),
            "family".to_owned(),
        ];
        let edited = edit_document(
            "[app]\nsettings = { stale = true } # leaf note\nuntouched = 'keep' # retained\n",
            [
                (&child[..], "'mono'"),
                (
                    &parent[..],
                    "{ display = 'new', font = { family = 'old' }, retries = 2 }",
                ),
            ],
        )
        .expect("overlapping edits should use deterministic parent-first order");
        let parsed: toml_edit::DocumentMut = edited
            .replacement
            .parse()
            .expect("the edited document should remain valid TOML");

        assert_eq!(
            parsed["app"]["settings"]["font"]["family"].as_str(),
            Some("mono")
        );
        assert_eq!(
            parsed["app"]["settings"]["display"].as_str(),
            Some("new")
        );
        assert_eq!(parsed["app"]["settings"]["retries"].as_integer(), Some(2));
        assert_eq!(parsed["app"]["untouched"].as_str(), Some("keep"));
        assert!(edited.replacement.contains("# leaf note"));
        assert!(edited.replacement.contains("# retained"));

        assert_eq!(
            edit_document(
                "[app]\nsettings = { old = true }\n",
                [(&parent[..], "{ new = 1 }"), (&parent[..], "{ newer = 2 }")],
            ),
            Err(PersistenceError::UnsupportedEdit)
        );
        assert_eq!(
            edit_document(
                "[app]\nsettings = { old = true }\n",
                [(&parent[..], "1"), (&child[..], "'mono'")],
            ),
            Err(PersistenceError::UnsupportedEdit)
        );
    }

    #[test]
    fn flags_replaced_internal_comments_and_formatting_without_rejecting() {
        let path = ["settings".to_owned(), "value".to_owned()];
        let commented = edit_document(
            "[settings]\nvalue = [\n  1, # retained comment\n  2,\n]\n",
            [(&path[..], "[3, 4]")],
        )
        .expect("comments inside an explicitly replaced value are allowed");
        assert!(commented.formatting_loss);
        assert!(commented.replacement.contains("value = [3, 4]"));
        assert!(!commented.replacement.contains("# retained comment"));

        let formatted = edit_document(
            "[settings]\nvalue = [\n    1,\n    2,\n]\n",
            [(&path[..], "[3, 4]")],
        )
        .expect("multiline formatting inside an explicitly replaced value is allowed");
        assert!(formatted.formatting_loss);

        let trailing_comma = edit_document("[settings]\nvalue = [1,]\n", [(&path[..], "[2]")])
            .expect("trailing commas can be replaced");
        assert!(trailing_comma.formatting_loss);

        let empty_inline_table = edit_document(
            "[settings]\nvalue = {  }\n",
            [(&path[..], "{}")],
        )
        .expect("empty inline tables can be replaced");
        assert!(empty_inline_table.formatting_loss);

        let key_spacing = edit_document(
            "[settings]\nvalue = { key   = 1 }\n",
            [(&path[..], "{}")],
        )
        .expect("decorated inline-table keys can be replaced");
        assert!(key_spacing.formatting_loss);
    }

    #[test]
    fn rejects_malformed_replacements_and_impossible_nested_paths_without_echoing_values() {
        let path = ["settings".to_owned(), "value".to_owned()];
        let nested_path = [
            "settings".to_owned(),
            "value".to_owned(),
            "child".to_owned(),
        ];
        assert_eq!(
            edit_document("[settings]\nvalue = 1\n", [(&nested_path[..], "2")]),
            Err(PersistenceError::UnsupportedEdit)
        );
        assert_eq!(
            edit_document("[settings]\nvalue = [1]\n", [(&nested_path[..], "2")]),
            Err(PersistenceError::UnsupportedEdit)
        );
        assert_eq!(
            edit_document(
                "[settings]\nvalue = 1\n",
                [(&path[..], "{ nested = }")],
            ),
            Err(PersistenceError::InvalidToml)
        );
        assert_eq!(
            edit_document(
                "[settings]\nvalue = 1\n",
                [(&path[..], "[{ nested = }]")],
            ),
            Err(PersistenceError::InvalidToml)
        );
        assert_eq!(
            edit_document("[settings]\nvalue = 1\n", [(&path[..], "not TOML secret")]),
            Err(PersistenceError::InvalidToml)
        );

        let error = edit_document("[settings]\nvalue = 1\n", [(&path[..], "secret-value")])
            .expect_err("a bare string is invalid TOML");
        assert!(!error.to_string().contains("secret-value"));
    }

    #[test]
    fn rejects_empty_path_and_selector_field() {
        let empty: [String; 0] = [];
        let selector_path = ["config_loader".to_owned(), "path".to_owned()];
        assert_eq!(
            edit_document("value = 1\n", [(&empty[..], "2")]),
            Err(PersistenceError::UnsupportedEdit)
        );
        assert_eq!(
            edit_document(
                "[config_loader]\npath = 'active.toml'\n",
                [(&selector_path[..], "'other.toml'")],
            ),
            Err(PersistenceError::UnsupportedEdit)
        );
    }

    #[test]
    fn adds_nested_key_to_empty_or_comment_only_document_without_losing_comments() {
        let path = [
            "frontend".to_owned(),
            "cli".to_owned(),
            "prompt".to_owned(),
        ];
        for original in ["", "# retain leading comment\n\n# retain trailing comment\n"] {
            let output = edit_document(original, [(&path[..], "\"response\"")])
                .expect("missing ordinary tables should be created")
                .replacement;

            if !original.is_empty() {
                assert!(output.contains("# retain leading comment"));
                assert!(output.contains("# retain trailing comment"));
            }
            assert!(output.contains("[frontend.cli]"));
            let parsed: toml_edit::DocumentMut =
                output.parse().expect("output should be valid TOML");
            assert_eq!(
                parsed["frontend"]["cli"]["prompt"].as_str(),
                Some("response")
            );
        }
    }

    #[test]
    fn creates_missing_nested_inline_tables_without_replacing_existing_values() {
        let original = "[app]\nsettings = { display = 'old' }\n";
        let path = [
            "app".to_owned(),
            "settings".to_owned(),
            "font".to_owned(),
            "family".to_owned(),
        ];
        let output = edit_document(original, [(&path[..], "'mono'")])
            .expect("missing inline tables should be created")
            .replacement;
        let parsed: toml_edit::DocumentMut = output.parse().expect("output should be valid TOML");

        assert_eq!(
            parsed["app"]["settings"]["display"].as_str(),
            Some("old")
        );
        assert_eq!(
            parsed["app"]["settings"]["font"]["family"].as_str(),
            Some("mono")
        );
    }


    #[test]
    fn publication_rejects_changed_regular_bytes_even_when_latest_is_expected() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let path = directory.path().join("config.toml");
        fs::write(&path, "value = 'accepted'\n").expect("write accepted file");
        let accepted = observe_document(&path).expect("observe accepted file");
        let external = "value = 'external'\n";
        fs::write(&path, external).expect("write external file");
        let latest = observe_document(&path).expect("observe external file");

        let result = super::publish_document_checked(
            &path,
            &accepted,
            &latest,
            "value = 'saved'\n".to_owned(),
            || Ok::<(), std::convert::Infallible>(()),
        );

        assert!(matches!(
            result,
            Err(super::PublishDocumentError::Persistence(
                PersistenceError::Conflict
            ))
        ));
        assert_eq!(fs::read_to_string(path).expect("read external file"), external);
    }

    #[test]
    fn pre_replace_check_can_abort_after_staging_without_publishing() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let path = directory.path().join("config.toml");
        let original = "value = 'accepted'\n";
        fs::write(&path, original).expect("write accepted source");
        let accepted = observe_document(&path).expect("observe accepted source");

        let result = super::publish_document_checked(
            &path,
            &accepted,
            &accepted,
            "value = 'saved'\n".to_owned(),
            || {
                assert_eq!(
                    fs::read_to_string(&path).expect("read original target"),
                    original
                );
                assert_eq!(
                    fs::read_dir(directory.path())
                        .expect("read staged directory")
                        .count(),
                    2
                );
                Err("cancelled")
            },
        );

        assert!(matches!(
            result,
            Err(super::PublishDocumentError::Check("cancelled"))
        ));
        assert_eq!(fs::read_to_string(&path).expect("read target"), original);
        assert_eq!(
            fs::read_dir(directory.path())
                .expect("read clean directory")
                .count(),
            1
        );
    }

    #[test]
    fn publication_atomically_replaces_only_the_existing_file() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let path = directory.path().join("config.toml");
        let original = "# source comment\nvalue = 1\n";
        let replacement = "# source comment\nvalue = 2\n";
        fs::write(&path, original).expect("write accepted source");
        set_test_permissions(&path);
        let accepted = observe_document(&path).expect("observe accepted source");

        let published = publish_document(&path, &accepted, &accepted, replacement.to_owned())
            .expect("publish should replace the selected file");

        assert_eq!(published.contents(), Some(replacement));
        assert_eq!(fs::read_to_string(&path).expect("read published file"), replacement);
        assert_eq!(
            fs::read_dir(directory.path())
                .expect("read temporary directory")
                .count(),
            1
        );
        assert_test_permissions(&path);
    }

    #[test]
    fn regular_bytes_preserve_invalid_utf8_for_caller_classification() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let path = directory.path().join("config.toml");
        let invalid_bytes = [0xff, 0xfe, 0x00];
        fs::write(&path, invalid_bytes).expect("write invalid UTF-8 bytes");

        let observation = observe_document(&path).expect("observe regular file");

        assert_eq!(observation.regular_bytes(), Some(invalid_bytes.as_slice()));
        assert!(observation.contents().is_none());
    }

    #[cfg(unix)]
    #[test]
    fn replacing_selected_parent_and_alias_are_detected() {
        use super::{
            open_unix_directory, unix_directory_identity, verify_unix_parent_path,
            PersistenceError,
        };
        use std::os::unix::fs::symlink;

        let directory = tempfile::tempdir().expect("temporary directory");
        let selected = directory.path().join("parent");
        let displaced = directory.path().join("displaced");
        fs::create_dir(&selected).expect("create selected parent");
        let pinned = open_unix_directory(&selected).expect("pin selected parent");
        let pinned_identity =
            unix_directory_identity(&pinned).expect("read selected parent identity");

        fs::rename(&selected, &displaced).expect("move selected parent");
        fs::create_dir(&selected).expect("replace selected parent");
        assert!(matches!(
            verify_unix_parent_path(&selected, &pinned, &pinned_identity),
            Err(PersistenceError::MetadataConflict)
        ));

        let target_a = directory.path().join("alias-a");
        let target_b = directory.path().join("alias-b");
        let alias = directory.path().join("alias");
        fs::create_dir(&target_a).expect("create first alias target");
        fs::create_dir(&target_b).expect("create second alias target");
        symlink(&target_a, &alias).expect("create parent alias");
        let pinned_alias = open_unix_directory(&target_a).expect("pin first alias target");
        let pinned_alias_identity =
            unix_directory_identity(&pinned_alias).expect("read first alias identity");
        fs::remove_file(&alias).expect("remove original parent alias");
        symlink(&target_b, &alias).expect("switch parent alias");

        assert!(matches!(
            verify_unix_parent_path(&alias, &pinned_alias, &pinned_alias_identity),
            Err(PersistenceError::MetadataConflict)
        ));
    }
    #[cfg(unix)]
    #[test]
    fn publication_rejects_parent_symlink_retarget_to_hard_link() {
        use super::{observe_document, PersistenceError};
        use std::os::unix::fs::symlink;

        let directory = tempfile::tempdir().expect("temporary directory");
        let target_a = directory.path().join("target-a");
        let target_b = directory.path().join("target-b");
        let alias = directory.path().join("alias");
        fs::create_dir(&target_a).expect("create first parent");
        fs::create_dir(&target_b).expect("create second parent");
        let file_a = target_a.join("config.toml");
        let file_b = target_b.join("config.toml");
        let original = b"value = 'accepted'\n";
        fs::write(&file_a, original).expect("write source");
        fs::hard_link(&file_a, &file_b).expect("create matching hard link");
        symlink(&target_a, &alias).expect("create parent symlink");
        let path = alias.join("config.toml");
        let accepted = observe_document(&path).expect("observe accepted source");
        let expected = observe_document(&path).expect("observe exact save target");

        fs::remove_file(&alias).expect("remove original parent symlink");
        symlink(&target_b, &alias).expect("retarget parent symlink");
        let result = super::publish_document_checked(
            &path,
            &accepted,
            &expected,
            "value = 'saved'\n".to_owned(),
            || Ok::<(), std::convert::Infallible>(()),
        );

        assert!(matches!(
            result,
            Err(super::PublishDocumentError::Persistence(
                PersistenceError::MetadataConflict
            ))
        ));
        assert_eq!(fs::read(&file_a).expect("read original"), original);
        assert_eq!(fs::read(&file_b).expect("read hard link"), original);
    }

    #[cfg(unix)]
    #[test]
    fn replaced_stage_name_is_detected_and_cleanup_preserves_replacement() {
        use super::{
            open_unix_directory, verify_unix_staged_entry, verify_unix_staged_name,
            TemporaryFile,
        };
        use std::io::Write;

        let directory = tempfile::tempdir().expect("temporary directory");
        let parent = open_unix_directory(directory.path()).expect("pin parent");
        let mut temporary = TemporaryFile::create_unix(&parent).expect("create stage");
        let stage_name = temporary.name.clone();
        let stage_path = directory.path().join(&stage_name);
        let displaced_path = directory.path().join("displaced-stage");
        let stage_bytes = b"staged contents";
        temporary
            .file
            .as_mut()
            .expect("stage file open")
            .write_all(stage_bytes)
            .expect("write stage contents");
        let expected_attributes = super::unix_metadata(
            &rustix::fs::fstat(temporary.file.as_ref().expect("stage file open"))
                .expect("read stage metadata"),
        );
        let (expected_metadata, expected_stamp) = verify_unix_staged_entry(
            &parent,
            stage_name.as_os_str(),
            temporary.file.as_mut().expect("stage file open"),
            stage_bytes,
            &expected_attributes,
        )
        .expect("verify original stage");

        fs::rename(&stage_path, &displaced_path).expect("displace stage entry");
        fs::write(&stage_path, b"replacement entry").expect("replace stage entry");

        assert!(matches!(
            verify_unix_staged_name(
                &parent,
                stage_name.as_os_str(),
                temporary.file.as_ref().expect("stage file open"),
                &expected_metadata,
                &expected_stamp,
                &expected_attributes,
            ),
            Err(PersistenceError::Conflict)
        ));
        drop(temporary);

        assert_eq!(
            fs::read(&stage_path).expect("read replacement stage entry"),
            b"replacement entry"
        );
    }

    #[cfg(unix)]
    #[test]
    fn equal_bytes_with_a_new_identity_are_metadata_drift_and_current_attrs_are_preserved() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let path = directory.path().join("config.toml");
        let held = directory.path().join("held.toml");
        let original = "value = 'accepted'\n";
        fs::write(&path, original).expect("write accepted source");
        set_test_permissions_to(&path, 0o640);
        let accepted = observe_document(&path).expect("observe accepted source");

        fs::rename(&path, &held).expect("keep original inode");
        fs::write(&path, original).expect("write replacement inode");
        set_test_permissions_to(&path, 0o640);
        let same_bytes = observe_document(&path).expect("observe equal-byte replacement");
        assert_eq!(same_bytes.contents(), Some(original));
        assert!(!accepted.same_metadata(&same_bytes));

        set_test_permissions_to(&path, 0o600);
        let confirmed = observe_document(&path).expect("observe changed permissions");
        assert_eq!(confirmed.contents(), Some(original));
        assert!(!same_bytes.same_metadata(&confirmed));
        let published = publish_document(
            &path,
            &accepted,
            &confirmed,
            "value = 'saved'\n".to_owned(),
        )
        .expect("confirmed metadata-only replacement should save");

        assert_eq!(published.contents(), Some("value = 'saved'\n"));
        assert_test_permissions_to(&path, 0o600);
    }

    #[cfg(unix)]
    #[test]
    fn fifo_observation_and_confirmed_replacement_are_bounded_and_metadata_only() {
        use std::os::unix::fs::FileTypeExt;
        use std::process::Command;
        use std::sync::mpsc;
        use std::time::Duration;

        let directory = tempfile::tempdir().expect("temporary directory");
        let path = directory.path().join("config.toml");
        fs::write(&path, "value = 'accepted'\n").expect("write accepted source");
        set_test_permissions_to(&path, 0o640);
        let accepted = observe_document(&path).expect("observe accepted source");
        fs::remove_file(&path).expect("remove regular source");
        let status = Command::new("mkfifo")
            .arg(&path)
            .status()
            .expect("mkfifo utility is available");
        assert!(status.success(), "FIFO creation succeeds");
        assert!(fs::symlink_metadata(&path)
            .expect("FIFO metadata is available")
            .file_type()
            .is_fifo());

        let (sender, receiver) = mpsc::channel();
        let worker_path = path.clone();
        let worker = std::thread::spawn(move || {
            let result = observe_document(&worker_path).and_then(|expected| {
                publish_document(
                    &worker_path,
                    &accepted,
                    &expected,
                    "value = 'saved'\n".to_owned(),
                )
                .map(|published| (expected, published))
            });
            let _ = sender.send(result);
        });
        let (fifo, published) = receiver
            .recv_timeout(Duration::from_secs(2))
            .unwrap_or_else(|_| panic!("FIFO observation or publication blocked"))
            .expect("confirmed FIFO replacement should succeed");
        assert!(fifo.contents().is_none());
        assert!(fifo.regular_bytes().is_none());
        assert_eq!(published.contents(), Some("value = 'saved'\n"));
        assert!(fs::symlink_metadata(&path)
            .expect("metadata for published target")
            .file_type()
            .is_file());
        assert_test_permissions_to(&path, 0o640);
        assert!(worker.join().is_ok());
    }

    #[cfg(unix)]
    #[test]
    fn publication_replaces_a_confirmed_symlink_without_following_it() {
        use std::os::unix::fs::symlink;

        let directory = tempfile::tempdir().expect("temporary directory");
        let path = directory.path().join("config.toml");
        let actual = directory.path().join("actual.toml");
        fs::write(&path, "value = 1\n").expect("write accepted source");
        set_test_permissions(&path);
        let accepted = observe_document(&path).expect("observe accepted source");
        fs::remove_file(&path).expect("remove accepted source");
        fs::write(&actual, "external target\n").expect("write symlink target");
        symlink(&actual, &path).expect("create symlink");
        let expected = observe_document(&path).expect("observe symlink entry");
        assert!(expected.contents().is_none());

        let published = publish_document(
            &path,
            &accepted,
            &expected,
            "value = 2\n".to_owned(),
        )
        .expect("confirmed symlink entry should be replaced without following it");

        assert_eq!(published.contents(), Some("value = 2\n"));
        assert_eq!(
            fs::read_to_string(actual).expect("read symlink target"),
            "external target\n"
        );
        assert_eq!(fs::read_to_string(&path).expect("read replacement"), "value = 2\n");
        assert_test_permissions(&path);
    }

    #[cfg(unix)]
    #[test]
    fn observation_and_publication_report_missing_targets() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let existing = directory.path().join("existing.toml");
        let missing = directory.path().join("missing.toml");
        fs::write(&existing, "value = 1\n").expect("write accepted source");
        let accepted = observe_document(&existing).expect("observe accepted source");

        assert!(matches!(
            observe_document(&missing),
            Err(PersistenceError::Unavailable)
        ));
        assert!(matches!(
            publish_document(&missing, &accepted, &accepted, "value = 2\n".to_owned()),
            Err(PersistenceError::Unavailable)
        ));
        assert_eq!(
            fs::read_to_string(existing).expect("read accepted source"),
            "value = 1\n"
        );
    }

    #[cfg(unix)]
    fn set_test_permissions_to(path: &Path, mode: u32) {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(mode)).expect("set test mode");
    }

    #[cfg(unix)]
    fn set_test_permissions(path: &Path) {
        set_test_permissions_to(path, 0o640);
    }

    #[cfg(not(unix))]
    fn set_test_permissions(_path: &Path) {}

    #[cfg(unix)]
    fn assert_test_permissions_to(path: &Path, mode: u32) {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            fs::metadata(path).expect("metadata").permissions().mode() & 0o777,
            mode
        );
    }

    #[cfg(unix)]
    fn assert_test_permissions(path: &Path) {
        assert_test_permissions_to(path, 0o640);
    }

    #[cfg(not(unix))]
    fn assert_test_permissions(_path: &Path) {}
}



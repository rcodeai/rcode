//! Windows checked disk primitives using pinned root/parent handles, handle-relative
//! `NtCreateFile` directory/temporary/entry creation and opens, and handle-relative
//! rename/delete operations (`SetFileInformationByHandle`).
//!
//! Spec: TOOL-API-06, PROTO-API-04, PROTO-INV-05, PROTO-ACC-25, TOOL-ACC-17

use super::{
    conflict, error, io_failure, requested_roots, BoundedRead, CheckedRead, CheckedTarget,
    FileIdentity, PreimageExpectation,
};
use rcode_core::{CoreError, CoreResult};
use std::ffi::{OsStr, OsString};
use std::io::ErrorKind;
use std::os::windows::ffi::{OsStrExt, OsStringExt};
use std::os::windows::io::{AsRawHandle, FromRawHandle, IntoRawHandle, OwnedHandle, RawHandle};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use windows_sys::Wdk::Foundation::OBJECT_ATTRIBUTES;
use windows_sys::Wdk::Storage::FileSystem::{
    FILE_CREATE, FILE_DIRECTORY_FILE, FILE_NON_DIRECTORY_FILE, FILE_OPEN, FILE_OPEN_IF,
    FILE_OPEN_REPARSE_POINT, FILE_SYNCHRONOUS_IO_NONALERT, NtCreateFile,
};
use windows_sys::Win32::Foundation::{
    HANDLE, INVALID_HANDLE_VALUE, NTSTATUS, OBJ_CASE_INSENSITIVE, OBJ_DONT_REPARSE,
    RtlNtStatusToDosError, STATUS_FILE_IS_A_DIRECTORY, STATUS_NOT_A_DIRECTORY,
    STATUS_OBJECT_NAME_COLLISION, STATUS_OBJECT_NAME_NOT_FOUND, STATUS_OBJECT_PATH_NOT_FOUND,
    UNICODE_STRING,
};
use windows_sys::Win32::Storage::FileSystem::{
    BY_HANDLE_FILE_INFORMATION, CreateFileW, DELETE, FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_NORMAL,
    FILE_ATTRIBUTE_REPARSE_POINT, FILE_DISPOSITION_FLAG_DELETE,
    FILE_DISPOSITION_FLAG_POSIX_SEMANTICS, FILE_DISPOSITION_INFO, FILE_DISPOSITION_INFO_EX,
    FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT, FILE_GENERIC_READ,
    FILE_GENERIC_WRITE, FILE_RENAME_INFO, FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE,
    FILE_TRAVERSE, FILE_TYPE_DISK, FileDispositionInfo, FileDispositionInfoEx, FileRenameInfo,
    GetFileInformationByHandle, GetFileType, GetFinalPathNameByHandleW, OPEN_EXISTING, SYNCHRONIZE,
    SetFileInformationByHandle, VOLUME_NAME_DOS,
};
use windows_sys::Win32::System::IO::IO_STATUS_BLOCK;

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

#[derive(Debug)]
struct RootPin {
    final_path: PathBuf,
    handle: OwnedHandle,
    write_handle: Option<OwnedHandle>,
}

#[derive(Debug)]
pub(super) struct Roots {
    roots: Vec<RootPin>,
}

struct VerifiedEntry {
    handle: OwnedHandle,
    path: PathBuf,
    identity: FileIdentity,
}

struct VerifiedTarget {
    path: PathBuf,
    root_index: usize,
    relative_parts: Vec<OsString>,
}

trait CheckedExt<T> {
    fn checked(self, operation: &str) -> CoreResult<T>;
}

impl<T> CheckedExt<T> for std::io::Result<T> {
    fn checked(self, operation: &str) -> CoreResult<T> {
        self.map_err(|error| io_failure(operation, error))
    }
}

fn to_wide(path: &Path) -> Vec<u16> {
    path.as_os_str().encode_wide().chain(std::iter::once(0)).collect()
}

fn from_wide_char(value: &[u16]) -> OsString {
    OsString::from_wide(value)
}

fn last_error() -> std::io::Error {
    std::io::Error::last_os_error()
}

fn create_file(
    path: &Path,
    access: u32,
    disposition: u32,
    flags: u32,
) -> std::io::Result<OwnedHandle> {
    let wide = to_wide(path);
    let handle = unsafe {
        CreateFileW(
            wide.as_ptr(),
            access,
            FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
            std::ptr::null(),
            disposition,
            flags,
            std::ptr::null_mut(),
        )
    };
    if handle == INVALID_HANDLE_VALUE || handle.is_null() {
        return Err(last_error());
    }
    Ok(unsafe { OwnedHandle::from_raw_handle(handle as RawHandle) })
}

fn open_writable_root(path: &Path, flags: u32) -> std::io::Result<OwnedHandle> {
    match create_file(
        path,
        FILE_GENERIC_READ | FILE_GENERIC_WRITE | DELETE | FILE_TRAVERSE | SYNCHRONIZE,
        OPEN_EXISTING,
        flags,
    ) {
        Ok(handle) => Ok(handle),
        Err(_) => create_file(
            path,
            FILE_GENERIC_READ | FILE_GENERIC_WRITE | FILE_TRAVERSE | SYNCHRONIZE,
            OPEN_EXISTING,
            flags,
        ),
    }
}

fn nt_status_error(status: NTSTATUS, operation: &str) -> CoreError {
    let kind = match status {
        STATUS_OBJECT_NAME_COLLISION => ErrorKind::AlreadyExists,
        STATUS_OBJECT_NAME_NOT_FOUND | STATUS_OBJECT_PATH_NOT_FOUND => ErrorKind::NotFound,
        STATUS_FILE_IS_A_DIRECTORY | STATUS_NOT_A_DIRECTORY => ErrorKind::InvalidInput,
        _ => ErrorKind::Other,
    };
    let code = unsafe { RtlNtStatusToDosError(status) };
    io_failure(
        operation,
        std::io::Error::new(
            kind,
            format!("NTSTATUS 0x{status:08X} (Win32 {code})"),
        ),
    )
}

fn nt_create_relative(
    parent: &OwnedHandle,
    name: &OsStr,
    desired_access: u32,
    file_attributes: u32,
    share_access: u32,
    disposition: u32,
    options: u32,
    operation: &str,
) -> CoreResult<OwnedHandle> {
    let units: Vec<u16> = name.encode_wide().collect();
    if units.is_empty()
        || units
            .iter()
            .any(|unit| *unit == 0 || *unit == u16::from(b'\\') || *unit == u16::from(b'/'))
    {
        return Err(error(operation, "invalid relative entry name"));
    }
    let byte_len = units
        .len()
        .checked_mul(2)
        .ok_or_else(|| error(operation, "relative entry name is too long"))?;
    let byte_len = u16::try_from(byte_len)
        .map_err(|_| error(operation, "relative entry name is too long"))?;
    let unicode = UNICODE_STRING {
        Length: byte_len,
        MaximumLength: byte_len,
        Buffer: units.as_ptr() as *mut u16,
    };
    let attributes = OBJECT_ATTRIBUTES {
        Length: std::mem::size_of::<OBJECT_ATTRIBUTES>() as u32,
        RootDirectory: parent.as_raw_handle() as HANDLE,
        ObjectName: &unicode,
        Attributes: OBJ_CASE_INSENSITIVE | OBJ_DONT_REPARSE,
        SecurityDescriptor: std::ptr::null(),
        SecurityQualityOfService: std::ptr::null(),
    };
    let mut handle: HANDLE = std::ptr::null_mut();
    let mut io_status = IO_STATUS_BLOCK::default();
    let status = unsafe {
        NtCreateFile(
            &mut handle,
            desired_access,
            &attributes,
            &mut io_status,
            std::ptr::null(),
            file_attributes,
            share_access,
            disposition,
            options,
            std::ptr::null(),
            0,
        )
    };
    if status < 0 {
        return Err(nt_status_error(status, operation));
    }
    if handle.is_null() || handle == INVALID_HANDLE_VALUE {
        return Err(error(operation, "relative create returned no handle"));
    }
    Ok(unsafe { OwnedHandle::from_raw_handle(handle as RawHandle) })
}

fn final_path(handle: &OwnedHandle) -> std::io::Result<PathBuf> {
    let raw = handle.as_raw_handle() as HANDLE;
    let mut buffer = vec![0_u16; 512];
    loop {
        let len = unsafe {
            GetFinalPathNameByHandleW(raw, buffer.as_mut_ptr(), buffer.len() as u32, VOLUME_NAME_DOS)
        };
        if len == 0 {
            return Err(last_error());
        }
        if (len as usize) < buffer.len() {
            return Ok(PathBuf::from(from_wide_char(&buffer[..len as usize])));
        }
        buffer.resize(len as usize + 1, 0);
    }
}

fn handle_info(handle: &OwnedHandle) -> std::io::Result<BY_HANDLE_FILE_INFORMATION> {
    let mut info = BY_HANDLE_FILE_INFORMATION::default();
    let ok = unsafe {
        GetFileInformationByHandle(handle.as_raw_handle() as HANDLE, &mut info)
    };
    if ok == 0 {
        return Err(last_error());
    }
    Ok(info)
}

fn identity_of(info: &BY_HANDLE_FILE_INFORMATION) -> FileIdentity {
    let index = ((info.nFileIndexHigh as u64) << 32) | info.nFileIndexLow as u64;
    FileIdentity { volume: info.dwVolumeSerialNumber, index }
}

fn normalize_path_text(path: &Path) -> String {
    let mut text = path
        .as_os_str()
        .to_string_lossy()
        .replace('/', "\\")
        .to_ascii_lowercase();
    if let Some(rest) = text.strip_prefix("\\\\?\\unc\\") {
        text = format!("\\\\{rest}");
    } else if let Some(rest) = text.strip_prefix("\\\\?\\") {
        text = rest.to_string();
    }
    while text.ends_with('\\') && text.len() > 3 {
        text.pop();
    }
    text
}

fn same_path(left: &Path, right: &Path) -> bool {
    normalize_path_text(left) == normalize_path_text(right)
}

fn path_inside(child: &Path, root: &Path) -> bool {
    let child = normalize_path_text(child);
    let root = normalize_path_text(root);
    if root == "\\" {
        return child.starts_with('\\');
    }
    if root.ends_with('\\') {
        return child.starts_with(&root);
    }
    child == root
        || (child.starts_with(&root) && child.as_bytes().get(root.len()) == Some(&b'\\'))
}

fn validate_target(target: &Path) -> CoreResult<()> {
    if !target.is_absolute() {
        return Err(error("validate target", "target is not absolute"));
    }
    let mut has_name = false;
    for component in target.components() {
        match component {
            Component::Prefix(_) | Component::RootDir => {}
            Component::CurDir => {
                return Err(error("validate target", "target contains dot components"));
            }
            Component::Normal(_) => has_name = true,
            Component::ParentDir => {
                return Err(error("validate target", "target contains parent traversal"));
            }
        }
    }
    if !has_name || target.file_name().is_none() {
        return Err(error("validate target", "target has no file name"));
    }
    Ok(())
}

fn component_key(component: Component<'_>) -> String {
    let mut text = component
        .as_os_str()
        .to_string_lossy()
        .replace('/', "\\")
        .to_ascii_lowercase();
    if let Some(rest) = text.strip_prefix("\\\\?\\unc\\") {
        text = format!("\\\\{rest}");
    } else if let Some(rest) = text.strip_prefix("\\\\?\\") {
        text = rest.to_string();
    }
    text
}

fn relative_under_root(target: &Path, root: &Path) -> CoreResult<PathBuf> {
    let target_parts: Vec<(String, OsString)> = target
        .components()
        .map(|component| {
            (
                component_key(component),
                component.as_os_str().to_os_string(),
            )
        })
        .collect();
    let root_parts: Vec<String> = root
        .components()
        .map(|component| component_key(component))
        .collect();
    if target_parts.len() <= root_parts.len()
        || !target_parts
            .iter()
            .zip(root_parts.iter())
            .all(|((key, _), root_key)| key == root_key)
    {
        return Err(error(
            "validate containment",
            "target is outside a required containment root",
        ));
    }
    let mut relative = PathBuf::new();
    for (_, component) in target_parts.iter().skip(root_parts.len()) {
        relative.push(component);
    }
    if relative.as_os_str().is_empty() {
        return Err(error("validate containment", "target has no file name"));
    }
    Ok(relative)
}

fn read_handle(handle: &OwnedHandle) -> CoreResult<Vec<u8>> {
    let clone = handle.try_clone().checked("clone checked file handle")?;
    let raw = clone.into_raw_handle();
    let mut file = unsafe { std::fs::File::from_raw_handle(raw) };
    let mut bytes = Vec::new();
    use std::io::Read;
    file.read_to_end(&mut bytes).checked("read checked file")?;
    Ok(bytes)
}

fn read_handle_up_to_cancellable(
    handle: &OwnedHandle,
    limit: usize,
    cancelled: &dyn Fn() -> bool,
) -> CoreResult<Vec<u8>> {
    let clone = handle.try_clone().checked("clone checked file handle")?;
    let raw = clone.into_raw_handle();
    let mut file = unsafe { std::fs::File::from_raw_handle(raw) };
    let mut bytes = Vec::new();
    let mut buffer = [0_u8; 64 * 1024];
    use std::io::Read;
    while bytes.len() < limit {
        if cancelled() {
            return Err(CoreError::Cancelled);
        }
        let want = (limit - bytes.len()).min(buffer.len());
        match file.read(&mut buffer[..want]) {
            Ok(0) => break,
            Ok(read) => bytes.extend_from_slice(&buffer[..read]),
            Err(error) if error.kind() == ErrorKind::Interrupted => {}
            Err(error) => return Err(io_failure("read checked file", error)),
        }
    }
    Ok(bytes)
}

fn read_handle_cancellable(
    handle: &OwnedHandle,
    cancelled: &dyn Fn() -> bool,
) -> CoreResult<Vec<u8>> {
    read_handle_up_to_cancellable(handle, usize::MAX, cancelled)
}

fn write_handle(handle: &OwnedHandle, contents: &[u8]) -> CoreResult<()> {
    let clone = handle.try_clone().checked("clone checked file handle")?;
    let raw = clone.into_raw_handle();
    let mut file = unsafe { std::fs::File::from_raw_handle(raw) };
    use std::io::Write;
    file.write_all(contents).checked("write checked file")?;
    file.flush().checked("flush checked file")?;
    Ok(())
}

fn rename_handle(
    handle: &OwnedHandle,
    parent: &OwnedHandle,
    name: &OsStr,
    replace: bool,
) -> CoreResult<()> {
    let units: Vec<u16> = name.encode_wide().collect();
    if units.is_empty() {
        return Err(error("rename checked file", "empty file name"));
    }
    let byte_len = units.len() * 2;
    let struct_size = std::mem::size_of::<FILE_RENAME_INFO>();
    let info_size = struct_size + byte_len.saturating_sub(2);
    let words = info_size.div_ceil(8);
    let mut storage = vec![0_u64; words];
    let bytes = storage.as_mut_ptr() as *mut u8;
    unsafe {
        let info = bytes as *mut FILE_RENAME_INFO;
        std::ptr::write(info, FILE_RENAME_INFO::default());
        (*info).Anonymous.ReplaceIfExists = replace;
        (*info).RootDirectory = parent.as_raw_handle() as HANDLE;
        (*info).FileNameLength = byte_len as u32;
        std::ptr::copy_nonoverlapping(
            units.as_ptr(),
            (*info).FileName.as_mut_ptr(),
            units.len(),
        );
    }
    let ok = unsafe {
        SetFileInformationByHandle(
            handle.as_raw_handle() as HANDLE,
            FileRenameInfo,
            bytes as *const core::ffi::c_void,
            info_size as u32,
        )
    };
    if ok == 0 {
        return Err(io_failure("rename checked file", last_error()));
    }
    Ok(())
}

fn mark_deleted(handle: &OwnedHandle) -> CoreResult<()> {
    let info = FILE_DISPOSITION_INFO_EX {
        Flags: FILE_DISPOSITION_FLAG_DELETE | FILE_DISPOSITION_FLAG_POSIX_SEMANTICS,
    };
    let ok = unsafe {
        SetFileInformationByHandle(
            handle.as_raw_handle() as HANDLE,
            FileDispositionInfoEx,
            &info as *const _ as *const core::ffi::c_void,
            std::mem::size_of::<FILE_DISPOSITION_INFO_EX>() as u32,
        )
    };
    if ok != 0 {
        return Ok(());
    }
    let basic = FILE_DISPOSITION_INFO { DeleteFile: true };
    let ok = unsafe {
        SetFileInformationByHandle(
            handle.as_raw_handle() as HANDLE,
            FileDispositionInfo,
            &basic as *const _ as *const core::ffi::c_void,
            std::mem::size_of::<FILE_DISPOSITION_INFO>() as u32,
        )
    };
    if ok == 0 {
        return Err(io_failure("delete checked file", last_error()));
    }
    Ok(())
}

fn create_temporary(parent: &OwnedHandle) -> CoreResult<(OsString, OwnedHandle)> {
    let options = FILE_NON_DIRECTORY_FILE
        | FILE_SYNCHRONOUS_IO_NONALERT
        | FILE_OPEN_REPARSE_POINT;
    for attempt in 0..32_u32 {
        let sequence = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let name = format!(".rcode-checked-{}-{sequence}.tmp", std::process::id());
        match nt_create_relative(
            parent,
            OsStr::new(&name),
            FILE_GENERIC_READ | FILE_GENERIC_WRITE | DELETE | SYNCHRONIZE,
            FILE_ATTRIBUTE_NORMAL,
            FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
            FILE_CREATE,
            options,
            "create temporary file",
        ) {
            Ok(handle) => return Ok((OsString::from(name), handle)),
            Err(error)
                if matches!(&error, CoreError::Io(io) if io.kind() == ErrorKind::AlreadyExists)
                    && attempt < 31 =>
            {
                continue;
            }
            Err(error) => return Err(error),
        }
    }
    Err(error("create temporary file", "temporary file attempts exhausted"))
}

fn is_not_found(core_error: &CoreError) -> bool {
    matches!(core_error, CoreError::Io(error) if error.kind() == ErrorKind::NotFound)
}

impl Roots {
    pub(super) fn new(
        within: Option<&[PathBuf]>,
        ceilings: &[PathBuf],
    ) -> CoreResult<Self> {
        let requested = requested_roots(within, ceilings)?;
        let mut roots: Vec<RootPin> = Vec::new();
        for requested_root in requested {
            let canonical = std::fs::canonicalize(&requested_root)
                .checked("resolve containment root")?;
            if !canonical.is_absolute() {
                return Err(error("validate roots", "canonical containment root is not absolute"));
            }
            if roots.iter().any(|existing| same_path(&existing.final_path, &canonical)) {
                continue;
            }
            let handle = create_file(
                &canonical,
                FILE_GENERIC_READ | FILE_TRAVERSE | SYNCHRONIZE,
                OPEN_EXISTING,
                FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT,
            )
            .checked("open containment root")?;
            let info = handle_info(&handle).checked("inspect containment root")?;
            if info.dwFileAttributes & FILE_ATTRIBUTE_DIRECTORY == 0
                || info.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT != 0
            {
                return Err(error("validate roots", "containment root is not a directory"));
            }
            if unsafe { GetFileType(handle.as_raw_handle() as HANDLE) } != FILE_TYPE_DISK {
                return Err(error("validate roots", "containment root is not on a disk"));
            }
            let read_identity = identity_of(&info);
            let root_final = final_path(&handle).checked("resolve containment root handle")?;
            let write_handle = match open_writable_root(
                &canonical,
                FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT,
            ) {
                Ok(write_handle) => {
                    let write_info = handle_info(&write_handle)
                        .checked("inspect containment root writable handle")?;
                    if write_info.dwFileAttributes & FILE_ATTRIBUTE_DIRECTORY == 0
                        || write_info.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT != 0
                        || identity_of(&write_info) != read_identity
                    {
                        return Err(error(
                            "validate roots",
                            "containment root changed during resolution",
                        ));
                    }
                    if unsafe { GetFileType(write_handle.as_raw_handle() as HANDLE) }
                        != FILE_TYPE_DISK
                    {
                        return Err(error(
                            "validate roots",
                            "containment root writable handle is not on a disk",
                        ));
                    }
                    let write_final =
                        final_path(&write_handle).checked("resolve containment root handle")?;
                    if !same_path(&write_final, &root_final) {
                        return Err(error(
                            "validate roots",
                            "containment root changed during resolution",
                        ));
                    }
                    Some(write_handle)
                }
                Err(_) => None,
            };
            roots.push(RootPin { final_path: root_final, handle, write_handle });
        }
        Ok(Self { roots })
    }

    fn verify_inside_roots(&self, path: &Path) -> CoreResult<()> {
        for root in &self.roots {
            if !path_inside(path, &root.final_path) {
                return Err(error(
                    "verify containment",
                    "opened handle is outside a required containment root",
                ));
            }
        }
        Ok(())
    }

    fn verify_root_pins(&self) -> CoreResult<()> {
        for root in &self.roots {
            let info = handle_info(&root.handle).checked("inspect containment root handle")?;
            if info.dwFileAttributes & FILE_ATTRIBUTE_DIRECTORY == 0
                || info.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT != 0
            {
                return Err(error("verify containment", "containment root handle changed"));
            }
            if unsafe { GetFileType(root.handle.as_raw_handle() as HANDLE) } != FILE_TYPE_DISK {
                return Err(error("verify containment", "containment root is not on a disk"));
            }
            let current = final_path(&root.handle).checked("resolve containment root handle")?;
            if !same_path(&current, &root.final_path) {
                return Err(error(
                    "verify containment",
                    "containment root changed during resolution",
                ));
            }
            if let Some(write_handle) = &root.write_handle {
                let write_current =
                    final_path(write_handle).checked("resolve containment root handle")?;
                if !same_path(&write_current, &root.final_path) {
                    return Err(error(
                        "verify containment",
                        "containment root changed during resolution",
                    ));
                }
            }
        }
        Ok(())
    }

    fn verify_directory_handle(
        &self,
        handle: &OwnedHandle,
    ) -> CoreResult<(PathBuf, FileIdentity)> {
        let info = handle_info(handle).checked("inspect directory handle")?;
        if info.dwFileAttributes & FILE_ATTRIBUTE_DIRECTORY == 0
            || info.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT != 0
        {
            return Err(error("verify directory", "parent is not a regular directory"));
        }
        if unsafe { GetFileType(handle.as_raw_handle() as HANDLE) } != FILE_TYPE_DISK {
            return Err(error("verify directory", "parent is not on a disk"));
        }
        let path = final_path(handle).checked("resolve directory handle")?;
        self.verify_inside_roots(&path)?;
        Ok((path, identity_of(&info)))
    }

    fn verify_regular_handle(
        &self,
        handle: &OwnedHandle,
        parent_final: Option<&Path>,
    ) -> CoreResult<(PathBuf, FileIdentity)> {
        let info = handle_info(handle).checked("inspect file handle")?;
        if info.dwFileAttributes & FILE_ATTRIBUTE_DIRECTORY != 0
            || info.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT != 0
        {
            return Err(error("verify file", "target is not a regular file"));
        }
        if unsafe { GetFileType(handle.as_raw_handle() as HANDLE) } != FILE_TYPE_DISK {
            return Err(error("verify file", "target is not a regular disk file"));
        }
        let path = final_path(handle).checked("resolve file handle")?;
        self.verify_inside_roots(&path)?;
        if let Some(parent_final) = parent_final {
            let parent = path
                .parent()
                .ok_or_else(|| error("verify file", "target has no parent directory"))?;
            if !same_path(parent, parent_final) {
                return Err(error(
                    "verify file",
                    "opened file is not inside the checked parent directory",
                ));
            }
        }
        Ok((path, identity_of(&info)))
    }

    fn verified_target(&self, target: &Path) -> CoreResult<VerifiedTarget> {
        validate_target(target)?;
        self.verify_root_pins()?;
        let mut chosen: Option<(usize, usize, PathBuf, Vec<OsString>)> = None;
        for (index, root) in self.roots.iter().enumerate() {
            let relative = relative_under_root(target, &root.final_path)?;
            let mut relative_parts = Vec::new();
            for component in relative.components() {
                match component {
                    Component::Normal(part) => relative_parts.push(part.to_os_string()),
                    _ => {
                        return Err(error(
                            "validate containment",
                            "target has invalid relative components",
                        ));
                    }
                }
            }
            if relative_parts.is_empty() {
                return Err(error("validate containment", "target has no file name"));
            }
            let count = root.final_path.components().count();
            let choose = match &chosen {
                None => true,
                Some((best, _, _, _)) => count > *best,
            };
            if choose {
                chosen = Some((count, index, relative, relative_parts));
            }
        }
        let Some((_, root_index, relative, relative_parts)) = chosen else {
            return Err(error("validate containment", "no containment root is available"));
        };
        let path = self.roots[root_index].final_path.join(relative);
        Ok(VerifiedTarget { path, root_index, relative_parts })
    }

    fn open_parent(
        &self,
        verified: &VerifiedTarget,
        create_parents: bool,
        mutate: bool,
    ) -> CoreResult<(OwnedHandle, PathBuf, OsString)> {
        let Some(name) = verified.relative_parts.last().cloned() else {
            return Err(error("validate target", "target has no file name"));
        };
        self.verify_root_pins()?;
        let root = &self.roots[verified.root_index];
        let start = if mutate {
            root.write_handle.as_ref().unwrap_or(&root.handle)
        } else {
            &root.handle
        };
        let mut current = start.try_clone().checked("clone containment root handle")?;
        let mut current_final = root.final_path.clone();
        let access = if mutate {
            FILE_GENERIC_READ | FILE_GENERIC_WRITE | FILE_TRAVERSE | SYNCHRONIZE
        } else {
            FILE_GENERIC_READ | FILE_TRAVERSE | SYNCHRONIZE
        };
        let disposition = if create_parents { FILE_OPEN_IF } else { FILE_OPEN };
        let options =
            FILE_DIRECTORY_FILE | FILE_SYNCHRONOUS_IO_NONALERT | FILE_OPEN_REPARSE_POINT;
        let parent_parts = &verified.relative_parts[..verified.relative_parts.len() - 1];
        if create_parents {
            // Validate every existing parent component before any directory creation.
            let mut check = root.handle.try_clone().checked("clone containment root handle")?;
            let mut check_final = root.final_path.clone();
            let check_access = FILE_GENERIC_READ | FILE_TRAVERSE | SYNCHRONIZE;
            for part in parent_parts {
                let expected = check_final.join(part);
                match nt_create_relative(
                    &check,
                    part.as_os_str(),
                    check_access,
                    FILE_ATTRIBUTE_DIRECTORY,
                    FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
                    FILE_OPEN,
                    options,
                    "validate parent directory",
                ) {
                    Ok(child) => {
                        let (child_final, _) = self.verify_directory_handle(&child)?;
                        if !same_path(&child_final, &expected) {
                            return Err(error(
                                "prepare parent directory",
                                "parent path changed during resolution",
                            ));
                        }
                        check = child;
                        check_final = child_final;
                    }
                    Err(error) if is_not_found(&error) => break,
                    Err(error) => return Err(error),
                }
            }
        }
        for (position, part) in parent_parts.iter().enumerate() {
            let expected = current_final.join(part);
            let child_access = if mutate && position + 1 == parent_parts.len() {
                access | DELETE
            } else {
                access
            };
            let child = nt_create_relative(
                &current,
                part.as_os_str(),
                child_access,
                FILE_ATTRIBUTE_DIRECTORY,
                FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
                disposition,
                options,
                "prepare parent directory",
            )?;
            let (child_final, _) = self.verify_directory_handle(&child)?;
            if !same_path(&child_final, &expected) {
                return Err(error(
                    "prepare parent directory",
                    "parent path changed during resolution",
                ));
            }
            current = child;
            current_final = child_final;
        }
        let parent_path = verified
            .path
            .parent()
            .ok_or_else(|| error("validate target", "target has no parent directory"))?;
        if !same_path(&current_final, parent_path) {
            return Err(error(
                "prepare parent directory",
                "parent path changed during resolution",
            ));
        }
        self.verify_root_pins()?;
        Ok((current, current_final, name))
    }

    fn open_entry_existing(
        &self,
        parent: &OwnedHandle,
        name: &OsStr,
        access: u32,
    ) -> CoreResult<Option<OwnedHandle>> {
        let options =
            FILE_NON_DIRECTORY_FILE | FILE_SYNCHRONOUS_IO_NONALERT | FILE_OPEN_REPARSE_POINT;
        match nt_create_relative(
            parent,
            name,
            access | SYNCHRONIZE,
            FILE_ATTRIBUTE_NORMAL,
            FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
            FILE_OPEN,
            options,
            "open checked file",
        ) {
            Ok(handle) => Ok(Some(handle)),
            Err(error) if is_not_found(&error) => Ok(None),
            Err(error) => Err(error),
        }
    }

    fn open_regular_verified(
        &self,
        target: &Path,
        expected: Option<&FileIdentity>,
    ) -> CoreResult<Option<(OwnedHandle, CheckedTarget)>> {
        let verified = self.verified_target(target)?;
        let (parent, parent_final, name) = match self.open_parent(&verified, false, false) {
            Ok(value) => value,
            Err(error) if is_not_found(&error) => {
                if expected.is_some() {
                    return Err(conflict("read file", "target no longer exists"));
                }
                return Ok(None);
            }
            Err(error) => return Err(error),
        };
        let Some(handle) = self.open_entry_existing(&parent, &name, FILE_GENERIC_READ)? else {
            if expected.is_some() {
                return Err(conflict("read file", "target no longer exists"));
            }
            return Ok(None);
        };
        let (path, identity) = self.verify_regular_handle(&handle, Some(&parent_final))?;
        if !same_path(&path, &verified.path) {
            return Err(error("read file", "opened target path changed during resolution"));
        }
        self.verify_root_pins()?;
        if let Some(expected) = expected {
            if &identity != expected {
                return Err(conflict(
                    "read file",
                    "target identity does not match authorized identity",
                ));
            }
        }
        Ok(Some((handle, CheckedTarget { path, identity })))
    }

    fn verify_entry(
        &self,
        handle: Option<OwnedHandle>,
        parent_final: &Path,
        expectation: &PreimageExpectation,
    ) -> CoreResult<Option<VerifiedEntry>> {
        let Some(handle) = handle else {
            return match expectation {
                PreimageExpectation::Any | PreimageExpectation::Missing => Ok(None),
                PreimageExpectation::Matches { .. } => {
                    Err(conflict("verify file", "target no longer exists"))
                }
            };
        };
        let (path, identity) = self.verify_regular_handle(&handle, Some(parent_final))?;
        match expectation {
            PreimageExpectation::Any => {
                Ok(Some(VerifiedEntry { handle, path, identity }))
            }
            PreimageExpectation::Missing => {
                Err(conflict("verify file", "target appeared before commit"))
            }
            PreimageExpectation::Matches { identity: expected, bytes } => {
                if &identity != expected {
                    return Err(conflict("verify file", "target changed before commit"));
                }
                let current = read_handle(&handle)?;
                if current.as_slice() != bytes.as_slice() {
                    return Err(conflict("verify file", "target content changed before commit"));
                }
                Ok(Some(VerifiedEntry { handle, path, identity }))
            }
        }
    }

    pub(super) fn identity(&self, target: &Path) -> CoreResult<Option<CheckedTarget>> {
        Ok(self.open_regular_verified(target, None)?.map(|(handle, target)| {
            drop(handle);
            target
        }))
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
        let Some((handle, target)) = self.open_regular_verified(target, expected)? else {
            return Err(io_failure(
                "open regular file",
                std::io::Error::new(ErrorKind::NotFound, "checked disk target was not found"),
            ));
        };
        if cancelled() {
            return Err(CoreError::Cancelled);
        }
        let limit = max_bytes.saturating_add(1);
        let mut bytes = read_handle_up_to_cancellable(&handle, limit, cancelled)?;
        let exceeded = bytes.len() > max_bytes;
        if exceeded {
            bytes.truncate(max_bytes);
        }
        Ok(BoundedRead { target, bytes, exceeded })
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
        let Some((handle, target)) = self.open_regular_verified(target, expected)? else {
            return Err(io_failure(
                "open regular file",
                std::io::Error::new(ErrorKind::NotFound, "checked disk target was not found"),
            ));
        };
        if cancelled() {
            return Err(CoreError::Cancelled);
        }
        let bytes = read_handle_cancellable(&handle, cancelled)?;
        Ok(CheckedRead { target, bytes })
    }

    pub(super) fn write(
        &self,
        target: &Path,
        contents: &[u8],
        create_parents: bool,
        expectation: PreimageExpectation,
    ) -> CoreResult<CheckedTarget> {
        let verified_target = self.verified_target(target)?;
        let (parent_handle, parent_final, name) =
            if create_parents && matches!(expectation, PreimageExpectation::Matches { .. }) {
                match self.open_parent(&verified_target, false, true) {
                    Ok(value) => value,
                    Err(error) if is_not_found(&error) => {
                        return Err(conflict("write file", "target parent no longer exists"));
                    }
                    Err(error) => return Err(error),
                }
            } else {
                self.open_parent(&verified_target, create_parents, true)?
            };
        let existing = self.open_entry_existing(&parent_handle, &name, FILE_GENERIC_READ)?;
        let verified = self.verify_entry(existing, &parent_final, &expectation)?;
        if let Some(entry) = &verified {
            if !same_path(&entry.path, &verified_target.path) {
                return Err(error("write file", "verified target path changed during resolution"));
            }
        }
        drop(verified);

        let (temporary_name, temporary) = create_temporary(&parent_handle)?;
        let temporary_path = parent_final.join(&temporary_name);
        self.verify_inside_roots(&temporary_path)?;
        let verified_temporary = self.verify_regular_handle(&temporary, Some(&parent_final));
        match verified_temporary {
            Ok((path, _)) if same_path(&path, &temporary_path) => {}
            Ok(_) => {
                let _ = mark_deleted(&temporary);
                drop(temporary);
                return Err(error(
                    "create temporary file",
                    "created temporary path does not match verified parent",
                ));
            }
            Err(error) => {
                let _ = mark_deleted(&temporary);
                drop(temporary);
                return Err(error);
            }
        }
        if let Err(error) = self.verify_root_pins() {
            let _ = mark_deleted(&temporary);
            drop(temporary);
            return Err(error);
        }
        if let Err(error) = write_handle(&temporary, contents) {
            let _ = mark_deleted(&temporary);
            drop(temporary);
            return Err(error);
        }
        let commit = match self.open_entry_existing(&parent_handle, &name, FILE_GENERIC_READ) {
            Ok(existing) => match self.verify_entry(existing, &parent_final, &expectation) {
                Ok(commit) => commit,
                Err(error) => {
                    let _ = mark_deleted(&temporary);
                    drop(temporary);
                    return Err(error);
                }
            },
            Err(error) => {
                let _ = mark_deleted(&temporary);
                drop(temporary);
                return Err(error);
            }
        };
        if let Some(entry) = &commit {
            if !same_path(&entry.path, &verified_target.path) {
                let _ = mark_deleted(&temporary);
                drop(temporary);
                return Err(error("write file", "target path changed before commit"));
            }
        }
        let commit_identity = commit.as_ref().map(|entry| entry.identity.clone());
        drop(commit);
        let replace = commit_identity.is_some();
        if let Err(error) = self.verify_root_pins() {
            let _ = mark_deleted(&temporary);
            drop(temporary);
            return Err(error);
        }
        if let Err(error) = rename_handle(&temporary, &parent_handle, &name, replace) {
            let _ = mark_deleted(&temporary);
            drop(temporary);
            return Err(error);
        }
        let (path, identity) = self.verify_regular_handle(&temporary, Some(&parent_final))?;
        if !same_path(&path, &verified_target.path) {
            return Err(error("write file", "renamed target does not match requested file name"));
        }
        Ok(CheckedTarget { path, identity })
    }

    pub(super) fn delete(
        &self,
        target: &Path,
        expectation: PreimageExpectation,
    ) -> CoreResult<()> {
        let verified_target = self.verified_target(target)?;
        let (parent_handle, parent_final, name) =
            self.open_parent(&verified_target, false, true)?;
        if matches!(expectation, PreimageExpectation::Missing) {
            return Err(error("delete file", "delete requires an existing target"));
        }
        let Some(handle) =
            self.open_entry_existing(&parent_handle, &name, FILE_GENERIC_READ | DELETE)?
        else {
            return Err(error("delete file", "target is missing"));
        };
        let verified = self.verify_entry(Some(handle), &parent_final, &expectation)?;
        let Some(entry) = verified else {
            return Err(error("delete file", "target is missing"));
        };
        if !same_path(&entry.path, &verified_target.path) {
            return Err(error("delete file", "target path changed during resolution"));
        }
        let current_handle =
            match self.open_entry_existing(&parent_handle, &name, FILE_GENERIC_READ)? {
                Some(handle) => handle,
                None => {
                    return Err(conflict("delete file", "target no longer exists"));
                }
            };
        let Some(current_entry) =
            self.verify_entry(Some(current_handle), &parent_final, &expectation)?
        else {
            return Err(conflict("delete file", "target no longer exists"));
        };
        if current_entry.identity != entry.identity
            || !same_path(&current_entry.path, &verified_target.path)
        {
            return Err(conflict("delete file", "target changed before delete"));
        }
        drop(current_entry);
        self.verify_root_pins()?;
        mark_deleted(&entry.handle)?;
        drop(entry.handle);
        Ok(())
    }
}

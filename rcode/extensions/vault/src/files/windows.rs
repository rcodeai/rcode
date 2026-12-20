use std::fs::File;
use std::path::Path;

use rcode_vault_contract::VaultError;
use zeroize::Zeroizing;

pub(crate) struct Directory {
    store: win::OpenedTarget,
    key: win::OpenedTarget,
    current_sid: Vec<u8>,
    database_identity: std::sync::Mutex<Option<win::Identity>>,
}

impl Directory {
    pub(crate) fn open_paths(store_path: &Path, key_path: &Path) -> Result<Self, VaultError> {
        let current_sid = win::current_user_sid()?;
        let (store, key) = win::open_targets(store_path, key_path, &current_sid)?;
        Ok(Self {
            store,
            key,
            current_sid,
            database_identity: std::sync::Mutex::new(None),
        })
    }

    #[cfg(test)]
    pub(crate) fn open(home: &Path) -> Result<Self, VaultError> {
        let local = home.join(".rcode").join("local");
        Self::open_paths(&local.join("vault.db"), &local.join("vault.key"))
    }

    pub(crate) fn database(&self) -> Result<(File, bool), VaultError> {
        *self
            .database_identity
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = None;
        let (file, fresh) = win::open_private_file(
            &self.store.path,
            &self.store.parent_path,
            &self.store.parent,
            &self.current_sid,
            true,
        )?;
        let len = file.metadata().map_err(win::io_error)?.len();
        if !fresh && len == 0 {
            return Err(VaultError::Corrupt);
        }
        if fresh {
            file.sync_all().map_err(win::io_error)?;
            self.sync()?;
            win::verify_named_file(
                &self.store.path,
                &self.store.parent_path,
                &self.store.parent,
                &file,
                &self.current_sid,
            )?;
        }
        let identity = win::identity(&file)?;
        *self
            .database_identity
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(identity);
        Ok((file, fresh))
    }

    pub(crate) fn verify_database_identity(&self) -> Result<(), VaultError> {
        let expected = {
            let guard = self
                .database_identity
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            match *guard {
                Some(identity) => identity,
                None => return Err(VaultError::UnsafeStorage),
            }
        };
        win::verify_database_identity(
            &self.store.path,
            &self.store.parent_path,
            &self.store.parent,
            &self.current_sid,
            expected,
        )
    }

    pub(crate) fn sync(&self) -> Result<(), VaultError> {
        self.verify_store_parent()?;
        win::sync_directory(&self.store.parent)?;
        self.verify_store_parent()
    }

    pub(crate) fn sync_key(&self) -> Result<(), VaultError> {
        self.verify_key_parent()?;
        win::sync_directory(&self.key.parent)?;
        self.verify_key_parent()
    }

    pub(crate) fn database_absent(&self) -> Result<bool, VaultError> {
        self.verify_store_parent()?;
        let absent = win::path_absent(
            &self.store.path,
            &self.store.parent_path,
            &self.store.parent,
            &self.current_sid,
        )?;
        self.verify_store_parent()?;
        Ok(absent)
    }

    pub(crate) fn ensure_key_absent(&self) -> Result<(), VaultError> {
        self.verify_key_parent()?;
        if !win::path_absent(
            &self.key.path,
            &self.key.parent_path,
            &self.key.parent,
            &self.current_sid,
        )? {
            return Err(VaultError::UnsafeStorage);
        }
        self.verify_key_parent()
    }

    pub(crate) fn create_key(&self, key: &[u8; 32]) -> Result<(), VaultError> {
        self.verify_key_parent()?;
        win::create_key(
            &self.key.path,
            &self.key.parent_path,
            &self.key.parent,
            &self.current_sid,
            key,
        )?;
        self.verify_key_parent()
    }

    pub(crate) fn read_key(&self) -> Result<Zeroizing<[u8; 32]>, VaultError> {
        match self.read_key_optional()? {
            Some(key) => Ok(key),
            None => Err(VaultError::Corrupt),
        }
    }

    pub(crate) fn read_key_optional(&self) -> Result<Option<Zeroizing<[u8; 32]>>, VaultError> {
        self.verify_key_parent()?;
        let key = win::read_key_optional(
            &self.key.path,
            &self.key.parent_path,
            &self.key.parent,
            &self.current_sid,
        )?;
        self.verify_key_parent()?;
        Ok(key)
    }

    pub(crate) fn delete_key_if_matches(&self, expected: &[u8; 32]) -> Result<(), VaultError> {
        self.verify_key_parent()?;
        win::delete_key_if_matches(
            &self.key.path,
            &self.key.parent_path,
            &self.key.parent,
            &self.current_sid,
            expected,
        )?;
        self.verify_key_parent()
    }

    fn verify_store_parent(&self) -> Result<(), VaultError> {
        win::verify_directory_path(&self.store.parent_path, &self.store.parent, &self.current_sid)
    }

    fn verify_key_parent(&self) -> Result<(), VaultError> {
        win::verify_directory_path(&self.key.parent_path, &self.key.parent, &self.current_sid)
    }
}

mod win {
    use std::ffi::{c_void, OsStr, OsString};
    use std::fs::File;
    use std::io::{self, Read, Write};
    use std::mem::{size_of, zeroed};
    use std::os::windows::ffi::OsStrExt;
    use std::os::windows::io::{AsRawHandle, FromRawHandle, RawHandle};
    use std::path::{Component, Path, PathBuf, Prefix};
    use std::ptr::{copy_nonoverlapping, null, null_mut};

    use rcode_vault_contract::VaultError;
    use windows_sys::Win32::Foundation::{
        CloseHandle, GetLastError, LocalFree, ERROR_ACCESS_DENIED, ERROR_ALREADY_EXISTS,
        ERROR_FILE_EXISTS, ERROR_FILE_NOT_FOUND, ERROR_LOCK_VIOLATION, ERROR_PATH_NOT_FOUND,
        ERROR_SHARING_VIOLATION, GENERIC_ALL, GENERIC_READ, GENERIC_WRITE, HANDLE,
        INVALID_HANDLE_VALUE,
    };
    use windows_sys::Win32::Security::Authorization::{
        ConvertSidToStringSidW, ConvertStringSecurityDescriptorToSecurityDescriptorW,
        GetSecurityInfo, SE_FILE_OBJECT,
    };
    use windows_sys::Win32::Security::{
        AclSizeInformation, EqualSid, GetAclInformation, GetAce, GetSecurityDescriptorControl,
        GetTokenInformation, IsWellKnownSid, ACCESS_ALLOWED_ACE, ACE_HEADER,
        DACL_SECURITY_INFORMATION, INHERIT_ONLY_ACE, OWNER_SECURITY_INFORMATION,
        SECURITY_ATTRIBUTES, SECURITY_DESCRIPTOR_CONTROL, TOKEN_QUERY, TOKEN_USER, TokenUser,
        WinBuiltinAdministratorsSid, WinLocalSystemSid, ACL_SIZE_INFORMATION,
        SE_DACL_PROTECTED,
    };
    use windows_sys::Win32::Storage::FileSystem::{
        CreateDirectoryW, CreateFileW, FileDispositionInfo, FlushFileBuffers,
        GetFileInformationByHandle, GetVolumeInformationByHandleW, MoveFileExW,
        SetFileInformationByHandle, BY_HANDLE_FILE_INFORMATION, CREATE_NEW, DELETE, FILE_ALL_ACCESS,
        FILE_APPEND_DATA, FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_NORMAL,
        FILE_ATTRIBUTE_REPARSE_POINT, FILE_DELETE_CHILD, FILE_DISPOSITION_INFO,
        FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT, FILE_FLAG_WRITE_THROUGH,
        FILE_READ_ATTRIBUTES, FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE, FILE_TYPE_DISK,
        FILE_WRITE_ATTRIBUTES, FILE_WRITE_DATA, FILE_WRITE_EA, MOVEFILE_WRITE_THROUGH,
        OPEN_EXISTING, READ_CONTROL, WRITE_DAC, WRITE_OWNER,
    };
    use windows_sys::Win32::System::SystemServices::{
        ACCESS_ALLOWED_ACE_TYPE, ACCESS_DENIED_ACE_TYPE,
    };
    use windows_sys::Win32::System::Threading::{GetCurrentProcess, OpenProcessToken};

    use zeroize::Zeroizing;

    const SDDL_REVISION_1: u32 = 1;
    const TRUSTED_INSTALLER_SID: &str = "S-1-5-80-956008885-3418522649-1831038044-1853292631-2271478464";
    const KEY_SIZE: usize = 32;
    const MAX_COMPONENT_UNITS: usize = 255;
    const TEMP_KEY_ATTEMPTS: usize = 16;

    struct OwnedHandle(HANDLE);

    impl Drop for OwnedHandle {
        fn drop(&mut self) {
            if !self.0.is_null() && self.0 != INVALID_HANDLE_VALUE {
                unsafe { CloseHandle(self.0) };
            }
        }
    }

    struct LocalAllocation(*mut c_void);

    impl Drop for LocalAllocation {
        fn drop(&mut self) {
            if !self.0.is_null() {
                unsafe { LocalFree(self.0) };
            }
        }
    }

    struct SecurityDescriptor(*mut c_void);

    impl Drop for SecurityDescriptor {
        fn drop(&mut self) {
            if !self.0.is_null() {
                unsafe { LocalFree(self.0) };
            }
        }
    }

    struct SecurityInfo {
        owner: *mut c_void,
        dacl: *mut windows_sys::Win32::Security::ACL,
        _descriptor: SecurityDescriptor,
        control: SECURITY_DESCRIPTOR_CONTROL,
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    pub(super) struct Identity {
        volume: u32,
        index_high: u32,
        index_low: u32,
    }

    pub(super) struct OpenedTarget {
        pub(super) path: PathBuf,
        pub(super) parent_path: PathBuf,
        pub(super) parent: File,
    }

    struct OpenedParent {
        path: PathBuf,
        handle: File,
    }

    struct ParsedTarget {
        root: PathBuf,
        drive: u8,
        components: Vec<OsString>,
        canonical: Vec<String>,
    }

    impl ParsedTarget {
        fn parent_components(&self) -> &[OsString] {
            let len = self.components.len().saturating_sub(1);
            &self.components[..len]
        }

        fn parent_path(&self) -> PathBuf {
            let mut path = self.root.clone();
            for component in self.parent_components() {
                path.push(component);
            }
            path
        }

        fn full_path(&self) -> PathBuf {
            let mut path = self.parent_path();
            if let Some(leaf) = self.components.last() {
                path.push(leaf);
            }
            path
        }

        fn leaf(&self) -> &OsStr {
            self.components
                .last()
                .map(|name| name.as_os_str())
                .unwrap_or_else(|| OsStr::new(""))
        }
    }

    pub(super) fn open_targets(
        store_path: &Path,
        key_path: &Path,
        current_sid: &[u8],
    ) -> Result<(OpenedTarget, OpenedTarget), VaultError> {
        let store = parse_target(store_path)?;
        let key = parse_target(key_path)?;
        if related_targets(&store, &key) {
            return Err(VaultError::UnsafeStorage);
        }
        let store_parent = open_parent_directory(&store, current_sid)?;
        let key_parent = open_parent_directory(&key, current_sid)?;
        if identity(&store_parent.handle)? == identity(&key_parent.handle)?
            && normalize_component(store.leaf()) == normalize_component(key.leaf())
        {
            return Err(VaultError::UnsafeStorage);
        }
        let full_store = store.full_path();
        let full_key = key.full_path();
        Ok((
            OpenedTarget {
                path: full_store,
                parent_path: store_parent.path,
                parent: store_parent.handle,
            },
            OpenedTarget {
                path: full_key,
                parent_path: key_parent.path,
                parent: key_parent.handle,
            },
        ))
    }

    fn parse_target(path: &Path) -> Result<ParsedTarget, VaultError> {
        let raw: Vec<u16> = path.as_os_str().encode_wide().collect();
        if raw.is_empty() || raw.contains(&0) {
            return Err(VaultError::UnsafeStorage);
        }
        if matches!(
            raw.last(),
            Some(&unit) if unit == b'\\' as u16 || unit == b'/' as u16
        ) {
            return Err(VaultError::UnsafeStorage);
        }
        if !path.is_absolute() {
            return Err(VaultError::UnsafeStorage);
        }

        let mut components = path.components();
        let prefix = match components.next() {
            Some(Component::Prefix(prefix)) => prefix,
            _ => return Err(VaultError::UnsafeStorage),
        };
        let drive = match prefix.kind() {
            Prefix::Disk(drive) | Prefix::VerbatimDisk(drive) => drive,
            _ => return Err(VaultError::UnsafeStorage),
        };
        if !matches!(components.next(), Some(Component::RootDir)) {
            return Err(VaultError::UnsafeStorage);
        }

        let mut names = Vec::new();
        let mut canonical = Vec::new();
        for component in components {
            let Component::Normal(name) = component else {
                return Err(VaultError::UnsafeStorage);
            };
            validate_component(name)?;
            names.push(name.to_os_string());
            canonical.push(normalize_component(name));
        }
        if names.is_empty() {
            return Err(VaultError::UnsafeStorage);
        }

        let mut root = PathBuf::from(prefix.as_os_str());
        root.push(std::path::MAIN_SEPARATOR.to_string());
        Ok(ParsedTarget {
            root,
            drive,
            components: names,
            canonical,
        })
    }

    fn validate_component(name: &OsStr) -> Result<(), VaultError> {
        let wide: Vec<u16> = name.encode_wide().collect();
        if wide.is_empty() || wide.len() > MAX_COMPONENT_UNITS || wide.contains(&0) {
            return Err(VaultError::UnsafeStorage);
        }
        let last = *wide.last().unwrap_or(&0);
        if last == b'.' as u16 || last == b' ' as u16 {
            return Err(VaultError::UnsafeStorage);
        }
        for &unit in &wide {
            if unit < 0x20 {
                return Err(VaultError::UnsafeStorage);
            }
            match unit {
                0x22 | 0x2A | 0x2F | 0x3A | 0x3C | 0x3E | 0x3F | 0x5C | 0x7C => {
                    return Err(VaultError::UnsafeStorage);
                }
                _ => {}
            }
        }
        let base_end = wide
            .iter()
            .position(|&unit| unit == b'.' as u16)
            .unwrap_or(wide.len());
        let base = String::from_utf16_lossy(&wide[..base_end]).to_ascii_uppercase();
        let base = base.trim_end_matches(|character| character == ' ' || character == '.');
        if matches!(base, "CON" | "PRN" | "AUX" | "NUL" | "CONIN$" | "CONOUT$") {
            return Err(VaultError::UnsafeStorage);
        }
        let bytes = base.as_bytes();
        if bytes.len() == 4
            && (base.starts_with("COM") || base.starts_with("LPT"))
            && (b'1'..=b'9').contains(&bytes[3])
        {
            return Err(VaultError::UnsafeStorage);
        }
        Ok(())
    }

    fn normalize_component(name: &OsStr) -> String {
        let wide: Vec<u16> = name.encode_wide().collect();
        String::from_utf16_lossy(&wide).to_lowercase()
    }

    fn related_targets(left: &ParsedTarget, right: &ParsedTarget) -> bool {
        if left.drive.to_ascii_lowercase() != right.drive.to_ascii_lowercase() {
            return false;
        }
        let common = left.canonical.len().min(right.canonical.len());
        left.canonical[..common]
            .iter()
            .zip(&right.canonical[..common])
            .all(|(left, right)| left == right)
    }

    fn open_parent_directory(
        target: &ParsedTarget,
        current_sid: &[u8],
    ) -> Result<OpenedParent, VaultError> {
        let parent_components = target.parent_components();
        let mut current_path = target.root.clone();
        let root_is_parent = parent_components.is_empty();
        let mut handle = open_directory(&current_path, root_is_parent)?;
        verify_trusted_parent(&handle, current_sid)?;
        let mut writable = root_is_parent;

        for (index, name) in parent_components.iter().enumerate() {
            let final_parent = index + 1 == parent_components.len();
            verify_directory_path(&current_path, &handle, current_sid)?;
            let next_path = current_path.join(name);
            match open_directory(&next_path, final_parent) {
                Ok(next) => {
                    verify_trusted_parent(&next, current_sid)?;
                    verify_directory_path(&current_path, &handle, current_sid)?;
                    current_path = next_path;
                    handle = next;
                    writable = final_parent;
                }
                Err(VaultError::Unavailable) => {
                    if !writable {
                        handle = reopen_directory_writable(&current_path, &handle, current_sid)?;
                    }
                    let created = create_private_directory(&next_path, current_sid)?;
                    let next = open_directory(&next_path, true)?;
                    if created {
                        verify_private_directory(&next, current_sid)?;
                    } else {
                        verify_trusted_parent(&next, current_sid)?;
                    }
                    verify_directory_path(&current_path, &handle, current_sid)?;
                    if created {
                        verify_directory_path(&next_path, &next, current_sid)?;
                        sync_directory(&next)?;
                        sync_directory(&handle)?;
                        verify_directory_path(&next_path, &next, current_sid)?;
                        verify_directory_path(&current_path, &handle, current_sid)?;
                    }
                    current_path = next_path;
                    handle = next;
                    writable = true;
                }
                Err(error) => return Err(error),
            }
        }

        verify_directory_path(&current_path, &handle, current_sid)?;
        let _ = writable;
        Ok(OpenedParent {
            path: current_path,
            handle,
        })
    }

    fn reopen_directory_writable(
        path: &Path,
        expected: &File,
        current_sid: &[u8],
    ) -> Result<File, VaultError> {
        let writable = open_directory(path, true)?;
        verify_trusted_parent(&writable, current_sid)?;
        if identity(&writable)? != identity(expected)? {
            return Err(VaultError::UnsafeStorage);
        }
        verify_directory_path(path, &writable, current_sid)?;
        Ok(writable)
    }

    fn create_private_directory(path: &Path, current_sid: &[u8]) -> Result<bool, VaultError> {
        let descriptor = private_security_descriptor(current_sid)?;
        let attributes = SECURITY_ATTRIBUTES {
            nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
            lpSecurityDescriptor: descriptor.0,
            bInheritHandle: 0,
        };
        let wide = wide_path(path)?;
        let created = unsafe { CreateDirectoryW(wide.as_ptr(), &attributes) } != 0;
        if created {
            Ok(true)
        } else {
            let error = unsafe { GetLastError() };
            if error == ERROR_ALREADY_EXISTS {
                Ok(false)
            } else {
                Err(error_code(error))
            }
        }
    }

    pub(super) fn path_absent(
        path: &Path,
        parent_path: &Path,
        parent: &File,
        current_sid: &[u8],
    ) -> Result<bool, VaultError> {
        verify_directory_path(parent_path, parent, current_sid)?;
        let absent = match open_attribute_probe(path) {
            Ok(file) => {
                drop(file);
                false
            }
            Err(VaultError::Unavailable) => true,
            Err(error) => return Err(error),
        };
        verify_directory_path(parent_path, parent, current_sid)?;
        Ok(absent)
    }

    pub(super) fn verify_directory_path(
        path: &Path,
        expected: &File,
        current_sid: &[u8],
    ) -> Result<(), VaultError> {
        verify_directory_handle(expected)?;
        let actual = open_directory(path, false)?;
        verify_trusted_parent(&actual, current_sid)?;
        if identity(&actual)? != identity(expected)? {
            return Err(VaultError::UnsafeStorage);
        }
        Ok(())
    }

    fn is_ntfs_name(name: &[u16]) -> bool {
        if name.len() != 4 {
            return false;
        }
        name.iter().zip(b"NTFS").all(|(actual, expected)| {
            *actual <= u8::MAX as u16 && (*actual as u8).to_ascii_uppercase() == *expected
        })
    }

    pub(super) fn sync_directory(directory: &File) -> Result<(), VaultError> {
        verify_directory_handle(directory)?;
        let mut filesystem_name = [0u16; 32];
        if unsafe {
            GetVolumeInformationByHandleW(
                directory.as_raw_handle() as HANDLE,
                null_mut(),
                0,
                null_mut(),
                null_mut(),
                null_mut(),
                filesystem_name.as_mut_ptr(),
                filesystem_name.len() as u32,
            )
        } == 0
        {
            return Err(last_error());
        }
        let name_len = filesystem_name
            .iter()
            .position(|unit| *unit == 0)
            .ok_or(VaultError::UnsafeStorage)?;
        if !is_ntfs_name(&filesystem_name[..name_len]) {
            return Err(VaultError::UnsafeStorage);
        }
        if unsafe { FlushFileBuffers(directory.as_raw_handle() as HANDLE) } == 0 {
            return Err(last_error());
        }
        Ok(())
    }

    fn open_directory(path: &Path, write_access: bool) -> Result<File, VaultError> {
        let wide = wide_path(path)?;
        let mut access = GENERIC_READ | FILE_READ_ATTRIBUTES | READ_CONTROL;
        if write_access {
            access |= GENERIC_WRITE;
        }
        let handle = unsafe {
            CreateFileW(
                wide.as_ptr(),
                access,
                FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
                null(),
                OPEN_EXISTING,
                FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT,
                null_mut(),
            )
        };
        if handle == INVALID_HANDLE_VALUE {
            return Err(last_error());
        }
        let file = unsafe { File::from_raw_handle(handle as RawHandle) };
        verify_directory_handle(&file)?;
        Ok(file)
    }

    fn open_attribute_probe(path: &Path) -> Result<File, VaultError> {
        let wide = wide_path(path)?;
        let handle = unsafe {
            CreateFileW(
                wide.as_ptr(),
                FILE_READ_ATTRIBUTES | READ_CONTROL,
                FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
                null(),
                OPEN_EXISTING,
                FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT,
                null_mut(),
            )
        };
        if handle == INVALID_HANDLE_VALUE {
            return Err(last_error());
        }
        Ok(unsafe { File::from_raw_handle(handle as RawHandle) })
    }

    fn open_existing_database_file(path: &Path) -> Result<File, VaultError> {
        let wide = wide_path(path)?;
        let handle = unsafe {
            CreateFileW(
                wide.as_ptr(),
                GENERIC_READ | GENERIC_WRITE | FILE_READ_ATTRIBUTES | READ_CONTROL,
                FILE_SHARE_READ | FILE_SHARE_WRITE,
                null(),
                OPEN_EXISTING,
                FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT,
                null_mut(),
            )
        };
        if handle == INVALID_HANDLE_VALUE {
            return Err(last_error());
        }
        let file = unsafe { File::from_raw_handle(handle as RawHandle) };
        verify_file_handle(&file)?;
        Ok(file)
    }

    fn create_private_database_file(
        path: &Path,
        current_sid: &[u8],
    ) -> Result<Option<File>, VaultError> {
        let descriptor = private_security_descriptor(current_sid)?;
        let attributes = SECURITY_ATTRIBUTES {
            nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
            lpSecurityDescriptor: descriptor.0,
            bInheritHandle: 0,
        };
        let wide = wide_path(path)?;
        let handle = unsafe {
            CreateFileW(
                wide.as_ptr(),
                GENERIC_READ | GENERIC_WRITE | FILE_READ_ATTRIBUTES | READ_CONTROL,
                FILE_SHARE_READ | FILE_SHARE_WRITE,
                &attributes,
                CREATE_NEW,
                FILE_ATTRIBUTE_NORMAL | FILE_FLAG_OPEN_REPARSE_POINT | FILE_FLAG_WRITE_THROUGH,
                null_mut(),
            )
        };
        if handle == INVALID_HANDLE_VALUE {
            let error = unsafe { GetLastError() };
            if error == ERROR_FILE_EXISTS || error == ERROR_ALREADY_EXISTS {
                return Ok(None);
            }
            return Err(error_code(error));
        }
        let file = unsafe { File::from_raw_handle(handle as RawHandle) };
        verify_file_handle(&file)?;
        Ok(Some(file))
    }

    pub(super) fn open_private_file(
        path: &Path,
        parent_path: &Path,
        parent: &File,
        current_sid: &[u8],
        create_if_missing: bool,
    ) -> Result<(File, bool), VaultError> {
        verify_directory_path(parent_path, parent, current_sid)?;
        let (file, fresh) = match open_existing_database_file(path) {
            Ok(file) => (file, false),
            Err(VaultError::Unavailable) if create_if_missing => {
                match create_private_database_file(path, current_sid)? {
                    Some(file) => (file, true),
                    None => (open_existing_database_file(path)?, false),
                }
            }
            Err(error) => return Err(error),
        };
        verify_private_file(&file, current_sid)?;
        verify_named_file(path, parent_path, parent, &file, current_sid)?;
        Ok((file, fresh))
    }

    fn open_existing_key_file(path: &Path) -> Result<File, VaultError> {
        let wide = wide_path(path)?;
        let handle = unsafe {
            CreateFileW(
                wide.as_ptr(),
                GENERIC_READ | FILE_READ_ATTRIBUTES | READ_CONTROL,
                FILE_SHARE_READ | FILE_SHARE_WRITE,
                null(),
                OPEN_EXISTING,
                FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT,
                null_mut(),
            )
        };
        if handle == INVALID_HANDLE_VALUE {
            return Err(last_error());
        }
        let file = unsafe { File::from_raw_handle(handle as RawHandle) };
        verify_file_handle(&file)?;
        Ok(file)
    }

    fn open_key_for_delete(path: &Path) -> Result<File, VaultError> {
        let wide = wide_path(path)?;
        let handle = unsafe {
            CreateFileW(
                wide.as_ptr(),
                GENERIC_READ | DELETE | FILE_READ_ATTRIBUTES | READ_CONTROL,
                FILE_SHARE_READ,
                null(),
                OPEN_EXISTING,
                FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT,
                null_mut(),
            )
        };
        if handle == INVALID_HANDLE_VALUE {
            return Err(last_error());
        }
        let file = unsafe { File::from_raw_handle(handle as RawHandle) };
        verify_file_handle(&file)?;
        Ok(file)
    }

    fn create_private_key_file(
        path: &Path,
        current_sid: &[u8],
    ) -> Result<Option<File>, VaultError> {
        let descriptor = private_security_descriptor(current_sid)?;
        let attributes = SECURITY_ATTRIBUTES {
            nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
            lpSecurityDescriptor: descriptor.0,
            bInheritHandle: 0,
        };
        let wide = wide_path(path)?;
        let handle = unsafe {
            CreateFileW(
                wide.as_ptr(),
                GENERIC_READ | GENERIC_WRITE | DELETE | FILE_READ_ATTRIBUTES | READ_CONTROL,
                FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
                &attributes,
                CREATE_NEW,
                FILE_ATTRIBUTE_NORMAL | FILE_FLAG_OPEN_REPARSE_POINT | FILE_FLAG_WRITE_THROUGH,
                null_mut(),
            )
        };
        if handle == INVALID_HANDLE_VALUE {
            let error = unsafe { GetLastError() };
            if error == ERROR_FILE_EXISTS || error == ERROR_ALREADY_EXISTS {
                return Ok(None);
            }
            return Err(error_code(error));
        }
        let file = unsafe { File::from_raw_handle(handle as RawHandle) };
        verify_file_handle(&file)?;
        Ok(Some(file))
    }

    fn dispose_open_file(file: &File) -> Result<(), VaultError> {
        let info = FILE_DISPOSITION_INFO { DeleteFile: true };
        let result = unsafe {
            SetFileInformationByHandle(
                file.as_raw_handle() as HANDLE,
                FileDispositionInfo,
                (&info as *const FILE_DISPOSITION_INFO).cast(),
                size_of::<FILE_DISPOSITION_INFO>() as u32,
            )
        };
        if result == 0 {
            Err(last_error())
        } else {
            Ok(())
        }
    }

    fn read_key_bytes(file: &mut File) -> Result<Zeroizing<[u8; 32]>, VaultError> {
        let mut key = Zeroizing::new([0u8; KEY_SIZE]);
        file.read_exact(&mut *key).map_err(|error| {
            if error.kind() == io::ErrorKind::UnexpectedEof {
                VaultError::Corrupt
            } else {
                io_error(error)
            }
        })?;
        let mut trailing = Zeroizing::new([0u8; 1]);
        if file.read(&mut *trailing).map_err(io_error)? != 0 {
            return Err(VaultError::Corrupt);
        }
        Ok(key)
    }

    pub(super) fn read_key_optional(
        path: &Path,
        parent_path: &Path,
        parent: &File,
        current_sid: &[u8],
    ) -> Result<Option<Zeroizing<[u8; 32]>>, VaultError> {
        verify_directory_path(parent_path, parent, current_sid)?;
        let mut file = match open_existing_key_file(path) {
            Ok(file) => file,
            Err(VaultError::Unavailable) => {
                verify_directory_path(parent_path, parent, current_sid)?;
                return Ok(None);
            }
            Err(error) => return Err(error),
        };
        verify_private_file(&file, current_sid)?;
        verify_named_file(path, parent_path, parent, &file, current_sid)?;
        let key = read_key_bytes(&mut file)?;
        verify_named_file(path, parent_path, parent, &file, current_sid)?;
        Ok(Some(key))
    }

    pub(super) fn create_key(
        path: &Path,
        parent_path: &Path,
        parent: &File,
        current_sid: &[u8],
        key: &[u8; 32],
    ) -> Result<(), VaultError> {
        verify_directory_path(parent_path, parent, current_sid)?;
        if !path_absent(path, parent_path, parent, current_sid)? {
            return Err(VaultError::UnsafeStorage);
        }

        let (temp_path, mut file) = {
            let mut created = None;
            for _ in 0..TEMP_KEY_ATTEMPTS {
                let mut random = [0u8; 16];
                getrandom::fill(&mut random).map_err(|_| VaultError::Unavailable)?;
                let mut name = String::from(".vault-tmp-");
                const HEX: &[u8; 16] = b"0123456789abcdef";
                for byte in random {
                    name.push(HEX[(byte >> 4) as usize] as char);
                    name.push(HEX[(byte & 0x0f) as usize] as char);
                }
                let candidate = parent_path.join(&name);
                if candidate.as_path() == path {
                    continue;
                }
                if let Some(file) = create_private_key_file(&candidate, current_sid)? {
                    created = Some((candidate, file));
                    break;
                }
            }
            created.ok_or(VaultError::Busy)?
        };

        let mut published = false;
        let result = (|| -> Result<(), VaultError> {
            verify_private_file(&file, current_sid)?;
            file.write_all(key).map_err(io_error)?;
            file.sync_all().map_err(io_error)?;
            if file.metadata().map_err(io_error)?.len() != KEY_SIZE as u64 {
                return Err(VaultError::Corrupt);
            }
            verify_private_file(&file, current_sid)?;
            verify_named_file(&temp_path, parent_path, parent, &file, current_sid)?;
            verify_directory_path(parent_path, parent, current_sid)?;

            let wide_temp = wide_path(&temp_path)?;
            let wide_final = wide_path(path)?;
            let moved = unsafe {
                MoveFileExW(
                    wide_temp.as_ptr(),
                    wide_final.as_ptr(),
                    MOVEFILE_WRITE_THROUGH,
                )
            };
            if moved == 0 {
                let error = unsafe { GetLastError() };
                return Err(match error {
                    ERROR_ALREADY_EXISTS | ERROR_FILE_EXISTS => VaultError::UnsafeStorage,
                    _ => error_code(error),
                });
            }
            published = true;

            verify_named_file(path, parent_path, parent, &file, current_sid)?;
            verify_private_file(&file, current_sid)?;
            verify_directory_path(parent_path, parent, current_sid)?;
            sync_directory(parent)?;
            verify_directory_path(parent_path, parent, current_sid)?;
            verify_named_file(path, parent_path, parent, &file, current_sid)?;
            Ok(())
        })();

        if result.is_err() && !published {
            let _ = dispose_open_file(&file);
        }
        drop(file);
        result
    }

    pub(super) fn delete_key_if_matches(
        path: &Path,
        parent_path: &Path,
        parent: &File,
        current_sid: &[u8],
        expected: &[u8; 32],
    ) -> Result<(), VaultError> {
        verify_directory_path(parent_path, parent, current_sid)?;
        let mut file = match open_key_for_delete(path) {
            Ok(file) => file,
            Err(VaultError::Unavailable) => {
                verify_directory_path(parent_path, parent, current_sid)?;
                sync_directory(parent)?;
                verify_directory_path(parent_path, parent, current_sid)?;
                return Ok(());
            }
            Err(error) => return Err(error),
        };
        verify_private_file(&file, current_sid)?;
        verify_named_file(path, parent_path, parent, &file, current_sid)?;

        let mut actual = Zeroizing::new([0u8; KEY_SIZE]);
        file.read_exact(&mut *actual).map_err(|error| {
            if error.kind() == io::ErrorKind::UnexpectedEof {
                VaultError::UnsafeStorage
            } else {
                io_error(error)
            }
        })?;
        let mut trailing = Zeroizing::new([0u8; 1]);
        if file.read(&mut *trailing).map_err(io_error)? != 0 {
            return Err(VaultError::UnsafeStorage);
        }
        if !constant_time_eq(&actual[..], expected) {
            return Err(VaultError::UnsafeStorage);
        }
        drop(actual);

        verify_private_file(&file, current_sid)?;
        verify_directory_path(parent_path, parent, current_sid)?;
        verify_named_file(path, parent_path, parent, &file, current_sid)?;
        dispose_open_file(&file)?;
        drop(file);

        verify_directory_path(parent_path, parent, current_sid)?;
        sync_directory(parent)?;
        verify_directory_path(parent_path, parent, current_sid)?;
        if !path_absent(path, parent_path, parent, current_sid)? {
            return Err(VaultError::UnsafeStorage);
        }
        verify_directory_path(parent_path, parent, current_sid)?;
        Ok(())
    }

    fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
        if left.len() != right.len() {
            return false;
        }
        let mut difference = 0u8;
        for (left, right) in left.iter().zip(right) {
            difference |= *left ^ *right;
        }
        difference == 0
    }

    pub(super) fn verify_database_identity(
        path: &Path,
        parent_path: &Path,
        parent: &File,
        current_sid: &[u8],
        expected: Identity,
    ) -> Result<(), VaultError> {
        verify_directory_path(parent_path, parent, current_sid)?;
        let named = open_attribute_probe(path)?;
        verify_private_file(&named, current_sid)?;
        if identity(&named)? != expected {
            return Err(VaultError::UnsafeStorage);
        }
        verify_directory_path(parent_path, parent, current_sid)?;
        Ok(())
    }

    pub(super) fn verify_named_file(
        path: &Path,
        parent_path: &Path,
        parent: &File,
        expected: &File,
        current_sid: &[u8],
    ) -> Result<(), VaultError> {
        verify_directory_path(parent_path, parent, current_sid)?;
        let named = open_attribute_probe(path)?;
        verify_private_file(&named, current_sid)?;
        if identity(&named)? != identity(expected)? {
            return Err(VaultError::UnsafeStorage);
        }
        verify_directory_path(parent_path, parent, current_sid)?;
        Ok(())
    }

    fn verify_directory_handle(file: &File) -> Result<(), VaultError> {
        let info = file_info(file)?;
        if info.dwFileAttributes & FILE_ATTRIBUTE_DIRECTORY == 0
            || info.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT != 0
            || unsafe {
                windows_sys::Win32::Storage::FileSystem::GetFileType(
                    file.as_raw_handle() as HANDLE,
                )
            } != FILE_TYPE_DISK
        {
            return Err(VaultError::UnsafeStorage);
        }
        Ok(())
    }

    fn verify_file_handle(file: &File) -> Result<(), VaultError> {
        let info = file_info(file)?;
        if info.dwFileAttributes & FILE_ATTRIBUTE_DIRECTORY != 0
            || info.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT != 0
            || info.nNumberOfLinks != 1
            || unsafe {
                windows_sys::Win32::Storage::FileSystem::GetFileType(
                    file.as_raw_handle() as HANDLE,
                )
            } != FILE_TYPE_DISK
        {
            return Err(VaultError::UnsafeStorage);
        }
        Ok(())
    }

    fn verify_private_file(file: &File, current_sid: &[u8]) -> Result<(), VaultError> {
        verify_file_handle(file)?;
        let info = security_info(file)?;
        if !same_sid(info.owner, current_sid)
            || info.control & SE_DACL_PROTECTED == 0
            || info.dacl.is_null()
        {
            return Err(VaultError::UnsafeStorage);
        }
        let acl = acl_size(info.dacl)?;
        if acl.AceCount != 1 {
            return Err(VaultError::UnsafeStorage);
        }
        let (header, mask, sid) = allowed_ace(info.dacl, 0)?;
        if u32::from(header.AceType) != ACCESS_ALLOWED_ACE_TYPE
            || mask != FILE_ALL_ACCESS
            || !same_sid(sid, current_sid)
        {
            return Err(VaultError::UnsafeStorage);
        }
        Ok(())
    }

    fn verify_private_directory(file: &File, current_sid: &[u8]) -> Result<(), VaultError> {
        verify_directory_handle(file)?;
        let info = security_info(file)?;
        if !same_sid(info.owner, current_sid)
            || info.control & SE_DACL_PROTECTED == 0
            || info.dacl.is_null()
        {
            return Err(VaultError::UnsafeStorage);
        }
        let acl = acl_size(info.dacl)?;
        if acl.AceCount != 1 {
            return Err(VaultError::UnsafeStorage);
        }
        let (header, mask, sid) = allowed_ace(info.dacl, 0)?;
        if u32::from(header.AceType) != ACCESS_ALLOWED_ACE_TYPE
            || mask != FILE_ALL_ACCESS
            || !same_sid(sid, current_sid)
        {
            return Err(VaultError::UnsafeStorage);
        }
        Ok(())
    }

    fn verify_trusted_parent(file: &File, current_sid: &[u8]) -> Result<(), VaultError> {
        verify_directory_handle(file)?;
        let info = security_info(file)?;
        if !is_trusted_sid(info.owner, current_sid)? || info.dacl.is_null() {
            return Err(VaultError::UnsafeStorage);
        }
        let acl = acl_size(info.dacl)?;
        for index in 0..acl.AceCount {
            let (header, mask, sid) = ace(info.dacl, index)?;
            if u32::from(header.AceFlags) & INHERIT_ONLY_ACE != 0 {
                continue;
            }
            match u32::from(header.AceType) {
                ACCESS_ALLOWED_ACE_TYPE => {
                    const UNTRUSTED_WRITE: u32 = FILE_WRITE_DATA
                        | FILE_APPEND_DATA
                        | FILE_WRITE_EA
                        | FILE_DELETE_CHILD
                        | FILE_WRITE_ATTRIBUTES
                        | DELETE
                        | WRITE_DAC
                        | WRITE_OWNER
                        | GENERIC_WRITE
                        | GENERIC_ALL;
                    if mask & UNTRUSTED_WRITE != 0 && !is_trusted_sid(sid, current_sid)? {
                        return Err(VaultError::UnsafeStorage);
                    }
                }
                ACCESS_DENIED_ACE_TYPE => {}
                _ => return Err(VaultError::UnsafeStorage),
            }
        }
        Ok(())
    }

    fn security_info(file: &File) -> Result<SecurityInfo, VaultError> {
        let mut owner = null_mut();
        let mut dacl = null_mut();
        let mut descriptor = null_mut();
        let status = unsafe {
            GetSecurityInfo(
                file.as_raw_handle() as HANDLE,
                SE_FILE_OBJECT,
                OWNER_SECURITY_INFORMATION | DACL_SECURITY_INFORMATION,
                &mut owner,
                null_mut(),
                &mut dacl,
                null_mut(),
                &mut descriptor,
            )
        };
        if status != 0 {
            return Err(error_code(status));
        }
        let descriptor = SecurityDescriptor(descriptor);
        let mut control = 0;
        let mut revision = 0;
        if unsafe { GetSecurityDescriptorControl(descriptor.0, &mut control, &mut revision) } == 0 {
            return Err(last_error());
        }
        Ok(SecurityInfo {
            owner,
            dacl,
            _descriptor: descriptor,
            control,
        })
    }

    fn acl_size(
        acl: *mut windows_sys::Win32::Security::ACL,
    ) -> Result<ACL_SIZE_INFORMATION, VaultError> {
        let mut info = ACL_SIZE_INFORMATION::default();
        if unsafe {
            GetAclInformation(
                acl,
                (&mut info as *mut ACL_SIZE_INFORMATION).cast(),
                size_of::<ACL_SIZE_INFORMATION>() as u32,
                AclSizeInformation,
            )
        } == 0
        {
            return Err(last_error());
        }
        Ok(info)
    }

    fn ace(
        acl: *mut windows_sys::Win32::Security::ACL,
        index: u32,
    ) -> Result<(ACE_HEADER, u32, *mut c_void), VaultError> {
        let mut pointer = null_mut();
        if unsafe { GetAce(acl, index, &mut pointer) } == 0 || pointer.is_null() {
            return Err(last_error());
        }
        let header = unsafe { *pointer.cast::<ACE_HEADER>() };
        match u32::from(header.AceType) {
            ACCESS_ALLOWED_ACE_TYPE => {
                let allowed = unsafe { &*pointer.cast::<ACCESS_ALLOWED_ACE>() };
                let sid = (&allowed.SidStart as *const u32).cast_mut().cast::<c_void>();
                Ok((header, allowed.Mask, sid))
            }
            ACCESS_DENIED_ACE_TYPE => {
                let denied =
                    unsafe { &*pointer.cast::<windows_sys::Win32::Security::ACCESS_DENIED_ACE>() };
                let sid = (&denied.SidStart as *const u32).cast_mut().cast::<c_void>();
                Ok((header, denied.Mask, sid))
            }
            _ => Ok((header, 0, null_mut())),
        }
    }

    fn allowed_ace(
        acl: *mut windows_sys::Win32::Security::ACL,
        index: u32,
    ) -> Result<(ACE_HEADER, u32, *mut c_void), VaultError> {
        let (header, mask, sid) = ace(acl, index)?;
        if u32::from(header.AceType) != ACCESS_ALLOWED_ACE_TYPE || sid.is_null() {
            return Err(VaultError::UnsafeStorage);
        }
        Ok((header, mask, sid))
    }

    fn is_trusted_sid(sid: *mut c_void, current_sid: &[u8]) -> Result<bool, VaultError> {
        if sid.is_null() {
            return Ok(false);
        }
        if same_sid(sid, current_sid)
            || unsafe { IsWellKnownSid(sid, WinLocalSystemSid) } != 0
            || unsafe { IsWellKnownSid(sid, WinBuiltinAdministratorsSid) } != 0
        {
            return Ok(true);
        }
        Ok(sid_to_string(sid)? == TRUSTED_INSTALLER_SID)
    }

    fn same_sid(left: *mut c_void, right: &[u8]) -> bool {
        !left.is_null() && unsafe { EqualSid(left, right.as_ptr() as *mut c_void) } != 0
    }

    fn sid_to_string(sid: *mut c_void) -> Result<String, VaultError> {
        let mut string = null_mut();
        if unsafe { ConvertSidToStringSidW(sid, &mut string) } == 0 {
            return Err(last_error());
        }
        let allocated = LocalAllocation(string.cast());
        let mut length = 0usize;
        unsafe {
            while *string.add(length) != 0 {
                length += 1;
            }
        }
        let value = String::from_utf16(unsafe { std::slice::from_raw_parts(string, length) })
            .map_err(|_| VaultError::UnsafeStorage)?;
        drop(allocated);
        Ok(value)
    }

    fn private_security_descriptor(
        current_sid: &[u8],
    ) -> Result<SecurityDescriptor, VaultError> {
        let sid = sid_to_string(current_sid.as_ptr() as *mut c_void)?;
        let sddl = format!("O:{sid}D:P(A;;FA;;;{sid})");
        let wide: Vec<u16> = sddl.encode_utf16().chain(Some(0)).collect();
        let mut descriptor = null_mut();
        let mut length = 0u32;
        if unsafe {
            ConvertStringSecurityDescriptorToSecurityDescriptorW(
                wide.as_ptr(),
                SDDL_REVISION_1,
                &mut descriptor,
                &mut length,
            )
        } == 0
        {
            return Err(last_error());
        }
        Ok(SecurityDescriptor(descriptor))
    }

    pub(super) fn current_user_sid() -> Result<Vec<u8>, VaultError> {
        let mut token = null_mut();
        if unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token) } == 0 {
            return Err(last_error());
        }
        let token = OwnedHandle(token);
        let mut required = 0u32;
        unsafe {
            GetTokenInformation(token.0, TokenUser, null_mut(), 0, &mut required);
        }
        if required < size_of::<TOKEN_USER>() as u32 || required > 64 * 1024 {
            return Err(VaultError::UnsafeStorage);
        }
        let mut buffer = vec![0u8; required as usize];
        if unsafe {
            GetTokenInformation(
                token.0,
                TokenUser,
                buffer.as_mut_ptr().cast(),
                required,
                &mut required,
            )
        } == 0
        {
            return Err(last_error());
        }
        let user = unsafe { &*buffer.as_ptr().cast::<TOKEN_USER>() };
        let sid = user.User.Sid;
        let sid_len = unsafe { windows_sys::Win32::Security::GetLengthSid(sid) };
        if sid_len == 0 || unsafe { windows_sys::Win32::Security::IsValidSid(sid) } == 0 {
            return Err(VaultError::UnsafeStorage);
        }
        let mut result = vec![0u8; sid_len as usize];
        unsafe { copy_nonoverlapping(sid.cast::<u8>(), result.as_mut_ptr(), result.len()) };
        Ok(result)
    }

    fn file_info(file: &File) -> Result<BY_HANDLE_FILE_INFORMATION, VaultError> {
        let mut info = unsafe { zeroed() };
        if unsafe { GetFileInformationByHandle(file.as_raw_handle() as HANDLE, &mut info) } == 0 {
            return Err(last_error());
        }
        Ok(info)
    }

    pub(super) fn identity(file: &File) -> Result<Identity, VaultError> {
        let info = file_info(file)?;
        Ok(Identity {
            volume: info.dwVolumeSerialNumber,
            index_high: info.nFileIndexHigh,
            index_low: info.nFileIndexLow,
        })
    }

    fn wide_path(path: &Path) -> Result<Vec<u16>, VaultError> {
        let wide: Vec<u16> = path.as_os_str().encode_wide().collect();
        if wide.contains(&0) {
            return Err(VaultError::UnsafeStorage);
        }
        Ok(wide.into_iter().chain(Some(0)).collect())
    }

    fn last_error() -> VaultError {
        error_code(unsafe { GetLastError() })
    }

    fn error_code(code: u32) -> VaultError {
        match code {
            ERROR_ACCESS_DENIED => VaultError::Denied,
            ERROR_SHARING_VIOLATION | ERROR_LOCK_VIOLATION => VaultError::Busy,
            ERROR_FILE_NOT_FOUND | ERROR_PATH_NOT_FOUND => VaultError::Unavailable,
            ERROR_FILE_EXISTS | ERROR_ALREADY_EXISTS => VaultError::UnsafeStorage,
            _ => VaultError::Io,
        }
    }

    pub(super) fn io_error(error: io::Error) -> VaultError {
        match error.raw_os_error().map(|code| code as u32) {
            Some(ERROR_ACCESS_DENIED) => VaultError::Denied,
            Some(ERROR_SHARING_VIOLATION | ERROR_LOCK_VIOLATION) => VaultError::Busy,
            Some(ERROR_FILE_NOT_FOUND | ERROR_PATH_NOT_FOUND) => VaultError::Unavailable,
            _ => VaultError::Io,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::Directory;
    use rcode_vault_contract::VaultError;
    use std::io::Write;
    use std::path::{Path, PathBuf};

    fn temporary_home() -> tempfile::TempDir {
        let profile = std::env::var_os("USERPROFILE").expect("Windows user profile is available");
        tempfile::tempdir_in(profile).unwrap()
    }

    fn local(home: &Path) -> PathBuf {
        home.join(".rcode").join("local")
    }

    #[test]
    fn accepts_inherited_safe_directories() {
        let home = temporary_home();
        std::fs::create_dir_all(local(home.path())).unwrap();
        let directory = Directory::open(home.path()).unwrap();
        assert_eq!(directory.database_absent(), Ok(true));
    }

    #[test]
    fn key_absence_probe_rejects_a_present_directory() {
        let home = temporary_home();
        let directory = Directory::open(home.path()).unwrap();
        std::fs::create_dir(local(home.path()).join("vault.key")).unwrap();
        assert!(directory.ensure_key_absent().is_err());
    }

    #[test]
    fn creates_private_files_and_round_trips_key() {
        let home = temporary_home();
        let directory = Directory::open(home.path()).unwrap();
        assert_eq!(directory.database_absent(), Ok(true));
        let (mut database, fresh) = directory.database().unwrap();
        assert!(fresh);
        assert_eq!(directory.database_absent(), Ok(false));
        database.write_all(b"redb file marker").unwrap();
        database.sync_all().unwrap();
        drop(database);

        let (database, fresh) = directory.database().unwrap();
        assert!(!fresh);
        assert_eq!(database.metadata().unwrap().len(), b"redb file marker".len() as u64);

        let key = [0x5a; 32];
        assert_eq!(directory.ensure_key_absent(), Ok(()));
        directory.create_key(&key).unwrap();
        assert_eq!(&*directory.read_key().unwrap(), &key);
        assert_eq!(directory.create_key(&key), Err(VaultError::UnsafeStorage));
        assert_eq!(
            directory.ensure_key_absent(),
            Err(VaultError::UnsafeStorage)
        );
    }

    #[test]
    fn rejects_preexisting_empty_database() {
        let home = temporary_home();
        let directory = Directory::open(home.path()).unwrap();
        let (file, fresh) = directory.database().unwrap();
        assert!(fresh);
        drop(file);
        let file = std::fs::OpenOptions::new()
            .write(true)
            .open(local(home.path()).join("vault.db"))
            .unwrap();
        file.set_len(0).unwrap();
        file.sync_all().unwrap();
        assert_eq!(directory.database().err(), Some(VaultError::Corrupt));
    }

    #[test]
    fn rejects_database_hard_links() {
        let home = temporary_home();
        let directory = Directory::open(home.path()).unwrap();
        let (mut file, fresh) = directory.database().unwrap();
        assert!(fresh);
        file.write_all(b"content").unwrap();
        file.sync_all().unwrap();
        drop(file);
        std::fs::hard_link(
            local(home.path()).join("vault.db"),
            local(home.path()).join("alternate.db"),
        )
        .unwrap();
        assert_eq!(directory.database().err(), Some(VaultError::UnsafeStorage));
    }

    #[test]
    fn independent_paths_round_trip_database_and_key() {
        let home = temporary_home();
        let store_parent = home.path().join("store").join("nested");
        let key_parent = home.path().join("keys");
        let store_path = store_parent.join("vault.db");
        let key_path = key_parent.join("vault.key");
        let directory = Directory::open_paths(&store_path, &key_path).unwrap();

        assert_eq!(directory.database_absent(), Ok(true));
        assert!(directory.read_key_optional().unwrap().is_none());
        let (mut database, fresh) = directory.database().unwrap();
        assert!(fresh);
        database.write_all(b"database marker").unwrap();
        database.sync_all().unwrap();
        drop(database);
        assert!(store_path.is_file());

        let key = [0x3c; 32];
        directory.create_key(&key).unwrap();
        assert_eq!(&*directory.read_key_optional().unwrap().unwrap(), &key);
        assert!(key_path.is_file());
        directory.sync_key().unwrap();
        assert!(!store_path.with_file_name("vault.key").exists());
    }

    #[test]
    fn delete_key_if_matches_is_verified_and_idempotent() {
        let home = temporary_home();
        let directory = Directory::open(home.path()).unwrap();
        let absent = [0x11; 32];
        assert_eq!(directory.delete_key_if_matches(&absent), Ok(()));

        let key = [0x22; 32];
        directory.create_key(&key).unwrap();
        assert_eq!(
            directory.delete_key_if_matches(&[0x33; 32]),
            Err(VaultError::UnsafeStorage)
        );
        assert_eq!(&*directory.read_key().unwrap(), &key);
        assert_eq!(directory.delete_key_if_matches(&key), Ok(()));
        assert!(directory.read_key_optional().unwrap().is_none());
        assert_eq!(directory.delete_key_if_matches(&key), Ok(()));
    }

    #[test]
    fn database_identity_is_rechecked_against_the_configured_path() {
        let home = temporary_home();
        let directory = Directory::open(home.path()).unwrap();
        assert_eq!(
            directory.verify_database_identity(),
            Err(VaultError::UnsafeStorage)
        );
        let (mut database, fresh) = directory.database().unwrap();
        assert!(fresh);
        database.write_all(b"database marker").unwrap();
        database.sync_all().unwrap();
        assert_eq!(directory.verify_database_identity(), Ok(()));
        drop(database);
        std::fs::remove_file(local(home.path()).join("vault.db")).unwrap();
        assert_eq!(
            directory.verify_database_identity(),
            Err(VaultError::UnsafeStorage)
        );
    }

    #[test]
    fn rejects_same_and_aliased_targets() {
        let home = temporary_home();
        let storage = local(home.path());
        let store_path = storage.join("vault.db");
        assert_eq!(
            Directory::open_paths(&store_path, &store_path).err(),
            Some(VaultError::UnsafeStorage)
        );
        let case_alias = storage.join("VAULT.DB");
        assert_eq!(
            Directory::open_paths(&store_path, &case_alias).err(),
            Some(VaultError::UnsafeStorage)
        );
        let descendant = store_path.join("nested");
        assert_eq!(
            Directory::open_paths(&store_path, &descendant).err(),
            Some(VaultError::UnsafeStorage)
        );
    }

    #[test]
    fn rejects_unsafe_path_components() {
        let home = temporary_home();
        let storage = local(home.path());
        let key_path = storage.join("vault.key");
        let trailing_dot = storage.join("vault.db.");
        assert_eq!(
            Directory::open_paths(&trailing_dot, &key_path).err(),
            Some(VaultError::UnsafeStorage)
        );
        let reserved = storage.join("CON");
        assert_eq!(
            Directory::open_paths(&reserved, &key_path).err(),
            Some(VaultError::UnsafeStorage)
        );
        let parent = storage.join("..").join("vault.db");
        assert_eq!(
            Directory::open_paths(&parent, &key_path).err(),
            Some(VaultError::UnsafeStorage)
        );
    }
}

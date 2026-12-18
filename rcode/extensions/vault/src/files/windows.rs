use std::fs::File;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

use rcode_vault_contract::VaultError;
use zeroize::Zeroizing;

pub(crate) struct Directory {
    local: PathBuf,
    current_sid: Vec<u8>,
    handle: File,
}

impl Directory {
    pub(crate) fn open(home: &Path) -> Result<Self, VaultError> {
        let current_sid = win::current_user_sid()?;
        let (home, home_handle) = win::open_home(home, &current_sid)?;
        let root = home.join(".rcode");
        let root_handle =
            win::open_private_directory(&root, &home, &home_handle, &current_sid)?;

        let local = root.join("local");
        let handle = win::open_private_directory(&local, &root, &root_handle, &current_sid)?;

        Ok(Self {
            local,
            current_sid,
            handle,
        })
    }

    pub(crate) fn database(&self) -> Result<(File, bool), VaultError> {
        let (file, fresh) = self.open_private_file("vault.db", true)?;
        let len = file.metadata().map_err(win::io_error)?.len();
        if !fresh && len == 0 {
            return Err(VaultError::Corrupt);
        }
        if fresh {
            file.sync_all().map_err(win::io_error)?;
            self.sync()?;
        }
        Ok((file, fresh))
    }

    pub(crate) fn sync(&self) -> Result<(), VaultError> {
        self.verify_local_identity()?;
        win::sync_directory(&self.handle)?;
        self.verify_local_identity()
    }
    pub(crate) fn database_absent(&self) -> Result<bool, VaultError> {
        self.verify_local_identity()?;
        let path = self.local.join("vault.db");
        let absent = win::path_absent(&path, &self.local, &self.handle, &self.current_sid)?;
        self.verify_local_identity()?;
        Ok(absent)
    }

    pub(crate) fn ensure_key_absent(&self) -> Result<(), VaultError> {
        self.verify_local_identity()?;
        let path = self.local.join("vault.key");
        if !win::path_absent(&path, &self.local, &self.handle, &self.current_sid)? {
            return Err(VaultError::UnsafeStorage);
        }
        self.verify_local_identity()
    }


    pub(crate) fn create_key(&self, key: &[u8; 32]) -> Result<(), VaultError> {
        let (mut file, fresh) = self.open_private_file("vault.key", true)?;
        if !fresh {
            return Err(VaultError::UnsafeStorage);
        }
        file.write_all(key).map_err(win::io_error)?;
        file.sync_all().map_err(win::io_error)?;
        self.sync()
    }

    pub(crate) fn read_key(&self) -> Result<Zeroizing<[u8; 32]>, VaultError> {
        let (mut file, fresh) = self.open_private_file("vault.key", false)?;
        if fresh {
            return Err(VaultError::UnsafeStorage);
        }
        let mut key = Zeroizing::new([0u8; 32]);
        file.read_exact(&mut *key).map_err(|error| {
            if error.kind() == std::io::ErrorKind::UnexpectedEof {
                VaultError::Corrupt
            } else {
                win::io_error(error)
            }
        })?;
        let mut trailing = Zeroizing::new([0u8; 1]);
        if file.read(&mut *trailing).map_err(win::io_error)? != 0 {
            return Err(VaultError::Corrupt);
        }
        Ok(key)
    }

    fn open_private_file(
        &self,
        name: &str,
        create_if_missing: bool,
    ) -> Result<(File, bool), VaultError> {
        self.verify_local_identity()?;
        let path = self.local.join(name);
        let opened = win::open_private_file(
            &path,
            &self.local,
            &self.handle,
            &self.current_sid,
            create_if_missing,
        )?;
        self.verify_local_identity()?;
        Ok(opened)
    }

    fn verify_local_identity(&self) -> Result<(), VaultError> {
        win::verify_directory_path(&self.local, &self.handle, &self.current_sid)
    }
}

mod win {
    use std::ffi::c_void;
    use std::fs::File;
    use std::io;
    use std::mem::{size_of, zeroed};
    use std::os::windows::ffi::OsStrExt;
    use std::os::windows::io::{AsRawHandle, FromRawHandle, RawHandle};
    use std::path::{Component, Path, PathBuf};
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
        EqualSid, GetAclInformation, GetAce, GetSecurityDescriptorControl, GetTokenInformation,
        IsWellKnownSid, ACL_SIZE_INFORMATION, ACCESS_ALLOWED_ACE, ACE_HEADER,
        DACL_SECURITY_INFORMATION, INHERIT_ONLY_ACE, OWNER_SECURITY_INFORMATION,
        SECURITY_ATTRIBUTES,
        SECURITY_DESCRIPTOR_CONTROL, TOKEN_QUERY, TOKEN_USER, TokenUser,
        WinBuiltinAdministratorsSid, WinLocalSystemSid, AclSizeInformation, SE_DACL_PROTECTED,
    };
    use windows_sys::Win32::Storage::FileSystem::{
        CreateDirectoryW, CreateFileW, FlushFileBuffers, GetFileInformationByHandle,
        GetVolumeInformationByHandleW,
        BY_HANDLE_FILE_INFORMATION, DELETE, FILE_ALL_ACCESS, FILE_APPEND_DATA, FILE_ATTRIBUTE_DIRECTORY,
        FILE_ATTRIBUTE_NORMAL, FILE_ATTRIBUTE_REPARSE_POINT, FILE_DELETE_CHILD,
        FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT, FILE_FLAG_WRITE_THROUGH,
        FILE_READ_ATTRIBUTES, FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE, FILE_TYPE_DISK,
        FILE_WRITE_ATTRIBUTES, FILE_WRITE_DATA, FILE_WRITE_EA, OPEN_EXISTING, CREATE_NEW, READ_CONTROL,
        WRITE_DAC, WRITE_OWNER,
    };
    use windows_sys::Win32::System::SystemServices::{
        ACCESS_ALLOWED_ACE_TYPE, ACCESS_DENIED_ACE_TYPE,
    };
    use windows_sys::Win32::System::Threading::{GetCurrentProcess, OpenProcessToken};
    const SDDL_REVISION_1: u32 = 1;
    const TRUSTED_INSTALLER_SID: &str = "S-1-5-80-956008885-3418522649-1831038044-1853292631-2271478464";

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
    struct Identity {
        volume: u32,
        index_high: u32,
        index_low: u32,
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

    pub(super) fn open_home(home: &Path, current_sid: &[u8]) -> Result<(PathBuf, File), VaultError> {
        if !home.is_absolute() {
            return Err(VaultError::UnsafeStorage);
        }
        let mut components = home.components();
        let prefix = match components.next() {
            Some(Component::Prefix(prefix))
                if matches!(prefix.kind(), std::path::Prefix::Disk(_) | std::path::Prefix::VerbatimDisk(_)) => prefix,
            _ => return Err(VaultError::UnsafeStorage),
        };
        if !matches!(components.next(), Some(Component::RootDir)) {
            return Err(VaultError::UnsafeStorage);
        }
        let names: Vec<_> = components.collect();
        if names.is_empty() || names.iter().any(|part| !matches!(part, Component::Normal(_))) {
            return Err(VaultError::UnsafeStorage);
        }

        let mut path = PathBuf::from(prefix.as_os_str());
        path.push(std::path::MAIN_SEPARATOR.to_string());
        let mut handle = open_directory(&path, false)?;
        verify_trusted_parent(&handle, current_sid)?;
        for (index, component) in names.iter().enumerate() {
            let Component::Normal(name) = component else {
                return Err(VaultError::UnsafeStorage);
            };
            path.push(name);
            let final_component = index + 1 == names.len();
            handle = open_directory(&path, final_component)?;
            verify_trusted_parent(&handle, current_sid)?;
            if final_component {
                let info = security_info(&handle)?;
                if !same_sid(info.owner, current_sid) {
                    return Err(VaultError::UnsafeStorage);
                }
            }
        }
        Ok((path, handle))
    }

    pub(super) fn open_private_directory(
        path: &Path,
        parent_path: &Path,
        parent: &File,
        current_sid: &[u8],
    ) -> Result<File, VaultError> {
        verify_directory_path(parent_path, parent, current_sid)?;
        let descriptor = private_security_descriptor(current_sid)?;
        let wide = wide_path(path)?;
        let attributes = SECURITY_ATTRIBUTES {
            nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
            lpSecurityDescriptor: descriptor.0,
            bInheritHandle: 0,
        };
        let created = unsafe { CreateDirectoryW(wide.as_ptr(), &attributes) } != 0;
        if !created {
            let error = unsafe { GetLastError() };
            if error != ERROR_ALREADY_EXISTS {
                return Err(error_code(error));
            }
        }
        let directory = open_directory(path, true)?;
        if created {
            verify_private_directory(&directory, current_sid)?;
        } else {
            verify_trusted_parent(&directory, current_sid)?;
        }
        verify_directory_path(parent_path, parent, current_sid)?;
        if created {
            sync_directory(parent)?;
        }
        Ok(directory)
    }

    pub(super) fn open_private_file(
        path: &Path,
        parent_path: &Path,
        parent: &File,
        current_sid: &[u8],
        create_if_missing: bool,
    ) -> Result<(File, bool), VaultError> {
        verify_directory_path(parent_path, parent, current_sid)?;
        let file = match open_existing_file(path) {
            Ok(file) => (file, false),
            Err(VaultError::Unavailable) if create_if_missing => {
                match create_private_file(path, current_sid)? {
                    Some(file) => (file, true),
                    None => (open_existing_file(path)?, false),
                }
            }
            Err(error) => return Err(error),
        };
        verify_private_file(&file.0, current_sid)?;
        verify_directory_path(parent_path, parent, current_sid)?;
        Ok(file)
    }


    pub(super) fn path_absent(
        path: &Path,
        parent_path: &Path,
        parent: &File,
        current_sid: &[u8],
    ) -> Result<bool, VaultError> {
        verify_directory_path(parent_path, parent, current_sid)?;
        let absent = match open_file(path) {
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
        let actual = open_directory(path, true)?;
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
            *actual <= u8::MAX as u16
                && (*actual as u8).to_ascii_uppercase() == *expected
        })
    }

    pub(super) fn sync_directory(directory: &File) -> Result<(), VaultError> {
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

    fn open_existing_file(path: &Path) -> Result<File, VaultError> {
        let file = open_file(path)?;
        verify_file_handle(&file)?;
        Ok(file)
    }

    fn open_file(path: &Path) -> Result<File, VaultError> {
        let wide = wide_path(path)?;
        let handle = unsafe {
            CreateFileW(
                wide.as_ptr(),
                GENERIC_READ | GENERIC_WRITE | FILE_READ_ATTRIBUTES | READ_CONTROL,
                FILE_SHARE_READ | FILE_SHARE_WRITE,
                null(),
                OPEN_EXISTING,
                FILE_FLAG_OPEN_REPARSE_POINT,
                null_mut(),
            )
        };
        if handle == INVALID_HANDLE_VALUE {
            return Err(last_error());
        }
        Ok(unsafe { File::from_raw_handle(handle as RawHandle) })
    }

    fn create_private_file(path: &Path, current_sid: &[u8]) -> Result<Option<File>, VaultError> {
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
                GENERIC_READ | GENERIC_WRITE | FILE_READ_ATTRIBUTES
                    | READ_CONTROL,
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

    fn verify_directory_handle(file: &File) -> Result<(), VaultError> {
        let info = file_info(file)?;
        if info.dwFileAttributes & FILE_ATTRIBUTE_DIRECTORY == 0
            || info.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT != 0
            || unsafe { windows_sys::Win32::Storage::FileSystem::GetFileType(file.as_raw_handle() as HANDLE) }
                != FILE_TYPE_DISK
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
            || unsafe { windows_sys::Win32::Storage::FileSystem::GetFileType(file.as_raw_handle() as HANDLE) }
                != FILE_TYPE_DISK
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

    fn acl_size(acl: *mut windows_sys::Win32::Security::ACL) -> Result<ACL_SIZE_INFORMATION, VaultError> {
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
                let denied = unsafe {
                    &*pointer.cast::<windows_sys::Win32::Security::ACCESS_DENIED_ACE>()
                };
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
        !left.is_null()
            && unsafe { EqualSid(left, right.as_ptr() as *mut c_void) } != 0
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

    fn private_security_descriptor(current_sid: &[u8]) -> Result<SecurityDescriptor, VaultError> {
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


    fn file_info(file: &File) -> Result<BY_HANDLE_FILE_INFORMATION, VaultError> {
        let mut info = unsafe { zeroed() };
        if unsafe { GetFileInformationByHandle(file.as_raw_handle() as HANDLE, &mut info) } == 0 {
            return Err(last_error());
        }
        Ok(info)
    }

    fn identity(file: &File) -> Result<Identity, VaultError> {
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
    fn temporary_home() -> tempfile::TempDir {
        let profile = std::env::var_os("USERPROFILE").expect("Windows user profile is available");
        tempfile::tempdir_in(profile).unwrap()
    }
    #[test]
    fn accepts_inherited_safe_directories() {
        let home = temporary_home();
        std::fs::create_dir_all(home.path().join(".rcode").join("local")).unwrap();
        let directory = Directory::open(home.path()).unwrap();
        assert_eq!(directory.database_absent(), Ok(true));
    }



    #[test]
    fn key_absence_probe_rejects_a_present_directory() {
        let home = temporary_home();
        let directory = Directory::open(home.path()).unwrap();
        std::fs::create_dir(directory.local.join("vault.key")).unwrap();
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
            .open(directory.local.join("vault.db"))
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
            directory.local.join("vault.db"),
            directory.local.join("alternate.db"),
        )
        .unwrap();
        assert_eq!(directory.database().err(), Some(VaultError::UnsafeStorage));
    }
}

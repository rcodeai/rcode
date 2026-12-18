use std::ffi::OsStr;
use std::fs::File;
use std::io::{Read, Write};
use std::path::{Component, Path};

use rcode_vault_contract::VaultError;
use rustix::fs::{
    fchmod, fstat, fsync, mkdirat, open, openat, statat, AtFlags, FileType, Mode, OFlags, Stat,
};
use rustix::io::Errno;
use zeroize::Zeroizing;

fn directory_flags() -> OFlags {
    OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC
}
const FILE_MODE: Mode = Mode::from_bits_retain(0o600);
const DIRECTORY_MODE: Mode = Mode::from_bits_retain(0o700);
const KEY_SIZE: i64 = 32;

pub(crate) struct Directory {
    local: File,
}

impl Directory {
    pub(crate) fn open(home: &Path) -> Result<Self, VaultError> {
        let home = open_directory_path(home)?;
        verify_directory(&fstat(&home).map_err(map_errno)?, effective_uid())?;

        let rcode = open_child_directory(&home, ".rcode")?;
        let local = open_child_directory(&rcode, "local")?;
        Ok(Self { local })
    }

    pub(crate) fn ensure_key_absent(&self) -> Result<(), VaultError> {
        const NAME: &str = "vault.key";

        verify_private_directory(&self.local, effective_uid())?;
        match statat(&self.local, NAME, AtFlags::SYMLINK_NOFOLLOW) {
            Err(error) if error == Errno::NOENT => Ok(()),
            Ok(_) => Err(VaultError::UnsafeStorage),
            Err(error) => Err(map_errno(error)),
        }
    }
    pub(crate) fn database_absent(&self) -> Result<bool, VaultError> {
        verify_private_directory(&self.local, effective_uid())?;
        match statat(&self.local, "vault.db", AtFlags::SYMLINK_NOFOLLOW) {
            Err(error) if error == Errno::NOENT => Ok(true),
            Ok(_) => Ok(false),
            Err(error) => Err(map_errno(error)),
        }
    }


    pub(crate) fn database(&self) -> Result<(File, bool), VaultError> {
        const NAME: &str = "vault.db";
        verify_private_directory(&self.local, effective_uid())?;

        match statat(&self.local, NAME, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(_) => open_existing_database(&self.local),
            Err(error) if error == Errno::NOENT => {
                match openat(
                    &self.local,
                    NAME,
                    OFlags::RDWR
                        | OFlags::CREATE
                        | OFlags::EXCL
                        | OFlags::NOFOLLOW
                        | OFlags::CLOEXEC,
                    FILE_MODE,
                ) {
                    Ok(fd) => {
                        let file = File::from(fd);
                        let initial = fstat(&file).map_err(map_errno)?;
                        verify_new_file(&initial)?;
                        fchmod(&file, FILE_MODE).map_err(map_errno)?;
                        let created = fstat(&file).map_err(map_errno)?;
                        verify_private_file(&created, effective_uid())?;
                        verify_named_database(&self.local, NAME, &file)?;
                        fsync(&self.local).map_err(map_errno)?;
                        verify_named_database(&self.local, NAME, &file)?;
                        Ok((file, true))
                    }
                    Err(error) if error == Errno::EXIST => open_existing_database(&self.local),
                    Err(error) => Err(map_errno(error)),
                }
            }
            Err(error) => Err(map_errno(error)),
        }
    }

    pub(crate) fn sync(&self) -> Result<(), VaultError> {
        verify_private_directory(&self.local, effective_uid())?;
        fsync(&self.local).map_err(map_errno)
    }

    pub(crate) fn create_key(&self, key: &[u8; 32]) -> Result<(), VaultError> {
        const NAME: &str = "vault.key";

        verify_private_directory(&self.local, effective_uid())?;

        let fd = openat(
            &self.local,
            NAME,
            OFlags::WRONLY
                | OFlags::CREATE
                | OFlags::EXCL
                | OFlags::NOFOLLOW
                | OFlags::CLOEXEC,
            FILE_MODE,
        )
        .map_err(|error| {
            if error == Errno::EXIST {
                VaultError::UnsafeStorage
            } else {
                map_errno(error)
            }
        })?;
        let mut file = File::from(fd);
        let initial = fstat(&file).map_err(map_errno)?;
        verify_new_file(&initial)?;
        fchmod(&file, FILE_MODE).map_err(map_errno)?;
        file.write_all(key).map_err(map_io_error)?;
        file.sync_all().map_err(map_io_error)?;

        let created = fstat(&file).map_err(map_errno)?;
        verify_private_file(&created, effective_uid())?;
        if created.st_size != KEY_SIZE {
            return Err(VaultError::Corrupt);
        }
        verify_named_file(&self.local, NAME, &file, &created)?;
        fsync(&self.local).map_err(map_errno)?;
        verify_named_file(&self.local, NAME, &file, &created)
    }

    pub(crate) fn read_key(&self) -> Result<Zeroizing<[u8; 32]>, VaultError> {
        const NAME: &str = "vault.key";

        verify_private_directory(&self.local, effective_uid())?;

        let (mut file, before) = open_private_file(
            &self.local,
            NAME,
            OFlags::RDONLY | OFlags::NONBLOCK,
        )
        .map_err(|error| {
            if error == VaultError::Unavailable {
                VaultError::Corrupt
            } else {
                error
            }
        })?;
        if before.st_size != KEY_SIZE {
            return Err(VaultError::Corrupt);
        }

        let mut key = Zeroizing::new([0; 32]);
        file.read_exact(&mut *key).map_err(map_key_read_error)?;
        let mut trailing = Zeroizing::new([0; 1]);
        if file.read(&mut *trailing).map_err(map_io_error)? != 0 {
            return Err(VaultError::Corrupt);
        }

        verify_named_file(&self.local, NAME, &file, &before)?;
        Ok(key)
    }
}

fn open_directory_path(path: &Path) -> Result<File, VaultError> {
    if !path.is_absolute() {
        return Err(VaultError::UnsafeStorage);
    }

    let mut directory =
        File::from(open("/", directory_flags(), Mode::empty()).map_err(map_errno)?);
    let uid = effective_uid();
    verify_trusted_ancestor(&fstat(&directory).map_err(map_errno)?, uid)?;
    verify_ancestor_directory_acl(&directory)?;
    #[cfg(target_os = "macos")]
    let mut at_root = true;

    for component in path.components() {
        match component {
            Component::RootDir => {}
            Component::Normal(name) => {
                let named = statat(&directory, name, AtFlags::SYMLINK_NOFOLLOW)
                    .map_err(map_errno)?;
                if FileType::from_raw_mode(named.st_mode).is_symlink() {
                    #[cfg(target_os = "macos")]
                    {
                        if !at_root {
                            return Err(VaultError::UnsafeStorage);
                        }
                        directory = open_macos_system_alias(&directory, name, &named, uid)?;
                    }
                    #[cfg(not(target_os = "macos"))]
                    {
                        return Err(VaultError::UnsafeStorage);
                    }
                } else {
                    directory = open_trusted_child(&directory, name, uid)?;
                }
                #[cfg(target_os = "macos")]
                {
                    at_root = false;
                }
            }
            _ => return Err(VaultError::UnsafeStorage),
        }
    }

    Ok(directory)
}
fn open_trusted_child(parent: &File, name: &OsStr, uid: u32) -> Result<File, VaultError> {
    let named_before = statat(parent, name, AtFlags::SYMLINK_NOFOLLOW).map_err(map_errno)?;
    verify_trusted_ancestor(&named_before, uid)?;

    let fd = openat(parent, name, directory_flags(), Mode::empty()).map_err(map_errno)?;
    let directory = File::from(fd);
    let opened = fstat(&directory).map_err(map_errno)?;
    verify_trusted_ancestor(&opened, uid)?;
    let named_after = statat(parent, name, AtFlags::SYMLINK_NOFOLLOW).map_err(map_errno)?;
    verify_trusted_ancestor(&named_after, uid)?;
    if !same_directory_identity(&named_before, &opened)
        || !same_directory_identity(&opened, &named_after)
    {
        return Err(VaultError::UnsafeStorage);
    }
    verify_ancestor_directory_acl(&directory)?;
    Ok(directory)
}

#[cfg(target_os = "macos")]
fn open_macos_system_alias(
    parent: &File,
    name: &OsStr,
    link_before: &Stat,
    uid: u32,
) -> Result<File, VaultError> {
    let (relative_target, absolute_target, target_name): (&[u8], &[u8], &OsStr) =
        if name == OsStr::new("var") {
            (b"private/var", b"/private/var", OsStr::new("var"))
        } else if name == OsStr::new("tmp") {
            (b"private/tmp", b"/private/tmp", OsStr::new("tmp"))
        } else {
            return Err(VaultError::UnsafeStorage);
        };
    if !FileType::from_raw_mode(link_before.st_mode).is_symlink() || link_before.st_uid != 0 {
        return Err(VaultError::UnsafeStorage);
    }

    let root = File::from(open("/", directory_flags(), Mode::empty()).map_err(map_errno)?);
    let parent_stat = fstat(parent).map_err(map_errno)?;
    let root_stat = fstat(&root).map_err(map_errno)?;
    if !same_directory_identity(&parent_stat, &root_stat) {
        return Err(VaultError::UnsafeStorage);
    }
    let target = rustix::fs::readlinkat(parent, name, Vec::<u8>::new()).map_err(map_errno)?;
    if target.as_bytes() != relative_target && target.as_bytes() != absolute_target {
        return Err(VaultError::UnsafeStorage);
    }

    let private = open_trusted_child(parent, OsStr::new("private"), uid)?;
    let directory = open_trusted_child(&private, target_name, uid)?;
    let link_after = statat(parent, name, AtFlags::SYMLINK_NOFOLLOW).map_err(map_errno)?;
    let target_after = rustix::fs::readlinkat(parent, name, Vec::<u8>::new()).map_err(map_errno)?;
    if !same_symlink_identity(link_before, &link_after)
        || target_after.as_bytes() != target.as_bytes()
    {
        return Err(VaultError::UnsafeStorage);
    }
    Ok(directory)
}

#[cfg(target_os = "macos")]
fn same_symlink_identity(left: &Stat, right: &Stat) -> bool {
    left.st_dev == right.st_dev
        && left.st_ino == right.st_ino
        && left.st_uid == right.st_uid
        && left.st_mode == right.st_mode
}


fn open_child_directory(parent: &File, name: &str) -> Result<File, VaultError> {
    let created = match statat(parent, name, AtFlags::SYMLINK_NOFOLLOW) {
        Ok(_) => false,
        Err(error) if error == Errno::NOENT => match mkdirat(parent, name, DIRECTORY_MODE) {
            Ok(()) => true,
            Err(error) if error == Errno::EXIST => false,
            Err(error) => return Err(map_errno(error)),
        },
        Err(error) => return Err(map_errno(error)),
    };

    let fd = openat(parent, name, directory_flags(), Mode::empty()).map_err(map_errno)?;
    let directory = File::from(fd);
    let before = fstat(&directory).map_err(map_errno)?;
    verify_private_directory(&directory, effective_uid())?;
    verify_named_directory(parent, name, &directory, &before)?;

    if created {
        fchmod(&directory, DIRECTORY_MODE).map_err(map_errno)?;
        let secured = fstat(&directory).map_err(map_errno)?;
        verify_private_directory(&directory, effective_uid())?;
        verify_named_directory(parent, name, &directory, &secured)?;
        fsync(&directory).map_err(map_errno)?;
    }

    fsync(parent).map_err(map_errno)?;
    Ok(directory)
}

fn open_existing_database(directory: &File) -> Result<(File, bool), VaultError> {
    const NAME: &str = "vault.db";

    let (file, stat) = open_database_file(directory, NAME)?;
    if stat.st_size <= 0 {
        return Err(VaultError::Corrupt);
    }
    Ok((file, false))
}

fn open_database_file(directory: &File, name: &str) -> Result<(File, Stat), VaultError> {
    let named_before = statat(directory, name, AtFlags::SYMLINK_NOFOLLOW).map_err(map_errno)?;
    verify_private_file(&named_before, effective_uid())?;

    let fd = openat(
        directory,
        name,
        OFlags::RDWR | OFlags::NONBLOCK | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map_err(map_errno)?;
    let file = File::from(fd);
    let opened = fstat(&file).map_err(map_errno)?;
    verify_private_file(&opened, effective_uid())?;
    if !same_file_security(&named_before, &opened) {
        return Err(VaultError::UnsafeStorage);
    }

    let current = verify_named_database(directory, name, &file)?;
    Ok((file, current))
}

fn open_private_file(
    directory: &File,
    name: &str,
    access: OFlags,
) -> Result<(File, Stat), VaultError> {
    let named_before = statat(directory, name, AtFlags::SYMLINK_NOFOLLOW).map_err(map_errno)?;
    verify_private_file(&named_before, effective_uid())?;

    let fd = openat(
        directory,
        name,
        access | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map_err(map_errno)?;
    let file = File::from(fd);
    let opened = fstat(&file).map_err(map_errno)?;
    verify_private_file(&opened, effective_uid())?;
    if !same_file_state(&named_before, &opened) {
        return Err(VaultError::UnsafeStorage);
    }
    verify_named_file(directory, name, &file, &opened)?;
    Ok((file, opened))
}

fn verify_named_database(
    directory: &File,
    name: &str,
    file: &File,
) -> Result<Stat, VaultError> {
    verify_private_directory(directory, effective_uid())?;
    let opened = fstat(file).map_err(map_errno)?;
    let named = statat(directory, name, AtFlags::SYMLINK_NOFOLLOW).map_err(|error| {
        if error == Errno::NOENT {
            VaultError::UnsafeStorage
        } else {
            map_errno(error)
        }
    })?;
    verify_private_file(&opened, effective_uid())?;
    verify_private_file(&named, effective_uid())?;
    verify_private_file_acl(file)?;
    if !same_file_security(&opened, &named) {
        return Err(VaultError::UnsafeStorage);
    }
    Ok(opened)
}

fn verify_new_file(stat: &Stat) -> Result<(), VaultError> {
    let mode = stat.st_mode as u32 & 0o7777;
    if !FileType::from_raw_mode(stat.st_mode).is_file()
        || stat.st_uid as u32 != effective_uid()
        || stat.st_nlink != 1
        || mode & !0o600 != 0
    {
        return Err(VaultError::UnsafeStorage);
    }
    Ok(())
}

fn verify_private_file(stat: &Stat, uid: u32) -> Result<(), VaultError> {
    if !FileType::from_raw_mode(stat.st_mode).is_file()
        || stat.st_uid as u32 != uid
        || stat.st_nlink != 1
        || (stat.st_mode as u32 & 0o7777) != 0o600
    {
        return Err(VaultError::UnsafeStorage);
    }
    Ok(())
}

fn verify_named_file(
    directory: &File,
    name: &str,
    file: &File,
    expected: &Stat,
) -> Result<(), VaultError> {
    let opened = fstat(file).map_err(map_errno)?;
    let named = statat(directory, name, AtFlags::SYMLINK_NOFOLLOW).map_err(map_errno)?;
    if !same_file_state(expected, &opened) || !same_file_state(expected, &named) {
        return Err(VaultError::UnsafeStorage);
    }
    verify_private_file_acl(file)
}

fn verify_directory(stat: &Stat, uid: u32) -> Result<(), VaultError> {
    let mode = stat.st_mode as u32 & 0o7777;
    if !FileType::from_raw_mode(stat.st_mode).is_dir()
        || stat.st_uid as u32 != uid
        || mode & 0o022 != 0
        || mode & 0o7000 != 0
    {
        return Err(VaultError::UnsafeStorage);
    }
    Ok(())
}

fn verify_private_directory(directory: &File, uid: u32) -> Result<(), VaultError> {
    verify_directory(&fstat(directory).map_err(map_errno)?, uid)?;
    verify_private_directory_acl(directory)
}

fn verify_trusted_ancestor(stat: &Stat, uid: u32) -> Result<(), VaultError> {
    let owner = stat.st_uid as u32;
    let mode = stat.st_mode as u32 & 0o7777;
    let root_sticky = owner == 0 && mode & 0o1000 != 0;
    if !FileType::from_raw_mode(stat.st_mode).is_dir()
        || (owner != 0 && owner != uid)
        || mode & 0o6000 != 0
        || (mode & 0o022 != 0 && !root_sticky)
    {
        return Err(VaultError::UnsafeStorage);
    }
    Ok(())
}

fn verify_named_directory(
    parent: &File,
    name: &str,
    directory: &File,
    expected: &Stat,
) -> Result<(), VaultError> {
    let opened = fstat(directory).map_err(map_errno)?;
    let named = statat(parent, name, AtFlags::SYMLINK_NOFOLLOW).map_err(map_errno)?;
    verify_private_directory(directory, effective_uid())?;
    verify_directory(&named, effective_uid())?;
    if !same_directory_identity(expected, &opened)
        || !same_directory_identity(expected, &named)
    {
        return Err(VaultError::UnsafeStorage);
    }
    Ok(())
}

fn same_directory_identity(left: &Stat, right: &Stat) -> bool {
    left.st_dev == right.st_dev && left.st_ino == right.st_ino
}

fn same_file_security(left: &Stat, right: &Stat) -> bool {
    left.st_dev == right.st_dev
        && left.st_ino == right.st_ino
        && left.st_mode == right.st_mode
        && left.st_uid == right.st_uid
        && left.st_gid == right.st_gid
        && left.st_nlink == right.st_nlink
}

fn same_file_state(left: &Stat, right: &Stat) -> bool {
    left.st_dev == right.st_dev
        && left.st_ino == right.st_ino
        && left.st_mode == right.st_mode
        && left.st_uid == right.st_uid
        && left.st_gid == right.st_gid
        && left.st_nlink == right.st_nlink
        && left.st_size == right.st_size
        && left.st_mtime == right.st_mtime
        && left.st_mtime_nsec == right.st_mtime_nsec
        && left.st_ctime == right.st_ctime
        && left.st_ctime_nsec == right.st_ctime_nsec
}

fn effective_uid() -> u32 {
    rustix::process::geteuid().as_raw() as u32
}
#[cfg(target_os = "macos")]
    #[allow(unsafe_code)]
mod macos_acl {
    use std::ffi::{c_int, c_void};
    use std::fs::File;
    use std::io;
    use std::os::fd::AsRawFd;
    use std::ptr::{self, NonNull};

    use super::VaultError;

    const ACL_TYPE_EXTENDED: c_int = 0x100;
    const ACL_FIRST_ENTRY: c_int = 0;
    const ACL_NEXT_ENTRY: c_int = -1;
    const ACL_MAX_ENTRIES: usize = 128;
    const ACL_EXTENDED_ALLOW: u32 = 1;
    const ACL_EXTENDED_DENY: u32 = 2;
    pub(super) const READ_ONLY_PERMISSIONS: u64 =
        (1 << 1) | (1 << 3) | (1 << 7) | (1 << 9) | (1 << 11);

    #[derive(Clone, Copy)]
    pub(super) struct Entry {
        pub(super) tag: u32,
        pub(super) permissions: u64,
    }

    struct Acl(NonNull<c_void>);

    impl Drop for Acl {
        fn drop(&mut self) {
            // SAFETY: this pointer is the owned ACL returned by `acl_get_fd_np`.
            let _ = unsafe { acl_free(self.0.as_ptr()) };
        }
    }

    unsafe extern "C" {
        fn acl_get_fd_np(fd: c_int, acl_type: c_int) -> *mut c_void;
        fn acl_valid(acl: *mut c_void) -> c_int;
        fn acl_get_entry(acl: *mut c_void, entry_id: c_int, entry: *mut *mut c_void) -> c_int;
        fn acl_get_tag_type(entry: *mut c_void, tag: *mut c_int) -> c_int;
        fn acl_get_permset_mask_np(entry: *mut c_void, mask: *mut u64) -> c_int;
        fn acl_free(object: *mut c_void) -> c_int;
    }

    pub(super) fn read(file: &File) -> Result<Vec<Entry>, VaultError> {
        // SAFETY: `file` keeps this descriptor live for the complete synchronous query.
        let pointer = unsafe { acl_get_fd_np(file.as_raw_fd(), ACL_TYPE_EXTENDED) };
        let Some(pointer) = NonNull::new(pointer) else {
            return if io::Error::last_os_error().kind() == io::ErrorKind::NotFound {
                Ok(Vec::new())
            } else {
                Err(VaultError::UnsafeStorage)
            };
        };
        let acl = Acl(pointer);
        // SAFETY: `acl` owns a live native ACL object for this call.
        if unsafe { acl_valid(acl.0.as_ptr()) } != 0 {
            return Err(VaultError::UnsafeStorage);
        }

        let mut entries = Vec::with_capacity(8);
        for index in 0..=ACL_MAX_ENTRIES {
            let mut entry = ptr::null_mut();
            let entry_id = if index == 0 {
                ACL_FIRST_ENTRY
            } else {
                ACL_NEXT_ENTRY
            };
            // SAFETY: `acl` remains live and `entry` points to writable storage.
            if unsafe { acl_get_entry(acl.0.as_ptr(), entry_id, &mut entry) } != 0 {
                return if io::Error::last_os_error().kind() == io::ErrorKind::InvalidInput {
                    Ok(entries)
                } else {
                    Err(VaultError::UnsafeStorage)
                };
            }
            if index == ACL_MAX_ENTRIES || entry.is_null() {
                return Err(VaultError::UnsafeStorage);
            }

            let mut tag = 0;
            let mut permissions = 0;
            // SAFETY: `entry` is owned by the live ACL; output pointers are valid.
            if unsafe { acl_get_tag_type(entry, &mut tag) } != 0
                || unsafe { acl_get_permset_mask_np(entry, &mut permissions) } != 0
            {
                return Err(VaultError::UnsafeStorage);
            }
            entries.push(Entry {
                tag: tag as u32,
                permissions,
            });
        }
        Err(VaultError::UnsafeStorage)
    }

    pub(super) fn is_allow(entry: &Entry) -> bool {
        entry.tag == ACL_EXTENDED_ALLOW
    }

    pub(super) fn is_deny(entry: &Entry) -> bool {
        entry.tag == ACL_EXTENDED_DENY
    }
}

#[cfg(target_os = "macos")]
fn verify_private_file_acl(file: &File) -> Result<(), VaultError> {
    if macos_acl::read(file)?.iter().any(|entry| {
        (!macos_acl::is_allow(entry) && !macos_acl::is_deny(entry))
            || (macos_acl::is_allow(entry) && entry.permissions != 0)
    }) {
        return Err(VaultError::UnsafeStorage);
    }
    Ok(())
}

#[cfg(not(target_os = "macos"))]
fn verify_private_file_acl(_: &File) -> Result<(), VaultError> {
    Ok(())
}

#[cfg(target_os = "macos")]
fn verify_private_directory_acl(directory: &File) -> Result<(), VaultError> {
    if macos_acl::read(directory)?.iter().any(|entry| {
        (!macos_acl::is_allow(entry) && !macos_acl::is_deny(entry))
            || (macos_acl::is_allow(entry) && entry.permissions != 0)
    }) {
        return Err(VaultError::UnsafeStorage);
    }
    Ok(())
}

#[cfg(not(target_os = "macos"))]
fn verify_private_directory_acl(_: &File) -> Result<(), VaultError> {
    Ok(())
}

#[cfg(target_os = "macos")]
fn verify_ancestor_directory_acl(directory: &File) -> Result<(), VaultError> {
    if macos_acl::read(directory)?.iter().any(|entry| {
        (!macos_acl::is_allow(entry) && !macos_acl::is_deny(entry))
            || (macos_acl::is_allow(entry)
                && entry.permissions & !macos_acl::READ_ONLY_PERMISSIONS != 0)
    }) {
        return Err(VaultError::UnsafeStorage);
    }
    Ok(())
}

#[cfg(not(target_os = "macos"))]
fn verify_ancestor_directory_acl(_: &File) -> Result<(), VaultError> {
    Ok(())
}


fn map_key_read_error(error: std::io::Error) -> VaultError {
    if error.kind() == std::io::ErrorKind::UnexpectedEof {
        VaultError::Corrupt
    } else {
        map_io_error(error)
    }
}

fn map_io_error(error: std::io::Error) -> VaultError {
    match error.kind() {
        std::io::ErrorKind::NotFound => VaultError::Unavailable,
        std::io::ErrorKind::PermissionDenied => VaultError::Denied,
        std::io::ErrorKind::WouldBlock => VaultError::Busy,
        std::io::ErrorKind::Unsupported => VaultError::Unavailable,
        _ => VaultError::Io,
    }
}

fn map_errno(error: Errno) -> VaultError {
    if error == Errno::ACCESS || error == Errno::PERM || error == Errno::ROFS {
        VaultError::Denied
    } else if error == Errno::AGAIN || error == Errno::BUSY {
        VaultError::Busy
    } else if error == Errno::LOOP || error == Errno::NOTDIR || error == Errno::EXIST {
        VaultError::UnsafeStorage
    } else if error == Errno::NOENT || error == Errno::NOTSUP {
        VaultError::Unavailable
    } else {
        VaultError::Io
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::io::Write;
    use std::os::unix::fs::{symlink, PermissionsExt};
    use std::path::{Path, PathBuf};
    use std::sync::{Arc, Barrier};

    use super::Directory;

    fn home(temp: &tempfile::TempDir) -> PathBuf {
        let home = temp.path().join("home");
        fs::create_dir(&home).expect("create isolated home");
        set_mode(&home, 0o700);
        home
    }

    fn set_mode(path: &Path, mode: u32) {
        let mut permissions = fs::metadata(path).expect("metadata").permissions();
        permissions.set_mode(mode);
        fs::set_permissions(path, permissions).expect("set mode");
    }

    #[test]
    fn creates_private_directories_and_files() {
        let temp = tempfile::tempdir().expect("temporary directory");
        let home = home(&temp);
        let directory = Directory::open(&home).expect("open vault directory");
        assert!(directory.ensure_key_absent().is_ok());
        assert!(directory.database_absent().expect("database is absent"));

        let local = home.join(".rcode/local");

        assert_eq!(fs::metadata(home.join(".rcode")).unwrap().permissions().mode() & 0o7777, 0o700);
        assert_eq!(fs::metadata(&local).unwrap().permissions().mode() & 0o7777, 0o700);

        let (_database, fresh) = directory.database().expect("create database file");
        assert!(fresh);
        assert_eq!(fs::metadata(local.join("vault.db")).unwrap().permissions().mode() & 0o7777, 0o600);
        assert!(!directory
            .database_absent()
            .expect("database is present"));


        directory.create_key(&[0x5a; 32]).expect("create key file");
        assert!(directory.ensure_key_absent().is_err());
        assert_eq!(fs::metadata(local.join("vault.key")).unwrap().permissions().mode() & 0o7777, 0o600);
    }

    #[test]
    fn orphaned_key_entry_prevents_absence_confirmation() {
        let temp = tempfile::tempdir().expect("temporary directory");
        let home = home(&temp);
        let directory = Directory::open(&home).expect("open vault directory");
        let path = home.join(".rcode/local/vault.key");
        fs::write(&path, b"malformed orphan").expect("create orphaned key");
        set_mode(&path, 0o600);

        assert!(!home.join(".rcode/local/vault.db").exists());
        assert!(directory.ensure_key_absent().is_err());
    }

    #[test]
    fn database_creation_is_exclusive_and_rejects_empty_reopen() {
        let temp = tempfile::tempdir().expect("temporary directory");
        let home = home(&temp);
        let directory = Directory::open(&home).expect("open vault directory");
        let (database, fresh) = directory.database().expect("create database");
        assert!(fresh);
        drop(database);
        assert!(Directory::open(&home)
            .expect("reopen vault directory")
            .database()
            .is_err());

        assert!(!directory.database_absent().expect("database is present"));

        fs::remove_file(home.join(".rcode/local/vault.db")).expect("remove isolated database");
        let (mut database, fresh) = directory.database().expect("create database again");
        assert!(fresh);
        database.write_all(b"initialized").expect("write database marker");
        database.sync_all().expect("sync database file");
        directory.sync().expect("sync database directory");
        drop(database);
        assert!(!directory
            .database_absent()
            .expect("database is present"));

        let (_, fresh) = directory.database().expect("open initialized database");
        assert!(!fresh);
    }

    #[test]
    fn key_creation_never_replaces_an_existing_key() {
        let temp = tempfile::tempdir().expect("temporary directory");
        let home = home(&temp);
        let directory = Directory::open(&home).expect("open vault directory");
        let first = [0x11; 32];
        let second = [0x22; 32];

        directory.create_key(&first).expect("create key");
        assert!(directory.create_key(&second).is_err());
        assert_eq!(*directory.read_key().expect("read original key"), first);
    }

    #[test]
    fn concurrent_key_creation_has_one_winner() {
        let temp = tempfile::tempdir().expect("temporary directory");
        let home = home(&temp);
        Directory::open(&home).expect("create vault directory");
        let barrier = Arc::new(Barrier::new(2));
        let home_a = home.clone();
        let home_b = home.clone();
        let barrier_a = Arc::clone(&barrier);
        let barrier_b = Arc::clone(&barrier);

        let (first, second) = std::thread::scope(|scope| {
            let first = scope.spawn(move || {
                let directory = Directory::open(&home_a).expect("open first directory");
                barrier_a.wait();
                directory.create_key(&[0x31; 32])
            });
            let second = scope.spawn(move || {
                let directory = Directory::open(&home_b).expect("open second directory");
                barrier_b.wait();
                directory.create_key(&[0x42; 32])
            });
            (first.join().expect("first worker"), second.join().expect("second worker"))
        });

        assert_ne!(first.is_ok(), second.is_ok());
        let stored = Directory::open(&home)
            .expect("reopen vault directory")
            .read_key()
            .expect("read winning key");
        assert!(*stored == [0x31; 32] || *stored == [0x42; 32]);
    }

    #[test]
    fn group_or_world_writable_storage_directory_is_rejected() {
        let temp = tempfile::tempdir().expect("temporary directory");
        let home = home(&temp);
        let rcode = home.join(".rcode");
        fs::create_dir(&rcode).expect("create application directory");
        set_mode(&rcode, 0o722);

        assert!(Directory::open(&home).is_err());
        assert!(!rcode.join("local").exists());
    }
    #[test]
    fn symlinked_home_ancestor_is_rejected_without_following() {
        let temp = tempfile::tempdir().expect("temporary directory");
        let real = temp.path().join("real");
        fs::create_dir(&real).expect("create real parent");
        let real_home = real.join("home");
        fs::create_dir(&real_home).expect("create real home");
        set_mode(&real_home, 0o700);
        let link = temp.path().join("home-link");
        symlink(&real, &link).expect("link parent");

        assert!(Directory::open(&link.join("home")).is_err());
        assert!(!real_home.join(".rcode").exists());
    }

    #[test]
    fn attacker_writable_home_ancestor_is_rejected() {
        let temp = tempfile::tempdir().expect("temporary directory");
        let shared = temp.path().join("shared");
        fs::create_dir(&shared).expect("create shared ancestor");
        let home = shared.join("home");
        fs::create_dir(&home).expect("create home");
        set_mode(&home, 0o700);
        set_mode(&shared, 0o777);

        assert!(Directory::open(&home).is_err());
        assert!(!home.join(".rcode").exists());
    }


    #[test]
    fn database_with_permissive_mode_is_rejected() {
        let temp = tempfile::tempdir().expect("temporary directory");
        let home = home(&temp);
        let directory = Directory::open(&home).expect("open vault directory");
        let (mut database, fresh) = directory.database().expect("create database");
        assert!(fresh);
        database.write_all(b"initialized").expect("initialize database");
        database.sync_all().expect("sync database file");
        directory.sync().expect("sync database directory");
        drop(database);

        let path = home.join(".rcode/local/vault.db");
        set_mode(&path, 0o644);
        assert!(directory.database().is_err());
    }

    #[test]
    fn hard_linked_database_is_rejected() {
        let temp = tempfile::tempdir().expect("temporary directory");
        let home = home(&temp);
        let directory = Directory::open(&home).expect("open vault directory");
        let (mut database, fresh) = directory.database().expect("create database");
        assert!(fresh);
        database.write_all(b"initialized").expect("initialize database");
        database.sync_all().expect("sync database file");
        directory.sync().expect("sync database directory");
        drop(database);
        fs::hard_link(
            home.join(".rcode/local/vault.db"),
            home.join(".rcode/local/database-copy"),
        )
        .expect("create hard link");

        assert!(directory.database().is_err());
    }

    #[test]
    fn symlinked_storage_directories_are_rejected() {
        let temp = tempfile::tempdir().expect("temporary directory");
        let first_home = home(&temp);
        let external = temp.path().join("external");
        fs::create_dir(&external).expect("create external directory");
        symlink(&external, first_home.join(".rcode")).expect("link application directory");
        assert!(Directory::open(&first_home).is_err());
        assert!(!external.join("local").exists());

        let temp = tempfile::tempdir().expect("temporary directory");
        let home = home(&temp);
        let rcode = home.join(".rcode");
        fs::create_dir(&rcode).expect("create application directory");
        set_mode(&rcode, 0o700);
        let external = temp.path().join("external");
        fs::create_dir(&external).expect("create external directory");
        symlink(&external, rcode.join("local")).expect("link local directory");
        assert!(Directory::open(&home).is_err());
        assert!(!external.join("vault.db").exists());
    }

    #[test]
    fn symlinked_database_and_key_are_rejected_without_touching_targets() {
        let temp = tempfile::tempdir().expect("temporary directory");
        let home = home(&temp);
        let directory = Directory::open(&home).expect("open vault directory");
        let target = temp.path().join("target");
        fs::write(&target, b"untouched").expect("create target");
        set_mode(&target, 0o600);

        symlink(&target, home.join(".rcode/local/vault.db")).expect("link database");
        assert!(directory.database().is_err());
        assert!(!directory
            .database_absent()
            .expect("symlink is an existing database entry"));

        symlink(&target, home.join(".rcode/local/vault.key")).expect("link key");
        assert!(directory.ensure_key_absent().is_err());
        assert!(directory.read_key().is_err());
        assert!(directory.create_key(&[0xa5; 32]).is_err());
        assert_eq!(fs::read(target).expect("read unchanged target"), b"untouched");
    }

    #[test]
    fn hard_linked_key_is_rejected() {
        let temp = tempfile::tempdir().expect("temporary directory");
        let home = home(&temp);
        let directory = Directory::open(&home).expect("open vault directory");
        directory.create_key(&[0x6b; 32]).expect("create key");
        fs::hard_link(
            home.join(".rcode/local/vault.key"),
            home.join(".rcode/local/key-copy"),
        )
        .expect("create hard link");

        assert!(directory.read_key().is_err());
    }
    #[cfg(target_os = "macos")]
    #[test]
    fn accepts_the_macos_var_alias_for_a_temporary_home() {
        let temp = tempfile::tempdir().expect("temporary directory");
        let physical = fs::canonicalize(temp.path()).expect("canonical temporary directory");
        let suffix = physical
            .strip_prefix("/private/var")
            .or_else(|_| physical.strip_prefix("/var"))
            .expect("macOS temporary directory under /var");
        let home = Path::new("/var").join(suffix).join("home");
        fs::create_dir(&home).expect("create aliased home");
        set_mode(&home, 0o700);

        Directory::open(&home).expect("open home through system /var alias");
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn rejects_acl_grants_on_private_files() {
        let temp = tempfile::tempdir().expect("temporary directory");
        let home = home(&temp);
        Directory::open(&home).expect("open vault directory");
        let path = home.join(".rcode/local/acl-test");
        fs::write(&path, b"secret").expect("create private test file");
        set_mode(&path, 0o600);
        exacl::setfacl(
            &[path.as_path()],
            &[exacl::AclEntry::allow_user(
                "root",
                exacl::Perm::READ,
                None,
            )],
            None,
        )
        .expect("set ACL grant");

        let file = fs::File::open(&path).expect("open ACL test file");
        assert!(super::verify_private_file_acl(&file).is_err());
    }
}

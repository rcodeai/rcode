#[cfg(unix)]
#[path = "files/unix.rs"]
mod unix;
#[cfg(windows)]
#[path = "files/windows.rs"]
mod windows;

#[cfg(unix)]
pub(crate) use unix::Directory;
#[cfg(windows)]
pub(crate) use windows::Directory;

#[cfg(not(any(unix, windows)))]
compile_error!("rcode-vault storage is supported only on Unix and Windows");

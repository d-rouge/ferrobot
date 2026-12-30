#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]
#![deny(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    clippy::todo,
    clippy::unimplemented,
    clippy::indexing_slicing
)]

//! Bind or connect under an already-open, validated directory. The descriptor
//! anchors resolution if an ancestor or the directory's name is replaced.
use rustix::fs::{Mode, OFlags};
use std::{
    fs::{File, Permissions},
    io,
    os::{
        fd::AsRawFd,
        unix::fs::{FileTypeExt, MetadataExt, PermissionsExt},
    },
    path::{Path, PathBuf},
};

fn denied() -> io::Error {
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        "invalid socket configuration",
    )
}

/// The owner and optional shared group are supplied by the operator's profile.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DirectoryPolicy {
    pub owner_uid: u32,
    pub shared_gid: Option<u32>,
}

pub fn current_uid() -> u32 {
    rustix::process::geteuid().as_raw()
}

/// Keeps the directory descriptor open while `path()` is used for bind/connect.
pub struct SocketPath {
    _directory: File,
    path: PathBuf,
    policy: DirectoryPolicy,
}

impl SocketPath {
    pub fn prepare(path: &Path, policy: DirectoryPolicy) -> io::Result<Self> {
        if !path.is_absolute() {
            return Err(denied());
        }
        let parent = path.parent().ok_or_else(denied)?;
        let file = path.file_name().ok_or_else(denied)?;
        // O_PATH needs traversal, not directory read permission, for a peer
        // that is allowed to connect but not list the private directory.
        let flags = OFlags::PATH | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
        let fd = rustix::fs::open(parent, flags, Mode::empty()).map_err(io::Error::from)?;
        let directory = File::from(fd);
        let metadata = directory.metadata()?;
        if !metadata.is_dir() || metadata.uid() != policy.owner_uid {
            return Err(denied());
        }
        match policy.shared_gid {
            None if metadata.mode() & 0o077 == 0 => {}
            Some(gid)
                if metadata.gid() == gid
                    && metadata.mode() & 0o2000 != 0
                    && metadata.mode() & 0o077 == 0o010 => {}
            _ => return Err(denied()),
        }
        let resolved = PathBuf::from(format!("/proc/self/fd/{}", directory.as_raw_fd())).join(file);
        Ok(Self {
            _directory: directory,
            path: resolved,
            policy,
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    fn expected_mode(&self) -> u32 {
        if self.policy.shared_gid.is_some() {
            0o660
        } else {
            0o600
        }
    }

    /// Check a socket created by the caller before granting permissions.
    pub fn secure_new_socket(&self) -> io::Result<()> {
        let metadata = std::fs::symlink_metadata(&self.path)?;
        if !metadata.file_type().is_socket()
            || metadata.uid() != self.policy.owner_uid
            || self
                .policy
                .shared_gid
                .is_some_and(|gid| metadata.gid() != gid)
        {
            return Err(denied());
        }
        std::fs::set_permissions(&self.path, Permissions::from_mode(self.expected_mode()))?;
        self.verify_socket()
    }

    pub fn verify_socket(&self) -> io::Result<()> {
        let metadata = std::fs::symlink_metadata(&self.path)?;
        if !metadata.file_type().is_socket()
            || metadata.uid() != self.policy.owner_uid
            || metadata.mode() & 0o777 != self.expected_mode()
            || self
                .policy
                .shared_gid
                .is_some_and(|gid| metadata.gid() != gid)
        {
            return Err(denied());
        }
        Ok(())
    }
}

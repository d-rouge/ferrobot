#![cfg(target_os = "linux")]
#![allow(clippy::unwrap_used, clippy::expect_used)]

use control_socket::{current_uid, DirectoryPolicy, SocketPath};
use std::{
    os::unix::{
        fs::{symlink, PermissionsExt},
        net::UnixListener,
    },
    path::Path,
};

fn private(dir: &Path) {
    std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700)).unwrap();
}

#[test]
fn prepared_path_stays_anchored_when_directory_name_is_replaced() {
    let root = tempfile::tempdir().unwrap();
    let original = root.path().join("original");
    let moved = root.path().join("moved");
    std::fs::create_dir(&original).unwrap();
    private(&original);
    let socket = SocketPath::prepare(
        &original.join("test.sock"),
        DirectoryPolicy {
            owner_uid: current_uid(),
            shared_gid: None,
        },
    )
    .unwrap();
    std::fs::rename(&original, &moved).unwrap();
    std::fs::create_dir(&original).unwrap();
    private(&original);
    let _listener = UnixListener::bind(socket.path()).unwrap();
    socket.secure_new_socket().unwrap();
    assert!(moved.join("test.sock").exists());
    assert!(!original.join("test.sock").exists());
}

#[test]
fn rejects_unsafe_directory_symlink_and_non_socket() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("private");
    std::fs::create_dir(&dir).unwrap();
    let policy = DirectoryPolicy {
        owner_uid: current_uid(),
        shared_gid: None,
    };
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755)).unwrap();
    assert!(SocketPath::prepare(&dir.join("s"), policy).is_err());
    private(&dir);
    symlink(&dir, root.path().join("alias")).unwrap();
    assert!(SocketPath::prepare(&root.path().join("alias/s"), policy).is_err());
    let socket = SocketPath::prepare(&dir.join("s"), policy).unwrap();
    std::fs::write(dir.join("s"), b"not-a-socket").unwrap();
    assert!(socket.verify_socket().is_err());
    assert!(socket.secure_new_socket().is_err());
}

#[test]
fn shared_directory_requires_setgid_group_traversal_and_no_group_write() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("shared");
    std::fs::create_dir(&dir).unwrap();
    let gid = rustix::process::getegid().as_raw();
    let policy = DirectoryPolicy {
        owner_uid: current_uid(),
        shared_gid: Some(gid),
    };
    for mode in [0o710, 0o2770, 0o2711] {
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(mode)).unwrap();
        assert!(SocketPath::prepare(&dir.join("s"), policy).is_err());
    }
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o2710)).unwrap();
    let socket = SocketPath::prepare(&dir.join("s"), policy).unwrap();
    let _listener = UnixListener::bind(socket.path()).unwrap();
    socket.secure_new_socket().unwrap();
    assert_eq!(
        std::fs::metadata(dir.join("s"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o660
    );
    socket.verify_socket().unwrap();
}

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]

use serde_json::{json, Value};
mod demo;
mod operations;
mod research;
mod runtime;

use std::{os::unix::fs::PermissionsExt, process::Stdio, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::{Child, ChildStdin, ChildStdout, Command},
};

fn binary() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_roboperp-mcp"));
    command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    command
}

async fn wait_for_socket(path: &std::path::Path, child: &mut Child) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if path.exists() {
                break;
            }
            assert!(
                child.try_wait().unwrap().is_none(),
                "server exited before binding"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("socket startup timed out");
}

async fn send(input: &mut ChildStdin, request: Value) {
    input
        .write_all(format!("{request}\n").as_bytes())
        .await
        .unwrap();
}

async fn recv(output: &mut BufReader<ChildStdout>) -> Value {
    let mut line = String::new();
    let n = tokio::time::timeout(Duration::from_secs(5), output.read_line(&mut line))
        .await
        .unwrap()
        .unwrap();
    assert!(n > 0);
    serde_json::from_str(&line).unwrap()
}

fn modern_meta(version: &str) -> Value {
    json!({"io.modelcontextprotocol/protocolVersion":version,"io.modelcontextprotocol/clientInfo":{"name":"independent-client","version":"1"},"io.modelcontextprotocol/clientCapabilities":{}})
}

#[tokio::test]
async fn stdio_bridge_uses_persistent_same_uid_server_and_empty_catalog() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let path = dir.path().join("gateway.sock");
    let mut server = binary().arg("serve").arg(&path).spawn().unwrap();
    wait_for_socket(&path, &mut server).await;
    assert_eq!(
        std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    let mut client = binary().arg("connect").arg(&path).spawn().unwrap();
    let mut input = client.stdin.take().unwrap();
    let mut output = BufReader::new(client.stdout.take().unwrap());
    send(&mut input, json!({"jsonrpc":"2.0","id":1,"method":"server/discover","params":{"_meta":modern_meta("2026-07-28")}})).await;
    let response = recv(&mut output).await;
    assert_eq!(response["id"], 1);
    let versions = response["result"]["supportedVersions"].as_array().unwrap();
    assert_eq!(versions, &vec![json!("2026-07-28"), json!("2025-11-25")]);
    send(&mut input, json!({"jsonrpc":"2.0","id":2,"method":"tools/list","params":{"_meta":modern_meta("2026-07-28")}})).await;
    assert_eq!(recv(&mut output).await["result"]["tools"], json!([]));
    send(&mut input, json!({"jsonrpc":"2.0","id":3,"method":"tools/list","params":{"_meta":modern_meta("1900-01-01")}})).await;
    assert_eq!(recv(&mut output).await["error"]["code"], -32022);
    drop(input);
    assert!(tokio::time::timeout(Duration::from_secs(5), client.wait())
        .await
        .unwrap()
        .unwrap()
        .success());
    assert!(
        server.try_wait().unwrap().is_none(),
        "server must outlive client"
    );
    server.kill().await.unwrap();
}

#[tokio::test]
async fn server_rejects_non_private_directory_and_never_replaces_existing_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("gateway.sock");
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o755)).unwrap();
    let output = binary().arg("serve").arg(&path).output().await.unwrap();
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    assert!(!path.exists());
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    std::fs::write(&path, b"existing").unwrap();
    let output = binary().arg("serve").arg(&path).output().await.unwrap();
    assert!(!output.status.success());
    assert_eq!(std::fs::read(path).unwrap(), b"existing");
}

#[tokio::test]
async fn legacy_initialization_is_supported_and_unknown_version_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let path = dir.path().join("gateway.sock");
    let mut server = binary().arg("serve").arg(&path).spawn().unwrap();
    wait_for_socket(&path, &mut server).await;
    for (version, valid) in [("2025-11-25", true), ("1900-01-01", false)] {
        let mut client = binary().arg("connect").arg(&path).spawn().unwrap();
        let mut input = client.stdin.take().unwrap();
        let mut output = BufReader::new(client.stdout.take().unwrap());
        send(&mut input, json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":version,"capabilities":{},"clientInfo":{"name":"independent-client","version":"1"}}})).await;
        let response = recv(&mut output).await;
        if valid {
            assert_eq!(response["result"]["protocolVersion"], version);
            send(
                &mut input,
                json!({"jsonrpc":"2.0","method":"notifications/initialized"}),
            )
            .await;
            send(
                &mut input,
                json!({"jsonrpc":"2.0","id":2,"method":"tools/list"}),
            )
            .await;
            assert_eq!(recv(&mut output).await["result"]["tools"], json!([]));
        } else {
            assert_eq!(response["error"]["code"], -32022, "{response}");
        }
        drop(input);
        assert!(tokio::time::timeout(Duration::from_secs(5), client.wait())
            .await
            .unwrap()
            .unwrap()
            .success());
    }
    server.kill().await.unwrap();
}

#[tokio::test]
async fn oversize_request_does_not_prevent_a_subsequent_valid_request() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let path = dir.path().join("gateway.sock");
    let mut server = binary().arg("serve").arg(&path).spawn().unwrap();
    wait_for_socket(&path, &mut server).await;
    let mut client = binary().arg("connect").arg(&path).spawn().unwrap();
    let mut input = client.stdin.take().unwrap();
    let mut output = BufReader::new(client.stdout.take().unwrap());
    send(&mut input, json!({"jsonrpc":"2.0","id":1,"method":"tools/list","params":{"_meta":modern_meta("2026-07-28"),"padding":"x".repeat(1_048_576)}})).await;
    send(&mut input, json!({"jsonrpc":"2.0","id":2,"method":"tools/list","params":{"_meta":modern_meta("2026-07-28")}})).await;
    let mut seen_valid = false;
    for _ in 0..2 {
        let response = recv(&mut output).await;
        if response["id"] == 2 {
            assert_eq!(response["result"]["tools"], json!([]));
            seen_valid = true;
            break;
        }
        assert_eq!(response["id"], 1);
        assert!(response.get("error").is_some());
    }
    assert!(seen_valid);
    drop(input);
    assert!(tokio::time::timeout(Duration::from_secs(5), client.wait())
        .await
        .unwrap()
        .unwrap()
        .success());
    server.kill().await.unwrap();
}

#[tokio::test]
async fn connector_rejects_socket_with_broad_permissions() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let path = dir.path().join("gateway.sock");
    let mut server = binary().arg("serve").arg(&path).spawn().unwrap();
    wait_for_socket(&path, &mut server).await;
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o666)).unwrap();
    let output = binary().arg("connect").arg(&path).output().await.unwrap();
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    assert!(!String::from_utf8_lossy(&output.stderr).contains(path.to_str().unwrap()));
    server.kill().await.unwrap();
}

#[tokio::test]
async fn connector_exits_on_server_disconnect_while_stdin_remains_open() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let socket = dir.path().join("gateway.sock");
    let mut server = binary().arg("serve").arg(&socket).spawn().unwrap();
    wait_for_socket(&socket, &mut server).await;
    let mut client = binary().arg("connect").arg(&socket).spawn().unwrap();
    let mut stdin = client.stdin.take().unwrap();
    let mut stdout = BufReader::new(client.stdout.take().unwrap());
    send(&mut stdin, json!({"jsonrpc":"2.0","id":1,"method":"tools/list","params":{"_meta":modern_meta("2026-07-28")}})).await;
    assert_eq!(recv(&mut stdout).await["result"]["tools"], json!([]));
    server.kill().await.unwrap();
    let status = tokio::time::timeout(Duration::from_secs(3), client.wait())
        .await
        .unwrap()
        .unwrap();
    assert!(status.success());
    drop(stdin);
}

#[tokio::test]
async fn isolated_demo_gateway_rejects_unlisted_uid_and_wrong_owner() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o2710)).unwrap();
    let socket = dir.path().join("gateway.sock");
    let runtime = dir.path().join("unused.sock");
    let uid = rustix::process::geteuid().as_raw();
    let gid = rustix::process::getegid().as_raw();
    let mut server = binary()
        .arg("serve-demo-isolated")
        .arg(&socket)
        .arg(&runtime)
        .args([
            "demo",
            "generation",
            &uid.to_string(),
            &gid.to_string(),
            &uid.to_string(),
            &gid.to_string(),
        ])
        .spawn()
        .unwrap();
    wait_for_socket(&socket, &mut server).await;
    assert_eq!(
        std::fs::metadata(&socket).unwrap().permissions().mode() & 0o777,
        0o660
    );
    let mut client = binary()
        .arg("connect-isolated-demo")
        .arg(&socket)
        .args([uid.to_string(), gid.to_string()])
        .spawn()
        .unwrap();
    let mut stdin = client.stdin.take().unwrap();
    let mut stdout = BufReader::new(client.stdout.take().unwrap());
    send(&mut stdin, json!({"jsonrpc":"2.0","id":1,"method":"tools/list","params":{"_meta":modern_meta("2026-07-28")}})).await;
    assert_eq!(
        recv(&mut stdout).await["result"]["tools"]
            .as_array()
            .unwrap()
            .len(),
        4
    );
    drop(stdin);
    assert!(tokio::time::timeout(Duration::from_secs(3), client.wait())
        .await
        .unwrap()
        .unwrap()
        .success());
    let wrong = if uid == u32::MAX { uid - 1 } else { u32::MAX };
    let denied = binary()
        .arg("connect-isolated-demo")
        .arg(&socket)
        .args([wrong.to_string(), gid.to_string()])
        .output()
        .await
        .unwrap();
    assert!(!denied.status.success());
    assert!(denied.stdout.is_empty());
    server.kill().await.unwrap();
    std::fs::remove_file(&socket).unwrap();
    let mut server = binary()
        .arg("serve-demo-isolated")
        .arg(&socket)
        .arg(&runtime)
        .args([
            "demo",
            "generation",
            &wrong.to_string(),
            &gid.to_string(),
            &uid.to_string(),
            &gid.to_string(),
        ])
        .spawn()
        .unwrap();
    wait_for_socket(&socket, &mut server).await;
    let mut denied = binary()
        .arg("connect-isolated-demo")
        .arg(&socket)
        .args([uid.to_string(), gid.to_string()])
        .spawn()
        .unwrap();
    let _stdin = denied.stdin.take().unwrap();
    let mut stdout = BufReader::new(denied.stdout.take().unwrap());
    let mut line = String::new();
    tokio::time::timeout(Duration::from_secs(3), stdout.read_line(&mut line))
        .await
        .unwrap()
        .unwrap();
    assert!(line.is_empty());
    let _ = tokio::time::timeout(Duration::from_secs(3), denied.wait())
        .await
        .unwrap()
        .unwrap();
    server.kill().await.unwrap();
}

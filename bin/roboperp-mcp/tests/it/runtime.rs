use std::{os::unix::fs::PermissionsExt, path::PathBuf};

use control_contract::{ChannelVersion, OpaqueId, ReadRequest, Request};
use roboperp_mcp::runtime::{RuntimeClient, RuntimeError};
use serde_json::{json, Value};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::UnixListener,
};

fn id(value: &str) -> OpaqueId {
    OpaqueId::new(value).unwrap()
}
fn request() -> Request {
    Request {
        version: ChannelVersion::V1,
        request_id: id("request-1"),
        request: ReadRequest::BotHealth {
            instance_id: id("demo"),
        },
    }
}

async fn mock_exchange(alter: fn(&mut Value)) -> Result<control_contract::Response, RuntimeError> {
    let dir = tempfile::tempdir().unwrap();
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let path = dir.path().join("runtime.sock");
    let listener = UnixListener::bind(&path).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    let task = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let (read, mut write) = stream.into_split();
        let mut frame = String::new();
        BufReader::new(read).read_line(&mut frame).await.unwrap();
        let incoming: Request = serde_json::from_str(&frame).unwrap();
        assert_eq!(incoming, request());
        let now = chrono::Utc::now().timestamp_millis();
        let mut response = json!({"schema":"ferrobot.control/v1","request_id":"request-1","as_of_ms":now,"status":"succeeded","data":{"kind":"bot_health","provenance":{"instance_id":"demo","generation":"g1","revision":"r1","source":"synthetic_runtime","observed_at_ms":now},"ready":"yes","entries_allowed":"yes","operator_paused":"no"}});
        alter(&mut response);
        write
            .write_all(format!("{response}\n").as_bytes())
            .await
            .unwrap();
    });
    let result = RuntimeClient::new(path, id("demo"), id("g1"))
        .read(request())
        .await;
    task.await.unwrap();
    result
}

#[tokio::test]
async fn accepts_only_fresh_correlated_and_scoped_runtime_results() {
    assert!(mock_exchange(|_| {}).await.is_ok());
    for alter in [
        (|v: &mut Value| v["request_id"] = json!("other")) as fn(&mut Value),
        |v: &mut Value| v["data"]["provenance"]["instance_id"] = json!("other"),
        |v: &mut Value| v["data"]["provenance"]["generation"] = json!("other"),
        |v: &mut Value| v["data"]["provenance"]["source"] = json!("runtime"),
        |v: &mut Value| v["data"]["kind"] = json!("bot_live"),
        |v: &mut Value| v["as_of_ms"] = json!(0),
        |v: &mut Value| v["data"]["provenance"]["observed_at_ms"] = json!(i64::MAX),
        |v: &mut Value| v["private"] = json!("must-not-pass"),
    ] {
        assert_eq!(
            mock_exchange(alter).await,
            Err(RuntimeError::InvalidResponse)
        );
    }
}

#[tokio::test]
async fn rejects_scope_before_connecting_and_rejects_non_socket() {
    let mut wrong = request();
    wrong.request = ReadRequest::BotHealth {
        instance_id: id("other"),
    };
    let client = RuntimeClient::new(PathBuf::from("/nonexistent"), id("demo"), id("g1"));
    assert_eq!(client.read(wrong).await, Err(RuntimeError::ScopeMismatch));
    assert_eq!(client.read(request()).await, Err(RuntimeError::Unavailable));
}

#[tokio::test]
async fn unresponsive_runtime_times_out_without_returning_driver_details() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let path = dir.path().join("runtime.sock");
    let listener = UnixListener::bind(&path).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    let task = tokio::spawn(async move {
        let (_stream, _) = listener.accept().await.unwrap();
        std::future::pending::<()>().await;
    });
    let client = RuntimeClient::new(path, id("demo"), id("g1"));
    let result = tokio::time::timeout(std::time::Duration::from_secs(4), client.read(request()))
        .await
        .unwrap();
    assert_eq!(result, Err(RuntimeError::Unavailable));
    task.abort();
}

#[tokio::test]
async fn isolated_demo_requires_expected_owner_group_and_socket_permissions() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o2710)).unwrap();
    let path = dir.path().join("runtime.sock");
    let listener = UnixListener::bind(&path).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o660)).unwrap();
    let owner = rustix::process::geteuid().as_raw();
    let group = rustix::process::getegid().as_raw();
    let incorrect = if owner == u32::MAX {
        owner - 1
    } else {
        u32::MAX
    };
    let wrong =
        RuntimeClient::new_isolated_demo(path.clone(), id("demo"), id("g1"), incorrect, group);
    assert_eq!(wrong.read(request()).await, Err(RuntimeError::Unavailable));
    let task = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let (read, mut write) = stream.into_split();
        let mut frame = String::new();
        BufReader::new(read).read_line(&mut frame).await.unwrap();
        let incoming: Request = serde_json::from_str(&frame).unwrap();
        let now = chrono::Utc::now().timestamp_millis();
        let response = json!({"schema":"ferrobot.control/v1","request_id":incoming.request_id,"as_of_ms":now,"status":"succeeded","data":{"kind":"bot_health","provenance":{"instance_id":"demo","generation":"g1","revision":"r1","source":"synthetic_runtime","observed_at_ms":now},"ready":"yes","entries_allowed":"yes","operator_paused":"unknown"}});
        write
            .write_all(format!("{response}\n").as_bytes())
            .await
            .unwrap();
    });
    let client = RuntimeClient::new_isolated_demo(path, id("demo"), id("g1"), owner, group);
    assert!(client.read(request()).await.is_ok());
    task.await.unwrap();
}

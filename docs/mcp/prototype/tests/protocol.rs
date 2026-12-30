use rmcp::{
    model::{ServerCapabilities, ServerConfig},
    ClientHandler, ServerHandler, ServiceExt,
};
use serde_json::{json, Value};
use std::{
    io::{BufRead, BufReader, Write},
    process::{Command, Stdio},
};

#[derive(Clone)]
struct Server;
impl ServerHandler for Server {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
    }
}
#[derive(Clone)]
struct Client;
impl ClientHandler for Client {}

#[tokio::test]
async fn sdk_client_lists_empty_catalog() {
    let (a, b) = tokio::io::duplex(8192);
    let server = tokio::spawn(async move { Server.serve(a).await.unwrap().waiting().await });
    let client = Client.serve(b).await.unwrap();
    assert!(client.list_all_tools().await.unwrap().is_empty());
    client.cancel().await.unwrap();
    server.await.unwrap().unwrap();
}

fn meta(version: &str) -> Value {
    json!({"io.modelcontextprotocol/protocolVersion":version,
        "io.modelcontextprotocol/clientInfo":{"name":"independent-json-client","version":"0.1"},
        "io.modelcontextprotocol/clientCapabilities":{}})
}

fn exchange(input: &mut impl Write, output: &mut impl BufRead, value: Value) -> Value {
    writeln!(input, "{value}").unwrap();
    input.flush().unwrap();
    let mut line = String::new();
    assert!(output.read_line(&mut line).unwrap() > 0);
    serde_json::from_str(&line).unwrap()
}

#[test]
fn independent_client_exercises_discovery_and_legacy_handshake() {
    let mut child = Command::new(env!("CARGO_BIN_EXE_mcp-protocol-prototype"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let mut output = BufReader::new(child.stdout.take().unwrap());
    let discover = exchange(
        &mut input,
        &mut output,
        json!({"jsonrpc":"2.0","id":1,"method":"server/discover","params":{"_meta":meta("2026-07-28")}}),
    );
    assert_eq!(discover["id"], 1);
    assert!(discover.get("result").is_some(), "{discover}");
    let init = exchange(
        &mut input,
        &mut output,
        json!({"jsonrpc":"2.0","id":2,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"independent-json-client","version":"0.1"}}}),
    );
    assert_eq!(init["result"]["protocolVersion"], "2025-11-25");
    writeln!(
        input,
        "{}",
        json!({"jsonrpc":"2.0","method":"notifications/initialized"})
    )
    .unwrap();
    let tools = exchange(
        &mut input,
        &mut output,
        json!({"jsonrpc":"2.0","id":3,"method":"tools/list"}),
    );
    assert_eq!(tools["result"]["tools"], json!([]));
    drop(input);
    assert!(child.wait().unwrap().success());
}

#[test]
fn independent_client_direct_modern_request_and_unsupported_version() {
    let mut child = Command::new(env!("CARGO_BIN_EXE_mcp-protocol-prototype"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let mut output = BufReader::new(child.stdout.take().unwrap());
    let tools = exchange(
        &mut input,
        &mut output,
        json!({"jsonrpc":"2.0","id":11,"method":"tools/list","params":{"_meta":meta("2026-07-28")}}),
    );
    assert_eq!(tools["id"], 11);
    assert_eq!(tools["result"]["tools"], json!([]));
    let unsupported = exchange(
        &mut input,
        &mut output,
        json!({"jsonrpc":"2.0","id":12,"method":"tools/list","params":{"_meta":meta("1900-01-01")}}),
    );
    assert_eq!(unsupported["id"], 12);
    assert_eq!(unsupported["error"]["code"], -32022, "{unsupported}");
    drop(input);
    assert!(child.wait().unwrap().success());
}

#[derive(Clone)]
struct PagedServer;
impl ServerHandler for PagedServer {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
    }

    async fn list_tools(
        &self,
        params: Option<rmcp::model::PaginatedRequestParams>,
        _: rmcp::service::RequestContext<rmcp::RoleServer>,
    ) -> Result<rmcp::model::ListToolsResult, rmcp::ErrorData> {
        let (name, next_cursor) = match params.and_then(|p| p.cursor) {
            None => ("first", Some("second-page".to_owned())),
            Some(cursor) if cursor == "second-page" => ("second", None),
            Some(_) => return Err(rmcp::ErrorData::invalid_params("unknown cursor", None)),
        };
        Ok(rmcp::model::ListToolsResult {
            tools: vec![rmcp::model::Tool::new(
                name,
                "synthetic test tool",
                serde_json::Map::new(),
            )],
            next_cursor,
            ..Default::default()
        })
    }
}

#[tokio::test]
async fn sdk_client_handles_pagination_and_concurrent_lists() {
    let (a, b) = tokio::io::duplex(8192);
    let server = tokio::spawn(async move { PagedServer.serve(a).await.unwrap().waiting().await });
    let client = Client.serve(b).await.unwrap();
    let (first, second) = tokio::join!(client.list_all_tools(), client.list_all_tools());
    for result in [first, second] {
        let names: Vec<_> = result.unwrap().into_iter().map(|tool| tool.name).collect();
        assert_eq!(names, ["first", "second"]);
    }
    client.cancel().await.unwrap();
    server.await.unwrap().unwrap();
}

#[derive(Clone)]
struct CancellationServer(std::sync::Arc<tokio::sync::Notify>);
impl ServerHandler for CancellationServer {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
    }

    async fn call_tool(
        &self,
        _: rmcp::model::CallToolRequestParams,
        context: rmcp::service::RequestContext<rmcp::RoleServer>,
    ) -> Result<rmcp::model::CallToolResponse, rmcp::ErrorData> {
        self.0.notify_one();
        context.ct.cancelled().await;
        Ok(
            rmcp::model::CallToolResult::success(vec![rmcp::model::ContentBlock::text(
                "cancelled",
            )])
            .into(),
        )
    }
}

#[tokio::test]
async fn cancelled_request_is_not_returned_and_connection_remains_usable() {
    use std::time::Duration;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
    let (a, b) = tokio::io::duplex(8192);
    let started = std::sync::Arc::new(tokio::sync::Notify::new());
    let signal = started.clone();
    let server = tokio::spawn(async move {
        CancellationServer(signal)
            .serve(a)
            .await
            .unwrap()
            .waiting()
            .await
    });
    let (read, mut write) = tokio::io::split(b);
    let mut read = tokio::io::BufReader::new(read);
    let request = json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"synthetic","arguments":{},"_meta":meta("2026-07-28")}});
    write
        .write_all(format!("{request}\n").as_bytes())
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), started.notified())
        .await
        .unwrap();
    let cancel = json!({"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":1,"reason":"test"}});
    let ping =
        json!({"jsonrpc":"2.0","id":2,"method":"tools/list","params":{"_meta":meta("2026-07-28")}});
    write
        .write_all(format!("{cancel}\n{ping}\n").as_bytes())
        .await
        .unwrap();
    let mut line = String::new();
    tokio::time::timeout(Duration::from_secs(5), read.read_line(&mut line))
        .await
        .unwrap()
        .unwrap();
    let response: Value = serde_json::from_str(&line).unwrap();
    assert_eq!(response["id"], 2, "{response}");
    assert!(response.get("result").is_some(), "{response}");
    line.clear();
    assert!(
        tokio::time::timeout(Duration::from_millis(200), read.read_line(&mut line))
            .await
            .is_err(),
        "unexpected response: {line}"
    );
    drop(write);
    drop(read);
    tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn stdio_fixture_pages_concurrent_calls_and_cancellation() {
    use std::{collections::BTreeMap, process::Stdio, time::Duration};
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_synthetic"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let mut output = BufReader::new(child.stdout.take().unwrap());
    async fn send(input: &mut tokio::process::ChildStdin, value: Value) {
        input
            .write_all(format!("{value}\n").as_bytes())
            .await
            .unwrap();
    }
    async fn receive(output: &mut BufReader<tokio::process::ChildStdout>) -> Value {
        let mut line = String::new();
        let bytes = tokio::time::timeout(Duration::from_secs(5), output.read_line(&mut line))
            .await
            .unwrap()
            .unwrap();
        assert!(bytes > 0);
        serde_json::from_str(&line).unwrap()
    }
    send(
        &mut input,
        json!({"jsonrpc":"2.0","id":1,"method":"tools/list","params":{"_meta":meta("2026-07-28")}}),
    )
    .await;
    let first = receive(&mut output).await;
    assert_eq!(first["result"]["tools"][0]["name"], "fixture_echo");
    let cursor = first["result"]["nextCursor"].as_str().unwrap();
    send(&mut input, json!({"jsonrpc":"2.0","id":2,"method":"tools/list","params":{"cursor":cursor,"_meta":meta("2026-07-28")}})).await;
    let second = receive(&mut output).await;
    assert_eq!(second["result"]["tools"][0]["name"], "fixture_wait");
    assert!(second["result"].get("nextCursor").is_none());
    send(&mut input, json!({"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"fixture_wait","arguments":{},"_meta":meta("2026-07-28")}})).await;
    for id in [4, 5] {
        send(&mut input, json!({"jsonrpc":"2.0","id":id,"method":"tools/call","params":{"name":"fixture_echo","arguments":{},"_meta":meta("2026-07-28")}})).await;
    }
    let mut replies = BTreeMap::new();
    for _ in 0..2 {
        let response = receive(&mut output).await;
        replies.insert(response["id"].as_u64().unwrap(), response);
    }
    for id in [4, 5] {
        assert_eq!(replies[&id]["result"]["content"][0]["text"], "fixture");
    }
    send(&mut input, json!({"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":3,"reason":"test"}})).await;
    send(
        &mut input,
        json!({"jsonrpc":"2.0","id":6,"method":"tools/list","params":{"_meta":meta("2026-07-28")}}),
    )
    .await;
    let response = receive(&mut output).await;
    assert_eq!(response["id"], 6, "{response}");
    assert!(response.get("result").is_some());
    let mut extra = String::new();
    assert!(
        tokio::time::timeout(Duration::from_millis(200), output.read_line(&mut extra))
            .await
            .is_err(),
        "unexpected response: {extra}"
    );
    drop(input);
    let status = tokio::time::timeout(Duration::from_secs(5), child.wait())
        .await
        .unwrap()
        .unwrap();
    assert!(status.success());
}

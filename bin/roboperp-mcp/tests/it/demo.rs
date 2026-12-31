use super::{binary, modern_meta, recv, send, wait_for_socket};
use control_contract::{ReadRequest, Request};
use serde_json::{json, Value};
use std::{os::unix::fs::PermissionsExt, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::UnixListener,
};

#[tokio::test]
async fn synthetic_demo_catalog_enforces_scope_and_returns_filtered_results() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let runtime_path = dir.path().join("runtime.sock");
    let gateway_path = dir.path().join("gateway.sock");
    let runtime = UnixListener::bind(&runtime_path).unwrap();
    std::fs::set_permissions(&runtime_path, std::fs::Permissions::from_mode(0o600)).unwrap();
    let runtime_task = tokio::spawn(async move {
        for _ in 0..2 {
            let (stream, _) = runtime.accept().await.unwrap();
            let (read, mut write) = stream.into_split();
            let mut line = String::new();
            BufReader::new(read).read_line(&mut line).await.unwrap();
            let request: Request = serde_json::from_str(&line).unwrap();
            let now = chrono::Utc::now().timestamp_millis();
            let provenance = json!({"instance_id":"demo","generation":"g1","revision":"r1","source":"synthetic_runtime","observed_at_ms":now});
            let data = match request.request {
                ReadRequest::BotLive { .. } => {
                    json!({"kind":"bot_live","provenance":provenance,"process_live":true,"online":"unknown"})
                }
                ReadRequest::BotHealth { .. } => {
                    json!({"kind":"bot_health","provenance":provenance,"ready":"yes","entries_allowed":"yes","operator_paused":"unknown"})
                }
                ReadRequest::PortfolioGet { .. } => panic!("the demo offers no portfolio tool"),
            };
            let result = json!({"schema":"ferrobot.control/v1","request_id":request.request_id,"as_of_ms":now,"status":"succeeded","data":data});
            write
                .write_all(format!("{result}\n").as_bytes())
                .await
                .unwrap();
        }
    });
    let mut server = binary()
        .arg("serve-demo")
        .arg(&gateway_path)
        .arg(&runtime_path)
        .arg("demo")
        .arg("g1")
        .spawn()
        .unwrap();
    wait_for_socket(&gateway_path, &mut server).await;
    let mut client = binary().arg("connect").arg(&gateway_path).spawn().unwrap();
    let mut input = client.stdin.take().unwrap();
    let mut output = BufReader::new(client.stdout.take().unwrap());
    send(&mut input, json!({"jsonrpc":"2.0","id":1,"method":"tools/list","params":{"_meta":modern_meta("2026-07-28")}})).await;
    let list = recv(&mut output).await;
    let tools = list["result"]["tools"].as_array().unwrap();
    assert_eq!(tools.len(), 4);
    assert_eq!(tools[0]["name"], "instances_list");
    assert_eq!(tools[1]["name"], "capabilities_get");
    assert_eq!(tools[2]["name"], "bot_live");
    assert_eq!(tools[3]["name"], "bot_health");
    for tool in tools {
        assert!(tool.get("inputSchema").is_some());
        assert!(tool.get("outputSchema").is_some());
        assert_eq!(tool["annotations"]["readOnlyHint"], true);
        let input = jsonschema::validator_for(&tool["inputSchema"]).unwrap();
        if tool["name"] == "instances_list" {
            assert!(input.is_valid(&json!({})));
            assert!(!input.is_valid(&json!({"path":"/tmp/forbidden"})));
        } else {
            assert!(input.is_valid(&json!({"instance_id":"demo"})));
            assert!(!input.is_valid(&json!({"instance_id":"demo","path":"/tmp/forbidden"})));
        }
    }
    let validate_result = |name: &str, result: &Value| {
        let tool = tools.iter().find(|tool| tool["name"] == name).unwrap();
        let validator = jsonschema::validator_for(&tool["outputSchema"]).unwrap();
        assert!(
            validator.is_valid(&result["result"]["structuredContent"]),
            "{result}"
        );
    };
    let call = |id, name, arguments| json!({"jsonrpc":"2.0","id":id,"method":"tools/call","params":{"name":name,"arguments":arguments,"_meta":modern_meta("2026-07-28")}});
    send(&mut input, call(7, "instances_list", json!({}))).await;
    let instances = recv(&mut output).await;
    validate_result("instances_list", &instances);
    let instance = &instances["result"]["structuredContent"]["data"]["instances"][0];
    assert_eq!(instance["instance_id"], "demo");
    assert_eq!(instance["generation"], "g1");
    assert_eq!(instance["runtime_available"], "unknown");
    assert!(instance["mode"].is_null());
    assert!(instance["provider"].is_null());
    assert!(instance["network"].is_null());
    assert!(instance["market"].is_null());
    send(
        &mut input,
        call(8, "capabilities_get", json!({"instance_id":"demo"})),
    )
    .await;
    let capabilities = recv(&mut output).await;
    validate_result("capabilities_get", &capabilities);
    assert_eq!(
        capabilities["result"]["structuredContent"]["data"]["tools"]
            .as_array()
            .unwrap()
            .len(),
        4
    );
    send(
        &mut input,
        call(9, "capabilities_get", json!({"instance_id":"other"})),
    )
    .await;
    assert_eq!(
        recv(&mut output).await["result"]["structuredContent"]["error"],
        "forbidden"
    );
    send(
        &mut input,
        call(2, "bot_health", json!({"instance_id":"other"})),
    )
    .await;
    let forbidden = recv(&mut output).await;
    validate_result("bot_health", &forbidden);
    assert_eq!(forbidden["result"]["isError"], true);
    assert_eq!(
        forbidden["result"]["structuredContent"]["error"],
        "forbidden"
    );
    send(
        &mut input,
        call(
            3,
            "bot_health",
            json!({"instance_id":"demo","path":"/tmp/forbidden"}),
        ),
    )
    .await;
    let invalid = recv(&mut output).await;
    validate_result("bot_health", &invalid);
    assert_eq!(
        invalid["result"]["structuredContent"]["error"],
        "invalid_input"
    );
    send(
        &mut input,
        call(4, "bot_health", json!({"instance_id":"demo"})),
    )
    .await;
    let health = recv(&mut output).await;
    validate_result("bot_health", &health);
    assert_eq!(health["result"]["structuredContent"]["status"], "succeeded");
    assert_eq!(
        health["result"]["structuredContent"]["data"]["entries_allowed"],
        "yes"
    );
    let text: Value =
        serde_json::from_str(health["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(text, health["result"]["structuredContent"]);
    send(
        &mut input,
        call(5, "bot_live", json!({"instance_id":"demo"})),
    )
    .await;
    let live = recv(&mut output).await;
    validate_result("bot_live", &live);
    assert_eq!(
        live["result"]["structuredContent"]["data"]["process_live"],
        true
    );
    assert_eq!(
        live["result"]["structuredContent"]["data"]["online"],
        "unknown"
    );
    send(
        &mut input,
        call(6, "entries_resume", json!({"instance_id":"demo"})),
    )
    .await;
    assert!(recv(&mut output).await.get("error").is_some());
    tokio::time::timeout(Duration::from_secs(3), runtime_task)
        .await
        .unwrap()
        .unwrap();
    drop(input);
    assert!(tokio::time::timeout(Duration::from_secs(5), client.wait())
        .await
        .unwrap()
        .unwrap()
        .success());
    server.kill().await.unwrap();
}

#[tokio::test]
async fn duplicate_arguments_are_rejected_before_runtime_access_and_reconnect_works() {
    use tokio::io::AsyncBufReadExt;
    let dir = tempfile::tempdir().unwrap();
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let gateway_path = dir.path().join("gateway.sock");
    let runtime_path = dir.path().join("unused.sock");
    let mut server = binary()
        .arg("serve-demo")
        .arg(&gateway_path)
        .arg(runtime_path)
        .arg("demo")
        .arg("g1")
        .spawn()
        .unwrap();
    wait_for_socket(&gateway_path, &mut server).await;
    let mut client = binary().arg("connect").arg(&gateway_path).spawn().unwrap();
    let mut input = client.stdin.take().unwrap();
    let mut output = BufReader::new(client.stdout.take().unwrap());
    let meta = modern_meta("2026-07-28");
    let duplicate = format!("{{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":{{\"_meta\":{meta},\"name\":\"bot_health\",\"arguments\":{{\"instance_id\":\"other\",\"instance_id\":\"demo\"}}}}}}\n");
    input.write_all(duplicate.as_bytes()).await.unwrap();
    let mut line = String::new();
    let read = tokio::time::timeout(Duration::from_secs(5), output.read_line(&mut line))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(read, 0, "unexpected response: {line}");
    assert!(tokio::time::timeout(Duration::from_secs(5), client.wait())
        .await
        .unwrap()
        .unwrap()
        .success());
    drop(input);
    let mut client = binary().arg("connect").arg(&gateway_path).spawn().unwrap();
    let mut input = client.stdin.take().unwrap();
    let mut output = BufReader::new(client.stdout.take().unwrap());
    send(&mut input, json!({"jsonrpc":"2.0","id":2,"method":"tools/list","params":{"_meta":modern_meta("2026-07-28")}})).await;
    assert_eq!(
        recv(&mut output).await["result"]["tools"]
            .as_array()
            .unwrap()
            .len(),
        4
    );
    drop(input);
    assert!(tokio::time::timeout(Duration::from_secs(5), client.wait())
        .await
        .unwrap()
        .unwrap()
        .success());
    server.kill().await.unwrap();
}

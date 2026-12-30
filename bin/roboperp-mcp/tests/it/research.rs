use super::{binary, modern_meta, recv, send, wait_for_socket};
use serde_json::{json, Value};
use std::{os::unix::fs::PermissionsExt, time::Duration};
use tokio::io::BufReader;

#[tokio::test]
async fn research_demo_returns_compiled_risk_contract_and_hides_other_tools() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let socket = dir.path().join("gateway.sock");
    let mut server = binary()
        .arg("serve-research-demo")
        .arg(&socket)
        .spawn()
        .unwrap();
    wait_for_socket(&socket, &mut server).await;
    let mut client = binary().arg("connect").arg(&socket).spawn().unwrap();
    let mut input = client.stdin.take().unwrap();
    let mut output = BufReader::new(client.stdout.take().unwrap());
    send(&mut input, json!({"jsonrpc":"2.0","id":1,"method":"tools/list","params":{"_meta":modern_meta("2026-07-28")}})).await;
    let list = recv(&mut output).await;
    let tools = list["result"]["tools"].as_array().unwrap();
    assert_eq!(tools.len(), 1);
    assert_eq!(tools[0]["name"], "risk_contract");
    let output_schema = tools[0]["outputSchema"].clone();
    let call = |id, name, arguments| json!({"jsonrpc":"2.0","id":id,"method":"tools/call","params":{"name":name,"arguments":arguments,"_meta":modern_meta("2026-07-28")}});
    send(&mut input, call(2, "risk_contract", json!({"extra":true}))).await;
    let invalid = recv(&mut output).await;
    assert_eq!(invalid["result"]["isError"], true);
    assert_eq!(
        invalid["result"]["structuredContent"]["error"],
        "invalid_input"
    );
    send(&mut input, call(3, "risk_contract", json!({}))).await;
    let response = recv(&mut output).await;
    let structured = &response["result"]["structuredContent"];
    assert_eq!(structured["status"], "succeeded");
    assert_eq!(
        structured["data"]["contract"],
        serde_json::to_value(domain::model::PERPETUAL_BOT_RISK).unwrap()
    );
    assert!(jsonschema::validator_for(&output_schema)
        .unwrap()
        .is_valid(structured));
    let content: Value =
        serde_json::from_str(response["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(&content, structured);
    send(
        &mut input,
        call(4, "bot_health", json!({"instance_id":"demo"})),
    )
    .await;
    assert!(recv(&mut output).await.get("error").is_some());
    drop(input);
    assert!(tokio::time::timeout(Duration::from_secs(5), client.wait())
        .await
        .unwrap()
        .unwrap()
        .success());
    server.kill().await.unwrap();
}

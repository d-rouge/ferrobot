//! Fail-closed MCP inventory and synthetic profile checks. Never executes text
//! from the inventory as commands.
use std::{
    collections::BTreeSet,
    fs,
    io::{BufRead, BufReader, Read, Write},
    os::unix::{fs::PermissionsExt, net::UnixStream},
    path::Path,
    process::{Child, Command, Stdio},
    thread,
    time::{Duration, Instant},
};

use serde_json::{json, Value};

const GROUPS: &[&str] = &[
    "C01", "C02", "C03", "C04", "C05", "C06", "C07", "C08", "C09", "C10", "C11",
];
const REQUIRED: &[&str] = &[
    "group",
    "source",
    "mode",
    "provider",
    "tool",
    "permission",
    "effect",
    "availability",
    "positive_test",
    "negative_test",
    "exclusion_reason",
];

#[derive(Default)]
struct Inventory {
    demo: BTreeSet<String>,
    research_demo: BTreeSet<String>,
    demo_tests: BTreeSet<String>,
    production_tests: BTreeSet<String>,
    missing: usize,
    available: usize,
    conditional: usize,
    excluded: usize,
}

fn test_name(value: &str) -> bool {
    !value.is_empty()
        && value
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b':'))
}

fn parse(input: &str) -> Result<Inventory, String> {
    let root: toml::Value = toml::from_str(input).map_err(|_| "invalid MCP inventory TOML")?;
    if root.get("schema").and_then(toml::Value::as_str) != Some("ferrobot.mcp.coverage/v1") {
        return Err("unsupported MCP inventory schema".into());
    }
    let rows = root
        .get("operation")
        .and_then(toml::Value::as_array)
        .ok_or("missing MCP operations")?;
    if rows.is_empty() {
        return Err("empty MCP inventory".into());
    }
    let mut keys = BTreeSet::new();
    let mut groups = BTreeSet::new();
    let mut output = Inventory::default();
    for row in rows {
        let fields = row.as_table().ok_or("invalid MCP operation")?;
        let get = |key: &str| {
            fields
                .get(key)
                .and_then(toml::Value::as_str)
                .ok_or_else(|| format!("missing MCP field {key}"))
        };
        for &field in REQUIRED {
            let _ = get(field)?;
        }
        let group = get("group")?;
        if !GROUPS.contains(&group) {
            return Err("unknown MCP group".into());
        }
        groups.insert(group.to_owned());
        let name = get("tool")?;
        if name.is_empty()
            || !name
                .bytes()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_')
        {
            return Err("invalid MCP tool name".into());
        }
        for field in ["source", "mode", "provider", "permission", "effect"] {
            if get(field)?.is_empty() {
                return Err(format!("empty MCP field {field}"));
            }
        }
        let key = (
            name.to_owned(),
            get("mode")?.to_owned(),
            get("provider")?.to_owned(),
        );
        if !keys.insert(key) {
            return Err("duplicate MCP coverage row".into());
        }
        let status = get("availability")?;
        match status {
            "missing" => output.missing += 1,
            "available" | "conditional" => {
                if get("mode")?.contains("profile-dependent")
                    || get("provider")?.contains("profile-dependent")
                {
                    return Err("production MCP row has unspecified profile".into());
                }
                for field in ["positive_test", "negative_test"] {
                    let test = get(field)?;
                    if !test_name(test) {
                        return Err("invalid production MCP test name".into());
                    }
                    output.production_tests.insert(test.to_owned());
                }
                if status == "available" {
                    output.available += 1;
                } else {
                    output.conditional += 1;
                }
            }
            "excluded" => {
                if get("exclusion_reason")?.is_empty()
                    || fields
                        .get("exclusion_approved")
                        .and_then(toml::Value::as_bool)
                        != Some(true)
                {
                    return Err("MCP exclusion lacks reason or approval".into());
                }
                output.excluded += 1;
            }
            _ => return Err("invalid MCP availability".into()),
        }
        if let Some(demo) = fields.get("demo_availability") {
            if demo.as_str() != Some("synthetic_only") {
                return Err("invalid MCP demo availability".into());
            }
            match get("demo_profile")? {
                "observe" => {
                    output.demo.insert(name.to_owned());
                }
                "research" => {
                    output.research_demo.insert(name.to_owned());
                }
                _ => return Err("invalid MCP demo profile".into()),
            }
            for field in ["demo_positive_test", "demo_negative_test"] {
                let test = get(field)?;
                if !test_name(test) {
                    return Err("invalid MCP demo test name".into());
                }
                output.demo_tests.insert(test.to_owned());
            }
        }
    }
    if GROUPS.iter().any(|group| !groups.contains(*group)) {
        return Err("MCP inventory omits a group".into());
    }
    Ok(output)
}

struct RunningChild(Child);
impl Drop for RunningChild {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn frame(stream: &mut UnixStream, request: &Value) -> Result<Value, String> {
    let mut line = serde_json::to_vec(request).map_err(|_| "serialize MCP test request")?;
    line.push(b'\n');
    stream
        .write_all(&line)
        .map_err(|_| "write MCP test request")?;
    let mut line = Vec::new();
    BufReader::new(stream.take(256 * 1024 + 1))
        .read_until(b'\n', &mut line)
        .map_err(|_| "read MCP test response")?;
    if line.len() > 256 * 1024 || !line.ends_with(b"\n") {
        return Err("invalid MCP test response size".into());
    }
    serde_json::from_slice(&line).map_err(|_| "invalid MCP test response".into())
}

fn advertised(binary: &Path, profile: &str) -> Result<BTreeSet<String>, String> {
    let dir = tempfile::tempdir().map_err(|_| "create MCP test directory")?;
    fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700))
        .map_err(|_| "secure MCP test directory")?;
    let socket = dir.path().join("gateway.sock");
    let runtime = dir.path().join("unused-synthetic-runtime.sock");
    let mut cmd = Command::new(binary);
    match profile {
        "observe" => {
            cmd.arg("serve-demo")
                .arg(&socket)
                .arg(runtime)
                .args(["demo", "generation"]);
        }
        "research" => {
            cmd.arg("serve-research-demo").arg(&socket);
        }
        "default" => {
            cmd.arg("serve").arg(&socket);
        }
        _ => return Err("unknown MCP test profile".into()),
    }
    let child = cmd
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|_| "start MCP test server")?;
    let mut child = RunningChild(child);
    let deadline = Instant::now() + Duration::from_secs(5);
    while !socket.exists() {
        if child
            .0
            .try_wait()
            .map_err(|_| "check MCP test server")?
            .is_some()
            || Instant::now() >= deadline
        {
            return Err("MCP test server failed to start".into());
        }
        thread::sleep(Duration::from_millis(10));
    }
    let mut stream = UnixStream::connect(&socket).map_err(|_| "connect MCP test server")?;
    stream
        .set_read_timeout(Some(Duration::from_secs(3)))
        .map_err(|_| "set MCP test timeout")?;
    let meta = json!({"io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientInfo":{"name":"inventory-check","version":"1"},"io.modelcontextprotocol/clientCapabilities":{}});
    let list = frame(
        &mut stream,
        &json!({"jsonrpc":"2.0","id":1,"method":"tools/list","params":{"_meta":meta}}),
    )?;
    let tools = list
        .pointer("/result/tools")
        .and_then(Value::as_array)
        .ok_or("invalid MCP tool list")?;
    let mut names = BTreeSet::new();
    for tool in tools {
        let name = tool
            .get("name")
            .and_then(Value::as_str)
            .ok_or("invalid MCP tool name")?;
        if !tool.get("inputSchema").is_some_and(Value::is_object)
            || !tool.get("outputSchema").is_some_and(Value::is_object)
            || !names.insert(name.to_owned())
        {
            return Err("invalid or duplicate advertised MCP tool".into());
        }
    }
    let denied = frame(
        &mut stream,
        &json!({"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"_meta":meta,"name":"entries_resume","arguments":{"instance_id":"demo"}}}),
    )?;
    if denied.get("error").is_none() {
        return Err("hidden MCP tool was callable".into());
    }
    Ok(names)
}

pub fn run() -> Result<(), String> {
    let input = fs::read_to_string("docs/mcp/coverage.toml").map_err(|_| "read MCP inventory")?;
    let inventory = parse(&input)?;
    println!("MCP production: {} available, {} conditional, {} excluded, {} missing; {} synthetic-only tools", inventory.available, inventory.conditional, inventory.excluded, inventory.missing, inventory.demo.len() + inventory.research_demo.len());
    let status = Command::new("cargo")
        .args(["build", "--locked", "-p", "roboperp-mcp"])
        .status()
        .map_err(|_| "build MCP gateway")?;
    if !status.success() {
        return Err("MCP gateway build failed".into());
    }
    let binary = std::env::current_exe()
        .map_err(|_| "find build directory")?
        .parent()
        .ok_or("find build directory")?
        .join("roboperp-mcp");
    if !advertised(&binary, "default")?.is_empty() {
        return Err("default MCP profile exposes tools".into());
    }
    if advertised(&binary, "observe")? != inventory.demo {
        return Err("MCP demo catalog differs from inventory".into());
    }
    if advertised(&binary, "research")? != inventory.research_demo {
        return Err("MCP research demo catalog differs from inventory".into());
    }
    let output = Command::new("cargo")
        .args(["test", "--locked", "-p", "roboperp-mcp", "--test", "it"])
        .output()
        .map_err(|_| "run MCP integration tests")?;
    if !output.status.success() {
        return Err("MCP integration tests failed".into());
    }
    let text = std::str::from_utf8(&output.stdout).map_err(|_| "invalid MCP test output")?;
    for test in inventory
        .demo_tests
        .iter()
        .chain(inventory.production_tests.iter())
    {
        if !text
            .lines()
            .any(|line| line == format!("test {test} ... ok"))
        {
            return Err("named MCP test did not run successfully".into());
        }
    }
    if inventory.missing != 0 {
        return Err(format!(
            "MCP production coverage incomplete: {} missing",
            inventory.missing
        ));
    }
    // M11 must additionally make route/enum inventory and per-profile policy
    // checks exhaustive. Do not claim completion until those gates exist.
    Err("MCP production coverage gate still lacks exhaustive route and policy checks".into())
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn inventory_rejects_duplicate_or_unapproved_entries() {
        let original = fs::read_to_string(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../docs/mcp/coverage.toml"
        ))
        .unwrap();
        let inventory = parse(&original).unwrap();
        assert_eq!(inventory.demo.len(), 4);
        assert_eq!(inventory.research_demo.len(), 1);
        assert!(inventory.missing > 0);
        let row = original.split("[[operation]]").nth(1).unwrap();
        let duplicate = format!("{original}\n[[operation]]{row}");
        assert!(parse(&duplicate).is_err());
        let unapproved = original.replacen(
            "availability = \"missing\"",
            "availability = \"excluded\"",
            1,
        );
        assert!(parse(&unapproved).is_err());
    }
}

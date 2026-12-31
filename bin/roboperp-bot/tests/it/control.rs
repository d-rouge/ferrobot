use std::sync::Arc;

use control_contract::Observation;
use roboperp_bot::{
    control::ControlService, controller_http::ControllerRouter, paper_runtime::PaperRuntime,
};
use serde_json::json;

#[tokio::test]
async fn control_projection_matches_http_admission_without_disclosing_state() {
    let router = Arc::new(ControllerRouter::new(
        "private-bot-marker",
        json!({"token":"private-settings-marker"}),
        None,
        None,
    ));
    router.update_effective_state(json!({
        "health": {"ready":true},
        "entriesAllowed":true,
        "venue_payload":"private-venue-marker"
    }));
    let service = ControlService::new(router.clone());
    for pause in [false, true, false] {
        if pause {
            router.handle("POST", "/stop", None, super::NOW).await;
        } else {
            router.handle("POST", "/start", None, super::NOW).await;
        }
        let (_, http) = router.handle("GET", "/health", None, super::NOW).await;
        let status = service.status(super::NOW);
        assert!(status.process_live);
        assert_eq!(status.owner_online, Observation::Unknown);
        assert_eq!(
            status.operator_paused,
            if pause {
                Observation::Yes
            } else {
                Observation::No
            }
        );
        assert_eq!(
            status.entries_allowed == Observation::Yes,
            http["entriesAllowed"].as_bool().unwrap()
        );
        assert_eq!(
            status.ready == Observation::Yes,
            http["health"]["ready"].as_bool().unwrap()
        );
        let output = serde_json::to_string(&status).unwrap();
        for marker in [
            "private-bot-marker",
            "private-settings-marker",
            "private-venue-marker",
        ] {
            assert!(!output.contains(marker));
        }
    }
}

#[tokio::test]
async fn paper_session_pause_is_not_mistaken_for_known_operator_state() {
    let paper = Arc::new(PaperRuntime::new(super::paper_runtime_config()).unwrap());
    let router = Arc::new(ControllerRouter::new(
        "paper",
        json!({}),
        None,
        Some(paper.clone()),
    ));
    let service = ControlService::new(router.clone());
    for paused in [false, true, false] {
        paper.set_entries_paused(paused, Some("synthetic"));
        let (_, http) = router.handle("GET", "/health", None, super::NOW).await;
        let status = service.status(super::NOW);
        assert_eq!(status.operator_paused, Observation::Unknown);
        assert_eq!(status.owner_online, Observation::Unknown);
        assert_eq!(
            status.entries_allowed == Observation::Yes,
            http["entriesAllowed"].as_bool().unwrap()
        );
    }
}

#[test]
fn control_projection_preserves_missing_readiness_as_unknown() {
    let router = Arc::new(ControllerRouter::new("paper", json!({}), None, None));
    let service = ControlService::new(router.clone());
    router.update_effective_state(json!({"entriesAllowed": true}));
    let status = service.status(super::NOW);
    assert_eq!(status.ready, Observation::Unknown);
    assert_eq!(status.entries_allowed, Observation::Yes);
    router.update_effective_state(json!("malformed"));
    let status = service.status(super::NOW);
    assert_eq!(status.ready, Observation::Unknown);
    assert_eq!(status.entries_allowed, Observation::Unknown);
}

#[cfg(target_os = "linux")]
mod ipc {
    use super::*;
    use control_contract::{
        ChannelVersion, ErrorCode, OpaqueId, Outcome, ReadData, ReadRequest, Request, Response,
    };
    use std::{os::unix::fs::PermissionsExt, path::Path};
    use tokio::{
        io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
        net::UnixStream,
    };

    fn id(value: &str) -> OpaqueId {
        OpaqueId::new(value).unwrap()
    }
    fn request(instance: &str) -> Request {
        Request {
            version: ChannelVersion::V1,
            request_id: id("request-1"),
            request: ReadRequest::BotHealth {
                instance_id: id(instance),
            },
        }
    }
    async fn exchange(path: &Path, request: &Request) -> Response {
        let mut stream = UnixStream::connect(path).await.unwrap();
        let mut frame = serde_json::to_vec(request).unwrap();
        frame.push(b'\n');
        stream.write_all(&frame).await.unwrap();
        let mut response = Vec::new();
        tokio::time::timeout(
            std::time::Duration::from_secs(3),
            BufReader::new(stream).read_until(b'\n', &mut response),
        )
        .await
        .unwrap()
        .unwrap();
        serde_json::from_slice(&response).unwrap()
    }
    fn provenance(response: &Response) -> (&OpaqueId, &OpaqueId) {
        match &response.outcome {
            Outcome::Succeeded {
                data: ReadData::BotHealth { provenance, .. },
            } => (&provenance.generation, &provenance.revision),
            _ => panic!("expected health result"),
        }
    }

    #[tokio::test]
    async fn ipc_filters_scope_tracks_lifetime_and_observation_and_never_leaks_source() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        let path = dir.path().join("control.sock");
        let router = Arc::new(ControllerRouter::new(
            "private-bot-marker",
            json!({"secret":"private-settings-marker"}),
            None,
            None,
        ));
        router.update_effective_state(
            json!({"health":{"ready":true},"entriesAllowed":true,"raw":"private-payload-marker"}),
        );
        let service = ControlService::new(router.clone());
        let listener =
            roboperp_bot::control::ipc::listen(&path, id("demo"), service.clone()).unwrap();
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        let first = exchange(&path, &request("demo")).await;
        let (generation, revision) = provenance(&first);
        let generation = generation.clone();
        let revision = revision.clone();
        assert_eq!(first.request_id, id("request-1"));
        let text = serde_json::to_string(&first).unwrap();
        for marker in [
            "private-bot-marker",
            "private-settings-marker",
            "private-payload-marker",
        ] {
            assert!(!text.contains(marker));
        }
        let forbidden = exchange(&path, &request("other")).await;
        assert_eq!(
            forbidden.outcome,
            Outcome::Failed {
                error: ErrorCode::Forbidden,
                retryable: false
            }
        );
        router
            .handle("POST", "/stop", None, super::super::NOW)
            .await;
        let after = exchange(&path, &request("demo")).await;
        let (after_generation, after_revision) = provenance(&after);
        assert_eq!(generation, *after_generation);
        assert_ne!(revision, *after_revision);
        listener.shutdown().await;
        std::fs::remove_file(&path).unwrap();
        let listener = roboperp_bot::control::ipc::listen(&path, id("demo"), service).unwrap();
        let restarted = exchange(&path, &request("demo")).await;
        assert_ne!(generation, *provenance(&restarted).0);
        listener.shutdown().await;
    }

    #[tokio::test]
    async fn invalid_and_oversized_requests_do_not_break_later_connections() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        let path = dir.path().join("control.sock");
        let router = Arc::new(ControllerRouter::new("demo", json!({}), None, None));
        let listener =
            roboperp_bot::control::ipc::listen(&path, id("demo"), ControlService::new(router))
                .unwrap();
        let deeply_nested = format!("{}0{}\n", "[".repeat(256), "]".repeat(256));
        for frame in [
            b"{\"version\":\"unknown\"}\n".to_vec(),
            b"{\"version\":null}\n".to_vec(),
            b"{\"version\":\"ferrobot.ipc/v1\",\"version\":\"ferrobot.ipc/v1\",\"request_id\":\"r\",\"request\":{\"method\":\"bot_live\",\"instance_id\":\"demo\"}}\n".to_vec(),
            b"{\"version\":\"ferrobot.ipc/v1\",\"request_id\":18446744073709551616,\"request\":{\"method\":\"bot_live\",\"instance_id\":\"demo\"}}\n".to_vec(),
            b"{\"version\":\"ferrobot.ipc/v1\",\"request_id\":\"r\",\"request\":{\"method\":\"bot_live\",\"instance_id\":\"demo\",\"path\":\"/tmp/forbidden\"}}\n".to_vec(),
            b"{\"version\":\"ferrobot.ipc/v1\"}".to_vec(),
            vec![0xff, b'\n'],
            deeply_nested.into_bytes(),
            vec![b'x'; 16 * 1024 + 1],
        ] {
            let mut stream = UnixStream::connect(&path).await.unwrap();
            stream.write_all(&frame).await.unwrap();
            stream.shutdown().await.unwrap();
            let mut response = Vec::new();
            tokio::time::timeout(
                std::time::Duration::from_secs(3),
                tokio::io::AsyncReadExt::read_to_end(&mut stream, &mut response),
            )
            .await
            .unwrap()
            .unwrap();
            assert!(response.is_empty());
            let valid = exchange(&path, &request("demo")).await;
            assert!(matches!(valid.outcome, Outcome::Succeeded { .. }));
        }
        listener.shutdown().await;
    }

    #[test]
    fn listener_rejects_missing_tokio_runtime_without_creating_socket() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        let path = dir.path().join("control.sock");
        let router = Arc::new(ControllerRouter::new("demo", json!({}), None, None));
        assert!(
            roboperp_bot::control::ipc::listen(&path, id("demo"), ControlService::new(router))
                .is_err()
        );
        assert!(!path.exists());
    }

    #[tokio::test]
    async fn shutdown_closes_pending_client_without_waiting_for_frame_timeout() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        let path = dir.path().join("control.sock");
        let router = Arc::new(ControllerRouter::new("demo", json!({}), None, None));
        let listener =
            roboperp_bot::control::ipc::listen(&path, id("demo"), ControlService::new(router))
                .unwrap();
        let mut stream = UnixStream::connect(&path).await.unwrap();
        stream.write_all(b"{").await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(1), listener.shutdown())
            .await
            .unwrap();
        let mut data = Vec::new();
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            tokio::io::AsyncReadExt::read_to_end(&mut stream, &mut data),
        )
        .await
        .unwrap();
        assert!(
            result.is_ok()
                || result.is_err_and(|e| e.kind() == std::io::ErrorKind::ConnectionReset)
        );
        assert!(data.is_empty());
    }

    #[tokio::test]
    async fn gateway_client_reads_synthetic_controller_over_versioned_ipc() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        let path = dir.path().join("control.sock");
        let router = Arc::new(ControllerRouter::new(
            "private-bot-marker",
            json!({"secret":"private-settings-marker"}),
            None,
            None,
        ));
        router.update_effective_state(
            json!({"health":{"ready":true},"entriesAllowed":true,"raw":"private-payload-marker"}),
        );
        let listener = roboperp_bot::control::ipc::listen(
            &path,
            id("demo"),
            ControlService::new(router.clone()),
        )
        .unwrap();
        let client = roboperp_mcp::runtime::RuntimeClient::new(
            path,
            id("demo"),
            listener.generation().clone(),
        );
        let result = client.read(request("demo")).await.unwrap();
        let (_, http) = router.handle("GET", "/health", None, result.as_of_ms).await;
        match &result.outcome {
            Outcome::Succeeded {
                data:
                    ReadData::BotHealth {
                        entries_allowed,
                        ready,
                        ..
                    },
            } => {
                assert_eq!(
                    *entries_allowed == Observation::Yes,
                    http["entriesAllowed"].as_bool().unwrap()
                );
                assert_eq!(
                    *ready == Observation::Yes,
                    http["health"]["ready"].as_bool().unwrap()
                );
            }
            _ => panic!("expected a health observation"),
        }
        let output = serde_json::to_string(&result).unwrap();
        for marker in [
            "private-bot-marker",
            "private-settings-marker",
            "private-payload-marker",
        ] {
            assert!(!output.contains(marker));
        }
        listener.shutdown().await;
    }

    #[tokio::test]
    async fn gateway_client_reads_portfolio_with_its_own_revision() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        let path = dir.path().join("control.sock");
        let router = Arc::new(ControllerRouter::new("demo", json!({}), None, None));
        router.update_effective_state(json!({"health":{"ready":true},"entriesAllowed":true}));
        let service = ControlService::new(router);
        let listener =
            roboperp_bot::control::ipc::listen(&path, id("demo"), service.clone()).unwrap();
        let client = roboperp_mcp::runtime::RuntimeClient::new(
            path,
            id("demo"),
            listener.generation().clone(),
        );
        let health = client.read(request("demo")).await.unwrap();
        let result = client
            .read(Request {
                version: ChannelVersion::V1,
                request_id: id("request-2"),
                request: ReadRequest::PortfolioGet {
                    instance_id: id("demo"),
                },
            })
            .await
            .unwrap();
        let expected = service.portfolio();
        match &result.outcome {
            Outcome::Succeeded {
                data:
                    ReadData::Portfolio {
                        provenance: observed,
                        allowed,
                        reason,
                        fresh,
                        exposure_known,
                        protection_known,
                    },
            } => {
                assert_eq!(
                    (
                        *allowed,
                        *reason,
                        *fresh,
                        *exposure_known,
                        *protection_known
                    ),
                    (
                        expected.allowed,
                        expected.reason,
                        expected.fresh,
                        expected.exposure_known,
                        expected.protection_known,
                    )
                );
                assert_ne!(&observed.revision, provenance(&health).1);
            }
            _ => panic!("expected a portfolio observation"),
        }
        listener.shutdown().await;
    }

    #[tokio::test]
    async fn offline_paper_demo_exposes_only_filtered_status_and_stops_cleanly() {
        use tokio::io::AsyncReadExt;
        let dir = tempfile::tempdir().unwrap();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        let path = dir.path().join("control.sock");
        let mut bot = tokio::process::Command::new(env!("CARGO_BIN_EXE_roboperp-bot"))
            .env_clear()
            .args([
                "--mode",
                "paper",
                "--clock",
                "event",
                "--listen",
                "127.0.0.1:0",
                "--mcp-demo-socket",
            ])
            .arg(&path)
            .args(["--mcp-demo-instance", "demo"])
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let mut stdin = bot.stdin.take().unwrap();
        let mut stdout = BufReader::new(bot.stdout.take().unwrap());
        let mut start = super::super::paper_cli_start();
        start["bot_name"] = json!("private-demo-bot-marker");
        start["account"] = json!("private-demo-account-marker");
        stdin
            .write_all(format!("{start}\n").as_bytes())
            .await
            .unwrap();
        let mut line = String::new();
        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            stdout.read_line(&mut line),
        )
        .await
        .unwrap()
        .unwrap();
        let started: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(started["mcpDemo"]["status"], "available", "{started}");
        let generation = id(started["mcpDemo"]["generation"].as_str().unwrap());
        let client =
            roboperp_mcp::runtime::RuntimeClient::new(path.clone(), id("demo"), generation);
        let before = client.read(request("demo")).await.unwrap();
        let controller = started["controller"]
            .as_str()
            .unwrap()
            .strip_prefix("http://")
            .unwrap();
        let mut http = tokio::net::TcpStream::connect(controller).await.unwrap();
        http.write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut raw = String::new();
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            http.read_to_string(&mut raw),
        )
        .await
        .unwrap()
        .unwrap();
        let (_, body) = raw.split_once("\r\n\r\n").unwrap();
        let body: serde_json::Value = serde_json::from_str(body).unwrap();
        match &before.outcome {
            Outcome::Succeeded {
                data:
                    ReadData::BotHealth {
                        entries_allowed, ..
                    },
            } => {
                assert_eq!(
                    *entries_allowed == Observation::Yes,
                    body["entriesAllowed"].as_bool().unwrap()
                );
            }
            _ => panic!("expected a health observation"),
        }
        let output = serde_json::to_string(&before).unwrap();
        assert!(!output.contains("private-demo-bot-marker"));
        assert!(!output.contains("private-demo-account-marker"));
        stdin
            .write_all(b"{\"event\":\"pause\",\"paused\":true}\n")
            .await
            .unwrap();
        line.clear();
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            stdout.read_line(&mut line),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&line).unwrap()["event"],
            "paused"
        );
        let after = client.read(request("demo")).await.unwrap();
        match after.outcome {
            Outcome::Succeeded {
                data:
                    ReadData::BotHealth {
                        entries_allowed,
                        operator_paused,
                        ..
                    },
            } => {
                assert_eq!(entries_allowed, Observation::No);
                assert_eq!(operator_paused, Observation::Unknown);
            }
            _ => panic!("expected a health observation"),
        }
        drop(stdin);
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(10), bot.wait())
                .await
                .unwrap()
                .unwrap()
                .success()
        );
        assert_eq!(
            client.read(request("demo")).await,
            Err(roboperp_mcp::runtime::RuntimeError::Unavailable)
        );
    }

    #[test]
    fn demo_rejects_persistent_and_provider_profiles_before_start() {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("control.sock");
        let state = dir.path().join("state.json");
        for extra in [
            vec!["--state", state.to_str().unwrap()],
            vec!["--provider", "lighter"],
        ] {
            let output = std::process::Command::new(env!("CARGO_BIN_EXE_roboperp-bot"))
                .env_clear()
                .args(["--mode", "paper", "--mcp-demo-socket"])
                .arg(&socket)
                .args(["--mcp-demo-instance", "demo"])
                .args(extra)
                .stdin(std::process::Stdio::null())
                .output()
                .unwrap();
            assert!(!output.status.success());
            assert!(output.stdout.is_empty());
            assert!(!socket.exists());
            assert!(!state.exists());
        }
        for args in [vec!["--mode", "exchange"], vec!["audit", "day"]] {
            let output = std::process::Command::new(env!("CARGO_BIN_EXE_roboperp-bot"))
                .env_clear()
                .args(args)
                .args(["--mcp-demo-socket"])
                .arg(&socket)
                .args(["--mcp-demo-instance", "demo"])
                .stdin(std::process::Stdio::null())
                .output()
                .unwrap();
            assert!(!output.status.success());
            assert!(String::from_utf8_lossy(&output.stderr).contains("only in offline paper mode"));
            assert!(!socket.exists());
        }
    }

    #[test]
    fn failed_demo_listener_does_not_prevent_offline_paper_start() {
        use std::io::Write;
        let dir = tempfile::tempdir().unwrap();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        let path = dir.path().join("control.sock");
        std::fs::write(&path, b"preexisting").unwrap();
        let mut bot = std::process::Command::new(env!("CARGO_BIN_EXE_roboperp-bot"))
            .env_clear()
            .args([
                "--mode",
                "paper",
                "--clock",
                "event",
                "--listen",
                "127.0.0.1:0",
                "--mcp-demo-socket",
            ])
            .arg(&path)
            .args(["--mcp-demo-instance", "demo"])
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let mut stdin = bot.stdin.take().unwrap();
        writeln!(stdin, "{}", super::super::paper_cli_start()).unwrap();
        drop(stdin);
        let result = bot.wait_with_output().unwrap();
        assert!(result.status.success());
        let output: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
        assert_eq!(output["event"], "started");
        assert_eq!(output["mcpDemo"]["status"], "unavailable");
        assert_eq!(std::fs::read(path).unwrap(), b"preexisting");
    }

    #[tokio::test]
    async fn isolated_demo_listener_enforces_peer_uid_and_group_permissions() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o2710)).unwrap();
        let path = dir.path().join("control.sock");
        let uid = rustix::process::geteuid().as_raw();
        let gid = rustix::process::getegid().as_raw();
        let router = Arc::new(ControllerRouter::new("demo", json!({}), None, None));
        let service = ControlService::new(router);
        assert!(roboperp_bot::control::ipc::listen_isolated_demo(
            &path,
            id("demo"),
            service.clone(),
            uid,
            u32::MAX
        )
        .is_err());
        assert!(!path.exists());
        let listener = roboperp_bot::control::ipc::listen_isolated_demo(
            &path,
            id("demo"),
            service.clone(),
            uid,
            gid,
        )
        .unwrap();
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o660
        );
        assert!(matches!(
            exchange(&path, &request("demo")).await.outcome,
            Outcome::Succeeded { .. }
        ));
        listener.shutdown().await;
        std::fs::remove_file(&path).unwrap();
        let other_uid = if uid == u32::MAX { uid - 1 } else { u32::MAX };
        let listener = roboperp_bot::control::ipc::listen_isolated_demo(
            &path,
            id("demo"),
            service,
            other_uid,
            gid,
        )
        .unwrap();
        let mut stream = UnixStream::connect(&path).await.unwrap();
        let mut frame = serde_json::to_vec(&request("demo")).unwrap();
        frame.push(b'\n');
        stream.write_all(&frame).await.unwrap();
        let mut response = Vec::new();
        let read = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            tokio::io::AsyncReadExt::read_to_end(&mut stream, &mut response),
        )
        .await
        .unwrap();
        assert!(
            read.is_ok()
                || read.is_err_and(|error| error.kind() == std::io::ErrorKind::ConnectionReset)
        );
        assert!(response.is_empty());
        listener.shutdown().await;
    }

    #[tokio::test]
    async fn offline_paper_demo_accepts_explicit_isolated_peer_configuration() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o2710)).unwrap();
        let path = dir.path().join("control.sock");
        let uid = rustix::process::geteuid().as_raw();
        let gid = rustix::process::getegid().as_raw();
        let mut bot = tokio::process::Command::new(env!("CARGO_BIN_EXE_roboperp-bot"))
            .env_clear()
            .args([
                "--mode",
                "paper",
                "--clock",
                "event",
                "--listen",
                "127.0.0.1:0",
                "--mcp-demo-socket",
            ])
            .arg(&path)
            .args([
                "--mcp-demo-instance",
                "demo",
                "--mcp-demo-gateway-uid",
                &uid.to_string(),
                "--mcp-demo-socket-gid",
                &gid.to_string(),
            ])
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let mut stdin = bot.stdin.take().unwrap();
        let mut stdout = BufReader::new(bot.stdout.take().unwrap());
        stdin
            .write_all(format!("{}\n", super::super::paper_cli_start()).as_bytes())
            .await
            .unwrap();
        let mut line = String::new();
        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            stdout.read_line(&mut line),
        )
        .await
        .unwrap()
        .unwrap();
        let started: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(started["mcpDemo"]["status"], "available", "{started}");
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o660
        );
        let generation = id(started["mcpDemo"]["generation"].as_str().unwrap());
        let client = roboperp_mcp::runtime::RuntimeClient::new_isolated_demo(
            path,
            id("demo"),
            generation,
            uid,
            gid,
        );
        assert!(matches!(
            client.read(request("demo")).await.unwrap().outcome,
            Outcome::Succeeded { .. }
        ));
        drop(stdin);
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(10), bot.wait())
                .await
                .unwrap()
                .unwrap()
                .success()
        );
    }
}

#[test]
fn a_supervised_paper_process_starts_paused_and_owns_its_state() {
    use std::io::{BufRead, BufReader, Read, Write};
    use std::process::{Command, Stdio};

    let dir = tempfile::tempdir().unwrap();
    let start = include_str!("../../../../deploy/paper.example.ndjson")
        .lines()
        .next()
        .unwrap();
    let launch = || {
        let mut child = Command::new(env!("CARGO_BIN_EXE_roboperp-bot"))
            .env_clear()
            .args(["--mode", "paper", "--clock", "event", "--start-paused"])
            .args(["--listen", "127.0.0.1:0", "--state"])
            .arg(dir.path().join("state.json"))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut stdin = child.stdin.take().unwrap();
        // The refused process may exit before reading its input.
        let _ = writeln!(stdin, "{start}");
        (child, stdin)
    };
    let (mut first, stdin) = launch();
    let mut line = String::new();
    BufReader::new(first.stdout.as_mut().unwrap())
        .read_line(&mut line)
        .unwrap();
    let started: serde_json::Value = serde_json::from_str(&line).unwrap();
    let address = started["controller"].as_str().unwrap()["http://".len()..].to_owned();
    let request = |method: &str, path: &str| {
        let mut stream = std::net::TcpStream::connect(&address).unwrap();
        write!(
            stream,
            "{method} {path} HTTP/1.1\r\nHost: bot\r\nConnection: close\r\n\r\n"
        )
        .unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).unwrap();
        let body = response.split("\r\n\r\n").nth(1).unwrap();
        serde_json::from_str::<serde_json::Value>(body).unwrap()
    };
    assert_eq!(request("GET", "/health")["pauseReason"], "controller_stop");

    let (second, _stdin) = launch();
    let refused = second.wait_with_output().unwrap();
    assert!(!refused.status.success());
    assert!(String::from_utf8_lossy(&refused.stderr).contains("in use"));

    assert_eq!(request("POST", "/start")["started"], true);
    assert_ne!(request("GET", "/health")["pauseReason"], "controller_stop");
    drop(stdin);
    assert!(first.wait().unwrap().success());
}

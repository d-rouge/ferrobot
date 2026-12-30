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

//! Local transport foundation. No operational tools are enabled yet.
#[cfg(not(target_os = "linux"))]
compile_error!("roboperp-mcp currently supports Linux only");

mod catalog;
mod strict;
mod transport;

use rmcp::{
    model::{
        CallToolRequestParams, CallToolResponse, Implementation, InitializeRequestParams,
        InitializeResult, ListToolsResult, PaginatedRequestParams, ProtocolVersion,
        ServerCapabilities, ServerConfig,
    },
    service::RequestContext,
    ErrorData, RoleServer, ServerHandler,
};
use std::borrow::Cow;

const SUPPORTED: &[ProtocolVersion] =
    &[ProtocolVersion::V_2026_07_28, ProtocolVersion::V_2025_11_25];

#[derive(Clone)]
struct Gateway {
    runtime: Option<roboperp_mcp::runtime::RuntimeClient>,
    research: bool,
    read_capacity: std::sync::Arc<tokio::sync::Semaphore>,
}

impl Gateway {
    fn new(runtime: Option<roboperp_mcp::runtime::RuntimeClient>, research: bool) -> Self {
        Self {
            runtime,
            research,
            read_capacity: std::sync::Arc::new(tokio::sync::Semaphore::new(8)),
        }
    }
}
impl ServerHandler for Gateway {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build()).with_server_info(
            Implementation::new("roboperp-mcp", env!("CARGO_PKG_VERSION")),
        )
    }

    fn supported_protocol_versions(&self) -> Cow<'static, [ProtocolVersion]> {
        Cow::Borrowed(SUPPORTED)
    }

    async fn list_tools(
        &self,
        params: Option<PaginatedRequestParams>,
        _: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, ErrorData> {
        catalog::list(self.runtime.as_ref(), self.research, params)
    }

    async fn call_tool(
        &self,
        params: CallToolRequestParams,
        _: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, ErrorData> {
        catalog::call(
            self.runtime.as_ref(),
            self.research,
            &self.read_capacity,
            params,
        )
        .await
    }

    async fn initialize(
        &self,
        request: InitializeRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<InitializeResult, ErrorData> {
        if request.protocol_version != ProtocolVersion::V_2025_11_25 {
            return Err(ErrorData::unsupported_protocol_version(
                request.protocol_version,
                SUPPORTED,
            ));
        }
        context.peer.set_peer_info(request.clone());
        self.negotiate_initialize(&request)
    }
}

fn parse_number(value: std::ffi::OsString) -> Option<u32> {
    value.into_string().ok()?.parse().ok()
}

#[tokio::main]
async fn main() -> std::process::ExitCode {
    let mut args = std::env::args_os().skip(1);
    let Some(command) = args.next() else {
        eprintln!("usage: roboperp-mcp serve|connect SOCKET");
        return std::process::ExitCode::FAILURE;
    };
    let Some(path) = args.next() else {
        eprintln!("usage: roboperp-mcp serve|connect SOCKET");
        return std::process::ExitCode::FAILURE;
    };
    let usage = || {
        eprintln!("usage: roboperp-mcp serve|connect SOCKET; serve-research-demo SOCKET; serve-demo SOCKET RUNTIME_SOCKET INSTANCE GENERATION; connect-isolated-demo SOCKET GATEWAY_UID GATEWAY_GID; or serve-demo-isolated SOCKET RUNTIME_SOCKET INSTANCE GENERATION AGENT_UID GATEWAY_GID BOT_UID BOT_GID");
        std::process::ExitCode::FAILURE
    };
    let result = if command == "serve" || command == "connect" {
        if args.next().is_some() {
            return usage();
        }
        if command == "serve" {
            transport::serve(path.into(), Gateway::new(None, false)).await
        } else {
            transport::connect(path.into()).await
        }
    } else if command == "connect-isolated-demo" {
        let (Some(owner), Some(group)) = (args.next(), args.next()) else {
            return usage();
        };
        if args.next().is_some() {
            return usage();
        }
        let (Some(owner), Some(group)) = (parse_number(owner), parse_number(group)) else {
            return usage();
        };
        transport::connect_isolated_demo(path.into(), owner, group).await
    } else if command == "serve-demo-isolated" {
        let (
            Some(runtime_path),
            Some(instance),
            Some(generation),
            Some(agent),
            Some(gateway_group),
            Some(bot),
            Some(bot_group),
        ) = (
            args.next(),
            args.next(),
            args.next(),
            args.next(),
            args.next(),
            args.next(),
            args.next(),
        )
        else {
            return usage();
        };
        if args.next().is_some() {
            return usage();
        }
        let (Ok(instance), Ok(generation)) = (instance.into_string(), generation.into_string())
        else {
            return usage();
        };
        let (Ok(instance), Ok(generation)) = (
            control_contract::OpaqueId::new(instance),
            control_contract::OpaqueId::new(generation),
        ) else {
            return usage();
        };
        let (Some(agent), Some(gateway_group), Some(bot), Some(bot_group)) = (
            parse_number(agent),
            parse_number(gateway_group),
            parse_number(bot),
            parse_number(bot_group),
        ) else {
            return usage();
        };
        let runtime = roboperp_mcp::runtime::RuntimeClient::new_isolated_demo(
            runtime_path.into(),
            instance,
            generation,
            bot,
            bot_group,
        );
        transport::serve_isolated_demo(
            path.into(),
            Gateway::new(Some(runtime), false),
            agent,
            gateway_group,
        )
        .await
    } else if command == "serve-research-demo" {
        if args.next().is_some() {
            return usage();
        }
        transport::serve(path.into(), Gateway::new(None, true)).await
    } else if command == "serve-demo" {
        let (Some(runtime_path), Some(instance), Some(generation)) =
            (args.next(), args.next(), args.next())
        else {
            return usage();
        };
        if args.next().is_some() {
            return usage();
        }
        let (Ok(instance), Ok(generation)) = (instance.into_string(), generation.into_string())
        else {
            return usage();
        };
        let (Ok(instance), Ok(generation)) = (
            control_contract::OpaqueId::new(instance),
            control_contract::OpaqueId::new(generation),
        ) else {
            return usage();
        };
        let runtime =
            roboperp_mcp::runtime::RuntimeClient::new(runtime_path.into(), instance, generation);
        transport::serve(path.into(), Gateway::new(Some(runtime), false)).await
    } else {
        return usage();
    };
    match result {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(_) => {
            eprintln!("local MCP transport unavailable or unauthorized");
            std::process::ExitCode::FAILURE
        }
    }
}

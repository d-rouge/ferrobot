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

//! Standalone protocol fixture. It has no bot access and no operational tools.
use rmcp::{
    model::{
        CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock, JsonObject,
        ListToolsResult, PaginatedRequestParams, ServerCapabilities, ServerConfig, Tool,
    },
    service::RequestContext,
    ErrorData, RoleServer, ServerHandler, ServiceExt,
};
use std::sync::Arc;

#[derive(Clone)]
struct Synthetic;

impl ServerHandler for Synthetic {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
    }

    async fn list_tools(
        &self,
        params: Option<PaginatedRequestParams>,
        _: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, ErrorData> {
        let (name, next_cursor) = match params.and_then(|params| params.cursor) {
            None => ("fixture_echo", Some("second-page".to_owned())),
            Some(cursor) if cursor == "second-page" => ("fixture_wait", None),
            Some(_) => return Err(ErrorData::invalid_params("unknown cursor", None)),
        };
        Ok(ListToolsResult {
            tools: vec![Tool::new(
                name,
                "Synthetic test fixture",
                Arc::<JsonObject>::default(),
            )],
            next_cursor,
            ..Default::default()
        })
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, ErrorData> {
        match request.name.as_ref() {
            "fixture_echo" => {
                Ok(CallToolResult::success(vec![ContentBlock::text("fixture")]).into())
            }
            "fixture_wait" => {
                context.ct.cancelled().await;
                Ok(CallToolResult::success(vec![ContentBlock::text("cancelled")]).into())
            }
            _ => Err(ErrorData::invalid_params("unknown fixture tool", None)),
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    Synthetic
        .serve(rmcp::transport::stdio())
        .await?
        .waiting()
        .await?;
    Ok(())
}

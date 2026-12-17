//! MCP-over-HTTP surface for Rite's generated read operations.
//!
//! The reusable `hydra-mcp-http` runtime serves the committed
//! `generated/mcp.json` manifest at `/mcp` on the same listener as Rite's
//! HTTP routes. Tool calls funnel into the one [`crate::dispatch`] operation
//! executor, so MCP and REST never grow separate implementations.

use std::collections::BTreeMap;

use axum::Router;
use serde_json::{Map, Value};

use crate::{AppState, dispatch};

/// Constant path to generated MCP tool schemas.
pub const GENERATED_MCP_JSON: &str = include_str!("../../../generated/mcp.json");

/// Extract the generated parameter-location table used by the MCP adapter.
///
/// The table is emitted by Hydra; no parameter-name inference is performed
/// here.
#[must_use]
pub fn mcp_locations(tools: &Value) -> Value {
    tools
        .get("locations")
        .and_then(|locations| locations.get("tools"))
        .cloned()
        .unwrap_or_else(|| tools.get("locations").cloned().unwrap_or(Value::Null))
}

/// Adapt a generated MCP tool call to Rite's one operation dispatcher.
///
/// Arguments are routed into path/query/body slots strictly from the
/// generated location table, mirroring Hydra's Notes reference adapter.
///
/// # Errors
///
/// Returns the dispatcher's message when the tool arguments are not an
/// object or the operation fails.
pub async fn dispatch_mcp_tool(
    state: &AppState,
    locations: &Value,
    name: String,
    args: Value,
) -> Result<Value, String> {
    let Some(args) = args.as_object() else {
        return Err("tool arguments must be an object".to_owned());
    };
    let mut path = BTreeMap::new();
    let mut query = BTreeMap::new();
    let mut body_map = Map::new();
    let op_locations = locations
        .as_object()
        .and_then(|object| object.get(&name))
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    for (key, location) in &op_locations {
        let value = args.get(key).cloned().unwrap_or(Value::Null);
        match location.as_str().unwrap_or("body") {
            "path" => {
                path.insert(key.clone(), value.as_str().unwrap_or_default().to_owned());
            }
            "query" => {
                query.insert(key.clone(), value.to_string().trim_matches('"').to_owned());
            }
            _ => {
                body_map.insert(key.clone(), value);
            }
        }
    }
    let body = if body_map.is_empty() {
        Value::Null
    } else {
        Value::Object(body_map)
    };
    dispatch::execute_operation(state, &name, dispatch::OperationInput { path, query, body })
        .await
        .map_err(|error| error.message)
}

/// Build Rite's MCP-over-HTTP router without binding a listener.
///
/// The caller nests it at the explicit `/mcp` path; the runtime rejects
/// requests that present an `Origin` header and serves the committed tool
/// manifest with server name `rite`.
///
/// # Panics
///
/// Panics if the checked-in generated MCP manifest cannot be served. The
/// codegen check gate guarantees a valid committed artifact.
pub fn mcp_http_router(state: AppState) -> Router {
    let tools: Value = serde_json::from_str(GENERATED_MCP_JSON)
        .expect("generated MCP manifest must be valid JSON");
    let locations = mcp_locations(&tools);
    let config = hydra_mcp_http::ServerConfig::new(
        "rite",
        env!("CARGO_PKG_VERSION"),
        tools,
        hydra_mcp_http::OriginPolicy::RejectPresented,
    );
    let runtime = hydra_mcp_http::router(config, move |name, args| {
        let state = state.clone();
        let locations = locations.clone();
        async move { dispatch_mcp_tool(&state, &locations, name, args).await }
    })
    .expect("generated MCP manifest must configure the HTTP runtime");
    Router::new().nest("/mcp", runtime)
}

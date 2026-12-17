//! Loopback acceptance for Rite's MCP-over-HTTP surface.
//!
//! The test serves the real merged application (REST + `/mcp`) on one
//! listener and drives it with an independent raw HTTP client, mirroring
//! Hydra's `examples/notes/tests/mcp_http.rs` client.

use std::{fmt::Write as _, net::SocketAddr, time::Duration};

use rite_server::{app, configured_state, load_config};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::oneshot,
};

const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_RESPONSE_BYTES: usize = 1024 * 1024;

const CONFIG: &str = r#"
[[rites]]
name = "fixture-github-pr"
source = "github"
match = { event_type = "pull_request", action = "opened" }
action = { type = "http_post", url = "https://example.test/hooks/pr" }
"#;

fn fixture_state() -> rite_server::AppState {
    let config = load_config(CONFIG).expect("fixture configuration is valid");
    configured_state("synthetic-webhook-secret", config).expect("fixture state configures")
}

async fn post_json(
    address: SocketAddr,
    method: &str,
    name: Option<&str>,
    params: Value,
    id: u64,
) -> (u16, String, Value) {
    post_json_with_origin(address, method, name, params, id, None).await
}

async fn post_json_with_origin(
    address: SocketAddr,
    method: &str,
    name: Option<&str>,
    params: Value,
    id: u64,
    origin: Option<&str>,
) -> (u16, String, Value) {
    let body = json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": method,
        "params": params
    })
    .to_string();
    let mut request = format!(
        "POST /mcp HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\nContent-Type: application/json\r\nAccept: application/json, text/event-stream\r\nMCP-Protocol-Version: 2026-07-28\r\nMcp-Method: {method}\r\nContent-Length: {}\r\n",
        body.len()
    );
    if let Some(name) = name {
        let _ = write!(request, "Mcp-Name: {name}\r\n");
    }
    if let Some(origin) = origin {
        let _ = write!(request, "Origin: {origin}\r\n");
    }
    request.push_str("\r\n");

    let response = tokio::time::timeout(REQUEST_TIMEOUT, async {
        let mut stream = TcpStream::connect(address).await.unwrap();
        stream.write_all(request.as_bytes()).await.unwrap();
        stream.write_all(body.as_bytes()).await.unwrap();
        let mut response = Vec::new();
        stream
            .take((MAX_RESPONSE_BYTES + 1) as u64)
            .read_to_end(&mut response)
            .await
            .unwrap();
        response
    })
    .await
    .expect("HTTP request exceeded its per-request timeout");
    assert!(
        response.len() <= MAX_RESPONSE_BYTES,
        "HTTP response exceeded the configured size limit"
    );

    let separator = response
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .expect("HTTP response headers");
    let header_bytes = &response[..separator];
    let body_bytes = &response[separator + 4..];
    let header_text = String::from_utf8(header_bytes.to_vec()).unwrap();
    let status = header_text
        .lines()
        .next()
        .expect("status line")
        .split_whitespace()
        .nth(1)
        .expect("status code")
        .parse()
        .expect("numeric status");
    let value = serde_json::from_slice(body_bytes).expect("JSON-RPC response body");
    (status, header_text, value)
}

async fn get_health(address: SocketAddr) -> (u16, String) {
    let request = format!("GET /health HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n");
    let response = tokio::time::timeout(REQUEST_TIMEOUT, async {
        let mut stream = TcpStream::connect(address).await.unwrap();
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut response = Vec::new();
        stream
            .take((MAX_RESPONSE_BYTES + 1) as u64)
            .read_to_end(&mut response)
            .await
            .unwrap();
        response
    })
    .await
    .expect("HTTP request exceeded its per-request timeout");
    let separator = response
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .expect("HTTP response headers");
    let header_text = String::from_utf8(response[..separator].to_vec()).unwrap();
    let status = header_text
        .lines()
        .next()
        .expect("status line")
        .split_whitespace()
        .nth(1)
        .expect("status code")
        .parse()
        .expect("numeric status");
    let body = String::from_utf8(response[separator + 4..].to_vec()).unwrap();
    (status, body)
}

fn metadata() -> Value {
    json!({
        "_meta": {
            "io.modelcontextprotocol/protocolVersion": "2026-07-28",
            "io.modelcontextprotocol/clientCapabilities": {}
        }
    })
}

// `server/discover` is the 2026-07-28 profile's discovery request: it
// returns the server identity and supported protocol versions.
async fn discover_and_list(address: SocketAddr) {
    let (discover_status, discover_headers, discover) =
        post_json(address, "server/discover", None, metadata(), 1).await;
    assert_eq!(discover_status, 200);
    assert!(discover_headers.contains("content-type: application/json"));
    assert!(
        !discover_headers
            .to_ascii_lowercase()
            .contains("mcp-session-id")
    );
    assert_eq!(discover["result"]["resultType"], "complete");
    assert_eq!(
        discover["result"]["supportedVersions"],
        json!(["2026-07-28"])
    );
    assert_eq!(
        discover["result"]["_meta"]["io.modelcontextprotocol/serverInfo"]["name"],
        "rite"
    );
    assert_eq!(discover["result"]["capabilities"]["tools"], json!({}));
    println!("POST server/discover => HTTP {discover_status}; {discover}");

    let generated: Value =
        serde_json::from_str(rite_server::mcp::GENERATED_MCP_JSON).expect("generated MCP manifest");
    let (list_status, _, list) = post_json(address, "tools/list", None, metadata(), 2).await;
    assert_eq!(list_status, 200);
    assert_eq!(list["result"]["tools"], generated["tools"]);
    let names: Vec<&str> = list["result"]["tools"]
        .as_array()
        .expect("tools array")
        .iter()
        .map(|tool| tool["name"].as_str().expect("tool name"))
        .collect();
    assert_eq!(
        names,
        [
            "list_sources",
            "list_handlers",
            "list_watches",
            "get_handler",
            "get_watch"
        ]
    );
    println!("POST tools/list => HTTP {list_status}; {list}");
}

async fn call_list_handlers(address: SocketAddr) {
    let mut call_params = metadata();
    call_params["name"] = json!("list_handlers");
    call_params["arguments"] = json!({});
    let (call_status, _, call) =
        post_json(address, "tools/call", Some("list_handlers"), call_params, 3).await;
    assert_eq!(call_status, 200);
    assert_eq!(call["result"]["resultType"], "complete");
    assert_eq!(
        call["result"]["structuredContent"][0]["name"],
        "fixture-github-pr"
    );
    assert_eq!(call["result"]["structuredContent"][0]["source"], "github");
    assert_eq!(call["result"]["content"][0]["type"], "text");
    println!("POST tools/call list_handlers => HTTP {call_status}; {call}");
}

async fn rejected_origin_and_unknown_tool(address: SocketAddr) {
    let mut origin_params = metadata();
    origin_params["name"] = json!("list_handlers");
    origin_params["arguments"] = json!({});
    let (origin_status, origin_headers, rejected) = post_json_with_origin(
        address,
        "tools/call",
        Some("list_handlers"),
        origin_params,
        4,
        Some("https://untrusted.example"),
    )
    .await;
    assert_eq!(origin_status, 403);
    assert_eq!(rejected["error"]["code"], -32600);
    assert_eq!(rejected["error"]["message"], "Origin rejected");
    assert!(
        !origin_headers
            .to_ascii_lowercase()
            .contains("access-control-")
    );
    assert!(
        !origin_headers
            .to_ascii_lowercase()
            .contains("mcp-session-id")
    );
    println!("POST tools/call (rejected Origin) => HTTP {origin_status}; {rejected}");

    let mut unknown_params = metadata();
    unknown_params["name"] = json!("undeclared_fixture_tool");
    unknown_params["arguments"] = json!({});
    let (unknown_status, _, unknown) = post_json(
        address,
        "tools/call",
        Some("undeclared_fixture_tool"),
        unknown_params,
        5,
    )
    .await;
    assert_eq!(unknown_status, 400);
    assert_eq!(unknown["error"]["code"], -32602);
    assert_eq!(
        unknown["error"]["message"],
        "tools/call names an undeclared tool"
    );
    println!("POST tools/call undeclared_fixture_tool => HTTP {unknown_status}; {unknown}");
}

// `/health` answers on the same listener that serves `/mcp`.
async fn health_answers_on_same_listener(address: SocketAddr) {
    let (health_status, health_body) = get_health(address).await;
    assert_eq!(health_status, 200);
    assert_eq!(health_body, "ok");
    println!("GET /health => HTTP {health_status}; {health_body}");
}

#[tokio::test]
async fn independent_loopback_client_discovers_lists_and_calls_rite() {
    let app = app(fixture_state());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (shutdown, shutdown_signal) = oneshot::channel();
    let server = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = shutdown_signal.await;
            })
            .await
            .unwrap();
    });

    discover_and_list(address).await;
    call_list_handlers(address).await;
    rejected_origin_and_unknown_tool(address).await;
    health_answers_on_same_listener(address).await;

    shutdown.send(()).unwrap();
    server.await.unwrap();
}

#[tokio::test]
async fn mcp_watch_reads_share_the_committed_projection() {
    let directory = std::env::temp_dir().join(format!(
        "rite-cod483-mcp-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir(&directory).expect("create fixture directory");
    let state_path = directory.join("watch-state.json");
    std::fs::write(
        &state_path,
        include_bytes!("../../../tests/fixtures/watch-read/watch-state.json"),
    )
    .expect("write fixture state");
    let config_text = include_str!("../../../tests/fixtures/watch-read/watch-read.toml").replace(
        "path = \"watch-state.json\"",
        &format!("path = \"{}\"", state_path.display()),
    );
    let config = load_config(&config_text).expect("fixture configuration parses");
    let state = configured_state("synthetic-webhook-secret", config).expect("fixture state");

    let tools: Value =
        serde_json::from_str(rite_server::mcp::GENERATED_MCP_JSON).expect("generated manifest");
    let locations = rite_server::mcp::mcp_locations(&tools);
    let via_mcp = rite_server::mcp::dispatch_mcp_tool(
        &state,
        &locations,
        "list_watches".to_owned(),
        json!({}),
    )
    .await
    .expect("MCP list_watches succeeds");
    let via_dispatch = rite_server::dispatch::execute_operation(
        &state,
        "list_watches",
        rite_server::dispatch::OperationInput::default(),
    )
    .await
    .expect("REST list_watches succeeds");
    assert_eq!(via_mcp, via_dispatch);
    assert_eq!(via_mcp["watches"].as_array().expect("watches").len(), 8);

    let via_mcp = rite_server::mcp::dispatch_mcp_tool(
        &state,
        &locations,
        "get_watch".to_owned(),
        json!({ "name": "retry-wait" }),
    )
    .await
    .expect("MCP get_watch succeeds");
    assert_eq!(via_mcp["watch"]["name"], "retry-wait");
    assert_eq!(via_mcp["watch"]["pending"]["phase"], "waiting");

    std::fs::remove_dir_all(directory).expect("remove fixture directory");
}

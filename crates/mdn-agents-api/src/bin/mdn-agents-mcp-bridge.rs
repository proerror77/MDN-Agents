use std::io::{self, BufRead, Write};

use anyhow::{Context, Result, bail};
use reqwest::Client;
use serde_json::{Value, json};

const RUNTIME_BRIDGE_TOKEN_PREFIX: &str = "mf_rtb_";

fn resolve_mcp_endpoint(base_or_full_url: &str) -> String {
    let trimmed = base_or_full_url.trim().trim_end_matches('/');
    if trimmed.ends_with("/api/runtime-bridge/mcp") || trimmed.ends_with("/mcp") {
        trimmed.to_string()
    } else if trimmed.ends_with("/api/runtime-bridge") {
        format!("{trimmed}/mcp")
    } else {
        format!("{trimmed}/api/runtime-bridge/mcp")
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let raw_url = std::env::var("MDN_AGENTS_BRIDGE_URL")
        .context("MDN_AGENTS_BRIDGE_URL environment variable is required")?;
    let token = std::env::var("MDN_AGENTS_BRIDGE_TOKEN")
        .context("MDN_AGENTS_BRIDGE_TOKEN environment variable is required")?;
    let token = token.trim().to_string();
    if !token.starts_with(RUNTIME_BRIDGE_TOKEN_PREFIX) {
        bail!("MDN_AGENTS_BRIDGE_TOKEN must start with {RUNTIME_BRIDGE_TOKEN_PREFIX}");
    }
    let tenant_id = std::env::var("MDN_AGENTS_TENANT_ID")
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty());

    let endpoint = resolve_mcp_endpoint(&raw_url);
    let client = Client::builder()
        .build()
        .context("failed to build HTTP client for mdn-agents-mcp-bridge")?;

    let stdin = io::stdin();
    let stdout = io::stdout();
    let mut out = stdout.lock();

    for line in stdin.lock().lines() {
        let line = line.context("failed reading JSON-RPC request from stdin")?;
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let parsed: Value = match serde_json::from_str(trimmed) {
            Ok(value) => value,
            Err(error) => {
                let response = json!({
                    "jsonrpc": "2.0",
                    "id": Value::Null,
                    "error": {
                        "code": -32700,
                        "message": format!("parse error: {error}")
                    }
                });
                writeln!(out, "{response}")?;
                out.flush()?;
                continue;
            }
        };
        let rpc_id = parsed.get("id").cloned().unwrap_or(Value::Null);
        let is_notification = parsed.get("id").is_none();

        let mut request = client
            .post(&endpoint)
            .header("authorization", format!("Bearer {token}"))
            .json(&parsed);
        if let Some(ref tenant) = tenant_id {
            request = request.header("x-mdn-agents-tenant-id", tenant);
        }

        let reply = match request.send().await {
            Ok(resp) => {
                let status = resp.status();
                let body_text = resp.text().await.unwrap_or_default();
                if status.is_success() {
                    serde_json::from_str::<Value>(&body_text).unwrap_or_else(|_| {
                        json!({
                            "jsonrpc": "2.0",
                            "id": rpc_id,
                            "error": {
                                "code": -32603,
                                "message": "bridge returned non-JSON response",
                                "data": { "status": status.as_u16(), "body": body_text }
                            }
                        })
                    })
                } else {
                    let message = serde_json::from_str::<Value>(&body_text)
                        .ok()
                        .and_then(|v| v.get("error").and_then(Value::as_str).map(str::to_string))
                        .unwrap_or_else(|| format!("HTTP {}: {}", status.as_u16(), body_text));
                    json!({
                        "jsonrpc": "2.0",
                        "id": rpc_id,
                        "error": {
                            "code": -32000 - i32::from(status.as_u16()),
                            "message": message,
                            "data": { "http_status": status.as_u16() }
                        }
                    })
                }
            }
            Err(error) => json!({
                "jsonrpc": "2.0",
                "id": rpc_id,
                "error": {
                    "code": -32000,
                    "message": format!("bridge transport error: {error}")
                }
            }),
        };

        if !is_notification {
            writeln!(out, "{reply}")?;
            out.flush()?;
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::resolve_mcp_endpoint;

    #[test]
    fn resolve_mcp_endpoint_normalizes_base_and_full_urls() {
        assert_eq!(
            resolve_mcp_endpoint("http://127.0.0.1:8787"),
            "http://127.0.0.1:8787/api/runtime-bridge/mcp"
        );
        assert_eq!(
            resolve_mcp_endpoint("http://127.0.0.1:8787/api/runtime-bridge/"),
            "http://127.0.0.1:8787/api/runtime-bridge/mcp"
        );
        assert_eq!(
            resolve_mcp_endpoint("http://127.0.0.1:8787/api/runtime-bridge/mcp"),
            "http://127.0.0.1:8787/api/runtime-bridge/mcp"
        );
    }
}

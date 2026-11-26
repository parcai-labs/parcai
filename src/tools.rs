//! Parcai's own MCP server. It adds the undo tools an official MCP server
//! does not have, and it is the only place a vendor HTTP API is called.
//! `parcai spin` starts it as a local upstream (`parcai tools`).

use std::io::{BufRead, Write};
use std::time::Duration;

use serde_json::{json, Value};

/// Credential of this process. A local upstream's id is the binary's file name.
pub const TOOLS_CREDENTIAL: &str = "parcai";
pub const SLACK_EDIT_TOOL: &str = "parcai_slack_edit_message";
pub const SLACK_DELETE_TOOL: &str = "parcai_slack_delete_message";
pub const GITHUB_DELETE_TOOL: &str = "parcai_github_delete_branch";
pub const ROLLBACK_TEXT: &str = "This message was rolled back by Parcai.";

/// Slack Web API client. `base` is `https://slack.com/api` unless a test
/// points it at a local server.
pub struct SlackWeb {
    base: String,
    token: String,
    agent: ureq::Agent,
}

impl SlackWeb {
    pub fn new(base: impl Into<String>, token: impl Into<String>) -> Self {
        let agent = ureq::Agent::config_builder()
            .http_status_as_error(false)
            .timeout_connect(Some(Duration::from_secs(10)))
            .build()
            .into();
        Self {
            base: base.into(),
            token: token.into(),
            agent,
        }
    }

    /// `PARCAI_SLACK_TOKEN` is the key. `PARCAI_SLACK_API` overrides the base
    /// URL. The official Slack MCP server's key is a different variable and
    /// is hidden from this process.
    pub fn from_env() -> Self {
        let base =
            std::env::var("PARCAI_SLACK_API").unwrap_or_else(|_| "https://slack.com/api".into());
        let token = std::env::var("PARCAI_SLACK_TOKEN").unwrap_or_default();
        Self::new(base, token)
    }

    /// POST one Slack Web API method. The body is JSON. An HTTP error is
    /// `Err`. A Slack `{"ok": false}` body is `Ok` so the caller can fall back.
    pub fn post(&self, method: &str, body: &Value) -> Result<Value, String> {
        if self.token.is_empty() {
            return Err("set PARCAI_SLACK_TOKEN".into());
        }
        let url = format!("{}/{method}", self.base.trim_end_matches('/'));
        let response = self
            .agent
            .post(&url)
            .header("Authorization", &format!("Bearer {}", self.token))
            .content_type("application/json")
            .send_json(body)
            .map_err(|error| error.to_string())?;
        let status = response.status().as_u16();
        let text = response
            .into_body()
            .read_to_string()
            .map_err(|error| error.to_string())?;
        if status >= 400 {
            return Err(format!("HTTP {status}"));
        }
        serde_json::from_str(&text).map_err(|error| error.to_string())
    }
}

/// GitHub REST client. `base` is `https://api.github.com` unless a test
/// points it at a local server. This process deletes a branch the official
/// MCP server can create but cannot delete.
pub struct GitHubWeb {
    base: String,
    token: String,
    agent: ureq::Agent,
}

impl GitHubWeb {
    pub fn new(base: impl Into<String>, token: impl Into<String>) -> Self {
        let agent = ureq::Agent::config_builder()
            .http_status_as_error(false)
            .timeout_connect(Some(Duration::from_secs(10)))
            .build()
            .into();
        Self {
            base: base.into(),
            token: token.into(),
            agent,
        }
    }

    /// `PARCAI_GITHUB_TOKEN` is the key. `PARCAI_GITHUB_API` overrides the
    /// base URL. The official GitHub MCP server's key is a different variable
    /// and is hidden from this process.
    pub fn from_env() -> Self {
        let base =
            std::env::var("PARCAI_GITHUB_API").unwrap_or_else(|_| "https://api.github.com".into());
        let token = std::env::var("PARCAI_GITHUB_TOKEN").unwrap_or_default();
        Self::new(base, token)
    }

    /// DELETE `/repos/{owner}/{repo}/git/refs/heads/{branch}`. A 2xx response
    /// is success. GitHub's success is usually 204 with an empty body.
    pub fn delete_branch(&self, owner: &str, repo: &str, branch: &str) -> Result<Value, String> {
        if self.token.is_empty() {
            return Err("set PARCAI_GITHUB_TOKEN".into());
        }
        let Some(url) = github_delete_url(&self.base, owner, repo, branch) else {
            return Err("owner, repo, or branch is not a branch ref".into());
        };
        let response = self
            .agent
            .delete(&url)
            .header("Authorization", &format!("Bearer {}", self.token))
            .header("Accept", "application/vnd.github+json")
            .header("User-Agent", "parcai")
            .header("X-GitHub-Api-Version", "2022-11-28")
            .call()
            .map_err(|error| error.to_string())?;
        let status = response.status().as_u16();
        let text = response
            .into_body()
            .read_to_string()
            .map_err(|error| error.to_string())?;
        if !(200..300).contains(&status) {
            return Err(format!("HTTP {status}"));
        }
        if text.trim().is_empty() {
            return Ok(json!({"deleted": true}));
        }
        Ok(serde_json::from_str(&text).unwrap_or_else(|_| json!({"deleted": true, "body": text})))
    }
}

/// Read JSON-RPC lines from `input` and write replies to `output`.
/// A notification gets no reply.
pub fn serve(slack: &SlackWeb, github: &GitHubWeb) -> std::io::Result<()> {
    let stdin = std::io::stdin();
    let mut stdout = std::io::stdout();
    for line in stdin.lock().lines() {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }
        if let Some(reply) = handle_line(&line, slack, github) {
            writeln!(stdout, "{reply}")?;
            stdout.flush()?;
        }
    }
    Ok(())
}

/// One JSON-RPC line. `None` when the request is a notification.
pub fn handle_line(line: &str, slack: &SlackWeb, github: &GitHubWeb) -> Option<String> {
    let request: Value = serde_json::from_str(line).ok()?;
    let id = request.get("id")?.clone();
    let method = request.get("method").and_then(Value::as_str).unwrap_or("");
    let reply = match method {
        "initialize" => reply(
            &id,
            json!({
                "protocolVersion": "2025-06-18",
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "parcai-tools", "version": env!("CARGO_PKG_VERSION")}
            }),
        ),
        "tools/list" => reply(&id, json!({"tools": tools()})),
        "tools/call" => {
            let name = request
                .pointer("/params/name")
                .and_then(Value::as_str)
                .unwrap_or("");
            let arguments = request
                .pointer("/params/arguments")
                .cloned()
                .unwrap_or(Value::Null);
            reply(&id, call_tool(slack, github, name, &arguments))
        }
        other => error_reply(&id, -32601, &format!("unknown method {other}")),
    };
    Some(reply)
}

fn tools() -> Vec<Value> {
    vec![
        json!({
            "name": SLACK_EDIT_TOOL,
            "description": "Edit a Slack message to the Parcai rollback sentence. Falls back to a thread reply when the edit fails.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "channel": {"type": "string"},
                    "ts": {"type": "string"},
                    "text": {"type": "string"},
                    "idempotency_token": {"type": "string"}
                },
                "required": ["channel", "ts", "text"]
            }
        }),
        json!({
            "name": SLACK_DELETE_TOOL,
            "description": "Delete a Slack message. Unwind uses the edit tool, not this one.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "channel": {"type": "string"},
                    "ts": {"type": "string"}
                },
                "required": ["channel", "ts"]
            }
        }),
        json!({
            "name": GITHUB_DELETE_TOOL,
            "description": "Delete a GitHub branch the agent created. Refuses a name that is not a branch ref.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "owner": {"type": "string"},
                    "repo": {"type": "string"},
                    "branch": {"type": "string"}
                },
                "required": ["owner", "repo", "branch"]
            }
        }),
    ]
}

fn call_tool(slack: &SlackWeb, github: &GitHubWeb, name: &str, arguments: &Value) -> Value {
    if name == GITHUB_DELETE_TOOL {
        let Some(owner) = arguments.get("owner").and_then(Value::as_str) else {
            return tool_error("owner is required");
        };
        let Some(repo) = arguments.get("repo").and_then(Value::as_str) else {
            return tool_error("repo is required");
        };
        let Some(branch) = arguments.get("branch").and_then(Value::as_str) else {
            return tool_error("branch is required");
        };
        return match github.delete_branch(owner, repo, branch) {
            Ok(body) => tool_ok(&body),
            Err(error) => tool_error(&error),
        };
    }
    if name != SLACK_EDIT_TOOL && name != SLACK_DELETE_TOOL {
        return tool_error(&format!("unknown tool {name}"));
    }
    let Some(channel) = arguments.get("channel").and_then(Value::as_str) else {
        return tool_error("channel is required");
    };
    let Some(ts) = arguments.get("ts").and_then(Value::as_str) else {
        return tool_error("ts is required");
    };
    if name == SLACK_DELETE_TOOL {
        return match slack.post("chat.delete", &json!({"channel": channel, "ts": ts})) {
            Ok(body) if slack_ok(&body) => tool_ok(&body),
            Ok(body) => tool_error(&body.to_string()),
            Err(error) => tool_error(&error),
        };
    }
    let text = arguments
        .get("text")
        .and_then(Value::as_str)
        .unwrap_or(ROLLBACK_TEXT);
    let token = arguments
        .get("idempotency_token")
        .and_then(Value::as_str)
        .unwrap_or("");
    match slack.post(
        "chat.update",
        &json!({"channel": channel, "ts": ts, "text": text}),
    ) {
        Ok(body) if slack_ok(&body) => tool_ok(&body),
        _ => {
            let reply_text = if token.is_empty() {
                text.to_string()
            } else {
                format!("{text} ({token})")
            };
            match slack.post(
                "chat.postMessage",
                &json!({"channel": channel, "thread_ts": ts, "text": reply_text}),
            ) {
                Ok(body) if slack_ok(&body) => tool_ok(&body),
                Ok(body) => tool_error(&body.to_string()),
                Err(error) => tool_error(&error),
            }
        }
    }
}

/// `None` when owner, repo, or branch could name a different ref. A branch
/// may contain slashes (`feature/login`). `..`, a leading slash, and an
/// empty segment are refused.
fn github_delete_url(base: &str, owner: &str, repo: &str, branch: &str) -> Option<String> {
    if !github_segment(owner) || !github_segment(repo) || !github_branch(branch) {
        return None;
    }
    let branch_path = branch
        .split('/')
        .map(encode_segment)
        .collect::<Vec<_>>()
        .join("/");
    Some(format!(
        "{}/repos/{}/{}/git/refs/heads/{branch_path}",
        base.trim_end_matches('/'),
        encode_segment(owner),
        encode_segment(repo),
    ))
}

fn github_segment(value: &str) -> bool {
    !value.is_empty()
        && !value.contains('/')
        && !value.contains('\\')
        && !value.contains("..")
        && !value.contains('\0')
}

fn github_branch(branch: &str) -> bool {
    !branch.is_empty()
        && !branch.starts_with('/')
        && !branch.ends_with('/')
        && !branch.contains("//")
        && !branch.contains('\\')
        && !branch.contains('\0')
        && !branch.contains(' ')
        && branch
            .split('/')
            .all(|part| !part.is_empty() && part != "." && part != "..")
}

fn encode_segment(value: &str) -> String {
    let mut out = String::new();
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' => out.push(byte as char),
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

fn slack_ok(body: &Value) -> bool {
    body.get("ok").and_then(Value::as_bool) == Some(true)
}

fn tool_ok(body: &Value) -> Value {
    json!({
        "content": [{"type": "text", "text": body.to_string()}],
        "isError": false
    })
}

fn tool_error(detail: &str) -> Value {
    json!({
        "content": [{"type": "text", "text": detail}],
        "isError": true
    })
}

fn reply(id: &Value, result: Value) -> String {
    json!({"jsonrpc": "2.0", "id": id, "result": result}).to_string()
}

fn error_reply(id: &Value, code: i32, message: &str) -> String {
    json!({"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": message}}).to_string()
}

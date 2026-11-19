//! Parcai is the only MCP server the harness can see.
//!
//! The harness is downstream: it connects to parcai and sends requests.
//! The MCP servers parcai calls are upstream. `PARCAI_UPSTREAMS` names them.
//!
//! `parcai spin` listens on 127.0.0.1 and the harness POSTs JSON-RPC to `/mcp`.
//! The harness does not start parcai, so a harness crash leaves parcai, the
//! filaments, and the adapters running. A tool call is mediated by `dispatch`
//! and the upstream adapter, then forwarded as a `tools/call` to the MCP
//! server that listed the tool.
//!
//! `X-Parcai-Filament` names the filament. Without it, calls use the anonymous
//! filament, which assumes one agent calling tools one after another.

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{json, Value};

use crate::adapter::{AdapterError, DispatchEnvelope, ResourceAdapter};
use crate::adapters::aws_cli::{self, CallClass};
use crate::adapters::upstream::{UpstreamAdapter, UpstreamClient};
use crate::control::{decode_control, encode_error, encode_report, ControlCommand};
use crate::db::{ObservationInsert, ParcaiDb, PolicyOutcome, StepInsert};
use crate::dispatch::dispatch;
use crate::hashing::{
    action_hash, canonical_json, idempotency_token, ActionTarget, FilamentId, StepId,
};
use crate::unwind::{begin, walk_each, UnwindRequest};

/// Stored label prefix for an `X-Parcai-Filament` value that is not a filament id.
const HEADER_LABEL: &str = "header:";

/// Stored label prefix for a W3C trace id (Debt-012: never the filament itself).
const TRACE_LABEL: &str = "trace:";

/// Where a harness request goes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Route {
    /// Parcai answers. The upstream servers are not contacted.
    Reply(String),
    /// The original request line is sent to this upstream server.
    Forward { upstream: usize, message: String },
}

/// Tool names learned from upstream `tools/list` results.
#[derive(Debug, Default)]
pub struct Proxy {
    owners: BTreeMap<String, usize>,
    tools: Vec<Value>,
    /// `credential_id` per upstream index (owner 2026-11-09).
    credentials: Vec<String>,
}

impl Proxy {
    pub fn new() -> Self {
        Self::default()
    }

    /// Remember tools from one upstream server. A name already owned by a
    /// different upstream is an error: the harness would otherwise call the
    /// first server, and unwind would undo that write. A name listed twice by
    /// this same upstream is a different error: the two entries can carry
    /// different schemas, and the harness would only see the first.
    pub fn learn(&mut self, upstream: usize, tools: &[Value]) -> Result<(), String> {
        for tool in tools {
            let Some(name) = tool.get("name").and_then(Value::as_str) else {
                continue;
            };
            if let Some(&owner) = self.owners.get(name) {
                if owner != upstream {
                    return Err(format!(
                        "tool {name} is listed by upstream {owner} ({}) and upstream {upstream} ({})",
                        self.credential(owner),
                        self.credential(upstream),
                    ));
                }
                return Err(format!(
                    "tool {name} is listed twice by upstream {upstream} ({})",
                    self.credential(upstream),
                ));
            }
            self.owners.insert(name.to_string(), upstream);
            self.tools.push(tool.clone());
        }
        Ok(())
    }

    /// Set the step-log `credential_id` for `upstream`.
    pub fn set_credential(&mut self, upstream: usize, credential_id: impl Into<String>) {
        let credential_id = credential_id.into();
        if self.credentials.len() <= upstream {
            self.credentials.resize(upstream + 1, String::new());
        }
        self.credentials[upstream] = credential_id;
    }

    /// The `credential_id` for `upstream`, or `"upstream"` if none was set.
    pub fn credential(&self, upstream: usize) -> &str {
        self.credentials
            .get(upstream)
            .map(String::as_str)
            .filter(|id| !id.is_empty())
            .unwrap_or("upstream")
    }

    /// Upstream index whose `credential_id` matches, if any.
    pub fn upstream_for_credential(&self, credential_id: &str) -> Option<usize> {
        self.credentials
            .iter()
            .position(|id| id == credential_id)
            .or_else(|| (credential_id == "upstream" && self.credentials.is_empty()).then_some(0))
    }

    /// Decide a single JSON-RPC line from the harness.
    pub fn handle(&self, line: &str) -> Result<Route, String> {
        let request: Value = serde_json::from_str(line).map_err(|error| error.to_string())?;
        let id = request.get("id").cloned().unwrap_or(Value::Null);
        let method = request.get("method").and_then(Value::as_str).unwrap_or("");
        match method {
            "initialize" => Ok(Route::Reply(reply(
                &id,
                json!({
                    "protocolVersion": "2025-06-18",
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "parcai", "version": "0.1.0"}
                }),
            ))),
            "tools/list" => Ok(Route::Reply(reply(&id, json!({"tools": self.tools})))),
            "tools/call" => {
                let name = request
                    .pointer("/params/name")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                match self.owners.get(name) {
                    Some(upstream) => Ok(Route::Forward {
                        upstream: *upstream,
                        message: line.trim().to_string(),
                    }),
                    None => Ok(Route::Reply(error_reply(
                        &id,
                        -32602,
                        &format!("unknown tool {name}"),
                    ))),
                }
            }
            other => Ok(Route::Reply(error_reply(
                &id,
                -32601,
                &format!("unknown method {other}"),
            ))),
        }
    }
}

/// Which filament a request belongs to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Scope {
    /// No `X-Parcai-Filament` header. `minted` is true for the first call on
    /// a new anonymous filament.
    Anonymous {
        filament_id: FilamentId,
        minted: bool,
    },
    /// The raw header value. The adapter process resolves it against the step log.
    Header(String),
    /// A W3C `traceparent` trace id when no header was set (owner 2026-11-13).
    Trace(String),
}

/// The 32-hex trace id from a W3C `traceparent` in `_meta`, if it is well formed.
pub fn trace_id_from_meta(meta: Option<&Value>) -> Option<String> {
    let value = meta?.get("traceparent")?.as_str()?;
    let mut parts = value.split('-');
    let version = parts.next()?;
    let trace_id = parts.next()?;
    let parent_id = parts.next()?;
    let flags = parts.next()?;
    if parts.next().is_some() {
        return None;
    }
    if version.len() != 2 || !version.chars().all(|c| c.is_ascii_hexdigit()) {
        return None;
    }
    if trace_id.len() != 32 || !trace_id.chars().all(|c| c.is_ascii_hexdigit()) {
        return None;
    }
    if parent_id.len() != 16 || !parent_id.chars().all(|c| c.is_ascii_hexdigit()) {
        return None;
    }
    if flags.len() != 2 || !flags.chars().all(|c| c.is_ascii_hexdigit()) {
        return None;
    }
    if trace_id.chars().all(|c| c == '0') || parent_id.chars().all(|c| c == '0') {
        return None;
    }
    Some(trace_id.to_ascii_lowercase())
}

/// JSON-RPC code for a call on a severed filament. Matches the adapter's refusal.
pub const SEVERED_CODE: i32 = -32001;

/// JSON-RPC code for a call on a filament whose file says `UNWINDING`.
pub const UNWINDING_CODE: i32 = -32002;

/// Reply to every headerless request once the anonymous filament is severed.
pub const ANONYMOUS_SEVERED_MESSAGE: &str = "Parcai Error: Anonymous filament was severed by an operator.\nRestart the proxy ('parcai stop && parcai spin') or pass 'X-Parcai-Filament: <id>' to execute.";

/// Anonymous mode assumes one agent calling one tool after another. Every
/// call without a header lands on one anonymous filament until `cast` or a
/// restart; neither `initialize` nor time starts a new one.
///
/// Severing the active anonymous filament latches until the process exits,
/// so a headerless loop cannot get onto a fresh filament.
#[derive(Debug, Default)]
pub struct FilamentRouter {
    anonymous: Option<FilamentId>,
    anonymous_ingress_severed: bool,
    last_trace: Option<String>,
    distinct_trace_streak: u8,
}

impl FilamentRouter {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn begin(&mut self, header: Option<&str>) -> Scope {
        if let Some(value) = header {
            return Scope::Header(value.to_string());
        }
        let minted = self.anonymous.is_none();
        let filament_id = *self.anonymous.get_or_insert_with(FilamentId::new);
        Scope::Anonymous {
            filament_id,
            minted,
        }
    }

    /// Start a new anonymous filament now. `None` once the anonymous filament
    /// is severed: only a restart lifts that.
    pub fn cast(&mut self) -> Option<FilamentId> {
        if self.anonymous_ingress_severed {
            return None;
        }
        let filament_id = FilamentId::new();
        self.anonymous = Some(filament_id);
        Some(filament_id)
    }

    /// Latch if `filament_id` is the active anonymous filament. Returns whether it latched.
    pub fn sever(&mut self, filament_id: FilamentId) -> bool {
        let active = self.anonymous == Some(filament_id);
        if active {
            self.anonymous_ingress_severed = true;
        }
        active
    }

    /// The severed anonymous filament, for a request that is not header- or
    /// trace-scoped.
    pub fn severed(&self, scoped: bool) -> Option<FilamentId> {
        if scoped || !self.anonymous_ingress_severed {
            return None;
        }
        self.anonymous
    }

    /// Record a trace id used as a filament signal. After three different ids
    /// in a row, returns a warning: the client is likely minting a new trace
    /// per call instead of wrapping the run in one parent span.
    pub fn note_trace(&mut self, trace_id: &str) -> Option<&'static str> {
        if self.last_trace.as_deref() == Some(trace_id) {
            self.distinct_trace_streak = 0;
            return None;
        }
        self.last_trace = Some(trace_id.to_string());
        self.distinct_trace_streak = self.distinct_trace_streak.saturating_add(1);
        if self.distinct_trace_streak < 3 {
            return None;
        }
        self.distinct_trace_streak = 0;
        Some(
            "parcai: three different trace ids in a row; each call is likely opening its own trace. Wrap the agent run in one parent span, or set X-Parcai-Filament.",
        )
    }
}

fn reply(id: &Value, result: Value) -> String {
    json!({"jsonrpc": "2.0", "id": id, "result": result}).to_string()
}

fn error_reply(id: &Value, code: i32, message: &str) -> String {
    json!({"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": message}}).to_string()
}

/// The upstream MCP servers named by `PARCAI_UPSTREAMS`.
///
/// One or more entries separated by `;;`; see [`parse_upstreams`]. An empty
/// value is an error. Parcai does not start a server of its own.
pub fn configured_upstreams() -> Result<Vec<Upstream>, String> {
    upstreams_from(&std::env::var("PARCAI_UPSTREAMS").unwrap_or_default())
}

/// Parse `raw` the way [`configured_upstreams`] parses the environment variable.
pub fn upstreams_from(raw: &str) -> Result<Vec<Upstream>, String> {
    let entries = parse_upstreams(raw)?;
    if entries.is_empty() {
        return Err(
            "PARCAI_UPSTREAMS is unset. Name the upstream MCP servers, separated by ;;.".into(),
        );
    }
    Ok(entries)
}

/// One `PARCAI_UPSTREAMS` entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Upstream {
    /// A command parcai starts and talks to over stdio. It inherits parcai's
    /// environment.
    Local(Vec<String>),
    /// A hosted MCP server parcai calls over HTTP.
    Remote { url: String, key: Option<KeySource> },
}

impl Upstream {
    /// The `credential_id` written on steps for calls to this upstream
    /// (owner 2026-11-09). Duplicate detection is scoped per account, so two
    /// Stripe accounts must not share a slot. A hosted entry uses its host;
    /// a local entry uses the command's base name.
    pub fn credential_id(&self) -> String {
        match self {
            Self::Remote { url, .. } => {
                let after_scheme = url.split_once("://").map(|(_, rest)| rest).unwrap_or(url);
                let authority = after_scheme.split('/').next().unwrap_or(after_scheme);
                let host = match authority.strip_prefix('[') {
                    Some(rest) => rest.split(']').next().unwrap_or(rest),
                    None => authority.split(':').next().unwrap_or(authority),
                };
                if host.is_empty() {
                    url.clone()
                } else {
                    host.to_string()
                }
            }
            Self::Local(argv) => argv
                .first()
                .map(|command| {
                    std::path::Path::new(command)
                        .file_name()
                        .and_then(|name| name.to_str())
                        .unwrap_or(command)
                        .to_string()
                })
                .unwrap_or_else(|| "local".into()),
        }
    }
}

/// Where a hosted upstream's key comes from. Never the key itself.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KeySource {
    /// `bearer_env=NAME`: send `Authorization: Bearer <$NAME>`.
    BearerEnv(String),
    /// `header_env=NAME`: send `Authorization: <$NAME>`, for schemes such as
    /// Atlassian's Basic auth.
    HeaderEnv(String),
    /// `bearer_keychain=NAME`: like `bearer_env`, from the OS keychain entry
    /// with service `parcai` and user `NAME`.
    BearerKeychain(String),
    /// `header_keychain=NAME`: like `header_env`, from that keychain entry.
    HeaderKeychain(String),
}

/// OS keychain service name for parcai's upstream keys.
pub const KEYCHAIN_SERVICE: &str = "parcai";

/// Parse `;;`-separated entries. An entry starting with `https://`, or
/// `http://` to a loopback host, is hosted; anything else is a command.
pub fn parse_upstreams(raw: &str) -> Result<Vec<Upstream>, String> {
    raw.split(";;")
        .map(str::trim)
        .filter(|entry| !entry.is_empty())
        .map(parse_upstream)
        .collect()
}

fn parse_upstream(entry: &str) -> Result<Upstream, String> {
    let mut words = entry.split_whitespace();
    let first = words.next().unwrap_or_default();
    if !first.starts_with("https://") && !first.starts_with("http://") {
        return Ok(Upstream::Local(
            std::iter::once(first)
                .chain(words)
                .map(str::to_string)
                .collect(),
        ));
    }
    let refuse = |why: &str| Err(format!("upstream {first}: {why}"));
    if first.starts_with("http://") && !loopback(first) {
        return refuse("use https; plain http is allowed only to 127.0.0.1 or localhost");
    }
    let mut key = None;
    for option in words {
        let source = match option.split_once('=') {
            Some((_, "")) => return refuse("name the variable or keychain entry"),
            Some(("bearer_env", name)) => KeySource::BearerEnv(name.into()),
            Some(("header_env", name)) => KeySource::HeaderEnv(name.into()),
            Some(("bearer_keychain", name)) => KeySource::BearerKeychain(name.into()),
            Some(("header_keychain", name)) => KeySource::HeaderKeychain(name.into()),
            _ => return refuse(
                "unknown option; a key comes from bearer_env, header_env, bearer_keychain or header_keychain, never inline",
            ),
        };
        if key.replace(source).is_some() {
            return refuse("name one key source");
        }
    }
    Ok(Upstream::Remote {
        url: first.to_string(),
        key,
    })
}

fn loopback(url: &str) -> bool {
    let authority = url
        .trim_start_matches("http://")
        .split('/')
        .next()
        .unwrap_or_default();
    let host = match authority.strip_prefix('[') {
        Some(rest) => rest.split(']').next().unwrap_or_default(),
        None => authority.split(':').next().unwrap_or_default(),
    };
    matches!(host, "127.0.0.1" | "localhost" | "::1")
}

/// A hosted MCP server reached over Streamable HTTP. One request at a time,
/// like a local [`LocalUpstream`].
pub struct RemoteUpstream {
    url: String,
    authorization: Option<String>,
    agent: ureq::Agent,
    session: Option<String>,
    protocol_version: Option<String>,
}

impl RemoteUpstream {
    /// `authorization` is the whole `Authorization` header value, if any.
    pub fn new(url: String, authorization: Option<String>) -> Self {
        let agent = ureq::Agent::config_builder()
            .http_status_as_error(false)
            .timeout_connect(Some(std::time::Duration::from_secs(10)))
            .build()
            .into();
        Self {
            url,
            authorization,
            agent,
            session: None,
            protocol_version: None,
        }
    }

    /// POST one JSON-RPC line and return the reply line. A notification
    /// returns an empty string. Errors name the URL, never the key.
    pub fn exchange(&mut self, line: &str) -> Result<String, String> {
        let fail = |why: String| format!("upstream {}: {why}", self.url);
        let request: Value = serde_json::from_str(line).map_err(|e| fail(e.to_string()))?;
        let method = request.get("method").and_then(Value::as_str).unwrap_or("");
        let mut post = self
            .agent
            .post(&self.url)
            .header("Accept", "application/json, text/event-stream")
            .header("Mcp-Method", method);
        if let Some(name) = request.pointer("/params/name").and_then(Value::as_str) {
            post = post.header("Mcp-Name", name);
        }
        if let Some(authorization) = &self.authorization {
            post = post.header("Authorization", authorization);
        }
        if let Some(session) = &self.session {
            post = post.header("Mcp-Session-Id", session);
        }
        if let Some(version) = &self.protocol_version {
            post = post.header("MCP-Protocol-Version", version);
        }
        let mut response = post
            .content_type("application/json")
            .send(line)
            .map_err(|e| fail(e.to_string()))?;
        let status = response.status().as_u16();
        if status >= 400 {
            return Err(fail(format!("HTTP {status}")));
        }
        let header = |name: &str| {
            response
                .headers()
                .get(name)
                .and_then(|value| value.to_str().ok())
                .map(str::to_string)
        };
        if let Some(session) = header("Mcp-Session-Id") {
            self.session = Some(session);
        }
        let streamed =
            header("Content-Type").is_some_and(|kind| kind.contains("text/event-stream"));
        let body = response
            .body_mut()
            .read_to_string()
            .map_err(|e| fail(e.to_string()))?;
        let Some(id) = request.get("id") else {
            return Ok(String::new());
        };
        let reply = if streamed {
            reply_in_stream(&body, id).ok_or_else(|| fail("stream ended without a reply".into()))?
        } else {
            body.trim().to_string()
        };
        if method == "initialize" {
            self.protocol_version = serde_json::from_str::<Value>(&reply)
                .ok()
                .and_then(|reply| {
                    reply
                        .pointer("/result/protocolVersion")?
                        .as_str()
                        .map(str::to_string)
                });
        }
        Ok(reply)
    }
}

/// The `data` of the first server-sent event that is the response to `id`.
fn reply_in_stream(body: &str, id: &Value) -> Option<String> {
    body.replace("\r\n", "\n").split("\n\n").find_map(|event| {
        let data: Vec<&str> = event
            .lines()
            .filter_map(|line| line.strip_prefix("data:"))
            .map(|data| data.strip_prefix(' ').unwrap_or(data))
            .collect();
        let data = data.join("\n");
        let message: Value = serde_json::from_str(&data).ok()?;
        let answers = message.get("id") == Some(id)
            && (message.get("result").is_some() || message.get("error").is_some());
        answers.then_some(data)
    })
}

/// The `Authorization` header value for `source`, read through `env` or
/// `keychain` once at start. Errors name the variable or entry and never
/// echo a value.
pub fn authorization(
    source: &KeySource,
    env: impl Fn(&str) -> Option<String>,
    keychain: impl Fn(&str) -> Result<String, String>,
) -> Result<String, String> {
    let (value, bearer) = match source {
        KeySource::BearerEnv(name) | KeySource::HeaderEnv(name) => {
            let value = env(name)
                .filter(|value| !value.is_empty())
                .ok_or_else(|| format!("environment variable {name} is unset or empty"))?;
            (value, matches!(source, KeySource::BearerEnv(_)))
        }
        KeySource::BearerKeychain(name) | KeySource::HeaderKeychain(name) => {
            let value = keychain(name)?;
            if value.is_empty() {
                return Err(format!("keychain entry {KEYCHAIN_SERVICE}/{name} is empty"));
            }
            (value, matches!(source, KeySource::BearerKeychain(_)))
        }
    };
    Ok(if bearer {
        format!("Bearer {value}")
    } else {
        value
    })
}

/// Read the keychain entry `parcai`/`name`.
pub fn keychain_secret(name: &str) -> Result<String, String> {
    keyring::Entry::new(KEYCHAIN_SERVICE, name)
        .and_then(|entry| entry.get_password())
        .map_err(|error| keychain_error(&error, name))
}

/// An operator-facing message for a keychain failure on entry `name`.
pub fn keychain_error(error: &keyring::Error, name: &str) -> String {
    match error {
        keyring::Error::NoDefaultStore => format!(
            "no OS keychain is available here for {name} (for example Linux without a Secret Service daemon); \
             use bearer_env=NAME or header_env=NAME instead"
        ),
        keyring::Error::NoEntry => {
            format!("no keychain entry {KEYCHAIN_SERVICE}/{name}")
        }
        other => format!("keychain entry {KEYCHAIN_SERVICE}/{name}: {other}"),
    }
}

struct LocalUpstream {
    stdin: Option<ChildStdin>,
    stdout: BufReader<std::process::ChildStdout>,
    child: Child,
}

impl LocalUpstream {
    /// Start `argv` with parcai's environment minus the `hidden` variables.
    fn spawn(argv: &[String], hidden: &[&str]) -> Result<Self, String> {
        let mut command = Command::new(&argv[0]);
        for name in hidden {
            command.env_remove(name);
        }
        command
            .args(&argv[1..])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit());
        // Ctrl-C on `parcai spin` must not reach the adapter mid-call.
        #[cfg(unix)]
        std::os::unix::process::CommandExt::process_group(&mut command, 0);
        let mut child = command
            .spawn()
            .map_err(|error| format!("upstream {}: {error}", argv[0]))?;
        let stdin = child.stdin.take().ok_or("upstream stdin")?;
        let stdout = child.stdout.take().ok_or("upstream stdout")?;
        Ok(Self {
            stdin: Some(stdin),
            stdout: BufReader::new(stdout),
            child,
        })
    }

    fn exchange(&mut self, line: &str) -> Result<String, String> {
        let stdin = self.stdin.as_mut().ok_or("upstream is closed")?;
        writeln!(stdin, "{line}").map_err(|error| error.to_string())?;
        stdin.flush().map_err(|error| error.to_string())?;
        let mut response = String::new();
        self.stdout
            .read_line(&mut response)
            .map_err(|error| error.to_string())?;
        if response.is_empty() {
            return Err("upstream closed its output".into());
        }
        Ok(response.trim().to_string())
    }

    /// Send a notification. MCP servers do not answer one.
    fn notify(&mut self, line: &str) -> Result<(), String> {
        let stdin = self.stdin.as_mut().ok_or("upstream is closed")?;
        writeln!(stdin, "{line}").map_err(|error| error.to_string())?;
        stdin.flush().map_err(|error| error.to_string())
    }
}

/// A started upstream, local or hosted.
enum Link {
    Local(LocalUpstream),
    Remote(RemoteUpstream),
}

impl Link {
    fn exchange(&mut self, line: &str) -> Result<String, String> {
        match self {
            Link::Local(upstream) => upstream.exchange(line),
            Link::Remote(remote) => remote.exchange(line),
        }
    }

    fn notify(&mut self, line: &str) -> Result<(), String> {
        match self {
            Link::Local(upstream) => upstream.notify(line),
            Link::Remote(remote) => remote.exchange(line).map(drop),
        }
    }
}

impl Drop for LocalUpstream {
    /// Closing stdin lets the adapter finish an unwind it is running, then exit.
    fn drop(&mut self) {
        drop(self.stdin.take());
        let _ = self.child.wait();
    }
}

/// Start local upstreams, connect to hosted ones, and learn their tools.
/// Hosted keys are read through `env` here, once. No local upstream sees a
/// variable that any entry names as a key source.
pub fn start_upstreams(
    entries: Vec<Upstream>,
    env: impl Fn(&str) -> Option<String>,
) -> Result<(Proxy, Forward), String> {
    let hidden: Vec<&str> = entries
        .iter()
        .filter_map(|entry| match entry {
            Upstream::Remote {
                key: Some(KeySource::BearerEnv(name) | KeySource::HeaderEnv(name)),
                ..
            } => Some(name.as_str()),
            _ => None,
        })
        .collect();
    let mut upstreams = Vec::with_capacity(entries.len());
    let mut proxy = Proxy::new();
    for (index, entry) in entries.iter().enumerate() {
        let mut upstream = match entry {
            Upstream::Local(argv) => Link::Local(LocalUpstream::spawn(argv, &hidden)?),
            Upstream::Remote { url, key } => {
                let authorization = key
                    .as_ref()
                    .map(|key| authorization(key, &env, keychain_secret))
                    .transpose()
                    .map_err(|error| format!("upstream {url}: {error}"))?;
                Link::Remote(RemoteUpstream::new(url.clone(), authorization))
            }
        };
        upstream.exchange(
            &json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{
                "protocolVersion": "2025-06-18",
                "capabilities": {},
                "clientInfo": {"name": "parcai", "version": env!("CARGO_PKG_VERSION")}
            }})
            .to_string(),
        )?;
        upstream
            .notify(&json!({"jsonrpc":"2.0","method":"notifications/initialized"}).to_string())?;
        let listed = upstream
            .exchange(&json!({"jsonrpc":"2.0","id":2,"method":"tools/list"}).to_string())?;
        let listed: Value = serde_json::from_str(&listed).map_err(|error| error.to_string())?;
        let tools = listed
            .pointer("/result/tools")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        proxy.set_credential(index, entry.credential_id());
        proxy.learn(index, &tools)?;
        upstreams.push(upstream);
    }
    Ok((
        proxy,
        Box::new(move |index, line| upstreams[index].exchange(line)),
    ))
}

/// Sends one JSON-RPC line to upstream `index` and returns its reply line.
pub type Forward = Box<dyn FnMut(usize, &str) -> Result<String, String> + Send>;

/// What `parcai spin` does with one POSTed JSON-RPC message.
pub struct Gateway {
    proxy: Proxy,
    router: Mutex<FilamentRouter>,
    forward: Arc<Mutex<Option<Forward>>>,
    in_flight: AtomicUsize,
    database: Option<std::path::PathBuf>,
}

impl Gateway {
    pub fn new(proxy: Proxy, forward: Forward) -> Self {
        Self {
            proxy,
            router: Mutex::new(FilamentRouter::new()),
            forward: Arc::new(Mutex::new(Some(forward))),
            in_flight: AtomicUsize::new(0),
            database: None,
        }
    }

    /// Refuse tool calls on filaments that `PARCAI_DB` says are `UNWINDING`.
    pub fn with_database(mut self, database: impl AsRef<std::path::Path>) -> Self {
        self.database = Some(database.as_ref().to_path_buf());
        self
    }

    /// `header` is the `X-Parcai-Filament` value. `None` means 202 with no body.
    pub fn handle(&self, body: &str, header: Option<&str>) -> Option<String> {
        let request: Value = match serde_json::from_str(body) {
            Ok(request) => request,
            Err(error) => return Some(error_reply(&Value::Null, -32700, &error.to_string())),
        };
        let id = request.get("id").cloned()?;
        let trace_id = header
            .is_none()
            .then(|| trace_id_from_meta(request.pointer("/params/_meta")))
            .flatten();
        if self
            .router
            .lock()
            .expect("router")
            .severed(header.is_some() || trace_id.is_some())
            .is_some()
        {
            return Some(error_reply(&id, SEVERED_CODE, ANONYMOUS_SEVERED_MESSAGE));
        }
        match self.proxy.handle(body) {
            Err(error) => Some(error_reply(&id, -32700, &error)),
            Ok(Route::Reply(reply)) => Some(reply),
            Ok(Route::Forward { upstream, message }) => {
                let scope = {
                    let mut router = self.router.lock().expect("router");
                    if let Some(value) = header {
                        Scope::Header(value.to_string())
                    } else if let Some(trace_id) = trace_id {
                        if let Some(warning) = router.note_trace(&trace_id) {
                            eprintln!("{warning}");
                        }
                        Scope::Trace(trace_id)
                    } else {
                        router.begin(None)
                    }
                };
                if let Scope::Anonymous {
                    filament_id,
                    minted: true,
                } = &scope
                {
                    eprintln!("parcai: anonymous filament {filament_id}");
                }
                if let Some(refusal) = self.refuse_unwinding(&id, &scope) {
                    return Some(refusal);
                }
                Some(self.dispatch_tools_call(&id, upstream, &message, &scope))
            }
        }
    }

    /// Mediate a tools/call through `dispatch`, then forward to the upstream.
    fn dispatch_tools_call(
        &self,
        id: &Value,
        upstream: usize,
        message: &str,
        scope: &Scope,
    ) -> String {
        let request: Value = match serde_json::from_str(message) {
            Ok(request) => request,
            Err(error) => return error_reply(id, -32700, &error.to_string()),
        };
        let name = request
            .pointer("/params/name")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let mut arguments = request
            .pointer("/params/arguments")
            .cloned()
            .unwrap_or_else(|| json!({}));
        if let Some(object) = arguments.as_object_mut() {
            object.remove("filament_id");
        }

        let Some(database) = self.database.as_deref() else {
            // No step log configured: bare-forward (routing-only tests).
            let message = with_scope(message, scope);
            return match self.forward.lock().expect("forward").as_mut() {
                Some(forward) => forward(upstream, &message)
                    .unwrap_or_else(|error| error_reply(id, -32603, &error)),
                None => error_reply(id, -32603, "parcai is stopping"),
            };
        };

        let credential_id = self.proxy.credential(upstream).to_string();
        let client = IndexedClient {
            upstream,
            forward: Arc::clone(&self.forward),
        };
        let adapter = UpstreamAdapter::new(credential_id.clone(), &client);
        let side_effecting = !matches!(
            (name.as_str(), aws_cli::classify(&arguments)),
            ("call_aws", CallClass::Observe)
        );

        let outcome = (|| -> Result<Value, String> {
            let mut log = ParcaiDb::open(database).map_err(|error| error.to_string())?;
            let filament_id = ensure_scope_filament(&mut log, scope, &credential_id)?;
            if log
                .is_severed(filament_id)
                .map_err(|error| error.to_string())?
            {
                return Err("filament is severed".into());
            }
            let urn = adapter
                .resource_urn(&name, &arguments)
                .map_err(|error| format!("{error:?}"))?;
            let args =
                canonical_json(&arguments.to_string()).map_err(|error| format!("{error:?}"))?;
            let last = log
                .last_step(filament_id)
                .map_err(|error| error.to_string())?;
            let step_id = StepId::new(last + 1).expect("step");
            let target = ActionTarget {
                adapter_id: &credential_id,
                operation: &name,
                args: &args,
                resource_urn: &urn,
            };
            let token = idempotency_token(filament_id, step_id, &target);
            let hash = action_hash(&credential_id, &target);
            let mut envelope = DispatchEnvelope::new(&credential_id, &name, urn.clone(), arguments);
            envelope.side_effecting = side_effecting;
            let step = side_effecting.then_some((
                StepInsert {
                    filament_id,
                    step_id,
                    credential_id: &credential_id,
                    target: &target,
                    idempotency_token: &token,
                    action_hash: &hash,
                    policy_reason: None,
                    duplicate_of: None,
                },
                PolicyOutcome::Allowed,
            ));
            let started = Instant::now();
            let dispatched = dispatch(&adapter, &mut log, envelope, token.clone(), step)
                .map_err(|error| format!("{error:?}"))?;
            let latency_ms = started.elapsed().as_millis() as i64;
            let (status, body) = match &dispatched.output {
                Ok(output) => ("ok", output.to_string()),
                Err(error) => ("error", format!("{error:?}")),
            };
            if !side_effecting {
                let digest = sha256_hex(body.as_bytes());
                log.record_observation(ObservationInsert {
                    filament_id,
                    after_step_id: last,
                    tool_name: &name,
                    args_json: args.as_str(),
                    status,
                    latency_ms,
                    result_sha256: &digest,
                    result_bytes: body.len() as i64,
                })
                .map_err(|error| error.to_string())?;
            }
            let output = dispatched.output.map_err(|error| format!("{error:?}"))?;
            Ok(json!({
                "content": [{"type": "text", "text": output.to_string()}],
                "isError": false
            }))
        })();

        match outcome {
            Ok(result) => json!({"jsonrpc": "2.0", "id": id, "result": result}).to_string(),
            Err(error) => error_reply(id, -32603, &error),
        }
    }

    /// The -32002 reply if the step log says this call's filament is
    /// `UNWINDING`. Reads only: a filament with no file yet is not unwinding.
    fn refuse_unwinding(&self, id: &Value, scope: &Scope) -> Option<String> {
        let database = self.database.as_deref()?;
        let check = || -> Result<Option<FilamentId>, crate::db::DbError> {
            if !database.exists() {
                return Ok(None);
            }
            let log = crate::db::ParcaiDb::open_readonly(database)?;
            let filament_id = match scope {
                Scope::Anonymous { filament_id, .. } => Some(*filament_id),
                Scope::Header(value) => match FilamentId::parse(value) {
                    Ok(filament_id) => Some(filament_id),
                    Err(_) => log.filament_for_label(&format!("{HEADER_LABEL}{value}"))?,
                },
                Scope::Trace(trace_id) => {
                    log.filament_for_label(&format!("{TRACE_LABEL}{trace_id}"))?
                }
            };
            let Some(filament_id) = filament_id else {
                return Ok(None);
            };
            if !crate::db::filament_file(database, filament_id).exists() {
                return Ok(None);
            }
            Ok(log.is_unwinding(filament_id)?.then_some(filament_id))
        };
        match check() {
            Ok(None) => None,
            Ok(Some(filament_id)) => Some(error_reply(
                id,
                UNWINDING_CODE,
                &format!("Parcai Error: filament {filament_id} is UNWINDING. Tool calls on it are refused until the unwind finishes."),
            )),
            Err(error) => Some(error_reply(id, -32603, &error.to_string())),
        }
    }

    /// Start a new anonymous filament for headerless calls. `None` after a sever.
    pub fn cast(&self) -> Option<FilamentId> {
        self.router.lock().expect("router").cast()
    }

    /// Latch headerless ingress if `filament_id` is the active anonymous filament.
    pub fn sever(&self, filament_id: FilamentId) -> bool {
        self.router.lock().expect("router").sever(filament_id)
    }

    /// Write the sever into the step log so later calls on `filament_id` are
    /// refused. `Ok(false)` when no step log is configured.
    pub fn record_sever(&self, filament_id: FilamentId) -> Result<bool, String> {
        let Some(database) = self.database.as_deref() else {
            return Ok(false);
        };
        let log = ParcaiDb::open(database).map_err(|error| error.to_string())?;
        if !log
            .filament_exists(filament_id)
            .map_err(|error| error.to_string())?
        {
            return Err("filament_id is not in this step log".into());
        }
        log.record_sever(filament_id)
            .map_err(|error| error.to_string())?;
        Ok(true)
    }

    /// Start an operator unwind on a background thread. The reply is
    /// `started: true` once the filament is `UNWINDING`. The finished report
    /// is written beside the step log for the CLI to read.
    pub fn unwind(&self, filament_id: FilamentId, request: UnwindRequest) -> String {
        let Some(database) = self.database.as_deref() else {
            return encode_error("PARCAI_DB is not configured");
        };
        let log = match ParcaiDb::open(database) {
            Ok(log) => log,
            Err(error) => return encode_error(&error.to_string()),
        };
        match log.filament_exists(filament_id) {
            Ok(true) => {}
            Ok(false) => return encode_error(&format!("unknown filament {filament_id}")),
            Err(error) => return encode_error(&error.to_string()),
        }
        let credentials = match unwind_credentials(&log, filament_id, &request) {
            Ok(credentials) => credentials,
            Err(error) => return encode_error(&error),
        };
        let mut upstreams = Vec::with_capacity(credentials.len());
        for adapter_id in &credentials {
            let Some(upstream) = self.proxy.upstream_for_credential(adapter_id) else {
                return encode_error(&format!(
                    "no upstream configured for credential {adapter_id}"
                ));
            };
            upstreams.push((adapter_id.clone(), upstream));
        }
        let report_path = unwind_report_path(database, filament_id);
        let _ = std::fs::remove_file(&report_path);
        let lock = match begin(&log, filament_id) {
            Ok(lock) => lock,
            Err(error) => return encode_error(&format!("{error:?}")),
        };
        let db_path = database.to_path_buf();
        let forward = Arc::clone(&self.forward);
        thread::spawn(move || {
            let adapters: Vec<(String, UpstreamAdapter<IndexedClient>)> = upstreams
                .into_iter()
                .map(|(adapter_id, upstream)| {
                    let client = IndexedClient {
                        upstream,
                        forward: Arc::clone(&forward),
                    };
                    let adapter = UpstreamAdapter::new(adapter_id.clone(), client);
                    (adapter_id, adapter)
                })
                .collect();
            let mut walked = match ParcaiDb::open(&db_path) {
                Ok(log) => log,
                Err(error) => {
                    let _ = std::fs::write(&report_path, encode_error(&error.to_string()));
                    drop(lock);
                    return;
                }
            };
            let text = match walk_each(
                |id| {
                    adapters
                        .iter()
                        .find(|(adapter_id, _)| adapter_id == id)
                        .map(|(_, adapter)| adapter)
                        .ok_or_else(|| AdapterError::CompensationNotRecorded {
                            detail: format!("no upstream configured for credential {id}"),
                        })
                },
                &mut walked,
                filament_id,
                request,
                lock,
            ) {
                Ok(report) => encode_report(&report),
                Err(error) => encode_error(&format!("{error:?}")),
            };
            let _ = std::fs::write(&report_path, text);
        });
        json!({"ok": true, "started": true, "filament_id": filament_id.to_string()}).to_string()
    }

    /// Close the upstream adapters. Waits for each to exit.
    pub fn close(&self) {
        drop(self.forward.lock().expect("forward").take());
    }
}

/// Credentials the walk will call. One entry per upstream, however many that is.
/// A Pivot has no inverse, so it adds none. An empty filament is an error.
/// A filament with nothing left to send still unwinds (it may only halt).
fn unwind_credentials(
    log: &ParcaiDb,
    filament_id: FilamentId,
    request: &UnwindRequest,
) -> Result<Vec<String>, String> {
    let rows = log
        .unwind_rows(filament_id, request.keep_through)
        .map_err(|error| error.to_string())?;
    let mut ids = std::collections::BTreeSet::new();
    for row in &rows {
        if let Some(handle) = &row.handle {
            ids.insert(handle.adapter_id.clone());
            continue;
        }
        if row.status != "UNKNOWN" {
            continue;
        }
        let step_id = StepId::new(row.step_id)
            .ok_or_else(|| format!("step {} is not a step id", row.step_id))?;
        let record = log
            .get_step(filament_id, step_id)
            .map_err(|error| error.to_string())?
            .ok_or_else(|| format!("step {} is not in the log", row.step_id))?;
        ids.insert(record.adapter_id);
    }
    if ids.is_empty()
        && rows.is_empty()
        && log
            .last_step(filament_id)
            .map_err(|error| error.to_string())?
            == 0
    {
        return Err(format!("filament {filament_id} has no steps"));
    }
    Ok(ids.into_iter().collect())
}

fn sha256_hex(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// Forwards `tools/call` through the shared Gateway forwarder.
struct IndexedClient {
    upstream: usize,
    forward: Arc<Mutex<Option<Forward>>>,
}

impl UpstreamClient for IndexedClient {
    fn call_tool(&self, name: &str, arguments: &Value) -> Result<Value, AdapterError> {
        let request = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {"name": name, "arguments": arguments}
        });
        let reply = {
            let mut guard = self.forward.lock().expect("forward");
            match guard.as_mut() {
                Some(forward) => forward(self.upstream, &request.to_string()),
                None => Err("parcai is stopping".into()),
            }
        }
        .map_err(|detail| crate::failure_from_upstream_transport(&detail))?;
        let reply: Value =
            serde_json::from_str(&reply).map_err(|error| AdapterError::NotApplied {
                adapter_id: "upstream".into(),
                detail: error.to_string(),
            })?;
        if let Some(error) = reply.get("error") {
            return Err(AdapterError::NotApplied {
                adapter_id: "upstream".into(),
                detail: error.to_string(),
            });
        }
        Ok(reply.get("result").cloned().unwrap_or(Value::Null))
    }
}

/// Register the filament named by `scope` in the step log.
fn ensure_scope_filament(
    log: &mut ParcaiDb,
    scope: &Scope,
    credential_id: &str,
) -> Result<FilamentId, String> {
    match scope {
        Scope::Anonymous { filament_id, .. } => {
            log.ensure_filament(*filament_id, credential_id, None, Some("anonymous"))
                .map_err(|error| error.to_string())?;
            Ok(*filament_id)
        }
        Scope::Header(value) => ensure_labeled_filament(log, credential_id, HEADER_LABEL, value),
        Scope::Trace(trace_id) => {
            ensure_labeled_filament(log, credential_id, TRACE_LABEL, trace_id)
        }
    }
}

fn ensure_labeled_filament(
    log: &mut ParcaiDb,
    credential_id: &str,
    prefix: &str,
    value: &str,
) -> Result<FilamentId, String> {
    if prefix == HEADER_LABEL {
        if let Ok(filament_id) = FilamentId::parse(value) {
            return match log.filament_exists(filament_id) {
                Ok(true) => Ok(filament_id),
                Ok(false) => Err(format!("unknown filament {value}")),
                Err(error) => Err(error.to_string()),
            };
        }
    }
    let label = format!("{prefix}{value}");
    if let Some(filament_id) = log
        .filament_for_label(&label)
        .map_err(|error| error.to_string())?
    {
        return Ok(filament_id);
    }
    let filament_id = FilamentId::new();
    log.ensure_filament(filament_id, credential_id, None, Some(&label))
        .map_err(|error| error.to_string())?;
    Ok(filament_id)
}

/// Put parcai's filament choice in `params._meta`. A client cannot set these keys.
fn with_scope(message: &str, scope: &Scope) -> String {
    let Ok(mut request) = serde_json::from_str::<Value>(message) else {
        return message.to_string();
    };
    let Some(params) = request.get_mut("params").and_then(Value::as_object_mut) else {
        return message.to_string();
    };
    let meta = params.entry("_meta").or_insert_with(|| json!({}));
    if !meta.is_object() {
        *meta = json!({});
    }
    let meta = meta.as_object_mut().expect("object");
    meta.retain(|key, _| !key.starts_with("parcai/"));
    match scope {
        Scope::Anonymous { filament_id, .. } => {
            meta.insert("parcai/filament_id".into(), json!(filament_id.to_string()));
        }
        Scope::Header(value) => {
            meta.insert("parcai/filament".into(), json!(value));
        }
        Scope::Trace(trace_id) => {
            meta.insert("parcai/filament".into(), json!(trace_id));
        }
    }
    request.to_string()
}

/// One line on the `parcai spin` control socket: `stop`, `cast`,
/// `sever <filament_id>`, or a JSON `unwind` object.
pub fn spin_control(line: &str, gateway: &Gateway, stop: &AtomicBool) -> String {
    let trimmed = line.trim();
    if trimmed.starts_with('{') {
        return match decode_control(trimmed) {
            Ok(ControlCommand::Unwind {
                filament_id,
                request,
            }) => gateway.unwind(filament_id, request),
            Ok(ControlCommand::Sever { filament_id }) => {
                spin_control(&format!("sever {filament_id}"), gateway, stop)
            }
            Err(error) => encode_error(&error),
        };
    }
    let mut words = trimmed.split_whitespace();
    match (words.next(), words.next(), words.next()) {
        (Some("stop"), None, None) => {
            stop.store(true, Ordering::SeqCst);
            eprintln!("parcai: stopping after calls in flight");
            json!({"ok": true, "stopping": true}).to_string()
        }
        (Some("cast"), None, None) => match gateway.cast() {
            Some(filament_id) => {
                eprintln!("parcai: anonymous filament {filament_id} (cast)");
                json!({"ok": true, "filament_id": filament_id.to_string()}).to_string()
            }
            None => json!({"ok": false, "error": "the anonymous filament is severed; restart parcai spin ('parcai stop && parcai spin') to start a new one"}).to_string(),
        },
        (Some("sever"), Some(id), None) => match FilamentId::parse(id) {
            Ok(filament_id) => {
                let latched = gateway.sever(filament_id);
                if latched {
                    eprintln!("parcai: anonymous filament {filament_id} severed; headerless requests are refused until restart");
                }
                match gateway.record_sever(filament_id) {
                    Ok(severed) => json!({"ok": true, "severed": severed, "anonymous_ingress_severed": latched}),
                    Err(_) if latched => json!({"ok": true, "severed": false, "anonymous_ingress_severed": true}),
                    Err(error) => json!({"ok": false, "error": error}),
                }
                .to_string()
            }
            Err(_) => json!({"ok": false, "error": "filament_id is not a runtime id"}).to_string(),
        },
        _ => json!({"ok": false, "error": format!("unknown command {}", trimmed)}).to_string(),
    }
}

/// Socket beside the step log where `parcai stop` reaches `parcai spin`.
pub fn spin_socket_path(database: &std::path::Path) -> std::path::PathBuf {
    database
        .parent()
        .unwrap_or_else(|| std::path::Path::new("."))
        .join("parcai-spin.sock")
}

/// Where a background unwind writes its JSON report when the walk finishes.
pub fn unwind_report_path(
    database: &std::path::Path,
    filament_id: FilamentId,
) -> std::path::PathBuf {
    database
        .parent()
        .unwrap_or_else(|| std::path::Path::new("."))
        .join(format!("unwind-{filament_id}.json"))
}

/// `parcai spin`: bind 127.0.0.1, start the adapters, answer `stop`, `cast`,
/// `sever`, and JSON `unwind` on `socket`, serve until `stop`, then close the
/// adapters after the last call in flight. Calls on a filament `database`
/// marks `UNWINDING` are refused.
pub fn spin(
    port: u16,
    stop: Arc<AtomicBool>,
    socket: std::path::PathBuf,
    database: &std::path::Path,
) -> Result<(), String> {
    let listener = TcpListener::bind(("127.0.0.1", port))
        .map_err(|error| format!("127.0.0.1:{port}: {error}"))?;
    let address = listener.local_addr().map_err(|error| error.to_string())?;
    let (proxy, forward) =
        start_upstreams(configured_upstreams()?, |name| std::env::var(name).ok())?;
    let gateway = Arc::new(Gateway::new(proxy, forward).with_database(database));
    let control = Arc::clone(&gateway);
    let stopper = Arc::clone(&stop);
    crate::control::listen_in_background(socket, move |line| {
        spin_control(&line, &control, &stopper)
    });
    eprintln!("parcai: listening on http://{address}/mcp");
    serve_http(listener, Arc::clone(&gateway), stop);
    gateway.close();
    Ok(())
}

/// Serve Streamable HTTP on `listener` until `stop` is set and no call is in flight.
pub fn serve_http(listener: TcpListener, gateway: Arc<Gateway>, stop: Arc<AtomicBool>) {
    listener
        .set_nonblocking(true)
        .expect("nonblocking listener");
    while !stop.load(Ordering::SeqCst) {
        match listener.accept() {
            Ok((stream, _)) => {
                let gateway = Arc::clone(&gateway);
                let stop = Arc::clone(&stop);
                thread::spawn(move || connection(stream, &gateway, &stop));
            }
            Err(_) => thread::sleep(Duration::from_millis(25)),
        }
    }
    while gateway.in_flight.load(Ordering::SeqCst) > 0 {
        thread::sleep(Duration::from_millis(25));
    }
}

struct HttpRequest {
    method: String,
    path: String,
    headers: BTreeMap<String, String>,
    body: String,
}

fn read_request(reader: &mut BufReader<TcpStream>) -> Option<HttpRequest> {
    let mut line = String::new();
    if reader.read_line(&mut line).ok()? == 0 {
        return None;
    }
    let mut parts = line.split_whitespace();
    let method = parts.next()?.to_string();
    let path = parts.next()?.to_string();
    let mut headers = BTreeMap::new();
    loop {
        let mut header = String::new();
        if reader.read_line(&mut header).ok()? == 0 {
            return None;
        }
        let header = header.trim_end();
        if header.is_empty() {
            break;
        }
        if let Some((name, value)) = header.split_once(':') {
            headers.insert(name.trim().to_ascii_lowercase(), value.trim().to_string());
        }
    }
    let length: usize = headers
        .get("content-length")
        .and_then(|value| value.parse().ok())
        .unwrap_or(0);
    let mut body = vec![0; length];
    reader.read_exact(&mut body).ok()?;
    Some(HttpRequest {
        method,
        path,
        headers,
        body: String::from_utf8_lossy(&body).into_owned(),
    })
}

fn connection(stream: TcpStream, gateway: &Gateway, stop: &AtomicBool) {
    let _ = stream.set_nonblocking(false);
    let Ok(mut writer) = stream.try_clone() else {
        return;
    };
    let mut reader = BufReader::new(stream);
    while let Some(request) = read_request(&mut reader) {
        gateway.in_flight.fetch_add(1, Ordering::SeqCst);
        let close = stop.load(Ordering::SeqCst)
            || request
                .headers
                .get("connection")
                .is_some_and(|value| value.eq_ignore_ascii_case("close"));
        let (status, body) = respond(&request, gateway, stop);
        let written = write_response(&mut writer, status, &body, close);
        gateway.in_flight.fetch_sub(1, Ordering::SeqCst);
        if close || written.is_err() {
            return;
        }
    }
}

fn respond(request: &HttpRequest, gateway: &Gateway, stop: &AtomicBool) -> (u16, String) {
    if request.path.split('?').next() != Some("/mcp") {
        return (404, String::new());
    }
    if let Some(origin) = request.headers.get("origin") {
        if !local_origin(origin) {
            return (403, String::new());
        }
    }
    if request.method != "POST" {
        return (405, String::new());
    }
    if stop.load(Ordering::SeqCst) {
        return (503, String::new());
    }
    let header = request
        .headers
        .get("x-parcai-filament")
        .map(String::as_str)
        .filter(|value| !value.is_empty());
    match gateway.handle(&request.body, header) {
        Some(body) => (200, body),
        None => (202, String::new()),
    }
}

/// DNS-rebinding guard: a browser page on another host cannot reach parcai.
fn local_origin(origin: &str) -> bool {
    let host = origin
        .split("://")
        .nth(1)
        .unwrap_or(origin)
        .split('/')
        .next()
        .unwrap_or("");
    let host = match host.rsplit_once(':') {
        Some((name, port)) if port.chars().all(|c| c.is_ascii_digit()) => name,
        _ => host,
    };
    matches!(host, "localhost" | "127.0.0.1" | "[::1]")
}

fn write_response(
    writer: &mut TcpStream,
    status: u16,
    body: &str,
    close: bool,
) -> std::io::Result<()> {
    let reason = match status {
        200 => "OK",
        202 => "Accepted",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        _ => "Service Unavailable",
    };
    let mut head = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Length: {}\r\n",
        body.len()
    );
    if !body.is_empty() {
        head.push_str("Content-Type: application/json\r\n");
    }
    if status == 405 {
        head.push_str("Allow: POST\r\n");
    }
    if close {
        head.push_str("Connection: close\r\n");
    }
    head.push_str("\r\n");
    writer.write_all(head.as_bytes())?;
    writer.write_all(body.as_bytes())?;
    writer.flush()
}

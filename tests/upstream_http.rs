//! Parcai calls hosted MCP servers over Streamable HTTP (owner 2026-11-09).
//! These tests run a scripted HTTP server on 127.0.0.1; nothing leaves the
//! machine.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::mpsc;
use std::thread;

use parcai::proxy::RemoteUpstream;

/// One request as the scripted server saw it.
struct Seen {
    headers: Vec<(String, String)>,
    body: String,
}

impl Seen {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }
}

/// Serve each scripted response to one request, in order. Returns the URL and
/// a channel of what each request carried.
fn serve(responses: Vec<String>) -> (String, mpsc::Receiver<Seen>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/mcp", listener.local_addr().unwrap());
    let (seen, received) = mpsc::channel();
    thread::spawn(move || {
        for response in responses {
            let (mut stream, _) = listener.accept().unwrap();
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut headers = Vec::new();
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                let line = line.trim_end();
                if line.is_empty() {
                    break;
                }
                if let Some((key, value)) = line.split_once(':') {
                    headers.push((key.trim().to_string(), value.trim().to_string()));
                }
            }
            let length = headers
                .iter()
                .find(|(key, _)| key.eq_ignore_ascii_case("content-length"))
                .map(|(_, value)| value.parse().unwrap())
                .unwrap_or(0);
            let mut body = vec![0; length];
            reader.read_exact(&mut body).unwrap();
            seen.send(Seen {
                headers,
                body: String::from_utf8(body).unwrap(),
            })
            .unwrap();
            stream.write_all(response.as_bytes()).unwrap();
        }
    });
    (url, received)
}

fn http(status: &str, headers: &[(&str, &str)], body: &str) -> String {
    let mut response = format!("HTTP/1.1 {status}\r\nConnection: close\r\n");
    for (key, value) in headers {
        response.push_str(&format!("{key}: {value}\r\n"));
    }
    response.push_str(&format!("Content-Length: {}\r\n\r\n{body}", body.len()));
    response
}

#[test]
fn a_hosted_call_carries_the_key_and_the_session_the_server_issued() {
    // Owner 2026-11-09 (Debt-016): Parcai, not the harness, sends the
    // upstream's key as the Authorization header. Hosted servers on protocol
    // versions before 2026-07-28 issue an Mcp-Session-Id at initialize and
    // expect it, and the negotiated MCP-Protocol-Version, on later requests.
    // Setup: a scripted server that answers initialize with a session id,
    // then a tools/call. Success: both requests carry the key, JSON content
    // type, and an Accept of JSON or event stream, plus the 2026-07-28
    // Mcp-Method header (and Mcp-Name for a tool call); the second carries
    // the session id and protocol version; each reply body is returned as is.
    let initialized = r#"{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":"2025-06-18","capabilities":{"tools":{}},"serverInfo":{"name":"stripe","version":"1"}}}"#;
    let called = r#"{"jsonrpc":"2.0","id":2,"result":{"content":[{"type":"text","text":"ok"}]}}"#;
    let (url, seen) = serve(vec![
        http(
            "200 OK",
            &[
                ("Content-Type", "application/json"),
                ("Mcp-Session-Id", "sess-1"),
            ],
            initialized,
        ),
        http("200 OK", &[("Content-Type", "application/json")], called),
    ]);
    let mut upstream = RemoteUpstream::new(url, Some("Bearer rk_agent_1".into()));

    let init = r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"parcai","version":"0.1.0"}}}"#;
    assert_eq!(upstream.exchange(init).unwrap(), initialized);
    let first = seen.recv().unwrap();
    assert_eq!(first.body, init);
    assert_eq!(first.header("Authorization"), Some("Bearer rk_agent_1"));
    assert_eq!(first.header("Content-Type"), Some("application/json"));
    assert_eq!(
        first.header("Accept"),
        Some("application/json, text/event-stream")
    );
    assert_eq!(first.header("Mcp-Method"), Some("initialize"));
    assert_eq!(first.header("Mcp-Session-Id"), None);

    let call = r#"{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"stripe_api_read","arguments":{}}}"#;
    assert_eq!(upstream.exchange(call).unwrap(), called);
    let second = seen.recv().unwrap();
    assert_eq!(second.header("Authorization"), Some("Bearer rk_agent_1"));
    assert_eq!(second.header("Mcp-Session-Id"), Some("sess-1"));
    assert_eq!(second.header("MCP-Protocol-Version"), Some("2025-06-18"));
    assert_eq!(second.header("Mcp-Method"), Some("tools/call"));
    assert_eq!(second.header("Mcp-Name"), Some("stripe_api_read"));
}

#[test]
fn a_streamed_reply_yields_the_response_to_this_request() {
    // MCP Streamable HTTP: a server may answer a POST with an event stream
    // that carries notifications before the response. Setup: a stream with a
    // progress notification, then the response split over two data lines.
    // Success: exchange returns only the response whose id matches the
    // request, so a notification is never mistaken for the result.
    let stream = concat!(
        "event: message\n",
        "data: {\"jsonrpc\":\"2.0\",\"method\":\"notifications/progress\",\"params\":{\"progress\":1}}\n",
        "\n",
        "event: message\n",
        "data: {\"jsonrpc\":\"2.0\",\"id\":7,\n",
        "data: \"result\":{\"content\":[]}}\n",
        "\n",
    );
    let (url, _seen) = serve(vec![http(
        "200 OK",
        &[("Content-Type", "text/event-stream")],
        stream,
    )]);
    let mut upstream = RemoteUpstream::new(url, None);
    let reply = upstream
        .exchange(r#"{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"t"}}"#)
        .unwrap();
    let reply: serde_json::Value = serde_json::from_str(&reply).unwrap();
    assert_eq!(
        reply,
        serde_json::json!({"jsonrpc":"2.0","id":7,"result":{"content":[]}})
    );
}

#[test]
fn a_notification_gets_no_reply_and_an_http_error_names_the_status_not_the_key() {
    // Owner 2026-11-09: an HTTP 401 or 429 from the MCP server itself means
    // the request never reached the provider (error mapping, Not applied),
    // so the error must say which status came back; it must never echo the
    // key. Setup: a notification answered 202, then a call answered 401.
    // Success: the notification returns an empty reply; the call is an
    // error naming the URL and status 401 without the key.
    let (url, _seen) = serve(vec![
        http("202 Accepted", &[], ""),
        http(
            "401 Unauthorized",
            &[("Content-Type", "application/json")],
            r#"{"error":"invalid_token"}"#,
        ),
    ]);
    let mut upstream = RemoteUpstream::new(url.clone(), Some("Bearer secret-key".into()));
    assert_eq!(
        upstream
            .exchange(r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#)
            .unwrap(),
        ""
    );
    let error = upstream
        .exchange(r#"{"jsonrpc":"2.0","id":3,"method":"tools/list"}"#)
        .unwrap_err();
    assert!(error.contains("401"), "{error}");
    assert!(error.contains(&url), "{error}");
    assert!(!error.contains("secret-key"), "{error}");
}

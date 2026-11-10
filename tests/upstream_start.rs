//! `parcai spin` starts local upstreams and connects to hosted ones from one
//! list (owner 2026-11-09). One test per file: it sets a process environment
//! variable, which other tests in the same binary must not race.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::mpsc;
use std::thread;

use parcai::proxy::{start_upstreams, KeySource, Route, Upstream};

/// A stdio MCP server in POSIX sh. Its one tool is named after whether it can
/// see STRIPE_AGENT_KEY. It ignores notifications, as MCP requires.
const LOCAL: &str = r#"while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*) echo '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":"2025-06-18","capabilities":{"tools":{}},"serverInfo":{"name":"local","version":"0"}}}' ;;
    *'"method":"tools/list"'*) echo "{\"jsonrpc\":\"2.0\",\"id\":2,\"result\":{\"tools\":[{\"name\":\"local_${STRIPE_AGENT_KEY:-without_key}\",\"inputSchema\":{\"type\":\"object\"}}]}}" ;;
  esac
done"#;

/// A hosted server on 127.0.0.1 that answers each request with the next
/// scripted body, and reports each request's method and Authorization.
fn hosted(bodies: Vec<&'static str>) -> (String, mpsc::Receiver<(String, Option<String>)>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/mcp", listener.local_addr().unwrap());
    let (seen, received) = mpsc::channel();
    thread::spawn(move || {
        for body in bodies {
            let (mut stream, _) = listener.accept().unwrap();
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let (mut length, mut authorization) = (0, None);
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                let line = line.trim_end().to_string();
                if line.is_empty() {
                    break;
                }
                let (key, value) = line.split_once(':').unwrap_or((&line, ""));
                if key.eq_ignore_ascii_case("content-length") {
                    length = value.trim().parse().unwrap();
                }
                if key.eq_ignore_ascii_case("authorization") {
                    authorization = Some(value.trim().to_string());
                }
            }
            let mut request = vec![0; length];
            reader.read_exact(&mut request).unwrap();
            let request: serde_json::Value = serde_json::from_slice(&request).unwrap();
            seen.send((
                request["method"].as_str().unwrap().to_string(),
                authorization,
            ))
            .unwrap();
            let status = if body.is_empty() {
                "202 Accepted"
            } else {
                "200 OK"
            };
            write!(
                stream,
                "HTTP/1.1 {status}\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            )
            .unwrap();
        }
    });
    (url, received)
}

#[test]
fn spin_starts_local_and_hosted_upstreams_and_gives_each_only_its_own_key() {
    // Owner 2026-11-09 (Debt-016): Parcai holds each hosted upstream's key and
    // sends it only to that upstream; a local upstream must not inherit a key
    // variable another entry names. Setup: one local sh server and one hosted
    // loopback server whose key comes from STRIPE_AGENT_KEY, which is set in
    // Parcai's own environment. Success: both handshake (initialize, then
    // notifications/initialized) and list tools; the local server cannot see
    // the key; a call to the hosted tool is forwarded there with the key;
    // and a hosted entry whose variable is unset stops start with its name.
    std::env::set_var("STRIPE_AGENT_KEY", "rk_agent_1");
    let (url, seen) = hosted(vec![
        r#"{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":"2025-06-18","capabilities":{"tools":{}},"serverInfo":{"name":"stripe","version":"1"}}}"#,
        "",
        r#"{"jsonrpc":"2.0","id":2,"result":{"tools":[{"name":"stripe_api_read","inputSchema":{"type":"object"}}]}}"#,
        r#"{"jsonrpc":"2.0","id":9,"result":{"content":[{"type":"text","text":"ok"}]}}"#,
    ]);
    let entries = vec![
        Upstream::Local(vec!["sh".into(), "-c".into(), LOCAL.into()]),
        Upstream::Remote {
            url: url.clone(),
            key: Some(KeySource::BearerEnv("STRIPE_AGENT_KEY".into())),
        },
    ];
    let (proxy, mut forward) = start_upstreams(entries, |name| std::env::var(name).ok()).unwrap();

    for expected in ["initialize", "notifications/initialized", "tools/list"] {
        let (method, authorization) = seen.recv().unwrap();
        assert_eq!(method, expected);
        assert_eq!(authorization.as_deref(), Some("Bearer rk_agent_1"));
    }
    let Route::Reply(listed) = proxy
        .handle(r#"{"jsonrpc":"2.0","id":5,"method":"tools/list"}"#)
        .unwrap()
    else {
        panic!("tools/list is answered by parcai");
    };
    assert!(listed.contains("local_without_key"), "{listed}");
    assert!(!listed.contains("local_rk_agent_1"), "{listed}");
    assert!(listed.contains("stripe_api_read"), "{listed}");

    let call = r#"{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"stripe_api_read","arguments":{}}}"#;
    let Route::Forward {
        downstream,
        message,
    } = proxy.handle(call).unwrap()
    else {
        panic!("a hosted tool is forwarded");
    };
    let reply = forward(downstream, &message).unwrap();
    assert!(reply.contains("\"id\":9"), "{reply}");
    assert_eq!(
        seen.recv().unwrap(),
        (
            "tools/call".to_string(),
            Some("Bearer rk_agent_1".to_string())
        )
    );

    let unset = vec![Upstream::Remote {
        url,
        key: Some(KeySource::BearerEnv("PARCAI_TEST_UNSET_KEY".into())),
    }];
    let error = match start_upstreams(unset, |name| std::env::var(name).ok()) {
        Ok(_) => panic!("an unset key variable stops start"),
        Err(error) => error,
    };
    assert!(error.contains("PARCAI_TEST_UNSET_KEY"), "{error}");
}

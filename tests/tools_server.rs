//! Parcai's own MCP server: the undo tools an official server does not have.
//! It speaks JSON-RPC on stdio and calls the provider's HTTP API itself.

use std::io::{Read, Write};
use std::net::TcpListener;
use std::thread;
use std::time::Duration;

use parcai::tools::{handle_line, GitHubWeb, SlackWeb};
use serde_json::{json, Value};

fn slack_line(line: &str, slack: &SlackWeb) -> Option<String> {
    let github = GitHubWeb::new("http://127.0.0.1:9", "");
    handle_line(line, slack, &github)
}

#[test]
fn edit_lists_the_tool_and_posts_chat_update() {
    // ADR-007, owner 2026-11-12: Parcai's own server edits a Slack post to the
    // rollback sentence. Setup: a local fake Slack HTTP server, and one
    // tools/call with the channel and ts an unwind would send. Success:
    // tools/list names parcai_slack_edit_message, and the HTTP call is
    // chat.update with that channel, ts, text, and the bearer token.
    let (base, captured) = fake_slack(1, |_| r#"{"ok":true}"#.to_string());
    let slack = SlackWeb::new(base, "xoxp-test");
    let listed: Value = serde_json::from_str(
        &slack_line(
            &json!({"jsonrpc":"2.0","id":1,"method":"tools/list"}).to_string(),
            &slack,
        )
        .expect("tools/list replies"),
    )
    .unwrap();
    let names: Vec<&str> = listed["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|tool| tool["name"].as_str())
        .collect();
    assert!(names.contains(&"parcai_slack_edit_message"), "{names:?}");

    let reply = slack_line(
        &json!({
            "jsonrpc":"2.0","id":2,"method":"tools/call",
            "params": {
                "name": "parcai_slack_edit_message",
                "arguments": {
                    "channel": "C123",
                    "ts": "1503435956.000247",
                    "text": "This message was rolled back by Parcai.",
                    "idempotency_token": "tok-slack"
                }
            }
        })
        .to_string(),
        &slack,
    )
    .expect("tools/call replies");
    let reply: Value = serde_json::from_str(&reply).unwrap();
    assert_eq!(reply["result"]["isError"], false, "{reply}");

    let requests = captured.join().unwrap();
    assert_eq!(requests.len(), 1, "{requests:?}");
    assert!(requests[0].contains("POST /chat.update"), "{}", requests[0]);
    assert!(requests[0].contains("Bearer xoxp-test"), "{}", requests[0]);
    assert!(requests[0].contains("C123"), "{}", requests[0]);
    assert!(requests[0].contains("1503435956.000247"), "{}", requests[0]);
    assert!(
        requests[0].contains("This message was rolled back by Parcai."),
        "{}",
        requests[0]
    );
}

#[test]
fn a_failed_edit_posts_a_thread_reply_carrying_the_token() {
    // ADR-007, owner 2026-11-12: when the edit fails, the same tool call posts
    // a thread reply that carries the step's idempotency token. Setup: the
    // fake Slack server rejects chat.update and accepts the reply. Success:
    // chat.postMessage uses the message ts as thread_ts and includes the token.
    let (base, captured) = fake_slack(2, |index| {
        if index == 0 {
            r#"{"ok":false,"error":"cant_update_message"}"#.to_string()
        } else {
            r#"{"ok":true}"#.to_string()
        }
    });
    let slack = SlackWeb::new(base, "xoxp-test");
    let reply = slack_line(
        &json!({
            "jsonrpc":"2.0","id":2,"method":"tools/call",
            "params": {
                "name": "parcai_slack_edit_message",
                "arguments": {
                    "channel": "C123",
                    "ts": "1503435956.000247",
                    "text": "This message was rolled back by Parcai.",
                    "idempotency_token": "tok-slack"
                }
            }
        })
        .to_string(),
        &slack,
    )
    .expect("tools/call replies");
    let reply: Value = serde_json::from_str(&reply).unwrap();
    assert_eq!(reply["result"]["isError"], false, "{reply}");
    let requests = captured.join().unwrap();
    assert_eq!(requests.len(), 2, "{requests:?}");
    assert!(requests[0].contains("POST /chat.update"), "{}", requests[0]);
    assert!(
        requests[1].contains("POST /chat.postMessage"),
        "{}",
        requests[1]
    );
    assert!(requests[1].contains("1503435956.000247"), "{}", requests[1]);
    assert!(requests[1].contains("tok-slack"), "{}", requests[1]);
    assert!(requests[1].contains("C123"), "{}", requests[1]);
}

#[test]
fn delete_lists_its_own_tool_and_posts_chat_delete() {
    // ADR-007: delete is a second tool on this server. Unwind does not call
    // it. Setup: one tools/call with a channel and ts. Success: tools/list
    // names parcai_slack_delete_message, and the HTTP call is chat.delete.
    let (base, captured) = fake_slack(1, |_| r#"{"ok":true}"#.to_string());
    let slack = SlackWeb::new(base, "xoxp-test");
    let listed = slack_line(r#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#, &slack)
        .expect("tools/list replies");
    assert!(listed.contains("parcai_slack_delete_message"), "{listed}");
    let reply = slack_line(
        &json!({
            "jsonrpc":"2.0","id":2,"method":"tools/call",
            "params": {
                "name": "parcai_slack_delete_message",
                "arguments": {"channel": "C123", "ts": "1503435956.000247"}
            }
        })
        .to_string(),
        &slack,
    )
    .expect("tools/call replies");
    let reply: Value = serde_json::from_str(&reply).unwrap();
    assert_eq!(reply["result"]["isError"], false, "{reply}");
    let requests = captured.join().unwrap();
    assert_eq!(requests.len(), 1, "{requests:?}");
    assert!(requests[0].contains("POST /chat.delete"), "{}", requests[0]);
    assert!(requests[0].contains("C123"), "{}", requests[0]);
    assert!(requests[0].contains("1503435956.000247"), "{}", requests[0]);
}

#[test]
fn delete_branch_lists_the_tool_and_deletes_the_git_ref() {
    // Tombstone Undo, owner 2026-11-09: a created GitHub branch is removed.
    // The official server has no delete-branch tool. Setup: a local fake
    // GitHub HTTP server that answers 204, and one tools/call with the owner,
    // repo, and branch an unwind would send. Success: tools/list names
    // parcai_github_delete_branch, and the HTTP call is DELETE of
    // refs/heads/feature/login with the bearer token.
    let (base, captured) = fake_github_204();
    let slack = SlackWeb::new("http://127.0.0.1:9", "unused");
    let github = GitHubWeb::new(base, "github_pat_test");
    let listed = handle_line(
        r#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#,
        &slack,
        &github,
    )
    .expect("tools/list replies");
    assert!(listed.contains("parcai_github_delete_branch"), "{listed}");
    let reply = handle_line(
        &json!({
            "jsonrpc":"2.0","id":2,"method":"tools/call",
            "params": {
                "name": "parcai_github_delete_branch",
                "arguments": {
                    "owner": "acme",
                    "repo": "widgets",
                    "branch": "feature/login"
                }
            }
        })
        .to_string(),
        &slack,
        &github,
    )
    .expect("tools/call replies");
    let reply: Value = serde_json::from_str(&reply).unwrap();
    assert_eq!(reply["result"]["isError"], false, "{reply}");
    let requests = captured.join().unwrap();
    assert_eq!(requests.len(), 1, "{requests:?}");
    assert!(
        requests[0].contains("DELETE /repos/acme/widgets/git/refs/heads/feature/login"),
        "{}",
        requests[0]
    );
    assert!(
        requests[0].contains("Bearer github_pat_test"),
        "{}",
        requests[0]
    );
}

/// One request, answered 204 with an empty body, the way GitHub deletes a ref.
fn fake_github_204() -> (String, thread::JoinHandle<Vec<String>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    listener.set_nonblocking(true).unwrap();
    let handle = thread::spawn(move || {
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        let mut socket = loop {
            match listener.accept() {
                Ok((socket, _)) => break socket,
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    if std::time::Instant::now() >= deadline {
                        return Vec::new();
                    }
                    thread::sleep(Duration::from_millis(10));
                }
                Err(error) => panic!("accept failed: {error}"),
            }
        };
        socket.set_nonblocking(false).unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let mut buf = Vec::new();
        let mut chunk = [0u8; 2048];
        loop {
            match socket.read(&mut chunk) {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    buf.extend_from_slice(&chunk[..n]);
                    if request_complete(&buf) {
                        break;
                    }
                }
            }
        }
        let text = String::from_utf8_lossy(&buf).to_string();
        let response = "HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
        socket.write_all(response.as_bytes()).unwrap();
        vec![text]
    });
    (format!("http://{address}"), handle)
}

/// Accept `count` HTTP requests and return each raw request.
fn fake_slack(
    count: usize,
    reply: impl Fn(usize) -> String + Send + 'static,
) -> (String, thread::JoinHandle<Vec<String>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    listener.set_nonblocking(true).unwrap();
    let handle = thread::spawn(move || {
        let mut requests = Vec::new();
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        for index in 0..count {
            let mut socket = loop {
                match listener.accept() {
                    Ok((socket, _)) => break socket,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        if std::time::Instant::now() >= deadline {
                            return requests;
                        }
                        thread::sleep(Duration::from_millis(10));
                    }
                    Err(error) => panic!("accept failed: {error}"),
                }
            };
            socket.set_nonblocking(false).unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(2)))
                .unwrap();
            let mut buf = Vec::new();
            let mut chunk = [0u8; 2048];
            loop {
                match socket.read(&mut chunk) {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        buf.extend_from_slice(&chunk[..n]);
                        if request_complete(&buf) {
                            break;
                        }
                    }
                }
            }
            let text = String::from_utf8_lossy(&buf).to_string();
            requests.push(text);
            let body = reply(index);
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            socket.write_all(response.as_bytes()).unwrap();
        }
        requests
    });
    (format!("http://{address}"), handle)
}

fn request_complete(buf: &[u8]) -> bool {
    let Some(split) = buf.windows(4).position(|window| window == b"\r\n\r\n") else {
        return false;
    };
    let head = String::from_utf8_lossy(&buf[..split]);
    let length = head.lines().find_map(|line| {
        let (name, value) = line.split_once(':')?;
        if name.eq_ignore_ascii_case("content-length") {
            value.trim().parse::<usize>().ok()
        } else {
            None
        }
    });
    match length {
        Some(length) => buf.len() >= split + 4 + length,
        None => true,
    }
}

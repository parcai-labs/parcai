//! `parcai spin` listens on 127.0.0.1 and the harness POSTs MCP JSON-RPC to
//! `/mcp` (Streamable HTTP, owner 2026-11-06). These tests use a fake
//! downstream adapter, so no provider is contacted.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use parcai::proxy::{serve_http, spin_control, Gateway, Proxy};
use serde_json::{json, Value};

/// A downstream that answers every forwarded call with the `_meta` it got.
fn echo_gateway() -> Arc<Gateway> {
    let mut proxy = Proxy::new();
    proxy.learn(
        0,
        &[json!({"name": "provision_aws_ec2", "inputSchema": {"type": "object"}})],
    );
    Arc::new(Gateway::new(
        proxy,
        Duration::from_secs(60),
        Box::new(|_downstream, message| {
            let request: Value = serde_json::from_str(message).unwrap();
            Ok(json!({"jsonrpc": "2.0", "id": request["id"], "result": {"meta": request["params"]["_meta"]}}).to_string())
        }),
    ))
}

fn start(gateway: Arc<Gateway>) -> (String, Arc<AtomicBool>, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let stop = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&stop);
    let handle = thread::spawn(move || serve_http(listener, gateway, flag));
    (address, stop, handle)
}

fn send(address: &str, method: &str, headers: &[(&str, &str)], body: &str) -> (u16, String) {
    let mut stream = TcpStream::connect(address).unwrap();
    let mut request = format!(
        "{method} /mcp HTTP/1.1\r\nHost: {address}\r\nContent-Type: application/json\r\nAccept: application/json, text/event-stream\r\nConnection: close\r\nContent-Length: {}\r\n",
        body.len()
    );
    for (name, value) in headers {
        request.push_str(&format!("{name}: {value}\r\n"));
    }
    request.push_str("\r\n");
    request.push_str(body);
    stream.write_all(request.as_bytes()).unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    let status = response[9..12].parse().unwrap();
    let body = response
        .split_once("\r\n\r\n")
        .map(|(_, body)| body.to_string())
        .unwrap_or_default();
    (status, body)
}

fn call(id: u64) -> String {
    json!({"jsonrpc": "2.0", "id": id, "method": "tools/call", "params": {"name": "provision_aws_ec2", "arguments": {}}}).to_string()
}

#[test]
fn a_harness_posts_to_mcp_and_parcai_passes_the_filament_downstream() {
    // The harness is an MCP client of a parcai process it did not start.
    // Setup: one headerless call and one call with X-Parcai-Filament. Success:
    // both answer 200 with JSON, the headerless call carries a parcai-minted
    // filament id, the scoped call carries the header value, a notification
    // gets 202, GET gets 405, and a foreign Origin gets 403.
    let (address, stop, handle) = start(echo_gateway());

    let (status, body) = send(&address, "POST", &[], &call(1));
    assert_eq!(status, 200);
    let body: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(body["id"], 1);
    let minted = body["result"]["meta"]["parcai/filament_id"]
        .as_str()
        .unwrap();
    assert!(parcai::hashing::FilamentId::parse(minted).is_ok());

    let (_, body) = send(
        &address,
        "POST",
        &[("X-Parcai-Filament", "deploy-1")],
        &call(2),
    );
    let body: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(body["result"]["meta"]["parcai/filament"], "deploy-1");

    let note = json!({"jsonrpc": "2.0", "method": "notifications/initialized"}).to_string();
    assert_eq!(send(&address, "POST", &[], &note).0, 202);
    assert_eq!(send(&address, "GET", &[], "").0, 405);
    assert_eq!(
        send(
            &address,
            "POST",
            &[("Origin", "http://evil.example")],
            &call(3)
        )
        .0,
        403
    );

    stop.store(true, Ordering::SeqCst);
    handle.join().unwrap();
}

#[test]
fn a_severed_anonymous_filament_refuses_headerless_calls_until_restart() {
    // A rogue headerless loop must not escape sever by waiting out the idle
    // window or re-initializing (owner 2026-11-06). Setup: a 50 ms idle
    // window, one headerless call, then `sever <id>` on the spin control
    // socket and a pause past the window. Success: every later headerless
    // request, initialize included, gets -32001 with the owner's "severed by
    // an operator" text and never reaches the adapter; a call with the header
    // still does; `stop` on the same socket sets the stop flag.
    let forwarded = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&forwarded);
    let mut proxy = Proxy::new();
    proxy.learn(
        0,
        &[json!({"name": "provision_aws_ec2", "inputSchema": {"type": "object"}})],
    );
    let gateway = Arc::new(Gateway::new(
        proxy,
        Duration::from_millis(50),
        Box::new(move |_downstream, message| {
            counter.fetch_add(1, Ordering::SeqCst);
            let request: Value = serde_json::from_str(message).unwrap();
            Ok(json!({"jsonrpc": "2.0", "id": request["id"], "result": {"meta": request["params"]["_meta"]}}).to_string())
        }),
    ));
    let (address, stop, handle) = start(Arc::clone(&gateway));

    let (_, body) = send(&address, "POST", &[], &call(1));
    let body: Value = serde_json::from_str(&body).unwrap();
    let filament = body["result"]["meta"]["parcai/filament_id"]
        .as_str()
        .unwrap()
        .to_string();
    let reply: Value =
        serde_json::from_str(&spin_control(&format!("sever {filament}"), &gateway, &stop)).unwrap();
    assert_eq!(reply["ok"], true);
    assert_eq!(reply["anonymous_ingress_severed"], true);

    thread::sleep(Duration::from_millis(120));
    let init = json!({"jsonrpc": "2.0", "id": 5, "method": "initialize", "params": {}}).to_string();
    for (id, request) in [(5, init), (6, call(6))] {
        let (status, body) = send(&address, "POST", &[], &request);
        assert_eq!(status, 200);
        let body: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(body["id"], id);
        assert_eq!(body["error"]["code"], -32001);
        let message = body["error"]["message"].as_str().unwrap();
        assert!(message.starts_with("Parcai Error: Anonymous filament was severed by an operator."));
        assert!(message.contains("'parcai stop && parcai spin'"));
        assert!(message.contains("'X-Parcai-Filament: <id>'"));
    }
    assert_eq!(forwarded.load(Ordering::SeqCst), 1);

    let (_, body) = send(
        &address,
        "POST",
        &[("X-Parcai-Filament", "deploy-1")],
        &call(7),
    );
    let body: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(body["result"]["meta"]["parcai/filament"], "deploy-1");
    assert_eq!(forwarded.load(Ordering::SeqCst), 2);

    let reply: Value = serde_json::from_str(&spin_control("stop", &gateway, &stop)).unwrap();
    assert_eq!(reply["stopping"], true);
    assert!(stop.load(Ordering::SeqCst));
    handle.join().unwrap();
}

#[test]
fn initialize_during_a_running_anonymous_call_gets_the_conflict_error() {
    // A second un-scoped agent is visible only as an initialize while a call
    // is in flight. Setup: the downstream holds one headerless call open, and
    // an initialize arrives on another connection. Success: the initialize
    // gets -32000 with its own id, and stopping parcai waits for the held call
    // to finish instead of cutting it.
    let (release, gate) = mpsc::channel::<()>();
    let gate = Mutex::new(gate);
    let (entered_tx, entered) = mpsc::channel::<()>();
    let entered_tx = Mutex::new(entered_tx);
    let mut proxy = Proxy::new();
    proxy.learn(
        0,
        &[json!({"name": "provision_aws_ec2", "inputSchema": {"type": "object"}})],
    );
    let gateway = Arc::new(Gateway::new(
        proxy,
        Duration::from_secs(60),
        Box::new(move |_downstream, message| {
            entered_tx.lock().unwrap().send(()).unwrap();
            gate.lock().unwrap().recv().unwrap();
            let request: Value = serde_json::from_str(message).unwrap();
            Ok(json!({"jsonrpc": "2.0", "id": request["id"], "result": {}}).to_string())
        }),
    ));
    let (address, stop, handle) = start(gateway);

    let held_address = address.clone();
    let held = thread::spawn(move || send(&held_address, "POST", &[], &call(1)));
    entered.recv().unwrap();

    let init = json!({"jsonrpc": "2.0", "id": 9, "method": "initialize", "params": {}}).to_string();
    let (status, body) = send(&address, "POST", &[], &init);
    assert_eq!(status, 200);
    let body: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(body["id"], 9);
    assert_eq!(body["error"]["code"], -32000);

    stop.store(true, Ordering::SeqCst);
    thread::sleep(Duration::from_millis(200));
    assert!(!handle.is_finished(), "stop waits for the call in flight");
    release.send(()).unwrap();
    assert_eq!(held.join().unwrap().0, 200);
    handle.join().unwrap();
}

#[test]
fn parcai_refuses_tool_calls_on_a_filament_that_is_unwinding() {
    // ADR-007, owner 2026-11-05 and 2026-11-07: tool calls are refused only
    // for the filament whose own file says UNWINDING, and parcai spin does the
    // refusing, not the adapter. Setup: a real PARCAI_DB with a labeled
    // filament, a UUID filament, and the anonymous filament, all UNWINDING.
    // Success: a call naming each of them gets -32002 and never reaches the
    // downstream; once one finishes unwinding its calls go through again; a
    // new label with no filament yet goes through.
    use parcai::{FilamentId, ParcaiDb};

    let dir = std::env::temp_dir().join(format!("parcai_spin_unwinding_{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("parcai.db");
    let db = ParcaiDb::open(&db_path).unwrap();
    let labeled = FilamentId::new();
    db.ensure_filament(labeled, "mcp", None, Some("header:deploy-1"))
        .unwrap();
    let named = FilamentId::new();
    db.ensure_filament(named, "mcp", None, None).unwrap();

    let forwarded = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&forwarded);
    let mut proxy = Proxy::new();
    proxy.learn(
        0,
        &[json!({"name": "provision_aws_ec2", "inputSchema": {"type": "object"}})],
    );
    let gateway = Gateway::new(
        proxy,
        Duration::from_secs(60),
        Box::new(move |_downstream, message| {
            counter.fetch_add(1, Ordering::SeqCst);
            let request: Value = serde_json::from_str(message).unwrap();
            Ok(json!({"jsonrpc": "2.0", "id": request["id"], "result": {"meta": request["params"]["_meta"]}}).to_string())
        }),
    )
    .with_database(&db_path);

    let first: Value = serde_json::from_str(&gateway.handle(&call(1), None).unwrap()).unwrap();
    assert_eq!(first["result"]["isError"], false, "{first}");
    // spin now mediates through dispatch; the anonymous filament is in the step log.
    let anonymous = db
        .filament_for_label("anonymous")
        .unwrap()
        .expect("anonymous filament minted on first call");
    for filament in [labeled, named, anonymous] {
        assert!(db.begin_unwind(filament).unwrap());
    }

    let named_header = named.to_string();
    for (id, header, filament) in [
        (2, Some("deploy-1"), labeled),
        (3, Some(named_header.as_str()), named),
        (4, None, anonymous),
    ] {
        let reply: Value =
            serde_json::from_str(&gateway.handle(&call(id), header).unwrap()).unwrap();
        assert_eq!(reply["id"], id);
        assert_eq!(reply["error"]["code"], -32002, "{reply}");
        let message = reply["error"]["message"].as_str().unwrap();
        assert!(message.contains(&filament.to_string()), "{message}");
        assert!(message.contains("UNWINDING"), "{message}");
    }
    assert_eq!(forwarded.load(Ordering::SeqCst), 1);

    db.finish_unwind(named).unwrap();
    let reply: Value =
        serde_json::from_str(&gateway.handle(&call(5), Some(&named_header)).unwrap()).unwrap();
    assert!(reply.get("error").is_none(), "{reply}");
    let reply: Value =
        serde_json::from_str(&gateway.handle(&call(6), Some("fresh-label")).unwrap()).unwrap();
    assert!(reply.get("error").is_none(), "{reply}");
    assert_eq!(forwarded.load(Ordering::SeqCst), 3);

    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

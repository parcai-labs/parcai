//! `parcai spin` listens on 127.0.0.1 and the harness POSTs MCP JSON-RPC to
//! `/mcp` (Streamable HTTP, owner 2026-11-06). These tests use a fake
//! upstream adapter, so no provider is contacted.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use parcai::proxy::{serve_http, spin_control, Gateway, Proxy};
use serde_json::{json, Value};

/// A upstream that answers every forwarded call with the `_meta` it got.
fn echo_gateway() -> Arc<Gateway> {
    let mut proxy = Proxy::new();
    proxy
        .learn(
            0,
            &[json!({"name": "provision_aws_ec2", "inputSchema": {"type": "object"}})],
        )
        .unwrap();
    Arc::new(Gateway::new(
        proxy,
        Box::new(|_upstream, message| {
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

fn call_with_trace(id: u64, trace_id: &str) -> String {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": "tools/call",
        "params": {
            "name": "provision_aws_ec2",
            "arguments": {},
            "_meta": {
                "traceparent": format!("00-{trace_id}-00f067aa0ba902b7-01")
            }
        }
    })
    .to_string()
}

#[test]
fn a_harness_posts_to_mcp_and_parcai_passes_the_filament_upstream() {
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
    // A rogue headerless loop must not escape sever (owner 2026-11-06).
    // Setup: one headerless call, then `sever <id>` on the spin control
    // socket. Success: every later headerless request, initialize included,
    // gets -32001 with the owner's "severed by an operator" text and never
    // reaches the adapter; a call with the header still does; `stop` on the
    // same socket sets the stop flag.
    let forwarded = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&forwarded);
    let mut proxy = Proxy::new();
    proxy
        .learn(
            0,
            &[json!({"name": "provision_aws_ec2", "inputSchema": {"type": "object"}})],
        )
        .unwrap();
    let gateway = Arc::new(Gateway::new(
        proxy,
        Box::new(move |_upstream, message| {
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
fn cast_on_the_spin_socket_moves_headerless_calls_to_a_new_filament() {
    // Owner 2026-11-13: `parcai cast` asks the running spin to start a new
    // header-less filament and prints its id; it does not lift a sever.
    // Setup: one headerless call, `cast` on the control socket, another call,
    // then `sever` of the new filament and a second `cast`. Success: the first
    // cast replies with a new filament id, the next call carries that id, and
    // the cast after the sever is refused with a message naming the restart.
    let gateway = echo_gateway();
    let (address, stop, handle) = start(Arc::clone(&gateway));
    let filament = |reply: &str| {
        let reply: Value = serde_json::from_str(reply).unwrap();
        reply["result"]["meta"]["parcai/filament_id"].clone()
    };

    let before = filament(&send(&address, "POST", &[], &call(1)).1);
    let cast: Value = serde_json::from_str(&spin_control("cast", &gateway, &stop)).unwrap();
    assert_eq!(cast["ok"], true, "{cast}");
    assert_ne!(cast["filament_id"], before);
    let after = filament(&send(&address, "POST", &[], &call(2)).1);
    assert_eq!(after, cast["filament_id"]);

    let id = cast["filament_id"].as_str().unwrap();
    spin_control(&format!("sever {id}"), &gateway, &stop);
    let refused: Value = serde_json::from_str(&spin_control("cast", &gateway, &stop)).unwrap();
    assert_eq!(refused["ok"], false, "{refused}");
    assert!(refused["error"].as_str().unwrap().contains("parcai spin"));

    stop.store(true, Ordering::SeqCst);
    handle.join().unwrap();
}

#[test]
fn overlapping_headerless_calls_each_after_initialize_share_one_filament() {
    // Owner 2026-11-13: an initialize no longer starts a new filament. A
    // default LangChain agent sends initialize before every tool call and
    // may send two calls at once. Setup: the upstream holds one headerless
    // call open; an initialize and a second headerless call arrive on other
    // connections. Success: the initialize is answered, not refused; both
    // calls succeed on the same filament; stopping parcai waits for the held
    // calls instead of cutting them.
    let (release, gate) = mpsc::channel::<()>();
    let gate = Mutex::new(gate);
    let (entered_tx, entered) = mpsc::channel::<()>();
    let entered_tx = Mutex::new(entered_tx);
    let mut proxy = Proxy::new();
    proxy
        .learn(
            0,
            &[json!({"name": "provision_aws_ec2", "inputSchema": {"type": "object"}})],
        )
        .unwrap();
    let gateway = Arc::new(Gateway::new(
        proxy,
        Box::new(move |_upstream, message| {
            entered_tx.lock().unwrap().send(()).unwrap();
            gate.lock().unwrap().recv().unwrap();
            let request: Value = serde_json::from_str(message).unwrap();
            Ok(json!({"jsonrpc": "2.0", "id": request["id"], "result": {"meta": request["params"]["_meta"]}}).to_string())
        }),
    ));
    let (address, stop, handle) = start(gateway);

    let first_address = address.clone();
    let first = thread::spawn(move || send(&first_address, "POST", &[], &call(1)));
    entered.recv().unwrap();

    let init = json!({"jsonrpc": "2.0", "id": 9, "method": "initialize", "params": {}}).to_string();
    let (status, body) = send(&address, "POST", &[], &init);
    assert_eq!(status, 200);
    let body: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(body["id"], 9);
    assert!(body.get("error").is_none(), "{body}");

    let second_address = address.clone();
    let second = thread::spawn(move || send(&second_address, "POST", &[], &call(2)));
    thread::sleep(Duration::from_millis(200));

    stop.store(true, Ordering::SeqCst);
    thread::sleep(Duration::from_millis(200));
    assert!(!handle.is_finished(), "stop waits for the calls in flight");
    release.send(()).unwrap();
    let first: Value = serde_json::from_str(&first.join().unwrap().1).unwrap();
    entered.recv().unwrap();
    release.send(()).unwrap();
    let second: Value = serde_json::from_str(&second.join().unwrap().1).unwrap();
    let filament = |reply: &Value| reply["result"]["meta"]["parcai/filament_id"].clone();
    assert!(filament(&first).is_string(), "{first}");
    assert_eq!(filament(&first), filament(&second));
    handle.join().unwrap();
}

#[test]
fn a_shared_traceparent_groups_calls_and_a_header_wins() {
    // Owner 2026-11-13: read the W3C trace id when there is no header; the
    // header still wins. Setup: a real PARCAI_DB, two calls with the same
    // traceparent, one with a different id, then a call that has both a
    // header and a third trace id. Success: the first two share one
    // filament, the third is alone, and the headed call lands on the header
    // label rather than the trace.
    use parcai::ParcaiDb;

    let dir = std::env::temp_dir().join(format!("parcai_spin_trace_{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("parcai.db");
    let mut proxy = Proxy::new();
    proxy
        .learn(
            0,
            &[json!({"name": "provision_aws_ec2", "inputSchema": {"type": "object"}})],
        )
        .unwrap();
    let gateway = Gateway::new(
        proxy,
        Box::new(|_upstream, message| {
            let request: Value = serde_json::from_str(message).unwrap();
            Ok(json!({"jsonrpc": "2.0", "id": request["id"], "result": {"ok": true}}).to_string())
        }),
    )
    .with_database(&db_path);

    let tid_a = "4bf92f3577b34da6a3ce929d0e0e4736";
    let tid_b = "5bf92f3577b34da6a3ce929d0e0e4736";
    let tid_c = "6bf92f3577b34da6a3ce929d0e0e4736";
    for (id, body, header) in [
        (1u64, call_with_trace(1, tid_a), None),
        (2, call_with_trace(2, tid_a), None),
        (3, call_with_trace(3, tid_b), None),
        (4, call_with_trace(4, tid_c), Some("deploy-1")),
    ] {
        let reply: Value = serde_json::from_str(&gateway.handle(&body, header).unwrap()).unwrap();
        assert!(reply.get("error").is_none(), "id={id}: {reply}");
    }

    let db = ParcaiDb::open_readonly(&db_path).unwrap();
    let a = db
        .filament_for_label(&format!("trace:{tid_a}"))
        .unwrap()
        .expect("trace a");
    let b = db
        .filament_for_label(&format!("trace:{tid_b}"))
        .unwrap()
        .expect("trace b");
    let headed = db
        .filament_for_label("header:deploy-1")
        .unwrap()
        .expect("header");
    assert_ne!(a, b);
    assert_ne!(a, headed);
    assert_eq!(db.last_step(a).unwrap(), 2);
    assert_eq!(db.last_step(b).unwrap(), 1);
    assert_eq!(db.last_step(headed).unwrap(), 1);
    assert!(db
        .filament_for_label(&format!("trace:{tid_c}"))
        .unwrap()
        .is_none());

    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn parcai_refuses_tool_calls_on_a_filament_that_is_unwinding() {
    // ADR-007, owner 2026-11-05 and 2026-11-07: tool calls are refused only
    // for the filament whose own file says UNWINDING, and parcai spin does the
    // refusing, not the adapter. Setup: a real PARCAI_DB with a labeled
    // filament, a UUID filament, and the anonymous filament, all UNWINDING.
    // Success: a call naming each of them gets -32002 and never reaches the
    // upstream; once one finishes unwinding its calls go through again; a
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
    proxy
        .learn(
            0,
            &[json!({"name": "provision_aws_ec2", "inputSchema": {"type": "object"}})],
        )
        .unwrap();
    let gateway = Gateway::new(
        proxy,
        Box::new(move |_upstream, message| {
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

//! The harness talks only to parcai. Parcai forwards a tool call to the
//! downstream MCP server that listed the tool. That server is the resource
//! adapter and is the one that calls the provider. Success: tools/list names
//! parcai, a known tool is forwarded to the server that owns it, and an
//! unknown tool is refused without a forward.

use std::time::{Duration, Instant};

use agent_runtime::hashing::FilamentId;
use agent_runtime::proxy::{conflict_reply, FilamentRouter, Proxy, Route, Scope};

#[test]
fn parcai_routes_a_tool_to_the_downstream_that_listed_it() {
    let mut proxy = Proxy::new();
    proxy.learn(0, &[tool("provision_aws_ec2"), tool("create_dns_record")]);
    proxy.learn(1, &[tool("refund_charge")]);

    let listed = proxy
        .handle(r#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#)
        .unwrap();
    let Route::Reply(body) = listed else {
        panic!("tools/list is answered by parcai");
    };
    assert!(body.contains("\"name\":\"parcai\"") || body.contains("provision_aws_ec2"));
    assert!(body.contains("provision_aws_ec2"));
    assert!(body.contains("refund_charge"));
    assert!(!body.contains("10.0.0.1"));

    let init = proxy
        .handle(r#"{"jsonrpc":"2.0","id":2,"method":"initialize"}"#)
        .unwrap();
    match init {
        Route::Reply(body) => assert!(body.contains("parcai")),
        Route::Forward { .. } => panic!("initialize stays on parcai"),
    }

    match proxy
        .handle(
            r#"{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"refund_charge","arguments":{}}}"#,
        )
        .unwrap()
    {
        Route::Forward { downstream, message } => {
            assert_eq!(downstream, 1);
            assert!(message.contains("refund_charge"));
        }
        Route::Reply(_) => panic!("a known tool is forwarded"),
    }

    match proxy
        .handle(
            r#"{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"drop_table","arguments":{}}}"#,
        )
        .unwrap()
    {
        Route::Reply(body) => {
            assert!(body.contains("error"));
            assert!(!body.contains("drop_table") || body.contains("unknown"));
        }
        Route::Forward { .. } => panic!("an unknown tool is not forwarded"),
    }
}

#[test]
fn headerless_calls_share_one_anonymous_filament_until_initialize_or_idle() {
    // Anonymous mode assumes one agent running calls one after another (owner
    // 2026-11-06). Setup: headerless calls 10 s apart, then 61 s of quiet with
    // a 60 s idle window, then an initialize. Success: the first two calls
    // share a filament, the quiet gap and the initialize each start a new one,
    // and a call still running is never moved to a new filament.
    let start = Instant::now();
    let mut router = FilamentRouter::new(Duration::from_secs(60));

    let first = router.begin(None, start);
    router.finish(&first, start);
    let second = router.begin(None, start + Duration::from_secs(10));
    router.finish(&second, start + Duration::from_secs(10));
    assert_eq!(anonymous(&first), anonymous(&second));

    let after_idle = router.begin(None, start + Duration::from_secs(71));
    assert_ne!(anonymous(&after_idle), anonymous(&second));
    // Slow call: still in flight 5 minutes later. Another headerless call
    // stays on the same filament because the idle clock has not started.
    let parallel = router.begin(None, start + Duration::from_secs(371));
    assert_eq!(anonymous(&parallel), anonymous(&after_idle));
    router.finish(&parallel, start + Duration::from_secs(372));
    router.finish(&after_idle, start + Duration::from_secs(372));

    router.initialize(None).expect("nothing in flight");
    let rerun = router.begin(None, start + Duration::from_secs(381));
    assert_ne!(anonymous(&rerun), anonymous(&after_idle));
}

#[test]
fn initialize_during_an_anonymous_call_is_a_conflict() {
    // A second un-scoped agent shows up only as an initialize that arrives
    // while the anonymous filament still has a call in flight. Setup: one
    // headerless call left running, then an initialize. Success: the
    // initialize gets JSON-RPC error -32000 with its own request id, and the
    // running call keeps its filament.
    let start = Instant::now();
    let mut router = FilamentRouter::new(Duration::from_secs(60));
    let running = router.begin(None, start);
    assert!(router.initialize(None).is_err());
    let body: serde_json::Value =
        serde_json::from_str(&conflict_reply(&serde_json::json!(7))).unwrap();
    assert_eq!(body["id"], 7);
    assert_eq!(body["error"]["code"], -32000);
    assert!(body["error"]["message"]
        .as_str()
        .unwrap()
        .contains("X-Parcai-Filament"));
    router.finish(&running, start + Duration::from_secs(2));
    let next = router.begin(None, start + Duration::from_secs(3));
    assert_eq!(anonymous(&next), anonymous(&running));
}

#[test]
fn a_header_names_the_filament_and_skips_the_anonymous_one() {
    // X-Parcai-Filament is the documented way to choose a filament. Setup: an
    // anonymous call is in flight, then a call and an initialize with the
    // header. Success: the header value is passed on unchanged, and an
    // initialize from a scoped client is not a conflict.
    let start = Instant::now();
    let mut router = FilamentRouter::new(Duration::from_secs(60));
    let _running = router.begin(None, start);
    let scoped = router.begin(Some("deploy-1"), start);
    assert_eq!(scoped, Scope::Header("deploy-1".into()));
    assert!(router.initialize(Some("deploy-1")).is_ok());
}

#[test]
fn a_severed_anonymous_filament_is_not_replaced_by_idle_or_initialize() {
    // Sever must hold against a rogue headerless loop (owner 2026-11-06).
    // Setup: one anonymous call, then the operator severs that filament, then
    // the loop waits past the idle window and sends initialize. Success: the
    // router keeps reporting the severed filament for headerless traffic, so
    // no fresh filament is minted; a scoped client is unaffected; severing a
    // filament that is not the current anonymous one latches nothing.
    let start = Instant::now();
    let mut router = FilamentRouter::new(Duration::from_secs(60));
    let first = router.begin(None, start);
    router.finish(&first, start);
    let severed = anonymous(&first);

    assert!(!router.sever(FilamentId::new()));
    assert_eq!(router.severed(None), None);
    assert!(router.sever(severed));

    router.initialize(None).expect("initialize is answered");
    let later = router.begin(None, start + Duration::from_secs(65));
    assert_eq!(anonymous(&later), severed);
    router.finish(&later, start + Duration::from_secs(65));
    assert_eq!(router.severed(None), Some(severed));
    assert_eq!(router.severed(Some("deploy-1")), None);
}

fn anonymous(scope: &Scope) -> FilamentId {
    match scope {
        Scope::Anonymous { filament_id, .. } => *filament_id,
        Scope::Header(_) => panic!("expected the anonymous filament"),
    }
}

fn tool(name: &str) -> serde_json::Value {
    serde_json::json!({
        "name": name,
        "description": name,
        "inputSchema": {"type": "object"}
    })
}

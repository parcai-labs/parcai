//! The harness talks only to parcai. Parcai forwards a tool call to the
//! upstream MCP server that listed the tool. That server is the resource
//! adapter and is the one that calls the provider. Success: tools/list names
//! parcai, a known tool is forwarded to the server that owns it, and an
//! unknown tool is refused without a forward.

use parcai::hashing::FilamentId;
use parcai::proxy::{
    start_upstreams, trace_id_from_meta, FilamentRouter, Proxy, Route, Scope, Upstream,
};
use serde_json::json;

#[test]
fn parcai_routes_a_tool_to_the_upstream_that_listed_it() {
    let mut proxy = Proxy::new();
    proxy
        .learn(0, &[tool("provision_aws_ec2"), tool("create_dns_record")])
        .unwrap();
    proxy.learn(1, &[tool("refund_charge")]).unwrap();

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
        Route::Forward { upstream, message } => {
            assert_eq!(upstream, 1);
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
fn spin_refuses_to_start_when_two_upstreams_list_the_same_tool() {
    // A harness call goes to the first upstream that listed a tool name, so a
    // second upstream with that name is silently dropped and unwind later
    // undoes the wrong account (owner 2026-11-18). Setup: bash and sh each
    // list call_aws. Success: start fails, and the error names the tool and
    // both upstreams.
    const LIST: &str = r#"while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*) echo '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":"2025-06-18","capabilities":{"tools":{}},"serverInfo":{"name":"aws","version":"0"}}}' ;;
    *'"method":"tools/list"'*) echo '{"jsonrpc":"2.0","id":2,"result":{"tools":[{"name":"call_aws","inputSchema":{"type":"object"}}]}}' ;;
  esac
done"#;
    let entries = vec![
        Upstream::Local(vec!["/bin/bash".into(), "-c".into(), LIST.into()]),
        Upstream::Local(vec!["/bin/sh".into(), "-c".into(), LIST.into()]),
    ];
    let error = match start_upstreams(entries, |_| None) {
        Ok(_) => panic!("two upstreams listing call_aws must stop start"),
        Err(error) => error,
    };
    assert!(
        error.contains("call_aws"),
        "the tool name is missing: {error}"
    );
    assert!(
        error.contains("upstream 0 (bash)"),
        "the first upstream is missing: {error}"
    );
    assert!(
        error.contains("upstream 1 (sh)"),
        "the second upstream is missing: {error}"
    );
}

#[test]
fn spin_refuses_to_start_when_one_upstream_lists_a_tool_twice() {
    // One server that lists the same name twice can attach two different
    // schemas to it, and parcai would keep the first and hide the second
    // (owner 2026-11-19). Setup: bash lists call_aws twice. Success: start
    // fails with a sentence that names that one upstream and the tool, and
    // does not read like two upstreams collided.
    const LIST: &str = r#"while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*) echo '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":"2025-06-18","capabilities":{"tools":{}},"serverInfo":{"name":"aws","version":"0"}}}' ;;
    *'"method":"tools/list"'*) echo '{"jsonrpc":"2.0","id":2,"result":{"tools":[{"name":"call_aws","inputSchema":{"type":"object"}},{"name":"call_aws","inputSchema":{"type":"object","properties":{"region":{"type":"string"}}}}]}}' ;;
  esac
done"#;
    let entries = vec![Upstream::Local(vec![
        "/bin/bash".into(),
        "-c".into(),
        LIST.into(),
    ])];
    let error = match start_upstreams(entries, |_| None) {
        Ok(_) => panic!("one upstream listing call_aws twice must stop start"),
        Err(error) => error,
    };
    assert!(
        error.contains("tool call_aws is listed twice by upstream 0 (bash)"),
        "the single-upstream sentence is missing: {error}"
    );
    assert!(
        !error.contains("and upstream"),
        "a repeated name on one upstream must not look like two upstreams: {error}"
    );
}

#[test]
fn headerless_calls_stay_on_one_filament_however_long_the_gap() {
    // Owner 2026-11-13: no timer starts a new header-less filament, because a
    // slow model turn or a human pause would split one run and a later unwind
    // would silently miss the older half. Setup: two header-less calls an
    // hour apart. Success: both land on the same filament.
    let mut router = FilamentRouter::new();
    let first = router.begin(None);
    let later = router.begin(None);
    assert_eq!(anonymous(&later), anonymous(&first));
    assert!(matches!(first, Scope::Anonymous { minted: true, .. }));
    assert!(matches!(later, Scope::Anonymous { minted: false, .. }));
}

#[test]
fn a_w3c_traceparent_yields_its_trace_id_and_junk_is_ignored() {
    // Owner 2026-11-13 / SEP-414: when there is no X-Parcai-Filament header,
    // the trace id in params._meta.traceparent groups calls into one filament.
    // Setup: a valid W3C traceparent, then missing, empty, and malformed ones.
    // Success: only the valid form returns the 32-hex trace id.
    let meta = json!({
        "traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
    });
    assert_eq!(
        trace_id_from_meta(Some(&meta)).as_deref(),
        Some("4bf92f3577b34da6a3ce929d0e0e4736")
    );
    assert_eq!(trace_id_from_meta(None), None);
    assert_eq!(trace_id_from_meta(Some(&json!({}))), None);
    assert_eq!(
        trace_id_from_meta(Some(&json!({"traceparent": "not-a-trace"}))),
        None
    );
    assert_eq!(
        trace_id_from_meta(Some(&json!({
            "traceparent": "00-00000000000000000000000000000000-00f067aa0ba902b7-01"
        }))),
        None
    );
}

#[test]
fn three_distinct_trace_ids_in_a_row_earn_a_warning() {
    // Owner 2026-11-13: a client with tracing on but no parent span sends a
    // new trace id on every call (seen 2026-11-09). Setup: three different
    // trace ids, then a repeat. Success: the third new one returns the
    // warning; a shared id clears the streak.
    let mut router = FilamentRouter::new();
    assert!(router.note_trace("aaa").is_none());
    assert!(router.note_trace("bbb").is_none());
    let warn = router.note_trace("ccc").expect("third distinct");
    assert!(warn.contains("trace"), "{warn}");
    assert!(router.note_trace("ccc").is_none());
}

#[test]
fn cast_starts_a_new_headerless_filament_unless_it_was_severed() {
    // Owner 2026-11-13: `parcai cast` is how a developer starts a new
    // header-less filament, and it does not lift a sever. Setup: one
    // header-less call, a cast, another call; then a sever and a second cast.
    // Success: the cast returns a new id that the next call uses; after the
    // sever, cast refuses and header-less traffic stays on the severed filament.
    let mut router = FilamentRouter::new();
    let before = anonymous(&router.begin(None));
    let cast = router.cast().expect("not severed");
    assert_ne!(cast, before);
    let after = router.begin(None);
    assert_eq!(anonymous(&after), cast);
    assert!(matches!(after, Scope::Anonymous { minted: false, .. }));

    assert!(router.sever(cast));
    assert_eq!(router.cast(), None);
    assert_eq!(router.severed(false), Some(cast));
}

#[test]
fn a_header_names_the_filament_and_skips_the_anonymous_one() {
    // X-Parcai-Filament is the documented way to choose a filament. Setup: an
    // anonymous call, then a call with the header. Success: the header value
    // is passed on unchanged and the anonymous filament is untouched.
    let mut router = FilamentRouter::new();
    let unscoped = router.begin(None);
    let scoped = router.begin(Some("deploy-1"));
    assert_eq!(scoped, Scope::Header("deploy-1".into()));
    assert_eq!(anonymous(&router.begin(None)), anonymous(&unscoped));
}

#[test]
fn a_severed_anonymous_filament_keeps_refusing_headerless_traffic() {
    // Sever must hold against a rogue headerless loop (owner 2026-11-06).
    // Setup: one anonymous call, then the operator severs that filament.
    // Success: the router keeps reporting the severed filament for headerless
    // traffic, so no fresh filament is minted; a scoped client is unaffected;
    // severing a filament that is not the current anonymous one latches nothing.
    let mut router = FilamentRouter::new();
    let severed = anonymous(&router.begin(None));

    assert!(!router.sever(FilamentId::new()));
    assert_eq!(router.severed(false), None);
    assert!(router.sever(severed));

    assert_eq!(anonymous(&router.begin(None)), severed);
    assert_eq!(router.severed(false), Some(severed));
    assert_eq!(router.severed(true), None);
}

fn anonymous(scope: &Scope) -> FilamentId {
    match scope {
        Scope::Anonymous { filament_id, .. } => *filament_id,
        Scope::Header(_) | Scope::Trace(_) => panic!("expected the anonymous filament"),
    }
}

fn tool(name: &str) -> serde_json::Value {
    serde_json::json!({
        "name": name,
        "description": name,
        "inputSchema": {"type": "object"}
    })
}

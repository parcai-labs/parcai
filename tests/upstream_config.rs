//! `PARCAI_DOWNSTREAMS` names local MCP servers to start and, from 2026-11-09,
//! hosted MCP servers to call over HTTPS (owner 2026-11-09). A hosted entry
//! names where its key comes from, never the key itself.

use parcai::proxy::{authorization, parse_upstreams, KeySource, Upstream};

#[test]
fn downstream_entries_are_local_commands_or_hosted_urls_with_a_key_source() {
    // Owner 2026-11-09 (Debt-016): keys come from an environment variable,
    // never a plaintext config value. Setup: a PARCAI_DOWNSTREAMS value mixing
    // a local command and hosted servers in each supported form. Success:
    // the command stays a local argv; https URLs become hosted upstreams with
    // a Bearer variable, a whole-header variable (for Atlassian Basic auth),
    // or no key; a loopback http URL is allowed for local testing.
    let parsed = parse_upstreams(
        "npx -y @stripe/mcp ;; https://mcp.stripe.com bearer_env=STRIPE_AGENT_KEY ;; \
         https://mcp.atlassian.com/v2/mcp header_env=ATLASSIAN_AUTH ;; \
         https://example.com/mcp ;; http://127.0.0.1:9000/mcp",
    )
    .unwrap();
    assert_eq!(
        parsed,
        vec![
            Upstream::Local(vec!["npx".into(), "-y".into(), "@stripe/mcp".into()]),
            Upstream::Remote {
                url: "https://mcp.stripe.com".into(),
                key: Some(KeySource::BearerEnv("STRIPE_AGENT_KEY".into())),
            },
            Upstream::Remote {
                url: "https://mcp.atlassian.com/v2/mcp".into(),
                key: Some(KeySource::HeaderEnv("ATLASSIAN_AUTH".into())),
            },
            Upstream::Remote {
                url: "https://example.com/mcp".into(),
                key: None,
            },
            Upstream::Remote {
                url: "http://127.0.0.1:9000/mcp".into(),
                key: None,
            },
        ]
    );
}

#[test]
fn a_hosted_entry_that_would_expose_or_misplace_a_key_is_refused() {
    // Owner 2026-11-09: no plaintext secrets in config, and a key must not
    // travel unencrypted. Setup: hosted entries that inline a key, name two
    // key sources, use an unknown option, or send a key over plain http to a
    // non-loopback host. Success: each is an error that names the entry, so
    // `parcai spin` refuses to start instead of guessing.
    for bad in [
        "https://mcp.stripe.com bearer=sk_live_123",
        "https://mcp.stripe.com bearer_env=A header_env=B",
        "https://mcp.stripe.com bearer_env=",
        "https://mcp.stripe.com retries=3",
        "http://mcp.example.com/mcp bearer_env=KEY",
        "http://mcp.example.com/mcp",
    ] {
        let error = parse_upstreams(bad).expect_err(bad);
        assert!(
            error.contains(bad.split_whitespace().next().unwrap()),
            "{error}"
        );
    }
}

#[test]
fn the_authorization_header_is_built_from_the_named_variable_at_start() {
    // Owner 2026-11-09: Parcai sends the upstream's key as the Authorization
    // header and never forwards the harness's token. Setup: each key source
    // with a stand-in environment. Success: a Bearer variable becomes
    // "Bearer <value>", a whole-header variable is sent as is, and a missing
    // or empty variable is an error naming it, without echoing any value.
    let env = |name: &str| match name {
        "STRIPE_AGENT_KEY" => Some("rk_agent_1".to_string()),
        "ATLASSIAN_AUTH" => Some("Basic dTpw".to_string()),
        "EMPTY" => Some(String::new()),
        _ => None,
    };
    assert_eq!(
        authorization(&KeySource::BearerEnv("STRIPE_AGENT_KEY".into()), env).unwrap(),
        "Bearer rk_agent_1"
    );
    assert_eq!(
        authorization(&KeySource::HeaderEnv("ATLASSIAN_AUTH".into()), env).unwrap(),
        "Basic dTpw"
    );
    for missing in ["UNSET", "EMPTY"] {
        let error = authorization(&KeySource::BearerEnv(missing.into()), env).unwrap_err();
        assert!(error.contains(missing), "{error}");
    }
}

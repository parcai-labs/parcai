//! `PARCAI_UPSTREAMS` names local MCP servers to start and, from 2026-11-09,
//! hosted MCP servers to call over HTTPS (owner 2026-11-09). A hosted entry
//! names where its key comes from, never the key itself.

use parcai::proxy::{
    authorization, keychain_error, parse_upstreams, upstreams_from, KeySource, Upstream,
};

fn no_keychain(name: &str) -> Result<String, String> {
    Err(format!("no keychain in this test ({name})"))
}

#[test]
fn an_unset_upstream_list_names_the_variable_and_starts_nothing() {
    // Owner 2026-11-17: the mcp-server binary is gone, so spin has no default
    // child process. Setup: an empty PARCAI_UPSTREAMS value. Success: the
    // error names that variable and does not invent a server path.
    let error = upstreams_from("").unwrap_err();
    assert!(error.contains("PARCAI_UPSTREAMS"), "{error}");
    assert!(!error.contains("mcp-server"), "{error}");
}

#[test]
fn upstream_entries_are_local_commands_or_hosted_urls_with_a_key_source() {
    // Owner 2026-11-09 (Debt-016): keys come from an environment variable,
    // never a plaintext config value. Setup: a PARCAI_UPSTREAMS value mixing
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
        authorization(
            &KeySource::BearerEnv("STRIPE_AGENT_KEY".into()),
            env,
            no_keychain
        )
        .unwrap(),
        "Bearer rk_agent_1"
    );
    assert_eq!(
        authorization(
            &KeySource::HeaderEnv("ATLASSIAN_AUTH".into()),
            env,
            no_keychain
        )
        .unwrap(),
        "Basic dTpw"
    );
    for missing in ["UNSET", "EMPTY"] {
        let error =
            authorization(&KeySource::BearerEnv(missing.into()), env, no_keychain).unwrap_err();
        assert!(error.contains(missing), "{error}");
    }
}

#[test]
fn a_key_can_come_from_the_os_keychain_instead_of_the_environment() {
    // Owner 2026-11-09: MVP keys come from an environment variable or the OS
    // keychain. Setup: hosted entries naming a keychain entry, and a stand-in
    // keychain. Success: bearer_keychain=NAME and header_keychain=NAME parse;
    // the header is built from the keychain value like the env forms; a
    // keychain failure is an error naming the entry; an empty name or a
    // second key source is refused.
    assert_eq!(
        parse_upstreams(
            "https://mcp.stripe.com bearer_keychain=stripe ;; \
             https://mcp.atlassian.com/v2/mcp header_keychain=atlassian"
        )
        .unwrap(),
        vec![
            Upstream::Remote {
                url: "https://mcp.stripe.com".into(),
                key: Some(KeySource::BearerKeychain("stripe".into())),
            },
            Upstream::Remote {
                url: "https://mcp.atlassian.com/v2/mcp".into(),
                key: Some(KeySource::HeaderKeychain("atlassian".into())),
            },
        ]
    );
    for bad in [
        "https://mcp.stripe.com bearer_keychain=",
        "https://mcp.stripe.com bearer_keychain=stripe bearer_env=KEY",
    ] {
        assert!(parse_upstreams(bad).is_err(), "{bad}");
    }

    let keychain = |name: &str| match name {
        "stripe" => Ok("rk_agent_2".to_string()),
        "atlassian" => Ok("Basic dTpw".to_string()),
        other => Err(format!("no keychain entry for {other}")),
    };
    let env = |_: &str| None;
    assert_eq!(
        authorization(&KeySource::BearerKeychain("stripe".into()), env, keychain).unwrap(),
        "Bearer rk_agent_2"
    );
    assert_eq!(
        authorization(
            &KeySource::HeaderKeychain("atlassian".into()),
            env,
            keychain
        )
        .unwrap(),
        "Basic dTpw"
    );
    let error =
        authorization(&KeySource::BearerKeychain("github".into()), env, keychain).unwrap_err();
    assert!(error.contains("github"), "{error}");
}

#[test]
fn each_upstream_has_its_own_credential_id() {
    // Owner 2026-11-09: credential_id stops being the fixed label "mcp" and
    // becomes the upstream's name, so duplicate detection is per account.
    // Setup: hosted URLs in the forms an agent might configure, and local
    // commands. Success: a hosted entry uses its host (port and path dropped);
    // a local entry uses the command's base name; two different hosts stay
    // distinct. Wiring into the step log waits on the dispatch move.
    assert_eq!(
        Upstream::Remote {
            url: "https://mcp.stripe.com/v1".into(),
            key: None,
        }
        .credential_id(),
        "mcp.stripe.com"
    );
    assert_eq!(
        Upstream::Remote {
            url: "http://127.0.0.1:9000/mcp".into(),
            key: None,
        }
        .credential_id(),
        "127.0.0.1"
    );
    assert_eq!(
        Upstream::Local(vec!["/opt/bin/mcp-server".into()]).credential_id(),
        "mcp-server"
    );
    assert_ne!(
        Upstream::Remote {
            url: "https://mcp.stripe.com".into(),
            key: None,
        }
        .credential_id(),
        Upstream::Remote {
            url: "https://api.githubcopilot.com/mcp/".into(),
            key: None,
        }
        .credential_id()
    );
}

#[test]
fn a_missing_keychain_points_the_operator_to_environment_variables() {
    // Owner 2026-11-09: on a machine with no keychain service (for example
    // Linux CI without a Secret Service daemon) keychain auth must fail with
    // a clean error, never a panic, and steer the operator to env-var auth.
    // Setup: the two keyring errors an operator is most likely to hit.
    // Success: "no store" names the entry and suggests bearer_env /
    // header_env; "no entry" names the parcai keychain entry that is missing.
    let no_store = keychain_error(&keyring::Error::NoDefaultStore, "stripe");
    assert!(no_store.contains("stripe"), "{no_store}");
    assert!(no_store.contains("bearer_env"), "{no_store}");
    assert!(no_store.contains("header_env"), "{no_store}");
    let no_entry = keychain_error(&keyring::Error::NoEntry, "stripe");
    assert!(no_entry.contains("parcai"), "{no_entry}");
    assert!(no_entry.contains("stripe"), "{no_entry}");
}

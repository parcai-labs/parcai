//! Key derivation for side-effecting actions (ADR-006).
//!
//! Derives values only; the step log stores them and does all lookups.
//!
//! - The **idempotency token** is sent to the provider. It covers the filament and
//!   step, so a retry of the same step reuses it and a deliberate repeat in a
//!   new step gets a new one.
//! - The **action hash** never leaves the runtime. It covers the caller's
//!   credential instead of the filament and step, so an identical mutation in a new
//!   step, or a new filament after a reconnect, produces the same hash.
//!
//! Both are SHA-256 over length-prefixed fields behind a versioned domain tag,
//! hex-encoded (64 characters). Retries must reuse the token stored in the step
//! log rather than recompute it, so a new derivation version never changes the
//! token of a step already in flight.

use std::fmt::{self, Write as _};

use serde::de::{self, Deserialize, Deserializer, MapAccess, SeqAccess, Visitor};
use serde_json::{Map, Number, Value};
use sha2::{Digest, Sha256};
use uuid::Uuid;

const IDEMPOTENCY_TOKEN_TAG: &str = "ar.idem.v1";
const ACTION_HASH_TAG: &str = "ar.action.v1";

/// Largest integer every JSON implementation represents exactly (2^53 - 1).
const MAX_SAFE_INTEGER: u64 = (1 << 53) - 1;

/// Runtime-issued identifier for one filament. UUIDv7, so IDs sort by creation time.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct FilamentId(Uuid);

impl FilamentId {
    pub fn new() -> Self {
        Self(Uuid::now_v7())
    }

    /// Rehydrate a filament id read back from the step log.
    pub fn from_uuid(uuid: Uuid) -> Self {
        Self(uuid)
    }

    pub fn as_uuid(&self) -> Uuid {
        self.0
    }

    pub fn parse(text: &str) -> Result<Self, uuid::Error> {
        Ok(Self(Uuid::parse_str(text)?))
    }
}

impl Default for FilamentId {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Display for FilamentId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// Position of a step within its filament, counting from 1. Unique only together
/// with its [`FilamentId`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct StepId(u64);

impl StepId {
    pub const FIRST: StepId = StepId(1);

    /// Returns `None` for 0, which is never a valid step.
    pub fn new(n: u64) -> Option<Self> {
        (n > 0).then_some(Self(n))
    }

    pub fn next(self) -> Self {
        Self(self.0 + 1)
    }

    pub fn get(self) -> u64 {
        self.0
    }
}

/// Tool arguments in RFC 8785 canonical form. Only [`canonical_json`] builds one.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CanonicalArgs(String);

impl CanonicalArgs {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CanonicalJsonError {
    /// Not valid JSON, or an object repeats a key.
    Invalid(String),
    /// A number outside ±(2^53 - 1), which cannot be compared exactly.
    UnsafeNumber(String),
}

/// What a side-effecting call does and to which resource.
#[derive(Debug, Clone, Copy)]
pub struct ActionTarget<'a> {
    pub adapter_id: &'a str,
    pub operation: &'a str,
    pub args: &'a CanonicalArgs,
    pub resource_urn: &'a str,
}

/// Canonicalize raw tool arguments per RFC 8785 (JSON Canonicalization Scheme).
///
/// Sorts object keys by UTF-16 code units, removes whitespace, writes numbers
/// in ECMAScript form (so `1`, `1.0`, and `1e0` agree), and uses minimal string
/// escaping. Unicode is not normalized. Takes the raw text rather than a parsed
/// value because parsers silently keep the last of duplicate keys; duplicates
/// are rejected here instead.
pub fn canonical_json(raw: &str) -> Result<CanonicalArgs, CanonicalJsonError> {
    let Strict(value) =
        serde_json::from_str(raw).map_err(|e| CanonicalJsonError::Invalid(e.to_string()))?;
    let mut out = String::with_capacity(raw.len());
    write_value(&value, &mut out)?;
    Ok(CanonicalArgs(out))
}

/// Token the provider uses to recognize a repeated request.
pub fn idempotency_token(
    filament_id: FilamentId,
    step_id: StepId,
    target: &ActionTarget<'_>,
) -> String {
    let mut hasher = FieldHasher::new(IDEMPOTENCY_TOKEN_TAG);
    hasher.field(filament_id.0.as_bytes());
    hasher.field(&step_id.0.to_be_bytes());
    hasher.target(target);
    hasher.finish()
}

/// Hash the runtime uses to spot the same action issued again by the same caller.
pub fn action_hash(credential_id: &str, target: &ActionTarget<'_>) -> String {
    let mut hasher = FieldHasher::new(ACTION_HASH_TAG);
    hasher.field(credential_id.as_bytes());
    hasher.target(target);
    hasher.finish()
}

struct FieldHasher(Sha256);

impl FieldHasher {
    fn new(tag: &str) -> Self {
        let mut hasher = Self(Sha256::new());
        hasher.field(tag.as_bytes());
        hasher
    }

    fn field(&mut self, bytes: &[u8]) {
        self.0.update((bytes.len() as u64).to_be_bytes());
        self.0.update(bytes);
    }

    fn target(&mut self, target: &ActionTarget<'_>) {
        self.field(target.adapter_id.as_bytes());
        self.field(target.operation.as_bytes());
        self.field(target.args.0.as_bytes());
        self.field(target.resource_urn.as_bytes());
    }

    fn finish(self) -> String {
        let mut hex = String::with_capacity(64);
        for byte in self.0.finalize().iter() {
            let _ = write!(hex, "{byte:02x}");
        }
        hex
    }
}

fn write_value(value: &Value, out: &mut String) -> Result<(), CanonicalJsonError> {
    match value {
        Value::Null => out.push_str("null"),
        Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Value::Number(n) => write_number(n, out)?,
        Value::String(s) => write_string(s, out),
        Value::Array(items) => {
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_value(item, out)?;
            }
            out.push(']');
        }
        Value::Object(map) => {
            let mut entries: Vec<_> = map.iter().collect();
            entries.sort_by(|(a, _), (b, _)| a.encode_utf16().cmp(b.encode_utf16()));
            out.push('{');
            for (i, (key, item)) in entries.into_iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_string(key, out);
                out.push(':');
                write_value(item, out)?;
            }
            out.push('}');
        }
    }
    Ok(())
}

fn write_number(n: &Number, out: &mut String) -> Result<(), CanonicalJsonError> {
    let unsafe_number = || CanonicalJsonError::UnsafeNumber(n.to_string());
    if let Some(i) = n.as_i64() {
        if i.unsigned_abs() > MAX_SAFE_INTEGER {
            return Err(unsafe_number());
        }
        let _ = write!(out, "{i}");
    } else if let Some(u) = n.as_u64() {
        if u > MAX_SAFE_INTEGER {
            return Err(unsafe_number());
        }
        let _ = write!(out, "{u}");
    } else {
        let f = n.as_f64().ok_or_else(unsafe_number)?;
        if !f.is_finite() || f.abs() > MAX_SAFE_INTEGER as f64 {
            return Err(unsafe_number());
        }
        out.push_str(ryu_js::Buffer::new().format_finite(f));
    }
    Ok(())
}

fn write_string(s: &str, out: &mut String) {
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c < '\u{20}' => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

/// JSON value parsed with duplicate object keys rejected.
struct Strict(Value);

impl<'de> Deserialize<'de> for Strict {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(StrictVisitor).map(Strict)
    }
}

struct StrictVisitor;

impl<'de> Visitor<'de> for StrictVisitor {
    type Value = Value;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a JSON value")
    }

    fn visit_bool<E>(self, v: bool) -> Result<Value, E> {
        Ok(Value::Bool(v))
    }

    fn visit_i64<E>(self, v: i64) -> Result<Value, E> {
        Ok(Value::from(v))
    }

    fn visit_u64<E>(self, v: u64) -> Result<Value, E> {
        Ok(Value::from(v))
    }

    fn visit_f64<E: de::Error>(self, v: f64) -> Result<Value, E> {
        Number::from_f64(v)
            .map(Value::Number)
            .ok_or_else(|| E::custom("non-finite number"))
    }

    fn visit_str<E>(self, v: &str) -> Result<Value, E> {
        Ok(Value::String(v.to_owned()))
    }

    fn visit_string<E>(self, v: String) -> Result<Value, E> {
        Ok(Value::String(v))
    }

    fn visit_unit<E>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Value, A::Error> {
        let mut items = Vec::new();
        while let Some(Strict(item)) = seq.next_element()? {
            items.push(item);
        }
        Ok(Value::Array(items))
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Value, A::Error> {
        let mut out = Map::new();
        while let Some(key) = map.next_key::<String>()? {
            if out.contains_key(&key) {
                return Err(de::Error::custom(format!("duplicate key {key:?}")));
            }
            let Strict(item) = map.next_value()?;
            out.insert(key, item);
        }
        Ok(Value::Object(out))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn canon(raw: &str) -> String {
        canonical_json(raw).unwrap().0
    }

    fn filament() -> FilamentId {
        FilamentId::from_uuid(Uuid::parse_str("01920000-0000-7000-8000-000000000001").unwrap())
    }

    fn target<'a>(args: &'a CanonicalArgs, urn: &'a str) -> ActionTarget<'a> {
        ActionTarget {
            adapter_id: "stripe",
            operation: "charges.create",
            args,
            resource_urn: urn,
        }
    }

    #[test]
    fn sorts_keys_and_strips_whitespace() {
        assert_eq!(
            canon(r#" { "b" : [1, {"d":2, "c":3}], "a" : null } "#),
            r#"{"a":null,"b":[1,{"c":3,"d":2}]}"#
        );
    }

    #[test]
    fn sorts_keys_by_utf16_code_units() {
        assert_eq!(
            canon("{\"\u{e000}\":1,\"\u{10000}\":2}"),
            "{\"\u{10000}\":2,\"\u{e000}\":1}"
        );
    }

    #[test]
    fn writes_numbers_in_ecmascript_form() {
        assert_eq!(
            canon("[1, 1.0, 1e0, 4.50, 2e-3, 1e-7, -0]"),
            "[1,1,1,4.5,0.002,1e-7,0]"
        );
    }

    #[test]
    fn rejects_numbers_beyond_safe_range() {
        assert!(canonical_json("[9007199254740991, -9007199254740991]").is_ok());
        for raw in ["9007199254740992", "-9007199254740992", "1e300"] {
            assert!(matches!(
                canonical_json(raw),
                Err(CanonicalJsonError::UnsafeNumber(_))
            ));
        }
    }

    #[test]
    fn rejects_duplicate_keys_at_any_depth() {
        for raw in [
            r#"{"a":1,"a":1}"#,
            r#"{"x":{"a":1,"a":2}}"#,
            r#"[{"a":1,"a":2}]"#,
        ] {
            match canonical_json(raw) {
                Err(CanonicalJsonError::Invalid(msg)) => assert!(msg.contains("duplicate key")),
                other => panic!("{raw}: {other:?}"),
            }
        }
    }

    #[test]
    fn rejects_invalid_json() {
        for raw in ["", "{", "[1,]", "{} {}"] {
            assert!(matches!(
                canonical_json(raw),
                Err(CanonicalJsonError::Invalid(_))
            ));
        }
    }

    #[test]
    fn escapes_strings_minimally_without_normalizing() {
        assert_eq!(
            canon(r#""q\" b\\ \u0008\u000c\n\r\t \u001f \u00e9 \/ e\u0301""#),
            "\"q\\\" b\\\\ \\b\\f\\n\\r\\t \\u001f \u{e9} / e\u{301}\""
        );
    }

    #[test]
    fn idempotency_token_is_stable_hex_and_step_scoped() {
        let args = canon_args(r#"{"amount":100}"#);
        let t = target(&args, "stripe:acct_1:charges");
        let step3 = StepId::new(3).unwrap();
        let token = idempotency_token(filament(), step3, &t);
        assert_eq!(token.len(), 64);
        assert!(token
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase()));
        assert_eq!(token, idempotency_token(filament(), step3, &t));
        assert_ne!(token, idempotency_token(filament(), step3.next(), &t));
        assert_ne!(token, idempotency_token(FilamentId::new(), step3, &t));
    }

    #[test]
    fn action_hash_matches_across_steps_and_scopes_by_credential() {
        let a = canon_args(r#"{"amount":100,"currency":"usd"}"#);
        let b = canon_args(r#"{ "currency":"usd", "amount":100.0 }"#);
        let urn = "stripe:acct_1:charges";
        assert_eq!(
            action_hash("cred-1", &target(&a, urn)),
            action_hash("cred-1", &target(&b, urn))
        );
        assert_ne!(
            action_hash("cred-1", &target(&a, urn)),
            action_hash("cred-2", &target(&a, urn))
        );
        assert_ne!(
            action_hash("cred-1", &target(&a, urn)),
            action_hash("cred-1", &target(&a, "stripe:acct_2:charges"))
        );
    }

    #[test]
    fn fields_cannot_run_together() {
        let args = canon_args("{}");
        let left = ActionTarget {
            adapter_id: "ab",
            operation: "c",
            args: &args,
            resource_urn: "ab:x",
        };
        let right = ActionTarget {
            adapter_id: "a",
            operation: "bc",
            ..left
        };
        assert_ne!(action_hash("cred", &left), action_hash("cred", &right));
    }

    #[test]
    fn derivation_v1_is_pinned() {
        let args = canon_args(r#"{"currency":"usd","amount":100}"#);
        let t = target(&args, "stripe:acct_1:charges");
        assert_eq!(
            idempotency_token(filament(), StepId::FIRST, &t),
            "693fd5baad4920ff04ad149e8397a78304a70c2c2f9eb0932df1662ff6a900a9"
        );
        assert_eq!(
            action_hash("cred-1", &t),
            "d2c0edb56428169946011800f949902dd0fc8a5073cd4547f106601e4ed64985"
        );
    }

    #[test]
    fn filament_ids_are_uuid_v7() {
        assert_eq!(FilamentId::new().as_uuid().get_version_num(), 7);
    }

    #[test]
    fn step_ids_start_at_one() {
        assert_eq!(StepId::new(0), None);
        assert_eq!(StepId::FIRST.get(), 1);
        assert_eq!(StepId::FIRST.next().get(), 2);
    }

    fn canon_args(raw: &str) -> CanonicalArgs {
        canonical_json(raw).unwrap()
    }
}

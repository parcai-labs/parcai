//! Spec-driven adapter whose provider I/O is a `tools/call` to an upstream
//! MCP server (Debt-017 reversed, owner 2026-11-07). Bundled specs classify
//! each tool; a tool with no inverse is a Pivot.

use serde_json::{json, Value};

use crate::tools::{GITHUB_DELETE_TOOL, ROLLBACK_TEXT, SLACK_EDIT_TOOL, TOOLS_CREDENTIAL};

use crate::adapter::{
    AdapterError, CompensationHandle, DispatchEnvelope, PendingCompensation, ProbeOutcome,
    ProbeResult, ResourceAdapter, VerifiedEnvelope,
};
use crate::adapters::aws_cli::{self, CallClass};

/// Sends one MCP `tools/call` and returns the tool result object.
pub trait UpstreamClient {
    fn call_tool(&self, name: &str, arguments: &Value) -> Result<Value, AdapterError>;
}

impl<T: UpstreamClient + ?Sized> UpstreamClient for &T {
    fn call_tool(&self, name: &str, arguments: &Value) -> Result<Value, AdapterError> {
        <T as UpstreamClient>::call_tool(*self, name, arguments)
    }
}

/// One upstream MCP server, named by its [`credential_id`](Self::new).
/// `C` is the client, or a shared reference to one.
pub struct UpstreamAdapter<C: UpstreamClient> {
    credential_id: String,
    client: C,
}

impl<C: UpstreamClient> UpstreamAdapter<C> {
    pub fn new(credential_id: impl Into<String>, client: C) -> Self {
        Self {
            credential_id: credential_id.into(),
            client,
        }
    }
}

impl<C: UpstreamClient> ResourceAdapter for UpstreamAdapter<C> {
    fn adapter_id(&self) -> &str {
        &self.credential_id
    }

    fn resource_urn(&self, operation: &str, args: &Value) -> Result<String, AdapterError> {
        if operation == "call_aws" {
            if let Some(hint) = first_command(args).and_then(AwsHint::parse) {
                return Ok(format!(
                    "{}:{}:{}",
                    self.credential_id, hint.service, hint.region
                ));
            }
        }
        Ok(format!("{}:{operation}", self.credential_id))
    }

    fn inject_idempotency_token(
        &self,
        envelope: &mut VerifiedEnvelope,
    ) -> Result<(), AdapterError> {
        let token = envelope
            .envelope()
            .idempotency_token()
            .ok_or_else(|| AdapterError::MissingIdempotencyToken {
                adapter_id: self.credential_id.clone(),
                operation: envelope.envelope().operation.clone(),
            })?
            .to_string();
        if envelope.envelope().operation != "call_aws" {
            return Ok(());
        }
        // Ghost retry only where the spec names a token slot (2026-11-07).
        if aws_cli::classify(&envelope.envelope().payload) == CallClass::RunInstances {
            *envelope.payload_mut() =
                aws_cli::stamp_client_token(&envelope.envelope().payload, &token);
        }
        Ok(())
    }

    fn execute(&self, envelope: &VerifiedEnvelope) -> Result<Value, AdapterError> {
        let envelope = envelope.envelope();
        let result = self
            .client
            .call_tool(&envelope.operation, &envelope.payload)?;
        provider_body(&self.credential_id, &result)
    }

    fn verification_probe(&self, envelope: &DispatchEnvelope) -> ProbeResult {
        let absent = ProbeResult::new(ProbeOutcome::Absent, envelope.resource_ref.clone());
        // Absent means a read found the write missing. A tool with no read
        // cannot say that, so a lost response stays unknown and is not retried.
        if envelope.operation != "call_aws"
            || aws_cli::classify(&envelope.payload) != CallClass::RunInstances
        {
            return ProbeResult {
                outcome: ProbeOutcome::Indeterminate,
                resource_ref: envelope.resource_ref.clone(),
                provider_state: Value::Null,
                detail: "no read-after-write probe".into(),
            };
        }
        let Some(token) = envelope.idempotency_token() else {
            return ProbeResult {
                outcome: ProbeOutcome::Indeterminate,
                resource_ref: envelope.resource_ref.clone(),
                provider_state: Value::Null,
                detail: "missing idempotency token".into(),
            };
        };
        let probe = aws_cli::probe_arguments(&envelope.payload, token);
        match self.client.call_tool("call_aws", &probe) {
            Ok(result) => match provider_body(&self.credential_id, &result) {
                Ok(state) if has_instances(&state) => ProbeResult {
                    outcome: ProbeOutcome::Applied,
                    resource_ref: envelope.resource_ref.clone(),
                    provider_state: state,
                    detail: String::new(),
                },
                Ok(_) => absent,
                Err(error) => ProbeResult {
                    outcome: ProbeOutcome::Indeterminate,
                    resource_ref: envelope.resource_ref.clone(),
                    provider_state: Value::Null,
                    detail: format!("{error:?}"),
                },
            },
            Err(error) => ProbeResult {
                outcome: ProbeOutcome::Indeterminate,
                resource_ref: envelope.resource_ref.clone(),
                provider_state: Value::Null,
                detail: format!("{error:?}"),
            },
        }
    }

    fn register_compensation(
        &self,
        envelope: &DispatchEnvelope,
    ) -> Result<PendingCompensation, AdapterError> {
        let irreversible = || AdapterError::Irreversible {
            adapter_id: self.credential_id.clone(),
            operation: envelope.operation.clone(),
        };
        if envelope.operation == "createJiraIssue" {
            // Close and label go back to the official Jira server. The
            // transition id is filled in after the create, once the workflow
            // lists a destination in the Done category.
            return Ok(PendingCompensation {
                action_token: envelope.idempotency_token().unwrap_or_default().into(),
                adapter_id: self.credential_id.clone(),
                operation: envelope.operation.clone(),
                resource_ref: envelope.resource_ref.clone(),
                inverse_operation: JIRA_TRANSITION_TOOL.into(),
                payload: envelope.payload.clone(),
            });
        }
        if envelope.operation == "create_pull_request" {
            // The official server can close the pull request it just opened.
            // The number is filled in from the create response.
            return Ok(PendingCompensation {
                action_token: envelope.idempotency_token().unwrap_or_default().into(),
                adapter_id: self.credential_id.clone(),
                operation: envelope.operation.clone(),
                resource_ref: envelope.resource_ref.clone(),
                inverse_operation: "update_pull_request".into(),
                payload: envelope.payload.clone(),
            });
        }
        if envelope.operation == "create_branch" {
            // The official GitHub server has create_branch and no delete.
            // The inverse is sent to the local `parcai tools` process.
            return Ok(PendingCompensation {
                action_token: envelope.idempotency_token().unwrap_or_default().into(),
                adapter_id: TOOLS_CREDENTIAL.into(),
                operation: envelope.operation.clone(),
                resource_ref: envelope.resource_ref.clone(),
                inverse_operation: GITHUB_DELETE_TOOL.into(),
                payload: envelope.payload.clone(),
            });
        }
        if envelope.operation == "slack_send_message" {
            // The official Slack server has no edit tool. The inverse is sent
            // to the local `parcai tools` process, whose credential is the
            // binary name `parcai`.
            return Ok(PendingCompensation {
                action_token: envelope.idempotency_token().unwrap_or_default().into(),
                adapter_id: TOOLS_CREDENTIAL.into(),
                operation: envelope.operation.clone(),
                resource_ref: envelope.resource_ref.clone(),
                inverse_operation: SLACK_EDIT_TOOL.into(),
                payload: envelope.payload.clone(),
            });
        }
        if envelope.operation != "call_aws" {
            return Err(irreversible());
        }
        match aws_cli::classify(&envelope.payload) {
            // Keep the forward arguments so resolve can build the inverse.
            CallClass::RunInstances | CallClass::CreateRecords => Ok(PendingCompensation {
                action_token: envelope.idempotency_token().unwrap_or_default().into(),
                adapter_id: self.credential_id.clone(),
                operation: envelope.operation.clone(),
                resource_ref: envelope.resource_ref.clone(),
                inverse_operation: "call_aws".into(),
                payload: envelope.payload.clone(),
            }),
            CallClass::Observe | CallClass::Pivot => Err(irreversible()),
        }
    }

    fn resolve_compensation(
        &self,
        pending: &PendingCompensation,
        outcome: &Value,
    ) -> Result<CompensationHandle, AdapterError> {
        if pending.operation == "createJiraIssue" {
            let inverse =
                jira_close_arguments(&self.client, &pending.adapter_id, &pending.payload, outcome)?;
            return Ok(CompensationHandle {
                handle_id: pending.action_token.clone(),
                adapter_id: pending.adapter_id.clone(),
                operation: pending.operation.clone(),
                resource_ref: pending.resource_ref.clone(),
                inverse_operation: pending.inverse_operation.clone(),
                payload: inverse,
                idempotency_token: format!("undo-{}", pending.action_token),
            });
        }
        if pending.operation == "create_pull_request" {
            let Some(inverse) = github_close_pr_arguments(&pending.payload, outcome) else {
                return Err(AdapterError::CompensationUnresolved {
                    adapter_id: pending.adapter_id.clone(),
                    operation: pending.operation.clone(),
                    detail: "github create named no pull request number to close".into(),
                });
            };
            return Ok(CompensationHandle {
                handle_id: pending.action_token.clone(),
                adapter_id: pending.adapter_id.clone(),
                operation: pending.operation.clone(),
                resource_ref: pending.resource_ref.clone(),
                inverse_operation: pending.inverse_operation.clone(),
                payload: inverse,
                idempotency_token: format!("undo-{}", pending.action_token),
            });
        }
        if pending.inverse_operation == GITHUB_DELETE_TOOL {
            let Some(inverse) = github_delete_arguments(&pending.payload, outcome) else {
                return Err(AdapterError::CompensationUnresolved {
                    adapter_id: pending.adapter_id.clone(),
                    operation: pending.operation.clone(),
                    detail: "github create named no branch ref to delete".into(),
                });
            };
            return Ok(CompensationHandle {
                handle_id: pending.action_token.clone(),
                adapter_id: pending.adapter_id.clone(),
                operation: pending.operation.clone(),
                resource_ref: pending.resource_ref.clone(),
                inverse_operation: pending.inverse_operation.clone(),
                payload: inverse,
                idempotency_token: format!("undo-{}", pending.action_token),
            });
        }
        if pending.inverse_operation == SLACK_EDIT_TOOL {
            let Some(inverse) =
                slack_edit_arguments(&pending.payload, outcome, &pending.action_token)
            else {
                return Err(AdapterError::CompensationUnresolved {
                    adapter_id: pending.adapter_id.clone(),
                    operation: pending.operation.clone(),
                    detail: "slack post named no channel and ts to edit".into(),
                });
            };
            return Ok(CompensationHandle {
                handle_id: pending.action_token.clone(),
                adapter_id: pending.adapter_id.clone(),
                operation: pending.operation.clone(),
                resource_ref: pending.resource_ref.clone(),
                inverse_operation: pending.inverse_operation.clone(),
                payload: inverse,
                idempotency_token: format!("undo-{}", pending.action_token),
            });
        }
        let outcome = unwrap_response_json(outcome.clone());
        let Some(inverse) = aws_cli::inverse_arguments(&pending.payload, &outcome) else {
            return Err(AdapterError::CompensationUnresolved {
                adapter_id: self.credential_id.clone(),
                operation: pending.operation.clone(),
                detail: "upstream response named no resource to undo".into(),
            });
        };
        Ok(CompensationHandle {
            // Must equal the action's token (CompensationLog contract).
            handle_id: pending.action_token.clone(),
            adapter_id: pending.adapter_id.clone(),
            operation: pending.operation.clone(),
            resource_ref: pending.resource_ref.clone(),
            inverse_operation: pending.inverse_operation.clone(),
            payload: inverse,
            idempotency_token: format!("undo-{}", pending.action_token),
        })
    }
}

/// Map a transport failure from the upstream MCP server.
///
/// HTTP 4xx, including 401, 403, and 429, means the MCP server itself refused
/// the call. HTTP 5xx, timeouts, and connection resets are unknown: the call
/// may have reached the provider.
pub fn failure_from_upstream_transport(detail: &str) -> AdapterError {
    if let Some(code) = http_status_code(detail) {
        if (400..500).contains(&code) {
            return AdapterError::NotApplied {
                adapter_id: "upstream".into(),
                detail: detail.into(),
            };
        }
    }
    AdapterError::Execution {
        adapter_id: "upstream".into(),
        detail: detail.into(),
    }
}

fn http_status_code(detail: &str) -> Option<u16> {
    let marker = "HTTP ";
    let start = detail.rfind(marker)? + marker.len();
    detail[start..]
        .split(|c: char| !c.is_ascii_digit())
        .next()?
        .parse()
        .ok()
}

/// A recognized provider failure inside a tool result. Anything else stays
/// an unknown execution error so dispatch can probe.
fn classify_provider_error(adapter_id: &str, detail: &str) -> AdapterError {
    const CREDENTIAL: &[&str] = &[
        "ExpiredToken",
        "InvalidClientTokenId",
        "AuthFailure",
        "InvalidApiKey",
        "api_key_expired",
    ];
    const REJECTED: &[&str] = &[
        "InvalidParameterValue",
        "ThrottlingException",
        "RequestLimitExceeded",
        "TooManyRequestsException",
        "card_declined",
    ];
    if CREDENTIAL.iter().any(|needle| detail.contains(needle)) {
        AdapterError::CredentialExpired {
            adapter_id: adapter_id.into(),
            credential_id: adapter_id.into(),
            detail: format!("credential {adapter_id} expired: {detail}"),
        }
    } else if REJECTED.iter().any(|needle| detail.contains(needle)) {
        AdapterError::Rejected {
            adapter_id: adapter_id.into(),
            detail: detail.into(),
        }
    } else {
        AdapterError::Execution {
            adapter_id: adapter_id.into(),
            detail: detail.into(),
        }
    }
}

/// Pull the provider JSON out of an MCP tool result.
fn provider_body(adapter_id: &str, result: &Value) -> Result<Value, AdapterError> {
    if result.get("isError").and_then(Value::as_bool) == Some(true) {
        let detail = result
            .pointer("/content/0/text")
            .and_then(Value::as_str)
            .unwrap_or("upstream tool returned isError");
        return Err(classify_provider_error(adapter_id, detail));
    }
    if let Some(structured) = result.get("structuredContent") {
        // call_aws returns a list. FastMCP stores that list here as
        // {"result": [...]} and the EC2 body stays inside as_json until unwrapped.
        return Ok(unwrap_response_json(structured.clone()));
    }
    let text = result
        .pointer("/content/0/text")
        .and_then(Value::as_str)
        .unwrap_or("");
    if text.is_empty() {
        return Ok(json!({}));
    }
    Ok(unwrap_response_json(
        serde_json::from_str(text).unwrap_or_else(|_| json!({"text": text})),
    ))
}

/// The AWS API MCP server returns the service body as a JSON string. Older
/// builds put it at `response.json`. The 2026-11-19 server puts it at
/// `result[0].response.as_json`. Other tools return their body at the top level.
fn unwrap_response_json(value: Value) -> Value {
    let candidates = [
        value.pointer("/result/0/response/as_json"),
        value.pointer("/result/0/response/json"),
        value.pointer("/response/as_json"),
        value.pointer("/response/json"),
    ];
    let Some(raw) = candidates.into_iter().flatten().next() else {
        return value;
    };
    match raw {
        Value::String(text) => serde_json::from_str(text).unwrap_or(value),
        Value::Object(_) | Value::Array(_) => raw.clone(),
        _ => value,
    }
}

fn has_instances(state: &Value) -> bool {
    state
        .get("Instances")
        .and_then(Value::as_array)
        .is_some_and(|instances| !instances.is_empty())
        || state
            .get("Reservations")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .any(|reservation| {
                reservation
                    .get("Instances")
                    .and_then(Value::as_array)
                    .is_some_and(|instances| !instances.is_empty())
            })
}

/// Arguments for `parcai_slack_edit_message`. Channel and ts come from the
/// post result. `chat.postMessage` puts them at the top. The official Slack
/// MCP server puts them in `message_context` as `channel_id` and `message_ts`
/// (seen live 2026-11-19). The request's `channel_id` fills in when the
/// result names only a ts.
fn slack_edit_arguments(request: &Value, outcome: &Value, token: &str) -> Option<Value> {
    let channel = text_field(outcome, "channel")
        .or_else(|| text_field(outcome, "channel_id"))
        .or_else(|| text_field(request, "channel_id"))
        .or_else(|| text_field(request, "channel"))?;
    let ts = text_field(outcome, "ts").or_else(|| text_field(outcome, "message_ts"))?;
    Some(json!({
        "channel": channel,
        "ts": ts,
        "text": ROLLBACK_TEXT,
        "idempotency_token": token,
    }))
}

const JIRA_TRANSITION_TOOL: &str = "transitionJiraIssue";
const JIRA_LIST_TRANSITIONS: &str = "listJiraIssueTransitions";
const JIRA_ROLLBACK_LABEL: &str = "parcai-rolled-back";

/// Arguments for `transitionJiraIssue`. The issue key comes from the create
/// response. The transition id is the first one whose destination status
/// category is `done`. The label rides on that same call. A workflow with
/// no Done-category transition settles the pending row as a Pivot.
fn jira_close_arguments(
    client: &impl UpstreamClient,
    adapter_id: &str,
    request: &Value,
    outcome: &Value,
) -> Result<Value, AdapterError> {
    let unresolved = |detail: &str| AdapterError::CompensationUnresolved {
        adapter_id: adapter_id.into(),
        operation: "createJiraIssue".into(),
        detail: detail.into(),
    };
    let Some(key) = text_field(outcome, "key").or_else(|| text_field(outcome, "issueKey")) else {
        return Err(unresolved("jira create named no issue key"));
    };
    let Some(cloud) = text_field(request, "cloudId") else {
        return Err(unresolved("jira create named no cloudId"));
    };
    let listed = client
        .call_tool(
            JIRA_LIST_TRANSITIONS,
            &json!({"cloudId": cloud, "issueIdOrKey": key}),
        )
        .map_err(|error| unresolved(&format!("jira transitions could not be read: {error:?}")))?;
    let body = provider_body(adapter_id, &listed)
        .map_err(|error| unresolved(&format!("jira transitions could not be read: {error:?}")))?;
    let Some(transition_id) = done_transition_id(&body) else {
        return Err(AdapterError::InverseUnavailable {
            adapter_id: adapter_id.into(),
            operation: "createJiraIssue".into(),
            detail: "jira issue has no transition into the Done category".into(),
        });
    };
    Ok(json!({
        "cloudId": cloud,
        "issueIdOrKey": key,
        "transition": {"id": transition_id},
        "update": {"labels": [{"add": JIRA_ROLLBACK_LABEL}]},
    }))
}

/// The Jira REST transitions document: `transitions[].to.statusCategory.key`.
/// When that category is missing, a destination named Done or Closed counts.
fn done_transition_id(body: &Value) -> Option<String> {
    let transitions = body.get("transitions")?.as_array()?;
    transitions.iter().find_map(|transition| {
        if !transition_is_done(transition) {
            return None;
        }
        match transition.get("id")? {
            Value::String(id) if !id.is_empty() => Some(id.clone()),
            Value::Number(id) => Some(id.to_string()),
            _ => None,
        }
    })
}

fn transition_is_done(transition: &Value) -> bool {
    match transition
        .pointer("/to/statusCategory/key")
        .and_then(Value::as_str)
    {
        Some(key) => key.eq_ignore_ascii_case("done"),
        None => matches!(
            transition
                .pointer("/to/name")
                .and_then(Value::as_str)
                .map(|name| name.to_ascii_lowercase())
                .as_deref(),
            Some("done") | Some("closed")
        ),
    }
}

/// Arguments for `update_pull_request`. Owner and repo come from the create
/// request. The pull request number comes from the create response. The
/// state is closed, and the title and body are left as they were.
fn github_close_pr_arguments(request: &Value, outcome: &Value) -> Option<Value> {
    let owner = text_field(request, "owner")?;
    let repo = text_field(request, "repo")?;
    if owner.contains('/') || repo.contains('/') || owner.is_empty() || repo.is_empty() {
        return None;
    }
    let pull_number = match outcome.get("number")? {
        Value::Number(number) => number.as_u64().filter(|number| *number > 0)?,
        Value::String(number) => number.parse::<u64>().ok().filter(|number| *number > 0)?,
        _ => return None,
    };
    Some(json!({
        "owner": owner,
        "repo": repo,
        "pullNumber": pull_number,
        "state": "closed",
    }))
}

/// Arguments for `parcai_github_delete_branch`. Owner, repo, and branch
/// come from the create request. The response `ref` must be
/// `refs/heads/{branch}`, so a create that names a different ref records
/// no delete.
fn github_delete_arguments(request: &Value, outcome: &Value) -> Option<Value> {
    let owner = text_field(request, "owner")?;
    let repo = text_field(request, "repo")?;
    let branch = text_field(request, "branch")?;
    if owner.contains('/') || repo.contains('/') || branch.is_empty() || branch.contains("..") {
        return None;
    }
    let expected = format!("refs/heads/{branch}");
    if text_field(outcome, "ref")? != expected {
        return None;
    }
    Some(json!({
        "owner": owner,
        "repo": repo,
        "branch": branch,
    }))
}

fn text_field(value: &Value, name: &str) -> Option<String> {
    value
        .get(name)
        .and_then(Value::as_str)
        .or_else(|| {
            value
                .pointer(&format!("/message_context/{name}"))
                .and_then(Value::as_str)
        })
        .map(str::to_string)
}

fn first_command(arguments: &Value) -> Option<&str> {
    match arguments.get("cli_command") {
        Some(Value::String(command)) => Some(command.as_str()),
        Some(Value::Array(commands)) => commands.first().and_then(Value::as_str),
        _ => None,
    }
}

struct AwsHint {
    service: String,
    region: String,
}

impl AwsHint {
    fn parse(command: &str) -> Option<Self> {
        let words: Vec<&str> = command.split_whitespace().collect();
        let service = words.get(1)?.to_string();
        let region = words
            .windows(2)
            .find(|pair| pair[0] == "--region")
            .map(|pair| pair[1].to_string())
            .or_else(|| {
                words
                    .iter()
                    .find_map(|word| word.strip_prefix("--region=").map(str::to_string))
            })
            .unwrap_or_else(|| "default".into());
        Some(Self { service, region })
    }
}

//! Thin MCP host. A tool name becomes `dispatch` on the AWS adapter. The
//! result names the filament and step. Arguments never choose the filament.
//!
//! Parcai chooses the filament and passes it in `params._meta`:
//! `parcai/filament_id` is an anonymous filament parcai minted, and
//! `parcai/filament` is the raw `X-Parcai-Filament` header. A call with
//! neither uses the filament this process minted at start, registered on
//! that first call.

use serde_json::{json, Value};

use crate::adapter::ResourceAdapter;
use crate::adapters::aws::{AwsAdapter, AwsCloud, CREATE_DNS, PROVISION};
use crate::db::{ParcaiDb, PolicyOutcome, StepInsert};
use crate::dispatch::dispatch;
use crate::hashing::{
    action_hash, canonical_json, idempotency_token, ActionTarget, FilamentId, StepId,
};
use crate::unwind::{unwind_filament, UnwindReport, UnwindRequest};

/// Stored label prefix for header values that are not runtime ids, so a
/// header label cannot match a filament this host labeled itself.
pub const HEADER_LABEL: &str = "header:";

/// A label maps back to its first filament, so a severed label stays severed.
const SEVERED_MESSAGE: &str =
    "filament is severed. Pass a new X-Parcai-Filament value to start a new filament.";

pub struct ToolHost<C: AwsCloud> {
    adapter: AwsAdapter<C>,
    log: ParcaiDb,
    filament_id: FilamentId,
}

impl<C: AwsCloud> ToolHost<C> {
    /// The default filament is only registered when a call without parcai
    /// metadata uses it, so a start with no such call leaves no filament file.
    pub fn new(adapter: AwsAdapter<C>, log: ParcaiDb) -> Self {
        Self {
            adapter,
            log,
            filament_id: FilamentId::new(),
        }
    }

    /// One JSON-RPC message in, one response out. Notifications return nothing.
    pub fn handle(&mut self, line: &str) -> Option<String> {
        let request: Value = serde_json::from_str(line).ok()?;
        let id = request.get("id").cloned();
        id.as_ref()?;
        let method = request.get("method").and_then(|v| v.as_str()).unwrap_or("");
        let result = match method {
            "initialize" => json!({
                "protocolVersion": "2025-06-18",
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "agent-runtime", "version": "0.1.0"}
            }),
            "tools/list" => json!({
                "tools": [
                    tool(PROVISION, "Start one EC2 instance.", json!({"type": "object", "properties": {"instance_type": {"type": "string"}}, "required": ["instance_type"]})),
                    tool(CREATE_DNS, "Upsert a Route 53 record.", json!({"type": "object", "properties": {"name": {"type": "string"}, "type": {"type": "string"}, "value": {"type": "string"}}, "required": ["name", "type", "value"]}))
                ]
            }),
            "tools/call" => {
                let params = request.get("params").unwrap_or(&Value::Null);
                let filament_id = match self.resolve_filament(params.get("_meta")) {
                    Ok(filament_id) => filament_id,
                    Err(message) => return Some(jsonrpc_error(id, -32602, &message)),
                };
                match self.log.is_severed(filament_id) {
                    Ok(false) => {}
                    Ok(true) => return Some(jsonrpc_error(id, -32001, SEVERED_MESSAGE)),
                    Err(error) => return Some(jsonrpc_error(id, -32603, &error.to_string())),
                }
                self.call_tool(filament_id, params)
            }
            other => {
                return Some(jsonrpc_error(
                    id,
                    -32601,
                    &format!("unknown method {other}"),
                ))
            }
        };
        Some(json!({"jsonrpc": "2.0", "id": id, "result": result}).to_string())
    }

    fn resolve_filament(&self, meta: Option<&Value>) -> Result<FilamentId, String> {
        let field = |key: &str| meta.and_then(|m| m.get(key)).and_then(Value::as_str);
        if let Some(minted) = field("parcai/filament_id") {
            let filament_id =
                FilamentId::parse(minted).map_err(|_| "parcai/filament_id is not a UUID")?;
            self.log
                .ensure_filament(filament_id, "mcp", None, Some("anonymous"))
                .map_err(|error| error.to_string())?;
            return Ok(filament_id);
        }
        let Some(header) = field("parcai/filament") else {
            self.log
                .ensure_filament(self.filament_id, "mcp", None, Some("mcp"))
                .map_err(|error| error.to_string())?;
            return Ok(self.filament_id);
        };
        if let Ok(filament_id) = FilamentId::parse(header) {
            return match self.log.filament_exists(filament_id) {
                Ok(true) => Ok(filament_id),
                Ok(false) => Err(format!("unknown filament {header}")),
                Err(error) => Err(error.to_string()),
            };
        }
        let label = format!("{HEADER_LABEL}{header}");
        if let Some(filament_id) = self
            .log
            .filament_for_label(&label)
            .map_err(|error| error.to_string())?
        {
            return Ok(filament_id);
        }
        let filament_id = FilamentId::new();
        self.log
            .ensure_filament(filament_id, "mcp", None, Some(&label))
            .map_err(|error| error.to_string())?;
        Ok(filament_id)
    }

    fn call_tool(&mut self, filament_id: FilamentId, params: &Value) -> Value {
        let name = params.get("name").and_then(|v| v.as_str()).unwrap_or("");
        let arguments = params
            .get("arguments")
            .cloned()
            .unwrap_or_else(|| json!({}));
        let text = match name {
            PROVISION | CREATE_DNS => match self.dispatch_operation(filament_id, name, arguments) {
                Ok(output) => output.to_string(),
                Err(error) => format!("{error:?}"),
            },
            other => format!("unknown tool {other}"),
        };
        json!({"content": [{"type": "text", "text": text}], "isError": false})
    }

    fn dispatch_operation(
        &mut self,
        filament_id: FilamentId,
        operation: &str,
        mut payload: Value,
    ) -> Result<Value, crate::adapter::AdapterError> {
        // A filament_id argument is not a selector, and it must not change the
        // provider request or the hash.
        if let Some(object) = payload.as_object_mut() {
            object.remove("filament_id");
        }
        let last = self.log.last_step(filament_id).map_err(|error| {
            crate::adapter::AdapterError::ProviderMapping {
                adapter_id: "aws".into(),
                detail: error.to_string(),
            }
        })?;
        let step_id = StepId::new(last + 1).expect("step");
        let args = canonical_json(&payload.to_string()).map_err(|error| {
            crate::adapter::AdapterError::ProviderMapping {
                adapter_id: "aws".into(),
                detail: format!("{error:?}"),
            }
        })?;
        let urn = self.adapter.resource_urn(operation, &payload)?;
        let target = ActionTarget {
            adapter_id: "aws",
            operation,
            args: &args,
            resource_urn: &urn,
        };
        let token = idempotency_token(filament_id, step_id, &target);
        let hash = action_hash("mcp", &target);
        let dispatched = dispatch(
            &self.adapter,
            &mut self.log,
            crate::adapter::DispatchEnvelope::new("aws", operation, urn.clone(), payload),
            token.clone(),
            Some((
                StepInsert {
                    filament_id,
                    step_id,
                    credential_id: "mcp",
                    target: &target,
                    idempotency_token: &token,
                    action_hash: &hash,
                    policy_reason: None,
                    duplicate_of: None,
                },
                PolicyOutcome::Allowed,
            )),
        )?;
        let mut output = dispatched.output?;
        if let Some(object) = output.as_object_mut() {
            object.insert("filament_id".into(), json!(filament_id.to_string()));
            object.insert("step".into(), json!(step_id.get()));
        }
        Ok(output)
    }

    /// The filament this process minted at start, used when parcai names none.
    pub fn filament_id(&self) -> FilamentId {
        self.filament_id
    }

    /// Refuse later harness requests on this filament. Resources stay where they are.
    pub fn sever(&mut self, filament_id: FilamentId) -> Result<(), String> {
        self.log
            .record_sever(filament_id)
            .map_err(|error| error.to_string())
    }

    /// Operator unwind. The CLI reaches this through the socket.
    pub fn unwind(
        &mut self,
        filament_id: FilamentId,
        request: UnwindRequest,
    ) -> Result<UnwindReport, crate::adapter::AdapterError> {
        unwind_filament(&self.adapter, &mut self.log, filament_id, request)
    }

    /// Whether the step log has this filament.
    pub fn knows(&self, filament_id: FilamentId) -> bool {
        self.log.filament_exists(filament_id).unwrap_or(false)
    }
}

fn tool(name: &str, description: &str, schema: Value) -> Value {
    json!({"name": name, "description": description, "inputSchema": schema})
}

fn jsonrpc_error(id: Option<Value>, code: i32, message: &str) -> String {
    json!({"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": message}}).to_string()
}

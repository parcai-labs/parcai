//! Thin MCP host. One process is one filament. A tool name becomes `dispatch`
//! on the AWS adapter. The result names that filament and step. Arguments do not.

use serde_json::{json, Value};

use crate::adapter::ResourceAdapter;
use crate::adapters::aws::{AwsAdapter, AwsCloud, CREATE_DNS, PROVISION};
use crate::dispatch::dispatch;
use crate::hashing::{
    action_hash, canonical_json, idempotency_token, ActionTarget, FilamentId, StepId,
};
use crate::step_log::{PolicyOutcome, StepInsert, StepLog};
use crate::unwind::{unwind_filament, UnwindReport, UnwindRequest};

pub struct ToolHost<C: AwsCloud> {
    adapter: AwsAdapter<C>,
    log: StepLog,
    filament_id: FilamentId,
    next_step: u64,
    severed: bool,
}

impl<C: AwsCloud> ToolHost<C> {
    pub fn new(adapter: AwsAdapter<C>, log: StepLog) -> Self {
        let filament_id = FilamentId::new();
        log.ensure_filament(filament_id, "mcp", None, Some("mcp"))
            .expect("filament");
        Self {
            adapter,
            log,
            filament_id,
            next_step: 1,
            severed: false,
        }
    }

    /// One JSON-RPC message in, one response out. Notifications return nothing.
    pub fn handle(&mut self, line: &str) -> Option<String> {
        let request: Value = serde_json::from_str(line).ok()?;
        let id = request.get("id").cloned();
        id.as_ref()?;
        if self.severed {
            return Some(jsonrpc_error(id, -32001, "filament is severed"));
        }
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
            "tools/call" => self.call_tool(request.get("params").unwrap_or(&Value::Null)),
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

    fn call_tool(&mut self, params: &Value) -> Value {
        let name = params.get("name").and_then(|v| v.as_str()).unwrap_or("");
        let arguments = params
            .get("arguments")
            .cloned()
            .unwrap_or_else(|| json!({}));
        let text = match name {
            PROVISION | CREATE_DNS => match self.dispatch_operation(name, arguments) {
                Ok(output) => output.to_string(),
                Err(error) => format!("{error:?}"),
            },
            other => format!("unknown tool {other}"),
        };
        json!({"content": [{"type": "text", "text": text}], "isError": false})
    }

    fn dispatch_operation(
        &mut self,
        operation: &str,
        mut payload: Value,
    ) -> Result<Value, crate::adapter::AdapterError> {
        // The connection owns the filament. A filament_id argument is not a
        // selector, and it must not change the provider request or the hash.
        if let Some(object) = payload.as_object_mut() {
            object.remove("filament_id");
        }
        let step_id = StepId::new(self.next_step).expect("step");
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
        let token = idempotency_token(self.filament_id, step_id, &target);
        let hash = action_hash("mcp", &target);
        let dispatched = dispatch(
            &self.adapter,
            &mut self.log,
            crate::adapter::DispatchEnvelope::new("aws", operation, urn.clone(), payload),
            token.clone(),
            Some((
                StepInsert {
                    filament_id: self.filament_id,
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
        self.next_step += 1;
        let mut output = dispatched.output?;
        if let Some(object) = output.as_object_mut() {
            object.insert("filament_id".into(), json!(self.filament_id.to_string()));
            object.insert("step".into(), json!(step_id.get()));
        }
        Ok(output)
    }

    pub fn filament_id(&self) -> FilamentId {
        self.filament_id
    }

    /// Refuse later harness requests. Resources stay where they are.
    pub fn sever(&mut self) {
        self.severed = true;
    }

    /// Operator unwind. The CLI reaches this through the socket.
    pub fn unwind(
        &mut self,
        filament_id: FilamentId,
        request: UnwindRequest,
    ) -> Result<UnwindReport, crate::adapter::AdapterError> {
        unwind_filament(&self.adapter, &mut self.log, filament_id, request)
    }
}

fn tool(name: &str, description: &str, schema: Value) -> Value {
    json!({"name": name, "description": description, "inputSchema": schema})
}

fn jsonrpc_error(id: Option<Value>, code: i32, message: &str) -> String {
    json!({"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": message}}).to_string()
}

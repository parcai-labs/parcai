//! Demo process for the LangGraph time-travel scenario.
//!
//! One JSON object per line on stdin, one JSON object per line on stdout.
//! The tools are the three in the demo. Unwind is `parcai`, not a command here.

use std::cell::RefCell;
use std::io::{self, BufRead, Write};

use agent_runtime::{
    canonical_json, dispatch, ActionTarget, AdapterError, DispatchEnvelope, FilamentId, ParcaiDb,
    PendingCompensation, PolicyOutcome, ProbeOutcome, ProbeResult, ResourceAdapter, StepId,
    StepInsert, VerifiedEnvelope,
};
use serde_json::{json, Value};

struct World {
    ec2: Vec<Value>,
    dns: Vec<Value>,
    slack: Vec<String>,
    next_id: u64,
}

struct DemoAdapter {
    world: RefCell<World>,
}

impl DemoAdapter {
    fn new() -> Self {
        Self {
            world: RefCell::new(World {
                ec2: Vec::new(),
                dns: Vec::new(),
                slack: Vec::new(),
                next_id: 1,
            }),
        }
    }

    fn resources(&self) -> Value {
        let world = self.world.borrow();
        json!({
            "ok": true,
            "ec2": world.ec2,
            "dns": world.dns,
            "slack": world.slack,
        })
    }
}

impl ResourceAdapter for DemoAdapter {
    fn adapter_id(&self) -> &str {
        "demo"
    }

    fn resource_urn(&self, operation: &str, _args: &Value) -> Result<String, AdapterError> {
        Ok(format!("demo:{operation}"))
    }

    fn inject_idempotency_token(
        &self,
        _envelope: &mut VerifiedEnvelope,
    ) -> Result<(), AdapterError> {
        Ok(())
    }

    fn execute(&self, envelope: &VerifiedEnvelope) -> Result<Value, AdapterError> {
        let envelope = envelope.envelope();
        let mut world = self.world.borrow_mut();
        match envelope.operation.as_str() {
            "provision_aws_ec2" => {
                let n = world.next_id;
                world.next_id += 1;
                let id = format!("i-{n}");
                let instance_type = envelope.payload["instance_type"]
                    .as_str()
                    .unwrap_or("unknown")
                    .to_string();
                let private_ip = format!("10.0.0.{n}");
                world.ec2.push(json!({
                    "id": id,
                    "instance_type": instance_type,
                    "private_ip": private_ip,
                }));
                Ok(json!({"id": id, "instance_type": instance_type, "private_ip": private_ip}))
            }
            "create_dns_record" => {
                let id = format!("dns-{}", world.next_id);
                world.next_id += 1;
                let instance_id = envelope.payload["instance_id"]
                    .as_str()
                    .unwrap_or("")
                    .to_string();
                let private_ip = envelope.payload["private_ip"]
                    .as_str()
                    .unwrap_or("")
                    .to_string();
                world.dns.push(json!({
                    "id": id,
                    "instance_id": instance_id,
                    "value": private_ip,
                }));
                Ok(json!({"id": id, "instance_id": instance_id, "value": private_ip}))
            }
            "send_slack_notification" => {
                let text = envelope.payload["text"].as_str().unwrap_or("").to_string();
                world.slack.push(text);
                Ok(json!({"sent": true}))
            }
            "terminate_instances" => {
                let id = envelope.payload["id"].as_str().unwrap_or("");
                world.ec2.retain(|item| item["id"] != id);
                Ok(json!({"terminated": id}))
            }
            "delete_dns_record" => {
                let id = envelope.payload["id"].as_str().unwrap_or("");
                world.dns.retain(|item| item["id"] != id);
                Ok(json!({"deleted": id}))
            }
            other => Err(AdapterError::Execution {
                adapter_id: "demo".into(),
                detail: format!("unknown operation {other}"),
            }),
        }
    }

    fn verification_probe(&self, envelope: &DispatchEnvelope) -> ProbeResult {
        ProbeResult::new(ProbeOutcome::Absent, envelope.resource_ref.clone())
    }

    fn register_compensation(
        &self,
        envelope: &DispatchEnvelope,
    ) -> Result<PendingCompensation, AdapterError> {
        let inverse = match envelope.operation.as_str() {
            "provision_aws_ec2" => "terminate_instances",
            "create_dns_record" => "delete_dns_record",
            _ => {
                return Err(AdapterError::Irreversible {
                    adapter_id: "demo".into(),
                    operation: envelope.operation.clone(),
                })
            }
        };
        Ok(PendingCompensation {
            action_token: envelope.idempotency_token().unwrap_or_default().into(),
            adapter_id: "demo".into(),
            operation: envelope.operation.clone(),
            resource_ref: envelope.resource_ref.clone(),
            inverse_operation: inverse.into(),
            payload: json!({}),
        })
    }

    fn resolve_compensation(
        &self,
        pending: &PendingCompensation,
        outcome: &Value,
    ) -> Result<agent_runtime::CompensationHandle, AdapterError> {
        let id = outcome["id"]
            .as_str()
            .ok_or_else(|| AdapterError::CompensationUnresolved {
                adapter_id: "demo".into(),
                operation: pending.operation.clone(),
                detail: "provider response has no id".into(),
            })?;
        Ok(agent_runtime::CompensationHandle {
            handle_id: pending.action_token.clone(),
            adapter_id: pending.adapter_id.clone(),
            operation: pending.operation.clone(),
            resource_ref: pending.resource_ref.clone(),
            inverse_operation: pending.inverse_operation.clone(),
            payload: json!({"id": id}),
            idempotency_token: format!("undo-{}", pending.action_token),
        })
    }
}

struct Session {
    log: ParcaiDb,
    filament_id: FilamentId,
    next_step: u64,
    adapter: DemoAdapter,
}

impl Session {
    fn open() -> Self {
        let dir = std::env::temp_dir().join(format!("time-travel-{}", uuid_nonce()));
        std::fs::create_dir_all(&dir).expect("temp dir");
        let log = ParcaiDb::open(dir.join("steps.db")).expect("step log");
        let filament_id = FilamentId::new();
        log.ensure_filament(filament_id, "demo", None, Some("langgraph"))
            .expect("filament");
        Self {
            log,
            filament_id,
            next_step: 1,
            adapter: DemoAdapter::new(),
        }
    }

    fn call_tool(&mut self, operation: &str, payload: Value) -> Value {
        let step_id = StepId::new(self.next_step).expect("step");
        let token = format!("step-{}", self.next_step);
        let args = canonical_json(&payload.to_string()).expect("canonical args");
        let urn = format!("demo:{operation}");
        let target = ActionTarget {
            adapter_id: "demo",
            operation,
            args: &args,
            resource_urn: &urn,
        };
        let envelope = DispatchEnvelope::new("demo", operation, urn.clone(), payload);
        let dispatched = dispatch(
            &self.adapter,
            &mut self.log,
            envelope,
            token.clone(),
            Some((
                StepInsert {
                    filament_id: self.filament_id,
                    step_id,
                    credential_id: "demo",
                    target: &target,
                    idempotency_token: &token,
                    action_hash: &format!("hash-{operation}-{}", self.next_step),
                    policy_reason: None,
                    duplicate_of: None,
                },
                PolicyOutcome::Allowed,
            )),
        );
        match dispatched {
            Ok(dispatched) => match dispatched.output {
                Ok(output) => {
                    self.next_step += 1;
                    let mut body = json!({
                        "ok": true,
                        "step_id": step_id.get(),
                        "id": output["id"],
                    });
                    if let Some(private_ip) = output.get("private_ip") {
                        body["private_ip"] = private_ip.clone();
                    }
                    body
                }
                Err(error) => json!({"ok": false, "error": format!("{error:?}")}),
            },
            Err(error) => json!({"ok": false, "error": format!("{error:?}")}),
        }
    }
}

fn uuid_nonce() -> String {
    FilamentId::new().to_string()
}

fn reply(message: Value) {
    let mut out = io::stdout();
    writeln!(out, "{message}").ok();
    out.flush().ok();
}

fn main() {
    let mut session = Session::open();
    let stdin = io::stdin();
    for line in stdin.lock().lines() {
        let line = match line {
            Ok(line) => line,
            Err(error) => {
                reply(json!({"ok": false, "error": error.to_string()}));
                continue;
            }
        };
        if line.trim().is_empty() {
            continue;
        }
        let request: Value = match serde_json::from_str(&line) {
            Ok(value) => value,
            Err(error) => {
                reply(json!({"ok": false, "error": error.to_string()}));
                continue;
            }
        };
        match request["cmd"].as_str() {
            Some("provision_aws_ec2") => {
                let instance_type = request["instance_type"].as_str().unwrap_or("").to_string();
                reply(
                    session.call_tool("provision_aws_ec2", json!({"instance_type": instance_type})),
                );
            }
            Some("create_dns_record") => {
                let instance_id = request["instance_id"].as_str().unwrap_or("").to_string();
                reply(session.call_tool(
                    "create_dns_record",
                    json!({
                        "instance_id": instance_id,
                        "private_ip": request["private_ip"],
                    }),
                ));
            }
            Some("send_slack_notification") => {
                let text = request["text"].as_str().unwrap_or("").to_string();
                reply(session.call_tool("send_slack_notification", json!({"text": text})));
            }
            Some("unwind") => {
                reply(json!({
                    "ok": false,
                    "error": "unwind is parcai unwind <filament_id> <step>"
                }));
            }
            Some("resources") => reply(session.adapter.resources()),
            Some("shutdown") => break,
            Some(other) => reply(json!({"ok": false, "error": format!("unknown command {other}")})),
            None => reply(json!({"ok": false, "error": "missing cmd"})),
        }
    }
}

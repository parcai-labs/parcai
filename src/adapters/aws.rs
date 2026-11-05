//! AWS adapter for the time-travel demo: EC2 and Route 53.
//!
//! `register_compensation` runs before AWS replies, so the EC2 undo cannot
//! yet name an instance. `resolve_compensation` stores the instance id, or
//! the DNS name, type, and value. A Route 53 change id is not an undo key.

use serde_json::{json, Value};

use crate::adapter::{
    AdapterError, CompensationHandle, DispatchEnvelope, PendingCompensation, ProbeOutcome,
    ProbeResult, ResourceAdapter, VerifiedEnvelope,
};

pub const PROVISION: &str = "provision_aws_ec2";
pub const TERMINATE: &str = "terminate_instances";
pub const CREATE_DNS: &str = "create_dns_record";
pub const DELETE_DNS: &str = "delete_dns_record";

/// Region, AMI, and hosted zone. The model does not choose the account.
#[derive(Debug, Clone)]
pub struct AwsSettings {
    pub region: String,
    pub image_id: String,
    pub hosted_zone_id: String,
    pub subnet_id: Option<String>,
}

impl AwsSettings {
    /// Reads `AWS_REGION`, `AWS_AMI`, `AWS_HOSTED_ZONE_ID`, and optional `AWS_SUBNET_ID`.
    pub fn from_env() -> Result<Self, AdapterError> {
        Ok(Self {
            region: env_var("AWS_REGION")?,
            image_id: env_var("AWS_AMI")?,
            hosted_zone_id: env_var("AWS_HOSTED_ZONE_ID")?,
            subnet_id: std::env::var("AWS_SUBNET_ID")
                .ok()
                .filter(|s| !s.is_empty()),
        })
    }
}

/// An instance returned by RunInstances, including the address DNS will publish.
pub struct StartedInstance {
    pub id: String,
    pub private_ip: String,
}

/// The AWS calls this adapter makes. Tests supply a scripted implementation.
pub trait AwsCloud {
    fn run_instances(
        &self,
        instance_type: &str,
        image_id: &str,
        client_token: &str,
        subnet_id: Option<&str>,
    ) -> Result<StartedInstance, AdapterError>;

    fn terminate_instances(&self, instance_id: &str) -> Result<(), AdapterError>;

    fn instance_for_token(
        &self,
        client_token: &str,
    ) -> Result<Option<StartedInstance>, AdapterError>;

    fn upsert_record(
        &self,
        hosted_zone_id: &str,
        name: &str,
        record_type: &str,
        value: &str,
    ) -> Result<(), AdapterError>;

    fn delete_record(
        &self,
        hosted_zone_id: &str,
        name: &str,
        record_type: &str,
        value: &str,
    ) -> Result<(), AdapterError>;

    fn record_exists(
        &self,
        hosted_zone_id: &str,
        name: &str,
        record_type: &str,
    ) -> Result<bool, AdapterError>;
}

pub struct AwsAdapter<C> {
    settings: AwsSettings,
    cloud: C,
}

impl<C> AwsAdapter<C> {
    pub fn new(settings: AwsSettings, cloud: C) -> Self {
        Self { settings, cloud }
    }

    pub fn cloud(&self) -> &C {
        &self.cloud
    }
}

impl<C: AwsCloud> ResourceAdapter for AwsAdapter<C> {
    fn adapter_id(&self) -> &str {
        "aws"
    }

    fn resource_urn(&self, operation: &str, args: &Value) -> Result<String, AdapterError> {
        let region = &self.settings.region;
        match operation {
            PROVISION => Ok(format!("aws:{region}:ec2")),
            TERMINATE => {
                let id = required_str(args, "id", operation)?;
                Ok(format!("aws:{region}:ec2:instance/{id}"))
            }
            CREATE_DNS | DELETE_DNS => {
                let name = required_str(args, "name", operation)?;
                Ok(format!(
                    "aws:{region}:route53:{}:{name}",
                    self.settings.hosted_zone_id
                ))
            }
            other => Err(unresolvable(other, "unknown AWS operation")),
        }
    }

    fn inject_idempotency_token(
        &self,
        envelope: &mut VerifiedEnvelope,
    ) -> Result<(), AdapterError> {
        let token = envelope
            .envelope()
            .idempotency_token()
            .ok_or_else(|| AdapterError::MissingIdempotencyToken {
                adapter_id: "aws".into(),
                operation: envelope.envelope().operation.clone(),
            })?
            .to_string();
        let payload = envelope.payload_mut();
        if !payload.is_object() {
            return Err(AdapterError::ProviderMapping {
                adapter_id: "aws".into(),
                detail: "AWS payload must be an object".into(),
            });
        }
        payload["client_token"] = Value::String(token);
        Ok(())
    }

    fn execute(&self, envelope: &VerifiedEnvelope) -> Result<Value, AdapterError> {
        let envelope = envelope.envelope();
        let token = envelope.idempotency_token().unwrap_or("");
        match envelope.operation.as_str() {
            PROVISION => {
                let instance_type = required_str(&envelope.payload, "instance_type", PROVISION)?;
                let started = self.cloud.run_instances(
                    instance_type,
                    &self.settings.image_id,
                    token,
                    self.settings.subnet_id.as_deref(),
                )?;
                Ok(json!({
                    "id": started.id,
                    "instance_type": instance_type,
                    "private_ip": started.private_ip,
                }))
            }
            TERMINATE => {
                let id = required_str(&envelope.payload, "id", TERMINATE)?;
                self.cloud.terminate_instances(id)?;
                Ok(json!({"terminated": id}))
            }
            CREATE_DNS => {
                let name = required_str(&envelope.payload, "name", CREATE_DNS)?;
                let record_type = required_str(&envelope.payload, "type", CREATE_DNS)?;
                let value = required_str(&envelope.payload, "value", CREATE_DNS)?;
                self.cloud.upsert_record(
                    &self.settings.hosted_zone_id,
                    name,
                    record_type,
                    value,
                )?;
                Ok(json!({"id": name, "name": name, "type": record_type, "value": value}))
            }
            DELETE_DNS => {
                let name = required_str(&envelope.payload, "name", DELETE_DNS)?;
                let record_type = required_str(&envelope.payload, "type", DELETE_DNS)?;
                let value = required_str(&envelope.payload, "value", DELETE_DNS)?;
                self.cloud.delete_record(
                    &self.settings.hosted_zone_id,
                    name,
                    record_type,
                    value,
                )?;
                Ok(json!({"deleted": name}))
            }
            other => Err(AdapterError::Execution {
                adapter_id: "aws".into(),
                detail: format!("unknown operation {other}"),
            }),
        }
    }

    fn verification_probe(&self, envelope: &DispatchEnvelope) -> ProbeResult {
        let absent = ProbeResult::new(ProbeOutcome::Absent, envelope.resource_ref.clone());
        match envelope.operation.as_str() {
            PROVISION => {
                let token = envelope.idempotency_token().unwrap_or("");
                match self.cloud.instance_for_token(token) {
                    Ok(Some(started)) => ProbeResult {
                        outcome: ProbeOutcome::Applied,
                        resource_ref: envelope.resource_ref.clone(),
                        provider_state: json!({
                            "id": started.id,
                            "private_ip": started.private_ip,
                        }),
                        detail: String::new(),
                    },
                    Ok(None) => absent,
                    Err(error) => indeterminate(envelope, &format!("{error:?}")),
                }
            }
            CREATE_DNS => {
                let name = envelope
                    .payload
                    .get("name")
                    .and_then(|v| v.as_str())
                    .unwrap_or("");
                let record_type = envelope
                    .payload
                    .get("type")
                    .and_then(|v| v.as_str())
                    .unwrap_or("");
                let value = envelope
                    .payload
                    .get("value")
                    .and_then(|v| v.as_str())
                    .unwrap_or("");
                match self
                    .cloud
                    .record_exists(&self.settings.hosted_zone_id, name, record_type)
                {
                    Ok(true) => ProbeResult {
                        outcome: ProbeOutcome::Applied,
                        resource_ref: envelope.resource_ref.clone(),
                        provider_state: json!({"id": name, "name": name, "type": record_type, "value": value}),
                        detail: String::new(),
                    },
                    Ok(false) => absent,
                    Err(error) => indeterminate(envelope, &format!("{error:?}")),
                }
            }
            _ => absent,
        }
    }

    fn register_compensation(
        &self,
        envelope: &DispatchEnvelope,
    ) -> Result<PendingCompensation, AdapterError> {
        let inverse = match envelope.operation.as_str() {
            PROVISION => TERMINATE,
            CREATE_DNS => DELETE_DNS,
            _ => {
                return Err(AdapterError::Irreversible {
                    adapter_id: "aws".into(),
                    operation: envelope.operation.clone(),
                })
            }
        };
        Ok(PendingCompensation {
            action_token: envelope.idempotency_token().unwrap_or_default().into(),
            adapter_id: "aws".into(),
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
    ) -> Result<CompensationHandle, AdapterError> {
        let payload = match pending.operation.as_str() {
            PROVISION => {
                let id = field(outcome, "id")
                    .ok_or_else(|| unresolved(pending, "EC2 response has no instance id"))?;
                json!({"id": id})
            }
            CREATE_DNS => {
                let name = field(outcome, "name");
                let record_type = field(outcome, "type");
                let value = field(outcome, "value");
                match (name, record_type, value) {
                    (Some(name), Some(record_type), Some(value)) => {
                        json!({"name": name, "type": record_type, "value": value})
                    }
                    _ => {
                        return Err(unresolved(
                            pending,
                            "DNS response is missing name, type, or value",
                        ))
                    }
                }
            }
            _ => return Err(unresolved(pending, "operation has no resolvable undo")),
        };
        Ok(CompensationHandle {
            handle_id: pending.action_token.clone(),
            adapter_id: pending.adapter_id.clone(),
            operation: pending.operation.clone(),
            resource_ref: pending.resource_ref.clone(),
            inverse_operation: pending.inverse_operation.clone(),
            payload,
            idempotency_token: format!("undo-{}", pending.action_token),
        })
    }
}

fn field<'a>(value: &'a Value, name: &str) -> Option<&'a str> {
    value.get(name).and_then(|item| item.as_str())
}

fn unresolved(pending: &PendingCompensation, detail: &str) -> AdapterError {
    AdapterError::CompensationUnresolved {
        adapter_id: "aws".into(),
        operation: pending.operation.clone(),
        detail: detail.into(),
    }
}

fn required_str<'a>(
    args: &'a Value,
    field_name: &str,
    operation: &str,
) -> Result<&'a str, AdapterError> {
    args.get(field_name)
        .and_then(|value| value.as_str())
        .filter(|value| !value.is_empty())
        .ok_or_else(|| unresolvable(operation, &format!("missing {field_name}")))
}

fn unresolvable(operation: &str, detail: &str) -> AdapterError {
    AdapterError::UnresolvableTarget {
        adapter_id: "aws".into(),
        operation: operation.into(),
        detail: detail.into(),
    }
}

fn indeterminate(envelope: &DispatchEnvelope, detail: &str) -> ProbeResult {
    ProbeResult {
        outcome: ProbeOutcome::Indeterminate,
        resource_ref: envelope.resource_ref.clone(),
        provider_state: Value::Null,
        detail: detail.into(),
    }
}

fn env_var(name: &str) -> Result<String, AdapterError> {
    std::env::var(name).map_err(|_| AdapterError::Execution {
        adapter_id: "aws".into(),
        detail: format!("missing {name}"),
    })
}

/// Real EC2 and Route 53 calls. Construct this only for a sandbox account.
pub struct SdkCloud {
    runtime: tokio::runtime::Runtime,
    ec2: aws_sdk_ec2::Client,
    route53: aws_sdk_route53::Client,
}

impl SdkCloud {
    pub fn from_env() -> Result<Self, AdapterError> {
        let runtime = tokio::runtime::Runtime::new().map_err(|error| AdapterError::Execution {
            adapter_id: "aws".into(),
            detail: error.to_string(),
        })?;
        let config = runtime.block_on(aws_config::load_defaults(
            aws_config::BehaviorVersion::latest(),
        ));
        Ok(Self {
            ec2: aws_sdk_ec2::Client::new(&config),
            route53: aws_sdk_route53::Client::new(&config),
            runtime,
        })
    }

    fn change_record(
        &self,
        hosted_zone_id: &str,
        name: &str,
        record_type: &str,
        value: &str,
        delete: bool,
    ) -> Result<(), AdapterError> {
        let hosted_zone_id = hosted_zone_id.to_string();
        let name = name.to_string();
        let record_type = record_type.to_string();
        let value = value.to_string();
        self.runtime.block_on(async {
            let action = if delete {
                aws_sdk_route53::types::ChangeAction::Delete
            } else {
                aws_sdk_route53::types::ChangeAction::Upsert
            };
            let record = aws_sdk_route53::types::ResourceRecord::builder()
                .value(value)
                .build()
                .map_err(aws_err)?;
            let set = aws_sdk_route53::types::ResourceRecordSet::builder()
                .name(name)
                .r#type(aws_sdk_route53::types::RrType::from(record_type.as_str()))
                .ttl(60)
                .resource_records(record)
                .build()
                .map_err(aws_err)?;
            let change = aws_sdk_route53::types::Change::builder()
                .action(action)
                .resource_record_set(set)
                .build()
                .map_err(aws_err)?;
            let batch = aws_sdk_route53::types::ChangeBatch::builder()
                .changes(change)
                .build()
                .map_err(aws_err)?;
            self.route53
                .change_resource_record_sets()
                .hosted_zone_id(hosted_zone_id)
                .change_batch(batch)
                .send()
                .await
                .map_err(aws_err)?;
            Ok(())
        })
    }
}

impl AwsCloud for SdkCloud {
    fn run_instances(
        &self,
        instance_type: &str,
        image_id: &str,
        client_token: &str,
        subnet_id: Option<&str>,
    ) -> Result<StartedInstance, AdapterError> {
        let instance_type = instance_type.to_string();
        let image_id = image_id.to_string();
        let client_token = client_token.to_string();
        let subnet_id = subnet_id.map(str::to_string);
        self.runtime.block_on(async {
            let mut req = self
                .ec2
                .run_instances()
                .min_count(1)
                .max_count(1)
                .image_id(image_id)
                .instance_type(aws_sdk_ec2::types::InstanceType::from(
                    instance_type.as_str(),
                ))
                .client_token(client_token);
            if let Some(subnet_id) = subnet_id {
                req = req.subnet_id(subnet_id);
            }
            let output = req.send().await.map_err(aws_err)?;
            let instance = output
                .instances()
                .first()
                .ok_or_else(|| AdapterError::Execution {
                    adapter_id: "aws".into(),
                    detail: "RunInstances returned no instance".into(),
                })?;
            let id = instance
                .instance_id()
                .ok_or_else(|| AdapterError::Execution {
                    adapter_id: "aws".into(),
                    detail: "RunInstances returned no instance id".into(),
                })?
                .to_string();
            let private_ip = instance
                .private_ip_address()
                .ok_or_else(|| AdapterError::Execution {
                    adapter_id: "aws".into(),
                    detail: format!("{id} has no private IP"),
                })?
                .to_string();
            Ok(StartedInstance { id, private_ip })
        })
    }

    fn terminate_instances(&self, instance_id: &str) -> Result<(), AdapterError> {
        let instance_id = instance_id.to_string();
        self.runtime.block_on(async {
            self.ec2
                .terminate_instances()
                .instance_ids(instance_id)
                .send()
                .await
                .map_err(aws_err)?;
            Ok(())
        })
    }

    fn instance_for_token(
        &self,
        client_token: &str,
    ) -> Result<Option<StartedInstance>, AdapterError> {
        let client_token = client_token.to_string();
        self.runtime.block_on(async {
            let output = self
                .ec2
                .describe_instances()
                .filters(
                    aws_sdk_ec2::types::Filter::builder()
                        .name("client-token")
                        .values(client_token)
                        .build(),
                )
                .send()
                .await
                .map_err(aws_err)?;
            for reservation in output.reservations() {
                for instance in reservation.instances() {
                    let Some(id) = instance.instance_id() else {
                        continue;
                    };
                    let private_ip =
                        instance
                            .private_ip_address()
                            .ok_or_else(|| AdapterError::Execution {
                                adapter_id: "aws".into(),
                                detail: format!("{id} has no private IP"),
                            })?;
                    return Ok(Some(StartedInstance {
                        id: id.to_string(),
                        private_ip: private_ip.to_string(),
                    }));
                }
            }
            Ok(None)
        })
    }

    fn upsert_record(
        &self,
        hosted_zone_id: &str,
        name: &str,
        record_type: &str,
        value: &str,
    ) -> Result<(), AdapterError> {
        self.change_record(hosted_zone_id, name, record_type, value, false)
    }

    fn delete_record(
        &self,
        hosted_zone_id: &str,
        name: &str,
        record_type: &str,
        value: &str,
    ) -> Result<(), AdapterError> {
        self.change_record(hosted_zone_id, name, record_type, value, true)
    }

    fn record_exists(
        &self,
        hosted_zone_id: &str,
        name: &str,
        record_type: &str,
    ) -> Result<bool, AdapterError> {
        let hosted_zone_id = hosted_zone_id.to_string();
        let name = name.to_string();
        let record_type = record_type.to_string();
        self.runtime.block_on(async {
            let output = self
                .route53
                .list_resource_record_sets()
                .hosted_zone_id(hosted_zone_id)
                .start_record_name(&name)
                .start_record_type(aws_sdk_route53::types::RrType::from(record_type.as_str()))
                .max_items(1)
                .send()
                .await
                .map_err(aws_err)?;
            Ok(output.resource_record_sets().iter().any(|record| {
                record.name() == name.as_str() && record.r#type().as_str() == record_type.as_str()
            }))
        })
    }
}

fn aws_err(error: impl std::fmt::Display) -> AdapterError {
    AdapterError::Execution {
        adapter_id: "aws".into(),
        detail: error.to_string(),
    }
}

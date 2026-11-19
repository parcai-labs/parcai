//! Bundled provider spec for the self-hosted AWS API MCP Server's `call_aws`
//! tool (owner 2026-11-07). `call_aws` takes AWS CLI command strings, one or
//! a batch, so the spec classifies each command, not the tool.

use serde_json::Value;

/// What the spec knows about one `call_aws` request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CallClass {
    /// Every command only reads.
    Observe,
    /// One `aws ec2 run-instances` in one region. `--client-token` carries
    /// the idempotency token; the inverse is `terminate-instances`.
    RunInstances,
    /// One `aws route53 change-resource-record-sets` in one hosted zone whose
    /// inline JSON batch holds only `CREATE` changes. Route 53 rejects a
    /// `CREATE` of a record that exists, so the inverse `DELETE` of the same
    /// record sets removes only what this call made. No token slot.
    CreateRecords,
    /// Anything else, including batches and `--region *` with a write.
    Pivot,
}

/// Classify the `arguments` of a `call_aws` tool call.
pub fn classify(arguments: &Value) -> CallClass {
    let commands: Vec<&str> = match arguments.get("cli_command") {
        Some(Value::String(command)) => vec![command],
        Some(Value::Array(commands)) => match commands.iter().map(Value::as_str).collect() {
            Some(commands) => commands,
            None => return CallClass::Pivot,
        },
        _ => return CallClass::Pivot,
    };
    let Some(parsed) = commands
        .iter()
        .map(|command| Command::parse(command))
        .collect::<Option<Vec<_>>>()
    else {
        return CallClass::Pivot;
    };
    if parsed.iter().all(Command::reads) {
        return CallClass::Observe;
    }
    match parsed.as_slice() {
        [command]
            if command.service == "ec2"
                && command.operation == "run-instances"
                && !command.every_region()
                && command.volumes_end_with_instance() =>
        {
            CallClass::RunInstances
        }
        [command]
            if command.service == "route53"
                && command.operation == "change-resource-record-sets"
                && !command.every_region()
                && command.deleted_records().is_some() =>
        {
            CallClass::CreateRecords
        }
        _ => CallClass::Pivot,
    }
}

/// `arguments` with the runtime's `--client-token`, replacing any the agent set.
/// `arguments` must classify as [`CallClass::RunInstances`].
pub fn stamp_client_token(arguments: &Value, token: &str) -> Value {
    let mut words = single(arguments).words;
    let mut kept = Vec::with_capacity(words.len() + 2);
    let mut drained = words.drain(..);
    while let Some(word) = drained.next() {
        if word == "--client-token" {
            drained.next();
        } else if !word.starts_with("--client-token=") {
            kept.push(word);
        }
    }
    kept.extend(["--client-token".to_string(), token.to_string()]);
    cli_command(&kept)
}

/// The `call_aws` arguments that find what a run-instances with `token` started.
pub fn probe_arguments(arguments: &Value, token: &str) -> Value {
    let mut words = words(&[
        "aws",
        "ec2",
        "describe-instances",
        "--filters",
        &format!("Name=client-token,Values={token}"),
    ]);
    words.extend(single(arguments).region_words());
    cli_command(&words)
}

/// One record set inside a Route 53 `DELETE` batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DnsRecord {
    pub name: String,
    pub record_type: String,
    pub ttl: String,
    pub value: String,
}

/// Record sets a `change-resource-record-sets` DELETE would remove.
/// `None` when the arguments are not that command.
pub fn deleted_dns_records(arguments: &Value) -> Option<Vec<DnsRecord>> {
    let command = arguments.get("cli_command").and_then(Value::as_str)?;
    let parsed = Command::parse(command)?;
    if parsed.service != "route53" || parsed.operation != "change-resource-record-sets" {
        return None;
    }
    let [batch] = parsed.values("--change-batch").try_into().ok()?;
    let batch: Value = serde_json::from_str(&batch).ok()?;
    let changes = batch.get("Changes")?.as_array()?;
    let records = changes
        .iter()
        .filter_map(|change| {
            if change.get("Action").and_then(Value::as_str) != Some("DELETE") {
                return None;
            }
            let set = change.get("ResourceRecordSet")?;
            let name = set.get("Name").and_then(Value::as_str)?.to_string();
            let record_type = set.get("Type").and_then(Value::as_str)?.to_string();
            let ttl = match set.get("TTL") {
                Some(Value::Number(number)) => number.to_string(),
                Some(Value::String(text)) => text.clone(),
                _ => String::new(),
            };
            let value = set
                .get("ResourceRecords")
                .and_then(Value::as_array)
                .map(|records| {
                    records
                        .iter()
                        .filter_map(|record| record.get("Value").and_then(Value::as_str))
                        .collect::<Vec<_>>()
                        .join(", ")
                })
                .filter(|value| !value.is_empty())
                .or_else(|| {
                    set.pointer("/AliasTarget/DNSName")
                        .and_then(Value::as_str)
                        .map(str::to_string)
                })?;
            Some(DnsRecord {
                name,
                record_type,
                ttl,
                value,
            })
        })
        .collect::<Vec<_>>();
    if records.is_empty() {
        None
    } else {
        Some(records)
    }
}

/// The `call_aws` arguments that undo an invertible call. For run-instances,
/// terminate the instances in `response`, the API JSON of run-instances or of
/// the probe; `None` if it names none. For a Route 53 `CREATE` batch, delete
/// the same record sets; `response` is not needed.
pub fn inverse_arguments(arguments: &Value, response: &Value) -> Option<Value> {
    let command = single(arguments);
    if command.service == "route53" {
        return command.deleted_records();
    }
    let started = response.get("Instances").into_iter().chain(
        response
            .get("Reservations")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(|reservation| reservation.get("Instances")),
    );
    let ids: Vec<String> = started
        .filter_map(Value::as_array)
        .flatten()
        .filter_map(|instance| instance.get("InstanceId")?.as_str().map(str::to_string))
        .collect();
    if ids.is_empty() {
        return None;
    }
    let mut words = words(&["aws", "ec2", "terminate-instances", "--instance-ids"]);
    words.extend(ids);
    words.extend(command.region_words());
    Some(cli_command(&words))
}

fn single(arguments: &Value) -> Command {
    let command = match arguments.get("cli_command") {
        Some(Value::Array(commands)) => commands.first(),
        other => other,
    };
    command
        .and_then(Value::as_str)
        .and_then(Command::parse)
        .expect("a call classified as invertible")
}

fn words(words: &[&str]) -> Vec<String> {
    words.iter().map(|word| word.to_string()).collect()
}

fn cli_command(words: &[String]) -> Value {
    let quoted: Vec<String> = words.iter().map(|word| quote(word)).collect();
    serde_json::json!({ "cli_command": quoted.join(" ") })
}

fn quote(word: &str) -> String {
    let plain = !word.is_empty()
        && word
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "_-./:=,@+%".contains(c));
    if plain {
        word.to_string()
    } else {
        format!("'{}'", word.replace('\'', r"'\''"))
    }
}

/// One `aws <service> <operation> ...` command.
struct Command {
    service: String,
    operation: String,
    words: Vec<String>,
}

impl Command {
    fn parse(command: &str) -> Option<Self> {
        let words = split_words(command)?;
        match words.as_slice() {
            [aws, service, operation, ..] if aws == "aws" && !operation.starts_with('-') => {
                Some(Self {
                    service: service.clone(),
                    operation: operation.clone(),
                    words,
                })
            }
            _ => None,
        }
    }

    fn reads(&self) -> bool {
        ["describe-", "list-", "get-"]
            .iter()
            .any(|prefix| self.operation.starts_with(prefix))
    }

    /// Every `--block-device-mappings` value is inline JSON and each EBS
    /// volume in it says `DeleteOnTermination: true`, so terminate-instances
    /// removes it too. Volumes the AMI itself maps are not visible here.
    fn volumes_end_with_instance(&self) -> bool {
        self.values("--block-device-mappings").iter().all(|value| {
            let Ok(Value::Array(mappings)) = serde_json::from_str::<Value>(value) else {
                return false;
            };
            mappings.iter().all(|mapping| match mapping.get("Ebs") {
                None => true,
                Some(ebs) => ebs.get("DeleteOnTermination") == Some(&Value::Bool(true)),
            })
        })
    }

    /// The change-resource-record-sets that deletes every record set this
    /// call creates. `None` unless there is exactly one hosted zone and one
    /// inline JSON batch whose changes are all `CREATE`, at least one.
    fn deleted_records(&self) -> Option<Value> {
        let [zone] = self.values("--hosted-zone-id").try_into().ok()?;
        let [batch] = self.values("--change-batch").try_into().ok()?;
        let batch: Value = serde_json::from_str(&batch).ok()?;
        let changes = batch.get("Changes")?.as_array()?;
        if zone.is_empty() || changes.is_empty() {
            return None;
        }
        let deletes = changes
            .iter()
            .map(|change| match change.get("Action") {
                Some(Value::String(action)) if action == "CREATE" => Some(serde_json::json!({
                    "Action": "DELETE",
                    "ResourceRecordSet": change.get("ResourceRecordSet")?,
                })),
                _ => None,
            })
            .collect::<Option<Vec<_>>>()?;
        let batch = serde_json::json!({ "Changes": deletes }).to_string();
        let mut words = words(&[
            "aws",
            "route53",
            "change-resource-record-sets",
            "--hosted-zone-id",
            &zone,
            "--change-batch",
            &batch,
        ]);
        words.extend(self.region_words());
        Some(cli_command(&words))
    }

    /// Every value given for `flag`, as `flag value` or `flag=value`.
    fn values(&self, flag: &str) -> Vec<String> {
        let equals = format!("{flag}=");
        self.words
            .iter()
            .enumerate()
            .filter_map(|(i, word)| match word.strip_prefix(&equals) {
                Some(value) => Some(value.to_string()),
                None if word == flag => Some(self.words.get(i + 1).cloned().unwrap_or_default()),
                None => None,
            })
            .collect()
    }

    /// `--region <name>` as given, or nothing for the server's default region.
    fn region_words(&self) -> Vec<String> {
        let region = self.words.iter().enumerate().find_map(|(i, word)| {
            match word.strip_prefix("--region=") {
                Some(region) => Some(region.to_string()),
                None if word == "--region" => self.words.get(i + 1).cloned(),
                None => None,
            }
        });
        region
            .map(|region| vec!["--region".to_string(), region])
            .unwrap_or_default()
    }

    /// `--region *`: the server runs the command once per enabled region.
    fn every_region(&self) -> bool {
        self.words
            .windows(2)
            .any(|pair| pair[0] == "--region" && pair[1] == "*")
            || self.words.iter().any(|word| word == "--region=*")
    }
}

/// Split like a POSIX shell without expansion. `None` for an unterminated quote.
fn split_words(command: &str) -> Option<Vec<String>> {
    let mut words = Vec::new();
    let mut word: Option<String> = None;
    let mut chars = command.chars();
    while let Some(c) = chars.next() {
        match c {
            c if c.is_whitespace() => words.extend(word.take()),
            '\'' => {
                let current = word.get_or_insert_with(String::new);
                loop {
                    match chars.next()? {
                        '\'' => break,
                        c => current.push(c),
                    }
                }
            }
            '"' => {
                let current = word.get_or_insert_with(String::new);
                loop {
                    match chars.next()? {
                        '"' => break,
                        '\\' => current.push(chars.next()?),
                        c => current.push(c),
                    }
                }
            }
            '\\' => word.get_or_insert_with(String::new).push(chars.next()?),
            c => word.get_or_insert_with(String::new).push(c),
        }
    }
    words.extend(word);
    Some(words)
}

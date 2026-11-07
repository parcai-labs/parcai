//! The MCP host maps tool names onto dispatch. No AWS account is contacted.

use std::cell::RefCell;
use std::rc::Rc;

use agent_runtime::adapters::aws::{AwsAdapter, AwsCloud, AwsSettings, StartedInstance};
use agent_runtime::mcp::ToolHost;
use agent_runtime::{AdapterError, ParcaiDb};

#[derive(Default)]
struct State {
    instances: RefCell<Vec<String>>,
    records: RefCell<Vec<String>>,
}

#[derive(Clone)]
struct Scripted {
    state: Rc<State>,
}

impl AwsCloud for Scripted {
    fn run_instances(
        &self,
        _instance_type: &str,
        _image_id: &str,
        _client_token: &str,
        _subnet_id: Option<&str>,
    ) -> Result<StartedInstance, AdapterError> {
        let n = self.state.instances.borrow().len() + 1;
        let id = format!("i-{n}");
        self.state.instances.borrow_mut().push(id.clone());
        Ok(StartedInstance {
            id,
            private_ip: format!("10.0.0.{n}"),
        })
    }

    fn terminate_instances(&self, instance_id: &str) -> Result<(), AdapterError> {
        self.state
            .instances
            .borrow_mut()
            .retain(|id| id != instance_id);
        Ok(())
    }

    fn instance_for_token(
        &self,
        _client_token: &str,
    ) -> Result<Option<StartedInstance>, AdapterError> {
        Ok(None)
    }

    fn upsert_record(
        &self,
        _hosted_zone_id: &str,
        name: &str,
        _record_type: &str,
        _value: &str,
    ) -> Result<(), AdapterError> {
        self.state.records.borrow_mut().push(name.into());
        Ok(())
    }

    fn delete_record(
        &self,
        _hosted_zone_id: &str,
        name: &str,
        _record_type: &str,
        _value: &str,
    ) -> Result<(), AdapterError> {
        self.state.records.borrow_mut().retain(|item| item != name);
        Ok(())
    }

    fn record_exists(
        &self,
        _hosted_zone_id: &str,
        name: &str,
        _record_type: &str,
    ) -> Result<bool, AdapterError> {
        Ok(self.state.records.borrow().iter().any(|item| item == name))
    }
}

#[test]
fn tools_call_does_not_offer_a_rewind_tool() {
    // Rewind is an operator command, not a tool the graph calls. Setup: the
    // host lists its tools after provision and DNS have run. Success: the
    // list has no rewind tool, and the instance and DNS record are still there.
    let dir = std::env::temp_dir().join(format!("mcp-host-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&dir).unwrap();
    let scripted = Scripted {
        state: Rc::new(State::default()),
    };
    let adapter = AwsAdapter::new(
        AwsSettings {
            region: "us-east-1".into(),
            image_id: "ami-test".into(),
            hosted_zone_id: "ZTEST".into(),
            subnet_id: None,
        },
        scripted.clone(),
    );
    let mut host = ToolHost::new(adapter, ParcaiDb::open(dir.join("steps.db")).unwrap());
    let listed = host
        .handle(r#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#)
        .unwrap();
    assert!(listed.contains("provision_aws_ec2"));
    assert!(!listed.contains("system_rewind_step"));
    host.handle(
        r#"{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"provision_aws_ec2","arguments":{"instance_type":"t3.micro"}}}"#,
    )
    .unwrap();
    host.handle(
        r#"{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"create_dns_record","arguments":{"name":"app.example.com","type":"A","value":"1.2.3.4"}}}"#,
    )
    .unwrap();
    let refused = host
        .handle(
            r#"{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"system_rewind_step","arguments":{"keep_through_step":0}}}"#,
        )
        .unwrap();
    assert!(refused.contains("unknown tool"));
    assert_eq!(scripted.state.instances.borrow().len(), 1);
    assert_eq!(scripted.state.records.borrow().len(), 1);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_start_with_no_calls_leaves_no_filament() {
    // Behind parcai every call names its filament, so the host's own default
    // filament must not be created until a call actually needs it. Setup: start
    // the host and list tools, then make one call without parcai metadata.
    // Success: nothing is registered and no filament file exists before that
    // call; after it, there is exactly one filament with its file.
    let dir = std::env::temp_dir().join(format!("mcp-lazy-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("steps.db");
    let adapter = AwsAdapter::new(
        AwsSettings {
            region: "us-east-1".into(),
            image_id: "ami-test".into(),
            hosted_zone_id: "ZTEST".into(),
            subnet_id: None,
        },
        Scripted {
            state: Rc::new(State::default()),
        },
    );
    let mut host = ToolHost::new(adapter, ParcaiDb::open(&db_path).unwrap());
    host.handle(r#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#)
        .unwrap();
    let reader = ParcaiDb::open_readonly(&db_path).unwrap();
    assert!(reader.list_filaments().unwrap().is_empty());
    assert!(!dir.join("filaments").exists());

    host.handle(
        r#"{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"provision_aws_ec2","arguments":{"instance_type":"t3.micro"}}}"#,
    )
    .unwrap();
    let listed = reader.list_filaments().unwrap();
    assert_eq!(listed.len(), 1);
    let only = agent_runtime::hashing::FilamentId::parse(&listed[0].filament_id).unwrap();
    assert!(agent_runtime::db::filament_file(&db_path, only).exists());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn sever_refuses_later_tool_calls_and_leaves_resources() {
    // Sever ends tool access for this filament. Setup: one instance, then sever.
    // Success: a second provision is refused and the instance is still there.
    let dir = std::env::temp_dir().join(format!("mcp-sever-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&dir).unwrap();
    let scripted = Scripted {
        state: Rc::new(State::default()),
    };
    let adapter = AwsAdapter::new(
        AwsSettings {
            region: "us-east-1".into(),
            image_id: "ami-test".into(),
            hosted_zone_id: "ZTEST".into(),
            subnet_id: None,
        },
        scripted.clone(),
    );
    let mut host = ToolHost::new(adapter, ParcaiDb::open(dir.join("steps.db")).unwrap());
    host.handle(
        r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"provision_aws_ec2","arguments":{"instance_type":"t3.micro"}}}"#,
    )
    .unwrap();
    host.sever(host.filament_id()).unwrap();
    let refused = host
        .handle(
            r#"{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"provision_aws_ec2","arguments":{"instance_type":"t3.large"}}}"#,
        )
        .unwrap();
    assert!(refused.contains("severed"));
    assert_eq!(scripted.state.instances.borrow().len(), 1);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn parcai_chooses_the_filament_and_steps_count_per_filament() {
    // Parcai picks the filament per request and passes it in `_meta` (owner
    // 2026-11-06). A label such as a LangGraph thread_id maps to a
    // runtime-minted UUIDv7 and never becomes the id. Setup: two anonymous
    // calls, two calls labeled "deploy-1", one call naming that filament's id,
    // one call naming an id the runtime never issued, then sever the anonymous
    // filament. Success: each filament counts steps from 1, the label resolves
    // to the same runtime id both times, an unknown id is refused, and sever
    // refuses only the filament it names.
    let dir = std::env::temp_dir().join(format!("mcp-scope-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("steps.db");
    let scripted = Scripted {
        state: Rc::new(State::default()),
    };
    let mut host = ToolHost::new(
        AwsAdapter::new(
            AwsSettings {
                region: "us-east-1".into(),
                image_id: "ami-test".into(),
                hosted_zone_id: "ZTEST".into(),
                subnet_id: None,
            },
            scripted.clone(),
        ),
        ParcaiDb::open(&db).unwrap(),
    );
    let anonymous = uuid::Uuid::now_v7().to_string();
    let anon_meta = serde_json::json!({"parcai/filament_id": anonymous});
    let label_meta = serde_json::json!({"parcai/filament": "deploy-1"});

    let a1 = scoped_provision(&mut host, "t3.micro", &anon_meta);
    let a2 = scoped_provision(&mut host, "t3.small", &anon_meta);
    assert_eq!(a1["filament_id"], anonymous.as_str());
    assert_eq!(
        (a1["step"].clone(), a2["step"].clone()),
        (1.into(), 2.into())
    );

    let l1 = scoped_provision(&mut host, "t3.micro", &label_meta);
    let l2 = scoped_provision(&mut host, "t3.micro", &label_meta);
    let labeled = l1["filament_id"].as_str().unwrap().to_string();
    assert_ne!(labeled, "deploy-1");
    assert_eq!(l2["filament_id"], labeled.as_str());
    assert_eq!(
        (l1["step"].clone(), l2["step"].clone()),
        (1.into(), 2.into())
    );

    let by_id = scoped_provision(
        &mut host,
        "t3.micro",
        &serde_json::json!({"parcai/filament": labeled}),
    );
    assert_eq!(by_id["step"], 3);

    let unknown = scoped_call(
        &mut host,
        "t3.micro",
        &serde_json::json!({"parcai/filament": uuid::Uuid::now_v7().to_string()}),
    );
    assert!(unknown.contains("unknown filament"));

    host.sever(agent_runtime::hashing::FilamentId::parse(&anonymous).unwrap())
        .unwrap();
    assert!(scoped_call(&mut host, "t3.large", &anon_meta).contains("severed"));
    assert_eq!(
        scoped_provision(&mut host, "t3.large", &label_meta)["step"],
        4
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_sever_survives_a_restart_and_a_severed_label_stays_blocked() {
    // Sever is recorded in the runtime database, so restarting parcai does not
    // reopen a severed filament (owner 2026-11-06). A label always maps back
    // to its first filament, so a severed label stays blocked. Setup: one call
    // labeled "deploy-1", sever that filament, then a new host on the same
    // file. Success: "deploy-1" is refused with a hint to use a new
    // X-Parcai-Filament value, "deploy-2" still runs, and no instance was
    // started for the refused call.
    let dir = std::env::temp_dir().join(format!("mcp-durable-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("parcai.db");
    let scripted = Scripted {
        state: Rc::new(State::default()),
    };
    let host_of = || {
        ToolHost::new(
            AwsAdapter::new(
                AwsSettings {
                    region: "us-east-1".into(),
                    image_id: "ami-test".into(),
                    hosted_zone_id: "ZTEST".into(),
                    subnet_id: None,
                },
                scripted.clone(),
            ),
            ParcaiDb::open(&db).unwrap(),
        )
    };
    let deploy_1 = serde_json::json!({"parcai/filament": "deploy-1"});

    let mut before = host_of();
    let first = scoped_provision(&mut before, "t3.micro", &deploy_1);
    let filament =
        agent_runtime::hashing::FilamentId::parse(first["filament_id"].as_str().unwrap()).unwrap();
    before.sever(filament).unwrap();
    drop(before);

    let mut after = host_of();
    let refused: serde_json::Value =
        serde_json::from_str(&scoped_call(&mut after, "t3.large", &deploy_1)).unwrap();
    assert_eq!(refused["error"]["code"], -32001);
    let message = refused["error"]["message"].as_str().unwrap();
    assert!(message.contains("severed"));
    assert!(message.contains("new X-Parcai-Filament"));
    assert_eq!(scripted.state.instances.borrow().len(), 1);

    let other = scoped_provision(
        &mut after,
        "t3.large",
        &serde_json::json!({"parcai/filament": "deploy-2"}),
    );
    assert_eq!(other["step"], 1);
    std::fs::remove_dir_all(dir).unwrap();
}

fn scoped_call(
    host: &mut ToolHost<Scripted>,
    instance_type: &str,
    meta: &serde_json::Value,
) -> String {
    host.handle(
        &serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "provision_aws_ec2",
                "arguments": {"instance_type": instance_type},
                "_meta": meta
            }
        })
        .to_string(),
    )
    .unwrap()
}

fn scoped_provision(
    host: &mut ToolHost<Scripted>,
    instance_type: &str,
    meta: &serde_json::Value,
) -> serde_json::Value {
    tool_json(&scoped_call(host, instance_type, meta))
}

fn tool_json(response: &str) -> serde_json::Value {
    let envelope: serde_json::Value = serde_json::from_str(response).unwrap();
    let text = envelope["result"]["content"][0]["text"].as_str().unwrap();
    serde_json::from_str(text).unwrap()
}

fn provision(
    host: &mut ToolHost<Scripted>,
    instance_type: &str,
    extra: serde_json::Value,
) -> serde_json::Value {
    let mut arguments = serde_json::json!({"instance_type": instance_type});
    if let (Some(target), Some(extra)) = (arguments.as_object_mut(), extra.as_object()) {
        for (key, value) in extra {
            target.insert(key.clone(), value.clone());
        }
    }
    let response = host
        .handle(
            &serde_json::json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {"name": "provision_aws_ec2", "arguments": arguments}
            })
            .to_string(),
        )
        .unwrap();
    tool_json(&response)
}

#[test]
fn one_server_process_is_one_run_and_each_result_names_it() {
    // The connection owns the run. Two tool calls on one host share the id
    // minted at startup, and each result says which run and step it was.
    // A second host on the same step log is a second run.
    let dir = std::env::temp_dir().join(format!("mcp-runs-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("steps.db");
    let host_of = || {
        ToolHost::new(
            AwsAdapter::new(
                AwsSettings {
                    region: "us-east-1".into(),
                    image_id: "ami-test".into(),
                    hosted_zone_id: "ZTEST".into(),
                    subnet_id: None,
                },
                Scripted {
                    state: Rc::new(State::default()),
                },
            ),
            ParcaiDb::open(&db).unwrap(),
        )
    };
    let mut first = host_of();
    let step1 = provision(&mut first, "t3.micro", serde_json::json!({}));
    let step2 = provision(
        &mut first,
        "t3.large",
        serde_json::json!({"filament_id": "invented-by-the-model"}),
    );
    assert_eq!(step1["filament_id"], step2["filament_id"]);
    assert_eq!(step1["step"], 1);
    assert_eq!(step2["step"], 2);

    let mut second = host_of();
    let other = provision(&mut second, "t3.micro", serde_json::json!({}));
    assert_ne!(other["filament_id"], step1["filament_id"]);

    let runs = ParcaiDb::open(&db).unwrap().list_filaments().unwrap();
    assert_eq!(runs.len(), 2);
    std::fs::remove_dir_all(dir).unwrap();
}

//! The bundled AWS spec reads `call_aws` command strings (owner 2026-11-07).
//! No AWS account or MCP server is contacted.

use parcai::adapters::aws_cli::{
    classify, inverse_arguments, probe_arguments, stamp_client_token, CallClass,
};
use serde_json::json;

#[test]
fn call_aws_commands_are_classified_one_by_one_and_unknown_writes_are_pivots() {
    // Locked invariant (proxy model): a tool with no mapped inverse is a
    // Pivot, so sever still works and unwind halts there. Setup: call_aws
    // arguments as a harness would send them, single and batched. Success:
    // reads are Observe; one run-instances in one region is the invertible
    // RunInstances; any other write, a batch holding a write, a write across
    // every region, or a malformed request is a Pivot.
    let cases = [
        (
            json!({"cli_command": "aws ec2 describe-instances --region us-east-1"}),
            CallClass::Observe,
        ),
        (
            json!({"cli_command": ["aws ec2 describe-instances", "aws s3api list-buckets"]}),
            CallClass::Observe,
        ),
        (
            json!({"cli_command": "aws ec2 describe-instances --region *"}),
            CallClass::Observe,
        ),
        (
            json!({"cli_command": "aws ec2 describe-instances --filters 'Name=tag:Name,Values=web 1'"}),
            CallClass::Observe,
        ),
        (
            json!({"cli_command": "aws ec2 run-instances --image-id ami-1 --instance-type t3.micro --count 1"}),
            CallClass::RunInstances,
        ),
        (
            json!({"cli_command": ["aws ec2 run-instances --image-id ami-1", "aws ec2 describe-instances"]}),
            CallClass::Pivot,
        ),
        (
            json!({"cli_command": "aws ec2 run-instances --image-id ami-1 --region *"}),
            CallClass::Pivot,
        ),
        (
            json!({"cli_command": "aws ec2 terminate-instances --instance-ids i-1"}),
            CallClass::Pivot,
        ),
        (
            json!({"cli_command": "aws s3 rm s3://bucket --recursive"}),
            CallClass::Pivot,
        ),
        (
            json!({"cli_command": "aws ec2 describe-instances 'unterminated"}),
            CallClass::Pivot,
        ),
        (json!({"cli_command": "ls"}), CallClass::Pivot),
        (json!({}), CallClass::Pivot),
    ];
    for (arguments, expected) in cases {
        assert_eq!(classify(&arguments), expected, "{arguments}");
    }
}

#[test]
fn a_run_instances_that_would_leave_volumes_behind_is_a_pivot() {
    // Owner 2026-11-07 (MVP): if the arguments prevent a clean 1:1 rollback,
    // that invocation is a Pivot, never a half-done delete that leaves billed
    // volumes. Setup: run-instances with block device mappings in each form an
    // agent might send. Success: only JSON mappings whose every EBS volume says
    // DeleteOnTermination true (or that add no EBS volume) stay RunInstances;
    // an explicit false, an unstated value, the CLI shorthand form, a file://
    // reference, or unreadable JSON is a Pivot.
    let run = |mappings: &str| {
        classify(
            &json!({"cli_command": format!("aws ec2 run-instances --image-id ami-1 --block-device-mappings '{mappings}'")}),
        )
    };
    assert_eq!(
        run(
            r#"[{"DeviceName":"/dev/sdh","Ebs":{"VolumeSize":100,"DeleteOnTermination":true}},{"DeviceName":"/dev/sdc","VirtualName":"ephemeral0"}]"#
        ),
        CallClass::RunInstances
    );
    for pivot in [
        r#"[{"DeviceName":"/dev/sdh","Ebs":{"VolumeSize":100,"DeleteOnTermination":false}}]"#,
        r#"[{"DeviceName":"/dev/sdh","Ebs":{"VolumeSize":100}}]"#,
        "DeviceName=/dev/sdh,Ebs={VolumeSize=100,DeleteOnTermination=true}",
        "file://mappings.json",
        "[{not json",
    ] {
        assert_eq!(run(pivot), CallClass::Pivot, "{pivot}");
    }
    assert_eq!(
        classify(
            &json!({"cli_command": "aws ec2 run-instances --image-id ami-1 --block-device-mappings=[]"})
        ),
        CallClass::RunInstances
    );
}

#[test]
fn run_instances_carries_the_runtime_token_and_maps_to_its_probe_and_inverse() {
    // Locked invariants: the runtime derives the idempotency token and sends
    // it where the spec names a slot (`--client-token` for run-instances); a
    // lost response is resolved by probing for that token; compensation is
    // the mapped inverse. Setup: a run-instances in us-west-2 whose agent
    // tried to pick its own token, and the API JSON of run-instances and of
    // the probe. Success: the agent's token is replaced by the runtime's
    // (quoted words survive); the probe is describe-instances filtered by that
    // token in the same region; both responses map to one terminate-instances
    // of exactly the started instances in that region; a response with no
    // instances has no inverse.
    let call = json!({"cli_command": "aws ec2 run-instances --image-id ami-1 --client-token agent-picked --tag-specifications 'ResourceType=instance,Tags=[{Key=Name,Value=web 1}]' --region us-west-2"});

    let stamped = stamp_client_token(&call, "tok123");
    assert_eq!(
        stamped,
        json!({"cli_command": "aws ec2 run-instances --image-id ami-1 --tag-specifications 'ResourceType=instance,Tags=[{Key=Name,Value=web 1}]' --region us-west-2 --client-token tok123"})
    );
    let equals_form = json!({"cli_command": "aws ec2 run-instances --client-token=agent-picked"});
    assert_eq!(
        stamp_client_token(&equals_form, "tok123"),
        json!({"cli_command": "aws ec2 run-instances --client-token tok123"})
    );

    assert_eq!(
        probe_arguments(&call, "tok123"),
        json!({"cli_command": "aws ec2 describe-instances --filters Name=client-token,Values=tok123 --region us-west-2"})
    );

    let terminate = json!({"cli_command": "aws ec2 terminate-instances --instance-ids i-1 i-2 --region us-west-2"});
    let executed = json!({"Instances": [{"InstanceId": "i-1"}, {"InstanceId": "i-2"}]});
    assert_eq!(inverse_arguments(&call, &executed), Some(terminate.clone()));
    let probed =
        json!({"Reservations": [{"Instances": [{"InstanceId": "i-1"}, {"InstanceId": "i-2"}]}]});
    assert_eq!(inverse_arguments(&call, &probed), Some(terminate));
    assert_eq!(inverse_arguments(&call, &json!({"Reservations": []})), None);
}

fn change_records(zone: &str, batch: &serde_json::Value) -> serde_json::Value {
    json!({"cli_command": format!(
        "aws route53 change-resource-record-sets --hosted-zone-id {zone} --change-batch '{}'",
        serde_json::to_string(batch).unwrap()
    )})
}

#[test]
fn only_a_route53_change_batch_of_creates_is_invertible() {
    // Owner 2026-11-08: invertible only where the inverse needs no prior
    // value. Route 53 CREATE fails if the record already exists, so deleting
    // it later can only remove what the agent made; UPSERT may overwrite a
    // record that existed before the agent, so it is a Pivot. Setup:
    // change-resource-record-sets calls in each form an agent might send.
    // Success: one call in one hosted zone whose inline JSON batch holds only
    // CREATE changes is CreateRecords; UPSERT, DELETE, a mixed batch, a
    // lowercase action, an empty batch, a missing zone, a file:// or shorthand
    // batch, every region, or a second command in the request is a Pivot.
    // Listing records is Observe.
    let record = json!({"Name": "app.example.com.", "Type": "A", "TTL": 300, "ResourceRecords": [{"Value": "192.0.2.1"}]});
    let batch = |actions: &[&str]| json!({"Changes": actions.iter().map(|action| json!({"Action": action, "ResourceRecordSet": record})).collect::<Vec<_>>()});
    assert_eq!(
        classify(&change_records("Z1", &batch(&["CREATE"]))),
        CallClass::CreateRecords
    );
    assert_eq!(
        classify(&change_records("Z1", &batch(&["CREATE", "CREATE"]))),
        CallClass::CreateRecords
    );
    for actions in [
        &["UPSERT"][..],
        &["DELETE"],
        &["CREATE", "UPSERT"],
        &["create"],
        &[],
    ] {
        assert_eq!(
            classify(&change_records("Z1", &batch(actions))),
            CallClass::Pivot,
            "{actions:?}"
        );
    }
    let create = serde_json::to_string(&batch(&["CREATE"])).unwrap();
    for pivot in [
        json!({"cli_command": format!("aws route53 change-resource-record-sets --change-batch '{create}'")}),
        json!({"cli_command": "aws route53 change-resource-record-sets --hosted-zone-id Z1 --change-batch file://batch.json"}),
        json!({"cli_command": "aws route53 change-resource-record-sets --hosted-zone-id Z1 --change-batch Changes=[{Action=CREATE}]"}),
        json!({"cli_command": format!("aws route53 change-resource-record-sets --hosted-zone-id Z1 --change-batch '{create}' --region *")}),
        json!({"cli_command": [
            format!("aws route53 change-resource-record-sets --hosted-zone-id Z1 --change-batch '{create}'"),
            "aws route53 list-resource-record-sets --hosted-zone-id Z1".to_string(),
        ]}),
    ] {
        assert_eq!(classify(&pivot), CallClass::Pivot, "{pivot}");
    }
    assert_eq!(
        classify(
            &json!({"cli_command": "aws route53 list-resource-record-sets --hosted-zone-id Z1"})
        ),
        CallClass::Observe
    );
}

#[test]
fn a_route53_create_is_undone_by_deleting_the_same_records() {
    // Locked invariant: compensation is the mapped inverse, and Tombstone
    // Undo allows a hard delete here because a live DNS record keeps acting.
    // Setup: a CREATE batch of two records with a comment, and the
    // ChangeInfo response Route 53 returns. Success: the inverse is one
    // change-resource-record-sets in the same zone whose batch DELETEs exactly
    // those record sets, unchanged and in order, without the comment; it
    // needs nothing from the response.
    let first = json!({"Name": "app.example.com.", "Type": "A", "TTL": 300, "ResourceRecords": [{"Value": "192.0.2.1"}]});
    let second = json!({"Name": "www.example.com.", "Type": "CNAME", "TTL": 60, "ResourceRecords": [{"Value": "app.example.com"}]});
    let call = change_records(
        "Z1",
        &json!({"Comment": "agent", "Changes": [
            {"Action": "CREATE", "ResourceRecordSet": first},
            {"Action": "CREATE", "ResourceRecordSet": second},
        ]}),
    );
    let undo = change_records(
        "Z1",
        &json!({"Changes": [
            {"Action": "DELETE", "ResourceRecordSet": first},
            {"Action": "DELETE", "ResourceRecordSet": second},
        ]}),
    );
    let response = json!({"ChangeInfo": {"Id": "/change/C1", "Status": "PENDING"}});
    assert_eq!(inverse_arguments(&call, &response), Some(undo.clone()));
    assert_eq!(inverse_arguments(&call, &json!({})), Some(undo));
}

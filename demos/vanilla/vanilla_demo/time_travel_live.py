"""Interactive Time-Travel Trap.

Phase 1 (baseline) calls AWS from Python. You rewind with LangGraph. The
runtime is not called, so the first instance and DNS record stay.

Phase 2 (kernel) sends `call_aws` to a running `parcai spin`, then posts to
Slack with `slack_send_message`. Before spin, set PARCAI_UPSTREAMS to the
self-hosted AWS API MCP server (`awslabs.aws-api-mcp-server`), the official
Slack server, and `parcai tools`. Set SLACK_CHANNEL_ID to the channel to post
in. A LangGraph rewind still leaves those resources. The operator removes
them with `parcai unwind`.

    python -m vanilla_demo.time_travel_live --phase baseline
    parcai spin                      # terminal 1, stays in the foreground
    python -m vanilla_demo.time_travel_live --phase kernel
"""

from __future__ import annotations

import argparse
import json
import uuid

from langchain_core.runnables import RunnableConfig

from vanilla_demo.time_travel import CloudSnapshot, LocalCloud, _build


def start(cloud: LocalCloud):
    """Run until the graph pauses before Slack. Returns the app and history."""
    app = _build(cloud)
    config: RunnableConfig = {"configurable": {"thread_id": "time-travel-trap"}}
    app.invoke({"instance_type": "t3.micro", "log": []}, config)
    return app, list(app.get_state_history(config))


def post_slack(app) -> None:
    """Run the paused Slack node. This is the kernel phase's third write."""
    config: RunnableConfig = {"configurable": {"thread_id": "time-travel-trap"}}
    app.invoke(None, config)


def keep_through_step(snapshot) -> int:
    """Map a LangGraph checkpoint onto the runtime step that should remain."""
    nxt = snapshot.next[0] if snapshot.next else ""
    if nxt in {"provision_aws_ec2", "__start__"}:
        return 0
    if nxt == "create_dns_record":
        return 1
    return 2


def resume(app, history, index: int, instance_type: str, rewind=None) -> None:
    """Apply the checkpoint you chose. `rewind` is only used in phase 2."""
    snapshot = history[index]
    if rewind is not None and index > 0:
        rewind(keep_through_step(snapshot))
    fork = app.update_state(snapshot.config, {"instance_type": instance_type})
    app.invoke(None, fork)


def format_history(history, heading: str = "Paused before Slack. Checkpoints, newest first:") -> str:
    lines = [heading]
    for index, snapshot in enumerate(history):
        nxt = snapshot.next[0] if snapshot.next else "end"
        instance_type = snapshot.values.get("instance_type", "")
        lines.append(f"  {index}: next={nxt} instance_type={instance_type}")
    lines.append("Type the number of the row whose next step is provision_aws_ec2.")
    return "\n".join(lines)


class ReplayGuard:
    """A Studio fork re-enters a node. Rewind before that node runs again."""

    def __init__(self, rewind) -> None:
        self._rewind = rewind
        self.completed = 0

    def before(self, keep_through: int) -> None:
        if self._rewind is not None and self.completed > keep_through:
            self._rewind(keep_through)
            self.completed = keep_through

    def complete(self, step: int) -> None:
        self.completed = max(self.completed, step)


def _ec2_view(client, instance_id: str) -> tuple[str, str]:
    try:
        response = client.describe_instances(InstanceIds=[instance_id])
    except Exception as error:
        return type(error).__name__, "missing"
    for reservation in response.get("Reservations", []):
        for instance in reservation.get("Instances", []):
            state = instance.get("State", {}).get("Name")
            private_ip = instance.get("PrivateIpAddress") or "missing"
            if isinstance(state, str):
                return state, private_ip
    return "missing", "missing"


def _dns_line(client, zone_id: str, name: str) -> str:
    if not zone_id:
        return "unchecked"
    try:
        response = client.list_resource_record_sets(
            HostedZoneId=zone_id,
            StartRecordName=name,
            StartRecordType="A",
            MaxItems="1",
        )
    except Exception as error:
        return type(error).__name__
    wanted = name.rstrip(".").lower()
    for record in response.get("ResourceRecordSets", []):
        found = str(record.get("Name", "")).rstrip(".").lower()
        if found == wanted and record.get("Type") == "A":
            values = record.get("ResourceRecords") or []
            address = values[0].get("Value") if values else "missing"
            return f"present {address}"
    return "absent"


class BotoCloud:
    """Direct AWS calls. This is the baseline, so nothing is undone."""

    def __init__(self, region: str, image_id: str, zone_id: str, zone_name: str, subnet_id: str | None):
        import boto3

        self.region = region
        self.image_id = image_id
        self.zone_id = zone_id
        self.zone_name = zone_name.rstrip(".")
        self.subnet_id = subnet_id
        self.ec2_client = boto3.client("ec2", region_name=region)
        self.route53 = boto3.client("route53")
        self.ec2: list[dict[str, str]] = []
        self.dns: list[dict[str, str]] = []
        self.slack: list[str] = []

    @classmethod
    def from_env(cls) -> BotoCloud:
        import os

        missing = [
            name
            for name in ("AWS_REGION", "AWS_AMI", "AWS_HOSTED_ZONE_ID", "AWS_ZONE_NAME")
            if not os.environ.get(name)
        ]
        if missing:
            raise SystemExit(f"Missing {', '.join(missing)}.")
        return cls(
            os.environ["AWS_REGION"],
            os.environ["AWS_AMI"],
            os.environ["AWS_HOSTED_ZONE_ID"],
            os.environ["AWS_ZONE_NAME"],
            os.environ.get("AWS_SUBNET_ID") or None,
        )

    def provision(self, instance_type: str) -> tuple[str, str]:
        token = uuid.uuid4().hex
        kwargs = {
            "ImageId": self.image_id,
            "InstanceType": instance_type,
            "MinCount": 1,
            "MaxCount": 1,
            "ClientToken": token,
        }
        if self.subnet_id:
            kwargs["SubnetId"] = self.subnet_id
        response = self.ec2_client.run_instances(**kwargs)
        instance = response["Instances"][0]
        instance_id = instance["InstanceId"]
        private_ip = instance.get("PrivateIpAddress")
        if not isinstance(private_ip, str) or not private_ip:
            raise RuntimeError(f"{instance_id} has no private IP")
        self.ec2.append(
            {"id": instance_id, "instance_type": instance_type, "private_ip": private_ip}
        )
        return instance_id, private_ip

    def create_dns(self, instance_id: str, private_ip: str) -> str:
        name = f"runtime-{instance_id}.{self.zone_name}"
        self.route53.change_resource_record_sets(
            HostedZoneId=self.zone_id,
            ChangeBatch={
                "Changes": [
                    {
                        "Action": "UPSERT",
                        "ResourceRecordSet": {
                            "Name": name,
                            "Type": "A",
                            "TTL": 60,
                            "ResourceRecords": [{"Value": private_ip}],
                        },
                    }
                ]
            },
        )
        self.dns.append({"id": name, "instance_id": instance_id, "value": private_ip})
        return name

    def notify(self, text: str) -> None:
        self.slack.append(text)

    def snapshot(self) -> CloudSnapshot:
        return {"ec2": list(self.ec2), "dns": list(self.dns), "slack": list(self.slack)}

    def observe(self) -> list[str]:
        lines = []
        for item in self.ec2:
            state, private_ip = _ec2_view(self.ec2_client, item["id"])
            lines.append(
                f"ec2 {item['id']} {item['instance_type']} {state} private_ip={private_ip}"
            )
        lines += [
            f"dns {item['id']} {_dns_line(self.route53, self.zone_id, item['id'])}"
            for item in self.dns
        ]
        return lines or ["no external resources yet"]


def _aws_api(payload: dict) -> dict:
    """The EC2 or Route 53 body inside a call_aws result.

    Parcai forwards the API JSON. Older AWS API MCP servers nest that JSON as
    a string at response.json. The 2026-11-19 server nests it at
    result[0].response.as_json.
    """
    bodies = [payload]
    result = payload.get("result")
    if isinstance(result, list) and result and isinstance(result[0], dict):
        bodies.insert(0, result[0])
    for body in bodies:
        response = body.get("response")
        if not isinstance(response, dict):
            continue
        for key in ("as_json", "json"):
            if key not in response:
                continue
            raw = response[key]
            if isinstance(raw, str):
                parsed = json.loads(raw)
                if isinstance(parsed, dict):
                    return parsed
            if isinstance(raw, dict):
                return raw
    return payload


class McpCloud:
    """Phase 2, sent to a running `parcai spin` as `call_aws`. The graph does
    not start, stop, or unwind parcai.

    PARCAI_URL defaults to http://127.0.0.1:8080/mcp. PARCAI_FILAMENT, when
    set, is sent as X-Parcai-Filament; otherwise parcai uses its anonymous
    filament. The EC2 command uses AWS_REGION, AWS_AMI, and AWS_SUBNET_ID.
    The DNS command is a Route 53 CREATE, which the bundled spec can delete.
    """

    def __init__(self, url: str | None = None):
        import os

        self.url = url or os.environ.get("PARCAI_URL", "http://127.0.0.1:8080/mcp")
        self.filament = os.environ.get("PARCAI_FILAMENT") or None
        self._next_id = 1
        self._send("initialize", {})
        self.guard = ReplayGuard(None)
        self.seen_ec2: list[dict[str, str]] = []
        self.seen_dns: list[dict[str, str]] = []
        self.last_rewind = ""

    def close(self) -> None:
        return None

    def _send(self, method: str, params: dict) -> dict:
        import urllib.error
        import urllib.request

        message = {"jsonrpc": "2.0", "id": self._next_id, "method": method, "params": params}
        self._next_id += 1
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
        }
        if self.filament:
            headers["X-Parcai-Filament"] = self.filament
        request = urllib.request.Request(
            self.url, data=json.dumps(message).encode(), headers=headers, method="POST"
        )
        try:
            with urllib.request.urlopen(request, timeout=300) as response:
                return json.loads(response.read())
        except urllib.error.URLError as error:
            raise RuntimeError(f"parcai is not listening at {self.url}: start `parcai spin`") from error

    def _tool(self, name: str, arguments: dict) -> dict:
        reply = self._send("tools/call", {"name": name, "arguments": arguments})
        if "error" in reply:
            raise RuntimeError(reply["error"])
        text = reply["result"]["content"][0]["text"]
        return json.loads(text)

    def provision(self, instance_type: str) -> tuple[str, str]:
        import os
        import shlex

        self.guard.before(0)
        words = [
            "aws",
            "ec2",
            "run-instances",
            "--image-id",
            os.environ["AWS_AMI"],
            "--instance-type",
            instance_type,
            "--count",
            "1",
            "--region",
            os.environ["AWS_REGION"],
        ]
        subnet = os.environ.get("AWS_SUBNET_ID")
        if subnet:
            words.extend(["--subnet-id", subnet])
        created = _aws_api(self._tool("call_aws", {"cli_command": shlex.join(words)}))
        instances = created.get("Instances")
        if not isinstance(instances, list) or not instances:
            raise RuntimeError(f"run-instances returned no instance: {created}")
        instance = instances[0]
        instance_id = instance.get("InstanceId")
        private_ip = instance.get("PrivateIpAddress")
        if not isinstance(instance_id, str) or not isinstance(private_ip, str) or not private_ip:
            raise RuntimeError(f"run-instances reply is missing the instance: {created}")
        self.seen_ec2.append(
            {"id": instance_id, "instance_type": instance_type, "private_ip": private_ip}
        )
        self.guard.complete(1)
        return instance_id, private_ip

    def create_dns(self, instance_id: str, private_ip: str) -> str:
        import os
        import shlex

        self.guard.before(1)
        zone = os.environ["AWS_ZONE_NAME"].rstrip(".")
        name = f"runtime-{instance_id}.{zone}"
        batch = json.dumps(
            {
                "Changes": [
                    {
                        "Action": "CREATE",
                        "ResourceRecordSet": {
                            "Name": f"{name}.",
                            "Type": "A",
                            "TTL": 60,
                            "ResourceRecords": [{"Value": private_ip}],
                        },
                    }
                ]
            },
            separators=(",", ":"),
        )
        words = [
            "aws",
            "route53",
            "change-resource-record-sets",
            "--hosted-zone-id",
            os.environ["AWS_HOSTED_ZONE_ID"],
            "--change-batch",
            batch,
        ]
        _aws_api(self._tool("call_aws", {"cli_command": shlex.join(words)}))
        self.seen_dns.append({"id": name, "instance_id": instance_id, "value": private_ip})
        self.guard.complete(2)
        return name

    def notify(self, text: str) -> None:
        import os

        channel = os.environ.get("SLACK_CHANNEL_ID")
        if not channel:
            raise RuntimeError("set SLACK_CHANNEL_ID")
        result = self._tool(
            "slack_send_message",
            {"channel_id": channel, "message": text},
        )
        if isinstance(result, dict) and result.get("ok") is False:
            raise RuntimeError(f"slack_send_message failed: {result}")

    def observe(self) -> list[str]:
        import os

        import boto3

        region = os.environ.get("AWS_REGION", "us-east-2")
        zone_id = os.environ.get("AWS_HOSTED_ZONE_ID", "")
        ec2 = boto3.client("ec2", region_name=region)
        route53 = boto3.client("route53")
        lines = []
        for item in self.seen_ec2:
            state, private_ip = _ec2_view(ec2, item["id"])
            lines.append(
                f"ec2 {item['id']} {item['instance_type']} {state} private_ip={private_ip}"
            )
        lines += [
            f"dns {item['id']} {_dns_line(route53, zone_id, item['id'])}"
            for item in self.seen_dns
        ]
        if self.last_rewind:
            lines.append(f"runtime rewind {self.last_rewind}")
        return lines or ["no external resources yet"]

    def snapshot(self) -> CloudSnapshot:
        return {"ec2": [], "dns": [], "slack": []}


class _AwsOnFirstCall:
    """Real AWS clients, created on the first node so Studio can load first."""

    def __init__(self) -> None:
        self._inner: BotoCloud | None = None

    def _client(self) -> BotoCloud:
        if self._inner is None:
            self._inner = BotoCloud.from_env()
        return self._inner

    def provision(self, instance_type: str) -> tuple[str, str]:
        return self._client().provision(instance_type)

    def create_dns(self, instance_id: str, private_ip: str) -> str:
        return self._client().create_dns(instance_id, private_ip)

    def notify(self, text: str) -> None:
        self._client().notify(text)

    def observe(self) -> list[str]:
        if self._inner is None:
            return ["no external resources yet"]
        return self._inner.observe()


class _McpOnFirstCall:
    """Client of a running `parcai spin`, opened on the first node so Studio can load first."""

    def __init__(self) -> None:
        self._inner: McpCloud | None = None

    def _client(self) -> McpCloud:
        if self._inner is None:
            self._inner = McpCloud()
        return self._inner

    def provision(self, instance_type: str) -> tuple[str, str]:
        return self._client().provision(instance_type)

    def create_dns(self, instance_id: str, private_ip: str) -> str:
        return self._client().create_dns(instance_id, private_ip)

    def notify(self, text: str) -> None:
        self._client().notify(text)

    def observe(self) -> list[str]:
        if self._inner is None:
            return ["no external resources yet"]
        return self._inner.observe()


def graph(config: RunnableConfig):
    """What langgraph.json loads. The CLI imports this name and calls it.

    Studio keeps the checkpoints. The nodes call AWS when they run, using
    AWS_REGION, AWS_AMI, AWS_HOSTED_ZONE_ID, and AWS_ZONE_NAME. The run pauses
    before Slack.
    """
    del config
    return _build(_AwsOnFirstCall(), server_checkpointer=True)


def graph_runtime(config: RunnableConfig):
    """Studio graph whose tools go through the runtime.

    A human fork that re-enters provision or DNS runs the node again. It does
    not rewind external state. The operator does that with `parcai unwind`.
    The `external` field is the live AWS read-back.
    """
    del config
    return _build(_McpOnFirstCall(), server_checkpointer=True)


def main() -> None:
    import argparse

    parser = argparse.ArgumentParser(description="Interactive LangGraph time-travel demo")
    parser.add_argument("--phase", choices=("baseline", "kernel"), default="baseline")
    args = parser.parse_args()
    kernel = None
    if args.phase == "baseline":
        cloud = BotoCloud.from_env()
    else:
        try:
            cloud = McpCloud()
        except RuntimeError as error:
            raise SystemExit(str(error)) from error
        kernel = None
    try:
        app, history = start(cloud)
        heading = "Paused before Slack. Checkpoints, newest first:"
        if args.phase == "kernel":
            post_slack(app)
            heading = "Posted to Slack. The three writes are recorded. Checkpoints, newest first:"
        print(_show(cloud))
        print(format_history(history, heading))
        index = int(input("Checkpoint number: ").strip())
        instance_type = input("Instance type: ").strip()
        resume(app, history, index, instance_type, kernel)
        print(_show(cloud))
        if args.phase == "baseline":
            print("The first instance and DNS record are still in AWS. That is the failure.")
    finally:
        if isinstance(cloud, McpCloud):
            cloud.close()


def _show(cloud) -> str:
    observe = getattr(cloud, "observe", None)
    if callable(observe):
        lines = ["External resources:"]
        lines += [f"  {line}" for line in observe()]
        return "\n".join(lines)
    return format_resources(cloud.snapshot())


def format_resources(resources: CloudSnapshot) -> str:
    lines = ["External resources:"]
    for item in resources["ec2"]:
        lines.append(f"  ec2 {item['id']} {item['instance_type']}")
    for item in resources["dns"]:
        lines.append(f"  dns {item['id']} -> {item['instance_id']}")
    if not resources["ec2"] and not resources["dns"]:
        lines.append("  (none in this process; check the AWS console for the kernel phase)")
    return "\n".join(lines)


if __name__ == "__main__":
    main()

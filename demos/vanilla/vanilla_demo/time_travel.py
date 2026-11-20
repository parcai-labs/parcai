"""LangGraph time-travel demo. No network and no secrets.

A deploy graph provisions an instance, creates a DNS record, then pauses
before Slack. Rewinding the graph to the first step changes the instance
type and runs the nodes again. The first instance and DNS record stay.
The operator removes them with `parcai unwind`.
"""

from __future__ import annotations

import json
import subprocess
from pathlib import Path
from typing import Any, TypedDict

from langchain_core.runnables import RunnableConfig
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.graph import END, START, StateGraph

JsonObject = dict[str, Any]


class Ec2Instance(TypedDict):
    id: str
    instance_type: str
    private_ip: str


class DnsRecord(TypedDict):
    id: str
    instance_id: str
    value: str


class CloudSnapshot(TypedDict):
    ec2: list[Ec2Instance]
    dns: list[DnsRecord]
    slack: list[str]


class DeployState(TypedDict, total=False):
    instance_type: str
    instance_id: str
    private_ip: str
    dns_name: str
    log: list[str]
    external: list[str]


def deploy_message(state: DeployState) -> str:
    """The Slack post for one deploy. Links appear when the live env is set."""
    import os

    instance_type = state.get("instance_type", "")
    instance_id = state.get("instance_id", "")
    private_ip = state.get("private_ip", "")
    dns_name = state.get("dns_name", "")
    lines = [
        f"Deployed {instance_type} {instance_id}.",
        f"Private IP {private_ip}.",
        f"DNS {dns_name}.",
    ]
    region = os.environ.get("AWS_REGION", "")
    if region and instance_id:
        lines.append(
            "EC2: "
            f"https://{region}.console.aws.amazon.com/ec2/home?region={region}"
            f"#InstanceDetails:instanceId={instance_id}"
        )
    zone_id = os.environ.get("AWS_HOSTED_ZONE_ID", "")
    if zone_id:
        lines.append(
            "Route 53: "
            "https://us-east-1.console.aws.amazon.com/route53/v2/hostedzones"
            f"#ListRecordSets/{zone_id}"
        )
    return "\n".join(lines)


class LocalCloud:
    """Provider writes with no runtime. A graph rewind does not touch these."""

    def __init__(self) -> None:
        self.ec2: list[Ec2Instance] = []
        self.dns: list[DnsRecord] = []
        self.slack: list[str] = []
        self._n = 0

    def provision(self, instance_type: str) -> tuple[str, str]:
        self._n += 1
        instance_id = f"i-{self._n}"
        private_ip = f"10.0.0.{self._n}"
        self.ec2.append(
            {"id": instance_id, "instance_type": instance_type, "private_ip": private_ip}
        )
        return instance_id, private_ip

    def create_dns(self, instance_id: str, private_ip: str) -> str:
        self._n += 1
        record_id = f"dns-{self._n}"
        self.dns.append({"id": record_id, "instance_id": instance_id, "value": private_ip})
        return record_id

    def notify(self, text: str) -> None:
        self.slack.append(text)

    def snapshot(self) -> CloudSnapshot:
        return {
            "ec2": list(self.ec2),
            "dns": list(self.dns),
            "slack": list(self.slack),
        }


class RuntimeCloud:
    """The same three tools, sent to the Rust process."""

    def __init__(self, binary: Path) -> None:
        self.proc = subprocess.Popen(
            [str(binary)],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
            bufsize=1,
        )

    def close(self) -> None:
        if self.proc.poll() is None:
            assert self.proc.stdin is not None
            self.proc.stdin.write(json.dumps({"cmd": "shutdown"}) + "\n")
            self.proc.stdin.flush()
            self.proc.wait(timeout=5)

    def _send(self, message: JsonObject) -> JsonObject:
        assert self.proc.stdin is not None
        assert self.proc.stdout is not None
        self.proc.stdin.write(json.dumps(message) + "\n")
        self.proc.stdin.flush()
        line = self.proc.stdout.readline()
        if not line:
            raise RuntimeError("runtime kernel closed its output")
        reply = json.loads(line)
        if not isinstance(reply, dict):
            raise RuntimeError("runtime kernel reply was not an object")
        if not reply.get("ok", False):
            raise RuntimeError(str(reply.get("error", "runtime kernel call failed")))
        return reply

    def _resource_id(self, reply: JsonObject) -> str:
        resource_id = reply.get("id")
        if not isinstance(resource_id, str):
            raise RuntimeError("runtime kernel reply has no resource id")
        return resource_id

    def provision(self, instance_type: str) -> tuple[str, str]:
        reply = self._send({"cmd": "provision_aws_ec2", "instance_type": instance_type})
        private_ip = reply.get("private_ip")
        if not isinstance(private_ip, str) or not private_ip:
            raise RuntimeError("runtime kernel provision reply has no private IP")
        return self._resource_id(reply), private_ip

    def create_dns(self, instance_id: str, private_ip: str) -> str:
        reply = self._send(
            {
                "cmd": "create_dns_record",
                "instance_id": instance_id,
                "private_ip": private_ip,
            }
        )
        return self._resource_id(reply)

    def notify(self, text: str) -> None:
        self._send({"cmd": "send_slack_notification", "text": text})

    def snapshot(self) -> CloudSnapshot:
        reply = self._send({"cmd": "resources"})
        ec2 = reply.get("ec2")
        dns = reply.get("dns")
        slack = reply.get("slack")
        if not isinstance(ec2, list) or not isinstance(dns, list) or not isinstance(slack, list):
            raise RuntimeError("runtime kernel resources were not lists")
        return {"ec2": ec2, "dns": dns, "slack": slack}


def _external(cloud: LocalCloud | RuntimeCloud) -> list[str]:
    """What is still in the provider world, shown on the graph state."""
    observe = getattr(cloud, "observe", None)
    if callable(observe):
        return list(observe())
    snap = cloud.snapshot()
    lines = [
        f"ec2 {item['id']} {item['instance_type']} private_ip={item['private_ip']}"
        for item in snap["ec2"]
    ]
    lines += [
        f"dns {item['id']} -> {item['instance_id']} {item['value']}" for item in snap["dns"]
    ]
    return lines or ["no external resources yet"]


def _require(state: DeployState, key: str) -> str:
    value = state.get(key)
    if not isinstance(value, str):
        raise RuntimeError(f"deploy state is missing {key}")
    return value


def _build(cloud: LocalCloud | RuntimeCloud, *, server_checkpointer: bool = False):
    def provision(state: DeployState) -> DeployState:
        instance_type = _require(state, "instance_type")
        instance_id, private_ip = cloud.provision(instance_type)
        return {
            "instance_id": instance_id,
            "private_ip": private_ip,
            "log": state.get("log", []) + [f"ec2:{instance_type}:{instance_id}:{private_ip}"],
            "external": _external(cloud),
        }

    def dns(state: DeployState) -> DeployState:
        dns_name = cloud.create_dns(
            _require(state, "instance_id"), _require(state, "private_ip")
        )
        return {
            "dns_name": dns_name,
            "log": state.get("log", []) + ["dns"],
            "external": _external(cloud),
        }

    def slack(state: DeployState) -> DeployState:
        cloud.notify(deploy_message(state))
        return {"log": state.get("log", []) + ["slack"], "external": _external(cloud)}

    graph = StateGraph(DeployState)
    graph.add_node("provision_aws_ec2", provision)
    graph.add_node("create_dns_record", dns)
    graph.add_node("send_slack_notification", slack)
    graph.add_edge(START, "provision_aws_ec2")
    graph.add_edge("provision_aws_ec2", "create_dns_record")
    graph.add_edge("create_dns_record", "send_slack_notification")
    graph.add_edge("send_slack_notification", END)
    # langgraph dev stores checkpoints itself. A second saver would hide them from Studio.
    if server_checkpointer:
        return graph.compile(interrupt_before=["send_slack_notification"])
    return graph.compile(
        checkpointer=InMemorySaver(),
        interrupt_before=["send_slack_notification"],
    )


def run_until_slack_pause(cloud: LocalCloud | RuntimeCloud) -> CloudSnapshot:
    """Run the deploy, pause before Slack, then resume from the first step."""
    app = _build(cloud)
    config: RunnableConfig = {"configurable": {"thread_id": "deploy-1"}}
    app.invoke({"instance_type": "t3.micro", "log": []}, config)
    history = list(app.get_state_history(config))
    before_provision = next(
        snap for snap in history if snap.next == ("provision_aws_ec2",)
    )
    fork = app.update_state(before_provision.config, {"instance_type": "t3.large"})
    app.invoke(None, fork)
    return cloud.snapshot()

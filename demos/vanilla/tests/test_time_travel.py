"""LangGraph time-travel trap. Offline, no model, no cloud account.

The graph pauses before Slack, then rewinds to the first step and asks for
a larger instance. Both tests are the failure: the original instance and
DNS record are still there. The runtime no longer unwinds because the graph
asked. The operator runs `parcai unwind`.
"""

from __future__ import annotations

import json
import subprocess
from pathlib import Path

import pytest

from vanilla_demo.time_travel import (
    CloudSnapshot,
    LocalCloud,
    RuntimeCloud,
    _build,
    run_until_slack_pause,
)

REPO_ROOT = Path(__file__).resolve().parents[3]


def _ec2_types(resources: CloudSnapshot) -> list[str]:
    return [item["instance_type"] for item in resources["ec2"]]


def test_the_slack_post_names_the_instance_and_its_dns(monkeypatch):
    # The partner demo's Slack post is the record of what the agent deployed.
    # Setup: a local cloud, with the region and hosted zone the live demo
    # reads, run through the Slack node. Success: the text names the instance
    # type, the DNS name the cloud returned, an EC2 link for that instance,
    # and a Route 53 link for that zone.
    monkeypatch.setenv("AWS_REGION", "us-east-2")
    monkeypatch.setenv("AWS_HOSTED_ZONE_ID", "Z1")
    cloud = LocalCloud()
    app = _build(cloud)
    config = {"configurable": {"thread_id": "slack-text"}}
    app.invoke({"instance_type": "t3.micro", "log": []}, config)
    app.invoke(None, config)
    text = cloud.slack[0]
    dns_name = cloud.dns[0]["id"]
    assert "t3.micro" in text
    assert "i-1" in text
    assert dns_name in text
    assert "instanceId=i-1" in text
    assert "ListRecordSets/Z1" in text


def test_langgraph_rewind_leaves_the_instance_and_dns_record():
    # ADR-003 scenario 7 without the runtime. LangGraph rewinds its checkpoint
    # to the first step and re-runs. Success for this failure demo: the original
    # t3.micro instance and its DNS record are still in the provider world, and
    # Slack was never sent.
    resources = run_until_slack_pause(LocalCloud())
    assert "t3.micro" in _ec2_types(resources)
    assert "t3.large" in _ec2_types(resources)
    assert resources["dns"][0]["value"] == resources["ec2"][0]["private_ip"]
    assert resources["dns"][1]["value"] == resources["ec2"][1]["private_ip"]
    assert resources["dns"][0]["value"] != resources["dns"][1]["value"]
    assert len(resources["dns"]) == 2
    assert resources["slack"] == []


@pytest.fixture(scope="module")
def demo_binary() -> Path:
    subprocess.check_call(
        ["cargo", "build", "--example", "time_travel_demo", "--quiet"],
        cwd=REPO_ROOT,
    )
    metadata = json.loads(
        subprocess.check_output(
            ["cargo", "metadata", "--format-version", "1", "--no-deps"],
            cwd=REPO_ROOT,
            text=True,
        )
    )
    binary = Path(metadata["target_directory"]) / "debug" / "examples" / "time_travel_demo"
    assert binary.is_file()
    return binary


def test_graph_rewind_leaves_runtime_resources_in_place(demo_binary: Path):
    # Tools go through the runtime, and LangGraph still rewinds its own
    # checkpoint. The graph does not ask the runtime to unwind. Success: the
    # original instance and DNS record are still there beside the new ones.
    cloud = RuntimeCloud(demo_binary)
    try:
        resources = run_until_slack_pause(cloud)
    finally:
        cloud.close()
    assert "t3.micro" in _ec2_types(resources)
    assert "t3.large" in _ec2_types(resources)
    assert len(resources["dns"]) == 2
    assert resources["slack"] == []

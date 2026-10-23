"""LangGraph time-travel trap. Offline, no model, no cloud account.

The graph pauses before Slack, then rewinds to the first step and asks for
a larger instance. The first test is the failure: the original instance and
DNS record are still there. The second test is the same rewind through the
runtime, which must remove them before the graph continues.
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
    run_until_slack_pause,
)

REPO_ROOT = Path(__file__).resolve().parents[3]


def _ec2_types(resources: CloudSnapshot) -> list[str]:
    return [item["instance_type"] for item in resources["ec2"]]


def test_langgraph_rewind_leaves_the_instance_and_dns_record():
    # ADR-003 scenario 7 without the runtime. LangGraph rewinds its checkpoint
    # to the first step and re-runs. Success for this failure demo: the original
    # t3.micro instance and its DNS record are still in the provider world, and
    # Slack was never sent.
    resources = run_until_slack_pause(LocalCloud(), rewind=False)
    assert "t3.micro" in _ec2_types(resources)
    assert "t3.large" in _ec2_types(resources)
    assert len(resources["dns"]) == 2
    assert resources["slack"] == []


@pytest.fixture(scope="module")
def kernel_binary() -> Path:
    subprocess.check_call(
        ["cargo", "build", "--bin", "time-travel-kernel", "--quiet"],
        cwd=REPO_ROOT,
    )
    metadata = json.loads(
        subprocess.check_output(
            ["cargo", "metadata", "--format-version", "1", "--no-deps"],
            cwd=REPO_ROOT,
            text=True,
        )
    )
    binary = Path(metadata["target_directory"]) / "debug" / "time-travel-kernel"
    assert binary.is_file()
    return binary


def test_runtime_rewind_removes_the_instance_and_dns_record(kernel_binary: Path):
    # Same LangGraph rewind, with the tools hosted by the runtime. The shim
    # maps the checkpoint before step 1 onto runtime step 0 and asks for a
    # rewind. Success: the t3.micro instance and its DNS record are gone, the
    # new t3.large instance and one DNS record exist, and Slack was not sent.
    cloud = RuntimeCloud(kernel_binary)
    try:
        resources = run_until_slack_pause(cloud, rewind=True)
    finally:
        cloud.close()
    assert _ec2_types(resources) == ["t3.large"]
    assert len(resources["dns"]) == 1
    assert resources["dns"][0]["instance_id"] == resources["ec2"][0]["id"]
    assert resources["slack"] == []

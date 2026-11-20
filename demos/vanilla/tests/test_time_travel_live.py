"""The human rewind is a checkpoint you pick. Baseline does not call the runtime."""

import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

from vanilla_demo.time_travel import LocalCloud, _build
from vanilla_demo.time_travel_live import McpCloud, graph, keep_through_step, resume, start


def test_baseline_rewind_to_step_1_leaves_the_first_instance():
    # Phase 1 of the time-travel demo, with the human's checkpoint choice passed
    # in directly. No runtime. Success: the original instance is still there
    # after LangGraph restarts from the provision step.
    cloud = LocalCloud()
    app, history = start(cloud)
    index = next(i for i, snap in enumerate(history) if snap.next == ("provision_aws_ec2",))
    called = []
    resume(app, history, index, "t3.large", rewind=None)
    assert called == []
    types = [item["instance_type"] for item in cloud.snapshot()["ec2"]]
    assert types == ["t3.micro", "t3.large"]
    assert keep_through_step(history[index]) == 0


def test_reentering_provision_sends_another_call_aws(monkeypatch):
    # The kernel phase talks to parcai with call_aws (owner 2026-11-17).
    # Re-entering provision is another write. The operator unwinds with
    # `parcai unwind`. Setup: the AWS names the live demo reads, and a
    # stand-in that records each call. Success: run-instances, then a Route
    # 53 CREATE of that address, then run-instances for t3.large.
    monkeypatch.setenv("AWS_ZONE_NAME", "example.com")
    monkeypatch.setenv("AWS_REGION", "us-east-2")
    monkeypatch.setenv("AWS_AMI", "ami-1")
    monkeypatch.setenv("AWS_HOSTED_ZONE_ID", "Z1")
    cloud = McpCloud.__new__(McpCloud)
    cloud._next_id = 1
    cloud.seen_ec2 = []
    cloud.seen_dns = []
    cloud.last_rewind = ""
    cloud.guard = None
    calls = []

    def fake_tool(name, arguments):
        calls.append((name, arguments))
        command = arguments.get("cli_command", "")
        if "run-instances" in command:
            n = sum(1 for _, args in calls if "run-instances" in args.get("cli_command", ""))
            return {"Instances": [{"InstanceId": f"i-{n}", "PrivateIpAddress": "10.0.0.5"}]}
        return {"ChangeInfo": {"Id": "/change/C1"}}

    cloud._tool = fake_tool
    from vanilla_demo.time_travel_live import ReplayGuard

    cloud.guard = ReplayGuard(None)
    instance_id, private_ip = cloud.provision("t3.micro")
    cloud.create_dns(instance_id, private_ip)
    cloud.provision("t3.large")
    dns = calls[1][1]["cli_command"]
    assert calls[0][0] == "call_aws"
    assert "run-instances" in calls[0][1]["cli_command"]
    assert "10.0.0.5" in dns
    assert "CREATE" in dns
    assert "UPSERT" not in dns
    assert calls[2][0] == "call_aws"
    assert "t3.large" in calls[2][1]["cli_command"]


def test_kernel_reads_the_instance_from_as_json(monkeypatch):
    # The live AWS API MCP server (2026-11-19) nests the EC2 body as a string
    # at result[0].response.as_json. Setup: one run-instances reply in that
    # envelope, and the AWS names provision reads. Success: provision returns
    # the instance id and private IP from inside that string.
    monkeypatch.setenv("AWS_REGION", "us-east-2")
    monkeypatch.setenv("AWS_AMI", "ami-1")
    cloud = McpCloud.__new__(McpCloud)
    cloud.seen_ec2 = []
    from vanilla_demo.time_travel_live import ReplayGuard

    cloud.guard = ReplayGuard(None)
    body = {
        "result": [
            {
                "response": {
                    "as_json": json.dumps(
                        {
                            "Instances": [
                                {
                                    "InstanceId": "i-live",
                                    "PrivateIpAddress": "172.31.46.58",
                                }
                            ]
                        }
                    )
                }
            }
        ]
    }

    def fake_tool(name, arguments):
        assert name == "call_aws"
        return body

    cloud._tool = fake_tool
    assert cloud.provision("t3.micro") == ("i-live", "172.31.46.58")


def test_kernel_slack_posts_through_parcai(monkeypatch):
    # The partner demo's third write is a Slack post through parcai spin.
    # Setup: a channel id, and a stand-in that records the tool call.
    # Success: notify sends slack_send_message with that channel and the text.
    monkeypatch.setenv("SLACK_CHANNEL_ID", "C123")
    cloud = McpCloud.__new__(McpCloud)
    calls = []

    def fake_tool(name, arguments):
        calls.append((name, arguments))
        return {"ok": True, "channel": "C123", "ts": "1503435956.000247"}

    cloud._tool = fake_tool
    cloud.notify("deployed")
    assert calls == [
        ("slack_send_message", {"channel_id": "C123", "message": "deployed"})
    ]


def test_mcp_cloud_posts_to_a_running_parcai_and_does_not_own_it(monkeypatch):
    # The harness is an MCP client of `parcai spin`; it does not start or stop
    # parcai (owner 2026-11-06). Setup: a local stand-in for parcai's /mcp
    # endpoint and PARCAI_FILAMENT set. Success: every message is a POST to
    # /mcp with X-Parcai-Filament, and close() leaves the endpoint running.
    seen = []

    class Endpoint(BaseHTTPRequestHandler):
        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            seen.append((self.path, self.headers.get("X-Parcai-Filament"), body["method"]))
            result = {}
            if body["method"] == "tools/call":
                text = json.dumps(
                    {"Instances": [{"InstanceId": "i-1", "PrivateIpAddress": "10.0.0.9"}]}
                )
                result = {"content": [{"type": "text", "text": text}]}
            payload = json.dumps({"jsonrpc": "2.0", "id": body["id"], "result": result}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def log_message(self, *args):
            return None

    server = HTTPServer(("127.0.0.1", 0), Endpoint)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        monkeypatch.setenv("PARCAI_URL", f"http://127.0.0.1:{server.server_port}/mcp")
        monkeypatch.setenv("PARCAI_FILAMENT", "deploy-1")
        monkeypatch.setenv("AWS_REGION", "us-east-2")
        monkeypatch.setenv("AWS_AMI", "ami-1")
        cloud = McpCloud()
        assert cloud.provision("t3.micro") == ("i-1", "10.0.0.9")
        cloud.close()
        assert thread.is_alive()
        assert seen == [
            ("/mcp", "deploy-1", "initialize"),
            ("/mcp", "deploy-1", "tools/call"),
        ]
    finally:
        server.shutdown()


def test_langgraph_json_loads_a_graph_that_pauses_before_slack():
    # Studio imports the factory named in langgraph.json. Importing and calling
    # it must not open AWS. Success: the server owns checkpoints, and the run
    # still stops before the Slack node.
    spec = json.loads((Path(__file__).resolve().parents[1] / "langgraph.json").read_text())
    assert spec["graphs"]["time_travel"] == "./vanilla_demo/time_travel_live.py:graph"
    assert spec["graphs"]["time_travel_runtime"] == "./vanilla_demo/time_travel_live.py:graph_runtime"
    assert spec["env"] == ".env"
    app = graph({})
    assert app.checkpointer is None
    assert "send_slack_notification" in app.interrupt_before_nodes
    local = _build(LocalCloud(), server_checkpointer=True)
    assert local.checkpointer is None
    assert "send_slack_notification" in local.interrupt_before_nodes

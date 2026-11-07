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


def test_studio_replay_does_not_ask_the_runtime_to_rewind(monkeypatch):
    # A human fork in Studio re-enters the node. The graph does not call a
    # rewind tool. Success: the second provision is the next call, and the
    # first instance was not undone by the runtime.
    monkeypatch.setenv("AWS_ZONE_NAME", "example.com")
    cloud = McpCloud.__new__(McpCloud)
    cloud._next_id = 1
    cloud.seen_ec2 = []
    cloud.seen_dns = []
    cloud.last_rewind = ""
    cloud.guard = None
    calls = []

    def fake_tool(name, arguments):
        calls.append((name, arguments))
        if name == "provision_aws_ec2":
            return {"id": f"i-{len(calls)}", "private_ip": "10.0.0.5"}
        return {"id": "runtime-i.example.com"}

    cloud._tool = fake_tool
    from vanilla_demo.time_travel_live import ReplayGuard

    cloud.guard = ReplayGuard(None)
    instance_id, private_ip = cloud.provision("t3.micro")
    cloud.create_dns(instance_id, private_ip)
    cloud.provision("t3.large")
    assert calls[1][1]["value"] == "10.0.0.5"
    assert all(name != "system_rewind_step" for name, _arguments in calls)
    assert calls[2][0] == "provision_aws_ec2"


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
                text = json.dumps({"id": "i-1", "private_ip": "10.0.0.9"})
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

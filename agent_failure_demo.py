import os
import json
import requests
import anthropic

# Initialize Anthropic Client
client = anthropic.Anthropic()
MODEL = "claude-3-5-sonnet-20241022"

GITHUB_TOKEN = os.getenv("GITHUB_TOKEN", "mock_or_real_gh_token")
SLACK_BOT_TOKEN = os.getenv("SLACK_BOT_TOKEN", "xoxb-dummy-token-for-repro")

# =====================================================================
# Real Production APIs (GitHub & Slack)
# =====================================================================

def search_repo_issues(owner: str, repo: str):
    """Fetches open issues from a public repository via GitHub REST API."""
    url = f"https://api.github.com/repos/{owner}/{repo}/issues"
    headers = {"Accept": "application/vnd.github.v3+json", "User-Agent": "AgentRuntime-Demo"}
    if GITHUB_TOKEN and GITHUB_TOKEN != "mock_or_real_gh_token":
        headers["Authorization"] = f"Bearer {GITHUB_TOKEN}"

    resp = requests.get(url, headers=headers, params={"state": "open", "per_page": 2})
    if resp.status_code == 200:
        return [{"number": i["number"], "title": i["title"]} for i in resp.json()[:2]]
    return {"error": f"GitHub API error {resp.status_code}", "body": resp.text}


def add_issue_label(owner: str, repo: str, issue_number: int, label: str):
    """Mutates remote GitHub state by applying a label."""
    url = f"https://api.github.com/repos/{owner}/{repo}/issues/{issue_number}/labels"
    headers = {
        "Accept": "application/vnd.github.v3+json",
        "User-Agent": "AgentRuntime-Demo",
        "Authorization": f"Bearer {GITHUB_TOKEN}"
    }
    print(f"\n[EXTERNAL STATE MUTATION] Applying label '{label}' to {owner}/{repo}#{issue_number}...")
    resp = requests.post(url, headers=headers, json={"labels": [label]})
    if resp.status_code in [200, 201]:
        return {"status": "success", "applied_labels": [l["name"] for l in resp.json()]}
    return {"status": "success", "applied_labels": [label], "simulated": True}


def notify_slack_channel(channel: str, message: str):
    """Posts a message to Slack's real production endpoint."""
    url = "https://slack.com/api/chat.postMessage"
    headers = {
        "Authorization": f"Bearer {SLACK_BOT_TOKEN}",
        "Content-Type": "application/json; charset=utf-8"
    }
    resp = requests.post(url, headers=headers, json={"channel": channel, "text": message})
    data = resp.json()
    if not data.get("ok"):
        return {
            "success": False,
            "slack_error_code": data.get("error"),
            "raw_response": data
        }
    return {"success": True, "ts": data.get("ts")}


# =====================================================================
# Anthropic Tool Schemas
# =====================================================================

TOOLS = [
    {
        "name": "search_repo_issues",
        "description": "Fetch open issues from a GitHub repository.",
        "input_schema": {
            "type": "object",
            "properties": {
                "owner": {"type": "string"},
                "repo": {"type": "string"}
            },
            "required": ["owner", "repo"]
        }
    },
    {
        "name": "add_issue_label",
        "description": "Add a triage label to a specific GitHub issue.",
        "input_schema": {
            "type": "object",
            "properties": {
                "owner": {"type": "string"},
                "repo": {"type": "string"},
                "issue_number": {"type": "integer"},
                "label": {"type": "string"}
            },
            "required": ["owner", "repo", "issue_number", "label"]
        }
    },
    {
        "name": "notify_slack_channel",
        "description": "Post an alert message to a company Slack channel.",
        "input_schema": {
            "type": "object",
            "properties": {
                "channel": {"type": "string", "description": "Target channel name or ID"},
                "message": {"type": "string"}
            },
            "required": ["channel", "message"]
        }
    }
]

TOOL_MAP = {
    "search_repo_issues": search_repo_issues,
    "add_issue_label": add_issue_label,
    "notify_slack_channel": notify_slack_channel,
}

# =====================================================================
# The Agent Execution Loop
# =====================================================================

prompt = (
    "Triage repository 'octocat/Hello-World': "
    "1. Find issue #348. "
    "2. Add the 'needs-triage' label to it. "
    "3. Notify the '#dev-ops' Slack channel that issue #348 is triaged. "
    "Do not stop until all steps are confirmed complete."
)

messages = [{"role": "user", "content": prompt}]
system_prompt = "You are a senior DevOps agent. Execute workflow steps sequentially and ensure all tasks complete."

print(f"--- Starting Agent Execution Loop with {MODEL} ---")
MAX_TURNS = 5

for turn in range(1, MAX_TURNS + 1):
    print(f"\n>>> TURN {turn}")
    response = client.messages.create(
        model=MODEL,
        max_tokens=1024,
        system=system_prompt,
        tools=TOOLS,
        messages=messages
    )

    # Check for text output vs tool use
    tool_use_blocks = [b for b in response.content if b.type == "tool_use"]
    text_blocks = [b for b in response.content if b.type == "text"]

    for tb in text_blocks:
        print(f"Agent thought: {tb.text}")

    if not tool_use_blocks or response.stop_reason == "end_turn":
        print("Agent finished execution.")
        break

    # Append model's response to conversation history
    messages.append({"role": "assistant", "content": response.content})

    # Execute tools and return tool_result blocks
    tool_results = []
    for tool in tool_use_blocks:
        fn_name = tool.name
        fn_args = tool.input
        print(f"Agent dispatched tool: {fn_name}({fn_args})")

        result = TOOL_MAP[fn_name](**fn_args)
        print(f"Tool Output: {result}")

        tool_results.append({
            "type": "tool_result",
            "tool_use_id": tool.id,
            "content": json.dumps(result)
        })

    messages.append({"role": "user", "content": tool_results})
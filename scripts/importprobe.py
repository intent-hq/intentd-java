#!/usr/bin/env python3
"""agent.importableSessions.list / agent.importSession against the mock's Claude-style store
(needs MOCK_AGENT_BEHAVIOR with sessionImport {fork: true}): listing, query, paging, errors,
the import through session/fork with the replayed history, and the handoff note on the
first turn. Args: sock, scratch dir."""
import json
import os
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def write_session(root, cwd, sid, rows):
    d = os.path.join(root, "projects", "".join(c if c.isascii() and c.isalnum() else "-" for c in cwd))
    os.makedirs(d, exist_ok=True)
    with open(os.path.join(d, sid + ".jsonl"), "w") as f:
        for r in rows:
            f.write(json.dumps(r) + "\n")


def main():
    c = Conn(sys.argv[1])
    sub = Conn(sys.argv[1])
    sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
    res = lambda r: [r["error"]["code"], r["error"]["message"]] if "error" in r else r["result"]
    call = lambda m, **p: res(c.call(m, p))
    root = os.environ.get("CLAUDE_CONFIG_DIR") or os.path.join(os.environ["HOME"], ".claude")
    os.makedirs(sys.argv[2], exist_ok=True)
    src = tempfile.mkdtemp(dir=sys.argv[2])
    write_session(root, src, "sess-old", [
        {"type": "user", "cwd": src, "sessionId": "sess-old", "message": {"content": "List the files"}},
        {"type": "assistant", "sessionId": "sess-old", "message": {"content": [{"type": "text", "text": "Two files."}]}},
    ])
    time.sleep(1.1)
    write_session(root, src, "sess-bug", [
        {"type": "user", "cwd": src, "sessionId": "sess-bug", "message": {"content": "Fix the parser bug"}},
        {"type": "assistant", "sessionId": "sess-bug", "message": {"content": [{"type": "text", "text": "Fixed the parser."}]}},
        {"type": "ai-title", "aiTitle": "Parser bug"},
    ])
    page = call("agent.importableSessions.list", provider="mock", limit=1)
    page2 = call("agent.importableSessions.list", provider="mock", limit=1, cursor=page.get("nextCursor"))
    q = call("agent.importableSessions.list", provider="mock", query="PARSER")
    strip = lambda rows: [[r["provider"], r["sessionId"], r["title"], r["cwd"] == src] for r in rows]
    out = {
        "page": [strip(page["sessions"]), page["providers"], page.get("nextCursor")],
        "page2": [strip(page2["sessions"]), page2.get("nextCursor")],
        "query": strip(q["sessions"]),
        "errors": [
            call("agent.importableSessions.list", provider="nope"),
            call("agent.importableSessions.list", provider="mock", cursor="x"),
            call("agent.importableSessions.list", provider="mock", limit=0),
            call("agent.importableSessions.list", provider="mock", limit=500),
            call("agent.importableSessions.list", provider=3),
        ],
    }
    repo = tempfile.mkdtemp(dir=sys.argv[2])
    subprocess.run(["git", "init", "-q", "-b", "main", repo], check=True)
    ws = call("workspace.create", title="Imports", repositoryPath=repo, skipWorktree=True)["workspace"]["id"]
    out["importErrors"] = [
        call("agent.importSession", workspaceId=ws, provider="mock", sessionId=" "),
        call("agent.importSession", workspaceId=ws, provider="mock", sessionId="missing-session"),
        call("agent.importSession", workspaceId=ws, provider="nope", sessionId="x"),
    ]
    imp = call("agent.importSession", workspaceId=ws, provider="mock", sessionId="sess-bug")
    agent = imp["agent"]["id"] if isinstance(imp, dict) else None
    if agent:
        conv = call("agent.getConversation", agentId=agent, workspaceId=ws)["messages"]
        out["import"] = [imp["agent"]["name"], imp["forked"], imp["sessionId"].startswith("fork-"), imp["messageCount"],
                         [[m["role"], m["contentBlocks"][0].get("text")] for m in conv]]

        def turn(text):
            call("agent.sendMessage", agentId=agent, workspaceId=ws, content=text)
            deadline = time.time() + 60
            while time.time() < deadline and not any(e["event"]["data"].get("agentId") == agent for e in sub.events(0.5)):
                pass
            time.sleep(1)
            log = os.path.join(sys.argv[2], "prompts.jsonl")
            prompts = [json.loads(line) for line in open(log)] if os.path.exists(log) else []
            return prompts[-1]["text"] if prompts else ""

        first = turn("carry on")
        second = turn("and then")
        out["handoff"] = ["imported into Intent" in first, ("now live under " + repo) in first,
                          first.rstrip().endswith("carry on"), "imported into Intent" in second]
    else:
        out["import"] = imp
    print(json.dumps(out).replace(ws, "WS").replace(src, "SRC"))


if __name__ == "__main__":
    main()

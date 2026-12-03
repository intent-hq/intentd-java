#!/usr/bin/env python3
"""Agent change attribution: an ACP fs write in a git workspace records a tracked change (stage,
status, line stats, agent attribution), file-tracking.getChanges filters, getAgentLocks,
metrics.getAgentStats, file-tracking.stage / unstage (git index and row stage) and their errors, and an agent commit without files (only attributed paths, the Agent-Id trailer, rows moved to committed) the idle auto-commit of a ws.file.write and file-tracking.loadCommits.
Args: sock, scratch dir."""
import json
import os
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def main():
    c = Conn(sys.argv[1])
    sub = Conn(sys.argv[1])
    sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
    res = lambda r: [r["error"]["code"], r["error"]["message"]] if "error" in r else r["result"]
    call = lambda m, **p: res(c.call(m, p))
    os.makedirs(sys.argv[2], exist_ok=True)
    repo = tempfile.mkdtemp(dir=sys.argv[2])
    subprocess.run(["git", "init", "-q", "-b", "main", repo], check=True)
    subprocess.run(["git", "-C", repo, "config", "user.name", "Probe"], check=True)
    subprocess.run(["git", "-C", repo, "config", "user.email", "probe@example.com"], check=True)
    with open(os.path.join(repo, "README.md"), "w") as f:
        f.write("hello\n")
    subprocess.run(["git", "-C", repo, "add", "."], check=True)
    subprocess.run(["git", "-C", repo, "-c", "user.name=P", "-c", "user.email=p@example.com", "commit", "-q", "-m", "init"], check=True)
    ws = call("workspace.create", title="Tracked", repositoryPath=repo, skipWorktree=True)["workspace"]["id"]
    agent = call("agent.create", workspaceId=ws, provider="mock", name="Writer")["agent"]["id"]
    # Auto-commit off (after creating the agent, which would else be stamped skipAutoCommit):
    # the agent's idle would otherwise commit its write at once.
    call("workspace.setAutoCommit", workspaceId=ws, enabled=False)
    call("agent.sendMessage", agentId=agent, workspaceId=ws, content="fs-test now")
    deadline = time.time() + 60
    while time.time() < deadline and not any(e["event"]["data"].get("agentId") == agent for e in sub.events(0.5)):
        pass
    time.sleep(1.5)
    got = call("file-tracking.getChanges", workspaceId=ws)
    changes = got.get("changes", [])
    out = {"changes": [[ch["relativePath"], ch["stage"], ch["status"], ch["stats"], ch["attribution"]["agent"]["agentId"] == agent,
                        ch["file"].endswith("/notes/a.txt")] for ch in changes],
           "total": [got.get("totalCount"), got.get("truncated")],
           "filtered": [len(call("file-tracking.getChanges", workspaceId=ws, filter={"stage": "staged"})["changes"]),
                        len(call("file-tracking.getChanges", workspaceId=ws, filter={"agentId": "agent-nope"})["changes"]),
                        len(call("file-tracking.getChanges", workspaceId=ws, filter={"stage": ["unstaged"], "filePattern": "notes/"})["changes"])],
           "locks": call("file-tracking.getAgentLocks", workspaceId=ws),
           "stats": call("metrics.getAgentStats", agentId=agent),
           "noStats": call("metrics.getAgentStats", agentId="agent-nope")}
    out["stage"] = call("file-tracking.stage", workspaceId=ws, paths=["notes/a.txt"])
    out["afterStage"] = [ch["stage"] for ch in call("file-tracking.getChanges", workspaceId=ws)["changes"]]
    out["index"] = subprocess.run(["git", "-C", repo, "diff", "--cached", "--name-only"], capture_output=True, text=True).stdout.split()
    out["unstage"] = call("file-tracking.unstage", workspaceId=ws, paths="notes/a.txt")
    out["afterUnstage"] = [ch["stage"] for ch in call("file-tracking.getChanges", workspaceId=ws)["changes"]]
    out["errors"] = [call("file-tracking.stage", workspaceId=ws), call("file-tracking.stage", workspaceId=ws, paths=[" "])]
    locks_sub = Conn(sys.argv[1])
    locks_sub.call("events.subscribe", {"eventTypes": ["changes:agent-locks"]})
    call("workspace.setAutoCommit", workspaceId=ws, enabled=True)
    # Turning auto-commit on moves the locks snapshot: changes:agent-locks carries it.
    time.sleep(1.5)
    out["lockEvents"] = [[e["event"]["data"]["lockedFilePaths"], e["event"]["data"]["autoCommitEnabled"]] for e in locks_sub.events(1.0)]
    # An agent commit without files commits only its attributed paths, with the Agent-Id trailer.
    with open(os.path.join(repo, "unrelated.txt"), "w") as f:
        f.write("not the agent's\n")
    call("agent.sendMessage", agentId=agent, workspaceId=ws, content="wsapi-trackcommit now")
    deadline = time.time() + 60
    while time.time() < deadline and not any(e["event"]["data"].get("agentId") == agent for e in sub.events(0.5)):
        pass
    conv = call("agent.getConversation", agentId=agent, workspaceId=ws)["messages"]
    tool = [b.get("output") for m in conv if m["role"] == "assistant" for b in m["contentBlocks"] if "output" in b and b.get("type") != "text"]
    out["commit"] = tool[-1][0]["text"] if tool else ""
    log = subprocess.run(["git", "-C", repo, "log", "-1", "--format=%B"], capture_output=True, text=True).stdout
    out["trailer"] = ("Agent-Id: " + agent) in log
    out["committedRows"] = [[ch["relativePath"], ch["stage"]] for ch in call("file-tracking.getChanges", workspaceId=ws)["changes"]]
    out["stillDirty"] = subprocess.run(["git", "-C", repo, "status", "--porcelain"], capture_output=True, text=True).stdout.split()
    # Idle auto-commit: a ws.file.write by the agent is attributed and committed when its turn ends.
    call("agent.sendMessage", agentId=agent, workspaceId=ws, content="wsapi-trackauto now")
    deadline = time.time() + 60
    while time.time() < deadline and not any(e["event"]["data"].get("agentId") == agent for e in sub.events(0.5)):
        pass
    time.sleep(2)
    last = subprocess.run(["git", "-C", repo, "log", "-1", "--format=%s%n%b", "--name-only"], capture_output=True, text=True).stdout.split("\n")
    out["auto"] = [line for line in last if line and not line.startswith("Agent-Id")] + [any(line == "Agent-Id: " + agent for line in last)]
    out["autoRows"] = sorted([ch["relativePath"], ch["stage"]] for ch in call("file-tracking.getChanges", workspaceId=ws)["changes"])
    page = call("file-tracking.loadCommits", workspaceId=ws)
    out["commits"] = [[cm["message"], cm["isPushed"], cm.get("agentId") == agent] for cm in page["commits"]] + [page["nextToken"], page["boundarySha"]]
    first = call("file-tracking.loadCommits", workspaceId=ws, limit=1)
    second = call("file-tracking.loadCommits", workspaceId=ws, limit=1, nextToken=first["nextToken"])
    out["paged"] = [first["commits"][0]["message"], second["commits"][0]["message"], bool(first["nextToken"])]
    print(json.dumps(out).replace(ws, "WS").replace(agent, "AGENT"))


if __name__ == "__main__":
    main()

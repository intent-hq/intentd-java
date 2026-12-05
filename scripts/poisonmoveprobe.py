#!/usr/bin/env python3
"""agent.wakeOrCreate with a poisoned assignee (intentd agent_ops.rs migrate_queue_and_gc_poisoned_session, monorepo#847)
on a second daemon of the binary under test with the mock ACP agent behind a fake npx. The task's agent fails its first
prompt with a session-fatal error, so it is poisoned; a later message parks in its queue. wakeOrCreate creates a new
agent, moves the parked message onto it in order (with the context message), deletes the poisoned session
(agent:deleted) and drops it from the task's assignees. Args: binary, scratch dir."""
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import res  # noqa: E402
from workersprobe import fake_toolchain  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402


def texts(conv):
    # A message that waited long in the queue gets a "[SYSTEM NOTE] ... queued at" suffix; it is not compared.
    return [[m["role"], "".join(b.get("text") or "" for b in m["contentBlocks"] if b.get("type") == "text")
             .split("\n\n[SYSTEM NOTE]")[0][:60]] for m in conv]


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    binary = os.path.abspath(binary)
    d = os.path.join(scratch, "d")
    os.makedirs(os.path.join(d, "home"), exist_ok=True)
    bindir = os.path.join(scratch, "bin")
    fake_toolchain(bindir, os.path.join(scratch, "report"))
    behavior = {"response": "done", "promptRpcErrorAttempts": 1,
                "promptRpcError": {"code": -32603, "message": "Internal error",
                                   "data": {"details": "This conversation is broken. Please start a new session."}}}
    env = dict(os.environ)
    env.update({"PATH": bindir + os.pathsep + "/usr/bin:/bin", "HOME": os.path.join(d, "home"),
                "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"), "MOCK_AGENT_BEHAVIOR": json.dumps(behavior),
                "MOCK_AGENT_ATTEMPT_FILE": os.path.join(d, "attempts"), "INTENTD_FILE_WATCH": "0"})
    for k in ("INTENTD_TCP_PORT", "MOCK_AGENT_SESSION_MCP", "CLAUDE_CONFIG_DIR"):
        env.pop(k, None)
    log = open(os.path.join(scratch, "daemon.log"), "w")
    out = {}
    ids = {}
    proc, sock = start(binary, d, env, log)
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        ws = call("workspace.create", title="Poison")["workspace"]["id"]
        task = call("note.create", workspaceId=ws, title="Do it")["note"]["id"]
        call("task.markAsTask", workspaceId=ws, noteId=task, status="not_started")
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle", "agent:failed", "agent:deleted", "agent:queue:updated"]})
        sub.events(0.2)
        old = ids["OLD"] = call("agent.create", workspaceId=ws, provider="claude-code", name="Old", model="mock-model")["agent"]["id"]
        call("task.assignAgent", workspaceId=ws, noteId=task, agentId=old)

        def wait(agent, kinds, secs=60):
            seen = []
            deadline = time.time() + secs
            while time.time() < deadline:
                batch = [e["event"] for e in sub.events(0.3) if e["event"]["data"].get("agentId") == agent]
                seen.extend(batch)
                if any(e["type"] in kinds for e in batch):
                    break
            return seen

        call("agent.sendMessage", agentId=old, workspaceId=ws, content="first try")
        failed = wait(old, ("agent:failed", "agent:idle"))
        got = call("agent.get", agentId=old)["agent"]
        out["poisoned"] = [[e["type"] for e in failed if e["type"] in ("agent:failed", "agent:idle")][-1:], got.get("status"),
                           got.get("sessionCorrupted")]
        parked = call("agent.sendMessage", agentId=old, workspaceId=ws, content="parked follow-up")
        time.sleep(1)
        out["parked"] = [bool(parked.get("queued")) if isinstance(parked, dict) else parked,
                         [q.get("content") for q in call("agent.getQueue", agentId=old).get("queue", [])]]
        sub.events(0.2)
        w = call("agent.wakeOrCreate", workspaceId=ws, taskNoteId=task, contextMessage="context for the new agent",
                 model="mock-model", create={"provider": "claude-code"})
        new = ids["NEW"] = w.get("agentId") if isinstance(w, dict) else None
        out["wake"] = [w.get("action"), w.get("created"), w.get("cleanedUpAgentIds")] if isinstance(w, dict) else w
        seen = []
        deadline = time.time() + 60
        while time.time() < deadline:
            seen.extend(e["event"] for e in sub.events(0.3))
            convo = [m for m in call("agent.getConversation", agentId=new)["messages"]] if new else []
            if sum(1 for m in convo if m["role"] == "assistant") >= 2 and not call("agent.getQueue", agentId=new).get("queue"):
                break
        out["deleted"] = [e["data"].get("agentId") for e in seen if e["type"] == "agent:deleted"]
        out["oldGone"] = Conn(sock).call("agent.get", {"agentId": old}).get("error", {}).get("code")
        out["newConversation"] = texts(call("agent.getConversation", agentId=new)["messages"]) if new else None
        mine = call("task.getMyTask", workspaceId=ws, taskNoteId=task)
        mine = mine.get("result", mine) if isinstance(mine, dict) else mine
        out["assignees"] = mine.get("assignedAgents") if isinstance(mine, dict) else mine
    finally:
        stop(binary, d, proc)
    text = json.dumps(out)
    for k, v in ids.items():
        if v:
            text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()

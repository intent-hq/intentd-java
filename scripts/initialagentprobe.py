#!/usr/bin/env python3
"""workspace.create's initial agent (§5.1 "Initial-agent orchestration"): the agent session is always created
and flagged as the workspace's first agent, agent:created follows workspace:created, a trimmed prompt starts the
first turn (no prompt: no turn and no initialMessage), a bad provider or specialist fails before any workspace
effect, and an idempotent replay returns the same agent without a second one. Uses its own daemon.
Args: binary, scratch dir."""
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import res  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    d = os.path.join(scratch, "d")
    os.makedirs(os.path.join(d, "home"), exist_ok=True)
    log = open(os.path.join(scratch, "daemon.log"), "w")
    env = dict(os.environ)
    env.update({"PATH": "/usr/bin:/bin", "HOME": os.path.join(d, "home"), "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces")})
    proc, sock = start(binary, d, env, log)
    out = {}
    ids = {}
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["workspace:created", "agent:created", "agent:idle"]})
        sub.events(0.3)
        before = len(call("workspace.list")["workspaces"])
        out["errors"] = [call("workspace.create", title="Bad", initialAgent="go"),
                         call("workspace.create", title="Bad", initialAgent={"prompt": "x", "provider": "nope"}),
                         call("workspace.create", title="Bad", initialAgent={"prompt": "x", "provider": "mock", "model": "a:b"}),
                         call("workspace.create", title="Bad", initialAgent={"prompt": "x", "specialist": "no-such-specialist"})]
        # The known-provider and known-specialist lists depend on the host; keep the refusal itself.
        out["errors"] = [[e[0], e[1].split(" (known")[0]] + e[2:] if isinstance(e, list) else e for e in out["errors"]]
        out["noWorkspaceAfterErrors"] = len(call("workspace.list")["workspaces"]) == before
        created = call("workspace.create", title="Led", initialAgent={"prompt": "  hello there  ", "provider": "mock", "name": "Lead"},
                       idempotencyKey="initial-agent-probe-1")
        ws = ids["WS"] = created["workspace"]["id"]
        agent = created["initialAgent"]
        ids["AGENT"] = agent["id"]
        out["created"] = [list(created), agent["name"], agent["provider"], agent.get("metadata"), agent.get("isBackground", False)]
        got = []
        deadline = time.time() + 60
        while time.time() < deadline:
            batch = [e["event"] for e in sub.events(0.5)]
            got += batch
            if any(e["type"] == "agent:idle" for e in batch):
                break
        out["events"] = [e["type"] for e in got if e["type"] in ("workspace:created", "agent:created")][:2]
        conv = call("agent.getConversation", agentId=agent["id"])
        out["turn"] = [[m["role"], "".join(b.get("text", "") for b in m["contentBlocks"])] for m in conv["messages"]]
        session = call("agent.getSession", agentId=agent["id"])
        s = session.get("session", session.get("agent", session)) if isinstance(session, dict) else {}
        out["session"] = [s.get("initialMessage"), (s.get("metadata") or {}).get("isInitialAgent"), (s.get("metadata") or {}).get("isFirstWorkspaceAgent")]
        replay = call("workspace.create", title="Led", initialAgent={"prompt": "  hello there  ", "provider": "mock", "name": "Lead"},
                      idempotencyKey="initial-agent-probe-1")
        out["replay"] = [replay["workspace"]["id"] == ws, replay["initialAgent"]["id"] == agent["id"],
                         len(call("agent.list", workspaceId=ws)["agents"])]
        quiet = call("workspace.create", title="Quiet", initialAgent={"provider": "mock", "prompt": "   ",
                                                                      "metadata": {"initialMessage": "stale"}})
        ids["QUIET"] = quiet["workspace"]["id"]
        ids["QAGENT"] = quiet["initialAgent"]["id"]
        time.sleep(0.5)
        qs = call("agent.getSession", agentId=quiet["initialAgent"]["id"])
        qs = qs.get("session", qs.get("agent", qs)) if isinstance(qs, dict) else {}
        out["quiet"] = [len(call("agent.getConversation", agentId=quiet["initialAgent"]["id"])["messages"]), qs.get("initialMessage"),
                        qs.get("status")]
    finally:
        stop(binary, d, proc)
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()

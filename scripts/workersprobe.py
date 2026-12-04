#!/usr/bin/env python3
"""agent.workers.list / agent.workers.stop (PROTOCOL §5.5b). Part A, on the e2e daemon with the
mock provider: param errors, an unknown or foreign agent, the no-session snapshot, and the mock's
connection (provider unsupported) with its agent:workers-changed events. Part B starts a second
daemon whose claude-code provider runs the mock through a fake npx/node/claude toolchain (like
intentd's e2e_wss_agent_workers): the adapter identity matches the pin, initialize requests the AIR
asyncTasks extension, a backgrounded shell is listed as running and is stopped through
_session/async_task/stop. Args: sock, daemon binary, scratch dir."""
import json
import os
import shutil
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def res(r):
    return [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]


def mask(snap):
    if not isinstance(snap, dict):
        return snap
    out = dict(snap)
    for k in ("workspaceId", "agentId", "acpSessionId", "connectionGeneration"):
        if out.get(k) is not None:
            out[k] = "<" + k + ">"
    out["asOf"] = isinstance(out.get("asOf"), int)
    rows = []
    for w in out.get("workers", []):
        w = dict(w)
        w["identity"] = {k: ("<" + k + ">" if v is not None and k != "provider" and k != "asyncTaskId" else v)
                         for k, v in w["identity"].items()}
        w["firstObservedAt"] = isinstance(w["firstObservedAt"], int)
        w["observedAt"] = isinstance(w["observedAt"], int)
        rows.append(w)
    out["workers"] = rows
    return out


def until(sub, pred, timeout):
    got = []
    end = time.time() + timeout
    while time.time() < end:
        for e in sub.events(0.3):
            got.append(e["event"])
            if pred(e["event"]):
                return got
    return got


def part_a(sock):
    c = Conn(sock)
    sub = Conn(sock)
    sub.call("events.subscribe", {"eventTypes": ["agent:workers-changed", "agent:idle"]})
    call = lambda m, **p: res(c.call(m, p))
    ws = call("workspace.create", title="Workers")["workspace"]["id"]
    other = call("workspace.create", title="Workers other")["workspace"]["id"]
    agent = call("agent.create", workspaceId=ws, provider="mock", name="Worky")["agent"]["id"]
    out = {}
    out["errors"] = [
        call("agent.workers.list"), call("agent.workers.list", workspaceId=ws),
        call("agent.workers.list", workspaceId="x" * 257, agentId=agent),
        call("agent.workers.list", workspaceId=ws, agentId="a\u0001b"),
        call("agent.workers.list", workspaceId=other, agentId=agent),
        call("agent.workers.list", workspaceId=ws, agentId="no-such-agent"),
        call("agent.workers.stop", workspaceId=ws, agentId=agent, connectionGeneration="g"),
        call("agent.workers.stop", workspaceId=ws, agentId=agent, connectionGeneration="g", asyncTaskId=""),
        call("agent.workers.stop", workspaceId=ws, agentId=agent, connectionGeneration="g", asyncTaskId="t"),
    ]
    out["noSession"] = mask(call("agent.workers.list", workspaceId=ws, agentId=agent))
    call("agent.sendMessage", agentId=agent, workspaceId=ws, content="hello workers")
    events = until(sub, lambda e: e["type"] == "agent:idle", 30)
    changed = [mask(e["data"]) for e in events if e["type"] == "agent:workers-changed"]
    out["mockEvents"] = [[s["support"], s["acpSessionId"] is not None, s["connectionGeneration"] is not None]
                         for s in changed]
    live = call("agent.workers.list", workspaceId=ws, agentId=agent)
    out["mockLive"] = mask(live)
    out["mockStop"] = call("agent.workers.stop", workspaceId=ws, agentId=agent,
                           connectionGeneration=live["connectionGeneration"], asyncTaskId="bg-1")
    return out, agent


def fake_toolchain(bindir, report):
    node = shutil.which("node")
    os.makedirs(bindir, exist_ok=True)
    files = {
        "claude": "#!/bin/sh\nprintf '%s\\n' \"$*\" >> '" + report + ".cli'\n"
                  "[ \"$#\" = 1 ] && [ \"$1\" = --version ] || exit 91\nprintf '%s\\n' '2.1.309'\n",
        "node": "#!/bin/sh\nexec '" + node + "' \"$@\"\n",
        "npx": "#!/bin/sh\nif [ \"$1\" = --version ]; then\n  echo '10.9.2'\n  exit 0\nfi\nexec '" + node + "' '"
               + os.path.join(ROOT, "scripts", "mock-acp-agent.mjs") + "'\n",
    }
    for name, body in files.items():
        path = os.path.join(bindir, name)
        with open(path, "w") as fh:
            fh.write(body)
        os.chmod(path, 0o755)


def part_b(binary, scratch):
    d2 = os.path.join(scratch, "d2")
    os.makedirs(os.path.join(d2, "home"), exist_ok=True)
    bindir = os.path.join(scratch, "bin")
    fake_toolchain(bindir, os.path.join(scratch, "report"))
    behavior = {"response": "Started the background shell.",
                "agentInfo": {"name": "@agentclientprotocol/claude-agent-acp", "version": "0.95.0"},
                "asyncTasks": {"spawnOn": "BG-SPAWN", "command": "sleep 300"}}
    env = dict(os.environ)
    env.update({
        "PATH": bindir + os.pathsep + env.get("PATH", ""),
        "HOME": os.path.join(d2, "home"),
        "INTENTD_WORKSPACES_DIR": os.path.join(d2, "workspaces"),
        "MOCK_AGENT_BEHAVIOR": json.dumps(behavior),
        "MOCK_AGENT_STOP_LOG": os.path.join(scratch, "stop.log"),
        "MOCK_AGENT_INIT_LOG": os.path.join(scratch, "init.log"),
    })
    for k in ("INTENTD_TCP_PORT", "MOCK_AGENT_SESSION_MCP"):
        env.pop(k, None)
    log = open(os.path.join(scratch, "d2.log"), "w")
    proc = subprocess.Popen([binary, "--data-dir", d2, "serve"], env=env, stdout=log, stderr=subprocess.STDOUT)
    sock = os.path.join(d2, "intentd.sock")
    for _ in range(200):
        if os.path.exists(sock):
            break
        time.sleep(0.05)
    out = {}
    try:
        c = Conn(sock)
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["agent:workers-changed", "agent:idle",
                                                     "workspace:backgroundTasksRunning-changed"]})
        call = lambda m, **p: res(c.call(m, p))
        ws = call("workspace.create", title="Workers B")["workspace"]["id"]
        agent = call("agent.create", workspaceId=ws, provider="claude-code", name="Claude Worky",
                     model="mock-model")
        if not isinstance(agent, dict):
            out["create"] = agent
            return out
        agent = agent["agent"]["id"]
        call("agent.sendMessage", agentId=agent, workspaceId=ws, content="please BG-SPAWN now")
        events = until(sub, lambda e: e["type"] == "agent:idle", 60)
        changed = [e["data"] for e in events if e["type"] == "agent:workers-changed"]
        out["events"] = [[s["support"], s["continuity"], [w["providerState"] for w in s["workers"]]] for s in changed]
        out["rollup"] = [e["data"]["backgroundTasksRunning"] for e in events
                         if e["type"] == "workspace:backgroundTasksRunning-changed"]
        live = call("agent.workers.list", workspaceId=ws, agentId=agent)
        out["running"] = mask(live)
        wsrow = call("workspace.get", workspaceId=ws)
        out["workspaceFlag"] = (wsrow.get("workspace") or wsrow).get("backgroundTasksRunning")
        gen = live.get("connectionGeneration") if isinstance(live, dict) else None
        out["stopWrongGeneration"] = call("agent.workers.stop", workspaceId=ws, agentId=agent,
                                          connectionGeneration="other-gen", asyncTaskId="bg-1")
        out["stop"] = call("agent.workers.stop", workspaceId=ws, agentId=agent, connectionGeneration=gen,
                           asyncTaskId="bg-1")
        after = until(sub, lambda e: e["type"] == "workspace:backgroundTasksRunning-changed", 5)
        out["afterStop"] = [mask(call("agent.workers.list", workspaceId=ws, agentId=agent))["workers"],
                            [e["data"]["backgroundTasksRunning"] for e in after
                             if e["type"] == "workspace:backgroundTasksRunning-changed"]]
        out["stopAgain"] = call("agent.workers.stop", workspaceId=ws, agentId=agent, connectionGeneration=gen,
                                asyncTaskId="bg-1")
        try:
            out["stopLog"] = [json.loads(line) for line in open(os.path.join(scratch, "stop.log"))]
        except OSError:
            out["stopLog"] = None
        try:
            inits = [json.loads(line) for line in open(os.path.join(scratch, "init.log"))]
            out["initMeta"] = [(i.get("clientCapabilities") or i.get("params", {}).get("clientCapabilities") or {}).get("_meta")
                               for i in inits]
        except OSError:
            out["initMeta"] = None
        call("agent.delete", agentId=agent, workspaceId=ws)
        released = until(sub, lambda e: e["type"] == "agent:workers-changed", 5)
        out["released"] = [mask(e["data"])["support"] for e in released if e["type"] == "agent:workers-changed"]
    finally:
        subprocess.run([binary, "--data-dir", d2, "stop"], capture_output=True)
        try:
            proc.wait(10)
        except subprocess.TimeoutExpired:
            proc.kill()
    return out


def main():
    out, agent = part_a(sys.argv[1])
    scratch = sys.argv[3]
    os.makedirs(scratch, exist_ok=True)
    out.update(part_b(sys.argv[2], scratch))
    print(json.dumps(out).replace(agent, "AGENT"))


if __name__ == "__main__":
    main()

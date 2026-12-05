#!/usr/bin/env python3
"""PR monitor hand-off, adoption, the shared PR cache and the forge rate-limit pause (intentd pr_monitor.rs
pr_monitor_try_register / classify_pr_monitor_holder / pr_monitor_sub_agent_hint_op / read_pr, rate_limit.rs) on a
second daemon of the binary under test against a loopback GitHub stub. A parent's child monitors a PR while it still
waits on a hook: the parent's ws.pr.monitor is refused naming the child to watch (watchAgentId) and its ws.pr.snapshot
carries subAgentMonitor. Once the child settles, the parent's retry adopts the monitor (adoptedFrom) and the child gets
a `transferred` wake. A deleted owner's monitor is adopted without a wake. Two snapshots of one PR within
prCache.maxAgeSeconds cost one PR read. A rate-limited registration is kept without a baseline (requirements null,
pausedUntil, the pause in lastError), the snapshot names the pause, and the app's automatic pr.refresh is
skipped while an explicit one still reads. Args: binary, scratch dir."""
import json
import os
import re
import shutil
import subprocess
import sys
import threading
import time
from http.server import ThreadingHTTPServer

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import githubprobe  # noqa: E402
from eventprobe import Conn  # noqa: E402
from machineprobe import res  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402

GENV = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}
HEAD = "c" * 40
STATE = {"limited": False, "reads": {}}
BASE_ROUTE = githubprobe.route


def code(body):
    return "const out = await (async () => {" + body + "})();\nreturn 'PAN<' + JSON.stringify(out) + '>PA';"


RULES = {
    "mk-child": "const r = await ws.agent.create('Child', 'hello child', { provider: 'mock' }); return r.agentId || r.id || r;",
    "mon-21": "return await ws.pr.monitor(21);",
    "mon-22": "return await ws.pr.monitor(22);",
    "mon-24": "const r = await ws.pr.monitor(24); return { ok: r.ok, requirements: r.requirements, paused: typeof r.pausedUntil, "
              "lastError: (r.monitor.lastError || '').replace(/until .*/, 'until T'), rowPaused: typeof r.monitor.pausedUntil };",
    "hook-on": "const h = await ws.hook.schedule({ name: 'wait', code: 'return { dispatch: false };', delayMs: 3600000, ttlMs: 7200000 });"
               " return 'scheduled';",
    "hook-off": "const hs = await ws.hook.list(); for (const h of (hs.hooks || hs)) { await ws.hook.cancel(h.id || h.hookId); } return 'cancelled';",
    "snap-21": "const s = await ws.pr.snapshot(21); return s.subAgentMonitor ?? null;",
    "snap-23": "const a = await ws.pr.snapshot(23); const b = await ws.pr.snapshot(23); return [a.state, b.state, typeof b.pausedUntil];",
}


def route(method, path, q, body):
    m = re.fullmatch(r"/repos/o/adopt/pulls/(\d+)", path)
    if m:
        n = int(m.group(1))
        STATE["reads"][n] = STATE["reads"].get(n, 0) + 1
        if STATE["limited"]:
            return 403, {"message": "API rate limit exceeded for user"}, {}
        return 200, githubprobe.pull(n, html_url=f"https://github.com/o/adopt/pull/{n}", head={"ref": "feat", "sha": HEAD},
                                     base={"ref": "main", "sha": "b" * 40}), {}
    if path == "/rate_limit":
        if STATE["limited"]:
            return 200, {"resources": {"core": {"limit": 5000, "remaining": 0, "reset": int(time.time()) + 600}}}, {}
        return 200, {"resources": {"core": {"limit": 5000, "remaining": 4999, "reset": int(time.time()) + 3600}}}, {}
    if path == "/graphql":
        return 200, {"errors": [{"message": "Something went wrong"}]}, {}
    if path.endswith("/reviews") or path.endswith("/comments") or path.startswith("/repos/o/adopt/rules/branches/"):
        return 200, [], {}
    if path.startswith("/repos/o/adopt/commits/") and path.endswith("/check-runs"):
        return 200, {"check_runs": []}, {}
    if path == "/repos/o/adopt/pulls":
        return 200, [], {}
    return BASE_ROUTE(method, path, q, body)


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    binary = os.path.abspath(binary)
    repo = os.path.join(scratch, "repo")
    subprocess.run(["git", "init", "-q", "-b", "main", repo], env=GENV, check=True)
    githubprobe.route = route
    srv = ThreadingHTTPServer(("127.0.0.1", 0), githubprobe.Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    d = os.path.join(scratch, "d")
    os.makedirs(os.path.join(d, "home"), exist_ok=True)
    bindir = os.path.join(scratch, "bin")
    os.makedirs(bindir)
    with open(os.path.join(bindir, "node"), "w") as f:
        f.write("#!/bin/sh\nexec '" + shutil.which("node") + "' \"$@\"\n")
    os.chmod(os.path.join(bindir, "node"), 0o755)
    base = "http://127.0.0.1:%d" % srv.server_address[1]
    rules = [{"ifPromptContains": k + " ", "response": "done", "emitToolBlocks": True,
              "toolCalls": [{"name": "workspace_api", "arguments": {"summary": k, "code": code(v)}}]} for k, v in RULES.items()]
    env = dict(os.environ)
    env.update({"PATH": bindir + ":/usr/bin:/bin", "HOME": os.path.join(d, "home"), "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"),
                "INTENTD_FILE_WATCH": "0", "INTENTD_MCP_BRIDGE_EXE": binary, "INTENTD_GITHUB_API_BASE_URI": base,
                "INTENTD_GITHUB_LOGIN_BASE_URI": base, "GITHUB_TOKEN": "fake-adopt-token",
                "MOCK_AGENT_BEHAVIOR": json.dumps({"response": "ok", "rules": rules})})
    for k in ("INTENTD_TCP_PORT", "MOCK_AGENT_SESSION_MCP", "CLAUDE_CONFIG_DIR", "GH_TOKEN"):
        env.pop(k, None)
    log = open(os.path.join(scratch, "daemon.log"), "w")
    out = {}
    proc, sock = start(binary, d, env, log)
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        ws = call("workspace.create", title="Adopt", repositoryPath=repo, skipWorktree=True, repositoryOwner="o",
                  repositoryName="adopt")["workspace"]["id"]
        parent = call("agent.create", workspaceId=ws, provider="mock", name="Parent")["agent"]["id"]
        other = call("agent.create", workspaceId=ws, provider="mock", name="Other")["agent"]["id"]
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
        sub.events(0.2)
        names = {parent: "PARENT", other: "OTHER"}

        def scrub(v):
            text = json.dumps(v)
            for k, n in names.items():
                text = text.replace(k, n)
            return json.loads(text)

        def turn(agent, text):
            call("agent.sendMessage", agentId=agent, workspaceId=ws, content=text + " now")
            deadline = time.time() + 90
            while time.time() < deadline:
                if any(e["event"]["data"].get("agentId") == agent for e in sub.events(0.5)):
                    break
            conv = call("agent.getConversation", agentId=agent, workspaceId=ws)
            if not isinstance(conv, dict):
                return {"convError": conv, "agent": agent}
            conv = conv["messages"]
            found = [f for f in re.findall(r"PAN<(.*?)>PA", json.dumps(conv)) if not f.startswith("' +")]
            if not found:
                return {"missing": json.dumps(conv)[-1500:]}
            text = found[-1]
            for _ in range(3):
                try:
                    return json.loads(text) if text.startswith('"agent-') else scrub(json.loads(text))
                except json.JSONDecodeError:
                    text = json.loads('"' + text + '"')
            return text

        child = turn(parent, "mk-child")
        if not isinstance(child, str):
            print(json.dumps({"mkChild": child}))
            return
        names[child] = "CHILD"
        out["hookOn"] = turn(child, "hook-on")
        r = turn(child, "mon-21")
        out["childMonitor"] = [r.get("ok"), r.get("monitor", {}).get("agentId")]
        r = turn(parent, "mon-21")
        out["refused"] = [r.get("ok"), r.get("reason"), r.get("ownerAgentId"), r.get("ownerAgentName"), r.get("watchAgentId"),
                          r.get("instruction", "")[:120], "retry ws.pr.monitor once the sub-agent settles" in r.get("instruction", "")]
        out["hint"] = turn(parent, "snap-21")
        out["otherRefused"] = (lambda x: [x.get("ok"), x.get("watchAgentId"), x.get("instruction", "")[:60]])(turn(other, "mon-21"))
        turn(child, "hook-off")
        r = turn(parent, "mon-21")
        out["adopted"] = [r.get("ok"), r.get("adoptedFrom"), r.get("monitor", {}).get("agentId"), (r.get("requirements") or {}).get("state")]
        conv = call("agent.getConversation", agentId=child, workspaceId=ws)
        if not isinstance(conv, dict):
            print(json.dumps({"childConv": conv, **out}))
            return
        conv = conv["messages"]
        wakes = [m for m in conv if m["role"] == "user" and "took over this monitor" in json.dumps(m)]
        out["transferWake"] = [len(wakes), scrub((wakes[-1].get("metadata") or {}) if wakes else None)]
        out["hintAfter"] = turn(parent, "snap-21")
        # A retired owner's monitor is adopted without a wake.
        turn(other, "mon-22")
        out["retire"] = (lambda x: x if isinstance(x, list) else "ok")(call("agent.retire", agentId=other, workspaceId=ws))
        r = turn(parent, "mon-22")
        out["orphan"] = [r.get("ok"), r.get("adoptedFrom"), r.get("monitor", {}).get("agentId")]
        before = STATE["reads"].get(23, 0)
        out["cache"] = turn(parent, "snap-23") + [STATE["reads"].get(23, 0) - before]
        STATE["limited"] = True
        out["limited"] = turn(parent, "mon-24")
        out["limitedSnapshot"] = turn(parent, "snap-23")
        # The app's automatic refresh shares the pause (skipped); an explicit refresh is not gated.
        auto = call("pr.refresh", workspaceId=ws, automatic=True)
        explicit = call("pr.refresh", workspaceId=ws)
        out["refresh"] = [auto.get("outcome") if isinstance(auto, dict) else auto,
                          explicit.get("outcome") if isinstance(explicit, dict) else explicit]
        mons = call("prMonitor.list", workspaceId=ws)["monitors"]
        out["listPaused"] = sorted([m["prNumber"], m["state"], "pausedUntil" in m] for m in mons)
    finally:
        stop(binary, d, proc)
        srv.shutdown()
    print(json.dumps(out))


if __name__ == "__main__":
    main()

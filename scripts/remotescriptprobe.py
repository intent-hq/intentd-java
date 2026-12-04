#!/usr/bin/env python3
"""A remote agent's saved scripts (scripts.md "Scripts of remote agents"; node-link.md "Saved scripts (nodeProtocol 8)"):
the definitions stay on backend B, the agent's runs execute on machine A in its checkout. Formerly: A remote agent's workspace API (workspace-routing.md "Remote agents on the executor link"; node-link.md
"Workspace API on the machine") between two daemons on loopback: backend B places a mock agent on machine A
whose turn runs workspace_api code on A. File, host and git.commit calls run in the agent's checkout on A;
notes, the workspace details and the status message are forwarded to B over the link as workspace.call
requests; ws.app, secondary git roots, saved scripts and secrets are refused with remote-agent-unsupported.
Args: binary, scratch dir."""
import json
import os
import re
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import daemon, res  # noqa: E402
from workersrestartprobe import stop  # noqa: E402

CODE = r"""
const out = {};
const c = await ws.script.create('hello', 'echo hi; pwd | grep -c /checkout; echo "var=$MY_VAR"', 'command', { env: { MY_VAR: 'set' } });
const r = await ws.script.run(c.id, { timeoutSeconds: 30 });
out.run = [r.exitCode, r.output, r.timedOut || false];
const st = await ws.script.status(c.id);
out.status = [st.status, st.exitCode, typeof st.runId];
const svc = await ws.script.create('svc', 'echo serving; exec sleep 30', 'service');
const started = await ws.script.start(svc.id);
out.started = [started.ok, typeof started.runId];
await ws.host.exec({ command: 'sleep', args: ['1.5'] });
const live = await ws.script.status(svc.id);
out.svc = [live.status, typeof live.pid];
out.svcOut = await ws.script.output(svc.id);
await ws.script.stop(svc.id);
out.stopped = (await ws.script.status(svc.id)).status;
for (const [k, f] of Object.entries({
  monitor: () => ws.script.monitor(svc.id),
  other: () => ws.script.status(c.id, { remoteAgentId: 'agent-someone-else' }),
  unknown: () => ws.script.status('no-such-script'),
})) {
  try { await f(); out[k] = 'no error'; } catch (e) { out[k] = String(e.message || e).slice(0, 140); }
}
out.ids = [c.id, svc.id];
return 'R' + 'SC<' + JSON.stringify(out) + '>SC';
"""


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    log = open(os.path.join(scratch, "daemons.log"), "w")
    os.environ["INTENTD_MCP_BRIDGE_EXE"] = binary
    os.environ["MOCK_AGENT_BEHAVIOR"] = json.dumps({"response": "Hi there.", "rules": [{
        "ifPromptContains": "scripts-remote", "response": "remote scripts done", "emitToolBlocks": True,
        "toolCalls": [{"name": "workspace_api", "arguments": {"summary": "remote api", "code": CODE}}]}]})
    out = {}
    ids = {}
    genv = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}
    repo = os.path.join(scratch, "repo")
    subprocess.run(["git", "init", "-q", "-b", "main", repo], env=genv, check=True)
    with open(os.path.join(repo, "README.md"), "w") as f:
        f.write("remote\n")
    subprocess.run(["git", "-C", repo, "add", "."], env=genv, check=True)
    subprocess.run(["git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", "init"], env=genv, check=True)
    da, _, pa, sa = daemon(binary, scratch, "a", log)
    db, _, pb, sb = daemon(binary, scratch, "b", log)
    try:
        a = lambda m, **p: res(Conn(sa).call(m, p))
        b = lambda m, **p: res(Conn(sb).call(m, p))
        info = b("remoteMachines.backendInfo")
        mint = a("executor.mint", backendId=info["backendId"], backendName="Backend B")
        ids["MACHINE"] = mint["machine"]["daemonId"]
        b("remoteMachines.add", machineId=ids["MACHINE"], name="Machine A", hosts=["127.0.0.1"], port=a("system.status")["port"],
          fingerprint=a("server.pairingInfo")["certFingerprint"], credentialId=mint["credentialId"], token=mint["token"])
        ws = ids["WS"] = b("workspace.create", title="Remote work", repositoryPath=repo)["workspace"]["id"]
        created = b("agent.create", workspaceId=ws, provider="mock", name="Far", placement={"target": "remote"})
        if isinstance(created, list):
            raise SystemExit("create failed: " + json.dumps(created))
        agent = ids["AGENT"] = created["agent"]["id"]
        sub = Conn(sb)
        sub.call("events.subscribe", {"eventTypes": ["agent:*", "note:*", "workspace:*"]})
        sub.events(0.3)
        b("agent.sendMessage", agentId=agent, workspaceId=ws, content="scripts-remote please")
        got = []
        deadline = time.time() + 120
        while time.time() < deadline:
            batch = [e["event"] for e in sub.events(0.5)]
            got += batch
            if any(e["type"] == "agent:idle" for e in batch):
                break
        conv = json.dumps(b("agent.getConversation", agentId=agent))
        m = re.search(r"RSC<(.*?)>SC", conv)
        result = {}
        if m:
            text = m.group(1)
            for _ in range(3):
                try:
                    result = json.loads(text)
                    break
                except json.JSONDecodeError:
                    text = json.loads('"' + text + '"')
        else:
            result = {"missing": conv[-600:]}
        out["machine"] = {k: v for k, v in result.items() if k != "ids"}
        sids = result.get("ids", [])
        for n, sid in enumerate(sids):
            ids["SCRIPT%d" % (n + 1)] = sid
        rows = {r["id"]: r for r in b("script.list", workspaceId=ws)["scripts"]}
        out["rows"] = [[[m["remoteAgentId"] == agent, m["nodeId"] == ids["MACHINE"], m["runtime"]["status"], m.get("lastRun", {}).get("outcome")]
                        for m in rows[sid].get("machineRuns", [])] + [rows[sid]["runtime"]["status"]] for sid in sids if sid in rows]
        out["homeOutput"] = [b("script.output", workspaceId=ws, scriptId=sid) for sid in sids[:1]]
        # The app addresses an existing machine run by remoteAgentId; it cannot start one.
        app = []
        for sid in sids[:1]:
            st = b("script.status", workspaceId=ws, scriptId=sid, remoteAgentId=agent)
            app.append(st.get("status") if isinstance(st, dict) else st)
            out_text = b("script.output", workspaceId=ws, scriptId=sid, remoteAgentId=agent)
            app.append("var=set" in out_text if isinstance(out_text, str) else out_text)
            app.append(b("script.start", workspaceId=ws, scriptId=sid, remoteAgentId=agent))
            app.append(b("script.status", workspaceId=ws, scriptId=sid, remoteAgentId="agent-unknown"))
        out["app"] = app
        b("script.remove", workspaceId=ws, scriptId=sids[0]) if sids else None
        out["afterRemove"] = sorted(r["id"] == (sids[1] if len(sids) > 1 else "") for r in b("script.list", workspaceId=ws)["scripts"])
    finally:
        stop(binary, da, pa)
        stop(binary, db, pb)
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()

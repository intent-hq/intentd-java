#!/usr/bin/env python3
"""A remote agent's workspace API (workspace-routing.md "Remote agents on the executor link"; node-link.md
"Workspace API on the machine") between two daemons on loopback: backend B places a mock agent on machine A
whose turn runs workspace_api code on A. File, host and git.commit calls run in the agent's checkout on A;
notes, the workspace details and the status message are forwarded to B over the link as workspace.call
requests; ws.app, secondary git roots, saved scripts and secrets (below their protocols) are refused with remote-agent-unsupported.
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
const info = await ws.workspace.info();
out.info = [info.id, info.path.endsWith('/checkout')];
out.write = await ws.file.write('notes/a.txt', 'from remote\n');
out.read = await ws.file.read('notes/a.txt');
out.list = await ws.file.list('notes');
const ex = await ws.host.exec({ command: 'cat', args: ['notes/a.txt'] });
out.exec = [ex.exitCode, ex.stdout];
await ws.file.write('stray.txt', 'not named\n');
await ws.host.exec({ command: 'git', args: ['add', 'stray.txt'] });
const c = await ws.git.commit('remote commit', { files: ['notes/a.txt'] });
out.commit = [c.ok, c.files, c.fileCount, c.pushed, /^[0-9a-f]{40}$/.test(c.hash)];
const left = await ws.host.exec({ command: 'git', args: ['status', '--porcelain'] });
out.stillStaged = left.stdout.trim();
const n = await ws.note.create('From afar', 'written on the machine');
out.note = typeof n === 'object' ? Object.keys(n).sort() : n;
const d = await ws.workspace.details();
out.details = [d.title, d.status];
out.status = await ws.workspace.setStatusMessage('Working remotely');
out.roots = await ws.git.listRoots();
const refused = {};
for (const [k, f] of Object.entries({
  app: () => ws.app.workspaces.list({}),
  registerRoot: () => ws.git.registerRoot('/tmp'),
  commitRoot: () => ws.git.commit('x', { gitRootId: 'r1' }),
  script: () => ws.script.list(),
  secret: () => ws.secret.list(),
})) {
  try { await f(); refused[k] = 'no error'; } catch (e) { refused[k] = String(e.message || e).slice(0, 160); }
}
out.refused = refused;
return 'R' + 'WA<' + JSON.stringify(out) + '>WA';
"""


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    log = open(os.path.join(scratch, "daemons.log"), "w")
    os.environ["INTENTD_MCP_BRIDGE_EXE"] = binary
    os.environ["MOCK_AGENT_BEHAVIOR"] = json.dumps({"response": "Hi there.", "rules": [{
        "ifPromptContains": "wsapi-remote", "response": "remote api done", "emitToolBlocks": True,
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
        b("agent.sendMessage", agentId=agent, workspaceId=ws, content="wsapi-remote please")
        got = []
        deadline = time.time() + 120
        while time.time() < deadline:
            batch = [e["event"] for e in sub.events(0.5)]
            got += batch
            if any(e["type"] == "agent:idle" for e in batch):
                break
        conv = json.dumps(b("agent.getConversation", agentId=agent))
        m = re.search(r"RWA<(.*?)>WA", conv)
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
        for k in ["info", "write", "read", "list", "exec", "commit", "stillStaged", "note", "details", "status", "roots", "refused"]:
            out[k] = result.get(k, result if k == "info" else None)
        out["backendNote"] = [n["title"] for n in b("note.list", workspaceId=ws).get("notes", []) if n["title"] == "From afar"]
        out["backendStatus"] = b("workspace.get", workspaceId=ws)["workspace"].get("statusMessage")
        out["events"] = sorted({e["type"] for e in got if e["type"] in ("note:created", "workspace:updated")})
        head = subprocess.run(["git", "-C", repo, "show", "--name-only", "--format=%s",
                               "refs/intent/ws/%s/agents/%s/head" % (ws, agent)], env=genv, capture_output=True, text=True).stdout.split()
        out["headRef"] = head
    finally:
        stop(binary, da, pa)
        stop(binary, db, pb)
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()

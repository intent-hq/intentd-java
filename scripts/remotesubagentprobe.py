#!/usr/bin/env python3
"""Sub-agents of remote agents (nodes.md "Sub-agents of remote agents"): a remote agent on machine A creates a
sub-agent through ws.agent.create with no placement, and backend B places it on A (its parent's machine) as
{ target: remote, nodeId: A }, where on nodeProtocol 13 it works in its parent's checkout (no checkout or refs of its
own); with placement { target: local } the child runs on B; with placement { target: remote, nodeId: C } it runs on
machine C from the owner's head and wip, which A pushes on request (pushWip). Args: binary, scratch dir."""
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
const kid = await ws.agent.create('Kid', 'hello there', { provider: 'mock' });
out.kid = [kid.ok, typeof kid.id, String(kid.text || '').slice(0, 160)];
let local; try { const l = await ws.agent.create('Home', 'hello there', { provider: 'mock', placement: { target: 'local' } }); local = [l.ok, typeof l.id]; } catch (e) { local = String(e.message).slice(0, 200); }
out.local = local;
const otherNode = (await ws.note.read((await ws.note.list()).find(n => n.title === 'Other machine').id)).rawContent.trim();
let other; try { const o = await ws.agent.create('Other', 'hello there', { provider: 'mock', placement: { target: 'remote', nodeId: otherNode } }); other = [o.ok, typeof o.id]; } catch (e) { other = String(e.message).slice(0, 200); }
out.other = other;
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
    dc, _, pc, sc = daemon(binary, scratch, "c", log)
    try:
        a = lambda m, **p: res(Conn(sa).call(m, p))
        b = lambda m, **p: res(Conn(sb).call(m, p))
        info = b("remoteMachines.backendInfo")
        mint = a("executor.mint", backendId=info["backendId"], backendName="Backend B")
        ids["MACHINE"] = mint["machine"]["daemonId"]
        b("remoteMachines.add", machineId=ids["MACHINE"], name="Machine A", hosts=["127.0.0.1"], port=a("system.status")["port"],
          fingerprint=a("server.pairingInfo")["certFingerprint"], credentialId=mint["credentialId"], token=mint["token"])
        c = lambda m, **p: res(Conn(sc).call(m, p))
        mint2 = c("executor.mint", backendId=info["backendId"], backendName="Backend B")
        ids["OTHER"] = mint2["machine"]["daemonId"]
        b("remoteMachines.add", machineId=ids["OTHER"], name="Machine C", hosts=["127.0.0.1"], port=c("system.status")["port"],
          fingerprint=c("server.pairingInfo")["certFingerprint"], credentialId=mint2["credentialId"], token=mint2["token"])
        b("remoteMachines.setOrder", order=[{"kind": "machine", "nodeId": ids["MACHINE"]}, {"kind": "local"},
                                           {"kind": "machine", "nodeId": ids["OTHER"]}])
        ws = ids["WS"] = b("workspace.create", title="Remote work", repositoryPath=repo)["workspace"]["id"]
        b("note.create", workspaceId=ws, title="Other machine", content=ids["OTHER"])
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
        out.update(result)
        time.sleep(1)
        out["children"] = sorted([x["name"], x.get("nodeName", "backend"), (x.get("placement") or {}).get("target")] for x in b("agent.list", workspaceId=ws)["agents"])
        # nodeProtocol 13: the child on its parent's machine works in the parent's checkout.
        named = {x["name"]: x["id"] for x in b("agent.list", workspaceId=ws)["agents"]}
        kid, other = named["Kid"], named.get("Other")

        def replied(aid):
            deadline = time.time() + 60
            while time.time() < deadline:
                if any(m["role"] == "assistant" for m in b("agent.getConversation", agentId=aid)["messages"]):
                    return True
                time.sleep(0.5)
            return False

        def has_checkout(root, aid):
            return any(os.path.isdir(os.path.join(dp, d, aid, "checkout")) for dp, dn, fn in os.walk(root) for d in dn if d == "agents")

        out["kidTurn"] = replied(kid)
        out["checkouts"] = [has_checkout(da, agent), has_checkout(da, kid)]
        # A child on another machine starts from the owner's pushed head (pushWip), in its own checkout there.
        out["otherTurn"] = [bool(other) and replied(other), bool(other) and has_checkout(dc, other)]
        refs = subprocess.run(["git", "-C", repo, "for-each-ref", "--format=%(refname)", "refs/intent/"], env=genv, capture_output=True, text=True).stdout.split()
        # The kid owns no refs; the owner's pushWip head and wip seed the other machine's child (base and wip).
        out["refs"] = [sorted(r.rsplit("/", 1)[1] for r in refs if "/" + x + "/" in r) for x in (kid, agent, other or "-")]
    finally:
        stop(binary, da, pa)
        stop(binary, db, pb)
        stop(binary, dc, pc)
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()

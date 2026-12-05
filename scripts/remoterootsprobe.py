#!/usr/bin/env python3
"""A remote agent's ws.git.listRoots (intentd intent-svc-remote rpc.rs machine_roots, intent-hq/intent#8692) between two
daemons on loopback. Backend B's workspace has a populated submodule mods/lib (carried in the remote agent's pins) and
a plain repository inside the checkout; a local agent registers both as git roots. The remote agent's listRoots lists
only the carried submodule, its path made absolute in the machine's own checkout and its branch read there; the plain
repository stays on the backend. Args: binary, scratch dir."""
import json
import os
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import daemon, res  # noqa: E402
from workersrestartprobe import stop  # noqa: E402

GENV = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}


def run(*a, cwd=None):
    subprocess.run(list(a), cwd=cwd, env=GENV, check=True, capture_output=True)


def commit(repo, name):
    open(os.path.join(repo, name), "w").write(name + "\n")
    run("git", "-C", repo, "add", ".")
    run("git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", name)


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    log = open(os.path.join(scratch, "daemons.log"), "w")
    os.environ["INTENTD_MCP_BRIDGE_EXE"] = binary
    reg = "out.a = await ws.git.registerRoot('mods/lib'); out.b = await ws.git.registerRoot('plain'); return JSON.stringify(Object.keys(out));"
    lst = "const r = await ws.git.listRoots(); return JSON.stringify(r.map(x => [x.path, x.branch ?? null]));"
    os.environ["MOCK_AGENT_BEHAVIOR"] = json.dumps({"response": "ok", "rules": [
        {"ifPromptContains": "register-now", "response": "registered",
         "toolCalls": [{"name": "workspace_api", "arguments": {"summary": "register", "code": "const out = {}; " + reg}}]},
        {"ifPromptContains": "list-now", "response": "listed",
         "toolCalls": [{"name": "workspace_api", "arguments": {"summary": "list", "code": lst}}]}]})
    repo = os.path.join(scratch, "repo")
    run("git", "init", "-q", "-b", "main", repo)
    commit(repo, "README.md")
    sub = os.path.join(scratch, "subrepo")
    run("git", "init", "-q", "-b", "main", sub)
    commit(sub, "lib.txt")
    run("git", "-C", repo, "-c", "protocol.file.allow=always", "submodule", "add", "-q", sub, "mods/lib")
    run("git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", "add sub")
    out = {}
    da, _, pa, sa = daemon(binary, scratch, "a", log)
    db, _, pb, sb = daemon(binary, scratch, "b", log)
    try:
        a = lambda m, **p: res(Conn(sa).call(m, p))
        b = lambda m, **p: res(Conn(sb).call(m, p))
        info = b("remoteMachines.backendInfo")
        mint = a("executor.mint", backendId=info["backendId"], backendName="Backend B")
        b("remoteMachines.add", machineId=mint["machine"]["daemonId"], name="Machine A", hosts=["127.0.0.1"], port=a("system.status")["port"],
          fingerprint=a("server.pairingInfo")["certFingerprint"], credentialId=mint["credentialId"], token=mint["token"])
        ws = b("workspace.create", title="Roots", repositoryPath=repo)["workspace"]["id"]
        wt = b("workspace.get", workspaceId=ws)["workspace"].get("worktreePath")
        subprocess.run(["git", "-C", wt, "-c", "protocol.file.allow=always", "submodule", "update", "-q", "--init"], env=GENV, check=True)
        run("git", "init", "-q", "-b", "side", os.path.join(wt, "plain"))
        sub_c = Conn(sb)
        sub_c.call("events.subscribe", {"eventTypes": ["agent:idle"]})
        sub_c.events(0.2)

        def turn(agent, text):
            b("agent.sendMessage", agentId=agent, workspaceId=ws, content=text)
            deadline = time.time() + 90
            while time.time() < deadline:
                if any(e["event"]["data"].get("agentId") == agent for e in sub_c.events(0.4)):
                    break
            conv = b("agent.getConversation", agentId=agent)["messages"]
            results = [blk for m in conv for blk in m["contentBlocks"] if blk.get("type") == "tool_result"]
            text = "".join(o.get("text", "") for o in (results[-1].get("output") or [])) if results else ""
            try:
                return json.loads(json.loads(text)) if text.startswith('"') else json.loads(text)
            except ValueError:
                return text[:300]

        local = b("agent.create", workspaceId=ws, provider="mock", name="Local")["agent"]["id"]
        out["registered"] = turn(local, "register-now")
        out["backend"] = sorted(os.path.relpath(r["path"], wt) for r in b("git.listRoots", workspaceId=ws).get("roots", [])) \
            if isinstance(b("git.listRoots", workspaceId=ws), dict) else None
        far = b("agent.create", workspaceId=ws, provider="mock", name="Far", placement={"target": "remote"})["agent"]["id"]
        listed = turn(far, "list-now")
        out["remote"] = [[p.endswith("/checkout/mods/lib") and "/agents/" in p, br] for p, br in listed] if isinstance(listed, list) else listed
    finally:
        stop(binary, da, pa)
        stop(binary, db, pb)
    print(json.dumps(out))


if __name__ == "__main__":
    main()

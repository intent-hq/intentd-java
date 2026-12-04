#!/usr/bin/env python3
"""Workspace homes, first slice (nodes.md "Workspace homes"; node-link.md "Workspace homes", nodeProtocol 19) on
loopback: orchestrator B creates a workspace whose home is machine A (the first listed machine on protocol 19),
records home { homeId, nodeId, name, state attached, setup }, seeds home/head and opens the home checkout on A with
homeOpen; the workspace setup script runs there and home.setup ends completed. An agent placed on A without a
checkout works in the home checkout (checkoutOf a home), and its turn's push lands in home/head and home/wip with
lastBackupAt; a commit in the home checkout is pushed by the watcher; a rewrite of home/head is pinned at
home/rewritten/<old sha>. Args: binary, scratch dir."""
import json
import os
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import daemon, res  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402

CODE = r"""
await ws.file.write('from-agent.txt', 'written by the agent\n');
return 'wrote';
"""


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    log = open(os.path.join(scratch, "daemons.log"), "w")
    os.environ["INTENTD_MCP_BRIDGE_EXE"] = binary
    os.environ.pop("GIT_CONFIG_PARAMETERS", None)
    os.environ["MOCK_AGENT_BEHAVIOR"] = json.dumps({"response": "Hi there.", "rules": [{
        "ifPromptContains": "home-write", "response": "written",
        "toolCalls": [{"name": "workspace_api", "arguments": {"summary": "write", "code": CODE}}]}]})
    out = {}
    ids = {}
    genv = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1", "HOME": "/nonexistent"}
    git = lambda *a, cwd: subprocess.run(["git", "-C", cwd] + list(a), env=genv, capture_output=True, text=True).stdout.strip()
    repo = os.path.join(scratch, "repo")
    subprocess.run(["git", "init", "-q", "-b", "main", repo], env=genv, check=True)
    with open(os.path.join(repo, "README.md"), "w") as f:
        f.write("homes\n")
    os.makedirs(os.path.join(repo, ".intent"))
    with open(os.path.join(repo, ".intent", "config.json"), "w") as f:
        f.write(json.dumps({"setupScript": "echo preparing; echo ran > setup-ran.txt"}))
    git("add", ".", cwd=repo)
    git("-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", "init", cwd=repo)
    da, _, pa, sa = daemon(binary, scratch, "a", log)
    db, eb, pb, sb = daemon(binary, scratch, "b", log)
    try:
        a = lambda m, **p: res(Conn(sa).call(m, p))
        b0 = lambda m, **p: res(Conn(sb).call(m, p))
        info = b0("remoteMachines.backendInfo")
        mint = a("executor.mint", backendId=info["backendId"], backendName="Backend B")
        ids["MACHINE"] = mint["machine"]["daemonId"]
        b0("remoteMachines.add", machineId=ids["MACHINE"], name="Machine A", hosts=["127.0.0.1"], port=a("system.status")["port"],
           fingerprint=a("server.pairingInfo")["certFingerprint"], credentialId=mint["credentialId"], token=mint["token"])
        ids["FIRST"] = b0("workspace.create", title="Before", repositoryPath=repo)["workspace"]["id"]
        b0("settings.update", changes=[{"path": "daemon.mode", "value": "orchestrator"}])
        stop(binary, db, pb)
        pb, sb = start(binary, db, eb, log)
        b = lambda m, **p: res(Conn(sb).call(m, p))
        out["flag"] = Conn(sb).call("client.hello", {})["result"]["server"]["capabilities"].get("workspaceHomes")
        created = b("workspace.create", title="Homed", repositoryPath=repo)
        ws = ids["WS"] = created["workspace"]["id"]
        home = created["workspace"].get("home") or {}
        ids["HOME"] = home.get("homeId", "none")
        out["created"] = [sorted(home), home.get("nodeId"), home.get("name"), home.get("state"), (home.get("setup") or {}).get("state")]
        deadline = time.time() + 60
        setup = {}
        while time.time() < deadline:
            setup = (b("workspace.get", workspaceId=ws)["workspace"].get("home") or {}).get("setup") or {}
            if setup.get("state") not in (None, "pending", "running"):
                break
            time.sleep(0.3)
        out["setup"] = [setup.get("state"), "startedAt" in setup]
        checkout = os.path.join(da, "executor")
        found = [os.path.join(dp, d) for dp, dn, _ in os.walk(checkout) for d in dn if d == ids["HOME"]]
        home_checkout = os.path.join(found[0], "checkout") if found else ""
        out["checkout"] = [os.path.isfile(os.path.join(home_checkout, "README.md")), os.path.isfile(os.path.join(home_checkout, "setup-ran.txt"))]
        out["seeded"] = git("rev-parse", "refs/intent/ws/%s/home/head" % ws, cwd=repo) == git("rev-parse", "HEAD", cwd=repo)
        agent = ids["AGENT"] = b("agent.create", workspaceId=ws, provider="mock", name="Sharer")["agent"]["id"]
        sub = Conn(sb)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
        sub.events(0.2)
        b("agent.sendMessage", agentId=agent, workspaceId=ws, content="home-write please")
        deadline = time.time() + 90
        while time.time() < deadline:
            if any(e["event"]["type"] == "agent:idle" for e in sub.events(0.5)):
                break
        time.sleep(1.0)
        out["shared"] = [os.path.isfile(os.path.join(home_checkout, "from-agent.txt")),
                         not any(os.path.isdir(os.path.join(dp, d, agent, "checkout")) for dp, dn, _ in os.walk(checkout) for d in dn if d == "agents")]
        wip = git("rev-parse", "-q", "--verify", "refs/intent/ws/%s/home/wip" % ws, cwd=repo)
        out["wip"] = [bool(wip), git("cat-file", "-p", "%s:from-agent.txt" % wip, cwd=repo) if wip else None]
        out["backup"] = "lastBackupAt" in (b("workspace.get", workspaceId=ws)["workspace"].get("home") or {})
        # A commit in the home checkout is pushed by the watcher.
        git("add", "from-agent.txt", cwd=home_checkout)
        git("-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", "home commit", cwd=home_checkout)
        committed = git("rev-parse", "HEAD", cwd=home_checkout)
        deadline = time.time() + 15
        while time.time() < deadline and git("rev-parse", "refs/intent/ws/%s/home/head" % ws, cwd=repo) != committed:
            time.sleep(0.3)
        out["watched"] = git("rev-parse", "refs/intent/ws/%s/home/head" % ws, cwd=repo) == committed
        # A rewrite of home/head is pinned at home/rewritten/<old>.
        git("-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "--amend", "-m", "home commit, amended", cwd=home_checkout)
        amended = git("rev-parse", "HEAD", cwd=home_checkout)
        deadline = time.time() + 15
        while time.time() < deadline and git("rev-parse", "refs/intent/ws/%s/home/head" % ws, cwd=repo) != amended:
            time.sleep(0.3)
        out["rewrite"] = [git("rev-parse", "refs/intent/ws/%s/home/head" % ws, cwd=repo) == amended,
                          git("rev-parse", "-q", "--verify", "refs/intent/ws/%s/home/rewritten/%s" % (ws, committed), cwd=repo) == committed]
    finally:
        stop(binary, da, pa)
        stop(binary, db, pb)
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""A workspace home's setup output (nodes.md "Opening the home"; intentd home_setup.rs output / attach) between two
daemons on loopback: orchestrator B's home on machine A runs a setup script that prints and then waits; while it
runs, B's workspace.get (a detail read) carries home.setup.output with the printed lines and workspace.list does not;
once setup completes the output is dropped. Args: binary, scratch dir."""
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
        f.write(json.dumps({"setupScript": "echo preparing home; echo second line; sleep 4; echo done"}))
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
        running = {}
        while time.time() < deadline:
            running = (b("workspace.get", workspaceId=ws)["workspace"].get("home") or {}).get("setup") or {}
            if running.get("state") == "running" and "second line" in (running.get("output") or ""):
                break
            time.sleep(0.3)
        out["running"] = [running.get("state"), running.get("output"), running.get("outputTruncated")]
        rows = [r for r in b("workspace.list")["workspaces"] if r["id"] == ws]
        listed = ((rows[0].get("home") or {}).get("setup") or {}) if rows else {}
        out["listRow"] = [listed.get("state"), "output" in listed]
        done = {}
        deadline = time.time() + 60
        while time.time() < deadline:
            done = (b("workspace.get", workspaceId=ws)["workspace"].get("home") or {}).get("setup") or {}
            if done.get("state") not in (None, "pending", "running"):
                break
            time.sleep(0.3)
        out["done"] = [done.get("state"), done.get("output")]
    finally:
        stop(binary, da, pa)
        stop(binary, db, pb)
    print(json.dumps(out))


if __name__ == "__main__":
    main()

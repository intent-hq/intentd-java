#!/usr/bin/env python3
"""A remote agent's setup output kept on the backend (intentd intent-node-connections connector.rs setup_output,
agent_ops.rs agent detail overlay) between two daemons on loopback: machine A runs the workspace's setup script for a
remote agent of backend B and streams setupOutput; B keeps the tail and agent.get carries it as setup.output with
setup.outputTruncated, while agent.list does not. Args: binary, scratch dir."""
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


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    log = open(os.path.join(scratch, "daemons.log"), "w")
    os.environ["INTENTD_MCP_BRIDGE_EXE"] = binary
    os.environ.pop("GIT_CONFIG_PARAMETERS", None)
    os.environ["MOCK_AGENT_BEHAVIOR"] = json.dumps({"response": "Hi there."})
    out = {}
    genv = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}
    repo = os.path.join(scratch, "repo")
    subprocess.run(["git", "init", "-q", "-b", "main", repo], env=genv, check=True)
    with open(os.path.join(repo, "README.md"), "w") as f:
        f.write("setup\n")
    os.makedirs(os.path.join(repo, ".intent"))
    with open(os.path.join(repo, ".intent", "config.json"), "w") as f:
        f.write(json.dumps({"setupScript": "echo setup-line-one; echo setup-line-two >&2"}))
    subprocess.run(["git", "-C", repo, "add", "."], env=genv, check=True)
    subprocess.run(["git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", "init"], env=genv, check=True)
    da, _, pa, sa = daemon(binary, scratch, "a", log)
    db, _, pb, sb = daemon(binary, scratch, "b", log)
    try:
        a = lambda m, **p: res(Conn(sa).call(m, p))
        b = lambda m, **p: res(Conn(sb).call(m, p))
        info = b("remoteMachines.backendInfo")
        mint = a("executor.mint", backendId=info["backendId"], backendName="Backend B")
        b("remoteMachines.add", machineId=mint["machine"]["daemonId"], name="Machine A", hosts=["127.0.0.1"], port=a("system.status")["port"],
          fingerprint=a("server.pairingInfo")["certFingerprint"], credentialId=mint["credentialId"], token=mint["token"])
        ws = b("workspace.create", title="Setup output", repositoryPath=repo)["workspace"]["id"]
        agent = b("agent.create", workspaceId=ws, provider="mock", name="Far", placement={"target": "remote"})["agent"]["id"]
        sub = Conn(sb)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
        sub.events(0.2)
        b("agent.sendMessage", agentId=agent, workspaceId=ws, content="hello there")
        deadline = time.time() + 90
        while time.time() < deadline:
            if any(e["event"]["data"].get("agentId") == agent for e in sub.events(0.5)):
                break
        setup = {}
        deadline = time.time() + 30
        while time.time() < deadline:
            setup = b("agent.get", agentId=agent)["agent"].get("setup") or {}
            if setup.get("state") in ("completed", "failed") and "setup-line-two" in (setup.get("output") or ""):
                break
            time.sleep(0.3)
        output = setup.get("output") or ""
        out["detail"] = [setup.get("state"), "setup-line-one" in output, "setup-line-two" in output, setup.get("outputTruncated")]
        row = [r for r in b("agent.list", workspaceId=ws)["agents"] if r["id"] == agent]
        listed = (row[0].get("setup") or {}) if row else {}
        out["list"] = [listed.get("state"), "output" in listed, "outputTruncated" in listed]
    finally:
        stop(binary, da, pa)
        stop(binary, db, pb)
    print(json.dumps(out))


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""A standalone workspace's purge drains its remote agents first (intentd ce1cb65cd, intent-hq/intent#10664) between
two daemons on loopback. Backend B has a direct checkout of a file:// origin and places a mock agent on machine A. The
workspace.retire gives the agent a workspace-retired final stop, waits for machine A's acknowledgement (sent after its
last push into the folder), then retires. With machine A stopped, a second workspace's retire is refused with a coded
remote-agents refusal naming the offline machine (INTENTD_TEST_PURGE_DRAIN_MS, a Java test seam, caps the 30 s / 90 s
budgets) and the workspace stays; once A is back on its port the retire goes through. Args: binary, scratch dir."""
import json
import os
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import daemon, res  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    scratch = os.path.realpath(scratch)
    log = open(os.path.join(scratch, "daemons.log"), "w")
    os.environ["INTENTD_MCP_BRIDGE_EXE"] = binary
    os.environ["INTENTD_TEST_PURGE_DRAIN_MS"] = "3000"
    out = {}
    ids = {}
    genv = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}
    origin = os.path.join(scratch, "acme", "gadget")
    subprocess.run(["git", "init", "-q", "-b", "main", origin], env=genv, check=True)
    with open(os.path.join(origin, "README.md"), "w") as f:
        f.write("purge\n")
    subprocess.run(["git", "-C", origin, "add", "."], env=genv, check=True)
    subprocess.run(["git", "-C", origin, "-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", "init"], env=genv, check=True)
    da, aenv, pa, sa = daemon(binary, scratch, "a", log)
    db, _, pb, sb = daemon(binary, scratch, "b", log)
    try:
        a = lambda m, **p: res(Conn(sa).call(m, p))
        b = lambda m, **p: res(Conn(sb).call(m, p))
        info = b("remoteMachines.backendInfo")
        mint = a("executor.mint", backendId=info["backendId"], backendName="Backend B")
        ids["MACHINE"] = mint["machine"]["daemonId"]
        port = a("system.status")["port"]
        b("remoteMachines.add", machineId=ids["MACHINE"], name="Machine A", hosts=["127.0.0.1"], port=port,
          fingerprint=a("server.pairingInfo")["certFingerprint"], credentialId=mint["credentialId"], token=mint["token"])
        sub = Conn(sb)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
        sub.events(0.2)

        def remote_workspace(branch, tag):
            w = b("workspace.create", githubUrl="file://" + origin, branch=branch)["workspace"]
            ids[tag] = w["id"]
            agent = b("agent.create", workspaceId=w["id"], provider="mock", name="Far", placement={"target": "remote"})
            if isinstance(agent, list):
                raise SystemExit("create failed: " + json.dumps(agent))
            agent_id = ids[tag + "_AGENT"] = agent["agent"]["id"]
            b("agent.sendMessage", agentId=agent_id, workspaceId=w["id"], content="hello there")
            deadline = time.time() + 90
            while time.time() < deadline:
                if any(e["event"]["data"].get("agentId") == agent_id for e in sub.events(0.5)):
                    break
            return w

        w1 = remote_workspace("p1", "WS1")
        out["mode"] = w1.get("checkoutMode")
        r = b("workspace.retire", workspaceId=w1["id"])
        out["drained"] = r["workspace"]["status"] if isinstance(r, dict) else r
        w2 = remote_workspace("p2", "WS2")
        stop(binary, da, pa)
        started = time.time()
        out["offline"] = b("workspace.retire", workspaceId=w2["id"])
        out["offlineWithinBudget"] = time.time() - started < 20
        out["keptArchived"] = [b("workspace.get", workspaceId=w2["id"])["workspace"][k] for k in ("status", "archived")]
        aenv = dict(aenv)
        aenv["INTENTD_TCP_PORT"] = str(port)
        pa, sa = start(binary, da, aenv, log)
        deadline = time.time() + 30
        again = None
        while time.time() < deadline:
            again = b("workspace.retire", workspaceId=w2["id"])
            if isinstance(again, dict):
                break
            time.sleep(1)
        out["backOnline"] = again["workspace"]["status"] if isinstance(again, dict) else again
    finally:
        stop(binary, da, pa)
        stop(binary, db, pb)
    text = json.dumps(out)
    for k, v in sorted(ids.items(), key=lambda kv: -len(kv[1])):
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()

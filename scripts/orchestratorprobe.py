#!/usr/bin/env python3
"""Orchestrator mode (nodes.md "Orchestrator mode") on loopback: backend B switches daemon.mode to orchestrator and
restarts. Its ordered list has no "This computer" row; with no machine an agent create is placement-unavailable
no-agent-machine; local work is refused with -32003 orchestrator-mode before any write (a local placement, a local
agent created before the switch, the provider test prompt, session import, executor.mint and invite.create); a
workspace from a local folder is refused; with machine A added a workspace on an existing workspace's repository
passes (its home is A) and an agent create walks to A. Machine C, saved before it became an orchestrator, refuses B's bind
(machine-orchestrator). Args: binary, scratch dir."""
import json
import os
import socket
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
    log = open(os.path.join(scratch, "daemons.log"), "w")
    os.environ["INTENTD_MCP_BRIDGE_EXE"] = binary
    os.environ.pop("GIT_CONFIG_PARAMETERS", None)
    out = {}
    ids = {}
    genv = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}
    repo = os.path.join(scratch, "repo")
    subprocess.run(["git", "init", "-q", "-b", "main", repo], env=genv, check=True)
    with open(os.path.join(repo, "README.md"), "w") as f:
        f.write("orchestrated\n")
    subprocess.run(["git", "-C", repo, "add", "."], env=genv, check=True)
    subprocess.run(["git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", "init"], env=genv, check=True)
    other = os.path.join(scratch, "other")
    os.makedirs(other)
    da, _, pa, sa = daemon(binary, scratch, "a", log)
    db, eb, pb, sb = daemon(binary, scratch, "b", log)
    dc, ec, pc, sc = daemon(binary, scratch, "c", log)
    try:
        a = lambda m, **p: res(Conn(sa).call(m, p))
        c = lambda m, **p: res(Conn(sc).call(m, p))
        b0 = lambda m, **p: res(Conn(sb).call(m, p))
        # Before the switch: a workspace on the repository, a local agent, and machine C saved.
        ws = ids["WS"] = b0("workspace.create", title="Orchestrated", repositoryPath=repo)["workspace"]["id"]
        old = ids["OLD"] = b0("agent.create", workspaceId=ws, provider="mock", name="Old")["agent"]["id"]
        info = b0("remoteMachines.backendInfo")
        mint_c = c("executor.mint", backendId=info["backendId"], backendName="Backend B")
        ids["C"] = mint_c["machine"]["daemonId"]
        b0("remoteMachines.add", machineId=ids["C"], name="Machine C", hosts=["127.0.0.1"], port=c("system.status")["port"],
           fingerprint=c("server.pairingInfo")["certFingerprint"], credentialId=mint_c["credentialId"], token=mint_c["token"])
        b0("remoteMachines.remove", machineId=ids["C"])
        b0("settings.update", changes=[{"path": "daemon.mode", "value": "orchestrator"}])
        stop(binary, db, pb)
        pb, sb = start(binary, db, eb, log)
        b = lambda m, **p: res(Conn(sb).call(m, p))
        out["mode"] = b("host.status").get("daemonMode")
        out["order"] = b("remoteMachines.order")
        out["noMachine"] = b("agent.create", workspaceId=ws, provider="mock", name="Walker")
        out["refusals"] = [b("agent.create", workspaceId=ws, provider="mock", placement={"target": "local"}),
                           b("agent.sendMessage", agentId=old, workspaceId=ws, content="hello"),
                           b("agent.queueMessage", agentId=old, workspaceId=ws, content="hello"),
                           b("host.providerTestPrompt", providerId="mock"),
                           b("agent.importableSessions.list"),
                           b("executor.mint", backendId="b-1", backendName="X"),
                           b("executor.invite.create")]
        out["oldStill"] = [x["id"] for x in b("agent.list", workspaceId=ws)["agents"]] == [old]
        out["localFolders"] = [b("workspace.create", title="P", plainFolder=True, repositoryPath=other),
                               b("workspace.create", title="R", repositoryPath=other)]
        mint = a("executor.mint", backendId=info["backendId"], backendName="Backend B")
        ids["A"] = mint["machine"]["daemonId"]
        b("remoteMachines.add", machineId=ids["A"], name="Machine A", hosts=["127.0.0.1"], port=a("system.status")["port"],
          fingerprint=a("server.pairingInfo")["certFingerprint"], credentialId=mint["credentialId"], token=mint["token"])
        # With a machine to be its home (nodeProtocol 19), a workspace on an existing workspace's repository passes.
        again = b("workspace.create", title="Same repo", repositoryPath=repo)
        out["sameRepo"] = ["workspace" in again, (again.get("workspace", {}).get("home") or {}).get("name") if isinstance(again, dict) else None]
        walked = b("agent.create", workspaceId=ws, provider="mock", name="Walker")
        out["walk"] = [walked["agent"].get("nodeName"), (walked["agent"].get("placement") or {}).get("target")]
        # C becomes an orchestrator: a backend that saved it gets machine-orchestrator at bind.
        c("settings.update", changes=[{"path": "daemon.mode", "value": "orchestrator"}])
        stop(binary, dc, pc)
        pc, sc = start(binary, dc, ec, log)
        mint_c2 = res(Conn(sc).call("executor.mint", {"backendId": info["backendId"], "backendName": "Backend B"}))
        out["cMint"] = mint_c2
        stop(binary, dc, pc)
        c_env = dict(ec)
        pc, sc = start(binary, dc, c_env, log)
        # Add with the pre-switch credential: the bind is refused. C's TCP listener may start after its socket.
        port_c = res(Conn(sc).call("system.status", {}))["port"]
        deadline = time.time() + 10
        while time.time() < deadline:
            try:
                socket.create_connection(("127.0.0.1", port_c), timeout=1).close()
                break
            except OSError:
                time.sleep(0.2)
        out["addOrchestrator"] = b("remoteMachines.add", machineId=ids["C"], name="Machine C", hosts=["127.0.0.1"],
                                   port=res(Conn(sc).call("system.status", {}))["port"],
                                   fingerprint=res(Conn(sc).call("server.pairingInfo", {}))["certFingerprint"],
                                   credentialId=mint_c["credentialId"], token=mint_c["token"])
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

#!/usr/bin/env python3
"""The setup retry (nodes.md "Retrying a remote agent's setup"; node-link.md "Setup retry", nodeProtocol 22) between
two daemons on loopback: a remote agent's setup script fails on machine A; after the workspace's script is fixed,
agent.retrySetup on backend B resolves it again, sends setupRetry, answers the started run (state running) and the
run ends completed in the agent's kept checkout. The checks refuse a local agent (setup-retry-not-remote) and a
setup that did not fail (setup-retry-not-failed); the agent's own ws.workspace.retrySetup is forwarded and gets the
same refusal. Args: binary, scratch dir."""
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
let r; try { r = await ws.workspace.retrySetup(); } catch (e) { r = String(e.message).split('\n')[0].slice(0, 160); }
return 'R' + 'SR<' + JSON.stringify(r) + '>SR';
"""


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    log = open(os.path.join(scratch, "daemons.log"), "w")
    os.environ["INTENTD_MCP_BRIDGE_EXE"] = binary
    os.environ.pop("GIT_CONFIG_PARAMETERS", None)
    os.environ["MOCK_AGENT_BEHAVIOR"] = json.dumps({"response": "Hi there.", "rules": [{
        "ifPromptContains": "retry-yourself", "response": "retried", "emitToolBlocks": True,
        "toolCalls": [{"name": "workspace_api", "arguments": {"summary": "retry", "code": CODE}}]}]})
    out = {}
    ids = {}
    genv = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}
    repo = os.path.join(scratch, "repo")
    subprocess.run(["git", "init", "-q", "-b", "main", repo], env=genv, check=True)
    with open(os.path.join(repo, "README.md"), "w") as f:
        f.write("retry\n")
    os.makedirs(os.path.join(repo, ".intent"))
    with open(os.path.join(repo, ".intent", "config.json"), "w") as f:
        f.write(json.dumps({"setupScript": "echo broken; exit 3"}))
    subprocess.run(["git", "-C", repo, "add", "."], env=genv, check=True)
    subprocess.run(["git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", "init"], env=genv, check=True)
    da, _, pa, sa = daemon(binary, scratch, "a", log)
    db, _, pb, sb = daemon(binary, scratch, "b", log)
    try:
        a = lambda m, **p: res(Conn(sa).call(m, p))
        b = lambda m, **p: res(Conn(sb).call(m, p))
        out["flag"] = Conn(sb).call("client.hello", {})["result"]["server"]["capabilities"].get("remoteSetupRetry")
        info = b("remoteMachines.backendInfo")
        mint = a("executor.mint", backendId=info["backendId"], backendName="Backend B")
        ids["MACHINE"] = mint["machine"]["daemonId"]
        b("remoteMachines.add", machineId=ids["MACHINE"], name="Machine A", hosts=["127.0.0.1"], port=a("system.status")["port"],
          fingerprint=a("server.pairingInfo")["certFingerprint"], credentialId=mint["credentialId"], token=mint["token"])
        ws = ids["WS"] = b("workspace.create", title="Retry", repositoryPath=repo)["workspace"]["id"]
        wt = b("workspace.get", workspaceId=ws)["workspace"].get("worktreePath") or repo
        local = ids["LOCAL"] = b("agent.create", workspaceId=ws, provider="mock", name="Home", placement={"target": "local"})["agent"]["id"]
        agent = ids["AGENT"] = b("agent.create", workspaceId=ws, provider="mock", name="Far", placement={"target": "remote"})["agent"]["id"]
        sub = Conn(sb)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
        sub.events(0.2)

        def turn(content):
            b("agent.sendMessage", agentId=agent, workspaceId=ws, content=content)
            deadline = time.time() + 90
            while time.time() < deadline:
                if any(e["event"]["type"] == "agent:idle" and e["event"]["data"].get("agentId") == agent for e in sub.events(0.5)):
                    break

        def setup():
            return b("agent.get", agentId=agent)["agent"].get("setup") or {}

        def wait_setup(states):
            deadline = time.time() + 30
            s = setup()
            while time.time() < deadline and s.get("state") not in states:
                time.sleep(0.3)
                s = setup()
            return s

        turn("hello there")
        first = wait_setup(("failed", "completed"))
        out["first"] = [first.get("state"), first.get("exitCode")]
        out["notRemote"] = b("agent.retrySetup", workspaceId=ws, agentId=local)
        with open(os.path.join(wt, ".intent", "config.json"), "w") as f:
            f.write(json.dumps({"setupScript": "echo fixed > fixed.txt"}))
        retried = b("agent.retrySetup", workspaceId=ws, agentId=agent)
        out["retry"] = [retried.get("agentId") == agent, (retried.get("setup") or {}).get("state"), "startedAt" in (retried.get("setup") or {})]
        done = wait_setup(("completed", "failed"))
        checkout = [os.path.join(dp, "checkout") for dp, dn, _ in os.walk(os.path.join(da, "executor")) if os.path.basename(dp) == agent and "checkout" in dn]
        deadline = time.time() + 10
        while time.time() < deadline and not (checkout and os.path.isfile(os.path.join(checkout[0], "fixed.txt"))):
            time.sleep(0.2)
        out["done"] = [done.get("state"), bool(checkout) and os.path.isfile(os.path.join(checkout[0], "fixed.txt"))]
        out["notFailed"] = b("agent.retrySetup", workspaceId=ws, agentId=agent)
        turn("retry-yourself please")
        conv = json.dumps(b("agent.getConversation", agentId=agent))
        m = re.findall(r"RSR<(.*?)>SR", conv)
        own = m[-1] if m else None
        for _ in range(3):
            try:
                own = json.loads(own)
                break
            except (TypeError, json.JSONDecodeError):
                own = json.loads('"' + own + '"') if isinstance(own, str) else own
        out["own"] = own
    finally:
        stop(binary, da, pa)
        stop(binary, db, pb)
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()

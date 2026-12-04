#!/usr/bin/env python3
"""Secrets of remote agents (secrets.md "Remote agents"; node-link.md "Secrets on the machine", nodeProtocol 14)
between two daemons on loopback: a remote agent on machine A requests a secret through the backend B, secret.provide
sends the value to A (B keeps no copy), ws.host.exec with secretEnv resolves it on A with output redaction,
secret.list reads the names from A, forget drops it there, a backend restart (new headSession) drops every value,
and with A down provide fails secret-delivery-failed (the request stays pending), list reports machine-offline and
forget is deferred. Args: binary, scratch dir."""
import json
import os
import re
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import daemon, res  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402

ASK = r"""
const r = await ws.secret.request({ name: 'PROBE_KEY', reason: 'probe the machine store' });
return 'R' + 'SX<' + JSON.stringify(typeof r === 'string' ? r.replace(/sec-[0-9a-f]+/g, 'REQ').slice(0, 200) : r) + '>SX';
"""

USE = r"""
let out;
try {
  const r = await ws.host.exec({ command: 'sh', args: ['-c', 'printf "%s|%s" "$PROBE_KEY" "$K2"'], secretEnv: { PROBE_KEY: 'PROBE_KEY', K2: 'PROBE_KEY' } });
  out = [r.exitCode, r.stdout];
} catch (e) { out = String(e.message).slice(0, 220); }
let listed;
try { const l = await ws.secret.list(); listed = [(l.secrets || []).map(s => s.name), (l.pendingRequests || []).map(p => p.name)]; } catch (e) { listed = String(e.message).slice(0, 160); }
return 'R' + 'SX<' + JSON.stringify({ exec: out, list: listed }) + '>SX';
"""


def wait_idle(sub, seconds):
    deadline = time.time() + seconds
    while time.time() < deadline:
        if any(e["event"]["type"] == "agent:idle" for e in sub.events(0.5)):
            return True
    return False


def marker(conv):
    found = re.findall(r"RSX<(.*?)>SX", json.dumps(conv))
    if not found:
        return None
    text = found[-1]
    for _ in range(3):
        try:
            return json.loads(text)
        except json.JSONDecodeError:
            text = json.loads('"' + text + '"')
    return text


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    log = open(os.path.join(scratch, "daemons.log"), "w")
    os.environ["INTENTD_MCP_BRIDGE_EXE"] = binary
    os.environ["MOCK_AGENT_BEHAVIOR"] = json.dumps({"response": "Hi there.", "rules": [
        {"ifPromptContains": "secret-ask", "response": "asked", "emitToolBlocks": True,
         "toolCalls": [{"name": "workspace_api", "arguments": {"summary": "ask", "code": ASK}}]},
        {"ifPromptContains": "secret-use", "response": "used", "emitToolBlocks": True,
         "toolCalls": [{"name": "workspace_api", "arguments": {"summary": "use", "code": USE}}]}]})
    out = {}
    ids = {}
    genv = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}
    repo = os.path.join(scratch, "repo")
    subprocess.run(["git", "init", "-q", "-b", "main", repo], env=genv, check=True)
    with open(os.path.join(repo, "README.md"), "w") as f:
        f.write("secrets\n")
    subprocess.run(["git", "-C", repo, "add", "."], env=genv, check=True)
    subprocess.run(["git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", "init"], env=genv, check=True)
    da, _, pa, sa = daemon(binary, scratch, "a", log)
    db, envb, pb, sb = daemon(binary, scratch, "b", log)
    a_up = True
    try:
        a = lambda m, **p: res(Conn(sa).call(m, p))
        state = {"sb": sb}
        b = lambda m, **p: res(Conn(state["sb"]).call(m, p))
        info = b("remoteMachines.backendInfo")
        mint = a("executor.mint", backendId=info["backendId"], backendName="Backend B")
        ids["MACHINE"] = mint["machine"]["daemonId"]
        b("remoteMachines.add", machineId=ids["MACHINE"], name="Machine A", hosts=["127.0.0.1"], port=a("system.status")["port"],
          fingerprint=a("server.pairingInfo")["certFingerprint"], credentialId=mint["credentialId"], token=mint["token"])
        ws = ids["WS"] = b("workspace.create", title="Remote secrets", repositoryPath=repo)["workspace"]["id"]
        agent = ids["AGENT"] = b("agent.create", workspaceId=ws, provider="mock", name="Far", placement={"target": "remote"})["agent"]["id"]

        def turn(content):
            sub = Conn(state["sb"])
            sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
            sub.events(0.2)
            b("agent.sendMessage", agentId=agent, workspaceId=ws, content=content)
            wait_idle(sub, 90)
            return marker(b("agent.getConversation", agentId=agent))

        def settle():
            # A notice starts a turn; let it end before the next prompt.
            sub = Conn(state["sb"])
            sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
            wait_idle(sub, 30)

        def listing():
            got = b("secret.list", workspaceId=ws, agentId=agent)
            return [[s["name"] for s in got["secrets"]], [p["name"] for p in got["pendingRequests"]],
                    [x["outcome"] for x in got["answeredRequests"]], got.get("secretsUnavailable")]

        out["ask"] = turn("secret-ask now")
        pending = b("secret.list", workspaceId=ws, agentId=agent)["pendingRequests"]
        out["pending"] = listing()
        token = ids["REQUEST"] = pending[0]["requestId"]
        out["provide"] = [sorted(b("secret.provide", workspaceId=ws, requestId=token, value="s3cr3t-VALUE")),
                          b("secret.provide", workspaceId=ws, requestId=token, value="again")]
        settle()
        out["listed"] = listing()
        out["use"] = turn("secret-use now")
        # The backend keeps no copy of the value.
        hits = subprocess.run(["grep", "-rl", "s3cr3t-VALUE", db], capture_output=True, text=True).stdout.split()
        out["backendCopy"] = [h for h in hits if not h.endswith(".log")]
        out["forget"] = [b("secret.forget", workspaceId=ws, agentId=agent, name="PROBE_KEY"),
                         b("secret.forget", workspaceId=ws, agentId=agent, name="PROBE_KEY")]
        out["afterForget"] = turn("secret-use again")
        # A backend restart (a new headSession) drops every value the machine held for it.
        turn("secret-ask again")
        token = b("secret.list", workspaceId=ws, agentId=agent)["pendingRequests"][0]["requestId"]
        b("secret.provide", workspaceId=ws, requestId=token, value="s3cr3t-VALUE")
        settle()
        out["beforeRestart"] = listing()[0]
        stop(binary, db, pb)
        pb, state["sb"] = start(binary, db, envb, log)
        out["afterRestart"] = listing()
        # With the machine down: provide fails and stays pending, list is offline, forget is deferred.
        turn("secret-ask once more")
        token = b("secret.list", workspaceId=ws, agentId=agent)["pendingRequests"][0]["requestId"]
        stop(binary, da, pa)
        a_up = False
        t0 = time.time()
        out["offline"] = [b("secret.provide", workspaceId=ws, requestId=token, value="s3cr3t-VALUE"), listing(),
                          b("secret.forget", workspaceId=ws, agentId=agent, name="PROBE_KEY"), time.time() - t0 < 40]
    finally:
        if a_up:
            stop(binary, da, pa)
        stop(binary, db, pb)
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()

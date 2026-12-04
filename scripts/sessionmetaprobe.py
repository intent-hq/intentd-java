#!/usr/bin/env python3
"""The provider session _meta of a launch (node-link.md "nodeProtocol 21") between two daemons on loopback: backend B
launches a claude-code agent on machine A with launch.sessionMeta, and A passes it unchanged as _meta on the
provider's session/new: the Claude Code options and the agent's instructions as systemPrompt. A's "claude-code"
adapter is a test stand-in (a scratch node wrapper and npx that run the mock ACP agent, and a claude script that only
prints a version; nothing is downloaded and no real CLI runs), which logs each session/new with its _meta. Args: binary, scratch dir."""
import json
import os
import shutil
import stat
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
    os.environ["MOCK_AGENT_BEHAVIOR"] = json.dumps({"response": "Meta reply."})
    real_node = shutil.which("node", path="/usr/local/bin:/usr/bin:/bin")
    fake = os.path.join(scratch, "bin")
    os.makedirs(fake, exist_ok=True)
    with open(os.path.join(fake, "node"), "w") as f:
        f.write("#!/bin/sh\nexec %s \"$@\"\n" % real_node)
    with open(os.path.join(fake, "npx"), "w") as f:
        f.write("#!/bin/sh\n[ \"$1\" = \"--version\" ] && { echo 10.9.0; exit 0; }\nexec %s \"$MOCK_AGENT_SCRIPT_PATH\"\n" % real_node)
    with open(os.path.join(fake, "claude"), "w") as f:
        f.write("#!/bin/sh\necho '2.1.309 (Claude Code)'\n")
    for n in ("node", "npx", "claude"):
        os.chmod(os.path.join(fake, n), stat.S_IRWXU)
    session_log = os.path.join(scratch, "sessions.jsonl")
    out = {}
    ids = {}
    genv = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}
    repo = os.path.join(scratch, "repo")
    subprocess.run(["git", "init", "-q", "-b", "main", repo], env=genv, check=True)
    with open(os.path.join(repo, "README.md"), "w") as f:
        f.write("meta\n")
    subprocess.run(["git", "-C", repo, "add", "."], env=genv, check=True)
    subprocess.run(["git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", "init"], env=genv, check=True)
    da = os.path.join(scratch, "a")
    os.makedirs(os.path.join(da, "home"), exist_ok=True)
    ea = dict(os.environ)
    ea.update({"PATH": fake + ":/usr/bin:/bin", "HOME": os.path.join(da, "home"), "INTENTD_WORKSPACES_DIR": os.path.join(da, "workspaces"),
               "INTENTD_TCP_PORT": "0", "MOCK_AGENT_SESSION_LOG": session_log})
    pa, sa = start(binary, da, ea, log)
    res(Conn(sa).call("settings.update", {"changes": [{"path": "server.wsApi.enabled", "value": True}]}))
    db, _, pb, sb = daemon(binary, scratch, "b", log)
    try:
        a = lambda m, **p: res(Conn(sa).call(m, p))
        b = lambda m, **p: res(Conn(sb).call(m, p))
        info = b("remoteMachines.backendInfo")
        mint = a("executor.mint", backendId=info["backendId"], backendName="Backend B")
        ids["MACHINE"] = mint["machine"]["daemonId"]
        b("remoteMachines.add", machineId=ids["MACHINE"], name="Machine A", hosts=["127.0.0.1"], port=a("system.status")["port"],
          fingerprint=a("server.pairingInfo")["certFingerprint"], credentialId=mint["credentialId"], token=mint["token"])
        ws = ids["WS"] = b("workspace.create", title="Meta", repositoryPath=repo)["workspace"]["id"]
        created = b("agent.create", workspaceId=ws, provider="claude-code", name="Metadata", placement={"target": "remote"})
        if not isinstance(created, dict):
            raise SystemExit("create failed: " + json.dumps(created))
        agent = ids["AGENT"] = created["agent"]["id"]
        sub = Conn(sb)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
        sub.events(0.2)
        b("agent.sendMessage", agentId=agent, workspaceId=ws, content="hello there")
        deadline = time.time() + 120
        while time.time() < deadline:
            if any(e["event"]["type"] == "agent:idle" for e in sub.events(0.5)):
                break
        lines = [json.loads(l) for l in open(session_log)] if os.path.exists(session_log) else []
        news = [l for l in lines if l.get("method") == "session/new"]
        meta = news[-1].get("meta") if news else None
        out["meta"] = [bool(news), sorted(meta) if isinstance(meta, dict) else meta,
                       ((meta or {}).get("claudeCode") or {}).get("options", {}).get("disallowedTools") if isinstance(meta, dict) else None,
                       len((meta or {}).get("systemPrompt", "")) > 200 if isinstance(meta, dict) else False]
        conv = b("agent.getConversation", agentId=agent)["messages"]
        out["turn"] = [[m["role"], "".join(x.get("text", "") for x in m["contentBlocks"])[:40]] for m in conv]
    finally:
        stop(binary, da, pa)
        stop(binary, db, pb)
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()

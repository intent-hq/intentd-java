#!/usr/bin/env python3
"""Quota failover of a remote agent (intentd quota_failover.rs remote_refusal, PROTOCOL §5.54 "Backup failover")
between two daemons on loopback: backend B places a claude-code agent on its "Main" profile on machine A; each
profile's environment carries its own mock behavior (Main answers with a 429 quota error, the backup replies). The turn
fails over to the backup marked for remote machines: B relaunches the agent on A with the backup's overlay, the backup
answers the same message, and one provider_failover row names both. A backup not marked for remote machines is passed
over: a quota failure then fails the agent with remote-failover-unavailable, naming the machine, the backup and why it
cannot run there. A backup the machine cannot start (its session/new fails) is undone: no provider_failover row, the
agent back on Main (agent:updated), and it fails saying the backup couldn't start there and what to do. A's "claude-code" adapter is a test stand-in (a scratch node wrapper and npx that run the mock ACP
agent, and a claude script that only prints a version); every key is fake. Args: binary, scratch dir."""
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


QUOTA = {"response": "x", "promptRpcError": {"code": -32603, "message": "Internal error",
                                             "data": {"details": "429 {\"type\":\"error\",\"error\":{\"type\":\"rate_limit_error\"}}"}}}

def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    log = open(os.path.join(scratch, "daemons.log"), "w")
    os.environ["INTENTD_MCP_BRIDGE_EXE"] = binary
    os.environ.pop("GIT_CONFIG_PARAMETERS", None)
    os.environ["MOCK_AGENT_BEHAVIOR"] = json.dumps({"response": "Machine default reply."})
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
    out = {}
    ids = {}
    genv = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}
    repo = os.path.join(scratch, "repo")
    subprocess.run(["git", "init", "-q", "-b", "main", repo], env=genv, check=True)
    with open(os.path.join(repo, "README.md"), "w") as f:
        f.write("remote failover\n")
    subprocess.run(["git", "-C", repo, "add", "."], env=genv, check=True)
    subprocess.run(["git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", "init"], env=genv, check=True)
    da = os.path.join(scratch, "a")
    os.makedirs(os.path.join(da, "home"), exist_ok=True)
    ea = dict(os.environ)
    ea.update({"PATH": fake + ":/usr/bin:/bin", "HOME": os.path.join(da, "home"), "INTENTD_WORKSPACES_DIR": os.path.join(da, "workspaces"),
               "INTENTD_TCP_PORT": "0"})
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
        env = lambda beh: [{"key": "ANTHROPIC_API_KEY", "kind": "set", "value": "sk-fake"},
                           {"key": "MOCK_AGENT_BEHAVIOR", "kind": "set", "value": json.dumps(beh)}]
        main_id = ids["MAINP"] = b("providers.profiles.create", baseProviderId="claude-code", name="Main", remoteCompatible=True,
                                   env=env(QUOTA))["profile"]["id"]
        backup = ids["BACKUPP"] = b("providers.profiles.create", baseProviderId="claude-code", name="Backup One", remoteCompatible=True, backup=True,
                                    env=env({"response": "Backup reply."}))["profile"]["id"]
        ws = ids["WS"] = b("workspace.create", title="Remote failover", repositoryPath=repo)["workspace"]["id"]
        sub = Conn(sb)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle", "agent:failed", "agent:updated"]})
        sub.events(0.2)

        def turn(agent, content):
            seen = []
            b("agent.sendMessage", agentId=agent, workspaceId=ws, content=content)
            deadline = time.time() + 150
            while time.time() < deadline:
                batch = [e["event"] for e in sub.events(0.5) if e["event"]["data"].get("agentId") == agent]
                seen.extend(batch)
                if any(e["type"] in ("agent:idle", "agent:failed") for e in batch):
                    break
            return seen

        def summary(agent, seen):
            conv = b("agent.getConversation", agentId=agent)["messages"]
            rows = [[m["role"], (m["contentBlocks"][0].get("text") if m["contentBlocks"] else None), (m.get("metadata") or {}).get("type")]
                    for m in conv]
            events = []
            for e in seen:
                if e["type"] == "agent:updated" and "providerId" in e["data"]:
                    events.append(["agent:updated", e["data"]["providerId"]])
                elif e["type"] == "agent:failed":
                    events.append(["agent:failed", e["data"].get("errorCode"), e["data"].get("error")])
                elif e["type"] == "agent:idle":
                    events.append(["agent:idle"])
            return {"rows": rows, "events": events, "provider": b("agent.get", agentId=agent)["agent"].get("provider")}

        agent = ids["AGENT"] = b("agent.create", workspaceId=ws, provider="claude-code@" + main_id, name="Far",
                                 placement={"target": "remote"})["agent"]["id"]
        out["failover"] = summary(agent, turn(agent, "do the remote thing"))
        # A backup not marked for remote machines is passed over: the agent fails with what to do.
        b("providers.profiles.update", profileId=backup, remoteCompatible=False)
        second = ids["AGENT2"] = b("agent.create", workspaceId=ws, provider="claude-code@" + main_id, name="Stuck",
                                   placement={"target": "remote"})["agent"]["id"]
        out["refused"] = summary(second, turn(second, "try again remotely"))
        # A backup the machine cannot start (its session/new fails there): the switch is undone (no
        # provider_failover row, the agent back on Main) and the agent fails saying what to do.
        ids["BROKENP"] = b("providers.profiles.create", baseProviderId="claude-code", name="Backup Broken", remoteCompatible=True, backup=True,
                           env=env({"response": "x", "sessionNewRpcError": {"code": -32603, "message": "Not logged in"}}))["profile"]["id"]
        third = ids["AGENT3"] = b("agent.create", workspaceId=ws, provider="claude-code@" + main_id, name="Unlucky",
                                  placement={"target": "remote"})["agent"]["id"]
        out["undone"] = summary(third, turn(third, "one more remote try"))
    finally:
        stop(binary, da, pa)
        stop(binary, db, pb)
    text = json.dumps(out)
    for k, v in sorted(ids.items(), key=lambda kv: -len(kv[1])):
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()

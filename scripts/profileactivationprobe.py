#!/usr/bin/env python3
"""Provider profile activation (PROTOCOL §5.54 "Activation"; intentd profile_activation.rs, provider_profiles.rs
publish_activation_changes) on a second daemon of the binary under test: a live agent process on a named profile, and
one on the claude-code Default configuration, count as running on earlier settings once the saved environment
changes (activation.runningProcesses in the update reply and in profile reads, a providers:profiles-changed
"activation" / "default-activation" event, agent:updated and agent.get usingEarlierProfileSettings); a change of name
only moves nothing; deleting the agent ends its process and its count. The claude-code adapter is a test stand-in (a
scratch node wrapper and npx that run the mock ACP agent, and a claude script that only prints a version); every key
is fake. Args: binary, scratch dir."""
import json
import os
import shutil
import stat
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import res  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    log = open(os.path.join(scratch, "daemon.log"), "w")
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
        f.write("activation\n")
    subprocess.run(["git", "-C", repo, "add", "."], env=genv, check=True)
    subprocess.run(["git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", "init"], env=genv, check=True)
    d = os.path.join(scratch, "d")
    home = os.path.join(d, "home")
    os.makedirs(home, exist_ok=True)
    env = dict(os.environ)
    for k in ("GIT_CONFIG_PARAMETERS", "CLAUDE_CONFIG_DIR", "INTENTD_TCP_PORT", "MOCK_AGENT_SESSION_MCP"):
        env.pop(k, None)
    env.update({"PATH": fake + ":/usr/bin:/bin", "HOME": home, "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"),
                "MOCK_AGENT_BEHAVIOR": json.dumps({"response": "Activation reply."}), "ANTHROPIC_API_KEY": "inherited-fake",
                "INTENTD_FILE_WATCH": "0"})
    proc, sock = start(binary, d, env, log)
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        work = call("providers.profiles.create", baseProviderId="claude-code", name="Work",
                    env=[{"key": "PROBE_WHICH", "kind": "set", "value": "work"}])["profile"]
        pid = ids["PROFILE"] = work["id"]
        ws = ids["WS"] = call("workspace.create", title="Activation", repositoryPath=repo)["workspace"]["id"]
        on_profile = ids["ONPROFILE"] = call("agent.create", workspaceId=ws, provider="claude-code@" + pid, name="OnProfile", model="mock-model")["agent"]["id"]
        on_default = ids["ONDEFAULT"] = call("agent.create", workspaceId=ws, provider="claude-code", name="OnDefault", model="mock-model")["agent"]["id"]
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle", "agent:updated", "providers:profiles-changed"]})
        sub.events(0.2)
        seen = []

        def turn(agent):
            call("agent.sendMessage", agentId=agent, workspaceId=ws, content="hello")
            deadline = time.time() + 60
            while time.time() < deadline:
                batch = [e["event"] for e in sub.events(0.4)]
                seen.extend(batch)
                if any(e["type"] == "agent:idle" and e["data"].get("agentId") == agent for e in batch):
                    return

        def drain():
            seen.extend(e["event"] for e in sub.events(0.8))

        def running(profile_id):
            rows = call("providers.profiles.list")
            for p in rows.get("profiles", []):
                if p["id"] == profile_id:
                    return p["activation"]["runningProcesses"]
            for p in rows.get("defaults", []) + rows.get("defaultConfigs", []):
                if p.get("baseProviderId") == profile_id:
                    return p["activation"]["runningProcesses"]
            return None

        def flag(agent):
            return call("agent.get", agentId=agent)["agent"].get("usingEarlierProfileSettings")

        def interesting():
            rows = []
            for e in seen:
                if e["type"] == "providers:profiles-changed":
                    rows.append(["profiles-changed", e["data"].get("change"), e["data"].get("profileId") or e["data"].get("baseProviderId")])
                elif e["type"] == "agent:updated" and "usingEarlierProfileSettings" in e["data"]:
                    rows.append(["agent:updated", e["data"]["agentId"], e["data"]["usingEarlierProfileSettings"]])
            seen.clear()
            return rows

        turn(on_profile)
        turn(on_default)
        drain()
        out["started"] = [running(pid), running("claude-code"), flag(on_profile), flag(on_default), interesting()]
        renamed = call("providers.profiles.update", profileId=pid, name="Work 2")
        drain()
        out["renameOnly"] = [renamed.get("activation"), interesting()]
        edited = call("providers.profiles.update", profileId=pid, env=[{"key": "PROBE_WHICH", "kind": "set", "value": "work-2"}])
        drain()
        out["profileEdited"] = [edited.get("activation"), edited["profile"]["activation"], running(pid), flag(on_profile), flag(on_default), interesting()]
        dflt = call("providers.profiles.updateDefault", baseProviderId="claude-code", env=[{"key": "PROBE_WHICH", "kind": "set", "value": "default"}])
        drain()
        out["defaultEdited"] = [dflt.get("activation"), running("claude-code"), flag(on_default), interesting()]
        call("agent.delete", agentId=on_profile, workspaceId=ws)
        deadline = time.time() + 20
        while time.time() < deadline and running(pid) != 0:
            drain()
        drain()
        out["agentDeleted"] = [running(pid), interesting()]
    finally:
        stop(binary, d, proc)
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()

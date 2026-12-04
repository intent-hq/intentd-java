#!/usr/bin/env python3
"""Provider profiles on a remote machine (nodes.md "Provider profiles on remote machines"; node-link.md launch.profileEnv)
between two daemons on loopback: backend B places a claude-code agent on a profile marked for remote machines on machine
A, the launch carries the profile's overlay and A runs the provider with it (a set beats A's inherited value, an unset
removes one). A profile that is not marked, and one with an account folder, are refused at placement with
profile-not-remote-compatible (variable names only, never values). A's "claude-code" adapter is a test stand-in (a
scratch node wrapper and npx that run the mock ACP agent, and a claude script that only prints a version; nothing is
downloaded and no real CLI runs); every key is fake. Args: binary, scratch dir."""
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
    os.environ["MOCK_AGENT_BEHAVIOR"] = json.dumps({"response": "Profile reply."})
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
        f.write("remote profile\n")
    subprocess.run(["git", "-C", repo, "add", "."], env=genv, check=True)
    subprocess.run(["git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", "init"], env=genv, check=True)
    da = os.path.join(scratch, "a")
    os.makedirs(os.path.join(da, "home"), exist_ok=True)
    ea = dict(os.environ)
    ea.update({"PATH": fake + ":/usr/bin:/bin", "HOME": os.path.join(da, "home"), "INTENTD_WORKSPACES_DIR": os.path.join(da, "workspaces"),
               "INTENTD_TCP_PORT": "0", "PROBE_TAG": da, "ANTHROPIC_API_KEY": "machine-fake", "PROBE_DROP": "machine"})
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
        work = b("providers.profiles.create", baseProviderId="claude-code", name="Remote work", remoteCompatible=True, env=[
            {"key": "ANTHROPIC_API_KEY", "kind": "set", "value": "sk-remote-fake"},
            {"key": "PROBE_WHICH", "kind": "set", "value": "remote"},
            {"key": "PROBE_DROP", "kind": "unset"}])
        ids["WORK"] = work["profile"]["id"]
        unmarked = ids["UNMARKED"] = b("providers.profiles.create", baseProviderId="claude-code", name="Desk", remoteCompatible=False, env=[
            {"key": "ANTHROPIC_API_KEY", "kind": "set", "value": "sk-desk-fake"}])["profile"]["id"]
        folder = ids["FOLDER"] = b("providers.profiles.create", baseProviderId="claude-code", name="Folder", env=[
            {"key": "CLAUDE_CONFIG_DIR", "kind": "set", "value": "/tmp/nowhere-claude"}])["profile"]["id"]
        ws = ids["WS"] = b("workspace.create", title="Remote profiles", repositoryPath=repo)["workspace"]["id"]
        refuse = lambda ref: (lambda r: [r.get("error", {}).get("message"), r.get("error", {}).get("data")])(
            Conn(sb).call("agent.create", {"workspaceId": ws, "provider": ref, "name": "No", "placement": {"target": "remote"}}))
        out["unmarked"] = refuse("claude-code@" + unmarked)
        out["folder"] = refuse("claude-code@" + folder)
        created = b("agent.create", workspaceId=ws, provider="claude-code@" + ids["WORK"], name="Far", placement={"target": "remote"})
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
        env = {}
        for pid in os.listdir("/proc"):
            if not pid.isdigit():
                continue
            try:
                raw = open("/proc/%s/environ" % pid, "rb").read().split(b"\0")
            except OSError:
                continue
            e = dict(x.decode(errors="replace").split("=", 1) for x in raw if b"=" in x)
            if "MOCK_AGENT_SCRIPT_PATH" in e and e.get("PROBE_TAG") == da and e.get("PROBE_WHICH") == "remote":
                env = e
        out["env"] = [env.get("ANTHROPIC_API_KEY"), env.get("PROBE_DROP"), env.get("PROBE_WHICH")]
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

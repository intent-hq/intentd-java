#!/usr/bin/env python3
"""Provider profile environments at launch (PROTOCOL §5.54) on its own daemon: an agent on a named claude-code
profile runs with the profile's overlay (a set beats the inherited value, an unset removes an inherited variable, an
account folder's leading ~ expands to the daemon's home) while Intent's own wiring still wins; a bare claude-code
agent runs with the Default configuration's saved overrides. After the profile is deleted, agent.get carries
providerReplacementRequired and agent.sendMessage refuses the turn with provider-profile-replacement-required before
anything is stored. The claude-code adapter is a test stand-in (a scratch node wrapper and npx that run the mock ACP
agent, and a claude script that only prints a version; nothing is downloaded and no real CLI runs); every key is
fake. Args: binary, scratch dir."""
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


def agent_env(home, mark):
    for pid in os.listdir("/proc"):
        if not pid.isdigit():
            continue
        try:
            raw = open("/proc/%s/environ" % pid, "rb").read().split(b"\0")
        except OSError:
            continue
        env = dict(x.decode(errors="replace").split("=", 1) for x in raw if b"=" in x)
        if "MOCK_AGENT_SCRIPT_PATH" in env and env.get("PROBE_HOME_TAG") == home and env.get("PROBE_WHICH") == mark:
            return env
    return {}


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
        f.write("profiles\n")
    subprocess.run(["git", "-C", repo, "add", "."], env=genv, check=True)
    subprocess.run(["git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", "init"], env=genv, check=True)
    d = os.path.join(scratch, "d")
    home = os.path.join(d, "home")
    os.makedirs(os.path.join(home, ".claude-work"), exist_ok=True)
    env = dict(os.environ)
    env.pop("GIT_CONFIG_PARAMETERS", None)
    env.pop("CLAUDE_CONFIG_DIR", None)
    env.update({"PATH": fake + ":/usr/bin:/bin", "HOME": home, "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"),
                "MOCK_AGENT_BEHAVIOR": json.dumps({"response": "Profile reply."}), "PROBE_HOME_TAG": home,
                "ANTHROPIC_API_KEY": "inherited-fake", "PROBE_DROP": "inherited", "PROBE_KEEP": "inherited"})
    proc, sock = start(binary, d, env, log)
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        raw = lambda m, **p: Conn(sock).call(m, p)
        work = call("providers.profiles.create", baseProviderId="claude-code", name="Work", env=[
            {"key": "ANTHROPIC_API_KEY", "kind": "set", "value": "sk-profile-fake"},
            {"key": "PROBE_WHICH", "kind": "set", "value": "work"},
            {"key": "PROBE_DROP", "kind": "unset"},
            {"key": "CLAUDE_CONFIG_DIR", "kind": "set", "value": "~/.claude-work"}])
        pid = ids["PROFILE"] = work["profile"]["id"]
        call("providers.profiles.updateDefault", baseProviderId="claude-code", env=[{"key": "PROBE_WHICH", "kind": "set", "value": "default"}])
        ws = ids["WS"] = call("workspace.create", title="Profiles", repositoryPath=repo)["workspace"]["id"]
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
        sub.events(0.2)

        def turn(agent, content):
            call("agent.sendMessage", agentId=agent, workspaceId=ws, content=content)
            deadline = time.time() + 90
            while time.time() < deadline:
                if any(e["event"]["type"] == "agent:idle" and e["event"]["data"].get("agentId") == agent for e in sub.events(0.5)):
                    break

        def summary(e):
            return {"ANTHROPIC_API_KEY": e.get("ANTHROPIC_API_KEY"), "PROBE_DROP": e.get("PROBE_DROP"), "PROBE_KEEP": e.get("PROBE_KEEP"),
                    "CLAUDE_CONFIG_DIR": (e.get("CLAUDE_CONFIG_DIR") or "").replace(home, "HOME"), "pathWired": (e.get("PATH") or "").startswith("/")}

        a = ids["WORK_AGENT"] = call("agent.create", workspaceId=ws, provider="claude-code@" + pid, name="Worker")["agent"]["id"]
        turn(a, "hello there")
        out["work"] = summary(agent_env(home, "work"))
        b = ids["DEFAULT_AGENT"] = call("agent.create", workspaceId=ws, provider="claude-code", name="Plain")["agent"]["id"]
        turn(b, "hello there")
        out["default"] = summary(agent_env(home, "default"))
        out["beforeDelete"] = call("agent.get", agentId=a)["agent"].get("providerReplacementRequired")
        call("providers.profiles.delete", profileId=pid)
        out["afterDelete"] = call("agent.get", agentId=a)["agent"].get("providerReplacementRequired")
        before = len(call("agent.getConversation", agentId=a)["messages"])
        refused = raw("agent.sendMessage", agentId=a, workspaceId=ws, content="again")
        err = refused.get("error") or {}
        out["refused"] = [err.get("code"), err.get("message"), err.get("data")]
        out["stored"] = len(call("agent.getConversation", agentId=a)["messages"]) == before
    finally:
        stop(binary, d, proc)
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()

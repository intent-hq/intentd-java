#!/usr/bin/env python3
"""Forge in a home (node-link.md "Forge in a home", nodeProtocol 23) on loopback: orchestrator B holds a fake GitHub
token (never used on the network) and its workspace's origin is on GitHub; a top-level agent placed on the home's
machine A works in the home checkout and gets launch.forge: A puts the detached home checkout on intent/home/<homeId>
(files unchanged), sets the worktree-scoped origin and upstream, and gives that agent GH_TOKEN and the node
credential helper. Archiving the workspace removes the checkout and deletes the branch. Args: binary, scratch dir."""
import json
import os
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import daemon, res  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402

TOKEN = "ghp_homeForgeFakeToken01234"


def agent_env(cwd):
    want = os.path.realpath(cwd)
    for pid in os.listdir("/proc"):
        if not pid.isdigit():
            continue
        try:
            if os.path.realpath(os.readlink("/proc/%s/cwd" % pid)) != want:
                continue
            raw = open("/proc/%s/environ" % pid, "rb").read().split(b"\0")
        except OSError:
            continue
        env = dict(x.decode(errors="replace").split("=", 1) for x in raw if b"=" in x)
        if "MOCK_AGENT_SCRIPT_PATH" in env:
            return env
    return {}


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    log = open(os.path.join(scratch, "daemons.log"), "w")
    os.environ["INTENTD_MCP_BRIDGE_EXE"] = binary
    os.environ.pop("GIT_CONFIG_PARAMETERS", None)
    os.environ.setdefault("INTENTD_GITHUB_API_BASE_URI", "http://127.0.0.1:9")
    os.environ.setdefault("INTENTD_GITHUB_LOGIN_BASE_URI", "http://127.0.0.1:9")
    out = {}
    ids = {}
    genv = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1", "HOME": "/nonexistent"}
    git = lambda *a, cwd: subprocess.run(["git", "-C", cwd] + list(a), env=genv, capture_output=True, text=True).stdout.strip()
    repo = os.path.join(scratch, "repo")
    subprocess.run(["git", "init", "-q", "-b", "main", repo], env=genv, check=True)
    with open(os.path.join(repo, "README.md"), "w") as f:
        f.write("home forge\n")
    git("add", ".", cwd=repo)
    git("-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", "init", cwd=repo)
    git("remote", "add", "origin", "https://github.com/acme/widgets.git", cwd=repo)
    da, _, pa, sa = daemon(binary, scratch, "a", log)
    os.environ["GITHUB_TOKEN"] = TOKEN
    try:
        db, eb, pb, sb = daemon(binary, scratch, "b", log)
    finally:
        del os.environ["GITHUB_TOKEN"]
    try:
        a = lambda m, **p: res(Conn(sa).call(m, p))
        b0 = lambda m, **p: res(Conn(sb).call(m, p))
        info = b0("remoteMachines.backendInfo")
        mint = a("executor.mint", backendId=info["backendId"], backendName="Backend B")
        ids["MACHINE"] = mint["machine"]["daemonId"]
        b0("remoteMachines.add", machineId=ids["MACHINE"], name="Machine A", hosts=["127.0.0.1"], port=a("system.status")["port"],
           fingerprint=a("server.pairingInfo")["certFingerprint"], credentialId=mint["credentialId"], token=mint["token"])
        b0("workspace.create", title="Before", repositoryPath=repo)
        b0("settings.update", changes=[{"path": "daemon.mode", "value": "orchestrator"}])
        stop(binary, db, pb)
        pb, sb = start(binary, db, eb, log)
        b = lambda m, **p: res(Conn(sb).call(m, p))
        created = b("workspace.create", title="Homed", repositoryPath=repo)["workspace"]
        ws = ids["WS"] = created["id"]
        home_id = ids["HOME"] = created["home"]["homeId"]
        deadline = time.time() + 60
        while time.time() < deadline:
            setup = (b("workspace.get", workspaceId=ws)["workspace"].get("home") or {}).get("setup") or {}
            if setup.get("state") not in (None, "pending", "running"):
                break
            time.sleep(0.3)
        found = [os.path.join(dp, d) for dp, dn, _ in os.walk(os.path.join(da, "executor")) for d in dn if d == home_id]
        home = os.path.join(found[0], "checkout") if found else ""
        cache = git("rev-parse", "--path-format=absolute", "--git-common-dir", cwd=home)
        out["detachedBefore"] = git("symbolic-ref", "-q", "HEAD", cwd=home) == ""
        agent = ids["AGENT"] = b("agent.create", workspaceId=ws, provider="mock", name="Pusher")["agent"]["id"]
        sub = Conn(sb)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
        sub.events(0.2)
        b("agent.sendMessage", agentId=agent, workspaceId=ws, content="hello there")
        deadline = time.time() + 90
        while time.time() < deadline:
            if any(e["event"]["type"] == "agent:idle" for e in sub.events(0.5)):
                break
        branch = b("workspace.get", workspaceId=ws)["workspace"].get("branch") or "main"
        ids["BRANCH"] = branch
        out["branch"] = [git("symbolic-ref", "--short", "HEAD", cwd=home), git("status", "--porcelain", cwd=home)]
        out["config"] = [git("config", "--worktree", "--get", k, cwd=home) for k in
                         ("remote.origin.url", "branch.intent/home/%s.remote" % home_id, "branch.intent/home/%s.merge" % home_id, "push.default")]
        env = agent_env(home)
        gcp = env.get("GIT_CONFIG_PARAMETERS", "")
        out["env"] = [env.get("GH_TOKEN") == TOKEN, "git-credential --node --socket" in gcp]
        b("workspace.archive", workspaceId=ws)
        deadline = time.time() + 30
        while time.time() < deadline and os.path.isdir(home):
            time.sleep(0.3)
        out["archived"] = [os.path.isdir(home), git("branch", "--list", "intent/home/*", cwd=cache)]
    finally:
        stop(binary, da, pa)
        stop(binary, db, pb)
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()

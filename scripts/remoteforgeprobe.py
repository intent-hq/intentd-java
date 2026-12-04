#!/usr/bin/env python3
"""The forge token on the machine (node-link.md "Forge token on the machine", nodeProtocol 15) between two daemons
on loopback: backend B resolves a fake GitHub token (GITHUB_TOKEN, never used on the network) and gives it to
machine A after the bind; a top-level remote agent in a workspace whose origin is on GitHub gets launch.forge: its
checkout is on intent/<agentId> with a worktree-scoped origin and upstream, its process has GH_TOKEN and the only
github.com credential helper (git-credential --node), which asks A for the live token. Turning the gate off sends a
null token, and the machine's "none" wins over the spawn-time GH_TOKEN. The final stop deletes the branch.
Args: binary, scratch dir."""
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

TOKEN = "ghp_probeFakeToken0123456789"


def wait_idle(sub, seconds):
    deadline = time.time() + seconds
    while time.time() < deadline:
        if any(e["event"]["type"] == "agent:idle" for e in sub.events(0.5)):
            return True
    return False


def find_checkout(root, agent):
    for dp, dn, _ in os.walk(root):
        if os.path.basename(dp) == agent and "checkout" in dn and os.path.basename(os.path.dirname(dp)) == "agents":
            return os.path.join(dp, "checkout")
    return None


def agent_env(checkout):
    want = os.path.realpath(checkout)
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


def helper(binary, sock, env_token):
    env = {"PATH": "/usr/bin:/bin", "HOME": "/nonexistent"}
    if env_token:
        env["GH_TOKEN"] = env_token
    run = subprocess.run([binary, "git-credential", "--node", "--socket", sock, "get"], input="protocol=https\nhost=github.com\n\n",
                         env=env, capture_output=True, text=True, timeout=60)
    return run.stdout.replace(TOKEN, "TOKEN")


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    log = open(os.path.join(scratch, "daemons.log"), "w")
    os.environ["INTENTD_MCP_BRIDGE_EXE"] = binary
    # Nothing may reach GitHub: the API and login bases point at loopback unless the e2e already set its stub.
    os.environ.setdefault("INTENTD_GITHUB_API_BASE_URI", "http://127.0.0.1:9")
    os.environ.setdefault("INTENTD_GITHUB_LOGIN_BASE_URI", "http://127.0.0.1:9")
    out = {}
    ids = {}
    genv = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}
    git = lambda *a, cwd: subprocess.run(["git", "-C", cwd] + list(a), env=genv, capture_output=True, text=True).stdout.strip()
    repo = os.path.join(scratch, "repo")
    subprocess.run(["git", "init", "-q", "-b", "main", repo], env=genv, check=True)
    with open(os.path.join(repo, "README.md"), "w") as f:
        f.write("forge\n")
    subprocess.run(["git", "-C", repo, "add", "."], env=genv, check=True)
    subprocess.run(["git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", "init"], env=genv, check=True)
    # The origin is never fetched or pushed by this probe.
    subprocess.run(["git", "-C", repo, "remote", "add", "origin", "git@github.com:acme/widgets.git"], env=genv, check=True)
    da, _, pa, sa = daemon(binary, scratch, "a", log)
    os.environ["GITHUB_TOKEN"] = TOKEN
    try:
        db, _, pb, sb = daemon(binary, scratch, "b", log)
    finally:
        del os.environ["GITHUB_TOKEN"]
    try:
        a = lambda m, **p: res(Conn(sa).call(m, p))
        b = lambda m, **p: res(Conn(sb).call(m, p))
        info = b("remoteMachines.backendInfo")
        mint = a("executor.mint", backendId=info["backendId"], backendName="Backend B")
        ids["MACHINE"] = mint["machine"]["daemonId"]
        b("remoteMachines.add", machineId=ids["MACHINE"], name="Machine A", hosts=["127.0.0.1"], port=a("system.status")["port"],
          fingerprint=a("server.pairingInfo")["certFingerprint"], credentialId=mint["credentialId"], token=mint["token"])
        ws = ids["WS"] = b("workspace.create", title="Forge", repositoryPath=repo)["workspace"]["id"]
        branch = b("workspace.get", workspaceId=ws)["workspace"].get("branch") or git("symbolic-ref", "--short", "HEAD", cwd=repo)
        ids["BRANCH"] = branch
        agent = ids["AGENT"] = b("agent.create", workspaceId=ws, provider="mock", name="Far", placement={"target": "remote"})["agent"]["id"]
        sub = Conn(sb)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
        sub.events(0.2)
        b("agent.sendMessage", agentId=agent, workspaceId=ws, content="hello there")
        out["idle"] = wait_idle(sub, 90)
        checkout = find_checkout(da, agent)
        out["checkout"] = [git("symbolic-ref", "--short", "HEAD", cwd=checkout),
                           [git("config", "--worktree", "--get", k, cwd=checkout) for k in
                            ("remote.origin.url", "remote.origin.fetch", "branch.intent/%s.remote" % agent, "branch.intent/%s.merge" % agent, "push.default")]]
        env = agent_env(checkout)
        gcp = env.get("GIT_CONFIG_PARAMETERS", "")
        out["env"] = [env.get("GH_TOKEN") == TOKEN, "git-credential --node --socket" in gcp, "'credential.https://github.com.helper='" in gcp]
        # git's quoting wraps the shell-quoted path once more: --socket '\''<path>'\''
        m = re.search(r"--socket '(?:\\'')?([^'\\]+)'", gcp)
        sock = m.group(1) if m else ""
        out["helper"] = [helper(binary, sock, None), helper(binary, sock, "ghp_spawnTimeValue")]
        # The gate off: the backend sends null and the machine's "none" wins over the spawn-time GH_TOKEN.
        b("settings.update", changes=[{"path": "sourceControl.github.exposeGitCredentialToChildren", "value": False}])
        time.sleep(1.5)
        out["gateOff"] = [helper(binary, sock, None), helper(binary, sock, "ghp_spawnTimeValue")]
        b("settings.update", changes=[{"path": "sourceControl.github.exposeGitCredentialToChildren", "value": True}])
        time.sleep(1.5)
        out["gateOn"] = helper(binary, sock, None)
        # git itself, with the agent's configuration, asks only that helper.
        fill = subprocess.run(["git", "-C", checkout, "credential", "fill"], input="protocol=https\nhost=github.com\n\n", capture_output=True, text=True,
                              env={"PATH": "/usr/bin:/bin", "HOME": "/nonexistent", "GIT_TERMINAL_PROMPT": "0", "GIT_CONFIG_NOSYSTEM": "1",
                                   "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_PARAMETERS": gcp}, timeout=60)
        out["gitFill"] = fill.stdout.replace(TOKEN, "TOKEN")
        cache = git("rev-parse", "--path-format=absolute", "--git-common-dir", cwd=checkout)
        b("agent.delete", agentId=agent, workspaceId=ws)
        deadline = time.time() + 30
        while time.time() < deadline and os.path.isdir(checkout):
            time.sleep(0.3)
        out["afterDelete"] = [os.path.isdir(checkout), git("branch", "--list", "intent/*", cwd=cache)]
        out["unreachable"] = helper(binary, os.path.join(scratch, "no-such.sock"), "ghp_spawnTimeValue")
    finally:
        stop(binary, da, pa)
        stop(binary, db, pb)
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()

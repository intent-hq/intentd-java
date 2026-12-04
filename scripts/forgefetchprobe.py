#!/usr/bin/env python3
"""Sub-agent fetch through the backend (node-link.md "Sub-agent fetch through the backend", nodeProtocol 17) between
two daemons on loopback. "GitHub" is a local bare repository: backend B reaches https://github.com/ only through an
insteadOf rewrite in its own environment, so nothing touches the network. A remote agent on machine A creates a
sub-agent that shares its checkout; the sub-agent's provider gets the rewrite of the workspace's GitHub URL to its
forge remote, its own helper socket and the helper first on PATH. With that environment, git fetch origin reaches B,
which refreshes the intent-forge namespace from "GitHub" and serves it; git push is refused; another agent's forge
remote is denied; with "GitHub" gone the fetch serves the last refs with a warning. Args: binary, scratch dir."""
import json
import os
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import daemon, res  # noqa: E402
from workersrestartprobe import stop  # noqa: E402

CODE = r"""
const kid = await ws.agent.create('Kid', 'hello there', { provider: 'mock' });
return 'kid ' + kid.ok;
"""


def wait_idle(sub, seconds):
    deadline = time.time() + seconds
    while time.time() < deadline:
        if any(e["event"]["type"] == "agent:idle" for e in sub.events(0.5)):
            return True
    return False


def agent_envs(cwd):
    want = os.path.realpath(cwd)
    found = []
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
            found.append(env)
    return found


def find_checkout(root, agent):
    for dp, dn, _ in os.walk(root):
        if os.path.basename(dp) == agent and "checkout" in dn and os.path.basename(os.path.dirname(dp)) == "agents":
            return os.path.join(dp, "checkout")
    return None


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    log = open(os.path.join(scratch, "daemons.log"), "w")
    os.environ["INTENTD_MCP_BRIDGE_EXE"] = binary
    # The daemons must not inherit the caller's git command-line configuration (credential helpers, say).
    os.environ.pop("GIT_CONFIG_PARAMETERS", None)
    os.environ.setdefault("INTENTD_GITHUB_API_BASE_URI", "http://127.0.0.1:9")
    os.environ.setdefault("INTENTD_GITHUB_LOGIN_BASE_URI", "http://127.0.0.1:9")
    os.environ["MOCK_AGENT_BEHAVIOR"] = json.dumps({"response": "Hi there.", "rules": [{
        "ifPromptContains": "make-kid", "response": "kid made",
        "toolCalls": [{"name": "workspace_api", "arguments": {"summary": "kid", "code": CODE}}]}]})
    out = {}
    ids = {}
    genv = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1", "HOME": "/nonexistent"}
    git = lambda *a, cwd, env=None: subprocess.run(["git", "-C", cwd] + list(a), env=env or genv, capture_output=True, text=True, timeout=120)
    # "GitHub": a bare repository with main and a tag.
    gh = os.path.join(scratch, "gh")
    up = os.path.join(scratch, "upstream")
    subprocess.run(["git", "init", "-q", "-b", "main", up], env=genv, check=True)
    with open(os.path.join(up, "README.md"), "w") as f:
        f.write("upstream\n")
    git("add", ".", cwd=up)
    git("-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", "upstream", cwd=up)
    git("tag", "v1", cwd=up)
    os.makedirs(os.path.join(gh, "acme"), exist_ok=True)
    subprocess.run(["git", "clone", "-q", "--bare", up, os.path.join(gh, "acme", "widgets.git")], env=genv, check=True)
    upstream = git("rev-parse", "HEAD", cwd=up).stdout.strip()
    repo = os.path.join(scratch, "repo")
    subprocess.run(["git", "init", "-q", "-b", "main", repo], env=genv, check=True)
    with open(os.path.join(repo, "README.md"), "w") as f:
        f.write("local\n")
    git("add", ".", cwd=repo)
    git("-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", "local", cwd=repo)
    git("remote", "add", "origin", "https://github.com/acme/widgets.git", cwd=repo)
    da, _, pa, sa = daemon(binary, scratch, "a", log)
    saved = {k: os.environ.get(k) for k in ("GIT_CONFIG_PARAMETERS", "GITHUB_TOKEN")}
    os.environ["GIT_CONFIG_PARAMETERS"] = "'url.file://%s/.insteadof'='https://github.com/'" % gh
    os.environ["GITHUB_TOKEN"] = "ghp_probeFakeToken0123456789"
    try:
        db, _, pb, sb = daemon(binary, scratch, "b", log)
    finally:
        for k, v in saved.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
    try:
        a = lambda m, **p: res(Conn(sa).call(m, p))
        b = lambda m, **p: res(Conn(sb).call(m, p))
        info = b("remoteMachines.backendInfo")
        mint = a("executor.mint", backendId=info["backendId"], backendName="Backend B")
        ids["MACHINE"] = mint["machine"]["daemonId"]
        b("remoteMachines.add", machineId=ids["MACHINE"], name="Machine A", hosts=["127.0.0.1"], port=a("system.status")["port"],
          fingerprint=a("server.pairingInfo")["certFingerprint"], credentialId=mint["credentialId"], token=mint["token"])
        ws = ids["WS"] = b("workspace.create", title="Fetch", repositoryPath=repo)["workspace"]["id"]
        far = ids["FAR"] = b("agent.create", workspaceId=ws, provider="mock", name="Far", placement={"target": "remote"})["agent"]["id"]
        sub = Conn(sb)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
        sub.events(0.2)
        b("agent.sendMessage", agentId=far, workspaceId=ws, content="make-kid now")
        wait_idle(sub, 120)
        kid = None
        deadline = time.time() + 60
        while time.time() < deadline and kid is None:
            kid = next((x["id"] for x in b("agent.list", workspaceId=ws)["agents"] if x["name"] == "Kid"), None)
            time.sleep(0.3)
        ids["KID"] = kid or "none"
        checkout = find_checkout(da, far)
        envs = []
        deadline = time.time() + 60
        while time.time() < deadline and len(envs) < 2:
            envs = agent_envs(checkout) if checkout else []
            time.sleep(0.5)
        kid_env = next((e for e in envs if "/forge" in e.get("GIT_CONFIG_PARAMETERS", "")), {})
        far_env = next((e for e in envs if "/forge" not in e.get("GIT_CONFIG_PARAMETERS", "")), {})
        gcp = kid_env.get("GIT_CONFIG_PARAMETERS", "")
        out["kidEnv"] = ["url.intent://ws/%s/agents/%s/forge.insteadof" % (ws, kid) in gcp.lower(),
                         "https://github.com/acme/widgets.git" in gcp, "git@github.com:acme/widgets.git" in gcp,
                         kid_env.get("PATH", "").split(":")[0].endswith("/bin"), bool(kid_env.get("INTENT_NODE_GIT_SOCKET")),
                         "credential.https://github.com.helper" in gcp]
        out["farEnv"] = ["/forge" in far_env.get("GIT_CONFIG_PARAMETERS", ""), "git-credential --node" in far_env.get("GIT_CONFIG_PARAMETERS", "")]
        out["origin"] = git("config", "--get", "remote.origin.url", cwd=checkout).stdout.strip()
        kenv = dict(genv)
        for k in ("GIT_CONFIG_PARAMETERS", "PATH", "INTENT_NODE_GIT_SOCKET"):
            if k in kid_env:
                kenv[k] = kid_env[k]
        fetch = git("fetch", "origin", cwd=checkout, env=kenv)
        out["fetch"] = [fetch.returncode, git("rev-parse", "refs/remotes/origin/main", cwd=checkout).stdout.strip() == upstream,
                        git("rev-parse", "-q", "--verify", "refs/tags/v1", cwd=checkout).returncode]
        out["namespace"] = [git("rev-parse", "refs/namespaces/intent-forge/refs/heads/main", cwd=repo).stdout.strip() == upstream,
                            git("symbolic-ref", "refs/namespaces/intent-forge/HEAD", cwd=repo).stdout.strip(),
                            git("rev-parse", "refs/namespaces/intent-forge/refs/tags/v1", cwd=repo).stdout.strip() == upstream,
                            git("rev-parse", "-q", "--verify", "refs/remotes/origin/main", cwd=repo).returncode]
        ls = git("ls-remote", "--symref", "origin", cwd=checkout, env=kenv)
        out["advertised"] = sorted(line.split("\t")[-1] for line in ls.stdout.strip().split("\n") if line)
        push = git("push", "origin", "HEAD:refs/heads/probe", cwd=checkout, env=kenv)
        out["push"] = [push.returncode != 0, [l for l in push.stderr.split("\n") if l.startswith("error: sub-agents")]]
        other = git("ls-remote", "intent://ws/%s/agents/%s/forge" % (ws, far), cwd=checkout, env=kenv)
        out["otherForge"] = [other.returncode != 0, [l for l in other.stderr.split("\n") if "node-git" in l]]
        # "GitHub" gone: the last fetched refs, with a warning.
        os.rename(os.path.join(gh, "acme"), os.path.join(gh, "gone"))
        time.sleep(5.5)
        again = git("fetch", "origin", cwd=checkout, env=kenv)
        out["fallback"] = [again.returncode, [l for l in again.stderr.split("\n") if l.startswith("warning:")]]
    finally:
        stop(binary, da, pa)
        stop(binary, db, pb)
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()

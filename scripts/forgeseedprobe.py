#!/usr/bin/env python3
"""A new remote checkout's caches are seeded from GitHub (intentd fec8cc1f1, CheckoutCache::seed) between two
daemons on loopback. INTENTD_GITHUB_GIT_BASE_URL points the machine's GitHub fetch at local bare repositories, so
nothing reaches github.com. Workspace W2's origin acme/gadgets exists there at an older commit: the machine fetches
GitHub's default branch into its cache under refs/intent/forge-seed/HEAD before the backend fetch, and the checkout
is at the launched base. A second agent's base is already in the cache, so it fetches nothing from GitHub. Workspace
W1's origin acme/widgets does not exist there: the GitHub fetch fails and the backend sends everything.
Args: binary, scratch dir."""
import json
import os
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import daemon, res  # noqa: E402
from workersrestartprobe import stop  # noqa: E402

GENV = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}


def git(*a, cwd):
    return subprocess.run(["git", "-C", cwd] + list(a), env=GENV, capture_output=True, text=True).stdout.strip()


def commit(repo, name):
    with open(os.path.join(repo, name), "w") as f:
        f.write(name + "\n")
    subprocess.run(["git", "-C", repo, "add", "."], env=GENV, check=True)
    subprocess.run(["git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", name], env=GENV, check=True)
    return git("rev-parse", "HEAD", cwd=repo)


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
    os.environ.setdefault("INTENTD_GITHUB_API_BASE_URI", "http://127.0.0.1:9")
    os.environ.setdefault("INTENTD_GITHUB_LOGIN_BASE_URI", "http://127.0.0.1:9")
    forge = os.path.join(scratch, "forge")
    os.makedirs(os.path.join(forge, "acme"), exist_ok=True)
    os.environ["INTENTD_GITHUB_GIT_BASE_URL"] = forge + "/"
    repos = {}
    for name in ("widgets", "gadgets"):
        repo = os.path.join(scratch, name)
        subprocess.run(["git", "init", "-q", "-b", "main", repo], env=GENV, check=True)
        repos[name] = [commit(repo, name + "-one")]
        if name == "gadgets":
            subprocess.run(["git", "clone", "-q", "--bare", repo, os.path.join(forge, "acme", "gadgets.git")], env=GENV, check=True)
        repos[name].append(commit(repo, name + "-two"))
        subprocess.run(["git", "-C", repo, "remote", "add", "origin", "git@github.com:acme/%s.git" % name], env=GENV, check=True)
    out = {}
    ids = {}
    da, _, pa, sa = daemon(binary, scratch, "a", log)
    # The backend resolves a fake token (never used on the network), so a top-level agent's launch carries forge.
    os.environ["GITHUB_TOKEN"] = "ghp_probeFakeToken0123456789"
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
        sub = Conn(sb)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
        sub.events(0.2)

        def run_agent(ws, name):
            agent = b("agent.create", workspaceId=ws, provider="mock", name=name, placement={"target": "remote"})["agent"]["id"]
            b("agent.sendMessage", agentId=agent, workspaceId=ws, content="hello there")
            deadline = time.time() + 90
            idle = False
            while time.time() < deadline and not idle:
                idle = any(e["event"]["data"].get("agentId") == agent for e in sub.events(0.5))
            co = find_checkout(da, agent)
            head = git("rev-parse", "HEAD", cwd=co) if co else None
            cache = git("rev-parse", "--path-format=absolute", "--git-common-dir", cwd=co) if co else None
            return idle, head, cache

        names = {repos["gadgets"][0]: "G1", repos["gadgets"][1]: "G2", repos["widgets"][0]: "W1", repos["widgets"][1]: "W2"}
        label = lambda sha: names.get(sha, sha)
        seed = lambda cache: label(git("rev-parse", "--verify", "-q", "refs/intent/forge-seed/HEAD", cwd=cache)) if cache else None
        w2 = b("workspace.create", title="Gadgets", repositoryPath=os.path.join(scratch, "gadgets"))["workspace"]["id"]
        idle, head, cache = run_agent(w2, "First")
        out["seeded"] = [idle, label(head), seed(cache)]
        # GitHub moves on; the next agent's base is already in the cache, so nothing is fetched from GitHub.
        subprocess.run(["git", "-C", os.path.join(forge, "acme", "gadgets.git"), "fetch", "-q", os.path.join(scratch, "gadgets"), "main:main"], env=GENV, check=True)
        idle, head, cache = run_agent(w2, "Second")
        out["cached"] = [idle, label(head), seed(cache)]
        w1 = b("workspace.create", title="Widgets", repositoryPath=os.path.join(scratch, "widgets"))["workspace"]["id"]
        idle, head, cache = run_agent(w1, "Third")
        out["unreachable"] = [idle, label(head), seed(cache)]
    finally:
        stop(binary, da, pa)
        stop(binary, db, pb)
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()

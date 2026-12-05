#!/usr/bin/env python3
"""Warm remote checkouts (intentd 91e4b736d; node-link "Warm checkouts") between two daemons on loopback. The
workspace's .intent/config.json has a cacheWarmScript, so backend B sends launch.warm with a prepared checkout.
Machine A (INTENTD_NODE_WARM_BYTE_COPY=1: this disk may not copy on write) builds a warm template after the first
agent's new checkout, in the background: a detached worktree at that agent's base where the warm script ran with
INTENT_REPO_CACHE_WARM=1. The next agent's new checkout gets the template's ignored directories before its setup
script runs, and they stay ignored (git status is clean). A workspace whose warm script fails records failed.json,
publishes no template, and its agent still starts. Args: binary, scratch dir."""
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


def make_repo(path, warm):
    subprocess.run(["git", "init", "-q", "-b", "main", path], env=GENV, check=True)
    open(os.path.join(path, ".gitignore"), "w").write("build/\nvendor/\nseen.txt\n")
    os.makedirs(os.path.join(path, ".intent"), exist_ok=True)
    open(os.path.join(path, ".intent", "config.json"), "w").write(json.dumps({
        "cacheWarmScript": warm, "setupScript": "ls build vendor > seen.txt 2>/dev/null; true"}))
    subprocess.run(["git", "-C", path, "add", "."], env=GENV, check=True)
    subprocess.run(["git", "-C", path, "-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", "init"], env=GENV, check=True)


def find(root, suffix):
    for dp, dn, fn in os.walk(root):
        for name in dn + fn:
            p = os.path.join(dp, name)
            if p.endswith(suffix):
                return p
    return None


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
    make_repo(os.path.join(scratch, "good"), "mkdir -p build vendor && echo \"$INTENT_REPO_CACHE_WARM\" > build/flag && echo v > vendor/v.txt")
    make_repo(os.path.join(scratch, "bad"), "mkdir -p build && echo nope && exit 3")
    out = {}
    ids = {}
    os.environ["INTENTD_NODE_WARM_BYTE_COPY"] = "1"
    try:
        da, _, pa, sa = daemon(binary, scratch, "a", log)
    finally:
        del os.environ["INTENTD_NODE_WARM_BYTE_COPY"]
    db, _, pb, sb = daemon(binary, scratch, "b", log)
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
            seen = open(os.path.join(co, "seen.txt")).read().split() if co and os.path.exists(os.path.join(co, "seen.txt")) else None
            return idle, co, seen

        def wait_file(suffix, limit=60):
            deadline = time.time() + limit
            while time.time() < deadline:
                found = find(da, suffix)
                if found:
                    return found
                time.sleep(0.3)
            return None

        good = b("workspace.create", title="Good", repositoryPath=os.path.join(scratch, "good"))["workspace"]["id"]
        idle, co, seen = run_agent(good, "First")
        state = wait_file(".warm/state.json")
        body = json.load(open(state)) if state else {}
        template = os.path.join(os.path.dirname(state), body.get("build", "")) if state else None
        out["first"] = [idle, seen, sorted(body), bool(template and os.path.isdir(template)),
                        open(os.path.join(template, "build", "flag")).read().strip() if template else None]
        idle, co, seen = run_agent(good, "Second")
        out["second"] = [idle, seen, open(os.path.join(co, "build", "flag")).read().strip() if co and os.path.exists(os.path.join(co, "build", "flag")) else None,
                         os.path.exists(os.path.join(co, "vendor", "v.txt")) if co else None, git("status", "--porcelain", cwd=co) if co else None]
        bad = b("workspace.create", title="Bad", repositoryPath=os.path.join(scratch, "bad"))["workspace"]["id"]
        idle, co, seen = run_agent(bad, "Third")
        failed = wait_file(".warm/failed.json") or None
        good_dirs = sorted(os.path.basename(p) for p in os.listdir(os.path.dirname(state))) if state else []
        bad_state = None
        if failed:
            bad_state = sorted(os.listdir(os.path.dirname(failed)))
        out["failed"] = [idle, seen, bool(failed), sorted(json.load(open(failed))) if failed else None, bad_state]
        out["goodWarmDir"] = [len([d for d in good_dirs if d.startswith("b")]), "state.json" in good_dirs]
    finally:
        stop(binary, da, pa)
        stop(binary, db, pb)
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()

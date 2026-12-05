#!/usr/bin/env python3
"""The automatic PR checks (intentd refresh_all_workspace_prs / spawn_pr_refresh_loop, automatic_pr_refresh.rs
refresh_prs_on_agent_idle, lib.rs sweep_workspace_git_roots_tallied / refresh_git_root_pr) on a second daemon of the
binary under test against a loopback GitHub stub, with the sweep period shortened by INTENTD_TEST_PR_REFRESH_SWEEP_MS:
the background sweep links an unlinked workspace's open branch PR and a registered git root's PR (gitRoot:updated),
does not read the forge again within the workspace's interval, shares one open-PR listing between the
workspaces of a repository, and prunes a root whose path is gone; an agent going
idle refreshes its workspace at once. Args: binary, scratch dir."""
import json
import os
import re
import shutil
import subprocess
import sys
import threading
import time
from http.server import ThreadingHTTPServer

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import githubprobe  # noqa: E402
from eventprobe import Conn  # noqa: E402
from machineprobe import res  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402

GENV = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}
BASE_ROUTE = githubprobe.route
LISTS = {}
HEADS = {"sweep": ("feat", 31), "sub": ("fix", 41), "idle": ("work", 51)}


def route(method, path, q, body):
    m = re.fullmatch(r"/repos/o/(\w+)/pulls", path)
    if m and m.group(1) in HEADS:
        repo = m.group(1)
        LISTS[repo] = LISTS.get(repo, 0) + 1
        ref, n = HEADS[repo]
        return 200, [githubprobe.pull(n, html_url=f"https://github.com/o/{repo}/pull/{n}", head={"ref": ref, "sha": "a" * 40},
                                      mergeable=None, mergeable_state=None)], {}
    m = re.fullmatch(r"/repos/o/(\w+)/pulls/(\d+)", path)
    if m and m.group(1) in HEADS:
        repo = m.group(1)
        ref, n = HEADS[repo]
        return 200, githubprobe.pull(n, html_url=f"https://github.com/o/{repo}/pull/{n}", head={"ref": ref, "sha": "a" * 40}), {}
    if path == "/rate_limit":
        return 200, {"resources": {"core": {"limit": 5000, "remaining": 4999, "reset": int(time.time()) + 3600}}}, {}
    return BASE_ROUTE(method, path, q, body)


def git(repo, *args):
    return subprocess.run(["git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@x", *args], env=GENV, check=True,
                          capture_output=True, text=True).stdout.strip()


def make_repo(path, branch, remote):
    subprocess.run(["git", "init", "-q", "-b", "main", path], env=GENV, check=True)
    open(os.path.join(path, "a.txt"), "w").write("a\n")
    git(path, "add", ".")
    git(path, "commit", "-q", "-m", "c0")
    git(path, "checkout", "-q", "-b", branch)
    git(path, "remote", "add", "origin", remote)


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    binary = os.path.abspath(binary)
    repo = os.path.join(scratch, "repo")
    make_repo(repo, "feat", "https://github.com/o/sweep.git")
    sub = os.path.join(scratch, "sub")
    make_repo(sub, "fix", "https://github.com/o/sub.git")
    gone = os.path.join(scratch, "gone")
    make_repo(gone, "x", "https://github.com/o/gone.git")
    idle_repo = os.path.join(scratch, "idlerepo")
    make_repo(idle_repo, "work", "https://github.com/o/idle.git")
    githubprobe.route = route
    srv = ThreadingHTTPServer(("127.0.0.1", 0), githubprobe.Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    base = "http://127.0.0.1:%d" % srv.server_address[1]
    d = os.path.join(scratch, "d")
    os.makedirs(os.path.join(d, "home"), exist_ok=True)
    bindir = os.path.join(scratch, "bin")
    os.makedirs(bindir)
    with open(os.path.join(bindir, "node"), "w") as f:
        f.write("#!/bin/sh\nexec '" + shutil.which("node") + "' \"$@\"\n")
    os.chmod(os.path.join(bindir, "node"), 0o755)
    reg = "const out = []; for (const p of %s) { try { out.push((await ws.git.registerRoot(p)).id ? 'ok' : 'x'); } catch (e) { out.push(String(e.message).slice(0, 80)); } } return 'PAN<' + JSON.stringify(out) + '>PA';"
    rules = [{"ifPromptContains": "register-roots", "response": "done", "emitToolBlocks": True, "toolCalls": [
        {"name": "workspace_api", "arguments": {"summary": "roots", "code": reg.replace("return 'PAN<'", "await ws.host.exec({ command: 'rm', args: ['-rf', %s] }); return 'PAN<'" % json.dumps(gone)) % json.dumps([sub, gone])}}]}]
    env = dict(os.environ)
    env.update({"PATH": bindir + ":/usr/bin:/bin", "HOME": os.path.join(d, "home"), "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"),
                "INTENTD_FILE_WATCH": "0", "INTENTD_MCP_BRIDGE_EXE": binary, "INTENTD_GITHUB_API_BASE_URI": base,
                "INTENTD_GITHUB_LOGIN_BASE_URI": base, "GITHUB_TOKEN": "fake-sweep-token", "INTENTD_TEST_PR_REFRESH_SWEEP_MS": "6000",
                "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1",
                "MOCK_AGENT_BEHAVIOR": json.dumps({"response": "ok", "rules": rules})})
    for k in ("INTENTD_TCP_PORT", "MOCK_AGENT_SESSION_MCP", "CLAUDE_CONFIG_DIR", "GH_TOKEN"):
        env.pop(k, None)
    log = open(os.path.join(scratch, "daemon.log"), "w")
    out = {}
    proc, sock = start(binary, d, env, log)
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        sub_events = Conn(sock)
        sub_events.call("events.subscribe", {"eventTypes": ["pr:linked", "gitRoot:updated", "gitRoot:unregistered", "agent:idle"]})
        sub_events.events(0.2)
        # The idle refresh: the agent's turn (it registers two roots and removes one's folder) ends, and its
        # workspace's PR and roots are checked at once, before the first sweep tick.
        ws2 = call("workspace.create", title="Idle", repositoryPath=idle_repo, skipWorktree=True, branch="work", repositoryOwner="o",
                   repositoryName="idle")["workspace"]["id"]
        a2 = call("agent.create", workspaceId=ws2, provider="mock", name="Idle")["agent"]["id"]
        call("agent.sendMessage", agentId=a2, workspaceId=ws2, content="register-roots now")
        idle_at = None
        seen = []
        t0 = time.time()
        while time.time() - t0 < 5:
            for e in sub_events.events(0.1):
                ev = e["event"]
                data = ev["data"]
                if ev["type"] == "agent:idle" and data.get("agentId") == a2 and idle_at is None:
                    idle_at = time.time()
                elif ev["type"] == "gitRoot:updated":
                    seen.append(["gitRoot:updated", data["gitRoot"].get("prNumber"), data["gitRoot"].get("prStatus")])
                elif ev["type"] == "gitRoot:unregistered":
                    seen.append(["gitRoot:unregistered", os.path.basename(data.get("path", ""))])
                elif ev["type"] == "pr:linked":
                    seen.append(["pr:linked", data.get("prNumber"), round(time.time() - idle_at, 1) < 2.0 if idle_at else None])
        out["idle"] = sorted(seen, key=json.dumps)
        w2 = call("workspace.get", workspaceId=ws2)["workspace"]
        out["idleWorkspace"] = [w2.get("prNumber"), w2.get("prStatus"), w2.get("displayStatus")]
        # The background sweep: a workspace without agents is linked on a sweep tick.
        ws = call("workspace.create", title="Sweep", repositoryPath=repo, skipWorktree=True, branch="feat", repositoryOwner="o",
                  repositoryName="sweep")["workspace"]["id"]
        ws_b = call("workspace.create", title="Sweep B", repositoryPath=repo, skipWorktree=True, branch="feat", repositoryOwner="o",
                    repositoryName="sweep")["workspace"]["id"]
        linked = {}
        t0 = time.time()
        while time.time() - t0 < 14 and len(linked) < 2:
            for e in sub_events.events(0.3):
                if e["event"]["type"] == "pr:linked" and e["event"]["workspaceId"] in (ws, ws_b):
                    linked[e["event"]["workspaceId"]] = e["event"]["data"].get("prNumber")
        # Both workspaces of the repository share one open-PR listing (the three-minute index).
        out["swept"] = [linked.get(ws), linked.get(ws_b), LISTS.get("sweep", 0)]
        lists = dict(LISTS)
        time.sleep(7)
        out["noRefetchWithinInterval"] = LISTS.get("sweep", 0) == lists.get("sweep", 0)
    finally:
        stop(binary, d, proc)
        srv.shutdown()
    print(json.dumps(out))


if __name__ == "__main__":
    main()

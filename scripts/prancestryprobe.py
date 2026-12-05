#!/usr/bin/env python3
"""ws.pr.snapshot's branch ancestry and local lead (protocol pr.md "Branch ancestry and forge-required updates" and
localAhead / localDiverged; intentd pr_ops.rs read_merge_requirements and pr_hints.rs local_branch_lead) on a second
daemon of the binary under test against a loopback GitHub stub: the live base tip from the merge-requirements read and
GitHub's compare give requirements.ancestry {known, behindBy}; a workspace checkout whose PR head branch has an
unpushed commit gives localAhead, a rebased one localDiverged, and a pushed one neither; a closed PR has neither.
Args: binary, scratch dir."""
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
BASE = "b" * 40
STATE = {}
BASE_ROUTE = githubprobe.route
CODE = r"""
const out = {};
for (const n of [11, 12]) {
  try {
    const s = await ws.pr.snapshot(n);
    out[n] = { state: s.state, ancestry: s.requirements.ancestry, localAhead: s.localAhead ?? null, localDiverged: s.localDiverged ?? null };
  } catch (e) { out[n] = String(e.message).slice(0, 200); }
}
return 'PAN<' + JSON.stringify(out) + '>PA';
"""


def git(repo, *args):
    return subprocess.run(["git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@x", *args], env=GENV, check=True,
                          capture_output=True, text=True).stdout.strip()


def mr(head):
    return {"data": {"repository": {"pullRequest": {
        "headRefOid": head, "baseRefName": "main", "baseRef": {"target": {"oid": BASE}}, "headRepository": {"id": "R1"},
        "mergeStateStatus": "CLEAN", "isInMergeQueue": False, "mergeQueueEntry": None, "timelineItems": {"nodes": []},
        "reviewDecision": "APPROVED",
        "commits": {"nodes": [{"commit": {"oid": head, "committedDate": "2026-01-01T00:00:00Z", "statusCheckRollup": {
            "contexts": {"pageInfo": {"hasNextPage": False, "endCursor": None}, "totalCount": 0, "nodes": []}}}}]}}}}}


def route(method, path, q, body):
    head = STATE["head"]
    if os.environ.get("PAN_DEBUG"):
        print("stub", method, path, file=sys.stderr)
    if path == "/graphql":
        qy = body.get("query", "")
        if "GetMergeRequirements" in qy:
            return 200, mr(head), {}
        if "GetReviewThreads" in qy:
            return 200, {"data": {"repository": {"pullRequest": {"reviewThreads": {
                "pageInfo": {"hasNextPage": False, "endCursor": None}, "nodes": []}}}}}, {}
        return 200, {"data": {"repository": {"pullRequest": {"reviewDecision": "APPROVED"}}}}, {}
    if path == "/repos/o/anc/pulls/11":
        return 200, githubprobe.pull(11, html_url="https://github.com/o/anc/pull/11", head={"ref": "feat", "sha": head},
                                     base={"ref": "main", "sha": BASE}), {}
    if path == "/repos/o/anc/pulls/12":
        return 200, githubprobe.pull(12, html_url="https://github.com/o/anc/pull/12", state="closed",
                                     head={"ref": "feat", "sha": head}, base={"ref": "main", "sha": BASE}), {}
    if path == f"/repos/o/anc/compare/{BASE}...{head}":
        STATE["compares"] = STATE.get("compares", 0) + 1
        return 200, {"behind_by": 3, "ahead_by": 2, "commits": []}, {}
    if path.endswith("/reviews") or path.endswith("/comments") or path.startswith("/repos/o/anc/rules/branches/"):
        return 200, [], {}
    if path.startswith("/repos/o/anc/commits/") and path.endswith("/check-runs"):
        return 200, {"check_runs": []}, {}
    if path == "/repos/o/anc/pulls":
        return 200, [], {}
    return BASE_ROUTE(method, path, q, body)


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    binary = os.path.abspath(binary)
    repo = os.path.join(scratch, "repo")
    subprocess.run(["git", "init", "-q", "-b", "main", repo], env=GENV, check=True)
    open(os.path.join(repo, "a.txt"), "w").write("a\n")
    git(repo, "add", ".")
    git(repo, "commit", "-q", "-m", "c0")
    c0 = git(repo, "rev-parse", "HEAD")
    git(repo, "checkout", "-q", "-b", "feat")
    open(os.path.join(repo, "b.txt"), "w").write("b\n")
    git(repo, "add", ".")
    git(repo, "commit", "-q", "-m", "c1 (the PR head)")
    c1 = git(repo, "rev-parse", "HEAD")
    open(os.path.join(repo, "c.txt"), "w").write("c\n")
    git(repo, "add", ".")
    git(repo, "commit", "-q", "-m", "c2 (unpushed fix)")
    STATE["head"] = c1

    githubprobe.route = route
    srv = ThreadingHTTPServer(("127.0.0.1", 0), githubprobe.Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()

    d = os.path.join(scratch, "d")
    os.makedirs(os.path.join(d, "home"), exist_ok=True)
    bindir = os.path.join(scratch, "bin")
    os.makedirs(bindir)
    with open(os.path.join(bindir, "node"), "w") as f:
        f.write("#!/bin/sh\nexec '" + shutil.which("node") + "' \"$@\"\n")
    os.chmod(os.path.join(bindir, "node"), 0o755)
    env = dict(os.environ)
    env.update({"PATH": bindir + ":/usr/bin:/bin", "HOME": os.path.join(d, "home"), "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"),
                "INTENTD_FILE_WATCH": "0", "INTENTD_MCP_BRIDGE_EXE": binary, "INTENTD_GITHUB_API_BASE_URI": "http://127.0.0.1:%d" % srv.server_address[1],
                "INTENTD_GITHUB_LOGIN_BASE_URI": "http://127.0.0.1:%d" % srv.server_address[1], "GITHUB_TOKEN": "fake-anc-token",
                "MOCK_AGENT_BEHAVIOR": json.dumps({"response": "ok", "rules": [
                    {"ifPromptContains": "snap-", "response": "snapped", "emitToolBlocks": True,
                     "toolCalls": [{"name": "workspace_api", "arguments": {"summary": "snap", "code": CODE}}]}]})})
    for k in ("INTENTD_TCP_PORT", "MOCK_AGENT_SESSION_MCP", "CLAUDE_CONFIG_DIR", "GH_TOKEN"):
        env.pop(k, None)
    log = open(os.path.join(scratch, "daemon.log"), "w")
    out = {}
    proc, sock = start(binary, d, env, log)
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        ws = call("workspace.create", title="Ancestry", repositoryPath=repo, skipWorktree=True, repositoryOwner="o",
                  repositoryName="anc")["workspace"]["id"]
        agent = call("agent.create", workspaceId=ws, provider="mock", name="Snap")["agent"]["id"]
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
        sub.events(0.2)

        def turn(text):
            call("agent.sendMessage", agentId=agent, workspaceId=ws, content=text)
            deadline = time.time() + 90
            while time.time() < deadline:
                if any(e["event"]["data"].get("agentId") == agent for e in sub.events(0.5)):
                    break
            conv = call("agent.getConversation", agentId=agent)["messages"]
            if os.environ.get("PAN_DEBUG"):
                g = call("agent.get", agentId=agent)["agent"]
                print(json.dumps({k: g.get(k) for k in ("status", "lastError", "stopReason", "provider")}), file=sys.stderr)
            found = re.findall(r"PAN<(.*?)>PA", json.dumps(conv))
            if not found:
                return {"missing": json.dumps(conv)[-300:]}
            text = found[-1]
            for _ in range(3):
                try:
                    return json.loads(text)
                except json.JSONDecodeError:
                    text = json.loads('"' + text + '"')
            return text

        out["ahead"] = turn("snap-ahead")
        # A local rebase: feat is now a different commit off c0, so the PR head has a commit it lacks.
        git(repo, "checkout", "-q", "main")
        git(repo, "branch", "-q", "-D", "feat")
        git(repo, "checkout", "-q", "-b", "feat", c0)
        open(os.path.join(repo, "d.txt"), "w").write("d\n")
        git(repo, "add", ".")
        git(repo, "commit", "-q", "-m", "rebased fix")
        out["diverged"] = turn("snap-diverged")
        git(repo, "update-ref", "refs/remotes/origin/feat", "refs/heads/feat")
        out["pushed"] = turn("snap-pushed")
        out["compares"] = STATE.get("compares", 0)
    finally:
        stop(binary, d, proc)
        srv.shutdown()
    text = json.dumps(out).replace(c1, "C1").replace(BASE, "BASE")
    print(text)


if __name__ == "__main__":
    main()

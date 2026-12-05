#!/usr/bin/env python3
"""ws.pr.snapshot's overlappingPrs (intentd pr_overlap.rs, 91c77f0fa; PROTOCOL §5.7) on a second daemon of the binary
under test against a loopback GitHub stub (prsnapshotprobe.py's routes plus the ListOpenPrFiles GraphQL listing; never
api.github.com). Other open PRs into the same base that edit this PR's files are listed most shared files first with
the shared paths; a PR into another base or with no shared file is left out; a PR whose file list was cut makes the
report incomplete. The listing is cached per repository for five minutes. Args: binary, scratch dir."""
import json
import os
import subprocess
import sys
import tempfile
import threading
import time
from http.server import ThreadingHTTPServer

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import githubprobe  # noqa: E402
import prsnapshotprobe  # noqa: E402
from eventprobe import Conn  # noqa: E402
from machineprobe import res  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402

LISTING_DOWN = {"down": False}


def pr(number, base, files, changed=None):
    return {"number": number, "title": f"PR {number} " + "x" * (250 if number == 11 else 0),
            "url": f"https://github.com/o/snap/pull/{number}", "baseRefName": base,
            "changedFiles": len(files) if changed is None else changed, "files": {"nodes": [{"path": f} for f in files]}}


def route(method, path, q, body):
    if path == "/graphql" and "ListOpenPrFiles" in (body.get("query") or ""):
        if LISTING_DOWN["down"]:
            return 502, {"message": "listing down"}, {}
        return 200, {"data": {"repository": {"pullRequests": {"totalCount": 5, "nodes": [
            pr(7, "main", ["a.txt", "b.txt", "c.txt"]),
            pr(11, "main", ["c.txt", "b.txt", "z.txt"]),
            pr(12, "main", ["d.txt"]),
            pr(13, "release", ["a.txt"]),
            pr(14, "main", ["a.txt"], changed=200)]}}}}, {}
    return prsnapshotprobe.route(method, path, q, body)


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    binary = os.path.abspath(binary)
    githubprobe.route = route
    srv = ThreadingHTTPServer(("127.0.0.1", 0), githubprobe.Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    base = "http://127.0.0.1:%d" % srv.server_address[1]
    d = os.path.join(scratch, "d")
    os.makedirs(os.path.join(d, "home"), exist_ok=True)
    code = "return JSON.stringify((await ws.pr.snapshot(7)).overlappingPrs ?? null);"
    behavior = {"response": "ok", "rules": [{"ifPromptContains": "overlap-now", "response": "read", "emitToolBlocks": True,
                                             "toolCalls": [{"name": "workspace_api", "arguments": {"summary": "overlap", "code": code}}]}]}
    env = dict(os.environ)
    env.update({"PATH": "/usr/bin:/bin", "HOME": os.path.join(d, "home"), "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"),
                "INTENTD_FILE_WATCH": "0", "INTENTD_GITHUB_API_BASE_URI": base, "INTENTD_GITHUB_LOGIN_BASE_URI": base,
                "GITHUB_TOKEN": "e2e-fake-github-token", "INTENTD_DISABLE_GH_CREDENTIALS": "1",
                "MOCK_AGENT_BEHAVIOR": json.dumps(behavior), "INTENTD_MCP_BRIDGE_EXE": binary})
    for k in ("INTENTD_TCP_PORT", "GH_TOKEN"):
        env.pop(k, None)
    log = open(os.path.join(scratch, "daemon.log"), "w")
    out = {}
    proc, sock = start(binary, d, env, log)
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        repo = tempfile.mkdtemp(dir=scratch)
        subprocess.run(["git", "init", "-q", "-b", "main", repo], check=True, capture_output=True)
        ws = call("workspace.create", title="Overlap", repositoryPath=repo, skipWorktree=True,
                  repositoryOwner="o", repositoryName="snap")["workspace"]["id"]
        agent = call("agent.create", workspaceId=ws, provider="mock", name="Reader")["agent"]["id"]
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
        sub.events(0.2)

        def snapshot_overlaps():
            call("agent.sendMessage", agentId=agent, workspaceId=ws, content="overlap-now")
            deadline = time.time() + 60
            while time.time() < deadline:
                if any(e["event"]["data"].get("agentId") == agent for e in sub.events(0.4)):
                    break
            conv = call("agent.getConversation", agentId=agent)["messages"]
            results = [b for m in conv for b in m["contentBlocks"] if b.get("type") == "tool_result"]
            text = "".join(o.get("text", "") for o in (results[-1].get("output") or [])) if results else ""
            try:
                return json.loads(json.loads(text)) if text.startswith('"') else json.loads(text)
            except ValueError:
                return text[:500]

        found = snapshot_overlaps()
        if isinstance(found, dict):
            for p in found.get("prs") or []:
                p["title"] = [len(p["title"]), p["title"][-1]]
        out["overlaps"] = found
        LISTING_DOWN["down"] = True
        # The listing is reused for five minutes per repository, so a later outage does not hide it.
        out["cached"] = snapshot_overlaps() is not None
    finally:
        stop(binary, d, proc)
        srv.shutdown()
    print(json.dumps(out))


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""Explicit GitLab resource reads (§5.52 sourceControl.read.capture/detail/release) on a second
daemon against a loopback GitLab stub (sourceControl.gitlab.apiBaseUrl; never gitlab.com): strict
params and target validation; capture needs a connected instance; issue detail; the merge-request
qualified snapshot (pipeline and jobs, approvals, discussions, project policy, per-signal
availability, quota headers); a rate-limited optional read; a hidden project and a missing MR as
failure outcomes; release. Args: binary, scratch dir."""
import json
import os
import re
import sys
import threading
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402

BASE = "https://gitlab.com"
SHA = "a" * 40
STATE = {"approvals429": False}


class Stub(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def reply(self, status, body, headers=None):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.headers.get("Authorization", "") != "Bearer glpat-read":
            return self.reply(401, {"message": "401 Unauthorized"})
        url = urllib.parse.urlsplit(self.path)
        path = url.path
        quota = {"RateLimit-Limit": "2000", "RateLimit-Remaining": "1999", "RateLimit-Reset": "1790899200"}
        if path == "/api/v4/user":
            return self.reply(200, {"id": 9, "username": "owner"})
        if path == "/api/v4/personal_access_tokens/self":
            return self.reply(200, {"scopes": ["api"]})
        if path == "/api/v4/projects/Team%2FSub%2FApp/issues/7":
            return self.reply(200, {"iid": 7, "title": "Bug", "description": None, "state": "opened",
                                    "web_url": BASE + "/Team/Sub/App/-/issues/7", "author": {"username": "alice"},
                                    "created_at": "2026-01-01T00:00:00Z", "updated_at": "2026-01-02T00:00:00Z"}, quota)
        if path == "/api/v4/projects/Team%2FSub%2FApp/merge_requests/17":
            return self.reply(200, {"iid": 17, "title": "Feature", "description": "Body", "state": "opened", "draft": False,
                                    "web_url": BASE + "/Team/Sub/App/-/merge_requests/17", "author": {"username": "bob"},
                                    "source_branch": "feat", "target_branch": "main", "source_project_id": 41,
                                    "target_project_id": 41, "sha": SHA, "detailed_merge_status": "not_approved",
                                    "head_pipeline": {"id": 900, "sha": SHA, "status": "running", "project_id": 41,
                                                      "web_url": BASE + "/Team/Sub/App/-/pipelines/900",
                                                      "started_at": "2026-01-02T00:00:00Z"},
                                    "created_at": "2026-01-01T00:00:00Z", "updated_at": "2026-01-02T00:00:00Z"}, quota)
        if path == "/api/v4/projects/Team%2FSub%2FApp":
            return self.reply(200, {"id": 41, "only_allow_merge_if_pipeline_succeeds": True,
                                    "only_allow_merge_if_all_discussions_are_resolved": True})
        if path == "/api/v4/projects/Team%2FSub%2FApp/merge_requests/17/approvals":
            if STATE["approvals429"]:
                return self.reply(429, {"message": "Retry later"})
            return self.reply(200, {"approved": False, "approvals_required": 2, "approvals_left": 1,
                                    "approved_by": [{"user": {"username": "carol"}}]})
        if path == "/api/v4/projects/41/pipelines/900/jobs":
            return self.reply(200, [{"name": "test", "status": "success", "allow_failure": False, "web_url": BASE + "/j/1"},
                                    {"name": "lint", "status": "failed", "allow_failure": True},
                                    {"name": "deploy", "status": "manual", "allow_failure": False}])
        if path == "/api/v4/projects/Team%2FSub%2FApp/merge_requests/17/discussions":
            return self.reply(200, [{"notes": [{"system": False, "resolvable": False}, {"system": True, "resolvable": False}]},
                                    {"notes": [{"system": False, "resolvable": True, "resolved": False},
                                               {"system": False, "resolvable": True, "resolved": False}]},
                                    {"notes": [{"system": False, "resolvable": True, "resolved": True}]}])
        if path.startswith("/api/v4/projects/Team%2FHidden"):
            return self.reply(404, {"message": "404 Project Not Found"}, quota)
        return self.reply(404, {"message": "404 Not Found"})


def res(r):
    if "error" in r:
        e = r["error"]
        return [e["code"], e["message"]] + ([e["data"]] if "data" in e else [])
    return r["result"]


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    d2 = os.path.join(scratch, "d2")
    os.makedirs(os.path.join(d2, "home"), exist_ok=True)
    stub = ThreadingHTTPServer(("127.0.0.1", 0), Stub)
    threading.Thread(target=stub.serve_forever, daemon=True).start()
    env = dict(os.environ)
    env.update({"PATH": "/usr/bin:/bin", "HOME": os.path.join(d2, "home"),
                "INTENTD_WORKSPACES_DIR": os.path.join(d2, "workspaces")})
    for k in ("GITLAB_TOKEN", "INTENTD_GITLAB_API_BASE_URI", "INTENTD_TCP_PORT"):
        env.pop(k, None)
    log = open(os.path.join(scratch, "d2.log"), "w")
    out = {}
    ids = {}
    proc, sock = start(binary, d2, env, log)
    try:
        c = Conn(sock)
        call = lambda m, **p: res(c.call(m, p))
        rd = lambda m, **p: call("sourceControl.read." + m, **p)
        ws = ids["WS"] = call("workspace.create", title="Reads")["workspace"]["id"]
        call("settings.update", changes=[{"path": "sourceControl.gitlab.apiBaseUrl",
                                          "value": "http://127.0.0.1:%d" % stub.server_address[1]}])
        out["notConnected"] = rd("capture", workspaceId=ws)
        call("sourceControl.connect", provider="gitlab", method="pat", token="glpat-read")
        out["captureErrors"] = [rd("capture"), rd("capture", workspaceId=ws, x=1), rd("capture", workspaceId="nope")]
        cap = rd("capture", workspaceId=ws)
        ids["READ"] = cap["readLifetimeId"]
        out["capture"] = cap
        repo = {"provider": "gitlab", "instanceBaseUrl": BASE, "projectPath": "Team/Sub/App"}
        tgt = lambda kind, n, **r: {"repository": {**repo, **r}, "kind": kind, "number": n}
        d = lambda target, **p: rd("detail", workspaceId=ws, readLifetimeId=cap["readLifetimeId"], target=target, **p)
        out["detailErrors"] = [d(tgt("issue", 0)), d(tgt("pull-request", 1)), d(tgt("issue", 1, provider="github")),
                               d(tgt("issue", 1, projectPath="solo")), d(tgt("issue", 1, instanceBaseUrl="https://gitlab.com/")),
                               d(tgt("issue", "1")), d(tgt("issue", 1), refresh=None),
                               d(tgt("issue", 1, instanceBaseUrl="https://other.example")),
                               rd("detail", workspaceId=ws, readLifetimeId="nope", target=tgt("issue", 1))]
        out["issue"] = d(tgt("issue", 7))
        out["mr"] = d(tgt("merge-request", 17), refresh=True)
        STATE["approvals429"] = True
        mr = d(tgt("merge-request", 17))
        out["mrRateLimited"] = [mr["outcome"]["snapshot"]["availability"], mr["outcome"]["snapshot"]["reviews"],
                                mr["outcome"]["snapshot"]["requirements"]["approvals"]]
        out["failures"] = [d(tgt("issue", 99))["outcome"], d(tgt("merge-request", 3, projectPath="Team/Hidden"))["outcome"]]
        out["release"] = [rd("release", workspaceId=ws, readLifetimeId=cap["readLifetimeId"]),
                          rd("release", workspaceId=ws, readLifetimeId=cap["readLifetimeId"]),
                          d(tgt("issue", 7))]
    finally:
        stop(binary, d2, proc)
        stub.shutdown()
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    text = re.sub(r'"daemonId": "[0-9a-f-]{36}"', '"daemonId": "DAEMON"', text)
    text = re.sub(r'"authorityGeneration": "\d+"', '"authorityGeneration": "N"', text)
    print(text)


if __name__ == "__main__":
    main()

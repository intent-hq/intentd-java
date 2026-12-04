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
LIST = []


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
        if path == "/api/v4/projects/Team%2FSub%2FApp/merge_requests/17/discussions" and "per_page=100" in url.query:
            return self.reply(200, [{"notes": [{"system": False, "resolvable": False}, {"system": True, "resolvable": False}]},
                                    {"notes": [{"system": False, "resolvable": True, "resolved": False},
                                               {"system": False, "resolvable": True, "resolved": False}]},
                                    {"notes": [{"system": False, "resolvable": True, "resolved": True}]}])
        q = dict(urllib.parse.parse_qsl(url.query))
        if path == "/api/v4/projects/Team%2FSub%2FApp/merge_requests":
            LIST.append(["mr", q])
            rows = [{"iid": 1, "title": "Open one", "state": "opened", "web_url": BASE + "/Team/Sub/App/-/merge_requests/1"},
                    {"iid": 2, "title": "Merged", "state": "merged", "draft": False, "source_branch": "a", "target_branch": "main",
                     "web_url": BASE + "/Team/Sub/App/-/merge_requests/2", "author": {"username": "dan"}, "sha": SHA,
                     "detailed_merge_status": "mergeable", "created_at": "2026-01-01T00:00:00Z", "updated_at": "2026-01-01T00:00:00Z"},
                    {"iid": 3, "title": "Closed", "state": "closed", "web_url": BASE + "/Other/-/merge_requests/3"}]
            page = int(q.get("page", 1))
            return self.reply(200, rows if page == 1 else [], {"x-next-page": "2" if page == 1 else ""})
        if path == "/api/v4/projects/Team%2FSub%2FApp/issues":
            LIST.append(["issue", q])
            return self.reply(200, [{"iid": 7, "title": "Bug", "description": "x", "state": "opened",
                                     "web_url": BASE + "/Team/Sub/App/-/issues/7", "author": {"username": "alice"},
                                     "created_at": "2026-01-01T00:00:00Z", "updated_at": "2026-01-01T00:00:00Z"}], {"x-next-page": ""})
        if path == "/api/v4/projects/Team%2FSub%2FApp/merge_requests/17/discussions" and "page" in q:
            page = int(q["page"])
            if page == 1:
                body = [{"id": "d1", "individual_note": True, "notes": [{"id": 11, "system": False, "resolvable": False, "body": "General",
                                                                          "author": {"username": "eve"}, "created_at": "2026-01-01T00:00:00Z"}]},
                        {"id": "d2", "individual_note": False, "notes": [
                            {"id": 12, "system": False, "resolvable": True, "resolved": False, "body": "Fix", "author": {"username": "fay"},
                             "created_at": "2026-01-01T00:00:00Z", "position": {"new_path": "a.py", "new_line": 3, "head_sha": SHA}},
                            {"id": 13, "system": True, "resolvable": False, "body": "changed"},
                            {"id": 14, "system": False, "resolvable": True, "resolved": False, "body": "Done", "author": {"username": "bob"},
                             "created_at": "2026-01-02T00:00:00Z"}]}]
                return self.reply(200, body, {"x-next-page": "2"})
            return self.reply(200, [{"id": "d3", "individual_note": True, "notes": [{"id": 15, "system": True, "resolvable": False}]}],
                              {"x-next-page": ""})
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
        sc = lambda m, **p: rd(m, **p)
        out["scopedErrors"] = [sc("captureScoped"), sc("captureScoped", context={"kind": "org"}),
                               sc("captureScoped", context={"kind": "host", "workspaceId": ws}),
                               sc("captureScoped", context={"kind": "workspace"})]
        host = sc("captureScoped", context={"kind": "host"})
        ids["HOST"] = host["readLifetimeId"]
        wsc = sc("captureScoped", context={"kind": "workspace", "workspaceId": ws})
        ids["WSREAD"] = wsc["readLifetimeId"]
        out["scoped"] = [sorted(host), host["context"], wsc["context"]]
        hc = {"context": {"kind": "host"}, "readLifetimeId": host["readLifetimeId"]}
        out["detailScoped"] = [sorted(sc("detailScoped", **hc, target=tgt("issue", 7))),
                               sc("detailScoped", context={"kind": "workspace", "workspaceId": ws}, readLifetimeId=host["readLifetimeId"],
                                  target=tgt("issue", 7))]
        lq = lambda **q: {"state": "open", "filter": "all", "search": "", "limit": 20, **q}
        mrl = sc("list", **hc, repository=repo, kind="merge-request", query=lq(state="closed"))
        nxt = mrl["outcome"].get("nextCursor")
        out["list"] = [mrl["outcome"], mrl["query"],
                       sc("list", **hc, repository=repo, kind="merge-request", query=lq(state="closed", cursor=nxt))["outcome"],
                       sc("list", **hc, repository=repo, kind="issue", query=lq(filter="assigned", search="bug fix"))["outcome"],
                       sc("list", **hc, repository=repo, kind="merge-request", query=lq(filter="involves"))["outcome"],
                       sc("list", **hc, repository=repo, kind="issue", query=lq(state="merged"))["outcome"],
                       sc("list", **hc, repository=repo, kind="issue", query=lq(filter="review-requested"))["outcome"]]
        out["listErrors"] = [sc("list", **hc, repository=repo, kind="merge-request", query=lq(cursor=nxt)),
                             sc("list", **hc, repository=repo, kind="merge-request", query=lq(limit=0)),
                             sc("list", **hc, repository=repo, kind="merge-request", query=lq(cursor=None)),
                             sc("list", **hc, repository=repo, kind="pull-request", query=lq()),
                             sc("list", **hc, repository=repo, kind="issue", query={"state": "open", "filter": "all", "limit": 5})]
        out["listCalls"] = LIST
        dp = sc("discussions", **hc, target=tgt("merge-request", 17), page={"limit": 2})
        out["discussions"] = [dp["outcome"], sc("discussions", **hc, target=tgt("merge-request", 17),
                                                page={"limit": 2, "cursor": dp["outcome"]["nextCursor"]})["outcome"],
                              sc("discussions", **hc, target=tgt("issue", 7), page={"limit": 2})]
        known = os.path.join(scratch, "known")
        os.makedirs(known)
        import subprocess
        genv = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}
        subprocess.run(["git", "init", "-q", known], env=genv, check=True)
        subprocess.run(["git", "-C", known, "-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "--allow-empty", "-m", "x"], env=genv, check=True)
        subprocess.run(["git", "-C", known, "remote", "add", "origin", "https://gitlab.com/Team/Sub/App.git"], env=genv, check=True)
        call("workspace.create", title="Known", repositoryPath=known)
        out["known"] = [sc("resolveKnownRepository", **hc, path=known)["selection"],
                        sc("resolveKnownRepository", **hc, path=os.path.join(scratch, "nope")),
                        sc("resolveKnownRepository", context={"kind": "workspace", "workspaceId": ws}, readLifetimeId=wsc["readLifetimeId"], path=known)]
        out["releaseScoped"] = [sc("releaseScoped", context={"kind": "workspace", "workspaceId": ws}, readLifetimeId=host["readLifetimeId"]),
                                sc("releaseScoped", **hc), sc("releaseScoped", **hc)]
    finally:
        stop(binary, d2, proc)
        stub.shutdown()
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    text = re.sub(r'"daemonId": "[0-9a-f-]{36}"', '"daemonId": "DAEMON"', text)
    text = re.sub(r'"authorityGeneration": "\d+"', '"authorityGeneration": "N"', text)
    text = re.sub(r'"(nextCursor|cursor)": "[0-9a-f-]{36}"', r'"\1": "CURSOR"', text)
    text = text.replace(scratch, "SCRATCH")
    print(text)


if __name__ == "__main__":
    main()

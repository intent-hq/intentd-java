#!/usr/bin/env python3
"""GitLab project checkout browsing (§5.53) on a second daemon against a loopback GitLab stub
(sourceControl.gitlab.apiBaseUrl; never gitlab.com): request DTO errors; capture without a
connection (not-connected) and with a foreign instance (invalid-target); capture with the stored
PAT; project pages (membership list, search, x-next-page cursors bound to the lease and search);
a project by path and by merge-request URL (target project, contextUrl), not-found and denied
projects, owner avatars; branch pages with prefix search; stale references; release.
Args: binary, scratch dir."""
import base64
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

LOG = []
MOVED = {"on": False}
SHA = "0123456789abcdef0123456789abcdef01234567"


def project(path, default="main", avatar=None):
    ns = path.rsplit("/", 1)[0]
    return {"id": abs(hash(path)) % 1000, "path_with_namespace": path, "web_url": "https://gitlab.com/" + path,
            "default_branch": default, "namespace": {"full_path": ns, "avatar_url": avatar}}


PROJECTS = [project("team/app", avatar="/uploads/team.png"), project("team/sub/lib", default=None),
            project("solo/tool", avatar="https://cdn.example/a.png")]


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

    def do_POST(self):
        n = int(self.headers.get("Content-Length", "0"))
        body = json.loads(self.rfile.read(n).decode() or "{}")
        LOG.append([self.path, body])
        if self.headers.get("Authorization", "") != "Bearer glpat-checkout":
            return self.reply(401, {"message": "401 Unauthorized"})
        if self.path == "/api/v4/projects":
            ns = {11: "team", 13: "team/sub"}.get(body.get("namespace_id"))
            if body.get("path") == "app":
                return self.reply(400, {"message": {"path": ["has already been taken"], "name": ["has already been taken"]}})
            if body.get("path") == "bad":
                return self.reply(400, {"message": {"name": ["is invalid"]}})
            if ns == "team/sub" and body.get("path") == "denied":
                return self.reply(403, {"message": "403 Forbidden"})
            created = project(ns + "/" + body["path"])
            PROJECTS.append(created)
            return self.reply(201, created)
        return self.reply(404, {"message": "404 Not Found"})

    def do_GET(self):
        token = self.headers.get("Authorization", "")
        url = urllib.parse.urlsplit(self.path)
        q = dict(urllib.parse.parse_qsl(url.query))
        LOG.append([url.path, q])
        if token != "Bearer glpat-checkout":
            return self.reply(401, {"message": "401 Unauthorized"})
        if url.path == "/api/v4/user":
            return self.reply(200, {"id": 9, "username": "owner", "name": "Owner"})
        if url.path == "/api/v4/personal_access_tokens/self":
            return self.reply(200, {"scopes": ["api"]})
        if url.path == "/api/v4/namespaces":
            groups = [{"id": 11, "kind": "group", "full_path": "team", "name": "Team", "avatar_url": "/uploads/t.png"},
                      {"id": 12, "kind": "user", "full_path": "someone", "name": "Someone"},
                      {"id": 13, "kind": "group", "full_path": "team/sub", "name": "Sub"}]
            if q.get("search"):
                groups = [g for g in groups if q["search"] in g["full_path"]]
            page, per = int(q.get("page", 1)), int(q.get("per_page", 20))
            chunk = groups[(page - 1) * per: page * per]
            more = page * per < len(groups)
            return self.reply(200, chunk, {"x-next-page": str(page + 1) if more else ""})
        if url.path.startswith("/api/v4/namespaces/"):
            full = urllib.parse.unquote(url.path[len("/api/v4/namespaces/"):])
            known = {"team": 11, "team/sub": 13}
            if full not in known:
                return self.reply(404, {"message": "404 Namespace Not Found"})
            return self.reply(200, {"id": known[full], "full_path": full})
        if url.path == "/api/v4/projects":
            items = PROJECTS if not q.get("search") else [p for p in PROJECTS if q["search"] in p["path_with_namespace"]]
            page, per = int(q.get("page", 1)), int(q.get("per_page", 20))
            chunk = items[(page - 1) * per: page * per]
            more = page * per < len(items)
            return self.reply(200, chunk, {"x-next-page": str(page + 1) if more else ""})
        f = re.fullmatch(r"/api/v4/projects/([^/]+)/repository/files/\.intent%2Fconfig\.json", url.path)
        if f:
            if urllib.parse.unquote(f.group(1)) != "team/app" or q.get("ref") != SHA:
                return self.reply(404, {"message": "404 File Not Found"})
            content = base64.b64encode(json.dumps({"setupScript": "npm ci", "custom": 1}).encode()).decode()
            return self.reply(200, {"file_path": ".intent/config.json", "commit_id": SHA, "encoding": "base64",
                                    "content": content[:20] + "\n" + content[20:]})
        one = re.fullmatch(r"/api/v4/projects/([^/]+)/repository/branches/([^/]+)", url.path)
        if one:
            name = urllib.parse.unquote(one.group(2))
            if name not in ("main", "release/a", "release/b", "dev"):
                return self.reply(404, {"message": "404 Branch Not Found"})
            sha = "f" * 40 if (MOVED["on"] and name == "dev") else SHA
            return self.reply(200, {"name": name, "commit": {"id": sha}, "protected": name == "main"})
        m = re.fullmatch(r"/api/v4/projects/([^/]+)(/repository/branches)?", url.path)
        if m:
            path = urllib.parse.unquote(m.group(1))
            if path == "team/secret":
                return self.reply(403, {"message": "403 Forbidden"})
            found = [p for p in PROJECTS if p["path_with_namespace"] == path]
            if not found:
                return self.reply(404, {"message": "404 Project Not Found"})
            if not m.group(2):
                return self.reply(200, found[0])
            names = ["main", "release/a", "release/b", "dev"]
            search = q.get("search", "")
            if search.startswith("^"):
                names = [n for n in names if n.startswith(search[1:])]
            page, per = int(q.get("page", 1)), int(q.get("per_page", 20))
            chunk = names[(page - 1) * per: page * per]
            more = page * per < len(names)
            return self.reply(200, [{"name": n, "commit": {"id": SHA}, "protected": n == "main"} for n in chunk],
                              {"x-next-page": str(page + 1) if more else ""})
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
    origin = "http://127.0.0.1:%d" % stub.server_address[1]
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
        ck = lambda m, **p: call("sourceControl.checkout." + m, **p)
        call("settings.update", changes=[{"path": "sourceControl.gitlab.apiBaseUrl", "value": origin}])
        out["dtoErrors"] = [ck("capture"), ck("capture", provider="gitlab", extra=1), ck("capture", provider=5),
                            ck("capture", provider="github"), ck("capture", provider="gitlab", includeOwnerAvatar="yes"),
                            ck("projects", checkoutId="x"), ck("branches", checkoutId="x", revision="y", projectPath="a/b", limit=-1),
                            ck("release", checkoutId="x", revision="y", z=1)]
        out["notConnected"] = ck("capture", provider="gitlab")
        out["connect"] = sorted(call("sourceControl.connect", provider="gitlab", method="pat", token="glpat-checkout"))
        out["foreign"] = ck("capture", provider="gitlab", instanceBaseUrl="https://gitlab.example")
        cap = ck("capture", provider="gitlab", instanceBaseUrl="https://gitlab.com", includeOwnerAvatar=True)
        ids["CK"], ids["REV"] = cap["value"]["checkoutId"], cap["value"]["revision"]
        out["capture"] = cap
        b = {"checkoutId": ids["CK"], "revision": ids["REV"]}
        first = ck("projects", limit=2, **b)
        cursor = first["value"].get("nextCursor")
        out["projects"] = [first, ck("projects", limit=2, cursor=cursor, **b) if cursor else None,
                           ck("projects", query=" sub ", **b)]
        out["pageErrors"] = [ck("projects", limit=0, **b), ck("projects", limit=101, **b), ck("projects", query="a\u0001", **b),
                             ck("projects", limit=3, cursor=cursor, **b), ck("projects", cursor="made-up", **b)]
        out["project"] = [ck("project", projectPath="team/sub/lib", **b),
                          ck("project", url="https://gitlab.com/team/app/-/merge_requests/42?view=parallel#note_7", **b),
                          ck("project", url="https://gitlab.com/team/app.git", **b),
                          ck("project", projectPath="team/missing", **b), ck("project", projectPath="team/secret", **b)]
        out["projectErrors"] = [ck("project", **b), ck("project", projectPath="a/b", url="https://gitlab.com/a/b", **b),
                                ck("project", projectPath="nonamespace", **b), ck("project", projectPath="a/../b", **b),
                                ck("project", url="https://evil.example/team/app", **b),
                                ck("project", url="https://gitlab.com/team/app/-/pipelines/3", **b)]
        br = ck("branches", projectPath="team/app", limit=2, **b)
        bc = br["value"].get("nextCursor")
        out["branches"] = [br, ck("branches", projectPath="team/app", limit=2, cursor=bc, **b) if bc else None,
                           ck("branches", projectPath="team/app", query="release/", cached=True, **b),
                           ck("branches", projectPath="team/sub/lib", **b),
                           ck("branches", projectPath="team/app", limit=2, cursor=bc, query="x", **b)]
        ns = ck("namespaces", limit=2, **b)
        nc = ns["value"].get("nextCursor") if isinstance(ns, dict) else None
        out["namespaces"] = [ns, ck("namespaces", limit=2, cursor=nc, **b) if nc else None, ck("namespaces", query="sub", **b),
                             ck("namespaces", query="own", limit=1, **b)]
        out["create"] = [ck("createProject", namespacePath="team/sub", name="fresh", **b),
                         ck("branches", projectPath="team/sub/fresh", **b),
                         ck("createProject", namespacePath="team", name="app", visibility="public", **b),
                         ck("createProject", namespacePath="team", name="bad", **b),
                         ck("createProject", namespacePath="team/sub", name="denied", **b),
                         ck("createProject", namespacePath="ghost", name="x1", **b)]
        out["createErrors"] = [ck("createProject", namespacePath="team", name="x.git", **b),
                               ck("createProject", namespacePath="team", name="-x", **b),
                               ck("createProject", namespacePath="te am", name="x", **b),
                               ck("createProject", namespacePath="team", name="x", visibility="internal", **b)]
        rc = lambda **p: ck("repoConfig", **b, **p)
        ck("branches", projectPath="team/sub/lib", **b)
        out["repoConfig"] = [rc(projectPath="team/app", branch="main", commitSha=SHA),
                             rc(projectPath="team/sub/lib", branch="main", commitSha=SHA)]
        MOVED["on"] = True
        out["repoConfig"].append(rc(projectPath="team/app", branch="dev", commitSha=SHA))
        MOVED["on"] = False
        out["repoConfigErrors"] = [rc(projectPath="team/app", branch="main"), rc(projectPath="team/app", branch="main", commitSha=SHA, url="x"),
                                   rc(projectPath="team/app", branch="main", commitSha="abc"),
                                   rc(projectPath="team/app", branch="bad..name", commitSha=SHA),
                                   rc(projectPath="team/app", branch="unseen", commitSha=SHA),
                                   rc(projectPath="team/app", branch="main", commitSha="e" * 40)]
        out["stale"] = [ck("projects", checkoutId=ids["CK"], revision="other"), ck("projects", checkoutId="nope", revision=ids["REV"])]
        other = Conn(sock)
        out["foreignConnection"] = res(other.call("sourceControl.checkout.projects", b))
        out["release"] = [ck("release", **b), ck("release", **b), ck("projects", **b)]
        out["gitlab"] = [[p, q] for p, q in LOG if p != "/api/v4/personal_access_tokens/self"]
    finally:
        stop(binary, d2, proc)
        stub.shutdown()
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    text = re.sub(r'"nextCursor": "[0-9a-f-]{36}"', '"nextCursor": "CURSOR"', text)
    text = re.sub(r'"cursor": "[0-9a-f-]{36}"', '"cursor": "CURSOR"', text)
    print(text)


if __name__ == "__main__":
    main()

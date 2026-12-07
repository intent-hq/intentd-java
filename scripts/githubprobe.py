#!/usr/bin/env python3
"""github.* against a loopback GitHub stub: auth status, user, user and repo search, repo
list/get/owners/create, branches (plain and prefix), pulls create/get/list (Link paging),
merge, updateBranch, issues get/list, the error mapping (404, 422, 403 rate limit) and the
param errors. The daemon runs with INTENTD_GITHUB_API_BASE_URI on the stub port and a fake
GITHUB_TOKEN. Args: sock, stub port, expected token."""
import json
import os
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qsl, urlsplit

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402

LOG = []


def pull(n, **kw):
    p = {"number": n, "html_url": f"https://github.com/o/r/pull/{n}", "title": f"PR {n}", "body": None,
         "state": "open", "draft": False, "merged": False, "merged_at": None, "mergeable": True,
         "mergeable_state": "clean", "user": {"login": "alice"}, "head": {"ref": "feat", "sha": "abc"},
         "base": {"ref": "main", "sha": "def"}, "created_at": "2026-01-01T00:00:00Z",
         "updated_at": "2026-01-02T00:00:00Z"}
    p.update(kw)
    return p


def issue(n, **kw):
    i = {"number": n, "title": f"Issue {n}", "body": "b", "state": "open",
         "html_url": f"https://github.com/o/r/issues/{n}", "user": None,
         "created_at": "c", "updated_at": "u"}
    i.update(kw)
    return i


def repo(name, owner="o"):
    return {"name": name, "owner": {"login": owner}, "html_url": f"https://github.com/{owner}/{name}",
            "default_branch": "main", "created_at": "c", "updated_at": None}


def route(method, path, q, body):
    """(status, json, headers)"""
    if path == "/user":
        return 200, {"login": "alice", "id": 1, "avatar_url": "https://a/1", "html_url": "https://github.com/alice"}, {}
    if path == "/search/users":
        return 200, {"items": [{"login": "alice", "id": 1}, {"login": "ghost"}]}, {}
    if path == "/user/repos" and method == "GET":
        n = int(q.get("per_page", "30"))
        return 200, [repo(f"r{i}") for i in range(n)], {}
    if path == "/search/repositories":
        return 200, {"items": [repo("hit")]}, {}
    if path == "/repos/o/r":
        return 200, repo("r"), {}
    if path in ("/repos/o/taken", "/repos/acme/taken"):
        return 200, repo("taken"), {}
    if path.startswith("/repos/o/missing"):
        return 404, {"message": "Not Found"}, {}
    if path == "/user/orgs":
        return 200, [{"login": "acme", "avatar_url": "https://a/2"}, {"login": ""}], {}
    if path == "/orgs/acme/repos" and method == "POST":
        if body.get("name") == "taken":
            return 422, {"message": "Repository creation failed.", "errors": [{"message": "name already exists"}]}, {}
        return 201, repo(body["name"], "acme"), {}
    if path == "/orgs/o/repos" and method == "POST":
        return 422, {"message": "Repository creation failed."}, {}
    if path == "/user/repos" and method == "POST":
        return 201, repo(body["name"], "alice"), {}
    if path == "/repos/o/r/branches":
        return 200, [{"name": "main", "commit": {"sha": "1"}}, {"name": "dev"}], {}
    if path.startswith("/repos/o/r/git/matching-refs/heads/"):
        return 200, [{"ref": "refs/heads/feat/a", "object": {"sha": "1"}},
                     {"ref": "refs/heads/feat/b"}, {"ref": "refs/tags/x"}], {}
    if path == "/repos/o/r/pulls" and method == "POST":
        if body.get("head") == "dup":
            return 422, {"message": "Validation Failed", "errors": [{"message": "A pull request already exists"}]}, {}
        return 201, pull(7, title=body["title"], body=body["body"], draft=body["draft"],
                         head={"ref": body["head"], "sha": "abc"}, base={"ref": body["base"]}), {}
    if path == "/repos/o/r/pulls" and method == "GET":
        page = int(q.get("page", "1"))
        if page == 1:
            return 200, [pull(1), pull(2, state="closed", merged_at="x")], {
                "Link": '<https://api.github.com/repos/o/r/pulls?state=all&page=2>; rel="next", '
                        '<https://api.github.com/repos/o/r/pulls?page=3>; rel="last"'}
        if page == 2:
            return 200, [pull(3, state="closed", user=None, head=None)], {
                "Link": '<https://api.github.com/repos/o/r/pulls?page=1>; rel="prev"'}
        return 200, [pull(4)], {"Link": '<https://api.github.com/repos/o/r/pulls?page=9>; rel="next"'}
    if path == "/repos/o/r/pulls/7":
        return 200, pull(7, draft=True), {}
    if path == "/repos/o/r/pulls/8":
        return 403, {"message": "API rate limit exceeded for user"}, {}
    if path == "/repos/o/r/pulls/9":
        return 401, {"message": "Bad credentials"}, {}
    if path == "/repos/o/r/pulls/99/merge":
        return 405, {"message": "Pull Request is not mergeable"}, {}
    if path.startswith("/repos/o/r/pulls/") and path.endswith("/merge") and path != "/repos/o/r/pulls/7/merge":
        return 200, {"merged": True, "message": "Merged other", "sha": "m2"}, {}
    if path == "/repos/o/r/pulls/7/merge":
        return 200, {"merged": True, "message": "Pull Request successfully merged", "sha": "m1"}, {}
    if path == "/repos/o/r/pulls/7/update-branch":
        return 202, {"message": "Updating pull request branch."}, {}
    if path == "/repos/o/r/issues/5":
        return 200, issue(5), {}
    if path == "/repos/o/r/issues/7":
        return 200, issue(7, pull_request={}), {}
    if path == "/repos/o/r/issues":
        return 200, [issue(1), issue(2, pull_request={}), issue(3, state="closed")], {}
    return 500, {"message": f"unexpected {method} {path}"}, {}


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def handle_any(self):
        u = urlsplit(self.path)
        q = dict(parse_qsl(u.query))
        n = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(n) if n else b""
        body = json.loads(raw) if raw else None
        LOG.append({"m": self.command, "p": u.path, "q": q, "auth": self.headers.get("Authorization"),
                    "body": body})
        status, payload, headers = route(self.command, u.path, q, body or {})
        data = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Connection", "close")
        for k, v in headers.items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(data)

    do_GET = do_POST = do_PUT = do_PATCH = do_DELETE = handle_any


def main():
    srv = ThreadingHTTPServer(("127.0.0.1", int(sys.argv[2])), Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    token = sys.argv[3]
    c = Conn(sys.argv[1])
    res = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]
    call = lambda m, **p: res(c.call(m, p))
    out = {}
    out["auth"] = call("github.authStatus")
    out["user"] = call("github.getUser")
    out["usersSearch"] = [call("github.users.search", query="  @ali ce", limit=50), call("github.users.search", query="  ")]
    LOG.clear()
    rl = call("github.repos.list", perPage=2)
    out["reposList"] = [len(rl["repos"]), rl["repos"][0], rl["nextToken"], LOG[-1]["q"]]
    rl2 = call("github.repos.list", limit=2, nextToken=rl["nextToken"])
    out["reposList2"] = LOG[-1]["q"]
    out["reposSearch"] = [call("github.repos.search", query=" o/hit "), LOG[-1]["q"], call("github.repos.search", query=" / ")]
    out["reposGet"] = [call("github.repos.get", owner="o", repo="r"), call("github.repos.get", owner="o", repo="missing")]
    out["owners"] = call("github.repos.owners")
    LOG.clear()
    out["create"] = [call("github.repos.create", owner="acme", name="new", description=" d "), LOG[-1],
                     call("github.repos.create", owner="Alice", name="mine", private=False), LOG[-1]["p"],
                     call("github.repos.create", owner="acme", name="taken"),
                     call("github.repos.create", owner="o", name="nope"),
                     call("github.repos.create", owner="a b", name="x"),
                     call("github.repos.create", owner="a", name=".."),
                     call("github.repos.create", owner="a", name="x", private="yes"),
                     call("github.repos.create", owner="a", name="x", description=3)]
    out["branches"] = [call("github.branches.list", owner="o", repo="r"),
                       call("github.branches.list", owner="o", repo="r", prefix=" feat/ ", perPage=1), LOG[-1]["p"],
                       call("github.branches.list", owner="o", repo="r", prefix="feat", limit=2)]
    LOG.clear()
    out["pullCreate"] = [call("github.pulls.create", owner="o", repo="r", title="T", body="B", head="feat", base="main", draft="true"),
                         LOG[-1]["body"],
                         call("github.pulls.create", owner="o", repo="r", title="T", body="B", head="dup", base="main"),
                         call("github.pulls.create", owner="o", repo="r", title="T", head="x", base="main")]
    out["pullGet"] = [call("github.pulls.get", owner="o", repo="r", number=7),
                      call("github.pulls.get", owner="o", repo="r", number=8),
                      call("github.pulls.get", owner="o", repo="r", number=9),
                      call("github.pulls.get", owner="o", repo="missing", number=1),
                      call("github.pulls.get", owner="o", repo="r", number=-1)]
    p1 = call("github.pulls.list", owner="o", repo="r", state="merged", head="o:feat", base="main", limit=2)
    q1 = LOG[-1]["q"]
    p2 = call("github.pulls.list", owner="o", repo="r", nextToken=p1["nextToken"])
    q2 = LOG[-1]["q"]
    out["pullList"] = [[x["number"] for x in p1["pulls"]], [x["state"] for x in p1["pulls"]], p1["pulls"][1]["merged"], q1,
                       p2["pulls"], p2["nextToken"], q2,
                       call("github.pulls.list", owner="o", repo="r", nextToken="eyJjIjoiMyJ9"),
                       call("github.pulls.list", owner="o", repo="r", state="weird")]
    out["merge"] = [call("github.pulls.merge", owner="o", repo="r", number=7, mergeMethod="squash", commitTitle="t"),
                    LOG[-1]["body"], LOG[-1]["m"],
                    call("github.pulls.merge", owner="o", repo="r", number=7, mergeMethod="ff")]
    out["update"] = [call("github.pulls.updateBranch", owner="o", repo="r", number=7), LOG[-1]["m"]]
    out["issues"] = [call("github.issues.get", owner="o", repo="r", number=5),
                     call("github.issues.get", owner="o", repo="r", number=7),
                     call("github.issues.list", owner="o", repo="r", state="all", labels="bug", perPage=3),
                     LOG[-1]["q"],
                     call("github.issues.list", owner="o", repo="r", state="nope")]
    out["auths"] = sorted({e["auth"] for e in LOG})
    print(json.dumps(out).replace(token, "TOKEN"))
    srv.shutdown()


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""github.repoConfig.get (remote .intent/config.json, tolerant), github.relatedRepos.list
(GitHub submodules from .gitmodules) and github.branches.listCached (repo cache, then a cold
git ls-remote through INTENTD_TEST_BRANCHES_LS_REMOTE_BASE) against the loopback GitHub stub of
githubprobe.py. Args: sock, stub port, expected token, scratch dir."""
import base64
import json
import os
import subprocess
import sys
import threading
from http.server import ThreadingHTTPServer

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import githubprobe  # noqa: E402
from eventprobe import Conn  # noqa: E402

BASE_ROUTE = githubprobe.route
GITMODULES = """# comment
[submodule "lib"]
\tpath = libs/lib
\turl = https://github.com/acme/lib.git
[submodule "self"]
\tpath = self
\turl = git@github.com:o/r.git
[submodule "rel"]
\tpath = rel
\turl = ../relative.git
[submodule "gl"]
\tpath = gl
\turl = https://gitlab.com/acme/x.git
[submodule "quoted"]
\tpath = "with space" ; trailing comment
\turl = github.com/Acme/Quoted
[submodule "dup"]
\tpath = dup
\turl = https://github.com/ACME/lib
[core]
\turl = https://github.com/acme/notsub.git
"""


def b64(text):
    s = base64.b64encode(text.encode()).decode()
    return "\n".join(s[i:i + 60] for i in range(0, len(s), 60)) + "\n"


def route(method, path, q, body):
    if path == "/repos/o/r/contents/.intent/config.json":
        cfg = {"branchPrefix": "team/", "unknownField": 1} if q.get("ref") != "bad" else ["x"]
        return 200, {"type": "file", "encoding": "base64", "content": b64(json.dumps(cfg))}, {}
    if path == "/repos/o/r2/contents/.intent/config.json":
        return 404, {"message": "Not Found"}, {}
    if path == "/repos/o/r3/contents/.intent/config.json":
        return 200, [{"name": "x"}], {}
    if path == "/repos/o/r4/contents/.intent/config.json":
        return 200, {"content": "{not json", "encoding": "utf-8"}, {}
    if path == "/repos/o/r5/contents/.intent/config.json":
        return 403, {"message": "Resource not accessible"}, {}
    if path == "/repos/o/r/contents/.gitmodules":
        return 200, {"content": b64(GITMODULES)}, {}
    if path == "/repos/o/r2/contents/.gitmodules":
        return 404, {"message": "Not Found"}, {}
    if path == "/repos/o/r3/contents/.gitmodules":
        return 200, {"content": "!!!"}, {}
    return BASE_ROUTE(method, path, q, body)


def git(*args, cwd=None):
    return subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True, text=True).stdout.strip()


def main():
    githubprobe.route = route
    srv = ThreadingHTTPServer(("127.0.0.1", int(sys.argv[2])), githubprobe.Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    log = githubprobe.LOG
    c = Conn(sys.argv[1])
    res = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]
    call = lambda m, **p: res(c.call(m, p))
    out = {}
    out["config"] = [call("github.repoConfig.get", owner="o", repo="r", ref="dev"), log[-1]["q"],
                     call("github.repoConfig.get", owner="o", repo="r", ref="bad"),
                     call("github.repoConfig.get", owner="o", repo="r2"),
                     call("github.repoConfig.get", owner="o", repo="r3"),
                     call("github.repoConfig.get", owner="o", repo="r4"),
                     call("github.repoConfig.get", owner="o", repo="r5"),
                     call("github.repoConfig.get", owner="o")]
    out["related"] = [call("github.relatedRepos.list", owner="o", repo="r"), log[-1]["p"],
                      call("github.relatedRepos.list", owner="o", repo="r2"),
                      call("github.relatedRepos.list", owner="o", repo="r3"),
                      call("github.relatedRepos.list", owner="o", repo="bad repo")]
    # A repo cache clone of github.com/o/cached with two remote branches and origin/HEAD.
    os.makedirs(sys.argv[4], exist_ok=True)
    src = os.path.join(sys.argv[4], "src")
    git("init", "-q", "-b", "main", src)
    git("-c", "user.name=P", "-c", "user.email=p@e", "commit", "-q", "--allow-empty", "-m", "i", cwd=src)
    git("branch", "dev", cwd=src)
    cache = os.path.join(os.environ["INTENTD_WORKSPACES_DIR"], ".repo-cache", "o", "cached")
    git("clone", "-q", src, cache)
    git("remote", "set-url", "origin", "https://github.com/O/Cached.git", cwd=cache)
    # A bare remote under the ls-remote base for the cold path.
    lsbase = os.environ["INTENTD_TEST_BRANCHES_LS_REMOTE_BASE"]
    os.makedirs(os.path.join(lsbase, "o"), exist_ok=True)
    git("clone", "-q", "--bare", src, os.path.join(lsbase, "o", "cold.git"))
    git("symbolic-ref", "HEAD", "refs/heads/dev", cwd=os.path.join(lsbase, "o", "cold.git"))
    other = os.path.join(os.environ["INTENTD_WORKSPACES_DIR"], ".repo-cache", "o", "stray")
    git("clone", "-q", src, other)
    out["cached"] = [call("github.branches.listCached", owner="O", repo="cached"),
                     call("github.branches.listCached", owner="o", repo="cold"),
                     call("github.branches.listCached", owner="o", repo="stray"),
                     call("github.branches.listCached", owner="o", repo="nothing"),
                     call("github.branches.listCached", owner="o", repo="..")]
    print(json.dumps(out).replace(sys.argv[3], "TOKEN"))
    srv.shutdown()


if __name__ == "__main__":
    main()

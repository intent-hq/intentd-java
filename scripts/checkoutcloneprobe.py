#!/usr/bin/env python3
"""GitLab checkout transfers (§5.53) on a second daemon: the instance is https://localhost:<port>,
served by a loopback TLS git server (git http-backend, a self-signed certificate trusted through
GIT_SSL_CAINFO, Basic oauth2:<token>) and an API stub reached through sourceControl.gitlab.apiBaseUrl
(never gitlab.com). sourceControl.checkout.warm fetches an observed branch into the qualified cache
(cached), refuses an unobserved selection, and reports a refused credential. Args: binary, scratch."""
import base64
import json
import os
import re
import shutil
import ssl
import subprocess
import sys
import threading
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402

STATE = {"instance": "", "root": "", "token": "glpat-clone", "log": []}


def git(*args, cwd=None):
    env = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1",
           "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@x", "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@x",
           "GIT_AUTHOR_DATE": "2026-01-01T00:00:00Z", "GIT_COMMITTER_DATE": "2026-01-01T00:00:00Z"}
    return subprocess.run(["git", *args], cwd=cwd, env=env, capture_output=True, text=True, check=True).stdout.strip()


class Api(BaseHTTPRequestHandler):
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
        if self.headers.get("Authorization", "") != "Bearer " + STATE["token"]:
            return self.reply(401, {"message": "401 Unauthorized"})
        url = urllib.parse.urlsplit(self.path)
        if url.path == "/api/v4/user":
            return self.reply(200, {"id": 9, "username": "owner", "name": "Owner"})
        if url.path == "/api/v4/personal_access_tokens/self":
            return self.reply(200, {"scopes": ["api"]})
        m = re.fullmatch(r"/api/v4/projects/([^/]+)(/repository/branches)?", url.path)
        if m:
            path = urllib.parse.unquote(m.group(1))
            bare = os.path.join(STATE["root"], path + ".git")
            if not os.path.isdir(bare):
                return self.reply(404, {"message": "404 Project Not Found"})
            if not m.group(2):
                return self.reply(200, {"id": 7, "path_with_namespace": path, "web_url": STATE["instance"] + "/" + path,
                                        "default_branch": "main"})
            refs = git("for-each-ref", "--format=%(refname:short) %(objectname)", "refs/heads", cwd=bare).splitlines()
            return self.reply(200, [{"name": r.split()[0], "commit": {"id": r.split()[1]}, "protected": False} for r in refs],
                              {"x-next-page": ""})
        return self.reply(404, {"message": "404 Not Found"})


class GitHttp(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def handle_any(self):
        auth = self.headers.get("Authorization", "")
        expected = "Basic " + base64.b64encode(("oauth2:" + STATE["token"]).encode()).decode()
        url = urllib.parse.urlsplit(self.path)
        STATE["log"].append([self.command, url.path, auth == expected])
        if auth != expected:
            self.send_response(401)
            self.send_header("WWW-Authenticate", 'Basic realm="GitLab"')
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        n = int(self.headers.get("Content-Length", "0") or 0)
        body = self.rfile.read(n) if n else b""
        env = {"PATH": "/usr/bin:/bin", "GIT_PROJECT_ROOT": STATE["root"], "GIT_HTTP_EXPORT_ALL": "1",
               "PATH_INFO": url.path, "QUERY_STRING": url.query, "REQUEST_METHOD": self.command,
               "CONTENT_TYPE": self.headers.get("Content-Type", ""), "REMOTE_USER": "oauth2",
               "HTTP_CONTENT_ENCODING": self.headers.get("Content-Encoding", ""),
               "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}
        out = subprocess.run(["git", "http-backend"], input=body, env=env, capture_output=True).stdout
        head, _, payload = out.partition(b"\r\n\r\n")
        status = 200
        headers = []
        for line in head.decode().split("\r\n"):
            if line.lower().startswith("status:"):
                status = int(line.split()[1])
            elif ":" in line:
                k, v = line.split(":", 1)
                headers.append((k.strip(), v.strip()))
        self.send_response(status)
        for k, v in headers:
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    do_GET = handle_any
    do_POST = handle_any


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
    root = os.path.join(scratch, "forge")
    STATE["root"] = root
    work = os.path.join(scratch, "seed")
    os.makedirs(work)
    git("init", "-q", "-b", "main", cwd=work)
    with open(os.path.join(work, "README.md"), "w") as fh:
        fh.write("hello\n")
    git("add", ".", cwd=work)
    git("commit", "-q", "-m", "first", cwd=work)
    git("checkout", "-q", "-b", "release/a", cwd=work)
    with open(os.path.join(work, "notes.txt"), "w") as fh:
        fh.write("release\n")
    git("add", ".", cwd=work)
    git("commit", "-q", "-m", "release", cwd=work)
    os.makedirs(os.path.join(root, "team"))
    git("clone", "-q", "--bare", work, os.path.join(root, "team", "app.git"))
    git("config", "http.receivepack", "true", cwd=os.path.join(root, "team", "app.git"))
    cert, key = os.path.join(scratch, "cert.pem"), os.path.join(scratch, "key.pem")
    subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2", "-subj", "/CN=localhost",
                    "-addext", "subjectAltName=DNS:localhost", "-keyout", key, "-out", cert],
                   capture_output=True, check=True)
    api = ThreadingHTTPServer(("127.0.0.1", 0), Api)
    threading.Thread(target=api.serve_forever, daemon=True).start()
    tls = ThreadingHTTPServer(("127.0.0.1", 0), GitHttp)
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain(cert, key)
    tls.socket = ctx.wrap_socket(tls.socket, server_side=True)
    threading.Thread(target=tls.serve_forever, daemon=True).start()
    port = tls.server_address[1]
    STATE["instance"] = "https://localhost:%d" % port
    env = dict(os.environ)
    env.update({"PATH": "/usr/bin:/bin", "HOME": os.path.join(d2, "home"), "GIT_SSL_CAINFO": cert,
                "INTENTD_WORKSPACES_DIR": os.path.join(d2, "workspaces")})
    for k in ("GITLAB_TOKEN", "INTENTD_GITLAB_API_BASE_URI", "INTENTD_TCP_PORT"):
        env.pop(k, None)
    log = open(os.path.join(scratch, "d2.log"), "w")
    out = {}
    ids = {}
    shas = {"main": git("rev-parse", "main", cwd=work), "release/a": git("rev-parse", "release/a", cwd=work)}
    proc, sock = start(binary, d2, env, log)
    try:
        c = Conn(sock)
        call = lambda m, **p: res(c.call(m, p))
        ck = lambda m, **p: call("sourceControl.checkout." + m, **p)
        call("settings.update", changes=[{"path": "sourceControl.gitlab.host", "value": "localhost:%d" % port}])
        call("settings.update", changes=[{"path": "sourceControl.gitlab.apiBaseUrl", "value": "http://127.0.0.1:%d" % api.server_address[1]}])
        out["connect"] = sorted(call("sourceControl.connect", provider="gitlab", method="pat", token="glpat-clone"))
        cap = ck("capture", provider="gitlab")
        out["capture"] = cap.get("value", {}).get("instanceBaseUrl") == STATE["instance"] if isinstance(cap, dict) else cap
        ids["CK"], ids["REV"] = cap["value"]["checkoutId"], cap["value"]["revision"]
        b = {"checkoutId": ids["CK"], "revision": ids["REV"], "projectPath": "team/app"}
        br = ck("branches", **b)
        out["branches"] = [[i["name"], i["commitSha"] == shas[i["name"]]] for i in br["value"]["items"]]
        sel = lambda branch, **p: {**b, "branch": branch, "commitSha": shas.get(branch, "e" * 40), **p}
        out["warmErrors"] = [ck("warm", **sel("main")), ck("warm", **sel("main", mode="fast")),
                             ck("warm", **sel("main", mode="cached", commitSha="e" * 40))]
        out["warm"] = [ck("warm", **sel("release/a", mode="cached")), ck("warm", **sel("release/a", mode="direct"))]
        cb = ck("branches", cached=True, limit=1, **b)
        out["cachedBranches"] = [[i["name"], i["commitSha"] == shas[i["name"]], i.get("protected")] for i in cb["value"]["items"]] + [
            cb["value"]["cached"], "nextCursor" in cb["value"], cb["value"].get("defaultBranch")] if isinstance(cb, dict) else cb
        cache_root = os.path.join(d2, "workspaces", ".repo-cache", "qualified")
        slots = os.listdir(cache_root) if os.path.isdir(cache_root) else []
        out["cache"] = [len(slots)] + ([git("rev-parse", "refs/remotes/origin/release/a", cwd=os.path.join(cache_root, slots[0])) == shas["release/a"],
                                        git("config", "--get", "remote.origin.url", cwd=os.path.join(cache_root, slots[0])) == STATE["instance"] + "/team/app.git"]
                                       if slots else [])
        out["transfers"] = sorted({(m, p.rsplit("/", 1)[-1]) for m, p, ok in STATE["log"] if ok})
        def created(r):
            if not isinstance(r, dict):
                return r
            w = r["workspace"]
            repo = w.get("repositoryPath") or ""
            head = git("rev-parse", "--abbrev-ref", "HEAD", cwd=repo) if os.path.isdir(repo) else None
            return {"rel": os.path.relpath(repo, os.path.join(d2, "workspaces")).replace(w["id"], "WSID") if repo else None,
                    "name": w.get("repositoryName"), "branch": w["branch"] if w["branch"].startswith("work/") else "AUTO",
                    "headIsBranch": head == w["branch"],
                    "sha": git("rev-parse", "HEAD", cwd=repo) == shas["release/a"] if head else None,
                    "base": [w.get("baseRef"), w.get("baseCommitSha") == shas["release/a"]],
                    "origin": git("config", "--get", "remote.origin.url", cwd=repo) == STATE["instance"] + "/team/app.git" if head else None,
                    "source": git("config", "--get", "intent.nativeCheckoutSource", cwd=repo) == STATE["instance"] + "/team/app.git" if head else None,
                    "files": sorted(os.listdir(repo)) if head else None}
        rc = lambda mode, **p: {**b, "branch": "release/a", "commitSha": shas["release/a"], "mode": mode, **p}
        direct = call("workspace.create", title="Direct", repositoryCheckout=rc("direct"))
        cachedws = call("workspace.create", title="Cached", branch="work/fix", repositoryCheckout=rc("cached"))
        out["create"] = [created(direct), created(cachedws)]
        wsid = cachedws["workspace"]["id"] if isinstance(cachedws, dict) else "?"
        repo = cachedws["workspace"].get("repositoryPath") if isinstance(cachedws, dict) else None
        if repo:
            with open(os.path.join(repo, "fix.txt"), "w") as fh:
                fh.write("fix\n")
            git("add", ".", cwd=repo)
            git("commit", "-q", "-m", "fix", cwd=repo)
        STATE["log"].clear()
        pushed = call("git.push", workspaceId=wsid)
        bare = os.path.join(root, "team", "app.git")
        out["remoteOps"] = [call("git.fetch", workspaceId=wsid), sorted(pushed) if isinstance(pushed, dict) else pushed,
                            git("rev-parse", "refs/heads/work/fix", cwd=bare) == git("rev-parse", "HEAD", cwd=repo) if repo else None,
                            sorted({(m, p.rsplit("/", 1)[-1], ok) for m, p, ok in STATE["log"]})]
        out["createErrors"] = [call("workspace.create", title="x", githubUrl="https://github.com/a/b", repositoryCheckout=rc("direct")),
                               call("workspace.create", title="x", branch="bad..branch", repositoryCheckout=rc("direct")),
                               call("workspace.create", title="x", repositoryCheckout=rc("direct", commitSha="e" * 40)),
                               call("workspace.create", title="x", repositoryCheckout=rc("direct", extra=1)),
                               call("workspace.create", title="x", repositoryCheckout=rc("direct", revision="stale"))]
        cg = lambda m, **p: call("sourceControl.gitlab.childGit." + m, **p)
        cred = lambda host, path: call("system.gitCredential", protocol="https", host=host, path=path).get("credential")
        pol = cg("get")
        binding = pol.get("binding") if isinstance(pol, dict) else None
        stale = json.loads(json.dumps(binding)) if binding else None
        if stale:
            stale["revision"] = "stale"
        before = cred("localhost:%d" % port, "team/app.git")
        on = cg("set", binding=binding, enabled=True)
        out["childGit"] = [[pol.get("kind"), pol.get("enabled"), pol.get("effective"),
                            (binding or {}).get("instanceBaseUrl") == STATE["instance"],
                            (binding or {}).get("connection", {}).get("accountId")] if isinstance(pol, dict) else pol,
                           cg("get", extra=1), cg("set", binding=stale, enabled=True), cg("set", binding={"x": 1}, enabled=True),
                           before, [on.get("enabled"), on.get("effective")] if isinstance(on, dict) else on,
                           cred("localhost:%d" % port, "team/app.git"), cred("other.example", "team/app.git"),
                           cg("set", binding=binding, enabled=False)]
        off = cg("set", binding=on["binding"], enabled=False) if isinstance(on, dict) else None
        out["childGitOff"] = [[off.get("enabled"), off.get("effective")] if isinstance(off, dict) else off,
                              cred("localhost:%d" % port, "team/app.git")]
        STATE["token"] = "glpat-rotated"
        shutil.rmtree(cache_root, ignore_errors=True)
        out["refused"] = [ck("warm", **sel("main", mode="cached")),
                          call("workspace.create", title="Refused", repositoryCheckout=rc("direct"))]
    finally:
        stop(binary, d2, proc)
        api.shutdown()
        tls.shutdown()
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()

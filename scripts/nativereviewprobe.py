#!/usr/bin/env python3
"""Native review for GitLab merge requests (PROTOCOL change-tracking "Native review preparation and receipts" and
"Commit companion preparation") on a second daemon. The instance is https://localhost:<port>: a loopback TLS git server
(git http-backend, a self-signed certificate trusted through GIT_SSL_CAINFO, Basic oauth2:<token>) and an API stub
reached through sourceControl.gitlab.apiBaseUrl (never gitlab.com) that serves the project, its branches and its merge
requests. A workspace on a clone of team/app (branch feature, origin the HTTPS remote) prepares and executes
commit + push + create, a create-only reuse, and a marked commit whose companion create follows on the same socket;
the private accept-changes.retired feed names each retired operation. Args: binary, scratch."""
import base64
import json
import os
import re
import socket
import ssl
import subprocess
import sys
import threading
import time
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from workersrestartprobe import start, stop  # noqa: E402

STATE = {"instance": "", "root": "", "token": "glpat-review", "log": [], "mrs": [], "posts": []}


def git(*args, cwd=None):
    env = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1",
           "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@x", "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@x"}
    return subprocess.run(["git", *args], cwd=cwd, env=env, capture_output=True, text=True, check=True).stdout.strip()


def bare():
    return os.path.join(STATE["root"], "team", "app.git")


def mr_json(mr):
    return {"iid": mr["iid"], "web_url": STATE["instance"] + "/team/app/-/merge_requests/%d" % mr["iid"], "title": mr["title"],
            "description": mr["description"], "state": "opened", "draft": False, "source_project_id": 7, "target_project_id": 7,
            "source_branch": mr["source"], "target_branch": mr["target"], "author": {"username": "owner"},
            "detailed_merge_status": "mergeable", "sha": mr["sha"], "created_at": "2026-12-06T10:00:00Z",
            "updated_at": "2026-12-06T10:00:00Z"}


class Api(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def branches(self):
        refs = git("for-each-ref", "--format=%(refname:short) %(objectname)", "refs/heads", cwd=bare()).splitlines()
        return {r.split()[0]: r.split()[1] for r in refs}

    def do_GET(self):
        if self.headers.get("Authorization", "") != "Bearer " + STATE["token"]:
            return self.reply(401, {"message": "401 Unauthorized"})
        url = urllib.parse.urlsplit(self.path)
        q = dict(urllib.parse.parse_qsl(url.query))
        path = url.path
        if path == "/api/v4/user":
            return self.reply(200, {"id": 9, "username": "owner", "name": "Owner"})
        if path == "/api/v4/personal_access_tokens/self":
            return self.reply(200, {"scopes": ["api"]})
        if path == "/api/v4/projects/team%2Fapp" or path == "/api/v4/projects/team/app":
            return self.reply(200, {"id": 7, "path_with_namespace": "team/app", "web_url": STATE["instance"] + "/team/app",
                                    "default_branch": "main"})
        m = re.fullmatch(r"/api/v4/projects/7/repository/branches/(.+)", path)
        if m:
            name = urllib.parse.unquote(m.group(1))
            sha = self.branches().get(name)
            if sha is None:
                return self.reply(404, {"message": "404 Branch Not Found"})
            return self.reply(200, {"name": name, "commit": {"id": sha}})
        if path == "/api/v4/projects/7/merge_requests":
            STATE["log"].append(["GET mrs", q.get("source_branch"), q.get("target_branch"), q.get("state")])
            return self.reply(200, [mr_json(mr) for mr in STATE["mrs"]
                                    if mr["source"] == q.get("source_branch") and mr["target"] == q.get("target_branch")])
        return self.reply(404, {"message": "404 Not Found"})

    def do_POST(self):
        if self.headers.get("Authorization", "") != "Bearer " + STATE["token"]:
            return self.reply(401, {"message": "401 Unauthorized"})
        n = int(self.headers.get("Content-Length", "0") or 0)
        body = json.loads(self.rfile.read(n) or b"{}")
        if self.path == "/api/v4/projects/7/merge_requests":
            STATE["posts"].append(body)
            sha = self.branches().get(body["source_branch"], "")
            mr = {"iid": 40 + len(STATE["mrs"]) + 1, "title": body["title"], "description": body.get("description"),
                  "source": body["source_branch"], "target": body["target_branch"], "sha": sha}
            STATE["mrs"].append(mr)
            return self.reply(201, mr_json(mr))
        return self.reply(404, {"message": "404 Not Found"})


class GitHttp(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def handle_any(self):
        auth = self.headers.get("Authorization", "")
        expected = "Basic " + base64.b64encode(("oauth2:" + STATE["token"]).encode()).decode()
        url = urllib.parse.urlsplit(self.path)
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


class Sock:
    """A raw connection that keeps the private accept-changes.retired notices."""

    def __init__(self, path):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.connect(path)
        self.buf = b""
        self.next = 0
        self.retired = []

    def frame(self, timeout):
        self.sock.settimeout(timeout)
        while b"\n" not in self.buf:
            try:
                chunk = self.sock.recv(65536)
            except socket.timeout:
                return None
            if not chunk:
                return None
            self.buf += chunk
        line, self.buf = self.buf.split(b"\n", 1)
        f = json.loads(line)
        if f.get("method") == "accept-changes.retired":
            self.retired.append(f["params"])
        return f

    def call(self, method, params, timeout=120):
        self.next += 1
        rid = self.next
        self.sock.sendall(json.dumps({"jsonrpc": "2.0", "id": rid, "method": method, "params": params}).encode() + b"\n")
        end = time.time() + timeout
        while time.time() < end:
            f = self.frame(max(0.1, end - time.time()))
            if f is not None and f.get("id") == rid:
                if "error" in f:
                    e = f["error"]
                    return [e["code"], e["message"]] + ([e["data"]] if "data" in e else [])
                return f["result"]
        return "timeout"

    def drain(self, seconds):
        end = time.time() + seconds
        while time.time() < end:
            self.frame(0.1)


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    d2 = os.path.join(scratch, "d2")
    os.makedirs(os.path.join(d2, "home"), exist_ok=True)
    root = os.path.join(scratch, "forge")
    STATE["root"] = root
    seed = os.path.join(scratch, "seed")
    os.makedirs(seed)
    git("init", "-q", "-b", "main", cwd=seed)
    with open(os.path.join(seed, "README.md"), "w") as fh:
        fh.write("hello\n")
    git("add", ".", cwd=seed)
    git("commit", "-q", "-m", "first", cwd=seed)
    git("checkout", "-q", "-b", "feature", cwd=seed)
    os.makedirs(os.path.join(root, "team"))
    git("clone", "-q", "--bare", seed, bare())
    git("config", "http.receivepack", "true", cwd=bare())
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
    remote = STATE["instance"] + "/team/app.git"
    repo = os.path.join(scratch, "repo")
    git("clone", "-q", "-b", "feature", seed, repo)
    git("remote", "set-url", "origin", remote, cwd=repo)
    git("config", "user.name", "t", cwd=repo)
    git("config", "user.email", "t@x", cwd=repo)
    env = dict(os.environ)
    env.update({"PATH": "/usr/bin:/bin", "HOME": os.path.join(d2, "home"), "GIT_SSL_CAINFO": cert,
                "INTENTD_WORKSPACES_DIR": os.path.join(d2, "workspaces"), "INTENTD_FILE_WATCH": "0",
                "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1",
                "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@x", "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@x"})
    for k in ("GITLAB_TOKEN", "INTENTD_GITLAB_API_BASE_URI", "INTENTD_TCP_PORT"):
        env.pop(k, None)
    log = open(os.path.join(scratch, "d2.log"), "w")
    out = {}
    ids = {}
    proc, sock = start(binary, d2, env, log)
    try:
        c = Sock(sock)
        hello = c.call("client.hello", {"name": "probe"})
        caps = hello.get("server", {}).get("capabilities", {}) if isinstance(hello, dict) else {}
        out["capabilities"] = [caps.get("nativeReview"), caps.get("nativeReviewCompanion")]
        c.call("settings.update", {"changes": [{"path": "sourceControl.gitlab.host", "value": "localhost:%d" % port}]})
        c.call("settings.update", {"changes": [{"path": "sourceControl.gitlab.apiBaseUrl", "value": "http://127.0.0.1:%d" % api.server_address[1]}]})
        c.call("sourceControl.connect", {"provider": "gitlab", "method": "pat", "token": STATE["token"]})
        ws = ids["WS"] = c.call("workspace.create", {"title": "Review", "repositoryPath": repo, "skipWorktree": True})["workspace"]["id"]
        root = {"workspaceId": ws, "kind": "primary"}
        review = lambda **kw: {"root": root, "choice": {"kind": "saved"}, **kw}
        prep = lambda **kw: c.call("accept-changes.prepare", {"workspaceId": ws, **kw})
        exe = lambda **kw: c.call("accept-changes.execute", {"workspaceId": ws, **kw})

        out["decodeErrors"] = [
            prep(action="commit", review={"choice": {"kind": "saved"}}),
            prep(action="commit", review=review(extra=1)),
            prep(action="commit", options={}, review=review(targetBranch="main", companion={"kind": "create-pr"})),
            prep(action="merge", review=review()),
            prep(action="commit", options=None, review=review()),
        ]
        out["invalid"] = [prep(action="push", files=["a"], review=review()),
                          prep(action="create-pr", review=review(targetBranch="feature")),
                          prep(action="commit", options={"pushAfterCommit": True}, review=review())]
        out["unknownOp"] = exe(action="commit", review={"operationId": "nope", "root": root}, commitMessage="x")

        with open(os.path.join(repo, "change.txt"), "w") as fh:
            fh.write("one\n")
        p1 = prep(action="commit", files=["change.txt"], options={"pushAfterCommit": True, "createPRAfterPush": True},
                  review=review(targetBranch="main", pushRemote="origin"))
        if not isinstance(p1, dict):
            out["prepare"] = p1
            return
        op = ids["OP1"] = p1["reviewOperation"]["operationId"]
        rp = p1["reviewPreparation"]
        out["prepare"] = {"display": [p1["valid"], p1["filesCount"], [f["path"] for f in p1["files"]], p1["suggestedPRTitle"]],
                          "operation": [p1["reviewOperation"]["root"] == root, p1["reviewOperation"]["retirementSequence"],
                                        p1["reviewOperation"]["expiresAfterMs"]],
                          "source": [rp["source"]["branch"], rp["source"]["providerProjectId"], rp["source"]["repository"]["projectPath"],
                                     sorted(rp["source"].get("connection", {}))],
                          "target": rp["target"]["branch"], "scope": sorted(rp["scope"]), "revision": rp["contextRevision"]["sequence"],
                          "transport": [rp["transport"]["remoteName"], rp["transport"]["fetchUrls"] == [remote], rp["transport"]["pushUrls"] == [remote]],
                          "head": rp["localHeadSha"] == git("rev-parse", "HEAD", cwd=repo)}
        out["changedCommand"] = exe(action="push", review={"operationId": op, "root": root})
        e1 = exe(action="commit", review={"operationId": op, "root": root}, commitMessage="Add change", prTitle="Review change")
        if not isinstance(e1, dict):
            out["execute"] = e1
            return
        ex = e1.get("reviewExecution") or {}
        head = git("rev-parse", "HEAD", cwd=repo)
        out["execute"] = {"state": e1["state"], "success": e1["success"], "steps": [s["id"] for s in e1["steps"]],
                          "result": [e1["result"].get("commitHash") == head, e1["result"].get("pushedSha") == head, e1["result"].get("prNumber")],
                          "receipts": [sorted(r) for r in ex.get("gitReceipts", [])],
                          "outcome": [ex.get("outcome", {}).get("status"), ex.get("outcome", {}).get("review", {}).get("resource", {}).get("kind"),
                                      ex.get("outcome", {}).get("review", {}).get("state"), ex.get("outcome", {}).get("review", {}).get("title")],
                          "publication": ex.get("publication", {}).get("state"),
                          "remote": git("rev-parse", "refs/heads/feature", cwd=bare()) == head,
                          "posts": [[p["source_branch"], p["target_branch"], p["title"]] for p in STATE["posts"]]}
        out["repeat"] = [exe(action="commit", review={"operationId": op, "root": root}, commitMessage="Add change", prTitle="Review change")["state"],
                         exe(action="commit", review={"operationId": op, "root": root}, commitMessage="Other")]
        rec = c.call("accept-changes.reconcile", {"workspaceId": ws, "operationId": op, "root": root})
        out["reconcile"] = [rec.get("state"), sorted(rec)] if isinstance(rec, dict) else rec
        c.drain(0.5)
        out["retired"] = [[n["operationIds"] == [op], n["sequence"], n["allRetired"], n["terminal"]] for n in c.retired]

        p2 = prep(action="create-pr", review=review(targetBranch="main"))
        op2 = p2["reviewOperation"]["operationId"] if isinstance(p2, dict) else None
        e2 = exe(action="create-pr", review={"operationId": op2, "root": root}, prTitle="Again") if op2 else p2
        out["reuse"] = [e2.get("reviewExecution", {}).get("outcome", {}).get("status"), e2.get("result", {}).get("prNumber"),
                        len(STATE["posts"]), e2.get("reviewExecution", {}).get("publication", {}).get("state")] if isinstance(e2, dict) else e2

        with open(os.path.join(repo, "staged.txt"), "w") as fh:
            fh.write("two\n")
        git("add", "staged.txt", cwd=repo)
        git("checkout", "-q", "-b", "topic", cwd=repo)
        git("push", "-q", bare(), "topic", cwd=repo)
        p3 = prep(action="commit", review=review(targetBranch="main", companion={"kind": "create-pr"}))
        op3 = p3["reviewOperation"]["operationId"] if isinstance(p3, dict) else None
        e3 = exe(action="commit", review={"operationId": op3, "root": root}, commitMessage="Staged only") if op3 else p3
        topic = git("rev-parse", "HEAD", cwd=repo)
        out["marked"] = [e3.get("success"), [sorted(r) for r in e3.get("reviewExecution", {}).get("gitReceipts", [])],
                         e3.get("reviewExecution", {}).get("outcome", {}).get("status")] if isinstance(e3, dict) else e3
        capture = "00000000-0000-4000-8000-0000000000c1"
        child = prep(action="create-pr", review={"root": root, "choice": {"kind": "afterCommit", "operationId": op3, "captureId": capture}})
        op4 = child["reviewOperation"]["operationId"] if isinstance(child, dict) else None
        out["child"] = [op4 is not None and op4 != op3, child["reviewPreparation"]["source"]["branch"] if op4 else child,
                        child["reviewPreparation"]["target"]["branch"] if op4 else None,
                        child["reviewPreparation"]["localHeadSha"] == topic if op4 else None]
        out["secondCapture"] = prep(action="create-pr", review={"root": root, "choice": {"kind": "afterCommit", "operationId": op3,
                                                                                         "captureId": "00000000-0000-4000-8000-0000000000c2"}})
        e4 = exe(action="create-pr", review={"operationId": op4, "root": root}, prTitle="Companion") if op4 else None
        out["childCreate"] = [e4.get("reviewExecution", {}).get("outcome", {}).get("status"), e4.get("reviewExecution", {}).get("gitReceipts"),
                              e4.get("reviewExecution", {}).get("publication", {}).get("state")] if isinstance(e4, dict) else e4
        out["release"] = [c.call("accept-changes.release", {"workspaceId": ws, "operationId": op2, "root": root}),
                          c.call("accept-changes.release", {"workspaceId": ws, "operationId": "absent", "root": root}),
                          c.call("accept-changes.reconcile", {"workspaceId": ws, "operationId": "absent", "root": root})]
        other = Sock(sock)
        out["foreign"] = other.call("accept-changes.reconcile", {"workspaceId": ws, "operationId": op, "root": root})
        c.drain(0.5)
        seqs = [n["sequence"] for n in c.retired]
        out["feed"] = [seqs == [str(i) for i in range(1, len(seqs) + 1)], len(c.retired)]
    finally:
        stop(binary, d2, proc)
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()

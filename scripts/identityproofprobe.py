#!/usr/bin/env python3
"""sourceControl.identityProof.* and github.identityProof.* against loopback stubs: GitHub on
the e2e GitHub port and GitLab bound through sourceControl.gitlab.apiBaseUrl. Param errors; a
missing stored credential; the gist proof (gist scope check, secret gist with the nonce, delete
reads the gist back and refuses one that is not a proof, a gone gist is fine); the GitLab
snippet proof with the repository PAT; the collaboration proof (expected identity, a receipt per
proof, delete refuses a proof it did not make). Args: sock, GitHub stub port."""
import json
import os
import sys
import threading
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402

LOG = []
GH_SCOPES = {"gho_proof": "gist, repo", "gho_noscope": "repo"}
GISTS = {"g1": {"files": {"intent-join-proof.txt": {}}}, "other1": {"files": {"a.txt": {}, "b.txt": {}}}}
GL_TOKENS = {"glpat-proof": ["api"], "glpat-collab2": ["api"]}
SNIPPETS = {"777": {"files": [{"path": "notes.md"}]}}


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def reply(self, status, body=None, headers=None):
        data = b"" if body is None else json.dumps(body).encode()
        self.send_response(status)
        if body is not None:
            self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(data)

    def read(self):
        n = int(self.headers.get("Content-Length", "0"))
        raw = self.rfile.read(n).decode() if n else ""
        if self.headers.get("Content-Type", "").startswith("application/json"):
            return json.loads(raw) if raw else None
        return dict(urllib.parse.parse_qsl(raw)) if raw else None

    def bearer(self):
        a = self.headers.get("Authorization", "")
        return a[len("Bearer "):] if a.startswith("Bearer ") else None


class GitHubHandler(Handler):
    def handle_any(self):
        body = self.read()
        token = self.bearer()
        LOG.append(["gh", self.command, self.path, token, body])
        if self.path == "/user":
            if token not in GH_SCOPES:
                return self.reply(401, {"message": "Bad credentials"})
            return self.reply(200, {"login": "gh-proof", "id": 9001}, {"X-OAuth-Scopes": GH_SCOPES[token]})
        if self.path == "/gists" and self.command == "POST":
            GISTS["g2"] = {"files": {"intent-join-proof.txt": {}}}
            return self.reply(201, {"id": "g2"})
        if self.path.startswith("/gists/"):
            gid = self.path[len("/gists/"):]
            if gid not in GISTS:
                return self.reply(404, {"message": "Not Found"})
            if self.command == "GET":
                return self.reply(200, GISTS[gid])
            if self.command == "DELETE":
                del GISTS[gid]
                return self.reply(204)
        return self.reply(404, {"message": "Not Found"})

    do_GET = do_POST = do_DELETE = handle_any


class GitLabHandler(Handler):
    def handle_any(self):
        body = self.read()
        token = self.bearer()
        LOG.append(["gl", self.command, self.path, token, body])
        if self.path == "/api/v4/user":
            if token in GL_TOKENS:
                return self.reply(200, {"id": 88, "username": "gl-proof", "name": "GL Proof",
                                        "avatar_url": "https://gl.example/p.png"})
            return self.reply(401, {"message": "401 Unauthorized"})
        if self.path == "/api/v4/personal_access_tokens/self" and token in GL_TOKENS:
            return self.reply(200, {"scopes": GL_TOKENS[token]})
        if self.path == "/api/v4/snippets" and self.command == "POST":
            if token not in GL_TOKENS:
                return self.reply(401, {"message": "401 Unauthorized"})
            sid = str(500 + len(SNIPPETS))
            SNIPPETS[sid] = {"files": [{"path": body["files"][0]["file_path"]}]}
            return self.reply(201, {"id": int(sid), "author": {"id": 88, "username": "gl-proof",
                                                                "avatar_url": "https://gl.example/p.png"}})
        if self.path.startswith("/api/v4/snippets/"):
            sid = self.path[len("/api/v4/snippets/"):]
            if token not in GL_TOKENS:
                return self.reply(401, {"message": "401 Unauthorized"})
            if sid not in SNIPPETS:
                return self.reply(404, {"message": "404 Not Found"})
            if self.command == "GET":
                return self.reply(200, SNIPPETS[sid])
            if self.command == "DELETE":
                del SNIPPETS[sid]
                return self.reply(204)
        return self.reply(404, {"message": "404 Not Found"})

    do_GET = do_POST = do_DELETE = handle_any


def main():
    gh = ThreadingHTTPServer(("127.0.0.1", int(sys.argv[2])), GitHubHandler)
    gl = ThreadingHTTPServer(("127.0.0.1", 0), GitLabHandler)
    for s in (gh, gl):
        threading.Thread(target=s.serve_forever, daemon=True).start()
    c = Conn(sys.argv[1])
    res = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]
    call = lambda m, **p: res(c.call(m, p))
    create = lambda **p: call("sourceControl.identityProof.create", **p)
    delete = lambda **p: call("sourceControl.identityProof.delete", **p)

    def log():
        out = [e[:4] + ([e[4]] if e[1] == "POST" and e[2] in ("/gists", "/api/v4/snippets") else []) for e in LOG]
        LOG.clear()
        return out

    out = {}
    origin = f"http://127.0.0.1:{gl.server_address[1]}"
    call("settings.update", changes=[{"path": "sourceControl.gitlab.apiBaseUrl", "value": origin}])
    out["errors"] = [
        create(provider="github", nonce="n"),
        create(provider="github", nonce="n", hostLabel="L", purpose="other"),
        create(provider="github", nonce="n", hostLabel="L", purpose="collaboration"),
        create(provider="github", nonce="n", hostLabel="L", purpose="collaboration", expectedIdentity={"provider": "github"}),
        create(provider="github", nonce=" ", hostLabel="L"),
        create(provider="github", nonce="a\tb", hostLabel="L"),
        create(provider="svn", nonce="n", hostLabel="L"),
        delete(provider="github", proofId="a-b"),
        delete(provider="gitlab", proofId="12x"),
        call("github.identityProof.delete", gistId=""),
        delete(provider="github", proofId="g1", purpose="nope"),
        delete(provider="gitlab", proofId="x", purpose="collaboration"),
    ]
    out["notConnected"] = [create(provider="github", nonce="n", hostLabel="L"),
                           create(provider="gitlab", nonce="n", hostLabel="L"),
                           call("github.identityProof.create", nonce="n", hostLabel="L"),
                           create(provider="gitlab", nonce="n", hostLabel="L", purpose="collaboration",
                                  expectedIdentity={"provider": "gitlab", "host": "gitlab.com", "externalUserId": "88"}),
                           delete(provider="github", proofId="g1", purpose="collaboration"), log()]
    # The GitHub gist proof with the stored repository token.
    call("settings.update", changes=[{"path": "sourceControl.github.token", "value": "gho_noscope"}])
    out["githubScope"] = [create(provider="github", nonce="n", hostLabel="L"),
                          delete(provider="github", proofId="g1"), log()]
    call("settings.update", changes=[{"path": "sourceControl.github.token", "value": "gho_proof"}])
    out["gist"] = [create(provider="github", nonce=" nonce-1 ", hostLabel=" Sam's Mac "), log(),
                   call("github.identityProof.create", nonce="nonce-2", hostLabel="Mac"), log()]
    out["gistDelete"] = [delete(provider="github", proofId="other1"), call("github.identityProof.delete", gistId=" g2 "),
                         delete(provider="github", proofId="gone"), log(), sorted(GISTS)]
    call("settings.reset", path="sourceControl.github.token")
    # The GitLab snippet proof with the repository PAT.
    call("sourceControl.connect", provider="gitlab", method="pat", token="glpat-proof")
    log()
    out["snippet"] = [create(provider="gitlab", nonce="n-3", hostLabel="Lab"), log()]
    out["snippetDelete"] = [delete(provider="gitlab", proofId="777"), delete(provider="gitlab", proofId="501"),
                            delete(provider="gitlab", proofId="999"), log(), sorted(SNIPPETS)]
    call("sourceControl.revoke", provider="gitlab")
    # The collaboration proof: the identity must match; a receipt gates delete.
    call("identity.connect", provider="gitlab", method="pat", token="glpat-collab2")
    log()
    expected = {"provider": "gitlab", "host": "gitlab.com", "externalUserId": "88"}
    made = create(provider="gitlab", nonce="n-4", hostLabel="L", purpose="collaboration", expectedIdentity=expected)
    out["collab"] = [create(provider="gitlab", nonce="n", hostLabel="L", purpose="collaboration",
                            expectedIdentity=dict(expected, externalUserId="89")),
                     create(provider="gitlab", nonce="n", hostLabel="L", purpose="collaboration",
                            expectedIdentity=dict(expected, host="other.example")),
                     made, log()]
    pid = made["proofId"] if isinstance(made, dict) else "0"
    out["collabDelete"] = [delete(provider="gitlab", proofId="777", purpose="collaboration"),
                           delete(provider="gitlab", proofId=pid, purpose="collaboration"),
                           delete(provider="gitlab", proofId=pid, purpose="collaboration"), log(), sorted(SNIPPETS)]
    call("identity.revoke", provider="gitlab")
    call("settings.reset", path="sourceControl.gitlab.apiBaseUrl")
    call("settings.reset", path="sourceControl.gitlab.host")
    print(json.dumps(out).replace(origin, "ORIGIN"))
    gh.shutdown()
    gl.shutdown()


if __name__ == "__main__":
    main()

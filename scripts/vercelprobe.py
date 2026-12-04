#!/usr/bin/env python3
"""Vercel cloud machines (nodes.md "Cloud machines", provider vercel) against a loopback fake of the Vercel Sandbox
API and its container registry (INTENTD_VERCEL_API_URL, INTENTD_VERCEL_REGISTRY_URL; nothing reaches Vercel). Each
"sandbox" is a real daemon of the binary under test in a scratch home, started by the backend's own bootstrap script
through the fake's command API (an NDJSON log stream); a stop keeps only its disk (the daemon is stopped), as Vercel's
does. Proves: cloudMachines.configure's Vercel rules (a name, teamId and projectId for a new entry; per-provider
setting refusals; the offered sizes; a rejected token, an unknown project and a missing image refused before anything
is saved); the saved entry on the wire and cloudMachines.list's providerKinds; placement target "cloud" picks the
Vercel entry while target "e2b" does not; the agent's turn runs on its own Vercel sandbox (the create request); a
pause stops the session and the next message resumes it and starts intentd again from the disk; a kill deletes the
sandbox; the token never reaches the backend's log or replies. Args: binary, scratch dir."""
import json
import os
import shutil
import socket
import stat
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from cloudstartprobe import PROFILE_SECRET  # noqa: E402
from eventprobe import Conn  # noqa: E402
from machineprobe import res  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402

TOKEN = "vercel_probe_token_5c1d7e2a9b0f4c3d8e6a"
TEAM = "team_probe01"
PROJECT = "prj_probe01"


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


class Fake:
    def __init__(self, root, sandbox_env, binary):
        self.root, self.sandbox_env, self.binary = root, sandbox_env, binary
        self.lock = threading.Lock()
        self.sandboxes = {}
        self.sessions = {}
        self.creates = []
        self.calls = []
        self.queries = []

    def stop_daemon(self, sb):
        subprocess.run([self.binary, "--data-dir", os.path.join(sb["home"], ".intent"), "stop"], capture_output=True, timeout=30)


def handler(fake):
    class H(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *args):
            pass

        def reply(self, status, value=None, raw=None):
            body = raw if raw is not None else (b"" if value is None else json.dumps(value).encode())
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def error(self, status, code, message, **extra):
            self.reply(status, {"error": dict({"code": code, "message": message}, **extra)})

        def body(self):
            n = int(self.headers.get("Content-Length") or 0)
            return self.rfile.read(n) if n else b""

        def query(self):
            q = {}
            if "?" in self.path:
                for part in self.path.split("?", 1)[1].split("&"):
                    k, _, v = part.partition("=")
                    q[k] = __import__("urllib.parse").parse.unquote(v)
            return q

        def authorized(self):
            if self.headers.get("Authorization") != "Bearer " + TOKEN:
                self.error(403, "forbidden", "Not authorized", invalidToken=True)
                return False
            if self.query().get("teamId") != TEAM:
                self.error(403, "forbidden", "You don't have access to this team")
                return False
            return True

        def session_json(self, sb):
            return {"id": sb["session"], "status": sb["status"], "startedAt": sb["startedAt"], "timeout": 300000}

        def sandbox_reply(self, sb, resumed=False):
            out = {"sandbox": {"name": sb["name"], "image": sb["image"]}, "session": self.session_json(sb)}
            if resumed:
                out["resumed"] = True
            return out

        def do_HEAD(self):
            path = self.path.split("?")[0]
            with fake.lock:
                fake.calls.append(["manifest", path])
            if self.headers.get("Authorization", "").startswith("Basic ") and "/missing/" not in path:
                self.send_response(200)
            else:
                self.send_response(404)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def do_GET(self):
            path = self.path.split("?")[0]
            if not self.authorized():
                return
            q = self.query()
            if path == "/v2/sandboxes":
                with fake.lock:
                    fake.queries.append({k: v for k, v in q.items() if k != "teamId"})
                if q.get("project") != PROJECT:
                    return self.error(404, "not_found", "Could not find project")
                tag = q.get("tags")
                with fake.lock:
                    listed = [{"name": sb["name"], "status": sb["status"], "tags": sb["tags"], "createdAt": sb["createdAt"]}
                              for sb in fake.sandboxes.values() if tag is None or "%s:%s" % tuple(tag.split(":", 1)) in
                              ["%s:%s" % kv for kv in sb["tags"].items()]]
                return self.reply(200, {"sandboxes": listed, "pagination": {"count": len(listed), "next": None}})
            if path.startswith("/v2/sandboxes/"):
                name = path[len("/v2/sandboxes/"):]
                with fake.lock:
                    sb = fake.sandboxes.get(name)
                if sb is None or q.get("projectId") != PROJECT:
                    return self.error(404, "not_found", "Sandbox not found")
                resumed = False
                if sb["status"] == "stopped" and q.get("resume") == "true":
                    with fake.lock:
                        fake.calls.append(["resume", name])
                        sb["session"] = "sess_%d" % (len(fake.sessions) + 1)
                        fake.sessions[sb["session"]] = name
                        sb["status"] = "running"
                        sb["startedAt"] = int(time.time() * 1000)
                    resumed = True
                return self.reply(200, self.sandbox_reply(sb, resumed))
            self.error(404, "not_found", "Not found")

        def do_DELETE(self):
            path = self.path.split("?")[0]
            if not self.authorized():
                return
            name = path[len("/v2/sandboxes/"):]
            with fake.lock:
                fake.calls.append(["delete", name, self.query().get("deleteOrphanSnapshots")])
                sb = fake.sandboxes.pop(name, None)
            if sb is None:
                return self.error(404, "not_found", "Sandbox not found")
            fake.stop_daemon(sb)
            self.reply(200, {})

        def do_POST(self):
            body = self.body()
            path = self.path.split("?")[0]
            if not self.authorized():
                return
            if path == "/v3/sandboxes":
                request = json.loads(body)
                with fake.lock:
                    fake.creates.append(request)
                    n = len(fake.creates)
                if request.get("projectId") != PROJECT:
                    return self.error(404, "not_found", "Could not find project")
                name = request["name"]
                home = os.path.join(fake.root, "sbx%d" % n)
                os.makedirs(os.path.join(home, ".intent"), exist_ok=True)
                env = dict(fake.sandbox_env)
                env.update({"HOME": home, "INTENTD_WORKSPACES_DIR": os.path.join(home, "workspaces"), "INTENTD_TCP_PORT": str(free_port())})
                now = int(time.time() * 1000)
                sb = {"name": name, "home": home, "env": env, "image": request.get("image"), "tags": request.get("tags") or {},
                      "status": "running", "session": "sess_%d" % (len(fake.sessions) + 1), "startedAt": now, "createdAt": now}
                with fake.lock:
                    fake.sandboxes[name] = sb
                    fake.sessions[sb["session"]] = name
                return self.reply(200, self.sandbox_reply(sb))
            if path.startswith("/v2/sandboxes/sessions/"):
                sid, _, what = path[len("/v2/sandboxes/sessions/"):].partition("/")
                with fake.lock:
                    sb = fake.sandboxes.get(fake.sessions.get(sid, ""))
                if sb is None or sb["session"] != sid:
                    return self.error(410, "gone", "Session ended")
                if what == "stop":
                    with fake.lock:
                        fake.calls.append(["stop", sb["name"]])
                    fake.stop_daemon(sb)
                    sb["status"] = "stopped"
                    return self.reply(200, self.sandbox_reply(sb))
                if what == "extend-timeout":
                    with fake.lock:
                        fake.calls.append(["extend", json.loads(body).get("duration")])
                    return self.reply(200, self.sandbox_reply(sb))
                if what == "cmd":
                    return self.run_cmd(sb, json.loads(body))
            self.error(404, "not_found", "Not found")

        def run_cmd(self, sb, request):
            env = dict(sb["env"])
            env.update(request.get("env") or {})
            proc = subprocess.run([request["command"]] + request.get("args", []), cwd=sb["home"], env=env, stdin=subprocess.DEVNULL,
                                  capture_output=True, timeout=200)
            with fake.lock:
                fake.calls.append(["cmd", request["command"], request.get("args", [])[:4], request.get("wait"), request.get("logs")])
            lines = [{"command": {"cmdId": "cmd_1", "startedAt": 1}}]
            if proc.stdout:
                lines.append({"stream": "stdout", "data": proc.stdout.decode(errors="replace")})
            if proc.stderr:
                lines.append({"stream": "stderr", "data": proc.stderr.decode(errors="replace")})
            lines.append({"command": {"cmdId": "cmd_1", "exitCode": proc.returncode}})
            self.reply(200, raw=("\n".join(json.dumps(x) for x in lines) + "\n").encode())
    return H


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    binary = os.path.abspath(binary)
    log_path = os.path.join(scratch, "daemon.log")
    log = open(log_path, "w")
    real_node = shutil.which("node", path="/usr/local/bin:/usr/bin:/bin")
    shim = os.path.join(scratch, "vercel-bin")
    os.makedirs(shim, exist_ok=True)
    files = {
        "intentd": "#!/bin/sh\nexec %s \"$@\"\n" % binary,
        "node": "#!/bin/sh\nexec %s \"$@\"\n" % real_node,
        "npx": "#!/bin/sh\n[ \"$1\" = \"--version\" ] && { echo 10.9.0; exit 0; }\nexec %s \"$MOCK_AGENT_SCRIPT_PATH\"\n" % real_node,
        "claude": "#!/bin/sh\necho '2.1.309 (Claude Code)'\n",
    }
    for n, text in files.items():
        with open(os.path.join(shim, n), "w") as f:
            f.write(text)
        os.chmod(os.path.join(shim, n), stat.S_IRWXU)
    sandbox_env = {"PATH": shim + ":/usr/bin:/bin", "INTENTD_MCP_BRIDGE_EXE": binary,
                   "MOCK_AGENT_SCRIPT_PATH": os.environ.get("MOCK_AGENT_SCRIPT_PATH", ""),
                   "MOCK_AGENT_BEHAVIOR": json.dumps({"response": "Vercel reply."}),
                   "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}
    # The backend never installs or runs a provider CLI: the first npx on its PATH refuses, with no npm next to it.
    guard = os.path.join(scratch, "backend-bin")
    os.makedirs(guard, exist_ok=True)
    with open(os.path.join(guard, "npx"), "w") as f:
        f.write("#!/bin/sh\necho 'npx is blocked on the probe backend' >&2\nexit 1\n")
    os.chmod(os.path.join(guard, "npx"), stat.S_IRWXU)
    fake = Fake(os.path.join(scratch, "vercel"), sandbox_env, binary)
    os.makedirs(fake.root, exist_ok=True)
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler(fake))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    base = "http://127.0.0.1:%d" % server.server_address[1]
    genv = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}
    repo = os.path.join(scratch, "repo")
    subprocess.run(["git", "init", "-q", "-b", "main", repo], env=genv, check=True)
    with open(os.path.join(repo, "README.md"), "w") as f:
        f.write("vercel\n")
    subprocess.run(["git", "-C", repo, "add", "."], env=genv, check=True)
    subprocess.run(["git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", "init"], env=genv, check=True)
    d = os.path.join(scratch, "d")
    os.makedirs(os.path.join(d, "home"), exist_ok=True)
    env = dict(os.environ)
    env.pop("GIT_CONFIG_PARAMETERS", None)
    env.pop("CLAUDE_CONFIG_DIR", None)
    env.update({"PATH": guard + ":/usr/bin:/bin", "HOME": os.path.join(d, "home"), "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"),
                "INTENTD_VERCEL_API_URL": base, "INTENTD_VERCEL_REGISTRY_URL": base,
                "INTENTD_E2B_API_URL": base + "/no-e2b", "INTENTD_E2B_MANIFEST_BASE_URL": base + "/no-e2b",
                "INTENTD_E2B_DIRECT_HOST": "127.0.0.1", "INTENTD_E2B_AGENT_PROVIDERS": "claude-code",
                "INTENTD_E2B_DAEMON_WAIT_SECS": "60", "INTENTD_MCP_BRIDGE_EXE": binary})
    proc, sock = start(binary, d, env, log)
    out = {}
    ids = {}
    replies = []
    try:
        def call(m, **p):
            r = res(Conn(sock).call(m, p))
            replies.append(json.dumps(r))
            return r

        def code(r):
            if isinstance(r, list):
                return [r[1]] + ([r[2].get("reason") or r[2].get("code")] if len(r) > 2 and isinstance(r[2], dict) else [])
            return "ok"

        cfg = lambda **p: call("cloudMachines.configure", **p)
        good = {"provider": "vercel", "name": "Vercel", "teamId": TEAM, "projectId": PROJECT, "apiKey": TOKEN}
        out["configureErrors"] = [
            code(cfg(provider="vercel", apiKey=TOKEN)),
            code(cfg(provider="vercel", name="V", apiKey=TOKEN)),
            code(cfg(**dict(good, teamId="team-bad"))),
            code(cfg(**dict(good, projectId="prj_"))),
            code(cfg(**dict(good, image="Bad/Image"))),
            code(cfg(**dict(good, templateProject="intent"))),
            code(cfg(**dict(good, diskGiB=20))),
            code(cfg(**dict(good, size="16x32"))),
            code(cfg(provider="e2b", name="E", teamId=TEAM, apiKey="k")),
            code(cfg(provider="northflank", name="N", apiKey="k")),
            code(cfg(**dict(good, apiKey="wrong-token"))),
            code(cfg(**dict(good, projectId="prj_other"))),
            code(cfg(**dict(good, image="team/proj/missing"))),
        ]
        out["nothingSaved"] = call("cloudMachines.list")["providers"]
        saved = cfg(**good)["provider"]
        ids["ENTRY"] = saved["id"]
        out["entry"] = [saved["id"].startswith("vercel-"), saved["provider"], saved["name"], saved["state"], saved.get("vercel"),
                        saved["template"].split(":")[0], saved["sizes"], saved["size"], "templateProject" in saved, "checkedAt" in saved]
        out["checks"] = [c for c in fake.calls if c[0] == "manifest"][-1:] + fake.queries[-1:]
        listed = call("cloudMachines.list")
        out["list"] = [listed["providerKinds"], listed["diskSettings"], [p["id"] for p in listed["providers"]]]
        out["providerFixed"] = code(cfg(cloudMachineId=saved["id"], provider="e2b"))
        ws = ids["WS"] = call("workspace.create", title="Vercel", repositoryPath=repo)["workspace"]["id"]
        work = call("providers.profiles.create", baseProviderId="claude-code", name="Cloud key", remoteCompatible=True,
                    env=[{"key": "ANTHROPIC_API_KEY", "kind": "set", "value": PROFILE_SECRET}])["profile"]["id"]
        out["e2bTarget"] = code(res(Conn(sock).call("agent.create", {"workspaceId": ws, "provider": "claude-code@" + work, "name": "Nope",
                                                                     "placement": {"target": "e2b"}})))
        agent = ids["AGENT"] = call("agent.create", workspaceId=ws, provider="claude-code@" + work, name="Versa",
                                    placement={"target": "cloud"})["agent"]["id"]
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
        sub.events(0.2)

        def turn(content):
            call("agent.sendMessage", agentId=agent, workspaceId=ws, content=content)
            deadline = time.time() + 240
            while time.time() < deadline:
                if any(e["event"]["type"] == "agent:idle" and e["event"]["data"].get("agentId") == agent for e in sub.events(0.5)):
                    return

        def last_reply():
            conv = call("agent.getConversation", agentId=agent)["messages"]
            return [len(conv), "".join(x.get("text", "") for x in conv[-1]["contentBlocks"])[:40] if conv else None]

        def machine():
            ms = call("cloudMachines.list")["machines"]
            return ms[0] if ms else {}

        turn("first")
        m = machine()
        ids["MACHINE"] = m.get("id") or "none"
        if m.get("cloud", {}).get("sandboxId"):
            ids["SANDBOX"] = m["cloud"]["sandboxId"]
        c = fake.creates[-1] if fake.creates else {}
        out["create"] = [len(fake.creates), c.get("projectId"), c.get("name", "").startswith("intent-") and len(c.get("name", "")) == 19,
                         c.get("image", "").split(":")[0], c.get("persistent"), c.get("resources"), c.get("timeout"),
                         sorted(c.get("tags", {})), c.get("keepLastSnapshots"), c.get("snapshotExpiration")]
        out["first"] = [last_reply(), m.get("cloud", {}).get("provider"), m.get("cloud", {}).get("state"), m.get("cloud", {}).get("cloudMachineId"),
                        [x[:3] for x in fake.calls if x[0] == "cmd"][:1]]
        paused = call("cloudMachines.pause", machineId=ids["MACHINE"])["machine"]
        out["pause"] = [paused["cloud"]["state"], [x for x in fake.calls if x[0] == "stop"]]
        turn("second")
        out["resumed"] = [machine().get("cloud", {}).get("state"), [x for x in fake.calls if x[0] == "resume"], last_reply()]
        killed = call("cloudMachines.kill", machineId=ids["MACHINE"])
        out["kill"] = [killed.get("ok"), call("cloudMachines.list")["machines"], [x for x in fake.calls if x[0] == "delete"],
                       call("agent.get", agentId=agent)["agent"].get("nodeId")]
    finally:
        stop(binary, d, proc)
        for sb in list(fake.sandboxes.values()):
            fake.stop_daemon(sb)
        server.shutdown()
    log.close()
    text = open(log_path, errors="replace").read()
    out["tokenHidden"] = [TOKEN not in text, not any(TOKEN in r for r in replies)]
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()

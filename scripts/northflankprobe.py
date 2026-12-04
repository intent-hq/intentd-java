#!/usr/bin/env python3
"""Northflank cloud machines (nodes.md "Cloud machines", provider northflank) against a loopback fake of the
Northflank REST API, its command execution WebSocket and an image registry with an anonymous-token challenge
(INTENTD_NORTHFLANK_API_URL, _EXEC_URL, _REGISTRY_URL; nothing reaches Northflank or ghcr.io). Each service is a real
daemon of the binary under test in a scratch home, started by the backend's own bootstrap script through the fake's
command stream; a pause scales it to zero (the daemon stops, the volume stays). Proves: cloudMachines.configure's
Northflank rules (projectId for a new entry, plans and diskGiB checks, a project the token cannot see, a plan without
the size's resources and a missing image refused before anything is saved); the saved entry (region read from the
project, plans, diskGiB) and list's diskSettings; the agent's turn runs on its own service (team tags, the volume at
/home/user, the plan, the tags in INTENT_TAGS); the first command hands the home to the user as root; a pause and the
next message's resume start intentd again from the disk, and that launch carries resumedFromDisk, so the agent's first
turn there opens with the disk resume notice after the remote preamble; a kill deletes the service and its volume; the token never
reaches the backend's log or replies. Args: binary, scratch dir."""
import base64
import hashlib
import json
import os
import shutil
import socket
import stat
import struct
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from cloudstartprobe import PROFILE_SECRET  # noqa: E402
from eventprobe import Conn  # noqa: E402
from machineprobe import res  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402

TOKEN = "nf_probe_token_8d2b6c4e1a9f7350"
PROJECT = "intent-probe"
PLANS = [{"id": "nf-compute-200", "cpuResource": 2, "ramResource": 4096}, {"id": "nf-compute-400", "cpuResource": 4, "ramResource": 8192},
         {"id": "nf-compute-800-16", "cpuResource": 8, "ramResource": 16384}, {"id": "nf-small", "cpuResource": 1, "ramResource": 2048}]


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
        self.tags = []
        self.services = {}
        self.volumes = {}
        self.creates = []
        self.calls = []
        self.execs = []

    def stop_daemon(self, sv):
        subprocess.run([self.binary, "--data-dir", os.path.join(sv["home"], ".intent"), "stop"], capture_output=True, timeout=30)


def ws_send(wfile, text):
    data = text.encode()
    head = bytes([0x81])
    if len(data) < 126:
        head += bytes([len(data)])
    elif len(data) < 65536:
        head += bytes([126]) + struct.pack(">H", len(data))
    else:
        head += bytes([127]) + struct.pack(">Q", len(data))
    wfile.write(head + data)
    wfile.flush()


def ws_read(rfile):
    b1, b2 = rfile.read(2)
    n = b2 & 0x7F
    if n == 126:
        n = struct.unpack(">H", rfile.read(2))[0]
    elif n == 127:
        n = struct.unpack(">Q", rfile.read(8))[0]
    mask = rfile.read(4) if b2 & 0x80 else b"\0\0\0\0"
    data = bytes(x ^ mask[i % 4] for i, x in enumerate(rfile.read(n)))
    return b1 & 0x0F, data


def handler(fake):
    class H(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *args):
            pass

        def reply(self, status, value=None, headers=None):
            body = b"" if value is None else json.dumps(value).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            for k, v in (headers or {}).items():
                self.send_header(k, v)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def error(self, status, message):
            self.reply(status, {"error": {"status": status, "message": message}})

        def body(self):
            n = int(self.headers.get("Content-Length") or 0)
            return json.loads(self.rfile.read(n)) if n else None

        def parts(self):
            u = urlsplit(self.path)
            return [p for p in u.path.split("/") if p][1:] if u.path.startswith("/v1/") else [p for p in u.path.split("/") if p], parse_qs(u.query)

        def authorized(self):
            if self.headers.get("Authorization") != "Bearer " + TOKEN:
                self.error(401, "Unauthorized: invalid API token")
                return False
            return True

        def view(self, sv):
            return {"id": sv["id"], "name": sv["name"], "servicePaused": sv["paused"], "createdAt": "2026-12-04T00:00:00Z",
                    "deployment": {"instances": 0 if sv["paused"] else 1, "external": {"imagePath": sv["image"]}},
                    "status": {"deployment": {"status": "COMPLETED"}}, "runtimeEnvironment": {"INTENT_TAGS": sv["tags"]}}

        # ---- the registry
        def do_HEAD(self):
            path = urlsplit(self.path).path
            with fake.lock:
                fake.calls.append(["manifest", path, self.headers.get("Authorization", "")[:6]])
            if self.headers.get("Authorization") != "Bearer anon-pull":
                self.send_response(401)
                self.send_header("WWW-Authenticate", 'Bearer realm="https://ghcr.io/token",service="ghcr.io",scope="repository:intent-hq/intent-node:pull"')
            elif "/missing/" in path:
                self.send_response(404)
            else:
                self.send_response(200)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def do_GET(self):
            if self.headers.get("Upgrade", "").lower() == "websocket":
                return self.exec_stream()
            u = urlsplit(self.path)
            if u.path == "/token":
                return self.reply(200, {"token": "anon-pull"})
            if not self.authorized():
                return
            p, q = self.parts()
            with fake.lock:
                fake.calls.append(["GET", "/".join(p)])
            if p == ["tags"]:
                return self.reply(200, {"data": {"tags": [{"id": t, "name": t} for t in fake.tags]}, "pagination": {"hasNextPage": False}})
            if p == ["plans"]:
                return self.reply(200, {"data": {"plans": PLANS}})
            if len(p) >= 2 and p[0] == "projects" and p[1] != PROJECT:
                return self.error(404, "Project not found")
            if p == ["projects", PROJECT]:
                return self.reply(200, {"data": {"id": PROJECT, "deployment": {"region": "europe-west"}}})
            if p == ["projects", PROJECT, "services"]:
                with fake.lock:
                    listed = [{"id": sv["id"], "tags": sv["teamTags"]} for sv in fake.services.values()]
                return self.reply(200, {"data": {"services": listed}, "pagination": {"hasNextPage": False}})
            if p == ["projects", PROJECT, "volumes"]:
                with fake.lock:
                    listed = [{"id": v["id"], "tags": v["tags"], "attachedObjects": [{"id": v["service"]}] if v.get("service") else [],
                               "createdAt": "2026-12-04T00:00:00Z"} for v in fake.volumes.values()]
                return self.reply(200, {"data": listed, "pagination": {"hasNextPage": False}})
            if len(p) >= 4 and p[:3] == ["projects", PROJECT, "services"]:
                sv = fake.services.get(p[3])
                if sv is None:
                    return self.error(404, "Service not found")
                if len(p) == 5 and p[4] == "containers":
                    return self.reply(200, {"data": {"containers": [] if sv["paused"] else [{"status": "TASK_RUNNING"}]}})
                return self.reply(200, {"data": self.view(sv)})
            self.error(404, "Not found")

        def do_POST(self):
            if not self.authorized():
                return
            p, q = self.parts()
            body = self.body()
            with fake.lock:
                fake.calls.append(["POST", "/".join(p)])
            if p == ["tags"]:
                with fake.lock:
                    fake.tags.append(body["name"])
                return self.reply(200, {"data": {"id": body["name"], "name": body["name"]}})
            if len(p) >= 2 and p[0] == "projects" and p[1] != PROJECT:
                return self.error(404, "Project not found")
            if p == ["projects", PROJECT, "volumes"]:
                with fake.lock:
                    vid = "vol-%d" % (len(fake.volumes) + 1)
                    fake.volumes[vid] = {"id": vid, "tags": body["tags"], "request": body}
                return self.reply(200, {"data": {"id": vid, "name": body["name"]}})
            if p == ["projects", PROJECT, "services", "deployment"]:
                with fake.lock:
                    fake.creates.append(body)
                    n = len(fake.creates)
                sid = "svc-%d" % n
                home = os.path.join(fake.root, sid)
                os.makedirs(os.path.join(home, ".intent"), exist_ok=True)
                env = dict(fake.sandbox_env)
                env.update({"HOME": home, "INTENTD_WORKSPACES_DIR": os.path.join(home, "workspaces"), "INTENTD_TCP_PORT": str(free_port())})
                sv = {"id": sid, "name": body["name"], "home": home, "env": env, "image": body["deployment"]["external"]["imagePath"],
                      "tags": body["runtimeEnvironment"]["INTENT_TAGS"], "teamTags": body["tags"], "paused": False}
                with fake.lock:
                    fake.services[sid] = sv
                    for vid in body["createOptions"]["volumesToAttach"]:
                        fake.volumes[vid]["service"] = sid
                return self.reply(200, {"data": {"id": sid, "name": body["name"]}})
            if len(p) == 5 and p[:3] == ["projects", PROJECT, "services"] and p[4] in ("pause", "resume"):
                sv = fake.services.get(p[3])
                if sv is None:
                    return self.error(404, "Service not found")
                if p[4] == "pause":
                    fake.stop_daemon(sv)
                sv["paused"] = p[4] == "pause"
                return self.reply(200, {"data": {}})
            self.error(404, "Not found")

        def do_DELETE(self):
            if not self.authorized():
                return
            p, q = self.parts()
            with fake.lock:
                fake.calls.append(["DELETE", "/".join(p), q.get("delete_child_objects", [None])[0]])
            if len(p) == 4 and p[:3] == ["projects", PROJECT, "services"]:
                with fake.lock:
                    sv = fake.services.pop(p[3], None)
                if sv is None:
                    return self.error(404, "Service not found")
                fake.stop_daemon(sv)
                if q.get("delete_child_objects") == ["true"]:
                    with fake.lock:
                        for vid in [v for v, vol in fake.volumes.items() if vol.get("service") == sv["id"]]:
                            fake.volumes.pop(vid)
                return self.reply(200, {"data": {}})
            if len(p) == 4 and p[:3] == ["projects", PROJECT, "volumes"]:
                with fake.lock:
                    gone = fake.volumes.pop(p[3], None)
                return self.reply(200, {"data": {}}) if gone else self.error(404, "Volume not found")
            self.error(404, "Not found")

        # ---- the command stream
        def exec_stream(self):
            key = self.headers.get("Sec-WebSocket-Key", "")
            accept = base64.b64encode(hashlib.sha1((key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode()).digest()).decode()
            p = [x for x in urlsplit(self.path).path.split("/") if x]
            sid = p[-1]
            self.send_response(101)
            self.send_header("Upgrade", "websocket")
            self.send_header("Connection", "Upgrade")
            self.send_header("Sec-WebSocket-Accept", accept)
            self.end_headers()
            self.wfile.flush()
            self.close_connection = True
            op, data = ws_read(self.rfile)
            init = json.loads(data)
            ctx = init["data"]["context"]
            if init["data"]["auth"].get("apiToken") != TOKEN:
                ws_send(self.wfile, json.dumps({"type": "init", "data": {"auth": "failed", "message": "Invalid token"}}))
                return
            sv = fake.services.get(sid)
            if sv is None:
                ws_send(self.wfile, json.dumps({"type": "init", "data": {"auth": "failed", "message": "Could not find service " + sid}}))
                return
            ws_send(self.wfile, json.dumps({"type": "init", "data": {"auth": "successful"}}))
            argv = [a.replace("HOME=/home/user", "HOME=" + sv["home"]) for a in ctx["command"]]
            setup = "intent-setup" in argv
            with fake.lock:
                fake.execs.append([ctx["user"], ctx["shell"], ctx["tty"], setup, argv[argv.index("intent-setup") + 1] if setup else argv[0]])
            prefix = b""
            if setup:
                # The fake has no root: it reports the home handed over and runs the command.
                argv = argv[argv.index("intent-setup") + 1:]
                prefix = b"intent-home-ready\n"
            proc = subprocess.run(argv, cwd=sv["home"], env=sv["env"], stdin=subprocess.DEVNULL, capture_output=True, timeout=200)
            if proc.stdout:
                ws_send(self.wfile, json.dumps({"type": "stdOut", "data": proc.stdout.decode(errors="replace")}))
            if prefix or proc.stderr:
                ws_send(self.wfile, json.dumps({"type": "stdErr", "data": (prefix + proc.stderr).decode(errors="replace")}))
            ws_send(self.wfile, json.dumps({"type": "completion", "data": {"exitCode": proc.returncode, "status": "Success" if proc.returncode == 0 else "Failure"}}))
            self.wfile.write(bytes([0x88, 0x02, 0x03, 0xE8]))
            self.wfile.flush()
    return H


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    binary = os.path.abspath(binary)
    log_path = os.path.join(scratch, "daemon.log")
    log = open(log_path, "w")
    real_node = shutil.which("node", path="/usr/local/bin:/usr/bin:/bin")
    shim = os.path.join(scratch, "nf-bin")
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
                   "MOCK_AGENT_BEHAVIOR": json.dumps({"response": "Northflank reply."}),
                   "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1", "MOCK_AGENT_PROMPT_LOG": os.path.join(scratch, "nf-prompts.log")}
    guard = os.path.join(scratch, "backend-bin")
    os.makedirs(guard, exist_ok=True)
    with open(os.path.join(guard, "npx"), "w") as f:
        f.write("#!/bin/sh\necho 'npx is blocked on the probe backend' >&2\nexit 1\n")
    os.chmod(os.path.join(guard, "npx"), stat.S_IRWXU)
    fake = Fake(os.path.join(scratch, "nf"), sandbox_env, binary)
    os.makedirs(fake.root, exist_ok=True)
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler(fake))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    port = server.server_address[1]
    genv = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}
    repo = os.path.join(scratch, "repo")
    subprocess.run(["git", "init", "-q", "-b", "main", repo], env=genv, check=True)
    with open(os.path.join(repo, "README.md"), "w") as f:
        f.write("northflank\n")
    subprocess.run(["git", "-C", repo, "add", "."], env=genv, check=True)
    subprocess.run(["git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", "init"], env=genv, check=True)
    d = os.path.join(scratch, "d")
    os.makedirs(os.path.join(d, "home"), exist_ok=True)
    env = dict(os.environ)
    env.pop("GIT_CONFIG_PARAMETERS", None)
    env.pop("CLAUDE_CONFIG_DIR", None)
    env.update({"PATH": guard + ":/usr/bin:/bin", "HOME": os.path.join(d, "home"), "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"),
                "INTENTD_NORTHFLANK_API_URL": "http://127.0.0.1:%d/v1" % port, "INTENTD_NORTHFLANK_EXEC_URL": "ws://127.0.0.1:%d/v1" % port,
                "INTENTD_NORTHFLANK_REGISTRY_URL": "http://127.0.0.1:%d" % port,
                "INTENTD_E2B_API_URL": "http://127.0.0.1:%d/no-e2b" % port, "INTENTD_E2B_MANIFEST_BASE_URL": "http://127.0.0.1:%d/no-e2b" % port,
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
                return [r[1]] + ([r[2].get("reason") or r[2].get("code")] + ([r[2]["action"]] if "action" in r[2] else [])
                                 if len(r) > 2 and isinstance(r[2], dict) else [])
            return "ok"

        cfg = lambda **p: call("cloudMachines.configure", **p)
        good = {"provider": "northflank", "name": "Northflank", "projectId": PROJECT, "apiKey": TOKEN}
        out["configureErrors"] = [
            code(cfg(provider="northflank", name="N", apiKey=TOKEN)),
            code(cfg(**dict(good, projectId="-bad"))),
            code(cfg(**dict(good, plans={"16x32": "nf-x"}))),
            code(cfg(**dict(good, plans={"2x4": "bad--id"}))),
            code(cfg(**dict(good, image="ghcr.io/x/y:tag"))),
            code(cfg(**dict(good, diskGiB=4))),
            code(cfg(**dict(good, teamId="team_x"))),
            code(cfg(**dict(good, apiKey="wrong"))),
            code(cfg(**dict(good, projectId="other-project"))),
            code(cfg(**dict(good, plans={"2x4": "nf-small"}))),
            code(cfg(**dict(good, image="ghcr.io/missing/intent-node"))),
        ]
        out["nothingSaved"] = call("cloudMachines.list")["providers"]
        saved = cfg(**dict(good, diskGiB=30))["provider"]
        ids["ENTRY"] = saved["id"]
        out["entry"] = [saved["id"].startswith("northflank-"), saved["provider"], saved["state"], saved.get("northflank"),
                        saved["template"], saved["sizes"], saved["size"], "templateProject" in saved]
        out["registry"] = [c for c in fake.calls if c[0] == "manifest"][-2:]
        listed = call("cloudMachines.list")
        out["list"] = [listed["providerKinds"], listed["diskSettings"]]
        ws = ids["WS"] = call("workspace.create", title="Northflank", repositoryPath=repo)["workspace"]["id"]
        work = call("providers.profiles.create", baseProviderId="claude-code", name="Cloud key", remoteCompatible=True,
                    env=[{"key": "ANTHROPIC_API_KEY", "kind": "set", "value": PROFILE_SECRET}])["profile"]["id"]
        agent = ids["AGENT"] = call("agent.create", workspaceId=ws, provider="claude-code@" + work, name="Flank",
                                    placement={"target": "cloud", "cloudMachineId": saved["id"]})["agent"]["id"]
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
        c = fake.creates[-1] if fake.creates else {}
        vol = next(iter(fake.volumes.values()), {}).get("request", {})
        tags = json.loads(c.get("runtimeEnvironment", {}).get("INTENT_TAGS", "{}"))
        backend = call("remoteMachines.backendInfo")["backendId"]
        team = "intent-backend-" + hashlib.sha256(backend.encode()).hexdigest()[:12]
        out["create"] = [len(fake.creates), sorted("BACKEND-TAG" if t == team else t for t in fake.tags), c.get("tags") == fake.tags, c.get("billing"), c.get("deployment"),
                         sorted(tags), c.get("ports"), vol.get("mounts"), vol.get("spec")]
        out["first"] = [last_reply(), m.get("cloud", {}).get("provider"), m.get("cloud", {}).get("state"), fake.execs[:2]]
        paused = call("cloudMachines.pause", machineId=ids["MACHINE"])["machine"]
        out["pause"] = [paused["cloud"]["state"], [x for x in fake.calls if x[0] == "POST" and x[1].endswith("/pause")]]
        n_exec = len(fake.execs)
        turn("second")
        out["resumed"] = [machine().get("cloud", {}).get("state"), [x for x in fake.calls if x[0] == "POST" and x[1].endswith("/resume")],
                          [e[3] for e in fake.execs[n_exec:n_exec + 1]], last_reply()]
        killed = call("cloudMachines.kill", machineId=ids["MACHINE"])
        out["kill"] = [killed.get("ok"), call("cloudMachines.list")["machines"], [x for x in fake.calls if x[0] == "DELETE"], len(fake.volumes)]
    finally:
        stop(binary, d, proc)
        for sv in list(fake.services.values()):
            fake.stop_daemon(sv)
        server.shutdown()
    log.close()
    text = open(log_path, errors="replace").read()
    # The machine's first prompt of each launch: the remote preamble; after the disk resume, the notice too.
    prompts = [json.loads(line).get("text", "") for line in open(os.path.join(scratch, "nf-prompts.log"))]
    out["firstTurnNotices"] = [[p.startswith("<system>On a remote machine, run anything over 30 s with `ws.script.start`"),
                                "Note from Intent: This machine was stopped and started again from its disk." in p] for p in prompts]
    out["tokenHidden"] = [TOKEN not in text, not any(TOKEN in r for r in replies)]
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()

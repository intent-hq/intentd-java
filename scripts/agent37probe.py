#!/usr/bin/env python3
"""Agent37 cloud machines (nodes.md "Cloud machines", provider agent37) against a loopback fake of the Agent37 REST
API and its exec plane (INTENTD_AGENT37_API_URL, INTENTD_AGENT37_EXEC_URL; nothing reaches Agent37). Each instance is
a real daemon of the binary under test in a scratch home, started by the backend's own bootstrap script through the
fake's exec API (a `sh -c` line); a sleep stops the daemon, so a wake boots fresh from the disk as Agent37's can.
Proves: cloudMachines.configure's Agent37 rules (instance types, regions, the region rule, diskGiB, the offered sizes;
a rejected key and an image Agent37 cannot import refused before anything is saved; the template imported once);
the saved entry and list's Agent37 diskSettings; the agent's turn runs on its own instance (template, type, region,
resources with the capped disk, metadata, Agent37's own idle sleep as a backstop); a pause sleeps the instance and
the next message starts it and intentd again; a kill deletes it; the key never reaches the backend's log or replies.
Args: binary, scratch dir."""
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
from urllib.parse import urlsplit

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from cloudstartprobe import PROFILE_SECRET  # noqa: E402
from eventprobe import Conn  # noqa: E402
from machineprobe import res  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402

KEY = "a37_probe_key_3f9c1b7d5e2a8064"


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
        self.templates = {}
        self.instances = {}
        self.creates = []
        self.calls = []
        self.execs = []
        self.refuse_import = False

    def stop_daemon(self, inst):
        subprocess.run([self.binary, "--data-dir", os.path.join(inst["home"], ".intent"), "stop"], capture_output=True, timeout=30)


def handler(fake):
    class H(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *args):
            pass

        def reply(self, status, value):
            body = json.dumps(value).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def error(self, status, code, message):
            self.reply(status, {"error": {"code": code, "message": message}})

        def body(self):
            n = int(self.headers.get("Content-Length") or 0)
            return json.loads(self.rfile.read(n)) if n else None

        def route(self, method):
            path = urlsplit(self.path).path
            body = self.body()
            parts = [p for p in path.split("/") if p][1:]
            with fake.lock:
                fake.calls.append([method, "/".join(parts)])
            if parts[-1:] == ["exec"]:
                if self.headers.get("X-Agent37-Key") != KEY:
                    return self.error(401, "unauthorized", "Invalid API key")
                return self.exec(parts[1], body)
            if self.headers.get("Authorization") != "Bearer " + KEY:
                return self.error(401, "unauthorized", "Invalid API key")
            if parts[0] == "templates":
                if method == "GET":
                    t = fake.templates.get(parts[1])
                    return self.reply(200, t) if t else self.error(404, "not_found", "template not found")
                if fake.refuse_import:
                    return self.error(400, "image_pull_failed", "could not pull " + body["image_ref"])
                name = body.get("name") or parts[1]
                with fake.lock:
                    fake.templates[name] = {"name": name, "image_ref": body["image_ref"]}
                return self.reply(200, fake.templates[name])
            if parts == ["instances"] and method == "GET":
                with fake.lock:
                    data = [{"id": i["id"], "status": i["status"], "metadata": i["metadata"], "created": 1764806400} for i in fake.instances.values()]
                return self.reply(200, {"data": data})
            if parts == ["instances"] and method == "POST":
                if body["template"] not in fake.templates:
                    return self.error(404, "not_found", "template not found")
                with fake.lock:
                    fake.creates.append(body)
                    iid = "inst%d" % len(fake.creates)
                home = os.path.join(fake.root, iid)
                os.makedirs(os.path.join(home, ".intent"), exist_ok=True)
                env = dict(fake.sandbox_env)
                env.update({"HOME": home, "INTENTD_WORKSPACES_DIR": os.path.join(home, "workspaces"), "INTENTD_TCP_PORT": str(free_port())})
                inst = {"id": iid, "status": "provisioning", "metadata": body["metadata"], "home": home, "env": env, "polls": 0}
                with fake.lock:
                    fake.instances[iid] = inst
                return self.reply(201, {"id": iid, "status": "provisioning"})
            inst = fake.instances.get(parts[1]) if len(parts) >= 2 and parts[0] == "instances" else None
            if inst is None:
                return self.error(404, "not_found", "instance not found")
            if len(parts) == 2 and method == "GET":
                if inst["status"] == "provisioning":
                    inst["polls"] += 1
                    if inst["polls"] >= 2:
                        inst["status"] = "running"
                return self.reply(200, {"id": inst["id"], "status": inst["status"], "metadata": inst["metadata"], "created": 1764806400})
            if len(parts) == 2 and method == "DELETE":
                with fake.lock:
                    fake.instances.pop(inst["id"], None)
                fake.stop_daemon(inst)
                return self.reply(200, {"id": inst["id"], "status": "deleting"})
            if parts[2:] == ["sleep"]:
                fake.stop_daemon(inst)
                inst["status"] = "sleeping"
                return self.reply(200, {"id": inst["id"], "status": "sleeping"})
            if parts[2:] == ["start"]:
                inst["status"] = "running"
                return self.reply(200, {"id": inst["id"], "status": "running"})
            self.error(404, "not_found", "no route")

        def exec(self, iid, body):
            inst = fake.instances.get(iid)
            if inst is None:
                return self.error(404, "not_found", "instance not found")
            if inst["status"] != "running":
                return self.error(400, "instance_not_running", "the instance is " + inst["status"])
            with fake.lock:
                fake.execs.append([body.get("user"), body["name"].startswith("intent-"), body["command"].split(" ")[0]])
            proc = subprocess.run(["sh", "-c", body["command"]], cwd=inst["home"], env=inst["env"], stdin=subprocess.DEVNULL,
                                  capture_output=True, timeout=200)
            self.reply(200, {"exit_code": proc.returncode, "stdout": proc.stdout.decode(errors="replace"),
                             "stderr": proc.stderr.decode(errors="replace"), "truncated": False})

        def do_GET(self):
            self.route("GET")

        def do_POST(self):
            self.route("POST")

        def do_PATCH(self):
            self.route("PATCH")

        def do_DELETE(self):
            self.route("DELETE")
    return H


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    binary = os.path.abspath(binary)
    log_path = os.path.join(scratch, "daemon.log")
    log = open(log_path, "w")
    real_node = shutil.which("node", path="/usr/local/bin:/usr/bin:/bin")
    shim = os.path.join(scratch, "a37-bin")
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
                   "MOCK_AGENT_BEHAVIOR": json.dumps({"response": "Agent37 reply."}),
                   "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}
    guard = os.path.join(scratch, "backend-bin")
    os.makedirs(guard, exist_ok=True)
    with open(os.path.join(guard, "npx"), "w") as f:
        f.write("#!/bin/sh\necho 'npx is blocked on the probe backend' >&2\nexit 1\n")
    os.chmod(os.path.join(guard, "npx"), stat.S_IRWXU)
    fake = Fake(os.path.join(scratch, "a37"), sandbox_env, binary)
    os.makedirs(fake.root, exist_ok=True)
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler(fake))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    port = server.server_address[1]
    genv = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}
    repo = os.path.join(scratch, "repo")
    subprocess.run(["git", "init", "-q", "-b", "main", repo], env=genv, check=True)
    with open(os.path.join(repo, "README.md"), "w") as f:
        f.write("agent37\n")
    subprocess.run(["git", "-C", repo, "add", "."], env=genv, check=True)
    subprocess.run(["git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", "init"], env=genv, check=True)
    d = os.path.join(scratch, "d")
    os.makedirs(os.path.join(d, "home"), exist_ok=True)
    env = dict(os.environ)
    env.pop("GIT_CONFIG_PARAMETERS", None)
    env.pop("CLAUDE_CONFIG_DIR", None)
    env.update({"PATH": guard + ":/usr/bin:/bin", "HOME": os.path.join(d, "home"), "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"),
                "INTENTD_AGENT37_API_URL": "http://127.0.0.1:%d/v1" % port, "INTENTD_AGENT37_EXEC_URL": "http://127.0.0.1:%d/v1" % port,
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
                return [r[1]] + ([r[2].get("reason") or r[2].get("code")] if len(r) > 2 and isinstance(r[2], dict) else [])
            return "ok"

        cfg = lambda **p: call("cloudMachines.configure", **p)
        good = {"provider": "agent37", "name": "Agent37", "apiKey": KEY}
        out["configureErrors"] = [
            code(cfg(provider="agent37", apiKey=KEY)),
            code(cfg(**dict(good, instanceType="large"))),
            code(cfg(**dict(good, region="mars"))),
            code(cfg(**dict(good, region="eu"))),
            code(cfg(**dict(good, diskGiB=200))),
            code(cfg(**dict(good, size="8x16"))),
            code(cfg(**dict(good, projectId="p-1"))),
            code(cfg(provider="e2b", name="E", instanceType="vm", apiKey="k")),
            code(cfg(**dict(good, apiKey="wrong"))),
        ]
        fake.refuse_import = True
        out["configureErrors"].append(code(cfg(**good)))
        fake.refuse_import = False
        out["nothingSaved"] = [call("cloudMachines.list")["providers"], dict(fake.templates)]
        saved = cfg(**dict(good, instanceType="vm", region="eu", diskGiB=50))["provider"]
        ids["ENTRY"] = saved["id"]
        out["entry"] = [saved["id"].startswith("agent37-"), saved["provider"], saved["state"], saved.get("agent37"), saved["template"],
                        saved["sizes"], saved["size"], "templateProject" in saved, list(fake.templates.values())]
        listed = call("cloudMachines.list")
        out["list"] = [listed["providerKinds"], listed["diskSettings"].get("agent37")]
        ws = ids["WS"] = call("workspace.create", title="Agent37", repositoryPath=repo)["workspace"]["id"]
        work = call("providers.profiles.create", baseProviderId="claude-code", name="Cloud key", remoteCompatible=True,
                    env=[{"key": "ANTHROPIC_API_KEY", "kind": "set", "value": PROFILE_SECRET}])["profile"]["id"]
        agent = ids["AGENT"] = call("agent.create", workspaceId=ws, provider="claude-code@" + work, name="Thirty",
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
        c = fake.creates[-1] if fake.creates else {}
        out["create"] = [len(fake.creates), c.get("template"), c.get("type"), c.get("region"), c.get("resources"), sorted(c.get("metadata", {})),
                         c.get("auto_sleep"), c.get("idle_timeout_seconds"), c.get("name", "").startswith("intent-")]
        out["first"] = [last_reply(), m.get("cloud", {}).get("provider"), m.get("cloud", {}).get("state"), m.get("cloud", {}).get("template"),
                        fake.execs[:1]]
        paused = call("cloudMachines.pause", machineId=ids["MACHINE"])["machine"]
        out["pause"] = [paused["cloud"]["state"], [x for x in fake.calls if x[1].endswith("/sleep")]]
        turn("second")
        out["resumed"] = [machine().get("cloud", {}).get("state"), [x for x in fake.calls if x[1].endswith("/start")], last_reply()]
        killed = call("cloudMachines.kill", machineId=ids["MACHINE"])
        out["kill"] = [killed.get("ok"), call("cloudMachines.list")["machines"], [x for x in fake.calls if x[0] == "DELETE"]]
    finally:
        stop(binary, d, proc)
        for inst in list(fake.instances.values()):
            fake.stop_daemon(inst)
        server.shutdown()
    log.close()
    text = open(log_path, errors="replace").read()
    out["keyHidden"] = [KEY not in text, not any(KEY in r for r in replies)]
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()

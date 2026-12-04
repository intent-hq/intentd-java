#!/usr/bin/env python3
"""E2B placement end to end (nodes.md "Cloud machines", placement target e2b) against a loopback fake E2B: the fake
answers the REST calls the backend makes (key check, create, delete, the release's template manifest) and runs envd's
process.Process/Start for real, so each "sandbox" is a real daemon of the binary under test, started by the backend's
own bootstrap script in a scratch home (nothing reaches E2B or GitHub). The backend dials it directly
(INTENTD_E2B_DIRECT_HOST). The sandbox runs the agent as claude-code through test stand-ins (a scratch node wrapper
and npx that run the mock ACP agent, and a claude script that only prints a version; no real CLI runs), with a fake
API-key profile. Proves: placement refusals before any sandbox (not configured, no profile environment, an account
folder profile, a provider the template lacks); an agent placed on E2B gets cloudStart, then runs on its own sandbox
with the profile's environment; the create request; the sandbox's hidden machine row; and that the E2B key, the envd
token and the executor token never reach the backend's log or replies. Args: binary, scratch dir."""
import base64
import json
import os
import shutil
import signal
import stat
import struct
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import res  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402

KEY = "e2b_probe_key_0123456789abcdef0123456789abcdef"
PROFILE_SECRET = "sk-cloud-profile-fake-7f3a91"


class Fake:
    def __init__(self, root, shim, sandbox_env):
        self.root, self.shim, self.sandbox_env = root, shim, sandbox_env
        self.lock = threading.Lock()
        self.sandboxes = {}
        self.creates = []
        self.create_headers = []
        self.deletes = []
        self.outputs = []
        self.procs = []


def frames(stdout, stderr, code):
    out = b""

    def push(flags, value):
        nonlocal out
        payload = json.dumps(value).encode()
        out += bytes([flags]) + struct.pack(">I", len(payload)) + payload
    push(0, {"event": {"start": {"pid": 1}}})
    if stdout:
        push(0, {"event": {"data": {"stdout": base64.b64encode(stdout).decode()}}})
    if stderr:
        push(0, {"event": {"data": {"stderr": base64.b64encode(stderr).decode()}}})
    push(0, {"event": {"end": {"exitCode": code, "exited": True, "status": "exit status %d" % code}}})
    push(2, {})
    return out


def handler(fake):
    class H(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def reply(self, status, body=b"", ctype="application/json"):
            self.send_response(status)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def body(self):
            n = int(self.headers.get("Content-Length") or 0)
            return self.rfile.read(n) if n else b""

        def do_GET(self):
            path = self.path.split("?")[0]
            if path.endswith("/e2b-templates.json"):
                return self.reply(200, json.dumps({"project": "intent", "version": "x", "sizes": ["2x4", "4x8"]}).encode())
            if self.headers.get("X-API-Key") != KEY:
                return self.reply(401, b'{"code":401,"message":"Invalid API key"}')
            if path == "/v2/sandboxes":
                return self.reply(200, b"[]")
            self.reply(404, b'{"code":404,"message":"not found"}')

        def do_DELETE(self):
            if self.headers.get("X-API-Key") != KEY:
                return self.reply(401, b'{"code":401,"message":"Invalid API key"}')
            sid = self.path.split("?")[0].rsplit("/", 1)[-1]
            with fake.lock:
                fake.deletes.append(sid)
                sb = fake.sandboxes.pop(sid, None)
            if sb is None:
                return self.reply(404, b'{"code":404,"message":"sandbox not found"}')
            self.reply(204)

        def do_POST(self):
            body = self.body()
            path = self.path.split("?")[0]
            if path == "/process.Process/Start":
                return self.process(body)
            if self.headers.get("X-API-Key") != KEY:
                return self.reply(401, b'{"code":401,"message":"Invalid API key"}')
            if path != "/v2/sandboxes":
                return self.reply(404, b'{"code":404,"message":"not found"}')
            request = json.loads(body)
            with fake.lock:
                fake.creates.append(request)
                fake.create_headers.append(self.headers.get("Idempotency-Key") or "")
                sid = "sbx%d" % len(fake.creates)
            token = "envd-token-%s-a1b2c3d4e5f6" % sid
            home = os.path.join(fake.root, sid)
            os.makedirs(os.path.join(home, ".intent"), exist_ok=True)
            env = dict(fake.sandbox_env)
            env["HOME"] = home
            env["INTENTD_WORKSPACES_DIR"] = os.path.join(home, "workspaces")
            with fake.lock:
                fake.sandboxes[sid] = {"home": home, "token": token, "env": env}
            self.reply(201, json.dumps({"sandboxID": sid, "templateID": request.get("templateID"), "envdVersion": "0.2.0",
                                        "envdAccessToken": token, "domain": "e2b.test"}).encode())

        def process(self, body):
            sid = self.headers.get("E2b-Sandbox-Id") or ""
            with fake.lock:
                sb = fake.sandboxes.get(sid)
            if sb is None:
                return self.reply(502, b"{}")
            if self.headers.get("X-Access-Token") != sb["token"]:
                return self.reply(401, b"{}")
            request = json.loads(body[5:])
            p = request["process"]
            env = dict(sb["env"])
            env.update(p.get("envs") or {})
            proc = subprocess.run([p["cmd"]] + p["args"], cwd=sb["home"], env=env, stdin=subprocess.DEVNULL,
                                  capture_output=True, timeout=200)
            with fake.lock:
                fake.outputs.append(proc.stdout.decode(errors="replace"))
            self.reply(200, frames(proc.stdout, proc.stderr, proc.returncode), "application/connect+json")
    return H


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    binary = os.path.abspath(binary)
    log = open(os.path.join(scratch, "daemon.log"), "w")
    real_node = shutil.which("node", path="/usr/local/bin:/usr/bin:/bin")
    shim = os.path.join(scratch, "e2b-bin")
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
    sandbox_env = {"PATH": shim + ":/usr/bin:/bin", "INTENTD_TCP_PORT": "0", "INTENTD_MCP_BRIDGE_EXE": binary,
                   "MOCK_AGENT_SCRIPT_PATH": os.environ.get("MOCK_AGENT_SCRIPT_PATH", ""),
                   "MOCK_AGENT_BEHAVIOR": json.dumps({"response": "Cloud reply."}), "PROBE_CLOUD_TAG": scratch,
                   "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}
    # The backend never installs or runs a provider CLI: the first npx on its PATH is a stand-in that refuses, with no
    # npm next to it (so no bundled CLI install either).
    guard = os.path.join(scratch, "backend-bin")
    os.makedirs(guard, exist_ok=True)
    with open(os.path.join(guard, "npx"), "w") as f:
        f.write("#!/bin/sh\necho 'npx is blocked on the probe backend' >&2\nexit 1\n")
    os.chmod(os.path.join(guard, "npx"), stat.S_IRWXU)
    fake = Fake(os.path.join(scratch, "e2b"), shim, sandbox_env)
    os.makedirs(fake.root, exist_ok=True)
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler(fake))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    base = "http://127.0.0.1:%d" % server.server_address[1]
    genv = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}
    repo = os.path.join(scratch, "repo")
    subprocess.run(["git", "init", "-q", "-b", "main", repo], env=genv, check=True)
    with open(os.path.join(repo, "README.md"), "w") as f:
        f.write("cloud\n")
    subprocess.run(["git", "-C", repo, "add", "."], env=genv, check=True)
    subprocess.run(["git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", "init"], env=genv, check=True)
    d = os.path.join(scratch, "d")
    os.makedirs(os.path.join(d, "home"), exist_ok=True)
    env = dict(os.environ)
    env.pop("GIT_CONFIG_PARAMETERS", None)
    env.update({"PATH": guard + ":/usr/bin:/bin", "HOME": os.path.join(d, "home"), "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"),
                "INTENTD_E2B_API_URL": base, "INTENTD_E2B_ENVD_URL": base, "INTENTD_E2B_MANIFEST_BASE_URL": base + "/releases",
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

        def err(m, **p):
            e = Conn(sock).call(m, p).get("error") or {}
            return [e.get("message"), {k: v for k, v in (e.get("data") or {}).items()}]

        ws = ids["WS"] = call("workspace.create", title="Cloud", repositoryPath=repo)["workspace"]["id"]
        work = ids["PROFILE"] = call("providers.profiles.create", baseProviderId="claude-code", name="Cloud key", remoteCompatible=True,
                                     env=[{"key": "ANTHROPIC_API_KEY", "kind": "set", "value": PROFILE_SECRET}])["profile"]["id"]
        folder = ids["FOLDER"] = call("providers.profiles.create", baseProviderId="claude-code", name="Desk folder",
                                      env=[{"key": "CLAUDE_CONFIG_DIR", "kind": "set", "value": "/tmp/nowhere"}])["profile"]["id"]
        codex = ids["CODEX"] = call("providers.profiles.create", baseProviderId="codex", name="Codex key", remoteCompatible=True,
                                    env=[{"key": "OPENAI_API_KEY", "kind": "set", "value": "sk-codex-fake"}])["profile"]["id"]
        create = lambda ref: err("agent.create", workspaceId=ws, provider=ref, name="Cloudy", placement={"target": "e2b"})
        out["notConfigured"] = create("claude-code@" + work)
        call("cloudMachines.configure", apiKey=KEY)
        out["noProfile"] = create("claude-code")
        out["folder"] = create("claude-code@" + folder)
        out["notInTemplate"] = create("codex@" + codex)
        out["unknownEntry"] = err("agent.create", workspaceId=ws, provider="claude-code@" + work, name="X",
                                  placement={"target": "e2b", "cloudMachineId": "e2b-nope"})
        out["noSandboxYet"] = len(fake.creates)
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle", "agent:updated"]})
        sub.events(0.2)
        created = call("agent.create", workspaceId=ws, provider="claude-code@" + work, name="Cloudy", placement={"target": "e2b"})
        agent = ids["AGENT"] = created["agent"]["id"]
        a = created["agent"]
        out["created"] = [a.get("placement"), a.get("nodeName"), a.get("nodeId"), (a.get("cloudStart") or {}).get("step")]
        call("agent.sendMessage", agentId=agent, workspaceId=ws, content="hello cloud")
        steps = []
        deadline = time.time() + 240
        idle = False
        while time.time() < deadline and not idle:
            for e in sub.events(0.5):
                t, data = e["event"]["type"], e["event"]["data"]
                if t == "agent:updated" and data.get("agentId") == agent and data.get("cloudStart"):
                    step = data["cloudStart"]["step"]
                    if not steps or steps[-1] != step:
                        steps.append(step)
                if t == "agent:idle" and data.get("agentId") == agent:
                    idle = True
        out["steps"] = steps
        got = call("agent.get", agentId=agent)["agent"]
        ids["MACHINE"] = got.get("nodeId") or "none"
        out["linked"] = [got.get("nodeName"), bool(got.get("nodeId")), "cloudStart" in got, got.get("placementError")]
        conv = call("agent.getConversation", agentId=agent)["messages"]
        out["turn"] = [[m["role"], "".join(x.get("text", "") for x in m["contentBlocks"])[:40]] for m in conv]
        req = fake.creates[0] if fake.creates else {}
        out["createRequest"] = [req.get("templateID"), req.get("timeout"), req.get("autoPause"), sorted((req.get("metadata") or {}).keys()),
                                (req.get("metadata") or {}).get("agentId") == agent,
                                (fake.create_headers[0] if fake.create_headers else "").startswith("intent-" + agent.lower() + "-")]
        listed = call("cloudMachines.list")
        machines = listed.get("machines") or []
        m0 = machines[0] if machines else {}
        cl = m0.get("cloud") or {}
        out["machineRow"] = [len(machines), m0.get("name"), cl.get("provider"), cl.get("cloudMachineId"), cl.get("sandboxId"), cl.get("state"),
                             cl.get("agentId") == agent, cl.get("workspaceId") == ws, cl.get("size"),
                             [x["id"] for x in call("remoteMachines.list")["machines"]]]
        penv = {}
        for pid in os.listdir("/proc"):
            if not pid.isdigit():
                continue
            try:
                raw = open("/proc/%s/environ" % pid, "rb").read().split(b"\0")
            except OSError:
                continue
            e = dict(x.decode(errors="replace").split("=", 1) for x in raw if b"=" in x)
            if e.get("PROBE_CLOUD_TAG") == scratch and "ANTHROPIC_API_KEY" in e and "MOCK_AGENT_SCRIPT_PATH" in e:
                penv = e
        out["sandboxAgentEnv"] = [penv.get("ANTHROPIC_API_KEY") == PROFILE_SECRET, (penv.get("HOME") or "").startswith(fake.root)]
        tokens = [t for o in fake.outputs for t in [(json.loads(o) if o.strip().startswith("{") else {}).get("token")] if t]
        secrets = [KEY, PROFILE_SECRET] + ["envd-token-sbx%d-a1b2c3d4e5f6" % (i + 1) for i in range(len(fake.creates))] + tokens
        log.flush()
        text = open(os.path.join(scratch, "daemon.log")).read() + "".join(replies)
        out["secretsKept"] = [len(tokens) == 1, [s in text for s in secrets]]
    finally:
        stop(binary, d, proc)
        for sid in sorted(os.listdir(fake.root)) if os.path.isdir(fake.root) else []:
            sdir = os.path.join(fake.root, sid, ".intent")
            if os.path.isdir(sdir):
                subprocess.run([binary, "--data-dir", sdir, "stop"], capture_output=True, timeout=30)
        server.shutdown()
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()

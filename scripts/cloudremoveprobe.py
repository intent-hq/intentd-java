#!/usr/bin/env python3
"""Removing an E2B entry (nodes.md "Cloud machines": cloudMachines.remove) with a fast test clock
(INTENTD_E2B_MINUTE_MS=500) against the loopback fake E2B of cloudlifeprobe (each sandbox is a local daemon of the
binary under test; nothing reaches E2B). E2B also lists a leftover sandbox of the entry that no machine knows.
Proves: remove is machine-in-use while the entry's sandbox runs an agent; with stopAgents the agent is stopped, the
sandbox and its row go and the agent loses the entry; the key stays hidden (no entry listed) for the reaper, which
deletes the leftover sandbox; the agent's next message picks an entry again (a new one) and starts a sandbox with
it. Args: binary, scratch dir."""
import json
import os
import shutil
import signal
import stat
import subprocess
import sys
import threading
import time
import urllib.parse
from http.server import ThreadingHTTPServer

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from cloudlifeprobe import daemon_pid, life_handler  # noqa: E402
from cloudstartprobe import KEY, PROFILE_SECRET, Fake  # noqa: E402
from eventprobe import Conn  # noqa: E402
from machineprobe import res  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402


def remove_handler(fake, binary):
    base = life_handler(fake, binary)

    class H(base):
        def do_GET(self):
            path, _, query = self.path.partition("?")
            if path == "/v2/sandboxes" and "metadata=" in query and self.headers.get("X-API-Key") == KEY:
                wanted = dict(urllib.parse.parse_qsl(urllib.parse.parse_qs(query)["metadata"][0]))
                with fake.lock:
                    fake.lists += 1
                    rows = [s for s in fake.leftovers if all(s["metadata"].get(k) == v for k, v in wanted.items())]
                return self.reply(200, json.dumps(rows).encode())
            return base.do_GET(self)

        def do_DELETE(self):
            sid = self.path.split("?")[0].rsplit("/", 1)[-1]
            with fake.lock:
                left = [s for s in fake.leftovers if s["sandboxID"] == sid]
                fake.leftovers = [s for s in fake.leftovers if s["sandboxID"] != sid]
            if left:
                with fake.lock:
                    fake.deletes.append(sid)
                return self.reply(204)
            return base.do_DELETE(self)

        def do_POST(self):
            path = self.path.split("?")[0]
            if path.startswith("/sandboxes/") and path.endswith("/timeout"):
                self.body()
                return self.reply(204)
            return base.do_POST(self)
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
    guard = os.path.join(scratch, "backend-bin")
    os.makedirs(guard, exist_ok=True)
    with open(os.path.join(guard, "npx"), "w") as f:
        f.write("#!/bin/sh\necho 'npx is blocked on the probe backend' >&2\nexit 1\n")
    os.chmod(os.path.join(guard, "npx"), stat.S_IRWXU)
    sandbox_env = {"PATH": shim + ":/usr/bin:/bin", "INTENTD_TCP_PORT": "0", "INTENTD_MCP_BRIDGE_EXE": binary,
                   "MOCK_AGENT_SCRIPT_PATH": os.environ.get("MOCK_AGENT_SCRIPT_PATH", ""),
                   "MOCK_AGENT_BEHAVIOR": json.dumps({"response": "Remove reply."}),
                   "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}
    fake = Fake(os.path.join(scratch, "e2b"), shim, sandbox_env)
    fake.calls = []
    fake.lost = set()
    fake.leftovers = []
    fake.lists = 0
    os.makedirs(fake.root, exist_ok=True)
    server = ThreadingHTTPServer(("127.0.0.1", 0), remove_handler(fake, binary))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    base = "http://127.0.0.1:%d" % server.server_address[1]
    genv = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}
    repo = os.path.join(scratch, "repo")
    subprocess.run(["git", "init", "-q", "-b", "main", repo], env=genv, check=True)
    with open(os.path.join(repo, "README.md"), "w") as f:
        f.write("cloud remove\n")
    subprocess.run(["git", "-C", repo, "add", "."], env=genv, check=True)
    subprocess.run(["git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", "init"], env=genv, check=True)
    d = os.path.join(scratch, "d")
    os.makedirs(os.path.join(d, "home"), exist_ok=True)
    env = dict(os.environ)
    env.pop("GIT_CONFIG_PARAMETERS", None)
    env.update({"PATH": guard + ":/usr/bin:/bin", "HOME": os.path.join(d, "home"), "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"),
                "INTENTD_E2B_API_URL": base, "INTENTD_E2B_ENVD_URL": base, "INTENTD_E2B_MANIFEST_BASE_URL": base + "/releases",
                "INTENTD_E2B_DIRECT_HOST": "127.0.0.1", "INTENTD_E2B_AGENT_PROVIDERS": "claude-code",
                "INTENTD_E2B_DAEMON_WAIT_SECS": "60", "INTENTD_MCP_BRIDGE_EXE": binary, "INTENTD_E2B_MINUTE_MS": "500"})
    proc, sock = start(binary, d, env, log)
    out = {}
    ids = {}
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        backend = call("remoteMachines.backendInfo")["backendId"]
        ws = ids["WS"] = call("workspace.create", title="Cloud remove", repositoryPath=repo)["workspace"]["id"]
        work = call("providers.profiles.create", baseProviderId="claude-code", name="Cloud key", remoteCompatible=True,
                    env=[{"key": "ANTHROPIC_API_KEY", "kind": "set", "value": PROFILE_SECRET}])["profile"]["id"]
        call("cloudMachines.configure", apiKey=KEY, idlePauseMinutes=1440)
        agent = ids["AGENT"] = call("agent.create", workspaceId=ws, provider="claude-code@" + work, name="Remover",
                                    placement={"target": "e2b"})["agent"]["id"]
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
        sub.events(0.2)

        def turn(content):
            call("agent.sendMessage", agentId=agent, workspaceId=ws, content=content)
            deadline = time.time() + 240
            while time.time() < deadline:
                if any(e["event"]["type"] == "agent:idle" and e["event"]["data"].get("agentId") == agent for e in sub.events(0.5)):
                    return
        turn("first")
        with fake.lock:
            fake.leftovers = [{"sandboxID": "sbxleft", "templateID": "t", "state": "paused", "startedAt": "2026-01-01T00:00:00Z",
                               "metadata": {"intentBackendId": backend, "intentEntryId": "e2b", "agentId": "agent-old"}}]
        e = Conn(sock).call("cloudMachines.remove", {"cloudMachineId": "e2b"}).get("error") or {}
        out["inUse"] = [(e.get("data") or {}).get("code"), e.get("message")]
        removed = call("cloudMachines.remove", cloudMachineId="e2b", stopAgents=True)
        got = call("agent.get", agentId=agent)["agent"]
        listed = call("cloudMachines.list")
        out["removed"] = [removed, "sbx1" in fake.deletes, listed["providers"], listed["machines"], got.get("nodeId"), got.get("placement")]
        deadline = time.time() + 30
        while time.time() < deadline and "sbxleft" not in fake.deletes:
            time.sleep(0.3)
        time.sleep(6)
        lists = fake.lists
        time.sleep(6)
        out["reaped"] = ["sbxleft" in fake.deletes, fake.lists == lists]
        call("cloudMachines.configure", name="Team", apiKey=KEY, idlePauseMinutes=1440)
        turn("second")
        got = call("agent.get", agentId=agent)["agent"]
        out["picked"] = [(got.get("placement") or {}).get("cloudMachineId", "").startswith("e2b-"), got.get("nodeName"), len(fake.creates)]
    finally:
        stop(binary, d, proc)
        for sid in sorted(os.listdir(fake.root)) if os.path.isdir(fake.root) else []:
            home = os.path.join(fake.root, sid)
            pid = daemon_pid(home)
            if pid:
                os.kill(pid, signal.SIGCONT)
            subprocess.run([binary, "--data-dir", os.path.join(home, ".intent"), "stop"], capture_output=True, timeout=30)
        server.shutdown()
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()

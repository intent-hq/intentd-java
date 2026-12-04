#!/usr/bin/env python3
"""The E2B supervisor (nodes.md "Cloud machines": timeout renewal, idle pause, paused delete) with a fast test clock
(INTENTD_E2B_MINUTE_MS=1000, INTENTD_E2B_DAY_MS=4000) against the loopback fake E2B of cloudlifeprobe (each sandbox is
a local daemon of the binary under test; nothing reaches E2B). The entry pauses after 15 idle minutes and deletes a
sandbox paused for 1 day. Proves: a running sandbox's timeout is renewed every 10 minutes; an idle sandbox is paused
(state paused); a sandbox paused longer than pausedDeleteDays is deleted with its row, and its agent is left without a
machine. Args: binary, scratch dir."""
import json
import os
import shutil
import signal
import stat
import subprocess
import sys
import threading
import time
from http.server import ThreadingHTTPServer

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from cloudlifeprobe import daemon_pid, life_handler  # noqa: E402
from cloudstartprobe import KEY, PROFILE_SECRET, Fake  # noqa: E402
from eventprobe import Conn  # noqa: E402
from machineprobe import res  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402


def idle_handler(fake, binary):
    base = life_handler(fake, binary)

    class H(base):
        def do_POST(self):
            path = self.path.split("?")[0]
            if path.startswith("/sandboxes/") and path.endswith("/timeout"):
                body = json.loads(self.body() or b"{}")
                if self.headers.get("X-API-Key") != KEY:
                    return self.reply(401, b'{"code":401,"message":"Invalid API key"}')
                sid = path[len("/sandboxes/"):-len("/timeout")]
                with fake.lock:
                    fake.calls.append(["timeout", sid, body.get("timeout"), round(time.time() - fake.t0, 1)])
                    known = sid in fake.sandboxes
                return self.reply(204 if known else 404, b"" if known else b'{"code":404}')
            if path.startswith("/sandboxes/") and path.endswith("/pause"):
                with fake.lock:
                    fake.pause_at.append(round(time.time() - fake.t0, 1))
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
                   "MOCK_AGENT_BEHAVIOR": json.dumps({"response": "Idle reply."}),
                   "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}
    fake = Fake(os.path.join(scratch, "e2b"), shim, sandbox_env)
    fake.calls = []
    fake.lost = set()
    fake.pause_at = []
    fake.t0 = time.time()
    os.makedirs(fake.root, exist_ok=True)
    server = ThreadingHTTPServer(("127.0.0.1", 0), idle_handler(fake, binary))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    base = "http://127.0.0.1:%d" % server.server_address[1]
    genv = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}
    repo = os.path.join(scratch, "repo")
    subprocess.run(["git", "init", "-q", "-b", "main", repo], env=genv, check=True)
    with open(os.path.join(repo, "README.md"), "w") as f:
        f.write("cloud idle\n")
    subprocess.run(["git", "-C", repo, "add", "."], env=genv, check=True)
    subprocess.run(["git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", "init"], env=genv, check=True)
    d = os.path.join(scratch, "d")
    os.makedirs(os.path.join(d, "home"), exist_ok=True)
    env = dict(os.environ)
    env.pop("GIT_CONFIG_PARAMETERS", None)
    env.update({"PATH": guard + ":/usr/bin:/bin", "HOME": os.path.join(d, "home"), "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"),
                "INTENTD_E2B_API_URL": base, "INTENTD_E2B_ENVD_URL": base, "INTENTD_E2B_MANIFEST_BASE_URL": base + "/releases",
                "INTENTD_E2B_DIRECT_HOST": "127.0.0.1", "INTENTD_E2B_AGENT_PROVIDERS": "claude-code",
                "INTENTD_E2B_DAEMON_WAIT_SECS": "60", "INTENTD_MCP_BRIDGE_EXE": binary,
                "INTENTD_E2B_MINUTE_MS": "1000", "INTENTD_E2B_DAY_MS": "4000"})
    proc, sock = start(binary, d, env, log)
    out = {}
    ids = {}
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        ws = ids["WS"] = call("workspace.create", title="Cloud idle", repositoryPath=repo)["workspace"]["id"]
        work = call("providers.profiles.create", baseProviderId="claude-code", name="Cloud key", remoteCompatible=True,
                    env=[{"key": "ANTHROPIC_API_KEY", "kind": "set", "value": PROFILE_SECRET}])["profile"]["id"]
        call("cloudMachines.configure", apiKey=KEY, idlePauseMinutes=15, pausedDeleteDays=1)
        agent = ids["AGENT"] = call("agent.create", workspaceId=ws, provider="claude-code@" + work, name="Idler",
                                    placement={"target": "e2b"})["agent"]["id"]
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
        sub.events(0.2)
        call("agent.sendMessage", agentId=agent, workspaceId=ws, content="hello")
        deadline = time.time() + 240
        while time.time() < deadline:
            if any(e["event"]["type"] == "agent:idle" and e["event"]["data"].get("agentId") == agent for e in sub.events(0.5)):
                break
        idle_at = time.time() - fake.t0

        def state():
            ms = call("cloudMachines.list")["machines"]
            return ms[0]["cloud"]["state"] if ms else None
        states = []
        deadline = time.time() + 90
        while time.time() < deadline:
            s = state()
            if not states or states[-1] != s:
                states.append(s)
            if s is None:
                break
            time.sleep(0.3)
        out["states"] = [states[0] if states else None, "paused" in states, states[-1] if states else "none"]
        renewals = [c for c in fake.calls if c[0] == "timeout"]
        out["renewed"] = [len(renewals) >= 1, sorted({c[2] for c in renewals}), all(c[1] == "sbx1" for c in renewals)]
        out["pausedAfterIdle"] = [len(fake.pause_at) == 1, bool(fake.pause_at) and fake.pause_at[0] - idle_at >= 14]
        got = call("agent.get", agentId=agent)["agent"]
        out["deleted"] = [fake.deletes, call("cloudMachines.list")["machines"], got.get("nodeId"), got.get("placementError")]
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

#!/usr/bin/env python3
"""The Vercel session cap (intentd cloud/lifecycle.rs renew: CloudErrorKind::SessionCap; vercel/client.rs 400
sandbox_timeout_invalid) against the loopback fake Vercel of vercelprobe, with the supervisor's minute at 500 ms
(INTENTD_E2B_MINUTE_MS) and an idle pause far away: a renewal that Vercel refuses at the plan's cap makes the
supervisor pause the idle machine (a new session starts at the next use), while an accepted renewal keeps it
running; Vercel machines get no E2B run-cap pause. Args: binary, scratch dir."""
import json
import os
import shutil
import stat
import subprocess
import sys
import threading
import time
from http.server import ThreadingHTTPServer

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from cloudstartprobe import PROFILE_SECRET  # noqa: E402
from eventprobe import Conn  # noqa: E402
from machineprobe import res  # noqa: E402
from vercelprobe import PROJECT, TEAM, TOKEN, Fake, handler  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402


def capped_handler(fake):
    base = handler(fake)

    class H(base):
        def do_POST(self):
            if fake.cap and self.path.split("?")[0].endswith("/extend-timeout") and self.headers.get("Authorization") == "Bearer " + TOKEN:
                self.body()
                with fake.lock:
                    fake.calls.append(["extend-refused"])
                return self.error(400, "sandbox_timeout_invalid", "The timeout exceeds the plan's maximum session duration")
            return base.do_POST(self)
    return H


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    binary = os.path.abspath(binary)
    log = open(os.path.join(scratch, "daemon.log"), "w")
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
                   "MOCK_AGENT_BEHAVIOR": json.dumps({"response": "Capped reply."}),
                   "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}
    guard = os.path.join(scratch, "backend-bin")
    os.makedirs(guard, exist_ok=True)
    with open(os.path.join(guard, "npx"), "w") as f:
        f.write("#!/bin/sh\necho 'npx is blocked on the probe backend' >&2\nexit 1\n")
    os.chmod(os.path.join(guard, "npx"), stat.S_IRWXU)
    fake = Fake(os.path.join(scratch, "vercel"), sandbox_env, binary)
    fake.cap = False
    os.makedirs(fake.root, exist_ok=True)
    server = ThreadingHTTPServer(("127.0.0.1", 0), capped_handler(fake))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    base = "http://127.0.0.1:%d" % server.server_address[1]
    genv = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}
    repo = os.path.join(scratch, "repo")
    subprocess.run(["git", "init", "-q", "-b", "main", repo], env=genv, check=True)
    with open(os.path.join(repo, "README.md"), "w") as f:
        f.write("capped\n")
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
                "INTENTD_E2B_DAEMON_WAIT_SECS": "60", "INTENTD_MCP_BRIDGE_EXE": binary,
                "INTENTD_E2B_MINUTE_MS": "500", "INTENTD_E2B_RUN_CAP_MINUTES": "2", "INTENTD_FILE_WATCH": "0"})
    proc, sock = start(binary, d, env, log)
    out = {}
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        call("cloudMachines.configure", provider="vercel", name="Vercel", teamId=TEAM, projectId=PROJECT, apiKey=TOKEN, idlePauseMinutes=1440)
        ws = call("workspace.create", title="Capped", repositoryPath=repo)["workspace"]["id"]
        work = call("providers.profiles.create", baseProviderId="claude-code", name="Cloud key", remoteCompatible=True,
                    env=[{"key": "ANTHROPIC_API_KEY", "kind": "set", "value": PROFILE_SECRET}])["profile"]["id"]
        agent = call("agent.create", workspaceId=ws, provider="claude-code@" + work, name="Capped", placement={"target": "cloud"})["agent"]["id"]
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
        sub.events(0.2)
        call("agent.sendMessage", agentId=agent, workspaceId=ws, content="hello")
        deadline = time.time() + 240
        while time.time() < deadline:
            if any(e["event"]["type"] == "agent:idle" and e["event"]["data"].get("agentId") == agent for e in sub.events(0.5)):
                break

        def state():
            ms = call("cloudMachines.list")["machines"]
            return ms[0]["cloud"]["state"] if ms else None

        # Past the 2-minute E2B run cap (1 s here) and several renewals: an accepted renewal keeps it running.
        time.sleep(8)
        out["accepted"] = [state(), [c for c in fake.calls if c[0] == "extend"] != [], [c for c in fake.calls if c[0] == "stop"]]
        fake.cap = True
        deadline = time.time() + 30
        while time.time() < deadline and state() != "paused":
            time.sleep(0.5)
        out["capped"] = [state(), ["extend-refused"] in fake.calls, len([c for c in fake.calls if c[0] == "stop"])]
    finally:
        stop(binary, d, proc)
        for sb in list(fake.sandboxes.values()):
            fake.stop_daemon(sb)
        server.shutdown()
    print(json.dumps(out))


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""Cloud homes (nodes.md "Choosing the home", "Cloud homes") against the loopback fake E2B of cloudlifeprobe (each
sandbox is a local daemon of the binary under test; nothing reaches E2B). An orchestrator whose only row is an E2B
entry creates a workspace: its home is the entry, recorded with no machine (no sandbox yet). The first home call
starts a home-only sandbox (home "starting", sent as workspace:updated); a call that waits longer than 10 s fails
home-unavailable with starting: true and retryable: true; once the home checkout is open the home is attached on the
sandbox and calls run there. A deleted sandbox rebuilds the home (a new homeId, no machine, never detached) and its
next use starts a new sandbox from the backup. Args: binary, scratch dir."""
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
from cloudremoveprobe import remove_handler  # noqa: E402
from cloudstartprobe import KEY, PROFILE_SECRET, Fake  # noqa: E402
from eventprobe import Conn  # noqa: E402
from machineprobe import res  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402


def home_handler(fake, binary):
    base = remove_handler(fake, binary)

    class H(base):
        def do_POST(self):
            path = self.path.split("?")[0]
            if path == "/process.Process/Start" and not fake.slowed:
                n = int(self.headers.get("Content-Length") or 0)
                body = self.rfile.read(n)
                if b"intentd serve" in body:
                    # The first sandbox's daemon starts slowly, so the first home call outwaits 10 s.
                    fake.slowed = True
                    time.sleep(13)
                return self.process(body)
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
                   "MOCK_AGENT_BEHAVIOR": json.dumps({"response": "Home reply."}),
                   "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}
    fake = Fake(os.path.join(scratch, "e2b"), shim, sandbox_env)
    fake.calls = []
    fake.lost = set()
    fake.leftovers = []
    fake.lists = 0
    fake.slowed = False
    os.makedirs(fake.root, exist_ok=True)
    server = ThreadingHTTPServer(("127.0.0.1", 0), home_handler(fake, binary))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    base = "http://127.0.0.1:%d" % server.server_address[1]
    genv = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}
    repo = os.path.join(scratch, "repo")
    subprocess.run(["git", "init", "-q", "-b", "main", repo], env=genv, check=True)
    with open(os.path.join(repo, "README.md"), "w") as f:
        f.write("cloud home\n")
    subprocess.run(["git", "-C", repo, "add", "."], env=genv, check=True)
    subprocess.run(["git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", "init"], env=genv, check=True)
    subprocess.run(["git", "-C", repo, "remote", "add", "origin", "https://github.com/acme/widgets.git"], env=genv, check=True)
    d = os.path.join(scratch, "d")
    os.makedirs(os.path.join(d, "home"), exist_ok=True)
    env = dict(os.environ)
    env.pop("GIT_CONFIG_PARAMETERS", None)
    for k in ("GITHUB_TOKEN", "GH_TOKEN"):
        env.pop(k, None)
    env.update({"PATH": guard + ":/usr/bin:/bin", "HOME": os.path.join(d, "home"), "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"),
                "INTENTD_E2B_API_URL": base, "INTENTD_E2B_ENVD_URL": base, "INTENTD_E2B_MANIFEST_BASE_URL": base + "/releases",
                "INTENTD_E2B_DIRECT_HOST": "127.0.0.1", "INTENTD_E2B_AGENT_PROVIDERS": "claude-code",
                "INTENTD_E2B_DAEMON_WAIT_SECS": "60", "INTENTD_MCP_BRIDGE_EXE": binary,
                "INTENTD_GITHUB_API_BASE_URI": "http://127.0.0.1:9", "INTENTD_GITHUB_LOGIN_BASE_URI": "http://127.0.0.1:9", "INTENTD_E2B_MINUTE_MS": "500"})
    proc, sock = start(binary, d, env, log)
    out = {}
    ids = {}
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        call("cloudMachines.configure", apiKey=KEY, idlePauseMinutes=1440)
        call("workspace.create", title="Before", repositoryPath=repo)
        call("settings.update", changes=[{"path": "daemon.mode", "value": "orchestrator"}])
        stop(binary, d, proc)
        proc, sock = start(binary, d, env, log)
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["workspace:updated"]})
        sub.events(0.2)
        cr = call("workspace.create", title="Cloud home", repositoryPath=repo)
        if not isinstance(cr, dict):
            raise SystemExit("create failed: " + json.dumps(cr))
        created = cr["workspace"]
        ws = ids["WS"] = created["id"]
        home = created.get("home") or {}
        ids["HOME1"] = home.get("homeId", "none")
        out["created"] = [{k: home.get(k) for k in ("cloudMachineId", "name", "state", "nodeId")}, len(fake.creates)]
        def slow_call(method, params, secs=60):
            c = Conn(sock)
            rid = c.send(method, params)
            deadline = time.time() + secs
            while time.time() < deadline:
                frame = c.recv(secs)
                if frame is not None and frame.get("id") == rid:
                    return frame
            return {}
        t0 = time.time()
        first = slow_call("file.read", {"workspaceId": ws, "path": "README.md"})
        waited = time.time() - t0
        e = first.get("error") or {}
        out["firstCall"] = [(e.get("data") or {}).get("code"), (e.get("data") or {}).get("starting"), (e.get("data") or {}).get("retryable"),
                            9 <= waited < 20]
        got = None
        deadline = time.time() + 180
        while time.time() < deadline:
            r = slow_call("file.read", {"workspaceId": ws, "path": "README.md"})
            if "result" in r:
                got = r["result"]
                break
            time.sleep(1)
        states = []
        for ev in sub.events(0.5):
            h = ((ev["event"]["data"].get("changes") or {}).get("home") or {})
            if h.get("state") and (not states or states[-1] != h["state"]):
                states.append(h["state"])
        home = call("workspace.get", workspaceId=ws)["workspace"]["home"]
        ids["MACHINE1"] = home.get("nodeId") or "none"
        out["started"] = [(got if isinstance(got, str) else (got or {}).get("content")), home.get("state"), bool(home.get("nodeId")), home.get("homeId") == ids["HOME1"],
                          states[:2], len(fake.creates), (fake.creates[0].get("metadata") or {}).get("agentId") == "home-" + ws if fake.creates else None]
        call("cloudMachines.kill", machineId=ids["MACHINE1"])
        home = call("workspace.get", workspaceId=ws)["workspace"]["home"]
        ids["HOME2"] = home.get("homeId", "none")
        out["rebuilt"] = [home.get("state"), home.get("nodeId"), home.get("homeId") != ids["HOME1"], home.get("cloudMachineId")]
        got = None
        deadline = time.time() + 180
        while time.time() < deadline:
            r = slow_call("file.read", {"workspaceId": ws, "path": "README.md"})
            if "result" in r:
                got = r["result"]
                break
            time.sleep(1)
        home = call("workspace.get", workspaceId=ws)["workspace"]["home"]
        out["again"] = [(got if isinstance(got, str) else (got or {}).get("content")), home.get("state"), bool(home.get("nodeId")) and home.get("nodeId") != ids["MACHINE1"], len(fake.creates)]
        notes = [n for n in call("note.list", workspaceId=ws)["notes"] if n.get("title") == "The home was rebuilt"]
        note = call("note.get", workspaceId=ws, noteId=notes[0]["id"])["note"] if notes else {}
        out["rebuiltNotice"] = [len(notes), note.get("id") == ids["HOME2"], note.get("tags"),
                                (note.get("content") or "").startswith("The cloud sandbox that held this workspace's home on E2B was deleted. A new sandbox now holds the home, restored from")]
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

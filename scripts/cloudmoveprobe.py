#!/usr/bin/env python3
"""Moving a home to a cloud entry (nodes.md "Moving the home", "Cloud homes" 6; intentd home_move.rs, home_move_repo.rs
HomeMove::shown) on loopback: orchestrator B (with the loopback fake E2B of cloudlifeprobe; nothing reaches E2B) keeps
a workspace's home on machine A; workspace.setHome to the E2B entry answers the home moving, then, once the old
home's last backup landed, clients see the new home starting (its new homeId and the entry, as workspace:updated)
while a home-only sandbox starts, and finally attached on the sandbox's machine. Args: binary, scratch dir."""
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
from cloudlifeprobe import daemon_pid  # noqa: E402
from cloudremoveprobe import remove_handler  # noqa: E402
from cloudstartprobe import KEY, Fake  # noqa: E402
from eventprobe import Conn  # noqa: E402
from machineprobe import daemon, res  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    binary = os.path.abspath(binary)
    log = open(os.path.join(scratch, "daemons.log"), "w")
    os.environ["INTENTD_MCP_BRIDGE_EXE"] = binary
    os.environ.pop("GIT_CONFIG_PARAMETERS", None)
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
    genv = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1", "HOME": "/nonexistent"}
    git = lambda *a, cwd: subprocess.run(["git", "-C", cwd] + list(a), env=genv, capture_output=True, text=True).stdout.strip()
    repo = os.path.join(scratch, "repo")
    subprocess.run(["git", "init", "-q", "-b", "main", repo], env=genv, check=True)
    with open(os.path.join(repo, "README.md"), "w") as f:
        f.write("cloud move\n")
    git("add", ".", cwd=repo)
    git("-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", "init", cwd=repo)
    git("remote", "add", "origin", "https://github.com/acme/widgets.git", cwd=repo)
    for k in ("GITHUB_TOKEN", "GH_TOKEN"):
        os.environ.pop(k, None)
    os.environ.update({"INTENTD_E2B_API_URL": base, "INTENTD_E2B_ENVD_URL": base, "INTENTD_E2B_MANIFEST_BASE_URL": base + "/releases",
                       "INTENTD_E2B_DIRECT_HOST": "127.0.0.1", "INTENTD_E2B_AGENT_PROVIDERS": "claude-code",
                       "INTENTD_E2B_DAEMON_WAIT_SECS": "60", "INTENTD_GITHUB_API_BASE_URI": "http://127.0.0.1:9",
                       "INTENTD_GITHUB_LOGIN_BASE_URI": "http://127.0.0.1:9", "INTENTD_FILE_WATCH": "0"})
    out = {}
    ids = {}
    da, _, pa, sa = daemon(binary, scratch, "a", log)
    db, eb, pb, sb = daemon(binary, scratch, "b", log)
    try:
        b0 = lambda m, **p: res(Conn(sb).call(m, p))
        info = b0("remoteMachines.backendInfo")
        m = lambda meth, **p: res(Conn(sa).call(meth, p))
        mint = m("executor.mint", backendId=info["backendId"], backendName="Backend B")
        ids["A"] = mint["machine"]["daemonId"]
        b0("remoteMachines.add", machineId=ids["A"], name="Machine A", hosts=["127.0.0.1"], port=m("system.status")["port"],
           fingerprint=m("server.pairingInfo")["certFingerprint"], credentialId=mint["credentialId"], token=mint["token"])
        b0("cloudMachines.configure", apiKey=KEY, idlePauseMinutes=1440)
        b0("workspace.create", title="Before", repositoryPath=repo)
        b0("settings.update", changes=[{"path": "daemon.mode", "value": "orchestrator"}])
        stop(binary, db, pb)
        pb, sb = start(binary, db, eb, log)
        b = lambda m, **p: res(Conn(sb).call(m, p))
        created = b("workspace.create", title="Moving", repositoryPath=repo)["workspace"]
        ws = ids["WS"] = created["id"]
        ids["HOME1"] = created["home"]["homeId"]
        deadline = time.time() + 60
        while time.time() < deadline:
            setup = (b("workspace.get", workspaceId=ws)["workspace"].get("home") or {}).get("setup") or {}
            if setup.get("state") not in (None, "pending", "running"):
                break
            time.sleep(0.3)
        out["before"] = [created["home"].get("nodeId") == ids["A"], created["home"].get("name")]
        sub = Conn(sb)
        sub.call("events.subscribe", {"eventTypes": ["workspace:updated"]})
        sub.events(0.2)
        moved = b("workspace.setHome", workspaceId=ws, to={"kind": "cloud", "cloudMachineId": "e2b"})
        seen = []
        home = {}
        deadline = time.time() + 180
        while time.time() < deadline:
            for e in sub.events(0.5):
                h = ((e["event"]["data"].get("changes") or {}).get("home") or {})
                if h.get("state") and (not seen or seen[-1][0] != h["state"]):
                    seen.append([h["state"], h.get("homeId") == ids["HOME1"], h.get("cloudMachineId"), h.get("name")])
            home = b("workspace.get", workspaceId=ws)["workspace"]["home"]
            if home.get("state") == "attached" and home.get("cloudMachineId") == "e2b":
                break
        for e in sub.events(0.5):
            h = ((e["event"]["data"].get("changes") or {}).get("home") or {})
            if h.get("state") and (not seen or seen[-1][0] != h["state"]):
                seen.append([h["state"], h.get("homeId") == ids["HOME1"], h.get("cloudMachineId"), h.get("name")])
        out["moving"] = [moved["home"]["state"], moved["home"].get("homeId") == ids["HOME1"]]
        out["states"] = seen
        out["after"] = [home.get("state"), home.get("cloudMachineId"), home.get("homeId") != ids["HOME1"], bool(home.get("nodeId")) and home.get("nodeId") != ids["A"],
                        len(fake.creates)]
    finally:
        stop(binary, da, pa)
        stop(binary, db, pb)
        for sid in sorted(os.listdir(fake.root)) if os.path.isdir(fake.root) else []:
            home_dir = os.path.join(fake.root, sid)
            pid = daemon_pid(home_dir)
            if pid:
                os.kill(pid, 18)
            subprocess.run([binary, "--data-dir", os.path.join(home_dir, ".intent"), "stop"], capture_output=True, timeout=30)
        server.shutdown()
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""The E2B sandbox lifecycle (nodes.md "Cloud machines": pause, resume, kill, a lost sandbox) against the loopback
fake E2B of cloudstartprobe (each sandbox is a local daemon of the binary under test; nothing reaches E2B). This fake
also answers pause and connect: a paused sandbox's daemon is stopped with SIGSTOP and continued by a connect, as a
real pause keeps memory. Proves: cloudMachines.pause pauses an idle agent's sandbox (state paused, counting stops);
the agent's next message resumes it (connect) and its turn runs there; cloudMachines.kill sends the agent's final
stop, deletes the sandbox and its row and leaves the agent without a machine, so its next message starts a new
sandbox, whose first turn is told it is on a new machine (E2B keeps memory: the agent stays attached across the pause and resume, with no new launch);
a sandbox E2B lost (connect 404) is sandbox-lost: its row goes and the agent's next message starts another;
pause / kill of an unknown machine are not-found. Args: binary, scratch dir."""
import json
import re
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
from cloudstartprobe import KEY, PROFILE_SECRET, Fake, handler  # noqa: E402
from eventprobe import Conn  # noqa: E402
from machineprobe import res  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402


def daemon_pid(home):
    try:
        out = subprocess.run(["pgrep", "-f", "serve"], capture_output=True, text=True).stdout.split()
    except OSError:
        return None
    for pid in out:
        try:
            env = open("/proc/%s/environ" % pid, "rb").read().split(b"\0")
        except OSError:
            continue
        if ("HOME=" + home).encode() in env:
            return int(pid)
    return None


def life_handler(fake, binary):
    base = handler(fake)

    class H(base):
        def do_POST(self):
            path = self.path.split("?")[0]
            if path.startswith("/sandboxes/") and path.endswith("/pause"):
                return self.lifecycle(path[len("/sandboxes/"):-len("/pause")], "pause")
            if path.startswith("/v2/sandboxes/") and path.endswith("/connect"):
                self.body()
                return self.lifecycle(path[len("/v2/sandboxes/"):-len("/connect")], "connect")
            return base.do_POST(self)

        def do_DELETE(self):
            sid = self.path.split("?")[0].rsplit("/", 1)[-1]
            with fake.lock:
                sb = fake.sandboxes.get(sid)
            base.do_DELETE(self)
            if sb is not None:
                pid = daemon_pid(sb["home"])
                if pid:
                    os.kill(pid, signal.SIGCONT)
                subprocess.run([binary, "--data-dir", os.path.join(sb["home"], ".intent"), "stop"], capture_output=True, timeout=30)

        def lifecycle(self, sid, what):
            if self.headers.get("X-API-Key") != KEY:
                return self.reply(401, b'{"code":401,"message":"Invalid API key"}')
            with fake.lock:
                fake.calls.append([what, sid])
                sb = fake.sandboxes.get(sid)
                lost = sid in fake.lost
            if sb is None or lost:
                return self.reply(404, b'{"code":404,"message":"sandbox not found"}')
            pid = daemon_pid(sb["home"])
            if what == "pause":
                if sb.get("paused"):
                    return self.reply(409, b'{"code":409,"message":"sandbox already paused"}')
                sb["paused"] = True
                if pid:
                    os.kill(pid, signal.SIGSTOP)
                return self.reply(204)
            resumed = bool(sb.get("paused"))
            sb["paused"] = False
            if pid and resumed:
                os.kill(pid, signal.SIGCONT)
            self.reply(201 if resumed else 200, json.dumps({"sandboxID": sid, "templateID": "t", "envdVersion": "0.2.0",
                                                             "envdAccessToken": sb["token"], "domain": "e2b.test"}).encode())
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
                   "MOCK_AGENT_BEHAVIOR": json.dumps({"response": "Cloud reply."}),
                   "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1", "MOCK_AGENT_PROMPT_LOG": os.path.join(scratch, "cloud-prompts.log")}
    # The backend never installs or runs a provider CLI: the first npx on its PATH is a stand-in that refuses, with no
    # npm next to it (so no bundled CLI install either).
    guard = os.path.join(scratch, "backend-bin")
    os.makedirs(guard, exist_ok=True)
    with open(os.path.join(guard, "npx"), "w") as f:
        f.write("#!/bin/sh\necho 'npx is blocked on the probe backend' >&2\nexit 1\n")
    os.chmod(os.path.join(guard, "npx"), stat.S_IRWXU)
    fake = Fake(os.path.join(scratch, "e2b"), shim, sandbox_env)
    fake.calls = []
    fake.lost = set()
    os.makedirs(fake.root, exist_ok=True)
    server = ThreadingHTTPServer(("127.0.0.1", 0), life_handler(fake, binary))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    base = "http://127.0.0.1:%d" % server.server_address[1]
    genv = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}
    repo = os.path.join(scratch, "repo")
    subprocess.run(["git", "init", "-q", "-b", "main", repo], env=genv, check=True)
    with open(os.path.join(repo, "README.md"), "w") as f:
        f.write("cloud life\n")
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
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        ws = ids["WS"] = call("workspace.create", title="Cloud life", repositoryPath=repo)["workspace"]["id"]
        work = call("providers.profiles.create", baseProviderId="claude-code", name="Cloud key", remoteCompatible=True,
                    env=[{"key": "ANTHROPIC_API_KEY", "kind": "set", "value": PROFILE_SECRET}])["profile"]["id"]
        call("cloudMachines.configure", apiKey=KEY)
        agent = ids["AGENT"] = call("agent.create", workspaceId=ws, provider="claude-code@" + work, name="Lively",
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

        def last_reply():
            conv = call("agent.getConversation", agentId=agent)["messages"]
            return [len(conv), "".join(x.get("text", "") for x in conv[-1]["contentBlocks"])[:40] if conv else None]

        def machine():
            ms = call("cloudMachines.list")["machines"]
            return ms[0] if ms else {}

        turn("first")
        m1 = ids["MACHINE1"] = machine().get("id") or "none"
        out["first"] = last_reply()
        paused = call("cloudMachines.pause", machineId=m1)["machine"]
        out["pause"] = [paused["cloud"]["state"], (paused["cloud"].get("runningSeconds") or 0) >= 0, "runningSince" in paused["cloud"],
                        [c for c in fake.calls if c[0] == "pause"] == [["pause", "sbx1"]]]
        out["pauseAgain"] = call("cloudMachines.pause", machineId=m1)["machine"]["cloud"]["state"]
        turn("second")
        out["resumed"] = [machine().get("cloud", {}).get("state"), ["connect", "sbx1"] in fake.calls, last_reply()]
        killed = call("cloudMachines.kill", machineId=m1)
        got = call("agent.get", agentId=agent)["agent"]
        out["kill"] = [killed, call("cloudMachines.list")["machines"], fake.deletes, got.get("nodeId"), got.get("placementError")]
        turn("third")
        m2 = ids["MACHINE2"] = machine().get("id") or "none"
        out["afterKill"] = [len(fake.creates), machine().get("cloud", {}).get("sandboxId"), last_reply()]
        with fake.lock:
            fake.lost.add("sbx2")
        lost = Conn(sock).call("cloudMachines.pause", {"machineId": m2})
        with fake.lock:
            if "sbx2" in fake.sandboxes:
                fake.sandboxes["sbx2"]["paused"] = False
        e = lost.get("error") or {}
        got = call("agent.get", agentId=agent)["agent"]
        out["lost"] = [e.get("data", {}).get("reason"), call("cloudMachines.list")["machines"], got.get("nodeId"),
                       (got.get("placementError") or {}).get("code")]
        with fake.lock:
            fake.lost.discard("sbx2")
        turn("fourth")
        out["afterLost"] = [len(fake.creates), machine().get("cloud", {}).get("sandboxId"), last_reply()]
        out["unknown"] = [(Conn(sock).call("cloudMachines.pause", {"machineId": "m-nope"}).get("error") or {}).get("data"),
                          (Conn(sock).call("cloudMachines.kill", {"machineId": "m-nope"}).get("error") or {}).get("data")]
    finally:
        stop(binary, d, proc)
        for sid in sorted(os.listdir(fake.root)) if os.path.isdir(fake.root) else []:
            home = os.path.join(fake.root, sid)
            pid = daemon_pid(home)
            if pid:
                os.kill(pid, signal.SIGCONT)
            subprocess.run([binary, "--data-dir", os.path.join(home, ".intent"), "stop"], capture_output=True, timeout=30)
        server.shutdown()
    # Each prompt on a sandbox: [opens with the remote preamble, carries the disk resume notice, the new machine named].
    prompts = [json.loads(line).get("text", "") for line in open(os.path.join(scratch, "cloud-prompts.log"))]
    out["firstTurnNotices"] = [[p.startswith("<system>On a remote machine"), "started again from its disk" in p,
                                (re.search(r"You're on a new machine \(([^)]*)\)\. Your conversation and your saved work", p) or [None, None])[1]]
                               for p in prompts[:3]]
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()

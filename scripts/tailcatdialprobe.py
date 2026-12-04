#!/usr/bin/env python3
"""The Tailcat route to an exposed machine (intentd intent-node-link dial.rs DialStream::tailcat, connect.rs: the
tailcat route after the direct hosts) between two daemons on loopback: backend B adds machine A with no direct host,
only a tc address. B dials it through a tailcat pipe client, "tailcat <address> <port>", and speaks the pinned TLS
link over its stdio. The stand-in tailcat on B's INTENTD_TAILCAT_BIN logs its arguments and pipes to A's listener on
loopback; nothing reaches a relay. The machine binds, and a remote agent placed there replies. A's "claude-code" adapter
is a test stand-in (a scratch node wrapper and npx that run the mock ACP agent, and a claude script that only prints a
version). Args: binary, scratch dir."""
import json
import os
import shutil
import stat
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import daemon, res  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402


PIPE = ("import os, socket, sys, threading\n"
        "s = socket.create_connection((\"127.0.0.1\", int(sys.argv[2])))\n"
        "def up():\n"
        "    while True:\n"
        "        b = os.read(0, 65536)\n"
        "        if not b:\n"
        "            break\n"
        "        s.sendall(b)\n"
        "    s.shutdown(socket.SHUT_WR)\n"
        "threading.Thread(target=up, daemon=True).start()\n"
        "while True:\n"
        "    b = s.recv(65536)\n"
        "    if not b:\n"
        "        break\n"
        "    os.write(1, b)\n")

def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    log = open(os.path.join(scratch, "daemons.log"), "w")
    os.environ["INTENTD_MCP_BRIDGE_EXE"] = binary
    os.environ.pop("GIT_CONFIG_PARAMETERS", None)
    os.environ["MOCK_AGENT_BEHAVIOR"] = json.dumps({"response": "Tailcat reply."})
    real_node = shutil.which("node", path="/usr/local/bin:/usr/bin:/bin")
    fake = os.path.join(scratch, "bin")
    os.makedirs(fake, exist_ok=True)
    with open(os.path.join(fake, "node"), "w") as f:
        f.write("#!/bin/sh\nexec %s \"$@\"\n" % real_node)
    with open(os.path.join(fake, "npx"), "w") as f:
        f.write("#!/bin/sh\n[ \"$1\" = \"--version\" ] && { echo 10.9.0; exit 0; }\nexec %s \"$MOCK_AGENT_SCRIPT_PATH\"\n" % real_node)
    with open(os.path.join(fake, "claude"), "w") as f:
        f.write("#!/bin/sh\necho '2.1.309 (Claude Code)'\n")
    for n in ("node", "npx", "claude"):
        os.chmod(os.path.join(fake, n), stat.S_IRWXU)
    out = {}
    ids = {}
    genv = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}
    repo = os.path.join(scratch, "repo")
    subprocess.run(["git", "init", "-q", "-b", "main", repo], env=genv, check=True)
    with open(os.path.join(repo, "README.md"), "w") as f:
        f.write("tailcat route\n")
    subprocess.run(["git", "-C", repo, "add", "."], env=genv, check=True)
    subprocess.run(["git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", "init"], env=genv, check=True)
    da = os.path.join(scratch, "a")
    os.makedirs(os.path.join(da, "home"), exist_ok=True)
    ea = dict(os.environ)
    ea.update({"PATH": fake + ":/usr/bin:/bin", "HOME": os.path.join(da, "home"), "INTENTD_WORKSPACES_DIR": os.path.join(da, "workspaces"),
               "INTENTD_TCP_PORT": "0"})
    pa, sa = start(binary, da, ea, log)
    res(Conn(sa).call("settings.update", {"changes": [{"path": "server.wsApi.enabled", "value": True}]}))
    dial_log = os.path.join(scratch, "tailcat-dial.log")
    tailcat = os.path.join(scratch, "tailcat")
    with open(tailcat, "w") as f:
        f.write("#!/bin/sh\necho \"$*\" >> '%s'\nexec /usr/bin/python3 -I -c '%s' \"$@\"\n" % (dial_log, PIPE))
    os.chmod(tailcat, stat.S_IRWXU)
    os.environ["INTENTD_TAILCAT_BIN"] = tailcat
    db, _, pb, sb = daemon(binary, scratch, "b", log)
    os.environ.pop("INTENTD_TAILCAT_BIN", None)
    try:
        a = lambda m, **p: res(Conn(sa).call(m, p))
        b = lambda m, **p: res(Conn(sb).call(m, p))
        info = b("remoteMachines.backendInfo")
        mint = a("executor.mint", backendId=info["backendId"], backendName="Backend B")
        ids["MACHINE"] = mint["machine"]["daemonId"]
        port = a("system.status")["port"]
        added = b("remoteMachines.add", machineId=ids["MACHINE"], name="Machine A", hosts=[], tcAddress="tc-machine-a.example", port=port,
                  fingerprint=a("server.pairingInfo")["certFingerprint"], credentialId=mint["credentialId"], token=mint["token"])
        m = added.get("machine", added) if isinstance(added, dict) else added
        out["added"] = [m.get("state") if isinstance(m, dict) else m, (m.get("tcAddress") if isinstance(m, dict) else None)]
        ws = ids["WS"] = b("workspace.create", title="Tailcat", repositoryPath=repo)["workspace"]["id"]
        agent = ids["AGENT"] = b("agent.create", workspaceId=ws, provider="claude-code", name="Piped", placement={"target": "remote"})["agent"]["id"]
        sub = Conn(sb)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle", "agent:failed"]})
        sub.events(0.2)
        b("agent.sendMessage", agentId=agent, workspaceId=ws, content="over the tunnel")
        deadline = time.time() + 120
        while time.time() < deadline:
            if any(e["event"]["type"] in ("agent:idle", "agent:failed") for e in sub.events(0.5)):
                break
        conv = b("agent.getConversation", agentId=agent)["messages"]
        out["reply"] = [[m["role"], "".join(x.get("text", "") for x in m["contentBlocks"])[:40]] for m in conv if m["role"] == "assistant"][-1:]
        out["dialed"] = sorted(set(line.strip().replace(str(port), "PORT") for line in open(dial_log)))
    finally:
        stop(binary, da, pa)
        stop(binary, db, pb)
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()

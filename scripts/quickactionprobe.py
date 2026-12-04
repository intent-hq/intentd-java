#!/usr/bin/env python3
"""Quick actions on a machine (agent-aux.md "Quick actions on an orchestrator"; node-link.md "Quick actions on the
machine", nodeProtocol 18) between two daemons on loopback: backend B runs as an orchestrator and never spawns a
provider; agent.completeOnce runs on machine A with one oneShot frame. A's one-shot route spawns the "pi" adapter,
which here is a test stand-in: A's PATH starts with a scratch bin whose node wraps the real node and whose npx runs
the mock ACP agent (nothing is downloaded and no real CLI runs). Covers no machine, a reply, an unsupported effort,
a provider disabled on the machine, and the machine offline. Args: binary, scratch dir."""
import json
import os
import shutil
import stat
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import res  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402


def daemon(binary, scratch, name, log, path):
    d = os.path.join(scratch, name)
    os.makedirs(os.path.join(d, "home"), exist_ok=True)
    env = dict(os.environ)
    env.pop("GIT_CONFIG_PARAMETERS", None)
    env.update({"PATH": path, "HOME": os.path.join(d, "home"), "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"),
                "INTENTD_TCP_PORT": "0"})
    return d, env


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    log = open(os.path.join(scratch, "daemons.log"), "w")
    os.environ["INTENTD_MCP_BRIDGE_EXE"] = binary
    os.environ["MOCK_AGENT_BEHAVIOR"] = json.dumps({"response": "Quick reply."})
    real_node = shutil.which("node", path="/usr/local/bin:/usr/bin:/bin")
    fake = os.path.join(scratch, "bin")
    os.makedirs(fake, exist_ok=True)
    with open(os.path.join(fake, "node"), "w") as f:
        f.write("#!/bin/sh\nexec %s \"$@\"\n" % real_node)
    with open(os.path.join(fake, "npx"), "w") as f:
        f.write("#!/bin/sh\n[ \"$1\" = \"--version\" ] && { echo 10.9.0; exit 0; }\nexec %s \"$MOCK_AGENT_SCRIPT_PATH\"\n" % real_node)
    for n in ("node", "npx"):
        os.chmod(os.path.join(fake, n), stat.S_IRWXU)
    out = {}
    ids = {}
    da, ea = daemon(binary, scratch, "a", log, fake + ":/usr/bin:/bin")
    db, eb = daemon(binary, scratch, "b", log, "/usr/bin:/bin")
    pa, sa = start(binary, da, ea, log)
    res(Conn(sa).call("settings.update", {"changes": [{"path": "server.wsApi.enabled", "value": True}]}))
    pb, sb = start(binary, db, eb, log)
    res(Conn(sb).call("settings.update", {"changes": [{"path": "server.wsApi.enabled", "value": True},
                                                      {"path": "daemon.mode", "value": "orchestrator"},
                                                      {"path": "model.defaultProvider", "value": "pi"}]}))
    stop(binary, db, pb)
    pb, sb = start(binary, db, eb, log)
    a_up = True
    try:
        a = lambda m, **p: res(Conn(sa).call(m, p))
        b = lambda m, **p: res(Conn(sb).call(m, p))
        out["noMachine"] = b("agent.completeOnce", prompt="Summarize this")
        info = b("remoteMachines.backendInfo")
        mint = a("executor.mint", backendId=info["backendId"], backendName="Backend B")
        ids["MACHINE"] = mint["machine"]["daemonId"]
        b("remoteMachines.add", machineId=ids["MACHINE"], name="Machine A", hosts=["127.0.0.1"], port=a("system.status")["port"],
          fingerprint=a("server.pairingInfo")["certFingerprint"], credentialId=mint["credentialId"], token=mint["token"])
        out["reply"] = b("agent.completeOnce", prompt="Summarize this", timeoutMs=60000)
        out["effort"] = b("agent.completeOnce", prompt="Summarize this", reasoningEffort="high")
        a("settings.update", changes=[{"path": "providers.enabled", "value": {"pi": False}}])
        out["disabled"] = b("agent.completeOnce", prompt="Summarize this")
        a("settings.update", changes=[{"path": "providers.enabled", "value": {"pi": True}}])
        stop(binary, da, pa)
        a_up = False
        out["offline"] = b("agent.completeOnce", prompt="Summarize this")
        b("settings.reset", path="model.defaultProvider")
    finally:
        if a_up:
            stop(binary, da, pa)
        stop(binary, db, pb)
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()

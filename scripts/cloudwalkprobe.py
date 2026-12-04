#!/usr/bin/env python3
"""Cloud entries in the ordered machine list (nodes.md "Ordered machine list", "Placement walks the list") against
the loopback fake E2B of cloudlifeprobe (each sandbox is a local daemon of the binary under test; nothing reaches
E2B): a configured E2B entry is a row of remoteMachines.order after "This computer"; moved first, an agent created
with no placement walks to it and runs on a new sandbox; placement { target: "cloud" } names the entry directly; a
platform constraint passes a cloud row over (a sandbox reports its platform only once it starts); a removed entry
leaves the list. Args: binary, scratch dir."""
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
                   "MOCK_AGENT_BEHAVIOR": json.dumps({"response": "Walk reply."}),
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
        f.write("cloud walk\n")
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
        ws = ids["WS"] = call("workspace.create", title="Cloud walk", repositoryPath=repo)["workspace"]["id"]
        work = call("providers.profiles.create", baseProviderId="claude-code", name="Cloud key", remoteCompatible=True,
                    env=[{"key": "ANTHROPIC_API_KEY", "kind": "set", "value": PROFILE_SECRET}])["profile"]["id"]
        call("cloudMachines.configure", apiKey=KEY, idlePauseMinutes=1440)
        order = call("remoteMachines.order")["order"]
        out["order"] = [[r.get("kind"), r.get("cloudMachineId"), "HOST" if r.get("kind") == "local" else r.get("name")] for r in order]
        call("remoteMachines.setOrder", order=[{"kind": "cloud", "cloudMachineId": "e2b"}, {"kind": "local"}])
        out["moved"] = [r.get("kind") for r in call("remoteMachines.order")["order"]]
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
        sub.events(0.2)
        walked = call("agent.create", workspaceId=ws, provider="claude-code@" + work, name="Walker")["agent"]
        agent = ids["AGENT"] = walked["id"]
        out["walked"] = [walked.get("placement"), walked.get("nodeName"), (walked.get("cloudStart") or {}).get("step")]
        call("agent.sendMessage", agentId=agent, workspaceId=ws, content="hello walk")
        deadline = time.time() + 240
        while time.time() < deadline:
            if any(e["event"]["type"] == "agent:idle" and e["event"]["data"].get("agentId") == agent for e in sub.events(0.5)):
                break
        conv = call("agent.getConversation", agentId=agent)["messages"]
        out["turn"] = [bool(call("agent.get", agentId=agent)["agent"].get("nodeId")), "".join(x.get("text", "") for x in conv[-1]["contentBlocks"])[:30]]
        named = Conn(sock).call("agent.create", {"workspaceId": ws, "provider": "claude-code@" + work, "name": "Named",
                                                 "placement": {"target": "cloud", "cloudMachineId": "e2b"}})
        ids["NAMED"] = ((named.get("result") or {}).get("agent") or {}).get("id") or "none"
        out["named"] = ((named.get("result") or {}).get("agent") or {}).get("placement") or named.get("error")
        e = Conn(sock).call("agent.create", {"workspaceId": ws, "provider": "claude-code@" + work, "name": "Linux",
                                             "placement": {"target": "remote", "os": "linux"}}).get("error") or {}
        out["constrained"] = [(e.get("data") or {}).get("code"), (e.get("data") or {}).get("reason")]
        call("cloudMachines.remove", cloudMachineId="e2b", stopAgents=True)
        out["removed"] = [r.get("kind") for r in call("remoteMachines.order")["order"]]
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

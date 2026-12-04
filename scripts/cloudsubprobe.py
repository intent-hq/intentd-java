#!/usr/bin/env python3
"""Sub-agents of a cloud agent (nodes.md "Cloud machines", sub-agents share the sandbox) against the loopback fake E2B
of cloudlifeprobe (each sandbox is a local daemon of the binary under test; nothing reaches E2B). A cloud agent creates
a sub-agent with ws.agent.create and no placement: the backend places it on its parent's sandbox (no second sandbox),
in its parent's checkout, and its turn runs there. A sub-agent whose launch sends no profile environment is
cloud-profile-required. The cloud machine's id is not placeable by anyone else (target remote with its nodeId).
Args: binary, scratch dir."""
import json
import os
import re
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

CODE = r"""
const out = {};
let kid; try { const k = await ws.agent.create('Kid', 'hello kid', { provider: 'claude-code@PROFILE_ID' }); kid = [k.ok, k.id || null]; } catch (e) { kid = String(e.message).slice(0, 200); }
out.kid = kid;
let bare; try { const b = await ws.agent.create('Bare', 'hello bare', { provider: 'claude-code' }); bare = [b.ok, typeof b.id]; } catch (e) { bare = String(e.message).split('\n')[0].slice(0, 240); }
out.bare = bare;
return 'R' + 'CS<' + JSON.stringify(out) + '>CS';
"""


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
                   "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}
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
        f.write("cloud kids\n")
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
        ws = ids["WS"] = call("workspace.create", title="Cloud kids", repositoryPath=repo)["workspace"]["id"]
        work = ids["PROFILE"] = call("providers.profiles.create", baseProviderId="claude-code", name="Cloud key", remoteCompatible=True,
                                     env=[{"key": "ANTHROPIC_API_KEY", "kind": "set", "value": PROFILE_SECRET}])["profile"]["id"]
        sandbox_env["MOCK_AGENT_BEHAVIOR"] = json.dumps({"response": "Kid reply.", "rules": [{
            "ifPromptContains": "make-kids", "response": "kids made", "emitToolBlocks": True,
            "toolCalls": [{"name": "workspace_api", "arguments": {"summary": "kids", "code": CODE.replace("PROFILE_ID", work)}}]}]})
        call("cloudMachines.configure", apiKey=KEY)
        parent = ids["PARENT"] = call("agent.create", workspaceId=ws, provider="claude-code@" + work, name="Parent",
                                      placement={"target": "e2b"})["agent"]["id"]
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
        sub.events(0.2)

        def wait_idle(agent, secs=240):
            deadline = time.time() + secs
            while time.time() < deadline:
                if any(e["event"]["type"] == "agent:idle" and e["event"]["data"].get("agentId") == agent for e in sub.events(0.5)):
                    return True
            return False
        call("agent.sendMessage", agentId=parent, workspaceId=ws, content="please make-kids")
        wait_idle(parent)
        conv = json.dumps(call("agent.getConversation", agentId=parent))
        m = re.findall(r"RCS<(.*?)>CS", conv)
        got = m[-1] if m else None
        for _ in range(3):
            try:
                got = json.loads(got)
                break
            except (TypeError, json.JSONDecodeError):
                got = json.loads('"' + got + '"') if isinstance(got, str) else got
        kid = got.get("kid") if isinstance(got, dict) else None
        if isinstance(kid, list) and kid[1]:
            ids["KID"] = kid[1]
        out["created"] = [kid[0] if isinstance(kid, list) else kid, got.get("bare") if isinstance(got, dict) else got]
        p = call("agent.get", agentId=parent)["agent"]
        ids["MACHINE"] = p.get("nodeId") or "none"
        if "KID" in ids:
            deadline = time.time() + 120
            while time.time() < deadline:
                conv = call("agent.getConversation", agentId=ids["KID"])["messages"]
                if conv and conv[-1]["role"] == "assistant":
                    break
                time.sleep(0.5)
            k = call("agent.get", agentId=ids["KID"])["agent"]
            out["kid"] = [k.get("nodeId") == p.get("nodeId"), k.get("nodeName"), (k.get("placement") or {}).get("target"),
                          [[x["role"], "".join(b.get("text", "") for b in x["contentBlocks"])[:30]] for x in conv]]
        out["sandboxes"] = len(fake.creates)
        e = Conn(sock).call("agent.create", {"workspaceId": ws, "provider": "claude-code@" + work, "name": "Intruder",
                                             "placement": {"target": "remote", "nodeId": ids["MACHINE"]}}).get("error") or {}
        out["byId"] = [(e.get("data") or {}).get("code"), (e.get("data") or {}).get("reason"), e.get("message")]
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

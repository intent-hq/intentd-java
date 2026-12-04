#!/usr/bin/env python3
"""ws.file.pull (files-terminal-browser.md "Agent file pull"; node-link.md "Checkout files", nodeProtocol 16) between
two daemons on loopback: a local agent on backend B and a remote agent on machine A copy files and folders out of each
other's checkouts. Remote to local reads A with checkoutRead; local to remote answers A's file.pullData from B's
worktree; remote to remote relays file.pullData to checkoutRead; local to local copies within B's worktree. A folder travels as a pax tar (an executable keeps 0755, a link
outside the checkout and .git are skipped), and the errors keep their codes: unknown agent, outside the checkout
(.., .git, .intent), not found, onto itself. Args: binary, scratch dir."""
import json
import os
import re
import stat
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import daemon, res  # noqa: E402
from workersrestartprobe import stop  # noqa: E402

IDS = """
const ids = JSON.parse((await ws.note.read((await ws.note.list()).find(n => n.title === 'Pull ids').id)).rawContent.trim());
const tryPull = async (args) => { try { const r = await ws.file.pull(args); return [r.path, r.kind, r.size > 0, r.sha256.length, r.files, r.skipped]; } catch (e) { return String(e.message).replace(/[0-9a-f-]{36}/g, 'ID').slice(0, 150); } };
"""

FAR = IDS + r"""
await ws.file.write('share/log.txt', 'remote log\n');
await ws.file.write('share/sub/b.txt', 'bee\n');
await ws.host.exec({ command: 'sh', args: ['-c', 'printf "#!/bin/sh\necho hi\n" > share/run.sh && chmod 755 share/run.sh && ln -s /etc/hostname share/outside && mkdir -p share/.git && echo x > share/.git/config'] });
const out = {};
out.fromLocal = await tryPull({ fromAgentId: ids.home, path: 'local/a.txt', to: 'got/a.txt' });
out.localFolder = await tryPull({ fromAgentId: ids.home, path: 'local' });
const r = await ws.host.exec({ command: 'sh', args: ['-c', 'cat got/a.txt local/deep/c.txt; cat .intent/pulls/.gitignore; ls .intent/pulls | grep -c part || true'] });
out.files = r.stdout;
return 'R' + 'FP<' + JSON.stringify(out) + '>FP';
"""

HOME = IDS + r"""
const out = {};
out.folder = await tryPull({ fromAgentId: ids.far, path: 'share' });
out.file = await tryPull({ fromAgentId: ids.far, path: 'share/log.txt', to: 'copy/log.txt' });
out.local = await tryPull({ fromAgentId: ids.home, path: 'local/a.txt', to: 'local2/a.txt' });
out.errors = [
  await tryPull({ fromAgentId: 'agent-nope', path: 'x' }),
  await tryPull({ fromAgentId: ids.far, path: '../etc' }),
  await tryPull({ fromAgentId: ids.far, path: 'share/.git/config' }),
  await tryPull({ fromAgentId: ids.far, path: 'share/log.txt', to: '.intent/x' }),
  await tryPull({ fromAgentId: ids.far, path: 'missing.txt' }),
  await tryPull({ fromAgentId: ids.home, path: 'local', to: 'local/inner' }),
  await tryPull({ fromAgentId: ids.far, path: 'share/log.txt', to: 'local' }),
];
return 'R' + 'FP<' + JSON.stringify(out) + '>FP';
"""

NEAR = IDS + r"""
const out = {};
out.fromRemote = await tryPull({ fromAgentId: ids.far, path: 'share', to: 'near' });
const r = await ws.host.exec({ command: 'sh', args: ['-c', 'cat near/log.txt near/sub/b.txt; stat -c %a near/run.sh'] });
out.files = r.stdout;
return 'R' + 'FP<' + JSON.stringify(out) + '>FP';
"""


def wait_idle(sub, seconds):
    deadline = time.time() + seconds
    while time.time() < deadline:
        if any(e["event"]["type"] == "agent:idle" for e in sub.events(0.5)):
            return True
    return False


def marker(conv):
    found = re.findall(r"RFP<(.*?)>FP", json.dumps(conv))
    if not found:
        return {"missing": json.dumps(conv)[-400:]}
    text = found[-1]
    for _ in range(3):
        try:
            return json.loads(text)
        except json.JSONDecodeError:
            text = json.loads('"' + text + '"')
    return text


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    log = open(os.path.join(scratch, "daemons.log"), "w")
    os.environ["INTENTD_MCP_BRIDGE_EXE"] = binary
    os.environ["MOCK_AGENT_BEHAVIOR"] = json.dumps({"response": "Hi there.", "rules": [
        {"ifPromptContains": "pull-far", "response": "far pulled", "emitToolBlocks": True,
         "toolCalls": [{"name": "workspace_api", "arguments": {"summary": "far", "code": FAR}}]},
        {"ifPromptContains": "pull-home", "response": "home pulled", "emitToolBlocks": True,
         "toolCalls": [{"name": "workspace_api", "arguments": {"summary": "home", "code": HOME}}]},
        {"ifPromptContains": "pull-near", "response": "near pulled", "emitToolBlocks": True,
         "toolCalls": [{"name": "workspace_api", "arguments": {"summary": "near", "code": NEAR}}]}]})
    out = {}
    ids = {}
    genv = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}
    repo = os.path.join(scratch, "repo")
    subprocess.run(["git", "init", "-q", "-b", "main", repo], env=genv, check=True)
    with open(os.path.join(repo, "README.md"), "w") as f:
        f.write("pull\n")
    subprocess.run(["git", "-C", repo, "add", "."], env=genv, check=True)
    subprocess.run(["git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", "init"], env=genv, check=True)
    da, _, pa, sa = daemon(binary, scratch, "a", log)
    db, _, pb, sb = daemon(binary, scratch, "b", log)
    try:
        a = lambda m, **p: res(Conn(sa).call(m, p))
        b = lambda m, **p: res(Conn(sb).call(m, p))
        info = b("remoteMachines.backendInfo")
        mint = a("executor.mint", backendId=info["backendId"], backendName="Backend B")
        ids["MACHINE"] = mint["machine"]["daemonId"]
        b("remoteMachines.add", machineId=ids["MACHINE"], name="Machine A", hosts=["127.0.0.1"], port=a("system.status")["port"],
          fingerprint=a("server.pairingInfo")["certFingerprint"], credentialId=mint["credentialId"], token=mint["token"])
        ws = ids["WS"] = b("workspace.create", title="Pulls", repositoryPath=repo)["workspace"]["id"]
        home = ids["HOME"] = b("agent.create", workspaceId=ws, provider="mock", name="Home", placement={"target": "local"})["agent"]["id"]
        far = ids["FAR"] = b("agent.create", workspaceId=ws, provider="mock", name="Far", placement={"target": "remote"})["agent"]["id"]
        near = ids["NEAR"] = b("agent.create", workspaceId=ws, provider="mock", name="Near", placement={"target": "remote"})["agent"]["id"]
        b("note.create", workspaceId=ws, title="Pull ids", content=json.dumps({"home": home, "far": far}))
        wsrow = b("workspace.get", workspaceId=ws)["workspace"]
        root = wsrow.get("worktreePath") or wsrow.get("path") or repo
        os.makedirs(os.path.join(root, "local", "deep"), exist_ok=True)
        with open(os.path.join(root, "local", "a.txt"), "w") as f:
            f.write("local a\n")
        with open(os.path.join(root, "local", "deep", "c.txt"), "w") as f:
            f.write("deep c\n")

        def turn(agent, content):
            sub = Conn(sb)
            sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
            sub.events(0.2)
            b("agent.sendMessage", agentId=agent, workspaceId=ws, content=content)
            wait_idle(sub, 120)
            return marker(b("agent.getConversation", agentId=agent))

        out["far"] = turn(far, "pull-far now")
        out["home"] = turn(home, "pull-home now")
        # Remote to remote: the caller's machine asks the backend, which relays checkoutRead to the source's machine.
        out["near"] = turn(near, "pull-near now")
        read = lambda *p: open(os.path.join(root, *p)).read() if os.path.isfile(os.path.join(root, *p)) else None
        out["onBackend"] = [read("share", "log.txt"), read("share", "sub", "b.txt"),
                            oct(stat.S_IMODE(os.stat(os.path.join(root, "share", "run.sh")).st_mode)) if read("share", "run.sh") else None,
                            os.path.lexists(os.path.join(root, "share", "outside")), os.path.exists(os.path.join(root, "share", ".git")),
                            read("copy", "log.txt"), read("local2", "a.txt"), read(".intent", "pulls", ".gitignore"),
                            sorted(x for x in os.listdir(os.path.join(root, ".intent", "pulls")) if x != ".gitignore")]
    finally:
        stop(binary, da, pa)
        stop(binary, db, pb)
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()

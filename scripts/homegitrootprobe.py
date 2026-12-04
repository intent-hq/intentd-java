#!/usr/bin/env python3
"""Git roots (agent ws.git.registerRoot / unregisterRoot; node-link.md "Files and git on the home" point 7) on loopback.
On a regular daemon a mock agent registers a nested repository as a git root (gitRoot:registered, listed by
gitRoot.list), registering it again merges, and unregistering removes it. On orchestrator B with its home on
machine A, a git call with the root's gitRootId runs on the home in that root: home-root-missing while the home has
no repository there, the root's status once it does; a client's own gitRootPath is ignored; a root outside the
workspace checkout is home-root-outside-checkout. Args: binary, scratch dir."""
import json
import os
import subprocess
import sys
import sqlite3
import time
import uuid

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import daemon, res  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    log = open(os.path.join(scratch, "daemons.log"), "w")
    os.environ["INTENTD_MCP_BRIDGE_EXE"] = binary
    os.environ.pop("GIT_CONFIG_PARAMETERS", None)
    out = {}
    ids = {}
    genv = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1", "HOME": "/nonexistent"}
    git = lambda *a, cwd: subprocess.run(["git", "-C", cwd] + list(a), env=genv, capture_output=True, text=True).stdout.strip()
    repo = os.path.join(scratch, "repo")
    subprocess.run(["git", "init", "-q", "-b", "main", repo], env=genv, check=True)
    with open(os.path.join(repo, "README.md"), "w") as f:
        f.write("git roots\n")
    git("add", ".", cwd=repo)
    git("-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", "init", cwd=repo)
    git("config", "user.name", "Probe", cwd=repo)
    git("config", "user.email", "probe@example.invalid", cwd=repo)
    code = r"""
let out = {};
try { out.reg = await ws.git.registerRoot('sub'); } catch (e) { out.reg = String(e.message).split('\n')[0]; }
try { out.again = await ws.git.registerRoot('./sub/'); } catch (e) { out.again = String(e.message).split('\n')[0]; }
out.list = (await ws.git.listRoots()).map(r => r.path.split('/').pop());
try { out.bad = await ws.git.registerRoot('nope'); } catch (e) { out.bad = String(e.message).split('\n')[0].slice(0, 80); }
try { out.primary = await ws.git.registerRoot('.'); } catch (e) { out.primary = String(e.message).split('\n')[0].slice(0, 100); }
try { out.unreg = (await ws.git.unregisterRoot('sub')).ok; } catch (e) { out.unreg = String(e.message).split('\n')[0]; }
out.after = (await ws.git.listRoots()).length;
return 'R' + 'GR<' + JSON.stringify(out) + '>GR';
"""
    os.environ["MOCK_AGENT_BEHAVIOR"] = json.dumps({"response": "Hi there.", "rules": [{
        "ifPromptContains": "register-roots", "response": "done", "emitToolBlocks": True,
        "toolCalls": [{"name": "workspace_api", "arguments": {"summary": "roots", "code": code}}]}]})
    da, _, pa, sa = daemon(binary, scratch, "a", log)
    db, eb, pb, sb = daemon(binary, scratch, "b", log)
    try:
        b0 = lambda m, **p: res(Conn(sb).call(m, p))
        info = b0("remoteMachines.backendInfo")
        for name, sock, key in (("Machine A", sa, "A"),):
            m = lambda meth, **p: res(Conn(sock).call(meth, p))
            mint = m("executor.mint", backendId=info["backendId"], backendName="Backend B")
            ids[key] = mint["machine"]["daemonId"]
            b0("remoteMachines.add", machineId=ids[key], name=name, hosts=["127.0.0.1"], port=m("system.status")["port"],
               fingerprint=m("server.pairingInfo")["certFingerprint"], credentialId=mint["credentialId"], token=mint["token"])
        first = b0("workspace.create", title="Before", repositoryPath=repo)["workspace"]["id"]
        # A regular daemon: the agent registers a nested repository.
        local_ws = b0("workspace.create", title="Roots", repositoryPath=repo)["workspace"]
        wt = local_ws.get("worktreePath") or repo
        subprocess.run(["git", "init", "-q", os.path.join(wt, "sub")], env=genv, check=True)
        agent = b0("agent.create", workspaceId=local_ws["id"], provider="mock", name="Rooter", placement={"target": "local"})["agent"]["id"]
        sub_events = Conn(sb)
        sub_events.call("events.subscribe", {"eventTypes": ["agent:idle", "gitRoot:registered", "gitRoot:updated", "gitRoot:unregistered"]})
        sub_events.events(0.2)
        b0("agent.sendMessage", agentId=agent, workspaceId=local_ws["id"], content="please register-roots")
        evs = []
        deadline = time.time() + 90
        while time.time() < deadline:
            got = sub_events.events(0.5)
            evs.extend(e["event"]["type"] for e in got)
            if "agent:idle" in evs:
                break
        conv = json.dumps(b0("agent.getConversation", agentId=agent))
        import re
        m = re.findall(r"RGR<(.*?)>GR", conv)
        r = m[-1] if m else None
        for _ in range(3):
            try:
                r = json.loads(r)
                break
            except (TypeError, json.JSONDecodeError):
                r = json.loads('"' + r + '"') if isinstance(r, str) else r
        if isinstance(r, dict):
            for k in ("reg", "again"):
                if isinstance(r.get(k), dict):
                    r[k] = [r[k].get("source"), r[k]["path"].split("/")[-1], r[k].get("registeredByAgentIds") == [agent]]
        out["register"] = r
        out["events"] = [e for e in evs if e.startswith("gitRoot:")]
        b0("settings.update", changes=[{"path": "daemon.mode", "value": "orchestrator"}])
        stop(binary, db, pb)
        pb, sb = start(binary, db, eb, log)
        b = lambda m, **p: res(Conn(sb).call(m, p))
        raw = lambda m, **p: Conn(sb).call(m, p)
        created = b("workspace.create", title="Homed roots", repositoryPath=repo)["workspace"]
        ws = ids["WS"] = created["id"]
        ids["HOME"] = created["home"]["homeId"]
        deadline = time.time() + 60
        while time.time() < deadline:
            setup = (b("workspace.get", workspaceId=ws)["workspace"].get("home") or {}).get("setup") or {}
            if setup.get("state") not in (None, "pending", "running"):
                break
            time.sleep(0.3)
        wt = b("workspace.get", workspaceId=ws)["workspace"].get("worktreePath") or repo
        os.makedirs(os.path.join(wt, "sub"), exist_ok=True)
        subprocess.run(["git", "init", "-q", os.path.join(wt, "sub")], env=genv, check=True)
        outside = os.path.join(scratch, "outside")
        subprocess.run(["git", "init", "-q", outside], env=genv, check=True)
        con = sqlite3.connect(os.path.join(db, "intentd.db"), timeout=10)
        roots = {}
        for key, path in (("SUBROOT", os.path.realpath(os.path.join(wt, "sub"))), ("OUTROOT", os.path.realpath(outside))):
            rid = str(uuid.uuid4())
            ids[key] = rid
            roots[key] = rid
            con.execute("INSERT INTO workspace_git_root (id, workspace_id, path, source, registered_by_agent_ids, created_at, updated_at) VALUES (?, ?, ?, 'agent', '[]', ?, ?)",
                        (rid, ws, path, "2026-01-01T00:00:00Z", "2026-01-01T00:00:00Z"))
        con.commit()
        con.close()
        err = lambda r: [(r.get("error") or {}).get("data", {}).get("code") if isinstance((r.get("error") or {}).get("data"), dict) else None,
                         (r.get("error") or {}).get("message", "")[:60]]
        out["missing"] = err(raw("git.status", workspaceId=ws, gitRootId=roots["SUBROOT"]))
        out["outside"] = err(raw("git.status", workspaceId=ws, gitRootId=roots["OUTROOT"]))
        b("host.exec", workspaceId=ws, command="sh", args=["-c", "git init -q sub && echo hi > sub/f.txt"])
        st = raw("git.status", workspaceId=ws, gitRootId=roots["SUBROOT"], gitRootPath="../..")
        out["inRoot"] = ["f.txt" in json.dumps(st.get("result")), "README.md" not in json.dumps(st.get("result")), (st.get("error") or {}).get("message")]
        home_dir = [os.path.join(dp, d) for dp, dn, _ in os.walk(os.path.join(da, "executor")) for d in dn if d == ids["HOME"]]
        out["onMachine"] = bool(home_dir) and os.path.isfile(os.path.join(home_dir[0], "checkout", "sub", "f.txt")) and not os.path.exists(os.path.join(wt, "sub", "f.txt"))
    finally:
        stop(binary, da, pa)
        stop(binary, db, pb)
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()

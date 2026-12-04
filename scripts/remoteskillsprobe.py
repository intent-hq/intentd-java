#!/usr/bin/env python3
"""Skills of a remote agent (node-link.md "Skills on the machine (nodeProtocol 12)"; agent-aux.md "Skills of a remote
agent"): machine A and backend B each have a user skill, the repository a project skill. Before the agent's first
start, skill.list with its agentId merges A's user skills (asked over the link) under the project skills; after its
provider starts, the machine's reported catalog (paths on A) with a skills:changed naming the agent, and the catalog
rides the first prompt on A. A local agent's agentId lists the workspace's skills in the envelope; an unknown agent
is refused. Args: binary, scratch dir."""
import json
import os
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import daemon, res  # noqa: E402
from workersrestartprobe import stop  # noqa: E402


def skill(root, name):
    d = os.path.join(root, name)
    os.makedirs(d, exist_ok=True)
    with open(os.path.join(d, "SKILL.md"), "w") as f:
        f.write("---\nname: %s\ndescription: The %s skill.\n---\nDo the %s thing.\n" % (name, name, name))


def rows(listing):
    if not isinstance(listing, dict):
        return listing
    return [[s["name"], s["scope"]] for s in listing.get("skills", [])] + [k for k in ("stale", "unavailable") if k in listing]


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    log = open(os.path.join(scratch, "daemons.log"), "w")
    rpc_log = os.path.join(scratch, "mock-rpc.jsonl")
    os.environ["INTENTD_MCP_BRIDGE_EXE"] = binary
    os.environ["MOCK_AGENT_RPC_LOG"] = rpc_log
    os.environ.pop("CLAUDE_CONFIG_DIR", None)
    os.environ.pop("INTENTD_USER_SPECIALISTS_DIR", None)
    out = {}
    genv = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}
    repo = os.path.join(scratch, "repo")
    subprocess.run(["git", "init", "-q", "-b", "main", repo], env=genv, check=True)
    skill(os.path.join(repo, ".claude", "skills"), "proj-skill")
    subprocess.run(["git", "-C", repo, "add", "."], env=genv, check=True)
    subprocess.run(["git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", "init"], env=genv, check=True)
    for name in ("a", "b"):
        skill(os.path.join(scratch, name, "home", ".claude", "skills"), "machine-skill" if name == "a" else "backend-skill")
    da, _, pa, sa = daemon(binary, scratch, "a", log)
    db, _, pb, sb = daemon(binary, scratch, "b", log)
    try:
        a = lambda m, **p: res(Conn(sa).call(m, p))
        b = lambda m, **p: res(Conn(sb).call(m, p))
        out["flag"] = Conn(sb).call("client.hello", {})["result"]["server"]["capabilities"].get("remoteAgentSkills")
        info = b("remoteMachines.backendInfo")
        mint = a("executor.mint", backendId=info["backendId"], backendName="Backend B")
        b("remoteMachines.add", machineId=mint["machine"]["daemonId"], name="Machine A", hosts=["127.0.0.1"], port=a("system.status")["port"],
          fingerprint=a("server.pairingInfo")["certFingerprint"], credentialId=mint["credentialId"], token=mint["token"])
        ws = b("workspace.create", title="Skilled", repositoryPath=repo)["workspace"]["id"]
        far = b("agent.create", workspaceId=ws, provider="mock", name="Far", placement={"target": "remote"})["agent"]["id"]
        near = b("agent.create", workspaceId=ws, provider="mock", name="Near")["agent"]["id"]
        out["beforeStart"] = rows(b("skill.list", workspaceId=ws, agentId=far))
        sub = Conn(sb)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle", "skills:changed"]})
        sub.events(0.2)
        b("agent.sendMessage", agentId=far, workspaceId=ws, content="hello there")
        seen = []
        deadline = time.time() + 90
        while time.time() < deadline and not any(e["type"] == "agent:idle" for e in seen):
            seen += [e["event"] for e in sub.events(0.5)]
        out["changed"] = [e["data"].get("agentId") == far for e in seen if e["type"] == "skills:changed"]
        after = b("skill.list", workspaceId=ws, agentId=far)
        out["afterStart"] = rows(after)
        out["machinePaths"] = all(s["location"].startswith(os.path.join(scratch, "a")) for s in after.get("skills", []))
        prompts = [json.loads(l) for l in open(rpc_log) if '"session/prompt"' in l]
        text = json.dumps(prompts[0]["params"]["prompt"]) if prompts else ""
        out["catalog"] = ["machine-skill" in text, "proj-skill" in text, "backend-skill" in text]
        out["local"] = rows(b("skill.list", workspaceId=ws, agentId=near))
        out["unknown"] = b("skill.list", workspaceId=ws, agentId="agent-nope")
    finally:
        stop(binary, da, pa)
        stop(binary, db, pb)
    print(json.dumps(out))


if __name__ == "__main__":
    main()

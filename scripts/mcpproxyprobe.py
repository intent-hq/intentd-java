#!/usr/bin/env python3
"""User MCP servers of a remote agent (node-link.md "User MCP servers (nodeProtocol 11)"): backend B sends the
servers a local agent would get, less one disabled for the workspace, as mcpProxies; machine A adds one stdio
server per proxy to the provider's session/new. The probe starts that entry as the provider would, speaks MCP to it,
and its tools/list and tools/call run in B's hub (the fake stdio server of mcptoolsprobe); an unknown server id is
refused. Args: binary, scratch dir."""
import json
import os
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import daemon, res  # noqa: E402
from workersrestartprobe import stop  # noqa: E402


def mcp_session(entry):
    env = {"PATH": "/usr/bin:/bin"}
    for e in entry.get("env", []):
        env[e["name"]] = e["value"]
    proc = subprocess.Popen([entry["command"]] + entry.get("args", []), stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                            stderr=subprocess.DEVNULL, env=env, text=True)
    out = []
    for i, (method, params) in enumerate([("initialize", {"protocolVersion": "2025-06-18", "capabilities": {}}),
                                          ("tools/list", {}),
                                          ("tools/call", {"name": "echo", "arguments": {"text": "far"}}),
                                          ("resources/list", {})], start=1):
        proc.stdin.write(json.dumps({"jsonrpc": "2.0", "id": i, "method": method, "params": params}) + "\n")
        proc.stdin.flush()
        if i == 1:
            proc.stdin.write(json.dumps({"jsonrpc": "2.0", "method": "notifications/initialized"}) + "\n")
            proc.stdin.flush()
        line = proc.stdout.readline()
        out.append(json.loads(line) if line else None)
    proc.kill()
    return out


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    log = open(os.path.join(scratch, "daemons.log"), "w")
    rpc_log = os.path.join(scratch, "mock-rpc.jsonl")
    os.environ["INTENTD_MCP_BRIDGE_EXE"] = binary
    os.environ["MOCK_AGENT_RPC_LOG"] = rpc_log
    out = {}
    genv = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}
    repo = os.path.join(scratch, "repo")
    subprocess.run(["git", "init", "-q", "-b", "main", repo], env=genv, check=True)
    open(os.path.join(repo, "README.md"), "w").write("mcp\n")
    subprocess.run(["git", "-C", repo, "add", "."], env=genv, check=True)
    subprocess.run(["git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", "init"], env=genv, check=True)
    da, _, pa, sa = daemon(binary, scratch, "a", log)
    db, _, pb, sb = daemon(binary, scratch, "b", log)
    try:
        a = lambda m, **p: res(Conn(sa).call(m, p))
        b = lambda m, **p: res(Conn(sb).call(m, p))
        server = os.path.join(os.path.dirname(os.path.abspath(__file__)), "mcptoolsprobe.py")
        for sid in ("fake", "hidden"):
            b("mcp.servers.create", config={"id": sid, "name": sid.capitalize(), "transport": "stdio", "command": sys.executable,
                                            "args": ["-I", server, "--stdio-server"], "env": {"TOKEN": "s3cret"}, "enabled": True})
            b("mcp.servers.restart", serverId=sid)
        info = b("remoteMachines.backendInfo")
        mint = a("executor.mint", backendId=info["backendId"], backendName="Backend B")
        b("remoteMachines.add", machineId=mint["machine"]["daemonId"], name="Machine A", hosts=["127.0.0.1"], port=a("system.status")["port"],
          fingerprint=a("server.pairingInfo")["certFingerprint"], credentialId=mint["credentialId"], token=mint["token"])
        ws = b("workspace.create", title="Proxied", repositoryPath=repo)["workspace"]["id"]
        b("mcp.servers.toggle", serverId="hidden", enabled=False, workspaceId=ws)
        agent = b("agent.create", workspaceId=ws, provider="mock", name="Far", placement={"target": "remote"})["agent"]["id"]
        sub = Conn(sb)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
        sub.events(0.2)
        b("agent.sendMessage", agentId=agent, workspaceId=ws, content="hello there")
        deadline = time.time() + 90
        while time.time() < deadline:
            if any(e["event"]["type"] == "agent:idle" for e in sub.events(0.5)):
                break
        servers = []
        for line in open(rpc_log):
            rec = json.loads(line)
            if rec.get("method") == "session/new":
                servers = (rec.get("params") or {}).get("mcpServers") or []
        out["sessionServers"] = sorted(s["name"] for s in servers)
        out["noSecrets"] = "s3cret" not in json.dumps(servers)
        proxy = next((s for s in servers if s["name"] == "Fake"), None)
        replies = mcp_session(proxy) if proxy else []
        out["initialize"] = [replies[0]["result"]["capabilities"], replies[0]["result"]["serverInfo"]["name"]] if replies else None
        out["tools"] = [t["name"] for t in replies[1]["result"]["tools"]] if len(replies) > 1 and "result" in replies[1] else replies[1:2]
        out["call"] = replies[2].get("result") if len(replies) > 2 else None
        out["other"] = replies[3].get("error", {}).get("code") if len(replies) > 3 and replies[3] else None
    finally:
        stop(binary, da, pa)
        stop(binary, db, pb)
    print(json.dumps(out))


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""Link traffic capture (nodes.md "Link traffic capture"; node-link.md "Traffic capture") between two daemons on
loopback: backend B and machine A both record the /node/link frames of a remote agent's turn, in both directions,
with secrets masked (a forwarded call's authToken and a certificate), batches published as
remoteLinkTraffic:records, snapshot paging, a payload-free restart that keeps counting, and stop clearing it.
Args: binary, scratch dir."""
import json
import os
import re
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import daemon, res  # noqa: E402
from workersrestartprobe import stop  # noqa: E402

CODE = r"""
try { await ws.note.saveAsset({ data: 'aGk=', mimeType: 'text/plain', authToken: 'hunter2' }); } catch (e) {}
await ws.note.create('Cert', '-----BEGIN CERTIFICATE-----\nabc');
return 'ok';
"""


def wait_idle(sub, seconds):
    deadline = time.time() + seconds
    while time.time() < deadline:
        if any(e["event"]["type"] == "agent:idle" for e in sub.events(0.5)):
            return True
    return False


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    log = open(os.path.join(scratch, "daemons.log"), "w")
    os.environ["INTENTD_MCP_BRIDGE_EXE"] = binary
    os.environ["MOCK_AGENT_BEHAVIOR"] = json.dumps({"response": "Hi there.", "rules": [{
        "ifPromptContains": "traffic-remote", "response": "traffic done",
        "toolCalls": [{"name": "workspace_api", "arguments": {"summary": "traffic", "code": CODE}}]}]})
    out = {}
    ids = {}
    genv = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}
    repo = os.path.join(scratch, "repo")
    subprocess.run(["git", "init", "-q", "-b", "main", repo], env=genv, check=True)
    with open(os.path.join(repo, "README.md"), "w") as f:
        f.write("traffic\n")
    subprocess.run(["git", "-C", repo, "add", "."], env=genv, check=True)
    subprocess.run(["git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", "init"], env=genv, check=True)
    da, _, pa, sa = daemon(binary, scratch, "a", log)
    db, _, pb, sb = daemon(binary, scratch, "b", log)
    try:
        a = lambda m, **p: res(Conn(sa).call(m, p))
        b = lambda m, **p: res(Conn(sb).call(m, p))
        out["flag"] = Conn(sb).call("client.hello", {})["result"]["server"]["capabilities"].get("remoteLinkTraffic")
        info = b("remoteMachines.backendInfo")
        ids["BACKEND"] = info["backendId"]
        mint = a("executor.mint", backendId=info["backendId"], backendName="Backend B")
        ids["MACHINE"] = mint["machine"]["daemonId"]
        b("remoteMachines.add", machineId=ids["MACHINE"], name="Machine A", hosts=["127.0.0.1"], port=a("system.status")["port"],
          fingerprint=a("server.pairingInfo")["certFingerprint"], credentialId=mint["credentialId"], token=mint["token"])
        ws = ids["WS"] = b("workspace.create", title="Traffic", repositoryPath=repo)["workspace"]["id"]
        rec = Conn(sb)
        rec.call("events.subscribe", {"eventTypes": ["remoteLinkTraffic:records"]})
        rec.events(0.2)
        off = b("remoteLinkTraffic.snapshot")
        out["off"] = [off["capture"], off["records"]]
        out["startErrors"] = [b("remoteLinkTraffic.start", payloads="yes"), b("remoteLinkTraffic.snapshot", limit=0),
                              b("remoteLinkTraffic.snapshot", afterSeq=-1), b("remoteLinkTraffic.snapshot", limit=2001)]
        started = b("remoteLinkTraffic.start")["capture"]
        out["started"] = [started["active"], "startedAt" in started, started["payloads"], started["nextSeq"], started["retained"],
                          started["maxRecords"], started["maxPayloadBytes"]]
        first = rec.events(0.5)
        out["startEvent"] = [[e["event"]["data"]["records"], e["event"]["data"]["capture"]["active"]] for e in first]
        a("remoteLinkTraffic.start")
        created = b("agent.create", workspaceId=ws, provider="mock", name="Far", placement={"target": "remote"})
        agent = ids["AGENT"] = created["agent"]["id"]
        sub = Conn(sb)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
        sub.events(0.2)
        b("agent.sendMessage", agentId=agent, workspaceId=ws, content="traffic-remote now")
        out["idle"] = wait_idle(sub, 120)
        time.sleep(0.8)
        snap = b("remoteLinkTraffic.snapshot")
        records = snap["records"]
        batches = rec.events(0.5)
        out["events"] = [len(batches) > 0, sum(len(e["event"]["data"]["records"]) for e in batches) == len(records)]
        out["backendRecords"] = [
            sorted({(r["direction"], r["frameType"]) for r in records}),
            sorted({json.dumps(r["peer"], sort_keys=True) for r in records}),
            [r["seq"] for r in records] == list(range(1, len(records) + 1)),
            all("payload" in r and r["bytes"] > 0 and r["at"].endswith("Z") for r in records),
        ]
        out["summaries"] = sorted({re.sub(r"turn [0-9a-f-]{36}", "turn TURN", r["summary"].replace(agent, "AGENT")) for r in records
                                   if r["frameType"] in ("hello", "launch", "prompt", "request", "response", "ack")
                                   and not r["summary"].startswith("ack")})
        reqs = [r for r in records if r["frameType"] == "request"]
        out["masked"] = [[r["payload"]["params"]["method"], r["payload"]["params"]["args"]] for r in reqs
                         if r["payload"]["params"]["method"] in ("note.saveAsset", "note.create")]
        out["requestIds"] = all(r.get("requestId") and r.get("agentId") == agent for r in reqs)
        msnap = a("remoteLinkTraffic.snapshot")["records"]
        out["machineRecords"] = [sorted({json.dumps(r["peer"], sort_keys=True) for r in msnap}),
                                 sorted({(r["direction"], r["frameType"]) for r in msnap if r["frameType"] in ("hello", "welcome", "launch", "request", "response")})]
        last = snap["capture"]["nextSeq"] - 1
        page = b("remoteLinkTraffic.snapshot", afterSeq=last - 2)
        out["paging"] = [[r["seq"] - last for r in page["records"]], len(b("remoteLinkTraffic.snapshot", limit=3)["records"])]
        again = b("remoteLinkTraffic.start", payloads=False)["capture"]
        out["restart"] = [again["payloads"], again["retained"] == snap["capture"]["retained"], again["nextSeq"] == snap["capture"]["nextSeq"],
                          again["startedAt"] == snap["capture"]["startedAt"]]
        b("agent.sendMessage", agentId=agent, workspaceId=ws, content="plain hello")
        wait_idle(sub, 60)
        time.sleep(0.8)
        later = b("remoteLinkTraffic.snapshot", afterSeq=last)["records"]
        out["light"] = [len(later) > 0, any("payload" in r for r in later), sorted({r["frameType"] for r in later if r["frameType"] in ("prompt", "journal")})]
        rec.events(0.3)
        stopped = b("remoteLinkTraffic.stop")["capture"]
        out["stopped"] = [stopped["active"], stopped["retained"], stopped["nextSeq"], stopped["payloads"], "startedAt" in stopped,
                          [[e["event"]["data"]["records"], e["event"]["data"]["capture"]["active"]] for e in rec.events(0.5)],
                          b("remoteLinkTraffic.snapshot")["records"], b("remoteLinkTraffic.stop")["capture"]["active"]]
        a("remoteLinkTraffic.stop")
    finally:
        stop(binary, da, pa)
        stop(binary, db, pb)
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()

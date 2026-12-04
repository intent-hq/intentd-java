#!/usr/bin/env python3
"""The ordered machine list and strategy (nodes.md "Ordered machine list", "Machine strategy", "Placement walks
the list") between two daemons on loopback: backend B lists "This computer" and machine A, saves a new order and
strategy (with order-stale and parameter errors), announces each list change as remoteMachine:changed, and an
agent.create without a machine walks the list: the first row that can run the agent takes it.
Args: binary, scratch dir."""
import json
import os
import subprocess
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import daemon, res  # noqa: E402
from workersrestartprobe import stop  # noqa: E402


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    log = open(os.path.join(scratch, "daemons.log"), "w")
    os.environ["INTENTD_MCP_BRIDGE_EXE"] = binary
    out = {}
    ids = {}
    genv = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}
    repo = os.path.join(scratch, "repo")
    subprocess.run(["git", "init", "-q", "-b", "main", repo], env=genv, check=True)
    with open(os.path.join(repo, "README.md"), "w") as f:
        f.write("order\n")
    subprocess.run(["git", "-C", repo, "add", "."], env=genv, check=True)
    subprocess.run(["git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", "init"], env=genv, check=True)
    da, _, pa, sa = daemon(binary, scratch, "a", log)
    db, _, pb, sb = daemon(binary, scratch, "b", log)
    try:
        a = lambda m, **p: res(Conn(sa).call(m, p))
        b = lambda m, **p: res(Conn(sb).call(m, p))
        hello = Conn(sb).call("client.hello", {})["result"]["server"]["capabilities"]
        out["flags"] = [hello.get(k) for k in ("remoteMachines", "machineOrder", "machineStrategy", "remoteMachineModels")]
        ids["HOST"] = b("remoteMachines.backendInfo")["backendName"]
        out["empty"] = b("remoteMachines.order")
        info = b("remoteMachines.backendInfo")
        mint = a("executor.mint", backendId=info["backendId"], backendName="Backend B")
        ids["MACHINE"] = mint["machine"]["daemonId"]
        sub = Conn(sb)
        sub.call("events.subscribe", {"eventTypes": ["remoteMachine:changed"]})
        sub.events(0.3)
        b("remoteMachines.add", machineId=ids["MACHINE"], name="Machine A", hosts=["127.0.0.1"], port=a("system.status")["port"],
          fingerprint=a("server.pairingInfo")["certFingerprint"], credentialId=mint["credentialId"], token=mint["token"])
        out["addEvents"] = [sorted(e["event"]["data"]) for e in sub.events(0.5)]
        out["afterAdd"] = b("remoteMachines.order")
        local, machine = {"kind": "local"}, {"kind": "machine", "nodeId": ids["MACHINE"]}
        out["setOrderErrors"] = [b("remoteMachines.setOrder"), b("remoteMachines.setOrder", order={"kind": "local"}),
                                 b("remoteMachines.setOrder", order=[{"kind": "moon"}]),
                                 b("remoteMachines.setOrder", order=[local, {"kind": "machine"}]),
                                 b("remoteMachines.setOrder", order=[local]),
                                 b("remoteMachines.setOrder", order=[local, local]),
                                 b("remoteMachines.setOrder", order=[local, {"kind": "machine", "nodeId": "gone"}])]
        out["setOrder"] = b("remoteMachines.setOrder", order=[machine, local])
        out["orderEvent"] = [e["event"]["data"] for e in sub.events(0.5)]
        out["strategyErrors"] = [b("remoteMachines.setStrategy"), b("remoteMachines.setStrategy", strategy="random"),
                                 b("remoteMachines.setStrategy", strategy=1)]
        out["setStrategy"] = b("remoteMachines.setStrategy", strategy="leastBusy")
        out["strategyEvent"] = [e["event"]["data"] for e in sub.events(0.5)]
        b("remoteMachines.setStrategy", strategy="order")
        sub.events(0.3)
        ws = ids["WS"] = b("workspace.create", title="Ordered", repositoryPath=repo)["workspace"]["id"]
        plain = ids["PLAIN"] = b("workspace.create", title="Plain")["workspace"]["id"]
        first = b("agent.create", workspaceId=ws, provider="mock", name="Walker")
        noRepo = b("agent.create", workspaceId=plain, provider="mock", name="Stay")
        out["walk"] = [first["agent"].get("nodeId", "local"), "notice" in first, noRepo["agent"].get("nodeId", "local")]
        out["explicitLocal"] = b("agent.create", workspaceId=ws, provider="mock", placement={"target": "local"})["agent"].get("nodeId", "local")
        out["openRemote"] = b("agent.create", workspaceId=ws, provider="mock", placement={"target": "remote", "os": "plan9"})
        b("remoteMachines.setOrder", order=[local, machine])
        out["backToLocal"] = b("agent.create", workspaceId=ws, provider="mock")["agent"].get("nodeId", "local")
        out["remoteStill"] = b("agent.create", workspaceId=ws, provider="mock", placement={"target": "remote"})["agent"].get("nodeId", "local")
        b("remoteMachines.setOrder", order=[machine, local])
        models = b("remoteMachines.models")
        out["models"] = [[[m.get(k) for k in ("nodeId", "kind", "rank", "name", "state", "runningAgents")] + [sorted(m["platform"]),
                          "load" in m, len(m["providers"]) > 0, "hosts" in m or "fingerprint" in m] for m in models["machines"]],
                         sorted(models["local"])]
        out["modelErrors"] = [b("remoteMachines.models", nodeId="nope"), b("remoteMachines.models", nodeId=""),
                              b("remoteMachines.models", provider=7),
                              [m["nodeId"] for m in b("remoteMachines.models", nodeId=ids["MACHINE"])["machines"]],
                              [[p["id"] for p in m["providers"]] for m in b("remoteMachines.models", provider="codex")["machines"]],
                              b("remoteMachines.models", model="no-such-model")["machines"]]
        b("remoteMachines.setOrder", order=[local, machine])
        sub.events(0.5)
        b("remoteMachines.remove", machineId=ids["MACHINE"])
        out["removeEvents"] = [e["event"]["data"] for e in sub.events(0.5)]
        out["afterRemove"] = b("remoteMachines.order")
    finally:
        stop(binary, da, pa)
        stop(binary, db, pb)
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(json.dumps(v)[1:-1], k)
    print(text)


if __name__ == "__main__":
    main()

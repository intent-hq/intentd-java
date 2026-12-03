#!/usr/bin/env python3
"""models.list over the Unix socket, with fake Cursor and Antigravity adapters.
Args: sock (in the data dir), scratch dir. Prints one JSON line."""
import json
import os
import sqlite3
import stat
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402

FAKE_ACP = r'''#!/usr/bin/env python3
import json, os, sys
d = os.path.dirname(os.path.abspath(__file__))
def mode():
    try:
        return open(os.path.join(d, "mode")).read().strip()
    except OSError:
        return "ok"
with open(os.path.join(d, "calls"), "a") as f:
    f.write(" ".join(sys.argv[1:2]) + "\n")
if sys.argv[1:2] == ["--version"]:
    print("agy 1.6.0")
    sys.exit(0)
m = mode()
if m == "crash":
    sys.stderr.write("boom: adapter failed\n")
    sys.stderr.flush()
    sys.exit(3)
def send(o):
    sys.stdout.write(json.dumps(o) + "\n")
    sys.stdout.flush()
for line in sys.stdin:
    msg = json.loads(line)
    mid, meth = msg.get("id"), msg.get("method")
    if meth == "initialize":
        send({"jsonrpc": "2.0", "id": mid, "result": {"protocolVersion": 1}})
    elif m == "auth":
        send({"jsonrpc": "2.0", "id": mid, "error": {"code": -32000, "message": "Authentication required"}})
    elif m == "hang":
        pass
    elif meth == "cursor/list_available_models":
        send({"jsonrpc": "2.0", "id": mid, "result": {"models": [
            {"value": "default", "name": "Auto"},
            {"value": "gpt-5", "name": "GPT​-5 "},
            {"value": "  ", "name": "blank"}]}})
    elif meth == "session/new":
        if m == "notify":
            send({"jsonrpc": "2.0", "method": "session/update", "params": {"configOptions": [
                {"id": "model", "type": "select", "currentValue": "late-model",
                 "options": [{"value": "late-model", "name": "Late Model"}]}]}})
            send({"jsonrpc": "2.0", "id": mid, "result": {"sessionId": "s1"}})
        else:
            send({"jsonrpc": "2.0", "id": mid, "result": {"sessionId": "s1", "configOptions": [
                {"id": "model", "type": "select", "currentValue": "gemini-3-pro", "options": [
                    {"value": "gemini-3-pro", "name": "Gemini 3 Pro"},
                    {"value": "gemini-3-flash", "name": "Gemini 3 Flash"}]},
                {"id": "thought_level", "type": "select", "currentValue": "high", "options": [
                    {"value": "low", "name": "Low"}, {"value": "high", "name": "High"}]}]}})
'''


def fake(dirpath, name):
    os.makedirs(dirpath, exist_ok=True)
    p = os.path.join(dirpath, name)
    open(p, "w").write(FAKE_ACP)
    os.chmod(p, os.stat(p).st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    return p


def main():
    sock, scratch = sys.argv[1], sys.argv[2]
    data = os.path.dirname(os.path.abspath(sock))
    c = Conn(sock)
    err = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]
    call = lambda m, **p: err(c.call(m, p))
    cdir, adir = scratch + "/cursor", scratch + "/agy"
    cursor = fake(cdir, "cursor-agent")
    agy = fake(adir, "agy")
    calls = lambda d: len(open(d + "/calls").read().splitlines()) if os.path.exists(d + "/calls") else 0
    setmode = lambda d, m: open(d + "/mode", "w").write(m)
    call("settings.update", changes=[{"path": "providers.paths", "value": {"cursor": cursor, "antigravity": agy}}])
    out = {}
    out["legacy"] = call("models.list")
    out["blankProvider"] = call("models.list", providerId="  ")
    out["unknown"] = call("models.list", providerId="nope")
    out["cortex"] = call("models.list", providerId="cortex")
    out["droid"] = call("models.list", providerId="droid")
    first = call("models.list", providerId="cursor")
    n1 = calls(cdir)
    second = call("models.list", providerId="cursor")
    n2 = calls(cdir)
    forced = call("models.list", providerId="cursor", forceRefresh=True)
    n3 = calls(cdir)
    out["cursor"] = {"first": first, "cachedEqual": second == first, "probesAfterHit": n2 - n1,
                     "forcedEqual": forced == first, "probesAfterForce": n3 - n2}
    setmode(cdir, "auth")
    authed = call("models.list", providerId="cursor", forceRefresh=True)
    n4 = calls(cdir)
    again = call("models.list", providerId="cursor")
    out["cursorAuthFailure"] = {"forced": authed, "probes": n4 - n3, "nextRead": again, "probesAfterRead": calls(cdir) - n4}
    cache = json.load(open(os.path.join(data, "models-cache.json")))
    out["persisted"] = {"version": cache["version"], "providers": sorted(cache["entries"]),
                        "keyPrefix": cache["entries"]["cursor"]["versionKey"].split(":")[0],
                        "rows": len(cache["entries"]["cursor"]["models"])}
    out["antigravity"] = call("models.list", providerId="antigravity")
    out["agyCalls"] = open(adir + "/calls").read().splitlines()
    out["getModels"] = call("agent.getModels")
    ws = call("workspace.create", title="Models")["workspace"]["id"]
    agent = call("agent.create", workspaceId=ws, provider="mock")["agent"]["id"]
    sub = Conn(sock)
    sub.call("events.subscribe", {"eventTypes": ["agent:updated"]})
    sub.events(0.3)
    sm = lambda **p: call("agent.setModel", **p)

    def session():
        s = call("agent.getSession", agentId=agent)["session"]
        db = sqlite3.connect(os.path.join(data, "intentd.db"))
        raw = db.execute("SELECT metadata FROM agent_session WHERE id = ?", (agent,)).fetchone()[0]
        db.close()
        meta = json.loads(raw) if raw else {}
        return {"model": s.get("model"), "provider": s.get("provider"),
                "manualChoiceIsUuid": len(meta.get("manualChoice", "")) == 36}
    out["setModel"] = {
        "plain": sm(agentId=agent, workspaceId=ws, modelId="fast-1"),
        "afterPlain": session(),
        "events": [[e["event"]["type"], e["event"]["data"]] for e in sub.events(0.4)],
        "providerNotString": sm(agentId=agent, workspaceId=ws, modelId="m", providerId=5),
        "noModel": sm(agentId=agent, workspaceId=ws),
        "noWorkspace": sm(agentId=agent, modelId="m"),
        "unknownAgent": sm(agentId="agent-nope", workspaceId=ws, modelId="m"),
        "unknownProvider": sm(agentId=agent, workspaceId=ws, modelId="m", providerId="nope"),
        "ownedElsewhere": sm(agentId=agent, workspaceId=ws, modelId="gpt-5", providerId="antigravity"),
        "gated": sm(agentId=agent, workspaceId=ws, modelId="m", providerId="cortex"),
        "crossProvider": sm(agentId=agent, workspaceId=ws, modelId="gemini-3-pro", providerId=" antigravity "),
        "afterCross": session(),
        "defaultSentinel": sm(agentId=agent, workspaceId=ws, modelId="default", providerId="cursor"),
    }
    # A changed executable is a new cache key: a fresh probe that fails with the process exit.
    cdir2 = scratch + "/cursor2"
    cursor2 = fake(cdir2, "cursor-agent")
    setmode(cdir2, "crash")
    call("settings.update", changes=[{"path": "providers.paths", "value": {"cursor": cursor2, "antigravity": agy}}])
    out["cursorCrash"] = call("models.list", providerId="cursor")
    setmode(cdir2, "notify")
    out["cursorNegativeWindow"] = {"read": call("models.list", providerId="cursor"), "probes": calls(cdir2)}
    adir2 = scratch + "/agy2"
    agy2 = fake(adir2, "agy")
    setmode(adir2, "notify")
    call("settings.update", changes=[{"path": "providers.paths", "value": {"cursor": cursor2, "antigravity": agy2}}])
    out["antigravityNotification"] = call("models.list", providerId="antigravity")
    call("settings.update", changes=[{"path": "providers.paths", "value": {}}])
    print(json.dumps(out).replace(scratch, "<s>").replace(ws, "<ws>").replace(agent, "<agent>"))


if __name__ == "__main__":
    main()

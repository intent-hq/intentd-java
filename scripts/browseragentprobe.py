#!/usr/bin/env python3
"""ws.browser.* from an agent (§5.9, bindings/browser.rs): a second daemon whose mock agent runs
one workspace_api script against a hello'd browser host. exec dispatches to the workspace's
driving client with the agent's id; listTabs is answered from the registry; named tabs are
checked; a confirmed claimTab re-homes the tab with the agent as owner; clients() reports the
routes; docs() returns a topic; the binding's argument errors. Args: daemon binary, scratch dir."""
import json
import os
import shutil
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from browserprobe import Host  # noqa: E402
from eventprobe import Conn  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402

CODE = r"""
const out = {};
const t = async (k, f) => { try { out[k] = await f(); } catch (e) { out[k] = 'ERR ' + String(e && e.message || e).split('\n')[0]; } };
await t('exec', () => ws.browser.exec([{ action: 'snapshot' }]));
await t('two', () => ws.browser.exec([{ action: 'a' }, { action: 'b' }], 'tab-a'));
await t('empty', () => ws.browser.exec([]));
await t('noActions', () => ws.browser.exec());
await t('unknownTab', () => ws.browser.exec([{ action: 'click', tabId: 'nope' }]));
await t('list', () => ws.browser.listTabs());
await t('listMine', () => ws.browser.listTabs('mine'));
await t('listBad', () => ws.browser.listTabs('x'));
await t('listType', () => ws.browser.listTabs(5));
await t('mixed', () => ws.browser.exec([{ action: 'listTabs' }, { action: 'snapshot' }]));
await t('listScope', () => ws.browser.exec([{ action: 'listTabs', scope: 3 }]));
await t('fail', () => ws.browser.exec([{ action: 'fail' }]));
await t('claim', () => ws.browser.exec([{ action: 'claimTab', tabId: 'tab-a' }]));
await t('listAfter', () => ws.browser.listTabs('mine'));
await t('clients', () => ws.browser.clients());
await t('docs', async () => (await ws.browser.docs('overview')).slice(0, 40));
await t('docsBad', () => ws.browser.docs('nope'));
await t('docsNone', () => ws.browser.docs());
await ws.note.create('browser agent', JSON.stringify(out), []);
return 'saved';
"""


class ClaimHost(Host):
    """Answers claimTab with the claimed tab id, as the desktop app does."""

    def _answer(self, frame):
        params = frame.get("params", {})
        actions = params.get("actions", [])
        if any(a.get("action") == "claimTab" for a in actions):
            self.requests.append([frame["method"], True, params])
            results = [{"action": a.get("action"), "success": True, "result": {"tabId": a.get("tabId")}}
                       for a in actions]
            reply = {"jsonrpc": "2.0", "id": frame["id"], "result": {"success": True, "results": results}}
            self.sock.sendall(json.dumps(reply).encode() + b"\n")
            return
        super()._answer(frame)


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    d2 = os.path.join(scratch, "d2")
    os.makedirs(os.path.join(d2, "home"), exist_ok=True)
    bindir = os.path.join(scratch, "bin")
    os.makedirs(bindir, exist_ok=True)
    shim = os.path.join(bindir, "node")
    with open(shim, "w") as fh:
        fh.write("#!/bin/sh\nexec '" + shutil.which("node") + "' \"$@\"\n")
    os.chmod(shim, 0o755)
    behavior = {"response": "ok", "rules": [{"ifPromptContains": "BROWSER-AGENT", "response": "done",
                                             "emitToolBlocks": True,
                                             "toolCalls": [{"name": "workspace_api",
                                                            "arguments": {"summary": "browser", "code": CODE}}]}]}
    env = dict(os.environ)
    env.update({"PATH": bindir + ":/usr/bin:/bin", "HOME": os.path.join(d2, "home"),
                "INTENTD_WORKSPACES_DIR": os.path.join(d2, "workspaces"), "MOCK_AGENT_BEHAVIOR": json.dumps(behavior)})
    for k in ("INTENTD_TCP_PORT", "MOCK_AGENT_SESSION_MCP"):
        env.pop(k, None)
    log = open(os.path.join(scratch, "d2.log"), "w")
    proc, sock = start(binary, d2, env, log)
    out = {}
    try:
        c = Conn(sock)
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle", "browser:*"]})
        call = lambda m, **p: c.call(m, p).get("result")
        ws = call("workspace.create", title="Browser agent")["workspace"]["id"]
        host = ClaimHost(sock, {"clientId": "brw-agent-host", "name": "Agent Host",
                                "capabilities": {"browserExec": True}})
        other = ClaimHost(sock, {"clientId": "brw-agent-other", "name": "Other Host",
                                 "capabilities": {"browserExec": True}})
        other.call("browser.upsertTab", {"workspaceId": ws, "tab": {"tabId": "tab-a", "url": "https://a.example/"}})
        agent = call("agent.create", workspaceId=ws, provider="mock", name="Browser Agent")["agent"]["id"]
        call("agent.sendMessage", agentId=agent, workspaceId=ws, content="BROWSER-AGENT now")
        deadline = time.time() + 60
        events = []
        while time.time() < deadline:
            got = sub.events(0.5)
            events += [e["event"] for e in got]
            if any(e["type"] == "agent:idle" for e in events):
                break
        notes = call("note.list", workspaceId=ws)["notes"]
        nid = next((n["id"] for n in notes if n.get("title") == "browser agent"), None)
        result = json.loads(call("note.get", workspaceId=ws, noteId=nid)["note"]["content"]) if nid else "missing"
        clients = result.get("clients") if isinstance(result, dict) else None
        if isinstance(clients, dict):
            for row in clients.get("clients", []):
                for conn in row.get("connections", []):
                    conn["connectionId"] = isinstance(conn.get("connectionId"), int)
                    conn["connectedAt"] = bool(conn.get("connectedAt"))
            for k in ("unpinned", "workspace"):
                if isinstance(clients.get(k), dict) and "connectionId" in clients[k]:
                    clients[k]["connectionId"] = isinstance(clients[k]["connectionId"], int)
        out["result"] = result
        out["hostSent"] = host.requests
        out["otherSent"] = other.requests
        out["tabEvents"] = [[e["type"], e["data"].get("changes")] for e in events if e["type"].startswith("browser:")]
        host.close()
        other.close()
    finally:
        stop(binary, d2, proc)
    text = json.dumps(out)
    for k, v in (("AGENT", agent), ("WS", ws)):
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()

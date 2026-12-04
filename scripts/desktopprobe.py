#!/usr/bin/env python3
"""Desktop control (§5.51): a second daemon whose mock agent calls ws.desktop.* while a fake
executor client (hello capabilities desktopControl: 1) serves the desktop.control reverse
request. startControl on an unassigned workspace asks the candidate; desktop.getState /
respondPermission claim the primary and activate; the grant wake starts a turn that lists,
captures and acts through prepareCommand/execute tickets and ends control; remembered consent
activates at once; a user Stop report revokes with its credential; desktop:* events reach
only the bound connection. Args: daemon binary, scratch dir."""
import json
import os
import re
import shutil
import socket
import sys
import threading
import time
import uuid

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402

PRELUDE = r"""
const out = {};
const t = async (k, f) => { try { out[k] = await f(); } catch (e) { out[k] = 'ERR ' + String(e && e.message || e).split('\n')[0]; } };
"""
START = PRELUDE + r"""
await t('before', () => ws.desktop.listDisplay());
await t('forged', () => ws.desktop.startControl({ agentId: 'x' }));
await t('badClick', () => ws.desktop.click({ x: 1 }));
await t('twoArgs', () => ws.desktop.screenshot({}, {}));
await t('start', () => ws.desktop.startControl());
await t('again', () => ws.desktop.startControl());
await ws.note.create('desktop start', JSON.stringify(out), []);
return 'saved';
"""
ACTIVE = PRELUDE + r"""
await t('start', () => ws.desktop.startControl());
await t('list', () => ws.desktop.listDisplay());
await t('shot', () => ws.desktop.screenshot());
await t('shotMissing', () => ws.desktop.screenshot({ displayId: 'nope' }));
await t('click', () => ws.desktop.click({ layoutId: 'L1', x: 1, y: 2 }));
await t('mismatch', () => ws.desktop.type({ text: 'mismatch', windowId: 'w1' }));
await t('stillActive', () => ws.desktop.keypress({ key: 'Enter', modifiers: ['Meta'] }));
await t('moveButton', () => ws.desktop.move({ layoutId: 'L1', x: 1, y: 1, button: 'left' }));
await t('end', () => ws.desktop.endControl());
await t('endAgain', () => ws.desktop.endControl());
await ws.note.create('desktop active', JSON.stringify(out), []);
return 'saved';
"""
AGAIN = PRELUDE + r"""
await t('start', () => ws.desktop.startControl());
await ws.note.create('desktop again', JSON.stringify(out), []);
return 'saved';
"""


class Executor:
    """A hello'd client that serves desktop.control and records events and operations."""

    def __init__(self, path, hello):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.connect(path)
        self.lock = threading.Condition()
        self.replies, self.events, self.ops = {}, [], []
        self.tokens = {}
        self.next_id = 0
        self.deadline = 0
        threading.Thread(target=self._read, daemon=True).start()
        self.call("client.hello", hello)

    def _read(self):
        buf = b""
        while True:
            try:
                chunk = self.sock.recv(65536)
            except OSError:
                return
            if not chunk:
                return
            buf += chunk
            while b"\n" in buf:
                line, buf = buf.split(b"\n", 1)
                frame = json.loads(line)
                if frame.get("method") == "desktop.control":
                    self._answer(frame)
                elif frame.get("method") == "events.event":
                    self.events.append(frame["params"]["event"])
                elif "id" in frame and "method" not in frame:
                    with self.lock:
                        self.replies[frame["id"]] = frame
                        self.lock.notify_all()

    def _answer(self, frame):
        p = frame["params"]
        op = p["operation"]
        action = p.get("action") or {}
        self.ops.append([op, action.get("kind")] if op == "prepareCommand" else [op])
        result, error = None, None
        if op == "prepare":
            result = {"computerId": "comp-1", "computerName": "Studio", "platform": "macos"}
        elif op == "startControl":
            self.tokens[p["sessionId"]] = [p["stopReportToken"], p["connectionEpoch"], p["leaseMs"]]
            result = {"ready": True, "sessionId": p["sessionId"], "computerId": p["computerId"]}
        elif op == "renew":
            result = {"renewed": True, "sessionId": p["sessionId"]}
        elif op == "endControl":
            result = {"ended": True, "sessionId": p["sessionId"]}
        elif op == "prepareCommand":
            if action.get("displayId") == "nope":
                error = {"code": -32602, "message": "no display",
                         "data": {"code": "desktop-display-unavailable", "detail": "Display is not available",
                                  "execution": "not_started"}}
            else:
                self.deadline += 1
                self.pending = action
                result = {"commandId": p["commandId"], "sequence": p["sequence"],
                          "deadlineId": "dl-" + str(self.deadline), "expiresInMs": 10000}
        elif op == "execute":
            kind = self.pending.get("kind")
            display = {"displayId": "d1", "width": 100, "height": 50, "originX": 0, "originY": 0, "scaleFactor": 2.0}
            if kind == "listDisplay":
                result = {"commandId": p["commandId"], "sequence": p["sequence"],
                          "result": {"layoutId": "L1", "displays": [display]}}
            elif kind == "screenshot":
                shot = dict(display, assetId="a1", url="workspace-asset://" + p["workspaceId"] + "/a1", mimeType="image/png")
                result = {"commandId": p["commandId"], "sequence": p["sequence"],
                          "result": {"capturedAt": "2026-12-04T05:00:00Z", "layoutId": "L1", "displays": [shot],
                                     "frontmost": {"appName": "Notes", "pid": 42, "windowId": "w1"},
                                     "windows": [{"windowId": "w1", "appName": "Notes", "pid": 42, "x": 0, "y": 0,
                                                  "width": 50, "height": 40, "focused": True}]}}
            elif kind == "type" and self.pending.get("text") == "mismatch":
                error = {"code": -32602, "message": "target",
                         "data": {"code": "desktop-target-mismatch", "detail": "Window is not focused",
                                  "execution": "not_started", "reason": "not_focused"}}
            else:
                result = {"commandId": p["commandId"], "sequence": p["sequence"], "result": {"ok": True}}
        reply = {"jsonrpc": "2.0", "id": frame["id"]}
        reply.update({"error": error} if error else {"result": result})
        self.sock.sendall(json.dumps(reply).encode() + b"\n")

    def call(self, method, params=None):
        with self.lock:
            self.next_id += 1
            rid = self.next_id
        self.sock.sendall(json.dumps({"jsonrpc": "2.0", "id": rid, "method": method,
                                      "params": params or {}}).encode() + b"\n")
        end = time.time() + 15
        with self.lock:
            while rid not in self.replies:
                left = end - time.time()
                if left <= 0:
                    raise SystemExit(f"no reply to {method}")
                self.lock.wait(left)
            return self.replies.pop(rid)

    def close(self):
        self.sock.shutdown(socket.SHUT_RDWR)
        self.sock.close()


def res(r):
    if "error" in r:
        e = r["error"]
        return [e["code"], e["message"]] + ([e["data"]] if "data" in e else [])
    return r["result"]


def rule(trigger, code):
    return {"ifPromptContains": trigger, "response": "done", "emitToolBlocks": True,
            "toolCalls": [{"name": "workspace_api", "arguments": {"summary": "desktop", "code": code}}]}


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
    behavior = {"response": "ok", "rules": [rule("DESKTOP-START", START),
                                            rule("controlling the workspace primary desktop", ACTIVE),
                                            rule("DESKTOP-AGAIN", AGAIN)]}
    env = dict(os.environ)
    env.update({"PATH": bindir + ":/usr/bin:/bin", "HOME": os.path.join(d2, "home"),
                "INTENTD_WORKSPACES_DIR": os.path.join(d2, "workspaces"), "MOCK_AGENT_BEHAVIOR": json.dumps(behavior)})
    for k in ("INTENTD_TCP_PORT", "MOCK_AGENT_SESSION_MCP"):
        env.pop(k, None)
    log = open(os.path.join(scratch, "d2.log"), "w")
    proc, sock = start(binary, d2, env, log)
    out = {}
    agent = ws = "?"
    request = session = None
    try:
        c = Conn(sock)
        idle = Conn(sock)
        idle.call("events.subscribe", {"eventTypes": ["agent:idle"]})
        plain = Conn(sock)
        plain.call("events.subscribe", {"eventTypes": ["desktop:*"]})
        call = lambda m, **p: c.call(m, p).get("result")
        ws = call("workspace.create", title="Desktop probe")["workspace"]["id"]
        desk = Executor(sock, {"clientId": "dsk-desk", "name": "Desk",
                               "capabilities": {"browserExec": True, "desktopControl": 1}})
        Executor(sock, {"clientId": "dsk-web", "name": "Web", "capabilities": {"browserExec": True}})
        desk.call("events.subscribe", {"eventTypes": ["desktop:*", "workspace:updated"]})
        agent = call("agent.create", workspaceId=ws, provider="mock", name="Desktop Agent")["agent"]["id"]

        def turn(prompt, wait_for=None):
            if prompt:
                call("agent.sendMessage", agentId=agent, workspaceId=ws, content=prompt)
            end = time.time() + 60
            while time.time() < end:
                if any(e["event"]["data"].get("agentId") == agent for e in idle.events(0.5)):
                    if wait_for is None or note(wait_for) != "missing":
                        return

        def note(title):
            notes = call("note.list", workspaceId=ws)["notes"]
            nid = next((n["id"] for n in notes if n.get("title") == title), None)
            return json.loads(call("note.get", workspaceId=ws, noteId=nid)["note"]["content"]) if nid else "missing"

        turn("DESKTOP-START now")
        out["start"] = note("desktop start")
        request = out["start"].get("start", {}).get("requestId") if isinstance(out["start"], dict) else None
        dk = lambda m, **p: res(desk.call("desktop." + m, {"workspaceId": ws, **p}))
        out["state"] = dk("getState", agentId=agent)
        out["clientErrors"] = [res(plain.call("desktop.getState", {"workspaceId": ws, "agentId": agent})),
                               dk("getState", agentId=agent, extra=1),
                               dk("respondPermission", requestId=request, decision="maybe"),
                               dk("respondPermission", requestId="nope", decision="allow_once"),
                               dk("setPermission", agentId=agent, computerId="other", allowed=True)]
        out["respond"] = dk("respondPermission", requestId=request, decision="allow_once")
        time.sleep(1.0)
        out["respondAgain"] = dk("respondPermission", requestId=request, decision="allow_once")
        turn(None, "desktop active")
        out["active"] = note("desktop active")
        out["after"] = dk("getState", agentId=agent)
        out["pin"] = call("workspace.getBrowserClient", workspaceId=ws)
        out["remember"] = dk("setPermission", agentId=agent, computerId="comp-1", allowed=True)
        turn("DESKTOP-AGAIN now", "desktop again")
        out["again"] = note("desktop again")
        session = out["again"].get("start", {}).get("sessionId") if isinstance(out["again"], dict) else None
        token, epoch, lease = desk.tokens.get(session, [None, None, None])
        report = {"reportId": str(uuid.uuid4()), "computerId": "comp-1", "connectionEpoch": epoch, "stopReportToken": token}
        out["lease"] = lease
        out["revokeErrors"] = [dk("revoke", sessionId=session, reason="nap"),
                               dk("revoke", sessionId=session, reason="user_stop", stopReport=dict(report, stopReportToken="x")),
                               dk("revoke", sessionId="no-such", reason="lease_expired"),
                               dk("revoke", sessionId=session, reason="lease_expired", stopReport=report)]
        out["revoke"] = dk("revoke", sessionId=session, reason="user_stop", stopReport=report)
        out["revokeAgain"] = dk("revoke", sessionId=session, reason="user_stop", stopReport=report)
        time.sleep(1.5)
        conv = call("agent.getConversation", agentId=agent, workspaceId=ws)
        texts = ["".join(b.get("text", "") for b in m.get("contentBlocks") or []) for m in conv.get("messages", [])
                 if m.get("role") == "user"]
        out["wakes"] = [t for t in texts if "esktop" in t]
        out["ops"] = [op for op in desk.ops if op != ["renew"]]
        strip = lambda d: {k: v for k, v in d.items() if k not in ("expiresAt", "requestId", "sessionId", "reportId")}
        out["deskEvents"] = [[e["type"], strip(e["data"]) if isinstance(e["data"], dict) else e["data"]]
                             for e in desk.events]
        out["plainEvents"] = [[e["event"]["type"], e["event"]["data"].get("status")] for e in plain.events(0.5)]
        stored = lambda conn: res(conn.call("event.query", {"workspaceId": ws, "eventType": "desktop:*"}))
        out["stored"] = {"desk": [[e["type"], e["data"].get("status")] for e in stored(desk)],
                         "plain": [[e["type"], e["data"].get("status")] for e in stored(plain)]}
    finally:
        stop(binary, d2, proc)
    text = json.dumps(out)
    ids = [("AGENT", agent), ("WS", ws), ("REQUEST", request),
           ("SESSION1", (out.get("active") or {}).get("start", {}).get("sessionId") if isinstance(out.get("active"), dict) else None),
           ("SESSION2", session)]
    for k, v in ids:
        if v:
            text = text.replace(v, k)
    text = re.sub(r'"expiresAt": "[^"]*"', '"expiresAt": "EXPIRES"', text)
    print(text)


if __name__ == "__main__":
    main()

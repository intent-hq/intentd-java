#!/usr/bin/env python3
"""Assistant remote backends (agents.md "Assistant remote backends"): a fake owner desktop app says hello with
capabilities.backendRelay, reports the backends it holds credentials for (backends.report: credentials refused,
hello required, the local backend dropped), and answers the daemon's backends.relayCall reverse requests. The
Assistant's ws.rpc lists the merged backends with their reporters, relays info / methods and a read to the remote
backend, classifies a remote method by the remote agent.rpcMethods, passes the remote error through, holds a remote
mutation as a card on that backend, and with the app gone answers no-relay-online naming its machine. Uses its own
daemon. Args: binary, scratch dir."""
import json
import os
import re
import socket
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import res  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402

CODE = r"""
const b = 'fp:AA:BB:CC';
const tryit = async (f) => { try { return await f(); } catch (e) { return 'ERR ' + String(e.message).split('\n')[0].slice(0, 160); } };
const out = {};
const list = await ws.rpc.backends();
out.backends = list.backends.map(x => [x.id, x.name, x.local, x.reachable, (x.reporters || []).map(r => [r.clientId, r.device, r.online])]);
const info = await tryit(() => ws.rpc.info({ backend: b }));
out.info = [info.backend, info.daemonVersion];
const methods = await tryit(() => ws.rpc.methods({ backend: b, prefix: 'remote.' }));
out.methods = [methods.backend, methods.count];
out.read = await tryit(() => ws.rpc.call('remote.read', { x: 1 }, { backend: b }));
out.remoteError = await tryit(() => ws.rpc.call('remote.fail', {}, { backend: b }));
out.unknown = await tryit(() => ws.rpc.call('remote.read', {}, { backend: 'fp:NOPE' }));
const m = await tryit(() => ws.rpc.call('remote.write', { y: 2 }, { backend: b }));
const card = typeof m === 'string' ? null : JSON.stringify(m);
out.mutation = typeof m === 'string' ? m : [m.status, card.includes('On Studio.'), card.includes('fp:AA:BB:CC'), card.includes('remote.write')];
return 'R' + 'BR<' + JSON.stringify(out) + '>BR';
"""

GONE = r"""
const tryit = async (f) => { try { return await f(); } catch (e) { return 'ERR ' + String(e.message).split('\n')[0].slice(0, 160); } };
const out = {};
out.offline = await tryit(() => ws.rpc.call('remote.read', {}, { backend: 'fp:AA:BB:CC' }));
const list = await ws.rpc.backends();
out.backends = list.backends.map(x => [x.id, x.reachable]);
return 'R' + 'BR<' + JSON.stringify(out) + '>BR';
"""


class App:
    """A desktop app connection that answers backends.relayCall."""

    def __init__(self, path):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.connect(path)
        self.lock = threading.Condition()
        self.replies = {}
        self.relayed = []
        self.next_id = 0
        threading.Thread(target=self._read, daemon=True).start()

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
                if frame.get("method") == "backends.relayCall":
                    self._relay(frame)
                elif "id" in frame and "method" not in frame:
                    with self.lock:
                        self.replies[frame["id"]] = frame
                        self.lock.notify_all()

    def _relay(self, frame):
        p = frame["params"]
        self.relayed.append([p["backendId"], p["method"], p.get("params"), p["timeoutMs"] > 0])
        m = p["method"]
        if m == "system.status":
            reply = {"result": {"result": {"version": "9.9.9", "protocolVersion": "99.0"}}}
        elif m == "agent.rpcMethods":
            reply = {"result": {"result": {"methods": [{"method": "remote.read", "class": "read"}, {"method": "remote.fail", "class": "read"},
                                                       {"method": "remote.write", "class": "mutating"}]}}}
        elif m == "remote.read":
            reply = {"result": {"result": {"echo": p.get("params"), "from": "studio"}}}
        else:
            reply = {"result": {"error": {"code": -32602, "message": "remote says no", "data": {"code": "remote-refused"}}}}
        self.sock.sendall(json.dumps({"jsonrpc": "2.0", "id": frame["id"], **reply}).encode() + b"\n")

    def call(self, method, params=None):
        with self.lock:
            self.next_id += 1
            rid = self.next_id
        self.sock.sendall(json.dumps({"jsonrpc": "2.0", "id": rid, "method": method, "params": params or {}}).encode() + b"\n")
        end = time.time() + 10
        with self.lock:
            while rid not in self.replies:
                left = end - time.time()
                if left <= 0:
                    raise SystemExit("no reply to " + method)
                self.lock.wait(left)
            return res(self.replies.pop(rid))

    def close(self):
        self.sock.shutdown(socket.SHUT_RDWR)
        self.sock.close()


def marker(conv):
    found = re.findall(r"RBR<(.*?)>BR", json.dumps(conv))
    if not found:
        return {"missing": json.dumps(conv)[-300:]}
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
    log = open(os.path.join(scratch, "daemon.log"), "w")
    os.environ["INTENTD_MCP_BRIDGE_EXE"] = binary
    os.environ["MOCK_AGENT_BEHAVIOR"] = json.dumps({"response": "Hi there.", "rules": [
        {"ifPromptContains": "relay-now", "response": "relayed", "emitToolBlocks": True,
         "toolCalls": [{"name": "workspace_api", "arguments": {"summary": "relay", "code": CODE}}]},
        {"ifPromptContains": "relay-gone", "response": "gone", "emitToolBlocks": True,
         "toolCalls": [{"name": "workspace_api", "arguments": {"summary": "gone", "code": GONE}}]}]})
    d = os.path.join(scratch, "d")
    os.makedirs(os.path.join(d, "home"), exist_ok=True)
    env = dict(os.environ)
    env.update({"PATH": "/usr/bin:/bin", "HOME": os.path.join(d, "home"), "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces")})
    proc, sock = start(binary, d, env, log)
    out = {}
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        res(Conn(sock).call("settings.update", {"changes": [{"path": "server.wsApi.enabled", "value": True}]}))
        own = call("server.pairingInfo")["certFingerprint"]
        app = App(sock)
        out["noHello"] = app.call("backends.report", {"backends": []})
        app.call("client.hello", {"clientId": "app-1", "name": "Desktop", "capabilities": {"backendRelay": 1}, "prettyHostname": "Probe Mac"})
        studio = {"name": "Studio", "host": "studio.local", "port": 8843, "fingerprint": " aa:bb:cc "}
        out["reportErrors"] = [app.call("backends.report", {"backends": [dict(studio, token="t")]}),
                               app.call("backends.report", {"backends": [{"name": "x"}]}),
                               app.call("backends.report", {"backends": "no"})]
        out["report"] = app.call("backends.report", {"backends": [studio, {"name": "Me", "host": "me", "port": 1, "fingerprint": own},
                                                                  {"name": "", "host": "Home.Example", "port": 9000}]})
        chief = call("agent.create", workspaceId="__chief__", provider="mock", name="Relay")["agent"]["id"]
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
        sub.events(0.2)

        def turn(content):
            call("agent.sendMessage", agentId=chief, workspaceId="__chief__", content=content)
            deadline = time.time() + 90
            while time.time() < deadline:
                if any(e["event"]["data"].get("agentId") == chief for e in sub.events(0.5)):
                    break
            return marker(call("agent.getConversation", agentId=chief, workspaceId="__chief__")["messages"])

        out["turn"] = turn("relay-now please")
        if isinstance(out["turn"], dict) and out["turn"].get("backends"):
            out["turn"]["backends"][0][1] = "HOST"  # the local backend is named after this host
        out["relayed"] = [[r[0], r[1]] for r in app.relayed]
        app.close()
        time.sleep(0.5)
        out["gone"] = turn("relay-gone please")
    finally:
        stop(binary, d, proc)
    print(json.dumps(out).replace(own, "OWN"))


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""ws.mcp.* (mcp-servers.md "Agent surface"; intent-acp bindings/mcp.rs): an agent lists the user's MCP servers
(a non-sensitive projection), lists a server's tools and calls tools on a stdio server and a streamable-HTTP server
through this daemon's hub; a disabled server, a server disabled for the workspace, an unknown server and a bad
timeoutMs are refused. Uses its own daemon. Args: binary, scratch dir."""
import http.server
import json
import os
import re
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import res  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402

TOOLS = [{"name": "echo", "inputSchema": {"type": "object"}}]


def stdio_server():
    for line in sys.stdin:
        if not line.strip():
            continue
        msg = json.loads(line)
        if "id" not in msg:
            continue
        method = msg.get("method")
        if method == "initialize":
            result = {"protocolVersion": "2024-11-05", "capabilities": {"tools": {}}, "serverInfo": {"name": "fake", "version": "1"}}
        elif method == "tools/list":
            result = {"tools": TOOLS}
        elif method == "tools/call":
            p = msg.get("params") or {}
            result = {"content": [{"type": "text", "text": "stdio " + p.get("name", "") + " " + json.dumps(p.get("arguments"), sort_keys=True)}]}
        elif method == "ping":
            result = {}
        else:
            print(json.dumps({"jsonrpc": "2.0", "id": msg["id"], "error": {"code": -32601, "message": "nope"}}), flush=True)
            continue
        print(json.dumps({"jsonrpc": "2.0", "id": msg["id"], "result": result}), flush=True)


class Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def reply(self, code, body=None, headers=()):
        data = b"" if body is None else json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        for k, v in headers:
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_POST(self):
        msg = json.loads(self.rfile.read(int(self.headers.get("Content-Length", "0"))) or b"{}")
        method = msg.get("method")
        if method == "initialize":
            return self.reply(200, {"jsonrpc": "2.0", "id": msg["id"], "result": {"protocolVersion": "2025-06-18", "capabilities": {"tools": {}}}},
                              headers=[("Mcp-Session-Id", "s-1")])
        if method == "notifications/initialized":
            return self.reply(202)
        if method == "tools/list":
            return self.reply(200, {"jsonrpc": "2.0", "id": msg["id"], "result": {"tools": [{"name": "shout"}]}})
        if method == "tools/call":
            p = msg.get("params") or {}
            text = "http " + p.get("name", "") + " " + str((p.get("arguments") or {}).get("text", "")).upper()
            return self.reply(200, {"jsonrpc": "2.0", "id": msg["id"], "result": {"content": [{"type": "text", "text": text}]}})
        return self.reply(200, {"jsonrpc": "2.0", "id": msg.get("id"), "result": {}})

    def do_DELETE(self):
        return self.reply(200)


CODE = r"""
const out = {};
const s = await ws.mcp.listServers();
out.servers = s.servers.map(x => [x.id, x.name, x.transport, x.enabled, x.state, x.toolCount === undefined ? null : x.toolCount,
  x.workspaceDisabled === true, ['command', 'args', 'env', 'url', 'headers'].some(k => k in x)]);
out.tools = (await ws.mcp.listTools('fake')).tools.map(t => t.name);
out.call = (await ws.mcp.callTool('fake', 'echo', { text: 'hi' })).content[0].text;
out.httpTools = (await ws.mcp.listTools('web')).tools.map(t => t.name);
out.httpCall = (await ws.mcp.callTool('web', 'shout', { text: 'hey' }, 5000)).content[0].text;
const errors = {};
for (const [k, f] of Object.entries({
  badTimeout: () => ws.mcp.callTool('fake', 'echo', {}, 0),
  unknown: () => ws.mcp.callTool('nope', 'x', {}),
  disabled: () => ws.mcp.listTools('off'),
  workspaceOff: () => ws.mcp.callTool('wsoff', 'echo', {}),
})) {
  try { await f(); errors[k] = 'no error'; } catch (e) { errors[k] = String(e.message || e).slice(0, 160); }
}
out.errors = errors;
return 'M' + 'CP<' + JSON.stringify(out) + '>CP';
"""


def main():
    if len(sys.argv) > 1 and sys.argv[1] == "--stdio-server":
        return stdio_server()
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    httpd = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    d = os.path.join(scratch, "d")
    os.makedirs(os.path.join(d, "home"), exist_ok=True)
    log = open(os.path.join(scratch, "daemon.log"), "w")
    env = dict(os.environ)
    env.update({"PATH": "/usr/bin:/bin", "HOME": os.path.join(d, "home"), "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"),
                "INTENTD_MCP_BRIDGE_EXE": binary,
                "MOCK_AGENT_BEHAVIOR": json.dumps({"response": "Hi there.", "rules": [{"ifPromptContains": "mcp-tools", "response": "mcp done",
                                                    "emitToolBlocks": True,
                                                    "toolCalls": [{"name": "workspace_api", "arguments": {"summary": "mcp", "code": CODE}}]}]})})
    proc, sock = start(binary, d, env, log)
    out = {}
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        me = os.path.abspath(__file__)
        stdio = lambda sid, enabled=True: {"id": sid, "name": sid.capitalize(), "transport": "stdio", "command": sys.executable,
                                           "args": ["-I", me, "--stdio-server"], "env": {"TOKEN": "s3cret"}, "enabled": enabled}
        call("mcp.servers.create", config=stdio("fake"))
        call("mcp.servers.create", config=stdio("off", False))
        call("mcp.servers.create", config=stdio("wsoff"))
        call("mcp.servers.create", config={"id": "web", "name": "Web", "transport": "http", "url": "http://127.0.0.1:%d/mcp" % httpd.server_address[1],
                                           "headers": {"X-Key": "k"}, "enabled": True})
        for sid in ("fake", "wsoff", "web"):
            call("mcp.servers.restart", serverId=sid)
        ws = call("workspace.create", title="Tools")["workspace"]["id"]
        call("mcp.servers.toggle", serverId="wsoff", enabled=False, workspaceId=ws)
        deadline = time.time() + 20
        states = {}
        while time.time() < deadline:
            states = {sid: (call("mcp.servers.getStatus", serverId=sid) or {}) for sid in ("fake", "web")}
            states = {k: (v.get("status", v) if isinstance(v, dict) else v) for k, v in states.items()}
            if all(isinstance(v, dict) and v.get("state") == "running" for v in states.values()):
                break
            time.sleep(0.3)
        out["hub"] = {k: v.get("state") if isinstance(v, dict) else v for k, v in states.items()}
        agent = call("agent.create", workspaceId=ws, provider="mock", name="Tooler")["agent"]["id"]
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
        sub.events(0.2)
        call("agent.sendMessage", agentId=agent, workspaceId=ws, content="mcp-tools now")
        deadline = time.time() + 60
        while time.time() < deadline:
            if any(e["event"]["type"] == "agent:idle" for e in sub.events(0.5)):
                break
        conv = json.dumps(call("agent.getConversation", agentId=agent))
        m = re.search(r"MCP<(.*?)>CP", conv)
        result = {}
        if m:
            text = m.group(1)
            for _ in range(3):
                try:
                    result = json.loads(text)
                    break
                except json.JSONDecodeError:
                    text = json.loads('"' + text + '"')
        out.update(result if result else {"missing": conv[-400:]})
    finally:
        stop(binary, d, proc)
        httpd.shutdown()
    print(json.dumps(out))


if __name__ == "__main__":
    main()

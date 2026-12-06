#!/usr/bin/env python3
"""mcp.servers.*, mcp.oauth.* and mcp.testConnection over the Unix socket. Args: sock, scratch dir. Prints one JSON line.

Runs a fake stdio MCP server (this file with --stdio-server) and a fake streamable-HTTP MCP server in a thread.
Expects INTENTD_MCP_HEALTH_INTERVAL_MS to be small (the health sweep restarts a killed stdio server).
"""
import http.server
import json
import os
import signal
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))


def stdio_server():
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        msg = json.loads(line)
        if "id" not in msg:
            continue
        method = msg.get("method")
        if method == "initialize":
            result = {"protocolVersion": "2024-11-05", "capabilities": {}, "serverInfo": {"name": "fake", "version": "1"}}
        elif method == "tools/list":
            result = {"tools": [{"name": "echo"}, {"name": "env", "description": os.environ.get("SECRET_ENV", "")}]}
        elif method == "ping":
            result = {}
        else:
            print(json.dumps({"jsonrpc": "2.0", "id": msg["id"], "error": {"code": -32601, "message": "nope", "data": method}}), flush=True)
            continue
        print(json.dumps({"jsonrpc": "2.0", "id": msg["id"], "result": result}), flush=True)


class Handler(http.server.BaseHTTPRequestHandler):
    seen = []

    def log_message(self, *a):
        pass

    def reply(self, code, body=None, ctype="application/json", headers=()):
        self.send_response(code)
        for k, v in headers:
            self.send_header(k, v)
        data = b"" if body is None else (body if isinstance(body, bytes) else json.dumps(body).encode())
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_POST(self):
        n = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(n)
        if self.path.startswith("/token"):
            Handler.seen.append([self.path, sorted(body.decode().split("&")), self.headers.get("Content-Type"), None, None])
            return self.reply(200, {"access_token": "tok", "token_type": "bearer", "expires_in": "3600"})
        msg = json.loads(body or b"{}")
        Handler.seen.append([self.path, msg.get("method"), self.headers.get("Authorization"), self.headers.get("Mcp-Session-Id"), self.headers.get("MCP-Protocol-Version")])
        if self.path.startswith("/auth") and self.headers.get("Authorization") != "Bearer tok":
            return self.reply(401, {"error": "no"})
        if self.path.startswith("/boom"):
            return self.reply(500, {"error": "boom"})
        if self.path.startswith("/notjson"):
            return self.reply(200, b"hello", "text/plain")
        if self.path.startswith("/missing"):
            return self.reply(404, {"error": "nope"})
        method = msg.get("method")
        if method == "initialize":
            return self.reply(200, {"jsonrpc": "2.0", "id": msg["id"], "result": {"protocolVersion": "2025-06-18", "capabilities": {}}},
                              headers=[("Mcp-Session-Id", "s-1")])
        if method == "notifications/initialized":
            return self.reply(202)
        if method == "tools/list":
            body = "event: message\ndata: " + json.dumps({"jsonrpc": "2.0", "id": msg["id"], "result": {"tools": [{"name": "a"}, {"name": "b"}, {"name": "c"}]}}) + "\n\n"
            return self.reply(200, body.encode(), "text/event-stream")
        return self.reply(200, {"jsonrpc": "2.0", "id": msg.get("id"), "result": {}})

    def do_GET(self):
        if self.path.startswith("/sse"):
            return self.reply(200, b"", "text/event-stream")
        return self.reply(404)

    def do_DELETE(self):
        Handler.seen.append([self.path, "DELETE", None, self.headers.get("Mcp-Session-Id"), None])
        return self.reply(200)


def main():
    if sys.argv[1] == "--stdio-server":
        return stdio_server()
    from eventprobe import Conn  # noqa: E402

    sock, scratch = sys.argv[1], sys.argv[2]
    httpd = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    port = httpd.server_address[1]
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    base = "http://127.0.0.1:%d" % port
    c = Conn(sock)
    sub = Conn(sock)
    sub.call("events.subscribe", {"eventTypes": ["mcp.servers:*", "workspace:updated"]})
    err = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]
    call = lambda m, **p: err(c.call(m, p))
    me = os.path.abspath(__file__)

    def hide(v):
        text = json.dumps(v).replace(base, "<base>").replace(str(port), "<port>").replace(me, "<probe>")
        out = json.loads(text)

        def walk(x):
            if isinstance(x, dict):
                for k in list(x):
                    if k in ("pid", "startedAt") and isinstance(x[k], int):
                        x[k] = "<n>"
                    else:
                        walk(x[k])
            elif isinstance(x, list):
                for y in x:
                    walk(y)
        walk(out)
        return out

    def events(wait=0.6):
        return hide([[e["event"]["type"], e["event"]["data"]] for e in sub.events(wait)])

    out = {}
    out["empty"] = call("mcp.servers.list")
    stdio = {"id": "fake", "transport": "stdio", "command": sys.executable, "args": ["-I", me, "--stdio-server"], "env": {"SECRET_ENV": "s3cret", "N": 5}}
    out["create"] = hide(call("mcp.servers.create", config=stdio))
    out["createDup"] = call("mcp.servers.create", config=stdio)
    out["statusStopped"] = call("mcp.servers.getStatus", serverId="fake")
    on = call("mcp.servers.toggle", serverId="fake", enabled=True)
    out["toggleOn"] = hide(on)
    out["eventsOn"] = events()
    pid = on["status"]["pid"]
    out["update"] = hide(call("mcp.servers.update", serverId="fake", config=dict(stdio, name="Fake", enabled=True, env={"SECRET_ENV": "********", "GONE": "********", "NEW": "x"})))
    out["eventsUpdate"] = events()
    status = call("mcp.servers.getStatus", serverId="fake")["status"]
    out["restartedPid"] = status["pid"] != pid
    os.kill(status["pid"], signal.SIGKILL)
    deadline = time.time() + 15
    healed = None
    while time.time() < deadline:
        st = call("mcp.servers.getStatus", serverId="fake")["status"]
        if st["state"] == "running" and st["pid"] != status["pid"]:
            healed = hide(st)
            break
        time.sleep(0.2)
    out["healthRestart"] = healed
    events(0.3)

    http_cfg = {"id": "remote", "transport": "http", "url": base + "/mcp?token=q", "enabled": True, "headers": {"X-Key": "k"}}
    out["createHttp"] = hide(call("mcp.servers.create", config=http_cfg))
    out["restartHttp"] = hide(call("mcp.servers.restart", serverId="remote"))
    out["seen"] = hide([s for s in Handler.seen if s[0].startswith("/mcp")])
    auth = {"id": "authed", "transport": "http", "url": base + "/auth", "enabled": True}
    call("mcp.servers.create", config=auth)
    out["authRequired"] = hide(call("mcp.servers.restart", serverId="authed"))
    out["oauthSet"] = call("mcp.oauth.set", serverId="authed", tokenBag={"access_token": "tok", "token_type": "bearer"})
    out["authOk"] = hide(call("mcp.servers.restart", serverId="authed"))
    call("mcp.oauth.set", serverId="authed", tokenBag={"access_token": "old", "expires_at": 1, "refresh_token": "r1", "token_endpoint": base + "/token", "client_id": "c"})
    out["refreshed"] = [hide(call("mcp.servers.restart", serverId="authed"))["status"]["state"], hide([x for x in Handler.seen if x[0] == "/token"])]
    out["oauth"] = [call("mcp.oauth.list"), call("mcp.oauth.get", serverId="authed"), call("mcp.oauth.get", serverId="none"),
                    call("mcp.oauth.delete", serverId="authed"), call("mcp.oauth.list"), call("mcp.oauth.get", serverId="")]
    sse = {"id": "sse1", "transport": "sse", "url": base + "/sse", "enabled": True}
    call("mcp.servers.create", config=sse)
    out["sse"] = hide(call("mcp.servers.restart", serverId="sse1"))
    bad = {"id": "bad", "transport": "http", "url": "http://127.0.0.1:9/x?secret=1#f", "enabled": True}
    call("mcp.servers.create", config=bad)
    out["unreachable"] = hide(call("mcp.servers.restart", serverId="bad"))
    for path in ("boom", "notjson", "missing"):
        call("mcp.servers.create", config={"id": path, "transport": "http", "url": base + "/" + path, "enabled": True})
        out[path] = hide(call("mcp.servers.restart", serverId=path))
    missing_cmd = {"id": "nocmd", "command": "/nonexistent/mcp-server", "enabled": True}
    call("mcp.servers.create", config=missing_cmd)
    out["spawnFail"] = hide(call("mcp.servers.restart", serverId="nocmd"))
    out["list"] = hide(call("mcp.servers.list"))
    events(0.3)

    ws = call("workspace.create", title="MCP")["workspace"]["id"]
    out["wsToggle"] = hide(call("mcp.servers.toggle", serverId="remote", enabled=False, workspaceId=ws))
    out["wsList"] = [[s["id"], s["workspaceDisabled"]] for s in call("mcp.servers.list", workspaceId=ws)["servers"]]
    out["wsEvents"] = json.loads(json.dumps(hide([e for e in events() if e[0] == "workspace:updated"])).replace(ws, "<ws>"))
    out["toggleOff"] = hide(call("mcp.servers.toggle", serverId="fake", enabled=False))
    out["disabledSetting"] = [e.get("value") for e in call("settings.list")["settings"] if e.get("path") == "mcp.disabledServers"]
    out["delete"] = [call("mcp.servers.delete", serverId="fake"), call("mcp.servers.getStatus", serverId="fake")]
    out["test"] = hide({
        "ok": call("mcp.testConnection", url=base + "/mcp"),
        "notFound": call("mcp.testConnection", url=base + "/missing"),
        "auth": call("mcp.testConnection", url=base + "/auth"),
        "authHeader": call("mcp.testConnection", url=base + "/auth", headers={"Authorization": "Bearer tok"}),
        "boom": call("mcp.testConnection", url=base + "/boom"),
        "unreachable": call("mcp.testConnection", url="http://127.0.0.1:9/"),
    })
    out["errors"] = hide({
        "noConfig": call("mcp.servers.create"),
        "notObject": call("mcp.servers.create", config=5),
        "transport": call("mcp.servers.create", config={"transport": "ws"}),
        "noCommand": call("mcp.servers.create", config={"transport": "stdio"}),
        "noUrl": call("mcp.servers.create", config={"transport": "sse"}),
        "placeholder": call("mcp.servers.create", config={"command": "x", "env": {"A": "********"}}),
        "pluginId": call("mcp.servers.create", config={"id": "plugin:p/s", "command": "x"}),
        "reserved": call("mcp.servers.delete", serverId="plugin:x"),
        "updateMissing": call("mcp.servers.update", serverId="nope", config={"command": "x"}),
        "deleteMissing": call("mcp.servers.delete", serverId="nope"),
        "restartMissing": call("mcp.servers.restart", serverId="nope"),
        "statusMissing": call("mcp.servers.getStatus", serverId="nope"),
        "toggleNoFlag": call("mcp.servers.toggle", serverId="remote"),
        "toggleBadWs": call("mcp.servers.toggle", serverId="remote", enabled=True, workspaceId=""),
        "toggleUnknownWs": call("mcp.servers.toggle", serverId="remote", enabled=True, workspaceId="nope"),
        "testNoUrl": call("mcp.testConnection"),
        "testBlank": call("mcp.testConnection", url="  "),
        "oauthNoBag": call("mcp.oauth.set", serverId="x"),
    })
    # A plugin's stdio server starts through `<daemon> plugin-exec --cwd <root> -- python3 server.py`.
    src = os.path.join(scratch, "mcpkit")
    os.makedirs(src)
    with open(os.path.join(src, "plugin.json"), "w") as f:
        json.dump({"$schema": "https://agent-plugins.org/schemas/1.0.0/plugin.schema.json", "name": "mcpkit"}, f)
    with open(os.path.join(src, "mcp.json"), "w") as f:
        json.dump({"$schema": "https://agent-plugins.org/schemas/1.0.0/mcp.schema.json", "mcpServers": {
            "fake": {"type": "stdio", "command": "python3", "args": ["-I", "server.py", "--stdio-server"], "env": {"K": "${PLUGIN_DATA}/k"}}}}, f)
    with open(me) as a, open(os.path.join(src, "server.py"), "w") as b:
        b.write(a.read())
    events(0.2)
    call("plugin.install", source=src)
    st = call("mcp.servers.getStatus", serverId="plugin:mcpkit/fake")["status"]
    out["pluginServer"] = [st["state"], st.get("toolCount"), st.get("lastError", "")[:60]]
    listed = [x for x in call("mcp.servers.list")["servers"] if x["id"].startswith("plugin:")]
    out["pluginList"] = hide([[x["id"], x["name"], x["transport"], x["args"][:4], sorted(x["env"]), x["plugin"], x["enabled"]] for x in listed])
    out["pluginDefinition"] = call("mcp.servers.update", serverId="plugin:mcpkit/fake", config={"command": "x"})
    out["pluginToggle"] = [call("mcp.servers.toggle", serverId="plugin:mcpkit/fake", enabled=False)["status"]["state"],
                           [x["enabled"] for x in call("mcp.servers.list")["servers"] if x["id"] == "plugin:mcpkit/fake"]]
    call("mcp.servers.toggle", serverId="plugin:mcpkit/fake", enabled=True)
    call("plugin.uninstall", name="mcpkit")
    out["pluginGone"] = [call("mcp.servers.getStatus", serverId="plugin:mcpkit/fake"),
                         [e[1]["status"]["state"] for e in events() if e[0] == "mcp.servers:status-changed" and e[1]["serverId"] == "plugin:mcpkit/fake"]]
    generated = call("mcp.servers.create", config={"command": "x"})["server"]
    out["generatedId"] = [generated["id"][:4], len(generated["id"]), generated["name"] == generated["id"], generated["enabled"]]
    for server in call("mcp.servers.list")["servers"]:
        call("mcp.servers.delete", serverId=server["id"])
    # The interpreter path depends on which Python runs the probe (e2e.sh may pick a newer one).
    print(json.dumps(out).replace(json.dumps(sys.executable)[1:-1], "/usr/bin/python3"))


if __name__ == "__main__":
    main()

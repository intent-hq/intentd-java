#!/usr/bin/env python3
"""REV-2 browser surface (§5.9, §5.17, §5.45, §5.1): client.list and the client:* roster events;
browser.exec sent back to the calling connection as a rev-<n> reverse request and shaped; the
host-reported tab registry (upsertTab / removeTab / syncTabs / listTabs) with its serde-style
errors and browser:tab-* events; navigateTab / closeTab routed to the tab's host;
workspace.getBrowserClient / setBrowserClient with the claimed-tab migration; the superseded-id
rehome on hello. Args: sock."""
import json
import os
import socket
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


class Host:
    """A client whose reader thread answers daemon reverse requests (ids rev-<n>)."""

    def __init__(self, path, hello=None):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.connect(path)
        self.lock = threading.Condition()
        self.replies = {}
        self.requests = []
        self.next_id = 0
        threading.Thread(target=self._read, daemon=True).start()
        if hello is not None:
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
                if "method" in frame and str(frame.get("id", "")).startswith("rev-"):
                    self._answer(frame)
                elif "id" in frame and "method" not in frame:
                    with self.lock:
                        self.replies[frame["id"]] = frame
                        self.lock.notify_all()

    def _answer(self, frame):
        params = frame.get("params", {})
        self.requests.append([frame["method"], frame["id"].startswith("rev-"), params])
        actions = params.get("actions", [])
        kinds = [a.get("action") for a in actions]
        if "fail" in kinds:
            reply = {"result": {"success": False, "error": "boom"}}
        elif "reject" in kinds:
            reply = {"error": {"code": -32000, "message": "nope"}}
        elif "empty" in kinds:
            reply = {"result": {"success": True, "results": []}}
        else:
            reply = {"result": {"success": True, "results": [{"action": k, "success": True, "result": {"n": i}}
                                                             for i, k in enumerate(kinds)]}}
        self.sock.sendall(json.dumps({"jsonrpc": "2.0", "id": frame["id"], **reply}).encode() + b"\n")

    def call(self, method, params=None):
        with self.lock:
            self.next_id += 1
            rid = self.next_id
        self.sock.sendall(json.dumps({"jsonrpc": "2.0", "id": rid, "method": method,
                                      "params": params or {}}).encode() + b"\n")
        end = time.time() + 10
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


def strip_tab(t):
    return {k: v for k, v in t.items() if k not in ("createdAt", "updatedAt")}


def main():
    path = sys.argv[1]
    out = {}
    sub = Conn(path)
    sub.call("events.subscribe", {"eventTypes": ["client:*", "browser:*", "workspace:updated"]})
    plain = Conn(path)
    call = lambda m, **p: res(plain.call(m, p))
    ws = call("workspace.create", title="Browser probe")["workspace"]["id"]

    desk = Host(path, {"clientId": "brw-desk", "name": "Desk", "capabilities": {"browserExec": True, "forward": True},
                       "hostname": "desk.local", "prettyHostname": "Desk Mac", "deviceKind": "desktop"})
    phone = Host(path, {"clientId": "brw-phone", "name": "Phone", "capabilities": {"browserExec": False},
                        "deviceKind": "phone", "hostname": 7})

    def roster():
        rows = [r for r in call("client.list")["clients"] if r["clientId"].startswith("brw-")
                or r["clientId"].endswith(":brw-phone")]
        return [{k: (bool(v) if k in ("principalId", "connectedAt") else v) for k, v in r.items()} for r in rows]

    out["list"] = roster()

    hx = lambda h, p: res(h.call("browser.exec", p))
    out["exec"] = {
        "one": hx(desk, {"actions": [{"action": "snapshot"}], "tabId": " tab-x ", "workspaceId": ws}),
        "two": hx(desk, {"actions": [{"action": "a"}, {"action": "b"}]}),
        "errors": [hx(desk, {}), hx(desk, {"actions": {}}), hx(desk, {"actions": []}),
                   hx(desk, {"actions": [{"action": "a"}], "tabId": 5})],
        "fail": hx(desk, {"actions": [{"action": "fail"}]}),
        "reject": hx(desk, {"actions": [{"action": "reject"}]}),
        "empty": hx(desk, {"actions": [{"action": "empty"}]}),
        "forwarded": list(desk.requests[:2]),
    }
    desk.requests.clear()

    up = lambda h, **p: res(h.call("browser.upsertTab", p))
    tab1 = {"tabId": "tab-1", "url": "https://a.example/", "title": "A"}
    out["upsert"] = {
        "opened": strip_tab(up(desk, workspaceId=ws, tab=tab1)["tab"]),
        "same": strip_tab(up(desk, workspaceId=ws, tab=tab1)["tab"]),
        "updated": strip_tab(up(desk, workspaceId=ws, tab={**tab1, "title": "A2", "visibility": "hidden",
                                                             "emulatedSize": {"width": 390, "height": 844},
                                                             "displayed": True})["tab"]),
        "errors": [res(plain.call("browser.upsertTab", {"workspaceId": ws, "tab": tab1})),
                   up(desk, tab=tab1), up(desk, workspaceId=ws), up(desk, workspaceId=ws, tab=[]),
                   up(desk, workspaceId=ws, tab={"tabId": "t"}),
                   up(desk, workspaceId=ws, tab={"tabId": "", "url": "u"}),
                   up(desk, workspaceId=ws, tab={**tab1, "visibility": "gone"}),
                   up(desk, workspaceId=ws, tab={**tab1, "visibility": 3}),
                   up(desk, workspaceId=ws, tab={**tab1, "emulatedSize": {"width": -1, "height": 2}}),
                   up(desk, workspaceId=ws, tab={**tab1, "emulatedSize": {"width": 1}}),
                   up(desk, workspaceId=ws, tab={**tab1, "title": 2.5}),
                   up(desk, workspaceId=ws, tab={**tab1, "url": None}),
                   up(desk, workspaceId="no-such-ws", tab={"tabId": "tab-z", "url": "u"}),
                   up(phone, workspaceId=ws, tab=tab1)],
    }
    other = call("workspace.create", title="Browser other")["workspace"]["id"]
    out["upsert"]["move"] = up(desk, workspaceId=other, tab=tab1)

    lt = lambda h, **p: res(h.call("browser.listTabs", p))
    listed = lt(plain, workspaceId=ws)
    out["listTabs"] = {
        "ws": [strip_tab(t) for t in listed["tabs"]],
        "hosted": [t["tabId"] for t in lt(desk, hosted=True)["tabs"]],
        "errors": [lt(plain, hosted="yes"), lt(plain, hosted=True), lt(desk, hosted=True, workspaceId=ws),
                   lt(plain)],
        "hostedFalse": len(lt(plain, workspaceId=ws, hosted=False)["tabs"]),
    }

    sync = lambda h, tabs: res(h.call("browser.syncTabs", {"tabs": tabs}))
    up(desk, workspaceId=ws, tab={"tabId": "tab-gone", "url": "https://gone.example/"})
    out["sync"] = {
        "result": sync(desk, [{"tabId": "tab-1", "workspaceId": ws, "url": "https://a.example/next", "title": "A2",
                               "visibility": "hidden", "emulatedSize": {"width": 390, "height": 844}},
                              {"tabId": "tab-2", "workspaceId": ws, "url": "https://b.example/"},
                              {"tabId": "tab-2", "workspaceId": ws, "url": "https://dup.example/"}]),
        "errors": [sync(desk, "x"), sync(desk, [{"tabId": "t", "url": "u"}]), sync(desk, [5]),
                   sync(desk, [{"tabId": "tab-1", "workspaceId": other, "url": "u"}])],
        "after": [t["tabId"] for t in lt(plain, workspaceId=ws)["tabs"]],
    }
    out["remove"] = [res(desk.call("browser.removeTab", {"tabId": "tab-2"})),
                     res(desk.call("browser.removeTab", {"tabId": "never"})),
                     res(desk.call("browser.removeTab", {})),
                     res(phone.call("browser.removeTab", {"tabId": "tab-1"}))]

    out["navigate"] = {
        "ok": call("browser.navigateTab", tabId="tab-1", url="https://a.example/go"),
        "errors": [call("browser.navigateTab", tabId="tab-1"), call("browser.navigateTab", url="u"),
                   call("browser.navigateTab", tabId="nope", url="u")],
        "close": call("browser.closeTab", tabId="tab-1"),
        "closeErrors": [call("browser.closeTab", tabId="tab-1", force="y"), call("browser.closeTab", tabId="nope")],
        "sent": list(desk.requests),
    }
    desk.requests.clear()

    gb = lambda w: call("workspace.getBrowserClient", workspaceId=w)
    sb = lambda w, **p: call("workspace.setBrowserClient", workspaceId=w, **p)
    out["pin"] = {
        "unpinned": gb(ws),
        "errors": [sb(ws), sb(ws, clientId=""), sb(ws, clientId=5), sb("__chief__", clientId="brw-desk"),
                   sb(ws, clientId="never-hello"), sb("no-such-ws", clientId="brw-desk"),
                   call("workspace.getBrowserClient", workspaceId="no-such-ws"), call("workspace.getBrowserClient")],
        "chief": gb("__chief__"),
        "phone": sb(ws, clientId="brw-phone"),
        "desk": sb(ws, clientId="brw-desk"),
        "cleared": sb(ws, clientId=None),
    }
    up(desk, workspaceId=ws, tab={"tabId": "tab-3", "url": "https://c.example/", "ownerAgentId": "agent-x",
                                  "ownerAgentName": "Agent X", "displayed": True})
    out["pin"]["claimed"] = gb(ws)
    lap = Host(path, {"clientId": "brw-lap", "name": "Laptop", "capabilities": {"browserExec": True}})
    out["pin"]["lap"] = sb(ws, clientId="brw-lap")
    out["pin"]["tab3"] = strip_tab(res(plain.call("browser.listTabs", {"workspaceId": ws}))["tabs"][-1])
    out["pin"]["force"] = call("browser.closeTab", tabId="tab-3", force=True)
    out["pin"]["lapSent"] = list(lap.requests)
    out["pin"]["lapSync"] = sync(lap, [{"tabId": "tab-3", "workspaceId": ws, "url": "https://c.example/"}])
    out["pin"]["lapSyncAgain"] = sync(lap, [])

    up(phone, workspaceId=ws, tab={"tabId": "tab-p", "url": "https://p.example/"})
    out["phoneNav"] = call("browser.navigateTab", tabId="tab-p", url="https://p.example/2")
    second = Host(path, {"clientId": "brw-desk", "name": "Desk 2", "capabilities": {}})
    out["twoConnections"] = roster()
    second.close()
    time.sleep(0.4)
    phone.close()
    time.sleep(0.4)
    out["phoneOffline"] = call("browser.navigateTab", tabId="tab-p", url="https://p.example/3")
    sb(ws, clientId="brw-phone")
    out["pinnedOffline"] = gb(ws)
    sb(ws, clientId=None)
    renamed = Host(path, {"clientId": "acme:brw-phone", "name": "Phone", "capabilities": {}})
    out["rehomed"] = [[t["tabId"], t["hostClientId"], t["hostConnected"]]
                      for t in lt(plain, workspaceId=ws)["tabs"]]
    out["afterClose"] = roster()
    for h in (lap, renamed, desk):
        h.close()
        time.sleep(0.4)
    out["empty"] = roster()

    evs = []
    for e in sub.events(1.0):
        ev = e["event"]
        d = ev["data"]
        if ev["type"].startswith("client:"):
            if not (d.get("clientId", "").startswith("brw-") or d.get("clientId", "").endswith(":brw-phone")):
                continue
            evs.append([ev["type"], d.get("clientId"), d.get("name"), d.get("capabilities"), d.get("connections"),
                        d.get("transports"), d.get("hostRole"), "principalId" in d, ev["workspaceId"]])
        elif ev["type"].startswith("browser:"):
            evs.append([ev["type"], ev["actor"]["type"], strip_tab(d["tab"]), d.get("changes")])
        elif ev["type"] == "workspace:updated" and "browserClientId" in d.get("changes", {}):
            evs.append([ev["type"], d["changes"]])
    out["events"] = evs
    print(json.dumps(out).replace(ws, "WS").replace(other, "OTHER"))


if __name__ == "__main__":
    main()

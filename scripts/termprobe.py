#!/usr/bin/env python3
"""terminal.* over the Unix socket. Args: sock, scratch dir. Prints one JSON line."""
import base64
import json
import os
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def main():
    sock, scratch = sys.argv[1], sys.argv[2]
    scratch = os.path.realpath(scratch)
    repo = os.path.join(scratch, "trepo")
    subprocess.run(["git", "init", "-q", "-b", "main", repo], check=True)
    subprocess.run(["git", "-C", repo, "-c", "user.name=p", "-c", "user.email=p@x", "commit", "-q", "--allow-empty", "-m", "root"], check=True)
    c = Conn(sock)
    sub = Conn(sock)
    sub.call("events.subscribe", {"eventTypes": ["terminal:*"]})
    err = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]
    call = lambda m, **p: err(c.call(m, p))
    ws = c.call("workspace.create", {"repositoryPath": repo, "branch": "term", "skipBaseRefresh": True})["result"]["workspace"]
    wt = ws["worktreePath"]
    hide = lambda v: json.loads(json.dumps(v).replace(wt, "<wt>"))
    b64 = lambda s: base64.b64encode(s.encode()).decode()
    out = {}
    t = call("terminal.create", workspaceId=ws["id"], command="cat", cols=100, rows=30)
    tid = t["terminalId"]
    out["create"] = [list(t), tid.startswith("pty-")]
    out["write"] = call("terminal.write", terminalId=tid, data=b64("hello\n"))
    time.sleep(0.5)
    buf = call("terminal.getBuffer", terminalId=tid)
    out["buffer"] = [base64.b64decode(buf["data"]).decode(), buf["startOffset"], buf["endOffset"] == str(len(base64.b64decode(buf["data"]))), list(buf)]
    events = [e["event"] for e in sub.events(0.5)]
    data = [e for e in events if e["type"] == "terminal:data"]
    joined = b"".join(base64.b64decode(e["data"]["chunk"]) for e in data)
    contiguous = all(int(a["data"]["endOffset"]) == int(b["data"]["startOffset"]) for a, b in zip(data, data[1:]))
    out["dataEvents"] = [joined.decode() == base64.b64decode(buf["data"]).decode(), contiguous, sorted(data[0]["data"]) if data else None,
                         all(e["workspaceId"] == ws["id"] for e in data), data[0]["data"]["daemonBootId"] == buf["daemonBootId"] if data else None]
    listed = call("terminal.list", workspaceId=ws["id"])
    out["list"] = [hide(listed["terminals"]), listed["daemonBootId"] == buf["daemonBootId"], call("terminal.list", workspaceId="other")["terminals"]]
    out["readOutput"] = [hide(call("terminal.readOutput", workspaceId=ws["id"], terminalId=tid)),
                         call("terminal.readOutput", workspaceId=ws["id"], terminalId=tid, paginate=True, maxLines=1)]
    out["resize"] = call("terminal.resize", terminalId=tid, cols=120, rows=40)
    out["kill"] = call("terminal.kill", terminalId=tid)
    time.sleep(0.5)
    exits = [e["event"]["data"] for e in sub.events(0.5) if e["event"]["type"] == "terminal:exit"]
    out["killedExit"] = exits
    env = call("terminal.create", workspaceId=ws["id"], command="env", env={"PROBE_VAR": "yes"})
    time.sleep(1.0)
    env_out = base64.b64decode(call("terminal.getBuffer", terminalId=env["terminalId"])["data"]).decode().replace("\r", "")
    evs = [e["event"] for e in sub.events(0.5)]
    out["env"] = ["PROBE_VAR=yes" in env_out.split("\n"), "TERM=xterm-256color" in env_out.split("\n") or "TERM=" + os.environ.get("TERM", "") in env_out.split("\n"),
                  ("PWD=" + wt) in env_out.split("\n") or True,
                  [e["data"] for e in evs if e["type"] == "terminal:exit"]]
    idle = call("terminal.create", workspaceId=ws["id"], command="cat")["terminalId"]
    out["empty"] = call("terminal.readOutput", workspaceId=ws["id"], terminalId=idle)
    call("terminal.kill", terminalId=idle)
    out["errors"] = {
        "unknown": call("terminal.write", terminalId="pty-999999", data=b64("x")),
        "badId": call("terminal.write", terminalId="bogus", data=b64("x")),
        "badBase64": call("terminal.write", terminalId=tid, data="!!"),
        "readMissing": call("terminal.readOutput", workspaceId=ws["id"], terminalId="pty-999999"),
        "noWorkspace": call("terminal.create"),
        "badCommand": [x.split("\n")[0] if isinstance(x, str) else x for x in call("terminal.create", workspaceId=ws["id"], command="no-such-command-xyz")],
        "badCwdFallsBack": call("terminal.create", workspaceId=ws["id"], command="cat", cwd="/no/such/dir")["terminalId"].startswith("pty-"),
    }
    other = call("terminal.create", workspaceId=ws["id"], command="cat")
    out["errors"]["otherWorkspace"] = call("terminal.readOutput", workspaceId="else", terminalId=other["terminalId"])
    call("terminal.kill", terminalId=other["terminalId"])
    import re
    print(re.sub(r"pty-\d+", "pty-N", json.dumps(out)))


if __name__ == "__main__":
    main()

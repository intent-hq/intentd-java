#!/usr/bin/env python3
"""script.start / stop / restart / status / output / run over the Unix socket. Args: sock, scratch dir. Prints one JSON line."""
import base64
import json
import os
import re
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def main():
    sock, scratch = sys.argv[1], sys.argv[2]
    repo = os.path.join(scratch, "rrepo")
    subprocess.run(["git", "init", "-q", "-b", "main", repo], check=True)
    subprocess.run(["git", "-C", repo, "config", "user.name", "Probe"], check=True)
    subprocess.run(["git", "-C", repo, "config", "user.email", "probe@x"], check=True)
    subprocess.run(["git", "-C", repo, "commit", "-q", "--allow-empty", "-m", "root"], check=True)
    c = Conn(sock)
    sub = Conn(sock)
    sub.call("events.subscribe", {"eventTypes": ["script:*", "workspace:scriptsRunning-changed"]})
    err = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]
    call = lambda m, **p: err(c.call(m, p))
    ws = c.call("workspace.create", {"repositoryPath": repo, "branch": "runs", "skipBaseRefresh": True})["result"]["workspace"]
    w = ws["id"]
    ids = {}

    def mk(name, command, mode, **extra):
        sid = name + "-id"
        call("script.create", workspaceId=w, name=name, command=command, mode=mode, scriptId=sid, **extra)
        ids[name] = sid
        return sid

    def hide(v):
        text = json.dumps(v).replace(w, "<ws>")
        text = re.sub(r'"(startedAt|stoppedAt|createdAt|updatedAt|archivedAt)": "[^"]+"', r'"\1": "<t>"', text)
        text = re.sub(r'"(runId|daemonBootId)": "[^"]+"', r'"\1": "<id>"', text)
        text = re.sub(r'"pid": \d+', '"pid": "<pid>"', text)
        return json.loads(text)

    def wait_status(sid, want, timeout=10.0):
        end = time.time() + timeout
        s = None
        while time.time() < end:
            s = call("script.status", workspaceId=w, scriptId=sid)
            if isinstance(s, dict) and s.get("status") == want:
                return s
            time.sleep(0.05)
        return s

    out = {}
    # ---- script.run ----
    echo = mk("echo", "echo hi; echo there", "command", purpose="saved")
    out["run"] = call("script.run", workspaceId=w, scriptId=echo)
    out["runMaxLines"] = call("script.run", workspaceId=w, scriptId=echo, maxLines=2)
    out["status"] = hide(call("script.status", workspaceId=w, scriptId=echo))
    out["output"] = call("script.output", workspaceId=w, scriptId=echo)
    out["outputMax"] = call("script.output", workspaceId=w, scriptId=echo, maxLines=1)
    out["outputPage"] = call("script.output", workspaceId=w, scriptId=echo, paginate=True, maxLines=1)
    out["outputPageNext"] = call("script.output", workspaceId=w, scriptId=echo, maxLines=5, nextToken=out["outputPage"]["nextToken"])
    out["cursorAndPage"] = call("script.output", workspaceId=w, scriptId=echo, cursor=True, paginate=True)
    cur = call("script.output", workspaceId=w, scriptId=echo, cursor=True)
    out["outputCursor"] = [base64.b64decode(cur["data"]).decode(), cur["startOffset"], cur["endOffset"], cur["logStartOffset"], cur["totalLines"], sorted(cur)]
    out["lastRun"] = hide(call("script.get", workspaceId=w, scriptId=echo).get("lastRun"))
    env = mk("env", "echo \"$FOO $FORCE_COLOR $PAGER $GIT_PAGER $TERM $GIT_AUTHOR_NAME $GIT_COMMITTER_EMAIL\"", "command", purpose="saved", env={"FOO": "bar"})
    out["env"] = call("script.run", workspaceId=w, scriptId=env)["output"]
    fails = mk("fails", "echo bad; exit 3", "command")
    out["failed"] = call("script.run", workspaceId=w, scriptId=fails)
    out["oneOffArchived"] = [hide(call("script.get", workspaceId=w, scriptId=fails)), [s["name"] for s in call("script.list", workspaceId=w)["scripts"]]]
    slow = mk("slow", "echo start; sleep 5", "command", purpose="saved")
    t0 = time.time()
    out["timeout"] = call("script.run", workspaceId=w, scriptId=slow, timeout=1.5)
    out["timeoutFast"] = time.time() - t0 < 4
    out["timeoutStatus"] = hide(call("script.status", workspaceId=w, scriptId=slow))
    out["timeoutLastRun"] = hide(call("script.get", workspaceId=w, scriptId=slow).get("lastRun"))
    sub.events(0.3)
    # ---- services ----
    web = mk("web", "echo serving at http://localhost:5173/app; sleep 30", "service")
    started = call("script.start", workspaceId=w, scriptId=web)
    out["start"] = [sorted(started), started["ok"], started["scriptId"]]
    running = wait_status(web, "running")
    time.sleep(0.5)
    out["running"] = hide(call("script.status", workspaceId=w, scriptId=web))
    again = call("script.start", workspaceId=w, scriptId=web)
    out["startAgain"] = again.get("runId") == started["runId"]
    out["runService"] = call("script.run", workspaceId=w, scriptId=web)
    out["stop"] = call("script.stop", workspaceId=w, scriptId=web)
    out["stopped"] = hide(call("script.status", workspaceId=w, scriptId=web))
    out["stopAgain"] = call("script.stop", workspaceId=w, scriptId=web)
    evs = [e["event"] for e in sub.events(0.5)]
    states = [e["data"]["status"] for e in evs if e["type"] == "script:state" and e["data"]["scriptId"] == web]
    outputs = [e["data"] for e in evs if e["type"] == "script:output" and e["data"]["scriptId"] == web]
    joined = b"".join(base64.b64decode(o["chunk"]) for o in outputs).decode()
    out["serviceEvents"] = [states, joined, sorted(outputs[0]) if outputs else None, outputs[0]["startOffset"] if outputs else None]
    out["serviceOutput"] = call("script.output", workspaceId=w, scriptId=web)
    quick = mk("quick", "echo quick", "service")
    call("script.start", workspaceId=w, scriptId=quick)
    wait_status(quick, "exited")
    time.sleep(0.5)
    evs = [e["event"] for e in sub.events(0.5)]
    out["tooFast"] = [[e["data"]["status"] for e in evs if e["type"] == "script:state" and e["data"]["scriptId"] == quick],
                      re.sub(r"\(\d+ms\)", "(Nms)", "".join(base64.b64decode(e["data"]["chunk"]).decode() for e in evs if e["type"] == "script:output" and e["data"]["scriptId"] == quick and "runId" not in e["data"])),
                      hide(call("script.status", workspaceId=w, scriptId=quick))]
    long = mk("long", "sleep 30", "service")
    first = call("script.start", workspaceId=w, scriptId=long)["runId"]
    wait_status(long, "running")
    sub.events(0.3)
    restarted = call("script.restart", workspaceId=w, scriptId=long)
    wait_status(long, "running")
    evs = [e["event"] for e in sub.events(0.5)]
    out["restart"] = [sorted(restarted), restarted["runId"] != first,
                      [e["data"]["status"] for e in evs if e["type"] == "script:state" and e["data"]["scriptId"] == long]]
    out["removeRunning"] = call("script.remove", workspaceId=w, scriptId=long)
    out["afterRemove"] = call("script.status", workspaceId=w, scriptId=long)
    # ---- Workspace.scriptsRunning ----
    import threading
    sub.events(0.3)
    held = mk("held", "sleep 30", "command", purpose="saved")
    threading.Thread(target=lambda: Conn(sock).call("script.run", {"workspaceId": w, "scriptId": held}), daemon=True).start()
    wait_status(held, "running")
    during = call("workspace.get", workspaceId=w)["workspace"].get("scriptsRunning")
    call("script.stop", workspaceId=w, scriptId=held)
    time.sleep(0.5)
    after = call("workspace.get", workspaceId=w)["workspace"].get("scriptsRunning")
    flips = [e["event"]["data"] for e in sub.events(0.5) if e["event"]["type"] == "workspace:scriptsRunning-changed"]
    out["scriptsRunning"] = [during, after, [hide(f) for f in flips]]
    out["errors"] = {
        "startUnknown": call("script.start", workspaceId=w, scriptId="nope"),
        "stopUnknown": call("script.stop", workspaceId=w, scriptId="nope"),
        "statusUnknown": call("script.status", workspaceId=w, scriptId="nope"),
        "outputUnknown": call("script.output", workspaceId=w, scriptId="nope"),
        "runNoWorkspace": call("script.run", scriptId=echo),
        "noOutputYet": call("script.output", workspaceId=w, scriptId=web) if False else call("script.output", workspaceId=w, scriptId=mk("never", "true", "command", purpose="saved")),
        "noOutputYetPage": call("script.output", workspaceId=w, scriptId="never-id", paginate=True),
        "noOutputYetCursor": hide(call("script.output", workspaceId=w, scriptId="never-id", cursor=True)),
    }
    print(json.dumps(out))


if __name__ == "__main__":
    main()

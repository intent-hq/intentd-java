#!/usr/bin/env python3
"""specialist.* over the Unix socket. Args: sock, scratch dir. Prints one JSON line.

Expects INTENTD_USER_SPECIALISTS_DIR and CLAUDE_CONFIG_DIR in the daemon's environment (temp folders).
"""
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def main():
    sock, scratch = sys.argv[1], sys.argv[2]
    c = Conn(sock)
    err = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]
    call = lambda m, **p: err(c.call(m, p))
    user = os.environ["INTENTD_USER_SPECIALISTS_DIR"]
    claude = os.path.join(os.environ["CLAUDE_CONFIG_DIR"], "agents")
    os.makedirs(claude, exist_ok=True)
    with open(os.path.join(claude, "helper.md"), "w") as h:
        h.write("---\nname: helper\ndescription: Helps\nmodel: sonnet\ntools: [Read]\n---\nDo help.\n")
    hide = lambda v: json.loads(json.dumps(v).replace(user, "<user>").replace(claude, "<claude>"))
    out = {}
    listed = call("specialist.list")
    out["list"] = [[s["id"] for s in listed["specialists"]], listed["nextToken"], sorted(listed["specialists"][1]), [s["source"] for s in listed["specialists"]]]
    out["paged"] = [[s["id"] for s in call("specialist.list", limit=3)["specialists"]], call("specialist.list", limit=3)["nextToken"] is not None]
    out["imported"] = hide(call("specialist.get", id="helper"))
    out["create"] = hide(call("specialist.create", id="developer", spec={"name": "My \"Dev\"", "description": "line\nbreak", "model": "gpt-5", "behaviorPrompt": "Do it.", "modelOptions": [{"provider": "codex", "model": "gpt-5", "hint": "h"}]}))
    out["file"] = open(os.path.join(user, "developer.md")).read()
    got = call("specialist.get", id="developer")["specialist"]
    out["override"] = [got["source"], got["isCustomized"], sorted(got["bundled"]), got.get("icon")]
    out["edit"] = hide(call("specialist.edit", id="developer", scope="user", spec={"name": "D2", "hidden": True, "teamAgents": ["pr-reviewer"]}))
    out["delete"] = [call("specialist.delete", id="developer", scope="user"), os.path.exists(os.path.join(user, "developer.md"))]
    out["errors"] = {
        "badId": call("specialist.get", id="a/b"),
        "unknown": call("specialist.get", id="nope"),
        "bundledScope": call("specialist.create", id="x", spec={}, scope="bundled"),
        "badScope": call("specialist.delete", id="x", scope="team"),
        "exists": [call("specialist.create", id="dup", spec={}), call("specialist.create", id="dup", spec={})][1],
        "compound": call("specialist.create", id="y", spec={"model": "codex:gpt-5"}),
        "badRole": call("specialist.create", id="y", spec={"role": "boss"}),
        "importedEdit": call("specialist.edit", id="helper", scope="user", spec={}),
        "noSpec": call("specialist.create", id="z"),
        "badProvider": call("specialist.list", provider="nope"),
        "missingEdit": call("specialist.edit", id="nope", scope="user", spec={}),
    }
    print(json.dumps(out))


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""script.create / list / get / archive / restore / remove over the Unix socket. Args: sock, scratch dir. Prints one JSON line."""
import json
import os
import re
import subprocess
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def main():
    sock, scratch = sys.argv[1], sys.argv[2]
    repo = os.path.join(scratch, "srepo")
    subprocess.run(["git", "init", "-q", "-b", "main", repo], check=True)
    os.makedirs(os.path.join(repo, ".intent"))
    with open(os.path.join(repo, ".intent", "config.json"), "w") as h:
        json.dump({"scripts": [{"name": "dev", "command": "npm run dev", "mode": "service", "category": "dev", "autoStart": False},
                               {"name": "test", "command": "npm test", "mode": "command", "env": {"CI": "1"}}]}, h)
    subprocess.run(["git", "-C", repo, "add", "."], check=True)
    subprocess.run(["git", "-C", repo, "-c", "user.name=p", "-c", "user.email=p@x", "commit", "-q", "-m", "root"], check=True)
    c = Conn(sock)
    err = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]
    call = lambda m, **p: err(c.call(m, p))
    ws = c.call("workspace.create", {"repositoryPath": repo, "branch": "scripts", "skipBaseRefresh": True})["result"]["workspace"]
    w = ws["id"]
    ids = {}

    def hide(v):
        text = json.dumps(v).replace(w, "<ws>")
        for name, sid in ids.items():
            text = text.replace(sid, "<" + name + ">")
        text = re.sub(r'"(createdAt|updatedAt|archivedAt)": "[^"]+"', r'"\1": "<t>"', text)
        text = re.sub(r'\\"created_at\\":\\"[^\\]+\\"', r'\\"created_at\\":\\"<t>\\"', text)
        return json.loads(text)

    out = {}
    boot = call("script.list", workspaceId=w)
    for s in boot["scripts"]:
        ids[s["name"]] = s["id"]
    boot["scripts"].sort(key=lambda s: s["name"])
    out["bootstrap"] = hide(boot)
    out["bootstrapOnce"] = len(call("script.list", workspaceId=w)["scripts"])
    made = call("script.create", workspaceId=w, name="lint", command="eslint .", mode="command", cwd="web", env={"B": "2", "A": "1"}, scriptId="lint-1")
    ids["lint"] = "lint-1"
    out["create"] = hide(made)
    svc = call("script.create", workspaceId=w, name="api", command="x" * 200 + "é", mode="service", autoStart=True, scriptId="api-1")
    ids["api"] = "api-1"
    out["service"] = hide(svc)
    out["update"] = hide(call("script.create", workspaceId=w, name="lint2", command="eslint src", mode="command", scriptId="lint-1"))
    out["summary"] = hide(call("script.list", workspaceId=w, view="summary", limit=2))
    nxt = call("script.list", workspaceId=w, view="summary", limit=2)["nextCursor"]
    out["summaryNext"] = sorted(s["name"] for s in call("script.list", workspaceId=w, view="summary", limit=2, cursor=nxt)["scripts"])
    page = call("script.list", workspaceId=w, limit=1)
    rest = call("script.list", workspaceId=w, limit=10, cursor=page["nextCursor"])["scripts"]
    out["fullPaged"] = [len(page["scripts"]), "nextCursor" in page, sorted(s["name"] for s in page["scripts"] + rest), [s["name"] for s in rest][-2:]]
    out["get"] = hide(call("script.get", workspaceId=w, scriptId="lint-1"))
    out["archive"] = hide(call("script.archive", workspaceId=w, scriptIds=["lint-1", "api-1", "nope", "lint-1"]))
    out["afterArchive"] = [sorted(s["name"] for s in call("script.list", workspaceId=w)["scripts"]), call("script.get", workspaceId=w, scriptId="lint-1")]
    out["restore"] = hide(call("script.restore", workspaceId=w, scriptIds=["lint-1"]))
    out["remove"] = [hide(call("script.remove", workspaceId=w, scriptId="lint-1")), call("script.remove", workspaceId=w, scriptId="lint-1")]
    out["errors"] = {
        "noName": call("script.create", workspaceId=w, command="x", mode="command"),
        "badMode": call("script.create", workspaceId=w, name="a", command="x", mode="daemon"),
        "badPurpose": call("script.create", workspaceId=w, name="a", command="x", mode="command", purpose="forever"),
        "oneOffService": call("script.create", workspaceId=w, name="a", command="x", mode="service", purpose="oneOff"),
        "absoluteCwd": call("script.create", workspaceId=w, name="a", command="x", mode="command", cwd="/etc"),
        "longName": call("script.create", workspaceId=w, name="n" * 5000, command="x", mode="command"),
        "remoteAuthor": call("script.create", workspaceId=w, name="a", command="x", mode="command", remoteAuthor={}),
        "badView": call("script.list", workspaceId=w, view="all"),
        "badLimit": call("script.list", workspaceId=w, view="summary", limit=201),
        "badCursor": call("script.list", workspaceId=w, view="summary", cursor="x"),
        "archivedList": call("script.list", workspaceId=w, archive="all"),
        "noIds": call("script.archive", workspaceId=w, scriptIds=[]),
        "missingIds": call("script.archive", workspaceId=w),
        "getUnknown": call("script.get", workspaceId=w, scriptId="nope"),
        "badOffset": call("script.get", workspaceId=w, scriptId="api-1", commandOffset=0),
        "otherWorkspace": call("script.create", workspaceId="other", name="a", command="x", mode="command", scriptId="api-1"),
    }
    print(json.dumps(out))


if __name__ == "__main__":
    main()

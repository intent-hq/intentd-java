#!/usr/bin/env python3
"""repo.list / repo.remove over the Unix socket. Args: sock, scratch dir, data dir. Prints one JSON line.

Must run before any other repo.list call in the daemon's life: the first call starts the registry sync.
"""
import json
import os
import sqlite3
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def main():
    sock, scratch, data = sys.argv[1], sys.argv[2], sys.argv[3]
    root = os.environ["INTENTD_WORKSPACES_DIR"]
    repo = os.path.join(scratch, "known")
    subprocess.run(["git", "init", "-q", "-b", "main", repo], check=True)
    subprocess.run(["git", "-C", repo, "-c", "user.name=p", "-c", "user.email=p@x", "commit", "-q", "--allow-empty", "-m", "root"], check=True)
    c = Conn(sock)
    err = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]
    call = lambda m, **p: err(c.call(m, p))
    mine = lambda: [r for r in call("repo.list")["repos"] if r["path"] in (repo, stale)]
    stale = os.path.join(root, "old-ws", "checkout")
    db = sqlite3.connect(os.path.join(data, "intentd.db"))
    db.execute("INSERT INTO known_repo VALUES (?, 'checkout', NULL, '2020-01-01T00:00:00Z', '2020-01-01T00:00:00Z')", (stale,))
    db.commit()
    db.close()
    out = {}
    call("workspace.create", repositoryPath=repo, branch="k1", skipBaseRefresh=True)
    first = [r for r in call("repo.list")["repos"] if r["path"] == repo]
    out["registered"] = [{**r, "path": r["path"].replace(scratch, "<scratch>").replace(root, "<root>"),
                          "addedAt": r["addedAt"] == r["lastUsedAt"], "lastUsedAt": r["lastUsedAt"].endswith("Z")} for r in first]
    time.sleep(1.0)
    out["staleSwept"] = [r["path"] == repo for r in mine()]
    added = first[0]["addedAt"] if first and first[0]["path"] == repo else None
    call("workspace.create", repositoryPath=repo, branch="k2", skipBaseRefresh=True)
    again = mine()
    out["reused"] = [len(again), again[0]["addedAt"] == added, again[0]["lastUsedAt"] > added] if again else again
    out["remove"] = [call("repo.remove", path=repo), call("repo.remove", path=repo), [r["path"] for r in mine()]]
    out["errors"] = {"noPath": call("repo.remove"), "badPath": call("repo.remove", path=5)}
    print(json.dumps(out))


if __name__ == "__main__":
    main()

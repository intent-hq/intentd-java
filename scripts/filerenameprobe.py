#!/usr/bin/env python3
"""Renames in the workspace file watcher (intentd events/watcher.rs: notify's Modify(Name) is action "rename", on
file:changed, for both the old and the new path) on a second daemon of the binary under test: a rename in place, a
move into a subdirectory, a directory rename (its files are watched under the new name), a move out of the checkout
(old path only) and a move in (new path only). Args: binary, scratch dir."""
import json
import os
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import res  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    binary = os.path.abspath(binary)
    log = open(os.path.join(scratch, "daemon.log"), "w")
    genv = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}
    repo = os.path.join(scratch, "repo")
    subprocess.run(["git", "init", "-q", "-b", "main", repo], env=genv, check=True)
    with open(os.path.join(repo, "README.md"), "w") as f:
        f.write("watch\n")
    with open(os.path.join(repo, ".gitignore"), "w") as f:
        f.write("secret.txt\nbuildout/\n")
    subprocess.run(["git", "-C", repo, "add", "."], env=genv, check=True)
    subprocess.run(["git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", "init"], env=genv, check=True)
    d = os.path.join(scratch, "d")
    os.makedirs(os.path.join(d, "home"), exist_ok=True)
    env = dict(os.environ)
    env.pop("GIT_CONFIG_PARAMETERS", None)
    env.update({"PATH": "/usr/bin:/bin", "HOME": os.path.join(d, "home"), "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"),
                "GIT_CONFIG_GLOBAL": "/dev/null"})
    proc, sock = start(binary, d, env, log)
    out = {}
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["file:created", "file:changed", "file:deleted", "workspace:setup:completed"]})
        ws = call("workspace.create", title="Watch", repositoryPath=repo)["workspace"]
        root = ws.get("worktreePath") or ws.get("path") or repo
        wid = ws["id"]
        deadline = time.time() + 30
        while time.time() < deadline:
            if any(e["event"]["type"] == "workspace:setup:completed" for e in sub.events(0.3)):
                break
        time.sleep(1.5)

        def collect(seconds=1.5):
            got = []
            end = time.time() + seconds
            while time.time() < end:
                for e in sub.events(0.2):
                    ev = e["event"]
                    if ev["type"].startswith("file:") and ev.get("workspaceId") == wid:
                        data = ev["data"]
                        got.append([ev["type"], data.get("path"), data.get("action")] + ([data.get("affectedCount"), data.get("creates")] if data.get("burst") else []))
            return sorted(got)

        def write(rel, text="x\n"):
            p = os.path.join(root, rel)
            os.makedirs(os.path.dirname(p), exist_ok=True)
            with open(p, "w") as f:
                f.write(text)

        write("a.txt")
        write("sub/keep.txt")
        collect()
        os.rename(os.path.join(root, "a.txt"), os.path.join(root, "b.txt"))
        out["renameInPlace"] = collect()
        os.rename(os.path.join(root, "b.txt"), os.path.join(root, "sub", "b.txt"))
        out["moveIntoSubdir"] = collect()
        os.rename(os.path.join(root, "sub"), os.path.join(root, "moved"))
        out["renameDir"] = collect()
        write("moved/keep.txt", "changed\n")
        out["writeInMovedDir"] = collect()
        outside = os.path.join(scratch, "outside")
        os.makedirs(outside)
        os.rename(os.path.join(root, "moved", "b.txt"), os.path.join(outside, "b.txt"))
        out["moveOut"] = collect()
        os.rename(os.path.join(outside, "b.txt"), os.path.join(root, "back.txt"))
        out["moveIn"] = collect()
        root_len = len(root) + 1
        text = json.dumps(out).replace(root + "/", "ROOT/")
        out = json.loads(text)
    finally:
        stop(binary, d, proc)
    print(json.dumps(out))


if __name__ == "__main__":
    main()

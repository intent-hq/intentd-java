#!/usr/bin/env python3
"""The workspace file watcher (protocol 06-events.md "file" row; intentd events/watcher.rs and registry.rs) on a
second daemon of the binary under test: a workspace's checkout is watched once its setup completes, and changes
become file:created / file:changed / file:deleted events with data.{path, relativePath, action} (the system actor),
debounced per path. Proves: create, modify and delete of a file (a quick create+write reads as one create); a new
directory's files are seen; git-ignored files (.gitignore, info/exclude, the defaults like *.log) and noise
directories (node_modules) are dropped, and a .gitignore edit applies at once; more than 100 changed files collapse
into one burst summary per directory; an archived workspace is not watched, and an unarchived one again.
Args: binary, scratch dir."""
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

        write("notes.txt")
        out["create"] = collect()
        write("notes.txt", "more\n")
        out["modify"] = collect()
        os.remove(os.path.join(root, "notes.txt"))
        out["delete"] = collect()
        os.makedirs(os.path.join(root, "src"))
        time.sleep(0.5)
        os.makedirs(os.path.join(root, "src", "deep"))
        time.sleep(0.5)
        write("src/deep/a.rs")
        out["newDir"] = collect()
        write("secret.txt")
        write("app.log")
        write("node_modules/pkg/index.js")
        write("buildout/x.o")
        write("kept.txt")
        out["ignored"] = collect()
        write(".gitignore", "secret.txt\nbuildout/\nkept2.txt\n")
        collect(1.0)
        write("kept2.txt")
        write("other.txt")
        out["ruleEdit"] = collect()
        os.makedirs(os.path.join(root, "many"))
        time.sleep(0.5)
        for i in range(150):
            write("many/f%03d.txt" % i)
        got = collect(3.0)
        bursts = [g for g in got if len(g) == 5]
        out["burst"] = [len(bursts) > 0, sum(g[3] for g in bursts) + sum(1 for g in got if len(g) == 3 and g[1].startswith("many/")),
                        sorted({g[1] for g in bursts}), sorted({g[0] for g in bursts}), len(got) < 20]
        out["archive"] = []
        call("workspace.archive", workspaceId=wid)
        time.sleep(1.0)
        write("while-archived.txt")
        out["archive"].append(collect())
        call("workspace.unarchive", workspaceId=wid)
        time.sleep(1.5)
        write("after-unarchive.txt")
        out["archive"].append(collect())
    finally:
        stop(binary, d, proc)
    print(json.dumps(out))


if __name__ == "__main__":
    main()

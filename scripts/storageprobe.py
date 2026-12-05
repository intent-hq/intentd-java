#!/usr/bin/env python3
"""storage.* (intentd fe875285d; PROTOCOL §5.61) on a second daemon of the binary under test. The OS temp roots are
replaced by a scratch folder (INTENTD_TEST_STORAGE_TEMP_ROOTS, a Java-only seam), so nothing outside the scratch folder
is ever listed or deleted. Seeded: a stale intentd-test-* temp folder (Tier 1), an idle workspace's untracked
node_modules (Tier 4) next to its git-tracked build/ (protected), an archived workspace with uncommitted work whose
untracked target/ is Tier 3 while the folder itself is protected, a recently active workspace (never listed), and an
orphaned clean, pushed clone (Tier 5). Four disk samples give a consumption rate. storage.delete removes chosen items
and logs them; storage.runCleanup plans without deleting on dryRun and deletes up to the free-space target.
Args: binary, scratch dir."""
import json
import os
import sqlite3
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import res  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402

GENV = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}


def git(*a, cwd):
    return subprocess.run(["git", "-C", cwd] + list(a), env=GENV, capture_output=True, text=True)


def blob(path, size):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "wb") as f:
        f.write(b"x" * size)


def age(path, hours):
    t = time.time() - hours * 3600
    os.utime(path, (t, t))


def make_repo(path, files):
    subprocess.run(["git", "init", "-q", "-b", "main", path], env=GENV, check=True)
    for name, data in files.items():
        full = os.path.join(path, name)
        os.makedirs(os.path.dirname(full), exist_ok=True)
        open(full, "w").write(data)
    git("add", ".", cwd=path)
    git("-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", "init", cwd=path)


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    binary = os.path.abspath(binary)
    d = os.path.join(scratch, "d")
    os.makedirs(os.path.join(d, "home"), exist_ok=True)
    faketmp = os.path.join(scratch, "faketmp")
    os.makedirs(faketmp, exist_ok=True)
    wsroot = os.path.join(d, "workspaces")
    env = dict(os.environ)
    env.update({"PATH": "/usr/bin:/bin", "HOME": os.path.join(d, "home"), "INTENTD_WORKSPACES_DIR": wsroot,
                "INTENTD_FILE_WATCH": "0", "INTENTD_TEST_STORAGE_TEMP_ROOTS": faketmp})
    env.pop("INTENTD_TCP_PORT", None)
    log = open(os.path.join(scratch, "daemon.log"), "w")
    out = {}
    ids = {}
    repo = os.path.join(scratch, "repo")
    make_repo(repo, {"README.md": "storage\n", "build/tracked.txt": "tracked\n"})
    proc, sock = start(binary, d, env, log)
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        raw = lambda m, **p: Conn(sock).call(m, p)
        err = lambda r: [r["error"]["code"], r["error"]["message"]] if "error" in r else r.get("result")
        out["errors"] = [err(raw("storage.status", rangeHours=0)), err(raw("storage.status", rangeHours=721)),
                         err(raw("storage.status", rangeHours="x")), err(raw("storage.scan", force="y")),
                         err(raw("storage.delete")), err(raw("storage.delete", itemIds=[])),
                         err(raw("storage.delete", itemIds=[1])), err(raw("storage.runCleanup", dryRun="x")),
                         err(raw("storage.runCleanup", includeArchivedWorkspaces=1))]
        out["settings"] = [call("settings.get", path=p)["value"] for p in (
            "storage.autoCleanupEnabled", "storage.lowSpaceThresholdGb", "storage.targetFreeSpaceGb",
            "storage.predictHorizonHours", "storage.idleArtifactAgeHours", "storage.autoCleanupIncludeArchivedWorkspaces")]
        out["settingRange"] = err(raw("settings.update", changes=[{"path": "storage.lowSpaceThresholdGb", "value": 0}]))[0]

        def make_ws(title):
            w = call("workspace.create", title=title, repositoryPath=repo)["workspace"]
            ids[title.upper()] = w["id"]
            return w["id"], w.get("worktreePath")

        active, active_wt = make_ws("Active")
        blob(os.path.join(active_wt, "target", "active.bin"), 256 * 1024)
        idle, idle_wt = make_ws("Idle")
        blob(os.path.join(idle_wt, "node_modules", "pkg", "index.js"), 128 * 1024)
        blob(os.path.join(idle_wt, "build", "out.bin"), 128 * 1024)
        dirty, dirty_wt = make_ws("Dirty")
        call("workspace.archive", workspaceId=dirty)
        dirty_wt = call("workspace.get", workspaceId=dirty)["workspace"].get("worktreePath") or dirty_wt
        if dirty_wt and os.path.isdir(dirty_wt):
            open(os.path.join(dirty_wt, "uncommitted.rs"), "w").write("fn main() {}\n")
            blob(os.path.join(dirty_wt, "target", "debug", "app"), 192 * 1024)
        out["layout"] = [os.path.relpath(p, wsroot).split(os.sep)[0] == i for p, i in ((active_wt, active), (idle_wt, idle))]
        # An orphaned folder (no workspace row) holding a clean clone whose HEAD is on its remote: Tier 5.
        bare = os.path.join(scratch, "origin.git")
        subprocess.run(["git", "clone", "-q", "--bare", repo, bare], env=GENV, check=True)
        orphan = os.path.join(wsroot, "orphan-ws")
        subprocess.run(["git", "clone", "-q", bare, os.path.join(orphan, "repo")], env=GENV, check=True)
        blob(os.path.join(orphan, "repo", ".git", "objects", "pack", "fill.bin"), 96 * 1024)
        # Temp roots: a stale Intent folder (listed), a fresh one and a foreign one (not listed).
        blob(os.path.join(faketmp, "intentd-test-stale", "f.bin"), 16 * 1024)
        age(os.path.join(faketmp, "intentd-test-stale"), 2)
        blob(os.path.join(faketmp, "intentd-test-fresh", "f.bin"), 16 * 1024)
        blob(os.path.join(faketmp, "someone-else", "f.bin"), 16 * 1024)
        age(os.path.join(faketmp, "someone-else"), 2)
    finally:
        stop(binary, d, proc)
    # The idle workspace's last activity is two days old; four samples show 1 GiB/h being used.
    db = sqlite3.connect(os.path.join(d, "intentd.db"))
    old = (datetime.now(timezone.utc) - timedelta(days=2)).strftime("%Y-%m-%dT%H:%M:%SZ")
    db.execute("UPDATE workspace SET last_activity = ?, updated_at = ? WHERE id = ?", (old, old, idle))
    now = datetime.now(timezone.utc)
    for i in range(3, -1, -1):
        ts = (now - timedelta(minutes=15 * i)).strftime("%Y-%m-%dT%H:%M:%S.000000000Z")
        avail = 20 * 1024 ** 3 - (3 - i) * 256 * 1024 ** 2
        db.execute("INSERT OR REPLACE INTO disk_space_sample (sampled_at, available_bytes, total_bytes, mount_point) VALUES (?, ?, ?, '/')",
                   (ts, avail, 100 * 1024 ** 3))
    db.commit()
    db.close()
    proc, sock = start(binary, d, env, log)
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        raw = lambda m, **p: Conn(sock).call(m, p)
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["storage:updated", "storage:cleanup-completed"]})
        sub.events(0.2)
        # The boot tick adds a real sample of this host; drop it so the rate is the seeded one.
        time.sleep(1.0)
        db = sqlite3.connect(os.path.join(d, "intentd.db"), timeout=10)
        db.execute("DELETE FROM disk_space_sample WHERE total_bytes != ?", (100 * 1024 ** 3,))
        db.commit()
        db.close()
        out["scan"] = call("storage.scan", force=True)
        status = None
        for _ in range(100):
            s = call("storage.status", rangeHours=24)
            if s["inventory"]["scannedAt"] and not s["inventory"]["scanning"]:
                status = s
                break
            time.sleep(0.2)
        inv = status["inventory"]
        items = inv["items"]
        rel = lambda p: os.path.relpath(p, scratch)
        out["items"] = sorted([i["tier"], i["category"], i["artifactType"], i["autoEligible"], rel(i["path"]).replace(idle, "IDLE").replace(dirty, "DIRTY")]
                              for i in items)
        out["protected"] = [inv["protectedDirtyCount"] >= 1, inv["protectedTrackedCount"] >= 1, inv["activeWorkspacesBytes"] > 0]
        out["neverListed"] = [any(active in i["path"] for i in items), any(i["artifactType"] == "build" for i in items),
                              any("someone-else" in i["path"] or "intentd-test-fresh" in i["path"] for i in items)]
        out["shape"] = [sorted(status), sorted(inv), sorted(items[0]) if items else None, sorted(status["rate"]),
                        [c["category"] for c in inv["byCategory"]] == sorted({i["category"] for i in items}, key=lambda c: (-sum(i["bytes"] for i in items if i["category"] == c), c))]
        hist = [h for h in status["history"]]
        out["rate"] = [len([h for h in hist if h["totalBytes"] == 100 * 1024 ** 3]), status["rate"]["consumptionBytesPerSec"] > 100_000,
                       isinstance(status["rate"]["predictedTimeToFullSecs"], int), hist[0]["consumptionBytesPerSec"],
                       status["volume"] is not None and status["volume"]["totalBytes"] > 0]
        evs = [e["event"] for e in sub.events(0.5)]
        out["scanEvent"] = [[e["type"], e.get("workspaceId") or "", sorted(e["data"])] for e in evs if e["type"] == "storage:updated"][:1]
        # Dry run with a target this disk cannot meet: a plan, nothing removed.
        call("settings.update", changes=[{"path": "storage.targetFreeSpaceGb", "value": 1000}])
        dry = call("storage.runCleanup", dryRun=True)
        stale = os.path.join(faketmp, "intentd-test-stale")
        out["dryRun"] = [dry["dryRun"], len(dry["deleted"]) >= 1, os.path.isdir(stale), dry["remainingAvailableBytes"] > 0]
        tmp_item = next(i for i in items if i["category"] == "os_temp")
        target_item = next(i for i in items if i["category"] == "build_artifact" and i["artifactType"] == "target")
        dele = call("storage.delete", itemIds=[tmp_item["id"], target_item["id"], "st-0000000000000000"])
        out["delete"] = [len(dele["deleted"]), [f["error"] for f in dele["failed"]], dele["totalBytesFreed"] > 0,
                         os.path.exists(stale), os.path.exists(target_item["path"]),
                         os.path.exists(os.path.join(os.path.dirname(target_item["path"]), "uncommitted.rs"))]
        evs = [e["event"] for e in sub.events(0.5)]
        out["deleteEvents"] = [[e["type"], e["data"].get("trigger"), e["data"].get("itemsDeleted")] for e in evs]
        after = call("storage.status")
        out["log"] = sorted([c["category"], c["tier"], c["trigger"], c["bytesFreed"] > 0] for c in after["recentCleanups"])
        out["afterItems"] = sorted(i["category"] for i in after["inventory"]["items"])
        # A live pass, archived workspaces included, deletes the rest in priority order.
        run = call("storage.runCleanup", includeArchivedWorkspaces=True)
        out["runCleanup"] = [run["dryRun"], sorted(rel(d["path"]).replace(idle, "IDLE") for d in run["deleted"]),
                             os.path.exists(os.path.join(idle_wt, "node_modules")), os.path.exists(os.path.join(idle_wt, "build", "tracked.txt")),
                             os.path.exists(orphan)]
        out["finalLog"] = sorted(c["trigger"] for c in call("storage.status")["recentCleanups"])
    finally:
        stop(binary, d, proc)
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()

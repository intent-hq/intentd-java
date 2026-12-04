#!/usr/bin/env python3
"""The event retention sweep (intentd retention.rs run_retention_tick, event_repo.rs delete_ephemeral_events_before) on a
second daemon of the binary under test, its first tick moved to 1 s (INTENTD_RETENTION_FIRST_TICK_MS): with
events.streamRetentionHours 24, events older than that of the ephemeral families (file:*, agent:stream:*, host:exec:*,
workspace:updated, agent:idle, ...) and agent:tool:call events older than 6 h are deleted; lifecycle events of any age,
recent ephemeral events, a 2-hour-old tool call and a type that only starts like a family (filesystem:x) stay. With 0 the
sweep deletes nothing. Args: binary, scratch dir."""
import json
import os
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import res  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402

ROWS = [("old-file", "file:changed", 48), ("old-stream", "agent:stream:delta", 48), ("old-exec", "host:exec:stdout", 48),
        ("old-updated", "workspace:updated", 48), ("old-idle", "agent:idle", 48), ("old-created", "workspace:created", 48),
        ("old-note", "note:created", 48), ("new-file", "file:changed", 1), ("old-tool", "agent:tool:call", 7),
        ("recent-tool", "agent:tool:call", 2), ("old-lookalike", "filesystem:x", 48), ("old-queue", "agent:queue:updated", 48)]


def iso(hours_ago):
    return (datetime.now(timezone.utc) - timedelta(hours=hours_ago)).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def seed(db, prefix):
    con = sqlite3.connect(db)
    for name, kind, age in ROWS:
        con.execute("INSERT INTO event (id, workspace_id, timestamp, event_type, actor, data_json) VALUES (?, 'ws-ret', ?, ?, '{}', '{}')",
                    (prefix + name, iso(age), kind))
    con.commit()
    con.close()


def left(db, prefix):
    con = sqlite3.connect(db)
    names = sorted(r[0][len(prefix):] for r in con.execute("SELECT id FROM event WHERE id LIKE ?", (prefix + "%",)))
    con.close()
    return names


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    binary = os.path.abspath(binary)
    log = open(os.path.join(scratch, "daemon.log"), "w")
    d = os.path.join(scratch, "d")
    os.makedirs(os.path.join(d, "home"), exist_ok=True)
    env = dict(os.environ)
    env.update({"PATH": "/usr/bin:/bin", "HOME": os.path.join(d, "home"), "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"),
                "INTENTD_FILE_WATCH": "0"})
    db = os.path.join(d, "intentd.db")
    out = {}
    proc, sock = start(binary, d, env, log)
    res(Conn(sock).call("settings.update", {"changes": [{"path": "events.streamRetentionHours", "value": 0}]}))
    stop(binary, d, proc)
    seed(db, "a-")
    env["INTENTD_RETENTION_FIRST_TICK_MS"] = "1000"
    proc, sock = start(binary, d, env, log)
    time.sleep(3)
    out["disabled"] = left(db, "a-")
    res(Conn(sock).call("settings.update", {"changes": [{"path": "events.streamRetentionHours", "value": 24}]}))
    stop(binary, d, proc)
    proc, sock = start(binary, d, env, log)
    time.sleep(3)
    out["swept"] = left(db, "a-")
    stop(binary, d, proc)
    print(json.dumps(out))


if __name__ == "__main__":
    main()

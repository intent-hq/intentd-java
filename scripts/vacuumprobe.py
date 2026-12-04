#!/usr/bin/env python3
"""Incremental auto-vacuum (intentd intent-store lib.rs create_database_file / activate_incremental_vacuum /
incremental_vacuum_chunk, retention.rs run_incremental_vacuum_drain) on a second daemon of the binary under test:
a new database is created in incremental mode; a database still in NONE mode is converted at startup by one VACUUM,
and its message search index still finds earlier messages; the retention tick releases freed pages in paced chunks
until the freelist is empty. Args: binary, scratch dir."""
import json
import os
import sqlite3
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import res  # noqa: E402
from workersprobe import fake_toolchain  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402


def pragma(db, name):
    con = sqlite3.connect(db, timeout=30)
    try:
        return con.execute("PRAGMA " + name).fetchone()[0]
    finally:
        con.close()


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    binary = os.path.abspath(binary)
    d = os.path.join(scratch, "d")
    os.makedirs(os.path.join(d, "home"), exist_ok=True)
    bindir = os.path.join(scratch, "bin")
    fake_toolchain(bindir, os.path.join(scratch, "report"))
    behavior = {"response": "The quokka answer.", "agentInfo": {"name": "@agentclientprotocol/claude-agent-acp", "version": "0.95.0"}}
    env = dict(os.environ)
    env.update({"PATH": bindir + os.pathsep + "/usr/bin:/bin", "HOME": os.path.join(d, "home"),
                "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"), "MOCK_AGENT_BEHAVIOR": json.dumps(behavior),
                "INTENTD_FILE_WATCH": "0"})
    for k in ("INTENTD_TCP_PORT", "MOCK_AGENT_SESSION_MCP", "CLAUDE_CONFIG_DIR", "INTENTD_RETENTION_FIRST_TICK_MS"):
        env.pop(k, None)
    db = os.path.join(d, "intentd.db")
    log_path = os.path.join(scratch, "daemon.log")
    log = open(log_path, "w")
    out = {}
    proc, sock = start(binary, d, env, log)
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        out["newDatabaseMode"] = pragma(db, "auto_vacuum")
        ws = call("workspace.create", title="Vacuum")["workspace"]["id"]
        agent = call("agent.create", workspaceId=ws, provider="claude-code", name="Talker", model="mock-model")["agent"]["id"]
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
        sub.events(0.2)
        for text in ("first about the wombat", "second about the quokka"):
            call("agent.sendMessage", agentId=agent, workspaceId=ws, content=text)
            deadline = time.time() + 60
            done = False
            while time.time() < deadline and not done:
                done = any(e["event"]["type"] == "agent:idle" and e["event"]["data"].get("agentId") == agent for e in sub.events(0.4))
    finally:
        stop(binary, d, proc)
    # Make it a legacy database (NONE mode).
    con = sqlite3.connect(db)
    con.execute("PRAGMA auto_vacuum=NONE")
    con.execute("VACUUM")
    con.close()
    out["legacyMode"] = pragma(db, "auto_vacuum")
    env["INTENTD_RETENTION_FIRST_TICK_MS"] = "6000"
    log = open(log_path, "a")
    proc, sock = start(binary, d, env, log)
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        out["activatedMode"] = pragma(db, "auto_vacuum")
        found = call("search.messages", workspaceId=ws, query="quokka")
        out["searchAfterActivation"] = sorted({m.get("role") for m in found.get("matches", [])}) if isinstance(found, dict) else found
        # Free about 600 pages before the first retention tick.
        con = sqlite3.connect(db, timeout=30)
        con.execute("CREATE TABLE probe_filler (b BLOB)")
        con.executemany("INSERT INTO probe_filler VALUES (?)", [(os.urandom(3000),) for _ in range(800)])
        con.commit()
        con.execute("DROP TABLE probe_filler")
        con.commit()
        con.close()
        before = pragma(db, "freelist_count")
        deadline = time.time() + 40
        while time.time() < deadline and "incremental vacuum released" not in open(log_path).read():
            time.sleep(0.5)
        out["drain"] = [before > 500, pragma(db, "freelist_count")]
    finally:
        stop(binary, d, proc)
    text = open(log_path).read()
    out["log"] = ["auto_vacuum activated: one-time VACUUM converted the database to incremental mode" in text,
                  "incremental vacuum released" in text, "auto_vacuum activation failed" in text]
    print(json.dumps(out))


if __name__ == "__main__":
    main()

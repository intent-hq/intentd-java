#!/usr/bin/env python3
"""Delegation group rehydration at startup (intentd agent_subscriptions.rs rehydrate_delegation_groups, STAB-108,
monorepo#4183) on a second daemon of the binary under test with the mock ACP agent behind a fake npx: an undelivered
after_all group persisted with one child recorded comes back sealed, the other child (finished while the daemon was
down) is reconciled from its session, and the parent gets the one aggregated wake; a group whose parent is gone is
pruned. Args: binary, scratch dir."""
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


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    binary = os.path.abspath(binary)
    d = os.path.join(scratch, "d")
    os.makedirs(os.path.join(d, "home"), exist_ok=True)
    bindir = os.path.join(scratch, "bin")
    fake_toolchain(bindir, os.path.join(scratch, "report"))
    env = dict(os.environ)
    env.update({"PATH": bindir + os.pathsep + "/usr/bin:/bin", "HOME": os.path.join(d, "home"),
                "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"), "MOCK_AGENT_BEHAVIOR": json.dumps({"response": "Noted."}),
                "INTENTD_FILE_WATCH": "0"})
    for k in ("INTENTD_TCP_PORT", "MOCK_AGENT_SESSION_MCP", "CLAUDE_CONFIG_DIR"):
        env.pop(k, None)
    log = open(os.path.join(scratch, "daemon.log"), "w")
    out = {}
    ids = {}
    proc, sock = start(binary, d, env, log)
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        ws = ids["WS"] = call("workspace.create", title="Groups")["workspace"]["id"]
        mk = lambda name: call("agent.create", workspaceId=ws, provider="claude-code", name=name, model="mock-model")["agent"]["id"]
        parent, a, b, gone = mk("Lead"), mk("Alpha"), mk("Beta"), mk("Gone")
        ids.update({"PARENT": parent, "ALPHA": a, "BETA": b, "GONE": gone})
    finally:
        stop(binary, d, proc)
    con = sqlite3.connect(os.path.join(d, "intentd.db"))
    now = "2026-12-04T10:00:00Z"
    con.execute("UPDATE agent_session SET status = 'completed', completion_report = 'Beta finished the docs' WHERE id = ?", (b,))
    con.execute("UPDATE agent_session SET status = 'deleted' WHERE id = ?", (gone,))
    alpha_event = {"type": "agent:idle", "data": {"agentId": a, "agentName": "Alpha"}}
    con.execute("INSERT INTO delegation_group (group_id, workspace_id, parent_agent_id, await_mode, expected_agent_ids, completed_agent_ids,"
                " deleted_agent_ids, sealed, delivered, event_summaries, raw_events, created_at, updated_at)"
                " VALUES (?, ?, ?, 'after_all', ?, ?, '[]', 1, 0, ?, ?, ?, ?)",
                ("grp-live", ws, parent, json.dumps([a, b]), json.dumps([a]), json.dumps(["- Alpha (%s): completed" % a]),
                 json.dumps([alpha_event]), now, now))
    con.execute("INSERT INTO delegation_group (group_id, workspace_id, parent_agent_id, await_mode, expected_agent_ids, completed_agent_ids,"
                " deleted_agent_ids, sealed, delivered, event_summaries, raw_events, created_at, updated_at)"
                " VALUES ('grp-orphan', ?, ?, 'after_all', ?, '[]', '[]', 0, 0, '[]', '[]', ?, ?)",
                (ws, gone, json.dumps([a]), now, now))
    con.commit()
    con.close()
    proc, sock = start(binary, d, env, log)
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        wake = None
        deadline = time.time() + 30
        while time.time() < deadline and wake is None:
            conv = call("agent.getConversation", agentId=parent)["messages"]
            wake = next((m for m in conv if m["role"] == "user" and "[WORKSPACE EVENTS]" in (m["contentBlocks"][0].get("text") or "")), None)
            time.sleep(0.5)
        text = (wake or {}).get("contentBlocks", [{}])[0].get("text") or ""
        out["wake"] = [text.split("\n")[0], "Beta finished the docs" in text, "Alpha" in text]
        rows = sqlite3.connect(os.path.join(d, "intentd.db")).execute("SELECT group_id, delivered FROM delegation_group ORDER BY group_id").fetchall()
        out["rows"] = [list(r) for r in rows]
    finally:
        stop(binary, d, proc)
    text = json.dumps(out)
    for k, v in sorted(ids.items(), key=lambda kv: -len(kv[1])):
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()

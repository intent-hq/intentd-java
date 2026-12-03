#!/usr/bin/env python3
"""settings.* over the Unix socket, for scripts/e2e.sh. Args: socket, data dir. Prints one JSON line."""
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def main():
    c, sub = Conn(sys.argv[1]), Conn(sys.argv[1])
    data = sys.argv[2]
    err = lambda r: r.get("error", {}).get("message")
    sub.call("events.subscribe", {"eventTypes": ["settings:changed"]})
    listed = c.call("settings.list")["result"]
    rows = {r["path"]: r for r in listed["settings"]}
    rev0 = listed["revision"]
    vol = c.call("settings.get", {"path": "notifications.volume"})["result"]
    up = c.call("settings.update", {"changes": [
        {"path": "notifications.volume", "value": 0.25},
        {"path": "agents.maxConcurrent", "value": 3.0},
        {"path": "backgroundAgents.defaultModel", "value": "x"},
        {"path": "userRules", "value": {"global": "be brief"}},
        {"path": "linear.token", "value": "lin_secret"},
    ]})["result"]
    again = c.call("settings.update", {"changes": [{"path": "notifications.volume", "value": 0.25}]})["result"]
    toml = open(os.path.join(data, "config.toml")).read()
    secret_file = json.load(open(os.path.join(data, ".secrets.json")))
    events = [p["event"]["data"] for p in sub.events(0.5)]
    after = {r["path"]: (r["value"], r.get("origin")) for r in c.call("settings.list")["result"]["settings"] if r["path"] in ("notifications.volume", "agents.maxConcurrent", "userRules", "linear.token")}
    reset = c.call("settings.reset", {"path": "notifications.volume"})["result"]
    reset_secret = c.call("settings.reset", {"path": "linear.token"})["result"]
    errors = {
        "unknown": err(c.call("settings.get", {"path": "nope.nope"})),
        "type": err(c.call("settings.update", {"changes": [{"path": "notifications.volume", "value": "loud"}]})),
        "range": err(c.call("settings.update", {"changes": [{"path": "notifications.volume", "value": 7}]})),
        "enum": err(c.call("settings.update", {"changes": [{"path": "logging.level", "value": "chatty"}]})),
        "readOnly": err(c.call("settings.update", {"changes": [{"path": "server.auth.token", "value": "x"}]})),
        "noValue": err(c.call("settings.update", {"changes": [{"path": "notifications.volume"}]})),
        "compound": err(c.call("settings.update", {"changes": [{"path": "model.default", "value": "claude:opus"}]})),
        "placeholder": err(c.call("settings.update", {"changes": [{"path": "linear.token", "value": "********"}]})),
        "days": err(c.call("settings.update", {"changes": [{"path": "workspace.purgeArchivedAfterDays", "value": 1.5}]})),
        "noChanges": err(c.call("settings.update", {})),
    }
    print(json.dumps({
        "count": len(listed["settings"]), "rev0": rev0,
        "volume": {k: rows["notifications.volume"].get(k) for k in ("type", "min", "max", "defaultValue", "value", "origin", "proposable")},
        "token": {k: rows["server.auth.token"].get(k) for k in ("sensitive", "value", "proposable")},
        "memory": {"max": rows["agents.memoryBudgetMb"]["max"] > 0, "default": rows["agents.memoryBudgetMb"]["defaultValue"] > 0},
        "get": sorted(vol), "getDef": vol["definition"]["path"],
        "applied": up["applied"], "rev": up["revision"] - rev0, "again": again["applied"], "againRev": again["revision"] - rev0,
        "toml": [l for l in toml.splitlines() if "volume" in l or "maxConcurrent" in l or l.startswith("[")],
        "secretFile": sorted(secret_file), "events": [[c["path"] for c in e["changes"]] for e in events],
        "after": after, "reset": reset, "resetSecret": reset_secret,
        "errors": errors,
    }))


if __name__ == "__main__":
    main()

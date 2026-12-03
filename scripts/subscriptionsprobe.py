#!/usr/bin/env python3
"""agent.getSubscriptions / cancelSubscriptions: a watcher's watch, statuses, scoped cancel. Args: sock, scratch dir."""
import json, sys, time
import os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn
c = Conn(sys.argv[1]); sub = Conn(sys.argv[1])
sub.call("events.subscribe", {"eventTypes": ["agent:subscriptions-changed"]})
call = lambda m, **p: c.call(m, p)
ws = call("workspace.create", title="Subs")["result"]["workspace"]["id"]
mk = lambda name: call("agent.create", workspaceId=ws, provider="mock", name=name)["result"]["agent"]["id"]
watcher, target, idle = mk("Watcher"), mk("Target"), mk("Idle")
call("agent.sendMessage", agentId=idle, workspaceId=ws, content="quick hello")
time.sleep(2)
call("agent.sendMessage", agentId=target, workspaceId=ws, content="slow-target please")
call("agent.sendMessage", agentId=watcher, workspaceId=ws, content="wsapi-watch now")
got = None
deadline = time.time() + 30
while time.time() < deadline and got is None:
    for e in sub.events(0.3):
        if e["event"]["data"].get("isWaitingForOtherAgents"):
            got = call("agent.getSubscriptions", workspaceId=ws, agentId=watcher)["result"]
            break
names = {watcher: "W", target: "T", idle: "I"}
summary = got and {"subs": [{k: s[k] for k in ("agentName", "actorIds", "eventTypes", "description")} for s in got["subscriptions"]],
                   "statuses": got["agentStatuses"], "agents": [a["name"] for a in got["agents"]],
                   "groups": got["delegationGroups"], "events": got["eventSubscriptions"]}
bad = call("agent.cancelSubscriptions", workspaceId=ws, agentId=watcher, subscriptionId="nope").get("error", {}).get("message")
one = call("agent.cancelSubscriptions", workspaceId=ws, agentId=watcher, subscriptionId=got["subscriptions"][0]["id"]).get("result") if got else None
after = call("agent.getSubscriptions", workspaceId=ws, agentId=watcher)["result"]["subscriptions"]
s = json.dumps({"get": summary, "bad": bad, "one": one, "after": after})
for k, v in names.items():
    s = s.replace(k, v)
print(s)

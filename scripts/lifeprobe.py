#!/usr/bin/env python3
"""agent.rename / agent.update. Args: sock, scratch dir. Prints one JSON line."""
import json
import os
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def main():
    sock = sys.argv[1]
    c = Conn(sock)
    sub = Conn(sock)
    sub.call("events.subscribe", {"eventTypes": ["agent:*"]})
    err = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]
    call = lambda m, **p: err(c.call(m, p))
    ws = call("workspace.create", title="Life")["workspace"]["id"]
    agent = call("agent.create", workspaceId=ws, provider="mock")["agent"]["id"]
    extra = {}

    def hide(v):
        text = json.dumps(v).replace(ws, "<ws>").replace(agent, "<agent>")
        for k, i in extra.items():
            text = text.replace(i, k)
        text = re.sub(r'"(createdAt|updatedAt|lastActivity)": "[^"]+"', r'"\1": "<t>"', text)
        text = re.sub(r'Agent [0-9a-f]{6}', 'Agent <hex>', text)
        text = re.sub(r'known specialists: [^;]*;', 'known specialists: <list>;', text)
        text = re.sub(r'[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}', '<uuid>', text)
        return json.loads(text)

    def events():
        return [[e["event"]["type"], e["event"]["actor"]["type"], e["event"]["data"]] for e in sub.events(0.4)]

    sub.events(0.3)
    out = {}
    out["rename"] = hide({
        "first": call("agent.rename", agentId=agent, name="  Renamed  ", skipIfExplicitlySet=True),
        "skipped": call("agent.rename", agentId=agent, name="Other", skipIfExplicitlySet=True),
        "plain": call("agent.rename", agentId=agent, name="Second"),
        "events": events(),
        "errors": {
            "empty": call("agent.rename", agentId=agent, name="   "),
            "missing": call("agent.rename", agentId=agent),
            "unknown": call("agent.rename", agentId="agent-nope", name="x"),
        },
    })
    lite = lambda r: {k: r["agent"][k] for k in ("name", "nameExplicitlySet", "status", "notificationsMuted", "pinned",
                                                   "permissionPolicy", "effectivePermissionPolicy", "model", "reasoningEffort")
                      if k in r["agent"]} if isinstance(r, dict) else r
    out["update"] = hide({
        "nameOnly": lite(call("agent.update", agentId=agent, changes={"name": "Third"})),
        "mixed": lite(call("agent.update", agentId=agent, changes={"model": "m2", "reasoningEffort": "high", "status": "Idle", "nameExplicitlySet": False})),
        "prefs": lite(call("agent.update", agentId=agent, changes={"notificationsMuted": True, "pinned": True, "permissionPolicy": " DENY "})),
        "clearPolicy": lite(call("agent.update", agentId=agent, changes={"permissionPolicy": None})),
        "events": events(),
        "errors": {
            "notObject": call("agent.update", agentId=agent, changes=5),
            "missing": call("agent.update", agentId=agent),
            "unknownField": call("agent.update", agentId=agent, changes={"bogus": 1}),
            "badStatus": call("agent.update", agentId=agent, changes={"status": "nope"}),
            "badStatusType": call("agent.update", agentId=agent, changes={"status": 5}),
            "badBool": call("agent.update", agentId=agent, changes={"pinned": "yes"}),
            "badString": call("agent.update", agentId=agent, changes={"model": 3}),
            "badPolicy": call("agent.update", agentId=agent, changes={"permissionPolicy": "never"}),
            "badDepth": call("agent.update", agentId=agent, changes={"delegationDepth": "2"}),
            "badRemember": call("agent.update", agentId=agent, changes={"rememberSpecialist": 1}),
            "rememberNeedsSpecialist": call("agent.update", agentId=agent, changes={"rememberSpecialist": True}),
            "unknownAgent": call("agent.update", agentId="agent-nope", changes={}),
            "acpWriteOnce": call("agent.update", agentId=agent, changes={"acpSessionId": "a1", "provider": "codex"}),
        },
    })
    ms = lambda **p: call("agent.markSeen", agentId=agent, **p)
    out["markSeen"] = hide({
        "first": ms(workspaceId=ws, messageId=" m-1 "),
        "repeat": ms(workspaceId=ws, messageId="m-1"),
        "unknownIdsAdvance": ms(workspaceId=ws, messageId="m-0"),
        "events": events(),
        "metadata": call("agent.get", agentId=agent)["agent"]["metadata"],
        "errors": {
            "noWs": ms(messageId="m-2"),
            "empty": ms(workspaceId=ws, messageId="  "),
            "tooLong": ms(workspaceId=ws, messageId="x" * 257),
            "otherWs": ms(workspaceId="nope", messageId="m-2"),
            "missing": ms(workspaceId=ws),
        },
    })
    def msg(r):
        if not isinstance(r, dict):
            return r
        m = dict(r)
        extra["<m" + str(len(extra)) + ">"] = m["id"]
        m["timestamp"] = "<t>" if m.get("timestamp", "").startswith("20") and m["timestamp"] != "2026-01-01T00:00:00Z" else m.get("timestamp")
        return m
    sub.events(0.3)
    am = lambda **p: call("agent.appendMessage", agentId=agent, **p)
    a1 = am(role="user", contentBlocks=[{"type": "text", "text": "hello"}], metadata={"userAppMessageId": " app-1 ", "fromPrincipalId": "forged"})
    a2 = am(role="assistant", content=[{"type": "text", "text": "hi"}, {"type": "tool_use", "name": "bash", "input": {"x": 1}}], metadata={"fromPrincipalId": "forged", "keep": 1})
    a3 = am(role="system", contentBlocks="plain string")
    appended = {"user": msg(a1["message"]), "assistant": msg(a2["message"]), "system": msg(a3["message"])}
    appendEvents = events()
    rep = call("agent.replaceMessages", agentId=agent, messages=[
        {"role": "user", "contentBlocks": [{"type": "text", "text": "one"}], "timestamp": "2026-01-01T00:00:00Z", "metadata": {"humanAuthor": {"x": 1}, "a": 2}},
        {"role": "assistant", "content": [{"type": "text", "text": "two"}]},
    ])
    replaced = [msg(m) for m in rep["messages"]] if isinstance(rep, dict) else rep
    out["messages"] = hide({
        "append": appended,
        "appendEvents": appendEvents,
        "replace": replaced,
        "replaceEvents": events(),
        "after": {k: v for k, v in call("agent.get", agentId=agent)["agent"].items() if k in ("messageCount", "lastUserMessage", "lastAgentResponse", "lastMessageRole", "lastToolUse")},
        "errors": {
            "badRole": am(role="robot", contentBlocks=[]),
            "noRole": am(contentBlocks=[]),
            "noContent": am(role="user"),
            "badMeta": am(role="user", contentBlocks=[], metadata=5),
            "unknown": call("agent.appendMessage", agentId="agent-nope", role="user", contentBlocks=[]),
            "replaceNotArray": call("agent.replaceMessages", agentId=agent, messages={}),
            "replaceMissing": call("agent.replaceMessages", agentId=agent),
            "replaceBadEntry": call("agent.replaceMessages", agentId=agent, messages=[5]),
            "replaceNoRole": call("agent.replaceMessages", agentId=agent, messages=[{"content": []}]),
            "replaceBadRole": call("agent.replaceMessages", agentId=agent, messages=[{"role": "x", "content": []}]),
            "replaceNoContent": call("agent.replaceMessages", agentId=agent, messages=[{"role": "user"}]),
            "replaceBadTs": call("agent.replaceMessages", agentId=agent, messages=[{"role": "user", "content": [], "timestamp": 5}]),
            "replaceUnknown": call("agent.replaceMessages", agentId="agent-nope", messages=[]),
        },
    })
    other = call("agent.create", workspaceId=ws, provider="mock", name="Keeper")["agent"]["id"]
    extra["<other>"] = other
    ids = lambda r: [a["name"] for a in r["agents"]] if isinstance(r, dict) else r
    retired = call("agent.retire", agentId=agent, reason="done here")
    out["retire"] = hide({
        "retire": {k: ("<t>" if k == "retiredAt" else v) for k, v in retired.items()},
        "again": {k: ("<t>" if k == "retiredAt" else v) for k, v in call("agent.retire", agentId=agent).items()},
        "listDefault": ids(call("agent.list", workspaceId=ws)),
        "listRetired": ids(call("agent.list", workspaceId=ws, retiredOnly=True)),
        "restore": call("agent.restore", agentId=agent),
        "restoreAgain": call("agent.restore", agentId=agent),
        "events": [[t, a, {k: ("<t>" if k == "retiredAt" else v) for k, v in d.items()}] for t, a, d in events()],
        "errors": {
            "unknown": call("agent.retire", agentId="agent-nope"),
            "otherWs": call("agent.retire", agentId=other, workspaceId="nope"),
            "badReason": call("agent.retire", agentId=other, reason=5),
            "restoreUnknown": call("agent.restore", agentId="agent-nope"),
            "restoreOtherWs": call("agent.restore", agentId=other, workspaceId="nope"),
        },
    })
    out["summary"] = hide({
        "fresh": {k: v for k, v in call("agent.summary", workspaceId=ws, agentId=other).items() if k not in ("createdAt", "updatedAt")},
        "errors": {"noWs": call("agent.summary", agentId=other), "unknown": call("agent.summary", workspaceId=ws, agentId="agent-nope")},
    })
    scheduled = call("agent.delete", agentId=other, undoDelayMs=30000)
    again = call("agent.delete", agentId=other, undoDelayMs=5000)
    pending = call("agent.get", agentId=other)["agent"].get("pendingDeleteAt")
    out["delete"] = hide({
        "scheduled": {k: ("<t>" if k == "deleteAt" else v) for k, v in scheduled.items()},
        "secondKeepsDeadline": again["deleteAt"] == scheduled["deleteAt"],
        "pendingDeleteAt": pending == scheduled["deleteAt"],
        "cancel": call("agent.cancelDelete", agentId=other),
        "cancelAgain": call("agent.cancelDelete", agentId=other),
        "now": call("agent.delete", agentId=other),
        "gone": call("agent.get", agentId=other),
        "unknownDelete": call("agent.delete", agentId="agent-nope"),
        "unknownCancel": call("agent.cancelDelete", agentId="agent-nope"),
        "events": [[t, a, {k: ("<t>" if k == "deleteAt" else v) for k, v in d.items()}] for t, a, d in events()],
        "errors": {
            "badDelay": call("agent.delete", agentId=agent, undoDelayMs=-1),
            "otherWs": call("agent.delete", agentId=agent, workspaceId="nope"),
            "scheduleUnknown": call("agent.delete", agentId="agent-nope", undoDelayMs=10),
            "cancelOtherWs": call("agent.cancelDelete", agentId=agent, workspaceId="nope"),
        },
    })
    named = call("agent.create", workspaceId=ws, provider="mock", name="Picker")["agent"]["id"]
    extra["<named>"] = named
    before = call("agent.getCreationPreferences", workspaceId=ws)
    remembered = call("agent.update", agentId=named, changes={"specialist": "developer", "rememberSpecialist": True})
    out["creationPreferences"] = hide({
        "before": before,
        "updateOk": isinstance(remembered, dict) and remembered.get("success"),
        "after": call("agent.getCreationPreferences", workspaceId=ws),
        "errors": {"noWs": call("agent.getCreationPreferences"), "unknownWs": call("agent.getCreationPreferences", workspaceId="nope")},
    })
    up = lambda **c: call("agent.update", agentId=named, changes=c)
    md = lambda r: ({k: v for k, v in (call("agent.getSession", agentId=named)["session"].get("metadata") or {}).items()
                     if k == "specialistIsOrchestrator"} | {"specialist": call("agent.getSession", agentId=named)["session"].get("specialist")}) if isinstance(r, dict) else r
    out["specialistUpdate"] = hide({
        "known": md(up(specialist="product-manager")),
        "cleared": md(up(specialist=None)),
        "unknown": up(specialist="bogus"),
        "retiredRalph": up(specialist="ralph"),
    })
    ws2 = call("workspace.create", title="Specialists")["workspace"]["id"]
    extra["<ws2>"] = ws2
    made = call("agent.create", workspaceId=ws2, provider="mock", specialistId="product-manager", rememberSpecialist=True)
    if isinstance(made, dict):
        extra["<pm>"] = made["agent"]["id"]
        sess = call("agent.getSession", agentId=made["agent"]["id"])["session"]
        meta = sess.get("metadata") or {}
        snap = {k: (len(v) if k in ("behaviorPrompt", "specialistGeneratedBehaviorPrompt") else v) for k, v in meta.items()}
    else:
        sess, snap = {}, made
    out["specialistCreate"] = hide({
        "name": made["agent"]["name"] if isinstance(made, dict) else made,
        "nameExplicitlySet": made["agent"]["nameExplicitlySet"] if isinstance(made, dict) else None,
        "specialist": sess.get("specialist"),
        "metadata": snap,
        "preferences": call("agent.getCreationPreferences", workspaceId=ws2),
        "unknown": call("agent.create", workspaceId=ws2, provider="mock", specialistId="bogus"),
        "named": call("agent.create", workspaceId=ws2, provider="mock", specialistId="developer", name="Dev")["agent"]["name"],
    })
    print(json.dumps(out))


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""Quota failover to backup provider profiles (PROTOCOL §5.54 "Backup failover"; intentd quota_failover.rs
try_quota_failover / switch_provider_for_quota, agent_manager.rs stamp_quota_failure) on a second daemon of the binary
under test. Each profile's environment carries its own mock behavior: "Main" and the first backup answer every prompt
with a 429 quota error, the second backup replies. A turn on Main fails over through both backups in saved order
(one provider_failover row per hop, agent:updated with the new providerId, no agent:failed for a swallowed attempt)
and the second backup answers the same message; with every backup failing the last failure is terminal and
agent:failed carries errorCode quota-exceeded and the providerId; a non-quota failure neither fails over nor carries the
code; a configuration marked out of quota by another conversation is skipped ahead of the next turn (shared
quota state); a failed attempt keeps its partial output and the backup continues the cut-short turn; after the
reported reset the next message starts on the home profile again (agent:updated, one
provider_returned row before the reply); a provider switch replaces a live process. The claude-code adapter is a test stand-in (a scratch node wrapper and
npx that run the mock ACP agent, and a claude script that only prints a version); every key is fake. Args: binary,
scratch dir."""
import json
import os
import shutil
import stat
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import res  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402

QUOTA = {"response": "x", "promptRpcError": {"code": -32603, "message": "Internal error",
                                             "data": {"details": "429 {\"type\":\"error\",\"error\":{\"type\":\"rate_limit_error\"}}"}}}
OTHER = {"response": "x", "promptRpcError": {"code": -32603, "message": "Internal error", "data": {"details": "model unavailable"}}}


def behavior(b, which):
    return [{"key": "MOCK_AGENT_BEHAVIOR", "kind": "set", "value": json.dumps(b)}, {"key": "PROBE_WHICH", "kind": "set", "value": which}]


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    log = open(os.path.join(scratch, "daemon.log"), "w")
    real_node = shutil.which("node", path="/usr/local/bin:/usr/bin:/bin")
    fake = os.path.join(scratch, "bin")
    os.makedirs(fake, exist_ok=True)
    with open(os.path.join(fake, "node"), "w") as f:
        f.write("#!/bin/sh\nexec %s \"$@\"\n" % real_node)
    with open(os.path.join(fake, "npx"), "w") as f:
        f.write("#!/bin/sh\n[ \"$1\" = \"--version\" ] && { echo 10.9.0; exit 0; }\nexec %s \"$MOCK_AGENT_SCRIPT_PATH\"\n" % real_node)
    with open(os.path.join(fake, "claude"), "w") as f:
        f.write("#!/bin/sh\necho '2.1.309 (Claude Code)'\n")
    for n in ("node", "npx", "claude"):
        os.chmod(os.path.join(fake, n), stat.S_IRWXU)
    out = {}
    ids = {}
    genv = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}
    repo = os.path.join(scratch, "repo")
    subprocess.run(["git", "init", "-q", "-b", "main", repo], env=genv, check=True)
    with open(os.path.join(repo, "README.md"), "w") as f:
        f.write("failover\n")
    subprocess.run(["git", "-C", repo, "add", "."], env=genv, check=True)
    subprocess.run(["git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", "init"], env=genv, check=True)
    d = os.path.join(scratch, "d")
    home = os.path.join(d, "home")
    os.makedirs(home, exist_ok=True)
    env = dict(os.environ)
    for k in ("GIT_CONFIG_PARAMETERS", "CLAUDE_CONFIG_DIR", "INTENTD_TCP_PORT", "MOCK_AGENT_SESSION_MCP"):
        env.pop(k, None)
    env.update({"PATH": fake + ":/usr/bin:/bin", "HOME": home, "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"),
                "MOCK_AGENT_BEHAVIOR": json.dumps({"response": "Default reply."}), "ANTHROPIC_API_KEY": "inherited-fake",
                "INTENTD_FILE_WATCH": "0", "MOCK_AGENT_PROMPT_LOG": os.path.join(scratch, "prompts.log")})
    proc, sock = start(binary, d, env, log)
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        mk = lambda name, b, backup: call("providers.profiles.create", baseProviderId="claude-code", name=name, backup=backup, env=behavior(b, name))["profile"]["id"]
        main_id = ids["MAINP"] = mk("Main", QUOTA, False)
        b1 = ids["BACKUP1"] = mk("Backup One", QUOTA, True)
        b2 = ids["BACKUP2"] = mk("Backup Two", {"response": "Backup reply."}, True)
        other = ids["OTHERP"] = mk("Other", OTHER, False)
        ws = ids["WS"] = call("workspace.create", title="Failover", repositoryPath=repo)["workspace"]["id"]
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle", "agent:failed", "agent:updated"]})
        sub.events(0.2)

        def turn(agent, content):
            seen = []
            call("agent.sendMessage", agentId=agent, workspaceId=ws, content=content)
            deadline = time.time() + 90
            while time.time() < deadline:
                batch = [e["event"] for e in sub.events(0.4) if e["event"]["data"].get("agentId") == agent]
                seen.extend(batch)
                if any(e["type"] in ("agent:idle", "agent:failed") for e in batch):
                    break
            seen.extend(e["event"] for e in sub.events(0.6) if e["event"]["data"].get("agentId") == agent)
            return seen

        def summary(agent, seen):
            conv = call("agent.getConversation", agentId=agent)["messages"]
            rows = [[m["role"], (m["contentBlocks"][0].get("text") if m["contentBlocks"] else None),
                     (m.get("metadata") or {}).get("type")] for m in conv]
            events = []
            for e in seen:
                if e["type"] == "agent:updated" and "providerId" in e["data"]:
                    events.append(["agent:updated", e["data"]["providerId"], e["data"].get("modelId")])
                elif e["type"] == "agent:failed":
                    events.append(["agent:failed", e["data"].get("errorCode"), e["data"].get("providerId")])
                elif e["type"] == "agent:idle":
                    events.append(["agent:idle"])
            return {"rows": rows, "events": events, "provider": call("agent.get", agentId=agent)["agent"].get("provider")}

        a = ids["AGENT"] = call("agent.create", workspaceId=ws, provider="claude-code@" + main_id, name="Failer", model="mock-model")["agent"]["id"]
        out["chain"] = summary(a, turn(a, "do the thing"))
        notices = [m for m in call("agent.getConversation", agentId=a)["messages"] if (m.get("metadata") or {}).get("type") == "provider_failover"]
        out["noticeMeta"] = [{k: v for k, v in (m.get("metadata") or {}).items() if k in ("fromProvider", "toProvider", "model", "reason")} for m in notices]
        call("providers.profiles.update", profileId=b2, env=behavior(QUOTA, "Backup Two"))
        exhausted = ids["AGENT2"] = call("agent.create", workspaceId=ws, provider="claude-code@" + main_id, name="Exhausted", model="mock-model")["agent"]["id"]
        out["allExhausted"] = summary(exhausted, turn(exhausted, "try everything"))
        # Shared quota state: Main and Backup One are marked out of quota for every conversation, so a new
        # agent on Main starts its first turn on the first unmarked backup without a failed attempt.
        call("providers.profiles.update", profileId=b2, env=behavior({"response": "Backup reply."}, "Backup Two"))
        skip = ids["AGENT5"] = call("agent.create", workspaceId=ws, provider="claude-code@" + main_id, name="Skipper", model="mock-model")["agent"]["id"]
        out["skipAhead"] = summary(skip, turn(skip, "start elsewhere"))
        # A failed attempt that already did work: its partial row is kept and the backup continues the
        # cut-short turn instead of getting the message again.
        partial = dict(QUOTA, streamBeforeErrorText="Partial work done.")
        main2 = ids["MAIN2P"] = mk("Main Two", partial, False)
        cut = ids["AGENT6"] = call("agent.create", workspaceId=ws, provider="claude-code@" + main2, name="Cutter", model="mock-model")["agent"]["id"]
        out["cutShort"] = summary(cut, turn(cut, "cut short please"))["rows"]
        plain = ids["AGENT3"] = call("agent.create", workspaceId=ws, provider="claude-code@" + other, name="Plain", model="mock-model")["agent"]["id"]
        out["nonQuota"] = summary(plain, turn(plain, "not a quota problem"))
        # Return home: Main reports a reset 3 s out; the next message after it starts on Main again.
        timed = {"response": "x", "promptRpcError": {"code": -32603, "message": "Internal error",
                                                     "data": {"details": "429 rate_limit_error: Please try again in 3 seconds."}}}
        call("providers.profiles.update", profileId=main_id, env=behavior(timed, "Main"))
        call("providers.profiles.update", profileId=b2, env=behavior({"response": "Backup reply."}, "Backup Two"))
        r = ids["AGENT4"] = call("agent.create", workspaceId=ws, provider="claude-code@" + main_id, name="Returner", model="mock-model")["agent"]["id"]
        first = summary(r, turn(r, "first message"))
        early = summary(r, turn(r, "before the reset"))
        call("providers.profiles.update", profileId=main_id, env=behavior({"response": "Main reply."}, "Main"))
        time.sleep(3.5)
        back = summary(r, turn(r, "after the reset"))
        again = summary(r, turn(r, "settled"))
        out["returnHome"] = {"away": first["provider"], "early": [early["provider"], early["rows"][-1]], "back": [back["provider"], back["rows"][-3:], back["events"]],
                             "settled": [again["provider"], again["rows"][-2:]]}
        # A provider switch on a live agent replaces its process (the default configuration replies).
        call("agent.setModel", agentId=a, workspaceId=ws, modelId="mock-model", providerId="claude-code")
        out["switchedLive"] = summary(a, turn(a, "after a switch"))["rows"][-1]
    finally:
        stop(binary, d, proc)
    logged = [json.loads(line).get("text") or "" for line in open(os.path.join(scratch, "prompts.log"))]
    redrive = next((t for t in logged if "<current_turn_cut_short>" in t), "")
    out["cutShortPrompt"] = [bool(redrive), "<text>cut short please</text>" in redrive, "<text>Partial work done.</text>" in redrive,
                             redrive.endswith("Continue that reply from where it stopped. The tool calls and results shown above have already happened: do not repeat them.")]
    text = json.dumps(out)
    for k, v in sorted(ids.items(), key=lambda kv: -len(kv[1])):
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()

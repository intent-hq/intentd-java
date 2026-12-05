#!/usr/bin/env python3
"""The Assistant's prompt lists the user's global skills (intentd 786c172e1): the Assistant workspace has no checkout,
so its skills block holds the user-level skills only (~/.agents/skills here), as skill.list does. Before, a workspace
without a checkout got no skills block at all. A second daemon of the binary under test, mock agents, one turn each.
Args: binary, scratch dir."""
import json
import os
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
    d = os.path.join(scratch, "d")
    home = os.path.join(d, "home")
    skill = os.path.join(home, ".agents", "skills", "release-notes")
    os.makedirs(skill, exist_ok=True)
    with open(os.path.join(skill, "SKILL.md"), "w") as f:
        f.write("---\nname: release-notes\ndescription: Write the release notes for a version.\n---\n\nSteps.\n")
    env = dict(os.environ)
    env.update({"HOME": home, "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"), "INTENTD_FILE_WATCH": "0"})
    for k in ("INTENTD_TCP_PORT", "CLAUDE_CONFIG_DIR"):
        env.pop(k, None)
    log = open(os.path.join(scratch, "daemon.log"), "w")
    out = {}
    proc, sock = start(binary, d, env, log)
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
        sub.events(0.2)
        chief = call("agent.create", workspaceId="__chief__", provider="mock", name="Chief")["agent"]["id"]
        call("agent.sendMessage", agentId=chief, workspaceId="__chief__", content="hello there")
        deadline = time.time() + 60
        while time.time() < deadline:
            if any(e["event"]["data"].get("agentId") == chief for e in sub.events(0.4)):
                break
        prompt = call("agent.getSession", agentId=chief)["session"].get("systemPrompt") or ""
        out["chief"] = ["release-notes" in prompt, "Write the release notes for a version." in prompt]
        listed = call("skill.list", workspaceId="__chief__")
        rows = listed.get("skills") if isinstance(listed, dict) else listed
        out["skillList"] = sorted(s.get("name") for s in rows or [] if s.get("name") == "release-notes")
    finally:
        stop(binary, d, proc)
    print(json.dumps(out))


if __name__ == "__main__":
    main()

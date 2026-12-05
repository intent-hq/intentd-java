#!/usr/bin/env python3
"""The spawn prompt's Workspace API reference and promptBreakdown (intentd rules.rs assemble_system_prompt_sections,
prompt_sections.rs, agent_ops.rs agent.getSession) on a second daemon of the binary under test, with the claude-code
stand-in of quotafailoverprobe.py. Claude Code truncates tool descriptions, so its system prompt carries the
"# Workspace API Reference" section (ws-reference in the prompt, ws-tool-header in the tool description) and its
breakdown lists CLAUDE.md as a provider section "Repo rules: loaded natively by Claude Code"; the mock provider gets
the full tool description (ws-reference there) and the injected repo rules. Sections add up to the stored prompt.
Args: binary, scratch dir."""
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

GENV = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}


def repo(path, files):
    subprocess.run(["git", "init", "-q", "-b", "main", path], env=GENV, check=True)
    for name, body in files.items():
        with open(os.path.join(path, name), "w") as f:
            f.write(body)
    subprocess.run(["git", "-C", path, "add", "."], env=GENV, check=True)
    subprocess.run(["git", "-C", path, "-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", "c0"], env=GENV, check=True)


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    binary = os.path.abspath(binary)
    real_node = shutil.which("node", path="/usr/local/bin:/usr/bin:/bin")
    fake = os.path.join(scratch, "bin")
    os.makedirs(fake, exist_ok=True)
    with open(os.path.join(fake, "node"), "w") as f:
        f.write("#!/bin/sh\nexec %s \"$@\"\n" % real_node)
    with open(os.path.join(fake, "npx"), "w") as f:
        f.write("#!/bin/sh\n[ \"$1\" = \"--version\" ] && { echo 10.9.0; exit 0; }\nexec %s \"$MOCK_AGENT_SCRIPT_PATH\"\n" % real_node)
    with open(os.path.join(fake, "claude"), "w") as f:
        f.write("#!/bin/sh\necho '2.1.303 (Claude Code)'\n")
    for n in ("node", "npx", "claude"):
        os.chmod(os.path.join(fake, n), stat.S_IRWXU)
    claude_repo = os.path.join(scratch, "claude-repo")
    repo(claude_repo, {"CLAUDE.md": "CLAUDE-RULES-MARKER\n"})
    agents_repo = os.path.join(scratch, "agents-repo")
    repo(agents_repo, {"AGENTS.md": "AGENTS-RULES-MARKER\n"})
    d = os.path.join(scratch, "d")
    home = os.path.join(d, "home")
    os.makedirs(home, exist_ok=True)
    env = dict(os.environ)
    for k in ("GIT_CONFIG_PARAMETERS", "CLAUDE_CONFIG_DIR", "INTENTD_TCP_PORT", "MOCK_AGENT_SESSION_MCP", "CLAUDE_CODE_DISABLE_CLAUDE_MDS",
              "CLAUDE_CODE_SIMPLE"):
        env.pop(k, None)
    env.update({"PATH": fake + ":/usr/bin:/bin", "HOME": home, "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"),
                "MOCK_AGENT_BEHAVIOR": json.dumps({"response": "ok"}), "ANTHROPIC_API_KEY": "inherited-fake", "INTENTD_FILE_WATCH": "0"})
    log = open(os.path.join(scratch, "daemon.log"), "w")
    out = {}
    proc, sock = start(binary, d, env, log)
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle", "agent:failed"]})
        sub.events(0.2)

        def session(path, provider):
            ws = call("workspace.create", title="Breakdown", repositoryPath=path, skipWorktree=True)["workspace"]["id"]
            agent = call("agent.create", workspaceId=ws, provider=provider, name="B", model="mock-model")["agent"]["id"]
            call("agent.sendMessage", agentId=agent, workspaceId=ws, content="hi")
            end = time.time() + 60
            while time.time() < end:
                if any(e["event"]["data"].get("agentId") == agent for e in sub.events(0.4)):
                    break
            s = call("agent.getSession", agentId=agent)["session"]
            pb = s.get("promptBreakdown") or {}
            text = s.get("systemPrompt") or ""
            secs = pb.get("sections") or []
            sp = sum(x["chars"] for x in secs if x["location"] == "systemPrompt")
            return {"referenceInPrompt": "# Workspace API Reference" in text,
                    "available": pb.get("available"),
                    "sections": [[x["id"], x["location"]] + ([x["label"]] if x["location"] == "provider" else []) for x in secs],
                    "adds": sp == pb.get("systemPromptChars") == len(text),
                    "totals": pb.get("totalChars") == (pb.get("systemPromptChars") or 0) + (pb.get("toolDescriptionChars") or 0)}

        out["claude"] = session(claude_repo, "claude-code")
        out["mock"] = session(claude_repo, "mock")
    finally:
        stop(binary, d, proc)
    print(json.dumps(out))


if __name__ == "__main__":
    main()

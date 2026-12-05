#!/usr/bin/env python3
"""Native rule loading (intentd native_rules.rs, rules.rs workspace_rules_native_aware, harness 3.10 and 3.12 on) on a
second daemon of the binary under test, with the claude-code stand-in of quotafailoverprobe.py (a fake npx running the
mock agent and a `claude` that reports version 2.1.303). Claude Code loads CLAUDE.md, and AGENTS.md when the project
has no CLAUDE.md, so neither is injected into its system prompt; the mock provider loads nothing, so it gets the file;
a profile that sets CLAUDE_CODE_DISABLE_CLAUDE_MDS turns native loading off, so the file is injected again.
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
        off = call("providers.profiles.create", baseProviderId="claude-code", name="NoMds",
                   env=[{"key": "CLAUDE_CODE_DISABLE_CLAUDE_MDS", "kind": "set", "value": "1"}])["profile"]["id"]

        def prompt(path, provider, marker):
            ws = call("workspace.create", title="Rules", repositoryPath=path, skipWorktree=True)["workspace"]["id"]
            agent = call("agent.create", workspaceId=ws, provider=provider, name="R", model="mock-model")["agent"]["id"]
            call("agent.sendMessage", agentId=agent, workspaceId=ws, content="hi")
            end = time.time() + 60
            while time.time() < end:
                if any(e["event"]["data"].get("agentId") == agent for e in sub.events(0.4)):
                    break
            text = call("agent.getSession", agentId=agent)["session"].get("systemPrompt") or ""
            return [len(text) > 200, marker in text]

        out["claudeMd"] = prompt(claude_repo, "claude-code", "CLAUDE-RULES-MARKER")
        out["agentsMd"] = prompt(agents_repo, "claude-code", "AGENTS-RULES-MARKER")
        out["mock"] = prompt(claude_repo, "mock", "CLAUDE-RULES-MARKER")
        out["offSwitch"] = prompt(claude_repo, "claude-code@" + off, "CLAUDE-RULES-MARKER")
    finally:
        stop(binary, d, proc)
    print(json.dumps(out))


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""One-shot completions fail over to backup profiles (intentd complete_ops.rs complete_once_failing_over, PROTOCOL §5.54
"Backup failover") on a second daemon of the binary under test, with the claude-code stand-in of quotafailoverprobe.py
(a fake npx running the mock ACP agent; each profile's environment carries its own mock behavior). With the default
provider on "Main" (429), agent.completeOnce runs again on the first backup (429) and answers from the second; the next
call starts on the second backup at once (the shared quota cache marks the others); with every backup out of quota the
last quota error is returned; a non-quota failure is returned without failing over. Every key is fake.
Args: binary, scratch dir."""
import json
import os
import shutil
import stat
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import res  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402

QUOTA = {"response": "x", "promptRpcError": {"code": -32603, "message": "Internal error",
                                             "data": {"details": "429 {\"type\":\"error\",\"error\":{\"type\":\"rate_limit_error\"}}"}}}
OTHER = {"response": "x", "promptRpcError": {"code": -32603, "message": "Internal error", "data": {"details": "model unavailable"}}}


def behavior(b):
    return [{"key": "MOCK_AGENT_BEHAVIOR", "kind": "set", "value": json.dumps(b)}]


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
        f.write("#!/bin/sh\necho '2.1.309 (Claude Code)'\n")
    for n in ("node", "npx", "claude"):
        os.chmod(os.path.join(fake, n), stat.S_IRWXU)
    d = os.path.join(scratch, "d")
    home = os.path.join(d, "home")
    os.makedirs(home, exist_ok=True)
    prompts = os.path.join(scratch, "prompts.log")
    env = dict(os.environ)
    for k in ("GIT_CONFIG_PARAMETERS", "CLAUDE_CONFIG_DIR", "INTENTD_TCP_PORT", "MOCK_AGENT_SESSION_MCP"):
        env.pop(k, None)
    env.update({"PATH": fake + ":/usr/bin:/bin", "HOME": home, "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"),
                "MOCK_AGENT_BEHAVIOR": json.dumps({"response": "Default reply."}), "ANTHROPIC_API_KEY": "inherited-fake",
                "INTENTD_FILE_WATCH": "0", "MOCK_AGENT_PROMPT_LOG": prompts})
    log = open(os.path.join(scratch, "daemon.log"), "w")
    out = {}
    proc, sock = start(binary, d, env, log)

    def attempts():
        return sum(1 for _ in open(prompts)) if os.path.exists(prompts) else 0

    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        mk = lambda name, b, backup: call("providers.profiles.create", baseProviderId="claude-code", name=name, backup=backup, env=behavior(b))["profile"]["id"]
        main_id = mk("Main", QUOTA, False)
        mk("Backup One", QUOTA, True)
        b2 = mk("Backup Two", {"response": "Backup reply."}, True)
        other = mk("Other", OTHER, False)
        call("settings.update", changes=[{"path": "model.defaultProvider", "value": "claude-code@" + main_id}])

        def once():
            before = attempts()
            r = call("agent.completeOnce", prompt="Name this workspace", model="mock-model", timeoutMs=60000)
            text = r.get("text") if isinstance(r, dict) else r[1][:90]
            return [text, attempts() - before]

        out["failover"] = once()
        out["skipAhead"] = once()
        call("providers.profiles.update", profileId=b2, env=behavior(QUOTA))
        out["allExhausted"] = once()
        call("settings.update", changes=[{"path": "model.defaultProvider", "value": "claude-code@" + other}])
        out["otherFailure"] = once()
    finally:
        stop(binary, d, proc)
    print(json.dumps(out))


if __name__ == "__main__":
    main()

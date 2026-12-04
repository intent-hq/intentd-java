#!/usr/bin/env python3
"""A send's per-turn prompt hints (PROTOCOL §5.5; intentd agent_manager.rs turn_stdin_context,
build_stdin_context_from_context_references, note_reference_blocks; assistant_context.rs turn_context) on a second
daemon of the binary under test with the mock ACP agent behind a fake npx: stdinContext renders as the turn's
"Context:" block; without it contextReferences build one (selection, file, terminal, note); noteIds add one
by-reference notice per note naming its workspace images (no content); only the send's own turn carries them; the
Assistant's (__chief__) turns always carry the bundled app reference, with the user context JSON-encoded after it.
Args: binary, scratch dir."""
import json
import os
import subprocess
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
    prompts = os.path.join(scratch, "prompts.log")
    behavior = {"response": "Noted.", "agentInfo": {"name": "@agentclientprotocol/claude-agent-acp", "version": "0.95.0"}}
    env = dict(os.environ)
    env.update({"PATH": bindir + os.pathsep + "/usr/bin:/bin", "HOME": os.path.join(d, "home"),
                "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"), "MOCK_AGENT_BEHAVIOR": json.dumps(behavior),
                "MOCK_AGENT_PROMPT_LOG": prompts, "INTENTD_FILE_WATCH": "0"})
    for k in ("INTENTD_TCP_PORT", "MOCK_AGENT_SESSION_MCP", "CLAUDE_CONFIG_DIR"):
        env.pop(k, None)
    genv = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}
    repo = os.path.join(scratch, "repo")
    subprocess.run(["git", "init", "-q", "-b", "main", repo], env=genv, check=True)
    with open(os.path.join(repo, "README.md"), "w") as f:
        f.write("hints\n")
    subprocess.run(["git", "-C", repo, "add", "."], env=genv, check=True)
    subprocess.run(["git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", "init"], env=genv, check=True)
    log = open(os.path.join(scratch, "daemon.log"), "w")
    out = {}
    ids = {}
    proc, sock = start(binary, d, env, log)
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        ws = ids["WS"] = call("workspace.create", title="Hints", repositoryPath=repo)["workspace"]["id"]
        note = call("note.create", workspaceId=ws, title='Design "v2" [draft]',
                    content="Intro\n![shot](workspace-asset://%s/a1.png)\n![again](workspace-asset://%s/a1.png)\n![other](https://example.com/x.png)\n![b](<workspace-asset://%s/b2.png> \"title\")\n" % (ws, ws, ws))["note"]
        ids["NOTE"] = note["id"]
        agent = ids["AGENT"] = call("agent.create", workspaceId=ws, provider="claude-code", name="Hinted", model="mock-model")["agent"]["id"]
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
        sub.events(0.2)

        def turn(a, w, content, **extra):
            call("agent.sendMessage", agentId=a, workspaceId=w, content=content, **extra)
            deadline = time.time() + 90
            while time.time() < deadline:
                if any(e["event"]["type"] == "agent:idle" and e["event"]["data"].get("agentId") == a for e in sub.events(0.4)):
                    return

        turn(agent, ws, "with stdin", stdinContext="Selected text:\nhello", contextReferences=[{"type": "task", "content": "ignored"}])
        turn(agent, ws, "with references", contextReferences=[
            {"type": "selection", "content": "picked"}, {"type": "file", "path": "src/a.rs", "content": "fn a() {}"},
            {"type": "file", "filePath": "README.md"}, {"type": "terminal", "content": "$ ls", "metadata": {"terminalId": "t1", "terminalName": "Shell"}},
            {"type": "note", "noteId": "n-9"}, {"type": "other"}])
        turn(agent, ws, "with notes", noteIds=[ids["NOTE"], ids["NOTE"], "missing-note"])
        turn(agent, ws, "plain")
        chief = ids["CHIEF"] = call("agent.create", workspaceId="__chief__", provider="claude-code", name="Assist", model="mock-model")["agent"]["id"]
        turn(chief, "__chief__", "hello assistant")
        turn(chief, "__chief__", "with context", stdinContext="line \"one\"")
    finally:
        stop(binary, d, proc)
    logged = [json.loads(line) for line in open(prompts)]

    def find(word):
        return next((p for p in logged if word in (p.get("text") or "")), {})

    def context(p):
        t = p.get("text") or ""
        if "Context:\n" not in t:
            return None
        return t.split("Context:\n", 1)[1].split("\n\n---\n\n", 1)[0]

    out["stdin"] = context(find("with stdin"))
    out["references"] = context(find("with references"))
    notes = find("with notes")
    out["notes"] = [notes.get("blockTypes"), [b.get("text") for b in (notes.get("blocks") or [])[1:]]]
    out["plain"] = context(find("plain"))
    hello = context(find("hello assistant")) or ""
    with_ctx = context(find("with context")) or ""
    out["assistant"] = [hello.startswith("Bundled app reference (sha256:"), "<!--" in hello, len(hello) > 50000,
                        with_ctx.endswith("\n\nUser-provided context (JSON-encoded reference data):\n\"line \\\"one\\\"\""), with_ctx.startswith(hello)]
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()

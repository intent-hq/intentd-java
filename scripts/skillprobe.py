#!/usr/bin/env python3
"""skill.list and plugin.* over the Unix socket. Args: sock, scratch dir. Prints one JSON line.

Expects HOME (and CLAUDE_CONFIG_DIR) in the daemon's environment to be temp folders.
"""
import json
import os
import subprocess
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402

SCHEMA = "https://agent-plugins.org/schemas/1.0.0/plugin.schema.json"
MCP = "https://agent-plugins.org/schemas/1.0.0/mcp.schema.json"


def write(path, text):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        f.write(text)


def skill(name, desc="Does things", extra=""):
    return "---\nname: %s\ndescription: %s\n%s---\nBody\n" % (name, desc, extra)


def main():
    sock, scratch = sys.argv[1], sys.argv[2]
    home = os.environ["HOME"]
    claude = os.environ["CLAUDE_CONFIG_DIR"]
    c = Conn(sock)
    sub = Conn(sock)
    sub.call("events.subscribe", {"eventTypes": ["skills:changed"]})
    err = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]
    call = lambda m, **p: err(c.call(m, p))
    out = {}

    repo = os.path.join(scratch, "repo")
    os.makedirs(repo)
    write(os.path.join(repo, ".claude/skills/proj/SKILL.md"), skill("proj", "Project skill: uses a colon", "allowed-tools: Read, Grep\n"))
    write(os.path.join(repo, ".agents/skills/dup/SKILL.md"), skill("dup", "project wins"))
    write(os.path.join(repo, "README"), "x")
    subprocess.run(["git", "init", "-q", "-b", "main", repo], check=True)
    subprocess.run(["git", "-C", repo, "add", "-A"], check=True)
    subprocess.run(["git", "-C", repo, "-c", "user.name=p", "-c", "user.email=p@x", "commit", "-q", "-m", "root"], check=True)
    write(os.path.join(home, ".agents/skills/dup/SKILL.md"), skill("dup", "user loses"))
    write(os.path.join(home, ".agents/skills/nested/a/b/deep/SKILL.md"), skill("deep", "3 levels down", "compatibility: 1.5e300\n"))
    write(os.path.join(claude, "skills/claude-one/SKILL.md"), skill("claude-one", "from CLAUDE_CONFIG_DIR"))
    write(os.path.join(home, ".intent/skills/bad/SKILL.md"), "---\nname: bad\n---\nno description\n")

    ws = call("workspace.create", repositoryPath=repo, branch="skills", skipBaseRefresh=True)["workspace"]
    wt = ws["worktreePath"]

    def hide(v):
        text = json.dumps(v).replace(wt, "<wt>").replace(scratch, "<scratch>").replace(home, "<home>").replace(claude, "<claude>")
        return json.loads(text.replace(ws["id"], "<ws>"))

    def names(rows):
        return [[s["name"], s["scope"]] for s in rows]

    first = call("skill.list", workspaceId=ws["id"])
    out["list"] = hide(first)
    # Only this workspace's events: the skills watcher announces a user-tier change for every workspace.
    mine = lambda evs: [e for e in evs if e["event"]["data"].get("workspaceId") == ws["id"]]
    out["eventFirst"] = hide([e["event"]["data"] for e in mine(sub.events(0.5))])
    call("skill.list", workspaceId=ws["id"])
    out["eventSame"] = len(mine(sub.events(0.4)))
    write(os.path.join(wt, ".intent/skills/added/SKILL.md"), skill("added"))
    out["added"] = names(call("skill.list", workspaceId=ws["id"]))
    out["eventAdded"] = len(mine(sub.events(0.5)))
    page1 = call("skill.list", workspaceId=ws["id"], limit=2)
    page2 = call("skill.list", workspaceId=ws["id"], limit=2, nextToken=page1["nextToken"])
    out["paged"] = [names(page1["skills"]), json.loads(page1["nextToken"]) | {"scope": "<scope>"}, names(page2["skills"])]
    out["kit"] = sorted(os.listdir(os.path.join(home, ".intent/bundled-skills/intent-app")))
    out["kitVersion"] = open(os.path.join(home, ".intent/bundled-skills/intent-app/.intent-bundled-version")).read().split("#")[0]

    src = os.path.join(scratch, "plug")
    write(os.path.join(src, "plugin.json"), json.dumps({"$schema": SCHEMA, "name": "kit", "version": "1.0", "author": {"name": "A"}, "extra": 1}))
    write(os.path.join(src, "skills/helper/SKILL.md"), skill("helper", "Plugin helper"))
    write(os.path.join(src, "skills/dup/SKILL.md"), skill("dup", "plugin dup"))
    write(os.path.join(src, "mcp.json"), json.dumps({"$schema": MCP, "mcpServers": {
        "local": {"type": "stdio", "command": "node", "args": ["${PLUGIN_ROOT}/x.js"]},
        "remote": {"type": "streamable-http", "url": "https://mcp.example/x"},
        "plain": {"type": "sse", "url": "http://example.com/sse"},
    }}))
    write(os.path.join(src, ".git/HEAD"), "ref")
    out["install"] = hide(call("plugin.install", source=src))
    out["installAgain"] = hide(call("plugin.install", source=src))
    out["withPlugin"] = names(call("skill.list", workspaceId=ws["id"]))
    out["toggleOff"] = hide(call("plugin.toggle", name="kit", enabled=False))["plugin"]["enabled"]
    out["withoutPlugin"] = names(call("skill.list", workspaceId=ws["id"]))
    call("plugin.toggle", name="kit", enabled=True)
    write(os.path.join(src, "skills/second/SKILL.md"), skill("second"))
    out["update"] = hide(call("plugin.update", name="kit"))["plugin"]["skills"]
    out["plugins"] = hide(call("plugin.list"))
    out["registry"] = hide({k: sorted(v) for k, v in json.load(open(os.path.join(home, ".intent/plugins.json")))["plugins"].items()})
    os.makedirs(os.path.join(home, ".intent/plugin-data/kit"), exist_ok=True)
    out["uninstall"] = [call("plugin.uninstall", name="kit", keepData=True), os.path.isdir(os.path.join(home, ".intent/plugin-data/kit"))]
    out["errors"] = hide({
        "noWs": call("skill.list"),
        "unknownWs": call("skill.list", workspaceId="nope"),
        "agent": call("skill.list", workspaceId=ws["id"], agentId="a1"),
        "badToken": call("skill.list", workspaceId=ws["id"], nextToken="x"),
        "noSource": call("plugin.install"),
        "relative": call("plugin.install", source="rel/path"),
        "missingFolder": call("plugin.install", source="/nonexistent/x"),
        "badGit": call("plugin.install", source="https://a b"),
        "notPlugin": call("plugin.install", source=scratch),
        "toggleMissing": call("plugin.toggle", name="kit", enabled=True),
        "toggleNoFlag": call("plugin.toggle", name="kit"),
        "updateMissing": call("plugin.update", name="nope"),
        "uninstallDot": call("plugin.uninstall", name="../x"),
    })
    print(json.dumps(out))


if __name__ == "__main__":
    main()

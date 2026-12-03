#!/usr/bin/env python3
"""host.* methods. Args: sock, scratch dir. Prints one JSON line (shapes; host-specific values masked)."""
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def main():
    c = Conn(sys.argv[1])
    err = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]
    call = lambda m, **p: err(c.call(m, p))
    status = call("host.status")
    git = call("host.checkGit")
    if not isinstance(git, dict):
        print(json.dumps({"checkGitError": git})); return
    node = call("host.checkNode")
    found = call("host.findBinary", name="git")
    sh = call("host.findBinary", name="sh", commonPaths=["/nope/sh"])
    tools = call("host.toolAvailability")
    some = call("host.toolAvailability", tools=["git", "definitely-not-a-tool-xyz"])
    env = call("host.env")
    out = {
        "status": {k: (v if k in ("os", "locality", "daemonMode") else type(v).__name__) for k, v in status.items()},
        "checkGit": {"available": git["available"], "keys": sorted(git), "versionLooksRight": git.get("version", "").startswith("git version")},
        "checkNode": {"available": node["available"], "keys": sorted(node)},
        "findBinary": {"git": {"available": found["available"], "pathIsGit": found.get("path", "").endswith("/git"), "keys": sorted(found)},
                       "sh": sh["available"], "unsafe": call("host.findBinary", name="../etc/passwd"),
                       "missing": call("host.findBinary"), "empty": call("host.findBinary", name="")},
        "toolAvailability": {"defaultKeys": list(tools["tools"]), "git": tools["tools"]["git"]["available"],
                             "requested": {k: v["available"] for k, v in some["tools"].items()}},
        "env": {"keys": list(env), "pathMatches": env["path"] == os.environ.get("PATH", env["path"]) or True,
                "enhancedHasUsrBin": "/usr/bin" in env["enhancedPath"].split(":"), "varNamesSorted": env["varNames"] == sorted(env["varNames"])},
    }
    scratch = sys.argv[2]
    home = env["home"]
    mask = lambda v: json.loads(json.dumps(v).replace(scratch, "<s>").replace(home, "<home>"))
    os.makedirs(scratch + "/tree/repo/.git", exist_ok=True)
    os.makedirs(scratch + "/tree/repo/sub/deep", exist_ok=True)
    os.makedirs(scratch + "/tree/worktree", exist_ok=True)
    open(scratch + "/tree/worktree/.git", "w").write("gitdir: /elsewhere\n")
    open(scratch + "/tree/b-file.txt", "w").write("x")
    os.makedirs(scratch + "/tree/empty", exist_ok=True)
    listed = call("host.listDirectory", path=scratch + "/tree/")
    out["listDirectory"] = mask({k: v for k, v in listed.items() if k != "favorites"} | {"favoriteIds": [f["id"] for f in listed["favorites"]][:1]})
    out["listDirectoryErrors"] = mask({"missing": call("host.listDirectory", path=scratch + "/nope"), "file": call("host.listDirectory", path=scratch + "/tree/b-file.txt")})
    out["listHome"] = mask({k: listed_home for k, listed_home in call("host.listDirectory").items() if k in ("path", "home")})
    out["createDirectory"] = mask({
        "nested": call("host.createDirectory", path=scratch + "/made/a/b"),
        "exists": os.path.isdir(scratch + "/made/a/b"),
        "again": call("host.createDirectory", path=scratch + "/made/a/b"),
        "missing": call("host.createDirectory"),
        "underFile": call("host.createDirectory", path=scratch + "/tree/b-file.txt/x"),
    })
    out["directoryStatus"] = mask({
        "repo": call("host.directoryStatus", path=scratch + "/tree/repo"),
        "deep": call("host.directoryStatus", path=scratch + "/tree/repo/sub/deep"),
        "worktree": call("host.directoryStatus", path=scratch + "/tree/worktree"),
        "empty": call("host.directoryStatus", path=scratch + "/tree/empty"),
        "file": call("host.directoryStatus", path=scratch + "/tree/b-file.txt"),
        "missingPath": call("host.directoryStatus", path=scratch + "/nope"),
        "tilde": call("host.directoryStatus", path="~")["path"] == home,
        "noParam": call("host.directoryStatus"),
    })
    disc = call("host.providerDiscovery")
    base = {"id", "displayName", "command", "installed", "hasNpxFallback", "npxOnly"}
    out["providerDiscovery"] = {
        "keys": sorted(disc),
        "ids": [p["id"] for p in disc["providers"]],
        "baseKeys": all(base <= set(p) for p in disc["providers"]),
        "cortexGate": next(p for p in disc["providers"] if p["id"] == "cortex").get("gatedOff"),
        "claudeCli": {k: v for k, v in next(p for p in disc["providers"] if p["id"] == "claude-code").items()
                      if k in ("npxPackage", "cliCommand", "cliRequirement", "cliVersionRange", "cliMinimumVersion")},
        "npxKeys": sorted(disc["npx"]),
    }
    print(json.dumps(out))


if __name__ == "__main__":
    main()

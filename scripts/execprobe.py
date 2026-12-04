#!/usr/bin/env python3
"""host.executionContext (shape, enabled providers, the providers.enabled rule: a saved map
that omits a provider turns it off unless it is the default) and workspace.findRepositories
(git dirs and gitdir files, hidden dirs skipped, depth 3). Args: sock, scratch dir."""
import json
import os
import subprocess
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def main():
    c = Conn(sys.argv[1])
    res = lambda r: [r["error"]["code"], r["error"]["message"]] if "error" in r else r["result"]
    call = lambda m, **p: res(c.call(m, p))
    out = {}
    ctx = call("host.executionContext")
    gh = ctx["repositoryConnections"][0]
    out["ctx"] = [sorted(ctx), "mock" in ctx["enabledProviderIds"], ctx["enabledProviderIds"] == sorted(ctx["enabledProviderIds"]),
                  [gh["provider"], gh["host"], isinstance(gh["configured"], bool)], ctx["gitCredentialPolicy"]]
    call("settings.update", changes=[{"path": "providers.enabled", "value": {"codex": True}}])
    ctx2 = call("host.executionContext")
    ws = call("workspace.create", title="Exec")["workspace"]["id"]
    created = call("agent.create", workspaceId=ws, provider="mock", name="Off")
    call("settings.reset", path="providers.enabled")
    ctx3 = call("host.executionContext")
    out["enablement"] = [ctx2["enabledProviderIds"], isinstance(created, list) and created[0],
                         isinstance(created, list) and "mock" in created[1], "mock" in ctx3["enabledProviderIds"]]
    os.makedirs(sys.argv[2], exist_ok=True)
    root = tempfile.mkdtemp(dir=sys.argv[2])
    for rel in ("a", "b/c", ".hidden/d", "e/f/g/h", "e/f/g/h2/i"):
        os.makedirs(os.path.join(root, rel))
        subprocess.run(["git", "init", "-q", os.path.join(root, rel)], check=True)
    os.makedirs(os.path.join(root, "w"))
    with open(os.path.join(root, "w", ".git"), "w") as f:
        f.write("gitdir: /elsewhere\n")
    os.makedirs(os.path.join(root, "x"))
    with open(os.path.join(root, "x", ".git"), "w") as f:
        f.write("not a pointer\n")
    found = call("workspace.findRepositories", directory=root)["repositories"]
    out["repos"] = sorted(os.path.relpath(p, root) for p in found)
    out["absolute"] = all(os.path.isabs(p) for p in found)
    out["missing"] = call("workspace.findRepositories", directory=os.path.join(root, "nope"))
    out["errors"] = [call("workspace.findRepositories")]
    print(json.dumps(out).replace(ws, "WS"))


if __name__ == "__main__":
    main()

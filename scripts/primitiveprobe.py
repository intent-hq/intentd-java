#!/usr/bin/env python3
"""primitive.addReference / addCli / addPatch over the Unix socket, for scripts/e2e.sh. Prints one JSON line."""
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def block(content):
    body = content.split("```ws-block:")[-1]
    kind, rest = body.split("\n", 1)
    return kind, json.loads(rest.rsplit("\n```", 1)[0]), rest.rsplit("\n```", 1)[0]


def main():
    c = Conn(sys.argv[1])
    ws = c.call("workspace.create", {"title": "Primitives"})["result"]["workspace"]["id"]
    call = lambda method, **params: c.call(method, {"workspaceId": ws, **params})
    note = call("note.create", title="P", content="# Plan")["result"]["note"]["id"]
    ref = call("primitive.addReference", noteId=note, semanticId="src/a.ts#symbol:Foo", description="the foo", snapshot="fn foo() {}")["result"]
    kind, ref_block, raw = block(ref["content"])
    cli = call("primitive.addCli", noteId=note, command="ls -la", description="list", workingDirectory="")["result"]
    _, cli_block, _ = block(cli["content"])
    patch = call("primitive.addPatch", noteId=note, filePath="src/a.ts", diff="@@ -1 +1 @@", description="fix")["result"]
    _, patch_block, _ = block(patch["content"])
    for b in (ref_block, cli_block, patch_block):
        b.pop("id")
        b.pop("createdAt")
    print(json.dumps({
        "keys": list(ref), "ok": ref["ok"], "idMatches": ref["primitiveId"] == json.loads(raw)["id"],
        "kind": kind, "start": ref["content"].startswith("# Plan\n\n```ws-block:reference\n{\n  \"id\": "),
        "end": ref["content"].endswith("\n}\n```"), "ref": ref_block, "cli": cli_block, "patch": patch_block,
        "missing": call("primitive.addCli", noteId=note, command="x").get("error", {}).get("message"),
        "noNote": call("primitive.addCli", noteId="nope", command="x", description="d").get("error", {}).get("message"),
    }))


if __name__ == "__main__":
    main()

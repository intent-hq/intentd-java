#!/usr/bin/env python3
"""host.findApp, host.listInstalledEditors and host.openInEditor (PROTOCOL §5.14). Detection
depends on the host, so this checks the shape: the platform's catalog ids in order, an installed
entry carries a path (binary / macAppBundle) or a flatpakId; findApp finds nothing off macOS and
rejects unsafe names; openInEditor validates its params and, on a headless host, refuses to
launch. Never launches an editor. Args: sock."""
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def main():
    c = Conn(sys.argv[1])
    res = lambda r: [r["error"]["code"], r["error"]["message"]] if "error" in r else r["result"]
    call = lambda m, **p: res(c.call(m, p))
    status = call("host.status")
    out = {}
    eds = call("host.listInstalledEditors")["editors"]
    shapes = []
    for e in eds:
        if e["installed"]:
            ok = (e.get("source") in ("binary", "macAppBundle") and isinstance(e.get("path"), str)) or \
                 (e.get("source") == "flatpak" and isinstance(e.get("flatpakId"), str))
        else:
            ok = sorted(e) == ["id", "installed"]
        shapes.append(ok)
    out["editors"] = [[e["id"] for e in eds], all(shapes)]
    out["findApp"] = [call("host.findApp"), call("host.findApp", name="../Evil"),
                      call("host.findApp", name="Visual Studio Code") if status.get("os") != "darwin" else "skip"]
    out["open"] = [call("host.openInEditor"), call("host.openInEditor", editorId="vscode")]
    if not status.get("hasDisplay"):
        out["headless"] = call("host.openInEditor", editorId="vscode", path="/tmp/x.txt", line=3)
    print(json.dumps(out))


if __name__ == "__main__":
    main()

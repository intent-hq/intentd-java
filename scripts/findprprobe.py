#!/usr/bin/env python3
"""workspace.findByPullRequest: links recorded by the triggers when prUrl, activePullRequest or
pullRequests change (also through a git root's PR), URL normalization (scheme, case, www.,
query, trailing slash), newest link first, archived flag, and the param errors.
Args: sock."""
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def main():
    c = Conn(sys.argv[1])
    res = lambda r: [r["error"]["code"], r["error"]["message"]] if "error" in r else r["result"]
    call = lambda m, **p: res(c.call(m, p))
    a = call("workspace.create", title="Linker A")["workspace"]["id"]
    b = call("workspace.create", title="Linker B")["workspace"]["id"]
    out = {}
    out["empty"] = call("workspace.findByPullRequest", url="https://github.com/Acme/Web/pull/42")
    call("workspace.update", workspaceId=a, prUrl="https://github.com/acme/web/pull/42")
    time.sleep(0.05)
    call("workspace.update", workspaceId=b, pullRequests=[
        {"id": "42", "number": 42, "url": "HTTPS://WWW.GITHUB.COM/acme/web/pull/42/", "title": "t", "status": "Open",
         "createdAt": "c", "updatedAt": "u"},
        {"id": "7", "number": 7, "url": "https://github.com/acme/other/pull/7", "title": "t", "status": "Open",
         "createdAt": "c", "updatedAt": "u"}])
    found = call("workspace.findByPullRequest", url="http://github.com/acme/WEB/pull/42?tab=files#x")
    out["found"] = [[w["id"] == b, w["id"] == a, w["title"], w["archived"], isinstance(w["linkedAt"], str)] for w in found["workspaces"]]
    out["other"] = [w["title"] for w in call("workspace.findByPullRequest", url="https://github.com/acme/other/pull/7")["workspaces"]]
    call("workspace.archive", workspaceId=a)
    out["archived"] = [[w["title"], w["archived"]] for w in call("workspace.findByPullRequest", url="https://github.com/acme/web/pull/42")["workspaces"]]
    call("workspace.update", workspaceId=a, prUrl=None)
    out["kept"] = len(call("workspace.findByPullRequest", url="https://github.com/acme/web/pull/42")["workspaces"])
    out["errors"] = [call("workspace.findByPullRequest"),
                     call("workspace.findByPullRequest", url="https://github.com/acme/web/issues/1"),
                     call("workspace.findByPullRequest", url="https://github.com/acme/web/pull/042"),
                     call("workspace.findByPullRequest", url="ftp://github.com/acme/web/pull/1"),
                     call("workspace.findByPullRequest", url="https://github.com/acme/web/pull/1", includeRetired="yes")]
    print(json.dumps(out).replace(a, "A").replace(b, "B"))


if __name__ == "__main__":
    main()

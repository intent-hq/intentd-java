#!/usr/bin/env python3
"""providers.catalog and providers.profiles.* over the Unix socket. Args: sock, scratch dir. Prints one JSON line."""
import json
import os
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def main():
    sock = sys.argv[1]
    c = Conn(sock)
    sub = Conn(sock)
    sub.call("events.subscribe", {"eventTypes": ["providers:*"]})
    err = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]
    call = lambda m, **p: err(c.call(m, p))
    ids = {}

    def hide(v):
        text = json.dumps(v)
        for name, pid in ids.items():
            text = text.replace(pid, "<" + name + ">")
        text = re.sub(r'"(createdAt|updatedAt)": "[^"]+"', r'"\1": "<t>"', text)
        text = re.sub(r'"settingsFingerprint": "f[0-9a-z]{16}"', '"settingsFingerprint": "<fp>"', text)
        return json.loads(text)

    out = {}
    cat = call("providers.catalog")
    out["catalog"] = cat
    out["listEmpty"] = call("providers.profiles.list")
    a = call("providers.profiles.create", baseProviderId="claude-code", name=" Work ", env=[{"key": "ANTHROPIC_API_KEY", "kind": "set", "value": "sk-1"}, {"key": "EMPTY", "kind": "set", "value": ""}, {"key": "DROP", "kind": "unset"}])
    ids["a"] = a["profile"]["id"]
    out["create"] = [hide(a), bool(re.fullmatch(r"p[0-9a-z]{12}", ids["a"]))]
    b = call("providers.profiles.create", baseProviderId="claude-code", name="Personal", backup=True, env=[{"key": "CLAUDE_CONFIG_DIR", "kind": "set", "value": "~/.claude-personal"}])
    ids["b"] = b["profile"]["id"]
    out["folder"] = hide(b)
    out["update"] = hide(call("providers.profiles.update", profileId=ids["a"], name="Work 2", env=[{"key": "ANTHROPIC_API_KEY", "kind": "keep"}, {"key": "X_NEW", "kind": "set", "value": "v"}]))
    out["updateNoop"] = hide(call("providers.profiles.update", profileId=ids["a"], name="Work 2"))
    out["reorder"] = hide(call("providers.profiles.reorder", baseProviderId="claude-code", profileIds=[ids["b"], ids["a"]]))
    out["default"] = hide(call("providers.profiles.updateDefault", baseProviderId="codex", name="Team", env=[{"key": "OPENAI_API_KEY", "kind": "set", "value": "k"}]))
    out["list"] = hide(call("providers.profiles.list", baseProviderId="claude-code"))
    cat2 = call("providers.catalog")
    out["catalogProfiles"] = hide({k: cat2[k] for k in cat2 if k != "providers"})
    out["errors"] = hide({
        "fields": call("providers.profiles.create", baseProviderId="claude-code", name="default", env=[{"key": "PATH", "kind": "set", "value": "x"}, {"key": "9bad", "kind": "set", "value": "x"}, {"key": "K", "kind": "set", "value": "********"}, {"key": "Z", "kind": "keep"}]),
        "duplicate": call("providers.profiles.create", baseProviderId="claude-code", name="personal"),
        "unsupported": call("providers.profiles.create", baseProviderId="opencode", name="x"),
        "noBase": call("providers.profiles.create", name="x"),
        "badEnv": call("providers.profiles.create", baseProviderId="codex", name="x", env=[{"key": "A", "kind": "maybe"}]),
        "unknown": call("providers.profiles.update", profileId="pnope"),
        "noId": call("providers.profiles.delete"),
        "reorderIncomplete": call("providers.profiles.reorder", baseProviderId="claude-code", profileIds=[ids["a"], ids["a"], "zz"]),
        "remoteFolder": call("providers.profiles.update", profileId=ids["b"], remoteCompatible=True),
    })
    out["delete"] = [hide(call("providers.profiles.delete", profileId=ids["b"])), hide(call("providers.profiles.list", baseProviderId="claude-code"))["profiles"].__len__()]
    out["events"] = hide([e["event"]["data"] for e in sub.events(0.5)])
    print(json.dumps(out))


if __name__ == "__main__":
    main()

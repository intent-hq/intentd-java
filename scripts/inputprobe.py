#!/usr/bin/env python3
"""input.autocomplete param errors and soft empty answers (disabled; OpenRouter without a key
needs no request), agent.enhancePrompt param errors and its availability gate, and
workspace.setHome (no homes on this backend) and workspace.cleanup (the cache folder goes).
Args: sock, scratch dir."""
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def main():
    c = Conn(sys.argv[1])
    res = lambda r: [r["error"]["code"], r["error"]["message"]] if "error" in r else r["result"]
    call = lambda m, **p: res(c.call(m, p))
    out = {"autocompleteErrors": [
        call("input.autocomplete"),
        call("input.autocomplete", text="hi"),
        call("input.autocomplete", text=3, context=""),
        call("input.autocomplete", text="", context=""),
        call("input.autocomplete", text="x" * 2001, context=""),
        call("input.autocomplete", text="hi", context="y" * 4001),
    ]}
    out["disabled"] = call("input.autocomplete", text="Fix ", context="")
    call("settings.update", changes=[{"path": "autocomplete.enabled", "value": True},
                                     {"path": "autocomplete.service", "value": "openrouter"}])
    out["noKey"] = call("input.autocomplete", text="Fix ", context="")
    call("settings.reset", path="autocomplete.service")
    call("settings.reset", path="autocomplete.enabled")
    out["enhanceErrors"] = [
        call("agent.enhancePrompt"),
        call("agent.enhancePrompt", prompt=" "),
        call("agent.enhancePrompt", prompt="x", mode="poem"),
        call("agent.enhancePrompt", prompt="x", timeoutMs=-1),
        call("agent.enhancePrompt", prompt="x", model="a:b"),
    ]
    call("settings.update", changes=[{"path": "model.defaultProvider", "value": "mock"}])
    out["enhance"] = call("agent.enhancePrompt", prompt="make it better")
    call("settings.reset", path="model.defaultProvider")
    full = lambda m, **p: (lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"])(c.call(m, p))
    ws = call("workspace.create", title="Home")["workspace"]["id"]
    out["setHome"] = [full("workspace.setHome", workspaceId=ws, nodeId="n"), full("workspace.setHome", workspaceId="nope"),
                      full("workspace.setHome")]
    root = os.environ.get("INTENTD_WORKSPACES_DIR")
    cache = os.path.join(root, ws, "cache") if root else None
    if cache:
        os.makedirs(os.path.join(cache, "x"), exist_ok=True)
    out["cleanup"] = [cache is not None, call("workspace.cleanup", workspaceId=ws), cache is not None and not os.path.exists(cache),
                      call("workspace.cleanup", workspaceId="__chief__"), call("workspace.cleanup", workspaceId="nope")]
    print(json.dumps(out))


if __name__ == "__main__":
    main()

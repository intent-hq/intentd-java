#!/usr/bin/env python3
"""agent.completeOnce param errors and its unavailable answers (no decidable default provider,
a provider without one-shot support, a disabled provider). Args: sock, scratch dir."""
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def main():
    c = Conn(sys.argv[1])
    res = lambda r: [r["error"]["code"], r["error"]["message"]] if "error" in r else r["result"]
    call = lambda m, **p: res(c.call(m, p))
    out = {"errors": [
        call("agent.completeOnce"),
        call("agent.completeOnce", prompt="   "),
        call("agent.completeOnce", prompt="hi", reasoningEffort=3),
        call("agent.completeOnce", prompt="hi", timeoutMs=0),
        call("agent.completeOnce", prompt="hi", model="claude-code:opus"),
    ]}
    call("settings.update", changes=[{"path": "model.defaultProvider", "value": "mock"}])
    out["mock"] = call("agent.completeOnce", prompt="Name this workspace")
    out["mockType"] = call("agent.completeOnce", prompt="Write a commit message", type="commit")
    call("settings.update", changes=[{"path": "providers.enabled", "value": {"pi": False}},
                                     {"path": "model.defaultProvider", "value": "pi"}])
    out["disabled"] = call("agent.completeOnce", prompt="hi")
    call("settings.reset", path="providers.enabled")
    call("settings.reset", path="model.defaultProvider")
    out["restored"] = call("agent.completeOnce", prompt="hi")
    print(json.dumps(out))


if __name__ == "__main__":
    main()

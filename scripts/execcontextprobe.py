#!/usr/bin/env python3
"""host:execution-context-changed (intentd intent-svc-runtime host_execution.rs spawn_execution_context_loop) on a
second daemon of the binary under test: a committed settings change under model. / providers. / sourceControl.
publishes the global event with the host.executionContext snapshot; an unrelated change publishes nothing. Args:
binary, scratch dir."""
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import res  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    binary = os.path.abspath(binary)
    d = os.path.join(scratch, "d")
    os.makedirs(os.path.join(d, "home"), exist_ok=True)
    env = dict(os.environ)
    env.update({"PATH": "/usr/bin:/bin", "HOME": os.path.join(d, "home"), "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"),
                "INTENTD_FILE_WATCH": "0"})
    for k in ("INTENTD_TCP_PORT", "CLAUDE_CONFIG_DIR", "GITHUB_TOKEN", "GH_TOKEN"):
        env.pop(k, None)
    log = open(os.path.join(scratch, "daemon.log"), "w")
    out = {}
    proc, sock = start(binary, d, env, log)
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["host:execution-context-changed"]})
        sub.events(0.2)

        def changed():
            time.sleep(0.6)
            return [e["event"]["data"] for e in sub.events(0.5)]

        call("settings.update", changes=[{"path": "notifications.volume", "value": 0.3}])
        out["unrelated"] = len(changed())
        call("settings.update", changes=[{"path": "model.default", "value": "probe-model"}])
        got = changed()
        snap = call("host.executionContext")
        out["model"] = [len(got), sorted(got[0]) if got else None, got[0].get("defaultModelId") if got else None, got[0] == snap if got else None]
    finally:
        stop(binary, d, proc)
    print(json.dumps(out))


if __name__ == "__main__":
    main()
